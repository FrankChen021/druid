/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.query.aggregation.cardinality.vector;

import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.query.aggregation.cardinality.CardinalityAggregator;
import org.apache.druid.segment.DimensionDictionarySelector;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.data.ArrayBasedIndexedInts;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.vector.MultiValueDimensionVectorSelector;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.Random;

/**
 * Tests that the dictionary-id hash cache used by {@link SingleValueStringCardinalityVectorProcessor} and
 * {@link MultiValueStringCardinalityVectorProcessor} produces exactly the same collectors as hashing every value.
 */
public class StringCardinalityVectorProcessorTest
{
  private static final int AGGREGATOR_SIZE = HyperLogLogCollector.getLatestNumBytesForDenseStorage();

  /**
   * Cardinality that uses the direct-mapped cache layout, and is much larger than that cache.
   */
  private static final int LARGE_CARDINALITY = StringCardinalityHashCache.MAPPED_SIZE * 64;

  @Test
  public void testBucketAndPositionOf1()
  {
    final Random random = new Random(0);
    for (int i = 0; i < 10_000; i++) {
      final byte[] hashedValue = new byte[10 + (i % 7)];
      random.nextBytes(hashedValue);
      if (i % 100 == 0) {
        // Exercise long runs of leading zero bytes.
        for (int j = 0; j < (i / 100) % 9; j++) {
          hashedValue[j] = 0;
        }
      }

      Assertions.assertEquals(expectedBucket(hashedValue), HyperLogLogCollector.getBucket(hashedValue));
      Assertions.assertEquals(expectedPositionOf1(hashedValue), HyperLogLogCollector.getPositionOf1(hashedValue));

      // add(byte[]) must be the same as add(bucket, positionOf1) with independently computed arguments.
      final HyperLogLogCollector expected = HyperLogLogCollector.makeLatestCollector();
      expected.add(expectedBucket(hashedValue), expectedPositionOf1(hashedValue));

      final HyperLogLogCollector actual = HyperLogLogCollector.makeLatestCollector();
      actual.add(hashedValue);

      Assertions.assertArrayEquals(expected.toByteArray(), actual.toByteArray());
    }
  }

  @Test
  public void testBucketAndPositionOf1WithInsufficientBytes()
  {
    final byte[] hashedValue = new byte[9];
    Assertions.assertThrows(IAE.class, () -> HyperLogLogCollector.getBucket(hashedValue));
    Assertions.assertThrows(IAE.class, () -> HyperLogLogCollector.getPositionOf1(hashedValue));
    Assertions.assertThrows(IAE.class, () -> HyperLogLogCollector.makeLatestCollector().add(hashedValue));
  }

  @Test
  public void testCacheCreation()
  {
    Assertions.assertNotNull(StringCardinalityHashCache.create(new TestDictionary(2, 2, true)));
    Assertions.assertNotNull(StringCardinalityHashCache.create(new TestDictionary(LARGE_CARDINALITY, true)));

    // No dictionary known in advance.
    Assertions.assertNull(StringCardinalityHashCache.create(new TestDictionary(2, 2, false)));
    // Unknown cardinality.
    Assertions.assertNull(
        StringCardinalityHashCache.create(new TestDictionary(2, DimensionDictionarySelector.CARDINALITY_UNKNOWN, true))
    );
    Assertions.assertNull(
        StringCardinalityHashCache.create(new TestDictionary(2, DimensionDictionarySelector.CARDINALITY_UNKNOWN, false))
    );
    // No values.
    Assertions.assertNull(StringCardinalityHashCache.create(new TestDictionary(0, 0, true)));
  }

  @Test
  public void testDirectCacheValuesAndLookupCounts()
  {
    final int[] cardinalities = {
        1,
        2,
        3,
        1000,
        StringCardinalityHashCache.MAX_EAGER_SIZE,
        StringCardinalityHashCache.MAX_EAGER_SIZE + 1,
        StringCardinalityHashCache.MAX_DIRECT_SIZE
    };

    for (final int cardinality : cardinalities) {
      final TestDictionary selector = new TestDictionary(cardinality, true);
      final StringCardinalityHashCache cache = StringCardinalityHashCache.create(selector);
      Assertions.assertNotNull(cache);

      for (int pass = 0; pass < 3; pass++) {
        for (int id = 0; id < cardinality; id++) {
          assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
        }
      }

      // Small caches are allocated right away, so each id is looked up exactly once. Larger ones are allocated after
      // some uncached lookups, and each id is looked up exactly once after that.
      final int expectedLookups = cardinality <= StringCardinalityHashCache.MAX_EAGER_SIZE
                                  ? cardinality
                                  : cardinality + StringCardinalityHashCache.LOOKUPS_BEFORE_ALLOCATION;
      Assertions.assertEquals(expectedLookups, selector.numLookups, "cardinality " + cardinality);
      Assertions.assertFalse(cache.isDisabled());
    }
  }

  @Test
  public void testDirectCacheWithIdsOutsideReportedCardinality()
  {
    // Some selectors can report a cardinality smaller than their largest id. Such ids are computed every time.
    final TestDictionary selector = new TestDictionary(10, 4, true);
    final StringCardinalityHashCache cache = StringCardinalityHashCache.create(selector);
    Assertions.assertNotNull(cache);

    for (int pass = 0; pass < 2; pass++) {
      for (int id = 0; id < 10; id++) {
        assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
      }
    }
    Assertions.assertEquals(4 + 2 * (10 - 4), selector.numLookups);

    // Negative ids are passed through to the selector rather than matching an empty entry.
    Assertions.assertThrows(IndexOutOfBoundsException.class, () -> cache.get(-1));
  }

  @Test
  public void testMappedCacheWithCollisions()
  {
    final int cardinality = StringCardinalityHashCache.MAX_DIRECT_SIZE + 3;
    final TestDictionary selector = new TestDictionary(cardinality, true);
    final StringCardinalityHashCache cache = makeAllocatedCache(selector);

    // Ids that collide in the cache evict each other, and must still return their own values.
    final int[] ids = {
        0,
        StringCardinalityHashCache.MAPPED_SIZE,
        StringCardinalityHashCache.MAPPED_SIZE * 2,
        0,
        1,
        1,
        StringCardinalityHashCache.MAPPED_SIZE + 1,
        cardinality - 1,
        2,
        cardinality - 1
    };
    for (final int id : ids) {
      assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
    }
    // Every lookup above is a miss, except the repeated 1. The last id collides with 2.
    Assertions.assertEquals(2, (cardinality - 1) & (StringCardinalityHashCache.MAPPED_SIZE - 1));
    Assertions.assertEquals(ids.length - 1, selector.numLookups);

    // Negative ids are passed through to the selector rather than matching an empty entry.
    Assertions.assertThrows(IndexOutOfBoundsException.class, () -> cache.get(-1));
  }

  @Test
  public void testMappedCacheStaysOnWithSkewedIds()
  {
    final TestDictionary selector = new TestDictionary(LARGE_CARDINALITY, true);
    final StringCardinalityHashCache cache = makeAllocatedCache(selector);

    final Random random = new Random(0);
    final int numLookups = StringCardinalityHashCache.MAPPED_CHECK_INTERVAL * 3;
    for (int i = 0; i < numLookups; i++) {
      final int id = nextSkewedId(random);
      assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
    }

    // About half of the lookups are for a small set of ids, which are hits.
    Assertions.assertFalse(cache.isDisabled());
    Assertions.assertTrue(selector.numLookups < numLookups * 0.6, "lookups: " + selector.numLookups);
  }

  @Test
  public void testMappedCacheTurnsOffWithLowHitRate()
  {
    final TestDictionary selector = new TestDictionary(LARGE_CARDINALITY, true);
    final StringCardinalityHashCache cache = makeAllocatedCache(selector);

    // Ids spread evenly over a dictionary much larger than the cache: nearly every lookup misses.
    final Random random = new Random(0);
    for (int i = 0; i < StringCardinalityHashCache.MAPPED_CHECK_INTERVAL - 1; i++) {
      final int id = random.nextInt(LARGE_CARDINALITY);
      assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
    }
    Assertions.assertFalse(cache.isDisabled());

    assertCacheValue(selector.lookupNameUncounted(1), cache.get(1));
    Assertions.assertTrue(cache.isDisabled());

    // Values are still correct, and are now computed on every call.
    final int numLookupsBefore = selector.numLookups;
    for (int i = 0; i < 1000; i++) {
      assertCacheValue(selector.lookupNameUncounted(i % 3), cache.get(i % 3));
    }
    Assertions.assertEquals(numLookupsBefore + 1000, selector.numLookups);
  }

  @Test
  public void testMappedCacheTurnsOffInLaterInterval()
  {
    final TestDictionary selector = new TestDictionary(LARGE_CARDINALITY, true);
    final StringCardinalityHashCache cache = makeAllocatedCache(selector);

    // A first interval with plenty of hits, then an interval with hardly any: the counters must have been reset
    // after the first interval for the second one to turn the cache off.
    final Random random = new Random(0);
    for (int i = 0; i < StringCardinalityHashCache.MAPPED_CHECK_INTERVAL; i++) {
      final int id = nextSkewedId(random);
      assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
    }
    Assertions.assertFalse(cache.isDisabled());

    for (int i = 0; i < StringCardinalityHashCache.MAPPED_CHECK_INTERVAL; i++) {
      final int id = random.nextInt(LARGE_CARDINALITY);
      assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
    }
    Assertions.assertTrue(cache.isDisabled());
  }

  @Test
  public void testMappedCacheStaysOnAfterMissesSpreadOverIntervals()
  {
    final TestDictionary selector = new TestDictionary(LARGE_CARDINALITY, true);
    final StringCardinalityHashCache cache = makeAllocatedCache(selector);

    // Each interval has too few misses to turn the cache off, but two intervals together have enough: the miss
    // counter must have been reset after the first interval for the cache to stay on.
    final int missesPerInterval = StringCardinalityHashCache.MAPPED_MAX_MISSES / 2 + 1;
    Assertions.assertTrue(2 * missesPerInterval > StringCardinalityHashCache.MAPPED_MAX_MISSES);

    int nextUnseenId = 1;
    for (int interval = 0; interval < 2; interval++) {
      for (int i = 0; i < StringCardinalityHashCache.MAPPED_CHECK_INTERVAL; i++) {
        // Ids never seen before always miss. Repeats of the id before them always hit.
        final int id = i < missesPerInterval ? nextUnseenId++ : nextUnseenId - 1;
        assertCacheValue(selector.lookupNameUncounted(id), cache.get(id));
      }
      Assertions.assertFalse(cache.isDisabled());
    }
    Assertions.assertEquals(2 * missesPerInterval, selector.numLookups);
  }

  @Test
  public void testSingleValueMatchesUncached()
  {
    final Random random = new Random(0);
    for (final int cardinality : new int[]{1, 2, 7, 500, 5000, StringCardinalityHashCache.MAX_DIRECT_SIZE + 3}) {
      final int[] ids = new int[2000];
      for (int i = 0; i < ids.length; i++) {
        ids[i] = random.nextInt(cardinality);
      }

      final TestSingleValueSelector cachedSelector = new TestSingleValueSelector(cardinality, ids, true);
      final TestSingleValueSelector uncachedSelector = new TestSingleValueSelector(cardinality, ids, false);

      assertSameAggregation(
          new SingleValueStringCardinalityVectorProcessor(cachedSelector),
          new SingleValueStringCardinalityVectorProcessor(uncachedSelector),
          ids.length,
          cardinality > 1
      );

      // Without a dictionary known in advance, every aggregated row is looked up: two passes over three quarters of
      // the rows, then two passes over all of them. With one, small dictionaries are looked up once per id.
      Assertions.assertEquals(2 * (ids.length - ids.length / 4) + 2 * ids.length, uncachedSelector.numLookups);
      Assertions.assertTrue(cachedSelector.numLookups < uncachedSelector.numLookups);
      if (cardinality <= StringCardinalityHashCache.MAX_EAGER_SIZE) {
        Assertions.assertTrue(cachedSelector.numLookups <= cardinality);
      }
    }
  }

  @Test
  public void testMultiValueMatchesUncached()
  {
    final Random random = new Random(0);
    for (final int cardinality : new int[]{1, 2, 7, 500, 5000, StringCardinalityHashCache.MAX_DIRECT_SIZE + 3}) {
      final IndexedInts[] rows = new IndexedInts[1000];
      for (int i = 0; i < rows.length; i++) {
        final int[] row = new int[random.nextInt(4)];
        for (int j = 0; j < row.length; j++) {
          row[j] = random.nextInt(cardinality);
        }
        rows[i] = new ArrayBasedIndexedInts(row);
      }

      final TestMultiValueSelector cachedSelector = new TestMultiValueSelector(cardinality, rows, true);
      final TestMultiValueSelector uncachedSelector = new TestMultiValueSelector(cardinality, rows, false);

      assertSameAggregation(
          new MultiValueStringCardinalityVectorProcessor(cachedSelector),
          new MultiValueStringCardinalityVectorProcessor(uncachedSelector),
          rows.length,
          cardinality > 1
      );

      Assertions.assertTrue(cachedSelector.numLookups < uncachedSelector.numLookups);
      if (cardinality <= StringCardinalityHashCache.MAX_EAGER_SIZE) {
        Assertions.assertTrue(cachedSelector.numLookups <= cardinality);
      }
    }
  }

  @Test
  public void testAllNullsAddNothing()
  {
    final int[] ids = new int[10];
    final SingleValueStringCardinalityVectorProcessor processor =
        new SingleValueStringCardinalityVectorProcessor(new TestSingleValueSelector(1, ids, true));

    final ByteBuffer buf = makeBuffer(1, 0);
    processor.aggregate(buf, 0, 0, ids.length);
    processor.aggregate(buf, ids.length, new int[ids.length], null, 0);
    Assertions.assertEquals(makeBuffer(1, 0), buf);
  }

  /**
   * Runs both styles of aggregation on two processors and asserts that the resulting buffers are byte-for-byte equal.
   *
   * @param expectValues whether anything is expected to be added to the collectors
   */
  private static void assertSameAggregation(
      final CardinalityVectorProcessor actualProcessor,
      final CardinalityVectorProcessor expectedProcessor,
      final int numRows,
      final boolean expectValues
  )
  {
    // Contiguous range into a single position, twice, to exercise already-populated cache entries.
    final ByteBuffer actual = makeBuffer(1, 0);
    final ByteBuffer expected = makeBuffer(1, 0);
    for (int pass = 0; pass < 2; pass++) {
      actualProcessor.aggregate(actual, 0, numRows / 4, numRows);
      expectedProcessor.aggregate(expected, 0, numRows / 4, numRows);
    }
    assertBuffersEqual(expected, actual);
    Assertions.assertEquals(expectValues, !makeBuffer(1, 0).equals(actual));

    // Many positions, with and without a row mapping.
    final int numPositions = 3;
    final int positionOffset = 1;
    final int[] positions = new int[numRows];
    final int[] rows = new int[numRows];
    for (int i = 0; i < numRows; i++) {
      positions[i] = (i % numPositions) * AGGREGATOR_SIZE;
      rows[i] = (i * 7 + 1) % numRows;
    }

    for (final int[] rowMapping : new int[][]{null, rows}) {
      final ByteBuffer actualMulti = makeBuffer(numPositions, positionOffset);
      final ByteBuffer expectedMulti = makeBuffer(numPositions, positionOffset);
      actualProcessor.aggregate(actualMulti, numRows, positions, rowMapping, positionOffset);
      expectedProcessor.aggregate(expectedMulti, numRows, positions, rowMapping, positionOffset);
      assertBuffersEqual(expectedMulti, actualMulti);
      Assertions.assertEquals(expectValues, !makeBuffer(numPositions, positionOffset).equals(actualMulti));
    }
  }

  private static void assertBuffersEqual(final ByteBuffer expected, final ByteBuffer actual)
  {
    // Position and limit must be restored by the processors.
    Assertions.assertEquals(0, actual.position());
    Assertions.assertEquals(actual.capacity(), actual.limit());
    Assertions.assertEquals(expected, actual);
  }

  /**
   * Makes a buffer holding the given number of initialized, empty collectors, the first one starting at "offset".
   */
  private static ByteBuffer makeBuffer(final int numCollectors, final int offset)
  {
    final ByteBuffer buf = ByteBuffer.allocate(offset + numCollectors * AGGREGATOR_SIZE);
    final byte[] empty = HyperLogLogCollector.makeEmptyVersionedByteArray();
    for (int i = 0; i < numCollectors; i++) {
      buf.position(offset + i * AGGREGATOR_SIZE);
      buf.put(empty);
    }
    buf.clear();
    return buf;
  }

  /**
   * Creates a cache and runs it past the lookups that are not cached, so that the cache array is allocated. Resets
   * the lookup count of the selector.
   */
  private static StringCardinalityHashCache makeAllocatedCache(final TestDictionary selector)
  {
    final StringCardinalityHashCache cache = StringCardinalityHashCache.create(selector);
    Assertions.assertNotNull(cache);
    for (int i = 0; i < StringCardinalityHashCache.LOOKUPS_BEFORE_ALLOCATION; i++) {
      assertCacheValue(selector.lookupNameUncounted(3), cache.get(3));
    }
    Assertions.assertEquals(StringCardinalityHashCache.LOOKUPS_BEFORE_ALLOCATION, selector.numLookups);
    selector.numLookups = 0;
    return cache;
  }

  /**
   * Half of the ids are from a small set, the rest are spread over {@link #LARGE_CARDINALITY}.
   */
  private static int nextSkewedId(final Random random)
  {
    return random.nextBoolean() ? random.nextInt(100) : random.nextInt(LARGE_CARDINALITY);
  }

  private static void assertCacheValue(@Nullable final String s, final int cacheValue)
  {
    if (s == null) {
      Assertions.assertEquals(StringCardinalityHashCache.NULL_VALUE, cacheValue);
    } else {
      final byte[] hashedValue = CardinalityAggregator.HASH_FUNCTION.hashUnencodedChars(s).asBytes();
      Assertions.assertNotEquals(StringCardinalityHashCache.NULL_VALUE, cacheValue);
      Assertions.assertEquals(expectedBucket(hashedValue), StringCardinalityHashCache.bucket(cacheValue));
      Assertions.assertEquals(expectedPositionOf1(hashedValue), StringCardinalityHashCache.positionOf1(cacheValue));
    }
  }

  /**
   * Bucket of a hashed value, computed independently of {@link HyperLogLogCollector}: the low 11 bits of the last
   * two bytes, read as a big-endian short.
   */
  private static short expectedBucket(final byte[] hashedValue)
  {
    return (short) (ByteBuffer.wrap(hashedValue).getShort(hashedValue.length - 2) & 0x7ff);
  }

  /**
   * "Position of 1" of a hashed value, computed independently of {@link HyperLogLogCollector}: eight for each
   * leading zero byte among the first eight bytes, plus the one-based position of the lowest set bit of the first
   * nonzero byte. This is 64 if all of the first eight bytes are zero.
   */
  private static byte expectedPositionOf1(final byte[] hashedValue)
  {
    for (int i = 0; i < Long.BYTES; i++) {
      if (hashedValue[i] != 0) {
        return (byte) (i * Byte.SIZE + Integer.numberOfTrailingZeros(hashedValue[i] & 0xff) + 1);
      }
    }
    return 64;
  }

  /**
   * Dictionary with ids from 0 (inclusive) to "size" (exclusive), whose values are derived from the ids. The value
   * for id 0 is null. Values include characters outside of Latin-1 and outside of the basic multilingual plane.
   */
  private static class TestDictionary implements DimensionDictionarySelector
  {
    private final int size;
    private final int reportedCardinality;
    private final boolean nameLookupPossibleInAdvance;
    int numLookups;

    TestDictionary(final int size, final boolean nameLookupPossibleInAdvance)
    {
      this(size, size, nameLookupPossibleInAdvance);
    }

    TestDictionary(final int size, final int reportedCardinality, final boolean nameLookupPossibleInAdvance)
    {
      this.size = size;
      this.reportedCardinality = reportedCardinality;
      this.nameLookupPossibleInAdvance = nameLookupPossibleInAdvance;
    }

    @Override
    public int getValueCardinality()
    {
      return reportedCardinality;
    }

    @Nullable
    @Override
    public String lookupName(final int id)
    {
      numLookups++;
      return lookupNameUncounted(id);
    }

    @Nullable
    String lookupNameUncounted(final int id)
    {
      if (id < 0 || id >= size) {
        throw new IndexOutOfBoundsException("id " + id);
      }
      return id == 0 ? null : "valueé中😀" + id;
    }

    @Override
    public boolean nameLookupPossibleInAdvance()
    {
      return nameLookupPossibleInAdvance;
    }

    @Nullable
    @Override
    public IdLookup idLookup()
    {
      return null;
    }
  }

  private static class TestSingleValueSelector extends TestDictionary implements SingleValueDimensionVectorSelector
  {
    private final int[] ids;

    TestSingleValueSelector(final int cardinality, final int[] ids, final boolean nameLookupPossibleInAdvance)
    {
      super(cardinality, nameLookupPossibleInAdvance);
      this.ids = ids;
    }

    @Override
    public int[] getRowVector()
    {
      return ids;
    }

    @Override
    public int getMaxVectorSize()
    {
      return ids.length;
    }

    @Override
    public int getCurrentVectorSize()
    {
      return ids.length;
    }
  }

  private static class TestMultiValueSelector extends TestDictionary implements MultiValueDimensionVectorSelector
  {
    private final IndexedInts[] rows;

    TestMultiValueSelector(final int cardinality, final IndexedInts[] rows, final boolean nameLookupPossibleInAdvance)
    {
      super(cardinality, nameLookupPossibleInAdvance);
      this.rows = rows;
    }

    @Override
    public IndexedInts[] getRowVector()
    {
      return rows;
    }

    @Override
    public int getMaxVectorSize()
    {
      return rows.length;
    }

    @Override
    public int getCurrentVectorSize()
    {
      return rows.length;
    }
  }
}
