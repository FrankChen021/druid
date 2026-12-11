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

package org.apache.druid.segment.vector;

import com.google.common.collect.Sets;
import org.apache.druid.collections.IntSetTestUtility;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.WrappedBitSetBitmap;
import org.apache.druid.collections.bitmap.WrappedConciseBitmap;
import org.apache.druid.collections.bitmap.WrappedImmutableConciseBitmap;
import org.apache.druid.collections.bitmap.WrappedRoaringBitmap;
import org.apache.druid.extendedset.intset.ImmutableConciseSet;
import org.apache.druid.segment.data.ColumnarDoubles;
import org.apache.druid.segment.data.ColumnarFloats;
import org.apache.druid.segment.data.ColumnarLongs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.PeekableIntIterator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;

public class VectorSelectorUtilsTest
{
  private static final Set<Integer> NULLS = IntSetTestUtility.getSetBits();
  private static final Set<Integer> NULLS_PATTERN = alternatngPattern(10, 12);

  private static final int NUM_ROWS = 3000;
  private static final int[] VECTOR_SIZES = {1, 7, 64, 512};

  /**
   * Makers of each kind of bitmap whose iterator can be passed to {@link VectorSelectorUtils#populateNullVector}.
   */
  private static final List<Function<Set<Integer>, ImmutableBitmap>> BITMAP_MAKERS = List.of(
      rows -> {
        final WrappedBitSetBitmap bitmap = new WrappedBitSetBitmap();
        populate(bitmap, rows);
        return bitmap;
      },
      rows -> {
        final WrappedConciseBitmap bitmap = new WrappedConciseBitmap();
        populate(bitmap, rows);
        return bitmap;
      },
      rows -> {
        final WrappedConciseBitmap bitmap = new WrappedConciseBitmap();
        populate(bitmap, rows);
        return new WrappedImmutableConciseBitmap(ImmutableConciseSet.newImmutableFromMutable(bitmap.getBitmap()));
      },
      rows -> {
        final WrappedRoaringBitmap bitmap = new WrappedRoaringBitmap();
        populate(bitmap, rows);
        return bitmap;
      },
      rows -> {
        final WrappedRoaringBitmap bitmap = new WrappedRoaringBitmap();
        populate(bitmap, rows);
        return bitmap.toImmutableBitmap();
      }
  );

  @Test
  public void testBitSetNullVector()
  {
    final WrappedBitSetBitmap bitmap = new WrappedBitSetBitmap();
    populate(bitmap, NULLS);
    assertNullVector(bitmap, NULLS);

    final WrappedBitSetBitmap bitmap2 = new WrappedBitSetBitmap();
    populate(bitmap2, NULLS_PATTERN);
    assertNullVector(bitmap2, NULLS_PATTERN);
  }

  @Test
  public void testConciseMutableNullVector()
  {
    final WrappedConciseBitmap bitmap = new WrappedConciseBitmap();
    populate(bitmap, NULLS);
    assertNullVector(bitmap, NULLS);

    final WrappedConciseBitmap bitmap2 = new WrappedConciseBitmap();
    populate(bitmap2, NULLS_PATTERN);
    assertNullVector(bitmap2, NULLS_PATTERN);
  }

  @Test
  public void testConciseImmutableNullVector()
  {
    final WrappedConciseBitmap bitmap = new WrappedConciseBitmap();
    populate(bitmap, NULLS);
    final ImmutableBitmap immutable = new WrappedImmutableConciseBitmap(
        ImmutableConciseSet.newImmutableFromMutable(bitmap.getBitmap())
    );
    assertNullVector(immutable, NULLS);

    final WrappedConciseBitmap bitmap2 = new WrappedConciseBitmap();
    populate(bitmap2, NULLS_PATTERN);
    final ImmutableBitmap immutable2 = new WrappedImmutableConciseBitmap(
        ImmutableConciseSet.newImmutableFromMutable(bitmap2.getBitmap())
    );
    assertNullVector(immutable2, NULLS_PATTERN);
  }

  @Test
  public void testRoaringMutableNullVector()
  {
    WrappedRoaringBitmap bitmap = new WrappedRoaringBitmap();
    populate(bitmap, NULLS);
    assertNullVector(bitmap, NULLS);

    WrappedRoaringBitmap bitmap2 = new WrappedRoaringBitmap();
    populate(bitmap2, NULLS_PATTERN);
    assertNullVector(bitmap2, NULLS_PATTERN);
  }

  @Test
  public void testRoaringImmutableNullVector()
  {
    WrappedRoaringBitmap bitmap = new WrappedRoaringBitmap();
    populate(bitmap, NULLS);
    assertNullVector(bitmap.toImmutableBitmap(), NULLS);

    WrappedRoaringBitmap bitmap2 = new WrappedRoaringBitmap();
    populate(bitmap2, NULLS_PATTERN);
    assertNullVector(bitmap2.toImmutableBitmap(), NULLS_PATTERN);
  }

  @Test
  public void testNullVectorContiguousRandomNulls()
  {
    final Random random = new Random(0);
    for (final double nullDensity : new double[]{0, 0.001, 0.1, 0.5, 1}) {
      final Set<Integer> nulls = randomRows(random, nullDensity);
      for (final int vectorSize : VECTOR_SIZES) {
        assertNullVectorsOfAllBitmaps(nulls, () -> new NoFilterVectorOffset(vectorSize, 0, NUM_ROWS));
        assertNullVectorsOfAllBitmaps(nulls, () -> new NoFilterVectorOffset(vectorSize, 333, 2777));
      }
    }
  }

  @Test
  public void testNullVectorNonContiguousRandomNulls()
  {
    final Random random = new Random(1);
    for (final double nullDensity : new double[]{0, 0.001, 0.1, 0.5, 1}) {
      final Set<Integer> nulls = randomRows(random, nullDensity);
      // A density of 1 gives vectors that the offset reports as contiguous.
      for (final double filterDensity : new double[]{0.01, 0.3, 0.9, 1}) {
        final ImmutableBitmap filter = BITMAP_MAKERS.get(4).apply(randomRows(random, filterDensity));
        for (final int vectorSize : VECTOR_SIZES) {
          assertNullVectorsOfAllBitmaps(nulls, () -> new BitmapVectorOffset(vectorSize, filter, 0, NUM_ROWS));
          assertNullVectorsOfAllBitmaps(nulls, () -> new BitmapVectorOffset(vectorSize, filter, 333, 2777));
        }
      }
    }
  }

  @Test
  public void testNullVectorNullsAtEdgesOfContiguousVectors()
  {
    final int vectorSize = 64;
    final Supplier<VectorOffset> offsetSupplier = () -> new NoFilterVectorOffset(vectorSize, 128, 320);

    // Only before and after the rows of the offset.
    assertNullVectorsOfAllBitmaps(Set.of(0, 127, 320, 2000), offsetSupplier);
    // First row of the first vector.
    assertNullVectorsOfAllBitmaps(Set.of(128), offsetSupplier);
    // Last row of the first vector.
    assertNullVectorsOfAllBitmaps(Set.of(191), offsetSupplier);
    // First row of the second vector.
    assertNullVectorsOfAllBitmaps(Set.of(192), offsetSupplier);
    // Last row of the last vector.
    assertNullVectorsOfAllBitmaps(Set.of(319), offsetSupplier);
    // Both edges of every vector, and rows next to the offset on both sides.
    assertNullVectorsOfAllBitmaps(Set.of(127, 128, 191, 192, 255, 256, 319, 320), offsetSupplier);
    // A vector with nulls, then one without, then one with nulls again.
    assertNullVectorsOfAllBitmaps(Set.of(130, 300), offsetSupplier);
    // Only the last row of the "segment".
    assertNullVectorsOfAllBitmaps(Set.of(NUM_ROWS - 1), () -> new NoFilterVectorOffset(vectorSize, 0, NUM_ROWS));
  }

  @Test
  public void testNullVectorNullsAtEdgesOfNonContiguousVectors()
  {
    // Vectors of 4 offsets: [10, 12, 14, 16], [18, 20, 22, 24], [26, 28, 30, 32].
    final Set<Integer> filterRows = new TreeSet<>();
    for (int i = 10; i <= 32; i += 2) {
      filterRows.add(i);
    }
    final ImmutableBitmap filter = BITMAP_MAKERS.get(4).apply(filterRows);
    final Supplier<VectorOffset> offsetSupplier = () -> new BitmapVectorOffset(4, filter, 0, NUM_ROWS);

    // Only before and after the offsets.
    assertNullVectorsOfAllBitmaps(Set.of(0, 9, 33, 2000), offsetSupplier);
    // Only between offsets.
    assertNullVectorsOfAllBitmaps(Set.of(11, 13, 15, 17, 19, 25, 31), offsetSupplier);
    // First and last offsets of vectors.
    assertNullVectorsOfAllBitmaps(Set.of(10), offsetSupplier);
    assertNullVectorsOfAllBitmaps(Set.of(16), offsetSupplier);
    assertNullVectorsOfAllBitmaps(Set.of(18), offsetSupplier);
    assertNullVectorsOfAllBitmaps(Set.of(32), offsetSupplier);
    assertNullVectorsOfAllBitmaps(Set.of(10, 16, 18, 24, 26, 32), offsetSupplier);
    // Nulls at offsets, mixed with nulls between offsets and around the vectors.
    assertNullVectorsOfAllBitmaps(Set.of(9, 11, 12, 13, 17, 23, 24, 25, 27, 30, 31, 33), offsetSupplier);
    // A vector with nulls, then one without, then one with nulls again.
    assertNullVectorsOfAllBitmaps(Set.of(14, 19, 21, 28), offsetSupplier);
    // All offsets are null.
    assertNullVectorsOfAllBitmaps(filterRows, offsetSupplier);
  }

  @Test
  public void testNullVectorAcrossRoaringContainers()
  {
    // Roaring bitmaps store each range of 65536 rows in a container of its own. These nulls are at the edges of three
    // containers, and the offsets below have vectors that straddle them.
    final Set<Integer> nulls = Set.of(3, 65535, 65536, 65537, 70000, 131071, 131072, 139999, 200000);
    final Set<Integer> filterRows = new TreeSet<>();
    for (int i = 65000; i < 140000; i++) {
      if (i % 3 != 0 || nulls.contains(i)) {
        filterRows.add(i);
      }
    }
    final ImmutableBitmap filter = BITMAP_MAKERS.get(4).apply(filterRows);

    for (final int vectorSize : new int[]{7, 512}) {
      assertNullVectorsOfAllBitmaps(nulls, () -> new NoFilterVectorOffset(vectorSize, 65000, 140000));
      assertNullVectorsOfAllBitmaps(nulls, () -> new BitmapVectorOffset(vectorSize, filter, 65000, 140000));
      // Starts in the second container, so the first call has to skip the whole first container.
      assertNullVectorsOfAllBitmaps(nulls, () -> new NoFilterVectorOffset(vectorSize, 70001, 140000));
      assertNullVectorsOfAllBitmaps(nulls, () -> new BitmapVectorOffset(vectorSize, filter, 70001, 140000));
    }
  }

  @Test
  public void testNullVectorIteratorIsUsableAfterVectorWithoutNulls()
  {
    final ImmutableBitmap nullBitmap = BITMAP_MAKERS.get(4).apply(Set.of(5, 100));
    final boolean[] nullVector = new boolean[8];
    Arrays.fill(nullVector, true);

    // Rows 8 to 15 have no nulls, but there are nulls before and after them.
    final PeekableIntIterator iterator = nullBitmap.peekableIterator();
    Assertions.assertNull(
        VectorSelectorUtils.populateNullVector(nullVector, new NoFilterVectorOffset(8, 8, 16), iterator)
    );

    // The iterator can still be used for later rows.
    Arrays.fill(nullVector, true);
    final boolean[] populated =
        VectorSelectorUtils.populateNullVector(nullVector, new NoFilterVectorOffset(8, 96, 104), iterator);
    Assertions.assertSame(nullVector, populated);
    Assertions.assertArrayEquals(new boolean[]{false, false, false, false, true, false, false, false}, populated);
  }

  @Test
  public void testColumnarSelectorReusesNullVectorArray()
  {
    // Nulls in the first and third vectors only. The selector should not allocate a new array for the third vector.
    final ImmutableBitmap nullBitmap = BITMAP_MAKERS.get(4).apply(Set.of(1, 130));
    final VectorOffset offset = new NoFilterVectorOffset(64, 0, 192);
    final VectorValueSelector selector = new RowNumberColumnarLongs().makeVectorValueSelector(offset, nullBitmap);

    final boolean[] first = selector.getNullVector();
    Assertions.assertNotNull(first);
    Assertions.assertTrue(first[1]);

    offset.advance();
    Assertions.assertNull(selector.getNullVector());

    offset.advance();
    final boolean[] third = selector.getNullVector();
    Assertions.assertSame(first, third);
    Assertions.assertFalse(third[1]);
    Assertions.assertTrue(third[2]);
  }

  @Test
  public void testNullVectorOfColumnarSelectorsWithReset()
  {
    final Random random = new Random(2);
    final ImmutableBitmap filter = BITMAP_MAKERS.get(4).apply(randomRows(random, 0.3));
    final int vectorSize = 64;
    final List<Supplier<VectorOffset>> offsetSuppliers = List.of(
        () -> new NoFilterVectorOffset(vectorSize, 0, NUM_ROWS),
        () -> new BitmapVectorOffset(vectorSize, filter, 0, NUM_ROWS),
        () -> new DescendingNoFilterVectorOffset(vectorSize, 0, NUM_ROWS),
        () -> new DescendingBitmapVectorOffset(vectorSize, filter, 0, NUM_ROWS)
    );

    for (final double nullDensity : new double[]{0, 0.001, 0.1, 0.5, 1}) {
      final Set<Integer> nulls = randomRows(random, nullDensity);
      for (final Function<Set<Integer>, ImmutableBitmap> bitmapMaker : BITMAP_MAKERS) {
        final ImmutableBitmap nullBitmap = bitmapMaker.apply(nulls);
        for (final Supplier<VectorOffset> offsetSupplier : offsetSuppliers) {
          final VectorOffset longOffset = offsetSupplier.get();
          assertNullVectorOfSelector(
              new RowNumberColumnarLongs().makeVectorValueSelector(longOffset, nullBitmap),
              longOffset,
              nulls
          );

          final VectorOffset doubleOffset = offsetSupplier.get();
          assertNullVectorOfSelector(
              new RowNumberColumnarDoubles().makeVectorValueSelector(doubleOffset, nullBitmap),
              doubleOffset,
              nulls
          );

          final VectorOffset floatOffset = offsetSupplier.get();
          assertNullVectorOfSelector(
              new RowNumberColumnarFloats().makeVectorValueSelector(floatOffset, nullBitmap),
              floatOffset,
              nulls
          );
        }
      }
    }
  }

  private static Set<Integer> randomRows(final Random random, final double density)
  {
    final Set<Integer> rows = new TreeSet<>();
    for (int i = 0; i < NUM_ROWS; i++) {
      if (random.nextDouble() < density) {
        rows.add(i);
      }
    }
    return rows;
  }

  private static void assertNullVectorsOfAllBitmaps(
      final Set<Integer> nulls,
      final Supplier<VectorOffset> offsetSupplier
  )
  {
    for (final Function<Set<Integer>, ImmutableBitmap> bitmapMaker : BITMAP_MAKERS) {
      final ImmutableBitmap nullBitmap = bitmapMaker.apply(nulls);
      assertNullVectors(nullBitmap, nulls, offsetSupplier.get(), true);
      assertNullVectors(nullBitmap, nulls, offsetSupplier.get(), false);
    }
  }

  /**
   * Reads the null vector of each vector of "offset" with a single iterator, as a vector selector does when a cursor
   * advances, and checks it against "nulls".
   *
   * @param reuseNullVector whether to pass an array to populateNullVector, rather than null. The array is filled with
   *                        "true" before each call, to check that stale values are cleared.
   */
  private static void assertNullVectors(
      final ImmutableBitmap nullBitmap,
      final Set<Integer> nulls,
      final VectorOffset offset,
      final boolean reuseNullVector
  )
  {
    final PeekableIntIterator iterator = nullBitmap.peekableIterator();
    final boolean[] reusedVector = reuseNullVector ? new boolean[offset.getMaxVectorSize()] : null;
    int numRows = 0;

    while (!offset.isDone()) {
      final int vectorSize = offset.getCurrentVectorSize();
      if (reusedVector != null) {
        Arrays.fill(reusedVector, true);
      }

      final boolean[] nullVector = VectorSelectorUtils.populateNullVector(reusedVector, offset, iterator);

      boolean hasNulls = false;
      for (int i = 0; i < vectorSize; i++) {
        final boolean isNull = nulls.contains(offset.getOffset(i));
        hasNulls |= isNull;
        if (nullVector != null) {
          Assertions.assertEquals(isNull, nullVector[i], "row[" + offset.getOffset(i) + "]");
        }
      }

      // The null vector is null exactly when the vector has no nulls.
      Assertions.assertEquals(hasNulls, nullVector != null, "vector starting at row[" + offset.getOffset(0) + "]");

      if (nullVector != null) {
        Assertions.assertEquals(offset.getMaxVectorSize(), nullVector.length);
        if (reusedVector != null) {
          Assertions.assertSame(reusedVector, nullVector);
          // Entries past the end of the current vector are left alone.
          for (int i = vectorSize; i < nullVector.length; i++) {
            Assertions.assertTrue(nullVector[i]);
          }
        }
      }

      numRows += vectorSize;
      offset.advance();
    }

    Assertions.assertTrue(numRows > 0);
  }

  /**
   * Reads all vectors of "selector" twice, with a reset of the offset in between, and checks the null vectors against
   * "nulls". The values of the selector must be the row numbers.
   */
  private static void assertNullVectorOfSelector(
      final VectorValueSelector selector,
      final VectorOffset offset,
      final Set<Integer> nulls
  )
  {
    for (int pass = 0; pass < 2; pass++) {
      int numRows = 0;
      while (!offset.isDone()) {
        final boolean[] nullVector = selector.getNullVector();
        final long[] longVector = selector.getLongVector();
        // Reading it again for the same vector gives the same thing.
        Assertions.assertSame(nullVector, selector.getNullVector());

        boolean hasNulls = false;
        for (int i = 0; i < offset.getCurrentVectorSize(); i++) {
          final int row = offset.getOffset(i);
          final boolean isNull = nulls.contains(row);
          hasNulls |= isNull;
          Assertions.assertEquals(row, longVector[i]);
          Assertions.assertEquals(isNull, nullVector != null && nullVector[i], "row[" + row + "]");
        }
        Assertions.assertEquals(hasNulls, nullVector != null);

        numRows += offset.getCurrentVectorSize();
        offset.advance();
      }
      Assertions.assertTrue(numRows > 0);
      offset.reset();
    }
  }

  /**
   * Column whose value in each row is the row number.
   */
  private static class RowNumberColumnarLongs implements ColumnarLongs
  {
    @Override
    public int size()
    {
      return NUM_ROWS;
    }

    @Override
    public long get(final int index)
    {
      return index;
    }

    @Override
    public void close()
    {
      // Nothing to close.
    }
  }

  /**
   * Column whose value in each row is the row number.
   */
  private static class RowNumberColumnarDoubles implements ColumnarDoubles
  {
    @Override
    public int size()
    {
      return NUM_ROWS;
    }

    @Override
    public double get(final int index)
    {
      return index;
    }

    @Override
    public void close()
    {
      // Nothing to close.
    }
  }

  /**
   * Column whose value in each row is the row number.
   */
  private static class RowNumberColumnarFloats implements ColumnarFloats
  {
    @Override
    public int size()
    {
      return NUM_ROWS;
    }

    @Override
    public float get(final int index)
    {
      return index;
    }

    @Override
    public void close()
    {
      // Nothing to close.
    }
  }

  public static void populate(MutableBitmap bitmap, Set<Integer> setBits)
  {
    for (int i : setBits) {
      bitmap.add(i);
    }
  }

  private static Set<Integer> alternatngPattern(int smallSize, int rowCount)
  {
    ArrayList<Integer> bits = new ArrayList<>();
    boolean flipped = true;
    for (int i = 0; i < rowCount; i++) {
      if (i > 0 && i % smallSize == 0) {
        flipped = !flipped;
      }
      if (flipped) {
        bits.add(i);
      }
    }
    return Sets.newTreeSet(bits);
  }

  private void assertNullVector(ImmutableBitmap bitmap, Set<Integer> nulls)
  {
    // test entire set in one vector
    PeekableIntIterator iterator = bitmap.peekableIterator();
    final int vectorSize = 32;
    final boolean[] nullVector = new boolean[vectorSize];
    ReadableVectorOffset someOffset = new NoFilterVectorOffset(vectorSize, 0, vectorSize);

    final boolean[] populated = VectorSelectorUtils.populateNullVector(nullVector, someOffset, iterator);
    for (int i = 0; i < vectorSize; i++) {
      Assertions.assertEquals(nulls.contains(i), populated != null && populated[i]);
    }

    // test entire set split into 4 chunks with smaller vectors
    iterator = bitmap.peekableIterator();
    final int smallerVectorSize = 8;
    boolean[] smallVector = null;
    for (int offset = 0; offset < smallerVectorSize * 4; offset += smallerVectorSize) {
      ReadableVectorOffset smallOffset = new NoFilterVectorOffset(smallerVectorSize, offset, offset + smallerVectorSize);
      smallVector = VectorSelectorUtils.populateNullVector(smallVector, smallOffset, iterator);
      for (int i = 0; i < smallerVectorSize; i++) {
        if (smallVector == null) {
          Assertions.assertFalse(nulls.contains(offset + i));
        } else {
          Assertions.assertEquals(nulls.contains(offset + i), smallVector[i]);
        }
      }
    }

    // a magical vector perfectly sized to the number of nulls with a bitmap vector offset of just the nulls
    iterator = bitmap.peekableIterator();
    ReadableVectorOffset allTheNulls = new BitmapVectorOffset(nulls.size(), bitmap, 0, 32);
    smallVector = VectorSelectorUtils.populateNullVector(smallVector, allTheNulls, iterator);
    for (int i = 0; i < nulls.size(); i++) {
      Assertions.assertTrue(smallVector[i]);
    }
  }
}
