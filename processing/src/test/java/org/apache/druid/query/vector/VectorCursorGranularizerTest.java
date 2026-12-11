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

package org.apache.druid.query.vector;

import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.Order;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.vector.MultiValueDimensionVectorSelector;
import org.apache.druid.segment.vector.ReadableVectorInspector;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

public class VectorCursorGranularizerTest
{
  private static final long SECOND = 1_000L;
  private static final long MINUTE = 60 * SECOND;
  private static final long HOUR = 60 * MINUTE;

  @Test
  public void testSingleRowBucketsManyBucketsInOneVector()
  {
    // 100 rows, one per minute; all of them fit in a single vector.
    final long[] timestamps = new long[100];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = i * MINUTE + 17;
    }

    final Map<Interval, List<Integer>> ascending =
        verify(timestamps, 512, Granularities.MINUTE, Intervals.utc(0, 100 * MINUTE), false);
    Assertions.assertEquals(100, ascending.size());
    ascending.values().forEach(rows -> Assertions.assertEquals(1, rows.size()));

    final Map<Interval, List<Integer>> descending =
        verify(timestamps, 512, Granularities.MINUTE, Intervals.utc(0, 100 * MINUTE), true);
    Assertions.assertEquals(100, descending.size());
    descending.values().forEach(rows -> Assertions.assertEquals(1, rows.size()));
  }

  @Test
  public void testBucketsSpanningVectorBoundaries()
  {
    // 10 rows per minute and vectors of 4 rows, so every full bucket spans three or four vectors, depending on the
    // order. The last bucket has only 5 rows.
    final long[] timestamps = new long[95];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = (i / 10) * MINUTE + (i % 10) * SECOND;
    }

    for (final boolean descending : new boolean[]{false, true}) {
      final Map<Interval, List<Integer>> rowsByBucket =
          verify(timestamps, 4, Granularities.MINUTE, Intervals.utc(0, 10 * MINUTE), descending);
      Assertions.assertEquals(10, rowsByBucket.size());
      Assertions.assertEquals(10, rowsByBucket.get(Intervals.utc(0, MINUTE)).size());
      Assertions.assertEquals(5, rowsByBucket.get(Intervals.utc(9 * MINUTE, 10 * MINUTE)).size());
    }
  }

  @Test
  public void testBucketsLargerThanVectors()
  {
    // 1000 rows per hour, vectors of 64 rows.
    final long[] timestamps = new long[3000];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = (i / 1000) * HOUR + (i % 1000) * SECOND;
    }

    for (final boolean descending : new boolean[]{false, true}) {
      final Map<Interval, List<Integer>> rowsByBucket =
          verify(timestamps, 64, Granularities.HOUR, Intervals.utc(0, 3 * HOUR), descending);
      Assertions.assertEquals(3, rowsByBucket.size());
      rowsByBucket.values().forEach(rows -> Assertions.assertEquals(1000, rows.size()));
    }
  }

  @Test
  public void testEmptyBuckets()
  {
    // Rows in minutes 0, 1, 7, 8 and 30 only; the buckets in between, and the ones after, are empty.
    final long[] timestamps = new long[]{
        0, 1, 59 * SECOND,
        MINUTE,
        7 * MINUTE + 5, 7 * MINUTE + 6,
        8 * MINUTE,
        30 * MINUTE + 1, 30 * MINUTE + 2, 30 * MINUTE + 3
    };

    for (final int vectorSize : new int[]{1, 2, 3, 4, 512}) {
      for (final boolean descending : new boolean[]{false, true}) {
        final Map<Interval, List<Integer>> rowsByBucket =
            verify(timestamps, vectorSize, Granularities.MINUTE, Intervals.utc(0, 40 * MINUTE), descending);
        Assertions.assertEquals(40, rowsByBucket.size());
        Assertions.assertEquals(3, rowsByBucket.get(Intervals.utc(0, MINUTE)).size());
        Assertions.assertEquals(0, rowsByBucket.get(Intervals.utc(2 * MINUTE, 3 * MINUTE)).size());
        Assertions.assertEquals(2, rowsByBucket.get(Intervals.utc(7 * MINUTE, 8 * MINUTE)).size());
        Assertions.assertEquals(0, rowsByBucket.get(Intervals.utc(29 * MINUTE, 30 * MINUTE)).size());
        Assertions.assertEquals(3, rowsByBucket.get(Intervals.utc(30 * MINUTE, 31 * MINUTE)).size());
        Assertions.assertEquals(0, rowsByBucket.get(Intervals.utc(39 * MINUTE, 40 * MINUTE)).size());
      }
    }
  }

  @Test
  public void testDuplicateTimestampsAtBucketEdges()
  {
    // Runs of equal timestamps on the last millisecond of a bucket and on the first millisecond of the next one.
    final long[] timestamps = new long[]{
        MINUTE - 1, MINUTE - 1, MINUTE - 1,
        MINUTE, MINUTE, MINUTE, MINUTE,
        2 * MINUTE - 1, 2 * MINUTE - 1,
        2 * MINUTE, 2 * MINUTE,
        3 * MINUTE, 3 * MINUTE, 3 * MINUTE
    };

    for (final int vectorSize : new int[]{1, 2, 3, 4, 5, 7, 512}) {
      for (final boolean descending : new boolean[]{false, true}) {
        final Map<Interval, List<Integer>> rowsByBucket =
            verify(timestamps, vectorSize, Granularities.MINUTE, Intervals.utc(0, 4 * MINUTE), descending);
        Assertions.assertEquals(3, rowsByBucket.get(Intervals.utc(0, MINUTE)).size());
        Assertions.assertEquals(6, rowsByBucket.get(Intervals.utc(MINUTE, 2 * MINUTE)).size());
        Assertions.assertEquals(2, rowsByBucket.get(Intervals.utc(2 * MINUTE, 3 * MINUTE)).size());
        Assertions.assertEquals(3, rowsByBucket.get(Intervals.utc(3 * MINUTE, 4 * MINUTE)).size());
      }
    }
  }

  @Test
  public void testBucketBoundariesAtFirstAndLastElementOfVector()
  {
    // Vectors of 4 rows. In ascending order the vectors are [0..3], [4..7], [8..11]. A new bucket starts exactly at the
    // first row of the second vector (row 4), at the last row of the second vector (row 7), and at the last row of
    // the third vector (row 11).
    final long[] timestamps = new long[]{
        1, 2, 3, 4,
        MINUTE, MINUTE + 1, MINUTE + 2, 2 * MINUTE,
        2 * MINUTE + 1, 2 * MINUTE + 2, 2 * MINUTE + 3, 3 * MINUTE
    };

    for (final boolean descending : new boolean[]{false, true}) {
      final Map<Interval, List<Integer>> rowsByBucket =
          verify(timestamps, 4, Granularities.MINUTE, Intervals.utc(0, 4 * MINUTE), descending);
      Assertions.assertEquals(4, rowsByBucket.get(Intervals.utc(0, MINUTE)).size());
      Assertions.assertEquals(3, rowsByBucket.get(Intervals.utc(MINUTE, 2 * MINUTE)).size());
      Assertions.assertEquals(4, rowsByBucket.get(Intervals.utc(2 * MINUTE, 3 * MINUTE)).size());
      Assertions.assertEquals(1, rowsByBucket.get(Intervals.utc(3 * MINUTE, 4 * MINUTE)).size());
    }
  }

  @Test
  public void testAllRowsInOneBucketOfMany()
  {
    // Every row is in the third of five buckets, so all vectors are entirely before or after the other buckets.
    final long[] timestamps = new long[20];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = 2 * MINUTE + i;
    }

    for (final int vectorSize : new int[]{3, 20, 512}) {
      for (final boolean descending : new boolean[]{false, true}) {
        final Map<Interval, List<Integer>> rowsByBucket =
            verify(timestamps, vectorSize, Granularities.MINUTE, Intervals.utc(0, 5 * MINUTE), descending);
        Assertions.assertEquals(5, rowsByBucket.size());
        Assertions.assertEquals(20, rowsByBucket.get(Intervals.utc(2 * MINUTE, 3 * MINUTE)).size());
      }
    }
  }

  @Test
  public void testGranularityAllDoesNotReadTimeColumn()
  {
    final long[] timestamps = new long[]{5, 1, 9, 3, 7, 2, 8};

    for (final Order order : Order.values()) {
      final FakeVectorCursor cursor = new FakeVectorCursor(timestamps, 3);
      final VectorCursorGranularizer granularizer =
          VectorCursorGranularizer.create(cursor, null, order, Granularities.ALL, Intervals.ETERNITY);
      Assertions.assertNotNull(granularizer);

      final Map<Interval, List<Integer>> rowsByBucket = drive(cursor, granularizer);
      Assertions.assertEquals(1, rowsByBucket.size());
      Assertions.assertEquals(
          Arrays.asList(0, 1, 2, 3, 4, 5, 6),
          rowsByBucket.values().iterator().next()
      );
      Assertions.assertEquals(0, cursor.numTimeSelectors);
    }
  }

  @Test
  public void testSingleBucketDoesNotReadTimeColumn()
  {
    final long[] timestamps = new long[]{HOUR + 1, HOUR + 2, HOUR + 3, HOUR + 4, HOUR + 5};
    final FakeVectorCursor cursor = new FakeVectorCursor(timestamps, 2);
    final VectorCursorGranularizer granularizer = VectorCursorGranularizer.create(
        cursor,
        null,
        Order.ASCENDING,
        Granularities.HOUR,
        Intervals.utc(HOUR, 2 * HOUR)
    );
    Assertions.assertNotNull(granularizer);

    final Map<Interval, List<Integer>> rowsByBucket = drive(cursor, granularizer);
    Assertions.assertEquals(Map.of(Intervals.utc(HOUR, 2 * HOUR), Arrays.asList(0, 1, 2, 3, 4)), rowsByBucket);
    Assertions.assertEquals(0, cursor.numTimeSelectors);
  }

  @Test
  public void testNonTimeOrderedWithGranularityIsNotSupported()
  {
    final FakeVectorCursor cursor = new FakeVectorCursor(new long[]{1, 2, 3}, 2);
    Assertions.assertThrows(
        DruidException.class,
        () -> VectorCursorGranularizer.create(cursor, null, Order.NONE, Granularities.MINUTE, Intervals.utc(0, HOUR))
    );
  }

  @Test
  public void testRandomized()
  {
    final Random random = new Random(0xD201D);
    final Granularity[] granularities =
        new Granularity[]{Granularities.SECOND, Granularities.MINUTE, Granularities.FIVE_MINUTE, Granularities.HOUR};
    final int[] vectorSizes = new int[]{1, 2, 3, 7, 16, 64, 512};

    for (int iteration = 0; iteration < 400; iteration++) {
      final Granularity granularity = granularities[random.nextInt(granularities.length)];
      final int vectorSize = vectorSizes[random.nextInt(vectorSizes.length)];
      final int numRows = 1 + random.nextInt(1500);
      final long bucketMillis = granularity.bucket(DateTimes.utc(0)).toDurationMillis();

      // Keep the number of buckets bounded, while varying the number of rows per bucket from far less than one to
      // far more than a vector.
      final long intervalMillis = bucketMillis * (1 + random.nextInt(300));
      final long[] timestamps = new long[numRows];
      for (int i = 0; i < numRows; i++) {
        if (random.nextInt(4) == 0) {
          // On a bucket boundary, or just before one.
          timestamps[i] = Math.max(
              0,
              bucketMillis * random.nextInt((int) (intervalMillis / bucketMillis) + 1) - random.nextInt(2)
          );
          timestamps[i] = Math.min(timestamps[i], intervalMillis - 1);
        } else {
          timestamps[i] = (long) (random.nextDouble() * intervalMillis);
        }
      }
      Arrays.sort(timestamps);

      verify(
          timestamps,
          vectorSize,
          random.nextBoolean() ? new Random(random.nextLong()) : null,
          granularity,
          Intervals.utc(0, intervalMillis),
          random.nextBoolean()
      );
    }
  }

  /**
   * Runs a granularizer over a cursor of the given timestamps, in the way that the vectorized query engines do, and
   * checks that every bucket gets exactly the rows whose timestamps are in it, in cursor order.
   *
   * @param ascendingTimestamps timestamps in ascending order. All of them must be within "queryInterval".
   * @param descending          whether the cursor should return the rows in descending order of time
   *
   * @return rows of each bucket, in the order that the buckets were visited. Rows are numbered in cursor order.
   */
  private static Map<Interval, List<Integer>> verify(
      final long[] ascendingTimestamps,
      final int vectorSize,
      final Granularity granularity,
      final Interval queryInterval,
      final boolean descending
  )
  {
    return verify(ascendingTimestamps, vectorSize, null, granularity, queryInterval, descending);
  }

  /**
   * Like {@link #verify(long[], int, Granularity, Interval, boolean)}, but if "vectorSizeRandom" is nonnull, the
   * cursor returns vectors of random sizes between 1 and "vectorSize", as cursors with filters do.
   */
  private static Map<Interval, List<Integer>> verify(
      final long[] ascendingTimestamps,
      final int vectorSize,
      @Nullable final Random vectorSizeRandom,
      final Granularity granularity,
      final Interval queryInterval,
      final boolean descending
  )
  {
    final long[] timestamps = ascendingTimestamps.clone();
    if (descending) {
      for (int i = 0, j = timestamps.length - 1; i < j; i++, j--) {
        final long tmp = timestamps[i];
        timestamps[i] = timestamps[j];
        timestamps[j] = tmp;
      }
    }

    final FakeVectorCursor cursor = new FakeVectorCursor(timestamps, vectorSize, vectorSizeRandom);
    final VectorCursorGranularizer granularizer = VectorCursorGranularizer.create(
        cursor,
        null,
        descending ? Order.DESCENDING : Order.ASCENDING,
        granularity,
        queryInterval
    );
    Assertions.assertNotNull(granularizer);

    final Map<Interval, List<Integer>> rowsByBucket = drive(cursor, granularizer);

    // Expected buckets, in the order that they should be visited.
    final List<Interval> expectedBuckets = new ArrayList<>();
    granularity.getIterable(queryInterval).forEach(expectedBuckets::add);
    if (descending) {
      Collections.reverse(expectedBuckets);
    }
    Assertions.assertEquals(expectedBuckets, new ArrayList<>(rowsByBucket.keySet()));

    int totalRows = 0;
    for (final Interval bucket : expectedBuckets) {
      final List<Integer> expectedRows = new ArrayList<>();
      for (int row = 0; row < timestamps.length; row++) {
        if (bucket.contains(timestamps[row])) {
          expectedRows.add(row);
        }
      }
      Assertions.assertEquals(expectedRows, rowsByBucket.get(bucket), "rows of bucket " + bucket);
      totalRows += expectedRows.size();
    }

    // Every row was in some bucket, and the cursor was read to its end.
    Assertions.assertEquals(timestamps.length, totalRows);
    Assertions.assertTrue(cursor.isDone());

    return rowsByBucket;
  }

  /**
   * Uses a granularizer in the way that the vectorized timeseries engine does.
   */
  private static Map<Interval, List<Integer>> drive(
      final FakeVectorCursor cursor,
      final VectorCursorGranularizer granularizer
  )
  {
    final Map<Interval, List<Integer>> rowsByBucket = new LinkedHashMap<>();

    for (final Interval bucketInterval : granularizer.getBucketIterable()) {
      final List<Integer> rows = new ArrayList<>();
      Assertions.assertNull(rowsByBucket.put(bucketInterval, rows), "bucket visited twice");

      while (!cursor.isDone()) {
        granularizer.setCurrentOffsets(bucketInterval);

        Assertions.assertTrue(granularizer.getStartOffset() >= 0);
        Assertions.assertTrue(granularizer.getStartOffset() <= granularizer.getEndOffset());
        Assertions.assertTrue(granularizer.getEndOffset() <= cursor.getCurrentVectorSize());

        for (int i = granularizer.getStartOffset(); i < granularizer.getEndOffset(); i++) {
          rows.add(cursor.getCurrentVectorStart() + i);
        }

        if (!granularizer.advanceCursorWithinBucket()) {
          break;
        }
      }
    }

    return rowsByBucket;
  }

  /**
   * Cursor over a "__time" column only. Like real cursors, it reuses a single array for the time vector, and the
   * array may hold stale values past the current vector size.
   */
  private static class FakeVectorCursor implements VectorCursor
  {
    private final long[] timestamps;
    private final int maxVectorSize;
    private final long[] timeVector;
    @Nullable
    private final Random vectorSizeRandom;
    private int currentVectorStart = 0;
    private int currentVectorSize;
    private int numTimeSelectors = 0;

    private FakeVectorCursor(final long[] timestamps, final int maxVectorSize)
    {
      this(timestamps, maxVectorSize, null);
    }

    /**
     * @param vectorSizeRandom if nonnull, vectors have random sizes between 1 and "maxVectorSize", as the vectors of
     *                         cursors with filters do. If null, all vectors but the last one have "maxVectorSize" rows.
     */
    private FakeVectorCursor(
        final long[] timestamps,
        final int maxVectorSize,
        @Nullable final Random vectorSizeRandom
    )
    {
      this.timestamps = timestamps;
      this.maxVectorSize = maxVectorSize;
      this.timeVector = new long[maxVectorSize];
      this.vectorSizeRandom = vectorSizeRandom;
      this.currentVectorSize = nextVectorSize();
    }

    private int nextVectorSize()
    {
      final int size = vectorSizeRandom == null ? maxVectorSize : 1 + vectorSizeRandom.nextInt(maxVectorSize);
      return Math.min(size, timestamps.length - currentVectorStart);
    }

    private int getCurrentVectorStart()
    {
      return currentVectorStart;
    }

    @Override
    public VectorColumnSelectorFactory getColumnSelectorFactory()
    {
      return new VectorColumnSelectorFactory()
      {
        @Override
        public ReadableVectorInspector getReadableVectorInspector()
        {
          throw new UnsupportedOperationException();
        }

        @Override
        public SingleValueDimensionVectorSelector makeSingleValueDimensionSelector(final DimensionSpec dimensionSpec)
        {
          throw new UnsupportedOperationException();
        }

        @Override
        public MultiValueDimensionVectorSelector makeMultiValueDimensionSelector(final DimensionSpec dimensionSpec)
        {
          throw new UnsupportedOperationException();
        }

        @Override
        public VectorValueSelector makeValueSelector(final String column)
        {
          Assertions.assertEquals(ColumnHolder.TIME_COLUMN_NAME, column);
          numTimeSelectors++;
          return new TimeSelector();
        }

        @Override
        public VectorObjectSelector makeObjectSelector(final String column)
        {
          throw new UnsupportedOperationException();
        }

        @Nullable
        @Override
        public ColumnCapabilities getColumnCapabilities(final String column)
        {
          throw new UnsupportedOperationException();
        }
      };
    }

    @Override
    public void advance()
    {
      Assertions.assertFalse(isDone(), "advanced past the end");
      currentVectorStart += currentVectorSize;
      currentVectorSize = nextVectorSize();
    }

    @Override
    public boolean isDone()
    {
      return currentVectorStart >= timestamps.length;
    }

    @Override
    public void reset()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getMaxVectorSize()
    {
      return maxVectorSize;
    }

    @Override
    public int getCurrentVectorSize()
    {
      return currentVectorSize;
    }

    private class TimeSelector implements VectorValueSelector
    {
      @Override
      public long[] getLongVector()
      {
        Assertions.assertFalse(isDone(), "read past the end");
        final int size = getCurrentVectorSize();
        System.arraycopy(timestamps, currentVectorStart, timeVector, 0, size);
        // Values past the current vector size must not be used. Fill them with extreme values, which would change
        // the end of a bucket if they were.
        for (int i = size; i < maxVectorSize; i++) {
          timeVector[i] = (i % 2 == 0) ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        return timeVector;
      }

      @Override
      public float[] getFloatVector()
      {
        throw new UnsupportedOperationException();
      }

      @Override
      public double[] getDoubleVector()
      {
        throw new UnsupportedOperationException();
      }

      @Nullable
      @Override
      public boolean[] getNullVector()
      {
        return null;
      }

      @Override
      public int getMaxVectorSize()
      {
        return maxVectorSize;
      }

      @Override
      public int getCurrentVectorSize()
      {
        return FakeVectorCursor.this.getCurrentVectorSize();
      }
    }
  }
}
