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

package org.apache.druid.segment;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.BitmapSerdeFactory;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.data.Offset;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.historical.HistoricalCursor;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;
import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;

/**
 * Tests that the non-vectorized cursor of {@link QueryableIndexCursorHolder} returns exactly the rows of the query
 * interval, in the right order, for a time-ordered segment that the interval covers only partly.
 */
public class QueryableIndexCursorHolderIntervalTest
{
  private static final int NUM_ROWS = 1000;
  private static final int ROWS_PER_TIMESTAMP = 4;
  private static final long TIMESTAMP_STEP = 10;
  private static final long MIN_TIME = DateTimes.of("2000-01-01").getMillis();
  private static final long MAX_TIME = timestampOf(NUM_ROWS - 1);

  /**
   * "even" matches half of the rows and "rare" matches 1% of them, which puts them on either side of
   * {@link QueryableIndexCursorHolder#maxBitmapSizeForTimestampChecks}.
   */
  private static final int RARE_CARDINALITY = 100;
  private static final long ID_RANGE_LOWER = 100;
  private static final long ID_RANGE_UPPER = 900;

  private static final Map<String, Interval> INTERVALS = new LinkedHashMap<>();
  private static final Map<String, TestFilter> FILTERS = new LinkedHashMap<>();

  static {
    INTERVALS.put("eternity", Intervals.ETERNITY);
    INTERVALS.put("exactly the data", Intervals.utc(MIN_TIME, MAX_TIME + 1));
    INTERVALS.put("start of the data", Intervals.utc(MIN_TIME, MIN_TIME + 500));
    INTERVALS.put("start of the data, from before it", Intervals.utc(MIN_TIME - 1000, MIN_TIME + 500));
    INTERVALS.put("middle, bounds on duplicated timestamps", Intervals.utc(MIN_TIME + 1000, MIN_TIME + 1500));
    INTERVALS.put("middle, bounds between timestamps", Intervals.utc(MIN_TIME + 1005, MIN_TIME + 1495));
    INTERVALS.put("end of the data", Intervals.utc(MIN_TIME + 2000, MAX_TIME + 1));
    INTERVALS.put("end of the data, to after it", Intervals.utc(MIN_TIME + 2000, MAX_TIME + 5000));
    INTERVALS.put("end of the data, excluding the last timestamp", Intervals.utc(MIN_TIME + 2000, MAX_TIME));
    INTERVALS.put("single timestamp", Intervals.utc(MIN_TIME + 1000, MIN_TIME + 1001));
    INTERVALS.put("first timestamp only", Intervals.utc(MIN_TIME - 1000, MIN_TIME + 1));
    INTERVALS.put("last timestamp only", Intervals.utc(MAX_TIME, MAX_TIME + 1));
    INTERVALS.put("empty, between timestamps", Intervals.utc(MIN_TIME + 1001, MIN_TIME + 1009));
    INTERVALS.put("empty, before the data", Intervals.utc(MIN_TIME - 1000, MIN_TIME));
    INTERVALS.put("empty, after the data", Intervals.utc(MAX_TIME + 1, MAX_TIME + 1000));
    INTERVALS.put("empty, zero length", Intervals.utc(MIN_TIME + 1000, MIN_TIME + 1000));

    final Filter even = new EqualityFilter("even", ColumnType.STRING, "0", null);
    final Filter rare = new EqualityFilter("rare", ColumnType.STRING, "7", null);
    final Filter idRange = new RangeFilter("id", ColumnType.LONG, ID_RANGE_LOWER, ID_RANGE_UPPER, false, true, null);
    final IntPredicate evenPredicate = id -> id % 2 == 0;
    final IntPredicate rarePredicate = id -> id % RARE_CARDINALITY == 7;
    final IntPredicate idRangePredicate = id -> id >= ID_RANGE_LOWER && id < ID_RANGE_UPPER;

    FILTERS.put(
        "no filter",
        new TestFilter(null, id -> true, SimpleAscendingOffset.class, SimpleDescendingOffset.class)
    );
    FILTERS.put(
        "index, many rows",
        new TestFilter(even, evenPredicate, BitmapOffset.class, BitmapOffset.class)
    );
    FILTERS.put(
        "index, few rows",
        new TestFilter(
            rare,
            rarePredicate,
            QueryableIndexCursorHolder.AscendingTimestampCheckingOffset.class,
            QueryableIndexCursorHolder.DescendingTimestampCheckingOffset.class
        )
    );
    FILTERS.put(
        "matcher",
        new TestFilter(idRange, idRangePredicate, FilteredOffset.class, FilteredOffset.class)
    );
    FILTERS.put(
        "index with many rows and matcher",
        new TestFilter(
            new AndFilter(ImmutableList.of(even, idRange)),
            evenPredicate.and(idRangePredicate),
            FilteredOffset.class,
            FilteredOffset.class
        )
    );
    FILTERS.put(
        "index with few rows and matcher",
        new TestFilter(
            new AndFilter(ImmutableList.of(rare, idRange)),
            rarePredicate.and(idRangePredicate),
            FilteredOffset.class,
            FilteredOffset.class
        )
    );
  }

  @TempDir
  static File tempDir;

  /**
   * The same rows, with each kind of bitmap index. Only Roaring bitmaps have iterators that can skip to an offset.
   */
  private static final Map<String, QueryableIndex> INDEXES = new LinkedHashMap<>();

  @BeforeAll
  public static void setUpClass()
  {
    final List<InputRow> rows = new ArrayList<>();
    for (int id = 0; id < NUM_ROWS; id++) {
      rows.add(
          new MapBasedInputRow(
              timestampOf(id),
              ImmutableList.of("id", "even", "rare"),
              ImmutableMap.of(
                  "id", (long) id,
                  "even", String.valueOf(id % 2),
                  "rare", String.valueOf(id % RARE_CARDINALITY)
              )
          )
      );
    }

    // "id" is the first dimension, so that rows with the same timestamp are stored in order of "id".
    final IncrementalIndexSchema schema =
        IncrementalIndexSchema.builder()
                              .withDimensionsSpec(
                                  DimensionsSpec.builder()
                                                .setDimensions(
                                                    ImmutableList.of(
                                                        new LongDimensionSchema("id"),
                                                        new StringDimensionSchema("even"),
                                                        new StringDimensionSchema("rare")
                                                    )
                                                )
                                                .build()
                              )
                              .withRollup(false)
                              .withMinTimestamp(MIN_TIME)
                              .build();

    INDEXES.put("roaring", buildIndex(schema, rows, RoaringBitmapSerdeFactory.getInstance(), "roaring"));
    INDEXES.put("concise", buildIndex(schema, rows, new ConciseBitmapSerdeFactory(), "concise"));
  }

  private static QueryableIndex buildIndex(
      final IncrementalIndexSchema schema,
      final List<InputRow> rows,
      final BitmapSerdeFactory bitmapSerdeFactory,
      final String name
  )
  {
    return IndexBuilder.create()
                       .tmpDir(new File(tempDir, name))
                       .schema(schema)
                       .indexSpec(IndexSpec.builder().withBitmapSerdeFactory(bitmapSerdeFactory).build())
                       .rows(rows)
                       .buildMMappedIndex();
  }

  @AfterAll
  public static void tearDownClass()
  {
    for (QueryableIndex index : INDEXES.values()) {
      index.close();
    }
    INDEXES.clear();
  }

  @Test
  public void testFiltersCoverBothWaysOfApplyingTheInterval()
  {
    final int maxBitmapSize = QueryableIndexCursorHolder.maxBitmapSizeForTimestampChecks(NUM_ROWS);
    for (QueryableIndex index : INDEXES.values()) {
      Assertions.assertEquals(NUM_ROWS, index.getNumRows());
    }
    Assertions.assertTrue(NUM_ROWS / 2 > maxBitmapSize);
    Assertions.assertTrue(NUM_ROWS / RARE_CARDINALITY <= maxBitmapSize);
  }

  @Test
  public void testMaxBitmapSizeForTimestampChecks()
  {
    Assertions.assertEquals(0, QueryableIndexCursorHolder.maxBitmapSizeForTimestampChecks(0));
    Assertions.assertEquals(2, QueryableIndexCursorHolder.maxBitmapSizeForTimestampChecks(1));
    Assertions.assertEquals(20, QueryableIndexCursorHolder.maxBitmapSizeForTimestampChecks(1000));
    Assertions.assertEquals(62, QueryableIndexCursorHolder.maxBitmapSizeForTimestampChecks(Integer.MAX_VALUE));
  }

  @Test
  public void testAscending()
  {
    for (Map.Entry<String, QueryableIndex> index : INDEXES.entrySet()) {
      for (Map.Entry<String, Interval> interval : INTERVALS.entrySet()) {
        for (Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
          verify(
              index.getKey(),
              index.getValue(),
              interval.getKey(),
              interval.getValue(),
              filter.getKey(),
              filter.getValue(),
              false
          );
        }
      }
    }
  }

  @Test
  public void testDescending()
  {
    for (Map.Entry<String, QueryableIndex> index : INDEXES.entrySet()) {
      for (Map.Entry<String, Interval> interval : INTERVALS.entrySet()) {
        for (Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
          verify(
              index.getKey(),
              index.getValue(),
              interval.getKey(),
              interval.getValue(),
              filter.getKey(),
              filter.getValue(),
              true
          );
        }
      }
    }
  }

  private static void verify(
      final String indexName,
      final QueryableIndex index,
      final String intervalName,
      final Interval interval,
      final String filterName,
      final TestFilter filter,
      final boolean descending
  )
  {
    final String message = StringUtils.format(
        "index[%s], interval[%s], filter[%s], descending[%s]",
        indexName,
        intervalName,
        filterName,
        descending
    );

    final List<Long> expected = new ArrayList<>();
    for (int id = 0; id < NUM_ROWS; id++) {
      if (interval.contains(timestampOf(id)) && filter.predicate.test(id)) {
        expected.add((long) id);
      }
    }
    if (descending) {
      Collections.reverse(expected);
    }

    final CursorBuildSpec.CursorBuildSpecBuilder builder =
        CursorBuildSpec.builder().setInterval(interval).setFilter(filter.filter);
    if (descending) {
      builder.setPreferredOrdering(Cursors.descendingTimeOrder());
    }

    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(builder.build())) {
      final Cursor cursor = holder.asCursor();

      // Check that the cursor applies the interval and the filter in the way that this case is meant to cover.
      Assertions.assertInstanceOf(HistoricalCursor.class, cursor, message);
      Assertions.assertSame(
          descending ? filter.descendingOffsetClass : filter.ascendingOffsetClass,
          ((HistoricalCursor) cursor).getOffset().getClass(),
          message
      );

      final ColumnSelectorFactory selectorFactory = cursor.getColumnSelectorFactory();
      final ColumnValueSelector<?> idSelector = selectorFactory.makeColumnValueSelector("id");
      final ColumnValueSelector<?> timeSelector = selectorFactory.makeColumnValueSelector("__time");

      Assertions.assertEquals(expected, readIds(cursor, idSelector, timeSelector, Integer.MAX_VALUE), message);

      // A reset cursor starts again from the first row of the interval, whether or not it was read to the end.
      cursor.reset();
      final int partialSize = expected.size() / 2;
      Assertions.assertEquals(
          expected.subList(0, partialSize),
          readIds(cursor, idSelector, timeSelector, partialSize),
          message
      );

      cursor.reset();
      Assertions.assertEquals(expected, readIds(cursor, idSelector, timeSelector, Integer.MAX_VALUE), message);
    }

    // The vectorized cursor finds the rows of the interval in the same way, and must return the same rows.
    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(builder.build())) {
      Assertions.assertTrue(holder.canVectorize(), message);
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorValueSelector idSelector = cursor.getColumnSelectorFactory().makeValueSelector("id");
      final List<Long> ids = new ArrayList<>();
      while (!cursor.isDone()) {
        final long[] vector = idSelector.getLongVector();
        for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
          ids.add(vector[i]);
        }
        cursor.advance();
      }
      Assertions.assertEquals(expected, ids, message);
    }
  }

  /**
   * Reads up to "limit" rows from the cursor, and returns their ids. Also checks that the timestamp that the cursor
   * returns for a row is the timestamp of the row with that id.
   */
  private static List<Long> readIds(
      final Cursor cursor,
      final ColumnValueSelector<?> idSelector,
      final ColumnValueSelector<?> timeSelector,
      final int limit
  )
  {
    final List<Long> ids = new ArrayList<>();
    while (ids.size() < limit && !cursor.isDone()) {
      final long id = idSelector.getLong();
      Assertions.assertEquals(timestampOf((int) id), timeSelector.getLong());
      ids.add(id);
      cursor.advance();
    }
    return ids;
  }

  private static long timestampOf(final int id)
  {
    return MIN_TIME + (id / ROWS_PER_TIMESTAMP) * TIMESTAMP_STEP;
  }

  private static class TestFilter
  {
    @Nullable
    private final Filter filter;
    private final IntPredicate predicate;
    private final Class<? extends Offset> ascendingOffsetClass;
    private final Class<? extends Offset> descendingOffsetClass;

    private TestFilter(
        @Nullable final Filter filter,
        final IntPredicate predicate,
        final Class<? extends Offset> ascendingOffsetClass,
        final Class<? extends Offset> descendingOffsetClass
    )
    {
      this.filter = filter;
      this.predicate = predicate;
      this.ascendingOffsetClass = ascendingOffsetClass;
      this.descendingOffsetClass = descendingOffsetClass;
    }
  }
}
