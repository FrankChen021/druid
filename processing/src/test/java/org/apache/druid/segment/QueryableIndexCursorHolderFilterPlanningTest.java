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
import org.apache.druid.query.DefaultQueryMetrics;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.FilterBundle;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.RegexDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.Offset;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.filter.LikeFilter;
import org.apache.druid.segment.filter.NotFilter;
import org.apache.druid.segment.filter.OrFilter;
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
 * Tests that {@link QueryableIndexCursorHolder} plans the filter of a time-ordered segment for the rows of the query
 * interval, rather than for all the rows of the segment: an index that is computed by scanning the dictionary of a
 * column is skipped, in favor of a matcher, when the interval has fewer rows than the scan would visit. Also tests
 * that the rows of the cursors are the same whichever way the filter is planned.
 */
public class QueryableIndexCursorHolderFilterPlanningTest
{
  private static final int NUM_ROWS = 2000;
  private static final long TIMESTAMP_STEP = 10;
  private static final long MIN_TIME = DateTimes.of("2000-01-01").getMillis();
  private static final long MAX_TIME = timestampOf(NUM_ROWS - 1);

  /**
   * Number of values of the column "few". The column "unique" has a different value in every row.
   */
  private static final int FEW_CARDINALITY = 7;
  private static final int RANGE_LOWER = 500;
  private static final int RANGE_UPPER = 1500;

  /**
   * Rows 1000 to 1099: fewer rows than "unique" has values, and than {@link #RANGE_UPPER} - {@link #RANGE_LOWER}, but
   * more rows than "few" has values.
   */
  private static final Interval NARROW_INTERVAL = Intervals.utc(timestampOf(1000), timestampOf(1100));
  private static final int NARROW_INTERVAL_ROWS = 100;

  private static final Map<String, Interval> INTERVALS = new LinkedHashMap<>();
  private static final Map<String, TestFilter> FILTERS = new LinkedHashMap<>();

  static {
    INTERVALS.put("eternity", Intervals.ETERNITY);
    INTERVALS.put("exactly the data", Intervals.utc(MIN_TIME, MAX_TIME + 1));
    INTERVALS.put("narrow", NARROW_INTERVAL);
    INTERVALS.put("start of the data", Intervals.utc(MIN_TIME - 1000, timestampOf(50)));
    INTERVALS.put("end of the data", Intervals.utc(timestampOf(1950), MAX_TIME + 1000));
    INTERVALS.put("all but the first row", Intervals.utc(timestampOf(1), MAX_TIME + 1));
    INTERVALS.put("all but the last row", Intervals.utc(MIN_TIME, MAX_TIME));
    INTERVALS.put("single row", Intervals.utc(timestampOf(1237), timestampOf(1238)));
    INTERVALS.put("empty, between rows", Intervals.utc(timestampOf(1000) + 1, timestampOf(1001)));
    INTERVALS.put("empty, before the data", Intervals.utc(MIN_TIME - 1000, MIN_TIME));
    INTERVALS.put("empty, after the data", Intervals.utc(MAX_TIME + 1, MAX_TIME + 1000));

    final Filter likeUnique = new LikeDimFilter("unique", "%7", null, null).toFilter();
    final Filter regexUnique = new RegexDimFilter("unique", "7$", null).toFilter();
    final Filter rangeUnique = new RangeFilter(
        "unique",
        ColumnType.STRING,
        uniqueValueOf(RANGE_LOWER),
        uniqueValueOf(RANGE_UPPER),
        false,
        true,
        null
    );
    final Filter likeFew = new LikeDimFilter("few", "%3", null, null).toFilter();
    final Filter equalsFew = new EqualityFilter("few", ColumnType.STRING, "3", null);
    final Filter equalsUnique = new EqualityFilter("unique", ColumnType.STRING, uniqueValueOf(1057), null);
    final Filter likeUniqueNotVectorizable = new LikeFilter(
        "unique",
        null,
        LikeDimFilter.LikeMatcher.from("%7", null),
        null
    )
    {
      @Override
      public boolean canVectorizeMatcher(final ColumnInspector inspector)
      {
        return false;
      }
    };

    final IntPredicate endsWith7 = id -> id % 10 == 7;
    final IntPredicate inRange = id -> id >= RANGE_LOWER && id < RANGE_UPPER;
    final IntPredicate fewIs3 = id -> id % FEW_CARDINALITY == 3;

    // Indexes that scan a dictionary which is larger than the narrow interval: index for the whole segment, matcher
    // for the narrow interval.
    FILTERS.put("like, many values", new TestFilter(likeUnique, endsWith7, Plan.INDEX, Plan.MATCHER));
    FILTERS.put("regex, many values", new TestFilter(regexUnique, endsWith7, Plan.INDEX, Plan.MATCHER));
    FILTERS.put("range, many values", new TestFilter(rangeUnique, inRange, Plan.INDEX, Plan.MATCHER));
    FILTERS.put(
        "not like, many values",
        new TestFilter(new NotFilter(likeUnique), endsWith7.negate(), Plan.INDEX, Plan.MATCHER)
    );

    // Indexes that are cheap whatever the interval.
    FILTERS.put("like, few values", new TestFilter(likeFew, fewIs3, Plan.INDEX, Plan.INDEX));
    FILTERS.put("equals", new TestFilter(equalsFew, fewIs3, Plan.INDEX, Plan.INDEX));

    // "equals" is computed first, and leaves fewer rows than "unique" has values, whatever the interval.
    FILTERS.put(
        "equals and like",
        new TestFilter(
            new AndFilter(ImmutableList.of(likeUnique, equalsFew)),
            endsWith7.and(fewIs3),
            Plan.INDEX_AND_MATCHER,
            Plan.INDEX_AND_MATCHER
        )
    );
    // An index that matches a single row: so few that the non-vectorized cursor checks the timestamp of that row
    // rather than search for the rows of the interval, unless the interval was searched for to plan another filter.
    FILTERS.put("equals, single row", new TestFilter(equalsUnique, id -> id == 1057, Plan.INDEX, Plan.INDEX));
    FILTERS.put(
        "equals single row and like",
        new TestFilter(
            new AndFilter(ImmutableList.of(likeUnique, equalsUnique)),
            id -> id == 1057,
            Plan.INDEX_AND_MATCHER,
            Plan.INDEX_AND_MATCHER
        )
    );
    FILTERS.put(
        "equals single row or like",
        new TestFilter(
            new OrFilter(ImmutableList.of(likeUnique, new EqualityFilter("unique", ColumnType.STRING, "v1050", null))),
            endsWith7.or(id -> id == 1050),
            Plan.MATCHER,
            Plan.MATCHER
        )
    );
    // "equals" is computed first, and the rows it leaves are fewer than "unique" has values, whatever the interval.
    // An OR of an index and a matcher is a matcher.
    FILTERS.put(
        "equals or like",
        new TestFilter(
            new OrFilter(ImmutableList.of(likeUnique, equalsFew)),
            endsWith7.or(fewIs3),
            Plan.MATCHER,
            Plan.MATCHER
        )
    );

    // A filter whose matcher cannot be vectorized is planned for the whole segment, so that its index is computed and
    // the cursor can be vectorized, as before.
    FILTERS.put(
        "like, many values, matcher not vectorizable",
        new TestFilter(likeUniqueNotVectorizable, endsWith7, Plan.INDEX, Plan.INDEX)
    );
    FILTERS.put(
        "not like, many values, matcher not vectorizable",
        new TestFilter(
            new NotFilter(likeUniqueNotVectorizable),
            endsWith7.negate(),
            Plan.INDEX,
            Plan.INDEX
        )
    );
    FILTERS.put(
        "equals and like, matcher not vectorizable",
        new TestFilter(
            new AndFilter(ImmutableList.of(likeUniqueNotVectorizable, equalsFew)),
            endsWith7.and(fewIs3),
            null,
            null
        )
    );
  }

  @TempDir
  static File tempDir;

  private static QueryableIndex index;

  @BeforeAll
  public static void setUpClass()
  {
    final List<InputRow> rows = new ArrayList<>();
    for (int id = 0; id < NUM_ROWS; id++) {
      rows.add(
          new MapBasedInputRow(
              timestampOf(id),
              ImmutableList.of("id", "unique", "few"),
              ImmutableMap.of(
                  "id", (long) id,
                  "unique", uniqueValueOf(id),
                  "few", String.valueOf(id % FEW_CARDINALITY)
              )
          )
      );
    }

    final IncrementalIndexSchema schema =
        IncrementalIndexSchema.builder()
                              .withDimensionsSpec(
                                  DimensionsSpec.builder()
                                                .setDimensions(
                                                    ImmutableList.of(
                                                        new LongDimensionSchema("id"),
                                                        new StringDimensionSchema("unique"),
                                                        new StringDimensionSchema("few")
                                                    )
                                                )
                                                .build()
                              )
                              .withRollup(false)
                              .withMinTimestamp(MIN_TIME)
                              .build();

    index = IndexBuilder.create().tmpDir(tempDir).schema(schema).rows(rows).buildMMappedIndex();
  }

  @AfterAll
  public static void tearDownClass()
  {
    if (index != null) {
      index.close();
      index = null;
    }
  }

  @Test
  public void testSegmentIsWhatTheCasesAssume()
  {
    Assertions.assertEquals(NUM_ROWS, index.getNumRows());
    Assertions.assertEquals(MIN_TIME, index.getDataInterval().getStartMillis());

    int narrowIntervalRows = 0;
    for (int id = 0; id < NUM_ROWS; id++) {
      if (NARROW_INTERVAL.contains(timestampOf(id))) {
        narrowIntervalRows++;
      }
    }
    Assertions.assertEquals(NARROW_INTERVAL_ROWS, narrowIntervalRows);
    Assertions.assertTrue(NARROW_INTERVAL_ROWS < RANGE_UPPER - RANGE_LOWER);
    Assertions.assertTrue(NARROW_INTERVAL_ROWS > FEW_CARDINALITY);
  }

  /**
   * With the whole segment in the interval, filters are planned as they were before the interval was considered.
   */
  @Test
  public void testPlanForWholeSegment()
  {
    for (final Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
      if (filter.getValue().wholeSegmentPlan != null) {
        for (final String intervalName : ImmutableList.of("eternity", "exactly the data")) {
          Assertions.assertEquals(
              filter.getValue().wholeSegmentPlan,
              plan(INTERVALS.get(intervalName), filter.getValue().filter, false),
              StringUtils.format("interval[%s], filter[%s]", intervalName, filter.getKey())
          );
        }
      }
    }
  }

  @Test
  public void testPlanForNarrowInterval()
  {
    for (final Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
      if (filter.getValue().narrowIntervalPlan != null) {
        for (final boolean descending : new boolean[]{false, true}) {
          Assertions.assertEquals(
              filter.getValue().narrowIntervalPlan,
              plan(NARROW_INTERVAL, filter.getValue().filter, descending),
              StringUtils.format("filter[%s], descending[%s]", filter.getKey(), descending)
          );
        }
      }
    }
  }

  /**
   * An interval that leaves out a single row has fewer rows than "unique" has values, so the scan of its dictionary
   * is skipped; but it has more rows than the range has values.
   */
  @Test
  public void testPlanForIntervalThatLeavesOutOneRow()
  {
    for (final String intervalName : ImmutableList.of("all but the first row", "all but the last row")) {
      final Interval interval = INTERVALS.get(intervalName);
      Assertions.assertEquals(Plan.MATCHER, plan(interval, FILTERS.get("like, many values").filter, false));
      Assertions.assertEquals(Plan.INDEX, plan(interval, FILTERS.get("range, many values").filter, false));
      Assertions.assertEquals(Plan.INDEX, plan(interval, FILTERS.get("like, few values").filter, false));
    }
  }

  @Test
  public void testRowsAscending()
  {
    for (final Map.Entry<String, Interval> interval : INTERVALS.entrySet()) {
      for (final Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
        verifyRows(interval.getKey(), interval.getValue(), filter.getKey(), filter.getValue(), false);
      }
    }
  }

  /**
   * Without "cursorAutoArrangeFilters" the filters are planned in the order they are written, for the rows of the
   * interval too.
   */
  @Test
  public void testWithoutAutoArrangeFilters()
  {
    final QueryContext context = QueryContext.of(
        ImmutableMap.of(QueryContextParameters.CURSOR_AUTO_ARRANGE_FILTERS.getName(), false)
    );
    for (final Map.Entry<String, Interval> interval : INTERVALS.entrySet()) {
      for (final Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
        final String message = StringUtils.format("interval[%s], filter[%s]", interval.getKey(), filter.getKey());
        final CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                                         .setInterval(interval.getValue())
                                                         .setFilter(filter.getValue().filter)
                                                         .setQueryContext(context)
                                                         .build();
        final List<Long> expected = expectedIds(interval.getValue(), filter.getValue(), false);
        try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(buildSpec)) {
          Assertions.assertEquals(expected, readIds(holder.asCursor(), message), message);
          if (holder.canVectorize()) {
            Assertions.assertEquals(expected, readIds(holder.asVectorCursor()), message);
          }
        }
      }
    }

    final CursorBuildSpec narrowBuildSpec = CursorBuildSpec.builder()
                                                           .setInterval(NARROW_INTERVAL)
                                                           .setFilter(FILTERS.get("like, many values").filter)
                                                           .setQueryContext(context)
                                                           .build();
    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(narrowBuildSpec)) {
      // A filter that has no index is applied by a FilteredOffset.
      Assertions.assertInstanceOf(FilteredOffset.class, ((HistoricalCursor) holder.asCursor()).getOffset());
    }
  }

  /**
   * The time column is only searched, to plan the filter, for a filter that has an index which could be skipped. A
   * filter whose indexes are all cheap is planned without it, which shows in how the non-vectorized cursor applies the
   * interval to an index that matches few rows.
   */
  @Test
  public void testIntervalIsNotSearchedForCheapIndexes()
  {
    Assertions.assertTrue(1 <= QueryableIndexCursorHolder.maxBitmapSizeForTimestampChecks(NUM_ROWS));

    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        buildSpec(NARROW_INTERVAL, FILTERS.get("equals, single row").filter, false, null)
    )) {
      Assertions.assertSame(
          QueryableIndexCursorHolder.AscendingTimestampCheckingOffset.class,
          ((HistoricalCursor) holder.asCursor()).getOffset().getClass()
      );
    }

    // An AND with a filter that has no index does not make the cheap index costly. The matcher of the other filter
    // wraps the offset of the index.
    final Filter idRange = new RangeFilter("id", ColumnType.LONG, 0L, 2000L, false, true, null);
    final Filter filter = new AndFilter(ImmutableList.of(FILTERS.get("equals, single row").filter, idRange));
    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        buildSpec(NARROW_INTERVAL, filter, false, null)
    )) {
      final Offset offset = ((HistoricalCursor) holder.asCursor()).getOffset();
      Assertions.assertInstanceOf(FilteredOffset.class, offset);
      Assertions.assertSame(
          QueryableIndexCursorHolder.AscendingTimestampCheckingOffset.class,
          ((FilteredOffset) offset).getBaseOffset().getClass()
      );
    }
  }

  /**
   * When the time column was searched to plan the filter, the non-vectorized cursor uses the offsets that were found,
   * even for an index that matches few rows.
   */
  @Test
  public void testOffsetsFoundForPlanningAreUsedByCursor()
  {
    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        buildSpec(NARROW_INTERVAL, FILTERS.get("equals single row and like").filter, false, null)
    )) {
      final Offset offset = ((HistoricalCursor) holder.asCursor()).getOffset();
      Assertions.assertInstanceOf(FilteredOffset.class, offset);
      Assertions.assertSame(BitmapOffset.class, ((FilteredOffset) offset).getBaseOffset().getClass());
    }
  }

  @Test
  public void testRowsDescending()
  {
    for (final Map.Entry<String, Interval> interval : INTERVALS.entrySet()) {
      for (final Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
        verifyRows(interval.getKey(), interval.getValue(), filter.getKey(), filter.getValue(), true);
      }
    }
  }

  /**
   * A filter that has a part whose matcher cannot be vectorized must not stop the cursor from being vectorized when
   * all of its indexes can be computed, whatever the interval.
   */
  @Test
  public void testFilterWithMatcherThatCannotBeVectorizedStillVectorizes()
  {
    for (final String filterName : ImmutableList.of(
        "like, many values, matcher not vectorizable",
        "not like, many values, matcher not vectorizable"
    )) {
      final Filter filter = FILTERS.get(filterName).filter;
      for (final Map.Entry<String, Interval> interval : INTERVALS.entrySet()) {
        final CursorBuildSpec buildSpec = buildSpec(interval.getValue(), filter, false, null);
        try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(buildSpec)) {
          Assertions.assertTrue(holder.canVectorize(), filterName + ", " + interval.getKey());
        }
      }
    }
  }

  /**
   * The cursors of one holder share the plan of the filter and the offsets of the interval, in whichever order they
   * are made.
   */
  @Test
  public void testCursorsOfOneHolder()
  {
    for (final Map.Entry<String, TestFilter> filter : FILTERS.entrySet()) {
      final List<Long> expected = expectedIds(NARROW_INTERVAL, filter.getValue(), false);
      for (final boolean vectorFirst : new boolean[]{false, true}) {
        final String message = StringUtils.format("filter[%s], vectorFirst[%s]", filter.getKey(), vectorFirst);
        try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
            buildSpec(NARROW_INTERVAL, filter.getValue().filter, false, null)
        )) {
          final boolean canVectorize = holder.canVectorize();
          if (vectorFirst && canVectorize) {
            Assertions.assertEquals(expected, readIds(holder.asVectorCursor()), message);
          }
          Assertions.assertEquals(expected, readIds(holder.asCursor(), message), message);
          Assertions.assertEquals(expected, readIds(holder.asCursor(), message), message);
          Assertions.assertEquals(canVectorize, holder.canVectorize(), message);
          if (canVectorize) {
            Assertions.assertEquals(expected, readIds(holder.asVectorCursor()), message);
          }
        }
      }
    }
  }

  private static void verifyRows(
      final String intervalName,
      final Interval interval,
      final String filterName,
      final TestFilter filter,
      final boolean descending
  )
  {
    final String message = StringUtils.format(
        "interval[%s], filter[%s], descending[%s]",
        intervalName,
        filterName,
        descending
    );

    final List<Long> expected = expectedIds(interval, filter, descending);

    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        buildSpec(interval, filter.filter, descending, null)
    )) {
      Assertions.assertEquals(expected, readIds(holder.asCursor(), message), message);
    }

    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        buildSpec(interval, filter.filter, descending, null)
    )) {
      if (holder.canVectorize()) {
        Assertions.assertEquals(expected, readIds(holder.asVectorCursor()), message);
      } else {
        // Only a filter with a matcher that cannot be vectorized, and that needs that matcher, is not vectorizable.
        Assertions.assertNull(filter.wholeSegmentPlan, message);
      }
    }
  }

  private static List<Long> expectedIds(final Interval interval, final TestFilter filter, final boolean descending)
  {
    final List<Long> expected = new ArrayList<>();
    for (int id = 0; id < NUM_ROWS; id++) {
      if (interval.contains(timestampOf(id)) && filter.predicate.test(id)) {
        expected.add((long) id);
      }
    }
    if (descending) {
      Collections.reverse(expected);
    }
    return expected;
  }

  /**
   * Reads the ids of the rows of the cursor. Also checks that the timestamp that the cursor returns for a row is the
   * timestamp of the row with that id.
   */
  private static List<Long> readIds(final Cursor cursor, final String message)
  {
    final ColumnSelectorFactory selectorFactory = cursor.getColumnSelectorFactory();
    final ColumnValueSelector<?> idSelector = selectorFactory.makeColumnValueSelector("id");
    final ColumnValueSelector<?> timeSelector = selectorFactory.makeColumnValueSelector("__time");
    final List<Long> ids = new ArrayList<>();
    while (!cursor.isDone()) {
      final long id = idSelector.getLong();
      Assertions.assertEquals(timestampOf((int) id), timeSelector.getLong(), message);
      ids.add(id);
      cursor.advance();
    }
    return ids;
  }

  private static List<Long> readIds(final VectorCursor cursor)
  {
    final VectorValueSelector idSelector = cursor.getColumnSelectorFactory().makeValueSelector("id");
    final List<Long> ids = new ArrayList<>();
    while (!cursor.isDone()) {
      final long[] vector = idSelector.getLongVector();
      for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
        ids.add(vector[i]);
      }
      cursor.advance();
    }
    return ids;
  }

  /**
   * Returns how the cursor holder planned the filter, as it reports it to {@link DefaultQueryMetrics#filterBundle}.
   */
  private static Plan plan(final Interval interval, final Filter filter, final boolean descending)
  {
    final List<FilterBundle.BundleInfo> infos = new ArrayList<>();
    final DefaultQueryMetrics<?> metrics = new DefaultQueryMetrics<>()
    {
      @Override
      public void filterBundle(final FilterBundle.BundleInfo bundleInfo)
      {
        infos.add(bundleInfo);
      }
    };

    try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        buildSpec(interval, filter, descending, metrics)
    )) {
      // The filter is planned when the resources of the holder are first needed.
      Assertions.assertNotNull(holder.asCursor());
    }

    Assertions.assertEquals(1, infos.size());
    final FilterBundle.BundleInfo info = infos.get(0);
    if (info.getIndex() != null) {
      return info.getMatcher() != null ? Plan.INDEX_AND_MATCHER : Plan.INDEX;
    } else {
      Assertions.assertNotNull(info.getMatcher());
      return Plan.MATCHER;
    }
  }

  private static CursorBuildSpec buildSpec(
      final Interval interval,
      final Filter filter,
      final boolean descending,
      @Nullable final DefaultQueryMetrics<?> metrics
  )
  {
    final CursorBuildSpec.CursorBuildSpecBuilder builder =
        CursorBuildSpec.builder().setInterval(interval).setFilter(filter).setQueryMetrics(metrics);
    if (descending) {
      builder.setPreferredOrdering(Cursors.descendingTimeOrder());
    }
    return builder.build();
  }

  private static long timestampOf(final int id)
  {
    return MIN_TIME + id * TIMESTAMP_STEP;
  }

  private static String uniqueValueOf(final int id)
  {
    return StringUtils.format("v%04d", id);
  }

  private enum Plan
  {
    INDEX,
    MATCHER,
    INDEX_AND_MATCHER
  }

  private static class TestFilter
  {
    private final Filter filter;
    private final IntPredicate predicate;
    /**
     * Expected plan when the interval covers the whole segment, or null to not check it.
     */
    @Nullable
    private final Plan wholeSegmentPlan;
    /**
     * Expected plan for {@link #NARROW_INTERVAL}, or null to not check it.
     */
    @Nullable
    private final Plan narrowIntervalPlan;

    private TestFilter(
        final Filter filter,
        final IntPredicate predicate,
        @Nullable final Plan wholeSegmentPlan,
        @Nullable final Plan narrowIntervalPlan
    )
    {
      this.filter = filter;
      this.predicate = predicate;
      this.wholeSegmentPlan = wholeSegmentPlan;
      this.narrowIntervalPlan = narrowIntervalPlan;
    }
  }
}
