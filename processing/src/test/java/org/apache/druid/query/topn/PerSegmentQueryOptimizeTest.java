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

package org.apache.druid.query.topn;

import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.PerSegmentQueryOptimizationContext;
import org.apache.druid.query.Query;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.AggregatorUtil;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.SuppressedAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.IntervalDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.column.ColumnHolder;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class PerSegmentQueryOptimizeTest
{
  private static final IntervalDimFilter TIME_FILTER = new IntervalDimFilter(
      ColumnHolder.TIME_COLUMN_NAME,
      Collections.singletonList(Intervals.utc(1000, 2000)),
      null
  );

  @Test
  public void testFilteredAggregatorOptimize()
  {
    LongSumAggregatorFactory longSumAggregatorFactory = new LongSumAggregatorFactory("test", "test");

    FilteredAggregatorFactory aggregatorFactory = new FilteredAggregatorFactory(
        longSumAggregatorFactory,
        new IntervalDimFilter(
            ColumnHolder.TIME_COLUMN_NAME,
            Collections.singletonList(Intervals.utc(1000, 2000)),
            null
        )
    );

    Interval exclude = Intervals.utc(2000, 3000);
    Interval include = Intervals.utc(1500, 1600);
    Interval partial = Intervals.utc(1500, 2500);

    AggregatorFactory excludedAgg = aggregatorFactory.optimizeForSegment(getOptimizationContext(exclude));
    AggregatorFactory expectedSuppressedAgg = new SuppressedAggregatorFactory(longSumAggregatorFactory);
    Assertions.assertEquals(expectedSuppressedAgg, excludedAgg);

    AggregatorFactory includedAgg = aggregatorFactory.optimizeForSegment(getOptimizationContext(include));
    Assertions.assertEquals(longSumAggregatorFactory, includedAgg);

    AggregatorFactory partialAgg = aggregatorFactory.optimizeForSegment(getOptimizationContext(partial));
    AggregatorFactory expectedPartialFilteredAgg = new FilteredAggregatorFactory(
        longSumAggregatorFactory,
        new IntervalDimFilter(
            ColumnHolder.TIME_COLUMN_NAME,
            Collections.singletonList(Intervals.utc(1500, 2000)),
            null
        )
    );
    Assertions.assertEquals(expectedPartialFilteredAgg, partialAgg);
  }

  @Test
  public void testFilteredAggregatorDontOptimizeOnNonTimeColumn()
  {
    // Filter is not on __time, so no optimizations should be made.
    LongSumAggregatorFactory longSumAggregatorFactory = new LongSumAggregatorFactory("test", "test");

    FilteredAggregatorFactory aggregatorFactory = new FilteredAggregatorFactory(
        longSumAggregatorFactory,
        new IntervalDimFilter(
            "not_time",
            Collections.singletonList(Intervals.utc(1000, 2000)),
            null
        )
    );

    Interval exclude = Intervals.utc(2000, 3000);
    Interval include = Intervals.utc(1500, 1600);
    Interval partial = Intervals.utc(1500, 2500);

    AggregatorFactory excludedAgg = aggregatorFactory.optimizeForSegment(getOptimizationContext(exclude));
    Assertions.assertEquals(aggregatorFactory, excludedAgg);

    AggregatorFactory includedAgg = aggregatorFactory.optimizeForSegment(getOptimizationContext(include));
    Assertions.assertEquals(aggregatorFactory, includedAgg);

    AggregatorFactory partialAgg = aggregatorFactory.optimizeForSegment(getOptimizationContext(partial));
    Assertions.assertEquals(aggregatorFactory, partialAgg);
  }

  @Test
  public void testAggregatorUtilReturnsSameListWhenNothingChanges()
  {
    final List<AggregatorFactory> aggregators = List.of(
        new CountAggregatorFactory("cnt"),
        new LongSumAggregatorFactory("sum", "x")
    );

    Assertions.assertSame(
        aggregators,
        AggregatorUtil.optimizeForSegment(aggregators, getOptimizationContext(Intervals.utc(1500, 1600)))
    );
    final List<AggregatorFactory> noAggregators = new ArrayList<>();
    Assertions.assertSame(
        noAggregators,
        AggregatorUtil.optimizeForSegment(noAggregators, getOptimizationContext(Intervals.utc(1500, 1600)))
    );
  }

  @Test
  public void testAggregatorUtilOptimizesEachAggregatorInOrder()
  {
    // The aggregator that changes is first, in the middle, or last.
    for (int changingPosition = 0; changingPosition < 3; changingPosition++) {
      final List<AggregatorFactory> aggregators = new ArrayList<>();
      final List<AggregatorFactory> expected = new ArrayList<>();
      for (int i = 0; i < 3; i++) {
        final LongSumAggregatorFactory sum = new LongSumAggregatorFactory("sum" + i, "x");
        aggregators.add(i == changingPosition ? new FilteredAggregatorFactory(sum, TIME_FILTER) : sum);
        expected.add(sum);
      }
      final List<AggregatorFactory> original = new ArrayList<>(aggregators);

      final List<AggregatorFactory> optimized =
          AggregatorUtil.optimizeForSegment(aggregators, getOptimizationContext(Intervals.utc(1500, 1600)));

      Assertions.assertNotSame(aggregators, optimized);
      Assertions.assertEquals(expected, optimized);
      Assertions.assertEquals(original, aggregators, "input list must not be modified");
    }
  }

  @Test
  public void testQueriesReturnSameInstanceWhenNoAggregatorChanges()
  {
    final List<AggregatorFactory> aggregators = List.of(
        new CountAggregatorFactory("cnt"),
        new LongSumAggregatorFactory("sum", "x"),
        // Not a filter on __time, so there is nothing to optimize.
        new FilteredAggregatorFactory(
            new LongSumAggregatorFactory("filteredSum", "x"),
            new SelectorDimFilter("d", "a", null)
        )
    );
    final PerSegmentQueryOptimizationContext optimizationContext = getOptimizationContext(Intervals.utc(1500, 1600));

    for (final Query<?> query : makeQueries(aggregators, Map.of())) {
      Assertions.assertSame(query, query.optimizeForSegment(optimizationContext), query.getType());
    }
  }

  @Test
  public void testQueriesAreRebuiltWhenAnAggregatorChanges()
  {
    final LongSumAggregatorFactory sum = new LongSumAggregatorFactory("sum", "x");
    final List<AggregatorFactory> aggregators = List.of(
        new CountAggregatorFactory("cnt"),
        new FilteredAggregatorFactory(sum, TIME_FILTER)
    );
    // The segment is inside the interval of the filter, so the filter is dropped.
    final PerSegmentQueryOptimizationContext optimizationContext = getOptimizationContext(Intervals.utc(1500, 1600));
    final List<Query<?>> expectedQueries = makeQueries(List.of(new CountAggregatorFactory("cnt"), sum), Map.of());
    final List<Query<?>> queries = makeQueries(aggregators, Map.of());

    for (int i = 0; i < queries.size(); i++) {
      final Query<?> query = queries.get(i);
      final Query<?> optimized = query.optimizeForSegment(optimizationContext);
      Assertions.assertNotSame(query, optimized, query.getType());
      Assertions.assertEquals(expectedQueries.get(i), optimized, query.getType());
      Assertions.assertEquals(makeQueries(aggregators, Map.of()).get(i), query, "original query must not change");
    }
  }

  @Test
  public void testQueriesAreNotOptimizedWhenOptimizationIsDisabled()
  {
    final List<AggregatorFactory> aggregators = List.of(
        new FilteredAggregatorFactory(new LongSumAggregatorFactory("sum", "x"), TIME_FILTER)
    );
    final PerSegmentQueryOptimizationContext optimizationContext = getOptimizationContext(Intervals.utc(1500, 1600));

    for (final Query<?> query : makeQueries(aggregators, Map.of("optimizeAggregators", false))) {
      Assertions.assertSame(query, query.optimizeForSegment(optimizationContext), query.getType());
    }
  }

  /**
   * A groupBy, a timeseries and a topN query with the given aggregators.
   */
  private static List<Query<?>> makeQueries(
      final List<AggregatorFactory> aggregators,
      final Map<String, Object> context
  )
  {
    final MultipleIntervalSegmentSpec intervals = new MultipleIntervalSegmentSpec(List.of(Intervals.utc(0, 10_000)));
    return List.of(
        GroupByQuery.builder()
                    .setDataSource("foo")
                    .setQuerySegmentSpec(intervals)
                    .setGranularity(Granularities.ALL)
                    .setDimensions(new DefaultDimensionSpec("d", "d"))
                    .setAggregatorSpecs(aggregators)
                    .setContext(context)
                    .build(),
        Druids.newTimeseriesQueryBuilder()
              .dataSource("foo")
              .intervals(intervals)
              .granularity(Granularities.ALL)
              .aggregators(aggregators)
              .context(context)
              .build(),
        new TopNQueryBuilder()
            .dataSource("foo")
            .intervals(intervals)
            .granularity(Granularities.ALL)
            .dimension(new DefaultDimensionSpec("d", "d"))
            .metric("sum")
            .threshold(10)
            .aggregators(aggregators)
            .context(context)
            .build()
    );
  }

  private PerSegmentQueryOptimizationContext getOptimizationContext(Interval segmentInterval)
  {
    return new PerSegmentQueryOptimizationContext(
        new SegmentDescriptor(segmentInterval, "0", 0)
    );
  }
}
