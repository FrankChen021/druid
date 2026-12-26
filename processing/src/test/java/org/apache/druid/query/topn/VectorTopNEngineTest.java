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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.collections.CloseableStupidPool;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.granularity.PeriodGranularity;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.Result;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleMaxAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.HistogramAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.aggregation.post.ArithmeticPostAggregator;
import org.apache.druid.query.aggregation.post.ConstantPostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.dimension.ExtractionDimensionSpec;
import org.apache.druid.query.dimension.ListFilteredDimensionSpec;
import org.apache.druid.query.extraction.SubstringDimExtractionFn;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.ColumnComparisonDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.IncrementalIndexSegment;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * Tests that {@link TopNQueryEngine} uses {@link VectorTopNEngine} when it should, falls back to the non-vectorized
 * engine when it must, and that both give the same results.
 */
public class VectorTopNEngineTest extends InitializedNullHandlingTest
{
  private static final String FULL_INTERVAL = "1970-01-01T00:00:00.000Z/2020-01-01T00:00:00.000Z";

  private static final List<AggregatorFactory> AGGREGATORS = ImmutableList.of(
      new CountAggregatorFactory("rows"),
      new LongSumAggregatorFactory("qualityLongSum", "qualityLong"),
      new DoubleSumAggregatorFactory("index", "index"),
      new DoubleMaxAggregatorFactory("maxIndex", "index"),
      new HyperUniquesAggregatorFactory("uniques", "quality_uniques")
  );

  private static final List<PostAggregator> POST_AGGREGATORS = ImmutableList.of(
      new ArithmeticPostAggregator(
          "rowsPlusQualityLongSum",
          "+",
          ImmutableList.of(
              new FieldAccessPostAggregator("rows", "rows"),
              new FieldAccessPostAggregator("qualityLongSum", "qualityLongSum"),
              new ConstantPostAggregator("const", 1L)
          )
      )
  );

  private static CloseableStupidPool<ByteBuffer> largePool;
  private static CloseableStupidPool<ByteBuffer> tinyPool;
  private static Segment mmappedSegment;
  private static Segment nonTimeOrderedSegment;
  private static Segment incrementalSegment;

  @BeforeAll
  public static void setUpClass()
  {
    largePool = new CloseableStupidPool<>("VectorTopNEngineTest-large", () -> ByteBuffer.allocate(1_000_000));
    // Enough for the non-vectorized engine to work in multiple passes, not enough for the dictionary of "quality"
    // with the aggregators used by testFallsBackWhenBufferIsTooSmall.
    tinyPool = new CloseableStupidPool<>("VectorTopNEngineTest-tiny", () -> ByteBuffer.allocate(40));
    mmappedSegment = new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("mmapped"));
    nonTimeOrderedSegment = new QueryableIndexSegment(
        TestIndex.getNonTimeOrderedMMappedTestIndex(),
        SegmentId.dummy("nonTimeOrdered")
    );
    incrementalSegment = new IncrementalIndexSegment(
        TestIndex.getIncrementalTestIndex(),
        SegmentId.dummy("incremental")
    );
  }

  @AfterAll
  public static void tearDownClass()
  {
    // Verify that all buffers have been returned to the pools.
    Assertions.assertEquals(largePool.poolSize(), largePool.objectsCreatedCount(), "largePool objects created");
    Assertions.assertEquals(tinyPool.poolSize(), tinyPool.objectsCreatedCount(), "tinyPool objects created");
    largePool.close();
    tinyPool.close();
  }

  @Test
  public void testVectorizesNumericMetricSpec()
  {
    assertVectorized(baseQuery().metric("index").build());
    assertVectorized(baseQuery().metric(new InvertedTopNMetricSpec(new NumericTopNMetricSpec("index"))).build());
  }

  @Test
  public void testVectorizesPostAggregatorMetricSpec()
  {
    assertVectorized(baseQuery().metric("rowsPlusQualityLongSum").build());
  }

  @Test
  public void testVectorizesDimensionMetricSpecs()
  {
    for (final String previousStop : Arrays.asList(null, "entertainment", "zzz", "")) {
      assertVectorized(
          baseQuery().metric(new DimensionTopNMetricSpec(previousStop, StringComparators.LEXICOGRAPHIC)).build()
      );
      assertVectorized(
          baseQuery().metric(
              new InvertedTopNMetricSpec(new DimensionTopNMetricSpec(previousStop, StringComparators.LEXICOGRAPHIC))
          ).build()
      );
      assertVectorized(
          baseQuery().metric(new DimensionTopNMetricSpec(previousStop, StringComparators.ALPHANUMERIC)).build()
      );
      assertVectorized(baseQuery().metric(new LexicographicTopNMetricSpec(previousStop)).build());
      assertVectorized(baseQuery().metric(new AlphaNumericTopNMetricSpec(previousStop)).build());
    }
  }

  @Test
  public void testVectorizesWithGranularityAndFilter()
  {
    final TopNQuery query = baseQuery()
        .granularity(Granularities.DAY)
        .filters(new SelectorDimFilter("market", "spot", null))
        .intervals("2011-01-20T00:00:00.000Z/2011-02-10T00:00:00.000Z")
        .build();

    final List<Result<TopNResultValue>> results = assertVectorized(query);
    Assertions.assertEquals(21, results.size());
  }

  @Test
  public void testVectorizesWithTimeZoneGranularity()
  {
    final TopNQuery query = baseQuery()
        .granularity(new PeriodGranularity(new Period("P1W"), null, DateTimes.inferTzFromString("America/Los_Angeles")))
        .build();

    assertVectorized(query);
  }

  @Test
  public void testVectorizesFilteredAggregator()
  {
    final TopNQuery query = baseQuery()
        .aggregators(
            new CountAggregatorFactory("rows"),
            new FilteredAggregatorFactory(
                new LongSumAggregatorFactory("qualityLongSum", "qualityLong"),
                new SelectorDimFilter("market", "spot", null)
            )
        )
        .metric("qualityLongSum")
        .postAggregators()
        .build();

    assertVectorized(query);
  }

  @Test
  public void testVectorizesVirtualColumnInput()
  {
    final TopNQuery query = baseQuery()
        .virtualColumns(
            new ExpressionVirtualColumn("v0", "qualityLong * 2", ColumnType.LONG, ExprMacroTable.nil())
        )
        .aggregators(new LongSumAggregatorFactory("qualityLongSum", "v0"))
        .metric("qualityLongSum")
        .postAggregators()
        .build();

    assertVectorized(query);
  }

  @Test
  public void testEmptyInterval()
  {
    final TopNQuery query = baseQuery().intervals("2030-01-01/2030-01-02").build();
    assertSameResults(query, mmappedSegment, largePool, true);
  }

  @Test
  public void testVectorizesNonTimeOrderedSegment()
  {
    assertSameResults(baseQuery().build(), nonTimeOrderedSegment, largePool, true);
  }

  @Test
  public void testFallsBackWithExtractionFn()
  {
    assertNotVectorizable(
        baseQuery().dimension(
            new ExtractionDimensionSpec("quality", "quality", new SubstringDimExtractionFn(0, 1))
        ).build()
    );
  }

  @Test
  public void testFallsBackWithDecoratingDimensionSpec()
  {
    assertNotVectorizable(
        baseQuery().dimension(
            new ListFilteredDimensionSpec(
                new DefaultDimensionSpec("quality", "quality"),
                ImmutableSet.of("automotive", "business"),
                true
            )
        ).build()
    );
  }

  @Test
  public void testFallsBackWithMultiValueDimension()
  {
    assertNotVectorizable(baseQuery().dimension("placementish").build());
  }

  @Test
  public void testFallsBackWithNumericDimension()
  {
    assertNotVectorizable(
        baseQuery().dimension(new DefaultDimensionSpec("qualityLong", "quality", ColumnType.LONG)).build()
    );
  }

  @Test
  public void testFallsBackWithNonStringOutputType()
  {
    assertNotVectorizable(
        baseQuery().dimension(new DefaultDimensionSpec("qualityNumericString", "quality", ColumnType.LONG)).build()
    );
  }

  @Test
  public void testFallsBackWithMissingDimension()
  {
    assertNotVectorizable(baseQuery().dimension("nonexistent").build());
  }

  @Test
  public void testFallsBackWithExpressionVirtualColumnDimension()
  {
    assertNotVectorizable(
        baseQuery()
            .virtualColumns(
                new ExpressionVirtualColumn("v0", "concat(quality, 'x')", ColumnType.STRING, ExprMacroTable.nil())
            )
            .dimension(new DefaultDimensionSpec("v0", "quality"))
            .build()
    );
  }

  @Test
  public void testFallsBackWithNonVectorizableAggregator()
  {
    assertNotVectorizable(
        baseQuery()
            .aggregators(
                new CountAggregatorFactory("rows"),
                new HistogramAggregatorFactory("histogram", "index", ImmutableList.of(100f, 1000f))
            )
            .metric("rows")
            .postAggregators()
            .build()
    );
  }

  @Test
  public void testFallsBackWithNonVectorizableFilter()
  {
    assertNotVectorizable(
        baseQuery().filters(
            new ColumnComparisonDimFilter(
                ImmutableList.of(DefaultDimensionSpec.of("market"), DefaultDimensionSpec.of("quality"))
            )
        ).build()
    );
  }

  @Test
  public void testFallsBackWithIncrementalIndex()
  {
    final TopNQuery query = baseQuery().build();
    assertSameResults(query, incrementalSegment, largePool, false);
    assertForceFails(query, incrementalSegment);
  }

  @Test
  public void testFallsBackWhenBufferIsTooSmall()
  {
    // "quality" has 9 values and the aggregators need more than 4 bytes per value, so they cannot all fit in a buffer
    // of the tiny pool. The non-vectorized engine handles this by making multiple passes. This is not an error even
    // with vectorize = force, since whether the query can be vectorized is not a property of the query.
    final TopNQuery query = baseQuery()
        .aggregators(new LongSumAggregatorFactory("qualityLongSum", "qualityLong"))
        .metric("qualityLongSum")
        .postAggregators()
        .build();

    final List<Result<TopNResultValue>> expected = run(query, mmappedSegment, largePool, "false").results;
    for (final String vectorize : Arrays.asList("true", "force")) {
      final RunResult result = run(query, mmappedSegment, tinyPool, vectorize);
      Assertions.assertEquals(Boolean.FALSE, result.vectorized, "vectorized with vectorize = " + vectorize);
      TestHelper.assertExpectedResults(expected, result.results);
    }
  }

  @Test
  public void testFallsBackWhenAggregateMetricFirstIsPreferred()
  {
    // Not a property of the query shape that makes it non-vectorizable, so "force" does not fail.
    final TopNQuery query = baseQuery()
        .context(ImmutableMap.of(QueryContextParameters.DO_AGGREGATE_TOP_N_METRIC_FIRST.getName(), true))
        .build();

    final RunResult nonVectorized = run(query, mmappedSegment, largePool, "false");
    for (final String vectorize : Arrays.asList("true", "force")) {
      final RunResult result = run(query, mmappedSegment, largePool, vectorize);
      Assertions.assertEquals(Boolean.FALSE, result.vectorized);
      TestHelper.assertExpectedResults(nonVectorized.results, result.results);
    }

    // Sorting by dimension value aggregates all metrics in one pass, so the setting does not apply.
    assertSameResults(
        baseQuery()
            .metric(new DimensionTopNMetricSpec(null, StringComparators.LEXICOGRAPHIC))
            .context(ImmutableMap.of(QueryContextParameters.DO_AGGREGATE_TOP_N_METRIC_FIRST.getName(), true))
            .build(),
        mmappedSegment,
        largePool,
        true
    );
  }

  @Test
  public void testVectorizeFalseIgnoresVirtualColumnVectorization()
  {
    // As before the vectorized path existed: with vectorize = false, vectorizeVirtualColumns = force has no effect.
    final TopNQuery query = baseQuery()
        .virtualColumns(
            new ExpressionVirtualColumn("v", "concat(placementish, 'x')", ColumnType.STRING, ExprMacroTable.nil())
        )
        .build();

    final RecordingTopNQueryMetrics metrics = new RecordingTopNQueryMetrics();
    final List<Result<TopNResultValue>> results = new TopNQueryEngine(largePool).query(
        (TopNQuery) query.withOverriddenContext(
            ImmutableMap.of(QueryContexts.VECTORIZE_KEY, "false", QueryContexts.VECTORIZE_VIRTUAL_COLUMNS_KEY, "force")
        ),
        mmappedSegment,
        metrics
    ).toList();
    Assertions.assertEquals(1, results.size());
    Assertions.assertEquals(Boolean.FALSE, metrics.vectorized);

    // The virtual column really is one that cannot be vectorized.
    final RuntimeException e = Assertions.assertThrows(
        RuntimeException.class,
        () -> new TopNQueryEngine(largePool).query(
            (TopNQuery) query.withOverriddenContext(
                ImmutableMap.of(
                    QueryContexts.VECTORIZE_KEY,
                    "true",
                    QueryContexts.VECTORIZE_VIRTUAL_COLUMNS_KEY,
                    "force"
                )
            ),
            mmappedSegment,
            new RecordingTopNQueryMetrics()
        ).toList()
    );
    Assertions.assertTrue(e.getMessage().contains("Cannot vectorize!"), () -> "Unexpected exception: " + e);
  }

  @Test
  public void testRandomQueriesMatchNonVectorized()
  {
    final long seed = 20261211L;
    final Random random = new Random(seed);

    final List<DimensionSpec> dimensions = ImmutableList.of(
        new DefaultDimensionSpec("quality", "d"),
        new DefaultDimensionSpec("market", "d"),
        new DefaultDimensionSpec("qualityNumericString", "d"),
        new DefaultDimensionSpec("placement", "d"),
        new DefaultDimensionSpec("partial_null_column", "d"),
        new DefaultDimensionSpec("null_column", "d")
    );
    final List<Granularity> granularities = ImmutableList.of(
        Granularities.ALL,
        Granularities.ALL,
        Granularities.DAY,
        Granularities.WEEK,
        Granularities.MONTH,
        new PeriodGranularity(new Period("P3D"), null, DateTimes.inferTzFromString("Asia/Kolkata"))
    );
    final List<String> intervals = ImmutableList.of(
        FULL_INTERVAL,
        FULL_INTERVAL,
        "2011-01-12T00:00:00.000Z/2011-04-16T00:00:00.000Z",
        "2011-02-01T00:00:00.000Z/2011-02-11T00:00:00.000Z",
        "2011-03-07T12:00:00.000Z/2011-03-20T07:00:00.000Z",
        "2011-04-01T00:00:00.000Z/2011-04-01T00:00:00.001Z"
    );
    final List<String> previousStops = Arrays.asList(null, null, "", "b", "mezzanine", "spot", "1300", "zzz");

    for (int i = 0; i < 400; i++) {
      final String previousStop = pick(random, previousStops);
      final List<TopNMetricSpec> metricSpecs = ImmutableList.of(
          new NumericTopNMetricSpec("rows"),
          new NumericTopNMetricSpec("index"),
          new NumericTopNMetricSpec("rowsPlusQualityLongSum"),
          new InvertedTopNMetricSpec(new NumericTopNMetricSpec("qualityLongSum")),
          new DimensionTopNMetricSpec(previousStop, StringComparators.LEXICOGRAPHIC),
          new InvertedTopNMetricSpec(new DimensionTopNMetricSpec(previousStop, StringComparators.LEXICOGRAPHIC)),
          new DimensionTopNMetricSpec(previousStop, StringComparators.ALPHANUMERIC),
          new DimensionTopNMetricSpec(previousStop, StringComparators.NUMERIC),
          new DimensionTopNMetricSpec(previousStop, StringComparators.STRLEN),
          new LexicographicTopNMetricSpec(previousStop),
          new InvertedTopNMetricSpec(new LexicographicTopNMetricSpec(previousStop))
      );
      final List<DimFilter> filters = Arrays.asList(
          null,
          null,
          new SelectorDimFilter("market", "spot", null),
          new NotDimFilter(new SelectorDimFilter("quality", "mezzanine", null)),
          new InDimFilter("quality", ImmutableSet.of("automotive", "premium", "travel", "nonexistent")),
          new BoundDimFilter("index", "100", "1100", false, true, null, null, StringComparators.NUMERIC),
          new OrDimFilter(
              new SelectorDimFilter("market", "upfront", null),
              new BoundDimFilter("qualityLong", "1500", null, true, false, null, null, StringComparators.NUMERIC)
          ),
          new SelectorDimFilter("quality", "nonexistent", null),
          new SelectorDimFilter("partial_null_column", null, null)
      );

      final TopNQuery query = new TopNQueryBuilder()
          .dataSource("test")
          .dimension(pick(random, dimensions))
          .metric(pick(random, metricSpecs))
          .threshold(1 + random.nextInt(random.nextBoolean() ? 3 : 20))
          .granularity(pick(random, granularities))
          .intervals(pick(random, intervals))
          .filters(pick(random, filters))
          .aggregators(AGGREGATORS)
          .postAggregators(POST_AGGREGATORS)
          .context(ImmutableMap.of(QueryContexts.VECTOR_SIZE_KEY, pick(random, ImmutableList.of(1, 2, 3, 7, 64, 512))))
          .build();

      final Segment segment = random.nextInt(4) == 0 ? nonTimeOrderedSegment : mmappedSegment;
      final boolean nonAllGranularityOnNonTimeOrdered =
          segment == nonTimeOrderedSegment && !Granularities.ALL.equals(query.getGranularity());

      if (nonAllGranularityOnNonTimeOrdered) {
        // Not supported by either engine.
        continue;
      }

      try {
        assertSameResults(query, segment, largePool, true);
      }
      catch (Throwable t) {
        throw new AssertionError("Failed with seed[" + seed + "], iteration[" + i + "], query[" + query + "]", t);
      }
    }
  }

  private static TopNQueryBuilder baseQuery()
  {
    return new TopNQueryBuilder()
        .dataSource("test")
        .dimension("quality")
        .metric("index")
        .threshold(4)
        .granularity(Granularities.ALL)
        .intervals(FULL_INTERVAL)
        .aggregators(AGGREGATORS)
        .postAggregators(POST_AGGREGATORS);
  }

  private static <T> T pick(final Random random, final List<T> values)
  {
    return values.get(random.nextInt(values.size()));
  }

  /**
   * Asserts that the query is vectorized on the mmapped segment with vectorize = true and force, and that the
   * results are the same as with vectorize = false. Returns the results.
   */
  private static List<Result<TopNResultValue>> assertVectorized(final TopNQuery query)
  {
    return assertSameResults(query, mmappedSegment, largePool, true);
  }

  /**
   * Asserts that the query runs on the non-vectorized engine with vectorize = true, giving the same results as with
   * vectorize = false, and that it fails with vectorize = force.
   */
  private static void assertNotVectorizable(final TopNQuery query)
  {
    assertSameResults(query, mmappedSegment, largePool, false);
    assertForceFails(query, mmappedSegment);
  }

  private static void assertForceFails(final TopNQuery query, final Segment segment)
  {
    final Throwable e = Assertions.assertThrows(Throwable.class, () -> run(query, segment, largePool, "force"));
    Assertions.assertTrue(
        e.getMessage() != null && e.getMessage().contains("Cannot vectorize!"),
        () -> "Unexpected exception: " + e
    );
  }

  private static List<Result<TopNResultValue>> assertSameResults(
      final TopNQuery query,
      final Segment segment,
      final CloseableStupidPool<ByteBuffer> pool,
      final boolean expectVectorized
  )
  {
    final RunResult nonVectorized = run(query, segment, pool, "false");
    Assertions.assertNotEquals(Boolean.TRUE, nonVectorized.vectorized, "vectorized with vectorize = false");

    final List<String> vectorizeValues = new ArrayList<>();
    vectorizeValues.add("true");
    if (expectVectorized) {
      vectorizeValues.add("force");
    }

    for (final String vectorize : vectorizeValues) {
      final RunResult result = run(query, segment, pool, vectorize);
      if (result.vectorized != null) {
        // Null if no cursor was made, which happens when the interval of the query does not overlap the segment.
        Assertions.assertEquals(expectVectorized, result.vectorized, "vectorized with vectorize = " + vectorize);
      }
      TestHelper.assertExpectedResults(nonVectorized.results, result.results);
    }

    return nonVectorized.results;
  }

  private static RunResult run(
      final TopNQuery query,
      final Segment segment,
      final CloseableStupidPool<ByteBuffer> pool,
      final String vectorize
  )
  {
    final TopNQuery queryToRun = (TopNQuery) query.withOverriddenContext(
        ImmutableMap.of(
            QueryContexts.VECTORIZE_KEY,
            vectorize,
            QueryContexts.VECTORIZE_VIRTUAL_COLUMNS_KEY,
            vectorize
        )
    );
    final RecordingTopNQueryMetrics metrics = new RecordingTopNQueryMetrics();
    final List<Result<TopNResultValue>> results =
        new TopNQueryEngine(pool).query(queryToRun, segment, metrics).toList();
    return new RunResult(results, metrics.vectorized);
  }

  private static class RunResult
  {
    private final List<Result<TopNResultValue>> results;
    @Nullable
    private final Boolean vectorized;

    private RunResult(final List<Result<TopNResultValue>> results, @Nullable final Boolean vectorized)
    {
      this.results = results;
      this.vectorized = vectorized;
    }
  }

  /**
   * Records the last value passed to {@link #vectorized(boolean)}, which is what would be emitted.
   */
  private static class RecordingTopNQueryMetrics extends DefaultTopNQueryMetrics
  {
    @Nullable
    private Boolean vectorized;

    @Override
    public void vectorized(final boolean vectorized)
    {
      this.vectorized = vectorized;
      super.vectorized(vectorized);
    }
  }
}
