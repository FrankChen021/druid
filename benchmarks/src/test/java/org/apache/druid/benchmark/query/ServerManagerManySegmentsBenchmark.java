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

package org.apache.druid.benchmark.query;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.client.cache.CacheConfig;
import org.apache.druid.client.cache.CachePopulatorStats;
import org.apache.druid.client.cache.ForegroundCachePopulator;
import org.apache.druid.client.cache.MapCache;
import org.apache.druid.collections.BlockingPool;
import org.apache.druid.collections.DefaultBlockingPool;
import org.apache.druid.collections.NonBlockingPool;
import org.apache.druid.collections.StupidPool;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.offheap.OffheapBufferGenerator;
import org.apache.druid.query.DefaultQueryRunnerFactoryConglomerate;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.Druids;
import org.apache.druid.query.ForwardingQueryProcessingPool;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunnerFactory;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.LongMaxAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.post.ArithmeticPostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.IntervalDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByQueryQueryToolChest;
import org.apache.druid.query.groupby.GroupByQueryRunnerFactory;
import org.apache.druid.query.groupby.GroupByResourcesReservationPool;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.GroupingEngine;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesQueryEngine;
import org.apache.druid.query.timeseries.TimeseriesQueryQueryToolChest;
import org.apache.druid.query.timeseries.TimeseriesQueryRunnerFactory;
import org.apache.druid.query.topn.TopNQuery;
import org.apache.druid.query.topn.TopNQueryBuilder;
import org.apache.druid.query.topn.TopNQueryConfig;
import org.apache.druid.query.topn.TopNQueryQueryToolChest;
import org.apache.druid.query.topn.TopNQueryRunnerFactory;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.ServerManager;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.test.utils.TestSegmentCacheManager;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.Interval;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Measures the per-segment overhead of a data server: runs a query over many tiny segments through
 * {@link ServerManager}, so the cost is dominated by the chain of per-segment query runners rather than by reading
 * rows. Every segment is backed by the same small index and occupies its own partition of a single time chunk.
 *
 * <p>Queries run on the calling thread, so that the reported time and allocation rate ({@code -prof gc}) are those of
 * the complete query.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class ServerManagerManySegmentsBenchmark
{
  static final String DATASOURCE = "foo";
  static final Interval INTERVAL = Intervals.of("2000-01-01/P1D");
  private static final String VERSION = "v1";
  private static final int ROWS_PER_SEGMENT = 16;
  private static final int PROCESSING_BUFFER_SIZE = 10_000_000;

  static {
    ExpressionProcessing.initializeForTests();
  }

  @Param({"1000", "10000"})
  private int numSegments;

  @Param({"groupBy", "timeseries", "topN"})
  private String queryType;

  private final Closer closer = Closer.create();
  private File tmpDir;
  private ServerManager serverManager;
  private Query<Object> query;
  private List<SegmentDescriptor> descriptors;

  @Setup(Level.Trial)
  @SuppressWarnings("unchecked")
  public void setup() throws Exception
  {
    EmittingLogger.registerEmitter(new NoopServiceEmitter());

    tmpDir = FileUtils.createTempDir("ServerManagerManySegmentsBenchmark");
    final QueryableIndex index = closer.register(
        IndexBuilder.create()
                    .tmpDir(tmpDir)
                    .schema(
                        IncrementalIndexSchema
                            .builder()
                            .withMinTimestamp(INTERVAL.getStartMillis())
                            .withDimensionsSpec(
                                DimensionsSpec.builder()
                                              .setDimensions(DimensionsSpec.getDefaultSchemas(List.of("dimA", "dimB")))
                                              .build()
                            )
                            .withMetrics(
                                new LongSumAggregatorFactory("metLong", "metLong"),
                                new DoubleSumAggregatorFactory("metDouble", "metDouble")
                            )
                            .withRollup(false)
                            .build()
                    )
                    .rows(makeRows())
                    .buildMMappedIndex()
    );

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    descriptors = new ArrayList<>(numSegments);
    for (int partitionNum = 0; partitionNum < numSegments; partitionNum++) {
      final SegmentId segmentId = SegmentId.of(DATASOURCE, INTERVAL, VERSION, partitionNum);
      final DataSegment dataSegment = DataSegment.builder(segmentId)
                                                 .shardSpec(new NumberedShardSpec(partitionNum, numSegments))
                                                 .size(1)
                                                 .build();
      cacheManager.registerSegment(dataSegment, new QueryableIndexSegment(index, segmentId));
      segmentManager.loadSegment(dataSegment);
      descriptors.add(new SegmentDescriptor(INTERVAL, VERSION, partitionNum));
    }

    serverManager = new ServerManager(
        makeConglomerate(),
        new NoopServiceEmitter(),
        new ForwardingQueryProcessingPool(Execs.directExecutor()),
        new ForegroundCachePopulator(new DefaultObjectMapper(), new CachePopulatorStats(), -1),
        new DefaultObjectMapper(),
        MapCache.create(0),
        new CacheConfig(),
        segmentManager,
        new ServerConfig(),
        NoopPolicyEnforcer.instance()
    );

    query = (Query<Object>) makeQuery(queryType, false);
  }

  @TearDown(Level.Trial)
  public void tearDown() throws Exception
  {
    closer.close();
    FileUtils.deleteDirectory(tmpDir);
  }

  @Benchmark
  public void querySegments(final Blackhole blackhole)
  {
    blackhole.consume(
        serverManager.getQueryRunnerForSegments(query, descriptors)
                     .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                     .toList()
    );
  }

  /**
   * Engines with pooled processing and merge buffers, as on a real data server. (The buffer pools of the test
   * helpers allocate a new buffer each time one is taken, which would dominate the cost of a tiny segment.)
   */
  @SuppressWarnings("rawtypes")
  private QueryRunnerFactoryConglomerate makeConglomerate()
  {
    final NonBlockingPool<ByteBuffer> bufferPool = new StupidPool<>(
        "ServerManagerManySegmentsBenchmark-computeBufferPool",
        new OffheapBufferGenerator("compute", PROCESSING_BUFFER_SIZE),
        0,
        Integer.MAX_VALUE
    );
    final BlockingPool<ByteBuffer> mergePool = new DefaultBlockingPool<>(
        new OffheapBufferGenerator("merge", PROCESSING_BUFFER_SIZE),
        2
    );
    final GroupByQueryConfig groupByConfig = new GroupByQueryConfig();
    final DruidProcessingConfig processingConfig = new DruidProcessingConfig()
    {
      @Override
      public int getNumThreads()
      {
        return 1;
      }

      @Override
      public String getFormatString()
      {
        return null;
      }
    };
    final GroupByResourcesReservationPool groupByResourcesReservationPool =
        new GroupByResourcesReservationPool(mergePool, groupByConfig);
    final GroupingEngine groupingEngine = new GroupingEngine(
        processingConfig,
        Suppliers.ofInstance(groupByConfig),
        groupByResourcesReservationPool,
        TestHelper.makeJsonMapper(),
        new ObjectMapper(new SmileFactory()),
        QueryBenchmarkUtil.NOOP_QUERYWATCHER,
        new GroupByStatsProvider()
    );

    return DefaultQueryRunnerFactoryConglomerate.buildFromQueryRunnerFactories(
        ImmutableMap.<Class<? extends Query>, QueryRunnerFactory>of(
            GroupByQuery.class,
            new GroupByQueryRunnerFactory(
                groupingEngine,
                new GroupByQueryQueryToolChest(groupingEngine, groupByResourcesReservationPool),
                bufferPool
            ),
            TimeseriesQuery.class,
            new TimeseriesQueryRunnerFactory(
                new TimeseriesQueryQueryToolChest(),
                new TimeseriesQueryEngine(),
                QueryBenchmarkUtil.NOOP_QUERYWATCHER
            ),
            TopNQuery.class,
            new TopNQueryRunnerFactory(
                bufferPool,
                new TopNQueryQueryToolChest(new TopNQueryConfig()),
                QueryBenchmarkUtil.NOOP_QUERYWATCHER
            )
        )
    );
  }

  /**
   * A query of the given type, with a handful of aggregators and the kind of context that a Broker sends to a data
   * server.
   *
   * @param withTimeFilteredAggregator whether to include an aggregator that changes when it is optimized for a
   *                                   segment. If false, no aggregator changes, which is the common case.
   */
  static Query<?> makeQuery(final String queryType, final boolean withTimeFilteredAggregator)
  {
    final MultipleIntervalSegmentSpec intervals = new MultipleIntervalSegmentSpec(List.of(INTERVAL));
    final List<AggregatorFactory> aggregators = Arrays.asList(
        new CountAggregatorFactory("cnt"),
        new LongSumAggregatorFactory("sumLong", "metLong"),
        new DoubleSumAggregatorFactory("sumDouble", "metDouble"),
        new LongMaxAggregatorFactory("maxLong", "metLong"),
        new FilteredAggregatorFactory(
            new LongSumAggregatorFactory("sumLongFiltered", "metLong"),
            withTimeFilteredAggregator
            ? new IntervalDimFilter(ColumnHolder.TIME_COLUMN_NAME, List.of(INTERVAL), null)
            : new SelectorDimFilter("dimA", "a1", null)
        )
    );
    final List<PostAggregator> postAggregators = List.of(
        new ArithmeticPostAggregator(
            "avgLong",
            "/",
            List.of(new FieldAccessPostAggregator("sumLong", "sumLong"), new FieldAccessPostAggregator("cnt", "cnt"))
        )
    );
    final ImmutableMap<String, Object> context = ImmutableMap.<String, Object>builder()
        .put("queryId", "ServerManagerManySegmentsBenchmark")
        .put("sqlQueryId", "ServerManagerManySegmentsBenchmark-sql")
        .put("priority", 0)
        .put("timeout", 300_000L)
        .put("useCache", false)
        .put("populateCache", false)
        .put("finalize", false)
        .build();

    switch (queryType) {
      case "groupBy":
        return GroupByQuery.builder()
                           .setDataSource(DATASOURCE)
                           .setQuerySegmentSpec(intervals)
                           .setGranularity(Granularities.ALL)
                           .setDimensions(
                               new DefaultDimensionSpec("dimA", "dimA"),
                               new DefaultDimensionSpec("dimB", "dimB")
                           )
                           .setAggregatorSpecs(aggregators)
                           .setPostAggregatorSpecs(postAggregators)
                           .setContext(context)
                           .build();
      case "timeseries":
        return Druids.newTimeseriesQueryBuilder()
                     .dataSource(DATASOURCE)
                     .intervals(intervals)
                     .granularity(Granularities.ALL)
                     .aggregators(aggregators)
                     .postAggregators(postAggregators)
                     .context(context)
                     .build();
      case "topN":
        return new TopNQueryBuilder()
            .dataSource(DATASOURCE)
            .intervals(intervals)
            .granularity(Granularities.ALL)
            .dimension(new DefaultDimensionSpec("dimA", "dimA"))
            .metric("sumLong")
            .threshold(10)
            .aggregators(aggregators)
            .postAggregators(postAggregators)
            .context(context)
            .build();
      default:
        throw new IllegalArgumentException("Unknown queryType: " + queryType);
    }
  }

  private static List<InputRow> makeRows()
  {
    final List<InputRow> rows = new ArrayList<>(ROWS_PER_SEGMENT);
    for (int i = 0; i < ROWS_PER_SEGMENT; i++) {
      rows.add(
          new MapBasedInputRow(
              INTERVAL.getStartMillis() + TimeUnit.HOURS.toMillis(i),
              List.of("dimA", "dimB"),
              ImmutableMap.of("dimA", "a" + (i % 4), "dimB", "b" + (i % 2), "metLong", (long) i, "metDouble", i * 1.5)
          )
      );
    }
    return rows;
  }
}
