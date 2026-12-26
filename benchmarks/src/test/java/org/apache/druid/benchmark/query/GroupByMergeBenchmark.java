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

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.collections.BlockingPool;
import org.apache.druid.collections.DefaultBlockingPool;
import org.apache.druid.collections.NonBlockingPool;
import org.apache.druid.collections.StupidPool;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.offheap.OffheapBufferGenerator;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.FinalizeResultsQueryRunner;
import org.apache.druid.query.ForwardingQueryProcessingPool;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryToolChest;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesSerde;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByQueryQueryToolChest;
import org.apache.druid.query.groupby.GroupByQueryRunnerFactory;
import org.apache.druid.query.groupby.GroupByResourcesReservationPool;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.GroupingEngine;
import org.apache.druid.query.groupby.ResultRow;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexMergerV9;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.generator.DataGenerator;
import org.apache.druid.segment.generator.GeneratorBasicSchemas;
import org.apache.druid.segment.generator.GeneratorSchemaInfo;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.serde.ComplexMetrics;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.server.ResourceIdPopulatingQueryRunner;
import org.apache.druid.timeline.SegmentId;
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
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks the merge of per-segment groupBy results on a data server, which is done by
 * {@link org.apache.druid.query.groupby.epinephelinae.GroupByMergingQueryRunner}.
 *
 * {@link #mergeOnly} feeds the merge with per-segment results that were computed during setup, so it measures the
 * merge alone. {@link #scanAndMerge} also runs the per-segment engine, as a data server does.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 5)
@Measurement(iterations = 10)
public class GroupByMergeBenchmark
{
  private static final int RNG_SEED = 9999;
  private static final IndexMergerV9 INDEX_MERGER_V9;
  private static final IndexIO INDEX_IO;
  private static final ObjectMapper JSON_MAPPER;

  static {
    ExpressionProcessing.initializeForTests();
    JSON_MAPPER = new DefaultObjectMapper();
    INDEX_IO = new IndexIO(
        JSON_MAPPER.setInjectableValues(
            new InjectableValues.Std()
                .addValue(ExprMacroTable.class.getName(), TestExprMacroTable.INSTANCE)
                .addValue(ObjectMapper.class.getName(), JSON_MAPPER)
        ),
        new ColumnConfig()
        {
        }
    );
    INDEX_MERGER_V9 = new IndexMergerV9(JSON_MAPPER, INDEX_IO, OffHeapMemorySegmentWriteOutMediumFactory.instance());
  }

  @Param({"4"})
  private int numProcessingThreads;

  @Param({"8"})
  private int numSegments;

  @Param({"100000"})
  private int rowsPerSegment;

  /**
   * Grouping dimensions:
   * "zipf": one string dimension, about 100 groups.
   * "uniform": one string dimension, about 100,000 groups.
   * "seqZipf": two string dimensions.
   * "long": one long dimension, about 10,000 groups.
   * "seqZipfLong": two string dimensions and one long dimension, nearly one group per row.
   */
  @Param({"zipf", "uniform", "seqZipf", "long", "seqZipfLong"})
  private String dims;

  /**
   * Value of the "bufferGrouperMaxSize" query context parameter when positive, which forces the merge to spill.
   */
  @Param({"-1"})
  private int bufferGrouperMaxSize;

  private GroupByQueryRunnerFactory factory;
  private GroupByQuery query;
  private ExecutorService executorService;
  private File qIndexesDir;
  private List<QueryableIndex> queryableIndexes;
  private List<List<ResultRow>> perSegmentResults;

  @Setup(Level.Trial)
  public void setup() throws IOException
  {
    ComplexMetrics.registerSerde(HyperUniquesSerde.TYPE_NAME, new HyperUniquesSerde());

    final GeneratorSchemaInfo schemaInfo = GeneratorBasicSchemas.SCHEMA_MAP.get("basic");

    final List<AggregatorFactory> queryAggs = new ArrayList<>();
    queryAggs.add(new CountAggregatorFactory("cnt"));
    queryAggs.add(new LongSumAggregatorFactory("sumLongSequential", "sumLongSequential"));
    final ImmutableMap.Builder<String, Object> context = ImmutableMap.builder();
    context.put("vectorize", "force");
    if (bufferGrouperMaxSize > 0) {
      context.put("bufferGrouperMaxSize", bufferGrouperMaxSize);
    }
    query = (GroupByQuery) ResourceIdPopulatingQueryRunner.populateResourceId(
        GroupByQuery
            .builder()
            .setDataSource("blah")
            .setQuerySegmentSpec(
                new MultipleIntervalSegmentSpec(Collections.singletonList(schemaInfo.getDataInterval()))
            )
            .setDimensions(makeDimensions())
            .setAggregatorSpecs(queryAggs)
            .setGranularity(Granularities.ALL)
            .setContext(context.build())
            .build()
    );

    final NonBlockingPool<ByteBuffer> bufferPool = new StupidPool<>(
        "GroupByMergeBenchmark-computeBufferPool",
        new OffheapBufferGenerator("compute", 250_000_000),
        0,
        Integer.MAX_VALUE
    );

    final BlockingPool<ByteBuffer> mergePool = new DefaultBlockingPool<>(
        new OffheapBufferGenerator("merge", 250_000_000),
        2
    );
    final GroupByQueryConfig config = new GroupByQueryConfig()
    {
      @Override
      public HumanReadableBytes getMaxOnDiskStorage()
      {
        return HumanReadableBytes.valueOf(1_000_000_000L);
      }
    };
    config.setSingleThreaded(false);

    final DruidProcessingConfig druidProcessingConfig = new DruidProcessingConfig()
    {
      @Override
      public int getNumThreads()
      {
        return numProcessingThreads;
      }

      @Override
      public String getFormatString()
      {
        return null;
      }
    };

    final Supplier<GroupByQueryConfig> configSupplier = Suppliers.ofInstance(config);
    final GroupByStatsProvider groupByStatsProvider = new GroupByStatsProvider();
    final GroupByResourcesReservationPool groupByResourcesReservationPool =
        new GroupByResourcesReservationPool(mergePool, config);
    final GroupingEngine groupingEngine = new GroupingEngine(
        druidProcessingConfig,
        configSupplier,
        groupByResourcesReservationPool,
        TestHelper.makeJsonMapper(),
        new ObjectMapper(new SmileFactory()),
        QueryBenchmarkUtil.NOOP_QUERYWATCHER,
        groupByStatsProvider
    );

    factory = new GroupByQueryRunnerFactory(
        groupingEngine,
        new GroupByQueryQueryToolChest(groupingEngine, groupByResourcesReservationPool),
        bufferPool
    );

    executorService = Execs.multiThreaded(numProcessingThreads, "GroupByMergeBenchmark[%d]");
    qIndexesDir = FileUtils.createTempDir();
    queryableIndexes = new ArrayList<>();

    final DataGenerator generator = new DataGenerator(
        schemaInfo.getColumnSchemas(),
        RNG_SEED,
        schemaInfo.getDataInterval(),
        rowsPerSegment
    );

    for (int i = 0; i < numSegments; i++) {
      final IncrementalIndex incIndex = new OnheapIncrementalIndex.Spec()
          .builder()
          .setIndexSchema(
              new IncrementalIndexSchema.Builder()
                  .withDimensionsSpec(schemaInfo.getDimensionsSpec())
                  .withMetrics(schemaInfo.getAggsArray())
                  .withRollup(schemaInfo.isWithRollup())
                  .build()
          )
          .setMaxRowCount(rowsPerSegment)
          .build();
      generator.reset(RNG_SEED + i).addToIndex(incIndex, rowsPerSegment);

      final File indexFile = INDEX_MERGER_V9.persist(
          incIndex,
          new File(qIndexesDir, String.valueOf(i)),
          IndexSpec.getDefault(),
          null
      );
      incIndex.close();

      queryableIndexes.add(INDEX_IO.loadIndex(indexFile));
    }

    perSegmentResults = new ArrayList<>();
    for (final QueryRunner<ResultRow> runner : makeSegmentRunners()) {
      perSegmentResults.add(runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty()).toList());
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException
  {
    executorService.shutdownNow();
    for (final QueryableIndex index : queryableIndexes) {
      index.close();
    }
    FileUtils.deleteDirectory(qIndexesDir);
  }

  private List<DimensionSpec> makeDimensions()
  {
    switch (dims) {
      case "zipf":
        return Collections.singletonList(new DefaultDimensionSpec("dimZipf", null));
      case "uniform":
        return Collections.singletonList(new DefaultDimensionSpec("dimUniform", null));
      case "seqZipf":
        return Arrays.asList(
            new DefaultDimensionSpec("dimSequential", null),
            new DefaultDimensionSpec("dimZipf", null)
        );
      case "long":
        return Collections.singletonList(new DefaultDimensionSpec("sumLongSequential", "d0", ColumnType.LONG));
      case "seqZipfLong":
        return Arrays.asList(
            new DefaultDimensionSpec("dimSequential", null),
            new DefaultDimensionSpec("dimZipf", null),
            new DefaultDimensionSpec("maxLongUniform", "d2", ColumnType.LONG)
        );
      default:
        throw new IllegalArgumentException("Unknown dims: " + dims);
    }
  }

  private List<QueryRunner<ResultRow>> makeSegmentRunners()
  {
    final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
    for (int i = 0; i < numSegments; i++) {
      final SegmentId segmentId = SegmentId.dummy("qIndex " + i);
      final QueryRunner<ResultRow> runner = QueryBenchmarkUtil.makeQueryRunner(
          factory,
          segmentId,
          new QueryableIndexSegment(queryableIndexes.get(i), segmentId)
      );
      runners.add(factory.getToolchest().preMergeQueryDecoration(runner));
    }
    return runners;
  }

  private List<ResultRow> merge(final List<QueryRunner<ResultRow>> runners)
  {
    final QueryToolChest<ResultRow, GroupByQuery> toolChest = factory.getToolchest();
    //noinspection unchecked,rawtypes
    final QueryRunner<ResultRow> theRunner = new FinalizeResultsQueryRunner<>(
        toolChest.mergeResults(factory.mergeRunners(new ForwardingQueryProcessingPool(executorService), runners)),
        (QueryToolChest) toolChest
    );

    final Sequence<ResultRow> queryResult = theRunner.run(QueryPlus.wrap(query), ResponseContext.createEmpty());
    return queryResult.toList();
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public void mergeOnly(final Blackhole blackhole)
  {
    final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
    for (final List<ResultRow> rows : perSegmentResults) {
      runners.add((queryPlus, responseContext) -> Sequences.simple(rows));
    }
    blackhole.consume(merge(runners));
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public void scanAndMerge(final Blackhole blackhole)
  {
    blackhole.consume(merge(makeSegmentRunners()));
  }
}
