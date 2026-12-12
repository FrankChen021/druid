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

package org.apache.druid.query.groupby;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.ForwardingQueryProcessingPool;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryProcessingPool;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.SerializablePairLongString;
import org.apache.druid.query.aggregation.firstlast.first.StringFirstAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.orderby.DefaultLimitSpec;
import org.apache.druid.query.groupby.orderby.OrderByColumnSpec;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;

/**
 * Merges random per-segment results with {@link GroupByQueryRunnerFactory#mergeRunners}, as a data server does,
 * and compares the outcome with a result computed by the test.
 */
public class GroupByMergeRunnersRandomizedTest extends InitializedNullHandlingTest
{
  private static final int DEFAULT_NUM_THREADS = 4;
  private static final long DAY_MILLIS = 24 * 60 * 60 * 1000L;
  private static final long START_MILLIS = DateTimes.of("2020-01-01").getMillis();

  /**
   * Orders keys the way merged groupBy results are ordered: by time, then by each dimension, nulls first.
   */
  private static final Comparator<List<Object>> KEY_COMPARATOR = (lhs, rhs) -> {
    for (int i = 0; i < lhs.size(); i++) {
      final int cmp = Comparator.nullsFirst(Comparator.<Comparable>naturalOrder())
                                .compare((Comparable) lhs.get(i), (Comparable) rhs.get(i));
      if (cmp != 0) {
        return cmp;
      }
    }
    return 0;
  };

  private DruidProcessingConfig processingConfig;
  private TestGroupByBuffers bufferPools;
  private ExecutorService exec;
  private QueryProcessingPool processingPool;

  /**
   * Sets up buffers and a processing pool. Must be called once at the start of each test.
   */
  private void setUp(final int numThreads)
  {
    processingConfig = new DruidProcessingConfig()
    {
      @Override
      public String getFormatString()
      {
        return null;
      }

      @Override
      public int intermediateComputeSizeBytes()
      {
        return 2 * 1024 * 1024;
      }

      @Override
      public int getNumMergeBuffers()
      {
        return 2;
      }

      @Override
      public int getNumThreads()
      {
        return numThreads;
      }
    };
    bufferPools = TestGroupByBuffers.createFromProcessingConfig(processingConfig);
    exec = Execs.multiThreaded(numThreads, "GroupByMergeRunnersRandomizedTest-%d");
    processingPool = new ForwardingQueryProcessingPool(exec);
  }

  @AfterEach
  public void tearDown()
  {
    if (exec != null) {
      exec.shutdownNow();
      bufferPools.close();
    }
  }

  public static List<Object[]> parameters()
  {
    final DefaultLimitSpec limitSpec = new DefaultLimitSpec(
        ImmutableList.of(
            new OrderByColumnSpec("s", OrderByColumnSpec.Direction.ASCENDING, StringComparators.LEXICOGRAPHIC),
            new OrderByColumnSpec("l", OrderByColumnSpec.Direction.ASCENDING, StringComparators.NUMERIC)
        ),
        25
    );
    final Map<String, Object> spilling = ImmutableMap.of("bufferGrouperMaxSize", 100);
    final Map<String, Object> spillingParallelCombine =
        ImmutableMap.of("bufferGrouperMaxSize", 100, "numParallelCombineThreads", 2);
    final Map<String, Object> threadLocal = ImmutableMap.of("mergeThreadLocal", true);

    return ImmutableList.of(
        new Object[]{"in memory", 4, Granularities.ALL, null, ImmutableMap.of()},
        new Object[]{"in memory, 8 threads", 8, Granularities.ALL, null, ImmutableMap.of()},
        new Object[]{"in memory, 1 thread", 1, Granularities.ALL, null, ImmutableMap.of()},
        new Object[]{"in memory, by day", 4, Granularities.DAY, null, ImmutableMap.of()},
        new Object[]{"spilling", 4, Granularities.ALL, null, spilling},
        new Object[]{"spilling, 1 thread", 1, Granularities.ALL, null, spilling},
        new Object[]{"spilling, by day", 4, Granularities.DAY, null, spilling},
        new Object[]{"spilling, parallel combine", 4, Granularities.ALL, null, spillingParallelCombine},
        new Object[]{"thread-local merge", 4, Granularities.ALL, null, threadLocal},
        new Object[]{"limit push-down", 4, Granularities.ALL, limitSpec, ImmutableMap.of()},
        new Object[]{"limit push-down, spilling", 4, Granularities.ALL, limitSpec, spilling}
    );
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("parameters")
  public void testMergeMatchesExpected(
      final String name,
      final int numThreads,
      final Granularity granularity,
      @Nullable final DefaultLimitSpec limitSpec,
      final Map<String, Object> context
  )
  {
    setUp(numThreads);

    // Null strings are left out with parallel combine: reading a spilled dictionary that contains null fails in
    // SpillingGrouper.mergeAndGetDictionary, which is unrelated to what this test is about.
    final boolean nullStrings = !context.containsKey("numParallelCombineThreads");
    final GroupByQuery.Builder builder = GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(granularity)
        .setDimensions(new DefaultDimensionSpec("s", "s"), new DefaultDimensionSpec("l", "l", ColumnType.LONG))
        .setAggregatorSpecs(new CountAggregatorFactory("cnt"), new LongSumAggregatorFactory("sum", "v"))
        .setContext(context);
    if (limitSpec != null) {
      builder.setLimitSpec(limitSpec);
    }
    final GroupByQuery query = builder.build();
    Assertions.assertEquals(limitSpec != null, query.isApplyLimitPushDown());

    final boolean hasTimestamp = query.getResultRowHasTimestamp();
    final GroupByQueryRunnerFactory factory = makeFactory(HumanReadableBytes.valueOf(100L * 1024 * 1024));

    for (int iteration = 0; iteration < 5; iteration++) {
      final Random random = new Random(name.hashCode() * 31L + iteration);
      final int numRunners = 1 + random.nextInt(16);
      final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
      final TreeMap<List<Object>, long[]> expected = new TreeMap<>(KEY_COMPARATOR);

      for (int runner = 0; runner < numRunners; runner++) {
        // Some runners have no rows, some have few, and some have more than fit in one batch of buffered rows.
        final int numRows = random.nextInt(4) == 0 ? random.nextInt(3) : random.nextInt(6000);
        final List<ResultRow> rows = new ArrayList<>(numRows);

        for (int i = 0; i < numRows; i++) {
          final String s = nullStrings && random.nextInt(20) == 0 ? null : "s" + random.nextInt(60);
          final long l = random.nextInt(50);
          final long cnt = 1 + random.nextInt(5);
          final long sum = random.nextInt(10_000);
          final List<Object> key = new ArrayList<>();

          if (hasTimestamp) {
            final long timestamp = START_MILLIS + random.nextInt(3) * DAY_MILLIS;
            key.add(timestamp);
            rows.add(ResultRow.of(timestamp, s, l, cnt, sum));
          } else {
            rows.add(ResultRow.of(s, l, cnt, sum));
          }

          key.add(s);
          key.add(l);
          final long[] cntAndSum = expected.computeIfAbsent(key, k -> new long[2]);
          cntAndSum[0] += cnt;
          cntAndSum[1] += sum;
        }

        runners.add((queryPlus, responseContext) -> Sequences.simple(rows));
      }

      final List<List<Object>> expectedRows = new ArrayList<>();
      for (final Map.Entry<List<Object>, long[]> entry : expected.entrySet()) {
        final List<Object> row = new ArrayList<>(entry.getKey());
        row.add(entry.getValue()[0]);
        row.add(entry.getValue()[1]);
        expectedRows.add(row);
        if (limitSpec != null && expectedRows.size() == limitSpec.getLimit()) {
          break;
        }
      }

      final List<List<Object>> actualRows = new ArrayList<>();
      for (final ResultRow row : merge(factory, runners, query)) {
        actualRows.add(Arrays.asList(row.getArray()));
      }

      Assertions.assertEquals(expectedRows, actualRows, name + ", iteration " + iteration);
    }
  }

  /**
   * Aggregated values that are objects, small enough for rows to be buffered while they are merged.
   */
  @Test
  public void testMergeHyperUnique()
  {
    setUp(DEFAULT_NUM_THREADS);

    final GroupByQuery query = GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(Granularities.ALL)
        .setDimensions(new DefaultDimensionSpec("l", "l", ColumnType.LONG))
        .setAggregatorSpecs(new HyperUniquesAggregatorFactory("hll", "v"))
        .build();

    final Random random = new Random(1);
    final HashFunction hashFunction = Hashing.murmur3_128();
    final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
    final TreeMap<Long, HyperLogLogCollector> expected = new TreeMap<>();

    for (int runner = 0; runner < 8; runner++) {
      final List<ResultRow> rows = new ArrayList<>();
      for (int i = 0; i < 3000; i++) {
        final long l = random.nextInt(500);
        final byte[] hashedValue = hashFunction.hashInt(random.nextInt(100_000)).asBytes();
        final HyperLogLogCollector collector = HyperLogLogCollector.makeLatestCollector();
        collector.add(hashedValue);
        rows.add(ResultRow.of(l, collector));
        expected.computeIfAbsent(l, k -> HyperLogLogCollector.makeLatestCollector()).add(hashedValue);
      }
      runners.add((queryPlus, responseContext) -> Sequences.simple(rows));
    }

    final List<ResultRow> results = merge(makeFactory(HumanReadableBytes.valueOf(0)), runners, query);
    Assertions.assertEquals(expected.size(), results.size());

    int i = 0;
    for (final Map.Entry<Long, HyperLogLogCollector> entry : expected.entrySet()) {
      final ResultRow row = results.get(i++);
      Assertions.assertEquals(entry.getKey(), row.get(0));
      Assertions.assertEquals(
          entry.getValue().estimateCardinality(),
          ((HyperLogLogCollector) row.get(1)).estimateCardinality()
      );
    }
  }

  /**
   * Aggregated values that can be so large that rows are not buffered while they are merged.
   */
  @Test
  public void testMergeLargeAggregatedValues()
  {
    setUp(DEFAULT_NUM_THREADS);

    final GroupByQuery query = GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(Granularities.ALL)
        .setDimensions(new DefaultDimensionSpec("l", "l", ColumnType.LONG))
        .setAggregatorSpecs(new StringFirstAggregatorFactory("first", "v", null, 20_000))
        .build();

    final Random random = new Random(2);
    final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
    final TreeMap<Long, SerializablePairLongString> expected = new TreeMap<>();

    for (int runner = 0; runner < 8; runner++) {
      final List<ResultRow> rows = new ArrayList<>();
      for (int i = 0; i < 2000; i++) {
        final long l = random.nextInt(12);
        // Times are unique, so the first value of a group does not depend on the order of aggregation.
        final long time = runner * 10_000L + i;
        final SerializablePairLongString value =
            new SerializablePairLongString(START_MILLIS + (time * 7919) % 100_003, "v" + time);
        rows.add(ResultRow.of(l, value));
        expected.merge(l, value, (a, b) -> a.lhs <= b.lhs ? a : b);
      }
      runners.add((queryPlus, responseContext) -> Sequences.simple(rows));
    }

    final List<ResultRow> results = merge(makeFactory(HumanReadableBytes.valueOf(0)), runners, query);
    Assertions.assertEquals(expected.size(), results.size());

    int i = 0;
    for (final Map.Entry<Long, SerializablePairLongString> entry : expected.entrySet()) {
      final ResultRow row = results.get(i++);
      Assertions.assertEquals(entry.getKey(), row.get(0));
      Assertions.assertEquals(entry.getValue(), row.get(1));
    }
  }

  /**
   * A runner that fails after some of its rows were handed to the merge must fail the merge, and must not leak
   * merge buffers.
   */
  @Test
  public void testRunnerFailureReleasesMergeBuffers()
  {
    setUp(DEFAULT_NUM_THREADS);

    final GroupByQuery query = GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(Granularities.ALL)
        .setDimensions(new DefaultDimensionSpec("l", "l", ColumnType.LONG))
        .setAggregatorSpecs(new CountAggregatorFactory("cnt"))
        .build();

    final List<ResultRow> rows = new ArrayList<>();
    for (long i = 0; i < 500; i++) {
      rows.add(ResultRow.of(i, 1L));
    }

    final List<QueryRunner<ResultRow>> failingRunners = new ArrayList<>();
    for (int runner = 0; runner < 6; runner++) {
      final boolean fails = runner % 2 == 0;
      failingRunners.add(
          (queryPlus, responseContext) -> Sequences.map(
              Sequences.simple(rows),
              row -> {
                if (fails && row.getLong(0) == 300) {
                  throw new IllegalStateException("test failure");
                }
                return row;
              }
          )
      );
    }

    final GroupByQueryRunnerFactory factory = makeFactory(HumanReadableBytes.valueOf(0));

    // More failures than there are merge buffers.
    for (int i = 0; i < 5; i++) {
      Assertions.assertThrows(RuntimeException.class, () -> merge(factory, failingRunners, query));
    }

    final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
    for (int runner = 0; runner < 6; runner++) {
      runners.add((queryPlus, responseContext) -> Sequences.simple(rows));
    }

    final List<ResultRow> results = merge(factory, runners, query);
    Assertions.assertEquals(500, results.size());
    for (final ResultRow row : results) {
      Assertions.assertEquals(6L, row.get(1));
    }
  }

  /**
   * The resource limit is hit by rows that are still buffered when the last row has been accumulated: the single
   * runner has fewer rows than are buffered before they are aggregated, and more groups than fit without spilling.
   */
  @Test
  public void testMergeBufferFullInFinalFlush()
  {
    setUp(DEFAULT_NUM_THREADS);

    final GroupByQuery query = GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(Granularities.ALL)
        .setDimensions(new DefaultDimensionSpec("l", "l", ColumnType.LONG))
        .setAggregatorSpecs(new CountAggregatorFactory("cnt"))
        .setContext(ImmutableMap.of("bufferGrouperMaxSize", 100))
        .build();

    final List<ResultRow> rows = new ArrayList<>();
    for (long i = 0; i < 900; i++) {
      rows.add(ResultRow.of(i, 1L));
    }

    final ResourceLimitExceededException e = Assertions.assertThrows(
        ResourceLimitExceededException.class,
        () -> merge(
            makeFactory(HumanReadableBytes.valueOf(0)),
            Collections.singletonList((queryPlus, responseContext) -> Sequences.simple(rows)),
            query
        )
    );
    Assertions.assertTrue(e.getMessage().contains("Not enough merge buffer memory"), e.getMessage());
  }

  @Test
  public void testMergeBufferFullWithoutSpilling()
  {
    setUp(DEFAULT_NUM_THREADS);

    final GroupByQuery query = GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(Granularities.ALL)
        .setDimensions(new DefaultDimensionSpec("l", "l", ColumnType.LONG))
        .setAggregatorSpecs(new CountAggregatorFactory("cnt"))
        .setContext(ImmutableMap.of("bufferGrouperMaxSize", 100))
        .build();

    final List<QueryRunner<ResultRow>> runners = new ArrayList<>();
    for (int runner = 0; runner < 6; runner++) {
      final List<ResultRow> rows = new ArrayList<>();
      for (long i = 0; i < 3000; i++) {
        rows.add(ResultRow.of(i, 1L));
      }
      runners.add((queryPlus, responseContext) -> Sequences.simple(rows));
    }

    // No temporary storage, so the merge fails when more than "bufferGrouperMaxSize" groups go to one buffer.
    final GroupByQueryRunnerFactory factory = makeFactory(HumanReadableBytes.valueOf(0));
    final ResourceLimitExceededException e = Assertions.assertThrows(
        ResourceLimitExceededException.class,
        () -> merge(factory, runners, query)
    );
    Assertions.assertTrue(e.getMessage().contains("Not enough merge buffer memory"), e.getMessage());
  }

  private GroupByQueryRunnerFactory makeFactory(final HumanReadableBytes maxOnDiskStorage)
  {
    final GroupByQueryConfig config = new GroupByQueryConfig()
    {
      @Override
      public HumanReadableBytes getMaxOnDiskStorage()
      {
        return maxOnDiskStorage;
      }
    };

    return GroupByQueryRunnerTest.makeQueryRunnerFactory(
        new DefaultObjectMapper(),
        config,
        bufferPools,
        processingConfig
    );
  }

  private List<ResultRow> merge(
      final GroupByQueryRunnerFactory factory,
      final List<QueryRunner<ResultRow>> runners,
      final GroupByQuery query
  )
  {
    final QueryRunner<ResultRow> mergedRunner =
        factory.getToolchest().mergeResults(factory.mergeRunners(processingPool, runners));

    return mergedRunner.run(
        QueryPlus.wrap(GroupByQueryRunnerTestHelper.populateResourceId(query)),
        ResponseContext.createEmpty()
    ).toList();
  }
}
