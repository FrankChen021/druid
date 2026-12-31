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

package org.apache.druid.server;

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.BadQueryContextException;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.server.initialization.ServerConfig;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class SetAndVerifyContextQueryRunnerTest
{
  @Test
  public void testTimeoutIsUsedIfTimeoutIsNonZero() throws InterruptedException
  {
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 1L))
        .build();

    ServerConfig defaultConfig = new ServerConfig();

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    Thread.sleep(100);
    // timeout is set to 1, so withTimeoutAndMaxScatterGatherBytes should set QUERY_FAIL_TIME to be the current
    // time + 1 at the time the method was called
    // this means that after sleeping for 1 millis, the fail time should be less than the current time when checking
    Assertions.assertTrue(
        System.currentTimeMillis() > transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME)
    );
  }

  @Test
  public void testTimeoutDefaultTooBigAndOverflows()
  {
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .build();

    ServerConfig defaultConfig = new ServerConfig()
    {
      @Override
      public long getDefaultQueryTimeout()
      {
        return Long.MAX_VALUE;
      }
    };

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    // timeout is not set, default timeout has been set to long.max, make sure timeout is still in the future
    Assertions.assertEquals(Long.MAX_VALUE, (long) transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME));
  }

  @Test
  public void testTimeoutZeroIsNotImmediateTimeoutDefaultServersideMax()
  {
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 0L))
        .build();

    ServerConfig defaultConfig = new ServerConfig();

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    // timeout is set to 0, so withTimeoutAndMaxScatterGatherBytes should set QUERY_FAIL_TIME to be the current
    // time + max query timeout at the time the method was called
    // since default is long max, expect long max since current time would overflow
    Assertions.assertEquals(Long.MAX_VALUE, (long) transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME));
  }

  @Test
  public void testTimeoutZeroIsNotImmediateTimeoutExplicitServersideMax()
  {
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 0L))
        .build();

    ServerConfig defaultConfig = new ServerConfig()
    {
      @Override
      public long getMaxQueryTimeout()
      {
        return 10000L;
      }
    };

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    // timeout is set to 0, so withTimeoutAndMaxScatterGatherBytes should set QUERY_FAIL_TIME to be the current
    // time + max query timeout at the time the method was called
    // this means that the fail time should be greater than the current time when checking
    Assertions.assertTrue(
        System.currentTimeMillis() < transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME)
    );
  }

  @Test
  public void testExistingQueryFailTimeIsPreservedWhenEarlierThanComputed()
  {
    // Simulates the case where a parent runner (e.g. SQL layer) already set QUERY_FAIL_TIME,
    // and a nested native query runner is created later in execution. The existing deadline
    // must not be extended.
    long existingFailTime = System.currentTimeMillis() + 1000L; // 1s from now (earlier than computed)
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(QueryContext.builder()
            .put(QueryContextParameters.TIMEOUT, 300_000L)
            .put(QueryContextParameters.QUERY_FAIL_TIME, existingFailTime)
            .toMap())
        .build();

    ServerConfig defaultConfig = new ServerConfig();

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    // The existing fail time (1s from now) is earlier than computed (startTime + 300s),
    // so it must be preserved — not extended to startTime + 300s.
    Assertions.assertEquals(existingFailTime, (long) transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME));
  }

  @Test
  public void testExistingQueryFailTimeIsOverriddenWhenLaterThanComputed()
  {
    // If the existing QUERY_FAIL_TIME is somehow later than what the current config would compute
    // (e.g. a very loose parent timeout), the stricter computed value wins.
    long existingFailTime = System.currentTimeMillis() + 600_000L; // 10 min from now
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(QueryContext.builder()
            .put(QueryContextParameters.TIMEOUT, 1L)
            .put(QueryContextParameters.QUERY_FAIL_TIME, existingFailTime)
            .toMap())
        .build();

    ServerConfig defaultConfig = new ServerConfig();

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    // Computed fail time is startTime + 1ms, which is earlier than the existing 10-min deadline.
    // The computed (stricter) value must win.
    Assertions.assertTrue(
        transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME) < existingFailTime
    );
  }

  @Test
  public void testExistingQueryFailTimeIsPreservedWhenComputedOverflows()
  {
    // When timeout is Long.MAX_VALUE, startTimeMillis + timeout overflows to a negative value.
    // The legitimate (small) existingFailTime must still win — not be erased by the overflow.
    long existingFailTime = System.currentTimeMillis() + 1000L;
    Query<ScanResultValue> query = new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(QueryContext.builder()
            .put(QueryContextParameters.TIMEOUT, Long.MAX_VALUE)
            .put(QueryContextParameters.QUERY_FAIL_TIME, existingFailTime)
            .toMap())
        .build();

    // Explicit max so the test does not depend on ServerConfig default values.
    ServerConfig defaultConfig = new ServerConfig()
    {
      @Override
      public long getMaxQueryTimeout()
      {
        return Long.MAX_VALUE;
      }
    };

    QueryRunner<ScanResultValue> mockRunner = EasyMock.createMock(QueryRunner.class);
    SetAndVerifyContextQueryRunner<ScanResultValue> queryRunner = new SetAndVerifyContextQueryRunner<>(defaultConfig, mockRunner);

    Query<ScanResultValue> transformed = queryRunner.withTimeoutAndMaxScatterGatherBytes(query, defaultConfig);

    Assertions.assertEquals(existingFailTime, (long) transformed.context().get(QueryContextParameters.QUERY_FAIL_TIME));
  }

  @Test
  public void testRunWithoutSharedStateSetsContextOnEveryRun()
  {
    final Query<ScanResultValue> query = makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 5_000L));
    final CapturingRunner captor = new CapturingRunner();
    final SetAndVerifyContextQueryRunner<ScanResultValue> runner =
        new SetAndVerifyContextQueryRunner<>(new ServerConfig(), captor);

    runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty());
    runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty());

    Assertions.assertEquals(2, captor.queries.size());
    Assertions.assertNotSame(captor.queries.get(0), captor.queries.get(1));
    Assertions.assertEquals(captor.queries.get(0), captor.queries.get(1));
    Assertions.assertEquals(
        runner.withTimeoutAndMaxScatterGatherBytes(query, new ServerConfig()),
        captor.queries.get(0)
    );
  }

  @Test
  public void testRunnersWithSharedStateSetContextOnceForTheSameQuery() throws InterruptedException
  {
    final ServerConfig serverConfig = new ServerConfig()
    {
      @Override
      public long getDefaultQueryTimeout()
      {
        return 60_000L;
      }

      @Override
      public long getMaxQueryTimeout()
      {
        return 120_000L;
      }

      @Override
      public long getMaxScatterGatherBytes()
      {
        return 1_000_000L;
      }
    };
    final Query<ScanResultValue> query = makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 5_000L));
    final CapturingRunner captor = new CapturingRunner();

    final long before = System.currentTimeMillis();
    final SetAndVerifyContextQueryRunner.SharedState<ScanResultValue> sharedState =
        new SetAndVerifyContextQueryRunner.SharedState<>();
    final long after = System.currentTimeMillis();
    final SetAndVerifyContextQueryRunner<ScanResultValue> runner1 =
        new SetAndVerifyContextQueryRunner<>(serverConfig, captor, sharedState);
    // Runners created later still measure the timeout from the creation of the shared state.
    Thread.sleep(20);
    final SetAndVerifyContextQueryRunner<ScanResultValue> runner2 =
        new SetAndVerifyContextQueryRunner<>(serverConfig, captor, sharedState);

    runner1.run(QueryPlus.wrap(query), ResponseContext.createEmpty());
    runner2.run(QueryPlus.wrap(query), ResponseContext.createEmpty());
    runner1.run(QueryPlus.wrap(query), ResponseContext.createEmpty());

    Assertions.assertEquals(3, captor.queries.size());
    final Query<ScanResultValue> transformed = captor.queries.get(0);
    Assertions.assertSame(transformed, captor.queries.get(1));
    Assertions.assertSame(transformed, captor.queries.get(2));

    // Same context as a runner without shared state would set.
    Assertions.assertEquals(runner2.withTimeoutAndMaxScatterGatherBytes(query, serverConfig), transformed);
    final QueryContext context = transformed.context();
    Assertions.assertEquals(5_000L, context.getTimeout());
    Assertions.assertEquals(60_000L, context.getDefaultTimeout());
    Assertions.assertEquals(1_000_000L, context.getMaxScatterGatherBytes());
    final long failTime = context.get(QueryContextParameters.QUERY_FAIL_TIME);
    Assertions.assertTrue(failTime >= before + 5_000L && failTime <= after + 5_000L, "failTime: " + failTime);
  }

  @Test
  public void testRunnersWithSharedStateSetContextOfEachDistinctQuery()
  {
    final Query<ScanResultValue> query1 = makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 5_000L));
    final Query<ScanResultValue> query2 = makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 7_000L));
    // Equal to query1, but not the same instance.
    final Query<ScanResultValue> query3 = makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 5_000L));
    final CapturingRunner captor = new CapturingRunner();
    final ServerConfig serverConfig = new ServerConfig();
    final SetAndVerifyContextQueryRunner<ScanResultValue> runner = new SetAndVerifyContextQueryRunner<>(
        serverConfig,
        captor,
        new SetAndVerifyContextQueryRunner.SharedState<>()
    );

    for (final Query<ScanResultValue> query : List.of(query1, query2, query1, query3)) {
      runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty());
    }

    Assertions.assertEquals(4, captor.queries.size());
    Assertions.assertEquals(5_000L, captor.queries.get(0).context().getTimeout());
    Assertions.assertEquals(7_000L, captor.queries.get(1).context().getTimeout());
    Assertions.assertEquals(5_000L, captor.queries.get(2).context().getTimeout());
    Assertions.assertEquals(5_000L, captor.queries.get(3).context().getTimeout());
    Assertions.assertEquals(
        runner.withTimeoutAndMaxScatterGatherBytes(query1, serverConfig),
        captor.queries.get(0)
    );
    Assertions.assertEquals(
        runner.withTimeoutAndMaxScatterGatherBytes(query2, serverConfig),
        captor.queries.get(1)
    );
    Assertions.assertEquals(captor.queries.get(0), captor.queries.get(2));
    Assertions.assertEquals(captor.queries.get(0), captor.queries.get(3));
  }

  @Test
  public void testRunnersWithSharedStateVerifyContextOnEveryRun()
  {
    final ServerConfig serverConfig = new ServerConfig()
    {
      @Override
      public long getMaxQueryTimeout()
      {
        return 10_000L;
      }

      @Override
      public long getMaxScatterGatherBytes()
      {
        return 1_000L;
      }
    };
    final CapturingRunner captor = new CapturingRunner();
    final SetAndVerifyContextQueryRunner.SharedState<ScanResultValue> sharedState =
        new SetAndVerifyContextQueryRunner.SharedState<>();
    final SetAndVerifyContextQueryRunner<ScanResultValue> runner1 =
        new SetAndVerifyContextQueryRunner<>(serverConfig, captor, sharedState);
    final SetAndVerifyContextQueryRunner<ScanResultValue> runner2 =
        new SetAndVerifyContextQueryRunner<>(serverConfig, captor, sharedState);

    final Query<ScanResultValue> timeoutTooLong =
        makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 20_000L));
    final Query<ScanResultValue> tooManyBytes =
        makeQuery(QueryContext.ofMap(QueryContextParameters.MAX_SCATTER_GATHER_BYTES, 2_000L));

    for (final Query<ScanResultValue> badQuery : List.of(timeoutTooLong, tooManyBytes)) {
      // Fails for every runner, not only for the first one.
      for (final SetAndVerifyContextQueryRunner<ScanResultValue> runner : List.of(runner1, runner2, runner1)) {
        Assertions.assertThrows(
            BadQueryContextException.class,
            () -> runner.run(QueryPlus.wrap(badQuery), ResponseContext.createEmpty())
        );
      }
    }
    Assertions.assertTrue(captor.queries.isEmpty());

    // A failure does not prevent later queries from running.
    runner1.run(QueryPlus.wrap(makeQuery(Map.of())), ResponseContext.createEmpty());
    Assertions.assertEquals(1, captor.queries.size());
  }

  @Test
  public void testRunnersWithSharedStateRunConcurrentlyWithDifferentQueries() throws Exception
  {
    final int numThreads = 8;
    final int numRunsPerThread = 500;
    final ServerConfig serverConfig = new ServerConfig();
    final ExecutorService exec = Execs.multiThreaded(numThreads, "SetAndVerifyContextQueryRunnerTest-%d");
    try {
      for (int round = 0; round < 20; round++) {
        // Threads alternate between two queries, so they keep replacing each other's remembered query. Whatever
        // the interleaving, each run must get the context of the query that it was run with.
        final List<Query<ScanResultValue>> queries = List.of(
            makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 5_000L)),
            makeQuery(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 7_000L))
        );
        final SetAndVerifyContextQueryRunner.SharedState<ScanResultValue> sharedState =
            new SetAndVerifyContextQueryRunner.SharedState<>();
        final List<Query<ScanResultValue>> expected = new ArrayList<>();
        for (final Query<ScanResultValue> query : queries) {
          expected.add(
              new SetAndVerifyContextQueryRunner<>(serverConfig, new CapturingRunner(), sharedState)
                  .withTimeoutAndMaxScatterGatherBytes(query, serverConfig)
          );
        }
        Assertions.assertNotEquals(expected.get(0), expected.get(1));

        final CountDownLatch start = new CountDownLatch(1);
        final List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < numThreads; i++) {
          final int threadNum = i;
          futures.add(
              exec.submit(() -> {
                final CapturingRunner captor = new CapturingRunner();
                final SetAndVerifyContextQueryRunner<ScanResultValue> runner =
                    new SetAndVerifyContextQueryRunner<>(serverConfig, captor, sharedState);
                start.await();
                int numWrong = 0;
                for (int j = 0; j < numRunsPerThread; j++) {
                  final int queryNum = (threadNum + j) % 2;
                  runner.run(QueryPlus.wrap(queries.get(queryNum)), ResponseContext.createEmpty());
                  if (!expected.get(queryNum).equals(captor.queries.get(j))) {
                    numWrong++;
                  }
                }
                return numWrong;
              })
          );
        }
        start.countDown();
        for (final Future<Integer> future : futures) {
          Assertions.assertEquals(0, future.get(1, TimeUnit.MINUTES));
        }
      }
    }
    finally {
      exec.shutdownNow();
    }
  }

  private static Query<ScanResultValue> makeQuery(final Map<String, Object> context)
  {
    return new Druids.ScanQueryBuilder()
        .dataSource("foo")
        .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.ETERNITY)))
        .context(context)
        .build();
  }

  private static class CapturingRunner implements QueryRunner<ScanResultValue>
  {
    private final List<Query<ScanResultValue>> queries = new ArrayList<>();

    @Override
    public Sequence<ScanResultValue> run(
        final QueryPlus<ScanResultValue> queryPlus,
        final ResponseContext responseContext
    )
    {
      queries.add(queryPlus.getQuery());
      return Sequences.empty();
    }
  }
}
