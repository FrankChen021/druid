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

package org.apache.druid.query.groupby.epinephelinae;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.druid.data.input.MapBasedRow;
import org.apache.druid.data.input.Row;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.LongKey;
import org.apache.druid.query.groupby.epinephelinae.Grouper.Entry;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Tests for {@link ConcurrentGrouper.Batch}.
 */
public class ConcurrentGrouperBatchTest extends InitializedNullHandlingTest
{
  private static final int MAX_THREADS = 8;
  private static final String VALUE_COLUMN = "value";

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private final Closer closer = Closer.create();
  private ExecutorService exec;
  private ListeningExecutorService service;

  @BeforeEach
  public void setUp()
  {
    exec = Execs.multiThreaded(MAX_THREADS, "ConcurrentGrouperBatchTest-%d");
    service = MoreExecutors.listeningDecorator(exec);
  }

  @AfterEach
  public void tearDown() throws IOException
  {
    service.shutdownNow();
    exec.shutdownNow();
    closer.close();
  }

  /**
   * Aggregates the same rows through batches and row by row, from as many threads as there are underlying groupers,
   * and expects both to produce the true result. The smallest buffer forces every thread to spill.
   */
  @ParameterizedTest(name = "bufferSize={0}, concurrencyHint={1}, mergeThreadLocal={2}, rowsPerThread={3}")
  @CsvSource({
      "1024, 8, false, 3000",
      "4096, 4, false, 5000",
      "32768, 4, false, 20011",
      "1048576, 1, false, 20011",
      "1048576, 2, false, 20011",
      "1048576, 8, false, 20011",
      "1048576, 4, true, 20011",
      "1024, 4, true, 3000"
  })
  public void testBatchMatchesRowByRow(
      final int bufferSize,
      final int concurrencyHint,
      final boolean mergeThreadLocal,
      final int rowsPerThread
  ) throws Exception
  {
    final Random random = new Random(bufferSize * 31L + concurrencyHint);
    final int numKeys = 4000;
    final long[][] keys = new long[concurrencyHint][rowsPerThread];
    final long[][] values = new long[concurrencyHint][rowsPerThread];
    final Map<Long, long[]> expected = new TreeMap<>();

    for (int thread = 0; thread < concurrencyHint; thread++) {
      for (int i = 0; i < rowsPerThread; i++) {
        keys[thread][i] = random.nextInt(numKeys);
        values[thread][i] = random.nextInt(1000);
        final long[] countAndSum = expected.computeIfAbsent(keys[thread][i], k -> new long[2]);
        countAndSum[0]++;
        countAndSum[1] += values[thread][i];
      }
    }

    final GroupByTestColumnSelectorFactory batchColumns = new GroupByTestColumnSelectorFactory();
    final ConcurrentGrouper<LongKey> batchGrouper =
        makeGrouper(batchColumns, bufferSize, concurrencyHint, mergeThreadLocal, 64L * 1024 * 1024);
    Assertions.assertEquals(!mergeThreadLocal && concurrencyHint > 1, batchGrouper.isBatchAggregationUseful());

    runOnThreads(concurrencyHint, thread -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch =
          batchGrouper.createBatch(batchColumns::setRow, Integer.MAX_VALUE);
      for (int i = 0; i < rowsPerThread; i++) {
        final LongKey key = new LongKey(keys[thread][i]);
        final AggregateResult result =
            batch.add(makeRow(values[thread][i]), key, batchGrouper.hashFunction().applyAsInt(key));
        Assertions.assertTrue(result.isOk(), () -> String.valueOf(result.getReason()));
        if (i == rowsPerThread / 2) {
          // A flush in the middle must not change the outcome.
          Assertions.assertTrue(batch.flush().isOk());
        }
      }
      Assertions.assertTrue(batch.flush().isOk());
      // Nothing left to flush.
      Assertions.assertTrue(batch.flush().isOk());
    });

    final GroupByTestColumnSelectorFactory rowByRowColumns = new GroupByTestColumnSelectorFactory();
    final ConcurrentGrouper<LongKey> rowByRowGrouper =
        makeGrouper(rowByRowColumns, bufferSize, concurrencyHint, mergeThreadLocal, 64L * 1024 * 1024);

    runOnThreads(concurrencyHint, thread -> {
      for (int i = 0; i < rowsPerThread; i++) {
        rowByRowColumns.setRow(makeRow(values[thread][i]));
        Assertions.assertTrue(rowByRowGrouper.aggregate(new LongKey(keys[thread][i])).isOk());
      }
      rowByRowColumns.setRow(null);
    });

    final Map<Long, long[]> batchResult = readAll(batchGrouper);
    final Map<Long, long[]> rowByRowResult = readAll(rowByRowGrouper);

    assertResultEquals(expected, rowByRowResult);
    assertResultEquals(expected, batchResult);
  }

  /**
   * As many threads as underlying groupers, each with rows for all of them, repeated: the lock of an underlying
   * grouper is likely to be held by another thread when a batch wants it.
   */
  @Test
  public void testConcurrentBatchesStress() throws Exception
  {
    final int concurrencyHint = MAX_THREADS;
    final int rowsPerThread = 100_000;
    final int numKeys = 20_000;

    for (int round = 0; round < 5; round++) {
      final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
      final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 4 * 1024 * 1024, concurrencyHint, false, 0);
      final int seed = round;

      runOnThreads(concurrencyHint, thread -> {
        final Random random = new Random(seed * 100L + thread);
        final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(columns::setRow, Integer.MAX_VALUE);
        for (int i = 0; i < rowsPerThread; i++) {
          final LongKey key = new LongKey(random.nextInt(numKeys));
          final int keyHash = grouper.hashFunction().applyAsInt(key);
          Assertions.assertTrue(batch.add(makeRow(key.longValue()), key, keyHash).isOk());
        }
        Assertions.assertTrue(batch.flush().isOk());
      });

      final Map<Long, long[]> expected = new TreeMap<>();
      for (int thread = 0; thread < concurrencyHint; thread++) {
        final Random random = new Random(seed * 100L + thread);
        for (int i = 0; i < rowsPerThread; i++) {
          final long key = random.nextInt(numKeys);
          final long[] countAndSum = expected.computeIfAbsent(key, k -> new long[2]);
          countAndSum[0]++;
          countAndSum[1] += key;
        }
      }

      assertResultEquals(expected, readAll(grouper));
      grouper.close();
    }
  }

  @Test
  public void testRowsWithSameKeyAreAggregatedInOrder() throws Exception
  {
    final int numRows = 10_000;
    final int numKeys = 37;
    final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
    final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 1024 * 1024, 4, false, 0);

    // Rows in the order they were handed to the aggregators. The value of a row is its position in the input.
    final List<Row> aggregatedRows = new ArrayList<>();
    final List<Boolean> setToNullAfterFlush = new ArrayList<>();
    final Consumer<Row> rowSetter = row -> {
      columns.setRow(row);
      if (row != null) {
        aggregatedRows.add(row);
      }
    };

    runOnThreads(1, thread -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(rowSetter, Integer.MAX_VALUE);
      for (int i = 0; i < numRows; i++) {
        final LongKey key = new LongKey(i % numKeys);
        Assertions.assertTrue(batch.add(makeRow(i), key, grouper.hashFunction().applyAsInt(key)).isOk());
      }
      Assertions.assertTrue(batch.flush().isOk());
      setToNullAfterFlush.add(columns.getRow() == null);
    });

    Assertions.assertEquals(List.of(true), setToNullAfterFlush);
    Assertions.assertEquals(numRows, aggregatedRows.size());

    final Map<Long, Long> lastPositionOfKey = new HashMap<>();
    boolean reordered = false;
    long previousPosition = -1;
    for (final Row row : aggregatedRows) {
      final long position = row.getMetric(VALUE_COLUMN).longValue();
      final long key = position % numKeys;
      final Long lastPosition = lastPositionOfKey.put(key, position);
      Assertions.assertTrue(
          lastPosition == null || lastPosition < position,
          () -> "Rows of key " + key + " were aggregated out of order"
      );
      reordered |= position < previousPosition;
      previousPosition = position;
    }

    // Sanity check that the test covers something: rows with different keys do get reordered.
    Assertions.assertTrue(reordered);

    final Map<Long, long[]> result = readAll(grouper);
    Assertions.assertEquals(numKeys, result.size());
  }

  @Test
  public void testMaxRows() throws Exception
  {
    final int maxRows = 3;
    final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
    final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 1024 * 1024, 4, false, 0);
    final List<Row> aggregatedRows = new ArrayList<>();
    final List<Integer> numAggregatedAfterAdd = new ArrayList<>();
    final Consumer<Row> rowSetter = row -> {
      columns.setRow(row);
      if (row != null) {
        aggregatedRows.add(row);
      }
    };

    runOnThreads(1, thread -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(rowSetter, maxRows);
      for (int i = 0; i < 10; i++) {
        final LongKey key = new LongKey(i);
        Assertions.assertTrue(batch.add(makeRow(i), key, grouper.hashFunction().applyAsInt(key)).isOk());
        numAggregatedAfterAdd.add(aggregatedRows.size());
      }
      Assertions.assertTrue(batch.flush().isOk());
    });

    // Rows are aggregated when a row is added to a batch that already holds "maxRows" rows.
    Assertions.assertEquals(List.of(0, 0, 0, 3, 3, 3, 6, 6, 6, 9), numAggregatedAfterAdd);
    Assertions.assertEquals(10, aggregatedRows.size());
    Assertions.assertEquals(10, readAll(grouper).size());
    Assertions.assertThrows(IllegalArgumentException.class, () -> grouper.createBatch(rowSetter, 0));
  }

  /**
   * A row setter that throws, like the one of the groupBy merge does when the query was canceled, must leave the
   * batch empty and the grouper usable by other threads.
   */
  @Test
  public void testRowSetterThrows() throws Exception
  {
    final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
    // One more thread than is used below, so each thread has an underlying grouper of its own.
    final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 1024 * 1024, MAX_THREADS, false, 0);
    final Consumer<Row> rowSetter = row -> {
      if (row != null && row.getMetric(VALUE_COLUMN).longValue() == 50) {
        throw new IllegalStateException("test failure");
      }
      columns.setRow(row);
    };
    final List<Boolean> setToNullAfterFailure = new ArrayList<>();

    runOnThreads(1, thread -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(rowSetter, Integer.MAX_VALUE);
      for (int i = 0; i < 100; i++) {
        final LongKey key = new LongKey(i);
        Assertions.assertTrue(batch.add(makeRow(i), key, grouper.hashFunction().applyAsInt(key)).isOk());
      }
      Assertions.assertEquals(100, batch.size());
      Assertions.assertThrows(IllegalStateException.class, batch::flush);
      Assertions.assertEquals(0, batch.size());
      setToNullAfterFailure.add(columns.getRow() == null);
    });

    Assertions.assertEquals(List.of(true), setToNullAfterFailure);

    // No lock is left behind: other threads can aggregate every key.
    runOnThreads(4, thread -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(columns::setRow, Integer.MAX_VALUE);
      for (int i = 0; i < 100; i++) {
        final LongKey key = new LongKey(i);
        Assertions.assertTrue(batch.add(makeRow(1000), key, grouper.hashFunction().applyAsInt(key)).isOk());
      }
      Assertions.assertTrue(batch.flush().isOk());
    });

    final Map<Long, long[]> result = readAll(grouper);
    Assertions.assertEquals(100, result.size());
    for (final long[] countAndSum : result.values()) {
      // Rows of the failed batch may or may not have been aggregated before the failure.
      Assertions.assertTrue(countAndSum[0] == 4 || countAndSum[0] == 5);
    }
  }

  /**
   * When another thread holds the lock of the only underlying grouper that a batch has rows for, the batch waits.
   */
  @Test
  public void testWaitsForLockedGrouper() throws Exception
  {
    final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
    final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 1024 * 1024, 4, false, 0);
    final LongKey key = new LongKey(7);
    final int keyHash = grouper.hashFunction().applyAsInt(key);
    final CountDownLatch holderHasLock = new CountDownLatch(1);
    final CountDownLatch releaseHolder = new CountDownLatch(1);

    // Holds the lock of the grouper of "key" until released.
    final Future<AggregateResult> holder = exec.submit(() -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(
          row -> {
            columns.setRow(row);
            if (row != null) {
              holderHasLock.countDown();
              try {
                releaseHolder.await();
              }
              catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            }
          },
          Integer.MAX_VALUE
      );
      batch.add(makeRow(1), key, keyHash);
      return batch.flush();
    });

    Assertions.assertTrue(holderHasLock.await(30, TimeUnit.SECONDS));

    final Future<AggregateResult> waiter = exec.submit(() -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(columns::setRow, Integer.MAX_VALUE);
      batch.add(makeRow(2), key, keyHash);
      return batch.flush();
    });

    Assertions.assertThrows(TimeoutException.class, () -> waiter.get(500, TimeUnit.MILLISECONDS));

    releaseHolder.countDown();
    Assertions.assertTrue(holder.get(30, TimeUnit.SECONDS).isOk());
    Assertions.assertTrue(waiter.get(30, TimeUnit.SECONDS).isOk());

    final Map<Long, long[]> result = readAll(grouper);
    Assertions.assertEquals(1, result.size());
    Assertions.assertArrayEquals(new long[]{2, 3}, result.get(7L));
  }

  @Test
  public void testResourceLimitIsReported() throws Exception
  {
    final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
    // No temporary storage, so the grouper cannot spill when the buffer is full.
    final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 1024, 2, false, 0);
    final List<AggregateResult> failures = new ArrayList<>();
    final List<Boolean> setToNullAfterFailure = new ArrayList<>();

    runOnThreads(1, thread -> {
      final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(columns::setRow, Integer.MAX_VALUE);
      AggregateResult result = AggregateResult.ok();
      for (int i = 0; i < 10_000 && result.isOk(); i++) {
        final LongKey key = new LongKey(i);
        result = batch.add(makeRow(i), key, grouper.hashFunction().applyAsInt(key));
      }
      if (result.isOk()) {
        result = batch.flush();
      }
      failures.add(result);
      setToNullAfterFailure.add(columns.getRow() == null);

      // The rows that could not be aggregated were dropped, so there is nothing left to fail on.
      Assertions.assertTrue(batch.flush().isOk());

      // The batch can still be used, and keeps reporting the limit.
      final LongKey key = new LongKey(1_000_000);
      Assertions.assertTrue(batch.add(makeRow(1), key, grouper.hashFunction().applyAsInt(key)).isOk());
      failures.add(batch.flush());
    });

    Assertions.assertEquals(List.of(true), setToNullAfterFailure);
    Assertions.assertEquals(2, failures.size());
    for (final AggregateResult failure : failures) {
      Assertions.assertFalse(failure.isOk());
      Assertions.assertEquals(0, failure.getCount());
      Assertions.assertNotNull(failure.getReason());
    }
  }

  @Test
  public void testFlushAfterClose() throws Exception
  {
    final GroupByTestColumnSelectorFactory columns = new GroupByTestColumnSelectorFactory();
    final ConcurrentGrouper<LongKey> grouper = makeGrouper(columns, 1024 * 1024, 2, false, 0);
    final ConcurrentGrouper<LongKey>.Batch<Row> batch = grouper.createBatch(columns::setRow, Integer.MAX_VALUE);
    final LongKey key = new LongKey(1);

    Assertions.assertTrue(batch.add(makeRow(1), key, grouper.hashFunction().applyAsInt(key)).isOk());
    grouper.close();

    Assertions.assertThrows(IllegalStateException.class, batch::flush);
    // The rows were dropped.
    Assertions.assertTrue(batch.flush().isOk());
  }

  private ConcurrentGrouper<LongKey> makeGrouper(
      final GroupByTestColumnSelectorFactory columnSelectorFactory,
      final int bufferSize,
      final int concurrencyHint,
      final boolean mergeThreadLocal,
      final long maxTemporaryStorageBytes
  ) throws IOException
  {
    final GroupByStatsProvider.PerQueryStats perQueryStats = new GroupByStatsProvider.PerQueryStats();
    final ConcurrentGrouper<LongKey> grouper = new ConcurrentGrouper<>(
        Suppliers.ofInstance(ByteBuffer.allocate(bufferSize)),
        null,
        new ConcurrentGrouperTest.TestKeySerdeFactory(),
        new ConcurrentGrouperTest.TestKeySerdeFactory(),
        columnSelectorFactory,
        new AggregatorFactory[]{
            new CountAggregatorFactory("cnt"),
            new LongSumAggregatorFactory("sum", VALUE_COLUMN)
        },
        Integer.MAX_VALUE,
        0.7f,
        1,
        new LimitedTemporaryStorage(temporaryFolder.newFolder(), maxTemporaryStorageBytes, 100000, perQueryStats),
        new DefaultObjectMapper(),
        concurrencyHint,
        null,
        false,
        service,
        0,
        false,
        0,
        4,
        1,
        mergeThreadLocal,
        1024L,
        perQueryStats
    );
    closer.register(grouper);
    grouper.init();
    return grouper;
  }

  private static Row makeRow(final long value)
  {
    return new MapBasedRow(0, ImmutableMap.of(VALUE_COLUMN, value));
  }

  private interface ThreadTask
  {
    void run(int thread) throws Exception;
  }

  /**
   * Runs a task on "numThreads" threads of {@link #exec} at the same time. Each thread gets a different number.
   */
  private void runOnThreads(final int numThreads, final ThreadTask task) throws Exception
  {
    final CyclicBarrier barrier = new CyclicBarrier(numThreads);
    final List<Future<?>> futures = new ArrayList<>();

    for (int i = 0; i < numThreads; i++) {
      final int thread = i;
      futures.add(exec.submit(() -> {
        barrier.await();
        task.run(thread);
        return null;
      }));
    }

    for (final Future<?> future : futures) {
      future.get();
    }
  }

  /**
   * Returns key -> [count, sum]. Count and sum of entries with the same key, which exist when the grouper did not
   * fully combine them, are added up.
   */
  private static Map<Long, long[]> readAll(final ConcurrentGrouper<LongKey> grouper) throws IOException
  {
    final Map<Long, long[]> result = new TreeMap<>();

    try (CloseableIterator<Entry<LongKey>> iterator = grouper.iterator(true)) {
      long previousKey = Long.MIN_VALUE;
      while (iterator.hasNext()) {
        final Entry<LongKey> entry = iterator.next();
        final long key = entry.getKey().longValue();
        Assertions.assertTrue(key > previousKey, "Entries must be sorted and combined");
        previousKey = key;
        result.put(key, new long[]{(long) entry.getValues()[0], (long) entry.getValues()[1]});
      }
    }

    return result;
  }

  private static void assertResultEquals(final Map<Long, long[]> expected, final Map<Long, long[]> actual)
  {
    Assertions.assertEquals(expected.keySet(), actual.keySet());
    for (final Map.Entry<Long, long[]> entry : expected.entrySet()) {
      Assertions.assertArrayEquals(entry.getValue(), actual.get(entry.getKey()), "key " + entry.getKey());
    }
  }
}
