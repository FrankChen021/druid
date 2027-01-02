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

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.StringFirstAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.ResultRow;
import org.apache.druid.query.groupby.epinephelinae.RowBasedGrouperHelper.BufferingAccumulator;
import org.apache.druid.query.groupby.epinephelinae.RowBasedGrouperHelper.RowBasedKey;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

public class RowBasedGrouperHelperTest extends InitializedNullHandlingTest
{
  private static final int CONCURRENCY_HINT = 4;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  /**
   * Each caller of the supplier gets an accumulator of its own if, and only if, rows are buffered.
   */
  @Test
  public void testBufferingAccumulatorIsUsedWhenUseful() throws IOException
  {
    final AggregatorFactory count = new CountAggregatorFactory("cnt");

    assertBuffering(true, makeQuery(ColumnType.LONG, count, ImmutableMap.of()), CONCURRENCY_HINT);
    assertBuffering(true, makeQuery(ColumnType.STRING, count, ImmutableMap.of()), CONCURRENCY_HINT);
    assertBuffering(
        true,
        makeQuery(ColumnType.LONG, new HyperUniquesAggregatorFactory("hll", "hll"), ImmutableMap.of()),
        CONCURRENCY_HINT
    );

    // A single underlying grouper: nothing to gain.
    assertBuffering(false, makeQuery(ColumnType.LONG, count, ImmutableMap.of()), 1);

    // Each thread aggregates into a grouper of its own without locking.
    assertBuffering(
        false,
        makeQuery(ColumnType.LONG, count, ImmutableMap.of("mergeThreadLocal", true)),
        CONCURRENCY_HINT
    );

    // Aggregated values can be large.
    assertBuffering(
        false,
        makeQuery(ColumnType.LONG, new StringFirstAggregatorFactory("first", "first", null, 20_000), ImmutableMap.of()),
        CONCURRENCY_HINT
    );
  }

  @Test
  public void testBufferingAccumulatorAggregatesOnFlush() throws IOException
  {
    final Pair<Grouper<RowBasedKey>, Supplier<BufferingAccumulator>> pair =
        makePair(makeQuery(ColumnType.LONG, new CountAggregatorFactory("cnt"), ImmutableMap.of()), CONCURRENCY_HINT);

    try (final Grouper<RowBasedKey> grouper = pair.lhs) {
      final BufferingAccumulator accumulator = pair.rhs.get();
      AggregateResult result = AggregateResult.ok();
      for (long i = 0; i < 50; i++) {
        result = accumulator.accumulate(result, ResultRow.of(i, 1L));
      }

      Assertions.assertTrue(result.isOk());
      Assertions.assertEquals(0, countGroups(grouper));

      Assertions.assertTrue(accumulator.flush(result).isOk());
      Assertions.assertEquals(50, countGroups(grouper));

      // A result that is not ok is passed through.
      final AggregateResult failure = AggregateResult.partial(1, "test failure");
      Assertions.assertSame(failure, accumulator.accumulate(failure, ResultRow.of(1000L, 1L)));
      Assertions.assertSame(failure, accumulator.flush(failure));
      Assertions.assertEquals(50, countGroups(grouper));
    }
  }

  /**
   * Rows with large strings in their keys are aggregated before as many rows are buffered as there could be.
   */
  @Test
  public void testBufferingAccumulatorLimitsBufferedStrings() throws IOException
  {
    final Pair<Grouper<RowBasedKey>, Supplier<BufferingAccumulator>> pair =
        makePair(makeQuery(ColumnType.STRING, new CountAggregatorFactory("cnt"), ImmutableMap.of()), CONCURRENCY_HINT);
    final String prefix = "x".repeat(2000);

    try (final Grouper<RowBasedKey> grouper = pair.lhs) {
      final BufferingAccumulator accumulator = pair.rhs.get();
      AggregateResult result = AggregateResult.ok();

      // Fewer rows than are buffered without the limit for strings, with fewer than 1 MiB of characters.
      for (int i = 0; i < 100; i++) {
        result = accumulator.accumulate(result, ResultRow.of(prefix + i, 1L));
      }
      Assertions.assertTrue(result.isOk());
      Assertions.assertEquals(0, countGroups(grouper));

      // More than 1 MiB of characters.
      for (int i = 100; i < 400; i++) {
        result = accumulator.accumulate(result, ResultRow.of(prefix + i, 1L));
      }
      Assertions.assertTrue(result.isOk());

      final int numGroups = countGroups(grouper);
      Assertions.assertTrue(numGroups > 100 && numGroups < 400, "numGroups: " + numGroups);

      Assertions.assertTrue(accumulator.flush(result).isOk());
      Assertions.assertEquals(400, countGroups(grouper));
    }
  }

  /**
   * A thread that is interrupted, as happens when a query is canceled, does not aggregate rows that it buffered.
   */
  @Test
  public void testBufferingAccumulatorInterrupted() throws IOException
  {
    final Pair<Grouper<RowBasedKey>, Supplier<BufferingAccumulator>> pair =
        makePair(makeQuery(ColumnType.LONG, new CountAggregatorFactory("cnt"), ImmutableMap.of()), CONCURRENCY_HINT);

    try (final Grouper<RowBasedKey> grouper = pair.lhs) {
      final BufferingAccumulator accumulator = pair.rhs.get();
      AggregateResult result = AggregateResult.ok();
      for (long i = 0; i < 50; i++) {
        result = accumulator.accumulate(result, ResultRow.of(i, 1L));
      }
      final AggregateResult lastResult = result;

      Thread.currentThread().interrupt();
      try {
        Assertions.assertThrows(QueryInterruptedException.class, () -> accumulator.flush(lastResult));
      }
      finally {
        // The flag is cleared by the check. Clear it anyway, so a failure here does not affect other tests.
        Assertions.assertFalse(Thread.interrupted());
      }

      // The rows are gone.
      Assertions.assertTrue(accumulator.flush(lastResult).isOk());
      Assertions.assertEquals(0, countGroups(grouper));
    }
  }

  @Test
  public void testComputeMaxBufferedRows()
  {
    // Nothing to hold on to but the keys.
    Assertions.assertEquals(
        RowBasedGrouperHelper.MAX_BUFFERED_BYTES,
        RowBasedGrouperHelper.computeMaxBufferedRows(new AggregatorFactory[0])
    );

    final AggregatorFactory count = new CountAggregatorFactory("cnt");
    final AggregatorFactory longSum = new LongSumAggregatorFactory("sum", "sum");
    Assertions.assertEquals(
        RowBasedGrouperHelper.MAX_BUFFERED_BYTES
        / (count.getMaxIntermediateSizeWithNulls() + longSum.getMaxIntermediateSizeWithNulls()),
        RowBasedGrouperHelper.computeMaxBufferedRows(new AggregatorFactory[]{count, longSum})
    );

    final AggregatorFactory hyperUnique = new HyperUniquesAggregatorFactory("hll", "hll");
    Assertions.assertEquals(
        RowBasedGrouperHelper.MAX_BUFFERED_BYTES / hyperUnique.getMaxIntermediateSizeWithNulls(),
        RowBasedGrouperHelper.computeMaxBufferedRows(new AggregatorFactory[]{hyperUnique})
    );

    // Small enough for rows to be buffered.
    Assertions.assertTrue(
        RowBasedGrouperHelper.computeMaxBufferedRows(new AggregatorFactory[]{hyperUnique})
        >= RowBasedGrouperHelper.MIN_BUFFERED_ROWS
    );

    // Values that can be large leave room for few rows, or none, so rows are not buffered.
    Assertions.assertTrue(
        RowBasedGrouperHelper.computeMaxBufferedRows(
            new AggregatorFactory[]{new StringFirstAggregatorFactory("first", "first", null, 20_000)}
        ) < RowBasedGrouperHelper.MIN_BUFFERED_ROWS
    );
    Assertions.assertEquals(
        10,
        RowBasedGrouperHelper.computeMaxBufferedRows(
            new AggregatorFactory[]{new StringFirstAggregatorFactory("first", "first", null, 100_000), count}
        )
    );
    Assertions.assertEquals(
        0,
        RowBasedGrouperHelper.computeMaxBufferedRows(
            new AggregatorFactory[]{new StringFirstAggregatorFactory("first", "first", null, 2_000_000)}
        )
    );
  }

  private static GroupByQuery makeQuery(
      final ColumnType dimensionType,
      final AggregatorFactory aggregatorFactory,
      final Map<String, Object> context
  )
  {
    return GroupByQuery
        .builder()
        .setDataSource("test")
        .setInterval("2020-01-01/2020-02-01")
        .setGranularity(Granularities.ALL)
        .setDimensions(new DefaultDimensionSpec("d", "d", dimensionType))
        .setAggregatorSpecs(aggregatorFactory)
        .setContext(context)
        .build();
  }

  private Pair<Grouper<RowBasedKey>, Supplier<BufferingAccumulator>> makePair(
      final GroupByQuery query,
      final int concurrencyHint
  ) throws IOException
  {
    final int bufferSize = 4 * 1024 * 1024;
    final GroupByStatsProvider.PerQueryStats perQueryStats = new GroupByStatsProvider.PerQueryStats();

    return RowBasedGrouperHelper.createGrouperBufferingAccumulatorPair(
        query,
        new GroupByQueryConfig().withOverrides(query),
        new DruidProcessingConfig()
        {
          @Override
          public String getFormatString()
          {
            return null;
          }
        },
        Suppliers.ofInstance(ByteBuffer.allocate(bufferSize)),
        null,
        concurrencyHint,
        new LimitedTemporaryStorage(temporaryFolder.newFolder(), 0, 0, perQueryStats),
        new DefaultObjectMapper(),
        Execs.directExecutor(),
        0,
        false,
        0,
        bufferSize,
        perQueryStats
    );
  }

  private void assertBuffering(final boolean expected, final GroupByQuery query, final int concurrencyHint)
      throws IOException
  {
    final Pair<Grouper<RowBasedKey>, Supplier<BufferingAccumulator>> pair = makePair(query, concurrencyHint);
    try (final Grouper<RowBasedKey> grouper = pair.lhs) {
      final BufferingAccumulator accumulator = pair.rhs.get();
      final BufferingAccumulator otherAccumulator = pair.rhs.get();
      Assertions.assertEquals(expected, accumulator != otherAccumulator);
    }
  }

  /**
   * Number of groups that were aggregated into the grouper so far.
   */
  private static int countGroups(final Grouper<RowBasedKey> grouper) throws IOException
  {
    int numGroups = 0;
    try (final CloseableIterator<Grouper.Entry<RowBasedKey>> iterator = grouper.iterator(false)) {
      while (iterator.hasNext()) {
        iterator.next();
        numGroups++;
      }
    }
    return numGroups;
  }
}
