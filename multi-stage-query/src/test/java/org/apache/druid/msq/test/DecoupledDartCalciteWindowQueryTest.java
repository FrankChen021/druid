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

package org.apache.druid.msq.test;

import com.google.common.collect.ImmutableList;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteWindowQueryTest;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Runs {@link CalciteWindowQueryTest} with Dart and the decoupled planner.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public class DecoupledDartCalciteWindowQueryTest extends CalciteWindowQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED_DART);

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testSeveralWindows(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT
                  dim2,
                  m1,
                  SUM(m1 + m2) OVER (PARTITION BY dim2 ORDER BY m1 DESC),
                  ROW_NUMBER() OVER (PARTITION BY 'a' ORDER BY 1, m1 DESC),
                  SUM(m1) OVER (ORDER BY m1 ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
                  COUNT(*) OVER ()
                FROM foo
                ORDER BY m1
                LIMIT 10"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", 1.0f, 10.0, 6L, 3.0, 6L},
                new Object[]{null, 2.0f, 16.0, 5L, 6.0, 6L},
                new Object[]{"", 3.0f, 6.0, 4L, 9.0, 6L},
                new Object[]{"a", 4.0f, 8.0, 3L, 12.0, 6L},
                new Object[]{"abc", 5.0f, 10.0, 2L, 15.0, 6L},
                new Object[]{null, 6.0f, 12.0, 1L, 11.0, 6L}
            )
        )
        .run();
  }

  /**
   * The first window leaves the rows in the order that the second one needs, but the shuffle between them loses it.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testPartitionByAfterOrderByTheSameColumns(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT
                  dim2,
                  dim1,
                  SUM(m1) OVER (ORDER BY dim2, dim1),
                  SUM(m1) OVER (PARTITION BY dim2 ORDER BY dim1)
                FROM foo
                ORDER BY dim2, dim1
                LIMIT 10"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, "10.1", 2.0, 2.0},
                new Object[]{null, "abc", 8.0, 8.0},
                new Object[]{"", "2", 11.0, 3.0},
                new Object[]{"a", "", 12.0, 1.0},
                new Object[]{"a", "1", 16.0, 5.0},
                new Object[]{"abc", "def", 21.0, 5.0}
            )
        )
        .run();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testPartitionByAfterPartitionByMoreColumns(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT a, b, COUNT(*) OVER (PARTITION BY a, b), COUNT(*) OVER (PARTITION BY a)
                FROM (VALUES (1, 1), (1, 2), (1, 2), (2, 1)) AS t(a, b)
                ORDER BY a, b
                LIMIT 10"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{1, 1, 1L, 3L},
                new Object[]{1, 2, 2L, 3L},
                new Object[]{1, 2, 2L, 3L},
                new Object[]{2, 1, 1L, 1L}
            )
        )
        .run();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testSumOfConstant(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT dim2, m1, SUM(2) OVER (PARTITION BY dim2 ORDER BY m1), SUM(3) OVER ()
                FROM foo
                ORDER BY m1
                LIMIT 10"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", 1.0f, 2L, 18L},
                new Object[]{null, 2.0f, 2L, 18L},
                new Object[]{"", 3.0f, 2L, 18L},
                new Object[]{"a", 4.0f, 4L, 18L},
                new Object[]{"abc", 5.0f, 2L, 18L},
                new Object[]{null, 6.0f, 4L, 18L}
            )
        )
        .run();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testFilterSortAndLimitAboveWindow(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT dim2, m1, total
                FROM (SELECT dim2, m1, SUM(m1) OVER (PARTITION BY dim2 ORDER BY m1) AS total FROM foo)
                WHERE total > 1
                ORDER BY total DESC, m1
                LIMIT 2 OFFSET 1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", 4.0f, 5.0},
                new Object[]{"abc", 5.0f, 5.0}
            )
        )
        .run();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testWindowOverNoRows(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT dim2, COUNT(*) OVER (), SUM(m1) OVER (PARTITION BY dim2 ORDER BY m1)
                FROM foo
                WHERE dim1 = 'nonexistent'"""
        )
        .expectedResults(ImmutableList.of())
        .run();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testWindowOverRowsWithoutColumns(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT COUNT(*) OVER ()
                FROM foo"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{6L},
                new Object[]{6L},
                new Object[]{6L},
                new Object[]{6L},
                new Object[]{6L},
                new Object[]{6L}
            )
        )
        .run();
  }

  /**
   * The rows without a country are too many for one frame.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void testPartitionOverSeveralFrames(final int targetPartitionsPerWorker)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, targetPartitionsPerWorker))
        .sql(
            """
                SELECT countryName, COUNT(*), MAX(rowNumber), MIN(total), MAX(total)
                FROM (
                  SELECT
                    countryName,
                    ROW_NUMBER() OVER (PARTITION BY countryName ORDER BY __time) AS rowNumber,
                    SUM(added) OVER (PARTITION BY countryName) AS total
                  FROM wikipedia
                )
                GROUP BY countryName
                ORDER BY 2 DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 35445L, 35445L, 8761516L, 8761516L},
                new Object[]{"United States", 528L, 528L, 44433L, 44433L},
                new Object[]{"Italy", 256L, 256L, 41073L, 41073L}
            )
        )
        .run();
  }

  @Test
  public void testTooManyRowsInWindow()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testBuilder()
            .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_ROWS_MATERIALIZED_IN_WINDOW, 5))
            .sql(
                """
                    SELECT dim2, SUM(m1) OVER ()
                    FROM foo"""
            )
            .run()
    );

    Assertions.assertEquals("TooManyRowsInAWindow", e.getErrorCode());
  }
}
