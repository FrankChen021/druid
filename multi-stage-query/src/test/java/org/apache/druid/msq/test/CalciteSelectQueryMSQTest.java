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
import com.google.common.collect.ImmutableMap;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.concurrent.TimeUnit;

/**
 * Runs {@link CalciteQueryTest} but with MSQ engine
 */
@SqlTestFrameworkConfig.ComponentSupplier(StandardMSQComponentSupplier.class)
public class CalciteSelectQueryMSQTest extends CalciteQueryTest
{
  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .addCustomRunner(new ExtractResultsFactory(() -> (MSQTestOverlordServiceClient) ((MSQTaskSqlEngine) queryFramework().engine()).overlordClient()))
        .skipVectorize(true)
        .verifyNativeQueries(new VerifyMSQSupportedNativeQueriesPredicate());
  }

  @Disabled
  @Override
  @Test
  public void testCannotInsertWithNativeEngine()
  {

  }

  @Disabled
  @Override
  @Test
  public void testCannotReplaceWithNativeEngine()
  {

  }

  @Disabled
  @Override
  @Test
  public void testRequireTimeConditionSimpleQueryNegative()
  {

  }

  @Disabled
  @Override
  @Test
  public void testRequireTimeConditionSubQueryNegative()
  {

  }

  @Disabled
  @Override
  @Test
  public void testRequireTimeConditionSemiJoinNegative()
  {

  }

  @Disabled
  @Override
  @Test
  public void testExactCountDistinctWithFilter()
  {

  }

  @Disabled
  @Override
  @Test
  public void testExactCountDistinctWithFilter2()
  {

  }

  @Disabled
  @Override
  @Test
  public void testUnplannableScanOrderByNonTime()
  {

  }

  @Disabled
  @Override
  @Test
  public void testUnSupportedNullsFirst()
  {
  }

  @Disabled
  @Override
  @Test
  public void testUnSupportedNullsLast()
  {
  }

  /**
   * Same query as {@link CalciteQueryTest#testArrayAggQueryOnComplexDatatypes}. ARRAY_AGG is not supported in MSQ currently.
   * Once support is added, this test can be removed and msqCompatible() can be added to the one in CalciteQueryTest.
   */
  @Test
  @Override
  public void testArrayAggQueryOnComplexDatatypes()
  {
    try {
      testQuery("SELECT ARRAY_AGG(unique_dim1) FROM druid.foo", ImmutableList.of(), ImmutableList.of());
      Assertions.fail("query execution should fail");
    }
    catch (ISE e) {
      Assertions.assertTrue(
          e.getMessage().contains("Cannot handle column [a0] with type [ARRAY<COMPLEX<hyperUnique>>]")
      );
    }
  }

  @Test
  @Timeout(value = 40000, unit = TimeUnit.MILLISECONDS)
  public void testJoinMultipleTablesWithWhereCondition()
  {
    testBuilder()
        .queryContext(
            ImmutableMap.of(
                "sqlJoinAlgorithm", "sortMerge"
            )
        )
        .sql(
            "SELECT f2.dim3,sum(f6.m1 * (1- f6.m2)) FROM"
                + " druid.foo as f5, "
                + " druid.foo as f6,  "
                + " druid.numfoo as f7, "
                + " druid.foo2 as f2, "
                + " druid.numfoo as f3, "
                + " druid.foo as f4, "
                + " druid.numfoo as f1, "
                + " druid.foo2 as f8  "
                + "where true"
                + " and f1.dim1 = f2.dim2 "
                + " and f3.dim1 = f4.dim2 "
                + " and f5.dim1 = f6.dim2 "
                + " and f7.dim2 = f8.dim3 "
                + " and f2.dim1 = f4.dim2 "
                + " and f6.dim1 = f8.dim2 "
                + " and f1.dim1 = f7.dim2 "
                + " and f8.dim2 = 'x' "
                + " and f3.__time >= date '2011-11-11' "
                + " and f3.__time < date '2013-11-11' "
                + "group by 1 "
                + "order by 2 desc limit 1001"
        )
        .run();
  }

  /**
   * A scan without columns returns a placeholder column.
   * The constant has the same name and the same type.
   */
  @Test
  public void testWindowFunctionOfConstantWithoutColumns()
  {
    testBuilder()
        .sql(
            """
                SELECT SUM(2) OVER () AS c1
                FROM foo
                WHERE m1 > 3"""
        )
        .expectedResults(ImmutableList.of(new Object[]{6L}, new Object[]{6L}, new Object[]{6L}))
        .run();
  }

  @Test
  public void testSeveralWindowsWithConstantsAndExpressions()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  dim1,
                  SUM(1) OVER (PARTITION BY dim2 ORDER BY m1) AS c1,
                  SUM(m1 + 1) OVER (PARTITION BY cnt ORDER BY m1) AS c2,
                  SUM(2) OVER () AS c3
                FROM foo
                ORDER BY m1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", 1L, 2.0, 12L},
                new Object[]{"10.1", 1L, 5.0, 12L},
                new Object[]{"2", 1L, 9.0, 12L},
                new Object[]{"1", 2L, 14.0, 12L},
                new Object[]{"def", 1L, 20.0, 12L},
                new Object[]{"abc", 2L, 27.0, 12L}
            )
        )
        .run();
  }

  /**
   * Several workers add the constant to the rows of the subquery, so the rows lose their order.
   */
  @ParameterizedTest
  @EnumSource(PlannerStrategy.class)
  public void testWindowFunctionOfConstantAboveSortedSubquery(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(
            QueryContext.ofMap(
                QueryContextParameters.PLANNER_STRATEGY,
                plannerStrategy,
                QueryContextParameters.MAX_NUM_TASKS,
                5
            )
        )
        .sql(
            """
                SELECT dim1, SUM(2) OVER (ORDER BY m1) AS c1
                FROM (
                  SELECT
                    dim1,
                    m1
                  FROM foo
                  ORDER BY m1
                  LIMIT 5
                )"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", 2L},
                new Object[]{"10.1", 4L},
                new Object[]{"2", 6L},
                new Object[]{"1", 8L},
                new Object[]{"def", 10L}
            )
        )
        .run();
  }

  /**
   * The subquery has one row for each {@code dim1}, so the planner may replace its {@code COUNT(*)} by 1.
   */
  @ParameterizedTest
  @EnumSource(PlannerStrategy.class)
  public void testWindowFunctionOfConstantColumnInSubquery(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT c1, c2, MAX(c2) OVER () AS c3
                FROM (
                  SELECT UPPER(dim1) AS c1, COUNT(*) AS c2
                  FROM (SELECT DISTINCT dim1 FROM foo WHERE dim1 = 'abc')
                  GROUP BY UPPER(dim1)
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"ABC", 1L, 1L}))
        .run();
  }
}
