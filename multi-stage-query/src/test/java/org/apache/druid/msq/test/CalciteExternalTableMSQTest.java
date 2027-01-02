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
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

/**
 * Tests that both planners return the same rows for queries on external tables in MSQ tasks.
 */
@SqlTestFrameworkConfig.ComponentSupplier(StandardMSQComponentSupplier.class)
public class CalciteExternalTableMSQTest extends BaseCalciteQueryTest
{
  // These tables differ only in their rows, so a planner must not mix them up.
  private static final String TABLE_1 = externalTable("a,1\\nb,2\\nabc,3\\n,4");
  private static final String TABLE_2 = externalTable("a,10\\nb,20\\nc,30");

  // MSQ can't pass a string with a null byte to the next stage, so a query fails there if it reads the column "unused".
  private static final String TABLE_WITH_NULL_BYTE =
      """
          TABLE(EXTERN(
            '{"type":"inline","data":"a,1,x\\u0000y\\nb,2,z"}',
            '{"type":"csv","columns":["k","v","unused"]}',
            '[{"name":"k","type":"string"},{"name":"v","type":"long"},{"name":"unused","type":"string"}]'
          ))""";

  private static String externalTable(final String csv)
  {
    return StringUtils.format(
        """
            TABLE(EXTERN(
              '{"type":"inline","data":"%s"}',
              '{"type":"csv","columns":["k","v"]}',
              '[{"name":"k","type":"string"},{"name":"v","type":"long"}]'
            ))""",
        csv
    );
  }

  public static Stream<Arguments> plannersAndJoinAlgorithms()
  {
    return Arrays.stream(PlannerStrategy.values())
                 .flatMap(
                     plannerStrategy ->
                         Arrays.stream(JoinAlgorithm.values())
                               .map(joinAlgorithm -> Arguments.of(plannerStrategy, joinAlgorithm))
                 );
  }

  @ParameterizedTest
  @EnumSource(PlannerStrategy.class)
  public void testFilterGroupBySortAndLimit(final PlannerStrategy plannerStrategy)
  {
    testExternalQuery(
        plannerStrategy,
        JoinAlgorithm.BROADCAST,
        StringUtils.format(
            """
                SELECT
                  SUBSTRING(k, 1, 1) AS k1,
                  COUNT(*) AS cnt,
                  SUM(v) AS total
                FROM %s
                WHERE v < 4
                GROUP BY SUBSTRING(k, 1, 1)
                ORDER BY total DESC
                LIMIT 1""",
            TABLE_1
        ),
        ImmutableList.of(new Object[]{"a", 2L, 4L})
    );
  }

  @ParameterizedTest
  @MethodSource("plannersAndJoinAlgorithms")
  public void testJoinOfExternalTables(final PlannerStrategy plannerStrategy, final JoinAlgorithm joinAlgorithm)
  {
    testExternalQuery(
        plannerStrategy,
        joinAlgorithm,
        StringUtils.format(
            """
                SELECT
                  t1.k,
                  t1.v,
                  t2.v AS v2
                FROM %s AS t1
                LEFT JOIN %s AS t2 ON t1.k = t2.k
                WHERE t1.k IS NOT NULL
                ORDER BY t1.k""",
            TABLE_1,
            TABLE_2
        ),
        ImmutableList.of(
            new Object[]{"a", 1L, 10L},
            new Object[]{"abc", 3L, null},
            new Object[]{"b", 2L, 20L}
        )
    );
  }

  @ParameterizedTest
  @MethodSource("plannersAndJoinAlgorithms")
  public void testJoinWithTable(final PlannerStrategy plannerStrategy, final JoinAlgorithm joinAlgorithm)
  {
    testExternalQuery(
        plannerStrategy,
        joinAlgorithm,
        StringUtils.format(
            """
                SELECT
                  t1.k,
                  t1.v,
                  foo.dim1
                FROM %s AS t1
                INNER JOIN foo ON t1.k = foo.dim2
                ORDER BY foo.dim1""",
            TABLE_1
        ),
        ImmutableList.of(
            new Object[]{"a", 1L, ""},
            new Object[]{"a", 1L, "1"},
            new Object[]{"abc", 3L, "def"}
        )
    );
  }

  @ParameterizedTest
  @MethodSource("plannersAndJoinAlgorithms")
  public void testJoinReadsOnlyUsedColumns(final PlannerStrategy plannerStrategy, final JoinAlgorithm joinAlgorithm)
  {
    testExternalQuery(
        plannerStrategy,
        joinAlgorithm,
        StringUtils.format(
            """
                SELECT SUM(t1.v * t2.v)
                FROM %s AS t1
                INNER JOIN %s AS t2 ON t1.k = t2.k""",
            TABLE_WITH_NULL_BYTE,
            TABLE_2
        ),
        ImmutableList.<Object[]>of(new Object[]{50L})
    );
  }

  @ParameterizedTest
  @MethodSource("plannersAndJoinAlgorithms")
  public void testJoinWithoutUsedColumnsOnTheLeft(final PlannerStrategy plannerStrategy, final JoinAlgorithm joinAlgorithm)
  {
    testExternalQuery(
        plannerStrategy,
        joinAlgorithm,
        StringUtils.format(
            """
                SELECT SUM(t2.v)
                FROM %s AS t1
                CROSS JOIN %s AS t2""",
            TABLE_WITH_NULL_BYTE,
            TABLE_2
        ),
        ImmutableList.<Object[]>of(new Object[]{120L})
    );
  }

  @ParameterizedTest
  @EnumSource(PlannerStrategy.class)
  public void testSubqueryReadsOnlyUsedColumns(final PlannerStrategy plannerStrategy)
  {
    testExternalQuery(
        plannerStrategy,
        JoinAlgorithm.BROADCAST,
        StringUtils.format(
            """
                SELECT SUM(v)
                FROM (
                  SELECT *
                  FROM %s
                  ORDER BY v
                  LIMIT 1
                )""",
            TABLE_WITH_NULL_BYTE
        ),
        ImmutableList.<Object[]>of(new Object[]{1L})
    );
  }

  @ParameterizedTest
  @MethodSource("plannersAndJoinAlgorithms")
  public void testExternalTableInSubquery(final PlannerStrategy plannerStrategy, final JoinAlgorithm joinAlgorithm)
  {
    testExternalQuery(
        plannerStrategy,
        joinAlgorithm,
        StringUtils.format(
            """
                SELECT dim1
                FROM foo
                WHERE dim2 IN (
                  SELECT k
                  FROM %s
                  WHERE v > 1
                )""",
            TABLE_1
        ),
        ImmutableList.<Object[]>of(new Object[]{"def"})
    );
  }

  @ParameterizedTest
  @EnumSource(PlannerStrategy.class)
  public void testUnnest(final PlannerStrategy plannerStrategy)
  {
    testExternalQuery(
        plannerStrategy,
        JoinAlgorithm.BROADCAST,
        """
            SELECT
              t.k,
              u.n
            FROM TABLE(EXTERN(
              '{"type":"inline","data":"{\\"k\\":\\"a\\",\\"arr\\":[1,2]}\\n{\\"k\\":\\"b\\",\\"arr\\":[3]}"}',
              '{"type":"json"}',
              '[{"name":"k","type":"string"},{"name":"arr","type":"ARRAY<LONG>"}]'
            )) AS t
            CROSS JOIN UNNEST(t.arr) AS u(n)
            WHERE u.n > 1
            ORDER BY u.n""",
        ImmutableList.of(new Object[]{"a", 2L}, new Object[]{"b", 3L})
    );
  }

  private void testExternalQuery(
      final PlannerStrategy plannerStrategy,
      final JoinAlgorithm joinAlgorithm,
      final String sql,
      final List<Object[]> expectedResults
  )
  {
    testBuilder()
        .queryContext(
            QueryContext.builder()
                        .putAll(QUERY_CONTEXT_DEFAULT)
                        .put(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy)
                        .put(QueryContextParameters.SQL_JOIN_ALGORITHM, joinAlgorithm)
                        .toMap()
        )
        .authResult(CalciteTests.SUPER_USER_AUTH_RESULT)
        .sql(sql)
        .expectedResults(expectedResults)
        .run();
  }

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .addCustomRunner(
            new ExtractResultsFactory(
                () -> (MSQTestOverlordServiceClient) ((MSQTaskSqlEngine) queryFramework().engine()).overlordClient()
            )
        )
        .skipVectorize(true);
  }
}
