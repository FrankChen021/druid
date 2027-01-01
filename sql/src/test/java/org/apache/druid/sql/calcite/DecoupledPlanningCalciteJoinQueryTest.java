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

package org.apache.druid.sql.calcite;

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class DecoupledPlanningCalciteJoinQueryTest extends CalciteJoinQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  /**
   * The only row that matches has the values 'a' and 'b'. The engine can't join it, but it can replace the join by a filter on a column of the subquery.
   */
  @Test
  public void testJoinOnFilteredMultiValueColumn()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT COUNT(*)
                FROM foo a
                JOIN lookup.lookyloo l ON MV_FILTER_ONLY(a.dim3, ARRAY['a', 'b']) = l.k"""
        )
        .expectedResults(ImmutableList.of(new Object[]{1L}))
        .run();
  }

  /**
   * The condition of the lower join needs the column of its subquery. The upper join reads the lower one without a query that could define a virtual column.
   */
  @Test
  public void testLowerJoinOnFilteredMultiValueColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, l.v, m.v
                FROM foo a
                LEFT JOIN lookup.lookyloo l ON MV_FILTER_ONLY(a.dim3, ARRAY['a']) = l.k
                LEFT JOIN lookup.lookyloo m ON a.dim2 = m.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa", "xa"},
                new Object[]{"10.1", null, null},
                new Object[]{"2", null, null},
                new Object[]{"1", null, "xa"},
                new Object[]{"def", null, "xabc"},
                new Object[]{"abc", null, null}
            )
        )
        .run();
  }

  /**
   * The window function needs a subquery for the rows of the join, but not for the rows of its left table.
   */
  @Test
  public void testWindowFunctionOverJoin()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, l.v, ROW_NUMBER() OVER (ORDER BY a.__time)
                FROM foo a
                JOIN lookup.lookyloo l ON a.dim2 = l.k
                WHERE a.m1 > 1"""
        )
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 3))
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", "xa", 1L},
                new Object[]{"def", "xabc", 2L}
            )
        )
        .run();
  }

  /**
   * The Broker already has the rows of the left query, but a window function can't read a join of any kind directly.
   */
  @Test
  public void testWindowFunctionOverFilteredJoinsOfQuery()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim2, m.v, SUM(a.c) OVER (ORDER BY a.dim2)
                FROM (
                  SELECT
                    dim2,
                    COUNT(DISTINCT dim1) AS c
                  FROM foo
                  GROUP BY dim2
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k
                LEFT JOIN lookup.lookyloo m ON l.k = m.k
                WHERE a.c > 1 OR l.v IS NOT NULL"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, null, 2L},
                new Object[]{"a", "xa", 4L},
                new Object[]{"abc", "xabc", 5L}
            )
        )
        .run();
  }

  /**
   * The Broker can't merge the rows of two tables or segments if the window function reads the join without a subquery.
   */
  @Test
  public void testWindowFunctionOverJoinOfTwoTablesAndSubquery()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, b.cnt, COUNT(*) OVER (PARTITION BY a.dim2)
                FROM TABLE(APPEND('foo', 'numfoo')) a
                JOIN (
                  SELECT
                    dim2,
                    COUNT(*) AS cnt
                  FROM foo
                  GROUP BY dim2
                ) b ON a.dim2 = b.dim2
                WHERE a.m1 > 1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"2", 1L, 2L},
                new Object[]{"2", 1L, 2L},
                new Object[]{"1", 2L, 2L},
                new Object[]{"1", 2L, 2L},
                new Object[]{"def", 1L, 2L},
                new Object[]{"def", 1L, 2L}
            )
        )
        .run();
  }

  @Test
  public void testSortByNonTimeColumnOverJoinOfFilteredTableAndLookup()
  {
    testBuilder()
        .sql(
            """
                SELECT foo.dim1, l.v
                FROM foo
                LEFT JOIN lookup.lookyloo l ON foo.dim1 = l.k
                WHERE foo.m1 > 2
                ORDER BY foo.dim1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", null},
                new Object[]{"2", null},
                new Object[]{"abc", "xabc"},
                new Object[]{"def", null}
            )
        )
        .run();
  }

  /**
   * The Broker can't merge the rows of two tables or segments if the join that it sorts reads them without a subquery.
   */
  @Test
  public void testSortByNonTimeColumnOverJoinOfTwoTablesAndSubquery()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, b.cnt
                FROM TABLE(APPEND('foo', 'numfoo')) a
                JOIN (
                  SELECT
                    dim2,
                    COUNT(*) AS cnt
                  FROM foo
                  GROUP BY dim2
                ) b ON a.dim2 = b.dim2
                WHERE a.m1 > 1
                ORDER BY a.dim1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", 2L},
                new Object[]{"1", 2L},
                new Object[]{"2", 1L},
                new Object[]{"2", 1L},
                new Object[]{"def", 1L},
                new Object[]{"def", 1L}
            )
        )
        .run();
  }

  /**
   * If the upper join reads the lower one directly, COALESCE runs before the lower join and is NULL in the rows without a match.
   */
  @Test
  public void testExpressionOverJoinOfRightJoin()
  {
    testBuilder()
        .sql(
            """
                SELECT a.k, COALESCE(a.m1, 3)
                FROM (
                  SELECT
                    f.m1,
                    l.k,
                    l.k || '' AS k2
                  FROM foo f
                  RIGHT JOIN lookup.lookyloo l ON f.dim1 = l.k
                ) a
                JOIN lookup.lookyloo b ON a.k2 = b.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 6.0f},
                new Object[]{"6", 3.0f},
                new Object[]{"a", 3.0f},
                new Object[]{"nosuchkey", 3.0f}
            )
        )
        .run();
  }

  /**
   * The native engine checks the filter of the subquery before the RIGHT join, so the join returns too many rows without a match.
   * The upper filter doesn't let them through, but only if it isn't a part of the same query.
   */
  @Test
  public void testFiltersOverRightJoin()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, a.k, m.v
                FROM (
                  SELECT
                    f.dim1,
                    l.k
                  FROM foo f
                  RIGHT JOIN lookup.lookyloo l ON f.dim2 = l.k
                  WHERE ABS(f.m1) > 1
                ) a
                LEFT JOIN lookup.lookyloo m ON a.k = m.k
                WHERE a.dim1 <> 'def'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"1", "a", "xa"}))
        .run();
  }

  /**
   * Above the RIGHT join, the columns of the empty table a are the constant NULL. Calcite doesn't allow filters that compare it with something.
   */
  @Test
  public void testFilterOnNullBelowJoins()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT COUNT(*)
                FROM (
                  SELECT
                    dim1,
                    cnt
                  FROM foo
                  WHERE m1 > 10 AND m1 < 5
                ) a
                RIGHT JOIN lookup.lookyloo b ON a.dim1 = b.k
                JOIN lookup.lookyloo c ON SUBSTRING(a.dim1, 1, 1) = c.k
                JOIN lookup.lookyloo d ON b.k = d.k
                WHERE a.cnt < 5
                  AND c.v <> 'xa'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{0L}))
        .run();
  }

  /**
   * The filter is always false, because table a is empty. If an empty table replaced it, the planner couldn't convert the projection above it.
   */
  @Test
  public void testFilterThatIsAlwaysFalseBelowJoins()
  {
    testBuilder()
        .sql(
            """
                SELECT d.x
                FROM (
                  SELECT
                    dim1,
                    cnt
                  FROM foo
                  WHERE m1 > 10 AND m1 < 5
                ) a
                RIGHT JOIN (VALUES ('a', 1), ('abc', 2)) b(s, x) ON a.dim1 = b.s
                JOIN (VALUES (1), (2)) c(x) ON b.x = c.x
                JOIN (VALUES (1), (2)) d(x) ON c.x = d.x
                WHERE a.cnt < 5"""
        )
        .expectedResults(ImmutableList.of())
        .run();
  }

  /**
   * A GROUP BY that reads the column dim1 itself ignores the cast. It returns NULL for '10.1', but the cast returns 10.
   */
  @Test
  public void testGroupByCastOfLeftTable()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT a.x, COUNT(*)
                FROM (
                  SELECT
                    dim2,
                    CAST(dim1 AS BIGINT) AS x
                  FROM foo
                  WHERE m1 > 1
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k
                GROUP BY a.x"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 2L},
                new Object[]{1L, 1L},
                new Object[]{2L, 1L},
                new Object[]{10L, 1L}
            )
        )
        .run();
  }

  /**
   * Table a has the values 1, 1 and 0. Without the cast, they would be 1.0, 1.7 and 0.0.
   */
  @Test
  public void testAggregationsOfCastOfLeftTable()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  COUNT(DISTINCT a.x),
                  AVG(a.x),
                  COUNT(*) FILTER (WHERE a.x = 1)
                FROM (
                  SELECT
                    dim2,
                    CAST(dbl1 AS BIGINT) AS x
                  FROM numfoo
                  WHERE m1 < 4
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k"""
        )
        .expectedResults(ImmutableList.of(new Object[]{2L, 2 / 3.0, 2L}))
        .run();
  }

  /**
   * A filter that reads the column dim1 itself doesn't find '10.1'.
   */
  @Test
  public void testFilterOnCastOfLeftTableAndLookup()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, a.x, l.v
                FROM (
                  SELECT
                    dim1,
                    dim2,
                    CAST(dim1 AS BIGINT) AS x
                  FROM foo
                  WHERE m1 > 1
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k
                WHERE a.x = 10 OR l.v = 'xabc'"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"10.1", 10L, null},
                new Object[]{"def", null, "xabc"}
            )
        )
        .run();
  }

  /**
   * The cast of 1.0 returns the string '1.0'. A filter that reads the column dbl1 itself finds this row, because the numbers 1.0 and 1 are equal.
   */
  @Test
  public void testFilterOnCastToStringOfLeftTableAndLookup()
  {
    testBuilder()
        .sql(
            """
                SELECT a.x, l.v
                FROM (
                  SELECT
                    dim2,
                    CAST(dbl1 AS VARCHAR) AS x
                  FROM numfoo
                  WHERE m1 < 6
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k
                WHERE a.x = '1' OR l.v = 'xabc'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{null, "xabc"}))
        .run();
  }

  /**
   * Both casts together return to the type of the column dim1. A query that reads dim1 itself returns '10.1' instead of '10', and 'def' instead of NULL.
   */
  @Test
  public void testCastOfCastOfLeftTable()
  {
    testBuilder()
        .sql(
            """
                SELECT CAST(a.x AS VARCHAR), l.v
                FROM (
                  SELECT
                    dim2,
                    CAST(dim1 AS BIGINT) AS x
                  FROM foo
                  WHERE m1 > 1 AND m1 < 6
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"10", null},
                new Object[]{"2", null},
                new Object[]{"1", "xa"},
                new Object[]{null, "xabc"}
            )
        )
        .run();
  }

  /**
   * MV_FILTER_NONE ignores both casts, too, if it can read the column dim1 itself.
   */
  @Test
  public void testMultiValueFilterOnCastOfLeftTable()
  {
    testBuilder()
        .sql(
            """
                SELECT MV_FILTER_NONE(CAST(a.x AS VARCHAR), ARRAY['2']), l.v
                FROM (
                  SELECT
                    dim2,
                    CAST(dim1 AS BIGINT) AS x
                  FROM foo
                  WHERE m1 > 1 AND m1 < 6
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"10", null},
                new Object[]{null, null},
                new Object[]{"1", "xa"},
                new Object[]{null, "xabc"}
            )
        )
        .run();
  }

  /**
   * The filter moves above the join, but the query still has to read only the segments with this time.
   */
  @Test
  public void testUnnestOverJoinWithTimeOfLeftTable()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, u.x
                FROM foo a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k
                CROSS JOIN UNNEST(ARRAY[a.dim2, l.v]) AS u(x)
                WHERE a.__time = TIMESTAMP '2000-01-01'"""
        )
        .expectedQuery(
            newScanQueryBuilder()
                .dataSource(
                    UnnestDataSource.create(
                        FilteredDataSource.create(
                            join(
                                new TableDataSource(CalciteTests.DATASOURCE1),
                                new LookupDataSource("lookyloo"),
                                "j0.",
                                "(\"dim2\" == \"j0.k\")",
                                JoinType.LEFT
                            ),
                            range("__time", ColumnType.LONG, timestamp("2000-01-01"), timestamp("2000-01-01"), false, false)
                        ),
                        expressionVirtualColumn("_j0.unnest", "array(\"dim2\",\"j0.v\")", ColumnType.STRING_ARRAY),
                        null
                    )
                )
                .intervals(querySegmentSpec(Intervals.of("2000-01-01T00:00:00.000Z/2000-01-01T00:00:00.001Z")))
                .columns("dim1", "_j0.unnest")
                .columnTypes(ColumnType.STRING, ColumnType.STRING)
                .build()
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "a"},
                new Object[]{"", "xa"}
            )
        )
        .run();
  }

  /**
   * If the UNNEST reads the INNER join without a subquery, the join drops the columns of numfoo, because the query itself doesn't read them.
   */
  @Test
  public void testUnnestOverJoinsWithExpression()
  {
    testBuilder()
        .sql(
            """
                SELECT f.dim1, l.v, u.x
                FROM foo f
                JOIN numfoo n ON f.m1 = n.m1
                LEFT JOIN lookup.lookyloo l ON LOWER(f.dim1) = l.k
                CROSS JOIN UNNEST(ARRAY[n.dim4]) AS u(x)"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", null, "a"},
                new Object[]{"10.1", null, "a"},
                new Object[]{"2", null, "a"},
                new Object[]{"1", null, "b"},
                new Object[]{"def", null, "b"},
                new Object[]{"abc", "xabc", "b"}
            )
        )
        .run();
  }

  /**
   * Without the subquery for foo and numfoo, the RIGHT join returns its unmatched rows once for each of the two tables.
   */
  @Test
  public void testRightJoinOnUnnestOverJoinOfFilteredTables()
  {
    testBuilder()
        .sql(
            """
                SELECT a.x, l.k
                FROM (
                  SELECT u.x
                  FROM TABLE(APPEND('foo', 'numfoo')) f
                  LEFT JOIN lookup.lookyloo m ON f.dim1 = m.k
                  CROSS JOIN UNNEST(ARRAY[m.k, m.v]) AS u(x)
                  WHERE f.m1 > 1
                    AND (m.v IS NULL OR f.m2 > 5)
                ) a
                RIGHT JOIN lookup.lookyloo l ON a.x = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", "abc"},
                new Object[]{"abc", "abc"},
                new Object[]{null, "6"},
                new Object[]{null, "a"},
                new Object[]{null, "nosuchkey"}
            )
        )
        .run();
  }

  /**
   * The GROUP BY has to filter its groups itself. Otherwise, the Broker reads all of them into memory first.
   */
  @Test
  public void testHavingOverJoin()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT a.dim2, a.dim1, MAX(l.v)
                FROM (
                  SELECT
                    dim2,
                    dim1,
                    m1
                  FROM foo
                  WHERE m1 > 1
                ) a
                LEFT JOIN lookup.lookyloo l ON a.dim2 = l.k
                GROUP BY a.dim2, a.dim1
                HAVING MAX(a.m1) > 4"""
        )
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 3))
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, "abc", null},
                new Object[]{"abc", "def", "xabc"}
            )
        )
        .run();
  }

  /**
   * The output has the FLOAT a.x, and the join needs it as a DOUBLE. The query with the GROUP BY can't return both, but the one with the outer filter can.
   */
  @Test
  public void testJoinOnFloatOfFilteredGroups()
  {
    testBuilder()
        .sql(
            """
                SELECT a.x, b.dim1
                FROM (
                  SELECT
                    dim2,
                    MAX(m1) AS x
                  FROM foo
                  GROUP BY dim2
                  HAVING COUNT(*) > 1
                ) a
                JOIN numfoo b ON a.x = b.m2
                WHERE a.x > 5"""
        )
        .expectedResults(ImmutableList.of(new Object[]{6.0F, "abc"}))
        .run();
  }

  @MethodSource("provideQueryContexts")
  @ParameterizedTest(name = "{0}")
  @DecoupledTestConfig
  public void ensureDecoupledTestConfigAnnotationWorks(Map<String, Object> queryContext)
  {
    assertNotNull(queryFrameworkRule.getAnnotation(DecoupledTestConfig.class));
    assertNotNull(queryContext);
  }
}
