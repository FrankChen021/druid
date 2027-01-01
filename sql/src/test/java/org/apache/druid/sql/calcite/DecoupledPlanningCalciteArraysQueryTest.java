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
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.ProjectDataSource;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.NotYetSupported.Scope;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class DecoupledPlanningCalciteArraysQueryTest extends CalciteArraysQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  /**
   * The left side of the join has two segments.
   * The join would return the rows of its right side that have no match once for each of them,
   * so there has to be a subquery below the UNNEST.
   */
  @Test
  public void testRightJoinWithUnnestOfTwoSegments()
  {
    testBuilder()
        .sql(
            """
                SELECT q.dim1, q.u, l.k
                FROM (
                  SELECT
                    dim1,
                    u
                  FROM (SELECT dim1, dim2 FROM foo UNION ALL SELECT dim1, dim2 FROM foo2)
                  CROSS JOIN UNNEST(ARRAY[dim1, dim2]) AS t(u)
                  WHERE UPPER(dim1) <> 'ABC'
                ) q
                RIGHT JOIN lookup.lookyloo l ON q.u = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "a", "a"},
                new Object[]{"1", "a", "a"},
                new Object[]{"def", "abc", "abc"},
                new Object[]{null, null, "6"},
                new Object[]{null, null, "nosuchkey"}
            )
        )
        .run();
  }

  /**
   * If the query had an interval for each of the two instants, the join would return the rows of its right side that have no match twice.
   */
  @Test
  public void testRightJoinWithUnnestOfTwoInstants()
  {
    testBuilder()
        .sql(
            """
                SELECT q.dim2, l.k
                FROM (
                  SELECT
                    dim2,
                    u
                  FROM foo
                  CROSS JOIN UNNEST(ARRAY[dim1, dim2]) AS t(u)
                  WHERE __time IN (TIMESTAMP '2000-01-01', TIMESTAMP '2001-01-02')
                ) q
                RIGHT JOIN lookup.lookyloo l ON q.u = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "a"},
                new Object[]{"abc", "abc"},
                new Object[]{null, "6"},
                new Object[]{null, "nosuchkey"}
            )
        )
        .run();
  }

  /**
   * The GROUP BY on the left side of the join is a subquery already, so the UNNEST needs none.
   */
  @Test
  public void testRightJoinWithGroupByOfUnnest()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT q.c, l.k
                FROM (
                  SELECT
                    u,
                    COUNT(*) AS c
                  FROM numfoo
                  CROSS JOIN UNNEST(ARRAY[dim2, dim4]) AS t(u)
                  WHERE UPPER(dim1) <> 'ABC'
                  GROUP BY u
                ) q
                RIGHT JOIN lookup.lookyloo l ON q.u = l.k"""
        )
        // The GROUP BY returns 5 rows.
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 5))
        .expectedResults(
            ImmutableList.of(
                new Object[]{5L, "a"},
                new Object[]{1L, "abc"},
                new Object[]{null, "6"},
                new Object[]{null, "nosuchkey"}
            )
        )
        .run();
  }

  /**
   * The engine replaces the INNER join by a filter on dim2.
   * The rows of the RIGHT or FULL join without a match would skip this filter if they weren't the rows of a subquery.
   */
  @ValueSource(strings = {"RIGHT", "FULL"})
  @ParameterizedTest(name = "{0}")
  public void testUnnestWithExpressionOnRightOrFullJoin(final String joinType)
  {
    cannotVectorize();
    testBuilder()
        .sql(
            StringUtils.format(
                """
                    SELECT q.x, COUNT(*)
                    FROM (
                      SELECT
                        UPPER(l.v) AS x,
                        f.dim2,
                        l.k
                      FROM foo f
                      %s JOIN lookup.lookyloo l ON f.dim2 = l.k
                    ) q
                    CROSS JOIN UNNEST(ARRAY[q.k]) AS t(u)
                    JOIN lookup.lookyloo m ON q.dim2 = m.k
                    GROUP BY 1""",
                joinType
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"XA", 2L},
                new Object[]{"XABC", 1L}
            )
        )
        .run();
  }

  /**
   * The native engine can sort the rows of a table only by time.
   * It can sort them by another column if a subquery reads the table, so the subquery below the UNNEST has to stay.
   */
  @Test
  public void testSortedJoinWithUnnestOfFilteredTable()
  {
    testBuilder()
        .sql(
            """
                SELECT f.dim1, l.v
                FROM foo f
                CROSS JOIN UNNEST(ARRAY[f.dim1, f.dim2]) AS u(x)
                JOIN lookup.lookyloo l ON u.x = l.k
                WHERE UPPER(f.dim1) <> '1'
                ORDER BY f.dim1 DESC"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def", "xabc"},
                new Object[]{"abc", "xabc"},
                new Object[]{"", "xa"}
            )
        )
        .run();
  }

  /**
   * The query has to read only the segments with this time.
   * It gets its intervals from a range of __time in its datasource, so this range can't become an equality.
   */
  @Test
  public void testUnnestWithExpressionAndSingleInstant()
  {
    testBuilder()
        .sql(
            """
                SELECT dim1, u
                FROM foo
                CROSS JOIN UNNEST(ARRAY[dim1, dim2]) AS t(u)
                WHERE UPPER(dim1) = 'ABC'
                  AND __time = TIMESTAMP '2001-01-03'"""
        )
        .expectedQuery(
            newScanQueryBuilder()
                .dataSource(
                    UnnestDataSource.create(
                        FilteredDataSource.create(
                            new ProjectDataSource(
                                new TableDataSource(CalciteTests.DATASOURCE1),
                                VirtualColumns.create(expressionVirtualColumn("v0", "upper(\"dim1\")", ColumnType.STRING))
                            ),
                            and(
                                equality("v0", "ABC", ColumnType.STRING),
                                range("__time", ColumnType.LONG, timestamp("2001-01-03"), timestamp("2001-01-03"), false, false)
                            )
                        ),
                        expressionVirtualColumn("j0.unnest", "array(\"dim1\",\"dim2\")", ColumnType.STRING_ARRAY),
                        null
                    )
                )
                .intervals(querySegmentSpec(Intervals.of("2001-01-03T00:00:00.000Z/2001-01-03T00:00:00.001Z")))
                .columns("dim1", "j0.unnest")
                .columnTypes(ColumnType.STRING, ColumnType.STRING)
                .build()
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", "abc"},
                new Object[]{"abc", null}
            )
        )
        .run();
  }

  /**
   * The row 'def' has an empty list in dim3.
   * If t was a computed column of the datasource, UPPER would read NULL there instead of 'none'.
   */
  @Test
  public void testUnnestWithValueForEmptyList()
  {
    testBuilder()
        .sql(
            """
                SELECT u, t, UPPER(t)
                FROM (
                  SELECT
                    dim1,
                    COALESCE(dim3, 'none') AS t
                  FROM foo
                )
                CROSS JOIN UNNEST(ARRAY[dim1]) AS x(u)"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "[\"a\",\"b\"]", "[\"A\",\"B\"]"},
                new Object[]{"10.1", "[\"b\",\"c\"]", "[\"B\",\"C\"]"},
                new Object[]{"2", "d", "D"},
                new Object[]{"1", "", ""},
                new Object[]{"def", "none", "NONE"},
                new Object[]{"abc", "none", "NONE"}
            )
        )
        .run();
  }

  /**
   * The planner checks which value t has if dim1 is NULL. There is none, because it would be a division by zero.
   */
  @Test
  public void testUnnestWithExpressionThatFailsForNull()
  {
    testBuilder()
        .sql(
            """
                SELECT t, u
                FROM (
                  SELECT
                    dim1,
                    CAST(12 / COALESCE(CHAR_LENGTH(dim1), 0) AS VARCHAR) AS t
                  FROM foo
                  WHERE dim1 IN ('abc', '10.1')
                )
                CROSS JOIN UNNEST(ARRAY[dim1]) AS x(u)"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"3", "10.1"},
                new Object[]{"4", "abc"}
            )
        )
        .run();
  }
}
