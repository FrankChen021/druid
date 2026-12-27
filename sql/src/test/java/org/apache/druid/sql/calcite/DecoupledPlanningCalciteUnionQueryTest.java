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
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Collections;
import java.util.Map;

public class DecoupledPlanningCalciteUnionQueryTest extends CalciteUnionQueryTest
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

  @Test
  public void testUnionAllLookups()
  {
    // Lookups cannot be arms of a UnionDataSource, so the union runs one query per arm. The coupled planner rejects
    // this query outright, so the case only arises here.
    skipVectorize();
    testBuilder()
        .sql(
            "SELECT COUNT(*) FROM (\n"
            + "SELECT k FROM lookup.lookyloo\n"
            + "UNION ALL\n"
            + "SELECT k FROM lookup.lookyloo\n"
            + ")"
        )
        .expectedResults(ImmutableList.of(new Object[]{8L}))
        .run();
  }

  /**
   * The data servers can read both tables and apply the limit, so the tables must not become subqueries.
   */
  @Test
  public void testUnionAllTablesLimit()
  {
    testBuilder()
        .sql(
            """
                SELECT dim1
                FROM foo
                UNION ALL
                SELECT dim1
                FROM numfoo
                LIMIT 8"""
        )
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(
                        new UnionDataSource(
                            ImmutableList.of(
                                new TableDataSource(CalciteTests.DATASOURCE1),
                                new TableDataSource(CalciteTests.DATASOURCE3)
                            )
                        )
                    )
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("dim1")
                    .columnTypes(ColumnType.STRING)
                    .limit(8)
                    .context(QUERY_CONTEXT_DEFAULT)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{""},
                new Object[]{"10.1"},
                new Object[]{"2"},
                new Object[]{"1"},
                new Object[]{"def"},
                new Object[]{"abc"},
                new Object[]{""},
                new Object[]{"10.1"}
            )
        )
        .run();
  }

  /**
   * A lookup can't be an arm of a {@link UnionDataSource}, so the Broker reads both inputs as subqueries.
   * The limit must also apply to them.
   */
  @Test
  public void testUnionAllTableAndLookupLimit()
  {
    skipVectorize();
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 6))
        .sql(
            """
                SELECT COUNT(*)
                FROM (
                  SELECT dim1
                  FROM foo
                  UNION ALL
                  SELECT k
                  FROM lookup.lookyloo
                  LIMIT 2
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{2L}))
        .run();
  }

  /**
   * The native queries return more columns than the inputs of the union, and in another order.
   */
  @Test
  public void testUnionAllOfDifferentQueryTypes()
  {
    testBuilder()
        .sql(
            """
                SELECT dim1, cnt
                FROM foo
                WHERE m1 = 5
                UNION ALL
                SELECT 'all', COUNT(*)
                FROM numfoo
                UNION ALL
                SELECT dim2, SUM(cnt) * 10
                FROM foo
                WHERE m1 > 4
                GROUP BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def", 1L},
                new Object[]{"all", 6L},
                new Object[]{null, 10L},
                new Object[]{"abc", 10L}
            )
        )
        .run();
  }

  /**
   * The Broker doesn't hold the rows of the inputs in memory, so they don't count as rows of subqueries.
   */
  @Test
  public void testUnionAllReturnsMoreThanMaxSubqueryRows()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 1))
        .sql(
            """
                SELECT dim1
                FROM foo
                WHERE m1 > 4
                UNION ALL
                SELECT dim2
                FROM foo
                GROUP BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def"},
                new Object[]{"abc"},
                new Object[]{null},
                new Object[]{""},
                new Object[]{"a"},
                new Object[]{"abc"}
            )
        )
        .run();
  }

  /**
   * The default planner can't plan this query because of the OFFSET.
   */
  @Test
  public void testUnionAllLimitOffset()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 1))
        .sql(
            """
                SELECT dim1
                FROM foo
                WHERE m1 > 4
                UNION ALL
                SELECT dim2
                FROM foo
                GROUP BY dim2
                LIMIT 3 OFFSET 1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc"},
                new Object[]{null},
                new Object[]{""}
            )
        )
        .run();
  }

  /**
   * The native queries return more columns than the inputs of the union, and in another order.
   */
  @Test
  public void testGroupByOverUnionAllOfDifferentQueryTypes()
  {
    skipVectorize();
    testGroupByOverUnionAllOfDifferentQueryTypes(Map.of());
  }

  /**
   * With this limit, the Broker keeps the rows of the union as frames.
   */
  @Test
  public void testGroupByOverUnionAllOfDifferentQueryTypesWithMaxSubqueryBytes()
  {
    testGroupByOverUnionAllOfDifferentQueryTypes(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_BYTES, "100000"));
  }

  private void testGroupByOverUnionAllOfDifferentQueryTypes(final Map<String, Object> queryContext)
  {
    testBuilder()
        .queryContext(queryContext)
        .sql(
            """
                SELECT
                  dim2,
                  SUM(cnt)
                FROM (
                  SELECT
                    dim2,
                    SUM(cnt) * 10 AS cnt
                  FROM foo
                  GROUP BY dim2
                  UNION ALL
                  SELECT
                    'a',
                    COUNT(*)
                  FROM numfoo
                )
                GROUP BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 20L},
                new Object[]{"", 10L},
                new Object[]{"a", 26L},
                new Object[]{"abc", 10L}
            )
        )
        .run();
  }

  @Test
  public void testGroupByOverUnionAllOfDifferentTypes()
  {
    skipVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  x,
                  COUNT(*)
                FROM (
                  SELECT cnt AS x
                  FROM foo
                  GROUP BY cnt
                  UNION ALL
                  SELECT SUM(m1) / 2
                  FROM foo
                  GROUP BY dim2
                )
                GROUP BY x"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{1.0, 1L},
                new Object[]{1.5, 1L},
                new Object[]{2.5, 2L},
                new Object[]{4.0, 1L}
            )
        )
        .run();
  }

  /**
   * The sort is pushed into both inputs. Each of them has only one value in the column {@code source},
   * so another rule removes this column from the pushed sort.
   */
  @Test
  public void testUnionAllSortedByConstantsOfInputs()
  {
    // The GROUP BY over the sorted rows cannot vectorize.
    cannotVectorize();
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.USE_APPROXIMATE_COUNT_DISTINCT, false))
        .sql(
            """
                SELECT COUNT(DISTINCT dim1)
                FROM (
                  SELECT *
                  FROM (
                    SELECT
                      dim1,
                      1 AS source
                    FROM foo
                    GROUP BY dim1
                    UNION ALL
                    SELECT
                      dim1,
                      2 AS source
                    FROM numfoo
                    GROUP BY dim1
                  )
                  ORDER BY dim1, source
                  LIMIT 5
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{3L}))
        .run();
  }

  /**
   * The intermediate values of STRING_AGG are arrays, but the queries return the final values.
   */
  @Test
  public void testOrderByOverUnionAllWithStringAgg()
  {
    testOrderByOverUnionAllWithStringAgg(Map.of());
  }

  @Test
  public void testOrderByOverUnionAllWithStringAggAndMaxSubqueryBytes()
  {
    testOrderByOverUnionAllWithStringAgg(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_BYTES, "100000"));
  }

  private void testOrderByOverUnionAllWithStringAgg(final Map<String, Object> queryContext)
  {
    skipVectorize();
    testBuilder()
        .queryContext(queryContext)
        .sql(
            """
                SELECT
                  a,
                  b
                FROM (
                  SELECT
                    dim2 AS a,
                    STRING_AGG(dim1, '|') AS b
                  FROM foo
                  WHERE dim2 <> ''
                  GROUP BY dim2
                  UNION ALL
                  SELECT
                    'b',
                    STRING_AGG(dim2, '|')
                  FROM foo
                )
                ORDER BY a"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "|1"},
                new Object[]{"abc", "def"},
                new Object[]{"b", "a||a|abc"}
            )
        )
        .run();
  }

  /**
   * The first input uses the same column twice, the second one doesn't.
   */
  @Test
  public void testGroupByOverUnionAllWithRepeatedColumn()
  {
    skipVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  a,
                  b,
                  COUNT(*)
                FROM (
                  SELECT
                    dim2 AS a,
                    dim2 AS b
                  FROM foo
                  GROUP BY dim2
                  UNION ALL
                  SELECT
                    dim2,
                    dim1
                  FROM foo
                  WHERE m1 > 4
                  GROUP BY dim1, dim2
                )
                GROUP BY a, b"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, null, 1L},
                new Object[]{null, "abc", 1L},
                new Object[]{"", "", 1L},
                new Object[]{"a", "a", 1L},
                new Object[]{"abc", "abc", 1L},
                new Object[]{"abc", "def", 1L}
            )
        )
        .run();
  }

  /**
   * The timestamps of the union aren't sorted, and one of them is null.
   */
  @Test
  public void testGroupByMonthOverUnionAll()
  {
    skipVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  FLOOR(t TO MONTH),
                  COUNT(*)
                FROM (
                  SELECT __time AS t
                  FROM foo
                  WHERE m1 > 2
                  UNION ALL
                  SELECT MIN(__time)
                  FROM foo
                  UNION ALL
                  SELECT MIN(__time)
                  FROM foo
                  WHERE m1 > 6
                )
                GROUP BY 1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 1L},
                new Object[]{timestamp("2000-01-01"), 2L},
                new Object[]{timestamp("2001-01-01"), 3L}
            )
        )
        .run();
  }

  @Test
  public void testOrderByTimeOverUnionAll()
  {
    testBuilder()
        .sql(
            """
                SELECT t
                FROM (
                  SELECT __time AS t
                  FROM foo
                  WHERE m1 > 4
                  UNION ALL
                  SELECT MIN(__time)
                  FROM foo
                )
                ORDER BY t"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{timestamp("2000-01-01")},
                new Object[]{timestamp("2001-01-02")},
                new Object[]{timestamp("2001-01-03")}
            )
        )
        .run();
  }

  /**
   * The data servers can read both tables of the second input together, but not the whole union.
   */
  @Test
  public void testGroupByOverUnionAllWithUnionOfTables()
  {
    skipVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  dim2,
                  SUM(cnt)
                FROM (
                  SELECT
                    dim2,
                    COUNT(*) AS cnt
                  FROM foo
                  GROUP BY dim2
                  UNION ALL
                  SELECT
                    'all',
                    COUNT(*)
                  FROM (
                    SELECT dim1
                    FROM foo
                    UNION ALL
                    SELECT dim1
                    FROM numfoo
                  )
                )
                GROUP BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 2L},
                new Object[]{"", 1L},
                new Object[]{"a", 2L},
                new Object[]{"abc", 1L},
                new Object[]{"all", 12L}
            )
        )
        .run();
  }

  /**
   * Each input needs merge buffers. There are enough of them if the inputs run one after another.
   */
  @SqlTestFrameworkConfig.NumMergeBuffers(3)
  @Test
  public void testCountOverUnionAllWithFewMergeBuffers()
  {
    skipVectorize();
    final String input =
        """
            SELECT
              dim2,
              COUNT(*) AS cnt
            FROM (
              SELECT DISTINCT
                dim1,
                dim2
              FROM foo
            )
            GROUP BY dim2""";
    testBuilder()
        .sql(
            StringUtils.format(
                """
                    SELECT SUM(cnt)
                    FROM (
                    %s
                    )""",
                String.join("\nUNION ALL\n", Collections.nCopies(5, input))
            )
        )
        .expectedResults(ImmutableList.of(new Object[]{30L}))
        .run();
  }

  /**
   * In the first input, both sort keys are the same column, so another rule removes one of them from the pushed sort.
   */
  @Test
  public void testUnionAllSortedByRepeatedColumnOfInput()
  {
    // The GROUP BY over the sorted rows cannot vectorize.
    cannotVectorize();
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.USE_APPROXIMATE_COUNT_DISTINCT, false))
        .sql(
            """
                SELECT COUNT(DISTINCT x)
                FROM (
                  SELECT *
                  FROM (
                    SELECT
                      dim1 AS x,
                      dim1 AS y
                    FROM foo
                    GROUP BY dim1
                    UNION ALL
                    SELECT
                      dim1,
                      dim2
                    FROM foo
                    GROUP BY dim1, dim2
                  )
                  ORDER BY x, y
                  LIMIT 5
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{3L}))
        .run();
  }
}
