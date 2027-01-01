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
import org.apache.druid.query.QueryCapacityExceededException;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Collections;
import java.util.List;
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
   * The rows of the first input must not count against the limit of the second one.
   */
  @Test
  public void testUnionAllWithLimitedInput()
  {
    testBuilder()
        .sql(
            """
                SELECT dim1
                FROM foo
                WHERE m1 > 4
                UNION ALL
                (
                  SELECT dim2
                  FROM foo
                  WHERE m1 < 5
                  LIMIT 2
                )"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def"},
                new Object[]{"abc"},
                new Object[]{"a"},
                new Object[]{null}
            )
        )
        .run();
  }

  /**
   * The same if the Broker reads the union as a subquery, and reads the rows of its inputs itself.
   */
  @Test
  public void testCountOverUnionAllWithLimitedInput()
  {
    skipVectorize();
    testBuilder()
        .sql(
            """
                SELECT COUNT(*)
                FROM (
                  SELECT k
                  FROM lookup.lookyloo
                  UNION ALL
                  (
                    SELECT v
                    FROM lookup.lookyloo
                    LIMIT 1
                  )
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{5L}))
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
   * The planner pushes the limit into both inputs of the outer union, and one of them is the union of the first two queries.
   * The Broker must not hold the rows of this inner union in memory either.
   */
  @Test
  public void testUnionAllOfThreeInputsLimit()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 1))
        .sql(
            """
                SELECT dim1, cnt
                FROM foo
                WHERE m1 > 4
                UNION ALL
                SELECT 'all', COUNT(*)
                FROM numfoo
                UNION ALL
                SELECT dim2, COUNT(*)
                FROM foo
                GROUP BY dim2
                LIMIT 5"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def", 1L},
                new Object[]{"abc", 1L},
                new Object[]{"all", 6L},
                new Object[]{null, 2L},
                new Object[]{"", 1L}
            )
        )
        .run();
  }

  @Test
  public void testUnionAllWithLimitedUnionAllAsInput()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 1))
        .sql(
            """
                (
                  SELECT
                    dim1,
                    cnt
                  FROM foo
                  WHERE m1 > 4
                  UNION ALL
                  SELECT 'all', COUNT(*)
                  FROM numfoo
                  UNION ALL
                  SELECT 'other', COUNT(*)
                  FROM foo
                  LIMIT 2 OFFSET 1
                )
                UNION ALL
                SELECT dim2, COUNT(*)
                FROM foo
                GROUP BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 1L},
                new Object[]{"all", 6L},
                new Object[]{null, 2L},
                new Object[]{"", 1L},
                new Object[]{"a", 2L},
                new Object[]{"abc", 1L}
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
   * The outer union can't read the tables of the inner one directly, because of the expression.
   * So the Broker reads both inputs of the outer union as subqueries, and the limit must apply to them.
   */
  @Test
  public void testUnionAllExpressionOverUnionAllLimit()
  {
    skipVectorize();
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 4))
        .sql(
            """
                SELECT UPPER(dim1)
                FROM (
                  SELECT dim1
                  FROM foo
                  UNION ALL
                  SELECT dim1
                  FROM numfoo
                )
                UNION ALL
                SELECT dim2
                FROM foo
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{""},
                new Object[]{"10.1"}
            )
        )
        .run();
  }

  /**
   * The data servers join tables with lookups themselves, and they can't sort the rows by {@code k}.
   * So the sort must not be pushed into the first input.
   */
  @Test
  public void testUnionAllJoinsWithLookupsSortedByOtherColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT l1.k, l2.v
                FROM foo
                RIGHT JOIN lookup.lookyloo l1 ON foo.dim1 = l1.k
                LEFT JOIN lookup.lookyloo l2 ON l1.k = l2.k
                UNION ALL
                SELECT
                  dim1,
                  MAX(dim2)
                FROM numfoo
                GROUP BY dim1
                ORDER BY k DESC, v DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"nosuchkey", "mysteryvalue"},
                new Object[]{"def", "abc"},
                new Object[]{"abc", "xabc"}
            )
        )
        .run();
  }

  /**
   * Rows without a match in {@code foo} have no {@code m1}, and the Broker can't sort the rows of such a join.
   * So the sort must not be pushed into the first input.
   */
  @Test
  public void testUnionAllRightJoinSortedByOtherColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT foo.m1, sub.v
                FROM foo
                RIGHT JOIN (
                  SELECT *
                  FROM lookup.lookyloo
                  WHERE k <> 'a'
                ) sub ON foo.dim1 = sub.k
                UNION ALL
                SELECT
                  m1,
                  MAX(dim1)
                FROM numfoo
                GROUP BY m1
                ORDER BY v DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{6.0f, "xabc"},
                new Object[]{null, "x6"},
                new Object[]{null, "mysteryvalue"}
            )
        )
        .run();
  }

  /**
   * The same with a left join on top. Here, the rows without a match have no time, so they come first.
   * They would be missing if the data servers had to sort the rows of the joins by time.
   */
  @Test
  public void testUnionAllLeftJoinAboveRightJoinSortedByTime()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  foo.__time AS t,
                  l.k
                FROM foo
                RIGHT JOIN lookup.lookyloo l ON foo.dim2 = l.k
                LEFT JOIN (
                  SELECT dim1
                  FROM numfoo
                  GROUP BY dim1
                ) sub ON l.k = sub.dim1
                UNION ALL
                SELECT
                  MAX(__time),
                  dim2
                FROM foo
                GROUP BY dim2
                ORDER BY t
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, "6"},
                new Object[]{null, "nosuchkey"},
                new Object[]{timestamp("2000-01-01"), "a"}
            )
        )
        .run();
  }

  /**
   * The Broker sorts the rows of the join itself, because it joins a subquery. So the limit reaches both inputs.
   * The second one is a TopN query then.
   * This returns a timestamp as its first column, which the union must not take for {@code dim1}.
   */
  @Test
  public void testUnionAllJoinWithSubqueryAndGroupBySortedByOtherColumn()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 7))
        .sql(
            """
                SELECT sub.dim1, foo.m1
                FROM foo
                LEFT JOIN (
                  SELECT dim1
                  FROM numfoo
                  WHERE m1 > 5
                ) sub ON foo.dim1 = sub.dim1
                UNION ALL
                SELECT
                  dim1,
                  MAX(m1)
                FROM numfoo
                GROUP BY dim1
                ORDER BY m1 DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 6.0f},
                new Object[]{"abc", 6.0f},
                new Object[]{null, 5.0f}
            )
        )
        .run();
  }

  /**
   * The data servers can't sort the rows of both tables by {@code m1}. But because of the filters, each table has only one value there.
   */
  @Test
  public void testUnionAllTablesSortedByFilteredColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  dim1,
                  m1
                FROM foo
                WHERE m1 = 5
                UNION ALL
                SELECT
                  dim1,
                  m1
                FROM numfoo
                WHERE m1 = 6
                ORDER BY m1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 6.0f},
                new Object[]{"def", 5.0f}
            )
        )
        .run();
  }

  /**
   * The data servers can only sort {@code foo} by time.
   * So the sort may only reach it if the planner removes {@code dim2} there, because the filter leaves only one value.
   */
  @Test
  public void testUnionAllTableAndGroupBySortedByFilteredColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  dim2,
                  m1
                FROM foo
                WHERE dim2 = 'a'
                UNION ALL
                SELECT
                  dim2,
                  MAX(m1)
                FROM numfoo
                GROUP BY dim2
                ORDER BY dim2 DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 5.0f},
                new Object[]{"a", 1.0f},
                new Object[]{"a", 4.0f}
            )
        )
        .run();
  }

  /**
   * The data servers can't sort the rows of both tables by {@code source}. But each table has only one value there,
   * so they only have to apply the limit to each table, and the Broker sorts the rows that are left.
   */
  @Test
  public void testUnionAllTablesSortedByConstantsOfInputs()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 6))
        .sql(
            """
                SELECT
                  'a' AS source,
                  dim1
                FROM foo
                UNION ALL
                SELECT
                  'b' AS source,
                  dim2
                FROM numfoo
                ORDER BY source
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", ""},
                new Object[]{"a", "10.1"},
                new Object[]{"a", "2"}
            )
        )
        .run();
  }

  /**
   * The same with a third input, which isn't a table. The planner sees a union of the first two inputs,
   * and another union on top, so the limit has to go through both of them.
   */
  @Test
  public void testUnionAllTablesAndValuesSortedByConstantsOfInputs()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 8))
        .sql(
            """
                SELECT
                  'a' AS source,
                  dim1
                FROM foo
                UNION ALL
                SELECT
                  'b' AS source,
                  dim2
                FROM numfoo
                UNION ALL
                SELECT
                  'c' AS source,
                  val
                FROM (VALUES ('x'), ('y'), ('z')) AS t (val)
                ORDER BY source
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", ""},
                new Object[]{"a", "10.1"}
            )
        )
        .run();
  }

  /**
   * The filter stays above the union of the two tables, so a sort can't reach them.
   * The Broker has to sort all rows, because the data servers can't sort a union of tables by {@code source}.
   */
  @Test
  public void testUnionAllLookupAndFilteredUnionOfTablesSortedByConstantsOfInputs()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  'c' AS source,
                  k AS dim1
                FROM lookup.lookyloo
                UNION ALL
                SELECT
                  source,
                  dim1
                FROM (
                  SELECT
                    'a' AS source,
                    dim1
                  FROM foo
                  UNION ALL
                  SELECT
                    'b' AS source,
                    dim2
                  FROM numfoo
                )
                WHERE dim1 <> '10.1'
                ORDER BY source
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", ""},
                new Object[]{"a", "2"}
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
   * In the native query, TO_JSON_STRING doesn't have the type STRING, so the two inputs have different types.
   */
  @Test
  public void testOrderByOverUnionAllWithToJsonString()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  a,
                  b
                FROM (
                  SELECT
                    dim2 AS a,
                    MAX(dim1) AS b
                  FROM foo
                  WHERE dim2 <> ''
                  GROUP BY dim2
                  UNION ALL
                  SELECT
                    'b',
                    TO_JSON_STRING(JSON_OBJECT(KEY 'n' VALUE COUNT(*)))
                  FROM foo
                )
                ORDER BY a"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "1"},
                new Object[]{"abc", "def"},
                new Object[]{"b", "{\"n\":6}"}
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
   * There is only one merge buffer, which isn't enough for the nested {@code GROUP BY}.
   * The Broker reads the rows of the union as frames here, but this must not hide the reason, no matter which input fails.
   */
  @SqlTestFrameworkConfig.NumMergeBuffers(1)
  @Test
  public void testUnionAllWithTooFewMergeBuffersAndMaxSubqueryBytes()
  {
    final String groupBy =
        """
            SELECT
              dim2,
              COUNT(*) AS cnt
            FROM foo
            GROUP BY dim2""";
    final String nestedGroupBy =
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
    for (final List<String> inputs : List.of(List.of(nestedGroupBy, groupBy), List.of(groupBy, nestedGroupBy))) {
      Assertions.assertThrows(
          QueryCapacityExceededException.class,
          () -> testBuilder()
              .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_BYTES, "100000"))
              .sql(
                  StringUtils.format(
                      """
                          SELECT SUM(cnt)
                          FROM (
                          %s
                          )""",
                      String.join("\nUNION ALL\n", inputs)
                  )
              )
              .run()
      );
    }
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
