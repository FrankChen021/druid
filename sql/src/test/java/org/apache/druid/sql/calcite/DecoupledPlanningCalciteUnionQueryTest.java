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
