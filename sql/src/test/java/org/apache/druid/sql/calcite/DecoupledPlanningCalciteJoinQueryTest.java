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
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.filtration.Filtration;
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

  @MethodSource("provideQueryContexts")
  @ParameterizedTest(name = "{0}")
  @DecoupledTestConfig
  public void ensureDecoupledTestConfigAnnotationWorks(Map<String, Object> queryContext)
  {
    assertNotNull(queryFrameworkRule.getAnnotation(DecoupledTestConfig.class));
    assertNotNull(queryContext);
  }

  /**
   * The default planner can't plan this query.
   */
  @Test
  public void testInnerJoinOnKeyAndValueOfLookup()
  {
    testBuilder()
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim1 = l.k AND l.v = 'x' || t.dim1"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", "xabc"}))
        .run();
  }

  @Test
  public void testFilterOnLookupValueWithSortMergeHint()
  {
    // Native queries only have broadcast joins, so they ignore the hint.
    testBuilder()
        .sql(
            """
                SELECT /*+ sort_merge */ t.dim1, l.v
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim1 = l.k
                WHERE l.v = 'x' || t.dim1"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", "xabc"}))
        .run();
  }

  @Test
  public void testFilterOnValueOfLookupWithComputedColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT t.dim1, n.u
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim1 = l.k
                JOIN (SELECT k, v, UPPER(v) AS u FROM lookup.lookyloo121) n ON t.dim1 = n.k
                WHERE n.v = l.v"""
        )
        .expectedQuery(
            newScanQueryBuilder()
                .dataSource(
                    join(
                        join(
                            new TableDataSource(CalciteTests.DATASOURCE1),
                            new LookupDataSource("lookyloo"),
                            "j0.",
                            "(\"dim1\" == \"j0.k\")",
                            JoinType.INNER
                        ),
                        new QueryDataSource(
                            newScanQueryBuilder()
                                .dataSource(new LookupDataSource("lookyloo121"))
                                .intervals(querySegmentSpec(Filtration.eternity()))
                                .virtualColumns(expressionVirtualColumn("v0", "upper(\"v\")", ColumnType.STRING))
                                .columns("k", "v", "v0")
                                .columnTypes(ColumnType.STRING, ColumnType.STRING, ColumnType.STRING)
                                .context(QUERY_CONTEXT_DEFAULT)
                                .build()
                        ),
                        "_j0.",
                        // The join can use both columns, because it gets the rows of the lookup from a subquery.
                        "((\"dim1\" == \"_j0.k\") && (\"j0.v\" == \"_j0.v\"))",
                        JoinType.INNER
                    )
                )
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "_j0.v0")
                .columnTypes(ColumnType.STRING, ColumnType.STRING)
                .context(QUERY_CONTEXT_DEFAULT)
                .build()
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", "XABC"}))
        .run();
  }

  @Test
  public void testFilterThatKeepsFewEntriesOfLookupWithMoreEntriesThanSubqueryLimit()
  {
    // Only one entry passes the filter, so it stays in the subquery. Then the join can skip all rows of foo with other keys.
    final Map<String, Object> context =
        QueryContexts.override(QUERY_CONTEXT_DEFAULT, QueryContextParameters.MAX_SUBQUERY_ROWS, 1);

    testBuilder()
        .queryContext(context)
        .sql(
            """
                SELECT t.dim1, l.k, n.v
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim2 = l.k
                JOIN lookup.lookyloo121 n ON t.dim1 = n.k
                WHERE l.v LIKE '%a'"""
        )
        .expectedQuery(
            newScanQueryBuilder()
                .dataSource(
                    join(
                        join(
                            new TableDataSource(CalciteTests.DATASOURCE1),
                            new QueryDataSource(
                                newScanQueryBuilder()
                                    .dataSource(new LookupDataSource("lookyloo"))
                                    .intervals(querySegmentSpec(Filtration.eternity()))
                                    .filters(new LikeDimFilter("v", "%a", null, null))
                                    .columns("k", "v")
                                    .columnTypes(ColumnType.STRING, ColumnType.STRING)
                                    .context(context)
                                    .build()
                            ),
                            "j0.",
                            "(\"dim2\" == \"j0.k\")",
                            JoinType.INNER
                        ),
                        new LookupDataSource("lookyloo121"),
                        "_j0.",
                        "(\"dim1\" == \"_j0.k\")",
                        JoinType.INNER
                    )
                )
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "j0.k", "_j0.v")
                .columnTypes(ColumnType.STRING, ColumnType.STRING, ColumnType.STRING)
                .context(context)
                .build()
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "a", "x"},
                new Object[]{"1", "a", "x1"}
            )
        )
        .run();
  }

  @Test
  public void testUnnestAboveFilterOnLookupValue()
  {
    // Only the filter needs the lookup, so the join must not become a filter on the left table.
    testBuilder()
        .sql(
            """
                SELECT t.dim1, u.x
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim1 = l.k
                CROSS JOIN UNNEST(ARRAY[t.dim1, t.dim2]) AS u(x)
                WHERE l.v = 'x' || t.dim1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", "abc"},
                new Object[]{"abc", null}
            )
        )
        .run();
  }
}
