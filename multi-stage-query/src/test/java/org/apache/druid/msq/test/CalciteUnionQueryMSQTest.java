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
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.CalciteUnionQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Runs {@link CalciteUnionQueryTest} but with MSQ engine
 */
@SqlTestFrameworkConfig.ComponentSupplier(StandardMSQComponentSupplier.class)
public class CalciteUnionQueryMSQTest extends CalciteUnionQueryTest
{
  private static final Map<String, Object> DECOUPLED_CONTEXT =
      QueryContext.builder()
                  .putAll(QUERY_CONTEXT_DEFAULT)
                  .put(QueryContextParameters.PLANNER_STRATEGY, PlannerStrategy.DECOUPLED)
                  .toMap();

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new BaseCalciteQueryTest.CalciteTestConfig(true))
        .addCustomRunner(new ExtractResultsFactory(() -> (MSQTestOverlordServiceClient) ((MSQTaskSqlEngine) queryFramework().engine()).overlordClient()))
        .skipVectorize(true)
        .verifyNativeQueries(new VerifyMSQSupportedNativeQueriesPredicate());
  }

  /**
   * MSQ plans a top-level UNION ALL only as a table-level union, so the arms this query leaves as subqueries, which
   * the native engine runs one at a time, have nowhere to go. Same for the one below.
   */
  @Test
  @Override
  public void testUnionAllWithLookupArm()
  {
    assertQueryIsUnplannable(
        "SELECT k AS c FROM lookup.lookyloo WHERE k = 'abc'\n"
        + "UNION ALL\n"
        + "SELECT dim1 AS c FROM foo WHERE dim1 = 'abc'",
        "Query requires union with an input that reads from something other than a regular table, which is not supported."
    );
  }

  @Test
  @Override
  public void testUnionAllWithValuesArm()
  {
    assertQueryIsUnplannable(
        "SELECT c FROM (VALUES ('x'), ('y')) AS t(c)\n"
        + "UNION ALL\n"
        + "SELECT dim1 AS c FROM foo WHERE dim1 = 'abc'",
        "Query requires union with an input that reads from something other than a regular table, which is not supported."
    );
  }

  @Test
  public void testUnionOnSubqueries()
  {
    testDecoupled()
        .sql(
            """
                SELECT
                  SUM(cnt),
                  COUNT(*)
                FROM (
                  SELECT
                    dim2,
                    SUM(cnt) AS cnt
                  FROM foo
                  GROUP BY dim2
                  UNION ALL
                  SELECT
                    dim2,
                    COUNT(*) AS cnt
                  FROM numfoo
                  GROUP BY dim2
                )"""
        )
        .expectedQuery(
            GroupByQuery.builder()
                        .setDataSource(
                            new UnionDataSource(
                                ImmutableList.of(
                                    new QueryDataSource(
                                        GroupByQuery.builder()
                                                    .setDataSource(CalciteTests.DATASOURCE1)
                                                    .setInterval(querySegmentSpec(Filtration.eternity()))
                                                    .setGranularity(Granularities.ALL)
                                                    .setDimensions(new DefaultDimensionSpec("dim2", "d0"))
                                                    .setAggregatorSpecs(new LongSumAggregatorFactory("a0", "cnt"))
                                                    .setContext(QUERY_CONTEXT_DEFAULT)
                                                    .build()
                                    ),
                                    new QueryDataSource(
                                        GroupByQuery.builder()
                                                    .setDataSource(CalciteTests.DATASOURCE3)
                                                    .setInterval(querySegmentSpec(Filtration.eternity()))
                                                    .setGranularity(Granularities.ALL)
                                                    .setDimensions(new DefaultDimensionSpec("dim2", "d0"))
                                                    .setAggregatorSpecs(new CountAggregatorFactory("a0"))
                                                    .setContext(QUERY_CONTEXT_DEFAULT)
                                                    .build()
                                    )
                                )
                            )
                        )
                        .setInterval(querySegmentSpec(Filtration.eternity()))
                        .setGranularity(Granularities.ALL)
                        .setAggregatorSpecs(new LongSumAggregatorFactory("_a0", "a0"), new CountAggregatorFactory("_a1"))
                        .setContext(QUERY_CONTEXT_DEFAULT)
                        .build()
        )
        .expectedResults(ImmutableList.of(new Object[]{12L, 8L}))
        .run();
  }

  @Test
  public void testTopLevelUnionAllOfDifferentInputs()
  {
    testDecoupled()
        .sql(
            """
                SELECT
                  dim1 AS c,
                  m1
                FROM foo
                WHERE dim1 = 'abc'
                UNION ALL
                SELECT
                  k,
                  10
                FROM lookup.lookyloo
                WHERE k = 'a'
                UNION ALL
                SELECT
                  c,
                  20
                FROM (VALUES ('x'), ('y')) AS t(c)
                UNION ALL
                SELECT
                  dim2,
                  SUM(m1)
                FROM foo
                GROUP BY dim2
                ORDER BY m1, c"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", 3.0D},
                new Object[]{"a", 5.0D},
                new Object[]{"abc", 5.0D},
                new Object[]{"abc", 6.0D},
                new Object[]{null, 8.0D},
                new Object[]{"a", 10.0D},
                new Object[]{"x", 20.0D},
                new Object[]{"y", 20.0D}
            )
        )
        .run();
  }

  /**
   * The inputs are read by several workers. One of them is another union, and one of them is a join.
   */
  @Test
  public void testUnionAllOfDifferentInputsWithSeveralWorkers()
  {
    testDecoupled()
        .queryContext(
            QueryContext.builder()
                        .putAll(DECOUPLED_CONTEXT)
                        .put(QueryContextParameters.MAX_NUM_TASKS, 4)
                        .toMap()
        )
        .sql(
            """
                SELECT
                  dim2,
                  COUNT(*),
                  SUM(m1)
                FROM (
                  SELECT
                    dim2,
                    m1
                  FROM foo
                  UNION ALL
                  SELECT
                    dim1,
                    SUM(m1)
                  FROM numfoo
                  GROUP BY dim1
                  UNION ALL
                  SELECT
                    l.v,
                    foo.m1
                  FROM foo
                  INNER JOIN lookup.lookyloo l ON foo.dim2 = l.k
                  UNION ALL
                  SELECT *
                  FROM (
                    SELECT
                      dim2,
                      m1
                    FROM numfoo
                    UNION ALL
                    SELECT
                      'min',
                      MIN(m1)
                    FROM foo
                    ORDER BY m1
                    LIMIT 2
                  )
                )
                GROUP BY dim2
                ORDER BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 2L, 8.0D},
                new Object[]{"", 2L, 4.0D},
                new Object[]{"1", 1L, 4.0D},
                new Object[]{"10.1", 1L, 2.0D},
                new Object[]{"2", 1L, 3.0D},
                new Object[]{"a", 3L, 6.0D},
                new Object[]{"abc", 2L, 11.0D},
                new Object[]{"def", 1L, 5.0D},
                new Object[]{"min", 1L, 1.0D},
                new Object[]{"xa", 2L, 5.0D},
                new Object[]{"xabc", 1L, 5.0D}
            )
        )
        .run();
  }

  /**
   * A union with subqueries has no intervals of its own.
   * So the table with a filter on the time needs a query, otherwise all of its segments would be read.
   */
  @Test
  public void testUnionAllOfTableWithTimeFilterAndSubquery()
  {
    testDecoupled()
        .sql(
            """
                SELECT
                  SUM(m1),
                  COUNT(*)
                FROM (
                  SELECT m1
                  FROM foo
                  WHERE
                    __time >= TIMESTAMP '2001-01-02'
                    AND __time < TIMESTAMP '2002-01-01'
                  UNION ALL
                  SELECT m1
                  FROM foo
                  UNION ALL
                  SELECT *
                  FROM (
                    SELECT m1
                    FROM numfoo
                    LIMIT 10
                  )
                )"""
        )
        .expectedQuery(
            GroupByQuery.builder()
                        .setDataSource(
                            new UnionDataSource(
                                ImmutableList.of(
                                    new QueryDataSource(
                                        newScanQueryBuilder()
                                            .dataSource(CalciteTests.DATASOURCE1)
                                            .intervals(querySegmentSpec(Intervals.of("2001-01-02/2002-01-01")))
                                            .columns("m1")
                                            .columnTypes(ColumnType.FLOAT)
                                            .context(QUERY_CONTEXT_DEFAULT)
                                            .build()
                                    ),
                                    new TableDataSource(CalciteTests.DATASOURCE1),
                                    new QueryDataSource(
                                        newScanQueryBuilder()
                                            .dataSource(CalciteTests.DATASOURCE3)
                                            .intervals(querySegmentSpec(Filtration.eternity()))
                                            .columns("m1")
                                            .columnTypes(ColumnType.FLOAT)
                                            .limit(10)
                                            .context(QUERY_CONTEXT_DEFAULT)
                                            .build()
                                    )
                                )
                            )
                        )
                        .setInterval(querySegmentSpec(Filtration.eternity()))
                        .setGranularity(Granularities.ALL)
                        .setAggregatorSpecs(new DoubleSumAggregatorFactory("a0", "m1"), new CountAggregatorFactory("a1"))
                        .setContext(QUERY_CONTEXT_DEFAULT)
                        .build()
        )
        .expectedResults(ImmutableList.of(new Object[]{53.0D, 14L}))
        .run();
  }

  /**
   * The time condition applies to all tables of the union, also to those that are not in a subquery.
   */
  @Test
  public void testUnionAllOfTableAndSubqueryWithTimeCondition()
  {
    testDecoupled()
        .queryContext(
            QueryContext.builder()
                        .putAll(DECOUPLED_CONTEXT)
                        .put(QueryContextParameters.SQL_TIME_CONDITION, "2000/2001")
                        .toMap()
        )
        .sql(
            """
                SELECT
                  dim1,
                  m1
                FROM foo
                UNION ALL
                SELECT
                  'total',
                  SUM(m1)
                FROM foo
                ORDER BY m1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", 1.0D},
                new Object[]{"10.1", 2.0D},
                new Object[]{"2", 3.0D},
                new Object[]{"total", 6.0D}
            )
        )
        .run();
  }

  /**
   * The decoupled planner supports any query as an input of a union, unlike the default one.
   */
  private QueryTestBuilder testDecoupled()
  {
    return testBuilder().queryContext(DECOUPLED_CONTEXT);
  }
}
