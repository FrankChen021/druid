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
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.expression.DruidExpression;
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
   * The Broker reads the left input as a subquery, so the limit of the join must limit it as well.
   */
  @Test
  public void testLimitOfLeftSubquery()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT sub.dim1, sub.cnt, lookyloo.v
                FROM (SELECT dim1, COUNT(*) AS cnt FROM foo GROUP BY dim1) sub
                LEFT JOIN lookup.lookyloo ON sub.dim1 = lookyloo.k
                ORDER BY sub.dim1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def", 1L, null},
                new Object[]{"abc", 1L, "xabc"}
            )
        )
        .run();
  }

  /**
   * The right table of a join is always a subquery, and the data servers can sort it by time.
   */
  @Test
  public void testLimitOfRightTable()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT foo.dim1, lookyloo.v
                FROM lookup.lookyloo
                RIGHT JOIN foo ON lookyloo.k = foo.dim2
                ORDER BY foo.__time
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa"},
                new Object[]{"10.1", null}
            )
        )
        .run();
  }

  @Test
  public void testUnusedLeftJoin()
  {
    // The query doesn't use the values of "b", and each of them exists only once. So the join isn't needed.
    // It couldn't run either, because joins don't support the condition on "a" only.
    testBuilder()
        .sql(
            """
                SELECT a.m1, COUNT(*)
                FROM foo a
                LEFT JOIN (SELECT DISTINCT dim2 FROM foo) b ON a.dim1 = b.dim2 AND a.m1 > 2
                WHERE a.m2 < 4
                GROUP BY a.m1
                ORDER BY a.m1 DESC"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{3.0f, 1L},
                new Object[]{2.0f, 1L},
                new Object[]{1.0f, 1L}
            )
        )
        .run();
  }

  @Test
  public void testUnusedLeftJoinBelowSort()
  {
    // Without the join, this would be a sorted table, which native queries only support for __time.
    testBuilder()
        .sql(
            """
                SELECT a.dim1
                FROM foo a
                LEFT JOIN (SELECT DISTINCT dim1 FROM numfoo) b ON a.dim1 = b.dim1
                ORDER BY a.dim1 DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def"},
                new Object[]{"abc"},
                new Object[]{"2"}
            )
        )
        .run();
  }

  @Test
  public void testUnusedRightJoinBelowOtherJoin()
  {
    // The query needs the join with the lookup, but not the one with "a".
    testBuilder()
        .sql(
            """
                SELECT b.m1, c.v
                FROM (SELECT DISTINCT m1 FROM foo) a
                RIGHT JOIN foo b ON a.m1 = b.m1 AND b.m2 > 2
                LEFT JOIN lookup.lookyloo c ON b.dim2 = c.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{1.0f, "xa"},
                new Object[]{2.0f, null},
                new Object[]{3.0f, null},
                new Object[]{4.0f, "xa"},
                new Object[]{5.0f, "xabc"},
                new Object[]{6.0f, null}
            )
        )
        .run();
  }

  @Test
  public void testUnusedRightJoinWithString()
  {
    // Each value of "a" exists only once, but a row of "b" can have several values in "dim3".
    // Such a row can match several rows of "a", so the join stays.
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT COUNT(*)
                FROM (SELECT DISTINCT dim2 FROM foo) a
                RIGHT JOIN foo b ON a.dim2 = b.dim3"""
        )
        .expectedQuery(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(
                      join(
                          new QueryDataSource(
                              GroupByQuery.builder()
                                          .setDataSource(CalciteTests.DATASOURCE1)
                                          .setInterval(querySegmentSpec(Filtration.eternity()))
                                          .setGranularity(Granularities.ALL)
                                          .setDimensions(dimensions(new DefaultDimensionSpec("dim2", "d0")))
                                          .setContext(QUERY_CONTEXT_DEFAULT)
                                          .build()
                          ),
                          new QueryDataSource(
                              newScanQueryBuilder()
                                  .dataSource(CalciteTests.DATASOURCE1)
                                  .intervals(querySegmentSpec(Filtration.eternity()))
                                  .columns("dim3")
                                  .columnTypes(ColumnType.STRING)
                                  .context(QUERY_CONTEXT_DEFAULT)
                                  .build()
                          ),
                          "j0.",
                          equalsCondition(
                              DruidExpression.ofColumn(ColumnType.STRING, "d0"),
                              DruidExpression.ofColumn(ColumnType.STRING, "j0.dim3")
                          ),
                          JoinType.RIGHT
                      )
                  )
                  .intervals(querySegmentSpec(Filtration.eternity()))
                  .granularity(Granularities.ALL)
                  .aggregators(new CountAggregatorFactory("a0"))
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{6L}
            )
        )
        .run();
  }
}
