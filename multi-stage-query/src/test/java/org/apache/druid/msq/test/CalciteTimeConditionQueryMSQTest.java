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
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteTimeConditionQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Map;

/**
 * Runs {@link CalciteTimeConditionQueryTest} with the MSQ engine.
 */
@SqlTestFrameworkConfig.ComponentSupplier(StandardMSQComponentSupplier.class)
public class CalciteTimeConditionQueryMSQTest extends CalciteTimeConditionQueryTest
{
  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .addCustomRunner(
            new ExtractResultsFactory(
                () -> (MSQTestOverlordServiceClient) ((MSQTaskSqlEngine) queryFramework().engine()).overlordClient()
            )
        )
        .skipVectorize(true)
        .verifyNativeQueries(new VerifyMSQSupportedNativeQueriesPredicate());
  }

  @ParameterizedTest
  @EnumSource(PlannerStrategy.class)
  public void testSortMergeJoin(final PlannerStrategy plannerStrategy)
  {
    final Map<String, Object> context = QueryContext.builder()
                                                    .putAll(makeContext("2000/2001"))
                                                    .put(
                                                        QueryContextParameters.SQL_JOIN_ALGORITHM,
                                                        JoinAlgorithm.SORT_MERGE
                                                    )
                                                    .put(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy)
                                                    .toMap();

    // Both sides of a sort-merge join are subqueries, so the time condition applies within each subquery.
    testBuilder()
        .sql(
            """
                SELECT f1.dim1, f2.dim2
                FROM foo f1
                INNER JOIN foo f2 ON f1.dim1 = f2.dim1"""
        )
        .queryContext(context)
        .expectedResults(
            new UnorderedResultsVerifier(
                ImmutableList.of(
                    new Object[]{"", "a"},
                    new Object[]{"10.1", null},
                    new Object[]{"2", ""}
                ),
                ResultMatchMode.EQUALS,
                null
            )
        )
        .run();
  }

  @Test
  public void testWindowOverJoinWithDecoupledPlanner()
  {
    final Map<String, Object> context =
        QueryContext.builder()
                    .putAll(makeContext("2000-01-01/2000-01-02"))
                    .put(QueryContextParameters.PLANNER_STRATEGY, PlannerStrategy.DECOUPLED)
                    .toMap();

    testBuilder()
        .sql(
            """
                SELECT f.__time, f.dim2, COUNT(*) OVER () AS c
                FROM foo f
                INNER JOIN (
                  SELECT k
                  FROM lookup.lookyloo
                  GROUP BY k
                ) l ON f.dim2 = l.k"""
        )
        .queryContext(context)
        .expectedResults(
            ImmutableList.of(
                new Object[]{timestamp("2000-01-01"), "a", 1L}
            )
        )
        .run();
  }
}
