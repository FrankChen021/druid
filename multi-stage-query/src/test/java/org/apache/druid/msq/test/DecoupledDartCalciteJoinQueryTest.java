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
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteJoinQueryTest;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.Modes;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;

@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public abstract class DecoupledDartCalciteJoinQueryTest extends CalciteJoinQueryTest
{

  @Nested
  public static class BroadcastTest extends DecoupledDartCalciteJoinQueryTest
  {
    @Override
    protected JoinAlgorithm joinAlgorithm()
    {
      return JoinAlgorithm.BROADCAST;
    }
  }

  @Nested
  public static class SortMergeTest extends DecoupledDartCalciteJoinQueryTest
  {
    @Override
    protected JoinAlgorithm joinAlgorithm()
    {
      return JoinAlgorithm.SORT_MERGE;
    }

    @NotYetSupported(Modes.DD_JOIN_CONDITION_NORMALIZATION)
    @Test
    @Override
    public void testJoinWithInputRefCondition()
    {
      super.testJoinWithInputRefCondition();
    }
  }

  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(
      NotYetSupported.Scope.DECOUPLED_DART
  );

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder()
        .queryContext(
            QueryContext.builder()
                .put(QueryContextParameters.PREPLANNED, true)
                .put(
                    QueryContextParameters.PLANNER_STRATEGY,
                    QueryContexts.PlannerStrategy.DECOUPLED
                )
                .put(QueryContextParameters.ENABLE_REWRITE_JOIN_TO_FILTER, true)
                .put(QueryContextParameters.SQL_JOIN_ALGORITHM, joinAlgorithm())
                .put(QueryContextParameters.DEBUG, true)
                .toMap()
        );
  }

  protected abstract JoinAlgorithm joinAlgorithm();

  /**
   * Unlike in the base test, the regular user gets a result.
   * Here, the global table is read by its own stage, which applies the policy before the join.
   */
  @Override
  @MethodSource("provideQueryContexts")
  @ParameterizedTest(name = "{0}")
  public void testJoinOnRestrictedBroadcast(Map<String, Object> queryContext)
  {
    final String sql =
        """
            SELECT druid.restrictedBroadcastDatasource_m1_is_6.dim4, COUNT(*)
            FROM druid.numfoo
            INNER JOIN druid.restrictedBroadcastDatasource_m1_is_6 ON numfoo.dim4 = restrictedBroadcastDatasource_m1_is_6.dim4
            GROUP BY 1
            ORDER BY 2
            LIMIT 4""";
    testBuilder()
        .queryContext(queryContext)
        .authResult(CalciteTests.SUPER_USER_AUTH_RESULT)
        .sql(sql)
        .expectedResults(ImmutableList.of(new Object[]{"a", 9L}, new Object[]{"b", 9L}))
        .run();
    testBuilder()
        .queryContext(queryContext)
        .authResult(CalciteTests.REGULAR_USER_AUTH_RESULT)
        .sql(sql)
        .expectedResults(ImmutableList.of(new Object[]{"b", 3L}))
        .run();
  }

  @Override
  protected void cannotVectorize()
  {
  }

  @Override
  protected void cannotVectorizeUnlessFallback()
  {
  }

  @Override
  protected void msqIncompatible()
  {
    Assumptions.assumeFalse(true, "Case marked as msqIncompatible; not trying dart right now");
  }

  @Override
  public boolean isSortBasedJoin()
  {
    return joinAlgorithm() == JoinAlgorithm.SORT_MERGE;
  }

  @Override
  protected boolean isRunningMSQ()
  {
    return true;
  }
}
