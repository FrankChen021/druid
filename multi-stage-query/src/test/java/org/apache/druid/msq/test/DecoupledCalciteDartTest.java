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

import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.policy.Policy;
import org.apache.druid.query.policy.RowFilterPolicy;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.parser.DruidSqlParser;
import org.apache.druid.sql.calcite.planner.DruidPlanner;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.planner.PlannerFactory;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

public class DecoupledCalciteDartTest extends CalciteDartTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED_DART);

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder()
        .queryContext(
            QueryContext.ofMap(
                QueryContextParameters.PREPLANNED,
                true,
                QueryContextParameters.PLANNER_STRATEGY,
                QueryContexts.PlannerStrategy.DECOUPLED,
                QueryContextParameters.DEBUG,
                true
            )
        );
  }

  /**
   * The policy reads the column {@code v0}, which the table doesn't have.
   * The planner must not give this name to the virtual column of the query.
   */
  @Test
  public void testRestrictedByColumnNamedLikeVirtualColumn()
  {
    final String sql =
        """
            SELECT CONCAT(dim1, '-', cnt)
            FROM foo
            WHERE m1 >= 5""";
    final Policy policy = RowFilterPolicy.from(NullFilter.forColumn("v0"));
    final PlannerFactory plannerFactory =
        queryFramework().plannerFixture(new PlannerConfig(), new AuthConfig()).plannerFactory();
    try (final DruidPlanner planner = plannerFactory.createPlanner(
        queryFramework().engine(),
        sql,
        DruidSqlParser.parse(sql, false).getMainStatement(),
        CalciteTests.REGULAR_USER_AUTH_RESULT,
        Set.of(),
        QueryContext.builder()
            .put(QueryContextParameters.PREPLANNED, true)
            .put(QueryContextParameters.PLANNER_STRATEGY, QueryContexts.PlannerStrategy.DECOUPLED)
            .put(QueryContextParameters.SQL_QUERY_ID, UUID.randomUUID().toString())
            .put(QueryContextParameters.DART_QUERY_ID, UUID.randomUUID().toString())
            .toContext(),
        null
    )) {
      planner.validate();
      planner.authorize(
          resourceActions -> AuthorizationResult.allowWithRestriction(Map.of("foo", Optional.of(policy))),
          Set.of()
      );
      assertResultsEquals(
          sql,
          List.of(new Object[]{"def-1"}, new Object[]{"abc-1"}),
          planner.plan().run().getResults().toList()
      );
    }
  }
}
