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
import org.apache.druid.error.DruidException;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.policy.RestrictAllTablesPolicyEnforcer;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Properties;

/**
 * Runs Dart queries with a {@link RestrictAllTablesPolicyEnforcer},
 * which rejects a table without a policy, both when a query is planned and when a worker reads the table.
 * Both planners must behave the same.
 */
@SqlTestFrameworkConfig.ComponentSupplier(CalciteDartPolicyEnforcerTest.RestrictAllTablesComponentSupplier.class)
public class CalciteDartPolicyEnforcerTest extends BaseCalciteQueryTest
{
  public static class RestrictAllTablesComponentSupplier extends DartComponentSupplier
  {
    public RestrictAllTablesComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public void gatherProperties(Properties properties)
    {
      super.gatherProperties(properties);
      properties.setProperty("druid.policy.enforcer.type", "restrictAllTables");
    }
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testTableWithPolicy(PlannerStrategy plannerStrategy)
  {
    final String sql =
        """
            SELECT dim1
            FROM restrictedDatasource_m1_is_6
            WHERE m1 >= 5""";
    testQuery(plannerStrategy, CalciteTests.REGULAR_USER_AUTH_RESULT, sql, ImmutableList.of(new Object[]{"abc"}));
    testQuery(
        plannerStrategy,
        CalciteTests.SUPER_USER_AUTH_RESULT,
        sql,
        ImmutableList.of(new Object[]{"def"}, new Object[]{"abc"})
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testTableWithoutPolicy(PlannerStrategy plannerStrategy)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            plannerStrategy,
            CalciteTests.REGULAR_USER_AUTH_RESULT,
            """
                SELECT dim1
                FROM foo""",
            ImmutableList.of()
        )
    );
    Assertions.assertEquals(DruidException.Category.FORBIDDEN, e.getCategory());
    Assertions.assertEquals("Failed security validation with dataSource [foo]", e.getMessage());
  }

  private void testQuery(
      PlannerStrategy plannerStrategy,
      AuthenticationResult authenticationResult,
      String sql,
      List<Object[]> expectedResults
  )
  {
    new QueryTestBuilder(new CalciteTestConfig(true))
        .queryContext(
            QueryContext.ofMap(
                QueryContextParameters.PLANNER_STRATEGY,
                plannerStrategy,
                QueryContextParameters.DEBUG,
                true
            )
        )
        .skipVectorize(true)
        .authResult(authenticationResult)
        .sql(sql)
        .expectedResults(expectedResults)
        .run();
  }
}
