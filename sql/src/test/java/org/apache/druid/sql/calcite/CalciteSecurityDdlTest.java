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
import com.google.common.collect.ImmutableSet;
import org.apache.druid.error.DruidException;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.DirectStatement;
import org.apache.druid.sql.SqlQueryPlus;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.TestAuthorizer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that the statements that create and delete roles and users and give roles to users are authorized and call the
 * authorizer of the user as they claim to. The authorizer of the tests records the calls. Only the superuser may
 * change the security configuration.
 */
public class CalciteSecurityDdlTest extends BaseCalciteQueryTest
{
  private static final List<String> STATEMENTS = ImmutableList.of(
      "CREATE ROLE analyst",
      "DROP ROLE analyst",
      "GRANT ROLE analyst TO USER alice",
      "REVOKE ROLE analyst FROM USER alice",
      "CREATE USER alice",
      "DROP USER alice"
  );

  @BeforeEach
  public void resetRoleCalls()
  {
    TestAuthorizer.ROLE_CALLS.clear();
  }

  @Test
  public void testStatementsCallTheAuthorizerAndReturnNoRows()
  {
    for (final String sql : STATEMENTS) {
      assertEquals(ImmutableList.of(), statement(sql).execute().getResults().toList(), sql);
    }

    final String by = " by " + CalciteTests.TEST_SUPERUSER_NAME;
    assertEquals(
        ImmutableList.of(
            "createRole(analyst)" + by,
            "dropRole(analyst)" + by,
            "grantRole(analyst, alice)" + by,
            "revokeRole(analyst, alice)" + by,
            "createUser(alice)" + by,
            "dropUser(alice)" + by
        ),
        TestAuthorizer.ROLE_CALLS
    );
  }

  @Test
  public void testNamesAreTakenAsWritten()
  {
    execute("grant role 'Data-Team' to user \"Alice\"");

    assertEquals(
        ImmutableList.of("grantRole(Data-Team, Alice) by " + CalciteTests.TEST_SUPERUSER_NAME),
        TestAuthorizer.ROLE_CALLS
    );
  }

  @Test
  public void testStatementsRequirePermissionToChangeTheSecurityConfiguration()
  {
    for (final String sql : STATEMENTS) {
      final DirectStatement stmt = statement(sql);
      stmt.execute();
      assertEquals(
          ImmutableSet.of(new ResourceAction(new Resource("security", ResourceType.CONFIG), Action.WRITE)),
          ImmutableSet.copyOf(stmt.resources()),
          sql
      );

      assertThrows(
          ForbiddenException.class,
          () -> statement(sql, CalciteTests.REGULAR_USER_AUTH_RESULT).execute(),
          sql
      );
    }
    // Only the statements of the superuser reached the authorizer
    assertEquals(STATEMENTS.size(), TestAuthorizer.ROLE_CALLS.size());
  }

  @Test
  public void testNothingChangesUntilTheStatementRuns()
  {
    final DirectStatement.ResultSet resultSet = statement("CREATE ROLE analyst").plan();
    assertTrue(TestAuthorizer.ROLE_CALLS.isEmpty());

    resultSet.run();
    assertEquals(1, TestAuthorizer.ROLE_CALLS.size());
  }

  @Test
  public void testEmptyNames()
  {
    assertEquals(
        "The role must not be empty",
        assertThrows(DruidException.class, () -> execute("CREATE ROLE ''")).getMessage()
    );
    assertEquals(
        "The user must not be empty",
        assertThrows(DruidException.class, () -> execute("GRANT ROLE analyst TO USER ''")).getMessage()
    );
    assertEquals(
        "The user must not be empty",
        assertThrows(DruidException.class, () -> execute("CREATE USER ''")).getMessage()
    );
    assertTrue(TestAuthorizer.ROLE_CALLS.isEmpty());
  }

  @Test
  public void testAuthorizerThatDoesNotSupportTheStatements()
  {
    final String role = TestAuthorizer.UNSUPPORTED_ROLE;
    final List<String> statements = ImmutableList.of(
        "CREATE ROLE " + role,
        "DROP ROLE " + role,
        "GRANT ROLE " + role + " TO USER alice",
        "REVOKE ROLE " + role + " FROM USER alice",
        "CREATE USER " + role,
        "DROP USER " + role
    );
    final List<String> names =
        ImmutableList.of("CREATE ROLE", "DROP ROLE", "GRANT ROLE", "REVOKE ROLE", "CREATE USER", "DROP USER");

    for (int i = 0; i < statements.size(); i++) {
      final String sql = statements.get(i);
      final DruidException e = assertThrows(DruidException.class, () -> execute(sql), sql);
      assertEquals(DruidException.Persona.USER, e.getTargetPersona());
      assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
      assertEquals(
          "Authorizer[" + CalciteTests.SUPER_USER_AUTH_RESULT.getAuthorizerName() + "] does not support ["
          + names.get(i) + "]",
          e.getMessage()
      );
    }
  }

  private void execute(final String sql)
  {
    statement(sql).execute();
  }

  private DirectStatement statement(final String sql)
  {
    return statement(sql, CalciteTests.SUPER_USER_AUTH_RESULT);
  }

  private DirectStatement statement(final String sql, final AuthenticationResult authenticationResult)
  {
    return getSqlStatementFactory(PlannerConfig.builder().build(), new AuthConfig())
        .directStatement(SqlQueryPlus.builder(sql).auth(authenticationResult).build());
  }
}
