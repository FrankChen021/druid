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
import org.apache.calcite.avatica.SqlType;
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
import org.apache.druid.sql.http.SqlParameter;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests that the statements that list the roles and users of an authorizer and their permissions are authorized
 * and return what the authorizer of the user lists. Only the superuser may read the security configuration.
 */
public class CalciteShowSecurityTest extends BaseCalciteQueryTest
{
  private static final String SUPERUSER = CalciteTests.TEST_SUPERUSER_NAME;
  private static final String AUTHORIZER = CalciteTests.SUPER_USER_AUTH_RESULT.getAuthorizerName();

  @Test
  public void testShowRolesAndUsers()
  {
    final DirectStatement.ResultSet roles = statement("SHOW ROLES").plan();
    assertEquals(ImmutableList.of("role_name"), roles.createRowTransformer().getFieldList());
    assertRows(ImmutableList.of(new Object[]{"admin"}, new Object[]{"analyst"}), roles.run().getResults().toList());

    final DirectStatement.ResultSet users = statement("SHOW USERS").plan();
    assertEquals(ImmutableList.of("user_name"), users.createRowTransformer().getFieldList());
    assertRows(ImmutableList.of(new Object[]{SUPERUSER}, new Object[]{"alice"}), users.run().getResults().toList());
  }

  @Test
  public void testShowGrantsForRole()
  {
    final DirectStatement.ResultSet grants = statement("SHOW GRANTS FOR ROLE 'Data-Team'").plan();

    // The columns of sys.grants
    assertEquals(
        ImmutableList.of("authorizer", "grantee", "resource_type", "resource_name", "action"),
        grants.createRowTransformer().getFieldList()
    );
    // The role is the grantee, its name is taken as written, and a permission that is listed twice is one row
    assertRows(
        ImmutableList.of(new Object[]{AUTHORIZER, "Data-Team", "DATASOURCE", "Data-Team_" + SUPERUSER, "READ"}),
        grants.run().getResults().toList()
    );
  }

  @Test
  public void testShowGrantsForUser()
  {
    assertRows(
        ImmutableList.of(new Object[]{AUTHORIZER, "alice", "DATASOURCE", "alice_.*", "WRITE"}),
        statement("SHOW GRANTS FOR USER alice").execute().getResults().toList()
    );
  }

  @Test
  public void testStatementsRequirePermissionToReadTheSecurityConfiguration()
  {
    final List<String> statements = ImmutableList.of(
        "SHOW ROLES",
        "SHOW USERS",
        "SHOW GRANTS FOR ROLE analyst",
        "SHOW GRANTS FOR USER alice"
    );
    for (final String sql : statements) {
      final DirectStatement stmt = statement(sql);
      stmt.execute();
      assertEquals(
          ImmutableSet.of(new ResourceAction(new Resource("security", ResourceType.CONFIG), Action.READ)),
          ImmutableSet.copyOf(stmt.resources()),
          sql
      );

      assertThrows(
          ForbiddenException.class,
          () -> statement(sql, CalciteTests.REGULAR_USER_AUTH_RESULT).execute(),
          sql
      );
    }
  }

  @Test
  public void testEmptyNames()
  {
    assertEquals(
        "The role must not be empty",
        assertThrows(DruidException.class, () -> statement("SHOW GRANTS FOR ROLE ''").execute()).getMessage()
    );
    assertEquals(
        "The user must not be empty",
        assertThrows(DruidException.class, () -> statement("SHOW GRANTS FOR USER ''").execute()).getMessage()
    );
  }

  @Test
  public void testDynamicParametersAreNotSupported()
  {
    TestAuthorizer.ROLE_CALLS.clear();
    // The check is shared by the statements that list and the statements that change
    for (final String sql : ImmutableList.of("SHOW ROLES", "CREATE ROLE analyst")) {
      final DirectStatement stmt = getSqlStatementFactory(PlannerConfig.builder().build(), new AuthConfig())
          .directStatement(
              SqlQueryPlus.builder(sql)
                          .auth(CalciteTests.SUPER_USER_AUTH_RESULT)
                          .parameters(ImmutableList.of(new SqlParameter(SqlType.VARCHAR, "analyst")))
                          .build()
          );
      final DruidException e = assertThrows(DruidException.class, stmt::execute, sql);
      assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
      assertEquals("Dynamic parameters are not supported for [" + sql.replace(" analyst", "") + "]", e.getMessage());
    }
    assertEquals(ImmutableList.of(), TestAuthorizer.ROLE_CALLS);
  }

  @Test
  public void testAuthorizerThatCannotList()
  {
    final DruidException e = assertThrows(
        DruidException.class,
        () -> statement("SHOW GRANTS FOR ROLE " + TestAuthorizer.UNSUPPORTED_ROLE).execute()
    );
    assertEquals(DruidException.Persona.USER, e.getTargetPersona());
    assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
    assertEquals("Authorizer[" + AUTHORIZER + "] does not support [SHOW GRANTS FOR ROLE]", e.getMessage());

    assertEquals(
        "Authorizer[" + AUTHORIZER + "] does not support [SHOW GRANTS FOR USER]",
        assertThrows(
            DruidException.class,
            () -> statement("SHOW GRANTS FOR USER " + TestAuthorizer.UNSUPPORTED_ROLE).execute()
        ).getMessage()
    );
  }

  private static void assertRows(final List<Object[]> expected, final List<Object[]> actual)
  {
    assertEquals(expected.size(), actual.size());
    for (int i = 0; i < expected.size(); i++) {
      assertArrayEquals(expected.get(i), actual.get(i), "row " + i);
    }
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
