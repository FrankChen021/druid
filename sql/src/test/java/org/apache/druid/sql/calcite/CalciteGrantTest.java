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
import org.apache.druid.server.security.Grant;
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
 * Tests that GRANT and REVOKE statements are authorized and call the authorizer of the user as they claim to. The
 * authorizer of the tests records the calls. Only the superuser may change the security configuration.
 */
public class CalciteGrantTest extends BaseCalciteQueryTest
{
  @BeforeEach
  public void resetGrantCalls()
  {
    TestAuthorizer.GRANT_CALLS.clear();
  }

  @Test
  public void testGrant()
  {
    final List<Object[]> results =
        statement("GRANT READ ON DATASOURCE 'kttm.*' TO ROLE analyst").execute().getResults().toList();

    // The statement returns no rows
    assertEquals(ImmutableList.of(), results);
    assertEquals(
        ImmutableList.of(
            new TestAuthorizer.GrantCall(
                false,
                CalciteTests.TEST_SUPERUSER_NAME,
                "analyst",
                ImmutableList.of(new Grant(ResourceType.DATASOURCE, "kttm.*", Action.READ))
            )
        ),
        TestAuthorizer.GRANT_CALLS
    );
  }

  @Test
  public void testRevoke()
  {
    execute("REVOKE WRITE ON EXTERNAL 'http' FROM ROLE 'data-team'");

    assertEquals(
        ImmutableList.of(
            new TestAuthorizer.GrantCall(
                true,
                CalciteTests.TEST_SUPERUSER_NAME,
                "data-team",
                ImmutableList.of(new Grant(ResourceType.EXTERNAL, "http", Action.WRITE))
            )
        ),
        TestAuthorizer.GRANT_CALLS
    );
  }

  @Test
  public void testSeveralActionsAreOneCallAndRepeatedActionsAreGrantedOnce()
  {
    execute("GRANT READ, WRITE, READ ON DATASOURCE 'kttm' TO ROLE analyst");

    assertEquals(1, TestAuthorizer.GRANT_CALLS.size());
    assertEquals(
        ImmutableList.of(
            new Grant(ResourceType.DATASOURCE, "kttm", Action.READ),
            new Grant(ResourceType.DATASOURCE, "kttm", Action.WRITE)
        ),
        TestAuthorizer.GRANT_CALLS.get(0).grants()
    );
  }

  @Test
  public void testActionsAndResourceTypesAreNotCaseSensitive()
  {
    execute("grant write on query_context 'timeout' to role Analyst");

    assertEquals(
        ImmutableList.of(new Grant(ResourceType.QUERY_CONTEXT, "timeout", Action.WRITE)),
        TestAuthorizer.GRANT_CALLS.get(0).grants()
    );
    // Names of roles and resources are taken as written
    assertEquals("Analyst", TestAuthorizer.GRANT_CALLS.get(0).roleName());
  }

  @Test
  public void testRequiresPermissionToChangeTheSecurityConfiguration()
  {
    final DirectStatement stmt = statement("GRANT READ ON DATASOURCE 'kttm' TO ROLE analyst");
    stmt.execute();

    assertEquals(
        ImmutableSet.of(new ResourceAction(new Resource("security", ResourceType.CONFIG), Action.WRITE)),
        ImmutableSet.copyOf(stmt.resources())
    );
  }

  @Test
  public void testUnauthorizedStatementNeverReachesTheAuthorizer()
  {
    // A regular user may not write the security configuration, whatever resource the statement is about
    assertThrows(
        ForbiddenException.class,
        () -> statement("GRANT READ ON DATASOURCE 'foo' TO ROLE analyst", CalciteTests.REGULAR_USER_AUTH_RESULT)
            .execute()
    );
    assertThrows(
        ForbiddenException.class,
        () -> statement("REVOKE READ ON DATASOURCE 'foo' FROM ROLE analyst", CalciteTests.REGULAR_USER_AUTH_RESULT)
            .execute()
    );
    assertTrue(TestAuthorizer.GRANT_CALLS.isEmpty());
  }

  @Test
  public void testNothingIsGrantedUntilTheStatementRuns()
  {
    final DirectStatement.ResultSet resultSet =
        statement("GRANT READ ON DATASOURCE 'kttm' TO ROLE analyst").plan();
    assertTrue(TestAuthorizer.GRANT_CALLS.isEmpty());

    resultSet.run();
    assertEquals(1, TestAuthorizer.GRANT_CALLS.size());
  }

  @Test
  public void testUnknownResourceType()
  {
    final DruidException e = assertThrows(
        DruidException.class,
        () -> execute("GRANT READ ON DATASOURCES 'kttm' TO ROLE analyst")
    );
    assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
    assertTrue(e.getMessage().startsWith("Unknown resource type[DATASOURCES], expected one of ["), e.getMessage());
    assertTrue(TestAuthorizer.GRANT_CALLS.isEmpty());
  }

  @Test
  public void testUnknownAction()
  {
    final DruidException e = assertThrows(
        DruidException.class,
        () -> execute("GRANT MODIFY ON DATASOURCE 'kttm' TO ROLE analyst")
    );
    assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
    assertEquals("Unknown action[MODIFY], expected READ or WRITE", e.getMessage());
    assertTrue(TestAuthorizer.GRANT_CALLS.isEmpty());
  }

  @Test
  public void testEmptyNames()
  {
    assertEquals(
        "The resource name must not be empty",
        assertThrows(DruidException.class, () -> execute("GRANT READ ON DATASOURCE '' TO ROLE analyst")).getMessage()
    );
    assertEquals(
        "The role must not be empty",
        assertThrows(DruidException.class, () -> execute("GRANT READ ON DATASOURCE 'kttm' TO ROLE ''")).getMessage()
    );
  }

  @Test
  public void testNamesThatAreNotASingleCharacterString()
  {
    final DruidException chained = assertThrows(
        DruidException.class,
        () -> execute("GRANT READ ON DATASOURCE 'kttm' '.*' TO ROLE analyst")
    );
    assertEquals(DruidException.Category.INVALID_INPUT, chained.getCategory());
    assertTrue(
        chained.getMessage().startsWith("The resource name must be a single character string"),
        chained.getMessage()
    );

    final DruidException binary = assertThrows(
        DruidException.class,
        () -> execute("GRANT READ ON DATASOURCE 'kttm' TO ROLE X'41'")
    );
    assertEquals(DruidException.Category.INVALID_INPUT, binary.getCategory());
    assertTrue(binary.getMessage().startsWith("The role must be a single character string"), binary.getMessage());
    assertTrue(TestAuthorizer.GRANT_CALLS.isEmpty());
  }

  @Test
  public void testAuthorizerThatDoesNotSupportTheStatement()
  {
    final DruidException e = assertThrows(
        DruidException.class,
        () -> execute("GRANT READ ON DATASOURCE 'kttm' TO ROLE " + TestAuthorizer.UNSUPPORTED_ROLE)
    );
    assertEquals(DruidException.Persona.USER, e.getTargetPersona());
    assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
    assertEquals(
        "Authorizer[" + CalciteTests.SUPER_USER_AUTH_RESULT.getAuthorizerName() + "] does not support [GRANT]",
        e.getMessage()
    );

    assertEquals(
        "Authorizer[" + CalciteTests.SUPER_USER_AUTH_RESULT.getAuthorizerName() + "] does not support [REVOKE]",
        assertThrows(
            DruidException.class,
            () -> execute("REVOKE READ ON DATASOURCE 'kttm' FROM ROLE " + TestAuthorizer.UNSUPPORTED_ROLE)
        ).getMessage()
    );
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
