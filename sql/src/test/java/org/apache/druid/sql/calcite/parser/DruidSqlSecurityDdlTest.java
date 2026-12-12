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

package org.apache.druid.sql.calcite.parser;

import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.apache.druid.error.DruidException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DruidSqlSecurityDdlTest
{
  @Test
  public void testParseCreateAndDropRole()
  {
    final DruidSqlSecurityDdl create = parse("CREATE ROLE analyst");
    Assertions.assertEquals(DruidSqlSecurityDdl.Operation.CREATE_ROLE, create.getOperation());
    Assertions.assertEquals("CREATE ROLE", create.operationName());
    Assertions.assertEquals("analyst", create.getRole().toString());
    Assertions.assertNull(create.getUser());

    final DruidSqlSecurityDdl drop = parse("DROP ROLE 'data-team'");
    Assertions.assertEquals(DruidSqlSecurityDdl.Operation.DROP_ROLE, drop.getOperation());
    Assertions.assertEquals("'data-team'", drop.getRole().toString());
  }

  @Test
  public void testParseGrantAndRevokeRole()
  {
    final DruidSqlSecurityDdl grant = parse("GRANT ROLE analyst TO USER alice");
    Assertions.assertEquals(DruidSqlSecurityDdl.Operation.GRANT_ROLE, grant.getOperation());
    Assertions.assertEquals("analyst", grant.getRole().toString());
    Assertions.assertEquals("alice", grant.getUser().toString());

    final DruidSqlSecurityDdl revoke = parse("REVOKE ROLE analyst FROM USER 'alice@example.com'");
    Assertions.assertEquals(DruidSqlSecurityDdl.Operation.REVOKE_ROLE, revoke.getOperation());
    Assertions.assertEquals("'alice@example.com'", revoke.getUser().toString());
  }

  @Test
  public void testParseCreateAndDropUser()
  {
    final DruidSqlSecurityDdl create = parse("CREATE USER alice");
    Assertions.assertEquals(DruidSqlSecurityDdl.Operation.CREATE_USER, create.getOperation());
    Assertions.assertEquals("CREATE USER", create.operationName());
    Assertions.assertEquals("alice", create.getUser().toString());
    Assertions.assertNull(create.getRole());

    final DruidSqlSecurityDdl drop = parse("DROP USER 'alice@example.com'");
    Assertions.assertEquals(DruidSqlSecurityDdl.Operation.DROP_USER, drop.getOperation());
    Assertions.assertEquals("'alice@example.com'", drop.getUser().toString());
  }

  @Test
  public void testGrantOfPermissionsIsStillAGrantOfPermissions()
  {
    // GRANT ROLE is tried first, and must leave the statements about permissions alone
    Assertions.assertInstanceOf(
        DruidSqlGrant.class,
        DruidSqlParser.parse("GRANT READ ON DATASOURCE 'kttm' TO ROLE analyst", false).getMainStatement()
    );
    Assertions.assertInstanceOf(
        DruidSqlGrant.class,
        DruidSqlParser.parse("REVOKE READ ON DATASOURCE 'kttm' FROM ROLE analyst", false).getMainStatement()
    );
  }

  @Test
  public void testUnparseRoundTrips()
  {
    assertUnparseRoundTrips("CREATE ROLE \"analyst\"");
    assertUnparseRoundTrips("DROP ROLE 'data-team'");
    assertUnparseRoundTrips("GRANT ROLE \"analyst\" TO USER \"alice\"");
    assertUnparseRoundTrips("REVOKE ROLE \"analyst\" FROM USER 'alice@example.com'");
    assertUnparseRoundTrips("CREATE USER \"alice\"");
    assertUnparseRoundTrips("DROP USER 'alice@example.com'");
  }

  @Test
  public void testInvalidStatements()
  {
    assertInvalid("CREATE ROLE");
    assertInvalid("CREATE ROLE a, b");
    assertInvalid("CREATE OR REPLACE ROLE analyst");
    assertInvalid("DROP ROLE");
    // Not the direction of the statement
    assertInvalid("GRANT ROLE analyst FROM USER alice");
    assertInvalid("REVOKE ROLE analyst TO USER alice");
    // A role is given to a user
    assertInvalid("GRANT ROLE analyst TO alice");
    assertInvalid("GRANT ROLE analyst TO ROLE other");
    assertInvalid("GRANT ROLE analyst TO USER");
    assertInvalid("GRANT ROLE ? TO USER alice");
    assertInvalid("EXPLAIN PLAN FOR CREATE ROLE analyst");
    assertInvalid("CREATE USER");
    assertInvalid("CREATE USER a, b");
    // USER is a reserved word, so a user of that name is written as a string
    assertInvalid("CREATE USER user");
    // A password is the business of an authenticator
    assertInvalid("CREATE USER alice PASSWORD 'secret'");
    assertInvalid("DROP USER");
  }

  private static DruidSqlSecurityDdl parse(final String sql)
  {
    final SqlNode node = DruidSqlParser.parse(sql, false).getMainStatement();
    return Assertions.assertInstanceOf(DruidSqlSecurityDdl.class, node);
  }

  private static void assertUnparseRoundTrips(final String sql)
  {
    Assertions.assertEquals(
        sql,
        parse(sql).toSqlString(CalciteSqlDialect.DEFAULT).getSql().replace('\n', ' ')
    );
  }

  private static void assertInvalid(final String sql)
  {
    Assertions.assertThrows(DruidException.class, () -> DruidSqlParser.parse(sql, false), sql);
  }
}
