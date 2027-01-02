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

public class DruidSqlShowSecurityTest
{
  @Test
  public void testParseShowRolesAndUsers()
  {
    final DruidSqlShowSecurity roles = parse("SHOW ROLES");
    Assertions.assertEquals(DruidSqlShowSecurity.Subject.ROLES, roles.getSubject());
    Assertions.assertEquals("SHOW ROLES", roles.operationName());
    Assertions.assertNull(roles.getName());

    Assertions.assertEquals(DruidSqlShowSecurity.Subject.USERS, parse("SHOW USERS").getSubject());
  }

  @Test
  public void testParseShowGrantsFor()
  {
    final DruidSqlShowSecurity forRole = parse("SHOW GRANTS FOR ROLE analyst");
    Assertions.assertEquals(DruidSqlShowSecurity.Subject.GRANTS_FOR_ROLE, forRole.getSubject());
    Assertions.assertEquals("analyst", forRole.getName().toString());

    final DruidSqlShowSecurity forUser = parse("SHOW GRANTS FOR USER 'alice@example.com'");
    Assertions.assertEquals(DruidSqlShowSecurity.Subject.GRANTS_FOR_USER, forUser.getSubject());
    Assertions.assertEquals("'alice@example.com'", forUser.getName().toString());
  }

  @Test
  public void testShowGrantsWithoutForIsStillTheGrantsOfTheUser()
  {
    Assertions.assertInstanceOf(
        DruidSqlShowGrants.class,
        DruidSqlParser.parse("SHOW GRANTS", false).getMainStatement()
    );
  }

  @Test
  public void testRolesAndUsersAreStillIdentifiers()
  {
    // ROLES and USERS are keywords of these statements only, so that tables and columns of those names need no quoting
    Assertions.assertEquals(
        "SELECT \"roles\", \"users\" FROM \"roles\" AS \"users\"",
        DruidSqlParser.parse("SELECT roles, users FROM roles AS users", false)
                      .getMainStatement()
                      .toSqlString(CalciteSqlDialect.DEFAULT)
                      .getSql()
                      .replace('\n', ' ')
    );
  }

  @Test
  public void testUnparseRoundTrips()
  {
    assertUnparseRoundTrips("SHOW ROLES");
    assertUnparseRoundTrips("SHOW USERS");
    assertUnparseRoundTrips("SHOW GRANTS FOR ROLE \"analyst\"");
    assertUnparseRoundTrips("SHOW GRANTS FOR USER 'alice@example.com'");
  }

  @Test
  public void testInvalidStatements()
  {
    // The statements take no clauses
    assertInvalid("SHOW ROLES FOR USER alice");
    assertInvalid("SHOW ROLES WHERE role_name = 'admin'");
    assertInvalid("SHOW USERS LIMIT 1");
    // The permissions of a role or of a user
    assertInvalid("SHOW GRANTS FOR analyst");
    assertInvalid("SHOW GRANTS FOR ROLE");
    assertInvalid("SHOW GRANTS FOR ROLE a, b");
    assertInvalid("SHOW GRANTS FOR USER ?");
    assertInvalid("EXPLAIN PLAN FOR SHOW ROLES");
  }

  private static DruidSqlShowSecurity parse(final String sql)
  {
    final SqlNode node = DruidSqlParser.parse(sql, false).getMainStatement();
    return Assertions.assertInstanceOf(DruidSqlShowSecurity.class, node);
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
