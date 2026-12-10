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
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DruidSqlGrantTest
{
  @Test
  public void testParseGrant()
  {
    final DruidSqlGrant grant = parse("GRANT READ ON DATASOURCE 'kttm.*' TO ROLE analyst");

    Assertions.assertFalse(grant.isRevoke());
    Assertions.assertEquals("GRANT", grant.operationName());
    Assertions.assertEquals(1, grant.getActions().size());
    Assertions.assertEquals("READ", grant.getActions().get(0).toString());
    Assertions.assertEquals("DATASOURCE", grant.getResourceType().getSimple());
    Assertions.assertEquals("'kttm.*'", grant.getResourceName().toString());
    Assertions.assertEquals("analyst", grant.getRole().toString());
  }

  @Test
  public void testParseRevoke()
  {
    final DruidSqlGrant revoke = parse("REVOKE READ, WRITE ON DATASOURCE 'kttm.*' FROM ROLE analyst");

    Assertions.assertTrue(revoke.isRevoke());
    Assertions.assertEquals("REVOKE", revoke.operationName());
    Assertions.assertEquals(2, revoke.getActions().size());
    Assertions.assertEquals("WRITE", revoke.getActions().get(1).toString());
  }

  @Test
  public void testParseEveryBuiltInResourceType()
  {
    // Including EXTERNAL, which is a reserved keyword
    for (final String resourceType : ResourceType.knownTypes()) {
      final DruidSqlGrant grant = parse("GRANT READ ON " + resourceType + " '.*' TO ROLE analyst");
      Assertions.assertEquals(resourceType, grant.getResourceType().getSimple());
    }
  }

  @Test
  public void testParseRoleAsStringLiteralOrQuotedIdentifier()
  {
    Assertions.assertEquals(
        "'data-team'",
        parse("GRANT READ ON DATASOURCE 'kttm' TO ROLE 'data-team'").getRole().toString()
    );
    Assertions.assertEquals(
        "data-team",
        parse("GRANT READ ON DATASOURCE 'kttm' TO ROLE \"data-team\"").getRole().toString()
    );
  }

  @Test
  public void testUnparseRoundTrips()
  {
    assertUnparseRoundTrips("GRANT \"READ\" ON \"DATASOURCE\" 'kttm.*' TO ROLE \"analyst\"");
    assertUnparseRoundTrips("GRANT \"READ\", \"WRITE\" ON \"EXTERNAL\" 'http' TO ROLE 'data-team'");
    assertUnparseRoundTrips("REVOKE \"WRITE\" ON \"QUERY_CONTEXT\" 'it''s' FROM ROLE \"analyst\"");
  }

  @Test
  public void testInvalidStatements()
  {
    // Not the direction of the statement
    assertInvalid("GRANT READ ON DATASOURCE 'kttm' FROM ROLE analyst");
    assertInvalid("REVOKE READ ON DATASOURCE 'kttm' TO ROLE analyst");
    // Only roles have permissions
    assertInvalid("GRANT READ ON DATASOURCE 'kttm' TO analyst");
    assertInvalid("GRANT READ ON DATASOURCE 'kttm' TO USER analyst");
    // The resource name is a pattern, not a table
    assertInvalid("GRANT READ ON DATASOURCE kttm TO ROLE analyst");
    assertInvalid("GRANT READ ON 'kttm' TO ROLE analyst");
    assertInvalid("GRANT ON DATASOURCE 'kttm' TO ROLE analyst");
    assertInvalid("GRANT READ ON DATASOURCE 'kttm' TO ROLE");
    assertInvalid("GRANT READ ON DATASOURCE 'kttm' TO ROLE a, b");
    assertInvalid("GRANT READ ON DATASOURCE ? TO ROLE analyst");
    assertInvalid("EXPLAIN PLAN FOR GRANT READ ON DATASOURCE 'kttm' TO ROLE analyst");
  }

  private static DruidSqlGrant parse(final String sql)
  {
    final SqlNode node = DruidSqlParser.parse(sql, false).getMainStatement();
    return Assertions.assertInstanceOf(DruidSqlGrant.class, node);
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
