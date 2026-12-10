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

public class DruidSqlShowGrantsTest
{
  @Test
  public void testParse()
  {
    final SqlNode node = DruidSqlParser.parse("SHOW GRANTS", false).getMainStatement();

    final DruidSqlShowGrants showGrants = Assertions.assertInstanceOf(DruidSqlShowGrants.class, node);
    Assertions.assertEquals("SHOW GRANTS", showGrants.toSqlString(CalciteSqlDialect.DEFAULT).getSql());
    Assertions.assertEquals(
        "SELECT * FROM \"sys\".\"grants\"",
        showGrants.toQuery().toSqlString(CalciteSqlDialect.DEFAULT).getSql().replace('\n', ' ')
    );
  }

  @Test
  public void testClausesAndExplainAreNotAccepted()
  {
    Assertions.assertThrows(DruidException.class, () -> DruidSqlParser.parse("SHOW GRANTS FOR alice", false));
    Assertions.assertThrows(
        DruidException.class,
        () -> DruidSqlParser.parse("SHOW GRANTS WHERE action = 'READ'", false)
    );
    Assertions.assertThrows(DruidException.class, () -> DruidSqlParser.parse("EXPLAIN PLAN FOR SHOW GRANTS", false));
  }

  @Test
  public void testGrantsIsStillAnIdentifier()
  {
    // GRANTS is a keyword of SHOW GRANTS only, so that sys.grants and columns named grants need no quoting
    Assertions.assertEquals(
        "SELECT \"grants\" FROM \"sys\".\"grants\" AS \"grants\"",
        DruidSqlParser.parse("SELECT grants FROM sys.grants AS grants", false)
                      .getMainStatement()
                      .toSqlString(CalciteSqlDialect.DEFAULT)
                      .getSql()
                      .replace('\n', ' ')
    );
  }
}
