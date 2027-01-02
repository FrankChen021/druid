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

import com.google.common.collect.ImmutableList;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.druid.sql.calcite.schema.NamedSystemSchema;
import org.apache.druid.sql.calcite.schema.SystemGrantsTable;

import java.util.List;

/**
 * {@code SHOW GRANTS}, which lists the permissions of the user who runs the statement. It is a shortcut for
 * {@code SELECT * FROM sys.grants}: the planner runs the query that {@link #toQuery()} returns, so the statement is
 * authorized and executed exactly as that query is.
 */
public class DruidSqlShowGrants extends SqlCall
{
  public static final SqlOperator OPERATOR = new SqlSpecialOperator("SHOW GRANTS", SqlKind.OTHER);

  public DruidSqlShowGrants(final SqlParserPos pos)
  {
    super(pos);
  }

  @Override
  public SqlOperator getOperator()
  {
    return OPERATOR;
  }

  @Override
  public List<SqlNode> getOperandList()
  {
    return ImmutableList.of();
  }

  @Override
  public void unparse(final SqlWriter writer, final int leftPrec, final int rightPrec)
  {
    writer.keyword("SHOW GRANTS");
  }

  /**
   * Returns the query that this statement is a shortcut for, {@code SELECT * FROM sys.grants}.
   */
  public SqlSelect toQuery()
  {
    final SqlParserPos pos = getParserPosition();
    return new SqlSelect(
        pos,
        null,
        SqlNodeList.of(SqlIdentifier.star(pos)),
        new SqlIdentifier(ImmutableList.of(NamedSystemSchema.NAME, SystemGrantsTable.TABLE_NAME), pos),
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null
    );
  }
}
