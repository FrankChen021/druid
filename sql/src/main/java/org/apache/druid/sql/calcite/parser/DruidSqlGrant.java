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
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.parser.SqlParserPos;

import java.util.List;

/**
 * {@code GRANT action [, action]* ON resourceType 'resourceName' TO ROLE role} and
 * {@code REVOKE action [, action]* ON resourceType 'resourceName' FROM ROLE role}, which add permissions to a role
 * or remove them from it. See {@link org.apache.druid.sql.calcite.planner.GrantHandler}.
 */
public class DruidSqlGrant extends SqlCall
{
  public static final SqlOperator GRANT_OPERATOR = new SqlSpecialOperator("GRANT", SqlKind.OTHER_DDL);
  public static final SqlOperator REVOKE_OPERATOR = new SqlSpecialOperator("REVOKE", SqlKind.OTHER_DDL);

  private final boolean revoke;
  private final SqlNodeList actions;
  private final SqlIdentifier resourceType;
  private final SqlNode resourceName;
  private final SqlNode role;

  /**
   * @param revoke       whether this is a REVOKE rather than a GRANT
   * @param actions      the actions, as identifiers
   * @param resourceType the resource type
   * @param resourceName the resource name or name pattern, a string literal
   * @param role         the role, an identifier or a string literal
   */
  public DruidSqlGrant(
      final SqlParserPos pos,
      final boolean revoke,
      final SqlNodeList actions,
      final SqlIdentifier resourceType,
      final SqlNode resourceName,
      final SqlNode role
  )
  {
    super(pos);
    this.revoke = revoke;
    this.actions = actions;
    this.resourceType = resourceType;
    this.resourceName = resourceName;
    this.role = role;
  }

  public boolean isRevoke()
  {
    return revoke;
  }

  public SqlNodeList getActions()
  {
    return actions;
  }

  public SqlIdentifier getResourceType()
  {
    return resourceType;
  }

  public SqlNode getResourceName()
  {
    return resourceName;
  }

  public SqlNode getRole()
  {
    return role;
  }

  /**
   * The name of the statement, for messages.
   */
  public String operationName()
  {
    return getOperator().getName();
  }

  @Override
  public SqlOperator getOperator()
  {
    return revoke ? REVOKE_OPERATOR : GRANT_OPERATOR;
  }

  @Override
  public List<SqlNode> getOperandList()
  {
    return ImmutableList.of(actions, resourceType, resourceName, role);
  }

  @Override
  public void unparse(final SqlWriter writer, final int leftPrec, final int rightPrec)
  {
    writer.keyword(operationName());
    final SqlWriter.Frame frame = writer.startList("", "");
    for (final SqlNode action : actions) {
      writer.sep(",");
      action.unparse(writer, 0, 0);
    }
    writer.endList(frame);
    writer.keyword("ON");
    resourceType.unparse(writer, 0, 0);
    resourceName.unparse(writer, 0, 0);
    writer.keyword(revoke ? "FROM" : "TO");
    writer.keyword("ROLE");
    role.unparse(writer, 0, 0);
  }
}
