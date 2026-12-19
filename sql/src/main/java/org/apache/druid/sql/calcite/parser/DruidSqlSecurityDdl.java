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

import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.parser.SqlParserPos;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

/**
 * A statement that creates or deletes a role or a user, or gives a role to a user or takes it from the user:
 * <ul>
 * <li>{@code CREATE ROLE role}</li>
 * <li>{@code DROP ROLE role}</li>
 * <li>{@code GRANT ROLE role TO USER user}</li>
 * <li>{@code REVOKE ROLE role FROM USER user}</li>
 * <li>{@code CREATE USER user}</li>
 * <li>{@code DROP USER user}</li>
 * </ul>
 * See {@link org.apache.druid.sql.calcite.planner.SecurityDdlHandler}.
 */
public class DruidSqlSecurityDdl extends SqlCall
{
  public enum Operation
  {
    CREATE_ROLE("CREATE ROLE"),
    DROP_ROLE("DROP ROLE"),
    GRANT_ROLE("GRANT ROLE"),
    REVOKE_ROLE("REVOKE ROLE"),
    CREATE_USER("CREATE USER"),
    DROP_USER("DROP USER");

    private final SqlOperator operator;

    Operation(final String name)
    {
      this.operator = new SqlSpecialOperator(name, SqlKind.OTHER_DDL);
    }
  }

  private final Operation operation;
  @Nullable
  private final SqlNode role;
  @Nullable
  private final SqlNode user;

  /**
   * @param role the role, an identifier or a string literal, for the statements that name one
   * @param user the user, an identifier or a string literal, for the statements that name one
   */
  public DruidSqlSecurityDdl(
      final SqlParserPos pos,
      final Operation operation,
      @Nullable final SqlNode role,
      @Nullable final SqlNode user
  )
  {
    super(pos);
    this.operation = operation;
    this.role = role;
    this.user = user;
  }

  public Operation getOperation()
  {
    return operation;
  }

  @Nullable
  public SqlNode getRole()
  {
    return role;
  }

  @Nullable
  public SqlNode getUser()
  {
    return user;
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
    return operation.operator;
  }

  @Override
  public List<SqlNode> getOperandList()
  {
    final List<SqlNode> operands = new ArrayList<>();
    if (role != null) {
      operands.add(role);
    }
    if (user != null) {
      operands.add(user);
    }
    return operands;
  }

  @Override
  public void unparse(final SqlWriter writer, final int leftPrec, final int rightPrec)
  {
    writer.keyword(operationName());
    if (role != null) {
      role.unparse(writer, 0, 0);
      if (user != null) {
        writer.keyword(operation == Operation.REVOKE_ROLE ? "FROM" : "TO");
        writer.keyword("USER");
      }
    }
    if (user != null) {
      user.unparse(writer, 0, 0);
    }
  }
}
