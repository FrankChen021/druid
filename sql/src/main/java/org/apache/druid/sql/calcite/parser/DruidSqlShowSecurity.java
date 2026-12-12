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
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.parser.SqlParserPos;

import javax.annotation.Nullable;
import java.util.List;

/**
 * A statement that lists the roles or users of an authorizer, or the permissions of one of them:
 * <ul>
 * <li>{@code SHOW ROLES}</li>
 * <li>{@code SHOW USERS}</li>
 * <li>{@code SHOW GRANTS FOR ROLE role}</li>
 * <li>{@code SHOW GRANTS FOR USER user}</li>
 * </ul>
 * Unlike {@link DruidSqlShowGrants}, which lists the permissions of the user who runs it, these statements are for
 * those who may read the security configuration. See
 * {@link org.apache.druid.sql.calcite.planner.ShowSecurityHandler}.
 */
public class DruidSqlShowSecurity extends SqlCall
{
  public enum Subject
  {
    ROLES("SHOW ROLES"),
    USERS("SHOW USERS"),
    GRANTS_FOR_ROLE("SHOW GRANTS FOR ROLE"),
    GRANTS_FOR_USER("SHOW GRANTS FOR USER");

    private final SqlOperator operator;

    Subject(final String name)
    {
      this.operator = new SqlSpecialOperator(name, SqlKind.OTHER);
    }
  }

  private final Subject subject;
  @Nullable
  private final SqlNode name;

  /**
   * @param name the role or the user whose permissions to list, an identifier or a string literal, for the
   *             statements that name one
   */
  public DruidSqlShowSecurity(final SqlParserPos pos, final Subject subject, @Nullable final SqlNode name)
  {
    super(pos);
    this.subject = subject;
    this.name = name;
  }

  public Subject getSubject()
  {
    return subject;
  }

  @Nullable
  public SqlNode getName()
  {
    return name;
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
    return subject.operator;
  }

  @Override
  public List<SqlNode> getOperandList()
  {
    return name == null ? ImmutableList.of() : ImmutableList.of(name);
  }

  @Override
  public void unparse(final SqlWriter writer, final int leftPrec, final int rightPrec)
  {
    writer.keyword(operationName());
    if (name != null) {
      name.unparse(writer, 0, 0);
    }
  }
}
