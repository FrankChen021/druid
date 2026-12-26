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

package org.apache.druid.sql.calcite.planner;

import org.apache.druid.error.DruidException;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.sql.calcite.parser.DruidSqlSecurityDdl;

/**
 * Handles the statements that create and delete roles and users and give roles to users: {@code CREATE ROLE},
 * {@code DROP ROLE}, {@code GRANT ROLE}, {@code REVOKE ROLE}, {@code CREATE USER} and {@code DROP USER}. See
 * {@link AuthorizerDdlHandler}.
 */
public class SecurityDdlHandler extends AuthorizerDdlHandler
{
  private final DruidSqlSecurityDdl statement;
  private String roleName;
  private String userName;

  public SecurityDdlHandler(
      final SqlStatementHandler.HandlerContext handlerContext,
      final DruidSqlSecurityDdl statement
  )
  {
    super(handlerContext, statement.operationName());
    this.statement = statement;
  }

  @Override
  protected void validateStatement()
  {
    if (statement.getRole() != null) {
      roleName = stringValue(statement.getRole(), "role");
    }
    if (statement.getUser() != null) {
      userName = stringValue(statement.getUser(), "user");
    }
  }

  @Override
  protected void apply(final Authorizer authorizer, final AuthenticationResult authenticationResult)
  {
    switch (statement.getOperation()) {
      case CREATE_ROLE -> authorizer.createRole(authenticationResult, roleName);
      case DROP_ROLE -> authorizer.dropRole(authenticationResult, roleName);
      case GRANT_ROLE -> authorizer.grantRole(authenticationResult, roleName, userName);
      case REVOKE_ROLE -> authorizer.revokeRole(authenticationResult, roleName, userName);
      case CREATE_USER -> authorizer.createUser(authenticationResult, userName);
      case DROP_USER -> authorizer.dropUser(authenticationResult, userName);
      default -> throw DruidException.defensive("Unexpected operation[%s]", statement.getOperation());
    }
  }
}
