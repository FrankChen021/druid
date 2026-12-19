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

import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.calcite.parser.DruidSqlGrant;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Handles {@code GRANT} and {@code REVOKE} of permissions, which add permissions to a role or remove them from it,
 * through {@link Authorizer#grant} and {@link Authorizer#revoke}. See {@link AuthorizerDdlHandler}.
 */
public class GrantHandler extends AuthorizerDdlHandler
{
  private final DruidSqlGrant statement;
  private String roleName;
  private List<Grant> grants;

  public GrantHandler(final SqlStatementHandler.HandlerContext handlerContext, final DruidSqlGrant statement)
  {
    super(handlerContext, statement.operationName());
    this.statement = statement;
  }

  @Override
  protected void validateStatement()
  {
    final String resourceType = resolveResourceType(statement.getResourceType());
    final String resourceName = stringValue(statement.getResourceName(), "resource name");
    roleName = stringValue(statement.getRole(), "role");

    final Set<Action> actions = new LinkedHashSet<>();
    for (final SqlNode actionNode : statement.getActions()) {
      actions.add(resolveAction((SqlIdentifier) actionNode));
    }
    grants = new ArrayList<>();
    for (final Action action : actions) {
      grants.add(new Grant(resourceType, resourceName, action));
    }
  }

  @Override
  protected void apply(final Authorizer authorizer, final AuthenticationResult authenticationResult)
  {
    if (statement.isRevoke()) {
      authorizer.revoke(authenticationResult, roleName, grants);
    } else {
      authorizer.grant(authenticationResult, roleName, grants);
    }
  }

  /**
   * Returns the registered resource type that the identifier names, ignoring case. A type that is not registered is
   * rejected, since a permission on it would never be checked and is most likely a typo.
   */
  private static String resolveResourceType(final SqlIdentifier identifier)
  {
    final String name = identifier.getSimple();
    for (final String resourceType : ResourceType.knownTypes()) {
      if (resourceType.equalsIgnoreCase(name)) {
        return resourceType;
      }
    }
    throw InvalidSqlInput.exception(
        "Unknown resource type[%s], expected one of %s",
        name,
        new TreeSet<>(ResourceType.knownTypes())
    );
  }

  private static Action resolveAction(final SqlIdentifier identifier)
  {
    final String name = identifier.getSimple();
    for (final Action action : Action.values()) {
      if (action.name().equalsIgnoreCase(name)) {
        return action;
      }
    }
    throw InvalidSqlInput.exception("Unknown action[%s], expected READ or WRITE", name);
  }
}
