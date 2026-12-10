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

import com.google.common.collect.ImmutableSet;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.explain.ExplainAttributes;
import org.apache.druid.server.QueryResponse;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.calcite.parser.DruidSqlGrant;
import org.apache.druid.sql.calcite.run.EngineFeature;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Handles {@code GRANT} and {@code REVOKE}, which add permissions to a role or remove them from it.
 * <p>
 * These statements are not queries. They are validated here and applied through {@link Authorizer#grant} or
 * {@link Authorizer#revoke} of the authorizer of the user who runs the statement, when the statement is run. No
 * rows are returned.
 * <p>
 * The statement requires the permission to change the security configuration, WRITE on the CONFIG resource
 * {@link #SECURITY_RESOURCE_NAME}. It is the permission that the security APIs of authorizers require, so that the
 * statement lets nobody change permissions who could not do so through those APIs.
 */
public class GrantHandler extends SqlStatementHandler.BaseStatementHandler
{
  /**
   * Name of the CONFIG resource that protects the security configuration.
   */
  public static final String SECURITY_RESOURCE_NAME = "security";

  private final DruidSqlGrant statement;
  private String roleName;
  private List<Grant> grants;

  public GrantHandler(final SqlStatementHandler.HandlerContext handlerContext, final DruidSqlGrant statement)
  {
    super(handlerContext);
    this.statement = statement;
  }

  @Override
  public void validate()
  {
    final String operationName = statement.operationName();
    if (!handlerContext.plannerContext().featureAvailable(EngineFeature.CAN_DDL)) {
      throw InvalidSqlInput.exception(
          "[%s] is not supported by requested SQL engine [%s]. It executes immediately and returns no task, so it"
          + " is available only on interactive engines",
          operationName,
          handlerContext.engine().name()
      );
    }
    if (!handlerContext.plannerContext().getParameters().isEmpty()) {
      throw InvalidSqlInput.exception("Dynamic parameters are not supported for [%s]", operationName);
    }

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

    resourceActions = ImmutableSet.of(
        new ResourceAction(new Resource(SECURITY_RESOURCE_NAME, ResourceType.CONFIG), Action.WRITE)
    );
  }

  @Override
  public void prepare()
  {
    // Nothing to prepare: there is no query to plan.
  }

  @Override
  public PrepareResult prepareResult()
  {
    return new PrepareResult(
        CatalogDdlHandler.RESULT_TYPE,
        CatalogDdlHandler.RESULT_TYPE,
        DruidTypeSystem.TYPE_FACTORY.createStructType(Collections.emptyList(), Collections.emptyList())
    );
  }

  @Override
  public PlannerResult plan()
  {
    return new PlannerResult(
        () -> {
          execute();
          return QueryResponse.withEmptyContext(Sequences.empty());
        },
        CatalogDdlHandler.RESULT_TYPE
    );
  }

  @Override
  public ExplainAttributes explainAttributes()
  {
    throw InvalidSqlInput.exception("EXPLAIN is not supported for [%s]", statement.operationName());
  }

  private void execute()
  {
    final PlannerContext plannerContext = handlerContext.plannerContext();
    final AuthenticationResult authenticationResult = plannerContext.getAuthenticationResult();
    final String authorizerName = authenticationResult.getAuthorizerName();
    final Authorizer authorizer = plannerContext.getPlannerToolbox().authorizerMapper().getAuthorizer(authorizerName);
    if (authorizer == null) {
      // An authenticator that names an authorizer that is not configured
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build("No authorizer found with name[%s]", authorizerName);
    }

    try {
      if (statement.isRevoke()) {
        authorizer.revoke(authenticationResult, roleName, grants);
      } else {
        authorizer.grant(authenticationResult, roleName, grants);
      }
    }
    catch (UnsupportedOperationException e) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build("Authorizer[%s] does not support [%s]", authorizerName, statement.operationName());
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

  private static String stringValue(final SqlNode node, final String what)
  {
    final String value;
    if (node instanceof SqlIdentifier identifier) {
      value = identifier.getSimple();
    } else if (node instanceof SqlCharStringLiteral literal) {
      value = literal.getValueAs(String.class);
    } else {
      // Such as a binary string, or string literals that follow one another, which the grammar accepts as a string
      throw InvalidSqlInput.exception("The %s must be a single character string, but was [%s]", what, node);
    }
    if (value == null || value.isEmpty()) {
      throw InvalidSqlInput.exception("The %s must not be empty", what);
    }
    return value;
  }
}
