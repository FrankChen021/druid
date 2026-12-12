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
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.calcite.run.EngineFeature;

import java.util.Collections;

/**
 * Base of the handlers of the statements that change the roles and users of an authorizer, such as {@code GRANT},
 * {@code CREATE ROLE} and {@code CREATE USER}.
 * <p>
 * These statements are not queries. A subclass validates the statement and applies it through a method of the
 * {@link Authorizer} of the user who runs the statement, when the statement is run. No rows are returned.
 * <p>
 * The statements require the permission to change the security configuration, WRITE on the CONFIG resource
 * {@link #SECURITY_RESOURCE_NAME}. It is the permission that the security APIs of authorizers require, so that a
 * statement lets nobody change roles who could not do so through those APIs.
 */
public abstract class AuthorizerDdlHandler extends SqlStatementHandler.BaseStatementHandler
{
  /**
   * Name of the CONFIG resource that protects the security configuration.
   */
  public static final String SECURITY_RESOURCE_NAME = "security";

  private final String operationName;

  /**
   * @param operationName the name of the statement, for messages
   */
  protected AuthorizerDdlHandler(final SqlStatementHandler.HandlerContext handlerContext, final String operationName)
  {
    super(handlerContext);
    this.operationName = operationName;
  }

  /**
   * Checks what the statement names, and keeps what {@link #apply} needs.
   */
  protected abstract void validateStatement();

  /**
   * Applies the statement through the authorizer of the user who runs it.
   *
   * @throws UnsupportedOperationException if the authorizer does not support the statement
   */
  protected abstract void apply(Authorizer authorizer, AuthenticationResult authenticationResult);

  @Override
  public void validate()
  {
    validateEngineAndParameters(handlerContext, operationName);
    validateStatement();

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
    throw InvalidSqlInput.exception("EXPLAIN is not supported for [%s]", operationName);
  }

  private void execute()
  {
    final PlannerContext plannerContext = handlerContext.plannerContext();
    final AuthenticationResult authenticationResult = plannerContext.getAuthenticationResult();
    final String authorizerName = authenticationResult.getAuthorizerName();
    final Authorizer authorizer = authorizerOf(plannerContext);

    try {
      apply(authorizer, authenticationResult);
    }
    catch (UnsupportedOperationException e) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build("Authorizer[%s] does not support [%s]", authorizerName, operationName);
    }
  }

  /**
   * Rejects a statement about an authorizer on an engine that runs statements as tasks, and with dynamic
   * parameters. Such a statement is applied or answered by the service that receives it.
   *
   * @param operationName the name of the statement, for messages
   */
  static void validateEngineAndParameters(
      final SqlStatementHandler.HandlerContext handlerContext,
      final String operationName
  )
  {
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
  }

  /**
   * Returns the authorizer of the user who runs the statement.
   */
  static Authorizer authorizerOf(final PlannerContext plannerContext)
  {
    final String authorizerName = plannerContext.getAuthenticationResult().getAuthorizerName();
    final Authorizer authorizer = plannerContext.getPlannerToolbox().authorizerMapper().getAuthorizer(authorizerName);
    if (authorizer == null) {
      // An authenticator that names an authorizer that is not configured
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build("No authorizer found with name[%s]", authorizerName);
    }
    return authorizer;
  }

  /**
   * Returns the name that an identifier or a string literal of a statement gives.
   *
   * @param what what the name is of, for messages
   */
  static String stringValue(final SqlNode node, final String what)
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
