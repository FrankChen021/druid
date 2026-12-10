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
import org.apache.calcite.rel.type.RelDataType;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.explain.ExplainAttributes;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.QueryResponse;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.calcite.parser.DruidSqlShowSecurity;
import org.apache.druid.sql.calcite.schema.SystemGrantsTable;
import org.apache.druid.sql.calcite.table.RowSignatures;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;

/**
 * Handles the statements that list the roles and users of an authorizer and their permissions: {@code SHOW ROLES},
 * {@code SHOW USERS}, {@code SHOW GRANTS FOR ROLE} and {@code SHOW GRANTS FOR USER}.
 * <p>
 * These statements are not queries on tables. The rows come from the {@link Authorizer} of the user who runs the
 * statement, when the statement is run, so the statements take no clauses.
 * <p>
 * The statements require the permission to read the security configuration, READ on the CONFIG resource
 * {@link AuthorizerDdlHandler#SECURITY_RESOURCE_NAME}. It is the permission that the security APIs of authorizers
 * require to read roles and users. {@code SHOW GRANTS} without {@code FOR}, which lists the permissions of the user
 * who runs it, needs no such permission and is not handled here.
 */
public class ShowSecurityHandler extends SqlStatementHandler.BaseStatementHandler
{
  static final RowSignature ROLES_SIGNATURE = RowSignature.builder().add("role_name", ColumnType.STRING).build();
  static final RowSignature USERS_SIGNATURE = RowSignature.builder().add("user_name", ColumnType.STRING).build();

  private final DruidSqlShowSecurity statement;
  private final RelDataType rowType;
  private String name;

  public ShowSecurityHandler(
      final SqlStatementHandler.HandlerContext handlerContext,
      final DruidSqlShowSecurity statement
  )
  {
    super(handlerContext);
    this.statement = statement;
    this.rowType = RowSignatures.toRelDataType(signatureOf(statement.getSubject()), DruidTypeSystem.TYPE_FACTORY);
  }

  private static RowSignature signatureOf(final DruidSqlShowSecurity.Subject subject)
  {
    return switch (subject) {
      case ROLES -> ROLES_SIGNATURE;
      case USERS -> USERS_SIGNATURE;
      // The columns of sys.grants, so that the permissions of a role read like those of the user
      case GRANTS_FOR_ROLE, GRANTS_FOR_USER -> SystemGrantsTable.ROW_SIGNATURE;
    };
  }

  @Override
  public void validate()
  {
    AuthorizerDdlHandler.validateEngineAndParameters(handlerContext, statement.operationName());
    if (statement.getName() != null) {
      name = AuthorizerDdlHandler.stringValue(
          statement.getName(),
          statement.getSubject() == DruidSqlShowSecurity.Subject.GRANTS_FOR_ROLE ? "role" : "user"
      );
    }

    resourceActions = ImmutableSet.of(
        new ResourceAction(
            new Resource(AuthorizerDdlHandler.SECURITY_RESOURCE_NAME, ResourceType.CONFIG),
            Action.READ
        )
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
        rowType,
        rowType,
        DruidTypeSystem.TYPE_FACTORY.createStructType(Collections.emptyList(), Collections.emptyList())
    );
  }

  @Override
  public PlannerResult plan()
  {
    return new PlannerResult(() -> QueryResponse.withEmptyContext(Sequences.simple(rows())), rowType);
  }

  @Override
  public ExplainAttributes explainAttributes()
  {
    throw InvalidSqlInput.exception("EXPLAIN is not supported for [%s]", statement.operationName());
  }

  private List<Object[]> rows()
  {
    final PlannerContext plannerContext = handlerContext.plannerContext();
    final AuthenticationResult authenticationResult = plannerContext.getAuthenticationResult();
    final String authorizerName = authenticationResult.getAuthorizerName();
    final Authorizer authorizer = AuthorizerDdlHandler.authorizerOf(plannerContext);

    final List<Object[]> rows = new ArrayList<>();
    switch (statement.getSubject()) {
      case ROLES -> {
        for (final String roleName : supported(authorizer.listRoles(authenticationResult), authorizerName)) {
          rows.add(new Object[]{roleName});
        }
      }
      case USERS -> {
        for (final String userName : supported(authorizer.listUsers(authenticationResult), authorizerName)) {
          rows.add(new Object[]{userName});
        }
      }
      case GRANTS_FOR_ROLE, GRANTS_FOR_USER -> {
        final Optional<List<Grant>> grants =
            statement.getSubject() == DruidSqlShowSecurity.Subject.GRANTS_FOR_ROLE
            ? authorizer.listGrantsOfRole(authenticationResult, name)
            : authorizer.listGrantsOfUser(authenticationResult, name);
        // A set, so that a permission that the authorizer lists more than once is still a single row
        for (final Grant grant : new LinkedHashSet<>(supported(grants, authorizerName))) {
          rows.add(
              new Object[]{
                  authorizerName,
                  name,
                  grant.resourceType(),
                  grant.resourceName(),
                  grant.action().name()
              }
          );
        }
      }
      default -> throw DruidException.defensive("Unexpected subject[%s]", statement.getSubject());
    }
    return rows;
  }

  /**
   * Returns what an authorizer listed, or fails if the authorizer cannot list it. Returning no rows instead would
   * read as if there were none.
   */
  private <T> List<T> supported(final Optional<List<T>> listed, final String authorizerName)
  {
    return listed.orElseThrow(
        () -> DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.UNSUPPORTED)
                            .build("Authorizer[%s] does not support [%s]", authorizerName, statement.operationName())
    );
  }
}
