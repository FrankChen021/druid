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

package org.apache.druid.security.basic.authorization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.audit.AuditManager;
import org.apache.druid.client.coordinator.Coordinator;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.rpc.HttpResponseException;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.ServiceClient;
import org.apache.druid.rpc.StandardRetryPolicy;
import org.apache.druid.server.security.ResourceAction;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Adds permissions to a role of a basic authorizer, or removes them from it, by calling the Coordinator, which owns
 * the roles. Services other than the Coordinator hold a read-only copy of the roles that the Coordinator keeps up to
 * date, so a change takes effect on them when the Coordinator has propagated it.
 * <p>
 * The requests are sent with the internal credentials of this service. The caller is responsible for having
 * authorized the user on whose behalf it changes the permissions; the user is recorded as the author in the audit log
 * of the Coordinator.
 */
public class BasicAuthorizerPermissionClient
{
  private static final String AUDIT_COMMENT = "Changed with a SQL statement";

  /**
   * A statement waits for the Coordinator, so a Coordinator that is not available must fail the statement quickly
   * rather than hold it for the minutes that the default policy of the Coordinator client retries for. Sending a
   * change again is safe, as granting a permission that a role has and revoking one that it does not have change
   * nothing.
   */
  private static final int MAX_ATTEMPTS = 3;

  private final ServiceClient coordinatorClient;
  private final ObjectMapper jsonMapper;

  @Inject
  public BasicAuthorizerPermissionClient(
      @Coordinator final ServiceClient coordinatorClient,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.coordinatorClient = coordinatorClient.withRetryPolicy(
        StandardRetryPolicy.builder().maxAttempts(MAX_ATTEMPTS).build()
    );
    this.jsonMapper = jsonMapper;
  }

  /**
   * Adds permissions to a role, keeping the permissions that it already has.
   *
   * @param author identity of the user who changes the permissions, for the audit log
   */
  public void grant(
      final String authorizerName,
      final String roleName,
      final List<ResourceAction> permissions,
      final String author
  )
  {
    update("grant", authorizerName, roleName, permissions, author);
  }

  /**
   * Removes permissions from a role, keeping its other permissions.
   *
   * @param author identity of the user who changes the permissions, for the audit log
   */
  public void revoke(
      final String authorizerName,
      final String roleName,
      final List<ResourceAction> permissions,
      final String author
  )
  {
    update("revoke", authorizerName, roleName, permissions, author);
  }

  private void update(
      final String operation,
      final String authorizerName,
      final String roleName,
      final List<ResourceAction> permissions,
      final String author
  )
  {
    final String path = StringUtils.format(
        "/druid-ext/basic-security/authorization/db/%s/roles/%s/permissions/%s",
        StringUtils.urlEncode(authorizerName),
        StringUtils.urlEncode(roleName),
        operation
    );
    final RequestBuilder request = new RequestBuilder(HttpMethod.POST, path)
        .jsonContent(jsonMapper, permissions)
        .header(AuditManager.X_DRUID_AUTHOR, author)
        .header(AuditManager.X_DRUID_COMMENT, AUDIT_COMMENT);

    try {
      coordinatorClient.request(request, new BytesFullResponseHandler());
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.CANCELED)
                          .build(e, "Interrupted while changing the permissions of role[%s]", roleName);
    }
    catch (ExecutionException e) {
      if (e.getCause() instanceof HttpResponseException httpException) {
        throw translate(httpException, operation, roleName);
      }
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(
                              e.getCause(),
                              "Could not change the permissions of role[%s] on the Coordinator: %s",
                              roleName,
                              e.getCause() == null ? e.getMessage() : e.getCause().getMessage()
                          );
    }
  }

  private DruidException translate(
      final HttpResponseException httpException,
      final String operation,
      final String roleName
  )
  {
    final HttpResponseStatus status = httpException.getResponse().getStatus();
    if (HttpResponseStatus.BAD_REQUEST.equals(status)) {
      // What the user asked for is not valid, such as a role that does not exist or a name pattern that is not a
      // regular expression. The Coordinator says which.
      return InvalidInput.exception("%s", errorMessage(httpException.getResponse().getContent()));
    }
    if (HttpResponseStatus.NOT_FOUND.equals(status)) {
      // An authorizer that the Coordinator does not have, or a Coordinator of a version that cannot add or remove
      // single permissions, such as during a rolling upgrade.
      return DruidException.forPersona(DruidException.Persona.OPERATOR)
                           .ofCategory(DruidException.Category.UNSUPPORTED)
                           .build(
                               httpException,
                               "The Coordinator cannot %s permissions of role[%s]. It may run a version that does"
                               + " not support it, or not have the authorizer configured.",
                               operation,
                               roleName
                           );
    }
    return DruidException.forPersona(DruidException.Persona.OPERATOR)
                         .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                         .build(
                             httpException,
                             "Could not change the permissions of role[%s] on the Coordinator: %s",
                             roleName,
                             httpException.getMessage()
                         );
  }

  /**
   * Returns the message of an error response of the basic security API, which is the {@code error} field of a JSON
   * object, or the content as is if it is something else.
   */
  private String errorMessage(final String content)
  {
    try {
      final Map<?, ?> error = jsonMapper.readValue(content, Map.class);
      final Object message = error == null ? null : error.get("error");
      return message == null ? content : message.toString();
    }
    catch (Exception e) {
      return content;
    }
  }
}
