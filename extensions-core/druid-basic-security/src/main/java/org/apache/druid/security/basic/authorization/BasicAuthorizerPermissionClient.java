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

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Changes the roles and users of a basic authorizer by calling the Coordinator, which owns them. Services other
 * than the Coordinator hold a read-only copy that the Coordinator keeps up to date, so a change takes effect on
 * them when the Coordinator has propagated it.
 * <p>
 * The requests are sent with the internal credentials of this service. The caller is responsible for having
 * authorized the user on whose behalf it changes the permissions; the user is recorded as the author in the audit log
 * of the Coordinator.
 */
public class BasicAuthorizerPermissionClient
{
  private static final String AUDIT_COMMENT = "Changed with a SQL statement";
  private static final String BASE_PATH = "/druid-ext/basic-security/authorization/db";

  /**
   * A statement waits for the Coordinator, so a Coordinator that is not available must fail the statement quickly
   * rather than hold it for the minutes that the default policy of the Coordinator client retries for. Sending a
   * change of permissions again is safe, as granting a permission that a role has and revoking one that it does not
   * have change nothing. The other changes are errors when they are already in place, such as creating a role that
   * exists or taking a role from a user who does not have it. Such a statement fails with that error in the rare
   * case that the change is sent again after the Coordinator applied it, which happens when its answer was lost or
   * when it failed after applying the change.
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

  /**
   * Creates a role that has no permissions.
   */
  public void createRole(final String authorizerName, final String roleName, final String author)
  {
    send(HttpMethod.POST, rolePath(authorizerName, roleName), null, author, "create role", roleName);
  }

  /**
   * Deletes a role, which the users who have it lose.
   */
  public void dropRole(final String authorizerName, final String roleName, final String author)
  {
    send(HttpMethod.DELETE, rolePath(authorizerName, roleName), null, author, "drop role", roleName);
  }

  /**
   * Gives a role to a user.
   */
  public void grantRole(
      final String authorizerName,
      final String roleName,
      final String userName,
      final String author
  )
  {
    send(
        HttpMethod.POST,
        userRolePath(authorizerName, userName, roleName),
        null,
        author,
        "give user[" + userName + "] the role",
        roleName
    );
  }

  /**
   * Takes a role from a user.
   */
  public void revokeRole(
      final String authorizerName,
      final String roleName,
      final String userName,
      final String author
  )
  {
    send(
        HttpMethod.DELETE,
        userRolePath(authorizerName, userName, roleName),
        null,
        author,
        "take from user[" + userName + "] the role",
        roleName
    );
  }

  /**
   * Makes a user known to the authorizer, with no roles.
   */
  public void createUser(final String authorizerName, final String userName, final String author)
  {
    send(HttpMethod.POST, userPath(authorizerName, userName), null, author, "create user", userName);
  }

  /**
   * Removes a user from the authorizer, together with the roles that the user was given.
   */
  public void dropUser(final String authorizerName, final String userName, final String author)
  {
    send(HttpMethod.DELETE, userPath(authorizerName, userName), null, author, "drop user", userName);
  }

  private void update(
      final String operation,
      final String authorizerName,
      final String roleName,
      final List<ResourceAction> permissions,
      final String author
  )
  {
    send(
        HttpMethod.POST,
        rolePath(authorizerName, roleName) + "/permissions/" + operation,
        permissions,
        author,
        operation + " permissions of role",
        roleName
    );
  }

  private static String rolePath(final String authorizerName, final String roleName)
  {
    return StringUtils.format(
        "%s/%s/roles/%s",
        BASE_PATH,
        pathSegment(authorizerName),
        pathSegment(roleName)
    );
  }

  private static String userPath(final String authorizerName, final String userName)
  {
    return StringUtils.format(
        "%s/%s/users/%s",
        BASE_PATH,
        pathSegment(authorizerName),
        pathSegment(userName)
    );
  }

  private static String userRolePath(final String authorizerName, final String userName, final String roleName)
  {
    return userPath(authorizerName, userName) + "/roles/" + pathSegment(roleName);
  }

  /**
   * Returns a name as a segment of a path. The names {@code .} and {@code ..} are rejected, because as segments
   * they would point the request at another path, and with it at another operation, than the one that was asked for.
   */
  private static String pathSegment(final String name)
  {
    if (".".equals(name) || "..".equals(name)) {
      throw InvalidInput.exception("The name [%s] cannot be used in a statement", name);
    }
    return StringUtils.urlEncode(name);
  }

  /**
   * Sends a change to the Coordinator and waits for it to be applied.
   *
   * @param content   the JSON content of the request, if it has any
   * @param operation what the request does, for messages, such as "create role"
   * @param name      the name of what the request changes, for messages
   */
  private void send(
      final HttpMethod method,
      final String path,
      @Nullable final Object content,
      final String author,
      final String operation,
      final String name
  )
  {
    final RequestBuilder request = new RequestBuilder(method, path)
        .header(AuditManager.X_DRUID_AUTHOR, author)
        .header(AuditManager.X_DRUID_COMMENT, AUDIT_COMMENT);
    if (content != null) {
      request.jsonContent(jsonMapper, content);
    }

    try {
      coordinatorClient.request(request, new BytesFullResponseHandler());
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.CANCELED)
                          .build(e, "Interrupted while trying to %s[%s]", operation, name);
    }
    catch (ExecutionException e) {
      if (e.getCause() instanceof HttpResponseException httpException) {
        throw translate(httpException, operation, name);
      }
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(
                              e.getCause(),
                              "Could not %s[%s] on the Coordinator: %s",
                              operation,
                              name,
                              e.getCause() == null ? e.getMessage() : e.getCause().getMessage()
                          );
    }
  }

  private DruidException translate(
      final HttpResponseException httpException,
      final String operation,
      final String name
  )
  {
    final HttpResponseStatus status = httpException.getResponse().getStatus();
    if (HttpResponseStatus.BAD_REQUEST.equals(status)) {
      // What the user asked for is not valid, such as a role that does not exist or a name pattern that is not a
      // regular expression. The Coordinator says which.
      return InvalidInput.exception("%s", errorMessage(httpException.getResponse().getContent()));
    }
    if (HttpResponseStatus.NOT_FOUND.equals(status)) {
      // A Coordinator that does not have the endpoint: one of a version that cannot add or remove single
      // permissions, such as during a rolling upgrade, or one that does not load the extension.
      return DruidException.forPersona(DruidException.Persona.OPERATOR)
                           .ofCategory(DruidException.Category.UNSUPPORTED)
                           .build(
                               httpException,
                               "The Coordinator cannot %s[%s]. It may run a version that does not support it, or"
                               + " not have the security extension loaded.",
                               operation,
                               name
                           );
    }
    return DruidException.forPersona(DruidException.Persona.OPERATOR)
                         .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                         .build(
                             httpException,
                             "Could not %s[%s] on the Coordinator: %s",
                             operation,
                             name,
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
