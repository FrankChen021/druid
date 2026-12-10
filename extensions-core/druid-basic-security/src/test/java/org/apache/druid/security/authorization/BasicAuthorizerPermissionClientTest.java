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

package org.apache.druid.security.authorization;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.http.client.response.StringFullResponseHolder;
import org.apache.druid.rpc.HttpResponseException;
import org.apache.druid.rpc.MockServiceClient;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.security.basic.authorization.BasicAuthorizerPermissionClient;
import org.apache.druid.security.basic.authorization.BasicRoleBasedAuthorizer;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class BasicAuthorizerPermissionClientTest
{
  private static final List<ResourceAction> PERMISSIONS = List.of(
      new ResourceAction(new Resource("kttm.*", ResourceType.DATASOURCE), Action.READ),
      new ResourceAction(new Resource("kttm.*", ResourceType.DATASOURCE), Action.WRITE)
  );

  private final ObjectMapper jsonMapper = new DefaultObjectMapper();
  private final MockServiceClient coordinatorClient = new MockServiceClient();
  private final BasicAuthorizerPermissionClient client =
      new BasicAuthorizerPermissionClient(coordinatorClient, jsonMapper);

  @AfterEach
  public void tearDown()
  {
    coordinatorClient.verify();
  }

  @Test
  public void testNamesAreEncodedInThePath()
  {
    coordinatorClient.expectAndRespond(
        request("my%20authorizer", "data%2Fteam%20role", "grant"),
        HttpResponseStatus.OK,
        Map.of(),
        null
    );

    client.grant("my authorizer", "data/team role", PERMISSIONS, "alice");
  }

  @Test
  public void testAuthorizerGrantsAndRevokesThroughTheClient()
  {
    final BasicRoleBasedAuthorizer authorizer =
        new BasicRoleBasedAuthorizer(null, client, "basic", null, null, null, null, null, null);
    final AuthenticationResult alice = new AuthenticationResult("alice", "basic", null, null);
    final List<Grant> grants = List.of(
        new Grant(ResourceType.DATASOURCE, "kttm.*", Action.READ),
        new Grant(ResourceType.DATASOURCE, "kttm.*", Action.WRITE)
    );

    coordinatorClient.expectAndRespond(request("basic", "analyst", "grant"), HttpResponseStatus.OK, Map.of(), null);
    authorizer.grant(alice, "analyst", grants);

    coordinatorClient.expectAndRespond(request("basic", "analyst", "revoke"), HttpResponseStatus.OK, Map.of(), null);
    authorizer.revoke(alice, "analyst", grants);
  }

  @Test
  public void testAuthorizerWithoutClientDoesNotSupportGrant()
  {
    final BasicRoleBasedAuthorizer authorizer =
        new BasicRoleBasedAuthorizer(null, "basic", null, null, null, null, null, null);
    final AuthenticationResult alice = new AuthenticationResult("alice", "basic", null, null);
    final List<Grant> grants = List.of(new Grant(ResourceType.DATASOURCE, "kttm.*", Action.READ));

    Assertions.assertThrows(UnsupportedOperationException.class, () -> authorizer.grant(alice, "analyst", grants));
    Assertions.assertThrows(UnsupportedOperationException.class, () -> authorizer.revoke(alice, "analyst", grants));
  }

  @Test
  public void testBadRequestIsAnErrorOfTheUserWithTheMessageOfTheCoordinator()
  {
    coordinatorClient.expectAndThrow(
        request("basic", "missing", "grant"),
        httpError(HttpResponseStatus.BAD_REQUEST, "{\"error\":\"Role [missing] does not exist.\"}")
    );

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> client.grant("basic", "missing", PERMISSIONS, "alice")
    );
    Assertions.assertEquals(DruidException.Persona.USER, e.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
    Assertions.assertEquals("Role [missing] does not exist.", e.getMessage());
  }

  @Test
  public void testNotFoundIsUnsupported()
  {
    coordinatorClient.expectAndThrow(
        request("basic", "analyst", "revoke"),
        httpError(HttpResponseStatus.NOT_FOUND, "")
    );

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> client.revoke("basic", "analyst", PERMISSIONS, "alice")
    );
    Assertions.assertEquals(DruidException.Persona.OPERATOR, e.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
  }

  @Test
  public void testOtherFailuresAreRuntimeFailures()
  {
    coordinatorClient.expectAndThrow(
        request("basic", "analyst", "grant"),
        httpError(HttpResponseStatus.INTERNAL_SERVER_ERROR, "boom")
    );
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> client.grant("basic", "analyst", PERMISSIONS, "alice")
    );
    Assertions.assertEquals(DruidException.Category.RUNTIME_FAILURE, e.getCategory());

    coordinatorClient.expectAndThrow(request("basic", "analyst", "grant"), new IOException("no Coordinator"));
    e = Assertions.assertThrows(
        DruidException.class,
        () -> client.grant("basic", "analyst", PERMISSIONS, "alice")
    );
    Assertions.assertEquals(DruidException.Category.RUNTIME_FAILURE, e.getCategory());
    Assertions.assertTrue(e.getMessage().contains("no Coordinator"), e.getMessage());
  }

  /**
   * The request that the client is expected to send, with the user as the author for the audit log.
   */
  private RequestBuilder request(final String encodedAuthorizer, final String encodedRole, final String operation)
  {
    return new RequestBuilder(
        HttpMethod.POST,
        StringUtils.format(
            "/druid-ext/basic-security/authorization/db/%s/roles/%s/permissions/%s",
            encodedAuthorizer,
            encodedRole,
            operation
        )
    ).jsonContent(jsonMapper, PERMISSIONS)
     .header("X-Druid-Author", "alice")
     .header("X-Druid-Comment", "Changed with a SQL statement");
  }

  private static HttpResponseException httpError(final HttpResponseStatus status, final String content)
  {
    final StringFullResponseHolder holder = new StringFullResponseHolder(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, status),
        StandardCharsets.UTF_8
    );
    holder.addChunk(Unpooled.wrappedBuffer(content.getBytes(StandardCharsets.UTF_8)));
    return new HttpResponseException(holder);
  }
}
