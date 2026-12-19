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

package org.apache.druid.testing.embedded.auth;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.http.client.CredentialedHttpClient;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.auth.BasicCredentials;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.security.basic.authentication.entity.BasicAuthenticatorCredentialUpdate;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.testing.embedded.EmbeddedResource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;

public class BasicAuthConfigurationTest extends AbstractAuthConfigurationTest
{
  private static final String BASIC_AUTHENTICATOR = "basic";
  private static final String BASIC_AUTHORIZER = "basic";

  private static final String EXPECTED_AVATICA_AUTH_ERROR = "Error while executing SQL \"SELECT * FROM INFORMATION_SCHEMA.COLUMNS\": Remote driver error: " + Access.DEFAULT_ERROR_MESSAGE;

  // This error must match both authorization paths: initial prepare of
  // the query, and checks of resources used by a query during execution.
  // The two errors are raised in different points in the code, but should
  // look identical to users (and tests).
  private static final String EXPECTED_AVATICA_AUTHZ_ERROR = "Error while executing SQL \"SELECT * FROM INFORMATION_SCHEMA.COLUMNS\": Remote driver error: " + Access.DEFAULT_ERROR_MESSAGE
      + ": user[datasourceOnlyUser] has no WRITE permission on resource type[QUERY_CONTEXT] name[auth_test_ctx]"
      + " in authorizer[" + BASIC_AUTHORIZER + "]. Ask your administrator to grant this permission to you or your roles.";

  private HttpClient druid99;
  private HttpClient sysTableUser;
  private HttpClient sysTableWithStateUser;
  private HttpClient stateWithoutSysTableUser;

  @Override
  protected EmbeddedResource getAuthResource()
  {
    return new EmbeddedBasicAuthResource();
  }

  @Test
  public void test_druid99User_hasNodeAccess()
  {
    checkNodeAccess(druid99);
  }

  /**
   * With {@code druid.auth.authorizeSystemTablesDirectly}, a native {@code sys.server_properties} query needs both
   * SYSTEM_TABLE READ on the table and STATE READ, which the table's row authorizer requires, on the Broker, the
   * Router, the Coordinator and the Overlord.
   */
  @Test
  public void test_nativeSystemTableQuery_requiresSystemTableAndStateRead()
  {
    assertNativeSystemTableQueryStatus(sysTableWithStateUser, HttpResponseStatus.OK);
    assertNativeSystemTableQueryStatus(sysTableUser, HttpResponseStatus.FORBIDDEN);
    assertNativeSystemTableQueryStatus(stateWithoutSysTableUser, HttpResponseStatus.FORBIDDEN);
  }

  /**
   * With {@code druid.auth.authorizeSystemTablesDirectly}, a SQL query on {@code sys.server_properties} that uses the
   * Druid engine reads the rows of every service: the Broker's node queries, sent with the escalated identity, are
   * authorized on each of them. The caller still needs STATE READ, and SYSTEM_TABLE READ on the table, without which
   * the table isn't visible to the caller at all.
   */
  @Test
  public void test_sqlOnSystemTableWithDruidEngine_gathersFromEveryServiceAndRequiresSystemTableAndStateRead()
  {
    final Map<String, Object> context =
        Map.of(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES.getName(), true);
    final String sql = "SELECT DISTINCT service_name FROM sys.server_properties ORDER BY service_name";

    final String plan = makeSQLQueryRequest(
        getHttpClient(User.ADMIN),
        "EXPLAIN PLAN FOR " + sql,
        context,
        HttpResponseStatus.OK
    ).getContent();
    Assertions.assertTrue(plan.contains("systemTable"), plan);

    final String services = makeSQLQueryRequest(sysTableWithStateUser, sql, context, HttpResponseStatus.OK)
        .getContent();
    for (final String service : List.of("broker", "coordinator", "historical", "indexer", "overlord", "router")) {
      Assertions.assertTrue(services.contains("druid/" + service), services);
    }

    makeSQLQueryRequest(sysTableUser, sql, context, HttpResponseStatus.FORBIDDEN);
    final String invisible =
        makeSQLQueryRequest(stateWithoutSysTableUser, sql, context, HttpResponseStatus.BAD_REQUEST).getContent();
    Assertions.assertTrue(invisible.contains("Object 'server_properties' not found within 'sys'"), invisible);
  }

  /**
   * {@code sys.grants} lists the permissions that the roles of the caller hold, and nothing of other users. With
   * {@code druid.auth.authorizeSystemTablesDirectly}, the table isn't visible without SYSTEM_TABLE READ on it.
   */
  @Test
  public void test_sysGrants_listsThePermissionsOfTheCaller()
  {
    final String sql = "SELECT authorizer, grantee, resource_type, resource_name, action FROM sys.grants"
                       + " ORDER BY resource_type, resource_name";

    final String grants = makeSQLQueryRequest(
        getHttpClient(User.DATASOURCE_WITH_STATE_USER),
        sql,
        HttpResponseStatus.OK
    ).getContent();
    final String rowPrefix = getAuthorizerName() + "," + User.DATASOURCE_WITH_STATE_USER.getName() + ",";
    Assertions.assertEquals(
        "authorizer,grantee,resource_type,resource_name,action\n"
        + rowPrefix + "DATASOURCE,auth_test,READ\n"
        + rowPrefix + "STATE,.*,READ\n"
        + rowPrefix + "SYSTEM_TABLE,.*,READ",
        grants.trim()
    );

    final String invisible =
        makeSQLQueryRequest(getHttpClient(User.DATASOURCE_ONLY_USER), sql, HttpResponseStatus.BAD_REQUEST)
            .getContent();
    Assertions.assertTrue(invisible.contains("Object 'grants' not found within 'sys'"), invisible);
  }

  /**
   * An administrator grants a permission with a GRANT statement, the user who has the role can then run a query that
   * was denied before, and after a REVOKE statement the query is denied again. The statements go from the Broker to
   * the Coordinator, which changes the role and propagates the change to the Broker.
   */
  @Test
  public void test_grantAndRevoke_allowAndDenyTheQueriesOfAUser()
  {
    final String user = "grantTestUser";
    final String role = user + "Role";
    final HttpClient userClient = createUserWithClient(
        user,
        List.of(new ResourceAction(new Resource(".*", ResourceType.SYSTEM_TABLE), Action.READ))
    );
    final HttpClient adminClient = getHttpClient(User.ADMIN);
    final String query = "SELECT COUNT(*) FROM auth_test";
    final String grantsQuery = "SELECT resource_type, resource_name, action FROM sys.grants"
                               + " WHERE resource_type = 'DATASOURCE'";
    final String grantsHeader = "resource_type,resource_name,action";

    // Before the grant, the user cannot read the datasource, and cannot grant the permission to their own role
    assertDatasourceIsHidden(userClient, query);
    Assertions.assertEquals(grantsHeader, queryCsv(userClient, grantsQuery));
    makeSQLQueryRequest(
        userClient,
        StringUtils.format("GRANT READ ON DATASOURCE 'auth_test' TO ROLE %s", role),
        HttpResponseStatus.FORBIDDEN
    );
    assertDatasourceIsHidden(userClient, query);

    // The administrator grants the permission, and the user can run the query
    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("GRANT READ ON DATASOURCE 'auth_test' TO ROLE %s", role),
        HttpResponseStatus.OK
    );
    awaitStatus(userClient, query, HttpResponseStatus.OK);
    Assertions.assertEquals(queryCsv(adminClient, query), queryCsv(userClient, query));
    Assertions.assertEquals(grantsHeader + "\nDATASOURCE,auth_test,READ", queryCsv(userClient, grantsQuery));

    // The administrator revokes the permission, and the query is denied again
    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("REVOKE READ ON DATASOURCE 'auth_test' FROM ROLE %s", role),
        HttpResponseStatus.OK
    );
    awaitStatus(userClient, query, HttpResponseStatus.BAD_REQUEST);
    assertDatasourceIsHidden(userClient, query);
    Assertions.assertEquals(grantsHeader, queryCsv(userClient, grantsQuery));

    // An error of the Coordinator reaches the administrator as an error of the statement
    final String invalid = makeSQLQueryRequest(
        adminClient,
        "GRANT READ ON DATASOURCE 'auth_test' TO ROLE noSuchRole",
        HttpResponseStatus.BAD_REQUEST
    ).getContent();
    Assertions.assertTrue(invalid.contains("Role [noSuchRole] does not exist."), invalid);
  }

  /**
   * An administrator makes a user known to the authorizer, creates a role, grants it a permission and gives it to
   * the user, all with statements, and the user can then run a query that was denied before. Taking the role from
   * the user, deleting the role, or deleting the user denies the query again.
   */
  @Test
  public void test_roleAndUserStatements_giveAndTakeTheAccessOfAUser()
  {
    final String user = "roleTestUser";
    final String role = "roleTestRole";
    postAsAdmin(null, "/authentication/db/basic/users/%s", user);
    postAsAdmin(
        new BasicAuthenticatorCredentialUpdate("helloworld", 5000),
        "/authentication/db/basic/users/%s/credentials",
        user
    );
    final HttpClient userClient = new CredentialedHttpClient(new BasicCredentials(user, "helloworld"), httpClient);
    final HttpClient adminClient = getHttpClient(User.ADMIN);
    final String query = "SELECT COUNT(*) FROM auth_test";

    // The user can log in, but is not known to the authorizer, so cannot be given a role
    final String unknown = makeSQLQueryRequest(
        adminClient,
        StringUtils.format("GRANT ROLE admin TO USER %s", user),
        HttpResponseStatus.BAD_REQUEST
    ).getContent();
    Assertions.assertTrue(unknown.contains("User [" + user + "] does not exist."), unknown);
    makeSQLQueryRequest(adminClient, "CREATE USER " + user, HttpResponseStatus.OK);
    final String userExists =
        makeSQLQueryRequest(adminClient, "CREATE USER " + user, HttpResponseStatus.BAD_REQUEST).getContent();
    Assertions.assertTrue(userExists.contains("User [" + user + "] already exists."), userExists);

    // A user who may not change the security configuration cannot create a role or a user
    makeSQLQueryRequest(userClient, "CREATE ROLE " + role, HttpResponseStatus.FORBIDDEN);
    makeSQLQueryRequest(userClient, "CREATE USER someone", HttpResponseStatus.FORBIDDEN);

    // A role with the permission does not let the user run the query until the user has the role
    makeSQLQueryRequest(adminClient, "CREATE ROLE " + role, HttpResponseStatus.OK);
    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("GRANT READ ON DATASOURCE 'auth_test' TO ROLE %s", role),
        HttpResponseStatus.OK
    );
    assertDatasourceIsHidden(userClient, query);

    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("GRANT ROLE %s TO USER %s", role, user),
        HttpResponseStatus.OK
    );
    awaitStatus(userClient, query, HttpResponseStatus.OK);

    // The administrator can list what was set up, which the user cannot
    final String grantsHeader = "authorizer,grantee,resource_type,resource_name,action\n";
    Assertions.assertEquals(
        grantsHeader + getAuthorizerName() + "," + role + ",DATASOURCE,auth_test,READ",
        queryCsv(adminClient, "SHOW GRANTS FOR ROLE " + role)
    );
    Assertions.assertEquals(
        grantsHeader + getAuthorizerName() + "," + user + ",DATASOURCE,auth_test,READ",
        queryCsv(adminClient, "SHOW GRANTS FOR USER " + user)
    );
    final List<String> roles = List.of(queryCsv(adminClient, "SHOW ROLES").split("\n"));
    Assertions.assertEquals("role_name", roles.get(0));
    Assertions.assertTrue(roles.containsAll(List.of("admin", "druid_system", role)), roles.toString());
    final List<String> users = List.of(queryCsv(adminClient, "SHOW USERS").split("\n"));
    Assertions.assertEquals("user_name", users.get(0));
    Assertions.assertTrue(users.containsAll(List.of("admin", "druid_system", user)), users.toString());
    final String missing =
        makeSQLQueryRequest(adminClient, "SHOW GRANTS FOR ROLE noSuchRole", HttpResponseStatus.BAD_REQUEST)
            .getContent();
    Assertions.assertTrue(missing.contains("Role [noSuchRole] does not exist."), missing);
    for (final String sql : List.of(
        "SHOW ROLES",
        "SHOW USERS",
        "SHOW GRANTS FOR ROLE " + role,
        "SHOW GRANTS FOR USER " + user
    )) {
      makeSQLQueryRequest(userClient, sql, HttpResponseStatus.FORBIDDEN);
    }

    // Taking the role from the user denies the query again
    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("REVOKE ROLE %s FROM USER %s", role, user),
        HttpResponseStatus.OK
    );
    awaitStatus(userClient, query, HttpResponseStatus.BAD_REQUEST);
    assertDatasourceIsHidden(userClient, query);

    // So does deleting the role that the user has
    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("GRANT ROLE %s TO USER %s", role, user),
        HttpResponseStatus.OK
    );
    awaitStatus(userClient, query, HttpResponseStatus.OK);
    final String exists =
        makeSQLQueryRequest(adminClient, "CREATE ROLE " + role, HttpResponseStatus.BAD_REQUEST).getContent();
    Assertions.assertTrue(exists.contains("Role [" + role + "] already exists."), exists);
    makeSQLQueryRequest(adminClient, "DROP ROLE " + role, HttpResponseStatus.OK);
    awaitStatus(userClient, query, HttpResponseStatus.BAD_REQUEST);
    assertDatasourceIsHidden(userClient, query);

    // And deleting the user from the authorizer, after which the user has none of the roles
    makeSQLQueryRequest(
        adminClient,
        StringUtils.format("GRANT ROLE admin TO USER %s", user),
        HttpResponseStatus.OK
    );
    awaitStatus(userClient, query, HttpResponseStatus.OK);
    makeSQLQueryRequest(adminClient, "DROP USER " + user, HttpResponseStatus.OK);
    awaitStatus(userClient, query, HttpResponseStatus.BAD_REQUEST);
    assertDatasourceIsHidden(userClient, query);
  }

  /**
   * Asserts that the query fails as it does for a datasource that does not exist, which is how the Broker denies a
   * SQL query on a datasource that the user may not read.
   */
  private void assertDatasourceIsHidden(final HttpClient client, final String sql)
  {
    final String error = makeSQLQueryRequest(client, sql, HttpResponseStatus.BAD_REQUEST).getContent();
    Assertions.assertTrue(error.contains("Object 'auth_test' not found"), error);
  }

  private String queryCsv(final HttpClient client, final String sql)
  {
    return makeSQLQueryRequest(client, sql, HttpResponseStatus.OK).getContent().trim();
  }

  /**
   * Waits until a query gets the given status, which is when the Broker has the change of permissions that the
   * Coordinator propagates to it.
   */
  private void awaitStatus(final HttpClient client, final String sql, final HttpResponseStatus expected)
  {
    for (int attempt = 0; attempt < 100; attempt++) {
      try {
        makeSQLQueryRequest(client, sql, expected);
        return;
      }
      catch (RuntimeException e) {
        // Not yet the expected status
      }
      try {
        Thread.sleep(100);
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
    // Fails with the status and content of the response
    makeSQLQueryRequest(client, sql, expected);
  }

  @Override
  protected void setupDatasourceOnlyUser()
  {
    createUserAndRoleWithPermissions(
        "datasourceOnlyUser",
        "helloworld",
        "datasourceOnlyRole",
        DATASOURCE_ONLY_PERMISSIONS
    );
  }

  @Override
  protected void setupDatasourceAndContextParamsUser()
  {
    createUserAndRoleWithPermissions(
        "datasourceAndContextParamsUser",
        "helloworld",
        "datasourceAndContextParamsRole",
        DATASOURCE_QUERY_CONTEXT_PERMISSIONS
    );
  }

  @Override
  protected void setupDatasourceAndSysTableUser()
  {
    createUserAndRoleWithPermissions(
        "datasourceAndSysUser",
        "helloworld",
        "datasourceAndSysRole",
        DATASOURCE_SYS_PERMISSIONS
    );
  }

  @Override
  protected void setupDatasourceAndSysAndStateUser()
  {
    createUserAndRoleWithPermissions(
        "datasourceWithStateUser",
        "helloworld",
        "datasourceWithStateRole",
        DATASOURCE_SYS_STATE_PERMISSIONS
    );
  }

  @Override
  protected void setupSysTableAndStateOnlyUser()
  {
    createUserAndRoleWithPermissions(
        "stateOnlyUser",
        "helloworld",
        "stateOnlyRole",
        STATE_ONLY_PERMISSIONS
    );
  }

  @Override
  protected void setupTestSpecificHttpClients()
  {
    // create a new user+role that can read /status
    createUserAndRoleWithPermissions(
        "druid",
        "helloworld",
        "druidrole",
        STATE_ONLY_PERMISSIONS
    );

    // create 100 users
    for (int i = 0; i < 100; i++) {
      final String username = "druid" + i;
      postAsAdmin(null, "/authentication/db/basic/users/%s", username);
      postAsAdmin(null, "/authorization/db/basic/users/%s", username);
    }

    // setup the last of 100 users and check that it works
    postAsAdmin(
        new BasicAuthenticatorCredentialUpdate("helloworld", 5000),
        "/authentication/db/basic/users/druid99/credentials"
    );
    postAsAdmin(null, "/authorization/db/basic/users/druid99/roles/druidrole");

    druid99 = new CredentialedHttpClient(
        new BasicCredentials("druid99", "helloworld"),
        httpClient
    );

    final ResourceAction readServerPropertiesTable =
        new ResourceAction(new Resource("server_properties", ResourceType.SYSTEM_TABLE), Action.READ);
    final ResourceAction readState = new ResourceAction(new Resource(".*", ResourceType.STATE), Action.READ);
    // The Router sets queryId on native queries it forwards, and this cluster authorizes query context keys.
    final ResourceAction writeQueryId = new ResourceAction(
        new Resource(QueryContextParameters.QUERY_ID.getName(), ResourceType.QUERY_CONTEXT),
        Action.WRITE
    );
    // SQL queries on system tables set useDruidEngineForSystemTables to use the Druid engine.
    final ResourceAction writeUseDruidEngine = new ResourceAction(
        new Resource(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES.getName(), ResourceType.QUERY_CONTEXT),
        Action.WRITE
    );
    sysTableUser = createUserWithClient(
        "sysTableUser",
        List.of(readServerPropertiesTable, writeQueryId, writeUseDruidEngine)
    );
    sysTableWithStateUser = createUserWithClient(
        "sysTableWithStateUser",
        List.of(readServerPropertiesTable, readState, writeQueryId, writeUseDruidEngine)
    );
    stateWithoutSysTableUser = createUserWithClient(
        "stateWithoutSysTableUser",
        List.of(readState, writeQueryId, writeUseDruidEngine)
    );
  }

  @Override
  protected String getAuthenticatorName()
  {
    return BASIC_AUTHENTICATOR;
  }

  @Override
  protected String getAuthorizerName()
  {
    return BASIC_AUTHORIZER;
  }

  @Override
  protected String getExpectedAvaticaAuthError()
  {
    return EXPECTED_AVATICA_AUTH_ERROR;
  }

  @Override
  protected String getExpectedAvaticaAuthzError()
  {
    return EXPECTED_AVATICA_AUTHZ_ERROR;
  }

  @Override
  protected Properties getAvaticaConnectionPropertiesForInvalidAdmin()
  {
    Properties connectionProperties = new Properties();
    connectionProperties.setProperty("user", "admin");
    connectionProperties.setProperty("password", "invalid_password");
    return connectionProperties;
  }

  @Override
  protected Properties getAvaticaConnectionPropertiesForUser(User user)
  {
    Properties connectionProperties = new Properties();
    connectionProperties.setProperty("user", user.getName());
    connectionProperties.setProperty("password", user.getPassword());
    return connectionProperties;
  }

  private HttpClient createUserWithClient(final String user, final List<ResourceAction> permissions)
  {
    createUserAndRoleWithPermissions(user, "helloworld", user + "Role", permissions);
    return new CredentialedHttpClient(new BasicCredentials(user, "helloworld"), httpClient);
  }

  private void createUserAndRoleWithPermissions(
      String user,
      String password,
      String role,
      List<ResourceAction> permissions
  )
  {
    EmbeddedBasicAuthResource.createUserWithPermissions(
        getHttpClient(User.ADMIN),
        getCoordinator(),
        user,
        password,
        role,
        permissions
    );
  }

  private void postAsAdmin(
      Object payload,
      String pathFormat,
      Object... pathParams
  )
  {
    HttpClient adminClient = getHttpClient(User.ADMIN);
    String url = getBaseUrl() + StringUtils.format(pathFormat, pathParams);
    HttpUtil.makeRequest(adminClient, HttpMethod.POST, url, payload, HttpResponseStatus.OK);
  }

  private String getBaseUrl()
  {
    return getCoordinatorUrl() + "/druid-ext/basic-security";
  }
}
