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
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.error.DruidException;
import org.apache.druid.metadata.JUnit5TestDerbyConnector;
import org.apache.druid.metadata.MetadataStorageTablesConfig;
import org.apache.druid.metadata.TestDerbyConnector;
import org.apache.druid.security.basic.BasicAuthCommonCacheConfig;
import org.apache.druid.security.basic.BasicAuthUtils;
import org.apache.druid.security.basic.authorization.BasicRoleBasedAuthorizer;
import org.apache.druid.security.basic.authorization.LDAPRoleProvider;
import org.apache.druid.security.basic.authorization.MetadataStoreRoleProvider;
import org.apache.druid.security.basic.authorization.db.cache.MetadataStoragePollingBasicAuthorizerCacheManager;
import org.apache.druid.security.basic.authorization.db.updater.CoordinatorBasicAuthorizerMetadataStorageUpdater;
import org.apache.druid.security.basic.authorization.entity.BasicAuthorizerGroupMapping;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.naming.directory.BasicAttribute;
import javax.naming.directory.BasicAttributes;
import javax.naming.directory.SearchResult;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class BasicRoleBasedAuthorizerTest
{
  private static final String DB_AUTHORIZER_NAME = "metadata";
  private static final String LDAP_AUTHORIZER_NAME = "ldap";

  @RegisterExtension
  public static final JUnit5TestDerbyConnector DERBY_CONNECTOR_RULE = new JUnit5TestDerbyConnector();

  private BasicRoleBasedAuthorizer authorizer;
  private BasicRoleBasedAuthorizer ldapAuthorizer;

  private CoordinatorBasicAuthorizerMetadataStorageUpdater updater;
  private String[] groupFilters = {
      "*,OU=Druid,OU=Application,OU=Groupings,DC=corp,DC=apache,DC=org",
      "*,OU=Platform,OU=Groupings,DC=corp,DC=apache,DC=org"
  };

  private SearchResult userSearchResult;
  private SearchResult adminSearchResult;

  @BeforeEach
  public void setUp()
  {
    TestDerbyConnector connector = DERBY_CONNECTOR_RULE.getConnector();
    MetadataStorageTablesConfig tablesConfig = DERBY_CONNECTOR_RULE.metadataTablesConfigSupplier().get();
    connector.createConfigTable();

    BasicAttributes userAttrs = new BasicAttributes(true);
    userAttrs.put(new BasicAttribute("sAMAccountName", "druiduser"));
    userAttrs.put(new BasicAttribute("memberOf", "CN=user,OU=Druid,OU=Application,OU=Groupings,DC=corp,DC=apache,DC=org"));

    BasicAttributes adminAttrs = new BasicAttributes(true);
    adminAttrs.put(new BasicAttribute("sAMAccountName", "druidadmin"));
    adminAttrs.put(new BasicAttribute("memberOf", "CN=admin,OU=Platform,OU=Groupings,DC=corp,DC=apache,DC=org"));

    userSearchResult = new SearchResult("CN=1234,OU=Employees,OU=People", null, userAttrs);
    adminSearchResult = new SearchResult("CN=9876,OU=Employees,OU=People", null, adminAttrs);

    updater = new CoordinatorBasicAuthorizerMetadataStorageUpdater(
        new AuthorizerMapper(
            ImmutableMap.of(
                DB_AUTHORIZER_NAME,
                new BasicRoleBasedAuthorizer(
                    null,
                    DB_AUTHORIZER_NAME,
                    null,
                    null,
                    null, null,
                    null,
                    new MetadataStoreRoleProvider(null)
                ),
                LDAP_AUTHORIZER_NAME,
                new BasicRoleBasedAuthorizer(
                    null,
                    LDAP_AUTHORIZER_NAME,
                    null,
                    null,
                    null, null,
                    null,
                    new LDAPRoleProvider(null, groupFilters)
                )
            )
        ),
        connector,
        tablesConfig,
        new BasicAuthCommonCacheConfig(null, null, null, null),
        new ObjectMapper(new SmileFactory()),
        new NoopBasicAuthorizerCacheNotifier(),
        null
    );

    updater.start();

    authorizer = new BasicRoleBasedAuthorizer(
        null,
        DB_AUTHORIZER_NAME,
        null,
        null,
        null, null,
        null,
        new MetadataStoreRoleProvider(new MetadataStoragePollingBasicAuthorizerCacheManager(updater))
    );

    ldapAuthorizer = new BasicRoleBasedAuthorizer(
        null,
        LDAP_AUTHORIZER_NAME,
        null,
        null,
        null, null,
        null,
        new LDAPRoleProvider(new MetadataStoragePollingBasicAuthorizerCacheManager(updater), groupFilters)
    );
  }

  @AfterEach
  public void tearDown()
  {
  }

  @Test
  public void testAuth()
  {
    updater.createUser(DB_AUTHORIZER_NAME, "druid");
    updater.createRole(DB_AUTHORIZER_NAME, "druidRole");
    updater.assignUserRole(DB_AUTHORIZER_NAME, "druid", "druidRole");

    List<ResourceAction> permissions = Collections.singletonList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.WRITE)
    );

    updater.setPermissions(DB_AUTHORIZER_NAME, "druidRole", permissions);

    AuthenticationResult authenticationResult = new AuthenticationResult("druid", "druid", null, null);

    Access access = authorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertTrue(access.isAllowed());

    access = authorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());
  }

  @Test
  public void testAuthGroupMapping()
  {
    BasicAuthorizerGroupMapping groupMapping = new BasicAuthorizerGroupMapping("druidGroupMapping", "CN=admin,OU=Platform,OU=Groupings,DC=corp,DC=apache,DC=org", null);
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, groupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "druidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "druidGroupMapping", "druidRole");

    List<ResourceAction> permissions = Collections.singletonList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.WRITE)
    );

    updater.setPermissions(LDAP_AUTHORIZER_NAME, "druidRole", permissions);

    Map<String, Object> contexMap = new HashMap<>();
    contexMap.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, adminSearchResult);

    AuthenticationResult authenticationResult = new AuthenticationResult("druidadmin", "druid", null, contexMap);

    Access access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());
  }
  @Test
  public void testAuthGroupMappingPatternRightMask()
  {
    //Admin
    BasicAuthorizerGroupMapping adminGrroupMapping = new BasicAuthorizerGroupMapping("adminGrroupMapping", "CN=admin,*", null);
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, adminGrroupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "adminDruidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "adminGrroupMapping", "adminDruidRole");
    List<ResourceAction> adminPermissions = Arrays.asList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.WRITE),
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.READ)
    );
    updater.setPermissions(LDAP_AUTHORIZER_NAME, "adminDruidRole", adminPermissions);

    //User
    BasicAuthorizerGroupMapping userGrroupMapping = new BasicAuthorizerGroupMapping("userGrroupMapping", "CN=user,*", null);
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, userGrroupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "userDruidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "userGrroupMapping", "userDruidRole");

    List<ResourceAction> userPermissions = Collections.singletonList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.READ)
    );

    updater.setPermissions(LDAP_AUTHORIZER_NAME, "userDruidRole", userPermissions);

    Map<String, Object> contexMap = new HashMap<>();

    contexMap.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, adminSearchResult);
    AuthenticationResult authenticationResult = new AuthenticationResult("druidadmin", "druid", null, contexMap);

    Access access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());

    contexMap = new HashMap<>();
    contexMap.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, userSearchResult);
    authenticationResult = new AuthenticationResult("druiduser", "druid", null, contexMap);

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertFalse(access.isAllowed());
  }

  @Test
  public void testAuthGroupMappingPatternLeftMask()
  {
    //Admin
    BasicAuthorizerGroupMapping adminGrroupMapping = new BasicAuthorizerGroupMapping("adminGrroupMapping", "*,CN=admin,OU=Platform,OU=Groupings,DC=corp,DC=apache,DC=org", null);
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, adminGrroupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "adminDruidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "adminGrroupMapping", "adminDruidRole");
    List<ResourceAction> adminPermissions = Arrays.asList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.WRITE),
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.READ)
    );
    updater.setPermissions(LDAP_AUTHORIZER_NAME, "adminDruidRole", adminPermissions);

    //User
    BasicAuthorizerGroupMapping userGrroupMapping = new BasicAuthorizerGroupMapping("userGrroupMapping", "*,CN=user,OU=Druid,OU=Application,OU=Groupings,DC=corp,DC=apache,DC=org", null);
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, userGrroupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "userDruidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "userGrroupMapping", "userDruidRole");

    List<ResourceAction> userPermissions = Collections.singletonList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.READ)
    );

    updater.setPermissions(LDAP_AUTHORIZER_NAME, "userDruidRole", userPermissions);

    Map<String, Object> contexMap = new HashMap<>();

    contexMap.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, adminSearchResult);
    AuthenticationResult authenticationResult = new AuthenticationResult("druidadmin", "druid", null, contexMap);

    Access access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());

    contexMap = new HashMap<>();
    contexMap.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, userSearchResult);
    authenticationResult = new AuthenticationResult("druiduser", "druid", null, contexMap);

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertTrue(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertFalse(access.isAllowed());
  }

  @Test
  public void testAuthMissingGroupMapping()
  {
    BasicAuthorizerGroupMapping groupMapping = new BasicAuthorizerGroupMapping("druidGroupMapping", "CN=unknown,*", null);
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, groupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "druidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "druidGroupMapping", "druidRole");

    List<ResourceAction> permissions = Arrays.asList(
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.WRITE),
        new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.READ)
    );

    updater.setPermissions(LDAP_AUTHORIZER_NAME, "druidRole", permissions);

    Map<String, Object> contexMap = new HashMap<>();
    contexMap.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, userSearchResult);

    AuthenticationResult authenticationResult = new AuthenticationResult("druiduser", "druid", null, contexMap);

    Access access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("testResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertFalse(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.WRITE
    );
    Assertions.assertFalse(access.isAllowed());

    access = ldapAuthorizer.authorize(
        authenticationResult,
        new Resource("wrongResource", ResourceType.DATASOURCE),
        Action.READ
    );
    Assertions.assertFalse(access.isAllowed());
  }

  @Test
  public void testListGrants()
  {
    updater.createUser(DB_AUTHORIZER_NAME, "druid");
    updater.createRole(DB_AUTHORIZER_NAME, "analyst");
    updater.createRole(DB_AUTHORIZER_NAME, "ingest");
    updater.createRole(DB_AUTHORIZER_NAME, "unassigned");
    updater.assignUserRole(DB_AUTHORIZER_NAME, "druid", "analyst");
    updater.assignUserRole(DB_AUTHORIZER_NAME, "druid", "ingest");

    updater.setPermissions(
        DB_AUTHORIZER_NAME,
        "analyst",
        Arrays.asList(
            new ResourceAction(new Resource(".*", ResourceType.DATASOURCE), Action.READ),
            new ResourceAction(new Resource("STATE", ResourceType.STATE), Action.READ)
        )
    );
    updater.setPermissions(
        DB_AUTHORIZER_NAME,
        "ingest",
        Arrays.asList(
            // Also held through the analyst role, and listed once
            new ResourceAction(new Resource(".*", ResourceType.DATASOURCE), Action.READ),
            new ResourceAction(new Resource("kttm.*", ResourceType.DATASOURCE), Action.WRITE),
            new ResourceAction(new Resource("http", ResourceType.EXTERNAL), Action.READ)
        )
    );
    updater.setPermissions(
        DB_AUTHORIZER_NAME,
        "unassigned",
        Collections.singletonList(new ResourceAction(new Resource(".*", ResourceType.CONFIG), Action.WRITE))
    );

    Assertions.assertEquals(
        Optional.of(
            List.of(
                new Grant(ResourceType.DATASOURCE, ".*", Action.READ),
                new Grant(ResourceType.STATE, "STATE", Action.READ),
                new Grant(ResourceType.DATASOURCE, "kttm.*", Action.WRITE),
                new Grant(ResourceType.EXTERNAL, "http", Action.READ)
            )
        ),
        authorizer.listGrants(new AuthenticationResult("druid", "druid", null, null))
    );
  }

  @Test
  public void testListRolesUsersAndTheirGrants()
  {
    final BasicRoleBasedAuthorizer listingAuthorizer = new BasicRoleBasedAuthorizer(
        new MetadataStoragePollingBasicAuthorizerCacheManager(updater),
        DB_AUTHORIZER_NAME,
        null,
        null,
        null,
        null,
        null,
        null
    );
    final AuthenticationResult admin = new AuthenticationResult("admin", "druid", null, null);

    updater.createUser(DB_AUTHORIZER_NAME, "druid");
    updater.createUser(DB_AUTHORIZER_NAME, "noRoles");
    updater.createRole(DB_AUTHORIZER_NAME, "analyst");
    updater.createRole(DB_AUTHORIZER_NAME, "ingest");
    updater.createRole(DB_AUTHORIZER_NAME, "empty");
    updater.assignUserRole(DB_AUTHORIZER_NAME, "druid", "analyst");
    updater.assignUserRole(DB_AUTHORIZER_NAME, "druid", "ingest");
    final ResourceAction readAll = new ResourceAction(new Resource(".*", ResourceType.DATASOURCE), Action.READ);
    final ResourceAction writeKttm = new ResourceAction(new Resource("kttm.*", ResourceType.DATASOURCE), Action.WRITE);
    updater.setPermissions(DB_AUTHORIZER_NAME, "analyst", Collections.singletonList(readAll));
    // The permission to read is also held through the analyst role, and listed once for the user
    updater.setPermissions(DB_AUTHORIZER_NAME, "ingest", Arrays.asList(readAll, writeKttm));

    // Sorted, and with the roles and users that the authorizer sets up
    Assertions.assertEquals(
        Optional.of(List.of("admin", "analyst", "druid_system", "empty", "ingest")),
        listingAuthorizer.listRoles(admin)
    );
    Assertions.assertEquals(
        Optional.of(List.of("admin", "druid", "druid_system", "noRoles")),
        listingAuthorizer.listUsers(admin)
    );

    final Grant readAllGrant = new Grant(ResourceType.DATASOURCE, ".*", Action.READ);
    final Grant writeKttmGrant = new Grant(ResourceType.DATASOURCE, "kttm.*", Action.WRITE);
    Assertions.assertEquals(
        Optional.of(List.of(readAllGrant, writeKttmGrant)),
        listingAuthorizer.listGrantsOfRole(admin, "ingest")
    );
    Assertions.assertEquals(Optional.of(List.of()), listingAuthorizer.listGrantsOfRole(admin, "empty"));
    Assertions.assertEquals(
        Optional.of(List.of(readAllGrant, writeKttmGrant)),
        listingAuthorizer.listGrantsOfUser(admin, "druid")
    );
    Assertions.assertEquals(Optional.of(List.of()), listingAuthorizer.listGrantsOfUser(admin, "noRoles"));

    Assertions.assertEquals(
        "Role [missing] does not exist.",
        Assertions.assertThrows(DruidException.class, () -> listingAuthorizer.listGrantsOfRole(admin, "missing"))
                  .getMessage()
    );
    Assertions.assertEquals(
        "User [missing] is not known to authorizer [" + DB_AUTHORIZER_NAME + "].",
        Assertions.assertThrows(DruidException.class, () -> listingAuthorizer.listGrantsOfUser(admin, "missing"))
                  .getMessage()
    );
  }

  @Test
  public void testListGrantsOfUserWithoutRoles()
  {
    updater.createUser(DB_AUTHORIZER_NAME, "druid");

    Assertions.assertEquals(
        Optional.of(List.of()),
        authorizer.listGrants(new AuthenticationResult("druid", "druid", null, null))
    );
    Assertions.assertEquals(
        Optional.of(List.of()),
        authorizer.listGrants(new AuthenticationResult("unknownUser", "druid", null, null))
    );
  }

  @Test
  public void testListGrantsGroupMapping()
  {
    final BasicAuthorizerGroupMapping groupMapping = new BasicAuthorizerGroupMapping(
        "druidGroupMapping",
        "CN=admin,OU=Platform,OU=Groupings,DC=corp,DC=apache,DC=org",
        null
    );
    updater.createGroupMapping(LDAP_AUTHORIZER_NAME, groupMapping);
    updater.createRole(LDAP_AUTHORIZER_NAME, "druidRole");
    updater.assignGroupMappingRole(LDAP_AUTHORIZER_NAME, "druidGroupMapping", "druidRole");
    updater.setPermissions(
        LDAP_AUTHORIZER_NAME,
        "druidRole",
        Collections.singletonList(
            new ResourceAction(new Resource("testResource", ResourceType.DATASOURCE), Action.WRITE)
        )
    );

    final Map<String, Object> adminContext = new HashMap<>();
    adminContext.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, adminSearchResult);
    Assertions.assertEquals(
        Optional.of(List.of(new Grant(ResourceType.DATASOURCE, "testResource", Action.WRITE))),
        ldapAuthorizer.listGrants(new AuthenticationResult("druidadmin", "druid", null, adminContext))
    );

    final Map<String, Object> userContext = new HashMap<>();
    userContext.put(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY, userSearchResult);
    Assertions.assertEquals(
        Optional.of(List.of()),
        ldapAuthorizer.listGrants(new AuthenticationResult("druiduser", "druid", null, userContext))
    );
  }
}
