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

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.security.basic.BasicAuthDBConfig;
import org.apache.druid.security.basic.BasicAuthUtils;
import org.apache.druid.security.basic.authorization.db.cache.BasicAuthorizerCacheManager;
import org.apache.druid.security.basic.authorization.entity.BasicAuthorizerPermission;
import org.apache.druid.security.basic.authorization.entity.BasicAuthorizerRole;
import org.apache.druid.security.basic.authorization.entity.BasicAuthorizerUser;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@JsonTypeName("basic")
public class BasicRoleBasedAuthorizer implements Authorizer
{
  private final String name;
  private final BasicAuthDBConfig dbConfig;
  private final RoleProvider roleProvider;
  @Nullable
  private final BasicAuthorizerCacheManager cacheManager;
  @Nullable
  private final BasicAuthorizerPermissionClient permissionClient;

  /**
   * Creates an authorizer that cannot change the permissions of roles, see {@link #grant} and {@link #revoke}.
   */
  public BasicRoleBasedAuthorizer(
      BasicAuthorizerCacheManager cacheManager,
      String name,
      String initialAdminUser,
      String initialAdminRole,
      String initialAdminGroupMapping,
      Boolean enableCacheNotifications,
      Long cacheNotificationTimeout,
      RoleProvider roleProvider
  )
  {
    this(
        cacheManager,
        null,
        name,
        initialAdminUser,
        initialAdminRole,
        initialAdminGroupMapping,
        enableCacheNotifications,
        cacheNotificationTimeout,
        roleProvider
    );
  }

  @JsonCreator
  public BasicRoleBasedAuthorizer(
      @JacksonInject BasicAuthorizerCacheManager cacheManager,
      @JacksonInject @Nullable BasicAuthorizerPermissionClient permissionClient,
      @JsonProperty("name") String name,
      @JsonProperty("initialAdminUser") String initialAdminUser,
      @JsonProperty("initialAdminRole") String initialAdminRole,
      @JsonProperty("initialAdminGroupMapping") String initialAdminGroupMapping,
      @JsonProperty("enableCacheNotifications") Boolean enableCacheNotifications,
      @JsonProperty("cacheNotificationTimeout") Long cacheNotificationTimeout,
      @JsonProperty("roleProvider") RoleProvider roleProvider
  )
  {
    this.name = name;
    this.permissionClient = permissionClient;
    this.cacheManager = cacheManager;
    this.dbConfig = new BasicAuthDBConfig(
        null,
        null,
        initialAdminUser,
        initialAdminRole,
        initialAdminGroupMapping,
        enableCacheNotifications == null ? true : enableCacheNotifications,
        cacheNotificationTimeout == null ? BasicAuthDBConfig.DEFAULT_CACHE_NOTIFY_TIMEOUT_MS : cacheNotificationTimeout,
        0
    );
    if (roleProvider == null) {
      this.roleProvider = new MetadataStoreRoleProvider(cacheManager);
    } else {
      this.roleProvider = roleProvider;
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public Access authorize(AuthenticationResult authenticationResult, Resource resource, Action action)
  {
    if (authenticationResult == null) {
      throw new IAE("authenticationResult is null where it should never be.");
    }

    Set<String> roleNames = new HashSet<>(roleProvider.getRoles(name, authenticationResult));
    Map<String, BasicAuthorizerRole> roleMap = roleProvider.getRoleMap(name);

    if (roleNames.isEmpty()) {
      return new Access(false);
    }
    if (roleMap == null) {
      throw new IAE("Could not load roleMap for authorizer [%s]", name);
    }

    for (String roleName : roleNames) {
      BasicAuthorizerRole role = roleMap.get(roleName);
      if (role != null) {
        for (BasicAuthorizerPermission permission : role.getPermissions()) {
          if (permissionCheck(resource, action, permission)) {
            return new Access(true);
          }
        }
      }
    }

    return new Access(false);
  }

  /**
   * Lists the permissions of the roles of the identity, the same roles that {@link #authorize} checks. The resource
   * name of a grant is the regular expression of the permission, which must match the whole name of a resource.
   */
  @Override
  public Optional<List<Grant>> listGrants(AuthenticationResult authenticationResult)
  {
    if (authenticationResult == null) {
      throw new IAE("authenticationResult is null where it should never be.");
    }

    // Sorted, so that the grants are listed in the same order every time
    final Set<String> roleNames = new TreeSet<>(roleProvider.getRoles(name, authenticationResult));
    if (roleNames.isEmpty()) {
      return Optional.of(List.of());
    }

    return Optional.of(grantsOfRoles(roleNames, roleMap()));
  }

  /**
   * Lists the roles, sorted by name. This and the other methods that list roles, users and their permissions read
   * the copy that the Coordinator keeps up to date on this service, which is what this service enforces. A change
   * shows once it is in effect here.
   */
  @Override
  public Optional<List<String>> listRoles(AuthenticationResult requester)
  {
    return Optional.of(List.copyOf(new TreeSet<>(roleMap().keySet())));
  }

  /**
   * Lists the users who were added to this authorizer, sorted by name. Users who get their roles only through the
   * mapping of an LDAP group are not among them.
   */
  @Override
  public Optional<List<String>> listUsers(AuthenticationResult requester)
  {
    return Optional.of(List.copyOf(new TreeSet<>(userMap().keySet())));
  }

  @Override
  public Optional<List<Grant>> listGrantsOfRole(AuthenticationResult requester, String roleName)
  {
    final Map<String, BasicAuthorizerRole> roleMap = roleMap();
    if (!roleMap.containsKey(roleName)) {
      throw InvalidInput.exception("Role [%s] does not exist.", roleName);
    }
    return Optional.of(grantsOfRoles(Set.of(roleName), roleMap));
  }

  /**
   * Lists the permissions of the roles that the user was given. Roles that a user gets through the mapping of an
   * LDAP group are not included, because the groups of a user are known only when the user logs in. For the same
   * reason, a user who has roles only through such mappings is not known here.
   */
  @Override
  public Optional<List<Grant>> listGrantsOfUser(AuthenticationResult requester, String userName)
  {
    final BasicAuthorizerUser user = userMap().get(userName);
    if (user == null) {
      throw InvalidInput.exception("User [%s] is not known to authorizer [%s].", userName, name);
    }
    // Sorted, so that the grants are listed in the same order every time
    return Optional.of(grantsOfRoles(new TreeSet<>(user.getRoles()), roleMap()));
  }

  private Map<String, BasicAuthorizerRole> roleMap()
  {
    final Map<String, BasicAuthorizerRole> roleMap = roleProvider.getRoleMap(name);
    if (roleMap == null) {
      throw new IAE("Could not load roleMap for authorizer [%s]", name);
    }
    return roleMap;
  }

  private Map<String, BasicAuthorizerUser> userMap()
  {
    final Map<String, BasicAuthorizerUser> userMap = cacheManager == null ? null : cacheManager.getUserMap(name);
    if (userMap == null) {
      throw new IAE("Could not load userMap for authorizer [%s]", name);
    }
    return userMap;
  }

  /**
   * Returns the permissions of roles as grants, each once. A role that is not in the map has none.
   */
  private static List<Grant> grantsOfRoles(
      final Set<String> roleNames,
      final Map<String, BasicAuthorizerRole> roleMap
  )
  {
    // A set, because several roles can hold the same permission
    final Set<Grant> grants = new LinkedHashSet<>();
    for (final String roleName : roleNames) {
      final BasicAuthorizerRole role = roleMap.get(roleName);
      if (role != null) {
        for (final BasicAuthorizerPermission permission : role.getPermissions()) {
          final ResourceAction resourceAction = permission.getResourceAction();
          grants.add(
              new Grant(
                  resourceAction.getResource().getType(),
                  permission.getResourceNamePattern().pattern(),
                  resourceAction.getAction()
              )
          );
        }
      }
    }
    return List.copyOf(grants);
  }

  /**
   * Adds permissions to a role by calling the Coordinator, which owns the roles. The resource name of a grant is a
   * regular expression that must match the whole name of a resource. The permissions are in effect on this service
   * once the Coordinator has propagated the change to it.
   */
  @Override
  public void grant(AuthenticationResult grantor, String roleName, List<Grant> grants)
  {
    permissionClient().grant(name, roleName, toResourceActions(grants), grantor.getIdentity());
  }

  /**
   * Removes permissions from a role by calling the Coordinator. A permission is removed if its resource type,
   * resource name and action are equal to those of a grant: the resource name is not matched as a pattern.
   */
  @Override
  public void revoke(AuthenticationResult grantor, String roleName, List<Grant> grants)
  {
    permissionClient().revoke(name, roleName, toResourceActions(grants), grantor.getIdentity());
  }

  /**
   * Creates a role by calling the Coordinator. Like the other changes of roles, it is in effect on this service once
   * the Coordinator has propagated it.
   */
  @Override
  public void createRole(AuthenticationResult grantor, String roleName)
  {
    permissionClient().createRole(name, roleName, grantor.getIdentity());
  }

  /**
   * Deletes a role by calling the Coordinator. The roles that the authorizer sets up for the administrator and for
   * the services are kept, see {@link #rejectBuiltIn}.
   */
  @Override
  public void dropRole(AuthenticationResult grantor, String roleName)
  {
    rejectBuiltIn("role", roleName);
    permissionClient().dropRole(name, roleName, grantor.getIdentity());
  }

  /**
   * Gives a role to a user by calling the Coordinator. The user must be known to this authorizer.
   */
  @Override
  public void grantRole(AuthenticationResult grantor, String roleName, String userName)
  {
    permissionClient().grantRole(name, roleName, userName, grantor.getIdentity());
  }

  /**
   * Takes a role from a user by calling the Coordinator. The administrator and the services keep the roles that the
   * authorizer sets up for them, see {@link #rejectBuiltIn}.
   */
  @Override
  public void revokeRole(AuthenticationResult grantor, String roleName, String userName)
  {
    if (roleName.equals(userName)) {
      rejectBuiltIn("role of user", roleName);
    }
    permissionClient().revokeRole(name, roleName, userName, grantor.getIdentity());
  }

  /**
   * Rejects a statement that would take away what the authorizer sets up when it starts: the administrator and
   * the internal user of the services, each with a role of the same name. Without the internal role, the services
   * cannot talk to each other, which includes the calls that statements make, so that no statement could undo it.
   * The API of the authorizer has no such guard, and remains the way to do this on purpose.
   */
  private static void rejectBuiltIn(final String what, final String builtInName)
  {
    if (BasicAuthUtils.ADMIN_NAME.equals(builtInName) || BasicAuthUtils.INTERNAL_USER_NAME.equals(builtInName)) {
      throw InvalidInput.exception(
          "The built-in %s [%s] cannot be removed with a statement. Use the API of the authorizer",
          what,
          builtInName
      );
    }
  }

  /**
   * Makes a user known to this authorizer by calling the Coordinator. It does not create the user of an
   * authenticator, which holds the password.
   */
  @Override
  public void createUser(AuthenticationResult grantor, String userName)
  {
    permissionClient().createUser(name, userName, grantor.getIdentity());
  }

  /**
   * Removes a user from this authorizer by calling the Coordinator. The administrator and the internal user of the
   * services are kept, see {@link #rejectBuiltIn}.
   */
  @Override
  public void dropUser(AuthenticationResult grantor, String userName)
  {
    rejectBuiltIn("user", userName);
    permissionClient().dropUser(name, userName, grantor.getIdentity());
  }

  private BasicAuthorizerPermissionClient permissionClient()
  {
    if (permissionClient == null) {
      throw new UnsupportedOperationException("No client to change permissions");
    }
    return permissionClient;
  }

  private static List<ResourceAction> toResourceActions(List<Grant> grants)
  {
    final List<ResourceAction> resourceActions = new ArrayList<>();
    for (final Grant grant : grants) {
      resourceActions.add(
          new ResourceAction(new Resource(grant.resourceName(), grant.resourceType()), grant.action())
      );
    }
    return resourceActions;
  }

  private boolean permissionCheck(Resource resource, Action action, BasicAuthorizerPermission permission)
  {
    if (action != permission.getResourceAction().getAction()) {
      return false;
    }

    Resource permissionResource = permission.getResourceAction().getResource();
    if (!Objects.equals(permissionResource.getType(), resource.getType())) {
      return false;
    }

    Pattern resourceNamePattern = permission.getResourceNamePattern();
    Matcher resourceNameMatcher = resourceNamePattern.matcher(resource.getName());
    return resourceNameMatcher.matches();
  }

  public BasicAuthDBConfig getDbConfig()
  {
    return dbConfig;
  }
}
