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

package org.apache.druid.sql.calcite.util;

import org.apache.druid.query.policy.NoRestrictionPolicy;
import org.apache.druid.query.policy.Policy;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceType;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

public class TestAuthorizer
{
  /**
   * Creates a simple authorizer that allows access based on the following rules:
   * <li>resources of type DATASOURCE with names containing "restricted" for read include a policy restriction</li>
   * <li>superuser has full access</li>
   * <li>resources with names containing "forbidden" are denied</li>
   * <li>resources of type DATASOURCE with names containing "readOnly" are denied for write actions</li>
   * <li>external resources are denied for read actions</li>
   * <li>resources of type DATASOURCE, VIEW, QUERY_CONTEXT, and EXTERNAL are allowed</li>
   * <li>if none of the roles above matches, deny access</li>
   */
  public static Authorizer simple(String superuserName, Policy defaultPolicy)
  {
    return new Authorizer()
    {
      @Override
      public Access authorize(AuthenticationResult authenticationResult, Resource resource, Action action)
      {
        return new TestAuthorizer(authenticationResult, resource, action)
            .defaultPolicyOnReadTable(defaultPolicy)
            .allowIfSuperuser(superuserName)
            .denyIfResourceNameHasKeyword("forbidden")
            .denyWriteIfResourceNameHasKeyword("readOnly")
            .denyExternalRead()
            .allowIfResourceTypeIs(Set.of(
                ResourceType.DATASOURCE,
                ResourceType.VIEW,
                ResourceType.QUERY_CONTEXT,
                ResourceType.EXTERNAL
            ))
            .access()
            .orElse(Access.DENIED);
      }

      /**
       * Lists the grants of the superuser, who has full access. The rules for other users are not patterns on
       * resource names, so their grants cannot be listed.
       */
      @Override
      public Optional<List<Grant>> listGrants(AuthenticationResult authenticationResult)
      {
        return superuserName.equals(authenticationResult.getIdentity())
               ? Optional.of(Grant.onAllResources(Action.values()))
               : Optional.empty();
      }

      @Override
      public Optional<List<String>> listRoles(AuthenticationResult requester)
      {
        return Optional.of(List.of("admin", "analyst"));
      }

      @Override
      public Optional<List<String>> listUsers(AuthenticationResult requester)
      {
        return Optional.of(List.of(superuserName, "alice"));
      }

      /**
       * Lists a permission that is named after the role and the user who asks, twice, unless the role is
       * {@link #UNSUPPORTED_ROLE}.
       */
      @Override
      public Optional<List<Grant>> listGrantsOfRole(AuthenticationResult requester, String roleName)
      {
        final Grant grant = new Grant(ResourceType.DATASOURCE, roleName + "_" + requester.getIdentity(), Action.READ);
        return UNSUPPORTED_ROLE.equals(roleName) ? Optional.empty() : Optional.of(List.of(grant, grant));
      }

      @Override
      public Optional<List<Grant>> listGrantsOfUser(AuthenticationResult requester, String userName)
      {
        return UNSUPPORTED_ROLE.equals(userName)
               ? Optional.empty()
               : Optional.of(List.of(new Grant(ResourceType.DATASOURCE, userName + "_.*", Action.WRITE)));
      }

      /**
       * Records the call, see {@link #GRANT_CALLS}, unless the role is {@link #UNSUPPORTED_ROLE}.
       */
      @Override
      public void grant(AuthenticationResult grantor, String roleName, List<Grant> grants)
      {
        if (UNSUPPORTED_ROLE.equals(roleName)) {
          throw new UnsupportedOperationException("grant");
        }
        GRANT_CALLS.add(new GrantCall(false, grantor.getIdentity(), roleName, grants));
      }

      @Override
      public void revoke(AuthenticationResult grantor, String roleName, List<Grant> grants)
      {
        if (UNSUPPORTED_ROLE.equals(roleName)) {
          throw new UnsupportedOperationException("revoke");
        }
        GRANT_CALLS.add(new GrantCall(true, grantor.getIdentity(), roleName, grants));
      }

      @Override
      public void createRole(AuthenticationResult grantor, String roleName)
      {
        recordRoleCall("createRole", grantor, roleName);
      }

      @Override
      public void dropRole(AuthenticationResult grantor, String roleName)
      {
        recordRoleCall("dropRole", grantor, roleName);
      }

      @Override
      public void grantRole(AuthenticationResult grantor, String roleName, String userName)
      {
        recordRoleCall("grantRole", grantor, roleName, userName);
      }

      @Override
      public void revokeRole(AuthenticationResult grantor, String roleName, String userName)
      {
        recordRoleCall("revokeRole", grantor, roleName, userName);
      }

      @Override
      public void createUser(AuthenticationResult grantor, String userName)
      {
        recordRoleCall("createUser", grantor, userName);
      }

      @Override
      public void dropUser(AuthenticationResult grantor, String userName)
      {
        recordRoleCall("dropUser", grantor, userName);
      }
    };
  }

  /**
   * Records a call in {@link #ROLE_CALLS}, unless it names {@link #UNSUPPORTED_ROLE}.
   */
  private static void recordRoleCall(String method, AuthenticationResult grantor, String... names)
  {
    if (List.of(names).contains(UNSUPPORTED_ROLE)) {
      throw new UnsupportedOperationException(method);
    }
    ROLE_CALLS.add(method + "(" + String.join(", ", names) + ") by " + grantor.getIdentity());
  }

  /**
   * The calls of the methods of {@link Authorizer} that create and delete roles and users and give roles to users, on the
   * authorizers made by {@link #simple}, for tests of the statements to check. A call is recorded as the name of the
   * method, its names and the user, such as {@code grantRole(analyst, alice) by superuser}. Such tests clear it before
   * each test.
   */
  public static final List<String> ROLE_CALLS = new CopyOnWriteArrayList<>();

  /**
   * A call of {@link Authorizer#grant} or {@link Authorizer#revoke} on an authorizer made by {@link #simple}.
   */
  public record GrantCall(boolean revoke, String grantor, String roleName, List<Grant> grants)
  {
  }

  /**
   * The calls of {@link Authorizer#grant} and {@link Authorizer#revoke} on the authorizers made by {@link #simple},
   * for tests of the GRANT and REVOKE statements to check. Such tests clear it before each test.
   */
  public static final List<GrantCall> GRANT_CALLS = new CopyOnWriteArrayList<>();

  /**
   * A role for which the authorizers made by {@link #simple} behave as an authorizer that does not support
   * changing roles.
   */
  public static final String UNSUPPORTED_ROLE = "unsupportedRole";

  AuthenticationResult authenticationResult;
  Resource resource;
  Action action;
  Optional<Access> access;

  String superuserName;
  Policy defaultPolicyRestriction;

  public TestAuthorizer(AuthenticationResult authenticationResult, Resource resource, Action action)
  {
    this.authenticationResult = authenticationResult;
    this.resource = resource;
    this.action = action;
    this.access = Optional.empty();
  }

  public TestAuthorizer defaultPolicyOnReadTable(Policy defaultPolicy)
  {
    this.defaultPolicyRestriction = defaultPolicy;
    return this;
  }

  public TestAuthorizer allowIfSuperuser(String superuserName)
  {
    this.superuserName = superuserName;
    if (access.isPresent()) {
      return this;
    }
    if (superuserName.equals(authenticationResult.getIdentity())) {
      access = Optional.of(allow(resource, action, authenticationResult.getIdentity()));
    }
    return this;
  }

  public TestAuthorizer denyIfResourceNameHasKeyword(String keyword)
  {
    if (access.isPresent()) {
      return this;
    }
    if (resource.getName().contains(keyword)) {
      access = Optional.of(Access.DENIED);
    }
    return this;
  }

  public TestAuthorizer denyWriteIfResourceNameHasKeyword(String keyword)
  {
    if (access.isPresent()) {
      return this;
    }
    if (Action.WRITE.equals(action) && resource.getName().contains(keyword)) {
      access = Optional.of(Access.DENIED);
    }
    return this;
  }

  public TestAuthorizer denyExternalRead()
  {
    if (access.isPresent()) {
      return this;
    }
    if (ResourceType.EXTERNAL.equals(resource.getType()) && Action.READ.equals(action)) {
      access = Optional.of(Access.DENIED);
    }
    return this;
  }

  public TestAuthorizer allowIfResourceTypeIs(Set<String> resourceTypes)
  {
    if (access.isPresent()) {
      return this;
    }
    if (resourceTypes.contains(resource.getType())) {
      access = Optional.of(allow(resource, action, authenticationResult.getIdentity()));
    }
    return this;
  }

  public TestAuthorizer allowResourceAccessForUsers(String resourceType, Action resourceAction, Set<String> users)
  {
    if (access.isPresent()) {
      return this;
    }
    if (resource.getType().equals(resourceType)
        && action.equals(resourceAction)
        && users.contains(authenticationResult.getIdentity())) {
      access = Optional.of(allow(resource, action, authenticationResult.getIdentity()));
    }
    return this;
  }

  public Optional<Access> access()
  {
    return access;
  }


  private Access allow(Resource resource, Action action, String user)
  {
    if (defaultPolicyRestriction == null) {
      return Access.OK;
    }

    Policy policy = user.equals(superuserName) ? NoRestrictionPolicy.instance() : defaultPolicyRestriction;
    boolean readRestrictedTable = resource.getType().equals(ResourceType.DATASOURCE)
                                  && resource.getName().contains("restricted")
                                  && action.equals(Action.READ);
    return readRestrictedTable ? Access.allowWithRestriction(policy) : Access.OK;
  }
}
