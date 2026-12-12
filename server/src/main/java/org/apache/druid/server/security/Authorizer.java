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

package org.apache.druid.server.security;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.List;
import java.util.Optional;

/**
 * An Authorizer is responsible for performing authorization checks for resource accesses.
 * <p>
 * A single instance of each Authorizer implementation will be created per node.
 * Security-sensitive endpoints will need to extract the identity string contained in the request's Druid-Auth-Token
 * attribute, previously set by an Authenticator. Each endpoint will pass this identity String to the
 * Authorizer's authorize() method along with any Resource/Action pairs created for the request being
 * handled. The endpoint can use these checks to filter out resources or deny the request as needed.
 * After a request is authorized, a new attribute, "Druid-Authorization-Checked", should be set in the
 * request header with the result of the authorization decision.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(value = {
    @JsonSubTypes.Type(name = AuthConfig.ALLOW_ALL_NAME, value = AllowAllAuthorizer.class)
})
public interface Authorizer
{
  /**
   * Check if the entity represented by {@code identity} is authorized to perform {@code action} on {@code resource}.
   * <p>
   * If the action involves reading a table, the outcome could include {@link org.apache.druid.query.policy.Policy} restrictions.
   * However, if the action does not involve reading a table, there must be no {@link org.apache.druid.query.policy.Policy} restrictions.
   *
   * @param authenticationResult The authentication result of the request
   * @param resource             The resource to be accessed
   * @param action               The action to perform on the resource
   * @return An {@link Access} object representing the result of the authorization check. Must not be null.
   */
  Access authorize(AuthenticationResult authenticationResult, Resource resource, Action action);

  /**
   * Lists the permissions held by the identity in {@code authenticationResult}, for users to inspect what they are
   * allowed to do, such as through the {@code sys.grants} table. A listed grant means that {@link #authorize} allows
   * the action on the matching resources; it does not tell whether a {@link org.apache.druid.query.policy.Policy}
   * restriction applies. The same permission should be listed once, even if the identity holds it in several ways.
   * <p>
   * The default implementation is for authorizers that cannot enumerate permissions.
   *
   * @param authenticationResult The authentication result of the request
   * @return the grants of the identity, which is an empty list if it holds no permission, or
   * {@link Optional#empty()} if this authorizer cannot enumerate permissions. Must not be null.
   */
  default Optional<List<Grant>> listGrants(AuthenticationResult authenticationResult)
  {
    return Optional.empty();
  }

  /**
   * Lists the roles of this authorizer, for the SQL {@code SHOW ROLES} statement. The caller has already checked
   * that {@code requester} may read the security configuration, which also holds for the other methods that list
   * what is not the requester's own.
   *
   * @param requester The authentication result of the user who asks
   * @return the names of the roles, or {@link Optional#empty()} if this authorizer has no roles or cannot list them
   */
  default Optional<List<String>> listRoles(AuthenticationResult requester)
  {
    return Optional.empty();
  }

  /**
   * Lists the users that this authorizer knows, for the SQL {@code SHOW USERS} statement.
   *
   * @param requester The authentication result of the user who asks
   * @return the names of the users, or {@link Optional#empty()} if this authorizer cannot list users
   */
  default Optional<List<String>> listUsers(AuthenticationResult requester)
  {
    return Optional.empty();
  }

  /**
   * Lists the permissions of a role of this authorizer, for the SQL {@code SHOW GRANTS FOR ROLE} statement.
   *
   * @param requester The authentication result of the user who asks
   * @param roleName  The role whose permissions to list
   * @return the grants of the role, in the form that {@link #listGrants} returns them, or {@link Optional#empty()}
   * if this authorizer has no roles or cannot list their permissions
   */
  default Optional<List<Grant>> listGrantsOfRole(AuthenticationResult requester, String roleName)
  {
    return Optional.empty();
  }

  /**
   * Lists the permissions that a user holds, for the SQL {@code SHOW GRANTS FOR USER} statement. Unlike
   * {@link #listGrants}, which lists the permissions of the user of a request, this is asked by one user about
   * another, about whom the authorizer may know less than it knows about the user of a request, such as what an
   * authenticator found out when the user logged in.
   *
   * @param requester The authentication result of the user who asks
   * @param userName  The user whose permissions to list
   * @return the grants of the user, or {@link Optional#empty()} if this authorizer cannot list the permissions of
   * a user who is not the requester
   */
  default Optional<List<Grant>> listGrantsOfUser(AuthenticationResult requester, String userName)
  {
    return Optional.empty();
  }

  /**
   * Adds permissions to a role of this authorizer, for the SQL {@code GRANT} statement. The caller has already
   * checked that {@code grantor} may change the security configuration. Granting a permission that the role already
   * has is not an error.
   * <p>
   * The default implementation is for authorizers that have no roles or cannot change their permissions.
   *
   * @param grantor  The authentication result of the user who grants the permissions, for auditing
   * @param roleName The role that gets the permissions
   * @param grants   The permissions to add. The resource name of a grant is a name or a name pattern in the syntax of
   *                 this authorizer, as in the grants that {@link #listGrants} returns.
   * @throws UnsupportedOperationException if this authorizer does not support granting permissions
   */
  default void grant(AuthenticationResult grantor, String roleName, List<Grant> grants)
  {
    throw new UnsupportedOperationException("grant");
  }

  /**
   * Removes permissions from a role of this authorizer, for the SQL {@code REVOKE} statement. The counterpart of
   * {@link #grant}. Revoking a permission that the role does not have is not an error.
   *
   * @param grantor  The authentication result of the user who revokes the permissions, for auditing
   * @param roleName The role that loses the permissions
   * @param grants   The permissions to remove
   * @throws UnsupportedOperationException if this authorizer does not support revoking permissions
   */
  default void revoke(AuthenticationResult grantor, String roleName, List<Grant> grants)
  {
    throw new UnsupportedOperationException("revoke");
  }

  /**
   * Creates a role of this authorizer that has no permissions, for the SQL {@code CREATE ROLE} statement. The caller
   * has already checked that {@code grantor} may change the security configuration.
   * <p>
   * The default implementation, like those of the other methods that change roles, is for authorizers that have no
   * roles or cannot change them.
   *
   * @param grantor  The authentication result of the user who creates the role, for auditing
   * @param roleName The role to create
   * @throws UnsupportedOperationException if this authorizer does not support creating roles
   */
  default void createRole(AuthenticationResult grantor, String roleName)
  {
    throw new UnsupportedOperationException("createRole");
  }

  /**
   * Deletes a role of this authorizer, for the SQL {@code DROP ROLE} statement. The users who have the role lose it.
   *
   * @param grantor  The authentication result of the user who deletes the role, for auditing
   * @param roleName The role to delete
   * @throws UnsupportedOperationException if this authorizer does not support deleting roles
   */
  default void dropRole(AuthenticationResult grantor, String roleName)
  {
    throw new UnsupportedOperationException("dropRole");
  }

  /**
   * Gives a role of this authorizer to a user, who then holds the permissions of the role, for the SQL
   * {@code GRANT ROLE} statement.
   *
   * @param grantor  The authentication result of the user who gives the role, for auditing
   * @param roleName The role to give
   * @param userName The user who gets the role
   * @throws UnsupportedOperationException if this authorizer does not support giving roles to users
   */
  default void grantRole(AuthenticationResult grantor, String roleName, String userName)
  {
    throw new UnsupportedOperationException("grantRole");
  }

  /**
   * Takes a role of this authorizer from a user, for the SQL {@code REVOKE ROLE} statement. The counterpart of
   * {@link #grantRole}.
   *
   * @param grantor  The authentication result of the user who takes the role, for auditing
   * @param roleName The role to take
   * @param userName The user who loses the role
   * @throws UnsupportedOperationException if this authorizer does not support taking roles from users
   */
  default void revokeRole(AuthenticationResult grantor, String roleName, String userName)
  {
    throw new UnsupportedOperationException("revokeRole");
  }

  /**
   * Makes a user known to this authorizer, so that the user can be given roles, for the SQL {@code CREATE USER}
   * statement. The user has no roles at first. This does not let the user log in: that is the business of an
   * {@link Authenticator}.
   *
   * @param grantor  The authentication result of the user who creates the user, for auditing
   * @param userName The user to create
   * @throws UnsupportedOperationException if this authorizer does not support creating users
   */
  default void createUser(AuthenticationResult grantor, String userName)
  {
    throw new UnsupportedOperationException("createUser");
  }

  /**
   * Removes a user from this authorizer, together with the roles that the user was given, for the SQL
   * {@code DROP USER} statement. The counterpart of {@link #createUser}.
   *
   * @param grantor  The authentication result of the user who deletes the user, for auditing
   * @param userName The user to delete
   * @throws UnsupportedOperationException if this authorizer does not support deleting users
   */
  default void dropUser(AuthenticationResult grantor, String userName)
  {
    throw new UnsupportedOperationException("dropUser");
  }
}
