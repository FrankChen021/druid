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

// Statements about permissions.
//
// SHOW GRANTS lists the permissions of the user who runs it. It is a shortcut for SELECT * FROM sys.grants, which is
// what the planner runs. It takes no clauses: to filter, sort or pick columns, query sys.grants.
SqlNode DruidSqlShowGrants() :
{
  final Span s;
  final SqlNode name;
}
{
  <SHOW> { s = span(); } <GRANTS>
  (
    // The permissions of a role or of another user, for those who may read the security configuration
    <FOR>
    (
      <ROLE> name = GrantRole()
      {
        return new DruidSqlShowSecurity(s.end(this), DruidSqlShowSecurity.Subject.GRANTS_FOR_ROLE, name);
      }
    |
      <USER> name = GrantRole()
      {
        return new DruidSqlShowSecurity(s.end(this), DruidSqlShowSecurity.Subject.GRANTS_FOR_USER, name);
      }
    )
  |
    {
      return new DruidSqlShowGrants(s.end(this));
    }
  )
}

// SHOW ROLES and SHOW USERS list the roles and the users of the authorizer of the user who runs them.
SqlNode DruidSqlShowRoles() :
{
  final Span s;
}
{
  <SHOW> { s = span(); } <ROLES>
  {
    return new DruidSqlShowSecurity(s.end(this), DruidSqlShowSecurity.Subject.ROLES, null);
  }
}

SqlNode DruidSqlShowUsers() :
{
  final Span s;
}
{
  <SHOW> { s = span(); } <USERS>
  {
    return new DruidSqlShowSecurity(s.end(this), DruidSqlShowSecurity.Subject.USERS, null);
  }
}

// GRANT and REVOKE change the permissions of a role of the authorizer of the user who runs them:
//
//   GRANT action [, action ]* ON resourceType 'resourceName' TO ROLE role
//   REVOKE action [, action ]* ON resourceType 'resourceName' FROM ROLE role
//
// The resource name is a string literal, because it is a name pattern in the syntax of the authorizer rather than the
// name of a table.
SqlNode DruidSqlGrant() :
{
  final Span s;
  final SqlNodeList actions;
  final SqlIdentifier resourceType;
  final SqlNode resourceName;
  final SqlNode role;
}
{
  <GRANT> { s = span(); }
  actions = GrantActionList()
  <ON> resourceType = GrantResourceType()
  resourceName = StringLiteral()
  <TO> <ROLE> role = GrantRole()
  {
    return new DruidSqlGrant(s.end(this), false, actions, resourceType, resourceName, role);
  }
}

SqlNode DruidSqlRevoke() :
{
  final Span s;
  final SqlNodeList actions;
  final SqlIdentifier resourceType;
  final SqlNode resourceName;
  final SqlNode role;
}
{
  <REVOKE> { s = span(); }
  actions = GrantActionList()
  <ON> resourceType = GrantResourceType()
  resourceName = StringLiteral()
  <FROM> <ROLE> role = GrantRole()
  {
    return new DruidSqlGrant(s.end(this), true, actions, resourceType, resourceName, role);
  }
}

SqlNodeList GrantActionList() :
{
  final Span s;
  final List<SqlNode> actions = new ArrayList<SqlNode>();
  SqlIdentifier action;
}
{
  action = SimpleIdentifier() { s = span(); actions.add(action); }
  (
    <COMMA> action = SimpleIdentifier() { actions.add(action); }
  )*
  {
    return new SqlNodeList(actions, s.end(this));
  }
}

// A resource type is an identifier. EXTERNAL is a reserved keyword and also a resource type, so it is accepted here
// without quotes.
SqlIdentifier GrantResourceType() :
{
  final SqlIdentifier resourceType;
}
{
  resourceType = SimpleIdentifier() { return resourceType; }
|
  <EXTERNAL> { return new SqlIdentifier("EXTERNAL", getPos()); }
}

// A name of a role or of a user. A name that is not a valid identifier, such as one with a dash, can be given as a
// string literal.
SqlNode GrantRole() :
{
  final SqlNode role;
}
{
  role = SimpleIdentifier() { return role; }
|
  role = StringLiteral() { return role; }
}

// Statements about roles:
//
//   CREATE ROLE role
//   DROP ROLE role
//   GRANT ROLE role TO USER user
//   REVOKE ROLE role FROM USER user
//
// GRANT ROLE and REVOKE ROLE are tried before GRANT and REVOKE of permissions, because ROLE is not a reserved word
// and could otherwise be read as the name of an action.
SqlNode DruidSqlCreateRole() :
{
  final Span s;
  final SqlNode role;
}
{
  <CREATE> { s = span(); } <ROLE> role = GrantRole()
  {
    return new DruidSqlSecurityDdl(s.end(this), DruidSqlSecurityDdl.Operation.CREATE_ROLE, role, null);
  }
}

SqlNode DruidSqlDropRole() :
{
  final Span s;
  final SqlNode role;
}
{
  <DROP> { s = span(); } <ROLE> role = GrantRole()
  {
    return new DruidSqlSecurityDdl(s.end(this), DruidSqlSecurityDdl.Operation.DROP_ROLE, role, null);
  }
}

SqlNode DruidSqlGrantRole() :
{
  final Span s;
  final SqlNode role;
  final SqlNode user;
}
{
  <GRANT> { s = span(); } <ROLE> role = GrantRole() <TO> <USER> user = GrantRole()
  {
    return new DruidSqlSecurityDdl(s.end(this), DruidSqlSecurityDdl.Operation.GRANT_ROLE, role, user);
  }
}

SqlNode DruidSqlRevokeRole() :
{
  final Span s;
  final SqlNode role;
  final SqlNode user;
}
{
  <REVOKE> { s = span(); } <ROLE> role = GrantRole() <FROM> <USER> user = GrantRole()
  {
    return new DruidSqlSecurityDdl(s.end(this), DruidSqlSecurityDdl.Operation.REVOKE_ROLE, role, user);
  }
}

// Statements about the users that the authorizer knows, which can be given roles:
//
//   CREATE USER user
//   DROP USER user
SqlNode DruidSqlCreateUser() :
{
  final Span s;
  final SqlNode user;
}
{
  <CREATE> { s = span(); } <USER> user = GrantRole()
  {
    return new DruidSqlSecurityDdl(s.end(this), DruidSqlSecurityDdl.Operation.CREATE_USER, null, user);
  }
}

SqlNode DruidSqlDropUser() :
{
  final Span s;
  final SqlNode user;
}
{
  <DROP> { s = span(); } <USER> user = GrantRole()
  {
    return new DruidSqlSecurityDdl(s.end(this), DruidSqlSecurityDdl.Operation.DROP_USER, null, user);
  }
}
