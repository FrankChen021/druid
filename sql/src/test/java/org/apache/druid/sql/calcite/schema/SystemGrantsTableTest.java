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

package org.apache.druid.sql.calcite.schema;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.error.DruidException;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.Grant;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

public class SystemGrantsTableTest
{
  private static final String AUTHORIZER_NAME = "basic";

  @Test
  public void testRowType()
  {
    final SystemGrantsTable table = createTable(new GrantListingAuthorizer(List.of()));

    Assertions.assertEquals(
        List.of("authorizer", "grantee", "resource_type", "resource_name", "action"),
        table.getRowType(new JavaTypeFactoryImpl()).getFieldNames()
    );
    Assertions.assertTrue(
        table.getRowType(new JavaTypeFactoryImpl())
             .getFieldList()
             .stream()
             .allMatch(field -> field.getType().getSqlTypeName() == SqlTypeName.VARCHAR)
    );
    Assertions.assertEquals(Schema.TableType.SYSTEM_TABLE, table.getJdbcTableType());
  }

  @Test
  public void testOneRowPerGrantOfTheUser()
  {
    final GrantListingAuthorizer authorizer = new GrantListingAuthorizer(
        List.of(
            new Grant(ResourceType.DATASOURCE, ".*", Action.READ),
            new Grant(ResourceType.DATASOURCE, "kttm.*", Action.WRITE),
            new Grant(ResourceType.EXTERNAL, "http", Action.READ)
        )
    );
    final SystemGrantsTable table = createTable(authorizer);

    assertRows(
        ImmutableList.of(
            new Object[]{AUTHORIZER_NAME, "alice", "DATASOURCE", ".*", "READ"},
            new Object[]{AUTHORIZER_NAME, "alice", "DATASOURCE", "kttm.*", "WRITE"},
            new Object[]{AUTHORIZER_NAME, "alice", "EXTERNAL", "http", "READ"}
        ),
        table
    );
    // The grants are those of the user who runs the query
    Assertions.assertEquals("alice", authorizer.listedFor.getIdentity());
  }

  @Test
  public void testDuplicateGrantsAreListedOnce()
  {
    final SystemGrantsTable table = createTable(
        new GrantListingAuthorizer(
            List.of(
                new Grant(ResourceType.DATASOURCE, ".*", Action.READ),
                new Grant(ResourceType.STATE, "STATE", Action.READ),
                new Grant(ResourceType.DATASOURCE, ".*", Action.READ)
            )
        )
    );

    assertRows(
        ImmutableList.of(
            new Object[]{AUTHORIZER_NAME, "alice", "DATASOURCE", ".*", "READ"},
            new Object[]{AUTHORIZER_NAME, "alice", "STATE", "STATE", "READ"}
        ),
        table
    );
  }

  @Test
  public void testAuthorizerThatCannotListGrantsFails()
  {
    final SystemGrantsTable table = createTable((authenticationResult, resource, action) -> Access.OK);

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> table.scan(null));
    Assertions.assertEquals(DruidException.Persona.USER, e.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
    Assertions.assertEquals("Authorizer[basic] does not support listing grants", e.getMessage());
  }

  @Test
  public void testUnknownAuthorizerFails()
  {
    final SystemGrantsTable table = new SystemGrantsTable(
        new AuthorizerMapper(ImmutableMap.of()),
        new AuthenticationResult("alice", "missing", null, null)
    );

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> table.scan(null));
    Assertions.assertEquals(DruidException.Persona.OPERATOR, e.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.RUNTIME_FAILURE, e.getCategory());
    Assertions.assertEquals("No authorizer found with name[missing]", e.getMessage());
  }

  private static SystemGrantsTable createTable(final Authorizer authorizer)
  {
    return new SystemGrantsTable(
        new AuthorizerMapper(ImmutableMap.of(AUTHORIZER_NAME, authorizer)),
        new AuthenticationResult("alice", AUTHORIZER_NAME, null, null)
    );
  }

  private static void assertRows(final List<Object[]> expected, final SystemGrantsTable table)
  {
    final List<Object[]> actual = table.scan(null).toList();
    Assertions.assertEquals(expected.size(), actual.size());
    for (int i = 0; i < expected.size(); i++) {
      Assertions.assertArrayEquals(expected.get(i), actual.get(i), "row " + i);
    }
  }

  /**
   * An authorizer that lists the same grants for every user, and remembers the user that it listed them for.
   */
  private static class GrantListingAuthorizer implements Authorizer
  {
    private final List<Grant> grants;
    private AuthenticationResult listedFor;

    private GrantListingAuthorizer(final List<Grant> grants)
    {
      this.grants = grants;
    }

    @Override
    public Access authorize(AuthenticationResult authenticationResult, Resource resource, Action action)
    {
      return Access.DENIED;
    }

    @Override
    public Optional<List<Grant>> listGrants(AuthenticationResult authenticationResult)
    {
      listedFor = authenticationResult;
      return Optional.of(grants);
    }
  }
}
