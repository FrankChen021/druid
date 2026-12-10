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

import org.apache.druid.error.DruidException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class GrantTest
{
  private static final AuthenticationResult AUTHENTICATION_RESULT =
      new AuthenticationResult("alice", AuthConfig.ALLOW_ALL_NAME, null, null);

  @Test
  public void testNullFieldsAreRejected()
  {
    Assertions.assertThrows(DruidException.class, () -> new Grant(null, "name", Action.READ));
    Assertions.assertThrows(DruidException.class, () -> new Grant(ResourceType.DATASOURCE, null, Action.READ));
    Assertions.assertThrows(DruidException.class, () -> new Grant(ResourceType.DATASOURCE, "name", null));
  }

  @Test
  public void testOnAllResources()
  {
    final List<Grant> grants = Grant.onAllResources(Action.READ);

    Assertions.assertEquals(
        ResourceType.knownTypes(),
        grants.stream().map(Grant::resourceType).collect(Collectors.toSet())
    );
    Assertions.assertEquals(ResourceType.knownTypes().size(), grants.size());
    Assertions.assertEquals(
        grants.stream().map(Grant::resourceType).sorted().collect(Collectors.toList()),
        grants.stream().map(Grant::resourceType).collect(Collectors.toList())
    );
    for (final Grant grant : grants) {
      Assertions.assertEquals(Grant.ALL_RESOURCES, grant.resourceName());
      Assertions.assertEquals(Action.READ, grant.action());
    }
  }

  @Test
  public void testAllowAllAuthorizerGrantsEveryActionOnEveryResourceType()
  {
    final List<Grant> grants = new AllowAllAuthorizer(null).listGrants(AUTHENTICATION_RESULT).orElseThrow();

    Assertions.assertEquals(ResourceType.knownTypes().size() * Action.values().length, grants.size());
    Assertions.assertEquals(grants.size(), Set.copyOf(grants).size());
    for (final String resourceType : ResourceType.knownTypes()) {
      for (final Action action : Action.values()) {
        Assertions.assertTrue(
            grants.contains(new Grant(resourceType, ".*", action)),
            resourceType + " " + action
        );
      }
    }
  }
}
