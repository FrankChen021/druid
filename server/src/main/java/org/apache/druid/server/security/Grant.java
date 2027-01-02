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

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * A permission held by an identity, as listed by {@link Authorizer#listGrants}: the {@link Action} is allowed on
 * the resources of type {@code resourceType} whose name matches {@code resourceName}.
 *
 * @param resourceType one of {@link ResourceType#knownTypes()}, or a type that an extension uses
 * @param resourceName the resource name or name pattern, in the syntax of the authorizer that lists the grant
 * @param action       the action that is allowed
 */
public record Grant(String resourceType, String resourceName, Action action)
{
  /**
   * Resource name of a grant that covers every resource of a type, for authorizers whose resource names are regular
   * expressions that must match the whole name.
   */
  public static final String ALL_RESOURCES = ".*";

  public Grant
  {
    // Not an error of the user who lists the grants: the authorizer listed a grant that is incomplete
    if (resourceType == null || resourceName == null || action == null) {
      throw DruidException.defensive(
          "Grant must have a resourceType[%s], a resourceName[%s] and an action[%s]",
          resourceType,
          resourceName,
          action
      );
    }
  }

  /**
   * Returns the grants of an identity that is allowed the given actions on every resource: one grant with resource
   * name {@link #ALL_RESOURCES} for each of {@link ResourceType#knownTypes()} and each action, ordered by resource
   * type.
   */
  public static List<Grant> onAllResources(final Action... actions)
  {
    final List<Grant> grants = new ArrayList<>();
    for (final String resourceType : new TreeSet<>(ResourceType.knownTypes())) {
      for (final Action action : actions) {
        grants.add(new Grant(resourceType, ALL_RESOURCES, action));
      }
    }
    return List.copyOf(grants);
  }
}
