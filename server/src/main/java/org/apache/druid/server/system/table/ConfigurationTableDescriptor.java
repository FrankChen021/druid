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

package org.apache.druid.server.system.table;

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Describes the per-process configuration catalog supplied through the native system-table framework.
 */
public class ConfigurationTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "configurations";
  public static final SystemTableColumn COL_SERVER = new SystemTableColumn("server", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_SERVICE_NAME = new SystemTableColumn("service_name", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_NODE_ROLES = new SystemTableColumn("node_roles", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_PROPERTY = new SystemTableColumn("property", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_CONFIG_CLASS = new SystemTableColumn("config_class", ColumnType.STRING, 4);
  public static final SystemTableColumn COL_VALUE_TYPE = new SystemTableColumn("value_type", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_CONSTRAINTS =
      new SystemTableColumn("constraints", ColumnType.NESTED_DATA, 6);
  public static final SystemTableColumn COL_VALUE_SOURCE = new SystemTableColumn("value_source", ColumnType.STRING, 7);
  public static final SystemTableColumn COL_DEFAULT_VALUE =
      new SystemTableColumn("default_value", ColumnType.STRING, 8);
  public static final SystemTableColumn COL_CONFIGURED_VALUE =
      new SystemTableColumn("configured_value", ColumnType.STRING, 9);
  public static final SystemTableColumn COL_EFFECTIVE_VALUE =
      new SystemTableColumn("effective_value", ColumnType.STRING, 10);
  public static final SystemTableColumn COL_IS_CHANGED = new SystemTableColumn("is_changed", ColumnType.LONG, 11);
  public static final SystemTableColumn COL_STATUS = new SystemTableColumn("status", ColumnType.STRING, 12);
  public static final SystemTableColumn COL_ERROR_MESSAGE =
      new SystemTableColumn("error_message", ColumnType.STRING, 13);
  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_SERVER,
      COL_SERVICE_NAME,
      COL_NODE_ROLES,
      COL_PROPERTY,
      COL_CONFIG_CLASS,
      COL_VALUE_TYPE,
      COL_CONSTRAINTS,
      COL_VALUE_SOURCE,
      COL_DEFAULT_VALUE,
      COL_CONFIGURED_VALUE,
      COL_EFFECTIVE_VALUE,
      COL_IS_CHANGED,
      COL_STATUS,
      COL_ERROR_MESSAGE
  );

  @Override
  public String getTableName()
  {
    return TABLE_NAME;
  }

  @Override
  public Set<NodeRole> getNodeRoles()
  {
    return Set.of(NodeRole.values());
  }

  @Override
  public RowSignature getRowSignature()
  {
    return ROW_SIGNATURE;
  }

  @Override
  public SystemTableRowAuthorizer getRowAuthorizer()
  {
    return (authenticationResult, authorizerMapper) -> {
      authorize(authenticationResult, authorizerMapper);
      return SystemTableAccess.ALL_ROWS;
    };
  }

  /**
   * Requires {@code CONFIG READ}.
   * The query lifecycle applies it to the SQL user on the Broker, and to the caller of the node scan on every service
   * that serves rows.
   */
  public static void authorize(final AuthenticationResult authenticationResult, final AuthorizerMapper authorizerMapper)
  {
    final AuthorizationResult result = AuthorizationUtils.authorizeAllResourceActions(
        authenticationResult,
        List.of(new ResourceAction(new Resource("CONFIG", ResourceType.CONFIG), Action.READ)),
        authorizerMapper
    );
    if (!result.allowAccessWithNoRestriction()) {
      throw new ForbiddenException("Insufficient permission to read configuration");
    }
  }

  @Override
  public Optional<Object[]> getNodeFailureRow(
      final DruidNode node,
      final Set<NodeRole> nodeRoles,
      final Exception failure
  )
  {
    // Exception messages can contain configuration values.
    // Do not expose them through the table.
    return Optional.of(new Object[]{
        node.getHostAndPortToUse(), node.getServiceName(),
        nodeRoles.stream().map(NodeRole::getJsonName).sorted().toList().toString(),
        null, null, null, null, null, null, null, null, null, "ERROR", "Unable to read node configuration"
    });
  }
}
