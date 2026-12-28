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

package org.apache.druid.server.system.table.segment;

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.system.table.SystemTableAuthorization;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.apache.druid.server.system.table.SystemTableTargetNodes;

import java.util.Set;

/**
 * Descriptor for the native {@code sys.unused_segments} table: the segments of the metadata store that are marked
 * unused.
 * Any Coordinator serves the whole table, reading the metadata store directly.
 */
public class UnusedSegmentsTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "unused_segments";
  public static final RowSignature ROW_SIGNATURE = RowSignature
      .builder()
      .add("segment_id", ColumnType.STRING)
      .add("datasource", ColumnType.STRING)
      .add("start", ColumnType.STRING)
      .add("end", ColumnType.STRING)
      .add("version", ColumnType.STRING)
      .add("partition_num", ColumnType.LONG)
      .add("size", ColumnType.LONG)
      .add("num_rows", ColumnType.LONG)
      .add("shard_spec", ColumnType.STRING)
      .add("dimensions", ColumnType.STRING)
      .add("metrics", ColumnType.STRING)
      .add("projections", ColumnType.STRING)
      .add("last_compaction_state", ColumnType.STRING)
      .add("binary_version", ColumnType.LONG)
      .add("created_date", ColumnType.LONG)
      .add("used_status_last_updated", ColumnType.LONG)
      .add("upgraded_from_segment_id", ColumnType.STRING)
      .build();

  /**
   * Columns that hold times as milliseconds since the epoch, which SQL exposes as {@code TIMESTAMP}.
   * {@code start} and {@code end} are strings, as in {@code sys.segments}.
   */
  public static final Set<String> TIMESTAMP_COLUMNS = Set.of("created_date", "used_status_last_updated");

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.COORDINATOR);
  /**
   * Rows are authorized by their datasource.
   */
  private static final Set<String> AUTHORIZATION_COLUMNS = Set.of("datasource");
  /**
   * Same as {@code sys.segments}: each row requires {@code DATASOURCE READ} on the segment's datasource.
   */
  private static final SystemTableRowAuthorizer ROW_AUTHORIZER =
      SystemTableAuthorization.dataSourceReadRowAuthorizer(ROW_SIGNATURE.indexOf("datasource"));

  @Override
  public String getTableName()
  {
    return TABLE_NAME;
  }

  @Override
  public Set<NodeRole> getNodeRoles()
  {
    return NODE_ROLES;
  }

  /**
   * A caller may read the unused segments of some datasources but not others.
   */
  @Override
  public boolean hasRowLevelAuthorization()
  {
    return true;
  }

  @Override
  public SystemTableTargetNodes getTargetNodes()
  {
    return SystemTableTargetNodes.ANY_NODE;
  }

  @Override
  public boolean isStreamable()
  {
    return true;
  }

  @Override
  public RowSignature getRowSignature()
  {
    return ROW_SIGNATURE;
  }

  @Override
  public SystemTableRowAuthorizer getRowAuthorizer()
  {
    return ROW_AUTHORIZER;
  }

  @Override
  public Set<String> getAuthorizationColumns()
  {
    return AUTHORIZATION_COLUMNS;
  }
}
