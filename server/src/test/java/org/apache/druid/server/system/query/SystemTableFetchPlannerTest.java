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

package org.apache.druid.server.system.query;

import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * Tests which tables {@link SystemTableFetchPlanner#withFetchScans} shows Scans for.
 * {@link SystemTableQueryClientTest} tests what the Scans read.
 */
public class SystemTableFetchPlannerTest
{
  private final SystemTableFetchPlanner planner = new SystemTableFetchPlanner(
      Map.of(
          ServerPropertiesTableDescriptor.TABLE_NAME,
          new ServerPropertiesTableDescriptor(),
          QueryContextParametersTableDescriptor.TABLE_NAME,
          new QueryContextParametersTableDescriptor(),
          SupervisorTableDescriptor.TABLE_NAME,
          new SupervisorTableDescriptor()
      )
  );

  @Test
  public void testTableServedByOtherServicesIsReplacedByScan()
  {
    final ScanQuery query = scan(ServerPropertiesTableDescriptor.TABLE_NAME, "property");
    final Query<?> explained = planner.withFetchScans(query);

    final QueryDataSource dataSource = Assertions.assertInstanceOf(QueryDataSource.class, explained.getDataSource());
    final ScanQuery fetchScan = Assertions.assertInstanceOf(ScanQuery.class, dataSource.getQuery());
    final SystemTableDataSource table =
        Assertions.assertInstanceOf(SystemTableDataSource.class, fetchScan.getDataSource());
    Assertions.assertEquals(ServerPropertiesTableDescriptor.TABLE_NAME, table.getTable());
    Assertions.assertEquals(
        List.of("broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"),
        table.getNodeRoles()
    );
    Assertions.assertEquals("ALL_NODES", table.getTargetNodes());
    Assertions.assertEquals(List.of("property"), fetchScan.getColumns());
    // No deadline is added, since it would be different each time.
    Assertions.assertEquals(query.getContext(), fetchScan.getContext());
  }

  /**
   * The Broker reads its own rows of {@code sys.query_context_parameters}, and can't read a table without a descriptor.
   */
  @Test
  public void testLocalOrUnknownTableIsNotReplaced()
  {
    for (final String table : List.of(QueryContextParametersTableDescriptor.TABLE_NAME, "unknown")) {
      Assertions.assertInstanceOf(
          SystemTableDataSource.class,
          planner.withFetchScans(scan(table, "name")).getDataSource()
      );
    }
  }

  @Test
  public void testTableServedByLeaderShowsLeaderAsTarget()
  {
    final Query<?> explained = planner.withFetchScans(scan(SupervisorTableDescriptor.TABLE_NAME, "supervisor_id"));

    final QueryDataSource dataSource = Assertions.assertInstanceOf(QueryDataSource.class, explained.getDataSource());
    final SystemTableDataSource table =
        Assertions.assertInstanceOf(SystemTableDataSource.class, dataSource.getQuery().getDataSource());
    Assertions.assertEquals(List.of("overlord"), table.getNodeRoles());
    Assertions.assertEquals("LEADER_ONLY", table.getTargetNodes());
  }

  private static ScanQuery scan(final String table, final String column)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource(table))
                 .eternityInterval()
                 .columns(column)
                 .build();
  }
}
