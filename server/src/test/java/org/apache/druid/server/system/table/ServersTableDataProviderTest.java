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

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.Futures;
import org.apache.druid.client.FilteredServerInventoryView;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.DruidNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ServersTableDataProviderTest
{
  private static final int IS_LEADER = ServersTableDescriptor.ROW_SIGNATURE.indexOf("is_leader");
  private static final int START_TIME = ServersTableDescriptor.ROW_SIGNATURE.indexOf("start_time");
  private static final int LABELS = ServersTableDescriptor.ROW_SIGNATURE.indexOf("labels");
  private static final int SERVER = ServersTableDescriptor.ROW_SIGNATURE.indexOf("server");

  private final DiscoveryDruidNode coordinator = new DiscoveryDruidNode(
      new DruidNode("coordinator", "localhost", false, 8081, null, null, true, false, Map.of("environment", "test")),
      NodeRole.COORDINATOR,
      Map.of(),
      DateTimes.of("2026-01-01")
  );

  private CoordinatorClient coordinatorClient;
  private OverlordClient overlordClient;
  private ServersTableDataProvider provider;

  @BeforeEach
  public void setUp()
  {
    final DruidNodeDiscovery emptyDiscovery = Mockito.mock(DruidNodeDiscovery.class);
    Mockito.when(emptyDiscovery.getAllNodes()).thenReturn(List.of());
    final DruidNodeDiscovery coordinatorDiscovery = Mockito.mock(DruidNodeDiscovery.class);
    Mockito.when(coordinatorDiscovery.getAllNodes()).thenReturn(List.of(coordinator));
    final DruidNodeDiscoveryProvider discoveryProvider = Mockito.mock(DruidNodeDiscoveryProvider.class);
    Mockito.when(discoveryProvider.getForNodeRole(ArgumentMatchers.any())).thenReturn(emptyDiscovery);
    Mockito.when(discoveryProvider.getForNodeRole(NodeRole.COORDINATOR)).thenReturn(coordinatorDiscovery);

    coordinatorClient = Mockito.mock(CoordinatorClient.class);
    Mockito.when(coordinatorClient.findCurrentLeader())
           .thenReturn(Futures.immediateFuture(URI.create("http://localhost:8081")));
    overlordClient = Mockito.mock(OverlordClient.class);
    Mockito.when(overlordClient.findCurrentLeader())
           .thenReturn(Futures.immediateFuture(URI.create("http://localhost:8090")));

    provider = new ServersTableDataProvider(
        discoveryProvider,
        Mockito.mock(FilteredServerInventoryView.class),
        overlordClient,
        coordinatorClient,
        new DefaultObjectMapper()
    );
  }

  /**
   * A query that reads {@code is_leader} gets it, from the leaders the Coordinator and the Overlord report, while the
   * other costly columns it doesn't read stay null.
   */
  @Test
  public void testOnlyColumnsReadAreComputed()
  {
    final List<Object[]> rows = Lists.newArrayList(provider.getRows(List.of(), columns(Set.of("server", "is_leader"))));

    Assertions.assertEquals(1, rows.size());
    final Object[] row = rows.get(0);
    Assertions.assertEquals("localhost:8081", row[SERVER]);
    Assertions.assertEquals(1L, row[IS_LEADER]);
    Assertions.assertNull(row[START_TIME]);
    Assertions.assertNull(row[LABELS]);
    Mockito.verify(coordinatorClient).findCurrentLeader();
    Mockito.verify(overlordClient).findCurrentLeader();
  }

  /**
   * A query that doesn't read the leadership, start time or labels doesn't compute them, and doesn't ask the
   * Coordinator or the Overlord for their leaders.
   */
  @Test
  public void testColumnsNotReadAreNotComputed()
  {
    final List<Object[]> rows = Lists.newArrayList(provider.getRows(List.of(), columns(Set.of("server"))));

    Assertions.assertEquals(1, rows.size());
    final Object[] row = rows.get(0);
    Assertions.assertEquals("localhost:8081", row[SERVER]);
    Assertions.assertNull(row[IS_LEADER]);
    Assertions.assertNull(row[START_TIME]);
    Assertions.assertNull(row[LABELS]);
    Mockito.verifyNoInteractions(coordinatorClient, overlordClient);
  }

  private static SystemTableColumns columns(final Set<String> queriedColumns)
  {
    return SystemTableColumns.of(
        ServersTableDescriptor.ROW_SIGNATURE,
        queriedColumns,
        new ServersTableDescriptor().getAuthorizationColumns()
    );
  }
}
