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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import org.apache.druid.client.DruidServer;
import org.apache.druid.client.FilteredServerInventoryView;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.discovery.DataNodeService;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.DruidNode;

import javax.annotation.Nullable;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Supplies the rows of {@code sys.servers}, for both the Druid engine and the Broker's SQL interpreter.
 */
public class ServersTableDataProvider implements SystemTableDataProvider
{
  // This is used for maxSize and currentSize when they are unknown.
  // The unknown size doesn't have to be 0, it's better to be null.
  // However, this table is returning 0 for them for some reason and we keep the behavior for backwards compatibility.
  // Maybe we can remove this and return nulls instead when we remove the bindable query path which is currently
  // used to query system tables.
  private static final long UNKNOWN_SIZE = 0L;

  private final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider;
  private final FilteredServerInventoryView serverInventoryView;
  private final OverlordClient overlordClient;
  private final CoordinatorClient coordinatorClient;
  private final ObjectMapper jsonMapper;

  @Inject
  public ServersTableDataProvider(
      final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider,
      final FilteredServerInventoryView serverInventoryView,
      final OverlordClient overlordClient,
      final CoordinatorClient coordinatorClient,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.druidNodeDiscoveryProvider = druidNodeDiscoveryProvider;
    this.serverInventoryView = serverInventoryView;
    this.overlordClient = overlordClient;
    this.coordinatorClient = coordinatorClient;
    this.jsonMapper = jsonMapper;
  }

  /**
   * Skips the columns the query doesn't read, when they cost something to compute: {@code is_leader} asks the
   * Coordinator and the Overlord for their leaders, {@code labels} is serialized to JSON, and {@code start_time} is
   * formatted. {@code sys.servers} is authorized with STATE READ, which reads no column.
   */
  @Override
  public Iterable<Object[]> getRows(final List<Filter> filters, @Nullable final Set<String> columns)
  {
    final Projection projection = new Projection(
        isRead(columns, "is_leader"),
        isRead(columns, "labels"),
        isRead(columns, "start_time")
    );
    final String coordinatorLeader = projection.readLeader ? findLeader(coordinatorClient.findCurrentLeader()) : "";
    final String overlordLeader = projection.readLeader ? findLeader(overlordClient.findCurrentLeader()) : "";
    final Iterator<DiscoveryDruidNode> druidServers = getDruidServers(druidNodeDiscoveryProvider);
    final List<Object[]> rows = new ArrayList<>();

    druidServers.forEachRemaining(discoveryDruidNode -> {
      final DataNodeService dataNodeService = discoveryDruidNode.getService(
          DataNodeService.DISCOVERY_SERVICE_KEY,
          DataNodeService.class
      );
      final boolean isDiscoverableDataServer = isDiscoverableDataServer(dataNodeService);
      final NodeRole serverRole = discoveryDruidNode.getNodeRole();

      if (isDiscoverableDataServer) {
        final DruidServer druidServer = serverInventoryView.getInventoryValue(
            discoveryDruidNode.getDruidNode().getHostAndPortToUse()
        );
        if (druidServer != null || NodeRole.HISTORICAL.equals(serverRole)) {
          // Build a row for the data server if that server is in the server view, or the node type is historical.
          // The historicals are usually supposed to be found in the server view. If some historicals are
          // missing, it could mean that there are some problems in them to announce themselves. We just fill
          // their status with nulls in this case.
          rows.add(buildRowForDiscoverableDataServer(discoveryDruidNode, druidServer, projection));
        } else {
          rows.add(buildRowForNonDataServer(discoveryDruidNode, null, projection));
        }
      } else if (NodeRole.COORDINATOR.equals(serverRole)) {
        final Long isLeader = projection.readLeader ? isLeader(discoveryDruidNode, coordinatorLeader) : null;
        rows.add(buildRowForNonDataServer(discoveryDruidNode, isLeader, projection));
      } else if (NodeRole.OVERLORD.equals(serverRole)) {
        final Long isLeader = projection.readLeader ? isLeader(discoveryDruidNode, overlordLeader) : null;
        rows.add(buildRowForNonDataServer(discoveryDruidNode, isLeader, projection));
      } else {
        rows.add(buildRowForNonDataServer(discoveryDruidNode, null, projection));
      }
    });

    return rows;
  }

  /**
   * Returns every discovered Druid service, of every node role.
   */
  public static Iterator<DiscoveryDruidNode> getDruidServers(final DruidNodeDiscoveryProvider discoveryProvider)
  {
    return Arrays.stream(NodeRole.values())
                 .flatMap(nodeRole -> discoveryProvider.getForNodeRole(nodeRole).getAllNodes().stream())
                 .collect(Collectors.toList())
                 .iterator();
  }

  /**
   * Builds the row of a service that serves no segments.
   *
   * @param isLeader whether the service leads its role, or null if its role has no leader or the query doesn't read
   *                 {@code is_leader}
   */
  private Object[] buildRowForNonDataServer(
      final DiscoveryDruidNode discoveryDruidNode,
      @Nullable final Long isLeader,
      final Projection projection
  )
  {
    final DruidNode node = discoveryDruidNode.getDruidNode();
    return new Object[]{
        node.getHostAndPortToUse(),
        node.getHost(),
        (long) node.getPlaintextPort(),
        (long) node.getTlsPort(),
        StringUtils.toLowerCase(discoveryDruidNode.getNodeRole().toString()),
        null,
        UNKNOWN_SIZE,
        UNKNOWN_SIZE,
        UNKNOWN_SIZE,
        isLeader,
        projection.readStartTime ? toStringOrNull(discoveryDruidNode.getStartTime()) : null,
        node.getVersion(),
        node.getBuildRevision(),
        projection.readLabels ? toJsonOrNull(node) : null,
        (long) discoveryDruidNode.getAvailableProcessors(),
        discoveryDruidNode.getTotalMemory()
    };
  }

  private Object[] buildRowForDiscoverableDataServer(
      final DiscoveryDruidNode discoveryDruidNode,
      @Nullable final DruidServer serverFromInventoryView,
      final Projection projection
  )
  {
    final DruidNode node = discoveryDruidNode.getDruidNode();
    final DruidServer druidServerToUse = serverFromInventoryView == null
                                         ? toDruidServer(discoveryDruidNode)
                                         : serverFromInventoryView;
    final long currentSize = serverFromInventoryView == null
                             ? UNKNOWN_SIZE
                             : serverFromInventoryView.getCurrSize();
    return new Object[]{
        node.getHostAndPortToUse(),
        node.getHost(),
        (long) node.getPlaintextPort(),
        (long) node.getTlsPort(),
        StringUtils.toLowerCase(discoveryDruidNode.getNodeRole().toString()),
        druidServerToUse.getTier(),
        currentSize,
        druidServerToUse.getMaxSize(),
        druidServerToUse.getStorageSize(),
        null,
        projection.readStartTime ? toStringOrNull(discoveryDruidNode.getStartTime()) : null,
        node.getVersion(),
        node.getBuildRevision(),
        projection.readLabels ? toJsonOrNull(node) : null,
        (long) discoveryDruidNode.getAvailableProcessors(),
        discoveryDruidNode.getTotalMemory()
    };
  }

  private static boolean isDiscoverableDataServer(@Nullable final DataNodeService dataNodeService)
  {
    return dataNodeService != null && dataNodeService.isDiscoverable();
  }

  private static DruidServer toDruidServer(final DiscoveryDruidNode discoveryDruidNode)
  {
    final DruidNode druidNode = discoveryDruidNode.getDruidNode();
    final DataNodeService dataNodeService = discoveryDruidNode.getService(
        DataNodeService.DISCOVERY_SERVICE_KEY,
        DataNodeService.class
    );
    if (isDiscoverableDataServer(dataNodeService)) {
      return new DruidServer(
          druidNode.getHostAndPortToUse(),
          druidNode.getHostAndPort(),
          druidNode.getHostAndTlsPort(),
          dataNodeService.getMaxSize(),
          dataNodeService.getStorageSize(),
          dataNodeService.getServerType(),
          dataNodeService.getTier(),
          dataNodeService.getPriority()
      );
    } else {
      throw DruidException.defensive("[%s] is not a discoverable data server", discoveryDruidNode);
    }
  }

  @Nullable
  private String toJsonOrNull(final DruidNode node)
  {
    return node.getLabels() == null ? null : JacksonUtils.writeValueAsString(jsonMapper, node.getLabels());
  }

  private static boolean isRead(@Nullable final Set<String> columns, final String column)
  {
    return columns == null || columns.contains(column);
  }

  private static Long isLeader(final DiscoveryDruidNode discoveryDruidNode, final String leader)
  {
    return leader.contains(discoveryDruidNode.getDruidNode().getHostAndPortToUse()) ? 1L : 0L;
  }

  /**
   * Returns the leader's URI, or an empty string if there's no leader or it can't be found, so that the table can
   * still be read.
   */
  private static String findLeader(final ListenableFuture<URI> leaderFuture)
  {
    try {
      return FutureUtils.getUnchecked(leaderFuture, true).toString();
    }
    catch (Exception ignored) {
      return "";
    }
  }

  @Nullable
  private static String toStringOrNull(@Nullable final Object object)
  {
    return object == null ? null : object.toString();
  }

  /**
   * The columns, among those that cost something to compute, that the query reads.
   */
  private static class Projection
  {
    private final boolean readLeader;
    private final boolean readLabels;
    private final boolean readStartTime;

    private Projection(final boolean readLeader, final boolean readLabels, final boolean readStartTime)
    {
      this.readLeader = readLeader;
      this.readLabels = readLabels;
      this.readStartTime = readStartTime;
    }
  }
}
