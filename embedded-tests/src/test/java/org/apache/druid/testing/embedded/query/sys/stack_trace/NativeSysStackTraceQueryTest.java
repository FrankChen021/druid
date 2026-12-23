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

package org.apache.druid.testing.embedded.query.sys.stack_trace;

import com.fasterxml.jackson.core.type.TypeReference;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedDruidServer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nullable;
import javax.ws.rs.core.MediaType;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

public class NativeSysStackTraceQueryTest extends EmbeddedClusterTestBase
{
  private static final String BROKER_SERVICE = "test/broker";
  private static final String OVERLORD_SERVICE = "test/overlord";
  private static final String COORDINATOR_SERVICE = "test/coordinator";

  private final EmbeddedBroker broker = new EmbeddedBroker()
      .addProperty("druid.service", BROKER_SERVICE);

  private final EmbeddedOverlord overlord = new EmbeddedOverlord()
      .addProperty("druid.service", OVERLORD_SERVICE);

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator()
      .addProperty("druid.service", COORDINATOR_SERVICE);

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withZookeeper()
        .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
        .addServer(coordinator)
        .addServer(overlord)
        .addServer(broker);
  }

  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_stackTraceTable(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String brokerHost = host(broker);
    final String result = cluster.runSql(
        """
        SELECT server, service_name, node_roles, collected_at, thread_id,
          thread_state, daemon, priority, cpu_time_ns, user_cpu_time_ns, is_deadlocked, error_message
        FROM sys.stack_trace
        WHERE server = '%s' AND service_name = '%s'
        """,
        nativeQueryContext(plannerStrategy),
        brokerHost,
        BROKER_SERVICE
    );

    Assertions.assertFalse(result.isEmpty(), "The stack trace table should return broker threads");
    for (final String row : result.split("\\n")) {
      final String[] columns = row.split(",", -1);
      Assertions.assertEquals(brokerHost, columns[0]);
      Assertions.assertEquals(BROKER_SERVICE, columns[1]);
      Assertions.assertEquals("[broker]", columns[2]);
      Assertions.assertFalse(columns[3].isEmpty());
      assertLong(columns[4]);
      Assertions.assertFalse(columns[5].isEmpty());
      Assertions.assertTrue(columns[6].equals("0") || columns[6].equals("1"), row);
      assertLong(columns[7]);
      if (!columns[8].isEmpty()) {
        assertLong(columns[8]);
      }
      if (!columns[9].isEmpty()) {
        assertLong(columns[9]);
      }
      Assertions.assertTrue(columns[10].equals("0") || columns[10].equals("1"), row);
      Assertions.assertTrue(columns[11].isEmpty());
    }
  }

  /**
   * The Broker rejects a SQL query without a {@code server} filter when it checks the Scan it would send to every
   * service, after planning, so the check doesn't depend on the planner strategy.
   */
  @Test
  public void test_stackTraceTableRequiresServerFilter()
  {
    final RuntimeException exception = Assertions.assertThrows(
        RuntimeException.class,
        () -> cluster.runSql(
            """
            SELECT COUNT(*)
            FROM sys.stack_trace
            """,
            nativeQueryContext(QueryContexts.PlannerStrategy.COUPLED)
        )
    );
    Assertions.assertTrue(exception.getMessage().contains("400 Bad Request"), exception.getMessage());
    Assertions.assertTrue(
        exception.getMessage().contains("using '=' or 'IN' that applies directly to its scan"),
        exception.getMessage()
    );
  }

  /**
   * Queries filtered on {@code server} return exactly the rows of the servers that match, and a value that matches no
   * server returns no rows. This checks only the results; {@code SystemTableQueryClientTest} checks which services the
   * Broker contacts.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_stackTraceTableServerFilterReturnsOnlyMatchingServers(
      final QueryContexts.PlannerStrategy plannerStrategy
  )
  {
    final String brokerHost = host(broker);
    final String coordinatorHost = host(coordinator);

    Assertions.assertEquals(
        brokerHost,
        cluster.runSql(
            "SELECT DISTINCT server FROM sys.stack_trace WHERE server = '%s'",
            nativeQueryContext(plannerStrategy),
            brokerHost
        )
    );
    Assertions.assertEquals(
        String.join("\n", Stream.of(brokerHost, coordinatorHost).sorted().toList()),
        cluster.runSql(
            "SELECT DISTINCT server FROM sys.stack_trace WHERE server IN ('%s', '%s') ORDER BY server",
            nativeQueryContext(plannerStrategy),
            brokerHost,
            coordinatorHost
        )
    );
    Assertions.assertEquals(
        "",
        cluster.runSql(
            "SELECT DISTINCT server FROM sys.stack_trace WHERE server = 'unknown.host:1'",
            nativeQueryContext(plannerStrategy)
        )
    );
  }

  /**
   * A query on {@code sys.stack_trace} with a subquery on another native system table passes the planner's
   * authorization sanity check, which must account for system tables scanned inside subqueries. The {@code server}
   * filter is in the subquery on {@code sys.stack_trace}, so it applies directly to the stack-trace scan.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_stackTraceTableWithSystemTableSubquery(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        """
        SELECT COUNT(*) > 0
        FROM (SELECT server FROM sys.stack_trace WHERE server = '%s') t
        WHERE t.server IN (SELECT server FROM sys.server_properties WHERE property = 'druid.service')
        """,
        nativeQueryContext(plannerStrategy),
        host(broker)
    );

    Assertions.assertEquals("true", result.trim());
  }

  /**
   * Without {@code useDruidEngineForSystemTables}, a query with a subquery on {@code sys.server_properties} still
   * runs through the Broker's SQL interpreter.
   * <p>
   * This test lives with the {@code sys.stack_trace} tests because it guards the planner changes made for that table:
   * rejecting {@code sys.stack_trace} without the Druid engine must not break the interpreter fallback for other
   * system tables.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_serverPropertiesSubqueryWithoutDruidEngine(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        """
        SELECT server
        FROM sys.servers
        WHERE server IN (SELECT server FROM sys.server_properties WHERE property = 'druid.service')
        """,
        QueryContext.ofMap(
            QueryContextParameters.ENGINE,
            NativeSqlEngine.NAME,
            QueryContextParameters.PLANNER_STRATEGY,
            plannerStrategy
        )
    );

    Assertions.assertTrue(result.contains(host(broker)), result);
  }

  /**
   * With the Druid engine, a query that combines {@code sys.stack_trace} with a system table that only the Broker's SQL
   * interpreter serves goes to the interpreter as a whole, where reading {@code sys.stack_trace} fails with a user
   * error.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_stackTraceTableWithInterpreterOnlyTable(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    for (final String sql : List.of(
        """
        SELECT t.thread_name, s.supervisor_id
        FROM sys.stack_trace t
        JOIN sys.supervisors s ON t.thread_name = s.supervisor_id
        WHERE t.server = '%s'
        """,
        """
        SELECT supervisor_id
        FROM sys.supervisors
        WHERE supervisor_id IN (SELECT thread_name FROM sys.stack_trace WHERE server = '%s')
        """
    )) {
      assertDruidEngineRequired(
          Assertions.assertThrows(
              RuntimeException.class,
              () -> cluster.runSql(sql, nativeQueryContext(plannerStrategy), host(broker))
          )
      );
    }
  }

  /**
   * A native query sent to a service reads only that service's threads, whether it has no {@code server} filter or a
   * filter that accepts other servers.
   */
  @Test
  public void test_nativeQueryReadsOnlyContactedService()
  {
    final String brokerHost = host(broker);
    final String coordinatorHost = host(coordinator);
    for (final DimFilter filter : Arrays.asList(
        null,
        new InDimFilter("server", List.of(brokerHost, coordinatorHost), null)
    )) {
      final StatusResponseHolder response = postNativeQuery(coordinator, stackTraceQuery(filter));

      Assertions.assertEquals(HttpResponseStatus.OK, response.getStatus(), response.getContent());
      Assertions.assertTrue(response.getContent().contains(coordinatorHost), response.getContent());
      Assertions.assertFalse(response.getContent().contains(brokerHost), response.getContent());
    }
  }

  /**
   * A native query with an invalid {@code maxStackTraceFrameDepth} is rejected by a service other than the Broker, whose
   * query endpoint doesn't validate the context the way the Broker's does.
   */
  @Test
  public void test_nativeQueryRejectsInvalidDepth()
  {
    final StatusResponseHolder response = postNativeQuery(
        coordinator,
        stackTraceQuery(null).withOverriddenContext(invalidDepthContext())
    );

    Assertions.assertEquals(HttpResponseStatus.BAD_REQUEST, response.getStatus(), response.getContent());
    Assertions.assertTrue(response.getContent().contains("maxStackTraceFrameDepth"), response.getContent());
  }

  /**
   * A window-function query with a {@code server} filter returns the threads of that server with either planner.
   * The decoupled planner wraps the filtered table in a filtered datasource under the window query, so the Broker
   * must read the {@code server} filter from that datasource.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_windowFunctionWithServerFilter(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String brokerHost = host(broker);
    final String result = cluster.runSql(
        """
        SELECT server, ROW_NUMBER() OVER (ORDER BY thread_id)
        FROM sys.stack_trace
        WHERE server = '%s'
        LIMIT 3
        """,
        nativeQueryContext(plannerStrategy),
        brokerHost
    );

    Assertions.assertEquals(
        StringUtils.format("%1$s,1\n%1$s,2\n%1$s,3", brokerHost),
        result
    );
  }

  /**
   * A native window query on a service reads the table's rows without a cursor, and still takes
   * {@code maxStackTraceFrameDepth} from its context.
   */
  @Test
  public void test_nativeWindowQueryUsesMaxStackTraceFrameDepth() throws Exception
  {
    final ScanQuery scan = Druids.newScanQueryBuilder()
                                 .dataSource(new SystemTableDataSource("stack_trace"))
                                 .eternityInterval()
                                 .columns("thread_name", "stack")
                                 .build();
    final WindowOperatorQuery query = new WindowOperatorQuery(
        new QueryDataSource(scan),
        new MultipleIntervalSegmentSpec(List.of(Intervals.ETERNITY)),
        QueryContext.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH, 10).asMap(),
        RowSignature.builder().add("thread_name", ColumnType.STRING).add("stack", ColumnType.STRING).build(),
        List.of(),
        null
    );

    final StatusResponseHolder response = postNativeQuery(broker, query);

    Assertions.assertEquals(HttpResponseStatus.OK, response.getStatus(), response.getContent());
    final List<List<Object>> rows = broker.bindings().jsonMapper().readValue(
        response.getContent(),
        new TypeReference<>() {}
    );
    Assertions.assertFalse(rows.isEmpty(), response.getContent());
    // Some threads of the Broker, such as its HTTP threads, run more than 10 frames deep, so their stacks are cut at
    // exactly 10.
    final long maxFrames = rows.stream()
                               .mapToLong(row -> ((String) row.get(1)).split("\n\tat ", -1).length - 1)
                               .max()
                               .orElseThrow();
    Assertions.assertEquals(10, maxFrames, response.getContent());
  }

  /**
   * The typed builders reject an out-of-range value, so the invalid context is built with the parameter name.
   */
  private static Map<String, Object> invalidDepthContext()
  {
    return Map.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH.getName(), 5);
  }

  /**
   * Asserts that a SQL query failed with HTTP 400 and the {@code INVALID_INPUT} error that explains how to query
   * {@code sys.stack_trace}.
   */
  private static void assertDruidEngineRequired(final RuntimeException exception)
  {
    final String message = exception.getMessage();
    Assertions.assertTrue(message.contains("400 Bad Request"), message);
    Assertions.assertTrue(message.contains("INVALID_INPUT"), message);
    Assertions.assertTrue(
        message.contains(
            "sys.stack_trace can only be queried with the Druid engine: set the query context parameter "
            + "useDruidEngineForSystemTables to true and use the native SQL engine. The Druid engine must also be "
            + "enabled with druid.query.enableDruidEngineForSystemTables on all services."
        ),
        message
    );
  }

  private static String host(final EmbeddedDruidServer<?> server)
  {
    return server.bindings().selfNode().getHostAndPortToUse();
  }

  private static ScanQuery stackTraceQuery(@Nullable final DimFilter filter)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource("stack_trace"))
                 .eternityInterval()
                 .columns("server", "thread_name")
                 .filters(filter)
                 .build();
  }

  private StatusResponseHolder postNativeQuery(final EmbeddedDruidServer<?> server, final Query<?> query)
  {
    try {
      final Request request = new Request(HttpMethod.POST, URIs.toURL(getServerUrl(server) + "/druid/v2/"))
          .setContent(MediaType.APPLICATION_JSON, server.bindings().jsonMapper().writeValueAsBytes(query));
      return server.bindings()
                   .globalHttpClient()
                   .go(request, StatusResponseHandler.getInstance())
                   .get();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static void assertLong(final String value)
  {
    try {
      Long.parseLong(value);
    }
    catch (NumberFormatException e) {
      Assertions.fail("Expected a long value but got[" + value + "]", e);
    }
  }

  private static Map<String, Object> nativeQueryContext(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    return QueryContext.ofMap(
        QueryContextParameters.ENGINE,
        NativeSqlEngine.NAME,
        QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
        true,
        QueryContextParameters.PLANNER_STRATEGY,
        plannerStrategy
    );
  }
}
