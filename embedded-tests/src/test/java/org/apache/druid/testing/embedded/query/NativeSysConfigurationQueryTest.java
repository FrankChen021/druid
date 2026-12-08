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

package org.apache.druid.testing.embedded.query;

import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.Set;

public class NativeSysConfigurationQueryTest extends EmbeddedClusterTestBase
{
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord()
      .addProperty("druid.indexer.tasklock.batchAllocationNumThreads", "0");
  private final EmbeddedBroker broker = new EmbeddedBroker()
      .addProperty("druid.server.hiddenProperties", "[\"password\",\"secret\",\"token\",\"key\"]")
      .addProperty("druid.server.maxSize", "2MiB");
  private final EmbeddedHistorical historical = new EmbeddedHistorical();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer();
  private final EmbeddedRouter router = new EmbeddedRouter();

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .useLatchableEmitter()
                               .addCommonProperty("druid.centralizedDatasourceSchema.enabled", "true")
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .addServer(coordinator)
                               .addServer(overlord)
                               .addServer(broker)
                               .addServer(historical)
                               .addServer(indexer)
                               .addServer(router);
  }

  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testConfigurationFansOutToAllNodes(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        "SELECT COUNT(DISTINCT server), COUNT(DISTINCT service_name) FROM sys.configurations "
        + "WHERE property = 'druid.service' AND status = 'AVAILABLE'",
        nativeQueryContext(plannerStrategy)
    );
    Assertions.assertEquals("6,6", result);
  }

  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testTaskLockDefaultsAndExplicitValues(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        "SELECT property, value_source, effective_value, default_value, is_changed, status FROM sys.configurations "
        + "WHERE service_name = 'druid/overlord' AND property IN "
        + "('druid.indexer.tasklock.batchAllocationNumThreads', 'druid.indexer.tasklock.forceTimeChunkLock') "
        + "ORDER BY property",
        nativeQueryContext(plannerStrategy)
    );
    Assertions.assertEquals(
        "druid.indexer.tasklock.batchAllocationNumThreads,PROPERTY,1,5,1,AVAILABLE\n"
        + "druid.indexer.tasklock.forceTimeChunkLock,DEFAULT,true,true,0,AVAILABLE",
        result
    );
  }

  /**
   * The configurations used to load extensions and modules are bound only in the startup injector.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testStartupConfigurationsAreIncluded(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    Assertions.assertEquals(
        "[],[],0,AVAILABLE",
        cluster.runSql(
            "SELECT effective_value, default_value, is_changed, status FROM sys.configurations "
            + "WHERE service_name = 'druid/broker' AND property = 'druid.modules.excludeList'",
            nativeQueryContext(plannerStrategy)
        )
    );
  }

  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testJsonCollectionsAndReadableBytes(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        "SELECT JSON_VALUE(PARSE_JSON(effective_value), '$[0]'), "
        + "JSON_VALUE(PARSE_JSON(effective_value), '$[1]'), "
        + "JSON_VALUE(PARSE_JSON(effective_value), '$[2]'), "
        + "JSON_VALUE(PARSE_JSON(effective_value), '$[3]') FROM sys.configurations "
        + "WHERE service_name = 'druid/broker' AND property = 'druid.server.hiddenProperties'",
        nativeQueryContext(plannerStrategy)
    );
    // A Set has no prescribed iteration order. All members must survive native transport and JSON extraction.
    Assertions.assertEquals(Set.of("password", "secret", "token", "key"), Set.of(result.split(",")));
    Assertions.assertEquals(
        "2.00 MiB",
        cluster.runSql(
            "SELECT effective_value FROM sys.configurations "
            + "WHERE service_name = 'druid/broker' AND property = 'druid.server.maxSize'",
            nativeQueryContext(plannerStrategy)
        )
    );
    Assertions.assertEquals(
        "PT10M",
        cluster.runSql(
            "SELECT effective_value FROM sys.configurations "
            + "WHERE service_name = 'druid/coordinator' AND property = 'druid.manager.rules.alertThreshold'",
            nativeQueryContext(plannerStrategy)
        )
    );
    Assertions.assertEquals(
        "VARCHAR",
        cluster.runSql(
            "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'sys' "
            + "AND TABLE_NAME = 'configurations' AND COLUMN_NAME = 'effective_value'",
            nativeQueryContext(plannerStrategy)
        )
    );
  }

  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testHttpPropertiesAppearOnceAndBindingColumnIsAbsent(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String[] counts = cluster.runSql(
        "SELECT COUNT(*), COUNT(DISTINCT property) FROM sys.configurations "
        + "WHERE service_name = 'druid/broker' AND property LIKE 'druid.broker.http.%%'",
        nativeQueryContext(plannerStrategy)
    ).split(",");
    Assertions.assertTrue(Long.parseLong(counts[0]) > 0);
    Assertions.assertEquals(counts[0], counts[1]);
    Assertions.assertEquals(
        "",
        cluster.runSql(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'sys' "
            + "AND TABLE_NAME = 'configurations' AND COLUMN_NAME = 'binding'",
            nativeQueryContext(plannerStrategy)
        )
    );
  }

  /**
   * Checks that the rows of every service are consistent with each other.
   * Each query selects the rows that break one rule, so it must return no rows.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {
      // Every property is read, so no row is an error, or unsupported.
      "error_message IS NOT NULL OR status NOT IN ('AVAILABLE', 'NOT_INITIALIZED')",
      // A value equal to its default is written the same way.
      "is_changed = 0 AND default_value <> effective_value",
      // A value written the same way as its default is equal to it.
      "is_changed = 1 AND default_value = effective_value",
      // A known default can be compared with the value.
      "status = 'AVAILABLE' AND default_value IS NOT NULL AND is_changed IS NULL",
      // The value of a configuration that is not initialized is unknown.
      "status = 'NOT_INITIALIZED' AND (effective_value IS NOT NULL OR is_changed IS NOT NULL)",
      // A property with a configured value comes from that property.
      "value_source = 'DEFAULT' AND configured_value IS NOT NULL",
      "value_source = 'PROPERTY' AND configured_value IS NULL AND is_redacted = 0",
      // A redacted value is hidden, or shown only with its sensitive parts masked.
      // runSql formats the SQL, so the LIKE wildcards are escaped.
      "is_redacted = 1 AND effective_value IS NOT NULL AND effective_value NOT LIKE '%%<masked>%%'",
      "is_redacted = 1 AND configured_value IS NOT NULL AND configured_value NOT LIKE '%%<masked>%%'"
  })
  public void testNoInconsistentRows(final String condition)
  {
    Assertions.assertEquals(
        "",
        cluster.runSql(
            "SELECT server, property, config_class, default_value, configured_value, effective_value "
            + "FROM sys.configurations WHERE " + condition,
            nativeQueryContext(QueryContexts.PlannerStrategy.COUPLED)
        )
    );
  }

  @Test
  public void testNoDuplicateRows()
  {
    Assertions.assertEquals(
        "",
        cluster.runSql(
            "SELECT server, property, config_class, COUNT(*) FROM sys.configurations "
            + "GROUP BY server, property, config_class HAVING COUNT(*) > 1",
            nativeQueryContext(QueryContexts.PlannerStrategy.COUPLED)
        )
    );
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
