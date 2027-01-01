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

import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.server.coordinator.rules.ForeverLoadRule;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.indexing.MoreResources;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * Sorts the rows of a join by a column other than the time.
 * Two Historicals serve the ten segments of the left table, so the Broker has to merge partial results.
 */
public class JoinOrderByQueryTest extends EmbeddedClusterTestBase
{
  private final EmbeddedBroker broker = new EmbeddedBroker();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withEmbeddedDerbyAndZookeeper()
        .useLatchableEmitter()
        .addServer(overlord)
        .addServer(coordinator)
        .addServer(new EmbeddedIndexer())
        .addServer(broker)
        .addServer(new EmbeddedHistorical())
        .addServer(new EmbeddedHistorical().addProperty("druid.plaintextPort", "7083"));
  }

  @Test
  public void test_orderByNonTimeColumn_ofJoinWithSubquery()
  {
    // By default, both Historicals load all segments, so the Broker may query only one of them and merge nothing.
    cluster.callApi().onLeaderCoordinator(
        c -> c.updateRulesForDatasource(dataSource, List.of(new ForeverLoadRule(Map.of("_default_tier", 1), null)))
    );

    final Task task = MoreResources.Task.BASIC_INDEX.get().dataSource(dataSource).withId(IdUtils.getRandomId());
    cluster.callApi().runTask(task, overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(
        """
            jeans
            microwave
            plant pots
            shirt
            shirt
            spoon
            t-shirt
            television
            toys
            trousers""",
        cluster.runSql(
            """
                SELECT t.item
                FROM %s t
                INNER JOIN (
                  SELECT DISTINCT item
                  FROM %s
                ) s ON t.item = s.item
                ORDER BY t.item""",
            dataSource,
            dataSource
        )
    );
  }
}
