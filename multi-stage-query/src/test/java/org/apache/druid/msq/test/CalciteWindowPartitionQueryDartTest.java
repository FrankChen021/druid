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

package org.apache.druid.msq.test;

import com.google.common.collect.ImmutableList;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteWindowPartitionQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * Runs {@link CalciteWindowPartitionQueryTest} on Dart.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public class CalciteWindowPartitionQueryDartTest extends CalciteWindowPartitionQueryTest
{
  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .skipVectorize(true)
        .verifyNativeQueries(xs -> false);
  }

  /**
   * Both windows need the same order. With several partitions per worker, the shuffle before the second window loses it,
   * so that window has to sort its rows again.
   */
  @Test
  public void testOrderOfLaterWindowWithSeveralPartitionsPerWorker()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, 4))
        .sql(
            """
                SELECT
                  MAX(row_count) AS rows_of_largest_channel,
                  COUNT(*) FILTER (WHERE previous_time > __time) AS rows_in_wrong_order
                FROM (
                  SELECT
                    __time,
                    COUNT(*) OVER (PARTITION BY channel ORDER BY isRobot, __time) AS row_count,
                    LAG(__time) OVER (PARTITION BY channel, isRobot ORDER BY __time) AS previous_time
                  FROM wikipedia
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{11549L, 0L}))
        .run();
  }

  /**
   * The decoupled planner can't plan window functions on Dart yet.
   */
  @Override
  protected List<PlannerStrategy> plannerStrategies()
  {
    return ImmutableList.of(PlannerStrategy.COUPLED);
  }
}
