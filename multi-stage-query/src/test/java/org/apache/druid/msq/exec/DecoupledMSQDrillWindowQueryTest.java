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

package org.apache.druid.msq.exec;

import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Runs {@link MSQDrillWindowQueryTest} with the decoupled planner.
 */
public class DecoupledMSQDrillWindowQueryTest extends MSQDrillWindowQueryTest
{
  @Override
  protected Map<String, Object> getQueryContext()
  {
    return QueryContext.builder()
                       .putAll(super.getQueryContext())
                       .put(QueryContextParameters.PLANNER_STRATEGY, PlannerStrategy.DECOUPLED)
                       .toMap();
  }

  /**
   * The LAG in this query has no ORDER BY, so the result depends on the order in which the window gets the rows.
   */
  @Override
  @DrillTest("druid_queries/over_clause_only_partitioning/single_over_multiple_partition_columns")
  @Test
  public void test_over_clause_with_only_partitioning_single_over_multiple_partition_columns()
  {
    useSingleWorker();
    windowQueryTest();
  }
}
