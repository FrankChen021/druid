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
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteTimeConditionQueryTest;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Runs {@link CalciteTimeConditionQueryTest} with Dart and the decoupled planner.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public class DecoupledDartCalciteTimeConditionQueryTest extends CalciteTimeConditionQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED_DART);

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  /**
   * The time condition does not apply to the broadcast table, because the join reads it directly.
   * With a filter on the table, it would.
   * Broadcast joins support the condition on the right table, so it stays in the join.
   */
  @Test
  public void testBroadcastHintWithConditionOnRightTable()
  {
    testBuilder()
        .queryContext(
            QueryContext.ofMap(
                QueryContextParameters.SQL_JOIN_ALGORITHM,
                JoinAlgorithm.SORT_MERGE,
                QueryContextParameters.SQL_TIME_CONDITION,
                "2000-01-01/2001-01-02"
            )
        )
        .sql(
            """
                SELECT /*+ broadcast */ COUNT(*)
                FROM foo l
                LEFT JOIN broadcast r ON l.cnt = r.cnt AND r.dim4 = 'b'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{12L}))
        .run();
  }
}
