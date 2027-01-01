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
import org.apache.druid.sql.calcite.CalcitePollingLookupJoinTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.junit.jupiter.api.Test;

/**
 * Runs {@link CalcitePollingLookupJoinTest} with Dart.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartCalcitePollingLookupJoinTest.DartPollingLookupComponentSupplier.class)
public class DartCalcitePollingLookupJoinTest extends CalcitePollingLookupJoinTest
{
  public static class DartPollingLookupComponentSupplier extends AbstractDartComponentSupplier
  {
    public DartPollingLookupComponentSupplier(final TempDirProducer tempDirProducer)
    {
      super(new PollingLookupComponentSupplier(tempDirProducer));
    }
  }

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .skipVectorize(true)
        .verifyNativeQueries(new VerifyMSQSupportedNativeQueriesPredicate());
  }

  /**
   * Only the decoupled planner supports a condition on the value of a lookup.
   * The join can't use the lookup directly then, because a lookup only finds entries by their key.
   */
  @Test
  public void testInnerJoinOnValue()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, PlannerStrategy.DECOUPLED))
        .sql(
            """
                SELECT t.dim1, l.k
                FROM foo t
                JOIN lookup.kafka l ON 'x' || t.dim2 = l.v"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "a"},
                new Object[]{"1", "a"},
                new Object[]{"def", "abc"}
            )
        )
        .run();
  }
}
