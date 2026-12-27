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

package org.apache.druid.sql.calcite;

import com.google.common.collect.ImmutableList;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class DecoupledPlanningCalciteJoinQueryTest extends CalciteJoinQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  @MethodSource("provideQueryContexts")
  @ParameterizedTest(name = "{0}")
  @DecoupledTestConfig
  public void ensureDecoupledTestConfigAnnotationWorks(Map<String, Object> queryContext)
  {
    assertNotNull(queryFrameworkRule.getAnnotation(DecoupledTestConfig.class));
    assertNotNull(queryContext);
  }

  /**
   * The default planner can't plan this query.
   */
  @Test
  public void testInnerJoinOnKeyAndValueOfLookup()
  {
    testBuilder()
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim1 = l.k AND l.v = 'x' || t.dim1"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", "xabc"}))
        .run();
  }

  @Test
  public void testUnnestAboveFilterOnLookupValue()
  {
    // Only the filter needs the lookup, so the join must not become a filter on the left table.
    testBuilder()
        .sql(
            """
                SELECT t.dim1, u.x
                FROM foo t
                JOIN lookup.lookyloo l ON t.dim1 = l.k
                CROSS JOIN UNNEST(ARRAY[t.dim1, t.dim2]) AS u(x)
                WHERE l.v = 'x' || t.dim1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", "abc"},
                new Object[]{"abc", null}
            )
        )
        .run();
  }
}
