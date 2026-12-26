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
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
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

  /**
   * The condition of the lower join can't use a virtual column, because the upper join reads the lower one without a query that defines it.
   */
  @Test
  public void testLowerJoinOnFilteredMultiValueColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, l.v, m.v
                FROM foo a
                LEFT JOIN lookup.lookyloo l ON MV_FILTER_ONLY(a.dim3, ARRAY['a']) = l.k
                LEFT JOIN lookup.lookyloo m ON a.dim2 = m.k"""
        )
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 3))
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa", "xa"},
                new Object[]{"10.1", null, null},
                new Object[]{"2", null, null},
                new Object[]{"1", null, "xa"},
                new Object[]{"def", null, "xabc"},
                new Object[]{"abc", null, null}
            )
        )
        .run();
  }

  /**
   * The window function needs a subquery for the rows of the join, but not for the rows of its left table.
   */
  @Test
  public void testWindowFunctionOverJoin()
  {
    testBuilder()
        .sql(
            """
                SELECT a.dim1, l.v, ROW_NUMBER() OVER (ORDER BY a.__time)
                FROM foo a
                JOIN lookup.lookyloo l ON a.dim2 = l.k
                WHERE a.m1 > 1"""
        )
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 3))
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", "xa", 1L},
                new Object[]{"def", "xabc", 2L}
            )
        )
        .run();
  }

  @MethodSource("provideQueryContexts")
  @ParameterizedTest(name = "{0}")
  @DecoupledTestConfig
  public void ensureDecoupledTestConfigAnnotationWorks(Map<String, Object> queryContext)
  {
    assertNotNull(queryFrameworkRule.getAnnotation(DecoupledTestConfig.class));
    assertNotNull(queryContext);
  }
}
