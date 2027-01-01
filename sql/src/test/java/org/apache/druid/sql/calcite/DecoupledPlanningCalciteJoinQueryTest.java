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
import com.google.common.collect.ImmutableMap;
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

  @Test
  public void testFilterOnRightTableOfFirstLeftJoin()
  {
    // The filter turns the first LEFT JOIN into an INNER JOIN.
    // Otherwise, the join couldn't check the condition on "a" only.
    testBuilder()
        .sql(
            """
                SELECT a.m1, b.m1, c.m1
                FROM foo a
                LEFT JOIN foo b ON a.dim1 = b.dim1 AND a.m1 > 2
                LEFT JOIN foo c ON UPPER(b.dim2) = c.dim1
                WHERE b.m1 IS NOT NULL"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{3.0f, 3.0f, 1.0f},
                new Object[]{4.0f, 4.0f, null},
                new Object[]{5.0f, 5.0f, null},
                new Object[]{6.0f, 6.0f, null}
            )
        )
        .run();
  }

  @Test
  public void testSortMergeHintWithExpressionInFilter()
  {
    // Native queries only have broadcast joins, so the hint has no effect.
    // If the expression was computed below the join, the whole table would be a subquery with six rows.
    testBuilder()
        .sql(
            """
                SELECT /*+ sort_merge */ a.dim1, b.v, c.v
                FROM foo a, lookup.lookyloo b, lookup.lookyloo c
                WHERE LOWER(a.dim2) = b.k
                  AND b.k = c.k"""
        )
        .queryContext(ImmutableMap.of(QueryContextParameters.MAX_SUBQUERY_ROWS.getName(), 3))
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa", "xa"},
                new Object[]{"1", "xa", "xa"},
                new Object[]{"def", "xabc", "xabc"}
            )
        )
        .run();
  }

  @Test
  public void testCommaJoinsWithFilterOnMultiValueColumn()
  {
    // The filter on "dim3" must stay above the first join, because joins can't compare a column with several values in a row.
    testBuilder()
        .sql(
            """
                SELECT a.dim1, b.dim2, c.v
                FROM foo a, foo b, lookup.lookyloo c
                WHERE a.dim1 = b.dim1
                  AND a.dim3 = b.dim2
                  AND LOWER(b.dim2) = c.k"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"", "a", "xa"}))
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
