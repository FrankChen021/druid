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

  @MethodSource("provideQueryContexts")
  @ParameterizedTest(name = "{0}")
  @DecoupledTestConfig
  public void ensureDecoupledTestConfigAnnotationWorks(Map<String, Object> queryContext)
  {
    assertNotNull(queryFrameworkRule.getAnnotation(DecoupledTestConfig.class));
    assertNotNull(queryContext);
  }

  /**
   * The Broker reads the left input as a subquery, so the limit of the join must limit it as well.
   */
  @Test
  public void testLimitOfLeftSubquery()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT sub.dim1, sub.cnt, lookyloo.v
                FROM (SELECT dim1, COUNT(*) AS cnt FROM foo GROUP BY dim1) sub
                LEFT JOIN lookup.lookyloo ON sub.dim1 = lookyloo.k
                ORDER BY sub.dim1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def", 1L, null},
                new Object[]{"abc", 1L, "xabc"}
            )
        )
        .run();
  }

  /**
   * The right table of a join is always a subquery, and the data servers can sort it by time.
   */
  @Test
  public void testLimitOfRightTable()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT foo.dim1, lookyloo.v
                FROM lookup.lookyloo
                RIGHT JOIN foo ON lookyloo.k = foo.dim2
                ORDER BY foo.__time
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa"},
                new Object[]{"10.1", null}
            )
        )
        .run();
  }
}
