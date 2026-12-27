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
import org.apache.druid.sql.calcite.NotYetSupported.Scope;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class DecoupledPlanningCalciteArraysQueryTest extends CalciteArraysQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  /**
   * The left side of the join has two segments.
   * The join would return the rows of its right side that have no match once for each of them,
   * so there has to be a subquery below the UNNEST.
   */
  @Test
  public void testRightJoinWithUnnestOfTwoSegments()
  {
    testBuilder()
        .sql(
            """
                SELECT q.dim1, q.u, l.k
                FROM (
                  SELECT
                    dim1,
                    u
                  FROM (SELECT dim1, dim2 FROM foo UNION ALL SELECT dim1, dim2 FROM foo2)
                  CROSS JOIN UNNEST(ARRAY[dim1, dim2]) AS t(u)
                  WHERE UPPER(dim1) <> 'ABC'
                ) q
                RIGHT JOIN lookup.lookyloo l ON q.u = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "a", "a"},
                new Object[]{"1", "a", "a"},
                new Object[]{"def", "abc", "abc"},
                new Object[]{null, null, "6"},
                new Object[]{null, null, "nosuchkey"}
            )
        )
        .run();
  }

  /**
   * The GROUP BY on the left side of the join is a subquery already, so the UNNEST needs none.
   */
  @Test
  public void testRightJoinWithGroupByOfUnnest()
  {
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT q.c, l.k
                FROM (
                  SELECT
                    u,
                    COUNT(*) AS c
                  FROM numfoo
                  CROSS JOIN UNNEST(ARRAY[dim2, dim4]) AS t(u)
                  WHERE UPPER(dim1) <> 'ABC'
                  GROUP BY u
                ) q
                RIGHT JOIN lookup.lookyloo l ON q.u = l.k"""
        )
        // The GROUP BY returns 5 rows.
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 5))
        .expectedResults(
            ImmutableList.of(
                new Object[]{5L, "a"},
                new Object[]{1L, "abc"},
                new Object[]{null, "6"},
                new Object[]{null, "nosuchkey"}
            )
        )
        .run();
  }

  /**
   * The native engine can sort the rows of a table only by time.
   * It can sort them by another column if a subquery reads the table, so the subquery below the UNNEST has to stay.
   */
  @Test
  public void testSortedJoinWithUnnestOfFilteredTable()
  {
    testBuilder()
        .sql(
            """
                SELECT f.dim1, l.v
                FROM foo f
                CROSS JOIN UNNEST(ARRAY[f.dim1, f.dim2]) AS u(x)
                JOIN lookup.lookyloo l ON u.x = l.k
                WHERE UPPER(f.dim1) <> '1'
                ORDER BY f.dim1 DESC"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"def", "xabc"},
                new Object[]{"abc", "xabc"},
                new Object[]{"", "xa"}
            )
        )
        .run();
  }
}
