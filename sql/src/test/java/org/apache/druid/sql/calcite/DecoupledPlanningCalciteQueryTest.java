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
import org.apache.druid.error.DruidException;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class DecoupledPlanningCalciteQueryTest extends CalciteQueryTest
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

  @Override
  @Test
  @NotYetSupported(NotYetSupported.Modes.NOT_ENOUGH_RULES)
  public void testOrderByNullType()
  {
    super.testOrderByNullType();
  }

  /**
   * The operators that sort the rows can't return a multi-value string, so it must be computed after the sort.
   */
  @Test
  public void testScanAndSortThenGroupByMultiValueString()
  {
    // The GROUP BY over the window query cannot vectorize.
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT tag, SUM(m1)
                FROM (
                  SELECT CASE WHEN m1 > 2 THEN MV_APPEND(dim1, 'x') ELSE dim1 END AS tag, m1
                  FROM (SELECT dim1, m1 FROM foo LIMIT 4)
                  ORDER BY m1 DESC
                  LIMIT 3
                )
                GROUP BY tag"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", 4.0},
                new Object[]{"10.1", 2.0},
                new Object[]{"2", 3.0},
                new Object[]{"x", 7.0}
            )
        )
        .run();
  }

  /**
   * The second row has NULL, so it matches neither MV_CONTAINS nor its negation.
   * The function MV_CONTAINS returns false for it, so the negation must be computed by a filter, which runs after the sort.
   */
  @Test
  public void testScanAndSortThenFilterOnNegatedListFunction()
  {
    // Cannot vectorize outer query due to inlined inner query.
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  COUNT(*) FILTER (WHERE MV_CONTAINS(dim2, 'a')),
                  COUNT(*) FILTER (WHERE NOT MV_CONTAINS(dim2, 'a'))
                FROM (
                  SELECT *
                  FROM (SELECT dim2, m1 FROM foo LIMIT 4)
                  ORDER BY m1
                  LIMIT 3
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{1L, 1L}))
        .run();
  }

  /**
   * A filter matches a row if one of the values of the column does.
   * Before the sort, this condition would be NULL for rows with several values, and the filter would count 0 rows instead of 2.
   * So there is an error if the operators sort the rows, because they can't return the multi-value column.
   */
  @Test
  public void testScanAndSortThenFilterOnMultiValueColumn()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testBuilder()
            .sql(
                """
                    SELECT
                      COUNT(*) FILTER (WHERE dim3 = 'b'),
                      COUNT(*) FILTER (WHERE MV_LENGTH(dim3) = 2)
                    FROM (
                      SELECT *
                      FROM (SELECT dim3, m1 FROM foo LIMIT 5)
                      ORDER BY m1
                      LIMIT 4
                    )"""
            )
            .run()
    );
    Assertions.assertEquals(
        "Encountered a multi value column. Window processing does not support MVDs. "
        + "Consider using UNNEST or MV_TO_ARRAY.",
        e.getMessage()
    );
  }

  /**
   * If the scan sorts the rows, then it can return the multi-value column, and the filter runs after the sort.
   */
  @Test
  public void testScanSortedByTimeThenFilterOnMultiValueColumn()
  {
    // Cannot vectorize outer query due to inlined inner query.
    cannotVectorize();
    testBuilder()
        .sql(
            """
                SELECT
                  COUNT(*) FILTER (WHERE dim3 = 'b'),
                  COUNT(*) FILTER (WHERE MV_LENGTH(dim3) = 2)
                FROM (
                  SELECT dim3
                  FROM foo
                  ORDER BY __time
                  LIMIT 5
                )"""
        )
        .expectedResults(ImmutableList.of(new Object[]{2L, 2L}))
        .run();
  }
}
