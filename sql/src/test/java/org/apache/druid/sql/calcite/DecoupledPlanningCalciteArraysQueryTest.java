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
import org.apache.druid.sql.calcite.NotYetSupported.Scope;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class DecoupledPlanningCalciteArraysQueryTest extends CalciteArraysQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Test
  public void testUnnestArrayOfNumbersAsStrings()
  {
    // MV_TO_ARRAY converts the numbers of an array to strings, so '1.10' is another value than 1.1.
    skipVectorize();
    testBuilder()
        .sql(
            """
                SELECT u, COUNT(*)
                FROM arrays
                CROSS JOIN UNNEST(MV_TO_ARRAY(arrayDouble)) AS t(u)
                WHERE u IN ('1.10', '2.2')
                GROUP BY u"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"2.2", 6L}
            )
        )
        .run();
  }

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  @Test
  public void testUnnestNullArray()
  {
    testBuilder()
        .sql(
            """
                SELECT m1, u
                FROM foo
                LEFT JOIN UNNEST(CAST(NULL AS VARCHAR ARRAY)) AS t(u) ON TRUE
                WHERE dim1 = 'abc'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{6.0f, null}))
        .run();
  }

  @Test
  public void testUnnestConstantWithOrdinality()
  {
    testQueryThrows(
        """
            SELECT *
            FROM UNNEST(ARRAY[1, 2]) WITH ORDINALITY""",
        invalidSqlIs("UNNEST WITH ORDINALITY is not supported")
    );
  }

  @Test
  public void testUnplannableUnnestUnsupportedOperator()
  {
    final String expectedError =
        "Query could not be planned. A possible reason is [SQL query requires 'ITEM' operator that is not supported.]";

    // In the array.
    assertQueryIsUnplannable(
        """
            SELECT d
            FROM foo
            CROSS JOIN UNNEST(ARRAY[ARRAY[dim1, dim2][1]]) AS t(d)""",
        expectedError
    );
    // In a filter on the unnested column, which becomes a part of the unnest datasource.
    assertQueryIsUnplannable(
        """
            SELECT d
            FROM foo
            CROSS JOIN UNNEST(ARRAY[dim1, dim2]) AS t(d)
            WHERE ARRAY[d, 'x'][1] = 'a'""",
        expectedError
    );
  }

  @Test
  public void testUnplannableAggregationOfSortedSubquery()
  {
    // The subquery works, so the message must not blame its sort.
    assertQueryIsUnplannable(
        """
            SELECT ARRAY_AGG(dim1 ORDER BY m1)
            FROM (
              SELECT *
              FROM (SELECT * FROM foo LIMIT 10)
              ORDER BY dim1
              LIMIT 3
            )""",
        "Query could not be planned. A possible reason is [Aggregation [ARRAY_AGG("
    );
  }
}
