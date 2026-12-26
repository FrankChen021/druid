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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class DecoupledPlanningCalciteInsertDmlTest extends CalciteInsertDmlTest
{
  @RegisterExtension
  final DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    final QueryTestBuilder builder = decoupledExtension.testBuilder();
    // The expected plans contain the query context, so select the decoupled planner only in the planner config.
    builder.queryContext = QUERY_CONTEXT_DEFAULT;
    return builder;
  }

  /**
   * The decoupled planner supports the UNION of the original test, so this one needs another statement that can't be planned.
   */
  @Override
  @Test
  public void testSurfaceErrorsWhenInsertingThroughIncorrectSelectStatement()
  {
    assertQueryIsUnplannable(
        """
            INSERT INTO druid.dst
            SELECT dim1
            FROM foo
            WHERE ARRAY[dim1, dim2][1] = 'a'
            PARTITIONED BY ALL TIME""",
        "SQL query requires 'ITEM' operator that is not supported."
    );

    // Not using testIngestionQuery, so must set didTest manually to satisfy the check in tearDown.
    didTest = true;
  }
}
