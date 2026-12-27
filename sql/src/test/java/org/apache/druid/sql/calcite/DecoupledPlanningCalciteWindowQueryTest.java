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

/**
 * Runs {@link CalciteWindowQueryTest} with the decoupled planner.
 */
public class DecoupledPlanningCalciteWindowQueryTest extends CalciteWindowQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor decoupledNotYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Test
  public void testWindowOverUnionOfTables()
  {
    testBuilder()
        .sql(
            """
                SELECT m1, SUM(m1) OVER (PARTITION BY m2)
                FROM (
                  SELECT
                    m1,
                    m2
                  FROM foo
                  WHERE m1 < 3
                  UNION ALL
                  SELECT
                    m1,
                    m2
                  FROM numfoo
                  WHERE m1 < 3
                )"""
        )
        .skipVectorize()
        .expectedResults(
            ImmutableList.of(
                new Object[]{1.0f, 2.0},
                new Object[]{1.0f, 2.0},
                new Object[]{2.0f, 4.0},
                new Object[]{2.0f, 4.0}
            )
        )
        .run();
  }

  /**
   * The window needs only the number of rows, so the projection between the window and the union has no columns.
   */
  @Test
  public void testWindowWithoutColumnsOverUnion()
  {
    testBuilder()
        .sql(
            """
                SELECT COUNT(*) OVER ()
                FROM (
                  SELECT dim1
                  FROM foo
                  WHERE m1 < 3
                  UNION ALL
                  SELECT dim2
                  FROM foo
                  WHERE m1 < 3
                  GROUP BY dim2
                )"""
        )
        .skipVectorize()
        .expectedResults(
            ImmutableList.of(
                new Object[]{4L},
                new Object[]{4L},
                new Object[]{4L},
                new Object[]{4L}
            )
        )
        .run();
  }

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }
}
