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
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * Tests queries with several window functions that have different {@code PARTITION BY} columns.
 * Subclasses run the same queries on the other engines.
 */
public class CalciteWindowPartitionQueryTest extends BaseCalciteQueryTest
{
  @Test
  public void testFewerPartitionColumnsInLaterWindow()
  {
    assertRows(
        """
            SELECT
              dim2,
              dim1,
              SUM(SUM(m1)) OVER (PARTITION BY dim2, dim1) AS s1,
              SUM(SUM(m1)) OVER (PARTITION BY dim2) AS s2
            FROM foo
            GROUP BY dim2, dim1
            ORDER BY dim2, dim1""",
        new Object[]{null, "10.1", 2.0, 8.0},
        new Object[]{null, "abc", 6.0, 8.0},
        new Object[]{"", "2", 3.0, 3.0},
        new Object[]{"a", "", 1.0, 5.0},
        new Object[]{"a", "1", 4.0, 5.0},
        new Object[]{"abc", "def", 5.0, 5.0}
    );
  }

  @Test
  public void testMorePartitionColumnsInLaterWindow()
  {
    assertRows(
        """
            SELECT
              dim2,
              dim1,
              SUM(SUM(m1)) OVER (ORDER BY dim2, dim1) AS s1,
              SUM(SUM(m1)) OVER (PARTITION BY dim2 ORDER BY dim1) AS s2
            FROM foo
            GROUP BY dim2, dim1
            ORDER BY dim2, dim1""",
        new Object[]{null, "10.1", 2.0, 2.0},
        new Object[]{null, "abc", 8.0, 8.0},
        new Object[]{"", "2", 11.0, 3.0},
        new Object[]{"a", "", 12.0, 1.0},
        new Object[]{"a", "1", 16.0, 5.0},
        new Object[]{"abc", "def", 21.0, 5.0}
    );
  }

  /**
   * The window of {@code rn} needs the same order as the one of {@code c2}, but larger partitions.
   */
  @Test
  public void testMoreAndThenFewerPartitionColumns()
  {
    assertRows(
        """
            SELECT
              dim2,
              dim1,
              COUNT(*) OVER (PARTITION BY dim2) AS c1,
              COUNT(*) OVER (PARTITION BY dim2, dim1) AS c2,
              ROW_NUMBER() OVER (PARTITION BY dim2 ORDER BY dim1) AS rn,
              COUNT(*) OVER () AS c3
            FROM foo
            GROUP BY dim2, dim1
            ORDER BY dim2, dim1""",
        new Object[]{null, "10.1", 2L, 1L, 1L, 6L},
        new Object[]{null, "abc", 2L, 1L, 2L, 6L},
        new Object[]{"", "2", 1L, 1L, 1L, 6L},
        new Object[]{"a", "", 2L, 1L, 1L, 6L},
        new Object[]{"a", "1", 2L, 1L, 2L, 6L},
        new Object[]{"abc", "def", 1L, 1L, 1L, 6L}
    );
  }

  /**
   * The planners that can run window functions on this engine.
   */
  protected List<PlannerStrategy> plannerStrategies()
  {
    return ImmutableList.of(PlannerStrategy.COUPLED, PlannerStrategy.DECOUPLED);
  }

  private void assertRows(final String sql, final Object[]... expectedRows)
  {
    for (final PlannerStrategy plannerStrategy : plannerStrategies()) {
      testBuilder()
          .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
          .skipVectorize(true)
          .sql(sql)
          .expectedResults(ImmutableList.copyOf(expectedRows))
          .run();
    }
  }
}
