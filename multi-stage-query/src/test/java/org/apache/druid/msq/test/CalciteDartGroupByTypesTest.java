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

package org.apache.druid.msq.test;

import org.apache.druid.initialization.DruidModule;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

/**
 * Runs Dart queries whose GROUP BY returns another type than the SQL type of a column:
 * <ul>
 * <li>An ARRAY_AGG over FLOAT values is a FLOAT ARRAY in SQL, but Druid returns an ARRAY&lt;DOUBLE&gt;.</li>
 * <li>A sketch is still a sketch in SQL if Druid returns its estimate, which is a number.</li>
 * <li>A BIG_SUM is a VARCHAR in SQL, but Druid returns a complex value.</li>
 * </ul>
 * Both planners must return the same rows.
 * Only the queries that the default planner can't run correctly are tested with the decoupled planner alone.
 */
@SqlTestFrameworkConfig.ComponentSupplier(CalciteDartGroupByTypesTest.SketchComponentSupplier.class)
public class CalciteDartGroupByTypesTest extends BaseCalciteQueryTest
{
  public static class SketchComponentSupplier extends DartComponentSupplier
  {
    public SketchComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(
          super.getCoreModule(),
          new HllSketchModule(),
          new ArrayOfDoublesSketchModule()
      );
    }
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFloatArray(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT dim2, ARRAY_AGG(f1 / 3), ARRAY_AGG(DISTINCT f1)
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, "[0.033333333830038704,null]", "[null,0.10000000149011612]"},
            new Object[]{"", "[0.0]", "[0.0]"},
            new Object[]{"a", "[0.3333333333333333,null]", "[null,1.0]"},
            new Object[]{"abc", "[null]", "[null]"}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFloatArrayWithHavingExpressionAndLimit(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT ARRAY_AGG(f1 / 3), dim2 || 'x'
            FROM numfoo
            GROUP BY dim2
            HAVING COUNT(*) > 1
            ORDER BY dim2 DESC
            LIMIT 2""",
        List.of(
            new Object[]{"[0.3333333333333333,null]", "ax"},
            new Object[]{"[0.033333333830038704,null]", null}
        )
    );
  }

  /**
   * If the values were rounded to FLOAT, the filter would drop the row.
   */
  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFilterOnFloatArray(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT dim2, COUNT(*)
            FROM numfoo
            GROUP BY dim2
            HAVING ARRAY_OFFSET(ARRAY_AGG(f1 / 3), 0) = CAST(1 AS DOUBLE) / 3""",
        List.<Object[]>of(new Object[]{"a", 2L})
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testAggregateFloatArrays(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT ARRAY_CONCAT_AGG(a)
            FROM (SELECT dim2, ARRAY_AGG(f1 / 3) AS a FROM numfoo GROUP BY dim2)""",
        List.<Object[]>of(new Object[]{"[0.033333333830038704,null,0.0,0.3333333333333333,null,null]"})
    );
  }

  /**
   * The grouping key has the SQL type, so its values are rounded to FLOAT.
   */
  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testGroupByFloatArray(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT a, COUNT(*)
            FROM (SELECT dim2, ARRAY_AGG(DISTINCT f1 / 3) AS a FROM numfoo GROUP BY dim2)
            GROUP BY a""",
        List.of(
            new Object[]{"[null]", 1L},
            new Object[]{"[null,0.033333335]", 1L},
            new Object[]{"[null,0.33333334]", 1L},
            new Object[]{"[0.0]", 1L}
        )
    );
  }

  /**
   * The HAVING must see the values that Druid returns, which aren't rounded to FLOAT.
   * The join must see the SQL type on both sides, because only the left side comes from a GROUP BY.
   * The default planner returns no rows.
   */
  @Test
  public void testSortMergeJoinOnFloatArray()
  {
    testQuery(
        PlannerStrategy.DECOUPLED,
        """
            SELECT x.dim2, y.dim1
            FROM (
              SELECT
                dim2,
                ARRAY_AGG(DISTINCT f1 / 3) AS a
              FROM numfoo
              WHERE f1 IS NOT NULL
              GROUP BY dim2
              HAVING ARRAY_OFFSET(ARRAY_AGG(DISTINCT f1 / 3), 0) = CAST(1 AS DOUBLE) / 3
            ) x
            JOIN (SELECT dim1, ARRAY[f1 / 3] AS a FROM numfoo) y
            ON x.a = y.a""",
        List.<Object[]>of(new Object[]{"a", ""})
    );
  }

  /**
   * The second GROUP BY must get the sums as strings.
   * The default planner fails, because it can't group by the complex values.
   */
  @Test
  public void testGroupByBigSum()
  {
    testQuery(
        PlannerStrategy.DECOUPLED,
        """
            SELECT s, COUNT(*)
            FROM (SELECT dim2, BIG_SUM(m1) AS s FROM foo GROUP BY dim2)
            GROUP BY s""",
        List.of(
            new Object[]{"3.000000000", 1L},
            new Object[]{"5.000000000", 2L},
            new Object[]{"8.000000000", 1L}
        )
    );
  }

  /**
   * The join must get the sums as strings.
   * The default planner returns NULL for them.
   */
  @Test
  public void testSortMergeJoinWithBigSum()
  {
    testQuery(
        PlannerStrategy.DECOUPLED,
        """
            SELECT x.dim2, x.s
            FROM (SELECT dim2, BIG_SUM(m1) AS s FROM foo GROUP BY dim2) x
            JOIN foo y ON x.dim2 = y.dim2""",
        List.of(
            new Object[]{"", "3.000000000"},
            new Object[]{"a", "5.000000000"},
            new Object[]{"a", "5.000000000"},
            new Object[]{"abc", "5.000000000"}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testSketchEstimate(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT dim2, DS_TUPLE_DOUBLES(dim1, m1), DS_HLL(dim1)
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, "2.0", "2"},
            new Object[]{"", "1.0", "1"},
            new Object[]{"a", "1.0", "1"},
            new Object[]{"abc", "1.0", "1"}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testSketchEstimateWithHavingExpressionAndLimit(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT DS_HLL(dim1), dim2 || 'x'
            FROM numfoo
            GROUP BY dim2
            HAVING COUNT(*) > 1
            ORDER BY dim2 DESC
            LIMIT 2""",
        List.of(
            new Object[]{"1", "ax"},
            new Object[]{"2", null}
        )
    );
  }

  private void testQuery(PlannerStrategy plannerStrategy, String sql, List<Object[]> expectedResults)
  {
    new QueryTestBuilder(new CalciteTestConfig(true))
        .queryContext(
            QueryContext.builder()
                        .put(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy)
                        .put(QueryContextParameters.SQL_JOIN_ALGORITHM, JoinAlgorithm.SORT_MERGE)
                        // Makes DS_HLL return its estimate. DS_TUPLE_DOUBLES always does.
                        .put(QueryContextParameters.SQL_FINALIZE_OUTER_SKETCHES, true)
                        .put(QueryContextParameters.DEBUG, true)
                        .toMap()
        )
        .skipVectorize(true)
        .sql(sql)
        .expectedResults(expectedResults)
        .run();
  }
}
