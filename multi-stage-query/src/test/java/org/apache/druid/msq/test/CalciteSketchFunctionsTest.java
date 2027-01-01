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
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.datasketches.theta.SketchModule;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.sql.calcite.util.SqlTestFramework;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

/**
 * Runs queries with functions over sketches on the native engine. Subclasses run them on the other engines.
 *
 * Functions such as DS_GET_QUANTILE only exist as post aggregators, so the query that builds the sketch has to compute them.
 * Both planners must return the same rows. Queries that the default planner can't run are only tested with the decoupled one.
 */
@SqlTestFrameworkConfig.ComponentSupplier(CalciteSketchFunctionsTest.SketchComponentSupplier.class)
public class CalciteSketchFunctionsTest extends BaseCalciteQueryTest
{
  public static class SketchComponentSupplier extends SqlTestFramework.StandardComponentSupplier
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
          new ArrayOfDoublesSketchModule(),
          new DoublesSketchModule(),
          new HllSketchModule(),
          new SketchModule()
      );
    }
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFunctions(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT
              dim2,
              DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5),
              DS_GET_QUANTILES(DS_QUANTILES_SKETCH(m1), 0.1, 0.9),
              DS_HISTOGRAM(DS_QUANTILES_SKETCH(m1), 2, 4),
              DS_TUPLE_DOUBLES_METRICS_SUM_ESTIMATE(DS_TUPLE_DOUBLES(dim1, m1, 1024))
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, 2.0, "[2.0,6.0]", "[1.0,0.0,1.0]", "[8.0]"},
            new Object[]{"", 3.0, "[3.0,3.0]", "[0.0,1.0,0.0]", "[3.0]"},
            new Object[]{"a", 1.0, "[1.0,4.0]", "[1.0,1.0,0.0]", "[4.0]"},
            new Object[]{"abc", 5.0, "[5.0,5.0]", "[0.0,0.0,1.0]", "[5.0]"}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testSetFunctions(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT
              dim2,
              HLL_SKETCH_ESTIMATE(HLL_SKETCH_UNION(DS_HLL(dim1), DS_HLL(dim3)), true),
              THETA_SKETCH_ESTIMATE(THETA_SKETCH_UNION(DS_THETA(dim1, 1024), DS_THETA(dim3, 1024))),
              THETA_SKETCH_ESTIMATE(THETA_SKETCH_NOT(DS_THETA(dim1, 1024), DS_THETA(dim2, 1024))),
              DS_TUPLE_DOUBLES_METRICS_SUM_ESTIMATE(
                DS_TUPLE_DOUBLES_UNION(DS_TUPLE_DOUBLES(dim1, m1, 1024), DS_TUPLE_DOUBLES(dim2, m1, 1024))
              )
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, 4.0, 4.0, 2.0, "[8.0]"},
            new Object[]{"", 2.0, 2.0, 1.0, "[3.0]"},
            new Object[]{"a", 3.0, 3.0, 1.0, "[9.0]"},
            new Object[]{"abc", 1.0, 1.0, 1.0, "[10.0]"}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testMixedWithOtherExpressions(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT
              dim2 || 'x',
              DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) * 2,
              COUNT(*) + 1,
              dim2,
              DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5),
              DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5),
              CASE WHEN DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) > 2 THEN 'high' ELSE 'low' END
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, 4.0, 3L, null, 2.0, 2.0, "low"},
            new Object[]{"x", 6.0, 2L, "", 3.0, 3.0, "high"},
            new Object[]{"ax", 2.0, 3L, "a", 1.0, 1.0, "low"},
            new Object[]{"abcx", 10.0, 2L, "abc", 5.0, 5.0, "high"}
        )
    );
  }

  /**
   * HLL_SKETCH_ESTIMATE also exists as an expression, so the default planner makes one expression of the whole string.
   * The expression rounds the estimate to a whole number, but the post aggregator would return 2.0.
   */
  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFunctionWithExpression(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT
              dim2,
              HLL_SKETCH_ESTIMATE(DS_HLL(dim1), true) || 'x',
              DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5)
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, "2x", 2.0},
            new Object[]{"", "1x", 3.0},
            new Object[]{"a", "1x", 1.0},
            new Object[]{"abc", "1x", 5.0}
        )
    );
  }

  /**
   * The post aggregator can't take NULL as the rounding flag, but the expression can. It doesn't round then.
   */
  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testNullAsRoundingFlag(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT dim2, HLL_SKETCH_ESTIMATE(DS_HLL(m1), NULL)
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, 2.000000004967054},
            new Object[]{"", 1.0},
            new Object[]{"a", 2.000000004967054},
            new Object[]{"abc", 1.0}
        )
    );
  }

  /**
   * The functions need the sketches, though DS_HLL returns its estimate here.
   */
  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFinalizedSketch(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        true,
        """
            SELECT
              dim2,
              DS_HLL(dim1),
              HLL_SKETCH_ESTIMATE(DS_HLL(dim1), true),
              THETA_SKETCH_ESTIMATE(DS_THETA(dim1, 1024)),
              DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5)
            FROM numfoo
            GROUP BY dim2""",
        List.of(
            new Object[]{null, "2", 2.0, 2.0, 2.0},
            new Object[]{"", "1", 1.0, 1.0, 3.0},
            new Object[]{"a", "1", 1.0, 1.0, 1.0},
            new Object[]{"abc", "1", 1.0, 1.0, 5.0}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testWithoutGroupingKey(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5), HLL_SKETCH_ESTIMATE(DS_HLL(dim1), true)
            FROM numfoo""",
        List.<Object[]>of(new Object[]{3.0, 5.0})
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testOrderByFunction(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT dim2, COUNT(*)
            FROM numfoo
            GROUP BY dim2
            HAVING MAX(m1) > 3
            ORDER BY DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) DESC
            LIMIT 2""",
        List.of(
            new Object[]{"abc", 1L},
            new Object[]{null, 2L}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testFilterOnFunction(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT dim2, q
            FROM (SELECT dim2, DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) AS q FROM numfoo GROUP BY dim2)
            WHERE q > 2""",
        List.of(
            new Object[]{"", 3.0},
            new Object[]{"abc", 5.0}
        )
    );
  }

  @Test
  public void testHavingOnFunction()
  {
    testQuery(
        PlannerStrategy.DECOUPLED,
        """
            SELECT dim2, COUNT(*)
            FROM numfoo
            GROUP BY dim2
            HAVING DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) > 1 AND COUNT(*) = 1
            ORDER BY dim2 DESC""",
        List.of(
            new Object[]{"abc", 1L},
            new Object[]{"", 1L}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testGroupByFunction(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT q, SUM(c)
            FROM (
              SELECT
                dim2,
                COUNT(*) AS c,
                DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) AS q
              FROM numfoo
              GROUP BY dim2
            )
            GROUP BY q""",
        List.of(
            new Object[]{1.0, 2L},
            new Object[]{2.0, 2L},
            new Object[]{3.0, 1L},
            new Object[]{5.0, 1L}
        )
    );
  }

  @EnumSource(PlannerStrategy.class)
  @ParameterizedTest
  public void testJoinOnSubqueryWithFunction(PlannerStrategy plannerStrategy)
  {
    testQuery(
        plannerStrategy,
        """
            SELECT n.dim1, x.q
            FROM foo n
            JOIN (SELECT dim2, DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5) AS q FROM numfoo GROUP BY dim2) x
            ON n.dim2 = x.dim2""",
        List.of(
            new Object[]{"", 1.0},
            new Object[]{"2", 3.0},
            new Object[]{"1", 1.0},
            new Object[]{"def", 5.0}
        )
    );
  }

  @Test
  public void testFunctionOnSubqueryWithLimit()
  {
    testQuery(
        PlannerStrategy.DECOUPLED,
        """
            SELECT dim2, DS_GET_QUANTILE(s, 0.5)
            FROM (
              SELECT
                dim2,
                DS_QUANTILES_SKETCH(m1) AS s
              FROM numfoo
              GROUP BY dim2
              ORDER BY dim2 DESC
              LIMIT 3
            )
            WHERE dim2 <> 'a'""",
        List.of(
            new Object[]{"abc", 5.0},
            new Object[]{"", 3.0}
        )
    );
  }

  /**
   * The default planner returns wrong rows.
   */
  @Test
  public void testUnnest()
  {
    testQuery(
        PlannerStrategy.DECOUPLED,
        """
            SELECT dim2, DS_GET_QUANTILE(s, 0.5), u
            FROM (SELECT dim2, DS_QUANTILES_SKETCH(m1) AS s FROM numfoo GROUP BY dim2),
            UNNEST(ARRAY[DS_GET_QUANTILE(s, 0.1), DS_GET_QUANTILE(s, 0.9)]) AS t(u)""",
        List.of(
            new Object[]{null, 2.0, 2.0},
            new Object[]{null, 2.0, 6.0},
            new Object[]{"", 3.0, 3.0},
            new Object[]{"", 3.0, 3.0},
            new Object[]{"a", 1.0, 1.0},
            new Object[]{"a", 1.0, 4.0},
            new Object[]{"abc", 5.0, 5.0},
            new Object[]{"abc", 5.0, 5.0}
        )
    );
  }

  private void testQuery(PlannerStrategy plannerStrategy, String sql, List<Object[]> expectedResults)
  {
    testQuery(plannerStrategy, false, sql, expectedResults);
  }

  private void testQuery(
      PlannerStrategy plannerStrategy,
      boolean finalizeOuterSketches,
      String sql,
      List<Object[]> expectedResults
  )
  {
    testBuilder()
        .queryContext(
            QueryContext.builder()
                        .put(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy)
                        .put(QueryContextParameters.SQL_FINALIZE_OUTER_SKETCHES, finalizeOuterSketches)
                        .put(QueryContextParameters.DEBUG, true)
                        .toMap()
        )
        .skipVectorize(true)
        .sql(sql)
        .expectedResults(expectedResults)
        .run();
  }
}
