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
   * A filter makes the left table a subquery, so the limit must reach it as well.
   */
  @Test
  public void testLimitOfFilteredLeftTable()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT sub.dim1, lookyloo.v
                FROM (
                  SELECT *
                  FROM foo
                  WHERE m1 > 3
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim2 = lookyloo.k
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", "xa"},
                new Object[]{"def", "xabc"}
            )
        )
        .run();
  }

  /**
   * An expression in the join condition also makes the left table a subquery.
   */
  @Test
  public void testLimitOfLeftTableWithExpression()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT foo.dim1, lookyloo.v
                FROM foo
                LEFT JOIN lookup.lookyloo ON SUBSTRING(foo.dim2, 1, 1) = lookyloo.k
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

  /**
   * The same goes for a constant, if the join condition uses it.
   */
  @Test
  public void testLimitOfLeftTableWithConstantInCondition()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT sub.dim1, lookyloo.v
                FROM (
                  SELECT
                    'a' AS source,
                    dim1
                  FROM foo
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.source = lookyloo.k
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa"},
                new Object[]{"10.1", "xa"}
            )
        )
        .run();
  }

  /**
   * The planner moves other constants above the join. Then the data servers can read the left table directly,
   * and sort its rows by time.
   */
  @Test
  public void testLeftTableWithConstantSortedByTime()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.source, sub.dim1, lookyloo.v
                FROM (
                  SELECT
                    'a' AS source,
                    __time AS t,
                    dim1,
                    dim2
                  FROM foo
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim2 = lookyloo.k
                ORDER BY sub.t
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "", "xa"},
                new Object[]{"a", "10.1", null}
            )
        )
        .run();
  }

  /**
   * Native queries ignore the hint, so the data servers read the left table directly, and sort its rows by time.
   */
  @Test
  public void testLeftTableWithSortMergeHintSortedByTime()
  {
    testBuilder()
        .sql(
            """
                SELECT /*+ sort_merge */
                  foo.dim1,
                  lookyloo.v
                FROM foo
                LEFT JOIN lookup.lookyloo ON foo.dim2 = lookyloo.k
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

  /**
   * Here the constant stays below the join, because the query returns the columns of the join as they are.
   * So the left table is a subquery with this constant, and the limit must reach it.
   */
  @Test
  public void testLimitOfLeftTableWithConstant()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT *
                FROM (
                  SELECT
                    'a' AS source,
                    dim1,
                    dim2
                  FROM foo
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim2 = lookyloo.k
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "", "a", "a", "xa"},
                new Object[]{"a", "10.1", null, null, null}
            )
        )
        .run();
  }

  /**
   * The same join, sorted by {@code dim1}. The data servers can't sort the table by this column, so the sort must not reach it.
   * But the Broker can sort the rows of the join, because it reads the table as a subquery.
   */
  @Test
  public void testLeftTableWithConstantSortedByOtherColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT *
                FROM (
                  SELECT
                    'a' AS source,
                    dim1,
                    dim2
                  FROM foo
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim2 = lookyloo.k
                ORDER BY sub.dim1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "def", "abc", "abc", "xabc"},
                new Object[]{"a", "abc", null, null, null}
            )
        )
        .run();
  }

  /**
   * If the left table itself is joined with a subquery, then the Broker sorts the rows of this join, and it can use any column.
   * So the limit reaches them: the Broker reads the five rows of the subquery in the condition, and two rows of the table.
   */
  @Test
  public void testLimitOfLeftTableWithExpressionAndSubquery()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 7))
        .sql(
            """
                SELECT sub.upper_dim1, sub.m1, lookyloo.v
                FROM (
                  SELECT
                    UPPER(dim1) AS upper_dim1,
                    dim2,
                    m1
                  FROM foo
                  WHERE dim1 IN (
                    SELECT dim1
                    FROM numfoo
                    WHERE m1 > 1
                  )
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim2 = lookyloo.k
                ORDER BY sub.m1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"ABC", 6.0f, null},
                new Object[]{"DEF", 5.0f, "xabc"}
            )
        )
        .run();
  }

  /**
   * The planner can't move a constant of the right input above the join, because it's {@code NULL} for rows without a match.
   * So the lookup is a subquery with this constant, and the Broker can sort the rows by any column.
   */
  @Test
  public void testRightLookupWithConstantSortedByOtherColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT foo.dim1, sub.found
                FROM foo
                LEFT JOIN (
                  SELECT
                    k,
                    'yes' AS found
                  FROM lookup.lookyloo
                ) sub ON foo.dim1 = sub.k
                ORDER BY foo.m1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", "yes"},
                new Object[]{"def", null}
            )
        )
        .run();
  }

  /**
   * The data servers can't sort the rows of the union by {@code source}. But each table has only one value there,
   * so the query works if the sort goes through both joins to the tables.
   */
  @Test
  public void testLeftUnionSortedByConstantsOfInputs()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.source, sub.dim1, l1.v, l2.v
                FROM (
                  SELECT
                    'a' AS source,
                    dim1,
                    dim2
                  FROM foo
                  UNION ALL
                  SELECT
                    'b' AS source,
                    dim1,
                    dim2
                  FROM numfoo
                ) sub
                LEFT JOIN lookup.lookyloo l1 ON sub.dim1 = l1.k
                LEFT JOIN lookup.lookyloo l2 ON sub.dim2 = l2.k
                ORDER BY sub.source
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "", null, "xa"},
                new Object[]{"a", "10.1", null, null}
            )
        )
        .run();
  }

  /**
   * The same with a right input that is a subquery.
   */
  @Test
  public void testLeftUnionSortedByConstantsOfInputsWithRightSubquery()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.source, sub.dim1, counts.cnt
                FROM (
                  SELECT
                    'a' AS source,
                    dim1
                  FROM foo
                  UNION ALL
                  SELECT
                    'b' AS source,
                    dim1
                  FROM numfoo
                ) sub
                LEFT JOIN (
                  SELECT
                    dim1,
                    COUNT(*) AS cnt
                  FROM foo
                  GROUP BY dim1
                ) counts ON sub.dim1 = counts.dim1
                ORDER BY sub.source
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "", 1L},
                new Object[]{"a", "10.1", 1L}
            )
        )
        .run();
  }

  /**
   * A filter can also be the reason that each table has only one value in the sort column.
   */
  @Test
  public void testLeftUnionSortedByFilteredColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.dim1, sub.m1, lookyloo.v
                FROM (
                  SELECT
                    dim1,
                    m1
                  FROM foo
                  WHERE m1 = 5
                  UNION ALL
                  SELECT
                    dim1,
                    m1
                  FROM numfoo
                  WHERE m1 = 6
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim1 = lookyloo.k
                ORDER BY sub.m1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 6.0f, "xabc"},
                new Object[]{"def", 5.0f, null}
            )
        )
        .run();
  }

  /**
   * The join condition uses {@code source}, so the union is a subquery with this column.
   * Without a limit for each table, it has 12 rows.
   */
  @Test
  public void testLimitOfLeftUnionWithConstantInCondition()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 6))
        .sql(
            """
                SELECT sub.source, l.v, sub.dim1
                FROM (
                  SELECT
                    'a' AS source,
                    dim1
                  FROM foo
                  UNION ALL
                  SELECT
                    'b' AS source,
                    dim1
                  FROM numfoo
                ) sub
                LEFT JOIN lookup.lookyloo l ON sub.source = l.k
                ORDER BY sub.source
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "xa", ""},
                new Object[]{"a", "xa", "10.1"}
            )
        )
        .run();
  }

  /**
   * The join condition uses {@code source}, so the union is a subquery with this column, and the Broker sorts its rows.
   * All rows of the second table come first.
   */
  @Test
  public void testLeftUnionWithConstantInConditionSortedByConstants()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.source, l.v, sub.dim1
                FROM (
                  SELECT
                    'a' AS source,
                    dim1
                  FROM foo
                  UNION ALL
                  SELECT
                    'b' AS source,
                    dim1
                  FROM numfoo
                ) sub
                LEFT JOIN lookup.lookyloo l ON sub.source = l.k
                ORDER BY sub.source DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"b", null, ""},
                new Object[]{"b", null, "10.1"}
            )
        )
        .run();
  }

  /**
   * Rows without a match in {@code foo} have no time. But a subquery returns 0 for it,
   * so the limit must not turn the lower join into a subquery.
   */
  @Test
  public void testLimitAboveRightJoinWithMissingTimes()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.t, sub.dim2, lookyloo.v
                FROM (
                  SELECT
                    foo.__time AS t,
                    numfoo.dim2
                  FROM foo
                  RIGHT JOIN numfoo ON foo.dim1 = numfoo.dim2
                ) sub
                LEFT JOIN lookup.lookyloo ON sub.dim2 = lookyloo.k
                LIMIT 4"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{timestamp("2000-01-01"), "", null},
                new Object[]{timestamp("2001-01-03"), "abc", "xabc"},
                new Object[]{null, "a", "xa"},
                new Object[]{null, null, null}
            )
        )
        .run();
  }

  /**
   * Rows without a match in {@code foo} have no {@code m1}, and the Broker can't sort such rows.
   * So the sort must not go below the upper join, which reads them from a subquery.
   */
  @Test
  public void testRightJoinWithMissingNumbersSortedByOtherColumn()
  {
    testBuilder()
        .sql(
            """
                SELECT sub.dim2, sub.m1, lookyloo.v
                FROM lookup.lookyloo
                RIGHT JOIN (
                  SELECT
                    foo.m1,
                    numfoo.dim2
                  FROM foo
                  RIGHT JOIN numfoo ON foo.dim1 = numfoo.dim2
                ) sub ON lookyloo.k = sub.dim2
                ORDER BY sub.dim2 DESC
                LIMIT 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 6.0f, "xabc"},
                new Object[]{"a", null, "xa"},
                new Object[]{"a", null, "xa"}
            )
        )
        .run();
  }

  /**
   * The data servers can sort the rows of an UNNEST by the time of the table, so the limit reaches this right input as well.
   */
  @Test
  public void testLimitOfRightUnnest()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 2))
        .sql(
            """
                SELECT sub.d3, lookyloo.v
                FROM lookup.lookyloo
                RIGHT JOIN (
                  SELECT
                    foo.__time,
                    u.d3
                  FROM foo
                  CROSS JOIN UNNEST(MV_TO_ARRAY(foo.dim3)) AS u(d3)
                ) sub ON lookyloo.k = sub.d3
                ORDER BY sub.__time
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"a", "xa"},
                new Object[]{"b", null}
            )
        )
        .run();
  }

  /**
   * The lower joins read the table {@code numfoo} as a subquery. So the Broker sorts their rows itself,
   * it can use any column for this, and it returns only two of them.
   */
  @Test
  public void testLimitOfRightJoins()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.MAX_SUBQUERY_ROWS, 8))
        .sql(
            """
                SELECT sub.dim1, sub.m1, sub.v, l2.v
                FROM lookup.lookyloo l2
                RIGHT JOIN (
                  SELECT
                    foo.dim1,
                    foo.dim2,
                    foo.m1,
                    l1.v
                  FROM foo
                  INNER JOIN numfoo ON foo.dim1 = numfoo.dim1
                  LEFT JOIN lookup.lookyloo l1 ON foo.dim1 = l1.k
                ) sub ON l2.k = sub.dim2
                ORDER BY sub.m1 DESC
                LIMIT 2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 6.0f, "xabc", null},
                new Object[]{"def", 5.0f, null, "xabc"}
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
