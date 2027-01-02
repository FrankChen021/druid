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
import org.apache.druid.query.OperatorFactoryBuilders;
import org.apache.druid.query.Order;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.WindowOperatorQueryBuilder;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.window.WindowFrame;
import org.apache.druid.query.operator.window.ranking.WindowRowNumberProcessor;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;

/**
 * Tests that queries with window functions return their rows in the order that the query asks for.
 * Window functions sort the rows for themselves, so the rows can lose the order that they had in a subquery.
 */
public class CalciteWindowOrderQueryTest extends BaseCalciteQueryTest
{
  // The columns of foo, sorted by __time:
  // dim1 is "", "10.1", "2", "1", "def", "abc".
  // dim2 is "a", null, "", "a", "abc", null.
  // m1 is 1, 2, 3, 4, 5, 6.

  @Test
  public void testOrderOfSubqueryChangedByWindowFunction()
  {
    assertRows(
        """
            SELECT dim1, m1, ROW_NUMBER() OVER (ORDER BY m1 DESC) AS rn
            FROM (SELECT dim1, m1 FROM foo GROUP BY dim1, m1 ORDER BY dim1 LIMIT 5)
            ORDER BY dim1
            """,
        new Object[]{"", 1.0f, 5L},
        new Object[]{"1", 4.0f, 2L},
        new Object[]{"10.1", 2.0f, 4L},
        new Object[]{"2", 3.0f, 3L},
        new Object[]{"abc", 6.0f, 1L}
    );
  }

  /**
   * The first column of the query isn't the first column of the subquery, which the rows are sorted by.
   */
  @Test
  public void testOrderByOtherColumnThanSubquery()
  {
    assertRows(
        """
            SELECT m1, dim1, ROW_NUMBER() OVER () AS rn
            FROM (SELECT dim1, m1 FROM foo GROUP BY dim1, m1 ORDER BY dim1 LIMIT 5)
            ORDER BY m1
            """,
        new Object[]{1.0f, "", 1L},
        new Object[]{2.0f, "10.1", 3L},
        new Object[]{3.0f, "2", 4L},
        new Object[]{4.0f, "1", 2L},
        new Object[]{6.0f, "abc", 5L}
    );
  }

  /**
   * The subquery returns a column that nothing uses. This changes the positions of the columns below the window function.
   */
  @Test
  public void testUnusedColumnInSubquery()
  {
    assertRows(
        """
            SELECT dim1, ROW_NUMBER() OVER (ORDER BY m1 DESC) AS rn, m1
            FROM (SELECT dim1, m1, cnt FROM foo GROUP BY dim1, m1, cnt ORDER BY m1 LIMIT 5)
            ORDER BY m1
            """,
        new Object[]{"", 5L, 1.0f},
        new Object[]{"10.1", 4L, 2.0f},
        new Object[]{"2", 3L, 3.0f},
        new Object[]{"1", 2L, 4.0f},
        new Object[]{"def", 1L, 5.0f}
    );
  }

  @Test
  public void testFilterAndProjectionAboveWindowFunction()
  {
    assertRows(
        """
            WITH
            t AS (SELECT dim1, m1 FROM foo GROUP BY dim1, m1 ORDER BY dim1 LIMIT 5),
            w AS (SELECT dim1, ROW_NUMBER() OVER (ORDER BY m1 DESC) AS rn FROM t)
            SELECT dim1, rn * 10
            FROM w
            WHERE rn > 1
            ORDER BY dim1
            """,
        new Object[]{"", 50L},
        new Object[]{"1", 20L},
        new Object[]{"10.1", 40L},
        new Object[]{"2", 30L}
    );
  }

  /**
   * The window function returns the rows in the order of m1, so the native engine needs no other sort.
   * The CAST doesn't change this order.
   */
  @Test
  public void testOrderByCastOfWindowSortKey()
  {
    assertRows(
        """
            SELECT CAST(m1 AS BIGINT) AS x, total
            FROM (SELECT m1, SUM(m1) OVER (ORDER BY m1 DESC) AS total FROM foo GROUP BY m1)
            WHERE total > 6
            ORDER BY x DESC
            """,
        new Object[]{5L, 11.0},
        new Object[]{4L, 15.0},
        new Object[]{3L, 18.0},
        new Object[]{2L, 20.0},
        new Object[]{1L, 21.0}
    );
  }

  @Test
  public void testOrderByRepeatedWindowSortKey()
  {
    assertRows(
        """
            SELECT dim1 AS x, dim1 AS y
            FROM (SELECT dim1, RANK() OVER (ORDER BY dim1 DESC) AS r FROM foo GROUP BY dim1)
            WHERE r > 2
            ORDER BY x DESC, y
            """,
        new Object[]{"2", "2"},
        new Object[]{"10.1", "10.1"},
        new Object[]{"1", "1"},
        new Object[]{"", ""}
    );
  }

  /**
   * The upper window function returns wrong values if it relies on the order of the subquery.
   */
  @Test
  public void testWindowFunctionAboveWindowFunction()
  {
    assertRows(
        """
            WITH
            t AS (SELECT dim1, m1 FROM foo GROUP BY dim1, m1 ORDER BY dim1 LIMIT 5),
            w AS (SELECT dim1, ROW_NUMBER() OVER (ORDER BY m1 DESC) AS rn FROM t)
            SELECT dim1, rn, ROW_NUMBER() OVER (ORDER BY dim1) AS rn2
            FROM w
            ORDER BY dim1
            """,
        new Object[]{"", 5L, 1L},
        new Object[]{"1", 2L, 2L},
        new Object[]{"10.1", 4L, 3L},
        new Object[]{"2", 3L, 4L},
        new Object[]{"abc", 1L, 5L}
    );
  }

  /**
   * MSQ shuffles the rows between the two upper window functions, because they have different partitions.
   */
  @Test
  public void testWindowFunctionsWithDifferentPartitions()
  {
    assertRows(
        """
            WITH
            t AS (SELECT dim2, m1 FROM foo GROUP BY dim2, m1 ORDER BY dim2, m1 LIMIT 5),
            w AS (SELECT dim2, m1, COUNT(*) OVER () AS c FROM t)
            SELECT
              dim2,
              m1,
              c,
              ROW_NUMBER() OVER (ORDER BY dim2, m1) AS rn,
              SUM(m1) OVER (PARTITION BY dim2 ORDER BY m1) AS total
            FROM w
            ORDER BY dim2, m1
            """,
        new Object[]{null, 2.0f, 5L, 1L, 2.0},
        new Object[]{null, 6.0f, 5L, 2L, 8.0},
        new Object[]{"", 3.0f, 5L, 3L, 3.0},
        new Object[]{"a", 1.0f, 5L, 4L, 1.0},
        new Object[]{"a", 4.0f, 5L, 5L, 5.0}
    );
  }

  /**
   * The planner computes the expression between the two window functions.
   */
  @Test
  public void testExpressionBetweenWindowFunctions()
  {
    assertRows(
        """
            SELECT dim1, SUM(m1 + cnt) OVER (ORDER BY m1) AS total, ROW_NUMBER() OVER (ORDER BY dim1 DESC) AS rn
            FROM (SELECT dim1, m1, cnt FROM foo GROUP BY dim1, m1, cnt ORDER BY dim1 LIMIT 5)
            ORDER BY dim1
            """,
        new Object[]{"", 2.0, 5L},
        new Object[]{"1", 14.0, 4L},
        new Object[]{"10.1", 5.0, 3L},
        new Object[]{"2", 9.0, 2L},
        new Object[]{"abc", 21.0, 1L}
    );
  }

  /**
   * The subquery sorts the rows by dim1 first, so they aren't sorted by t.
   */
  @Test
  public void testWindowFunctionOrderedBySecondSortKeyOfSubquery()
  {
    assertRows(
        """
            SELECT dim1, t, SUM(m1) OVER (ORDER BY t) AS total
            FROM (SELECT dim1, CAST(__time AS BIGINT) AS t, m1
                  FROM foo
                  GROUP BY dim1, __time, m1
                  ORDER BY dim1, t
                  LIMIT 5)
            ORDER BY dim1, t
            """,
        new Object[]{"", timestamp("2000-01-01"), 1.0},
        new Object[]{"1", timestamp("2001-01-01"), 10.0},
        new Object[]{"10.1", timestamp("2000-01-02"), 3.0},
        new Object[]{"2", timestamp("2000-01-03"), 6.0},
        new Object[]{"abc", timestamp("2001-01-03"), 16.0}
    );
  }

  /**
   * The same without GROUP BY. The native engine can't sort the rows of a table by dim1.
   */
  @Test
  public void testWindowFunctionOrderedBySecondSortKeyOfTable()
  {
    final String sql = """
        SELECT dim1, dim2, t, SUM(m1) OVER (ORDER BY t) AS total
        FROM (SELECT dim1, dim2, m1, m2, t
              FROM (SELECT dim1, dim2, m1, m2, CAST(__time AS BIGINT) AS t FROM foo WHERE dim1 IS NOT NULL)
              ORDER BY dim1, t, dim2
              LIMIT 5)
        ORDER BY dim1, t, dim2
        LIMIT 3
        """;

    if (isRunningMSQ()) {
      assertRows(
          sql,
          new Object[]{"", "a", timestamp("2000-01-01"), 1.0},
          new Object[]{"1", "a", timestamp("2001-01-01"), 10.0},
          new Object[]{"10.1", null, timestamp("2000-01-02"), 3.0}
      );
    } else {
      assertQueryIsUnplannable(
          sql,
          "SQL query requires ordering a table by non-time column [[dim1, __time, dim2]], which is not supported."
      );
    }
  }

  @Test
  public void testOrderBySecondSortKeyOfSubquery()
  {
    assertRows(
        """
            SELECT dim1, x, ROW_NUMBER() OVER () AS rn
            FROM (SELECT dim1, CAST(m1 AS BIGINT) AS x FROM foo GROUP BY dim1, m1 ORDER BY dim1, m1 LIMIT 5)
            ORDER BY x
            """,
        new Object[]{"", 1L, 1L},
        new Object[]{"10.1", 2L, 3L},
        new Object[]{"2", 3L, 4L},
        new Object[]{"1", 4L, 2L},
        new Object[]{"abc", 6L, 5L}
    );
  }

  /**
   * The rows are sorted by both __time and its month.
   */
  @Test
  public void testWindowFunctionPartitionedByFloorOfSortKey()
  {
    assertRows(
        """
            SELECT __time, ROW_NUMBER() OVER (PARTITION BY FLOOR(__time TO MONTH) ORDER BY m1 DESC) AS rn
            FROM (SELECT __time, m1 FROM foo ORDER BY __time LIMIT 5)
            ORDER BY __time
            """,
        new Object[]{timestamp("2000-01-01"), 3L},
        new Object[]{timestamp("2000-01-02"), 2L},
        new Object[]{timestamp("2000-01-03"), 1L},
        new Object[]{timestamp("2001-01-01"), 2L},
        new Object[]{timestamp("2001-01-02"), 1L}
    );
  }

  /**
   * The planner can sort the rows of the subquery by dbl1 instead of x.
   * But dbl1 is 1.7 and 1.0 for the two rows with x = 1, so they aren't sorted by dim1 then.
   */
  @Test
  public void testWindowFunctionWithSortKeysOfSubquery()
  {
    assertRows(
        """
            SELECT dim1, x, SUM(m1) OVER (ORDER BY x, dim1 DESC) AS total
            FROM (SELECT dim1, x, m1
                  FROM (SELECT dim1, CAST(dbl1 AS BIGINT) AS x, m1 FROM numfoo GROUP BY dim1, dbl1, m1)
                  WHERE x >= 0
                  ORDER BY x, dim1 DESC
                  LIMIT 3)
            WHERE m1 < 7
            ORDER BY x, dim1 DESC
            """,
        new Object[]{"2", 0L, 3.0},
        new Object[]{"10.1", 1L, 5.0},
        new Object[]{"", 1L, 6.0}
    );
  }

  /**
   * The native engine sorts the rows of this subquery by month first, although it's the second grouping key.
   */
  @Test
  public void testWindowFunctionAboveGroupByWithTimeFloor()
  {
    assertRows(
        """
            SELECT dim2, t, m1, SUM(m1) OVER (ORDER BY dim2, t, m1) AS total
            FROM (SELECT dim2, FLOOR(__time TO MONTH) AS t, m1
                  FROM foo
                  GROUP BY dim2, FLOOR(__time TO MONTH), m1
                  HAVING COUNT(*) > 0)
            ORDER BY dim2, t, m1
            """,
        new Object[]{null, timestamp("2000-01-01"), 2.0f, 2.0},
        new Object[]{null, timestamp("2001-01-01"), 6.0f, 8.0},
        new Object[]{"", timestamp("2000-01-01"), 3.0f, 11.0},
        new Object[]{"a", timestamp("2000-01-01"), 1.0f, 12.0},
        new Object[]{"a", timestamp("2001-01-01"), 4.0f, 16.0},
        new Object[]{"abc", timestamp("2001-01-01"), 5.0f, 21.0}
    );
  }

  /**
   * The planner can also filter m1 first and then group by dim1, m1, but the native engine sorts these groups by dim1.
   */
  @Test
  public void testWindowFunctionAboveHaving()
  {
    assertRows(
        """
            SELECT m1, dim1, COUNT(*) AS c, SUM(COUNT(*)) OVER () AS total
            FROM foo
            GROUP BY m1, dim1
            HAVING SUM(cnt) > 0 AND m1 > 1
            ORDER BY m1
            """,
        new Object[]{2.0f, "10.1", 1L, 5L},
        new Object[]{3.0f, "2", 1L, 5L},
        new Object[]{4.0f, "1", 1L, 5L},
        new Object[]{5.0f, "def", 1L, 5L},
        new Object[]{6.0f, "abc", 1L, 5L}
    );
  }

  /**
   * NULL comes first, although it's the last row.
   */
  @Test
  public void testWindowFunctionOfInlineData()
  {
    assertRows(
        """
            SELECT x, y, SUM(y) OVER (ORDER BY x) AS total
            FROM (VALUES ('a', 1), ('b', 2), (NULL, 3)) AS t(x, y)
            ORDER BY x
            """,
        new Object[]{null, 3, 3L},
        new Object[]{"a", 1, 4L},
        new Object[]{"b", 2, 6L}
    );
  }

  /**
   * While the native engine reads segments, it can return the rows in the order of __time.
   * But for the rows of a window function, it needs a sort.
   */
  @Test
  public void testOrderByTime()
  {
    assertRows(
        """
            SELECT __time, dim2, SUM(m1) OVER (PARTITION BY dim2) AS total
            FROM (SELECT __time, dim2, m1 FROM foo ORDER BY __time LIMIT 6)
            ORDER BY __time
            """,
        new Object[]{timestamp("2000-01-01"), "a", 5.0},
        new Object[]{timestamp("2000-01-02"), null, 8.0},
        new Object[]{timestamp("2000-01-03"), "", 3.0},
        new Object[]{timestamp("2001-01-01"), "a", 5.0},
        new Object[]{timestamp("2001-01-02"), "abc", 5.0},
        new Object[]{timestamp("2001-01-03"), null, 8.0}
    );
  }

  @Test
  public void testOrderByTimeWithLimit()
  {
    assertRows(
        """
            SELECT __time, dim2, SUM(m1) OVER (PARTITION BY dim2) AS total
            FROM foo
            ORDER BY __time DESC
            LIMIT 2 OFFSET 1
            """,
        new Object[]{timestamp("2001-01-02"), "abc", 5.0},
        new Object[]{timestamp("2001-01-01"), "a", 5.0}
    );
  }

  /**
   * MSQ can compute the partitions of a window function in parallel, so the rows need a sort after it.
   */
  @Test
  public void testWindowFunctionWithParallelPartitions()
  {
    assertRowsWithSeveralWorkers(
        """
            SELECT dim1, m1, COUNT(*) OVER (PARTITION BY dim1) AS c
            FROM foo
            GROUP BY dim1, m1
            ORDER BY dim1
            """,
        new Object[]{"", 1.0f, 1L},
        new Object[]{"1", 4.0f, 1L},
        new Object[]{"10.1", 2.0f, 1L},
        new Object[]{"2", 3.0f, 1L},
        new Object[]{"abc", 6.0f, 1L},
        new Object[]{"def", 5.0f, 1L}
    );
  }

  /**
   * In MSQ, several workers can filter the rows of the subquery, so the window function has to sort them again.
   */
  @Test
  public void testWindowFunctionAboveFilterOfSubquery()
  {
    assertRowsWithSeveralWorkers(
        """
            SELECT dim1, m1, SUM(m1) OVER (ORDER BY m1 ROWS UNBOUNDED PRECEDING) AS total
            FROM (SELECT dim1, m1 FROM foo GROUP BY dim1, m1 ORDER BY m1 LIMIT 10)
            WHERE dim1 <> 'a'
            ORDER BY m1
            """,
        new Object[]{"", 1.0f, 1.0},
        new Object[]{"10.1", 2.0f, 3.0},
        new Object[]{"2", 3.0f, 6.0},
        new Object[]{"1", 4.0f, 10.0},
        new Object[]{"def", 5.0f, 15.0},
        new Object[]{"abc", 6.0f, 21.0}
    );
  }

  /**
   * The window function has sorted the rows already, so the native engine doesn't sort them again.
   */
  @Test
  public void testOrderOfWindowFunction()
  {
    assertRowsAndNativeQuery(
        """
            SELECT __time, ROW_NUMBER() OVER (ORDER BY __time) AS rn
            FROM foo
            ORDER BY __time
            """,
        WindowOperatorQueryBuilder
            .builder()
            .setDataSource(
                newScanQueryBuilder()
                    .dataSource(CalciteTests.DATASOURCE1)
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("__time")
                    .columnTypes(ColumnType.LONG)
                    .context(QUERY_CONTEXT_DEFAULT)
                    .build()
            )
            .setSignature(
                RowSignature.builder()
                            .add("__time", ColumnType.LONG)
                            .add("w0", ColumnType.LONG)
                            .build()
            )
            .setOperators(
                OperatorFactoryBuilders.naiveSortOperator("__time", ColumnWithDirection.Direction.ASC),
                OperatorFactoryBuilders.naivePartitionOperator(),
                OperatorFactoryBuilders.windowOperators(new WindowRowNumberProcessor("w0"))
            )
            .setLeafOperators()
            .build(),
        new Object[]{timestamp("2000-01-01"), 1L},
        new Object[]{timestamp("2000-01-02"), 2L},
        new Object[]{timestamp("2000-01-03"), 3L},
        new Object[]{timestamp("2001-01-01"), 4L},
        new Object[]{timestamp("2001-01-02"), 5L},
        new Object[]{timestamp("2001-01-03"), 6L}
    );
  }

  /**
   * The same, but the subquery has sorted the rows.
   * The window function, the filter and the projection keep the order.
   */
  @Test
  public void testOrderOfSubqueryKeptByWindowFunction()
  {
    assertRowsAndNativeQuery(
        """
            WITH
            t AS (SELECT __time, m1 FROM foo ORDER BY __time LIMIT 5),
            w AS (SELECT __time, SUM(m1) OVER () AS total, m1 FROM t)
            SELECT __time, total - m1
            FROM w
            WHERE m1 > 2
            ORDER BY __time
            """,
        newScanQueryBuilder()
            .dataSource(
                new QueryDataSource(
                    WindowOperatorQueryBuilder
                        .builder()
                        .setDataSource(
                            newScanQueryBuilder()
                                .dataSource(CalciteTests.DATASOURCE1)
                                .intervals(querySegmentSpec(Filtration.eternity()))
                                .columns("__time", "m1")
                                .columnTypes(ColumnType.LONG, ColumnType.FLOAT)
                                .order(Order.ASCENDING)
                                .limit(5)
                                .context(QUERY_CONTEXT_DEFAULT)
                                .build()
                        )
                        .setSignature(
                            RowSignature.builder()
                                        .add("__time", ColumnType.LONG)
                                        .add("m1", ColumnType.FLOAT)
                                        .add("w0", ColumnType.DOUBLE)
                                        .build()
                        )
                        .setOperators(
                            OperatorFactoryBuilders.naivePartitionOperator(),
                            OperatorFactoryBuilders.windowOperators(
                                OperatorFactoryBuilders.framedAggregateProcessor(
                                    WindowFrame.unbounded(),
                                    new DoubleSumAggregatorFactory("w0", "m1")
                                )
                            )
                        )
                        .setLeafOperators()
                        .build()
                )
            )
            .intervals(querySegmentSpec(Filtration.eternity()))
            .virtualColumns(expressionVirtualColumn("v0", "(\"w0\" - \"m1\")", ColumnType.DOUBLE))
            .filters(range("m1", ColumnType.FLOAT, 2.0, null, true, false))
            .columns("__time", "v0")
            .columnTypes(ColumnType.LONG, ColumnType.DOUBLE)
            .context(QUERY_CONTEXT_DEFAULT)
            .build(),
        new Object[]{timestamp("2000-01-03"), 12.0},
        new Object[]{timestamp("2001-01-01"), 11.0},
        new Object[]{timestamp("2001-01-02"), 10.0}
    );
  }

  private void assertRows(final String sql, final Object[]... expectedRows)
  {
    testBuilder()
        .skipVectorize(true)
        .sql(sql)
        .expectedResults(ImmutableList.copyOf(expectedRows))
        .run();
  }

  /**
   * MSQ tasks can use four workers for this query. The other engines ignore that.
   */
  private void assertRowsWithSeveralWorkers(final String sql, final Object[]... expectedRows)
  {
    testBuilder()
        .skipVectorize(true)
        .queryContext(
            QueryContext.builder()
                        .putAll(QUERY_CONTEXT_DEFAULT)
                        .put(QueryContextParameters.MAX_NUM_TASKS, 5)
                        .toMap()
        )
        .sql(sql)
        .expectedResults(ImmutableList.copyOf(expectedRows))
        .run();
  }

  /**
   * The native query is only checked on the native engine, see {@link QueryTestBuilder#verifyNativeQueries}.
   */
  private void assertRowsAndNativeQuery(
      final String sql,
      final Query<?> expectedNativeQuery,
      final Object[]... expectedRows
  )
  {
    testBuilder()
        .skipVectorize(true)
        .sql(sql)
        .expectedQuery(expectedNativeQuery)
        .expectedResults(ImmutableList.copyOf(expectedRows))
        .run();
  }
}
