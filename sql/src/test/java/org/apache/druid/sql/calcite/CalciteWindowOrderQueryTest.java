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
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.WindowOperatorQueryBuilder;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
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
