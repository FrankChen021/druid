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

import com.google.common.collect.ImmutableList;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;

@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
@TestMethodOrder(MethodOrderer.MethodName.class)
public class CalciteDartTest extends BaseCalciteQueryTest
{
  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .queryContext(
            QueryContext.ofMap(QueryContextParameters.DEBUG, true)
        )
        .skipVectorize(true)
        .verifyNativeQueries(new VerifyMSQSupportedNativeQueriesPredicate());
  }

  @Test
  public void testSelect1()
  {
    testBuilder()
        .sql("SELECT 1")
        .expectedResults(ImmutableList.of(new Object[] {1}))
        .run();
  }

  @Test
  public void testOrderBy()
  {
    testBuilder()
        .sql("SELECT 2 from foo order by dim1")
        .expectedResults(
            ImmutableList.of(
                new Object[] {2},
                new Object[] {2},
                new Object[] {2},
                new Object[] {2},
                new Object[] {2},
                new Object[] {2}
            )
        )
        .run();
  }

  @Test
  public void testOrderByVirtual()
  {
    testBuilder()
        .sql("SELECT l1 from numfoo order by -l1")
        .expectedResults(
            ImmutableList.of(
                new Object[]{null},
                new Object[]{null},
                new Object[]{null},
                new Object[]{325323L},
                new Object[]{7L},
                new Object[]{0L}
            )
        )
        .run();
  }

  @Test
  public void testOrderByVirtualDesc()
  {
    testBuilder()
        .sql("SELECT l1 from numfoo order by -l1 desc")
        .expectedResults(
            ImmutableList.of(
                new Object[]{0L},
                new Object[]{7L},
                new Object[]{325323L},
                new Object[]{null},
                new Object[]{null},
                new Object[]{null}
            )
        )
        .run();
  }

  @Test
  public void testSelectFromRestricted()
  {
    testBuilder()
        .sql("SELECT 2 from restrictedDatasource_m1_is_6")
        .expectedResults(
            ImmutableList.of(
                new Object[]{2}
            )
        )
        .run();
  }

  @Test
  public void testSelectFromRestricted_superuser()
  {
    testBuilder()
        .authResult(CalciteTests.SUPER_USER_AUTH_RESULT)
        .sql("SELECT 2 from restrictedDatasource_m1_is_6")
        .expectedResults(
            ImmutableList.of(
                new Object[]{2},
                new Object[]{2},
                new Object[]{2},
                new Object[]{2},
                new Object[]{2},
                new Object[]{2}
            )
        )
        .run();
  }

  @Test
  public void testRestrictedAllColumns()
  {
    testRestricted(
        """
            SELECT *
            FROM restrictedDatasource_m1_is_6""",
        ImmutableList.of(
            new Object[]{timestamp("2001-01-03"), "abc", null, null, 1L, 6.0f, 6.0, "\"AQAAAQAAAAEkAQ==\""}
        ),
        ImmutableList.of(
            new Object[]{timestamp("2000-01-01"), "", "a", "[\"a\",\"b\"]", 1L, 1.0f, 1.0, "\"AQAAAEAAAA==\""},
            new Object[]{timestamp("2000-01-02"), "10.1", null, "[\"b\",\"c\"]", 1L, 2.0f, 2.0, "\"AQAAAQAAAAHNBA==\""},
            new Object[]{timestamp("2000-01-03"), "2", "", "d", 1L, 3.0f, 3.0, "\"AQAAAQAAAAOzAg==\""},
            new Object[]{timestamp("2001-01-01"), "1", "a", "", 1L, 4.0f, 4.0, "\"AQAAAQAAAAFREA==\""},
            new Object[]{timestamp("2001-01-02"), "def", "abc", null, 1L, 5.0f, 5.0, "\"AQAAAQAAAACyEA==\""},
            new Object[]{timestamp("2001-01-03"), "abc", null, null, 1L, 6.0f, 6.0, "\"AQAAAQAAAAEkAQ==\""}
        )
    );
  }

  @Test
  public void testRestrictedFilter()
  {
    testRestricted(
        """
            SELECT dim1
            FROM restrictedDatasource_m1_is_6
            WHERE m1 >= 5""",
        ImmutableList.of(new Object[]{"abc"}),
        ImmutableList.of(new Object[]{"def"}, new Object[]{"abc"})
    );
  }

  @Test
  public void testRestrictedVirtualColumn()
  {
    testRestricted(
        """
            SELECT CONCAT(dim1, '-', cnt)
            FROM restrictedDatasource_m1_is_6
            WHERE m1 + 1 >= 6""",
        ImmutableList.of(new Object[]{"abc-1"}),
        ImmutableList.of(new Object[]{"def-1"}, new Object[]{"abc-1"})
    );
  }

  @Test
  public void testRestrictedGroupBy()
  {
    testRestricted(
        """
            SELECT dim2, COUNT(*), SUM(m1)
            FROM restrictedDatasource_m1_is_6
            GROUP BY dim2""",
        ImmutableList.of(new Object[]{null, 1L, 6.0}),
        ImmutableList.of(
            new Object[]{null, 2L, 8.0},
            new Object[]{"", 1L, 3.0},
            new Object[]{"a", 2L, 5.0},
            new Object[]{"abc", 1L, 5.0}
        )
    );
  }

  @Test
  public void testRestrictedMinMaxTime()
  {
    testRestricted(
        """
            SELECT MIN(__time), MAX(__time)
            FROM restrictedDatasource_m1_is_6""",
        ImmutableList.of(new Object[]{timestamp("2001-01-03"), timestamp("2001-01-03")}),
        ImmutableList.of(new Object[]{timestamp("2000-01-01"), timestamp("2001-01-03")})
    );
  }

  @Test
  public void testRestrictedSortAndLimit()
  {
    testRestricted(
        """
            SELECT dim1
            FROM restrictedDatasource_m1_is_6
            ORDER BY m1
            LIMIT 2""",
        ImmutableList.of(new Object[]{"abc"}),
        ImmutableList.of(new Object[]{""}, new Object[]{"10.1"})
    );
  }

  @Test
  public void testRestrictedUnnest()
  {
    testRestricted(
        """
            SELECT m1, u.x
            FROM restrictedDatasource_m1_is_6, UNNEST(ARRAY[dim1]) AS u(x)""",
        ImmutableList.of(new Object[]{6.0f, "abc"}),
        ImmutableList.of(
            new Object[]{1.0f, ""},
            new Object[]{2.0f, "10.1"},
            new Object[]{3.0f, "2"},
            new Object[]{4.0f, "1"},
            new Object[]{5.0f, "def"},
            new Object[]{6.0f, "abc"}
        )
    );
  }

  @Test
  public void testRestrictedSubquery()
  {
    testRestricted(
        """
            SELECT dim1
            FROM restrictedDatasource_m1_is_6
            WHERE m1 = (SELECT MIN(m1) FROM restrictedDatasource_m1_is_6)""",
        ImmutableList.of(new Object[]{"abc"}),
        ImmutableList.of(new Object[]{""})
    );
  }

  @Test
  public void testRestrictedGlobalTable()
  {
    testRestricted(
        """
            SELECT dim4, COUNT(*)
            FROM restrictedBroadcastDatasource_m1_is_6
            GROUP BY dim4""",
        ImmutableList.of(new Object[]{"b", 1L}),
        ImmutableList.of(new Object[]{"a", 3L}, new Object[]{"b", 3L})
    );
  }

  @EnumSource(JoinAlgorithm.class)
  @ParameterizedTest
  public void testRestrictedOnLeftOfJoin(JoinAlgorithm joinAlgorithm)
  {
    testRestrictedJoin(
        joinAlgorithm,
        """
            SELECT r.dim1, foo.dim1
            FROM restrictedDatasource_m1_is_6 r
            LEFT JOIN foo ON r.dim1 = foo.dim2
            ORDER BY 1""",
        ImmutableList.of(new Object[]{"abc", "def"}),
        ImmutableList.of(
            new Object[]{"", "2"},
            new Object[]{"1", null},
            new Object[]{"10.1", null},
            new Object[]{"2", null},
            new Object[]{"abc", "def"},
            new Object[]{"def", null}
        )
    );
  }

  @EnumSource(JoinAlgorithm.class)
  @ParameterizedTest
  public void testRestrictedOnRightOfJoin(JoinAlgorithm joinAlgorithm)
  {
    testRestrictedJoin(
        joinAlgorithm,
        """
            SELECT foo.dim1, r.dim1
            FROM foo
            LEFT JOIN restrictedDatasource_m1_is_6 r ON foo.dim2 = r.dim1
            ORDER BY 1""",
        ImmutableList.of(
            new Object[]{"", null},
            new Object[]{"1", null},
            new Object[]{"10.1", null},
            new Object[]{"2", null},
            new Object[]{"abc", null},
            new Object[]{"def", "abc"}
        ),
        ImmutableList.of(
            new Object[]{"", null},
            new Object[]{"1", null},
            new Object[]{"10.1", null},
            new Object[]{"2", ""},
            new Object[]{"abc", null},
            new Object[]{"def", "abc"}
        )
    );
  }

  @EnumSource(JoinAlgorithm.class)
  @ParameterizedTest
  public void testRestrictedOnBothSidesOfJoin(JoinAlgorithm joinAlgorithm)
  {
    testRestrictedJoin(
        joinAlgorithm,
        """
            SELECT l.dim1, r.dim1
            FROM restrictedDatasource_m1_is_6 l
            INNER JOIN restrictedDatasource_m1_is_6 r ON l.cnt = r.cnt
            WHERE l.m1 >= 5 AND r.m1 >= 5
            ORDER BY 1, 2""",
        ImmutableList.of(new Object[]{"abc", "abc"}),
        ImmutableList.of(
            new Object[]{"abc", "abc"},
            new Object[]{"abc", "def"},
            new Object[]{"def", "abc"},
            new Object[]{"def", "def"}
        )
    );
  }

  @Test
  public void testRestrictedGlobalTableOnRightOfSortMergeJoin()
  {
    testRestrictedJoin(
        JoinAlgorithm.SORT_MERGE,
        """
            SELECT r.dim4, COUNT(*)
            FROM numfoo
            INNER JOIN restrictedBroadcastDatasource_m1_is_6 r ON numfoo.dim4 = r.dim4
            GROUP BY r.dim4""",
        ImmutableList.of(new Object[]{"b", 3L}),
        ImmutableList.of(new Object[]{"a", 9L}, new Object[]{"b", 9L})
    );
  }

  @Test
  public void testTableAppend()
  {
    testBuilder()
        .sql(
            """
                SELECT dim1, dim4, dbl1
                FROM TABLE(APPEND('foo', 'numfoo'))
                WHERE dim1 IN ('2', 'abc')
                ORDER BY 2, 1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"2", null, null},
                new Object[]{"abc", null, null},
                new Object[]{"2", "a", 0.0},
                new Object[]{"abc", "b", null}
            )
        )
        .run();
  }

  @Test
  public void testTableAppendGroupBy()
  {
    testBuilder()
        .sql(
            """
                SELECT dim4, COUNT(*), SUM(m1)
                FROM TABLE(APPEND('foo', 'numfoo', 'foo'))
                GROUP BY dim4"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 12L, 42.0},
                new Object[]{"a", 3L, 6.0},
                new Object[]{"b", 3L, 15.0}
            )
        )
        .run();
  }

  @EnumSource(JoinAlgorithm.class)
  @ParameterizedTest
  public void testTableAppendInJoin(JoinAlgorithm joinAlgorithm)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.SQL_JOIN_ALGORITHM, joinAlgorithm))
        .sql(
            """
                SELECT l.dim1, l.dim4, r.dim4
                FROM TABLE(APPEND('foo', 'numfoo')) l
                INNER JOIN TABLE(APPEND('foo', 'numfoo')) r ON l.dim1 = r.dim1
                WHERE l.m1 = 6
                ORDER BY 2, 3"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", null, null},
                new Object[]{"abc", null, "b"},
                new Object[]{"abc", "b", null},
                new Object[]{"abc", "b", "b"}
            )
        )
        .run();
  }

  /**
   * The time condition doesn't apply to a global table on the right side of a join,
   * but it does if the table is appended to one that isn't global.
   */
  @Test
  public void testTableAppendInJoinWithTimeCondition()
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.SQL_TIME_CONDITION, "2001/2002"))
        .sql(
            """
                SELECT r.dim1, COUNT(*)
                FROM foo
                INNER JOIN TABLE(APPEND('broadcast', 'numfoo')) r ON foo.cnt = r.cnt
                WHERE foo.dim1 = 'abc'
                GROUP BY r.dim1"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"1", 2L},
                new Object[]{"abc", 2L},
                new Object[]{"def", 2L}
            )
        )
        .run();
  }

  @Test
  public void testTableAppendWithRestrictedTable()
  {
    testRestricted(
        """
            SELECT dim4, m1
            FROM TABLE(APPEND('numfoo', 'restrictedDatasource_m1_is_6', 'numfoo'))
            WHERE m1 >= 5
            ORDER BY 2, 1""",
        ImmutableList.of(
            new Object[]{"b", 5.0f},
            new Object[]{"b", 5.0f},
            new Object[]{null, 6.0f},
            new Object[]{"b", 6.0f},
            new Object[]{"b", 6.0f}
        ),
        ImmutableList.of(
            new Object[]{null, 5.0f},
            new Object[]{"b", 5.0f},
            new Object[]{"b", 5.0f},
            new Object[]{null, 6.0f},
            new Object[]{"b", 6.0f},
            new Object[]{"b", 6.0f}
        )
    );
  }

  @Test
  public void testSelectFromFooLimit2()
  {
    testBuilder()
        .sql("SELECT 2 from foo limit 2")
        .expectedResults(
            ImmutableList.of(
                new Object[] {2},
                new Object[] {2}
            )
        )
        .run();
  }

  @Test
  public void testCount()
  {
    testBuilder()
        .sql("SELECT count(1) from foo")
        .expectedResults(
            ImmutableList.of(
                new Object[] {6L}
            )
        )
        .run();
  }

  @Test
  public void testSelectDim1FromFoo11()
  {
    testBuilder()
        .sql("SELECT dim1 from foo")
        .expectedResults(
            ImmutableList.of(
                new Object[] {""},
                new Object[] {"10.1"},
                new Object[] {"2"},
                new Object[] {"1"},
                new Object[] {"def"},
                new Object[] {"abc"}
            )
        )
        .run();
  }

  @Test
  public void testFiltered()
  {
    testBuilder()
        .sql("SELECT dim1 from foo where dim1 = 'abc'")
        .expectedResults(
            ImmutableList.of(
                new Object[] {"abc"}
            )
        )
        .run();
  }

  @Test
  public void testColumnFromFoo()
  {
    testBuilder()
        .sql("SELECT dim1 from foo")
        .expectedResults(
            ImmutableList.of(
                new Object[] {""},
                new Object[] {"10.1"},
                new Object[] {"2"},
                new Object[] {"1"},
                new Object[] {"def"},
                new Object[] {"abc"}
            )
        )
        .run();
  }

  @Test
  public void testSelectStar()
  {
    testBuilder()
        .sql("SELECT * from numbers")
        .expectedResults(
            ImmutableList.of(
                new Object[]{946684800000L, 1L, 0L, 1.0D, "one", "[\"o\",\"n\",\"e\"]", 1L},
                new Object[]{946684800000L, 2L, 1L, 0.5D, "two", "[\"t\",\"w\",\"o\"]", 1L},
                new Object[]{946684800000L, 3L, 1L, 0.3333333333333333D, "three", "[\"t\",\"h\",\"r\",\"e\",\"e\"]", 1L},
                new Object[]{946684800000L, 4L, 0L, 0.25D, "four", "[\"f\",\"o\",\"u\",\"r\"]", 1L},
                new Object[]{946684800000L, 5L, 1L, 0.2D, "five", "[\"f\",\"i\",\"v\",\"e\"]", 1L},
                new Object[]{946684800000L, 6L, 0L, 0.16666666666666666D, "six", "[\"s\",\"i\",\"x\"]", 1L},
                new Object[]{946684800000L, 7L, 1L, 0.14285714285714285D, "seven", "[\"s\",\"e\",\"v\",\"e\",\"n\"]", 1L},
                new Object[]{946684800000L, 8L, 0L, 0.125D, "eight", "[\"e\",\"i\",\"g\",\"h\",\"t\"]", 1L},
                new Object[]{946684800000L, 9L, 0L, 0.1111111111111111D, "nine", "[\"n\",\"i\",\"n\",\"e\"]", 1L},
                new Object[]{946684800000L, 10L, 0L, 0.1D, "ten", "[\"t\",\"e\",\"n\"]", 1L}
            )
        )
        .run();
  }

  @Test
  public void testGroupBy()
  {
    testBuilder()
        .sql("SELECT dim2 from foo group by dim2")
        .expectedResults(
            ImmutableList.of(
                new Object[]{null},
                new Object[]{""},
                new Object[]{"a"},
                new Object[]{"abc"}
            )
        )
        .run();
  }

  @Test
  public void testJoin()
  {
    testBuilder()
        .sql("SELECT f1.dim2 from foo f1 join foo f2 on f1.dim1 = f2.dim1 order by f1.dim2")
        .expectedResults(
            ImmutableList.of(
                new Object[]{null},
                new Object[]{null},
                new Object[]{""},
                new Object[]{"a"},
                new Object[]{"a"},
                new Object[]{"abc"}
            )
        )
        .run();
  }

  @Test
  public void testSubQuery()
  {
    String sql = "SELECT dim1, COUNT(*) FROM druid.foo "
        + "WHERE dim1 NOT IN ('ghi', 'abc', 'def') AND dim1 IS NOT NULL "
        + "GROUP BY dim1";
    testBuilder()
        .sql(sql)
        .expectedResults(
            ImmutableList.of(
                new Object[] {"", 1L},
                new Object[] {"1", 1L},
                new Object[] {"10.1", 1L},
                new Object[] {"2", 1L}
            )
        )
        .run();
  }

  @Test
  public void testRightJoinWithBroadcastHintIsRejected()
  {
    // The hint makes this a broadcast join even though the query defaults to sort-merge.
    testQueryThrows(
        "SELECT /*+ broadcast */ dim1, lookyloo.k\n"
        + "FROM foo RIGHT JOIN lookup.lookyloo ON foo.dim1 = lookyloo.k",
        QueryContext.ofMap(
            QueryContextParameters.DEBUG,
            true,
            QueryContextParameters.SQL_JOIN_ALGORITHM,
            JoinAlgorithm.SORT_MERGE
        ),
        DruidException.class,
        e -> Assertions.assertTrue(e.getMessage().contains("RIGHT JOIN is not supported by engine"), e.getMessage())
    );
  }

  @Test
  public void testRightJoinWithSortMergeHintUnderBroadcastContextIsRejected()
  {
    // The context check rejects this even though the join is hinted sort_merge.
    testQueryThrows(
        "SELECT /*+ sort_merge */ f1.dim1, f2.dim1\n"
        + "FROM foo f1 RIGHT JOIN foo f2 ON f1.dim1 = f2.dim1",
        QueryContext.ofMap(
            QueryContextParameters.DEBUG,
            true,
            QueryContextParameters.SQL_JOIN_ALGORITHM,
            JoinAlgorithm.BROADCAST
        ),
        DruidException.class,
        e -> Assertions.assertTrue(
            e.getMessage().contains("even with join hint[sort_merge]. Set sqlJoinAlgorithm[sortMerge]."),
            e.getMessage()
        )
    );
  }

  private void testRestrictedJoin(
      JoinAlgorithm joinAlgorithm,
      String sql,
      List<Object[]> regularUserResults,
      List<Object[]> superuserResults
  )
  {
    final Map<String, Object> context = QueryContext.ofMap(QueryContextParameters.SQL_JOIN_ALGORITHM, joinAlgorithm);
    testRestricted(sql, context, regularUserResults, superuserResults);
  }

  private void testRestricted(String sql, List<Object[]> regularUserResults, List<Object[]> superuserResults)
  {
    testRestricted(sql, Map.of(), regularUserResults, superuserResults);
  }

  /**
   * Runs a query over a restricted copy of {@code foo} or {@code numfoo},
   * once as a user who may only read the row where {@code m1} is 6,
   * and once as the superuser, who may read every row.
   */
  private void testRestricted(
      String sql,
      Map<String, Object> context,
      List<Object[]> regularUserResults,
      List<Object[]> superuserResults
  )
  {
    testBuilder()
        .authResult(CalciteTests.REGULAR_USER_AUTH_RESULT)
        .queryContext(context)
        .sql(sql)
        .expectedResults(regularUserResults)
        .run();
    testBuilder()
        .authResult(CalciteTests.SUPER_USER_AUTH_RESULT)
        .queryContext(context)
        .sql(sql)
        .expectedResults(superuserResults)
        .run();
  }
}
