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
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteUnionQueryTest;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Runs {@link CalciteUnionQueryTest} with Dart and the decoupled planner.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public class DecoupledDartCalciteUnionQueryTest extends CalciteUnionQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED_DART);

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  /**
   * Skips nothing. With the coupled planner, MSQ only supports unions of tables.
   * Here, each input of a union has a stage of its own, so it can be any query.
   */
  @Override
  protected void msqIncompatible()
  {
  }

  @Test
  public void testUnionAllOfAggregateJoinAndSubquery()
  {
    // The inputs also have different column names and types.
    testBuilder()
        .sql(
            """
                SELECT dim2, COUNT(*) FROM foo WHERE dim2 = 'a' GROUP BY dim2
                UNION ALL
                SELECT a.dim1, b.m1 / 4 FROM foo a INNER JOIN numfoo b ON a.dim1 = b.dim1 WHERE a.dim2 = 'abc'
                UNION ALL
                SELECT x, y FROM (SELECT dim1 AS x, l1 AS y, m1 FROM numfoo WHERE m1 > 1) WHERE m1 < 3"""
        )
        .expectedResults(
            inAnyOrder(
                new Object[]{"a", 2.0f},
                new Object[]{"def", 1.25f},
                new Object[]{"10.1", 325323.0f}
            )
        )
        .run();
  }

  @Test
  public void testUnionAllOfLimits()
  {
    testBuilder()
        .sql(
            """
                (SELECT dim1 FROM foo ORDER BY dim1 LIMIT 2)
                UNION ALL
                (SELECT dim1 FROM foo ORDER BY dim1 DESC LIMIT 2)"""
        )
        .expectedResults(
            inAnyOrder(
                new Object[]{""},
                new Object[]{"1"},
                new Object[]{"def"},
                new Object[]{"abc"}
            )
        )
        .run();
  }

  @Test
  public void testUnionAllOrderByLimitOffset()
  {
    testBuilder()
        .sql("SELECT dim1 FROM foo UNION ALL SELECT dim2 FROM foo ORDER BY dim1 DESC LIMIT 3 OFFSET 1")
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc"},
                new Object[]{"abc"},
                new Object[]{"a"}
            )
        )
        .run();
  }

  @Test
  public void testUnionDistinct()
  {
    testBuilder()
        .sql("SELECT dim1 FROM foo UNION SELECT dim2 FROM foo")
        .expectedResults(
            inAnyOrder(
                new Object[]{null},
                new Object[]{""},
                new Object[]{"1"},
                new Object[]{"10.1"},
                new Object[]{"2"},
                new Object[]{"a"},
                new Object[]{"abc"},
                new Object[]{"def"}
            )
        )
        .run();
  }

  @Test
  public void testUnionAllWithEmptyInput()
  {
    // The planner cannot see that the first input has no rows.
    testBuilder()
        .sql(
            """
                SELECT dim1 FROM foo WHERE dim1 = 'nosuchvalue'
                UNION ALL
                SELECT dim2 FROM foo WHERE dim2 = 'abc'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc"}))
        .run();
  }

  @Test
  public void testNestedUnionAllWithLimit()
  {
    // The planner cannot merge the two unions, because the limit applies to the inner one only.
    testBuilder()
        .sql(
            """
                SELECT x FROM (SELECT dim1 AS x FROM foo UNION ALL SELECT dim2 FROM foo ORDER BY x DESC LIMIT 2)
                UNION ALL
                SELECT dim1 FROM foo WHERE dim1 = '1'"""
        )
        .expectedResults(
            inAnyOrder(
                new Object[]{"def"},
                new Object[]{"abc"},
                new Object[]{"1"}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource(JoinAlgorithm.class)
  public void testJoinOfUnionAlls(final JoinAlgorithm joinAlgorithm)
  {
    testBuilder()
        .sql(
            """
                SELECT a.x, COUNT(*)
                FROM (SELECT dim1 AS x FROM foo UNION ALL SELECT dim2 FROM foo) a
                INNER JOIN (SELECT dim1 AS x FROM numfoo UNION ALL SELECT dim4 FROM numfoo) b ON a.x = b.x
                GROUP BY a.x"""
        )
        .queryContext(QueryContext.ofMap(QueryContextParameters.SQL_JOIN_ALGORITHM, joinAlgorithm))
        .expectedResults(
            inAnyOrder(
                new Object[]{"", 2L},
                new Object[]{"1", 1L},
                new Object[]{"10.1", 1L},
                new Object[]{"2", 1L},
                new Object[]{"a", 6L},
                new Object[]{"abc", 2L},
                new Object[]{"def", 1L}
            )
        )
        .run();
  }

  private static ResultsVerifier inAnyOrder(final Object[]... rows)
  {
    return new UnorderedResultsVerifier(ImmutableList.copyOf(rows), ResultMatchMode.EQUALS, null);
  }
}
