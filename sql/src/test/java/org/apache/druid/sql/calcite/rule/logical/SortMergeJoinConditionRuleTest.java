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

package org.apache.druid.sql.calcite.rule.logical;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.sql.calcite.planner.DruidHint;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;

/**
 * All joins have the inputs {@code l(id, x)} and {@code r(id, x)}.
 */
public class SortMergeJoinConditionRuleTest extends InitializedNullHandlingTest
{
  private static final RexBuilder REX_BUILDER = new RexBuilder(DruidTypeSystem.TYPE_FACTORY);
  private static final RelDataType BIGINT = DruidTypeSystem.TYPE_FACTORY.createSqlType(SqlTypeName.BIGINT);
  private static final RexNode EQUAL_IDS = REX_BUILDER.makeCall(SqlStdOperatorTable.EQUALS, field(0), field(2));
  private static final RexNode LEFT_X_ABOVE_5 = REX_BUILDER.makeCall(SqlStdOperatorTable.GREATER_THAN, field(1), literal(5));
  private static final RexNode RIGHT_X_ABOVE_5 = REX_BUILDER.makeCall(SqlStdOperatorTable.GREATER_THAN, field(3), literal(5));
  private static final RexNode RIGHT_X_IS_5 = REX_BUILDER.makeCall(SqlStdOperatorTable.EQUALS, field(3), literal(5));

  @Test
  public void test_leftJoin()
  {
    Assertions.assertEquals(
        """
            LogicalJoin(condition=[=($0, $2)], joinType=[left])
              LogicalValues(tuples=[[{ 1, 1 }]])
              LogicalFilter(condition=[>($1, 5)])
                LogicalValues(tuples=[[{ 2, 2 }]])
            """,
        run(JoinAlgorithm.SORT_MERGE, join(JoinRelType.LEFT, List.of(), EQUAL_IDS, RIGHT_X_ABOVE_5))
    );
  }

  @Test
  public void test_leftJoin_onlyRightCondition()
  {
    Assertions.assertEquals(
        """
            LogicalJoin(condition=[true], joinType=[left])
              LogicalValues(tuples=[[{ 1, 1 }]])
              LogicalFilter(condition=[>($1, 5)])
                LogicalValues(tuples=[[{ 2, 2 }]])
            """,
        run(JoinAlgorithm.SORT_MERGE, join(JoinRelType.LEFT, List.of(), RIGHT_X_ABOVE_5))
    );
  }

  @Test
  public void test_rightJoin()
  {
    Assertions.assertEquals(
        """
            LogicalProject(id=[$0], x=[$1], id0=[$3], x0=[$4])
              LogicalJoin(condition=[AND(=($0, $3), =($2, $5))], joinType=[right])
                LogicalProject(id=[$0], x=[$1], $f2=[true])
                  LogicalValues(tuples=[[{ 1, 1 }]])
                LogicalProject(id=[$0], x=[$1], $f2=[>($1, 5)])
                  LogicalValues(tuples=[[{ 2, 2 }]])
            """,
        run(JoinAlgorithm.SORT_MERGE, join(JoinRelType.RIGHT, List.of(), EQUAL_IDS, RIGHT_X_ABOVE_5))
    );
  }

  @Test
  public void test_fullJoin()
  {
    Assertions.assertEquals(
        """
            LogicalProject(id=[$0], x=[$1], id0=[$3], x0=[$4])
              LogicalJoin(condition=[AND(=($0, $3), =($2, $5))], joinType=[full])
                LogicalProject(id=[$0], x=[$1], $f2=[true])
                  LogicalValues(tuples=[[{ 1, 1 }]])
                LogicalProject(id=[$0], x=[$1], $f2=[>($1, 5)])
                  LogicalValues(tuples=[[{ 2, 2 }]])
            """,
        run(JoinAlgorithm.SORT_MERGE, join(JoinRelType.FULL, List.of(), EQUAL_IDS, RIGHT_X_ABOVE_5))
    );
  }

  /**
   * A hint can ask for a sort-merge join. It can also ask for a broadcast join instead of one,
   * but broadcast joins don't support this condition either.
   */
  @Test
  public void test_leftJoin_hints()
  {
    final String expected = """
        LogicalJoin(condition=[=($0, $2)], joinType=[left])
          LogicalValues(tuples=[[{ 1, 1 }]])
          LogicalFilter(condition=[>($1, 5)])
            LogicalValues(tuples=[[{ 2, 2 }]])
        """;
    final RelNode sortMerge = join(JoinRelType.LEFT, List.of("sort_merge"), EQUAL_IDS, RIGHT_X_ABOVE_5);
    Assertions.assertEquals(expected, run(JoinAlgorithm.BROADCAST, sortMerge));
    final RelNode broadcast = join(JoinRelType.LEFT, List.of("broadcast"), EQUAL_IDS, RIGHT_X_ABOVE_5);
    Assertions.assertEquals(expected, run(JoinAlgorithm.SORT_MERGE, broadcast));
  }

  /**
   * Broadcast joins support this condition, so the join doesn't need a filter.
   * With one, it couldn't read its right table directly any more.
   */
  @Test
  public void test_leftJoin_broadcastHint_supportedCondition()
  {
    assertUnchanged(JoinAlgorithm.SORT_MERGE, join(JoinRelType.LEFT, List.of("broadcast"), EQUAL_IDS, RIGHT_X_IS_5));
  }

  /**
   * Native queries only have broadcast joins, so they ignore the hint.
   */
  @Test
  public void test_nativeEngine()
  {
    for (final JoinRelType type : List.of(JoinRelType.LEFT, JoinRelType.RIGHT, JoinRelType.FULL)) {
      final RelNode join = join(type, List.of("sort_merge"), EQUAL_IDS, RIGHT_X_IS_5);
      Assertions.assertEquals(RelOptUtil.toString(join), run(NativeSqlEngine.NAME, JoinAlgorithm.BROADCAST, join));
    }
  }

  @Test
  public void test_unchanged()
  {
    assertUnchanged(JoinAlgorithm.SORT_MERGE, join(JoinRelType.INNER, List.of(), EQUAL_IDS, RIGHT_X_ABOVE_5));
    assertUnchanged(JoinAlgorithm.SORT_MERGE, join(JoinRelType.LEFT, List.of(), EQUAL_IDS));
    assertUnchanged(JoinAlgorithm.SORT_MERGE, join(JoinRelType.LEFT, List.of(), EQUAL_IDS, LEFT_X_ABOVE_5));
    assertUnchanged(JoinAlgorithm.BROADCAST, join(JoinRelType.LEFT, List.of(), EQUAL_IDS, RIGHT_X_ABOVE_5));
  }

  private static void assertUnchanged(final JoinAlgorithm joinAlgorithm, final RelNode join)
  {
    Assertions.assertEquals(RelOptUtil.toString(join), run(joinAlgorithm, join));
  }

  private static String run(final JoinAlgorithm joinAlgorithm, final RelNode join)
  {
    return run("msq-dart", joinAlgorithm, join);
  }

  private static String run(final String engineName, final JoinAlgorithm joinAlgorithm, final RelNode join)
  {
    final SqlEngine engine = Mockito.mock(SqlEngine.class);
    Mockito.when(engine.name()).thenReturn(engineName);
    final PlannerContext plannerContext = Mockito.mock(PlannerContext.class);
    Mockito.when(plannerContext.getEngine()).thenReturn(engine);
    Mockito.when(plannerContext.getJoinAlgorithm()).thenReturn(joinAlgorithm);
    final HepPlanner planner = new HepPlanner(
        HepProgram.builder().addRuleInstance(new SortMergeJoinConditionRule(plannerContext)).build()
    );
    planner.setRoot(join);
    return RelOptUtil.toString(planner.findBestExp());
  }

  private static RelNode join(final JoinRelType type, final List<String> hints, final RexNode... conditions)
  {
    final RelOptCluster cluster = RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), REX_BUILDER);
    cluster.setHintStrategies(DruidHint.HINT_STRATEGY_TABLE);
    return LogicalJoin.create(
        input(cluster, 1),
        input(cluster, 2),
        hints.stream().map(hint -> RelHint.builder(hint).build()).toList(),
        conditions.length == 1 ? conditions[0] : REX_BUILDER.makeCall(SqlStdOperatorTable.AND, conditions),
        Set.of(),
        type
    );
  }

  private static RelNode input(final RelOptCluster cluster, final int value)
  {
    return LogicalValues.create(
        cluster,
        DruidTypeSystem.TYPE_FACTORY.builder().add("id", BIGINT).add("x", BIGINT).build(),
        ImmutableList.of(ImmutableList.of(literal(value), literal(value)))
    );
  }

  private static RexInputRef field(final int index)
  {
    return new RexInputRef(index, BIGINT);
  }

  private static RexLiteral literal(final int value)
  {
    return REX_BUILDER.makeExactLiteral(BigDecimal.valueOf(value), BIGINT);
  }
}
