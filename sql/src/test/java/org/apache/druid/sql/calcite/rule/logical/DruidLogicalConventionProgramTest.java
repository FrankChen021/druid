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
import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexWindowBounds;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

public class DruidLogicalConventionProgramTest extends InitializedNullHandlingTest
{
  private static final RexBuilder REX_BUILDER = new RexBuilder(DruidTypeSystem.TYPE_FACTORY);
  private static final RelDataType INPUT_TYPE = DruidTypeSystem.TYPE_FACTORY.builder()
                                                                            .add("x", SqlTypeName.BIGINT)
                                                                            .add("y", SqlTypeName.DOUBLE)
                                                                            .build();
  private static final RexNode X = RexInputRef.of(0, INPUT_TYPE);
  private static final RexNode Y = RexInputRef.of(1, INPUT_TYPE);
  private static final RexNode CONSTANT = REX_BUILDER.makeLiteral("c");

  private RelNode input;

  @BeforeEach
  public void setUp()
  {
    final VolcanoPlanner planner = new VolcanoPlanner();
    planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
    planner.addRelTraitDef(RelCollationTraitDef.INSTANCE);
    input = LogicalValues.create(
        RelOptCluster.create(planner, REX_BUILDER),
        INPUT_TYPE,
        ImmutableList.of(row(2, 1.5), row(1, 2.7), row(1, 2.5))
    );
  }

  @Test
  public void test_run_constantSortKey()
  {
    final RelNode sortBelowProject = project(sort(input, null, asc(0)), CONSTANT, X);
    final String expected = """
        DruidProject($f0=['c'], $f1=[$0], druid=[logical])
          DruidSort(sort0=[$0], dir0=[ASC], druid=[logical])
            DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
        """;
    Assertions.assertEquals(expected, run(sortBelowProject, asc(0), asc(1)));
    Assertions.assertEquals(expected, run(sortBelowProject, asc(1), desc(0)));

    Assertions.assertEquals(
        """
            DruidSort(sort0=[$1], dir0=[ASC], druid=[logical])
              DruidProject($f0=['c'], $f1=[$0], druid=[logical])
                DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(project(input, CONSTANT, X), null, asc(1)), asc(0), asc(1))
    );
  }

  @Test
  public void test_run_onlyConstantSortKeys()
  {
    Assertions.assertEquals(
        """
            DruidProject($f0=['c'], druid=[logical])
              DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(project(input, CONSTANT), desc(0))
    );
  }

  @Test
  public void test_run_sameColumnTwice()
  {
    Assertions.assertEquals(
        """
            DruidProject($f0=[$0], $f1=[$0], $f2=[$1], druid=[logical])
              DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[DESC], druid=[logical])
                DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(project(sort(input, null, asc(0), desc(1)), X, X, Y), asc(0), desc(1), desc(2))
    );
  }

  @Test
  public void test_run_cast()
  {
    final RexNode cast = REX_BUILDER.makeAbstractCast(X.getType(), Y, false);
    Assertions.assertEquals(
        """
            DruidProject($f0=[$0], $f1=[CAST($1):BIGINT NOT NULL], druid=[logical])
              DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], druid=[logical])
                DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(project(sort(input, null, asc(0), asc(1)), X, cast), asc(0), asc(1))
    );
    // Rows with different values of y have the same result of the cast, and aren't sorted by x.
    assertCannotPlan(project(sort(input, null, asc(1), asc(0)), cast, X), asc(0), asc(1));
  }

  @Test
  public void test_run_noRows()
  {
    Assertions.assertEquals(
        """
            DruidValues(tuples=[[]])
            """,
        run(LogicalValues.createEmpty(input.getCluster(), INPUT_TYPE), desc(1), asc(0))
    );
  }

  /**
   * If an optimization drops a sort by mistake, the query must fail and not return its rows in the wrong order.
   */
  @Test
  public void test_run_missingSort()
  {
    assertCannotPlan(input, asc(0));
    assertCannotPlan(project(input, CONSTANT, X), asc(0), asc(1));
    assertCannotPlan(sort(input, null, asc(0)), asc(0), asc(1));
    assertCannotPlan(sort(input, null, asc(0)), desc(0));
    assertCannotPlan(sort(input, null, asc(1), asc(0)), asc(0), asc(1));
    // STRING_TO_MV returns several values in one row, and the planner can't tell it from other string functions.
    assertCannotPlan(
        project(sort(input, null, asc(0)), REX_BUILDER.makeCall(SqlStdOperatorTable.UPPER, CONSTANT), X),
        asc(0),
        asc(1)
    );
  }

  /**
   * Increasing functions keep the order of a sort key, but not that of the next one, because different values can have the same result.
   */
  @Test
  public void test_run_sortByFunctionOfSortKey()
  {
    final RelNode sorted = sort(input, 2, desc(1), asc(0));
    final RelNode rounded = project(
        sorted,
        X,
        REX_BUILDER.makeCall(SqlStdOperatorTable.FLOOR, Y),
        REX_BUILDER.makeCall(SqlStdOperatorTable.CEIL, REX_BUILDER.makeAbstractCast(X.getType(), Y, false))
    );
    Assertions.assertEquals(
        """
            DruidProject($f0=[$0], $f1=[FLOOR($1)], $f2=[CEIL(CAST($1):BIGINT NOT NULL)], druid=[logical])
              DruidSort(sort0=[$1], sort1=[$0], dir0=[DESC], dir1=[ASC], fetch=[2], druid=[logical])
                DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(rounded, null, desc(1), desc(2)), desc(1), desc(2))
    );
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$1], sort1=[$0], dir0=[DESC], dir1=[ASC], druid=[logical])
              DruidProject($f0=[$0], $f1=[FLOOR($1)], $f2=[CEIL(CAST($1):BIGINT NOT NULL)], druid=[logical])
                DruidSort(sort0=[$1], sort1=[$0], dir0=[DESC], dir1=[ASC], fetch=[2], druid=[logical])
                  DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(rounded, null, desc(1), asc(0)), desc(1), asc(0))
    );
    // As text, numbers have another order.
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$0], dir0=[DESC], druid=[logical])
              DruidProject($f0=[CAST($1):VARCHAR NOT NULL], druid=[logical])
                DruidSort(sort0=[$1], sort1=[$0], dir0=[DESC], dir1=[ASC], fetch=[2], druid=[logical])
                  DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(project(sorted, REX_BUILDER.makeAbstractCast(DruidTypeSystem.TYPE_FACTORY.createSqlType(SqlTypeName.VARCHAR), Y, false)), null, desc(0)), desc(0))
    );
  }

  /**
   * {@link CoreRules#SORT_REMOVE} removes a second sort if the rows are in its order already.
   */
  @Test
  public void test_run_sortOfSortedRows()
  {
    final RelNode sorted = filter(
        project(sort(input, 2, asc(0), asc(1)), X, REX_BUILDER.makeCall(SqlStdOperatorTable.FLOOR, Y))
    );
    Assertions.assertEquals(
        """
            DruidFilter(condition=[<($0, $1)])
              DruidProject($f0=[$0], $f1=[FLOOR($1)], druid=[logical])
                DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                  DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(sorted, null, asc(0)), asc(0))
    );
    // FLOOR is monotonic, but the rows are only sorted by y if they have the same value of x.
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$1], dir0=[ASC], druid=[logical])
              DruidFilter(condition=[<($0, $1)])
                DruidProject($f0=[$0], $f1=[FLOOR($1)], druid=[logical])
                  DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                    DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(sorted, null, asc(1)), asc(1))
    );
  }

  /**
   * The window function sorts the rows by another column, so the sort of its result must stay.
   */
  @Test
  public void test_run_sortOfWindowResult()
  {
    final RelNode window = rowNumber(sort(input, 2, asc(0), asc(1)), desc(1));
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$0], dir0=[ASC], druid=[logical])
              DruidFilter(condition=[<($0, $1)])
                DruidWindow(window#0=[window(order by [1 DESC] rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
                  DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                    DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(filter(window), null, asc(0)), asc(0))
    );
  }

  /**
   * After the window function, the rows are still sorted by the first key, but no longer by the second one.
   */
  @Test
  public void test_run_sortOfWindowResultByFirstKey()
  {
    final RelNode window = rowNumber(sort(input, 2, asc(0), asc(1)), asc(0), desc(1));
    Assertions.assertEquals(
        """
            DruidWindow(window#0=[window(order by [0, 1 DESC] rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
              DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(window, null, asc(0)), asc(0))
    );
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], druid=[logical])
              DruidWindow(window#0=[window(order by [0, 1 DESC] rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
                DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                  DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(window, null, asc(0), asc(1)), asc(0), asc(1))
    );
  }

  /**
   * The rows stay in the order of the input if the window function doesn't need another one and the engine doesn't shuffle them.
   */
  @Test
  public void test_run_sortOfWindowResultInInputOrder()
  {
    final RelNode window = rowNumber(sort(input, 2, asc(0), asc(1)));
    Assertions.assertEquals(
        """
            DruidWindow(window#0=[window(rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
              DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(true, sort(window, null, asc(0)), asc(0))
    );
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$0], dir0=[ASC], druid=[logical])
              DruidWindow(window#0=[window(rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
                DruidSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[2], druid=[logical])
                  DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(false, sort(window, null, asc(0)), asc(0))
    );
  }

  /**
   * The rows of this list are sorted by both columns, but the window function only needs the first one.
   */
  @Test
  public void test_run_sortOfWindowResultForListInSeveralOrders()
  {
    final RelNode list = LogicalValues.create(
        input.getCluster(),
        INPUT_TYPE,
        ImmutableList.of(row(1, 1.5), row(2, 2.5))
    );
    final RelNode window = rowNumber(list, asc(0));
    Assertions.assertEquals(
        """
            DruidWindow(window#0=[window(order by [0] rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
              DruidValues(tuples=[[{ 1, 1.5E0 }, { 2, 2.5E0 }]])
            """,
        run(sort(window, null, asc(0)), asc(0))
    );
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$1], dir0=[ASC], druid=[logical])
              DruidWindow(window#0=[window(order by [0] rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
                DruidValues(tuples=[[{ 1, 1.5E0 }, { 2, 2.5E0 }]])
            """,
        run(sort(window, null, asc(1)), asc(1))
    );
  }

  /**
   * Calcite claims the order of the whole projection for the window functions in it, and there the columns can have other positions.
   */
  @Test
  public void test_run_windowClaimsOrderOfOtherColumn()
  {
    final RelNode window = rowNumber(sort(input, 2, asc(0)));
    final RelNode windowWithWrongClaim =
        window.copy(window.getTraitSet().replace(RelCollations.of(asc(1))), window.getInputs());
    Assertions.assertEquals(
        """
            DruidSort(sort0=[$1], dir0=[ASC], druid=[logical])
              DruidWindow(window#0=[window(rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()])])
                DruidSort(sort0=[$0], dir0=[ASC], fetch=[2], druid=[logical])
                  DruidValues(tuples=[[{ 2, 1.5E0 }, { 1, 2.7E0 }, { 1, 2.5E0 }]])
            """,
        run(sort(windowWithWrongClaim, null, asc(1)), asc(1))
    );
  }

  private static void assertCannotPlan(final RelNode rel, final RelFieldCollation... order)
  {
    Assertions.assertThrows(RelOptPlanner.CannotPlanException.class, () -> run(rel, order));
  }

  private static String run(final RelNode rel, final RelFieldCollation... order)
  {
    return run(true, rel, order);
  }

  private static String run(final boolean windowKeepsOrder, final RelNode rel, final RelFieldCollation... order)
  {
    final DruidLogicalConventionProgram program = new DruidLogicalConventionProgram(
        ImmutableList.<RelOptRule>builder()
                     .add(CoreRules.SORT_REMOVE)
                     .addAll(new DruidLogicalRules(null).rules())
                     .build(),
        windowKeepsOrder
    );
    final RelNode result = program.run(
        rel.getCluster().getPlanner(),
        rel,
        rel.getCluster()
           .traitSet()
           .replace(DruidLogicalConvention.instance())
           .replace(RelCollations.of(order)),
        List.of(),
        List.of()
    );
    return RelOptUtil.toString(result);
  }

  private static RelNode sort(final RelNode input, @Nullable final Integer limit, final RelFieldCollation... keys)
  {
    return LogicalSort.create(
        input,
        RelCollations.of(keys),
        null,
        limit == null ? null : REX_BUILDER.makeExactLiteral(BigDecimal.valueOf(limit))
    );
  }

  private static RelNode filter(final RelNode input)
  {
    return LogicalFilter.create(
        input,
        REX_BUILDER.makeCall(
            SqlStdOperatorTable.LESS_THAN,
            RexInputRef.of(0, input.getRowType()),
            RexInputRef.of(1, input.getRowType())
        )
    );
  }

  /**
   * Adds the column {@code ROW_NUMBER() OVER (ORDER BY ...)}, and claims that the rows are still in the order of the input, as Calcite does.
   */
  private static RelNode rowNumber(final RelNode input, final RelFieldCollation... orderKeys)
  {
    final Window.Group group = new Window.Group(
        ImmutableBitSet.of(),
        true,
        RexWindowBounds.UNBOUNDED_PRECEDING,
        RexWindowBounds.CURRENT_ROW,
        RexWindowExclusion.EXCLUDE_NO_OTHER,
        RelCollations.of(orderKeys),
        List.of(new Window.RexWinAggCall(SqlStdOperatorTable.ROW_NUMBER, X.getType(), List.of(), 0, false, false))
    );
    final RelDataType rowType = DruidTypeSystem.TYPE_FACTORY.builder()
                                                            .addAll(input.getRowType().getFieldList())
                                                            .add("rn", X.getType())
                                                            .build();
    return LogicalWindow.create(input.getTraitSet(), input, List.of(), rowType, List.of(group));
  }

  private static RelNode project(final RelNode input, final RexNode... projects)
  {
    return LogicalProject.create(
        input,
        List.of(),
        List.of(projects),
        IntStream.range(0, projects.length).mapToObj(i -> "$f" + i).toList(),
        Set.of()
    );
  }

  private static ImmutableList<RexLiteral> row(final long x, final double y)
  {
    return ImmutableList.of(
        REX_BUILDER.makeExactLiteral(BigDecimal.valueOf(x), X.getType()),
        REX_BUILDER.makeApproxLiteral(BigDecimal.valueOf(y), Y.getType())
    );
  }

  private static RelFieldCollation asc(final int field)
  {
    return new RelFieldCollation(field, RelFieldCollation.Direction.ASCENDING);
  }

  private static RelFieldCollation desc(final int field)
  {
    return new RelFieldCollation(field, RelFieldCollation.Direction.DESCENDING);
  }
}
