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

package org.apache.druid.sql.calcite.rel;

import org.apache.calcite.plan.Convention;
import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexWindowBounds;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

public class PartialDruidQueryTest extends InitializedNullHandlingTest
{
  private static final RelDataType BIGINT = DruidTypeSystem.TYPE_FACTORY.createSqlType(SqlTypeName.BIGINT);
  private static final int A = 0;
  private static final int B = 1;
  private static final int C = 2;
  private static final int ROW_NUMBER = 3;

  private RelBuilder builder;
  /**
   * Rows with the columns a, b and c, in no order.
   */
  private RelNode input;

  @BeforeEach
  public void setUp()
  {
    final VolcanoPlanner planner = new VolcanoPlanner();
    planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
    planner.addRelTraitDef(RelCollationTraitDef.INSTANCE);
    builder = RelFactories.LOGICAL_BUILDER.create(
        RelOptCluster.create(planner, new RexBuilder(DruidTypeSystem.TYPE_FACTORY)),
        null
    );
    input = builder.values(new String[]{"a", "b", "c"}, 2, 1, 2, 1, 3, 3, 3, 2, 1).build();
  }

  @Test
  public void test_getTraitSet_windowWithoutSort()
  {
    final PartialDruidQuery query = window(sort(input, asc(B), desc(A)), group(List.of()));
    assertOrder(query, asc(B), desc(A));
  }

  @Test
  public void test_getTraitSet_windowSortsRows()
  {
    final PartialDruidQuery query = window(sort(input, asc(B), desc(A)), group(List.of(C), desc(B)));
    assertOrder(query, asc(C), desc(B));
  }

  @Test
  public void test_getTraitSet_inputHasOrderOfWindow()
  {
    final PartialDruidQuery query = window(sort(input, asc(C), desc(B), asc(A)), group(List.of(C), desc(B)));
    assertOrder(query, asc(C), desc(B), asc(A));
  }

  @Test
  public void test_getTraitSet_severalWindows()
  {
    final PartialDruidQuery query = window(
        sort(input, asc(C)),
        group(List.of(), asc(A)),
        group(List.of(), desc(B)),
        group(List.of())
    );
    assertOrder(query, desc(B));
  }

  @Test
  public void test_getTraitSet_constantInput()
  {
    // Rows that are sorted by each of their columns have several collations.
    final RelNode constantRows = builder.values(new String[]{"a", "b", "c"}, 1, 1, 1, 2, 2, 2).build();
    Assertions.assertTrue(constantRows.getTraitSet().getTraits(RelCollationTraitDef.INSTANCE).size() > 1);

    assertOrder(window(constantRows, group(List.of())));
    assertOrder(window(constantRows, group(List.of(), desc(B))), desc(B));
  }

  @Test
  public void test_getTraitSet_projectAboveWindow()
  {
    final PartialDruidQuery query = window(sort(input, asc(C), desc(B), asc(A)), group(List.of()));

    // The columns have other positions.
    assertOrder(query.withWindowProject(project(query, ROW_NUMBER, A, B, C)), asc(3), desc(2), asc(1));
    // Without b, the rows are only sorted by c.
    assertOrder(query.withWindowProject(project(query, A, C)), asc(1));
    // Without c, the rows aren't sorted.
    assertOrder(query.withWindowProject(project(query, A, B)));
  }

  @Test
  public void test_getTraitSet_outerQueryAboveWindow()
  {
    final PartialDruidQuery query = window(sort(input, asc(A)), group(List.of(), asc(C), desc(B), asc(A)));

    for (final boolean windowKeepsOrder : new boolean[]{true, false}) {
      final PlannerContext plannerContext = plannerContext(windowKeepsOrder);
      final PartialDruidQuery outerQuery = PartialDruidQuery.createOuterQuery(query, plannerContext);
      final PartialDruidQuery filtered = outerQuery.withWhereFilter(filter(outerQuery));
      final PartialDruidQuery projected = filtered.withSelectProject(
          (Project) builder.push(filtered.leafRel())
                           .project(
                               builder.field(ROW_NUMBER),
                               builder.field(C),
                               builder.call(SqlStdOperatorTable.PLUS, builder.field(B), builder.literal(1)),
                               builder.field(A)
                           )
                           .build()
      );

      final RelCollation orderOfWindow =
          windowKeepsOrder ? RelCollations.of(asc(C), desc(B), asc(A)) : RelCollations.EMPTY;
      Assertions.assertEquals(orderOfWindow, order(outerQuery, plannerContext));
      Assertions.assertEquals(orderOfWindow, order(filtered, plannerContext));
      Assertions.assertEquals(
          windowKeepsOrder ? RelCollations.of(asc(1)) : RelCollations.EMPTY,
          order(projected, plannerContext)
      );

      // The next outer query still knows that its rows come from a window function.
      Assertions.assertEquals(
          order(projected, plannerContext),
          order(PartialDruidQuery.createOuterQuery(projected, plannerContext), plannerContext)
      );
    }
  }

  @Test
  public void test_getTraitSet_sortAboveWindow()
  {
    final PartialDruidQuery query = window(input, group(List.of(), asc(A)));

    for (final boolean windowKeepsOrder : new boolean[]{true, false}) {
      final PlannerContext plannerContext = plannerContext(windowKeepsOrder);
      final PartialDruidQuery outerQuery = PartialDruidQuery.createOuterQuery(query, plannerContext);
      final PartialDruidQuery sorted = outerQuery.withSort((Sort) sort(outerQuery.leafRel(), desc(B)));

      Assertions.assertEquals(RelCollations.of(desc(B)), order(sorted, plannerContext));
      Assertions.assertEquals(
          RelCollations.of(desc(B)),
          order(PartialDruidQuery.createOuterQuery(sorted, plannerContext), plannerContext)
      );
    }
  }

  /**
   * Checks the order of the rows if the engine has {@link EngineFeature#WINDOW_KEEPS_ORDER}.
   * They must not have any order otherwise.
   */
  private static void assertOrder(final PartialDruidQuery query, final RelFieldCollation... expected)
  {
    Assertions.assertEquals(RelCollations.of(expected), order(query, plannerContext(true)));
    Assertions.assertEquals(RelCollations.EMPTY, order(query, plannerContext(false)));
  }

  private static RelCollation order(final PartialDruidQuery query, final PlannerContext plannerContext)
  {
    return query.getTraitSet(Convention.NONE, plannerContext).getTrait(RelCollationTraitDef.INSTANCE);
  }

  private static PlannerContext plannerContext(final boolean windowKeepsOrder)
  {
    final PlannerContext plannerContext = Mockito.mock(PlannerContext.class);
    Mockito.when(plannerContext.featureAvailable(EngineFeature.WINDOW_KEEPS_ORDER)).thenReturn(windowKeepsOrder);
    return plannerContext;
  }

  private static PartialDruidQuery window(final RelNode input, final Window.Group... groups)
  {
    final RelDataTypeFactory.Builder rowType =
        DruidTypeSystem.TYPE_FACTORY.builder().addAll(input.getRowType().getFieldList());
    for (int i = 0; i < groups.length; i++) {
      rowType.add("w" + i, BIGINT);
    }
    return PartialDruidQuery.create(input).withWindow(
        LogicalWindow.create(input.getTraitSet(), input, List.of(), rowType.build(), List.of(groups))
    );
  }

  private static Window.Group group(final List<Integer> partitionColumns, final RelFieldCollation... orderBy)
  {
    return new Window.Group(
        ImmutableBitSet.of(partitionColumns),
        true,
        RexWindowBounds.UNBOUNDED_PRECEDING,
        RexWindowBounds.CURRENT_ROW,
        RexWindowExclusion.EXCLUDE_NO_OTHER,
        RelCollations.of(orderBy),
        List.of(new Window.RexWinAggCall(SqlStdOperatorTable.ROW_NUMBER, BIGINT, List.of(), 0, false, false))
    );
  }

  private Project project(final PartialDruidQuery query, final Integer... columns)
  {
    return (Project) builder.push(query.leafRel()).project(builder.fields(List.of(columns))).build();
  }

  private Filter filter(final PartialDruidQuery query)
  {
    return (Filter) builder.push(query.leafRel())
                           .filter(builder.greaterThan(builder.field(A), builder.literal(1)))
                           .build();
  }

  private static RelNode sort(final RelNode input, final RelFieldCollation... orderBy)
  {
    return LogicalSort.create(input, RelCollations.of(orderBy), null, null);
  }

  private static RelFieldCollation asc(final int column)
  {
    return new RelFieldCollation(column, RelFieldCollation.Direction.ASCENDING);
  }

  private static RelFieldCollation desc(final int column)
  {
    return new RelFieldCollation(column, RelFieldCollation.Direction.DESCENDING);
  }
}
