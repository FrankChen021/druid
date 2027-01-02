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

import org.apache.calcite.avatica.util.TimeUnitRange;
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
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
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
    final PartialDruidQuery query = window(outerQuery(sorted(asc(B), desc(A))), group(List.of()));
    assertOrder(query, asc(B), desc(A));
  }

  @Test
  public void test_getTraitSet_windowSortsRows()
  {
    final PartialDruidQuery query = window(outerQuery(sorted(asc(B), desc(A))), group(List.of(C), desc(B)));
    assertOrder(query, asc(C), desc(B));
  }

  @Test
  public void test_getTraitSet_inputHasOrderOfWindow()
  {
    final PartialDruidQuery query = window(
        outerQuery(sorted(asc(C), desc(B), asc(A))),
        group(List.of(C), desc(B))
    );
    assertOrder(query, asc(C), desc(B), asc(A));
  }

  @Test
  public void test_getTraitSet_inputDoesNotPromiseOrder()
  {
    final PartialDruidQuery query = PartialDruidQuery.create(input);
    final PartialDruidQuery groups = groupBy(query, ImmutableBitSet.of(A, B));
    final PartialDruidQuery filtered = outerQuery(groups.withHavingFilter(filter(groups)));

    // The filter returns sorted rows, but its traits don't say so.
    // So the planner can replace it by one that returns them in another order.
    assertInputOrder(filtered, asc(A), asc(B));
    assertOrder(filtered);
    assertOrder(window(filtered, group(List.of())));
    assertOrder(window(filtered, group(List.of(A))), asc(A));
  }

  @Test
  public void test_getTraitSet_severalWindows()
  {
    final PartialDruidQuery query = window(
        outerQuery(sorted(asc(C))),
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

    final PartialDruidQuery query = PartialDruidQuery.create(constantRows);
    assertOrder(window(query, group(List.of())));
    assertOrder(window(query, group(List.of(), desc(B))), desc(B));
  }

  @Test
  public void test_getTraitSet_projectAboveWindow()
  {
    final PartialDruidQuery query = window(outerQuery(sorted(asc(C), desc(B), asc(A))), group(List.of()));

    // The columns have other positions.
    assertOrder(query.withWindowProject(project(query, ROW_NUMBER, A, B, C)), asc(3), desc(2), asc(1));
    // Without b, the rows are only sorted by c.
    assertOrder(query.withWindowProject(project(query, A, C)), asc(1));
    // Without c, the rows aren't sorted.
    assertOrder(query.withWindowProject(project(query, A, B)));
  }

  /**
   * The planner leaves out a sort if the window function returns the rows in its order.
   * Then the projection above the sort reads the rows of the window function.
   */
  @Test
  public void test_getTraitSet_projectAboveSortOfWindow()
  {
    final PartialDruidQuery query = window(PartialDruidQuery.create(input), group(List.of(), desc(A), asc(B)));
    final Project project = (Project) builder.push(sort(query, desc(A)))
                                             .project(
                                                 builder.cast(builder.field(A), SqlTypeName.DOUBLE),
                                                 builder.field(ROW_NUMBER)
                                             )
                                             .build();

    Assertions.assertEquals(RelCollations.of(desc(0)), order(query.withWindowProject(project), plannerContext(true)));
  }

  @Test
  public void test_getTraitSet_outerQueryAboveWindow()
  {
    final PartialDruidQuery query = window(
        outerQuery(sorted(asc(A))),
        group(List.of(), asc(C), desc(B), asc(A))
    );

    for (final boolean windowKeepsOrder : new boolean[]{true, false}) {
      final PlannerContext plannerContext = plannerContext(windowKeepsOrder);
      final PartialDruidQuery outerQuery = PartialDruidQuery.createOuterQuery(query, plannerContext);
      final PartialDruidQuery filtered = outerQuery.withWhereFilter(filter(outerQuery));
      final PartialDruidQuery projected = filtered.withSelectProject(
          withoutCollation(
              (Project) builder.push(filtered.leafRel())
                               .project(
                                   builder.field(ROW_NUMBER),
                                   builder.field(C),
                                   plusOne(B),
                                   builder.field(A)
                               )
                               .build()
          )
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
    final PartialDruidQuery query = window(PartialDruidQuery.create(input), group(List.of(), asc(A)));

    for (final boolean windowKeepsOrder : new boolean[]{true, false}) {
      final PlannerContext plannerContext = plannerContext(windowKeepsOrder);
      final PartialDruidQuery outerQuery = PartialDruidQuery.createOuterQuery(query, plannerContext);
      final PartialDruidQuery sorted = outerQuery.withSort(sort(outerQuery, desc(B)));

      Assertions.assertEquals(RelCollations.of(desc(B)), order(sorted, plannerContext));
      Assertions.assertEquals(
          RelCollations.of(desc(B)),
          order(PartialDruidQuery.createOuterQuery(sorted, plannerContext), plannerContext)
      );
    }
  }

  @Test
  public void test_getTraitSet_groups()
  {
    final PartialDruidQuery query = PartialDruidQuery.create(input);
    final PartialDruidQuery groups = groupBy(query, ImmutableBitSet.of(A, B));

    assertOrder(groups, asc(A), asc(B));
    // The columns have other positions.
    assertOrder(groups.withAggregateProject(project(groups, B, A)), asc(1), asc(0));
    // Without a, the rows aren't sorted.
    assertOrder(groups.withAggregateProject(project(groups, B)));

    // Neither are the rows of GROUPING SETS.
    assertOrder(groupBy(query, ImmutableBitSet.of(A, B), ImmutableBitSet.of(A)));
  }

  @Test
  public void test_computeInputCollation_groups()
  {
    final PartialDruidQuery query = PartialDruidQuery.create(input);
    final PartialDruidQuery groups = groupBy(query, ImmutableBitSet.of(A, B, C));
    final PartialDruidQuery filtered = groups.withHavingFilter(filter(groups));

    assertInputOrder(outerQuery(groups), asc(A), asc(B), asc(C));
    assertInputOrder(outerQuery(filtered), asc(A), asc(B), asc(C));
    assertInputOrder(outerQuery(filtered.withAggregateProject(project(filtered, C, A))), asc(1));
    assertInputOrder(outerQuery(groupBy(query, ImmutableBitSet.of(A, B), ImmutableBitSet.of(A))));
  }

  @Test
  public void test_computeInputCollation_groupsWithExpression()
  {
    // A subquery can rename __time.
    final RelDataType rowType = DruidTypeSystem.TYPE_FACTORY.builder()
                                                            .add("a", SqlTypeName.BIGINT)
                                                            .add("renamed_time", SqlTypeName.TIMESTAMP)
                                                            .add("c", SqlTypeName.BIGINT)
                                                            .build();
    final PartialDruidQuery query = PartialDruidQuery.create(builder.values(rowType).build());

    final PartialDruidQuery timeExpression = query.withSelectProject(
        (Project) builder.push(query.leafRel())
                         .project(builder.field(A), floorToMonth(builder.field(B)), builder.field(C))
                         .build()
    );
    // The native engine sorts by time first if this expression is a FLOOR of __time.
    assertInputOrder(outerQuery(groupBy(timeExpression, ImmutableBitSet.of(A, B, C))));
    // But not if it's the first or the last grouping key.
    assertInputOrder(outerQuery(groupBy(timeExpression, ImmutableBitSet.of(B, C))), asc(0), asc(1));
    assertInputOrder(outerQuery(groupBy(timeExpression, ImmutableBitSet.of(A, B))), asc(0), asc(1));

    // A subquery can also cast __time to a BIGINT.
    final PartialDruidQuery castExpression = query.withSelectProject(
        (Project) builder.push(query.leafRel())
                         .project(
                             builder.field(A),
                             floorToMonth(builder.cast(builder.field(C), SqlTypeName.TIMESTAMP)),
                             builder.field(B)
                         )
                         .build()
    );
    assertInputOrder(outerQuery(groupBy(castExpression, ImmutableBitSet.of(A, B, C))));

    // Expressions without a time don't change the order.
    final PartialDruidQuery otherExpression = query.withSelectProject(
        (Project) builder.push(query.leafRel())
                         .project(builder.field(A), plusOne(C), builder.field(B))
                         .build()
    );
    assertInputOrder(outerQuery(groupBy(otherExpression, ImmutableBitSet.of(A, B, C))), asc(A), asc(B), asc(C));
  }

  @Test
  public void test_computeInputCollation_filterOfSubquery()
  {
    final PartialDruidQuery query = outerQuery(sorted(asc(C), desc(B)));
    // In MSQ, a single worker returns the sorted rows.
    Assertions.assertEquals(RelCollations.of(asc(C), desc(B)), query.computeInputCollation(plannerContext(false)));
    // But several workers can filter them.
    assertInputOrder(outerQuery(query.withWhereFilter(filter(query))), asc(C), desc(B));
  }

  @Test
  public void test_computeInputCollation_castOfSortKey()
  {
    final PartialDruidQuery query = sorted(asc(B), desc(A));
    final PartialDruidQuery projected = query.withSortProject(
        (Project) builder.push(query.leafRel())
                         .project(builder.cast(builder.field(A), SqlTypeName.DOUBLE), builder.field(C))
                         .build()
    );
    final PartialDruidQuery outerQuery = outerQuery(projected);

    // Calcite claims that these rows are sorted by a, but b is the first sort key.
    Assertions.assertEquals(RelCollations.of(desc(0)), order(outerQuery, plannerContext(true)));
    Assertions.assertEquals(RelCollations.EMPTY, outerQuery.computeInputCollation(plannerContext(true)));
    // So a window function has to sort the rows.
    assertOrder(window(outerQuery, group(List.of())));
    assertOrder(window(outerQuery, group(List.of(), desc(0), asc(1))), desc(0), asc(1));
  }

  @Test
  public void test_withInputQuery()
  {
    final PlannerContext plannerContext = plannerContext(true);
    final PartialDruidQuery query = window(outerQuery(sorted(asc(C), desc(B))), group(List.of(C)));
    Assertions.assertEquals(RelCollations.of(asc(C), desc(B)), query.computeInputCollation(plannerContext));
    assertOrder(query, asc(C), desc(B));

    // The window function has to know the order of the rows that it reads now.
    // But the traits only claim the order that the rows have with each input that the planner can choose.
    final PartialDruidQuery otherQuery = query.withInputQuery(sorted(asc(C), asc(A)));
    Assertions.assertEquals(RelCollations.of(asc(C), asc(A)), otherQuery.computeInputCollation(plannerContext));
    assertOrder(otherQuery, asc(C));

    // These rows aren't sorted by c, so the window function sorts them.
    assertOrder(query.withInputQuery(sorted(asc(B))), asc(C));
    assertOrder(query.withInputQuery(null), asc(C));
  }

  /**
   * Checks the order of the rows in the native engine. In MSQ, they must not have any order.
   */
  private static void assertOrder(final PartialDruidQuery query, final RelFieldCollation... expected)
  {
    Assertions.assertEquals(RelCollations.of(expected), order(query, plannerContext(true)));
    Assertions.assertEquals(RelCollations.EMPTY, order(query, plannerContext(false)));
  }

  /**
   * Checks the order of the rows that the query reads in the native engine. In MSQ, they must not have any order.
   */
  private static void assertInputOrder(final PartialDruidQuery query, final RelFieldCollation... expected)
  {
    Assertions.assertEquals(RelCollations.of(expected), query.computeInputCollation(plannerContext(true)));
    Assertions.assertEquals(RelCollations.EMPTY, query.computeInputCollation(plannerContext(false)));
  }

  private static RelCollation order(final PartialDruidQuery query, final PlannerContext plannerContext)
  {
    return query.getTraitSet(Convention.NONE, plannerContext).getTrait(RelCollationTraitDef.INSTANCE);
  }

  private static PlannerContext plannerContext(final boolean isNative)
  {
    final PlannerContext plannerContext = Mockito.mock(PlannerContext.class);
    Mockito.when(plannerContext.featureAvailable(EngineFeature.GROUPBY_IMPLICITLY_SORTS)).thenReturn(isNative);
    Mockito.when(plannerContext.featureAvailable(EngineFeature.WINDOW_KEEPS_ORDER)).thenReturn(isNative);
    return plannerContext;
  }

  private static PartialDruidQuery outerQuery(final PartialDruidQuery query)
  {
    return PartialDruidQuery.createOuterQuery(query, plannerContext(true));
  }

  private static PartialDruidQuery window(final PartialDruidQuery query, final Window.Group... groups)
  {
    final RelNode scan = query.getScan();
    final RelDataTypeFactory.Builder rowType =
        DruidTypeSystem.TYPE_FACTORY.builder().addAll(scan.getRowType().getFieldList());
    for (int i = 0; i < groups.length; i++) {
      rowType.add("w" + i, BIGINT);
    }
    return query.withWindow(
        withoutCollation(
            LogicalWindow.create(scan.getTraitSet(), List.of(), scan, List.of(), rowType.build(), List.of(groups))
        )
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
    return withoutCollation((Project) builder.push(query.leafRel()).project(builder.fields(List.of(columns))).build());
  }

  private Filter filter(final PartialDruidQuery query)
  {
    return withoutCollation(
        (Filter) builder.push(query.leafRel())
                        .filter(builder.greaterThan(builder.field(A), builder.literal(1)))
                        .build()
    );
  }

  /**
   * The planner also removes the collation from the relations above a window function, see WindowCollationRemover.
   */
  @SuppressWarnings("unchecked")
  private static <T extends RelNode> T withoutCollation(final T rel)
  {
    return (T) rel.copy(rel.getTraitSet().replace(RelCollations.EMPTY), rel.getInputs());
  }

  private static PartialDruidQuery groupBy(final PartialDruidQuery query, final ImmutableBitSet... groupingSets)
  {
    return query.withAggregate(
        LogicalAggregate.create(query.leafRel(), List.of(), groupingSets[0], List.of(groupingSets), List.of())
    );
  }

  private PartialDruidQuery sorted(final RelFieldCollation... orderBy)
  {
    final PartialDruidQuery query = PartialDruidQuery.create(input);
    return query.withSort(sort(query, orderBy));
  }

  private static Sort sort(final PartialDruidQuery query, final RelFieldCollation... orderBy)
  {
    return LogicalSort.create(query.leafRel(), RelCollations.of(orderBy), null, null);
  }

  private RexNode floorToMonth(final RexNode time)
  {
    return builder.call(SqlStdOperatorTable.FLOOR, time, builder.getRexBuilder().makeFlag(TimeUnitRange.MONTH));
  }

  private RexNode plusOne(final int column)
  {
    return builder.call(SqlStdOperatorTable.PLUS, builder.field(column), builder.literal(1));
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
