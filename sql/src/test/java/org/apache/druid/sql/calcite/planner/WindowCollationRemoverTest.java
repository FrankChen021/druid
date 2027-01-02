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

package org.apache.druid.sql.calcite.planner;

import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class WindowCollationRemoverTest extends InitializedNullHandlingTest
{
  private RelOptCluster cluster;

  @BeforeEach
  public void setUp()
  {
    final VolcanoPlanner planner = new VolcanoPlanner();
    planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
    planner.addRelTraitDef(RelCollationTraitDef.INSTANCE);
    cluster = RelOptCluster.create(planner, new RexBuilder(DruidTypeSystem.TYPE_FACTORY));
  }

  @Test
  public void test_program()
  {
    final RelBuilder builder = pushSortedRows(createBuilder(RelFactories.LOGICAL_BUILDER));
    builder.project(builder.field("b"), builder.field("a"))
           .project(builder.field("a"), builder.field("b"), rowNumber(builder))
           .filter(builder.greaterThan(builder.field("b"), builder.literal(1)))
           .project(builder.field("b"), builder.field("a"))
           .sort(builder.field("a"));
    final RelNode rel = builder.build();

    // Calcite assumes that the window function keeps the order.
    Assertions.assertEquals(
        List.of("Sort[1]", "Project[1]", "Filter[0]", "Project[0]", "Project[1]", "Sort[0]", "Values[]"),
        collations(rel)
    );
    Assertions.assertEquals(
        List.of("Sort[1]", "Project[]", "Filter[]", "Project[]", "Project[1]", "Sort[0]", "Values[]"),
        collations(
            WindowCollationRemover.PROGRAM.run(cluster.getPlanner(), rel, rel.getTraitSet(), List.of(), List.of())
        )
    );
  }

  @Test
  public void test_relBuilderFactory()
  {
    final RelBuilder builder = pushSortedRows(createBuilder(WindowCollationRemover.REL_BUILDER_FACTORY));
    builder.project(builder.field("b"), builder.field("a"));
    Assertions.assertEquals(List.of("Project[1]", "Sort[0]", "Values[]"), collations(builder.peek()));

    final RelNode projectWithWindow = builder.project(builder.field("a"), rowNumber(builder)).build();
    Assertions.assertEquals(
        List.of("Project[]", "Project[1]", "Sort[0]", "Values[]"),
        collations(projectWithWindow)
    );

    // The planner rule that creates a window also uses the builder for projections above it.
    final RelNode input = pushSortedRows(builder).build();
    final RelTraitSet noCollation = projectWithWindow.getTraitSet();
    builder.push(LogicalWindow.create(noCollation, List.of(), input, List.of(), input.getRowType(), List.of()))
           .project(builder.field("a"))
           .project(builder.call(SqlStdOperatorTable.UNARY_MINUS, builder.field("a")), builder.field("a"));
    Assertions.assertEquals(
        List.of("Project[]", "Project[]", "Window[]", "Sort[0]", "Values[]"),
        collations(builder.build())
    );
  }

  private RelBuilder createBuilder(final RelBuilderFactory factory)
  {
    // Don't merge projections.
    return factory.create(cluster, null).transform(config -> config.withBloat(-1));
  }

  /**
   * Pushes rows with the columns a and b, sorted by a.
   */
  private static RelBuilder pushSortedRows(final RelBuilder builder)
  {
    builder.values(new String[]{"a", "b"}, 2, 1, 1, 3, 3, 2);
    return builder.sort(builder.field("a"));
  }

  private static RexNode rowNumber(final RelBuilder builder)
  {
    return builder.aggregateCall(SqlStdOperatorTable.ROW_NUMBER)
                  .over()
                  .orderBy(builder.desc(builder.field("b")))
                  .as("rn");
  }

  /**
   * Returns the type and the collation of the relations, from top to bottom.
   */
  private static List<String> collations(final RelNode rel)
  {
    final List<String> collations = new ArrayList<>();
    for (RelNode node = rel; node != null; node = node.getInputs().isEmpty() ? null : node.getInput(0)) {
      final RelCollation collation = node.getTraitSet().getTrait(RelCollationTraitDef.INSTANCE);
      collations.add(StringUtils.replace(node.getRelTypeName(), "Logical", "") + collation);
    }
    return collations;
  }
}
