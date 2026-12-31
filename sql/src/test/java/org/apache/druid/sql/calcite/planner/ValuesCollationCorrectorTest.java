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
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.RelBuilder;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class ValuesCollationCorrectorTest extends InitializedNullHandlingTest
{
  private RelBuilder builder;

  @BeforeEach
  public void setUp()
  {
    final VolcanoPlanner planner = new VolcanoPlanner();
    planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
    planner.addRelTraitDef(RelCollationTraitDef.INSTANCE);
    final RelOptCluster cluster = RelOptCluster.create(planner, new RexBuilder(DruidTypeSystem.TYPE_FACTORY));
    // Don't merge projections.
    builder = RelFactories.LOGICAL_BUILDER.create(cluster, null).transform(config -> config.withBloat(-1));
  }

  @Test
  public void test_values_inDruidOrder()
  {
    final RelNode values = builder.values(new String[]{"a", "b"}, 1, null, 2, "x", 2, "y").build();
    Assertions.assertEquals(List.of("Values[0, 1]"), collations(values));
    Assertions.assertSame(values, correct(values));
  }

  @Test
  public void test_values_nullAtEnd()
  {
    for (final Object[] values : List.of(
        new Object[]{"x", "y", null},
        new Object[]{1, 2, null},
        new Object[]{1.5, 2.5, null},
        new Object[]{false, true, null}
    )) {
      final RelNode rel = builder.values(new String[]{"a"}, values).build();
      Assertions.assertEquals(List.of("Values[0]"), collations(rel));
      Assertions.assertEquals(List.of("Values[]"), collations(correct(rel)));
    }
  }

  @Test
  public void test_values_severalColumns()
  {
    // The rows are still sorted by the first column.
    final RelNode sameFirstValue = builder.values(new String[]{"a", "b"}, 1, 1, 2, 2, 2, null).build();
    Assertions.assertEquals(List.of("Values[0, 1][1]"), collations(sameFirstValue));
    Assertions.assertEquals(List.of("Values[0]"), collations(correct(sameFirstValue)));

    // No other row has the same first value as the row with NULL, so the rows are sorted by both columns.
    final RelNode otherFirstValue = builder.values(new String[]{"a", "b"}, 1, 1, 2, 2, 3, null).build();
    Assertions.assertEquals(List.of("Values[0, 1][1]"), collations(otherFirstValue));
    Assertions.assertEquals(List.of("Values[0, 1]"), collations(correct(otherFirstValue)));
  }

  @Test
  public void test_values_codePoints()
  {
    // In UTF-16, the first character starts with the code unit D83D.
    final RelNode values = builder.values(new String[]{"a"}, "\uD83D\uDE00", "\uFFFD").build();
    Assertions.assertEquals(List.of("Values[0]"), collations(values));
    Assertions.assertEquals(List.of("Values[]"), collations(correct(values)));
  }

  @Test
  public void test_relationsAboveValues()
  {
    builder.values(new String[]{"a", "b"}, 1, 1, 2, 2, 2, null)
           .filter(builder.greaterThan(builder.field("a"), builder.literal(0)));
    final RelNode filter = builder.build();
    final RelNode window =
        LogicalWindow.create(filter.getTraitSet(), List.of(), filter, List.of(), filter.getRowType(), List.of());
    builder.push(window)
           .project(builder.field("b"), builder.field("a"))
           .sort(builder.field("b"))
           .project(builder.field("a"), builder.field("b"));
    final RelNode rel = builder.build();

    Assertions.assertEquals(
        List.of("Project[1]", "Sort[0]", "Project[0][1, 0]", "Window[0, 1][1]", "Filter[0, 1][1]", "Values[0, 1][1]"),
        collations(rel)
    );
    Assertions.assertEquals(
        List.of("Project[1]", "Sort[0]", "Project[1]", "Window[0]", "Filter[0]", "Values[0]"),
        collations(correct(rel))
    );
  }

  @Test
  public void test_projectWithMonotonicFunctions()
  {
    final RelNode rel = builder.values(new String[]{"a", "b"}, 1.5, 1.5, 2.5, 2.5, 2.5, null)
                               .project(
                                   builder.call(SqlStdOperatorTable.FLOOR, builder.field("a")),
                                   builder.call(SqlStdOperatorTable.FLOOR, builder.field("b"))
                               )
                               .build();
    Assertions.assertEquals(List.of("Project[0, 1]", "Values[0, 1][1]"), collations(rel));
    Assertions.assertEquals(List.of("Project[0]", "Values[0]"), collations(correct(rel)));
  }

  /**
   * Another collation could change the plan of a query that returns the right rows.
   */
  @Test
  public void test_noNewCollations()
  {
    final RelNode rel = builder.values(new String[]{"a", "b"}, 1, 1, 2, 2, 2, null)
                               .project(builder.field("a"))
                               .build();
    Assertions.assertEquals(List.of("Project[]", "Values[0, 1][1]"), collations(rel));
    Assertions.assertEquals(List.of("Project[]", "Values[0]"), collations(correct(rel)));
  }

  private static RelNode correct(final RelNode rel)
  {
    return ValuesCollationCorrector.PROGRAM.run(
        rel.getCluster().getPlanner(),
        rel,
        rel.getTraitSet(),
        List.of(),
        List.of()
    );
  }

  /**
   * Returns the type and the collations of the relations, from top to bottom.
   */
  private static List<String> collations(final RelNode rel)
  {
    final List<String> retVal = new ArrayList<>();
    for (RelNode node = rel; node != null; node = node.getInputs().isEmpty() ? null : node.getInput(0)) {
      final String collations =
          node.getTraitSet().getCollations().stream().map(Object::toString).collect(Collectors.joining());
      retVal.add(StringUtils.replace(node.getRelTypeName(), "Logical", "") + collations);
    }
    return retVal;
  }
}
