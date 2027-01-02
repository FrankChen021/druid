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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import org.apache.calcite.plan.RelOptLattice;
import org.apache.calcite.plan.RelOptMaterialization;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.Programs;
import org.apache.calcite.util.Util;
import org.apache.druid.sql.calcite.rel.Windowing;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.apache.druid.sql.calcite.run.EngineFeature;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * Converts an optimized logical plan to {@link DruidLogicalConvention}.
 * <p>
 * The {@link VolcanoPlanner} is asked for rows in the order of the original query.
 * But the optimizations may have expressed this order in another way: if {@code c} is constant, {@code ORDER BY c, x} is now a sort by {@code x},
 * and {@code ORDER BY CAST(t AS DATE)} may be a sort by {@code t} below the cast.
 * The planner only compares the sort keys, so it finds no plan with the original ones.
 * That's why this program checks on its own whether the rows are in the original order, and if so, asks only for the order that the plan has now.
 * If a sort got lost, the original order stays required, so that planning fails and the query never returns rows in the wrong order.
 */
public class DruidLogicalConventionProgram implements Program
{
  private final Program conversion;
  private final boolean windowKeepsOrder;

  /**
   * @param windowKeepsOrder whether the engine has {@link EngineFeature#WINDOW_KEEPS_ORDER}
   */
  public DruidLogicalConventionProgram(final List<RelOptRule> rules, final boolean windowKeepsOrder)
  {
    this.conversion = Programs.ofRules(rules);
    this.windowKeepsOrder = windowKeepsOrder;
  }

  @Override
  public RelNode run(
      final RelOptPlanner planner,
      final RelNode rel,
      final RelTraitSet requiredOutputTraits,
      final List<RelOptMaterialization> materializations,
      final List<RelOptLattice> lattices
  )
  {
    final RelNode root = rel.accept(new ClaimedOrderShuttle(windowKeepsOrder));
    RelTraitSet requiredTraits = requiredOutputTraits;
    if (isSorted(root, requiredOutputTraits.getCollation().getFieldCollations())) {
      // For SORT_REMOVE, a sort is the same as its input in the right order.
      // So a sort at the root must be asked for, otherwise the planner leaves it out.
      requiredTraits = requiredTraits.replace(root instanceof Sort sort ? sort.getCollation() : RelCollations.EMPTY);
    }
    return conversion.run(planner, root, requiredTraits, materializations, lattices);
  }

  /**
   * Whether the sorts of a plan bring its rows into the given order.
   * It only knows the plans that the optimizations of a sorted query lead to, so it may say no although the rows are sorted.
   */
  @VisibleForTesting
  static boolean isSorted(final RelNode rel, final List<RelFieldCollation> keys)
  {
    final List<RelFieldCollation> neededKeys = DruidSortRemoveConstantKeysRule.removeConstantKeys(rel, keys);
    if (neededKeys.isEmpty()) {
      return true;
    }
    return switch (rel) {
      case Project project -> {
        final List<RelFieldCollation> inputKeys = DruidSortProjectTransposeRule.toInputKeys(project, neededKeys);
        yield inputKeys != null && isSorted(project.getInput(), inputKeys);
      }
      case Sort sort -> Util.startsWith(
          DruidSortRemoveConstantKeysRule.removeConstantKeys(sort, sort.getCollation().getFieldCollations()),
          neededKeys
      );
      // An empty result is in every order.
      case Values values -> values.getTuples().isEmpty();
      default -> false;
    };
  }

  /**
   * Corrects the order that projections, filters and window functions claim to have.
   * {@link CoreRules#SORT_REMOVE} leaves out a sort of rows that claim to be in its order already, but Calcite claims too much:
   * <ul>
   * <li>It takes the result of a monotonic function for sorted if its input is any of the sort keys,
   * for example {@code FLOOR(y)} in {@code SELECT x, FLOOR(y) FROM (SELECT x, y FROM t ORDER BY x, y LIMIT 10)}.</li>
   * <li>It takes for granted that window functions keep the order of their input, but Druid sorts or shuffles the rows for them.</li>
   * </ul>
   */
  private static class ClaimedOrderShuttle extends RelHomogeneousShuttle
  {
    private final boolean windowKeepsOrder;

    private ClaimedOrderShuttle(final boolean windowKeepsOrder)
    {
      this.windowKeepsOrder = windowKeepsOrder;
    }

    @Override
    public RelNode visit(final RelNode other)
    {
      final RelNode rel = super.visit(other);
      return switch (rel) {
        case Project project -> withInputOrder(project, order -> project(order, project.getProjects()));
        case Filter filter -> withInputOrder(filter, order -> order);
        case Window window -> withInputOrder(
            window,
            order -> windowKeepsOrder ? window(order, window) : RelCollations.EMPTY
        );
        default -> rel;
      };
    }

    /**
     * Claims the order of the input, or what is left of it.
     */
    private static RelNode withInputOrder(final SingleRel rel, final UnaryOperator<RelCollation> toOutputOrder)
    {
      final RelTraitSet inputTraits = rel.getInput().getTraitSet();
      // A VALUES list can be in several orders at the same time. Then simplify() returns none of them, so the sorts above its projections stay.
      final List<RelCollation> collations = (rel instanceof Project ? inputTraits.simplify() : inputTraits)
          .getCollations()
          .stream()
          .map(toOutputOrder)
          .filter(collation -> !collation.getFieldCollations().isEmpty())
          .distinct()
          .sorted()
          .toList();
      return rel.copy(rel.getTraitSet().replace(RelCollationTraitDef.INSTANCE, collations), rel.getInputs());
    }

    /**
     * Rows stay sorted by the first keys, up to one that isn't returned as it is.
     * They are also sorted by increasing functions of that one, but not by the keys after it.
     */
    private static RelCollation project(final RelCollation inputCollation, final List<RexNode> projects)
    {
      final List<RelFieldCollation> keys = new ArrayList<>();
      for (final RelFieldCollation inputKey : inputCollation.getFieldCollations()) {
        final int field =
            Iterables.indexOf(projects, e -> e instanceof RexInputRef ref && ref.getIndex() == inputKey.getFieldIndex());
        if (field < 0) {
          for (int i = 0; i < projects.size(); i++) {
            if (DruidSortProjectTransposeRule.isIncreasing(projects.get(i), inputKey.getFieldIndex())) {
              keys.add(inputKey.withFieldIndex(i));
            }
          }
          break;
        }
        keys.add(inputKey.withFieldIndex(field));
      }
      return RelCollations.of(keys);
    }

    /**
     * Rows stay sorted by the first keys, as far as the window functions sort them by the same ones.
     * Their own order isn't claimed beyond that, so a sort above them can stay although they return the rows in its order already.
     */
    private static RelCollation window(final RelCollation inputCollation, final Window window)
    {
      final List<RelFieldCollation> outputKeys =
          Windowing.computeOutputCollation(window, inputCollation).getFieldCollations();
      final List<RelFieldCollation> keys = new ArrayList<>();
      for (final RelFieldCollation inputKey : inputCollation.getFieldCollations()) {
        if (keys.size() == outputKeys.size() || !inputKey.equals(outputKeys.get(keys.size()))) {
          break;
        }
        keys.add(inputKey);
      }
      return RelCollations.of(keys);
    }
  }
}
