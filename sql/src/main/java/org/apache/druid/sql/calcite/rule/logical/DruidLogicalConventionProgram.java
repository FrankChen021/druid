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
import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.Programs;
import org.apache.calcite.util.Util;
import org.apache.druid.sql.calcite.rel.Windowing;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;

import java.util.ArrayList;
import java.util.List;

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

  public DruidLogicalConventionProgram(final List<RelOptRule> rules)
  {
    this.conversion = Programs.ofRules(rules);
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
    final RelNode root = rel.accept(new ClaimedOrderShuttle());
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
    final List<RelFieldCollation> neededKeys = removeConstantKeys(rel, keys);
    if (neededKeys.isEmpty()) {
      return true;
    }
    return switch (rel) {
      case Project project -> {
        final List<RelFieldCollation> inputKeys = DruidSortProjectTransposeRule.toInputKeys(project, neededKeys);
        yield inputKeys != null && isSorted(project.getInput(), inputKeys);
      }
      case Sort sort -> Util.startsWith(removeConstantKeys(sort, sort.getCollation().getFieldCollations()), neededKeys);
      // An empty result is in every order.
      case Values values -> values.getTuples().isEmpty();
      default -> false;
    };
  }

  private static List<RelFieldCollation> removeConstantKeys(final RelNode rel, final List<RelFieldCollation> keys)
  {
    final RelOptPredicateList predicates = rel.getCluster().getMetadataQuery().getPulledUpPredicates(rel);
    return keys.stream()
               .filter(key -> !predicates.constantMap.containsKey(RexInputRef.of(key.getFieldIndex(), rel.getRowType())))
               .toList();
  }

  /**
   * Corrects the order that projections claim to have, and filters that took it over from them.
   * Calcite takes the result of a monotonic function for sorted if its input is any of the sort keys.
   * So it claims that {@code SELECT x, FLOOR(y) FROM (SELECT x, y FROM t ORDER BY x, y LIMIT 10)} is sorted by {@code FLOOR(y)},
   * and {@link CoreRules#SORT_REMOVE} and {@link Windowing} would leave out a sort by this column.
   */
  private static class ClaimedOrderShuttle extends RelHomogeneousShuttle
  {
    @Override
    public RelNode visit(final RelNode other)
    {
      final RelNode rel = super.visit(other);
      final List<RelCollation> collations;
      if (rel instanceof Project project) {
        collations = project.getInput()
                            .getTraitSet()
                            .getCollations()
                            .stream()
                            .map(collation -> project(collation, project.getProjects()))
                            .filter(collation -> !collation.getFieldCollations().isEmpty())
                            .distinct()
                            .sorted()
                            .toList();
      } else if (rel instanceof Filter filter && filter.getInput() instanceof Project project) {
        collations = project.getTraitSet().getCollations();
      } else {
        return rel;
      }
      return rel.copy(rel.getTraitSet().replace(RelCollationTraitDef.INSTANCE, collations), rel.getInputs());
    }

    /**
     * Rows stay sorted by the first keys, up to one that isn't returned as it is.
     */
    private static RelCollation project(final RelCollation inputCollation, final List<RexNode> projects)
    {
      final List<RelFieldCollation> keys = new ArrayList<>();
      for (final RelFieldCollation inputKey : inputCollation.getFieldCollations()) {
        final int field =
            Iterables.indexOf(projects, e -> e instanceof RexInputRef ref && ref.getIndex() == inputKey.getFieldIndex());
        if (field < 0) {
          break;
        }
        keys.add(inputKey.withFieldIndex(field));
      }
      return RelCollations.of(keys);
    }
  }
}
