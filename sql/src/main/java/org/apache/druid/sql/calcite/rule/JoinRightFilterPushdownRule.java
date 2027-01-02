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

package org.apache.druid.sql.calcite.rule;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.sql.calcite.rel.DruidJoinQueryRel;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.immutables.value.Value;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

/**
 * Pushes filters above a join, and conditions of the join itself, into the right input of the join.
 *
 * <p>A broadcast join collects its right input before it runs, unless that input is directly joinable, such as a
 * lookup. Filtering an input that is collected anyway can only shrink it.
 * A filter on a directly joinable input would turn it into a subquery, so such inputs are left alone.</p>
 *
 * <p>Filters on the left input also stay above the join. The join applies them while it reads that input, and pushing
 * them could turn a direct read into a subquery.</p>
 */
@Value.Enclosing
public class JoinRightFilterPushdownRule extends RelRule<JoinRightFilterPushdownRule.Config>
{
  /**
   * One rule for filters above a join, and one for conditions of a join.
   */
  public static final List<RelOptRule> RULES = List.of(
      Config.of(Filter.class, "JoinRightFilterPushdownRule:filter").toRule(),
      Config.of(Join.class, "JoinRightFilterPushdownRule:condition").toRule()
  );

  private JoinRightFilterPushdownRule(final Config config)
  {
    super(config);
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    if (call.rel(0) instanceof Join join) {
      final RelNode pushed = pushCondition(join, call.builder());
      if (pushed != null) {
        call.transformTo(pushed);
      }
      return;
    }

    final Filter filter = call.rel(0);
    final List<RexNode> conjuncts = RelOptUtil.conjunctions(filter.getCondition());
    final boolean[] pushed = new boolean[conjuncts.size()];
    final RelNode input = push(filter.getInput(), conjuncts, pushed, call.builder());
    if (input == null) {
      return;
    }
    final List<RexNode> remaining = new ArrayList<>();
    for (int i = 0; i < pushed.length; i++) {
      if (!pushed[i]) {
        remaining.add(conjuncts.get(i));
      }
    }
    call.transformTo(call.builder().push(input).filter(remaining).build());
  }

  /**
   * Pushes what it can of {@code conjuncts}, which apply to the rows of {@code node}, and marks those in {@code pushed}.
   * Returns null if it pushes nothing.
   */
  @Nullable
  private RelNode push(
      final RelNode node,
      final List<RexNode> conjuncts,
      final boolean[] pushed,
      final RelBuilder relBuilder
  )
  {
    final RelNode rel = strip(node);
    if (rel instanceof Project project && !project.containsOver()) {
      if (!project.getProjects().stream().allMatch(RexUtil::isDeterministic)) {
        return null;
      }
      final List<RexNode> inputConjuncts =
          conjuncts.stream().map(conjunct -> RelOptUtil.pushPastProject(conjunct, project)).toList();
      final RelNode input = push(project.getInput(), inputConjuncts, pushed, relBuilder);
      return input == null ? null : project.copy(project.getTraitSet(), ImmutableList.of(input));
    }
    if (!(rel instanceof Join join) || !join.getJoinType().projectsRight()) {
      return null;
    }

    final int numLeft = join.getLeft().getRowType().getFieldCount();
    final ImmutableBitSet leftFields = ImmutableBitSet.range(numLeft);
    final JoinRelType joinType =
        RelOptUtil.simplifyJoin(join, ImmutableList.copyOf(conjuncts), join.getJoinType());
    final boolean filterRight = joinType.canPushRightFromAbove() && !isDirectlyJoinable(join.getRight());
    final List<RexNode> rightFilters = new ArrayList<>();
    final List<Integer> nestedIndexes = new ArrayList<>();
    for (int i = 0; i < conjuncts.size(); i++) {
      final RexNode conjunct = conjuncts.get(i);
      final ImmutableBitSet fields = RelOptUtil.InputFinder.bits(conjunct);
      if (pushed[i] || fields.isEmpty() || !RexUtil.isDeterministic(conjunct)) {
        continue;
      }
      if (leftFields.contains(fields)) {
        if (joinType.canPushLeftFromAbove()) {
          nestedIndexes.add(i);
        }
      } else if (filterRight && !fields.intersects(leftFields)) {
        rightFilters.add(RexUtil.shift(conjunct, -numLeft));
        pushed[i] = true;
      }
    }

    // The left input may itself be a join, whose own right inputs can be filtered.
    RelNode left = join.getLeft();
    boolean changed = !rightFilters.isEmpty();
    if (!nestedIndexes.isEmpty()) {
      final boolean[] nestedPushed = new boolean[nestedIndexes.size()];
      final RelNode nested =
          push(left, nestedIndexes.stream().map(conjuncts::get).toList(), nestedPushed, relBuilder);
      if (nested != null) {
        left = nested;
        changed = true;
        for (int i = 0; i < nestedPushed.length; i++) {
          pushed[nestedIndexes.get(i)] |= nestedPushed[i];
        }
      }
    }
    if (!changed) {
      return null;
    }
    final RelNode newJoin = join.copy(
        join.getTraitSet(),
        join.getCondition(),
        left,
        filter(join.getRight(), rightFilters, relBuilder),
        joinType,
        join.isSemiJoinDone()
    );
    return relBuilder.push(newJoin).convert(join.getRowType(), false).build();
  }

  /**
   * Moves the parts of an ON clause that read only the right input into that input.
   */
  @Nullable
  private RelNode pushCondition(final Join join, final RelBuilder relBuilder)
  {
    final JoinRelType joinType = join.getJoinType();
    if (!joinType.projectsRight() || !joinType.canPushRightFromWithin() || isDirectlyJoinable(join.getRight())) {
      return null;
    }
    final int numLeft = join.getLeft().getRowType().getFieldCount();
    final ImmutableBitSet leftFields = ImmutableBitSet.range(numLeft);
    final List<RexNode> rightFilters = new ArrayList<>();
    final List<RexNode> remaining = new ArrayList<>();
    for (final RexNode conjunct : RelOptUtil.conjunctions(join.getCondition())) {
      final ImmutableBitSet fields = RelOptUtil.InputFinder.bits(conjunct);
      if (fields.isEmpty() || !RexUtil.isDeterministic(conjunct)) {
        remaining.add(conjunct);
      } else if (!fields.intersects(leftFields)) {
        rightFilters.add(RexUtil.shift(conjunct, -numLeft));
      } else {
        remaining.add(conjunct);
      }
    }
    if (rightFilters.isEmpty()) {
      return null;
    }
    return join.copy(
        join.getTraitSet(),
        RexUtil.composeConjunction(join.getCluster().getRexBuilder(), remaining),
        join.getLeft(),
        filter(join.getRight(), rightFilters, relBuilder),
        joinType,
        join.isSemiJoinDone()
    );
  }

  private static RelNode filter(final RelNode input, final List<RexNode> filters, final RelBuilder relBuilder)
  {
    if (filters.isEmpty()) {
      return input;
    }
    return relBuilder.push(input)
                     .filter(
                         RexUtil.fixUp(
                             input.getCluster().getRexBuilder(),
                             filters,
                             RelOptUtil.getFieldTypeList(input.getRowType())
                         )
                     )
                     .build();
  }

  /**
   * Returns whether a join may read this right input without running it as a subquery.
   * This covers more than {@link DruidJoinQueryRel#computeRightRequiresSubquery}, since {@link DruidJoinRule} may still
   * move a projection above the join.
   */
  private static boolean isDirectlyJoinable(final RelNode right)
  {
    RelNode rel = strip(right);
    while (rel instanceof Project project) {
      rel = strip(project.getInput());
    }
    if (rel instanceof Values) {
      return true;
    }
    if (!(rel instanceof TableScan)) {
      return false;
    }
    final DruidTable druidTable = rel.getTable().unwrap(DruidTable.class);
    return druidTable != null && druidTable.getDataSource().isGlobal();
  }

  private static RelNode strip(final RelNode node)
  {
    return node instanceof HepRelVertex vertex ? vertex.getCurrentRel() : node;
  }

  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    static Config of(final Class<? extends RelNode> relClass, final String description)
    {
      return ImmutableJoinRightFilterPushdownRule.Config.builder()
                                                        .operandSupplier(b -> b.operand(relClass).anyInputs())
                                                        .description(description)
                                                        .build();
    }

    @Override
    default JoinRightFilterPushdownRule toRule()
    {
      return new JoinRightFilterPushdownRule(this);
    }
  }
}
