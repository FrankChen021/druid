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

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Util;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.immutables.value.Value;

import java.util.ArrayList;
import java.util.List;

/**
 * Lets outer joins that use {@link JoinAlgorithm#SORT_MERGE} have conditions that don't read the left input,
 * such as {@code r.x = 1} in {@code l LEFT JOIN r ON l.id = r.id AND r.x = 1}.
 * This algorithm can only compare columns of the left input with columns of the right input.
 * <p>
 * A left join filters its right input by these conditions instead.
 * The other outer joins keep right rows that match no left row, so a filter would lose rows.
 * They compute the conditions as a column of the right input, and join it with a column of the left input that is always true.
 * <p>
 * Inner joins don't need this rule, because other rules turn these conditions into filters.
 */
@Value.Enclosing
public class SortMergeJoinConditionRule extends RelRule<SortMergeJoinConditionRule.Config>
{
  private final PlannerContext plannerContext;

  public SortMergeJoinConditionRule(final PlannerContext plannerContext)
  {
    this(
        ImmutableSortMergeJoinConditionRule.Config.builder()
            .plannerContext(plannerContext)
            .build()
    );
  }

  protected SortMergeJoinConditionRule(final Config config)
  {
    super(config);
    this.plannerContext = config.plannerContext();
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    final Join join = call.rel(0);
    // Native queries only have broadcast joins, so they ignore a hint for a sort-merge join.
    if (!join.getJoinType().isOuterJoin() || NativeSqlEngine.NAME.equals(plannerContext.getEngine().name())) {
      return false;
    }

    if (QueryUtils.getJoinAlgorithm(join, plannerContext) == JoinAlgorithm.SORT_MERGE) {
      return true;
    }

    // If the query uses sort-merge joins, a hint can still ask for a broadcast join. That's only allowed for left joins.
    // They need the filter for conditions that broadcast joins don't support either, such as r.x > 1.
    return plannerContext.getJoinAlgorithm() == JoinAlgorithm.SORT_MERGE && !isSupportedByBroadcastJoin(join);
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Join join = call.rel(0);
    final int leftFieldCount = join.getLeft().getRowType().getFieldCount();
    final ImmutableBitSet leftFields = ImmutableBitSet.range(leftFieldCount);

    final List<RexNode> joinConditions = new ArrayList<>();
    final List<RexNode> rightConditions = new ArrayList<>();
    for (final RexNode condition : RelOptUtil.conjunctions(join.getCondition())) {
      if (RelOptUtil.InputFinder.bits(condition).intersects(leftFields)) {
        joinConditions.add(condition);
      } else {
        rightConditions.add(RexUtil.shift(condition, -leftFieldCount));
      }
    }

    if (rightConditions.isEmpty()) {
      return;
    }

    final RelBuilder relBuilder = call.builder();
    if (join.getJoinType() == JoinRelType.LEFT) {
      final RelNode right = relBuilder.push(join.getRight()).filter(rightConditions).build();
      call.transformTo(copyJoin(join, relBuilder.and(joinConditions), join.getLeft(), right));
    } else {
      final RelNode left = relBuilder.push(join.getLeft()).projectPlus(relBuilder.literal(true)).build();
      final RelNode right = relBuilder.push(join.getRight()).projectPlus(relBuilder.and(rightConditions)).build();
      final int lastField = left.getRowType().getFieldCount() + right.getRowType().getFieldCount() - 1;

      // The new column of the left input moves all columns of the right input by one.
      joinConditions.replaceAll(condition -> RexUtil.shift(condition, leftFieldCount, 1));
      joinConditions.add(
          relBuilder.equals(
              new RexInputRef(leftFieldCount, Util.last(left.getRowType().getFieldList()).getType()),
              new RexInputRef(lastField, Util.last(right.getRowType().getFieldList()).getType())
          )
      );
      relBuilder.push(copyJoin(join, relBuilder.and(joinConditions), left, right));
      relBuilder.projectExcept(relBuilder.field(leftFieldCount), relBuilder.field(lastField));
      call.transformTo(relBuilder.build());
    }
  }

  private static boolean isSupportedByBroadcastJoin(final Join join)
  {
    return org.apache.druid.sql.calcite.rule.DruidJoinRule.analyzeCondition(
        join.getCondition(),
        join.getLeft().getRowType(),
        join.getCluster().getRexBuilder()
    ).getUnsupportedOnSubConditions().isEmpty();
  }

  private static Join copyJoin(final Join join, final RexNode condition, final RelNode left, final RelNode right)
  {
    return join.copy(join.getTraitSet(), condition, left, right, join.getJoinType(), join.isSemiJoinDone());
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    PlannerContext plannerContext();

    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b0 -> b0.operand(LogicalJoin.class).anyInputs();
    }

    @Override
    default SortMergeJoinConditionRule toRule()
    {
      return new SortMergeJoinConditionRule(this);
    }
  }
}
