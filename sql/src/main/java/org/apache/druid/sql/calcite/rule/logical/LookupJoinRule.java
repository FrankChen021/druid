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
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.RelBuilder;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.segment.join.lookup.LookupColumnSelectorFactory;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.QueryMaker;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.immutables.value.Value;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Turns conditions of an inner join on the value column of a lookup into a filter above the join,
 * such as {@code l.v = t.y} in {@code t JOIN lookup.l ON l.k = t.x AND l.v = t.y}.
 * Broadcast joins can only find the rows of a lookup by its key.
 * Often, such a condition comes from the WHERE clause, because other rules move filters into the join.
 * <p>
 * Without a condition on the key, nothing changes.
 * The join would combine each row with all entries of the lookup, and that's too slow for a large lookup.
 * <p>
 * Joins that don't read the lookup directly don't change either.
 * They get its rows from a subquery or from another stage, and can use both columns.
 */
@Value.Enclosing
public class LookupJoinRule extends RelRule<LookupJoinRule.Config>
{
  private final PlannerContext plannerContext;

  public LookupJoinRule(final PlannerContext plannerContext)
  {
    this(ImmutableLookupJoinRule.Config.builder().plannerContext(plannerContext).build());
  }

  protected LookupJoinRule(final Config config)
  {
    super(config);
    this.plannerContext = config.plannerContext();
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    if (plannerContext.getQueryMaker() instanceof QueryMaker.FromDruidLogical) {
      // Dart runs the logical plan itself, with a stage that reads the lookup.
      return false;
    }
    // Sort-merge joins read the lookup in a subquery. Native queries don't have them, and ignore a hint that asks for one.
    final Join join = call.rel(0);
    return join.getJoinType() == JoinRelType.INNER
           && (NativeSqlEngine.NAME.equals(plannerContext.getEngine().name())
               || !QueryUtils.getJoinAlgorithm(join, plannerContext).requiresSubquery());
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Join join = call.rel(0);
    final int leftFieldCount = join.getLeft().getRowType().getFieldCount();
    final List<RexNode> joinConditions = new ArrayList<>();
    final List<RexNode> valueConditions = new ArrayList<>();
    boolean hasKeyCondition = false;
    for (final RexNode condition : RelOptUtil.conjunctions(join.getCondition())) {
      final Set<String> lookupColumns = new HashSet<>();
      for (final int field : RelOptUtil.InputFinder.bits(condition)) {
        if (field >= leftFieldCount) {
          lookupColumns.add(getLookupColumn(join.getRight(), field - leftFieldCount));
        }
      }

      if (lookupColumns.contains(LookupColumnSelectorFactory.VALUE_COLUMN)) {
        valueConditions.add(condition);
      } else {
        joinConditions.add(condition);
        hasKeyCondition |= lookupColumns.contains(LookupColumnSelectorFactory.KEY_COLUMN);
      }
    }

    if (hasKeyCondition && !valueConditions.isEmpty()) {
      final RelBuilder relBuilder = call.builder();
      final RelNode newJoin = join.copy(
          join.getTraitSet(),
          relBuilder.and(joinConditions),
          join.getLeft(),
          join.getRight(),
          join.getJoinType(),
          join.isSemiJoinDone()
      );
      call.transformTo(relBuilder.push(newJoin).filter(valueConditions).build());
    }
  }

  /**
   * Returns the name of the column of the lookup that a column of the input comes from,
   * or null if the join doesn't read a lookup directly.
   */
  @Nullable
  private static String getLookupColumn(final RelNode input, final int column)
  {
    final RelNode rel = input.stripped();
    if (rel instanceof Project project) {
      // A subquery reads the lookup if one of the columns is computed.
      return project.isMapping()
             ? getLookupColumn(project.getInput(), ((RexInputRef) project.getProjects().get(column)).getIndex())
             : null;
    } else if (rel instanceof TableScan scan) {
      final DruidTable table = scan.getTable().unwrap(DruidTable.class);
      return table != null && table.getDataSource() instanceof LookupDataSource
             ? scan.getRowType().getFieldNames().get(column)
             : null;
    } else {
      return null;
    }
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
    default LookupJoinRule toRule()
    {
      return new LookupJoinRule(this);
    }
  }
}
