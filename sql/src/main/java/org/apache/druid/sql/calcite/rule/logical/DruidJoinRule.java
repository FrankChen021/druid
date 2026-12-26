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

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTrait;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.convert.ConverterRule;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.rules.FilterJoinRule;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.sql.calcite.rel.logical.DruidJoin;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.apache.druid.sql.calcite.rule.DruidJoinRule.ConditionAnalysis;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DruidJoinRule extends ConverterRule
{

  public DruidJoinRule(Class<? extends RelNode> clazz, RelTrait in, RelTrait out, String descriptionPrefix)
  {
    super(Config.INSTANCE.withConversion(clazz, in, out, descriptionPrefix));
  }

  @Override
  public @Nullable RelNode convert(RelNode rel)
  {
    Join join = (Join) rel;
    RelTraitSet newTrait = join.getTraitSet().replace(DruidLogicalConvention.instance());

    ConditionAnalysis analysis = org.apache.druid.sql.calcite.rule.DruidJoinRule.analyzeCondition(
        replaceEqualitiesWithinInputs(join),
        join.getLeft().getRowType(),
        join.getCluster().getRexBuilder()
    );

    if (analysis.errorStr != null) {
      // reject the query in case the anaysis detected any issues
      throw InvalidSqlInput.exception(analysis.errorStr);
    }
    return new DruidJoin(
        join.getCluster(),
        newTrait,
        join.getHints(),
        convert(
            join.getLeft(),
            DruidLogicalConvention.instance()
        ),
        convert(
            join.getRight(),
            DruidLogicalConvention.instance()
        ),
        analysis.getConditionWithUnsupportedSubConditionsIgnored(join.getCluster().getRexBuilder()),
        join.getVariablesSet(),
        join.getJoinType()
    );
  }

  /**
   * Replaces equalities of two columns of the same input by equalities of a left and a right column, because a join can only evaluate those.
   * <p>
   * {@link FilterJoinRule} creates such conditions: it turns {@code l.a = r.c AND l.b = r.c} into {@code l.a = l.b AND l.a = r.c}.
   * In an inner join, {@code l.a = l.b} becomes a filter on the left input.
   * A left join can't do that, because it returns the left rows without a match too, and a right join has the same problem with {@code r.a = r.b}.
   * <p>
   * In all matches {@code l.a} is the same as {@code r.c}, so {@code l.a = l.b} can be replaced by {@code r.c = l.b}.
   * This is also true for {@code IS NOT DISTINCT FROM}, where both can be {@code NULL}.
   */
  private static RexNode replaceEqualitiesWithinInputs(final Join join)
  {
    final int numLeftFields = join.getLeft().getRowType().getFieldCount();
    final RexBuilder rexBuilder = join.getCluster().getRexBuilder();
    final List<RexNode> conditions = RelOptUtil.conjunctions(join.getCondition());

    // For the columns that are compared with the other input: the column that they are compared with.
    final Map<RexNode, RexNode> matchingColumns = new HashMap<>();
    for (final RexNode condition : conditions) {
      if (isColumnEquality(condition) && !isWithinInput(condition, numLeftFields)) {
        final List<RexNode> columns = ((RexCall) condition).getOperands();
        matchingColumns.put(columns.get(0), columns.get(1));
        matchingColumns.put(columns.get(1), columns.get(0));
      }
    }

    conditions.replaceAll(condition -> {
      if (isColumnEquality(condition) && isWithinInput(condition, numLeftFields)) {
        final RexCall equality = (RexCall) condition;
        final RexNode first = equality.getOperands().get(0);
        final RexNode second = equality.getOperands().get(1);
        if (matchingColumns.containsKey(first)) {
          return rexBuilder.makeCall(equality.getOperator(), matchingColumns.get(first), second);
        } else if (matchingColumns.containsKey(second)) {
          return rexBuilder.makeCall(equality.getOperator(), first, matchingColumns.get(second));
        }
      }
      return condition;
    });
    return RexUtil.composeConjunction(rexBuilder, conditions);
  }

  private static boolean isColumnEquality(final RexNode condition)
  {
    return (condition.isA(SqlKind.EQUALS) || condition.isA(SqlKind.IS_NOT_DISTINCT_FROM))
           && ((RexCall) condition).getOperands().stream().allMatch(operand -> operand instanceof RexInputRef);
  }

  private static boolean isWithinInput(final RexNode columnEquality, final int numLeftFields)
  {
    final List<RexNode> columns = ((RexCall) columnEquality).getOperands();
    return (((RexInputRef) columns.get(0)).getIndex() < numLeftFields)
           == (((RexInputRef) columns.get(1)).getIndex() < numLeftFields);
  }

  /**
   * Whether {@link FilterJoinRule} may keep a condition in the join. It moves all others above the join.
   * That is only right for inner joins: an outer join also returns rows without a match, and a filter above it would remove them.
   */
  public static boolean isSupportedPredicate(Join join, JoinRelType joinType, RexNode exp)
  {
    if (joinType.isOuterJoin()) {
      return true;
    }
    ConditionAnalysis analysis = org.apache.druid.sql.calcite.rule.DruidJoinRule.analyzeCondition(
        exp,
        join.getLeft().getRowType(),
        join.getCluster().getRexBuilder()
    );
    return analysis.errorStr == null;
  }
}
