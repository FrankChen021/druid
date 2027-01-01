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
   * Replaces equalities within one input by equalities of a left and a right value, because a join can only evaluate those.
   * <p>
   * {@link FilterJoinRule} creates such conditions: it turns {@code l.a = r.c AND l.b = r.c} into {@code l.a = l.b AND l.a = r.c}.
   * In an inner join, {@code l.a = l.b} becomes a filter on the left input.
   * A left join can't do that, because it returns the left rows without a match too, and a right join has the same problem with {@code r.a = r.b}.
   * <p>
   * In all matches {@code l.a} is the same as {@code r.c}, so {@code l.a = l.b} can be replaced by {@code r.c = l.b}.
   * This is also true for {@code IS NOT DISTINCT FROM}, where both can be {@code NULL}.
   * <p>
   * Then {@code l.b} is compared with the other input too, so {@code l.b = 'x'} can be replaced by {@code r.c = 'x'}.
   * That's why this repeats until it finds no more values that are compared with the other input.
   */
  private static RexNode replaceEqualitiesWithinInputs(final Join join)
  {
    final int numLeftFields = join.getLeft().getRowType().getFieldCount();
    final RexBuilder rexBuilder = join.getCluster().getRexBuilder();
    final List<RexNode> conditions = RelOptUtil.conjunctions(join.getCondition());

    // For the values that are compared with the other input: the value that they are compared with.
    final Map<RexNode, RexNode> matchingValues = new HashMap<>();
    int numMatchingValues;
    do {
      numMatchingValues = matchingValues.size();
      for (final RexNode condition : conditions) {
        if (isEquality(condition) && !isWithinInput(condition, numLeftFields)) {
          final List<RexNode> values = ((RexCall) condition).getOperands();
          matchingValues.put(values.get(0), values.get(1));
          matchingValues.put(values.get(1), values.get(0));
        }
      }

      conditions.replaceAll(condition -> {
        if (isEquality(condition) && isWithinInput(condition, numLeftFields)) {
          final RexCall equality = (RexCall) condition;
          final RexNode first = equality.getOperands().get(0);
          final RexNode second = equality.getOperands().get(1);
          if (matchingValues.containsKey(first)) {
            return rexBuilder.makeCall(equality.getOperator(), matchingValues.get(first), second);
          } else if (matchingValues.containsKey(second)) {
            return rexBuilder.makeCall(equality.getOperator(), first, matchingValues.get(second));
          }
        }
        return condition;
      });
    } while (matchingValues.size() > numMatchingValues);
    return RexUtil.composeConjunction(rexBuilder, conditions);
  }

  private static boolean isEquality(final RexNode condition)
  {
    return condition.isA(SqlKind.EQUALS) || condition.isA(SqlKind.IS_NOT_DISTINCT_FROM);
  }

  private static boolean isWithinInput(final RexNode equality, final int numLeftFields)
  {
    final List<RexNode> values = ((RexCall) equality).getOperands();
    return isLeftValue(values.get(0), numLeftFields) == isLeftValue(values.get(1), numLeftFields);
  }

  /**
   * Whether a value belongs to the left input. Constants do, because a join can compare them with a right column.
   */
  private static boolean isLeftValue(final RexNode value, final int numLeftFields)
  {
    return RelOptUtil.InputFinder.bits(value).length() <= numLeftFields;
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

  /**
   * Like {@link #isSupportedPredicate}, but only for conditions that the join already has.
   * <p>
   * An equality above a join doesn't have to become one of its conditions.
   * The join may not even be able to check it, and the planner doesn't always know that:
   * joins can't compare a column that has several values in a row, and broadcast joins find the rows of a lookup only by their key.
   */
  public static boolean isSupportedJoinCondition(final Join join, final JoinRelType joinType, final RexNode exp)
  {
    return RelOptUtil.conjunctions(join.getCondition()).contains(exp) && isSupportedPredicate(join, joinType, exp);
  }
}
