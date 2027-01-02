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

//CHECKSTYLE.OFF: PackageName - Must be in Calcite

package org.apache.calcite.sql2rel;

import com.google.common.annotations.VisibleForTesting;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.Strong;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Pair;
import org.apache.druid.error.DruidException;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Turns correlated subqueries into joins like {@link RelDecorrelator}, but without losing rows with a NULL.
 *
 * The join compares the outer columns that a subquery uses with "IS NOT DISTINCT FROM",
 * or with "=" if a column can't be NULL.
 * {@link RelDecorrelator} also uses "=" for some columns that can be NULL,
 * and then the rows with a NULL don't find the result of their subquery:
 * <ul>
 * <li>Columns in the condition of a LEFT JOIN.
 * But "foo l LEFT JOIN foo r ON l.dim2 = r.dim1" also returns the rows with a NULL in "l.dim2".</li>
 * <li>Columns that aren't in all GROUPING SETS.</li>
 * </ul>
 *
 * This class is in a package of Calcite, because the class Frame is only visible there.
 */
public class DruidRelDecorrelator extends RelDecorrelator
{
  private DruidRelDecorrelator(final CorelMap corelMap, final Context context, final RelBuilder relBuilder)
  {
    super(corelMap, context, relBuilder);
  }

  /**
   * Does the same as {@link RelDecorrelator#decorrelateQuery(RelNode, RelBuilder)}, but with this class.
   */
  public static RelNode decorrelateQuery(final RelNode rootRel, final RelBuilder relBuilder)
  {
    final CorelMap corelMap = new CorelMapBuilder().build(rootRel);
    if (!corelMap.hasCorrelation()) {
      return rootRel;
    }

    final DruidRelDecorrelator decorrelator = new DruidRelDecorrelator(
        corelMap,
        rootRel.getCluster().getPlanner().getContext(),
        relBuilder
    );
    RelNode newRootRel = decorrelator.removeCorrelationViaRule(rootRel);
    if (decorrelator.cm.hasCorrelation()) {
      newRootRel = decorrelator.decorrelate(newRootRel);
    }

    DruidException.conditionalDefensive(
        rootRel.getRowType().equalsSansFieldNames(newRootRel.getRowType()),
        "Removing correlated subqueries changed the row type from [%s] to [%s]",
        rootRel.getRowType(),
        newRootRel.getRowType()
    );
    return RelOptUtil.propagateRelHints(newRootRel, true);
  }

  /**
   * Turns a correlated subquery into a join.
   * Does the same as {@link RelDecorrelator}, except that {@link #isNeverNull} decides how the join compares a column.
   * The check of {@link RelDecorrelator} is private, so this method can't call the one that it overrides.
   */
  @Nullable
  @Override
  public Frame decorrelateRel(
      final Correlate rel,
      final boolean isCorVarDefined,
      final boolean parentPropagatesNullValues
  )
  {
    final Frame leftFrame = getInvoke(rel.getLeft(), isCorVarDefined, rel, parentPropagatesNullValues);
    if (leftFrame == null) {
      return null;
    }

    frameStack.push(Pair.of(rel.getCorrelationId(), leftFrame));
    final Frame rightFrame = getInvoke(
        rel.getRight(),
        true,
        rel,
        rel.getJoinType() == JoinRelType.LEFT || parentPropagatesNullValues
    );
    frameStack.pop();
    if (rightFrame == null || rightFrame.corDefOutputs.isEmpty()) {
      return null;
    }

    final RelDataType leftType = leftFrame.r.getRowType();
    final RelDataType rightType = rightFrame.r.getRowType();
    final int leftFieldCount = leftType.getFieldCount();

    // Each condition compares an outer column on the left side with the same column on the right side,
    // which contains the result of the subquery for each value.
    // The outer columns that come from nodes above this one are compared there.
    final List<RexNode> conditions = new ArrayList<>();
    final NavigableMap<CorDef, Integer> corDefOutputs = new TreeMap<>();
    for (final Map.Entry<CorDef, Integer> entry : rightFrame.corDefOutputs.entrySet()) {
      final CorDef corDef = entry.getKey();
      final int rightColumn = entry.getValue();
      if (corDef.corr.equals(rel.getCorrelationId())) {
        final RexNode leftRef = RexInputRef.of(leftFrame.oldToNewOutputs.get(corDef.field), leftType);
        final RexNode rightRef =
            new RexInputRef(leftFieldCount + rightColumn, rightType.getFieldList().get(rightColumn).getType());
        conditions.add(
            isNeverNull(rightFrame.r, rightColumn)
            ? relBuilder.equals(leftRef, rightRef)
            : relBuilder.isNotDistinctFrom(leftRef, rightRef)
        );
      } else {
        corDefOutputs.put(corDef, leftFieldCount + rightColumn);
      }
    }
    corDefOutputs.putAll(leftFrame.corDefOutputs);

    final int oldLeftFieldCount = rel.getLeft().getRowType().getFieldCount();
    final Map<Integer, Integer> oldToNewOutputs = new HashMap<>(leftFrame.oldToNewOutputs);
    rightFrame.oldToNewOutputs.forEach(
        (oldColumn, newColumn) -> oldToNewOutputs.put(oldLeftFieldCount + oldColumn, leftFieldCount + newColumn)
    );

    final RelNode join =
        relBuilder.push(leftFrame.r).push(rightFrame.r).join(rel.getJoinType(), conditions).build();
    return register(rel, join, oldToNewOutputs, corDefOutputs);
  }

  /**
   * Returns true only if a column can't be NULL.
   * {@link RelDecorrelator} has the same check, but that one is wrong for outer joins and GROUPING SETS,
   * and fails if the column is the result of an aggregate function.
   * Here a join condition only counts if the join removes all rows without a match.
   */
  @VisibleForTesting
  static boolean isNeverNull(final RelNode rel, final int column)
  {
    if (!rel.getRowType().getFieldList().get(column).getType().isNullable()) {
      return true;
    } else if (rel instanceof Project project) {
      return project.getProjects().get(column) instanceof RexInputRef inputRef
             && isNeverNull(project.getInput(), inputRef.getIndex());
    } else if (rel instanceof Aggregate aggregate) {
      // A GROUPING SET without the column returns a NULL for it.
      return column < aggregate.getGroupCount()
             && ImmutableBitSet.allContain(aggregate.getGroupSets(), aggregate.getGroupSet().nth(column))
             && isNeverNull(aggregate.getInput(), aggregate.getGroupSet().nth(column));
    } else if (rel instanceof Filter filter) {
      return Strong.isNotTrue(filter.getCondition(), ImmutableBitSet.of(column))
             || isNeverNull(filter.getInput(), column);
    } else if (rel instanceof Join join) {
      final JoinRelType joinType = join.getJoinType();
      final int leftFieldCount = join.getLeft().getRowType().getFieldCount();
      final boolean isLeft = column < leftFieldCount;
      if (isLeft ? joinType.generatesNullsOnLeft() : joinType.generatesNullsOnRight()) {
        return false;
      }
      if ((joinType == JoinRelType.INNER || joinType == JoinRelType.SEMI)
          && Strong.isNotTrue(join.getCondition(), ImmutableBitSet.of(column))) {
        return true;
      }
      return isLeft
             ? isNeverNull(join.getLeft(), column)
             : isNeverNull(join.getRight(), column - leftFieldCount);
    } else {
      return false;
    }
  }
}
