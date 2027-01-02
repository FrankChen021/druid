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
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.Strong;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.logical.LogicalCorrelate;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.sql.calcite.expression.builtin.LeftJoinArrayOperatorConversion;
import org.apache.druid.sql.calcite.rel.DruidCorrelateUnnestRel;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Rewrites {@code LEFT JOIN UNNEST(array) ON condition} to an inner join that returns the same rows,
 * because an unnest in a native query drops the rows whose array is empty or NULL.
 * The inner join unnests a new array, see {@link LeftJoinArrayOperatorConversion}.
 * If the condition is never true, there is nothing to unnest, so a projection that adds NULL replaces the join.
 * <p>
 * Runs after the decorrelation, which would move the new array to the left side,
 * and before unused fields are trimmed, which fails for conditions on columns of the left side.
 */
public class LeftJoinUnnestShuttle extends RelHomogeneousShuttle
{
  private final RelBuilder relBuilder;

  /**
   * The next join to visit, if the filter above it drops all rows without a match.
   * Such a left join returns the same rows as an inner join.
   */
  @Nullable
  private RelNode innerJoin;

  public LeftJoinUnnestShuttle(final RelBuilder relBuilder)
  {
    this.relBuilder = relBuilder;
  }

  @Override
  public RelNode visit(final RelNode other)
  {
    if (other instanceof Filter filter) {
      innerJoin = findInnerJoin(filter);
    }
    final boolean isInnerJoin = other == innerJoin;
    if (isInnerJoin) {
      // Another part of the query can use the same join without the filter.
      innerJoin = null;
    }
    final RelNode visited = super.visit(other);
    if (visited instanceof LogicalCorrelate correlate && correlate.getJoinType() == JoinRelType.LEFT) {
      return rewriteLeftJoin(correlate, isInnerJoin);
    }
    return visited;
  }

  @Nullable
  private static RelNode findInnerJoin(final Filter filter)
  {
    RexNode condition = filter.getCondition();
    RelNode input = filter.getInput();
    // Window functions also read the rows that the filter drops.
    while (input instanceof Project project && !project.containsOver()) {
      condition = RelOptUtil.pushPastProject(condition, project);
      input = project.getInput();
    }
    if (!(input instanceof LogicalCorrelate correlate)) {
      return null;
    }
    final ImmutableBitSet rightFields = ImmutableBitSet.range(
        correlate.getLeft().getRowType().getFieldCount(),
        correlate.getRowType().getFieldCount()
    );
    return Strong.isNotTrue(condition, rightFields) ? correlate : null;
  }

  private RelNode rewriteLeftJoin(final LogicalCorrelate correlate, final boolean isInnerJoin)
  {
    final List<RexNode> conditions = new ArrayList<>();
    boolean computesColumns = false;
    RelNode right = correlate.getRight();
    while (right instanceof Filter || right instanceof Project) {
      if (right instanceof Filter filter) {
        conditions.add(filter.getCondition());
      } else {
        final Project project = (Project) right;
        conditions.replaceAll(condition -> RelOptUtil.pushPastProject(condition, project));
        computesColumns |= !project.isMapping();
      }
      right = right.getInput(0);
    }
    // The builder returns an empty input if the conditions are never true.
    // Later rules can't find that out, because they don't simplify the condition in the new array.
    if (!computesColumns
        && relBuilder.push(right).filter(conditions).build() instanceof Values values
        && Values.isEmpty(values)) {
      return addNullColumns(correlate);
    }
    if (!(right instanceof Uncollect uncollect)
        || !(uncollect.getInput() instanceof Project arrays)
        || !(arrays.getInput() instanceof Values)) {
      return correlate;
    }

    final List<String> rightNames = correlate.getRight().getRowType().getFieldNames();
    if (conditions.stream().anyMatch(RexUtil::containsCorrelation)) {
      throw InvalidSqlInput.exception(
          "LEFT JOIN UNNEST only supports conditions on the unnested column %s, not on columns of the left side",
          rightNames
      );
    }

    // The new array reads the columns below a projection of the left side, so the projection moves above the join.
    // If the new array read the result of the projection, the projection would become a subquery.
    final RexNode leftArray = new DruidCorrelateUnnestRel.CorrelatedFieldAccessToInputRef(correlate.getCorrelationId())
        .apply(arrays.getProjects().get(0));
    final RexBuilder rexBuilder = relBuilder.getRexBuilder();
    final RelNode left;
    final List<RexNode> fields = new ArrayList<>();
    final RexNode array;
    if (correlate.getLeft() instanceof Project project && canMoveAboveJoin(project)) {
      left = project.getInput();
      fields.addAll(project.getProjects());
      array = RelOptUtil.pushPastProject(leftArray, project);
    } else {
      left = correlate.getLeft();
      fields.addAll(rexBuilder.identityProjects(left.getRowType()));
      array = leftArray;
    }

    if (isInnerJoin || (conditions.isEmpty() && isNeverEmpty(array))) {
      return correlate;
    }
    if (computesColumns || uncollect.getRowType().getFieldCount() != 1) {
      throw InvalidSqlInput.exception(
          "LEFT JOIN UNNEST can only return the unnested column, but the right side returns columns %s",
          rightNames
      );
    }

    final RexLambdaRef element = new RexLambdaRef(0, "element", array.getType().getComponentType());
    final RexNode condition = RexUtil.composeConjunction(rexBuilder, conditions).accept(
        new RexShuttle()
        {
          @Override
          public RexNode visitInputRef(final RexInputRef inputRef)
          {
            return element;
          }
        }
    );
    final RexNode leftRow = rexBuilder.makeCorrel(left.getRowType(), correlate.getCorrelationId());
    final RexNode newArray = rexBuilder
        .makeCall(
            LeftJoinArrayOperatorConversion.SQL_OPERATOR,
            array,
            rexBuilder.makeLambdaCall(condition, ImmutableList.of(element))
        )
        .accept(
            new RexShuttle()
            {
              @Override
              public RexNode visitInputRef(final RexInputRef inputRef)
              {
                return rexBuilder.makeFieldAccess(leftRow, inputRef.getIndex());
              }
            }
        );
    final RelNode newRight = relBuilder
        .push(arrays.getInput())
        .project(newArray)
        .uncollect(ImmutableList.of(), false)
        .build();
    relBuilder.push(
        correlate.copy(
            correlate.getTraitSet(),
            left,
            newRight,
            correlate.getCorrelationId(),
            RelOptUtil.InputFinder.bits(array),
            JoinRelType.INNER
        )
    );
    fields.addAll(Collections.nCopies(rightNames.size(), relBuilder.field(left.getRowType().getFieldCount())));
    return relBuilder.project(fields, correlate.getRowType().getFieldNames()).build();
  }

  /**
   * Returns the rows of a left join without any match.
   */
  private RelNode addNullColumns(final LogicalCorrelate correlate)
  {
    relBuilder.push(correlate.getLeft());
    final List<RexNode> fields = new ArrayList<>(relBuilder.fields());
    for (final RelDataTypeField field : correlate.getRight().getRowType().getFieldList()) {
      fields.add(relBuilder.getRexBuilder().makeNullLiteral(field.getType()));
    }
    return relBuilder.project(fields, correlate.getRowType().getFieldNames()).build();
  }

  /**
   * Whether a projection returns the same if it runs for each row of the join, not for each row of the left side.
   */
  private static boolean canMoveAboveJoin(final Project project)
  {
    return !project.containsOver() && project.getProjects().stream().allMatch(RexUtil::isDeterministic);
  }

  /**
   * Whether an array is a constructor with at least one element, such as {@code ARRAY[m1, m2]}.
   */
  private static boolean isNeverEmpty(final RexNode array)
  {
    return array.isA(SqlKind.ARRAY_VALUE_CONSTRUCTOR) && !((RexCall) array).getOperands().isEmpty();
  }
}
