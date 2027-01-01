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

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexPermuteInputsShuttle;
import org.apache.calcite.rex.RexVisitor;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql2rel.RelFieldTrimmer;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.mapping.IntPair;
import org.apache.calcite.util.mapping.Mapping;
import org.apache.calcite.util.mapping.MappingType;
import org.apache.calcite.util.mapping.Mappings;
import org.apache.druid.sql.calcite.rule.logical.LogicalUnnest;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * DruidRelFieldTrimmer is a subclass of {@link RelFieldTrimmer} that provides additional support for Druid specific RelNodes.
 *
 * It is used to trim fields from Druid specific RelNodes like {@link LogicalUnnest}.
 */
public class DruidRelFieldTrimmer extends RelFieldTrimmer
{
  private final RelBuilder relBuilder;
  private final Predicate<Join> canRemoveUnusedJoin;

  /**
   * @param canRemoveUnusedJoin whether to remove an outer join if its result is just one of the inputs.
   *                            This is the case if the query uses no column of the other input,
   *                            and if that input has at most one match for each row.
   */
  public DruidRelFieldTrimmer(
      @Nullable SqlValidator validator,
      RelBuilder relBuilder,
      Predicate<Join> canRemoveUnusedJoin
  )
  {
    super(validator, relBuilder);
    this.relBuilder = relBuilder;
    this.canRemoveUnusedJoin = canRemoveUnusedJoin;
  }

  @Override
  protected TrimResult dummyProject(int fieldCount, RelNode input)
  {
    return makeIdentityMapping(input);
  }

  @Override
  protected TrimResult dummyProject(int fieldCount, RelNode input,
      @Nullable RelNode originalRelNode)
  {
    if (fieldCount != 0) {
      return super.dummyProject(fieldCount, input, originalRelNode);
    }
    // workaround to support fieldCount == 0 projections
    final Mapping mapping = Mappings.create(MappingType.INVERSE_SURJECTION, fieldCount, 0);
    if (input.getRowType().getFieldCount() == 0) {
      // there is no need to do anything
      return result(input, mapping);
    }
    relBuilder.push(input);
    relBuilder.project(Collections.emptyList(), Collections.emptyList());
    RelNode newProject = relBuilder.build();
    if (originalRelNode != null) {
      newProject = RelOptUtil.propagateRelHints(originalRelNode, newProject);
    }
    return result(newProject, mapping);
  }

  private TrimResult makeIdentityMapping(RelNode input)
  {
    Mapping mapping = Mappings.createIdentity(input.getRowType().getFieldCount());
    return result(input, mapping);
  }

  public TrimResult trimFields(LogicalUnnest correlate,
      ImmutableBitSet fieldsUsed,
      Set<RelDataTypeField> extraFields)
  {
    if (!extraFields.isEmpty()) {
      // bail out with generic trim
      return trimFields((RelNode) correlate, fieldsUsed, extraFields);
    }
    RelOptUtil.InputFinder inputFinder = new RelOptUtil.InputFinder(extraFields);

    correlate.getUnnestExpr().accept(inputFinder);

    ImmutableBitSet finderFields = inputFinder.build();

    ImmutableBitSet inputFieldsUsed = ImmutableBitSet.builder()
        .addAll(fieldsUsed.clear(correlate.getRowType().getFieldCount() - 1))
        .addAll(finderFields)
        .build();

    RelNode input = correlate.getInput();

    // Create input with trimmed columns.
    TrimResult trimResult = trimChild(correlate, input, inputFieldsUsed, extraFields);

    RelNode newInput = trimResult.left;
    final Mapping inputMapping = trimResult.right;

    if (newInput == input) {
      return result(correlate, Mappings.createIdentity(correlate.getRowType().getFieldCount()));
    }

    Mapping mapping = makeMapping(ImmutableList.of(inputMapping, Mappings.createIdentity(1)));

    final RexVisitor<RexNode> shuttle = new RexPermuteInputsShuttle(inputMapping, newInput);

    RexNode newUnnestExpr = correlate.getUnnestExpr().accept(shuttle);
    RexNode newFilterExpr = correlate.getFilter();

    final LogicalUnnest newCorrelate = correlate.copy(
        correlate.getTraitSet(),
        newInput,
        newUnnestExpr,
        newFilterExpr
    );

    return result(newCorrelate, mapping);
  }

  @Override
  public TrimResult trimFields(Join join, ImmutableBitSet fieldsUsed, Set<RelDataTypeField> extraFields)
  {
    if (!canRemoveUnusedJoin.test(join)) {
      return super.trimFields(join, fieldsUsed, extraFields);
    }

    final int leftFieldCount = join.getLeft().getRowType().getFieldCount();
    final int fieldCount = join.getRowType().getFieldCount();

    if (join.getJoinType() == JoinRelType.LEFT
        && ImmutableBitSet.range(leftFieldCount).contains(fieldsUsed)
        && isUnique(join.getRight(), join.analyzeCondition().rightSet())) {
      final TrimResult left = trimChild(join, join.getLeft(), fieldsUsed, extraFields);
      return result(left.left, makeMapping(ImmutableList.of(left.right, unusedFields(fieldCount - leftFieldCount))));
    }

    if (join.getJoinType() == JoinRelType.RIGHT
        && ImmutableBitSet.range(leftFieldCount, fieldCount).contains(fieldsUsed)
        && isUnique(join.getLeft(), getLeftKeysOfSingleValues(join))) {
      final TrimResult right = trimChild(join, join.getRight(), fieldsUsed.shift(-leftFieldCount), extraFields);
      return result(right.left, makeMapping(ImmutableList.of(unusedFields(leftFieldCount), right.right)));
    }

    return super.trimFields(join, fieldsUsed, extraFields);
  }

  /**
   * Returns the left columns that a join compares with right columns, except for those that it compares with strings.
   * A string can be a multi-value column, and then one right row can match a left row for each of its values.
   */
  private static ImmutableBitSet getLeftKeysOfSingleValues(final Join join)
  {
    final List<RelDataTypeField> rightFields = join.getRight().getRowType().getFieldList();
    final ImmutableBitSet.Builder leftKeys = ImmutableBitSet.builder();
    for (final IntPair keys : join.analyzeCondition().pairs()) {
      if (!SqlTypeUtil.isCharacter(rightFields.get(keys.target).getType())) {
        leftKeys.set(keys.source);
      }
    }
    return leftKeys.build();
  }

  /**
   * Whether no two rows of the input can have the same values in the columns, because the rows are groups, and the columns contain all grouping keys.
   * <p>
   * Calcite's metadata isn't reliable here. With a filter like {@code x = 'a'}, it expects only one group for {@code GROUP BY x}.
   * But if {@code x} is a multi-value column, each value of the matching rows has a group.
   * It also mixes up the columns of some nested aggregations.
   */
  private static boolean isUnique(final RelNode input, final ImmutableBitSet columns)
  {
    return switch (input) {
      case Aggregate aggregate -> Aggregate.isSimple(aggregate)
                                  && columns.contains(ImmutableBitSet.range(aggregate.getGroupCount()));
      case Filter filter -> isUnique(filter.getInput(), columns);
      case Sort sort -> isUnique(sort.getInput(), columns);
      case Project project -> {
        final ImmutableBitSet.Builder inputColumns = ImmutableBitSet.builder();
        for (final int column : columns) {
          if (project.getProjects().get(column) instanceof RexInputRef inputRef) {
            inputColumns.set(inputRef.getIndex());
          }
        }
        yield isUnique(project.getInput(), inputColumns.build());
      }
      default -> false;
    };
  }

  private static Mapping unusedFields(int fieldCount)
  {
    return Mappings.create(MappingType.INVERSE_SURJECTION, fieldCount, 0);
  }

  /**
   * Concatenates multiple mapping.
   *
   * <pre>
   * [ 1:0, 2:1] // sourceCount:100
   * [ 1:0, 2:1] // sourceCount:100
   * output:
   * [ 1:0, 2:1, 101:2, 102:3 ] ; sourceCount:200
   * </pre>
   */
  private Mapping makeMapping(List<Mapping> inputMappings)
  {
    int fieldCount = 0;
    int newFieldCount = 0;
    for (Mapping mapping : inputMappings) {
      fieldCount += mapping.getSourceCount();
      newFieldCount += mapping.getTargetCount();
    }

    Mapping mapping = Mappings.create(
        MappingType.INVERSE_SURJECTION,
        fieldCount,
        newFieldCount
    );
    int offset = 0;
    int newOffset = 0;
    for (int i = 0; i < inputMappings.size(); i++) {
      Mapping inputMapping = inputMappings.get(i);
      for (IntPair pair : inputMapping) {
        mapping.set(pair.source + offset, pair.target + newOffset);
      }
      offset += inputMapping.getSourceCount();
      newOffset += inputMapping.getTargetCount();
    }
    return mapping;
  }

}
