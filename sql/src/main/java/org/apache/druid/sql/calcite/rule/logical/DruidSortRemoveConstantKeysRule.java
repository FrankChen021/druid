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

import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.BiRel;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.metadata.JaninoRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.rules.SortRemoveConstantKeysRule;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.type.SqlTypeUtil;

import java.util.List;

/**
 * Removes constant sort keys like {@link SortRemoveConstantKeysRule},
 * but keeps those that aren't constant if a string has several values in one row.
 * <p>
 * Calcite takes {@code dim3} for constant in {@code SELECT dim3 FROM t WHERE dim3 = 'b' GROUP BY dim3}.
 * But in Druid, the filter also finds the rows with the values {@code ['a', 'b']}, and {@code GROUP BY} makes a group for each of them.
 */
public class DruidSortRemoveConstantKeysRule extends SortRemoveConstantKeysRule
{
  public static final DruidSortRemoveConstantKeysRule INSTANCE = new DruidSortRemoveConstantKeysRule();

  private DruidSortRemoveConstantKeysRule()
  {
    super(Config.DEFAULT);
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Sort sort = call.rel(0);
    final List<RelFieldCollation> keys = sort.getCollation().getFieldCollations();
    // The planner caches its metadata. It doesn't know Unnest, but most of the time, the plan still has Calcite's Correlate instead.
    final List<RelFieldCollation> neededKeys = removeConstantKeys(sort.getInput(), keys, call.getMetadataQuery());
    if (neededKeys.size() == keys.size()) {
      return;
    }
    if (neededKeys.isEmpty() && sort.offset == null && sort.fetch == null) {
      call.transformTo(sort.getInput());
    } else {
      final RelCollation collation = RelCollations.of(neededKeys);
      call.transformTo(sort.copy(sort.getTraitSet().replace(collation), sort.getInput(), collation));
    }
  }

  /**
   * Returns the given sort keys without those that surely have the same value in all rows.
   * This also works above an {@link Unnest}.
   */
  static List<RelFieldCollation> removeConstantKeys(final RelNode rel, final List<RelFieldCollation> keys)
  {
    return removeConstantKeys(rel, keys, new UnnestMetadataQuery());
  }

  private static List<RelFieldCollation> removeConstantKeys(
      final RelNode rel,
      final List<RelFieldCollation> keys,
      final RelMetadataQuery metadataQuery
  )
  {
    final RelOptPredicateList predicates = metadataQuery.getPulledUpPredicates(rel);
    return keys.stream()
               .filter(key -> !predicates.constantMap.containsKey(RexInputRef.of(key.getFieldIndex(), rel.getRowType()))
                              || !isSingleValued(rel, key.getFieldIndex()))
               .toList();
  }

  /**
   * Whether a column surely has only one value in each row.
   * This isn't known for the strings of a table, and for those that a function returns: {@code STRING_TO_MV} has the same type as {@code CONCAT}.
   */
  private static boolean isSingleValued(final RelNode rel, final int column)
  {
    return switch (rel.stripped()) {
      case Values _ -> true;
      case TableScan scan -> !SqlTypeUtil.isCharacter(scan.getRowType().getFieldList().get(column).getType());
      case Project project -> {
        final RexNode expression = project.getProjects().get(column);
        yield expression instanceof RexInputRef inputRef
              ? isSingleValued(project.getInput(), inputRef.getIndex())
              : RexUtil.isLiteral(expression, true)
                || RexUtil.isConstant(expression) && !SqlTypeUtil.isCharacter(expression.getType());
      }
      case Filter filter -> isSingleValued(filter.getInput(), column);
      case Unnest unnest -> column < unnest.getInput().getRowType().getFieldCount()
                            && isSingleValued(unnest.getInput(), column);
      case Sort sort -> isSingleValued(sort.getInput(), column);
      case Aggregate aggregate -> column < aggregate.getGroupCount()
                                  && isSingleValued(aggregate.getInput(), aggregate.getGroupSet().nth(column));
      case SetOp setOp -> setOp.getInputs().stream().allMatch(input -> isSingleValued(input, column));
      case BiRel join -> {
        final int numLeftColumns = join.getLeft().getRowType().getFieldCount();
        yield column < numLeftColumns
              ? isSingleValued(join.getLeft(), column)
              : isSingleValued(join.getRight(), column - numLeftColumns);
      }
      default -> false;
    };
  }

  /**
   * Finds the constants below an {@link Unnest}, too. Calcite only finds them below the {@link Correlate} that it replaces.
   * If this rule has removed a constant sort key, {@link DruidLogicalConventionProgram} must find the constant again in the final plan.
   * Otherwise, it can't tell that the rows are still in the right order.
   */
  private static class UnnestMetadataQuery extends RelMetadataQuery
  {
    private UnnestMetadataQuery()
    {
      super(JaninoRelMetadataProvider.DEFAULT);
    }

    @Override
    public RelOptPredicateList getPulledUpPredicates(final RelNode rel)
    {
      // The columns of the input come first, and keep their values.
      return rel instanceof Unnest unnest ? getPulledUpPredicates(unnest.getInput()) : super.getPulledUpPredicates(rel);
    }
  }
}
