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
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.metadata.RelColumnOrigin;
import org.apache.calcite.rel.metadata.RelMdUtil;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.rules.SortJoinTransposeRule;
import org.apache.calcite.rel.rules.SortUnionTransposeRule;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.util.Util;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.rel.DruidRels;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.run.QueryMaker;
import org.apache.druid.sql.calcite.table.DruidTable;

import java.util.List;

/**
 * Versions of Calcite's rules that push a sort or a limit below a union or an outer join, for the decoupled planner.
 * <p>
 * The default planner compares the costs of the plans with and without the pushed sort.
 * The decoupled planner applies each rule that matches, so these versions only match if the sort is better off below.
 * <p>
 * For native queries, this depends on the input that would be sorted.
 * If it's a subquery anyway, then the sort and the limit reduce the rows that the Broker has to read.
 * But if the data servers can read the input directly, then the sort would turn it into a subquery.
 */
public class DruidSortTransposeRules
{
  private DruidSortTransposeRules()
  {
    // No instantiation.
  }

  /**
   * Pushes a sort with a limit into the inputs of a union, unless they are the arms of a {@link UnionDataSource}.
   */
  public static class SortUnion extends SortUnionTransposeRule
  {
    private final PlannerContext plannerContext;

    public SortUnion(final PlannerContext plannerContext)
    {
      super(Config.DEFAULT);
      this.plannerContext = plannerContext;
    }

    @Override
    public boolean matches(final RelOptRuleCall call)
    {
      final Sort sort = call.rel(0);
      final Union union = call.rel(1);
      return super.matches(call)
             && !union.getInputs().stream().allMatch(input -> isSorted(input, sort, call.getMetadataQuery()))
             && (!usesNativeQueries(plannerContext)
                 || (!readsTables(union)
                     && union.getInputs()
                             .stream()
                             .allMatch(input -> canSort(input, sort.getCollation(), plannerContext, call))));
    }
  }

  /**
   * Pushes a sort with a limit into the left input of a left join, or into the right input of a right join.
   */
  public static class SortJoin extends SortJoinTransposeRule
  {
    private final PlannerContext plannerContext;

    public SortJoin(final PlannerContext plannerContext)
    {
      super(Config.DEFAULT);
      this.plannerContext = plannerContext;
    }

    @Override
    public boolean matches(final RelOptRuleCall call)
    {
      final Sort sort = call.rel(0);
      final Join join = call.rel(1);
      // The rule keeps the sort above the join, so without a limit the second sort would only be more work.
      if (sort.fetch == null || !super.matches(call)) {
        return false;
      }
      if (!usesNativeQueries(plannerContext)) {
        return true;
      }
      if (join.getJoinType() == JoinRelType.LEFT) {
        return (isSubquery(join.getLeft()) || QueryUtils.getJoinAlgorithm(join, plannerContext).requiresSubquery())
               && canSort(join.getLeft(), sort.getCollation(), plannerContext, call);
      } else {
        final RelCollation rightCollation =
            RelCollations.shift(sort.getCollation(), -join.getLeft().getRowType().getFieldCount());
        return canSort(join.getRight(), rightCollation, plannerContext, call);
      }
    }
  }

  /**
   * Whether the input already has the order and the limit of the sort, so there is nothing to push.
   * <p>
   * Columns with the same value in all rows of the input don't matter for its order.
   * Calcite's rule doesn't take that into account, but another rule removes such columns from a sort.
   * So for {@code SELECT 1 AS c, dim1 FROM foo UNION ALL SELECT 2 AS c, dim1 FROM bar ORDER BY dim1, c LIMIT 5},
   * the planner would push the same sort again and again, until it reaches its limit and skips all other rules.
   */
  private static boolean isSorted(final RelNode input, final Sort sort, final RelMetadataQuery mq)
  {
    final List<RelFieldCollation> neededKeys = withoutConstantKeys(sort.getCollation(), input, mq);
    final List<RelCollation> collations = mq.collations(input);
    final boolean hasOrder =
        neededKeys.isEmpty()
        || (collations != null
            && collations.stream()
                         .anyMatch(collation -> Util.startsWith(withoutConstantKeys(collation, input, mq), neededKeys)));
    return hasOrder && RelMdUtil.checkInputForCollationAndLimit(mq, input, RelCollations.EMPTY, sort.offset, sort.fetch);
  }

  private static List<RelFieldCollation> withoutConstantKeys(
      final RelCollation collation,
      final RelNode input,
      final RelMetadataQuery mq
  )
  {
    final RelOptPredicateList predicates = mq.getPulledUpPredicates(input);
    return collation.getFieldCollations()
                    .stream()
                    .filter(key -> !predicates.constantMap.containsKey(RexInputRef.of(key.getFieldIndex(), input.getRowType())))
                    .toList();
  }

  /**
   * Whether the plan is translated to native queries. Dart runs the logical plan itself, with a stage for each sort.
   */
  private static boolean usesNativeQueries(final PlannerContext plannerContext)
  {
    return !(plannerContext.getQueryMaker() instanceof QueryMaker.FromDruidLogical);
  }

  /**
   * Whether a native query can sort the input. All subqueries can be sorted,
   * but some engines can only sort a table by its time column.
   */
  private static boolean canSort(
      final RelNode input,
      final RelCollation collation,
      final PlannerContext plannerContext,
      final RelOptRuleCall call
  )
  {
    if (collation.getFieldCollations().isEmpty()
        || plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME)
        || isSubquery(input)) {
      return true;
    }
    if (collation.getFieldCollations().size() > 1 || !readsTables(input)) {
      return false;
    }
    final RelColumnOrigin origin =
        call.getMetadataQuery().getColumnOrigin(input, collation.getFieldCollations().get(0).getFieldIndex());
    return origin != null
           && !origin.isDerived()
           && ColumnHolder.TIME_COLUMN_NAME.equals(
               origin.getOriginTable().getRowType().getFieldNames().get(origin.getOriginColumnOrdinal())
           );
  }

  /**
   * Whether the rows of the input, or the leftmost ones if there are joins, come from a subquery of the native query.
   */
  private static boolean isSubquery(final RelNode input)
  {
    final RelNode node = input.stripped();
    if (node instanceof Aggregate
        || node instanceof Sort
        || node instanceof Window
        || (node instanceof Project project && project.containsOver())) {
      return true;
    } else if (node instanceof Union) {
      return !readsTables(node);
    } else {
      return !node.getInputs().isEmpty() && isSubquery(node.getInput(0));
    }
  }

  /**
   * Whether the input only filters and projects a table, or a union of such inputs.
   */
  private static boolean readsTables(final RelNode input)
  {
    final RelNode node = input.stripped();
    if (node instanceof TableScan) {
      final DruidTable druidTable = node.getTable().unwrap(DruidTable.class);
      return druidTable != null && DruidRels.isTable(druidTable.getDataSource());
    } else if (node instanceof Filter || (node instanceof Project project && !project.containsOver())) {
      return readsTables(node.getInput(0));
    } else {
      return node instanceof Union union
             && union.all
             && union.getInputs().stream().allMatch(DruidSortTransposeRules::readsTables);
    }
  }
}
