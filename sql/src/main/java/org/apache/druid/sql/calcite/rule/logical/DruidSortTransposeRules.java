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
import org.apache.calcite.rel.BiRel;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.metadata.RelMdUtil;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.rules.SortJoinTransposeRule;
import org.apache.calcite.rel.rules.SortUnionTransposeRule;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.rel.DruidRels;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.run.QueryMaker;
import org.apache.druid.sql.calcite.table.DruidTable;

/**
 * Versions of Calcite's rules that push a sort or a limit below a union or an outer join, for the decoupled planner.
 * <p>
 * The default planner compares the costs of the plans with and without the pushed sort.
 * The decoupled planner applies each rule that matches, so these versions only match if the sort is better off below.
 * <p>
 * For native queries, this depends on the input that would be sorted.
 * If it's a subquery anyway, then the sort and the limit reduce the rows that the Broker has to read.
 * But if the data servers can read the input directly, then the sort would turn it into a subquery,
 * so it's only pushed if the data servers can't sort the rows themselves.
 */
public class DruidSortTransposeRules
{
  private DruidSortTransposeRules()
  {
    // No instantiation.
  }

  /**
   * Pushes a sort with a limit into the inputs of a union, unless they are the arms of a {@link UnionDataSource}
   * that the data servers can sort.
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
      if (!super.matches(call)
          || union.getInputs().stream().allMatch(input -> isLimited(input, sort, call.getMetadataQuery()))) {
        return false;
      }
      if (!usesNativeQueries(plannerContext)) {
        return true;
      }
      // If the data servers can't sort the rows of all tables together, then the query can only work with a sort for each table:
      // maybe each table has only one value in the sort column, for example a label.
      // The Broker could also sort inputs that join subqueries. But the sort would reach all inputs, and a GROUP BY among them
      // may become a TopN query, which returns a timestamp first, while the union takes the columns by position.
      return readsTables(union)
             ? !canSortTables(union, sort.getCollation(), plannerContext)
             : union.getInputs().stream().allMatch(input -> canSort(input, sort.getCollation(), plannerContext));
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
      final boolean isLeftJoin = join.getJoinType() == JoinRelType.LEFT;
      final RelNode input = isLeftJoin ? join.getLeft() : join.getRight();
      if (isLimited(input, sort, call.getMetadataQuery())) {
        return false;
      }
      if (!usesNativeQueries(plannerContext)) {
        return true;
      }
      final RelCollation collation =
          isLeftJoin
          ? sort.getCollation()
          : RelCollations.shift(sort.getCollation(), -join.getLeft().getRowType().getFieldCount());
      // Literals can make the left input a subquery, too: the planner moves them above the join only if there is a projection.
      // The rule can't see this, so it always pushes a limit below them. But it doesn't push a sort by time,
      // because the data servers may be able to run it after the join.
      if (isLeftJoin
          && !isLeftSubquery(join, !collation.getKeys().isEmpty())
          && !QueryUtils.getJoinAlgorithm(join, plannerContext).requiresSubquery()) {
        // The data servers read the left input directly. But they can't sort a union by labels, only each of its tables.
        return !canSortTables(input, collation, plannerContext)
               && collation.getKeys().stream().allMatch(column -> isTimeColumn(input, column) || isLabel(input, column));
      }
      // If a join reads a subquery, then the Broker also sorts the rows of the join itself.
      return canSort(input, collation, plannerContext) || (joinsSubquery(input) && !hasMissingNumbers(input));
    }
  }

  /**
   * Whether the input can't have more rows than the sort returns, so a pushed sort would not reduce them.
   * <p>
   * This also makes sure that each sort is pushed only once.
   * For that, Calcite's rules check whether the input has the order of the sort already.
   * But this order may be hard to recognize, because other rules simplify the pushed sort:
   * in {@code SELECT 1 AS a, x AS b, x AS c FROM t}, a sort by {@code a, b, c} becomes a sort by {@code x}.
   * Then the planner would push the same sort again and again, until it reaches its limit and skips all other rules.
   */
  private static boolean isLimited(final RelNode input, final Sort sort, final RelMetadataQuery mq)
  {
    return RelMdUtil.checkInputForCollationAndLimit(mq, input, RelCollations.EMPTY, sort.offset, sort.fetch);
  }

  /**
   * Whether the plan is translated to native queries. Dart runs the logical plan itself, with a stage for each sort.
   */
  private static boolean usesNativeQueries(final PlannerContext plannerContext)
  {
    return !(plannerContext.getQueryMaker() instanceof QueryMaker.FromDruidLogical);
  }

  /**
   * Whether a native query can sort the input. The Broker can sort the rows of a subquery by any column.
   */
  private static boolean canSort(final RelNode input, final RelCollation collation, final PlannerContext plannerContext)
  {
    return canSortTables(input, collation, plannerContext) || isSubquery(input);
  }

  /**
   * Whether the data servers can sort the rows of all tables together that an input reads. Some engines can only sort them by time.
   */
  private static boolean canSortTables(
      final RelNode input,
      final RelCollation collation,
      final PlannerContext plannerContext
  )
  {
    return plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME)
           || collation.getKeys().stream().allMatch(column -> isTimeColumn(input, column));
  }

  /**
   * Whether the column has the same literal in all rows of each table of a union, for example a label.
   */
  private static boolean isLabel(final RelNode input, final int column)
  {
    return switch (input.stripped()) {
      case Union union -> union.getInputs().stream().allMatch(
          arm -> isLabel(arm, column)
                 || (arm.stripped() instanceof Project project && RexUtil.isLiteral(project.getProjects().get(column), true)));
      case Project project -> project.getProjects().get(column) instanceof RexInputRef inputRef
                              && isLabel(project.getInput(), inputRef.getIndex());
      case Join join when join.getJoinType() == JoinRelType.LEFT -> column < join.getLeft().getRowType().getFieldCount()
                                                                    && isLabel(join.getLeft(), column);
      default -> false;
    };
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
   * Whether the input reads a join with a subquery on one of its sides.
   */
  private static boolean joinsSubquery(final RelNode input)
  {
    final RelNode node = input.stripped();
    return (node instanceof Join join && (isLeftSubquery(join, true) || isRightSubquery(join)))
           || (!node.getInputs().isEmpty() && joinsSubquery(node.getInput(0)));
  }

  /**
   * Whether the rows of a join's left input come from a subquery. The join can read a table directly, also through another join,
   * but not if there are filters or expressions on top of the table.
   */
  private static boolean isLeftSubquery(final Join join, final boolean skipLiterals)
  {
    final RelNode left = skipProjections(join.getLeft(), skipLiterals);
    return switch (left) {
      case Project _ -> true;
      // An UNNEST can filter its rows itself.
      case Filter filter when !(filter.getInput().stripped() instanceof Correlate) -> true;
      // The rows of a right join come from its right input. If numbers are missing in them, the join must not become a subquery.
      case Join leftJoin -> !hasMissingNumbers(leftJoin)
                            && (isLeftSubquery(leftJoin, skipLiterals)
                                || (leftJoin.getJoinType() == JoinRelType.RIGHT && isRightSubquery(leftJoin)));
      default -> isSubquery(left);
    };
  }

  /**
   * Whether a join reads its right input as a subquery. It can only read data directly that each server has itself,
   * for example a lookup.
   */
  private static boolean isRightSubquery(final Join join)
  {
    return switch (skipProjections(join.getRight(), true)) {
      case Values _ -> false;
      case TableScan scan -> {
        final DruidTable druidTable = scan.getTable().unwrap(DruidTable.class);
        yield druidTable == null || !druidTable.getDataSource().isGlobal();
      }
      default -> true;
    };
  }

  /**
   * Returns the node below the projections that only select columns. With {@code skipLiterals}, they may also have literals.
   */
  private static RelNode skipProjections(final RelNode input, final boolean skipLiterals)
  {
    RelNode node = input.stripped();
    while (node instanceof Project project
           && project.getProjects().stream().allMatch(
               e -> e instanceof RexInputRef || (skipLiterals && RexUtil.isLiteral(e, true)))) {
      node = project.getInput().stripped();
    }
    return node;
  }

  /**
   * Whether the input returns numbers or times of a table also for rows that this table doesn't have, because of a right or full join.
   * The native engine doesn't expect {@code NULL} there: the Broker can't sort these rows, and in a subquery, their time is 0.
   */
  private static boolean hasMissingNumbers(final RelNode input)
  {
    final RelNode node = input.stripped();
    if (node.getInputs().isEmpty() || isSubquery(node)) {
      return false;
    }
    return node instanceof Join join && join.getJoinType().generatesNullsOnLeft()
           ? join.getLeft().getRowType().getFieldList().stream().anyMatch(field -> !SqlTypeUtil.isCharacter(field.getType()))
           : hasMissingNumbers(node.getInput(0));
  }

  /**
   * Whether the column is the time column of the table that the input reads, or of all tables if it reads a union.
   */
  private static boolean isTimeColumn(final RelNode input, final int column)
  {
    return switch (input.stripped()) {
      case TableScan scan -> readsTables(scan)
                             && ColumnHolder.TIME_COLUMN_NAME.equals(scan.getRowType().getFieldNames().get(column));
      case Filter filter -> isTimeColumn(filter.getInput(), column);
      case Project project -> project.getProjects().get(column) instanceof RexInputRef inputRef
                              && isTimeColumn(project.getInput(), inputRef.getIndex());
      case Union union -> union.getInputs().stream().allMatch(arm -> isTimeColumn(arm, column));
      // Rows without a match in the left table have no time.
      case Join join when join.getJoinType().generatesNullsOnLeft() -> false;
      case BiRel join -> column < join.getLeft().getRowType().getFieldCount() && isTimeColumn(join.getLeft(), column);
      default -> false;
    };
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
      // A union can only be merged with the union above if there is nothing in between.
      return !(node.getInput(0).stripped() instanceof Union) && readsTables(node.getInput(0));
    } else {
      return node instanceof Union union
             && union.all
             && union.getInputs().stream().allMatch(DruidSortTransposeRules::readsTables);
    }
  }
}
