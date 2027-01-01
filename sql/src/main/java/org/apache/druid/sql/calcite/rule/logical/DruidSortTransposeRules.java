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

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.BiRel;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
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
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.sql.calcite.planner.PlannerContext;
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
 * For native queries, this depends on the input that would be sorted:
 * <ul>
 * <li>If it's a subquery anyway, then the sort and the limit reduce the rows that the Broker has to read.</li>
 * <li>If the data servers can read it directly, then the sort would only turn it into a subquery, so it stays above.</li>
 * <li>If it reads several tables that the data servers can only sort one by one, then the query needs a sort for each table.</li>
 * </ul>
 */
public class DruidSortTransposeRules
{
  private DruidSortTransposeRules()
  {
    // No instantiation.
  }

  /**
   * Pushes a sort with a limit into the inputs of a union,
   * unless they are the arms of a {@link UnionDataSource} that the data servers can sort.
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
      // Dart runs the logical plan itself, with a stage for each sort.
      if (plannerContext.getQueryMaker() instanceof QueryMaker.FromDruidLogical) {
        return true;
      }
      if (!readsTables(union)) {
        return union.getInputs().stream().allMatch(input -> canSortInside(input, sort.getCollation()));
      }
      // MSQ can sort the rows of all tables together by any column, and the data servers can sort them by time.
      // In other cases, the query can only work with a sort for each table:
      // maybe each table has only one value in the sort column, for example a label.
      return !plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME) && !canSort(union, sort.getCollation());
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
      // Dart and MSQ have a stage for each sort, and can sort by any column.
      if (plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME)) {
        return true;
      }
      // The right input of a join is a subquery in any case, unless it's a lookup.
      if (!isLeftJoin) {
        final int leftFieldCount = join.getLeft().getRowType().getFieldCount();
        return canSortInside(input, RelCollations.shift(sort.getCollation(), -leftFieldCount));
      }
      if (isSubquery(input)) {
        return true;
      }
      final RelCollation collation = sort.getCollation();
      // Filters and expressions also make the left table a subquery, so a limit has to reach it.
      // But a sort by time must not: the data servers would run it, and then the Broker can't sort the joined rows by time again.
      if (hasFilterOrExpression(input)) {
        return collation.getKeys().isEmpty() || (canSortInside(input, collation) && !canSort(input, collation));
      }
      // The data servers read the left input directly. But if it's a union, they may only be able to sort each of its tables.
      return !canSort(input, collation) && canSortEachTable(input, collation);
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
   * Whether a native query can sort the input. The data servers sort tables by time, and the Broker sorts subqueries by any column.
   */
  private static boolean canSort(final RelNode input, final RelCollation collation)
  {
    return isSubquery(input) || collation.getKeys().stream().allMatch(column -> isTimeColumn(input, column, false));
  }

  /**
   * Whether the input still works as a query of its own, if this query has to sort its rows.
   * The Broker can sort subqueries, and joins with subqueries, by any column. The data servers can sort each table by time.
   * The planner removes other sort columns if they have only one value.
   */
  private static boolean canSortInside(final RelNode input, final RelCollation collation)
  {
    return isSubquery(input)
           || joinsSubquery(input)
           || collation.getKeys().stream().allMatch(column -> isConstant(input, column) || isTimeColumn(input, column, true));
  }

  /**
   * Whether the data servers can sort the rows of each table that the input reads.
   * If it reads a union, a table may also have only one value in a sort column,
   * like {@code source} in {@code SELECT 'a' AS source, x FROM t1 UNION ALL SELECT 'b', x FROM t2}.
   * Then the planner removes the column from the sort of this table.
   */
  private static boolean canSortEachTable(final RelNode input, final RelCollation collation)
  {
    return collation.getKeys().stream().allMatch(column -> isTimeColumn(input, column, true));
  }

  /**
   * Whether the column is the time column of the table that the input reads, or of all tables if it reads a union.
   * With {@code orConstant}, an input of the union can also have only one value in this column.
   */
  private static boolean isTimeColumn(final RelNode input, final int column, final boolean orConstant)
  {
    return switch (input.stripped()) {
      case TableScan scan -> ColumnHolder.TIME_COLUMN_NAME.equals(scan.getRowType().getFieldNames().get(column));
      // A sort can't go below a filter, so it doesn't reach the tables of a union there.
      case Filter filter -> isTimeColumn(filter.getInput(), column, false);
      case Project project -> project.getProjects().get(column) instanceof RexInputRef inputRef
                              && isTimeColumn(project.getInput(), inputRef.getIndex(), orConstant);
      case Union union -> union.getInputs().stream().allMatch(
          arm -> (orConstant && isConstant(arm, column)) || isTimeColumn(arm, column, orConstant)
      );
      // Rows without a match in the left table have no time.
      case Join join when join.getJoinType().generatesNullsOnLeft() -> false;
      // A sort can only go below a left join. Below an inner join or an UNNEST, it doesn't reach the tables of a union.
      case BiRel join -> column < join.getLeft().getRowType().getFieldCount()
                         && isTimeColumn(
                             join.getLeft(),
                             column,
                             orConstant && join instanceof Join leftJoin && leftJoin.getJoinType() == JoinRelType.LEFT
                         );
      default -> false;
    };
  }

  /**
   * Whether the column has the same value in all rows of the input, because it's a literal or because of a filter.
   */
  private static boolean isConstant(final RelNode input, final int column)
  {
    final RelOptCluster cluster = input.getCluster();
    return cluster.getMetadataQuery().getPulledUpPredicates(input).constantMap
        .containsKey(cluster.getRexBuilder().makeInputRef(input, column));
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
    } else if (node instanceof Union union) {
      return !readsTables(union);
    } else {
      return !node.getInputs().isEmpty() && isSubquery(node.getInput(0));
    }
  }

  /**
   * Whether the input joins a table with a subquery. Then the Broker sorts the joined rows, and it can use any column.
   */
  private static boolean joinsSubquery(final RelNode input)
  {
    boolean joinsSubquery = false;
    for (RelNode node = input.stripped(); !node.getInputs().isEmpty(); node = node.getInput(0).stripped()) {
      if (node instanceof Join join) {
        // Numbers of the left input are missing in rows without a match, and the Broker can't sort such rows.
        if (join.getJoinType().generatesNullsOnLeft()) {
          return false;
        }
        joinsSubquery |= !isGlobal(join.getRight());
      }
    }
    return joinsSubquery;
  }

  /**
   * Whether each server has the data of the input itself, for example a lookup. A join reads all other right inputs as subqueries.
   */
  private static boolean isGlobal(final RelNode input)
  {
    return switch (input.stripped()) {
      case Values _ -> true;
      case TableScan scan -> {
        final DruidTable druidTable = scan.getTable().unwrap(DruidTable.class);
        yield druidTable != null && druidTable.getDataSource().isGlobal();
      }
      case Project project -> isGlobal(project.getInput());
      default -> false;
    };
  }

  /**
   * Whether there is a filter or an expression on top of a table, maybe below other left joins. A join can't read such a table directly.
   */
  private static boolean hasFilterOrExpression(final RelNode input)
  {
    return switch (input.stripped()) {
      case Filter _ -> true;
      case Project project -> !project.isMapping() || hasFilterOrExpression(project.getInput());
      case Join join when join.getJoinType() == JoinRelType.LEFT -> hasFilterOrExpression(join.getLeft());
      default -> false;
    };
  }

  /**
   * Whether the data servers can read all inputs of the union together, because each of them only filters and projects a table.
   * An input can also be such a union itself: the planner merges them later, but only if there is nothing in between.
   */
  private static boolean readsTables(final Union union)
  {
    return union.getInputs().stream().allMatch(
        input -> input.stripped() instanceof Union nested ? readsTables(nested) : isTable(input)
    );
  }

  private static boolean isTable(final RelNode input)
  {
    return switch (input.stripped()) {
      case TableScan scan -> {
        final DruidTable druidTable = scan.getTable().unwrap(DruidTable.class);
        yield druidTable != null && DruidRels.isTable(druidTable.getDataSource());
      }
      case Filter filter -> isTable(filter.getInput());
      case Project project -> !project.containsOver() && isTable(project.getInput());
      default -> false;
    };
  }
}
