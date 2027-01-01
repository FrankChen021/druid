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

package org.apache.druid.sql.calcite.planner.querygen;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexVisitor;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.expression.OperatorConversions;
import org.apache.druid.sql.calcite.expression.PostAggregatorVisitor;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalNode;
import org.apache.druid.sql.calcite.rel.logical.DruidProject;
import org.apache.druid.sql.calcite.rule.logical.DruidUnnest;
import org.apache.druid.sql.calcite.table.RowSignatures;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Moves functions that only exist as {@link PostAggregator} to the aggregation that they belong to.
 *
 * For example, DS_GET_QUANTILE(DS_QUANTILES_SKETCH(x), 0.5) has no expression,
 * so only the query that builds the sketch can compute it.
 * The planner doesn't know that, and may use the function anywhere above the aggregation:
 *
 * <pre>
 * DruidFilter(condition=[>(DS_GET_QUANTILE($1, 0.5), 2)])
 *   DruidSort(fetch=[3])
 *     DruidAggregate(group=[{2}], agg#0=[DS_QUANTILES_SKETCH($14)])
 * </pre>
 *
 * This class computes the functions in a projection directly above the aggregation.
 * The other nodes read them from there as columns, which come after all the columns that the nodes had before:
 *
 * <pre>
 * DruidProject($0, $1)
 *   DruidFilter(condition=[>($2, 2)])
 *     DruidSort(fetch=[3])
 *       DruidProject($0, $1, DS_GET_QUANTILE($1, 0.5))
 *         DruidAggregate(group=[{2}], agg#0=[DS_QUANTILES_SKETCH($14)])
 * </pre>
 */
public class PostAggregatorRewriter
{
  private final PlannerContext plannerContext;
  private final boolean separateStages;

  private PostAggregatorRewriter(final PlannerContext plannerContext, final boolean separateStages)
  {
    this.plannerContext = plannerContext;
    this.separateStages = separateStages;
  }

  /**
   * Rewrites a plan for {@link DruidQueryGenerator}, where one query aggregates, evaluates HAVING and the projection.
   */
  public static DruidLogicalNode rewriteForQueries(final PlannerContext plannerContext, final DruidLogicalNode root)
  {
    return new PostAggregatorRewriter(plannerContext, false).rewriteRoot(root);
  }

  /**
   * Rewrites a plan for engines that run each node as a stage of its own.
   *
   * There, the projection with the functions has nothing else but columns, see {@link #hasPostAggregators}.
   */
  public static DruidLogicalNode rewriteForStages(final PlannerContext plannerContext, final DruidLogicalNode root)
  {
    return new PostAggregatorRewriter(plannerContext, true).rewriteRoot(root);
  }

  /**
   * Whether {@link #rewriteForStages} has put functions into a projection,
   * which the stage of the aggregation has to compute.
   *
   * @param signature columns that the projection reads
   */
  public static boolean hasPostAggregators(
      final PlannerContext plannerContext,
      final RowSignature signature,
      final Project project
  )
  {
    return project.getProjects()
                  .stream()
                  .anyMatch(expression -> needsAggregation(plannerContext, signature, expression, true));
  }

  /**
   * Whether only the query or stage that aggregates can compute a function of the aggregation's columns.
   *
   * The others can compute functions that also exist as an expression, so these stay where they are.
   * But with sqlFinalizeOuterSketches, a stage that aggregates returns the estimates of the sketches,
   * so the stages after it don't have the sketches.
   */
  private static boolean needsAggregation(
      final PlannerContext plannerContext,
      final RowSignature signature,
      final RexNode function,
      final boolean separateStages
  )
  {
    final boolean losesSketches =
        separateStages
        && plannerContext.queryContext().getOrDefault(QueryContextParameters.SQL_FINALIZE_OUTER_SKETCHES);
    return isPostAggregator(plannerContext, signature, function)
           && (losesSketches || !isExpression(plannerContext, signature, function));
  }

  private static boolean isPostAggregator(
      final PlannerContext plannerContext,
      final RowSignature signature,
      final RexNode expression
  )
  {
    return expression instanceof RexCall
           && OperatorConversions.toPostAggregator(
               plannerContext,
               signature,
               expression,
               new PostAggregatorVisitor("p"),
               false
           ) != null;
  }

  private static boolean isExpression(
      final PlannerContext plannerContext,
      final RowSignature signature,
      final RexNode function
  )
  {
    try {
      return Expressions.toDruidExpression(plannerContext, signature, function) != null;
    }
    catch (DruidException e) {
      // Functions like THETA_SKETCH_UNION throw it, because they can't be used on columns.
      return false;
    }
  }

  private DruidLogicalNode rewriteRoot(final DruidLogicalNode root)
  {
    return (DruidLogicalNode) removeAddedColumns(rewrite(root, null, ImmutableList.of()), root.getRowType());
  }

  /**
   * Rewrites a node, so that it also returns the values of some functions.
   *
   * @param parent    parent of the node, null for the root
   * @param functions functions of the node's columns, for which {@link #belongsToAggregation} is true
   *
   * @return node with the columns that it had before, then one column for each function. There may be more columns.
   */
  private RelNode rewrite(final RelNode node, @Nullable final RelNode parent, final List<RexNode> functions)
  {
    if (isAggregation(node)) {
      final RelNode aggregation = rewriteInputs(node);
      if (functions.isEmpty()) {
        return aggregation;
      }
      final List<RexNode> expressions = getColumns(node, node.getRowType().getFieldCount());
      expressions.addAll(functions);
      return makeProject(aggregation, expressions, node.getRowType());
    } else if (node instanceof Project project) {
      return rewriteProject(project, parent, functions);
    } else if (node instanceof Filter filter) {
      return rewriteFilter(filter, functions);
    } else if (node instanceof Sort) {
      final RelNode input = rewrite(node.getInput(0), node, functions);
      return input == node.getInput(0) ? node : node.copy(node.getTraitSet(), ImmutableList.of(input));
    } else if (node instanceof DruidUnnest unnest) {
      return rewriteUnnest(unnest, functions);
    } else {
      return rewriteInputs(node);
    }
  }

  private RelNode rewriteProject(
      final Project project,
      @Nullable final RelNode parent,
      final List<RexNode> functions
  )
  {
    final RelNode input = project.getInput();
    final List<RexNode> expressions = new ArrayList<>(project.getProjects());
    expressions.addAll(RelOptUtil.pushPastProject(functions, project));

    final Collection<RexNode> inputFunctions =
        isPartOfAggregation(input, parent, expressions) ? ImmutableList.of() : findFunctions(input, expressions);
    final RelNode newInput = rewrite(input, project, ImmutableList.copyOf(inputFunctions));

    if (newInput == input && functions.isEmpty()) {
      return project;
    }
    return makeProject(newInput, replaceFunctions(expressions, inputFunctions, input), project.getRowType());
  }

  private RelNode rewriteFilter(final Filter filter, final List<RexNode> functions)
  {
    final RelNode input = filter.getInput();
    final List<RexNode> condition = ImmutableList.of(filter.getCondition());
    final Set<RexNode> inputFunctions = new LinkedHashSet<>(functions);
    inputFunctions.addAll(findFunctions(input, condition));
    final RelNode newInput = rewrite(input, filter, ImmutableList.copyOf(inputFunctions));

    if (newInput == input) {
      return filter;
    }
    return filter.copy(filter.getTraitSet(), newInput, replaceFunctions(condition, inputFunctions, input).get(0));
  }

  private RelNode rewriteUnnest(final DruidUnnest unnest, final List<RexNode> functions)
  {
    final RelNode input = unnest.getInput();
    final int inputFieldCount = input.getRowType().getFieldCount();
    final List<RexNode> unnestExpr = ImmutableList.of(unnest.getUnnestExpr());
    final Set<RexNode> inputFunctions = new LinkedHashSet<>(functions);
    inputFunctions.addAll(findFunctions(input, unnestExpr));

    if (inputFunctions.isEmpty()) {
      return rewriteInputs(unnest);
    }

    final RelNode newUnnest = unnest.withUnnestExpr(
        rewrite(input, unnest, ImmutableList.copyOf(inputFunctions)),
        replaceFunctions(unnestExpr, inputFunctions, input).get(0)
    );

    // The unnested value is the last column of the node, but it belongs in front of the added columns.
    final List<RexNode> expressions = getColumns(newUnnest, inputFieldCount + functions.size());
    final RexNode unnestedValue = RexInputRef.of(newUnnest.getRowType().getFieldCount() - 1, newUnnest.getRowType());
    expressions.add(inputFieldCount, unnestedValue);
    return makeProject(newUnnest, expressions, unnest.getRowType());
  }

  private RelNode rewriteInputs(final RelNode node)
  {
    final List<RelNode> newInputs = new ArrayList<>();
    for (final RelNode input : node.getInputs()) {
      newInputs.add(removeAddedColumns(rewrite(input, node, ImmutableList.of()), input.getRowType()));
    }
    return newInputs.equals(node.getInputs()) ? node : node.copy(node.getTraitSet(), newInputs);
  }

  /**
   * Whether post aggregators can be added directly above this node.
   */
  private boolean isAggregation(final RelNode node)
  {
    if (node instanceof Aggregate) {
      return true;
    }
    // A query can evaluate HAVING itself, if it doesn't need the value of a post aggregator.
    return !separateStages
           && node instanceof Filter filter
           && filter.getInput() instanceof Aggregate
           && findFunctions(filter.getInput(), ImmutableList.of(filter.getCondition())).isEmpty();
  }

  /**
   * Whether the aggregation can compute all expressions of a projection above it.
   */
  private boolean isPartOfAggregation(
      final RelNode input,
      @Nullable final RelNode parent,
      final List<RexNode> expressions
  )
  {
    if (!isAggregation(input) || parent instanceof Aggregate) {
      // An aggregation computes the projection below it, together with its virtual columns.
      return false;
    }
    if (separateStages) {
      final Set<RexNode> functions = findFunctions(input, expressions);
      return new HashSet<>(expressions).size() == expressions.size()
             && expressions.stream().allMatch(e -> e instanceof RexInputRef || functions.contains(e));
    }
    return true;
  }

  /**
   * Returns the outermost functions of some expressions that have to be computed by an aggregation below the input.
   */
  private Set<RexNode> findFunctions(final RelNode input, final List<RexNode> expressions)
  {
    final Set<RexNode> functions = new LinkedHashSet<>();
    final RowSignature signature = RowSignatures.fromRelDataTypeWithUniqueFields(input.getRowType());
    final RexVisitor<Void> visitor = new RexVisitorImpl<>(true)
    {
      @Override
      public Void visitCall(final RexCall call)
      {
        // The first check is cheap. It keeps all other functions away from the second one,
        // which merges projections, so that nested expressions can become very large.
        if (isPostAggregator(plannerContext, signature, call) && belongsToAggregation(input, call)) {
          functions.add(call);
          return null;
        }
        return super.visitCall(call);
      }
    };
    expressions.forEach(expression -> expression.accept(visitor));
    return functions;
  }

  /**
   * Whether a function has to be computed by an aggregation below the node.
   *
   * @param function function of the node's columns
   */
  private boolean belongsToAggregation(final RelNode node, final RexNode function)
  {
    if (node instanceof Aggregate) {
      final RowSignature signature = RowSignatures.fromRelDataTypeWithUniqueFields(node.getRowType());
      return needsAggregation(plannerContext, signature, function, separateStages);
    } else if (node instanceof Project project) {
      return belongsToAggregation(project.getInput(), RelOptUtil.pushPastProject(function, project));
    } else if (node instanceof Filter || node instanceof Sort) {
      return belongsToAggregation(node.getInput(0), function);
    } else if (node instanceof DruidUnnest) {
      final RelNode input = node.getInput(0);
      final boolean usesUnnestedValue =
          RelOptUtil.InputFinder.bits(function).get(input.getRowType().getFieldCount());
      return !usesUnnestedValue && belongsToAggregation(input, function);
    } else {
      return false;
    }
  }

  /**
   * Replaces functions by the columns that {@link #rewrite} has added for them behind the columns of the input.
   */
  private static List<RexNode> replaceFunctions(
      final List<RexNode> expressions,
      final Collection<RexNode> functions,
      final RelNode input
  )
  {
    final List<RexNode> functionList = ImmutableList.copyOf(functions);
    final RexShuttle shuttle = new RexShuttle()
    {
      @Override
      public RexNode visitCall(final RexCall call)
      {
        final int index = functionList.indexOf(call);
        return index < 0
               ? super.visitCall(call)
               : new RexInputRef(input.getRowType().getFieldCount() + index, call.getType());
      }
    };
    return shuttle.apply(expressions);
  }

  private static RelNode removeAddedColumns(final RelNode node, final RelDataType rowType)
  {
    return node.getRowType().getFieldCount() == rowType.getFieldCount()
           ? node
           : makeProject(node, getColumns(node, rowType.getFieldCount()), rowType);
  }

  /**
   * Returns the first columns of a node.
   */
  private static List<RexNode> getColumns(final RelNode node, final int count)
  {
    final List<RexNode> columns = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      columns.add(RexInputRef.of(i, node.getRowType()));
    }
    return columns;
  }

  /**
   * Creates a projection that has the columns of the given row type, then possibly more.
   */
  private static RelNode makeProject(final RelNode input, final List<RexNode> expressions, final RelDataType rowType)
  {
    final RelOptCluster cluster = input.getCluster();
    final RelDataType newRowType;

    if (expressions.size() == rowType.getFieldCount()) {
      newRowType = rowType;
    } else {
      final List<String> fieldNames = new ArrayList<>(rowType.getFieldNames());
      while (fieldNames.size() < expressions.size()) {
        fieldNames.add(null);
      }
      newRowType = RexUtil.createStructType(
          cluster.getTypeFactory(),
          expressions,
          fieldNames,
          SqlValidatorUtil.F_SUGGESTER
      );
    }

    return new DruidProject(
        cluster,
        cluster.traitSetOf(DruidLogicalConvention.instance()),
        input,
        expressions,
        newRowType
    );
  }
}
