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

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptLattice;
import org.apache.calcite.plan.RelOptMaterialization;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.RelBuilder;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.join.filter.JoinFilterAnalyzer;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator;
import org.apache.druid.sql.calcite.run.QueryMaker;

import java.util.ArrayList;
import java.util.List;

/**
 * Moves the filters and projections of a join's left input above the join.
 * <p>
 * The left input of a {@link JoinDataSource} is a datasource, such as a table or another join. It can't have a filter or computed columns.
 * So {@link DruidQueryGenerator} makes a subquery of an input that has them, and the Broker reads all its rows into memory before it can join them.
 * Above the join, the filters and projections are a part of the query that reads the join. Then the data servers can read the table and join it.
 * They still filter the table before they join it, see {@link JoinFilterAnalyzer}.
 * <p>
 * RIGHT and FULL joins also return rows without a match in the left input, and a filter above the join would remove them.
 * So their left input still needs a subquery. If this input contains other joins, they stay as they are:
 * moving a filter above them wouldn't save the subquery, it would only make the subquery read all their tables instead of the first one.
 */
public class JoinLeftInputPullUpProgram implements Program
{
  private final PlannerContext plannerContext;

  public JoinLeftInputPullUpProgram(final PlannerContext plannerContext)
  {
    this.plannerContext = plannerContext;
  }

  @Override
  public RelNode run(
      final RelOptPlanner planner,
      final RelNode rel,
      final RelTraitSet requiredOutputTraits,
      final List<RelOptMaterialization> materializations,
      final List<RelOptLattice> lattices
  )
  {
    if (plannerContext.getQueryMaker() instanceof QueryMaker.FromDruidLogical) {
      // Dart runs the logical plan itself, with a stage that filters and projects the left input.
      return rel;
    }
    return visit(rel, false);
  }

  /**
   * Handles all joins in a rel and its inputs.
   *
   * @param inLeftInputOfOuterJoin whether the rel is a part of the datasource on the left side of a RIGHT or FULL join
   */
  private RelNode visit(final RelNode rel, final boolean inLeftInputOfOuterJoin)
  {
    final boolean firstInputInLeftInputOfOuterJoin;
    if (rel instanceof Join join) {
      firstInputInLeftInputOfOuterJoin = isBroadcastJoin(join) && (inLeftInputOfOuterJoin || !isInnerOrLeftJoin(join));
    } else {
      // A selection of columns is a part of the datasource. Anything else, such as a GROUP BY, is a query that can take filters and projections.
      firstInputInLeftInputOfOuterJoin = inLeftInputOfOuterJoin && rel instanceof Project project && project.isMapping();
    }

    final List<RelNode> newInputs = new ArrayList<>();
    for (final RelNode input : rel.getInputs()) {
      newInputs.add(visit(input, newInputs.isEmpty() && firstInputInLeftInputOfOuterJoin));
    }
    final RelNode newRel = newInputs.equals(rel.getInputs()) ? rel : rel.copy(rel.getTraitSet(), newInputs);

    if (newRel instanceof Join join && isInnerOrLeftJoin(join) && isBroadcastJoin(join) && !inLeftInputOfOuterJoin) {
      return pullUp(join);
    }
    return newRel;
  }

  private RelNode pullUp(final Join join)
  {
    final RelBuilder relBuilder = RelFactories.LOGICAL_BUILDER.create(join.getCluster(), null);
    final RexBuilder rexBuilder = relBuilder.getRexBuilder();
    final int bloat = plannerContext.queryContext().getOrDefault(QueryContextParameters.SQL_PLANNER_BLOAT);

    // Go down to the input that isn't a filter or projection, and express their fields and conditions by its fields.
    RelNode source = join.getLeft();
    List<RexNode> fields = rexBuilder.identityProjects(source.getRowType());
    List<RexNode> filters = List.of();
    boolean hasComputedFields = false;
    while (true) {
      if (source instanceof Filter filter) {
        filters = ImmutableList.<RexNode>builder().add(filter.getCondition()).addAll(filters).build();
      } else if (source instanceof Project project && !project.containsOver()) {
        fields = RelOptUtil.pushPastProjectUnlessBloat(fields, project, bloat);
        filters = RelOptUtil.pushPastProjectUnlessBloat(filters, project, bloat);
        if (fields == null || filters == null) {
          return join;
        }
        hasComputedFields |= !project.isMapping();
      } else {
        break;
      }
      source = source.getInput(0);
    }

    if (!needsSubquery(source, !filters.isEmpty(), hasComputedFields)) {
      return join;
    }

    final List<RexNode> leftFields = fields;
    final int offset = source.getRowType().getFieldCount() - leftFields.size();
    final RexShuttle toNewFields = new RexShuttle()
    {
      @Override
      public RexNode visitInputRef(final RexInputRef ref)
      {
        return ref.getIndex() < leftFields.size()
               ? leftFields.get(ref.getIndex())
               : new RexInputRef(ref.getIndex() + offset, ref.getType());
      }
    };

    // A field can be the constant NULL, and Calcite doesn't allow comparisons with it.
    final RexNode condition = RexUtil.composeConjunction(
        rexBuilder,
        toNewFields.visitList(RelOptUtil.conjunctions(join.getCondition()))
                   .stream()
                   .map(node -> RexSimplify.simplifyComparisonWithNull(node, rexBuilder))
                   .toList()
    );

    relBuilder.push(
        join.copy(
            join.getTraitSet(),
            condition,
            source,
            join.getRight(),
            join.getJoinType(),
            join.isSemiJoinDone()
        )
    );
    relBuilder.filter(filters);
    relBuilder.project(
        toNewFields.visitList(rexBuilder.identityProjects(join.getRowType())),
        join.getRowType().getFieldNames()
    );
    return relBuilder.build();
  }

  /**
   * Whether filters or computed fields on top of a rel need a subquery of their own.
   */
  private boolean needsSubquery(final RelNode source, final boolean hasFilters, final boolean hasComputedFields)
  {
    if (source instanceof Aggregate) {
      // The query with the GROUP BY filters its groups and computes the fields.
      return false;
    } else if (source instanceof Sort) {
      // The query with the LIMIT computes the fields, but it can only filter before the limit.
      return hasFilters;
    } else if (source instanceof Join join && !isBroadcastJoin(join)) {
      // The subquery keeps the algorithm of this join. Without it, the MSQ engine runs both joins as broadcast joins.
      return false;
    }
    return hasFilters || hasComputedFields;
  }

  private boolean isBroadcastJoin(final Join join)
  {
    return !QueryUtils.getJoinAlgorithm(join, plannerContext).requiresSubquery();
  }

  private static boolean isInnerOrLeftJoin(final Join join)
  {
    return join.getJoinType() == JoinRelType.INNER || join.getJoinType() == JoinRelType.LEFT;
  }
}
