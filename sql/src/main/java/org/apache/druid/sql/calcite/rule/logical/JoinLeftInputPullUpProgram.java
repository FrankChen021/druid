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
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptLattice;
import org.apache.calcite.plan.RelOptMaterialization;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTraitSet;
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
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.rules.FilterMergeRule;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.join.filter.JoinFilterAnalyzer;
import org.apache.druid.sql.calcite.expression.builtin.CastOperatorConversion;
import org.apache.druid.sql.calcite.expression.builtin.MultiValueStringOperatorConversions;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.QueryMaker;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * Moves the filters and projections of a join's left input above the join.
 * <p>
 * The left input of a {@link JoinDataSource} is a datasource, such as a table or another join. It can't have a filter or computed columns.
 * So {@link DruidQueryGenerator} makes a subquery of an input that has them, and the Broker reads all its rows into memory before it can join them.
 * Above the join, the filters and projections are a part of the query that reads the join. Then the data servers can read the table and join it.
 * They still filter the table before they join it, see {@link JoinFilterAnalyzer}.
 * <p>
 * Some left inputs still need a subquery:
 * <ul>
 * <li>
 * RIGHT and FULL joins also return rows without a match in the left input, and a filter above the join would remove them.
 * </li>
 * <li>
 * Expressions on the left columns of a RIGHT or FULL join run before the join, so they are NULL in the rows without a match.
 * The subquery makes the expressions above it run after the join.
 * </li>
 * <li>
 * The native engine can sort the rows of a table only by time. Other sorts need the rows of a subquery.
 * </li>
 * <li>
 * Filters, GROUP BY and most aggregations ignore the cast of a column and read the column itself, see {@link CastOperatorConversion}.
 * If they read a column that the left input casts to another type, the subquery converts the values before.
 * It's the same if a query casts such a column again, or reads it with MV_FILTER_ONLY or a similar function.
 * </li>
 * <li>
 * A row with several values can only match if the engine replaces an INNER join by a filter, and it only does this for columns.
 * So if the left input computes a join key with MV_FILTER_ONLY or a similar function, the subquery keeps this key a column.
 * </li>
 * <li>
 * If an UNNEST reads the rows of another one, their columns can get the same name.
 * The subquery drops the column of the lower one before the upper one adds its own.
 * </li>
 * <li>
 * An INNER join drops the columns of its right input if the query itself reads none of them, even if an UNNEST above the join needs them.
 * If there is such an UNNEST, the subquery keeps an INNER join in the left input out of its datasource.
 * </li>
 * <li>
 * An MSQ task runs a join and the UNNEST above it in one stage. With a filter between them, the UNNEST needs a stage of its own.
 * This saves no stage, and later stages read a multi-value column of the right input as one string.
 * </li>
 * </ul>
 * The other joins in the datasource of a RIGHT join, a FULL join or a sort stay as they are, too:
 * moving a filter above them wouldn't save the subquery, it would only make the subquery read all their tables instead of the first one.
 */
public class JoinLeftInputPullUpProgram implements Program
{
  /**
   * Combines filters without simplifying them, and keeps filters that are always false.
   * If two filters contradict each other, Calcite would replace them by an empty table, and the rules that run after this program can't convert it.
   */
  private static final RelBuilderFactory REL_BUILDER =
      (cluster, schema) -> new RelBuilder(Contexts.of(RelBuilder.Config.DEFAULT.withSimplify(false)), cluster, schema)
      {
        @Override
        public RelBuilder empty()
        {
          return push(LogicalFilter.create(build(), getRexBuilder().makeLiteral(false)));
        }
      };

  private static final List<SqlOperator> MULTI_VALUE_FILTERS = List.of(
      new MultiValueStringOperatorConversions.FilterOnly().calciteOperator(),
      new MultiValueStringOperatorConversions.FilterNone().calciteOperator(),
      new MultiValueStringOperatorConversions.RegexFilter().calciteOperator(),
      new MultiValueStringOperatorConversions.PrefixFilter().calciteOperator()
  );

  private final PlannerContext plannerContext;

  public JoinLeftInputPullUpProgram(final PlannerContext plannerContext)
  {
    this.plannerContext = plannerContext;
  }

  /**
   * Creates the rule that merges the filters that this program moved above a join with the filters that were already there.
   * <p>
   * Filters above a RIGHT or FULL join stay in separate queries. The native engine checks filters on left columns before the join,
   * so the rows without a match skip all such filters of the query that reads the join. Only the next query checks these rows, too.
   * <p>
   * A filter above a HAVING also keeps its own query. If a join compares a FLOAT with a DOUBLE, this query can return the value with both types,
   * but the query with the GROUP BY can't.
   */
  public RelOptRule filterMergeRule()
  {
    return FilterMergeRule.Config.DEFAULT
        .withRelBuilderFactory(REL_BUILDER)
        .withOperandSupplier(
            upper -> upper.operand(Filter.class).oneInput(
                lower -> lower.operand(Filter.class).oneInput(
                    input -> input.operand(Join.class).predicate(join -> !readsRightOrFullJoin(join)).anyInputs()
                )
            )
        )
        .toRule();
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
    return visit(rel);
  }

  /**
   * Handles all joins in a rel and its inputs.
   */
  private RelNode visit(final RelNode rel)
  {
    if (ignoresCastOfLeftColumn(rel)) {
      return visitInputs(rel, this::visitFilteredDataSource);
    }
    if (rel instanceof Join join && isBroadcastJoin(join)) {
      return isInnerOrLeftJoin(join)
             ? pullUp((Join) visitInputs(join, this::visit))
             : visitInputs(join, this::visitDataSource);
    } else if (rel instanceof Unnest) {
      return visitInputs(rel, this::visitInputOfUnnest);
    } else if (rel instanceof Sort sort && !canSortTable(sort)) {
      return visitInputs(sort, this::visitFilteredDataSource);
    }
    return visitInputs(rel, this::visit);
  }

  /**
   * Handles the input of an UNNEST. Its joins keep the subqueries that hide an INNER join, and all subqueries in MSQ tasks.
   */
  private RelNode visitInputOfUnnest(final RelNode rel)
  {
    if (!NativeSqlEngine.NAME.equals(plannerContext.getEngine().name()) || ignoresCastOfLeftColumn(rel)) {
      return visitFilteredDataSource(rel);
    }
    if (rel instanceof Join join && isBroadcastJoin(join) && isInnerOrLeftJoin(join)) {
      final Set<JoinRelType> innerJoin = Set.of(JoinRelType.INNER);
      final boolean hidesInnerJoin = !readsJoin(join.getLeft(), innerJoin)
                                     && readsJoin(skipFiltersAndProjections(join.getLeft()), innerJoin);
      return hidesInnerJoin
             ? visitInputs(join, this::visit)
             : pullUp((Join) visitInputs(join, this::visitInputOfUnnest));
    }
    return isFilterOrProjection(rel) ? visitInputs(rel, this::visitInputOfUnnest) : visit(rel);
  }

  /**
   * Handles a datasource whose joins keep the subqueries of their left inputs.
   */
  private RelNode visitDataSource(final RelNode rel)
  {
    if (!isPartOfDataSource(rel)) {
      return visit(rel);
    }
    return visitInputs(rel, rel instanceof Unnest ? this::visitFilteredDataSource : this::visitDataSource);
  }

  /**
   * Same as {@link #visitDataSource}, for a parent that needs no subquery for filters and projections on top of the datasource.
   */
  private RelNode visitFilteredDataSource(final RelNode rel)
  {
    return isFilterOrProjection(rel) ? visitInputs(rel, this::visitFilteredDataSource) : visitDataSource(rel);
  }

  /**
   * Handles the inputs of a rel. Only the first one can be a part of the same datasource, the others are queries of their own.
   */
  private RelNode visitInputs(final RelNode rel, final UnaryOperator<RelNode> visitFirstInput)
  {
    final List<RelNode> newInputs = new ArrayList<>();
    for (final RelNode input : rel.getInputs()) {
      newInputs.add(newInputs.isEmpty() ? visitFirstInput.apply(input) : visit(input));
    }
    return newInputs.equals(rel.getInputs()) ? rel : rel.copy(rel.getTraitSet(), newInputs);
  }

  private RelNode pullUp(final Join join)
  {
    final RelBuilder relBuilder = REL_BUILDER.create(join.getCluster(), null);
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

    if (!needsSubquery(source, !filters.isEmpty(), hasComputedFields)
        || readsRightOrFullJoin(source)
        || readsUnnest(source)) {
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
    if (filtersMultiValueString(condition)) {
      return join;
    }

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
    // The builder replaces comparisons with NULL, too, but only if they are filters of their own.
    relBuilder.filter(RexUtil.flattenAnd(filters));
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

  /**
   * Whether a rel can have a column of an UNNEST. A subquery doesn't rename its columns, except for one with a GROUP BY.
   */
  private static boolean readsUnnest(final RelNode rel)
  {
    return rel instanceof Unnest
           || (!(rel instanceof Aggregate) && !rel.getInputs().isEmpty() && readsUnnest(rel.getInput(0)));
  }

  private boolean readsRightOrFullJoin(final RelNode rel)
  {
    return readsJoin(rel, Set.of(JoinRelType.RIGHT, JoinRelType.FULL));
  }

  /**
   * Whether the datasource that a rel stands for contains a join of one of these types, outside of its subqueries.
   */
  private boolean readsJoin(final RelNode rel, final Set<JoinRelType> joinTypes)
  {
    return isPartOfDataSource(rel)
           && ((rel instanceof Join join && joinTypes.contains(join.getJoinType()))
               || readsJoin(rel.getInput(0).stripped(), joinTypes));
  }

  /**
   * Whether a rel is a part of the datasource that its parent reads, and adds to the datasource of its own first input.
   * Anything else, such as a GROUP BY, is a table or a query. A query can take filters and projections.
   */
  private boolean isPartOfDataSource(final RelNode rel)
  {
    return (rel instanceof Join join && isBroadcastJoin(join))
           || rel instanceof Unnest
           || (rel instanceof Project project && project.isMapping());
  }

  /**
   * Whether the engine can sort the rows of a table, or of joins that read it directly, without a subquery.
   */
  private boolean canSortTable(final Sort sort)
  {
    final List<RelFieldCollation> fields = sort.getCollation().getFieldCollations();
    return fields.isEmpty()
           || plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME)
           || (fields.size() == 1 && isTimeColumn(sort.getInput(), fields.get(0).getFieldIndex()));
  }

  /**
   * Whether a field is the time column of the leftmost table or union of tables.
   */
  private static boolean isTimeColumn(final RelNode rel, final int field)
  {
    if (rel instanceof Filter filter) {
      return isTimeColumn(filter.getInput(), field);
    } else if (rel instanceof Project project) {
      return project.getProjects().get(field) instanceof RexInputRef ref && isTimeColumn(project.getInput(), ref.getIndex());
    } else if (rel instanceof Join || rel instanceof Unnest) {
      // The fields of the first input come first.
      return field < rel.getInput(0).getRowType().getFieldCount() && isTimeColumn(rel.getInput(0), field);
    } else if (rel instanceof Union) {
      return rel.getInputs().stream().allMatch(input -> isTimeColumn(input, field));
    }
    return rel instanceof TableScan
           && ColumnHolder.TIME_COLUMN_NAME.equals(rel.getRowType().getFieldNames().get(field));
  }

  /**
   * Whether a rel reads a column that the left input of a join below it casts to another type, and would ignore this cast without a subquery.
   */
  private static boolean ignoresCastOfLeftColumn(final RelNode rel)
  {
    final ImmutableBitSet fields = switch (rel) {
      case Filter filter -> RelOptUtil.InputFinder.bits(filter.getCondition());
      case Aggregate aggregate -> ImmutableBitSet.of(RelOptUtil.getAllFields(aggregate));
      // Other expressions compute the cast.
      case Project project -> RelOptUtil.InputFinder.bits(
          project.getProjects().stream().filter(node -> castsColumn(node) || filtersMultiValueString(node)).toList(),
          null
      );
      default -> ImmutableBitSet.of();
    };
    return !fields.isEmpty() && readsCastOfLeftColumn(rel.getInput(0), fields, false);
  }

  /**
   * Whether one of these fields, or an expression that reads it, comes from such a cast.
   *
   * @param isLeftInput whether the rel is a part of a join's left input
   */
  private static boolean readsCastOfLeftColumn(final RelNode rel, final ImmutableBitSet fields, final boolean isLeftInput)
  {
    if (rel instanceof Filter) {
      return readsCastOfLeftColumn(rel.getInput(0), fields, isLeftInput);
    } else if (rel instanceof Join || rel instanceof Unnest) {
      // The fields of the first input come first.
      return readsCastOfLeftColumn(rel.getInput(0), fields, isLeftInput || rel instanceof Join);
    } else if (rel instanceof Project project) {
      final List<RexNode> expressions = fields.intersect(ImmutableBitSet.range(project.getProjects().size()))
                                              .toList()
                                              .stream()
                                              .map(project.getProjects()::get)
                                              .toList();
      return (isLeftInput && expressions.stream().anyMatch(JoinLeftInputPullUpProgram::castsColumn))
             || readsCastOfLeftColumn(project.getInput(), RelOptUtil.InputFinder.bits(expressions, null), isLeftInput);
    }
    return false;
  }

  /**
   * Whether an expression is a column that is cast to another type.
   */
  private static boolean castsColumn(final RexNode expression)
  {
    if (!expression.isA(SqlKind.CAST)) {
      return false;
    }
    final RexNode operand = ((RexCall) expression).getOperands().get(0);
    return castsColumn(operand)
           || (RexUtil.removeCast(operand) instanceof RexInputRef
               && !Objects.equals(
                   Calcites.getValueTypeForRelDataTypeFull(expression.getType()),
                   Calcites.getValueTypeForRelDataTypeFull(operand.getType())
               ));
  }

  /**
   * Whether an expression contains MV_FILTER_ONLY or a similar function.
   */
  private static boolean filtersMultiValueString(final RexNode expression)
  {
    return MULTI_VALUE_FILTERS.stream().anyMatch(operator -> RexUtil.findOperatorCall(operator, expression) != null);
  }

  private boolean isBroadcastJoin(final Join join)
  {
    return !QueryUtils.getJoinAlgorithm(join, plannerContext).requiresSubquery();
  }

  private static boolean isInnerOrLeftJoin(final Join join)
  {
    return join.getJoinType() == JoinRelType.INNER || join.getJoinType() == JoinRelType.LEFT;
  }

  /**
   * Whether a rel is a part of the query that reads its input. Window functions need a query of their own.
   */
  private static boolean isFilterOrProjection(final RelNode rel)
  {
    return rel instanceof Filter || (rel instanceof Project project && !project.containsOver());
  }

  private static RelNode skipFiltersAndProjections(final RelNode rel)
  {
    return isFilterOrProjection(rel) ? skipFiltersAndProjections(rel.getInput(0)) : rel;
  }
}
