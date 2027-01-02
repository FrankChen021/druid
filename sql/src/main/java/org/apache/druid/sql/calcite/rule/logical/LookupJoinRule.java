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
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.common.guava.SettableSupplier;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.extraction.MapLookupExtractor;
import org.apache.druid.query.lookup.ImmutableLookupMap;
import org.apache.druid.query.lookup.LookupExtractor;
import org.apache.druid.segment.join.lookup.LookupColumnSelectorFactory;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.QueryUtils;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.QueryMaker;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.immutables.value.Value;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Changes joins so that a broadcast join can read a lookup directly.
 * Such a join only finds entries by their key, and it can't filter them or compute columns from them.
 * <ul>
 * <li>Conditions of an inner join on the value column become a filter above the join,
 * such as {@code l.v = t.y} in {@code t JOIN lookup.l ON l.k = t.x AND l.v = t.y}.
 * Often, such a condition comes from the WHERE clause, because other rules move filters into the join.</li>
 * <li>Filters and computed columns of the lookup also move above the join, if a subquery may not be able to return all entries that pass the filters.
 * Otherwise, they stay in the subquery: if a filter only keeps a few entries, the join needs only a few rows of the left table.</li>
 * </ul>
 * Without a condition on the key, nothing changes.
 * The join would combine each row with all entries of the lookup, and that's too slow for a large lookup.
 */
@Value.Enclosing
public class LookupJoinRule extends RelRule<LookupJoinRule.Config>
{
  /**
   * The most entries of a lookup that a subquery may return.
   * This is the default of {@code druid.server.http.maxSubqueryRows}. The planner doesn't know the configuration of the Broker.
   */
  private static final int MAX_SUBQUERY_ROWS = 100_000;

  private final PlannerContext plannerContext;

  public LookupJoinRule(final PlannerContext plannerContext)
  {
    this(ImmutableLookupJoinRule.Config.builder().plannerContext(plannerContext).build());
  }

  protected LookupJoinRule(final Config config)
  {
    super(config);
    this.plannerContext = config.plannerContext();
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    // Sort-merge joins read the lookup in a subquery. Native queries don't have them, and ignore a hint that asks for one.
    final Join join = call.rel(0);
    return NativeSqlEngine.NAME.equals(plannerContext.getEngine().name())
           || !QueryUtils.getJoinAlgorithm(join, plannerContext).requiresSubquery();
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Join join = call.rel(0);
    final LookupInput lookup = LookupInput.create(join.getRight());
    if (lookup == null) {
      return;
    }

    // The columns of the lookup follow those of the left input.
    final int leftFieldCount = join.getLeft().getRowType().getFieldCount();
    final int key = leftFieldCount + lookup.scan().getRowType().getFieldNames().indexOf(LookupColumnSelectorFactory.KEY_COLUMN);
    final int value = leftFieldCount + lookup.scan().getRowType().getFieldNames().indexOf(LookupColumnSelectorFactory.VALUE_COLUMN);
    final List<RexNode> lookupColumns = RexUtil.shift(lookup.columns(), leftFieldCount);
    final List<RexNode> joinConditions = new ArrayList<>();
    final List<RexNode> otherConditions = new ArrayList<>();
    boolean hasKeyCondition = false;
    for (final RexNode condition : RelOptUtil.conjunctions(replaceColumns(join.getCondition(), leftFieldCount, lookupColumns))) {
      final ImmutableBitSet fields = RelOptUtil.InputFinder.bits(condition);
      if (DruidJoinRule.isSupportedPredicate(join, join.getJoinType(), condition) && !fields.get(value)) {
        joinConditions.add(condition);
        hasKeyCondition |= fields.get(key);
      } else {
        otherConditions.add(condition);
      }
    }

    // Filters above an outer join must not remove its rows without a match.
    // So its conditions can't become filters, and neither can those of a lookup whose columns are NULL in such rows.
    final boolean canFilterAboveJoin = (otherConditions.isEmpty() || join.getJoinType() == JoinRelType.INNER)
                                       && (lookup.filters().isEmpty() || !join.getJoinType().generatesNullsOnRight());
    // Dart runs the logical plan itself, and a stage reads the lookup if the join also uses its value.
    final boolean needsSubquery =
        lookup.needsSubquery()
        || (!otherConditions.isEmpty() && plannerContext.getQueryMaker() instanceof QueryMaker.FromDruidLogical);
    if (!hasKeyCondition
        || !canFilterAboveJoin
        || (needsSubquery ? fitsIntoSubquery(lookup) : otherConditions.isEmpty())) {
      return;
    }

    final RelBuilder relBuilder = call.builder();
    relBuilder.push(
        join.copy(
            join.getTraitSet(),
            relBuilder.and(joinConditions),
            join.getLeft(),
            lookup.scan(),
            join.getJoinType(),
            join.isSemiJoinDone()
        )
    );
    relBuilder.filter(Iterables.concat(RexUtil.shift(lookup.filters(), leftFieldCount), otherConditions));

    final List<RexNode> columns = new ArrayList<>(relBuilder.fields().subList(0, leftFieldCount));
    for (final RexNode column : lookupColumns) {
      columns.add(
          column instanceof RexInputRef || !join.getJoinType().generatesNullsOnRight()
          ? column
          // Rows without a match have NULL in all columns of the lookup, but COALESCE(l.v, 'x') would return a value for them.
          : relBuilder.call(
              SqlStdOperatorTable.CASE,
              relBuilder.isNotNull(relBuilder.field(key)),
              column,
              relBuilder.getRexBuilder().makeNullLiteral(column.getType())
          )
      );
    }
    call.transformTo(relBuilder.project(columns).convert(join.getRowType(), false).build());
  }

  /**
   * Whether a subquery can return all entries of a lookup that pass its filters.
   * The planner only knows this if the entries are in memory.
   * Other lookups may have to load all of them from a database first, or they can't return them at all.
   */
  private boolean fitsIntoSubquery(final LookupInput input)
  {
    final LookupExtractor lookup = plannerContext.getLookup(input.name());
    if (lookup instanceof MapLookupExtractor || lookup instanceof ImmutableLookupMap.ImmutableLookupExtractor) {
      final Set<Map.Entry<String, String>> entries = lookup.asMap().entrySet();
      // Small lookups fit in any case, so the filters only matter for the others.
      return !exceedsSubqueryLimit(entries.iterator())
             || !exceedsSubqueryLimit(filterEntries(input, entries.iterator()));
    }
    return false;
  }

  private boolean exceedsSubqueryLimit(final Iterator<?> entries)
  {
    final int maxRows = plannerContext.queryContext().getMaxSubqueryRows(MAX_SUBQUERY_ROWS);
    // This doesn't use the size of the map, because some maps have to read all their entries to count them.
    Iterators.advance(entries, maxRows < 0 ? MAX_SUBQUERY_ROWS : Math.min(maxRows, MAX_SUBQUERY_ROWS));
    return entries.hasNext();
  }

  /**
   * Returns the entries that pass the filters, or all entries if the planner can't evaluate the filters.
   */
  private Iterator<Map.Entry<String, String>> filterEntries(
      final LookupInput input,
      final Iterator<Map.Entry<String, String>> entries
  )
  {
    final DruidExpression filter = Expressions.toDruidExpression(
        plannerContext,
        input.scan().getTable().unwrap(DruidTable.class).getRowSignature(),
        RexUtil.composeConjunction(input.scan().getCluster().getRexBuilder(), input.filters())
    );
    if (filter == null) {
      return entries;
    }

    final Expr expression = plannerContext.parseExpression(filter.getExpression());
    final SettableSupplier<Map.Entry<String, String>> currentEntry = new SettableSupplier<>();
    final Expr.ObjectBinding columns = InputBindings.forInputSuppliers(
        Map.of(
            LookupColumnSelectorFactory.KEY_COLUMN,
            InputBindings.inputSupplier(ExpressionType.STRING, () -> currentEntry.get().getKey()),
            LookupColumnSelectorFactory.VALUE_COLUMN,
            InputBindings.inputSupplier(ExpressionType.STRING, () -> currentEntry.get().getValue())
        )
    );
    return Iterators.filter(
        entries,
        entry -> {
          currentEntry.set(entry);
          return expression.eval(columns).asBoolean();
        }
    );
  }

  /**
   * Replaces the columns of an expression, starting with the column {@code offset}.
   */
  private static RexNode replaceColumns(final RexNode expression, final int offset, final List<RexNode> columns)
  {
    return expression.accept(
        new RexShuttle()
        {
          @Override
          public RexNode visitInputRef(final RexInputRef ref)
          {
            return ref.getIndex() < offset ? ref : columns.get(ref.getIndex() - offset);
          }
        }
    );
  }

  /**
   * An input that reads a lookup, possibly with filters and projections above it.
   *
   * @param scan    the scan of the lookup
   * @param name    the name of the lookup
   * @param columns the columns of the input, as expressions over the columns of the lookup
   * @param filters the filters of the input, as expressions over the columns of the lookup
   */
  private record LookupInput(TableScan scan, String name, List<RexNode> columns, List<RexNode> filters)
  {
    /**
     * Returns null if the input reads something else, or if it does more than filtering and computing columns.
     */
    @Nullable
    private static LookupInput create(final RelNode input)
    {
      final RelNode rel = input.stripped();
      if (rel instanceof Project project && !project.containsOver()) {
        final LookupInput lookup = create(project.getInput());
        return lookup == null
               ? null
               : new LookupInput(lookup.scan, lookup.name, lookup.translate(project.getProjects()), lookup.filters);
      } else if (rel instanceof Filter filter) {
        final LookupInput lookup = create(filter.getInput());
        return lookup == null
               ? null
               : new LookupInput(
                   lookup.scan,
                   lookup.name,
                   lookup.columns,
                   ImmutableList.copyOf(Iterables.concat(lookup.filters, lookup.translate(List.of(filter.getCondition()))))
               );
      } else if (rel instanceof TableScan scan) {
        final DruidTable table = scan.getTable().unwrap(DruidTable.class);
        return table != null && table.getDataSource() instanceof LookupDataSource lookup
               ? new LookupInput(
                   scan,
                   lookup.getLookupName(),
                   List.copyOf(scan.getCluster().getRexBuilder().identityProjects(scan.getRowType())),
                   List.of()
               )
               : null;
      } else {
        return null;
      }
    }

    /**
     * Whether a join can't read this input directly from the lookup.
     */
    private boolean needsSubquery()
    {
      return !filters.isEmpty() || !columns.stream().allMatch(column -> column instanceof RexInputRef);
    }

    /**
     * Translates expressions over the columns of this input into expressions over the columns of the lookup.
     */
    private List<RexNode> translate(final List<RexNode> expressions)
    {
      return expressions.stream().map(expression -> replaceColumns(expression, 0, columns)).toList();
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    PlannerContext plannerContext();

    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b0 -> b0.operand(LogicalJoin.class).anyInputs();
    }

    @Override
    default LookupJoinRule toRule()
    {
      return new LookupJoinRule(this);
    }
  }
}
