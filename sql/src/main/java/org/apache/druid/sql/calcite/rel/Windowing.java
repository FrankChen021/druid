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

package org.apache.druid.sql.calcite.rel;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.util.mapping.Mappings;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.QueryException;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.NaivePartitioningOperatorFactory;
import org.apache.druid.query.operator.NaiveSortOperatorFactory;
import org.apache.druid.query.operator.OperatorFactory;
import org.apache.druid.query.operator.window.ComposingProcessor;
import org.apache.druid.query.operator.window.Processor;
import org.apache.druid.query.operator.window.WindowFrame;
import org.apache.druid.query.operator.window.WindowFramedAggregateProcessor;
import org.apache.druid.query.operator.window.WindowOperatorFactory;
import org.apache.druid.query.operator.window.ranking.WindowCumeDistProcessor;
import org.apache.druid.query.operator.window.ranking.WindowDenseRankProcessor;
import org.apache.druid.query.operator.window.ranking.WindowPercentileProcessor;
import org.apache.druid.query.operator.window.ranking.WindowRankProcessor;
import org.apache.druid.query.operator.window.ranking.WindowRowNumberProcessor;
import org.apache.druid.query.operator.window.value.WindowFirstProcessor;
import org.apache.druid.query.operator.window.value.WindowLastProcessor;
import org.apache.druid.query.operator.window.value.WindowOffsetProcessor;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.aggregation.Aggregation;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rule.GroupByRules;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.table.RowSignatures;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

/**
 * Maps onto a {@link org.apache.druid.query.operator.WindowOperatorQuery}.
 * <p>
 * Known sharp-edges/limitations:
 * 1. The support is not yet fully aware of the difference between RANGE and ROWS when evaluating peers. (Note: The
 * built-in functions are all implemented with the correctly defined semantics, so ranking functions that are
 * defined to use RANGE do the right thing)
 * 2. No nth function
 * 3. No finalization, meaning that aggregators like sketches that rely on finalization might return surprising results
 * 4. No big big test suite of loveliness
 */
public class Windowing
{
  @VisibleForTesting
  public static final ImmutableMap<String, ProcessorMaker> KNOWN_WINDOW_FNS = ImmutableMap
      .<String, ProcessorMaker>builder()
      .put("LAG", (agg) ->
          new WindowOffsetProcessor(agg.getColumn(0), agg.getOutputName(), -agg.getConstantInt(1, 1)))
      .put("LEAD", (agg) ->
          new WindowOffsetProcessor(agg.getColumn(0), agg.getOutputName(), agg.getConstantInt(1, 1)))
      .put("FIRST_VALUE", (agg) ->
          new WindowFirstProcessor(agg.getColumn(0), agg.getOutputName(), agg.getGroup().getWindowFrame()))
      .put("LAST_VALUE", (agg) ->
          new WindowLastProcessor(agg.getColumn(0), agg.getOutputName(), agg.getGroup().getWindowFrame()))
      .put("CUME_DIST", (agg) ->
          new WindowCumeDistProcessor(agg.getGroup().getOrderingColumNames(), agg.getOutputName()))
      .put("DENSE_RANK", (agg) ->
          new WindowDenseRankProcessor(agg.getGroup().getOrderingColumNames(), agg.getOutputName()))
      .put("NTILE", (agg) ->
          new WindowPercentileProcessor(agg.getOutputName(), agg.getConstantInt(0)))
      .put("PERCENT_RANK", (agg) ->
          new WindowRankProcessor(agg.getGroup().getOrderingColumNames(), agg.getOutputName(), true))
      .put("RANK", (agg) ->
          new WindowRankProcessor(agg.getGroup().getOrderingColumNames(), agg.getOutputName(), false))
      .put("ROW_NUMBER", (agg) ->
          new WindowRowNumberProcessor(agg.getOutputName()))
      .build();
  private final List<OperatorFactory> ops;

  @Nonnull
  public static Windowing fromCalciteStuff(
      final PartialDruidQuery partialQuery,
      final PlannerContext plannerContext,
      final RowSignature sourceRowSignature,
      final RexBuilder rexBuilder,
      final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    return fromCalciteStuff(
        Preconditions.checkNotNull(partialQuery.getWindow(), "window"),
        partialQuery.getSelectProject(),
        partialQuery.getWindowProject(),
        partialQuery.getScan().getTraitSet().getTrait(RelCollationTraitDef.INSTANCE),
        false,
        plannerContext,
        sourceRowSignature,
        rexBuilder,
        virtualColumnRegistry
    );
  }

  /**
   * Creates the operators of a {@link Window} for an engine that shuffles the rows before each partitioning operator.
   * A shuffle doesn't keep the order of the rows, so they are sorted again whenever the partition columns change.
   */
  @Nonnull
  public static Windowing forShuffledInput(
      final Window window,
      final PlannerContext plannerContext,
      final RowSignature sourceRowSignature,
      final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    return fromCalciteStuff(
        window,
        null,
        null,
        null,
        true,
        plannerContext,
        sourceRowSignature,
        window.getCluster().getRexBuilder(),
        virtualColumnRegistry
    );
  }

  private static Windowing fromCalciteStuff(
      final Window window,
      @Nullable final Project selectProject,
      @Nullable final Project windowProject,
      @Nullable final RelCollation inputCollation,
      final boolean partitioningLosesOrder,
      final PlannerContext plannerContext,
      final RowSignature sourceRowSignature,
      final RexBuilder rexBuilder,
      final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    final List<WindowComputationProcessor> windowGroupProcessors = new ArrayList<>();
    final List<String> windowOutputColumns = new ArrayList<>(sourceRowSignature.getColumnNames());

    final String outputNamePrefix = Calcites.findUnusedPrefixForDigits("w", sourceRowSignature.getColumnNames());
    int outputNameCounter = 0;

    for (Window.Group windowGroup : window.groups) {
      final WindowGroup group = new WindowGroup(window, windowGroup, sourceRowSignature);

      // Add aggregations.
      final List<AggregateCall> aggregateCalls = group.getAggregateCalls();

      final List<Processor> processors = new ArrayList<>();
      final List<AggregatorFactory> aggregations = new ArrayList<>();

      for (AggregateCall aggregateCall : aggregateCalls) {
        final String aggName = outputNamePrefix + outputNameCounter++;
        windowOutputColumns.add(aggName);

        ProcessorMaker maker = KNOWN_WINDOW_FNS.get(aggregateCall.getAggregation().getName());
        if (maker == null) {

          final Aggregation aggregation = GroupByRules.translateAggregateCall(
              plannerContext,
              sourceRowSignature,
              virtualColumnRegistry,
              rexBuilder,
              InputAccessor.buildFor(
                  window,
                  selectProject,
                  sourceRowSignature
              ),
              Collections.emptyList(),
              aggName,
              aggregateCall,
              false // Windowed aggregations finalize later when we write the computed value to result RAC
          );

          if (aggregation == null
              || aggregation.getPostAggregator() != null
              || aggregation.getAggregatorFactories().size() != 1) {
            plannerContext.setPlanningError("Aggregation [%s] is currently not supported for window functions", aggregateCall.getAggregation().getName());
            throw new CannotBuildQueryException(window, aggregateCall);
          }

          aggregations.add(Iterables.getOnlyElement(aggregation.getAggregatorFactories()));
        } else {
          processors.add(
              maker.make(
                  new WindowAggregate(
                      aggName,
                      aggregateCall,
                      sourceRowSignature,
                      plannerContext,
                      rexBuilder,
                      selectProject,
                      window.constants,
                      group
                  )
              )
          );
        }
      }

      if (!aggregations.isEmpty()) {
        processors.add(
            new WindowFramedAggregateProcessor(
                group.getWindowFrame(),
                aggregations.toArray(new AggregatorFactory[0])
            )
        );
      }

      if (processors.isEmpty()) {
        throw new ISE("No processors from Window[%s], why was this code called?", window);
      }

      windowGroupProcessors.add(new WindowComputationProcessor(group, new WindowOperatorFactory(
          processors.size() == 1 ?
          processors.get(0) : new ComposingProcessor(processors.toArray(new Processor[0]))
      )));
    }

    List<OperatorFactory> ops = computeWindowOperations(
        inputCollation,
        partitioningLosesOrder,
        sourceRowSignature,
        windowGroupProcessors
    );

    // Apply windowProject, if present.
    if (windowProject != null) {
      // We know windowProject is a mapping due to the isMapping() check in DruidRules.
      // check anyway as defensive programming.
      Preconditions.checkArgument(windowProject.isMapping());
      final Mappings.TargetMapping mapping = Preconditions.checkNotNull(
          Project.getPartialMapping(
              windowProject.getInput().getRowType().getFieldCount(),
              windowProject.getProjects()
          ),
          "mapping for windowProject[%s]",
          windowProject
      );

      final List<String> windowProjectOutputColumns = new ArrayList<>();
      for (int i = 0; i < mapping.size(); i++) {
        windowProjectOutputColumns.add(windowOutputColumns.get(mapping.getSourceOpt(i)));
      }

      return new Windowing(
          RowSignatures.fromRelDataType(windowProjectOutputColumns, windowProject.getRowType()),
          ops
      );
    } else {
      // No windowProject.
      return new Windowing(
          RowSignatures.fromRelDataType(windowOutputColumns, window.getRowType()),
          ops
      );
    }
  }

  /**
   * Returns the order in which the operators of a window return its rows.
   * The operators sort the rows whenever a group of the window needs another order, so this is the order of the last sort.
   * If no group needs a sort, the rows stay in the order of the input.
   *
   * This is only the order of the result if the engine has {@link EngineFeature#WINDOW_KEEPS_ORDER}.
   */
  public static RelCollation computeOutputCollation(final Window window, final RelCollation inputCollation)
  {
    // The operators need column names. Use the positions of the columns, because the result refers to these.
    final RowSignature.Builder signatureBuilder = RowSignature.builder();
    for (int i = 0; i < window.getInput().getRowType().getFieldCount(); i++) {
      signatureBuilder.add(String.valueOf(i), null);
    }
    final RowSignature signature = signatureBuilder.build();

    // What the window computes doesn't matter for the order.
    final List<WindowComputationProcessor> windowGroupProcessors = new ArrayList<>();
    for (final Window.Group group : window.groups) {
      windowGroupProcessors.add(new WindowComputationProcessor(new WindowGroup(window, group, signature), null));
    }

    RelCollation outputCollation = inputCollation;
    for (final OperatorFactory op : computeWindowOperations(inputCollation, false, signature, windowGroupProcessors)) {
      if (op instanceof NaiveSortOperatorFactory sort) {
        final List<RelFieldCollation> fieldCollations = new ArrayList<>();
        for (final ColumnWithDirection column : sort.getSortColumns()) {
          fieldCollations.add(
              new RelFieldCollation(
                  signature.indexOf(column.getColumn()),
                  column.getDirection() == ColumnWithDirection.Direction.ASC
                  ? RelFieldCollation.Direction.ASCENDING
                  : RelFieldCollation.Direction.DESCENDING
              )
          );
        }
        outputCollation = RelCollations.of(fieldCollations);
      }
    }
    return outputCollation;
  }

  /**
   * Computes the list of operators that are to be applied in an optimised order
   *
   * @param priorCollation         the order of the input rows, if there is one the operators may rely on
   * @param partitioningLosesOrder whether partitioning the rows by other columns loses the order they had before
   */
  private static List<OperatorFactory> computeWindowOperations(
      @Nullable final RelCollation priorCollation,
      final boolean partitioningLosesOrder,
      final RowSignature sourceRowSignature,
      List<WindowComputationProcessor> windowGroupProcessors
  )
  {
    final List<OperatorFactory> ops = new ArrayList<>();
    // Track prior partition columns and sort columns group-to-group, so we only insert sorts and repartitions if
    // we really need to.
    List<String> priorPartitionColumns = null;
    LinkedHashSet<ColumnWithDirection> priorSortColumns = new LinkedHashSet<>();

    if (priorCollation != null) {
      // Populate initial priorSortColumns using collation of the input to the window operation. Allows us to skip
      // the initial sort operator if the rows were already in the desired order.
      priorSortColumns = computeSortColumnsFromRelCollation(priorCollation, sourceRowSignature);
    }

    // sort the processors to optimise the order of window operators
    // currently we are moving the empty groups to the front
    windowGroupProcessors.sort(WindowComputationProcessor.MOVE_EMPTY_GROUPS_FIRST);

    for (WindowComputationProcessor windowComputationProcessor : windowGroupProcessors) {
      final WindowGroup group = windowComputationProcessor.getGroup();
      final LinkedHashSet<ColumnWithDirection> sortColumns = new LinkedHashSet<>();
      for (String partitionColumn : group.getPartitionColumns()) {
        sortColumns.add(ColumnWithDirection.ascending(partitionColumn));
      }
      sortColumns.addAll(group.getOrdering());

      final boolean partitioningMatches = group.getPartitionColumns().equals(priorPartitionColumns);
      if (partitioningLosesOrder && !partitioningMatches) {
        priorSortColumns = new LinkedHashSet<>();
      }

      // Add sorting and partitioning if needed.
      if (!sortMatches(priorSortColumns, sortColumns)) {
        // Sort order needs to change. Resort and repartition.
        ops.add(new NaiveSortOperatorFactory(new ArrayList<>(sortColumns)));
        ops.add(new NaivePartitioningOperatorFactory(group.getPartitionColumns()));
        priorSortColumns = sortColumns;
        priorPartitionColumns = group.getPartitionColumns();
      } else if (!partitioningMatches) {
        // Sort order doesn't need to change, but partitioning does. Only repartition.
        ops.add(new NaivePartitioningOperatorFactory(group.getPartitionColumns()));
        priorPartitionColumns = group.getPartitionColumns();
      }

      ops.add(windowComputationProcessor.getProcessorOperatorFactory());
    }

    return ops;
  }

  private static class WindowComputationProcessor
  {
    private final WindowGroup group;
    private final OperatorFactory processorOperatorFactory;

    public WindowComputationProcessor(WindowGroup group, OperatorFactory processorOperatorFactory)
    {
      this.group = group;
      this.processorOperatorFactory = processorOperatorFactory;
    }

    public WindowGroup getGroup()
    {
      return group;
    }

    public OperatorFactory getProcessorOperatorFactory()
    {
      return processorOperatorFactory;
    }

    /**
     * Comparator to move the empty windows to the front
     */
    public static final Comparator<WindowComputationProcessor> MOVE_EMPTY_GROUPS_FIRST = (o1, o2) -> {
      if (o1.getGroup().getPartitionColumns().isEmpty() && o2.getGroup().getPartitionColumns().isEmpty()) {
        return 0;
      }
      if (o1.getGroup().getPartitionColumns().isEmpty()) {
        return -1;
      }
      if (o2.getGroup().getPartitionColumns().isEmpty()) {
        return 1;
      }
      return 0;
    };

    @Override
    public boolean equals(Object o)
    {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      WindowComputationProcessor obj = (WindowComputationProcessor) o;
      return Objects.equals(group, obj.group) && Objects.equals(
          processorOperatorFactory,
          obj.processorOperatorFactory
      );
    }

    @Override
    public int hashCode()
    {
      return Objects.hash(group, processorOperatorFactory);
    }
  }

  private final RowSignature signature;

  public Windowing(
      final RowSignature signature,
      List<OperatorFactory> ops
  )
  {
    this.signature = signature;
    this.ops = ops;
  }

  public RowSignature getSignature()
  {
    return signature;
  }

  public List<OperatorFactory> getOperators()
  {
    return ops;
  }

  private interface ProcessorMaker
  {
    Processor make(WindowAggregate agg);
  }

  private static class WindowGroup
  {
    private final Window window;
    private final RowSignature sig;
    private final Window.Group group;

    public WindowGroup(Window window, Window.Group group, RowSignature sig)
    {
      this.window = window;
      this.sig = sig;
      this.group = group;
    }

    public ArrayList<String> getPartitionColumns()
    {
      final ArrayList<String> retVal = new ArrayList<>();
      for (int groupKey : group.keys) {
        retVal.add(sig.getColumnName(groupKey));
      }
      return retVal;
    }

    public ArrayList<ColumnWithDirection> getOrdering()
    {
      final List<RelFieldCollation> fields = group.orderKeys.getFieldCollations();
      ArrayList<ColumnWithDirection> retVal = new ArrayList<>(fields.size());
      for (RelFieldCollation field : fields) {
        final ColumnWithDirection.Direction direction;
        switch (field.direction) {
          case ASCENDING:
            direction = ColumnWithDirection.Direction.ASC;
            break;
          case DESCENDING:
            direction = ColumnWithDirection.Direction.DESC;
            break;
          default:
            throw new QueryException(
                QueryException.SQL_QUERY_UNSUPPORTED_ERROR_CODE,
                StringUtils.format("Cannot handle ordering with direction[%s]", field.direction),
                null,
                null
            );
        }
        retVal.add(new ColumnWithDirection(sig.getColumnName(field.getFieldIndex()), direction));
      }
      return retVal;
    }

    public ArrayList<String> getOrderingColumNames()
    {
      final ArrayList<ColumnWithDirection> ordering = getOrdering();
      final ArrayList<String> retVal = new ArrayList<>(ordering.size());
      for (ColumnWithDirection column : ordering) {
        retVal.add(column.getColumn());
      }
      return retVal;
    }

    public List<AggregateCall> getAggregateCalls()
    {
      return group.getAggregateCalls(window);
    }

    public WindowFrame getWindowFrame()
    {
      if (group.lowerBound.isUnbounded() && group.upperBound.isUnbounded()) {
        return WindowFrame.unbounded();
      }
      if (group.isRows) {
        return WindowFrame.rows(getBoundAsInteger(group.lowerBound), getBoundAsInteger(group.upperBound));
      } else {
        /* Right now we support GROUPS based framing in the native layer;
         * but the SQL layer doesn't accept that as of now.
         */
        return WindowFrame.groups(getBoundAsInteger(group.lowerBound), getBoundAsInteger(group.upperBound), getOrderingColumNames());
      }
    }

    private Integer getBoundAsInteger(RexWindowBound bound)
    {
      if (bound.isUnbounded()) {
        return null;
      }
      if (bound.isCurrentRow()) {
        return 0;
      }

      final int value = getConstant(((RexInputRef) bound.getOffset()).getIndex());
      return bound.isPreceding() ? -value : value;
    }

    private int getConstant(int refIndex)
    {
      return ((Number) window.constants.get(refIndex - sig.size()).getValue()).intValue();
    }
  }

  private static class WindowAggregate
  {
    private final String outputName;
    private final AggregateCall call;
    private final RowSignature sig;
    private final PlannerContext context;
    private final RexBuilder rexBuilder;
    private final Project project;
    private final List<RexLiteral> constants;
    private final WindowGroup group;

    private WindowAggregate(
        String outputName,
        AggregateCall call,
        RowSignature sig,
        PlannerContext context,
        RexBuilder rexBuilder,
        Project project,
        List<RexLiteral> constants,
        WindowGroup group
    )
    {
      this.outputName = outputName;
      this.call = call;
      this.sig = sig;
      this.context = context;
      this.rexBuilder = rexBuilder;
      this.project = project;
      this.constants = constants;
      this.group = group;

      if (project != null) {
        throw new ISE("Suddenly, the project[%s] is no longer null, the code might need to change.", project);
      }
    }

    public String getOutputName()
    {
      return outputName;
    }

    public WindowGroup getGroup()
    {
      return group;
    }

    public String getColumn(int argPosition)
    {
      final RexNode columnArgument =
          Expressions.fromFieldAccess(rexBuilder.getTypeFactory(), sig, project, call.getArgList().get(argPosition));
      final DruidExpression expression = Expressions.toDruidExpression(context, sig, columnArgument);
      if (expression == null) {
        throw new ISE("Couldn't get an expression from columnArgument[%s]", columnArgument);
      }
      return expression.getDirectColumn();
    }

    public RexLiteral getConstantArgument(int argPosition)
    {
      return constants.get(call.getArgList().get(argPosition) - sig.size());
    }

    public int getConstantInt(int argPosition)
    {
      return ((Number) getConstantArgument(argPosition).getValue()).intValue();
    }

    public int getConstantInt(int argPosition, int defaultValue)
    {
      if (argPosition >= call.getArgList().size()) {
        return defaultValue;
      }
      return getConstantInt(argPosition);
    }
  }

  /**
   * Return a list of {@link ColumnWithDirection} corresponding to a {@link RelCollation}.
   *
   * @param collation          collation
   * @param sourceRowSignature signature of the collated rows
   */
  private static LinkedHashSet<ColumnWithDirection> computeSortColumnsFromRelCollation(
      final RelCollation collation,
      final RowSignature sourceRowSignature
  )
  {
    final LinkedHashSet<ColumnWithDirection> retVal = new LinkedHashSet<>();

    for (RelFieldCollation fieldCollation : collation.getFieldCollations()) {
      final ColumnWithDirection.Direction direction;

      switch (fieldCollation.getDirection()) {
        case ASCENDING:
        case STRICTLY_ASCENDING:
          direction = ColumnWithDirection.Direction.ASC;
          break;

        case DESCENDING:
        case STRICTLY_DESCENDING:
          direction = ColumnWithDirection.Direction.DESC;
          break;

        default:
          // Not a useful direction. Return whatever we've come up with so far.
          return retVal;
      }

      final ColumnWithDirection columnWithDirection = new ColumnWithDirection(
          sourceRowSignature.getColumnName(fieldCollation.getFieldIndex()),
          direction
      );

      retVal.add(columnWithDirection);
    }

    return retVal;
  }

  /**
   * Whether currentSort is a prefix of priorSort. (i.e., whether data sorted by priorSort is *also* sorted
   * by currentSort.)
   */
  private static boolean sortMatches(
      final Iterable<ColumnWithDirection> priorSort,
      final Iterable<ColumnWithDirection> currentSort
  )
  {
    final Iterator<ColumnWithDirection> priorIterator = priorSort.iterator();

    for (ColumnWithDirection columnWithDirection : currentSort) {
      if (!priorIterator.hasNext() || !columnWithDirection.equals(priorIterator.next())) {
        return false;
      }
    }

    return true;
  }
}
