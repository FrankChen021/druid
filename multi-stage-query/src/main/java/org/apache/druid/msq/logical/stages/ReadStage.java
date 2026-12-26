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

package org.apache.druid.msq.logical.stages;

import com.google.common.collect.Lists;
import org.apache.druid.error.DruidException;
import org.apache.druid.msq.exec.StageProcessor;
import org.apache.druid.msq.input.InputSpec;
import org.apache.druid.msq.input.inline.InlineInputSpec;
import org.apache.druid.msq.input.lookup.LookupInputSpec;
import org.apache.druid.msq.input.table.TableInputSpec;
import org.apache.druid.msq.logical.LogicalInputSpec;
import org.apache.druid.msq.logical.StageMaker;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.RestrictedDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.policy.Policy;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator.DruidNodeStack;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer.SourceDesc;
import org.apache.druid.sql.calcite.rel.DruidQuery;
import org.apache.druid.sql.calcite.rel.VirtualColumnRegistry;
import org.apache.druid.sql.calcite.rel.logical.DruidAggregate;
import org.apache.druid.sql.calcite.rel.logical.DruidFilter;
import org.apache.druid.sql.calcite.rel.logical.DruidJoin;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalNode;
import org.apache.druid.sql.calcite.rel.logical.DruidProject;
import org.apache.druid.sql.calcite.rel.logical.DruidTableScan;
import org.apache.druid.sql.calcite.rel.logical.DruidValues;
import org.joda.time.Interval;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Represents a stage that reads data from input sources.
 */
public class ReadStage extends AbstractFrameProcessorStage
{
  public ReadStage(RowSignature signature, LogicalInputSpec inputSpec)
  {
    super(signature, inputSpec);
  }

  /**
   * Creates a stage that reads several inputs, one after the other, as if they were one table.
   */
  private ReadStage(RowSignature signature, List<LogicalInputSpec> inputSpecs)
  {
    super(signature, inputSpecs);
  }

  /**
   * Copy constructor.
   */
  protected ReadStage(ReadStage readStage, RowSignature newSignature)
  {
    super(newSignature, readStage.inputSpecs);
  }

  @Override
  public LogicalStage extendWith(DruidNodeStack stack)
  {
    DruidLogicalNode node = stack.getNode();
    if (node instanceof DruidFilter) {
      DruidFilter filter = (DruidFilter) node;
      return makeFilterStage(stack.getPlannerContext(), filter);
    }

    if (node instanceof DruidProject || node instanceof DruidAggregate) {

      DruidLogicalNode project = node;
      DruidFilter dummyFilter = new DruidFilter(
          project.getCluster(), project.getTraitSet(), project,
          project.getCluster().getRexBuilder().makeLiteral(true)
      );
      return makeFilterStage(stack.getPlannerContext(), dummyFilter).extendWith(stack);
    }
    return null;
  }

  private LogicalStage makeFilterStage(PlannerContext plannerContext, DruidFilter filter)
  {
    VirtualColumnRegistry virtualColumnRegistry = VirtualColumnRegistry.create(
        signature,
        plannerContext.getExpressionParser(),
        plannerContext.getPlannerConfig().isForceExpressionVirtualColumns(),
        getInputDataSource().getReservedColumns()
    );

    DimFilter dimFilter = DruidQuery.getDimFilter(
        plannerContext,
        signature, virtualColumnRegistry, filter
    );

    return new FilterStage(
        this,
        virtualColumnRegistry,
        dimFilter
    );
  }

  /**
   * Returns the {@link DataSource} that this stage must read its input with, see {@link LogicalInputSpec#getDataSource()}.
   */
  protected final DataSource getInputDataSource()
  {
    return inputSpecs.size() == 1
           ? inputSpecs.get(0).getDataSource()
           : new UnionDataSource(Lists.transform(inputSpecs, LogicalInputSpec::getDataSource));
  }

  @Override
  public StageProcessor<?, ?> buildStageProcessor(StageMaker stageMaker)
  {
    return StageMaker.makeScanStageProcessor(getInputDataSource(), VirtualColumns.EMPTY, signature, null);
  }

  public static Optional<ReadStage> buildReadStage(DruidNodeStack stack)
  {
    DruidLogicalNode node = stack.getNode();
    if (node instanceof DruidValues || node instanceof DruidTableScan) {
      return translateViaSourceDesc(stack, (SourceDescProducer) node);
    }
    return Optional.empty();
  }

  private static Optional<ReadStage> translateViaSourceDesc(DruidNodeStack stack, SourceDescProducer node)
  {
    PlannerContext plannerContext = stack.getPlannerContext();
    SourceDesc sd = node.getSourceDesc(plannerContext, Collections.emptyList());
    final DataSource dataSource = sd.dataSource.withPolicies(
        plannerContext.getAuthorizationResult().getPolicyMap(),
        plannerContext.getPlannerToolbox().getPolicyEnforcer()
    );
    // Don't apply the time condition to global tables that are joined directly on the right-hand side.
    final List<Interval> timeCondition =
        dataSource.isGlobal() && isDirectRightOfBroadcastJoin(stack) ? null : plannerContext.getTimeCondition();
    // TABLE(APPEND(..)) is a scan of a union of tables.
    final List<DataSource> inputs = dataSource instanceof UnionDataSource ? dataSource.getChildren() : List.of(dataSource);
    final List<LogicalInputSpec> inputSpecs = new ArrayList<>();
    for (final DataSource input : inputs) {
      // An InputSpec can't hold a policy, so it goes to the LogicalInputSpec.
      final DataSource baseDataSource;
      final Policy policy;
      if (input instanceof RestrictedDataSource restrictedDataSource) {
        baseDataSource = restrictedDataSource.getBase();
        policy = restrictedDataSource.getPolicy();
      } else {
        baseDataSource = input;
        policy = null;
      }
      final InputSpec inputSpec = translateDataSource(baseDataSource, timeCondition);
      inputSpecs.add(LogicalInputSpec.of(inputSpec, inputSpecs.size(), sd.rowSignature, policy));
    }
    return Optional.of(new ReadStage(sd.rowSignature, inputSpecs));
  }

  @Nonnull
  private static InputSpec translateDataSource(DataSource dataSource, @Nullable List<Interval> timeCondition)
  {
    if (dataSource instanceof TableDataSource ids) {
      // TableInputSpec treats null intervals as eternity.
      return new TableInputSpec(ids.getName(), timeCondition, null);
    }
    if (dataSource instanceof InlineDataSource ids) {
      InlineInputSpec inputSpec = new InlineInputSpec(ids);
      return inputSpec;
    }
    if (dataSource instanceof LookupDataSource lookupDataSource) {
      return new LookupInputSpec(lookupDataSource.getLookupName());
    }
    throw DruidException.defensive("This type of data source [%s] is not currently supported.", dataSource.getClass());
  }

  /**
   * Whether the node at the top of the stack is a right-hand input of a broadcast join, possibly through projections
   * that only remap columns.
   */
  private static boolean isDirectRightOfBroadcastJoin(DruidNodeStack stack)
  {
    for (int i = 0; i < stack.size() - 1; i++) {
      final DruidLogicalNode parent = stack.getNode(i + 1).node;
      if (parent instanceof DruidJoin join) {
        return stack.getNode(i).operandIndex > 0
               && !join.getJoinAlgorithm(stack.getPlannerContext()).requiresSubquery();
      } else if (!(parent instanceof DruidProject project) || !project.isMapping()) {
        return false;
      }
    }
    return false;
  }
}
