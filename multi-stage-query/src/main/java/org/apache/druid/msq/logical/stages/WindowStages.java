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

import org.apache.druid.msq.exec.StageProcessor;
import org.apache.druid.msq.logical.LogicalInputSpec;
import org.apache.druid.msq.logical.StageMaker;
import org.apache.druid.msq.querykit.WindowOperatorQueryKit;
import org.apache.druid.msq.querykit.WindowOperatorQueryStageProcessor;
import org.apache.druid.msq.util.MultiStageQueryContext;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator.DruidNodeStack;
import org.apache.druid.sql.calcite.rel.VirtualColumnRegistry;
import org.apache.druid.sql.calcite.rel.Windowing;
import org.apache.druid.sql.calcite.rel.logical.DruidWindow;

import java.util.List;
import java.util.Set;

/**
 * Builds the stages for a {@link DruidWindow}.
 */
public class WindowStages
{
  /**
   * Runs the window functions of one {@link WindowOperatorQueryKit.WindowStage} on the partitions of its input.
   */
  static class OperatorStage extends AbstractFrameProcessorStage
  {
    private final WindowOperatorQuery query;
    private final WindowOperatorQueryKit.WindowStage windowStage;

    public OperatorStage(
        ShuffleStage inputStage,
        WindowOperatorQuery query,
        WindowOperatorQueryKit.WindowStage windowStage,
        RowSignature signature
    )
    {
      super(signature, LogicalInputSpec.of(inputStage));
      this.query = query;
      this.windowStage = windowStage;
    }

    @Override
    public LogicalStage extendWith(DruidNodeStack stack)
    {
      return null;
    }

    @Override
    public StageProcessor<?, ?> buildStageProcessor(StageMaker stageMaker)
    {
      return new WindowOperatorQueryStageProcessor(
          query,
          windowStage.getTransformedOperatorFactories(),
          signature,
          MultiStageQueryContext.getMaxRowsMaterializedInWindow(query.context()),
          windowStage.getPartitionColumns()
      );
    }
  }

  /**
   * Builds two stages for each {@link WindowOperatorQueryKit.WindowStage}:
   * a {@link ShuffleStage} that brings the rows of a partition together,
   * and an {@link OperatorStage} that computes the window functions.
   */
  public static LogicalStage buildStages(LogicalStage inputStage, DruidNodeStack stack)
  {
    final DruidWindow window = (DruidWindow) stack.getNode();
    final PlannerContext plannerContext = stack.getPlannerContext();
    final RowSignature inputSignature = inputStage.getLogicalRowSignature();
    final VirtualColumnRegistry virtualColumnRegistry = VirtualColumnRegistry.create(
        inputSignature,
        plannerContext.getExpressionParser(),
        plannerContext.getPlannerConfig().isForceExpressionVirtualColumns(),
        Set.of()
    );
    final Windowing windowing = Windowing.forShuffledInput(
        window,
        plannerContext,
        inputSignature,
        virtualColumnRegistry
    );
    final WindowOperatorQuery query = new WindowOperatorQuery(
        LogicalInputSpec.of(inputStage).getSourceDesc().dataSource,
        QuerySegmentSpec.ETERNITY,
        plannerContext.queryContext().asMap(),
        windowing.getSignature(),
        windowing.getOperators(),
        List.of()
    );

    LogicalStage stage = inputStage;
    if (!virtualColumnRegistry.isEmpty()) {
      // The window operators can only read columns, so a stage of its own computes the expressions.
      final ReadStage readStage = new ReadStage(inputSignature, LogicalInputSpec.of(inputStage));
      stage = new ProjectStage(
          new FilterStage(readStage, virtualColumnRegistry, null),
          virtualColumnRegistry,
          virtualColumnRegistry.getFullRowSignature()
      );
    }

    final List<WindowOperatorQueryKit.WindowStage> windowStages = WindowOperatorQueryKit.splitIntoWindowStages(query);
    final RowSignature.Builder signatureBuilder = RowSignature.builder().addAll(stage.getLogicalRowSignature());
    for (int i = 0; i < windowStages.size(); i++) {
      final WindowOperatorQueryKit.WindowStage windowStage = windowStages.get(i);
      windowStage.addOutputColumns(signatureBuilder, windowing.getSignature());
      // Windowing adds a partitioning operator for the first window and after each sort,
      // so every window stage has a shuffle spec.
      stage = new OperatorStage(
          new ShuffleStage(stage, windowStage.findShuffleSpec()),
          query,
          windowStage,
          i == windowStages.size() - 1 ? windowing.getSignature() : signatureBuilder.build()
      );
    }
    return stage;
  }
}
