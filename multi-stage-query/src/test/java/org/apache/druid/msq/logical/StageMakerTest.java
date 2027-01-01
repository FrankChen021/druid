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

package org.apache.druid.msq.logical;

import org.apache.druid.error.DruidException;
import org.apache.druid.msq.exec.DataServerQueryHandlerUtils;
import org.apache.druid.msq.exec.StageProcessor;
import org.apache.druid.msq.input.table.TableInputSpec;
import org.apache.druid.msq.logical.stages.AbstractFrameProcessorStage;
import org.apache.druid.msq.logical.stages.LogicalStage;
import org.apache.druid.msq.logical.stages.ReadStage;
import org.apache.druid.msq.querykit.InputNumberDataSource;
import org.apache.druid.msq.querykit.RestrictedInputNumberDataSource;
import org.apache.druid.msq.querykit.common.OffsetLimitStageProcessor;
import org.apache.druid.msq.querykit.scan.ScanQueryStageProcessor;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.RestrictedDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.policy.Policy;
import org.apache.druid.query.policy.RowFilterPolicy;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator.DruidNodeStack;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.util.Map;
import java.util.Optional;

public class StageMakerTest
{
  private static final String TABLE = "foo";
  private static final RowSignature SIGNATURE = RowSignature.builder().add("dim1", ColumnType.STRING).build();
  private static final Policy POLICY = RowFilterPolicy.from(new EqualityFilter("dim1", ColumnType.STRING, "a", null));

  @Test
  public void test_restrictedTable()
  {
    final ScanQuery query = buildScanQuery(makeReadStage(POLICY), Optional.of(POLICY));
    Assertions.assertEquals(new RestrictedInputNumberDataSource(0, POLICY), query.getDataSource());

    // The query for realtime data must have the policy too.
    Assertions.assertEquals(
        RestrictedDataSource.create(TableDataSource.create(TABLE), POLICY),
        DataServerQueryHandlerUtils.prepareQuery(query, 0, TABLE).getDataSource()
    );
  }

  @Test
  public void test_unrestrictedTable()
  {
    final ScanQuery query = buildScanQuery(makeReadStage(null), Optional.empty());
    Assertions.assertEquals(new InputNumberDataSource(0), query.getDataSource());
  }

  @Test
  public void test_restrictedTable_processorWithoutPolicy()
  {
    assertPolicyNotApplied(makeReadStage(null));
  }

  @Test
  public void test_restrictedTable_processorThatCannotApplyPolicies()
  {
    assertPolicyNotApplied(
        new AbstractFrameProcessorStage(SIGNATURE, makeTableInput(POLICY))
        {
          @Override
          public StageProcessor<?, ?> buildStageProcessor(StageMaker stageMaker)
          {
            return new OffsetLimitStageProcessor(0, 1L);
          }

          @Nullable
          @Override
          public LogicalStage extendWith(DruidNodeStack stack)
          {
            return null;
          }
        }
    );
  }

  private static void assertPolicyNotApplied(final LogicalStage stage)
  {
    final StageMaker stageMaker = makeStageMaker(Optional.of(POLICY));
    stageMaker.buildStage(stage);
    final DruidException e = Assertions.assertThrows(DruidException.class, stageMaker::buildQueryDefinition);
    Assertions.assertEquals("Stage[0] does not apply the policy of table[foo]", e.getMessage());
  }

  private static ScanQuery buildScanQuery(final LogicalStage stage, final Optional<Policy> tablePolicy)
  {
    final StageMaker stageMaker = makeStageMaker(tablePolicy);
    stageMaker.buildStage(stage);
    return ((ScanQueryStageProcessor) stageMaker.buildQueryDefinition().getFinalStageDefinition().getProcessor()).getQuery();
  }

  private static ReadStage makeReadStage(@Nullable final Policy policy)
  {
    return new ReadStage(SIGNATURE, makeTableInput(policy));
  }

  private static LogicalInputSpec makeTableInput(@Nullable final Policy policy)
  {
    return LogicalInputSpec.of(new TableInputSpec(TABLE, null, null), 0, SIGNATURE, policy);
  }

  private static StageMaker makeStageMaker(final Optional<Policy> tablePolicy)
  {
    final PlannerContext plannerContext = Mockito.mock(PlannerContext.class);
    Mockito.when(plannerContext.getAuthorizationResult())
           .thenReturn(AuthorizationResult.allowWithRestriction(Map.of(TABLE, tablePolicy)));
    Mockito.when(plannerContext.queryContext()).thenReturn(QueryContext.empty());
    Mockito.when(plannerContext.getSqlQueryId()).thenReturn("queryId");
    return new StageMaker(plannerContext);
  }
}
