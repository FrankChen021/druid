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

package org.apache.druid.sql.calcite.rel.logical;

import org.apache.calcite.plan.RelOptCost;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.druid.sql.calcite.external.ExternalTableScan;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer;
import org.apache.druid.sql.calcite.table.DruidTable;

import java.util.List;

/**
 * {@link DruidLogicalNode} convention node for {@link ExternalTableScan} plan node.
 */
public class DruidExternalTableScan extends ExternalTableScan implements DruidLogicalNode, SourceDescProducer
{
  public DruidExternalTableScan(final ExternalTableScan scan, final RelTraitSet traitSet)
  {
    super(scan, traitSet);
    assert getConvention() instanceof DruidLogicalConvention;
  }

  @Override
  public RelNode copy(final RelTraitSet traitSet, final List<RelNode> inputs)
  {
    return new DruidExternalTableScan(this, traitSet);
  }

  @Override
  public RelOptCost computeSelfCost(final RelOptPlanner planner, final RelMetadataQuery mq)
  {
    return planner.getCostFactory().makeTinyCost();
  }

  /**
   * The same estimate as for a {@link DruidTableScan}, since the size of an external table isn't known either.
   */
  @Override
  public double estimateRowCount(final RelMetadataQuery mq)
  {
    return 1_000;
  }

  @Override
  public RelWriter explainTerms(final RelWriter pw)
  {
    return super.explainTerms(pw).item("druid", "logical");
  }

  @Override
  public SourceDesc getSourceDesc(final PlannerContext plannerContext, final List<SourceDesc> sources)
  {
    final DruidTable druidTable = getDruidTable();
    return new SourceDesc(druidTable.getDataSource(), druidTable.getRowSignature());
  }
}
