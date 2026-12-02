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

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer;

import java.util.List;

/**
 * Reads inline rows evaluated by Druid during planning, such as the elements of a constant UNNEST.
 */
public class DruidInlineScan extends AbstractRelNode implements DruidLogicalNode, SourceDescProducer
{
  private final InlineDataSource dataSource;

  public DruidInlineScan(
      final RelOptCluster cluster,
      final RelTraitSet traits,
      final RelDataType rowType,
      final InlineDataSource dataSource
  )
  {
    super(cluster, traits);
    this.rowType = rowType;
    this.dataSource = dataSource;
  }

  @Override
  public RelNode copy(final RelTraitSet traitSet, final List<RelNode> inputs)
  {
    return new DruidInlineScan(getCluster(), traitSet, getRowType(), dataSource);
  }

  @Override
  public double estimateRowCount(final RelMetadataQuery mq)
  {
    return dataSource.getRowsAsList().size();
  }

  @Override
  public RelWriter explainTerms(final RelWriter pw)
  {
    // Include the datasource itself so Calcite distinguishes scans containing different rows.
    return super.explainTerms(pw).item("dataSource", dataSource).item("druid", "logical");
  }

  @Override
  public SourceDesc getSourceDesc(final PlannerContext plannerContext, final List<SourceDesc> sources)
  {
    return new SourceDesc(dataSource, dataSource.getRowSignature());
  }
}
