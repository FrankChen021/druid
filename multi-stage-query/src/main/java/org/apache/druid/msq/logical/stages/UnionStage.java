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
import org.apache.druid.msq.logical.LogicalInputSpec;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator.DruidNodeStack;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer.SourceDesc;
import org.apache.druid.sql.calcite.rel.DruidRels;
import org.apache.druid.sql.calcite.rel.logical.DruidUnion;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class UnionStage
{
  /**
   * Builds a stage that reads the rows of all input stages. Each input is one arm of a {@link UnionDataSource},
   * and {@link DruidRels#makeUnionSourceDesc} gives the arms common column names and the types of the union.
   */
  public static LogicalStage buildUnionStage(List<LogicalStage> inputStages, DruidNodeStack stack)
  {
    final DruidUnion union = (DruidUnion) stack.getNode();
    final List<LogicalInputSpec> inputSpecs = new ArrayList<>();
    for (int i = 0; i < inputStages.size(); i++) {
      inputSpecs.add(LogicalInputSpec.of(inputStages.get(i), i, Collections.emptySet()));
    }
    final SourceDesc unionSourceDesc = DruidRels.makeUnionSourceDesc(
        Lists.transform(inputSpecs, LogicalInputSpec::getSourceDesc),
        union.getRowType()
    );
    return new SegmentMapStage(unionSourceDesc, inputSpecs);
  }
}
