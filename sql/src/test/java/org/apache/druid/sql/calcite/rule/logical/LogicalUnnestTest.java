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

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class LogicalUnnestTest
{
  private final RelOptCluster cluster =
      RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), new RexBuilder(DruidTypeSystem.TYPE_FACTORY));

  /**
   * The planner removes the columns of the input that the query doesn't read.
   */
  @Test
  public void test_copy_inputWithFewerColumns()
  {
    final RelNode input = createInput("a", "b", "c");
    final RelDataType type = input.getRowType().getFieldList().get(0).getType();
    final RelNode unnest = new LogicalUnnest(
        cluster,
        input.getTraitSet(),
        input,
        cluster.getRexBuilder().makeInputRef(input, 0),
        new RelDataTypeFieldImpl("u", 3, type),
        null
    );
    final List<RelDataTypeField> expectedFields = List.of(
        new RelDataTypeFieldImpl("a", 0, type),
        new RelDataTypeFieldImpl("u", 1, type)
    );
    final RelNode copy = unnest.copy(unnest.getTraitSet(), List.of(createInput("a")));
    Assertions.assertEquals(expectedFields, copy.getRowType().getFieldList());
  }

  private RelNode createInput(final String... columns)
  {
    final RelDataTypeFactory.Builder rowType = DruidTypeSystem.TYPE_FACTORY.builder();
    for (final String column : columns) {
      rowType.add(column, SqlTypeName.VARCHAR);
    }
    return LogicalValues.createEmpty(cluster, rowType.build());
  }
}
