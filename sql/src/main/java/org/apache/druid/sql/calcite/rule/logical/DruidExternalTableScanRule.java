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

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelTrait;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.convert.ConverterRule;
import org.apache.druid.sql.calcite.external.ExternalOperatorConversion;
import org.apache.druid.sql.calcite.external.ExternalTableScan;
import org.apache.druid.sql.calcite.external.ExternalTableScanRule;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.logical.DruidExternalTableScan;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.apache.druid.sql.calcite.run.EngineFeature;

/**
 * {@link ConverterRule} to convert {@link ExternalTableScan} to {@link DruidExternalTableScan}
 *
 * Like {@link ExternalTableScanRule}, it matches only if the engine can read external data.
 */
public class DruidExternalTableScanRule extends ConverterRule
{
  private final PlannerContext plannerContext;

  public DruidExternalTableScanRule(
      final Class<? extends RelNode> clazz,
      final RelTrait in,
      final RelTrait out,
      final String descriptionPrefix,
      final PlannerContext plannerContext
  )
  {
    super(Config.INSTANCE.withConversion(clazz, in, out, descriptionPrefix));
    this.plannerContext = plannerContext;
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    if (plannerContext.featureAvailable(EngineFeature.READ_EXTERNAL_DATA)) {
      return super.matches(call);
    }

    plannerContext.setPlanningError(
        "Cannot use [%s] with SQL engine [%s].",
        ExternalOperatorConversion.FUNCTION_NAME,
        plannerContext.getEngine().name()
    );
    return false;
  }

  @Override
  public RelNode convert(final RelNode rel)
  {
    return new DruidExternalTableScan(
        (ExternalTableScan) rel,
        rel.getTraitSet().replace(DruidLogicalConvention.instance())
    );
  }
}
