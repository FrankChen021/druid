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

package org.apache.druid.sql.calcite.rule;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rex.RexUtil;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.logical.DruidInlineScan;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.immutables.value.Value;

import javax.annotation.Nullable;

/**
 * Converts an uncorrelated, constant UNNEST to an inline scan in the Druid logical convention.
 */
@Value.Enclosing
public class DruidConstantUnnestRule extends RelRule<DruidConstantUnnestRule.Config>
{
  private final PlannerContext plannerContext;

  public DruidConstantUnnestRule(final PlannerContext plannerContext)
  {
    this(
        ImmutableDruidConstantUnnestRule.Config.builder()
            .plannerContext(plannerContext)
            .build()
    );
  }

  protected DruidConstantUnnestRule(final Config config)
  {
    super(config);
    this.plannerContext = config.plannerContext();
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    final Project project = call.rel(1);
    final Values values = call.rel(2);

    // Calcite evaluates the expression to unnest over a single dummy row.
    return project.getProjects().size() == 1
           && values.getTuples().size() == 1
           && RexUtil.isConstant(project.getProjects().get(0));
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Uncollect uncollect = call.rel(0);
    final Project project = call.rel(1);

    if (uncollect.withOrdinality) {
      throw InvalidSqlInput.exception("UNNEST WITH ORDINALITY is not supported");
    }

    final InlineDataSource inlineDataSource = DruidUnnestRule.toInlineDataSource(
        uncollect,
        project.getProjects().get(0),
        plannerContext
    );

    if (inlineDataSource != null) {
      call.transformTo(
          new DruidInlineScan(
              uncollect.getCluster(),
              uncollect.getTraitSet().replace(DruidLogicalConvention.instance()),
              uncollect.getRowType(),
              inlineDataSource
          )
      );
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    @Nullable
    PlannerContext plannerContext();

    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b0 -> b0.operand(Uncollect.class).oneInput(
          b1 -> b1.operand(Project.class).oneInput(
              b2 -> b2.operand(Values.class).noInputs()
          )
      );
    }

    @Override
    default DruidConstantUnnestRule toRule()
    {
      return new DruidConstantUnnestRule(this);
    }
  }
}
