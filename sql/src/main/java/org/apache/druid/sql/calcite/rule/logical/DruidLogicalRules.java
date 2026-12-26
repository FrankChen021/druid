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

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.Convention;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.rules.PruneEmptyRules.RemoveEmptySingleRule.RemoveEmptySingleRuleConfig;
import org.apache.calcite.rex.RexLiteral;
import org.apache.druid.sql.calcite.external.ExternalTableScan;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalConvention;
import org.apache.druid.sql.calcite.rule.DruidConstantUnnestRule;
import org.apache.druid.sql.calcite.run.EngineFeature;

import java.util.ArrayList;
import java.util.List;


public class DruidLogicalRules
{
  /**
   * Replaces an UNNEST of a NULL array by an empty {@link Values}.
   *
   * {@link DruidConstantUnnestRule} doesn't match it:
   * Calcite already moved the NULL from the {@link LogicalProject} into the {@link Values}.
   */
  private static final RelOptRule UNNEST_NULL_ARRAY_RULE =
      RemoveEmptySingleRuleConfig.PROJECT
          .withDescription("PruneUnnestOfNullArray")
          .withOperandSupplier(
              b0 -> b0.operand(Uncollect.class).oneInput(
                  b1 -> b1.operand(Values.class)
                          .predicate(v -> v.getTuples().stream().flatMap(List::stream).allMatch(RexLiteral::isNullLiteral))
                          .noInputs()
              )
          )
          .toRule();

  private final PlannerContext plannerContext;

  public DruidLogicalRules(PlannerContext plannerContext)
  {
    this.plannerContext = plannerContext;
  }

  public List<RelOptRule> rules()
  {
    final List<RelOptRule> rules = new ArrayList<>(
        ImmutableList.of(
            new DruidTableScanRule(
                LogicalTableScan.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidTableScanRule.class.getSimpleName()
            ),
            new DruidBindableTableScanRule(),
            new DruidExternalTableScanRule(
                ExternalTableScan.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidExternalTableScanRule.class.getSimpleName(),
                plannerContext
            ),
            new DruidAggregateRule(
                LogicalAggregate.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidAggregateRule.class.getSimpleName(),
                plannerContext
            ),
            new DruidSortRule(
                LogicalSort.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidSortRule.class.getSimpleName()
            ),
            new DruidProjectRule(
                LogicalProject.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidProjectRule.class.getSimpleName()
            ),
            new DruidFilterRule(
                LogicalFilter.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidFilterRule.class.getSimpleName()
            ),
            new DruidValuesRule(
                LogicalValues.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidValuesRule.class.getSimpleName()
            ),
            new DruidWindowRule(
                Window.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidWindowRule.class.getSimpleName()
            ),
            new DruidUnionRule(
                LogicalUnion.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidUnionRule.class.getSimpleName()
            ),
            new DruidJoinRule(
                LogicalJoin.class,
                Convention.NONE,
                DruidLogicalConvention.instance(),
                DruidJoinRule.class.getSimpleName(),
                plannerContext
            ),
            DruidUnnestRule.INSTANCE
        )
    );
    if (plannerContext.featureAvailable(EngineFeature.UNNEST)) {
      rules.add(new DruidConstantUnnestRule(plannerContext));
      rules.add(UNNEST_NULL_ARRAY_RULE);
    }
    return rules;
  }
}
