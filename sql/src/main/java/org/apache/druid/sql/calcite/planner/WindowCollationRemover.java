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

package org.apache.druid.sql.calcite.planner;

import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.druid.sql.calcite.rel.DruidRel;
import org.apache.druid.sql.calcite.rel.PartialDruidQuery;

/**
 * Removes the collation from logical relations that return the rows of a window function, possibly through filters and projections.
 *
 * Calcite assumes that a window function keeps the order of its input, so the planner would remove an ORDER BY above it.
 * But Druid sorts the rows again if the window function needs another order, and MSQ shuffles them.
 *
 * The {@link DruidRel} for the window function claims the order that its rows really have, see {@link PartialDruidQuery#getTraitSet}.
 * The planner can only use it if the logical relation doesn't claim another order, so that one claims none.
 */
class WindowCollationRemover extends RelHomogeneousShuttle
{
  /**
   * Removes the collations in a logical plan.
   */
  static final Program PROGRAM =
      (planner, rel, requiredOutputTraits, materializations, lattices) -> rel.accept(new WindowCollationRemover());

  /**
   * Creates projections without these collations, for planner rules that run after {@link #PROGRAM}.
   */
  static final RelBuilderFactory REL_BUILDER_FACTORY = RelBuilder.proto(
      (RelFactories.ProjectFactory) (input, hints, expressions, fieldNames, variablesSet) -> removeCollation(
          RelFactories.DEFAULT_PROJECT_FACTORY.createProject(input, hints, expressions, fieldNames, variablesSet)
      )
  );

  private WindowCollationRemover()
  {
    // Use PROGRAM. This class has state, so every run needs its own instance.
  }

  @Override
  public RelNode visit(final RelNode other)
  {
    return removeCollation(super.visit(other));
  }

  private static RelNode removeCollation(final RelNode rel)
  {
    return isWindowOutput(rel)
           ? rel.copy(rel.getTraitSet().replace(RelCollations.EMPTY), rel.getInputs())
           : rel;
  }

  private static boolean isWindowOutput(final RelNode rel)
  {
    if (rel instanceof Project) {
      return ((Project) rel).containsOver() || isWindowOutput(((Project) rel).getInput());
    } else if (rel instanceof Filter) {
      return isWindowOutput(((Filter) rel).getInput());
    } else {
      return rel instanceof Window;
    }
  }
}
