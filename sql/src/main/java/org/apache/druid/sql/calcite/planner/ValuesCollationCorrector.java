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

import com.google.common.collect.Comparators;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.tools.Program;
import org.apache.calcite.util.NlsString;
import org.apache.druid.java.util.common.StringUtils;

import java.util.List;

/**
 * Removes the collations of VALUES lists that are wrong for Druid,
 * and those of the relations that pass on the rows of such a list in the same order.
 * <p>
 * Calcite claims that {@code VALUES ('a'), ('b'), (NULL)} is sorted, because it sorts NULL last.
 * But Druid sorts NULL first, so {@link CoreRules#SORT_REMOVE} must not remove an ORDER BY above this list.
 * The same goes for strings: Calcite compares UTF-16 code units, but Dart and MSQ tasks compare code points.
 * <p>
 * If one of the collations of a list is wrong, the list loses all of them. Removing only the wrong one isn't enough:
 * {@code VALUES ('a', 1.5), ('b', NULL)} is sorted by x and y, but not by y alone,
 * and Calcite concludes from the right collation that the rows are also sorted by {@code FLOOR(y)}.
 */
class ValuesCollationCorrector extends RelHomogeneousShuttle
{
  /**
   * Corrects the collations in a logical plan.
   */
  static final Program PROGRAM =
      (planner, rel, requiredOutputTraits, materializations, lattices) -> rel.accept(new ValuesCollationCorrector());

  private ValuesCollationCorrector()
  {
    // Use PROGRAM. This class has state, so every run needs its own instance.
  }

  @Override
  public RelNode visit(final RelNode other)
  {
    final RelNode rel = super.visit(other);
    final boolean keepCollations;
    if (rel instanceof Values values) {
      keepCollations = rel.getTraitSet().getCollations().stream().allMatch(
          collation -> Comparators.isInOrder(values.getTuples(), (left, right) -> compareRows(left, right, collation))
      );
    } else if (rel instanceof Project || rel instanceof Filter || rel instanceof Window) {
      // These relations have taken over the collations of their input, so they lose them together with it.
      keepCollations = rel.getInput(0).getTraitSet().equals(other.getInput(0).getTraitSet());
    } else {
      keepCollations = true;
    }
    return keepCollations ? rel : rel.copy(rel.getTraitSet().replace(RelCollations.EMPTY), rel.getInputs());
  }

  /**
   * Compares two rows by the keys of a collation. They are all ascending, because Calcite doesn't look for other orders in a list.
   */
  private static int compareRows(
      final List<RexLiteral> left,
      final List<RexLiteral> right,
      final RelCollation collation
  )
  {
    for (final RelFieldCollation key : collation.getFieldCollations()) {
      final int comparison = compareValues(left.get(key.getFieldIndex()), right.get(key.getFieldIndex()));
      if (comparison != 0) {
        return comparison;
      }
    }
    return 0;
  }

  /**
   * Compares NULL as the smallest value, and strings by their code points.
   */
  private static int compareValues(final RexLiteral left, final RexLiteral right)
  {
    final Comparable<?> leftValue = left.getValueAs(Comparable.class);
    final Comparable<?> rightValue = right.getValueAs(Comparable.class);
    return leftValue instanceof NlsString leftString && rightValue instanceof NlsString rightString
           ? StringUtils.compareUnicode(leftString.getValue(), rightString.getValue())
           : RelFieldCollation.compare(leftValue, rightValue, RelFieldCollation.NullDirection.FIRST.nullComparison);
  }
}
