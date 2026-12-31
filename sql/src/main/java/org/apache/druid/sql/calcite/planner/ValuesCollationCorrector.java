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
import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.metadata.RelMdCollation;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.tools.Program;
import org.apache.calcite.util.NlsString;
import org.apache.druid.java.util.common.StringUtils;

import java.util.List;
import java.util.function.Predicate;

/**
 * Corrects the collation of VALUES lists, and of the relations that pass on their rows in the same order.
 * <p>
 * Calcite claims that {@code VALUES ('a'), ('b'), (NULL)} is sorted, because it sorts NULL last.
 * But Druid sorts NULL first, so {@link CoreRules#SORT_REMOVE} must not remove an ORDER BY above this list.
 * The same goes for strings: Calcite compares UTF-16 code units, but Dart and MSQ tasks compare code points.
 */
class ValuesCollationCorrector extends RelHomogeneousShuttle
{
  /**
   * Corrects the collations in a logical plan.
   */
  static final Program PROGRAM =
      (planner, rel, requiredOutputTraits, materializations, lattices) -> rel.accept(new ValuesCollationCorrector());

  /**
   * Returns the collations that a relation claims to have, instead of calculating those of a VALUES list again.
   */
  private final RelMetadataQuery claimedCollations = new RelMetadataQuery()
  {
    @Override
    public ImmutableList<RelCollation> collations(final RelNode rel)
    {
      return ImmutableList.copyOf(rel.getTraitSet().getCollations());
    }
  };

  private ValuesCollationCorrector()
  {
    // Use PROGRAM. This class has state, so every run needs its own instance.
  }

  @Override
  public RelNode visit(final RelNode other)
  {
    final RelNode rel = super.visit(other);
    if (rel instanceof Values values) {
      return shortenCollations(
          rel,
          keys -> Comparators.isInOrder(values.getTuples(), (left, right) -> compareRows(left, right, keys))
      );
    }

    final boolean keepsOrder = rel instanceof Project || rel instanceof Filter || rel instanceof Window;
    if (!keepsOrder || rel.getInput(0).getTraitSet().equals(other.getInput(0).getTraitSet())) {
      return rel;
    }

    // A projection to -x also loses its descending order here, although NULL belongs at the end of it.
    // The planner can't use a projection that claims an order that its input doesn't claim.
    final List<RelCollation> collations =
        rel instanceof Project project
        ? RelMdCollation.project(claimedCollations, project.getInput(), project.getProjects())
        : claimedCollations.collations(rel.getInput(0));
    return shortenCollations(
        rel,
        keys -> collations.stream().anyMatch(collation -> collation.satisfies(RelCollations.of(keys)))
    );
  }

  /**
   * Shortens each collation of a relation to the first keys that its rows are sorted by.
   * This never adds a collation, because the planner would then remove sorts that it keeps otherwise.
   */
  private static RelNode shortenCollations(final RelNode rel, final Predicate<List<RelFieldCollation>> isSorted)
  {
    final List<RelCollation> collations =
        rel.getTraitSet()
           .getCollations()
           .stream()
           .map(collation -> {
             List<RelFieldCollation> keys = collation.getFieldCollations();
             while (!keys.isEmpty() && !isSorted.test(keys)) {
               keys = keys.subList(0, keys.size() - 1);
             }
             return RelCollations.of(keys);
           })
           .filter(collation -> !collation.getFieldCollations().isEmpty())
           .distinct()
           .sorted()
           .toList();
    final RelTraitSet traitSet = rel.getTraitSet().replace(RelCollationTraitDef.INSTANCE, collations);
    return traitSet.equals(rel.getTraitSet()) ? rel : rel.copy(traitSet, rel.getInputs());
  }

  /**
   * Compares two rows by the given keys. They are all ascending, because Calcite doesn't look for other orders in a list.
   */
  private static int compareRows(
      final List<RexLiteral> left,
      final List<RexLiteral> right,
      final List<RelFieldCollation> keys
  )
  {
    for (final RelFieldCollation key : keys) {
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
