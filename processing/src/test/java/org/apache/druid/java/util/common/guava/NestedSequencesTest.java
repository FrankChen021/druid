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

package org.apache.druid.java.util.common.guava;

import org.apache.druid.common.guava.CombiningSequence;
import org.apache.druid.java.util.common.StringUtils;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

/**
 * Tests sequences that read from other sequences, which share the accumulator of the reader.
 */
public class NestedSequencesTest
{
  @Test
  public void testCombineConcatOfCombined() throws Exception
  {
    SequenceTestHelper.testAll(
        combine(Sequences.concat(combine(Sequences.simple(List.of(1, 1, 2, 2))), Sequences.simple(List.of(3)))),
        List.of(1, 2, 3)
    );
  }

  @Test
  public void testRandomNestings() throws Exception
  {
    final Random random = new Random(0);

    for (int i = 0; i < 20_000; i++) {
      final Nesting nesting = makeNesting(random, 1 + random.nextInt(5));
      SequenceTestHelper.testAll(nesting.description, nesting.sequence, nesting.expected);
    }
  }

  private static Nesting makeNesting(final Random random, final int depth)
  {
    if (depth == 0) {
      final List<Integer> values = new ArrayList<>();
      int value = 0;
      for (int i = random.nextInt(8); i > 0; i--) {
        value += random.nextInt(3);
        values.add(value);
      }
      return new Nesting(Sequences.simple(values), values, values.toString());
    }

    final Nesting input = makeNesting(random, depth - 1);
    final List<Integer> expected = new ArrayList<>();

    switch (random.nextInt(4)) {
      case 0:
        final int limit = 1 + random.nextInt(5);
        expected.addAll(input.expected.subList(0, Math.min(limit, input.expected.size())));
        return new Nesting(
            input.sequence.limit(limit),
            expected,
            StringUtils.format("%s.limit(%d)", input.description, limit)
        );

      case 1:
        for (final Integer value : input.expected) {
          if (expected.isEmpty() || !expected.get(expected.size() - 1).equals(value)) {
            expected.add(value);
          }
        }
        return new Nesting(
            combine(input.sequence),
            expected,
            StringUtils.format("combine(%s)", input.description)
        );

      case 2:
        final Nesting input2 = makeNesting(random, depth - 1);
        expected.addAll(input.expected);
        expected.addAll(input2.expected);
        return new Nesting(
            Sequences.concat(input.sequence, input2.sequence),
            expected,
            StringUtils.format("concat(%s, %s)", input.description, input2.description)
        );

      default:
        for (final Integer value : input.expected) {
          if (value % 3 != 0) {
            expected.add(value);
          }
        }
        return new Nesting(
            input.sequence.filter(value -> value % 3 != 0),
            expected,
            StringUtils.format("%s.filter()", input.description)
        );
    }
  }

  /**
   * Leaves only one of several equal values in a row.
   */
  private static Sequence<Integer> combine(final Sequence<Integer> sequence)
  {
    return CombiningSequence.create(sequence, Comparator.naturalOrder(), (left, right) -> left);
  }

  private record Nesting(Sequence<Integer> sequence, List<Integer> expected, String description)
  {
  }
}
