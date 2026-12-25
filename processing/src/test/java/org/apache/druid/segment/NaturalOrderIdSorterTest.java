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

package org.apache.druid.segment;

import org.apache.druid.java.util.common.guava.Comparators;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.Supplier;

public class NaturalOrderIdSorterTest
{
  private final Random random = new Random(42);

  @Test
  public void testEmptyAndSmall()
  {
    assertSorted(new ArrayList<String>());
    assertSorted(Collections.<String>singletonList(null));
    assertSorted(Collections.singletonList("a"));
    assertSorted(Arrays.asList(null, "a"));
    assertSorted(Arrays.asList("a", null));
    assertSorted(Arrays.asList("b", null, "", "a"));
  }

  @Test
  public void testLengthSmallerThanList()
  {
    Assertions.assertArrayEquals(
        new int[]{1, 2, 0},
        NaturalOrderIdSorter.sort(Arrays.asList("c", null, "a", "b", null), 3)
    );
  }

  @Test
  public void testStrings()
  {
    assertSorted(() -> Integer.toString(random.nextInt(), 36));
    // Common prefixes of different lengths.
    assertSorted(() -> "https://example.com/" + random.nextInt(30) + "/item-" + random.nextInt(100_000) + ".html");
    assertSorted(() -> "a".repeat(random.nextInt(3000)));
    assertSorted(() -> "a".repeat(2000) + random.nextInt(100_000));
  }

  @Test
  public void testStringsWithSpecialCharacters()
  {
    // The number of a missing character is the same as that of '\0'.
    assertSorted(() -> randomString("\0a"));
    assertSorted(() -> randomString("\0\u0001ab\u00ff"));
    // These need more than one byte.
    assertSorted(() -> randomString("a\u00ff\u0100\u7fff\u8000\uffff"));
    assertSorted(() -> randomString("\0\u4e2d\u6587"));
    // U+1F600 is a surrogate pair. In the order of Java strings, it is before U+FFFD.
    assertSorted(() -> randomString("a\uFFFD\uD83D\uDE00"));
  }

  @Test
  public void testLongs()
  {
    assertSorted(Arrays.asList(5L, -3L, null, 0L, Long.MAX_VALUE, Long.MIN_VALUE, -1L, 1L));
    assertSorted(() -> random.nextLong());
    assertSorted(() -> (long) random.nextInt(10_000) - 5_000);
  }

  @Test
  public void testDoubles()
  {
    assertSorted(
        Arrays.asList(
            1.5,
            Double.NaN,
            -2.25,
            null,
            0.0,
            -0.0,
            Double.POSITIVE_INFINITY,
            Double.NEGATIVE_INFINITY,
            1e-300,
            -1e-300,
            1e300,
            -1e300
        )
    );
    assertSorted(() -> random.nextGaussian());
    assertSorted(() -> Double.longBitsToDouble(random.nextLong()));
  }

  @Test
  public void testFloats()
  {
    assertSorted(Arrays.asList(3f, -1f, null, 2.5f, Float.NaN, 0f, -0f));
    assertSorted(() -> random.nextFloat());
  }

  private String randomString(String chars)
  {
    final StringBuilder builder = new StringBuilder();
    for (int length = random.nextInt(20); length > 0; length--) {
      builder.append(chars.charAt(random.nextInt(chars.length())));
    }
    return builder.toString();
  }

  /**
   * Sorts lists of different sizes with values from the supplier, with and without a null.
   */
  private <T extends Comparable<T>> void assertSorted(Supplier<T> supplier)
  {
    for (int maxSize : new int[]{2, 15, 16, 17, 100, 5000}) {
      final Set<T> values = new LinkedHashSet<>();
      for (int i = 0; i < maxSize; i++) {
        values.add(supplier.get());
      }
      final List<T> idToValue = new ArrayList<>(values);
      assertSorted(idToValue);
      idToValue.add(random.nextInt(idToValue.size() + 1), null);
      assertSorted(idToValue);
    }
  }

  private static <T extends Comparable<T>> void assertSorted(List<T> idToValue)
  {
    final List<T> expected = new ArrayList<>(idToValue);
    expected.sort(Comparators.naturalNullsFirst());

    final List<T> actual = new ArrayList<>();
    for (int id : NaturalOrderIdSorter.sort(idToValue, idToValue.size())) {
      actual.add(idToValue.get(id));
    }
    Assertions.assertEquals(expected, actual);
  }
}
