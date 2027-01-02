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

import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;

import java.util.List;

/**
 * Sorts the ids of the values of a dictionary by the natural order of the values, with nulls first.
 *
 * Each comparison of two values by their ids reads several objects from different places of the heap,
 * so sorting a large dictionary that way spends most of its time waiting for memory.
 * This class makes a number from each value and sorts the ids by these numbers, so it reads the values less often.
 * The number has the same order as the value. It contains all of a {@link Long} or {@link Double},
 * but only a few characters of a {@link String}.
 * Strings with the same number are sorted again by the characters that follow.
 */
final class NaturalOrderIdSorter
{
  /**
   * Fewer strings than this are sorted by comparing them.
   */
  private static final int MIN_STRINGS = 16;

  /**
   * Strings that have more characters than this in common are sorted by comparing them, to limit the recursion.
   */
  private static final int MAX_PREFIX_LENGTH = 1024;

  private NaturalOrderIdSorter()
  {
    // No instantiation.
  }

  /**
   * Returns the first {@code length} ids in the order of their values.
   *
   * @param idToValue values of the same type, which must be {@link Comparable}
   */
  @SuppressWarnings("unchecked")
  static int[] sort(List<?> idToValue, int length)
  {
    final int[] ids = new int[length];
    int numNulls = 0;
    for (int id = 0; id < length; id++) {
      ids[id] = id;
      if (idToValue.get(id) == null) {
        ids[id] = ids[numNulls];
        ids[numNulls++] = id;
      }
    }
    if (numNulls == length) {
      return ids;
    }

    final Object firstValue = idToValue.get(ids[numNulls]);
    if (firstValue instanceof String) {
      sortStrings((List<String>) idToValue, ids, new long[length], numNulls, length, 0);
    } else if (firstValue instanceof Long || firstValue instanceof Double) {
      final long[] numbers = new long[length];
      for (int i = numNulls; i < length; i++) {
        final Object value = idToValue.get(ids[i]);
        numbers[ids[i]] = value instanceof Long ? (Long) value : toOrderedLong((Double) value);
      }
      LongArrays.radixSortIndirect(ids, numbers, numNulls, length, false);
    } else {
      sortByComparing(idToValue, ids, numNulls, length);
    }
    return ids;
  }

  /**
   * Returns a number with the order of {@link Double#compare}.
   */
  private static long toOrderedLong(double value)
  {
    final long bits = Double.doubleToLongBits(value);
    // Negative values are ordered by their absolute value in descending order.
    return bits ^ ((bits >> (Long.SIZE - 1)) & Long.MAX_VALUE);
  }

  /**
   * Sorts the ids from {@code from} to {@code to}.
   *
   * @param numbers      buffer for the number of each id
   * @param prefixLength number of characters at the start that are known to be the same for all values of the range
   */
  private static void sortStrings(
      List<String> idToValue,
      int[] ids,
      long[] numbers,
      int from,
      int to,
      int prefixLength
  )
  {
    if (to - from < MIN_STRINGS || prefixLength > MAX_PREFIX_LENGTH) {
      sortByComparing(idToValue, ids, from, to);
      return;
    }

    final int offset = getCommonPrefixLength(idToValue, ids, from, to, prefixLength);
    int numChars = Long.BYTES;
    if (!setNumbers(idToValue, ids, numbers, from, to, offset, numChars)) {
      numChars = Long.BYTES / Character.BYTES;
      setNumbers(idToValue, ids, numbers, from, to, offset, numChars);
    }
    LongArrays.radixSortIndirect(ids, numbers, from, to, false);

    final long lastCharMask = (1L << (Long.SIZE / numChars)) - 1;
    int start = from;
    for (int i = from + 1; i <= to; i++) {
      if (i == to || numbers[ids[i]] != numbers[ids[start]]) {
        if ((numbers[ids[start]] & lastCharMask) == 0) {
          // The strings can have different lengths, a character that is missing has the same number as '\0'.
          sortByComparing(idToValue, ids, start, i);
        } else {
          sortStrings(idToValue, ids, numbers, start, i, offset + numChars);
        }
        start = i;
      }
    }
  }

  private static int getCommonPrefixLength(List<String> idToValue, int[] ids, int from, int to, int prefixLength)
  {
    final String first = idToValue.get(ids[from]);
    int commonLength = first.length();
    for (int i = from + 1; i < to && commonLength > prefixLength; i++) {
      final String value = idToValue.get(ids[i]);
      final int end = Math.min(commonLength, value.length());
      int position = prefixLength;
      while (position < end && value.charAt(position) == first.charAt(position)) {
        position++;
      }
      commonLength = position;
    }
    return commonLength;
  }

  /**
   * Makes a number from the {@code numChars} characters of each value that start at {@code offset}.
   * Returns false if a character needs more bits than there are for each of them.
   */
  private static boolean setNumbers(
      List<String> idToValue,
      int[] ids,
      long[] numbers,
      int from,
      int to,
      int offset,
      int numChars
  )
  {
    final int numBits = Long.SIZE / numChars;
    for (int i = from; i < to; i++) {
      final String value = idToValue.get(ids[i]);
      final int length = value.length();
      long number = 0;
      for (int position = offset; position < offset + numChars; position++) {
        final int c = position < length ? value.charAt(position) : 0;
        if (c >>> numBits != 0) {
          return false;
        }
        number = (number << numBits) | c;
      }
      // The numbers are sorted as signed ones.
      numbers[ids[i]] = number ^ Long.MIN_VALUE;
    }
    return true;
  }

  @SuppressWarnings("unchecked")
  private static void sortByComparing(List<?> idToValue, int[] ids, int from, int to)
  {
    IntArrays.quickSort(
        ids,
        from,
        to,
        (id1, id2) -> ((Comparable<Object>) idToValue.get(id1)).compareTo(idToValue.get(id2))
    );
  }
}
