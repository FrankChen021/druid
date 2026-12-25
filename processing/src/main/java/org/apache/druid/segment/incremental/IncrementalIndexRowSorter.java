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


package org.apache.druid.segment.incremental;

import org.apache.druid.segment.DimensionIndexer;
import org.apache.druid.segment.LongDimensionIndexer;
import org.apache.druid.segment.SortedDimensionDictionary;
import org.apache.druid.segment.StringDimensionIndexer;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.List;

/**
 * Sorts rows in the order of {@link IncrementalIndex.IncrementalIndexRowComparator}. Rows that are equal keep their order.
 *
 * Each comparison of two rows reads several objects of both rows from different places of the heap,
 * so sorting many rows that way spends most of its time waiting for memory.
 * This class reads the first column of all rows, to make a number from each value that has the same order as the value,
 * and sorts these numbers. Rows with the same number are then sorted by the next column.
 */
final class IncrementalIndexRowSorter
{
  /**
   * Fewer rows than this are sorted by comparing them.
   */
  private static final int MIN_ROWS = 24;

  /**
   * Rows that are the same in more columns than this are sorted by comparing them, to limit the recursion.
   */
  private static final int MAX_EQUAL_COLUMNS = 100;

  /**
   * Number of a missing value. It is not part of the range of the other numbers.
   */
  private static final long NO_VALUE = Long.MIN_VALUE;

  private final IncrementalIndex.IncrementalIndexRowComparator comparator;
  private final int timePosition;
  private final IncrementalIndex.DimensionDesc[] dimensions;
  /**
   * Set when the numbers of a string dimension are read first, so that all of them are from the same dictionary.
   */
  private final SortedDimensionDictionary<?>[] dictionaries;
  private final IncrementalIndexRow[] rows;
  private final IncrementalIndexRow[] unsortedRows;
  private final long[] numbers;

  /**
   * @param comparator   order of the rows, by the dimensions and with the time at {@code timePosition}
   * @param timePosition no row can have fewer dimensions than this
   */
  IncrementalIndexRowSorter(
      IncrementalIndex.IncrementalIndexRowComparator comparator,
      int timePosition,
      List<IncrementalIndex.DimensionDesc> dimensions,
      IncrementalIndexRow[] rows
  )
  {
    this.comparator = comparator;
    this.timePosition = timePosition;
    this.dimensions = dimensions.toArray(new IncrementalIndex.DimensionDesc[0]);
    this.dictionaries = new SortedDimensionDictionary[this.dimensions.length];
    this.rows = rows;
    this.unsortedRows = new IncrementalIndexRow[rows.length];
    this.numbers = new long[rows.length];
  }

  void sort()
  {
    sort(0, rows.length, 0);
  }

  /**
   * Sorts the rows from {@code start} to {@code end}, which are the same in all columns before {@code column}.
   */
  private void sort(int start, int end, int column)
  {
    if (column > dimensions.length) {
      return;
    }
    if (end - start < MIN_ROWS || column > MAX_EQUAL_COLUMNS || !readNumbers(start, end, column)) {
      Arrays.sort(rows, start, end, comparator);
      return;
    }

    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int i = start; i < end; i++) {
      if (numbers[i] != NO_VALUE) {
        min = Math.min(min, numbers[i]);
        max = Math.max(max, numbers[i]);
      }
    }

    // The lower bits are for the position of the row, which also keeps the order of equal rows.
    final int positionBits = Integer.SIZE - Integer.numberOfLeadingZeros(end - start - 1);
    final long maxNumber = Long.MAX_VALUE >> positionBits;
    if (min <= max && (max - min < 0 || max - min >= maxNumber)) {
      Arrays.sort(rows, start, end, comparator);
      return;
    }
    for (int i = start; i < end; i++) {
      final long number = numbers[i] == NO_VALUE ? 0 : numbers[i] - min + 1;
      numbers[i] = number << positionBits | (i - start);
    }
    Arrays.sort(numbers, start, end);

    System.arraycopy(rows, start, unsortedRows, start, end - start);
    final long positionMask = (1L << positionBits) - 1;
    for (int i = start; i < end; i++) {
      rows[i] = unsortedRows[start + (int) (numbers[i] & positionMask)];
    }

    int startOfNumber = start;
    for (int i = start + 1; i <= end; i++) {
      if (i == end || numbers[i] >> positionBits != numbers[startOfNumber] >> positionBits) {
        if (i - startOfNumber > 1) {
          sort(startOfNumber, i, column + 1);
        }
        startOfNumber = i;
      }
    }
  }

  /**
   * Sets the numbers of the rows from {@code start} to {@code end}, which are only valid for these rows.
   * Returns false if there are no such numbers for the values of the column.
   */
  private boolean readNumbers(int start, int end, int column)
  {
    if (column == timePosition) {
      for (int i = start; i < end; i++) {
        numbers[i] = rows[i].getTimestamp();
      }
      return true;
    }

    final int dimIndex = column < timePosition ? column : column - 1;
    final DimensionIndexer<?, ?, ?> indexer = dimensions[dimIndex].getIndexer();
    // Subclasses of these indexers could have another order.
    if (indexer.getClass() == StringDimensionIndexer.class) {
      if (dictionaries[dimIndex] == null) {
        dictionaries[dimIndex] = ((StringDimensionIndexer) indexer).sortedLookup();
      }
      final SortedDimensionDictionary<?> dictionary = dictionaries[dimIndex];
      for (int i = start; i < end; i++) {
        final int[] ids = (int[]) getValue(rows[i], dimIndex);
        if (ids == null) {
          numbers[i] = NO_VALUE;
        } else if (ids.length == 0) {
          // This is the same as null, which is the first value of the dictionary.
          numbers[i] = 0;
        } else if (ids.length == 1) {
          numbers[i] = dictionary.getSortedIdFromUnsortedId(ids[0]);
        } else {
          return false;
        }
      }
      return true;
    }
    if (indexer.getClass() == LongDimensionIndexer.class) {
      for (int i = start; i < end; i++) {
        final Long value = (Long) getValue(rows[i], dimIndex);
        if (value == null) {
          numbers[i] = NO_VALUE;
        } else if (value == NO_VALUE) {
          return false;
        } else {
          numbers[i] = value;
        }
      }
      return true;
    }
    return false;
  }

  /**
   * Rows that were added before a dimension was discovered don't have it.
   */
  @Nullable
  private static Object getValue(IncrementalIndexRow row, int dimIndex)
  {
    final Object[] dims = row.getDims();
    return dimIndex < dims.length ? dims[dimIndex] : null;
  }
}
