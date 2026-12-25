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

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntIterators;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.SimpleAscendingOffset;
import org.apache.druid.segment.StringDimensionIndexer;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.IndexedInts;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class SortedStringColumnTest
{
  private static final Object[] SINGLE_VALUES = {"b", "a", null, "b"};
  private static final List<List<Integer>> SINGLE_VALUE_IDS = List.of(List.of(2), List.of(1), List.of(0), List.of(2));
  private static final List<List<Integer>> SINGLE_VALUE_ROWS_BY_ID = List.of(List.of(), List.of(1), List.of(0, 3));

  private static final Object[] MULTI_VALUES = {List.of("b", "a", "b"), "a", null, "b"};
  private static final List<List<Integer>> MULTI_VALUE_IDS =
      List.of(List.of(1, 2, 2), List.of(1), List.of(), List.of(2));
  private static final List<List<Integer>> MULTI_VALUE_ROWS_BY_ID = List.of(List.of(), List.of(0, 1), List.of(0, 3));

  private final SimpleAscendingOffset offset = new SimpleAscendingOffset(4);
  private int numConversions;

  @Test
  public void testReleaseAfterLastBitmap() throws IOException
  {
    testReleaseAfterLastBitmap(SINGLE_VALUES, SINGLE_VALUE_IDS, SINGLE_VALUE_ROWS_BY_ID);
    testReleaseAfterLastBitmap(MULTI_VALUES, MULTI_VALUE_IDS, MULTI_VALUE_ROWS_BY_ID);
  }

  private void testReleaseAfterLastBitmap(Object[] values, List<List<Integer>> ids, List<List<Integer>> rowsById)
      throws IOException
  {
    final SortedStringColumn column = makeColumn(true, values);
    for (int i = 1; i <= 2; i++) {
      final DimensionSelector selector;
      try (Closer closer = Closer.create()) {
        selector = column.makeSelector(offset, closer);
        assertIds(ids, selector);
      }
      final BitmapValues rowsOfA = column.getBitmapValues(1);
      assertRows(rowsById.get(0), column.getBitmapValues(0));
      assertRows(rowsById.get(2), column.getBitmapValues(2));
      // The second time, the ids were released and are made again.
      Assertions.assertEquals(i, numConversions);

      // These were made before the release.
      assertIds(ids, selector);
      assertRows(rowsById.get(1), rowsOfA);
      Assertions.assertEquals(i, numConversions);
    }
  }

  @Test
  public void testReleaseByCloserWithoutBitmapIndexes() throws IOException
  {
    testReleaseByCloserWithoutBitmapIndexes(SINGLE_VALUES, SINGLE_VALUE_IDS);
    testReleaseByCloserWithoutBitmapIndexes(MULTI_VALUES, MULTI_VALUE_IDS);
  }

  private void testReleaseByCloserWithoutBitmapIndexes(Object[] values, List<List<Integer>> ids) throws IOException
  {
    final SortedStringColumn column = makeColumn(false, values);
    for (int i = 1; i <= 2; i++) {
      final DimensionSelector selector;
      try (Closer closer = Closer.create()) {
        selector = column.makeSelector(offset, closer);
        assertIds(ids, selector);
      }
      // The second time, the ids were released and are made again.
      Assertions.assertEquals(i, numConversions);
      assertIds(ids, selector);
    }
  }

  @Test
  public void testUnknownIds()
  {
    final SortedStringColumn column = makeColumn(true, SINGLE_VALUES);
    assertRows(List.of(), column.getBitmapValues(-1));
    assertRows(List.of(), column.getBitmapValues(3));
  }

  /**
   * The sorted dictionary of the column is null, a, b.
   */
  private SortedStringColumn makeColumn(boolean hasBitmapIndexes, Object[] values)
  {
    numConversions = 0;
    final StringDimensionIndexer indexer = new StringDimensionIndexer(null, hasBitmapIndexes, false)
    {
      @Override
      public int getSortedEncodedValueFromUnsorted(Integer unsortedId)
      {
        if (unsortedId == 0) {
          numConversions++;
        }
        return super.getSortedEncodedValueFromUnsorted(unsortedId);
      }
    };
    final List<IncrementalIndexRow> rows = new ArrayList<>();
    for (Object value : values) {
      final int[] ids = indexer.processRowValsToUnsortedEncodedKeyComponent(value, true).getComponent();
      // Rows can have fewer dimensions than the index.
      final Object[] dims = value == null ? new Object[]{1L} : new Object[]{1L, ids};
      rows.add(new IncrementalIndexRow(0, dims, List.of()));
    }
    final SortedStringColumn column = new SortedStringColumn(indexer, 1, rows);
    // Only the third row has no value.
    Assertions.assertTrue(column.readRows(2, 4));
    Assertions.assertFalse(column.readRows(0, 2));
    return column;
  }

  private void assertIds(List<List<Integer>> expected, DimensionSelector selector)
  {
    for (int row = 0; row < expected.size(); row++) {
      offset.setCurrentOffset(row);
      final IndexedInts ids = selector.getRow();
      final IntArrayList actual = new IntArrayList();
      for (int i = 0; i < ids.size(); i++) {
        actual.add(ids.get(i));
      }
      Assertions.assertEquals(expected.get(row), actual);
    }
  }

  private static void assertRows(List<Integer> expected, BitmapValues rows)
  {
    Assertions.assertEquals(expected.size(), rows.size());
    Assertions.assertEquals(expected, new IntArrayList(IntIterators.unwrap(rows.iterator())));
  }
}
