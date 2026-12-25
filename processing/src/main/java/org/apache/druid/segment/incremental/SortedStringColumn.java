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

import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntIterators;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.filter.DruidPredicateFactory;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.AbstractDimensionSelector;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.StringDimensionIndexer;
import org.apache.druid.segment.data.ArrayBasedIndexedInts;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.data.SingleIndexedInt;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.List;

/**
 * The values of a string dimension for {@link IncrementalIndexAdapter}, in arrays with the order of the persisted rows.
 *
 * First {@link #readRows} is called for all rows.
 * The values are converted to ids of the sorted dictionary when they are first used,
 * so that this is done by the thread that writes the column.
 *
 * The converted ids are released after the last step of writing the column. With bitmap indexes,
 * this is when the rows of the last id are read, otherwise when the closer of the selector is closed.
 * The ids are made again from the rows if they are still needed after that.
 */
class SortedStringColumn
{
  /**
   * For rows without a value, if the column has no rows with multiple values.
   */
  private static final int NO_ID = -1;

  private final StringDimensionIndexer indexer;
  private final int dimIndex;
  private final List<IncrementalIndexRow> rows;
  private final boolean hasMultipleValues;

  /**
   * One id of the unsorted dictionary per row, which can be {@link #NO_ID}, until they are converted to {@link #ids}.
   * Null if the column has rows with multiple values, which are only read for the conversion.
   */
  @Nullable
  private int[] unsortedIds;

  /**
   * Ids of the sorted dictionary for all rows, one row after the other.
   */
  @Nullable
  private int[] ids;

  /**
   * For each row, the end of its ids in {@link #ids}. Null if there is one element per row, which can be {@link #NO_ID}.
   */
  @Nullable
  private int[] rowEnds;

  /**
   * The rows of each id in ascending order, from {@link #rowStarts} to {@link #rowStops} of the id.
   */
  @Nullable
  private int[] rowsById;
  @Nullable
  private int[] rowStarts;
  @Nullable
  private int[] rowStops;

  SortedStringColumn(StringDimensionIndexer indexer, int dimIndex, List<IncrementalIndexRow> rows)
  {
    this.indexer = indexer;
    this.dimIndex = dimIndex;
    this.rows = rows;
    this.hasMultipleValues = indexer.getColumnCapabilities().hasMultipleValues().isTrue();
    this.unsortedIds = hasMultipleValues ? null : new int[rows.size()];
  }

  /**
   * Must be called for all rows before the values are used. Several threads can read different rows at the same time.
   *
   * @return whether any of the rows from start to end has no value
   */
  boolean readRows(int start, int end)
  {
    boolean hasMissingValues = false;
    for (int row = start; row < end; row++) {
      final int[] unsortedRowIds = getUnsortedRowIds(row);
      hasMissingValues |= unsortedRowIds == null;
      if (unsortedIds != null) {
        unsortedIds[row] = unsortedRowIds == null || unsortedRowIds.length == 0 ? NO_ID : unsortedRowIds[0];
      }
    }
    return hasMissingValues;
  }

  @Nullable
  private int[] getUnsortedRowIds(int row)
  {
    final Object[] dims = rows.get(row).getDims();
    return dimIndex < dims.length ? (int[]) dims[dimIndex] : null;
  }

  /**
   * Makes a selector that only supports {@link DimensionSelector#getRow()}, with ids of the sorted dictionary.
   */
  DimensionSelector makeSelector(ReadableOffset rowOffset, Closer closer)
  {
    makeIds();
    if (!indexer.getColumnCapabilities().hasBitmapIndexes()) {
      closer.register(this::release);
    }
    final int[] ids = this.ids;
    final int[] rowEnds = this.rowEnds;
    if (rowEnds == null) {
      final SingleIndexedInt row = new SingleIndexedInt();
      return new RowSelector()
      {
        @Override
        public IndexedInts getRow()
        {
          // Null is the first value of the sorted dictionary.
          row.setValue(Math.max(0, ids[rowOffset.getOffset()]));
          return row;
        }
      };
    }

    final ArrayBasedIndexedInts row = new ArrayBasedIndexedInts();
    return new RowSelector()
    {
      @Override
      public IndexedInts getRow()
      {
        final int rowNum = rowOffset.getOffset();
        final int start = rowNum == 0 ? 0 : rowEnds[rowNum - 1];
        final int size = rowEnds[rowNum] - start;
        row.ensureSize(size);
        for (int i = 0; i < size; i++) {
          row.setValue(i, ids[start + i]);
        }
        row.setSize(size);
        return row;
      }
    };
  }

  /**
   * Returns the rows that contain a value. Rows without a value are not part of the rows of null.
   */
  BitmapValues getBitmapValues(int sortedId)
  {
    final int cardinality = indexer.getCardinality();
    if (sortedId < 0 || sortedId >= cardinality) {
      return BitmapValues.EMPTY;
    }
    makeRowsById();
    final int[] rowsById = this.rowsById;
    final int start = rowStarts[sortedId];
    final int size = rowStops[sortedId] - start;
    if (sortedId == cardinality - 1) {
      release();
    }
    return new BitmapValues()
    {
      @Override
      public int size()
      {
        return size;
      }

      @Override
      public IntIterator iterator()
      {
        return IntIterators.wrap(rowsById, start, size);
      }
    };
  }

  /**
   * Releases the converted ids. Selectors and {@link BitmapValues} that were made before can still be used.
   */
  private void release()
  {
    ids = null;
    rowEnds = null;
    rowsById = null;
    rowStarts = null;
    rowStops = null;
  }

  private void makeIds()
  {
    if (ids != null) {
      return;
    }

    final int[] sortedIds = new int[indexer.getCardinality()];
    for (int unsortedId = 0; unsortedId < sortedIds.length; unsortedId++) {
      sortedIds[unsortedId] = indexer.getSortedEncodedValueFromUnsorted(unsortedId);
    }

    final int numRows = rows.size();
    if (hasMultipleValues) {
      int numIds = 0;
      rowEnds = new int[numRows];
      for (int row = 0; row < numRows; row++) {
        final int[] unsortedRowIds = getUnsortedRowIds(row);
        numIds += unsortedRowIds == null ? 0 : unsortedRowIds.length;
        rowEnds[row] = numIds;
      }
      ids = new int[numIds];
      int i = 0;
      for (int row = 0; row < numRows; row++) {
        final int[] unsortedRowIds = getUnsortedRowIds(row);
        if (unsortedRowIds != null) {
          for (int unsortedId : unsortedRowIds) {
            ids[i++] = sortedIds[unsortedId];
          }
        }
      }
    } else {
      if (unsortedIds == null) {
        // They were converted and released before.
        unsortedIds = new int[numRows];
        readRows(0, numRows);
      }
      ids = unsortedIds;
      unsortedIds = null;
      for (int row = 0; row < numRows; row++) {
        if (ids[row] != NO_ID) {
          ids[row] = sortedIds[ids[row]];
        }
      }
    }
  }

  /**
   * Sorts the rows by id, with a counting sort.
   */
  private void makeRowsById()
  {
    if (rowsById != null) {
      return;
    }
    makeIds();

    final int cardinality = indexer.getCardinality();
    rowStarts = new int[cardinality + 1];
    for (int id : ids) {
      if (id != NO_ID) {
        rowStarts[id + 1]++;
      }
    }
    for (int id = 0; id < cardinality; id++) {
      rowStarts[id + 1] += rowStarts[id];
    }

    rowStops = Arrays.copyOf(rowStarts, cardinality);
    rowsById = new int[rowStarts[cardinality]];
    final int numRows = rowEnds == null ? ids.length : rowEnds.length;
    int i = 0;
    for (int row = 0; row < numRows; row++) {
      final int rowEnd = rowEnds == null ? row + 1 : rowEnds[row];
      for (; i < rowEnd; i++) {
        final int id = ids[i];
        // A row can contain the same value more than once.
        if (id != NO_ID && (rowStops[id] == rowStarts[id] || rowsById[rowStops[id] - 1] != row)) {
          rowsById[rowStops[id]++] = row;
        }
      }
    }
  }

  private abstract static class RowSelector extends AbstractDimensionSelector
  {
    @Override
    public ValueMatcher makeValueMatcher(@Nullable String value)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public ValueMatcher makeValueMatcher(DruidPredicateFactory predicateFactory)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getValueCardinality()
    {
      throw new UnsupportedOperationException();
    }

    @Nullable
    @Override
    public String lookupName(int id)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean nameLookupPossibleInAdvance()
    {
      throw new UnsupportedOperationException();
    }

    @Nullable
    @Override
    public IdLookup idLookup()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public Class<?> classOfObject()
    {
      return Object.class;
    }

    @Override
    public void inspectRuntimeShape(RuntimeShapeInspector inspector)
    {
      // nothing to inspect
    }
  }
}
