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
import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntIterators;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.filter.DruidPredicateFactory;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.AbstractDimensionSelector;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.DimensionIndexer;
import org.apache.druid.segment.DoubleColumnSelector;
import org.apache.druid.segment.FloatColumnSelector;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.LongColumnSelector;
import org.apache.druid.segment.StringDimensionIndexer;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.IndexedInts;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.BitSet;
import java.util.function.IntSupplier;

/**
 * The values of one column of a {@link ColumnarIncrementalIndex}, in primitive arrays.
 * Rows are numbered in the order in which they were added.
 */
abstract class BufferedColumn
{
  private static final int INITIAL_PAGE_SIZE = 16;
  private static final int PAGE_BITS = 15;
  private static final int PAGE_SIZE = 1 << PAGE_BITS;
  private static final int PAGE_MASK = PAGE_SIZE - 1;

  /**
   * @param indexer indexer of a dimension, or null for a metric and for the time column
   */
  static BufferedColumn create(ColumnType type, @Nullable DimensionIndexer<?, ?, ?> indexer)
  {
    switch (type.getType()) {
      case STRING:
        return new StringColumn((StringDimensionIndexer) indexer);
      case LONG:
        return new LongColumn(indexer);
      case FLOAT:
        return new FloatColumn(indexer);
      case DOUBLE:
        return new DoubleColumn(indexer);
      default:
        throw DruidException.defensive("Unsupported column type[%s]", type);
    }
  }

  /**
   * Adds the value of the next row.
   *
   * @param row   number of the row, one more than that of the previous call. For a string column,
   *              the first call may skip rows, which then have no value.
   * @param value for a dimension, what its {@link DimensionIndexer} made of the value
   */
  abstract void add(int row, @Nullable Object value);

  /**
   * Compares the values of two rows in segment order.
   */
  abstract int compare(int row1, int row2);

  abstract ColumnValueSelector<?> makeSelector(IntSupplier row);

  abstract long sizeInBytes();

  /**
   * String column, which stores dictionary ids.
   * {@link #sortDictionary()} replaces them by the positions of the values in the sorted dictionary,
   * as segments have them. That is also what makes them comparable.
   */
  static class StringColumn extends BufferedColumn
  {
    /**
     * Marks a row that did not have the dimension at all. Same as null in the segment, but sorted before it.
     */
    private static final int MISSING = -1;
    /**
     * Memory per distinct value that is needed only while persisting: the value and its id in sorted order,
     * its sorted position, and where its rows start and end in {@link RowsByValue}.
     */
    private static final int PERSIST_BYTES_PER_VALUE = 5 * Integer.BYTES;

    private final StringDimensionIndexer indexer;
    private final boolean hasBitmapIndexes;
    /**
     * For a row with one value, its id. For a row with any other number of values, their position in {@link #multiValues},
     * as -2 for position 0, -3 for position 1 and so on.
     */
    private final IntPages ids = new IntPages();
    /**
     * For each row that does not have exactly one value: the number of values, followed by their ids.
     */
    private final IntArrayList multiValues = new IntArrayList(0);
    private int numRows = 0;
    private boolean sorted = false;
    @Nullable
    private volatile RowsByValue rowsByValue = null;

    StringColumn(StringDimensionIndexer indexer)
    {
      this.indexer = indexer;
      this.hasBitmapIndexes = indexer.getColumnCapabilities().hasBitmapIndexes();
    }

    @Override
    void add(int row, @Nullable Object value)
    {
      for (; numRows < row; numRows++) {
        ids.set(numRows, MISSING);
      }
      final int[] rowIds = (int[]) value;
      if (rowIds == null) {
        // Makes sure that the dictionary contains null.
        indexer.setSparseIndexed();
        ids.set(row, MISSING);
      } else if (rowIds.length == 1) {
        ids.set(row, rowIds[0]);
      } else {
        ids.set(row, -2 - multiValues.size());
        multiValues.add(rowIds.length);
        multiValues.addElements(multiValues.size(), rowIds);
      }
      numRows = row + 1;
    }

    /**
     * Must be called after the last row was added, and before anything but {@link #add} and {@link #sizeInBytes}.
     */
    synchronized void sortDictionary()
    {
      if (sorted) {
        return;
      }
      final int[] sortedIds = new int[indexer.getCardinality()];
      for (int id = 0; id < sortedIds.length; id++) {
        sortedIds[id] = indexer.getSortedEncodedValueFromUnsorted(id);
      }
      for (int row = 0; row < numRows; row++) {
        final int id = ids.get(row);
        if (id >= 0) {
          ids.set(row, sortedIds[id]);
        }
      }
      int position = 0;
      while (position < multiValues.size()) {
        final int numValues = multiValues.getInt(position++);
        for (int i = 0; i < numValues; i++) {
          multiValues.set(position, sortedIds[multiValues.getInt(position)]);
          position++;
        }
      }
      sorted = true;
    }

    /**
     * Number of values of a row, given its element of {@link #ids}.
     */
    private int numValues(int id)
    {
      return id >= 0 ? 1 : id == MISSING ? 0 : multiValues.getInt(-2 - id);
    }

    /**
     * One of the values of a row, given its element of {@link #ids}. If the row has no values, returns null,
     * which is the first value of the dictionary in this case.
     */
    private int getValue(int id, int index)
    {
      return id >= 0 ? id : numValues(id) == 0 ? 0 : multiValues.getInt(-1 - id + index);
    }

    /**
     * Same order as {@link StringDimensionIndexer#compareUnsortedEncodedKeyComponents}.
     */
    @Override
    int compare(int row1, int row2)
    {
      final int id1 = ids.get(row1);
      final int id2 = ids.get(row2);
      if (id1 >= MISSING && id2 >= MISSING) {
        return Integer.compare(id1, id2);
      }
      if (id1 == MISSING || id2 == MISSING) {
        return id1 == MISSING ? -1 : 1;
      }

      final int numValues1 = numValues(id1);
      final int numValues2 = numValues(id2);
      if (numValues1 + numValues2 == 1 && getValue(numValues1 == 1 ? id1 : id2, 0) == 0) {
        // [] is equal to [null], and null is the first value of a dictionary that has it.
        return 0;
      }
      for (int i = 0; i < Math.min(numValues1, numValues2); i++) {
        final int result = Integer.compare(getValue(id1, i), getValue(id2, i));
        if (result != 0) {
          return result;
        }
      }
      return Integer.compare(numValues1, numValues2);
    }

    boolean canEncodeDictionary()
    {
      return indexer.canEncodeDictionary();
    }

    /**
     * Rows with a value, given as its position in the sorted dictionary. Positions must be passed in ascending order.
     * Null includes the rows without a value, as it does in segments.
     *
     * @param sortedRows rows in segment order
     */
    BitmapValues getBitmapValues(int value, int[] sortedRows)
    {
      if (!hasBitmapIndexes) {
        return BitmapValues.EMPTY;
      }
      RowsByValue rows = rowsByValue;
      if (rows == null) {
        rows = new RowsByValue(this, sortedRows);
        rowsByValue = rows;
      }
      if (value == getCardinality() - 1) {
        // This was the last value, so do not hold on to the memory.
        rowsByValue = null;
      }
      return rows.get(value);
    }

    @Override
    ColumnValueSelector<?> makeSelector(IntSupplier row)
    {
      final boolean hasMultipleValues = indexer.getColumnCapabilities().hasMultipleValues().isTrue();
      final IndexedInts values = new IndexedInts()
      {
        @Override
        public int size()
        {
          // Without multiple values, each row must have one, so an absent value is null.
          return hasMultipleValues ? numValues(ids.get(row.getAsInt())) : 1;
        }

        @Override
        public int get(int index)
        {
          return getValue(ids.get(row.getAsInt()), index);
        }

        @Override
        public void inspectRuntimeShape(RuntimeShapeInspector inspector)
        {
          // nothing to inspect
        }
      };
      return new AbstractDimensionSelector()
      {
        @Override
        public IndexedInts getRow()
        {
          return values;
        }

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
          return indexer.getCardinality();
        }

        @Nullable
        @Override
        public String lookupName(int id)
        {
          return indexer.getSortedIndexedValues().get(id);
        }

        @Override
        public boolean nameLookupPossibleInAdvance()
        {
          return true;
        }

        @Nullable
        @Override
        public IdLookup idLookup()
        {
          return null;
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
      };
    }

    @Override
    long sizeInBytes()
    {
      return ids.sizeInBytes()
             // The rows by value need as much memory again while persisting.
             + 2L * multiValues.elements().length * Integer.BYTES
             + indexer.getDictionarySizeInBytes()
             + (long) indexer.getCardinality() * PERSIST_BYTES_PER_VALUE;
    }

    int getCardinality()
    {
      return indexer.getCardinality();
    }
  }

  /**
   * The rows of each value of a string column, in segment order. Made by counting sort, so without a bitmap per value.
   */
  private static class RowsByValue
  {
    /**
     * Rows of the first value, then those of the second value and so on.
     */
    private final int[] rows;
    private final int[] starts;
    private final int[] ends;

    RowsByValue(StringColumn column, int[] sortedRows)
    {
      starts = new int[column.getCardinality() + 1];
      for (final int row : sortedRows) {
        final int id = column.ids.get(row);
        for (int i = 0; i < Math.max(1, column.numValues(id)); i++) {
          starts[column.getValue(id, i) + 1]++;
        }
      }
      for (int value = 1; value < starts.length; value++) {
        starts[value] += starts[value - 1];
      }

      rows = new int[starts[starts.length - 1]];
      ends = Arrays.copyOf(starts, starts.length - 1);
      for (int i = 0; i < sortedRows.length; i++) {
        final int id = column.ids.get(sortedRows[i]);
        for (int j = 0; j < Math.max(1, column.numValues(id)); j++) {
          final int value = column.getValue(id, j);
          // A row may have the same value more than once.
          if (ends[value] == starts[value] || rows[ends[value] - 1] != i) {
            rows[ends[value]++] = i;
          }
        }
      }
    }

    BitmapValues get(int value)
    {
      return new BitmapValues()
      {
        @Override
        public int size()
        {
          return ends[value] - starts[value];
        }

        @Override
        public IntIterator iterator()
        {
          return IntIterators.wrap(rows, starts[value], size());
        }
      };
    }
  }

  private abstract static class NumericColumn extends BufferedColumn
  {
    @Nullable
    private final DimensionIndexer<?, ?, ?> indexer;
    /**
     * Rows without a value, or null while there are none.
     */
    @Nullable
    private BitSet nulls = null;

    NumericColumn(@Nullable DimensionIndexer<?, ?, ?> indexer)
    {
      this.indexer = indexer;
    }

    @Override
    void add(int row, @Nullable Object value)
    {
      if (value == null) {
        if (nulls == null) {
          nulls = new BitSet();
          if (indexer != null) {
            // The indexer does not know about a null that comes from a value it could not parse.
            indexer.setSparseIndexed();
          }
        }
        nulls.set(row);
      }
      set(row, value == null ? 0 : (Number) value);
    }

    final boolean isNull(int row)
    {
      return nulls != null && nulls.get(row);
    }

    @Override
    final int compare(int row1, int row2)
    {
      if (nulls != null) {
        final boolean isNull1 = nulls.get(row1);
        final boolean isNull2 = nulls.get(row2);
        if (isNull1 || isNull2) {
          return Boolean.compare(isNull2, isNull1);
        }
      }
      return compareValues(row1, row2);
    }

    @Override
    long sizeInBytes()
    {
      return nulls == null ? 0 : nulls.size() / Byte.SIZE;
    }

    abstract void set(int row, Number value);

    abstract int compareValues(int row1, int row2);
  }

  static class LongColumn extends NumericColumn
  {
    private final LongPages values = new LongPages();

    LongColumn(@Nullable DimensionIndexer<?, ?, ?> indexer)
    {
      super(indexer);
    }

    long get(int row)
    {
      return values.get(row);
    }

    @Override
    void set(int row, Number value)
    {
      set(row, value.longValue());
    }

    void set(int row, long value)
    {
      values.set(row, value);
    }

    @Override
    int compareValues(int row1, int row2)
    {
      return Long.compare(values.get(row1), values.get(row2));
    }

    @Override
    long sizeInBytes()
    {
      return super.sizeInBytes() + values.sizeInBytes();
    }

    @Override
    ColumnValueSelector<?> makeSelector(IntSupplier row)
    {
      return new LongColumnSelector()
      {
        @Override
        public long getLong()
        {
          return values.get(row.getAsInt());
        }

        @Override
        public boolean isNull()
        {
          return LongColumn.this.isNull(row.getAsInt());
        }

        @Override
        public void inspectRuntimeShape(RuntimeShapeInspector inspector)
        {
          // nothing to inspect
        }
      };
    }
  }

  private static class FloatColumn extends NumericColumn
  {
    private final IntPages values = new IntPages();

    FloatColumn(@Nullable DimensionIndexer<?, ?, ?> indexer)
    {
      super(indexer);
    }

    private float get(int row)
    {
      return Float.intBitsToFloat(values.get(row));
    }

    @Override
    void set(int row, Number value)
    {
      values.set(row, Float.floatToRawIntBits(value.floatValue()));
    }

    @Override
    int compareValues(int row1, int row2)
    {
      return Float.compare(get(row1), get(row2));
    }

    @Override
    long sizeInBytes()
    {
      return super.sizeInBytes() + values.sizeInBytes();
    }

    @Override
    ColumnValueSelector<?> makeSelector(IntSupplier row)
    {
      return new FloatColumnSelector()
      {
        @Override
        public float getFloat()
        {
          return get(row.getAsInt());
        }

        @Override
        public boolean isNull()
        {
          return FloatColumn.this.isNull(row.getAsInt());
        }

        @Override
        public void inspectRuntimeShape(RuntimeShapeInspector inspector)
        {
          // nothing to inspect
        }
      };
    }
  }

  private static class DoubleColumn extends NumericColumn
  {
    private final LongPages values = new LongPages();

    DoubleColumn(@Nullable DimensionIndexer<?, ?, ?> indexer)
    {
      super(indexer);
    }

    private double get(int row)
    {
      return Double.longBitsToDouble(values.get(row));
    }

    @Override
    void set(int row, Number value)
    {
      values.set(row, Double.doubleToRawLongBits(value.doubleValue()));
    }

    @Override
    int compareValues(int row1, int row2)
    {
      return Double.compare(get(row1), get(row2));
    }

    @Override
    long sizeInBytes()
    {
      return super.sizeInBytes() + values.sizeInBytes();
    }

    @Override
    ColumnValueSelector<?> makeSelector(IntSupplier row)
    {
      return new DoubleColumnSelector()
      {
        @Override
        public double getDouble()
        {
          return get(row.getAsInt());
        }

        @Override
        public boolean isNull()
        {
          return DoubleColumn.this.isNull(row.getAsInt());
        }

        @Override
        public void inspectRuntimeShape(RuntimeShapeInspector inspector)
        {
          // nothing to inspect
        }
      };
    }
  }

  /**
   * Array of ints that grows by a page at a time.
   * Growing copies nothing but the first page, and it never leaves more than a page unused,
   * so a large buffer can be filled up to its memory limit.
   */
  private static class IntPages
  {
    private int[][] pages = {new int[INITIAL_PAGE_SIZE]};
    private long sizeInBytes = INITIAL_PAGE_SIZE * Integer.BYTES;

    int get(int index)
    {
      return pages[index >>> PAGE_BITS][index & PAGE_MASK];
    }

    /**
     * @param index at most one more than the highest index so far
     */
    void set(int index, int value)
    {
      final int page = index >>> PAGE_BITS;
      final int offset = index & PAGE_MASK;
      if (page == pages.length) {
        pages = Arrays.copyOf(pages, page + 1);
        pages[page] = new int[PAGE_SIZE];
        sizeInBytes += PAGE_SIZE * Integer.BYTES;
      } else if (offset == pages[page].length) {
        sizeInBytes += (long) offset * Integer.BYTES;
        pages[page] = Arrays.copyOf(pages[page], 2 * offset);
      }
      pages[page][offset] = value;
    }

    long sizeInBytes()
    {
      return sizeInBytes;
    }
  }

  /**
   * Same as {@link IntPages}, for longs.
   */
  private static class LongPages
  {
    private long[][] pages = {new long[INITIAL_PAGE_SIZE]};
    private long sizeInBytes = INITIAL_PAGE_SIZE * Long.BYTES;

    long get(int index)
    {
      return pages[index >>> PAGE_BITS][index & PAGE_MASK];
    }

    /**
     * @param index at most one more than the highest index so far
     */
    void set(int index, long value)
    {
      final int page = index >>> PAGE_BITS;
      final int offset = index & PAGE_MASK;
      if (page == pages.length) {
        pages = Arrays.copyOf(pages, page + 1);
        pages[page] = new long[PAGE_SIZE];
        sizeInBytes += PAGE_SIZE * Long.BYTES;
      } else if (offset == pages[page].length) {
        sizeInBytes += (long) offset * Long.BYTES;
        pages[page] = Arrays.copyOf(pages[page], 2 * offset);
      }
      pages[page][offset] = value;
    }

    long sizeInBytes()
    {
      return sizeInBytes;
    }
  }
}
