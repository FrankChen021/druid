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

import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.aggregation.AggregateCombiner;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.nested.NestedRowWriter;
import org.apache.druid.segment.nested.StructuredData;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.IntBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Merges the rows of several {@link ColumnarIndexableAdapter} column by column.
 *
 * {@link #setRowOrder} finds out the order of the merged rows once, on the calling thread.
 * After that every column has its own {@link ColumnWriter},
 * and {@link #write} can be called by different threads at the same time for different columns.
 */
class ColumnwiseRowMerger
{
  /**
   * Number of rows after which {@link #setRowOrder} checks if it has to stop.
   */
  private static final int CHECK_STOPPED_ROWS = 1024;

  /**
   * Number of rows that {@link #write} writes for one column before it continues with the next one.
   */
  private static final int ROWS_PER_BLOCK = 64;

  private final List<ColumnarIndexableAdapter> adapters;
  private final List<Set<String>> dimensionNames = new ArrayList<>();
  private final List<Set<String>> metricNames = new ArrayList<>();
  private final ColumnTaskRunner taskRunner;

  /**
   * For each input row in merged order, the index of its adapter, or ~index if the row is rolled up into the one before.
   * The rows of one adapter are always in their original order. Null if the rows are those of the only adapter.
   */
  @Nullable
  private int[] adapterIndexes;

  @Nullable
  private List<IntBuffer> rowNumConversions;

  private int numInputRows;
  private int numMergedRows;

  /**
   * Starts with the row order of a single adapter without rollup.
   */
  ColumnwiseRowMerger(List<ColumnarIndexableAdapter> adapters, ColumnTaskRunner taskRunner)
  {
    this.adapters = adapters;
    this.taskRunner = taskRunner;
    this.numInputRows = adapters.get(0).getNumRows();
    this.numMergedRows = numInputRows;
    for (ColumnarIndexableAdapter adapter : adapters) {
      dimensionNames.add(ImmutableSet.copyOf(adapter.getDimensionNames(true)));
      metricNames.add(ImmutableSet.copyOf(adapter.getMetricNames()));
    }
  }

  /**
   * Reads all rows of the iterator, and keeps their order.
   *
   * @param rollup whether rows with the same timestamp and dimensions become one row,
   *               the comparisons are the same as those of {@link RowCombiningTimeAndDimsIterator}
   */
  void setRowOrder(MergingRowIterator rowIterator, boolean rollup)
  {
    final List<IntBuffer> conversions = new ArrayList<>(adapters.size());
    int maxInputRows = 0;
    for (ColumnarIndexableAdapter adapter : adapters) {
      final int[] conversion = new int[adapter.getNumRows()];
      Arrays.fill(conversion, IndexMerger.INVALID_ROW);
      conversions.add(IntBuffer.wrap(conversion));
      maxInputRows = Math.addExact(maxInputRows, conversion.length);
    }

    final int[] indexes = new int[maxInputRows];
    int inputRow = 0;
    int mergedRow = -1;
    while (rowIterator.moveToNext()) {
      if (inputRow % CHECK_STOPPED_ROWS == 0) {
        taskRunner.checkStopped();
      }
      final RowPointer pointer = rowIterator.getPointer();
      final int adapterIndex = pointer.getIndexNum();
      if (rollup && inputRow > 0 && !rowIterator.hasTimeAndDimsChangedSinceMark()) {
        indexes[inputRow] = ~adapterIndex;
      } else {
        indexes[inputRow] = adapterIndex;
        mergedRow++;
        if (rollup) {
          rowIterator.mark();
        }
      }
      conversions.get(adapterIndex).put(pointer.getRowNum(), mergedRow);
      inputRow++;
    }

    adapterIndexes = indexes;
    rowNumConversions = conversions;
    numInputRows = inputRow;
    numMergedRows = mergedRow + 1;
  }

  int getNumMergedRows()
  {
    return numMergedRows;
  }

  /**
   * For each adapter, the merged row number of each of its rows. Null if the row numbers do not change.
   */
  @Nullable
  List<IntBuffer> getRowNumConversions()
  {
    return rowNumConversions;
  }

  /**
   * Writes all rows of the given columns, a block of rows at a time.
   * If the adapters are {@link ColumnarIndexableAdapter#isRowBased() row based},
   * the rows of a block stay in the CPU cache until all these columns are written.
   */
  void write(List<ColumnWriter> writers) throws IOException
  {
    try (Closer closer = Closer.create()) {
      for (ColumnWriter writer : writers) {
        writer.open(closer);
      }
      for (int remainingRows = numInputRows; remainingRows > 0; remainingRows -= ROWS_PER_BLOCK) {
        taskRunner.checkStopped();
        for (ColumnWriter writer : writers) {
          writer.writeBlock();
        }
      }
    }
    for (ColumnWriter writer : writers) {
      writer.finish();
    }
  }

  /**
   * Writes one column. These methods are all called by the same thread, but not by the one that made the object.
   */
  abstract static class ColumnWriter
  {
    /**
     * Null before {@link #open} and after {@link #finish}, and if the column has only nulls, which are not written.
     */
    @Nullable
    ColumnReader reader;

    /**
     * @param closer for resources that must be released after the last row
     */
    abstract void open(Closer closer);

    /**
     * Writes the next {@link #ROWS_PER_BLOCK} rows, or all remaining ones if there are fewer.
     */
    abstract void writeBlock() throws IOException;

    /**
     * Called after the last row.
     */
    void finish() throws IOException
    {
      // It can hold all values of the column, but this object is referenced until all columns are written.
      reader = null;
    }
  }

  class TimeWriter extends ColumnWriter
  {
    private final GenericColumnSerializer serializer;
    private long minTime = Long.MAX_VALUE;
    private long maxTime = Long.MIN_VALUE;

    TimeWriter(GenericColumnSerializer serializer)
    {
      this.serializer = serializer;
    }

    @Override
    void open(Closer closer)
    {
      reader = new ColumnReader(ColumnHolder.TIME_COLUMN_NAME, dimensionNames, closer);
    }

    @Override
    void writeBlock() throws IOException
    {
      for (int i = 0; i < ROWS_PER_BLOCK && reader.moveToNext(); i++) {
        if (!reader.isRolledUp()) {
          final ColumnValueSelector<?> selector = reader.getSelector();
          final long timestamp = selector.getLong();
          minTime = Math.min(minTime, timestamp);
          maxTime = Math.max(maxTime, timestamp);
          serializer.serialize(selector);
        }
      }
    }

    /**
     * The minimum and the maximum timestamp can be read by the calling thread when all columns are written.
     */
    long getMinTime()
    {
      return minTime;
    }

    long getMaxTime()
    {
      return maxTime;
    }
  }

  class DimensionWriter extends ColumnWriter
  {
    private final String dimension;
    private final DimensionMergerV9 merger;

    DimensionWriter(String dimension, DimensionMergerV9 merger)
    {
      this.dimension = dimension;
      this.merger = merger;
    }

    @Override
    void open(Closer closer)
    {
      if (!merger.hasOnlyNulls()) {
        reader = new ColumnReader(dimension, dimensionNames, closer);
        reader.convertSelectors(merger);
      }
    }

    @Override
    void writeBlock() throws IOException
    {
      if (reader == null) {
        return;
      }
      for (int i = 0; i < ROWS_PER_BLOCK && reader.moveToNext(); i++) {
        if (!reader.isRolledUp()) {
          merger.processMergedRow(reader.getSelector());
        }
      }
    }

    @Override
    void finish() throws IOException
    {
      super.finish();
      merger.writeIndexes(rowNumConversions);
    }
  }

  /**
   * Writes a part of a column with nested data, see {@link AutoTypeColumnMerger#splitNestedRows}.
   */
  class NestedDataWriter extends ColumnWriter
  {
    private final String dimension;
    private final NestedRowWriter rowWriter;

    NestedDataWriter(String dimension, NestedRowWriter rowWriter)
    {
      this.dimension = dimension;
      this.rowWriter = rowWriter;
    }

    @Override
    void open(Closer closer)
    {
      reader = new ColumnReader(dimension, dimensionNames, closer);
    }

    @Override
    void writeBlock() throws IOException
    {
      for (int i = 0; i < ROWS_PER_BLOCK && reader.moveToNext(); i++) {
        if (!reader.isRolledUp()) {
          rowWriter.addRow(StructuredData.wrap(reader.getSelector().getObject()));
        }
      }
    }
  }

  class MetricWriter extends ColumnWriter
  {
    private final String metric;
    private final GenericColumnSerializer serializer;
    @Nullable
    private final AggregatorFactory rollupAggregator;
    @Nullable
    private AggregateCombiner<?> combiner;
    /**
     * Whether the combiner has the value of the current merged row, which can continue in the next block.
     */
    private boolean combined = false;

    /**
     * @param rollupAggregator combines the values of rows that are rolled up, null if there is no rollup
     */
    MetricWriter(String metric, GenericColumnSerializer serializer, @Nullable AggregatorFactory rollupAggregator)
    {
      this.metric = metric;
      this.serializer = serializer;
      this.rollupAggregator = rollupAggregator;
    }

    @Override
    void open(Closer closer)
    {
      reader = new ColumnReader(metric, metricNames, closer);
      combiner = rollupAggregator == null ? null : rollupAggregator.makeNullableAggregateCombiner();
    }

    @Override
    void writeBlock() throws IOException
    {
      if (combiner == null) {
        for (int i = 0; i < ROWS_PER_BLOCK && reader.moveToNext(); i++) {
          serializer.serialize(reader.getSelector());
        }
      } else {
        writeRolledUpBlock();
      }
    }

    private void writeRolledUpBlock() throws IOException
    {
      for (int i = 0; i < ROWS_PER_BLOCK && reader.moveToNext(); i++) {
        if (reader.isRolledUp()) {
          combiner.fold(reader.getSelector());
        } else if (reader.isNextRolledUp()) {
          combiner.reset(reader.getSelector());
          combined = true;
        } else {
          serializer.serialize(reader.getSelector());
        }
        if (combined && !reader.isNextRolledUp()) {
          serializer.serialize(combiner);
          combined = false;
        }
      }
    }

    @Override
    void finish() throws IOException
    {
      super.finish();
      combiner = null;
    }
  }

  /**
   * Reads one column of all adapters in the order of the merged rows.
   */
  private class ColumnReader
  {
    private final ColumnValueSelector<?>[] selectors = new ColumnValueSelector[adapters.size()];
    private final SimpleAscendingOffset[] offsets = new SimpleAscendingOffset[adapters.size()];
    private int inputRow = -1;
    private int adapterIndex;

    /**
     * @param columnNames names of the columns of each adapter, the values of missing columns are null
     */
    ColumnReader(String columnName, List<Set<String>> columnNames, Closer closer)
    {
      for (int i = 0; i < selectors.length; i++) {
        final ColumnarIndexableAdapter adapter = adapters.get(i);
        offsets[i] = new SimpleAscendingOffset(adapter.getNumRows());
        offsets[i].setCurrentOffset(-1);
        selectors[i] = columnNames.get(i).contains(columnName)
                       ? adapter.makeColumnSelector(columnName, offsets[i], closer)
                       : NilColumnValueSelector.instance();
      }
    }

    void convertSelectors(DimensionMergerV9 merger)
    {
      for (int i = 0; i < selectors.length; i++) {
        selectors[i] = merger.convertSortedSegmentRowValuesToMergedRowValues(i, selectors[i]);
      }
    }

    boolean moveToNext()
    {
      inputRow++;
      if (inputRow == numInputRows) {
        return false;
      }
      if (adapterIndexes != null) {
        final int index = adapterIndexes[inputRow];
        adapterIndex = index < 0 ? ~index : index;
      }
      offsets[adapterIndex].increment();
      return true;
    }

    ColumnValueSelector<?> getSelector()
    {
      return selectors[adapterIndex];
    }

    /**
     * Whether the current row is rolled up into the one before.
     */
    boolean isRolledUp()
    {
      return adapterIndexes != null && adapterIndexes[inputRow] < 0;
    }

    /**
     * Whether the row after the current one is rolled up into the current one.
     */
    boolean isNextRolledUp()
    {
      return adapterIndexes != null && inputRow + 1 < numInputRows && adapterIndexes[inputRow + 1] < 0;
    }
  }
}
