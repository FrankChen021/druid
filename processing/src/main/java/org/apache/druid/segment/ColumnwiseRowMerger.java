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
 * After that every column is written on its own by {@link #writeTime}, {@link #writeMetric} or {@link #writeDimension},
 * which can be called by different threads at the same time.
 */
class ColumnwiseRowMerger
{
  /**
   * Number of rows after which a column checks if it has to stop.
   */
  private static final int CHECK_STOPPED_ROWS = 1024;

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
   * Returns the minimum and the maximum timestamp.
   */
  long[] writeTime(GenericColumnSerializer writer) throws IOException
  {
    long minTime = Long.MAX_VALUE;
    long maxTime = Long.MIN_VALUE;
    try (Closer closer = Closer.create()) {
      final ColumnReader reader = new ColumnReader(ColumnHolder.TIME_COLUMN_NAME, dimensionNames, closer);
      while (reader.moveToNext()) {
        if (!reader.isRolledUp()) {
          final ColumnValueSelector<?> selector = reader.getSelector();
          final long timestamp = selector.getLong();
          minTime = Math.min(minTime, timestamp);
          maxTime = Math.max(maxTime, timestamp);
          writer.serialize(selector);
        }
      }
    }
    return new long[]{minTime, maxTime};
  }

  /**
   * @param rollupAggregator combines the values of rows that are rolled up, null if there is no rollup
   */
  void writeMetric(String metric, GenericColumnSerializer writer, @Nullable AggregatorFactory rollupAggregator)
      throws IOException
  {
    try (Closer closer = Closer.create()) {
      final ColumnReader reader = new ColumnReader(metric, metricNames, closer);
      if (rollupAggregator == null) {
        while (reader.moveToNext()) {
          writer.serialize(reader.getSelector());
        }
        return;
      }

      final AggregateCombiner combiner = rollupAggregator.makeNullableAggregateCombiner();
      boolean combined = false;
      while (reader.moveToNext()) {
        if (reader.isRolledUp()) {
          combiner.fold(reader.getSelector());
        } else if (reader.isNextRolledUp()) {
          combiner.reset(reader.getSelector());
          combined = true;
        } else {
          writer.serialize(reader.getSelector());
        }
        if (combined && !reader.isNextRolledUp()) {
          writer.serialize(combiner);
          combined = false;
        }
      }
    }
  }

  void writeDimension(String dimension, DimensionMergerV9 merger) throws IOException
  {
    if (!merger.hasOnlyNulls()) {
      try (Closer closer = Closer.create()) {
        final ColumnReader reader = new ColumnReader(dimension, dimensionNames, closer);
        reader.convertSelectors(merger);
        while (reader.moveToNext()) {
          if (!reader.isRolledUp()) {
            merger.processMergedRow(reader.getSelector());
          }
        }
      }
    }
    merger.writeIndexes(rowNumConversions);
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
      if (inputRow % CHECK_STOPPED_ROWS == 0) {
        taskRunner.checkStopped();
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
