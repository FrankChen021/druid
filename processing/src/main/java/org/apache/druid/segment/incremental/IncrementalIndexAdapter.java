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
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.OrderBy;
import org.apache.druid.segment.AutoTypeColumnIndexer;
import org.apache.druid.segment.ColumnTaskRunner;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.ColumnarIndexableAdapter;
import org.apache.druid.segment.DimensionIndexer;
import org.apache.druid.segment.IndexableAdapter;
import org.apache.druid.segment.IntIteratorUtils;
import org.apache.druid.segment.Metadata;
import org.apache.druid.segment.StringDimensionIndexer;
import org.apache.druid.segment.TransformableRowIterator;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnFormat;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.CloseableIndexed;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.projections.TableClusterGroupSpec;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 */
public class IncrementalIndexAdapter implements ColumnarIndexableAdapter
{
  /**
   * Rows that a thread reads at once. This is so small that the rows stay in the CPU cache for all columns.
   */
  private static final int ROWS_PER_TASK = 1024;

  private final Interval dataInterval;
  private final IncrementalIndexRowSelector index;
  private final List<IncrementalIndexRow> sortedRows = new ArrayList<>();
  private final Map<String, DimensionAccessor> accessors;
  private final BitmapFactory bitmapFactory;

  /**
   * Reads the rows only on the calling thread.
   */
  public IncrementalIndexAdapter(Interval dataInterval, IncrementalIndexRowSelector index, BitmapFactory bitmapFactory)
  {
    this(dataInterval, index, bitmapFactory, null);
  }

  /**
   * @param taskRunner reads the rows with several threads, null to read them only on the calling thread
   */
  public IncrementalIndexAdapter(
      Interval dataInterval,
      IncrementalIndexRowSelector index,
      BitmapFactory bitmapFactory,
      @Nullable ColumnTaskRunner taskRunner
  )
  {
    this.dataInterval = dataInterval;
    this.index = index;
    this.bitmapFactory = bitmapFactory;

    for (IncrementalIndexRow row : index.getFacts().persistIterable()) {
      sortedRows.add(row);
    }
    accessors = index
        .getDimensions()
        .stream()
        .collect(
            Collectors.toMap(
                IncrementalIndex.DimensionDesc::getName,
                dimension -> new DimensionAccessor(dimension, sortedRows)
            )
        );

    processRows(taskRunner);
  }

  /**
   * Sometimes it's hard to tell whether one dimension contains a null value or not.
   * If one dimension had show a null or empty value explicitly, then yes, it contains
   * null value. But if one dimension's values are all non-null, it still early to say
   * this dimension does not contain null value. Consider a two row case, first row had
   * "dimA=1" and "dimB=2", the second row only had "dimA=3". To dimB, its value are "2" and
   * never showed a null or empty value. But when we combines these two rows, dimB is null
   * in row 2. So we should iterate all rows to determine whether one dimension contains
   * a null value.
   */
  private void processRows(@Nullable ColumnTaskRunner taskRunner)
  {
    final List<ColumnTaskRunner.ColumnTask> tasks = new ArrayList<>();
    for (int start = 0; start < sortedRows.size(); start += ROWS_PER_TASK) {
      final int firstRow = start;
      tasks.add(() -> readRows(firstRow, Math.min(firstRow + ROWS_PER_TASK, sortedRows.size())));
    }
    try {
      if (taskRunner != null) {
        taskRunner.run(tasks);
      } else {
        for (ColumnTaskRunner.ColumnTask task : tasks) {
          task.run();
        }
      }
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    for (DimensionAccessor accessor : accessors.values()) {
      if (accessor.hasMissingValues) {
        // Add 'null' to the dimension's dictionary.
        accessor.indexer.processRowValsToUnsortedEncodedKeyComponent(null, true);
      }
      if (accessor.invertedIndexes != null) {
        for (int rowNum = 0; rowNum < sortedRows.size(); rowNum++) {
          final Object value = getValue(rowNum, accessor.dimensionDesc.getIndex());
          if (value != null) {
            accessor.indexer.fillBitmapsFromUnsortedEncodedKeyComponent(
                value,
                rowNum,
                accessor.invertedIndexes,
                bitmapFactory
            );
          }
        }
      }
    }
  }

  /**
   * Reads the ids of string dimensions, and finds out which dimensions have missing values.
   */
  private void readRows(int start, int end)
  {
    for (DimensionAccessor accessor : accessors.values()) {
      boolean hasMissingValues = false;
      if (accessor.stringColumn != null) {
        hasMissingValues = accessor.stringColumn.readRows(start, end);
      } else {
        for (int rowNum = start; rowNum < end; rowNum++) {
          hasMissingValues |= getValue(rowNum, accessor.dimensionDesc.getIndex()) == null;
        }
      }
      if (hasMissingValues) {
        accessor.hasMissingValues = true;
      }
    }
  }

  @Nullable
  private Object getValue(int rowNum, int dimIndex)
  {
    final Object[] dims = sortedRows.get(rowNum).getDims();
    return dimIndex < dims.length ? dims[dimIndex] : null;
  }

  @Override
  public Interval getDataInterval()
  {
    return dataInterval;
  }

  @Override
  public boolean isRowBased()
  {
    return true;
  }

  @Override
  public int getNumRows()
  {
    // index.numRows() can be different from the number of rows that were read, for example if the index was closed.
    return sortedRows.size();
  }

  @Override
  public List<String> getDimensionNames(final boolean includeTime)
  {
    return index.getDimensionNames(includeTime);
  }

  @Override
  public List<String> getMetricNames()
  {
    return index.getMetricNames();
  }

  @Nullable
  @Override
  public <T extends Comparable<? super T>> CloseableIndexed<T> getDimValueLookup(String dimension)
  {
    final DimensionAccessor accessor = accessors.get(dimension);
    if (accessor == null) {
      return null;
    }

    final DimensionIndexer indexer = accessor.dimensionDesc.getIndexer();

    return indexer.getSortedIndexedValues();
  }

  @Nullable
  @Override
  public NestedColumnMergable getNestedColumnMergeables(String column)
  {
    final DimensionAccessor accessor = accessors.get(column);
    if (accessor == null) {
      return null;
    }

    final DimensionIndexer indexer = accessor.dimensionDesc.getIndexer();

    if (indexer instanceof AutoTypeColumnIndexer) {
      AutoTypeColumnIndexer autoIndexer = (AutoTypeColumnIndexer) indexer;
      return new NestedColumnMergable(
          autoIndexer.getSortedValueLookups(),
          autoIndexer.getFieldTypeInfo(),
          autoIndexer.getLogicalType().equals(ColumnType.NESTED_DATA),
          autoIndexer.isConstant(),
          autoIndexer.getConstantValue()
      );
    }
    return null;
  }

  @Override
  public TransformableRowIterator getRows()
  {
    return new IncrementalIndexRowIterator(index, sortedRows);
  }

  @Override
  public ColumnValueSelector<?> makeColumnSelector(String columnName, ReadableOffset rowOffset, Closer closer)
  {
    final DimensionAccessor accessor = accessors.get(columnName);
    if (accessor != null && accessor.stringColumn != null) {
      return accessor.stringColumn.makeSelector(rowOffset, closer);
    }

    final IncrementalIndexRowHolder rowHolder = new IncrementalIndexRowHolder()
    {
      @Override
      public IncrementalIndexRow get()
      {
        return sortedRows.get(rowOffset.getOffset());
      }

      @Override
      public long getLong()
      {
        return get().getTimestamp();
      }
    };
    if (ColumnHolder.TIME_COLUMN_NAME.equals(columnName)) {
      return rowHolder;
    } else if (accessor != null) {
      return accessor.indexer.convertUnsortedValuesToSorted(
          accessor.indexer.makeColumnValueSelector(rowHolder, accessor.dimensionDesc)
      );
    } else {
      return IncrementalIndex.makeMetricColumnValueSelector(index, rowHolder, columnName);
    }
  }

  @Override
  public IndexableAdapter getProjectionAdapter(String projection)
  {
    if (index instanceof IncrementalIndex) {
      IncrementalIndexRowSelector projectionSelector = ((IncrementalIndex) index).getProjection(projection);
      return new IncrementalIndexAdapter(dataInterval, projectionSelector, bitmapFactory);
    }
    throw DruidException.defensive("projection inception");
  }

  @Override
  public IndexableAdapter getClusterGroupAdapter(TableClusterGroupSpec spec)
  {
    if (!(index instanceof OnheapIncrementalIndex onHeapIndex)) {
      throw DruidException.defensive("cluster groups are only supported on OnheapIncrementalIndex");
    }
    final OnHeapClusteredBaseTable cbt = onHeapIndex.getClusteredBaseTable();
    if (cbt == null) {
      throw DruidException.defensive("Index is not a clustered base table");
    }
    final OnHeapClusterGroup group = cbt.getGroupForClusteringValues(spec.lookupClusteringValues());
    if (group == null) {
      throw DruidException.defensive(
          "No cluster group matches the given spec [%s]",
          Arrays.toString(spec.lookupClusteringValues())
      );
    }
    return new IncrementalIndexAdapter(dataInterval, group, bitmapFactory);
  }

  @Override
  public BitmapValues getBitmapValues(String dimension, int index)
  {
    DimensionAccessor accessor = accessors.get(dimension);
    if (accessor == null) {
      return BitmapValues.EMPTY;
    }
    ColumnCapabilities capabilities = accessor.dimensionDesc.getCapabilities();
    DimensionIndexer indexer = accessor.dimensionDesc.getIndexer();

    if (!capabilities.hasBitmapIndexes()) {
      return BitmapValues.EMPTY;
    }

    if (accessor.stringColumn != null) {
      return accessor.stringColumn.getBitmapValues(index);
    }

    final int id = (Integer) indexer.getUnsortedEncodedValueFromSorted(index);
    if (id < 0 || id >= indexer.getCardinality()) {
      return BitmapValues.EMPTY;
    }

    MutableBitmap bitmapIndex = accessor.invertedIndexes[id];

    if (bitmapIndex == null) {
      return BitmapValues.EMPTY;
    }

    return new MutableBitmapValues(bitmapIndex);
  }

  @Override
  public ColumnCapabilities getCapabilities(String column)
  {
    return index.getColumnCapabilities(column);
  }

  @Override
  public ColumnFormat getFormat(String column)
  {
    return index.getColumnFormat(column);
  }

  @Override
  public Metadata getMetadata()
  {
    if (index instanceof IncrementalIndex) {
      IncrementalIndex incrementalIndex = (IncrementalIndex) index;
      return incrementalIndex.getMetadata()
                             .withDimensionOrder(
                                 incrementalIndex.getDimensionOrder()
                                                 .stream()
                                                 .map(OrderBy::ascending)
                                                 .collect(Collectors.toList())
                             );
    }
    throw DruidException.defensive("cannot get metadata of projection");
  }

  static class MutableBitmapValues implements BitmapValues
  {
    private final MutableBitmap bitmapIndex;

    MutableBitmapValues(MutableBitmap bitmapIndex)
    {
      this.bitmapIndex = bitmapIndex;
    }

    @Override
    public int size()
    {
      return bitmapIndex.size();
    }

    @Override
    public IntIterator iterator()
    {
      return IntIteratorUtils.fromRoaringBitmapIntIterator(bitmapIndex.iterator());
    }
  }

  private static class DimensionAccessor
  {
    private final IncrementalIndex.DimensionDesc dimensionDesc;
    @Nullable
    private final MutableBitmap[] invertedIndexes;
    @Nullable
    private final SortedStringColumn stringColumn;
    private final DimensionIndexer indexer;
    /**
     * Volatile because all threads that read rows can set it.
     */
    private volatile boolean hasMissingValues = false;

    public DimensionAccessor(IncrementalIndex.DimensionDesc dimensionDesc, List<IncrementalIndexRow> rows)
    {
      this.dimensionDesc = dimensionDesc;
      this.indexer = dimensionDesc.getIndexer();
      this.stringColumn = indexer instanceof StringDimensionIndexer
                          ? new SortedStringColumn((StringDimensionIndexer) indexer, dimensionDesc.getIndex(), rows)
                          : null;
      if (stringColumn == null && dimensionDesc.getCapabilities().hasBitmapIndexes()) {
        this.invertedIndexes = new MutableBitmap[indexer.getCardinality() + 1];
      } else {
        this.invertedIndexes = null;
      }
    }
  }
}
