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

import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.data.input.Row;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.query.aggregation.Aggregator;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnTaskRunner;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.IndexableAdapter;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.projections.QueryableProjection;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Index for batch ingestion without rollup, which keeps its rows in primitive arrays, one per column,
 * and sorts them only once, when it is persisted.
 * That is several times faster than {@link OnheapIncrementalIndex}, and it writes the same segment, byte by byte.
 * <p>
 * Rows cannot be read before the index is persisted, so it cannot be queried, and no rows can be added afterwards.
 * It supports only what {@link #supports} accepts.
 * <p>
 * {@link #getBytesInMemory()} is the memory that the index really uses, including what it needs while it is persisted.
 */
public class ColumnarIncrementalIndex extends IncrementalIndex
{
  /**
   * Memory per row that is needed only while persisting: the sorted row numbers,
   * and the rows by value of the string columns that are written at the same time, by the calling thread and 4 helpers.
   * {@link #sortRows()} needs less before that.
   */
  private static final int PERSIST_BYTES_PER_ROW = 6 * Integer.BYTES;

  private static final Set<Class<? extends DimensionSchema>> SUPPORTED_DIMENSIONS = Set.of(
      StringDimensionSchema.class,
      LongDimensionSchema.class,
      FloatDimensionSchema.class,
      DoubleDimensionSchema.class
  );

  private final int maxRowCount;
  private final long maxBytesInMemory;
  private final BufferedColumn.LongColumn timeColumn = new BufferedColumn.LongColumn(null);
  private final List<BufferedColumn> dimensionColumns = new ArrayList<>();
  private final BufferedColumn[] metricColumns;
  private long minTime = Long.MAX_VALUE;
  private long maxTime = Long.MIN_VALUE;
  private boolean persisted = false;
  @Nullable
  private String outOfRowsReason = null;
  /**
   * Set by {@link #initAggs}, which the superclass calls before it initializes the fields of this class.
   */
  private ColumnSelectorFactory metricSelectorFactory;

  /**
   * Whether an index without projections and without clustered base table can be a {@link ColumnarIncrementalIndex}.
   * Must be false for anything that could make its segments differ from those of {@link OnheapIncrementalIndex}.
   */
  public static boolean supports(DimensionsSpec dimensionsSpec, AggregatorFactory[] metrics, boolean rollup)
  {
    // With dimensions that are discovered, the order of dimensions may depend on the number of persists.
    if (rollup || !dimensionsSpec.hasFixedDimensions()) {
      return false;
    }
    for (final DimensionSchema dimension : dimensionsSpec.getDimensions()) {
      if (!SUPPORTED_DIMENSIONS.contains(dimension.getClass())
          && !ColumnHolder.TIME_COLUMN_NAME.equals(dimension.getName())) {
        return false;
      }
    }
    for (final AggregatorFactory metric : metrics) {
      if (!metric.getIntermediateType().isNumeric()) {
        return false;
      }
    }
    return true;
  }

  private ColumnarIncrementalIndex(
      IncrementalIndexSchema incrementalIndexSchema,
      int maxRowCount,
      long maxBytesInMemory
  )
  {
    super(incrementalIndexSchema, false);
    this.maxRowCount = maxRowCount;
    this.maxBytesInMemory = maxBytesInMemory == 0 ? Long.MAX_VALUE : maxBytesInMemory;
    addDimensionColumns();
    final AggregatorFactory[] metrics = getMetricAggs();
    this.metricColumns = new BufferedColumn[metrics.length];
    for (int i = 0; i < metrics.length; i++) {
      metricColumns[i] = BufferedColumn.create(metrics[i].getIntermediateType(), null);
    }
  }

  private void addDimensionColumns()
  {
    final List<DimensionDesc> dimensions = getDimensions();
    for (int i = dimensionColumns.size(); i < dimensions.size(); i++) {
      final DimensionDesc dimension = dimensions.get(i);
      dimensionColumns.add(BufferedColumn.create(dimension.getCapabilities().toColumnType(), dimension.getIndexer()));
    }
  }

  @Override
  protected void initAggs(AggregatorFactory[] metrics, InputRowHolder rowSupplier)
  {
    metricSelectorFactory =
        new OnheapIncrementalIndex.CachingColumnSelectorFactory(makeColumnSelectorFactory(null, rowSupplier));
  }

  @Override
  protected AddToFactsResult addToFacts(IncrementalIndexRow key, InputRowHolder inputRowHolder)
  {
    if (persisted) {
      throw new ISE("Cannot add rows to an index that was persisted already");
    }

    final List<String> parseExceptionMessages = new ArrayList<>();
    final Number[] metricValues = new Number[metricColumns.length];
    for (int i = 0; i < metricValues.length; i++) {
      metricValues[i] = computeMetric(getMetricAggs()[i], parseExceptionMessages);
    }

    final int row = numRows();
    timeColumn.set(row, key.timestamp);
    minTime = Math.min(minTime, key.timestamp);
    maxTime = Math.max(maxTime, key.timestamp);
    if (key.dims.length > dimensionColumns.size()) {
      // The row has dimensions that are not in the schema.
      addDimensionColumns();
    }
    for (int i = 0; i < dimensionColumns.size(); i++) {
      dimensionColumns.get(i).add(row, key.dims[i]);
    }
    for (int i = 0; i < metricColumns.length; i++) {
      metricColumns[i].add(row, metricValues[i]);
    }

    final int numRows = getNumEntries().incrementAndGet();
    final long bytesInMemory = computeBytesInMemory();
    getBytesInMemory().set(bytesInMemory);
    return new AddToFactsResult(numRows, bytesInMemory, parseExceptionMessages);
  }

  /**
   * Aggregates the current row. Without rollup, that is the value of the metric.
   */
  @Nullable
  private Number computeMetric(AggregatorFactory metric, List<String> parseExceptionMessages)
  {
    try (Aggregator aggregator =
             factorizeAggWithSize(metric, metricSelectorFactory, metricSelectorFactory).getAggregator()) {
      try {
        aggregator.aggregate();
      }
      catch (ParseException e) {
        parseExceptionMessages.add(e.getMessage());
      }
      if (aggregator.isNull()) {
        return null;
      }
      final ColumnType type = metric.getIntermediateType();
      if (type.is(ValueType.LONG)) {
        return aggregator.getLong();
      } else if (type.is(ValueType.FLOAT)) {
        return aggregator.getFloat();
      } else {
        return aggregator.getDouble();
      }
    }
  }

  private long computeBytesInMemory()
  {
    long bytes = timeColumn.sizeInBytes() + (long) numRows() * PERSIST_BYTES_PER_ROW;
    for (int i = 0; i < dimensionColumns.size(); i++) {
      bytes += dimensionColumns.get(i).sizeInBytes();
    }
    for (final BufferedColumn metricColumn : metricColumns) {
      bytes += metricColumn.sizeInBytes();
    }
    return bytes;
  }

  @Override
  public boolean canAppendRow()
  {
    final boolean countCheck = numRows() < maxRowCount;
    // if maxBytesInMemory = -1, then ignore sizeCheck
    final boolean sizeCheck = maxBytesInMemory <= 0 || getBytesInMemory().get() < maxBytesInMemory;
    if (!countCheck) {
      outOfRowsReason = StringUtils.format("Maximum number of rows [%d] reached", maxRowCount);
    } else if (!sizeCheck) {
      outOfRowsReason = StringUtils.format("Maximum size in bytes [%d] reached", maxBytesInMemory);
    }
    return countCheck && sizeCheck;
  }

  @Override
  public String getOutOfRowsReason()
  {
    return outOfRowsReason;
  }

  @Override
  public IndexableAdapter makeAdapter(Interval dataInterval, BitmapFactory bitmapFactory, ColumnTaskRunner taskRunner)
  {
    persisted = true;
    return new ColumnarIncrementalIndexAdapter(dataInterval, this);
  }

  /**
   * Whether it makes no difference if the segment is written directly from this index,
   * or if this index is persisted first and then merged.
   */
  public boolean canSkipMerge()
  {
    // For any other sort order, IndexMergerV10 does not write the same schema when persisting as when merging.
    if (timePosition != 0) {
      return false;
    }
    for (final BufferedColumn column : dimensionColumns) {
      // When strings are read back that cannot be encoded, they are different and may no longer be sorted.
      if (column instanceof BufferedColumn.StringColumn stringColumn && !stringColumn.canEncodeDictionary()) {
        return false;
      }
    }
    return true;
  }

  /**
   * Returns the time column, all dimensions and all metrics by name.
   */
  Map<String, BufferedColumn> getColumns()
  {
    final Map<String, BufferedColumn> columns = new HashMap<>();
    columns.put(ColumnHolder.TIME_COLUMN_NAME, timeColumn);
    for (final DimensionDesc dimension : getDimensions()) {
      columns.put(dimension.getName(), dimensionColumns.get(dimension.getIndex()));
    }
    for (final String metric : getMetricNames()) {
      columns.put(metric, metricColumns[getMetric(metric).getIndex()]);
    }
    return columns;
  }

  /**
   * Returns the rows in segment order. Rows that are equal keep the order in which they were added.
   */
  int[] sortRows()
  {
    for (final BufferedColumn column : dimensionColumns) {
      if (column instanceof BufferedColumn.StringColumn) {
        ((BufferedColumn.StringColumn) column).sortDictionary();
      }
    }

    final int[] rows = new int[numRows()];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = i;
    }
    if (timePosition != 0) {
      IntArrays.mergeSort(rows, this::compareRows);
      return rows;
    }

    final long[] timestamps = new long[rows.length];
    for (int i = 0; i < rows.length; i++) {
      timestamps[i] = timeColumn.get(i);
    }
    LongArrays.radixSortIndirect(rows, timestamps, true);

    // Rows with the same timestamp are sorted by their dimensions.
    int[] support = null;
    int start = 0;
    for (int end = 1; end <= rows.length; end++) {
      if (end == rows.length || timestamps[rows[end]] != timestamps[rows[start]]) {
        if (end - start > 1) {
          if (support == null) {
            support = new int[rows.length];
          }
          System.arraycopy(rows, start, support, start, end - start);
          IntArrays.mergeSort(rows, start, end, this::compareRows, support);
        }
        start = end;
      }
    }
    return rows;
  }

  private int compareRows(int row1, int row2)
  {
    for (int i = 0; i <= dimensionColumns.size(); i++) {
      if (i == timePosition) {
        final int result = timeColumn.compare(row1, row2);
        if (result != 0) {
          return result;
        }
      }
      if (i < dimensionColumns.size()) {
        final int result = dimensionColumns.get(i).compare(row1, row2);
        if (result != 0) {
          return result;
        }
      }
    }
    return 0;
  }

  @Override
  protected long getMinTimeMillis()
  {
    return minTime;
  }

  @Override
  protected long getMaxTimeMillis()
  {
    return maxTime;
  }

  @Override
  public int getLastRowIndex()
  {
    return numRows() - 1;
  }

  @Nullable
  @Override
  public QueryableProjection<IncrementalIndexRowSelector> getProjection(CursorBuildSpec buildSpec)
  {
    return null;
  }

  @Override
  public IncrementalIndexRowSelector getProjection(String name)
  {
    throw notReadable();
  }

  @Override
  public FactsHolder getFacts()
  {
    throw notReadable();
  }

  @Override
  public Iterable<Row> iterableWithPostAggregations(@Nullable List<PostAggregator> postAggs, boolean descending)
  {
    throw notReadable();
  }

  @Override
  public float getMetricFloatValue(int rowOffset, int aggOffset)
  {
    throw notReadable();
  }

  @Override
  public long getMetricLongValue(int rowOffset, int aggOffset)
  {
    throw notReadable();
  }

  @Override
  public double getMetricDoubleValue(int rowOffset, int aggOffset)
  {
    throw notReadable();
  }

  @Override
  public Object getMetricObjectValue(int rowOffset, int aggOffset)
  {
    throw notReadable();
  }

  @Override
  public boolean isNull(int rowOffset, int aggOffset)
  {
    throw notReadable();
  }

  private static RuntimeException notReadable()
  {
    return new UnsupportedOperationException("Rows of a columnar index can only be persisted");
  }

  /**
   * Chosen by batch ingestion itself when possible, so users cannot refer to it and it has no type name.
   */
  public static class Spec implements AppendableIndexSpec
  {
    @Override
    public AppendableIndexBuilder builder()
    {
      return new AppendableIndexBuilder()
      {
        @Override
        protected IncrementalIndex buildInner()
        {
          return new ColumnarIncrementalIndex(incrementalIndexSchema, maxRowCount, maxBytesInMemory);
        }
      };
    }

    @Override
    public long getDefaultMaxBytesInMemory(RuntimeInfo runtimeInfo)
    {
      return new OnheapIncrementalIndex.Spec().getDefaultMaxBytesInMemory(runtimeInfo);
    }
  }
}
