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

import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.OrderBy;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.ColumnarIndexableAdapter;
import org.apache.druid.segment.IndexableAdapter;
import org.apache.druid.segment.Metadata;
import org.apache.druid.segment.RowNumCounter;
import org.apache.druid.segment.RowPointer;
import org.apache.druid.segment.TimeAndDimsPointer;
import org.apache.druid.segment.TransformableRowIterator;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnFormat;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.CloseableIndexed;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.projections.TableClusterGroupSpec;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

/**
 * Reads a {@link ColumnarIncrementalIndex} in segment order.
 */
class ColumnarIncrementalIndexAdapter implements ColumnarIndexableAdapter
{
  private final Interval dataInterval;
  private final ColumnarIncrementalIndex index;
  private final Map<String, BufferedColumn> columns;
  @Nullable
  private volatile int[] sortedRows = null;

  ColumnarIncrementalIndexAdapter(Interval dataInterval, ColumnarIncrementalIndex index)
  {
    this.dataInterval = dataInterval;
    this.index = index;
    this.columns = index.getColumns();
  }

  /**
   * Sorts the rows when they are first needed, so that threads which write columns can sort the dictionaries before that.
   *
   * The other threads wait for the one that sorts. Tasks of {@link HelperThreadPool} must usually not do that,
   * but here it cannot cause a deadlock, because that thread is already running and does not wait for anything.
   */
  private int[] getSortedRows()
  {
    if (sortedRows == null) {
      synchronized (this) {
        if (sortedRows == null) {
          sortedRows = index.sortRows();
        }
      }
    }
    return sortedRows;
  }

  @Override
  public Interval getDataInterval()
  {
    return dataInterval;
  }

  @Override
  public int getNumRows()
  {
    return index.numRows();
  }

  @Override
  public List<String> getDimensionNames(boolean includeTime)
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
    final IncrementalIndex.DimensionDesc desc = index.getDimension(dimension);
    if (desc == null) {
      return null;
    }
    if (columns.get(dimension) instanceof BufferedColumn.StringColumn column) {
      column.sortDictionary();
    }
    //noinspection unchecked
    return (CloseableIndexed<T>) desc.getIndexer().getSortedIndexedValues();
  }

  @Nullable
  @Override
  public NestedColumnMergable getNestedColumnMergeables(String column)
  {
    return null;
  }

  @Override
  public ColumnValueSelector<?> makeColumnSelector(String columnName, ReadableOffset rowOffset, Closer closer)
  {
    return makeSelector(columnName, rowOffset::getOffset);
  }

  private ColumnValueSelector<?> makeSelector(String columnName, IntSupplier rowNumber)
  {
    final int[] rows = getSortedRows();
    return columns.get(columnName).makeSelector(() -> rows[rowNumber.getAsInt()]);
  }

  @Override
  public BitmapValues getBitmapValues(String dimension, int dictId)
  {
    if (columns.get(dimension) instanceof BufferedColumn.StringColumn column) {
      return column.getBitmapValues(dictId, getSortedRows());
    }
    return BitmapValues.EMPTY;
  }

  @Override
  public TransformableRowIterator getRows()
  {
    final RowNumCounter rowNumber = new RowNumCounter(-1);
    final RowPointer pointer = new RowPointer(
        makeSelector(ColumnHolder.TIME_COLUMN_NAME, rowNumber),
        index.getTimePosition(),
        makeSelectors(index.getDimensionNames(false), rowNumber),
        index.getDimensions().stream().map(IncrementalIndex.DimensionDesc::getHandler).collect(Collectors.toList()),
        makeSelectors(index.getMetricNames(), rowNumber),
        index.getMetricNames(),
        rowNumber
    );

    return new TransformableRowIterator()
    {
      @Override
      public boolean moveToNext()
      {
        if (rowNumber.getAsInt() == getNumRows() - 1) {
          return false;
        }
        rowNumber.increment();
        return true;
      }

      @Override
      public RowPointer getPointer()
      {
        return pointer;
      }

      @Override
      public TimeAndDimsPointer getMarkedPointer()
      {
        return pointer;
      }

      @Override
      public void mark()
      {
        // Only rollup compares a row with a marked one.
        throw new UnsupportedOperationException();
      }

      @Override
      public boolean hasTimeAndDimsChangedSinceMark()
      {
        throw new UnsupportedOperationException();
      }

      @Override
      public void close()
      {
        // nothing to close
      }
    };
  }

  private ColumnValueSelector<?>[] makeSelectors(List<String> columnNames, IntSupplier rowNumber)
  {
    return columnNames.stream()
                      .map(columnName -> makeSelector(columnName, rowNumber))
                      .toArray(ColumnValueSelector[]::new);
  }

  @Override
  public IndexableAdapter getProjectionAdapter(String projection)
  {
    throw DruidException.defensive("Columnar index does not support projection[%s]", projection);
  }

  @Override
  public IndexableAdapter getClusterGroupAdapter(TableClusterGroupSpec spec)
  {
    throw DruidException.defensive("Columnar index does not support clustered base tables");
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
    return index.getMetadata().withDimensionOrder(
        index.getDimensionOrder().stream().map(OrderBy::ascending).collect(Collectors.toList())
    );
  }
}
