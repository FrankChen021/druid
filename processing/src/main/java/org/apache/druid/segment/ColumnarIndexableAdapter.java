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

import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.segment.data.ReadableOffset;

/**
 * An {@link IndexableAdapter} whose columns can be read independently of each other,
 * so that {@link IndexMerger} can write each column of the merged segment on its own, on several threads.
 *
 * Different columns can be read by different threads at the same time, through {@link #makeColumnSelector},
 * {@link #getDimValueLookup} and {@link #getBitmapValues}. One column is never read by two threads at the same time.
 */
public interface ColumnarIndexableAdapter extends IndexableAdapter
{
  /**
   * Makes a selector for one column, which returns the value of the row that rowOffset points to.
   * Offset 0 is the first row of {@link #getRows()}. The offset only moves forward,
   * and is -1 when this method is called, so implementations must not read a value yet.
   *
   * The ids of a dictionary encoded column must be the positions of the values in {@link #getDimValueLookup},
   * and its selector must be a {@link DimensionSelector}, of which only {@link DimensionSelector#getRow()} is used.
   *
   * @param columnName {@link org.apache.druid.segment.column.ColumnHolder#TIME_COLUMN_NAME},
   *                   or a name from {@link #getDimensionNames} or {@link #getMetricNames}
   * @param rowOffset  the row to read
   * @param closer     for resources that must be released after the last read,
   *                   it is only used by the thread that calls this method
   */
  ColumnValueSelector<?> makeColumnSelector(String columnName, ReadableOffset rowOffset, Closer closer);

  /**
   * Whether the values of a row are close to each other in memory, but those of a column are not.
   * Then it is much faster to read many columns of a few rows at a time than one column after the other.
   * String dimensions are an exception, they are always read one after the other.
   */
  default boolean isRowBased()
  {
    return false;
  }

  /**
   * Same rows as {@link #getRows()}, to find out how the rows of several adapters are merged.
   * The values of the metrics are not used, so they can be null,
   * and implementations should only read a dimension when rows are compared by it.
   */
  default TransformableRowIterator getRowsForOrdering()
  {
    return getRows();
  }
}
