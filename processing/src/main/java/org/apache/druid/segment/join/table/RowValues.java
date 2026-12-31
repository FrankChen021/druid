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

package org.apache.druid.segment.join.table;

import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ValueType;

import javax.annotation.Nullable;
import java.util.List;

/**
 * Splits the rows of a column of an {@link IndexedTable} into values.
 * <p>
 * In a multi-value column, {@link IndexedTable.Reader#read} returns a list for a row that has several values.
 * A condition matches such a row if it matches one of them, and an empty list counts as null.
 * This is how filters treat the multi-value columns of a segment, too.
 */
class RowValues
{
  private final boolean isString;
  private final boolean canHaveLists;

  RowValues(@Nullable final ColumnType columnType)
  {
    this.isString = columnType == null || columnType.is(ValueType.STRING);
    // In columns of other types, such as arrays, a list is one value.
    this.canHaveLists = columnType == null || columnType.isPrimitive();
  }

  /**
   * Returns whether a row has a list of values.
   */
  boolean isList(@Nullable final Object row)
  {
    return (row instanceof List || row instanceof Object[]) && canHaveLists;
  }

  /**
   * Returns the number of values of a row, which is at least one. A filter has to check all of them.
   */
  int countValues(@Nullable final Object row)
  {
    return isList(row) ? Math.max(1, size(row)) : 1;
  }

  /**
   * Returns the number of keys by which a join finds a row.
   * These are its values, and for a list of strings also the whole list as one string.
   * A later join of the same query reads that string, if this column is on its left-hand side.
   */
  int countKeys(@Nullable final Object row)
  {
    return isList(row) && isString ? countValues(row) + 1 : countValues(row);
  }

  /**
   * Returns a value or key of a row.
   *
   * @param index a number lower than {@link #countValues} or {@link #countKeys}
   */
  @Nullable
  Object get(@Nullable final Object row, final int index)
  {
    if (!isList(row) || index == countValues(row)) {
      return row;
    } else if (size(row) == 0) {
      return null;
    } else {
      return row instanceof List ? ((List<?>) row).get(index) : ((Object[]) row)[index];
    }
  }

  private static int size(final Object list)
  {
    return list instanceof List ? ((List<?>) list).size() : ((Object[]) list).length;
  }
}
