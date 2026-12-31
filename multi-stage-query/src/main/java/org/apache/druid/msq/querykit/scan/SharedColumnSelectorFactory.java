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

package org.apache.druid.msq.querykit.scan;

import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.RowIdSupplier;
import org.apache.druid.segment.column.ColumnCapabilities;

import javax.annotation.Nullable;

/**
 * Returns the same {@link ColumnValueSelector} each time that one is requested for a particular column.
 * If the delegate has a {@link RowIdSupplier}, selectors for expressions remember the result for the current row,
 * so all readers that get their selector from this factory share one evaluation per row.
 */
class SharedColumnSelectorFactory implements ColumnSelectorFactory
{
  private final ColumnSelectorFactory delegate;
  private final String sharedColumn;

  @Nullable
  private ColumnValueSelector<?> sharedSelector;

  SharedColumnSelectorFactory(final ColumnSelectorFactory delegate, final String sharedColumn)
  {
    this.delegate = delegate;
    this.sharedColumn = sharedColumn;
  }

  @Override
  public DimensionSelector makeDimensionSelector(final DimensionSpec dimensionSpec)
  {
    return delegate.makeDimensionSelector(dimensionSpec);
  }

  @Override
  public ColumnValueSelector<?> makeColumnValueSelector(final String columnName)
  {
    if (!sharedColumn.equals(columnName)) {
      return delegate.makeColumnValueSelector(columnName);
    }
    if (sharedSelector == null) {
      sharedSelector = delegate.makeColumnValueSelector(columnName);
    }
    return sharedSelector;
  }

  @Nullable
  @Override
  public ColumnCapabilities getColumnCapabilities(final String column)
  {
    return delegate.getColumnCapabilities(column);
  }

  @Nullable
  @Override
  public RowIdSupplier getRowIdSupplier()
  {
    return delegate.getRowIdSupplier();
  }
}
