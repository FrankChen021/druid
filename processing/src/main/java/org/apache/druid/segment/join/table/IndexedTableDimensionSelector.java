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

import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.extraction.ExtractionFn;
import org.apache.druid.query.filter.DruidObjectPredicate;
import org.apache.druid.query.filter.DruidPredicateFactory;
import org.apache.druid.query.filter.StringPredicateDruidPredicateFactory;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.data.SingleIndexedInt;

import javax.annotation.Nullable;
import java.util.BitSet;
import java.util.function.IntSupplier;

public class IndexedTableDimensionSelector implements DimensionSelector
{
  private final IndexedTable table;
  private final IntSupplier currentRow;
  @Nullable
  private final ExtractionFn extractionFn;
  private final IndexedTable.Reader columnReader;
  private final RowValues rowValues;
  private final SingleIndexedInt currentIndexedInts;

  IndexedTableDimensionSelector(
      IndexedTable table,
      IntSupplier currentRow,
      int columnNumber,
      @Nullable ExtractionFn extractionFn,
      Closer closer
  )
  {
    this.table = table;
    this.currentRow = currentRow;
    this.extractionFn = extractionFn;
    this.columnReader = table.columnReader(columnNumber);
    closer.register(columnReader);
    this.rowValues = new RowValues(table.rowSignature().getColumnType(columnNumber).orElse(null));
    this.currentIndexedInts = new SingleIndexedInt();
  }

  @Override
  public IndexedInts getRow()
  {
    final int rowNum = currentRow.getAsInt();

    if (rowNum == -1) {
      // Null value.
      currentIndexedInts.setValue(table.numRows());
    } else {
      currentIndexedInts.setValue(rowNum);
    }

    return currentIndexedInts;
  }

  @Override
  public ValueMatcher makeValueMatcher(@Nullable String value)
  {
    return makeValueMatcher(StringPredicateDruidPredicateFactory.equalTo(value));
  }

  /**
   * Makes a matcher that checks each right-hand row only once, no matter how often it is joined.
   *
   * It checks the values of a row one by one. {@link #getRow()} and {@link #lookupName(int)} can't be used for this,
   * because they return a row with several values as one string.
   */
  @Override
  public ValueMatcher makeValueMatcher(DruidPredicateFactory predicateFactory)
  {
    final BitSet checkedIds = new BitSet(getValueCardinality());
    final BitSet matchingIds = new BitSet(getValueCardinality());
    final DruidObjectPredicate<String> predicate = predicateFactory.makeStringPredicate();

    return new ValueMatcher()
    {
      @Override
      public boolean matches(boolean includeUnknown)
      {
        final int id = getRow().get(0);

        if (!checkedIds.get(id)) {
          checkedIds.set(id);
          matchingIds.set(id, matchesId(id, includeUnknown));
        }

        return matchingIds.get(id);
      }

      private boolean matchesId(final int id, final boolean includeUnknown)
      {
        final Object row = id == table.numRows() ? null : columnReader.read(id);

        for (int i = 0; i < rowValues.countValues(row); i++) {
          if (predicate.apply(toName(rowValues.get(row, i))).matches(includeUnknown)) {
            return true;
          }
        }

        return false;
      }

      @Override
      public void inspectRuntimeShape(RuntimeShapeInspector inspector)
      {
        inspector.visit("selector", IndexedTableDimensionSelector.this);
      }
    };
  }

  @Override
  public int getValueCardinality()
  {
    return computeDimensionSelectorCardinality(table);
  }

  @Nullable
  @Override
  public String lookupName(int id)
  {
    return toName(id == table.numRows() ? null : columnReader.read(id));
  }

  @Nullable
  private String toName(@Nullable final Object object)
  {
    final String value = DimensionHandlerUtils.convertObjectToString(object);

    if (extractionFn == null) {
      return value;
    } else {
      return extractionFn.apply(value);
    }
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

  @Nullable
  @Override
  public Object getObject()
  {
    return lookupName(currentRow.getAsInt());
  }

  @Override
  public Class<?> classOfObject()
  {
    return String.class;
  }

  @Override
  public void inspectRuntimeShape(RuntimeShapeInspector inspector)
  {
    inspector.visit("table", table);
    inspector.visit("extractionFn", extractionFn);
  }

  /**
   * Returns the value that {@link #getValueCardinality()} would return for a particular {@link IndexedTable}.
   *
   * The value will be one higher than {@link IndexedTable#numRows()}, to account for the possibility of phantom nulls.
   *
   * @throws IllegalArgumentException if the table's row count is {@link Integer#MAX_VALUE}
   */
  static int computeDimensionSelectorCardinality(final IndexedTable table)
  {
    if (table.numRows() == Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Table is too large");
    }

    return table.numRows() + 1;
  }
}
