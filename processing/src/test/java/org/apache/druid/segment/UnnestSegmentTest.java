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

import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class UnnestSegmentTest
{
  /**
   * Window queries read segments as {@link RowsAndColumns}.
   * An unnested segment provides a row for each element of the array that passes the filter.
   */
  @Test
  public void testShapeshiftsToUnnestedRowsAndColumns() throws Exception
  {
    final RowSignature signature = RowSignature.builder()
                                               .add("dim", ColumnType.STRING)
                                               .add("arr", ColumnType.STRING_ARRAY)
                                               .build();
    final InlineDataSource inline = InlineDataSource.fromIterable(
        List.of(
            new Object[]{"a", new Object[]{"x", "y"}},
            new Object[]{"b", new Object[]{"y", "z"}}
        ),
        signature
    );
    final Segment segment = new UnnestSegment(
        new ArrayListSegment<>(new ArrayList<>(inline.getRowsAsList()), inline.rowAdapter(), signature),
        new ExpressionVirtualColumn("u", "\"arr\"", ColumnType.STRING_ARRAY, ExprMacroTable.nil()),
        new SelectorDimFilter("u", "y", null)
    );

    try (final CloseableShapeshifter shapeshifter = segment.as(CloseableShapeshifter.class)) {
      Assertions.assertNotNull(shapeshifter);
      final RowsAndColumns rac = Assertions.assertInstanceOf(RowsAndColumns.class, shapeshifter);
      Assertions.assertEquals(2, rac.numRows());

      final ColumnAccessor dim = rac.findColumn("dim").toAccessor();
      final ColumnAccessor unnested = rac.findColumn("u").toAccessor();
      Assertions.assertEquals("a", dim.getObject(0));
      Assertions.assertEquals("y", unnested.getObject(0));
      Assertions.assertEquals("b", dim.getObject(1));
      Assertions.assertEquals("y", unnested.getObject(1));
    }
  }
}
