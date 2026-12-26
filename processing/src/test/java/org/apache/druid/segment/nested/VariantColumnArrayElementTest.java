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

package org.apache.druid.segment.nested;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Reads array elements, for example {@code $[0]}, if the values of the column itself are arrays.
 * Other rows of the same column can be strings or numbers, which have no elements.
 */
@ParameterizedClass(name = "merge = {0}")
@ValueSource(booleans = {false, true})
public class VariantColumnArrayElementTest extends InitializedNullHandlingTest
{
  @Nullable
  private static final ColumnType NO_TYPE = null;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();
  @RegisterExtension
  public final CloserExtension closer = new CloserExtension();

  private final boolean merge;

  public VariantColumnArrayElementTest(boolean merge)
  {
    this.merge = merge;
  }

  @BeforeAll
  public static void setUpStatic()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  @Test
  public void testLongs() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        5
        [6, 7]
        [null, 8]
        []
        null
        """
    );
    assertValues(index, "$[0]", ColumnType.LONG, null, 6L, null, null, null);
    assertValues(index, "$[0]", ColumnType.DOUBLE, null, 6.0, null, null, null);
    assertValues(index, "$[0]", ColumnType.FLOAT, null, 6.0, null, null, null);
    assertValues(index, "$[0]", ColumnType.STRING, null, "6", null, null, null);
    assertValues(index, "$[0]", ColumnType.LONG_ARRAY, null, List.of(6L), null, null, null);
    assertValues(index, "$[0]", NO_TYPE, null, "6", null, null, null);
    assertValues(index, "$[1]", ColumnType.LONG, null, 7L, 8L, null, null);
  }

  @Test
  public void testDoubles() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        1.5
        [2.5, 3.5]
        [4.5]
        """
    );
    assertValues(index, "$[0]", ColumnType.DOUBLE, null, 2.5, 4.5);
    assertValues(index, "$[0]", ColumnType.FLOAT, null, 2.5, 4.5);
    assertValues(index, "$[0]", ColumnType.LONG, null, 2L, 4L);
    assertValues(index, "$[0]", ColumnType.STRING, null, "2.5", "4.5");
    assertValues(index, "$[0]", NO_TYPE, null, "2.5", "4.5");
    assertValues(index, "$[1]", ColumnType.DOUBLE, null, 3.5, null);
  }

  @Test
  public void testStrings() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        "5"
        ["x", "y"]
        ["6", "x"]
        ["7.5"]
        ["true"]
        """
    );
    assertValues(index, "$[0]", ColumnType.STRING, null, "x", "6", "7.5", "true");
    assertValues(
        index,
        "$[0]",
        ColumnType.STRING_ARRAY,
        null,
        List.of("x"),
        List.of("6"),
        List.of("7.5"),
        List.of("true")
    );
    assertValues(index, "$[0]", NO_TYPE, null, "x", "6", "7.5", "true");
    assertValues(index, "$[0]", ColumnType.LONG, null, null, 6L, 7L, 1L);
    assertValues(index, "$[0]", ColumnType.DOUBLE, null, null, 6.0, 7.5, 1.0);
    assertValues(index, "$[0]", ColumnType.FLOAT, null, null, 6.0, 7.5, 1.0);
    assertValues(index, "$[1]", ColumnType.STRING, null, "y", "x", null, null);
  }

  @Test
  public void testStringsAndNumbers() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        5
        "x"
        [6, 7]
        ["y", 8]
        """
    );
    assertValues(index, "$[0]", ColumnType.STRING, null, null, "6", "y");
    assertValues(index, "$[0]", NO_TYPE, null, null, "6", "y");
    assertValues(index, "$[0]", ColumnType.LONG, null, null, 6L, null);
    assertValues(index, "$[0]", ColumnType.DOUBLE, null, null, 6.0, null);
    assertValues(index, "$[1]", ColumnType.LONG, null, null, 7L, 8L);
  }

  /**
   * Empty arrays have no type, so only the strings and numbers tell the type of this column.
   */
  @Test
  public void testStringsAndNumbersWithEmptyArrays() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        5
        "x"
        []
        """
    );
    assertValues(index, "$[0]", ColumnType.STRING, null, null, null);
    assertValues(index, "$[0]", ColumnType.LONG, null, null, null);
    assertValues(index, "$[0]", NO_TYPE, null, null, null);
  }

  @Test
  public void testOnlyArrays() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        [5, 6]
        [7]
        []
        null
        """
    );
    assertValues(index, "$[0]", ColumnType.LONG, 5L, 7L, null, null);
    assertValues(index, "$[0]", ColumnType.STRING, "5", "7", null, null);
    assertValues(index, "$[0]", NO_TYPE, "5", "7", null, null);
    assertValues(index, "$[1]", NO_TYPE, "6", null, null, null);
  }

  /**
   * Checks the values of a path, and that filters on these values find the right rows.
   */
  private static void assertValues(QueryableIndex index, String path, @Nullable ColumnType type, Object... values)
  {
    assertRows(index, path, type, null, Arrays.asList(values));
    assertRows(index, path, type, NullFilter.forColumn("v0"), filter(values, Objects::isNull));
    for (Object value : values) {
      if (value != null) {
        final DimFilter equals = new EqualityFilter("v0", type == null ? ColumnType.STRING : type, value, null);
        assertRows(index, path, type, equals, filter(values, value::equals));
        assertRows(index, path, type, NotDimFilter.of(equals), filter(values, v -> v != null && !v.equals(value)));
      }
    }
  }

  private static List<Object> filter(Object[] values, Predicate<Object> predicate)
  {
    return Arrays.stream(values).filter(predicate).collect(Collectors.toList());
  }

  private static void assertRows(
      QueryableIndex index,
      String path,
      @Nullable ColumnType type,
      @Nullable DimFilter filter,
      List<Object> expected
  )
  {
    final String message = StringUtils.format("path[%s] type[%s] filter[%s]", path, type, filter);
    final CursorBuildSpec buildSpec =
        CursorBuildSpec.builder()
                       .setVirtualColumns(
                           VirtualColumns.create(new NestedFieldVirtualColumn("json", path, "v0", type))
                       )
                       .setFilter(filter == null ? null : filter.toFilter())
                       .setQueryContext(QueryContext.of(QueryContextParameters.VECTOR_SIZE, 2))
                       .build();
    // without an expected type, the virtual column has strings
    final RowSignature signature = RowSignature.builder().add("v0", type == null ? ColumnType.STRING : type).build();
    try (CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(buildSpec)) {
      Assertions.assertEquals(
          expected,
          readValues(FrameTestUtil.readRowsFromCursor(holder.asCursor(), signature)),
          message
      );
      Assertions.assertTrue(holder.canVectorize());
      Assertions.assertEquals(
          expected,
          readValues(FrameTestUtil.readRowsFromVectorCursor(holder.asVectorCursor(), signature)),
          message + " vectorized"
      );
    }
  }

  /**
   * Values of the only column. Arrays are compared as lists, and floats as doubles.
   */
  private static List<Object> readValues(Sequence<List<Object>> rows)
  {
    final List<Object> values = new ArrayList<>();
    for (List<Object> row : rows.toList()) {
      final Object value = row.get(0);
      if (value instanceof Object[] array) {
        values.add(Arrays.asList(array));
      } else if (value instanceof Float number) {
        values.add(number.doubleValue());
      } else {
        values.add(value);
      }
    }
    return values;
  }

  /**
   * Makes a segment from lines of JSON.
   * With {@link #merge}, each row is in its own segment first.
   */
  private QueryableIndex makeSegment(String lines) throws IOException
  {
    final List<InputRow> rows = new ArrayList<>();
    for (String line : lines.lines().toList()) {
      final Object value = TestHelper.JSON_MAPPER.readValue(line, Object.class);
      rows.add(new MapBasedInputRow(rows.size(), List.of("json"), Collections.singletonMap("json", value)));
    }
    final IndexBuilder builder = IndexBuilder
        .create()
        .tmpDir(temporaryFolder.newFolder())
        .schema(
            IncrementalIndexSchema.builder()
                                  .withDimensionsSpec(new DimensionsSpec(List.of(AutoTypeColumnSchema.of("json"))))
                                  .withRollup(false)
                                  .build()
        )
        .rows(rows);
    final QueryableIndex index =
        closer.closeLater(merge ? builder.buildMMappedMergedIndex() : builder.buildMMappedIndex());
    Assertions.assertInstanceOf(VariantColumn.class, index.getColumnHolder("json").getColumn());
    return index;
  }
}
