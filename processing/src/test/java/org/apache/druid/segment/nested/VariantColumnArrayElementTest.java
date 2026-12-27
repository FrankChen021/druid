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
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.UnnestCursorFactory;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexCursorFactory;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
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
    final Rows rows = makeRows(
        """
        5
        [6, 7]
        [null, 8]
        []
        null
        """
    );
    assertValues(rows, "$[0]", ColumnType.LONG, null, 6L, null, null, null);
    assertValues(rows, "$[0]", ColumnType.DOUBLE, null, 6.0, null, null, null);
    assertValues(rows, "$[0]", ColumnType.FLOAT, null, 6.0, null, null, null);
    assertValues(rows, "$[0]", ColumnType.STRING, null, "6", null, null, null);
    assertValues(rows, "$[0]", ColumnType.LONG_ARRAY, null, List.of(6L), null, null, null);
    assertValues(rows, "$[0]", NO_TYPE, null, "6", null, null, null);
    assertValues(rows, "$[1]", ColumnType.LONG, null, 7L, 8L, null, null);
  }

  @Test
  public void testDoubles() throws IOException
  {
    final Rows rows = makeRows(
        """
        1.5
        [2.5, 3.5]
        [4.5]
        """
    );
    assertValues(rows, "$[0]", ColumnType.DOUBLE, null, 2.5, 4.5);
    assertValues(rows, "$[0]", ColumnType.FLOAT, null, 2.5, 4.5);
    assertValues(rows, "$[0]", ColumnType.LONG, null, 2L, 4L);
    assertValues(rows, "$[0]", ColumnType.STRING, null, "2.5", "4.5");
    assertValues(rows, "$[0]", NO_TYPE, null, "2.5", "4.5");
    assertValues(rows, "$[1]", ColumnType.DOUBLE, null, 3.5, null);
  }

  @Test
  public void testStrings() throws IOException
  {
    final Rows rows = makeRows(
        """
        "5"
        ["x", "y"]
        ["6", "x"]
        ["7.5"]
        ["true"]
        """
    );
    assertValues(rows, "$[0]", ColumnType.STRING, null, "x", "6", "7.5", "true");
    assertValues(
        rows,
        "$[0]",
        ColumnType.STRING_ARRAY,
        null,
        List.of("x"),
        List.of("6"),
        List.of("7.5"),
        List.of("true")
    );
    assertValues(rows, "$[0]", NO_TYPE, null, "x", "6", "7.5", "true");
    assertValues(rows, "$[0]", ColumnType.LONG, null, null, 6L, 7L, 1L);
    assertValues(rows, "$[0]", ColumnType.DOUBLE, null, null, 6.0, 7.5, 1.0);
    assertValues(rows, "$[0]", ColumnType.FLOAT, null, null, 6.0, 7.5, 1.0);
    assertValues(rows, "$[1]", ColumnType.STRING, null, "y", "x", null, null);
  }

  @Test
  public void testStringsAndNumbers() throws IOException
  {
    final Rows rows = makeRows(
        """
        5
        "x"
        [6, 7]
        ["y", 8]
        """
    );
    assertValues(rows, "$[0]", ColumnType.STRING, null, null, "6", "y");
    assertValues(rows, "$[0]", NO_TYPE, null, null, "6", "y");
    assertValues(rows, "$[0]", ColumnType.LONG, null, null, 6L, null);
    assertValues(rows, "$[0]", ColumnType.DOUBLE, null, null, 6.0, null);
    assertValues(rows, "$[1]", ColumnType.LONG, null, null, 7L, 8L);
  }

  /**
   * Empty arrays have no type, so only the strings and numbers tell the type of this column.
   */
  @Test
  public void testStringsAndNumbersWithEmptyArrays() throws IOException
  {
    final Rows rows = makeRows(
        """
        5
        "x"
        []
        """
    );
    assertValues(rows, "$[0]", ColumnType.STRING, null, null, null);
    assertValues(rows, "$[0]", ColumnType.LONG, null, null, null);
    assertValues(rows, "$[0]", NO_TYPE, null, null, null);
  }

  @Test
  public void testOnlyArrays() throws IOException
  {
    final Rows rows = makeRows(
        """
        [5, 6]
        [7]
        []
        null
        """
    );
    assertValues(rows, "$[0]", ColumnType.LONG, 5L, 7L, null, null);
    assertValues(rows, "$[0]", ColumnType.STRING, "5", "7", null, null);
    assertValues(rows, "$[0]", NO_TYPE, "5", "7", null, null);
    assertValues(rows, "$[1]", NO_TYPE, "6", null, null, null);
    assertValues(rows, "$[-1]", ColumnType.LONG, 6L, 7L, null, null);
    assertJsonQuery(rows, "$[0]", 5L, 7L, null, null);
    assertJsonQuery(rows, "$[-1]", 6L, 7L, null, null);
  }

  @Test
  public void testPositionsFromTheEnd() throws IOException
  {
    final Rows rows = makeRows(
        """
        5
        "x"
        [6, 7]
        ["y"]
        []
        null
        """
    );
    assertValues(rows, "$[-1]", ColumnType.STRING, null, null, "7", "y", null, null);
    assertValues(rows, "$[-1]", NO_TYPE, null, null, "7", "y", null, null);
    assertValues(rows, "$[-1]", ColumnType.LONG, null, null, 7L, null, null, null);
    assertValues(rows, "$[-2]", ColumnType.STRING, null, null, "6", null, null, null);
    assertJsonQuery(rows, "$[-1]", null, null, "7", "y", null, null);
    assertJsonQuery(rows, "$[-2]", null, null, "6", null, null, null);
  }

  @Test
  public void testJsonQuery() throws IOException
  {
    final Rows longs = makeRows(
        """
        5
        [6, 7]
        [null, 8]
        []
        null
        """
    );
    assertJsonQuery(longs, "$[0]", null, 6L, null, null, null);
    assertJsonQuery(longs, "$[1]", null, 7L, 8L, null, null);

    final Rows stringsAndNumbers = makeRows(
        """
        5
        "x"
        ["y", 8]
        []
        """
    );
    assertJsonQuery(stringsAndNumbers, "$[0]", null, null, "y", null);
    assertJsonQuery(stringsAndNumbers, "$[1]", null, null, "8", null);
  }

  /**
   * The column has an array type, so the path of the whole column turns a number into an array with one element.
   */
  @Test
  public void testJsonQueryOfWholeColumn() throws IOException
  {
    final Rows rows = makeRows(
        """
        5
        [6, 7]
        """
    );
    assertJsonQuery(rows, "$", List.of(5L), List.of(6L, 7L));
  }

  /**
   * A number has an element if another virtual column casts it to an array first.
   */
  @Test
  public void testElementsAfterCastToArray() throws IOException
  {
    final Rows rows = makeRows(
        """
        5
        [6, 7]
        """
    );
    final VirtualColumn arrays = new NestedFieldVirtualColumn("json", "$", "arrays", ColumnType.LONG_ARRAY);
    final VirtualColumns first = VirtualColumns.create(arrays, jsonQuery("arrays", "$[0]"));
    final VirtualColumns last = VirtualColumns.create(arrays, jsonQuery("arrays", "$[-1]"));
    final VirtualColumns lastAsString =
        VirtualColumns.create(arrays, new NestedFieldVirtualColumn("arrays", "$[-1]", "v0", ColumnType.STRING));
    assertRows(rows, first, ColumnType.NESTED_DATA, true, null, List.of(5L, 6L));
    assertRows(rows, last, ColumnType.NESTED_DATA, false, null, List.of(5L, 7L));
    assertRows(rows, lastAsString, ColumnType.STRING, false, null, List.of("5", "7"));
  }

  /**
   * Checks the values of {@code JSON_VALUE}, and that filters on these values find the right rows.
   */
  private static void assertValues(Rows rows, String path, @Nullable ColumnType type, Object... values)
  {
    final VirtualColumns columns = VirtualColumns.create(new NestedFieldVirtualColumn("json", path, "v0", type));
    final boolean vectorize = !isFromTheEnd(path);
    // without an expected type, the virtual column has strings
    final ColumnType valueType = type == null ? ColumnType.STRING : type;
    assertRows(rows, columns, valueType, vectorize, null, Arrays.asList(values));
    assertRows(rows, columns, valueType, vectorize, NullFilter.forColumn("v0"), filter(values, Objects::isNull));
    for (Object value : values) {
      if (value != null) {
        final DimFilter equals = new EqualityFilter("v0", valueType, value, null);
        final List<Object> others = filter(values, v -> v != null && !v.equals(value));
        assertRows(rows, columns, valueType, vectorize, equals, filter(values, value::equals));
        assertRows(rows, columns, valueType, vectorize, NotDimFilter.of(equals), others);
      }
    }
  }

  /**
   * Checks the values of {@code JSON_QUERY}, and that a filter finds the rows without a value.
   */
  private static void assertJsonQuery(Rows rows, String path, Object... values)
  {
    final VirtualColumns columns = VirtualColumns.create(jsonQuery("json", path));
    final ColumnType type = ColumnType.NESTED_DATA;
    final boolean vectorize = !isFromTheEnd(path);
    assertRows(rows, columns, type, vectorize, null, Arrays.asList(values));
    assertRows(rows, columns, type, vectorize, NullFilter.forColumn("v0"), filter(values, Objects::isNull));
  }

  private static VirtualColumn jsonQuery(String column, String path)
  {
    return new NestedFieldVirtualColumn(column, "v0", ColumnType.NESTED_DATA, null, true, path, false);
  }

  /**
   * Positions from the end are always read row by row.
   */
  private static boolean isFromTheEnd(String path)
  {
    return path.startsWith("$[-");
  }

  private static List<Object> filter(Object[] values, Predicate<Object> predicate)
  {
    return Arrays.stream(values).filter(predicate).collect(Collectors.toList());
  }

  private static void assertRows(
      Rows rows,
      VirtualColumns columns,
      ColumnType type,
      boolean vectorize,
      @Nullable DimFilter filter,
      List<Object> expected
  )
  {
    final String message = StringUtils.format("columns[%s] filter[%s]", columns, filter);
    final CursorBuildSpec buildSpec =
        CursorBuildSpec.builder()
                       .setVirtualColumns(columns)
                       .setFilter(filter == null ? null : filter.toFilter())
                       .setQueryContext(QueryContext.of(QueryContextParameters.VECTOR_SIZE, 2))
                       .build();
    final RowSignature signature = RowSignature.builder().add("v0", type).build();
    for (CursorFactory cursorFactory : List.of(rows.inMemory(), rows.inSegment(), rows.aboveUnnest())) {
      try (CursorHolder holder = cursorFactory.makeCursorHolder(buildSpec)) {
        Assertions.assertEquals(
            expected,
            readValues(FrameTestUtil.readRowsFromCursor(holder.asCursor(), signature)),
            message + " " + cursorFactory.getClass().getSimpleName()
        );
      }
    }
    try (CursorHolder holder = rows.inSegment().makeCursorHolder(buildSpec)) {
      Assertions.assertEquals(vectorize, holder.canVectorize(), message);
      if (vectorize) {
        Assertions.assertEquals(
            expected,
            readValues(FrameTestUtil.readRowsFromVectorCursor(holder.asVectorCursor(), signature)),
            message + " vectorized"
        );
      }
    }
  }

  /**
   * Values of the only column. Arrays are compared as lists, floats as doubles, and JSON as the value in it.
   */
  private static List<Object> readValues(Sequence<List<Object>> rows)
  {
    final List<Object> values = new ArrayList<>();
    for (List<Object> row : rows.toList()) {
      final Object value = StructuredData.unwrap(row.get(0));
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
   * The same rows in the memory of a task and in a segment.
   */
  private record Rows(CursorFactory inMemory, CursorFactory inSegment)
  {
    /**
     * An unnest of one element, which doesn't change the rows of the segment.
     * But virtual columns above it can't use the column of the segment.
     */
    private CursorFactory aboveUnnest()
    {
      return new UnnestCursorFactory(
          inSegment,
          new ExpressionVirtualColumn("unnest", "array(1)", ColumnType.LONG_ARRAY, TestExprMacroTable.INSTANCE),
          null
      );
    }
  }

  /**
   * Makes rows from lines of JSON.
   * With {@link #merge}, each row is in its own segment first.
   */
  private Rows makeRows(String lines) throws IOException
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
    final QueryableIndex segment =
        closer.closeLater(merge ? builder.buildMMappedMergedIndex() : builder.buildMMappedIndex());
    Assertions.assertInstanceOf(VariantColumn.class, segment.getColumnHolder("json").getColumn());
    return new Rows(
        new IncrementalIndexCursorFactory(closer.closeLater(builder.buildIncrementalIndex())),
        new QueryableIndexCursorFactory(segment)
    );
  }
}
