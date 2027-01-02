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
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.dimension.ExtractionDimensionSpec;
import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.index.semantic.StringValueSetIndexes;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * An array of only strings or numbers is stored as one field, any other array as a field per element.
 * These tests read array elements of segments that have both kinds of arrays at the same path.
 */
@ParameterizedClass(name = "encoding = {0}, V10 = {1}, merge = {2}")
@MethodSource("constructorFeeder")
public class NestedArrayElementTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();
  @RegisterExtension
  public final CloserExtension closer = new CloserExtension();

  private final ObjectStorageEncoding encoding;
  private final boolean useV10;
  private final boolean merge;

  public NestedArrayElementTest(ObjectStorageEncoding encoding, boolean useV10, boolean merge)
  {
    this.encoding = encoding;
    this.useV10 = useV10;
    this.merge = merge;
  }

  public static List<Arguments> constructorFeeder()
  {
    final List<Arguments> constructors = new ArrayList<>();
    for (ObjectStorageEncoding encoding : ObjectStorageEncoding.values()) {
      for (boolean useV10 : new boolean[]{false, true}) {
        for (boolean merge : new boolean[]{false, true}) {
          constructors.add(Arguments.of(encoding, useV10, merge));
        }
      }
    }
    return constructors;
  }

  @BeforeAll
  public static void setUpStatic()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  @Test
  public void testStrings() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": ["y", "z"]}
        {"a": ["x", {"c": 1}]}
        {"a": ["y", null, "x"]}
        {"a": [null, {"c": 1}, "z"]}
        {"a": []}
        {"b": 1}
        """
    );
    assertValues(index, "$.a[0]", ColumnType.STRING, "y", "x", "y", null, null, null);
    assertValues(index, "$.a[1]", ColumnType.STRING, "z", null, null, null, null, null);
    assertValues(index, "$.a[2]", ColumnType.STRING, null, null, "x", "z", null, null);
    assertValues(index, "$.a[3]", ColumnType.STRING, null, null, null, null, null, null);
  }

  @Test
  public void testNumbers() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": [1, 2]}
        {"a": [3, {"c": 1}]}
        {"a": [4.5, 5.5]}
        {"a": [6.5, {"c": 1}]}
        {"a": [null, 7]}
        """
    );
    assertValues(index, "$.a[0]", ColumnType.LONG, 1L, 3L, 4L, 6L, null);
    assertValues(index, "$.a[0]", ColumnType.DOUBLE, 1.0, 3.0, 4.5, 6.5, null);
    assertValues(index, "$.a[1]", ColumnType.LONG, 2L, null, 5L, null, 7L);
  }

  @Test
  public void testStringsAndNumbers() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": ["x", "y"]}
        {"a": [5, {"c": 1}]}
        {"a": ["7", "8"]}
        {"a": [6, 9]}
        """
    );
    assertValues(index, "$.a[0]", ColumnType.STRING, "x", "5", "7", "6");
    assertValues(index, "$.a[0]", ColumnType.LONG, null, 5L, 7L, 6L);
    assertValues(index, "$.a[0]", ColumnType.DOUBLE, null, 5.0, 7.0, 6.0);
  }

  @Test
  public void testNestedArrays() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": [["x", "y"], {"c": 1}]}
        {"a": [["z", {"c": 1}]]}
        {"a": ["u", "v"]}
        {"a": [[["w", "x"], "y"]]}
        """
    );
    assertValues(index, "$.a[0][0]", ColumnType.STRING, "x", "z", null, null);
    assertValues(index, "$.a[0][1]", ColumnType.STRING, "y", null, null, "y");
    assertValues(index, "$.a[0][0][0]", ColumnType.STRING, null, null, null, "w");
    assertValues(index, "$.a[0]", ColumnType.STRING, null, null, "u", null);
    assertValues(index, "$.a[0]", ColumnType.STRING_ARRAY, List.of("x", "y"), null, List.of("u"), null);
  }

  @Test
  public void testRootArray() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        ["y", "z"]
        ["x", {"c": 1}]
        [["u", "v"], "w"]
        """
    );
    assertValues(index, "$[0]", ColumnType.STRING, "y", "x", null);
    assertValues(index, "$[1]", ColumnType.STRING, "z", null, "w");
    assertValues(index, "$[0][1]", ColumnType.STRING, null, null, "v");
  }

  /**
   * A string or a number is not an array with one element.
   */
  @Test
  public void testValueNextToArrays() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": "x", "b": 5, "c": 5}
        {"a": ["y", "z"], "b": [6, 7], "c": [6, 7]}
        {"a": ["x", {"c": 1}], "b": [], "c": [8.5]}
        """
    );
    assertValues(index, "$.a[0]", ColumnType.STRING, null, "y", "x");
    assertValues(index, "$.b[0]", ColumnType.LONG, null, 6L, null);
    assertValues(index, "$.c[0]", ColumnType.DOUBLE, null, 6.0, 8.5);
  }

  /**
   * Without an expected type, a virtual column has strings, also for a path with arrays or numbers.
   */
  @Test
  public void testWithoutExpectedType() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": ["x", "y"], "b": [1, 2]}
        {"a": [["u", "v"], {"c": 1}], "b": [3, {"c": 1}]}
        {"a": [5, {"c": 1}], "b": []}
        """
    );
    assertValues(index, "$.a[0]", null, "x", null, "5");
    assertValues(index, "$.b[0]", null, "1", "3", null);
    assertValues(index, "$.d[0]", null, null, null, null);
  }

  @Test
  public void testExtractionFn() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": ["y", "z"]}
        {"a": ["x", {"c": 1}]}
        """
    );
    final DimensionSpec upper = new ExtractionDimensionSpec("v0", "v0", new UpperExtractionFn(null));
    try (CursorHolder holder = makeCursorHolder(index, "$.a[0]", ColumnType.STRING, null)) {
      final Cursor cursor = holder.asCursor();
      final DimensionSelector selector = cursor.getColumnSelectorFactory().makeDimensionSelector(upper);
      Assertions.assertEquals("Y", selector.getObject());
      cursor.advance();
      Assertions.assertEquals("X", selector.getObject());
    }
  }

  /**
   * If only the field of the element has values, its indexes are used.
   */
  @Test
  public void testIndexesOfElementInOneField() throws IOException
  {
    final QueryableIndex index = makeSegment(
        """
        {"a": ["y", {"c": 1}]}
        {"a": ["x", {"c": 1}]}
        {"a": "y"}
        {"a": []}
        {"a": [null]}
        """
    );
    assertValues(index, "$.a[0]", ColumnType.STRING, "y", "x", null, null, null);
    final NestedDataComplexColumn column = (NestedDataComplexColumn) index.getColumnHolder("json").getColumn();
    Assertions.assertNotNull(
        column.getColumnIndexSupplier(NestedPathFinder.parseJsonPath("$.a[0]")).as(StringValueSetIndexes.class)
    );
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
    try (CursorHolder holder = makeCursorHolder(index, path, type, filter)) {
      Assertions.assertEquals(expected, readRows(holder.asCursor(), type), message);
      Assertions.assertTrue(holder.canVectorize());
      Assertions.assertEquals(expected, readVectors(holder.asVectorCursor()), message + " vectorized");
    }
  }

  private static List<Object> readRows(Cursor cursor, @Nullable ColumnType type)
  {
    final ColumnType valueType = type == null ? ColumnType.STRING : type;
    final ColumnSelectorFactory selectorFactory = cursor.getColumnSelectorFactory();
    final ColumnValueSelector<?> selector = selectorFactory.makeColumnValueSelector("v0");
    final DimensionSelector dimensionSelector = selectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("v0"));
    final List<Object> values = new ArrayList<>();
    while (!cursor.isDone()) {
      final Object object = ExprEval.ofType(ExpressionType.fromColumnType(valueType), selector.getObject()).value();
      final Object value = switch (valueType.getType()) {
        case STRING -> dimensionSelector.getObject();
        case LONG -> selector.isNull() ? null : selector.getLong();
        case DOUBLE -> selector.isNull() ? null : selector.getDouble();
        default -> object;
      };
      if (type != null) {
        // without an expected type, getObject() returns an array as it is
        Assertions.assertEquals(value, object);
      }
      values.add(toList(value));
      cursor.advance();
    }
    return values;
  }

  private static List<Object> readVectors(VectorCursor cursor)
  {
    final RowSignature signature = RowSignature.builder().add("v0", null).build();
    return FrameTestUtil.readRowsFromVectorCursor(cursor, signature)
                        .toList()
                        .stream()
                        .map(row -> toList(row.get(0)))
                        .collect(Collectors.toList());
  }

  /**
   * Arrays are compared as lists.
   */
  @Nullable
  private static Object toList(@Nullable Object value)
  {
    return value instanceof Object[] ? Arrays.asList((Object[]) value) : value;
  }

  private static CursorHolder makeCursorHolder(
      QueryableIndex index,
      String path,
      @Nullable ColumnType type,
      @Nullable DimFilter filter
  )
  {
    return new QueryableIndexCursorFactory(index).makeCursorHolder(
        CursorBuildSpec.builder()
                       .setVirtualColumns(
                           VirtualColumns.create(new NestedFieldVirtualColumn("json", path, "v0", type))
                       )
                       .setFilter(filter == null ? null : filter.toFilter())
                       .setQueryContext(QueryContext.of(QueryContextParameters.VECTOR_SIZE, 2))
                       .build()
    );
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
      rows.add(new MapBasedInputRow(rows.size(), List.of("json"), Map.of("json", value)));
    }
    final AutoTypeColumnSchema column = new AutoTypeColumnSchema(
        "json",
        null,
        NestedCommonFormatColumnFormatSpec.builder().setObjectStorageEncoding(encoding).build()
    );
    final IndexBuilder builder = IndexBuilder
        .create()
        .tmpDir(temporaryFolder.newFolder())
        .schema(
            IncrementalIndexSchema.builder()
                                  .withDimensionsSpec(new DimensionsSpec(List.of(column)))
                                  .withRollup(false)
                                  .build()
        )
        .rows(rows);
    if (useV10) {
      builder.useV10();
    }
    return closer.closeLater(merge ? builder.buildMMappedMergedIndex() : builder.buildMMappedIndex());
  }
}
