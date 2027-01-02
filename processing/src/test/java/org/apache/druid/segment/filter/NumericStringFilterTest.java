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

package org.apache.druid.segment.filter;

import com.google.common.base.Function;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.query.filter.ArrayContainsElementFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.column.ColumnType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

/**
 * Filters that compare strings with numbers. The strings count as the numbers that {@code CAST} makes of them,
 * so strings that aren't numbers count as null.
 */
@ParameterizedClass
@MethodSource("constructors")
public class NumericStringFilterTest extends BaseFilterTest
{
  private static final List<InputRow> ROWS = List.of(
      row(" 10", " 10"),
      row("-0.0", "-0.0"),
      row("-2", "-2"),
      row("10", "10"),
      row("10.0", "10.0"),
      row("10.5", "10.5"),
      row("1e1", "1e1"),
      row("9007199254740992", "9007199254740992"),
      row("9007199254740993", "9007199254740993"),
      row("abc", "abc"),
      row("empty", ""),
      row("false", "false"),
      row("null", null),
      row("true", "true")
  );

  public static Stream<Object[]> constructors()
  {
    return BaseFilterTest.makeConstructors().stream();
  }

  public NumericStringFilterTest(
      final String testName,
      final IndexBuilder indexBuilder,
      final Function<IndexBuilder, Pair<CursorFactory, Closeable>> finisher,
      final boolean cnf,
      final boolean optimize
  )
  {
    super(testName, ROWS, indexBuilder, finisher, cnf, optimize);
  }

  @AfterAll
  public static void tearDown() throws Exception
  {
    BaseFilterTest.tearDown(NumericStringFilterTest.class.getName());
  }

  @Test
  public void testEquality()
  {
    for (String column : columns()) {
      assertMatches(
          new EqualityFilter(column, ColumnType.LONG, 10L, null),
          List.of("10", "10.0", "1e1"),
          List.of("-0.0", "-2", "10.5", "9007199254740992", "9007199254740993", "false", "true")
      );
      assertMatches(
          new EqualityFilter(column, ColumnType.DOUBLE, 10.5, null),
          List.of("10.5"),
          List.of("-0.0", "-2", "10", "10.0", "1e1", "9007199254740992", "9007199254740993", "false", "true")
      );
      assertMatches(
          new EqualityFilter(column, ColumnType.LONG, 0L, null),
          List.of("-0.0", "false"),
          List.of("-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "9007199254740993", "true")
      );
      assertMatches(
          new EqualityFilter(column, ColumnType.DOUBLE, 1.0, null),
          List.of("true"),
          List.of("-0.0", "-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "9007199254740993", "false")
      );
    }
  }

  @Test
  public void testIn()
  {
    for (String column : columns()) {
      assertMatches(
          new TypedInFilter(column, ColumnType.LONG, List.of(10L, 1L), null, null),
          List.of("10", "10.0", "1e1", "true"),
          List.of("-0.0", "-2", "10.5", "9007199254740992", "9007199254740993", "false")
      );
      assertMatches(
          new TypedInFilter(column, ColumnType.DOUBLE, List.of(10.5, 0.0), null, null),
          List.of("-0.0", "10.5", "false"),
          List.of("-2", "10", "10.0", "1e1", "9007199254740992", "9007199254740993", "true")
      );
      assertMatches(
          new TypedInFilter(column, ColumnType.LONG, Arrays.asList(null, 10L), null, null),
          List.of(" 10", "10", "10.0", "1e1", "abc", "empty", "null"),
          List.of("-0.0", "-2", "10.5", "9007199254740992", "9007199254740993", "false", "true")
      );
      assertMatches(
          new TypedInFilter(column, ColumnType.LONG, Collections.singletonList(null), null, null),
          List.of(" 10", "abc", "empty", "null"),
          List.of("-0.0", "-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "9007199254740993", "false", "true")
      );
    }
  }

  @Test
  public void testArrayContainsElement()
  {
    for (String column : columns()) {
      assertMatches(
          new ArrayContainsElementFilter(column, ColumnType.LONG, 10L, null),
          List.of("10", "10.0", "1e1"),
          List.of("-0.0", "-2", "10.5", "9007199254740992", "9007199254740993", "false", "true")
      );
    }
  }

  @Test
  public void testRange()
  {
    for (String column : List.of("dim1", "vdim1")) {
      assertMatches(
          new RangeFilter(column, ColumnType.LONG, null, 10L, false, true, null),
          List.of("-0.0", "-2", "false", "true"),
          List.of("10", "10.0", "10.5", "1e1", "9007199254740992", "9007199254740993")
      );
      assertMatches(
          new RangeFilter(column, ColumnType.LONG, 10L, null, true, false, null),
          List.of("10.5", "9007199254740992", "9007199254740993"),
          List.of("-0.0", "-2", "10", "10.0", "1e1", "false", "true")
      );
      assertMatches(
          new RangeFilter(column, ColumnType.DOUBLE, 0.0, 10.5, false, true, null),
          List.of("-0.0", "10", "10.0", "1e1", "false", "true"),
          List.of("-2", "10.5", "9007199254740992", "9007199254740993")
      );
    }
  }

  @Test
  public void testNegativeZero()
  {
    for (String column : List.of("dim1", "vdim1")) {
      assertMatches(
          new EqualityFilter(column, ColumnType.DOUBLE, -0.0, null),
          List.of("-0.0", "false"),
          List.of("-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "9007199254740993", "true")
      );
      assertMatches(
          new RangeFilter(column, ColumnType.DOUBLE, -0.0, null, true, false, null),
          List.of("10", "10.0", "10.5", "1e1", "9007199254740992", "9007199254740993", "true"),
          List.of("-0.0", "-2", "false")
      );
    }
  }

  @Test
  public void testLongsThatDoublesCannotTellApart()
  {
    for (String column : columns()) {
      assertMatches(
          new EqualityFilter(column, ColumnType.LONG, 9007199254740993L, null),
          List.of("9007199254740993"),
          List.of("-0.0", "-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "false", "true")
      );
      assertMatches(
          new RangeFilter(column, ColumnType.LONG, 9007199254740992L, null, true, false, null),
          List.of("9007199254740993"),
          List.of("-0.0", "-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "false", "true")
      );
      assertMatches(
          new RangeFilter(column, ColumnType.LONG, 9007199254740993L, null, false, false, null),
          List.of("9007199254740993"),
          List.of("-0.0", "-2", "10", "10.0", "10.5", "1e1", "9007199254740992", "false", "true")
      );
      assertMatches(
          new RangeFilter(column, ColumnType.DOUBLE, 1e10, 1e300, false, false, null),
          List.of("9007199254740992", "9007199254740993"),
          List.of("-0.0", "-2", "10", "10.0", "10.5", "1e1", "false", "true")
      );
    }
  }

  private List<String> columns()
  {
    // Lists of strings are arrays with the auto schema. These filters only compare arrays with other arrays.
    return isAutoSchema() ? List.of("dim1", "vdim1") : List.of("dim1", "vdim1", "dim2");
  }

  /**
   * Checks the rows of a filter and of its negation. All other rows have to be unknown, so they match neither of them.
   */
  private void assertMatches(
      final DimFilter filter,
      final List<String> expectedRows,
      final List<String> expectedRowsOfNegation
  )
  {
    assertFilterMatches(filter, expectedRows);
    assertFilterMatches(NotDimFilter.of(filter), expectedRowsOfNegation);
  }

  /**
   * Has the string in the single-value column "dim1", and together with a number in the multi-value column "dim2".
   */
  private static InputRow row(final String name, @Nullable final String value)
  {
    return makeDefaultSchemaRow(name, value, Arrays.asList(value, "-7"));
  }
}
