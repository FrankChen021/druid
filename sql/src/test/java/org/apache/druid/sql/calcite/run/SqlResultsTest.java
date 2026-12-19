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

package org.apache.druid.sql.calcite.run;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSortedSet;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class SqlResultsTest extends InitializedNullHandlingTest
{
  private static final SqlResults.Context DEFAULT_CONTEXT = new SqlResults.Context(DateTimeZone.UTC, false);

  private ObjectMapper jsonMapper;

  @BeforeEach
  public void setUp()
  {
    jsonMapper = TestHelper.JSON_MAPPER;
  }

  @Test
  public void testCoerceStringArrays()
  {
    final List<String> stringList = Arrays.asList("x", "y", "z", null);
    final Object[] stringArray = new Object[]{"x", "y", "z", null};
    final String[] stringArray2 = new String[]{"x", "y", "z", null};

    assertCoerceArrayToList(stringList, stringList);
    assertCoerceArrayToList(stringList, stringArray);
    assertCoerceArrayToList(stringList, stringArray2);
    assertCoerceArrayToList(null, null);
    assertCoerceArrayToList(Collections.singletonList("a"), "a");
  }

  @Test
  public void testCoerceLongArrays()
  {
    final List<Long> listWithNull = Arrays.asList(1L, 2L, null, 3L);
    final Long[] arrayWithNull = new Long[]{1L, 2L, null, 3L};
    final List<Long> list = Arrays.asList(1L, 2L, 3L);
    final long[] array = new long[]{1L, 2L, 3L};

    assertCoerceArrayToList(listWithNull, listWithNull);
    assertCoerceArrayToList(listWithNull, arrayWithNull);
    assertCoerceArrayToList(list, list);
    assertCoerceArrayToList(list, array);
    assertCoerceArrayToList(null, null);
    assertCoerceArrayToList(Collections.singletonList(1L), 1L);
  }

  @Test
  public void testCoerceDoubleArrays()
  {
    final List<Double> listWithNull = Arrays.asList(1.1, 2.2, null, 3.3);
    final Double[] arrayWithNull = new Double[]{1.1, 2.2, null, 3.3};
    final List<Double> list = Arrays.asList(1.1, 2.2, 3.3);
    final double[] array = new double[]{1.1, 2.2, 3.3};

    assertCoerceArrayToList(listWithNull, listWithNull);
    assertCoerceArrayToList(listWithNull, arrayWithNull);
    assertCoerceArrayToList(list, list);
    assertCoerceArrayToList(list, array);
    assertCoerceArrayToList(null, null);
    assertCoerceArrayToList(Collections.singletonList(1.1), 1.1);
  }

  @Test
  public void testCoerceFloatArrays()
  {
    final List<Float> listWithNull = Arrays.asList(1.1f, 2.2f, null, 3.3f);
    final Float[] arrayWithNull = new Float[]{1.1f, 2.2f, null, 3.3f};
    final List<Float> list = Arrays.asList(1.1f, 2.2f, 3.3f);
    final float[] array = new float[]{1.1f, 2.2f, 3.3f};

    assertCoerceArrayToList(listWithNull, listWithNull);
    assertCoerceArrayToList(listWithNull, arrayWithNull);
    assertCoerceArrayToList(list, list);
    assertCoerceArrayToList(list, array);
    assertCoerceArrayToList(null, null);
    assertCoerceArrayToList(Collections.singletonList(1.1f), 1.1f);
  }

  @Test
  public void testCoerceNestedArrays()
  {
    List<?> nestedList = Arrays.asList(Arrays.asList(1L, 2L, 3L), Arrays.asList(4L, 5L, 6L));
    Object[] nestedArray = new Object[]{new Object[]{1L, 2L, 3L}, new Object[]{4L, 5L, 6L}};

    assertCoerceArrayToList(nestedList, nestedList);
    assertCoerceArrayToList(nestedList, nestedArray);
  }

  @Test
  public void testCoerceBoolean()
  {
    assertCoerce(false, false, SqlTypeName.BOOLEAN);
    assertCoerce(false, "xyz", SqlTypeName.BOOLEAN);
    assertCoerce(false, 0, SqlTypeName.BOOLEAN);
    assertCoerce(false, "false", SqlTypeName.BOOLEAN);
    assertCoerce(true, true, SqlTypeName.BOOLEAN);
    assertCoerce(true, "true", SqlTypeName.BOOLEAN);
    assertCoerce(true, 1, SqlTypeName.BOOLEAN);
    assertCoerce(true, 1.0, SqlTypeName.BOOLEAN);
    assertCoerce(null, null, SqlTypeName.BOOLEAN);

    assertCannotCoerce(Collections.emptyList(), SqlTypeName.BOOLEAN);
  }

  @Test
  public void testCoerceInteger()
  {
    assertCoerce(0, 0, SqlTypeName.INTEGER);
    assertCoerce(1, 1L, SqlTypeName.INTEGER);
    assertCoerce(1, 1f, SqlTypeName.INTEGER);
    assertCoerce(1, "1", SqlTypeName.INTEGER);
    assertCoerce(null, "1.1", SqlTypeName.INTEGER);
    assertCoerce(null, "xyz", SqlTypeName.INTEGER);
    assertCoerce(null, null, SqlTypeName.INTEGER);

    assertCannotCoerce(Collections.emptyList(), SqlTypeName.INTEGER);
    assertCannotCoerce(false, SqlTypeName.INTEGER);
  }

  @Test
  public void testCoerceBigint()
  {
    assertCoerce(0L, 0, SqlTypeName.BIGINT);
    assertCoerce(1L, 1L, SqlTypeName.BIGINT);
    assertCoerce(1L, 1f, SqlTypeName.BIGINT);
    assertCoerce(null, "1.1", SqlTypeName.BIGINT);
    assertCoerce(null, "xyz", SqlTypeName.BIGINT);
    assertCoerce(null, null, SqlTypeName.BIGINT);

    // Inconsistency with FLOAT, INTEGER, DOUBLE.
    assertCoerce(0L, false, SqlTypeName.BIGINT);
    assertCoerce(1L, true, SqlTypeName.BIGINT);

    assertCannotCoerce(Collections.emptyList(), SqlTypeName.BIGINT);
    assertCannotCoerce(new byte[]{(byte) 0xe0, 0x4f}, SqlTypeName.BIGINT);
  }

  @Test
  public void testCoerceFloat()
  {
    assertCoerce(0f, 0, SqlTypeName.FLOAT);
    assertCoerce(1f, 1L, SqlTypeName.FLOAT);
    assertCoerce(1f, 1f, SqlTypeName.FLOAT);
    assertCoerce(1.1f, "1.1", SqlTypeName.FLOAT);
    assertCoerce(null, "xyz", SqlTypeName.FLOAT);
    assertCoerce(null, null, SqlTypeName.FLOAT);

    assertCannotCoerce(Collections.emptyList(), SqlTypeName.FLOAT);
    assertCannotCoerce(false, SqlTypeName.FLOAT);
  }

  @Test
  public void testCoerceDouble()
  {
    assertCoerce(0d, 0, SqlTypeName.DOUBLE);
    assertCoerce(1d, 1L, SqlTypeName.DOUBLE);
    assertCoerce(1d, 1f, SqlTypeName.DOUBLE);
    assertCoerce(1.1d, "1.1", SqlTypeName.DOUBLE);
    assertCoerce(null, "xyz", SqlTypeName.DOUBLE);
    assertCoerce(null, null, SqlTypeName.DOUBLE);

    assertCannotCoerce(Collections.emptyList(), SqlTypeName.DOUBLE);
    assertCannotCoerce(false, SqlTypeName.DOUBLE);
  }

  @Test
  public void testCoerceString()
  {
    assertCoerce(null, null, SqlTypeName.VARCHAR);
    assertCoerce("1", 1, SqlTypeName.VARCHAR);
    assertCoerce("true", true, SqlTypeName.VARCHAR);
    assertCoerce("abc", "abc", SqlTypeName.VARCHAR);

    assertCoerce("[\"abc\",\"def\"]", ImmutableList.of("abc", "def"), SqlTypeName.VARCHAR);
    assertCoerce("[\"abc\",\"def\"]", ImmutableSortedSet.of("abc", "def"), SqlTypeName.VARCHAR);
    assertCoerce("[\"abc\",\"def\"]", new String[]{"abc", "def"}, SqlTypeName.VARCHAR);
    assertCoerce("[\"abc\",\"def\"]", new Object[]{"abc", "def"}, SqlTypeName.VARCHAR);

    assertCoerce("[\"abc\"]", ImmutableList.of("abc"), SqlTypeName.VARCHAR);
    assertCoerce("[\"abc\"]", ImmutableSortedSet.of("abc"), SqlTypeName.VARCHAR);
    assertCoerce("[\"abc\"]", new String[]{"abc"}, SqlTypeName.VARCHAR);
    assertCoerce("[\"abc\"]", new Object[]{"abc"}, SqlTypeName.VARCHAR);

    assertCannotCoerce(new Object(), SqlTypeName.VARCHAR);
  }

  @Test
  public void testCoerceTimestamp()
  {
    final long millis = DateTimes.of("2021-08-01T03:04:05.006").getMillis();
    final DateTimeZone losAngeles = DateTimes.inferTzFromString("America/Los_Angeles");
    final SqlResults.Context losAngelesContext = new SqlResults.Context(losAngeles, false);
    final long losAngelesMillis = DateTimes.of("2021-07-31T20:04:05.006").getMillis();

    assertCoerce(millis, millis, SqlTypeName.TIMESTAMP);
    assertCoerce(1L, 1, SqlTypeName.TIMESTAMP);
    assertCoerce(1L, 1.9d, SqlTypeName.TIMESTAMP);
    assertCoerce(millis, String.valueOf(millis), SqlTypeName.TIMESTAMP);
    assertCoerce(millis, DateTimes.utc(millis), SqlTypeName.TIMESTAMP);
    assertCoerce(millis, DateTimes.utc(millis).withZone(losAngeles), SqlTypeName.TIMESTAMP);
    assertCoerce(null, null, SqlTypeName.TIMESTAMP);

    for (final Object value : new Object[]{
        millis,
        (double) millis,
        String.valueOf(millis),
        DateTimes.utc(millis),
        DateTimes.utc(millis).withZone(losAngeles)
    }) {
      Assertions.assertEquals(
          losAngelesMillis,
          SqlResults.coerce(jsonMapper, losAngelesContext, value, SqlTypeName.TIMESTAMP, "fieldName"),
          StringUtils.format("Coerce [%s]", value)
      );
    }
    Assertions.assertNull(SqlResults.coerce(jsonMapper, losAngelesContext, null, SqlTypeName.TIMESTAMP, "fieldName"));

    assertCannotCoerce(true, SqlTypeName.TIMESTAMP);
    assertCannotCoerce(new Object(), SqlTypeName.TIMESTAMP);
    Assertions.assertThrows(
        NumberFormatException.class,
        () -> SqlResults.coerce(jsonMapper, DEFAULT_CONTEXT, "xyz", SqlTypeName.TIMESTAMP, "fieldName")
    );
  }

  @Test
  public void testCoerceDate()
  {
    final long millis = DateTimes.of("2021-08-01T03:04:05.006").getMillis();
    final int date = (int) (DateTimes.of("2021-08-01").getMillis() / 86_400_000L);
    final DateTimeZone losAngeles = DateTimes.inferTzFromString("America/Los_Angeles");
    final SqlResults.Context losAngelesContext = new SqlResults.Context(losAngeles, false);

    assertCoerce(date, millis, SqlTypeName.DATE);
    assertCoerce(0, 1, SqlTypeName.DATE);
    assertCoerce(-1, -1L, SqlTypeName.DATE);
    assertCoerce(date, String.valueOf(millis), SqlTypeName.DATE);
    assertCoerce(date, DateTimes.utc(millis), SqlTypeName.DATE);
    assertCoerce(null, null, SqlTypeName.DATE);

    for (final Object value : new Object[]{
        millis,
        (double) millis,
        String.valueOf(millis),
        DateTimes.utc(millis),
        DateTimes.utc(millis).withZone(losAngeles)
    }) {
      Assertions.assertEquals(
          date - 1,
          SqlResults.coerce(jsonMapper, losAngelesContext, value, SqlTypeName.DATE, "fieldName"),
          StringUtils.format("Coerce [%s]", value)
      );
    }

    // Before the epoch: 1969-12-31T23:59:59.999Z is still 1969-12-31 in Los Angeles, but 1970-01-01 in Seoul.
    Assertions.assertEquals(-1, SqlResults.coerce(jsonMapper, losAngelesContext, -1L, SqlTypeName.DATE, "fieldName"));
    Assertions.assertEquals(
        0,
        SqlResults.coerce(
            jsonMapper,
            new SqlResults.Context(DateTimes.inferTzFromString("Asia/Seoul"), false),
            -1L,
            SqlTypeName.DATE,
            "fieldName"
        )
    );

    assertCannotCoerce(true, SqlTypeName.DATE);
    assertCannotCoerce(new Object(), SqlTypeName.DATE);
    Assertions.assertThrows(
        NumberFormatException.class,
        () -> SqlResults.coerce(jsonMapper, DEFAULT_CONTEXT, "xyz", SqlTypeName.DATE, "fieldName")
    );
  }

  @Test
  public void testCoerceOfArrayOfPrimitives()
  {
    try {
      assertCoerce("", new byte[1], SqlTypeName.BIGINT);
      Assertions.fail("Should throw an exception");
    }
    catch (Exception e) {
      Assertions.assertEquals("Cannot coerce field [fieldName] from type [Byte Array] to type [BIGINT]", e.getMessage());
    }
  }

  @Test
  public void testCoerceUnsupportedType()
  {
    assertCannotCoerce("xyz", SqlTypeName.VARBINARY);
  }

  @Test
  public void testMayNotCoerceList()
  {
    Assertions.assertEquals("hello", SqlResults.coerceArrayToList("hello", false));
  }

  @Test
  public void testContextEqualsAndHashcode()
  {
    EqualsVerifier.forClass(SqlResults.Context.class).usingGetClass().verify();
  }

  private void assertCoerce(Object expected, Object toCoerce, SqlTypeName typeName)
  {
    Assertions.assertEquals(
        expected,
        SqlResults.coerce(jsonMapper, DEFAULT_CONTEXT, toCoerce, typeName, "fieldName"),
        StringUtils.format("Coerce [%s] to [%s]", toCoerce, typeName)
    );
  }

  private void assertCannotCoerce(Object toCoerce, SqlTypeName typeName)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> SqlResults.coerce(jsonMapper, DEFAULT_CONTEXT, toCoerce, typeName, ""),
        StringUtils.format("Coerce [%s] to [%s]", toCoerce, typeName)
    );

    Assertions.assertTrue(e.getMessage().contains("Cannot coerce"));
  }

  private void assertCoerceArrayToList(Object expected, Object toCoerce)
  {
    Object coerced = SqlResults.coerce(jsonMapper, DEFAULT_CONTEXT, toCoerce, SqlTypeName.ARRAY, "");
    Assertions.assertEquals(expected, coerced);
  }
}
