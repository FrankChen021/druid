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

package org.apache.druid.data.input.impl;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Throwables;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Tests that {@link SchemaDirectedJsonReader} behaves like {@link JsonReader},
 * that {@link SchemaDirectedJsonLineReader} behaves like {@link JsonLineReader},
 * and that they do not read a tree when the needed columns are enough.
 */
public class SchemaDirectedJsonReaderTest
{
  private static final List<String> DIMENSIONS = List.of("s", "n", "missing");
  private static final Set<String> NEEDED = Set.of("ts", "s", "n", "missing", "metric");
  private static final List<String> FIELDS = List.of("ts", "s", "n", "missing", "metric", "u", "v", "", "S");

  private static final TimestampSpec TIMESTAMP_SPEC = new TimestampSpec("ts", "auto", null);
  private static final DimensionsSpec DIMENSIONS_SPEC = new DimensionsSpec(DimensionsSpec.getDefaultSchemas(DIMENSIONS));
  private static final InputRowSchema SCHEMA = new InputRowSchema(
      TIMESTAMP_SPEC,
      DIMENSIONS_SPEC,
      ColumnsFilter.inclusionBased(NEEDED)
  );
  private static final InputRowSchema SCHEMA_WITHOUT_FILTER = new InputRowSchema(
      TIMESTAMP_SPEC,
      DIMENSIONS_SPEC,
      ColumnsFilter.all()
  );

  private interface ReaderFactory
  {
    InputEntityReader create(
        InputRowSchema schema,
        InputEntity source,
        JSONPathSpec flattenSpec,
        ObjectMapper mapper,
        boolean keepNullColumns
    );
  }

  public static Stream<String> records()
  {
    final int maxNumberLength = StreamReadConstraints.defaults().getMaxNumberLength();
    final int maxNestingDepth = StreamReadConstraints.defaults().getMaxNestingDepth();
    final int maxNameLength = StreamReadConstraints.defaults().getMaxNameLength();
    return Stream.of(
        // Scalars
        "{\"ts\":\"2021-06-25T00:00:00.001Z\",\"s\":\"hello\",\"n\":123,\"metric\":true,\"u\":\"x\",\"v\":1.5}",
        "{\"ts\":1624579200000,\"s\":\"\",\"n\":0,\"metric\":-0}",
        "{\"ts\":1,\"s\":2147483647,\"n\":2147483648,\"metric\":-2147483649}",
        "{\"ts\":1,\"s\":9223372036854775807,\"n\":9223372036854775808,\"metric\":-9223372036854775809}",
        "{\"ts\":1,\"s\":1.0,\"n\":-0.0,\"metric\":1e2}",
        "{\"ts\":1,\"s\":1e400,\"n\":-1e400,\"metric\":1e-400,\"u\":1e400}",
        "{\"ts\":1,\"s\":1" + "0".repeat(400) + ",\"u\":1" + "0".repeat(400) + "}",
        "{\"ts\":1,\"s\":0.1234567890123456789012345678901234567890}",
        "{\"ts\":1,\"s\":NaN}",
        "{\"ts\":1,\"u\":-Infinity}",
        "{\"ts\":1,\"s\":null,\"n\":false,\"u\":null}",
        "{\"ts\":1}",
        "{\"ts\":1,\"\":2,\"S\":3}",
        "  {  \"ts\" : 1 , \"s\"\t:\r\"a\" }  ",
        // Strings
        "{\"ts\":1,\"s\":\"\\uD800\",\"u\":\"\\uD800\",\"\\uD800\":1}",
        "{\"ts\":1,\"s\":\"\\uDC00\\uD800x\"}",
        "{\"ts\":1,\"s\":\"\\uD83D\\uDE00\",\"n\":\"😀é漢\",\"u\":\"😀é漢\",\"é\":\"é\"}",
        "{\"ts\":1,\"s\":\"\\\"\\\\\\/\\b\\f\\n\\r\\t\\u0000\",\"u\":\"\\\"\\\\\"}",
        "{\"ts\":1,\"s\":\"\\x\"}",
        "{\"ts\":1,\"u\":\"\\x\"}",
        "{\"ts\":1,\"u\":\"\t\"}",
        "{\"ts\":1,\"s\":\"\t\"}",
        "{\"\\u0074s\":1,\"\\u0073\":2}",
        // Duplicate fields
        "{\"ts\":1,\"s\":\"a\",\"s\":null,\"s\":\"b\",\"u\":1,\"u\":2}",
        "{\"ts\":1,\"s\":\"a\",\"n\":1,\"s\":null}",
        "{\"ts\":1,\"s\":{\"a\":1,\"b\":2,\"a\":3},\"u\":{\"a\":1,\"a\":3}}",
        "{\"ts\":\"bad\",\"ts\":1}",
        "{\"ts\":1,\"ts\":\"bad\"}",
        // Nested values
        "{\"ts\":1,\"s\":[],\"n\":{},\"u\":[],\"v\":{}}",
        "{\"ts\":1,\"s\":[null,\"a\",1,-2.5,true,9223372036854775808,\"\\uD800\"],\"u\":[null,\"a\",1]}",
        "{\"ts\":1,\"s\":[\"a\",[\"b\",[]],{\"x\":1}],\"u\":[\"a\",[\"b\"],{\"s\":1}]}",
        "{\"ts\":1,\"s\":{\"x\":[1,{\"y\":null}],\"s\":\"inner\"},\"u\":{\"ts\":5,\"s\":\"inner\"}}",
        "{\"ts\":[1],\"s\":1}",
        // Several objects in one record
        "{\"ts\":1,\"s\":\"a\",\"u\":\"x\"}{\"ts\":2,\"s\":\"b\",\"u\":\"y\"} \r {\"ts\":3,\"u\":\"é\"}\t{\"ts\":4,\"v\":4}",
        "{\"ts\":1} {\"ts\":\"bad\",\"u\":1} {\"ts\":3}",
        "{\"ts\":1} {\"ts\":\"bad\",\"u\":1} {\"ts\":",
        "{\"ts\":1} {\"ts\":2,}",
        "{\"ts\":1} 5",
        "{\"ts\":1} garbage",
        "{\"ts\":1} ]",
        "{\"ts\":1}, {\"ts\":2}",
        // Not an object
        "",
        "   ",
        "null",
        "5",
        "\"text\"",
        "[]",
        "[{\"ts\":1}]",
        "{}",
        // Malformed
        "{",
        "{\"ts\":1",
        "{\"ts\":1,",
        "{\"ts\":1,}",
        "{\"ts\":1,\"s\"",
        "{\"ts\":1,\"s\":",
        "{\"ts\":1,\"s\":}",
        "{\"ts\":1,\"s\":\"a",
        "{\"ts\":1,\"s\":[1,",
        "{\"ts\":1,\"s\":[1,]}",
        "{\"ts\":1,\"s\":{\"x\":1}",
        "{\"ts\":1,\"u\":[1,2}}",
        "{\"ts\":1,\"u\":{\"x\":[1,2]",
        "{\"ts\":1,\"u\":[1,]}",
        "{\"ts\":1,\"u\":tru}",
        "{\"ts\":1,\"u\":01}",
        "{\"ts\":1,\"u\":1.}",
        "{\"ts\":1 \"s\":2}",
        "{ts:1}",
        "{'ts':1}",
        "{\"ts\":1,/* comment */\"s\":2}",
        // Bad timestamps. The error shows the event
        "{\"ts\":\"bad\",\"u\":\"x\",\"s\":[1],\"n\":null,\"v\":{\"x\":1}}",
        "{\"s\":\"no timestamp\",\"u\":\"x\"}",
        "{\"ts\":null,\"u\":\"x\"}",
        "{\"ts\":9223372036854775807,\"u\":\"x\"}",
        // Read limits of Jackson
        "{\"ts\":1,\"s\":" + "1".repeat(maxNumberLength) + ",\"u\":" + "1".repeat(maxNumberLength) + "}",
        "{\"ts\":1,\"s\":" + "1".repeat(maxNumberLength + 1) + "}",
        "{\"ts\":1,\"u\":" + "1".repeat(maxNumberLength + 1) + "}",
        "{\"ts\":1,\"u\":0." + "1".repeat(maxNumberLength + 1) + "}",
        "{\"ts\":1,\"u\":[{\"x\":-" + "1".repeat(maxNumberLength + 1) + "}]}",
        "{\"ts\":1,\"u\":1e" + "1".repeat(maxNumberLength + 1) + "}",
        "{\"ts\":1,\"s\":" + "[".repeat(maxNestingDepth - 1) + "]".repeat(maxNestingDepth - 1) + "}",
        "{\"ts\":1,\"s\":" + "[".repeat(maxNestingDepth) + "]".repeat(maxNestingDepth) + "}",
        "{\"ts\":1,\"u\":" + "[".repeat(maxNestingDepth) + "]".repeat(maxNestingDepth) + "}",
        "{\"ts\":1,\"" + "x".repeat(maxNameLength + 10) + "\":1}"
    );
  }

  @ParameterizedTest
  @MethodSource("records")
  public void testSameResultAsTreeReaders(final String record)
  {
    assertSameResult(StringUtils.toUtf8(record));
    // The line reader must also continue in the same way after this record.
    assertSameResult(StringUtils.toUtf8("{\"ts\":1,\"u\":1}\n" + record + "\n{\"ts\":2,\"s\":\"last\"}\n"));
  }

  @Test
  public void testSameResultAsTreeReadersForInvalidUtf8()
  {
    final List<byte[]> sequences = List.of(
        new byte[]{(byte) 0x80},
        new byte[]{(byte) 0xC0, (byte) 0x80},
        new byte[]{(byte) 0xC3, 'x'},
        new byte[]{(byte) 0xE0, (byte) 0x80, (byte) 0x80},
        new byte[]{(byte) 0xED, (byte) 0xA0, (byte) 0x80},
        // This one is valid. It is the last character before the surrogates.
        new byte[]{(byte) 0xED, (byte) 0x9F, (byte) 0xBF},
        new byte[]{(byte) 0xF0, (byte) 0x80, (byte) 0x80, (byte) 0x80},
        new byte[]{(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80},
        new byte[]{(byte) 0xF5, (byte) 0x80, (byte) 0x80, (byte) 0x80},
        new byte[]{(byte) 0xFF}
    );
    for (final byte[] sequence : sequences) {
      for (final String field : List.of("s", "u")) {
        // Every byte of an ISO-8859-1 string is one character.
        final String text = new String(sequence, StandardCharsets.ISO_8859_1);
        assertSameResult(
            ("{\"ts\":1,\"" + field + "\":\"a" + text + "b\"}").getBytes(StandardCharsets.ISO_8859_1)
        );
      }
    }
  }

  @Test
  public void testSameResultAsTreeReadersForOtherEncodings()
  {
    final String oneObject = "{\"ts\":1,\"s\":\"é😀\",\"u\":[\"é\"]}";
    final String twoObjects = oneObject + " {\"ts\":2,\"s\":\"b\",\"u\":\"é\"}";
    for (final String record : List.of(oneObject, twoObjects, "{\"ts\":\"bad\",\"u\":\"é\"}")) {
      assertSameResult(record.getBytes(StandardCharsets.UTF_16BE));
      assertSameResult(record.getBytes(StandardCharsets.UTF_16LE));
      assertSameResult(record.getBytes(StandardCharsets.UTF_16));
      assertSameResult(record.getBytes(Charset.forName("UTF-32BE")));
      assertSameResult(record.getBytes(Charset.forName("UTF-32LE")));
      assertSameResult(StringUtils.toUtf8("\uFEFF" + record));
    }
  }

  @Test
  public void testSameResultAsTreeReadersForTooLongStrings()
  {
    final String tooLong = "\"" + "x".repeat(StreamReadConstraints.defaults().getMaxStringLength() + 1) + "\"";
    assertSameResult(SCHEMA, new ObjectMapper(), StringUtils.toUtf8("{\"ts\":1,\"u\":" + tooLong + "}"), false);

    // The limit can also be lower.
    final ObjectMapper mapper = new ObjectMapper(
        JsonFactory.builder()
                   .streamReadConstraints(StreamReadConstraints.builder().maxStringLength(20).build())
                   .build()
    );
    for (final int length : new int[]{1, 20, 21, 100}) {
      final String string = "\"" + "x".repeat(length) + "\"";
      assertSameResult(SCHEMA, mapper, StringUtils.toUtf8("{\"ts\":1,\"u\":[" + string + "]}"), false);
      assertSameResult(SCHEMA, mapper, StringUtils.toUtf8("{\"ts\":1,\"s\":" + string + "}"), false);
    }
  }

  @Test
  public void testSameResultAsTreeReadersWithParserFeatures()
  {
    final ObjectMapper lenient = new ObjectMapper()
        .configure(JsonParser.Feature.ALLOW_NON_NUMERIC_NUMBERS, true)
        .configure(JsonParser.Feature.ALLOW_SINGLE_QUOTES, true)
        .configure(JsonParser.Feature.ALLOW_UNQUOTED_FIELD_NAMES, true)
        .configure(JsonParser.Feature.ALLOW_COMMENTS, true)
        .configure(JsonParser.Feature.ALLOW_TRAILING_COMMA, true)
        .configure(JsonParser.Feature.ALLOW_MISSING_VALUES, true)
        .configure(JsonParser.Feature.ALLOW_NUMERIC_LEADING_ZEROS, true);
    final ObjectMapper strict = new ObjectMapper()
        .configure(JsonParser.Feature.STRICT_DUPLICATE_DETECTION, true);
    final List<String> records = new ArrayList<>(records().toList());
    records.addAll(List.of(
        "{\"ts\":1,\"s\":NaN,\"n\":Infinity,\"metric\":-Infinity,\"u\":NaN}",
        "{ts:1,s:'it\"s',u:'it\"s',n:007,v:007,}",
        "{\"ts\":1,\"s\":[,],\"u\":[,]}"
    ));
    for (final String record : records) {
      for (final ObjectMapper mapper : List.of(lenient, strict)) {
        assertSameResult(SCHEMA, mapper, StringUtils.toUtf8(record), false);
      }
    }
  }

  @Test
  public void testSameResultAsTreeReadersForRandomRecords()
  {
    final Random random = new Random(20261222);
    for (int i = 0; i < 2_000; i++) {
      final StringBuilder text = new StringBuilder();
      for (int j = random.nextInt(4); j >= 0; j--) {
        appendRandomObject(text, random, 0);
        text.append(List.of("", " ", "\n", "\r\n").get(random.nextInt(4)));
      }
      if (random.nextInt(3) == 0) {
        // Usually makes the text malformed.
        final int position = random.nextInt(text.length());
        switch (random.nextInt(3)) {
          case 0 -> text.setLength(position);
          case 1 -> text.deleteCharAt(position);
          default -> text.insert(position, "{}[],:\"\\1a\n ".charAt(random.nextInt(12)));
        }
      }
      assertSameResult(StringUtils.toUtf8(text.toString()));
    }
  }

  private static void appendRandomObject(final StringBuilder text, final Random random, final int depth)
  {
    text.append('{');
    if (depth == 0 && random.nextInt(20) != 0) {
      text.append("\"ts\":").append(random.nextInt(20) == 0 ? "\"bad\"" : random.nextInt(1_000_000));
    } else {
      text.append("\"x\":1");
    }
    for (int i = random.nextInt(8); i > 0; i--) {
      text.append(random.nextInt(5) == 0 ? " , " : ",");
      text.append('"').append(FIELDS.get(1 + random.nextInt(FIELDS.size() - 1))).append("\":");
      appendRandomValue(text, random, depth);
    }
    text.append('}');
  }

  private static void appendRandomValue(final StringBuilder text, final Random random, final int depth)
  {
    final List<String> scalars = List.of(
        "null",
        "true",
        "false",
        "\"\"",
        "\"plain text\"",
        "\"é漢😀\"",
        "\"\\uD800 \\uD83D\\uDE00 \\n\"",
        "0",
        "9223372036854775808",
        "1e400",
        "-1.5e-3"
    );
    switch (random.nextInt(depth > 3 ? 3 : 5)) {
      case 0 -> text.append(random.nextLong() >> random.nextInt(64));
      case 1 -> text.append(random.nextGaussian());
      case 2 -> text.append(scalars.get(random.nextInt(scalars.size())));
      case 3 -> appendRandomObject(text, random, depth + 1);
      default -> {
        text.append('[');
        for (int i = random.nextInt(4); i > 0; i--) {
          appendRandomValue(text, random, depth + 1);
          text.append(i == 1 ? "" : ",");
        }
        text.append(']');
      }
    }
  }

  @Test
  public void testOnlyReadsTreeWhenNeeded() throws IOException
  {
    final String record = "{\"ts\":1,\"s\":[\"a\",{\"x\":1}],\"n\":2,\"u\":{\"x\":[true]},\"v\":\"unused\",\"metric\":3.5}";
    for (final InputRowSchema schema : List.of(SCHEMA, SCHEMA_WITHOUT_FILTER)) {
      for (final ReaderFactory factory : List.<ReaderFactory>of(
          SchemaDirectedJsonReader::new,
          SchemaDirectedJsonLineReader::new
      )) {
        final TreeCountingMapper mapper = new TreeCountingMapper();
        final ByteEntity source = new ByteEntity(StringUtils.toUtf8(record));
        final InputRow row = readAll(factory.create(schema, source, null, mapper, false)).get(0);
        Assertions.assertEquals(1, row.getTimestampFromEpoch());
        Assertions.assertEquals(List.of("a", Map.of("x", 1L)), row.getRaw("s"));
        Assertions.assertEquals(2L, row.getRaw("n"));
        Assertions.assertNull(row.getRaw("missing"));
        Assertions.assertEquals(0, mapper.numTrees);

        Assertions.assertEquals("unused", row.getRaw("v"));
        Assertions.assertNull(row.getRaw("not a field"));
        Assertions.assertEquals(3.5, row.getMetric("metric"));
        Assertions.assertEquals(Set.of("ts", "n", "v", "metric"), ((MapBasedInputRow) row).getEvent().keySet());
        Assertions.assertEquals(1, mapper.numTrees);
      }
    }
  }

  @Test
  public void testReadsNoTreeForValidRecords() throws IOException
  {
    final String object = "{\"ts\":1,\"s\":\"é\",\"n\":[1,-2.5,\"a\",null,true,false,{\"x\":9223372036854775808}],\"u\":\"é\"}";
    for (final String record : List.of(
        object,
        "\uFEFF" + object,
        object + object + " " + object,
        "\uFEFF" + object + "\n" + object + "\n",
        "{\"ts\":1,\"s\":null,\"n\":true,\"metric\":false}",
        "{\"ts\":1,\"s\":1,\"n\":9223372036854775808,\"metric\":1e400}",
        "{\"ts\":1,\"s\":\"\\uD800\",\"n\":{},\"metric\":[]}",
        "{\"ts\":1}"
    )) {
      final byte[] bytes = StringUtils.toUtf8(record);
      for (final InputEntity source : List.of(new ByteEntity(bytes), new UnknownLengthEntity(bytes))) {
        for (final ReaderFactory factory : List.<ReaderFactory>of(
            SchemaDirectedJsonReader::new,
            SchemaDirectedJsonLineReader::new
        )) {
          final TreeCountingMapper mapper = new TreeCountingMapper();
          Assertions.assertFalse(readAll(factory.create(SCHEMA, source, null, mapper, false)).isEmpty());
          Assertions.assertEquals(0, mapper.numTrees);
        }
      }
    }
  }

  @Test
  public void testReadsTreeWhenObjectsAreSmallForTheNumberOfColumns() throws IOException
  {
    final List<String> dimensions = IntStream.range(0, 1_000).mapToObj(i -> "d" + i).toList();
    final InputRowSchema schema = new InputRowSchema(
        TIMESTAMP_SPEC,
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(dimensions)),
        ColumnsFilter.all()
    );
    // There are 1,001 needed columns and at most 4 values per byte, so a record needs at least 251 bytes per object.
    final String large = "{\"ts\":1,\"d5\":\"" + "x".repeat(251 - 16) + "\"}";
    final String small = "{\"ts\":1,\"d5\":\"" + "x".repeat(250 - 16) + "\"}";
    Assertions.assertEquals(251, large.length());

    Assertions.assertEquals(0, countTrees(SchemaDirectedJsonReader::new, schema, large));
    Assertions.assertEquals(1, countTrees(SchemaDirectedJsonReader::new, schema, small));
    Assertions.assertEquals(0, countTrees(SchemaDirectedJsonReader::new, schema, large + large));
    Assertions.assertEquals(1, countTrees(SchemaDirectedJsonReader::new, schema, small + small));
    Assertions.assertEquals(
        2,
        countTrees(SchemaDirectedJsonLineReader::new, schema, String.join("\n", large, small, large, small))
    );
    assertSameResult(schema, new ObjectMapper(), StringUtils.toUtf8(String.join("\n", large, small, large)), false);
  }

  private static int countTrees(final ReaderFactory factory, final InputRowSchema schema, final String text)
      throws IOException
  {
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final InputEntity source = new ByteEntity(StringUtils.toUtf8(text));
    Assertions.assertFalse(readAll(factory.create(schema, source, null, mapper, false)).isEmpty());
    return mapper.numTrees;
  }

  @Test
  public void testSameResultAsTreeReaderWhenOneReaderReadsManyRecords() throws IOException
  {
    final List<String> records = records().toList();
    final Random random = new Random(1);
    final MutableEntity source = new MutableEntity("");
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final InputEntityReader treeReader = new JsonReader(SCHEMA, source, null, new ObjectMapper(), false);
    final InputEntityReader reader = new SchemaDirectedJsonReader(SCHEMA, source, null, mapper, false);
    int numReadAsTree = 0;
    int numReadWithoutTree = 0;
    for (int i = 0; i < 50_000; i++) {
      // There are few unusual records at first, and later so many that the parser is turned off for a while.
      if (random.nextInt(i < 20_000 ? 50 : 3) == 0) {
        source.text = records.get(random.nextInt(records.size()));
        Assertions.assertEquals(describe(treeReader), describe(reader));
      } else {
        source.text = "{\"ts\":" + i + ",\"s\":\"a" + i + "\",\"u\":" + i + "}";
        final InputRow expected = readAll(treeReader).get(0);
        mapper.numTrees = 0;
        final InputRow actual = readAll(reader).get(0);
        if (i >= 20_000) {
          numReadAsTree += mapper.numTrees;
          numReadWithoutTree += 1 - mapper.numTrees;
        }
        Assertions.assertEquals(expected.getTimestamp(), actual.getTimestamp());
        Assertions.assertEquals(expected.getRaw("s"), actual.getRaw("s"));
        Assertions.assertNull(actual.getRaw("n"));
      }
    }
    Assertions.assertTrue(numReadAsTree > 0);
    Assertions.assertTrue(numReadWithoutTree > 0);
  }

  @Test
  public void testStopsParsingTwiceWhenRowsNeedTheTree() throws IOException
  {
    assertStopsParsingTwice(
        "{\"ts\":1,\"u\":1}",
        reader -> Assertions.assertEquals(1L, readAll(reader).get(0).getRaw("u"))
    );
  }

  @Test
  public void testStopsParsingTwiceWhenTimestampsAreBad() throws IOException
  {
    assertStopsParsingTwice(
        "{\"ts\":\"bad\",\"u\":1}",
        reader -> Assertions.assertThrows(ParseException.class, () -> readAll(reader))
    );
  }

  @Test
  public void testStopsParsingTwiceWhenRecordsAreMalformed() throws IOException
  {
    assertStopsParsingTwice(
        "{\"ts\":1,",
        reader -> Assertions.assertThrows(ParseException.class, () -> readAll(reader))
    );
  }

  @Test
  public void testStopsParsingTwiceWhenLaterObjectsAreMalformed() throws IOException
  {
    // The line reader ignores everything after the first object, so only the other reader can fail here.
    assertStopsParsingTwice(
        SchemaDirectedJsonReader::new,
        "{\"ts\":1,\"s\":\"a\"} ".repeat(20) + "garbage",
        reader -> Assertions.assertThrows(ParseException.class, () -> readAll(reader))
    );
  }

  @Test
  public void testStopsParsingTwiceWhenEverySecondRecordIsMalformed() throws IOException
  {
    final String objects = "{\"ts\":1,\"s\":\"a\"} ".repeat(20);
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final MutableEntity source = new MutableEntity(objects);
    final InputEntityReader reader = new SchemaDirectedJsonReader(SCHEMA, source, null, mapper, false);
    for (int i = 0; i < 200; i++) {
      source.text = objects + "garbage";
      Assertions.assertThrows(ParseException.class, () -> readAll(reader));
      source.text = objects;
      Assertions.assertEquals(20, readAll(reader).size());
    }
    mapper.numTrees = 0;
    readAll(reader);
    Assertions.assertEquals(1, mapper.numTrees);
  }

  @Test
  public void testStaysOffForLongerWhenAllRowsAreParsedBeforeTheyNeedTheTree() throws IOException
  {
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final InputEntity source = new ByteEntity(StringUtils.toUtf8("{\"ts\":1,\"u\":1}\n".repeat(1_000)));
    final InputEntityReader reader = new SchemaDirectedJsonLineReader(SCHEMA, source, null, mapper, false);
    for (final InputRow row : readAll(reader)) {
      Assertions.assertEquals(1L, row.getRaw("u"));
    }
    Assertions.assertEquals(1_000, mapper.numTrees);

    // The next 100 lines are read by the tree reader for each of the 1,000 trees.
    mapper.numTrees = 0;
    for (int i = 0; i < 101; i++) {
      Assertions.assertEquals(1_000, readAll(reader).size());
    }
    Assertions.assertEquals(100_000, mapper.numTrees);
  }

  @Test
  public void testManyTreesOfOneRecordDoNotTurnTheParserOff() throws IOException
  {
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final MutableEntity source = new MutableEntity("{\"ts\":1,\"u\":1}".repeat(1_000));
    final InputEntityReader reader = new SchemaDirectedJsonReader(SCHEMA, source, null, mapper, false);
    for (final InputRow row : readAll(reader)) {
      Assertions.assertEquals(1L, row.getRaw("u"));
    }
    Assertions.assertEquals(1_000, mapper.numTrees);

    mapper.numTrees = 0;
    source.text = "{\"ts\":1}";
    readAll(reader);
    Assertions.assertEquals(0, mapper.numTrees);
  }

  private interface ReaderConsumer
  {
    void accept(InputEntityReader reader) throws IOException;
  }

  private static void assertStopsParsingTwice(final String record, final ReaderConsumer readRecord) throws IOException
  {
    assertStopsParsingTwice(SchemaDirectedJsonReader::new, record, readRecord);
    assertStopsParsingTwice(SchemaDirectedJsonLineReader::new, record, readRecord);
  }

  private static void assertStopsParsingTwice(
      final ReaderFactory factory,
      final String record,
      final ReaderConsumer readRecord
  ) throws IOException
  {
    final String goodRecord = "{\"ts\":1,\"s\":\"a\"}";
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final MutableEntity source = new MutableEntity(record);
    final InputEntityReader reader = factory.create(SCHEMA, source, null, mapper, false);

    // A few of these records do not turn the parser off.
    for (int i = 0; i < 40; i++) {
      readRecord.accept(reader);
    }
    source.text = goodRecord;
    mapper.numTrees = 0;
    for (int i = 0; i < 1_000; i++) {
      readAll(reader);
    }
    Assertions.assertEquals(0, mapper.numTrees);

    // Many of them do.
    source.text = record;
    for (int i = 0; i < 200; i++) {
      readRecord.accept(reader);
    }
    source.text = goodRecord;
    mapper.numTrees = 0;
    for (int i = 0; i < 1_000; i++) {
      readAll(reader);
    }
    Assertions.assertEquals(1_000, mapper.numTrees);

    // The parser is on again after a while.
    for (int i = 0; i < 10_000; i++) {
      readAll(reader);
    }
    mapper.numTrees = 0;
    for (int i = 0; i < 1_000; i++) {
      readAll(reader);
    }
    Assertions.assertEquals(0, mapper.numTrees);
  }

  @Test
  public void testRowsDoNotDependOnSource() throws IOException
  {
    final MutableEntity source = new MutableEntity("{\"ts\":1,\"s\":\"first\",\"u\":\"x\"}");
    final InputEntityReader reader = new SchemaDirectedJsonReader(SCHEMA, source, null, new ObjectMapper(), false);
    final InputRow first = readAll(reader).get(0);
    source.text = "{\"ts\":2,\"s\":\"second\",\"u\":\"y\"}";
    final InputRow second = readAll(reader).get(0);
    Assertions.assertEquals("first", first.getRaw("s"));
    Assertions.assertEquals("x", first.getRaw("u"));
    Assertions.assertEquals("second", second.getRaw("s"));
    Assertions.assertEquals("y", second.getRaw("u"));
  }

  @Test
  public void testSampleIsTheSameAsWithTreeReaders() throws IOException
  {
    final InputEntity source = new ByteEntity(
        StringUtils.toUtf8("{\"ts\":1,\"s\":\"a\",\"u\":{\"x\":1}}\n{\"ts\":\"bad\",\"u\":1}\n{\"ts\":")
    );
    final ObjectMapper mapper = new ObjectMapper();
    Assertions.assertEquals(
        sampleAll(new JsonReader(SCHEMA, source, null, mapper, false)),
        sampleAll(new SchemaDirectedJsonReader(SCHEMA, source, null, mapper, false))
    );
    Assertions.assertEquals(
        sampleAll(new JsonLineReader(SCHEMA, source, null, mapper, false)),
        sampleAll(new SchemaDirectedJsonLineReader(SCHEMA, source, null, mapper, false))
    );
  }

  @Test
  public void testSampleReadsTrees() throws IOException
  {
    Assertions.assertEquals(countTreesOfSample(JsonReader::new), countTreesOfSample(SchemaDirectedJsonReader::new));
    Assertions.assertEquals(
        countTreesOfSample(JsonLineReader::new),
        countTreesOfSample(SchemaDirectedJsonLineReader::new)
    );
  }

  private static int countTreesOfSample(final ReaderFactory factory) throws IOException
  {
    final TreeCountingMapper mapper = new TreeCountingMapper();
    final ByteEntity source = new ByteEntity(StringUtils.toUtf8("{\"ts\":1,\"s\":\"a\"}"));
    try (final CloseableIterator<InputRowListPlusRawValues> samples =
             factory.create(SCHEMA, source, null, mapper, false).sample()) {
      Assertions.assertEquals(1, samples.next().getInputRows().size());
    }
    return mapper.numTrees;
  }

  @Test
  public void testReaderSelection()
  {
    final JSONPathSpec noDiscovery = new JSONPathSpec(false, null);
    final JSONPathSpec withFields = new JSONPathSpec(true, List.of(JSONPathFieldSpec.createNestedField("s", "$.u.s")));
    final InputRowSchema exclusions = new InputRowSchema(
        TIMESTAMP_SPEC,
        DIMENSIONS_SPEC,
        ColumnsFilter.exclusionBased(Set.of("u"))
    );
    final InputRowSchema discovery = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.builder().useSchemaDiscovery(true).build(),
        ColumnsFilter.all()
    );
    final InputRowSchema includeAll = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.builder()
                      .setDefaultSchemaDimensions(DIMENSIONS)
                      .setIncludeAllDimensions(true)
                      .build(),
        ColumnsFilter.inclusionBased(NEEDED)
    );
    final InputRowSchema noDimensions = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.EMPTY,
        ColumnsFilter.inclusionBased(NEEDED)
    );

    for (final InputRowSchema schema : List.of(SCHEMA, SCHEMA_WITHOUT_FILTER)) {
      assertReaders(SchemaDirectedJsonReader.class, SchemaDirectedJsonLineReader.class, schema, null);
      assertReaders(SchemaDirectedJsonReader.class, SchemaDirectedJsonLineReader.class, schema, JSONPathSpec.DEFAULT);
      assertReaders(SchemaDirectedJsonReader.class, SchemaDirectedJsonLineReader.class, schema, noDiscovery);
      assertReaders(JsonReader.class, JsonLineReader.class, schema, withFields);
    }
    for (final InputRowSchema schema : List.of(exclusions, discovery, includeAll, noDimensions)) {
      assertReaders(JsonReader.class, JsonLineReader.class, schema, null);
    }
  }

  private static void assertReaders(
      final Class<?> reader,
      final Class<?> lineReader,
      final InputRowSchema schema,
      final JSONPathSpec flattenSpec
  )
  {
    final ByteEntity source = new ByteEntity(new byte[0]);
    final JsonInputFormat streaming = new JsonInputFormat(flattenSpec, null, null, false, null, null);
    final JsonInputFormat delimited = new JsonInputFormat(flattenSpec, null, null, false, true, null);
    final JsonInputFormat nodes = new JsonInputFormat(flattenSpec, null, null, false, null, true);
    final JsonInputFormat batch = new JsonInputFormat(flattenSpec, null, null, true, null, null);
    Assertions.assertEquals(reader, streaming.createReader(schema, source, null).getClass());
    Assertions.assertEquals(lineReader, delimited.createReader(schema, source, null).getClass());
    Assertions.assertEquals(lineReader, batch.createReader(schema, source, null).getClass());
    Assertions.assertEquals(JsonNodeReader.class, nodes.createReader(schema, source, null).getClass());
  }

  private static void assertSameResult(final byte[] input)
  {
    final ObjectMapper mapper = new ObjectMapper();
    for (final InputRowSchema schema : List.of(SCHEMA, SCHEMA_WITHOUT_FILTER)) {
      for (final boolean keepNullColumns : new boolean[]{false, true}) {
        assertSameResult(schema, mapper, input, keepNullColumns);
      }
    }
  }

  private static void assertSameResult(
      final InputRowSchema schema,
      final ObjectMapper mapper,
      final byte[] input,
      final boolean keepNullColumns
  )
  {
    for (final JSONPathSpec flattenSpec : List.of(JSONPathSpec.DEFAULT, new JSONPathSpec(false, null))) {
      for (final InputEntity source : List.of(new ByteEntity(input), new UnknownLengthEntity(input))) {
        Assertions.assertEquals(
            describe(new JsonReader(schema, source, flattenSpec, mapper, keepNullColumns)),
            describe(new SchemaDirectedJsonReader(schema, source, flattenSpec, mapper, keepNullColumns))
        );
        Assertions.assertEquals(
            describe(new JsonLineReader(schema, source, flattenSpec, mapper, keepNullColumns)),
            describe(new SchemaDirectedJsonLineReader(schema, source, flattenSpec, mapper, keepNullColumns))
        );
      }
    }
  }

  /**
   * Everything that a caller can see: the content of each row, and the details of each error.
   */
  private static List<Object> describe(final InputEntityReader reader)
  {
    final List<Object> results = new ArrayList<>();
    try (final CloseableIterator<InputRow> rows = reader.read()) {
      while (true) {
        try {
          if (!rows.hasNext()) {
            break;
          }
          results.add(rows.next());
        }
        catch (ParseException e) {
          results.add(describe(e));
        }
      }
    }
    catch (Exception e) {
      results.add(describe(e));
    }
    // Look at the rows after reading all of them, because ingestion tasks do the same.
    return results.stream().map(result -> result instanceof InputRow row ? describe(row) : result).toList();
  }

  private static Object describe(final InputRow row)
  {
    final Map<String, Object> description = new LinkedHashMap<>();
    description.put("timestamp", row.getTimestamp());
    description.put("dimensions", row.getDimensions());
    for (final String field : FIELDS) {
      final Object value = row.getRaw(field);
      description.put("value of " + field, value);
      description.put("type of " + field, value == null ? null : value.getClass());
      description.put("dimension " + field, row.getDimension(field));
    }
    final Map<String, Object> event = ((MapBasedInputRow) row).getEvent();
    description.put("event", event.toString());
    description.put("keys", List.copyOf(event.keySet()));
    description.put("size", event.size());
    description.put("contains", FIELDS.stream().map(event::containsKey).toList());
    description.put("row", row);
    return description;
  }

  private static Object describe(final Exception e)
  {
    final List<Object> description = new ArrayList<>();
    for (final Throwable t : Throwables.getCausalChain(e)) {
      description.add(t.getClass());
      description.add(String.valueOf(t.getMessage()));
      if (t instanceof ParseException parseException) {
        description.add(String.valueOf(parseException.getInput()));
        description.add(parseException.isFromPartiallyValidRow());
      }
    }
    return description;
  }

  private static List<InputRow> readAll(final InputEntityReader reader) throws IOException
  {
    final List<InputRow> result = new ArrayList<>();
    try (final CloseableIterator<InputRow> rows = reader.read()) {
      rows.forEachRemaining(result::add);
    }
    return result;
  }

  private static List<Object> sampleAll(final InputEntityReader reader) throws IOException
  {
    final List<Object> result = new ArrayList<>();
    try (final CloseableIterator<InputRowListPlusRawValues> samples = reader.sample()) {
      while (samples.hasNext()) {
        final InputRowListPlusRawValues sample = samples.next();
        result.add(sample.getRawValuesList());
        result.add(sample.getInputRows() == null ? null : sample.getInputRows().toString());
        result.add(sample.getParseException() == null ? null : describe(sample.getParseException()));
      }
    }
    return result;
  }

  /**
   * Counts how many times something reads a tree.
   */
  private static class TreeCountingMapper extends ObjectMapper
  {
    private int numTrees;

    @Override
    public <T> T readValue(final JsonParser parser, final Class<T> valueType) throws IOException
    {
      numTrees++;
      return super.readValue(parser, valueType);
    }

    @Override
    public <T> T readValue(final byte[] bytes, final Class<T> valueType) throws IOException
    {
      numTrees++;
      return super.readValue(bytes, valueType);
    }

    @Override
    public <T> MappingIterator<T> readValues(
        final JsonParser parser,
        final Class<T> valueType
    ) throws IOException
    {
      numTrees++;
      return super.readValues(parser, valueType);
    }
  }

  private static class MutableEntity implements InputEntity
  {
    private String text;

    private MutableEntity(final String text)
    {
      this.text = text;
    }

    @Override
    public URI getUri()
    {
      return null;
    }

    @Override
    public InputStream openRaw()
    {
      return new ByteArrayInputStream(StringUtils.toUtf8(text));
    }
  }

  /**
   * An entity whose stream does not know how much data is left, and returns it in small pieces.
   */
  private static class UnknownLengthEntity extends ByteEntity
  {
    private UnknownLengthEntity(final byte[] bytes)
    {
      super(bytes);
    }

    @Override
    public InputStream openRaw()
    {
      return new ByteArrayInputStream(getBuffer().array())
      {
        @Override
        public synchronized int available()
        {
          return Math.min(1, super.available());
        }

        @Override
        public synchronized int read(final byte[] buffer, final int offset, final int length)
        {
          return super.read(buffer, offset, Math.min(length, 100));
        }
      };
    }
  }
}
