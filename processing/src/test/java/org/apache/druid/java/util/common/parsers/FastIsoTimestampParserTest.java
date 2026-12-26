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

package org.apache.druid.java.util.common.parsers;

import com.google.common.base.Function;
import com.google.common.collect.Maps;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.math.expr.Parser;
import org.apache.druid.query.expression.TimestampParseExprMacro;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.format.DateTimeFormatter;
import org.joda.time.format.DateTimeFormatterBuilder;
import org.joda.time.format.DateTimeParser;
import org.joda.time.format.ISODateTimeFormat;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Supplier;

/**
 * Tests {@link FastIsoTimestampParser} and the parsers that use it,
 * by comparing them with the Joda parsers that they must agree with.
 */
public class FastIsoTimestampParserTest
{
  private static final int NUM_RANDOM_INPUTS = 20_000;

  // UTC, daylight saving time with gaps of 60 and 30 minutes, and a fixed offset.
  // All but the first and the last one also have local mean time offsets with seconds in old years.
  private static final List<String> ZONES =
      List.of("UTC", "America/Los_Angeles", "Australia/Lord_Howe", "Asia/Kolkata", "-03:30");

  private static final Map<String, DateTimes.UtcFormatter> JODA_PARSERS =
      Maps.toMap(ZONES, zone -> createJodaParser(DateTimes.inferTzFromString(zone)));

  private static final Map<String, Expr> TIME_PARSE_EXPRESSIONS = Maps.toMap(
      ZONES,
      zone -> Parser.parse(
          StringUtils.format("timestamp_parse(t, null, '%s')", zone),
          new ExprMacroTable(List.of(new TimestampParseExprMacro()))
      )
  );

  private static final String MUTATION_CHARS = "0123456789-+:.,TtZzW \"";

  private static final Function<String, DateTime> ISO_PARSER = TimestampParser.createTimestampParser("iso");
  private static final Function<String, DateTime> AUTO_PARSER = TimestampParser.createTimestampParser("auto");

  @ParameterizedTest
  @ValueSource(strings = {
      "2024-02-29T12:34:56",
      "2024-02-29T12:34:56Z",
      "2024-02-29T12:34:56.1Z",
      "2024-02-29T12:34:56.12",
      "2024-02-29T12:34:56.123Z",
      "2024-02-29T12:34:56.1239Z",
      "2024-02-29T12:34:56.123456Z",
      "2024-02-29T12:34:56.999999999Z",
      "2024-02-29T12:34:56+08:00",
      "2024-02-29T12:34:56.123-05:30",
      "2024-02-29T12:34:56.123+00:00",
      "2024-02-29T12:34:56.123-00:00",
      "2024-02-29T12:34:56.123+23:59",
      "2024-02-29T12:34:56.123-23:59",
      "0000-01-01T00:00:00.000Z",
      "0000-01-01T00:00:00.000+23:59",
      "0000-02-29T00:00:00.000Z",
      "1582-10-10T00:00:00.000Z",
      "1900-02-28T23:59:59.999Z",
      "1969-12-31T23:59:59.999Z",
      "1970-01-01T00:00:00.000Z",
      "2000-02-29T00:00:00.000Z",
      "9999-12-31T23:59:59.999Z",
      "9999-12-31T23:59:59.999-23:59"
  })
  public void testHandled(final String input)
  {
    Assertions.assertTrue(assertMatchesJoda(input), input);
    Assertions.assertTrue(assertMatchesJoda(StringUtils.replace(input, "T", " ")), input);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // Accepted by at least one of the parsers that use the fast one.
      "2024",
      "2024-02",
      "2024-02-29",
      "2024-02-29T",
      "2024-02-29T12",
      "2024-02-29T12:34",
      "2024-02-29T12:34Z",
      "2024-02-29T12:34:56,123Z",
      "2024-02-29T12:34:56.123z",
      "2024-02-29t12:34:56.123Z",
      "2024-02-29T12:34:56.123+08",
      "2024-02-29T12:34:56.123+0800",
      "2024-02-29T12:34:56.123+08:00:01",
      "2024-02-29T12:34.567890123",
      "2024-02-29 12:34:56 UTC",
      "2024-02-29 12:34:56 America/Los_Angeles",
      "2024-02-29T12:34:56.123 Asia/Kolkata",
      "2024-2-29T12:34:56.123Z",
      "2024-060T12:34:56.123Z",
      "2024-W09-4T12:34:56.123Z",
      "12024-02-29T12:34:56.123Z",
      "+2024-02-29T12:34:56.123Z",
      "-2024-02-29T12:34:56.123Z",
      "-0001-01-01T00:00:00.000Z",
      "T12:34:56.123Z",
      "1709210096123",
      "20240229123456789",
      // Accepted once spaces and quotes are removed.
      "2024-02-29T12:34:56.123Z ",
      " 2024-02-29T12:34:56.123Z ",
      "\"2024-02-29T12:34:56.123Z\"",
      " \" 2024-02-29 12:34:56.123 \" ",
      // Rejected.
      "2023-02-29T00:00:00.000Z",
      "1900-02-29T00:00:00.000Z",
      "2024-00-01T00:00:00.000Z",
      "2024-13-01T00:00:00.000Z",
      "2024-01-00T00:00:00.000Z",
      "2024-01-32T00:00:00.000Z",
      "2024-04-31T00:00:00.000Z",
      "2024-01-01T24:00:00.000Z",
      "2024-01-01T24:00:00",
      "2024-01-01T00:60:00.000Z",
      "2016-12-31T23:59:60.000Z",
      "0000-00-00 00:00:00",
      "2024-02-29T12:34:56.Z",
      "2024-02-29T12:34:56.",
      "2024-02-29T12:34:56.1234567890Z",
      "2024-02-29T12:34:56.123ZZ",
      "2024-02-29T12:34:56.123+24:00",
      "2024-02-29T12:34:56.123+08:60",
      "2024-02-29T12:34:56.123+8:00",
      "2024-02-29T12:34:56.123+08:0",
      "2024-02-29T12:34:56.123+",
      "2024-02-29T12:34:56.123 +08:00",
      "2024-02-29T 1:34:56.123Z",
      "2024-02-29T-1:34:56.123Z",
      "2024/02/29T12:34:56.123Z",
      "2024-02-29_12:34:56.123Z",
      "202x-02-29T12:34:56.123Z",
      "x024-02-29T12:34:56.123Z",
      // Digits, but not ASCII ones.
      "\u0662\u0660\u0662\u0664-02-29T12:34:56.123Z",
      "not a timestamp at all"
  })
  public void testNotHandled(final String input)
  {
    // The parsers that use the fast one still remove spaces and quotes, so check the input as is here.
    for (final String zone : ZONES) {
      Assertions.assertEquals(
          FastIsoTimestampParser.NOT_PARSED,
          FastIsoTimestampParser.tryParse(input, true, DateTimes.inferTzFromString(zone)),
          input
      );
    }
    assertMatchesJoda(input);
  }

  @Test
  public void testSeparator()
  {
    final String input = "2024-02-29 12:34:56.123Z";
    Assertions.assertEquals(
        DateTimes.of("2024-02-29T12:34:56.123Z").getMillis(),
        FastIsoTimestampParser.tryParse(input, true, DateTimeZone.UTC)
    );
    Assertions.assertEquals(
        FastIsoTimestampParser.NOT_PARSED,
        FastIsoTimestampParser.tryParse(input, false, DateTimeZone.UTC)
    );
  }

  @Test
  public void testDefaultZone()
  {
    final DateTimeZone zone = DateTimes.inferTzFromString("America/Los_Angeles");

    Assertions.assertEquals(
        DateTimes.of("2024-02-29T20:34:56.123Z").getMillis(),
        FastIsoTimestampParser.tryParse("2024-02-29T12:34:56.123", false, zone)
    );

    // An offset in the input takes precedence.
    Assertions.assertEquals(
        DateTimes.of("2024-02-29T12:34:56.123Z").getMillis(),
        FastIsoTimestampParser.tryParse("2024-02-29T12:34:56.123Z", false, zone)
    );

    // This local time does not exist, so Joda must reject it.
    Assertions.assertEquals(
        FastIsoTimestampParser.NOT_PARSED,
        FastIsoTimestampParser.tryParse("2024-03-10T02:30:00", false, zone)
    );
    assertMatchesJoda("2024-03-10T02:30:00");

    // This one exists twice. Joda uses the earlier one.
    Assertions.assertEquals(
        DateTimes.of("2024-11-03T08:30:00Z").getMillis(),
        FastIsoTimestampParser.tryParse("2024-11-03T01:30:00", false, zone)
    );
    assertMatchesJoda("2024-11-03T01:30:00");
  }

  @Test
  public void testRandomInputs()
  {
    final Random random = new Random(0);
    int numHandled = 0;
    for (int i = 0; i < NUM_RANDOM_INPUTS; i++) {
      final String timestamp = randomTimestamp(random);
      if (assertMatchesJoda(timestamp)) {
        numHandled++;
      }
      assertMatchesJoda(mutate(timestamp, random));
    }

    // Verify that the test really covers the fast parser.
    Assertions.assertTrue(numHandled > NUM_RANDOM_INPUTS / 2, () -> "Too few inputs were handled");
  }

  /**
   * Verifies that the fast parser returns either {@link FastIsoTimestampParser#NOT_PARSED} or the same as Joda,
   * and that the parsers that use it return or throw the same as without it.
   *
   * @return whether the fast parser handled the input in UTC
   */
  private static boolean assertMatchesJoda(final String input)
  {
    // "iso" format of timestampSpec.
    final Object isoResult = resultOf(() -> DateTimes.of(ParserUtils.stripQuotes(input)));
    assertHandledLikeJoda(input, false, DateTimeZone.UTC, resultOf(() -> DateTimes.of(input)));
    Assertions.assertEquals(isoResult, resultOf(() -> ISO_PARSER.apply(input)), input);

    // "auto" format of timestampSpec.
    Assertions.assertEquals(resultOf(() -> parseAutoWithJoda(input)), resultOf(() -> AUTO_PARSER.apply(input)), input);

    // TIME_PARSE without a pattern.
    boolean handledInUtc = false;
    for (final String zoneId : ZONES) {
      final DateTimeZone zone = DateTimes.inferTzFromString(zoneId);
      final Object expected = resultOf(() -> JODA_PARSERS.get(zoneId).parse(input));
      final boolean handled = assertHandledLikeJoda(input, true, zone, expected);
      Assertions.assertEquals(
          expected instanceof DateTime ? ((DateTime) expected).getMillis() : null,
          evalTimeParse(input, zoneId),
          input
      );
      if (DateTimeZone.UTC.equals(zone)) {
        handledInUtc = handled;
      }
    }
    return handledInUtc;
  }

  private static boolean assertHandledLikeJoda(
      final String input,
      final boolean allowSpaceSeparator,
      final DateTimeZone zone,
      final Object expected
  )
  {
    final long millis = FastIsoTimestampParser.tryParse(input, allowSpaceSeparator, zone);
    if (millis == FastIsoTimestampParser.NOT_PARSED) {
      return false;
    }
    Assertions.assertInstanceOf(DateTime.class, expected, input);
    Assertions.assertEquals(((DateTime) expected).getMillis(), millis, input);
    return true;
  }

  /**
   * Returns the result, or a description of the exception.
   */
  private static Object resultOf(final Supplier<DateTime> supplier)
  {
    try {
      return supplier.get();
    }
    catch (RuntimeException e) {
      return e.getClass().getName() + ": " + e.getMessage();
    }
  }

  /**
   * Same as the "auto" format of {@link TimestampParser}, but without the fast parser.
   */
  private static DateTime parseAutoWithJoda(final String input)
  {
    if (input.chars().allMatch(c -> c >= '0' && c <= '9')) {
      return DateTimes.utc(Long.parseLong(input));
    }
    final String stripped = ParserUtils.stripQuotes(input);
    final int lastSpace = stripped.lastIndexOf(' ');
    final DateTimeZone zone =
        lastSpace > 0 ? ParserUtils.getDateTimeZone(stripped.substring(lastSpace + 1)) : null;
    if (zone == null) {
      return JODA_PARSERS.get("UTC").parse(stripped).withZone(DateTimeZone.UTC);
    } else {
      return JODA_PARSERS.get("UTC").parse(stripped.substring(0, lastSpace)).withZone(zone);
    }
  }

  /**
   * Same as the parser that the "auto" format and TIME_PARSE fall back to.
   */
  private static DateTimes.UtcFormatter createJodaParser(final DateTimeZone zone)
  {
    final DateTimeFormatter offset = new DateTimeFormatterBuilder().appendTimeZoneOffset("Z", true, 2, 4).toFormatter();
    final DateTimeParser timeOrOffset = new DateTimeFormatterBuilder()
        .append(
            null,
            new DateTimeParser[]{
                new DateTimeFormatterBuilder().appendLiteral('T').toParser(),
                new DateTimeFormatterBuilder().appendLiteral(' ').toParser()
            }
        )
        .appendOptional(ISODateTimeFormat.timeElementParser().getParser())
        .appendOptional(offset.getParser())
        .toParser();

    return DateTimes.wrapFormatter(
        new DateTimeFormatterBuilder()
            .append(ISODateTimeFormat.dateElementParser())
            .appendOptional(timeOrOffset)
            .toFormatter()
            .withZone(zone)
    );
  }

  @Nullable
  private static Object evalTimeParse(final String input, final String zoneId)
  {
    return TIME_PARSE_EXPRESSIONS.get(zoneId)
                                 .eval(InputBindings.forInputSupplier("t", ExpressionType.STRING, () -> input))
                                 .value();
  }

  /**
   * Returns a timestamp that has the form that the fast parser handles most of the time, and is valid most of the time.
   */
  private static String randomTimestamp(final Random random)
  {
    final StringBuilder builder = new StringBuilder();
    appendField(builder, random, 4, random.nextInt(4) == 0 ? 0 : 1850, random.nextInt(4) == 0 ? 9999 : 2150);
    builder.append('-');
    appendField(builder, random, 2, 1, 12);
    builder.append('-');
    // Days 29, 30 and 31 are not valid in every month.
    appendField(builder, random, 2, 1, random.nextInt(10) == 0 ? 31 : 28);
    builder.append(random.nextBoolean() ? 'T' : ' ');
    appendField(builder, random, 2, 0, 23);
    builder.append(':');
    appendField(builder, random, 2, 0, 59);
    builder.append(':');
    appendField(builder, random, 2, 0, 59);

    if (random.nextInt(4) != 0) {
      builder.append('.');
      final int digits = random.nextInt(10) == 0 ? random.nextInt(12) : 3;
      for (int i = 0; i < digits; i++) {
        builder.append((char) ('0' + random.nextInt(10)));
      }
    }

    switch (random.nextInt(4)) {
      case 0:
        break;
      case 1:
        builder.append('Z');
        break;
      default:
        builder.append(random.nextBoolean() ? '+' : '-');
        appendField(builder, random, 2, 0, 23);
        builder.append(':');
        appendField(builder, random, 2, 0, 59);
    }
    return builder.toString();
  }

  /**
   * Appends a number between min and max, or rarely any other number that has the same number of digits.
   */
  private static void appendField(
      final StringBuilder builder,
      final Random random,
      final int digits,
      final int min,
      final int max
  )
  {
    final int value = random.nextInt(200) == 0
                      ? random.nextInt(digits == 4 ? 10_000 : 100)
                      : min + random.nextInt(max - min + 1);
    builder.append(StringUtils.format("%0" + digits + "d", value));
  }

  /**
   * Replaces, removes or inserts one to three characters.
   */
  private static String mutate(final String input, final Random random)
  {
    final StringBuilder builder = new StringBuilder(input);
    final int mutations = 1 + random.nextInt(3);
    for (int i = 0; i < mutations; i++) {
      final char c = MUTATION_CHARS.charAt(random.nextInt(MUTATION_CHARS.length()));
      final int position = random.nextInt(builder.length());
      switch (random.nextInt(3)) {
        case 0:
          builder.setCharAt(position, c);
          break;
        case 1:
          builder.deleteCharAt(position);
          break;
        default:
          builder.insert(position, c);
      }
    }
    return builder.toString();
  }
}
