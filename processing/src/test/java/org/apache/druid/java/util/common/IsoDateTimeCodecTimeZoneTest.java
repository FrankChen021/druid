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

package org.apache.druid.java.util.common;

import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Days;
import org.joda.time.format.ISODateTimeFormat;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

/**
 * Verifies that the methods of {@link IsoDateTimeCodec} that take a time zone behave exactly like the Joda-based
 * code they replace. In SQL terms, local millis are a Calcite style timestamp, and local days a Calcite style date.
 */
public class IsoDateTimeCodecTimeZoneTest
{
  private static final long MILLIS_PER_DAY = 86_400_000L;
  private static final long MILLIS_PER_HOUR = 3_600_000L;

  private static final long YEAR_1800 = DateTimes.of("1800-01-01").getMillis();
  private static final long YEAR_1900 = DateTimes.of("1900-01-01").getMillis();
  private static final long YEAR_2100 = DateTimes.of("2100-01-01").getMillis();

  /**
   * Values at and around the limits of the fast paths, the limits of four-digit years, and the limits of "long".
   */
  private static final long[] EDGE_MILLIS = edgeMillis();

  @Test
  public void testFastPathLimits()
  {
    Assertions.assertEquals(DateTimes.of("0001-01-01").getMillis(), IsoDateTimeCodec.MIN_ZONED_MILLIS);
    Assertions.assertEquals(DateTimes.of("9999-01-01").getMillis(), IsoDateTimeCodec.MAX_ZONED_MILLIS);
  }

  @Test
  public void testFormatLocalMillisExamples()
  {
    final DateTimeZone losAngeles = DateTimes.inferTzFromString("America/Los_Angeles");
    final DateTimeZone kolkata = DateTimes.inferTzFromString("Asia/Kolkata");

    Assertions.assertEquals(
        "2000-01-02T03:04:05.006Z",
        IsoDateTimeCodec.formatLocalMillis(
            DateTimes.of("2000-01-02T03:04:05.006").getMillis(),
            DateTimeZone.UTC
        )
    );
    Assertions.assertEquals(
        "2021-08-01T12:00:00.000-07:00",
        IsoDateTimeCodec.formatLocalMillis(DateTimes.of("2021-08-01T12:00:00").getMillis(), losAngeles)
    );
    Assertions.assertEquals(
        "2021-12-01T23:59:59.999-08:00",
        IsoDateTimeCodec.formatLocalMillis(DateTimes.of("2021-12-01T23:59:59.999").getMillis(), losAngeles)
    );
    Assertions.assertEquals(
        "1969-12-31T23:59:59.999+05:30",
        IsoDateTimeCodec.formatLocalMillis(-1, kolkata)
    );
    Assertions.assertEquals(
        "0001-01-01T00:00:00.000Z",
        IsoDateTimeCodec.formatLocalMillis(IsoDateTimeCodec.MIN_ZONED_MILLIS, DateTimeZone.UTC)
    );
    Assertions.assertEquals(
        "9999-01-01T00:00:00.000Z",
        IsoDateTimeCodec.formatLocalMillis(IsoDateTimeCodec.MAX_ZONED_MILLIS, DateTimeZone.UTC)
    );

    // Local time in a gap: 02:30 does not exist on this day in Los Angeles, and is moved forward.
    Assertions.assertEquals(
        "2021-03-14T03:30:00.000-07:00",
        IsoDateTimeCodec.formatLocalMillis(DateTimes.of("2021-03-14T02:30:00").getMillis(), losAngeles)
    );

    // Local time in an overlap: 01:30 happens twice on this day in Los Angeles.
    Assertions.assertEquals(
        "2021-11-07T01:30:00.000-07:00",
        IsoDateTimeCodec.formatLocalMillis(DateTimes.of("2021-11-07T01:30:00").getMillis(), losAngeles)
    );

    // Outside the range of the fast path.
    Assertions.assertEquals(
        "-0001-06-01T00:00:00.000Z",
        IsoDateTimeCodec.formatLocalMillis(DateTimes.of("-0001-06-01").getMillis(), DateTimeZone.UTC)
    );
    Assertions.assertEquals(
        "12345-06-01T00:00:00.000Z",
        IsoDateTimeCodec.formatLocalMillis(DateTimes.of("12345-06-01").getMillis(), DateTimeZone.UTC)
    );
  }

  @Test
  public void testFormatLocalDaysExamples()
  {
    Assertions.assertEquals(
        "2021-01-01T00:00:00.000Z",
        IsoDateTimeCodec.formatLocalDays(
            (int) (DateTimes.of("2021-01-01").getMillis() / MILLIS_PER_DAY),
            DateTimeZone.UTC
        )
    );
    Assertions.assertEquals(
        "1969-12-31T00:00:00.000+09:00",
        IsoDateTimeCodec.formatLocalDays(-1, DateTimes.inferTzFromString("Asia/Seoul"))
    );
  }

  @Test
  public void testUtcMillisToLocalExamples()
  {
    final DateTimeZone losAngeles = DateTimes.inferTzFromString("America/Los_Angeles");
    final long millis = DateTimes.of("2021-08-01T03:00:00").getMillis();

    Assertions.assertEquals(millis, IsoDateTimeCodec.utcMillisToLocalMillis(millis, DateTimeZone.UTC));
    Assertions.assertEquals(
        DateTimes.of("2021-07-31T20:00:00").getMillis(),
        IsoDateTimeCodec.utcMillisToLocalMillis(millis, losAngeles)
    );
    Assertions.assertEquals(
        DateTimes.of("2021-08-01").getMillis() / MILLIS_PER_DAY,
        IsoDateTimeCodec.utcMillisToLocalDays(millis, DateTimeZone.UTC)
    );
    Assertions.assertEquals(
        DateTimes.of("2021-07-31").getMillis() / MILLIS_PER_DAY,
        IsoDateTimeCodec.utcMillisToLocalDays(millis, losAngeles)
    );
    Assertions.assertEquals(-1, IsoDateTimeCodec.utcMillisToLocalDays(-1, DateTimeZone.UTC));
  }

  @Test
  public void testEdgeValuesInAllTimeZones()
  {
    for (final DateTimeZone timeZone : allTimeZones()) {
      for (final long millis : EDGE_MILLIS) {
        assertSameAsJoda(millis, timeZone);
      }
    }
  }

  @Test
  public void testRandomValuesInAllTimeZones()
  {
    final Random random = new Random(9999);

    for (final DateTimeZone timeZone : allTimeZones()) {
      for (int i = 0; i < 300; i++) {
        // Mostly values where time zone rules are interesting, since most rules are from the last two centuries.
        assertSameAsJoda(randomBetween(random, YEAR_1800, YEAR_2100), timeZone);
      }
      for (int i = 0; i < 50; i++) {
        assertSameAsJoda(
            randomBetween(random, IsoDateTimeCodec.MIN_ZONED_MILLIS, IsoDateTimeCodec.MAX_ZONED_MILLIS),
            timeZone
        );
        assertSameAsJoda(random.nextLong(), timeZone);
      }
    }
  }

  @Test
  public void testAroundTransitionsInAllTimeZones()
  {
    // Offsets from the instant of a transition, and from the local times just before and after it. These cover the
    // local times inside of gaps and overlaps, and their edges.
    final long[] deltas = {
        -MILLIS_PER_DAY,
        -3 * MILLIS_PER_HOUR,
        -MILLIS_PER_HOUR - 1,
        -MILLIS_PER_HOUR,
        -MILLIS_PER_HOUR / 2,
        -1,
        0,
        1,
        MILLIS_PER_HOUR / 4,
        MILLIS_PER_HOUR / 2,
        MILLIS_PER_HOUR - 1,
        MILLIS_PER_HOUR,
        MILLIS_PER_HOUR + 1,
        3 * MILLIS_PER_HOUR,
        MILLIS_PER_DAY
    };

    // Most time zone rules are from the last two centuries. Rules that recur forever are also checked near the upper
    // limit of the fast paths.
    final long[][] windows = {
        {YEAR_1800, YEAR_2100},
        {DateTimes.of("9990-01-01").getMillis(), DateTimes.of("9999-06-01").getMillis()}
    };

    int numTransitions = 0;

    for (final DateTimeZone timeZone : allTimeZones()) {
      if (timeZone == null) {
        continue;
      }

      for (final long[] window : windows) {
        numTransitions += checkAroundTransitions(timeZone, window[0], window[1], deltas);
      }
    }

    // Sanity check that the loop above has done something.
    Assertions.assertTrue(numTransitions > 10_000, StringUtils.format("numTransitions[%d]", numTransitions));
  }

  /**
   * @return number of transitions found
   */
  private static int checkAroundTransitions(
      final DateTimeZone timeZone,
      final long start,
      final long end,
      final long[] deltas
  )
  {
    int numTransitions = 0;
    long transition = timeZone.nextTransition(start);
    long previous = start;

    while (transition > previous && transition < end) {
      numTransitions++;
      final long localBefore = transition + timeZone.getOffset(transition - 1);
      final long localAfter = transition + timeZone.getOffset(transition);

      for (final long delta : deltas) {
        assertSameAsJoda(transition + delta, timeZone);
        assertSameAsJoda(localBefore + delta, timeZone);
        assertSameAsJoda(localAfter + delta, timeZone);
      }

      // Start of the local days around the transition. Interesting when the transition is at local midnight.
      for (long day = Math.floorDiv(localBefore, MILLIS_PER_DAY) - 1;
           day <= Math.floorDiv(localAfter, MILLIS_PER_DAY) + 1;
           day++) {
        final long localMidnight = day * MILLIS_PER_DAY;
        assertSameAsJoda(localMidnight, timeZone);
        assertSameAsJoda(localMidnight - timeZone.getOffset(transition - 1), timeZone);
        assertSameAsJoda(localMidnight - timeZone.getOffset(transition), timeZone);
      }

      previous = transition;
      transition = timeZone.nextTransition(transition);
    }

    return numTransitions;
  }

  /**
   * The methods that take a time zone fall back to Joda for some inputs, so comparing their results with Joda does
   * not prove that the fast formatter is correct, or used at all. This test also calls it directly.
   */
  @Test
  public void testFixedOffsets()
  {
    final Random random = new Random(9999);
    final int[] offsets = {0, 60_000, -60_000, 3_600_000, -3_600_000, 19_800_000, -34_200_000, 50_400_000, -43_200_000};

    for (final int offset : offsets) {
      final DateTimeZone timeZone = DateTimeZone.forOffsetMillis(offset);

      for (int i = 0; i < 20_000; i++) {
        final long instant;
        if (i < EDGE_MILLIS.length) {
          instant = EDGE_MILLIS[i];
        } else if (i % 2 == 0) {
          instant = randomBetween(random, YEAR_1800, YEAR_2100);
        } else {
          instant = randomBetween(random, IsoDateTimeCodec.MIN_ZONED_MILLIS, IsoDateTimeCodec.MAX_ZONED_MILLIS);
        }

        if (instant < IsoDateTimeCodec.MIN_ZONED_MILLIS || instant > IsoDateTimeCodec.MAX_ZONED_MILLIS) {
          continue;
        }

        final String expected = ISODateTimeFormat.dateTime().print(new DateTime(instant, timeZone));
        Assertions.assertEquals(expected, IsoDateTimeCodec.format(instant + offset, offset));

        // The public method must give the same string for the local millis of this instant. Fixed offsets
        // have no gaps or overlaps, so the conversion is unambiguous.
        Assertions.assertEquals(expected, IsoDateTimeCodec.formatLocalMillis(instant + offset, timeZone));
      }
    }
  }

  @Test
  public void testDatesInAllTimeZones()
  {
    final Random random = new Random(9999);
    final int[] edgeDates = {
        Integer.MIN_VALUE,
        Integer.MIN_VALUE + 1,
        (int) (IsoDateTimeCodec.MIN_ZONED_MILLIS / MILLIS_PER_DAY) - 1,
        (int) (IsoDateTimeCodec.MIN_ZONED_MILLIS / MILLIS_PER_DAY),
        (int) (IsoDateTimeCodec.MIN_ZONED_MILLIS / MILLIS_PER_DAY) + 1,
        -1,
        0,
        1,
        (int) (IsoDateTimeCodec.MAX_ZONED_MILLIS / MILLIS_PER_DAY) - 1,
        (int) (IsoDateTimeCodec.MAX_ZONED_MILLIS / MILLIS_PER_DAY),
        (int) (IsoDateTimeCodec.MAX_ZONED_MILLIS / MILLIS_PER_DAY) + 1,
        Integer.MAX_VALUE - 1,
        Integer.MAX_VALUE
    };

    for (final DateTimeZone timeZone : allTimeZones()) {
      for (final int date : edgeDates) {
        assertFormatLocalDaysSameAsJoda(date, timeZone);
      }
      for (int i = 0; i < 100; i++) {
        assertFormatLocalDaysSameAsJoda(
            (int) (randomBetween(random, YEAR_1800, YEAR_2100) / MILLIS_PER_DAY),
            timeZone
        );
        assertFormatLocalDaysSameAsJoda(random.nextInt(), timeZone);
      }
    }
  }

  /**
   * Uses "value" as input of all methods, once as milliseconds since the epoch and once as local millis.
   */
  private static void assertSameAsJoda(final long value, @Nullable final DateTimeZone timeZone)
  {
    assertSameResult(
        () -> DateTimes.utc(value).withZone(timeZone).withZoneRetainFields(DateTimeZone.UTC).getMillis(),
        () -> IsoDateTimeCodec.utcMillisToLocalMillis(value, timeZone),
        "utcMillisToLocalMillis",
        value,
        timeZone
    );
    assertSameResult(
        () -> {
          final DateTime date = DateTimes.utc(value).withZone(timeZone).dayOfMonth().roundFloorCopy();
          return Days.daysBetween(DateTimes.EPOCH, date.withZoneRetainFields(DateTimeZone.UTC)).getDays();
        },
        () -> IsoDateTimeCodec.utcMillisToLocalDays(value, timeZone),
        "utcMillisToLocalDays",
        value,
        timeZone
    );
    assertSameResult(
        () -> ISODateTimeFormat.dateTime().print(new DateTime(value, DateTimeZone.UTC).withZoneRetainFields(timeZone)),
        () -> IsoDateTimeCodec.formatLocalMillis(value, timeZone),
        "formatLocalMillis",
        value,
        timeZone
    );
  }

  private static void assertFormatLocalDaysSameAsJoda(final int date, @Nullable final DateTimeZone timeZone)
  {
    assertSameResult(
        () -> ISODateTimeFormat.dateTime().print(DateTimes.EPOCH.plusDays(date).withZoneRetainFields(timeZone)),
        () -> IsoDateTimeCodec.formatLocalDays(date, timeZone),
        "formatLocalDays",
        date,
        timeZone
    );
  }

  /**
   * Asserts that two pieces of code return equal values, or throw exceptions of the same class with the same message.
   */
  private static void assertSameResult(
      final Supplier<Object> expected,
      final Supplier<Object> actual,
      final String method,
      final long value,
      @Nullable final DateTimeZone timeZone
  )
  {
    final Object expectedResult = resultOrException(expected);
    final Object actualResult = resultOrException(actual);

    if (!expectedResult.equals(actualResult)) {
      Assertions.fail(
          StringUtils.format(
              "%s for value[%d] and timeZone[%s]: expected[%s] but got[%s]",
              method,
              value,
              timeZone,
              expectedResult,
              actualResult
          )
      );
    }
  }

  private static Object resultOrException(final Supplier<Object> supplier)
  {
    try {
      return supplier.get();
    }
    catch (RuntimeException e) {
      return new ThrownException(e.getClass(), e.getMessage());
    }
  }

  private record ThrownException(Class<?> exceptionClass, @Nullable String message)
  {
  }

  private static long randomBetween(final Random random, final long min, final long max)
  {
    return min + (long) (random.nextDouble() * (max - min));
  }

  /**
   * All time zones known to Joda, a number of fixed offsets including ones with seconds and milliseconds, and null
   * (which Joda treats as the default time zone).
   */
  private static List<DateTimeZone> allTimeZones()
  {
    final List<DateTimeZone> timeZones = new ArrayList<>();
    timeZones.add(null);
    timeZones.add(DateTimeZone.UTC);

    for (final String id : DateTimeZone.getAvailableIDs()) {
      timeZones.add(DateTimes.inferTzFromString(id, false));
    }

    final int[] offsets = {
        0,
        1,
        -1,
        999,
        1_000,
        -1_000,
        59_999,
        60_000,
        -60_000,
        1_800_000,
        3_600_000,
        -3_600_000,
        3_661_001,
        -3_661_001,
        19_800_000,
        -34_200_000,
        50_400_000,
        -43_200_000,
        86_399_999,
        -86_399_999
    };
    for (final int offset : offsets) {
      timeZones.add(DateTimeZone.forOffsetMillis(offset));
    }

    return timeZones;
  }

  private static long[] edgeMillis()
  {
    final long[] anchors = {
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        0,
        IsoDateTimeCodec.MIN_ZONED_MILLIS,
        IsoDateTimeCodec.MAX_ZONED_MILLIS,
        DateTimes.of("-10000-01-01").getMillis(),
        DateTimes.of("-0001-01-01").getMillis(),
        DateTimes.of("0000-01-01").getMillis(),
        DateTimes.of("0000-03-01").getMillis(),
        DateTimes.of("0999-12-31T23:59:59.999").getMillis(),
        DateTimes.of("1000-01-01").getMillis(),
        DateTimes.of("1582-10-15").getMillis(),
        DateTimes.of("1600-02-29").getMillis(),
        DateTimes.of("1900-02-28T23:59:59.999").getMillis(),
        DateTimes.of("2000-02-29").getMillis(),
        DateTimes.of("2000-03-01").getMillis(),
        DateTimes.of("2400-02-29T23:59:59.999").getMillis(),
        DateTimes.of("9999-12-31T23:59:59.999").getMillis(),
        DateTimes.of("10000-01-01").getMillis(),
        DateTimes.of("100000-01-01").getMillis()
    };
    final long[] deltas = {
        -2 * MILLIS_PER_DAY,
        -MILLIS_PER_DAY,
        -MILLIS_PER_HOUR,
        -1,
        0,
        1,
        MILLIS_PER_HOUR,
        MILLIS_PER_DAY,
        2 * MILLIS_PER_DAY
    };

    final long[] retVal = new long[anchors.length * deltas.length];
    int i = 0;
    for (final long anchor : anchors) {
      for (final long delta : deltas) {
        // Wraps around for the limits of "long", which is fine: the wrapped values are also valid inputs.
        retVal[i++] = anchor + delta;
      }
    }
    return retVal;
  }
}
