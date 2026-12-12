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
import org.joda.time.Interval;
import org.joda.time.format.ISODateTimeFormat;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Random;

/**
 * Tests for the printing methods of {@link DateTimes} that take no time zone.
 */
public class DateTimesPrintTest
{
  private static final long MIN_PRINTABLE_MILLIS = DateTimes.COMPARE_DATE_AS_STRING_MIN.getMillis();
  private static final long MAX_PRINTABLE_MILLIS = DateTimes.COMPARE_DATE_AS_STRING_MAX.getMillis();
  private static final long MILLIS_PER_DAY = 86_400_000L;
  private static final long YEAR_1900 = DateTimes.of("1900-01-01").getMillis();
  private static final long YEAR_2100 = DateTimes.of("2100-01-01").getMillis();

  private static final int[] OFFSETS = {
      0,
      60_000,
      -60_000,
      3_600_000,
      -3_600_000,
      19_800_000,
      -34_200_000,
      50_400_000,
      -43_200_000,
      86_340_000,
      -86_340_000
  };

  @Test
  public void testLimits()
  {
    Assertions.assertEquals(DateTimes.of("0000-01-01T00:00:00.000Z").getMillis(), MIN_PRINTABLE_MILLIS);
    Assertions.assertEquals(DateTimes.of("9999-12-31T23:59:59.999Z").getMillis(), MAX_PRINTABLE_MILLIS);

    Assertions.assertTrue(DateTimes.canPrint(MIN_PRINTABLE_MILLIS));
    Assertions.assertTrue(DateTimes.canPrint(MAX_PRINTABLE_MILLIS));
    Assertions.assertTrue(DateTimes.canPrint(0));
    Assertions.assertFalse(DateTimes.canPrint(MIN_PRINTABLE_MILLIS - 1));
    Assertions.assertFalse(DateTimes.canPrint(MAX_PRINTABLE_MILLIS + 1));
    Assertions.assertFalse(DateTimes.canPrint(Long.MIN_VALUE));
    Assertions.assertFalse(DateTimes.canPrint(Long.MAX_VALUE));

    Assertions.assertTrue(DateTimes.canPrintOffset(0));
    Assertions.assertTrue(DateTimes.canPrintOffset(-28_800_000));
    Assertions.assertTrue(DateTimes.canPrintOffset(86_340_000));
    Assertions.assertFalse(DateTimes.canPrintOffset(1));
    Assertions.assertFalse(DateTimes.canPrintOffset(-1_000));
    Assertions.assertFalse(DateTimes.canPrintOffset(3_601_000));
    Assertions.assertFalse(DateTimes.canPrintOffset(Integer.MIN_VALUE));
    Assertions.assertFalse(DateTimes.canPrintOffset(Integer.MAX_VALUE));
    Assertions.assertTrue(DateTimes.canPrintOffset(-86_340_000));
    Assertions.assertFalse(DateTimes.canPrintOffset(86_400_000));
    Assertions.assertFalse(DateTimes.canPrintOffset(-86_400_000));
  }

  @Test
  public void testPrintExamples()
  {
    Assertions.assertEquals("1970-01-01T00:00:00.000Z", DateTimes.printUtc(0));
    Assertions.assertEquals("1969-12-31T23:59:59.999Z", DateTimes.printUtc(-1));
    Assertions.assertEquals("2000-02-29T12:34:56.789Z", DateTimes.printUtc(951_827_696_789L));
    Assertions.assertEquals("0000-01-01T00:00:00.000Z", DateTimes.printUtc(MIN_PRINTABLE_MILLIS));
    Assertions.assertEquals("9999-12-31T23:59:59.999Z", DateTimes.printUtc(MAX_PRINTABLE_MILLIS));

    Assertions.assertEquals("1970-01-01T00:00:00.000Z", DateTimes.printWithOffset(0, 0));
    Assertions.assertEquals("1970-01-01T00:00:00.000-08:00", DateTimes.printWithOffset(0, -28_800_000));
    Assertions.assertEquals("1970-01-01T00:00:00.000+05:30", DateTimes.printWithOffset(0, 19_800_000));
    Assertions.assertEquals("1970-01-01T00:00:00.000+00:01", DateTimes.printWithOffset(0, 60_000));
    Assertions.assertEquals("2000-02-29T12:34:56.789-23:59", DateTimes.printWithOffset(951_827_696_789L, -86_340_000));

    Assertions.assertEquals(
        "1970-01-01T00:00:00.000Z/2000-02-29T12:34:56.789Z",
        DateTimes.printUtcInterval(0, 951_827_696_789L)
    );
  }

  @Test
  public void testPrintSameAsJoda()
  {
    final Random random = new Random(9999);

    for (final int offset : OFFSETS) {
      final DateTimeZone timeZone = DateTimeZone.forOffsetMillis(offset);

      for (int i = 0; i < 50_000; i++) {
        final long instant = nextInstant(random, i, offset);
        final String expected = ISODateTimeFormat.dateTime().print(new DateTime(instant, timeZone));

        Assertions.assertEquals(expected, DateTimes.printWithOffset(instant + offset, offset));
        if (offset == 0) {
          Assertions.assertEquals(expected, DateTimes.printUtc(instant));
        }
      }
    }
  }

  @Test
  public void testPrintEveryOffsetSameAsJoda()
  {
    final Random random = new Random(9999);

    for (int offset = -86_340_000; offset <= 86_340_000; offset += 60_000) {
      final DateTimeZone timeZone = DateTimeZone.forOffsetMillis(offset);

      for (int i = 0; i < 40; i++) {
        final long instant = nextInstant(random, i, offset);
        Assertions.assertEquals(
            ISODateTimeFormat.dateTime().print(new DateTime(instant, timeZone)),
            DateTimes.printWithOffset(instant + offset, offset)
        );
      }
    }
  }

  @Test
  public void testPrintEveryDaySameAsJoda()
  {
    // Every day of the supported range, at a time of day that varies, to cover every month length and leap year rule.
    long millisOfDay = 0;
    for (long millis = MIN_PRINTABLE_MILLIS; millis <= MAX_PRINTABLE_MILLIS; millis += MILLIS_PER_DAY) {
      final long instant = millis + millisOfDay;
      Assertions.assertEquals(
          ISODateTimeFormat.dateTime().print(new DateTime(instant, DateTimeZone.UTC)),
          DateTimes.printUtc(instant)
      );
      millisOfDay = (millisOfDay + 7_919_533L) % MILLIS_PER_DAY;
    }
  }

  @Test
  public void testPrintIntervalSameAsJoda()
  {
    final Random random = new Random(9999);

    for (int i = 0; i < 50_000; i++) {
      final long a = nextInstant(random, i, 0);
      final long b = nextInstant(random, i + 1, 0);
      final Interval interval = Intervals.utc(Math.min(a, b), Math.max(a, b));

      Assertions.assertEquals(
          interval.toString(),
          DateTimes.printUtcInterval(interval.getStartMillis(), interval.getEndMillis())
      );
    }
  }

  @Test
  public void testUnsupportedValuesAreRejected()
  {
    Assertions.assertThrows(IAE.class, () -> DateTimes.printUtc(MIN_PRINTABLE_MILLIS - 1));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printUtc(MAX_PRINTABLE_MILLIS + 1));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printUtc(Long.MIN_VALUE));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printWithOffset(Long.MAX_VALUE, 0));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printWithOffset(0, 1_000));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printWithOffset(0, Integer.MIN_VALUE));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printUtcInterval(0, MAX_PRINTABLE_MILLIS + 1));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printUtcInterval(MIN_PRINTABLE_MILLIS - 1, 0));
    Assertions.assertThrows(IAE.class, () -> DateTimes.printWithOffset(0, 86_400_000));
  }

  /**
   * Returns an instant whose local time in a zone with the given offset is supported: the limits first, then values
   * that alternate between recent years and the whole supported range.
   */
  private static long nextInstant(final Random random, final int i, final int offset)
  {
    final long min = MIN_PRINTABLE_MILLIS - offset;
    final long max = MAX_PRINTABLE_MILLIS - offset;

    switch (i) {
      case 0:
        return min;
      case 1:
        return max;
      case 2:
        return min + 1;
      case 3:
        return max - 1;
      default:
        return i % 2 == 0 ? randomBetween(random, YEAR_1900, YEAR_2100) : randomBetween(random, min, max);
    }
  }

  private static long randomBetween(final Random random, final long min, final long max)
  {
    return min + Math.floorMod(random.nextLong(), max - min + 1);
  }
}
