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

import java.nio.charset.StandardCharsets;

/**
 * Formats milliseconds since the epoch as the fixed-layout ISO8601 text {@code yyyy-MM-dd'T'HH:mm:ss.SSS} followed
 * by a zone, without creating Joda objects. The text is exactly what
 * {@link org.joda.time.format.ISODateTimeFormat#dateTime()} prints for the ISO chronology. This is the place for
 * code that converts between milliseconds and that text; it has no parser yet.
 * <p>
 * This class works on primitives only and knows nothing about time zone rules: callers pass local time fields as
 * milliseconds, along with the zone offset to print. It supports years 0000 through 9999 and zone offsets that are a
 * whole number of minutes and less than a day, which are the offsets a Joda time zone can have. Callers must check
 * {@link #isSupported(long)} (and {@link #isSupportedOffset(int)}, if they have an offset) and use Joda for
 * everything else; methods of this class throw {@link IAE} for unsupported values.
 */
public final class IsoDateTimeCodec
{
  /**
   * 0000-01-01T00:00:00.000, as milliseconds since 1970-01-01T00:00:00.000. Lowest supported value.
   */
  public static final long MIN_MILLIS = -62_167_219_200_000L;

  /**
   * 9999-12-31T23:59:59.999, as milliseconds since 1970-01-01T00:00:00.000. Highest supported value.
   */
  public static final long MAX_MILLIS = 253_402_300_799_999L;

  // Length of text with a zero offset, like "2000-01-01T00:00:00.000Z".
  private static final int LENGTH_UTC = 24;

  // Length of text with a nonzero offset, like "2000-01-01T00:00:00.000-08:00".
  private static final int LENGTH_WITH_OFFSET = 29;

  private static final long MILLIS_PER_DAY = 86_400_000L;
  private static final int MILLIS_PER_MINUTE = 60_000;
  private static final int MILLIS_PER_HOUR = 3_600_000;

  // 23:59, the largest whole-minute offset that DateTimeZone#forOffsetMillis accepts.
  private static final int MAX_OFFSET_MILLIS = 24 * MILLIS_PER_HOUR - MILLIS_PER_MINUTE;

  // Shifts the day number so day zero is 0000-03-01.
  private static final long DAYS_FROM_0000_03_01_TO_EPOCH = 719_468L;
  private static final int DAYS_PER_ERA = 146_097;
  private static final int YEARS_PER_ERA = 400;

  private IsoDateTimeCodec()
  {
    // No instantiation.
  }

  /**
   * Whether local time fields, given as milliseconds since 1970-01-01T00:00:00.000 local time, can be formatted by
   * this class.
   */
  public static boolean isSupported(final long localMillis)
  {
    return localMillis >= MIN_MILLIS && localMillis <= MAX_MILLIS;
  }

  /**
   * Whether a zone offset can be formatted by this class: a whole number of minutes between -23:59 and +23:59.
   */
  public static boolean isSupportedOffset(final int offsetMillis)
  {
    return offsetMillis % MILLIS_PER_MINUTE == 0
           && offsetMillis >= -MAX_OFFSET_MILLIS
           && offsetMillis <= MAX_OFFSET_MILLIS;
  }

  /**
   * Formats an instant in UTC, like "2000-01-01T00:00:00.000Z".
   *
   * @param utcMillis milliseconds since the epoch, for which {@link #isSupported(long)} must be true
   */
  public static String format(final long utcMillis)
  {
    final byte[] buf = new byte[LENGTH_UTC];
    write(buf, 0, utcMillis, 0);
    return new String(buf, StandardCharsets.ISO_8859_1);
  }

  /**
   * Formats local time fields and a zone offset, like "2000-01-01T00:00:00.000-08:00". A zero offset is printed
   * as "Z".
   *
   * @param localMillis  milliseconds since 1970-01-01T00:00:00.000 local time, for which {@link #isSupported(long)}
   *                     must be true. For an instant, this is the instant plus the offset.
   * @param offsetMillis zone offset, for which {@link #isSupportedOffset(int)} must be true
   */
  public static String format(final long localMillis, final int offsetMillis)
  {
    final byte[] buf = new byte[offsetMillis == 0 ? LENGTH_UTC : LENGTH_WITH_OFFSET];
    write(buf, 0, localMillis, offsetMillis);
    return new String(buf, StandardCharsets.ISO_8859_1);
  }

  /**
   * Formats two instants in UTC separated by a slash, like "2000-01-01T00:00:00.000Z/2000-01-02T00:00:00.000Z".
   *
   * @param startUtcMillis milliseconds since the epoch, for which {@link #isSupported(long)} must be true
   * @param endUtcMillis   milliseconds since the epoch, for which {@link #isSupported(long)} must be true
   */
  public static String formatInterval(final long startUtcMillis, final long endUtcMillis)
  {
    final byte[] buf = new byte[2 * LENGTH_UTC + 1];
    final int position = write(buf, 0, startUtcMillis, 0);
    buf[position] = '/';
    write(buf, position + 1, endUtcMillis, 0);
    return new String(buf, StandardCharsets.ISO_8859_1);
  }

  /**
   * Writes local time fields and a zone offset as ASCII bytes: {@link #LENGTH_UTC} bytes if the offset is zero, and
   * {@link #LENGTH_WITH_OFFSET} bytes otherwise. The caller must provide a large enough buffer.
   *
   * @return index after the last byte written
   */
  private static int write(final byte[] buf, final int position, final long localMillis, final int offsetMillis)
  {
    if (!isSupported(localMillis)) {
      throw new IAE("Cannot format millis[%d], must be between [%d] and [%d]", localMillis, MIN_MILLIS, MAX_MILLIS);
    }
    if (!isSupportedOffset(offsetMillis)) {
      throw new IAE("Cannot format offset[%d]", offsetMillis);
    }

    final long daysSinceEpoch = Math.floorDiv(localMillis, MILLIS_PER_DAY);
    final int millisOfDay = (int) (localMillis - daysSinceEpoch * MILLIS_PER_DAY);

    // Days to year, month and day of the proleptic Gregorian calendar, using Howard Hinnant's civil_from_days
    // algorithm: https://howardhinnant.github.io/date_algorithms.html#civil_from_days. An era is a 400-year cycle.
    // Years start in March inside the algorithm, so the leap day is the last day of a year.
    final long daysSinceMarchOfYearZero = daysSinceEpoch + DAYS_FROM_0000_03_01_TO_EPOCH;
    final long era = Math.floorDiv(daysSinceMarchOfYearZero, DAYS_PER_ERA);
    final int dayOfEra = (int) (daysSinceMarchOfYearZero - era * DAYS_PER_ERA);
    final int yearOfEra = (dayOfEra - dayOfEra / 1460 + dayOfEra / 36524 - dayOfEra / 146096) / 365;
    final int dayOfYear = dayOfEra - (365 * yearOfEra + yearOfEra / 4 - yearOfEra / 100);
    final int monthFromMarch = (5 * dayOfYear + 2) / 153;
    final int day = dayOfYear - (153 * monthFromMarch + 2) / 5 + 1;
    final int month = monthFromMarch < 10 ? monthFromMarch + 3 : monthFromMarch - 9;
    final int year = (int) (yearOfEra + era * YEARS_PER_ERA) + (month <= 2 ? 1 : 0);

    final int hour = millisOfDay / MILLIS_PER_HOUR;
    final int minute = (millisOfDay / MILLIS_PER_MINUTE) % 60;
    final int second = (millisOfDay / 1000) % 60;
    final int millis = millisOfDay % 1000;

    putTwoDigits(buf, position, year / 100);
    putTwoDigits(buf, position + 2, year % 100);
    buf[position + 4] = '-';
    putTwoDigits(buf, position + 5, month);
    buf[position + 7] = '-';
    putTwoDigits(buf, position + 8, day);
    buf[position + 10] = 'T';
    putTwoDigits(buf, position + 11, hour);
    buf[position + 13] = ':';
    putTwoDigits(buf, position + 14, minute);
    buf[position + 16] = ':';
    putTwoDigits(buf, position + 17, second);
    buf[position + 19] = '.';
    buf[position + 20] = (byte) ('0' + millis / 100);
    putTwoDigits(buf, position + 21, millis % 100);

    if (offsetMillis == 0) {
      buf[position + 23] = 'Z';
      return position + LENGTH_UTC;
    } else {
      final int absOffsetMinutes = Math.abs(offsetMillis) / MILLIS_PER_MINUTE;
      buf[position + 23] = (byte) (offsetMillis < 0 ? '-' : '+');
      putTwoDigits(buf, position + 24, absOffsetMinutes / 60);
      buf[position + 26] = ':';
      putTwoDigits(buf, position + 27, absOffsetMinutes % 60);
      return position + LENGTH_WITH_OFFSET;
    }
  }

  private static void putTwoDigits(final byte[] buf, final int position, final int value)
  {
    buf[position] = (byte) ('0' + value / 10);
    buf[position + 1] = (byte) ('0' + value % 10);
  }
}
