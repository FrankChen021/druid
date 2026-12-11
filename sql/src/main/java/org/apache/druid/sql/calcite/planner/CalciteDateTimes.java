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

package org.apache.druid.sql.calcite.planner;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.java.util.common.DateTimes;
import org.joda.time.DateTimeZone;
import org.joda.time.format.ISODateTimeFormat;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;

/**
 * Equivalents of the Joda-based conversions in {@link Calcites} that avoid intermediate Joda objects, for use on
 * per-value paths of SQL result handling. Every method returns exactly what the corresponding Joda-based code
 * returns. Inputs that the fast paths do not handle (for example, values before 0001-01-01T00:00:00.000 or after
 * 9999-01-01T00:00:00.000, or a null time zone) are delegated to the Joda-based code.
 */
public final class CalciteDateTimes
{
  private static final long MILLIS_PER_DAY = 86_400_000L;
  private static final int MILLIS_PER_MINUTE = 60_000;
  private static final int MILLIS_PER_HOUR = 3_600_000;

  /**
   * 0001-01-01T00:00:00.000Z. Lower limit of the fast paths.
   */
  static final long MIN_FAST_MILLIS = -62_135_596_800_000L;

  /**
   * 9999-01-01T00:00:00.000Z. Upper limit of the fast paths. Together with {@link #MIN_FAST_MILLIS}, this keeps a
   * margin of about one year from the years -1 and 10000, which is far more than any time zone offset. Therefore
   * the fast paths cannot overflow, and always print a year between 0 and 9999.
   */
  static final long MAX_FAST_MILLIS = 253_370_764_800_000L;

  // Shifts the day number so day zero is 0000-03-01.
  private static final long DAYS_FROM_0000_03_01_TO_EPOCH = 719_468L;
  private static final int DAYS_PER_ERA = 146_097;
  private static final int YEARS_PER_ERA = 400;

  private static final int LENGTH_WITHOUT_ZONE = "yyyy-MM-ddTHH:mm:ss.SSS".length();

  private CalciteDateTimes()
  {
    // No instantiation.
  }

  /**
   * Equivalent to {@code Calcites.jodaToCalciteTimestamp(DateTimes.utc(millis), timeZone)}.
   *
   * @param millis   milliseconds since the epoch
   * @param timeZone session time zone
   *
   * @return Calcite style millis
   */
  public static long millisToCalciteTimestamp(final long millis, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == DateTimeZone.UTC) {
      return millis;
    } else if (timeZone == null || millis < MIN_FAST_MILLIS || millis > MAX_FAST_MILLIS) {
      return Calcites.jodaToCalciteTimestamp(DateTimes.utc(millis), timeZone);
    } else {
      // This is what DateTime#withZoneRetainFields does when the target zone is UTC.
      return timeZone.convertUTCToLocal(millis);
    }
  }

  /**
   * Equivalent to {@code Calcites.jodaToCalciteDate(DateTimes.utc(millis), timeZone)}.
   *
   * @param millis   milliseconds since the epoch
   * @param timeZone session time zone
   *
   * @return Calcite style date
   */
  public static int millisToCalciteDate(final long millis, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == null || millis < MIN_FAST_MILLIS || millis > MAX_FAST_MILLIS) {
      return Calcites.jodaToCalciteDate(DateTimes.utc(millis), timeZone);
    }

    if (timeZone == DateTimeZone.UTC) {
      return (int) Math.floorDiv(millis, MILLIS_PER_DAY);
    }

    // Floor to the start of the local day. If local midnight does not exist due to a time zone transition, Joda
    // shifts it forward by the length of the gap. The result is later on the same local day, and the number of days
    // is then computed with a division that truncates towards zero. Do the same here.
    final long localMidnight = Math.floorDiv(timeZone.convertUTCToLocal(millis), MILLIS_PER_DAY) * MILLIS_PER_DAY;
    final long startOfDay = timeZone.convertLocalToUTC(localMidnight, false, millis);
    return (int) (timeZone.convertUTCToLocal(startOfDay) / MILLIS_PER_DAY);
  }

  /**
   * Equivalent to {@code ISODateTimeFormat.dateTime().print(Calcites.calciteTimestampToJoda(timestamp, timeZone))}.
   *
   * @param timestamp Calcite style timestamp
   * @param timeZone  session time zone
   *
   * @return ISO8601 string with millisecond precision in the session time zone, like "2000-01-01T00:00:00.000Z" or
   * "2000-01-01T00:00:00.000-08:00"
   */
  public static String calciteTimestampToIsoString(final long timestamp, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == null || timestamp < MIN_FAST_MILLIS || timestamp > MAX_FAST_MILLIS) {
      return printWithJoda(timestamp, timeZone);
    }

    if (timeZone == DateTimeZone.UTC) {
      return print(timestamp, 0);
    }

    // The Calcite style timestamp is a local time. Convert it to an instant in the same way as
    // DateTimeZone#convertLocalToUTC(long, boolean, long) does when given the local time as the original instant,
    // which is what DateTime#withZoneRetainFields does when the source zone is UTC.
    final int offsetAtTimestamp = timeZone.getOffset(timestamp);
    long instant = timestamp - offsetAtTimestamp;
    int offset = timeZone.getOffset(instant);
    if (offset != offsetAtTimestamp) {
      instant = timeZone.convertLocalToUTC(timestamp, false);
      offset = timeZone.getOffset(instant);
    }

    if (offset % MILLIS_PER_MINUTE != 0) {
      // Offsets with seconds are only found in old local mean time rules. Not worth a fast path.
      return printWithJoda(timestamp, timeZone);
    }

    // The printed fields are those of the instant in the session time zone. These are not always the same as the
    // fields of the Calcite style timestamp: a local time in a gap is moved forward.
    return print(instant + offset, offset);
  }

  /**
   * Equivalent to {@code ISODateTimeFormat.dateTime().print(Calcites.calciteDateToJoda(date, timeZone))}.
   *
   * @param date     Calcite style date
   * @param timeZone session time zone
   *
   * @return ISO8601 string with millisecond precision in the session time zone
   */
  public static String calciteDateToIsoString(final int date, @Nullable final DateTimeZone timeZone)
  {
    // The time fields of a Calcite style date are those of midnight UTC on that day, so it can be handled as a
    // Calcite style timestamp.
    return calciteTimestampToIsoString(date * MILLIS_PER_DAY, timeZone);
  }

  private static String printWithJoda(final long timestamp, @Nullable final DateTimeZone timeZone)
  {
    return ISODateTimeFormat.dateTime().print(Calcites.calciteTimestampToJoda(timestamp, timeZone));
  }

  /**
   * Prints local time fields and a zone offset like {@link ISODateTimeFormat#dateTime()} does.
   *
   * @param localMillis  milliseconds since 1970-01-01T00:00:00.000 local time. The year must be between 0 and 9999.
   * @param offsetMillis zone offset, which must be a whole number of minutes
   *
   * @return ISO8601 string with millisecond precision, like "2000-01-01T00:00:00.000Z" or
   * "2000-01-01T00:00:00.000-08:00"
   */
  @VisibleForTesting
  static String print(final long localMillis, final int offsetMillis)
  {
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

    final byte[] buf = new byte[LENGTH_WITHOUT_ZONE + (offsetMillis == 0 ? 1 : 6)];
    putTwoDigits(buf, 0, year / 100);
    putTwoDigits(buf, 2, year % 100);
    buf[4] = '-';
    putTwoDigits(buf, 5, month);
    buf[7] = '-';
    putTwoDigits(buf, 8, day);
    buf[10] = 'T';
    putTwoDigits(buf, 11, hour);
    buf[13] = ':';
    putTwoDigits(buf, 14, minute);
    buf[16] = ':';
    putTwoDigits(buf, 17, second);
    buf[19] = '.';
    buf[20] = (byte) ('0' + millis / 100);
    putTwoDigits(buf, 21, millis % 100);

    if (offsetMillis == 0) {
      buf[23] = 'Z';
    } else {
      final int absOffsetMinutes = Math.abs(offsetMillis) / MILLIS_PER_MINUTE;
      buf[23] = (byte) (offsetMillis < 0 ? '-' : '+');
      putTwoDigits(buf, 24, absOffsetMinutes / 60);
      buf[26] = ':';
      putTwoDigits(buf, 27, absOffsetMinutes % 60);
    }

    return new String(buf, StandardCharsets.ISO_8859_1);
  }

  private static void putTwoDigits(final byte[] buf, final int position, final int value)
  {
    buf[position] = (byte) ('0' + value / 10);
    buf[position + 1] = (byte) ('0' + value % 10);
  }
}
