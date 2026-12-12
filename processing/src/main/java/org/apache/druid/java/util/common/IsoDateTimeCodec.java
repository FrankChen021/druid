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

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;

/**
 * Converts and formats timestamps on per-value paths without creating Joda objects. Every method returns exactly
 * what the Joda expression named in its Javadoc returns; inputs that a method has no fast path for are delegated to
 * that Joda expression. This is the place for code that converts between milliseconds and ISO8601 text; it has no
 * parser yet.
 * <p>
 * There are two groups of methods:
 * <ul>
 * <li>Methods that take a {@link DateTimeZone}. These convert between an instant and its "local millis" in the
 * zone, and format local millis in the zone. They accept any input.</li>
 * <li>Methods that take no zone, or a zone offset. These write the fixed-layout text
 * {@code yyyy-MM-dd'T'HH:mm:ss.SSS} followed by a zone, exactly like {@link ISODateTimeFormat#dateTime()} does for
 * the ISO chronology. They know nothing about time zone rules, support years 0000 through 9999 and offsets that are
 * a whole number of minutes and less than a day, and throw {@link IAE} for anything else. Callers must check
 * {@link #isSupported(long)} (and {@link #isSupportedOffset(int)}, if they have an offset) first.</li>
 * </ul>
 * "Local millis" are milliseconds since 1970-01-01T00:00:00.000 local time: a number whose fields in UTC are the
 * fields of an instant in some time zone. "Local days" are the number of days from 1970-01-01 to a local date. These
 * are the representations that Calcite uses for SQL TIMESTAMP and DATE values.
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

  /**
   * 0001-01-01T00:00:00.000Z. Lower limit of the fast paths of the methods that take a time zone.
   */
  static final long MIN_ZONED_MILLIS = -62_135_596_800_000L;

  /**
   * 9999-01-01T00:00:00.000Z. Upper limit of the fast paths of the methods that take a time zone. Together with
   * {@link #MIN_ZONED_MILLIS}, this keeps a margin of about one year from the years -1 and 10000, which is far more
   * than any time zone offset. Therefore those fast paths cannot overflow, and the local times they format are
   * always supported.
   */
  static final long MAX_ZONED_MILLIS = 253_370_764_800_000L;

  private static final long MILLIS_PER_DAY = 86_400_000L;
  private static final int MILLIS_PER_MINUTE = 60_000;

  // 23:59, the largest whole-minute offset that DateTimeZone#forOffsetMillis accepts.
  private static final int MAX_OFFSET_MILLIS = (24 * 60 - 1) * MILLIS_PER_MINUTE;

  private IsoDateTimeCodec()
  {
    // No instantiation.
  }

  /**
   * Converts an instant to local millis in a time zone. Equivalent to
   * {@code DateTimes.utc(utcMillis).withZone(timeZone).withZoneRetainFields(DateTimeZone.UTC).getMillis()}.
   *
   * @param utcMillis milliseconds since the epoch
   * @param timeZone  time zone, or null for the default time zone
   */
  public static long utcMillisToLocalMillis(final long utcMillis, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == DateTimeZone.UTC) {
      return utcMillis;
    } else if (timeZone == null || utcMillis < MIN_ZONED_MILLIS || utcMillis > MAX_ZONED_MILLIS) {
      return DateTimes.utc(utcMillis).withZone(timeZone).withZoneRetainFields(DateTimeZone.UTC).getMillis();
    } else {
      // This is what DateTime#withZoneRetainFields does when the target zone is UTC.
      return timeZone.convertUTCToLocal(utcMillis);
    }
  }

  /**
   * Converts an instant to the local days of its date in a time zone. Equivalent to
   * <pre>{@code
   * final DateTime date = DateTimes.utc(utcMillis).withZone(timeZone).dayOfMonth().roundFloorCopy();
   * return Days.daysBetween(DateTimes.EPOCH, date.withZoneRetainFields(DateTimeZone.UTC)).getDays();
   * }</pre>
   *
   * @param utcMillis milliseconds since the epoch
   * @param timeZone  time zone, or null for the default time zone
   */
  public static int utcMillisToLocalDays(final long utcMillis, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == null || utcMillis < MIN_ZONED_MILLIS || utcMillis > MAX_ZONED_MILLIS) {
      final DateTime date = DateTimes.utc(utcMillis).withZone(timeZone).dayOfMonth().roundFloorCopy();
      return Days.daysBetween(DateTimes.EPOCH, date.withZoneRetainFields(DateTimeZone.UTC)).getDays();
    }

    if (timeZone == DateTimeZone.UTC) {
      return (int) Math.floorDiv(utcMillis, MILLIS_PER_DAY);
    }

    // Floor to the start of the local day. If local midnight does not exist due to a time zone transition, Joda
    // shifts it forward by the length of the gap. The result is later on the same local day, and the number of days
    // is then computed with a division that truncates towards zero. Do the same here.
    final long localMidnight = Math.floorDiv(timeZone.convertUTCToLocal(utcMillis), MILLIS_PER_DAY) * MILLIS_PER_DAY;
    final long startOfDay = timeZone.convertLocalToUTC(localMidnight, false, utcMillis);
    return (int) (timeZone.convertUTCToLocal(startOfDay) / MILLIS_PER_DAY);
  }

  /**
   * Formats local millis in a time zone. Equivalent to
   * <pre>{@code
   * ISODateTimeFormat.dateTime().print(new DateTime(localMillis, DateTimeZone.UTC).withZoneRetainFields(timeZone))
   * }</pre>
   *
   * @param localMillis local millis
   * @param timeZone    time zone, or null for the default time zone
   *
   * @return ISO8601 string with millisecond precision in the time zone, like "2000-01-01T00:00:00.000Z" or
   * "2000-01-01T00:00:00.000-08:00"
   */
  public static String formatLocalMillis(final long localMillis, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == null || localMillis < MIN_ZONED_MILLIS || localMillis > MAX_ZONED_MILLIS) {
      return formatLocalMillisWithJoda(localMillis, timeZone);
    }

    if (timeZone == DateTimeZone.UTC) {
      return format(localMillis);
    }

    // Convert the local time to an instant in the same way as DateTimeZone#convertLocalToUTC(long, boolean, long)
    // does when given the local time as the original instant, which is what DateTime#withZoneRetainFields does when
    // the source zone is UTC.
    final int offsetAtLocalMillis = timeZone.getOffset(localMillis);
    long instant = localMillis - offsetAtLocalMillis;
    int offset = timeZone.getOffset(instant);
    if (offset != offsetAtLocalMillis) {
      instant = timeZone.convertLocalToUTC(localMillis, false);
      offset = timeZone.getOffset(instant);
    }

    if (!isSupportedOffset(offset)) {
      // Offsets with seconds are only found in old local mean time rules. Not worth a fast path.
      return formatLocalMillisWithJoda(localMillis, timeZone);
    }

    // The printed fields are those of the instant in the time zone. These are not always the same as the fields of
    // the given local time: a local time in a gap is moved forward.
    return format(instant + offset, offset);
  }

  /**
   * Formats midnight of local days in a time zone. Equivalent to
   * {@code ISODateTimeFormat.dateTime().print(DateTimes.EPOCH.plusDays(localDays).withZoneRetainFields(timeZone))}.
   *
   * @param localDays local days
   * @param timeZone  time zone, or null for the default time zone
   *
   * @return ISO8601 string with millisecond precision in the time zone
   */
  public static String formatLocalDays(final int localDays, @Nullable final DateTimeZone timeZone)
  {
    // Midnight UTC of the day has the fields of local midnight, so it is the local millis of local midnight.
    return formatLocalMillis(localDays * MILLIS_PER_DAY, timeZone);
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
    return Writer.print(utcMillis, 0);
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
    return Writer.print(localMillis, offsetMillis);
  }

  /**
   * Formats two instants in UTC separated by a slash, like "2000-01-01T00:00:00.000Z/2000-01-02T00:00:00.000Z".
   *
   * @param startUtcMillis milliseconds since the epoch, for which {@link #isSupported(long)} must be true
   * @param endUtcMillis   milliseconds since the epoch, for which {@link #isSupported(long)} must be true
   */
  public static String formatInterval(final long startUtcMillis, final long endUtcMillis)
  {
    return Writer.printInterval(startUtcMillis, endUtcMillis);
  }

  private static String formatLocalMillisWithJoda(final long localMillis, @Nullable final DateTimeZone timeZone)
  {
    return ISODateTimeFormat.dateTime()
                            .print(new DateTime(localMillis, DateTimeZone.UTC).withZoneRetainFields(timeZone));
  }

  /**
   * Writes the fixed-layout text. Holds everything that only the writing code needs.
   */
  private static final class Writer
  {
    // Length of text with a zero offset, like "2000-01-01T00:00:00.000Z".
    private static final int LENGTH_UTC = 24;

    // Length of text with a nonzero offset, like "2000-01-01T00:00:00.000-08:00".
    private static final int LENGTH_WITH_OFFSET = 29;

    private static final int MILLIS_PER_HOUR = 3_600_000;

    // Shifts the day number so day zero is 0000-03-01.
    private static final long DAYS_FROM_0000_03_01_TO_EPOCH = 719_468L;
    private static final int DAYS_PER_ERA = 146_097;
    private static final int YEARS_PER_ERA = 400;

    private static String print(final long localMillis, final int offsetMillis)
    {
      final byte[] buf = new byte[offsetMillis == 0 ? LENGTH_UTC : LENGTH_WITH_OFFSET];
      write(buf, 0, localMillis, offsetMillis);
      return new String(buf, StandardCharsets.ISO_8859_1);
    }

    private static String printInterval(final long startUtcMillis, final long endUtcMillis)
    {
      final byte[] buf = new byte[2 * LENGTH_UTC + 1];
      final int position = write(buf, 0, startUtcMillis, 0);
      buf[position] = '/';
      write(buf, position + 1, endUtcMillis, 0);
      return new String(buf, StandardCharsets.ISO_8859_1);
    }

    /**
     * Writes local time fields and a zone offset as ASCII bytes: {@link #LENGTH_UTC} bytes if the offset is zero,
     * and {@link #LENGTH_WITH_OFFSET} bytes otherwise. The caller must provide a large enough buffer.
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
}
