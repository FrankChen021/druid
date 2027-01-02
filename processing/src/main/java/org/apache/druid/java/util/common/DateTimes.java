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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Ordering;
import org.apache.druid.annotations.SuppressForbidden;
import org.apache.druid.java.util.common.guava.Comparators;
import org.joda.time.Chronology;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Days;
import org.joda.time.Interval;
import org.joda.time.Months;
import org.joda.time.chrono.ISOChronology;
import org.joda.time.format.DateTimeFormatter;
import org.joda.time.format.ISODateTimeFormat;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;
import java.util.regex.Pattern;

public final class DateTimes
{
  public static final DateTime EPOCH = utc(0);
  public static final DateTime MAX = utc(JodaUtils.MAX_INSTANT);
  public static final DateTime MIN = utc(JodaUtils.MIN_INSTANT);
  // The following two DateTime objects are utilities that can be used for accurately comparing date strings
  public static final DateTime COMPARE_DATE_AS_STRING_MIN = of("0000-01-01");
  public static final DateTime COMPARE_DATE_AS_STRING_MAX = of("10000-01-01").minus(1);

  public static final UtcFormatter ISO_DATE_TIME = wrapFormatter(ISODateTimeFormat.dateTime());
  public static final UtcFormatter ISO_DATE_OPTIONAL_TIME = wrapFormatter(ISODateTimeFormat.dateOptionalTimeParser());
  public static final UtcFormatter ISO_DATE_OR_TIME_WITH_OFFSET = wrapFormatter(
      ISODateTimeFormat.dateTimeParser().withOffsetParsed()
  );

  /**
   * 0000-01-01T00:00:00.000, as milliseconds since 1970-01-01T00:00:00.000. Lowest value that the fast printing
   * methods ({@link #printUtc(long)} and so on) support. Same as the millis of {@link #COMPARE_DATE_AS_STRING_MIN}.
   */
  private static final long MIN_PRINTABLE_MILLIS = -62_167_219_200_000L;

  /**
   * 9999-12-31T23:59:59.999, as milliseconds since 1970-01-01T00:00:00.000. Highest value that the fast printing
   * methods support. Same as the millis of {@link #COMPARE_DATE_AS_STRING_MAX}.
   */
  private static final long MAX_PRINTABLE_MILLIS = 253_402_300_799_999L;

  /**
   * 0001-01-01T00:00:00.000Z. Lower limit of the fast paths of the methods that take a time zone and work on
   * "local millis" ({@link #utcMillisToLocalMillis(long, DateTimeZone)} and so on).
   */
  static final long MIN_ZONED_MILLIS = -62_135_596_800_000L;

  /**
   * 9999-01-01T00:00:00.000Z. Upper limit of the fast paths of the methods that take a time zone. Together with
   * {@link #MIN_ZONED_MILLIS}, this keeps a margin of about one year from the years -1 and 10000, which is far more
   * than any time zone offset. Therefore those fast paths cannot overflow, and the local times they print are
   * always printable.
   */
  static final long MAX_ZONED_MILLIS = 253_370_764_800_000L;

  private static final long MILLIS_PER_DAY = 86_400_000L;
  private static final int MILLIS_PER_MINUTE = 60_000;

  // 23:59, the largest whole-minute offset that DateTimeZone#forOffsetMillis accepts.
  private static final int MAX_OFFSET_MILLIS = (24 * 60 - 1) * MILLIS_PER_MINUTE;

  private static final Set<String> AVAILABLE_TIMEZONE_IDS = ImmutableSet.copyOf(TimeZone.getAvailableIDs());

  /**
   * This pattern aims to match strings, produced by {@link DateTime#toString()}. It's not rigorous: it could accept
   * some strings that couldn't be obtained by calling toString() on any {@link DateTime} object, and also it could
   * not match some valid DateTime string. Use for heuristic purposes only.
   */
  public static final Pattern COMMON_DATE_TIME_PATTERN = Pattern.compile(
      //year    month     day        hour       minute     second       millis  time zone
      "[0-9]{4}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]\\.[0-9]{3}(Z|[+\\-][0-9]{2}(:[0-9]{2}))"
  );

  public static DateTimeZone inferTzFromString(String tzId)
  {
    return inferTzFromString(tzId, true);
  }

  /**
   * @return The dateTimezone for the provided {@param tzId}. If {@param fallback} is true, the default timezone
   * will be returned if the tzId does not match a supported timezone.
   *
   * @throws IllegalArgumentException if {@param fallback} is false and the provided tzId doesn't match a supported
   *                                  timezone.
   */
  @SuppressForbidden(reason = "DateTimeZone#forID")
  public static DateTimeZone inferTzFromString(String tzId, boolean fallback) throws IllegalArgumentException
  {
    try {
      return DateTimeZone.forID(tzId);
    }
    catch (IllegalArgumentException e) {
      // also support Java timezone strings
      if (!fallback && !AVAILABLE_TIMEZONE_IDS.contains(tzId)) {
        throw e;
      }
      return DateTimeZone.forTimeZone(TimeZone.getTimeZone(tzId));
    }
  }

  /**
   * Simple wrapper class to enforce UTC Chronology in formatter. Specifically, it will use
   * {@link DateTimeFormatter#withChronology(Chronology)} to set the chronology to
   * {@link ISOChronology#getInstanceUTC()} on the wrapped {@link DateTimeFormatter}.
   */
  public static class UtcFormatter
  {
    private final DateTimeFormatter innerFormatter;

    private UtcFormatter(final DateTimeFormatter innerFormatter)
    {
      this.innerFormatter = innerFormatter.withChronology(ISOChronology.getInstanceUTC());
    }

    @SuppressForbidden(reason = "DateTimeFormatter#parseDateTime")
    public DateTime parse(final String instant)
    {
      return innerFormatter.parseDateTime(instant);
    }

    public String print(final DateTime instant)
    {
      return innerFormatter.print(instant);
    }
  }

  /**
   * Creates a {@link UtcFormatter} that wraps around a {@link DateTimeFormatter}.
   *
   * @param formatter inner {@link DateTimeFormatter} used to parse {@link String}
   */
  public static UtcFormatter wrapFormatter(final DateTimeFormatter formatter)
  {
    return new UtcFormatter(formatter);
  }

  public static DateTime utc(long instant)
  {
    return new DateTime(instant, ISOChronology.getInstanceUTC());
  }

  public static DateTime of(String instant)
  {
    try {
      return new DateTime(instant, ISOChronology.getInstanceUTC());
    }
    catch (IllegalArgumentException ex) {
      try {
        return new DateTime(Long.valueOf(instant), ISOChronology.getInstanceUTC());
      }
      catch (IllegalArgumentException ex2) {
        throw ex;
      }
    }
  }

  public static DateTime of(
      int year,
      int monthOfYear,
      int dayOfMonth,
      int hourOfDay,
      int minuteOfHour
  )
  {
    return new DateTime(year, monthOfYear, dayOfMonth, hourOfDay, minuteOfHour, ISOChronology.getInstanceUTC());
  }

  public static DateTime nowUtc()
  {
    return DateTime.now(ISOChronology.getInstanceUTC());
  }

  public static DateTime max(DateTime dt1, DateTime dt2)
  {
    return dt1.compareTo(dt2) >= 0 ? dt1 : dt2;
  }

  public static DateTime min(DateTime dt1, DateTime dt2)
  {
    return dt1.compareTo(dt2) < 0 ? dt1 : dt2;
  }

  public static int subMonths(long timestamp1, long timestamp2, DateTimeZone timeZone)
  {
    DateTime time1 = new DateTime(timestamp1, timeZone);
    DateTime time2 = new DateTime(timestamp2, timeZone);

    return Months.monthsBetween(time1, time2).getMonths();
  }

  /**
   * Returns true if the provided DateTime can be compared against other DateTimes using its string representation.
   * Useful when generating SQL queries to the metadata store, or any other situation where time comparisons on
   * string representations might be useful.
   *
   * Conditions: the datetime must be between years 0 and 9999 (inclusive) and must be in the ISO UTC chronology.
   *
   * See also {@link Intervals#canCompareEndpointsAsStrings(Interval)}.
   */
  public static boolean canCompareAsString(final DateTime dateTime)
  {
    return dateTime.getMillis() >= COMPARE_DATE_AS_STRING_MIN.getMillis()
           && dateTime.getMillis() <= COMPARE_DATE_AS_STRING_MAX.getMillis()
           && ISOChronology.getInstanceUTC().equals(dateTime.getChronology());
  }

  /**
   * Returns the earlier of the two given dates. When passed a null and a non-null
   * date, this method simply returns the non-null value.
   */
  public static DateTime earlierOf(DateTime a, DateTime b)
  {
    // Put nulls last to select the smaller non-null value
    if (Objects.compare(a, b, Ordering.natural().nullsLast()) < 0) {
      return a;
    } else {
      return b;
    }
  }

  /**
   * Returns the later of the two given dates. When passed a null and a non-null
   * date, this method simply returns the non-null value.
   */
  public static DateTime laterOf(DateTime a, DateTime b)
  {
    // Put nulls first to select the bigger non-null value
    if (Objects.compare(a, b, Comparators.naturalNullsFirst()) > 0) {
      return a;
    } else {
      return b;
    }
  }

  // The methods below convert and print timestamps on per-value paths without creating Joda objects.
  //
  // "Local millis" are milliseconds since 1970-01-01T00:00:00.000 local time: a number whose fields in UTC are the
  // fields of an instant in some time zone. "Local days" are the number of days from 1970-01-01 to a local date.
  // These are the representations that Calcite uses for SQL TIMESTAMP and DATE values.
  //
  // The methods that take a time zone accept any input: each returns what the Joda expression named in its Javadoc
  // returns, or throws what it throws, and inputs without a fast path are delegated to that expression. The printing
  // methods that take no time zone know nothing about time zone rules and throw IAE for unsupported values, so
  // callers must check canPrint (and canPrintOffset, if they have an offset) first and use Joda otherwise.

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
  public static String printLocalMillis(final long localMillis, @Nullable final DateTimeZone timeZone)
  {
    if (timeZone == null || localMillis < MIN_ZONED_MILLIS || localMillis > MAX_ZONED_MILLIS) {
      return printLocalMillisWithJoda(localMillis, timeZone);
    }

    if (timeZone == DateTimeZone.UTC) {
      return printUtc(localMillis);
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

    if (!canPrintOffset(offset)) {
      // Offsets with seconds, which are only found in old local mean time rules. Not worth a fast path.
      return printLocalMillisWithJoda(localMillis, timeZone);
    }

    // The printed fields are those of the instant in the time zone. These are not always the same as the fields of
    // the given local time: a local time in a gap is moved forward.
    return printWithOffset(instant + offset, offset);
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
  public static String printLocalDays(final int localDays, @Nullable final DateTimeZone timeZone)
  {
    // Midnight UTC of the day has the fields of local midnight, so it is the local millis of local midnight.
    return printLocalMillis(localDays * MILLIS_PER_DAY, timeZone);
  }

  /**
   * Whether local time fields, given as milliseconds since 1970-01-01T00:00:00.000 local time, can be printed by
   * {@link #printUtc(long)}, {@link #printWithOffset(long, int)} and {@link #printUtcInterval(long, long)}: the
   * year must be between 0000 and 9999.
   */
  public static boolean canPrint(final long localMillis)
  {
    return localMillis >= MIN_PRINTABLE_MILLIS && localMillis <= MAX_PRINTABLE_MILLIS;
  }

  /**
   * Whether a zone offset can be printed by {@link #printWithOffset(long, int)}: a whole number of minutes between
   * -23:59 and +23:59.
   */
  public static boolean canPrintOffset(final int offsetMillis)
  {
    return offsetMillis % MILLIS_PER_MINUTE == 0
           && offsetMillis >= -MAX_OFFSET_MILLIS
           && offsetMillis <= MAX_OFFSET_MILLIS;
  }

  /**
   * Formats an instant in UTC, like "2000-01-01T00:00:00.000Z". Returns what {@link #ISO_DATE_TIME} prints for
   * the instant, without creating Joda objects.
   *
   * @param utcMillis milliseconds since the epoch, for which {@link #canPrint(long)} must be true
   */
  public static String printUtc(final long utcMillis)
  {
    return FastIsoFormatter.print(utcMillis, 0);
  }

  /**
   * Formats local time fields and a zone offset, like "2000-01-01T00:00:00.000-08:00". A zero offset is printed
   * as "Z".
   *
   * @param localMillis  milliseconds since 1970-01-01T00:00:00.000 local time, for which {@link #canPrint(long)}
   *                     must be true. For an instant, this is the instant plus the offset.
   * @param offsetMillis zone offset, for which {@link #canPrintOffset(int)} must be true
   */
  public static String printWithOffset(final long localMillis, final int offsetMillis)
  {
    return FastIsoFormatter.print(localMillis, offsetMillis);
  }

  /**
   * Formats two instants in UTC separated by a slash, like "2000-01-01T00:00:00.000Z/2000-01-02T00:00:00.000Z".
   *
   * @param startUtcMillis milliseconds since the epoch, for which {@link #canPrint(long)} must be true
   * @param endUtcMillis   milliseconds since the epoch, for which {@link #canPrint(long)} must be true
   */
  public static String printUtcInterval(final long startUtcMillis, final long endUtcMillis)
  {
    return FastIsoFormatter.printInterval(startUtcMillis, endUtcMillis);
  }

  private static String printLocalMillisWithJoda(final long localMillis, @Nullable final DateTimeZone timeZone)
  {
    return ISODateTimeFormat.dateTime()
                            .print(new DateTime(localMillis, DateTimeZone.UTC).withZoneRetainFields(timeZone));
  }

  private DateTimes()
  {
  }

  /**
   * Writes the fixed-layout text {@code yyyy-MM-dd'T'HH:mm:ss.SSS} followed by "Z" or an offset like "-08:00",
   * without creating Joda objects. Unlike {@link UtcFormatter}, which wraps any Joda formatter, this only prints,
   * and only this one layout. Holds everything that only the printing code needs.
   */
  private static final class FastIsoFormatter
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
      if (!canPrint(localMillis)) {
        throw new IAE(
            "Cannot print millis[%d], must be between [%d] and [%d]",
            localMillis,
            MIN_PRINTABLE_MILLIS,
            MAX_PRINTABLE_MILLIS
        );
      }
      if (!canPrintOffset(offsetMillis)) {
        throw new IAE("Cannot print offset[%d]", offsetMillis);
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
