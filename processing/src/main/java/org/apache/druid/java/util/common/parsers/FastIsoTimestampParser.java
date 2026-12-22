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

import org.joda.time.DateTimeZone;

import java.time.Month;
import java.time.ZoneOffset;
import java.time.chrono.IsoChronology;

/**
 * Parses the most common form of ISO 8601 timestamps without allocating objects.
 * This is only a shortcut for Joda parsers:
 * it returns {@link #NOT_PARSED} for all other input, valid or not, and then the caller must use its Joda parser.
 */
public final class FastIsoTimestampParser
{
  /**
   * Result for input that this class does not handle.
   * Never a valid result, because years are limited to 0000 through 9999.
   */
  public static final long NOT_PARSED = Long.MIN_VALUE;

  // Length of "yyyy-MM-ddTHH:mm:ss".
  private static final int LENGTH_WITHOUT_FRACTION = 19;

  // Joda rejects longer fractions.
  private static final int MAX_FRACTION_DIGITS = 9;

  // Length of "+HH:mm".
  private static final int OFFSET_LENGTH = 6;

  private FastIsoTimestampParser()
  {
    // No instantiation.
  }

  /**
   * Parses {@code yyyy-MM-dd[T| ]HH:mm:ss[.fraction][Z|+HH:mm|-HH:mm]}, where the fraction has one to nine digits.
   * Like Joda, ignores fraction digits after the third one.
   *
   * @param input               timestamp, without surrounding spaces or quotes
   * @param allowSpaceSeparator whether the date and the time may also be separated by a space instead of a 'T'
   * @param defaultZone         time zone for input that has no offset
   *
   * @return milliseconds since the epoch, or {@link #NOT_PARSED}
   */
  public static long tryParse(final String input, final boolean allowSpaceSeparator, final DateTimeZone defaultZone)
  {
    final int length = input.length();
    if (length < LENGTH_WITHOUT_FRACTION
        || input.charAt(4) != '-'
        || input.charAt(7) != '-'
        || !(input.charAt(10) == 'T' || (allowSpaceSeparator && input.charAt(10) == ' '))
        || input.charAt(13) != ':'
        || input.charAt(16) != ':') {
      return NOT_PARSED;
    }

    final int century = parseTwoDigits(input, 0);
    final int yearOfCentury = parseTwoDigits(input, 2);
    final int month = parseTwoDigits(input, 5);
    final int day = parseTwoDigits(input, 8);
    final int hour = parseTwoDigits(input, 11);
    final int minute = parseTwoDigits(input, 14);
    final int second = parseTwoDigits(input, 17);

    // True if any of them is negative.
    if ((century | yearOfCentury | month | day | hour | minute | second) < 0) {
      return NOT_PARSED;
    }

    final int year = century * 100 + yearOfCentury;
    if (month < 1 || month > 12
        || day < 1 || day > Month.of(month).length(IsoChronology.INSTANCE.isLeapYear(year))
        || hour > 23
        || minute > 59
        || second > 59) {
      return NOT_PARSED;
    }

    int position = LENGTH_WITHOUT_FRACTION;
    int millis = 0;
    if (position < length && input.charAt(position) == '.') {
      position++;
      final int fractionStart = position;
      int digitMillis = 100;
      while (position < length && isDigit(input.charAt(position))) {
        millis += (input.charAt(position) - '0') * digitMillis;
        digitMillis /= 10;
        position++;
      }
      if (position == fractionStart || position - fractionStart > MAX_FRACTION_DIGITS) {
        return NOT_PARSED;
      }
    }

    final long localMillis =
        IsoChronology.INSTANCE.epochSecond(year, month, day, hour, minute, second, ZoneOffset.UTC) * 1000 + millis;

    if (position == length) {
      return convertLocalToUtc(localMillis, defaultZone);
    }

    final char offsetStart = input.charAt(position);
    if (offsetStart == 'Z' && position + 1 == length) {
      return localMillis;
    }

    if ((offsetStart == '+' || offsetStart == '-')
        && position + OFFSET_LENGTH == length
        && input.charAt(position + 3) == ':') {
      final int offsetHours = parseTwoDigits(input, position + 1);
      final int offsetMinutes = parseTwoDigits(input, position + 4);
      if (offsetHours >= 0 && offsetHours <= 23 && offsetMinutes >= 0 && offsetMinutes <= 59) {
        final long offsetMillis = (offsetHours * 60 + offsetMinutes) * 60_000L;
        return offsetStart == '-' ? localMillis + offsetMillis : localMillis - offsetMillis;
      }
    }

    return NOT_PARSED;
  }

  /**
   * Does the same as Joda parsers, which reject local times that do not exist because of a time zone transition.
   */
  private static long convertLocalToUtc(final long localMillis, final DateTimeZone zone)
  {
    final int offset = zone.getOffsetFromLocal(localMillis);
    final long utcMillis = localMillis - offset;
    return zone.getOffset(utcMillis) == offset ? utcMillis : NOT_PARSED;
  }

  /**
   * Returns the value of the two digits at a position, or -1 if they are not both digits.
   */
  private static int parseTwoDigits(final String input, final int position)
  {
    final char tens = input.charAt(position);
    final char ones = input.charAt(position + 1);
    return isDigit(tens) && isDigit(ones) ? (tens - '0') * 10 + (ones - '0') : -1;
  }

  private static boolean isDigit(final char c)
  {
    return c >= '0' && c <= '9';
  }
}
