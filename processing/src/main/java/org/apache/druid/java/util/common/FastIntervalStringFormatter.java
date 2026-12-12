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

import org.joda.time.Interval;
import org.joda.time.chrono.ISOChronology;

import java.util.Objects;

public final class FastIntervalStringFormatter
{
  private static final String ETERNITY_STRING = Intervals.ETERNITY.toString();

  /**
   * Uses {@link IsoDateTimeCodec} if the interval has the ISO chronology in {@link org.joda.time.DateTimeZone#UTC}
   * and is within the range that the codec supports, which is years 0000 through 9999. Falls back to
   * {@link Interval#toString()} otherwise. The result is the same as that of {@link Interval#toString()}.
   *
   * @param interval The interval to convert to a string.
   * @return A string representation of the interval.
   */
  public static String format(Interval interval)
  {
    if (Intervals.isEternity(interval)) {
      return ETERNITY_STRING;
    }
    final long startMillis = interval.getStartMillis();
    final long endMillis = interval.getEndMillis();
    if (!Objects.equals(interval.getChronology(), ISOChronology.getInstanceUTC())
        || !IsoDateTimeCodec.isSupported(startMillis)
        || !IsoDateTimeCodec.isSupported(endMillis)) {
      return interval.toString();
    }
    return IsoDateTimeCodec.formatInterval(startMillis, endMillis);
  }

  private FastIntervalStringFormatter()
  {
  }
}
