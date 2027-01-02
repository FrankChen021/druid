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

package org.apache.druid.segment;

import com.google.common.collect.ImmutableList;
import org.apache.druid.segment.data.Offset;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Tests for {@link SimpleAscendingOffset} and {@link SimpleDescendingOffset} over a range of rows.
 */
public class SimpleOffsetRangeTest
{
  @Test
  public void testAscending()
  {
    Assertions.assertEquals(ImmutableList.of(0, 1, 2, 3), readAll(new SimpleAscendingOffset(4)));
    Assertions.assertEquals(ImmutableList.of(0, 1, 2, 3), readAll(new SimpleAscendingOffset(0, 4)));
    Assertions.assertEquals(ImmutableList.of(2, 3, 4), readAll(new SimpleAscendingOffset(2, 5)));
    Assertions.assertEquals(ImmutableList.of(4), readAll(new SimpleAscendingOffset(4, 5)));
    Assertions.assertEquals(ImmutableList.of(), readAll(new SimpleAscendingOffset(5, 5)));
    Assertions.assertEquals(ImmutableList.of(), readAll(new SimpleAscendingOffset(0)));
  }

  @Test
  public void testDescending()
  {
    Assertions.assertEquals(ImmutableList.of(3, 2, 1, 0), readAll(new SimpleDescendingOffset(4)));
    Assertions.assertEquals(ImmutableList.of(3, 2, 1, 0), readAll(new SimpleDescendingOffset(0, 4)));
    Assertions.assertEquals(ImmutableList.of(4, 3, 2), readAll(new SimpleDescendingOffset(2, 5)));
    Assertions.assertEquals(ImmutableList.of(4), readAll(new SimpleDescendingOffset(4, 5)));
    Assertions.assertEquals(ImmutableList.of(), readAll(new SimpleDescendingOffset(5, 5)));
    Assertions.assertEquals(ImmutableList.of(), readAll(new SimpleDescendingOffset(0)));
  }

  @Test
  public void testAscendingResetAndClone()
  {
    verifyResetAndClone(new SimpleAscendingOffset(2, 6), ImmutableList.of(2, 3, 4, 5));
  }

  @Test
  public void testDescendingResetAndClone()
  {
    verifyResetAndClone(new SimpleDescendingOffset(2, 6), ImmutableList.of(5, 4, 3, 2));
  }

  private static void verifyResetAndClone(final Offset offset, final List<Integer> expected)
  {
    Assertions.assertEquals(expected, readAll(offset));
    offset.reset();
    Assertions.assertEquals(expected, readAll(offset));

    // A clone starts at the current position of the original, keeps the range, and resets to where it started.
    offset.reset();
    offset.increment();
    final Offset clone = offset.clone();
    Assertions.assertEquals(expected.subList(1, expected.size()), readAll(clone));
    clone.reset();
    Assertions.assertEquals(expected.subList(1, expected.size()), readAll(clone));
    Assertions.assertEquals(expected.subList(1, expected.size()), readAll(offset));
    offset.reset();
    Assertions.assertEquals(expected, readAll(offset));
  }

  private static List<Integer> readAll(final Offset offset)
  {
    final List<Integer> values = new ArrayList<>();
    while (offset.withinBounds()) {
      values.add(offset.getOffset());
      offset.increment();
    }
    return values;
  }
}
