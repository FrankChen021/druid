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

import com.google.common.base.Function;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.apache.druid.collections.bitmap.BitSetBitmapFactory;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ConciseBitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.segment.data.Offset;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 */
@ParameterizedClass
@MethodSource("constructorFeeder")
public class BitmapOffsetTest
{
  private static final int[] TEST_VALS = {1, 2, 4, 291, 27412, 49120, 212312, 2412101};
  private static final int[] TEST_VALS_FLIP = {2412101, 212312, 49120, 27412, 291, 4, 2, 1};

  public static Iterable<Object[]> constructorFeeder()
  {
    return Iterables.transform(
        Sets.cartesianProduct(
            ImmutableSet.of(new ConciseBitmapFactory(), new RoaringBitmapFactory(), new BitSetBitmapFactory()),
            ImmutableSet.of(false, true)
        ),
        new Function<List<?>, Object[]>()
        {
          @Override
          public Object[] apply(List<?> input)
          {
            return input.toArray();
          }
        }
    );
  }

  private final BitmapFactory factory;
  private final boolean descending;

  public BitmapOffsetTest(BitmapFactory factory, boolean descending)
  {
    this.factory = factory;
    this.descending = descending;
  }

  @Test
  public void testSanity()
  {
    MutableBitmap mutable = factory.makeEmptyMutableBitmap();
    for (int val : TEST_VALS) {
      mutable.add(val);
    }

    ImmutableBitmap bitmap = factory.makeImmutableBitmap(mutable);
    final BitmapOffset offset = BitmapOffset.of(bitmap, descending, bitmap.size());
    final int[] expected = descending ? TEST_VALS_FLIP : TEST_VALS;

    int count = 0;
    while (offset.withinBounds()) {
      Assertions.assertEquals(expected[count], offset.getOffset());

      int cloneCount = count;
      Offset clonedOffset = offset.clone();
      while (clonedOffset.withinBounds()) {
        Assertions.assertEquals(expected[cloneCount], clonedOffset.getOffset());

        ++cloneCount;
        clonedOffset.increment();
      }

      ++count;
      offset.increment();
    }
    Assertions.assertEquals(count, expected.length);
  }

  @Test
  public void testRange()
  {
    final MutableBitmap mutable = factory.makeEmptyMutableBitmap();
    for (int val : TEST_VALS) {
      mutable.add(val);
    }
    final ImmutableBitmap bitmap = factory.makeImmutableBitmap(mutable);

    final int[][] ranges = {
        {0, Integer.MAX_VALUE},
        {0, 2412102},
        {1, 2412101},
        {2, 4},
        {2, 5},
        {3, 4},
        {3, 291},
        {5, 290},
        {292, 212312},
        {27412, 27413},
        {2412101, 2412102},
        {2412102, Integer.MAX_VALUE},
        {0, 1},
        {0, 0},
        {4, 4},
        {291, 4}
    };

    for (int[] range : ranges) {
      final int startOffset = range[0];
      final int endOffset = range[1];
      final String message = "startOffset[" + startOffset + "], endOffset[" + endOffset + "]";
      final List<Integer> expected = new ArrayList<>();
      for (int val : descending ? TEST_VALS_FLIP : TEST_VALS) {
        if (val >= startOffset && val < endOffset) {
          expected.add(val);
        }
      }

      final BitmapOffset offset = BitmapOffset.of(bitmap, descending, bitmap.size(), startOffset, endOffset);
      Assertions.assertEquals(expected, readAll(offset), message);

      // Going past the end of the range does not bring the offset back within bounds.
      offset.increment();
      Assertions.assertFalse(offset.withinBounds(), message);

      offset.reset();
      Assertions.assertEquals(expected, readAll(offset), message);

      // A clone starts at the current position of the original, keeps the range, and resets to where it started.
      offset.reset();
      if (!expected.isEmpty()) {
        offset.increment();
        final Offset clone = offset.clone();
        Assertions.assertEquals(expected.subList(1, expected.size()), readAll(clone), message);
        clone.reset();
        Assertions.assertEquals(expected.subList(1, expected.size()), readAll(clone), message);
        Assertions.assertEquals(expected.subList(1, expected.size()), readAll(offset), message);
      } else {
        Assertions.assertFalse(offset.clone().withinBounds(), message);
      }
    }
  }

  /**
   * Ranges over a bitmap that, when it is a Roaring bitmap, has array, bitmap and run containers, with the bounds of
   * the ranges on and around the container boundaries and the first and last set bits.
   */
  @Test
  public void testRangeOfDenseBitmap()
  {
    final int containerSize = 1 << 16;
    final List<Integer> values = new ArrayList<>();
    // Every third bit of the first two containers, starting at 3.
    for (int i = 3; i < 2 * containerSize; i += 3) {
      values.add(i);
    }
    // A long run that spans a container boundary.
    for (int i = 3 * containerSize - 1000; i < 3 * containerSize + 1000; i++) {
      values.add(i);
    }
    // A few bits in a container further on.
    for (int i = 0; i < 10; i++) {
      values.add(5 * containerSize + 100 * i);
    }
    final int first = values.get(0);
    final int last = values.get(values.size() - 1);

    final MutableBitmap mutable = factory.makeEmptyMutableBitmap();
    for (int value : values) {
      mutable.add(value);
    }
    final ImmutableBitmap bitmap = factory.makeImmutableBitmap(mutable);

    final int[] bounds = {
        0, first - 1, first, first + 1,
        containerSize - 1, containerSize, containerSize + 1,
        2 * containerSize - 1, 2 * containerSize, 2 * containerSize + 1,
        3 * containerSize - 1001, 3 * containerSize - 1000, 3 * containerSize - 1, 3 * containerSize,
        3 * containerSize + 999, 3 * containerSize + 1000, 3 * containerSize + 1001,
        4 * containerSize, 5 * containerSize, 5 * containerSize + 1,
        last - 1, last, last + 1, Integer.MAX_VALUE
    };

    for (int startOffset : bounds) {
      for (int endOffset : bounds) {
        final List<Integer> expected = new ArrayList<>();
        for (int value : values) {
          if (value >= startOffset && value < endOffset) {
            expected.add(value);
          }
        }
        if (descending) {
          Collections.reverse(expected);
        }

        final String message = "startOffset[" + startOffset + "], endOffset[" + endOffset + "]";
        final BitmapOffset offset = BitmapOffset.of(bitmap, descending, last + 1, startOffset, endOffset);
        Assertions.assertEquals(expected, readAll(offset), message);
        offset.reset();
        Assertions.assertEquals(expected, readAll(offset), message);
      }
    }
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
