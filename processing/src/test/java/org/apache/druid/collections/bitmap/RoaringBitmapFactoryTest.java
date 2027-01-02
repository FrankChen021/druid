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

package org.apache.druid.collections.bitmap;

import com.google.common.base.Function;
import com.google.common.collect.Iterables;
import org.apache.druid.segment.data.ObjectStrategy;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Random;

public class RoaringBitmapFactoryTest
{

  // testing https://github.com/metamx/bytebuffer-collections/issues/26
  @Test
  public void testIssue26()
  {
    checkEmptyComplement(new ConciseBitmapFactory());
    checkEmptyComplement(new RoaringBitmapFactory());
  }

  // used by issue 26
  private void checkEmptyComplement(BitmapFactory bitmapFactory)
  {
    int numRow = 5104234;
    ImmutableBitmap bitmap = bitmapFactory.complement(bitmapFactory.makeEmptyImmutableBitmap(), numRow);
    ImmutableBitmap notBitmap = bitmapFactory.complement(bitmap, numRow);
    Assertions.assertTrue(notBitmap.size() == 0);
    Assertions.assertTrue(notBitmap.isEmpty());
    IntIterator intIter = notBitmap.iterator();
    Assertions.assertFalse(intIter.hasNext());
  }

  @Test
  public void testUnwrapWithNull()
  {
    RoaringBitmapFactory factory = new RoaringBitmapFactory();

    ImmutableBitmap bitmap = factory.union(
        Iterables.transform(
            Collections.singletonList(new WrappedRoaringBitmap()),
            new Function<>()
            {
              @Override
              public ImmutableBitmap apply(WrappedRoaringBitmap input)
              {
                return null;
              }
            }
        )
    );

    Assertions.assertEquals(0, bitmap.size());
  }

  @Test
  public void testUnwrapMerge()
  {
    RoaringBitmapFactory factory = new RoaringBitmapFactory();

    WrappedRoaringBitmap set = new WrappedRoaringBitmap();
    set.add(1);
    set.add(3);
    set.add(5);

    ImmutableBitmap bitmap = factory.union(
        Arrays.asList(
            factory.makeImmutableBitmap(set),
            null
        )
    );

    Assertions.assertEquals(3, bitmap.size());
  }

  @Test
  public void testSerializedFormIsTheOneOfTheLibrary()
  {
    final Random random = new Random(0);
    for (int numValues : new int[]{0, 1, 2, 3, 4, 5, 6, 8, 9, 16, 17, 127, 128, 129, 5000}) {
      // From one run in one container to many containers with few values.
      for (int range : new int[]{numValues, numValues * 5 / 4, numValues * 2, 100_000, 300_000, Integer.MAX_VALUE}) {
        final int offset = range == Integer.MAX_VALUE ? 0 : random.nextInt(200_000);
        final int[] values = random.ints(0, Math.max(range, 1))
                                   .distinct()
                                   .limit(Math.min(numValues, range))
                                   .map(value -> value + offset)
                                   .toArray();
        // Not in ascending order
        assertSerializedForm(values);
        Arrays.sort(values);
        assertSerializedForm(values);
      }
    }
    // 3 consecutive values take the same space as array and as run, and 4 consecutive values take less space as run.
    assertSerializedForm(7, 8, 9);
    assertSerializedForm(7, 8, 9, 10);
    assertSerializedForm(65534, 65535, 65536, 65537);
    assertSerializedForm(1, 65536, 65537, 65538, 65539, 200_000);
    assertSerializedForm(3, 3, 4, 4, 4);
    assertSerializedForm(4, 3, 4, 5, 3);
    assertSerializedForm(Integer.MAX_VALUE - 1, Integer.MAX_VALUE);
  }

  private static void assertSerializedForm(int... values)
  {
    final MutableRoaringBitmap reference = MutableRoaringBitmap.bitmapOf(values);
    reference.runOptimize();
    final ByteBuffer expected = ByteBuffer.allocate(reference.serializedSizeInBytes());
    reference.serialize(expected);

    final WrappedRoaringBitmap bitmap = new WrappedRoaringBitmap();
    for (int value : values) {
      bitmap.add(value);
    }
    Assertions.assertEquals(reference.getCardinality(), bitmap.size());
    Assertions.assertEquals(reference.isEmpty(), bitmap.isEmpty());

    final ImmutableBitmap immutableBitmap = RoaringBitmapFactory.INSTANCE.makeImmutableBitmap(bitmap);
    Assertions.assertArrayEquals(expected.array(), immutableBitmap.toBytes());
    Assertions.assertArrayEquals(expected.array(), bitmap.toBytes());

    // Segments store an empty bitmap as 0 bytes.
    final ObjectStrategy<ImmutableBitmap> strategy = RoaringBitmapSerdeFactory.getInstance().getObjectStrategy();
    final byte[] expectedInSegment = reference.isEmpty() ? new byte[0] : expected.array();
    Assertions.assertArrayEquals(expectedInSegment, strategy.toBytes(immutableBitmap));
    Assertions.assertArrayEquals(expectedInSegment, strategy.toBytes(bitmap));

    // The immutable bitmap must not change together with the mutable one.
    bitmap.add(values.length == 0 ? 0 : Arrays.stream(values).max().getAsInt() / 2);
    bitmap.add(1_000_000);
    Assertions.assertArrayEquals(expected.array(), immutableBitmap.toBytes());
    Assertions.assertEquals(reference.getCardinality(), immutableBitmap.size());
  }
}
