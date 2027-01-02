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

package org.apache.druid.segment.vector;

import org.apache.druid.collections.bitmap.BitSetBitmapFactory;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ConciseBitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.collections.bitmap.WrappedImmutableRoaringBitmap;
import org.apache.druid.java.util.common.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntPredicate;

public class BitmapVectorOffsetTest
{
  private static final int VECTOR_SIZE = 128;
  private static final int ROWS = VECTOR_SIZE * VECTOR_SIZE;

  /**
   * Size of a container of a roaring bitmap.
   */
  private static final int CONTAINER_SIZE = 1 << 16;

  /**
   * Number of rows of the bitmaps of {@link #makeRowSets()}, which span a little more than three containers.
   */
  private static final int MANY_ROWS = 3 * CONTAINER_SIZE + 3000;

  @Test
  public void testContiguousGetOffsetsIsExplode()
  {
    MutableRoaringBitmap wrapped = new MutableRoaringBitmap();
    for (int i = 0; i < ROWS; i++) {
      wrapped.add(i);
    }

    ImmutableBitmap bitmap = new WrappedImmutableRoaringBitmap(wrapped.toImmutableRoaringBitmap());
    BitmapVectorOffset offset = new BitmapVectorOffset(VECTOR_SIZE, bitmap, 0, ROWS);

    UnsupportedOperationException e = Assertions.assertThrows(
        UnsupportedOperationException.class,
        offset::getOffsets
    );
    Assertions.assertTrue(e.getMessage().contains("is contiguous"));
  }

  @Test
  public void testNotContiguousGetStartOffsetIsExplode()
  {
    MutableRoaringBitmap wrapped = new MutableRoaringBitmap();
    for (int i = 0; i < ROWS; i++) {
      if (i % 2 != 0) {
        wrapped.add(i);
      }
    }

    ImmutableBitmap bitmap = new WrappedImmutableRoaringBitmap(wrapped.toImmutableRoaringBitmap());
    BitmapVectorOffset offset = new BitmapVectorOffset(VECTOR_SIZE, bitmap, 0, ROWS);

    UnsupportedOperationException e = Assertions.assertThrows(
        UnsupportedOperationException.class,
        offset::getStartOffset
    );
    Assertions.assertTrue(e.getMessage().contains("not contiguous"));
  }

  @Test
  public void testContiguous()
  {
    // every bit is set, start from every offset and ensure all batches are contiguous
    MutableRoaringBitmap wrapped = new MutableRoaringBitmap();
    for (int i = 0; i < ROWS; i++) {
      wrapped.add(i);
    }

    ImmutableBitmap bitmap = new WrappedImmutableRoaringBitmap(wrapped.toImmutableRoaringBitmap());
    for (int startOffset = 0; startOffset < ROWS; startOffset++) {
      BitmapVectorOffset offset = new BitmapVectorOffset(VECTOR_SIZE, bitmap, startOffset, ROWS);

      while (!offset.isDone()) {
        if (offset.getCurrentVectorSize() > 1) {
          Assertions.assertTrue(offset.isContiguous());
        }
        offset.advance();
      }
    }
  }

  @Test
  public void testNeverContiguous()
  {
    MutableRoaringBitmap wrapped = new MutableRoaringBitmap();
    for (int i = 0; i < ROWS; i++) {
      if (i % 2 != 0) {
        wrapped.add(i);
      }
    }

    ImmutableBitmap bitmap = new WrappedImmutableRoaringBitmap(wrapped.toImmutableRoaringBitmap());
    for (int startOffset = 0; startOffset < ROWS; startOffset++) {
      BitmapVectorOffset offset = new BitmapVectorOffset(VECTOR_SIZE, bitmap, startOffset, ROWS);
      while (!offset.isDone()) {
        Assertions.assertFalse(offset.isContiguous());
        offset.advance();
      }
    }
  }

  @Test
  public void testSometimesContiguous()
  {
    // this test is sort of vague
    // set a lot of the rows so that there will be some contiguous and some non-contiguous groups
    // (i imagine this is somewhat dependent on underlying bitmap iterator implementation)
    MutableRoaringBitmap wrapped = new MutableRoaringBitmap();
    for (int i = 0; i < ROWS - VECTOR_SIZE + 1; i++) {
      int set = ThreadLocalRandom.current().nextInt(0, ROWS);
      while (wrapped.contains(set)) {
        set = ThreadLocalRandom.current().nextInt(0, ROWS);
      }
      wrapped.add(set);
    }

    ImmutableBitmap bitmap = new WrappedImmutableRoaringBitmap(wrapped.toImmutableRoaringBitmap());

    int contiguousCount = 0;
    int nonContiguousCount = 0;
    int noContiguous = 0;
    int allContiguous = 0;
    for (int startOffset = 0; startOffset < ROWS; startOffset++) {
      BitmapVectorOffset offset = new BitmapVectorOffset(VECTOR_SIZE, bitmap, startOffset, ROWS);

      boolean none = true;
      boolean all = true;
      while (!offset.isDone()) {
        if (offset.isContiguous()) {
          contiguousCount++;
          none = false;
        } else {
          nonContiguousCount++;
          all = false;
        }
        offset.advance();
      }
      if (none) {
        noContiguous++;
      }
      if (all) {
        allContiguous++;
      }
    }

    Assertions.assertTrue(contiguousCount > 0);
    Assertions.assertTrue(nonContiguousCount > 0);
    // depending on the distribution of set bits and starting offset, there are some which are never contiguous
    Assertions.assertTrue(noContiguous > 0);
    // vectors are filled starting from the first row at or after the starting offset, so a starting offset that is
    // followed only by a short run of adjacent rows has nothing but contiguous groups; most are followed by some gap.
    Assertions.assertTrue(allContiguous < ROWS / 2);
  }

  @Test
  public void testRangesMatchReference()
  {
    for (final Map.Entry<String, int[]> rowSet : makeRowSets().entrySet()) {
      final int[] rows = rowSet.getValue();
      for (final Map.Entry<String, ImmutableBitmap> bitmapEntry : makeBitmaps(rows).entrySet()) {
        final ImmutableBitmap bitmap = bitmapEntry.getValue();
        for (final int startOffset : makeStartOffsets(rows)) {
          for (final int endOffset : new int[]{startOffset, startOffset + 1, startOffset + 70_000, MANY_ROWS + 10}) {
            for (final int vectorSize : new int[]{3, 512}) {
              final String message = StringUtils.format(
                  "rows[%s] bitmap[%s] range[%d,%d) vectorSize[%d]",
                  rowSet.getKey(),
                  bitmapEntry.getKey(),
                  startOffset,
                  endOffset,
                  vectorSize
              );
              final int[] expected = referenceRows(rows, startOffset, endOffset);
              final BitmapVectorOffset offset = new BitmapVectorOffset(vectorSize, bitmap, startOffset, endOffset);
              Assertions.assertArrayEquals(expected, readAll(offset, message), message);
            }
          }
        }
      }
    }
  }

  @Test
  public void testFirstVectorStartsAtStartOffset()
  {
    // The iterator of the bitmap is moved to the starting offset rather than read from its beginning, so the first
    // vector is a full one that starts at the first row at or after the starting offset. A starting offset that is not
    // a multiple of the vector size would give a partial first vector if rows before it were read and dropped.
    final int[] rows = selectRows(row -> true);
    final int startOffset = 2 * CONTAINER_SIZE + 1000;

    for (final Map.Entry<String, ImmutableBitmap> bitmapEntry : makeBitmaps(rows).entrySet()) {
      final BitmapVectorOffset offset =
          new BitmapVectorOffset(VECTOR_SIZE, bitmapEntry.getValue(), startOffset, MANY_ROWS);

      Assertions.assertEquals(VECTOR_SIZE, offset.getCurrentVectorSize(), bitmapEntry.getKey());
      Assertions.assertTrue(offset.isContiguous(), bitmapEntry.getKey());
      Assertions.assertEquals(startOffset, offset.getStartOffset(), bitmapEntry.getKey());

      offset.advance();
      offset.reset();
      Assertions.assertEquals(VECTOR_SIZE, offset.getCurrentVectorSize(), bitmapEntry.getKey());
      Assertions.assertEquals(startOffset, offset.getStartOffset(), bitmapEntry.getKey());
    }
  }

  @Test
  public void testResetAfterPartialIteration()
  {
    for (final Map.Entry<String, int[]> rowSet : makeRowSets().entrySet()) {
      final int[] rows = rowSet.getValue();
      for (final Map.Entry<String, ImmutableBitmap> bitmapEntry : makeBitmaps(rows).entrySet()) {
        final ImmutableBitmap bitmap = bitmapEntry.getValue();
        for (final int startOffset : new int[]{0, 1000, CONTAINER_SIZE, CONTAINER_SIZE + 1, 2 * CONTAINER_SIZE + 77}) {
          final int endOffset = MANY_ROWS - 500;
          final String message = StringUtils.format(
              "rows[%s] bitmap[%s] range[%d,%d)",
              rowSet.getKey(),
              bitmapEntry.getKey(),
              startOffset,
              endOffset
          );
          final int[] expected = referenceRows(rows, startOffset, endOffset);
          final BitmapVectorOffset offset = new BitmapVectorOffset(64, bitmap, startOffset, endOffset);

          // Read a few vectors, then start over.
          for (int i = 0; i < 3 && !offset.isDone(); i++) {
            offset.advance();
          }
          offset.reset();
          Assertions.assertArrayEquals(expected, readAll(offset, message), message);

          // Read to the end, then start over.
          Assertions.assertTrue(offset.isDone(), message);
          offset.reset();
          Assertions.assertArrayEquals(expected, readAll(offset, message), message);
        }
      }
    }
  }

  /**
   * Sets of rows that roaring bitmaps store in different kinds of containers, in ascending order.
   */
  private static Map<String, int[]> makeRowSets()
  {
    final Random random = new Random(7);
    final Map<String, int[]> rowSets = new LinkedHashMap<>();

    // All rows: run containers.
    rowSets.put("all", selectRows(row -> true));
    // About half of the rows: bitmap containers.
    rowSets.put("half", selectRows(row -> random.nextBoolean()));
    // About 0.1% of the rows: array containers.
    rowSets.put("sparse", selectRows(row -> random.nextInt(1000) == 0));
    // Runs of 1000 rows, every other 1000 rows: run containers with many runs.
    rowSets.put("runs", selectRows(row -> (row / 1000) % 2 == 1));
    // Nothing in the second container, and different kinds of containers before and after it.
    rowSets.put(
        "missingContainer",
        selectRows(row -> row < CONTAINER_SIZE ? row % 3 == 0 : row >= 2 * CONTAINER_SIZE && row % 500 == 0)
    );
    // A single row.
    rowSets.put("single", new int[]{CONTAINER_SIZE + 5});
    // No rows.
    rowSets.put("empty", new int[0]);

    return rowSets;
  }

  private static int[] selectRows(final IntPredicate predicate)
  {
    final int[] rows = new int[MANY_ROWS];
    int numRows = 0;
    for (int row = 0; row < MANY_ROWS; row++) {
      if (predicate.test(row)) {
        rows[numRows++] = row;
      }
    }
    return Arrays.copyOf(rows, numRows);
  }

  /**
   * Bitmaps of the given rows, of each of the implementations whose batch iterator is implemented differently.
   */
  private static Map<String, ImmutableBitmap> makeBitmaps(final int[] rows)
  {
    final Map<String, ImmutableBitmap> bitmaps = new LinkedHashMap<>();
    // Batch iterator of the roaring bitmap library.
    final ImmutableBitmap roaring = makeBitmap(RoaringBitmapFactory.INSTANCE, rows, true);
    bitmaps.put("roaring", roaring);
    // The same, for a bitmap that is read from a buffer, as the bitmaps of a segment are.
    bitmaps.put("mappedRoaring", RoaringBitmapFactory.INSTANCE.mapImmutableBitmap(ByteBuffer.wrap(roaring.toBytes())));
    // BatchIteratorAdapter over the peekable iterators of the other kinds of bitmaps.
    bitmaps.put("mutableRoaring", makeBitmap(RoaringBitmapFactory.INSTANCE, rows, false));
    bitmaps.put("concise", makeBitmap(new ConciseBitmapFactory(), rows, true));
    bitmaps.put("mutableConcise", makeBitmap(new ConciseBitmapFactory(), rows, false));
    bitmaps.put("bitSet", makeBitmap(new BitSetBitmapFactory(), rows, true));
    bitmaps.put("mutableBitSet", makeBitmap(new BitSetBitmapFactory(), rows, false));
    return bitmaps;
  }

  private static ImmutableBitmap makeBitmap(
      final BitmapFactory bitmapFactory,
      final int[] rows,
      final boolean immutable
  )
  {
    final MutableBitmap bitmap = bitmapFactory.makeEmptyMutableBitmap();
    for (final int row : rows) {
      bitmap.add(row);
    }
    return immutable ? bitmapFactory.makeImmutableBitmap(bitmap) : bitmap;
  }

  /**
   * Start offsets at and around the boundaries of containers, at and around rows of the bitmap, and past its last row.
   */
  private static int[] makeStartOffsets(final int[] rows)
  {
    final int[] fixed = {
        0,
        1,
        1000,
        1001,
        CONTAINER_SIZE - 1,
        CONTAINER_SIZE,
        CONTAINER_SIZE + 1,
        CONTAINER_SIZE + 30_000,
        2 * CONTAINER_SIZE - 1,
        2 * CONTAINER_SIZE,
        3 * CONTAINER_SIZE,
        MANY_ROWS - 1,
        MANY_ROWS,
        MANY_ROWS + 5,
        // First row of a container that no bitmap has.
        5 * CONTAINER_SIZE
    };

    if (rows.length == 0) {
      return fixed;
    }

    final int middleRow = rows[rows.length / 2];
    final int lastRow = rows[rows.length - 1];
    final int[] startOffsets = Arrays.copyOf(fixed, fixed.length + 5);
    startOffsets[fixed.length] = middleRow;
    startOffsets[fixed.length + 1] = middleRow + 1;
    startOffsets[fixed.length + 2] = Math.max(0, middleRow - 1);
    startOffsets[fixed.length + 3] = lastRow;
    startOffsets[fixed.length + 4] = lastRow + 1;
    return startOffsets;
  }

  /**
   * The rows from "rows", which are in ascending order and distinct, that are in [startOffset, endOffset).
   */
  private static int[] referenceRows(final int[] rows, final int startOffset, final int endOffset)
  {
    final int from = firstIndexAtOrAfter(rows, startOffset);
    final int to = firstIndexAtOrAfter(rows, endOffset);
    return from < to ? Arrays.copyOfRange(rows, from, to) : new int[0];
  }

  private static int firstIndexAtOrAfter(final int[] rows, final int row)
  {
    final int index = Arrays.binarySearch(rows, row);
    return index >= 0 ? index : -(index + 1);
  }

  /**
   * Reads the rows of all remaining vectors of an offset, checking that each vector is consistent with itself.
   */
  private static int[] readAll(final BitmapVectorOffset offset, final String message)
  {
    int[] rows = new int[1024];
    int numRows = 0;

    while (!offset.isDone()) {
      final int vectorSize = offset.getCurrentVectorSize();
      Assertions.assertTrue(vectorSize > 0 && vectorSize <= offset.getMaxVectorSize(), message);
      if (numRows + vectorSize > rows.length) {
        rows = Arrays.copyOf(rows, Math.max(rows.length * 2, numRows + vectorSize));
      }

      if (offset.isContiguous()) {
        final int startOffset = offset.getStartOffset();
        for (int i = 0; i < vectorSize; i++) {
          rows[numRows + i] = startOffset + i;
        }
      } else {
        System.arraycopy(offset.getOffsets(), 0, rows, numRows, vectorSize);
      }

      Assertions.assertEquals(rows[numRows], offset.getId(), message);
      numRows += vectorSize;
      offset.advance();
    }

    Assertions.assertEquals(0, offset.getCurrentVectorSize(), message);
    return Arrays.copyOf(rows, numRows);
  }
}
