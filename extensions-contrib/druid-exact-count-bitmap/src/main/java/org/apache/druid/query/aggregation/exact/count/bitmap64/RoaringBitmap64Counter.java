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

package org.apache.druid.query.aggregation.exact.count.bitmap64;

import com.google.common.annotations.VisibleForTesting;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * A set of 64 bit values, kept as one 32 bit roaring bitmap per distinct high 32 bits.
 *
 * The serialized form is the one of {@link org.roaringbitmap.longlong.Roaring64NavigableMap} with its default signed
 * ordering: a boolean for signed ordering, the number of high parts as a big endian int, then for every high part its
 * value as a big endian int followed by the portable serialization of the 32 bit bitmap holding the low 32 bits.
 * Data written by earlier versions is read as is.
 *
 * A counter read from a segment is a view over the segment buffer, and no bitmap data is copied or decoded until it is
 * needed.
 * A high part that only has one folded bitmap keeps it as it is, so that reading or serializing it does not copy it.
 * Anything else is held in one bitmap per high part that the counter owns,
 * and a few larger folded bitmaps can wait to be OR-ed into it.
 * A counter that is a view over a buffer is only valid while that buffer stays valid and unmodified,
 * which includes counters it was folded into while one of its bitmaps is kept as it is or waits to be OR-ed.
 */
public class RoaringBitmap64Counter implements Bitmap64
{
  private static final int HEADER_BYTES = 1 + Integer.BYTES;

  /**
   * A folded bitmap with at most this many values is added value by value.
   * <p>
   * Adding a value searches for its container, and inserts the value there, or inserts a new container.
   * An OR walks all containers of the owned bitmap, and rebuilds every container it changes,
   * which usually costs more for a few values.
   */
  static final int MAX_VALUES_ADDED_ONE_BY_ONE = 32;
  /**
   * A folded bitmap is also added value by value when its number of values, times this factor,
   * is at most the number of containers of the owned bitmap.
   * The walk of an OR over a bitmap with that many containers usually costs more.
   * Values that need new containers make adding them slower, so neither way is always the faster one.
   * <p>
   * The factor leaves a margin for that, since one added value costs more than one step of the walk:
   * a binary search over the containers, and often a shift of the container array to insert a new container.
   * 16 is not tuned to a sharp optimum.
   * Folding sparse, clustered and dense bitmaps into 1 and 100 groups took about the same time with 4, 16 and 64,
   * so the choice barely matters, and 16 sits between the values that were measured.
   */
  static final int ADD_VALUES_FACTOR = 16;

  /**
   * Larger folded bitmaps are collected up to this many, and then OR-ed into the owned bitmap one after the other.
   * <p>
   * In a query with many groups, the bitmaps folded into one group mostly arrive between those of other groups.
   * OR-ing each one right away reads the owned bitmap of its group from memory every time,
   * while OR-ing several in a row reads it once and keeps it in the CPU cache for the others.
   * <p>
   * Folding bitmaps of 200 values into 500 groups took 25% longer without the batch, and also with 4 pending bitmaps,
   * while 8 and 16 were as fast as OR-ing all bitmaps of a group at the end.
   * 8 keeps fewer folded bitmaps alive.
   */
  static final int MAX_PENDING_BITMAPS = 8;

  /**
   * The values of one high part.
   * It is either the single bitmap folded into it, which is never modified, or a bitmap it owns,
   * together with the folded bitmaps that are not yet OR-ed into it.
   */
  private static class Part
  {
    @Nullable
    private ImmutableRoaringBitmap view;
    @Nullable
    private MutableRoaringBitmap owned;
    @Nullable
    private ImmutableRoaringBitmap[] pending;
    private int numPending;

    void add(final int low)
    {
      target().add(low);
    }

    /**
     * Adds a bitmap of another counter.
     * A copy is owned by this part from now on, a view is kept as it is, or its values are added.
     */
    void fold(final ImmutableRoaringBitmap bitmap, final boolean isCopy)
    {
      if (view == null && owned == null) {
        if (isCopy) {
          owned = (MutableRoaringBitmap) bitmap;
        } else {
          view = bitmap;
        }
        return;
      }
      final MutableRoaringBitmap target = target();
      final long values = bitmap.getLongCardinality();
      if (values <= MAX_VALUES_ADDED_ONE_BY_ONE || values * ADD_VALUES_FACTOR <= target.getContainerCount()) {
        final IntIterator iterator = bitmap.getIntIterator();
        while (iterator.hasNext()) {
          target.add(iterator.next());
        }
      } else {
        if (pending == null) {
          pending = new ImmutableRoaringBitmap[MAX_PENDING_BITMAPS];
        }
        pending[numPending++] = bitmap;
        if (numPending == MAX_PENDING_BITMAPS) {
          orPending();
        }
      }
    }

    boolean isOwned()
    {
      return owned != null;
    }

    /**
     * All values of this part, without a copy.
     */
    ImmutableRoaringBitmap bitmap()
    {
      return view != null ? view : owned();
    }

    /**
     * The bitmap this part owns, with all values of this part.
     */
    MutableRoaringBitmap owned()
    {
      final MutableRoaringBitmap target = target();
      orPending();
      return target;
    }

    /**
     * The bitmap this part owns, which is created on first use, as a copy of the folded bitmap if there is one.
     * It does not include the pending bitmaps.
     */
    private MutableRoaringBitmap target()
    {
      if (owned == null) {
        owned = view == null ? new MutableRoaringBitmap() : view.toMutableRoaringBitmap();
        view = null;
      }
      return owned;
    }

    private void orPending()
    {
      for (int i = 0; i < numPending; i++) {
        owned.or(pending[i]);
        pending[i] = null;
      }
      numPending = 0;
    }
  }

  /**
   * The bitmaps of a counter with their high part.
   * Bitmaps that the counter owns are copied, as marked by copies, and the others are shared views.
   * Copies is null if there are none.
   * Bitmaps can be empty.
   */
  private record Snapshot(int[] highs, ImmutableRoaringBitmap[] bitmaps, @Nullable boolean[] copies)
  {
    boolean isEmpty()
    {
      for (ImmutableRoaringBitmap bitmap : bitmaps) {
        if (!bitmap.isEmpty()) {
          return false;
        }
      }
      return true;
    }
  }

  // Exactly one of the two is set. A counter starts as a read only view of deserialized data (sourceHighs and
  // sourceBitmaps) and turns into parts when it is first modified.
  @Nullable
  private int[] sourceHighs;
  @Nullable
  private ImmutableRoaringBitmap[] sourceBitmaps;
  @Nullable
  private Int2ObjectOpenHashMap<Part> parts;

  // one-entry cache for add(), values added in a row mostly share their high part
  private int lastHigh;
  @Nullable
  private Part lastPart;

  public RoaringBitmap64Counter()
  {
    this.parts = new Int2ObjectOpenHashMap<>();
  }

  private RoaringBitmap64Counter(final int[] sourceHighs, final ImmutableRoaringBitmap[] sourceBitmaps)
  {
    this.sourceHighs = sourceHighs;
    this.sourceBitmaps = sourceBitmaps;
  }

  /**
   * Reads a counter from its serialized form, which is copied. Throws for empty or corrupt data.
   */
  public static RoaringBitmap64Counter fromBytes(final byte[] bytes)
  {
    // the counter keeps reading from its bytes, so copy them to be independent of what the caller does with the array
    return fromByteBuffer(ByteBuffer.wrap(bytes.clone()));
  }

  /**
   * Reads a counter from the remaining bytes of the buffer, without copying them. The returned counter reads from the
   * buffer for as long as it is in use, so the buffer must stay valid and unmodified until then. Does not modify the
   * position, limit or order of the buffer.
   */
  public static RoaringBitmap64Counter fromByteBuffer(final ByteBuffer buffer)
  {
    final ByteBuffer bytes = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
    try {
      final int limit = bytes.limit();
      int position = bytes.position();
      // position + 0 is the boolean for signed ordering, which only affects the order of the high parts
      final int numHighs = bytes.getInt(position + 1);
      position += HEADER_BYTES;
      if (numHighs < 0 || numHighs > (limit - position) / Integer.BYTES) {
        throw new IllegalArgumentException("Invalid number of high parts [" + numHighs + "]");
      }

      final boolean signedOrder = bytes.get(bytes.position()) != 0;
      final int[] highs = new int[numHighs];
      final ImmutableRoaringBitmap[] bitmaps = new ImmutableRoaringBitmap[numHighs];
      for (int i = 0; i < numHighs; i++) {
        highs[i] = bytes.getInt(position);
        position += Integer.BYTES;
        final ByteBuffer bitmapBuffer = bytes.duplicate();
        bitmapBuffer.position(position);
        bitmaps[i] = new ImmutableRoaringBitmap(bitmapBuffer);
        position += bitmaps[i].serializedSizeInBytes();
        if (position > limit) {
          throw new IllegalArgumentException("Truncated bitmap for high part [" + highs[i] + "]");
        }
      }
      verifyHighsAreUnique(highs, signedOrder);
      return new RoaringBitmap64Counter(highs, bitmaps);
    }
    catch (RuntimeException e) {
      throw new RuntimeException("Failed to deserialize RoaringBitmap64Counter", e);
    }
  }

  /**
   * A serialized value has one bitmap per high part, in the order the value says it uses. Cardinalities are added up
   * per bitmap, so a repeated high part would be counted twice. Trailing bytes after the last bitmap are not an error,
   * older versions wrote some.
   */
  private static void verifyHighsAreUnique(final int[] highs, final boolean signedOrder)
  {
    boolean ordered = true;
    for (int i = 1; i < highs.length && ordered; i++) {
      ordered = (signedOrder ? Integer.compare(highs[i - 1], highs[i]) : Integer.compareUnsigned(highs[i - 1], highs[i]))
                < 0;
    }
    if (!ordered) {
      // not in the expected order, which is only fine if every high part is there once
      final IntOpenHashSet seen = new IntOpenHashSet(highs.length);
      for (int high : highs) {
        if (!seen.add(high)) {
          throw new IllegalArgumentException("High part [" + high + "] is present more than once");
        }
      }
    }
  }

  @Override
  public synchronized void add(final long value)
  {
    final int high = (int) (value >>> 32);
    Part part = lastPart;
    if (part == null || high != lastHigh) {
      final Int2ObjectOpenHashMap<Part> map = parts();
      part = map.get(high);
      if (part == null) {
        part = new Part();
        map.put(high, part);
      }
      lastHigh = high;
      lastPart = part;
    }
    part.add((int) value);
  }

  @Override
  public synchronized long getCardinality()
  {
    long cardinality = 0;
    if (parts == null) {
      for (ImmutableRoaringBitmap bitmap : sourceBitmaps) {
        cardinality += bitmap.getLongCardinality();
      }
    } else {
      for (Part part : parts.values()) {
        cardinality += part.bitmap().getLongCardinality();
      }
    }
    return cardinality;
  }

  @Override
  public Bitmap64 fold(@Nullable final Bitmap64 rhs)
  {
    if (rhs == null || rhs == this) {
      return this;
    }
    // take the snapshot under the lock of the other counter, then add it under the lock of this one, so that the locks
    // are never held together
    final Snapshot snapshot = ((RoaringBitmap64Counter) rhs).snapshot();
    if (snapshot.isEmpty()) {
      return this;
    }
    synchronized (this) {
      final Int2ObjectOpenHashMap<Part> map = parts();
      for (int i = 0; i < snapshot.highs.length; i++) {
        final ImmutableRoaringBitmap bitmap = snapshot.bitmaps[i];
        if (!bitmap.isEmpty()) {
          getOrCreatePart(map, snapshot.highs[i]).fold(bitmap, snapshot.copies != null && snapshot.copies[i]);
        }
      }
    }
    return this;
  }

  /**
   * Whether every high part of this counter holds a folded bitmap as it is, without a copy.
   */
  @VisibleForTesting
  synchronized boolean isView()
  {
    if (parts == null) {
      return true;
    }
    for (Part part : parts.values()) {
      if (part.isOwned()) {
        return false;
      }
    }
    return true;
  }

  /**
   * The bitmaps of this counter with their high part.
   * A bitmap that this counter owns can still change, so it is copied,
   * and the result does not change when this counter is modified afterwards.
   */
  private synchronized Snapshot snapshot()
  {
    if (parts == null) {
      // never modified, so they can be shared as they are
      return new Snapshot(sourceHighs, sourceBitmaps, null);
    }
    final int[] highs = new int[parts.size()];
    final ImmutableRoaringBitmap[] bitmaps = new ImmutableRoaringBitmap[parts.size()];
    final boolean[] copies = new boolean[parts.size()];
    int i = 0;
    for (Int2ObjectMap.Entry<Part> entry : parts.int2ObjectEntrySet()) {
      final Part part = entry.getValue();
      highs[i] = entry.getIntKey();
      copies[i] = part.isOwned();
      bitmaps[i] = copies[i] ? part.owned().clone() : part.bitmap();
      i++;
    }
    return new Snapshot(highs, bitmaps, copies);
  }

  @Override
  public synchronized ByteBuffer toByteBuffer()
  {
    final int[] highs;
    final ImmutableRoaringBitmap[] bitmaps;
    if (parts == null) {
      highs = sourceHighs;
      bitmaps = sourceBitmaps;
    } else {
      highs = new int[parts.size()];
      bitmaps = new ImmutableRoaringBitmap[parts.size()];
      int i = 0;
      for (Int2ObjectMap.Entry<Part> entry : parts.int2ObjectEntrySet()) {
        highs[i] = entry.getIntKey();
        bitmaps[i] = entry.getValue().bitmap();
        i++;
      }
    }

    // order the non empty high parts as signed ints, which is the order of Roaring64NavigableMap with signed longs
    final long[] order = new long[highs.length];
    int count = 0;
    int size = HEADER_BYTES;
    for (int i = 0; i < highs.length; i++) {
      if (!bitmaps[i].isEmpty()) {
        if (bitmaps[i] instanceof MutableRoaringBitmap) {
          ((MutableRoaringBitmap) bitmaps[i]).runOptimize();
        }
        order[count++] = ((long) highs[i] << 32) | i;
        size += Integer.BYTES + bitmaps[i].serializedSizeInBytes();
      }
    }
    Arrays.sort(order, 0, count);

    // the bitmaps are serialized as little endian, the rest as big endian
    final ByteBuffer out = ByteBuffer.allocate(size);
    out.put((byte) 1);
    out.putInt(count);
    for (int j = 0; j < count; j++) {
      final int i = (int) order[j];
      out.putInt(highs[i]);
      final ByteBuffer bitmapBuffer = out.slice().order(ByteOrder.LITTLE_ENDIAN);
      bitmaps[i].serialize(bitmapBuffer);
      out.position(out.position() + bitmaps[i].serializedSizeInBytes());
    }
    out.rewind();
    return out;
  }

  private Int2ObjectOpenHashMap<Part> parts()
  {
    if (parts == null) {
      final Int2ObjectOpenHashMap<Part> map = new Int2ObjectOpenHashMap<>(Math.max(sourceHighs.length, 2));
      for (int i = 0; i < sourceHighs.length; i++) {
        getOrCreatePart(map, sourceHighs[i]).fold(sourceBitmaps[i], false);
      }
      parts = map;
      sourceHighs = null;
      sourceBitmaps = null;
    }
    return parts;
  }

  private static Part getOrCreatePart(final Int2ObjectOpenHashMap<Part> map, final int high)
  {
    Part part = map.get(high);
    if (part == null) {
      part = new Part();
      map.put(high, part);
    }
    return part;
  }
}
