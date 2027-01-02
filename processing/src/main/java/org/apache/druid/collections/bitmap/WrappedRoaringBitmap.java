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

import com.google.common.annotations.VisibleForTesting;
import it.unimi.dsi.fastutil.ints.IntIterators;
import it.unimi.dsi.fastutil.ints.IntListIterator;
import org.apache.druid.extendedset.intset.EmptyIntIterator;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.RoaringBitmapWriter;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

public class WrappedRoaringBitmap implements MutableBitmap
{
  private static final int INITIAL_ARRAY_SIZE = 4;
  private static final int MAX_ARRAY_SIZE = 128;

  /**
   * Start of a serialized bitmap that has no run containers, as defined by the Roaring format specification.
   */
  private static final int COOKIE_NO_RUN_CONTAINERS = 12346;

  /**
   * Underlying bitmap.
   */
  @Nullable
  private RoaringBitmapWriter<MutableRoaringBitmap> writer;

  /**
   * Array used instead of {@link #writer} for up to {@link #MAX_ARRAY_SIZE} values that are added in ascending order.
   * Saves time and usually memory vs. a full {@link RoaringBitmapWriter}.
   */
  @Nullable
  private int[] smallArray;

  /**
   * Number of values in {@link #smallArray}.
   */
  private int smallArraySize;

  /**
   * Creates a new, empty bitmap.
   */
  public WrappedRoaringBitmap()
  {
  }

  @VisibleForTesting
  public ImmutableBitmap toImmutableBitmap()
  {
    final byte[] smallArrayBytes = serializeSmallArray();
    if (smallArrayBytes != null) {
      return new WrappedImmutableRoaringBitmap(ByteBuffer.wrap(smallArrayBytes));
    }

    initializeWriterIfNeeded();
    MutableRoaringBitmap bitmap = writer.get().clone();
    bitmap.runOptimize();
    return new WrappedImmutableRoaringBitmap(bitmap.toImmutableRoaringBitmap());
  }

  @Override
  public byte[] toBytes()
  {
    final byte[] smallArrayBytes = serializeSmallArray();
    if (smallArrayBytes != null) {
      return smallArrayBytes;
    }

    initializeWriterIfNeeded();
    try {
      MutableRoaringBitmap bitmap = writer.get();
      bitmap.runOptimize();
      ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
      bitmap.serialize(buffer);
      return buffer.array();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public void clear()
  {
    this.writer = null;
    this.smallArray = null;
    this.smallArraySize = 0;
  }

  @Override
  public void or(MutableBitmap mutableBitmap)
  {
    initializeWriterIfNeeded();
    WrappedRoaringBitmap other = (WrappedRoaringBitmap) mutableBitmap;
    other.initializeWriterIfNeeded();
    MutableRoaringBitmap unwrappedOtherBitmap = other.writer.get();
    writer.get().or(unwrappedOtherBitmap);
  }

  @Override
  public int getSizeInBytes()
  {
    initializeWriterIfNeeded();
    MutableRoaringBitmap bitmap = writer.get();
    bitmap.runOptimize();
    return bitmap.serializedSizeInBytes();
  }

  @Override
  public void add(int entry)
  {
    if (entry < 0) {
      throw new IllegalArgumentException("Cannot add negative ints");
    } else if (writer != null) {
      writer.add(entry);
    } else if (smallArraySize > 0 && entry <= smallArray[smallArraySize - 1]) {
      if (entry < smallArray[smallArraySize - 1]) {
        // Can't handle nonascending order with smallArray
        initializeWriterIfNeeded();
        writer.add(entry);
      }
    } else if (smallArraySize == MAX_ARRAY_SIZE) {
      initializeWriterIfNeeded();
      writer.add(entry);
    } else {
      if (smallArray == null) {
        smallArray = new int[INITIAL_ARRAY_SIZE];
      } else if (smallArraySize == smallArray.length) {
        smallArray = Arrays.copyOf(smallArray, smallArraySize * 2);
      }
      smallArray[smallArraySize++] = entry;
    }
  }

  @Override
  public int size()
  {
    if (writer != null) {
      return writer.get().getCardinality();
    } else {
      return smallArraySize;
    }
  }

  public void serialize(ByteBuffer buffer)
  {
    initializeWriterIfNeeded();
    MutableRoaringBitmap bitmap = writer.get();
    bitmap.runOptimize();
    bitmap.serialize(buffer);
  }

  @Override
  public String toString()
  {
    if (writer != null) {
      return getClass().getSimpleName() + writer.getUnderlying();
    } else if (smallArray != null) {
      return getClass().getSimpleName() + Arrays.toString(Arrays.copyOf(smallArray, smallArraySize));
    } else {
      return getClass().getSimpleName() + "[]";
    }
  }

  @Override
  public void remove(int entry)
  {
    initializeWriterIfNeeded();
    writer.get().remove(entry);
  }

  @Override
  public IntIterator iterator()
  {
    if (writer != null) {
      return writer.get().getIntIterator();
    } else if (smallArray != null) {
      final int sz = size();

      class SmallArrayIterator implements IntIterator
      {
        private final IntListIterator iterator;

        public SmallArrayIterator(IntListIterator iterator)
        {
          this.iterator = iterator;
        }

        @Override
        public IntIterator clone()
        {
          return new SmallArrayIterator(IntIterators.wrap(smallArray, 0, sz));
        }

        @Override
        public boolean hasNext()
        {
          return iterator.hasNext();
        }

        @Override
        public int next()
        {
          return iterator.nextInt();
        }
      }

      return new SmallArrayIterator(IntIterators.wrap(smallArray, 0, sz));
    } else {
      return EmptyIntIterator.instance();
    }
  }

  @Override
  public PeekableIntIterator peekableIterator()
  {
    if (writer != null) {
      return writer.get().getIntIterator();
    } else {
      return new PeekableIteratorAdapter<>(iterator());
    }
  }

  @Override
  public boolean isEmpty()
  {
    if (writer != null) {
      return writer.get().isEmpty();
    } else {
      return smallArraySize == 0;
    }
  }

  @Override
  public ImmutableBitmap intersection(ImmutableBitmap otherBitmap)
  {
    initializeWriterIfNeeded();
    WrappedRoaringBitmap other = (WrappedRoaringBitmap) otherBitmap;
    other.initializeWriterIfNeeded();
    MutableRoaringBitmap unwrappedOtherBitmap = other.writer.get();
    return new WrappedImmutableRoaringBitmap(MutableRoaringBitmap.and(writer.get(), unwrappedOtherBitmap));
  }

  @Override
  public ImmutableBitmap union(ImmutableBitmap otherBitmap)
  {
    initializeWriterIfNeeded();
    WrappedRoaringBitmap other = (WrappedRoaringBitmap) otherBitmap;
    other.initializeWriterIfNeeded();
    MutableRoaringBitmap unwrappedOtherBitmap = other.writer.get();
    return new WrappedImmutableRoaringBitmap(MutableRoaringBitmap.or(writer.get(), unwrappedOtherBitmap));
  }

  @Override
  public boolean get(int value)
  {
    if (value < 0) {
      return false;
    } else if (writer != null) {
      return writer.get().contains(value);
    } else {
      return smallArray != null && Arrays.binarySearch(smallArray, 0, smallArraySize, value) >= 0;
    }
  }

  private void initializeWriterIfNeeded()
  {
    if (writer == null) {
      writer = RoaringBitmapWriter.bufferWriter().get();

      for (int i = 0; i < smallArraySize; i++) {
        writer.add(smallArray[i]);
      }

      smallArray = null;
      smallArraySize = 0;
    }
  }

  /**
   * Serializes {@link #smallArray} without building a bitmap first.
   * The bytes are the ones that {@link #writer} produces for these values if it is only read after the last one was added.
   *
   * @return null if {@link #writer} is in use, or if a run container is the smallest form of some of the values
   */
  @Nullable
  private byte[] serializeSmallArray()
  {
    if (writer != null) {
      return null;
    }

    int numContainers = 0;
    for (int start = 0, end; start < smallArraySize; start = end) {
      end = endOfContainer(start);
      int numRuns = 1;
      for (int i = start + 1; i < end; i++) {
        if (smallArray[i] != smallArray[i - 1] + 1) {
          numRuns++;
        }
      }
      // The rule of runOptimize(): use runs only if they take less space than the array.
      if (Short.BYTES * (end - start) > Short.BYTES + 2 * Short.BYTES * numRuns) {
        return null;
      }
      numContainers++;
    }

    // The header has the cookie, the number of containers, the key and cardinality of each container,
    // and the offset of each container.
    final int valuesStart = 2 * Integer.BYTES + numContainers * (2 * Short.BYTES + Integer.BYTES);
    final ByteBuffer buffer =
        ByteBuffer.allocate(valuesStart + smallArraySize * Short.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    buffer.putInt(COOKIE_NO_RUN_CONTAINERS);
    buffer.putInt(numContainers);
    for (int start = 0, end; start < smallArraySize; start = end) {
      end = endOfContainer(start);
      buffer.putShort((short) (smallArray[start] >>> Short.SIZE));
      buffer.putShort((short) (end - start - 1));
    }
    for (int start = 0; start < smallArraySize; start = endOfContainer(start)) {
      buffer.putInt(valuesStart + start * Short.BYTES);
    }
    for (int i = 0; i < smallArraySize; i++) {
      buffer.putShort((short) smallArray[i]);
    }
    return buffer.array();
  }

  /**
   * Returns the end, exclusive, of the {@link #smallArray} values that share a container with the value at {@code start}.
   */
  private int endOfContainer(int start)
  {
    final int key = smallArray[start] >>> Short.SIZE;
    int end = start + 1;
    while (end < smallArraySize && smallArray[end] >>> Short.SIZE == key) {
      end++;
    }
    return end;
  }
}
