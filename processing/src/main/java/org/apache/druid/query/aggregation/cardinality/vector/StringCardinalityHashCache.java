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

package org.apache.druid.query.aggregation.cardinality.vector;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.query.aggregation.cardinality.CardinalityAggregator;
import org.apache.druid.segment.DimensionDictionarySelector;

import javax.annotation.Nullable;

/**
 * Cache of the {@link HyperLogLogCollector} bucket and "position of 1" for dictionary ids of a
 * {@link DimensionDictionarySelector}. Used by the string cardinality vector processors so that a dictionary id seen
 * more than once does not need its value to be looked up, decoded, and hashed again.
 *
 * The cache has one of two layouts, both limited to about 256KB:
 *
 * <ul>
 *   <li>When the selector reports a cardinality of at most {@link #MAX_DIRECT_SIZE}, the cache is an array indexed
 *   by dictionary id, and every id is computed at most once after the array has been allocated.</li>
 *   <li>For larger cardinalities, the cache is direct-mapped with {@link #MAPPED_SIZE} entries, and ids that map to
 *   the same entry evict each other. If almost every lookup misses, as happens when ids are spread evenly over a
 *   dictionary much larger than the cache, the cache turns itself off and every subsequent call computes the
 *   value.</li>
 * </ul>
 *
 * Unless it is small, the cache array is only allocated after {@link #LOOKUPS_BEFORE_ALLOCATION} lookups, so that
 * scans of a handful of rows do not pay for allocating it.
 *
 * The cache is only used for selectors with a dictionary: those that report a known cardinality and return true from
 * {@link DimensionDictionarySelector#nameLookupPossibleInAdvance()}. For those, a dictionary id maps to the same
 * value for the lifetime of the selector.
 *
 * Not thread-safe.
 */
final class StringCardinalityHashCache
{
  /**
   * Largest cardinality for which the cache is indexed directly by dictionary id.
   */
  static final int MAX_DIRECT_SIZE = 1 << 16;

  /**
   * Number of entries of the direct-mapped cache used when cardinality is above {@link #MAX_DIRECT_SIZE}. Must be a
   * power of two.
   */
  static final int MAPPED_SIZE = 1 << 15;

  /**
   * In the direct-mapped layout, the hit rate is checked every this many lookups. This is a multiple of
   * {@link #MAPPED_SIZE} so that misses from filling an empty cache cannot, on their own, turn the cache off.
   */
  static final int MAPPED_CHECK_INTERVAL = MAPPED_SIZE * 4;

  /**
   * In the direct-mapped layout, the cache turns itself off if more than this many lookups of a
   * {@link #MAPPED_CHECK_INTERVAL} were misses, i.e. if fewer than one in sixteen lookups was a hit.
   */
  static final int MAPPED_MAX_MISSES = MAPPED_CHECK_INTERVAL - MAPPED_CHECK_INTERVAL / 16;

  /**
   * Caches with at most this many entries are allocated on the first lookup.
   */
  static final int MAX_EAGER_SIZE = 1 << 10;

  /**
   * Number of lookups that are computed without caching before a cache with more than {@link #MAX_EAGER_SIZE}
   * entries is allocated.
   */
  static final int LOOKUPS_BEFORE_ALLOCATION = 1 << 10;

  /**
   * Returned by {@link #get(int)} when the value for a dictionary id is null, and therefore must not be added to a
   * collector. Real values are never negative: they are an 11-bit bucket followed by an 8-bit "position of 1".
   */
  static final int NULL_VALUE = -1;

  /**
   * Marks an entry of {@link #direct} that has not been computed. Real values are never zero, because the
   * "position of 1" is at least one.
   */
  private static final int EMPTY = 0;

  private static final int POSITION_BITS = Byte.SIZE;
  private static final long INT_MASK = 0xFFFFFFFFL;

  private final DimensionDictionarySelector selector;

  /**
   * Length of {@link #direct}, or zero if the direct-mapped layout is used.
   */
  private final int directSize;

  /**
   * Number of lookups remaining before the cache array is allocated.
   */
  private int lookupsBeforeAllocation;

  /**
   * Values by dictionary id. Used when {@link #directSize} is positive. Allocated lazily.
   */
  @Nullable
  private int[] direct;

  /**
   * Direct-mapped entries. Used when {@link #directSize} is zero. Allocated lazily. The upper 32 bits of an
   * entry are the dictionary id (as an unsigned number) plus one, so that zero means "empty". The lower 32 bits are
   * the value.
   */
  @Nullable
  private long[] mapped;

  private int mappedLookups;
  private int mappedMisses;
  private boolean mappedDisabled;

  private StringCardinalityHashCache(final DimensionDictionarySelector selector, final int directSize)
  {
    this.selector = selector;
    this.directSize = directSize;
    this.lookupsBeforeAllocation = directSize > 0 && directSize <= MAX_EAGER_SIZE ? 0 : LOOKUPS_BEFORE_ALLOCATION;
  }

  /**
   * Creates a cache for a selector, or returns null if the selector does not have a dictionary of known, nonzero
   * cardinality whose values can be looked up in advance. Without one, ids cannot be assumed to map to the same value
   * for the lifetime of the selector.
   */
  @Nullable
  static StringCardinalityHashCache create(final DimensionDictionarySelector selector)
  {
    final int cardinality = selector.getValueCardinality();
    if (cardinality <= 0 || !selector.nameLookupPossibleInAdvance()) {
      return null;
    }

    return new StringCardinalityHashCache(selector, cardinality <= MAX_DIRECT_SIZE ? cardinality : 0);
  }

  /**
   * Returns the packed bucket and "position of 1" for a dictionary id, or {@link #NULL_VALUE} if the value for
   * the id is null. Unpack with {@link #bucket(int)} and {@link #positionOf1(int)}.
   */
  int get(final int id)
  {
    if (lookupsBeforeAllocation > 0) {
      lookupsBeforeAllocation--;
      return compute(id);
    }

    if (directSize == 0) {
      return getMapped(id);
    }

    if (id < 0 || id >= directSize) {
      // Not expected, but some selectors can report a cardinality smaller than their largest id.
      return compute(id);
    }

    if (direct == null) {
      direct = new int[directSize];
    }

    int value = direct[id];
    if (value == EMPTY) {
      value = compute(id);
      direct[id] = value;
    }
    return value;
  }

  /**
   * Adds the value for a dictionary id to a collector, unless the value is null. Equivalent to hashing the value
   * with {@link CardinalityAggregator#HASH_FUNCTION} and calling {@link HyperLogLogCollector#add(byte[])}.
   */
  void addToCollector(final HyperLogLogCollector collector, final int id)
  {
    final int value = get(id);
    if (value != NULL_VALUE) {
      collector.add(bucket(value), positionOf1(value));
    }
  }

  static short bucket(final int value)
  {
    return (short) (value >>> POSITION_BITS);
  }

  static byte positionOf1(final int value)
  {
    return (byte) value;
  }

  /**
   * Whether the direct-mapped layout has turned itself off because of a low hit rate.
   */
  @VisibleForTesting
  boolean isDisabled()
  {
    return mappedDisabled;
  }

  private int getMapped(final int id)
  {
    if (mappedDisabled) {
      return compute(id);
    }

    if (mapped == null) {
      mapped = new long[MAPPED_SIZE];
    }

    final int index = id & (MAPPED_SIZE - 1);
    final long entry = mapped[index];
    // Treat the id as unsigned, so that a (never valid) negative id cannot match an empty entry. Id -1 is never
    // cached: its key does not fit in the upper 32 bits of an entry, so it misses every time.
    final long key = (id & INT_MASK) + 1;

    final int value;
    if ((entry >>> Integer.SIZE) == key) {
      value = (int) entry;
    } else {
      value = compute(id);
      mapped[index] = (key << Integer.SIZE) | (value & INT_MASK);
      mappedMisses++;
    }

    if (++mappedLookups == MAPPED_CHECK_INTERVAL) {
      if (mappedMisses > MAPPED_MAX_MISSES) {
        // Hardly any hits: stop paying for the cache.
        mappedDisabled = true;
        mapped = null;
      }
      mappedLookups = 0;
      mappedMisses = 0;
    }

    return value;
  }

  private int compute(final int id)
  {
    final String s = selector.lookupName(id);

    // SQL standard spec does not count null values
    if (s == null) {
      return NULL_VALUE;
    }

    final byte[] hashedValue = CardinalityAggregator.HASH_FUNCTION.hashUnencodedChars(s).asBytes();
    return (HyperLogLogCollector.getBucket(hashedValue) << POSITION_BITS)
           | (HyperLogLogCollector.getPositionOf1(hashedValue) & 0xff);
  }
}
