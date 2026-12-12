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

import org.roaringbitmap.PeekableIntIterator;

import javax.annotation.Nullable;
import java.util.Arrays;

public class VectorSelectorUtils
{
  /**
   * Helper used by ColumnarLongs, ColumnarDoubles, etc. to populate null-flag vectors.
   *
   * <p>Returns null if none of the rows of the current vector of "offset" is null. Callers should keep the array that
   * they pass as "nullVector" separately from the value returned by this method, so that the array can be reused for a
   * later vector that has nulls.
   *
   * @param nullVector   array to populate and return if the current vector has nulls, or null to allocate a new one.
   *                     Entries from 0 to {@link ReadableVectorOffset#getCurrentVectorSize()} may be overwritten,
   *                     whether or not the array is returned, and entries past that are left as they are.
   * @param offset       offset whose current vector should be checked for nulls
   * @param nullIterator iterator over the row numbers of the nulls of the column, in ascending order. It must not have
   *                     been advanced past the first row of the current vector of "offset". This method advances it,
   *                     and may leave it positioned after any of the rows of the current vector; so callers that go
   *                     back to earlier rows, or that read a vector of rows more than once, need a new iterator.
   */
  @Nullable
  public static boolean[] populateNullVector(
      @Nullable final boolean[] nullVector,
      final ReadableVectorOffset offset,
      final PeekableIntIterator nullIterator
  )
  {
    if (!nullIterator.hasNext()) {
      return null;
    }

    final int vectorSize = offset.getCurrentVectorSize();

    if (offset.isContiguous()) {
      final int startOffset = offset.getStartOffset();
      final int endOffset = startOffset + vectorSize;
      nullIterator.advanceIfNeeded(startOffset);
      if (!nullIterator.hasNext() || nullIterator.peekNext() >= endOffset) {
        // No nulls in this vector.
        return null;
      }

      final boolean[] retVal = prepareNullVector(nullVector, offset, vectorSize);

      // Visit the nulls of this vector only, rather than checking every row.
      do {
        retVal[nullIterator.next() - startOffset] = true;
      } while (nullIterator.hasNext() && nullIterator.peekNext() < endOffset);

      return retVal;
    } else {
      // Offsets are in ascending order.
      final int[] currentOffsets = offset.getOffsets();
      nullIterator.advanceIfNeeded(currentOffsets[0]);
      if (!nullIterator.hasNext() || nullIterator.peekNext() > currentOffsets[vectorSize - 1]) {
        // No nulls between the first and last offsets of this vector.
        return null;
      }

      final boolean[] retVal = prepareNullVector(nullVector, offset, vectorSize);
      boolean hasNulls = false;
      int i = 0;

      while (i < vectorSize) {
        final int row = currentOffsets[i];
        nullIterator.advanceIfNeeded(row);
        if (!nullIterator.hasNext()) {
          break;
        }
        final int nullRow = nullIterator.peekNext();
        final boolean isNull = nullRow == row;
        retVal[i] = isNull;
        hasNulls |= isNull;
        i++;

        // Offsets before the next null are not null, and their entries are already false. Skip them without moving
        // the iterator.
        while (i < vectorSize && currentOffsets[i] < nullRow) {
          i++;
        }
      }

      // There may be nulls between the offsets of this vector, but none at them.
      return hasNulls ? retVal : null;
    }
  }

  /**
   * Returns an array for the null vector of the current vector of "offset", with all entries from 0 to "vectorSize"
   * set to false. Reuses "nullVector" if it is nonnull.
   */
  private static boolean[] prepareNullVector(
      @Nullable final boolean[] nullVector,
      final ReadableVectorOffset offset,
      final int vectorSize
  )
  {
    if (nullVector != null) {
      Arrays.fill(nullVector, 0, vectorSize, false);
      return nullVector;
    } else {
      return new boolean[offset.getMaxVectorSize()];
    }
  }
}
