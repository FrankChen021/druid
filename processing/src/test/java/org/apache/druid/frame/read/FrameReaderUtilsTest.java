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

package org.apache.druid.frame.read;

import org.apache.datasketches.memory.Memory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;

public class FrameReaderUtilsTest
{
  private static final int MAX_LENGTH = 40;
  private static final int MAX_OFFSET = 9;
  private static final int NUM_RANDOM_PAIRS = 100_000;

  /**
   * Bytes around the points where signed and unsigned ordering differ.
   */
  private static final byte[] INTERESTING_BYTES = {0, 1, 2, 3, 0x7f, (byte) 0x80, (byte) 0x81, (byte) 0xfe, (byte) 0xff};

  @Test
  public void test_compareUnsigned_everyLengthAndMismatchPosition()
  {
    for (int length1 = 0; length1 <= MAX_LENGTH; length1++) {
      for (int length2 = 0; length2 <= MAX_LENGTH; length2++) {
        final byte[] bytes1 = new byte[length1];
        final byte[] bytes2 = new byte[length2];
        Arrays.fill(bytes1, (byte) 0x80);
        Arrays.fill(bytes2, (byte) 0x80);
        assertCompare(bytes1, bytes2, 0, 0);

        for (int position = 0; position < length2; position++) {
          for (final byte b : new byte[]{0, 0x7f, (byte) 0xff}) {
            final byte[] mismatched = bytes2.clone();
            mismatched[position] = b;
            assertCompare(bytes1, mismatched, 0, 0);
          }
        }
      }
    }
  }

  @Test
  public void test_compareUnsigned_random()
  {
    final Random random = new Random(0);

    for (int i = 0; i < NUM_RANDOM_PAIRS; i++) {
      final byte[] bytes1 = randomBytes(random, random.nextInt(MAX_LENGTH + 1));
      final byte[] bytes2;

      if (random.nextInt(10) == 0) {
        bytes2 = randomBytes(random, random.nextInt(MAX_LENGTH + 1));
      } else {
        // Same prefix, with up to two changed bytes.
        bytes2 = Arrays.copyOf(bytes1, random.nextInt(MAX_LENGTH + 1));
        for (int j = random.nextInt(3); j > 0 && bytes2.length > 0; j--) {
          bytes2[random.nextInt(bytes2.length)] = randomByte(random);
        }
      }

      assertCompare(bytes1, bytes2, random.nextInt(MAX_OFFSET + 1), random.nextInt(MAX_OFFSET + 1));
    }
  }

  /**
   * Checks that all comparison methods agree with {@link #compareByteByByte}, when the inputs are at the given offsets.
   */
  private static void assertCompare(final byte[] bytes1, final byte[] bytes2, final int offset1, final int offset2)
  {
    final int expected = compareByteByByte(bytes1, bytes2);
    final byte[] array1 = padded(bytes1, offset1, (byte) 0x11);
    final byte[] array2 = padded(bytes2, offset2, (byte) 0xee);
    final Memory heapMemory = Memory.wrap(array1);
    final ByteBuffer directBuffer = ByteBuffer.allocateDirect(array1.length).order(ByteOrder.LITTLE_ENDIAN);
    directBuffer.put(array1).flip();
    final Memory directMemory = Memory.wrap(directBuffer, ByteOrder.LITTLE_ENDIAN);

    assertSameSign(
        expected,
        FrameReaderUtils.compareByteArraysUnsigned(array1, offset1, bytes1.length, array2, offset2, bytes2.length),
        bytes1,
        bytes2
    );
    for (final Memory memory : new Memory[]{heapMemory, directMemory}) {
      assertSameSign(
          expected,
          FrameReaderUtils.compareMemoryToByteArrayUnsigned(
              memory,
              offset1,
              bytes1.length,
              array2,
              offset2,
              bytes2.length
          ),
          bytes1,
          bytes2
      );
      assertSameSign(
          expected,
          FrameReaderUtils.compareMemoryUnsigned(
              memory,
              offset1,
              bytes1.length,
              Memory.wrap(array2),
              offset2,
              bytes2.length
          ),
          bytes1,
          bytes2
      );
    }
  }

  private static void assertSameSign(final int expected, final int actual, final byte[] bytes1, final byte[] bytes2)
  {
    Assertions.assertEquals(
        Integer.signum(expected),
        Integer.signum(actual),
        () -> Arrays.toString(bytes1) + " vs " + Arrays.toString(bytes2)
    );
  }

  private static int compareByteByByte(final byte[] bytes1, final byte[] bytes2)
  {
    for (int i = 0; i < Math.min(bytes1.length, bytes2.length); i++) {
      final int cmp = (bytes1[i] & 0xFF) - (bytes2[i] & 0xFF);
      if (cmp != 0) {
        return cmp;
      }
    }

    return Integer.compare(bytes1.length, bytes2.length);
  }

  /**
   * Surrounds the bytes with padding, so that reading outside of the range changes the result.
   */
  private static byte[] padded(final byte[] bytes, final int offset, final byte padding)
  {
    final byte[] array = new byte[offset + bytes.length + Long.BYTES];
    Arrays.fill(array, padding);
    System.arraycopy(bytes, 0, array, offset, bytes.length);
    return array;
  }

  private static byte[] randomBytes(final Random random, final int length)
  {
    final byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = randomByte(random);
    }
    return bytes;
  }

  private static byte randomByte(final Random random)
  {
    return random.nextBoolean()
           ? INTERESTING_BYTES[random.nextInt(INTERESTING_BYTES.length)]
           : (byte) random.nextInt(256);
  }
}
