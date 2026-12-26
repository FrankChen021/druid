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

package org.apache.druid.segment.writeout;

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

@ParameterizedClass

@MethodSource("constructorFeeder")
public class SegmentWriteOutMediumTest
{
  public static Iterable<?> constructorFeeder()
  {
    return ImmutableList.of(
        TmpFileSegmentWriteOutMediumFactory.instance(),
        LegacyTmpFileSegmentWriteOutMediumFactory.instance(),
        OffHeapMemorySegmentWriteOutMediumFactory.instance(),
        OnHeapMemorySegmentWriteOutMediumFactory.instance()
    );
  }

  @RegisterExtension
  public TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private SegmentWriteOutMediumFactory factory;
  private File directory;
  private SegmentWriteOutMedium medium;

  public SegmentWriteOutMediumTest(SegmentWriteOutMediumFactory factory)
  {
    this.factory = factory;
  }

  @BeforeEach
  public void setup() throws IOException
  {
    this.directory = temporaryFolder.newFolder();
    this.medium = factory.makeSegmentWriteOutMedium(directory);
  }

  @Test
  public void testSanity() throws IOException
  {
    WriteOutBytes bytes1 = medium.makeWriteOutBytes();
    WriteOutBytes bytes2 = medium.makeWriteOutBytes();

    Assertions.assertTrue(bytes1.isOpen());
    Assertions.assertTrue(bytes2.isOpen());

    Closer closer = medium.getCloser();
    closer.close();

    Assertions.assertFalse(bytes1.isOpen());
    Assertions.assertFalse(bytes2.isOpen());
  }

  @Test
  public void testChildCloseFreesResourcesButNotParents() throws IOException
  {
    WriteOutBytes bytes1 = medium.makeWriteOutBytes();
    WriteOutBytes bytes2 = medium.makeWriteOutBytes();

    Assertions.assertTrue(bytes1.isOpen());
    Assertions.assertTrue(bytes2.isOpen());

    SegmentWriteOutMedium childMedium = medium.makeChildWriteOutMedium();
    Assertions.assertTrue(childMedium.getClass().equals(medium.getClass()));

    WriteOutBytes bytes3 = childMedium.makeWriteOutBytes();
    WriteOutBytes bytes4 = childMedium.makeWriteOutBytes();

    Assertions.assertTrue(bytes3.isOpen());
    Assertions.assertTrue(bytes4.isOpen());

    Closer childCloser = childMedium.getCloser();
    childCloser.close();

    Assertions.assertFalse(bytes3.isOpen());
    Assertions.assertFalse(bytes4.isOpen());

    Assertions.assertTrue(bytes1.isOpen());
    Assertions.assertTrue(bytes2.isOpen());

    Closer closer = medium.getCloser();
    closer.close();

    Assertions.assertFalse(bytes1.isOpen());
    Assertions.assertFalse(bytes2.isOpen());
  }

  @Test
  public void testChildrenAreIndependent() throws IOException
  {
    final SegmentWriteOutMedium child1 = medium.makeChildWriteOutMedium();
    final SegmentWriteOutMedium child2 = medium.makeChildWriteOutMedium();
    final SegmentWriteOutMedium grandchild = child2.makeChildWriteOutMedium();
    final List<WriteOutBytes> closed = List.of(writeData(child1, 1), writeData(child1, 2));
    final List<WriteOutBytes> open = new ArrayList<>(List.of(writeData(child2, 1), writeData(grandchild, 2)));

    child1.close();
    closed.forEach(bytes -> Assertions.assertFalse(bytes.isOpen()));

    // The others can still be read and written, and new ones can be made.
    open.add(writeData(child2, 3));
    open.add(writeData(grandchild, 4));
    open.add(writeData(medium, 5));
    open.add(writeData(medium.makeChildWriteOutMedium(), 6));
    for (int i = 0; i < open.size(); i++) {
      assertData(open.get(i), i + 1);
    }

    grandchild.close();
    assertData(open.get(0), 1);
    assertData(open.get(2), 3);

    medium.close();
    open.forEach(bytes -> Assertions.assertFalse(bytes.isOpen()));
    Assertions.assertArrayEquals(new String[0], directory.list());
  }

  @Test
  public void testCloseForWrite() throws IOException
  {
    final List<WriteOutBytes> finished = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final WriteOutBytes bytes = writeData(medium, i);
      bytes.closeForWrite();
      finished.add(bytes);
    }
    final WriteOutBytes small = medium.makeWriteOutBytes();
    small.writeInt(5);
    small.closeForWrite();
    final WriteOutBytes empty = medium.makeWriteOutBytes();
    empty.closeForWrite();

    for (int i = 0; i < 3; i++) {
      assertData(finished.get(i), i);
      final WriteOutBytes copy = medium.makeWriteOutBytes();
      finished.get(i).writeTo(copy);
      assertData(copy, i);
    }
    Assertions.assertEquals(Integer.BYTES, small.size());
    Assertions.assertArrayEquals(new byte[]{0, 0, 0, 5}, small.asInputStream().readAllBytes());
    Assertions.assertEquals(0, empty.size());

    medium.close();
    Assertions.assertArrayEquals(new String[0], directory.list());
  }

  @Test
  public void testFailureOfWriteTo() throws IOException
  {
    final WriteOutBytes bytes = writeData(medium, 1);
    final IOException failure = new IOException("no space left");
    // This is what happens if a disk is full, and something else is deleted after the failure.
    final AtomicInteger numWrites = new AtomicInteger();
    final WritableByteChannel channel = makeChannel(src -> {
      if (numWrites.incrementAndGet() == 3) {
        throw failure;
      }
      final int length = Math.min(src.remaining(), 10_000);
      src.position(src.position() + length);
      return length;
    });
    Assertions.assertSame(failure, Assertions.assertThrows(IOException.class, () -> bytes.writeTo(channel)));
    Assertions.assertEquals(3, numWrites.get());
  }

  @Test
  public void testInterruptOfWriteTo() throws IOException
  {
    final WriteOutBytes bytes = writeData(medium, 1);
    try (FileChannel file = FileChannel.open(temporaryFolder.newFile().toPath(), StandardOpenOption.WRITE)) {
      final WritableByteChannel channel = makeChannel(src -> {
        final int length = file.write(src);
        Thread.currentThread().interrupt();
        return length;
      });
      Assertions.assertThrows(ClosedByInterruptException.class, () -> bytes.writeTo(channel));
    }
    finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testIsInMemory() throws IOException
  {
    writeData(medium, 1);
    Assertions.assertEquals(directory.list().length == 0, medium.isInMemory());
    Assertions.assertEquals(medium.isInMemory(), medium.makeChildWriteOutMedium().isInMemory());
  }

  private interface Writer
  {
    int write(ByteBuffer src) throws IOException;
  }

  private static WritableByteChannel makeChannel(Writer writer)
  {
    return new WritableByteChannel()
    {
      @Override
      public int write(ByteBuffer src) throws IOException
      {
        return writer.write(src);
      }

      @Override
      public boolean isOpen()
      {
        return true;
      }

      @Override
      public void close()
      {
      }
    };
  }

  /**
   * Writes so much that it isn't kept on the heap by any medium that uses files.
   */
  private static WriteOutBytes writeData(SegmentWriteOutMedium medium, int value) throws IOException
  {
    final WriteOutBytes bytes = medium.makeWriteOutBytes();
    for (int i = 0; i < 50_000; i++) {
      bytes.writeInt(value + i);
    }
    return bytes;
  }

  private static void assertData(WriteOutBytes bytes, int value) throws IOException
  {
    Assertions.assertTrue(bytes.isOpen());
    Assertions.assertEquals(50_000 * Integer.BYTES, bytes.size());
    try (DataInputStream in = new DataInputStream(new BufferedInputStream(bytes.asInputStream()))) {
      for (int i = 0; i < 50_000; i++) {
        Assertions.assertEquals(value + i, in.readInt());
      }
    }
  }

  @Test
  public void testChildNotClosedExplicitlyIsClosedByParent() throws IOException
  {
    WriteOutBytes bytes1 = medium.makeWriteOutBytes();
    WriteOutBytes bytes2 = medium.makeWriteOutBytes();

    Assertions.assertTrue(bytes1.isOpen());
    Assertions.assertTrue(bytes2.isOpen());

    SegmentWriteOutMedium childMedium = medium.makeChildWriteOutMedium();
    Assertions.assertTrue(childMedium.getClass().equals(medium.getClass()));

    WriteOutBytes bytes3 = childMedium.makeWriteOutBytes();
    WriteOutBytes bytes4 = childMedium.makeWriteOutBytes();

    Assertions.assertTrue(bytes3.isOpen());
    Assertions.assertTrue(bytes4.isOpen());

    Closer closer = medium.getCloser();
    closer.close();

    Assertions.assertFalse(bytes1.isOpen());
    Assertions.assertFalse(bytes2.isOpen());

    Assertions.assertFalse(bytes3.isOpen());
    Assertions.assertFalse(bytes4.isOpen());
  }
}
