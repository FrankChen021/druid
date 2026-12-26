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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.StandardOpenOption;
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
  private SegmentWriteOutMedium medium;

  public SegmentWriteOutMediumTest(SegmentWriteOutMediumFactory factory)
  {
    this.factory = factory;
  }

  @BeforeEach
  public void setup() throws IOException
  {
    this.medium = factory.makeSegmentWriteOutMedium(temporaryFolder.newFolder());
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
