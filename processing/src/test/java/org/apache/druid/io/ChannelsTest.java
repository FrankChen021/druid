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

package org.apache.druid.io;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.concurrent.ThreadLocalRandom;

public class ChannelsTest
{
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 32767, 32768, 32769, 100_000})
  public void testCopy(int size) throws IOException
  {
    final byte[] expected = new byte[size];
    ThreadLocalRandom.current().nextBytes(expected);
    final ByteArrayOutputStream actual = new ByteArrayOutputStream();
    Channels.copy(new ByteArrayInputStream(expected), new SlowChannel(actual));
    Assertions.assertArrayEquals(expected, actual.toByteArray());
  }

  /**
   * Doesn't take everything at once.
   */
  private static class SlowChannel implements WritableByteChannel
  {
    private final ByteArrayOutputStream out;

    private SlowChannel(ByteArrayOutputStream out)
    {
      this.out = out;
    }

    @Override
    public int write(ByteBuffer src)
    {
      final byte[] bytes = new byte[Math.min(src.remaining(), 1000)];
      src.get(bytes);
      out.write(bytes, 0, bytes.length);
      return bytes.length;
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
  }
}
