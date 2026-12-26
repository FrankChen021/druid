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

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;

public final class Channels
{
  private static final int COPY_BUFFER_SIZE = 32768;

  public static void writeFully(WritableByteChannel channel, ByteBuffer src) throws IOException
  {
    while (src.remaining() > 0) {
      channel.write(src);
    }
  }

  /**
   * Writes the rest of the stream to the channel.
   * Files should be copied with this method instead of {@link FileChannel#transferTo},
   * which doesn't throw the exception of the other channel if a part was written before it.
   */
  public static void copy(InputStream from, WritableByteChannel to) throws IOException
  {
    final byte[] bytes = new byte[COPY_BUFFER_SIZE];
    int length;
    while ((length = from.read(bytes)) >= 0) {
      writeFully(to, ByteBuffer.wrap(bytes, 0, length));
    }
  }

  private Channels()
  {
  }
}
