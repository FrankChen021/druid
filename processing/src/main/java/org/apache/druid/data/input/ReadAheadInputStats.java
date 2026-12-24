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

package org.apache.druid.data.input;

import javax.annotation.Nullable;

/**
 * Counts the bytes of a text file line by line, although {@link TextReadAhead} reads many lines ahead.
 * So the count is the same as without reading ahead, also when not all lines are needed.
 */
public class ReadAheadInputStats implements InputStats
{
  @Nullable
  private final InputStats delegate;
  private boolean isReadingAhead;
  private long bytesReadAhead;

  /**
   * @param delegate null if the bytes that are read are not counted at all
   */
  public ReadAheadInputStats(@Nullable final InputStats delegate)
  {
    this.delegate = delegate;
  }

  @Override
  public void incrementProcessedBytes(final long bytes)
  {
    if (isReadingAhead) {
      bytesReadAhead += bytes;
    } else {
      delegate.incrementProcessedBytes(bytes);
    }
  }

  @Override
  public long getProcessedBytes()
  {
    return delegate.getProcessedBytes();
  }

  /**
   * From now on, bytes only count when they are passed to {@link #countBytesReadAhead}.
   */
  void startReadingAhead()
  {
    isReadingAhead = true;
  }

  /**
   * Returns the number of bytes that were read since the last call.
   */
  long takeBytesReadAhead()
  {
    final long bytes = bytesReadAhead;
    bytesReadAhead = 0;
    return bytes;
  }

  void countBytesReadAhead(final long bytes)
  {
    if (bytes > 0) {
      delegate.incrementProcessedBytes(bytes);
    }
  }
}
