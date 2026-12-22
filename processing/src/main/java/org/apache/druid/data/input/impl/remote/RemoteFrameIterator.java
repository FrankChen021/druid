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


package org.apache.druid.data.input.impl.remote;

import org.apache.druid.frame.Frame;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.segment.column.RowSignature;

/**
 * Frames of a remote Druid read in the {@code frames} transfer format, as the source wrote them.
 * Returned by {@link RemoteInputSource#readFrames}.
 */
public interface RemoteFrameIterator extends CloseableIterator<Frame>
{
  /**
   * Returns the signature of the frames: the planned column names, with the types that the source wrote.
   * Numeric types may differ from the planned ones, since versions of Druid can differ in the types of results.
   * Available once {@link #hasNext()} has been called.
   */
  RowSignature getFrameSignature();
}
