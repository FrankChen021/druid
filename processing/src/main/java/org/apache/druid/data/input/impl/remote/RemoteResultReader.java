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

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;

/**
 * Reads the items of one SQL API response: rows or frames, depending on its format.
 */
interface RemoteResultReader<T> extends Closeable
{
  /**
   * Returns the next item, or null at the end of a complete result.
   *
   * @throws IOException if the result ends before its completion marker
   */
  @Nullable
  T next() throws IOException;

  @Override
  void close();
}
