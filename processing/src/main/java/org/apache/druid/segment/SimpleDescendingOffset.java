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

package org.apache.druid.segment;

import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.data.Offset;
import org.apache.druid.segment.data.ReadableOffset;

public class SimpleDescendingOffset extends SimpleSettableOffset
{
  private final int rowCount;
  private final int minOffset;
  private final int initialOffset;
  private int currentOffset;

  public SimpleDescendingOffset(int rowCount)
  {
    this(0, rowCount);
  }

  /**
   * Creates an offset that iterates, in descending order, over the rows from "rowCount - 1" down to "minOffset"
   * (inclusive).
   */
  public SimpleDescendingOffset(int minOffset, int rowCount)
  {
    this(rowCount - 1, minOffset, rowCount);
  }

  private SimpleDescendingOffset(int initialOffset, int minOffset, int rowCount)
  {
    this.rowCount = rowCount;
    this.minOffset = minOffset;
    this.initialOffset = initialOffset;
    this.currentOffset = initialOffset;
  }

  @Override
  public void increment()
  {
    currentOffset--;
  }

  @Override
  public boolean withinBounds()
  {
    return currentOffset >= minOffset;
  }

  @Override
  public void reset()
  {
    currentOffset = initialOffset;
  }

  @Override
  public ReadableOffset getBaseReadableOffset()
  {
    return this;
  }

  @Override
  public Offset clone()
  {
    return new SimpleDescendingOffset(currentOffset, minOffset, rowCount);
  }

  @Override
  public int getOffset()
  {
    return currentOffset;
  }

  @Override
  public void setCurrentOffset(int currentOffset)
  {
    this.currentOffset = currentOffset;
  }

  @Override
  public String toString()
  {
    return currentOffset + "/" + rowCount + "(DSC)";
  }

  @Override
  public void inspectRuntimeShape(RuntimeShapeInspector inspector)
  {
    // nothing to inspect
  }
}
