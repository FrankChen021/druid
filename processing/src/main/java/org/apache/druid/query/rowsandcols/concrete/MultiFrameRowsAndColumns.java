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

package org.apache.druid.query.rowsandcols.concrete;

import com.google.common.base.Preconditions;
import org.apache.druid.query.rowsandcols.ConcatRowsAndColumns;
import org.apache.druid.segment.column.RowSignature;

import java.util.ArrayList;
import java.util.List;

/**
 * One logical batch stored in several columnar frames with the same signature. Window operators see the concatenation,
 * while serializers can access the original frames without copying the rows into another frame.
 */
public final class MultiFrameRowsAndColumns extends ConcatRowsAndColumns
{
  private final List<ColumnBasedFrameRowsAndColumns> frames;

  public MultiFrameRowsAndColumns(final List<ColumnBasedFrameRowsAndColumns> frames)
  {
    super(new ArrayList<>(frames));
    Preconditions.checkArgument(frames.size() > 1, "Expected multiple frames");
    this.frames = List.copyOf(frames);
    final RowSignature signature = frames.getFirst().getSignature();
    for (final ColumnBasedFrameRowsAndColumns frame : frames) {
      Preconditions.checkArgument(signature.equals(frame.getSignature()), "Mismatched frame signatures");
    }
  }

  public List<ColumnBasedFrameRowsAndColumns> getFrames()
  {
    return frames;
  }
}
