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

package org.apache.druid.query.rowsandcols.semantic;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.allocation.HeapMemoryAllocatorFactory;
import org.apache.druid.frame.segment.FrameCursorUtils;
import org.apache.druid.frame.write.FrameWriter;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.frame.write.FrameWriters;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.Column;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.column.RowSignature;

import java.util.Collections;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;

public class DefaultFrameMaker implements FrameMaker
{
  private static final int MAX_FRAME_SIZE = 200 << 20; // 200 MB

  private final RowsAndColumns rac;
  private final int maxFrameSize;

  public DefaultFrameMaker(RowsAndColumns rac)
  {
    this(rac, MAX_FRAME_SIZE);
  }

  @VisibleForTesting
  DefaultFrameMaker(final RowsAndColumns rac, final int maxFrameSize)
  {
    this.rac = rac;
    this.maxFrameSize = maxFrameSize;
  }

  @Override
  public RowSignature computeSignature()
  {
    final RowSignature.Builder signatureBuilder = RowSignature.builder();
    for (String column : rac.getColumnNames()) {
      final Column racColumn = rac.findColumn(column);
      if (racColumn == null) {
        continue;
      }
      signatureBuilder.add(column, racColumn.toAccessor().getType());
    }

    return signatureBuilder.build();
  }

  @Override
  public Iterable<Frame> toColumnBasedFrames()
  {
    final int numRows = rac.numRows();
    final FrameWriterFactory frameWriterFactory = FrameWriters.makeColumnBasedFrameWriterFactory(
        new HeapMemoryAllocatorFactory(maxFrameSize),
        computeSignature(),
        Collections.emptyList()
    );

    return () -> new Iterator<>()
    {
      private final AtomicInteger rowId = new AtomicInteger(0);
      private final ColumnSelectorFactory selectorFactory = ColumnSelectorFactoryMaker.fromRAC(rac).make(rowId);
      // Without rows, there is still one frame, which is empty.
      private boolean hasNext = true;

      @Override
      public boolean hasNext()
      {
        return hasNext;
      }

      @Override
      public Frame next()
      {
        if (!hasNext) {
          throw new NoSuchElementException();
        }

        try (final FrameWriter frameWriter = frameWriterFactory.newFrameWriter(selectorFactory)) {
          // The writer returns false if the row doesn't fit into the frame any more.
          while (rowId.get() < numRows && frameWriter.addSelection()) {
            rowId.incrementAndGet();
          }

          if (numRows > 0 && frameWriter.getNumRows() == 0) {
            throw FrameCursorUtils.SUBQUERY_ROW_TOO_LARGE_EXCEPTION;
          }

          hasNext = rowId.get() < numRows;
          return Frame.wrap(frameWriter.toByteArray());
        }
      }
    };
  }
}
