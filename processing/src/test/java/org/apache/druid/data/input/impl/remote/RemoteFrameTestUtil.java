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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.allocation.ArenaMemoryAllocatorFactory;
import org.apache.druid.frame.channel.ByteTracker;
import org.apache.druid.frame.file.FrameFileWriter;
import org.apache.druid.frame.write.FrameWriter;
import org.apache.druid.frame.write.FrameWriters;
import org.apache.druid.query.rowsandcols.serde.WireTransferableContext;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.RowAdapter;
import org.apache.druid.segment.RowBasedColumnSelectorFactory;
import org.apache.druid.segment.column.RowSignature;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Writes SQL API responses with {@code resultFormat: frames}, for tests of their reader.
 */
public final class RemoteFrameTestUtil
{
  private RemoteFrameTestUtil()
  {
    // No instantiation.
  }

  /**
   * Returns a complete response with at most {@code rowsPerFrame} rows in each frame.
   */
  public static byte[] response(
      final ObjectMapper mapper,
      final RowSignature signature,
      final int rowsPerFrame,
      final List<Object[]> rows
  ) throws IOException
  {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(header(mapper, signature));
    try (final FrameFileWriter writer = FrameFileWriter.open(
        Channels.newChannel(out),
        null,
        ByteTracker.unboundedTracker(),
        new WireTransferableContext(null, null, true)
    )) {
      for (long start = 0; start < rows.size(); start += rowsPerFrame) {
        final int i = (int) start;
        writer.write(
            frame(signature, rows.subList(i, (int) Math.min(rows.size(), (long) i + rowsPerFrame))).asRAC(),
            FrameFileWriter.NO_PARTITION
        );
      }
    }
    return out.toByteArray();
  }

  /**
   * Returns the part of a response before its frame file.
   */
  public static byte[] header(final ObjectMapper mapper, final RowSignature signature) throws IOException
  {
    final List<Map<String, String>> columns = new ArrayList<>();
    for (int i = 0; i < signature.size(); i++) {
      columns.add(Map.of(
          "name", signature.getColumnName(i),
          "type", signature.getColumnType(i).orElseThrow().asTypeString()
      ));
    }
    final byte[] json = mapper.writeValueAsBytes(Map.of("frameType", "ROW_BASED_V2", "columns", columns));
    return ByteBuffer.allocate(1 + Integer.BYTES + json.length)
                     .put(RemoteFrameReader.FORMAT_VERSION)
                     .putInt(json.length)
                     .put(json)
                     .array();
  }

  private static Frame frame(final RowSignature signature, final List<Object[]> rows)
  {
    final RowSignature.Builder builder = RowSignature.builder();
    for (int i = 0; i < signature.size(); i++) {
      builder.add("c" + i, signature.getColumnType(i).orElseThrow());
    }
    final RowSignature frameSignature = builder.build();
    final Object[][] current = new Object[1][];
    final RowAdapter<Object[]> adapter = column -> {
      final int index = frameSignature.indexOf(column);
      return row -> index < 0 ? null : row[index];
    };
    final ColumnSelectorFactory selectors =
        RowBasedColumnSelectorFactory.create(adapter, () -> current[0], frameSignature, false);
    try (final FrameWriter writer = FrameWriters.makeFrameWriterFactory(
        FrameType.latestRowBased(),
        new ArenaMemoryAllocatorFactory(10_000_000),
        frameSignature,
        List.of(),
        false
    ).newFrameWriter(selectors)) {
      for (final Object[] row : rows) {
        current[0] = row;
        if (!writer.addSelection()) {
          throw new IllegalStateException("Frame is full");
        }
      }
      return Frame.wrap(writer.toByteArray());
    }
  }
}
