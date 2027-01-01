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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.channel.ReadableByteChunksFrameChannel;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads a SQL API response with {@code resultFormat: frames}.
 * The response is a version byte, the 4-byte big-endian length of a JSON header, the header, and a frame file.
 * Holds at most one frame at a time.
 */
final class RemoteFrameReader implements RemoteResultReader
{
  static final byte FORMAT_VERSION = 0x01;
  static final int MAX_HEADER_BYTES = 16 * 1024 * 1024;
  private static final int CHUNK_BYTES = 64 * 1024;

  private final InputStream in;
  @Nullable
  private final InputStats inputStats;
  private final String[] columnNames;
  private final RowSignature frameSignature;
  private final FrameReader frameReader;
  private final ReadableByteChunksFrameChannel channel =
      ReadableByteChunksFrameChannel.create("remote-druid", false, null);

  // State of the current frame.
  @Nullable
  private CursorHolder cursorHolder;
  @Nullable
  private Cursor cursor;
  private final ColumnValueSelector<?>[] selectors;

  /**
   * Reads the header of a response, and checks that it has the planned columns.
   */
  RemoteFrameReader(
      final InputStream in,
      final ObjectMapper mapper,
      final RowSignature plannedSignature,
      @Nullable final InputStats inputStats
  ) throws IOException
  {
    this.in = in;
    this.inputStats = inputStats;
    this.columnNames = plannedSignature.getColumnNames().toArray(new String[0]);
    this.selectors = new ColumnValueSelector<?>[columnNames.length];
    this.frameSignature = readHeader(mapper, plannedSignature);
    this.frameReader = FrameReader.create(frameSignature);
  }

  /**
   * Returns the signature of the frames: the planned column names, with the types that the source wrote.
   */
  RowSignature getFrameSignature()
  {
    return frameSignature;
  }

  @Nullable
  @Override
  public Map<String, Object> nextRow() throws IOException
  {
    while (cursor == null || cursor.isDone()) {
      closeFrame();
      final Frame frame = nextFrame();
      if (frame == null) {
        return null;
      }
      openFrame(frame);
    }
    try {
      final Map<String, Object> row = new LinkedHashMap<>();
      for (int i = 0; i < columnNames.length; i++) {
        final Object value = selectors[i].getObject();
        row.put(columnNames[i], value instanceof Object[] array ? Arrays.asList(array) : value);
      }
      cursor.advance();
      return row;
    }
    catch (RuntimeException e) {
      throw corrupt(e);
    }
  }

  @Override
  public void close()
  {
    closeFrame();
    channel.close();
  }

  /**
   * Returns the next frame, or null at the end of a complete result.
   * Each frame has its own memory, so it stays valid after later calls.
   *
   * @throws IOException if the result ends before its completion marker
   */
  @Nullable
  Frame nextFrame() throws IOException
  {
    while (true) {
      RemoteResultIterator.checkInterrupted();
      try {
        if (channel.canRead()) {
          final Frame frame = channel.read().as(Frame.class);
          if (frame == null) {
            throw new ISE("Expected a frame");
          }
          return frame;
        }
      }
      catch (RuntimeException e) {
        throw corrupt(e);
      }

      final byte[] chunk = in.readNBytes(CHUNK_BYTES);
      countBytes(chunk.length);
      if (chunk.length > 0) {
        channel.addChunk(chunk);
      } else {
        channel.doneWriting();
        if (channel.isFinished()) {
          return null;
        }
        throw new IOException("Remote Druid result ended without its completion marker" + RemoteResultIterator.TRUNCATED_HINT);
      }
    }
  }

  private void openFrame(final Frame frame)
  {
    cursorHolder = frameReader.makeCursorFactory(frame).makeCursorHolder(CursorBuildSpec.FULL_SCAN);
    cursor = cursorHolder.asCursor();
    if (cursor != null) {
      final ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();
      for (int i = 0; i < selectors.length; i++) {
        selectors[i] = factory.makeColumnValueSelector(columnNames[i]);
      }
    }
  }

  private void closeFrame()
  {
    cursor = null;
    if (cursorHolder != null) {
      cursorHolder.close();
      cursorHolder = null;
    }
  }

  /**
   * Returns the signature for reading frames, which has the types that the source wrote.
   */
  private RowSignature readHeader(final ObjectMapper mapper, final RowSignature plannedSignature) throws IOException
  {
    final byte version = readFully(1)[0];
    if (version != FORMAT_VERSION) {
      throw new RemoteNonRetryableException("Remote Druid result has an unknown format version[" + version + "]");
    }
    final int headerLength = ByteBuffer.wrap(readFully(Integer.BYTES)).getInt();
    if (headerLength < 0 || headerLength > MAX_HEADER_BYTES) {
      throw new RemoteNonRetryableException("Remote Druid result has an invalid header length[" + headerLength + "]");
    }

    final List<String> names = new ArrayList<>();
    final List<String> types = new ArrayList<>();
    for (final JsonNode column : mapper.readTree(readFully(headerLength)).path("columns")) {
      names.add(column.path("name").asText());
      types.add(column.path("type").asText());
    }

    // Columns are read by position, so the source must return the planned columns in the planned order.
    if (!plannedSignature.getColumnNames().equals(names)) {
      throw new RemoteNonRetryableException(
          "Remote Druid result has columns " + names + ", but " + plannedSignature.getColumnNames() + " were planned"
      );
    }

    // The source must also return the planned types, even where values could be converted, such as DOUBLE to LONG.
    // Not every operator is pushed down: a filter such as "n = 5 AND LOOKUP(s, 'names') = 'x'" runs on the target,
    // because lookups belong to a cluster.
    // MSQ applies it directly to the frames, so it would compare a DOUBLE 5.4 with 5 where the plan has a LONG n,
    // and silently drop a row that it keeps when the value is converted first, as with JSON.
    //
    // Types can differ in these cases:
    // - EXTEND declares an array with another element type than the source has.
    //   The pushed-down SQL casts declared numeric columns to their types, but not arrays.
    // - The source is another version of Druid, which gives an expression another type.
    //
    // The solution is a better pushdown rather than a conversion here.
    // The source SQL should cast every output to its planned type, including arrays, and a filter should be split so
    // that "n = 5" runs on the source and only the LOOKUP part runs on the target.
    // Until then, fail rather than return different rows.
    final RowSignature.Builder builder = RowSignature.builder();
    for (int i = 0; i < names.size(); i++) {
      final ColumnType planned = plannedSignature.getColumnType(i).orElse(null);
      final ColumnType actual = parseType(types.get(i));
      if (actual == null || !actual.equals(planned)) {
        throw new RemoteSchemaException(
            "Remote Druid result has type[" + types.get(i) + "] for column[" + names.get(i) + "], but type["
            + planned + "] was planned"
        );
      }
      builder.add(names.get(i), actual);
    }
    return builder.build();
  }

  @Nullable
  private static ColumnType parseType(final String type)
  {
    try {
      return ColumnType.fromString(type);
    }
    catch (RuntimeException e) {
      return null;
    }
  }

  private byte[] readFully(final int length) throws IOException
  {
    final byte[] bytes = in.readNBytes(length);
    countBytes(bytes.length);
    if (bytes.length < length) {
      throw new IOException("Remote Druid result ended before its header");
    }
    return bytes;
  }

  private void countBytes(final int bytes)
  {
    if (inputStats != null) {
      inputStats.incrementProcessedBytes(bytes);
    }
  }

  private static RemoteNonRetryableException corrupt(final RuntimeException e)
  {
    final RemoteNonRetryableException corrupt =
        new RemoteNonRetryableException("Remote Druid result is corrupt: " + e.getMessage());
    corrupt.initCause(e);
    return corrupt;
  }
}
