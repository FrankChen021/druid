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

package org.apache.druid.sql.http;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.channel.ReadableByteChunksFrameChannel;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Decodes responses in {@link ResultFormat#FRAMES}, for tests.
 */
public class FramesTestUtil
{
  private FramesTestUtil()
  {
    // No instantiation.
  }

  /**
   * A decoded response.
   */
  public static class Response
  {
    private final Map<String, Object> header;
    private final RowSignature signature;
    private final List<List<Object>> rows;
    private final int numFrames;

    private Response(
        final Map<String, Object> header,
        final RowSignature signature,
        final List<List<Object>> rows,
        final int numFrames
    )
    {
      this.header = header;
      this.signature = signature;
      this.rows = rows;
      this.numFrames = numFrames;
    }

    public Map<String, Object> getHeader()
    {
      return header;
    }

    public RowSignature getSignature()
    {
      return signature;
    }

    public List<List<Object>> getRows()
    {
      return rows;
    }

    public int getNumFrames()
    {
      return numFrames;
    }
  }

  /**
   * Decodes a complete response.
   * Throws if the frame stream is truncated, which includes a missing footer.
   */
  public static Response decode(final byte[] bytes, final ObjectMapper jsonMapper) throws Exception
  {
    final int headerLength = ByteBuffer.wrap(bytes).getInt();
    final Map<String, Object> header = jsonMapper.readValue(
        Arrays.copyOfRange(bytes, Integer.BYTES, Integer.BYTES + headerLength),
        new TypeReference<>() {}
    );

    @SuppressWarnings("unchecked")
    final List<Map<String, Object>> columns = (List<Map<String, Object>>) header.get("columns");
    // Column names can repeat, so make them unique before reading frames, which find columns by name.
    final List<String> names = new ArrayList<>();
    for (final Map<String, Object> column : columns) {
      names.add((String) column.get("name"));
    }
    final List<String> uniqueNames = SqlValidatorUtil.uniquify(names, true);
    final RowSignature.Builder signatureBuilder = RowSignature.builder();
    for (int i = 0; i < columns.size(); i++) {
      signatureBuilder.add(uniqueNames.get(i), ColumnType.fromString((String) columns.get(i).get("type")));
    }
    final RowSignature signature = signatureBuilder.build();

    final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null);
    channel.addChunk(Arrays.copyOfRange(bytes, Integer.BYTES + headerLength, bytes.length));
    channel.doneWriting();

    final FrameReader frameReader = FrameReader.create(signature);
    final List<List<Object>> rows = new ArrayList<>();
    int numFrames = 0;
    while (!channel.isFinished()) {
      // All bytes were added before reading, so the channel can always read until it is finished.
      final Frame frame = channel.read().as(Frame.class);
      rows.addAll(FrameTestUtil.readRowsFromCursorFactory(frameReader.makeCursorFactory(frame)).toList());
      numFrames++;
    }
    channel.close();
    return new Response(header, signature, rows, numFrames);
  }
}
