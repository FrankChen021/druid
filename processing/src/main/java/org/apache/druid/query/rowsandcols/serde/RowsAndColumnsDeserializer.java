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

package org.apache.druid.query.rowsandcols.serde;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import org.apache.druid.error.ErrorResponse;
import org.apache.druid.frame.Frame;
import org.apache.druid.java.util.common.ByteBufferUtils;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.FrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.MultiFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.RowBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.semantic.WireTransferable;
import org.apache.druid.segment.column.RowSignature;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Deserializer for {@link RowsAndColumns} following the contract set out in {@link WireTransferable}.
 *
 * {@link #deserializeFrames(JsonParser)} reads a signature followed by a single binary value for legacy
 * {@link FrameRowsAndColumns} or an array of binary values for a multi-frame leaf.
 */
public class RowsAndColumnsDeserializer extends StdDeserializer<RowsAndColumns>
{
  private final WireTransferableContext wtContext;

  public RowsAndColumnsDeserializer(WireTransferableContext wtContext)
  {
    super(RowsAndColumns.class);
    this.wtContext = wtContext;
  }

  @Override
  public RowsAndColumns deserialize(JsonParser jsonParser, DeserializationContext deserializationContext)
      throws IOException
  {
    if (jsonParser.currentToken().isScalarValue()) {
      final byte[] bytes = jsonParser.readValueAs(byte[].class);
      return wtContext.deserialize(ByteBufferUtils.wrapLE(bytes));
    } else {
      return deserializeFrames(jsonParser);
    }
  }

  private RowsAndColumns deserializeFrames(JsonParser jsonParser) throws IOException
  {
    final RowSignature sig;
    try {
      sig = jsonParser.readValueAs(RowSignature.class);
    }
    catch (MismatchedInputException e) {
      throw jsonParser.readValueAs(ErrorResponse.class).getUnderlyingException();
    }
    if (jsonParser.nextValue() == JsonToken.START_ARRAY) {
      // A multi-frame leaf is a single batch for partitioning, even after transfer from a data server.
      final List<ColumnBasedFrameRowsAndColumns> frames = new ArrayList<>();
      while (jsonParser.nextToken() != JsonToken.END_ARRAY) {
        if (!jsonParser.hasToken(JsonToken.VALUE_STRING) && !jsonParser.hasToken(JsonToken.VALUE_EMBEDDED_OBJECT)) {
          throw MismatchedInputException.from(jsonParser, RowsAndColumns.class, "Expected binary frame data");
        }
        frames.add(new ColumnBasedFrameRowsAndColumns(readFrame(jsonParser), sig));
      }
      if (frames.size() < 2) {
        throw MismatchedInputException.from(jsonParser, RowsAndColumns.class, "Expected at least two frames");
      }
      return new MultiFrameRowsAndColumns(frames);
    }

    final Frame frame = readFrame(jsonParser);
    if (frame.type().isColumnar()) {
      return new ColumnBasedFrameRowsAndColumns(frame, sig);
    } else {
      return new RowBasedFrameRowsAndColumns(frame, sig);
    }
  }

  private static Frame readFrame(final JsonParser jsonParser) throws IOException
  {
    // Stream binary data because a base64-encoded frame can exceed Jackson's string length limit.
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    jsonParser.readBinaryValue(bytes);
    return Frame.wrap(bytes.toByteArray());
  }
}
