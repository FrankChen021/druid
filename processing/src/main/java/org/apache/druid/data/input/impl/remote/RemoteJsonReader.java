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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads SQL API responses with {@code resultFormat: arrayLines} and a header: a line with the column names, a line for
 * each row, and an empty line that marks a complete result.
 */
final class RemoteJsonReader implements RemoteResultReader<Map<String, Object>>
{
  private static final TypeReference<List<Object>> ROW_TYPE = new TypeReference<>()
  {
  };

  private final JsonFactory jsonFactory;
  private final RemoteLineReader body;
  @Nullable
  private final InputStats inputStats;

  // Per-column facts, by position in the signature, so that decoding a value needs no lookups.
  private final String[] columnNames;
  private final boolean[] stringColumns;
  private final boolean[] timestampColumns;

  /**
   * Reads the header of a response, and checks that it has the planned columns.
   */
  RemoteJsonReader(
      final InputStream in,
      final ObjectMapper mapper,
      final RowSignature plannedSignature,
      final List<String> plannedTimestampColumns,
      @Nullable final InputStats inputStats
  ) throws IOException
  {
    this.jsonFactory = mapper.getFactory();
    this.body = new RemoteLineReader(in);
    this.inputStats = inputStats;
    this.columnNames = plannedSignature.getColumnNames().toArray(new String[0]);
    this.stringColumns = new boolean[columnNames.length];
    this.timestampColumns = new boolean[columnNames.length];
    for (int i = 0; i < columnNames.length; i++) {
      stringColumns[i] = ColumnType.STRING.equals(plannedSignature.getColumnType(i).orElse(null));
      timestampColumns[i] = plannedTimestampColumns.contains(columnNames[i]);
    }

    if (!body.nextLine()) {
      throw new IOException("Remote Druid result ended before its header");
    }
    final List<Object> columns =
        mapper.readerFor(ROW_TYPE).readValue(body.buffer(), body.lineStart(), body.lineLength());

    // Rows are mapped by position, so the source must return the planned columns in the planned order.
    if (!plannedSignature.getColumnNames().equals(columns)) {
      throw new RemoteNonRetryableException(
          "Remote Druid result has columns " + columns + ", but " + plannedSignature.getColumnNames() + " were planned"
      );
    }
  }

  /**
   * Returns the next row, with a value for each planned column.
   */
  @Nullable
  @Override
  public Map<String, Object> next() throws IOException
  {
    if (!body.nextLine()) {
      throw new IOException("Remote Druid result ended without its completion marker" + RemoteResultIterator.TRUNCATED_HINT);
    }
    if (body.lineLength() == 0) {
      if (body.hasMoreData()) {
        throw new RemoteNonRetryableException("Remote Druid result has data after its completion marker");
      }
      return null;
    }
    if (inputStats != null) {
      inputStats.incrementProcessedBytes(body.lineLength() + 1);
    }
    return decodeRow(body.buffer(), body.lineStart(), body.lineLength());
  }

  @Override
  public void close()
  {
    // Holds no resources.
  }

  /**
   * Decodes one result row, a JSON array with one value per planned column, with a streaming parser rather than
   * through a {@code List<Object>}. Values are the ones Jackson's untyped decoding produces, adjusted as the reader
   * requires:
   * <ul>
   * <li>timestamps that the source returns as text are parsed to epoch milliseconds;</li>
   * <li>booleans become 1 or 0, as Druid stores them;</li>
   * <li>string columns, which are requested as {@code MV_TO_ARRAY}, map an array to null when empty, to its element
   * when it has one, and to a multi-value list otherwise.</li>
   * </ul>
   */
  @VisibleForTesting
  Map<String, Object> decodeRow(final byte[] buffer, final int offset, final int length) throws IOException
  {
    try (final JsonParser parser = jsonFactory.createParser(buffer, offset, length)) {
      final JsonToken first = parser.nextToken();
      if (first != JsonToken.START_ARRAY) {
        throw new RemoteNonRetryableException(
            first == JsonToken.VALUE_NULL
            ? "Remote Druid result row has an unexpected number of columns"
            : "Remote Druid result row is not a JSON array"
        );
      }
      final Map<String, Object> row = new LinkedHashMap<>();
      for (int i = 0; i < columnNames.length; i++) {
        final JsonToken token = parser.nextToken();
        if (token == JsonToken.END_ARRAY) {
          throw new RemoteNonRetryableException("Remote Druid result row has an unexpected number of columns");
        }
        row.put(columnNames[i], decodeValue(parser, token, i));
      }
      if (parser.nextToken() != JsonToken.END_ARRAY) {
        throw new RemoteNonRetryableException("Remote Druid result row has an unexpected number of columns");
      }
      if (parser.nextToken() != null) {
        throw new RemoteNonRetryableException("Remote Druid result row has data after its end");
      }
      return row;
    }
  }

  @Nullable
  private Object decodeValue(final JsonParser parser, final JsonToken token, final int column) throws IOException
  {
    switch (token) {
      case VALUE_NULL:
        return null;
      case VALUE_TRUE:
        return 1L;
      case VALUE_FALSE:
        return 0L;
      case VALUE_NUMBER_INT:
      case VALUE_NUMBER_FLOAT:
        return parser.getNumberValue();
      case VALUE_STRING:
        if (timestampColumns[column]) {
          try {
            return DateTimes.of(parser.getText()).getMillis();
          }
          catch (IllegalArgumentException e) {
            throw new RemoteNonRetryableException(
                "Remote Druid result has an invalid timestamp in column[" + columnNames[column] + "]"
            );
          }
        }
        return parser.getText();
      case START_ARRAY:
        final List<Object> elements = decodeArray(parser, column);
        if (stringColumns[column]) {
          // String columns are requested as MV_TO_ARRAY, so that multi-value rows arrive as arrays.
          return elements.isEmpty() ? null : elements.size() == 1 ? elements.getFirst() : elements;
        }
        return elements;
      default:
        throw new RemoteNonRetryableException(
            "Remote Druid result has an unsupported value in column[" + columnNames[column] + "]"
        );
    }
  }

  /**
   * Decodes the elements of an array value, after its opening token, as Jackson's untyped decoding would.
   */
  private List<Object> decodeArray(final JsonParser parser, final int column) throws IOException
  {
    final List<Object> elements = new ArrayList<>();
    for (JsonToken token = parser.nextToken(); token != JsonToken.END_ARRAY; token = parser.nextToken()) {
      switch (token) {
        case VALUE_NULL:
          elements.add(null);
          break;
        case VALUE_TRUE:
        case VALUE_FALSE:
          elements.add(token == JsonToken.VALUE_TRUE);
          break;
        case VALUE_NUMBER_INT:
        case VALUE_NUMBER_FLOAT:
          elements.add(parser.getNumberValue());
          break;
        case VALUE_STRING:
          elements.add(parser.getText());
          break;
        case START_ARRAY:
          elements.add(decodeArray(parser, column));
          break;
        default:
          throw new RemoteNonRetryableException(
              "Remote Druid result has an unsupported value in column[" + columnNames[column] + "]"
          );
      }
    }
    return elements;
  }
}
