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

package org.apache.druid.data.input.impl;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.primitives.Bytes;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.parsers.JSONFlattenerMaker;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ObjectFlattener;
import org.apache.druid.java.util.common.parsers.ObjectFlatteners;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Parses JSON records into rows without building a {@link JsonNode} tree. Only the columns that ingestion needs,
 * according to the {@link InputRowSchema}, are converted to Java objects. All other fields are skipped.
 *
 * The rows are the same as the ones that {@link JsonReader} and {@link JsonLineReader} create from a tree:
 *
 * - When something asks a row for more than the needed columns, such as the whole event for an error message,
 * the record is parsed again into a tree, and the row answers from the tree.
 * - When a record is not a sequence of valid objects, {@code parse} returns null.
 * The caller must then use the tree reader, which reports the error.
 * The result is also null for valid records that only the tree reader can handle in the same way,
 * and while this parser is turned off, see {@link #startNextRecord()}.
 */
class SchemaDirectedJsonParser
{
  /**
   * Limit of {@link #credit}, which is enough for reading 100 records in a row as a tree.
   */
  private static final int MAX_CREDIT = 400;

  /**
   * Reading a record as a tree costs as much credit as four records earn.
   */
  private static final int TREE_READ_COST = 4;

  /**
   * After this parser ran out of credit, it is not used for this number of records per spent credit.
   * If all records have to be read as a tree, that is 100 records for each one that was parsed twice for nothing.
   */
  private static final int RECORDS_TO_SKIP_PER_CREDIT = 25;

  /**
   * Limit for the total length of {@link Event#values} of all rows of a record, per byte of the record.
   * The arrays have a place for every needed column,
   * so with a lot of columns and small objects they would take much more memory than the trees.
   * This matters because streaming ingestion holds all rows of a record at the same time.
   */
  private static final int MAX_VALUES_PER_BYTE = 4;

  private final InputRowSchema schema;
  private final JsonFactory jsonFactory;
  private final ObjectMapper mapper;
  private final ObjectFlattener<JsonNode> flattener;
  private final CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder();

  /**
   * Position of each needed column in {@link Event#values}.
   */
  private final Map<String, Integer> positions = new HashMap<>();

  /**
   * Every record that this parser reads earns credit,
   * and every record that has to be read as a tree in addition costs credit.
   *
   * @see #startNextRecord()
   */
  private int credit = MAX_CREDIT;
  private long numRecordsToSkip = 0;

  /**
   * @param jsonFactory creates the parsers. It must behave like the factory of the tree reader,
   *                    so that both accept the same input
   */
  SchemaDirectedJsonParser(
      final InputRowSchema schema,
      @Nullable final JSONPathSpec flattenSpec,
      final JsonFactory jsonFactory,
      final ObjectMapper mapper,
      final boolean keepNullColumns
  )
  {
    this.schema = schema;
    this.jsonFactory = jsonFactory;
    this.mapper = mapper;
    this.flattener = ObjectFlatteners.create(flattenSpec, new JSONFlattenerMaker(keepNullColumns, false));

    addColumn(schema.getTimestampSpec().getTimestampColumn());
    if (schema.getColumnsFilter() instanceof ColumnsFilter.InclusionBased inclusionBased) {
      inclusionBased.getInclusions().forEach(this::addColumn);
    } else {
      schema.getDimensionsSpec().getDimensionNames().forEach(this::addColumn);
    }
  }

  private void addColumn(final String column)
  {
    positions.putIfAbsent(column, positions.size());
  }

  /**
   * Whether the needed columns are known in advance, and are plain fields of the JSON object.
   */
  static boolean isSupported(final InputRowSchema schema, @Nullable final JSONPathSpec flattenSpec)
  {
    // MSQ passes a filter that accepts all columns, and lists the columns of the external table as dimensions.
    return schema.getDimensionsSpec().hasFixedDimensions()
           && (schema.getColumnsFilter() instanceof ColumnsFilter.InclusionBased
               || ColumnsFilter.all().equals(schema.getColumnsFilter()))
           && (flattenSpec == null || flattenSpec.getFields().isEmpty());
  }

  /**
   * Parses all JSON objects in the given entity, one row per object.
   *
   * @return the rows, or null if the caller must read the entity as a tree
   */
  @Nullable
  List<InputRow> parse(final InputEntity entity)
  {
    if (!startNextRecord()) {
      return null;
    }
    try {
      return parse(readBytes(entity), false);
    }
    catch (IOException e) {
      return fallBackToTreeReader();
    }
  }

  /**
   * Parses the first JSON object in the given line and ignores everything after it.
   *
   * @param line the row keeps a reference to it, so it must not be modified
   *
   * @return the row, or null if the caller must read the line as a tree
   */
  @Nullable
  List<InputRow> parse(final byte[] line)
  {
    return startNextRecord() ? parse(line, true) : null;
  }

  @Nullable
  private List<InputRow> parse(final byte[] bytes, final boolean firstObjectOnly)
  {
    // Jackson checks the length of a string only when it decodes the string, and here it skips the unneeded ones.
    // A string cannot have more characters than the record has bytes, so no string of a smaller record is too long.
    if (bytes.length > jsonFactory.streamReadConstraints().getMaxStringLength()) {
      return null;
    }

    final Source source = new Source(bytes);
    final List<InputRow> rows = new ArrayList<>(1);
    try (final JsonParser parser = jsonFactory.createParser(bytes)) {
      while (parser.nextToken() == JsonToken.START_OBJECT) {
        final long start = rows.isEmpty() ? 0 : parser.currentTokenLocation().getByteOffset();
        if (start < 0) {
          // The text is not UTF-8, so the position of the object is unknown.
          return fallBackToTreeReader();
        }
        if ((rows.size() + 1L) * positions.size() > (long) MAX_VALUES_PER_BYTE * bytes.length) {
          return fallBackToTreeReader();
        }
        rows.add(MapInputRowParser.parse(schema, parseObject(parser, source, (int) start)));
        if (firstObjectOnly) {
          break;
        }
      }
      if (rows.isEmpty() || !(firstObjectOnly || parser.currentToken() == null)) {
        return fallBackToTreeReader();
      }
      credit = Math.min(MAX_CREDIT, credit + 1);
      return rows;
    }
    catch (IOException | RuntimeException e) {
      return fallBackToTreeReader();
    }
  }

  private static byte[] readBytes(final InputEntity entity) throws IOException
  {
    try (final InputStream in = entity.open()) {
      // For the in-memory entities of streaming ingestion, available() is the exact length.
      final byte[] bytes = in.readNBytes(in.available());
      final byte[] next = in.readNBytes(1);
      return next.length == 0 ? bytes : Bytes.concat(bytes, next, in.readAllBytes());
    }
  }

  @Nullable
  private List<InputRow> fallBackToTreeReader()
  {
    credit -= TREE_READ_COST;
    return null;
  }

  /**
   * Decides whether to try this parser for the next record.
   * It saves no time if many records must be read as a tree as well,
   * for example because a transform lists the fields of every row, or because the records are malformed.
   * When that happens, the tree reader alone reads the next records, and then this parser gets another chance.
   *
   * The credit can be far below zero here,
   * because it is possible that many records are parsed before something asks for their trees.
   * The parser then stays off for longer.
   */
  private boolean startNextRecord()
  {
    if (numRecordsToSkip == 0 && credit <= 0) {
      numRecordsToSkip = (long) RECORDS_TO_SKIP_PER_CREDIT * (MAX_CREDIT - credit);
      credit = MAX_CREDIT;
    }
    if (numRecordsToSkip > 0) {
      numRecordsToSkip--;
      return false;
    }
    return true;
  }

  private Event parseObject(final JsonParser parser, final Source source, final int start) throws IOException
  {
    final Object[] values = new Object[positions.size()];
    for (String field = parser.nextFieldName(); field != null; field = parser.nextFieldName()) {
      parser.nextToken();
      final Integer position = positions.get(field);
      if (position == null) {
        parser.skipChildren();
      } else if (parser.currentToken() == JsonToken.VALUE_STRING) {
        // Event.get() does the rest of the conversion, because not every column is read.
        values[position] = parser.getText();
      } else {
        values[position] = parseValue(parser);
      }
    }
    checkToken(parser, JsonToken.END_OBJECT);
    return new Event(values, source, start);
  }

  /**
   * Converts the current value like {@link JSONFlattenerMaker#convertJsonNode} converts the node of that value.
   */
  @Nullable
  private Object parseValue(final JsonParser parser) throws IOException
  {
    switch (parser.currentToken()) {
      case VALUE_STRING:
        return JSONFlattenerMaker.charsetFix(parser.getText(), encoder);
      case VALUE_NUMBER_INT:
        if (parser.getNumberType() == JsonParser.NumberType.BIG_INTEGER) {
          return parser.getBigIntegerValue().doubleValue();
        }
        return parser.getLongValue();
      case VALUE_NUMBER_FLOAT:
        return parser.getDoubleValue();
      case VALUE_TRUE:
        return true;
      case VALUE_FALSE:
        return false;
      case VALUE_NULL:
        return null;
      case START_ARRAY:
        final List<Object> list = new ArrayList<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
          list.add(parseValue(parser));
        }
        return list;
      case START_OBJECT:
        final Map<String, Object> map = new LinkedHashMap<>();
        for (String field = parser.nextFieldName(); field != null; field = parser.nextFieldName()) {
          parser.nextToken();
          map.put(field, parseValue(parser));
        }
        checkToken(parser, JsonToken.END_OBJECT);
        return map;
      default:
        throw DruidException.defensive("Unexpected token[%s]", parser.currentToken());
    }
  }

  private static void checkToken(final JsonParser parser, final JsonToken expected)
  {
    if (parser.currentToken() != expected) {
      throw DruidException.defensive("Expected token[%s], got[%s]", expected, parser.currentToken());
    }
  }

  /**
   * The bytes of a record. The rows of all its objects share it.
   */
  private static class Source
  {
    private final byte[] bytes;

    /**
     * Whether any of the rows was read as a tree. A record costs credit only once, no matter how many rows it has.
     */
    private boolean readAsTree = false;

    private Source(final byte[] bytes)
    {
      this.bytes = bytes;
    }
  }

  /**
   * Fields of a JSON object. The needed columns are available immediately. Everything else comes from {@link #tree()}.
   */
  private class Event extends AbstractMap<String, Object>
  {
    private final Object[] values;
    private final Source source;
    private final int start;
    @Nullable
    private Map<String, Object> tree;

    /**
     * @param values values of the needed columns
     * @param source record that contains the object
     * @param start  position of the object in the record
     */
    private Event(final Object[] values, final Source source, final int start)
    {
      this.values = values;
      this.source = source;
      this.start = start;
    }

    /**
     * The same map that the tree readers create for this object.
     */
    private Map<String, Object> tree()
    {
      if (tree == null) {
        if (!source.readAsTree) {
          source.readAsTree = true;
          credit -= TREE_READ_COST;
        }
        try (final JsonParser parser = jsonFactory.createParser(source.bytes, start, source.bytes.length - start)) {
          tree = flattener.flatten(mapper.readValue(parser, JsonNode.class));
        }
        catch (IOException e) {
          throw DruidException.defensive(e, "Cannot read the JSON object at position[%d] again", start);
        }
      }
      return tree;
    }

    @Override
    public Object get(final Object key)
    {
      final Integer position = positions.get(key);
      if (position == null) {
        return tree().get(key);
      }
      final Object value = values[position];
      return value instanceof String string ? JSONFlattenerMaker.charsetFix(string, encoder) : value;
    }

    @Override
    public boolean containsKey(final Object key)
    {
      return tree().containsKey(key);
    }

    @Override
    public int size()
    {
      return tree().size();
    }

    @Override
    public Set<String> keySet()
    {
      return tree().keySet();
    }

    @Override
    public Collection<Object> values()
    {
      return tree().values();
    }

    @Override
    public Set<Entry<String, Object>> entrySet()
    {
      return tree().entrySet();
    }
  }
}
