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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.allocation.ArenaMemoryAllocatorFactory;
import org.apache.druid.frame.allocation.MemoryAllocatorFactory;
import org.apache.druid.frame.channel.ByteTracker;
import org.apache.druid.frame.file.FrameFileWriter;
import org.apache.druid.frame.write.FrameWriter;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.frame.write.FrameWriters;
import org.apache.druid.frame.write.InvalidFieldException;
import org.apache.druid.frame.write.InvalidNullByteException;
import org.apache.druid.frame.write.UnsupportedColumnTypeException;
import org.apache.druid.query.rowsandcols.serde.WireTransferableContext;
import org.apache.druid.segment.RowAdapter;
import org.apache.druid.segment.RowBasedColumnSelectorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.serde.ComplexMetricSerde;
import org.apache.druid.segment.serde.ComplexMetrics;
import org.apache.druid.sql.calcite.planner.Calcites;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

/**
 * Writer for {@link ResultFormat#FRAMES}.
 * <p>
 * The response starts with a version byte, {@link #FORMAT_VERSION}, and a 4-byte big-endian length.
 * Then come a UTF-8 JSON header of that length, and a frame file as {@link FrameFileWriter} writes it.
 * The version comes first so that a later version can change everything after it.
 * The header has {@code frameType} and {@code columns}.
 * Columns are objects with the {@code name}, Druid {@code type}, and SQL {@code sqlType} of each column.
 * Arrays also have the SQL type of their elements, {@code elementSqlType}.
 * Column names can repeat, as in other result formats, so readers must find columns by position.
 * The frame file ends with a footer, which is missing if the query fails after the response starts.
 * Nothing is written until the first frame is complete, so a query that fails before that returns a regular error.
 * <p>
 * Values must not be converted to text before reaching this writer; see {@link ResultFormat#isTyped()}.
 */
public class FramesWriter implements ResultFormat.Writer
{
  public static final byte FORMAT_VERSION = 1;
  public static final FrameType DEFAULT_FRAME_TYPE = FrameType.ROW_BASED_V2;
  public static final List<FrameType> SUPPORTED_FRAME_TYPES = ImmutableList.of(FrameType.ROW_BASED_V2);

  /**
   * Size of each frame.
   * Same as the default frame size of the multi-stage query engine.
   */
  static final int FRAME_SIZE = 1_000_000;

  /**
   * Largest frame, used for rows that do not fit in a frame of {@link #FRAME_SIZE}.
   */
  static final int MAX_FRAME_SIZE = 64 * 1024 * 1024;

  /**
   * Frames are always written with {@link FrameFileWriter#MARKER_FRAME}, which needs neither a mapper nor a
   * deserializer.
   */
  private static final WireTransferableContext WIRE_TRANSFERABLE_CONTEXT = new WireTransferableContext(null, null, true);

  private final OutputStream outputStream;
  private final ObjectMapper jsonMapper;
  private final FrameType frameType;
  private final int initialFrameSize;
  private final int maxFrameSize;
  private final IntFunction<MemoryAllocatorFactory> allocatorFactoryMaker;

  /**
   * Signature of the frames.
   * Its column names are positional, because frame writers find columns by name, and SQL names are not safe for that:
   * they can repeat, and {@link RowBasedColumnSelectorFactory} reads any column named {@code __time} as a non-null
   * timestamp.
   * The header has the SQL names.
   */
  @Nullable
  private RowSignature signature;
  @Nullable
  private List<String> columnNames;
  @Nullable
  private ComplexMetricSerde[] complexSerdes;
  @Nullable
  private RowBasedColumnSelectorFactory<Object[]> columnSelectorFactory;
  /**
   * Version, length and JSON header, to be written before the first frame.
   */
  @Nullable
  private byte[] headerBytes;
  private boolean responseStarted;
  /**
   * Writer for the frame file, or null if the response has not started.
   */
  @Nullable
  private FrameFileWriter frameFileWriter;
  /**
   * Writer for the current frame, or null if the next row starts a new frame.
   */
  @Nullable
  private FrameWriter frameWriter;
  private int frameSize;

  @Nullable
  private Object[] currentRow;
  private int currentField;
  private boolean finished;

  public FramesWriter(final OutputStream outputStream, final ObjectMapper jsonMapper, final FrameType frameType)
  {
    this(outputStream, jsonMapper, frameType, FRAME_SIZE, MAX_FRAME_SIZE, ArenaMemoryAllocatorFactory::new);
  }

  @VisibleForTesting
  FramesWriter(
      final OutputStream outputStream,
      final ObjectMapper jsonMapper,
      final FrameType frameType,
      final int initialFrameSize,
      final int maxFrameSize,
      final IntFunction<MemoryAllocatorFactory> allocatorFactoryMaker
  )
  {
    if (!SUPPORTED_FRAME_TYPES.contains(frameType)) {
      throw DruidException.defensive("Unsupported frameType[%s]", frameType);
    }

    this.outputStream = outputStream;
    this.jsonMapper = jsonMapper;
    this.frameType = frameType;
    this.initialFrameSize = initialFrameSize;
    this.maxFrameSize = maxFrameSize;
    this.allocatorFactoryMaker = allocatorFactoryMaker;
    this.frameSize = initialFrameSize;
  }

  @Override
  public void writeResponseStart()
  {
    // Nothing to write until the header.
  }

  @Override
  public void writeHeader(
      final RelDataType rowType,
      final boolean includeTypes,
      final boolean includeSqlTypes
  ) throws IOException
  {
    final List<ColumnType> columnTypes = new ArrayList<>(rowType.getFieldCount());
    for (final RelDataTypeField field : rowType.getFieldList()) {
      final ColumnType columnType = Calcites.getColumnTypeForRelDataType(field.getType());
      if (field.getType().getSqlTypeName() == SqlTypeName.ARRAY && columnType != null && !columnType.isArray()) {
        // Druid turns the elements into strings in this mode, so the array cannot be returned as declared.
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.UNSUPPORTED)
                            .build(
                                "Column[%s] is an array, which resultFormat[%s] does not support when"
                                + " druid.expressions.processArraysAsMultiValueStrings is true",
                                field.getName(),
                                ResultFormat.FRAMES
                            );
      }
      columnTypes.add(columnType);
    }

    start(rowType.getFieldNames(), columnTypes, rowType);
  }

  @Override
  public void writeHeaderFromRowSignature(final RowSignature rowSignature, final boolean includeTypes)
      throws IOException
  {
    final List<ColumnType> columnTypes = new ArrayList<>(rowSignature.size());
    for (int i = 0; i < rowSignature.size(); i++) {
      columnTypes.add(rowSignature.getColumnType(i).orElse(null));
    }

    start(rowSignature.getColumnNames(), columnTypes, null);
  }

  @Override
  public void writeRowStart()
  {
    if (currentRow == null) {
      throw DruidException.defensive("Header must be written before rows");
    }

    currentField = 0;
  }

  @Override
  public void writeRowField(final String name, @Nullable final Object value)
  {
    currentRow[currentField] = normalize(currentField, value);
    currentField++;
  }

  @Override
  public void writeRowEnd() throws IOException
  {
    if (currentField != currentRow.length) {
      throw DruidException.defensive("Expected [%d] fields, got [%d]", currentRow.length, currentField);
    }

    if (frameWriter == null) {
      frameWriter = newFrameWriter();
    }

    while (!addRow()) {
      if (frameWriter.getNumRows() > 0) {
        // The frame is full: write it, and add the row to a new frame.
        writeFrame();
        frameWriter = newFrameWriter();
      } else if (frameSize < maxFrameSize) {
        // The row does not fit in an empty frame: retry with a larger one.
        frameSize = (int) Math.min(maxFrameSize, frameSize * 2L);
        frameWriter.close();
        frameWriter = newFrameWriter();
      } else {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.CAPACITY_EXCEEDED)
                            .build(
                                "Row is larger than the maximum frame size of [%,d] bytes for resultFormat[%s]",
                                maxFrameSize,
                                ResultFormat.FRAMES
                            );
      }
    }
  }

  @Override
  public void writeResponseEnd() throws IOException
  {
    if (headerBytes == null) {
      throw DruidException.defensive("Header must be written before the end of the response");
    }

    if (frameWriter != null && frameWriter.getNumRows() > 0) {
      writeFrame();
    }

    // Starts the response if there are no rows.
    startResponse();

    // Closing the frame file writes its footer, which marks the response as complete.
    frameFileWriter.close();
    finished = true;
  }

  @Override
  public boolean isResponseStarted()
  {
    return responseStarted;
  }

  @Override
  public void close() throws IOException
  {
    if (frameWriter != null) {
      frameWriter.close();
      frameWriter = null;
    }

    if (frameFileWriter != null && !finished) {
      // Leave out the footer, so readers can tell that the response is incomplete.
      frameFileWriter.abort();
    } else if (frameFileWriter == null) {
      outputStream.close();
    }
  }

  private void start(
      final List<String> columnNames,
      final List<ColumnType> columnTypes,
      @Nullable final RelDataType sqlRowType
  ) throws IOException
  {
    if (this.signature != null) {
      throw DruidException.defensive("Header already written");
    }

    final RowSignature.Builder signatureBuilder = RowSignature.builder();
    for (int i = 0; i < columnNames.size(); i++) {
      signatureBuilder.add("c" + i, columnTypes.get(i));
    }
    final RowSignature signature = signatureBuilder.build();
    this.signature = signature;
    this.columnNames = columnNames;
    this.complexSerdes = new ComplexMetricSerde[signature.size()];

    final List<Map<String, Object>> columns = new ArrayList<>(signature.size());
    for (int i = 0; i < signature.size(); i++) {
      final String columnName = columnNames.get(i);
      final ColumnType columnType = columnTypes.get(i);
      complexSerdes[i] = getComplexSerde(columnName, columnType);

      final Map<String, Object> column = new LinkedHashMap<>();
      column.put("name", columnName);
      column.put("type", columnType == null ? null : columnType.asTypeString());
      if (sqlRowType != null) {
        final RelDataType sqlType = sqlRowType.getFieldList().get(i).getType();
        column.put("sqlType", sqlType.getSqlTypeName().getName());
        if (sqlType.getSqlTypeName() == SqlTypeName.ARRAY) {
          column.put("elementSqlType", sqlType.getComponentType().getSqlTypeName().getName());
        }
      }
      columns.add(column);
    }

    this.currentRow = new Object[signature.size()];
    final RowAdapter<Object[]> rowAdapter = columnName -> {
      final int columnNumber = signature.indexOf(columnName);
      return row -> columnNumber < 0 ? null : row[columnNumber];
    };
    this.columnSelectorFactory = RowBasedColumnSelectorFactory.create(
        rowAdapter,
        () -> currentRow,
        signature,
        false
    );

    // Create the first frame writer before writing anything, so unsupported column types fail the query before the
    // response starts.
    this.frameWriter = newFrameWriter();

    final Map<String, Object> header = new LinkedHashMap<>();
    header.put("frameType", frameType);
    header.put("columns", columns);
    final byte[] jsonBytes = jsonMapper.writeValueAsBytes(header);
    this.headerBytes = ByteBuffer.allocate(Byte.BYTES + Integer.BYTES + jsonBytes.length)
                                 .put(FORMAT_VERSION)
                                 .putInt(jsonBytes.length)
                                 .put(jsonBytes)
                                 .array();
  }

  /**
   * Writes the header and opens the frame file, if that has not happened yet.
   */
  private void startResponse() throws IOException
  {
    if (frameFileWriter == null) {
      responseStarted = true;
      outputStream.write(headerBytes);
      frameFileWriter = FrameFileWriter.open(
          Channels.newChannel(outputStream),
          null,
          ByteTracker.unboundedTracker(),
          WIRE_TRANSFERABLE_CONTEXT
      );
    }
  }

  /**
   * Adds the current row to the current frame, and returns whether it fits.
   */
  private boolean addRow()
  {
    try {
      return frameWriter.addSelection();
    }
    catch (InvalidNullByteException e) {
      throw InvalidInput.exception(
          e,
          "Column[%s] has a string with a NUL character (U+0000), which resultFormat[%s] cannot store. Remove the"
          + " character in the query, or use another resultFormat.",
          getSqlColumnName(e.getColumn()),
          ResultFormat.FRAMES
      );
    }
    catch (InvalidFieldException e) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(
                              e,
                              "Cannot write column[%s] in resultFormat[%s]: %s",
                              getSqlColumnName(e.getColumn()),
                              ResultFormat.FRAMES,
                              e.getErrorMsg()
                          );
    }
  }

  /**
   * Returns the SQL name of a column of {@link #signature}.
   */
  private String getSqlColumnName(final String frameColumnName)
  {
    return columnNames.get(signature.indexOf(frameColumnName));
  }

  private FrameWriter newFrameWriter()
  {
    final FrameWriterFactory frameWriterFactory = FrameWriters.makeFrameWriterFactory(
        frameType,
        allocatorFactoryMaker.apply(frameSize),
        signature,
        Collections.emptyList(),
        false
    );

    try {
      return frameWriterFactory.newFrameWriter(columnSelectorFactory);
    }
    catch (UnsupportedColumnTypeException e) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              e,
                              "Column[%s] has type[%s], which resultFormat[%s] does not support",
                              getSqlColumnName(e.getColumnName()),
                              e.getColumnType(),
                              ResultFormat.FRAMES
                          );
    }
  }

  /**
   * Writes the current frame.
   * Does not create the next one, since creating a frame writer allocates its whole arena.
   */
  private void writeFrame() throws IOException
  {
    startResponse();
    final Frame frame = Frame.wrap(frameWriter.toByteArray());
    frameFileWriter.write(frame.asRAC(), FrameFileWriter.NO_PARTITION);
    frameWriter.close();
    frameWriter = null;
    // Keep an enlarged frame while rows need it, rather than growing it again for each row.
    if (frame.numBytes() / frame.numRows() <= initialFrameSize) {
      frameSize = initialFrameSize;
    }
  }

  /**
   * Returns the serde of a complex column, or null if the column is not complex.
   */
  @Nullable
  private static ComplexMetricSerde getComplexSerde(final String columnName, @Nullable final ColumnType columnType)
  {
    if (columnType == null || columnType.getType() != ValueType.COMPLEX) {
      return null;
    }

    final ComplexMetricSerde serde =
        columnType.getComplexTypeName() == null ? null : ComplexMetrics.getSerdeForType(columnType.getComplexTypeName());
    if (serde == null) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "Column[%s] has type[%s], which resultFormat[%s] does not support",
                              columnName,
                              columnType.asTypeString(),
                              ResultFormat.FRAMES
                          );
    }

    return serde;
  }

  /**
   * Converts a value to the form the frame writer expects for its column.
   */
  @Nullable
  private Object normalize(final int columnNumber, @Nullable final Object value)
  {
    if (value == null) {
      return null;
    }

    final ColumnType columnType = signature.getColumnType(columnNumber).orElse(null);
    if (columnType == null) {
      return value;
    }

    switch (columnType.getType()) {
      case LONG:
        if (value instanceof Boolean) {
          return (Boolean) value ? 1L : 0L;
        }
        return checkNumber(columnNumber, columnType, value);
      case FLOAT:
      case DOUBLE:
        return checkNumber(columnNumber, columnType, value);
      case ARRAY:
        if (value instanceof List) {
          return ((List<?>) value).toArray();
        }
        return value;
      case COMPLEX:
        return restoreComplexValue(columnNumber, columnType, value);
      default:
        return value;
    }
  }

  /**
   * Returns a complex value as an object of its type.
   * Values that were not aggregated, such as from scan queries, reach the Broker in the form that Jackson gave them.
   */
  @Nullable
  private Object restoreComplexValue(final int columnNumber, final ColumnType columnType, final Object value)
  {
    final ComplexMetricSerde serde = complexSerdes[columnNumber];
    Object restored = null;
    Exception cause = null;
    try {
      restored = serde.fromTransferredValue(value);
    }
    catch (Exception e) {
      cause = e;
    }

    // Some types restore an empty value as null.
    final boolean isRestored =
        cause == null && (restored == null || serde.getObjectStrategy().getClazz().isInstance(restored));
    if (!isRestored) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              cause,
                              "Column[%s] of type[%s] has a value of class[%s], which resultFormat[%s] cannot write."
                              + " This happens when a function returns an estimate rather than a sketch, when sketches"
                              + " are finalized, such as by sqlFinalizeOuterSketches, or when the native engine"
                              + " returns a complex column whose type cannot be restored from JSON.",
                              columnNames.get(columnNumber),
                              columnType.asTypeString(),
                              value.getClass().getName(),
                              ResultFormat.FRAMES
                          );
    }
    return restored;
  }

  /**
   * Returns a value of a numeric column.
   * Throws if it is not a number, because frame writers would silently store it as null.
   */
  private Object checkNumber(final int columnNumber, final ColumnType columnType, final Object value)
  {
    if (value instanceof Number) {
      return value;
    }

    throw DruidException.forPersona(DruidException.Persona.USER)
                        .ofCategory(DruidException.Category.UNSUPPORTED)
                        .build(
                            "Column[%s] of type[%s] has a value of class[%s], which resultFormat[%s] cannot write."
                            + " This happens when aggregations are not finalized, such as by finalizeAggregations.",
                            columnNames.get(columnNumber),
                            columnType.asTypeString(),
                            value.getClass().getName(),
                            ResultFormat.FRAMES
                        );
  }
}
