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

package org.apache.druid.indexing.seekablestream;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexing.common.task.FilteringCloseableInputRowIterator;
import org.apache.druid.indexing.common.task.InputRowFilter;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.segment.incremental.InputRowFilterResult;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.apache.druid.segment.transform.BaseTransformSpec;
import org.apache.druid.segment.transform.BaseTransformer;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Abstraction for parsing stream data which internally uses {@link org.apache.druid.data.input.InputEntityReader}.
 */
class StreamChunkReader<RecordType extends ByteEntity>
{
  private final SettableByteEntityReader<RecordType> byteEntityReader;
  private final InputRowFilter rowFilter;
  private final RowIngestionMeters rowIngestionMeters;
  private final ParseExceptionHandler parseExceptionHandler;

  /**
   * Either parser or inputFormat shouldn't be null.
   */
  StreamChunkReader(
      InputFormat inputFormat,
      InputRowSchema inputRowSchema,
      BaseTransformSpec transformSpec,
      File indexingTmpDir,
      InputRowFilter rowFilter,
      RowIngestionMeters rowIngestionMeters,
      ParseExceptionHandler parseExceptionHandler
  )
  {
    InvalidInput.notNull(inputFormat, "inputFormat");
    // Pass the ingestion dimensions spec so generated columns honor explicit dimensions and exclusions.
    final BaseTransformer transformer = transformSpec.toTransformer(inputRowSchema.getDimensionsSpec());
    this.byteEntityReader = new SettableByteEntityReader<>(
        inputFormat,
        inputRowSchema,
        transformer,
        indexingTmpDir
    );
    this.rowFilter = transformer.hasFilter() ? withTransformFilter(transformer, rowFilter) : rowFilter;
    this.rowIngestionMeters = rowIngestionMeters;
    this.parseExceptionHandler = parseExceptionHandler;
  }

  @VisibleForTesting
  StreamChunkReader(
      SettableByteEntityReader<RecordType> byteEntityReader,
      InputRowFilter rowFilter,
      RowIngestionMeters rowIngestionMeters,
      ParseExceptionHandler parseExceptionHandler
  )
  {
    this.byteEntityReader = InvalidInput.notNull(byteEntityReader, "byteEntityReader");
    this.rowFilter = rowFilter;
    this.rowIngestionMeters = rowIngestionMeters;
    this.parseExceptionHandler = parseExceptionHandler;
  }

  private static InputRowFilter withTransformFilter(final BaseTransformer transformer, final InputRowFilter rowFilter)
  {
    final InputRowFilter transformFilter = row ->
        transformer.rowMatchesFilter(row) ? InputRowFilterResult.ACCEPTED : InputRowFilterResult.CUSTOM_FILTER;
    return transformFilter.and(rowFilter);
  }

  List<InputRow> parse(@Nullable List<RecordType> streamChunk, boolean isEndOfShard) throws IOException
  {
    return parse(streamChunk, isEndOfShard, false);
  }

  /**
   * Parses a stream chunk into input rows.
   *
   * @param streamChunk the raw records read from the stream
   * @param isEndOfShard whether this record marks the end of a shard (Kinesis only)
   * @param isFiltered   whether this record was dropped by pre-ingestion filtering (for example, Kafka header-based
   *                     filtering) before parsing. When {@code true}, the record's payload bytes are still counted
   *                     towards input bytes (they were read from the stream), the record is tracked under the
   *                     dedicated {@link RowIngestionMeters#FILTERED} meter, and parsing is skipped entirely — avoiding
   *                     the parse cost is the point of pre-ingestion filtering. The record still flows through so that
   *                     stream offsets advance.
   */
  List<InputRow> parse(@Nullable List<RecordType> streamChunk, boolean isEndOfShard, boolean isFiltered)
      throws IOException
  {
    return parse(streamChunk, isEndOfShard, isFiltered, null);
  }

  /**
   * Same as {@link #parse(List, boolean, boolean)},
   * but takes the rows from another reader's {@link #readAhead}, unless they are null.
   */
  List<InputRow> parse(
      @Nullable final List<RecordType> streamChunk,
      final boolean isEndOfShard,
      final boolean isFiltered,
      @Nullable final List<List<InputRow>> rowsReadAhead
  ) throws IOException
  {
    if (isFiltered) {
      if (streamChunk != null) {
        for (RecordType valueBytes : streamChunk) {
          rowIngestionMeters.incrementProcessedBytes(valueBytes.getBuffer().remaining());
        }
      }
      rowIngestionMeters.incrementFiltered();
      return Collections.emptyList();
    }
    if (streamChunk == null || streamChunk.isEmpty()) {
      if (!isEndOfShard) {
        // We do not count end of shard record as thrown away event since this is a record created by Druid
        // Note that this only applies to Kinesis
        rowIngestionMeters.incrementThrownAway(InputRowFilterResult.NULL_OR_EMPTY_RECORD);
      }
      return Collections.emptyList();
    } else {
      final List<InputRow> rows = new ArrayList<>();
      for (int i = 0; i < streamChunk.size(); i++) {
        final RecordType valueBytes = streamChunk.get(i);
        rowIngestionMeters.incrementProcessedBytes(valueBytes.getBuffer().remaining());
        try (FilteringCloseableInputRowIterator rowIterator = new FilteringCloseableInputRowIterator(
            rowsReadAhead == null
            ? read(valueBytes)
            : CloseableIterators.withEmptyBaggage(rowsReadAhead.get(i).iterator()),
            rowFilter,
            rowIngestionMeters,
            parseExceptionHandler
        )) {
          rowIterator.forEachRemaining(rows::add);
        }
        catch (ParseException pe) {
          parseExceptionHandler.handle(pe);
        }
      }
      return rows;
    }
  }

  private CloseableIterator<InputRow> read(final RecordType valueBytes) throws IOException
  {
    byteEntityReader.setEntity(valueBytes);
    return byteEntityReader.read();
  }

  /**
   * Reads the rows of a stream chunk, one list per entity, without filtering or counting anything.
   * Returns null if that fails for any reason.
   * The caller then has to parse the chunk with {@link #parse(List, boolean, boolean)}, which handles the failure.
   */
  @Nullable
  List<List<InputRow>> readAhead(final List<RecordType> streamChunk)
  {
    final List<List<InputRow>> rowsOfEntities = new ArrayList<>(streamChunk.size());
    for (final RecordType valueBytes : streamChunk) {
      final List<InputRow> rows = new ArrayList<>(1);
      try (CloseableIterator<InputRow> iterator = read(valueBytes)) {
        iterator.forEachRemaining(rows::add);
      }
      catch (Throwable t) {
        return null;
      }
      rowsOfEntities.add(rows);
    }
    return rowsOfEntities;
  }
}
