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

import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.indexing.seekablestream.common.OrderedPartitionableRecord;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.segment.transform.BaseTransformSpec;
import org.apache.druid.segment.transform.ExpressionTransform;
import org.apache.druid.segment.transform.ScanTransformSpec;
import org.apache.druid.segment.transform.TransformSpec;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * Lets the threads of a {@link HelperThreadPool} work ahead of the run thread of a {@link SeekableStreamIndexTaskRunner}.
 * They poll the next batch of records, and read the rows of the records that the run thread gets to next.
 * <p>
 * All methods must be called by the run thread, which takes the rows in record order.
 * The helpers have no other effect:
 * the run thread filters the rows, updates the meters and handles parse exceptions.
 * If a helper cannot read a record, the run thread parses that record itself.
 * If all helpers are busy, the run thread also polls and reads the rows itself.
 */
class StreamReadAhead<PartitionIdType, SequenceOffsetType, RecordType extends ByteEntity> implements Closeable
{
  /**
   * Helpers read chunks of up to this many records.
   * If a poll returns only one chunk, the run thread parses it, so slow streams do not use helpers.
   */
  static final int MAX_CHUNK_RECORDS = 100;

  /**
   * A chunk with more bytes, which is always a single record, is not read ahead.
   * This and {@link #MAX_CHUNK_ROWS} limit the memory for rows that are read ahead,
   * since the number of chunks that the run thread did not get to yet is at most one more than there are helpers.
   */
  static final int MAX_CHUNK_BYTES = 1_000_000;

  /**
   * A helper stops reading a chunk after the record that reaches this number of rows.
   */
  static final int MAX_CHUNK_ROWS = 5_000;

  private final StreamChunkReader<RecordType> reader;
  private final IntFunction<List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>>> pollAhead;

  /**
   * Null if there are no helpers.
   */
  @Nullable
  private final HelperThreadPool helpers;
  private final Deque<StreamChunkReader<RecordType>> idleReaders = new ArrayDeque<>();

  /**
   * The chunks of the current batch, starting with the one that the run thread is at, and then of {@link #nextBatch}.
   */
  private final Deque<Chunk> chunks = new ArrayDeque<>();

  /**
   * The last poll ahead, null after its result was moved to {@link #nextBatch}.
   */
  @Nullable
  private HelperThreadPool.Task<List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>>> poll;
  private volatile boolean isPollSuccessful;
  private volatile boolean isClosed;

  /**
   * The result of the last poll, empty if {@link #getRecords} returned it already.
   */
  private List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> nextBatch = List.of();

  /**
   * @param reader       parses records on the run thread
   * @param helpers      null to do everything on the run thread, required if not {@link #isSupported}
   * @param createReader creates the readers for the helpers
   * @param pollAhead    polls the records that are available without waiting,
   *                     gets the number of records in the last batch
   */
  StreamReadAhead(
      final StreamChunkReader<RecordType> reader,
      @Nullable final HelperThreadPool helpers,
      final Supplier<StreamChunkReader<RecordType>> createReader,
      final IntFunction<List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>>> pollAhead
  )
  {
    this.reader = reader;
    this.pollAhead = pollAhead;
    if (helpers == null || helpers.getNumThreads() == 0) {
      this.helpers = null;
    } else {
      this.helpers = helpers;
      // One more reader than there are helpers, for the chunk that the run thread is at.
      for (int i = 0; i <= helpers.getNumThreads(); i++) {
        idleReaders.add(createReader.get());
      }
    }
  }

  /**
   * Returns false if the input format or a transform may not support several readers at the same time.
   */
  static boolean isSupported(final InputFormat inputFormat, final BaseTransformSpec transformSpec)
  {
    final boolean isTransformSupported;
    if (transformSpec instanceof TransformSpec) {
      isTransformSupported = ((TransformSpec) transformSpec).getTransforms()
                                                            .stream()
                                                            .allMatch(ExpressionTransform.class::isInstance);
    } else {
      isTransformSupported = transformSpec instanceof ScanTransformSpec;
    }
    return isTransformSupported && inputFormat.supportsConcurrentReaders();
  }

  /**
   * Returns the batch that was polled ahead, or the result of {@code getRecords} if there is none.
   * If polling ahead failed, throws the exception.
   */
  List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> getRecords(
      final Callable<List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>>> getRecords
  ) throws Exception
  {
    if (helpers == null) {
      return getRecords.call();
    }

    if (poll != null) {
      takePolledBatch();
    }
    if (nextBatch.isEmpty()) {
      nextBatch = getRecords.call();
      addChunks(nextBatch);
    }
    final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> batch = nextBatch;
    nextBatch = List.of();

    // Chunks of the previous batch are left if the run thread skipped its last records.
    while (!chunks.isEmpty() && chunks.element().batch != batch) {
      removeFirstChunk();
    }

    if (batch.size() > MAX_CHUNK_RECORDS) {
      isPollSuccessful = false;
      poll = helpers.submit(() -> {
        final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> records =
            pollAhead.apply(batch.size());
        isPollSuccessful = true;
        return records;
      });
    }
    readChunksAhead();
    return batch;
  }

  /**
   * Must be called before the run thread uses the record supplier, unless it does so in {@link #getRecords}.
   * Only one thread at a time can use the record supplier.
   */
  void awaitPoll() throws InterruptedException
  {
    if (poll != null) {
      try {
        poll.get();
      }
      catch (InterruptedException e) {
        throw e;
      }
      catch (Exception e) {
        // The run thread may be about to stop reading the partition that caused this.
        // If the problem remains, the next poll fails too.
        poll = null;
      }
    }
  }

  /**
   * Same as {@link StreamChunkReader#parse(List, boolean, boolean)}, for a record that {@link #getRecords} returned.
   * The run thread can skip records, but must keep their order.
   * It must be done with the returned rows before it calls this method again.
   */
  @SuppressWarnings("unchecked")
  List<InputRow> parse(
      final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record,
      final boolean isEndOfShard
  ) throws Exception
  {
    return reader.parse(
        (List<RecordType>) record.getData(),
        isEndOfShard,
        record.isFiltered(),
        helpers == null ? null : getRowsReadAhead(record)
    );
  }

  /**
   * Stops the helpers and waits for them. Drops everything that was read ahead.
   */
  @Override
  public void close()
  {
    isClosed = true;
    if (poll != null) {
      poll.cancel();
    }
    chunks.forEach(Chunk::cancel);
  }

  @Nullable
  private List<List<InputRow>> getRowsReadAhead(
      final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record
  ) throws Exception
  {
    while (!chunks.element().moveTo(record)) {
      removeFirstChunk();
      readChunksAhead();
    }
    return chunks.element().getRows();
  }

  private void readChunksAhead() throws Exception
  {
    if (poll != null && isPollSuccessful) {
      takePolledBatch();
    }
    boolean isFirst = true;
    for (final Chunk chunk : chunks) {
      if (idleReaders.isEmpty()) {
        break;
      }
      // The run thread parses the first chunk now, if it was not read ahead.
      if (!isFirst && chunk.rows == null && chunk.bytes <= MAX_CHUNK_BYTES) {
        chunk.readAhead(idleReaders.remove());
      }
      isFirst = false;
    }
  }

  private void takePolledBatch() throws Exception
  {
    nextBatch = poll.get();
    poll = null;
    addChunks(nextBatch);
  }

  private void addChunks(
      final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> batch
  )
  {
    int start = 0;
    long bytes = 0;
    for (int i = 0; i < batch.size(); i++) {
      long recordBytes = 0;
      for (final ByteEntity entity : batch.get(i).getData()) {
        recordBytes += entity.getBuffer().remaining();
      }
      if (i > start && (i - start == MAX_CHUNK_RECORDS || bytes + recordBytes > MAX_CHUNK_BYTES)) {
        chunks.add(new Chunk(batch, batch.subList(start, i), bytes));
        start = i;
        bytes = 0;
      }
      bytes += recordBytes;
    }
    if (!batch.isEmpty()) {
      chunks.add(new Chunk(batch, batch.subList(start, batch.size()), bytes));
    }
  }

  private void removeFirstChunk()
  {
    final Chunk chunk = chunks.remove();
    // The run thread may have skipped the whole chunk, so a helper can still be using its reader.
    chunk.cancel();
    if (chunk.reader != null) {
      idleReaders.add(chunk.reader);
    }
  }

  /**
   * Consecutive records of a batch, which one helper reads.
   */
  private class Chunk
  {
    private final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> batch;
    private final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> records;
    private final long bytes;

    /**
     * Index of the record that the run thread is at.
     */
    private int position = -1;

    /**
     * Rows can use the reader when they are evaluated, so it belongs to this chunk until the chunk is removed.
     */
    @Nullable
    private StreamChunkReader<RecordType> reader;

    /**
     * Rows of each record and entity. Null for a record that has to be parsed by the run thread.
     * Shorter than {@link #records} if the helper stopped early.
     */
    @Nullable
    private HelperThreadPool.Task<List<List<List<InputRow>>>> rows;

    private Chunk(
        final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> batch,
        final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> records,
        final long bytes
    )
    {
      this.batch = batch;
      this.records = records;
      this.bytes = bytes;
    }

    /**
     * Returns false if the record is not in the rest of this chunk.
     */
    private boolean moveTo(
        final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record
    )
    {
      do {
        position++;
      } while (position < records.size() && records.get(position) != record);
      return position < records.size();
    }

    private void readAhead(final StreamChunkReader<RecordType> idleReader)
    {
      reader = idleReader;
      rows = helpers.submit(this::readRows);
    }

    /**
     * After this, no helper reads this chunk any more.
     */
    private void cancel()
    {
      if (rows != null) {
        rows.cancel();
      }
    }

    @SuppressWarnings("unchecked")
    private List<List<List<InputRow>>> readRows()
    {
      final List<List<List<InputRow>>> rowsOfRecords = new ArrayList<>(records.size());
      int numRows = 0;
      for (final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record : records) {
        if (numRows >= MAX_CHUNK_ROWS || isClosed) {
          break;
        }
        final List<List<InputRow>> rowsOfRecord =
            record.isFiltered() ? null : reader.readAhead((List<RecordType>) record.getData());
        rowsOfRecords.add(rowsOfRecord);
        if (rowsOfRecord != null) {
          for (final List<InputRow> rowsOfEntity : rowsOfRecord) {
            numRows += rowsOfEntity.size();
          }
        }
      }
      return rowsOfRecords;
    }

    @Nullable
    private List<List<InputRow>> getRows() throws Exception
    {
      if (rows == null) {
        return null;
      }
      final List<List<List<InputRow>>> rowsOfRecords = rows.get();
      return position < rowsOfRecords.size() ? rowsOfRecords.get(position) : null;
    }
  }
}
