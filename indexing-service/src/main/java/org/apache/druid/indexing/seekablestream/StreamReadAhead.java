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

import com.google.errorprone.annotations.concurrent.GuardedBy;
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
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * A ring buffer of polled and parsed batches,
 * which the threads of a {@link HelperThreadPool} fill for the run thread of a {@link SeekableStreamIndexTaskRunner}.
 * <pre>
 *   helper A:    poll into slot 0, hand over, parse slot 0
 *   helper B:                      poll into slot 1, hand over, parse slot 1
 *   helper C:                                        poll into slot 2, ...
 *   run thread:                                      take slot 0, take slot 1, ...
 * </pre>
 * Polls run one after the other, each into the next slot, so the slots are in record order.
 * Parsing runs at the same time, and the run thread takes the slots in order.
 * <p>
 * No helper polls the next batch if the buffer is full, or if the last poll found only a few records.
 * The run thread hands over the next poll when it has freed a slot,
 * and it polls and parses on its own while the buffer is empty.
 * If all helpers are busy, it also fills the slot that it needs.
 * <p>
 * Helpers only poll and parse.
 * The run thread filters the rows, updates the meters and handles parse exceptions.
 * It parses a record itself if a helper could not.
 * <p>
 * All methods that are not private must be called by the run thread.
 */
class StreamReadAhead<PartitionIdType, SequenceOffsetType, RecordType extends ByteEntity> implements Closeable
{
  /**
   * There is no poll ahead after a poll with up to this many records, so slow streams do not use helpers.
   */
  static final int MIN_RECORDS = 100;

  /**
   * There is no further poll ahead while the slots after the current one have this many bytes of records.
   * A helper also stops parsing a slot before the record that exceeds this limit.
   */
  static final int MAX_BYTES = 5_000_000;

  /**
   * A helper stops parsing a slot after the record that reaches this number of rows.
   */
  static final int MAX_ROWS_PER_SLOT = 5_000;

  private final StreamChunkReader<RecordType> reader;
  private final IntFunction<List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>>> pollAhead;

  /**
   * Null if there are no helpers.
   */
  @Nullable
  private final HelperThreadPool helpers;

  /**
   * One slot for each helper, and one for the run thread.
   */
  private final List<Slot> slots = new ArrayList<>();

  /**
   * Number of slots that the run thread is done with. The slot that it reads next is at this index, modulo the size.
   */
  @GuardedBy("this")
  private long readIndex;

  /**
   * Number of polls that were handed over. The next one goes to the slot at this index, modulo the size.
   */
  @GuardedBy("this")
  private long writeIndex;

  /**
   * Whether no poll may be handed over, because the run thread uses the record supplier, or is closing this.
   */
  @GuardedBy("this")
  private boolean isPaused;

  /**
   * This is 0 while a poll that was handed over has not ended, so that there is only one at a time.
   */
  @GuardedBy("this")
  private int numRecordsOfLastPoll;

  /**
   * Bytes of the records in all slots after the current one.
   */
  @GuardedBy("this")
  private long bufferedBytes;

  private volatile boolean isClosed;

  /**
   * The slot with the batch that the run thread is at. Null if the run thread has polled that batch itself.
   */
  @Nullable
  private Slot currentSlot;

  /**
   * @param reader       parses records on the run thread
   * @param helpers      null to do everything on the run thread, required if not {@link #isSupported}
   * @param createReader creates the readers for the slots
   * @param pollAhead    polls the records that are available without waiting,
   *                     gets the number of records of the last poll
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
      for (int i = 0; i <= helpers.getNumThreads(); i++) {
        slots.add(new Slot(createReader.get()));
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
   * Returns the batch in the next slot, or the result of {@code getRecords} if nothing was polled ahead.
   * If polling ahead failed, throws the exception.
   */
  List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> getRecords(
      final Callable<List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>>> getRecords
  ) throws Exception
  {
    if (helpers == null) {
      return getRecords.call();
    }

    releaseCurrentSlot();
    while (takeNextSlot()) {
      if (!currentSlot.records.isEmpty()) {
        return currentSlot.records;
      }
      releaseCurrentSlot();
    }

    // The buffer is empty and no helper is polling, so this thread can use the record supplier.
    final List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> records = getRecords.call();
    synchronized (this) {
      numRecordsOfLastPoll = records.size();
      handOverPoll();
    }
    return records;
  }

  /**
   * Must be called before the run thread uses the record supplier, unless it does so in {@link #getRecords}.
   * Only one thread at a time can use the record supplier. The next {@link #getRecords} resumes polling ahead.
   * This also waits until the last slot is parsed, or fills it if no helper has started to do so.
   */
  void awaitPoll() throws Exception
  {
    final Slot lastSlot;
    synchronized (this) {
      isPaused = true;
      if (readIndex == writeIndex) {
        return;
      }
      // Only the last slot can still be waiting for its poll.
      lastSlot = getSlot(writeIndex - 1);
    }
    lastSlot.task.get();
    // The poll may have failed because of a partition that the run thread is about to stop reading.
    // If the problem remains, the next poll fails too.
    lastSlot.failure = null;
  }

  /**
   * Same as {@link StreamChunkReader#parse(List, boolean, boolean)}, for a record that {@link #getRecords} returned.
   * The run thread can skip records, but must keep their order.
   * It must be done with the returned rows before it calls {@link #getRecords} again.
   */
  @SuppressWarnings("unchecked")
  List<InputRow> parse(
      final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record,
      final boolean isEndOfShard
  ) throws IOException
  {
    return reader.parse(
        (List<RecordType>) record.getData(),
        isEndOfShard,
        record.isFiltered(),
        currentSlot == null ? null : currentSlot.getRows(record)
    );
  }

  /**
   * Stops the helpers and waits for them. Drops everything that was read ahead.
   */
  @Override
  public void close()
  {
    isClosed = true;
    final List<Slot> filledSlots = new ArrayList<>();
    synchronized (this) {
      isPaused = true;
      for (long i = readIndex; i < writeIndex; i++) {
        filledSlots.add(getSlot(i));
      }
    }
    filledSlots.forEach(slot -> slot.task.cancel());
  }

  /**
   * Lets a helper poll into the next slot, if there is a reason to do so and if the slot is free.
   */
  @GuardedBy("this")
  private void handOverPoll()
  {
    if (!isPaused
        && numRecordsOfLastPoll > MIN_RECORDS
        && bufferedBytes < MAX_BYTES
        && writeIndex - readIndex < slots.size()) {
      final int numRecords = numRecordsOfLastPoll;
      numRecordsOfLastPoll = 0;
      final Slot slot = getSlot(writeIndex++);
      slot.task = helpers.submit(() -> slot.fill(numRecords));
    }
  }

  private Slot getSlot(final long index)
  {
    return slots.get((int) (index % slots.size()));
  }

  /**
   * Moves to the next slot, and waits until it is filled. Returns false if nothing was polled ahead.
   */
  private boolean takeNextSlot() throws Exception
  {
    final Slot slot;
    synchronized (this) {
      isPaused = false;
      if (readIndex == writeIndex) {
        return false;
      }
      slot = getSlot(readIndex);
    }
    slot.task.get();
    if (slot.failure != null) {
      throw slot.failure;
    }
    synchronized (this) {
      bufferedBytes -= slot.bytes;
      handOverPoll();
    }
    currentSlot = slot;
    return true;
  }

  private void releaseCurrentSlot()
  {
    if (currentSlot != null) {
      currentSlot.clear();
      currentSlot = null;
      synchronized (this) {
        // The next poll is handed over by takeNextSlot, or after the run thread has polled.
        readIndex++;
      }
    }
  }

  /**
   * A batch, which is polled and parsed by one task.
   * Its fields are written by the thread that runs the task, and then only used by the run thread.
   */
  private class Slot
  {
    /**
     * Rows can use the reader when they are evaluated, so each slot has its own.
     */
    private final StreamChunkReader<RecordType> slotReader;

    private HelperThreadPool.Task<Void> task;
    private List<OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType>> records = List.of();
    private long bytes;
    @Nullable
    private Exception failure;

    /**
     * Rows of each record and entity. Null for a record that has to be parsed by the run thread.
     * Shorter than {@link #records} if the helper stopped early.
     */
    private final List<List<List<InputRow>>> rows = new ArrayList<>();

    /**
     * Index of the record that the run thread is at.
     */
    private int position = -1;

    private Slot(final StreamChunkReader<RecordType> slotReader)
    {
      this.slotReader = slotReader;
    }

    @Nullable
    private Void fill(final int numRecords)
    {
      try {
        records = pollAhead.apply(numRecords);
      }
      catch (Exception e) {
        // The slot stays empty, so no other poll follows. The run thread throws the exception when it gets here.
        failure = e;
      }
      for (final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record : records) {
        bytes += getBytes(record);
      }
      synchronized (StreamReadAhead.this) {
        numRecordsOfLastPoll = records.size();
        bufferedBytes += bytes;
        handOverPoll();
      }
      parse();
      return null;
    }

    @SuppressWarnings("unchecked")
    private void parse()
    {
      long numBytes = 0;
      int numRows = 0;
      for (final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record : records) {
        numBytes += getBytes(record);
        if (numBytes > MAX_BYTES || numRows >= MAX_ROWS_PER_SLOT || isClosed) {
          break;
        }
        final List<List<InputRow>> rowsOfRecord =
            record.isFiltered() ? null : slotReader.readAhead((List<RecordType>) record.getData());
        rows.add(rowsOfRecord);
        if (rowsOfRecord != null) {
          for (final List<InputRow> rowsOfEntity : rowsOfRecord) {
            numRows += rowsOfEntity.size();
          }
        }
      }
    }

    private long getBytes(final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record)
    {
      long numBytes = 0;
      for (final ByteEntity entity : record.getData()) {
        numBytes += entity.getBuffer().remaining();
      }
      return numBytes;
    }

    @Nullable
    private List<List<InputRow>> getRows(
        final OrderedPartitionableRecord<PartitionIdType, SequenceOffsetType, RecordType> record
    )
    {
      do {
        position++;
      } while (records.get(position) != record);
      return position < rows.size() ? rows.get(position) : null;
    }

    private void clear()
    {
      records = List.of();
      bytes = 0;
      rows.clear();
      position = -1;
    }
  }
}
