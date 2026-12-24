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

import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.commons.io.IOUtils;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexing.common.task.InputRowFilter;
import org.apache.druid.indexing.seekablestream.common.OrderedPartitionableRecord;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathFieldType;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.Druids;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.InputRowFilterResult;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.ParseExceptionReport;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.druid.segment.transform.BaseTransformSpec;
import org.apache.druid.segment.transform.ExpressionTransform;
import org.apache.druid.segment.transform.RowFunction;
import org.apache.druid.segment.transform.ScanTransformSpec;
import org.apache.druid.segment.transform.Transform;
import org.apache.druid.segment.transform.TransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Timeout(60)
public class StreamReadAheadTest extends InitializedNullHandlingTest
{
  private static final DateTime MIN_TIME = DateTimes.of("2020-01-02");
  private static final String ROW = "{\"timestamp\":\"2020-01-03\"}";

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  public void testSameAsWithoutHelpers(final int numHelpers)
  {
    int numFailures = 0;
    final HelperThreadPool helpers = new HelperThreadPool(numHelpers);
    for (int seed = 0; seed < 300; seed++) {
      final List<String> expected = run(seed, null);
      Assertions.assertEquals(expected, run(seed, helpers), "seed " + seed);
      numFailures += expected.get(expected.size() - 1).startsWith("failed") ? 1 : 0;
    }
    // Both outcomes are covered.
    Assertions.assertTrue(numFailures > 50 && numFailures < 250, "failures " + numFailures);
  }

  @Test
  public void testSmallBatchesAreNotReadAhead() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(100, ROW), batch(100, ROW)));
    final TestInputFormat format = new TestInputFormat(json());
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, format, 4)) {
      parseAll(readAhead, stream);
    }
    Assertions.assertEquals(200, format.readers.size());
    Assertions.assertTrue(format.readers.stream().noneMatch(StreamReadAheadTest::isHelper));
    Assertions.assertTrue(stream.pollers.stream().noneMatch(StreamReadAheadTest::isHelper));
  }

  @Test
  public void testHelperStopsBeforeMaxBytes() throws Exception
  {
    final String largeRecord = "{\"timestamp\":\"2020-01-03\",\"a\":\"" + "x".repeat(StreamReadAhead.MAX_BYTES) + "\"}";
    final List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> batch = new ArrayList<>(batch(150, ROW));
    batch.add(120, record(120, largeRecord));
    checkReadByHelper(batch, 120);
  }

  @Test
  public void testHelperStopsAtMaxRows() throws Exception
  {
    final int rowsPerRecord = 200;
    checkReadByHelper(batch(200, ROW.repeat(rowsPerRecord)), StreamReadAhead.MAX_ROWS_PER_SLOT / rowsPerRecord);
  }

  private static void checkReadByHelper(
      final List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> batch,
      final int expectedRecords
  ) throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(101, ROW), batch));
    final TestInputFormat format = new TestInputFormat(json());
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, format, 1)) {
      // The run thread has polled this batch, so it also parses it.
      final List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> records =
          readAhead.getRecords(stream::getRecords);
      // Let the helper fill the slot before the run thread gets there.
      while (format.readers.size() < expectedRecords) {
        Thread.sleep(1);
      }
      for (final OrderedPartitionableRecord<Integer, Long, ByteEntity> record : records) {
        readAhead.parse(record, false);
      }
      stream.consumed += records.size();
      parseAll(readAhead, stream);
    }
    Assertions.assertEquals(101 + batch.size(), format.readers.size());
    Assertions.assertEquals(expectedRecords, format.readers.stream().filter(StreamReadAheadTest::isHelper).count());
  }

  /**
   * Polling ahead stops when all slots are used, and goes on when the run thread has freed one.
   */
  @Test
  public void testNumberOfSlotsIsLimited() throws Exception
  {
    final TestStream stream = new TestStream(Collections.nCopies(20, batch(200, ROW)));
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 2)) {
      readAhead.getRecords(stream::getRecords);
      // The poll of the run thread, and one for each of the 3 slots.
      stream.awaitPolls(4);
      // Still uses the 3 slots.
      readAhead.getRecords(stream::getRecords);
      stream.awaitPolls(4);
      for (int i = 5; i <= 20; i++) {
        readAhead.getRecords(stream::getRecords);
        stream.awaitPolls(i);
      }
    }
    Assertions.assertEquals(1, stream.pollers.stream().filter(thread -> !isHelper(thread)).count());
  }

  /**
   * With large records there is only one more batch in memory than the one that the run thread is at.
   */
  @Test
  public void testBufferedBytesAreLimited() throws Exception
  {
    final String value = "{\"timestamp\":\"2020-01-03\",\"a\":\"" + "x".repeat(StreamReadAhead.MAX_BYTES / 200) + "\"}";
    final TestStream stream = new TestStream(Collections.nCopies(6, batch(200, value)));
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 4)) {
      for (int i = 1; i <= 5; i++) {
        readAhead.getRecords(stream::getRecords);
        stream.awaitPolls(i + 1);
      }
    }
  }

  @Test
  public void testPollFailureIsThrownAfterCurrentBatch() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(300, ROW)));
    stream.failure = new ISE("test");
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 2)) {
      final List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> records =
          readAhead.getRecords(stream::getRecords);
      stream.awaitHelper();
      for (final OrderedPartitionableRecord<Integer, Long, ByteEntity> record : records) {
        Assertions.assertEquals(1, readAhead.parse(record, false).size());
      }
      Assertions.assertSame(
          stream.failure,
          Assertions.assertThrows(ISE.class, () -> readAhead.getRecords(stream::getRecords))
      );
    }
  }

  @Test
  public void testPollFailureIsThrownAfterFilledSlots() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(300, ROW), batch(200, ROW), batch(150, ROW)));
    stream.failure = new ISE("test");
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 4)) {
      Assertions.assertEquals(300, readAhead.getRecords(stream::getRecords).size());
      stream.awaitPolls(4);
      Assertions.assertEquals(200, readAhead.getRecords(stream::getRecords).size());
      Assertions.assertEquals(150, readAhead.getRecords(stream::getRecords).size());
      Assertions.assertSame(
          stream.failure,
          Assertions.assertThrows(ISE.class, () -> readAhead.getRecords(stream::getRecords))
      );
      Assertions.assertEquals(4, stream.pollers.size());
    }
  }

  /**
   * The poll can fail because of a partition that the run thread stops reading after {@link StreamReadAhead#awaitPoll}.
   */
  @Test
  public void testAwaitPollDropsFailedPoll() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(300, ROW)));
    stream.failure = new ISE("test");
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 2)) {
      readAhead.getRecords(stream::getRecords);
      stream.awaitHelper();
      readAhead.awaitPoll();
      stream.failure = null;
      Assertions.assertEquals(List.of(), readAhead.getRecords(stream::getRecords));

      // Polling ahead goes on.
      stream.batches.addAll(List.of(batch(300, ROW), batch(300, ROW)));
      stream.pollers.clear();
      readAhead.getRecords(stream::getRecords);
      stream.awaitHelper();
    }
  }

  @Test
  public void testAwaitPollAndCloseWaitForPoll() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(300, ROW), batch(300, ROW), batch(300, ROW)));
    stream.blocker = new CountDownLatch(1);
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 2)) {
      readAhead.getRecords(stream::getRecords);
      stream.awaitHelper();
      stream.unblockLater();
      readAhead.awaitPoll();
      stream.checkIdle();

      stream.blocker = new CountDownLatch(1);
      stream.pollers.clear();
      readAhead.getRecords(stream::getRecords);
      stream.awaitHelper();
      stream.unblockLater();
    }
    stream.checkIdle();
  }

  @Test
  public void testCloseWaitsWhenInterrupted() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(300, ROW), batch(300, ROW)));
    stream.blocker = new CountDownLatch(1);
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, json(), 2)) {
      readAhead.getRecords(stream::getRecords);
      stream.awaitHelper();
      Thread.currentThread().interrupt();
      Assertions.assertThrows(InterruptedException.class, readAhead::awaitPoll);
      stream.unblockLater();
      Thread.currentThread().interrupt();
    }
    Assertions.assertTrue(Thread.interrupted());
    stream.checkIdle();
  }

  @Test
  public void testCloseStopsReading() throws Exception
  {
    final TestStream stream = new TestStream(Collections.nCopies(4, batch(10_000, ROW)));
    final TestInputFormat format = new TestInputFormat(json());
    format.blocker = new CountDownLatch(1);
    final Thread runThread = Thread.currentThread();
    final Thread unblocker = new Thread(() -> {
      // Wait until the run thread waits for the helpers in close().
      while (runThread.getState() != Thread.State.WAITING) {
        Thread.onSpinWait();
      }
      format.blocker.countDown();
    });
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = createReadAhead(stream, format, 2)) {
      readAhead.getRecords(stream::getRecords);
      while (format.readers.size() < 2) {
        Thread.sleep(1);
      }
      unblocker.start();
    }
    unblocker.join();
    // Both helpers stopped after the first record of their slot.
    Assertions.assertEquals(2, format.readers.size());
  }

  /**
   * Other users of the pool, like persists, can keep all helpers busy.
   */
  @Test
  public void testRunThreadDoesEverythingWhenHelpersAreBusy() throws Exception
  {
    final TestStream stream = new TestStream(List.of(batch(300, ROW), batch(300, ROW), batch(300, ROW)));
    final TestInputFormat format = new TestInputFormat(json());
    final HelperThreadPool helpers = new HelperThreadPool(1);
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch blocker = new CountDownLatch(1);
    final HelperThreadPool.Task<?> otherTask = helpers.submit(() -> {
      started.countDown();
      blocker.await();
      return null;
    });
    started.await();
    final SimpleRowIngestionMeters meters = new SimpleRowIngestionMeters();
    final ParseExceptionHandler parseExceptionHandler = new ParseExceptionHandler(meters, false, Integer.MAX_VALUE, 0);
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = new StreamReadAhead<>(
        createReader(format, TransformSpec.NONE, meters, parseExceptionHandler),
        helpers,
        () -> createReader(format, TransformSpec.NONE, meters, parseExceptionHandler),
        stream::pollAhead
    )) {
      stream.consumed += readAhead.getRecords(stream::getRecords).size();
      // Fills the slot, since no helper has started to do so.
      readAhead.awaitPoll();
      Assertions.assertEquals(2, stream.pollers.size());
      Assertions.assertEquals(300, format.readers.size());
      parseAll(readAhead, stream);
    }
    finally {
      blocker.countDown();
      otherTask.get();
    }
    // All but the first batch, which was only polled.
    Assertions.assertEquals(600, format.readers.size());
    Assertions.assertEquals(Set.of(Thread.currentThread()), Set.copyOf(format.readers));
    Assertions.assertEquals(Set.of(Thread.currentThread()), Set.copyOf(stream.pollers));
  }

  @Test
  public void testIsSupported()
  {
    final InputFormat format = json();
    Assertions.assertTrue(StreamReadAhead.isSupported(format, TransformSpec.NONE));
    Assertions.assertTrue(StreamReadAhead.isSupported(format, expressionTransform()));
    Assertions.assertTrue(StreamReadAhead.isSupported(format, scanTransform()));
    Assertions.assertFalse(
        StreamReadAhead.isSupported(format, new TransformSpec(null, List.of(new UnknownTransform())))
    );
    Assertions.assertFalse(StreamReadAhead.isSupported(new UnknownInputFormat(), TransformSpec.NONE));
  }

  /**
   * Returns everything that the run thread and the user of a task can see.
   */
  private static List<String> run(final int seed, @Nullable final HelperThreadPool helpers)
  {
    final Random random = new Random(seed);
    final TestStream stream = new TestStream(randomBatches(random));
    if (random.nextInt(5) == 0) {
      stream.failure = new ISE("poll");
    }
    stream.findsNothingInSomePolls = random.nextBoolean();
    final InputFormat format = randomFormat(random);
    final BaseTransformSpec transformSpec = List.of(TransformSpec.NONE, expressionTransform(), scanTransform())
                                                .get(random.nextInt(3));
    final SimpleRowIngestionMeters meters = new SimpleRowIngestionMeters();
    final ParseExceptionHandler parseExceptionHandler = new ParseExceptionHandler(
        meters,
        false,
        random.nextInt(3) == 0 ? random.nextInt(100) : Integer.MAX_VALUE,
        random.nextInt(20)
    );
    final int skippedPerMille = random.nextInt(3) * 100;
    final int skippedRangesPerMille = random.nextInt(3) * 5;
    final int endOfShardPerMille = random.nextInt(2) * 100;

    final List<String> events = new ArrayList<>();
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead = new StreamReadAhead<>(
        createReader(format, transformSpec, meters, parseExceptionHandler),
        helpers,
        () -> createReader(format, transformSpec, meters, parseExceptionHandler),
        stream::pollAhead
    )) {
      long skippedUntil = 0;
      while (stream.hasMore()) {
        for (final OrderedPartitionableRecord<Integer, Long, ByteEntity> record :
            readAhead.getRecords(stream::getRecords)) {
          stream.consumed++;
          if (random.nextInt(1000) < skippedRangesPerMille) {
            // Can be several slots.
            skippedUntil = record.getSequenceNumber() + random.nextInt(400);
          }
          if (record.getSequenceNumber() < skippedUntil || random.nextInt(1000) < skippedPerMille) {
            continue;
          }
          final StringBuilder event = new StringBuilder().append(record.getSequenceNumber());
          events.add("parsing " + event);
          for (final InputRow row : readAhead.parse(record, random.nextInt(1000) < endOfShardPerMille)) {
            event.append(' ').append(row.getTimestamp());
            for (final String dimension : row.getDimensions()) {
              event.append(' ').append(dimension).append('=').append(row.getRaw(dimension));
            }
          }
          events.add(event.append(' ').append(meters.getTotals()).toString());
          if (random.nextInt(500) == 0) {
            readAhead.awaitPoll();
            stream.checkIdle();
          }
        }
      }
      events.add("succeeded");
    }
    catch (Exception e) {
      events.add("failed " + e);
    }
    stream.checkIdle();
    final List<ParseExceptionReport> reports = parseExceptionHandler.getSavedParseExceptionReports();
    events.add(
        0,
        meters.getTotals() + " "
        + (reports == null
           ? null
           : reports.stream()
                    .map(report -> report.getInput() + report.getErrorType() + report.getDetails())
                    .collect(Collectors.toList()))
    );
    return events;
  }

  private static List<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> randomBatches(final Random random)
  {
    final int badPerMille = random.nextInt(3) * 50;
    final int fatalPerMillion = random.nextInt(3) * 500;
    final List<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> batches = new ArrayList<>();
    long offset = 0;
    for (int i = random.nextInt(12); i >= 0; i--) {
      final List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> batch = new ArrayList<>();
      for (int j = random.nextInt(4) * random.nextInt(250); j > 0; j--) {
        final List<ByteEntity> data;
        if (random.nextInt(1_000_000) < fatalPerMillion) {
          data = List.of(entity("fatal"));
        } else if (random.nextInt(50) == 0) {
          data = null;
        } else {
          data = IntStream.range(0, random.nextInt(20) == 0 ? 3 : 1)
                          .mapToObj(ignored -> entity(randomValue(random, badPerMille)))
                          .collect(Collectors.toList());
        }
        batch.add(new OrderedPartitionableRecord<>("stream", 0, offset++, data, 0L, random.nextInt(30) == 0));
      }
      batches.add(batch);
    }
    return batches;
  }

  private static String randomValue(final Random random, final int badPerMille)
  {
    if (random.nextInt(1000) < badPerMille) {
      return List.of("", "{", "not json", "{\"timestamp\":\"x\"}", "{\"a\":\"b\"}", "[1]", "2020-01-03").get(random.nextInt(7));
    }
    return IntStream.range(0, random.nextInt(10) == 0 ? random.nextInt(5) : 1)
                    .mapToObj(
                        ignored -> StringUtils.format(
                            "{\"timestamp\":\"2020-01-%02d\",\"a\":\"%s\",\"n\":%d,\"o\":{\"x\":[%d,\"\uD83D\uDE00\"]}}",
                            1 + random.nextInt(20),
                            List.of("", "a", "\u00e9", "\uD83D\uDE00\uD83D\uDE01", "\\ud83d", "filtered").get(random.nextInt(6)),
                            random.nextInt(),
                            random.nextInt(10)
                        )
                    )
                    .collect(Collectors.joining(random.nextBoolean() ? "\n" : " "));
  }

  private static InputFormat randomFormat(final Random random)
  {
    final InputFormat format;
    switch (random.nextInt(5)) {
      case 0:
        format = json();
        break;
      case 1:
        format = new JsonInputFormat(null, null, true, true, null);
        break;
      case 2:
        format = new JsonInputFormat(null, null, null, null, true);
        break;
      case 3:
        format = new JsonInputFormat(
            new JSONPathSpec(
                true,
                List.of(
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "x", "$.o.x[0]"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "y", ".o.x[1]")
                )
            ),
            null,
            null,
            null,
            null
        );
        break;
      default:
        // Reads only a few of the values without errors.
        format = new CsvInputFormat(List.of("timestamp", "a", "n", "o"), null, null, false, 0, true);
    }
    return new TestInputFormat(JsonInputFormat.withLineSplittable(format, false));
  }

  private static InputFormat json()
  {
    return new JsonInputFormat(null, null, null, null, null);
  }

  private static TransformSpec expressionTransform()
  {
    return new TransformSpec(
        new NotDimFilter(new SelectorDimFilter("a", "filtered", null)),
        List.of(new ExpressionTransform("e", "concat(\"a\", '-', \"n\")", ExprMacroTable.nil()))
    );
  }

  private static ScanTransformSpec scanTransform()
  {
    return new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource("__input__")
              .eternityInterval()
              .virtualColumns(
                  new ExpressionVirtualColumn("e", "concat(\"a\", '-', \"n\")", ColumnType.STRING, ExprMacroTable.nil())
              )
              .filters(new NotDimFilter(new SelectorDimFilter("a", "filtered", null)))
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    );
  }

  private static List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> batch(final int size, final String value)
  {
    return IntStream.range(0, size).mapToObj(i -> record(i, value)).collect(Collectors.toList());
  }

  private static OrderedPartitionableRecord<Integer, Long, ByteEntity> record(final long offset, final String value)
  {
    return new OrderedPartitionableRecord<>("stream", 0, offset, List.of(entity(value)));
  }

  private static ByteEntity entity(final String value)
  {
    return new ByteEntity(StringUtils.toUtf8(value));
  }

  private static StreamReadAhead<Integer, Long, ByteEntity> createReadAhead(
      final TestStream stream,
      final InputFormat format,
      final int numHelpers
  )
  {
    final SimpleRowIngestionMeters meters = new SimpleRowIngestionMeters();
    final ParseExceptionHandler parseExceptionHandler = new ParseExceptionHandler(meters, false, Integer.MAX_VALUE, 0);
    return new StreamReadAhead<>(
        createReader(format, TransformSpec.NONE, meters, parseExceptionHandler),
        new HelperThreadPool(numHelpers),
        () -> createReader(format, TransformSpec.NONE, meters, parseExceptionHandler),
        stream::pollAhead
    );
  }

  private static StreamChunkReader<ByteEntity> createReader(
      final InputFormat format,
      final BaseTransformSpec transformSpec,
      final SimpleRowIngestionMeters meters,
      final ParseExceptionHandler parseExceptionHandler
  )
  {
    final InputRowFilter rowFilter = row -> {
      Assertions.assertFalse(isHelper(Thread.currentThread()));
      if (row == null) {
        return InputRowFilterResult.NULL_OR_EMPTY_RECORD;
      }
      return row.getTimestamp().isBefore(MIN_TIME)
             ? InputRowFilterResult.BEFORE_MIN_MESSAGE_TIME
             : InputRowFilterResult.ACCEPTED;
    };
    return new StreamChunkReader<>(
        format,
        new InputRowSchema(new TimestampSpec("timestamp", "iso", null), DimensionsSpec.EMPTY, ColumnsFilter.all()),
        transformSpec,
        null,
        rowFilter,
        meters,
        parseExceptionHandler
    );
  }

  private static void parseAll(final StreamReadAhead<Integer, Long, ByteEntity> readAhead, final TestStream stream)
      throws Exception
  {
    while (stream.hasMore()) {
      for (final OrderedPartitionableRecord<Integer, Long, ByteEntity> record :
          readAhead.getRecords(stream::getRecords)) {
        stream.consumed++;
        readAhead.parse(record, false);
      }
    }
  }

  private static boolean isHelper(final Thread thread)
  {
    return thread.getName().startsWith("ingestion-helper-");
  }

  /**
   * Returns one batch per poll, and then fails if there is a {@link #failure}.
   */
  private static class TestStream
  {
    private final Queue<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> batches;
    private final int size;
    private final AtomicBoolean isPolling = new AtomicBoolean();
    private final Queue<Thread> pollers = new ConcurrentLinkedQueue<>();
    private int consumed;
    private boolean findsNothingInSomePolls;
    @Nullable
    private volatile RuntimeException failure;
    @Nullable
    private volatile CountDownLatch blocker;

    private TestStream(final List<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> batches)
    {
      this.batches = new ConcurrentLinkedQueue<>(batches);
      this.size = batches.stream().mapToInt(List::size).sum();
    }

    private boolean hasMore()
    {
      return consumed < size || failure != null;
    }

    private List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> getRecords()
    {
      Assertions.assertFalse(isHelper(Thread.currentThread()));
      return poll();
    }

    private List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> pollAhead(final int numRecords)
    {
      Assertions.assertTrue(numRecords > StreamReadAhead.MIN_RECORDS);
      final CountDownLatch latch = blocker;
      if (latch != null) {
        Assertions.assertTrue(isPolling.compareAndSet(false, true));
        try {
          pollers.add(Thread.currentThread());
          latch.await();
        }
        catch (InterruptedException e) {
          throw new RuntimeException(e);
        }
        finally {
          isPolling.set(false);
        }
      }
      return findsNothingInSomePolls && batches.size() % 2 == 0 ? List.of() : poll();
    }

    private List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> poll()
    {
      Assertions.assertTrue(isPolling.compareAndSet(false, true));
      try {
        pollers.add(Thread.currentThread());
        final List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> batch = batches.poll();
        if (batch == null && failure != null) {
          throw failure;
        }
        return batch == null ? List.of() : batch;
      }
      finally {
        isPolling.set(false);
      }
    }

    private void awaitHelper() throws InterruptedException
    {
      while (pollers.stream().noneMatch(StreamReadAheadTest::isHelper)) {
        Thread.sleep(1);
      }
    }

    /**
     * Also checks that there are no more polls than expected.
     */
    private void awaitPolls(final int expected) throws InterruptedException
    {
      while (pollers.size() < expected) {
        Thread.sleep(1);
      }
      Thread.sleep(5);
      Assertions.assertEquals(expected, pollers.size());
    }

    private void unblockLater()
    {
      final CountDownLatch latch = blocker;
      final Thread thread = new Thread(() -> {
        try {
          Thread.sleep(50);
        }
        catch (InterruptedException e) {
          throw new RuntimeException(e);
        }
        latch.countDown();
      });
      thread.start();
    }

    private void checkIdle()
    {
      Assertions.assertFalse(isPolling.get());
    }
  }

  /**
   * Remembers the threads that read entities. Throws an exception that is not a parse exception for "fatal".
   */
  private static class TestInputFormat implements InputFormat
  {
    private final InputFormat delegate;
    private final Queue<Thread> readers = new ConcurrentLinkedQueue<>();
    @Nullable
    private volatile CountDownLatch blocker;

    private TestInputFormat(final InputFormat delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public boolean isSplittable()
    {
      return false;
    }

    @Override
    public boolean supportsConcurrentReaders()
    {
      return delegate.supportsConcurrentReaders();
    }

    @Override
    public InputEntityReader createReader(
        final InputRowSchema inputRowSchema,
        final InputEntity source,
        final File temporaryDirectory
    )
    {
      final InputEntityReader reader =
          JsonInputFormat.withLineSplittable(delegate, false).createReader(inputRowSchema, source, temporaryDirectory);
      return new InputEntityReader()
      {
        @Override
        public CloseableIterator<InputRow> read() throws IOException
        {
          final byte[] bytes = IOUtils.toByteArray(source.open());
          readers.add(Thread.currentThread());
          if (blocker != null) {
            Uninterruptibles.awaitUninterruptibly(blocker);
          }
          if (Arrays.equals(bytes, StringUtils.toUtf8("fatal"))) {
            throw new ISE("fatal");
          }
          return reader.read();
        }

        @Override
        public CloseableIterator<InputRowListPlusRawValues> sample()
        {
          throw new UnsupportedOperationException();
        }
      };
    }
  }

  private static class UnknownInputFormat implements InputFormat
  {
    @Override
    public boolean isSplittable()
    {
      return false;
    }

    @Override
    public InputEntityReader createReader(
        final InputRowSchema inputRowSchema,
        final InputEntity source,
        final File temporaryDirectory
    )
    {
      throw new UnsupportedOperationException();
    }
  }

  private static class UnknownTransform implements Transform
  {
    @Override
    public String getName()
    {
      return "t";
    }

    @Override
    public RowFunction getRowFunction()
    {
      return row -> null;
    }

    @Override
    public Set<String> getRequiredColumns()
    {
      return Set.of();
    }
  }
}
