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

package org.apache.druid.data.input;

import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.DelimitedInputFormat;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.InputEntityIteratingReader;
import org.apache.druid.data.input.impl.InputStatsImpl;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.LinesInputFormat;
import org.apache.druid.data.input.impl.RegexInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.data.input.impl.systemfield.SystemFieldDecoratorFactory;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathFieldType;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.regex.RegexConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class TextReadAheadTest
{
  private static final int MAX_CHUNK_LINES = TextReadAhead.MAX_CHUNK_LINES;

  private static final InputRowSchema SCHEMA = new InputRowSchema(
      new TimestampSpec("time", "auto", null),
      new DimensionsSpec(DimensionsSpec.getDefaultSchemas(List.of("a", "b", "c"))),
      ColumnsFilter.all()
  );

  /**
   * With and without helpers, the rows, exceptions and counted bytes must be the same at every step,
   * and the file must be closed in the same cases.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  public void testRandomInput(final int numHelpers)
  {
    final Random random = new Random(numHelpers);
    final HelperThreadPool helpers = new HelperThreadPool(numHelpers);
    final HelperThreadPool noHelpers = new HelperThreadPool(0);
    for (int i = 0; i < 100; i++) {
      final TestInput input = new TestInput(random);
      // Stop early, or fail to read the file once.
      final int maxEvents = random.nextBoolean() ? Integer.MAX_VALUE : random.nextInt(input.numLines + 1);
      final int failAt = random.nextInt(3) == 0 ? random.nextInt(input.bytes.length + 1) : -1;

      final List<String> expected = readEvents(input, failAt, maxEvents, noHelpers);
      final List<String> actual = readEvents(input, failAt, maxEvents, helpers);
      Assertions.assertEquals(expected, actual, input.format.toString());
      if (maxEvents == Integer.MAX_VALUE && failAt < 0) {
        Assertions.assertEquals(
            List.of("end, bytes " + input.bytes.length, "file is closed"),
            actual.subList(actual.size() - 2, actual.size())
        );
      }
    }
  }

  @Test
  public void testParseExceptionHasLineAndRecordNumber()
  {
    final StringBuilder lines = new StringBuilder("skipped\ntime,a\n");
    for (int i = 0; i < 5 * MAX_CHUNK_LINES; i++) {
      lines.append(i % 1000 == 999 ? "wrong," : "2026-01-01,").append(i).append('\n');
    }
    final List<String> events = readEvents(
        new TestInput(new CsvInputFormat(null, null, null, true, 1, null), SCHEMA, lines.toString()),
        -1,
        Integer.MAX_VALUE,
        new HelperThreadPool(4)
    );
    // One for each line, and two for the end.
    Assertions.assertEquals(5 * MAX_CHUNK_LINES + 2, events.size());
    // The line number includes the two lines of the header.
    // The record number does not include the line before it that could not be parsed.
    final String message =
        "Timestamp[wrong] is unparseable! Event: {time=wrong, a=1999} (Path: file:/test, Record: 1999, Line: 2002)";
    Assertions.assertTrue(events.get(1999).contains(message), events.get(1999));
  }

  @Test
  public void testSmallInputDoesNotUseHelpers() throws IOException
  {
    final NumberFormat format = new NumberFormat();
    try (CloseableIterator<InputRow> rows = readNumbers(format, MAX_CHUNK_LINES, new HelperThreadPool(4))) {
      assertNumbers(rows, 0, MAX_CHUNK_LINES);
      Assertions.assertFalse(rows.hasNext());
    }
    Assertions.assertEquals(Set.of(Thread.currentThread()), format.threads);
    Assertions.assertEquals(1, format.numReaders.get());
  }

  @Test
  public void testLargeInputUsesHelpersAndFewReaders() throws IOException
  {
    final NumberFormat format = new HelperNumberFormat();
    final int numLines = 100 * MAX_CHUNK_LINES + 7;
    try (CloseableIterator<InputRow> rows = readNumbers(format, numLines, new HelperThreadPool(2))) {
      assertNumbers(rows, 0, numLines);
      Assertions.assertFalse(rows.hasNext());
      Assertions.assertFalse(rows.hasNext());
    }
    Assertions.assertTrue(format.threads.size() > 1);
    // One for the calling thread, one for each of the 5 chunks, and one for the previous chunk.
    Assertions.assertTrue(format.numReaders.get() <= 7, "readers " + format.numReaders.get());
  }

  /**
   * If only a helper fails, for example because of an error in the JVM, the calling thread still gets the row.
   */
  @Test
  public void testErrorInHelper() throws IOException
  {
    final AtomicInteger numErrors = new AtomicInteger();
    final NumberFormat format = new HelperNumberFormat()
    {
      @Override
      void beforeParse(final int number)
      {
        super.beforeParse(number);
        if (!isCallingThread()) {
          numErrors.incrementAndGet();
          throw new AssertionError("The calling thread must not get this");
        }
      }
    };
    final int numLines = 20 * MAX_CHUNK_LINES;
    try (CloseableIterator<InputRow> rows = readNumbers(format, numLines, new HelperThreadPool(4))) {
      assertNumbers(rows, 0, numLines);
      Assertions.assertFalse(rows.hasNext());
    }
    Assertions.assertTrue(numErrors.get() > 0);
  }

  /**
   * If a reader for the helpers cannot be created, no line is lost, and the exception comes after the rows before it.
   */
  @Test
  public void testErrorInCreateReader() throws IOException
  {
    final NumberFormat format = new NumberFormat()
    {
      private int numCalls;

      @Override
      public InputEntityReader createReader(
          final InputRowSchema inputRowSchema,
          final InputEntity source,
          final File temporaryDirectory
      )
      {
        numCalls++;
        if (numCalls == 4) {
          throw new IllegalStateException("Cannot create reader");
        }
        return super.createReader(inputRowSchema, source, temporaryDirectory);
      }
    };
    final int numLines = 20 * MAX_CHUNK_LINES;
    try (CloseableIterator<InputRow> rows = readNumbers(format, numLines, new HelperThreadPool(4))) {
      // One reader for the calling thread, and two for the first chunks that are read ahead.
      assertNumbers(rows, 0, 3 * MAX_CHUNK_LINES);
      Assertions.assertThrows(IllegalStateException.class, rows::hasNext);
      assertNumbers(rows, 3 * MAX_CHUNK_LINES, numLines);
      Assertions.assertFalse(rows.hasNext());
    }
  }

  @Test
  public void testBusyHelpers() throws Exception
  {
    final HelperThreadPool helpers = new HelperThreadPool(1);
    final CountDownLatch isStarted = new CountDownLatch(1);
    final CountDownLatch isDone = new CountDownLatch(1);
    final HelperThreadPool.Task<Void> otherTask = helpers.submit(() -> {
      isStarted.countDown();
      isDone.await();
      return null;
    });
    isStarted.await();

    final NumberFormat format = new NumberFormat();
    final int numLines = 20 * MAX_CHUNK_LINES;
    try (CloseableIterator<InputRow> rows = readNumbers(format, numLines, helpers)) {
      assertNumbers(rows, 0, numLines);
      Assertions.assertFalse(rows.hasNext());
    }
    Assertions.assertEquals(Set.of(Thread.currentThread()), format.threads);
    isDone.countDown();
    otherTask.get();
  }

  /**
   * While a helper parses the chunk that the calling thread needs next, the calling thread parses a later chunk.
   */
  @Test
  public void testCallingThreadParsesOtherChunkInsteadOfWaiting() throws IOException
  {
    final CountDownLatch isLaterChunkParsed = new CountDownLatch(1);
    final NumberFormat format = new HelperNumberFormat()
    {
      private volatile int firstNumberOfHelper = Integer.MAX_VALUE;

      @Override
      void beforeParse(final int number)
      {
        if (!isCallingThread() && firstNumberOfHelper == Integer.MAX_VALUE) {
          firstNumberOfHelper = number;
        }
        super.beforeParse(number);
        if (!isCallingThread()) {
          await(isLaterChunkParsed);
        } else if (number > firstNumberOfHelper) {
          isLaterChunkParsed.countDown();
        }
      }
    };
    final int numLines = 20 * MAX_CHUNK_LINES;
    try (CloseableIterator<InputRow> rows = readNumbers(format, numLines, new HelperThreadPool(1))) {
      assertNumbers(rows, 0, numLines);
      Assertions.assertFalse(rows.hasNext());
    }
  }

  @Test
  public void testCloseWaitsForHelpers() throws Exception
  {
    final CountDownLatch isHelperWaiting = new CountDownLatch(1);
    final CountDownLatch isReleased = new CountDownLatch(1);
    final AtomicInteger numParsedByHelpers = new AtomicInteger();
    final NumberFormat format = new NumberFormat()
    {
      @Override
      void beforeParse(final int number)
      {
        if (number < 2 * MAX_CHUNK_LINES) {
          return;
        }
        if (isCallingThread()) {
          // Leave some of the later chunks to the helpers.
          await(isHelperWaiting);
        } else {
          isHelperWaiting.countDown();
          await(isReleased);
          numParsedByHelpers.incrementAndGet();
        }
      }
    };
    final HelperThreadPool helpers = new HelperThreadPool(2);
    final CloseableIterator<InputRow> rows = readNumbers(format, 20 * MAX_CHUNK_LINES, helpers);
    assertNumbers(rows, 0, MAX_CHUNK_LINES + 1);
    await(isHelperWaiting);

    final Thread callingThread = Thread.currentThread();
    final Thread releasingThread = new Thread(() -> {
      while (callingThread.isAlive() && callingThread.getState() != Thread.State.WAITING) {
        Thread.onSpinWait();
      }
      isReleased.countDown();
    });
    releasingThread.setDaemon(true);
    releasingThread.start();
    rows.close();
    Assertions.assertEquals(0, isReleased.getCount());
    final int numParsed = numParsedByHelpers.get();
    // Each helper stops after the line that it was at.
    Assertions.assertTrue(numParsed <= 2, "lines parsed " + numParsed);

    releasingThread.join();
    // When both helpers are at one of these tasks, they are done with everything before.
    final CountDownLatch areHelpersDone = new CountDownLatch(2);
    final List<HelperThreadPool.Task<Void>> tasks = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      tasks.add(
          helpers.submit(() -> {
            areHelpersDone.countDown();
            areHelpersDone.await();
            return null;
          })
      );
    }
    areHelpersDone.await();
    for (final HelperThreadPool.Task<Void> task : tasks) {
      task.get();
    }
    Assertions.assertEquals(numParsed, numParsedByHelpers.get());
  }

  @Test
  public void testInterruptedThreadGetsAllRows() throws IOException
  {
    final int numLines = 20 * MAX_CHUNK_LINES;
    Thread.currentThread().interrupt();
    try (CloseableIterator<InputRow> rows = readNumbers(new NumberFormat(), numLines, new HelperThreadPool(4))) {
      assertNumbers(rows, 0, numLines);
      Assertions.assertFalse(rows.hasNext());
    }
    finally {
      Assertions.assertTrue(Thread.interrupted());
    }
  }

  /**
   * With 4 helpers there can be 9 chunks, but the total size of the lines is limited too.
   */
  @Test
  public void testLongLinesAreNotReadFarAhead() throws IOException
  {
    final NumberFormat format = new NumberFormat();
    final int lineLength = 1_000_000;
    final int numLines = 40;
    final StringBuilder lines = new StringBuilder(numLines * (lineLength + 1));
    for (int i = 0; i < numLines; i++) {
      lines.append(StringUtils.format("%0" + lineLength + "d\n", i));
    }
    try (CloseableIterator<InputRow> rows = read(
        new TestInput(format, SCHEMA, lines.toString()),
        -1,
        null,
        new HelperThreadPool(4)
    )) {
      for (int i = 0; i < numLines; i++) {
        assertNumbers(rows, i, i + 1);
        final int numLinesAhead = format.maxNumber.get() - i;
        Assertions.assertTrue(numLinesAhead <= 1, "lines ahead " + numLinesAhead);
      }
      Assertions.assertFalse(rows.hasNext());
    }
  }

  /**
   * Rows can use their reader when they are evaluated.
   * So the last row of a chunk must stay valid while the calling thread takes the rows of the next chunk.
   */
  @Test
  public void testReaderOfPreviousRowIsNotUsedAgain() throws IOException
  {
    final NumberFormat format = new NumberFormat();
    final int numLines = 200 * MAX_CHUNK_LINES;
    try (CloseableIterator<InputRow> rows = readNumbers(format, numLines, new HelperThreadPool(4))) {
      NumberRow previousRow = (NumberRow) rows.next();
      int numParsedByPreviousReader = previousRow.reader.numParsed.get();
      while (rows.hasNext()) {
        final NumberRow row = (NumberRow) rows.next();
        final int numParsedByReader = row.reader.numParsed.get();
        // The first reader parses on the calling thread, so it cannot be in use at the same time.
        if (previousRow.reader.id > 0) {
          Assertions.assertEquals(numParsedByPreviousReader, previousRow.reader.numParsed.get());
        }
        previousRow = row;
        numParsedByPreviousReader = numParsedByReader;
      }
      Assertions.assertEquals(numLines - 1, previousRow.number);
    }
  }

  private static void await(final CountDownLatch latch)
  {
    try {
      latch.await();
    }
    catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  private static CloseableIterator<InputRow> readNumbers(
      final NumberFormat format,
      final int numLines,
      final HelperThreadPool helpers
  )
  {
    final StringBuilder lines = new StringBuilder();
    for (int i = 0; i < numLines; i++) {
      lines.append(i).append('\n');
    }
    return read(new TestInput(format, SCHEMA, lines.toString()), -1, null, helpers);
  }

  private static void assertNumbers(final CloseableIterator<InputRow> rows, final int start, final int end)
  {
    for (int i = start; i < end; i++) {
      Assertions.assertTrue(rows.hasNext());
      Assertions.assertEquals(i, ((NumberRow) rows.next()).number);
    }
  }

  private static CloseableIterator<InputRow> read(
      final TestInput input,
      final int failAt,
      @Nullable final InputStats inputStats,
      final HelperThreadPool helpers
  )
  {
    return new InputEntityIteratingReader(
        input.schema,
        input.format,
        CloseableIterators.withEmptyBaggage(List.of(new FailingEntity(input, failAt)).iterator()),
        SystemFieldDecoratorFactory.NONE,
        new File("unused"),
        helpers
    ).read(inputStats);
  }

  /**
   * Returns a description of everything that the caller of the reader gets.
   */
  private static List<String> readEvents(
      final TestInput input,
      final int failAt,
      final int maxEvents,
      final HelperThreadPool helpers
  )
  {
    final List<String> events = new ArrayList<>();
    final InputStats inputStats = new InputStatsImpl();
    boolean isEnd = false;
    try (CloseableIterator<InputRow> rows = read(input, failAt, inputStats, helpers)) {
      while (!isEnd && events.size() < maxEvents) {
        String event;
        try {
          if (rows.hasNext()) {
            final InputRow row = rows.next();
            final StringBuilder values = new StringBuilder(row.getTimestamp().toString());
            for (final String dimension : row.getDimensions()) {
              final Object value = row.getRaw(dimension);
              values.append(' ').append(dimension).append('=').append(value);
              if (value != null) {
                values.append(value.getClass().getSimpleName());
              }
            }
            event = values.toString();
          } else {
            event = "end";
            isEnd = true;
          }
        }
        catch (ParseException e) {
          event = e.getMessage() + " | " + e.getInput() + " | " + e.isFromPartiallyValidRow() + " | " + e.getCause();
        }
        catch (RuntimeException e) {
          event = e.toString();
        }
        events.add(event + ", bytes " + inputStats.getProcessedBytes());
      }
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
    events.add(input.isOpen ? "file is open" : "file is closed");
    return events;
  }

  /**
   * Lines in one of the formats that support reading ahead. Some lines cannot be parsed.
   */
  private static class TestInput
  {
    private final InputFormat format;
    private final InputRowSchema schema;
    private final byte[] bytes;
    private int numLines;
    private boolean isOpen;

    private TestInput(final InputFormat format, final InputRowSchema schema, final String lines)
    {
      this.format = format;
      this.schema = schema;
      this.bytes = StringUtils.toUtf8(lines);
    }

    private TestInput(final Random random)
    {
      final int type = random.nextInt(9);
      final boolean hasHeader = type == 3 || type == 4;
      final String delimiter = type == 5 ? "\t" : type == 6 ? "||" : ",";
      final List<String> columns = List.of("time", "a", "b", "c");
      final Boolean tryParseNumbers = random.nextBoolean();
      schema = type == 7
               ? new InputRowSchema(
                   new TimestampSpec("time", "auto", DateTimes.of("2026-01-01")),
                   new DimensionsSpec(DimensionsSpec.getDefaultSchemas(List.of("line"))),
                   ColumnsFilter.all()
               )
               : random.nextBoolean() ? SCHEMA : new InputRowSchema(
                   SCHEMA.getTimestampSpec(),
                   random.nextBoolean()
                   ? DimensionsSpec.EMPTY
                   : DimensionsSpec.builder().useSchemaDiscovery(true).build(),
                   ColumnsFilter.all()
               );
      switch (type) {
        case 0:
          format = new JsonInputFormat(null, null, null, null, null);
          break;
        case 1:
          format = new JsonInputFormat(
              new JSONPathSpec(
                  true,
                  List.of(
                      new JSONPathFieldSpec(JSONPathFieldType.PATH, "b", "$.nested.x"),
                      new JSONPathFieldSpec(JSONPathFieldType.JQ, "c", ".nested.x"),
                      new JSONPathFieldSpec(JSONPathFieldType.ROOT, "d", "a")
                  )
              ),
              null,
              random.nextBoolean(),
              null,
              null
          );
          break;
        case 2:
          format = new RegexInputFormat(
              new RegexConfig(),
              "([^,]*),([^,]*),([^,]*),([^,]*)",
              random.nextBoolean() ? "x" : null,
              random.nextBoolean() ? columns : null
          );
          break;
        case 3:
          format = new CsvInputFormat(null, null, null, true, random.nextInt(3), tryParseNumbers);
          break;
        case 4:
          format = new DelimitedInputFormat(null, "x", delimiter, null, true, random.nextInt(3), tryParseNumbers);
          break;
        case 5:
        case 6:
          format = new DelimitedInputFormat(columns, "x", delimiter, null, false, 0, tryParseNumbers);
          break;
        case 8:
          // Lines with several rows or none, and lines that fail with an exception that is not a ParseException.
          format = new NumberFormat()
          {
            @Override
            int getNumRows(final int number)
            {
              return number % 4;
            }
          };
          break;
        default:
          format = new LinesInputFormat();
      }

      numLines = random.nextInt(4) == 0 ? random.nextInt(3) : random.nextInt(12 * MAX_CHUNK_LINES);
      final int invalidLines = random.nextInt(3);
      final StringBuilder lines = new StringBuilder();
      for (int i = 0; i < numLines; i++) {
        final String value = randomValue(random);
        final String line;
        if (hasHeader && i < 3) {
          line = "time" + delimiter + "a" + delimiter + "b" + delimiter + "c";
        } else if (invalidLines > 0 && random.nextInt(invalidLines == 1 ? 1000 : 3) == 0) {
          line = List.of("", "{", "\"" + value, "null", "[1]", "{\"time\":\"" + value + "\"}", value + delimiter + value)
                     .get(random.nextInt(7));
        } else if (type <= 1) {
          line = StringUtils.format(
              "{\"time\":\"2026-01-01T00:00:%02d.%03dZ\",\"a\":\"%s\",\"b\":%d,\"c\":[1,\"%s\"],\"nested\":{\"x\":%d}}",
              random.nextInt(60),
              random.nextInt(1000),
              value,
              random.nextInt(),
              value,
              i
          );
        } else if (type == 8) {
          line = String.valueOf(i);
        } else {
          line = "2026-01-01T00:00:" + (10 + random.nextInt(50)) + "Z"
                 + delimiter + value + delimiter + random.nextInt() + delimiter + i;
        }
        lines.append(line);
        if (i < numLines - 1 || random.nextBoolean()) {
          lines.append(random.nextInt(10) == 0 ? "\r\n" : "\n");
        }
      }
      bytes = StringUtils.toUtf8(lines.toString());
    }

    private static String randomValue(final Random random)
    {
      switch (random.nextInt(8)) {
        case 0:
          return "";
        case 1:
          return "\uD83D\uDE00x\u00E9";
        case 2:
          return "\\ud900";
        case 3:
          return "x".repeat(random.nextInt(500) == 0 ? 200_000 : random.nextInt(1000));
        default:
          return "value" + random.nextInt(100);
      }
    }
  }

  /**
   * Fails once to read the byte at the given position.
   */
  private static class FailingEntity extends ByteEntity
  {
    private final TestInput input;
    private final int failAt;

    private FailingEntity(final TestInput input, final int failAt)
    {
      super(input.bytes);
      this.input = input;
      this.failAt = failAt;
    }

    @Override
    public URI getUri()
    {
      return URI.create("file:/test");
    }

    @Override
    public InputStream open()
    {
      input.isOpen = true;
      return new ByteArrayInputStream(input.bytes)
      {
        private boolean hasFailed = failAt < 0;

        @Override
        public void close()
        {
          input.isOpen = false;
        }

        @Override
        public int read(final byte[] b, final int off, final int len)
        {
          if (hasFailed) {
            return super.read(b, off, len);
          }
          if (pos == failAt) {
            hasFailed = true;
            throw new IllegalStateException("Cannot read byte " + failAt);
          }
          return super.read(b, off, Math.min(len, failAt - pos));
        }
      };
    }
  }

  /**
   * Each line is a number.
   */
  private static class NumberFormat implements InputFormat
  {
    private final Set<Thread> threads = ConcurrentHashMap.newKeySet();
    private final AtomicInteger numReaders = new AtomicInteger();
    private final AtomicInteger maxNumber = new AtomicInteger();
    private final Thread callingThread = Thread.currentThread();

    boolean isCallingThread()
    {
      return Thread.currentThread() == callingThread;
    }

    void beforeParse(final int number)
    {
    }

    int getNumRows(final int number)
    {
      return 1;
    }

    @Override
    public boolean isSplittable()
    {
      return false;
    }

    @Override
    public boolean supportsConcurrentReaders()
    {
      return true;
    }

    @Override
    public InputEntityReader createReader(
        final InputRowSchema inputRowSchema,
        final InputEntity source,
        final File temporaryDirectory
    )
    {
      return new NumberReader(this, inputRowSchema, source);
    }
  }

  /**
   * Makes sure that a helper parses some of the lines, also if the helper threads start late.
   */
  private static class HelperNumberFormat extends NumberFormat
  {
    private final CountDownLatch isHelperParsing = new CountDownLatch(1);

    @Override
    void beforeParse(final int number)
    {
      if (!isCallingThread()) {
        isHelperParsing.countDown();
      } else if (number >= 2 * MAX_CHUNK_LINES) {
        await(isHelperParsing);
      }
    }
  }

  private static class NumberReader extends TextReader.Bytes
  {
    private final NumberFormat format;
    private final int id;
    private final AtomicInteger numParsed = new AtomicInteger();

    private NumberReader(final NumberFormat format, final InputRowSchema schema, final InputEntity source)
    {
      super(schema, source);
      this.format = format;
      this.id = format.numReaders.getAndIncrement();
    }

    @Override
    public List<InputRow> parseInputRows(final byte[] line)
    {
      final int number = Integer.parseInt(StringUtils.fromUtf8(line));
      format.threads.add(Thread.currentThread());
      format.maxNumber.accumulateAndGet(number, Math::max);
      numParsed.incrementAndGet();
      format.beforeParse(number);
      return Collections.nCopies(format.getNumRows(number), new NumberRow(number, this));
    }

    @Override
    protected List<Map<String, Object>> toMap(final byte[] line)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getNumHeaderLinesToSkip()
    {
      return 0;
    }

    @Override
    public boolean needsToProcessHeaderLine()
    {
      return false;
    }

    @Override
    public void processHeaderLine(final byte[] line)
    {
      throw new UnsupportedOperationException();
    }
  }

  private static class NumberRow extends MapBasedInputRow
  {
    private final int number;
    private final NumberReader reader;

    private NumberRow(final int number, final NumberReader reader)
    {
      super(0L, List.of("number"), Map.of("number", number));
      this.number = number;
      this.reader = reader;
    }
  }
}
