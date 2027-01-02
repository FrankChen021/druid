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

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.InputSplit;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.HttpInputSourceConfig;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.file.FrameFileWriter;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.UOE;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

public class RemoteFrameTransferTest
{
  private static final RowSignature SIGNATURE = RowSignature.builder()
                                                            .add("__time", ColumnType.LONG)
                                                            .add("a", ColumnType.STRING)
                                                            .add("flag", ColumnType.LONG)
                                                            .add("arr", ColumnType.LONG_ARRAY)
                                                            .build();
  private static final Object[] ROW = {DateTimes.of("2020-01-01").getMillis(), "x", 1L, new Object[]{1L, 2L}};

  private static final long DEFAULT_RETRY_BACKOFF_MILLIS = RemoteResultIterator.retryBackoffMillis;

  private final ObjectMapper mapper = new DefaultObjectMapper();
  private final List<JsonNode> sqlRequests = new CopyOnWriteArrayList<>();

  // Recorded by the source and checked on the test thread, since a failed assertion in a handler only breaks the
  // connection.
  private final List<JsonNode> nativeRequests = new CopyOnWriteArrayList<>();
  private final List<String> canceledQueries = new CopyOnWriteArrayList<>();
  private final Queue<Response> sqlResponses = new ConcurrentLinkedQueue<>();
  private final List<String> acceptEncodings = new CopyOnWriteArrayList<>();
  private volatile int timeBoundaryStatus = 200;
  private volatile String timeBoundaryResponse =
      """
      [{"timestamp":"2020-01-01T00:00:00.000Z",
        "result":{"minTime":"2020-01-01T00:00:00.000Z","maxTime":"2020-01-03T05:00:00.000Z"}}]
      """;
  private HttpServer server;
  private RemoteConnection connection;

  private record Response(int status, byte[] body)
  {
    Response(final int status, final String body)
    {
      this(status, StringUtils.toUtf8(body));
    }
  }

  @BeforeEach
  public void setUp() throws IOException
  {
    RemoteResultIterator.retryBackoffMillis = 0;
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/druid/v2", exchange -> {
      try (exchange) {
        final String path = exchange.getRequestURI().getPath();
        if ("DELETE".equals(exchange.getRequestMethod())) {
          canceledQueries.add(path.substring(path.lastIndexOf('/') + 1));
          exchange.sendResponseHeaders(202, -1);
          return;
        }
        final JsonNode request = mapper.readTree(exchange.getRequestBody());
        final Response response;
        if ("/druid/v2/sql".equals(path)) {
          sqlRequests.add(request);
          acceptEncodings.add(String.valueOf(exchange.getRequestHeaders().getFirst("Accept-Encoding")));
          // The SQL API marks frames, which are already compressed, so that no server on the way compresses them again.
          exchange.getResponseHeaders().set("Content-Encoding", "identity");
          response = sqlResponses.isEmpty() ? new Response(500, "{\"error\":\"no response\"}") : sqlResponses.poll();
          if (response.status < 0) {
            // Accept the query, but close the connection before sending response headers.
            return;
          }
        } else {
          nativeRequests.add(request);
          response = new Response(timeBoundaryStatus, timeBoundaryResponse);
        }
        exchange.sendResponseHeaders(response.status, 0);
        try (final OutputStream out = exchange.getResponseBody()) {
          out.write(response.body);
        }
      }
    });
    server.start();
    connection = new RemoteConnection(
        URI.create("http://localhost:" + server.getAddress().getPort()),
        null,
        1000,
        5000,
        2,
        null
    );
    mapper.setInjectableValues(new InjectableValues.Std()
                                   .addValue(HttpInputSourceConfig.class, new HttpInputSourceConfig(null, null))
                                   .addValue(ObjectMapper.class, mapper)
                                   .addValue(RemoteTlsContext.class, new RemoteTlsContext()));
  }

  @AfterEach
  public void tearDown()
  {
    RemoteResultIterator.retryBackoffMillis = DEFAULT_RETRY_BACKOFF_MILLIS;
    server.stop(0);
    for (final JsonNode request : nativeRequests) {
      Assertions.assertEquals("timeBoundary", request.path("queryType").asText());
    }
  }

  private RemoteInputSource source(
      final boolean timeRangeParameters,
      final List<Interval> intervals,
      final Period splitDuration
  )
  {
    return RemoteInputSource.table(
        connection,
        "events",
        intervals,
        null,
        splitDuration,
        null,
        RemoteInputSource.TRANSFER_FORMAT_FRAMES,
        true,
        new HttpInputSourceConfig(null, null),
        mapper
    ).withPlannedQuery(
        "SELECT \"__time\", \"a\", \"flag\", \"arr\" FROM \"events\"",
        timeRangeParameters,
        SIGNATURE,
        List.of(),
        Map.of("sqlTimeZone", "UTC"),
        null
    );
  }

  /**
   * Reads the rows of all frames, with arrays as lists.
   */
  private static List<Map<String, Object>> read(final RemoteInputSource source) throws IOException
  {
    final FrameReader frameReader = FrameReader.create(SIGNATURE);
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final CloseableIterator<Frame> frames = source.readFrames()) {
      while (frames.hasNext()) {
        try (final CursorHolder holder =
                 frameReader.makeCursorFactory(frames.next()).makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
          final Cursor cursor = holder.asCursor();
          for (; !cursor.isDone(); cursor.advance()) {
            final Map<String, Object> row = new HashMap<>();
            for (final String column : SIGNATURE.getColumnNames()) {
              final Object value = cursor.getColumnSelectorFactory().makeColumnValueSelector(column).getObject();
              row.put(column, value instanceof Object[] array ? Arrays.asList(array) : value);
            }
            rows.add(row);
          }
        }
      }
    }
    return rows;
  }

  /**
   * A complete response with the given rows, in one frame.
   */
  private Response frames(final Object[]... rows) throws IOException
  {
    return new Response(200, RemoteFrameTestUtil.response(mapper, SIGNATURE, Integer.MAX_VALUE, List.of(rows)));
  }

  /**
   * A response that ends after its first frame, with one row, as when the source fails while streaming.
   */
  private Response interrupted() throws IOException
  {
    final byte[] complete = frames(ROW).body;

    // The footer, which starts with the completion marker, stores its own length.
    final int footerLength = ByteBuffer.wrap(complete).order(ByteOrder.LITTLE_ENDIAN)
                                       .getInt(complete.length - FrameFileWriter.TRAILER_LENGTH + 2 * Integer.BYTES);
    return new Response(200, Arrays.copyOf(complete, complete.length - footerLength));
  }

  @Test
  public void testReadsValuesOfEachType() throws IOException
  {
    final long time = DateTimes.of("2020-01-01").getMillis();
    sqlResponses.add(frames(
        ROW,
        new Object[]{time + 1, null, 0L, null},
        new Object[]{time + 2, List.of("x", "y"), null, new Object[]{}}
    ));
    final List<Map<String, Object>> rows = read(source(false, null, null));

    Assertions.assertEquals(3, rows.size());
    Assertions.assertEquals(time, rows.get(0).get("__time"));
    Assertions.assertEquals("x", rows.get(0).get("a"));
    Assertions.assertEquals(1L, rows.get(0).get("flag"));
    Assertions.assertEquals(List.of(1L, 2L), rows.get(0).get("arr"));
    Assertions.assertNull(rows.get(1).get("a"));
    Assertions.assertEquals(0L, rows.get(1).get("flag"));
    Assertions.assertNull(rows.get(1).get("arr"));
    Assertions.assertEquals(List.of("x", "y"), rows.get(2).get("a"));
    Assertions.assertNull(rows.get(2).get("flag"));
    Assertions.assertEquals(List.of(), rows.get(2).get("arr"));

    final JsonNode request = sqlRequests.get(0);
    Assertions.assertEquals("frames", request.path("resultFormat").asText());
    Assertions.assertTrue(request.path("parameters").isMissingNode());
    Assertions.assertEquals("native", request.path("context").path("engine").asText());
    Assertions.assertEquals("UTC", request.path("context").path("sqlTimeZone").asText());
    Assertions.assertTrue(canceledQueries.isEmpty());

    // The client accepts gzip, as for any request, and reads the response although it is not compressed.
    Assertions.assertEquals(List.of("gzip"), acceptEncodings);
  }

  @Test
  public void testRejectsReadingFramesAsRows()
  {
    // Native batch tasks and the sampler read rows, which frames are not converted to.
    final InputRowSchema schema =
        new InputRowSchema(new TimestampSpec("__time", "auto", null), DimensionsSpec.EMPTY, ColumnsFilter.all());
    final UOE e = Assertions.assertThrows(UOE.class, () -> source(false, null, null).reader(schema, null, null));
    Assertions.assertEquals("transferFormat[frames] is supported only by SQL-based ingestion", e.getMessage());
    Assertions.assertTrue(sqlRequests.isEmpty());
  }

  @Test
  public void testBoundSplitSendsTimeRangeParameters() throws IOException
  {
    final RemoteInputSource unbound = source(true, null, null);
    Assertions.assertThrows(IllegalStateException.class, () -> read(unbound));
    final RemoteInputSource bound =
        (RemoteInputSource) unbound.withSplit(new InputSplit<>(Intervals.of("2020-01-01/2020-01-02")));
    sqlResponses.add(frames());

    // An empty range returns no frames.
    Assertions.assertTrue(read(bound).isEmpty());
    final JsonNode parameters = sqlRequests.get(0).path("parameters");
    Assertions.assertEquals("BIGINT", parameters.get(0).path("type").asText());
    Assertions.assertEquals(DateTimes.of("2020-01-01").getMillis(), parameters.get(0).path("value").asLong());
    Assertions.assertEquals(DateTimes.of("2020-01-02").getMillis(), parameters.get(1).path("value").asLong());
  }

  @Test
  public void testRetriesTransientFailuresBeforeFirstRow() throws IOException
  {
    sqlResponses.add(new Response(503, "{\"error\":\"busy\"}"));
    sqlResponses.add(new Response(200, RemoteFrameTestUtil.header(mapper, SIGNATURE)));
    sqlResponses.add(frames(ROW));
    Assertions.assertEquals(1, read(source(false, null, null)).size());
    Assertions.assertEquals(3, sqlRequests.size());
    Assertions.assertEquals(1, canceledQueries.size());
  }

  @Test
  public void testStopsRetryingAfterMaxRetries() throws IOException
  {
    // The connection allows two retries, so the third failed attempt is the last one.
    for (int i = 0; i < 3; i++) {
      sqlResponses.add(new Response(503, "{\"error\":\"busy\"}"));
    }
    sqlResponses.add(frames());
    final UncheckedIOException e = readFailure(UncheckedIOException.class);
    Assertions.assertTrue(e.getMessage().contains("HTTP status[503]"), e.getMessage());
    Assertions.assertEquals(3, sqlRequests.size());
  }

  @Test
  public void testRejectsCorruptResultsWithoutRetry() throws IOException
  {
    final byte[] header = RemoteFrameTestUtil.header(mapper, SIGNATURE);
    final byte[] corruptFrames = frames(ROW).body.clone();
    Arrays.fill(corruptFrames, header.length + 20, corruptFrames.length, (byte) 7);

    final Map<String, byte[]> corrupt = new LinkedHashMap<>();
    corrupt.put("unknown format version[60]", StringUtils.toUtf8("<html>proxy error</html>"));
    corrupt.put("invalid header length[-1]", new byte[]{1, -1, -1, -1, -1});
    corrupt.put("Unexpected character", new byte[]{1, 0, 0, 0, 1, '<'});

    // Columns are read by position, so even the planned columns in another order are rejected.
    corrupt.put(
        "columns [__time, flag, a, arr], but [__time, a, flag, arr] were planned",
        RemoteFrameTestUtil.header(
            mapper,
            RowSignature.builder()
                        .add("__time", ColumnType.LONG)
                        .add("flag", ColumnType.LONG)
                        .add("a", ColumnType.STRING)
                        .add("arr", ColumnType.LONG_ARRAY)
                        .build()
        )
    );
    corrupt.put("result is corrupt", corruptFrames);
    for (final Map.Entry<String, byte[]> response : corrupt.entrySet()) {
      final DruidException e = assertFailsWithoutRetry(new Response(200, response.getValue()));
      Assertions.assertEquals(DruidException.Category.RUNTIME_FAILURE, e.getCategory(), response.getKey());
      Assertions.assertTrue(e.getMessage().contains(response.getKey()), response.getKey() + " -> " + e.getMessage());
    }
  }

  @Test
  public void testRejectsUnexpectedTypesWithoutRetry() throws IOException
  {
    // Such a result needs another schema, so it is invalid input rather than a corrupt result.
    for (final String type : List.of("LONG", "COMPLEX<hyperUnique>", "ARRAY<STRING>", "nonsense")) {
      final byte[] header = RemoteFrameTestUtil.header(mapper, SIGNATURE);
      final byte[] json = StringUtils.toUtf8(
          StringUtils.replace(
              StringUtils.fromUtf8(Arrays.copyOfRange(header, 5, header.length)),
              "\"STRING\"",
              '"' + type + '"'
          )
      );
      final byte[] response =
          ByteBuffer.allocate(5 + json.length).put((byte) 1).putInt(json.length).put(json).array();
      final DruidException e = assertFailsWithoutRetry(new Response(200, response));
      Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory(), type);
      Assertions.assertTrue(
          e.getMessage().contains("type[" + type + "] for column[a], but type[STRING] was planned"),
          e.getMessage()
      );
    }
  }

  @Test
  public void testRejectsConvertibleTypes() throws IOException
  {
    // These values could be converted, but operators on the target would run before that, on the source's type.
    final Map<ColumnType, ColumnType> plannedToActual = Map.of(
        ColumnType.LONG, ColumnType.DOUBLE,
        ColumnType.LONG_ARRAY, ColumnType.DOUBLE_ARRAY
    );
    for (final Map.Entry<ColumnType, ColumnType> types : plannedToActual.entrySet()) {
      final RowSignature.Builder returned = RowSignature.builder();
      for (final String column : SIGNATURE.getColumnNames()) {
        final ColumnType planned = SIGNATURE.getColumnType(column).orElseThrow();
        returned.add(column, planned.equals(types.getKey()) ? types.getValue() : planned);
      }
      final DruidException e =
          assertFailsWithoutRetry(new Response(200, RemoteFrameTestUtil.header(mapper, returned.build())));
      Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
      Assertions.assertTrue(
          e.getMessage().contains("but type[" + types.getKey() + "] was planned"),
          e.getMessage()
      );
    }
  }

  private DruidException assertFailsWithoutRetry(final Response response) throws IOException
  {
    sqlRequests.clear();
    sqlResponses.clear();
    canceledQueries.clear();
    sqlResponses.add(response);

    // Would succeed if the read were retried.
    sqlResponses.add(frames());
    final DruidException e = readFailure(DruidException.class);
    Assertions.assertEquals(1, sqlRequests.size(), e.getMessage());

    // The source may still be running the query, so it is canceled.
    Assertions.assertEquals(
        List.of(sqlRequests.get(0).path("context").path("sqlQueryId").asText()),
        canceledQueries,
        e.getMessage()
    );
    return e;
  }

  @Test
  public void testReadsManyFramesBeyondTheBackpressureLimit() throws IOException
  {
    // Random text does not compress, so the transport suspends and resumes reading many times.
    final Random random = new Random(0);
    final List<Object[]> expected = new ArrayList<>();
    for (int i = 0; i < 20_000; i++) {
      expected.add(new Object[]{ROW[0], i + "-" + Long.toHexString(random.nextLong()) + random.nextLong(), 1L, null});
    }
    final byte[] body = RemoteFrameTestUtil.response(mapper, SIGNATURE, 3_000, expected);
    Assertions.assertTrue(body.length > 5 * RemoteHttpClient.StreamingResponseHandler.MAX_QUEUED_BYTES);
    sqlResponses.add(new Response(200, body));
    final List<Map<String, Object>> rows = read(source(false, null, null));
    Assertions.assertEquals(expected.size(), rows.size());
    for (int i = 0; i < rows.size(); i++) {
      Assertions.assertEquals(expected.get(i)[1], rows.get(i).get("a"));
    }
  }

  @Test
  public void testFailsWithoutRetryAfterRowsWereReturned() throws IOException
  {
    // The source stopped streaming before its completion marker, after a row was already handed out.
    sqlResponses.add(interrupted());
    sqlResponses.add(frames());

    // A relaunched reader rereads the whole range, so this failure stays retryable for MSQ.
    final UncheckedIOException e = readFailure(UncheckedIOException.class);
    Assertions.assertTrue(e.getMessage().contains("completion marker"), e.getMessage());
    Assertions.assertEquals(1, sqlRequests.size());
    Assertions.assertEquals(1, canceledQueries.size());
  }

  @Test
  public void testSerde() throws IOException
  {
    final RemoteInputSource source = source(true, List.of(Intervals.of("2020/2021")), Period.days(1));
    final InputSource roundTrip = mapper.readValue(mapper.writeValueAsString(source), InputSource.class);
    Assertions.assertEquals(source, roundTrip);
    Assertions.assertEquals(Set.of(RemoteInputSource.TYPE_KEY), roundTrip.getTypes());
  }

  /**
   * Reads the plain source and returns the failure, which the test expects.
   */
  private <T extends Throwable> T readFailure(final Class<T> type)
  {
    return Assertions.assertThrows(type, () -> read(source(false, null, null)));
  }
}
