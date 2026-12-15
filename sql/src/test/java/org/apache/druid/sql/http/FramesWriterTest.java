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
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.allocation.ArenaMemoryAllocatorFactory;
import org.apache.druid.frame.file.FrameFile;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.aggregation.SerializablePairLongLongComplexMetricSerde;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesSerde;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.nested.NestedDataComplexTypeSerde;
import org.apache.druid.segment.nested.StructuredData;
import org.apache.druid.segment.serde.ComplexMetrics;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

public class FramesWriterTest
{
  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();

  /**
   * Small frames, so tests can fill a frame, or exceed the maximum frame size, without large values.
   */
  private static final int FRAME_SIZE = 10_000;
  private static final int MAX_FRAME_SIZE = 40_000;

  @TempDir
  File temporaryDir;

  /**
   * Number of frame writers created, each of which allocates a whole arena.
   */
  private int numFrameWriters;

  @BeforeAll
  public static void setUpClass()
  {
    ComplexMetrics.registerSerde(HyperUniquesSerde.TYPE_NAME, new HyperUniquesSerde());
    ComplexMetrics.registerSerde(NestedDataComplexTypeSerde.TYPE_NAME, NestedDataComplexTypeSerde.INSTANCE);
  }

  @Test
  public void testRoundTrip() throws Exception
  {
    final RowSignature signature =
        RowSignature.builder()
                    .add("t", ColumnType.LONG)
                    .add("b", ColumnType.LONG)
                    .add("s", ColumnType.STRING)
                    .add("mv", ColumnType.STRING)
                    .add("d", ColumnType.DOUBLE)
                    .add("f", ColumnType.FLOAT)
                    .add("la", ColumnType.LONG_ARRAY)
                    .add("sa", ColumnType.STRING_ARRAY)
                    .add("c", ColumnType.ofComplex(HyperUniquesSerde.TYPE_NAME))
                    .build();

    final HyperLogLogCollector collector = HyperLogLogCollector.makeLatestCollector();
    collector.add(new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});

    final byte[] bytes = write(
        signature,
        ImmutableList.of(
            Arrays.asList(946684800000L, true, "a", ImmutableList.of("x", "y"), 1.5, 2.5f, ImmutableList.of(1L, 2L), ImmutableList.of("p", "q"), collector),
            Arrays.asList(946771200000L, false, "", "z", -1.0, 0f, Collections.emptyList(), null, null),
            Arrays.asList(null, null, null, null, null, null, null, null, null)
        )
    );

    final FramesTestUtil.Response response = FramesTestUtil.decode(bytes, JSON_MAPPER);
    Assertions.assertEquals(1, response.getNumFrames());

    final List<List<Object>> rows = response.getRows();
    Assertions.assertEquals(3, rows.size());

    // Booleans are stored as 1 and 0, like SQL BOOLEAN values in other result formats' typed columns.
    Assertions.assertEquals(
        Arrays.asList(946684800000L, 1L, "a", ImmutableList.of("x", "y"), 1.5, 2.5f, Arrays.asList(1L, 2L), Arrays.asList("p", "q")),
        normalize(rows.get(0)).subList(0, 8)
    );
    Assertions.assertEquals(
        collector.estimateCardinality(),
        ((HyperLogLogCollector) rows.get(0).get(8)).estimateCardinality()
    );
    Assertions.assertEquals(
        Arrays.asList(946771200000L, 0L, "", "z", -1.0, 0f, Collections.emptyList(), null, null),
        normalize(rows.get(1))
    );
    Assertions.assertEquals(Arrays.asList(null, null, null, null, null, null, null, null, null), normalize(rows.get(2)));
  }

  @Test
  public void testHeader() throws Exception
  {
    final RowSignature signature =
        RowSignature.builder()
                    .add("t", ColumnType.LONG)
                    .add("c", ColumnType.ofComplex(HyperUniquesSerde.TYPE_NAME))
                    .build();

    final FramesTestUtil.Response response =
        FramesTestUtil.decode(write(signature, Collections.emptyList()), JSON_MAPPER);

    // writeHeaderFromRowSignature has no SQL types, so the header leaves out sqlType.
    Assertions.assertEquals(
        ImmutableMap.of(
            "frameType", "ROW_BASED_V2",
            "columns", ImmutableList.of(
                ImmutableMap.of("name", "t", "type", "LONG"),
                ImmutableMap.of("name", "c", "type", "COMPLEX<hyperUnique>")
            )
        ),
        response.getHeader()
    );
    Assertions.assertEquals(0, response.getNumFrames());
    Assertions.assertEquals(Collections.emptyList(), response.getRows());
  }

  @Test
  public void testMultipleFrames() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();

    // Each value takes a third of a frame, so ten rows need several frames.
    final List<List<Object>> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      rows.add(Collections.singletonList(StringUtils.format("%d%s", i, Strings.repeat("x", FRAME_SIZE / 3))));
    }

    final FramesTestUtil.Response response = FramesTestUtil.decode(write(signature, rows), JSON_MAPPER);
    Assertions.assertTrue(response.getNumFrames() > 1, "numFrames = " + response.getNumFrames());
    Assertions.assertEquals(rows, response.getRows());
  }

  @Test
  public void testAllocatesOnlyFramesThatAreWritten() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();

    Assertions.assertEquals(
        1,
        FramesTestUtil.decode(write(signature, ImmutableList.of(Collections.singletonList("a"))), JSON_MAPPER)
                      .getNumFrames()
    );
    Assertions.assertEquals(1, numFrameWriters);

    // Two of these rows do not fit in one frame, so each gets its own.
    numFrameWriters = 0;
    final String value = Strings.repeat("x", FRAME_SIZE * 2 / 3);
    final List<List<Object>> rows = Collections.nCopies(3, Collections.singletonList(value));
    Assertions.assertEquals(3, FramesTestUtil.decode(write(signature, rows), JSON_MAPPER).getNumFrames());
    Assertions.assertEquals(3, numFrameWriters);
  }

  @Test
  public void testRowLargerThanFrame() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();

    // The second row needs a frame larger than FRAME_SIZE, but within MAX_FRAME_SIZE.
    // The first row goes in its own frame, and the third row fits in the enlarged frame after the second.
    final List<List<Object>> rows = ImmutableList.of(
        Collections.singletonList("small"),
        Collections.singletonList(Strings.repeat("x", FRAME_SIZE * 2)),
        Collections.singletonList("small again")
    );

    final FramesTestUtil.Response response = FramesTestUtil.decode(write(signature, rows), JSON_MAPPER);
    Assertions.assertEquals(rows, response.getRows());
    Assertions.assertEquals(2, response.getNumFrames());
  }

  @Test
  public void testRowLargerThanMaxFrame()
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();
    final List<List<Object>> rows =
        ImmutableList.of(Collections.singletonList(Strings.repeat("x", MAX_FRAME_SIZE + 1)));

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> write(signature, rows));
    Assertions.assertEquals(DruidException.Category.CAPACITY_EXCEEDED, e.getCategory());
    Assertions.assertEquals(
        "Row is larger than the maximum frame size of [40,000] bytes for resultFormat[frames]",
        e.getMessage()
    );
  }

  @Test
  public void testIncompleteResponseHasNoFooter() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();
    final ByteArrayOutputStream out = new ByteArrayOutputStream();

    // A query that fails after the response starts closes the writer without writeResponseEnd.
    // Two of these rows do not fit in one frame, so frames are written before the failure.
    try (final FramesWriter writer = makeWriter(out)) {
      writer.writeResponseStart();
      writer.writeHeaderFromRowSignature(signature, false);
      final int headerSize = out.size();
      for (int i = 0; i < 3; i++) {
        writeRow(writer, signature, Collections.singletonList(makeIncompressibleString(i, FRAME_SIZE * 2 / 3)));
      }
      Assertions.assertTrue(out.size() > headerSize + FRAME_SIZE / 3, "size = " + out.size());
    }

    final ISE e = Assertions.assertThrows(
        ISE.class,
        () -> FramesTestUtil.decode(out.toByteArray(), JSON_MAPPER)
    );
    Assertions.assertTrue(e.getMessage().contains("Incomplete or missing frame"), e.getMessage());
    Assertions.assertThrows(Exception.class, () -> openFrameFile(FramesTestUtil.frameFileBytes(out.toByteArray())));
  }

  @Test
  public void testFooter() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();
    final byte[] frameFile = FramesTestUtil.frameFileBytes(
        write(signature, ImmutableList.of(Collections.singletonList("a"), Collections.singletonList("b")))
    );

    Assertions.assertEquals(1, openFrameFile(frameFile));

    // Readers of a complete file validate its footer, so losing even the last byte is detected.
    Assertions.assertThrows(
        Exception.class,
        () -> openFrameFile(Arrays.copyOf(frameFile, frameFile.length - 1))
    );
  }

  @Test
  public void testColumnsNamedTime() throws Exception
  {
    // "__time" can be the alias of any expression, so it can be null, or not a timestamp at all.
    for (final ColumnType type : ImmutableList.of(ColumnType.LONG, ColumnType.STRING)) {
      final RowSignature signature = RowSignature.builder().add("__time", type).build();
      final List<List<Object>> rows = ImmutableList.of(
          Collections.singletonList(null),
          Collections.singletonList(type.equals(ColumnType.LONG) ? 5L : "a")
      );
      Assertions.assertEquals(rows, FramesTestUtil.decode(write(signature, rows), JSON_MAPPER).getRows());
    }
  }

  @Test
  public void testComplexValueOfWrongClass()
  {
    final RowSignature signature =
        RowSignature.builder().add("c", ColumnType.ofComplex(HyperUniquesSerde.TYPE_NAME)).build();

    // A scan query returns complex values to the Broker as JSON, which arrives here as a string.
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> write(signature, ImmutableList.of(Collections.singletonList("AQAAAEAAAA==")))
    );
    Assertions.assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
    Assertions.assertTrue(
        e.getMessage().startsWith(
            "Column[c] of type[COMPLEX<hyperUnique>] has a value of class[java.lang.String],"
            + " which resultFormat[frames] cannot write."
        ),
        e.getMessage()
    );
  }

  @Test
  public void testNonNumericValueInNumericColumn()
  {
    // An aggregation that is not finalized returns its intermediate object in a column whose type is numeric.
    // The frame writer itself would store such a value as null.
    final HyperLogLogCollector collector = HyperLogLogCollector.makeLatestCollector();
    for (final ColumnType type : ImmutableList.of(ColumnType.LONG, ColumnType.DOUBLE, ColumnType.FLOAT)) {
      final RowSignature signature = RowSignature.builder().add("n", type).build();
      final DruidException e = Assertions.assertThrows(
          DruidException.class,
          () -> write(signature, ImmutableList.of(Collections.singletonList(collector)))
      );
      Assertions.assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
      Assertions.assertTrue(e.getMessage().startsWith("Column[n] of type[" + type + "] has a value of"), e.getMessage());
    }
  }

  @Test
  public void testSerializedComplexValue() throws Exception
  {
    // Some aggregators, such as bloom filters, return their results as serialized bytes.
    final HyperLogLogCollector collector = HyperLogLogCollector.makeLatestCollector();
    collector.add(new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});
    final ByteBuffer buffer = ByteBuffer.wrap(collector.toByteArray());
    final RowSignature signature =
        RowSignature.builder().add("c", ColumnType.ofComplex(HyperUniquesSerde.TYPE_NAME)).build();

    final FramesTestUtil.Response response = FramesTestUtil.decode(
        write(signature, ImmutableList.of(Collections.singletonList(buffer))),
        JSON_MAPPER
    );
    Assertions.assertEquals(collector, response.getRows().get(0).get(0));
    Assertions.assertEquals(0, buffer.position());
  }

  @Test
  public void testComplexValueThatCannotBeRestored()
  {
    final String typeName = SerializablePairLongLongComplexMetricSerde.TYPE_NAME;
    ComplexMetrics.registerSerde(typeName, new SerializablePairLongLongComplexMetricSerde());
    final RowSignature signature = RowSignature.builder().add("c", ColumnType.ofComplex(typeName)).build();
    // Pairs are restored from maps, but this one has no timestamp.
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> write(signature, ImmutableList.of(Collections.singletonList(Collections.singletonMap("rhs", 1))))
    );
    Assertions.assertEquals(DruidException.Category.UNSUPPORTED, e.getCategory());
    Assertions.assertTrue(
        e.getMessage().startsWith("Column[c] of type[COMPLEX<serializablePairLongLong>] has a value of class["),
        e.getMessage()
    );
    Assertions.assertNotNull(e.getCause());
  }

  @Test
  public void testPrefix() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("n", ColumnType.LONG).build();
    final byte[] bytes = write(signature, Collections.emptyList());

    final byte[] json = StringUtils.toUtf8(
        "{\"frameType\":\"ROW_BASED_V2\",\"columns\":[{\"name\":\"n\",\"type\":\"LONG\"}]}"
    );
    Assertions.assertArrayEquals(
        new byte[]{0x01, 0, 0, 0, (byte) json.length},
        Arrays.copyOf(bytes, 5)
    );
    Assertions.assertArrayEquals(json, Arrays.copyOfRange(bytes, 5, 5 + json.length));
  }

  @Test
  public void testValueThatCannotBeWritten()
  {
    final Number unreadable = new AtomicLong()
    {
      @Override
      public long longValue()
      {
        throw new IllegalStateException("unreadable");
      }
    };
    final RowSignature signature = RowSignature.builder().add("n", ColumnType.LONG).build();
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> write(signature, ImmutableList.of(Collections.singletonList(unreadable)))
    );
    // The error has the SQL name of the column, not the positional name used in frames.
    Assertions.assertEquals("Cannot write column[n] in resultFormat[frames]: unreadable", e.getMessage());
  }

  @Test
  public void testResponseStartsWithFirstCompleteFrame() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("s", ColumnType.STRING).build();
    final List<Object> row = Collections.singletonList(Strings.repeat("x", FRAME_SIZE * 2 / 3));
    final ByteArrayOutputStream out = new ByteArrayOutputStream();

    try (final FramesWriter writer = makeWriter(out)) {
      writer.writeResponseStart();
      writer.writeHeaderFromRowSignature(signature, false);
      writeRow(writer, signature, row);

      // Until something is written, an error can still replace the response.
      Assertions.assertFalse(writer.isResponseStarted());
      Assertions.assertEquals(0, out.size());

      // The second row does not fit in the first frame, so the first frame is written.
      writeRow(writer, signature, row);
      Assertions.assertTrue(writer.isResponseStarted());
      Assertions.assertTrue(out.size() > 0);
    }
  }

  @Test
  public void testUnknownComplexType()
  {
    final RowSignature signature = RowSignature.builder().add("c", ColumnType.ofComplex("nonexistent")).build();

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> write(signature, Collections.emptyList())
    );
    Assertions.assertEquals(
        "Column[c] has type[COMPLEX<nonexistent>], which resultFormat[frames] does not support",
        e.getMessage()
    );
  }

  @Test
  public void testUnsupportedArrayType()
  {
    final RowSignature signature =
        RowSignature.builder().add("a", ColumnType.ofArray(ColumnType.ofComplex(HyperUniquesSerde.TYPE_NAME))).build();

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> write(signature, Collections.emptyList())
    );
    Assertions.assertEquals(
        "Column[a] has type[ARRAY<COMPLEX<hyperUnique>>], which resultFormat[frames] does not support",
        e.getMessage()
    );
  }

  @Test
  public void testJsonValues() throws Exception
  {
    final RowSignature signature = RowSignature.builder().add("j", ColumnType.NESTED_DATA).build();

    // JSON values can reach the Broker as plain maps or primitives rather than StructuredData.
    final List<List<Object>> rows = ImmutableList.of(
        Collections.singletonList(ImmutableMap.of("a", 1L, "b", ImmutableList.of("x"))),
        Collections.singletonList("text"),
        Collections.singletonList(StructuredData.wrap(2L))
    );

    final FramesTestUtil.Response response = FramesTestUtil.decode(write(signature, rows), JSON_MAPPER);
    final List<Object> decodedValues = new ArrayList<>();
    for (final List<Object> row : response.getRows()) {
      Assertions.assertInstanceOf(StructuredData.class, row.get(0));
      decodedValues.add(StructuredData.unwrap(row.get(0)));
    }

    // Compare as JSON, since numbers in decoded maps may come back as a different Number class.
    Assertions.assertEquals(
        "[{\"a\":1,\"b\":[\"x\"]},\"text\",2]",
        JSON_MAPPER.writeValueAsString(decodedValues)
    );
  }

  @Test
  public void testRowBeforeHeader()
  {
    final FramesWriter writer = makeWriter(new ByteArrayOutputStream());
    Assertions.assertThrows(DruidException.class, writer::writeRowStart);
  }

  /**
   * Opens a frame file, which validates its footer, and returns its number of frames.
   */
  private int openFrameFile(final byte[] bytes) throws IOException
  {
    final File file = File.createTempFile("frames", null, temporaryDir);
    Files.write(file.toPath(), bytes);
    try (final FrameFile frameFile = FrameFile.open(file, null)) {
      return frameFile.numFrames();
    }
  }

  private static String makeIncompressibleString(final int seed, final int length)
  {
    final Random random = new Random(seed);
    final StringBuilder sb = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      sb.append((char) ('!' + random.nextInt(90)));
    }
    return sb.toString();
  }

  private FramesWriter makeWriter(final ByteArrayOutputStream out)
  {
    return new FramesWriter(
        out,
        JSON_MAPPER,
        FrameType.ROW_BASED_V2,
        FRAME_SIZE,
        MAX_FRAME_SIZE,
        frameSize -> {
          numFrameWriters++;
          return new ArenaMemoryAllocatorFactory(frameSize);
        }
    );
  }

  private byte[] write(final RowSignature signature, final List<List<Object>> rows) throws IOException
  {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (final FramesWriter writer = makeWriter(out)) {
      writer.writeResponseStart();
      writer.writeHeaderFromRowSignature(signature, false);
      for (final List<Object> row : rows) {
        writeRow(writer, signature, row);
      }
      writer.writeResponseEnd();
    }
    return out.toByteArray();
  }

  private static void writeRow(final FramesWriter writer, final RowSignature signature, final List<Object> row)
      throws IOException
  {
    writer.writeRowStart();
    for (int i = 0; i < row.size(); i++) {
      writer.writeRowField(signature.getColumnName(i), row.get(i));
    }
    writer.writeRowEnd();
  }

  /**
   * Converts arrays read from frames to lists, so rows can be compared with {@link Assertions#assertEquals}.
   */
  private static List<Object> normalize(final List<Object> row)
  {
    final List<Object> normalized = new ArrayList<>(row.size());
    for (@Nullable final Object value : row) {
      normalized.add(value instanceof Object[] ? Arrays.asList((Object[]) value) : value);
    }
    return normalized;
  }
}
