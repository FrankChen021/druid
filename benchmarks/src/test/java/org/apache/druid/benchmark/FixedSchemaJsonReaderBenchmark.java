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

package org.apache.druid.benchmark;

import com.google.common.collect.ImmutableList;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexing.input.InputRowSchemas;
import org.apache.druid.indexing.seekablestream.SettableByteEntity;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.transform.TransformSpec;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Measures reading JSON records with {@link JsonInputFormat} when the ingestion spec lists its dimensions,
 * and then reading every column of the spec from the rows, like an incremental index does.
 *
 * <ul>
 * <li>{@link #readRecords} has one record per entity, which is what streaming ingestion does.</li>
 * <li>{@link #readLines} has all records in one newline-delimited entity, which is what batch ingestion does.</li>
 * </ul>
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(FixedSchemaJsonReaderBenchmark.NUM_ROWS)
@Warmup(iterations = 4, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 2)
public class FixedSchemaJsonReaderBenchmark
{
  static final int NUM_ROWS = 4096;

  private static final List<String> DIMENSIONS = ImmutableList.of(
      "country",
      "city",
      "url",
      "referrer",
      "browser",
      "device",
      "userId",
      "sessionId",
      "status",
      "latencyMs",
      "bytes",
      "price"
  );

  /**
   * compact: every field is used. wide: the same fields, and five times as many fields that the spec does not use.
   */
  @Param({"compact", "wide"})
  private String records;

  private byte[][] payloads;
  private SettableByteEntity<ByteEntity> recordSource;
  private InputEntityReader recordReader;
  private InputEntityReader lineReader;

  @Setup
  public void setup() throws IOException
  {
    final Random random = new Random(0);
    final ByteArrayOutputStream lines = new ByteArrayOutputStream();
    payloads = new byte[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      payloads[i] = StringUtils.toUtf8(makeRecord(random, "wide".equals(records)));
      lines.write(payloads[i]);
      lines.write('\n');
    }

    final TimestampSpec timestampSpec = new TimestampSpec("timestamp", "millis", null);
    final DimensionsSpec dimensionsSpec = new DimensionsSpec(DimensionsSpec.getDefaultSchemas(DIMENSIONS));
    final InputRowSchema schema = new InputRowSchema(
        timestampSpec,
        dimensionsSpec,
        InputRowSchemas.createColumnsFilter(
            timestampSpec,
            dimensionsSpec,
            TransformSpec.NONE,
            new AggregatorFactory[0]
        )
    );

    final JsonInputFormat format = new JsonInputFormat(null, null, null, null, null);
    recordSource = new SettableByteEntity<>();
    recordReader = format.withLineSplittable(false).createReader(schema, recordSource, null);
    lineReader = format.withLineSplittable(true).createReader(schema, new ByteEntity(lines.toByteArray()), null);
  }

  @Benchmark
  public void readRecords(final Blackhole blackhole) throws IOException
  {
    int numRows = 0;
    for (final byte[] payload : payloads) {
      recordSource.setEntity(new ByteEntity(payload));
      numRows += readAll(recordReader, blackhole);
    }
    checkNumRows(numRows);
  }

  @Benchmark
  public void readLines(final Blackhole blackhole) throws IOException
  {
    checkNumRows(readAll(lineReader, blackhole));
  }

  private static int readAll(final InputEntityReader reader, final Blackhole blackhole) throws IOException
  {
    int numRows = 0;
    try (final CloseableIterator<InputRow> rows = reader.read()) {
      while (rows.hasNext()) {
        final InputRow row = rows.next();
        blackhole.consume(row.getTimestampFromEpoch());
        for (final String dimension : row.getDimensions()) {
          blackhole.consume(row.getRaw(dimension));
        }
        numRows++;
      }
    }
    return numRows;
  }

  private static void checkNumRows(final int numRows)
  {
    if (numRows != NUM_ROWS) {
      throw new ISE("Expected [%d] rows, got [%d]", NUM_ROWS, numRows);
    }
  }

  private static String makeRecord(final Random random, final boolean wide)
  {
    final StringBuilder json = new StringBuilder("{");
    json.append("\"timestamp\":").append(1_767_225_600_000L + random.nextInt(86_400_000));
    for (int i = 0; i < DIMENSIONS.size(); i++) {
      if (wide) {
        appendUnusedFields(json, random, i);
      }
      json.append(",\"").append(DIMENSIONS.get(i)).append("\":");
      switch (DIMENSIONS.get(i)) {
        case "url":
          json.append("\"/products/category").append(random.nextInt(100)).append("/item?id=")
              .append(random.nextInt(100_000)).append('"');
          break;
        case "referrer":
          json.append("\"https://site").append(random.nextInt(1000)).append(".example/some/landing/page\"");
          break;
        case "userId":
          json.append("\"u").append(random.nextInt(500_000)).append('"');
          break;
        case "sessionId":
          json.append(StringUtils.format("\"%016x\"", random.nextLong()));
          break;
        case "status":
          json.append(random.nextInt(10) == 0 ? 500 : 200);
          break;
        case "latencyMs":
          json.append(random.nextInt(1000));
          break;
        case "bytes":
          json.append(random.nextInt(1_000_000));
          break;
        case "price":
          json.append(random.nextInt(100_000) / 100.0);
          break;
        default:
          json.append("\"value").append(random.nextInt(200)).append('"');
      }
    }
    return json.append('}').toString();
  }

  /**
   * Appends three strings, a number and an object with two fields.
   */
  private static void appendUnusedFields(final StringBuilder json, final Random random, final int group)
  {
    for (int i = 0; i < 3; i++) {
      json.append(",\"unused_string_").append(group).append('_').append(i).append("\":\"some unused text ")
          .append(random.nextInt(100_000)).append('"');
    }
    json.append(",\"unused_number_").append(group).append("\":").append(random.nextInt(1_000_000));
    json.append(",\"unused_object_").append(group).append("\":{\"id\":").append(random.nextInt(1_000_000))
        .append(",\"name\":\"name").append(random.nextInt(1000)).append("\"}");
  }
}
