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

import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FileEntity;
import org.apache.druid.data.input.impl.InputEntityIteratingReader;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.data.input.impl.systemfield.SystemFieldDecoratorFactory;
import org.apache.druid.indexing.input.InputRowSchemas;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

/**
 * Reads the rows of a text file, like the ingest thread of a batch task does.
 * The result is the time per row on that thread.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(TextFileParseBenchmark.NUM_ROWS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 3)
@Fork(value = 1, jvmArgsAppend = {"-Xms3g", "-Xmx3g"})
public class TextFileParseBenchmark
{
  public static final int NUM_ROWS = 200_000;

  private static final String JSON =
      "{\"timestamp\":\"%s\",\"country\":\"%s\",\"city\":\"%s\",\"url\":\"%s\",\"referrer\":\"%s\",\"browser\":\"%s\","
      + "\"userId\":\"%s\",\"sessionId\":\"%s\",\"status\":%d,\"latencyMs\":%d,\"bytes\":%d,\"price\":%s}\n";

  private static final DimensionsSpec DIMENSIONS_SPEC = new DimensionsSpec(
      List.<DimensionSchema>of(
          new StringDimensionSchema("country"),
          new StringDimensionSchema("city"),
          new StringDimensionSchema("url"),
          new StringDimensionSchema("referrer"),
          new StringDimensionSchema("browser"),
          new StringDimensionSchema("userId"),
          new StringDimensionSchema("sessionId"),
          new LongDimensionSchema("status"),
          new LongDimensionSchema("latencyMs"),
          new LongDimensionSchema("bytes"),
          new DoubleDimensionSchema("price")
      )
  );

  @Param({"json", "json.gz", "csv"})
  private String format;

  /**
   * Number of threads that parse lines ahead.
   */
  @Param({"0", "1", "4"})
  private int helpers;

  private HelperThreadPool helperThreadPool;
  private File file;
  private InputFormat inputFormat;

  @Setup
  public void setup() throws IOException
  {
    helperThreadPool = new HelperThreadPool(helpers);
    final boolean isJson = format.startsWith("json");
    final List<String> columns = new ArrayList<>(List.of("timestamp"));
    columns.addAll(DIMENSIONS_SPEC.getDimensionNames());
    inputFormat = isJson
                  ? new JsonInputFormat(null, null, null, null, null)
                  : new CsvInputFormat(columns, null, null, false, 0, null);

    file = File.createTempFile("TextFileParseBenchmark", "." + format);
    final Random random = new Random(1);
    try (OutputStream fileOut = new FileOutputStream(file);
         OutputStream out = format.endsWith(".gz") ? new GZIPOutputStream(fileOut) : fileOut;
         BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))) {
      for (int i = 0; i < NUM_ROWS; i++) {
        writer.write(
            StringUtils.format(
                isJson ? JSON : "%s,%s,%s,%s,%s,%s,%s,%s,%d,%d,%d,%s\n",
                DateTimes.utc(1767225600000L + random.nextInt(86_400_000)),
                "country" + random.nextInt(200),
                "city" + random.nextInt(5_000),
                "/path/of/the/page/" + random.nextInt(50_000),
                "https://referrer.example/" + random.nextInt(10_000),
                "browser" + random.nextInt(20),
                "user" + random.nextInt(500_000),
                Long.toHexString(random.nextLong()),
                200 + random.nextInt(5),
                random.nextInt(1_000),
                random.nextInt(200_000),
                random.nextInt(50_000) / 100.0
            )
        );
      }
    }
  }

  @TearDown
  public void tearDown()
  {
    file.delete();
  }

  /**
   * Only parsing, and reading the values of all columns.
   */
  @Benchmark
  public void parse(final Blackhole blackhole) throws IOException
  {
    final List<String> dimensions = DIMENSIONS_SPEC.getDimensionNames();
    try (CloseableIterator<InputRow> rows = readRows()) {
      while (rows.hasNext()) {
        final InputRow row = rows.next();
        blackhole.consume(row.getTimestampFromEpoch());
        for (final String dimension : dimensions) {
          blackhole.consume(row.getRaw(dimension));
        }
      }
    }
  }

  /**
   * Parsing, and adding the rows to an in-memory index.
   */
  @Benchmark
  public void parseAndAdd(final Blackhole blackhole) throws IOException
  {
    try (IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            new IncrementalIndexSchema.Builder().withDimensionsSpec(DIMENSIONS_SPEC).withRollup(false).build()
        )
        .setMaxRowCount(NUM_ROWS)
        .build();
         CloseableIterator<InputRow> rows = readRows()) {
      while (rows.hasNext()) {
        blackhole.consume(index.add(rows.next()).getRowCount());
      }
    }
  }

  private CloseableIterator<InputRow> readRows()
  {
    final TimestampSpec timestampSpec = new TimestampSpec("timestamp", "iso", null);
    return new InputEntityIteratingReader(
        new InputRowSchema(
            timestampSpec,
            DIMENSIONS_SPEC,
            InputRowSchemas.createColumnsFilter(
                timestampSpec,
                DIMENSIONS_SPEC,
                TransformSpec.NONE,
                new AggregatorFactory[0]
            )
        ),
        inputFormat,
        CloseableIterators.withEmptyBaggage(List.of(new FileEntity(file)).iterator()),
        SystemFieldDecoratorFactory.NONE,
        file.getParentFile(),
        helperThreadPool
    ).read(new SimpleRowIngestionMeters());
  }
}
