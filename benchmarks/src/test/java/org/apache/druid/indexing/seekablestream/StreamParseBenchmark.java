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
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexing.common.task.InputRowFilter;
import org.apache.druid.indexing.input.InputRowSchemas;
import org.apache.druid.indexing.seekablestream.common.OrderedPartitionableRecord;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.RowIngestionMeters;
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
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.File;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Parses polled batches of stream records, like the run thread of a streaming task does.
 * The result is the time per record on that thread.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(StreamParseBenchmark.NUM_RECORDS)
@Warmup(iterations = 5, time = 3)
@Measurement(iterations = 10, time = 3)
@Fork(value = 1, jvmArgsAppend = {"-Xms3g", "-Xmx3g"})
public class StreamParseBenchmark
{
  public static final int NUM_RECORDS = 100_000;

  /**
   * The default of the Kafka consumer property max.poll.records.
   */
  private static final int RECORDS_PER_POLL = 500;

  private static final String JSON =
      "{\"timestamp\":\"%s\",\"country\":\"%s\",\"city\":\"%s\",\"url\":\"%s\",\"referrer\":\"%s\",\"browser\":\"%s\","
      + "\"userId\":\"%s\",\"sessionId\":\"%s\",\"status\":%d,\"latencyMs\":%d,\"bytes\":%d,\"price\":%s}";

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

  @Param({"json", "csv"})
  private String format;

  /**
   * Number of threads that work ahead of the run thread.
   */
  @Param({"0", "1", "4"})
  private int helpers;

  private List<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> polls;
  private Supplier<StreamChunkReader<ByteEntity>> createReader;
  private HelperThreadPool helperThreadPool;

  @Setup
  public void setup()
  {
    final boolean isJson = "json".equals(format);
    final Random random = new Random(1);
    polls = new ArrayList<>();
    for (int i = 0; i < NUM_RECORDS; i++) {
      if (i % RECORDS_PER_POLL == 0) {
        polls.add(new ArrayList<>());
      }
      final String record = StringUtils.format(
          isJson ? JSON : "%s,%s,%s,%s,%s,%s,%s,%s,%d,%d,%d,%s",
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
      );
      polls.get(i / RECORDS_PER_POLL).add(
          new OrderedPartitionableRecord<>("stream", 0, (long) i, List.of(new ByteEntity(StringUtils.toUtf8(record))))
      );
    }

    final List<String> columns = new ArrayList<>(List.of("timestamp"));
    columns.addAll(DIMENSIONS_SPEC.getDimensionNames());
    final InputFormat inputFormat = isJson
                                    ? new JsonInputFormat(null, null, null, null, null)
                                    : new CsvInputFormat(columns, null, null, false, 0, null);
    final TimestampSpec timestampSpec = new TimestampSpec("timestamp", "iso", null);
    final RowIngestionMeters meters = new SimpleRowIngestionMeters();
    helperThreadPool = new HelperThreadPool(helpers);
    createReader = () -> new StreamChunkReader<>(
        inputFormat,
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
        TransformSpec.NONE,
        new File(System.getProperty("java.io.tmpdir")),
        InputRowFilter.allowAll(),
        meters,
        new ParseExceptionHandler(meters, false, 0, 0)
    );
  }

  /**
   * Only parsing.
   */
  @Benchmark
  public void parse(final Blackhole blackhole) throws Exception
  {
    parseAll(row -> blackhole.consume(row.getTimestampFromEpoch()));
  }

  /**
   * Parsing, and adding the rows to an in-memory index.
   */
  @Benchmark
  public void parseAndAdd(final Blackhole blackhole) throws Exception
  {
    try (IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            new IncrementalIndexSchema.Builder().withDimensionsSpec(DIMENSIONS_SPEC).withRollup(false).build()
        )
        .setMaxRowCount(NUM_RECORDS)
        .build()) {
      parseAll(row -> blackhole.consume(index.add(row).getRowCount()));
    }
  }

  private void parseAll(final Consumer<InputRow> consumer) throws Exception
  {
    final Iterator<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> remainingPolls = polls.iterator();
    final Supplier<List<OrderedPartitionableRecord<Integer, Long, ByteEntity>>> poll =
        () -> remainingPolls.hasNext() ? remainingPolls.next() : List.of();
    try (StreamReadAhead<Integer, Long, ByteEntity> readAhead =
             new StreamReadAhead<>(createReader.get(), helperThreadPool, createReader, numRecords -> poll.get())) {
      List<OrderedPartitionableRecord<Integer, Long, ByteEntity>> records = readAhead.getRecords(poll::get);
      while (!records.isEmpty()) {
        for (final OrderedPartitionableRecord<Integer, Long, ByteEntity> record : records) {
          readAhead.parse(record, false).forEach(consumer);
        }
        records = readAhead.getRecords(poll::get);
      }
    }
  }
}
