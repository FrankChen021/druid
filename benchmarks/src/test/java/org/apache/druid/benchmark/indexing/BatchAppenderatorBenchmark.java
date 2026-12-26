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

package org.apache.druid.benchmark.indexing;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.OperatingSystemMXBean;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.ListBasedInputRow;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexMergerV9;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.incremental.AppendableIndexSpec;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.indexing.TuningConfig;
import org.apache.druid.segment.loading.DataSegmentPusher;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.segment.realtime.SegmentGenerationMetrics;
import org.apache.druid.segment.realtime.appenderator.Appenderator;
import org.apache.druid.segment.realtime.appenderator.AppenderatorConfig;
import org.apache.druid.segment.realtime.appenderator.Appenderators;
import org.apache.druid.segment.realtime.appenderator.SegmentIdWithShardSpec;
import org.apache.druid.segment.realtime.appenderator.SegmentsAndCommitMetadata;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Builds one segment without rollup from rows, the way batch tasks do it. An iteration is one segment.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(value = 1, jvmArgsAppend = {"-Xms3g", "-Xmx3g", "-XX:MaxDirectMemorySize=1g"})
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.MILLISECONDS)
public class BatchAppenderatorBenchmark
{
  private static final Interval INTERVAL = Intervals.of("2020-01-01/P1D");
  private static final List<DimensionSchema> DIMENSIONS = List.of(
      new StringDimensionSchema("country"),
      new StringDimensionSchema("city"),
      new StringDimensionSchema("url"),
      new StringDimensionSchema("referrer"),
      new StringDimensionSchema("browser"),
      new StringDimensionSchema("device"),
      new StringDimensionSchema("userId"),
      new StringDimensionSchema("sessionId"),
      new LongDimensionSchema("status"),
      new LongDimensionSchema("latencyMs"),
      new LongDimensionSchema("bytes"),
      new DoubleDimensionSchema("price")
  );
  private static final int[] STRING_CARDINALITIES = {200, 5_000, 50_000, 10_000, 20, 50, 500_000, 2_000_000_000};

  @Param({"1000000"})
  private int numRows;

  /**
   * The highest value means that only memory limits the number of rows.
   */
  @Param({"100000", "2147483647"})
  private int maxRowsInMemory;

  private List<InputRow> rows;
  private File tempDir;

  @AuxCounters(AuxCounters.Type.EVENTS)
  @State(Scope.Thread)
  public static class CpuTime
  {
    public double cpuMillis;

    private long startNanos;

    @Setup(Level.Iteration)
    public void setup()
    {
      cpuMillis = 0;
      startNanos = processCpuNanos();
    }

    private void stop()
    {
      cpuMillis = (processCpuNanos() - startNanos) / 1e6;
    }

    private static long processCpuNanos()
    {
      return ((OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
    }
  }

  @Setup
  public void setup()
  {
    tempDir = FileUtils.createTempDir("batch-appenderator-benchmark");

    final Random random = new Random(0);
    final RowSignature.Builder signatureBuilder = RowSignature.builder();
    final List<String> dimensionNames = new ArrayList<>();
    for (final DimensionSchema dimension : DIMENSIONS) {
      signatureBuilder.add(dimension.getName(), dimension.getColumnType());
      dimensionNames.add(dimension.getName());
    }
    final RowSignature signature = signatureBuilder.build();
    rows = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      final List<Object> values = new ArrayList<>(DIMENSIONS.size());
      for (int j = 0; j < STRING_CARDINALITIES.length; j++) {
        values.add(StringUtils.format("%s-%d", dimensionNames.get(j), random.nextInt(STRING_CARDINALITIES[j])));
      }
      values.add(random.nextInt(10) == 0 ? 500L : 200L);
      values.add((long) random.nextInt(10_000));
      values.add((long) random.nextInt(1_000_000));
      values.add(random.nextInt(100_000) / 100.0);
      final DateTime timestamp = DateTimes.utc(INTERVAL.getStartMillis() + random.nextInt(86_400_000));
      rows.add(new ListBasedInputRow(signature, timestamp, dimensionNames, values));
    }
  }

  @TearDown
  public void tearDown() throws IOException
  {
    FileUtils.deleteDirectory(tempDir);
  }

  @Benchmark
  public SegmentsAndCommitMetadata buildSegment(CpuTime cpuTime) throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final IndexIO indexIO = new IndexIO(objectMapper, ColumnConfig.DEFAULT);
    final SegmentWriteOutMediumFactory writeOutMediumFactory = OffHeapMemorySegmentWriteOutMediumFactory.instance();
    final RowIngestionMeters meters = new SimpleRowIngestionMeters();
    final DataSchema dataSchema =
        DataSchema.builder()
                  .withDataSource("benchmark")
                  .withTimestamp(new TimestampSpec("time", "auto", null))
                  .withDimensions(new DimensionsSpec(DIMENSIONS))
                  .withGranularity(new UniformGranularitySpec(Granularities.DAY, Granularities.NONE, false, null))
                  .build();
    final Appenderator appenderator = Appenderators.createBatch(
        "benchmark",
        dataSchema,
        new BenchmarkAppenderatorConfig(maxRowsInMemory, tempDir),
        new SegmentGenerationMetrics(),
        new NoopPusher(),
        objectMapper,
        indexIO,
        new IndexMergerV9(objectMapper, indexIO, writeOutMediumFactory),
        meters,
        new ParseExceptionHandler(meters, false, 0, 0),
        CentralizedDatasourceSchemaConfig.create()
    );
    final SegmentIdWithShardSpec identifier =
        new SegmentIdWithShardSpec("benchmark", INTERVAL, "0", new LinearShardSpec(0));
    try {
      appenderator.startJob();
      for (final InputRow row : rows) {
        appenderator.add(identifier, row, null);
      }
      return appenderator.push(List.of(identifier), null, false).get();
    }
    finally {
      appenderator.close();
      cpuTime.stop();
    }
  }

  private static class NoopPusher implements DataSegmentPusher
  {
    @Override
    public DataSegment push(File file, DataSegment segment, boolean useUniquePath)
    {
      return segment;
    }

    @Override
    public Map<String, Object> makeLoadSpec(URI finalIndexZipFilePath)
    {
      throw new UnsupportedOperationException();
    }
  }

  private static class BenchmarkAppenderatorConfig implements AppenderatorConfig
  {
    private final int maxRowsInMemory;
    private final File basePersistDirectory;

    private BenchmarkAppenderatorConfig(int maxRowsInMemory, File basePersistDirectory)
    {
      this.maxRowsInMemory = maxRowsInMemory;
      this.basePersistDirectory = basePersistDirectory;
    }

    @Override
    public AppendableIndexSpec getAppendableIndexSpec()
    {
      return TuningConfig.DEFAULT_APPENDABLE_INDEX;
    }

    @Override
    public int getMaxRowsInMemory()
    {
      return maxRowsInMemory;
    }

    @Override
    public long getMaxBytesInMemory()
    {
      // Same as what MSQ uses with a heap of 3 GB.
      return 800_000_000;
    }

    @Override
    public PartitionsSpec getPartitionsSpec()
    {
      return new DynamicPartitionsSpec(Integer.MAX_VALUE, Long.MAX_VALUE);
    }

    @Override
    public IndexSpec getIndexSpec()
    {
      return IndexSpec.getDefault();
    }

    @Override
    public IndexSpec getIndexSpecForIntermediatePersists()
    {
      // Same as what MSQ uses.
      return IndexSpec.builder()
                      .withDimensionCompression(CompressionStrategy.UNCOMPRESSED)
                      .withMetricCompression(CompressionStrategy.NONE)
                      .withLongEncoding(CompressionFactory.LongEncodingStrategy.LONGS)
                      .build();
    }

    @Override
    public boolean isReportParseExceptions()
    {
      return true;
    }

    @Override
    public int getMaxPendingPersists()
    {
      return 0;
    }

    @Override
    public boolean isSkipBytesInMemoryOverheadCheck()
    {
      return false;
    }

    @Override
    public Period getIntermediatePersistPeriod()
    {
      return new Period(Integer.MAX_VALUE);
    }

    @Override
    public File getBasePersistDirectory()
    {
      return basePersistDirectory;
    }

    @Override
    public AppenderatorConfig withBasePersistDirectory(File basePersistDirectory)
    {
      throw new UnsupportedOperationException();
    }

    @Nullable
    @Override
    public SegmentWriteOutMediumFactory getSegmentWriteOutMediumFactory()
    {
      return null;
    }

    @Override
    public int getMaxColumnsToMerge()
    {
      return -1;
    }
  }
}
