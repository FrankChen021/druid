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

package org.apache.druid.segment.realtime.appenderator;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexMerger;
import org.apache.druid.segment.IndexMergerV10;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.incremental.AppendableIndexSpec;
import org.apache.druid.segment.incremental.ColumnarIncrementalIndex;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.loading.DataSegmentPusher;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.segment.realtime.SegmentGenerationMetrics;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * Compares two runs of {@link BatchAppenderator},
 * one with a {@link ColumnarIncrementalIndex} and one with an {@link OnheapIncrementalIndex}.
 */
public class BatchAppenderatorColumnarIndexTest extends InitializedNullHandlingTest
{
  private static final String DATA_SOURCE = "foo";
  private static final int NUM_ROWS = 1000;
  private static final List<SegmentIdWithShardSpec> IDENTIFIERS = List.of(
      new SegmentIdWithShardSpec(DATA_SOURCE, Intervals.of("2000/2001"), "A", new LinearShardSpec(0)),
      new SegmentIdWithShardSpec(DATA_SOURCE, Intervals.of("2000/2001"), "A", new LinearShardSpec(1)),
      new SegmentIdWithShardSpec(DATA_SOURCE, Intervals.of("2001/2002"), "A", new LinearShardSpec(0))
  );
  private static final Set<String> IDENTIFIERS_AS_STRINGS =
      IDENTIFIERS.stream().map(SegmentIdWithShardSpec::toString).collect(Collectors.toSet());

  @TempDir
  private File tempDir;

  /**
   * With a small number of rows or bytes in memory, segments are written in pieces and merged.
   */
  @ParameterizedTest
  @CsvSource({"2147483647, -1", "10000, -1", "300, -1", "999, -1", "2147483647, 50000"})
  public void test_push_isSameAsWithOnheapIndex(int maxRowsInMemory, long maxBytesInMemory) throws Exception
  {
    final Result expected = ingest("expected", new OnheapSpec(), maxRowsInMemory, maxBytesInMemory, 0);
    final Result actual =
        ingest("actual", new OnheapIncrementalIndex.Spec(), maxRowsInMemory, maxBytesInMemory, 0);

    Assertions.assertEquals(expected.segments, actual.segments);
    Assertions.assertEquals(IDENTIFIERS.size(), actual.segments.size());
    for (final SegmentIdWithShardSpec identifier : IDENTIFIERS) {
      assertSameFiles(new File(expected.dir, identifier.toString()), new File(actual.dir, identifier.toString()));
    }

    Assertions.assertEquals(expected.meters.getTotals(), actual.meters.getTotals());
    Assertions.assertTrue(actual.meters.getTotals().getProcessedWithError() > 0);
    Assertions.assertEquals(NUM_ROWS, actual.metrics.rowOutput());
    Assertions.assertEquals(expected.metrics.rowOutput(), actual.metrics.rowOutput());
    Assertions.assertEquals(expected.metrics.mergedRows(), actual.metrics.mergedRows());
    Assertions.assertEquals(expected.metrics.pushedRows(), actual.metrics.pushedRows());
    if (maxBytesInMemory < 0) {
      Assertions.assertEquals(expected.metrics.numPersists(), actual.metrics.numPersists());
    } else {
      Assertions.assertTrue(actual.metrics.numPersists() > 1);
    }
    // Only a columnar index is written to the segment without persisting it before.
    Assertions.assertTrue(expected.persistedSegments.containsAll(IDENTIFIERS_AS_STRINGS));
    Assertions.assertEquals(
        maxRowsInMemory > NUM_ROWS && maxBytesInMemory < 0,
        actual.persistedSegments.isEmpty()
    );
    Assertions.assertTrue(actual.metrics.persistTimeNanos() > 0);
    Assertions.assertTrue(actual.metrics.mergeTimeNanos() > 0);
    Assertions.assertTrue(actual.metrics.mergeCpuTime() > 0);
  }

  @Test
  public void test_push_canBeRepeatedAfterFailure() throws Exception
  {
    final Result expected = ingest("expected", new OnheapSpec(), Integer.MAX_VALUE, -1, 1);
    final Result actual = ingest("actual", new OnheapIncrementalIndex.Spec(), Integer.MAX_VALUE, -1, 1);

    Assertions.assertEquals(expected.segments, actual.segments);
    for (final SegmentIdWithShardSpec identifier : IDENTIFIERS) {
      assertSameFiles(new File(expected.dir, identifier.toString()), new File(actual.dir, identifier.toString()));
    }
    Assertions.assertEquals(1, actual.metrics.failedHandoffs());
    Assertions.assertTrue(actual.persistedSegments.isEmpty());
  }

  /**
   * With the time column at another position, a segment has to be merged to get the same schema.
   */
  @Test
  public void test_push_isSameIfNotSortedByTimeFirst() throws Exception
  {
    final DataSchema schema = makeSchema(
        false,
        DimensionsSpec.builder()
                      .setDimensions(
                          List.of(
                              new StringDimensionSchema("dim"),
                              new LongDimensionSchema("__time"),
                              new LongDimensionSchema("unique")
                          )
                      )
                      .setForceSegmentSortByTime(false)
                      .build()
    );
    final IndexMerger merger = new IndexMergerV10(
        TestHelper.JSON_MAPPER,
        TestHelper.getTestIndexIO(),
        OffHeapMemorySegmentWriteOutMediumFactory.instance()
    );
    final Result expected = ingest("expected", schema, merger, new OnheapSpec(), Integer.MAX_VALUE, -1, 0);
    final Result actual =
        ingest("actual", schema, merger, new OnheapIncrementalIndex.Spec(), Integer.MAX_VALUE, -1, 0);

    for (final SegmentIdWithShardSpec identifier : IDENTIFIERS) {
      assertSameFiles(new File(expected.dir, identifier.toString()), new File(actual.dir, identifier.toString()));
    }
    Assertions.assertTrue(Appenderators.canUseColumnarIndex(schema, new OnheapIncrementalIndex.Spec()));
    Assertions.assertEquals(IDENTIFIERS_AS_STRINGS, actual.persistedSegments);
  }

  @Test
  public void test_canUseColumnarIndex()
  {
    final DataSchema schema = makeSchema(false, new StringDimensionSchema("dim"));
    final AppendableIndexSpec defaultSpec = new OnheapIncrementalIndex.Spec();
    Assertions.assertTrue(Appenderators.canUseColumnarIndex(schema, defaultSpec));

    Assertions.assertFalse(Appenderators.canUseColumnarIndex(schema, new OnheapSpec()));
    Assertions.assertFalse(Appenderators.canUseColumnarIndex(schema, new OnheapIncrementalIndex.Spec(true)));
    Assertions.assertFalse(
        Appenderators.canUseColumnarIndex(makeSchema(true, new StringDimensionSchema("dim")), defaultSpec)
    );
    Assertions.assertFalse(
        Appenderators.canUseColumnarIndex(makeSchema(false, new AutoTypeColumnSchema("dim", null, null)), defaultSpec)
    );
    Assertions.assertFalse(
        Appenderators.canUseColumnarIndex(
            DataSchema.builder(schema)
                      .withProjections(
                          List.of(
                              AggregateProjectionSpec.builder("p")
                                                     .groupingColumns(new StringDimensionSchema("dim"))
                                                     .aggregators(new CountAggregatorFactory("c"))
                                                     .build()
                          )
                      )
                      .build(),
            defaultSpec
        )
    );
  }

  private static DataSchema makeSchema(boolean rollup, DimensionSchema... dimensions)
  {
    return makeSchema(rollup, new DimensionsSpec(Arrays.asList(dimensions)));
  }

  private static DataSchema makeSchema(boolean rollup, DimensionsSpec dimensionsSpec)
  {
    return DataSchema.builder()
                     .withDataSource(DATA_SOURCE)
                     .withTimestamp(new TimestampSpec("ts", "auto", null))
                     .withDimensions(dimensionsSpec)
                     .withAggregators(new LongSumAggregatorFactory("sum", "met"))
                     .withGranularity(new UniformGranularitySpec(Granularities.YEAR, Granularities.NONE, rollup, null))
                     .build();
  }

  private Result ingest(
      String name,
      AppendableIndexSpec appendableIndexSpec,
      int maxRowsInMemory,
      long maxBytesInMemory,
      int numPushFailures
  ) throws Exception
  {
    return ingest(
        name,
        makeSchema(
            false,
            new StringDimensionSchema("dim"),
            new LongDimensionSchema("unique"),
            new DoubleDimensionSchema("missing")
        ),
        TestHelper.getTestIndexMergerV9(OffHeapMemorySegmentWriteOutMediumFactory.instance()),
        appendableIndexSpec,
        maxRowsInMemory,
        maxBytesInMemory,
        numPushFailures
    );
  }

  private Result ingest(
      String name,
      DataSchema schema,
      IndexMerger merger,
      AppendableIndexSpec appendableIndexSpec,
      int maxRowsInMemory,
      long maxBytesInMemory,
      int numPushFailures
  ) throws Exception
  {
    final ObjectMapper objectMapper = TestHelper.makeJsonMapper();
    final IndexIO indexIO = TestHelper.getTestIndexIO();
    final Result result = new Result(new File(tempDir, name));
    final DataSegmentPusher pusher = new DataSegmentPusher()
    {
      private int remainingFailures = numPushFailures;

      @Override
      public DataSegment push(File file, DataSegment segment, boolean useUniquePath) throws IOException
      {
        if (new File(file.getParentFile(), "0").exists()) {
          result.persistedSegments.add(segment.getId().toString());
        }
        if (remainingFailures-- > 0) {
          throw new IOException("Push failure test");
        }
        final File dir = new File(result.dir, segment.getId().toString());
        FileUtils.mkdirp(dir);
        for (final File segmentFile : file.listFiles()) {
          Files.copy(segmentFile.toPath(), new File(dir, segmentFile.getName()).toPath());
        }
        return segment;
      }

      @Override
      public Map<String, Object> makeLoadSpec(URI uri)
      {
        throw new UnsupportedOperationException();
      }
    };

    final Appenderator appenderator = Appenderators.createBatch(
        name,
        schema,
        new TestAppenderatorConfig(
            appendableIndexSpec,
            maxRowsInMemory,
            maxBytesInMemory,
            false,
            IndexSpec.getDefault(),
            0,
            false,
            0L,
            OffHeapMemorySegmentWriteOutMediumFactory.instance(),
            IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE,
            new File(tempDir, name + "-persist"),
            null
        ),
        result.metrics,
        pusher,
        objectMapper,
        indexIO,
        merger,
        result.meters,
        new ParseExceptionHandler(result.meters, false, Integer.MAX_VALUE, 0),
        CentralizedDatasourceSchemaConfig.create()
    );
    try {
      appenderator.startJob();
      for (int i = 0; i < NUM_ROWS; i++) {
        // The last segment has few rows and gets them all at the beginning.
        final SegmentIdWithShardSpec identifier = IDENTIFIERS.get(i < 30 ? i % 3 : i % 2);
        appenderator.add(identifier, makeRow(identifier, i), null);
      }
      Assertions.assertEquals(NUM_ROWS, appenderator.getTotalRowCount());

      for (int i = 0; i < numPushFailures; i++) {
        final ExecutionException e = Assertions.assertThrows(
            ExecutionException.class,
            () -> appenderator.push(IDENTIFIERS, null, false).get()
        );
        Assertions.assertEquals("Push failure test", e.getCause().getCause().getMessage());
      }
      result.segments =
          appenderator.push(IDENTIFIERS, null, false)
                      .get()
                      .getSegments()
                      .stream()
                      .map(DataSegment::toString)
                      .collect(Collectors.toList());
    }
    finally {
      appenderator.close();
    }
    return result;
  }

  private static InputRow makeRow(SegmentIdWithShardSpec identifier, int i)
  {
    final Map<String, Object> event = new HashMap<>();
    event.put("unique", i * 31L % 1009);
    event.put("dim", i % 7 == 0 ? List.of("x", "y" + i) : i % 11 == 0 ? null : "value" + i % 50);
    event.put("met", i % 100 == 0 ? "not a number" : i);
    return new MapBasedInputRow(
        identifier.getInterval().getStartMillis() + i % 13,
        new ArrayList<>(List.of("dim", "unique")),
        event
    );
  }

  private static void assertSameFiles(File expectedDir, File actualDir) throws IOException
  {
    final String[] fileNames = expectedDir.list();
    Assertions.assertTrue(fileNames.length > 0);
    Assertions.assertEquals(fileNames.length, actualDir.list().length);
    for (final String fileName : fileNames) {
      Assertions.assertEquals(
          -1,
          Files.mismatch(new File(expectedDir, fileName).toPath(), new File(actualDir, fileName).toPath()),
          fileName
      );
    }
  }

  private static class Result
  {
    private final File dir;
    private final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();
    private final RowIngestionMeters meters = new SimpleRowIngestionMeters();
    private final Set<String> persistedSegments = new HashSet<>();
    private List<String> segments;

    private Result(File dir)
    {
      this.dir = dir;
    }
  }

  /**
   * Not equal to the default, so it is not replaced by {@link ColumnarIncrementalIndex.Spec}.
   */
  private static class OnheapSpec extends OnheapIncrementalIndex.Spec
  {
  }
}
