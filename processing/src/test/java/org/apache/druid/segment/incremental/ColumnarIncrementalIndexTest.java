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

package org.apache.druid.segment.incremental;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleMaxAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FloatMinAggregatorFactory;
import org.apache.druid.query.aggregation.FloatSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongMaxAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.LongFirstAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexMerger;
import org.apache.druid.segment.IndexMergerV10;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.StringColumnFormatSpec;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.utils.CloseableUtils;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Compares the segments of {@link ColumnarIncrementalIndex} with those of {@link OnheapIncrementalIndex}.
 */
public class ColumnarIncrementalIndexTest extends InitializedNullHandlingTest
{
  private static final Interval INTERVAL = Intervals.of("2020-01-01/2020-01-02");
  private static final IndexSpec INTERMEDIATE_SPEC =
      IndexSpec.builder()
               .withDimensionCompression(CompressionStrategy.UNCOMPRESSED)
               .withMetricCompression(CompressionStrategy.NONE)
               .withLongEncoding(CompressionFactory.LongEncodingStrategy.LONGS)
               .build();

  @TempDir
  private File tempDir;

  private final IndexIO indexIO = TestHelper.getTestIndexIO();
  private Random random;
  private int numDirs = 0;

  @BeforeEach
  public void setUp()
  {
    random = new Random(0);
  }

  @Test
  public void test_persist_isSameAsOnheapIndex() throws IOException
  {
    for (int seed = 0; seed < 300; seed++) {
      random = new Random(seed);
      final IncrementalIndexSchema schema = randomSchema();
      final int numRows = seed % 100 == 0 ? 50_000 : 1 + random.nextInt(seed % 2 == 0 ? 20 : 1000);
      final List<InputRow> rows = randomRows(schema, numRows, 1 + random.nextInt(2 * numRows));
      assertSameSegments("seed " + seed, schema, rows, randomIndexSpec(), randomMerger());
    }
  }

  @Test
  public void test_persistOnce_isSameAsMergeOfManyPersists() throws IOException
  {
    for (int seed = 0; seed < 50; seed++) {
      random = new Random(seed);
      // The order of rows that differ only in their metrics depends on how often they are persisted, so there are none.
      final IncrementalIndexSchema schema = new IncrementalIndexSchema.Builder()
          .withDimensionsSpec(
              DimensionsSpec.builder()
                            .setDimensions(List.of(new LongDimensionSchema("unique"), new StringDimensionSchema("s")))
                            .build()
          )
          .withMetrics(new LongSumAggregatorFactory("m", "x"), new DoubleSumAggregatorFactory("d", "y"))
          .withRollup(false)
          .build();
      final List<InputRow> rows = randomRows(schema, 100 + random.nextInt(1000), 20);
      for (int i = 0; i < rows.size(); i++) {
        rows.set(i, withUniqueValue(rows.get(i), i * 31L % 2003));
      }
      final IndexSpec indexSpec = randomIndexSpec();
      final IndexMerger merger = randomMerger();

      final List<QueryableIndex> persists = new ArrayList<>();
      final int numPersists = 2 + random.nextInt(5);
      for (int i = 0; i < numPersists; i++) {
        final List<InputRow> part =
            rows.subList(i * rows.size() / numPersists, (i + 1) * rows.size() / numPersists);
        persists.add(indexIO.loadIndex(persist(onheapIndex(schema, part), INTERMEDIATE_SPEC, merger)));
      }

      assertSameFiles(
          "seed " + seed,
          merge(persists, schema, indexSpec, merger),
          persist(columnarIndex(schema, rows), indexSpec, merger)
      );
    }
  }

  @Test
  public void test_canSkipMerge()
  {
    final IncrementalIndexSchema schema = new IncrementalIndexSchema.Builder()
        .withDimensionsSpec(
            new DimensionsSpec(
                List.of(
                    new StringDimensionSchema(
                        "s",
                        null,
                        null,
                        StringColumnFormatSpec.builder().setMaxStringLength(4).build()
                    )
                )
            )
        )
        .withRollup(false)
        .build();
    Assertions.assertTrue(canSkipMerge(schema, "abcx", "abd", "ab\uD83D\uDE00"));
    // The length limit cuts the last character into halves.
    Assertions.assertFalse(canSkipMerge(schema, "abcx", "abd", "abc\uD83D\uDE00"));

    final IncrementalIndexSchema notSortedByTime = new IncrementalIndexSchema.Builder()
        .withDimensionsSpec(
            DimensionsSpec.builder()
                          .setDimensions(List.of(new StringDimensionSchema("s"), new LongDimensionSchema("__time")))
                          .setForceSegmentSortByTime(false)
                          .build()
        )
        .withRollup(false)
        .build();
    Assertions.assertFalse(canSkipMerge(notSortedByTime, "abcx"));
  }

  private static boolean canSkipMerge(IncrementalIndexSchema schema, String... values)
  {
    final List<InputRow> rows = new ArrayList<>();
    for (final String value : values) {
      rows.add(new MapBasedInputRow(INTERVAL.getStartMillis(), List.of("s"), Map.of("s", value)));
    }
    return ((ColumnarIncrementalIndex) columnarIndex(schema, rows)).canSkipMerge();
  }

  @Test
  public void test_add_afterPersist_fails() throws IOException
  {
    final IncrementalIndexSchema schema = randomSchema();
    final List<InputRow> rows = randomRows(schema, 10, 10);
    final IncrementalIndex index = columnarIndex(schema, rows);
    persist(index, IndexSpec.getDefault(), randomMerger());
    Assertions.assertThrows(ISE.class, () -> index.add(rows.get(0)));
  }

  @Test
  public void test_canAppendRow_maxRowCount()
  {
    final IncrementalIndexSchema schema = randomSchema();
    final IncrementalIndex index = new ColumnarIncrementalIndex.Spec().builder()
                                                                      .setIndexSchema(schema)
                                                                      .setMaxRowCount(3)
                                                                      .build();
    for (final InputRow row : randomRows(schema, 3, 10)) {
      Assertions.assertTrue(index.canAppendRow());
      index.add(row);
    }
    Assertions.assertFalse(index.canAppendRow());
    Assertions.assertEquals("Maximum number of rows [3] reached", index.getOutOfRowsReason());
  }

  @Test
  public void test_canAppendRow_maxBytesInMemory()
  {
    final IncrementalIndexSchema schema = randomSchema();
    final IncrementalIndex index = new ColumnarIncrementalIndex.Spec().builder()
                                                                      .setIndexSchema(schema)
                                                                      .setMaxRowCount(Integer.MAX_VALUE)
                                                                      .setMaxBytesInMemory(100_000)
                                                                      .build();
    for (final InputRow row : randomRows(schema, 100_000, 10)) {
      if (!index.canAppendRow()) {
        break;
      }
      Assertions.assertTrue(index.getBytesInMemory().get() < 100_000);
      final IncrementalIndexAddResult result = index.add(row);
      Assertions.assertEquals(index.getBytesInMemory().get(), result.getBytesInMemory());
    }
    Assertions.assertFalse(index.canAppendRow());
    Assertions.assertTrue(index.getBytesInMemory().get() >= 100_000);
    Assertions.assertEquals("Maximum size in bytes [100000] reached", index.getOutOfRowsReason());
  }

  @Test
  public void test_supports()
  {
    final AggregatorFactory[] noMetrics = {};
    final DimensionsSpec dimensions = new DimensionsSpec(
        List.of(
            new StringDimensionSchema("s"),
            new LongDimensionSchema("l"),
            new FloatDimensionSchema("f"),
            new DoubleDimensionSchema("d")
        )
    );
    Assertions.assertTrue(ColumnarIncrementalIndex.supports(dimensions, noMetrics, false));
    Assertions.assertTrue(
        ColumnarIncrementalIndex.supports(dimensions, new AggregatorFactory[]{new CountAggregatorFactory("c")}, false)
    );

    // Rollup
    Assertions.assertFalse(ColumnarIncrementalIndex.supports(dimensions, noMetrics, true));
    // Discovered dimensions
    Assertions.assertFalse(ColumnarIncrementalIndex.supports(DimensionsSpec.EMPTY, noMetrics, false));
    Assertions.assertFalse(
        ColumnarIncrementalIndex.supports(
            DimensionsSpec.builder().setDimensions(dimensions.getDimensions()).useSchemaDiscovery(true).build(),
            noMetrics,
            false
        )
    );
    // Other types of dimensions
    Assertions.assertFalse(
        ColumnarIncrementalIndex.supports(
            new DimensionsSpec(List.of(new AutoTypeColumnSchema("a", null, null))),
            noMetrics,
            false
        )
    );
    // Complex metrics
    for (final AggregatorFactory metric : List.of(
        new HyperUniquesAggregatorFactory("h", "x"),
        new LongFirstAggregatorFactory("f", "x", null)
    )) {
      Assertions.assertFalse(
          ColumnarIncrementalIndex.supports(dimensions, new AggregatorFactory[]{metric}, false)
      );
    }
  }

  private void assertSameSegments(
      String message,
      IncrementalIndexSchema schema,
      List<InputRow> rows,
      IndexSpec indexSpec,
      IndexMerger merger
  ) throws IOException
  {
    final IncrementalIndex expected = onheapIndex(schema, List.of());
    final IncrementalIndex actual = columnarIndex(schema, List.of());
    Assertions.assertTrue(
        ColumnarIncrementalIndex.supports(schema.getDimensionsSpec(), schema.getMetrics(), schema.isRollup()),
        message
    );
    for (final InputRow row : rows) {
      final IncrementalIndexAddResult expectedResult = expected.add(row);
      final IncrementalIndexAddResult actualResult = actual.add(row);
      Assertions.assertEquals(expectedResult.getRowCount(), actualResult.getRowCount(), message);
      Assertions.assertEquals(expectedResult.isRowAdded(), actualResult.isRowAdded(), message);
      Assertions.assertEquals(
          String.valueOf(expectedResult.getParseException()),
          String.valueOf(actualResult.getParseException()),
          message
      );
    }
    Assertions.assertEquals(expected.numRows(), actual.numRows(), message);
    Assertions.assertEquals(expected.getMinTime(), actual.getMinTime(), message);
    Assertions.assertEquals(expected.getMaxTime(), actual.getMaxTime(), message);

    final File expectedPersist = persist(expected, INTERMEDIATE_SPEC, merger);
    final File expectedSegment = merge(List.of(indexIO.loadIndex(expectedPersist)), schema, indexSpec, merger);
    if (((ColumnarIncrementalIndex) actual).canSkipMerge() && random.nextBoolean()) {
      assertSameFiles(message, expectedSegment, persist(actual, indexSpec, merger));
    } else {
      final File actualPersist = persist(actual, INTERMEDIATE_SPEC, merger);
      assertSameFiles(
          message,
          expectedSegment,
          merge(List.of(indexIO.loadIndex(actualPersist)), schema, indexSpec, merger)
      );
      FileUtils.deleteDirectory(actualPersist);
    }
    FileUtils.deleteDirectory(expectedPersist);
    FileUtils.deleteDirectory(expectedSegment);
  }

  private static void assertSameFiles(String message, File expectedDir, File actualDir) throws IOException
  {
    final String[] fileNames = expectedDir.list();
    Arrays.sort(fileNames);
    final String[] actualFileNames = actualDir.list();
    Arrays.sort(actualFileNames);
    Assertions.assertArrayEquals(fileNames, actualFileNames, message);
    for (final String fileName : fileNames) {
      Assertions.assertEquals(
          -1,
          Files.mismatch(new File(expectedDir, fileName).toPath(), new File(actualDir, fileName).toPath()),
          message + ", file " + fileName
      );
    }
    FileUtils.deleteDirectory(actualDir);
  }

  private File persist(IncrementalIndex index, IndexSpec indexSpec, IndexMerger merger) throws IOException
  {
    return merger.persist(index, INTERVAL, newDir(), indexSpec, null);
  }

  private File merge(List<QueryableIndex> indexes, IncrementalIndexSchema schema, IndexSpec indexSpec, IndexMerger merger)
      throws IOException
  {
    try {
      return merger.mergeQueryableIndex(
          indexes,
          false,
          schema.getMetrics(),
          schema.getDimensionsSpec(),
          newDir(),
          indexSpec,
          null,
          IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
      );
    }
    finally {
      CloseableUtils.closeAll(indexes);
    }
  }

  private File newDir()
  {
    return new File(tempDir, String.valueOf(numDirs++));
  }

  private static IncrementalIndex onheapIndex(IncrementalIndexSchema schema, List<InputRow> rows)
  {
    return makeIndex(new OnheapIncrementalIndex.Spec(), schema, rows);
  }

  private static IncrementalIndex columnarIndex(IncrementalIndexSchema schema, List<InputRow> rows)
  {
    return makeIndex(new ColumnarIncrementalIndex.Spec(), schema, rows);
  }

  private static IncrementalIndex makeIndex(
      AppendableIndexSpec spec,
      IncrementalIndexSchema schema,
      List<InputRow> rows
  )
  {
    final IncrementalIndex index =
        spec.builder().setIndexSchema(schema).setMaxRowCount(Integer.MAX_VALUE).build();
    rows.forEach(index::add);
    return index;
  }

  private IndexMerger randomMerger()
  {
    return random.nextBoolean()
           ? TestHelper.getTestIndexMergerV9(OffHeapMemorySegmentWriteOutMediumFactory.instance())
           : new IndexMergerV10(TestHelper.JSON_MAPPER, indexIO, OffHeapMemorySegmentWriteOutMediumFactory.instance());
  }

  private IndexSpec randomIndexSpec()
  {
    final IndexSpec.Builder builder = IndexSpec.builder();
    if (random.nextInt(3) == 0) {
      builder.withBitmapSerdeFactory(new ConciseBitmapSerdeFactory());
    }
    if (random.nextInt(3) == 0) {
      builder.withLongEncoding(CompressionFactory.LongEncodingStrategy.AUTO);
    }
    if (random.nextInt(3) == 0) {
      builder.withDimensionCompression(CompressionStrategy.UNCOMPRESSED);
    }
    return builder.build();
  }

  private IncrementalIndexSchema randomSchema()
  {
    final List<DimensionSchema> dimensions = new ArrayList<>();
    final int numDimensions = 1 + random.nextInt(6);
    for (int i = 0; i < numDimensions; i++) {
      switch (random.nextInt(6)) {
        case 0:
          dimensions.add(new LongDimensionSchema("long" + i));
          break;
        case 1:
          dimensions.add(new FloatDimensionSchema("float" + i));
          break;
        case 2:
          dimensions.add(new DoubleDimensionSchema("double" + i));
          break;
        default:
          final DimensionSchema.MultiValueHandling[] handlings = DimensionSchema.MultiValueHandling.values();
          dimensions.add(
              new StringDimensionSchema(
                  // Only some string columns have rows with several values.
                  (random.nextBoolean() ? "multi" : "single") + i,
                  handlings[random.nextInt(handlings.length)],
                  random.nextInt(4) != 0,
                  random.nextInt(4) == 0 ? StringColumnFormatSpec.builder().setMaxStringLength(4).build() : null
              )
          );
      }
    }
    final DimensionsSpec.Builder dimensionsSpec = DimensionsSpec.builder();
    if (random.nextInt(3) == 0) {
      dimensions.add(random.nextInt(numDimensions + 1), new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME));
      dimensionsSpec.setForceSegmentSortByTime(false);
    }

    final List<AggregatorFactory> metrics = new ArrayList<>(
        List.of(
            new CountAggregatorFactory("count"),
            new LongSumAggregatorFactory("longSum", "metric0"),
            new LongMaxAggregatorFactory("longMax", "metric1"),
            new FloatSumAggregatorFactory("floatSum", "metric2"),
            new FloatMinAggregatorFactory("floatMin", "metric0"),
            new DoubleSumAggregatorFactory("doubleSum", "metric1"),
            new DoubleMaxAggregatorFactory("doubleMax", "metric2")
        )
    );
    Collections.shuffle(metrics, random);
    return new IncrementalIndexSchema.Builder()
        .withDimensionsSpec(dimensionsSpec.setDimensions(dimensions).build())
        .withMetrics(metrics.subList(0, random.nextInt(metrics.size() + 1)).toArray(new AggregatorFactory[0]))
        .withRollup(false)
        .build();
  }

  private List<InputRow> randomRows(IncrementalIndexSchema schema, int numRows, int cardinality)
  {
    final List<String> dimensions = schema.getDimensionsSpec().getDimensionNames();
    // Few different timestamps, so that many rows have the same one.
    final int numTimestamps = 1 + random.nextInt(2 * numRows);
    // Some columns have no nulls, some are sparse.
    final Map<String, Integer> percentWithoutValue = new HashMap<>();
    final List<InputRow> rows = new ArrayList<>();
    for (int i = 0; i < numRows; i++) {
      final Map<String, Object> event = new HashMap<>();
      for (final String dimension : dimensions) {
        if (random.nextInt(100) >= percentWithoutValue.computeIfAbsent(dimension, d -> randomPercent())) {
          event.put(dimension, randomValue(dimension, cardinality));
        } else if (random.nextBoolean()) {
          event.put(dimension, null);
        }
      }
      for (final String metric : List.of("metric0", "metric1", "metric2", "x", "y")) {
        if (random.nextInt(100) >= percentWithoutValue.computeIfAbsent(metric, d -> randomPercent())) {
          event.put(metric, randomNumber(cardinality));
        }
      }
      rows.add(new MapBasedInputRow(INTERVAL.getStartMillis() + random.nextInt(numTimestamps), dimensions, event));
    }
    return rows;
  }

  private static InputRow withUniqueValue(InputRow row, long value)
  {
    final Map<String, Object> event = new HashMap<>(((MapBasedInputRow) row).getEvent());
    event.put("unique", value);
    return new MapBasedInputRow(row.getTimestampFromEpoch(), row.getDimensions(), event);
  }

  private int randomPercent()
  {
    return new int[]{0, 0, 10, 90, 100}[random.nextInt(5)];
  }

  private Object randomValue(String dimension, int cardinality)
  {
    if (dimension.startsWith("multi") && random.nextInt(3) == 0) {
      final List<String> values = new ArrayList<>();
      for (int i = random.nextInt(4); i > 0; i--) {
        values.add(randomString(cardinality));
      }
      return values;
    }
    return dimension.startsWith("multi") || dimension.startsWith("s") ? randomString(cardinality) : randomNumber(cardinality);
  }

  private String randomString(int cardinality)
  {
    final int value = random.nextInt(cardinality + 2);
    // With a length limit, this cuts some characters into halves.
    return value == 0 ? null : value == 1 ? "" : value % 97 == 0 ? value + "\uD83D\uDE00" : "é".repeat(value % 3) + value;
  }

  private Object randomNumber(int cardinality)
  {
    switch (random.nextInt(20)) {
      case 0:
        return "not a number";
      case 1:
        return String.valueOf(random.nextInt(cardinality));
      case 2:
        return -0.0;
      case 3:
        return Double.NaN;
      case 4:
        return random.nextLong();
      default:
        return random.nextBoolean() ? random.nextInt(cardinality) : random.nextInt(cardinality) / 8.0;
    }
  }
}
