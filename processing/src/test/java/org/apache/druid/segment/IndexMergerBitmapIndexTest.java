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

package org.apache.druid.segment;

import com.google.common.collect.Lists;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.ClusteredValueGroupsBaseTableProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.StringUtf8DictionaryEncodedColumn;
import org.apache.druid.segment.data.BitmapSerdeFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.index.semantic.DictionaryEncodedStringValueIndex;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import org.roaringbitmap.IntIterator;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Checks the bitmap indexes of merged string columns.
 * Single-valued columns build them from the compressed dictionary id of each row.
 * With uncompressed dimensions, all bitmaps are merged from the bitmaps of the inputs instead,
 * and both ways must result in the same bytes.
 */
@ParameterizedClass
@MethodSource("constructorFeeder")
public class IndexMergerBitmapIndexTest extends InitializedNullHandlingTest
{
  private static final long START = DateTimes.of("2025-01-01").getMillis();
  private static final AggregatorFactory[] AGGREGATORS = {
      new CountAggregatorFactory("count"),
      new LongSumAggregatorFactory("sum", "metric")
  };

  public static Stream<Object[]> constructorFeeder()
  {
    return Stream.of(
        new Object[]{RoaringBitmapSerdeFactory.getInstance(), CompressionStrategy.LZ4, false, false},
        new Object[]{RoaringBitmapSerdeFactory.getInstance(), CompressionStrategy.LZ4, true, false},
        new Object[]{RoaringBitmapSerdeFactory.getInstance(), CompressionStrategy.LZF, false, false},
        new Object[]{RoaringBitmapSerdeFactory.getInstance(), CompressionStrategy.ZSTD, false, false},
        new Object[]{new ConciseBitmapSerdeFactory(), CompressionStrategy.LZ4, true, false},
        new Object[]{RoaringBitmapSerdeFactory.getInstance(), CompressionStrategy.LZ4, false, true}
    );
  }

  @Parameter(0)
  public BitmapSerdeFactory bitmapSerdeFactory;
  @Parameter(1)
  public CompressionStrategy dimensionCompression;
  @Parameter(2)
  public boolean rollup;
  @Parameter(3)
  public boolean useV10;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @RegisterExtension
  public final CloserExtension closer = new CloserExtension(false);

  private final IndexIO indexIO = TestHelper.getTestIndexIO();
  private IndexMerger indexMerger;

  @BeforeEach
  public void setUp()
  {
    final SegmentWriteOutMediumFactory writeOutMediumFactory = TmpFileSegmentWriteOutMediumFactory.instance();
    indexMerger = useV10
                  ? new IndexMergerV10(TestHelper.JSON_MAPPER, indexIO, writeOutMediumFactory)
                  : TestHelper.getTestIndexMergerV9(writeOutMediumFactory);
  }

  @Test
  public void testDiscoveredDimensions() throws IOException
  {
    final IncrementalIndexSchema schema = IncrementalIndexSchema.builder()
                                                                .withMetrics(AGGREGATORS)
                                                                .withRollup(rollup)
                                                                .build();
    final List<IncrementalIndex> hydrants = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final Random random = new Random(i);
      final List<InputRow> rows = new ArrayList<>();
      // Together more than 65536 rows, so that bitmaps have more than one container.
      for (int row = 0; row < 25_000; row++) {
        final int time = random.nextInt(10_000);
        final Map<String, Object> event = new HashMap<>();
        event.put("constant", "value");
        event.put("low", "v" + random.nextInt(10));
        event.put("medium", "v" + random.nextInt(2_000));
        event.put("high", "v" + random.nextInt(1_000_000));
        // Same value for rows that are close in time, which ends up in run containers.
        event.put("runs", "v" + time / 4);
        event.put("emptyOrValue", random.nextBoolean() ? "" : "v" + random.nextInt(100));
        if (random.nextBoolean()) {
          event.put("missingInSomeRows", "v" + random.nextInt(100));
        }
        if (row > 20_000) {
          event.put("missingInFirstRows", random.nextInt(4) == 0 ? null : "v" + random.nextInt(100));
        }
        if (i == 1) {
          event.put("missingInSomeInputs", "v" + random.nextInt(100));
        }
        event.put("allNull", null);
        event.put("multiValue", randomValues(random));
        if (i == 2) {
          event.put("multiValueInOneInput", randomValues(random));
        } else {
          event.put("multiValueInOneInput", "v" + random.nextInt(20));
        }
        event.put("metric", 1L);
        rows.add(new MapBasedInputRow(START + time, dimensionsOf(event), event));
      }
      // Rows that are combined with a row of another input if rollup is enabled.
      for (int row = 0; row < 100; row++) {
        final Map<String, Object> event = Map.of("low", "same", "high", "same" + row, "metric", 1L);
        rows.add(new MapBasedInputRow(START + row, dimensionsOf(event), event));
      }
      hydrants.add(makeIncrementalIndex(schema, rows));
    }

    final QueryableIndex merged = assertSameBitmaps(hydrants, List::of);
    Assertions.assertEquals(rollup ? 75_100 : 75_300, merged.getNumRows());
    Assertions.assertFalse(merged.getColumnHolder("high").getCapabilities().hasMultipleValues().isTrue());
    Assertions.assertTrue(merged.getColumnHolder("multiValue").getCapabilities().hasMultipleValues().isTrue());
    Assertions.assertTrue(
        merged.getColumnHolder("multiValueInOneInput").getCapabilities().hasMultipleValues().isTrue()
    );
  }

  @Test
  public void testProjections() throws IOException
  {
    final IncrementalIndexSchema schema =
        IncrementalIndexSchema.builder()
                              .withDimensionsSpec(
                                  DimensionsSpec.builder()
                                                .setDimensions(
                                                    Arrays.asList(
                                                        new StringDimensionSchema("a"),
                                                        new StringDimensionSchema("b"),
                                                        new StringDimensionSchema("multiValue"),
                                                        new LongDimensionSchema("metric")
                                                    )
                                                )
                                                .build()
                              )
                              .withRollup(rollup)
                              .withProjections(
                                  Arrays.asList(
                                      projection("by_a", null, "a"),
                                      projection("by_b_a", null, "b", "a"),
                                      projection("by_multi_value", null, "multiValue"),
                                      projection(
                                          "filtered",
                                          new EqualityFilter("b", ColumnType.STRING, "b3", null),
                                          "b",
                                          "a"
                                      )
                                  )
                              )
                              .build();
    final List<IncrementalIndex> hydrants = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final Random random = new Random(i);
      final List<InputRow> rows = new ArrayList<>();
      for (int row = 0; row < 3_000; row++) {
        final Map<String, Object> event = new HashMap<>();
        event.put("a", random.nextInt(5) == 0 ? null : "a" + random.nextInt(500 * (i + 1)));
        event.put("b", "b" + random.nextInt(10));
        event.put("multiValue", randomValues(random));
        event.put("metric", (long) random.nextInt(3));
        rows.add(new MapBasedInputRow(START + random.nextInt(10_000), dimensionsOf(event), event));
      }
      hydrants.add(makeIncrementalIndex(schema, rows));
    }

    final QueryableIndex merged = assertSameBitmaps(
        hydrants,
        index -> List.of(
            index,
            index.getProjectionQueryableIndex("by_a"),
            index.getProjectionQueryableIndex("by_b_a"),
            index.getProjectionQueryableIndex("by_multi_value"),
            index.getProjectionQueryableIndex("filtered")
        )
    );
    // The dictionary of the base table is shared, so it has values without any rows.
    final DictionaryEncodedStringValueIndex filtered =
        bitmaps(merged.getProjectionQueryableIndex("filtered"), "b");
    Assertions.assertEquals(10, filtered.getCardinality());
    for (int dictId = 0; dictId < filtered.getCardinality(); dictId++) {
      Assertions.assertEquals(!"b3".equals(filtered.getValue(dictId)), filtered.getBitmap(dictId).isEmpty());
    }
  }

  @Test
  public void testClusterGroups() throws IOException
  {
    Assumptions.assumeTrue(useV10, "Only V10 segments have cluster groups");

    final ClusteredValueGroupsBaseTableProjectionSpec clusterSpec =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
                                                   .columns(
                                                       new StringDimensionSchema("tenant"),
                                                       new StringDimensionSchema("a"),
                                                       new StringDimensionSchema("multiValue"),
                                                       new LongDimensionSchema("__time")
                                                   )
                                                   .clusteringColumns("tenant")
                                                   .build();
    final IncrementalIndexSchema schema = IncrementalIndexSchema.builder()
                                                                .withDimensionsSpec(clusterSpec.getDimensionsSpec())
                                                                .withRollup(rollup)
                                                                .withClusterSpec(clusterSpec)
                                                                .build();
    final List<IncrementalIndex> hydrants = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final Random random = new Random(i);
      final List<InputRow> rows = new ArrayList<>();
      for (int row = 0; row < 3_000; row++) {
        final Map<String, Object> event = new HashMap<>();
        // The first inputs do not have all groups.
        event.put("tenant", "tenant" + random.nextInt(i + 1));
        event.put("a", random.nextInt(5) == 0 ? null : "a" + random.nextInt(500));
        event.put("multiValue", randomValues(random));
        rows.add(new MapBasedInputRow(START + random.nextInt(10_000), dimensionsOf(event), event));
      }
      hydrants.add(makeIncrementalIndex(schema, rows));
    }

    final QueryableIndex merged = assertSameBitmaps(
        hydrants,
        index -> index.getClusterGroupSchemas()
                      .stream()
                      .map(group -> index.getClusterGroupQueryableIndex(group, false))
                      .toList()
    );
    Assertions.assertEquals(3, merged.getClusterGroupSchemas().size());
  }

  @Test
  public void testColumnsWithSpecialCardinality() throws IOException
  {
    final IncrementalIndexSchema schema = IncrementalIndexSchema.builder().withRollup(rollup).build();
    final List<IncrementalIndex> hydrants = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      final Map<String, Object> event = new HashMap<>();
      event.put("one", "v");
      event.put("oneOrNull", i == 0 ? "v" : null);
      event.put("different", "v" + i);
      hydrants.add(
          makeIncrementalIndex(schema, List.of(new MapBasedInputRow(START + i, dimensionsOf(event), event)))
      );
    }

    assertSameBitmaps(hydrants, List::of);
  }

  /**
   * Persists and merges the hydrants with and without compressed dimensions, and compares the bitmaps after each step.
   *
   * @param tables returns the tables of a segment that have bitmaps to compare
   */
  private QueryableIndex assertSameBitmaps(
      List<IncrementalIndex> hydrants,
      Function<QueryableIndex, List<QueryableIndex>> tables
  ) throws IOException
  {
    final List<QueryableIndex> actual = persistAndMerge(hydrants, dimensionCompression);
    final List<QueryableIndex> expected = persistAndMerge(hydrants, CompressionStrategy.UNCOMPRESSED);
    for (int i = 0; i < expected.size(); i++) {
      final List<QueryableIndex> expectedTables = tables.apply(expected.get(i));
      final List<QueryableIndex> actualTables = tables.apply(actual.get(i));
      Assertions.assertFalse(expectedTables.isEmpty());
      Assertions.assertEquals(expectedTables.size(), actualTables.size());
      for (int table = 0; table < expectedTables.size(); table++) {
        assertSameBitmaps(expectedTables.get(table), actualTables.get(table));
        assertBitmapsMatchRows(actualTables.get(table));
      }
    }
    return Lists.reverse(actual).get(0);
  }

  private static void assertSameBitmaps(QueryableIndex expected, QueryableIndex actual)
  {
    Assertions.assertEquals(expected.getNumRows(), actual.getNumRows());
    Assertions.assertEquals(expected.getColumnNames(), actual.getColumnNames());
    int numChecked = 0;
    for (String dimension : expected.getAvailableDimensions()) {
      final DictionaryEncodedStringValueIndex expectedBitmaps = bitmaps(expected, dimension);
      final DictionaryEncodedStringValueIndex actualBitmaps = bitmaps(actual, dimension);
      if (expectedBitmaps == null) {
        Assertions.assertNull(actualBitmaps);
        continue;
      }
      Assertions.assertEquals(expectedBitmaps.getCardinality(), actualBitmaps.getCardinality());
      for (int dictId = 0; dictId < expectedBitmaps.getCardinality(); dictId++) {
        Assertions.assertEquals(expectedBitmaps.getValue(dictId), actualBitmaps.getValue(dictId));
        Assertions.assertArrayEquals(
            expectedBitmaps.getBitmap(dictId).toBytes(),
            actualBitmaps.getBitmap(dictId).toBytes(),
            dimension + ":" + dictId
        );
      }
      numChecked++;
    }
    Assertions.assertTrue(numChecked > 0);
  }

  private static void assertBitmapsMatchRows(QueryableIndex index) throws IOException
  {
    for (String dimension : index.getAvailableDimensions()) {
      final DictionaryEncodedStringValueIndex bitmaps = bitmaps(index, dimension);
      if (bitmaps == null) {
        continue;
      }
      final IntArrayList[] expected = new IntArrayList[bitmaps.getCardinality()];
      Arrays.setAll(expected, dictId -> new IntArrayList());
      try (StringUtf8DictionaryEncodedColumn column =
               (StringUtf8DictionaryEncodedColumn) index.getColumnHolder(dimension).getColumn()) {
        for (int row = 0; row < index.getNumRows(); row++) {
          if (column.hasMultipleValues()) {
            final IndexedInts values = column.getMultiValueRow(row);
            for (int i = 0; i < values.size(); i++) {
              addRow(expected[values.get(i)], row);
            }
            if (values.size() == 0 && column.lookupName(0) == null) {
              addRow(expected[0], row);
            }
          } else {
            addRow(expected[column.getSingleValueRow(row)], row);
          }
        }
      }
      for (int dictId = 0; dictId < expected.length; dictId++) {
        final IntArrayList actual = new IntArrayList();
        final IntIterator rows = bitmaps.getBitmap(dictId).iterator();
        while (rows.hasNext()) {
          actual.add(rows.next());
        }
        Assertions.assertEquals(expected[dictId], actual, dimension + ":" + dictId);
      }
    }
  }

  /**
   * Adds the row, unless it was already added for an earlier value of the same row.
   */
  private static void addRow(IntArrayList rows, int row)
  {
    if (rows.isEmpty() || rows.getInt(rows.size() - 1) != row) {
      rows.add(row);
    }
  }

  /**
   * Returns the persisted hydrants, the result of merging the first two of them,
   * and the result of merging that with the remaining ones.
   */
  private List<QueryableIndex> persistAndMerge(List<IncrementalIndex> hydrants, CompressionStrategy compression)
      throws IOException
  {
    final IndexSpec indexSpec = IndexSpec.builder()
                                         .withBitmapSerdeFactory(bitmapSerdeFactory)
                                         .withDimensionCompression(compression)
                                         .build();
    final List<QueryableIndex> indexes = new ArrayList<>();
    for (IncrementalIndex hydrant : hydrants) {
      indexes.add(load(indexMerger.persist(hydrant, temporaryFolder.newFolder(), indexSpec, null)));
    }
    final QueryableIndex firstMerge = merge(indexes.subList(0, 2), indexSpec);
    final List<QueryableIndex> remaining = new ArrayList<>(indexes.subList(2, indexes.size()));
    remaining.add(firstMerge);
    indexes.add(firstMerge);
    indexes.add(merge(remaining, indexSpec));
    return indexes;
  }

  private QueryableIndex merge(List<QueryableIndex> indexes, IndexSpec indexSpec) throws IOException
  {
    final AggregatorFactory[] aggregators = indexes.get(0).getMetadata().getAggregators();
    return load(
        indexMerger.mergeQueryableIndex(
            indexes,
            rollup,
            aggregators == null ? new AggregatorFactory[0] : aggregators,
            temporaryFolder.newFolder(),
            indexSpec,
            null,
            -1
        )
    );
  }

  private QueryableIndex load(File segmentDir) throws IOException
  {
    return closer.closeLater(indexIO.loadIndex(segmentDir));
  }

  private static IncrementalIndex makeIncrementalIndex(IncrementalIndexSchema schema, List<InputRow> rows)
  {
    final IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(schema)
        .setMaxRowCount(1_000_000)
        .build();
    rows.forEach(index::add);
    return index;
  }

  private static AggregateProjectionSpec projection(String name, @Nullable DimFilter filter, String... dimensions)
  {
    return AggregateProjectionSpec.builder(name)
                                  .filter(filter)
                                  .groupingColumns(
                                      Arrays.stream(dimensions)
                                            .map(StringDimensionSchema::new)
                                            .toArray(StringDimensionSchema[]::new)
                                  )
                                  .aggregators(new LongSumAggregatorFactory("sum", "metric"))
                                  .build();
  }

  /**
   * Returns between 0 and 3 values, which may contain duplicates and nulls.
   */
  private static List<String> randomValues(Random random)
  {
    final List<String> values = new ArrayList<>();
    for (int i = random.nextInt(4); i > 0; i--) {
      values.add(random.nextInt(10) == 0 ? null : "v" + random.nextInt(20));
    }
    return values;
  }

  private static List<String> dimensionsOf(Map<String, Object> event)
  {
    return event.keySet().stream().filter(name -> !"metric".equals(name)).sorted().toList();
  }

  /**
   * Returns null for columns without a dictionary, such as numeric columns.
   */
  @Nullable
  private static DictionaryEncodedStringValueIndex bitmaps(QueryableIndex index, String dimension)
  {
    final ColumnIndexSupplier indexSupplier = index.getColumnHolder(dimension).getIndexSupplier();
    return indexSupplier == null ? null : indexSupplier.as(DictionaryEncodedStringValueIndex.class);
  }
}
