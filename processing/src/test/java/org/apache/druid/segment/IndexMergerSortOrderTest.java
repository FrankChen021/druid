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

import com.google.common.collect.ImmutableList;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.guava.Comparators;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexAdapter;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Tests merging of indexes that have different columns.
 */
@ParameterizedClass(name = "{0}")
@MethodSource("mergers")
public class IndexMergerSortOrderTest extends InitializedNullHandlingTest
{
  private static final String TIME = ColumnHolder.TIME_COLUMN_NAME;
  private static final AggregatorFactory[] METRICS = {new CountAggregatorFactory("cnt")};
  private static final IndexIO INDEX_IO = TestHelper.getTestIndexIO();

  public static Stream<Named<IndexMerger>> mergers()
  {
    final SegmentWriteOutMediumFactory factory = TmpFileSegmentWriteOutMediumFactory.instance();
    return Stream.of(
        Named.of("V9", new IndexMergerV9(TestHelper.JSON_MAPPER, INDEX_IO, factory, false)),
        Named.of("V9 with empty columns", new IndexMergerV9(TestHelper.JSON_MAPPER, INDEX_IO, factory, true)),
        Named.of("V10", new IndexMergerV10(TestHelper.JSON_MAPPER, INDEX_IO, factory))
    );
  }

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();
  @RegisterExtension
  public final CloserExtension closer = new CloserExtension(false);

  private final IndexMerger merger;

  public IndexMergerSortOrderTest(IndexMerger merger)
  {
    this.merger = merger;
  }

  @Test
  public void testRowsAreSortedAndRolledUp() throws IOException
  {
    final List<IndexableAdapter> indexes = List.of(
        persist(
            createIndex(
                List.of("channel", TIME),
                Map.of("channel", "a", TIME, 10L),
                Map.of("channel", "b", TIME, 1L)
            )
        ),
        persist(createIndex(List.of("channel", TIME), Map.of("channel", "b", TIME, 1L))),
        persist(createIndex(List.of("channel", TIME, "page"), Map.of("channel", "c", TIME, 5L, "page", "x")))
    );

    // Merge all of them at once, and in phases of two indexes.
    for (final int maxColumnsToMerge : new int[]{IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE, 1}) {
      final QueryableIndex merged = merge(indexes, maxColumnsToMerge);
      Assertions.assertEquals(orderings("channel", TIME), merged.getOrdering());
      Assertions.assertEquals(
          List.of(
              Arrays.asList("a", 10L, null, 1L),
              Arrays.asList("b", 1L, null, 2L),
              Arrays.asList("c", 5L, "x", 1L)
          ),
          readRows(merged, List.of("channel", TIME, "page", "cnt"))
      );
    }
  }

  @Test
  public void testNoRowIsLost() throws IOException
  {
    // If the rows of these indexes are not all compared by the same order, the row of "a" is added to the one of "b".
    final QueryableIndex merged = merge(
        List.of(
            persist(createIndex(List.of("channel", TIME), Map.of("channel", "b", TIME, 1L))),
            persist(createIndex(List.of("channel", TIME), Map.of("channel", "b", TIME, 1L))),
            persist(createIndex(List.of("channel", TIME, "page"), Map.of("channel", "a", TIME, 2L, "page", "x")))
        ),
        IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
    );
    Assertions.assertEquals(
        List.of(
            Arrays.asList("a", 2L, "x", 1L),
            Arrays.asList("b", 1L, null, 2L)
        ),
        readRows(merged, List.of("channel", TIME, "page", "cnt"))
    );
  }

  @Test
  public void testNoIndexHasAllColumns() throws IOException
  {
    final IncrementalIndex index1 = createIndex(
        List.of("channel", TIME, "z", "a"),
        Map.of("channel", "a", TIME, 10L, "z", "1", "a", "2"),
        Map.of("channel", "a", TIME, 10L, "z", "2", "a", "1")
    );
    final IncrementalIndex index2 = createIndex(
        List.of("channel", TIME, "z", "a"),
        Map.of("channel", "a", TIME, 10L, "z", "2", "a", "1")
    );
    final IncrementalIndex index3 = createIndex(
        List.of("channel", TIME, "b"),
        Map.of("channel", "b", TIME, 1L, "b", "1")
    );

    final List<IndexableAdapter> persisted = List.of(persist(index1), persist(index2), persist(index3));
    final List<IndexableAdapter> inMemory = List.of(adapt(index1), adapt(index2), adapt(index3));
    for (final List<IndexableAdapter> indexes : List.of(persisted, inMemory)) {
      final QueryableIndex merged = merge(indexes, IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE);
      Assertions.assertEquals(orderings("channel", TIME), merged.getOrdering());
      Assertions.assertEquals(List.of("channel", "b", "z", "a"), ImmutableList.copyOf(merged.getAvailableDimensions()));
      Assertions.assertEquals(
          List.of(
              Arrays.asList("a", 10L, null, "1", "2", 1L),
              Arrays.asList("a", 10L, null, "2", "1", 2L),
              Arrays.asList("b", 1L, "1", null, null, 1L)
          ),
          readRows(merged, List.of("channel", TIME, "b", "z", "a", "cnt"))
      );
    }

    Assertions.assertEquals(
        List.of("channel", "b", "z", "a"),
        IndexMerger.getMergedDimensionsFromQueryableIndexes(
            persisted.stream().map(index -> ((QueryableIndexIndexableAdapter) index).getQueryableIndex()).toList(),
            null
        )
    );
  }

  @Test
  public void testOppositeColumnOrders() throws IOException
  {
    // Rows with equal "p" and "q" may not be next to each other, so they may not all be rolled up.
    // But no row is lost, and they are sorted by the columns that the segment claims to be sorted by.
    final QueryableIndex merged = merge(
        List.of(
            persist(
                createIndex(
                    List.of("channel", TIME, "p", "q"),
                    Map.of("channel", "a", TIME, 10L, "p", "1", "q", "2"),
                    Map.of("channel", "a", TIME, 10L, "p", "2", "q", "1"),
                    Map.of("channel", "b", TIME, 1L, "p", "1", "q", "1")
                )
            ),
            persist(
                createIndex(
                    List.of("channel", TIME, "q", "p"),
                    Map.of("channel", "a", TIME, 10L, "p", "1", "q", "2"),
                    Map.of("channel", "a", TIME, 10L, "p", "2", "q", "1"),
                    Map.of("channel", "b", TIME, 1L, "p", "1", "q", "1")
                )
            )
        ),
        IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
    );
    Assertions.assertEquals(orderings("channel", TIME), merged.getOrdering());

    final Map<List<Object>, Long> counts = new HashMap<>();
    final List<List<Object>> sortColumns = new ArrayList<>();
    for (final List<Object> row : readRows(merged, List.of("channel", TIME, "p", "q", "cnt"))) {
      counts.merge(row.subList(0, 4), (Long) row.get(4), Long::sum);
      sortColumns.add(row.subList(0, 2));
    }
    Assertions.assertEquals(
        Map.of(List.of("a", 10L, "1", "2"), 2L, List.of("a", 10L, "2", "1"), 2L, List.of("b", 1L, "1", "1"), 2L),
        counts
    );
    Assertions.assertEquals(sortColumns.stream().sorted(rowComparator()).toList(), sortColumns);
  }

  @Test
  public void testDifferentTimePositions() throws IOException
  {
    // The common sort order is only "channel". A segment without time in its sort order isn't supported.
    final List<IndexableAdapter> indexes = List.of(
        persist(createIndex(List.of("channel", TIME), Map.of("channel", "a", TIME, 10L))),
        persist(createIndex(List.of("channel", "region", TIME), Map.of("channel", "a", "region", "x", TIME, 1L)))
    );
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> merge(indexes, IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE)
    );
    Assertions.assertEquals("sortOrder[[channel ASC]] must include[__time]", e.getMessage());
  }

  @Test
  public void testSortedByTimeFirst() throws IOException
  {
    // No index has all columns, and they have only the time in common.
    final QueryableIndex merged = merge(
        List.of(
            persist(createIndex(List.of(TIME, "z", "b"), Map.of("z", "1", "b", "1", TIME, 10L))),
            persist(createIndex(List.of(TIME, "a"), Map.of("a", "1", TIME, 10L), Map.of("a", "2", TIME, 1L)))
        ),
        IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
    );
    Assertions.assertEquals(orderings(TIME), merged.getOrdering());
    Assertions.assertEquals(List.of("a", "z", "b"), ImmutableList.copyOf(merged.getAvailableDimensions()));
    Assertions.assertEquals(
        List.of(
            Arrays.asList(1L, "2", null, null, 1L),
            Arrays.asList(10L, null, "1", "1", 1L),
            Arrays.asList(10L, "1", null, null, 1L)
        ),
        readRows(merged, List.of(TIME, "a", "z", "b", "cnt"))
    );
  }

  @Test
  public void testSortedByTimeAndCommonColumn() throws IOException
  {
    final List<IndexableAdapter> indexes = List.of(
        persist(
            createIndex(
                List.of(TIME, "z", "b"),
                Map.of(TIME, 10L, "z", "1", "b", "2"),
                Map.of(TIME, 10L, "z", "2", "b", "1")
            )
        ),
        persist(createIndex(List.of(TIME, "z", "b"), Map.of(TIME, 10L, "z", "2", "b", "1"))),
        persist(createIndex(List.of(TIME, "z", "a"), Map.of(TIME, 10L, "z", "1", "a", "1")))
    );

    // Merge all of them at once, and in phases of two indexes.
    for (final int maxColumnsToMerge : new int[]{IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE, 1}) {
      final QueryableIndex merged = merge(indexes, maxColumnsToMerge);
      Assertions.assertEquals(orderings(TIME, "z"), merged.getOrdering());
      Assertions.assertEquals(List.of("z", "a", "b"), ImmutableList.copyOf(merged.getAvailableDimensions()));
      Assertions.assertEquals(
          List.of(
              Arrays.asList(10L, "1", null, "2", 1L),
              Arrays.asList(10L, "1", "1", null, 1L),
              Arrays.asList(10L, "2", null, "1", 2L)
          ),
          readRows(merged, List.of(TIME, "z", "a", "b", "cnt"))
      );
    }
  }

  @Test
  public void testSortedByTimeWithOppositeColumnOrders() throws IOException
  {
    final QueryableIndex merged = merge(
        List.of(
            persist(createIndex(List.of(TIME, "z", "p", "q"), Map.of(TIME, 10L, "z", "1", "p", "2", "q", "1"))),
            persist(createIndex(List.of(TIME, "z", "q", "p"), Map.of(TIME, 10L, "z", "2", "p", "1", "q", "1")))
        ),
        IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
    );
    Assertions.assertEquals(orderings(TIME, "z"), merged.getOrdering());
    Assertions.assertEquals(
        List.of(List.of(10L, "1", "2", "1"), List.of(10L, "2", "1", "1")),
        readRows(merged, List.of(TIME, "z", "p", "q"))
    );
  }

  @Test
  public void testSortColumnsWithoutValues() throws IOException
  {
    // Each index is sorted by all columns, but one of its columns has only nulls. V9 may omit such a column.
    final List<String> columns = List.of(TIME, "z", "b", "a");
    final List<IndexableAdapter> indexes = List.of(
        persist(
            createIndex(columns, Map.of(TIME, 10L, "z", "1", "b", "2"), Map.of(TIME, 10L, "z", "2", "b", "1"))
        ),
        persist(createIndex(columns, Map.of(TIME, 10L, "z", "2", "a", "1")))
    );
    for (final DimensionsSpec dimensionsSpec : Arrays.asList(null, createDimensionsSpec(columns))) {
      final QueryableIndex merged = merge(indexes, true, dimensionsSpec, IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE);
      Assertions.assertEquals(orderings(TIME, "z", "b", "a"), merged.getOrdering());
      Assertions.assertEquals(
          List.of(
              Arrays.asList(10L, "1", "2", null, 1L),
              Arrays.asList(10L, "2", null, "1", 1L),
              Arrays.asList(10L, "2", "1", null, 1L)
          ),
          readRows(merged, List.of(TIME, "z", "b", "a", "cnt"))
      );
    }
  }

  /**
   * Compares merged rows with the same rows, sorted and combined in plain Java.
   */
  @Test
  public void testRandomColumnsAndRows() throws IOException
  {
    for (int seed = 0; seed < 200; seed++) {
      final Random random = new Random(seed);

      // All indexes have the first columns, and each has some of the others.
      final List<String> columns = new ArrayList<>(List.of("string1", "string2", "long", "auto1", "auto2"));
      Collections.shuffle(columns, random);
      final int numCommonColumns = 2 + random.nextInt(3);
      columns.add(random.nextInt(numCommonColumns), TIME);

      final List<Map<String, Object>> allRows = new ArrayList<>();
      final List<IndexableAdapter> indexes = new ArrayList<>();
      final int numIndexes = 2 + random.nextInt(4);
      final boolean inMemory = random.nextBoolean();
      final boolean rollup = random.nextBoolean();
      // Indexes with the same spec are sorted by all columns, also by those that have only nulls.
      final boolean sameSpec = random.nextBoolean();
      for (int i = 0; i < numIndexes; i++) {
        final List<String> indexColumns = new ArrayList<>(columns);
        indexColumns.subList(numCommonColumns, columns.size()).removeIf(column -> random.nextBoolean());
        final IncrementalIndex index = createIndex(sameSpec ? columns : indexColumns, rollup);
        final int numRows = 1 + random.nextInt(10);
        for (int j = 0; j < numRows; j++) {
          final Map<String, Object> row = randomRow(indexColumns, random);
          allRows.add(row);
          addRow(index, row);
        }
        indexes.add(inMemory ? adapt(index) : persist(index));
      }

      final QueryableIndex merged = merge(
          indexes,
          rollup,
          sameSpec ? createDimensionsSpec(columns) : null,
          IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
      );

      final List<String> ordering = merged.getOrdering().stream().map(OrderBy::getColumnName).toList();
      Assertions.assertEquals(
          columns.subList(0, numCommonColumns),
          ordering.subList(0, numCommonColumns),
          "seed " + seed
      );

      // Beyond its ordering, the segment is sorted by the other dimensions.
      final Set<String> sortColumns = new LinkedHashSet<>(ordering);
      merged.getAvailableDimensions().forEach(sortColumns::add);
      sortColumns.addAll(columns);

      final Map<List<Object>, Long> expected = new TreeMap<>(rowComparator());
      for (final Map<String, Object> row : allRows) {
        expected.merge(sortColumns.stream().map(row::get).toList(), 1L, Long::sum);
      }
      final List<List<Object>> expectedRows = new ArrayList<>();
      expected.forEach((row, count) -> {
        final List<Object> rowWithCount = Stream.concat(row.stream(), Stream.of(rollup ? count : 1L)).toList();
        expectedRows.addAll(Collections.nCopies(rollup ? 1 : count.intValue(), rowWithCount));
      });

      final List<String> resultColumns = new ArrayList<>(sortColumns);
      resultColumns.add("cnt");
      Assertions.assertEquals(expectedRows, readRows(merged, resultColumns), "seed " + seed);
    }
  }

  private static Map<String, Object> randomRow(List<String> columns, Random random)
  {
    final Map<String, Object> row = new HashMap<>();
    for (final String column : columns) {
      final long value = random.nextInt(3);
      if (TIME.equals(column)) {
        row.put(column, value);
      } else if (value > 0) {
        row.put(column, "long".equals(column) ? value : String.valueOf(value));
      }
    }
    return row;
  }

  /**
   * Compares the values of two rows one after the other, nulls first.
   */
  @SuppressWarnings({"unchecked", "rawtypes"})
  private static Comparator<List<Object>> rowComparator()
  {
    return (Comparator) Comparators.<Comparable>naturalNullsFirst().lexicographical();
  }

  private static List<OrderBy> orderings(String... columns)
  {
    return Arrays.stream(columns).map(OrderBy::ascending).toList();
  }

  /**
   * Creates an index that has the given columns and is sorted by them.
   */
  @SafeVarargs
  private static IncrementalIndex createIndex(List<String> columns, Map<String, Object>... rows)
  {
    final IncrementalIndex index = createIndex(columns, true);
    for (final Map<String, Object> row : rows) {
      addRow(index, row);
    }
    return index;
  }

  private static DimensionsSpec createDimensionsSpec(List<String> columns)
  {
    final List<DimensionSchema> dimensions = new ArrayList<>();
    for (final String column : columns) {
      if (column.startsWith("auto")) {
        dimensions.add(AutoTypeColumnSchema.of(column));
      } else if (TIME.equals(column) || "long".equals(column)) {
        dimensions.add(new LongDimensionSchema(column));
      } else {
        dimensions.add(new StringDimensionSchema(column));
      }
    }
    return DimensionsSpec.builder()
                         .setDimensions(dimensions)
                         .setForceSegmentSortByTime(TIME.equals(columns.get(0)))
                         .build();
  }

  private static IncrementalIndex createIndex(List<String> columns, boolean rollup)
  {
    return new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            IncrementalIndexSchema.builder()
                                  .withDimensionsSpec(createDimensionsSpec(columns))
                                  .withMetrics(METRICS)
                                  .withRollup(rollup)
                                  .build()
        )
        .setMaxRowCount(1000)
        .build();
  }

  private static void addRow(IncrementalIndex index, Map<String, Object> row)
  {
    index.add(new MapBasedInputRow((Long) row.get(TIME), List.copyOf(row.keySet()), row));
  }

  private static IndexableAdapter adapt(IncrementalIndex index)
  {
    return new IncrementalIndexAdapter(index.getInterval(), index, new RoaringBitmapFactory());
  }

  private IndexableAdapter persist(IncrementalIndex index) throws IOException
  {
    return new QueryableIndexIndexableAdapter(
        closer.closeLater(
            INDEX_IO.loadIndex(merger.persist(index, temporaryFolder.newFolder(), IndexSpec.getDefault(), null))
        )
    );
  }

  private QueryableIndex merge(List<IndexableAdapter> indexes, int maxColumnsToMerge) throws IOException
  {
    return merge(indexes, true, null, maxColumnsToMerge);
  }

  private QueryableIndex merge(
      List<IndexableAdapter> indexes,
      boolean rollup,
      @Nullable DimensionsSpec dimensionsSpec,
      int maxColumnsToMerge
  ) throws IOException
  {
    return closer.closeLater(
        INDEX_IO.loadIndex(
            merger.merge(
                indexes,
                rollup,
                METRICS,
                temporaryFolder.newFolder(),
                dimensionsSpec,
                IndexSpec.getDefault(),
                maxColumnsToMerge
            )
        )
    );
  }

  /**
   * Returns the values of the given columns for all rows, in the order of the segment.
   */
  private static List<List<Object>> readRows(QueryableIndex index, List<String> columns)
  {
    final List<List<Object>> rows = new ArrayList<>();
    final CursorFactory cursorFactory = new QueryableIndexCursorFactory(index);
    try (CursorHolder cursorHolder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      final Cursor cursor = cursorHolder.asCursor();
      final List<ColumnValueSelector<?>> selectors = new ArrayList<>();
      for (final String column : columns) {
        selectors.add(cursor.getColumnSelectorFactory().makeColumnValueSelector(column));
      }
      while (!cursor.isDone()) {
        final List<Object> row = new ArrayList<>();
        for (final ColumnValueSelector<?> selector : selectors) {
          row.add(selector.getObject());
        }
        rows.add(row);
        cursor.advance();
      }
    }
    return rows;
  }
}
