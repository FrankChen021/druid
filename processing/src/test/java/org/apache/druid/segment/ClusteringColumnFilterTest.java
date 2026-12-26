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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.ClusteredValueGroupsBaseTableProjectionSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.file.CountingRangeReader;
import org.apache.druid.segment.filter.Filters;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexCursorFactory;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.projections.Projections;
import org.apache.druid.segment.projections.TableClusterGroupSpec;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs many filters on a clustered table and on a plain table with the same rows. Both must return the same rows,
 * although filters on clustering columns are decided once per cluster group and not once per row.
 */
class ClusteringColumnFilterTest extends PartialQueryableIndexCursorFactoryTestBase
{
  private static final long TIMESTAMP = DateTimes.of("2026-01-01").getMillis();
  private static final List<String> CLUSTERING_COLUMNS = List.of("stringKey", "longKey", "doubleKey", "floatKey");

  private static final ClusteredValueGroupsBaseTableProjectionSpec CLUSTER_SPEC =
      ClusteredValueGroupsBaseTableProjectionSpec.builder()
          .columns(
              new StringDimensionSchema("stringKey"),
              new LongDimensionSchema("longKey"),
              new DoubleDimensionSchema("doubleKey"),
              new FloatDimensionSchema("floatKey"),
              new LongDimensionSchema("id"),
              new LongDimensionSchema("val"),
              new LongDimensionSchema("__time")
          )
          .clusteringColumns(CLUSTERING_COLUMNS)
          .build();

  /**
   * No two rows have the same values in all clustering columns, so each row is in its own cluster group.
   */
  private static final List<InputRow> ROWS = List.of(
      row(0, null, null, null, null, null),
      row(1, null, 1L, 1.0, 1.5f, 1L),
      row(2, "a", null, 2.5, 0.1f, 1L),
      row(3, "a", 1L, null, 10.0f, 2L),
      row(4, "1", 2L, 1.0, null, null),
      row(5, "10", 10L, 10.0, 1.0f, 1L),
      row(6, "1.5", 3_000_000_000L, 1.5, 1.5f, 2L),
      row(7, "", 0L, 0.0, 0.0f, 1L)
  );

  private static final Map<ColumnType, List<Object>> MATCH_VALUES = ImmutableMap.of(
      ColumnType.STRING, List.of("", "1", "1.5", "a"),
      ColumnType.LONG, List.of(0L, 1L, 10L, 3_000_000_000L),
      ColumnType.DOUBLE, List.of(0.0, 0.1, 1.0, 1.5),
      ColumnType.FLOAT, List.of(0.0f, 0.1f, 1.0f, 1.5f)
  );

  @RegisterExtension
  public static final TemporaryFolderExtension SHARED_TEMPORARY_FOLDER = TemporaryFolderExtension.classScoped();

  private static final Closer CLOSER = Closer.create();

  private static List<Filter> filters;
  private static QueryableIndex plainIndex;
  private static File clusteredSegmentDir;
  private static QueryableIndex clusteredIndex;
  private static IncrementalIndex clusteredIncrementalIndex;

  @BeforeAll
  static void setUpTables() throws IOException
  {
    filters = makeFilters();
    plainIndex = CLOSER.register(indexBuilder(null).buildMMappedIndex());
    final IndexBuilder clustered = indexBuilder(CLUSTER_SPEC);
    clusteredSegmentDir = clustered.buildMMappedIndexFile();
    clusteredIndex = CLOSER.register(clustered.getIndexIO().loadIndex(clusteredSegmentDir));
    clusteredIncrementalIndex = CLOSER.register(clustered.buildIncrementalIndex());
  }

  @AfterAll
  static void closeTables() throws IOException
  {
    CLOSER.close();
  }

  @Test
  void testStoredSegment()
  {
    assertSameRowsAsPlainTable(cursorFactory(clusteredIndex), false);
  }

  @Test
  void testStoredSegmentVectorized()
  {
    assertSameRowsAsPlainTable(cursorFactory(clusteredIndex), true);
  }

  @Test
  void testPartialSegment() throws IOException
  {
    try (IndexAndMapper opened = openIndex(new CountingRangeReader(clusteredSegmentDir), "partial")) {
      final PartialQueryableIndex index = opened.index();
      assertSameRowsAsPlainTable(
          new PartialQueryableIndexCursorFactory(
              index,
              QueryableIndexTimeBoundaryInspector.create(index),
              noOpAcquirer(directExec())
          ),
          false
      );
    }
  }

  @Test
  void testInMemoryTable()
  {
    assertSameRowsAsPlainTable(new IncrementalIndexCursorFactory(clusteredIncrementalIndex), false);
  }

  @Test
  void testGroupsWithoutMatchingRowsAreSkipped()
  {
    for (Filter filter : filters) {
      if (CLUSTERING_COLUMNS.containsAll(filter.getRequiredColumns())) {
        final List<TableClusterGroupSpec> groups = Projections.planClusterGroupQuery(
            clusteredIndex.getClusterGroupSchemas(),
            CursorBuildSpec.builder().setFilter(filter).build()
        ).survivingGroups();
        Assertions.assertEquals(
            matchingIds(cursorFactory(plainIndex), filter, false).size(),
            groups.size(),
            filter.toString()
        );
      }
    }
  }

  /**
   * Compares each clustering column with values of each type, and combines the comparisons with NOT, AND and OR.
   * The filters are written as JSON and read back like in a query, which changes the Java class of some values.
   */
  private static List<Filter> makeFilters() throws IOException
  {
    final List<DimFilter> comparisons = new ArrayList<>();
    for (String column : CLUSTERING_COLUMNS) {
      comparisons.add(NullFilter.forColumn(column));
      MATCH_VALUES.forEach((type, values) -> {
        for (Object value : values) {
          comparisons.add(new EqualityFilter(column, type, value, null));
        }
        final List<Object> valuesWithNull = new ArrayList<>(values.subList(1, 3));
        comparisons.add(new TypedInFilter(column, type, List.copyOf(valuesWithNull), null, null));
        valuesWithNull.add(null);
        comparisons.add(new TypedInFilter(column, type, valuesWithNull, null, null));
      });
    }

    final List<DimFilter> dimFilters = new ArrayList<>();
    for (DimFilter comparison : comparisons) {
      for (DimFilter filter : List.of(comparison, NotDimFilter.of(comparison))) {
        dimFilters.add(filter);
        for (String otherColumn : List.of("longKey", "val")) {
          final DimFilter other = new EqualityFilter(otherColumn, ColumnType.LONG, 1L, null);
          final DimFilter and = new AndDimFilter(filter, other);
          final DimFilter or = new OrDimFilter(filter, other);
          Collections.addAll(dimFilters, and, or, NotDimFilter.of(and), NotDimFilter.of(or));
        }
      }
    }

    final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();
    final List<Filter> fromJson = new ArrayList<>();
    for (DimFilter dimFilter : dimFilters) {
      fromJson.add(Filters.toFilter(jsonMapper.readValue(jsonMapper.writeValueAsBytes(dimFilter), DimFilter.class)));
    }
    return fromJson;
  }

  private static void assertSameRowsAsPlainTable(CursorFactory clustered, boolean vectorize)
  {
    for (Filter filter : filters) {
      Assertions.assertEquals(
          matchingIds(cursorFactory(plainIndex), filter, vectorize),
          matchingIds(clustered, filter, vectorize),
          filter.toString()
      );
    }
  }

  private static List<Long> matchingIds(CursorFactory cursorFactory, Filter filter, boolean vectorize)
  {
    final List<Long> ids = new ArrayList<>();
    final CursorBuildSpec buildSpec = CursorBuildSpec.builder().setFilter(filter).build();
    try (AsyncCursorHolder asyncHolder = cursorFactory.makeCursorHolderAsync(buildSpec);
         CursorHolder holder = asyncHolder.release()) {
      if (vectorize) {
        final VectorCursor cursor = holder.asVectorCursor();
        final VectorValueSelector idSelector = cursor.getColumnSelectorFactory().makeValueSelector("id");
        for (; !cursor.isDone(); cursor.advance()) {
          Arrays.stream(idSelector.getLongVector(), 0, cursor.getCurrentVectorSize()).forEach(ids::add);
        }
      } else {
        final Cursor cursor = holder.asCursor();
        final ColumnValueSelector<?> idSelector = cursor.getColumnSelectorFactory().makeColumnValueSelector("id");
        for (; !cursor.isDone(); cursor.advance()) {
          ids.add(idSelector.getLong());
        }
      }
    }
    Collections.sort(ids);
    return ids;
  }

  private static CursorFactory cursorFactory(QueryableIndex index)
  {
    return new QueryableIndexCursorFactory(index, QueryableIndexTimeBoundaryInspector.create(index));
  }

  private static IndexBuilder indexBuilder(@Nullable ClusteredValueGroupsBaseTableProjectionSpec clusterSpec)
      throws IOException
  {
    final IncrementalIndexSchema schema = IncrementalIndexSchema.builder()
                                                                .withMinTimestamp(TIMESTAMP)
                                                                .withQueryGranularity(Granularities.NONE)
                                                                .withDimensionsSpec(CLUSTER_SPEC.getDimensionsSpec())
                                                                .withRollup(false)
                                                                .withClusterSpec(clusterSpec)
                                                                .build();
    return IndexBuilder.create()
                       .useV10()
                       .tmpDir(SHARED_TEMPORARY_FOLDER.newFolder())
                       .schema(schema)
                       .indexSpec(IndexSpec.builder().withMetadataCompression(CompressionStrategy.NONE).build())
                       .rows(ROWS);
  }

  private static InputRow row(
      long id,
      @Nullable String stringKey,
      @Nullable Long longKey,
      @Nullable Double doubleKey,
      @Nullable Float floatKey,
      @Nullable Long val
  )
  {
    final Map<String, Object> event = new HashMap<>();
    event.put("id", id);
    event.put("stringKey", stringKey);
    event.put("longKey", longKey);
    event.put("doubleKey", doubleKey);
    event.put("floatKey", floatKey);
    event.put("val", val);
    return new MapBasedInputRow(TIMESTAMP, List.copyOf(event.keySet()), event);
  }
}
