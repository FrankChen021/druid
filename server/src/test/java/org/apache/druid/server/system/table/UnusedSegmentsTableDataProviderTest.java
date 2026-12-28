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


package org.apache.druid.server.system.table;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.metadata.MetadataStorageTablesConfig;
import org.apache.druid.metadata.SqlUnusedSegmentsReader;
import org.apache.druid.metadata.TestDerbyConnector;
import org.apache.druid.metadata.UnusedSegmentRecord;
import org.apache.druid.metadata.UnusedSegmentsFilter;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class UnusedSegmentsTableDataProviderTest
{
  @RegisterExtension
  public static final TestDerbyConnector.DerbyConnectorRule5 DERBY_CONNECTOR_RULE =
      new TestDerbyConnector.DerbyConnectorRule5();

  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();
  private static final DataSegment WIKI = DataSegment.builder(SegmentId.of("wiki", Intervals.of("2026-01-01/2026-01-02"), "v1", 3))
                                                     .shardSpec(new NumberedShardSpec(3, 4))
                                                     .dimensions(List.of("page"))
                                                     .metrics(List.of("count"))
                                                     .size(100)
                                                     .totalRows(10)
                                                     .binaryVersion(9)
                                                     .build();
  private static final DataSegment KOALA = DataSegment.builder(WIKI).dataSource("koala").build();

  private static ScheduledExecutorService watchdog;
  private static UnusedSegmentsTableDataProvider provider;

  @BeforeAll
  public static void setUpClass() throws IOException
  {
    final TestDerbyConnector connector = DERBY_CONNECTOR_RULE.getConnector();
    final MetadataStorageTablesConfig tablesConfig = DERBY_CONNECTOR_RULE.metadataTablesConfigSupplier().get();
    connector.createSegmentTable();
    for (final DataSegment segment : List.of(WIKI, KOALA)) {
      DERBY_CONNECTOR_RULE.segments().update(
          """
          INSERT INTO %1$s
            (id, dataSource, created_date, start, "end", partitioned, version, used, payload, used_status_last_updated,
            upgraded_from_segment_id)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          """,
          segment.getId().toString(),
          segment.getDataSource(),
          "2026-01-10T00:00:00.000Z",
          segment.getInterval().getStart().toString(),
          segment.getInterval().getEnd().toString(),
          true,
          segment.getVersion(),
          false,
          JSON_MAPPER.writeValueAsBytes(segment),
          "2026-02-01T00:00:00.000Z",
          "parent"
      );
    }
    watchdog = Execs.scheduledSingleThreaded("UnusedSegmentsTableDataProviderTest-%d");
    provider = new UnusedSegmentsTableDataProvider(
        new SqlUnusedSegmentsReader(connector, tablesConfig, watchdog),
        column -> connector.comparesColumnExactly(tablesConfig.getSegmentsTable(), column.getColumnName()),
        JSON_MAPPER
    );
  }

  @AfterAll
  public static void tearDownClass()
  {
    watchdog.shutdownNow();
  }

  /**
   * Only the segments-table columns behind the columns the query reads are read, as for {@code COUNT(*)}, which reads
   * only the datasource, for authorization.
   */
  @Test
  public void testReadsOnlyNeededStoreColumns()
  {
    Assertions.assertEquals(
        Set.of(UnusedSegmentsFilter.Column.DATASOURCE),
        UnusedSegmentsTableDataProvider.getStoreColumns(
            SystemTableColumnSelection.of(signature(), Set.of(), Set.of("datasource"))
        )
    );
    Assertions.assertEquals(
        Set.of(
            UnusedSegmentsFilter.Column.ID,
            UnusedSegmentsFilter.Column.DATASOURCE,
            UnusedSegmentsFilter.Column.PAYLOAD
        ),
        UnusedSegmentsTableDataProvider.getStoreColumns(
            SystemTableColumnSelection.of(signature(), Set.of("size"), Set.of("datasource"))
        )
    );
    Assertions.assertEquals(
        Set.of(UnusedSegmentsFilter.Column.values()),
        UnusedSegmentsTableDataProvider.getStoreColumns(SystemTableColumnSelection.all(signature()))
    );
  }

  @Test
  public void testRowHasEveryColumn()
  {
    final List<Object[]> rows = read(List.of(datasourceIs("wiki")), SystemTableColumnSelection.all(signature()), Map.of());
    Assertions.assertEquals(1, rows.size());
    final Map<String, Object> row = toMap(rows.get(0));
    Assertions.assertEquals(WIKI.getId().toString(), row.get("segment_id"));
    Assertions.assertEquals("wiki", row.get("datasource"));
    Assertions.assertEquals("2026-01-01T00:00:00.000Z", row.get("start"));
    Assertions.assertEquals("2026-01-02T00:00:00.000Z", row.get("end"));
    Assertions.assertEquals("v1", row.get("version"));
    Assertions.assertEquals(3L, row.get("partition_num"));
    Assertions.assertEquals(100L, row.get("size"));
    Assertions.assertEquals(10L, row.get("num_rows"));
    Assertions.assertEquals("{\"type\":\"numbered\",\"partitionNum\":3,\"partitions\":4}", row.get("shard_spec"));
    Assertions.assertEquals("[\"page\"]", row.get("dimensions"));
    Assertions.assertEquals("[\"count\"]", row.get("metrics"));
    Assertions.assertNull(row.get("last_compaction_state"));
    Assertions.assertEquals(9L, row.get("binary_version"));
    Assertions.assertEquals(DateTimes.of("2026-01-10").getMillis(), row.get("created_date"));
    Assertions.assertEquals(DateTimes.of("2026-02-01").getMillis(), row.get("used_status_last_updated"));
    Assertions.assertEquals("parent", row.get("upgraded_from_segment_id"));
  }

  /**
   * Columns the query doesn't read are left null, and the payload isn't read when no payload column is.
   */
  @Test
  public void testUnreadColumnsAreNull()
  {
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(signature(), Set.of("segment_id"), Set.of("datasource"));
    final Map<String, Object> row = toMap(read(List.of(datasourceIs("koala")), columns, Map.of()).get(0));
    Assertions.assertEquals(KOALA.getId().toString(), row.get("segment_id"));
    Assertions.assertEquals("koala", row.get("datasource"));
    Assertions.assertNull(row.get("size"));
    Assertions.assertNull(row.get("version"));
  }

  /**
   * The provider stops after the row limit only when its conditions select exactly the rows the filters match.
   */
  @Test
  public void testRowLimit()
  {
    final Map<String, Object> limitOne = Map.of(QueryContextParameters.SYSTEM_TABLE_ROW_LIMIT.getName(), 1);
    Assertions.assertEquals(1, read(List.of(), SystemTableColumnSelection.all(signature()), limitOne).size());
    Assertions.assertEquals(
        1,
        read(List.of(new InDimFilter("datasource", Set.of("wiki", "koala"))), SystemTableColumnSelection.all(signature()), limitOne)
            .size()
    );
    // LIKE isn't sent to the metadata store, so the provider must return every row for the query to filter.
    Assertions.assertEquals(
        2,
        read(List.of(new LikeDimFilter("datasource", "%a%", null, null, null).toFilter()), SystemTableColumnSelection.all(signature()), limitOne)
            .size()
    );
  }

  @Test
  public void testEqualityFilterIsExactOnlyWhereColumnComparesExactly()
  {
    final List<Filter> filters = List.of(datasourceIs("wiki"));
    Assertions.assertEquals(
        new UnusedSegmentsFilter(Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("wiki")), Map.of(), 5),
        UnusedSegmentsTableDataProvider.toUnusedSegmentsFilter(filters, 5, column -> true)
    );
    Assertions.assertEquals(
        new UnusedSegmentsFilter(Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("wiki")), Map.of(), null),
        UnusedSegmentsTableDataProvider.toUnusedSegmentsFilter(filters, 5, column -> false)
    );
  }

  @Test
  public void testEqualityFiltersOnOneColumnIntersect()
  {
    final UnusedSegmentsFilter filter = UnusedSegmentsTableDataProvider.toUnusedSegmentsFilter(
        List.of(new InDimFilter("datasource", Set.of("a", "b")), new InDimFilter("datasource", Set.of("b", "c"))),
        null,
        column -> true
    );
    Assertions.assertEquals(Set.of("b"), filter.equalities().get(UnusedSegmentsFilter.Column.DATASOURCE));
  }

  @Test
  public void testLargeInFilterIsNotPushed()
  {
    final Set<String> values = IntStream.range(0, UnusedSegmentsTableDataProvider.MAX_PUSHED_VALUES + 1)
                                        .mapToObj(String::valueOf)
                                        .collect(Collectors.toSet());
    final UnusedSegmentsFilter filter = UnusedSegmentsTableDataProvider.toUnusedSegmentsFilter(
        List.of(new InDimFilter("datasource", values)),
        5,
        column -> true
    );
    Assertions.assertEquals(UnusedSegmentsFilter.ALL, filter);
  }

  /**
   * Range bounds are completed to canonical timestamps, and a range never allows a row limit.
   */
  @Test
  public void testRangeFilter()
  {
    final UnusedSegmentsFilter filter = UnusedSegmentsTableDataProvider.toUnusedSegmentsFilter(
        List.of(
            new RangeFilter("start", ColumnType.STRING, "2026-01", "2026-02-01T00:00:00.000Z", true, true, null),
            new RangeFilter("start", ColumnType.STRING, "2026-01-15", null, false, false, null)
        ),
        5,
        column -> true
    );
    Assertions.assertEquals(
        Map.of(
            UnusedSegmentsFilter.Column.START,
            new UnusedSegmentsFilter.Range("2026-01-15T00:00:00.000Z", false, "2026-02-01T00:00:00.000Z", true, true)
        ),
        filter.ranges()
    );
    Assertions.assertNull(filter.limit());
  }

  @Test
  public void testRangeBounds()
  {
    // A shorter lower bound, even an open one, is at or before every value that starts with it.
    Assertions.assertEquals(
        new UnusedSegmentsFilter.Range("2026-01-00T00:00:00.000Z", false, null, false, true),
        UnusedSegmentsTableDataProvider.toRange(new RangeFilter("end", ColumnType.STRING, "2026-01", null, true, false, null))
    );
    // A shorter upper bound, even a closed one, is before every value that starts with it.
    Assertions.assertEquals(
        new UnusedSegmentsFilter.Range(null, false, "2026-01-00T00:00:00.000Z", true, true),
        UnusedSegmentsTableDataProvider.toRange(new RangeFilter("end", ColumnType.STRING, null, "2026-01", false, false, null))
    );
    // Bounds that aren't prefixes of canonical timestamps aren't sent.
    Assertions.assertNull(
        UnusedSegmentsTableDataProvider.toRange(new RangeFilter("end", ColumnType.STRING, "2026/01", "x", false, false, null))
    );
  }

  /**
   * Ranges of milliseconds are sent as canonical timestamps.
   * Only {@code created_date} can hold times in another form, so only its range selects those too.
   */
  @Test
  public void testTimestampRangeFilter()
  {
    final long lower = DateTimes.of("2026-01-15").getMillis();
    final long upper = DateTimes.of("2026-02-01").getMillis();
    final UnusedSegmentsFilter filter = toFilter(
        new RangeFilter("used_status_last_updated", ColumnType.LONG, lower, null, true, false, null),
        new RangeFilter("used_status_last_updated", ColumnType.LONG, null, upper, false, false, null),
        new RangeFilter("created_date", ColumnType.LONG, lower, upper, false, true, null)
    );
    Assertions.assertEquals(
        Map.of(
            UnusedSegmentsFilter.Column.USED_STATUS_LAST_UPDATED,
            new UnusedSegmentsFilter.Range("2026-01-15T00:00:00.000Z", true, "2026-02-01T00:00:00.000Z", false, false),
            UnusedSegmentsFilter.Column.CREATED_DATE,
            new UnusedSegmentsFilter.Range("2026-01-15T00:00:00.000Z", false, "2026-02-01T00:00:00.000Z", true, true)
        ),
        filter.ranges()
    );
    Assertions.assertEquals(Map.of(), filter.equalities());
    Assertions.assertNull(filter.limit());
  }

  /**
   * An equality is sent as a range, which also selects times that the metadata store holds in another form.
   */
  @Test
  public void testTimestampEqualityFilter()
  {
    final UnusedSegmentsFilter filter = toFilter(
        new EqualityFilter("created_date", ColumnType.LONG, DateTimes.of("2026-01-15").getMillis(), null)
    );
    Assertions.assertEquals(
        Map.of(
            UnusedSegmentsFilter.Column.CREATED_DATE,
            new UnusedSegmentsFilter.Range("2026-01-15T00:00:00.000Z", false, "2026-01-15T00:00:00.000Z", false, true)
        ),
        filter.ranges()
    );
    Assertions.assertEquals(Map.of(), filter.equalities());
  }

  /**
   * Filters that the metadata store would apply differently from Druid are left to the query: those that compare the
   * milliseconds as strings, and bounds that have no canonical timestamp.
   */
  @Test
  public void testTimestampFiltersThatAreNotPushed()
  {
    final String millis = String.valueOf(DateTimes.of("2026-01-15").getMillis());
    for (final Filter filter : List.of(
        new RangeFilter("created_date", ColumnType.STRING, "2026", null, false, false, null),
        new EqualityFilter("created_date", ColumnType.STRING, millis, null),
        new InDimFilter("used_status_last_updated", Set.of(millis)),
        new RangeFilter("used_status_last_updated", ColumnType.LONG, DateTimes.MIN.getMillis(), null, false, false, null),
        new RangeFilter("used_status_last_updated", ColumnType.LONG, null, DateTimes.MAX.getMillis(), false, false, null)
    )) {
      Assertions.assertEquals(UnusedSegmentsFilter.ALL, toFilter(filter), filter.toString());
    }
  }

  private static UnusedSegmentsFilter toFilter(final Filter... filters)
  {
    return UnusedSegmentsTableDataProvider.toUnusedSegmentsFilter(List.of(filters), 5, column -> true);
  }

  /**
   * A payload column that holds JSON is serialized only if the query reads it, since serializing is costly.
   * Other payload columns, like the size here, are read from the same payload without serializing anything.
   */
  @Test
  public void testSerializesOnlyJsonColumnsThatAreRead() throws IOException
  {
    final ObjectMapper jsonMapper = Mockito.spy(JSON_MAPPER);
    final UnusedSegmentsTableDataProvider spiedProvider =
        new UnusedSegmentsTableDataProvider(Mockito.mock(SqlUnusedSegmentsReader.class), column -> true, jsonMapper);
    final UnusedSegmentRecord record = new UnusedSegmentRecord(
        "id", "wiki", null, null, null, null, null, null, JSON_MAPPER.writeValueAsBytes(WIKI)
    );

    final Map<String, Object> row = toMap(
        spiedProvider.toRow(record, SystemTableColumnSelection.of(signature(), Set.of("size", "dimensions"), Set.of()))
    );

    Assertions.assertEquals(100L, row.get("size"));
    Assertions.assertEquals("[\"page\"]", row.get("dimensions"));
    Assertions.assertNull(row.get("metrics"));
    Mockito.verify(jsonMapper).writeValueAsString(WIKI.getDimensions());
    Mockito.verify(jsonMapper, Mockito.times(1)).writeValueAsString(Mockito.any());
  }

  /**
   * Times are read whatever their offset, and a time that can't be parsed is null rather than failing the query.
   */
  @Test
  public void testTimestampForms()
  {
    for (final Map.Entry<String, Long> entry : Map.of(
        "2010-01-01T00:00:00.000-08:00", DateTimes.of("2010-01-01T08:00:00").getMillis(),
        "2010-01-01T00:00:00.000Z", DateTimes.of("2010-01-01").getMillis()
    ).entrySet()) {
      Assertions.assertEquals(entry.getValue(), readCreatedDate(entry.getKey()));
    }
    Assertions.assertNull(readCreatedDate("not a time"));
    Assertions.assertNull(readCreatedDate(null));
  }

  @Nullable
  private static Object readCreatedDate(@Nullable final String createdDate)
  {
    final UnusedSegmentRecord record =
        new UnusedSegmentRecord("id", "wiki", null, null, null, createdDate, null, null, null);
    return toMap(provider.toRow(record, SystemTableColumnSelection.all(signature()))).get("created_date");
  }

  @Test
  public void testIsCanonicalTimestampPrefix()
  {
    Assertions.assertTrue(UnusedSegmentsTableDataProvider.isCanonicalTimestampPrefix("2"));
    Assertions.assertTrue(UnusedSegmentsTableDataProvider.isCanonicalTimestampPrefix("2026-01-01T00:00:00.000Z"));
    Assertions.assertFalse(UnusedSegmentsTableDataProvider.isCanonicalTimestampPrefix(""));
    Assertions.assertFalse(UnusedSegmentsTableDataProvider.isCanonicalTimestampPrefix("2026-01-01 00"));
    Assertions.assertFalse(UnusedSegmentsTableDataProvider.isCanonicalTimestampPrefix("2026-01-01T00:00:00.000Z0"));
    Assertions.assertFalse(UnusedSegmentsTableDataProvider.isCanonicalTimestampPrefix("-0001"));
  }

  private static List<Object[]> read(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final Map<String, Object> context
  )
  {
    final List<Object[]> rows = new ArrayList<>();
    final Iterator<Object[]> iterator = SystemTableRowGroup.toRows(
        provider.getRowGroups(filters, columns, SystemTableCursorFactory.ROW_GROUP_SIZE, QueryContext.of(context)),
        columns
    ).iterator();
    try {
      iterator.forEachRemaining(rows::add);
    }
    finally {
      try {
        ((Closeable) iterator).close();
      }
      catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
    return rows;
  }

  private static Filter datasourceIs(final String datasource)
  {
    return new EqualityFilter("datasource", ColumnType.STRING, datasource, null);
  }

  private static RowSignature signature()
  {
    return UnusedSegmentsTableDescriptor.ROW_SIGNATURE;
  }

  private static Map<String, Object> toMap(final Object[] row)
  {
    final Map<String, Object> map = new HashMap<>();
    for (int i = 0; i < row.length; i++) {
      map.put(signature().getColumnName(i), row[i]);
    }
    return map;
  }
}
