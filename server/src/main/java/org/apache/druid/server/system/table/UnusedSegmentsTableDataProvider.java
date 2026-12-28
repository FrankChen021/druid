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
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.Sets;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.metadata.MetadataStorageTablesConfig;
import org.apache.druid.metadata.SQLMetadataConnector;
import org.apache.druid.metadata.SqlUnusedSegmentsReader;
import org.apache.druid.metadata.UnusedSegmentRecord;
import org.apache.druid.metadata.UnusedSegmentsFilter;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.timeline.DataSegment;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Native row supplier for {@code sys.unused_segments}, served by any Coordinator.
 * It streams the unused segments of the metadata store that match the pushdown filters, reading the store directly on
 * each query.
 *
 * <p>Filters on {@code segment_id}, {@code datasource}, {@code version}, {@code start}, {@code end},
 * {@code created_date} and {@code used_status_last_updated} narrow the rows the metadata store returns.
 * The query applies its whole filter to the returned rows, so the metadata store may return more rows than the filters
 * match, never fewer.
 * When the query's limit reaches this provider as {@link QueryContextParameters#SYSTEM_TABLE_ROW_LIMIT}, the metadata
 * store stops after that many rows, but only when it returns exactly the rows the filters match.</p>
 */
public class UnusedSegmentsTableDataProvider implements SystemTableDataProvider
{
  /**
   * Most values of an {@code IN} filter that are sent to the metadata store.
   * Larger lists are left to the query.
   */
  static final int MAX_PUSHED_VALUES = 1000;

  /**
   * Template of a canonical UTC timestamp.
   * Digits are written as {@code 0}.
   */
  private static final String CANONICAL_TIMESTAMP_TEMPLATE = "0000-00-00T00:00:00.000Z";

  private static final Map<String, UnusedSegmentsFilter.Column> PUSHDOWN_COLUMNS = Map.of(
      "segment_id", UnusedSegmentsFilter.Column.ID,
      "datasource", UnusedSegmentsFilter.Column.DATASOURCE,
      "version", UnusedSegmentsFilter.Column.VERSION,
      "start", UnusedSegmentsFilter.Column.START,
      "end", UnusedSegmentsFilter.Column.END,
      "created_date", UnusedSegmentsFilter.Column.CREATED_DATE,
      "used_status_last_updated", UnusedSegmentsFilter.Column.USED_STATUS_LAST_UPDATED
  );

  /**
   * Columns of type {@code STRING} whose values are timestamps, so that range filters on them are sent to the metadata
   * store.
   */
  private static final Set<UnusedSegmentsFilter.Column> STRING_TIMESTAMP_COLUMNS = Set.of(
      UnusedSegmentsFilter.Column.START,
      UnusedSegmentsFilter.Column.END
  );

  /**
   * Columns read from the segment's payload rather than from columns of the segments table.
   */
  private static final Set<String> PAYLOAD_COLUMNS = Set.of(
      "partition_num",
      "size",
      "num_rows",
      "shard_spec",
      "dimensions",
      "metrics",
      "projections",
      "last_compaction_state",
      "binary_version"
  );

  private final SqlUnusedSegmentsReader reader;
  private final ObjectMapper jsonMapper;
  private final Map<UnusedSegmentsFilter.Column, Supplier<Boolean>> exactColumns;

  @Inject
  public UnusedSegmentsTableDataProvider(
      final SQLMetadataConnector connector,
      final MetadataStorageTablesConfig tablesConfig,
      @Json final ObjectMapper jsonMapper
  )
  {
    this(
        new SqlUnusedSegmentsReader(
            connector,
            tablesConfig,
            makeWatchdog()
        ),
        column -> connector.comparesColumnExactly(tablesConfig.getSegmentsTable(), column.getColumnName()),
        jsonMapper
    );
  }

  @VisibleForTesting
  UnusedSegmentsTableDataProvider(
      final SqlUnusedSegmentsReader reader,
      final Function<UnusedSegmentsFilter.Column, Boolean> comparesColumnExactly,
      final ObjectMapper jsonMapper
  )
  {
    this.reader = reader;
    this.jsonMapper = jsonMapper;
    this.exactColumns = new EnumMap<>(UnusedSegmentsFilter.Column.class);
    for (final UnusedSegmentsFilter.Column column : UnusedSegmentsFilter.Column.values()) {
      // A column's collation rarely changes, so ask the metadata store again only now and then.
      exactColumns.put(
          column,
          Suppliers.memoizeWithExpiration(() -> comparesColumnExactly.apply(column), 10, TimeUnit.MINUTES)
      );
    }
  }

  /**
   * Makes the executor that stops reads at their deadlines.
   * Each read cancels its task when it ends, so cancelled tasks are removed rather than kept until their deadlines.
   */
  private static ScheduledExecutorService makeWatchdog()
  {
    final ScheduledThreadPoolExecutor watchdog =
        new ScheduledThreadPoolExecutor(1, Execs.makeThreadFactory("UnusedSegmentsTable-watchdog-%d"));
    watchdog.setRemoveOnCancelPolicy(true);
    return watchdog;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS.keySet();
  }

  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return getRowGroups(filters, columns, maxRows, QueryContext.empty());
  }

  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows,
      final QueryContext queryContext
  )
  {
    final UnusedSegmentsFilter filter = toUnusedSegmentsFilter(
        filters,
        queryContext.get(QueryContextParameters.SYSTEM_TABLE_ROW_LIMIT),
        column -> exactColumns.get(column).get()
    );
    final Set<UnusedSegmentsFilter.Column> storeColumns = getStoreColumns(columns);
    final long failTime = queryContext.getOrDefault(QueryContextParameters.QUERY_FAIL_TIME, Long.MAX_VALUE);
    final Iterable<Object[]> rows = () -> filter.matchesNothing()
                                          ? Collections.emptyIterator()
                                          : new RowIterator(reader.read(filter, storeColumns, failTime), columns);
    return SystemTableRowGroup.fromRows(rows, columns, maxRows);
  }

  /**
   * Returns the columns of the segments table that hold the values of the columns the query reads.
   */
  @VisibleForTesting
  static Set<UnusedSegmentsFilter.Column> getStoreColumns(final SystemTableColumnSelection columns)
  {
    final Set<UnusedSegmentsFilter.Column> storeColumns = EnumSet.noneOf(UnusedSegmentsFilter.Column.class);
    for (int i = 0; i < UnusedSegmentsTableDescriptor.ROW_SIGNATURE.size(); i++) {
      if (!columns.isRead(i)) {
        continue;
      }
      final String column = UnusedSegmentsTableDescriptor.ROW_SIGNATURE.getColumnName(i);
      if (PAYLOAD_COLUMNS.contains(column)) {
        storeColumns.add(UnusedSegmentsFilter.Column.PAYLOAD);
        // Errors about an unreadable payload name the segment.
        storeColumns.add(UnusedSegmentsFilter.Column.ID);
      } else if ("upgraded_from_segment_id".equals(column)) {
        storeColumns.add(UnusedSegmentsFilter.Column.UPGRADED_FROM_SEGMENT_ID);
      } else {
        storeColumns.add(PUSHDOWN_COLUMNS.get(column));
      }
    }
    return storeColumns;
  }

  /**
   * Converts the pushdown filters into conditions of the metadata-store query.
   * Filters that can't be converted are left to the query, which applies its whole filter to the returned rows.
   *
   * @param rowLimit              the most rows the caller needs, if every row that matches the filters reaches it
   * @param comparesColumnExactly whether the metadata store compares the values of a column exactly, as Druid does
   * @return the conditions, with the row limit only if they select exactly the rows the filters match
   */
  @VisibleForTesting
  static UnusedSegmentsFilter toUnusedSegmentsFilter(
      final List<Filter> filters,
      @Nullable final Integer rowLimit,
      final Function<UnusedSegmentsFilter.Column, Boolean> comparesColumnExactly
  )
  {
    final Map<UnusedSegmentsFilter.Column, Set<String>> equalities = new EnumMap<>(UnusedSegmentsFilter.Column.class);
    final Map<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> ranges =
        new EnumMap<>(UnusedSegmentsFilter.Column.class);
    boolean exact = true;
    for (final Filter filter : filters) {
      final Map.Entry<String, Set<String>> values = SystemTableStringFilters.getStringValues(filter);
      // The metadata store holds the times of the timestamp columns in another form than the query's values.
      if (values != null
          && PUSHDOWN_COLUMNS.containsKey(values.getKey())
          && !UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS.contains(values.getKey())) {
        final UnusedSegmentsFilter.Column column = PUSHDOWN_COLUMNS.get(values.getKey());
        final Set<String> merged = equalities.containsKey(column)
                                   ? Sets.intersection(equalities.get(column), values.getValue()).immutableCopy()
                                   : values.getValue();
        if (merged.size() <= MAX_PUSHED_VALUES) {
          equalities.put(column, merged);
          // The values match exactly only where the store compares the column exactly.
          exact &= comparesColumnExactly.apply(column);
        } else {
          exact = false;
        }
        continue;
      }
      final Map.Entry<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> range = getRange(filter);
      if (range != null) {
        ranges.merge(range.getKey(), range.getValue(), UnusedSegmentsTableDataProvider::intersect);
      }
      // Ranges can select timestamps that aren't canonical whatever their bounds, so treat none of them as exact.
      exact = false;
    }
    return new UnusedSegmentsFilter(equalities, ranges, exact ? rowLimit : null);
  }

  /**
   * Returns the column that a filter restricts to a range of times, and that range, or null if the filter isn't one
   * that the metadata store can apply.
   */
  @Nullable
  private static Map.Entry<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> getRange(final Filter filter)
  {
    final String columnName;
    final UnusedSegmentsFilter.Range range;
    if (filter instanceof RangeFilter rangeFilter) {
      columnName = rangeFilter.getColumn();
      final UnusedSegmentsFilter.Column column = PUSHDOWN_COLUMNS.get(columnName);
      if (UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS.contains(columnName)
          && ColumnType.LONG.equals(rangeFilter.getMatchValueType())) {
        range = toTimestampRange(
            column,
            rangeFilter.getLower(),
            rangeFilter.isLowerOpen(),
            rangeFilter.getUpper(),
            rangeFilter.isUpperOpen()
        );
      } else if (column != null
                 && STRING_TIMESTAMP_COLUMNS.contains(column)
                 && ColumnType.STRING.equals(rangeFilter.getMatchValueType())) {
        range = toRange(rangeFilter);
      } else {
        range = null;
      }
    } else if (filter instanceof EqualityFilter equality
               && UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS.contains(equality.getColumn())
               && ColumnType.LONG.equals(equality.getMatchValueType())) {
      columnName = equality.getColumn();
      // A range also selects times that the metadata store holds in another form, which an equality would miss.
      final Object value = equality.getMatchValue();
      range = toTimestampRange(PUSHDOWN_COLUMNS.get(columnName), value, false, value, false);
    } else {
      return null;
    }
    return range == null ? null : Map.entry(PUSHDOWN_COLUMNS.get(columnName), range);
  }

  /**
   * Converts a range of milliseconds into bounds in the form in which the metadata store holds times, or returns null
   * if neither bound can be converted.
   * Druid always writes {@code used_status_last_updated} as a canonical timestamp, so the range selects no other values
   * of it, which lets the metadata store seek to the range in an index.
   * {@code created_date} can end in an offset in segments that old versions of Druid published.
   */
  @Nullable
  private static UnusedSegmentsFilter.Range toTimestampRange(
      final UnusedSegmentsFilter.Column column,
      @Nullable final Object lower,
      final boolean lowerStrict,
      @Nullable final Object upper,
      final boolean upperStrict
  )
  {
    final String lowerTimestamp = toCanonicalTimestamp(lower);
    final String upperTimestamp = toCanonicalTimestamp(upper);
    if (lowerTimestamp == null && upperTimestamp == null) {
      return null;
    }
    return new UnusedSegmentsFilter.Range(
        lowerTimestamp,
        lowerTimestamp != null && lowerStrict,
        upperTimestamp,
        upperTimestamp != null && upperStrict,
        column != UnusedSegmentsFilter.Column.USED_STATUS_LAST_UPDATED
    );
  }

  /**
   * Returns the canonical timestamp of a time in milliseconds, or null if it has none, as for years after 9999.
   */
  @Nullable
  private static String toCanonicalTimestamp(@Nullable final Object millis)
  {
    if (!(millis instanceof Long || millis instanceof Integer)) {
      return null;
    }
    final String timestamp = DateTimes.utc(((Number) millis).longValue()).toString();
    return timestamp.length() == CANONICAL_TIMESTAMP_TEMPLATE.length() && isCanonicalTimestampPrefix(timestamp)
           ? timestamp
           : null;
  }

  /**
   * Converts a range on a string column of timestamps into bounds the metadata store compares as Druid does, or returns
   * null if neither bound can be converted.
   * Druid compares strings by their UTF-16 code units, which collations of the metadata store may not.
   * Two canonical timestamps, though, have the same punctuation at the same places and differ first in a digit, which
   * every collation orders the same way.
   * So a bound that is a prefix of a canonical timestamp is completed to the canonical timestamp that every canonical
   * value at or past the prefix is at or past, and other bounds are dropped.
   * Values that aren't canonical timestamps are selected whatever the bounds.
   */
  @Nullable
  @VisibleForTesting
  static UnusedSegmentsFilter.Range toRange(final RangeFilter range)
  {
    String lower = null;
    boolean lowerStrict = false;
    if (range.getLower() instanceof String bound && isCanonicalTimestampPrefix(bound)) {
      lower = complete(bound);
      // A shorter bound sorts before every value that starts with it, so all of those are past it.
      lowerStrict = bound.length() == CANONICAL_TIMESTAMP_TEMPLATE.length() && range.isLowerOpen();
    }
    String upper = null;
    boolean upperStrict = false;
    if (range.getUpper() instanceof String bound && isCanonicalTimestampPrefix(bound)) {
      upper = complete(bound);
      // A shorter bound sorts before every value that starts with it, so none of those is below it.
      upperStrict = bound.length() < CANONICAL_TIMESTAMP_TEMPLATE.length() || range.isUpperOpen();
    }
    if (lower == null && upper == null) {
      return null;
    }
    return new UnusedSegmentsFilter.Range(lower, lowerStrict, upper, upperStrict, true);
  }

  /**
   * Whether a string is a non-empty prefix of a canonical UTC timestamp: digits where the timestamp has digits, and its
   * punctuation elsewhere.
   */
  @VisibleForTesting
  static boolean isCanonicalTimestampPrefix(final String value)
  {
    if (value.isEmpty() || value.length() > CANONICAL_TIMESTAMP_TEMPLATE.length()) {
      return false;
    }
    for (int i = 0; i < value.length(); i++) {
      final char expected = CANONICAL_TIMESTAMP_TEMPLATE.charAt(i);
      final char actual = value.charAt(i);
      if (expected == '0' ? actual < '0' || actual > '9' : actual != expected) {
        return false;
      }
    }
    return true;
  }

  private static String complete(final String prefix)
  {
    return prefix + CANONICAL_TIMESTAMP_TEMPLATE.substring(prefix.length());
  }

  /**
   * Returns the range of values that are in both ranges, as far as their bounds go.
   */
  private static UnusedSegmentsFilter.Range intersect(
      final UnusedSegmentsFilter.Range a,
      final UnusedSegmentsFilter.Range b
  )
  {
    String lower = a.lower();
    boolean lowerStrict = a.lowerStrict();
    if (b.lower() != null) {
      final int comparison = lower == null ? -1 : lower.compareTo(b.lower());
      if (comparison < 0) {
        lower = b.lower();
        lowerStrict = b.lowerStrict();
      } else if (comparison == 0) {
        lowerStrict |= b.lowerStrict();
      }
    }
    String upper = a.upper();
    boolean upperStrict = a.upperStrict();
    if (b.upper() != null) {
      final int comparison = upper == null ? 1 : upper.compareTo(b.upper());
      if (comparison > 0) {
        upper = b.upper();
        upperStrict = b.upperStrict();
      } else if (comparison == 0) {
        upperStrict |= b.upperStrict();
      }
    }
    return new UnusedSegmentsFilter.Range(lower, lowerStrict, upper, upperStrict, a.selectNonCanonical());
  }

  /**
   * Converts records into rows of {@link UnusedSegmentsTableDescriptor#ROW_SIGNATURE}, closing the records when it is
   * closed.
   */
  private class RowIterator implements Iterator<Object[]>, Closeable
  {
    private final CloseableIterator<UnusedSegmentRecord> records;
    private final SystemTableColumnSelection columns;
    private boolean closed;

    private RowIterator(
        final CloseableIterator<UnusedSegmentRecord> records,
        final SystemTableColumnSelection columns
    )
    {
      this.records = records;
      this.columns = columns;
    }

    @Override
    public boolean hasNext()
    {
      return !closed && records.hasNext();
    }

    @Override
    public Object[] next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      return toRow(records.next(), columns);
    }

    @Override
    public void close() throws IOException
    {
      if (closed) {
        return;
      }
      closed = true;
      records.close();
    }
  }

  /**
   * Converts a record into a row of {@link UnusedSegmentsTableDescriptor#ROW_SIGNATURE}.
   * Columns that {@code columns} doesn't select are left null.
   */
  @VisibleForTesting
  Object[] toRow(final UnusedSegmentRecord record, final SystemTableColumnSelection columns)
  {
    final DataSegment segment = record.payload() != null ? readSegment(record) : null;
    final Object[] row = new Object[UnusedSegmentsTableDescriptor.ROW_SIGNATURE.size()];
    int column = 0;
    row[column++] = record.id();
    row[column++] = record.dataSource();
    row[column++] = record.start();
    row[column++] = record.end();
    row[column++] = record.version();
    if (segment != null) {
      row[column++] = (long) segment.getShardSpec().getPartitionNum();
      row[column++] = segment.getSize();
      row[column++] = segment.getTotalRows() == null ? null : (long) segment.getTotalRows();
      row[column] = toJson(segment.getShardSpec(), column, columns);
      column++;
      row[column] = toJson(segment.getDimensions(), column, columns);
      column++;
      row[column] = toJson(segment.getMetrics(), column, columns);
      column++;
      row[column] = toJson(segment.getProjections(), column, columns);
      column++;
      row[column] = toJson(segment.getLastCompactionState(), column, columns);
      column++;
      // As in sys.segments, 0 is the placeholder version of segments that haven't been handed off.
      row[column++] = segment.getBinaryVersion() == null || segment.getBinaryVersion() == 0
                      ? null
                      : (long) segment.getBinaryVersion();
    } else {
      column += PAYLOAD_COLUMNS.size();
    }
    row[column++] = toMillis(record.createdDate());
    row[column++] = toMillis(record.usedStatusLastUpdated());
    row[column] = record.upgradedFromSegmentId();
    for (int i = 0; i < row.length; i++) {
      if (!columns.isRead(i)) {
        row[i] = null;
      }
    }
    return row;
  }

  /**
   * Returns the time of a timestamp in milliseconds, or null if there is none or it can't be parsed.
   */
  @Nullable
  private static Long toMillis(@Nullable final String timestamp)
  {
    if (timestamp == null) {
      return null;
    }
    try {
      return DateTimes.of(timestamp).getMillis();
    }
    catch (IllegalArgumentException e) {
      return null;
    }
  }

  private DataSegment readSegment(final UnusedSegmentRecord record)
  {
    try {
      return jsonMapper.readValue(record.payload(), DataSegment.class);
    }
    catch (IOException e) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(e, "Could not read the payload of unused segment[%s]", record.id());
    }
  }

  /**
   * Returns the JSON of a value, or null if there is no value or the query doesn't read the column.
   * Serializing a segment's columns costs a good part of reading its payload, so it's skipped for unread columns.
   */
  @Nullable
  private String toJson(@Nullable final Object value, final int column, final SystemTableColumnSelection columns)
  {
    return value == null || !columns.isRead(column) ? null : new JsonString(value, jsonMapper).toString();
  }
}
