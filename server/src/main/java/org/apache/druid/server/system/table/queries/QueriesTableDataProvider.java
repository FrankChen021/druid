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


package org.apache.druid.server.system.table.queries;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class QueriesTableDataProvider implements SystemTableDataProvider
{
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(
      QueriesTableDescriptor.COL_ID.name,
      QueriesTableDescriptor.COL_ENGINE.name,
      QueriesTableDescriptor.COL_INITIAL_QUERY_ID.name,
      QueriesTableDescriptor.COL_SERVER.name,
      QueriesTableDescriptor.COL_SERVER_TYPE.name
  );

  private final Set<RunningQueryProvider> queryProviders;
  private final ObjectMapper jsonMapper;

  @Inject
  public QueriesTableDataProvider(
      final Set<RunningQueryProvider> queryProviders,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.queryProviders = queryProviders;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Skips rows that can't match the equality and {@code IN} filters on the pushdown columns.
   * Providers of engines that can't match aren't asked for their queries.
   * Fills only the columns the query reads, so the {@code info} column, the only costly one, is built only when read.
   * The row authorizer requires {@code STATE READ} for the whole table and reads no column.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return SystemTableRowGroup.fromRows(() -> getRows(filters, columns).iterator(), columns, maxRows);
  }

  private List<Object[]> getRows(final List<Filter> filters, final SystemTableColumnSelection columns)
  {
    final Map<String, Set<String>> allowedValues = SystemTableStringFilters.getStringValues(filters);
    final List<Object[]> rows = new ArrayList<>();
    for (final RunningQueryProvider queryProvider : queryProviders) {
      final String engine = queryProvider.getEngine();
      if (!matches(allowedValues.get(QueriesTableDescriptor.COL_ENGINE.name), engine)) {
        continue;
      }

      for (final RunningQueryProvider.Query query : queryProvider.getQueries()) {
        if (matches(query, allowedValues)) {
          rows.add(toRow(engine, query, columns));
        }
      }
    }
    return rows;
  }

  private static boolean matches(final RunningQueryProvider.Query query, final Map<String, Set<String>> allowedValues)
  {
    return matches(allowedValues.get(QueriesTableDescriptor.COL_ID.name), query.id())
           && matches(allowedValues.get(QueriesTableDescriptor.COL_INITIAL_QUERY_ID.name), query.initialQueryId())
           && matches(allowedValues.get(QueriesTableDescriptor.COL_SERVER.name), query.server())
           && matches(allowedValues.get(QueriesTableDescriptor.COL_SERVER_TYPE.name), query.serverType());
  }

  /**
   * Returns whether the value is allowed, where a null value never matches an equality filter.
   */
  private static boolean matches(@Nullable final Set<String> allowedValues, @Nullable final String value)
  {
    return allowedValues == null || (value != null && allowedValues.contains(value));
  }

  private Object[] toRow(
      final String engine,
      final RunningQueryProvider.Query query,
      final SystemTableColumnSelection columns
  )
  {
    return new Object[]{
        columns.isRead(QueriesTableDescriptor.COL_ID.index) ? query.id() : null,
        columns.isRead(QueriesTableDescriptor.COL_ENGINE.index) ? engine : null,
        columns.isRead(QueriesTableDescriptor.COL_STATE.index) ? query.state() : null,
        columns.isRead(QueriesTableDescriptor.COL_INFO.index) ? toJson(query.info().get()) : null,
        columns.isRead(QueriesTableDescriptor.COL_INITIAL_QUERY_ID.index) ? query.initialQueryId() : null,
        columns.isRead(QueriesTableDescriptor.COL_IS_INITIAL_QUERY.index) ? (query.initialQuery() ? 1L : 0L) : null,
        columns.isRead(QueriesTableDescriptor.COL_SERVER.index) ? query.server() : null,
        columns.isRead(QueriesTableDescriptor.COL_SERVER_TYPE.index) ? query.serverType() : null
    };
  }

  @Nullable
  private String toJson(@Nullable final Map<String, Object> info)
  {
    if (info == null) {
      return null;
    }
    try {
      return jsonMapper.writeValueAsString(info);
    }
    catch (JsonProcessingException e) {
      throw DruidException.defensive(e, "Failed to serialize query info");
    }
  }
}
