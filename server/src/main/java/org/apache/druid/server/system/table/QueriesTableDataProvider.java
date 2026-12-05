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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.query.filter.Filter;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Aggregates node-local query execution providers for the native {@code sys.queries} table.
 */
public class QueriesTableDataProvider implements SystemTableDataProvider
{
  private static final String ID = "id";
  private static final String ENGINE = "engine";
  private static final String STATE = "state";
  private static final String INFO = "info";
  private static final String INITIAL_QUERY_ID = "initial_query_id";
  private static final String IS_INITIAL_QUERY = "is_initial_query";
  private static final String SERVER = "server";
  private static final String SERVER_TYPE = "server_type";
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(ID, ENGINE, INITIAL_QUERY_ID, SERVER, SERVER_TYPE);

  private final Set<SystemTableQueryInfoProvider> queryInfoProviders;
  private final ObjectMapper jsonMapper;

  @Inject
  public QueriesTableDataProvider(
      final Set<SystemTableQueryInfoProvider> queryInfoProviders,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.queryInfoProviders = queryInfoProviders;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Skips rows that can't match the equality and {@code IN} filters on the pushdown columns.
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
    for (final SystemTableQueryInfoProvider queryInfoProvider : queryInfoProviders) {
      for (final SystemTableQueryInfo queryInfo : queryInfoProvider.getQueryInfo()) {
        if (matches(queryInfo, allowedValues)) {
          rows.add(toRow(queryInfo, columns));
        }
      }
    }
    return rows;
  }

  private static boolean matches(final SystemTableQueryInfo queryInfo, final Map<String, Set<String>> allowedValues)
  {
    return matches(allowedValues.get(ID), queryInfo.id())
           && matches(allowedValues.get(ENGINE), queryInfo.engine())
           && matches(allowedValues.get(INITIAL_QUERY_ID), queryInfo.initialQueryId())
           && matches(allowedValues.get(SERVER), queryInfo.server())
           && matches(allowedValues.get(SERVER_TYPE), queryInfo.serverType());
  }

  /**
   * Returns whether the value is allowed, where a null value never matches an equality filter.
   */
  private static boolean matches(@Nullable final Set<String> allowedValues, @Nullable final String value)
  {
    return allowedValues == null || (value != null && allowedValues.contains(value));
  }

  private Object[] toRow(final SystemTableQueryInfo queryInfo, final SystemTableColumnSelection columns)
  {
    return new Object[]{
        columns.isRead(ID) ? queryInfo.id() : null,
        columns.isRead(ENGINE) ? queryInfo.engine() : null,
        columns.isRead(STATE) ? queryInfo.state() : null,
        columns.isRead(INFO) ? toJson(queryInfo.info().get()) : null,
        columns.isRead(INITIAL_QUERY_ID) ? queryInfo.initialQueryId() : null,
        columns.isRead(IS_INITIAL_QUERY) ? (queryInfo.initialQuery() ? 1L : 0L) : null,
        columns.isRead(SERVER) ? queryInfo.server() : null,
        columns.isRead(SERVER_TYPE) ? queryInfo.serverType() : null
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
