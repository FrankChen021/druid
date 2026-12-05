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

package org.apache.druid.indexing.overlord.supervisor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Optional;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumns;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Native row supplier for {@code sys.supervisors}, served by the leader Overlord.
 *
 * <p>Rows hold the same values as the supervisor statuses that {@code GET /druid/indexer/v1/supervisor?system} returns.
 * Columns that aren't read are left null, so the spec isn't serialized and the supervisor state isn't looked up unless
 * a column that needs them is read.</p>
 */
public class SupervisorsTableDataProvider implements SystemTableDataProvider
{
  private static final String SUPERVISOR_ID_COLUMN = "supervisor_id";
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(SUPERVISOR_ID_COLUMN);

  private static final int SUPERVISOR_ID = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf(SUPERVISOR_ID_COLUMN);
  private static final int DATASOURCE = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("datasource");
  private static final int STATE = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("state");
  private static final int DETAILED_STATE = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("detailed_state");
  private static final int HEALTHY = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("healthy");
  private static final int TYPE = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("type");
  private static final int SOURCE = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("source");
  private static final int SUSPENDED = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("suspended");
  private static final int SPEC = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("spec");

  private final TaskMaster taskMaster;
  private final ObjectMapper objectMapper;

  @Inject
  public SupervisorsTableDataProvider(
      final TaskMaster taskMaster,
      @Json final ObjectMapper objectMapper
  )
  {
    this.taskMaster = taskMaster;
    this.objectMapper = objectMapper;
  }

  /**
   * Returns {@code supervisor_id}, whose filters let the Overlord build rows for only the matching supervisors.
   */
  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Returns the rows of the supervisors that the filters on {@code supervisor_id} allow.
   * Each column is filled only if {@code columns} says it is read.
   * The framework adds {@code datasource} to the columns, since rows are authorized by it.
   * The state columns, which need the supervisor's state, and the {@code spec} column, which serializes the spec, are
   * looked up or computed only then.
   */
  @Override
  public Iterable<Object[]> getRows(final List<Filter> filters, final SystemTableColumns columns)
  {
    // TaskMaster has a supervisor manager only while this Overlord is the full leader.
    final Optional<SupervisorManager> optionalManager = taskMaster.getSupervisorManager();
    if (!optionalManager.isPresent()) {
      throw notLeader();
    }

    final SupervisorManager manager = optionalManager.get();
    final Set<String> supervisorIdFilter = SystemTableStringFilters.getStringValues(filters).get(SUPERVISOR_ID_COLUMN);
    final ColumnsToRead columnsToRead = new ColumnsToRead(columns);
    final List<Object[]> rows = new ArrayList<>();
    for (final String supervisorId : manager.getSupervisorIds()) {
      if (!SystemTableStringFilters.matches(supervisorIdFilter, supervisorId)) {
        continue;
      }
      final Optional<SupervisorSpec> spec = manager.getSupervisorSpec(supervisorId);
      if (!spec.isPresent()) {
        continue;
      }
      rows.add(toRow(manager, supervisorId, spec.get(), columnsToRead));
    }
    // Losing leadership clears the supervisor manager while the rows are read, which would otherwise return a
    // partial or empty table.
    if (!taskMaster.isFullLeader()) {
      throw notLeader();
    }
    return rows;
  }

  private Object[] toRow(
      final SupervisorManager manager,
      final String supervisorId,
      final SupervisorSpec spec,
      final ColumnsToRead columnsToRead
  )
  {
    final Object[] row = new Object[SupervisorTableDescriptor.ROW_SIGNATURE.size()];
    if (columnsToRead.supervisorId) {
      row[SUPERVISOR_ID] = supervisorId;
    }
    if (columnsToRead.dataSource) {
      row[DATASOURCE] = spec.getDataSources().stream().findFirst().orElse(null);
    }
    if (columnsToRead.state) {
      final Optional<SupervisorStateManager.State> state = manager.getSupervisorState(supervisorId);
      // A supervisor without a state is reported as unhealthy, as in the supervisor status API.
      row[HEALTHY] = state.isPresent() && state.get().isHealthy() ? 1L : 0L;
      if (state.isPresent()) {
        row[STATE] = state.get().getBasicState().toString();
        row[DETAILED_STATE] = state.get().toString();
      }
    }
    if (columnsToRead.type) {
      row[TYPE] = spec.getType();
    }
    if (columnsToRead.source) {
      row[SOURCE] = spec.getSource();
    }
    if (columnsToRead.suspended) {
      row[SUSPENDED] = spec.isSuspended() ? 1L : 0L;
    }
    if (columnsToRead.spec) {
      try {
        // Serialize the spec, so the Broker doesn't need bindings for every SupervisorSpec subtype.
        row[SPEC] = objectMapper.writeValueAsString(spec);
      }
      catch (JsonProcessingException e) {
        throw DruidException.defensive(e, "Failed to serialize spec of supervisor[%s]", supervisorId);
      }
    }
    return row;
  }

  private static DruidException notLeader()
  {
    return DruidException.forPersona(DruidException.Persona.OPERATOR)
                         .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                         .build("sys.supervisors must be read from the current Overlord leader");
  }

  /**
   * Which columns are read.
   */
  private static class ColumnsToRead
  {
    private final boolean supervisorId;
    private final boolean dataSource;
    private final boolean state;
    private final boolean type;
    private final boolean source;
    private final boolean suspended;
    private final boolean spec;

    private ColumnsToRead(final SystemTableColumns columns)
    {
      this.supervisorId = columns.isRead(SUPERVISOR_ID);
      this.dataSource = columns.isRead(DATASOURCE);
      this.state = columns.isRead(STATE) || columns.isRead(DETAILED_STATE) || columns.isRead(HEALTHY);
      this.type = columns.isRead(TYPE);
      this.source = columns.isRead(SOURCE);
      this.suspended = columns.isRead(SUSPENDED);
      this.spec = columns.isRead(SPEC);
    }
  }
}
