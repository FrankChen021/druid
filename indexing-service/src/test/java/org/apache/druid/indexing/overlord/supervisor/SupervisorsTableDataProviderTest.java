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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Optional;
import com.google.common.collect.Lists;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateManager;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumns;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class SupervisorsTableDataProviderTest
{
  private static final Set<String> ALL_SUPERVISOR_IDS = Set.of("supervisor-a", "supervisor-b", "supervisor-c");
  private static final SystemTableColumns ALL_COLUMNS = SystemTableColumns.all(SupervisorTableDescriptor.ROW_SIGNATURE);

  /**
   * A filter on supervisor_id builds rows for only the matching supervisors, without reading the state of others.
   * When every column is read, every column is filled.
   */
  @Test
  public void testReturnsSystemRowsAndPushesDownSupervisorId() throws Exception
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    // Distinct type and source, and a detailed state that differs from its basic state, catch swapped columns.
    final SupervisorSpec supervisorA = new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))
    {
      @Override
      public String getType()
      {
        return "kafka";
      }

      @Override
      public String getSource()
      {
        return "topic-a";
      }
    };
    final SupervisorSpec supervisorB = new NoopSupervisorSpec("supervisor-b", List.of("datasource-b"));
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a", "supervisor-b"));
    Mockito.when(manager.getSupervisorState("supervisor-a"))
           .thenReturn(Optional.of(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM));
    Mockito.when(manager.getSupervisorSpec("supervisor-a")).thenReturn(Optional.of(supervisorA));
    Mockito.when(manager.getSupervisorSpec("supervisor-b")).thenReturn(Optional.of(supervisorB));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(
        taskMaster,
        TestHelper.makeJsonMapper()
    );

    final List<Object[]> rows = Lists.newArrayList(
        provider.getRows(
            List.of(new SelectorDimFilter("supervisor_id", "supervisor-a", null).toFilter()),
            ALL_COLUMNS
        )
    );

    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(
        new Object[]{
            "supervisor-a",
            "datasource-a",
            "RUNNING",
            "CONNECTING_TO_STREAM",
            1L,
            "kafka",
            "topic-a",
            0L,
            TestHelper.makeJsonMapper().writeValueAsString(supervisorA)
        },
        rows.getFirst()
    );
    Mockito.verify(manager, Mockito.never()).getSupervisorState("supervisor-b");
    Mockito.verify(manager, Mockito.never()).getSupervisorSpec("supervisor-b");
  }

  /**
   * A supervisor whose spec disappears while the table is read is skipped instead of producing a row without a spec.
   */
  @Test
  public void testSkipsSupervisorsWithoutSpec()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-gone"));
    Mockito.when(manager.getSupervisorSpec("supervisor-gone")).thenReturn(Optional.absent());

    Assertions.assertEquals(
        List.of(),
        Lists.newArrayList(
            new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper()).getRows(List.of(), ALL_COLUMNS)
        )
    );
  }

  /**
   * A standby Overlord, or one still becoming leader, has no supervisor manager and rejects {@code sys.supervisors}
   * instead of returning an incorrectly empty table.
   */
  @Test
  public void testRejectsRowsOnStandbyOverlord()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.absent());
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(
        taskMaster,
        TestHelper.makeJsonMapper()
    );

    assertServiceUnavailable(() -> provider.getRows(Collections.emptyList(), ALL_COLUMNS));
  }

  /**
   * An Overlord that loses leadership while reading supervisors rejects the table instead of returning partial rows.
   */
  @Test
  public void testRejectsRowsWhenLeadershipIsLostDuringRead()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    Mockito.when(manager.getSupervisorState("supervisor-a")).thenReturn(Optional.absent());
    // Leadership is lost only after the supervisors have been read.
    Mockito.when(taskMaster.isFullLeader()).thenReturn(false);

    assertServiceUnavailable(
        () -> new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper()).getRows(List.of(), ALL_COLUMNS)
    );
    final InOrder inOrder = Mockito.inOrder(manager, taskMaster);
    inOrder.verify(manager).getSupervisorSpec("supervisor-a");
    inOrder.verify(taskMaster).isFullLeader();
  }

  /**
   * When the query reads only supervisor_id and datasource, the spec isn't serialized and the supervisor state isn't
   * looked up, so the other columns are null.
   * The columns are selected as the framework selects them, so datasource is read even if the query doesn't read it,
   * since rows are authorized by it.
   */
  @Test
  public void testSkipsColumnsTheQueryDoesNotRead()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    final ObjectMapper objectMapper = Mockito.spy(TestHelper.makeJsonMapper());
    final SupervisorSpec spec = new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"));
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a")).thenReturn(Optional.of(spec));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(taskMaster, objectMapper);

    Assertions.assertArrayEquals(
        new Object[]{"supervisor-a", "datasource-a", null, null, null, null, null, null, null},
        Lists.newArrayList(provider.getRows(List.of(), queried("supervisor_id", "datasource"))).getFirst()
    );
    Assertions.assertArrayEquals(
        new Object[]{"supervisor-a", "datasource-a", null, null, null, null, null, null, null},
        Lists.newArrayList(provider.getRows(List.of(), queried("supervisor_id"))).getFirst()
    );
    Mockito.verify(manager, Mockito.never()).getSupervisorState(ArgumentMatchers.anyString());
    Mockito.verifyNoInteractions(objectMapper);
  }

  /**
   * supervisor_id and datasource are filled only when they are selected, like every other column.
   * The provider doesn't add datasource for authorization itself: the framework adds it to the selection, which the
   * second case shows.
   */
  @Test
  public void testSkipsSupervisorIdAndDatasourceWhenNotSelected()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper());

    Assertions.assertArrayEquals(
        new Object[]{null, null, null, null, null, null, null, 0L, null},
        Lists.newArrayList(
            provider.getRows(
                List.of(),
                SystemTableColumns.of(SupervisorTableDescriptor.ROW_SIGNATURE, Set.of("suspended"), Set.of())
            )
        ).getFirst()
    );
    Assertions.assertArrayEquals(
        new Object[]{null, "datasource-a", null, null, null, null, null, 0L, null},
        Lists.newArrayList(provider.getRows(List.of(), queried("suspended"))).getFirst()
    );
  }

  /**
   * Reading any one of the state columns looks up the state, which fills all three of them.
   * Each column is tested on its own, so dropping any one of them from the columns that trigger the lookup fails a
   * case.
   * The spec is still not serialized.
   */
  @ParameterizedTest(name = "column = {0}")
  @ValueSource(strings = {"state", "detailed_state", "healthy"})
  public void testReadsStateForEachStateColumn(final String column)
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    final ObjectMapper objectMapper = Mockito.spy(TestHelper.makeJsonMapper());
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    Mockito.when(manager.getSupervisorState("supervisor-a"))
           .thenReturn(Optional.of(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(taskMaster, objectMapper);

    Assertions.assertArrayEquals(
        new Object[]{null, "datasource-a", "RUNNING", "CONNECTING_TO_STREAM", 1L, null, null, null, null},
        Lists.newArrayList(provider.getRows(List.of(), queried(column))).getFirst()
    );
    Mockito.verify(manager).getSupervisorState("supervisor-a");
    Mockito.verifyNoInteractions(objectMapper);
  }

  /**
   * A supervisor without a state, such as one that is still starting, has null state columns and is unhealthy, as in
   * the supervisor status API.
   * The vectorized cursor needs LONG columns to hold Numbers, so healthy and suspended are 0 or 1 rather than booleans.
   */
  @Test
  public void testSupervisorWithoutState()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    Mockito.when(manager.getSupervisorState("supervisor-a")).thenReturn(Optional.absent());
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper());

    final Object[] row =
        Lists.newArrayList(provider.getRows(List.of(), queried("state", "healthy", "suspended"))).getFirst();

    Assertions.assertArrayEquals(
        new Object[]{null, "datasource-a", null, null, 0L, null, null, 0L, null},
        row
    );
  }

  /**
   * A filter on supervisor_id narrows the supervisors that the provider reads.
   * Which filters are pushed down, and how they combine, is covered by SystemTableStringFiltersTest.
   */
  @Test
  public void testPushesDownSupervisorIdFilters()
  {
    Assertions.assertEquals(
        Set.of("supervisor-a", "supervisor-b"),
        readSupervisorIds(
            List.of(new InDimFilter("supervisor_id", Set.of("supervisor-a", "supervisor-b", "missing"), null))
        )
    );
  }

  /**
   * Returns the supervisor_id of the rows that the provider returns for the filters, out of {@link #ALL_SUPERVISOR_IDS}.
   */
  private static Set<String> readSupervisorIds(final List<Filter> filters)
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(ALL_SUPERVISOR_IDS);
    for (final String supervisorId : ALL_SUPERVISOR_IDS) {
      Mockito.when(manager.getSupervisorSpec(supervisorId))
             .thenReturn(Optional.of(new NoopSupervisorSpec(supervisorId, List.of("datasource"))));
    }
    final Set<String> supervisorIds = new HashSet<>();
    new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper())
        .getRows(filters, queried("supervisor_id"))
        .forEach(row -> supervisorIds.add((String) row[0]));
    return supervisorIds;
  }

  /**
   * Returns the columns that the framework selects when a query reads the given columns: they and the authorization
   * columns.
   */
  private static SystemTableColumns queried(final String... columns)
  {
    return SystemTableColumns.of(
        SupervisorTableDescriptor.ROW_SIGNATURE,
        Set.of(columns),
        new SupervisorTableDescriptor().getAuthorizationColumns()
    );
  }

  private static void assertServiceUnavailable(final Executable executable)
  {
    final DruidException e = Assertions.assertThrows(DruidException.class, executable);
    Assertions.assertEquals(DruidException.Category.SERVICE_UNAVAILABLE, e.getCategory());
  }
}
