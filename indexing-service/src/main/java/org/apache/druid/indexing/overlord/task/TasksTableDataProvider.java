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

package org.apache.druid.indexing.overlord.task;

import com.google.common.collect.Iterables;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueryTool;
import org.apache.druid.indexing.overlord.http.TaskStateLookup;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.server.system.table.SystemTableColumns;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableStringFilters;
import org.apache.druid.server.system.table.TaskTableDescriptor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Native row supplier for {@code sys.tasks}, served by the leader Overlord.
 */
public class TasksTableDataProvider implements SystemTableDataProvider
{
  /**
   * Task storage column for each {@code sys.tasks} column that task storage can filter on.
   */
  private static final Map<String, String> STORAGE_COLUMNS = Map.of(
      "task_id", "id",
      "group_id", "group_id",
      "type", "type",
      "datasource", "datasource",
      "status", "status"
  );

  /**
   * Computes the value of each column of {@link TaskTableDescriptor#ROW_SIGNATURE} from a task, in signature order.
   */
  static final List<Function<TaskStatusPlus, Object>> COLUMN_VALUES = List.of(
      TaskStatusPlus::getId,
      TaskStatusPlus::getGroupId,
      TaskStatusPlus::getType,
      TaskStatusPlus::getDataSource,
      task -> task.getCreatedTime() == null ? null : task.getCreatedTime().toString(),
      task -> task.getQueueInsertionTime() == null ? null : task.getQueueInsertionTime().toString(),
      task -> task.getStatusCode() == null ? null : task.getStatusCode().toString(),
      task -> task.getRunnerStatusCode() == null ? null : task.getRunnerStatusCode().toString(),
      task -> task.getDuration() == null ? 0L : task.getDuration(),
      task -> task.getLocation().getLocation(),
      task -> task.getLocation().getHost(),
      task -> (long) task.getLocation().getPort(),
      task -> (long) task.getLocation().getTlsPort(),
      TaskStatusPlus::getErrorMsg
  );

  private final TaskQueryTool taskQueryTool;
  private final TaskMaster taskMaster;

  @Inject
  public TasksTableDataProvider(
      final TaskQueryTool taskQueryTool,
      final TaskMaster taskMaster
  )
  {
    this.taskQueryTool = taskQueryTool;
    this.taskMaster = taskMaster;
  }

  /**
   * Returns the columns task storage can filter on. Without storage support, only {@code status} is used, to choose
   * which of the active and complete task lookups run.
   */
  @Override
  public Set<String> getPushdownColumns()
  {
    return taskQueryTool.supportsTaskStatusQueryFilter() ? STORAGE_COLUMNS.keySet() : Set.of("status");
  }

  /**
   * Returns the tasks matching the filters.
   * Columns that {@code columns} doesn't select are left null.
   */
  @Override
  public Iterable<Object[]> getRows(final List<Filter> filters, final SystemTableColumns columns)
  {
    if (!taskMaster.isHalfOrFullLeader()) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                          .build("sys.tasks must be read from the current Overlord leader");
    }
    final List<TaskStatusPlus> tasks = taskQueryTool.getTaskStatusPlusList(
        TaskStateLookup.ALL,
        new TaskStorageQueryFilter(toStorageFilters(filters, getPushdownColumns()))
    );
    return Iterables.transform(tasks, task -> taskToRow(task, columns));
  }

  /**
   * Converts the filters that require a pushdown column to equal one of a set of strings into task storage filters on
   * the column's storage name, in row-signature order. Other filters are left to the query, which applies its whole
   * filter to the returned rows.
   */
  static List<DimFilter> toStorageFilters(final List<Filter> filters, final Set<String> pushdownColumns)
  {
    final Map<String, Set<String>> stringValues = SystemTableStringFilters.getStringValues(filters);
    final List<DimFilter> storageFilters = new ArrayList<>();
    for (final String column : TaskTableDescriptor.ROW_SIGNATURE.getColumnNames()) {
      final Set<String> values = stringValues.get(column);
      if (values != null && pushdownColumns.contains(column) && STORAGE_COLUMNS.containsKey(column)) {
        storageFilters.add(new InDimFilter(STORAGE_COLUMNS.get(column), values, null));
      }
    }
    return storageFilters;
  }

  /**
   * Builds the row of a task in row-signature order, computing only the columns that {@code columns} selects.
   */
  static Object[] taskToRow(final TaskStatusPlus task, final SystemTableColumns columns)
  {
    final Object[] row = new Object[COLUMN_VALUES.size()];
    for (int i = 0; i < row.length; i++) {
      if (columns.isRead(i)) {
        row[i] = COLUMN_VALUES.get(i).apply(task);
      }
    }
    return row;
  }
}
