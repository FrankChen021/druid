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

package org.apache.druid.msq.indexing;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.TypeLiteral;
import org.apache.druid.client.indexing.IndexingService;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.common.task.AbstractTask;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.msq.exec.MSQMetricsQuery;
import org.apache.druid.msq.exec.MemoryIntrospector;
import org.apache.druid.msq.guice.MultiStageQuery;
import org.apache.druid.msq.guice.TaskMemoryManagementConfig;
import org.apache.druid.msq.indexing.destination.TaskReportMSQDestination;
import org.apache.druid.msq.input.InputSpecSlicerProvider;
import org.apache.druid.msq.kernel.controller.ControllerQueryKernelConfig;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.DefaultGenericQueryMetricsFactory;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.Druids;
import org.apache.druid.query.GenericQueryMetricsFactory;
import org.apache.druid.query.MapQueryToolChestWarehouse;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.QueryToolChestWarehouse;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameterValidator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryQueryToolChest;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.planner.ColumnMappings;
import org.apache.druid.storage.StorageConnector;
import org.apache.druid.storage.StorageConnectorProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class IndexerControllerContextTest
{
  @Test
  public void testMakeTaskContextCopiesOnlyWorkerStartupKeys()
  {
    final Map<String, Object> queryContext = ImmutableMap.of(
        QueryContextParameters.QUERY_ID.getName(), "query-id",
        QueryContextParameters.SQL_QUERY_ID.getName(), "sql-query-id",
        QueryContextParameters.MAX_THREADS.getName(), 2,
        QueryContextParameters.STORE_EMPTY_COLUMNS.getName(), false,
        QueryContextParameters.BUILD_V10.getName(), true,
        QueryContextParameters.FINALIZE_AGGREGATIONS.getName(), false,
        QueryContextParameters.ARRAY_INGEST_MODE.getName(), "array"
    );

    // The Broker accepts these keys even when it rejects unknown parameters.
    QueryContextParameterValidator.validate(queryContext, true);

    final LegacyMSQSpec querySpec = makeQuerySpec(queryContext);

    final ControllerQueryKernelConfig queryKernelConfig =
        ControllerQueryKernelConfig.builder()
                                   .maxRetainedPartitionSketchBytes(1)
                                   .destination(querySpec.getDestination())
                                   .build();

    final Map<String, Object> taskContext =
        IndexerControllerContext.makeTaskContext(querySpec, queryKernelConfig, ImmutableMap.of());

    // Keys that workers read from the task context at startup.
    Assertions.assertEquals("query-id", taskContext.get(QueryContextParameters.QUERY_ID.getName()));
    Assertions.assertEquals("sql-query-id", taskContext.get(QueryContextParameters.SQL_QUERY_ID.getName()));
    Assertions.assertEquals(2, taskContext.get(QueryContextParameters.MAX_THREADS.getName()));
    Assertions.assertEquals(false, taskContext.get(Tasks.STORE_EMPTY_COLUMNS_KEY));
    Assertions.assertEquals(true, taskContext.get(Tasks.BUILD_V10_KEY));
    Assertions.assertEquals(
        TaskReportMSQDestination.instance().toSelectDestination().getName(),
        taskContext.get(QueryContextParameters.SELECT_DESTINATION.getName())
    );

    // Other query context keys reach workers through the work order, not the task context.
    Assertions.assertFalse(taskContext.containsKey(QueryContextParameters.FINALIZE_AGGREGATIONS.getName()));
    Assertions.assertFalse(taskContext.containsKey(QueryContextParameters.ARRAY_INGEST_MODE.getName()));
  }

  @Test
  public void test_makeTaskContext_forwardsKubernetesPodKeys()
  {
    final LegacyMSQSpec querySpec = makeQuerySpec(Map.of());
    final ControllerQueryKernelConfig queryKernelConfig =
        ControllerQueryKernelConfig.builder()
                                   .maxRetainedPartitionSketchBytes(1)
                                   .destination(querySpec.getDestination())
                                   .build();

    final Map<String, Object> taskContext = IndexerControllerContext.makeTaskContext(
        querySpec,
        queryKernelConfig,
        Map.of(Tasks.POD_TEMPLATE_SELECTION_KEY, "compaction", Tasks.MIN_POD_IMAGE_TAG_KEY, "36.0.0")
    );

    Assertions.assertEquals("compaction", taskContext.get(Tasks.POD_TEMPLATE_SELECTION_KEY));
    Assertions.assertEquals("36.0.0", taskContext.get(Tasks.MIN_POD_IMAGE_TAG_KEY));
  }

  @Test
  public void test_makeTaskContext_noKubernetesPodKeys()
  {
    final LegacyMSQSpec querySpec = makeQuerySpec(Map.of());
    final ControllerQueryKernelConfig queryKernelConfig =
        ControllerQueryKernelConfig.builder()
                                   .maxRetainedPartitionSketchBytes(1)
                                   .destination(querySpec.getDestination())
                                   .build();

    final Map<String, Object> taskContext =
        IndexerControllerContext.makeTaskContext(querySpec, queryKernelConfig, Map.of());

    Assertions.assertFalse(taskContext.containsKey(Tasks.POD_TEMPLATE_SELECTION_KEY));
    Assertions.assertFalse(taskContext.containsKey(Tasks.MIN_POD_IMAGE_TAG_KEY));
  }

  @Test
  public void test_makeMetricBuilder_startsFromTaskMetricBuilder()
  {
    final Map<String, Object> tags = Map.of("tag", "value");
    final MSQControllerTask task = makeTask(
        Map.of(
            QueryContextParameters.QUERY_ID.getName(), "query",
            QueryContextParameters.SQL_QUERY_ID.getName(), "sqlQuery"
        ),
        Map.of(DruidMetrics.TAGS, tags)
    );

    final ServiceMetricEvent event = makeContext(task).makeMetricBuilder()
                                                      .setMetric("query/time", 1)
                                                      .build(ImmutableMap.of());

    Assertions.assertEquals(
        ImmutableMap.builder()
                    .put(DruidMetrics.TASK_ID, "controller")
                    .put(DruidMetrics.TASK_TYPE, MSQControllerTask.TYPE)
                    .put(DruidMetrics.DATASOURCE, MSQControllerTask.DUMMY_DATASOURCE_FOR_SELECT)
                    .put(DruidMetrics.TASK_INGESTION_MODE, AbstractTask.IngestionMode.NONE)
                    .put(DruidMetrics.TAGS, tags)
                    .put(DruidMetrics.GROUP_ID, "controller")
                    .put(DruidMetrics.ID, "query")
                    .put(DruidMetrics.QUERY_ID, "query")
                    .put(QueryContextParameters.SQL_QUERY_ID.getName(), "sqlQuery")
                    .put(DruidMetrics.TYPE, "msq")
                    .put(DruidMetrics.ENGINE, MSQTaskSqlEngine.NAME)
                    .build(),
        event.getUserDims()
    );
  }

  @Test
  public void test_makeMetricBuilder_noQueryIdInContext()
  {
    final MSQControllerTask task = makeTask(
        Map.of(QueryContextParameters.SQL_QUERY_ID.getName(), "sqlQuery"),
        Map.of()
    );

    final ServiceMetricEvent event = makeContext(task).makeMetricBuilder()
                                                      .setMetric("query/time", 1)
                                                      .build(ImmutableMap.of());

    Assertions.assertFalse(event.getUserDims().containsKey(DruidMetrics.ID));
    Assertions.assertFalse(event.getUserDims().containsKey(DruidMetrics.QUERY_ID));
    Assertions.assertEquals("sqlQuery", event.getUserDims().get(QueryContextParameters.SQL_QUERY_ID.getName()));
  }

  @Test
  public void test_makeMetricBuilder_queryDataSourceOverridesTaskDataSource()
  {
    final MSQControllerTask task = makeTask(Map.of(), Map.of());

    final ServiceMetricEvent event = makeContext(task).makeMetricBuilder()
                                                      .setDimension(DruidMetrics.DATASOURCE, "queryDataSource")
                                                      .setMetric("query/time", 1)
                                                      .build(ImmutableMap.of());

    Assertions.assertEquals("queryDataSource", event.getUserDims().get(DruidMetrics.DATASOURCE));
    Assertions.assertEquals("controller", event.getUserDims().get(DruidMetrics.TASK_ID));
  }

  @Test
  public void test_queryMetrics_metricsQuery()
  {
    final Map<String, Object> tags = Map.of("tag", "value");
    final Map<String, Object> queryContext = Map.of(
        QueryContextParameters.QUERY_ID.getName(), "query",
        QueryContextParameters.SQL_QUERY_ID.getName(), "sqlQuery"
    );
    final MSQControllerTask task = makeTask(queryContext, Map.of(DruidMetrics.TAGS, tags));
    final StubServiceEmitter emitter = new StubServiceEmitter();
    final IndexerControllerContext context = makeContext(task, emitter);

    final QueryMetrics<?> queryMetrics = context.makeQueryMetrics(
        MSQMetricsQuery.create(Set.of("foo"), List.of(Intervals.of("2000/P1D")), QueryContext.of(queryContext))
    );
    queryMetrics.success(true);
    queryMetrics.reportQueryTime(TimeUnit.MILLISECONDS.toNanos(1));
    context.emitQueryMetrics(queryMetrics);

    Assertions.assertEquals(
        ImmutableMap.builder()
                    .put(DruidMetrics.TASK_ID, "controller")
                    .put(DruidMetrics.TASK_TYPE, MSQControllerTask.TYPE)
                    .put(DruidMetrics.DATASOURCE, "foo")
                    .put(DruidMetrics.TASK_INGESTION_MODE, AbstractTask.IngestionMode.NONE)
                    .put(DruidMetrics.TAGS, tags)
                    .put(DruidMetrics.GROUP_ID, "controller")
                    .put(DruidMetrics.ID, "query")
                    .put(DruidMetrics.QUERY_ID, "query")
                    .put(DruidMetrics.TYPE, "msq")
                    .put(DruidMetrics.ENGINE, MSQTaskSqlEngine.NAME)
                    .put("context", queryContext)
                    .put(DruidMetrics.INTERVAL, List.of("2000-01-01T00:00:00.000Z/2000-01-02T00:00:00.000Z"))
                    .put(DruidMetrics.DURATION, "PT86400S")
                    .put("hasFilters", "false")
                    .put(DruidMetrics.SUCCESS, "true")
                    .build(),
        emitter.getMetricEvents("query/time").get(0).getUserDims()
    );
  }

  @Test
  public void test_queryMetrics_nativeQuery()
  {
    final MSQControllerTask task = makeTask(Map.of(QueryContextParameters.QUERY_ID.getName(), "query"), Map.of());
    final StubServiceEmitter emitter = new StubServiceEmitter();
    final IndexerControllerContext context = makeContext(task, emitter);

    final QueryMetrics<?> queryMetrics = context.makeQueryMetrics(task.getQuerySpec().getQuery());
    queryMetrics.reportQueryTime(TimeUnit.MILLISECONDS.toNanos(1));
    context.emitQueryMetrics(queryMetrics);

    final Map<String, Object> dims = emitter.getMetricEvents("query/time").get(0).getUserDims();
    Assertions.assertEquals(Query.SCAN, dims.get(DruidMetrics.TYPE));
    Assertions.assertEquals(MSQTaskSqlEngine.NAME, dims.get(DruidMetrics.ENGINE));
    Assertions.assertEquals("foo", dims.get(DruidMetrics.DATASOURCE));
    Assertions.assertEquals("controller", dims.get(DruidMetrics.TASK_ID));
  }

  @Test
  public void test_targetPartitionsPerWorker()
  {
    final TaskMemoryManagementConfig defaultThreads = new TaskMemoryManagementConfig();
    Assertions.assertEquals(4, getTargetPartitionsPerWorker(Map.of(), defaultThreads, 4, 800_000_000L, 2));
    Assertions.assertEquals(4, getTargetPartitionsPerWorker(Map.of(), defaultThreads, 4, 800_000_000L, 33));

    // Each partition needs three frames of 1 MB, for which half of the memory can be used.
    Assertions.assertEquals(3, getTargetPartitionsPerWorker(Map.of(), defaultThreads, 4, 800_000_000L, 34));
    Assertions.assertEquals(1, getTargetPartitionsPerWorker(Map.of(), defaultThreads, 4, 800_000_000L, 100));
    Assertions.assertEquals(1, getTargetPartitionsPerWorker(Map.of(), defaultThreads, 4, 800_000_000L, 1000));

    // Two stages share the memory.
    final Map<String, Object> twoStages = Map.of(QueryContextParameters.MAX_CONCURRENT_STAGES.getName(), 2);
    Assertions.assertEquals(4, getTargetPartitionsPerWorker(twoStages, defaultThreads, 4, 800_000_000L, 16));
    Assertions.assertEquals(1, getTargetPartitionsPerWorker(twoStages, defaultThreads, 4, 800_000_000L, 34));

    final Map<String, Object> queryContext = Map.of(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER.getName(), 3);
    Assertions.assertEquals(3, getTargetPartitionsPerWorker(queryContext, defaultThreads, 4, 800_000_000L, 200));

    // There is no need for more partitions than threads.
    final Map<String, Object> twoThreads = Map.of(QueryContextParameters.MAX_THREADS.getName(), 2);
    Assertions.assertEquals(2, getTargetPartitionsPerWorker(twoThreads, defaultThreads, 4, 800_000_000L, 2));

    // No limit if the user has set the number of threads.
    final TaskMemoryManagementConfig configuredThreads = Mockito.mock(TaskMemoryManagementConfig.class);
    Mockito.when(configuredThreads.getMaxThreads()).thenReturn(4);
    Assertions.assertEquals(4, getTargetPartitionsPerWorker(Map.of(), configuredThreads, 4, 800_000_000L, 1000));
  }

  @Test
  public void test_targetPartitionsPerWorker_groupBy()
  {
    final Query<?> groupByString = makeGroupBy(new TableDataSource("foo"), ColumnType.STRING);
    final Query<?> groupByArray = makeGroupBy(new TableDataSource("foo"), ColumnType.STRING_ARRAY);
    final Query<?> groupByJson = makeGroupBy(new TableDataSource("foo"), ColumnType.NESTED_DATA);
    Assertions.assertEquals(4, getTargetPartitionsPerWorker(Map.of(), groupByString, new TaskMemoryManagementConfig()));
    Assertions.assertEquals(1, getTargetPartitionsPerWorker(Map.of(), groupByArray, new TaskMemoryManagementConfig()));
    Assertions.assertEquals(1, getTargetPartitionsPerWorker(Map.of(), groupByJson, new TaskMemoryManagementConfig()));

    // Also if it is a subquery.
    final Query<?> subquery = makeGroupBy(new QueryDataSource(groupByJson), ColumnType.STRING);
    Assertions.assertEquals(1, getTargetPartitionsPerWorker(Map.of(), subquery, new TaskMemoryManagementConfig()));

    // Settings of the user are not changed.
    final Map<String, Object> queryContext = Map.of(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER.getName(), 3);
    Assertions.assertEquals(3, getTargetPartitionsPerWorker(queryContext, groupByJson, new TaskMemoryManagementConfig()));
    final TaskMemoryManagementConfig configuredThreads = Mockito.mock(TaskMemoryManagementConfig.class);
    Mockito.when(configuredThreads.getMaxThreads()).thenReturn(4);
    Assertions.assertEquals(4, getTargetPartitionsPerWorker(Map.of(), groupByJson, configuredThreads));
  }

  private static Query<?> makeGroupBy(final DataSource dataSource, final ColumnType type)
  {
    return GroupByQuery.builder()
                       .setDataSource(dataSource)
                       .setInterval(Intervals.ETERNITY)
                       .setGranularity(Granularities.ALL)
                       .addDimension(new DefaultDimensionSpec("dim1", "dim1", type))
                       .build();
  }

  private static int getTargetPartitionsPerWorker(
      final Map<String, Object> queryContext,
      final Query<?> query,
      final TaskMemoryManagementConfig taskMemoryManagementConfig
  )
  {
    return getTargetPartitionsPerWorker(queryContext, query, taskMemoryManagementConfig, 4, 800_000_000L, 1);
  }

  private static int getTargetPartitionsPerWorker(
      final Map<String, Object> queryContext,
      final TaskMemoryManagementConfig taskMemoryManagementConfig,
      final int numThreads,
      final long memoryPerTask,
      final int numWorkers
  )
  {
    return getTargetPartitionsPerWorker(
        queryContext,
        makeScan(),
        taskMemoryManagementConfig,
        numThreads,
        memoryPerTask,
        numWorkers
    );
  }

  private static int getTargetPartitionsPerWorker(
      final Map<String, Object> queryContext,
      final Query<?> query,
      final TaskMemoryManagementConfig taskMemoryManagementConfig,
      final int numThreads,
      final long memoryPerTask,
      final int numWorkers
  )
  {
    final MemoryIntrospector memoryIntrospector = Mockito.mock(MemoryIntrospector.class);
    Mockito.when(memoryIntrospector.numProcessingThreads()).thenReturn(numThreads);
    Mockito.when(memoryIntrospector.memoryPerTask()).thenReturn(memoryPerTask);

    final LegacyMSQSpec querySpec =
        makeQuerySpec(query, queryContext, new MSQTuningConfig(numWorkers, null, null, null, null));
    return makeContext(
        new MSQControllerTask("controller", querySpec, null, null, null, null, null, Map.of()),
        new StubServiceEmitter(),
        memoryIntrospector,
        taskMemoryManagementConfig
    ).targetPartitionsPerWorker();
  }

  private static LegacyMSQSpec makeQuerySpec(final Map<String, Object> queryContext)
  {
    return makeQuerySpec(makeScan(), queryContext, MSQTuningConfig.defaultConfig());
  }

  private static Query<?> makeScan()
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new TableDataSource("foo"))
                 .intervals(new LegacySegmentSpec(Intervals.ETERNITY))
                 .columns("dim1")
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                 .build();
  }

  private static LegacyMSQSpec makeQuerySpec(
      final Query<?> query,
      final Map<String, Object> queryContext,
      final MSQTuningConfig tuningConfig
  )
  {
    return LegacyMSQSpec.builder()
                        .query(query)
                        .queryContext(QueryContext.of(queryContext))
                        .columnMappings(ColumnMappings.identity(RowSignature.builder().add("dim1", ColumnType.STRING).build()))
                        .destination(TaskReportMSQDestination.instance())
                        .tuningConfig(tuningConfig)
                        .build();
  }

  private static MSQControllerTask makeTask(
      final Map<String, Object> queryContext,
      final Map<String, Object> taskContext
  )
  {
    return new MSQControllerTask("controller", makeQuerySpec(queryContext), null, null, null, null, null, taskContext);
  }

  private static IndexerControllerContext makeContext(final MSQControllerTask task)
  {
    return makeContext(task, new StubServiceEmitter());
  }

  private static IndexerControllerContext makeContext(final MSQControllerTask task, final StubServiceEmitter emitter)
  {
    return makeContext(task, emitter, Mockito.mock(MemoryIntrospector.class), new TaskMemoryManagementConfig());
  }

  private static IndexerControllerContext makeContext(
      final MSQControllerTask task,
      final StubServiceEmitter emitter,
      final MemoryIntrospector memoryIntrospector,
      final TaskMemoryManagementConfig taskMemoryManagementConfig
  )
  {
    final StorageConnectorProvider storageConnectorProvider = Mockito.mock(StorageConnectorProvider.class);
    Mockito.when(storageConnectorProvider.createStorageConnector(ArgumentMatchers.any()))
           .thenReturn(Mockito.mock(StorageConnector.class));

    final Injector injector = Mockito.mock(Injector.class);
    Mockito.when(injector.createChildInjector(ArgumentMatchers.any(Module[].class))).thenReturn(injector);
    Mockito.when(injector.getInstance(MemoryIntrospector.class)).thenReturn(memoryIntrospector);
    Mockito.when(injector.getInstance(TaskMemoryManagementConfig.class)).thenReturn(taskMemoryManagementConfig);
    Mockito.when(injector.getInstance(QueryToolChestWarehouse.class)).thenReturn(
        new MapQueryToolChestWarehouse(
            Map.of(ScanQuery.class, new ScanQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance()))
        )
    );
    Mockito.when(injector.getInstance(GenericQueryMetricsFactory.class))
           .thenReturn(DefaultGenericQueryMetricsFactory.instance());
    Mockito.when(injector.getInstance(Key.get(StorageConnectorProvider.class, MultiStageQuery.class)))
           .thenReturn(storageConnectorProvider);
    Mockito.when(injector.getInstance(Key.get(new TypeLiteral<Set<InputSpecSlicerProvider>>() {}, IndexingService.class)))
           .thenReturn(Set.of());

    final TaskToolbox toolbox = Mockito.mock(TaskToolbox.class);
    Mockito.when(toolbox.getEmitter()).thenReturn(emitter);

    return new IndexerControllerContext(task, toolbox, injector, null, null);
  }
}
