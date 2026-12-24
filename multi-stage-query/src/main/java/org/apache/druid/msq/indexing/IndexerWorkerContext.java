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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.indexing.IndexingService;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.guice.annotations.EscalatedGlobal;
import org.apache.druid.guice.annotations.Smile;
import org.apache.druid.indexing.common.SegmentCacheManagerFactory;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.exec.ControllerClient;
import org.apache.druid.msq.exec.FrameContext;
import org.apache.druid.msq.exec.FrameWriterSpec;
import org.apache.druid.msq.exec.MSQMetrics;
import org.apache.druid.msq.exec.MSQMetricsQuery;
import org.apache.druid.msq.exec.MemoryIntrospector;
import org.apache.druid.msq.exec.ProcessingBuffersProvider;
import org.apache.druid.msq.exec.ProcessingBuffersSet;
import org.apache.druid.msq.exec.StageProcessor;
import org.apache.druid.msq.exec.Worker;
import org.apache.druid.msq.exec.WorkerClient;
import org.apache.druid.msq.exec.WorkerContext;
import org.apache.druid.msq.exec.WorkerMemoryParameters;
import org.apache.druid.msq.exec.WorkerStorageParameters;
import org.apache.druid.msq.guice.MultiStageQuery;
import org.apache.druid.msq.guice.TaskMemoryManagementConfig;
import org.apache.druid.msq.indexing.client.IndexerControllerClient;
import org.apache.druid.msq.indexing.client.IndexerWorkerClient;
import org.apache.druid.msq.indexing.client.WorkerChatHandler;
import org.apache.druid.msq.indexing.processor.SegmentGeneratorStageProcessor;
import org.apache.druid.msq.input.InputSlice;
import org.apache.druid.msq.input.InputSliceReaderProvider;
import org.apache.druid.msq.input.external.ExternalInputSlice;
import org.apache.druid.msq.input.table.SegmentsInputSlice;
import org.apache.druid.msq.kernel.StageDefinition;
import org.apache.druid.msq.kernel.WorkOrder;
import org.apache.druid.msq.querykit.BaseLeafStageProcessor;
import org.apache.druid.msq.querykit.WindowOperatorQueryStageProcessor;
import org.apache.druid.msq.querykit.groupby.GroupByPreShuffleStageProcessor;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.msq.util.MultiStageQueryContext;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.policy.PolicyEnforcer;
import org.apache.druid.rpc.ServiceClientFactory;
import org.apache.druid.rpc.ServiceLocator;
import org.apache.druid.rpc.StandardRetryPolicy;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.rpc.indexing.SpecificTaskRetryPolicy;
import org.apache.druid.rpc.indexing.SpecificTaskServiceLocator;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.loading.LeastBytesUsedStorageLocationSelectorStrategy;
import org.apache.druid.segment.loading.SegmentCacheManager;
import org.apache.druid.segment.loading.external.StorageLocationVirtualStorageManager;
import org.apache.druid.segment.loading.external.VirtualStorageManager;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.metrics.StorageMonitor;
import org.apache.druid.storage.StorageConnector;
import org.apache.druid.storage.StorageConnectorProvider;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.io.File;
import java.util.Collection;
import java.util.List;
import java.util.Set;

public class IndexerWorkerContext implements WorkerContext
{
  /**
   * Default for {@link QueryContextParameters#LIVE_REPORT_COUNTERS}. On by default for tasks.
   */
  public static final boolean DEFAULT_LIVE_REPORT_COUNTERS = true;

  private static final Logger log = new Logger(IndexerWorkerContext.class);

  private final MSQWorkerTask task;
  private final TaskToolbox toolbox;
  private final Injector injector;
  private final OverlordClient overlordClient;
  private final ServiceLocator controllerLocator;
  private final IndexIO indexIO;
  private final SegmentManager segmentManager;
  private final VirtualStorageManager virtualStorageManager;
  private final StorageMonitor storageMonitor;
  @Nullable
  private final CoordinatorClient coordinatorClient;
  private final IndexerDataServerQueryHandlerFactory dataServerQueryHandlerFactory;
  private final ServiceClientFactory clientFactory;
  private final MemoryIntrospector memoryIntrospector;
  private final ProcessingBuffersProvider processingBuffersProvider;
  private final List<InputSliceReaderProvider> inputSliceReaderProviders;
  private final int maxConcurrentStages;
  private final boolean liveReportCounters;
  private final boolean includeAllCounters;
  private final boolean debug;
  private final int threadCount;
  private final boolean useDefaultThreads;
  private final int maxProcessingBuffers;

  // Written under synchronized(this) using double-checked locking.
  private volatile ResourceHolder<ProcessingBuffersSet> processingBuffersSet;

  public IndexerWorkerContext(
      final MSQWorkerTask task,
      final TaskToolbox toolbox,
      final Injector injector,
      final OverlordClient overlordClient,
      final ServiceLocator controllerLocator,
      final IndexIO indexIO,
      final SegmentManager segmentManager,
      final VirtualStorageManager virtualStorageManager,
      final StorageMonitor storageMonitor,
      @Nullable final CoordinatorClient coordinatorClient,
      final ServiceClientFactory clientFactory,
      final MemoryIntrospector memoryIntrospector,
      final ProcessingBuffersProvider processingBuffersProvider,
      final IndexerDataServerQueryHandlerFactory dataServerQueryHandlerFactory,
      final List<InputSliceReaderProvider> inputSliceReaderProviders,
      final TaskMemoryManagementConfig taskMemoryManagementConfig,
      final DruidProcessingConfig processingConfig
  )
  {
    this.task = task;
    this.toolbox = toolbox;
    this.overlordClient = overlordClient;
    this.controllerLocator = controllerLocator;
    this.indexIO = indexIO;
    this.segmentManager = segmentManager;
    this.virtualStorageManager = virtualStorageManager;
    this.storageMonitor = storageMonitor;
    this.coordinatorClient = coordinatorClient;
    this.clientFactory = clientFactory;
    this.memoryIntrospector = memoryIntrospector;
    this.processingBuffersProvider = processingBuffersProvider;
    this.dataServerQueryHandlerFactory = dataServerQueryHandlerFactory;
    this.inputSliceReaderProviders = inputSliceReaderProviders;

    final QueryContext queryContext = QueryContext.of(task.getContext());
    this.maxConcurrentStages = MultiStageQueryContext.getMaxConcurrentStagesWithDefault(
        queryContext,
        IndexerControllerContext.DEFAULT_MAX_CONCURRENT_STAGES
    );
    this.liveReportCounters = MultiStageQueryContext.getLiveReportCounters(queryContext, DEFAULT_LIVE_REPORT_COUNTERS);
    this.includeAllCounters = MultiStageQueryContext.getIncludeAllCounters(queryContext);
    this.debug = queryContext.isDebug();
    
    // Compute thread count once in constructor
    final int baseThreadCount = memoryIntrospector.numProcessingThreads();
    final Integer maxThreads = MultiStageQueryContext.getMaxThreads(queryContext);
    this.threadCount = (maxThreads != null && maxThreads > 0) ? Math.min(baseThreadCount, maxThreads) : baseThreadCount;
    this.useDefaultThreads = taskMemoryManagementConfig.getMaxThreads() == null;
    this.maxProcessingBuffers = PeonProcessingBuffersProvider.getMaxBufferCount(processingConfig);
    final StorageConnectorProvider storageConnectorProvider = injector.getInstance(Key.get(
        StorageConnectorProvider.class,
        MultiStageQuery.class
    ));
    final StorageConnector storageConnector = storageConnectorProvider.createStorageConnector(toolbox.getIndexingTmpDir());
    this.injector = injector.createChildInjector(
        binder -> binder.bind(Key.get(StorageConnector.class, MultiStageQuery.class))
                        .toInstance(storageConnector));
  }

  public static IndexerWorkerContext createProductionInstance(
      final MSQWorkerTask task,
      final TaskToolbox toolbox,
      final Injector injector
  )
  {
    final IndexIO indexIO = injector.getInstance(IndexIO.class);
    final TaskConfig taskConfig = injector.getInstance(TaskConfig.class);
    // Opt into on-demand partial downloads via the MSQ query context (falls back to the node's TaskConfig default).
    final boolean partialDownloadsEnabled = MultiStageQueryContext.getVirtualStoragePartialDownloadsEnabled(
        QueryContext.of(task.getContext()),
        taskConfig.isVirtualStoragePartialDownloadsEnabled()
    );
    final SegmentCacheManager cacheManager =
        injector.getInstance(SegmentCacheManagerFactory.class)
                .manufacturate(
                    new File(toolbox.getIndexingTmpDir(), "segment-fetch"),
                    // Divide tmpStorageBytesPerTask by 3 so the local cache never takes up the majority of space.
                    // In a typical leaf stage run, we may need some disk space for inputs and some for outputs.
                    taskConfig.getTmpStorageBytesPerTask() > 0 ? taskConfig.getTmpStorageBytesPerTask() / 3 : null,
                    true,
                    partialDownloadsEnabled
                );
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final VirtualStorageManager virtualStorageManager =
        new StorageLocationVirtualStorageManager(
            cacheManager.getLocations(),
            new LeastBytesUsedStorageLocationSelectorStrategy(cacheManager.getLocations()),
            cacheManager.getLoadingThreadPool()
        );
    final StorageMonitor storageMonitor = new StorageMonitor(cacheManager.getLocations(), task::getMetricBuilder);
    toolbox.addMonitor(storageMonitor);
    final ServiceClientFactory serviceClientFactory =
        injector.getInstance(Key.get(ServiceClientFactory.class, EscalatedGlobal.class));
    final MemoryIntrospector memoryIntrospector = injector.getInstance(MemoryIntrospector.class);
    final OverlordClient overlordClient =
        injector.getInstance(OverlordClient.class).withRetryPolicy(StandardRetryPolicy.unlimited());
    final ProcessingBuffersProvider processingBuffersProvider = injector.getInstance(ProcessingBuffersProvider.class);
    final ObjectMapper smileMapper = injector.getInstance(Key.get(ObjectMapper.class, Smile.class));
    final Set<InputSliceReaderProvider> inputSliceReaderProviders =
        injector.getInstance(Key.get(new TypeLiteral<>() {}, IndexingService.class));

    return new IndexerWorkerContext(
        task,
        toolbox,
        injector,
        overlordClient,
        new SpecificTaskServiceLocator(task.getControllerTaskId(), overlordClient),
        indexIO,
        segmentManager,
        virtualStorageManager,
        storageMonitor,
        toolbox.getCoordinatorClient(),
        serviceClientFactory,
        memoryIntrospector,
        processingBuffersProvider,
        new IndexerDataServerQueryHandlerFactory(
            toolbox.getCoordinatorClient(),
            serviceClientFactory,
            smileMapper
        ),
        List.copyOf(inputSliceReaderProviders),
        injector.getInstance(TaskMemoryManagementConfig.class),
        injector.getInstance(DruidProcessingConfig.class)
    );
  }

  @Override
  public String queryId()
  {
    return task.getControllerTaskId();
  }

  @Override
  public String workerId()
  {
    return task.getId();
  }

  public TaskToolbox toolbox()
  {
    return toolbox;
  }

  @Override
  public ObjectMapper jsonMapper()
  {
    return toolbox.getJsonMapper();
  }

  @Override
  public PolicyEnforcer policyEnforcer()
  {
    return toolbox.getPolicyEnforcer();
  }

  @Override
  public Injector injector()
  {
    return injector;
  }

  @Override
  public List<InputSliceReaderProvider> inputSliceReaderProviders()
  {
    return inputSliceReaderProviders;
  }

  @Override
  public QueryMetrics<?> makeQueryMetrics(final Set<String> tableNames, final Collection<Interval> intervals)
  {
    return MSQMetrics.makeQueryMetrics(
        injector,
        MSQMetricsQuery.create(tableNames, intervals, QueryContext.of(task.getContext())),
        MSQTaskSqlEngine.NAME
    );
  }

  @Override
  public void emitQueryMetrics(final QueryMetrics<?> queryMetrics)
  {
    MSQMetrics.emitQueryMetrics(
        queryMetrics,
        toolbox.getEmitter(),
        MSQTaskSqlEngine.NAME,
        task.getMetricBuilder().getDimensions()
    );
  }

  @Override
  public void registerWorker(Worker worker, Closer closer)
  {
    final WorkerChatHandler chatHandler =
        new WorkerChatHandler(worker, toolbox.getAuthorizerMapper(), task.getDataSource());
    toolbox.getChatHandlerProvider().register(worker.id(), chatHandler);
    closer.register(() -> toolbox.getChatHandlerProvider().unregister(worker.id()));
  }

  @Override
  public File tempDir()
  {
    return toolbox.getIndexingTmpDir();
  }

  @Override
  public int maxConcurrentStages()
  {
    return maxConcurrentStages;
  }

  @Override
  public ControllerClient makeControllerClient()
  {
    return new IndexerControllerClient(
        clientFactory.makeClient(
            task.getControllerTaskId(),
            controllerLocator,
            new SpecificTaskRetryPolicy(task.getControllerTaskId(), StandardRetryPolicy.unlimited())
        ),
        jsonMapper(),
        liveReportCounters,
        controllerLocator
    );
  }

  @Override
  public WorkerClient makeWorkerClient()
  {
    // Ignore workerId parameter. The workerId is passed into each method of WorkerClient individually.
    return new IndexerWorkerClient(clientFactory, overlordClient, jsonMapper());
  }

  @Override
  public FrameContext frameContext(WorkOrder workOrder)
  {
    if (processingBuffersSet == null) {
      synchronized (this) {
        if (processingBuffersSet == null) {
          processingBuffersSet = processingBuffersProvider.acquire(
              workOrder.getQueryDefinition(),
              maxConcurrentStages()
          );
        }
      }
    }

    final int numThreads = threadCount(workOrder);
    final WorkerMemoryParameters memoryParameters = memoryParameters(workOrder);
    log.info(
        "Memory parameters for stage[%s] with up to [%d] threads: %s",
        workOrder.getStageDefinition().getId(),
        numThreads,
        memoryParameters
    );

    return new IndexerFrameContext(
        workOrder.getStageDefinition().getId(),
        this,
        FrameWriterSpec.fromContext(workOrder.getWorkerContext()),
        indexIO,
        segmentManager,
        virtualStorageManager,
        coordinatorClient,
        workOrder.getStageDefinition().getProcessor().usesProcessingBuffers() ? processingBuffersSet.get() : null,
        dataServerQueryHandlerFactory,
        memoryParameters,
        WorkerStorageParameters.createProductionInstance(injector, workOrder.getOutputChannelMode())
    );
  }

  @VisibleForTesting
  WorkerMemoryParameters memoryParameters(final WorkOrder workOrder)
  {
    if (useDefaultThreads) {
      return WorkerMemoryParameters.createProductionInstance(
          workOrder,
          memoryIntrospector,
          threadCount(workOrder),
          maxConcurrentStages
      );
    } else {
      return WorkerMemoryParameters.createProductionInstance(workOrder, memoryIntrospector, maxConcurrentStages);
    }
  }

  @Override
  public int threadCount()
  {
    return threadCount;
  }

  /**
   * If the user has not set the number of threads, uses only as many as there are enough memory and buffers for,
   * so that queries which work with one thread do not need more.
   */
  @Override
  public int threadCount(final WorkOrder workOrder)
  {
    if (!useDefaultThreads) {
      return threadCount;
    } else if (workOrder.getStageDefinition().getProcessor() instanceof SegmentGeneratorStageProcessor) {
      // Generates one segment after the other, so memory that is reserved for more threads would never be used.
      return 1;
    } else if (mayNeedMuchMemoryPerThread(workOrder)) {
      return 1;
    } else {
      final boolean usesProcessingBuffers = workOrder.getStageDefinition().getProcessor().usesProcessingBuffers();
      return WorkerMemoryParameters.computeThreadCount(
          workOrder,
          memoryIntrospector,
          WorkerMemoryParameters.computeThreadCountForColumns(
              getNumSegmentColumns(workOrder),
              usesProcessingBuffers ? Math.min(threadCount, maxProcessingBuffers) : threadCount
          ),
          maxConcurrentStages
      );
    }
  }

  /**
   * Whether the query groups by arrays or by complex types such as JSON.
   */
  static boolean hasArrayOrComplexDimension(final GroupByQuery query)
  {
    return query.getDimensions().stream().anyMatch(dimension -> !dimension.getOutputType().isPrimitive());
  }

  /**
   * Whether each thread may need a lot of memory that {@link WorkerMemoryParameters} does not consider.
   */
  private static boolean mayNeedMuchMemoryPerThread(final WorkOrder workOrder)
  {
    final StageProcessor<?, ?> processor = workOrder.getStageDefinition().getProcessor();
    if (processor instanceof WindowOperatorQueryStageProcessor) {
      // Each thread would hold all rows of a window.
      return true;
    }

    if (processor instanceof GroupByPreShuffleStageProcessor
        && hasArrayOrComplexDimension(((GroupByPreShuffleStageProcessor) processor).getQuery())) {
      // Each thread would hold a dictionary of arrays or JSON objects, which are much larger than estimated.
      return true;
    }

    for (final InputSlice slice : workOrder.getInputs()) {
      if (slice instanceof ExternalInputSlice) {
        final ExternalInputSlice externalSlice = (ExternalInputSlice) slice;
        // Each thread would hold a large part of an ORC file. Sources without a format can also read files like this.
        // BaseLeafStageProcessor has its own limit for Parquet.
        if (externalSlice.getInputFormat().getClass().getName().contains("Orc")
            || externalSlice.getInputSources().stream().anyMatch(inputSource -> !inputSource.needsFormat())) {
          return true;
        }
      }
    }

    return false;
  }

  /**
   * Number of columns that each thread reads from segments, or 0 if the stage does not read segments.
   */
  private static int getNumSegmentColumns(final WorkOrder workOrder)
  {
    final StageDefinition stageDefinition = workOrder.getStageDefinition();
    if (stageDefinition.getProcessor() instanceof BaseLeafStageProcessor
        && workOrder.getInputs().stream().anyMatch(slice -> slice instanceof SegmentsInputSlice)) {
      final Set<String> columns = ((BaseLeafStageProcessor) stageDefinition.getProcessor()).getRequiredColumns();
      // There can be more output columns than columns to read, for example many fields of one JSON column.
      return Math.max(columns != null ? columns.size() : 0, stageDefinition.getSignature().size());
    } else {
      return 0;
    }
  }

  @Override
  public boolean usesHelperThreads()
  {
    return useDefaultThreads && threadCount > 1;
  }

  @Override
  public DruidNode selfNode()
  {
    return toolbox.getDruidNode();
  }

  @Override
  public boolean includeAllCounters()
  {
    return includeAllCounters;
  }

  @Override
  public boolean isDebug()
  {
    return debug;
  }

  public ServiceLocator controllerLocator()
  {
    return controllerLocator;
  }

  @Override
  public void close()
  {
    toolbox.removeMonitor(storageMonitor);
    controllerLocator.close();

    synchronized (this) {
      if (processingBuffersSet != null) {
        processingBuffersSet.close();
        processingBuffersSet = null;
      }
    }
  }
}
