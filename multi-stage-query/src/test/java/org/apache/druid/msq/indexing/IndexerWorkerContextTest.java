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

import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import it.unimi.dsi.fastutil.ints.IntSets;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.LocalInputSource;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.msq.exec.MemoryIntrospector;
import org.apache.druid.msq.exec.OutputChannelMode;
import org.apache.druid.msq.exec.StageProcessor;
import org.apache.druid.msq.exec.WorkerMemoryParameters;
import org.apache.druid.msq.guice.MultiStageQuery;
import org.apache.druid.msq.guice.TaskMemoryManagementConfig;
import org.apache.druid.msq.indexing.processor.SegmentGeneratorStageProcessor;
import org.apache.druid.msq.input.NilInputSlice;
import org.apache.druid.msq.input.external.ExternalInputSlice;
import org.apache.druid.msq.input.stage.ReadablePartitions;
import org.apache.druid.msq.input.stage.StageInputSlice;
import org.apache.druid.msq.input.table.SegmentsInputSlice;
import org.apache.druid.msq.kernel.StageDefinition;
import org.apache.druid.msq.kernel.WorkOrder;
import org.apache.druid.msq.querykit.WindowOperatorQueryStageProcessor;
import org.apache.druid.msq.querykit.groupby.GroupByPreShuffleStageProcessor;
import org.apache.druid.msq.querykit.scan.ScanQueryStageProcessor;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.storage.StorageConnector;
import org.apache.druid.storage.StorageConnectorProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.io.File;
import java.util.List;
import java.util.Map;

public class IndexerWorkerContextTest
{
  private static final long ENOUGH_MEMORY = 800_000_000;
  private static final long LITTLE_MEMORY = 200_000_000;

  @Test
  public void test_threadCount_notConfigured()
  {
    final IndexerWorkerContext context = makeContext(null, 4, ENOUGH_MEMORY, Map.of());
    Assertions.assertEquals(4, context.threadCount());
    Assertions.assertTrue(context.usesHelperThreads());

    // Each thread needs one frame for each worker that it reads from.
    Assertions.assertEquals(4, context.threadCount(makeWorkOrder(2)));
    Assertions.assertEquals(2, context.threadCount(makeWorkOrder(50)));
    Assertions.assertEquals(1, context.threadCount(makeWorkOrder(500)));
    Assertions.assertEquals(4, context.segmentLoadAheadCount(makeWorkOrder(50)));
  }

  @Test
  public void test_threadCount_notConfigured_littleMemory()
  {
    final IndexerWorkerContext context = makeContext(null, 4, LITTLE_MEMORY, Map.of());
    Assertions.assertEquals(1, context.threadCount(makeWorkOrder(1)));
  }

  @Test
  public void test_threadCount_windowFunctions()
  {
    final WorkOrder workOrder = makeWorkOrder(1);
    final StageDefinition stageDefinition = workOrder.getStageDefinition();
    Mockito.when(stageDefinition.getProcessor()).thenReturn(Mockito.mock(WindowOperatorQueryStageProcessor.class));

    Assertions.assertEquals(1, makeContext(null, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
    Assertions.assertEquals(4, makeContext(4, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
  }

  @Test
  public void test_threadCount_segmentGenerator()
  {
    final WorkOrder workOrder = makeWorkOrder(1);
    final StageDefinition stageDefinition = workOrder.getStageDefinition();
    Mockito.when(stageDefinition.getProcessor()).thenReturn(Mockito.mock(SegmentGeneratorStageProcessor.class));

    Assertions.assertEquals(1, makeContext(null, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
    Assertions.assertEquals(4, makeContext(4, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
  }

  @Test
  public void test_threadCount_groupBy()
  {
    // There are three buffers, see makeContext.
    assertGroupByThreadCount(3, ColumnType.STRING, ColumnType.LONG);
    assertGroupByThreadCount(1, ColumnType.STRING, ColumnType.LONG_ARRAY);
    assertGroupByThreadCount(1, ColumnType.NESTED_DATA);
  }

  @Test
  public void test_threadCount_processingBuffers()
  {
    final WorkOrder workOrder = makeWorkOrder(1);
    final StageProcessor<?, ?> processor = workOrder.getStageDefinition().getProcessor();
    Mockito.when(processor.usesProcessingBuffers()).thenReturn(true);

    // There are three buffers, see makeContext.
    Assertions.assertEquals(3, makeContext(null, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
    Assertions.assertEquals(2, makeContext(null, 2, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
    Assertions.assertEquals(4, makeContext(4, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
  }

  @Test
  public void test_threadCount_externalInput()
  {
    final InputSource localSource = new LocalInputSource(null, null, List.of(new File("file")), null);
    assertThreadCount(4, localSource, new JsonInputFormat(null, null, null, null, null));
    assertThreadCount(1, localSource, new TestOrcInputFormat());

    // An input source that can read files of any format.
    final InputSource sourceWithoutFormat = Mockito.mock(InputSource.class);
    Mockito.when(sourceWithoutFormat.needsFormat()).thenReturn(false);
    assertThreadCount(1, sourceWithoutFormat, new JsonInputFormat(null, null, null, null, null));
  }

  @Test
  public void test_threadCount_manySegmentColumns()
  {
    final WorkOrder workOrder = makeWorkOrder(1);
    final IndexerWorkerContext context = makeContext(null, 4, ENOUGH_MEMORY, Map.of());
    final StageDefinition stageDefinition = workOrder.getStageDefinition();

    // Reading the output of other stages does not need direct memory for each column.
    Mockito.when(stageDefinition.getProcessor()).thenReturn(makeScanProcessor(999));
    Assertions.assertEquals(4, context.threadCount(workOrder));

    // The query also reads __time, so these are 1000 columns.
    Mockito.when(workOrder.getInputs()).thenReturn(List.of(new SegmentsInputSlice("foo", List.of(), null)));
    Assertions.assertEquals(2, context.threadCount(workOrder));
    Assertions.assertEquals(4, makeContext(4, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));

    Mockito.when(stageDefinition.getProcessor()).thenReturn(makeScanProcessor(10));
    Assertions.assertEquals(4, context.threadCount(workOrder));
    Mockito.when(stageDefinition.getProcessor()).thenReturn(makeScanProcessor(2000));
    Assertions.assertEquals(1, context.threadCount(workOrder));

    // Many fields of one JSON column.
    Mockito.when(stageDefinition.getProcessor()).thenReturn(makeScanProcessor(1));
    Mockito.when(stageDefinition.getSignature()).thenReturn(makeSignature(1000));
    Assertions.assertEquals(2, context.threadCount(workOrder));
  }

  @Test
  public void test_memoryParameters_leafStage()
  {
    final WorkOrder workOrder = makeWorkOrder(1);
    Mockito.when(workOrder.getInputs()).thenReturn(List.of(NilInputSlice.INSTANCE));
    Mockito.when(workOrder.getOutputChannelMode()).thenReturn(OutputChannelMode.LOCAL_STORAGE);

    // If the user has set the number of threads, they share the memory like before.
    final IndexerWorkerContext configured = makeContext(4, 4, ENOUGH_MEMORY, Map.of());
    Assertions.assertEquals(
        WorkerMemoryParameters.createProductionInstance(workOrder, makeMemoryIntrospector(4, ENOUGH_MEMORY), 1),
        configured.memoryParameters(workOrder)
    );

    // Otherwise there is also memory for the processors.
    final IndexerWorkerContext notConfigured = makeContext(null, 4, ENOUGH_MEMORY, Map.of());
    Assertions.assertEquals(4, notConfigured.memoryParameters(workOrder).getSuperSorterConcurrentProcessors());
    Assertions.assertTrue(
        notConfigured.memoryParameters(workOrder).getSuperSorterMaxChannelsPerMerger()
        < configured.memoryParameters(workOrder).getSuperSorterMaxChannelsPerMerger()
    );
  }

  @Test
  public void test_threadCount_notConfigured_queryContext()
  {
    final Map<String, Object> queryContext = Map.of(QueryContextParameters.MAX_THREADS.getName(), 1);
    final IndexerWorkerContext context = makeContext(null, 4, ENOUGH_MEMORY, queryContext);
    Assertions.assertEquals(1, context.threadCount());
    Assertions.assertEquals(1, context.threadCount(makeWorkOrder(2)));
    Assertions.assertFalse(context.usesHelperThreads());
  }

  @Test
  public void test_threadCount_configured()
  {
    final IndexerWorkerContext context = makeContext(6, 6, LITTLE_MEMORY, Map.of());
    Assertions.assertEquals(6, context.threadCount());
    Assertions.assertEquals(6, context.threadCount(makeWorkOrder(500)));
    Assertions.assertFalse(context.usesHelperThreads());
  }

  private static void assertGroupByThreadCount(final int expectedDefaultThreadCount, final ColumnType... types)
  {
    final GroupByQuery.Builder query = GroupByQuery.builder()
                                                   .setDataSource("foo")
                                                   .setInterval(Intervals.ETERNITY)
                                                   .setGranularity(Granularities.ALL);
    for (final ColumnType type : types) {
      query.addDimension(new DefaultDimensionSpec("column", "output" + type.asTypeString(), type));
    }

    final WorkOrder workOrder = makeWorkOrder(1);
    final StageDefinition stageDefinition = workOrder.getStageDefinition();
    Mockito.when(stageDefinition.getProcessor()).thenReturn(new GroupByPreShuffleStageProcessor(query.build()));
    Assertions.assertEquals(
        expectedDefaultThreadCount,
        makeContext(null, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder)
    );
    Assertions.assertEquals(4, makeContext(4, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
  }

  private static void assertThreadCount(
      final int expectedDefaultThreadCount,
      final InputSource inputSource,
      final InputFormat inputFormat
  )
  {
    final WorkOrder workOrder = makeWorkOrder(1);
    Mockito.when(workOrder.getInputs()).thenReturn(
        List.of(new ExternalInputSlice(List.of(inputSource), inputFormat, RowSignature.empty()))
    );
    Assertions.assertEquals(
        expectedDefaultThreadCount,
        makeContext(null, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder)
    );
    Assertions.assertEquals(4, makeContext(4, 4, ENOUGH_MEMORY, Map.of()).threadCount(workOrder));
  }

  private static ScanQueryStageProcessor makeScanProcessor(final int numColumns)
  {
    return ScanQueryStageProcessor.makeSegmentMapFnProcessor(makeSignature(numColumns), new TableDataSource("foo"));
  }

  private static RowSignature makeSignature(final int numColumns)
  {
    final RowSignature.Builder signature = RowSignature.builder();
    for (int i = 0; i < numColumns; i++) {
      signature.add("column" + i, ColumnType.LONG);
    }
    return signature.build();
  }

  private static MemoryIntrospector makeMemoryIntrospector(final int numThreads, final long memoryPerTask)
  {
    final MemoryIntrospector memoryIntrospector = Mockito.mock(MemoryIntrospector.class);
    Mockito.when(memoryIntrospector.numProcessingThreads()).thenReturn(numThreads);
    Mockito.when(memoryIntrospector.memoryPerTask()).thenReturn(memoryPerTask);
    return memoryIntrospector;
  }

  private static WorkOrder makeWorkOrder(final int numInputWorkers)
  {
    final StageDefinition stageDefinition = Mockito.mock(StageDefinition.class);
    final StageProcessor<?, ?> processor = Mockito.mock(StageProcessor.class);
    Mockito.when(stageDefinition.getProcessor()).thenReturn(processor);
    Mockito.when(stageDefinition.getBroadcastInputNumbers()).thenReturn(IntSets.emptySet());
    Mockito.when(stageDefinition.getSignature()).thenReturn(RowSignature.empty());

    final WorkOrder workOrder = Mockito.mock(WorkOrder.class);
    Mockito.when(workOrder.getStageDefinition()).thenReturn(stageDefinition);
    Mockito.when(workOrder.getWorkerContext()).thenReturn(QueryContext.empty());
    Mockito.when(workOrder.getInputs()).thenReturn(
        List.of(
            new StageInputSlice(0, ReadablePartitions.striped(0, numInputWorkers, 4), OutputChannelMode.LOCAL_STORAGE)
        )
    );
    return workOrder;
  }

  private static IndexerWorkerContext makeContext(
      @Nullable final Integer configuredMaxThreads,
      final int numThreads,
      final long memoryPerTask,
      final Map<String, Object> queryContext
  )
  {
    final MSQWorkerTask task = Mockito.mock(MSQWorkerTask.class);
    Mockito.when(task.getContext()).thenReturn(queryContext);

    final TaskMemoryManagementConfig taskMemoryManagementConfig = Mockito.mock(TaskMemoryManagementConfig.class);
    Mockito.when(taskMemoryManagementConfig.getMaxThreads()).thenReturn(configuredMaxThreads);

    final StorageConnectorProvider storageConnectorProvider = Mockito.mock(StorageConnectorProvider.class);
    Mockito.when(storageConnectorProvider.createStorageConnector(ArgumentMatchers.any()))
           .thenReturn(Mockito.mock(StorageConnector.class));

    final Injector injector = Mockito.mock(Injector.class);
    Mockito.when(injector.createChildInjector(ArgumentMatchers.any(Module[].class))).thenReturn(injector);
    Mockito.when(injector.getInstance(Key.get(StorageConnectorProvider.class, MultiStageQuery.class)))
           .thenReturn(storageConnectorProvider);

    return new IndexerWorkerContext(
        task,
        Mockito.mock(TaskToolbox.class),
        injector,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        makeMemoryIntrospector(numThreads, memoryPerTask),
        null,
        null,
        List.of(),
        taskMemoryManagementConfig,
        new DruidProcessingConfig()
        {
          @Override
          public int getNumThreads()
          {
            return 1;
          }

          @Override
          public int getNumMergeBuffers()
          {
            return 2;
          }
        }
    );
  }

  private static class TestOrcInputFormat extends JsonInputFormat
  {
    private TestOrcInputFormat()
    {
      super(null, null, null, null, null);
    }
  }
}
