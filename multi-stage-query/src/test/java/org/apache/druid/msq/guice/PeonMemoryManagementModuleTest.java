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

package org.apache.druid.msq.guice;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.collections.StupidPool;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.indexing.common.config.TaskConfigBuilder;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.msq.exec.MemoryIntrospector;
import org.apache.druid.msq.exec.ProcessingBuffers;
import org.apache.druid.msq.exec.ProcessingBuffersProvider;
import org.apache.druid.msq.exec.ProcessingBuffersSet;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.utils.RuntimeInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;

public class PeonMemoryManagementModuleTest
{
  private static final int DEFAULT_NUM_THREADS = 4;

  @Test
  public void test_getDefaultNumThreads()
  {
    final TaskConfig unlimitedStorage = new TaskConfigBuilder().build();
    Assertions.assertEquals(1, getDefaultNumThreads(unlimitedStorage, 1));
    Assertions.assertEquals(2, getDefaultNumThreads(unlimitedStorage, 2));
    Assertions.assertEquals(4, getDefaultNumThreads(unlimitedStorage, 4));
    Assertions.assertEquals(4, getDefaultNumThreads(unlimitedStorage, 64));

    // Middle Managers divide this value among their tasks if the user has not limited the disk space.
    Assertions.assertEquals(4, getDefaultNumThreads(limitedStorage(Long.MAX_VALUE / 3), 64));
    Assertions.assertEquals(4, getDefaultNumThreads(limitedStorage(Long.MAX_VALUE / 1000), 64));

    Assertions.assertEquals(4, getDefaultNumThreads(limitedStorage(100_000_000_000L), 64));
    Assertions.assertEquals(2, getDefaultNumThreads(limitedStorage(100_000_000_000L), 2));
    Assertions.assertEquals(2, getDefaultNumThreads(limitedStorage(50_000_000_000L), 64));
    Assertions.assertEquals(1, getDefaultNumThreads(limitedStorage(1_000_000_000L), 64));
  }

  @Test
  public void test_createProcessingBuffersProvider_fewerBuffersThanThreads()
  {
    Assertions.assertEquals(3, getNumBuffers(4, 1, 2));
    Assertions.assertEquals(4, getNumBuffers(4, 3, 2));
    Assertions.assertEquals(1, getNumBuffers(1, 1, 2));
  }

  @Test
  public void test_getNumThreads_notSet() throws Exception
  {
    Assertions.assertEquals(DEFAULT_NUM_THREADS, getNumThreads("{}", 1));
    Assertions.assertEquals(DEFAULT_NUM_THREADS, getNumThreads("{}", 8));
  }

  @Test
  public void test_getNumThreads_set() throws Exception
  {
    Assertions.assertEquals(1, getNumThreads("{\"maxThreads\": 1}", 8));
    Assertions.assertEquals(6, getNumThreads("{\"maxThreads\": 6}", 8));
    Assertions.assertEquals(2, getNumThreads("{\"maxThreads\": 6}", 2));
    Assertions.assertEquals(1, getNumThreads("{\"maxThreads\": -1}", 1));
    Assertions.assertEquals(8, getNumThreads("{\"maxThreads\": -1}", 8));
    Assertions.assertThrows(IAE.class, () -> getNumThreads("{\"maxThreads\": 0}", 8));
    Assertions.assertThrows(IAE.class, () -> getNumThreads("{\"maxThreads\": -2}", 8));
  }

  private static TaskConfig limitedStorage(final long bytes)
  {
    return new TaskConfigBuilder().setTmpStorageBytesPerTask(bytes).build();
  }

  private static int getNumBuffers(final int numThreads, final int numProcessingThreads, final int numMergeBuffers)
  {
    final MemoryIntrospector memoryIntrospector = Mockito.mock(MemoryIntrospector.class);
    Mockito.when(memoryIntrospector.numProcessingThreads()).thenReturn(numThreads);

    final ProcessingBuffersProvider provider = new PeonMemoryManagementModule().createProcessingBuffersProvider(
        new StupidPool<>("test", () -> ByteBuffer.allocate(100)),
        new DruidProcessingConfig()
        {
          @Override
          public int getNumThreads()
          {
            return numProcessingThreads;
          }

          @Override
          public int getNumMergeBuffers()
          {
            return numMergeBuffers;
          }
        },
        memoryIntrospector
    );

    try (final ResourceHolder<ProcessingBuffersSet> buffersSet = provider.acquire(1, 0);
         final ResourceHolder<ProcessingBuffers> buffers = buffersSet.get().acquire(1)) {
      // Each buffer is used as a whole.
      Assertions.assertEquals(100, buffers.get().getBufferPool().take().get().capacity());
      return buffers.get().getBouncer().getMaxCount();
    }
  }

  private static int getDefaultNumThreads(final TaskConfig taskConfig, final int numProcessors)
  {
    return PeonMemoryManagementModule.getDefaultNumThreads(
        taskConfig,
        new RuntimeInfo()
        {
          @Override
          public int getAvailableProcessors()
          {
            return numProcessors;
          }
        }
    );
  }

  private static int getNumThreads(final String config, final int numProcessingThreads) throws Exception
  {
    return PeonMemoryManagementModule.getNumThreads(
        new ObjectMapper().readValue(config, TaskMemoryManagementConfig.class),
        new DruidProcessingConfig()
        {
          @Override
          public int getNumThreads()
          {
            return numProcessingThreads;
          }
        },
        DEFAULT_NUM_THREADS
    );
  }
}
