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

package org.apache.druid.msq.counters;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Uninterruptibles;
import it.unimi.dsi.fastutil.ints.IntSet;
import it.unimi.dsi.fastutil.ints.IntSets;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.frame.channel.ReadableFrameChannel;
import org.apache.druid.frame.channel.WritableFrameChannel;
import org.apache.druid.frame.processor.FrameProcessor;
import org.apache.druid.frame.processor.ReturnOrAwait;
import org.apache.druid.java.util.common.Unit;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.utils.JvmUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class CpuCountersTest
{
  private static final long HELPER_CPU_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

  @Test
  public void test_forName_runDoer()
  {
    final CpuCounters counters = new CpuCounters();
    final CpuCounter counter = counters.forName("xyz");
    counter.run(() -> { /* Nothing in particular */ });
    final CpuCounters.Snapshot snapshot = counters.snapshot();
    Assertions.assertEquals(ImmutableSet.of("xyz"), snapshot.getCountersMap().keySet());
  }

  @Test
  public void test_forName_runReturner()
  {
    final CpuCounters counters = new CpuCounters();
    final CpuCounter counter = counters.forName("xyz");
    Assertions.assertEquals("boo", counter.run(() -> "boo"));
    final CpuCounters.Snapshot snapshot = counters.snapshot();
    Assertions.assertEquals(ImmutableSet.of("xyz"), snapshot.getCountersMap().keySet());
  }

  @Test
  public void test_forName_accumulate()
  {
    final CpuCounters counters = new CpuCounters();
    final CpuCounter counter = counters.forName("xyz");
    counter.accumulate(1L, 1L);
    final CpuCounters.Snapshot snapshot = counters.snapshot();
    Assertions.assertEquals(
        ImmutableMap.of("xyz", new CpuCounter.Snapshot(1L, 1L)),
        snapshot.getCountersMap()
    );
  }

  @Test
  public void test_run_includesHelperThreads()
  {
    final HelperThreadPool helpers = new HelperThreadPool(1);
    final CpuCounter doerCounter = new CpuCounter();
    doerCounter.run(() -> useCpuOnHelperThread(helpers));
    assertIncludesHelperThreads(doerCounter);

    final CpuCounter returnerCounter = new CpuCounter();
    Assertions.assertEquals(
        "boo",
        returnerCounter.run(() -> {
          useCpuOnHelperThread(helpers);
          return "boo";
        })
    );
    assertIncludesHelperThreads(returnerCounter);
  }

  @Test
  public void test_frameProcessor_includesHelperThreads() throws Exception
  {
    final HelperThreadPool helpers = new HelperThreadPool(1);
    final FrameProcessor<Unit> processor = new FrameProcessor<>()
    {
      @Override
      public List<ReadableFrameChannel> inputChannels()
      {
        return List.of();
      }

      @Override
      public List<WritableFrameChannel> outputChannels()
      {
        return List.of();
      }

      @Override
      public ReturnOrAwait<Unit> runIncrementally(final IntSet readableInputs)
      {
        useCpuOnHelperThread(helpers);
        return ReturnOrAwait.returnObject(Unit.instance());
      }

      @Override
      public void cleanup()
      {
        useCpuOnHelperThread(helpers);
      }
    };

    final CpuCounter runCounter = new CpuCounter();
    new CpuTimeAccumulatingFrameProcessor<>(processor, runCounter).runIncrementally(IntSets.emptySet());
    assertIncludesHelperThreads(runCounter);

    final CpuCounter cleanupCounter = new CpuCounter();
    new CpuTimeAccumulatingFrameProcessor<>(processor, cleanupCounter).cleanup();
    assertIncludesHelperThreads(cleanupCounter);
  }

  @Test
  public void test_counter_snapshot_equals()
  {
    EqualsVerifier.forClass(CpuCounter.Snapshot.class)
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void test_counters_snapshot_equals()
  {
    EqualsVerifier.forClass(CpuCounters.Snapshot.class)
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void test_nil_equals()
  {
    EqualsVerifier.forClass(NilQueryCounterSnapshot.class)
                  .usingGetClass()
                  .verify();
  }

  private static void useCpuOnHelperThread(final HelperThreadPool helpers)
  {
    final CountDownLatch started = new CountDownLatch(1);
    final HelperThreadPool.Task<Void> task = helpers.submit(() -> {
      started.countDown();
      final long startCpuNanos = JvmUtils.getCurrentThreadCpuTime();
      while (JvmUtils.getCurrentThreadCpuTime() - startCpuNanos < HELPER_CPU_NANOS) {
        Thread.onSpinWait();
      }
      return null;
    });
    // Otherwise the task could be cancelled before the helper thread starts it.
    Uninterruptibles.awaitUninterruptibly(started);
    task.cancel();
  }

  private static void assertIncludesHelperThreads(final CpuCounter counter)
  {
    final long cpuNanos = ((CpuCounter.Snapshot) counter.snapshot()).getCpuTime();
    Assertions.assertTrue(cpuNanos >= HELPER_CPU_NANOS, () -> "CPU time[" + cpuNanos + "]");
  }
}
