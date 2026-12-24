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

package org.apache.druid.msq.exec;

import org.apache.druid.frame.processor.FrameProcessorExecutor;
import org.apache.druid.frame.processor.test.SleepyFrameProcessor;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Timeout(60)
public class HelperThreadExecutorTest
{
  private final ExecutorService mainExec = Execs.multiThreaded(8, "main-%d");

  @AfterEach
  public void tearDown()
  {
    mainExec.shutdownNow();
  }

  @Test
  public void test_execute_usesOneMainThreadAndHelperThreads() throws Exception
  {
    final HelperThreadExecutor exec = new HelperThreadExecutor(mainExec, new HelperThreadPool(4), 3);
    final Set<String> mainThreads = ConcurrentHashMap.newKeySet();
    final Set<String> helperThreads = ConcurrentHashMap.newKeySet();
    final AtomicInteger running = new AtomicInteger();
    final AtomicInteger maxRunning = new AtomicInteger();
    final AtomicInteger completed = new AtomicInteger();

    // The barrier only opens if four commands run at the same time.
    final CyclicBarrier barrier = new CyclicBarrier(4);
    final List<Future<?>> futures = new ArrayList<>();

    for (int i = 0; i < 400; i++) {
      futures.add(
          exec.submit(
              () -> {
                maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                final String threadName = Thread.currentThread().getName();
                (threadName.startsWith("main") ? mainThreads : helperThreads).add(threadName);
                barrier.await();
                running.decrementAndGet();
                return completed.incrementAndGet();
              }
          )
      );
    }

    for (final Future<?> future : futures) {
      future.get();
    }

    Assertions.assertEquals(400, completed.get());
    Assertions.assertEquals(4, maxRunning.get());
    Assertions.assertFalse(mainThreads.isEmpty());
    Assertions.assertTrue(helperThreads.size() >= 3);
  }

  @Test
  public void test_execute_helperThreadsBusy() throws Exception
  {
    final HelperThreadPool helperThreadPool = new HelperThreadPool(1);
    final HelperThreadExecutor exec = new HelperThreadExecutor(mainExec, helperThreadPool, 1);
    final CountDownLatch latch = new CountDownLatch(1);
    final HelperThreadPool.Task<Boolean> otherWork =
        helperThreadPool.submit(() -> latch.await(1, TimeUnit.MINUTES));

    final List<Future<String>> futures = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      futures.add(exec.submit(() -> Thread.currentThread().getName()));
    }
    for (final Future<String> future : futures) {
      Assertions.assertTrue(future.get().startsWith("main"));
    }

    latch.countDown();
    Assertions.assertEquals(true, otherWork.get());

    // The helper thread can be used again.
    final CyclicBarrier barrier = new CyclicBarrier(2);
    final Future<?> future1 = exec.submit(() -> barrier.await());
    final Future<?> future2 = exec.submit(() -> barrier.await());
    future1.get();
    future2.get();
  }

  @Test
  public void test_execute_noHelperThreads() throws Exception
  {
    final HelperThreadExecutor exec = new HelperThreadExecutor(mainExec, new HelperThreadPool(0), 3);
    final List<Future<String>> futures = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      futures.add(exec.submit(() -> Thread.currentThread().getName()));
    }
    for (final Future<String> future : futures) {
      Assertions.assertTrue(future.get().startsWith("main"));
    }
  }

  @Test
  public void test_execute_failedCommandsDoNotBlockOthers() throws Exception
  {
    final HelperThreadExecutor exec = new HelperThreadExecutor(mainExec, new HelperThreadPool(1), 1);
    for (int i = 0; i < 100; i++) {
      exec.execute(
          () -> {
            throw new AssertionError("expected");
          }
      );
    }

    final CyclicBarrier barrier = new CyclicBarrier(2);
    final Future<?> future1 = exec.submit(() -> barrier.await());
    final Future<?> future2 = exec.submit(() -> barrier.await());
    future1.get();
    future2.get();
  }

  @Test
  @Timeout(value = 1, unit = TimeUnit.MINUTES)
  public void test_cancelFrameProcessors() throws Exception
  {
    final FrameProcessorExecutor exec =
        new FrameProcessorExecutor(new HelperThreadExecutor(mainExec, new HelperThreadPool(3), 3));

    // Each round needs all threads, so they must all be free again after the one before.
    for (int i = 0; i < 10; i++) {
      final String cancellationId = "cancel" + i;
      exec.registerCancellationId(cancellationId);

      final List<SleepyFrameProcessor> processors = new ArrayList<>();
      final List<Future<Long>> futures = new ArrayList<>();
      for (int j = 0; j < 4; j++) {
        final SleepyFrameProcessor processor = new SleepyFrameProcessor();
        processors.add(processor);
        futures.add(exec.runFully(processor, cancellationId));
      }
      for (final SleepyFrameProcessor processor : processors) {
        processor.awaitRun();
      }

      exec.cancel(cancellationId);

      for (int j = 0; j < 4; j++) {
        Assertions.assertTrue(futures.get(j).isCancelled());
        Assertions.assertTrue(processors.get(j).didGetInterrupt());
        Assertions.assertTrue(processors.get(j).didCleanup());
      }
    }
  }

  @Test
  public void test_execute_afterShutdown()
  {
    final HelperThreadExecutor exec = new HelperThreadExecutor(mainExec, new HelperThreadPool(1), 1);
    exec.shutdownNow();
    Assertions.assertTrue(exec.isShutdown());

    final AtomicInteger numRuns = new AtomicInteger();
    for (int i = 0; i < 2; i++) {
      Assertions.assertThrows(RejectedExecutionException.class, () -> exec.execute(numRuns::incrementAndGet));
    }
    Assertions.assertEquals(0, numRuns.get());
  }
}
