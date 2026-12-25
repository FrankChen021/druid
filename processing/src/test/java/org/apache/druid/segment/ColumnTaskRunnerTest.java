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

package org.apache.druid.segment;

import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.utils.JvmUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

public class ColumnTaskRunnerTest
{
  private final ColumnTaskRunner runner = new ColumnTaskRunner(new HelperThreadPool(4), new BaseProgressIndicator());

  @Test
  public void testRunsAllTasksOnSeveralThreads() throws IOException
  {
    final Set<Thread> threads = ConcurrentHashMap.newKeySet();
    final AtomicInteger numRuns = new AtomicInteger();
    final CyclicBarrier barrier = new CyclicBarrier(5);
    // The barrier only opens if 5 threads run tasks at the same time.
    runner.run(
        Collections.nCopies(
            40,
            () -> {
              await(barrier);
              threads.add(Thread.currentThread());
              numRuns.incrementAndGet();
            }
        )
    );
    Assertions.assertEquals(40, numRuns.get());
    Assertions.assertEquals(5, threads.size());
    Assertions.assertTrue(threads.contains(Thread.currentThread()));
  }

  @Test
  public void testRunsEachTaskOnce() throws IOException
  {
    final HelperThreadPool pool = new HelperThreadPool(4);
    for (int repetition = 0; repetition < 10_000; repetition++) {
      final AtomicIntegerArray numRuns = new AtomicIntegerArray(1 + repetition % 8);
      final List<ColumnTaskRunner.ColumnTask> tasks = new ArrayList<>();
      for (int i = 0; i < numRuns.length(); i++) {
        final int task = i;
        tasks.add(() -> numRuns.incrementAndGet(task));
      }
      new ColumnTaskRunner(pool, new BaseProgressIndicator()).run(tasks);
      for (int i = 0; i < numRuns.length(); i++) {
        Assertions.assertEquals(1, numRuns.get(i));
      }
    }
  }

  @Test
  public void testOneThreadRunsTasksInOrder() throws IOException
  {
    final Thread callingThread = Thread.currentThread();
    final List<Integer> runs = new ArrayList<>();
    final List<ColumnTaskRunner.ColumnTask> tasks = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      final int task = i;
      tasks.add(
          () -> {
            Assertions.assertSame(callingThread, Thread.currentThread());
            runs.add(task);
          }
      );
    }
    new ColumnTaskRunner(new HelperThreadPool(0), new BaseProgressIndicator()).run(tasks);
    Assertions.assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), runs);
  }

  @Test
  public void testMaxConcurrentTasks() throws IOException
  {
    for (int maxConcurrentTasks = 1; maxConcurrentTasks <= 3; maxConcurrentTasks++) {
      final AtomicInteger numRunning = new AtomicInteger();
      final AtomicInteger maxRunning = new AtomicInteger();
      final CyclicBarrier barrier = new CyclicBarrier(maxConcurrentTasks);
      runner.run(
          Collections.nCopies(
              12,
              () -> {
                maxRunning.accumulateAndGet(numRunning.incrementAndGet(), Math::max);
                await(barrier);
                numRunning.decrementAndGet();
              }
          ),
          maxConcurrentTasks
      );
      Assertions.assertEquals(maxConcurrentTasks, maxRunning.get());
    }
  }

  @Test
  public void testNoTasks() throws IOException
  {
    runner.run(Collections.emptyList());
  }

  @Test
  public void testFailureStopsOtherTasks()
  {
    final CyclicBarrier barrier = new CyclicBarrier(2);
    final AtomicInteger numStopped = new AtomicInteger();
    final IOException failure = new IOException("test");
    final IOException e = Assertions.assertThrows(
        IOException.class,
        () -> runner.run(
            List.of(
                () -> {
                  await(barrier);
                  throw failure;
                },
                () -> {
                  await(barrier);
                  runUntilStopped(runner, numStopped);
                }
            )
        )
    );
    Assertions.assertSame(failure, e);
    Assertions.assertEquals(1, numStopped.get());
  }

  @Test
  public void testFailureStopsNestedTasks()
  {
    final CyclicBarrier barrier = new CyclicBarrier(3);
    final AtomicInteger numStopped = new AtomicInteger();
    final IOException failure = new IOException("test");
    final IOException e = Assertions.assertThrows(
        IOException.class,
        () -> runner.run(
            List.of(
                () -> {
                  await(barrier);
                  throw failure;
                },
                () -> {
                  final ColumnTaskRunner nestedRunner =
                      new ColumnTaskRunner(new HelperThreadPool(1), runner.getProgressIndicator());
                  nestedRunner.run(
                      Collections.nCopies(
                          2,
                          () -> {
                            await(barrier);
                            runUntilStopped(nestedRunner, numStopped);
                          }
                      )
                  );
                }
            )
        )
    );
    Assertions.assertSame(failure, e);
    Assertions.assertEquals(2, numStopped.get());
  }

  @Test
  public void testInterruptWhileWaitingForHelpers()
  {
    final Thread callingThread = Thread.currentThread();
    final CyclicBarrier barrier = new CyclicBarrier(2);
    final AtomicInteger numStopped = new AtomicInteger();
    final RuntimeException e = Assertions.assertThrows(
        RuntimeException.class,
        () -> runner.run(
            Collections.nCopies(
                2,
                () -> {
                  await(barrier);
                  if (Thread.currentThread() != callingThread) {
                    // The calling thread has no more tasks, so it waits for this one.
                    callingThread.interrupt();
                    runUntilStopped(runner, numStopped);
                  }
                }
            )
        )
    );
    Assertions.assertTrue(Thread.interrupted());
    Assertions.assertInstanceOf(InterruptedException.class, e.getCause());
    Assertions.assertEquals(1, numStopped.get());
  }

  @Test
  public void testInterruptWhileRunningTask()
  {
    final RuntimeException e = Assertions.assertThrows(
        RuntimeException.class,
        () -> new ColumnTaskRunner(new HelperThreadPool(0), new BaseProgressIndicator()).run(
            List.of(
                () -> Thread.currentThread().interrupt(),
                () -> Assertions.fail("must not run")
            )
        )
    );
    Assertions.assertTrue(Thread.interrupted());
    Assertions.assertInstanceOf(InterruptedException.class, e.getCause());
  }

  @Test
  public void testCpuTimeOfHelpers() throws IOException
  {
    final CyclicBarrier barrier = new CyclicBarrier(5);
    final long startCpuNanos = JvmUtils.safeGetThreadCpuTime();
    final long startCpuNanosWithHelpers = HelperThreadPool.getThreadCpuTimeWithHelpers();
    final long taskCpuNanos = TimeUnit.MILLISECONDS.toNanos(20);
    runner.run(
        Collections.nCopies(
            5,
            () -> {
              await(barrier);
              final long taskStartCpuNanos = JvmUtils.safeGetThreadCpuTime();
              while (JvmUtils.safeGetThreadCpuTime() - taskStartCpuNanos < taskCpuNanos) {
                Thread.onSpinWait();
              }
            }
        )
    );
    final long helperCpuNanos = HelperThreadPool.getThreadCpuTimeWithHelpers() - startCpuNanosWithHelpers
                                - (JvmUtils.safeGetThreadCpuTime() - startCpuNanos);
    Assertions.assertTrue(helperCpuNanos > 3.5 * taskCpuNanos, () -> "helperCpuNanos " + helperCpuNanos);
    Assertions.assertTrue(helperCpuNanos < 7 * taskCpuNanos, () -> "helperCpuNanos " + helperCpuNanos);
  }

  @Test
  public void testProgressIsOnlyCalledByCallingThread() throws IOException
  {
    final Set<Thread> threads = ConcurrentHashMap.newKeySet();
    final ColumnTaskRunner runner = new ColumnTaskRunner(
        new HelperThreadPool(1),
        new BaseProgressIndicator()
        {
          @Override
          public void progress()
          {
            threads.add(Thread.currentThread());
          }
        }
    );
    final CyclicBarrier barrier = new CyclicBarrier(2);
    runner.run(
        Collections.nCopies(
            2,
            () -> {
              await(barrier);
              runner.getProgressIndicator().progress();
            }
        )
    );
    Assertions.assertEquals(Collections.singleton(Thread.currentThread()), threads);
  }

  private static void runUntilStopped(ColumnTaskRunner runner, AtomicInteger numStopped)
  {
    final long deadlineNanos = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
    while (System.nanoTime() < deadlineNanos) {
      try {
        runner.checkStopped();
      }
      catch (ISE e) {
        numStopped.incrementAndGet();
        throw e;
      }
    }
    Assertions.fail("The task was not stopped");
  }

  private static void await(CyclicBarrier barrier)
  {
    try {
      barrier.await(1, TimeUnit.MINUTES);
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
