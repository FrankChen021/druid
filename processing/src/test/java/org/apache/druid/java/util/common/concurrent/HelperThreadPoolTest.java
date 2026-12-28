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

package org.apache.druid.java.util.common.concurrent;

import org.apache.druid.utils.JvmUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Timeout(60)
public class HelperThreadPoolTest
{
  private final HelperThreadPool pool = new HelperThreadPool(1);

  @Test
  public void testSharedInstance()
  {
    final int numThreads = HelperThreadPool.getInstance().getNumThreads();
    Assertions.assertTrue(numThreads <= 4);
    Assertions.assertEquals(Math.min(4, Runtime.getRuntime().availableProcessors() - 1), numThreads);
  }

  @Test
  public void testRunsOnHelperThread() throws Exception
  {
    final CountDownLatch started = new CountDownLatch(1);
    final HelperThreadPool.Task<Thread> task = pool.submit(
        () -> {
          started.countDown();
          return Thread.currentThread();
        }
    );
    started.await();
    final Thread thread = task.get();
    Assertions.assertNotSame(Thread.currentThread(), thread);
    Assertions.assertTrue(thread.isDaemon());
    Assertions.assertSame(thread, task.get());
  }

  @Test
  public void testRunsOnCallingThreadIfHelperIsBusy() throws Exception
  {
    final CountDownLatch release = new CountDownLatch(1);
    final HelperThreadPool.Task<?> busyTask = occupyHelperThread(release);
    final HelperThreadPool.Task<Thread> task = pool.submit(Thread::currentThread);
    Assertions.assertSame(Thread.currentThread(), task.get());
    release.countDown();
    busyTask.get();
  }

  @Test
  public void testRunsOnCallingThreadWithoutHelpers() throws Exception
  {
    final HelperThreadPool.Task<Thread> task = new HelperThreadPool(0).submit(Thread::currentThread);
    Assertions.assertSame(Thread.currentThread(), task.get());
    // Has no effect after the task has ended.
    task.cancel();
    Assertions.assertSame(Thread.currentThread(), task.get());
  }

  @Test
  public void testRunsOnCallingThreadIfHelperCannotStart() throws Exception
  {
    final HelperThreadPool pool = new HelperThreadPool(
        1,
        runnable -> {
          throw new OutOfMemoryError("unable to create native thread");
        }
    );
    Assertions.assertSame(Thread.currentThread(), pool.submit(Thread::currentThread).get());
    Assertions.assertSame(Thread.currentThread(), pool.submit(Thread::currentThread).get());
  }

  @Test
  public void testFailure() throws Exception
  {
    for (HelperThreadPool pool : new HelperThreadPool[]{this.pool, new HelperThreadPool(0)}) {
      for (Throwable failure : new Throwable[]{new IOException(), new IllegalStateException(), new AssertionError()}) {
        final HelperThreadPool.Task<?> task = pool.submit(
            () -> {
              if (failure instanceof Error) {
                throw (Error) failure;
              }
              throw (Exception) failure;
            }
        );
        Assertions.assertSame(failure, Assertions.assertThrows(Throwable.class, task::get));
        // The result stays the same.
        Assertions.assertSame(failure, Assertions.assertThrows(Throwable.class, task::get));
      }
      // The helper thread is still usable.
      Assertions.assertEquals(1, pool.submit(() -> 1).get());
    }
  }

  @Test
  public void testFailureOfHelperThreadOutsideOfTask() throws Exception
  {
    final RuntimeException failure = new RuntimeException();
    final CountDownLatch started = new CountDownLatch(1);
    final HelperThreadPool pool = new HelperThreadPool(
        1,
        runnable -> {
          final Thread thread = new Thread(runnable)
          {
            @Override
            public void setContextClassLoader(ClassLoader classLoader)
            {
              started.countDown();
              throw failure;
            }
          };
          thread.setDaemon(true);
          return thread;
        }
    );
    final HelperThreadPool.Task<Integer> task = pool.submit(() -> 1);
    started.await();
    Assertions.assertSame(failure, Assertions.assertThrows(RuntimeException.class, task::get));
    task.cancel();
  }

  @Test
  public void testCancelBeforeStart() throws Exception
  {
    final CountDownLatch release = new CountDownLatch(1);
    final HelperThreadPool.Task<?> busyTask = occupyHelperThread(release);
    final AtomicBoolean hasRun = new AtomicBoolean();
    final HelperThreadPool.Task<?> task = pool.submit(
        () -> {
          hasRun.set(true);
          return null;
        }
    );
    task.cancel();
    release.countDown();
    busyTask.get();
    // This runs on the helper thread, after it would have run the cancelled task.
    occupyHelperThread(new CountDownLatch(0)).get();
    Assertions.assertFalse(hasRun.get());
    Assertions.assertThrows(CancellationException.class, task::get);
  }

  @Test
  public void testCancelWaitsForRunningTask() throws Exception
  {
    final CountDownLatch started = new CountDownLatch(1);
    final AtomicBoolean hasEnded = new AtomicBoolean();
    final HelperThreadPool.Task<?> task = pool.submit(
        () -> {
          started.countDown();
          Thread.sleep(100);
          hasEnded.set(true);
          return null;
        }
    );
    started.await();
    Thread.currentThread().interrupt();
    Assertions.assertThrows(InterruptedException.class, task::get);
    Thread.currentThread().interrupt();
    task.cancel();
    Assertions.assertTrue(hasEnded.get());
    Assertions.assertTrue(Thread.interrupted());
  }

  @Test
  public void testTasksThatSubmitTasks() throws Exception
  {
    // The only helper thread needs the result of a task that no other thread can run.
    final CountDownLatch started = new CountDownLatch(1);
    final HelperThreadPool.Task<Integer> task = pool.submit(
        () -> {
          started.countDown();
          return pool.submit(() -> 1).get() + 1;
        }
    );
    started.await();
    Assertions.assertEquals(2, task.get());
  }

  @Test
  public void testCpuTime() throws Exception
  {
    final long taskCpuNanos = TimeUnit.MILLISECONDS.toNanos(20);
    final long startNanos = HelperThreadPool.getThreadCpuTimeWithHelpers() - JvmUtils.safeGetThreadCpuTime();
    final CountDownLatch started = new CountDownLatch(1);
    final HelperThreadPool.Task<?> task = pool.submit(
        () -> {
          started.countDown();
          final long start = JvmUtils.safeGetThreadCpuTime();
          while (JvmUtils.safeGetThreadCpuTime() - start < taskCpuNanos) {
            Thread.onSpinWait();
          }
          return null;
        }
    );
    started.await();
    task.get();
    // The time of a task is only added once.
    task.get();
    final long helperNanos =
        HelperThreadPool.getThreadCpuTimeWithHelpers() - JvmUtils.safeGetThreadCpuTime() - startNanos;
    Assertions.assertTrue(helperNanos > 0.9 * taskCpuNanos, () -> "helperNanos " + helperNanos);
    Assertions.assertTrue(helperNanos < 1.9 * taskCpuNanos, () -> "helperNanos " + helperNanos);
  }

  @Test
  public void testContextClassLoader() throws Exception
  {
    final ClassLoader original = Thread.currentThread().getContextClassLoader();
    final ClassLoader classLoader = new ClassLoader(original) {};
    final CountDownLatch started = new CountDownLatch(1);
    Thread.currentThread().setContextClassLoader(classLoader);
    try {
      final HelperThreadPool.Task<ClassLoader> task = pool.submit(
          () -> {
            started.countDown();
            return Thread.currentThread().getContextClassLoader();
          }
      );
      started.await();
      Assertions.assertSame(classLoader, task.get());
    }
    finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  private HelperThreadPool.Task<?> occupyHelperThread(CountDownLatch release) throws InterruptedException
  {
    final CountDownLatch started = new CountDownLatch(1);
    final HelperThreadPool.Task<?> task = pool.submit(
        () -> {
          started.countDown();
          release.await();
          return null;
        }
    );
    started.await();
    return task;
  }
}
