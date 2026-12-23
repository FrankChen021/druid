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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.utils.JvmUtils;

import javax.annotation.Nullable;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A few threads that help ingestion with work that can be split into tasks, like parsing records or writing columns.
 *
 * All users in a JVM share {@link #getInstance()}, so that the number of threads is limited for all of them together.
 * A task is run by a helper thread if one is free, otherwise by the thread that needs its result.
 * So that thread always makes progress, also when all helper threads are busy, or when there are none.
 *
 * This only works if a task never waits for something that another task has to do,
 * like filling a queue or releasing a lock. The only exception are tasks that it has submitted itself.
 */
public class HelperThreadPool
{
  private static final Logger log = new Logger(HelperThreadPool.class);

  private static final int MAX_THREADS = 4;
  private static final long KEEP_ALIVE_SECONDS = 10;

  /**
   * Leaves one processor for the thread that submits the tasks. If it is the only one, there are no helper threads.
   */
  private static final HelperThreadPool INSTANCE =
      new HelperThreadPool(Math.min(MAX_THREADS, Runtime.getRuntime().availableProcessors() - 1));

  /**
   * CPU time in nanoseconds that helper threads have used for the tasks of each thread.
   */
  private static final ThreadLocal<Long> HELPER_CPU_NANOS = ThreadLocal.withInitial(() -> 0L);

  private final int numThreads;

  /**
   * Null if there are no helper threads.
   */
  @Nullable
  private final ThreadPoolExecutor executor;

  @VisibleForTesting
  public HelperThreadPool(int numThreads)
  {
    this(numThreads, Execs.makeThreadFactory("ingestion-helper-%d"));
  }

  @VisibleForTesting
  HelperThreadPool(int numThreads, ThreadFactory threadFactory)
  {
    this.numThreads = numThreads;
    if (numThreads > 0) {
      executor = new ThreadPoolExecutor(
          numThreads,
          numThreads,
          KEEP_ALIVE_SECONDS,
          TimeUnit.SECONDS,
          new LinkedBlockingQueue<>(),
          threadFactory
      );
      executor.allowCoreThreadTimeOut(true);
    } else {
      executor = null;
    }
  }

  public static HelperThreadPool getInstance()
  {
    return INSTANCE;
  }

  /**
   * CPU time of the current thread, plus the CPU time that helper threads have used for its tasks.
   * A task is included after {@link Task#get()} or {@link Task#cancel()} has returned.
   */
  public static long getThreadCpuTimeWithHelpers()
  {
    return JvmUtils.safeGetThreadCpuTime() + HELPER_CPU_NANOS.get();
  }

  /**
   * Maximum number of helper threads, which can be 0. It is not useful to submit many more tasks than that at once.
   */
  public int getNumThreads()
  {
    return numThreads;
  }

  /**
   * Helper threads start the tasks of all users in the order in which they were submitted.
   * A user with a lot of work should submit it in small tasks one after the other, to share the threads with others.
   *
   * The caller must call {@link Task#get()} or {@link Task#cancel()} for each task, also after a failure.
   * Helper threads are never interrupted, so a task that takes long must check on its own whether it should stop.
   */
  public <T> Task<T> submit(Callable<T> callable)
  {
    final Task<T> task = new Task<>(callable);
    if (executor != null) {
      try {
        executor.execute(task.helperRunnable);
      }
      catch (OutOfMemoryError e) {
        // The calling thread can still run the task.
        log.noStackTrace().warn(e, "Could not start a helper thread");
      }
    }
    return task;
  }

  /**
   * A submitted task. Its methods must only be called by one thread.
   */
  public class Task<T>
  {
    private final Callable<T> callable;
    private final Runnable helperRunnable = this::runOnHelperThread;
    private final ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
    private final AtomicBoolean started = new AtomicBoolean();
    private final CountDownLatch ended = new CountDownLatch(1);

    // These are set before the task has ended.
    @Nullable
    private T result;
    @Nullable
    private Throwable failure;
    private long helperCpuNanos;

    private Task(Callable<T> callable)
    {
      this.callable = callable;
    }

    /**
     * Returns the result of the task. Runs it on the calling thread if no helper thread has started it yet,
     * otherwise waits until it has ended.
     *
     * @throws InterruptedException if the calling thread is interrupted while it waits,
     *                              the task still runs in this case, so {@link #cancel()} must be called
     * @throws Exception            the exception of the task, which is not wrapped
     */
    @Nullable
    public T get() throws Exception
    {
      if (startOnCallingThread()) {
        run();
        ended.countDown();
      } else {
        ended.await();
        addHelperCpuTime();
      }
      if (failure != null) {
        Throwables.throwIfInstanceOf(failure, Exception.class);
        Throwables.throwIfUnchecked(failure);
        throw new RuntimeException(failure);
      }
      return result;
    }

    /**
     * Makes sure that the task does not run any more.
     * If a helper thread has already started it, waits until it has ended, also if the calling thread is interrupted.
     */
    public void cancel()
    {
      if (startOnCallingThread()) {
        failure = new CancellationException();
        ended.countDown();
      } else {
        Uninterruptibles.awaitUninterruptibly(ended);
        addHelperCpuTime();
      }
    }

    private boolean startOnCallingThread()
    {
      if (!started.compareAndSet(false, true)) {
        return false;
      }
      if (executor != null) {
        // Otherwise the queue would keep the result in memory while the helper threads are busy.
        executor.remove(helperRunnable);
      }
      return true;
    }

    private void runOnHelperThread()
    {
      if (started.compareAndSet(false, true)) {
        try {
          final long startCpuNanos = getThreadCpuTimeWithHelpers();
          Thread.currentThread().setContextClassLoader(contextClassLoader);
          run();
          Thread.currentThread().setContextClassLoader(null);
          helperCpuNanos = getThreadCpuTimeWithHelpers() - startCpuNanos;
        }
        catch (Throwable t) {
          failure = t;
        }
        finally {
          ended.countDown();
        }
      }
    }

    private void run()
    {
      try {
        result = callable.call();
      }
      catch (Throwable t) {
        failure = t;
      }
    }

    private void addHelperCpuTime()
    {
      HELPER_CPU_NANOS.set(HELPER_CPU_NANOS.get() + helperCpuNanos);
      helperCpuNanos = 0;
    }
  }
}
