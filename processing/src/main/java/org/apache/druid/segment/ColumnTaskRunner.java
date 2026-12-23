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

import com.google.common.base.Throwables;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.utils.JvmUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs the tasks of a merge that each handle one column, on the calling thread and on a few helper threads.
 *
 * The helper threads only live as long as a call of {@link #run}. If a task fails or the calling thread is interrupted,
 * the other tasks stop at their next {@link #checkStopped()}, and the first failure is thrown to the caller.
 */
class ColumnTaskRunner
{
  interface ColumnTask
  {
    void run() throws IOException;
  }

  private final int maxThreads;
  private final ProgressIndicator progress;
  private final Thread callingThread = Thread.currentThread();
  private final AtomicReference<Throwable> failure = new AtomicReference<>();

  /**
   * @param maxThreads maximum number of threads that run tasks, including the calling thread
   * @param progress   only called by the calling thread
   */
  ColumnTaskRunner(int maxThreads, ProgressIndicator progress)
  {
    this.maxThreads = maxThreads;
    this.progress = progress;
  }

  /**
   * Runs all tasks, and starts them in the given order. All helper threads have ended when this method returns or throws.
   */
  void run(List<ColumnTask> tasks) throws IOException
  {
    final AtomicInteger nextTask = new AtomicInteger();
    final AtomicLong helperCpuNanos = new AtomicLong();
    final List<Thread> helpers = new ArrayList<>();
    try {
      for (int i = 1; i < Math.min(maxThreads, tasks.size()); i++) {
        final Thread helper = Execs.makeThread(
            StringUtils.format("%s-columns-%d", Thread.currentThread().getName(), i),
            () -> {
              runTasks(tasks, nextTask);
              helperCpuNanos.addAndGet(JvmUtils.safeGetThreadCpuTime());
            },
            true
        );
        helper.start();
        helpers.add(helper);
      }
      runTasks(tasks, nextTask);
    }
    catch (Throwable t) {
      // A helper thread could not be started.
      failure.compareAndSet(null, t);
    }

    boolean interrupted = false;
    for (Thread helper : helpers) {
      while (helper.isAlive()) {
        try {
          helper.join();
        }
        catch (InterruptedException e) {
          interrupted = true;
          failure.compareAndSet(null, e);
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    JvmUtils.addHelperThreadCpuTime(helperCpuNanos.get());

    final Throwable t = failure.get();
    if (t != null) {
      Throwables.throwIfInstanceOf(t, IOException.class);
      Throwables.throwIfUnchecked(t);
      throw new RuntimeException(t);
    }
  }

  private void runTasks(List<ColumnTask> tasks, AtomicInteger nextTask)
  {
    try {
      for (int i = nextTask.getAndIncrement(); i < tasks.size(); i = nextTask.getAndIncrement()) {
        checkStopped();
        tasks.get(i).run();
      }
    }
    catch (Throwable t) {
      failure.compareAndSet(null, t);
    }
  }

  /**
   * Must be called regularly by the tasks. Throws an exception if another task has failed,
   * or if the calling thread was interrupted.
   */
  void checkStopped()
  {
    if (failure.get() != null) {
      throw new ISE("Stopped because the task of another column has failed");
    }
    if (Thread.currentThread() == callingThread) {
      if (callingThread.isInterrupted()) {
        throw new RuntimeException(new InterruptedException("Interrupted while merging columns"));
      }
      progress.progress();
    }
  }

  /**
   * A {@link ProgressIndicator} for objects that are used by the tasks. It calls {@link #checkStopped()}.
   */
  ProgressIndicator getProgressIndicator()
  {
    return new BaseProgressIndicator()
    {
      @Override
      public void progress()
      {
        checkStopped();
      }
    };
  }
}
