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
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;

import java.io.IOException;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs the tasks of a persist or merge, on the calling thread and on helper threads.
 * Each task writes a few columns, or one of several in-memory indexes.
 *
 * If a task fails or the calling thread is interrupted, the other tasks stop at their next {@link #checkStopped()},
 * and the first failure is thrown to the caller.
 */
public class ColumnTaskRunner
{
  public interface ColumnTask
  {
    void run() throws IOException;
  }

  private final HelperThreadPool helperThreadPool;
  private final ProgressIndicator progress;
  private final Thread callingThread = Thread.currentThread();
  private final AtomicReference<Throwable> failure = new AtomicReference<>();

  /**
   * @param progress only called by the calling thread
   */
  public ColumnTaskRunner(HelperThreadPool helperThreadPool, ProgressIndicator progress)
  {
    this.helperThreadPool = helperThreadPool;
    this.progress = progress;
  }

  /**
   * Maximum number of tasks that run at the same time, including one on the calling thread.
   */
  int getMaxThreads()
  {
    return helperThreadPool.getNumThreads() + 1;
  }

  /**
   * Runs all tasks, and starts them in the given order. No task runs any more when this method returns or throws.
   */
  public void run(List<ColumnTask> tasks) throws IOException
  {
    run(tasks, tasks.size());
  }

  /**
   * Like {@link #run(List)}, but runs at most the given number of tasks at the same time.
   */
  public void run(List<ColumnTask> tasks, int maxConcurrentTasks) throws IOException
  {
    final AtomicInteger nextTask = new AtomicInteger();
    final Queue<HelperThreadPool.Task<?>> helperTasks = new ConcurrentLinkedQueue<>();
    final int numThreads = Math.min(getMaxThreads(), Math.min(maxConcurrentTasks, tasks.size()));
    try {
      // The calling thread is one of them.
      for (int i = 1; i < numThreads; i++) {
        submitHelperTask(tasks, nextTask, helperTasks);
      }
    }
    catch (Throwable t) {
      failure.compareAndSet(null, t);
    }
    while (runNextTask(tasks, nextTask)) {
      // The calling thread runs tasks until there are no more.
    }

    // A helper task submits the next one before it ends, so none is missed.
    for (HelperThreadPool.Task<?> helperTask = helperTasks.poll(); helperTask != null; helperTask = helperTasks.poll()) {
      try {
        helperTask.get();
      }
      catch (InterruptedException e) {
        failure.compareAndSet(null, e);
        Thread.currentThread().interrupt();
        helperTask.cancel();
      }
      catch (Throwable t) {
        failure.compareAndSet(null, t);
      }
    }

    final Throwable t = failure.get();
    if (t != null) {
      Throwables.throwIfInstanceOf(t, IOException.class);
      Throwables.throwIfUnchecked(t);
      throw new RuntimeException(t);
    }
  }

  /**
   * Submits a helper task that runs only one of the remaining tasks and then submits the next helper task,
   * so that other users of the pool get their turn after each task.
   */
  private void submitHelperTask(
      List<ColumnTask> tasks,
      AtomicInteger nextTask,
      Queue<HelperThreadPool.Task<?>> helperTasks
  )
  {
    helperTasks.add(
        helperThreadPool.submit(
            () -> {
              if (runNextTask(tasks, nextTask)) {
                submitHelperTask(tasks, nextTask, helperTasks);
              }
              return null;
            }
        )
    );
  }

  /**
   * Returns whether a task was run successfully, so that the next one can follow.
   */
  private boolean runNextTask(List<ColumnTask> tasks, AtomicInteger nextTask)
  {
    final int i = nextTask.getAndIncrement();
    if (i >= tasks.size()) {
      return false;
    }
    try {
      checkStopped();
      tasks.get(i).run();
      return true;
    }
    catch (Throwable t) {
      failure.compareAndSet(null, t);
      return false;
    }
  }

  /**
   * Must be called regularly by the tasks. Throws an exception if another task has failed,
   * or if the calling thread was interrupted.
   */
  void checkStopped()
  {
    if (failure.get() != null) {
      throw new ISE("Stopped because another task has failed");
    }
    if (Thread.currentThread() == callingThread) {
      if (callingThread.isInterrupted()) {
        throw new RuntimeException(new InterruptedException("Interrupted while writing columns"));
      }
      progress.progress();
    }
  }

  /**
   * A {@link ProgressIndicator} for objects that are used by the tasks. It calls {@link #checkStopped()}.
   */
  public ProgressIndicator getProgressIndicator()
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
