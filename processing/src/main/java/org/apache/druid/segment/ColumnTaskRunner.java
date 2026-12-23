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
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs the tasks of a merge that each handle one column, on the calling thread and on helper threads.
 *
 * If a task fails or the calling thread is interrupted, the other tasks stop at their next {@link #checkStopped()},
 * and the first failure is thrown to the caller.
 */
class ColumnTaskRunner
{
  interface ColumnTask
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
  ColumnTaskRunner(HelperThreadPool helperThreadPool, ProgressIndicator progress)
  {
    this.helperThreadPool = helperThreadPool;
    this.progress = progress;
  }

  /**
   * Runs all tasks, and starts them in the given order. No task runs any more when this method returns or throws.
   */
  void run(List<ColumnTask> tasks) throws IOException
  {
    final Iterator<ColumnTask> remainingTasks = tasks.iterator();
    final Queue<HelperThreadPool.Task<?>> helperTasks = new ConcurrentLinkedQueue<>();
    try {
      for (int i = 0; i < Math.min(helperThreadPool.getNumThreads(), tasks.size() - 1); i++) {
        submitHelperTask(remainingTasks, helperTasks);
      }
    }
    catch (Throwable t) {
      failure.compareAndSet(null, t);
    }
    while (runNextTask(remainingTasks)) {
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
   * so that other users of the pool get their turn after each column.
   */
  private void submitHelperTask(Iterator<ColumnTask> remainingTasks, Queue<HelperThreadPool.Task<?>> helperTasks)
  {
    helperTasks.add(
        helperThreadPool.submit(
            () -> {
              if (runNextTask(remainingTasks)) {
                submitHelperTask(remainingTasks, helperTasks);
              }
              return null;
            }
        )
    );
  }

  /**
   * Returns whether a task was run successfully, so that the next one can follow.
   */
  private boolean runNextTask(Iterator<ColumnTask> remainingTasks)
  {
    try {
      final ColumnTask task;
      synchronized (remainingTasks) {
        if (!remainingTasks.hasNext()) {
          return false;
        }
        task = remainingTasks.next();
      }
      checkStopped();
      task.run();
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
