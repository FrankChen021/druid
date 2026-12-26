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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.logger.Logger;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Runs commands on one thread of another executor, and on helper threads of a {@link HelperThreadPool} if it is busy.
 *
 * The helper threads are shared with other work, like writing the columns of segments.
 * So each command is submitted to them on its own, and they can all be busy for a while.
 * The thread of the other executor runs the commands in this case, it never waits for a helper thread.
 */
public class HelperThreadExecutor extends AbstractExecutorService
{
  private static final Logger log = new Logger(HelperThreadExecutor.class);

  private final ExecutorService mainExec;
  private final HelperThreadPool helperThreadPool;
  private final int maxHelperThreads;

  /**
   * Commands that no thread has started yet. If there are any, {@link #mainExecBusy} is true,
   * unless {@link #mainExec} was shut down.
   */
  @GuardedBy("commands")
  private final Queue<Runnable> commands = new ArrayDeque<>();

  /**
   * Whether {@link #runOnMainExec()} is running or submitted.
   */
  @GuardedBy("commands")
  private boolean mainExecBusy;

  /**
   * How often {@link #runOnHelperThread()} is running or submitted. The submitted tasks are never cancelled or waited for,
   * because {@link #runOnMainExec()} runs all commands if they do not start.
   * If a new helper thread cannot be started, this may stay too high, and there is less help for the main thread.
   */
  @GuardedBy("commands")
  private int numBusyHelpers;

  /**
   * @param mainExec         executor of which one thread is used
   * @param helperThreadPool pool of the helper threads
   * @param maxHelperThreads maximum number of helper threads to use at the same time
   */
  public HelperThreadExecutor(
      final ExecutorService mainExec,
      final HelperThreadPool helperThreadPool,
      final int maxHelperThreads
  )
  {
    this.mainExec = mainExec;
    this.helperThreadPool = helperThreadPool;
    this.maxHelperThreads = Math.min(maxHelperThreads, helperThreadPool.getNumThreads());
  }

  @Override
  public void execute(final Runnable command)
  {
    final boolean useMainExec;
    final boolean useHelper;

    synchronized (commands) {
      commands.add(command);
      useMainExec = !mainExecBusy;
      useHelper = !useMainExec && numBusyHelpers < maxHelperThreads;
      if (useMainExec) {
        mainExecBusy = true;
      } else if (useHelper) {
        numBusyHelpers++;
      }
    }

    if (useMainExec) {
      try {
        submitToMainExec();
      }
      catch (Throwable e) {
        final boolean removed;
        synchronized (commands) {
          removed = commands.remove(command);
        }
        if (removed) {
          throw e;
        }
        // Otherwise a helper thread has already started the command.
      }
    } else if (useHelper) {
      helperThreadPool.submit(this::runOnHelperThread);
    }
  }

  @Override
  public void shutdown()
  {
    mainExec.shutdown();
  }

  @Override
  public List<Runnable> shutdownNow()
  {
    return mainExec.shutdownNow();
  }

  @Override
  public boolean isShutdown()
  {
    return mainExec.isShutdown();
  }

  @Override
  public boolean isTerminated()
  {
    return mainExec.isTerminated();
  }

  @Override
  public boolean awaitTermination(final long timeout, final TimeUnit unit) throws InterruptedException
  {
    return mainExec.awaitTermination(timeout, unit);
  }

  private void submitToMainExec()
  {
    try {
      mainExec.execute(this::runOnMainExec);
    }
    catch (Throwable e) {
      synchronized (commands) {
        mainExecBusy = false;
      }
      throw e;
    }
  }

  private void runOnMainExec()
  {
    runNextCommand();

    synchronized (commands) {
      if (commands.isEmpty()) {
        mainExecBusy = false;
        return;
      }
    }

    submitToMainExec();
  }

  private Void runOnHelperThread()
  {
    runNextCommand();

    synchronized (commands) {
      if (commands.isEmpty()) {
        numBusyHelpers--;
        return null;
      }
    }

    helperThreadPool.submit(this::runOnHelperThread);
    return null;
  }

  private void runNextCommand()
  {
    final Runnable command;

    synchronized (commands) {
      command = commands.poll();
    }

    if (command != null) {
      try {
        command.run();
      }
      catch (Throwable e) {
        log.error(e, "Uncaught exception of a command");
      }
    }
  }
}
