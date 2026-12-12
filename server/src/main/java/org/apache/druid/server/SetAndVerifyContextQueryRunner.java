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

package org.apache.druid.server;

import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.query.Queries;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.server.initialization.ServerConfig;

import javax.annotation.Nullable;

/**
 * Use this QueryRunner to set and verify Query contexts.
 */
public class SetAndVerifyContextQueryRunner<T> implements QueryRunner<T>
{
  private final ServerConfig serverConfig;
  private final QueryRunner<T> baseRunner;
  private final long startTimeMillis;
  @Nullable
  private final SharedState<T> sharedState;

  public SetAndVerifyContextQueryRunner(ServerConfig serverConfig, QueryRunner<T> baseRunner)
  {
    this(serverConfig, baseRunner, null);
  }

  /**
   * Creates a runner that is one of many that wrap the pieces of a single query, such as its segments on a data
   * server. Runners that are given the same {@link SharedState} measure the query timeout from the same start time,
   * and set and verify the context only once for all of them, as long as they are run with the same query.
   *
   * @param sharedState state shared with the other runners of the same query, or null to share nothing. All runners
   *                    that share it must be created with the same {@link ServerConfig}.
   */
  public SetAndVerifyContextQueryRunner(
      final ServerConfig serverConfig,
      final QueryRunner<T> baseRunner,
      @Nullable final SharedState<T> sharedState
  )
  {
    this.serverConfig = serverConfig;
    this.baseRunner = baseRunner;
    this.startTimeMillis = sharedState == null ? System.currentTimeMillis() : sharedState.startTimeMillis;
    this.sharedState = sharedState;
  }

  @Override
  public Sequence<T> run(QueryPlus<T> queryPlus, ResponseContext responseContext)
  {
    return baseRunner.run(QueryPlus.wrap(setAndVerifyContext(queryPlus.getQuery())), responseContext);
  }

  private Query<T> setAndVerifyContext(final Query<T> query)
  {
    if (sharedState == null) {
      return withTimeoutAndMaxScatterGatherBytes(query, serverConfig);
    }

    // Every runner that shares this state has the same start time, and they are all built with the same server
    // config, so for the same query they would all compute the same thing. A race here only repeats that work.
    final QueryWithContext<T> last = sharedState.last;
    if (last != null && last.query == query) {
      return last.queryWithContext;
    }
    final Query<T> queryWithContext = withTimeoutAndMaxScatterGatherBytes(query, serverConfig);
    sharedState.last = new QueryWithContext<>(query, queryWithContext);
    return queryWithContext;
  }

  public Query<T> withTimeoutAndMaxScatterGatherBytes(Query<T> query, ServerConfig serverConfig)
  {
    Query<T> newQuery =
        Queries.withMaxScatterGatherBytes(
            Queries.withDefaultTimeout(
                query,
                Math.min(serverConfig.getDefaultQueryTimeout(), serverConfig.getMaxQueryTimeout())
            ),
            serverConfig.getMaxScatterGatherBytes()
        );
    newQuery.context().verifyMaxQueryTimeout(
        serverConfig.getMaxQueryTimeout()
    );
    // queryFailTime is used by DirectDruidClient and JsonParserIterator to determine when to
    // fail with a timeout exception
    final QueryContext context = newQuery.context();
    final long existingFailTime = context.getOrDefault(QueryContextParameters.QUERY_FAIL_TIME, -1L);
    long computedFailTime;
    if (context.hasTimeout()) {
      computedFailTime = this.startTimeMillis + context.getTimeout();
    } else {
      computedFailTime = this.startTimeMillis + serverConfig.getMaxQueryTimeout();
    }
    // Clamp overflow
    if (computedFailTime <= 0) {
      computedFailTime = Long.MAX_VALUE;
    }
    // Never extend an existing deadline. This prevents nested native queries and queued historicals
    // from pushing the effective timeout past the original deadline.
    final long failTime = (existingFailTime >= 0)
        ? Math.min(existingFailTime, computedFailTime)
        : computedFailTime;
    return newQuery.withOverriddenContext(
        QueryContext.ofMap(QueryContextParameters.QUERY_FAIL_TIME, failTime)
    );
  }

  /**
   * State shared by the {@link SetAndVerifyContextQueryRunner runners} of a single run of a single query, all of
   * which must be created with the same {@link ServerConfig}. Remembers the most recent query that had its context
   * set and verified, so runners that are run with that same query instance do not rebuild it again.
   *
   * <p>Only one query is remembered, and it is matched by identity. Runners that are each run with a different query
   * instance (as when a query engine rewrites the query for each segment) therefore get the right result, but
   * nothing is saved for them.
   */
  public static class SharedState<T>
  {
    private final long startTimeMillis = System.currentTimeMillis();
    @Nullable
    private volatile QueryWithContext<T> last;
  }

  private static class QueryWithContext<T>
  {
    private final Query<T> query;
    private final Query<T> queryWithContext;

    private QueryWithContext(final Query<T> query, final Query<T> queryWithContext)
    {
      this.query = query;
      this.queryWithContext = queryWithContext;
    }
  }
}
