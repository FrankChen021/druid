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

package org.apache.druid.query.union;

import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.guava.LazySequence;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryLogic;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.QuerySegmentWalker;
import org.apache.druid.query.QueryToolChest;
import org.apache.druid.query.context.ConcurrentResponseContext;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.segment.column.RowSignature;

import java.util.ArrayList;
import java.util.List;

public class UnionQueryLogic implements QueryLogic
{
  protected QueryRunnerFactoryConglomerate conglomerate;

  @Inject
  public void initialize(QueryRunnerFactoryConglomerate conglomerate)
  {
    this.conglomerate = conglomerate;
  }

  @Override
  public <T> QueryRunner<Object> entryPoint(Query<T> query, QuerySegmentWalker walker)
  {
    return new UnionQueryRunner((UnionQuery) query, conglomerate, walker);
  }

  static class UnionQueryRunner implements QueryRunner<Object>
  {
    private final QueryRunnerFactoryConglomerate conglomerate;
    private final QuerySegmentWalker walker;
    private final List<QueryRunner<Object[]>> runners;

    public UnionQueryRunner(
        UnionQuery query,
        QueryRunnerFactoryConglomerate conglomerate,
        QuerySegmentWalker walker)
    {
      this.conglomerate = conglomerate;
      this.walker = walker;
      this.runners = makeSubQueryRunners(query);
    }

    private List<QueryRunner<Object[]>> makeSubQueryRunners(UnionQuery unionQuery)
    {
      final List<QueryRunner<Object[]>> runners = new ArrayList<>();
      for (int i = 0; i < unionQuery.getQueries().size(); i++) {
        final Query<?> query = unionQuery.getQueries().get(i);
        final QueryRunner<Object[]> runner = buildRunnerFor(query);
        runners.add(
            unionQuery.getColumns() == null
            ? runner
            : selectColumns(runner, unionQuery.getColumns().get(i), getSignature(query))
        );
      }
      return runners;
    }

    /**
     * Creates a runner that returns the rows of a query as arrays, whose values are in the order of {@link #getSignature}.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private QueryRunner<Object[]> buildRunnerFor(Query<?> query)
    {
      final QueryLogic queryLogic = conglomerate.getQueryLogic(query);
      if (queryLogic != null) {
        return (QueryRunner) queryLogic.entryPoint(query, walker);
      }
      final QueryToolChest toolChest = conglomerate.getToolChest(query);
      final QueryRunner runner = query.getRunner(walker);
      return (queryPlus, responseContext) ->
          toolChest.resultsAsArrays(queryPlus.getQuery(), runner.run(queryPlus, responseContext));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private RowSignature getSignature(Query<?> query)
    {
      if (conglomerate.getQueryLogic(query) != null) {
        return query.getResultRowSignature();
      }
      final QueryToolChest toolChest = conglomerate.getToolChest(query);
      return toolChest.resultArraySignature(query);
    }

    /**
     * Creates a runner that returns only the given columns, in the given order.
     */
    private static QueryRunner<Object[]> selectColumns(
        QueryRunner<Object[]> runner,
        List<String> columns,
        RowSignature signature
    )
    {
      final int[] positions = new int[columns.size()];
      for (int i = 0; i < positions.length; i++) {
        positions[i] = signature.indexOf(columns.get(i));
        if (positions[i] < 0) {
          throw DruidException.defensive("Column[%s] of a union is not in signature[%s]", columns.get(i), signature);
        }
      }
      return (queryPlus, responseContext) -> runner.run(queryPlus, responseContext).map(
          row -> {
            final Object[] selected = new Object[positions.length];
            for (int i = 0; i < positions.length; i++) {
              selected[i] = row[positions[i]];
            }
            return selected;
          }
      );
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public Sequence<Object> run(QueryPlus<Object> queryPlus, ResponseContext responseContext)
    {
      UnionQuery unionQuery = queryPlus.unwrapQuery(UnionQuery.class);

      List<Sequence<Object>> seqs = new ArrayList<>();
      for (int i = 0; i < runners.size(); i++) {
        final QueryPlus q = queryPlus.withQuery(unionQuery.queries.get(i));
        final QueryRunner runner = runners.get(i);
        // Each query starts when its rows are needed. Otherwise, they would all hold their merge buffers at the same time.
        seqs.add(new LazySequence<>(() -> runner.run(q, makeResponseContext())));
      }

      return Sequences.concat(seqs);
    }

    /**
     * Creates the response context for one of the queries.
     * They can't share one, because it counts the servers that still have to respond, and the rows that scans have read already:
     * a scan with a limit would stop too early.
     */
    private static ResponseContext makeResponseContext()
    {
      final ResponseContext responseContext = ConcurrentResponseContext.createEmpty();
      responseContext.initialize();
      return responseContext;
    }
  }
}
