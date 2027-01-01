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

package org.apache.druid.sql.calcite.planner.querygen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.server.QueryResponse;
import org.apache.druid.sql.calcite.planner.OffsetLimit;
import org.apache.druid.sql.calcite.rel.DruidQuery;
import org.apache.druid.sql.calcite.rel.DruidUnionRel;
import org.apache.druid.sql.calcite.run.QueryMaker;

import java.util.List;
import java.util.stream.Collectors;

/**
 * The native queries that return the rows of a SQL query. Usually, that's a single query.
 * For a top-level {@code UNION ALL}, each input can be a query of its own.
 */
public interface NativeQueries
{
  /**
   * Returns the queries in the order in which they run.
   */
  List<DruidQuery> getQueries();

  /**
   * Runs the queries, and returns the rows of the SQL query.
   */
  QueryResponse<Object[]> run(QueryMaker queryMaker);

  /**
   * A single query.
   */
  record Single(DruidQuery query) implements NativeQueries
  {
    @Override
    public List<DruidQuery> getQueries()
    {
      return ImmutableList.of(query);
    }

    @Override
    public QueryResponse<Object[]> run(final QueryMaker queryMaker)
    {
      return queryMaker.runQuery(query);
    }
  }

  /**
   * A {@code UNION ALL}, possibly with a limit. The inputs run one after another, see {@link DruidUnionRel#runInOrder}.
   * An input can be such a union, too:
   * the planner builds {@code a UNION ALL b UNION ALL c LIMIT 10} as a union of {@code a UNION ALL b LIMIT 10} and {@code c}.
   */
  record UnionAll(List<NativeQueries> inputs, OffsetLimit offsetLimit) implements NativeQueries
  {
    @Override
    public List<DruidQuery> getQueries()
    {
      return inputs.stream().flatMap(input -> input.getQueries().stream()).collect(Collectors.toList());
    }

    @Override
    public QueryResponse<Object[]> run(final QueryMaker queryMaker)
    {
      final QueryResponse<Object[]> response =
          DruidUnionRel.runInOrder(Lists.transform(inputs, input -> () -> input.run(queryMaker)));

      Sequence<Object[]> results = response.getResults().skip(offsetLimit.getOffset());
      if (offsetLimit.hasLimit()) {
        results = results.limit(offsetLimit.getLimit());
      }
      return new QueryResponse<>(results, response.getResponseContext());
    }
  }
}
