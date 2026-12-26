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

import com.google.common.collect.Lists;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.server.QueryResponse;
import org.apache.druid.sql.calcite.planner.OffsetLimit;
import org.apache.druid.sql.calcite.rel.DruidQuery;
import org.apache.druid.sql.calcite.rel.DruidUnionRel;
import org.apache.druid.sql.calcite.run.QueryMaker;

import java.util.List;

/**
 * The native queries that return the rows of a SQL query. Usually, that's a single query.
 * For a top-level {@code UNION ALL}, each input can be a query of its own.
 */
public class NativeQueries
{
  private final List<DruidQuery> queries;
  private final OffsetLimit offsetLimit;

  NativeQueries(final List<DruidQuery> queries, final OffsetLimit offsetLimit)
  {
    this.queries = queries;
    this.offsetLimit = offsetLimit;
  }

  /**
   * Returns the queries in the order in which they run.
   */
  public List<DruidQuery> getQueries()
  {
    return queries;
  }

  /**
   * Runs the queries one after another, see {@link DruidUnionRel#runInOrder}.
   */
  public QueryResponse<Object[]> run(final QueryMaker queryMaker)
  {
    final QueryResponse<Object[]> response =
        DruidUnionRel.runInOrder(Lists.transform(queries, query -> () -> queryMaker.runQuery(query)));

    Sequence<Object[]> results = response.getResults().skip(offsetLimit.getOffset());
    if (offsetLimit.hasLimit()) {
      results = results.limit(offsetLimit.getLimit());
    }
    return new QueryResponse<>(results, response.getResponseContext());
  }
}
