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

package org.apache.druid.sql.calcite;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class DecoupledCalciteExplainQueryTest extends CalciteExplainQueryTest
{
  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    final QueryTestBuilder builder = decoupledExtension.testBuilder();
    // The expected plans contain the query context, so select the decoupled planner only in the planner config.
    builder.queryContext = QUERY_CONTEXT_DEFAULT;
    return builder;
  }

  /**
   * The decoupled planner reads all inputs of the union with a single query.
   */
  @Override
  @Test
  public void testExplainMultipleTopLevelUnionAllQueries()
  {
    // Skip vectorization since otherwise the "context" will change for each subtest.
    skipVectorize();

    final String query =
        """
            EXPLAIN PLAN FOR
            SELECT dim1
            FROM druid.foo
            UNION ALL (
              SELECT dim1
              FROM druid.foo
              WHERE dim1 = '42'
              UNION ALL
              SELECT dim1
              FROM druid.foo
              WHERE dim1 = '44'
            )""";
    final String explanation =
        """
            [{"query":{"queryType":"scan",\
            "dataSource":{"type":"union",\
            "dataSources":[{"type":"table","name":"foo"},\
            {"type":"filter","base":{"type":"table","name":"foo"},"filter":{"type":"equals","column":"dim1","matchValueType":"STRING","matchValue":"42"}},\
            {"type":"filter","base":{"type":"table","name":"foo"},"filter":{"type":"equals","column":"dim1","matchValueType":"STRING","matchValue":"44"}}]},\
            "intervals":{"type":"intervals","intervals":["-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"]},"resultFormat":"compactedList",\
            "columns":["dim1"],\
            "context":{"defaultTimeout":300000,"maxScatterGatherBytes":9223372036854775807,"sqlCurrentTimestamp":"2000-01-01T00:00:00Z","sqlQueryId":"dummy",\
            "vectorize":"false","vectorizeVirtualColumns":"false"},"columnTypes":["STRING"],"granularity":{"type":"all"},"legacy":false},\
            "signature":[{"name":"dim1","type":"STRING"}],"columnMappings":[{"queryColumn":"dim1","outputColumn":"dim1"}]}]""";
    final String resources =
        """
            [{"name":"foo","type":"DATASOURCE"}]""";
    final String attributes =
        """
            {"statementType":"SELECT"}""";

    testQuery(
        query,
        ImmutableList.of(),
        ImmutableList.of(new Object[]{explanation, resources, attributes})
    );
  }

  /**
   * If the inputs of the union are aggregations, the single query reads them from a subquery of type {@code union}.
   */
  @Test
  public void testExplainTopLevelUnionAllOfAggregations()
  {
    // Skip vectorization since otherwise the "context" will change for each subtest.
    skipVectorize();

    final String query =
        """
            EXPLAIN PLAN FOR
            SELECT COUNT(*)
            FROM druid.foo
            UNION ALL
            SELECT COUNT(*)
            FROM druid.numfoo""";
    final String explanation =
        """
            [{"query":{"queryType":"scan",\
            "dataSource":{"type":"query",\
            "query":{"queryType":"union",\
            "queries":[{"queryType":"timeseries","dataSource":{"type":"table","name":"foo"},\
            "intervals":{"type":"intervals","intervals":["-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"]},"granularity":{"type":"all"},\
            "aggregations":[{"type":"count","name":"a0"}],\
            "context":{"defaultTimeout":300000,"maxScatterGatherBytes":9223372036854775807,"sqlCurrentTimestamp":"2000-01-01T00:00:00Z","sqlQueryId":"dummy",\
            "vectorize":"false","vectorizeVirtualColumns":"false"}},\
            {"queryType":"timeseries","dataSource":{"type":"table","name":"numfoo"},\
            "intervals":{"type":"intervals","intervals":["-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"]},"granularity":{"type":"all"},\
            "aggregations":[{"type":"count","name":"a0"}],\
            "context":{"defaultTimeout":300000,"maxScatterGatherBytes":9223372036854775807,"sqlCurrentTimestamp":"2000-01-01T00:00:00Z","sqlQueryId":"dummy",\
            "vectorize":"false","vectorizeVirtualColumns":"false"}}],\
            "context":{"defaultTimeout":300000,"maxScatterGatherBytes":9223372036854775807,"sqlCurrentTimestamp":"2000-01-01T00:00:00Z","sqlQueryId":"dummy",\
            "vectorize":"false","vectorizeVirtualColumns":"false"}}},\
            "intervals":{"type":"intervals","intervals":["-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"]},"resultFormat":"compactedList",\
            "columns":["a0"],\
            "context":{"defaultTimeout":300000,"maxScatterGatherBytes":9223372036854775807,"sqlCurrentTimestamp":"2000-01-01T00:00:00Z","sqlQueryId":"dummy",\
            "vectorize":"false","vectorizeVirtualColumns":"false"},"columnTypes":["LONG"],"granularity":{"type":"all"},"legacy":false},\
            "signature":[{"name":"a0","type":"LONG"}],"columnMappings":[{"queryColumn":"a0","outputColumn":"EXPR$0"}]}]""";
    final String resources =
        """
            [{"name":"foo","type":"DATASOURCE"},{"name":"numfoo","type":"DATASOURCE"}]""";
    final String attributes =
        """
            {"statementType":"SELECT"}""";

    testQuery(
        query,
        ImmutableList.of(),
        ImmutableList.of(new Object[]{explanation, resources, attributes})
    );
  }
}
