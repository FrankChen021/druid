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

package org.apache.druid.msq.test;

import com.google.common.collect.ImmutableList;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.CalciteJoinQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Runs {@link CalciteJoinQueryTest} but with MSQ engine.
 */
public class MSQCalciteSelectJoinQueryTest
{
  /**
   * Run all tests with {@link JoinAlgorithm#BROADCAST}.
   */
  public static class BroadcastTest extends Base
  {
    @Override
    protected QueryTestBuilder testBuilder()
    {
      return super.testBuilder()
                  .verifyNativeQueries(new VerifyMSQSupportedNativeQueriesPredicate());
    }

    @Override
    protected JoinAlgorithm joinAlgorithm()
    {
      return JoinAlgorithm.BROADCAST;
    }
  }

  /**
   * Run all tests with {@link JoinAlgorithm#SORT_MERGE}.
   */
  public static class SortMergeTest extends Base
  {
    @Override
    public boolean isSortBasedJoin()
    {
      return true;
    }

    @Override
    protected QueryTestBuilder testBuilder()
    {
      // Don't verify native queries for sort-merge join, since the structure is different.
      // (Lots of extra subqueries.)
      return super.testBuilder()
                  .verifyNativeQueries(xs -> false);
    }

    @Override
    protected JoinAlgorithm joinAlgorithm()
    {
      return JoinAlgorithm.SORT_MERGE;
    }

    @Override
    public void testJoinOnRestrictedBroadcast(Map<String, Object> queryContext)
    {
      // Skip testing sort-merge join for restricted broadcast, this test is not applicable.
    }

    /**
     * Not in {@link CalciteJoinQueryTest}, because this query cannot be planned with {@link JoinAlgorithm#BROADCAST}.
     */
    @Test
    public void testLeftJoinOnConstantArray()
    {
      testBuilder()
          .sql(
              """
                  SELECT t1.dim1, COUNT(t2.x) AS cnt
                  FROM foo t1
                  LEFT JOIN (
                    SELECT
                      dim1,
                      ARRAY_APPEND(ARRAY['abc'], dim2) AS x
                    FROM foo
                  ) t2 ON t1.dim1 = t2.dim1 AND t2.x = ARRAY['abc', 'a']
                  GROUP BY t1.dim1"""
          )
          .expectedResults(
              ImmutableList.of(
                  new Object[]{"", 1L},
                  new Object[]{"1", 1L},
                  new Object[]{"10.1", 0L},
                  new Object[]{"2", 0L},
                  new Object[]{"abc", 0L},
                  new Object[]{"def", 0L}
              )
          )
          .run();
    }
  }

  @SqlTestFrameworkConfig.ComponentSupplier(StandardMSQComponentSupplier.class)
  public abstract static class Base extends CalciteJoinQueryTest
  {
    protected abstract JoinAlgorithm joinAlgorithm();

    @Override
    protected QueryTestBuilder testBuilder()
    {
      Map<String, Object> defaultCtx = QueryContext.builder()
          .putAll(BaseCalciteQueryTest.QUERY_CONTEXT_DEFAULT)
          .put(QueryContextParameters.SQL_JOIN_ALGORITHM, joinAlgorithm())
          .toMap();
      return new QueryTestBuilder(new CalciteTestConfig(defaultCtx, true))
          .addCustomRunner(
              new ExtractResultsFactory(
                  () -> (MSQTestOverlordServiceClient) ((MSQTaskSqlEngine) queryFramework().engine()).overlordClient()))
          .skipVectorize(true);
    }
  }
}
