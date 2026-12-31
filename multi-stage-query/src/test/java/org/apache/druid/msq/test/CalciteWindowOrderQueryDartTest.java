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
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.CalciteWindowOrderQueryTest;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Test;

/**
 * Runs {@link CalciteWindowOrderQueryTest} with the Dart engine.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public class CalciteWindowOrderQueryDartTest extends CalciteWindowOrderQueryTest
{
  @Override
  protected QueryTestBuilder testBuilder()
  {
    return new QueryTestBuilder(new CalciteTestConfig(true))
        .verifyNativeQueries(xs -> false);
  }

  /**
   * Dart computes several partitions of the window function at the same time, so the rows need a sort after it.
   */
  @Test
  public void testWindowFunctionWithSeveralPartitionsPerWorker()
  {
    testBuilder()
        .queryContext(
            QueryContext.builder()
                        .putAll(QUERY_CONTEXT_DEFAULT)
                        .put(QueryContextParameters.TARGET_PARTITIONS_PER_WORKER, 4)
                        .toMap()
        )
        .sql(
            """
                SELECT dim1, COUNT(*) OVER (PARTITION BY dim1) AS c
                FROM foo
                GROUP BY dim1
                ORDER BY dim1
                """
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", 1L},
                new Object[]{"1", 1L},
                new Object[]{"10.1", 1L},
                new Object[]{"2", 1L},
                new Object[]{"abc", 1L},
                new Object[]{"def", 1L}
            )
        )
        .run();
  }
}
