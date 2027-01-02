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

import org.apache.druid.error.DruidException;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.sql.calcite.CalciteNativeExternalTableTest.NativeEngineComponentSupplier;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Tests that both planners reject queries on external tables if the native engine should run them.
 */
@SqlTestFrameworkConfig.ComponentSupplier(NativeEngineComponentSupplier.class)
public class CalciteNativeExternalTableTest extends BaseCalciteQueryTest
{
  /**
   * Has the table functions for external data like {@link CalciteIngestionDmlTest.IngestionDmlComponentSupplier}, but the native engine.
   */
  static class NativeEngineComponentSupplier extends CalciteIngestionDmlTest.IngestionDmlComponentSupplier
  {
    public NativeEngineComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public Class<? extends SqlEngine> getSqlEngineClass()
    {
      return NativeSqlEngine.class;
    }
  }

  @ParameterizedTest
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testExternalTableIsRejected(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final QueryTestBuilder testBuilder =
        testBuilder()
            .plannerConfig(PlannerConfig.builder().nativeQuerySqlPlanningMode(plannerStrategy).build())
            .authResult(CalciteTests.SUPER_USER_AUTH_RESULT)
            .sql(
                """
                    SELECT x
                    FROM TABLE(EXTERN(
                      '{"type":"inline","data":"a,1"}',
                      '{"type":"csv","columns":["x","y"]}',
                      '[{"name":"x","type":"string"},{"name":"y","type":"long"}]'
                    ))"""
            );

    final DruidException e = Assertions.assertThrows(DruidException.class, testBuilder::run);
    Assertions.assertEquals(
        "Query could not be planned. A possible reason is [Cannot use [EXTERN] with SQL engine [native].]",
        e.getMessage()
    );
  }
}
