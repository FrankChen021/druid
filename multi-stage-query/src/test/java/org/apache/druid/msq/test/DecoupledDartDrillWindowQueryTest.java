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
import org.apache.druid.msq.test.DecoupledDartDrillWindowQueryTest.DartDrillComponentSupplier;
import org.apache.druid.sql.calcite.DrillWindowQueryTest;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Runs {@link DrillWindowQueryTest} with Dart and the decoupled planner.
 */
@SqlTestFrameworkConfig.ComponentSupplier(DartDrillComponentSupplier.class)
public class DecoupledDartDrillWindowQueryTest extends DrillWindowQueryTest
{
  public static class DartDrillComponentSupplier extends AbstractDartComponentSupplier
  {
    public DartDrillComponentSupplier(TempDirProducer tempDirProducer)
    {
      super(new DrillComponentSupplier(tempDirProducer));
    }
  }

  @RegisterExtension
  NotYetSupportedProcessor decoupledDartNotYetSupportedProcessor =
      new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED_DART);

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  /**
   * The first number counts the rows in the order in which GROUP BY returns them, which SQL doesn't define.
   * The decoupled planner groups by the same columns in another order, so it returns other numbers than the base test.
   */
  @Override
  @Test
  public void test_empty_and_non_empty_over_wikipedia_query_1()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  countryName, cityName, channel, added,
                  ROW_NUMBER() OVER () AS c1,
                  ROW_NUMBER() OVER (PARTITION BY countryName, cityName) AS c2,
                  ROW_NUMBER() OVER (PARTITION BY cityName, channel ORDER BY channel) AS c3
                FROM wikipedia
                WHERE countryName IN ('Guatemala', 'Austria')
                GROUP BY countryName, cityName, channel, added"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"Austria", null, "#de.wikipedia", 0L, 1L, 1L, 1L},
                new Object[]{"Austria", null, "#de.wikipedia", 14L, 2L, 2L, 2L},
                new Object[]{"Austria", null, "#de.wikipedia", 94L, 3L, 3L, 3L},
                new Object[]{"Austria", null, "#de.wikipedia", 272L, 4L, 4L, 4L},
                new Object[]{"Austria", null, "#de.wikipedia", 4685L, 5L, 5L, 5L},
                new Object[]{"Austria", null, "#de.wikipedia", 6979L, 6L, 6L, 6L},
                new Object[]{"Guatemala", null, "#es.wikipedia", 0L, 10L, 1L, 1L},
                new Object[]{"Guatemala", "El Salvador", "#es.wikipedia", 1L, 11L, 1L, 1L},
                new Object[]{"Guatemala", "Guatemala City", "#es.wikipedia", 173L, 12L, 1L, 1L},
                new Object[]{"Austria", "Horsching", "#de.wikipedia", 0L, 7L, 1L, 1L},
                new Object[]{"Austria", "Vienna", "#de.wikipedia", 0L, 8L, 1L, 1L},
                new Object[]{"Austria", "Vienna", "#de.wikipedia", 72L, 9L, 2L, 2L},
                new Object[]{"Austria", "Vienna", "#es.wikipedia", 0L, 13L, 3L, 1L},
                new Object[]{"Austria", "Vienna", "#tr.wikipedia", 93L, 14L, 4L, 1L}
            )
        )
        .run();
  }
}
