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

import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.sql.calcite.CalciteQueryTest;
import org.apache.druid.sql.calcite.NotYetSupported;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.QueryTestBuilder;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

@SqlTestFrameworkConfig.ComponentSupplier(DartComponentSupplier.class)
public class DecoupledDartCalciteQueryTest extends CalciteQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED_DART);

  @RegisterExtension
  DecoupledDartExtension decoupledExtension = new DecoupledDartExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  @Override
  protected void msqIncompatible()
  {
    Assumptions.assumeFalse(true, "Case marked as msqIncompatible; not trying dart right now");
  }

  @ValueSource(strings = {
      "GROUPING SETS ((dim2, m1), (dim2))",
      "ROLLUP (dim2, m1)",
      "CUBE (dim2, m1)"
  })
  @ParameterizedTest
  public void testGroupingSetsAreRejected(final String groupBy)
  {
    testQueryThrows(
        StringUtils.format(
            """
                SELECT dim2, m1, COUNT(*)
                FROM foo
                GROUP BY %s""",
            groupBy
        ),
        new DruidExceptionMatcher(DruidException.Persona.USER, DruidException.Category.UNSUPPORTED, "general")
            .expectMessageIs("GROUPING SETS, ROLLUP and CUBE are not supported by engine[msq-dart].")
    );
  }

  /**
   * A single grouping set of all dimensions is the same as a plain {@code GROUP BY}.
   */
  @Test
  public void testGroupingSetsWithoutEffect()
  {
    testBuilder()
        .sql(
            """
                SELECT dim2, m1, COUNT(*)
                FROM foo
                GROUP BY GROUPING SETS ((dim2, m1))"""
        )
        .expectedResults(
            List.of(
                new Object[]{null, 2.0f, 1L},
                new Object[]{null, 6.0f, 1L},
                new Object[]{"", 3.0f, 1L},
                new Object[]{"a", 1.0f, 1L},
                new Object[]{"a", 4.0f, 1L},
                new Object[]{"abc", 5.0f, 1L}
            )
        )
        .run();
  }
}
