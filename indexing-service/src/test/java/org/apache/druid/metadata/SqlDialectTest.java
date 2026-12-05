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

package org.apache.druid.metadata;

import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

public class SqlDialectTest
{
  /**
   * Every configured metadata database supports equality and IN, while an unknown one ({@link SqlDialect#NONE})
   * declines even equality rather than risking an unsafe predicate.
   * Values are bound as SQL parameters, so a single value is enough: the value never changes support or the SQL.
   */
  @ParameterizedTest(name = "{0}: supported={1}")
  @MethodSource("dialectSupport")
  public void testEqualityAndInCapabilities(
      final SqlDialect dialect,
      final boolean expectedSupported
  )
  {
    final String value = "task-1";
    Assertions.assertEquals(expectedSupported, dialect.supports(new SelectorDimFilter("id", value, null)));
    Assertions.assertEquals(
        expectedSupported,
        dialect.supports(new EqualityFilter("id", ColumnType.STRING, value, null))
    );
    Assertions.assertEquals(
        expectedSupported,
        dialect.supports(new InDimFilter("id", List.of(value, "other"), null))
    );
    if (expectedSupported) {
      Assertions.assertEquals(
          " AND id = :task_filter_0_0 ",
          new SqlPredicateBuilder(
              null,
              List.of(new SelectorDimFilter("id", value, null)),
              dialect
          ).getSql()
      );
    }
  }

  /**
   * Null equality is not eligible for metadata SQL, and is left to the query.
   */
  @ParameterizedTest
  @EnumSource(SqlDialect.class)
  public void testNullEqualityIsDeclined(final SqlDialect dialect)
  {
    Assertions.assertFalse(dialect.supports(new SelectorDimFilter("id", null, null)));
  }

  /**
   * An OR becomes one IN on a single column, so an OR across columns is declined: it would drop rows that match only
   * the other column.
   */
  @Test
  public void testOrAcrossColumnsIsDeclined()
  {
    Assertions.assertTrue(SqlDialect.DERBY.supports(
        new OrDimFilter(new SelectorDimFilter("id", "task-1", null), new SelectorDimFilter("id", "task-2", null))
    ));
    Assertions.assertFalse(SqlDialect.DERBY.supports(
        new OrDimFilter(new SelectorDimFilter("type", "noop", null), new SelectorDimFilter("datasource", "ds", null))
    ));
  }

  private static Stream<Arguments> dialectSupport()
  {
    return Stream.of(
        Arguments.of(SqlDialect.NONE, false),
        Arguments.of(SqlDialect.DERBY, true),
        Arguments.of(SqlDialect.MYSQL, true),
        Arguments.of(SqlDialect.POSTGRESQL, true),
        Arguments.of(SqlDialect.SQL_SERVER, true)
    );
  }
}
