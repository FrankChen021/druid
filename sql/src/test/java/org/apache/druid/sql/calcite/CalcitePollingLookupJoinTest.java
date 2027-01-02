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
import com.google.common.collect.ImmutableMap;
import com.google.inject.Binder;
import com.google.inject.multibindings.MapBinder;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.extraction.MapLookupExtractor;
import org.apache.druid.query.lookup.LookupExtractor;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.sql.calcite.util.SqlTestFramework.StandardComponentSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Joins a lookup that can only return the value of a key, but not all its entries.
 * Lookups of the type {@code pollingLookup} are like this.
 * These tests fail if a query reads the lookup like a table, which would also be slow for a large lookup.
 * <p>
 * Another lookup has a map that throws an exception if it is asked for the key {@code null}.
 * Lookups of the type {@code kafka} are like this.
 */
@SqlTestFrameworkConfig.ComponentSupplier(CalcitePollingLookupJoinTest.PollingLookupComponentSupplier.class)
public class CalcitePollingLookupJoinTest extends BaseCalciteQueryTest
{
  /**
   * Adds the lookups {@code polling} and {@code kafka}.
   */
  public static class PollingLookupComponentSupplier extends StandardComponentSupplier
  {
    public PollingLookupComponentSupplier(final TempDirProducer tempDirProducer)
    {
      super(tempDirProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(super.getCoreModule(), new PollingLookupModule());
    }
  }

  private static class PollingLookupModule implements DruidModule
  {
    @Override
    public void configure(final Binder binder)
    {
      final Map<String, String> entries = ImmutableMap.of("a", "xa", "abc", "xabc", "6", "x6");
      final MapBinder<String, LookupExtractor> lookups =
          MapBinder.newMapBinder(binder, String.class, LookupExtractor.class);
      lookups.addBinding("polling")
             .toInstance(new PollingLookupExtractor(new MapLookupExtractor(entries, false)));
      lookups.addBinding("kafka")
             .toInstance(new MapLookupExtractor(new ConcurrentHashMap<>(entries), false));
    }
  }

  private static class PollingLookupExtractor extends LookupExtractor
  {
    private final LookupExtractor delegate;

    private PollingLookupExtractor(final LookupExtractor delegate)
    {
      this.delegate = delegate;
    }

    @Nullable
    @Override
    public String apply(@Nullable final String key)
    {
      return delegate.apply(key);
    }

    @Override
    protected List<String> unapply(@Nullable final String value)
    {
      return ImmutableList.copyOf(delegate.unapplyAll(Collections.singleton(value)));
    }

    @Override
    public boolean supportsAsMap()
    {
      return false;
    }

    @Override
    public Map<String, String> asMap()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] getCacheKey()
    {
      return delegate.getCacheKey();
    }
  }

  @ParameterizedTest
  @EnumSource
  public void testInnerJoin(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                JOIN lookup.polling l ON t.dim1 = l.k"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", "xabc"}))
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testInnerJoinWithKafkaLookup(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                JOIN lookup.kafka l ON t.dim2 = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa"},
                new Object[]{"1", "xa"},
                new Object[]{"def", "xabc"}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testLeftJoin(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                LEFT JOIN lookup.polling l ON t.dim1 = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", null},
                new Object[]{"10.1", null},
                new Object[]{"2", null},
                new Object[]{"1", null},
                new Object[]{"def", null},
                new Object[]{"abc", "xabc"}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testJoinWithOtherColumnOrder(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT l.x, l.y
                FROM foo t
                JOIN (SELECT v AS x, k AS y FROM lookup.polling) l ON t.dim1 = l.y"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"xabc", "abc"}))
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testJoinTwice(final PlannerStrategy plannerStrategy)
  {
    cannotVectorize();

    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT l1.v, COUNT(l2.k)
                FROM foo t
                LEFT JOIN lookup.polling l1 ON t.dim2 = l1.k
                LEFT JOIN lookup.polling l2 ON t.dim1 = l2.k
                GROUP BY l1.v"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, 1L},
                new Object[]{"xa", 0L},
                new Object[]{"xabc", 0L}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testLeftJoinWithConditionThatIsNeverTrue(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim2, l.v
                FROM foo t
                LEFT JOIN lookup.polling l ON t.dim2 = l.k AND 1 = 0
                WHERE t.dim2 = 'abc'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", null}))
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testInnerJoinWithFilterOnValue(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                JOIN lookup.polling l ON t.dim2 = l.k
                WHERE l.v <> 'xabc'"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "xa"},
                new Object[]{"1", "xa"}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testLeftJoinWithFilterOnKeyAndValue(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                LEFT JOIN lookup.polling l ON t.dim2 = l.k
                WHERE l.v IS NOT NULL AND l.k <> 'a'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"def", "xabc"}))
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testLeftJoinWithExpression(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.u
                FROM foo t
                LEFT JOIN (SELECT k, UPPER(v) AS u FROM lookup.polling) l ON t.dim1 = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", null},
                new Object[]{"10.1", null},
                new Object[]{"2", null},
                new Object[]{"1", null},
                new Object[]{"def", null},
                new Object[]{"abc", "XABC"}
            )
        )
        .run();
  }

  @Test
  public void testLeftJoinWithExpressionThatIsNeverNull()
  {
    // This only runs with the decoupled planner. The default planner returns "other" for rows without a match.
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, PlannerStrategy.DECOUPLED))
        .sql(
            """
                SELECT t.dim1, l.u, l.c
                FROM foo t
                LEFT JOIN (SELECT k, CASE WHEN v = 'xa' THEN 'first' ELSE 'other' END AS u, 1 AS c FROM lookup.polling) l
                ON t.dim2 = l.k"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "first", 1},
                new Object[]{"10.1", null, null},
                new Object[]{"2", null, null},
                new Object[]{"1", "first", 1},
                new Object[]{"def", "other", 1},
                new Object[]{"abc", null, null}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testFilterComparesValueWithLeftColumn(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.v
                FROM foo t
                JOIN lookup.polling l ON t.dim2 = l.k
                WHERE l.v = 'xa' || t.dim1"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"", "xa"}))
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testFilterComparesExpressionWithLeftColumn(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l.u
                FROM foo t
                JOIN (SELECT k, SUBSTRING(v, 2) AS u FROM lookup.polling) l ON t.dim2 = l.k
                WHERE l.u = t.dim2 AND t.dim1 <> l.u AND l.k <> '6'"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"", "a"},
                new Object[]{"1", "a"},
                new Object[]{"def", "abc"}
            )
        )
        .run();
  }

  @ParameterizedTest
  @EnumSource
  public void testFilterOnValueBelowOtherJoins(final PlannerStrategy plannerStrategy)
  {
    testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, plannerStrategy))
        .sql(
            """
                SELECT t.dim1, l1.v, l2.v, n.m1
                FROM foo t
                JOIN lookup.polling l1 ON t.dim1 = l1.k
                JOIN lookup.lookyloo l2 ON t.dim1 = l2.k
                JOIN numfoo n ON t.dim1 = n.dim1
                WHERE l1.v <> 'xa'"""
        )
        .expectedResults(ImmutableList.of(new Object[]{"abc", "xabc", "xabc", 6.0f}))
        .run();
  }
}
