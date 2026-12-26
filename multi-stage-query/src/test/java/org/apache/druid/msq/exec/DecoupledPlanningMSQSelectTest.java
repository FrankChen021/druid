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

package org.apache.druid.msq.exec;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.msq.indexing.LegacyMSQSpec;
import org.apache.druid.msq.indexing.MSQTuningConfig;
import org.apache.druid.msq.indexing.destination.DurableStorageMSQDestination;
import org.apache.druid.msq.indexing.destination.TaskReportMSQDestination;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.RestrictedDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.server.lookup.cache.LookupLoadingSpec;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.planner.ColumnMapping;
import org.apache.druid.sql.calcite.planner.ColumnMappings;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

public class DecoupledPlanningMSQSelectTest extends MSQSelectTest
{
  @Override
  protected PlannerConfig plannerConfig()
  {
    return PLANNER_CONFIG_DECOUPLED;
  }

  @Override
  @MethodSource("data")
  @ParameterizedTest(name = "{index}:with context {0}")
  public void testJoinWithLookup(final String contextName, final Map<String, Object> context)
  {
    testJoinWithFilteredLookup(
        CalciteTests.DATASOURCE1,
        TableDataSource.create(CalciteTests.DATASOURCE1),
        ImmutableList.of(new Object[]{"xabc", 1L}),
        contextName,
        context
    );
  }

  @Override
  @MethodSource("data")
  @ParameterizedTest(name = "{index}:with context {0}")
  public void testJoinRestrictedWithLookup(final String contextName, final Map<String, Object> context)
  {
    final boolean isSuperUser =
        CalciteTests.TEST_SUPERUSER_NAME.equals(QueryContext.of(context).get(QueryContextParameters.USER));

    testJoinWithFilteredLookup(
        CalciteTests.RESTRICTED_DATASOURCE,
        RestrictedDataSource.create(
            TableDataSource.create(CalciteTests.RESTRICTED_DATASOURCE),
            isSuperUser ? CalciteTests.POLICY_NO_RESTRICTION_SUPERUSER : CalciteTests.POLICY_RESTRICTION
        ),
        isSuperUser ? ImmutableList.of(new Object[]{"xabc", 1L}) : ImmutableList.of(),
        contextName,
        context
    );
  }

  /**
   * The decoupled planner filters the lookup in a subquery, the default planner filters the result of the join.
   */
  private void testJoinWithFilteredLookup(
      final String table,
      final DataSource left,
      final List<Object[]> expectedResults,
      final String contextName,
      final Map<String, Object> context
  )
  {
    final ScanQuery lookupQuery =
        newScanQueryBuilder()
            .dataSource(new LookupDataSource("lookyloo"))
            .intervals(querySegmentSpec(Filtration.eternity()))
            .filters(not(equality("v", "xa", ColumnType.STRING)))
            .columns("k", "v")
            .columnTypes(ColumnType.STRING, ColumnType.STRING)
            .context(context)
            .build();
    final GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource(
                        join(
                            left,
                            new QueryDataSource(lookupQuery),
                            "j0.",
                            equalsCondition(
                                DruidExpression.ofColumn(ColumnType.STRING, "dim2"),
                                DruidExpression.ofColumn(ColumnType.STRING, "j0.k")
                            ),
                            JoinType.INNER
                        )
                    )
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setDimensions(dimensions(new DefaultDimensionSpec("j0.v", "d0")))
                    .setAggregatorSpecs(aggregators(new CountAggregatorFactory("a0")))
                    .setContext(context)
                    .build();

    testSelectQuery()
        .setSql(
            StringUtils.format(
                """
                    SELECT
                      lookyloo.v,
                      COUNT(*) AS cnt
                    FROM %s AS t
                    LEFT JOIN lookup.lookyloo ON t.dim2 = lookyloo.k
                    WHERE lookyloo.v <> 'xa'
                    GROUP BY lookyloo.v""",
                table
            )
        )
        .setQueryContext(context)
        .setExpectedMSQSpec(
            LegacyMSQSpec.builder()
                         .query(query)
                         .columnMappings(
                             new ColumnMappings(
                                 ImmutableList.of(
                                     new ColumnMapping("d0", "v"),
                                     new ColumnMapping("a0", "cnt")
                                 )
                             )
                         )
                         .tuningConfig(MSQTuningConfig.defaultConfig())
                         .destination(
                             isDurableStorageDestination(contextName, context)
                             ? DurableStorageMSQDestination.INSTANCE
                             : TaskReportMSQDestination.INSTANCE
                         )
                         .build()
        )
        .setExpectedRowSignature(
            RowSignature.builder()
                        .add("v", ColumnType.STRING)
                        .add("cnt", ColumnType.LONG)
                        .build()
        )
        .setExpectedResultRows(expectedResults)
        .setExpectedLookupLoadingSpec(LookupLoadingSpec.loadOnly(ImmutableSet.of("lookyloo")))
        .verifyResults();
  }
}
