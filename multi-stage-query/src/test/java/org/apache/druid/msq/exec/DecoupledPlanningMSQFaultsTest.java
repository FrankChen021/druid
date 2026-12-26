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
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.msq.indexing.LegacyMSQSpec;
import org.apache.druid.msq.indexing.MSQTuningConfig;
import org.apache.druid.msq.indexing.destination.TaskReportMSQDestination;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.groupby.GroupByQuery;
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
import org.junit.jupiter.api.Test;

public class DecoupledPlanningMSQFaultsTest extends MSQFaultsTest
{
  @Override
  protected PlannerConfig plannerConfig()
  {
    return PLANNER_CONFIG_DECOUPLED;
  }

  /**
   * The decoupled planner supports UNION ALL of any queries.
   */
  @Override
  @Test
  public void testTopLevelUnionAllWithJoins()
  {
    final GroupByQuery joinQuery =
        GroupByQuery.builder()
                    .setDataSource(
                        join(
                            new TableDataSource(CalciteTests.DATASOURCE1),
                            new LookupDataSource("lookyloo"),
                            "j0.",
                            equalsCondition(
                                DruidExpression.ofColumn(ColumnType.STRING, "dim1"),
                                DruidExpression.ofColumn(ColumnType.STRING, "j0.k")
                            ),
                            JoinType.INNER
                        )
                    )
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setAggregatorSpecs(aggregators(new CountAggregatorFactory("a0")))
                    .setContext(DEFAULT_MSQ_CONTEXT)
                    .build();
    final GroupByQuery tableQuery =
        GroupByQuery.builder()
                    .setDataSource(CalciteTests.DATASOURCE1)
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setAggregatorSpecs(aggregators(new LongSumAggregatorFactory("a0", "cnt")))
                    .setContext(DEFAULT_MSQ_CONTEXT)
                    .build();

    testSelectQuery()
        .setSql(
            """
                SELECT COUNT(*) AS cnt
                FROM foo
                INNER JOIN lookup.lookyloo ON foo.dim1 = lookyloo.k
                UNION ALL
                SELECT SUM(cnt)
                FROM foo"""
        )
        .setExpectedMSQSpec(
            LegacyMSQSpec.builder()
                         .query(
                             newScanQueryBuilder()
                                 .dataSource(
                                     new UnionDataSource(
                                         ImmutableList.of(new QueryDataSource(joinQuery), new QueryDataSource(tableQuery))
                                     )
                                 )
                                 .intervals(querySegmentSpec(Filtration.eternity()))
                                 .columns("a0")
                                 .columnTypes(ColumnType.LONG)
                                 .context(DEFAULT_MSQ_CONTEXT)
                                 .build()
                         )
                         .columnMappings(new ColumnMappings(ImmutableList.of(new ColumnMapping("a0", "cnt"))))
                         .tuningConfig(MSQTuningConfig.defaultConfig())
                         .destination(TaskReportMSQDestination.INSTANCE)
                         .build()
        )
        .setExpectedRowSignature(RowSignature.builder().add("cnt", ColumnType.LONG).build())
        .setExpectedResultRows(ImmutableList.of(new Object[]{1L}, new Object[]{6L}))
        .setExpectedLookupLoadingSpec(LookupLoadingSpec.loadOnly(ImmutableSet.of("lookyloo")))
        .verifyResults();
  }
}
