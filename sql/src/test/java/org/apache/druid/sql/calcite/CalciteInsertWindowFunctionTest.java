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
import com.google.inject.Inject;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.NaivePartitioningOperatorFactory;
import org.apache.druid.query.operator.NaiveSortOperatorFactory;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.operator.window.WindowFrame;
import org.apache.druid.query.operator.window.WindowFramedAggregateProcessor;
import org.apache.druid.query.operator.window.WindowOperatorFactory;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.CalciteInsertWindowFunctionTest.WindowFunctionComponentSupplier;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.junit.jupiter.api.Test;

/**
 * Tests window functions with an engine for ingestion that supports them, like the one for MSQ tasks.
 * Such an engine can only run the operators of the window functions, so another query has to read the data.
 */
@SqlTestFrameworkConfig.ComponentSupplier(WindowFunctionComponentSupplier.class)
public class CalciteInsertWindowFunctionTest extends CalciteIngestionDmlTest
{
  private static final RowSignature RUNNING_COUNT_SIGNATURE =
      RowSignature.builder()
                  .add("dim1", ColumnType.STRING)
                  .add("running_count", ColumnType.LONG)
                  .build();

  static class WindowFunctionComponentSupplier extends IngestionDmlComponentSupplier
  {
    public WindowFunctionComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public Class<? extends SqlEngine> getSqlEngineClass()
    {
      return WindowFunctionTestSqlEngine.class;
    }
  }

  static class WindowFunctionTestSqlEngine extends IngestionTestSqlEngine
  {
    @Inject
    WindowFunctionTestSqlEngine()
    {
    }

    @Override
    public boolean featureAvailable(final EngineFeature feature)
    {
      return feature == EngineFeature.WINDOW_FUNCTIONS
             || feature == EngineFeature.WINDOW_LEAF_OPERATOR
             || super.featureAvailable(feature);
    }
  }

  /**
   * A subquery has to compute the constant.
   */
  @Test
  public void testInsertWindowFunctionOfConstant()
  {
    testIngestionQuery()
        .sql(
            """
                INSERT INTO dst
                SELECT
                  dim1,
                  SUM(1) OVER (ORDER BY m1) AS running_count
                FROM foo
                PARTITIONED BY ALL TIME"""
        )
        .expectTarget("dst", RUNNING_COUNT_SIGNATURE)
        .expectResources(dataSourceRead("foo"), dataSourceRead("dst"), dataSourceWrite("dst"))
        .expectQuery(
            makeRunningCountQuery(
                newScanQueryBuilder()
                    .dataSource("foo")
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("dim1", "m1")
                    .columnTypes(ColumnType.STRING, ColumnType.FLOAT)
                    .context(PARTITIONED_BY_ALL_TIME_QUERY_CONTEXT)
                    .build()
            )
        )
        .verify();
  }

  /**
   * The subquery that computes the constant doesn't keep the order of its input, so the window function has to sort again.
   */
  @Test
  public void testInsertWindowFunctionOfConstantAboveSortedSubquery()
  {
    testIngestionQuery()
        .sql(
            """
                INSERT INTO dst
                SELECT
                  dim1,
                  SUM(1) OVER (ORDER BY m1) AS running_count
                FROM (
                  SELECT
                    dim1,
                    m1
                  FROM foo
                  ORDER BY m1
                  LIMIT 5
                )
                PARTITIONED BY ALL TIME"""
        )
        .expectTarget("dst", RUNNING_COUNT_SIGNATURE)
        .expectResources(dataSourceRead("foo"), dataSourceRead("dst"), dataSourceWrite("dst"))
        .expectQuery(
            makeRunningCountQuery(
                newScanQueryBuilder()
                    .dataSource("foo")
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("dim1", "m1")
                    .columnTypes(ColumnType.STRING, ColumnType.FLOAT)
                    .orderBy(ImmutableList.of(OrderBy.ascending("m1")))
                    .limit(5)
                    .context(PARTITIONED_BY_ALL_TIME_QUERY_CONTEXT)
                    .build()
            )
        )
        .verify();
  }

  private WindowOperatorQuery makeRunningCountQuery(final ScanQuery source)
  {
    final ScanQuery scanWithConstant =
        newScanQueryBuilder()
            .dataSource(new QueryDataSource(source))
            .intervals(querySegmentSpec(Filtration.eternity()))
            .virtualColumns(expressionVirtualColumn("v0", "1", ColumnType.LONG))
            .columns("dim1", "m1", "v0")
            .columnTypes(ColumnType.STRING, ColumnType.FLOAT, ColumnType.LONG)
            .context(PARTITIONED_BY_ALL_TIME_QUERY_CONTEXT)
            .build();

    return new WindowOperatorQuery(
        new QueryDataSource(scanWithConstant),
        new LegacySegmentSpec(Intervals.ETERNITY),
        PARTITIONED_BY_ALL_TIME_QUERY_CONTEXT,
        RowSignature.builder().add("dim1", ColumnType.STRING).add("w0", ColumnType.LONG).build(),
        ImmutableList.of(
            new NaiveSortOperatorFactory(ImmutableList.of(ColumnWithDirection.ascending("m1"))),
            new NaivePartitioningOperatorFactory(ImmutableList.of()),
            new WindowOperatorFactory(
                new WindowFramedAggregateProcessor(
                    WindowFrame.forOrderBy("m1"),
                    new AggregatorFactory[]{new LongSumAggregatorFactory("w0", "v0")}
                )
            )
        ),
        ImmutableList.of()
    );
  }
}
