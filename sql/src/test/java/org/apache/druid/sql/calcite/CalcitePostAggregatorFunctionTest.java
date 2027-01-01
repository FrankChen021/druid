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
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.OperatorFactoryBuilders;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.PlannerStrategy;
import org.apache.druid.query.WindowOperatorQueryBuilder;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.post.ArithmeticPostAggregator;
import org.apache.druid.query.aggregation.post.ConstantPostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.orderby.DefaultLimitSpec;
import org.apache.druid.query.operator.window.WindowFrame;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.sql.DirectStatement;
import org.apache.druid.sql.SqlQueryPlus;
import org.apache.druid.sql.calcite.CalcitePostAggregatorFunctionTest.PostAggregatorFunctionComponentSupplier;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.OperatorConversions;
import org.apache.druid.sql.calcite.expression.PostAggregatorVisitor;
import org.apache.druid.sql.calcite.expression.SqlOperatorConversion;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.PostAggregatorRewriter;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalNode;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.sql.calcite.util.SqlTestFramework;
import org.apache.druid.sql.calcite.util.SqlTestFramework.PlannerFixture;
import org.apache.druid.sql.guice.SqlBindings;
import org.apache.druid.sql.hook.DruidHook;
import org.apache.druid.sql.hook.DruidHookDispatcher;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Tests a function that only exists as a {@link PostAggregator}, so only the query that aggregates can compute it.
 * Many functions for sketches are like that, but their extensions aren't available in this module.
 */
@SqlTestFrameworkConfig.ComponentSupplier(PostAggregatorFunctionComponentSupplier.class)
public class CalcitePostAggregatorFunctionTest extends BaseCalciteQueryTest
{
  private static final Map<String, Object> DECOUPLED_CONTEXT =
      QueryContext.ofMap(QueryContextParameters.PLANNER_STRATEGY, PlannerStrategy.DECOUPLED);

  static class PostAggregatorFunctionComponentSupplier extends SqlTestFramework.StandardComponentSupplier
  {
    public PostAggregatorFunctionComponentSupplier(final TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(
          super.getCoreModule(),
          binder -> SqlBindings.addOperatorConversion(binder, NegateOperatorConversion.class)
      );
    }
  }

  static class NegateOperatorConversion implements SqlOperatorConversion
  {
    private static final SqlFunction SQL_FUNCTION =
        OperatorConversions.operatorBuilder("TEST_NEGATE")
                           .operandTypes(SqlTypeFamily.NUMERIC)
                           .returnTypeNonNull(SqlTypeName.DOUBLE)
                           .functionCategory(SqlFunctionCategory.USER_DEFINED_FUNCTION)
                           .build();

    @Override
    public SqlOperator calciteOperator()
    {
      return SQL_FUNCTION;
    }

    @Override
    public DruidExpression toDruidExpression(
        final PlannerContext plannerContext,
        final RowSignature rowSignature,
        final RexNode rexNode
    )
    {
      return null;
    }

    @Override
    public PostAggregator toPostAggregator(
        final PlannerContext plannerContext,
        final RowSignature rowSignature,
        final RexNode rexNode,
        final PostAggregatorVisitor postAggregatorVisitor
    )
    {
      final RexNode operand = ((RexCall) rexNode).getOperands().get(0);
      final PostAggregator operandPostAggregator =
          OperatorConversions.toPostAggregator(plannerContext, rowSignature, operand, postAggregatorVisitor, false);
      if (operandPostAggregator == null) {
        return null;
      }
      return new ArithmeticPostAggregator(
          postAggregatorVisitor.getOutputNamePrefix() + postAggregatorVisitor.getAndIncrementCounter(),
          "*",
          ImmutableList.of(operandPostAggregator, new ConstantPostAggregator("minusOne", -1))
      );
    }
  }

  @Test
  public void testFilterAboveLimit()
  {
    testDecoupledQuery(
        """
            SELECT
              dim2,
              total
            FROM (
              SELECT
                dim2,
                SUM(cnt) AS total
              FROM foo
              GROUP BY dim2
              ORDER BY dim2
              LIMIT 3
            )
            WHERE TEST_NEGATE(total) < -1""",
        ImmutableList.of(
            new Object[]{null, 2L},
            new Object[]{"a", 2L}
        )
    );
  }

  @Test
  public void testUnnest()
  {
    testDecoupledQuery(
        """
            SELECT
              t.dim2,
              TEST_NEGATE(t.total) AS negative,
              u.x
            FROM (
              SELECT
                dim2,
                SUM(cnt) AS total
              FROM foo
              GROUP BY dim2
            ) t
            CROSS JOIN UNNEST(ARRAY[TEST_NEGATE(t.total), 0]) AS u(x)
            WHERE t.dim2 >= 'a'""",
        ImmutableList.of(
            new Object[]{"a", -2.0, -2.0},
            new Object[]{"a", -2.0, 0.0},
            new Object[]{"abc", -1.0, -1.0},
            new Object[]{"abc", -1.0, 0.0}
        )
    );
  }

  /**
   * The subquery is already sorted, so the window function doesn't need to sort its rows again.
   */
  @Test
  public void testWindowOverSortedSubquery()
  {
    testBuilder()
        .queryContext(DECOUPLED_CONTEXT)
        .skipVectorize(true)
        .sql(
            """
                SELECT
                  dim2,
                  SUM(TEST_NEGATE(total)) OVER (ORDER BY dim2) AS running_sum
                FROM (
                  SELECT
                    dim2,
                    SUM(cnt) AS total
                  FROM foo
                  GROUP BY dim2
                  ORDER BY dim2
                  LIMIT 3
                )"""
        )
        .expectedQuery(
            WindowOperatorQueryBuilder.builder()
                .setDataSource(
                    GroupByQuery.builder()
                                .setDataSource(CalciteTests.DATASOURCE1)
                                .setInterval(querySegmentSpec(Filtration.eternity()))
                                .setGranularity(Granularities.ALL)
                                .setDimensions(new DefaultDimensionSpec("dim2", "d0"))
                                .setAggregatorSpecs(new LongSumAggregatorFactory("a0", "cnt"))
                                .setPostAggregatorSpecs(
                                    new ArithmeticPostAggregator(
                                        "p1",
                                        "*",
                                        ImmutableList.of(
                                            new FieldAccessPostAggregator("p0", "a0"),
                                            new ConstantPostAggregator("minusOne", -1)
                                        )
                                    )
                                )
                                .setLimitSpec(DefaultLimitSpec.builder().orderBy("d0").limit(3).build())
                                .build()
                )
                .setSignature(
                    RowSignature.builder()
                                .add("d0", ColumnType.STRING)
                                .add("w0", ColumnType.DOUBLE)
                                .build()
                )
                .setOperators(
                    OperatorFactoryBuilders.naivePartitionOperator(),
                    OperatorFactoryBuilders.windowOperators(
                        OperatorFactoryBuilders.framedAggregateProcessor(
                            WindowFrame.forOrderBy("d0"),
                            new DoubleSumAggregatorFactory("w0", "p1")
                        )
                    )
                )
                .build()
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{null, -2.0},
                new Object[]{"", -3.0},
                new Object[]{"a", -5.0}
            )
        )
        .run();
  }

  /**
   * Dart runs each node of the plan as a stage of its own.
   * So the projection directly above the aggregation only has the function, and the next one computes the expression.
   */
  @Test
  public void testRewriteForStages() throws IOException
  {
    final SqlQueryPlus query =
        SqlQueryPlus.builder(
                        """
                            SELECT
                              dim2,
                              TEST_NEGATE(SUM(cnt)) + 1
                            FROM foo
                            GROUP BY dim2
                            HAVING TEST_NEGATE(SUM(cnt)) < -1"""
                    )
                    .queryContext(QueryContext.of(DECOUPLED_CONTEXT))
                    .auth(CalciteTests.REGULAR_USER_AUTH_RESULT)
                    .build();
    final PlannerFixture plannerFixture = queryFramework().plannerFixture(PLANNER_CONFIG_DEFAULT, new AuthConfig());
    final DruidHookDispatcher hookDispatcher = plannerFixture.plannerFactory().getHookDispatcher();
    final List<String> plans = new ArrayList<>();

    try (
        Closeable ignored = hookDispatcher.withHook(
            DruidHook.DRUID_PLAN,
            (key, plan) -> plans.add(explainRewriteForStages(plan))
        );
        DirectStatement statement = plannerFixture.statementFactory().directStatement(query)
    ) {
      statement.plan();
    }

    Assertions.assertEquals(
        ImmutableList.of(
            """
                DruidProject(dim2=[$0], EXPR$1=[+($2, 1)], druid=[logical])
                  DruidFilter(condition=[<($2, -1.0E0)])
                    DruidProject(dim2=[$0], $f1=[$1], $f2=[TEST_NEGATE($1)], druid=[logical])
                      DruidAggregate(group=[{2}], agg#0=[SUM($4)], druid=[logical])
                        DruidTableScan(table=[[druid, foo]], druid=[logical])
                """
        ),
        plans
    );
  }

  private static String explainRewriteForStages(final RelNode plan)
  {
    final PlannerContext plannerContext = plan.getCluster().getPlanner().getContext().unwrap(PlannerContext.class);
    return RelOptUtil.toString(PostAggregatorRewriter.rewriteForStages(plannerContext, (DruidLogicalNode) plan));
  }

  private void testDecoupledQuery(final String sql, final List<Object[]> expectedResults)
  {
    testBuilder()
        .queryContext(DECOUPLED_CONTEXT)
        .skipVectorize(true)
        .sql(sql)
        .expectedResults(expectedResults)
        .run();
  }
}
