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

package org.apache.druid.sql.calcite.rule.logical;

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.QueryContext;
import org.apache.druid.sql.calcite.expression.builtin.MultiValueStringOperatorConversions;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.QueryMaker;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.util.List;

public class JoinLeftInputPullUpProgramTest
{
  private static final RelDataType TABLE_TYPE = DruidTypeSystem.TYPE_FACTORY.builder()
                                                                            .add("s", SqlTypeName.VARCHAR)
                                                                            .add("l", SqlTypeName.BIGINT)
                                                                            .build();

  private static final RelDataType TIME_TABLE_TYPE = DruidTypeSystem.TYPE_FACTORY.builder()
                                                                                 .add("s", SqlTypeName.VARCHAR)
                                                                                 .add("__time", SqlTypeName.BIGINT)
                                                                                 .build();

  private PlannerContext plannerContext;
  private RelOptCluster cluster;
  private RelBuilder builder;

  @BeforeEach
  public void setUp()
  {
    plannerContext = Mockito.mock(PlannerContext.class);
    Mockito.when(plannerContext.queryContext()).thenReturn(QueryContext.empty());
    Mockito.when(plannerContext.getJoinAlgorithm()).thenReturn(JoinAlgorithm.BROADCAST);
    final SqlEngine engine = Mockito.mock(SqlEngine.class);
    Mockito.when(engine.name()).thenReturn(NativeSqlEngine.NAME);
    Mockito.when(plannerContext.getEngine()).thenReturn(engine);
    cluster = RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), new RexBuilder(DruidTypeSystem.TYPE_FACTORY));
    builder = RelFactories.LOGICAL_BUILDER.create(cluster, null);
  }

  @Test
  public void test_filterAndExpressionOnBothTables()
  {
    scan("a").filter(isPositive("l")).project(upper("s"), builder.field("l"));
    scan("b").filter(isPositive("l")).project(upper("s"));
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalProject($f0=[UPPER($0)], l=[$1], $f00=[$2])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=(UPPER($0), $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalProject($f0=[UPPER($0)])
                    LogicalFilter(condition=[>($1, 0)])
                      LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_severalJoins()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.project(upper("s"), builder.field(3)).filter(isPositive("l"));
    scan("c");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalProject($f0=[UPPER($0)], l=[$3], s=[$4], l0=[$5])
              LogicalFilter(condition=[AND(>($1, 0), >($3, 0))])
                LogicalJoin(condition=[=(UPPER($0), $4)], joinType=[inner])
                  LogicalJoin(condition=[=($0, $2)], joinType=[left])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
                  LogicalTableScan(table=[[c]])
            """
    );
  }

  @Test
  public void test_nullConstant()
  {
    scan("a").project(builder.literal(null), builder.field("l"));
    scan("b");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalProject($f0=[null:NULL], l=[$1], s=[$2], l0=[$3])
              LogicalJoin(condition=[false], joinType=[inner])
                LogicalTableScan(table=[[a]])
                LogicalTableScan(table=[[b]])
            """
    );
  }

  /**
   * Above the join, the filter would compare the constant with a number. Calcite doesn't allow that.
   */
  @Test
  public void test_filterOnNullConstant()
  {
    scan("a").project(builder.field("s"), builder.alias(builder.literal(null), "n"), builder.field("l"));
    filterWithoutSimplification(builder.and(isPositive("n"), isPositive("l")));
    scan("b");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalProject(s=[$0], n=[null:NULL], l=[$1], s0=[$2], l0=[$3])
              LogicalFilter(condition=[false])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
            """
    );
  }

  /**
   * A row with several values can only match if the condition reads a column.
   */
  @Test
  public void test_multiValueFilterInJoinCondition()
  {
    scan("a").filter(isPositive("l")).project(filterValues(builder.field("s")));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_multiValueFilterInOutput()
  {
    scan("a").filter(isPositive("l")).project(builder.field("s"), filterValues(builder.field("s")));
    scan("b");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalProject(s=[$0], $f1=[MV_FILTER_ONLY($0, ARRAY('a'))], s0=[$2], l=[$3])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_onlyColumns()
  {
    scan("a").project(builder.field("s"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  /**
   * These joins return rows of the right table that have no match in the left one, and a filter above the join would remove them.
   */
  @ParameterizedTest
  @EnumSource(value = JoinRelType.class, names = {"RIGHT", "FULL"})
  public void test_joinThatKeepsAllRowsOfTheRightTable(final JoinRelType joinType)
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(joinType);
    assertUnchanged();
  }

  /**
   * The left input of the upper join needs a subquery in any case. Moving the filter wouldn't save it.
   */
  @ParameterizedTest
  @EnumSource(value = JoinRelType.class, names = {"RIGHT", "FULL"})
  public void test_joinBelowJoinThatKeepsAllRowsOfTheRightTable(final JoinRelType joinType)
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.project(builder.field(3), builder.field(0));
    scan("c");
    join(joinType);
    assertUnchanged();
  }

  /**
   * The upper join reads the UNNEST with its filter directly, so the lower join is a part of the same datasource.
   */
  @ParameterizedTest
  @EnumSource(value = JoinRelType.class, names = {"RIGHT", "FULL"})
  public void test_joinBelowUnnestBelowJoinThatKeepsAllRowsOfTheRightTable(final JoinRelType joinType)
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.project(builder.field("s"), builder.field(3)).filter(isPositive("l")).project(builder.field("s"));
    unnestFirstField();
    scan("c");
    join(joinType);
    assertUnchanged();
  }

  @Test
  public void test_joinInSubqueryBelowJoinThatKeepsAllRowsOfTheRightTable()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.aggregate(builder.groupKey("s"));
    scan("c");
    join(JoinRelType.FULL);
    assertPlan(
        """
            LogicalJoin(condition=[=($0, $1)], joinType=[full])
              LogicalAggregate(group=[{0}])
                LogicalFilter(condition=[>($1, 0)])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
              LogicalTableScan(table=[[c]])
            """
    );
  }

  /**
   * The upper join would read the lower one directly, and expressions on table a would run before the lower join.
   */
  @ParameterizedTest
  @EnumSource(value = JoinRelType.class, names = {"RIGHT", "FULL"})
  public void test_leftInputIsJoinThatKeepsAllRowsOfTheRightTable(final JoinRelType joinType)
  {
    scan("a");
    scan("b");
    join(joinType);
    builder.project(builder.field(2), builder.field(1));
    scan("c");
    join(JoinRelType.INNER);
    builder.project(upper("s"), builder.field("l"));
    scan("d");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  /**
   * Calcite would replace these filters by an empty table, which has no conversion to a Druid rel.
   */
  @Test
  public void test_contradictingFilters()
  {
    scan("a").filter(isPositive("l"))
             .project(builder.field("l"), builder.field("s"))
             .filter(builder.lessThan(builder.field("l"), builder.literal(0)));
    scan("b");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalProject(l=[$1], s=[$0], s0=[$2], l0=[$3])
              LogicalFilter(condition=[AND(>($1, 0), <($1, 0))])
                LogicalJoin(condition=[=($1, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_filterThatIsAlwaysFalse()
  {
    scan("a");
    filterWithoutSimplification(builder.literal(false));
    scan("b");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalFilter(condition=[false])
              LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                LogicalTableScan(table=[[a]])
                LogicalTableScan(table=[[b]])
            """
    );
  }

  /**
   * The native engine can't sort the rows of table a, so both joins need the subquery that filters it.
   */
  @Test
  public void test_sort()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    scan("c");
    join(JoinRelType.INNER);
    builder.filter(isPositive("l")).project(upper("s"), builder.field("l")).sort(0);
    assertUnchanged();
  }

  @Test
  public void test_sortOnEngineThatCanSortTables()
  {
    Mockito.when(plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME)).thenReturn(true);
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.sort(0);
    assertPlan(
        """
            LogicalSort(sort0=[$0], dir0=[ASC])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_limit()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.limit(0, 10);
    assertPlan(
        """
            LogicalSort(fetch=[10])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
            """
    );
  }

  /**
   * The GROUP BY reads the join, and the sort only reads the groups.
   */
  @Test
  public void test_joinInSubqueryBelowSort()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.aggregate(builder.groupKey("s"), builder.count(false, "c")).sort(1);
    assertPlan(
        """
            LogicalSort(sort0=[$1], dir0=[ASC])
              LogicalAggregate(group=[{0}], c=[COUNT()])
                LogicalFilter(condition=[>($1, 0)])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_sortByTimeOfLeftTable()
  {
    scan("a", TIME_TABLE_TYPE).filter(isPositive("__time"));
    scan("b");
    join(JoinRelType.INNER);
    builder.project(builder.field("l"), builder.field("__time")).sort(1);
    assertPlan(
        """
            LogicalSort(sort0=[$1], dir0=[ASC])
              LogicalProject(l=[$3], __time=[$1])
                LogicalFilter(condition=[>($1, 0)])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_sortByTimeOfUnion()
  {
    scan("a", TIME_TABLE_TYPE);
    scan("b", TIME_TABLE_TYPE);
    builder.union(true).filter(isPositive("__time"));
    scan("c");
    join(JoinRelType.INNER);
    builder.sort(1);
    assertPlan(
        """
            LogicalSort(sort0=[$1], dir0=[ASC])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalUnion(all=[true])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
                  LogicalTableScan(table=[[c]])
            """
    );
  }

  @Test
  public void test_sortByTimeOfRightTable()
  {
    scan("a").filter(isPositive("l"));
    scan("b", TIME_TABLE_TYPE);
    join(JoinRelType.INNER);
    builder.sort(builder.field("__time"));
    assertUnchanged();
  }

  @Test
  public void test_sortByTimeAndOtherColumn()
  {
    scan("a", TIME_TABLE_TYPE).filter(isPositive("__time"));
    scan("b");
    join(JoinRelType.INNER);
    builder.sort(1, 0);
    assertUnchanged();
  }

  @Test
  public void test_sortByExpressionOnTime()
  {
    scan("a", TIME_TABLE_TYPE).filter(isPositive("__time"));
    scan("b");
    join(JoinRelType.INNER);
    builder.project(builder.call(SqlStdOperatorTable.UNARY_MINUS, builder.field("__time"))).sort(0);
    assertUnchanged();
  }

  @Test
  public void test_sortByTimeOfTableBelowUnnest()
  {
    scan("a", TIME_TABLE_TYPE).filter(isPositive("__time"));
    scan("b");
    join(JoinRelType.INNER);
    unnestFirstField();
    builder.sort(1);
    assertPlan(
        """
            LogicalSort(sort0=[$1], dir0=[ASC])
              LogicalUnnest(unnestExpr=[$0])
                LogicalFilter(condition=[>($1, 0)])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_sortByUnnestedColumn()
  {
    scan("a", TIME_TABLE_TYPE).filter(isPositive("__time"));
    scan("b");
    join(JoinRelType.INNER);
    unnestFirstField();
    builder.sort(builder.field("u"));
    assertUnchanged();
  }

  /**
   * If the GROUP BY could read the column s, it would ignore the cast.
   */
  @Test
  public void test_groupByCast()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.INNER);
    builder.aggregate(builder.groupKey("n"));
    assertUnchanged();
  }

  @Test
  public void test_aggregationWithFilterOnCast()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.INNER);
    builder.aggregate(builder.groupKey("s"), builder.count(false, "c").filter(isPositive("n")));
    assertUnchanged();
  }

  @Test
  public void test_filterOnCast()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.filter(builder.or(isPositive("n"), isPositive("l")));
    assertUnchanged();
  }

  /**
   * The string of a number isn't equal to '01'. Without the cast, the number 1 is equal to it.
   */
  @Test
  public void test_filterOnCastToString()
  {
    scan("a").project(builder.field("s"), builder.alias(builder.cast(builder.field("l"), SqlTypeName.VARCHAR), "t"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.filter(builder.or(builder.equals(builder.field("t"), builder.literal("01")), isPositive("l")));
    assertUnchanged();
  }

  /**
   * Together, the two casts return to the type of the column s. Then a query would read the column s without any cast.
   */
  @Test
  public void test_castOfCast()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.INNER);
    builder.project(builder.cast(builder.field("n"), SqlTypeName.VARCHAR));
    assertUnchanged();
  }

  /**
   * MV_FILTER_ONLY also reads the column s without any cast.
   */
  @Test
  public void test_multiValueFilterOnCastOfCast()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.INNER);
    builder.project(
        builder.call(SqlStdOperatorTable.UPPER, filterValues(builder.cast(builder.field("n"), SqlTypeName.VARCHAR)))
    );
    assertUnchanged();
  }

  @Test
  public void test_unnestAboveFilterOnCast()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.filter(builder.or(isPositive("n"), isPositive("l")));
    unnestFirstField();
    assertUnchanged();
  }

  /**
   * The GROUP BY reads the cast through the UNNEST and both joins.
   */
  @Test
  public void test_groupByCastBelowSeveralJoins()
  {
    scan("a").project(builder.field("s"), number("s"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.filter(isPositive("l"));
    scan("c");
    join(JoinRelType.LEFT);
    unnestFirstField();
    builder.filter(isPositive("l0")).project(builder.cast(builder.field("n"), SqlTypeName.VARCHAR));
    builder.aggregate(builder.groupKey(0));
    assertPlan(
        """
            LogicalAggregate(group=[{0}])
              LogicalProject(n=[CAST($1):VARCHAR NOT NULL])
                LogicalFilter(condition=[>($5, 0)])
                  LogicalUnnest(unnestExpr=[$0])
                    LogicalJoin(condition=[=($0, $4)], joinType=[left])
                      LogicalFilter(condition=[>($3, 0)])
                        LogicalProject(s=[$0], n=[CAST($0):BIGINT NOT NULL], s0=[$2], l=[$3])
                          LogicalJoin(condition=[=($0, $2)], joinType=[left])
                            LogicalTableScan(table=[[a]])
                            LogicalTableScan(table=[[b]])
                      LogicalTableScan(table=[[c]])
            """
    );
  }

  /**
   * The join condition and the output don't ignore this cast.
   */
  @Test
  public void test_castInJoinConditionAndOutput()
  {
    scan("a").project(number("s"));
    scan("b").project(builder.field("l"));
    join(JoinRelType.INNER);
    builder.project(builder.field("n"));
    assertPlan(
        """
            LogicalProject(n=[$0])
              LogicalProject(n=[CAST($0):BIGINT NOT NULL], l=[$2])
                LogicalJoin(condition=[=(CAST($0):BIGINT NOT NULL, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalProject(l=[$1])
                    LogicalTableScan(table=[[b]])
            """
    );
  }

  /**
   * Both SQL types are LONG in Druid.
   */
  @Test
  public void test_groupByCastToSameType()
  {
    scan("a").project(builder.field("s"), builder.alias(builder.cast(builder.field("l"), SqlTypeName.INTEGER), "n"));
    scan("b");
    join(JoinRelType.INNER);
    builder.aggregate(builder.groupKey("n"));
    assertPlan(
        """
            LogicalAggregate(group=[{1}])
              LogicalProject(s=[$0], n=[CAST($1):INTEGER NOT NULL], s0=[$2], l=[$3])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_leftInputIsUnnest()
  {
    scan("a");
    unnestFirstField();
    builder.filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  /**
   * The subquery with the LIMIT has the column of the UNNEST, too.
   */
  @Test
  public void test_leftInputIsLimitOverUnnest()
  {
    scan("a");
    unnestFirstField();
    builder.limit(0, 10).filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_leftInputReadsGroupByOverUnnest()
  {
    scan("a");
    unnestFirstField();
    builder.aggregate(builder.groupKey("u"), builder.count(false, "c"));
    scan("b");
    join(JoinRelType.INNER);
    builder.filter(isPositive("l"));
    scan("c");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalFilter(condition=[>($3, 0)])
              LogicalJoin(condition=[=($0, $4)], joinType=[inner])
                LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                  LogicalAggregate(group=[{2}], c=[COUNT()])
                    LogicalUnnest(unnestExpr=[$0])
                      LogicalTableScan(table=[[a]])
                  LogicalTableScan(table=[[b]])
                LogicalTableScan(table=[[c]])
            """
    );
  }

  /**
   * The lower join was a part of the datasource before, so moving the filter doesn't change which columns the UNNEST gets from it.
   */
  @Test
  public void test_unnestAboveInnerJoins()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    scan("c");
    join(JoinRelType.INNER);
    unnestFirstField();
    assertPlan(
        """
            LogicalUnnest(unnestExpr=[$0])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=($0, $4)], joinType=[inner])
                  LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
                  LogicalTableScan(table=[[c]])
            """
    );
  }

  /**
   * The UNNEST must not read the INNER join directly, but the subquery with the INNER join can read table a.
   */
  @Test
  public void test_unnestAboveJoinWithInnerJoinInSubquery()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.project(upper("s"));
    scan("c");
    join(JoinRelType.LEFT);
    scan("d");
    join(JoinRelType.LEFT);
    unnestFirstField();
    assertPlan(
        """
            LogicalUnnest(unnestExpr=[$0])
              LogicalJoin(condition=[=($0, $3)], joinType=[left])
                LogicalJoin(condition=[=($0, $1)], joinType=[left])
                  LogicalProject($f0=[UPPER($0)])
                    LogicalFilter(condition=[>($1, 0)])
                      LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                        LogicalTableScan(table=[[a]])
                        LogicalTableScan(table=[[b]])
                  LogicalTableScan(table=[[c]])
                LogicalTableScan(table=[[d]])
            """
    );
  }

  @Test
  public void test_unnestAboveJoinWithLeftJoinInSubquery()
  {
    scan("a");
    scan("b");
    join(JoinRelType.LEFT);
    builder.filter(isPositive("l"));
    scan("c");
    join(JoinRelType.INNER);
    unnestFirstField();
    assertPlan(
        """
            LogicalUnnest(unnestExpr=[$0])
              LogicalFilter(condition=[>($1, 0)])
                LogicalJoin(condition=[=($0, $4)], joinType=[inner])
                  LogicalJoin(condition=[=($0, $2)], joinType=[left])
                    LogicalTableScan(table=[[a]])
                    LogicalTableScan(table=[[b]])
                  LogicalTableScan(table=[[c]])
            """
    );
  }

  /**
   * An MSQ task runs the UNNEST in the stage of the join that it reads, so this join stays as it is.
   * The subquery has a stage of its own, so its filter can move above its join.
   */
  @Test
  public void test_unnestAboveJoinInMSQTask()
  {
    Mockito.when(plannerContext.getEngine().name()).thenReturn("msq-task");
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.LEFT);
    builder.project(upper("s"));
    scan("c");
    join(JoinRelType.LEFT);
    unnestFirstField();
    assertPlan(
        """
            LogicalUnnest(unnestExpr=[$0])
              LogicalJoin(condition=[=($0, $1)], joinType=[left])
                LogicalProject($f0=[UPPER($0)])
                  LogicalFilter(condition=[>($1, 0)])
                    LogicalJoin(condition=[=($0, $2)], joinType=[left])
                      LogicalTableScan(table=[[a]])
                      LogicalTableScan(table=[[b]])
                LogicalTableScan(table=[[c]])
            """
    );
  }

  @Test
  public void test_sortMergeJoin()
  {
    Mockito.when(plannerContext.getJoinAlgorithm()).thenReturn(JoinAlgorithm.SORT_MERGE);
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_sortMergeHint()
  {
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    builder.hints(RelHint.builder("sort_merge").build());
    assertUnchanged();
  }

  @Test
  public void test_leftInputIsSortMergeJoin()
  {
    scan("a");
    scan("b");
    join(JoinRelType.INNER);
    builder.hints(RelHint.builder("sort_merge").build()).filter(isPositive("l"));
    scan("c");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_dart()
  {
    Mockito.when(plannerContext.getQueryMaker()).thenReturn(
        Mockito.mock(QueryMaker.class, Mockito.withSettings().extraInterfaces(QueryMaker.FromDruidLogical.class))
    );
    scan("a").filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_filterAboveLimit()
  {
    scan("a").limit(0, 10).filter(isPositive("l"));
    scan("b");
    join(JoinRelType.INNER);
    assertPlan(
        """
            LogicalFilter(condition=[>($1, 0)])
              LogicalJoin(condition=[=($0, $2)], joinType=[inner])
                LogicalSort(fetch=[10])
                  LogicalTableScan(table=[[a]])
                LogicalTableScan(table=[[b]])
            """
    );
  }

  @Test
  public void test_expressionAboveLimit()
  {
    scan("a").limit(0, 10).project(upper("s"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_filterAboveAggregate()
  {
    scan("a").aggregate(builder.groupKey("s"), builder.count(false, "c")).filter(isPositive("c"));
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  @Test
  public void test_windowFunction()
  {
    scan("a").project(builder.field("s"), builder.count().over().orderBy(builder.field("l")).toRex());
    scan("b");
    join(JoinRelType.INNER);
    assertUnchanged();
  }

  private RelBuilder scan(final String table)
  {
    return scan(table, TABLE_TYPE);
  }

  private RelBuilder scan(final String table, final RelDataType type)
  {
    return builder.push(
        LogicalTableScan.create(cluster, RelOptTableImpl.create(null, type, List.of(table), null), List.of())
    );
  }

  /**
   * Adds a filter to the rel on the stack that {@link RelBuilder#filter} would replace by an empty table.
   */
  private void filterWithoutSimplification(final RexNode condition)
  {
    builder.push(LogicalFilter.create(builder.build(), condition));
  }

  /**
   * Joins the two rels on the stack on their first fields.
   */
  private void join(final JoinRelType joinType)
  {
    builder.join(joinType, builder.equals(builder.field(2, 0, 0), builder.field(2, 1, 0)));
  }

  /**
   * Adds an UNNEST of the first field to the rel on the stack. The new field is called "u".
   */
  private void unnestFirstField()
  {
    final RexNode unnestExpr = builder.field(0);
    final RelNode input = builder.build();
    builder.push(
        new LogicalUnnest(
            cluster,
            input.getTraitSet(),
            input,
            unnestExpr,
            new RelDataTypeFieldImpl("u", input.getRowType().getFieldCount(), unnestExpr.getType()),
            null
        )
    );
  }

  private RexNode isPositive(final String field)
  {
    return builder.greaterThan(builder.field(field), builder.literal(0));
  }

  /**
   * The cast of a string field to a number. The new field is called "n".
   */
  private RexNode number(final String field)
  {
    return builder.alias(builder.cast(builder.field(field), SqlTypeName.BIGINT), "n");
  }

  /**
   * Keeps only the value 'a' of a multi-value string.
   */
  private RexNode filterValues(final RexNode strings)
  {
    return builder.call(
        new MultiValueStringOperatorConversions.FilterOnly().calciteOperator(),
        strings,
        builder.call(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, builder.literal("a"))
    );
  }

  private RexNode upper(final String field)
  {
    return builder.call(SqlStdOperatorTable.UPPER, builder.field(field));
  }

  private void assertUnchanged()
  {
    assertPlan(RelOptUtil.toString(builder.peek()));
  }

  private void assertPlan(final String expectedPlan)
  {
    final RelNode rel = new JoinLeftInputPullUpProgram(plannerContext).run(
        cluster.getPlanner(),
        builder.build(),
        cluster.traitSet(),
        List.of(),
        List.of()
    );
    Assertions.assertEquals(expectedPlan, RelOptUtil.toString(rel));
  }
}
