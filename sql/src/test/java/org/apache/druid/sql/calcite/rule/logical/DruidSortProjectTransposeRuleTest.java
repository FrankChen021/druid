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

import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

public class DruidSortProjectTransposeRuleTest extends InitializedNullHandlingTest
{
  private static final RexBuilder REX_BUILDER = new RexBuilder(DruidTypeSystem.TYPE_FACTORY);
  private static final RelDataType INPUT_TYPE = DruidTypeSystem.TYPE_FACTORY.builder()
                                                                            .add("s", SqlTypeName.VARCHAR)
                                                                            .add("l", SqlTypeName.BIGINT)
                                                                            .add("d", SqlTypeName.DOUBLE)
                                                                            .add("t", SqlTypeName.TIMESTAMP, 3)
                                                                            .build();
  private static final int S = 0;
  private static final int L = 1;
  private static final int D = 2;
  private static final int T = 3;

  @Test
  public void test_toInputKeys_columns()
  {
    assertInputKeys(List.of(asc(L), desc(S)), List.of(column(L), column(S)), asc(0), desc(1));
    assertInputKeys(List.of(desc(S), asc(L)), List.of(column(L), column(S)), desc(1), asc(0));
  }

  @Test
  public void test_toInputKeys_sameColumnTwice()
  {
    assertInputKeys(List.of(asc(S), asc(L)), List.of(column(S), column(S), column(L)), asc(0), desc(1), asc(2));
    assertInputKeys(List.of(asc(S), asc(L)), List.of(column(S), column(L), column(S)), asc(0), asc(1), desc(2));
  }

  @Test
  public void test_toInputKeys_otherExpressions()
  {
    assertInputKeys(null, List.of(REX_BUILDER.makeCall(SqlStdOperatorTable.FLOOR, column(D))), asc(0));
    assertInputKeys(null, List.of(REX_BUILDER.makeLiteral("a"), column(L)), asc(0), asc(1));
  }

  static Stream<Arguments> castsThatKeepAllValues()
  {
    return Stream.of(
        Arguments.of(L, cast(column(L), SqlTypeName.INTEGER)),
        Arguments.of(T, cast(column(T), SqlTypeName.BIGINT)),
        Arguments.of(T, cast(cast(column(T), SqlTypeName.BIGINT), SqlTypeName.TIMESTAMP))
    );
  }

  @ParameterizedTest
  @MethodSource("castsThatKeepAllValues")
  public void test_toInputKeys_castThatKeepsAllValues(final int field, final RexNode cast)
  {
    final int other = field == L ? S : L;
    final List<RexNode> projects = List.of(cast, column(other), column(field));
    assertInputKeys(List.of(desc(field)), projects, desc(0));
    assertInputKeys(List.of(desc(field), asc(other)), projects, desc(0), asc(1));
    assertInputKeys(List.of(desc(field), asc(other)), projects, desc(0), asc(2), asc(1));
  }

  static Stream<Arguments> castsThatMergeValues()
  {
    return Stream.of(
        Arguments.of(D, cast(column(D), SqlTypeName.BIGINT)),
        Arguments.of(D, cast(column(D), SqlTypeName.FLOAT)),
        Arguments.of(L, cast(column(L), SqlTypeName.DOUBLE)),
        Arguments.of(T, cast(column(T), SqlTypeName.DATE)),
        Arguments.of(T, cast(column(T), SqlTypeName.VARCHAR)),
        Arguments.of(T, cast(cast(column(T), SqlTypeName.DATE), SqlTypeName.VARCHAR)),
        Arguments.of(T, cast(cast(column(T), SqlTypeName.DATE), SqlTypeName.TIMESTAMP))
    );
  }

  @ParameterizedTest
  @MethodSource("castsThatMergeValues")
  public void test_toInputKeys_castThatMergesValues(final int field, final RexNode cast)
  {
    final List<RexNode> projects = List.of(cast, column(S), column(field));
    assertInputKeys(List.of(desc(field)), projects, desc(0));
    assertInputKeys(List.of(asc(S), desc(field)), projects, asc(1), desc(0));
    // Rows with the same result of the cast must be sorted by the next key, and not by the column below the cast.
    assertInputKeys(null, projects, desc(0), asc(1));
    // Unless the next key is this column.
    assertInputKeys(List.of(desc(field), asc(S)), projects, desc(0), desc(2), asc(1));
    assertInputKeys(null, projects, desc(0), asc(2));
  }

  static Stream<Arguments> castsThatChangeTheOrder()
  {
    return Stream.of(
        Arguments.of(cast(column(L), SqlTypeName.VARCHAR)),
        Arguments.of(cast(column(S), SqlTypeName.BIGINT)),
        Arguments.of(cast(column(S), SqlTypeName.TIMESTAMP)),
        Arguments.of(cast(cast(column(L), SqlTypeName.VARCHAR), SqlTypeName.BIGINT))
    );
  }

  @ParameterizedTest
  @MethodSource("castsThatChangeTheOrder")
  public void test_toInputKeys_castThatChangesTheOrder(final RexNode cast)
  {
    assertInputKeys(null, List.of(cast), asc(0));
  }

  static Stream<Arguments> increasingFunctions()
  {
    final RexNode date = cast(column(T), SqlTypeName.DATE);
    return Stream.of(
        Arguments.of(L, column(L)),
        Arguments.of(D, cast(column(D), SqlTypeName.BIGINT)),
        Arguments.of(D, REX_BUILDER.makeCall(SqlStdOperatorTable.FLOOR, column(D))),
        Arguments.of(T, REX_BUILDER.makeCall(SqlStdOperatorTable.CEIL, date, REX_BUILDER.makeFlag(TimeUnitRange.MONTH))),
        Arguments.of(T, REX_BUILDER.makeCall(SqlStdOperatorTable.EXTRACT, REX_BUILDER.makeFlag(TimeUnitRange.YEAR), date))
    );
  }

  @ParameterizedTest
  @MethodSource("increasingFunctions")
  public void test_isIncreasing(final int field, final RexNode function)
  {
    Assertions.assertTrue(DruidSortProjectTransposeRule.isIncreasing(function, field));
    Assertions.assertFalse(DruidSortProjectTransposeRule.isIncreasing(function, S));
  }

  static Stream<Arguments> functionsThatChangeTheOrder()
  {
    final RexNode year = REX_BUILDER.makeFlag(TimeUnitRange.YEAR);
    final RexNode month = REX_BUILDER.makeFlag(TimeUnitRange.MONTH);
    return Stream.of(
        Arguments.of(D, REX_BUILDER.makeCall(SqlStdOperatorTable.UNARY_MINUS, column(D))),
        // The months of the next year start with 1 again.
        Arguments.of(T, REX_BUILDER.makeCall(SqlStdOperatorTable.EXTRACT, month, column(T))),
        Arguments.of(S, REX_BUILDER.makeCall(SqlStdOperatorTable.EXTRACT, year, cast(column(S), SqlTypeName.TIMESTAMP)))
    );
  }

  @ParameterizedTest
  @MethodSource("functionsThatChangeTheOrder")
  public void test_isIncreasing_functionThatChangesTheOrder(final int field, final RexNode function)
  {
    Assertions.assertFalse(DruidSortProjectTransposeRule.isIncreasing(function, field));
  }

  @Test
  public void test_rule_movesSortOnlyIfRowsStayInOrder()
  {
    final List<RexNode> projects = List.of(cast(column(D), SqlTypeName.BIGINT), column(S));
    Assertions.assertEquals(
        """
            LogicalProject($f0=[CAST($2):BIGINT NOT NULL], $f1=[$0])
              LogicalSort(sort0=[$0], sort1=[$2], dir0=[ASC], dir1=[ASC])
                LogicalValues(tuples=[[]])
            """,
        applyRule(projects, asc(1), asc(0))
    );
    Assertions.assertEquals(
        """
            LogicalSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC])
              LogicalProject($f0=[CAST($2):BIGINT NOT NULL], $f1=[$0])
                LogicalValues(tuples=[[]])
            """,
        applyRule(projects, asc(0), asc(1))
    );
  }

  private static String applyRule(final List<RexNode> projects, final RelFieldCollation... keys)
  {
    final HepPlanner planner = new HepPlanner(
        HepProgram.builder().addRuleInstance(DruidSortProjectTransposeRule.INSTANCE).build()
    );
    final LogicalProject project = project(RelOptCluster.create(planner, REX_BUILDER), projects);
    planner.setRoot(LogicalSort.create(project, RelCollations.of(keys), null, null));
    return RelOptUtil.toString(planner.findBestExp());
  }

  private static void assertInputKeys(
      @Nullable final List<RelFieldCollation> expected,
      final List<RexNode> projects,
      final RelFieldCollation... keys
  )
  {
    final RelOptCluster cluster = RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), REX_BUILDER);
    Assertions.assertEquals(
        expected,
        DruidSortProjectTransposeRule.toInputKeys(project(cluster, projects), List.of(keys))
    );
  }

  private static LogicalProject project(final RelOptCluster cluster, final List<RexNode> projects)
  {
    return LogicalProject.create(
        LogicalValues.createEmpty(cluster, INPUT_TYPE),
        List.of(),
        projects,
        IntStream.range(0, projects.size()).mapToObj(i -> "$f" + i).toList(),
        Set.of()
    );
  }

  private static RexNode column(final int field)
  {
    return RexInputRef.of(field, INPUT_TYPE);
  }

  private static RexNode cast(final RexNode operand, final SqlTypeName type)
  {
    return REX_BUILDER.makeAbstractCast(DruidTypeSystem.TYPE_FACTORY.createSqlType(type), operand, false);
  }

  private static RelFieldCollation asc(final int field)
  {
    return new RelFieldCollation(field, RelFieldCollation.Direction.ASCENDING);
  }

  private static RelFieldCollation desc(final int field)
  {
    return new RelFieldCollation(field, RelFieldCollation.Direction.DESCENDING);
  }
}
