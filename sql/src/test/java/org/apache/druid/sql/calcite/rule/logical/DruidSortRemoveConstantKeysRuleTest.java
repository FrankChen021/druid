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
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

public class DruidSortRemoveConstantKeysRuleTest extends InitializedNullHandlingTest
{
  private static final RexBuilder REX_BUILDER = new RexBuilder(DruidTypeSystem.TYPE_FACTORY);
  private static final RelDataType TABLE_TYPE = DruidTypeSystem.TYPE_FACTORY.builder()
                                                                            .add("s", SqlTypeName.VARCHAR)
                                                                            .add("l", SqlTypeName.BIGINT)
                                                                            .build();
  private static final RexNode STRING = RexInputRef.of(0, TABLE_TYPE);
  private static final RexNode NUMBER = RexInputRef.of(1, TABLE_TYPE);
  private static final RexNode STRING_LITERAL = REX_BUILDER.makeLiteral("a");
  private static final RexNode NUMBER_LITERAL = REX_BUILDER.makeExactLiteral(BigDecimal.ONE);

  private final HepPlanner planner = new HepPlanner(
      HepProgram.builder().addRuleInstance(DruidSortRemoveConstantKeysRule.INSTANCE).build()
  );
  private final RelOptCluster cluster = RelOptCluster.create(planner, REX_BUILDER);

  /**
   * Calcite takes both columns for constant, but a string may have other values in the same row.
   */
  private final RelNode filteredTable = filter(
      LogicalTableScan.create(cluster, RelOptTableImpl.create(null, TABLE_TYPE, List.of("t"), null), List.of()),
      STRING_LITERAL,
      NUMBER_LITERAL
  );

  @Test
  public void test_removeConstantKeys_filter()
  {
    assertNeededKeys(filteredTable, 0);
  }

  @Test
  public void test_removeConstantKeys_project()
  {
    assertNeededKeys(project(filteredTable, NUMBER, STRING_LITERAL, STRING), 2);
    assertNeededKeys(
        project(
            filteredTable,
            REX_BUILDER.makeNullLiteral(STRING.getType()),
            REX_BUILDER.makeAbstractCast(STRING.getType(), STRING_LITERAL, false),
            // Only the type of the second function says that its result can't have several values.
            REX_BUILDER.makeCall(SqlStdOperatorTable.UPPER, STRING_LITERAL),
            REX_BUILDER.makeCall(SqlStdOperatorTable.CHAR_LENGTH, STRING_LITERAL)
        ),
        2
    );
  }

  /**
   * A row with several strings has no length, but the filter finds it if one of them has the right one.
   */
  @Test
  public void test_removeConstantKeys_filterOnExpression()
  {
    final RelNode project = project(filteredTable, REX_BUILDER.makeCall(SqlStdOperatorTable.CHAR_LENGTH, STRING));
    assertNeededKeys(filter(project, NUMBER_LITERAL), 0);
  }

  @Test
  public void test_removeConstantKeys_aggregate()
  {
    final RelNode project = project(filteredTable, STRING_LITERAL, STRING, NUMBER);
    assertNeededKeys(LogicalAggregate.create(project, List.of(), ImmutableBitSet.of(1, 2), null, List.of()), 0);
    assertNeededKeys(LogicalAggregate.create(project, List.of(), ImmutableBitSet.of(0, 1), null, List.of()), 1);
  }

  @Test
  public void test_removeConstantKeys_join()
  {
    final RelNode right = project(filteredTable, NUMBER, STRING, STRING_LITERAL);
    assertNeededKeys(
        LogicalJoin.create(
            filteredTable,
            right,
            List.of(),
            REX_BUILDER.makeLiteral(true),
            Set.of(),
            JoinRelType.INNER
        ),
        0,
        3
    );
  }

  /**
   * Calcite doesn't know Druid's own node for UNNEST.
   */
  @Test
  public void test_removeConstantKeys_unnest()
  {
    final RelNode unnest = new LogicalUnnest(
        cluster,
        cluster.traitSet(),
        project(filteredTable, STRING_LITERAL, STRING, NUMBER),
        REX_BUILDER.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, STRING_LITERAL),
        new RelDataTypeFieldImpl("unnested", 3, STRING.getType()),
        null
    );
    assertNeededKeys(unnest, 1, 3);
    assertNeededKeys(LogicalAggregate.create(unnest, List.of(), ImmutableBitSet.of(0, 1), null, List.of()), 1);
    // A LEFT JOIN returns NULL for all columns of the right side if a row has no match.
    assertNeededKeys(
        LogicalJoin.create(unnest, unnest, List.of(), REX_BUILDER.makeLiteral(true), Set.of(), JoinRelType.LEFT),
        1,
        3,
        4,
        5,
        6,
        7
    );
  }

  @Test
  public void test_removeConstantKeys_union()
  {
    final RelNode literals = project(filteredTable, STRING_LITERAL, NUMBER);
    assertNeededKeys(LogicalUnion.create(List.of(literals, literals), true));
    assertNeededKeys(LogicalUnion.create(List.of(literals, filteredTable), true), 0);
  }

  @Test
  public void test_removeConstantKeys_values()
  {
    final RelNode values = LogicalValues.createOneRow(cluster);
    assertNeededKeys(sort(values, 1, asc(0)));
  }

  @Test
  public void test_rule()
  {
    final RelNode project = project(filteredTable, STRING_LITERAL, STRING, NUMBER);
    Assertions.assertEquals(
        """
            LogicalSort(sort0=[$1], dir0=[DESC])
              LogicalProject($f0=['a'], $f1=[$0], $f2=[$1])
                LogicalFilter(condition=[AND(=($0, 'a'), =($1, 1))])
                  LogicalTableScan(table=[[t]])
            """,
        applyRule(sort(project, null, asc(0), desc(1), asc(2)))
    );
    Assertions.assertEquals(
        """
            LogicalSort(fetch=[3])
              LogicalProject($f0=['a'], $f1=[$0], $f2=[$1])
                LogicalFilter(condition=[AND(=($0, 'a'), =($1, 1))])
                  LogicalTableScan(table=[[t]])
            """,
        applyRule(sort(project, 3, asc(0), desc(2)))
    );
    Assertions.assertEquals(
        """
            LogicalProject($f0=['a'], $f1=[$0], $f2=[$1])
              LogicalFilter(condition=[AND(=($0, 'a'), =($1, 1))])
                LogicalTableScan(table=[[t]])
            """,
        applyRule(sort(project, null, asc(0), desc(2)))
    );
  }

  private String applyRule(final RelNode rel)
  {
    planner.setRoot(rel);
    return RelOptUtil.toString(planner.findBestExp());
  }

  /**
   * Checks which columns are still needed as sort keys, if the rows are sorted by all of them.
   */
  private static void assertNeededKeys(final RelNode rel, final Integer... expectedColumns)
  {
    final List<RelFieldCollation> keys = IntStream.range(0, rel.getRowType().getFieldCount()).mapToObj(i -> asc(i)).toList();
    Assertions.assertEquals(
        List.of(expectedColumns),
        DruidSortRemoveConstantKeysRule.removeConstantKeys(rel, keys)
                                       .stream()
                                       .map(RelFieldCollation::getFieldIndex)
                                       .toList()
    );
  }

  private static RelNode filter(final RelNode input, final RexNode... values)
  {
    final List<RexNode> conditions =
        IntStream.range(0, values.length)
                 .mapToObj(i -> REX_BUILDER.makeCall(
                     SqlStdOperatorTable.EQUALS,
                     RexInputRef.of(i, input.getRowType()),
                     values[i]
                 ))
                 .toList();
    return LogicalFilter.create(
        input,
        conditions.size() == 1 ? conditions.get(0) : REX_BUILDER.makeCall(SqlStdOperatorTable.AND, conditions)
    );
  }

  private static RelNode project(final RelNode input, final RexNode... projects)
  {
    return LogicalProject.create(
        input,
        List.of(),
        List.of(projects),
        IntStream.range(0, projects.length).mapToObj(i -> "$f" + i).toList(),
        Set.of()
    );
  }

  private static RelNode sort(final RelNode input, @Nullable final Integer limit, final RelFieldCollation... keys)
  {
    return LogicalSort.create(
        input,
        RelCollations.of(keys),
        null,
        limit == null ? null : REX_BUILDER.makeExactLiteral(BigDecimal.valueOf(limit))
    );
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
