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

//CHECKSTYLE.OFF: PackageName - Must be in Calcite

package org.apache.calcite.sql2rel;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class DruidRelDecorrelatorTest
{
  private final RelBuilder relBuilder = RelBuilder.create(
      Frameworks.newConfigBuilder().defaultSchema(Frameworks.createRootSchema(false)).build()
  );

  @Test
  public void testIsNeverNullForJoins()
  {
    // The columns are l.x, l.y, r.x and r.y, the condition is "l.x = r.x".
    Assertions.assertEquals(List.of(true, true, true, true), isNeverNull(join(JoinRelType.INNER)));
    Assertions.assertEquals(List.of(false, true, false, false), isNeverNull(join(JoinRelType.LEFT)));
    Assertions.assertEquals(List.of(false, false, false, true), isNeverNull(join(JoinRelType.RIGHT)));
    Assertions.assertEquals(List.of(false, false, false, false), isNeverNull(join(JoinRelType.FULL)));

    // These joins only return the columns of the left side.
    Assertions.assertEquals(List.of(true, true), isNeverNull(join(JoinRelType.SEMI)));
    Assertions.assertEquals(List.of(false, true), isNeverNull(join(JoinRelType.ANTI)));
  }

  @Test
  public void testIsNeverNullForFilterBelowJoin()
  {
    final RelNode filter = values().filter(relBuilder.isNotNull(relBuilder.field("x"))).build();
    Assertions.assertEquals(List.of(true, true), isNeverNull(filter));
    Assertions.assertEquals(List.of(true, true, false, false), isNeverNull(join(filter, JoinRelType.LEFT)));

    final RelNode otherFilter =
        values().filter(relBuilder.greaterThan(relBuilder.field("y"), relBuilder.literal(2))).build();
    Assertions.assertEquals(List.of(false, true), isNeverNull(otherFilter));
  }

  @Test
  public void testIsNeverNullForAggregateAndProject()
  {
    final RelNode aggregate =
        relBuilder.push(join(JoinRelType.LEFT))
                  .aggregate(relBuilder.groupKey(0, 1), relBuilder.max(relBuilder.field(0)))
                  .build();
    Assertions.assertEquals(List.of(false, true, false), isNeverNull(aggregate));

    final RelNode innerAggregate =
        relBuilder.push(join(JoinRelType.INNER))
                  .aggregate(relBuilder.groupKey(0), relBuilder.max(relBuilder.field(0)))
                  .build();
    Assertions.assertEquals(List.of(true, false), isNeverNull(innerAggregate));

    // The columns are l.x, l.y and r.x. Only l.y is in both GROUPING SETS.
    final RelNode groupingSets =
        relBuilder.push(join(JoinRelType.INNER))
                  .aggregate(
                      relBuilder.groupKey(
                          ImmutableBitSet.of(0, 1, 2),
                          List.of(ImmutableBitSet.of(0, 1), ImmutableBitSet.of(1, 2))
                      )
                  )
                  .build();
    Assertions.assertEquals(List.of(false, true, false), isNeverNull(groupingSets));

    final RelNode project =
        relBuilder.push(join(JoinRelType.INNER))
                  .project(
                      relBuilder.field(2),
                      relBuilder.call(SqlStdOperatorTable.PLUS, relBuilder.field(2), relBuilder.literal(1))
                  )
                  .build();
    Assertions.assertEquals(List.of(true, false), isNeverNull(project));
  }

  /**
   * Rows with the columns x and y, only x has a NULL.
   */
  private RelBuilder values()
  {
    return relBuilder.values(new String[]{"x", "y"}, 1, 2, null, 3);
  }

  private RelNode join(final JoinRelType joinType)
  {
    return join(values().build(), joinType);
  }

  private RelNode join(final RelNode left, final JoinRelType joinType)
  {
    relBuilder.push(left);
    return values()
        .join(joinType, relBuilder.equals(relBuilder.field(2, 0, "x"), relBuilder.field(2, 1, "x")))
        .build();
  }

  private static List<Boolean> isNeverNull(final RelNode rel)
  {
    final List<Boolean> result = new ArrayList<>();
    for (int column = 0; column < rel.getRowType().getFieldCount(); column++) {
      result.add(DruidRelDecorrelator.isNeverNull(rel, column));
    }
    return result;
  }
}
