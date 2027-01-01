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
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.rules.SortProjectTransposeRule;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.Types;
import org.apache.druid.sql.calcite.planner.Calcites;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Moves a {@link Sort} below a {@link Project} like {@link SortProjectTransposeRule},
 * but only if the rows are in the same order afterwards.
 * <p>
 * The original rule sorts by {@code x} instead of {@code CAST(x AS BIGINT)}, no matter which keys come next.
 * With {@code ORDER BY CAST(x AS BIGINT), y}, rows with the values {@code 1.5} and {@code 1.7} for {@code x} must be sorted by {@code y},
 * but they aren't if the rows are sorted by {@code x, y}.
 */
public class DruidSortProjectTransposeRule extends SortProjectTransposeRule
{
  public static final DruidSortProjectTransposeRule INSTANCE = new DruidSortProjectTransposeRule();

  private DruidSortProjectTransposeRule()
  {
    super(Config.DEFAULT);
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    final Sort sort = call.rel(0);
    final Project project = call.rel(1);
    return super.matches(call) && toInputKeys(project, sort.getCollation().getFieldCollations()) != null;
  }

  /**
   * Translates sort keys for the output of a projection to sort keys for its input.
   * Returns null if there are none that lead to the same order.
   */
  @Nullable
  static List<RelFieldCollation> toInputKeys(final Project project, final List<RelFieldCollation> keys)
  {
    final List<RelFieldCollation> inputKeys = new ArrayList<>();
    // Whether the last input key stands for a cast that may turn different values into the same one.
    boolean isLastKeyLossy = false;

    for (final RelFieldCollation key : keys) {
      RexNode expression = project.getProjects().get(key.getFieldIndex());
      boolean isLossy = false;
      while (expression.isA(SqlKind.CAST)) {
        final RexNode operand = ((RexCall) expression).getOperands().getFirst();
        if (!isMonotonicCast(operand.getType(), expression.getType())) {
          return null;
        }
        isLossy |= !isLosslessCast(operand.getType(), expression.getType());
        expression = operand;
      }
      if (!(expression instanceof RexInputRef inputRef)) {
        return null;
      }

      final RelFieldCollation inputKey = key.withFieldIndex(inputRef.getIndex());
      if (isLastKeyLossy) {
        if (!inputKey.equals(inputKeys.getLast())) {
          return null;
        }
        isLastKeyLossy = isLossy;
      } else if (inputKeys.stream().noneMatch(sorted -> sorted.getFieldIndex() == inputKey.getFieldIndex())) {
        inputKeys.add(inputKey);
        isLastKeyLossy = isLossy;
      }
    }

    return inputKeys;
  }

  /**
   * Whether an expression is an increasing function of a column, so that the results are in the same order.
   * A decreasing one doesn't reverse the order, because {@code NULL} stays where it was.
   */
  static boolean isIncreasing(final RexNode expression, final int column)
  {
    if (!(expression instanceof RexCall call)) {
      return expression instanceof RexInputRef ref && ref.getIndex() == column;
    }
    final List<RexNode> operands = call.getOperands();
    return switch (call.getKind()) {
      case FLOOR, CEIL -> isIncreasing(operands.getFirst(), column);
      case EXTRACT -> ((RexLiteral) operands.getFirst()).getValue() == TimeUnitRange.YEAR
                      && isIncreasing(operands.get(1), column);
      case CAST -> isMonotonicCast(operands.getFirst().getType(), call.getType())
                   && isIncreasing(operands.getFirst(), column);
      default -> false;
    };
  }

  /**
   * Whether the results of a cast are in the same order as its inputs.
   * For a timestamp as text, this isn't true in the hour that a time zone repeats at the end of daylight saving time.
   * It's accepted anyway, like in the default planner: native scans can only sort by {@code __time},
   * so {@code ORDER BY CAST(__time AS VARCHAR)} would fail otherwise.
   */
  private static boolean isMonotonicCast(final RelDataType from, final RelDataType to)
  {
    final ColumnType fromType = Calcites.getColumnTypeForRelDataType(from);
    final ColumnType toType = Calcites.getColumnTypeForRelDataType(to);
    return Objects.equals(fromType, toType)
           || Types.isNumeric(fromType) && Types.isNumeric(toType)
           || SqlTypeUtil.isDatetime(from) && SqlTypeUtil.isCharacter(to);
  }

  /**
   * Whether a cast keeps different values apart. {@link RexUtil#isLosslessCast} is not an option,
   * because it says so for casts from {@code DOUBLE} to {@code FLOAT}, which has only 32 bits in Druid.
   */
  private static boolean isLosslessCast(final RelDataType from, final RelDataType to)
  {
    return Objects.equals(Calcites.getColumnTypeForRelDataType(from), Calcites.getColumnTypeForRelDataType(to))
           && (to.getSqlTypeName() != SqlTypeName.DATE || from.getSqlTypeName() == SqlTypeName.DATE);
  }
}
