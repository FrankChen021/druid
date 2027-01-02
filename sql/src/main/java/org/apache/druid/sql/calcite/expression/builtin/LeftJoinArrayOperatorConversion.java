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

package org.apache.druid.sql.calcite.expression.builtin;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlBinaryOperator;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.expression.SqlOperatorConversion;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.DruidCorrelateUnnestRel;
import org.apache.druid.sql.calcite.rule.LeftJoinUnnestShuttle;

import javax.annotation.Nullable;

/**
 * Conversion of {@code $LEFT_JOIN_ARRAY(array, (element) -> condition)},
 * which returns the elements that match the condition, or a single NULL if there are none.
 * Only the planner creates this operator, see {@link LeftJoinUnnestShuttle}.
 */
public class LeftJoinArrayOperatorConversion implements SqlOperatorConversion
{
  /**
   * Not a function, so that users can't call it, and {@code INFORMATION_SCHEMA.ROUTINES} doesn't list it.
   * It still has the kind of a function,
   * because {@link DruidCorrelateUnnestRel} needs that to read the columns of a subquery on the left side.
   */
  public static final SqlOperator SQL_OPERATOR = new SqlBinaryOperator(
      "$LEFT_JOIN_ARRAY",
      SqlKind.OTHER_FUNCTION,
      0,
      true,
      opBinding -> {
        final RelDataTypeFactory typeFactory = opBinding.getTypeFactory();
        return typeFactory.createArrayType(
            typeFactory.createTypeWithNullability(opBinding.getOperandType(0).getComponentType(), true),
            -1
        );
      },
      null,
      null
  );

  /**
   * Name of the lambda parameter in the native expression.
   */
  private static final String ELEMENT = "element";

  @Override
  public SqlOperator calciteOperator()
  {
    return SQL_OPERATOR;
  }

  @Nullable
  @Override
  public DruidExpression toDruidExpression(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final RexNode rexNode
  )
  {
    final RexCall call = (RexCall) rexNode;
    final RexNode arrayNode = call.getOperands().get(0);
    final ColumnType elementType = Calcites.getColumnTypeForRelDataType(arrayNode.getType().getComponentType());
    if (elementType == null || !(call.getOperands().get(1) instanceof RexLambda lambda)) {
      return null;
    }

    final DruidExpression array = Expressions.toDruidExpression(plannerContext, rowSignature, arrayNode);
    final DruidExpression condition = Expressions.toDruidExpression(
        plannerContext,
        RowSignature.builder().add(ELEMENT, elementType).build(),
        lambda.getExpression().accept(
            new RexShuttle()
            {
              @Override
              public RexNode visitLambdaRef(final RexLambdaRef lambdaRef)
              {
                return new RexInputRef(lambdaRef.getIndex(), lambdaRef.getType());
              }
            }
        )
    );
    if (array == null || condition == null) {
      return null;
    }

    final ColumnType arrayType = Calcites.getColumnTypeForRelDataType(call.getType());
    if (elementType.is(ValueType.STRING) && lambda.getExpression().isAlwaysTrue()) {
      // Returns the same array as the expression below, but is faster, because it doesn't look at each element.
      return DruidExpression.ofFunctionCall(arrayType, "mv_harmonize_nulls", ImmutableList.of(array));
    }

    // NULL takes over the type of the elements, except for complex types.
    final String complexTypeName = elementType.getComplexTypeName();
    final String nullElement = complexTypeName == null
                               ? "null"
                               : StringUtils.format("complex_decode_base64('%s', null)", complexTypeName);

    // "filter" returns NULL if no element is left.
    // "array_slice" returns the array as it is, but unlike "nvl" it always counts as an array function.
    // Otherwise, an array with a single NULL can get lost in segments that don't have the columns of the expression.
    // The condition isn't an argument of the expression, because arguments can become virtual columns,
    // and those can't read the lambda parameter.
    return DruidExpression.ofExpression(
        arrayType,
        args -> StringUtils.format(
            "array_slice(nvl(filter((%s) -> %s, %s), array(%s)), 0)",
            ELEMENT,
            condition.getExpression(),
            args.get(0).getExpression(),
            nullElement
        ),
        ImmutableList.of(array)
    );
  }
}
