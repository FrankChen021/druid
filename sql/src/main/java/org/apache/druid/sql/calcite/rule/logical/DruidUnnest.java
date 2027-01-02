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
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexNode;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer;
import org.apache.druid.sql.calcite.rel.CannotBuildQueryException;
import org.apache.druid.sql.calcite.rel.DruidJoinQueryRel;
import org.apache.druid.sql.calcite.rel.logical.DruidLogicalNode;

import java.util.List;
import java.util.Set;

public class DruidUnnest extends Unnest implements DruidLogicalNode, SourceDescProducer
{
  /**
   * Name of the unnested column, without the prefix that makes it unique.
   */
  private static final String COLUMN_NAME = "unnest";

  protected DruidUnnest(RelOptCluster cluster, RelTraitSet traits, RelNode input, RexNode unnestExpr,
      RelDataTypeField unnestFieldType, RexNode condition)
  {
    super(cluster, traits, input, unnestExpr, unnestFieldType, condition);
  }

  @Override
  protected RelNode copy(RelTraitSet traitSet, RelNode input)
  {
    return new DruidUnnest(getCluster(), traitSet, input, unnestExpr, unnestFieldType, filter);
  }

  @Override
  public SourceDesc getSourceDesc(PlannerContext plannerContext, List<SourceDesc> sources)
  {
    SourceDesc inputDesc = sources.get(0);

    RowSignature outputRowSignature = computeRowOutputSignature(inputDesc);

    RowSignature filterRowSignature = RowSignature.builder().add(
        outputRowSignature.getColumnName(outputRowSignature.size() - 1),
        outputRowSignature.getColumnType(outputRowSignature.size() - 1).get()
    ).build();

    VirtualColumn virtualColumn = buildUnnestVirtualColumn(
        plannerContext,
        inputDesc,
        filterRowSignature.getColumnName(0)
    );

    DimFilter dimFilter = buildDimFilter(plannerContext, filterRowSignature);
    DataSource dataSource = UnnestDataSource.create(inputDesc.dataSource, virtualColumn, dimFilter);
    return new SourceDesc(dataSource, outputRowSignature);
  }

  private DimFilter buildDimFilter(PlannerContext plannerContext, RowSignature filterRowSignature)
  {
    if (filter == null) {
      return null;
    }
    DimFilter dimFilter = Expressions.toFilter(
        plannerContext,
        filterRowSignature,
        null,
        filter
    );
    if (dimFilter == null) {
      throw new CannotBuildQueryException(this, filter);
    }
    return Filtration.create(dimFilter).optimizeFilterOnly(filterRowSignature).getDimFilter();
  }

  private VirtualColumn buildUnnestVirtualColumn(PlannerContext plannerContext, SourceDesc inputDesc, String columnName)
  {
    final DruidExpression expressionToUnnest = Expressions.toDruidExpression(
        plannerContext,
        inputDesc.rowSignature,
        unnestExpr
    );
    if (expressionToUnnest == null) {
      throw new CannotBuildQueryException(this, unnestExpr);
    }

    VirtualColumn virtualColumn = expressionToUnnest.toVirtualColumn(
        columnName,
        Calcites.getColumnTypeForRelDataType(
            unnestExpr.getType()
        ),
        plannerContext.getExpressionParser()
    );
    return virtualColumn;
  }

  private RowSignature computeRowOutputSignature(SourceDesc inputDesc)
  {
    final Set<String> usedPrefixes = DruidJoinQueryRel.findExistingJoinPrefixes(inputDesc.dataSource);
    addUnnestPrefixes(inputDesc.dataSource, usedPrefixes);

    return DruidJoinQueryRel.computeJoinRowSignature(
        inputDesc.rowSignature,
        RowSignature.builder().add(
            COLUMN_NAME,
            Calcites.getColumnTypeForRelDataType(getUnnestedType())
        ).build(),
        usedPrefixes
    ).rhs;
  }

  /**
   * Adds the prefixes of all columns that the data source already unnests.
   * The row signature is not enough to find them: a projection can remove such a column from it,
   * but the data source still contains the column under the same name.
   */
  private static void addUnnestPrefixes(final DataSource dataSource, final Set<String> prefixes)
  {
    if (dataSource instanceof QueryDataSource) {
      // Only the columns that a subquery returns are visible outside of it.
      final RowSignature signature = ((QueryDataSource) dataSource).getQuery().getResultRowSignature();
      if (signature != null) {
        signature.getColumnNames().forEach(columnName -> addUnnestPrefix(columnName, prefixes));
      }
      return;
    }
    if (dataSource instanceof UnnestDataSource) {
      addUnnestPrefix(((UnnestDataSource) dataSource).getVirtualColumn().getOutputName(), prefixes);
    }
    for (final DataSource child : dataSource.getChildren()) {
      addUnnestPrefixes(child, prefixes);
    }
  }

  private static void addUnnestPrefix(final String columnName, final Set<String> prefixes)
  {
    if (columnName.endsWith(COLUMN_NAME)) {
      prefixes.add(columnName.substring(0, columnName.length() - COLUMN_NAME.length()));
    }
  }

  private RelDataType getUnnestedType()
  {
    return unnestFieldType.getType();
  }
}
