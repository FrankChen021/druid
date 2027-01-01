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

package org.apache.druid.sql.calcite.rel.logical;

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptCost;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.union.UnionQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.querygen.SourceDescProducer;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

public class DruidUnion extends Union implements DruidLogicalNode, SourceDescProducer
{
  public DruidUnion(
      RelOptCluster cluster,
      RelTraitSet traits,
      List<RelHint> hints,
      List<RelNode> inputs,
      boolean all)
  {
    super(cluster, traits, hints, inputs, all);
    if (!all) {
      // UNION is expected to be rewritten into UNION ALL with an aggregate before this rel is created.
      throw DruidException.defensive("Expected UNION ALL, but got UNION");
    }
  }

  @Override
  public SetOp copy(RelTraitSet traitSet, List<RelNode> inputs, boolean all)
  {
    return new DruidUnion(getCluster(), traitSet, hints, inputs, all);
  }

  @Override
  public RelOptCost computeSelfCost(RelOptPlanner planner, RelMetadataQuery mq)
  {
    return planner.getCostFactory().makeCost(mq.getRowCount(this), 0, 0);
  }

  /**
   * Builds the {@link UnionQuery} used when the inputs cannot be arms of a {@link UnionDataSource}. Every source is a
   * subquery here, since {@code DruidQueryGenerator} builds the {@link UnionDataSource} itself when they can.
   *
   * The columns of the union get new names.
   * A name of the first input could have a meaning that isn't right for the other inputs: {@code __time} must not be null, for example.
   */
  @Override
  public SourceDesc getSourceDesc(PlannerContext plannerContext, List<SourceDesc> sources)
  {
    final List<Query<?>> queries = new ArrayList<>();
    final List<List<String>> columns = new ArrayList<>();
    for (final SourceDesc source : sources) {
      if (source.dataSource instanceof QueryDataSource queryDataSource) {
        queries.add(queryDataSource.getQuery());
        columns.add(source.rowSignature.getColumnNames());
      } else {
        throw DruidException.defensive(
            "Expected that all inputs are QueryDataSource-s! Encountered something else [%s].",
            source.dataSource
        );
      }
    }

    final RowSignature.Finalization finalization = plannerContext.queryContext().isFinalize(true)
                                                   ? RowSignature.Finalization.YES
                                                   : RowSignature.Finalization.NO;
    final RowSignature.Builder sqlSignature = RowSignature.builder();
    final RowSignature.Builder querySignature = RowSignature.builder();
    for (int i = 0; i < getRowType().getFieldCount(); i++) {
      final String name = "u" + i;
      final ColumnType sqlType = Calcites.getColumnTypeForRelDataType(getRowType().getFieldList().get(i).getType());
      sqlSignature.add(name, sqlType);
      querySignature.add(name, getQueryType(queries, columns, i, finalization, sqlType));
    }
    return new SourceDesc(
        new QueryDataSource(new UnionQuery(queries, columns, querySignature.build())),
        sqlSignature.build()
    );
  }

  /**
   * Returns the type of the values that the queries return for a column, or null if this isn't known.
   * This can be another type than in SQL: the final value of some sketches is a number, for example.
   */
  @Nullable
  private static ColumnType getQueryType(
      final List<Query<?>> queries,
      final List<List<String>> columns,
      final int columnIndex,
      final RowSignature.Finalization finalization,
      final ColumnType sqlType
  )
  {
    if (ColumnType.STRING.equals(sqlType)) {
      // The values are strings in SQL, so they can be read as strings, even if a query declares another type.
      // For example, TO_JSON_STRING declares COMPLEX<json>.
      // Queries with different types would have no common type, and then a sort above the union returns null for all values.
      return sqlType;
    }

    ColumnType type = null;
    for (int i = 0; i < queries.size(); i++) {
      final RowSignature signature = queries.get(i).getResultRowSignature(finalization);
      final ColumnType queryType = signature == null
                                   ? sqlType
                                   : signature.getColumnType(columns.get(i).get(columnIndex)).orElse(null);
      if (queryType == null) {
        return null;
      } else if (type == null || type.equals(queryType)) {
        type = queryType;
      } else if (type.getType() == queryType.getType() || (type.isNumeric() && queryType.isNumeric())) {
        type = sqlType;
      } else {
        return null;
      }
    }
    return type;
  }
}
