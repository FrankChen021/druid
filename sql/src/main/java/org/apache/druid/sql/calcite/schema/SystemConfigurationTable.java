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

package org.apache.druid.sql.calcite.schema;

import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.ConfigurationTableDescriptor;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.apache.druid.sql.calcite.table.RowSignatures;

import javax.annotation.Nullable;

/**
 * SQL catalog entry for the native-only configurations table.
 */
public class SystemConfigurationTable extends AbstractTable implements ScannableTable, SystemTableDataSourceTable
{
  private final boolean enableDruidEngineForSystemTables;

  public SystemConfigurationTable(final boolean enableDruidEngineForSystemTables)
  {
    this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
  }

  @Override
  public RelDataType getRowType(final RelDataTypeFactory typeFactory)
  {
    return RowSignatures.toRelDataType(ConfigurationTableDescriptor.ROW_SIGNATURE, typeFactory);
  }

  @Override
  public Schema.TableType getJdbcTableType()
  {
    return Schema.TableType.SYSTEM_TABLE;
  }

  @Override
  public Enumerable<Object[]> scan(final DataContext root)
  {
    throw InvalidInput.exception(
        "sys.configurations requires the native SQL engine, the server property %s=true on all services, and the"
        + " query context parameter useDruidEngineForSystemTables=true",
        SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY
    );
  }

  @Nullable
  @Override
  public DruidTable asDataSourceTable()
  {
    if (!enableDruidEngineForSystemTables) {
      return null;
    }
    return new DruidTable(ConfigurationTableDescriptor.ROW_SIGNATURE)
    {
      @Override
      public DataSource getDataSource()
      {
        return new SystemTableDataSource(ConfigurationTableDescriptor.TABLE_NAME);
      }

      @Override
      public boolean isJoinable()
      {
        return false;
      }

      @Override
      public boolean isBroadcast()
      {
        return false;
      }

      @Override
      public Schema.TableType getJdbcTableType()
      {
        return Schema.TableType.SYSTEM_TABLE;
      }

      @Override
      public RelNode toRel(final RelOptTable.ToRelContext context, final RelOptTable table)
      {
        return LogicalTableScan.create(context.getCluster(), table, context.getTableHints());
      }
    };
  }
}
