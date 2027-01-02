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
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.druid.error.DruidException;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.Grant;
import org.apache.druid.sql.calcite.table.RowSignatures;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * System table {@code sys.grants}, listing the permissions that the user who runs the query holds, one row per
 * permission, as returned by {@link Authorizer#listGrants} of the authorizer of the user. There is no way to read the
 * permissions of another user through this table.
 * <p>
 * The query fails if the authorizer cannot list permissions. Returning no rows instead would read as the user holding
 * no permission.
 */
public class SystemGrantsTable extends AbstractTable implements ScannableTable
{
  public static final String TABLE_NAME = "grants";

  public static final RowSignature ROW_SIGNATURE = RowSignature
      .builder()
      .add("authorizer", ColumnType.STRING)
      .add("grantee", ColumnType.STRING)
      .add("resource_type", ColumnType.STRING)
      .add("resource_name", ColumnType.STRING)
      .add("action", ColumnType.STRING)
      .build();

  private final AuthorizerMapper authorizerMapper;
  private final AuthenticationResult authenticationResult;

  public SystemGrantsTable(
      final AuthorizerMapper authorizerMapper,
      final AuthenticationResult authenticationResult
  )
  {
    this.authorizerMapper = authorizerMapper;
    this.authenticationResult = authenticationResult;
  }

  @Override
  public RelDataType getRowType(final RelDataTypeFactory typeFactory)
  {
    return RowSignatures.toRelDataType(ROW_SIGNATURE, typeFactory);
  }

  @Override
  public Schema.TableType getJdbcTableType()
  {
    return Schema.TableType.SYSTEM_TABLE;
  }

  @Override
  public Enumerable<Object[]> scan(final DataContext root)
  {
    final String authorizerName = authenticationResult.getAuthorizerName();
    final Authorizer authorizer = authorizerMapper.getAuthorizer(authorizerName);
    if (authorizer == null) {
      // An authenticator that names an authorizer that is not configured
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build("No authorizer found with name[%s]", authorizerName);
    }

    final List<Grant> grants = authorizer.listGrants(authenticationResult).orElseThrow(
        () -> DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.UNSUPPORTED)
                            .build("Authorizer[%s] does not support listing grants", authorizerName)
    );

    final String grantee = authenticationResult.getIdentity();
    final List<Object[]> rows = new ArrayList<>();
    // A set, so that a permission that the authorizer lists more than once is still a single row
    for (final Grant grant : new LinkedHashSet<>(grants)) {
      rows.add(
          new Object[]{
              authorizerName,
              grantee,
              grant.resourceType(),
              grant.resourceName(),
              grant.action().name()
          }
      );
    }
    return Linq4j.asEnumerable(rows);
  }
}
