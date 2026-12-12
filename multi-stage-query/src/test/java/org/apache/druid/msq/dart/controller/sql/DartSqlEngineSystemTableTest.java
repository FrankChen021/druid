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


package org.apache.druid.msq.dart.controller.sql;

import org.apache.druid.msq.dart.controller.DartSystemTableResolver;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.context.QueryContextConfig;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;

public class DartSqlEngineSystemTableTest
{
  private final DartSqlEngine engine = new DartSqlEngine(
      null,
      null,
      null,
      null,
      null,
      null,
      new ServerConfig(),
      new DefaultQueryConfig(Map.of()),
      null,
      null,
      QueryContextConfig.DEFAULT,
      new DartSystemTableResolver(
          Map.of(ServerPropertiesTableDescriptor.TABLE_NAME, new ServerPropertiesTableDescriptor()),
          Mockito.mock(AuthorizerMapper.class),
          null
      )
  );

  @Test
  public void testRegisteredTableIsSupported()
  {
    Assertions.assertTrue(
        engine.supportsSystemTableDataSource(plannerContext(), ServerPropertiesTableDescriptor.TABLE_NAME)
    );
  }

  @Test
  public void testUnregisteredTableIsNotSupported()
  {
    Assertions.assertFalse(engine.supportsSystemTableDataSource(plannerContext(), "unknown"));
  }

  private static PlannerContext plannerContext()
  {
    return Mockito.mock(PlannerContext.class);
  }
}
