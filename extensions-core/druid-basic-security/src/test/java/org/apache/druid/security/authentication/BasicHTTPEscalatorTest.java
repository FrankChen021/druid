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

package org.apache.druid.security.authentication;

import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.multibindings.Multibinder;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.StartupInjectorBuilder;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.guice.security.EscalatorModule;
import org.apache.druid.initialization.CoreInjectorBuilder;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.security.basic.BasicSecurityDruidModule;
import org.apache.druid.security.basic.authentication.BasicHTTPEscalator;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Escalator;
import org.apache.druid.server.system.table.ConfigurationTableDataProvider;
import org.apache.druid.server.system.table.ConfigurationTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class BasicHTTPEscalatorTest
{
  private static final String PASSWORD = "escalator-secret";

  @Test
  public void testDeserializeThroughCreator() throws Exception
  {
    final ObjectMapper mapper = injector(new Properties()).getInstance(ObjectMapper.class);
    final Escalator escalator = mapper.readValue(
        """
        {
          "type": "basic",
          "authorizerName": "basicAuthorizer",
          "internalClientUsername": "druid_system",
          "internalClientPassword": "escalator-secret"
        }
        """,
        Escalator.class
    );

    Assertions.assertInstanceOf(BasicHTTPEscalator.class, escalator);
    final AuthenticationResult result = escalator.createEscalatedAuthenticationResult();
    Assertions.assertEquals("druid_system", result.getIdentity());
    Assertions.assertEquals("basicAuthorizer", result.getAuthorizerName());
  }

  /**
   * The table reads the authorizer name and the username from their annotated fields.
   * The password has no annotated field, but the table still finds it by its type and masks it.
   */
  @Test
  public void testPropertiesAreReadableInConfigurationsTable()
  {
    final Properties properties = new Properties();
    properties.setProperty("druid.escalator.type", "basic");
    properties.setProperty("druid.escalator.authorizerName", "basicAuthorizer");
    properties.setProperty("druid.escalator.internalClientUsername", "druid_system");
    properties.setProperty("druid.escalator.internalClientPassword", PASSWORD);
    final Injector injector = injector(properties);
    // The table shows values only for configurations that the process has created.
    Assertions.assertInstanceOf(BasicHTTPEscalator.class, injector.getInstance(Escalator.class));

    final SystemTableColumnSelection columns =
        SystemTableColumnSelection.all(ConfigurationTableDescriptor.ROW_SIGNATURE);
    final Map<String, Object[]> rows = new HashMap<>();
    SystemTableRowGroup.toRows(
        injector.getInstance(ConfigurationTableDataProvider.class).getRowGroups(List.of(), columns, 100),
        columns
    ).forEach(row -> {
      Assertions.assertFalse(Arrays.toString(row).contains(PASSWORD));
      rows.put((String) row[ConfigurationTableDescriptor.COL_PROPERTY.index], row);
    });

    assertAvailable(rows, "druid.escalator.authorizerName", "basicAuthorizer");
    assertAvailable(rows, "druid.escalator.internalClientUsername", "druid_system");
    assertAvailable(rows, "druid.escalator.internalClientPassword", "<masked>");
  }

  private static void assertAvailable(
      final Map<String, Object[]> rows,
      final String property,
      final String effectiveValue
  )
  {
    final Object[] row = rows.get(property);
    Assertions.assertNotNull(row, property);
    Assertions.assertEquals("AVAILABLE", row[ConfigurationTableDescriptor.COL_STATUS.index], property);
    Assertions.assertEquals(effectiveValue, row[ConfigurationTableDescriptor.COL_EFFECTIVE_VALUE.index], property);
  }

  private static Injector injector(final Properties properties)
  {
    return new CoreInjectorBuilder(
        new StartupInjectorBuilder().withProperties(properties).build(),
        Set.of(NodeRole.BROKER)
    ).add(
        new EscalatorModule(),
        new TestModule()
    ).build();
  }

  /**
   * Registers the JSON types of the extension without the services that its module binds, and binds the node and
   * role that the table reports.
   */
  private static class TestModule implements DruidModule
  {
    @Override
    public List<? extends Module> getJacksonModules()
    {
      return new BasicSecurityDruidModule().getJacksonModules();
    }

    @Override
    public void configure(final Binder binder)
    {
      binder.bind(Key.get(DruidNode.class, Self.class))
            .toInstance(new DruidNode("broker", "localhost", false, 8082, null, true, false));
      Multibinder.newSetBinder(binder, NodeRole.class, Self.class).addBinding().toInstance(NodeRole.BROKER);
    }
  }
}
