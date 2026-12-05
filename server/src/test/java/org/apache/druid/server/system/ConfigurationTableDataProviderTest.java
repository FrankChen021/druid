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

package org.apache.druid.server.system;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import jakarta.validation.Validation;
import org.apache.druid.client.cache.CacheProvider;
import org.apache.druid.client.cache.CaffeineCacheConfig;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.DruidGuiceExtensions;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.guice.annotations.Client;
import org.apache.druid.guice.annotations.EscalatedClient;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.metadata.MetadataRuleManagerConfig;
import org.apache.druid.metadata.PasswordProvider;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.coordinator.config.HttpLoadQueuePeonConfig;
import org.apache.druid.server.log.NoopRequestLoggerProvider;
import org.apache.druid.server.log.RequestLoggerProvider;
import org.apache.druid.server.log.StartupLoggingConfig;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.security.SensitiveProperties;
import org.apache.druid.server.system.table.ConfigurationTableDataProvider;
import org.apache.druid.server.system.table.ConfigurationTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumns;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class ConfigurationTableDataProviderTest
{
  private static final SystemTableColumns ALL_COLUMNS =
      SystemTableColumns.all(ConfigurationTableDescriptor.ROW_SIGNATURE);

  private static final AuthenticationResult AUTH = new AuthenticationResult("test", AuthConfig.ALLOW_ALL_NAME, null, null);
  private final ObjectMapper mapper = new DefaultObjectMapper();
  private final Properties properties = new Properties();

  @Test
  public void testUninitializedBindingsAreListedWithoutConstructingConfigs()
  {
    final JsonConfigProvider<ExampleConfig> configProvider = JsonConfigProvider.of("druid.example", ExampleConfig.class);
    final Injector injector = injector(binder -> binder.bind(ExampleConfig.class).toProvider(configProvider));
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertNull(configProvider.getInitializedConfig());
    Assertions.assertEquals("NOT_INITIALIZED", find(rows, "druid.example.threads")[12]);
    Assertions.assertEquals("NOT_INITIALIZED", find(rows, "druid.example.nested.renamed")[12]);
    Assertions.assertTrue(rows.stream().noneMatch(row -> row[3].equals("druid.example.ignored")));
  }

  @Test
  public void testInitializedNullNestedBeanHasAvailableNullLeaves()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.nullNested", NullNestedConfig.class));
    final List<Object[]> before = rows(provider(injector));
    Assertions.assertEquals("NOT_INITIALIZED", find(before, "druid.nullNested.nested.renamed")[12]);
    injector.getInstance(NullNestedConfig.class);
    assertValue(rows(provider(injector)), "druid.nullNested.nested.renamed", null, null, String.class);
  }

  @Test
  public void testPolymorphicTypeSelectorBeforeAndAfterInitialization()
  {
    properties.setProperty("druid.cache.type", "caffeine");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.cache", CacheProvider.class));
    final Object[] before = find(rows(provider(injector)), "druid.cache.type");
    Assertions.assertEquals("caffeine", before[7]);
    Assertions.assertNull(before[8]);
    Assertions.assertEquals("NOT_INITIALIZED", before[12]);
    injector.getInstance(CacheProvider.class);
    assertValue(rows(provider(injector)), "druid.cache.type", "caffeine", "caffeine", String.class);
  }

  /**
   * The type selector is compared with the type built when no property is set, and the properties of the selected
   * type with the defaults of that type.
   */
  @Test
  public void testPolymorphicDefaultsUseSelectedType()
  {
    properties.setProperty("druid.cache.type", "local");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.cache", CacheProvider.class));
    injector.getInstance(CacheProvider.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] type = find(rows, "druid.cache.type");
    Assertions.assertEquals("local", type[8]);
    Assertions.assertEquals("caffeine", type[9]);
    Assertions.assertEquals(1L, type[10]);
    final Object[] sizeInBytes = find(rows, "druid.cache.sizeInBytes");
    Assertions.assertEquals(sizeInBytes[8], sizeInBytes[9]);
    Assertions.assertEquals(0L, sizeInBytes[10]);
  }

  @Test
  public void testDefaultPolymorphicTypeWithoutBeanProperties()
  {
    mapper.registerSubtypes(NoopRequestLoggerProvider.class);
    final Injector injector = injector(binder -> JsonConfigProvider.bindWithDefault(
        binder,
        "druid.request.logging",
        RequestLoggerProvider.class,
        NoopRequestLoggerProvider.class
    ));
    injector.getInstance(RequestLoggerProvider.class);
    final List<Object[]> rows = rows(provider(injector));
    assertValue(rows, "druid.request.logging.type", null, "noop", String.class);
    Assertions.assertTrue(rows.stream().noneMatch(row -> "druid.request.logging".equals(row[3])));
  }

  @Test
  public void testEffectiveValuesArePlainTextAndCollectionsAreJsonText()
  {
    properties.setProperty("druid.json.names", "[\"alpha\",\"beta\"]");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.json", JsonValuesConfig.class));
    injector.getInstance(JsonValuesConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals(ColumnType.STRING, ConfigurationTableDescriptor.ROW_SIGNATURE.getColumnType("effective_value").orElseThrow());
    assertTextValue(rows, "names", "[\"alpha\",\"beta\"]");
    Assertions.assertEquals("[\"alpha\",\"beta\"]", find(rows, "druid.json.names")[7]);
    assertTextValue(rows, "numbers", "[1,2]");
    assertTextValue(rows, "enabled", "true");
    assertTextValue(rows, "count", "3");
    assertTextValue(rows, "letter", "a");
    assertTextValue(rows, "empty", "[]");
    assertTextValue(rows, "nullable", null);
    assertTextValue(rows, "bytes", "[\"2.00 MiB\",\"-1 B\"]");
    Assertions.assertEquals("UNSUPPORTED", find(rows, "druid.json.objects")[12]);
  }

  @Test
  public void testCollectionsRemainUninitializedAndRedactedBeforeAccess()
  {
    final JsonConfigProvider<JsonValuesConfig> configProvider = JsonConfigProvider.of("druid.json", JsonValuesConfig.class);
    final Injector injector = injector(binder -> binder.bind(JsonValuesConfig.class).toProvider(configProvider));
    final List<Object[]> before = rows(provider(injector));
    Assertions.assertNull(configProvider.getInitializedConfig());
    Assertions.assertEquals("NOT_INITIALIZED", find(before, "druid.json.names")[12]);
    configProvider.get();
    final List<Object[]> after = rows(provider(injector));
    final Object[] hidden = find(after, "druid.json.passwords");
    Assertions.assertEquals(1L, hidden[11]);
    Assertions.assertEquals("AVAILABLE", hidden[12]);
    Assertions.assertNull(hidden[8]);
    Assertions.assertEquals("UNSUPPORTED", find(after, "druid.json.credentials")[12]);
    assertTextValue(after, "names", "[]");
  }

  private static void assertTextValue(final List<Object[]> rows, final String name, final String expected)
  {
    final Object[] row = find(rows, "druid.json." + name);
    Assertions.assertEquals(expected, row[8]);
    if (expected != null) {
      Assertions.assertInstanceOf(String.class, row[8]);
    }
    Assertions.assertEquals("AVAILABLE", row[12]);
  }

  /**
   * The values of the properties are read through the config objects' getters only if the query reads a column that
   * depends on them.
   */
  @Test
  public void testValuesAreReadOnlyForColumnsThatNeedThem()
  {
    properties.setProperty("druid.example.threads", "0");
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final ConfigurationTableDataProvider provider = provider(injector);

    final Object[] withoutValues =
        find(rows(provider, columns(Set.of("property", "value_type"))), "druid.example.threads");
    Assertions.assertNull(withoutValues[8]);
    Assertions.assertNull(withoutValues[9]);
    Assertions.assertNull(withoutValues[10]);
    Assertions.assertEquals("AVAILABLE", withoutValues[12]);

    final Object[] withDefaults =
        find(rows(provider, columns(Set.of("property", "default_value"))), "druid.example.threads");
    Assertions.assertEquals("5", withDefaults[9]);

    for (final String valueColumn : List.of("effective_value", "default_value", "is_changed", "status", "error_message")) {
      final Object[] withValues =
          find(rows(provider, columns(Set.of("property", valueColumn))), "druid.example.threads");
      Assertions.assertEquals("1", withValues[8], valueColumn);
    }
  }

  @Test
  public void testDefaultsAndConfiguredValuesUseGetters()
  {
    properties.setProperty("druid.example.threads", "0");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] threads = find(rows, "druid.example.threads");
    Assertions.assertEquals("0", threads[7]);
    Assertions.assertEquals("1", threads[8]);
    Assertions.assertEquals("AVAILABLE", threads[12]);
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertNull(nested[7]);
    Assertions.assertEquals("default", nested[8]);
    Assertions.assertEquals("localhost:8080", nested[0]);
    Assertions.assertEquals("overlord", nested[1]);
    Assertions.assertEquals("[overlord]", nested[2]);
  }

  @Test
  public void testCommonValueTypesInRealConfigurationClasses()
  {
    properties.setProperty("druid.coordinator.loadqueuepeon.http.hostTimeout", "PT2M");
    properties.setProperty("druid.manager.rules.pollDuration", "P1M");
    properties.setProperty("druid.cache.sizeInBytes", "2MiB");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.coordinator.loadqueuepeon.http", HttpLoadQueuePeonConfig.class);
      JsonConfigProvider.bind(binder, "druid.manager.rules", MetadataRuleManagerConfig.class);
      JsonConfigProvider.bind(binder, "druid.cache", CaffeineCacheConfig.class);
    });
    injector.getInstance(HttpLoadQueuePeonConfig.class);
    injector.getInstance(MetadataRuleManagerConfig.class);
    injector.getInstance(CaffeineCacheConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    assertValue(rows, "druid.coordinator.loadqueuepeon.http.hostTimeout", "PT2M", "PT120S", Duration.class);
    assertValue(rows, "druid.coordinator.loadqueuepeon.http.repeatDelay", null, "PT60S", Duration.class);
    assertValue(rows, "druid.manager.rules.pollDuration", "P1M", "P1M", Period.class);
    assertValue(rows, "druid.manager.rules.alertThreshold", null, "PT10M", Period.class);
    assertValue(rows, "druid.cache.sizeInBytes", "2MiB", "2.00 MiB", HumanReadableBytes.class);
  }

  @Test
  public void testValueTypesReadFieldsAndPreserveNullValues()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.values", ValueConfig.class));
    injector.getInstance(ValueConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    assertValue(rows, "druid.values.duration", null, "PT0S", Duration.class);
    assertValue(rows, "druid.values.period", null, "PT0S", Period.class);
    assertValue(rows, "druid.values.bytes", null, "-1 B", HumanReadableBytes.class);
    assertValue(rows, "druid.values.nullDuration", null, null, Duration.class);
    assertValue(rows, "druid.values.nullPeriod", null, null, Period.class);
    assertValue(rows, "druid.values.nullBytes", null, null, HumanReadableBytes.class);
  }

  @Test
  public void testValueTypesRemainUninitializedAndRedacted()
  {
    final JsonConfigProvider<ValueConfig> configProvider = JsonConfigProvider.of("druid.values", ValueConfig.class);
    final Injector injector = injector(binder -> binder.bind(ValueConfig.class).toProvider(configProvider));
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertNull(configProvider.getInitializedConfig());
    for (final String name : List.of("duration", "period", "bytes")) {
      final Object[] row = find(rows, "druid.values." + name);
      Assertions.assertEquals("NOT_INITIALIZED", row[12]);
      Assertions.assertNull(row[8]);
    }
    for (final String name : List.of("passwordDuration", "tokenPeriod", "keyBytes")) {
      final Object[] row = find(rows, "druid.values." + name);
      Assertions.assertEquals(1L, row[11]);
      Assertions.assertEquals("NOT_INITIALIZED", row[12]);
      Assertions.assertNull(row[7]);
      Assertions.assertNull(row[8]);
      Assertions.assertNull(row[9]);
    }
  }

  private static void assertValue(
      final List<Object[]> rows,
      final String property,
      final String configured,
      final String effective,
      final Class<?> type
  )
  {
    final Object[] row = find(rows, property);
    Assertions.assertEquals(type.getName(), row[5]);
    Assertions.assertEquals(configured, row[7]);
    Assertions.assertEquals(effective, row[8]);
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertTrue(rows.stream().noneMatch(r -> ((String) r[3]).startsWith(property + ".")));
  }

  @Test
  public void testRedactionHappensBeforeReadingValues()
  {
    properties.setProperty("druid.example.password", "secret");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    for (final String name : List.of("password", "credentials")) {
      final Object[] row = find(rows, "druid.example." + name);
      Assertions.assertNull(row[7]);
      Assertions.assertNull(row[8]);
      Assertions.assertNull(row[9]);
      Assertions.assertEquals(1L, row[11]);
      Assertions.assertEquals("AVAILABLE", row[12]);
    }
    // Only whether the secret differs from its default is visible.
    Assertions.assertEquals(1L, find(rows, "druid.example.password")[10]);
    final Object[] map = find(rows, "druid.example.options");
    Assertions.assertEquals("UNSUPPORTED", map[12]);
    Assertions.assertNull(map[7]);
    Assertions.assertNull(map[8]);
  }

  @Test
  public void testInspectionErrorsDoNotExposeValues()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.example.broken");
    Assertions.assertEquals("ERROR", row[12]);
    Assertions.assertEquals("Unable to read configuration property", row[13]);
    Assertions.assertFalse(java.util.Arrays.toString(row).contains("secret"));
  }

  @Test
  public void testOnlyFinalBindingsAppearAndEquivalentAnnotationsAreCombined()
  {
    final Module original = binder -> JsonConfigProvider.bind(binder, "druid.old", ExampleConfig.class);
    final Module replacement = binder -> {
      JsonConfigProvider.bind(binder, "druid.new", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.new", ExampleConfig.class, Names.named("other"));
    };
    final Injector injector = injector(Modules.override(original).with(replacement));
    injector.getInstance(ExampleConfig.class);
    injector.getInstance(Key.get(ExampleConfig.class, Names.named("other")));
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> ((String) row[3]).startsWith("druid.old")));
    final List<Object[]> threads = rows.stream().filter(row -> row[3].equals("druid.new.threads")).toList();
    Assertions.assertEquals(1, threads.size());
    Assertions.assertFalse(ConfigurationTableDescriptor.ROW_SIGNATURE.getColumnNames().contains("binding"));
  }

  @Test
  public void testHttpClientConsumersShareConfigurationProperties()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.broker.http", DruidHttpClientConfig.class, Client.class);
      JsonConfigProvider.bind(binder, "druid.broker.http", DruidHttpClientConfig.class, EscalatedClient.class);
    });
    injector.getInstance(Key.get(DruidHttpClientConfig.class, Client.class));
    injector.getInstance(Key.get(DruidHttpClientConfig.class, EscalatedClient.class));
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertFalse(rows.isEmpty());
    Assertions.assertEquals(rows.size(), rows.stream().map(row -> row[3]).distinct().count());
    Assertions.assertTrue(rows.stream().noneMatch(row -> "CONFLICT".equals(row[12])));
  }

  @Test
  public void testSharedPropertyWithDifferentEffectiveValuesReportsConflict()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", DifferentConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class, Names.named("other"));
    });
    injector.getInstance(ExampleConfig.class);
    injector.getInstance(DifferentConfig.class);
    injector.getInstance(Key.get(ExampleConfig.class, Names.named("other")));
    final List<Object[]> rows = rows(provider(injector));
    final Object[] row = find(rows, "druid.shared.threads");
    Assertions.assertEquals(1, rows.stream().filter(r -> "druid.shared.threads".equals(r[3])).count());
    Assertions.assertNull(row[4]);
    Assertions.assertNull(row[7]);
    Assertions.assertNull(row[8]);
    Assertions.assertEquals("CONFLICT", row[12]);
    Assertions.assertNull(row[9]);
    Assertions.assertNull(row[10]);
    Assertions.assertEquals("Configuration consumers disagree on type, effective value, or default value", row[13]);
  }

  @Test
  public void testDifferentClassesWithAgreeingPropertyValuesAreCombined()
  {
    properties.setProperty("druid.shared.threads", "5");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", AgreeingConfig.class);
    });
    injector.getInstance(ExampleConfig.class);
    injector.getInstance(AgreeingConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] row = find(rows, "druid.shared.threads");
    Assertions.assertEquals(1, rows.stream().filter(r -> "druid.shared.threads".equals(r[3])).count());
    Assertions.assertNull(row[4]);
    Assertions.assertEquals("5", row[8]);
    Assertions.assertEquals("AVAILABLE", row[12]);
  }

  @Test
  public void testDefaultValuesAndChangedValues()
  {
    properties.setProperty("druid.example.threads", "0");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    final Object[] uninitialized = find(rows(provider(injector)), "druid.example.threads");
    Assertions.assertEquals("NOT_INITIALIZED", uninitialized[12]);
    Assertions.assertEquals("PROPERTY", uninitialized[6]);
    Assertions.assertEquals("5", uninitialized[9]);
    Assertions.assertNull(uninitialized[10]);

    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] threads = find(rows, "druid.example.threads");
    Assertions.assertEquals("0", threads[7]);
    Assertions.assertEquals("1", threads[8]);
    Assertions.assertEquals("5", threads[9]);
    Assertions.assertEquals(1L, threads[10]);
    Assertions.assertEquals(0L, threads[11]);
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertEquals("DEFAULT", nested[6]);
    Assertions.assertEquals("default", nested[9]);
    Assertions.assertEquals(0L, nested[10]);
  }

  /**
   * Values are compared as Java values, so a value written in another format but equal to the default is unchanged.
   */
  @Test
  public void testChangedValuesCompareTypedValues()
  {
    properties.setProperty("druid.coordinator.loadqueuepeon.http.repeatDelay", "PT1M");
    properties.setProperty("druid.manager.rules.alertThreshold", "PT600S");
    properties.setProperty("druid.manager.rules.pollDuration", "P1M");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.coordinator.loadqueuepeon.http", HttpLoadQueuePeonConfig.class);
      JsonConfigProvider.bind(binder, "druid.manager.rules", MetadataRuleManagerConfig.class);
    });
    injector.getInstance(HttpLoadQueuePeonConfig.class);
    injector.getInstance(MetadataRuleManagerConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] repeatDelay = find(rows, "druid.coordinator.loadqueuepeon.http.repeatDelay");
    Assertions.assertEquals("PT60S", repeatDelay[9]);
    Assertions.assertEquals(0L, repeatDelay[10]);
    Assertions.assertEquals(0L, find(rows, "druid.manager.rules.alertThreshold")[10]);
    Assertions.assertEquals(1L, find(rows, "druid.manager.rules.pollDuration")[10]);
  }

  @Test
  public void testValueSetInsideParentJsonObject()
  {
    properties.setProperty("druid.example.nested", "{\"renamed\":\"fromParent\"}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertEquals("PARENT_JSON", nested[6]);
    Assertions.assertNull(nested[7]);
    Assertions.assertEquals("fromParent", nested[8]);
    Assertions.assertEquals(1L, nested[10]);
    Assertions.assertEquals("DEFAULT", find(rows, "druid.example.threads")[6]);
  }

  /**
   * A default is built with no other objects injected than those that already exist.
   */
  @Test
  public void testDefaultsDoNotProvisionInjectedObjects()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.injected", InjectedConfig.class);
      binder.bind(ExampleConfig.class).toProvider(() -> {
        throw new AssertionError("Do not provision objects for defaults");
      });
    });
    final Object[] threads = find(rows(provider(injector)), "druid.injected.threads");
    Assertions.assertEquals("NOT_INITIALIZED", threads[12]);
    Assertions.assertNull(threads[9]);
  }

  @Test
  public void testSharedPropertyWithDifferentDefaultsReportsConflict()
  {
    properties.setProperty("druid.shared.threads", "5");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", DifferentConfig.class);
    });
    injector.getInstance(ExampleConfig.class);
    injector.getInstance(DifferentConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.shared.threads");
    Assertions.assertEquals("CONFLICT", row[12]);
    Assertions.assertEquals("5", row[7]);
    Assertions.assertNull(row[8]);
    Assertions.assertNull(row[9]);
    Assertions.assertNull(row[10]);
  }

  /**
   * Words of the deprecated druid.startup.logging.maskProperties redact properties, as in sys.server_properties.
   */
  @Test
  public void testMaskPropertiesRedactValues() throws Exception
  {
    properties.setProperty("druid.example.nested.renamed", "hidden");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final SensitiveProperties sensitiveProperties = new SensitiveProperties(
        null,
        mapper.readValue("{\"maskProperties\":[\"renamed\"]}", StartupLoggingConfig.class)
    );
    final Object[] row = find(rows(provider(injector, sensitiveProperties)), "druid.example.nested.renamed");
    Assertions.assertEquals(1L, row[11]);
    Assertions.assertNull(row[7]);
    Assertions.assertNull(row[8]);
    Assertions.assertNull(row[9]);
    Assertions.assertEquals(1L, row[10]);
  }

  /**
   * A consumer that is not initialized does not hide the disagreement of the others, whatever the order of the
   * bindings.
   */
  @Test
  public void testConflictWithConsumersOfMixedStatuses()
  {
    // Both classes default to 5, but only ExampleConfig raises a configured 0 to 1.
    properties.setProperty("druid.shared.threads", "0");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class, Names.named("first"));
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class, Names.named("uninitialized"));
      JsonConfigProvider.bind(binder, "druid.shared", AgreeingConfig.class);
    });
    injector.getInstance(Key.get(ExampleConfig.class, Names.named("first")));
    injector.getInstance(AgreeingConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.shared.threads");
    Assertions.assertEquals("CONFLICT", row[12]);
    Assertions.assertNull(row[8]);
    Assertions.assertNull(row[9]);
    Assertions.assertNull(row[10]);
  }

  /**
   * Byte counts are compared as numbers, not as their text, which is rounded to two decimal places.
   */
  @Test
  public void testByteCountsThatFormatAlikeConflict()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.bytes", BytesConfig.class);
      JsonConfigProvider.bind(binder, "druid.bytes", OtherBytesConfig.class);
    });
    injector.getInstance(BytesConfig.class);
    injector.getInstance(OtherBytesConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.bytes.size");
    Assertions.assertEquals("CONFLICT", row[12]);
  }

  @Test
  public void testNullNestedBeanEqualToDefaultIsUnchanged()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.nullNested", NullNestedConfig.class));
    injector.getInstance(NullNestedConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.nullNested.nested.renamed");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals(0L, row[10]);
  }

  /**
   * The configured value does not depend on reading the property, so it is the same whichever columns are read.
   */
  @Test
  public void testConfiguredValueOfUnreadablePropertyDoesNotDependOnColumns()
  {
    properties.setProperty("druid.example.broken", "configured");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final ConfigurationTableDataProvider provider = provider(injector);
    Assertions.assertEquals(
        "configured",
        find(rows(provider, columns(Set.of("property", "configured_value"))), "druid.example.broken")[7]
    );
    final Object[] row = find(rows(provider), "druid.example.broken");
    Assertions.assertEquals("ERROR", row[12]);
    Assertions.assertEquals("configured", row[7]);
  }

  /**
   * A conflict hides both the effective and the default value, so it must not depend on which of them is read.
   */
  @Test
  public void testConflictDoesNotDependOnColumns()
  {
    properties.setProperty("druid.shared.threads", "5");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", DifferentConfig.class);
    });
    injector.getInstance(ExampleConfig.class);
    injector.getInstance(DifferentConfig.class);
    final ConfigurationTableDataProvider provider = provider(injector);
    for (final String column : List.of("effective_value", "default_value")) {
      final Object[] row = find(rows(provider, columns(Set.of("property", column))), "druid.shared.threads");
      Assertions.assertEquals("CONFLICT", row[12], column);
      Assertions.assertNull(row[8], column);
      Assertions.assertNull(row[9], column);
    }
  }

  @Test
  public void testStartupInjectorBindingsAreIncluded()
  {
    final Injector startup = injector(binder -> JsonConfigProvider.bind(binder, "druid.startup", AgreeingConfig.class));
    startup.getInstance(AgreeingConfig.class);
    final Injector injector = injector(binder -> binder.bind(ServerInjectorBuilder.StartupInjector.class)
                                                       .toInstance(new ServerInjectorBuilder.StartupInjector(startup)));
    final Object[] threads = find(rows(provider(injector)), "druid.startup.threads");
    Assertions.assertEquals("5", threads[8]);
    Assertions.assertEquals(0L, threads[10]);
  }

  @Test
  public void testNodeFailureRowMatchesSchemaWithoutBindingColumn()
  {
    final Object[] row = new ConfigurationTableDescriptor().getNodeFailureRow(
        new DruidNode("overlord", "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.OVERLORD),
        new IllegalStateException("secret")
    ).orElseThrow();
    Assertions.assertEquals(ConfigurationTableDescriptor.ROW_SIGNATURE.size(), row.length);
    Assertions.assertEquals("ERROR", row[12]);
    Assertions.assertEquals("Unable to read node configuration", row[13]);
  }

  @Test
  public void testParentInjectorBindingsAreIncludedOnce()
  {
    final Injector parent = injector(binder -> JsonConfigProvider.bind(binder, "druid.parent", ExampleConfig.class));
    final Injector child = parent.createChildInjector(
        binder -> JsonConfigProvider.bind(binder, "druid.child", NestedConfig.class)
    );
    final List<Object[]> rows = rows(provider(child));
    Assertions.assertEquals(1, rows.stream().filter(row -> row[3].equals("druid.parent.threads")).count());
    Assertions.assertEquals(1, rows.stream().filter(row -> row[3].equals("druid.child.renamed")).count());
  }

  @Test
  public void testFiltersPruneNodes()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    final ConfigurationTableDataProvider provider = provider(injector);
    Assertions.assertFalse(
        provider.getRows(List.of(new SelectorFilter("server", "other")), ALL_COLUMNS).iterator().hasNext()
    );
    Assertions.assertFalse(provider.getRows(
        List.of(new EqualityFilter("service_name", ColumnType.STRING, "broker", null)),
        ALL_COLUMNS
    ).iterator().hasNext());
    Assertions.assertTrue(
        provider.getRows(List.of(new SelectorFilter("service_name", "overlord")), ALL_COLUMNS).iterator().hasNext()
    );
    Assertions.assertTrue(
        provider.getRows(List.of(new InDimFilter("service_name", Set.of("broker", "overlord"))), ALL_COLUMNS)
                .iterator()
                .hasNext()
    );
  }

  @Test
  public void testConfigReadRequired()
  {
    final AuthorizerMapper allowAll = authorizers((authentication, resource, action) -> Access.OK);
    final AuthorizerMapper stateOnly = authorizers(
        (authentication, resource, action) -> ResourceType.STATE.equals(resource.getType()) ? Access.OK : Access.DENIED
    );
    final SystemTableRowAuthorizer authorizer = new ConfigurationTableDescriptor().getRowAuthorizer();
    Assertions.assertEquals(SystemTableAccess.ALL_ROWS, authorizer.authorize(AUTH, allowAll));
    Assertions.assertThrows(ForbiddenException.class, () -> authorizer.authorize(AUTH, stateOnly));
  }

  private Injector injector(final Module module)
  {
    return Guice.createInjector(new DruidGuiceExtensions(), binder -> {
      binder.bind(Properties.class).toInstance(properties);
      binder.bind(JsonConfigurator.class).toInstance(new JsonConfigurator(
          mapper,
          Validation.buildDefaultValidatorFactory().getValidator()
      ));
    }, module);
  }

  private ConfigurationTableDataProvider provider(final Injector injector)
  {
    return provider(injector, new SensitiveProperties(null, null));
  }

  private ConfigurationTableDataProvider provider(
      final Injector injector,
      final SensitiveProperties sensitiveProperties
  )
  {
    return new ConfigurationTableDataProvider(
        injector,
        mapper,
        properties,
        new DruidNode("overlord", "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.OVERLORD),
        sensitiveProperties,
        Validation.buildDefaultValidatorFactory().getValidator()
    );
  }

  private static AuthorizerMapper authorizers(final Authorizer authorizer)
  {
    return new AuthorizerMapper(null)
    {
      @Override
      public Authorizer getAuthorizer(final String name)
      {
        return authorizer;
      }
    };
  }

  private static List<Object[]> rows(final ConfigurationTableDataProvider provider)
  {
    return rows(provider, ALL_COLUMNS);
  }

  private static List<Object[]> rows(final ConfigurationTableDataProvider provider, final SystemTableColumns columns)
  {
    final List<Object[]> rows = new ArrayList<>();
    provider.getRows(List.of(), columns).forEach(rows::add);
    return rows;
  }

  private static SystemTableColumns columns(final Set<String> queriedColumns)
  {
    return SystemTableColumns.of(ConfigurationTableDescriptor.ROW_SIGNATURE, queriedColumns, Set.of());
  }

  private static Object[] find(final List<Object[]> rows, final String property)
  {
    return rows.stream().filter(row -> property.equals(row[3])).findFirst().orElseThrow();
  }

  public static class ExampleConfig
  {
    @JsonProperty
    private int threads = 5;
    @JsonProperty
    private final NestedConfig nested = new NestedConfig();
    @JsonProperty
    private String password;
    @JsonProperty
    private final PasswordProvider credentials = () -> {
      throw new AssertionError("Do not resolve credentials");
    };
    @JsonProperty
    private final Map<String, String> options = Map.of("password", "secret");
    @JsonProperty
    private final String broken = "unused";
    @JsonIgnore
    private final String ignored = "unused";

    public int getThreads()
    {
      return Math.max(1, threads);
    }

    public String getPassword()
    {
      throw new AssertionError("Do not read hidden property");
    }

    public String getBroken()
    {
      throw new IllegalStateException("secret");
    }
  }

  public static class ValueConfig
  {
    @JsonProperty
    private final Duration duration = Duration.ZERO;
    @JsonProperty
    private final Period period = Period.ZERO;
    @JsonProperty
    private final HumanReadableBytes bytes = HumanReadableBytes.valueOf(-1);
    @JsonProperty
    private final Duration nullDuration = null;
    @JsonProperty
    private final Period nullPeriod = null;
    @JsonProperty
    private final HumanReadableBytes nullBytes = null;
    @JsonProperty
    private final Duration passwordDuration = Duration.ZERO;
    @JsonProperty
    private final Period tokenPeriod = Period.ZERO;
    @JsonProperty
    private final HumanReadableBytes keyBytes = HumanReadableBytes.ZERO;
  }

  public static class JsonValuesConfig
  {
    @JsonProperty
    private final Set<String> names = new LinkedHashSet<>();
    @JsonProperty
    private final int[] numbers = {1, 2};
    @JsonProperty
    private final boolean enabled = true;
    @JsonProperty
    private final int count = 3;
    @JsonProperty
    private final char letter = 'a';
    @JsonProperty
    private final List<String> empty = List.of();
    @JsonProperty
    private final List<String> nullable = null;
    @JsonProperty
    private final List<HumanReadableBytes> bytes = List.of(new HumanReadableBytes("2MiB"), HumanReadableBytes.valueOf(-1));
    @JsonProperty
    private final List<Object> objects = List.of(new Object());
    @JsonProperty
    private final List<String> passwords = List.of("secret");
    @JsonProperty
    private final Set<PasswordProvider> credentials = Set.of(() -> {
      throw new AssertionError("Do not resolve credentials");
    });

    public List<String> getPasswords()
    {
      throw new AssertionError("Do not read hidden collection");
    }
  }

  public static class AgreeingConfig
  {
    @JsonProperty
    private int threads = 5;
  }

  public static class BytesConfig
  {
    @JsonProperty
    private final HumanReadableBytes size = HumanReadableBytes.valueOf(1073741824L);
  }

  public static class OtherBytesConfig
  {
    @JsonProperty
    private final HumanReadableBytes size = HumanReadableBytes.valueOf(1073741825L);
  }

  public static class InjectedConfig
  {
    @JacksonInject
    private ExampleConfig example;
    @JsonProperty
    private int threads = 2;
  }

  public static class DifferentConfig
  {
    @JsonProperty
    private int threads = 6;
  }

  public static class NullNestedConfig
  {
    @JsonProperty
    private final NestedConfig nested = null;
  }

  public static class NestedConfig
  {
    @JsonProperty("renamed")
    private final String value = "default";
  }
}
