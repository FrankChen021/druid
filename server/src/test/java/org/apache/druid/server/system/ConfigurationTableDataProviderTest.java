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
import com.fasterxml.jackson.annotation.JsonCreator;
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
import org.apache.druid.java.util.common.DateTimes;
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
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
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
    Assertions.assertEquals("caffeine", before[8]);
    Assertions.assertNull(before[9]);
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
    Assertions.assertEquals("local", type[9]);
    Assertions.assertEquals("caffeine", type[7]);
    Assertions.assertEquals(1L, type[10]);
    final Object[] sizeInBytes = find(rows, "druid.cache.sizeInBytes");
    Assertions.assertEquals(sizeInBytes[9], sizeInBytes[7]);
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
    Assertions.assertEquals("[\"alpha\",\"beta\"]", find(rows, "druid.json.names")[8]);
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
    Assertions.assertNull(hidden[9]);
    Assertions.assertEquals("UNSUPPORTED", find(after, "druid.json.credentials")[12]);
    assertTextValue(after, "names", "[]");
  }

  private static void assertTextValue(final List<Object[]> rows, final String name, final String expected)
  {
    final Object[] row = find(rows, "druid.json." + name);
    Assertions.assertEquals(expected, row[9]);
    if (expected != null) {
      Assertions.assertInstanceOf(String.class, row[9]);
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
    Assertions.assertNull(withoutValues[9]);
    Assertions.assertNull(withoutValues[7]);
    Assertions.assertNull(withoutValues[10]);
    Assertions.assertEquals("AVAILABLE", withoutValues[12]);

    final Object[] withDefaults =
        find(rows(provider, columns(Set.of("property", "default_value"))), "druid.example.threads");
    Assertions.assertEquals("5", withDefaults[7]);

    for (final String valueColumn : List.of("effective_value", "default_value", "is_changed", "status", "error_message")) {
      final Object[] withValues =
          find(rows(provider, columns(Set.of("property", valueColumn))), "druid.example.threads");
      Assertions.assertEquals("1", withValues[9], valueColumn);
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
    Assertions.assertEquals("0", threads[8]);
    Assertions.assertEquals("1", threads[9]);
    Assertions.assertEquals("AVAILABLE", threads[12]);
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertNull(nested[8]);
    Assertions.assertEquals("default", nested[9]);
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
      Assertions.assertNull(row[9]);
    }
    for (final String name : List.of("passwordDuration", "tokenPeriod", "keyBytes")) {
      final Object[] row = find(rows, "druid.values." + name);
      Assertions.assertEquals(1L, row[11]);
      Assertions.assertEquals("NOT_INITIALIZED", row[12]);
      Assertions.assertNull(row[8]);
      Assertions.assertNull(row[9]);
      Assertions.assertNull(row[7]);
    }
  }

  /**
   * Files, times, and time zones are read as text, not inspected as beans.
   * Inspecting java.io.File as a bean would list its setters, such as executable, as configuration properties.
   */
  @Test
  public void testFileAndTimeValuesAreScalars()
  {
    properties.setProperty("druid.files.directory", "/var/druid/logs");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.files", FileAndTimeConfig.class));
    injector.getInstance(FileAndTimeConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    assertValue(rows, "druid.files.directory", "/var/druid/logs", "/var/druid/logs", File.class);
    assertValue(rows, "druid.files.time", null, "2000-01-01T00:00:00.000Z", DateTime.class);
    assertValue(rows, "druid.files.zone", null, "UTC", DateTimeZone.class);
    Assertions.assertEquals(0L, find(rows, "druid.files.time")[10]);
    Assertions.assertEquals(1L, find(rows, "druid.files.directory")[10]);
  }

  /**
   * A configuration may convert the text it reads, such as a directory name into a file, or class names into classes.
   * The value read through its getter is then shown as the text that was configured.
   */
  @Test
  public void testGetterValuesConvertedFromConfiguredText()
  {
    properties.setProperty("druid.converted.baseDir", "/var/druid/task");
    properties.setProperty("druid.converted.classes", "[\"java.lang.String\"]");
    final Injector injector = injector(
        binder -> JsonConfigProvider.bind(binder, "druid.converted", ConvertedConfig.class)
    );
    injector.getInstance(ConvertedConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    assertValue(rows, "druid.converted.baseDir", "/var/druid/task", "/var/druid/task", String.class);
    final Object[] classes = find(rows, "druid.converted.classes");
    Assertions.assertEquals("AVAILABLE", classes[12]);
    Assertions.assertEquals("[\"java.lang.String\"]", classes[9]);
    Assertions.assertEquals(1L, classes[10]);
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
    Assertions.assertEquals(configured, row[8]);
    Assertions.assertEquals(effective, row[9]);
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
      Assertions.assertNull(row[8]);
      Assertions.assertNull(row[9]);
      Assertions.assertNull(row[7]);
      Assertions.assertEquals(1L, row[11]);
      Assertions.assertEquals("AVAILABLE", row[12]);
    }
    // Only whether the secret differs from its default is visible.
    Assertions.assertEquals(1L, find(rows, "druid.example.password")[10]);
    final Object[] map = find(rows, "druid.example.options");
    Assertions.assertEquals("UNSUPPORTED", map[12]);
    Assertions.assertNull(map[8]);
    Assertions.assertNull(map[9]);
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
  }

  /**
   * Different classes that read the same property each have their own row, with their own type, effective value,
   * and default value.
   * This is the case of druid.storage.storageDirectory, which local and HDFS deep storage both read.
   */
  @Test
  public void testDifferentClassesReadingSamePropertyHaveOwnRows()
  {
    properties.setProperty("druid.shared.threads", "5");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", DifferentConfig.class);
    });
    injector.getInstance(ExampleConfig.class);
    injector.getInstance(DifferentConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals(2, rows.stream().filter(r -> "druid.shared.threads".equals(r[3])).count());

    final Object[] example = find(rows, "druid.shared.threads", ExampleConfig.class);
    Assertions.assertEquals("5", example[8]);
    Assertions.assertEquals("5", example[9]);
    Assertions.assertEquals("5", example[7]);
    Assertions.assertEquals(0L, example[10]);
    Assertions.assertEquals("AVAILABLE", example[12]);

    final Object[] different = find(rows, "druid.shared.threads", DifferentConfig.class);
    Assertions.assertEquals("5", different[8]);
    Assertions.assertEquals("5", different[9]);
    Assertions.assertEquals("6", different[7]);
    Assertions.assertEquals(1L, different[10]);
    Assertions.assertEquals("AVAILABLE", different[12]);
  }

  /**
   * Different classes that read the same property each have a row, even when one of them is never created.
   */
  @Test
  public void testUninitializedClassReadingSharedPropertyHasOwnRow()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.shared", DifferentConfig.class);
    });
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals(2, rows.stream().filter(r -> "druid.shared.threads".equals(r[3])).count());
    final Object[] example = find(rows, "druid.shared.threads", ExampleConfig.class);
    Assertions.assertEquals("AVAILABLE", example[12]);
    Assertions.assertEquals("5", example[9]);
    final Object[] different = find(rows, "druid.shared.threads", DifferentConfig.class);
    Assertions.assertEquals("NOT_INITIALIZED", different[12]);
    Assertions.assertNull(different[9]);
  }

  @Test
  public void testDefaultValuesAndChangedValues()
  {
    properties.setProperty("druid.example.threads", "0");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    final Object[] uninitialized = find(rows(provider(injector)), "druid.example.threads");
    Assertions.assertEquals("NOT_INITIALIZED", uninitialized[12]);
    Assertions.assertEquals("PROPERTY", uninitialized[6]);
    Assertions.assertEquals("5", uninitialized[7]);
    Assertions.assertNull(uninitialized[10]);

    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] threads = find(rows, "druid.example.threads");
    Assertions.assertEquals("0", threads[8]);
    Assertions.assertEquals("1", threads[9]);
    Assertions.assertEquals("5", threads[7]);
    Assertions.assertEquals(1L, threads[10]);
    Assertions.assertEquals(0L, threads[11]);
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertEquals("DEFAULT", nested[6]);
    Assertions.assertEquals("default", nested[7]);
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
    Assertions.assertEquals("PT60S", repeatDelay[7]);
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
    Assertions.assertNull(nested[8]);
    Assertions.assertEquals("fromParent", nested[9]);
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
    Assertions.assertNull(threads[7]);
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
    Assertions.assertNull(row[8]);
    Assertions.assertNull(row[9]);
    Assertions.assertNull(row[7]);
    Assertions.assertEquals(1L, row[10]);
  }

  /**
   * The same class bound at the same prefix under several annotations has one row per property.
   * The values come from a binding whose object was created, whatever the order of the bindings, so a binding that
   * is never injected does not hide them.
   */
  @Test
  public void testSameClassUnderSeveralAnnotationsReadsInitializedBinding()
  {
    properties.setProperty("druid.shared.threads", "0");
    for (final List<String> names : List.of(List.of("first", "unused"), List.of("unused", "first"))) {
      final Injector injector = injector(binder -> {
        for (final String name : names) {
          JsonConfigProvider.bind(binder, "druid.shared", ExampleConfig.class, Names.named(name));
        }
      });
      injector.getInstance(Key.get(ExampleConfig.class, Names.named("first")));
      final List<Object[]> rows = rows(provider(injector)).stream()
                                                           .filter(r -> "druid.shared.threads".equals(r[3]))
                                                           .toList();
      Assertions.assertEquals(1, rows.size(), names.toString());
      Assertions.assertEquals("AVAILABLE", rows.get(0)[12], names.toString());
      Assertions.assertEquals("1", rows.get(0)[9], names.toString());
    }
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
        find(rows(provider, columns(Set.of("property", "configured_value"))), "druid.example.broken")[8]
    );
    final Object[] row = find(rows(provider), "druid.example.broken");
    Assertions.assertEquals("ERROR", row[12]);
    Assertions.assertEquals("configured", row[8]);
  }

  @Test
  public void testStartupInjectorBindingsAreIncluded()
  {
    final Injector startup = injector(binder -> JsonConfigProvider.bind(binder, "druid.startup", AgreeingConfig.class));
    startup.getInstance(AgreeingConfig.class);
    final Injector injector = injector(binder -> binder.bind(ServerInjectorBuilder.StartupInjector.class)
                                                       .toInstance(new ServerInjectorBuilder.StartupInjector(startup)));
    final Object[] threads = find(rows(provider(injector)), "druid.startup.threads");
    Assertions.assertEquals("5", threads[9]);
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

  private static Object[] find(final List<Object[]> rows, final String property, final Class<?> configClass)
  {
    return rows.stream()
               .filter(row -> property.equals(row[3]) && configClass.getName().equals(row[4]))
               .findFirst()
               .orElseThrow();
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

  public static class FileAndTimeConfig
  {
    @JsonProperty
    private final File directory = new File("log");
    @JsonProperty
    private final DateTime time = DateTimes.of("2000-01-01");
    @JsonProperty
    private final DateTimeZone zone = DateTimeZone.UTC;
  }

  public static class ConvertedConfig
  {
    @JsonProperty
    private final File baseDir;
    @JsonProperty
    private final List<Class<?>> classes;

    @JsonCreator
    public ConvertedConfig(
        @JsonProperty("baseDir") final String baseDir,
        @JsonProperty("classes") final List<String> classes
    )
    {
      this.baseDir = new File(baseDir == null ? "task" : baseDir);
      this.classes = new ArrayList<>();
      if (classes != null) {
        for (final String name : classes) {
          try {
            this.classes.add(Class.forName(name));
          }
          catch (ClassNotFoundException e) {
            throw new IllegalArgumentException(e);
          }
        }
      }
    }

    public File getBaseDir()
    {
      return baseDir;
    }

    public List<Class<?>> getClasses()
    {
      return classes;
    }
  }

  public static class NestedConfig
  {
    @JsonProperty("renamed")
    private final String value = "default";
  }
}
