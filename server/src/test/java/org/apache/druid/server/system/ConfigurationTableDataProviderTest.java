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
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import com.google.common.collect.Iterables;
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
import org.apache.druid.metadata.DefaultPasswordProvider;
import org.apache.druid.metadata.MetadataRuleManagerConfig;
import org.apache.druid.metadata.PasswordProvider;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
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
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class ConfigurationTableDataProviderTest
{
  private static final SystemTableColumnSelection ALL_COLUMNS =
      SystemTableColumnSelection.all(ConfigurationTableDescriptor.ROW_SIGNATURE);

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
    // Configured JSON is written compactly, like the effective value, so only the values are compared.
    properties.setProperty("druid.json.names", "[\"alpha\", \"beta\"]");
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
    // Secret providers inside a collection are masked without being resolved.
    final Object[] credentials = find(after, "druid.json.credentials");
    Assertions.assertEquals("AVAILABLE", credentials[12]);
    Assertions.assertEquals("[\"<masked>\"]", credentials[9]);
    Assertions.assertEquals(1L, credentials[11]);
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
    Assertions.assertEquals("int", withoutValues[5]);
    // Columns that the query doesn't read are left null.
    Assertions.assertNull(withoutValues[9]);
    Assertions.assertNull(withoutValues[7]);
    Assertions.assertNull(withoutValues[10]);
    Assertions.assertNull(withoutValues[12]);

    // Reading any column that depends on the values reads them, and fills that column.
    final Map<String, Object> expected = new HashMap<>();
    expected.put("effective_value", "1");
    expected.put("default_value", "5");
    expected.put("is_changed", 1L);
    expected.put("status", "AVAILABLE");
    expected.put("error_message", null);
    for (final Map.Entry<String, Object> entry : expected.entrySet()) {
      final Object[] withValues =
          find(rows(provider, columns(Set.of("property", entry.getKey()))), "druid.example.threads");
      final int column = ConfigurationTableDescriptor.ROW_SIGNATURE.indexOf(entry.getKey());
      Assertions.assertEquals(entry.getValue(), withValues[column], entry.getKey());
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
    properties.setProperty("druid.values.tokenPeriod", "PT1H");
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
      // Before the config is built, only a configured value is known to be hidden.
      Assertions.assertEquals("tokenPeriod".equals(name) ? 1L : 0L, row[11]);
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

  /**
   * A nested config that is kept in a field without an annotation is read through its annotated getter.
   */
  @Test
  public void testNestedConfigReadThroughGetter()
  {
    properties.setProperty("druid.getter.holder.nested.renamed", "configured");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.getter", GetterHolderConfig.class));
    injector.getInstance(GetterHolderConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.getter.holder.nested.renamed");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("configured", row[8]);
    Assertions.assertEquals("configured", row[9]);
  }

  /**
   * An interface whose implementation Jackson selects by a type name has a type row and the rows of the selected
   * implementation, like an abstract class.
   */
  @Test
  public void testPolymorphicInterfaceListsSelectedType()
  {
    properties.setProperty("druid.poly.shape", "{\"type\": \"square\", \"side\": 3}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.poly", ShapeConfig.class));
    injector.getInstance(ShapeConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] type = find(rows, "druid.poly.shape.type");
    Assertions.assertEquals("AVAILABLE", type[12]);
    Assertions.assertEquals("square", type[9]);
    Assertions.assertEquals("circle", type[7]);
    Assertions.assertEquals(1L, type[10]);
    final Object[] side = find(rows, "druid.poly.shape.side");
    Assertions.assertEquals("AVAILABLE", side[12]);
    Assertions.assertEquals("PARENT_JSON", side[6]);
    Assertions.assertEquals("3", side[9]);
    Assertions.assertTrue(rows.stream().noneMatch(row -> "druid.poly.shape".equals(row[3])));
    Assertions.assertTrue(rows.stream().noneMatch(row -> "druid.poly.shape.radius".equals(row[3])));
  }

  /**
   * An interface without a type name property has no properties to list, so it is unsupported.
   */
  @Test
  public void testInterfaceWithoutTypeNameIsUnsupported()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.poly", ShapeConfig.class));
    injector.getInstance(ShapeConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.poly.task");
    Assertions.assertEquals("UNSUPPORTED", row[12]);
  }

  /**
   * Maps and Properties are shown as JSON text, with the values of sensitive keys masked in both the configured and
   * the effective value, at any depth.
   */
  @Test
  public void testMapsAreJsonWithSensitiveKeysMasked() throws Exception
  {
    properties.setProperty("druid.maps.context", "{\"priority\": 1, \"nested\": {\"secretKey\": \"s\", \"lane\": \"x\"}}");
    properties.setProperty("druid.maps.dbcp", "{\"password\": \"p\", \"maxTotal\": \"5\"}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.maps", MapsAndBeansConfig.class));
    injector.getInstance(MapsAndBeansConfig.class);
    final List<Object[]> rows = rows(provider(injector));

    final Object[] context = find(rows, "druid.maps.context");
    Assertions.assertEquals("AVAILABLE", context[12]);
    Assertions.assertEquals(1L, context[11]);
    Assertions.assertEquals(1L, context[10]);
    Assertions.assertEquals("{}", context[7]);
    final JsonNode expectedContext =
        mapper.readTree("{\"priority\": 1, \"nested\": {\"secretKey\": \"<masked>\", \"lane\": \"x\"}}");
    Assertions.assertEquals(expectedContext, mapper.readTree((String) context[8]));
    Assertions.assertEquals(expectedContext, mapper.readTree((String) context[9]));
    Assertions.assertFalse(java.util.Arrays.toString(context).contains("\"s\""));

    final Object[] dbcp = find(rows, "druid.maps.dbcp");
    Assertions.assertEquals("AVAILABLE", dbcp[12]);
    Assertions.assertEquals(1L, dbcp[11]);
    Assertions.assertEquals(
        mapper.readTree("{\"password\": \"<masked>\", \"maxTotal\": \"5\"}"),
        mapper.readTree((String) dbcp[9])
    );
    Assertions.assertFalse(java.util.Arrays.toString(dbcp).contains("\"p\""));
  }

  /**
   * DefaultQueryConfig keeps its context map as a QueryContext, which is written as the map through its JSON value.
   */
  @Test
  public void testValueWrittenThroughJsonValueIsJson() throws Exception
  {
    properties.setProperty("druid.query.default.context", "{\"priority\": 1, \"secretKey\": \"s\"}");
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.query.default", DefaultQueryConfig.class));
    injector.getInstance(DefaultQueryConfig.class);

    final Object[] context = find(rows(provider(injector)), "druid.query.default.context");
    Assertions.assertEquals("AVAILABLE", context[12]);
    Assertions.assertEquals("{}", context[7]);
    Assertions.assertEquals(
        mapper.readTree("{\"priority\": 1, \"secretKey\": \"<masked>\"}"),
        mapper.readTree((String) context[9])
    );
    Assertions.assertEquals(1L, context[10]);
    Assertions.assertEquals(1L, context[11]);
  }

  /**
   * A value written through its JSON value can combine its properties into one text.
   * If one of its properties is sensitive, its properties are copied and masked instead.
   */
  @Test
  public void testJsonValueIsNotUsedForValueHoldingSecrets() throws Exception
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.joined", JoinedSecretConfig.class));
    injector.getInstance(JoinedSecretConfig.class);

    final Object[] row = find(rows(provider(injector)), "druid.joined.values");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals(1L, row[11]);
    Assertions.assertEquals(
        mapper.readTree("[{\"user\": \"admin\", \"password\": \"<masked>\"}]"),
        mapper.readTree((String) row[9])
    );
    Assertions.assertFalse(Arrays.toString(row).contains("hunter2"));
  }

  /**
   * Collections of objects are shown as JSON text built from the objects' properties, with the type name of
   * polymorphic objects and the values of sensitive properties masked.
   */
  @Test
  public void testCollectionsOfObjectsAreJson() throws Exception
  {
    properties.setProperty(
        "druid.maps.locations",
        "[{\"path\": \"/data\", \"maxSize\": \"1GiB\", \"token\": \"t\"}]"
    );
    properties.setProperty("druid.maps.shapes", "[{\"type\": \"square\", \"side\": 2}, {\"type\": \"circle\"}]");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.maps", MapsAndBeansConfig.class));
    injector.getInstance(MapsAndBeansConfig.class);
    final List<Object[]> rows = rows(provider(injector));

    final Object[] locations = find(rows, "druid.maps.locations");
    Assertions.assertEquals("AVAILABLE", locations[12]);
    Assertions.assertEquals(1L, locations[11]);
    Assertions.assertEquals("[{\"path\":\"/data\",\"maxSize\":\"1GiB\",\"token\":\"<masked>\"}]", locations[8]);
    Assertions.assertEquals("[]", locations[7]);
    Assertions.assertEquals(1L, locations[10]);
    Assertions.assertEquals(
        mapper.readTree("[{\"path\": \"/data\", \"maxSize\": \"1.00 GiB\", \"token\": \"<masked>\"}]"),
        mapper.readTree((String) locations[9])
    );

    final Object[] shapes = find(rows, "druid.maps.shapes");
    Assertions.assertEquals("AVAILABLE", shapes[12]);
    Assertions.assertEquals(0L, shapes[11]);
    Assertions.assertEquals(
        mapper.readTree("[{\"type\": \"square\", \"side\": 2}, {\"type\": \"circle\", \"radius\": 1}]"),
        mapper.readTree((String) shapes[9])
    );
  }

  /**
   * A configuration class without properties has nothing to configure, so it has no rows.
   */
  @Test
  public void testConfigWithoutPropertiesHasNoRows()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.empty", EmptyConfig.class));
    injector.getInstance(EmptyConfig.class);
    Assertions.assertTrue(rows(provider(injector)).stream().noneMatch(row -> ((String) row[3]).startsWith("druid.empty")));
  }

  /**
   * A type that is read from a string, and has no properties, is shown as its text.
   */
  @Test
  public void testStringValuedTypeIsShownAsText()
  {
    properties.setProperty("druid.text.mode", "fast");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.text", TextConfig.class));
    injector.getInstance(TextConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.text.mode");
    Assertions.assertEquals(Mode.class.getName(), row[5]);
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("slow", row[7]);
    Assertions.assertEquals("fast", row[9]);
    Assertions.assertEquals(1L, row[10]);
  }

  /**
   * A property whose configuration class names its serializer is shown as the text the serializer writes, if that is
   * a scalar, and is unsupported otherwise.
   */
  @Test
  public void testPropertySerializerWritingScalarIsUsed()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.text", TextConfig.class));
    injector.getInstance(TextConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] level = find(rows, "druid.text.level");
    Assertions.assertEquals("AVAILABLE", level[12]);
    Assertions.assertEquals("LOW", level[7]);
    Assertions.assertEquals("LOW", level[9]);
    Assertions.assertEquals(0L, level[10]);
    Assertions.assertEquals("UNSUPPORTED", find(rows, "druid.text.objectLevel")[12]);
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

  /**
   * A sensitive property that is not set, and has no default, hides nothing, so it is not marked as redacted.
   */
  @Test
  public void testUnsetSensitivePropertyIsNotRedacted()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] password = find(rows, "druid.example.password");
    Assertions.assertEquals("AVAILABLE", password[12]);
    Assertions.assertEquals(0L, password[11]);
    Assertions.assertEquals(0L, password[10]);
    // A secret provider that is set by default still hides its value.
    Assertions.assertEquals(1L, find(rows, "druid.example.credentials")[11]);
  }

  /**
   * Empty sensitive values, such as an empty password or an empty set of keys, hide nothing.
   */
  @Test
  public void testEmptySensitiveValueIsNotRedacted()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.sensitive", SensitiveDefaultsConfig.class));
    injector.getInstance(SensitiveDefaultsConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    for (final String name : List.of("emptyPassword", "emptyKeys", "emptyToken")) {
      final Object[] row = find(rows, "druid.sensitive." + name);
      Assertions.assertEquals("AVAILABLE", row[12]);
      Assertions.assertEquals(0L, row[11]);
    }
    final Object[] password = find(rows, "druid.sensitive.password");
    Assertions.assertEquals(1L, password[11]);
    Assertions.assertNull(password[9]);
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
    // The values of sensitive keys of a map are masked, and the row is marked as redacted.
    final Object[] map = find(rows, "druid.example.options");
    Assertions.assertEquals("AVAILABLE", map[12]);
    Assertions.assertEquals("{\"password\":\"<masked>\"}", map[9]);
    Assertions.assertEquals(1L, map[11]);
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

  /**
   * A configured value that cannot be masked, such as JSON nested too deeply, is hidden, rather than shown as written.
   */
  @Test
  public void testConfiguredValueThatCannotBeMaskedIsHidden()
  {
    final String deep = "[".repeat(20) + "0" + "]".repeat(20);
    properties.setProperty("druid.maps.context", "{\"password\":\"s3cr3t\",\"deep\":" + deep + "}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.maps", MapsAndBeansConfig.class));
    injector.getInstance(MapsAndBeansConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.maps.context");
    Assertions.assertEquals("ERROR", row[12]);
    Assertions.assertNull(row[8]);
    Assertions.assertFalse(Arrays.toString(row).contains("s3cr3t"));
  }

  /**
   * Invalid JSON is hidden too, since it may hold the values of sensitive keys, even before the config is built.
   */
  @Test
  public void testInvalidConfiguredJsonIsHidden()
  {
    properties.setProperty("druid.maps.context", "{\"password\":\"s3cr3t\",");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.maps", MapsAndBeansConfig.class));
    final Object[] row = find(rows(provider(injector)), "druid.maps.context");
    Assertions.assertEquals("NOT_INITIALIZED", row[12]);
    Assertions.assertNull(row[8]);
  }

  /**
   * A serializer that a config names for a value holding secrets is not used, since it could write them.
   * The value's properties are listed instead, with the secret redacted.
   */
  @Test
  public void testSerializerIsNotUsedForValueHoldingSecrets()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.creds", SerializedCredentialsConfig.class));
    injector.getInstance(SerializedCredentialsConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> Arrays.toString(row).contains("s3cr3t")));
    Assertions.assertEquals("user", find(rows, "druid.creds.credentials.user")[9]);
    final Object[] password = find(rows, "druid.creds.credentials.password");
    Assertions.assertEquals(1L, password[11]);
    Assertions.assertNull(password[9]);
  }

  /**
   * A property whose type cannot be inspected is an error, while the other properties of the config are still listed.
   */
  @Test
  public void testFailingPropertyDoesNotHideOtherProperties()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.partly", PartlyBrokenConfig.class));
    injector.getInstance(PartlyBrokenConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals("ERROR", find(rows, "druid.partly.broken")[12]);
    Assertions.assertEquals("1", find(rows, "druid.partly.first")[9]);
    Assertions.assertEquals("2", find(rows, "druid.partly.last")[9]);
    Assertions.assertTrue(rows.stream().noneMatch(row -> "druid.partly".equals(row[3])));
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
    Assertions.assertTrue(rows(provider, List.of(new SelectorFilter("server", "other")), ALL_COLUMNS, 100).isEmpty());
    Assertions.assertTrue(rows(
        provider,
        List.of(new EqualityFilter("service_name", ColumnType.STRING, "broker", null)),
        ALL_COLUMNS,
        100
    ).isEmpty());
    Assertions.assertFalse(
        rows(provider, List.of(new SelectorFilter("service_name", "overlord")), ALL_COLUMNS, 100).isEmpty()
    );
    Assertions.assertFalse(
        rows(provider, List.of(new InDimFilter("service_name", Set.of("broker", "overlord"))), ALL_COLUMNS, 100)
            .isEmpty()
    );
  }

  /**
   * The row group is refilled for each group of rows, so rows split across small groups must equal rows read in one
   * group, and the properties are read again on each pass.
   */
  @Test
  public void testRowsSplitAcrossRowGroups()
  {
    properties.setProperty("druid.example.threads", "7");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final ConfigurationTableDataProvider provider = provider(injector);

    final List<Object[]> expected = rows(provider, List.of(), ALL_COLUMNS, 1000);
    Assertions.assertTrue(expected.size() > 2);
    final List<Object[]> split = rows(provider, List.of(), ALL_COLUMNS, 2);
    Assertions.assertEquals(expected.size(), split.size());
    for (int i = 0; i < expected.size(); i++) {
      Assertions.assertArrayEquals(expected.get(i), split.get(i));
    }

    final Iterable<SystemTableRowGroup> groups = provider.getRowGroups(List.of(), ALL_COLUMNS, 1000);
    Assertions.assertEquals(1, Iterables.size(groups));
    Assertions.assertEquals(1, Iterables.size(groups));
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

  private static List<Object[]> rows(
      final ConfigurationTableDataProvider provider,
      final SystemTableColumnSelection columns
  )
  {
    return rows(provider, List.of(), columns, 100);
  }

  private static List<Object[]> rows(
      final ConfigurationTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    final List<Object[]> rows = new ArrayList<>();
    SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, maxRows), columns).forEach(rows::add);
    return rows;
  }

  private static SystemTableColumnSelection columns(final Set<String> queriedColumns)
  {
    return SystemTableColumnSelection.of(ConfigurationTableDescriptor.ROW_SIGNATURE, queriedColumns, Set.of());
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

  public static class SensitiveDefaultsConfig
  {
    @JsonProperty
    private final PasswordProvider emptyPassword = new DefaultPasswordProvider("");
    @JsonProperty
    private final Set<String> emptyKeys = Set.of();
    @JsonProperty
    private final String emptyToken = "";
    @JsonProperty
    private final PasswordProvider password = new DefaultPasswordProvider("secret");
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

  public static class GetterHolderConfig
  {
    @JsonProperty
    private final GetterNestedConfig holder = new GetterNestedConfig(null);
  }

  public static class GetterNestedConfig
  {
    private final NestedConfig nested;

    @JsonCreator
    public GetterNestedConfig(@JsonProperty("nested") @Nullable final NestedConfig nested)
    {
      this.nested = nested == null ? new NestedConfig() : nested;
    }

    @JsonProperty
    public NestedConfig getNested()
    {
      return nested;
    }
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type", defaultImpl = Circle.class)
  @JsonSubTypes({
      @JsonSubTypes.Type(value = Circle.class, name = "circle"),
      @JsonSubTypes.Type(value = Square.class, name = "square")
  })
  public interface Shape
  {
  }

  public static class Circle implements Shape
  {
    @JsonProperty
    private final int radius = 1;
  }

  public static class Square implements Shape
  {
    @JsonProperty
    private int side = 1;
  }

  public static class ShapeConfig
  {
    @JsonProperty
    private final Shape shape = new Circle();
    @JsonProperty
    private final Runnable task = () -> {};
  }

  public static class Location
  {
    @JsonProperty
    private String path;
    @JsonProperty
    private HumanReadableBytes maxSize;
    @JsonProperty
    private String token;
  }

  public static class MapsAndBeansConfig
  {
    @JsonProperty
    private final Map<String, Object> context = new HashMap<>();
    @JsonProperty
    private final Properties dbcp = new Properties();
    @JsonProperty
    private final List<Location> locations = List.of();
    @JsonProperty
    private final List<Shape> shapes = List.of();
  }

  public static class JoinedSecretConfig
  {
    @JsonProperty
    private final List<JoinedSecret> values = List.of(new JoinedSecret("admin", "hunter2"));
  }

  public static class JoinedSecret
  {
    @JsonProperty
    private final String user;
    @JsonProperty
    private final String password;

    @JsonCreator
    public JoinedSecret(@JsonProperty("user") final String user, @JsonProperty("password") final String password)
    {
      this.user = user;
      this.password = password;
    }

    @JsonValue
    public String asText()
    {
      return user + ":" + password;
    }
  }

  public static class EmptyConfig
  {
    public static final int CONSTANT = 1;
  }

  public interface Mode
  {
    @JsonCreator
    static Mode fromString(final String name)
    {
      return new NamedMode(name);
    }
  }

  public static class NamedMode implements Mode
  {
    private final String name;

    NamedMode(final String name)
    {
      this.name = name;
    }

    @Override
    public boolean equals(final Object o)
    {
      return o instanceof NamedMode && ((NamedMode) o).name.equals(name);
    }

    @Override
    public int hashCode()
    {
      return name.hashCode();
    }

    @Override
    public String toString()
    {
      return name;
    }
  }

  /**
   * A third-party value without properties, like Jetty's UriCompliance.
   */
  public static class Level
  {
    private final String name;

    Level(final String name)
    {
      this.name = name;
    }

    public String getName()
    {
      return name;
    }
  }

  public static class LevelSerializer extends JsonSerializer<Level>
  {
    @Override
    public void serialize(final Level value, final JsonGenerator gen, final SerializerProvider serializers)
        throws IOException
    {
      gen.writeString(value.getName());
    }
  }

  public static class LevelDeserializer extends JsonDeserializer<Level>
  {
    @Override
    public Level deserialize(final JsonParser p, final DeserializationContext ctxt) throws IOException
    {
      return new Level(p.getValueAsString());
    }
  }

  public static class LevelObjectSerializer extends JsonSerializer<Level>
  {
    @Override
    public void serialize(final Level value, final JsonGenerator gen, final SerializerProvider serializers)
        throws IOException
    {
      gen.writeStartObject();
      gen.writeStringField("name", value.getName());
      gen.writeEndObject();
    }
  }

  public static class Credentials
  {
    @JsonProperty
    private String user = "user";
    @JsonProperty
    private String password = "s3cr3t";

    @Override
    public String toString()
    {
      return user + ":" + password;
    }
  }

  public static class SerializedCredentialsConfig
  {
    @JsonProperty
    @JsonSerialize(using = ToStringSerializer.class)
    private final Credentials credentials = new Credentials();
  }

  /**
   * A serializer that cannot be created, since it has no constructor without arguments.
   */
  public static class UncreatableSerializer extends JsonSerializer<Level>
  {
    public UncreatableSerializer(final String name)
    {
    }

    @Override
    public void serialize(final Level value, final JsonGenerator gen, final SerializerProvider serializers)
    {
      throw new UnsupportedOperationException();
    }
  }

  public static class PartlyBrokenConfig
  {
    @JsonProperty
    private final int first = 1;
    @JsonProperty
    @JsonSerialize(using = UncreatableSerializer.class)
    @JsonDeserialize(using = LevelDeserializer.class)
    private final Level broken = new Level("LOW");
    @JsonProperty
    private final int last = 2;
  }

  public static class TextConfig
  {
    @JsonProperty
    private final Mode mode = new NamedMode("slow");
    @JsonProperty
    @JsonSerialize(using = LevelSerializer.class)
    @JsonDeserialize(using = LevelDeserializer.class)
    private final Level level = new Level("LOW");
    @JsonProperty
    @JsonSerialize(using = LevelObjectSerializer.class)
    @JsonDeserialize(using = LevelDeserializer.class)
    private final Level objectLevel = new Level("LOW");
  }

  public static class NestedConfig
  {
    @JsonProperty("renamed")
    private final String value = "default";
  }
}
