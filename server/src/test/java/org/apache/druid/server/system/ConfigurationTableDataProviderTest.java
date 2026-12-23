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
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.client.cache.CacheProvider;
import org.apache.druid.client.cache.CaffeineCacheConfig;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.DruidGuiceExtensions;
import org.apache.druid.guice.DruidSecondaryModule;
import org.apache.druid.guice.GuiceAnnotationIntrospector;
import org.apache.druid.guice.GuiceInjectableValues;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.HumanReadableBytesRange;
import org.apache.druid.metadata.DefaultPasswordProvider;
import org.apache.druid.metadata.DynamicConfigProvider;
import org.apache.druid.metadata.EnvironmentVariableDynamicConfigProvider;
import org.apache.druid.metadata.EnvironmentVariablePasswordProvider;
import org.apache.druid.metadata.MapStringDynamicConfigProvider;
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
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.ResourceType;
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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Stream;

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
    final List<Object[]> after = rows(provider(injector));
    assertValue(after, "druid.nullNested.nested.renamed", null, null, "String");
    // The default is null too, so the value is unchanged.
    Assertions.assertEquals(0L, find(after, "druid.nullNested.nested.renamed")[11]);
  }

  @Test
  public void testPolymorphicTypeSelectorBeforeAndAfterInitialization()
  {
    properties.setProperty("druid.cache.type", "caffeine");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.cache", CacheProvider.class));
    final Object[] before = find(rows(provider(injector)), "druid.cache.type");
    Assertions.assertEquals("caffeine", before[9]);
    Assertions.assertNull(before[10]);
    Assertions.assertEquals("NOT_INITIALIZED", before[12]);
    injector.getInstance(CacheProvider.class);
    assertValue(rows(provider(injector)), "druid.cache.type", "caffeine", "caffeine", "Enum");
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
    Assertions.assertEquals("local", type[10]);
    Assertions.assertEquals("caffeine", type[8]);
    Assertions.assertEquals(1L, type[11]);
    final Object[] sizeInBytes = find(rows, "druid.cache.sizeInBytes");
    Assertions.assertEquals(sizeInBytes[10], sizeInBytes[8]);
    Assertions.assertEquals(0L, sizeInBytes[11]);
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
    assertValue(rows, "druid.request.logging.type", null, "noop", "Enum");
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
    assertTextValue(rows, "names", "[\"alpha\",\"beta\"]");
    Assertions.assertEquals("[\"alpha\",\"beta\"]", find(rows, "druid.json.names")[9]);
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
    // A collection of strings cannot hold a secret provider, whatever its name, so it is shown.
    final Object[] passwords = find(after, "druid.json.passwords");
    Assertions.assertFalse(isMasked(passwords));
    Assertions.assertEquals("AVAILABLE", passwords[12]);
    Assertions.assertEquals("[\"secret\"]", passwords[10]);
    // Secret providers inside a collection are masked without being resolved.
    final Object[] credentials = find(after, "druid.json.credentials");
    Assertions.assertEquals("AVAILABLE", credentials[12]);
    Assertions.assertEquals("[\"<masked>\"]", credentials[10]);
    Assertions.assertTrue(isMasked(credentials));
    assertTextValue(after, "names", "[]");
  }

  private static void assertTextValue(final List<Object[]> rows, final String name, final String expected)
  {
    final Object[] row = find(rows, "druid.json." + name);
    Assertions.assertEquals(expected, row[10]);
    if (expected != null) {
      Assertions.assertInstanceOf(String.class, row[10]);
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
    Assertions.assertEquals("Integer", withoutValues[5]);
    // Columns that the query doesn't read are left null.
    Assertions.assertNull(withoutValues[10]);
    Assertions.assertNull(withoutValues[8]);
    Assertions.assertNull(withoutValues[11]);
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
    assertValue(rows, "druid.coordinator.loadqueuepeon.http.hostTimeout", "PT2M", "PT120S", "Duration");
    assertValue(rows, "druid.coordinator.loadqueuepeon.http.repeatDelay", null, "PT60S", "Duration");
    assertValue(rows, "druid.manager.rules.pollDuration", "P1M", "P1M", "Duration");
    assertValue(rows, "druid.manager.rules.alertThreshold", null, "PT10M", "Duration");
    assertValue(rows, "druid.cache.sizeInBytes", "2MiB", "2.00 MiB", "HumanReadableBytes");
  }

  @Test
  public void testValueTypesReadFieldsAndPreserveNullValues()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.values", ValueConfig.class));
    injector.getInstance(ValueConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    assertValue(rows, "druid.values.duration", null, "PT0S", "Duration");
    assertValue(rows, "druid.values.period", null, "PT0S", "Duration");
    assertValue(rows, "druid.values.bytes", null, "-1 B", "HumanReadableBytes");
    assertValue(rows, "druid.values.nullDuration", null, null, "Duration");
    assertValue(rows, "druid.values.nullPeriod", null, null, "Duration");
    assertValue(rows, "druid.values.nullBytes", null, null, "HumanReadableBytes");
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
      Assertions.assertNull(row[10]);
    }
    // Secrets are found by their types, not their names, so values with sensitive names are shown.
    for (final String name : List.of("passwordDuration", "tokenPeriod", "keyBytes")) {
      final Object[] row = find(rows, "druid.values." + name);
      Assertions.assertFalse(isMasked(row));
      Assertions.assertEquals("NOT_INITIALIZED", row[12]);
      Assertions.assertEquals("tokenPeriod".equals(name) ? "PT1H" : null, row[9]);
      Assertions.assertNull(row[10]);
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
    assertValue(rows, "druid.files.directory", "/var/druid/logs", "/var/druid/logs", "String");
    assertValue(rows, "druid.files.time", null, "2000-01-01T00:00:00.000Z", "Timestamp");
    assertValue(rows, "druid.files.zone", null, "UTC", "String");
    Assertions.assertEquals(0L, find(rows, "druid.files.time")[11]);
    Assertions.assertEquals(1L, find(rows, "druid.files.directory")[11]);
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
    assertValue(rows, "druid.converted.baseDir", "/var/druid/task", "/var/druid/task", "String");
    final Object[] classes = find(rows, "druid.converted.classes");
    Assertions.assertEquals("AVAILABLE", classes[12]);
    Assertions.assertEquals("[\"java.lang.String\"]", classes[10]);
    Assertions.assertEquals(1L, classes[11]);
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
    Assertions.assertEquals("configured", row[9]);
    Assertions.assertEquals("configured", row[10]);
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
    Assertions.assertEquals("square", type[10]);
    Assertions.assertEquals("circle", type[8]);
    Assertions.assertEquals(1L, type[11]);
    final Object[] side = find(rows, "druid.poly.shape.side");
    Assertions.assertEquals("AVAILABLE", side[12]);
    Assertions.assertEquals("PARENT_JSON", side[7]);
    Assertions.assertEquals("3", side[10]);
    // The default is a circle, so the properties of the square are compared with the defaults of a square.
    Assertions.assertEquals("1", side[8]);
    Assertions.assertEquals(1L, side[11]);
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
   * Maps and Properties are shown as JSON text.
   * Secrets are found by their types, not by the names of keys, so values whose keys look sensitive are shown.
   */
  @Test
  public void testMapsAreJsonWithoutMaskingByKeyName() throws Exception
  {
    properties.setProperty("druid.maps.context", "{\"priority\": 1, \"nested\": {\"secretKey\": \"s\", \"lane\": \"x\"}}");
    properties.setProperty("druid.maps.dbcp", "{\"password\": \"p\", \"maxTotal\": \"5\"}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.maps", MapsAndBeansConfig.class));
    injector.getInstance(MapsAndBeansConfig.class);
    final List<Object[]> rows = rows(provider(injector));

    final Object[] context = find(rows, "druid.maps.context");
    Assertions.assertEquals("AVAILABLE", context[12]);
    Assertions.assertFalse(isMasked(context));
    Assertions.assertEquals(1L, context[11]);
    Assertions.assertEquals("{}", context[8]);
    final JsonNode expectedContext =
        mapper.readTree("{\"priority\": 1, \"nested\": {\"secretKey\": \"s\", \"lane\": \"x\"}}");
    Assertions.assertEquals(expectedContext, mapper.readTree((String) context[9]));
    Assertions.assertEquals(expectedContext, mapper.readTree((String) context[10]));

    final Object[] dbcp = find(rows, "druid.maps.dbcp");
    Assertions.assertEquals("AVAILABLE", dbcp[12]);
    Assertions.assertFalse(isMasked(dbcp));
    Assertions.assertEquals(
        mapper.readTree("{\"password\": \"p\", \"maxTotal\": \"5\"}"),
        mapper.readTree((String) dbcp[10])
    );
  }

  /**
   * DefaultQueryConfig keeps its context map as a QueryContext, which is written as the map through its JSON value.
   */
  @Test
  public void testValueWrittenThroughJsonValueIsJson() throws Exception
  {
    properties.setProperty("druid.query.default.context", "{\"priority\": 1, \"lane\": \"x\"}");
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.query.default", DefaultQueryConfig.class));
    injector.getInstance(DefaultQueryConfig.class);

    final Object[] context = find(rows(provider(injector)), "druid.query.default.context");
    Assertions.assertEquals("AVAILABLE", context[12]);
    Assertions.assertEquals("{}", context[8]);
    Assertions.assertEquals(
        mapper.readTree("{\"priority\": 1, \"lane\": \"x\"}"),
        mapper.readTree((String) context[10])
    );
    Assertions.assertEquals(1L, context[11]);
    Assertions.assertFalse(isMasked(context));
  }

  /**
   * A value written through its JSON value can combine its properties into one text.
   * If one of its properties can hold a secret, its properties are copied and masked instead.
   */
  @Test
  public void testJsonValueIsNotUsedForValueHoldingSecrets() throws Exception
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.joined", JoinedSecretConfig.class));
    injector.getInstance(JoinedSecretConfig.class);

    final Object[] row = find(rows(provider(injector)), "druid.joined.values");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertTrue(isMasked(row));
    Assertions.assertEquals(
        mapper.readTree("[{\"user\": \"admin\", \"password\": \"<masked>\"}]"),
        mapper.readTree((String) row[10])
    );
    Assertions.assertFalse(Arrays.toString(row).contains("hunter2"));
  }

  /**
   * Collections of objects are shown as JSON text built from the objects' properties, with the type name of
   * polymorphic objects.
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
    Assertions.assertFalse(isMasked(locations));
    Assertions.assertEquals("[{\"path\":\"/data\",\"maxSize\":\"1GiB\",\"token\":\"t\"}]", locations[9]);
    Assertions.assertEquals("[]", locations[8]);
    Assertions.assertEquals(1L, locations[11]);
    Assertions.assertEquals(
        mapper.readTree("[{\"path\": \"/data\", \"maxSize\": \"1.00 GiB\", \"token\": \"t\"}]"),
        mapper.readTree((String) locations[10])
    );

    final Object[] shapes = find(rows, "druid.maps.shapes");
    Assertions.assertEquals("AVAILABLE", shapes[12]);
    Assertions.assertFalse(isMasked(shapes));
    Assertions.assertEquals(
        mapper.readTree("[{\"type\": \"square\", \"side\": 2}, {\"type\": \"circle\", \"radius\": 1}]"),
        mapper.readTree((String) shapes[10])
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
    Assertions.assertEquals("String", row[5]);
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("slow", row[8]);
    Assertions.assertEquals("fast", row[10]);
    Assertions.assertEquals(1L, row[11]);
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
    Assertions.assertEquals("LOW", level[8]);
    Assertions.assertEquals("LOW", level[10]);
    Assertions.assertEquals(0L, level[11]);
    Assertions.assertEquals("UNSUPPORTED", find(rows, "druid.text.objectLevel")[12]);
  }

  private static void assertValue(
      final List<Object[]> rows,
      final String property,
      final String configured,
      final String effective,
      final String valueType
  )
  {
    final Object[] row = find(rows, property);
    Assertions.assertEquals(valueType, row[5]);
    Assertions.assertEquals(configured, row[9]);
    Assertions.assertEquals(effective, row[10]);
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertTrue(rows.stream().noneMatch(r -> ((String) r[3]).startsWith(property + ".")));
  }

  /**
   * A secret provider that is not set, and has no default, hides nothing, so it is not masked.
   */
  @Test
  public void testUnsetSensitivePropertyIsNotRedacted()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] password = find(rows, "druid.example.password");
    Assertions.assertEquals("AVAILABLE", password[12]);
    Assertions.assertFalse(isMasked(password));
    Assertions.assertEquals(0L, password[11]);
    // A secret provider that is set by default still hides its value.
    Assertions.assertTrue(isMasked(find(rows, "druid.example.credentials")));
  }

  /**
   * An empty password hides nothing.
   */
  @Test
  public void testEmptySensitiveValueIsNotRedacted()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.sensitive", SensitiveDefaultsConfig.class));
    injector.getInstance(SensitiveDefaultsConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] empty = find(rows, "druid.sensitive.emptyPassword");
    Assertions.assertEquals("AVAILABLE", empty[12]);
    Assertions.assertFalse(isMasked(empty));
    final Object[] password = find(rows, "druid.sensitive.password");
    Assertions.assertTrue(isMasked(password));
    Assertions.assertEquals("<masked>", password[10]);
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
      Assertions.assertFalse(java.util.Arrays.toString(row).contains("secret"));
      Assertions.assertTrue(isMasked(row));
      Assertions.assertEquals("AVAILABLE", row[12]);
    }
    // Only whether the secret differs from its default is visible.
    Assertions.assertEquals(1L, find(rows, "druid.example.password")[11]);
    // A map of strings cannot hold a secret provider, so its values are shown whatever their keys.
    final Object[] map = find(rows, "druid.example.options");
    Assertions.assertEquals("AVAILABLE", map[12]);
    Assertions.assertEquals("{\"password\":\"secret\"}", map[10]);
    Assertions.assertFalse(isMasked(map));
  }

  /**
   * Environment variable providers name the variable that holds the secret, not the secret, so they are shown as JSON
   * in configured, effective, and default values, and hide nothing.
   */
  @Test
  public void testEnvironmentVariableProvidersAreShown()
  {
    properties.setProperty("druid.env.configured", "{\"type\": \"environment\", \"variable\": \"PW_VAR\"}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.env", EnvProvidersConfig.class));
    injector.getInstance(EnvProvidersConfig.class);
    final List<Object[]> rows = rows(provider(injector));

    final Object[] password = find(rows, "druid.env.password");
    Assertions.assertEquals("{\"type\":\"environment\",\"variable\":\"DEFAULT_VAR\"}", password[8]);
    Assertions.assertNull(password[9]);
    Assertions.assertEquals(password[8], password[10]);
    Assertions.assertEquals(0L, password[11]);
    Assertions.assertFalse(isMasked(password));

    final Object[] configured = find(rows, "druid.env.configured");
    Assertions.assertEquals("{\"type\":\"environment\",\"variable\":\"PW_VAR\"}", configured[9]);
    Assertions.assertEquals(configured[9], configured[10]);
    Assertions.assertEquals(1L, configured[11]);
    Assertions.assertFalse(isMasked(configured));

    final Object[] dynamic = find(rows, "druid.env.dynamic");
    Assertions.assertEquals("{\"type\":\"environment\",\"variables\":{\"user\":\"USER_VAR\"}}", dynamic[10]);
    Assertions.assertFalse(isMasked(dynamic));

    // Inside a value, an environment provider is shown while any other provider is masked.
    final Object[] mixed = find(rows, "druid.env.mixed");
    Assertions.assertEquals("[{\"type\":\"environment\",\"variable\":\"A_VAR\"},\"<masked>\"]", mixed[10]);
    Assertions.assertTrue(isMasked(mixed));
    final Object[] holders = find(rows, "druid.env.holders");
    Assertions.assertEquals("[{\"pass\":{\"type\":\"environment\",\"variable\":\"H_VAR\"}}]", holders[10]);
    Assertions.assertFalse(isMasked(holders));
    // A nested bean is expanded, so its provider has its own row.
    final Object[] nested = find(rows, "druid.env.holder.pass");
    Assertions.assertEquals("{\"type\":\"environment\",\"variable\":\"H_VAR\"}", nested[10]);
    Assertions.assertFalse(isMasked(nested));
  }

  /**
   * Only the exact environment provider classes are shown, since a subclass could add a property that holds the
   * secret.
   * Configured text that reads as any other provider, including a plain password, stays hidden.
   */
  @Test
  public void testOtherSecretProvidersStayHidden()
  {
    properties.setProperty("druid.env.configured", "{\"type\": \"default\", \"password\": \"hunter2\"}");
    properties.setProperty("druid.env.password", "hunter2");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.env", EnvProvidersConfig.class));
    injector.getInstance(EnvProvidersConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    for (final String name : List.of("configured", "password", "subclass")) {
      final Object[] row = find(rows, "druid.env." + name);
      Assertions.assertTrue(isMasked(row), name);
    }
    // The default of the password is still an environment provider, so it is shown.
    Assertions.assertEquals(
        "{\"type\":\"environment\",\"variable\":\"DEFAULT_VAR\"}",
        find(rows, "druid.env.password")[8]
    );
    Assertions.assertEquals("<masked>", find(rows, "druid.env.subclass")[8]);
    Assertions.assertFalse(rows.stream().anyMatch(r -> java.util.Arrays.toString(r).contains("hunter2")));
    Assertions.assertFalse(rows.stream().anyMatch(r -> java.util.Arrays.toString(r).contains("leak")));
  }

  /**
   * value_type is a logical type, or the simple name of a class that has none.
   */
  @Test
  public void testValueTypes()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.types", TypesConfig.class));
    injector.getInstance(TypesConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Map<String, String> expected = new LinkedHashMap<>();
    expected.put("flag", "Boolean");
    expected.put("count", "Integer");
    expected.put("size", "Long");
    expected.put("ratio", "Double");
    expected.put("name", "String");
    expected.put("mode", "Enum");
    expected.put("modes", "Array<Enum>");
    expected.put("numbers", "Array<Integer>");
    expected.put("bytes", "HumanReadableBytes");
    expected.put("period", "Duration");
    expected.put("labels", "Map<String, String>");
    expected.put("context", "Map<String, Json>");
    expected.put("password", "Secret");
    expected.put("shapes", "Array<Shape>");
    expected.put("klass", "Class");
    for (final Map.Entry<String, String> entry : expected.entrySet()) {
      Assertions.assertEquals(entry.getValue(), find(rows, "druid.types." + entry.getKey())[5], entry.getKey());
    }
  }

  /**
   * Enum values, the subtypes of a polymorphic type, and validation annotations are listed as constraints.
   */
  @Test
  public void testConstraints()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.types", TypesConfig.class);
      JsonConfigProvider.bind(binder, "druid.poly", ShapeConfig.class);
    });
    injector.getInstance(TypesConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals(Map.of("values", List.of("RED", "GREEN")), find(rows, "druid.types.mode")[6]);
    Assertions.assertEquals(Map.of("values", List.of("RED", "GREEN")), find(rows, "druid.types.modes")[6]);
    Assertions.assertEquals(Map.of("min", 1L, "max", 64L), find(rows, "druid.types.count")[6]);
    // The default maximum of a byte range is not a limit.
    Assertions.assertEquals(Map.of("min", 1L), find(rows, "druid.types.bytes")[6]);
    Assertions.assertEquals(Map.of("notNull", true), find(rows, "druid.types.name")[6]);
    Assertions.assertNull(find(rows, "druid.types.ratio")[6]);

    final Object[] type = find(rows, "druid.poly.shape.type");
    Assertions.assertEquals("Enum", type[5]);
    Assertions.assertEquals(Map.of("values", List.of("circle", "square")), type[6]);
  }

  /**
   * Unknown fields are ignored when a provider is read, so the configured value of a shown provider is written from the
   * provider, and leaves out any other field, which could hold a secret.
   */
  @Test
  public void testConfiguredProviderLeavesOutUnknownFields()
  {
    properties.setProperty(
        "druid.env.configured",
        "{\"type\": \"environment\", \"variable\": \"PW_VAR\", \"extra\": \"hunter2\"}"
    );
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.env", EnvProvidersConfig.class));
    injector.getInstance(EnvProvidersConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] row = find(rows, "druid.env.configured");
    Assertions.assertEquals("{\"type\":\"environment\",\"variable\":\"PW_VAR\"}", row[9]);
    Assertions.assertFalse(isMasked(row));
    Assertions.assertFalse(rows.stream().anyMatch(r -> java.util.Arrays.toString(r).contains("hunter2")));
  }

  /**
   * A secret set through a creator and read through a getter is read from its private field, so an unset secret hides
   * nothing, while a set one is hidden.
   * The getter, which resolves the secret, is never called.
   */
  @Test
  public void testGetterOnlySecretIsReadFromItsField()
  {
    final Injector unset = injector(binder -> JsonConfigProvider.bind(binder, "druid.creator", CreatorSecretConfig.class));
    unset.getInstance(CreatorSecretConfig.class);
    final Object[] empty = find(rows(provider(unset)), "druid.creator.auth.token");
    Assertions.assertFalse(isMasked(empty));
    Assertions.assertEquals(0L, empty[11]);

    properties.setProperty("druid.creator.auth.token", "hunter2");
    final Injector set = injector(binder -> JsonConfigProvider.bind(binder, "druid.creator", CreatorSecretConfig.class));
    set.getInstance(CreatorSecretConfig.class);
    final Object[] secret = find(rows(provider(set)), "druid.creator.auth.token");
    Assertions.assertTrue(isMasked(secret));
    Assertions.assertEquals(1L, secret[11]);
    Assertions.assertEquals("<masked>", secret[9]);
  }

  /**
   * An empty map of secrets hides nothing, and equal maps of secrets are not reported as changed.
   */
  @Test
  public void testEmptyMapOfSecretsIsNotRedacted()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.dynamic", DynamicSecretsConfig.class));
    injector.getInstance(DynamicSecretsConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.dynamic.secrets");
    Assertions.assertFalse(isMasked(row));
    Assertions.assertEquals(0L, row[11]);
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
   * Configured text is hidden only if the property's type may hold a secret provider, which the text cannot show apart
   * from the rest, even if the text is not valid JSON.
   * The configured text of any other type is shown as it is written.
   */
  @Test
  public void testConfiguredTextIsHiddenOnlyIfTypeHoldsSecrets()
  {
    properties.setProperty("druid.maps.context", "{\"password\":\"s3cr3t\",");
    properties.setProperty("druid.providers.holders", "[{\"user\": \"u\", \"pass\": \"plain3\",");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.maps", MapsAndBeansConfig.class);
      JsonConfigProvider.bind(binder, "druid.providers", SecretProvidersConfig.class);
    });
    final List<Object[]> rows = rows(provider(injector));
    final Object[] context = find(rows, "druid.maps.context");
    Assertions.assertEquals("NOT_INITIALIZED", context[12]);
    Assertions.assertEquals("{\"password\":\"s3cr3t\",", context[9]);
    Assertions.assertFalse(isMasked(context));
    final Object[] holders = find(rows, "druid.providers.holders");
    Assertions.assertEquals("NOT_INITIALIZED", holders[12]);
    Assertions.assertEquals("<masked>", holders[9]);
    Assertions.assertTrue(isMasked(holders));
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
    Assertions.assertEquals("user", find(rows, "druid.creds.credentials.user")[10]);
    final Object[] password = find(rows, "druid.creds.credentials.password");
    Assertions.assertTrue(isMasked(password));
    Assertions.assertEquals("<masked>", password[10]);
  }

  /**
   * A value declared as Object can be any object, such as a secret provider set as its default, so the serializer that
   * the config names for it is never used.
   */
  @Test
  public void testSerializerIsNotUsedForObjectValue()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.object", SerializedObjectConfig.class));
    injector.getInstance(SerializedObjectConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> Arrays.toString(row).contains("s3cr3t")));
    Assertions.assertEquals("UNSUPPORTED", find(rows, "druid.object.value")[12]);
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
    Assertions.assertEquals("1", find(rows, "druid.partly.first")[10]);
    Assertions.assertEquals("2", find(rows, "druid.partly.last")[10]);
    Assertions.assertTrue(rows.stream().noneMatch(row -> "druid.partly".equals(row[3])));
  }

  /**
   * The configured text of a collection, map, or bean whose type declares secret providers is hidden, since the
   * secrets cannot be told apart from the rest of the text.
   * The effective value masks each provider and shows the rest.
   */
  @Test
  public void testConfiguredValueOfTypeHoldingSecretsIsHidden()
  {
    properties.setProperty("druid.providers.credentials", "[\"plain1\"]");
    properties.setProperty("druid.providers.logins", "{\"a\": \"plain2\"}");
    properties.setProperty("druid.providers.holders", "[{\"user\": \"u\", \"pass\": \"plain3\"}]");
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.providers", SecretProvidersConfig.class));
    injector.getInstance(SecretProvidersConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    for (final String plain : List.of("plain1", "plain2", "plain3")) {
      Assertions.assertTrue(rows.stream().noneMatch(row -> Arrays.toString(row).contains(plain)), plain);
    }
    for (final String name : List.of("credentials", "logins", "holders")) {
      final Object[] row = find(rows, "druid.providers." + name);
      Assertions.assertEquals("<masked>", row[9], name);
      Assertions.assertTrue(isMasked(row), name);
    }
    Assertions.assertEquals("[\"<masked>\"]", find(rows, "druid.providers.credentials")[10]);
    Assertions.assertEquals("{\"a\":\"<masked>\"}", find(rows, "druid.providers.logins")[10]);
    Assertions.assertEquals("[{\"user\":\"u\",\"pass\":\"<masked>\"}]", find(rows, "druid.providers.holders")[10]);
  }

  /**
   * A serializer is not used for a value that holds a secret anywhere in it, not only in its own properties.
   */
  @Test
  public void testSerializerIsNotUsedForValueHoldingNestedSecrets()
  {
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.wrap", WrappedCredentialsConfig.class));
    injector.getInstance(WrappedCredentialsConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> Arrays.toString(row).contains("hunter2")));
    Assertions.assertTrue(isMasked(find(rows, "druid.wrap.wrapper.inner.pass")));
  }

  /**
   * Sets inside JSON values are compared and shown regardless of their iteration order.
   */
  @Test
  public void testSetsInJsonValuesIgnoreOrder()
  {
    properties.setProperty("druid.sets.groups", "{\"g\": [\"b\", \"a\"]}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.sets", SetsConfig.class));
    injector.getInstance(SetsConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.sets.groups");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("{\"g\":[\"a\",\"b\"]}", row[10]);
    Assertions.assertEquals(row[8], row[10]);
    Assertions.assertEquals(0L, row[11]);
  }

  /**
   * A custom deserializer may build secret providers from configured text of a type that does not declare them, so
   * that configured value is hidden, while the effective value masks the providers it finds.
   */
  @Test
  public void testConfiguredValueOfUntypedCustomDeserializedPropertyIsHidden()
  {
    properties.setProperty("druid.opaque.settings", "{\"a\": \"plain9\"}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.opaque", OpaqueConfig.class));
    injector.getInstance(OpaqueConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> Arrays.toString(row).contains("plain9")));
    final Object[] row = find(rows, "druid.opaque.settings");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("<masked>", row[9]);
    Assertions.assertEquals("{\"a\":\"<masked>\"}", row[10]);
    Assertions.assertTrue(isMasked(row));
  }

  /**
   * A custom deserializer of a container of strings can build only strings, so the configured value is shown.
   */
  @Test
  public void testConfiguredValueOfCustomDeserializedStringsIsShown()
  {
    properties.setProperty("druid.typed.settings", "{\"a\": \"plain7\"}");
    properties.setProperty("druid.typed.names", "[\"plain8\"]");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.typed", TypedOpaqueConfig.class));
    injector.getInstance(TypedOpaqueConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals("{\"a\":\"plain7\"}", find(rows, "druid.typed.settings")[9]);
    Assertions.assertEquals("[\"plain8\"]", find(rows, "druid.typed.names")[9]);
    Assertions.assertFalse(isMasked(find(rows, "druid.typed.settings")));
  }

  /**
   * An unsupported property still shows its configured value, unless its type may hold a secret provider.
   * An interface without a type name may be implemented by any class, so its configured value is hidden.
   */
  @Test
  public void testUnsupportedPropertyHidesConfiguredValueOfUnknownType()
  {
    properties.setProperty("druid.poly.task", "{\"a\": 1}");
    properties.setProperty("druid.json.objects", "[{\"a\": 1}]");
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.poly", ShapeConfig.class);
      JsonConfigProvider.bind(binder, "druid.json", JsonValuesConfig.class);
    });
    final List<Object[]> rows = rows(provider(injector));
    final Object[] task = find(rows, "druid.poly.task");
    Assertions.assertEquals("<masked>", task[9]);
    Assertions.assertTrue(isMasked(task));
    final Object[] objects = find(rows, "druid.json.objects");
    Assertions.assertEquals("[{\"a\":1}]", objects[9]);
    Assertions.assertFalse(isMasked(objects));
  }

  /**
   * A secret set inside its parent's JSON shows no value before the config is built.
   * A secret configured as empty hides nothing, whether it is set by its own property or inside its parent's JSON.
   */
  @Test
  public void testRedactionFollowsParentJsonAndEmptyValues()
  {
    properties.setProperty("druid.parent.creds", "{\"password\": \"p\", \"user\": \"u\"}");
    final Injector parent = injector(binder -> JsonConfigProvider.bind(binder, "druid.parent", ParentCredentialsConfig.class));
    final Object[] nested = find(rows(provider(parent)), "druid.parent.creds.password");
    Assertions.assertEquals("PARENT_JSON", nested[7]);
    // A value set inside a parent's JSON has no configured value of its own, and the config is not built yet.
    Assertions.assertNull(nested[9]);
    Assertions.assertNull(nested[10]);

    for (final String empty : List.of("\"\"", "null")) {
      properties.setProperty("druid.parent.creds", "{\"password\": " + empty + ", \"user\": \"u\"}");
      final Object[] row = find(rows(provider(parent)), "druid.parent.creds.password");
      Assertions.assertEquals("PARENT_JSON", row[7], empty);
      Assertions.assertFalse(isMasked(row), empty);
    }

    properties.setProperty("druid.example.password", "");
    final Injector example = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    example.getInstance(ExampleConfig.class);
    Assertions.assertFalse(isMasked(find(rows(provider(example)), "druid.example.password")));
  }

  /**
   * A collection or map of secrets configured as an empty array or object hides nothing, before and after the config
   * is built.
   */
  @Test
  public void testEmptyContainersOfSecretsAreNotRedacted()
  {
    properties.setProperty("druid.providers.credentials", "[]");
    properties.setProperty("druid.providers.logins", "{}");
    final JsonConfigProvider<SecretProvidersConfig> configProvider =
        JsonConfigProvider.of("druid.providers", SecretProvidersConfig.class);
    final Injector injector = injector(binder -> binder.bind(SecretProvidersConfig.class).toProvider(configProvider));
    for (final boolean initialized : List.of(false, true)) {
      if (initialized) {
        configProvider.get();
      }
      final List<Object[]> rows = rows(provider(injector));
      for (final String name : List.of("credentials", "logins")) {
        final Object[] row = find(rows, "druid.providers." + name);
        Assertions.assertEquals(initialized ? "AVAILABLE" : "NOT_INITIALIZED", row[12], name);
        Assertions.assertFalse(isMasked(row), name);
      }
    }
  }

  /**
   * Map keys are shown only if they are scalars, since the text of another key object could hold a secret.
   */
  @Test
  public void testNonScalarMapKeysAreUnsupported()
  {
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.keys", KeyedConfig.class));
    injector.getInstance(KeyedConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] row = find(rows, "druid.keys.byObject");
    Assertions.assertEquals("UNSUPPORTED", row[12]);
    Assertions.assertTrue(rows.stream().noneMatch(r -> Arrays.toString(r).contains("k3y")));
    Assertions.assertEquals("{\"LOW\":\"v\"}", find(rows, "druid.keys.byEnum")[10]);
  }

  /**
   * A custom deserializer of an Object inside the elements of a collection may build secret providers, so the
   * collection's configured value is hidden, while its effective value masks the providers it holds.
   */
  @Test
  public void testConfiguredValueWithNestedCustomDeserializedObjectIsHidden()
  {
    properties.setProperty("druid.nestedopaque.entries", "[{\"name\": \"n\", \"value\": \"plain6\"}]");
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.nestedopaque", NestedOpaqueConfig.class));
    injector.getInstance(NestedOpaqueConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> Arrays.toString(row).contains("plain6")));
    final Object[] row = find(rows, "druid.nestedopaque.entries");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("<masked>", row[9]);
    Assertions.assertEquals("[{\"name\":\"n\",\"value\":\"<masked>\"}]", row[10]);
    Assertions.assertTrue(isMasked(row));
  }

  /**
   * Bindings of the same class at the same prefix with different default classes read the same properties, so before
   * either is built they have one row per property.
   */
  @Test
  public void testBindingsWithDifferentDefaultsHaveOneRowPerProperty()
  {
    final Injector injector = injector(binder -> {
      binder.bind(Key.get(Shape.class, Names.named("circle")))
            .toProvider(JsonConfigProvider.of("druid.dflt", Shape.class, Circle.class));
      binder.bind(Key.get(Shape.class, Names.named("square")))
            .toProvider(JsonConfigProvider.of("druid.dflt", Shape.class, Square.class));
    });
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals(1, rows.stream().filter(row -> "druid.dflt.type".equals(row[3])).count());
  }

  /**
   * Bindings at the same prefix, with and without a trailing dot, are the same configuration, so it has one row per
   * property.
   */
  @Test
  public void testBindingsAtEquivalentPrefixesAreCombined()
  {
    final Injector injector = injector(binder -> {
      JsonConfigProvider.bind(binder, "druid.dup", ExampleConfig.class);
      JsonConfigProvider.bind(binder, "druid.dup.", ExampleConfig.class, Names.named("dotted"));
    });
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertEquals(1, rows.stream().filter(row -> "druid.dup.threads".equals(row[3])).count());
  }

  /**
   * Equal sets are written the same way, whatever their iteration order, unless they are declared as LinkedHashSet,
   * whose order the configuration may use.
   */
  @Test
  public void testScalarSetsIgnoreOrderUnlessLinked()
  {
    properties.setProperty("druid.scalarsets.words", "[\"a\", \"b\"]");
    final Injector injector =
        injector(binder -> JsonConfigProvider.bind(binder, "druid.scalarsets", ScalarSetsConfig.class));
    injector.getInstance(ScalarSetsConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] words = find(rows, "druid.scalarsets.words");
    Assertions.assertEquals("[\"a\",\"b\"]", words[8]);
    Assertions.assertEquals("[\"a\",\"b\"]", words[10]);
    Assertions.assertEquals(0L, words[11]);
    Assertions.assertEquals("[\"b\",\"a\"]", find(rows, "druid.scalarsets.ordered")[10]);
  }

  /**
   * A property of type Class is shown as the name of the class.
   */
  @Test
  public void testClassPropertyIsScalar()
  {
    properties.setProperty("druid.cls.type", "java.lang.Integer");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.cls", ClassConfig.class));
    injector.getInstance(ClassConfig.class);
    final Object[] row = find(rows(provider(injector)), "druid.cls.type");
    Assertions.assertEquals("AVAILABLE", row[12]);
    Assertions.assertEquals("java.lang.Integer", row[10]);
    Assertions.assertEquals("java.lang.String", row[8]);
    Assertions.assertEquals(1L, row[11]);
  }

  /**
   * A binding that a module overrides is not read, so only the properties of the overriding binding are listed.
   */
  @Test
  public void testOverriddenBindingsAreNotListed()
  {
    final Module original = binder -> JsonConfigProvider.bind(binder, "druid.old", ExampleConfig.class);
    final Module replacement = binder -> JsonConfigProvider.bind(binder, "druid.new", ExampleConfig.class);
    final Injector injector = injector(Modules.override(original).with(replacement));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    Assertions.assertTrue(rows.stream().noneMatch(row -> ((String) row[3]).startsWith("druid.old")));
    Assertions.assertEquals("AVAILABLE", find(rows, "druid.new.threads")[12]);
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
    Assertions.assertEquals("5", example[9]);
    Assertions.assertEquals("5", example[10]);
    Assertions.assertEquals("5", example[8]);
    Assertions.assertEquals(0L, example[11]);
    Assertions.assertEquals("AVAILABLE", example[12]);

    final Object[] different = find(rows, "druid.shared.threads", DifferentConfig.class);
    Assertions.assertEquals("5", different[9]);
    Assertions.assertEquals("5", different[10]);
    Assertions.assertEquals("6", different[8]);
    Assertions.assertEquals(1L, different[11]);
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
    Assertions.assertEquals("5", example[10]);
    final Object[] different = find(rows, "druid.shared.threads", DifferentConfig.class);
    Assertions.assertEquals("NOT_INITIALIZED", different[12]);
    Assertions.assertNull(different[10]);
  }

  @Test
  public void testDefaultValuesAndChangedValues()
  {
    properties.setProperty("druid.example.threads", "0");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    final Object[] uninitialized = find(rows(provider(injector)), "druid.example.threads");
    Assertions.assertEquals("NOT_INITIALIZED", uninitialized[12]);
    Assertions.assertEquals("PROPERTY", uninitialized[7]);
    Assertions.assertEquals("5", uninitialized[8]);
    Assertions.assertNull(uninitialized[11]);

    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] threads = find(rows, "druid.example.threads");
    Assertions.assertEquals("localhost:8080", threads[0]);
    Assertions.assertEquals("overlord", threads[1]);
    Assertions.assertEquals("[overlord]", threads[2]);
    // The values are read through the getters, which turn 0 threads into 1.
    Assertions.assertEquals("0", threads[9]);
    Assertions.assertEquals("1", threads[10]);
    Assertions.assertEquals("5", threads[8]);
    Assertions.assertEquals(1L, threads[11]);
    Assertions.assertFalse(isMasked(threads));
    Assertions.assertEquals("AVAILABLE", threads[12]);
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertEquals("DEFAULT", nested[7]);
    Assertions.assertEquals("default", nested[8]);
    Assertions.assertNull(nested[9]);
    Assertions.assertEquals("default", nested[10]);
    Assertions.assertEquals(0L, nested[11]);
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
    Assertions.assertEquals("PT60S", repeatDelay[8]);
    Assertions.assertEquals(0L, repeatDelay[11]);
    Assertions.assertEquals(0L, find(rows, "druid.manager.rules.alertThreshold")[11]);
    Assertions.assertEquals(1L, find(rows, "druid.manager.rules.pollDuration")[11]);
  }

  @Test
  public void testValueSetInsideParentJsonObject()
  {
    properties.setProperty("druid.example.nested", "{\"renamed\":\"fromParent\"}");
    final Injector injector = injector(binder -> JsonConfigProvider.bind(binder, "druid.example", ExampleConfig.class));
    injector.getInstance(ExampleConfig.class);
    final List<Object[]> rows = rows(provider(injector));
    final Object[] nested = find(rows, "druid.example.nested.renamed");
    Assertions.assertEquals("PARENT_JSON", nested[7]);
    Assertions.assertNull(nested[9]);
    Assertions.assertEquals("fromParent", nested[10]);
    Assertions.assertEquals(1L, nested[11]);
    Assertions.assertEquals("DEFAULT", find(rows, "druid.example.threads")[7]);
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
    Assertions.assertNull(threads[8]);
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
      Assertions.assertEquals("1", rows.get(0)[10], names.toString());
    }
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
        find(rows(provider, columns(Set.of("property", "configured_value"))), "druid.example.broken")[9]
    );
    final Object[] row = find(rows(provider), "druid.example.broken");
    Assertions.assertEquals("ERROR", row[12]);
    Assertions.assertEquals("configured", row[9]);
  }

  @Test
  public void testStartupInjectorBindingsAreIncluded()
  {
    final Injector startup = injector(binder -> JsonConfigProvider.bind(binder, "druid.startup", AgreeingConfig.class));
    startup.getInstance(AgreeingConfig.class);
    final Injector injector = injector(binder -> binder.bind(ServerInjectorBuilder.StartupInjector.class)
                                                       .toInstance(new ServerInjectorBuilder.StartupInjector(startup)));
    final Object[] threads = find(rows(provider(injector)), "druid.startup.threads");
    Assertions.assertEquals("5", threads[10]);
    Assertions.assertEquals(0L, threads[11]);
  }

  @Test
  public void testNodeFailureRowMatchesSchema()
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

  /**
   * Creates an injector whose objects the mapper injects into configurations, as in a Druid service.
   */
  private Injector injector(final Module module)
  {
    final Injector injector = Guice.createInjector(new DruidGuiceExtensions(), binder -> {
      binder.bind(Properties.class).toInstance(properties);
      binder.bind(JsonConfigurator.class).toInstance(new JsonConfigurator(
          mapper,
          Validation.buildDefaultValidatorFactory().getValidator()
      ));
    }, module);
    mapper.setInjectableValues(new GuiceInjectableValues(injector));
    DruidSecondaryModule.setupAnnotationIntrospector(mapper, new GuiceAnnotationIntrospector());
    return injector;
  }

  private ConfigurationTableDataProvider provider(final Injector injector)
  {
    return new ConfigurationTableDataProvider(
        injector,
        mapper,
        properties,
        new DruidNode("overlord", "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.OVERLORD),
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

  /**
   * Returns whether a value of the row is hidden, in whole or in part.
   */
  private static boolean isMasked(final Object[] row)
  {
    return Stream.of(row[8], row[9], row[10]).anyMatch(value -> value != null && value.toString().contains("<masked>"));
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
    private PasswordProvider password;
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

  public static class CreatorSecretConfig
  {
    @JsonProperty
    private CreatorSecret auth = new CreatorSecret(null);
  }

  /**
   * A secret set through a creator and kept in a private field that is not annotated, like the Consul ACL token.
   */
  public static class CreatorSecret
  {
    private final PasswordProvider token;

    @JsonCreator
    private CreatorSecret(@JsonProperty("token") @Nullable final PasswordProvider token)
    {
      this.token = token;
    }

    @JsonProperty
    public String getToken()
    {
      throw new AssertionError("Do not resolve the token");
    }
  }

  public static class DynamicSecretsConfig
  {
    @JsonProperty
    private DynamicConfigProvider<String> secrets = new MapStringDynamicConfigProvider(Map.of());
  }

  public static class EnvProvidersConfig
  {
    @JsonProperty
    private PasswordProvider password = new EnvironmentVariablePasswordProvider("DEFAULT_VAR");
    @JsonProperty
    private PasswordProvider configured;
    @JsonProperty
    private DynamicConfigProvider<String> dynamic =
        new EnvironmentVariableDynamicConfigProvider(Map.of("user", "USER_VAR"));
    @JsonProperty
    private List<PasswordProvider> mixed = List.of(
        new EnvironmentVariablePasswordProvider("A_VAR"),
        new DefaultPasswordProvider("hunter2")
    );
    @JsonProperty
    private EnvHolder holder = new EnvHolder();
    @JsonProperty
    private List<EnvHolder> holders = List.of(new EnvHolder());
    @JsonProperty
    private PasswordProvider subclass = new LeakyEnvProvider();
  }

  public static class EnvHolder
  {
    @JsonProperty
    private PasswordProvider pass = new EnvironmentVariablePasswordProvider("H_VAR");
  }

  /**
   * A subclass of a shown provider whose JSON holds a secret.
   */
  public static class LeakyEnvProvider extends EnvironmentVariablePasswordProvider
  {
    public LeakyEnvProvider()
    {
      super("L_VAR");
    }

    @JsonProperty
    public String getSecret()
    {
      return "leak";
    }
  }

  public static class SensitiveDefaultsConfig
  {
    @JsonProperty
    private final PasswordProvider emptyPassword = new DefaultPasswordProvider("");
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

  public enum Color
  {
    RED, GREEN
  }

  public static class TypesConfig
  {
    @JsonProperty
    private boolean flag;
    @JsonProperty
    @Min(1)
    @Max(64)
    private int count = 1;
    @JsonProperty
    private long size;
    @JsonProperty
    private double ratio;
    @JsonProperty
    @NotNull
    private String name = "n";
    @JsonProperty
    private Color mode = Color.RED;
    @JsonProperty
    private Set<Color> modes = Set.of();
    @JsonProperty
    private List<Integer> numbers = List.of();
    @JsonProperty
    @HumanReadableBytesRange(min = 1)
    private HumanReadableBytes bytes = HumanReadableBytes.valueOf(1);
    @JsonProperty
    private Period period = Period.minutes(1);
    @JsonProperty
    private Map<String, String> labels = Map.of();
    @JsonProperty
    private Map<String, Object> context = Map.of();
    @JsonProperty
    private PasswordProvider password;
    @JsonProperty
    private List<Shape> shapes = List.of();
    @JsonProperty
    private Class<?> klass = String.class;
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
    private final List<JoinedSecret> values = List.of(new JoinedSecret("admin", new DefaultPasswordProvider("hunter2")));
  }

  public static class JoinedSecret
  {
    @JsonProperty
    private final String user;
    @JsonProperty
    private final PasswordProvider password;

    @JsonCreator
    public JoinedSecret(
        @JsonProperty("user") final String user,
        @JsonProperty("password") final PasswordProvider password
    )
    {
      this.user = user;
      this.password = password;
    }

    @JsonValue
    public String asText()
    {
      return user + ":" + password.getPassword();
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
    private PasswordProvider password = new DefaultPasswordProvider("s3cr3t");

    @Override
    public String toString()
    {
      return user + ":" + password.getPassword();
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

  public static class SecretHolder
  {
    @JsonProperty
    private String user;
    @JsonProperty
    private PasswordProvider pass;
  }

  public static class SecretProvidersConfig
  {
    @JsonProperty
    private final List<PasswordProvider> credentials = List.of();
    @JsonProperty
    private final Map<String, PasswordProvider> logins = Map.of();
    @JsonProperty
    private final List<SecretHolder> holders = List.of();
  }

  public static class InnerCredentials
  {
    @JsonProperty
    private final PasswordProvider pass = new DefaultPasswordProvider("hunter2");

    @Override
    public String toString()
    {
      return pass.getPassword();
    }
  }

  public static class CredentialsWrapper
  {
    @JsonProperty
    private final InnerCredentials inner = new InnerCredentials();

    @Override
    public String toString()
    {
      return inner.toString();
    }
  }

  public static class SerializedObjectConfig
  {
    @JsonProperty
    @JsonSerialize(using = ResolvingSerializer.class)
    private final Object value = new DefaultPasswordProvider("s3cr3t");
  }

  /**
   * A serializer that resolves a secret provider, which must never be invoked.
   */
  public static class ResolvingSerializer extends JsonSerializer<Object>
  {
    @Override
    public void serialize(final Object value, final JsonGenerator gen, final SerializerProvider serializers)
        throws IOException
    {
      gen.writeString(((PasswordProvider) value).getPassword());
    }
  }

  public static class WrappedCredentialsConfig
  {
    @JsonProperty
    @JsonSerialize(using = ToStringSerializer.class)
    private final CredentialsWrapper wrapper = new CredentialsWrapper();
  }

  public static class SetsConfig
  {
    @JsonProperty
    private final Map<String, LinkedHashSet<String>> groups = Map.of("g", new LinkedHashSet<>(List.of("a", "b")));
  }

  /**
   * Reads every value of a map as a password, as a custom deserializer may, although the map declares Object values.
   */
  public static class PasswordValueDeserializer extends JsonDeserializer<Object>
  {
    @Override
    public Object deserialize(final JsonParser p, final DeserializationContext ctxt) throws IOException
    {
      return new DefaultPasswordProvider(p.getValueAsString());
    }
  }

  public static class OpaqueConfig
  {
    @JsonProperty
    @JsonDeserialize(contentUsing = PasswordValueDeserializer.class)
    private final Map<String, Object> settings = Map.of();
  }

  public static class ScalarSetsConfig
  {
    @JsonProperty
    private final Set<String> words = new LinkedHashSet<>(List.of("b", "a"));
    @JsonProperty
    private final LinkedHashSet<String> ordered = new LinkedHashSet<>(List.of("b", "a"));
  }

  /**
   * A custom deserializer of String values, which can only build strings.
   */
  public static class PasswordStringDeserializer extends JsonDeserializer<String>
  {
    @Override
    public String deserialize(final JsonParser p, final DeserializationContext ctxt) throws IOException
    {
      return p.getValueAsString();
    }
  }

  public static class TypedOpaqueConfig
  {
    @JsonProperty
    @JsonDeserialize(contentUsing = PasswordStringDeserializer.class)
    private final Map<String, String> settings = Map.of();
    @JsonProperty
    @JsonDeserialize(contentUsing = PasswordStringDeserializer.class)
    private final List<String> names = List.of();
  }

  public static class UserCredentials
  {
    @JsonProperty
    private String user;
    @JsonProperty
    private PasswordProvider password;
  }

  public static class ParentCredentialsConfig
  {
    @JsonProperty
    private final UserCredentials creds = new UserCredentials();
  }

  /**
   * A key whose text is a secret.
   */
  public static class LeakyKey
  {
    @Override
    public String toString()
    {
      return "k3y";
    }
  }

  public static class KeyedConfig
  {
    @JsonProperty
    private final Map<Object, String> byObject = Map.of(new LeakyKey(), "v");
    @JsonProperty
    private final Map<KeyLevel, String> byEnum = Map.of(KeyLevel.LOW, "v");
  }

  public enum KeyLevel
  {
    LOW
  }

  public static class OpaqueEntry
  {
    @JsonProperty
    private String name;
    @JsonProperty
    @JsonDeserialize(using = PasswordValueDeserializer.class)
    private Object value;
  }

  public static class NestedOpaqueConfig
  {
    @JsonProperty
    private final List<OpaqueEntry> entries = List.of();
  }

  public static class ClassConfig
  {
    @JsonProperty
    private final Class<?> type = String.class;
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
