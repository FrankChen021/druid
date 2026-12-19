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

package org.apache.druid.server.system.table;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.BeanProperty;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.introspect.AnnotatedMember;
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.util.ClassUtil;
import com.fasterxml.jackson.databind.util.TokenBuffer;
import com.google.inject.Binding;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.spi.InstanceBinding;
import com.google.inject.spi.ProviderInstanceBinding;
import jakarta.validation.Validator;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.metadata.DefaultPasswordProvider;
import org.apache.druid.metadata.DynamicConfigProvider;
import org.apache.druid.metadata.PasswordProvider;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.SensitiveProperties;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Discovers installed JsonConfigProvider bindings without provisioning them.
 * Scalar values are read from the already initialized objects, including collections of scalars.
 * Secret providers are never invoked, and neither are object serializers, except a serializer that a configuration
 * class names for a property whose value is neither a container nor holds secrets, which is used only if it writes a
 * scalar.
 * Configured values are shown only with the values of sensitive keys masked, or not at all if they cannot be masked.
 * Default values come from building each configuration class with no properties set, with injection limited to
 * objects that already exist or are free to create.
 */
public class ConfigurationTableDataProvider implements SystemTableDataProvider
{
  public static final String AVAILABLE = "AVAILABLE";
  public static final String UNSUPPORTED = "UNSUPPORTED";
  public static final String NOT_INITIALIZED = "NOT_INITIALIZED";
  public static final String ERROR = "ERROR";
  public static final String SOURCE_DEFAULT = "DEFAULT";
  public static final String SOURCE_PROPERTY = "PROPERTY";
  public static final String SOURCE_PARENT_JSON = "PARENT_JSON";

  /**
   * Statuses from the lowest to the highest precedence.
   * A row whose values are affected by several conditions has the status with the highest precedence.
   */
  private static final List<String> STATUS_PRECEDENCE =
      List.of(AVAILABLE, UNSUPPORTED, NOT_INITIALIZED, ERROR);
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of("server", "service_name");
  private static final String MASK = "<masked>";
  private static final int MAX_JSON_DEPTH = 16;
  /**
   * Columns that depend on the effective or default values of the properties.
   * The values are read through the config objects' getters, collections are serialized as JSON, and defaults are
   * built, only when one of these columns is read.
   * Reading a value can fail, which makes the row an error, so the status columns also depend on the values.
   * A row is marked as redacted only if it hides a value, so is_redacted also depends on the values.
   */
  private static final List<String> VALUE_COLUMNS =
      List.of("effective_value", "default_value", "is_changed", "is_redacted", "status", "error_message");

  private final Injector injector;
  private final ObjectMapper mapper;
  private final ObjectMapper accessorMapper;
  private final Properties properties;
  private final DruidNode node;
  private final String nodeRoles;
  private final SensitiveProperties sensitiveProperties;
  private final Validator validator;
  private final Map<DefaultKey, DefaultConfig> defaults = new ConcurrentHashMap<>();

  @Inject
  public ConfigurationTableDataProvider(
      final Injector injector,
      final ObjectMapper mapper,
      final Properties properties,
      @Self final DruidNode node,
      @Self final Set<NodeRole> nodeRoles,
      final SensitiveProperties sensitiveProperties,
      final Validator validator
  )
  {
    this.injector = injector;
    this.mapper = mapper;
    if (!(mapper instanceof JsonMapper jsonMapper)) {
      throw DruidException.defensive("Expected a JsonMapper, but got [%s]", mapper.getClass().getName());
    }
    this.accessorMapper = jsonMapper.rebuild()
                                    .enable(MapperFeature.AUTO_DETECT_GETTERS, MapperFeature.AUTO_DETECT_IS_GETTERS)
                                    .visibility(PropertyAccessor.GETTER, JsonAutoDetect.Visibility.PUBLIC_ONLY)
                                    .visibility(PropertyAccessor.IS_GETTER, JsonAutoDetect.Visibility.PUBLIC_ONLY)
                                    .build();
    this.properties = properties;
    this.node = node;
    this.nodeRoles = nodeRoles.stream().map(NodeRole::getJsonName).sorted().toList().toString();
    this.sensitiveProperties = sensitiveProperties;
    this.validator = validator;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Returns the configuration properties of this service, written directly into row groups.
   * The properties are inspected each time the result is iterated, not when this method is called.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return () -> new RowGroupIterator(
        readRows(filters, columns),
        new SystemTableRowGroup(columns.getRowSignature(), maxRows),
        columns,
        node.getHostAndPortToUse(),
        node.getServiceName(),
        nodeRoles
    );
  }

  /**
   * Returns the configuration properties of this service, ordered by property and then by configuration class.
   * The effective and default values of the properties are read only if the query reads a column that depends on
   * them.
   */
  private List<PropertyRow> readRows(final List<Filter> filters, final SystemTableColumnSelection columns)
  {
    // Access is checked when the query is authorized, with the descriptor's row authorizer.
    final Map<String, Set<String>> stringValues = SystemTableStringFilters.getStringValues(filters);
    if (!matches(stringValues.get("server"), node.getHostAndPortToUse())
        || !matches(stringValues.get("service_name"), node.getServiceName())) {
      return List.of();
    }
    final boolean readValues = VALUE_COLUMNS.stream().anyMatch(columns::isRead);

    final List<PropertyRow> rows = new ArrayList<>();
    for (final JsonConfigProvider<?> provider : getConfigProviders()) {
      final Object config = provider.getInitializedConfig();
      final Class<?> configClass = config == null ? provider.getConfigClass() : config.getClass();
      final String base = provider.getPropertyBase();
      final String prefix = base.endsWith(".") ? base.substring(0, base.length() - 1) : base;
      final Inspection inspection = new Inspection(rows, prefix, configClass.getName(), readValues);
      try {
        final TypeSerializer typeSerializer = findTypePropertySerializer(provider.getConfigClass());
        final String typeId = typeSerializer == null || config == null
                              ? null
                              : typeSerializer.getTypeIdResolver().idFromValue(config);
        final DefaultConfig defaultConfig =
            readValues ? getDefaultConfig(provider, prefix, typeSerializer, typeId) : DefaultConfig.UNKNOWN;
        // The type property is compared with the default of the configuration as a whole, while the other
        // properties are compared with the defaults of the selected type.
        inspection.rootTypeDefault = readValues && typeId != null
                                     ? getDefaultConfig(provider, prefix, typeSerializer, null)
                                     : defaultConfig;
        appendProperties(
            inspection,
            prefix,
            config,
            defaultConfig,
            provider.getConfigClass(),
            config == null ? NOT_INITIALIZED : AVAILABLE
        );
      }
      catch (final JsonProcessingException | RuntimeException | LinkageError e) {
        // A configuration class of an extension can fail to link if an optional dependency is missing.
        rows.add(new PropertyRow(
            prefix,
            configClass.getName(),
            null,
            valueSource(prefix, prefix),
            ERROR,
            "Unable to inspect configuration"
        ));
      }
    }
    // Different configuration classes can read the same property, such as druid.storage.storageDirectory, which is
    // read by the configurations of both local and HDFS deep storage.
    // Each class has its own row, so the rows are ordered by property and then by class.
    rows.sort(
        Comparator.comparing((PropertyRow row) -> row.property)
                  .thenComparing(row -> row.configClass, Comparator.nullsFirst(Comparator.naturalOrder()))
    );
    return rows;
  }

  /**
   * Returns one provider for each configuration that the bindings read.
   * The same class can be bound at the same prefix under several annotations, such as {@code DruidHttpClientConfig}
   * at druid.broker.http for both {@code @Client} and {@code @EscalatedClient}.
   * Such providers build equal objects from the same properties, so only one of them is inspected.
   * A provider whose object has been created is preferred, so a binding that is never injected does not hide the
   * values of one that is.
   */
  private Collection<JsonConfigProvider<?>> getConfigProviders()
  {
    final Map<ProviderKey, JsonConfigProvider<?>> providers = new LinkedHashMap<>();
    for (final Binding<?> binding : getBindings()) {
      if (binding instanceof ProviderInstanceBinding<?> providerBinding
          && providerBinding.getUserSuppliedProvider() instanceof JsonConfigProvider<?> provider) {
        providers.merge(
            new ProviderKey(provider.getPropertyBase(), provider.getConfigClass(), provider.getDefaultClass()),
            provider,
            (kept, other) -> kept.getInitializedConfig() == null && other.getInitializedConfig() != null ? other : kept
        );
      }
    }
    return providers.values();
  }

  /**
   * Returns the final bindings of the service injector, followed by those of the startup injector, which holds the
   * configurations used to load extensions and modules.
   * Module declarations are not inspected, so overridden providers do not appear in the catalog.
   */
  private Collection<Binding<?>> getBindings()
  {
    final Map<Key<?>, Binding<?>> bindings = new LinkedHashMap<>();
    for (final Injector root : getInjectors()) {
      for (Injector current = root; current != null; current = current.getParent()) {
        current.getAllBindings().forEach(bindings::putIfAbsent);
      }
    }
    return bindings.values();
  }

  private List<Injector> getInjectors()
  {
    final Binding<ServerInjectorBuilder.StartupInjector> startup =
        injector.getExistingBinding(Key.get(ServerInjectorBuilder.StartupInjector.class));
    if (startup instanceof InstanceBinding<ServerInjectorBuilder.StartupInjector> instance) {
      return List.of(injector, instance.getInstance().getInjector());
    }
    return List.of(injector);
  }

  private void appendProperties(
      final Inspection inspection,
      final String prefix,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final Class<?> declaredType,
      final String valueStatus
  ) throws JsonProcessingException
  {
    final Class<?> type = config == null ? declaredType : config.getClass();
    // The default can be read through the accessors of the inspected type only if it has that type.
    final DefaultConfig typeDefault = defaultConfig.value == null || type.isInstance(defaultConfig.value)
                                      ? defaultConfig
                                      : DefaultConfig.UNKNOWN;
    final List<BeanPropertyDefinition> definitions = mapper.getDeserializationConfig()
        .introspect(mapper.constructType(type)).findProperties().stream()
        .filter(BeanPropertyDefinition::couldDeserialize).toList();
    if (!inspection.ancestors.add(type)) {
      inspection.rows.add(
          inspection.unsupported(prefix, type.getTypeName(), valueStatus, valueSource(inspection, prefix))
      );
      return;
    }
    try {
      final TypeSerializer typeSerializer = findTypePropertySerializer(declaredType);
      if (typeSerializer != null
          && definitions.stream().noneMatch(p -> p.getName().equals(typeSerializer.getPropertyName()))) {
        // The type is compared with the default whatever its type, unlike the properties of the selected type.
        appendTypeProperty(inspection, prefix, config, defaultConfig, typeSerializer, valueStatus);
      }
      // A configuration class without properties, such as TopNQueryConfig, has nothing to configure, so it has no rows.
      // A nested object without properties has a value that cannot be shown, so it is unsupported.
      if (definitions.isEmpty() && typeSerializer == null && !prefix.equals(inspection.rootPrefix)) {
        inspection.rows.add(
            inspection.unsupported(prefix, type.getTypeName(), valueStatus, valueSource(inspection, prefix))
        );
      }
      final Map<String, AnnotatedMember> getters = findGetters(type);
      for (final BeanPropertyDefinition property : definitions) {
        final String name = prefix + "." + property.getName();
        final JavaType propertyType = property.getPrimaryType();
        final Class<?> rawType = propertyType.getRawClass();
        final String valueSource = valueSource(inspection, name);
        final AnnotatedMember member = property.getPrimaryMember();
        final JsonProperty annotation = member == null ? null : member.getAnnotation(JsonProperty.class);
        if (isHidden(name)
            || PasswordProvider.class.isAssignableFrom(rawType)
            || DynamicConfigProvider.class.isAssignableFrom(rawType)
            || (annotation != null && annotation.access() == JsonProperty.Access.WRITE_ONLY)) {
          inspection.rows.add(redacted(inspection, property, name, valueSource, config, typeDefault, valueStatus));
          continue;
        }

        // Every step that inspects the property's type can fail, so it is inside the try, which turns a failure into
        // an error row for this property only.
        try {
          final boolean scalar = isScalar(rawType) || isStringValued(rawType);
          final boolean scalarCollection = (rawType.isArray() || Collection.class.isAssignableFrom(rawType))
                                           && propertyType.getContentType() != null
                                           && isScalar(propertyType.getContentType().getRawClass());
          // A serializer that the configuration class names for the property, such as the one that writes the name
          // of druid.server.http.uriCompliance, is used only if it writes a scalar.
          // A container, or a value that holds secrets, is never passed to a serializer, which could reveal them.
          final JsonSerializer<Object> namedSerializer = scalar || scalarCollection || propertyType.isContainerType()
                                                         ? null
                                                         : findPropertySerializer(property, getters);
          final JsonSerializer<Object> serializer =
              namedSerializer == null || holdsSecrets(name, propertyType) ? null : namedSerializer;
          // Maps and collections of objects are shown as JSON text, built only from their scalar values, with the
          // values of sensitive keys masked, so custom serializers, which may resolve credentials, are never invoked.
          final boolean container = !scalar && !scalarCollection && serializer == null
                                    && propertyType.isContainerType();
          // An interface is inspected only if Jackson selects its implementation by a type name property, such as
          // druid.indexing.formats.indexSpec.segmentLoader.type, so its properties are those of the selected type.
          if (!scalar && !scalarCollection && !container && serializer == null
              && (rawType == Object.class || (rawType.isInterface() && findTypePropertySerializer(rawType) == null))) {
            inspection.rows.add(inspection.unsupported(name, propertyType.toCanonical(), valueStatus, valueSource));
            continue;
          }
          if (scalar || scalarCollection || serializer != null) {
            final AnnotatedMember accessor = getters.getOrDefault(property.getInternalName(), property.getAccessor());
            inspection.rows.add(
                scalarProperty(
                    inspection,
                    name,
                    propertyType,
                    valueSource,
                    accessor,
                    config,
                    typeDefault,
                    valueStatus,
                    serializer
                )
            );
          } else if (container) {
            final AnnotatedMember accessor = getters.getOrDefault(property.getInternalName(), property.getAccessor());
            inspection.rows.add(
                jsonProperty(inspection, name, propertyType, valueSource, accessor, config, typeDefault, valueStatus)
            );
          } else {
            // A nested config is read even when no value column is, to list its properties.
            // Some configs keep a nested config in a field that is not annotated, and expose it only through an
            // annotated getter, such as IndexSpec.getAutoColumnFormatSpec().
            final AnnotatedMember accessor = property.getField() != null
                                             ? property.getField()
                                             : getters.get(property.getInternalName());
            if (accessor != null) {
              accessor.fixAccess(true);
            }
            appendProperties(
                inspection,
                name,
                config == null || accessor == null ? null : accessor.getValue(config),
                readDefault(accessor, typeDefault),
                rawType,
                accessor == null ? worse(valueStatus, UNSUPPORTED) : valueStatus
            );
          }
        }
        catch (final UnsupportedValueException e) {
          final PropertyRow row = inspection.unsupported(name, propertyType.toCanonical(), valueStatus, valueSource);
          setMaskedConfigured(row, name);
          inspection.rows.add(row);
        }
        catch (final JsonProcessingException | RuntimeException | LinkageError e) {
          final PropertyRow row = new PropertyRow(
              name,
              inspection.configClass,
              propertyType.toCanonical(),
              valueSource,
              ERROR,
              "Unable to read configuration property"
          );
          // The configured value does not depend on reading the property, so it does not change with the columns
          // that are read.
          // It is masked like any configured value, since it may be JSON that holds the values of sensitive keys.
          setMaskedConfigured(row, name);
          inspection.rows.add(row);
        }
      }
    }
    finally {
      inspection.ancestors.remove(type);
    }
  }

  /**
   * Adds the row of a Jackson name-based type selector, such as druid.cache.type, which is not a bean property.
   */
  private void appendTypeProperty(
      final Inspection inspection,
      final String prefix,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final TypeSerializer typeSerializer,
      final String valueStatus
  )
  {
    final String name = prefix + "." + typeSerializer.getPropertyName();
    final PropertyRow row = new PropertyRow(
        name,
        inspection.configClass,
        String.class.getName(),
        valueSource(inspection, name),
        valueStatus,
        null
    );
    final DefaultConfig typeDefault = prefix.equals(inspection.rootPrefix) ? inspection.rootTypeDefault : defaultConfig;
    // A configuration is initialized if its status is available, even if this nested part of it is null.
    final boolean initialized = AVAILABLE.equals(valueStatus);
    final String effective;
    try {
      effective = config == null ? null : typeSerializer.getTypeIdResolver().idFromValue(config);
    }
    catch (final RuntimeException e) {
      // The type cannot be read, but the properties of the selected type are still listed.
      final PropertyRow error = new PropertyRow(
          name,
          inspection.configClass,
          String.class.getName(),
          valueSource(inspection, name),
          ERROR,
          "Unable to read configuration property"
      );
      error.configured = isHidden(name) ? null : properties.getProperty(name);
      inspection.rows.add(error);
      return;
    }
    String defaultValue = null;
    boolean hasDefault = false;
    if (typeDefault.known) {
      try {
        defaultValue = typeDefault.value == null
                       ? null
                       : typeSerializer.getTypeIdResolver().idFromValue(typeDefault.value);
        hasDefault = true;
      }
      catch (final RuntimeException e) {
        // The default is unknown.
      }
    }
    if (isHidden(name)) {
      row.redacted = true;
      row.hidesValue = properties.getProperty(name) != null || effective != null || (hasDefault && defaultValue != null);
    } else {
      row.configured = properties.getProperty(name);
      row.effective = effective;
      row.defaultValue = defaultValue;
      row.hasDefault = hasDefault;
    }
    row.effectiveComparable = effective;
    row.defaultComparable = defaultValue;
    if (hasDefault && initialized) {
      row.changed = Objects.equals(effective, defaultValue) ? 0L : 1L;
    }
    inspection.rows.add(row);
  }

  private PropertyRow scalarProperty(
      final Inspection inspection,
      final String name,
      final JavaType propertyType,
      final String valueSource,
      @Nullable final AnnotatedMember accessor,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final String valueStatus,
      @Nullable final JsonSerializer<Object> serializer
  ) throws JsonProcessingException
  {
    final PropertyRow row = new PropertyRow(
        name,
        inspection.configClass,
        propertyType.toCanonical(),
        valueSource,
        accessor == null ? worse(valueStatus, UNSUPPORTED) : valueStatus,
        null
    );
    // A collection is configured as JSON text, which is written compactly, like its effective value, and masked.
    if (propertyType.isContainerType()) {
      setMaskedConfigured(row, name);
    } else {
      row.configured = properties.getProperty(name);
    }
    if (accessor == null) {
      return row;
    }
    accessor.fixAccess(true);
    // A configuration is initialized if its status is available, even if this nested part of it is null.
    final boolean readValue = inspection.readValues && AVAILABLE.equals(valueStatus);
    final Object value = readValue && config != null ? accessor.getValue(config) : null;
    if (readValue) {
      row.effective = serializer == null ? effectiveValue(value, propertyType) : serializedText(serializer, value);
      // Values written by the property's own serializer are compared by that text, since they may not define equality.
      row.effectiveComparable = serializer == null ? comparable(value) : row.effective;
    }
    if (inspection.readValues) {
      final DefaultConfig propertyDefault = readDefault(accessor, defaultConfig);
      if (propertyDefault.known) {
        try {
          row.defaultValue = serializer == null
                             ? effectiveValue(propertyDefault.value, propertyType)
                             : serializedText(serializer, propertyDefault.value);
          row.defaultComparable = serializer == null ? comparable(propertyDefault.value) : row.defaultValue;
          row.hasDefault = true;
          if (readValue) {
            row.changed = Objects.equals(row.effectiveComparable, row.defaultComparable) ? 0L : 1L;
          }
        }
        catch (final JsonProcessingException | RuntimeException e) {
          // The default is unknown.
          row.defaultValue = null;
          row.defaultComparable = null;
          row.hasDefault = false;
        }
      }
    }
    return row;
  }

  /**
   * Returns whether a sensitive value hides nothing: it is null, an empty string or collection, or an empty password.
   * Only a {@link DefaultPasswordProvider} is read, since it holds its password, while other providers may resolve it.
   */
  private static boolean isEmpty(@Nullable final Object value)
  {
    if (value == null) {
      return true;
    } else if (value instanceof String string) {
      return string.isEmpty();
    } else if (value instanceof Collection<?> collection) {
      return collection.isEmpty();
    } else if (value instanceof Map<?, ?> map) {
      return map.isEmpty();
    } else if (value instanceof DefaultPasswordProvider provider) {
      return provider.getPassword() == null || provider.getPassword().isEmpty();
    } else {
      return false;
    }
  }

  /**
   * Returns the row of a sensitive property, without its configured, effective, or default values.
   * Only fields are read, never getters, which may resolve secrets, to compare the value with its default.
   */
  private PropertyRow redacted(
      final Inspection inspection,
      final BeanPropertyDefinition property,
      final String name,
      final String valueSource,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final String valueStatus
  )
  {
    final PropertyRow row = new PropertyRow(
        name,
        inspection.configClass,
        property.getPrimaryType().toCanonical(),
        valueSource,
        valueStatus,
        null
    );
    row.redacted = true;
    row.hidesValue = properties.getProperty(name) != null;
    final AnnotatedMember field = property.getField();
    if (AVAILABLE.equals(valueStatus) && inspection.readValues) {
      if (field == null) {
        // The value can only be read through a getter, which may resolve a secret, so it is assumed to be set.
        row.hidesValue = true;
        return row;
      }
      try {
        field.fixAccess(true);
        final Object value = config == null ? null : field.getValue(config);
        row.hidesValue |= !isEmpty(value);
        final DefaultConfig propertyDefault = readDefault(field, defaultConfig);
        if (propertyDefault.known) {
          row.hidesValue |= !isEmpty(propertyDefault.value);
          row.changed = isSameValue(value, propertyDefault.value) ? 0L : 1L;
        }
      }
      catch (final RuntimeException e) {
        // Whether the value is set, or differs from its default, is unknown.
        row.hidesValue = true;
      }
    }
    return row;
  }

  /**
   * Returns the row of a map or a collection of objects, whose values are shown as JSON text.
   * The text is built only from scalar values, and the values of keys that {@link SensitiveProperties} considers
   * sensitive are masked, so the row is marked as redacted, but its other values are still shown.
   */
  private PropertyRow jsonProperty(
      final Inspection inspection,
      final String name,
      final JavaType propertyType,
      final String valueSource,
      @Nullable final AnnotatedMember accessor,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final String valueStatus
  ) throws JsonProcessingException
  {
    final Masking masking = new Masking();
    final String configured = maskConfiguredJson(name, properties.getProperty(name), masking);
    try {
      final PropertyRow row = new PropertyRow(
          name,
          inspection.configClass,
          propertyType.toCanonical(),
          valueSource,
          accessor == null ? worse(valueStatus, UNSUPPORTED) : valueStatus,
          null
      );
      row.configured = configured;
      readJsonValues(inspection, name, row, accessor, config, defaultConfig, valueStatus, masking);
      row.masked = masking.masked;
      return row;
    }
    catch (final UnsupportedValueException e) {
      final PropertyRow row = inspection.unsupported(name, propertyType.toCanonical(), valueStatus, valueSource);
      row.configured = configured;
      row.masked = masking.masked;
      return row;
    }
  }

  private void readJsonValues(
      final Inspection inspection,
      final String name,
      final PropertyRow row,
      @Nullable final AnnotatedMember accessor,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final String valueStatus,
      final Masking masking
  ) throws JsonProcessingException
  {
    if (accessor != null) {
      accessor.fixAccess(true);
      // A configuration is initialized if its status is available, even if this nested part of it is null.
      final boolean readValue = inspection.readValues && AVAILABLE.equals(valueStatus);
      final Object value = readValue && config != null ? accessor.getValue(config) : null;
      if (readValue) {
        row.effective = jsonValue(name, value, masking);
      }
      if (inspection.readValues) {
        final DefaultConfig propertyDefault = readDefault(accessor, defaultConfig);
        if (propertyDefault.known) {
          try {
            row.defaultValue = jsonValue(name, propertyDefault.value, masking);
            row.hasDefault = true;
            if (readValue) {
              // Values are compared before masking, so a changed secret is reported as changed, as for scalars.
              row.changed = Objects.equals(
                  plainValue(name, value, null, 0),
                  plainValue(name, propertyDefault.value, null, 0)
              ) ? 0L : 1L;
            }
          }
          catch (final UnsupportedValueException e) {
            throw e;
          }
          catch (final JsonProcessingException | RuntimeException e) {
            // The default is unknown.
            row.defaultValue = null;
            row.hasDefault = false;
          }
        }
      }
    }
  }

  @Nullable
  private String jsonValue(final String path, @Nullable final Object value, final Masking masking)
      throws JsonProcessingException
  {
    return value == null ? null : mapper.writeValueAsString(plainValue(path, value, masking, 0));
  }

  /**
   * Copies a configuration value into plain maps, lists, and scalars, which are safe to serialize.
   * Beans are copied through their deserializable properties, with the type name of a polymorphic bean.
   * The values of sensitive keys are masked, and are never read if they are secret types, unless masking is null,
   * which copies them unmasked to compare values.
   */
  @Nullable
  private Object plainValue(
      final String path,
      @Nullable final Object value,
      @Nullable final Masking masking,
      final int depth
  ) throws JsonProcessingException
  {
    if (value == null) {
      return null;
    }
    if (depth > MAX_JSON_DEPTH) {
      throw new IllegalArgumentException("Configuration value is nested too deeply");
    }
    if (value instanceof PasswordProvider || value instanceof DynamicConfigProvider) {
      return mask(masking, value);
    }
    if (value instanceof Class<?> || value instanceof Enum<?> || isScalar(value.getClass())) {
      return scalarValue(value, value.getClass());
    }
    if (value instanceof Map<?, ?> map) {
      final Map<String, Object> copy = new TreeMap<>();
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final String key = String.valueOf(entry.getKey());
        final String child = path + "." + key;
        copy.put(
            key,
            isHidden(child) ? mask(masking, entry.getValue()) : plainValue(child, entry.getValue(), masking, depth + 1)
        );
      }
      return copy;
    }
    if (value instanceof Collection<?> || value.getClass().isArray()) {
      final List<Object> copy = new ArrayList<>();
      if (value instanceof Collection<?> collection) {
        for (final Object element : collection) {
          copy.add(plainValue(path, element, masking, depth + 1));
        }
      } else {
        for (int i = 0; i < Array.getLength(value); i++) {
          copy.add(plainValue(path, Array.get(value, i), masking, depth + 1));
        }
      }
      return copy;
    }
    // A value class can declare the value it is written as, such as QueryContext, which is written as its map.
    // The declared value can combine properties into one text, so it is not used for a value that may hold secrets,
    // whose properties are copied and masked instead.
    final JavaType valueType = mapper.constructType(value.getClass());
    final AnnotatedMember jsonValue =
        mapper.getSerializationConfig().introspect(valueType).findJsonValueAccessor();
    if (jsonValue != null && !holdsSecrets(path, valueType)) {
      jsonValue.fixAccess(true);
      return plainValue(path, jsonValue.getValue(value), masking, depth + 1);
    }
    return beanValue(path, value, masking, depth);
  }

  private Map<String, Object> beanValue(
      final String path,
      final Object value,
      @Nullable final Masking masking,
      final int depth
  ) throws JsonProcessingException
  {
    final Class<?> type = value.getClass();
    final TypeSerializer typeSerializer = findTypePropertySerializer(type);
    final List<BeanPropertyDefinition> definitions = mapper.getDeserializationConfig()
        .introspect(mapper.constructType(type)).findProperties().stream()
        .filter(BeanPropertyDefinition::couldDeserialize).toList();
    if (definitions.isEmpty() && typeSerializer == null) {
      throw new UnsupportedValueException();
    }
    final Map<String, AnnotatedMember> getters = findGetters(type);
    final Map<String, Object> copy = new LinkedHashMap<>();
    if (typeSerializer != null
        && definitions.stream().noneMatch(p -> p.getName().equals(typeSerializer.getPropertyName()))) {
      copy.put(typeSerializer.getPropertyName(), typeSerializer.getTypeIdResolver().idFromValue(value));
    }
    for (final BeanPropertyDefinition property : definitions) {
      final String child = path + "." + property.getName();
      final Class<?> rawType = property.getPrimaryType().getRawClass();
      final AnnotatedMember member = property.getPrimaryMember();
      final JsonProperty annotation = member == null ? null : member.getAnnotation(JsonProperty.class);
      if (isHidden(child)
          || PasswordProvider.class.isAssignableFrom(rawType)
          || DynamicConfigProvider.class.isAssignableFrom(rawType)
          || (annotation != null && annotation.access() == JsonProperty.Access.WRITE_ONLY)) {
        // Only fields are read to compare secrets, never getters, which may resolve them.
        final AnnotatedMember field = property.getField();
        if (field != null) {
          field.fixAccess(true);
        }
        copy.put(property.getName(), mask(masking, field == null ? null : field.getValue(value)));
        continue;
      }
      final AnnotatedMember accessor = getters.getOrDefault(property.getInternalName(), property.getAccessor());
      if (accessor != null) {
        accessor.fixAccess(true);
        copy.put(property.getName(), plainValue(child, accessor.getValue(value), masking, depth + 1));
      }
    }
    return copy;
  }

  @Nullable
  private static Object mask(@Nullable final Masking masking, @Nullable final Object value)
  {
    if (masking == null) {
      return value;
    }
    masking.masked = true;
    return MASK;
  }

  /**
   * Masks the values of sensitive keys in the configured text of a map or collection, if the text is JSON.
   * JSON arrays and objects are written compactly, as effective values are written.
   * Other text is returned as it is, as sys.server_properties shows it.
   * Text that looks like a JSON array or object, but cannot be parsed or masked, such as text that is nested too
   * deeply, is not returned, since it may hold the values of sensitive keys.
   */
  @Nullable
  private String maskConfiguredJson(final String name, @Nullable final String text, final Masking masking)
  {
    if (text == null) {
      return null;
    }
    try {
      final JsonNode node = mapper.readTree(text);
      final Masking configuredMasking = new Masking();
      maskJson(name, node, configuredMasking, 0);
      if (configuredMasking.masked) {
        masking.masked = true;
      } else if (!node.isContainerNode()) {
        return text;
      }
      return mapper.writeValueAsString(node);
    }
    catch (final JsonProcessingException | RuntimeException e) {
      final String trimmed = text.trim();
      return trimmed.startsWith("{") || trimmed.startsWith("[") ? null : text;
    }
  }

  /**
   * Sets the configured value of a row, with the values of sensitive keys masked.
   */
  private void setMaskedConfigured(final PropertyRow row, final String name)
  {
    final Masking masking = new Masking();
    row.configured = maskConfiguredJson(name, properties.getProperty(name), masking);
    row.masked |= masking.masked;
  }

  /**
   * Returns whether a value of a type may hold secrets: a secret provider, or a property of a secret type or with a
   * sensitive name.
   * Only the type's own properties are checked, so a serializer is used only for simple values.
   */
  private boolean holdsSecrets(final String name, final JavaType type)
  {
    final Class<?> raw = type.getRawClass();
    if (PasswordProvider.class.isAssignableFrom(raw) || DynamicConfigProvider.class.isAssignableFrom(raw)) {
      return true;
    }
    if (raw.isPrimitive() || raw.isEnum() || raw.isInterface() || raw == Object.class) {
      return raw == Object.class;
    }
    return mapper.getSerializationConfig().introspect(type).findProperties().stream().anyMatch(
        property -> {
          final Class<?> propertyRaw = property.getRawPrimaryType();
          return isHidden(name + "." + property.getName())
                 || PasswordProvider.class.isAssignableFrom(propertyRaw)
                 || DynamicConfigProvider.class.isAssignableFrom(propertyRaw);
        }
    );
  }

  private void maskJson(final String path, final JsonNode node, final Masking masking, final int depth)
  {
    if (depth > MAX_JSON_DEPTH) {
      throw new IllegalArgumentException("Configuration value is nested too deeply");
    }
    if (node instanceof ObjectNode object) {
      final List<String> names = new ArrayList<>();
      object.fieldNames().forEachRemaining(names::add);
      for (final String key : names) {
        final String child = path + "." + key;
        if (isHidden(child)) {
          object.put(key, MASK);
          masking.masked = true;
        } else {
          maskJson(child, object.get(key), masking, depth + 1);
        }
      }
    } else if (node instanceof ArrayNode array) {
      for (final JsonNode element : array) {
        maskJson(path, element, masking, depth + 1);
      }
    }
  }

  /**
   * Returns the getters of the properties of a type, by their internal names.
   * Druid's mapper disables automatic getter discovery.
   * It is enabled only for reading already known input properties, so helper getters cannot introduce extra
   * configuration paths.
   */
  private Map<String, AnnotatedMember> findGetters(final Class<?> type)
  {
    final Map<String, AnnotatedMember> getters = new LinkedHashMap<>();
    accessorMapper.getSerializationConfig().introspect(mapper.constructType(type)).findProperties().forEach(
        property -> {
          if (property.getGetter() != null) {
            getters.put(property.getInternalName(), property.getGetter());
          }
        }
    );
    return getters;
  }

  /**
   * Returns whether a type is read from a single string, through a creator that takes a string, and has no properties,
   * such as ColumnTypeMergePolicy.
   * Its values are shown as their {@link Object#toString()}, the only text form such a type has.
   * Secret types, which can also be read from a string, are redacted before this is checked.
   */
  private boolean isStringValued(final Class<?> type)
  {
    if (type.isPrimitive() || type.isArray() || type == Object.class || Collection.class.isAssignableFrom(type)
        || Map.class.isAssignableFrom(type)) {
      return false;
    }
    boolean stringCreator = false;
    for (final Method method : type.getDeclaredMethods()) {
      stringCreator |= Modifier.isStatic(method.getModifiers())
                       && method.isAnnotationPresent(JsonCreator.class)
                       && method.getParameterCount() == 1
                       && method.getParameterTypes()[0] == String.class
                       && type.isAssignableFrom(method.getReturnType());
    }
    for (final Constructor<?> constructor : type.getDeclaredConstructors()) {
      stringCreator |= constructor.isAnnotationPresent(JsonCreator.class)
                       && constructor.getParameterCount() == 1
                       && constructor.getParameterTypes()[0] == String.class;
    }
    return stringCreator
           && mapper.getDeserializationConfig().introspect(mapper.constructType(type)).findProperties().stream()
                    .noneMatch(BeanPropertyDefinition::couldDeserialize);
  }

  /**
   * Returns the serializer that the configuration class names for a property with {@link JsonSerialize#using()}, or
   * null if it names none.
   */
  @Nullable
  @SuppressWarnings("unchecked")
  private static JsonSerializer<Object> findPropertySerializer(
      final BeanPropertyDefinition property,
      final Map<String, AnnotatedMember> getters
  )
  {
    for (final AnnotatedMember member : Arrays.asList(
        property.getField(),
        getters.get(property.getInternalName()),
        property.getGetter()
    )) {
      final JsonSerialize annotation = member == null ? null : member.getAnnotation(JsonSerialize.class);
      if (annotation != null && annotation.using() != JsonSerializer.None.class) {
        return (JsonSerializer<Object>) ClassUtil.createInstance(annotation.using(), true);
      }
    }
    return null;
  }

  /**
   * Returns the text that a property's own serializer writes for a value, if it writes a single scalar.
   */
  @Nullable
  private String serializedText(final JsonSerializer<Object> serializer, @Nullable final Object value)
  {
    if (value == null) {
      return null;
    }
    try (TokenBuffer buffer = new TokenBuffer(mapper, false)) {
      serializer.serialize(value, buffer, mapper.getSerializerProviderInstance());
      try (JsonParser parser = buffer.asParser()) {
        final JsonToken token = parser.nextToken();
        final String text = token == null ? null : parser.getText();
        if (token == null || !token.isScalarValue() || parser.nextToken() != null) {
          throw new UnsupportedValueException();
        }
        return text;
      }
    }
    catch (final IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private boolean isHidden(final String name)
  {
    return sensitiveProperties.isSensitive(name);
  }

  /**
   * Returns the serializer of a type that is selected by a name in a property, such as the type of druid.cache, or
   * null if the type is not selected that way.
   */
  @Nullable
  private TypeSerializer findTypePropertySerializer(final Class<?> declaredType) throws JsonProcessingException
  {
    final TypeSerializer typeSerializer = mapper.getSerializerProviderInstance()
                                                .findTypeSerializer(mapper.constructType(declaredType));
    if (typeSerializer != null
        && typeSerializer.getTypeIdResolver().getMechanism() == JsonTypeInfo.Id.NAME
        && (typeSerializer.getTypeInclusion() == JsonTypeInfo.As.PROPERTY
            || typeSerializer.getTypeInclusion() == JsonTypeInfo.As.EXISTING_PROPERTY)) {
      return typeSerializer;
    }
    return null;
  }

  /**
   * Returns the value of a property in a default configuration.
   * The value is unknown if the default configuration is unknown or cannot be read.
   */
  private static DefaultConfig readDefault(@Nullable final AnnotatedMember accessor, final DefaultConfig defaultConfig)
  {
    if (!defaultConfig.known || accessor == null) {
      return DefaultConfig.UNKNOWN;
    }
    if (defaultConfig.value == null) {
      // The properties of a null nested config are null.
      return DefaultConfig.NULL;
    }
    try {
      accessor.fixAccess(true);
      return new DefaultConfig(true, accessor.getValue(defaultConfig.value));
    }
    catch (final RuntimeException e) {
      return DefaultConfig.UNKNOWN;
    }
  }

  /**
   * Returns the configuration that the provider would build if no property were set.
   * A polymorphic configuration is built with its selected type, if any.
   * Defaults are cached, except those that could not be built because they wait on a configuration that has not been
   * initialized yet.
   */
  private DefaultConfig getDefaultConfig(
      final JsonConfigProvider<?> provider,
      final String prefix,
      @Nullable final TypeSerializer typeSerializer,
      @Nullable final String typeId
  )
  {
    final DefaultKey key = new DefaultKey(provider, typeId);
    final DefaultConfig cached = defaults.get(key);
    if (cached != null) {
      return cached;
    }
    final Properties defaultProperties = new Properties();
    if (typeSerializer != null && typeId != null) {
      defaultProperties.setProperty(prefix + "." + typeSerializer.getPropertyName(), typeId);
    }
    final DefaultInjectableValues injectableValues = new DefaultInjectableValues();
    final JsonConfigurator configurator =
        new JsonConfigurator(mapper.copy().setInjectableValues(injectableValues), validator);
    DefaultConfig defaultConfig;
    try {
      defaultConfig = new DefaultConfig(true, configurate(configurator, defaultProperties, prefix, provider));
    }
    catch (final RuntimeException | LinkageError e) {
      // A construction, injection, or validation failure means that the configuration has no default.
      defaultConfig = DefaultConfig.UNKNOWN;
    }
    if (!injectableValues.waitingOnConfig) {
      defaults.put(key, defaultConfig);
    }
    return defaultConfig;
  }

  private static <T> T configurate(
      final JsonConfigurator configurator,
      final Properties properties,
      final String prefix,
      final JsonConfigProvider<T> provider
  )
  {
    return configurator.configurate(properties, prefix, provider.getConfigClass(), provider.getDefaultClass());
  }

  /**
   * Returns where the value of a property comes from.
   * When both the property and a parent JSON object set it, the order in which they apply is undefined, so the
   * parent JSON object is reported.
   */
  private String valueSource(final Inspection inspection, final String name)
  {
    return valueSource(inspection.rootPrefix, name);
  }

  private String valueSource(final String rootPrefix, final String name)
  {
    if (name.length() > rootPrefix.length()) {
      final String relative = name.substring(rootPrefix.length() + 1);
      for (int dot = relative.indexOf('.'); dot >= 0; dot = relative.indexOf('.', dot + 1)) {
        final String parent = properties.getProperty(rootPrefix + "." + relative.substring(0, dot));
        if (parent != null && containsPath(parent, relative.substring(dot + 1))) {
          return SOURCE_PARENT_JSON;
        }
      }
    }
    return properties.getProperty(name) == null ? SOURCE_DEFAULT : SOURCE_PROPERTY;
  }

  /**
   * Returns whether the JSON object in a property value sets the property at the given dot-separated path.
   */
  private boolean containsPath(final String json, final String path)
  {
    try {
      JsonNode current = mapper.readTree(json);
      int start = 0;
      for (int dot = path.indexOf('.'); current != null; dot = path.indexOf('.', start)) {
        if (!current.isObject()) {
          return false;
        }
        current = current.get(dot < 0 ? path.substring(start) : path.substring(start, dot));
        if (dot < 0) {
          return current != null;
        }
        start = dot + 1;
      }
      return false;
    }
    catch (final JsonProcessingException | RuntimeException e) {
      return false;
    }
  }

  /**
   * Returns whether the value is allowed by the values that the filters require for its column, or by no filter.
   */
  private static boolean matches(@Nullable final Set<String> allowedValues, final String value)
  {
    return allowedValues == null || allowedValues.contains(value);
  }

  private static String worse(final String status, final String other)
  {
    return STATUS_PRECEDENCE.indexOf(other) > STATUS_PRECEDENCE.indexOf(status) ? other : status;
  }

  private static boolean isScalar(final Class<?> type)
  {
    return type.isPrimitive() || type == String.class || type == Boolean.class || type == Character.class
           || type == Integer.class || type == Long.class || type == Double.class || type == Float.class
           || type == Short.class || type == Byte.class || type.isEnum()
           || type == Duration.class || type == Period.class || type == HumanReadableBytes.class
           || File.class.isAssignableFrom(type) || DateTime.class.isAssignableFrom(type)
           || DateTimeZone.class.isAssignableFrom(type);
  }

  /**
   * Returns whether two values of a property are equal.
   * Collections are compared with collection equality, and a period without years or months is compared by its
   * duration, so formatting differences such as PT60S and PT1M do not count.
   */
  private static boolean isSameValue(@Nullable final Object value, @Nullable final Object other)
  {
    return Objects.equals(comparable(value), comparable(other));
  }

  @Nullable
  private static Object comparable(@Nullable final Object value)
  {
    if (value instanceof Period period && period.getYears() == 0 && period.getMonths() == 0) {
      return period.toStandardDuration();
    } else if (value instanceof HumanReadableBytes bytes) {
      return bytes.getBytes();
    } else if (value instanceof Set<?> set) {
      final Set<Object> elements = new HashSet<>();
      set.forEach(element -> elements.add(comparable(element)));
      return elements;
    } else if (value instanceof Collection<?> collection) {
      final List<Object> elements = new ArrayList<>();
      collection.forEach(element -> elements.add(comparable(element)));
      return elements;
    } else if (value != null && value.getClass().isArray()) {
      final List<Object> elements = new ArrayList<>();
      for (int i = 0; i < Array.getLength(value); i++) {
        elements.add(comparable(Array.get(value, i)));
      }
      return elements;
    }
    return value;
  }

  @Nullable
  private String effectiveValue(@Nullable final Object value, final JavaType type) throws JsonProcessingException
  {
    if (value != null && !isScalar(type.getRawClass()) && isStringValued(type.getRawClass())) {
      return value.toString();
    }
    if (value == null || isScalar(type.getRawClass())) {
      final Object scalar = scalarValue(value, type.getRawClass());
      return scalar == null ? null : scalar.toString();
    }
    // Copy only supported scalar elements, so custom objects never reach JSON serialization.
    final List<Object> elements = new ArrayList<>();
    final Class<?> elementType = type.getContentType().getRawClass();
    if (value instanceof Collection<?> collection) {
      for (final Object element : collection) {
        elements.add(scalarValue(element, elementType));
      }
    } else {
      for (int i = 0; i < Array.getLength(value); i++) {
        elements.add(scalarValue(Array.get(value, i), elementType));
      }
    }
    return mapper.writeValueAsString(elements);
  }

  /**
   * Converts supported value objects directly, without invoking Jackson or custom object serializers.
   * A class is converted to its name, since configurations such as druid.monitoring.monitors read class names but
   * keep the loaded classes.
   */
  @Nullable
  private static Object scalarValue(@Nullable final Object value, final Class<?> declaredType)
  {
    if (value == null) {
      return null;
    }
    if (value instanceof Class<?> clazz) {
      return clazz.getName();
    }
    if (!isScalar(value.getClass()) && !(value instanceof Enum<?>)) {
      throw new IllegalArgumentException("Unsupported scalar configuration value");
    }
    if (declaredType == HumanReadableBytes.class) {
      final long bytes = value instanceof HumanReadableBytes readable ? readable.getBytes() : ((Number) value).longValue();
      return HumanReadableBytes.format(bytes, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE);
    }
    if (value instanceof Duration duration) {
      return duration.toString();
    }
    if (value instanceof Period period) {
      return period.toString();
    }
    if (value instanceof Enum<?> enumValue) {
      return enumValue.name();
    }
    if (value instanceof File file) {
      return file.getPath();
    }
    if (value instanceof DateTimeZone zone) {
      return zone.getID();
    }
    if (value instanceof DateTime dateTime) {
      return dateTime.toString();
    }
    return value instanceof Character ? value.toString() : value;
  }

  /**
   * Injects only objects that already exist or are free to create into a default configuration: instances bound in
   * the injectors, configurations that have already been initialized, and {@link RuntimeInfo}.
   * Anything else is refused, so building a default never provisions other objects.
   */
  private class DefaultInjectableValues extends InjectableValues
  {
    private boolean waitingOnConfig;

    @Override
    public Object findInjectableValue(
        final Object valueId,
        final DeserializationContext ctxt,
        final BeanProperty forProperty,
        final Object beanInstance
    )
    {
      if (valueId instanceof Key<?> key) {
        if (key.getAnnotationType() == null && RuntimeInfo.class.equals(key.getTypeLiteral().getRawType())) {
          return injector.getInstance(RuntimeInfo.class);
        }
        boolean bound = false;
        for (final Injector current : getInjectors()) {
          final Binding<?> binding = current.getExistingBinding(key);
          if (binding instanceof InstanceBinding<?> instance) {
            return instance.getInstance();
          } else if (binding instanceof ProviderInstanceBinding<?> providerBinding
                     && providerBinding.getUserSuppliedProvider() instanceof JsonConfigProvider<?> provider) {
            final Object config = provider.getInitializedConfig();
            if (config != null) {
              return config;
            }
            waitingOnConfig = true;
          }
          bound |= binding != null;
        }
        if (!bound && forProperty != null && forProperty.getAnnotation(Nullable.class) != null) {
          return null;
        }
      }
      throw new IllegalStateException("Injection is not available for default configurations");
    }
  }

  private static class Inspection
  {
    private final List<PropertyRow> rows;
    private final String rootPrefix;
    private final String configClass;
    private final boolean readValues;
    private final Set<Class<?>> ancestors = new HashSet<>();
    private DefaultConfig rootTypeDefault = DefaultConfig.UNKNOWN;

    private Inspection(
        final List<PropertyRow> rows,
        final String rootPrefix,
        final String configClass,
        final boolean readValues
    )
    {
      this.rows = rows;
      this.rootPrefix = rootPrefix;
      this.configClass = configClass;
      this.readValues = readValues;
    }

    private PropertyRow unsupported(
        final String property,
        final String valueType,
        final String valueStatus,
        final String valueSource
    )
    {
      return new PropertyRow(property, configClass, valueType, valueSource, worse(valueStatus, UNSUPPORTED), null);
    }
  }

  private static class Masking
  {
    private boolean masked;
  }

  /**
   * Thrown when a JSON value contains an object that has no properties to copy, which makes the row unsupported.
   */
  private static class UnsupportedValueException extends IllegalArgumentException
  {
  }

  /**
   * A configuration built with no properties set, or an unknown one.
   */
  private record DefaultConfig(boolean known, @Nullable Object value)
  {
    private static final DefaultConfig UNKNOWN = new DefaultConfig(false, null);
    private static final DefaultConfig NULL = new DefaultConfig(true, null);
  }

  /**
   * Identifies the configuration that a provider builds: providers with the same key read the same properties into
   * equal objects.
   */
  private record ProviderKey(String propertyBase, Class<?> configClass, @Nullable Class<?> defaultClass)
  {
  }

  /**
   * Identifies a default configuration by its provider, compared by identity, and its selected type.
   */
  private record DefaultKey(JsonConfigProvider<?> provider, @Nullable String typeId)
  {
  }

  /**
   * A row of the table: one property of one configuration class.
   */
  private static class PropertyRow
  {
    private final String property;
    @Nullable
    private final String configClass;
    @Nullable
    private final String valueType;
    private final String valueSource;
    @Nullable
    private String configured;
    @Nullable
    private String effective;
    @Nullable
    private String defaultValue;
    /**
     * Effective value in the form that is compared with other values, such as a byte count rather than its text.
     */
    @Nullable
    private Object effectiveComparable;
    @Nullable
    private Object defaultComparable;
    private boolean hasDefault;
    @Nullable
    private Long changed;
    private boolean redacted;
    /**
     * Whether a value of this redacted row is hidden.
     * A sensitive property that is not set, and whose value and default are empty, hides nothing, so it is not marked as
     * redacted.
     */
    private boolean hidesValue;
    /**
     * Whether some values inside a JSON value are masked, while the others are shown.
     */
    private boolean masked;
    private final String status;
    @Nullable
    private final String error;

    private PropertyRow(
        final String property,
        @Nullable final String configClass,
        @Nullable final String valueType,
        final String valueSource,
        final String status,
        @Nullable final String error
    )
    {
      this.property = property;
      this.configClass = configClass;
      this.valueType = valueType;
      this.valueSource = valueSource;
      this.status = status;
      this.error = error;
    }

    /**
     * Writes the row's read columns into a row of the row group.
     * Every read column is written, nulls included, since the row group is refilled for each group of rows.
     */
    private void write(
        final SystemTableRowGroup group,
        final int row,
        final SystemTableColumnSelection columns,
        final String server,
        final String serviceName,
        final String nodeRoles
    )
    {
      final boolean available = AVAILABLE.equals(status);
      final boolean showDefault = hasDefault && !redacted && !ERROR.equals(status);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_SERVER, server);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_SERVICE_NAME, serviceName);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_NODE_ROLES, nodeRoles);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_PROPERTY, property);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_CONFIG_CLASS, configClass);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_VALUE_TYPE, valueType);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_VALUE_SOURCE, valueSource);
      writeString(
          group,
          row,
          columns,
          ConfigurationTableDescriptor.COL_DEFAULT_VALUE,
          showDefault ? defaultValue : null
      );
      writeString(
          group,
          row,
          columns,
          ConfigurationTableDescriptor.COL_CONFIGURED_VALUE,
          redacted ? null : configured
      );
      writeString(
          group,
          row,
          columns,
          ConfigurationTableDescriptor.COL_EFFECTIVE_VALUE,
          available && !redacted ? effective : null
      );
      final int changedColumn = ConfigurationTableDescriptor.COL_IS_CHANGED.index;
      if (columns.isRead(changedColumn)) {
        if (available && changed != null) {
          group.setLong(changedColumn, row, changed);
        } else {
          group.setNull(changedColumn, row);
        }
      }
      final int redactedColumn = ConfigurationTableDescriptor.COL_IS_REDACTED.index;
      if (columns.isRead(redactedColumn)) {
        group.setLong(redactedColumn, row, hidesValue || masked ? 1L : 0L);
      }
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_STATUS, status);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_ERROR_MESSAGE, error);
    }

    private static void writeString(
        final SystemTableRowGroup group,
        final int row,
        final SystemTableColumnSelection columns,
        final SystemTableColumn column,
        @Nullable final String value
    )
    {
      if (columns.isRead(column.index)) {
        group.setString(column.index, row, value);
      }
    }
  }

  /**
   * Writes the rows of one pass into a row group, which is refilled for each group of rows.
   */
  private static class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final List<PropertyRow> rows;
    private final SystemTableRowGroup group;
    private final SystemTableColumnSelection columns;
    private final String server;
    private final String serviceName;
    private final String nodeRoles;
    private int next;
    private boolean ready;

    RowGroupIterator(
        final List<PropertyRow> rows,
        final SystemTableRowGroup group,
        final SystemTableColumnSelection columns,
        final String server,
        final String serviceName,
        final String nodeRoles
    )
    {
      this.rows = rows;
      this.group = group;
      this.columns = columns;
      this.server = server;
      this.serviceName = serviceName;
      this.nodeRoles = nodeRoles;
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        for (; row < group.capacity() && next < rows.size(); row++, next++) {
          rows.get(next).write(group, row, columns, server, serviceName, nodeRoles);
        }
        group.setSize(row);
        ready = row > 0;
      }
      return ready;
    }

    @Override
    public SystemTableRowGroup next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      ready = false;
      return group;
    }
  }
}
