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
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.BeanProperty;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.introspect.AnnotatedMember;
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.google.inject.Binding;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.spi.InstanceBinding;
import com.google.inject.spi.ProviderInstanceBinding;
import jakarta.validation.Validator;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.metadata.DynamicConfigProvider;
import org.apache.druid.metadata.PasswordProvider;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.SensitiveProperties;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.Duration;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Discovers installed JsonConfigProvider bindings without provisioning them.
 * Scalar values are read from the already initialized objects, including collections of scalars.
 * Arbitrary object serializers and secret providers are never invoked.
 * Default values come from building each configuration class with no properties set, with injection limited to
 * objects that already exist or are free to create.
 */
public class ConfigurationTableDataProvider implements SystemTableDataProvider
{
  public static final String AVAILABLE = "AVAILABLE";
  public static final String UNSUPPORTED = "UNSUPPORTED";
  public static final String NOT_INITIALIZED = "NOT_INITIALIZED";
  public static final String CONFLICT = "CONFLICT";
  public static final String ERROR = "ERROR";
  public static final String SOURCE_DEFAULT = "DEFAULT";
  public static final String SOURCE_PROPERTY = "PROPERTY";
  public static final String SOURCE_PARENT_JSON = "PARENT_JSON";

  /**
   * Statuses from the lowest to the highest precedence.
   * A row whose values are affected by several conditions, or that combines several consumers, has the status with
   * the highest precedence.
   */
  private static final List<String> STATUS_PRECEDENCE =
      List.of(AVAILABLE, UNSUPPORTED, NOT_INITIALIZED, CONFLICT, ERROR);
  private static final List<String> SOURCE_PRECEDENCE = List.of(SOURCE_DEFAULT, SOURCE_PROPERTY, SOURCE_PARENT_JSON);
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of("server", "service_name");
  /**
   * Columns that depend on the effective or default values of the properties.
   * The values are read through the config objects' getters, collections are serialized as JSON, and defaults are
   * built, only when one of these columns is read.
   * Consumers of a property that disagree on either value make a conflict, which hides both values, so both are read
   * together.
   */
  private static final List<String> VALUE_COLUMNS =
      List.of("effective_value", "default_value", "is_changed", "status", "error_message");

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
    this.accessorMapper = mapper.copy()
                                .configure(MapperFeature.AUTO_DETECT_GETTERS, true)
                                .configure(MapperFeature.AUTO_DETECT_IS_GETTERS, true)
                                .setVisibility(PropertyAccessor.GETTER, JsonAutoDetect.Visibility.PUBLIC_ONLY)
                                .setVisibility(PropertyAccessor.IS_GETTER, JsonAutoDetect.Visibility.PUBLIC_ONLY);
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
   * Returns the configuration properties of this service.
   * The effective and default values of the properties are read only if the query reads a column that depends on
   * them.
   */
  @Override
  public Iterable<Object[]> getRows(final List<Filter> filters, final SystemTableColumns columns)
  {
    // Access is checked when the query is authorized, with the descriptor's row authorizer.
    final Map<String, Set<String>> stringValues = SystemTableStringFilters.getStringValues(filters);
    if (!matches(stringValues.get("server"), node.getHostAndPortToUse())
        || !matches(stringValues.get("service_name"), node.getServiceName())) {
      return List.of();
    }
    final boolean readValues = VALUE_COLUMNS.stream().anyMatch(columns::isRead);

    final List<PropertyRow> rows = new ArrayList<>();
    for (final Binding<?> binding : getBindings()) {
      if (binding instanceof ProviderInstanceBinding<?> providerBinding
          && providerBinding.getUserSuppliedProvider() instanceof JsonConfigProvider<?> provider) {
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
    }
    // Rows of the same property are combined only after all of them are known, so the result does not depend on the
    // order of the bindings.
    final Map<String, List<PropertyRow>> rowsByPath = new TreeMap<>();
    for (final PropertyRow row : rows) {
      rowsByPath.computeIfAbsent(row.property, property -> new ArrayList<>()).add(row);
    }
    final List<Object[]> uniqueRows = new ArrayList<>(rowsByPath.size());
    for (final List<PropertyRow> propertyRows : rowsByPath.values()) {
      uniqueRows.add(PropertyRow.combine(propertyRows).toArray(node, nodeRoles));
    }
    return uniqueRows;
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
        appendTypeProperty(inspection, prefix, config, typeDefault, typeSerializer, valueStatus);
      }
      if (definitions.isEmpty() && typeSerializer == null) {
        inspection.rows.add(
            inspection.unsupported(prefix, type.getTypeName(), valueStatus, valueSource(inspection, prefix))
        );
      }
      // Druid's mapper disables automatic getter discovery. Enable it only for reading already known input
      // properties, so helper getters cannot introduce extra configuration paths.
      final Map<String, AnnotatedMember> getters = new LinkedHashMap<>();
      accessorMapper.getSerializationConfig().introspect(mapper.constructType(type)).findProperties().forEach(
          property -> {
            if (property.getGetter() != null) {
              getters.put(property.getInternalName(), property.getGetter());
            }
          }
      );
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

        final boolean scalar = isScalar(rawType);
        final boolean scalarCollection = (rawType.isArray() || Collection.class.isAssignableFrom(rawType))
                                         && propertyType.getContentType() != null
                                         && isScalar(propertyType.getContentType().getRawClass());
        // Maps may contain secrets under arbitrary keys, and custom serializers may resolve credentials.
        if (!scalar && !scalarCollection
            && (propertyType.isContainerType() || rawType == Object.class || rawType.isInterface())) {
          inspection.rows.add(inspection.unsupported(name, propertyType.toCanonical(), valueStatus, valueSource));
          continue;
        }
        try {
          if (scalar || scalarCollection) {
            final AnnotatedMember accessor = getters.getOrDefault(property.getInternalName(), property.getAccessor());
            inspection.rows.add(
                scalarProperty(inspection, name, propertyType, valueSource, accessor, config, typeDefault, valueStatus)
            );
          } else {
            // A nested config is read even when no value column is, to list its properties.
            final AnnotatedMember field = property.getField();
            if (field != null) {
              field.fixAccess(true);
            }
            appendProperties(
                inspection,
                name,
                config == null || field == null ? null : field.getValue(config),
                readDefault(field, typeDefault),
                rawType,
                field == null ? worse(valueStatus, UNSUPPORTED) : valueStatus
            );
          }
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
          row.configured = properties.getProperty(name);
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
    final String effective = config == null ? null : typeSerializer.getTypeIdResolver().idFromValue(config);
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
      final String valueStatus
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
    row.configured = properties.getProperty(name);
    if (accessor == null) {
      return row;
    }
    accessor.fixAccess(true);
    // A configuration is initialized if its status is available, even if this nested part of it is null.
    final boolean readValue = inspection.readValues && AVAILABLE.equals(valueStatus);
    final Object value = readValue && config != null ? accessor.getValue(config) : null;
    if (readValue) {
      row.effective = effectiveValue(value, propertyType);
      row.effectiveComparable = comparable(value);
    }
    if (inspection.readValues) {
      final DefaultConfig propertyDefault = readDefault(accessor, defaultConfig);
      if (propertyDefault.known) {
        try {
          row.defaultValue = effectiveValue(propertyDefault.value, propertyType);
          row.defaultComparable = comparable(propertyDefault.value);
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
    final AnnotatedMember field = property.getField();
    if (field != null && AVAILABLE.equals(valueStatus) && inspection.readValues) {
      try {
        field.fixAccess(true);
        final DefaultConfig propertyDefault = readDefault(field, defaultConfig);
        if (propertyDefault.known) {
          final Object value = config == null ? null : field.getValue(config);
          row.changed = isSameValue(value, propertyDefault.value) ? 0L : 1L;
        }
      }
      catch (final RuntimeException e) {
        // Whether the value differs from its default is unknown.
      }
    }
    return row;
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
           || type == Duration.class || type == Period.class || type == HumanReadableBytes.class;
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
   */
  @Nullable
  private static Object scalarValue(@Nullable final Object value, final Class<?> declaredType)
  {
    if (value == null) {
      return null;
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

  /**
   * A configuration built with no properties set, or an unknown one.
   */
  private record DefaultConfig(boolean known, @Nullable Object value)
  {
    private static final DefaultConfig UNKNOWN = new DefaultConfig(false, null);
    private static final DefaultConfig NULL = new DefaultConfig(true, null);
  }

  /**
   * Identifies a default configuration by its provider, compared by identity, and its selected type.
   */
  private record DefaultKey(JsonConfigProvider<?> provider, @Nullable String typeId)
  {
  }

  /**
   * A row of the table for one consumer of a property, which is merged with the rows of the property's other
   * consumers.
   */
  private static class PropertyRow
  {
    private final String property;
    @Nullable
    private String configClass;
    @Nullable
    private String valueType;
    private String valueSource;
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
    private String status;
    @Nullable
    private String error;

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
     * Combines the rows of all consumers of the same property.
     * Consumers that disagree on the type, the effective value, or the default value make a conflict.
     * Values are compared as Java values, so values that format alike but differ, such as byte counts rounded to two
     * decimal places, still make a conflict.
     */
    private static PropertyRow combine(final List<PropertyRow> rows)
    {
      final PropertyRow first = rows.get(0);
      final PropertyRow combined = new PropertyRow(
          first.property,
          first.configClass,
          first.valueType,
          first.valueSource,
          first.status,
          first.error
      );
      combined.configured = first.configured;
      final Set<Object> effectiveValues = new HashSet<>();
      final Set<Object> defaultValues = new HashSet<>();
      final Set<Long> changedValues = new HashSet<>();
      boolean conflict = false;
      for (final PropertyRow row : rows) {
        if (!Objects.equals(combined.configClass, row.configClass)) {
          combined.configClass = null;
        }
        if (!Objects.equals(first.valueType, row.valueType)) {
          combined.valueType = null;
          conflict = true;
        }
        if (!Objects.equals(combined.configured, row.configured)) {
          combined.configured = null;
        }
        // Redacted rows have no values to compare, only whether they differ from their defaults.
        if (AVAILABLE.equals(row.status) && !row.redacted) {
          if (effectiveValues.isEmpty()) {
            combined.effective = row.effective;
          }
          effectiveValues.add(row.effectiveComparable);
        }
        if (AVAILABLE.equals(row.status) && row.changed != null) {
          changedValues.add(row.changed);
        }
        if (row.hasDefault && !row.redacted) {
          if (defaultValues.isEmpty()) {
            combined.defaultValue = row.defaultValue;
            combined.hasDefault = true;
          }
          defaultValues.add(row.defaultComparable);
        }
        combined.redacted |= row.redacted;
        if (SOURCE_PRECEDENCE.indexOf(row.valueSource) > SOURCE_PRECEDENCE.indexOf(combined.valueSource)) {
          combined.valueSource = row.valueSource;
        }
        if (!worse(combined.status, row.status).equals(combined.status)) {
          combined.status = row.status;
          combined.error = row.error;
        }
      }
      conflict |= effectiveValues.size() > 1 || defaultValues.size() > 1 || changedValues.size() > 1;
      combined.changed = changedValues.size() == 1 ? changedValues.iterator().next() : null;
      if (conflict && !ERROR.equals(combined.status)) {
        combined.status = CONFLICT;
        combined.error = "Configuration consumers disagree on type, effective value, or default value";
      }
      return combined;
    }

    private Object[] toArray(final DruidNode node, final String nodeRoles)
    {
      final boolean available = AVAILABLE.equals(status);
      final boolean showDefault = hasDefault && !redacted && !CONFLICT.equals(status) && !ERROR.equals(status);
      return new Object[]{
          node.getHostAndPortToUse(),
          node.getServiceName(),
          nodeRoles,
          property,
          configClass,
          valueType,
          valueSource,
          redacted ? null : configured,
          available && !redacted ? effective : null,
          showDefault ? defaultValue : null,
          available ? changed : null,
          redacted ? 1L : 0L,
          status,
          error
      };
    }
  }
}
