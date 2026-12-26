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
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.BeanProperty;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.KeyDeserializer;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.introspect.AnnotatedClass;
import com.fasterxml.jackson.databind.introspect.AnnotatedClassResolver;
import com.fasterxml.jackson.databind.introspect.AnnotatedField;
import com.fasterxml.jackson.databind.introspect.AnnotatedMember;
import com.fasterxml.jackson.databind.introspect.AnnotatedMethod;
import com.fasterxml.jackson.databind.introspect.AnnotationMap;
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.util.ClassUtil;
import com.fasterxml.jackson.databind.util.TokenBuffer;
import com.google.inject.Binding;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.spi.InstanceBinding;
import com.google.inject.spi.ProviderInstanceBinding;
import jakarta.validation.Validator;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.HumanReadableBytesRange;
import org.apache.druid.metadata.DefaultPasswordProvider;
import org.apache.druid.metadata.DynamicConfigProvider;
import org.apache.druid.metadata.EnvironmentVariableDynamicConfigProvider;
import org.apache.druid.metadata.EnvironmentVariablePasswordProvider;
import org.apache.druid.metadata.MapStringDynamicConfigProvider;
import org.apache.druid.metadata.PasswordProvider;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.DruidNode;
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
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * Discovers installed JsonConfigProvider bindings without provisioning them.
 * Scalar values are read from the already initialized objects, including collections of scalars.
 * Secret providers are never invoked, and neither are object serializers, except a serializer that a configuration
 * class names for a property whose value is neither a container nor holds secrets, which is used only if it writes a
 * scalar.
 * Secrets are found only by the types that configurations declare for them, {@link PasswordProvider} and
 * {@link DynamicConfigProvider}, never by the names of properties or keys.
 * A secret provider is masked wherever it appears in an effective or default value, and a property declared as one
 * shows no value at all, except the providers in {@link #SHOWN_SECRET_PROVIDERS}, which are shown as JSON.
 * A configured value is shown as it is written, unless the property's type may hold a secret provider anywhere in it,
 * in which case it is hidden, since the secret cannot be told apart from the rest of the text.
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
  private static final String VALUE_TYPE_ENUM = "Enum";
  private static final String CONSTRAINT_VALUES = "values";

  /**
   * Secret providers whose JSON names where the secret is read from, such as an environment variable, and never holds
   * the secret itself, so they are shown rather than masked.
   * Only these exact classes are shown, since a subclass could add a property that holds the secret.
   */
  private static final Set<Class<?>> SHOWN_SECRET_PROVIDERS = Set.of(
      EnvironmentVariablePasswordProvider.class,
      EnvironmentVariableDynamicConfigProvider.class
  );
  private static final int MAX_JSON_DEPTH = 16;
  /**
   * Columns that depend on the effective or default values of the properties.
   * The values are read through the config objects' getters, collections are serialized as JSON, and defaults are
   * built, only when one of these columns is read.
   * Reading a value can fail, which makes the row an error, so the status columns also depend on the values.
   */
  private static final List<String> VALUE_COLUMNS =
      List.of("effective_value", "default_value", "is_changed", "status", "error_message");

  private final Injector injector;
  private final ObjectMapper mapper;
  private final ObjectMapper accessorMapper;
  private final Properties properties;
  private final DruidNode node;
  private final String nodeRoles;
  private final Validator validator;
  private final Map<DefaultKey, DefaultConfig> defaults = new ConcurrentHashMap<>();

  @Inject
  public ConfigurationTableDataProvider(
      final Injector injector,
      final ObjectMapper mapper,
      final Properties properties,
      @Self final DruidNode node,
      @Self final Set<NodeRole> nodeRoles,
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
      final Class<?> configClass = rowClass(provider);
      final String base = provider.getPropertyBase();
      final String prefix = propertyPrefix(base);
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
   * Providers are told apart by the prefix and the class that their rows show, which is the class of the created
   * object, or the bound class before the object is created, so no two rows have the same property and class.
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
            new ProviderKey(propertyPrefix(provider.getPropertyBase()), rowClass(provider)),
            provider,
            (kept, other) -> kept.getInitializedConfig() == null && other.getInitializedConfig() != null ? other : kept
        );
      }
    }
    return providers.values();
  }

  /**
   * Returns the class that the rows of a provider show: the class of its object, or its bound class before the object
   * is created.
   */
  private static Class<?> rowClass(final JsonConfigProvider<?> provider)
  {
    final Object config = provider.getInitializedConfig();
    return config == null ? provider.getConfigClass() : config.getClass();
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

  /**
   * Returns the prefix of the properties of a binding, without the trailing dot that a property base may have, so
   * that bindings at foo and foo. are the same.
   */
  private static String propertyPrefix(final String base)
  {
    return base.endsWith(".") ? base.substring(0, base.length() - 1) : base;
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
    // When the default has another subtype of a polymorphic type, the defaults of the selected subtype are used.
    final DefaultConfig typeDefault = defaultConfig.value == null || type.isInstance(defaultConfig.value)
                                      ? defaultConfig
                                      : subtypeDefault(declaredType, config, inspection.readValues);
    final List<BeanPropertyDefinition> definitions = mapper.getDeserializationConfig()
        .introspect(mapper.constructType(type)).findProperties().stream()
        .filter(BeanPropertyDefinition::couldDeserialize).toList();
    if (!inspection.ancestors.add(type)) {
      inspection.rows.add(
          inspection.unsupported(
            prefix,
            describe(mapper.constructType(type), null),
            valueStatus,
            valueSource(inspection, prefix)
        )
      );
      return;
    }
    try {
      final TypeSerializer typeSerializer = findTypePropertySerializer(declaredType);
      if (typeSerializer != null
          && definitions.stream().noneMatch(p -> p.getName().equals(typeSerializer.getPropertyName()))) {
        // The type is compared with the default whatever its type, unlike the properties of the selected type.
        appendTypeProperty(inspection, prefix, config, defaultConfig, declaredType, typeSerializer, valueStatus);
      }
      // A configuration class without properties, such as TopNQueryConfig, has nothing to configure, so it has no rows.
      // A nested object without properties has a value that cannot be shown, so it is unsupported.
      if (definitions.isEmpty() && typeSerializer == null && !prefix.equals(inspection.rootPrefix)) {
        inspection.rows.add(
            inspection.unsupported(
            prefix,
            describe(mapper.constructType(type), null),
            valueStatus,
            valueSource(inspection, prefix)
        )
        );
      }
      final Map<String, AnnotatedMember> getters = findGetters(type);
      for (final BeanPropertyDefinition property : definitions) {
        final String name = prefix + "." + property.getName();
        final JavaType propertyType = property.getPrimaryType();
        final Class<?> rawType = propertyType.getRawClass();
        final String valueSource = valueSource(inspection, name);
        final TypeDescription description = describe(propertyType, property);
        if (isSecretProperty(property)) {
          inspection.rows.add(
              redacted(inspection, property, description, name, valueSource, config, typeDefault, valueStatus)
          );
          continue;
        }
        final boolean holdsSecrets = holdsSecrets(property, propertyType);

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
          // Neither is a value of a type that is not concrete, such as Object, since its value or default can be any
          // object, including a secret provider.
          final JsonSerializer<Object> namedSerializer =
              scalar || scalarCollection || propertyType.isContainerType() || !isConcrete(rawType)
              ? null
              : findPropertySerializer(property, getters);
          final JsonSerializer<Object> serializer = namedSerializer == null || holdsSecrets ? null : namedSerializer;
          // Maps and collections of objects are shown as JSON text, built only from their scalar values, with secret
          // providers masked, so custom serializers, which may resolve credentials, are never invoked.
          final boolean container = !scalar && !scalarCollection && serializer == null
                                    && propertyType.isContainerType();
          // An interface is inspected only if Jackson selects its implementation by a type name property, such as
          // druid.indexing.formats.indexSpec.segmentLoader.type, so its properties are those of the selected type.
          if (!scalar && !scalarCollection && !container && serializer == null
              && (rawType == Object.class || (rawType.isInterface() && findTypePropertySerializer(rawType) == null))) {
            final PropertyRow row = inspection.unsupported(name, description, valueStatus, valueSource);
            setConfigured(row, name, holdsSecrets);
            inspection.rows.add(row);
            continue;
          }
          if (scalar || scalarCollection || serializer != null) {
            final AnnotatedMember accessor = getters.getOrDefault(property.getInternalName(), property.getAccessor());
            inspection.rows.add(
                scalarProperty(
                    inspection,
                    name,
                    propertyType,
                    description,
                    valueSource,
                    accessor,
                    config,
                    typeDefault,
                    valueStatus,
                    serializer,
                    holdsSecrets
                )
            );
          } else if (container) {
            final AnnotatedMember accessor = getters.getOrDefault(property.getInternalName(), property.getAccessor());
            inspection.rows.add(
                jsonProperty(
                    inspection,
                    name,
                    description,
                    holdsSecrets,
                    valueSource,
                    accessor,
                    config,
                    typeDefault,
                    valueStatus
                )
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
          final PropertyRow row = inspection.unsupported(name, description, valueStatus, valueSource);
          setConfigured(row, name, holdsSecrets);
          inspection.rows.add(row);
        }
        catch (final JsonProcessingException | RuntimeException | LinkageError e) {
          final PropertyRow row = new PropertyRow(
              name,
              inspection.configClass,
              description,
              valueSource,
              ERROR,
              "Unable to read configuration property"
          );
          // The configured value does not depend on reading the property, so it does not change with the columns
          // that are read.
          // It is hidden like any configured value whose type may hold secrets.
          setConfigured(row, name, holdsSecrets);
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
      final Class<?> declaredType,
      final TypeSerializer typeSerializer,
      final String valueStatus
  )
  {
    final String name = prefix + "." + typeSerializer.getPropertyName();
    final TypeDescription description = describeTypeProperty(declaredType);
    final PropertyRow row = new PropertyRow(
        name,
        inspection.configClass,
        description,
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
          description,
          valueSource(inspection, name),
          ERROR,
          "Unable to read configuration property"
      );
      error.configured = properties.getProperty(name);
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
    row.configured = properties.getProperty(name);
    row.effective = effective;
    row.defaultValue = defaultValue;
    row.hasDefault = hasDefault;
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
      final TypeDescription description,
      final String valueSource,
      @Nullable final AnnotatedMember accessor,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final String valueStatus,
      @Nullable final JsonSerializer<Object> serializer,
      final boolean holdsSecrets
  ) throws JsonProcessingException
  {
    final PropertyRow row = new PropertyRow(
        name,
        inspection.configClass,
        description,
        valueSource,
        accessor == null ? worse(valueStatus, UNSUPPORTED) : valueStatus,
        null
    );
    // A collection is configured as JSON text, which is written compactly, like its effective value.
    if (propertyType.isContainerType()) {
      setConfigured(row, name, holdsSecrets);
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
   * Returns whether a sensitive value hides nothing: it is null, an empty string or collection, or an empty password or
   * map of secrets.
   * Only a {@link DefaultPasswordProvider} and a {@link MapStringDynamicConfigProvider} are read, since they hold their
   * secrets, while other providers may resolve them.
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
    } else if (value instanceof MapStringDynamicConfigProvider provider) {
      return provider.getConfig() == null || provider.getConfig().isEmpty();
    } else {
      return false;
    }
  }

  /**
   * Returns the row of a property declared as a secret provider.
   * Its configured, effective, and default values are masked, unless they are empty or a provider that is shown.
   * Only fields are read, never getters, which may resolve secrets, to compare the value with its default.
   */
  private PropertyRow redacted(
      final Inspection inspection,
      final BeanPropertyDefinition property,
      final TypeDescription description,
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
        description,
        valueSource,
        valueStatus,
        null
    );
    setSecretConfigured(row, name, property.getPrimaryType());
    final AnnotatedMember field = secretField(property);
    if (AVAILABLE.equals(valueStatus) && inspection.readValues) {
      if (field == null) {
        // The value can only be read through a getter, which may resolve a secret, so it is assumed to be set.
        row.effective = MASK;
        return row;
      }
      try {
        field.fixAccess(true);
        final Object value = config == null ? null : field.getValue(config);
        row.effective = secretText(value);
        final DefaultConfig propertyDefault = readDefault(field, defaultConfig);
        if (propertyDefault.known) {
          row.defaultValue = secretText(propertyDefault.value);
          row.hasDefault = true;
          row.changed = isSameValue(value, propertyDefault.value) ? 0L : 1L;
        }
      }
      catch (final JsonProcessingException | RuntimeException e) {
        // Whether the value is set, or differs from its default, is unknown, so it is assumed to be set.
        row.effective = MASK;
        row.defaultValue = null;
        row.hasDefault = false;
      }
    }
    return row;
  }

  /**
   * Returns the row of a map or a collection of objects, whose values are shown as JSON text.
   * The text is built only from scalar values, and secret providers are masked, while its other values are still
   * shown.
   */
  private PropertyRow jsonProperty(
      final Inspection inspection,
      final String name,
      final TypeDescription description,
      final boolean holdsSecrets,
      final String valueSource,
      @Nullable final AnnotatedMember accessor,
      @Nullable final Object config,
      final DefaultConfig defaultConfig,
      final String valueStatus
  ) throws JsonProcessingException
  {
    try {
      final PropertyRow row = new PropertyRow(
          name,
          inspection.configClass,
          description,
          valueSource,
          accessor == null ? worse(valueStatus, UNSUPPORTED) : valueStatus,
          null
      );
      setConfigured(row, name, holdsSecrets);
      readJsonValues(inspection, name, row, accessor, config, defaultConfig, valueStatus);
      return row;
    }
    catch (final UnsupportedValueException e) {
      final PropertyRow row = inspection.unsupported(name, description, valueStatus, valueSource);
      setConfigured(row, name, holdsSecrets);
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
      final String valueStatus
  ) throws JsonProcessingException
  {
    if (accessor != null) {
      accessor.fixAccess(true);
      // A configuration is initialized if its status is available, even if this nested part of it is null.
      final boolean readValue = inspection.readValues && AVAILABLE.equals(valueStatus);
      final Object value = readValue && config != null ? accessor.getValue(config) : null;
      if (readValue) {
        row.effective = jsonValue(name, value);
      }
      if (inspection.readValues) {
        final DefaultConfig propertyDefault = readDefault(accessor, defaultConfig);
        if (propertyDefault.known) {
          try {
            row.defaultValue = jsonValue(name, propertyDefault.value);
            row.hasDefault = true;
            if (readValue) {
              // Values are compared before masking, so a changed secret is reported as changed, as for scalars.
              row.changed = Objects.equals(
                  plainValue(name, value, false, 0),
                  plainValue(name, propertyDefault.value, false, 0)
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
  private String jsonValue(final String path, @Nullable final Object value)
      throws JsonProcessingException
  {
    return value == null ? null : mapper.writeValueAsString(plainValue(path, value, true, 0));
  }

  /**
   * Copies a configuration value into plain maps, lists, and scalars, which are safe to serialize.
   * Beans are copied through their deserializable properties, with the type name of a polymorphic bean.
   * Secret providers are masked, and properties declared as secret providers are read only through their fields, unless
   * masking is false, which copies them unmasked to compare values.
   * Map keys must be scalars, which are copied as their text, since the text of another key object could reveal a
   * secret.
   */
  @Nullable
  private Object plainValue(
      final String path,
      @Nullable final Object value,
      final boolean masking,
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
      return secretValue(value, masking);
    }
    if (value instanceof Class<?> || value instanceof Enum<?> || isScalar(value.getClass())) {
      return scalarValue(value, value.getClass());
    }
    if (value instanceof Map<?, ?> map) {
      final Map<String, Object> copy = new TreeMap<>();
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final Object key = entry.getKey();
        if (key == null || !(key instanceof Class<?> || key instanceof Enum<?> || isScalar(key.getClass()))) {
          throw new UnsupportedValueException();
        }
        final String text = String.valueOf(scalarValue(key, key.getClass()));
        copy.put(text, plainValue(path + "." + text, entry.getValue(), masking, depth + 1));
      }
      return copy;
    }
    if (value instanceof Collection<?> || value.getClass().isArray()) {
      final List<Object> copy = new ArrayList<>();
      if (value instanceof Set<?> set && !(value instanceof SortedSet<?>) && !(value instanceof EnumSet<?>)) {
        // The iteration order of a set is not part of its value, so its elements are sorted by their JSON text, which
        // makes equal sets compare and show the same.
        final Map<String, List<Object>> sorted = new TreeMap<>();
        for (final Object element : set) {
          final Object plain = plainValue(path, element, masking, depth + 1);
          sorted.computeIfAbsent(mapper.writeValueAsString(plain), key -> new ArrayList<>()).add(plain);
        }
        sorted.values().forEach(copy::addAll);
      } else if (value instanceof Collection<?> collection) {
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
    if (jsonValue != null && !holdsSecrets(null, valueType)) {
      jsonValue.fixAccess(true);
      return plainValue(path, jsonValue.getValue(value), masking, depth + 1);
    }
    return beanValue(path, value, masking, depth);
  }

  private Map<String, Object> beanValue(
      final String path,
      final Object value,
      final boolean masking,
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
      if (isSecretProperty(property)) {
        // Only fields are read to compare secrets, never getters, which may resolve them.
        // A secret that can be read only through a getter is assumed to be set.
        final AnnotatedMember field = secretField(property);
        if (field == null) {
          copy.put(property.getName(), masking ? MASK : null);
          continue;
        }
        field.fixAccess(true);
        final Object secret = field.getValue(value);
        copy.put(property.getName(), secretValue(secret, masking));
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

  /**
   * Sets the configured value of a property declared as a secret provider, from the provider that its text is read as.
   * A provider that is shown is written as its JSON, which leaves out any field that reading the text ignores, since
   * such a field could hold a secret.
   * Any other value is masked, including text that is not JSON, which is read as a plain password.
   */
  private void setSecretConfigured(final PropertyRow row, final String name, final JavaType type)
  {
    final String text = properties.getProperty(name);
    if (isEmptyText(text)) {
      return;
    }
    try {
      row.configured = secretText(mapper.convertValue(mapper.readTree(text), type));
    }
    catch (final JsonProcessingException | RuntimeException e) {
      row.configured = MASK;
    }
  }

  /**
   * Returns a secret provider as text: its JSON if it is shown, null if it is empty, and masked otherwise.
   */
  @Nullable
  private String secretText(@Nullable final Object secret) throws JsonProcessingException
  {
    final Object value = secretValue(secret, true);
    return value == null || value instanceof String ? (String) value : mapper.writeValueAsString(value);
  }

  /**
   * Returns the field that holds a secret property, or null if there is none.
   * Jackson does not list a private field that is not annotated, such as one set through a creator and read through a
   * getter, so such a field is found by the name of the property, if it is declared as a secret provider.
   * Secrets are read from fields, never through getters, which may resolve them.
   */
  @Nullable
  private static AnnotatedMember secretField(final BeanPropertyDefinition property)
  {
    if (property.getField() != null) {
      return property.getField();
    }
    final AnnotatedMember primary = property.getPrimaryMember();
    if (primary == null) {
      return null;
    }
    for (Class<?> type = primary.getDeclaringClass(); type != null && type != Object.class; type = type.getSuperclass()) {
      for (final Field field : type.getDeclaredFields()) {
        if ((field.getName().equals(property.getName()) || field.getName().equals(property.getInternalName()))
            && !Modifier.isStatic(field.getModifiers())
            && isSecretType(field.getType())) {
          return new AnnotatedField(null, field, new AnnotationMap());
        }
      }
    }
    return null;
  }

  private static boolean isConcrete(final Class<?> type)
  {
    return type != Object.class && !type.isInterface() && !Modifier.isAbstract(type.getModifiers());
  }

  private static boolean isShownSecretProvider(@Nullable final Object value)
  {
    return value != null && SHOWN_SECRET_PROVIDERS.contains(value.getClass());
  }

  /**
   * Returns a secret provider as a plain value: its JSON form if it is shown, null if it is empty, and masked otherwise.
   */
  @Nullable
  private Object secretValue(@Nullable final Object secret, final boolean masking)
  {
    if (isShownSecretProvider(secret)) {
      return mapper.convertValue(secret, Object.class);
    }
    if (isEmpty(secret)) {
      return null;
    }
    // Without masking, the value is copied to be compared, in a form that compares equal to an equal provider.
    return masking ? MASK : comparable(secret);
  }

  /**
   * Sets the configured value of a row.
   * The configured text of a property whose type may hold secrets is masked, unless it is empty.
   * Other configured text is shown as it is, except JSON arrays and objects, which are written compactly, as effective
   * values are written.
   */
  private void setConfigured(final PropertyRow row, final String name, final boolean holdsSecrets)
  {
    final String text = properties.getProperty(name);
    if (holdsSecrets) {
      row.configured = isEmptyText(text) ? null : MASK;
    } else {
      row.configured = compactJson(text);
    }
  }

  @Nullable
  private String compactJson(@Nullable final String text)
  {
    if (text == null) {
      return null;
    }
    try {
      final JsonNode node = mapper.readTree(text);
      return node != null && node.isContainerNode() ? mapper.writeValueAsString(node) : text;
    }
    catch (final JsonProcessingException | RuntimeException e) {
      return text;
    }
  }

  /**
   * Returns whether configured text holds no value: it is null or blank, or JSON null, an empty string, an empty
   * array, or an empty object.
   */
  private boolean isEmptyText(@Nullable final String text)
  {
    if (text == null || text.isBlank()) {
      return true;
    }
    try {
      return isEmptyNode(mapper.readTree(text));
    }
    catch (final JsonProcessingException | RuntimeException e) {
      return false;
    }
  }

  private static boolean isEmptyNode(@Nullable final JsonNode node)
  {
    return node == null
           || node.isMissingNode()
           || node.isNull()
           || (node.isTextual() && node.asText().isEmpty())
           || (node.isContainerNode() && node.isEmpty());
  }

  private static boolean isCustomDeserializer(@Nullable final JsonDeserialize annotation)
  {
    return annotation != null
           && (annotation.using() != JsonDeserializer.None.class
               || annotation.contentUsing() != JsonDeserializer.None.class
               || annotation.keyUsing() != KeyDeserializer.None.class);
  }

  /**
   * Returns whether a property names a custom deserializer on its field, setter, constructor parameter, or getter.
   */
  private static boolean hasCustomDeserializer(final BeanPropertyDefinition property)
  {
    return members(property).anyMatch(member -> isCustomDeserializer(member.getAnnotation(JsonDeserialize.class)));
  }

  /**
   * Returns whether a property is declared as a secret provider by its field, setter, constructor parameter, or
   * getter.
   * A getter may return a different type than the field it reads, so every member is checked.
   */
  private static boolean isSecretProperty(final BeanPropertyDefinition property)
  {
    final List<Class<?>> types = new ArrayList<>();
    if (property.getField() != null) {
      types.add(property.getField().getRawType());
    }
    if (property.getSetter() != null && property.getSetter().getParameterCount() == 1) {
      types.add(property.getSetter().getRawParameterType(0));
    }
    if (property.getConstructorParameter() != null) {
      types.add(property.getConstructorParameter().getRawType());
    }
    if (property.getGetter() != null) {
      types.add(property.getGetter().getRawType());
    }
    types.add(property.getPrimaryType().getRawClass());
    return types.stream().anyMatch(ConfigurationTableDataProvider::isSecretType);
  }

  private static Stream<AnnotatedMember> members(final BeanPropertyDefinition property)
  {
    return Stream.of(
        property.getField(),
        property.getSetter(),
        property.getConstructorParameter(),
        property.getGetter()
    ).filter(Objects::nonNull);
  }

  /**
   * Returns whether a value of a property may hold a secret provider anywhere in it, judged only by the types that the
   * configuration declares.
   * The declared types are followed through maps, collections, beans, and the registered subtypes of name-based
   * polymorphic types.
   * A value of type Object holds only maps, lists, and scalars, unless a custom deserializer builds it, which may build
   * anything.
   * A type whose subtypes cannot be listed, such as an interface without a type name or a type selected by class name,
   * may hold secrets, and so may a type nested too deeply or one that cannot be inspected.
   */
  private boolean holdsSecrets(@Nullable final BeanPropertyDefinition property, final JavaType type)
  {
    try {
      return (property != null && isSecretProperty(property))
             || holdsSecrets(type, property != null && hasCustomDeserializer(property), new HashSet<>(), 0);
    }
    catch (final JsonProcessingException | RuntimeException | LinkageError e) {
      return true;
    }
  }

  private boolean holdsSecrets(
      final JavaType type,
      final boolean customDeserialized,
      final Set<List<Object>> checked,
      final int depth
  ) throws JsonProcessingException
  {
    final Class<?> raw = type.getRawClass();
    if (isSecretType(raw) || depth > MAX_JSON_DEPTH) {
      return true;
    }
    if (isScalar(raw) || isStringValued(raw)) {
      return false;
    }
    final boolean custom = customDeserialized || isCustomDeserializer(raw.getAnnotation(JsonDeserialize.class));
    if (raw == Object.class) {
      return custom;
    }
    if (type.isContainerType()) {
      final JavaType key = type.getKeyType();
      final JavaType content = type.getContentType();
      return (key != null && holdsSecrets(key, custom, checked, depth + 1))
             || (content != null && holdsSecrets(content, custom, checked, depth + 1));
    }
    if (!checked.add(List.of(raw, custom))) {
      // The type is already being checked, further up its own properties.
      return false;
    }
    final TypeSerializer typeSerializer = mapper.getSerializerProviderInstance().findTypeSerializer(type);
    if (typeSerializer != null) {
      if (typeSerializer.getTypeIdResolver().getMechanism() != JsonTypeInfo.Id.NAME) {
        // A type selected by class name, or by a custom resolver, can be any class.
        return true;
      }
      final AnnotatedClass annotated =
          AnnotatedClassResolver.resolveWithoutSuperTypes(mapper.getDeserializationConfig(), raw);
      for (final NamedType named : mapper.getSubtypeResolver()
                                         .collectAndResolveSubtypesByTypeId(mapper.getDeserializationConfig(), annotated)) {
        if (named.getType() != raw && holdsSecrets(mapper.constructType(named.getType()), custom, checked, depth + 1)) {
          return true;
        }
      }
      final JsonTypeInfo typeInfo = raw.getAnnotation(JsonTypeInfo.class);
      if (typeInfo != null
          && typeInfo.defaultImpl() != JsonTypeInfo.class
          && typeInfo.defaultImpl() != Void.class
          && typeInfo.defaultImpl() != raw
          && holdsSecrets(mapper.constructType(typeInfo.defaultImpl()), custom, checked, depth + 1)) {
        return true;
      }
    } else if (type.isInterface() || type.isAbstract()) {
      // The implementation that Jackson builds cannot be known.
      return true;
    }
    if (type.isInterface() || type.isAbstract()) {
      return false;
    }
    final BeanDescription description = mapper.getDeserializationConfig().introspect(type);
    for (final BeanPropertyDefinition property : description.findProperties()) {
      if (property.couldDeserialize()
          && (isSecretProperty(property)
              || holdsSecrets(property.getPrimaryType(), custom || hasCustomDeserializer(property), checked, depth + 1))) {
        return true;
      }
    }
    // Properties that are not declared are read by an any-setter, as values of its declared type.
    final AnnotatedMember anySetter = description.findAnySetterAccessor();
    if (anySetter != null) {
      final JavaType valueType;
      if (anySetter instanceof AnnotatedMethod method && method.getParameterCount() == 2) {
        valueType = method.getParameterType(1);
      } else if (anySetter.getType().getContentType() != null) {
        valueType = anySetter.getType().getContentType();
      } else {
        valueType = mapper.constructType(Object.class);
      }
      return holdsSecrets(
          valueType,
          custom || isCustomDeserializer(anySetter.getAnnotation(JsonDeserialize.class)),
          checked,
          depth + 1
      );
    }
    return false;
  }

  private static boolean isSecretType(final Class<?> type)
  {
    return PasswordProvider.class.isAssignableFrom(type) || DynamicConfigProvider.class.isAssignableFrom(type);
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
   * Returns the default of the subtype of a name-based polymorphic type that a value has, built from its type name
   * alone, with injection limited as for default configurations.
   * The default is unknown if the type is not polymorphic, or the subtype cannot be built without other properties.
   */
  private DefaultConfig subtypeDefault(
      final Class<?> declaredType,
      @Nullable final Object config,
      final boolean readValues
  )
  {
    if (config == null || !readValues) {
      return DefaultConfig.UNKNOWN;
    }
    try {
      final TypeSerializer typeSerializer = findTypePropertySerializer(declaredType);
      if (typeSerializer == null) {
        return DefaultConfig.UNKNOWN;
      }
      final String typeId = typeSerializer.getTypeIdResolver().idFromValue(config);
      final Object value = mapper.copy()
                                 .setInjectableValues(new DefaultInjectableValues())
                                 .convertValue(Map.of(typeSerializer.getPropertyName(), typeId), declaredType);
      return config.getClass().isInstance(value) ? new DefaultConfig(true, value) : DefaultConfig.UNKNOWN;
    }
    catch (final JsonProcessingException | RuntimeException | LinkageError e) {
      return DefaultConfig.UNKNOWN;
    }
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
    return findInParentJson(rootPrefix, name) != null
           ? SOURCE_PARENT_JSON
           : properties.getProperty(name) == null ? SOURCE_DEFAULT : SOURCE_PROPERTY;
  }

  /**
   * Returns the value that the JSON object of a parent property sets for a property, or null if no parent sets it.
   */
  @Nullable
  private JsonNode findInParentJson(final String rootPrefix, final String name)
  {
    if (name.length() > rootPrefix.length()) {
      final String relative = name.substring(rootPrefix.length() + 1);
      for (int dot = relative.indexOf('.'); dot >= 0; dot = relative.indexOf('.', dot + 1)) {
        final String parent = properties.getProperty(rootPrefix + "." + relative.substring(0, dot));
        final JsonNode node = parent == null ? null : findPath(parent, relative.substring(dot + 1));
        if (node != null) {
          return node;
        }
      }
    }
    return null;
  }

  /**
   * Returns the value that the JSON object in a property value sets at the given dot-separated path, or null if it
   * sets none.
   */
  @Nullable
  private JsonNode findPath(final String json, final String path)
  {
    try {
      JsonNode current = mapper.readTree(json);
      int start = 0;
      for (int dot = path.indexOf('.'); current != null; dot = path.indexOf('.', start)) {
        if (!current.isObject()) {
          return null;
        }
        current = current.get(dot < 0 ? path.substring(start) : path.substring(start, dot));
        if (dot < 0) {
          return current;
        }
        start = dot + 1;
      }
      return null;
    }
    catch (final JsonProcessingException | RuntimeException e) {
      return null;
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

  /**
   * Describes the type of a property: its logical type and the constraints on its values.
   * Describing a type never fails, since a row is listed whatever its type.
   */
  private TypeDescription describe(final JavaType type, @Nullable final BeanPropertyDefinition property)
  {
    String valueType;
    try {
      valueType = valueType(type, 0);
    }
    catch (final RuntimeException | LinkageError e) {
      valueType = simpleName(type.getRawClass());
    }
    Map<String, Object> constraints;
    try {
      constraints = constraints(type, property);
    }
    catch (final RuntimeException | LinkageError e) {
      constraints = null;
    }
    return new TypeDescription(valueType, constraints);
  }

  /**
   * Describes a Jackson type name property, such as druid.cache.type.
   * Its values are the names of the subtypes registered on this process, which depend on the extensions it loads.
   */
  private TypeDescription describeTypeProperty(final Class<?> declaredType)
  {
    Map<String, Object> constraints = null;
    try {
      final AnnotatedClass annotated =
          AnnotatedClassResolver.resolveWithoutSuperTypes(mapper.getDeserializationConfig(), declaredType);
      final SortedSet<String> names = new TreeSet<>();
      for (final NamedType named : mapper.getSubtypeResolver()
                                         .collectAndResolveSubtypesByTypeId(mapper.getDeserializationConfig(), annotated)) {
        if (named.getName() != null) {
          names.add(named.getName());
        }
      }
      if (!names.isEmpty()) {
        constraints = Map.of(CONSTRAINT_VALUES, List.copyOf(names));
      }
    }
    catch (final RuntimeException | LinkageError e) {
      // The subtypes are unknown.
    }
    return new TypeDescription(VALUE_TYPE_ENUM, constraints);
  }

  /**
   * Returns the logical type of a property, such as Long, Duration, or Array&lt;String&gt;.
   * A type without a logical type, such as a configuration bean or a polymorphic type, is named by its simple class
   * name.
   */
  private String valueType(@Nullable final JavaType type, final int depth)
  {
    if (type == null) {
      return "Json";
    }
    final Class<?> raw = type.getRawClass();
    if (isSecretType(raw)) {
      return "Secret";
    } else if (raw == boolean.class || raw == Boolean.class) {
      return "Boolean";
    } else if (raw == byte.class || raw == Byte.class || raw == short.class || raw == Short.class
               || raw == int.class || raw == Integer.class) {
      return "Integer";
    } else if (raw == long.class || raw == Long.class || raw == BigInteger.class) {
      return "Long";
    } else if (raw == float.class || raw == Float.class) {
      return "Float";
    } else if (raw == double.class || raw == Double.class || raw == BigDecimal.class) {
      return "Double";
    } else if (raw == String.class || raw == char.class || raw == Character.class) {
      return "String";
    } else if (raw == Class.class) {
      return "Class";
    } else if (raw.isEnum()) {
      return VALUE_TYPE_ENUM;
    } else if (raw == HumanReadableBytes.class) {
      return "HumanReadableBytes";
    } else if (raw == Period.class || raw == Duration.class || raw == java.time.Duration.class) {
      return "Duration";
    } else if (DateTime.class.isAssignableFrom(raw)) {
      return "Timestamp";
    } else if (raw == Object.class || JsonNode.class.isAssignableFrom(raw) || depth > MAX_JSON_DEPTH) {
      return "Json";
    } else if (type.isArrayType() || type.isCollectionLikeType()) {
      return "Array<" + valueType(type.getContentType(), depth + 1) + ">";
    } else if (type.isMapLikeType()) {
      return "Map<" + valueType(type.getKeyType(), depth + 1) + ", " + valueType(type.getContentType(), depth + 1)
             + ">";
    } else if (File.class.isAssignableFrom(raw) || DateTimeZone.class.isAssignableFrom(raw) || isStringValued(raw)) {
      return "String";
    }
    return simpleName(raw);
  }

  private static String simpleName(final Class<?> type)
  {
    return type.getSimpleName().isEmpty() ? type.getName() : type.getSimpleName();
  }

  /**
   * Returns the constraints on the values of a property, or null if there are none.
   * The values of an enum, or of the elements of a collection of enums, are listed as Jackson writes them.
   * Bounds, patterns, and whether the value may be null come from the validation annotations of the property's field,
   * setter, constructor parameter, or getter.
   */
  @Nullable
  private Map<String, Object> constraints(final JavaType type, @Nullable final BeanPropertyDefinition property)
  {
    final Map<String, Object> constraints = new LinkedHashMap<>();
    final JavaType elementType = type.isArrayType() || type.isCollectionLikeType() ? type.getContentType() : type;
    if (elementType != null && elementType.getRawClass().isEnum()) {
      final List<String> values = new ArrayList<>();
      for (final Object constant : elementType.getRawClass().getEnumConstants()) {
        final JsonNode node = mapper.valueToTree(constant);
        values.add(node != null && node.isTextual() ? node.asText() : ((Enum<?>) constant).name());
      }
      constraints.put(CONSTRAINT_VALUES, values);
    }
    if (property != null) {
      members(property).forEach(member -> {
        final Min min = member.getAnnotation(Min.class);
        if (min != null) {
          constraints.put("min", min.value());
        }
        final Max max = member.getAnnotation(Max.class);
        if (max != null) {
          constraints.put("max", max.value());
        }
        final HumanReadableBytesRange range = member.getAnnotation(HumanReadableBytesRange.class);
        if (range != null) {
          constraints.put("min", range.min());
          // The default maximum is not a limit.
          if (range.max() != Long.MAX_VALUE) {
            constraints.put("max", range.max());
          }
        }
        final Pattern pattern = member.getAnnotation(Pattern.class);
        if (pattern != null) {
          constraints.put("pattern", pattern.regexp());
        }
        if (member.hasAnnotation(NotNull.class)) {
          constraints.put("notNull", true);
        }
      });
    }
    return constraints.isEmpty() ? null : constraints;
  }

  private static boolean isScalar(final Class<?> type)
  {
    return type.isPrimitive() || type == String.class || type == Boolean.class || type == Character.class
           || type == Integer.class || type == Long.class || type == Double.class || type == Float.class
           || type == Short.class || type == Byte.class || type.isEnum()
           || type == Duration.class || type == Period.class || type == HumanReadableBytes.class
           || File.class.isAssignableFrom(type) || DateTime.class.isAssignableFrom(type)
           || DateTimeZone.class.isAssignableFrom(type) || type == Class.class;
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
    if (value instanceof MapStringDynamicConfigProvider provider) {
      // The provider holds its secrets, but does not compare them, so its map is compared.
      return provider.getConfig();
    } else if (value instanceof Period period && period.getYears() == 0 && period.getMonths() == 0) {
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
    // The iteration order of a set is not part of its value, so equal sets are written the same way, sorted by the
    // JSON text of their elements.
    // A set declared as a LinkedHashSet keeps its order, which the configuration may use, as
    // druid.extensions.loadList does to load extensions in order.
    if (value instanceof Set<?>
        && !(value instanceof SortedSet<?>)
        && !(value instanceof EnumSet<?>)
        && !LinkedHashSet.class.isAssignableFrom(type.getRawClass())) {
      final Map<String, List<Object>> sorted = new TreeMap<>();
      for (final Object element : elements) {
        sorted.computeIfAbsent(mapper.writeValueAsString(element), key -> new ArrayList<>()).add(element);
      }
      elements.clear();
      sorted.values().forEach(elements::addAll);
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
        final TypeDescription type,
        final String valueStatus,
        final String valueSource
    )
    {
      return new PropertyRow(property, configClass, type, valueSource, worse(valueStatus, UNSUPPORTED), null);
    }
  }

  /**
   * Thrown when a JSON value contains an object that has no properties to copy, which makes the row unsupported.
   */
  private static class UnsupportedValueException extends IllegalArgumentException
  {
  }

  /**
   * The type of a property, as the value_type and constraints columns show it.
   */
  private record TypeDescription(String valueType, @Nullable Map<String, Object> constraints)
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
   * Identifies the rows of a provider: providers with the same key read the same properties into rows of the same
   * class.
   */
  private record ProviderKey(String propertyBase, Class<?> rowClass)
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
    @Nullable
    private final Map<String, Object> constraints;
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
    private final String status;
    @Nullable
    private final String error;

    private PropertyRow(
        final String property,
        @Nullable final String configClass,
        @Nullable final TypeDescription type,
        final String valueSource,
        final String status,
        @Nullable final String error
    )
    {
      this.property = property;
      this.configClass = configClass;
      this.valueType = type == null ? null : type.valueType();
      this.constraints = type == null ? null : type.constraints();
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
      final boolean showDefault = hasDefault && !ERROR.equals(status);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_SERVER, server);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_SERVICE_NAME, serviceName);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_NODE_ROLES, nodeRoles);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_PROPERTY, property);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_CONFIG_CLASS, configClass);
      writeString(group, row, columns, ConfigurationTableDescriptor.COL_VALUE_TYPE, valueType);
      final int constraintsColumn = ConfigurationTableDescriptor.COL_CONSTRAINTS.index;
      if (columns.isRead(constraintsColumn)) {
        group.setObject(constraintsColumn, row, constraints);
      }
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
          configured
      );
      writeString(
          group,
          row,
          columns,
          ConfigurationTableDescriptor.COL_EFFECTIVE_VALUE,
          available ? effective : null
      );
      final int changedColumn = ConfigurationTableDescriptor.COL_IS_CHANGED.index;
      if (columns.isRead(changedColumn)) {
        if (available && changed != null) {
          group.setLong(changedColumn, row, changed);
        } else {
          group.setNull(changedColumn, row);
        }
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
