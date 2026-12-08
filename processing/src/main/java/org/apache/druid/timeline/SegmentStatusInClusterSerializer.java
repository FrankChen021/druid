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

package org.apache.druid.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.SerializableString;
import com.fasterxml.jackson.core.io.SerializedString;
import com.fasterxml.jackson.core.json.JsonGeneratorImpl;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.BeanProperty;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.SerializationConfig;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.cfg.ConfigOverride;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.ser.BeanSerializerFactory;
import com.fasterxml.jackson.databind.ser.ContextualSerializer;
import com.fasterxml.jackson.databind.ser.ResolvableSerializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializerBase;
import com.fasterxml.jackson.databind.util.NameTransformer;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import org.apache.druid.timeline.partition.ShardSpec;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.StringWriter;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Serializer for {@link SegmentStatusInCluster}, used by the Coordinator's used-segments API that every Broker polls.
 * It writes exactly the bytes that Jackson's default serialization of the class writes, with the {@link DataSegment}
 * properties unwrapped, but avoids its per-segment costs.
 * <p>
 * It supports the mappers that Druid uses: JSON and Smile, with null values either written or left out, and any
 * escaping or pretty printing.
 * When the mapper is configured in a way that it doesn't reproduce, such as another property inclusion, sorted
 * properties, mixins, or an {@link Interval} not written as a string, it delegates to Jackson's default serializer
 * of the class, as it does when the class is unwrapped into another.
 * <ul>
 *   <li>Getters are called directly instead of through reflection.</li>
 *   <li>The response lists segments datasource by datasource, and the segments of a time chunk are adjacent, so
 *   consecutive segments usually share their {@code dataSource}, {@code interval}, {@code version}, {@code dimensions},
 *   {@code metrics} and {@code projections}.
 *   Each of these fields keeps the text of its last value, pre-encoded, and converts a value to text again only when
 *   it differs from the previous segment's.
 *   Field names are pre-encoded too.
 *   Text with surrogate pairs is written normally, because a UTF-8 generator escapes those pairs by default while
 *   pre-encoded strings would hold their UTF-8 bytes.</li>
 *   <li>The interval text is reused for the {@code identifier}.</li>
 *   <li>The partitions of a time chunk usually share one {@link CompactionState} instance, because {@link DataSegment}
 *   interns it. When writing JSON, it is serialized once and its text is written raw for the following segments that
 *   have the same instance.</li>
 * </ul>
 * Fields listed in the {@link #EXCLUDED_FIELDS_ATTRIBUTE} attribute of a serialization call are left out.
 * <p>
 * {@code SegmentStatusInClusterSerializerTest} checks the output against Jackson's default serialization, and fails if
 * a Jackson property of {@link DataSegment} or {@link SegmentStatusInCluster} is not written here.
 */
public class SegmentStatusInClusterSerializer extends StdSerializer<SegmentStatusInCluster>
    implements ContextualSerializer
{
  /**
   * Key of a per-call attribute, set with {@link com.fasterxml.jackson.databind.ObjectWriter#withAttribute}, whose
   * value is a {@code Set<ExcludableSegmentField>} of fields to leave out of the output.
   */
  public static final Object EXCLUDED_FIELDS_ATTRIBUTE = new Object();

  /**
   * Key of the per-call attribute that holds the {@link SegmentWriter} of one serialization call.
   */
  private static final Object SEGMENT_WRITER_ATTRIBUTE = new Object();

  // Properties of SegmentStatusInCluster
  private static final SerializedString OVERSHADOWED = new SerializedString("overshadowed");
  private static final SerializedString REPLICATION_FACTOR = new SerializedString("replicationFactor");
  private static final SerializedString NUM_ROWS = new SerializedString("numRows");
  private static final SerializedString REALTIME = new SerializedString("realtime");
  private static final SerializedString PUBLISHED = new SerializedString("published");
  private static final SerializedString COMPACTED = new SerializedString("compacted");
  // Properties of DataSegment
  private static final SerializedString DATA_SOURCE = new SerializedString("dataSource");
  private static final SerializedString INTERVAL = new SerializedString("interval");
  private static final SerializedString VERSION = new SerializedString("version");
  private static final SerializedString LOAD_SPEC = new SerializedString("loadSpec");
  private static final SerializedString DIMENSIONS = new SerializedString("dimensions");
  private static final SerializedString METRICS = new SerializedString("metrics");
  private static final SerializedString PROJECTIONS = new SerializedString("projections");
  private static final SerializedString CLUSTER_GROUPS = new SerializedString("clusterGroups");
  private static final SerializedString SHARD_SPEC = new SerializedString("shardSpec");
  private static final SerializedString LAST_COMPACTION_STATE = new SerializedString("lastCompactionState");
  private static final SerializedString BINARY_VERSION = new SerializedString("binaryVersion");
  private static final SerializedString SIZE = new SerializedString("size");
  private static final SerializedString TOTAL_ROWS = new SerializedString("totalRows");
  private static final SerializedString INDEXING_STATE_FINGERPRINT = new SerializedString("indexingStateFingerprint");
  private static final SerializedString IDENTIFIER = new SerializedString("identifier");

  /**
   * Whether the type serializers and {@link #writeNulls} come from {@link #createContextual}.
   * Jackson contextualizes a serializer before using it, so the instance created from the annotation is not expected
   * to serialize anything; if it does, it looks up the same values on every call.
   */
  private final boolean contextualized;
  @Nullable
  private final TypeSerializer loadSpecTypeSerializer;
  @Nullable
  private final TypeSerializer clusterGroupsTypeSerializer;
  @Nullable
  private final TypeSerializer shardSpecTypeSerializer;
  @Nullable
  private final TypeSerializer lastCompactionStateTypeSerializer;
  /**
   * False when the mapper's default property inclusion leaves out null values, as with
   * {@code JsonInclude.Include.NON_NULL}.
   */
  private final boolean writeNulls;
  /**
   * Jackson's default serializer of the class, used for unwrapping and when the mapper is configured in a way that this
   * serializer doesn't reproduce.
   */
  @Nullable
  private final JsonSerializer<Object> defaultSerializer;
  /**
   * Whether to delegate every value to {@link #defaultSerializer}.
   */
  private final boolean delegate;

  public SegmentStatusInClusterSerializer()
  {
    super(SegmentStatusInCluster.class);
    this.contextualized = false;
    this.loadSpecTypeSerializer = null;
    this.clusterGroupsTypeSerializer = null;
    this.shardSpecTypeSerializer = null;
    this.lastCompactionStateTypeSerializer = null;
    this.writeNulls = true;
    this.defaultSerializer = null;
    this.delegate = false;
  }

  private SegmentStatusInClusterSerializer(SerializerProvider provider) throws JsonMappingException
  {
    super(SegmentStatusInCluster.class);
    this.contextualized = true;
    this.loadSpecTypeSerializer = provider.findTypeSerializer(provider.constructType(Map.class));
    this.clusterGroupsTypeSerializer = provider.findTypeSerializer(provider.constructType(ClusterGroupTuples.class));
    this.shardSpecTypeSerializer = provider.findTypeSerializer(provider.constructType(ShardSpec.class));
    this.lastCompactionStateTypeSerializer =
        provider.findTypeSerializer(provider.constructType(CompactionState.class));
    final SerializationConfig config = provider.getConfig();
    final Boolean writeNulls = findNullInclusion(config);
    this.writeNulls = writeNulls == null || writeNulls;
    this.defaultSerializer = createDefaultSerializer(provider);
    this.delegate = writeNulls == null
                    || config.isEnabled(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
                    || config.findMixInClassFor(SegmentStatusInCluster.class) != null
                    || config.findMixInClassFor(DataSegment.class) != null
                    || !(provider.findValueSerializer(Interval.class) instanceof ToStringSerializerBase);
  }

  @Override
  public JsonSerializer<?> createContextual(SerializerProvider provider, @Nullable BeanProperty property)
      throws JsonMappingException
  {
    return contextualized ? this : new SegmentStatusInClusterSerializer(provider);
  }

  @Override
  @SuppressWarnings("unchecked")
  public JsonSerializer<SegmentStatusInCluster> unwrappingSerializer(@Nullable NameTransformer unwrapper)
  {
    if (defaultSerializer == null) {
      return super.unwrappingSerializer(unwrapper);
    }
    return (JsonSerializer<SegmentStatusInCluster>) (JsonSerializer<?>) defaultSerializer.unwrappingSerializer(unwrapper);
  }

  /**
   * Writes the properties in the order that Jackson's default serialization writes them: those of
   * {@link SegmentStatusInCluster}, then those of the unwrapped {@link DataSegment}.
   * Properties annotated with {@code @JsonInclude(NON_NULL)} are left out when null; the others follow the mapper's
   * default inclusion.
   */
  @Override
  public void serialize(SegmentStatusInCluster value, JsonGenerator gen, SerializerProvider provider)
      throws IOException
  {
    if (!contextualized) {
      new SegmentStatusInClusterSerializer(provider).serialize(value, gen, provider);
      return;
    }
    if (delegate) {
      defaultSerializer.serialize(value, gen, provider);
      return;
    }

    final SegmentWriter writer = getSegmentWriter(gen, provider);
    final DataSegment segment = value.getDataSegment();

    writer.writeStartObject(value);

    writer.writeBooleanField(OVERSHADOWED, value.isOvershadowed());
    writer.writeNumberField(REPLICATION_FACTOR, value.getReplicationFactor());
    writer.writeNumberField(NUM_ROWS, value.getNumRows());
    writer.writeBooleanField(REALTIME, value.isRealtime());
    writer.writeBooleanField(PUBLISHED, value.isPublished());
    writer.writeBooleanField(COMPACTED, value.isCompacted());

    writer.writeLastValueField(DATA_SOURCE, writer.dataSource, segment.getDataSource());
    writer.writeLastValueField(INTERVAL, writer.interval, segment.getInterval());
    writer.writeLastValueField(VERSION, writer.version, segment.getVersion());
    if (writer.writeLoadSpec) {
      writer.writeObjectField(LOAD_SPEC, segment.getLoadSpec(), loadSpecTypeSerializer);
    }
    writer.writeLastValueField(DIMENSIONS, writer.dimensions, segment.getDimensions());
    writer.writeLastValueField(METRICS, writer.metrics, segment.getMetrics());
    if (segment.getProjections() != null) {
      writer.writeLastValueField(PROJECTIONS, writer.projections, segment.getProjections());
    }
    if (segment.getClusterGroups() != null) {
      writer.writeObjectField(CLUSTER_GROUPS, segment.getClusterGroups(), clusterGroupsTypeSerializer);
    }
    writer.writeObjectField(SHARD_SPEC, segment.getShardSpec(), shardSpecTypeSerializer);
    final CompactionState compactionState = segment.getLastCompactionState();
    if (compactionState != null) {
      // written raw when possible, otherwise as an object
      if (!writer.writeLastValueField(LAST_COMPACTION_STATE, writer.compactionState, compactionState)) {
        writer.writeObjectField(LAST_COMPACTION_STATE, compactionState, lastCompactionStateTypeSerializer);
      }
    }
    writer.writeNumberField(BINARY_VERSION, segment.getBinaryVersion());
    writer.writeLongField(SIZE, segment.getSize());
    if (segment.getTotalRows() != null) {
      writer.writeNumberField(TOTAL_ROWS, segment.getTotalRows());
    }
    if (segment.getIndexingStateFingerprint() != null) {
      writer.writeStringField(INDEXING_STATE_FINGERPRINT, segment.getIndexingStateFingerprint());
    }
    if (writer.writeIdentifier) {
      writer.writeIdentifierField(IDENTIFIER, segment.getId());
    }

    writer.writeEndObject();
  }

  @VisibleForTesting
  boolean isDelegating()
  {
    return delegate;
  }

  /**
   * Returns the {@link SegmentWriter} of the current serialization call, creating it for the first segment.
   * All serializers of one call are contextualized with the same configuration, so the one that creates the writer
   * stands for the others.
   */
  private SegmentWriter getSegmentWriter(JsonGenerator gen, SerializerProvider provider)
  {
    final Object attribute = provider.getAttribute(SEGMENT_WRITER_ATTRIBUTE);
    // The generator decides how values can be written, and a call writes to one generator unless something buffers.
    // The writer is reused only for the very same generator instance, so == is intended: a different generator,
    // even an equal one, gets a new writer.
    if (attribute instanceof SegmentWriter && ((SegmentWriter) attribute).generator == gen) {
      return (SegmentWriter) attribute;
    }
    final SegmentWriter writer = new SegmentWriter(gen, provider);
    provider.setAttribute(SEGMENT_WRITER_ATTRIBUTE, writer);
    return writer;
  }

  /**
   * Returns whether properties with null values are written, from the mapper's default property inclusion, or null if
   * the serializer can't reproduce the inclusion and must delegate.
   * Druid's mappers only set the default inclusion, to {@link JsonInclude.Include#ALWAYS} or
   * {@link JsonInclude.Include#NON_NULL}.
   * Any other inclusion, an inclusion for the contents of maps and lists, or an inclusion overridden for a class or a
   * property type, makes the serializer delegate.
   * Explicit {@link JsonInclude} annotations of the properties are mirrored by {@link #serialize}.
   */
  @Nullable
  private static Boolean findNullInclusion(SerializationConfig config)
  {
    final JsonInclude.Value inclusion = config.getDefaultPropertyInclusion();
    final JsonInclude.Include content = inclusion.getContentInclusion();
    if ((content != JsonInclude.Include.ALWAYS && content != JsonInclude.Include.USE_DEFAULTS)
        || hasInclusionOverride(config)) {
      return null;
    }
    return switch (inclusion.getValueInclusion()) {
      case ALWAYS, USE_DEFAULTS -> true;
      case NON_NULL, NON_ABSENT -> false;
      default -> null;
    };
  }

  /**
   * Returns whether an inclusion is overridden, with {@link com.fasterxml.jackson.databind.ObjectMapper#configOverride},
   * for the classes or the types of their properties.
   */
  private static boolean hasInclusionOverride(SerializationConfig config)
  {
    final Class<?>[] types = {
        SegmentStatusInCluster.class,
        DataSegment.class,
        boolean.class,
        Integer.class,
        Long.class,
        long.class,
        String.class,
        Interval.class,
        Map.class,
        List.class,
        ClusterGroupTuples.class,
        ShardSpec.class,
        CompactionState.class,
        SegmentId.class
    };
    for (Class<?> type : types) {
      final ConfigOverride override = config.getConfigOverride(type);
      if (isSet(override.getInclude()) || isSet(override.getIncludeAsProperty())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns whether an overridden inclusion changes anything; an empty one defers to the default inclusion.
   */
  private static boolean isSet(@Nullable JsonInclude.Value inclusion)
  {
    return inclusion != null
           && (inclusion.getValueInclusion() != JsonInclude.Include.USE_DEFAULTS
               || inclusion.getContentInclusion() != JsonInclude.Include.USE_DEFAULTS);
  }

  /**
   * Creates the serializer that Jackson would use for the class without its
   * {@link com.fasterxml.jackson.databind.annotation.JsonSerialize} annotation.
   * It does not apply serializer modifiers of modules, which Druid does not register for this class.
   */
  @SuppressWarnings("unchecked")
  private static JsonSerializer<Object> createDefaultSerializer(SerializerProvider provider)
      throws JsonMappingException
  {
    final JavaType type = provider.constructType(SegmentStatusInCluster.class);
    final BeanDescription description = provider.getConfig().introspect(type);
    final JsonSerializer<Object> serializer =
        BeanSerializerFactory.instance.findBeanOrAddOnSerializer(provider, type, description, false);
    if (serializer instanceof ResolvableSerializer) {
      ((ResolvableSerializer) serializer).resolve(provider);
    }
    return (JsonSerializer<Object>) provider.handlePrimaryContextualization(serializer, null);
  }

  /**
   * Writes the segments of one serialization call, such as one response to a Broker, to its generator, and keeps what
   * the segments of the call share.
   * It is never shared between threads.
   */
  class SegmentWriter
  {
    private static final Joiner COMMA_JOINER = Joiner.on(",");
    private static final char ID_DELIMITER = '_';

    private final JsonGenerator generator;
    private final SerializerProvider provider;
    private final boolean writeLoadSpec;
    private final boolean writeIdentifier;
    private final LastValue<String> dataSource;
    private final LastValue<Interval> interval;
    private final LastValue<String> version;
    private final LastValue<List<String>> dimensions;
    private final LastValue<List<String>> metrics;
    private final LastValue<List<String>> projections;
    private final LastValue<CompactionState> compactionState;

    /**
     * Contextualized serializers by runtime class.
     */
    private final Map<Class<?>, JsonSerializer<Object>> valueSerializers = new HashMap<>();


    private SegmentWriter(JsonGenerator generator, SerializerProvider provider)
    {
      this.generator = generator;
      this.provider = provider;
      final Object excludedFields = provider.getAttribute(EXCLUDED_FIELDS_ATTRIBUTE);
      final Set<?> excluded = excludedFields instanceof Set ? (Set<?>) excludedFields : Collections.emptySet();
      this.writeLoadSpec = !excluded.contains(ExcludableSegmentField.LOAD_SPEC);
      this.writeIdentifier = !excluded.contains(ExcludableSegmentField.IDENTIFIER);

      /*
       * Whether strings can be written as pre-encoded {@link SerializedString}s.
       * Those are escaped with the default rules, so this is false when the generator escapes more characters.
       */
      boolean preEncode = canPreEncode(generator);

      this.dataSource = new LastValue<>(value -> value, preEncode, false);
      this.interval = new LastValue<>(Interval::toString, preEncode, false);
      this.version = new LastValue<>(value -> value, preEncode, false);
      this.dimensions = new LastValue<>(COMMA_JOINER::join, preEncode, false);
      this.metrics = new LastValue<>(COMMA_JOINER::join, preEncode, false);
      this.projections = new LastValue<>(COMMA_JOINER::join, preEncode, false);

      /*
       * Whether JSON text serialized on a separate generator can be written raw into this one:
       * the output is JSON with the default escaping and no pretty printer,
       * and the separate generator gets the same factory and features.
       */
      boolean canWriteRaw = preEncode
                            && generator instanceof JsonGeneratorImpl
                            && generator.getPrettyPrinter() == null
                            && generator.getCodec() != null;
      this.compactionState = new LastValue<>(
          state -> {
            final StringWriter text = new StringWriter();
            try (JsonGenerator textGenerator = this.generator.getCodec().getFactory().createGenerator(text)) {
              textGenerator.overrideStdFeatures(this.generator.getFeatureMask(), -1);
              writeObject(textGenerator, state, lastCompactionStateTypeSerializer);
            }
            return text.toString();
          }, canWriteRaw, true);
    }

    private void writeStartObject(SegmentStatusInCluster value) throws IOException
    {
      generator.writeStartObject(value);
    }

    private void writeEndObject() throws IOException
    {
      generator.writeEndObject();
    }

    private void writeBooleanField(SerializableString name, boolean value) throws IOException
    {
      generator.writeFieldName(name);
      generator.writeBoolean(value);
    }

    private void writeLongField(SerializableString name, long value) throws IOException
    {
      generator.writeFieldName(name);
      generator.writeNumber(value);
    }

    /**
     * Writes an {@link Integer} or {@link Long}; a null value is written only if the mapper writes null values.
     */
    private void writeNumberField(SerializableString name, @Nullable Number value) throws IOException
    {
      if (value == null) {
        writeNullField(name);
        return;
      }
      generator.writeFieldName(name);
      if (value instanceof Long) {
        generator.writeNumber(value.longValue());
      } else {
        generator.writeNumber(value.intValue());
      }
    }

    private void writeStringField(SerializableString name, String value) throws IOException
    {
      generator.writeFieldName(name);
      generator.writeString(value);
    }

    /**
     * Writes a field whose text is kept for the next segment: as a string, or as raw JSON for a raw field.
     * Returns false, without writing anything, when the text of a raw field can't be written raw.
     */
    private <T> boolean writeLastValueField(SerializableString name, LastValue<T> field, T value) throws IOException
    {
      final SerializedString encoded = field.encode(value);
      if (field.raw) {
        if (encoded == null) {
          return false;
        }
        generator.writeFieldName(name);
        generator.writeRawValue(encoded);
        return true;
      }
      generator.writeFieldName(name);
      if (encoded == null) {
        generator.writeString(field.text);
      } else {
        generator.writeString(encoded);
      }
      return true;
    }

    /**
     * Writes a field the way {@link com.fasterxml.jackson.databind.ser.BeanPropertyWriter} does for a property whose
     * declared type isn't final: with the serializer of the runtime class, and the type serializer of the declared
     * type.
     * A null value is written only if the mapper writes null values.
     */
    private void writeObjectField(
        SerializableString name,
        @Nullable Object value,
        @Nullable TypeSerializer typeSerializer
    ) throws IOException
    {
      if (value == null) {
        writeNullField(name);
        return;
      }
      generator.writeFieldName(name);
      writeObject(generator, value, typeSerializer);
    }

    private void writeNullField(SerializableString name) throws IOException
    {
      if (writeNulls) {
        generator.writeFieldName(name);
        provider.defaultSerializeNull(generator);
      }
    }

    private void writeObject(JsonGenerator target, Object value, @Nullable TypeSerializer typeSerializer)
        throws IOException
    {
      Class<?> clazz = value.getClass();
      JsonSerializer<Object> serializer = valueSerializers.get(clazz);
      if (serializer == null) {
        serializer = provider.findValueSerializer(clazz, null);
        valueSerializers.put(clazz, serializer);
      }

      if (typeSerializer == null) {
        serializer.serialize(value, target, provider);
      } else {
        serializer.serializeWithType(value, target, provider, typeSerializer);
      }
    }

    /**
     * Writes the identifier, the same string as {@link SegmentId#toString()}, from the interval text that the
     * {@code interval} field holds.
     * {@link SegmentId#toString()} formats the endpoints with {@link org.joda.time.format.ISODateTimeFormat#dateTime()}
     * and the interval's chronology, as {@link Interval#toString()} does, so they are the two halves of the interval
     * text.
     */
    private void writeIdentifierField(SerializableString name, SegmentId id) throws IOException
    {
      final String intervalText = interval.text;
      final String dataSource = id.getDataSource();
      final String version = id.getVersion();
      final int slash = intervalText.indexOf('/');
      final StringBuilder sb = new StringBuilder(dataSource.length() + intervalText.length() + version.length() + 16);
      sb.append(dataSource).append(ID_DELIMITER)
        .append(intervalText, 0, slash).append(ID_DELIMITER)
        .append(intervalText, slash + 1, intervalText.length()).append(ID_DELIMITER)
        .append(version);
      if (id.getPartitionNum() != 0) {
        sb.append(ID_DELIMITER).append(id.getPartitionNum());
      }
      writeStringField(name, sb.toString());
    }

    /**
     * Whether strings can be written to the generator as pre-encoded {@link SerializedString}s, which are escaped with
     * the default rules.
     * JSON generators keep their escaping features as standard features, not format features.
     */
    @VisibleForTesting
    static boolean canPreEncode(JsonGenerator gen)
    {
      return gen.getCharacterEscapes() == null
             && gen.getHighestEscapedChar() == 0
             && (!(gen instanceof JsonGeneratorImpl)
                 || (!gen.isEnabled(JsonWriteFeature.ESCAPE_FORWARD_SLASHES.mappedFeature())
                     && gen.isEnabled(JsonWriteFeature.WRITE_HEX_UPPER_CASE.mappedFeature())));
    }

    private static boolean hasSurrogate(String value)
    {
      for (int i = 0; i < value.length(); i++) {
        if (Character.isSurrogate(value.charAt(i))) {
          return true;
        }
      }
      return false;
    }

    /**
     * Converts a value to the text that a field holds.
     */
    private interface ToText<T>
    {
      String apply(T value) throws IOException;
    }

    /**
     * The last value written to a field, with its text, pre-encoded unless it can't be.
     * A value is converted to text again only when it differs from the last one.
     * {@link DataSegment} interns its strings, lists and compaction states, so equal values are usually the same
     * instance.
     */
    private static class LastValue<T>
    {
      private final ToText<T> toText;
      private final boolean preEncode;
      /**
       * Whether the text is JSON to write raw, which is written only when it can be pre-encoded.
       */
      private final boolean raw;
      @Nullable
      private T value;
      @Nullable
      private String text;
      /**
       * The pre-encoded {@link #text}, or null if it can't be pre-encoded.
       */
      @Nullable
      private SerializedString encoded;

      private LastValue(ToText<T> toText, boolean preEncode, boolean raw)
      {
        this.toText = toText;
        this.preEncode = preEncode;
        this.raw = raw;
      }

      /**
       * Returns the pre-encoded text of a value, or null if it can't be pre-encoded.
       */
      @Nullable
      private SerializedString encode(T newValue) throws IOException
      {
        if (raw && !preEncode) {
          return null;
        }
        // != is a cheap check for the common case of the same instance, which DataSegment's interning makes likely;
        // equals() then catches equal values held by different instances.
        if (newValue != value && !newValue.equals(value)) {
          text = toText.apply(newValue);
          value = newValue;
          encoded = preEncode && !hasSurrogate(text) ? new SerializedString(text) : null;
        }
        return encoded;
      }
    }
  }
}
