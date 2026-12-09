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
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.StringTuple;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.timeline.DataSegment.PruneSpecsHolder;
import org.apache.druid.timeline.partition.DimensionRangeShardSpec;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;
import org.apache.druid.timeline.partition.TombstoneShardSpec;
import org.joda.time.Interval;
import org.joda.time.chrono.ISOChronology;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

public class SegmentStatusInClusterSerializerTest
{
  private static final ObjectMapper JSON_MAPPER = createObjectMapper(new DefaultObjectMapper());
  private static final ObjectMapper SMILE_MAPPER = createObjectMapper(new DefaultObjectMapper(new SmileFactory(), null));

  private static final Interval DAY_1 = Intervals.of("2026-12-01/2026-12-02");
  private static final Interval DAY_2 = Intervals.of("2026-12-02/2026-12-03");
  private static final Interval HOUR = Intervals.of("2026-12-02T05:00:00.000Z/2026-12-02T06:00:00.000Z");
  private static final Interval NON_UTC = new Interval(
      Intervals.of("2026-12-01T08:00:00Z/2026-12-02T08:00:00Z").getStartMillis(),
      Intervals.of("2026-12-01T08:00:00Z/2026-12-02T08:00:00Z").getEndMillis(),
      ISOChronology.getInstance(DateTimes.inferTzFromString("America/Los_Angeles"))
  );

  private static ObjectMapper createObjectMapper(ObjectMapper mapper)
  {
    final InjectableValues.Std injectableValues = new InjectableValues.Std();
    injectableValues.addValue(PruneSpecsHolder.class, PruneSpecsHolder.DEFAULT);
    mapper.setInjectableValues(injectableValues);
    return mapper;
  }

  /**
   * A copy of the mapper that serializes {@link SegmentStatusInCluster} with Jackson's default bean serialization,
   * as before {@link SegmentStatusInClusterSerializer} was added.
   */
  private static ObjectMapper withDefaultSerialization(ObjectMapper mapper)
  {
    return mapper.copy().addMixIn(SegmentStatusInCluster.class, DefaultSerializationMixin.class);
  }

  @JsonSerialize(using = JsonSerializer.None.class)
  private abstract static class DefaultSerializationMixin
  {
  }

  /**
   * Compares bytes, as a server writes them, and text, which a writer-based generator produces.
   * The two differ for surrogate pairs, which a UTF-8 generator escapes by default.
   */
  private static void assertMatchesDefaultSerialization(ObjectMapper mapper, Object value) throws Exception
  {
    final ObjectMapper defaultMapper = withDefaultSerialization(mapper);
    Assertions.assertEquals(
        StringUtils.fromUtf8(defaultMapper.writeValueAsBytes(value)),
        StringUtils.fromUtf8(mapper.writeValueAsBytes(value))
    );
    Assertions.assertEquals(defaultMapper.writeValueAsString(value), mapper.writeValueAsString(value));
  }

  @Test
  public void testJsonBytesMatchDefaultSerialization() throws Exception
  {
    final List<SegmentStatusInCluster> segments = createSegments();
    assertMatchesDefaultSerialization(JSON_MAPPER, segments);
    Assertions.assertTrue(
        StringUtils.fromUtf8(JSON_MAPPER.writeValueAsBytes(segments)).contains("\\uD83D\\uDE00"),
        "surrogate pairs are escaped"
    );
  }

  /**
   * Applies the inclusion to both properties and the contents of maps and lists, like the deprecated
   * {@code ObjectMapper#setSerializationInclusion}.
   */
  private static ObjectMapper createInclusionMapper(JsonInclude.Include inclusion)
  {
    final ObjectMapper mapper = createObjectMapper(new DefaultObjectMapper());
    mapper.setDefaultPropertyInclusion(JsonInclude.Value.construct(inclusion, inclusion));
    return mapper;
  }

  /**
   * Leaves out null properties but keeps null contents of maps and lists, which the serializer writes itself.
   */
  private static ObjectMapper createNonNullValueMapper()
  {
    final ObjectMapper mapper = createObjectMapper(new DefaultObjectMapper());
    mapper.setDefaultPropertyInclusion(
        JsonInclude.Value.construct(JsonInclude.Include.NON_NULL, JsonInclude.Include.USE_DEFAULTS)
    );
    return mapper;
  }

  /**
   * The first mapper also leaves out null contents of maps and lists, so it delegates, while the other leaves out
   * null properties itself.
   */
  @Test
  public void testNonNullInclusionMatchesDefaultSerialization() throws Exception
  {
    final ObjectMapper nonNullMapper = createInclusionMapper(JsonInclude.Include.NON_NULL);
    assertMatchesDefaultSerialization(nonNullMapper, createSegments());
    Assertions.assertTrue(findSerializer(nonNullMapper).isDelegating());
    final ObjectMapper nonNullValueMapper = createNonNullValueMapper();
    assertMatchesDefaultSerialization(nonNullValueMapper, createSegments());
    Assertions.assertFalse(findSerializer(nonNullValueMapper).isDelegating());
  }

  /**
   * The mappers that Druid uses for the used-segments API must take the fast path, not delegate to the default
   * serializer.
   */
  @Test
  public void testDruidMappersDoNotDelegate() throws Exception
  {
    for (ObjectMapper mapper : List.of(JSON_MAPPER, SMILE_MAPPER)) {
      Assertions.assertFalse(findSerializer(mapper).isDelegating());
    }
  }

  /**
   * Returns the serializer contextualized as for a value, as {@link ObjectMapper#writeValue} uses it.
   */
  private static SegmentStatusInClusterSerializer findSerializer(ObjectMapper mapper) throws Exception
  {
    final JsonSerializer<?> serializer =
        mapper.getSerializerProviderInstance().findValueSerializer(SegmentStatusInCluster.class, null);
    return (SegmentStatusInClusterSerializer) serializer;
  }

  /**
   * The generators of the mappers that Druid uses must take pre-encoded strings, or the serializer loses most of its
   * benefit while still writing the same output.
   */
  @Test
  public void testDruidGeneratorsTakePreEncodedStrings() throws Exception
  {
    final ObjectMapper slashEscapingMapper = createObjectMapper(
        new DefaultObjectMapper(JsonFactory.builder().enable(JsonWriteFeature.ESCAPE_FORWARD_SLASHES).build(), null)
    );
    final ObjectMapper escapingMapper = createObjectMapper(new DefaultObjectMapper());
    escapingMapper.getFactory().configure(JsonWriteFeature.ESCAPE_NON_ASCII.mappedFeature(), true);
    for (ObjectMapper mapper : List.of(JSON_MAPPER, SMILE_MAPPER, slashEscapingMapper, escapingMapper)) {
      try (JsonGenerator gen = mapper.getFactory().createGenerator(new ByteArrayOutputStream())) {
        Assertions.assertEquals(
            mapper == JSON_MAPPER || mapper == SMILE_MAPPER,
            SegmentStatusInClusterSerializer.SegmentWriter.canPreEncode(gen)
        );
      }
    }
  }

  /**
   * Configurations that the serializer doesn't reproduce must still match, by delegating or by writing strings
   * normally.
   */
  @Test
  public void testOtherConfigurationsMatchDefaultSerialization() throws Exception
  {
    final ObjectMapper nonEmptyMapper = createInclusionMapper(JsonInclude.Include.NON_EMPTY);
    final ObjectMapper nonDefaultMapper = createInclusionMapper(JsonInclude.Include.NON_DEFAULT);
    final ObjectMapper sortingMapper = createObjectMapper(new DefaultObjectMapper());
    sortingMapper.setConfig(sortingMapper.getSerializationConfig().with(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY));
    final ObjectMapper mapOverrideMapper = createObjectMapper(new DefaultObjectMapper());
    mapOverrideMapper.configOverride(Map.class).setInclude(JsonInclude.Value.construct(
        JsonInclude.Include.NON_EMPTY,
        JsonInclude.Include.USE_DEFAULTS
    ));
    final ObjectMapper slashEscapingMapper = createObjectMapper(
        new DefaultObjectMapper(JsonFactory.builder().enable(JsonWriteFeature.ESCAPE_FORWARD_SLASHES).build(), null)
    );
    final ObjectMapper lowerHexMapper = createObjectMapper(
        new DefaultObjectMapper(JsonFactory.builder().disable(JsonWriteFeature.WRITE_HEX_UPPER_CASE).build(), null)
    );
    // pre-encoded strings use the default escaping, so a generator that escapes more must still get plain strings
    final ObjectMapper escapingMapper = createObjectMapper(new DefaultObjectMapper());
    escapingMapper.getFactory().configure(JsonWriteFeature.ESCAPE_NON_ASCII.mappedFeature(), true);
    // raw compaction-state text would miss the indentation, so a pretty-printing generator must serialize it normally
    final ObjectMapper indentingMapper = createObjectMapper(new DefaultObjectMapper());
    indentingMapper.enable(SerializationFeature.INDENT_OUTPUT);
    final List<SegmentStatusInCluster> segments = createSegments();
    for (ObjectMapper mapper : List.of(
        nonEmptyMapper,
        nonDefaultMapper,
        sortingMapper,
        mapOverrideMapper,
        slashEscapingMapper,
        lowerHexMapper,
        escapingMapper,
        indentingMapper
    )) {
      assertMatchesDefaultSerialization(mapper, segments);
    }
    // an inclusion overridden for a property type delegates, even when it matches what the serializer writes
    final ObjectMapper integerOverrideMapper = createObjectMapper(new DefaultObjectMapper());
    integerOverrideMapper.configOverride(Integer.class).setInclude(JsonInclude.Value.construct(
        JsonInclude.Include.NON_NULL,
        JsonInclude.Include.USE_DEFAULTS
    ));
    assertMatchesDefaultSerialization(integerOverrideMapper, segments);
    for (ObjectMapper mapper : List.of(nonEmptyMapper, mapOverrideMapper, integerOverrideMapper)) {
      Assertions.assertTrue(findSerializer(mapper).isDelegating());
    }
    Assertions.assertTrue(slashEscapingMapper.writeValueAsString(segments).contains("\\/"));
    Assertions.assertTrue(lowerHexMapper.writeValueAsString(segments).contains("\\u001f"));
    Assertions.assertTrue(escapingMapper.writeValueAsString(segments).contains("\\u2713"));
  }

  @Test
  public void testUnwrappedIntoAnotherTypeMatchesDefaultSerialization() throws Exception
  {
    final List<Wrapper> wrappers = new ArrayList<>();
    for (SegmentStatusInCluster segment : createSegments()) {
      wrappers.add(new Wrapper(segment));
    }
    final String json = JSON_MAPPER.writeValueAsString(wrappers);
    Assertions.assertTrue(json.contains("\"extra\":1"), json);
    Assertions.assertFalse(json.contains("\"segment\""), json);
    assertMatchesDefaultSerialization(JSON_MAPPER, wrappers);
  }

  public static class Wrapper
  {
    private final SegmentStatusInCluster segment;

    Wrapper(SegmentStatusInCluster segment)
    {
      this.segment = segment;
    }

    @JsonProperty
    public int getExtra()
    {
      return 1;
    }

    @JsonUnwrapped
    public SegmentStatusInCluster getSegment()
    {
      return segment;
    }
  }

  /**
   * A tree buffers values in a different kind of generator, which must not reuse pre-encoded or raw values.
   */
  @Test
  public void testTreeMatchesDefaultSerialization()
  {
    final List<SegmentStatusInCluster> segments = createSegments();
    Assertions.assertEquals(
        withDefaultSerialization(JSON_MAPPER).valueToTree(segments),
        JSON_MAPPER.valueToTree(segments)
    );
  }

  @Test
  public void testUncontextualizedInstanceMatchesDefaultSerialization() throws Exception
  {
    final SegmentStatusInClusterSerializer serializer = new SegmentStatusInClusterSerializer();
    final ObjectMapper mapper = createObjectMapper(new DefaultObjectMapper());
    for (SegmentStatusInCluster segment : createSegments()) {
      final StringWriter writer = new StringWriter();
      try (JsonGenerator gen = mapper.getFactory().createGenerator(writer)) {
        serializer.serialize(segment, gen, mapper.getSerializerProviderInstance());
      }
      Assertions.assertEquals(withDefaultSerialization(JSON_MAPPER).writeValueAsString(segment), writer.toString());
    }
  }

  @Test
  public void testSmileBytesMatchDefaultSerialization() throws Exception
  {
    final List<SegmentStatusInCluster> segments = createSegments();
    Assertions.assertArrayEquals(
        withDefaultSerialization(SMILE_MAPPER).writeValueAsBytes(segments),
        SMILE_MAPPER.writeValueAsBytes(segments)
    );
  }

  /**
   * Each combination of excluded fields writes the default serialization without those fields.
   * The indenting mapper covers the path that serializes the compaction state normally instead of writing it raw.
   */
  @Test
  public void testExcludedFieldsAreLeftOut() throws Exception
  {
    final ObjectMapper indentingMapper = createObjectMapper(new DefaultObjectMapper());
    indentingMapper.enable(SerializationFeature.INDENT_OUTPUT);
    final List<SegmentStatusInCluster> segments = createSegments();
    final ExcludableSegmentField[] fields = ExcludableSegmentField.values();
    for (ObjectMapper mapper : List.of(JSON_MAPPER, indentingMapper)) {
      final ArrayNode full = (ArrayNode) mapper.readTree(withDefaultSerialization(mapper).writeValueAsString(segments));
      for (int mask = 0; mask < (1 << fields.length); mask++) {
        final Set<ExcludableSegmentField> excluded = EnumSet.noneOf(ExcludableSegmentField.class);
        for (int i = 0; i < fields.length; i++) {
          if ((mask & (1 << i)) != 0) {
            excluded.add(fields[i]);
          }
        }
        final ArrayNode expected = full.deepCopy();
        for (JsonNode segment : expected) {
          for (ExcludableSegmentField field : excluded) {
            ((ObjectNode) segment).remove(field.getFieldName());
          }
        }
        final String actual = mapper.writer()
                                    .withAttribute(SegmentStatusInClusterSerializer.EXCLUDED_FIELDS_ATTRIBUTE, excluded)
                                    .writeValueAsString(segments);
        Assertions.assertEquals(expected, mapper.readTree(actual), "excluded " + excluded);
      }
    }
  }

  @Test
  public void testExcludedFieldsDoNotAffectLaterCalls() throws Exception
  {
    final List<SegmentStatusInCluster> segments = createSegments();
    final String excluded = JSON_MAPPER
        .writer()
        .withAttribute(
            SegmentStatusInClusterSerializer.EXCLUDED_FIELDS_ATTRIBUTE,
            EnumSet.allOf(ExcludableSegmentField.class)
        )
        .writeValueAsString(segments);
    Assertions.assertFalse(excluded.contains("\"loadSpec\""));
    Assertions.assertEquals(
        withDefaultSerialization(JSON_MAPPER).writeValueAsString(segments),
        JSON_MAPPER.writeValueAsString(segments)
    );
  }

  /**
   * Fails when a Jackson property is added to {@link DataSegment} or {@link SegmentStatusInCluster} but not to
   * {@link SegmentStatusInClusterSerializer}.
   * The byte comparisons above would miss such a property when the fixtures leave it null.
   */
  @Test
  public void testEveryJacksonPropertyIsWritten() throws Exception
  {
    final Set<String> expected = new TreeSet<>();
    expected.addAll(serializablePropertyNames(DataSegment.class));
    expected.addAll(serializablePropertyNames(SegmentStatusInCluster.class));
    // dataSegment is unwrapped, so its own name never appears in the output
    expected.remove("dataSegment");

    final Map<String, Object> written = JSON_MAPPER.readValue(
        JSON_MAPPER.writeValueAsString(createFullyPopulatedSegment()),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );
    Assertions.assertEquals(expected, new TreeSet<>(written.keySet()));
  }

  private static Set<String> serializablePropertyNames(Class<?> clazz)
  {
    return JSON_MAPPER.getSerializationConfig()
                      .introspect(JSON_MAPPER.constructType(clazz))
                      .findProperties()
                      .stream()
                      .filter(BeanPropertyDefinition::couldSerialize)
                      .map(BeanPropertyDefinition::getName)
                      .collect(Collectors.toSet());
  }

  /**
   * Segments in the order the Coordinator writes them: sorted by id, so segments of a time chunk are adjacent.
   * The list also returns to an interval after another one, which must not reuse the other interval's strings.
   */
  private static List<SegmentStatusInCluster> createSegments()
  {
    final List<SegmentStatusInCluster> segments = new ArrayList<>();
    for (int partition = 0; partition < 3; partition++) {
      segments.add(status(segment("wiki", DAY_1, "v1", new NumberedShardSpec(partition, 3)), false, 2, 100L, false));
    }
    segments.add(status(segment("wiki", DAY_2, "v1", NoneShardSpec.instance()), true, 0, null, false));
    segments.add(status(segment("wiki", DAY_2, "v2", new TombstoneShardSpec()), false, null, null, false));
    segments.add(status(segment("wiki", DAY_1, "v3", new NumberedShardSpec(0, 1)), false, 1, 5L, true));
    segments.add(
        status(
            segment(
                "wiki_ranged",
                HOUR,
                "2026-12-02T06:01:02.345Z",
                new DimensionRangeShardSpec(
                    List.of("country", "city"),
                    null,
                    StringTuple.create("ca", null),
                    StringTuple.create("us", "boston"),
                    7,
                    10
                )
            ),
            false,
            3,
            1_000_000_000_000L,
            false
        )
    );
    segments.add(status(segment("non_utc", NON_UTC, "v1", new NumberedShardSpec(1, 2)), false, 1, 1L, false));
    segments.add(createFullyPopulatedSegment());
    // compaction states: shared by adjacent partitions, then another state, then the first state again
    final CompactionState stateA =
        CompactionState.builder().partitionsSpec(new DynamicPartitionsSpec(null, null)).build();
    final CompactionState stateB =
        CompactionState.builder().partitionsSpec(new DynamicPartitionsSpec(5_000_000, null)).build();
    for (int partition = 0; partition < 3; partition++) {
      segments.add(compacted(DAY_1, new NumberedShardSpec(partition, 3), stateA));
    }
    segments.add(compacted(DAY_2, new NumberedShardSpec(0, 1), stateB));
    segments.add(compacted(HOUR, new NumberedShardSpec(0, 1), stateA));
    // compacted with only a fingerprint, and compacted according to the flag alone
    segments.add(
        status(
            segment("fingerprinted", DAY_1, "v1", NoneShardSpec.instance()).withIndexingStateFingerprint("fp"),
            false,
            1,
            1L,
            false
        )
    );
    segments.add(
        new SegmentStatusInCluster(segment("flagged", DAY_1, "v1", NoneShardSpec.instance()), false, 1, 1L, false, true, true)
    );
    segments.add(
        status(
            DataSegment.builder(SegmentId.of("minimal", DAY_1, "v1", null))
                       .shardSpec(NoneShardSpec.instance())
                       .size(0)
                       .build(),
            false,
            null,
            null,
            false
        )
    );
    // surrogate pairs, and a control character, in every kind of cached string and in the compaction state
    final DataSegment emoji =
        DataSegment.builder(SegmentId.of("emoji_\uD83D\uDE00", DAY_2, "v\uD83D\uDE00", null))
                   .loadSpec(ImmutableMap.of("type", "local", "path", "/tmp/\uD83D\uDE00\u001f"))
                   .dimensions(List.of("dim_\uD83D\uDE00"))
                   .metrics(List.of("met_\u001f"))
                   .shardSpec(NoneShardSpec.instance())
                   .lastCompactionState(
                       CompactionState.builder()
                                      .partitionsSpec(new DynamicPartitionsSpec(null, null))
                                      .dimensionsSpec(
                                          DimensionsSpec.builder()
                                                        .setDimensions(
                                                            DimensionsSpec.getDefaultSchemas(
                                                                List.of("dim_\uD83D\uDE00")
                                                            )
                                                        )
                                                        .build()
                                      )
                                      .build()
                   )
                   .size(1)
                   .build();
    segments.add(status(emoji, false, 1, 1L, false));
    segments.add(
        status(
            DataSegment.builder(SegmentId.of("null_load_spec \"quoted\" ✓", DAY_2, "v1", null))
                       .loadSpec(null)
                       .shardSpec(NoneShardSpec.instance())
                       .binaryVersion(null)
                       .size(1)
                       .build(),
            false,
            null,
            null,
            true
        )
    );
    return segments;
  }

  private static SegmentStatusInCluster compacted(Interval interval, ShardSpec shardSpec, CompactionState state)
  {
    final DataSegment segment =
        DataSegment.builder(SegmentId.of("compacted", interval, "v1", shardSpec))
                   .loadSpec(ImmutableMap.of("type", "local", "path", "/tmp/compacted"))
                   .dimensions(List.of("country"))
                   .metrics(List.of("count"))
                   .shardSpec(shardSpec)
                   .lastCompactionState(state)
                   .binaryVersion(9)
                   .size(1)
                   .build();
    return status(segment, false, 1, 10L, false);
  }

  private static SegmentStatusInCluster createFullyPopulatedSegment()
  {
    final ShardSpec shardSpec = new NumberedShardSpec(4, 5);
    final DataSegment segment =
        DataSegment.builder(SegmentId.of("full", DAY_2, "v1", shardSpec))
                   .loadSpec(ImmutableMap.of("type", "s3_zip", "bucket", "b", "key", "k/index.zip"))
                   .dimensions(List.of("dim1", "dim2"))
                   .metrics(List.of("met1"))
                   .projections(List.of("proj1", "proj2"))
                   .clusterGroups(
                       new ClusterGroupTuples(
                           RowSignature.builder().add("tenant", ColumnType.STRING).build(),
                           List.of(List.of("acme"))
                       )
                   )
                   .shardSpec(shardSpec)
                   .lastCompactionState(
                       CompactionState.builder().partitionsSpec(new DynamicPartitionsSpec(null, null)).build()
                   )
                   .binaryVersion(9)
                   .size(123L)
                   .totalRows(12)
                   .indexingStateFingerprint("fingerprint")
                   .build();
    return status(segment, false, 2, 12L, false);
  }

  private static DataSegment segment(String dataSource, Interval interval, String version, ShardSpec shardSpec)
  {
    return DataSegment.builder(SegmentId.of(dataSource, interval, version, shardSpec))
                      .loadSpec(ImmutableMap.of("type", "local", "path", "/tmp/" + dataSource))
                      .dimensions(List.of("country", "city"))
                      .metrics(List.of("count"))
                      .shardSpec(shardSpec)
                      .binaryVersion(9)
                      .size(1024)
                      .build();
  }

  private static SegmentStatusInCluster status(
      DataSegment segment,
      boolean overshadowed,
      Integer replicationFactor,
      Long numRows,
      boolean realtime
  )
  {
    return new SegmentStatusInCluster(segment, overshadowed, replicationFactor, numRows, realtime, !realtime);
  }
}
