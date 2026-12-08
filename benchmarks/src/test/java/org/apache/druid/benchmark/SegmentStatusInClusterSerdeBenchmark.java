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

package org.apache.druid.benchmark;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;
import com.google.common.hash.HashingOutputStream;
import com.google.common.io.ByteStreams;
import com.google.common.io.Files;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.DataSegment.PruneSpecsHolder;
import org.apache.druid.timeline.ExcludableSegmentField;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentStatusInCluster;
import org.apache.druid.timeline.SegmentStatusInClusterSerializer;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Serialization of the Coordinator's used-segments response, as Brokers poll it, with
 * {@link org.apache.druid.timeline.SegmentStatusInClusterSerializer} against Jackson's default bean serialization.
 * Compression is left out: it costs the same for both.
 * <p>
 * With {@code -p segmentsFile=<path>}, the benchmark serializes the segments of a saved response of
 * {@code GET /druid/coordinator/v1/metadata/segments?includeOvershadowedStatus&includeRealtimeSegments} instead of
 * generated ones, and the other parameters are ignored.
 * A large response needs a larger heap, for example {@code -jvmArgsAppend -Xmx16g}.
 */
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 10, time = 2)
public class SegmentStatusInClusterSerdeBenchmark
{
  @Param({"100000"})
  private int numSegments;

  /**
   * Segments per time chunk. Segments of a time chunk are adjacent in the response.
   */
  @Param({"1", "10"})
  private int partitionsPerInterval;

  /**
   * Dimensions per segment. Writing their names is the same work for both serializers.
   */
  @Param({"5", "30"})
  private int numDimensions;

  /**
   * Path of an uncompressed JSON response of the used-segments API, or empty to generate segments.
   */
  @Param({""})
  private String segmentsFile;

  private List<SegmentStatusInCluster> segments;
  private ObjectMapper customMapper;
  private ObjectMapper defaultMapper;
  private ObjectMapper defaultMapperForBroker;
  private ObjectMapper defaultMapperWithoutCompactionState;
  /**
   * {@link #segments} without their compaction state, keeping the compacted flag, so that the custom serializer writes
   * what it would write if the compaction state were excluded too.
   */
  private List<SegmentStatusInCluster> segmentsWithoutCompactionState;

  @JsonSerialize(using = JsonSerializer.None.class)
  private abstract static class DefaultSerializationMixin
  {
  }

  @JsonIgnoreProperties({"loadSpec", "identifier"})
  private abstract static class BrokerFieldsMixin
  {
  }

  @JsonIgnoreProperties({"loadSpec", "identifier", "lastCompactionState"})
  private abstract static class NoCompactionStateMixin
  {
  }

  @Setup
  public void setup() throws IOException
  {
    customMapper = new DefaultObjectMapper();
    defaultMapper = new DefaultObjectMapper().addMixIn(SegmentStatusInCluster.class, DefaultSerializationMixin.class);
    defaultMapperForBroker = new DefaultObjectMapper()
        .addMixIn(SegmentStatusInCluster.class, DefaultSerializationMixin.class)
        .addMixIn(DataSegment.class, BrokerFieldsMixin.class);
    defaultMapperWithoutCompactionState = new DefaultObjectMapper()
        .addMixIn(SegmentStatusInCluster.class, DefaultSerializationMixin.class)
        .addMixIn(DataSegment.class, NoCompactionStateMixin.class);

    if (segmentsFile.isEmpty()) {
      segments = generateSegments();
    } else {
      segments = readSegments(new File(segmentsFile));
    }

    segmentsWithoutCompactionState = new ArrayList<>(segments.size());
    for (SegmentStatusInCluster status : segments) {
      segmentsWithoutCompactionState.add(
          new SegmentStatusInCluster(
              status.getDataSegment().withLastCompactionState(null),
              status.isOvershadowed(),
              status.getReplicationFactor(),
              status.getNumRows(),
              status.isRealtime(),
              status.isPublished(),
              status.isCompacted()
          )
      );
    }

    final HashCode customHash = hashOutput(customMapper.writer(), segments);
    final HashCode defaultHash = hashOutput(defaultMapper.writer(), segments);
    if (!customHash.equals(defaultHash)) {
      throw new IllegalStateException("Serializers write different JSON");
    }
    if (!hashOutput(brokerWriter(), segments).equals(hashOutput(defaultMapperForBroker.writer(), segments))) {
      throw new IllegalStateException("Serializers write different JSON for the Broker");
    }
    if (!hashOutput(brokerWriter(), segmentsWithoutCompactionState)
        .equals(hashOutput(defaultMapperWithoutCompactionState.writer(), segments))) {
      throw new IllegalStateException("Serializers write different JSON without the compaction state");
    }
    if (!segmentsFile.isEmpty()) {
      final HashCode fileHash = Files.asByteSource(new File(segmentsFile)).hash(Hashing.murmur3_128());
      System.out.println(StringUtils.format(
          "Read %,d segments; output %s the file",
          segments.size(),
          fileHash.equals(defaultHash) ? "is byte-identical to" : "differs from"
      ));
    }
  }

  private static HashCode hashOutput(ObjectWriter writer, List<SegmentStatusInCluster> value) throws IOException
  {
    try (HashingOutputStream out = new HashingOutputStream(Hashing.murmur3_128(), ByteStreams.nullOutputStream())) {
      writer.writeValue(out, value);
      return out.hash();
    }
  }

  private ObjectWriter brokerWriter()
  {
    return customMapper.writer()
                       .withAttribute(
                           SegmentStatusInClusterSerializer.EXCLUDED_FIELDS_ATTRIBUTE,
                           EnumSet.of(ExcludableSegmentField.LOAD_SPEC, ExcludableSegmentField.IDENTIFIER)
                       );
  }

  private static List<SegmentStatusInCluster> readSegments(File file) throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    // keep loadSpec, as the Coordinator does; lastCompactionState can hold expressions and other injected specs
    mapper.setInjectableValues(
        new InjectableValues.Std()
            .addValue(PruneSpecsHolder.class, PruneSpecsHolder.DEFAULT)
            .addValue(ExprMacroTable.class, ExprMacroTable.nil())
            .addValue(ObjectMapper.class, mapper)
    );
    final List<SegmentStatusInCluster> result = new ArrayList<>();
    try (
        InputStream in = new BufferedInputStream(new FileInputStream(file), 1 << 20);
        MappingIterator<SegmentStatusInCluster> iterator =
            mapper.readerFor(SegmentStatusInCluster.class).readValues(in)
    ) {
      while (iterator.hasNext()) {
        result.add(iterator.next());
      }
    }
    return result;
  }

  private List<SegmentStatusInCluster> generateSegments()
  {
    final List<String> dimensions = new ArrayList<>();
    for (int i = 0; i < numDimensions; i++) {
      dimensions.add("dimension_" + i);
    }
    final List<String> metrics = List.of("count", "sum_bytes", "sum_packets");
    final DateTime base = DateTimes.of("2026-01-01");

    final List<SegmentStatusInCluster> segments = new ArrayList<>(numSegments);
    for (int i = 0; i < numSegments; i++) {
      final int chunk = i / partitionsPerInterval;
      final int partition = i % partitionsPerInterval;
      final Interval interval = new Interval(base.plusHours(chunk), base.plusHours(chunk + 1));
      final String version = base.plusHours(chunk + 1).toString();
      final NumberedShardSpec shardSpec = new NumberedShardSpec(partition, partitionsPerInterval);
      final DataSegment segment =
          DataSegment.builder(SegmentId.of("netflow", interval, version, shardSpec))
                     .loadSpec(
                         ImmutableMap.of(
                             "type", "s3_zip",
                             "bucket", "druid-deep-storage",
                             "key", StringUtils.format(
                                 "druid/segments/netflow/%s_%s/%s/%d/index.zip",
                                 interval.getStart(),
                                 interval.getEnd(),
                                 version,
                                 partition
                             )
                         )
                     )
                     .dimensions(dimensions)
                     .metrics(metrics)
                     .shardSpec(shardSpec)
                     .binaryVersion(9)
                     .size(500_000_000L)
                     .totalRows(5_000_000)
                     .build();
      segments.add(new SegmentStatusInCluster(segment, false, 2, 5_000_000L, false, true));
    }
    return segments;
  }

  @Benchmark
  public void defaultSerializer() throws IOException
  {
    defaultMapper.writeValue(ByteStreams.nullOutputStream(), segments);
  }

  @Benchmark
  public void customSerializer() throws IOException
  {
    customMapper.writeValue(ByteStreams.nullOutputStream(), segments);
  }

  /**
   * Leaves out the fields that a Broker does not read by default.
   */
  @Benchmark
  public void customSerializerForBroker() throws IOException
  {
    brokerWriter().writeValue(ByteStreams.nullOutputStream(), segments);
  }

  /**
   * Jackson's default serialization, leaving out the fields that a Broker does not read by default.
   */
  @Benchmark
  public void defaultSerializerForBroker() throws IOException
  {
    defaultMapperForBroker.writeValue(ByteStreams.nullOutputStream(), segments);
  }

  /**
   * Jackson's default serialization, leaving out the compaction state as well.
   */
  @Benchmark
  public void defaultSerializerWithoutCompactionState() throws IOException
  {
    defaultMapperWithoutCompactionState.writeValue(ByteStreams.nullOutputStream(), segments);
  }

  /**
   * The custom serializer writing what {@link #defaultSerializerWithoutCompactionState} writes.
   */
  @Benchmark
  public void customSerializerWithoutCompactionState() throws IOException
  {
    brokerWriter().writeValue(ByteStreams.nullOutputStream(), segmentsWithoutCompactionState);
  }
}
