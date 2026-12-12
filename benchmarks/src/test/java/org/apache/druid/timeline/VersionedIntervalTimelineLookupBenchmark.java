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

import com.google.common.collect.Ordering;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;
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
import org.openjdk.jmh.infra.Blackhole;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Measures {@link VersionedIntervalTimeline#lookup} on a timeline built the way the Broker builds its per-datasource
 * timeline, with many hourly time chunks, for query intervals that cover few or all of the chunks. Also measures
 * removing and re-adding a segment, which is what segment announcements do.
 *
 * A lookup of all chunks has to visit all of them whichever way the first one is found. The time of lookups that
 * return many chunks is mostly the time to copy the partition holders of those chunks.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class VersionedIntervalTimelineLookupBenchmark
{
  private static final String DATA_SOURCE = "dataSource";
  private static final long START_MILLIS = DateTimes.of("2000-01-01").getMillis();
  private static final long HOUR_MILLIS = TimeUnit.HOURS.toMillis(1);
  private static final int NUM_QUERY_INTERVALS = 1024;

  /**
   * Number of visible hourly time chunks in the timeline.
   */
  @Param({"1000", "10000", "100000"})
  private int numChunks;

  /**
   * "single": one hourly segment per time chunk, all of one version.
   * "overshadowed": daily segments of an older version, and hourly segments of a newer version on every other hour,
   * so that the odd hours are served by pieces of the partially overshadowed daily segments.
   */
  @Param({"single", "overshadowed"})
  private String versions;

  /**
   * Number of time chunks that a query interval covers. 0 means that the query interval is eternity.
   */
  @Param({"1", "30", "0"})
  private int queryChunks;

  private VersionedIntervalTimeline<String, DataSegment> timeline;
  private List<DataSegment> segments;
  private Interval[] queryIntervals;
  private int nextQuery;
  private int nextSegment;

  @Setup
  public void setup()
  {
    segments = new ArrayList<>();
    if ("single".equals(versions)) {
      for (int i = 0; i < numChunks; i++) {
        segments.add(newSegment(hours(i, i + 1), "v1"));
      }
    } else if ("overshadowed".equals(versions)) {
      for (int i = 0; i < numChunks; i += 24) {
        segments.add(newSegment(hours(i, Math.min(i + 24, numChunks)), "v1"));
      }
      for (int i = 0; i < numChunks; i += 2) {
        segments.add(newSegment(hours(i, i + 1), "v2"));
      }
    } else {
      throw new ISE("Unknown versions[%s]", versions);
    }

    // Same construction as the one in BrokerServerView.
    timeline = new VersionedIntervalTimeline<>(Ordering.natural(), true);
    timeline.addAll(
        segments.stream()
                .map(segment -> new VersionedIntervalTimeline.PartitionChunkEntry<>(
                    segment.getInterval(),
                    segment.getVersion(),
                    segment.getShardSpec().createChunk(segment)
                ))
                .iterator()
    );

    final int expectedHolders = queryChunks == 0 ? numChunks : queryChunks;
    final Random random = new Random(9);
    queryIntervals = new Interval[NUM_QUERY_INTERVALS];
    for (int i = 0; i < NUM_QUERY_INTERVALS; i++) {
      if (queryChunks == 0) {
        queryIntervals[i] = Intervals.ETERNITY;
      } else {
        final int firstChunk = random.nextInt(numChunks - queryChunks + 1);
        queryIntervals[i] = hours(firstChunk, firstChunk + queryChunks);
      }

      final List<TimelineObjectHolder<String, DataSegment>> holders = timeline.lookup(queryIntervals[i]);
      if (holders.size() != expectedHolders) {
        throw new ISE(
            "Expected [%d] holders for interval[%s] but got [%d]",
            expectedHolders,
            queryIntervals[i],
            holders.size()
        );
      }
    }
  }

  @Benchmark
  public void lookup(final Blackhole blackhole)
  {
    final Interval queryInterval = queryIntervals[nextQuery];
    nextQuery = (nextQuery + 1) % NUM_QUERY_INTERVALS;
    blackhole.consume(timeline.lookup(queryInterval));
  }

  /**
   * Removes a segment and adds it back, leaving the timeline as it was. {@link #queryChunks} has no effect here.
   */
  @Benchmark
  public void removeAndAdd(final Blackhole blackhole)
  {
    final DataSegment segment = segments.get(nextSegment);
    // Step by a prime to move around the timeline.
    nextSegment = (nextSegment + 7919) % segments.size();
    blackhole.consume(
        timeline.remove(segment.getInterval(), segment.getVersion(), segment.getShardSpec().createChunk(segment))
    );
    timeline.add(segment.getInterval(), segment.getVersion(), segment.getShardSpec().createChunk(segment));
  }

  private static Interval hours(final int fromHour, final int toHour)
  {
    return Intervals.utc(START_MILLIS + fromHour * HOUR_MILLIS, START_MILLIS + toHour * HOUR_MILLIS);
  }

  private static DataSegment newSegment(final Interval interval, final String version)
  {
    final ShardSpec shardSpec = new NumberedShardSpec(0, 1);
    return DataSegment.builder(SegmentId.of(DATA_SOURCE, interval, version, shardSpec))
                      .shardSpec(shardSpec)
                      .binaryVersion(9)
                      .size(10)
                      .build();
  }
}
