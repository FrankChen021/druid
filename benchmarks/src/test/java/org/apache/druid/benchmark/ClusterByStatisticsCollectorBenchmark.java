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

import com.google.common.collect.ImmutableList;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.allocation.ArenaMemoryAllocator;
import org.apache.druid.frame.key.ClusterBy;
import org.apache.druid.frame.key.FrameComparisonWidget;
import org.apache.druid.frame.key.KeyColumn;
import org.apache.druid.frame.key.KeyOrder;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.testutil.FrameSequenceBuilder;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.msq.statistics.ClusterByStatisticsCollector;
import org.apache.druid.msq.statistics.ClusterByStatisticsCollectorImpl;
import org.apache.druid.msq.statistics.serde.ClusterByStatisticsSnapshotSerde;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.RowBasedSegment;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark for {@link ClusterByStatisticsCollectorImpl}, with keys made of a time bucket and several string dimensions.
 * Nearly all keys are distinct, as for GROUP BY on dimensions with many combinations of values.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 5)
@Measurement(iterations = 5, time = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class ClusterByStatisticsCollectorBenchmark
{
  private static final long MAX_BYTES = 300_000_000;
  private static final int MAX_BUCKETS = 5_000;
  private static final int NUM_WORKERS = 2;
  private static final long HOUR_MILLIS = TimeUnit.HOURS.toMillis(1);

  private static final RowSignature SIGNATURE = RowSignature.builder()
                                                            .add("day", ColumnType.LONG)
                                                            .add("hour", ColumnType.LONG)
                                                            .add("country", ColumnType.STRING)
                                                            .add("city", ColumnType.STRING)
                                                            .add("browser", ColumnType.STRING)
                                                            .add("device", ColumnType.STRING)
                                                            .add("cnt", ColumnType.LONG)
                                                            .build();

  private static final ClusterBy CLUSTER_BY = new ClusterBy(
      ImmutableList.of(
          new KeyColumn("day", KeyOrder.ASCENDING),
          new KeyColumn("hour", KeyOrder.ASCENDING),
          new KeyColumn("country", KeyOrder.ASCENDING),
          new KeyColumn("city", KeyOrder.ASCENDING),
          new KeyColumn("browser", KeyOrder.ASCENDING),
          new KeyColumn("device", KeyOrder.ASCENDING)
      ),
      1
  );

  @Param({"500000"})
  private int numRows;

  /**
   * Whether keys are collected exactly, as for GROUP BY, or with a quantiles sketch.
   */
  @Param({"true", "false"})
  private boolean aggregate;

  private FrameReader frameReader;
  private List<Frame> frames;
  private List<byte[]> workerSnapshots;

  @Setup(Level.Trial)
  public void setup() throws IOException
  {
    final Random random = new Random(1);
    final List<Object[]> rows = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      rows.add(
          new Object[]{
              0L,
              random.nextInt(24) * HOUR_MILLIS,
              "CC" + random.nextInt(200),
              "cityname" + random.nextInt(5000),
              "browser" + random.nextInt(20),
              "device" + random.nextInt(5),
              1L
          }
      );
    }

    final RowBasedSegment<Object[]> segment = new RowBasedSegment<>(
        Sequences.simple(rows),
        columnName -> {
          final int columnNumber = SIGNATURE.indexOf(columnName);
          return columnNumber < 0 ? row -> 0L : row -> row[columnNumber];
        },
        SIGNATURE
    );

    frameReader = FrameReader.create(SIGNATURE);
    frames = FrameSequenceBuilder.fromCursorFactory(segment.as(CursorFactory.class))
                                 .allocator(ArenaMemoryAllocator.createOnHeap(1_000_000))
                                 .frameType(FrameType.latestRowBased())
                                 .frames()
                                 .toList();

    workerSnapshots = new ArrayList<>();
    for (int worker = 0; worker < NUM_WORKERS; worker++) {
      final ClusterByStatisticsCollector collector = makeCollector();
      for (int i = worker; i < frames.size(); i += NUM_WORKERS) {
        addFrame(collector, frames.get(i));
      }
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      ClusterByStatisticsSnapshotSerde.serialize(out, collector.snapshot());
      workerSnapshots.add(out.toByteArray());
    }
  }

  /**
   * What each worker does: read the key of every row, and add it to a collector.
   */
  @Benchmark
  public ClusterByStatisticsCollector collect()
  {
    final ClusterByStatisticsCollector collector = makeCollector();
    for (final Frame frame : frames) {
      addFrame(collector, frame);
    }
    return collector;
  }

  /**
   * What the controller does: deserialize the statistics of every worker, and merge them.
   */
  @Benchmark
  public ClusterByStatisticsCollector merge()
  {
    final ClusterByStatisticsCollector collector = makeCollector();
    for (final byte[] workerSnapshot : workerSnapshots) {
      collector.addAll(ClusterByStatisticsSnapshotSerde.deserialize(ByteBuffer.wrap(workerSnapshot)));
    }
    return collector;
  }

  private void addFrame(final ClusterByStatisticsCollector collector, final Frame frame)
  {
    final FrameComparisonWidget widget = frameReader.makeComparisonWidget(frame, CLUSTER_BY.getColumns());
    for (int i = 0; i < frame.numRows(); i++) {
      collector.add(widget.readKey(i), 1);
    }
  }

  private ClusterByStatisticsCollector makeCollector()
  {
    return ClusterByStatisticsCollectorImpl.create(
        CLUSTER_BY,
        SIGNATURE,
        FrameType.latestRowBased(),
        MAX_BYTES,
        MAX_BUCKETS,
        aggregate,
        true
    );
  }
}
