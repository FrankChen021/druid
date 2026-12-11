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
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.RegexDimFilter;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.generator.GeneratorColumnSchema;
import org.apache.druid.segment.generator.GeneratorSchemaInfo;
import org.apache.druid.segment.generator.SegmentGenerator;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.joda.time.Interval;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.concurrent.TimeUnit;

/**
 * Benchmark for cursors of {@link QueryableIndexCursorFactory} that combine a query interval covering only part of a
 * time-ordered segment with a filter whose index is computed by scanning the dictionary of a string column. Measures
 * creating the cursor (which includes planning the filter and computing its indexes) plus reading one long column for
 * every row of the cursor.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class QueryableIndexCursorIntervalFilterBenchmark
{
  static {
    ExpressionProcessing.initializeForTests();
  }

  private static final Interval DATA_INTERVAL = Intervals.of("2000/P1D");
  private static final int HIGH_CARDINALITY = 300_000;
  private static final int LOW_CARDINALITY = 1_000;

  @Param({"2000000"})
  private int rowsPerSegment;

  /**
   * Part of the segment's time range covered by the query interval: all of it, or the last 10% or 1% of it.
   */
  @Param({"full", "last10", "last1"})
  private String queryInterval;

  /**
   * "highCardinality": string column with about 300,000 values. "lowCardinality": string column with 1,000 values.
   */
  @Param({"highCardinality", "lowCardinality"})
  private String column;

  /**
   * "like": LIKE with a leading wildcard. "regex": regular expression. "range": lexicographic range that covers a
   * little under half of the values of the column.
   */
  @Param({"like", "regex", "range"})
  private String filter;

  @Param({"false", "true"})
  private boolean vectorize;

  private QueryableIndex index;
  private Closer closer;
  private CursorBuildSpec buildSpec;

  @Setup(Level.Trial)
  public void setup()
  {
    this.closer = Closer.create();

    final GeneratorSchemaInfo schemaInfo = new GeneratorSchemaInfo(
        ImmutableList.of(
            GeneratorColumnSchema.makeSequential("n", ValueType.LONG, false, 1, 0d, 0, rowsPerSegment),
            GeneratorColumnSchema.makeDiscreteUniform(
                "highCardinality",
                ValueType.STRING,
                false,
                1,
                0d,
                0,
                HIGH_CARDINALITY
            ),
            GeneratorColumnSchema.makeDiscreteUniform(
                "lowCardinality",
                ValueType.STRING,
                false,
                1,
                0d,
                0,
                LOW_CARDINALITY
            )
        ),
        ImmutableList.of(),
        DATA_INTERVAL,
        false
    );

    final DataSegment dataSegment = DataSegment.builder(SegmentId.of("foo", schemaInfo.getDataInterval(), "1", 0))
                                               .shardSpec(new LinearShardSpec(0))
                                               .size(0)
                                               .build();

    final SegmentGenerator segmentGenerator = closer.register(new SegmentGenerator());
    this.index = closer.register(
        segmentGenerator.generate(dataSegment, schemaInfo, Granularities.NONE, rowsPerSegment)
    );

    this.buildSpec = CursorBuildSpec.builder()
                                    .setInterval(makeQueryInterval(queryInterval))
                                    .setFilter(makeFilter(filter, column))
                                    .build();
  }

  @TearDown(Level.Trial)
  public void tearDown() throws Exception
  {
    closer.close();
  }

  @Benchmark
  public void scan(final Blackhole blackhole)
  {
    final QueryableIndexCursorFactory cursorFactory = new QueryableIndexCursorFactory(index);
    try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(buildSpec)) {
      long sum = 0;
      if (vectorize) {
        final VectorCursor cursor = cursorHolder.asVectorCursor();
        final VectorValueSelector selector = cursor.getColumnSelectorFactory().makeValueSelector("n");
        while (!cursor.isDone()) {
          final long[] values = selector.getLongVector();
          final int size = cursor.getCurrentVectorSize();
          for (int i = 0; i < size; i++) {
            sum += values[i];
          }
          cursor.advance();
        }
      } else {
        final Cursor cursor = cursorHolder.asCursor();
        final ColumnValueSelector<?> selector = cursor.getColumnSelectorFactory().makeColumnValueSelector("n");
        while (!cursor.isDone()) {
          sum += selector.getLong();
          cursor.advance();
        }
      }
      blackhole.consume(sum);
    }
  }

  private static Interval makeQueryInterval(final String name)
  {
    final long end = DATA_INTERVAL.getEndMillis();
    final long duration = DATA_INTERVAL.toDurationMillis();

    switch (name) {
      case "full":
        return DATA_INTERVAL;
      case "last10":
        return Intervals.utc(end - duration / 10, end);
      case "last1":
        return Intervals.utc(end - duration / 100, end);
      default:
        throw new IAE("Unknown queryInterval[%s]", name);
    }
  }

  private static Filter makeFilter(final String name, final String column)
  {
    switch (name) {
      case "like":
        return new LikeDimFilter(column, "%77", null, null).toFilter();
      case "regex":
        return new RegexDimFilter(column, "^[0-9]*77$", null).toFilter();
      case "range":
        return new RangeFilter(column, ColumnType.STRING, "2", "6", false, true, null);
      default:
        throw new IAE("Unknown filter[%s]", name);
    }
  }
}
