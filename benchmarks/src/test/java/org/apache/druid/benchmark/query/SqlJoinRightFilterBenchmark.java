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

package org.apache.druid.benchmark.query;

import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.sql.calcite.planner.DruidPlanner;
import org.apache.druid.sql.calcite.planner.PlannerFactory;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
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

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

/**
 * Measures a broadcast join of two regular tables with a filter on the right table, with and without
 * {@link QueryContextParameters#ENABLE_JOIN_RIGHT_FILTER_PUSH_DOWN}.
 */
@State(Scope.Benchmark)
@Fork(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 8, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class SqlJoinRightFilterBenchmark
{
  private static final int LEFT_ROWS = 1_000_000;

  @Param({"100000"})
  private int rightRows;

  /**
   * Percentage of the right rows that the filter matches.
   */
  @Param({"0.1", "5", "50", "100"})
  private double matchPercent;

  @Param({"false", "true"})
  private boolean pushDown;

  /**
   * AGGREGATE reads a column of the right table, SEMI reads none, and LEFT_FILTER adds a filter on the left table.
   * EQUALITY filters on one of 50 values, whatever {@link #matchPercent} is. Without the pushdown, the join can turn
   * such a filter into one on the left table.
   */
  @Param({"AGGREGATE"})
  private String query;

  private final Closer closer = Closer.create();
  private File tmpDir;
  private PlannerFactory plannerFactory;
  private SqlEngine engine;
  private String sql;

  @Setup(Level.Trial)
  public void setup()
  {
    tmpDir = FileUtils.createTempDir();
    final Map<DataSegment, QueryableIndex> segments = new HashMap<>();
    segments.put(
        segment("fact"),
        index("fact", LEFT_ROWS, i -> ImmutableMap.of("k", "key" + (i * 7919L % rightRows), "d", "d" + i % 100, "m", i))
    );
    segments.put(
        segment("dims"),
        index("dims", rightRows, i -> ImmutableMap.of("k", "key" + i, "d", "region" + i % 50, "m", i))
    );
    final Pair<PlannerFactory, SqlEngine> system =
        SqlBaseBenchmark.createSqlSystem(segments, Map.of(), Map.of(), SqlBaseBenchmark.BenchmarkStorage.MMAP, closer);
    plannerFactory = system.lhs;
    engine = system.rhs;

    final long limit = Math.round(rightRows * matchPercent / 100);
    final String from = " FROM fact f JOIN dims r ON f.k = r.k WHERE r.m < " + limit;
    sql = switch (query) {
      case "AGGREGATE" -> "SELECT r.d, COUNT(*), SUM(f.m)" + from + " GROUP BY 1 ORDER BY 1";
      case "SEMI" -> "SELECT COUNT(*), SUM(f.m)" + from;
      case "LEFT_FILTER" -> "SELECT r.d, COUNT(*), SUM(f.m)" + from + " AND f.d = 'd1' GROUP BY 1 ORDER BY 1";
      case "EQUALITY" -> "SELECT r.d, COUNT(*), SUM(f.m) FROM fact f JOIN dims r ON f.k = r.k"
                         + " WHERE r.d = 'region1' GROUP BY 1";
      default -> throw new ISE("Unknown query[%s]", query);
    };

    final String on = Arrays.deepToString(run(true).toArray());
    final String off = Arrays.deepToString(run(false).toArray());
    if (!on.equals(off)) {
      throw new ISE("Results differ: [%s] and [%s]", on, off);
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException
  {
    closer.close();
    FileUtils.deleteDirectory(tmpDir);
  }

  @Benchmark
  public List<Object[]> run()
  {
    return run(pushDown);
  }

  private List<Object[]> run(final boolean enabled)
  {
    final Map<String, Object> context = QueryContext.ofMap(
        QueryContextParameters.ENABLE_JOIN_RIGHT_FILTER_PUSH_DOWN,
        enabled,
        QueryContextParameters.MAX_SUBQUERY_ROWS,
        Integer.MAX_VALUE
    );
    try (final DruidPlanner planner = plannerFactory.createPlannerForTesting(engine, sql, context)) {
      return planner.plan().run().getResults().toList();
    }
  }

  private static DataSegment segment(final String name)
  {
    return DataSegment.builder(SegmentId.of(name, Intervals.of("2000/P1D"), "1", 0))
                      .shardSpec(new LinearShardSpec(0))
                      .size(0)
                      .build();
  }

  private QueryableIndex index(final String name, final int numRows, final IntFunction<Map<String, Object>> row)
  {
    final DimensionsSpec dimensions = new DimensionsSpec(
        List.of(new StringDimensionSchema("k"), new StringDimensionSchema("d"), new LongDimensionSchema("m"))
    );
    final Iterable<InputRow> rows = () -> IntStream.range(0, numRows).<InputRow>mapToObj(
        i -> new MapBasedInputRow(DateTimes.of("2000"), List.of("k", "d", "m"), row.apply(i))
    ).iterator();
    return closer.register(
        IndexBuilder.create()
                    .tmpDir(new File(tmpDir, name))
                    .schema(
                        IncrementalIndexSchema.builder()
                                              .withTimestampSpec(new TimestampSpec("t", "iso", null))
                                              .withDimensionsSpec(dimensions)
                                              .withRollup(false)
                                              .build()
                    )
                    .rows(rows)
                    .buildMMappedIndex()
    );
  }
}
