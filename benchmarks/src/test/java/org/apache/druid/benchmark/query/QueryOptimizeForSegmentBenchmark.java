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

import org.apache.druid.query.PerSegmentQueryOptimizationContext;
import org.apache.druid.query.Query;
import org.apache.druid.query.SegmentDescriptor;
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

import java.util.concurrent.TimeUnit;

/**
 * Measures {@link Query#optimizeForSegment}, which data servers call once per segment. Uses the queries of
 * {@link ServerManagerManySegmentsBenchmark}.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class QueryOptimizeForSegmentBenchmark
{
  @Param({"groupBy", "timeseries", "topN"})
  private String queryType;

  /**
   * Whether an aggregator of the query changes when it is optimized, in which case the query must be rebuilt.
   */
  @Param({"false", "true"})
  private boolean aggregatorChanges;

  private Query<?> query;
  private PerSegmentQueryOptimizationContext optimizationContext;

  @Setup(Level.Trial)
  public void setup()
  {
    query = ServerManagerManySegmentsBenchmark.makeQuery(queryType, aggregatorChanges);
    optimizationContext = new PerSegmentQueryOptimizationContext(
        new SegmentDescriptor(ServerManagerManySegmentsBenchmark.INTERVAL, "v1", 0)
    );
  }

  @Benchmark
  public Query<?> optimizeForSegment()
  {
    return query.optimizeForSegment(optimizationContext);
  }
}
