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

import com.google.common.base.Function;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.parsers.TimestampParser;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.math.expr.Parser;
import org.apache.druid.query.expression.TimestampParseExprMacro;
import org.joda.time.DateTime;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Parses random ISO 8601 timestamps, the way that ingestion does it for each row.
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class IsoTimestampParseBenchmark
{
  private static final int NUM_ROWS = 100_000;
  private static final long START = DateTimes.of("1990-01-01").getMillis();
  private static final long END = DateTimes.of("2030-01-01").getMillis();

  @Param({"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", "yyyy-MM-dd'T'HH:mm:ss'+08:00'", "yyyy-MM-dd'T'HH:mm'Z'"})
  private String pattern;

  private String[] rows;
  private Function<String, DateTime> isoParser;
  private Function<String, DateTime> autoParser;
  private Expr timeParse;
  private Expr.ObjectBinding bindings;
  private String current;

  @Setup
  public void setup()
  {
    final Random random = new Random(0);
    rows = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      rows[i] = DateTimes.utc(START + (long) (random.nextDouble() * (END - START))).toString(pattern);
    }

    isoParser = TimestampParser.createTimestampParser("iso");
    autoParser = TimestampParser.createTimestampParser("auto");
    timeParse = Parser.parse("timestamp_parse(t)", new ExprMacroTable(List.of(new TimestampParseExprMacro())));
    bindings = InputBindings.forInputSupplier("t", ExpressionType.STRING, () -> current);
  }

  @Benchmark
  @OperationsPerInvocation(NUM_ROWS)
  public void parseIso(final Blackhole blackhole)
  {
    for (final String row : rows) {
      blackhole.consume(isoParser.apply(row));
    }
  }

  @Benchmark
  @OperationsPerInvocation(NUM_ROWS)
  public void parseAuto(final Blackhole blackhole)
  {
    for (final String row : rows) {
      blackhole.consume(autoParser.apply(row));
    }
  }

  @Benchmark
  @OperationsPerInvocation(NUM_ROWS)
  public void evalTimeParse(final Blackhole blackhole)
  {
    for (final String row : rows) {
      current = row;
      blackhole.consume(timeParse.eval(bindings).asLong());
    }
  }
}
