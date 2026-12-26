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

import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.aggregation.cardinality.vector.SingleValueStringCardinalityVectorProcessor;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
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
import org.openjdk.jmh.infra.Blackhole;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark for {@link SingleValueStringCardinalityVectorProcessor} over one simulated segment of dictionary-encoded
 * strings. Each invocation creates a new processor, as happens once per segment in a real query, and aggregates
 * about one million rows.
 *
 * The "dictionaryKnownInAdvance" parameter controls whether the processor can cache hashes by dictionary id. When
 * false, the processor looks up and hashes the value of every row, which is what it always did before the cache was
 * added. To compare against a build without the cache, run this benchmark on that build.
 *
 * The dictionary lookup here is a slice of a byte array, which is cheaper than a lookup in a real segment dictionary,
 * so the benefit of skipping lookups is understated compared to a real segment.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class StringCardinalityVectorProcessorBenchmark
{
  private static final int VECTOR_SIZE = 512;
  private static final int NUM_VECTORS = 2048;
  private static final int VALUE_LENGTH = 12;
  private static final int NUM_GROUPS = 16;
  private static final int AGGREGATOR_SIZE = HyperLogLogCollector.getLatestNumBytesForDenseStorage();

  @Param({"100", "10000", "100000", "400000", "5000000"})
  private int cardinality;

  @Param({"uniform", "zipf"})
  private String distribution;

  @Param({"true", "false"})
  private boolean dictionaryKnownInAdvance;

  private int[][] vectors;
  private int[] positions;
  private FakeSelector selector;
  private ByteBuffer buf;
  private byte[] emptyCollector;

  @Setup(Level.Trial)
  public void setup()
  {
    // Fixed-width UTF-8 dictionary, so that lookupName decodes bytes like a real dictionary-encoded column.
    final byte[] dictionary = new byte[cardinality * VALUE_LENGTH];
    for (int id = 0; id < cardinality; id++) {
      int remaining = id;
      for (int i = VALUE_LENGTH - 1; i >= 0; i--) {
        dictionary[id * VALUE_LENGTH + i] = (byte) ('0' + remaining % 10);
        remaining /= 10;
      }
    }

    final Random random = new Random(0xC0FFEEL);
    vectors = new int[NUM_VECTORS][VECTOR_SIZE];
    for (final int[] vector : vectors) {
      for (int i = 0; i < VECTOR_SIZE; i++) {
        vector[i] = nextId(random);
      }
    }

    positions = new int[VECTOR_SIZE];
    for (int i = 0; i < VECTOR_SIZE; i++) {
      positions[i] = (i % NUM_GROUPS) * AGGREGATOR_SIZE;
    }

    selector = new FakeSelector(dictionary, cardinality, dictionaryKnownInAdvance);
    buf = ByteBuffer.allocate(NUM_GROUPS * AGGREGATOR_SIZE);
    emptyCollector = HyperLogLogCollector.makeEmptyVersionedByteArray();
  }

  private void resetCollectors()
  {
    for (int i = 0; i < NUM_GROUPS; i++) {
      buf.position(i * AGGREGATOR_SIZE);
      buf.put(emptyCollector);
    }
    buf.clear();
  }

  /**
   * All rows into one collector, as in a timeseries query.
   */
  @Benchmark
  public void aggregate(final Blackhole blackhole)
  {
    resetCollectors();
    final SingleValueStringCardinalityVectorProcessor processor =
        new SingleValueStringCardinalityVectorProcessor(selector);
    for (final int[] vector : vectors) {
      selector.vector = vector;
      processor.aggregate(buf, 0, 0, VECTOR_SIZE);
    }
    blackhole.consume(buf);
  }

  /**
   * Rows spread over {@link #NUM_GROUPS} collectors, as in a groupBy query.
   */
  @Benchmark
  public void aggregateGrouped(final Blackhole blackhole)
  {
    resetCollectors();
    final SingleValueStringCardinalityVectorProcessor processor =
        new SingleValueStringCardinalityVectorProcessor(selector);
    for (final int[] vector : vectors) {
      selector.vector = vector;
      processor.aggregate(buf, VECTOR_SIZE, positions, null, 0);
    }
    blackhole.consume(buf);
  }

  private int nextId(final Random random)
  {
    if ("uniform".equals(distribution)) {
      return random.nextInt(cardinality);
    } else {
      // Approximately Zipfian with exponent 1: id = floor(cardinality^u) - 1, so low ids are much more frequent.
      return Math.min(cardinality - 1, (int) Math.pow(cardinality, random.nextDouble()) - 1);
    }
  }

  private static class FakeSelector implements SingleValueDimensionVectorSelector
  {
    private final byte[] dictionary;
    private final int cardinality;
    private final boolean dictionaryKnownInAdvance;
    private int[] vector;

    private FakeSelector(final byte[] dictionary, final int cardinality, final boolean dictionaryKnownInAdvance)
    {
      this.dictionary = dictionary;
      this.cardinality = cardinality;
      this.dictionaryKnownInAdvance = dictionaryKnownInAdvance;
    }

    @Override
    public int[] getRowVector()
    {
      return vector;
    }

    @Override
    public int getValueCardinality()
    {
      return cardinality;
    }

    @Nullable
    @Override
    public String lookupName(final int id)
    {
      return StringUtils.fromUtf8(dictionary, id * VALUE_LENGTH, VALUE_LENGTH);
    }

    @Override
    public boolean nameLookupPossibleInAdvance()
    {
      return dictionaryKnownInAdvance;
    }

    @Nullable
    @Override
    public IdLookup idLookup()
    {
      return null;
    }

    @Override
    public int getMaxVectorSize()
    {
      return VECTOR_SIZE;
    }

    @Override
    public int getCurrentVectorSize()
    {
      return VECTOR_SIZE;
    }
  }
}
