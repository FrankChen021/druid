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

import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.DoubleMaxAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongMaxAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.VectorAggregator;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.ColumnarDoubles;
import org.apache.druid.segment.data.ColumnarLongs;
import org.apache.druid.segment.vector.BitmapVectorOffset;
import org.apache.druid.segment.vector.MultiValueDimensionVectorSelector;
import org.apache.druid.segment.vector.NoFilterVectorOffset;
import org.apache.druid.segment.vector.ReadableVectorInspector;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorOffset;
import org.apache.druid.segment.vector.VectorValueSelector;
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

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks vectorized aggregation over a nullable numeric column, using the vector value selectors of
 * {@link ColumnarLongs} and {@link ColumnarDoubles} over in-memory values, at various densities of nulls. The selectors
 * populate their null vectors with
 * {@link org.apache.druid.segment.vector.VectorSelectorUtils#populateNullVector}.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class NullableNumericVectorSelectorBenchmark
{
  static {
    ExpressionProcessing.initializeForTests();
  }

  private static final String COLUMN = "v";
  private static final int VECTOR_SIZE = 512;

  @Param({"2000000"})
  private int numRows;

  @Param({"long", "double"})
  private String type;

  /**
   * "none": no nulls. "last": a single null, in the last row. Otherwise, the probability of each row being null.
   */
  @Param({"none", "last", "0.001", "0.1", "0.5"})
  private String nulls;

  /**
   * "contiguous": all rows, as when there is no filter. "bitmap": a random quarter of the rows, as when there is an
   * index-backed filter; vectors of offsets are then not contiguous.
   */
  @Param({"contiguous", "bitmap"})
  private String offsetType;

  @Param({"sum", "max"})
  private String aggregator;

  private VectorOffset offset;
  private VectorAggregator vectorAggregator;
  private ByteBuffer buffer;

  @Setup
  public void setup()
  {
    final Random random = new Random(9999);

    final MutableBitmap mutableNulls = RoaringBitmapFactory.INSTANCE.makeEmptyMutableBitmap();
    if ("last".equals(nulls)) {
      mutableNulls.add(numRows - 1);
    } else if (!"none".equals(nulls)) {
      final double nullProbability = Double.parseDouble(nulls);
      for (int i = 0; i < numRows; i++) {
        if (random.nextDouble() < nullProbability) {
          mutableNulls.add(i);
        }
      }
    }
    final ImmutableBitmap nullBitmap = RoaringBitmapFactory.INSTANCE.makeImmutableBitmap(mutableNulls);

    if ("contiguous".equals(offsetType)) {
      offset = new NoFilterVectorOffset(VECTOR_SIZE, 0, numRows);
    } else if ("bitmap".equals(offsetType)) {
      final MutableBitmap mutableFilter = RoaringBitmapFactory.INSTANCE.makeEmptyMutableBitmap();
      for (int i = 0; i < numRows; i++) {
        if (random.nextInt(4) == 0) {
          mutableFilter.add(i);
        }
      }
      offset = new BitmapVectorOffset(
          VECTOR_SIZE,
          RoaringBitmapFactory.INSTANCE.makeImmutableBitmap(mutableFilter),
          0,
          numRows
      );
    } else {
      throw new IAE("Unknown offsetType[%s]", offsetType);
    }

    final VectorValueSelector selector;
    final ColumnType columnType;
    final AggregatorFactory aggregatorFactory;

    if ("long".equals(type)) {
      final long[] values = new long[numRows];
      for (int i = 0; i < numRows; i++) {
        values[i] = nullBitmap.get(i) ? 0 : random.nextInt(1_000_000);
      }
      selector = new ArrayColumnarLongs(values).makeVectorValueSelector(offset, nullBitmap);
      columnType = ColumnType.LONG;
      aggregatorFactory = "sum".equals(aggregator)
                          ? new LongSumAggregatorFactory("a", COLUMN)
                          : new LongMaxAggregatorFactory("a", COLUMN);
    } else if ("double".equals(type)) {
      final double[] values = new double[numRows];
      for (int i = 0; i < numRows; i++) {
        values[i] = nullBitmap.get(i) ? 0 : random.nextDouble() * 1_000_000;
      }
      selector = new ArrayColumnarDoubles(values).makeVectorValueSelector(offset, nullBitmap);
      columnType = ColumnType.DOUBLE;
      aggregatorFactory = "sum".equals(aggregator)
                          ? new DoubleSumAggregatorFactory("a", COLUMN)
                          : new DoubleMaxAggregatorFactory("a", COLUMN);
    } else {
      throw new IAE("Unknown type[%s]", type);
    }

    final ColumnCapabilities capabilities = ColumnCapabilitiesImpl.createSimpleNumericColumnCapabilities(columnType);

    vectorAggregator = aggregatorFactory.factorizeVector(
        new VectorColumnSelectorFactory()
        {
          @Override
          public ReadableVectorInspector getReadableVectorInspector()
          {
            return offset;
          }

          @Override
          public SingleValueDimensionVectorSelector makeSingleValueDimensionSelector(final DimensionSpec dimensionSpec)
          {
            throw new UnsupportedOperationException();
          }

          @Override
          public MultiValueDimensionVectorSelector makeMultiValueDimensionSelector(final DimensionSpec dimensionSpec)
          {
            throw new UnsupportedOperationException();
          }

          @Override
          public VectorValueSelector makeValueSelector(final String column)
          {
            return selector;
          }

          @Override
          public VectorObjectSelector makeObjectSelector(final String column)
          {
            throw new UnsupportedOperationException();
          }

          @Nullable
          @Override
          public ColumnCapabilities getColumnCapabilities(final String column)
          {
            return COLUMN.equals(column) ? capabilities : null;
          }
        }
    );

    buffer = ByteBuffer.allocate(aggregatorFactory.getMaxIntermediateSizeWithNulls());
  }

  /**
   * Aggregates all rows of the offset, one vector at a time, as the vectorized timeseries engine does.
   */
  @Benchmark
  public void aggregate(final Blackhole blackhole)
  {
    offset.reset();
    vectorAggregator.init(buffer, 0);
    while (!offset.isDone()) {
      vectorAggregator.aggregate(buffer, 0, 0, offset.getCurrentVectorSize());
      offset.advance();
    }
    blackhole.consume(vectorAggregator.get(buffer, 0));
  }

  private static class ArrayColumnarLongs implements ColumnarLongs
  {
    private final long[] values;

    private ArrayColumnarLongs(final long[] values)
    {
      this.values = values;
    }

    @Override
    public int size()
    {
      return values.length;
    }

    @Override
    public long get(final int index)
    {
      return values[index];
    }

    @Override
    public void get(final long[] out, final int offset, final int start, final int length)
    {
      System.arraycopy(values, start, out, offset, length);
    }

    @Override
    public void get(final long[] out, final int[] indexes, final int length)
    {
      for (int i = 0; i < length; i++) {
        out[i] = values[indexes[i]];
      }
    }

    @Override
    public void close()
    {
      // Nothing to close.
    }
  }

  private static class ArrayColumnarDoubles implements ColumnarDoubles
  {
    private final double[] values;

    private ArrayColumnarDoubles(final double[] values)
    {
      this.values = values;
    }

    @Override
    public int size()
    {
      return values.length;
    }

    @Override
    public double get(final int index)
    {
      return values[index];
    }

    @Override
    public void get(final double[] out, final int offset, final int start, final int length)
    {
      System.arraycopy(values, start, out, offset, length);
    }

    @Override
    public void get(final double[] out, final int[] indexes, final int length)
    {
      for (int i = 0; i < length; i++) {
        out[i] = values[indexes[i]];
      }
    }

    @Override
    public void close()
    {
      // Nothing to close.
    }
  }
}
