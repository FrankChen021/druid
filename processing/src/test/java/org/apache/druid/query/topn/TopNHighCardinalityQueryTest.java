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

package org.apache.druid.query.topn;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.collections.CloseableStupidPool;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.Result;
import org.apache.druid.query.TestQueryRunners;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FloatSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.post.ArithmeticPostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.dimension.ExtractionDimensionSpec;
import org.apache.druid.query.extraction.StrlenExtractionFn;
import org.apache.druid.query.extraction.SubstringDimExtractionFn;
import org.apache.druid.query.extraction.TimeFormatExtractionFn;
import org.apache.druid.segment.IncrementalIndexSegment;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.DateTime;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Runs topN queries on a dimension that has many more values than the threshold, so that most values are not retained
 * by the {@link TopNResultBuilder}, and compares the results with ones computed directly from the rows.
 */
public class TopNHighCardinalityQueryTest extends InitializedNullHandlingTest
{
  private static final int NUM_VALUES = 3000;
  private static final int ROWS_PER_VALUE = 2;
  private static final int THRESHOLD = 7;
  private static final DateTime START = DateTimes.of("2000-01-01");

  /**
   * Number of values in each bucket of {@link Granularities#MINUTE}, given one value per second.
   */
  private static final int VALUES_PER_MINUTE = 60;

  @TempDir
  static File tempDir;

  private static IncrementalIndex incrementalIndex;
  private static QueryableIndex queryableIndex;
  private static CloseableStupidPool<ByteBuffer> pool;

  /**
   * Pool of buffers that are too small for the aggregates of all the values, so that {@link PooledTopNAlgorithm}
   * needs many passes over the segment, and adds the values of each pass to the same {@link TopNResultBuilder}.
   */
  private static CloseableStupidPool<ByteBuffer> smallPool;

  @BeforeAll
  public static void setUpClass()
  {
    final List<InputRow> rows = new ArrayList<>();
    for (int i = 0; i < ROWS_PER_VALUE; i++) {
      for (int id = 0; id < NUM_VALUES; id++) {
        rows.add(
            new MapBasedInputRow(
                START.getMillis() + id * 1000L,
                ImmutableList.of("s", "l"),
                ImmutableMap.of("s", stringValue(id), "l", (long) id, "m1", m1(id), "m2", m2(id))
            )
        );
      }
    }

    final IndexBuilder indexBuilder = IndexBuilder
        .create()
        .schema(
            new IncrementalIndexSchema.Builder()
                .withDimensionsSpec(
                    new DimensionsSpec(ImmutableList.of(new StringDimensionSchema("s"), new LongDimensionSchema("l")))
                )
                .withMetrics(new LongSumAggregatorFactory("m1", "m1"), new DoubleSumAggregatorFactory("m2", "m2"))
                .withRollup(false)
                .build()
        )
        .rows(rows)
        .tmpDir(tempDir);

    incrementalIndex = indexBuilder.buildIncrementalIndex();
    queryableIndex = indexBuilder.buildMMappedIndex();
    pool = TestQueryRunners.createDefaultNonBlockingPool();
    smallPool = new CloseableStupidPool<>("TopNHighCardinalityQueryTest-smallPool", () -> ByteBuffer.allocate(2000));
  }

  @AfterAll
  public static void tearDownClass()
  {
    incrementalIndex.close();
    queryableIndex.close();
    pool.close();
    smallPool.close();
  }

  public static Stream<Arguments> parameters()
  {
    final List<Arguments> retVal = new ArrayList<>();
    for (final String variant : new String[]{"default", "metricFirst", "smallPool", "minuteGranularity"}) {
      for (final boolean mmapped : new boolean[]{true, false}) {
        for (final String dimension : new String[]{"string", "stringExtraction", "long", "time", "lowCardinality"}) {
          for (final String metric : new String[]{"sumM1", "diff", "ratio"}) {
            for (final boolean inverted : new boolean[]{false, true}) {
              retVal.add(Arguments.of(variant, mmapped, dimension, metric, inverted));
            }
          }
        }
      }
    }
    return retVal.stream();
  }

  @ParameterizedTest(name = "variant[{0}], mmapped[{1}], dimension[{2}], metric[{3}], inverted[{4}]")
  @MethodSource("parameters")
  public void testTopN(
      final String variant,
      final boolean mmapped,
      final String dimension,
      final String metric,
      final boolean inverted
  )
  {
    final Granularity granularity = "minuteGranularity".equals(variant) ? Granularities.MINUTE : Granularities.ALL;
    final int valuesPerBucket = "minuteGranularity".equals(variant) ? VALUES_PER_MINUTE : NUM_VALUES;

    final DimensionSpec dimensionSpec;
    // Maps the id of a group of rows to the dimension value of the group.
    final Function<Integer, Comparable<?>> dimensionValueFn;

    switch (dimension) {
      case "string":
        // PooledTopNAlgorithm on the mmapped segment.
        dimensionSpec = new DefaultDimensionSpec("s", "d");
        dimensionValueFn = TopNHighCardinalityQueryTest::stringValue;
        break;
      case "stringExtraction":
        dimensionSpec = new ExtractionDimensionSpec("s", "d", new SubstringDimExtractionFn(1, null));
        dimensionValueFn = id -> stringValue(id).substring(1);
        break;
      case "long":
        dimensionSpec = new DefaultDimensionSpec("l", "d", ColumnType.LONG);
        dimensionValueFn = id -> (long) id;
        break;
      case "time":
        // TimeExtractionTopNAlgorithm.
        dimensionSpec = new ExtractionDimensionSpec(
            ColumnHolder.TIME_COLUMN_NAME,
            "d",
            new TimeFormatExtractionFn("yyyy-MM-dd'T'HH:mm:ss", null, null, null, false)
        );
        dimensionValueFn = id -> START.plusSeconds(id).toString("yyyy-MM-dd'T'HH:mm:ss");
        break;
      case "lowCardinality":
        // Fewer values than the threshold.
        dimensionSpec = new ExtractionDimensionSpec("s", "d", StrlenExtractionFn.instance());
        dimensionValueFn = id -> String.valueOf(stringValue(id).length());
        break;
      default:
        throw new IllegalArgumentException(dimension);
    }

    final TopNMetricSpec numericMetricSpec = new NumericTopNMetricSpec(metric);
    final TopNQuery query = new TopNQueryBuilder()
        .dataSource("test")
        .intervals(ImmutableList.of(Intervals.ETERNITY))
        .granularity(granularity)
        .dimension(dimensionSpec)
        .metric(inverted ? new InvertedTopNMetricSpec(numericMetricSpec) : numericMetricSpec)
        .threshold(THRESHOLD)
        .context(ImmutableMap.of("doAggregateTopNMetricFirst", "metricFirst".equals(variant)))
        .aggregators(
            // The buffer size of this aggregator differs from the others, so that the offsets of the aggregators in
            // the buffer of PooledTopNAlgorithm are not multiples of one size.
            new FloatSumAggregatorFactory("sumFloat", "m2"),
            new CountAggregatorFactory("count"),
            new LongSumAggregatorFactory("sumM1", "m1"),
            new DoubleSumAggregatorFactory("sumM2", "m2")
        )
        .postAggregators(
            // sumM2 - sumM1
            new ArithmeticPostAggregator(
                "diff",
                "-",
                ImmutableList.of(
                    new FieldAccessPostAggregator("sumM2", "sumM2"),
                    new FieldAccessPostAggregator("sumM1", "sumM1")
                )
            ),
            // Depends on another post-aggregator: diff / count
            new ArithmeticPostAggregator(
                "ratio",
                "/",
                ImmutableList.of(
                    new FieldAccessPostAggregator("diff", "diff"),
                    new FieldAccessPostAggregator("count", "count")
                )
            )
        )
        .build();

    // Compute the expected results. Every row of a group has the same metric values, and the values of the metrics
    // that the query orders by are different for every group of a bucket, so that the results do not depend on the
    // order in which the query engine encounters the groups.
    final List<List<Group>> expected = new ArrayList<>();
    for (int bucketStart = 0; bucketStart < NUM_VALUES; bucketStart += valuesPerBucket) {
      final Map<Object, Group> groups = new LinkedHashMap<>();
      for (int id = bucketStart; id < bucketStart + valuesPerBucket; id++) {
        final Group group = new Group(
            dimensionValueFn.apply(id),
            ROWS_PER_VALUE,
            ROWS_PER_VALUE * m1(id),
            ROWS_PER_VALUE * m2(id)
        );
        groups.merge(group.dimensionValue, group, Group::plus);
      }

      final List<Group> sortedGroups = new ArrayList<>(groups.values());
      final Comparator<Group> ascending = Comparator.comparingDouble(group -> group.getMetric(metric));
      sortedGroups.sort(inverted ? ascending : ascending.reversed());
      expected.add(sortedGroups.subList(0, Math.min(THRESHOLD, sortedGroups.size())));
    }

    final Segment segment = mmapped
                            ? new QueryableIndexSegment(queryableIndex, SegmentId.dummy("test"))
                            : new IncrementalIndexSegment(incrementalIndex, SegmentId.dummy("test"));
    final QueryRunner<Result<TopNResultValue>> runner =
        TestQueryRunners.makeTopNQueryRunner(segment, "smallPool".equals(variant) ? smallPool : pool);
    final List<Result<TopNResultValue>> results = runner.run(QueryPlus.wrap(query)).toList();

    Assertions.assertEquals(expected.size(), results.size());

    for (int bucket = 0; bucket < results.size(); bucket++) {
      final List<DimensionAndMetricValueExtractor> rows = results.get(bucket).getValue().getValue();
      final List<Group> actual =
          rows.stream()
              .map(
                  row -> new Group(
                      row.getDimensionValue("d"),
                      ((Number) row.getMetric("count")).longValue(),
                      ((Number) row.getMetric("sumM1")).longValue(),
                      ((Number) row.getMetric("sumM2")).doubleValue()
                  )
              )
              .collect(Collectors.toList());

      Assertions.assertEquals(expected.get(bucket), actual, "bucket " + bucket);

      for (final DimensionAndMetricValueExtractor row : rows) {
        final double sumM1 = ((Number) row.getMetric("sumM1")).doubleValue();
        final double sumM2 = ((Number) row.getMetric("sumM2")).doubleValue();
        final double count = ((Number) row.getMetric("count")).doubleValue();

        // sumFloat aggregates the same column as sumM2, whose sums are exactly representable as floats.
        Assertions.assertEquals(sumM2, ((Number) row.getMetric("sumFloat")).doubleValue(), 0);

        if (!"sumM1".equals(metric)) {
          // The metric that the query orders by is in the results of the segment.
          final double expectedMetric = "diff".equals(metric) ? sumM2 - sumM1 : (sumM2 - sumM1) / count;
          Assertions.assertEquals(expectedMetric, ((Number) row.getMetric(metric)).doubleValue(), 0);
        }
      }
    }
  }

  private static String stringValue(final int id)
  {
    return "v" + (10_000 + id);
  }

  /**
   * A different value for each id, in an order unrelated to the order of the ids.
   */
  private static long m1(final int id)
  {
    // 3001 is prime, so this is a permutation of [1, 3000] for ids in [0, NUM_VALUES).
    return (id + 1) * 1009L % 3001;
  }

  /**
   * Small enough that it never changes the order given by {@link #m1}. Exactly representable as a double.
   */
  private static double m2(final int id)
  {
    return (id % 8) / 16.0;
  }

  private static class Group
  {
    private final Object dimensionValue;
    private final long count;
    private final long sumM1;
    private final double sumM2;

    private Group(final Object dimensionValue, final long count, final long sumM1, final double sumM2)
    {
      this.dimensionValue = dimensionValue;
      this.count = count;
      this.sumM1 = sumM1;
      this.sumM2 = sumM2;
    }

    private Group plus(final Group other)
    {
      return new Group(dimensionValue, count + other.count, sumM1 + other.sumM1, sumM2 + other.sumM2);
    }

    private double getMetric(final String metric)
    {
      switch (metric) {
        case "sumM1":
          return sumM1;
        case "diff":
          return sumM2 - sumM1;
        case "ratio":
          return (sumM2 - sumM1) / count;
        default:
          throw new IllegalArgumentException(metric);
      }
    }

    @Override
    public boolean equals(final Object o)
    {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      final Group that = (Group) o;
      return count == that.count
             && sumM1 == that.sumM1
             && Double.compare(sumM2, that.sumM2) == 0
             && Objects.equals(dimensionValue, that.dimensionValue);
    }

    @Override
    public int hashCode()
    {
      return Objects.hash(dimensionValue, count, sumM1, sumM2);
    }

    @Override
    public String toString()
    {
      return "Group{" + dimensionValue + ", count=" + count + ", sumM1=" + sumM1 + ", sumM2=" + sumM2 + '}';
    }
  }
}
