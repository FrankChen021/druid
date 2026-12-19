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
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.Result;
import org.apache.druid.query.aggregation.Aggregator;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.post.ArithmeticPostAggregator;
import org.apache.druid.query.aggregation.post.ConstantPostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.ordering.StringComparators;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

/**
 * Tests that skipping the entries for which {@link TopNResultBuilder#wouldAddEntry(Object[])} returns false gives
 * the same results as adding every entry.
 */
public class TopNNumericResultBuilderTest
{
  private static final DateTime TIMESTAMP = DateTimes.of("2000-01-01");
  private static final DimensionSpec DIM_SPEC = new DefaultDimensionSpec("dim", "dim");
  private static final List<AggregatorFactory> AGGS = ImmutableList.of(
      new LongSumAggregatorFactory("a0", "x0"),
      new LongSumAggregatorFactory("a1", "x1"),
      new LongSumAggregatorFactory("a2", "x2")
  );
  private static final PostAggregator P1 = new ArithmeticPostAggregator(
      "p1",
      "+",
      ImmutableList.of(new FieldAccessPostAggregator("a0", "a0"), new FieldAccessPostAggregator("a2", "a2"))
  );
  private static final PostAggregator P2 = new ArithmeticPostAggregator(
      "p2",
      "*",
      ImmutableList.of(new FieldAccessPostAggregator("p1", "p1"), new FieldAccessPostAggregator("a1", "a1"))
  );
  private static final PostAggregator P3 = new ArithmeticPostAggregator(
      "p3",
      "+",
      ImmutableList.of(new FieldAccessPostAggregator("a1", "a1"), new FieldAccessPostAggregator("a1", "a1"))
  );
  private static final PostAggregator P_DIM = new ArithmeticPostAggregator(
      "pDim",
      "+",
      ImmutableList.of(new FieldAccessPostAggregator("a0", "a0"), new FieldAccessPostAggregator("dim", "dim"))
  );
  private static final List<PostAggregator> POST_AGGS = ImmutableList.of(P1, P2, P3);

  /**
   * Placed in the slots of the metric values that the pre-check has not asked for. Reading it as a number fails.
   */
  private static final Object POISON = new Object();

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static final Comparator NULLS_FIRST = Comparator.nullsFirst((Comparator) Comparator.naturalOrder());

  @Test
  public void testPrecheckPositionsForAggregatorMetric()
  {
    Assertions.assertArrayEquals(new int[]{1}, precheckPositions("a1", ImmutableList.of()));
    // Post-aggregators that the metric does not depend on do not matter.
    Assertions.assertArrayEquals(new int[]{2}, precheckPositions("a2", POST_AGGS));
  }

  @Test
  public void testPrecheckPositionsForPostAggregatorMetric()
  {
    Assertions.assertArrayEquals(new int[]{0, 2}, sorted(precheckPositions("p1", POST_AGGS)));
    Assertions.assertArrayEquals(new int[]{0, 1, 2}, sorted(precheckPositions("p2", POST_AGGS)));
    Assertions.assertArrayEquals(new int[]{1}, sorted(precheckPositions("p3", POST_AGGS)));
  }

  @Test
  public void testPrecheckForConstantMetric()
  {
    final TopNNumericResultBuilder builder =
        makeBuilder("c", 1, NULLS_FIRST, ImmutableList.of(new ConstantPostAggregator("c", 3L)));
    Assertions.assertArrayEquals(new int[0], builder.getMetricPositionsForPrecheck());

    // Every entry has the same metric value, so only the first one is retained.
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, POISON, POISON}));
    builder.addEntry("a", 0, new Object[]{1L, 1L, 1L});
    Assertions.assertFalse(builder.wouldAddEntry(new Object[]{POISON, POISON, POISON}));
  }

  @Test
  public void testNoPrecheckWhenAggregatorNamesAreNotUnique()
  {
    final TopNNumericResultBuilder builder = new TopNNumericResultBuilder(
        TIMESTAMP,
        DIM_SPEC,
        "a0",
        1,
        NULLS_FIRST,
        ImmutableList.of(
            new LongSumAggregatorFactory("a0", "x0"),
            new LongSumAggregatorFactory("a0", "x1"),
            new LongSumAggregatorFactory("a2", "x2")
        ),
        ImmutableList.of()
    );
    Assertions.assertNull(builder.getMetricPositionsForPrecheck());
    builder.addEntry("x", 0, new Object[]{1L, 1L, 1L});
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, POISON, POISON}));
  }

  @Test
  public void testNoPrecheckWhenMetricDependsOnDimension()
  {
    final TopNNumericResultBuilder builder = makeBuilder("pDim", 1, NULLS_FIRST, ImmutableList.of(P1, P_DIM));
    Assertions.assertNull(builder.getMetricPositionsForPrecheck());
    // The post-aggregator adds the dimension value to an aggregator, so use a number as the dimension value.
    builder.addEntry(5L, 0, new Object[]{1L, 1L, 1L});
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, POISON, POISON}));
  }

  @Test
  public void testNoPrecheckWhenMetricIsUnknown()
  {
    final TopNNumericResultBuilder builder = makeBuilder("nonexistent", 1, NULLS_FIRST, POST_AGGS);
    Assertions.assertNull(builder.getMetricPositionsForPrecheck());
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, POISON, POISON}));
  }

  @Test
  public void testNoPrecheckForLexicographicResultBuilder()
  {
    final TopNResultBuilder builder = new TopNLexicographicResultBuilder(
        TIMESTAMP,
        DIM_SPEC,
        1,
        null,
        StringComparators.LEXICOGRAPHIC,
        AGGS
    );
    Assertions.assertNull(builder.getMetricPositionsForPrecheck());
    builder.addEntry("x", 0, new Object[]{1L, 1L, 1L});
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, POISON, POISON}));
  }

  @Test
  public void testWouldAddEntryWhileBelowThreshold()
  {
    final TopNNumericResultBuilder builder = makeBuilder("a1", 2, NULLS_FIRST, ImmutableList.of());
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, 5L, POISON}));
    builder.addEntry("a", 0, new Object[]{0L, 5L, 0L});
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, 1L, POISON}));
    builder.addEntry("b", 1, new Object[]{0L, 7L, 0L});

    // Now full: the smallest retained metric value is 5, and an entry must be greater than it to be added.
    Assertions.assertFalse(builder.wouldAddEntry(new Object[]{POISON, 4L, POISON}));
    Assertions.assertFalse(builder.wouldAddEntry(new Object[]{POISON, 5L, POISON}));
    Assertions.assertFalse(builder.wouldAddEntry(new Object[]{POISON, null, POISON}));
    Assertions.assertTrue(builder.wouldAddEntry(new Object[]{POISON, 6L, POISON}));
  }

  @Test
  public void testSkippingEntriesGivesSameResultsAsAddingAllEntries()
  {
    final List<List<PostAggregator>> postAggLists = ImmutableList.of(ImmutableList.of(), POST_AGGS);

    for (final String metric : new String[]{"a0", "a1", "a2", "p1", "p2", "p3"}) {
      for (final List<PostAggregator> postAggs : postAggLists) {
        if (metric.startsWith("p") && postAggs.isEmpty()) {
          continue;
        }
        for (final boolean inverted : new boolean[]{false, true}) {
          for (final int threshold : new int[]{1, 5, 50, 5000}) {
            for (final double nullFraction : new double[]{0, 0.05}) {
              for (final int distinctValues : new int[]{3, 20, 1_000_000}) {
                verifySameResults(metric, postAggs, inverted, threshold, nullFraction, distinctValues);
              }
            }
          }
        }
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static void verifySameResults(
      final String metric,
      final List<PostAggregator> postAggs,
      final boolean inverted,
      final int threshold,
      final double nullFraction,
      final int distinctValues
  )
  {
    final String description = "metric[" + metric + "], postAggs[" + postAggs.size() + "], inverted[" + inverted
                               + "], threshold[" + threshold + "], nullFraction[" + nullFraction
                               + "], distinctValues[" + distinctValues + "]";
    final Comparator<Object> comparator = inverted ? NULLS_FIRST.reversed() : NULLS_FIRST;
    final int numEntries = 2000;
    final Random random = new Random(threshold * 31L + distinctValues);

    final List<String> dimValues = new ArrayList<>();
    for (int i = 0; i < numEntries; i++) {
      // One null dimension value.
      dimValues.add(i == 7 ? null : "d" + i);
    }
    Collections.shuffle(dimValues, random);

    final TopNNumericResultBuilder expectedBuilder = makeBuilder(metric, threshold, comparator, postAggs);
    final TopNNumericResultBuilder builder = makeBuilder(metric, threshold, comparator, postAggs);
    final int[] precheckPositions = builder.getMetricPositionsForPrecheck();
    Assertions.assertNotNull(precheckPositions, description);
    final Object[] precheckVals = new Object[AGGS.size()];
    int numSkipped = 0;

    for (int i = 0; i < numEntries; i++) {
      final Object[] metricVals = new Object[AGGS.size()];
      for (int j = 0; j < metricVals.length; j++) {
        metricVals[j] = random.nextDouble() < nullFraction ? null : (Long) (long) random.nextInt(distinctValues);
      }

      expectedBuilder.addEntry(dimValues.get(i), i, metricVals.clone());

      Arrays.fill(precheckVals, POISON);
      for (final int position : precheckPositions) {
        precheckVals[position] = metricVals[position];
      }
      if (builder.wouldAddEntry(precheckVals)) {
        builder.addEntry(dimValues.get(i), i, metricVals);
      } else {
        numSkipped++;
      }
    }

    final Result<TopNResultValue> expected = expectedBuilder.build();
    final Result<TopNResultValue> actual = builder.build();
    Assertions.assertEquals(expected, actual, description);
    Assertions.assertEquals(Math.min(threshold, numEntries), actual.getValue().getValue().size(), description);
    Assertions.assertEquals(
        collectDimValIndexes(expectedBuilder),
        collectDimValIndexes(builder),
        description
    );

    if (threshold < numEntries) {
      Assertions.assertTrue(numSkipped > 0, description);
    } else {
      Assertions.assertEquals(0, numSkipped, description);
    }
  }

  @Test
  public void testGetMetricValuesIfNeeded()
  {
    final TopNNumericResultBuilder builder = makeBuilder("p1", 1, NULLS_FIRST, POST_AGGS);
    builder.addEntry("a", 0, new Object[]{10L, 0L, 10L});

    final int[] numGets = new int[3];
    final Aggregator[] aggregators = new Aggregator[]{
        new CountingAggregator(numGets, 0, 1L),
        new CountingAggregator(numGets, 1, 2L),
        new CountingAggregator(numGets, 2, 3L)
    };
    final int[] precheckPositions = builder.getMetricPositionsForPrecheck();

    // p1 = a0 + a2 = 4, which is less than the retained 20: only a0 and a2 are read.
    Assertions.assertNull(BaseTopNAlgorithm.getMetricValuesIfNeeded(builder, precheckPositions, aggregators));
    Assertions.assertArrayEquals(new int[]{1, 0, 1}, numGets);

    // p1 = 103: every aggregator is read, once.
    aggregators[0] = new CountingAggregator(numGets, 0, 100L);
    Assertions.assertArrayEquals(
        new Object[]{100L, 2L, 3L},
        BaseTopNAlgorithm.getMetricValuesIfNeeded(builder, precheckPositions, aggregators)
    );
    Assertions.assertArrayEquals(new int[]{2, 1, 2}, numGets);

    // Without a pre-check, every aggregator is read, once.
    Assertions.assertArrayEquals(
        new Object[]{100L, 2L, 3L},
        BaseTopNAlgorithm.getMetricValuesIfNeeded(builder, null, aggregators)
    );
    Assertions.assertArrayEquals(new int[]{3, 2, 3}, numGets);
  }

  private static List<Object> collectDimValIndexes(final TopNResultBuilder builder)
  {
    final List<Object> retVal = new ArrayList<>();
    builder.getTopNIterator().forEachRemaining(holder -> retVal.add(holder.getDimValIndex()));
    retVal.sort(Comparator.comparingInt(o -> (Integer) o));
    return retVal;
  }

  private static int[] sorted(@Nullable final int[] array)
  {
    Assertions.assertNotNull(array);
    final int[] retVal = array.clone();
    Arrays.sort(retVal);
    return retVal;
  }

  @Nullable
  private static int[] precheckPositions(final String metric, final List<PostAggregator> postAggs)
  {
    return makeBuilder(metric, 3, NULLS_FIRST, postAggs).getMetricPositionsForPrecheck();
  }

  private static TopNNumericResultBuilder makeBuilder(
      final String metric,
      final int threshold,
      final Comparator<?> comparator,
      final List<PostAggregator> postAggs
  )
  {
    return new TopNNumericResultBuilder(TIMESTAMP, DIM_SPEC, metric, threshold, comparator, AGGS, postAggs);
  }

  private static class CountingAggregator implements Aggregator
  {
    private final int[] numGets;
    private final int position;
    private final Object value;

    private CountingAggregator(final int[] numGets, final int position, final Object value)
    {
      this.numGets = numGets;
      this.position = position;
      this.value = value;
    }

    @Override
    public void aggregate()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public Object get()
    {
      numGets[position]++;
      return value;
    }

    @Override
    public float getFloat()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getLong()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close()
    {
    }
  }
}
