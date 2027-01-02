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

package org.apache.druid.segment.incremental;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.StringDimensionHandler;
import org.apache.druid.segment.StringDimensionIndexer;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Tests the {@link FactsHolder} implementations of {@link OnheapIncrementalIndex}.
 */
class FactsHolderTest extends InitializedNullHandlingTest
{
  private static final long T0 = 1_000_000L;

  @BeforeAll
  static void registerHandlers()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  @Test
  void testRollupOfEmptyAndNullMultiValueDimension()
  {
    final Map<String, Object> empty = Map.of("dim", List.of());
    final Map<String, Object> explicitNull = Collections.singletonMap("dim", null);
    final Map<String, Object> listOfNull = Map.of("dim", Collections.singletonList(null));

    for (List<Map<String, Object>> events : List.of(
        List.of(empty, explicitNull, listOfNull),
        List.of(explicitNull, empty, listOfNull),
        List.of(listOfNull, explicitNull, empty)
    )) {
      try (OnheapIncrementalIndex index = rollupIndex(new StringDimensionSchema("dim"))) {
        for (Map<String, Object> event : events) {
          index.add(row(T0, List.of("dim"), event));
          index.add(row(T0, List.of("dim"), Map.of("dim", "a")));
        }
        Assertions.assertEquals(List.of(3L, 3L), counts(index));
      }
    }
  }

  @Test
  void testRollupOfRowsWithFewerDimensions()
  {
    try (OnheapIncrementalIndex index = rollupIndex()) {
      index.add(row(T0, List.of("a"), Map.of("a", "x")));
      // Discovers dimension "b", so from here on all rows have two dimensions.
      index.add(row(T0, List.of("a", "b"), Map.of("a", "x", "b", "y")));
      index.add(row(T0, List.of("a"), Map.of("a", "x")));
      index.add(row(T0, List.of(), Map.of()));
      index.add(row(T0, List.of(), Map.of()));

      Assertions.assertEquals(List.of("a", "b"), index.getDimensionNames(false));
      Assertions.assertEquals(List.of(2L, 2L, 1L), counts(index));
    }
  }

  @Test
  void testRollupOfNestedDataWithDifferentNumberTypes()
  {
    try (OnheapIncrementalIndex index = rollupIndex(new AutoTypeColumnSchema("dim", null, null))) {
      for (Object value : new Object[]{1L, 1.0, 1, 1.0f, 2L, "1", List.of(1, 2), new Object[]{1, 2}, Map.of("x", 1)}) {
        index.add(row(T0, List.of("dim"), Map.of("dim", value)));
      }
      final List<Long> counts = counts(index);
      Collections.sort(counts);
      // the four representations of the number 1 are the same row, and so are the list and the array
      Assertions.assertEquals(List.of(1L, 1L, 1L, 2L, 4L), counts);
    }
  }

  /**
   * These values are equal, but their serialized forms and hash codes are different.
   */
  @Test
  void testRollupOfNestedDataWithDifferentNaNs()
  {
    final double otherNaN = Double.longBitsToDouble(0xfff8000000000000L);
    for (List<Object> values : List.<List<Object>>of(
        List.of(List.of(Double.NaN), List.of(otherNaN)),
        List.of(new Object[]{Double.NaN}, new Object[]{otherNaN}),
        List.of(Map.of("x", Double.NaN), Map.of("x", otherNaN))
    )) {
      try (OnheapIncrementalIndex index = rollupIndex(new AutoTypeColumnSchema("dim", null, null))) {
        for (Object value : values) {
          index.add(row(T0, List.of("dim"), Map.of("dim", value)));
        }
        Assertions.assertEquals(List.of(2L), counts(index));
      }
    }
  }

  /**
   * An indexer from an extension may have hash codes that do not match its comparator.
   * If they do match, different rows may still have the same one.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRollupWithInconsistentOrCollidingHashCode(boolean consistent)
  {
    final StringDimensionIndexer indexer = new StringDimensionIndexer(null, true, false)
    {
      private int hash = 0;

      @Override
      public int getUnsortedEncodedKeyComponentHashCode(int[] key)
      {
        return consistent ? 0 : hash++;
      }

      @Override
      public boolean isHashCodeConsistentWithCompare(int[] key)
      {
        return consistent;
      }
    };
    final List<IncrementalIndex.DimensionDesc> dimensions = List.of(
        new IncrementalIndex.DimensionDesc(0, "dim", new StringDimensionHandler("dim", null, true, false), indexer)
    );
    final FactsHolder facts = new OnheapIncrementalIndex.RollupFactsHolder(
        new IncrementalIndex.IncrementalIndexRowComparator(0, dimensions),
        dimensions,
        true
    );
    for (int i = 0; i < 100; i++) {
      final int[] dim = indexer.processRowValsToUnsortedEncodedKeyComponent("v" + i % 10, true).getComponent();
      final IncrementalIndexRow key = new IncrementalIndexRow(T0, new Object[]{dim}, dimensions);
      Assertions.assertEquals(i < 10 ? IncrementalIndexRow.EMPTY_ROW_INDEX : i % 10, facts.getPriorIndex(key));
      if (i < 10) {
        Assertions.assertEquals(IncrementalIndexRow.EMPTY_ROW_INDEX, facts.putIfAbsent(key, i));
      } else {
        Assertions.assertEquals(i % 10, facts.putIfAbsent(key, i));
      }
    }
    Assertions.assertEquals(10, ImmutableList.copyOf(facts.keySet()).size());
  }

  /**
   * Compares rollup to grouping the same rows with only the comparator, which defines the rows that are equal.
   */
  @Test
  void testRollupIsConsistentWithComparator()
  {
    final Object[] strings = {null, List.of(), "", "a", "b", List.of("a", "b"), List.of("a"), Arrays.asList(null, "a")};
    final Object[] longs = {null, 0L, 1L, 31L, "1"};
    final Object[] doubles = {null, 0.0, -0.0, 1.0, Double.NaN, 1L};
    final Object[] floats = {null, 0.0f, -0.0f, Float.NaN, Float.intBitsToFloat(0xffc00000)};
    final double otherNaN = Double.longBitsToDouble(0xfff8000000000000L);
    final Object[] nested = {
        null, 0L, 0.0, -0.0, 1L, 1.0, 1, "1", "", (1L << 53), (1L << 53) + 1, Double.NaN, otherNaN,
        List.of(1, 2), List.of(1L, 2L), new Object[]{1L, 2L}, List.of(1.0, 2.0), List.of(),
        Map.of("x", 1), Map.of("x", 1L), Map.of("x", 1.0), Map.of(),
        ImmutableMap.of("x", 1, "y", 2), ImmutableMap.of("y", 2, "x", 1)
    };
    final Random random = new Random(0);

    try (OnheapIncrementalIndex index = rollupIndex(
        new StringDimensionSchema("s"),
        new LongDimensionSchema("l"),
        new DoubleDimensionSchema("d"),
        new FloatDimensionSchema("f"),
        new AutoTypeColumnSchema("n", null, null)
    )) {
      final TreeMap<IncrementalIndexRow, Long> expected = new TreeMap<>(index.dimsComparator());
      for (int i = 0; i < 100_000; i++) {
        final Map<String, Object> event = new HashMap<>();
        putRandom(event, "s", strings, random);
        putRandom(event, "l", longs, random);
        putRandom(event, "d", doubles, random);
        putRandom(event, "f", floats, random);
        putRandom(event, "n", nested, random);
        final MapBasedInputRow inputRow = row(T0 + random.nextInt(2), new ArrayList<>(event.keySet()), event);

        final IncrementalIndexRow key = index.toIncrementalIndexRow(inputRow).getIncrementalIndexRow();
        index.add(inputRow);

        if (expected.merge(key, 1L, Long::sum) > 1L) {
          final IncrementalIndexRow prior = expected.floorKey(key);
          Assertions.assertEquals(prior.isHashCodeConsistentWithCompare(), key.isHashCodeConsistentWithCompare());
          if (key.isHashCodeConsistentWithCompare()) {
            Assertions.assertEquals(prior.hashCode(), key.hashCode(), () -> key + " and " + prior);
          }
        }
      }

      Assertions.assertTrue(expected.size() < 80_000);
      Assertions.assertEquals(expected.size(), index.numRows());
      Assertions.assertEquals(new ArrayList<>(expected.values()), counts(index));
    }
  }

  /**
   * Rollup compares a key to all rows that have the same hash code, so similar rows must have different ones.
   */
  @Test
  void testHashCodesOfSimilarNumbers()
  {
    final Object[][] values = {
        {null, 0L, -1L, 1L, -2L},
        {null, 0.0, -0.0, 1.0, -1.0},
        {null, 0.0f, -0.0f, 1.0f, -1.0f}
    };
    final int numDims = 6;
    final List<DimensionSchema> dimensions = new ArrayList<>();
    for (int i = 0; i < numDims; i += 3) {
      dimensions.add(new LongDimensionSchema("d" + i));
      dimensions.add(new DoubleDimensionSchema("d" + (i + 1)));
      dimensions.add(new FloatDimensionSchema("d" + (i + 2)));
    }

    try (OnheapIncrementalIndex index = rollupIndex(dimensions.toArray(new DimensionSchema[0]))) {
      final int numRows = (int) Math.pow(5, numDims);
      final Set<Integer> hashCodes = new HashSet<>();
      for (int row = 0; row < numRows; row++) {
        final Object[] dims = new Object[numDims];
        for (int i = 0, remaining = row; i < numDims; i++, remaining /= 5) {
          dims[i] = values[i % 3][remaining % 5];
        }
        hashCodes.add(new IncrementalIndexRow(T0, dims, index.getDimensions()).hashCode());
      }
      Assertions.assertTrue(hashCodes.size() > numRows * 0.99, () -> hashCodes.size() + " hash codes");
    }
  }

  @Test
  void testHashCodesOfLongsWithFewBitsInCommonPlaces()
  {
    final Set<Long> values = new HashSet<>();
    for (long i = 0; i < 4_096; i++) {
      values.add(Long.reverse(i));
      values.add(-i);
      values.add((i / 64) << 32 | (i % 64));
    }

    try (OnheapIncrementalIndex index = rollupIndex(
        new LongDimensionSchema("l"),
        new DoubleDimensionSchema("d"),
        new AutoTypeColumnSchema("n", null, null)
    )) {
      for (String dimension : List.of("l", "d", "n")) {
        final Set<Integer> hashCodes = new HashSet<>();
        for (Long value : values) {
          final MapBasedInputRow inputRow = row(T0, List.of(dimension), Map.of(dimension, value));
          hashCodes.add(index.toIncrementalIndexRow(inputRow).getIncrementalIndexRow().hashCode());
        }
        Assertions.assertTrue(
            hashCodes.size() > values.size() * 0.99,
            () -> hashCodes.size() + " hash codes for " + values.size() + " values of " + dimension
        );
      }
    }
  }

  @Test
  void testProjectionAddsOneEntryPerRollupKey()
  {
    final AggregateProjectionSpec projectionSpec =
        AggregateProjectionSpec.builder("proj")
                               .groupingColumns(new StringDimensionSchema("a"))
                               .aggregators(new LongSumAggregatorFactory("cnt", "cnt"))
                               .build();
    try (OnheapIncrementalIndex index = (OnheapIncrementalIndex) new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            IncrementalIndexSchema.builder()
                                  .withDimensionsSpec(new DimensionsSpec(List.of(
                                      new StringDimensionSchema("a"),
                                      new StringDimensionSchema("b")
                                  )))
                                  .withMetrics(new CountAggregatorFactory("cnt"))
                                  .withProjections(List.of(projectionSpec))
                                  .withRollup(true)
                                  .build()
        )
        .setMaxRowCount(1000)
        .build()) {
      final IncrementalIndexRowSelector projection = index.getProjection("proj");
      Assertions.assertEquals(-1, projection.getLastRowIndex());
      for (int i = 0; i < 100; i++) {
        index.add(row(T0 + i, List.of("a", "b"), Map.of("a", "a" + i % 3, "b", "b" + i)));
      }

      Assertions.assertEquals(100, index.numRows());
      Assertions.assertEquals(3, projection.numRows());
      Assertions.assertEquals(2, projection.getLastRowIndex());
      final List<Integer> rowIndexes = new ArrayList<>();
      for (IncrementalIndexRow row : projection.getFacts().keySet()) {
        rowIndexes.add(row.getRowIndex());
      }
      Assertions.assertEquals(List.of(0, 1, 2), rowIndexes);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testPlainRowsAreInTimeOrder(boolean readWhileAdding)
  {
    final int numRows = 5_000;
    final Random random = new Random(0);
    final Comparator<IncrementalIndexRow> byTime = Comparator.comparingLong(IncrementalIndexRow::getTimestamp);

    try (OnheapIncrementalIndex index = plainIndex(numRows)) {
      final FactsHolder facts = index.getFacts();
      Assertions.assertInstanceOf(OnheapIncrementalIndex.PlainTimeOrderedFactsHolder.class, facts);
      Assertions.assertEquals(List.of(), ImmutableList.copyOf(facts.keySet()));
      Assertions.assertEquals(List.of(), ImmutableList.copyOf(facts.persistIterable()));

      final long[] timestamps = new long[numRows];
      for (int i = 0; i < numRows; i++) {
        // Few enough timestamps and values that both have duplicates.
        timestamps[i] = T0 + random.nextInt(1_000);
        index.add(row(timestamps[i], List.of("dim"), Map.of("dim", "v" + random.nextInt(3))));
        if (readWhileAdding && i % 700 == 0) {
          Assertions.assertEquals(i + 1, ImmutableList.copyOf(facts.keySet()).size());
          Assertions.assertEquals(i + 1, ImmutableList.copyOf(facts.persistIterable()).size());
        }
      }

      final List<IncrementalIndexRow> added = Lists.newArrayList(facts.keySet());
      added.sort(Comparator.comparingInt(IncrementalIndexRow::getRowIndex));
      for (int i = 0; i < numRows; i++) {
        Assertions.assertEquals(i, added.get(i).getRowIndex());
        Assertions.assertEquals(timestamps[i], added.get(i).getTimestamp());
      }

      // List.sort is stable, so ties are expected in the order in which the rows were added.
      final List<IncrementalIndexRow> expected = new ArrayList<>(added);
      expected.sort(byTime);
      assertSameRows(expected, facts.keySet().iterator());
      assertSameRows(expected, facts.iterator(false));
      assertSameRows(Lists.reverse(expected), facts.iterator(true));
      Assertions.assertEquals(expected.get(0).getTimestamp(), facts.getMinTimeMillis());
      Assertions.assertEquals(expected.get(numRows - 1).getTimestamp(), facts.getMaxTimeMillis());

      final List<IncrementalIndexRow> expectedRange =
          expected.stream()
                  .filter(row -> row.getTimestamp() >= T0 + 100 && row.getTimestamp() < T0 + 200)
                  .collect(Collectors.toList());
      assertSameRows(expectedRange, facts.timeRangeIterable(false, T0 + 100, T0 + 200).iterator());
      assertSameRows(Lists.reverse(expectedRange), facts.timeRangeIterable(true, T0 + 100, T0 + 200).iterator());

      final List<IncrementalIndexRow> expectedToPersist = new ArrayList<>(added);
      expectedToPersist.sort(index.dimsComparator());
      assertSameRows(expectedToPersist, facts.persistIterable().iterator());
      assertSameRows(expectedToPersist, facts.persistIterable().iterator());
    }
  }

  /**
   * Rows with an array in the nested column take a different path than the others when they are added.
   */
  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void testRollupRowsAreSorted(boolean readWhileAdding, boolean withArrays)
  {
    final int numRows = 5_000;
    final Random random = new Random(0);

    try (OnheapIncrementalIndex index = rollupIndex(
        new StringDimensionSchema("s"),
        new AutoTypeColumnSchema("n", null, null)
    )) {
      final FactsHolder facts = index.getFacts();
      Assertions.assertInstanceOf(OnheapIncrementalIndex.RollupFactsHolder.class, facts);
      Assertions.assertEquals(List.of(), ImmutableList.copyOf(facts.keySet()));
      Assertions.assertEquals(List.of(), ImmutableList.copyOf(facts.persistIterable()));

      final TreeSet<IncrementalIndexRow> expected = new TreeSet<>(index.dimsComparator());
      for (int i = 0; i < numRows; i++) {
        final Object nested = withArrays && random.nextBoolean() ? List.of(1, random.nextInt(3)) : random.nextInt(3);
        final MapBasedInputRow inputRow = row(
            T0 + random.nextInt(1_000),
            List.of("s", "n"),
            Map.of("s", "v" + random.nextInt(3), "n", nested)
        );
        expected.add(index.toIncrementalIndexRow(inputRow).getIncrementalIndexRow());
        index.add(inputRow);
        if (readWhileAdding && i % 700 == 0) {
          assertEqualRows(index, expected, facts.keySet());
          assertEqualRows(index, expected, facts.persistIterable());
        }
      }

      Assertions.assertTrue(expected.size() < numRows);
      Assertions.assertEquals(expected.size(), index.numRows());
      // The first call is before any other read, and the second one after them.
      assertEqualRows(index, expected, facts.persistIterable());
      assertEqualRows(index, expected, facts.keySet());
      assertEqualRows(index, expected, () -> facts.iterator(false));
      assertEqualRows(index, expected.descendingSet(), () -> facts.iterator(true));
      assertEqualRows(index, expected, facts.persistIterable());
      Assertions.assertEquals(expected.first().getTimestamp(), facts.getMinTimeMillis());
      Assertions.assertEquals(expected.last().getTimestamp(), facts.getMaxTimeMillis());

      final TreeSet<IncrementalIndexRow> expectedRange =
          expected.stream()
                  .filter(row -> row.getTimestamp() >= T0 + 100 && row.getTimestamp() < T0 + 200)
                  .collect(Collectors.toCollection(() -> new TreeSet<>(index.dimsComparator())));
      assertEqualRows(index, expectedRange, facts.timeRangeIterable(false, T0 + 100, T0 + 200));
      assertEqualRows(index, expectedRange.descendingSet(), facts.timeRangeIterable(true, T0 + 100, T0 + 200));

      facts.clear();
      Assertions.assertEquals(List.of(), ImmutableList.copyOf(facts.keySet()));
      Assertions.assertEquals(List.of(), ImmutableList.copyOf(facts.persistIterable()));
    }
  }

  /**
   * One thread adds rows while others read them, like queries on a realtime task do.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testConcurrentReadsWhileAdding(boolean rollup) throws Exception
  {
    final int numRows = 50_000;
    final int numReaders = 3;
    final AtomicBoolean done = new AtomicBoolean(false);
    final ExecutorService executor = Execs.multiThreaded(numReaders + 1, "facts-holder-test-%d");

    try (OnheapIncrementalIndex index = index(
        rollup,
        numRows,
        new StringDimensionSchema("dim"),
        new AutoTypeColumnSchema("nested", null, null)
    )) {
      final List<Future<?>> futures = new ArrayList<>();
      futures.add(executor.submit(() -> {
        try {
          final Random random = new Random(0);
          for (int i = 0; i < numRows; i++) {
            // Discovers a new dimension from time to time. There are few enough values for many repeated keys.
            final String otherDim = "dim" + i / 1_000;
            index.add(row(
                T0 + random.nextInt(200),
                List.of("dim", "nested", otherDim),
                Map.of("dim", "v" + random.nextInt(2), "nested", random.nextBoolean() ? 1L : List.of(1L), otherDim, "x")
            ));
          }
        }
        finally {
          done.set(true);
        }
      }));
      for (int i = 0; i < numReaders; i++) {
        final boolean descending = i % 2 == 1;
        futures.add(executor.submit(() -> {
          boolean lastPass;
          do {
            lastPass = done.get();
            checkSnapshot(index, descending);
          } while (!lastPass);
        }));
      }
      for (Future<?> future : futures) {
        future.get(60, TimeUnit.SECONDS);
      }

      Assertions.assertEquals(index.getLastRowIndex() + 1, index.numRows());
      Assertions.assertEquals(numRows, counts(index).stream().mapToLong(Long::longValue).sum());
      if (rollup) {
        Assertions.assertTrue(index.numRows() < numRows * 0.7);
      } else {
        Assertions.assertEquals(numRows, index.numRows());
      }
    }
    finally {
      executor.shutdownNow();
    }
  }

  private static void checkSnapshot(OnheapIncrementalIndex index, boolean descending)
  {
    // The writer may still be adding the last row index, but all rows before it must be visible.
    final int lastRowIndex = index.getLastRowIndex();
    final Set<Integer> seen = new HashSet<>();
    long previousTime = descending ? Long.MAX_VALUE : Long.MIN_VALUE;
    for (IncrementalIndexRow row : index.getFacts().timeRangeIterable(descending, T0, T0 + 200)) {
      Assertions.assertTrue(descending ? row.getTimestamp() <= previousTime : row.getTimestamp() >= previousTime);
      previousTime = row.getTimestamp();
      Assertions.assertTrue(seen.add(row.getRowIndex()), "duplicate row index");
      // The aggregators must be visible before the row is.
      Assertions.assertTrue(index.getMetricLongValue(row.getRowIndex(), 0) >= 1);
    }
    for (int i = 0; i < lastRowIndex; i++) {
      Assertions.assertTrue(seen.contains(i), "missing row index");
    }

    final List<IncrementalIndexRow> toPersist = ImmutableList.copyOf(index.getFacts().persistIterable());
    Assertions.assertTrue(toPersist.size() >= lastRowIndex);
    for (int i = 1; i < toPersist.size(); i++) {
      Assertions.assertTrue(index.dimsComparator().compare(toPersist.get(i - 1), toPersist.get(i)) <= 0);
    }
  }

  private static void putRandom(Map<String, Object> event, String name, Object[] values, Random random)
  {
    // One slot more than there are values, for rows without the dimension.
    final int i = random.nextInt(values.length + 1);
    if (i < values.length) {
      event.put(name, values[i]);
    }
  }

  private static void assertSameRows(List<IncrementalIndexRow> expected, Iterator<IncrementalIndexRow> actual)
  {
    int i = 0;
    while (actual.hasNext()) {
      Assertions.assertSame(expected.get(i++), actual.next());
    }
    Assertions.assertEquals(expected.size(), i);
  }

  private static void assertEqualRows(
      OnheapIncrementalIndex index,
      Collection<IncrementalIndexRow> expected,
      Iterable<IncrementalIndexRow> actual
  )
  {
    final Iterator<IncrementalIndexRow> actualIterator = actual.iterator();
    for (IncrementalIndexRow row : expected) {
      Assertions.assertEquals(0, index.dimsComparator().compare(row, actualIterator.next()));
    }
    Assertions.assertFalse(actualIterator.hasNext());
  }

  private static List<Long> counts(OnheapIncrementalIndex index)
  {
    final List<Long> counts = new ArrayList<>();
    for (IncrementalIndexRow row : index.getFacts().keySet()) {
      counts.add(index.getMetricLongValue(row.getRowIndex(), 0));
    }
    return counts;
  }

  private static MapBasedInputRow row(long timestamp, List<String> dimensions, Map<String, Object> event)
  {
    return new MapBasedInputRow(timestamp, dimensions, event);
  }

  private static OnheapIncrementalIndex rollupIndex(DimensionSchema... dimensions)
  {
    return index(true, 1_000_000, dimensions);
  }

  private static OnheapIncrementalIndex plainIndex(int maxRowCount)
  {
    return index(false, maxRowCount, new StringDimensionSchema("dim"));
  }

  private static OnheapIncrementalIndex index(boolean rollup, int maxRowCount, DimensionSchema... dimensions)
  {
    return (OnheapIncrementalIndex) new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            IncrementalIndexSchema.builder()
                                  .withDimensionsSpec(new DimensionsSpec(List.of(dimensions)))
                                  .withMetrics(new CountAggregatorFactory("cnt"))
                                  .withRollup(rollup)
                                  .build()
        )
        .setMaxRowCount(maxRowCount)
        .build();
  }
}
