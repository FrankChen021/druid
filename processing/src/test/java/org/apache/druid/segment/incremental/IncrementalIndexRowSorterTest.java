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

import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Supplier;

public class IncrementalIndexRowSorterTest extends InitializedNullHandlingTest
{
  private static final long TIME = DateTimes.of("2025-01-01").getMillis();

  /**
   * Sorts random rows, which must be in the same order as when they are sorted by comparing them.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 23, 24, 25, 100, 3000})
  public void testRandomRows(int numRows)
  {
    for (int seed = 0; seed < 50; seed++) {
      final Random random = new Random(seed);
      final Map<String, Supplier<Object>> suppliers = makeSuppliers(random);
      final List<DimensionSchema> dimensions = makeDimensions(random);
      // The dimensions that are not declared are discovered while adding rows.
      final List<DimensionSchema> declared = dimensions.subList(random.nextInt(dimensions.size()), dimensions.size());
      final Supplier<Long> timestamps = makeTimestamps(random);
      try (OnheapIncrementalIndex index = makeIndex(declared, random.nextInt(3) > 0)) {
        for (int i = 0; i < numRows; i++) {
          final Map<String, Object> event = new HashMap<>();
          for (DimensionSchema dimension : dimensions) {
            if (random.nextInt(20) > 0 && !ColumnHolder.TIME_COLUMN_NAME.equals(dimension.getName())) {
              event.put(dimension.getName(), suppliers.get(dimension.getName()).get());
            }
          }
          index.add(new MapBasedInputRow(timestamps.get(), new ArrayList<>(event.keySet()), event));
          if (random.nextInt(numRows) < 2) {
            // Adding more rows must still be possible after this.
            assertSorted(index, "seed " + seed);
          }
        }
        assertSorted(index, "seed " + seed);
      }
    }
  }

  @Test
  public void testRowsWithManyEqualColumns()
  {
    final List<DimensionSchema> dimensions = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      dimensions.add(new StringDimensionSchema("dim" + i));
    }
    try (OnheapIncrementalIndex index = makeIndex(dimensions, true)) {
      for (int i = 0; i < 100; i++) {
        final Map<String, Object> event = new HashMap<>();
        for (DimensionSchema dimension : dimensions) {
          event.put(dimension.getName(), "a");
        }
        event.put("dim150", "b" + (i * 37) % 50);
        index.add(new MapBasedInputRow(TIME, List.copyOf(event.keySet()), event));
      }
      assertSorted(index, "many equal columns");
    }
  }

  /**
   * There are enough rows with the same values in all columns, so that no column is sorted by comparing rows.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 3})
  public void testRowsWithFewDifferentValues(int timePosition)
  {
    final List<DimensionSchema> dimensions = new ArrayList<>(
        List.of(new StringDimensionSchema("a"), new LongDimensionSchema("b"), new StringDimensionSchema("c"))
    );
    dimensions.add(timePosition, new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME));
    final Random random = new Random(timePosition);
    try (OnheapIncrementalIndex index = makeIndex(dimensions, false)) {
      for (int i = 0; i < 5000; i++) {
        final Map<String, Object> event =
            Map.of("a", "a" + random.nextInt(3), "b", random.nextInt(3), "c", "c" + random.nextInt(3));
        index.add(new MapBasedInputRow(TIME + random.nextInt(2), List.of("a", "b", "c"), event));
      }
      assertSorted(index, "time position " + timePosition);
    }
  }

  private static void assertSorted(OnheapIncrementalIndex index, String message)
  {
    final IncrementalIndexRow[] expected = new IncrementalIndexRow[index.numRows()];
    for (IncrementalIndexRow row : index.getFacts().keySet()) {
      expected[row.getRowIndex()] = row;
    }
    Arrays.sort(expected, index.dimsComparator());
    int i = 0;
    for (IncrementalIndexRow row : index.getFacts().persistIterable()) {
      Assertions.assertSame(expected[i++], row, message);
    }
    Assertions.assertEquals(expected.length, i, message);
  }

  private static OnheapIncrementalIndex makeIndex(List<DimensionSchema> dimensions, boolean sortByTime)
  {
    return (OnheapIncrementalIndex) new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            IncrementalIndexSchema
                .builder()
                .withMinTimestamp(DateTimes.MIN.getMillis())
                .withDimensionsSpec(
                    DimensionsSpec.builder().setDimensions(dimensions).setForceSegmentSortByTime(sortByTime).build()
                )
                .withRollup(false)
                .build()
        )
        .setMaxRowCount(10_000)
        .build();
  }

  private static List<DimensionSchema> makeDimensions(Random random)
  {
    final List<DimensionSchema> dimensions = new ArrayList<>(
        List.of(
            new StringDimensionSchema("fewStrings"),
            new StringDimensionSchema("manyStrings"),
            new StringDimensionSchema("multipleStrings"),
            new StringDimensionSchema("rarelyMultipleStrings"),
            new StringDimensionSchema("emptyStrings"),
            new LongDimensionSchema("longs"),
            new LongDimensionSchema("anyLongs"),
            new LongDimensionSchema("minLongs"),
            new FloatDimensionSchema("floats"),
            new DoubleDimensionSchema("doubles"),
            new AutoTypeColumnSchema("auto", null, null)
        )
    );
    if (random.nextBoolean()) {
      dimensions.add(new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME));
    }
    Collections.shuffle(dimensions, random);
    return dimensions;
  }

  private static Map<String, Supplier<Object>> makeSuppliers(Random random)
  {
    final Supplier<Object> strings = () -> random.nextInt(4) == 0 ? null : "a" + random.nextInt(3);
    final Supplier<Object> lists = () -> {
      final Object[] values = new Object[random.nextInt(4)];
      Arrays.setAll(values, i -> strings.get());
      return Arrays.asList(values);
    };
    final Map<String, Supplier<Object>> suppliers = new TreeMap<>();
    suppliers.put("fewStrings", strings);
    suppliers.put("manyStrings", () -> "a" + random.nextInt(2000));
    suppliers.put("multipleStrings", lists);
    suppliers.put("rarelyMultipleStrings", () -> random.nextInt(500) == 0 ? lists.get() : strings.get());
    suppliers.put(
        "emptyStrings",
        () -> List.of(Collections.emptyList(), Collections.singletonList(null), "", "a").get(random.nextInt(4))
    );
    suppliers.put("longs", () -> random.nextInt(4) == 0 ? null : (long) random.nextInt(10) - 5);
    suppliers.put("anyLongs", random::nextLong);
    suppliers.put("minLongs", () -> random.nextInt(4) == 0 ? null : Long.MIN_VALUE + random.nextInt(3));
    suppliers.put("floats", () -> random.nextInt(4) == 0 ? null : random.nextInt(5) / 2.0f - 1);
    suppliers.put("doubles", () -> random.nextInt(4) == 0 ? null : random.nextInt(5) / 2.0 - 1);
    suppliers.put("auto", () -> random.nextBoolean() ? strings.get() : (Object) random.nextLong(3));
    return suppliers;
  }

  private static Supplier<Long> makeTimestamps(Random random)
  {
    return switch (random.nextInt(4)) {
      case 0 -> () -> TIME;
      case 1 -> () -> TIME + random.nextInt(5);
      case 2 -> () -> TIME + random.nextInt(86_400_000);
      // The difference between these is too large for the numbers of the sorter.
      default -> () -> random.nextBoolean() ? DateTimes.MIN.getMillis() : DateTimes.MAX.getMillis();
    };
  }
}
