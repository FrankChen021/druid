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

package org.apache.druid.segment;

import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionSchema.MultiValueHandling;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.jackson.AggregatorsModule;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FloatMaxAggregatorFactory;
import org.apache.druid.query.aggregation.LongMinAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.StringLastAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.data.FrontCodedIndexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.nested.RandomNestedData;
import org.joda.time.DateTime;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Random indexes for tests of {@link IndexMerger}. They either all have the same dimensions and metrics,
 * or each index has a random subset of them.
 * The same seed always makes the same data.
 */
class RandomIncrementalIndexes
{
  private static final DateTime START = DateTimes.of("2025-01-01");
  /**
   * There are at most 27 different combinations of values if each column has two values and null.
   */
  private static final Set<String> DIMENSIONS_FOR_FEW_DISTINCT_ROWS = Set.of("single", "long", "autoString");

  final Random random;
  final boolean rollup;
  final boolean useProjection;
  final IndexSpec indexSpec;
  final AggregatorFactory[] aggregators;
  final List<IncrementalIndex> indexes = new ArrayList<>();

  private final boolean sortByTime;
  private final boolean fewDistinctRows;
  private final Random nestedDataRandom;

  RandomIncrementalIndexes(long seed)
  {
    AggregatorsModule.registerComplexMetricsAndSerde();
    BuiltInTypesModule.registerHandlersAndSerde();
    // The first value of a Random is almost the same for all small seeds.
    random = new Random(new Random(seed).nextLong());
    nestedDataRandom = new Random(seed);
    rollup = random.nextBoolean();
    sortByTime = random.nextInt(4) > 0;
    useProjection = random.nextInt(3) == 0;
    // If rows are not sorted by time first, a merge of indexes with different columns doesn't roll up all of them.
    fewDistinctRows = sortByTime && random.nextInt(3) == 0;
    indexSpec = makeIndexSpec();

    final List<AggregatorFactory> allAggregators = new ArrayList<>(
        List.of(
            new CountAggregatorFactory("count"),
            new LongSumAggregatorFactory("m_longSum", "number"),
            new LongMinAggregatorFactory("m_longMin", "long"),
            new DoubleSumAggregatorFactory("m_doubleSum", "double"),
            new FloatMaxAggregatorFactory("m_floatMax", "number"),
            new HyperUniquesAggregatorFactory("m_unique", "single"),
            new StringLastAggregatorFactory("m_last", "single", null, 20)
        )
    );
    Collections.shuffle(allAggregators, random);
    aggregators = allAggregators.subList(0, random.nextInt(allAggregators.size() + 1)).toArray(new AggregatorFactory[0]);

    final int numIndexes = random.nextInt(3) == 0 ? 1 : 2 + random.nextInt(6);
    final boolean sameSchema = random.nextBoolean();
    List<DimensionSchema> dimensions = makeDimensions();
    AggregatorFactory[] indexAggregators = aggregators;
    for (int i = 0; i < numIndexes; i++) {
      indexes.add(makeIndex(dimensions, indexAggregators));
      if (!sameSchema) {
        dimensions = makeDimensions();
        // Rows can't be combined if one of them has no count.
        indexAggregators = fewDistinctRows
                           ? aggregators
                           : Arrays.copyOf(aggregators, random.nextInt(aggregators.length + 1));
      }
    }
  }

  private IndexSpec makeIndexSpec()
  {
    return IndexSpec
        .builder()
        .withBitmapSerdeFactory(
            random.nextInt(4) == 0 ? new ConciseBitmapSerdeFactory() : RoaringBitmapSerdeFactory.getInstance()
        )
        .withDimensionCompression(random.nextInt(4) == 0 ? CompressionStrategy.UNCOMPRESSED : CompressionStrategy.LZ4)
        .withMetricCompression(random.nextInt(4) == 0 ? CompressionStrategy.UNCOMPRESSED : CompressionStrategy.LZ4)
        .withLongEncoding(
            random.nextInt(4) == 0
            ? CompressionFactory.LongEncodingStrategy.AUTO
            : CompressionFactory.LongEncodingStrategy.LONGS
        )
        .withStringDictionaryEncoding(
            random.nextInt(4) == 0
            ? new StringEncodingStrategy.FrontCoded(4, FrontCodedIndexed.V1)
            : new StringEncodingStrategy.Utf8()
        )
        .build();
  }

  private List<DimensionSchema> makeDimensions()
  {
    final List<DimensionSchema> dimensions = new ArrayList<>();
    if (useProjection || !sortByTime) {
      dimensions.add(new StringDimensionSchema("single"));
    }
    if (!sortByTime) {
      // The common part of the sort orders of all indexes must include the time.
      dimensions.add(new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME));
    }
    if (useProjection) {
      dimensions.add(new LongDimensionSchema("long"));
      dimensions.add(new AutoTypeColumnSchema("autoString", null, null));
    }
    final List<DimensionSchema> otherDimensions = new ArrayList<>(
        List.of(
            new StringDimensionSchema("single"),
            new StringDimensionSchema("unique"),
            new StringDimensionSchema("multi", MultiValueHandling.ARRAY, true),
            new StringDimensionSchema("multiSorted", MultiValueHandling.SORTED_ARRAY, true),
            new StringDimensionSchema("multiSet", MultiValueHandling.SORTED_SET, true),
            new StringDimensionSchema("sometimesMulti"),
            new StringDimensionSchema("noBitmap", null, false),
            new StringDimensionSchema("nulls"),
            new StringDimensionSchema("missing"),
            new NewSpatialDimensionSchema("spatial", List.of("spatialX", "spatialY")),
            new LongDimensionSchema("long"),
            new FloatDimensionSchema("float"),
            new DoubleDimensionSchema("double")
        )
    );
    if (random.nextBoolean()) {
      otherDimensions.addAll(
          List.of(
              new AutoTypeColumnSchema("autoString", null, null),
              new AutoTypeColumnSchema("autoLong", null, null),
              new AutoTypeColumnSchema("autoDouble", null, null),
              new AutoTypeColumnSchema("autoArray", null, null),
              new AutoTypeColumnSchema("autoMixed", null, null),
              new AutoTypeColumnSchema("autoNulls", null, null),
              new AutoTypeColumnSchema("autoConstant", null, null),
              new AutoTypeColumnSchema("autoCast", ColumnType.LONG, null),
              new AutoTypeColumnSchema("autoCastArray", ColumnType.STRING_ARRAY, null),
              new AutoTypeColumnSchema("json", null, null),
              new NestedDataColumnSchema("json2", 5)
          )
      );
    }
    if (fewDistinctRows) {
      otherDimensions.removeIf(dimension -> !DIMENSIONS_FOR_FEW_DISTINCT_ROWS.contains(dimension.getName()));
    }
    if (random.nextInt(4) == 0) {
      Collections.shuffle(otherDimensions, random);
    }
    for (DimensionSchema dimension : otherDimensions) {
      if (dimensions.stream().noneMatch(d -> d.getName().equals(dimension.getName())) && random.nextInt(4) > 0) {
        dimensions.add(dimension);
      }
    }
    return dimensions;
  }

  private IncrementalIndex makeIndex(List<DimensionSchema> dimensions, AggregatorFactory[] indexAggregators)
  {
    final List<String> dimensionNames = dimensions.stream().map(DimensionSchema::getName).collect(Collectors.toList());

    final IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            IncrementalIndexSchema
                .builder()
                .withMinTimestamp(START.getMillis())
                .withDimensionsSpec(
                    DimensionsSpec.builder().setDimensions(dimensions).setForceSegmentSortByTime(sortByTime).build()
                )
                .withMetrics(indexAggregators)
                .withRollup(rollup)
                .withProjections(
                    useProjection
                    ? List.of(
                        AggregateProjectionSpec
                            .builder("projection")
                            .groupingColumns(
                                new StringDimensionSchema("single"),
                                new LongDimensionSchema("long"),
                                new AutoTypeColumnSchema("autoString", null, null)
                            )
                            .aggregators(new CountAggregatorFactory("projection_count"))
                            .build()
                    )
                    : Collections.emptyList()
                )
                .build()
        )
        .setMaxRowCount(100_000)
        .build();

    final int numRows = 1 + random.nextInt(random.nextInt(8) == 0 ? 3000 : fewDistinctRows ? 1000 : 200);
    final int numTimestamps = 1 + random.nextInt(5);
    final int cardinality = 1 + random.nextInt(fewDistinctRows ? 2 : 8);
    for (int i = 0; i < numRows; i++) {
      final DateTime timestamp = START.plusMinutes(random.nextInt(numTimestamps));
      final Map<String, Object> event = new HashMap<>();
      event.put("single", nullOr(5, "value" + random.nextInt(cardinality)));
      event.put("unique", nullOr(50, "value" + random.nextInt(1_000_000)));
      event.put("multi", makeMultiValue(cardinality));
      event.put("multiSorted", makeMultiValue(cardinality));
      event.put("multiSet", makeMultiValue(cardinality));
      event.put("sometimesMulti", i % 100 == 99 ? makeMultiValue(cardinality) : "value" + random.nextInt(cardinality));
      event.put("noBitmap", nullOr(5, "value" + random.nextInt(cardinality)));
      event.put("nulls", null);
      event.put("spatial", nullOr(5, random.nextInt(cardinality) + ".5," + random.nextInt(cardinality) + ".25"));
      event.put("long", nullOr(5, random.nextInt(cardinality)));
      event.put("float", nullOr(5, random.nextInt(cardinality) + 0.5f));
      event.put("double", nullOr(5, random.nextInt(cardinality) + 0.25));
      event.put("number", nullOr(3, random.nextInt(1000)));
      event.put("autoString", nullOr(5, "value" + random.nextInt(cardinality)));
      event.put("autoLong", nullOr(5, random.nextLong(cardinality)));
      event.put("autoDouble", nullOr(5, random.nextInt(cardinality) + 0.25));
      event.put("autoArray", nullOr(5, List.of(random.nextLong(cardinality), random.nextLong(3))));
      event.put("autoMixed", random.nextBoolean() ? makeMultiValue(cardinality) : random.nextLong(cardinality));
      event.put("autoConstant", "constant");
      event.put("autoCast", nullOr(5, String.valueOf(random.nextInt(cardinality))));
      event.put("autoCastArray", makeMultiValue(cardinality));
      event.put("json", nullOr(5, makeJson(cardinality)));
      event.put("json2", random.nextBoolean() ? makeJson(cardinality) : random.nextLong(cardinality));
      event.values().removeIf(value -> value == null && random.nextBoolean());
      index.add(new MapBasedInputRow(timestamp, dimensionNames, event));
    }
    return index;
  }

  private Map<String, Object> makeJson(int cardinality)
  {
    final Map<String, Object> json = new LinkedHashMap<>();
    json.put("string", nullOr(5, "value" + random.nextInt(cardinality)));
    json.put("array", makeMultiValue(cardinality));
    json.put("mixed", random.nextBoolean() ? random.nextInt(cardinality) + 0.5 : "value" + random.nextInt(3));
    json.put("object", Collections.singletonMap("long", nullOr(5, random.nextLong(cardinality))));
    json.put("objects", List.of(Collections.singletonMap("a", random.nextLong(cardinality)), Collections.emptyMap()));
    json.put("random", new RandomNestedData(nestedDataRandom, cardinality).makeValue(2));
    json.keySet().removeIf(key -> random.nextInt(4) == 0);
    return json;
  }

  private Object nullOr(int nullBound, Object value)
  {
    return random.nextInt(nullBound) == 0 ? null : value;
  }

  private Object makeMultiValue(int cardinality)
  {
    final String[] values = new String[random.nextInt(4)];
    for (int i = 0; i < values.length; i++) {
      values[i] = (String) nullOr(8, "value" + random.nextInt(cardinality));
    }
    return Arrays.asList(values);
  }
}
