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

package org.apache.druid.testing.embedded.query;

import com.google.common.collect.ImmutableMap;
import com.tdunning.math.stats.MergingDigest;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.kll.KllFloatsSketch;
import org.apache.datasketches.quantiles.DoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.druid.collections.SerializablePair;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.guice.BloomFilterExtensionModule;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.query.DefaultQueryMetrics;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchBuildAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchHolder;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllFloatsSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.datasketches.theta.SketchHolder;
import org.apache.druid.query.aggregation.datasketches.theta.SketchMergeAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.theta.SketchModule;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap32.RoaringBitmap32Counter;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap64.RoaringBitmap64Counter;
import org.apache.druid.query.aggregation.firstlast.last.DoubleLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.FloatLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.LongLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.StringLastAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.ApproximateHistogram;
import org.apache.druid.query.aggregation.histogram.ApproximateHistogramAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.ApproximateHistogramDruidModule;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.aggregation.stats.DruidStatsModule;
import org.apache.druid.query.aggregation.tdigestsketch.TDigestConfig;
import org.apache.druid.query.aggregation.tdigestsketch.TDigestSketchAggregatorFactory;
import org.apache.druid.query.aggregation.tdigestsketch.TDigestSketchModule;
import org.apache.druid.query.aggregation.variance.VarianceAggregatorCollector;
import org.apache.druid.query.aggregation.variance.VarianceAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.BloomKFilter;
import org.apache.druid.segment.NestedDataColumnSchema;
import org.apache.druid.segment.nested.StructuredData;
import org.apache.druid.sql.http.FramesTestUtil;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.indexing.MoreResources;
import org.apache.druid.testing.embedded.indexing.Resources;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.ws.rs.core.MediaType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * Tests that values from data servers reach SQL clients intact in {@link ResultFormat#FRAMES}.
 */
public class FramesResultFormatTest extends QueryTestBase
{
  /**
   * Number of rows, and of items, in {@link Resources.InlineData#CSV_10_DAYS}.
   */
  private static final int NUM_ROWS = 10;
  private static final int NUM_ITEMS = 9;
  private static final List<String> JSON_VALUES = List.of(
      """
      {"user": {"name": "a", "tags": ["x", "y"], "address": {"zip": 123}}, "score": 1.5, "active": true}""",
      """
      {"items": [{"id": 1, "price": 2.5}, {"id": 2, "price": null}], "big": 9007199254740993}""",
      "null"
  );
  private static final double MIN_VALUE = 11;
  private static final double MAX_VALUE = 1100;
  private static final double SUM_OF_VALUES = 3003;

  private String dataSource;
  /**
   * Datasource with the same rows, but with complex metrics.
   */
  private String complexDataSource;
  /**
   * Datasource with {@link #JSON_VALUES} in a nested column.
   */
  private String jsonDataSource;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    historical.addProperty("druid.msq.dart.worker.heapFraction", "0.5")
              .addProperty("druid.msq.dart.worker.concurrentQueries", "1");
    broker.addProperty("druid.msq.dart.controller.heapFraction", "0.5")
          .addProperty("druid.query.default.context.maxConcurrentStages", "1")
          .addProperty("druid.broker.cache.useResultLevelCache", "true")
          .addProperty("druid.broker.cache.populateResultLevelCache", "true")
          // Only the test of the cache turns it on.
          .addProperty("druid.query.default.context.useResultLevelCache", "false")
          .addProperty("druid.query.default.context.populateResultLevelCache", "false");
    return super.createCluster()
                .addCommonProperty("druid.msq.dart.enabled", "true")
                .addExtensions(
                    ApproximateHistogramDruidModule.class,
                    ArrayOfDoublesSketchModule.class,
                    Bitmap32ExactCountModule.class,
                    Bitmap64ExactCountModule.class,
                    BloomFilterExtensionModule.class,
                    DoublesSketchModule.class,
                    DruidStatsModule.class,
                    HllSketchModule.class,
                    KllSketchModule.class,
                    SketchModule.class,
                    TDigestSketchModule.class
                );
  }

  @Override
  protected void beforeAll()
  {
    jsonMapper = overlord.bindings().jsonMapper();
    dataSource = ingestBasicData();
    complexDataSource = ingestComplexMetrics();
    jsonDataSource = ingestJson();
  }

  private String ingestJson()
  {
    final StringBuilder rows = new StringBuilder();
    for (int i = 0; i < JSON_VALUES.size(); i++) {
      rows.append(StringUtils.format("{\"time\": \"2025-06-01T0%d:00:00Z\", \"j\": %s}\n", i, JSON_VALUES.get(i).trim()));
    }
    return ingest(
        TaskBuilder.ofTypeIndex()
                   .isoTimestampColumn("time")
                   .jsonInputFormat()
                   .inlineInputSourceWithData(rows.toString())
                   .segmentGranularity("DAY")
                   .dataSchema(
                       schema -> schema.withDimensions(new DimensionsSpec(List.of(new NestedDataColumnSchema("j", 5))))
                   )
    );
  }

  private String ingest(final TaskBuilder.Index taskBuilder)
  {
    final String name = EmbeddedClusterApis.createTestDatasourceName();
    final String taskId = IdUtils.getRandomId();
    final IndexTask task = taskBuilder.dataSource(name).withId(taskId);
    cluster.callApi().onLeaderOverlord(o -> o.runTask(taskId, task));
    cluster.callApi().waitForTaskToSucceed(taskId, overlord);
    cluster.callApi().waitForAllSegmentsToBeQueryable(name, coordinator, 100_000L);
    return name;
  }

  private String ingestComplexMetrics()
  {
    return ingest(
        MoreResources.Task.BASIC_INDEX
            .get()
            .dimensions("item")
            .metricAggregates(
                new HyperUniquesAggregatorFactory("hyperUnique", "item"),
                new Bitmap32ExactCountBuildAggregatorFactory("bitmap32", "value"),
                new Bitmap64ExactCountBuildAggregatorFactory("bitmap64", "value"),
                new VarianceAggregatorFactory("variance", "value", null, "double"),
                new ApproximateHistogramAggregatorFactory("approximateHistogram", "value", null, null, null, null, true),
                new FixedBucketsHistogramAggregatorFactory(
                    "fixedBucketsHistogram",
                    "value",
                    10,
                    0,
                    2000,
                    FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW,
                    true
                ),
                new HllSketchBuildAggregatorFactory("hll", "item", null, null, null, null, false),
                new SketchMergeAggregatorFactory("theta", "item", 1024, null, null, null),
                new DoublesSketchAggregatorFactory("quantiles", "value", null),
                new ArrayOfDoublesSketchAggregatorFactory("tuple", "item", 1024, List.of("value"), null),
                new TDigestSketchAggregatorFactory("tDigest", "value", null, TDigestConfig.builder().build()),
                new KllDoublesSketchAggregatorFactory("kllDoubles", "value", null, null),
                new KllFloatsSketchAggregatorFactory("kllFloats", "value", null, null),
                new StringLastAggregatorFactory("stringLast", "item", null, 1024),
                new LongLastAggregatorFactory("longLast", "value", null),
                new DoubleLastAggregatorFactory("doubleLast", "value", null),
                new FloatLastAggregatorFactory("floatLast", "value", null)
            )
    );
  }

  /**
   * A SQL expression that returns a complex value, its Druid type, and a check of the decoded value.
   */
  private record ComplexCase(String expression, String type, Consumer<Object> check)
  {
    @Override
    public String toString()
    {
      return expression;
    }
  }

  /**
   * Every SQL aggregation of the loaded extensions that returns a complex value, and the union functions of sketches.
   */
  private static List<ComplexCase> aggregationCases()
  {
    return List.of(
        new ComplexCase(
            "DS_HLL(item)",
            "COMPLEX<HLLSketch>",
            value -> Assertions.assertEquals(NUM_ITEMS, estimate(value), 0.01)
        ),
        new ComplexCase(
            "DS_THETA(item, 1024)",
            "COMPLEX<thetaSketch>",
            value -> Assertions.assertEquals(
                NUM_ITEMS,
                Assertions.assertInstanceOf(SketchHolder.class, value).getEstimate()
            )
        ),
        new ComplexCase(
            "DS_QUANTILES_SKETCH(CAST(\"value\" AS DOUBLE))",
            "COMPLEX<quantilesDoublesSketch>",
            value -> {
              final DoublesSketch sketch = Assertions.assertInstanceOf(DoublesSketch.class, value);
              Assertions.assertEquals(NUM_ROWS, sketch.getN());
              Assertions.assertEquals(MIN_VALUE, sketch.getMinItem());
              Assertions.assertEquals(MAX_VALUE, sketch.getMaxItem());
            }
        ),
        new ComplexCase(
            "HLL_SKETCH_UNION(DS_HLL(item), DS_HLL(item))",
            "COMPLEX<HLLSketch>",
            value -> Assertions.assertEquals(NUM_ITEMS, estimate(value), 0.01)
        ),
        new ComplexCase(
            "THETA_SKETCH_UNION(DS_THETA(item, 1024), DS_THETA(item, 1024))",
            "COMPLEX<thetaSketch>",
            value -> Assertions.assertEquals(
                NUM_ITEMS,
                Assertions.assertInstanceOf(SketchHolder.class, value).getEstimate()
            )
        ),
        new ComplexCase(
            // Without the union, DS_TUPLE_DOUBLES returns an estimate rather than a sketch.
            "DS_TUPLE_DOUBLES_UNION("
            + "DS_TUPLE_DOUBLES(item, CAST(\"value\" AS DOUBLE), 1024), DS_TUPLE_DOUBLES(item, CAST(\"value\" AS DOUBLE), 1024))",
            "COMPLEX<arrayOfDoublesSketch>",
            value -> Assertions.assertEquals(
                NUM_ITEMS,
                Assertions.assertInstanceOf(ArrayOfDoublesSketch.class, value).getEstimate()
            )
        ),
        new ComplexCase(
            "BLOOM_FILTER(item, 100)",
            "COMPLEX<bloom>",
            value -> {
              final BloomKFilter filter = Assertions.assertInstanceOf(BloomKFilter.class, value);
              Assertions.assertTrue(filter.testString("toys"));
              Assertions.assertFalse(filter.testString("none"));
            }
        ),
        new ComplexCase(
            "TDIGEST_GENERATE_SKETCH(CAST(\"value\" AS DOUBLE), 100)",
            "COMPLEX<tDigestSketch>",
            value -> {
              final MergingDigest digest = Assertions.assertInstanceOf(MergingDigest.class, value);
              Assertions.assertEquals(NUM_ROWS, digest.size());
              Assertions.assertEquals(MIN_VALUE, digest.getMin());
              Assertions.assertEquals(MAX_VALUE, digest.getMax());
            }
        )
    );
  }

  /**
   * Complex columns of {@link #complexDataSource}, in the row with the item "toys" and the value 101.
   */
  private static List<ComplexCase> columnCases()
  {
    return List.of(
        new ComplexCase(
            "hyperUnique",
            "COMPLEX<hyperUnique>",
            value -> Assertions.assertEquals(
                1,
                Assertions.assertInstanceOf(HyperLogLogCollector.class, value).estimateCardinality(),
                0.01
            )
        ),
        new ComplexCase(
            "bitmap32",
            "COMPLEX<Bitmap32ExactCount>",
            value -> {
              final RoaringBitmap32Counter expected = new RoaringBitmap32Counter();
              expected.add(101);
              Assertions.assertEquals(
                  expected.toByteBuffer(),
                  Assertions.assertInstanceOf(RoaringBitmap32Counter.class, value).toByteBuffer()
              );
            }
        ),
        new ComplexCase(
            "bitmap64",
            "COMPLEX<Bitmap64ExactCount>",
            value -> {
              final RoaringBitmap64Counter expected = new RoaringBitmap64Counter();
              expected.add(101);
              Assertions.assertEquals(
                  expected.toByteBuffer(),
                  Assertions.assertInstanceOf(RoaringBitmap64Counter.class, value).toByteBuffer()
              );
            }
        ),
        new ComplexCase(
            "variance",
            "COMPLEX<variance>",
            value -> {
              final VarianceAggregatorCollector variance =
                  Assertions.assertInstanceOf(VarianceAggregatorCollector.class, value);
              Assertions.assertEquals(new VarianceAggregatorCollector().add(101), variance);
            }
        ),
        new ComplexCase(
            "approximateHistogram",
            "COMPLEX<approximateHistogram>",
            value -> {
              final ApproximateHistogram histogram = Assertions.assertInstanceOf(ApproximateHistogram.class, value);
              Assertions.assertEquals(1, histogram.count());
              Assertions.assertEquals(101, histogram.max());
            }
        ),
        new ComplexCase(
            "fixedBucketsHistogram",
            "COMPLEX<fixedBucketsHistogram>",
            value -> {
              final FixedBucketsHistogram histogram = Assertions.assertInstanceOf(FixedBucketsHistogram.class, value);
              Assertions.assertEquals(1, histogram.getCount());
              Assertions.assertEquals(101, histogram.getMax());
            }
        ),
        new ComplexCase(
            "hll",
            "COMPLEX<HLLSketch>",
            value -> Assertions.assertEquals(1, estimate(value), 0.01)
        ),
        new ComplexCase(
            "theta",
            "COMPLEX<thetaSketch>",
            value -> Assertions.assertEquals(
                1,
                Assertions.assertInstanceOf(SketchHolder.class, value).getEstimate()
            )
        ),
        new ComplexCase(
            "quantiles",
            "COMPLEX<quantilesDoublesSketch>",
            value -> {
              final DoublesSketch sketch = Assertions.assertInstanceOf(DoublesSketch.class, value);
              Assertions.assertEquals(1, sketch.getN());
              Assertions.assertEquals(101, sketch.getMaxItem());
            }
        ),
        new ComplexCase(
            "tuple",
            "COMPLEX<arrayOfDoublesSketch>",
            value -> {
              final ArrayOfDoublesSketch sketch = Assertions.assertInstanceOf(ArrayOfDoublesSketch.class, value);
              Assertions.assertEquals(1, sketch.getEstimate());
              Assertions.assertArrayEquals(new double[][]{{101}}, sketch.getValues());
            }
        ),
        new ComplexCase(
            "tDigest",
            "COMPLEX<tDigestSketch>",
            value -> {
              final MergingDigest digest = Assertions.assertInstanceOf(MergingDigest.class, value);
              Assertions.assertEquals(1, digest.size());
              Assertions.assertEquals(101, digest.getMax());
            }
        ),
        new ComplexCase(
            "kllDoubles",
            "COMPLEX<KllDoublesSketch>",
            value -> Assertions.assertEquals(
                101,
                Assertions.assertInstanceOf(KllDoublesSketch.class, value).getMaxItem()
            )
        ),
        new ComplexCase(
            "kllFloats",
            "COMPLEX<KllFloatsSketch>",
            value -> Assertions.assertEquals(
                101,
                Assertions.assertInstanceOf(KllFloatsSketch.class, value).getMaxItem()
            )
        ),
        pairCase("stringLast", "String", "toys"),
        pairCase("longLast", "Long", 101L),
        pairCase("doubleLast", "Double", 101.0),
        pairCase("floatLast", "Float", 101.0f)
    );
  }

  private static ComplexCase pairCase(final String column, final String valueType, final Object expected)
  {
    return new ComplexCase(
        column,
        "COMPLEX<serializablePairLong" + valueType + ">",
        value -> {
          final SerializablePair<?, ?> pair = Assertions.assertInstanceOf(SerializablePair.class, value);
          Assertions.assertEquals(DateTimes.of("2025-06-10").getMillis(), pair.lhs);
          Assertions.assertEquals(expected, pair.rhs);
        }
    );
  }

  private static Stream<Arguments> columnArguments()
  {
    return Stream.of("native", "msq-dart").flatMap(engine -> columnCases().stream().map(c -> Arguments.of(engine, c)));
  }

  private static Stream<Arguments> aggregationArguments()
  {
    // Dart workers cannot write bloom filters, whatever the result format.
    return Stream.of("native", "msq-dart")
                 .flatMap(engine -> aggregationCases().stream().map(c -> Arguments.of(engine, c)))
                 .filter(args -> !("msq-dart".equals(args.get()[0]) && args.get()[1].toString().startsWith("BLOOM_FILTER")));
  }

  @ParameterizedTest
  @MethodSource("aggregationArguments")
  public void testComplexAggregation(final String engine, final ComplexCase complexCase) throws Exception
  {
    final FramesTestUtil.Response response = query(
        "SELECT " + complexCase.expression + " AS c FROM %s",
        Map.of("engine", engine)
    );
    assertComplexValue(complexCase, response);
  }

  @ParameterizedTest
  @MethodSource("aggregationArguments")
  public void testGroupedComplexAggregation(final String engine, final ComplexCase complexCase) throws Exception
  {
    // All rows are in one group, so the values are the same as without grouping.
    final FramesTestUtil.Response response = query(
        "SELECT CHAR_LENGTH(item) * 0 AS g, " + complexCase.expression + " AS c FROM %s GROUP BY 1",
        Map.of("engine", engine)
    );
    Assertions.assertEquals(1, response.getRows().size());
    complexCase.check.accept(response.getRows().get(0).get(1));
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testBitmapExactCount(final String engine) throws Exception
  {
    // These functions build bitmaps, or merge stored ones, but SQL returns only the count.
    final Map<String, Object> context = Map.of("engine", engine);
    Assertions.assertEquals(
        List.of(List.of((long) NUM_ROWS, (long) NUM_ROWS)),
        query(
            // The addition keeps the cast, without which the functions reject the string column.
            "SELECT BITMAP32_EXACT_COUNT(CAST(\"value\" AS BIGINT) + 1), BITMAP64_EXACT_COUNT(CAST(\"value\" AS BIGINT) + 1)"
            + " FROM %s",
            context
        ).getRows()
    );
    Assertions.assertEquals(
        List.of(List.of((long) NUM_ROWS, (long) NUM_ROWS)),
        query(
            "SELECT BITMAP32_EXACT_COUNT(bitmap32), BITMAP64_EXACT_COUNT(bitmap64) FROM " + complexDataSource,
            context
        ).getRows()
    );
  }

  @ParameterizedTest
  @MethodSource("aggregationCases")
  public void testComplexAggregationFromResultLevelCache(final ComplexCase complexCase) throws Exception
  {
    final Map<String, Object> context = QueryContext.ofMap(
        QueryContextParameters.USE_RESULT_LEVEL_CACHE,
        true,
        QueryContextParameters.POPULATE_RESULT_LEVEL_CACHE,
        true
    );
    final String sql = "SELECT " + complexCase.expression + " AS c FROM %s";
    assertComplexValue(complexCase, query(sql, context));
    // The cache keeps results as JSON, so results of set operations come back from it as Base64 text.
    broker.latchableEmitter().flush();
    assertComplexValue(complexCase, query(sql, context));
    broker.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(DefaultQueryMetrics.QUERY_RESULT_CACHE_HIT).hasValueMatching(Matchers.hasToString("1"))
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testTupleSketchUnion(final String engine) throws Exception
  {
    final FramesTestUtil.Response response = query(
        "SELECT DS_TUPLE_DOUBLES_UNION(DS_TUPLE_DOUBLES(tuple, 1024), DS_TUPLE_DOUBLES(tuple, 1024)) FROM " + complexDataSource,
        Map.of("engine", engine)
    );
    final ArrayOfDoublesSketch sketch =
        Assertions.assertInstanceOf(ArrayOfDoublesSketch.class, response.getRows().get(0).get(0));
    Assertions.assertEquals(NUM_ITEMS, sketch.getEstimate());
    // Unions add the values of sketches, so a union of a sketch with itself doubles them.
    Assertions.assertEquals(
        2 * SUM_OF_VALUES,
        Arrays.stream(sketch.getValues()).mapToDouble(values -> values[0]).sum()
    );
  }

  @ParameterizedTest
  @MethodSource("columnArguments")
  public void testComplexColumn(final String engine, final ComplexCase complexCase) throws Exception
  {
    // With the native engine, data servers send these values to the Broker as Smile, and the writer restores them.
    final FramesTestUtil.Response response = query(
        "SELECT \"" + complexCase.expression + "\" AS c FROM " + complexDataSource + " WHERE item = 'toys'",
        Map.of("engine", engine)
    );
    assertComplexValue(complexCase, response);
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testJsonColumn(final String engine) throws Exception
  {
    final FramesTestUtil.Response response = query(
        "SELECT j FROM " + jsonDataSource + " ORDER BY __time",
        Map.of("engine", engine)
    );
    Assertions.assertEquals(
        List.of(ImmutableMap.of("name", "j", "type", "COMPLEX<json>", "sqlType", "OTHER")),
        response.getHeader().get("columns")
    );

    final List<Object> actual = new ArrayList<>();
    for (final List<Object> row : response.getRows()) {
      actual.add(jsonMapper.readTree(jsonMapper.writeValueAsBytes(StructuredData.unwrap(row.get(0)))));
    }
    final List<Object> expected = new ArrayList<>();
    for (final String json : JSON_VALUES) {
      expected.add(jsonMapper.readTree(json));
    }
    Assertions.assertEquals(expected, actual);
  }

  private static void assertComplexValue(final ComplexCase complexCase, final FramesTestUtil.Response response)
  {
    Assertions.assertEquals(
        List.of(ImmutableMap.of("name", "c", "type", complexCase.type, "sqlType", "OTHER")),
        response.getHeader().get("columns")
    );
    Assertions.assertEquals(1, response.getRows().size());
    complexCase.check.accept(response.getRows().get(0).get(0));
  }

  @Test
  public void testTaskEngineIsAnError() throws Exception
  {
    final BytesFullResponseHolder response = post("SELECT item FROM %s", Map.of("engine", "msq-task"));
    final String content = StringUtils.fromUtf8(response.getContent());
    Assertions.assertEquals(400, response.getStatus().code(), content);
    Assertions.assertEquals(
        "Unsupported engine[msq-task]",
        jsonMapper.readTree(content).get("errorMessage").asText()
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testTimestampsInRepeatedHour(final String engine) throws Exception
  {
    // Both instants are 01:30 in Los Angeles, on either side of the end of daylight saving time.
    // The filter allows two items, because Calcite would replace a column that has only one value with a constant.
    final long first = DateTimes.of("2024-11-03T08:30:00Z").getMillis();
    final long second = DateTimes.of("2024-11-03T09:30:00Z").getMillis();
    final String sql = "SELECT MILLIS_TO_TIMESTAMP(" + first + " + CHAR_LENGTH(item) - 4),"
                       + " MILLIS_TO_TIMESTAMP(" + second + " + CHAR_LENGTH(item) - 4) FROM %s WHERE item IN ('toys', 'none')";
    Assertions.assertEquals(
        List.of(List.of(first, second)),
        query(sql, Map.of("engine", engine, "sqlTimeZone", "America/Los_Angeles")).getRows()
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testJson(final String engine) throws Exception
  {
    final FramesTestUtil.Response response = query(
        "SELECT JSON_OBJECT('item' VALUE item) AS j FROM %s WHERE item = 'toys'",
        Map.of("engine", engine)
    );
    Assertions.assertEquals(
        List.of(List.of(StructuredData.wrap(Map.of("item", "toys")))),
        response.getRows()
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testTupleSketchEstimateIsAnError(final String engine) throws Exception
  {
    // DS_TUPLE_DOUBLES declares a sketch, but returns its estimate.
    final BytesFullResponseHolder response = post(
        "SELECT DS_TUPLE_DOUBLES(item, CAST(\"value\" AS DOUBLE), 1024) AS items FROM %s",
        Map.of("engine", engine)
    );
    assertUnsupported(response, "Column[items] of type[COMPLEX<arrayOfDoublesSketch>] has a value of class[java.lang.");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "THETA_SKETCH_ESTIMATE_WITH_ERROR_BOUNDS(DS_THETA(item, 1024), 2)",
      "DS_GET_QUANTILES(DS_QUANTILES_SKETCH(CAST(\"value\" AS DOUBLE)), 0.5, 0.9)",
      "DS_HISTOGRAM(DS_QUANTILES_SKETCH(CAST(\"value\" AS DOUBLE)), 100, 200)",
      "DS_CDF(DS_QUANTILES_SKETCH(CAST(\"value\" AS DOUBLE)), 100, 200)"
  })
  public void testFunctionWithMisleadingTypeIsAnError(final String expression) throws Exception
  {
    // Dart workers fail to write some of these results themselves, before they reach the result format.
    assertUnsupported(post("SELECT " + expression + " AS c FROM %s", Map.of("engine", "native")), "Column[c] ");
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testFinalizedSketchIsAnError(final String engine) throws Exception
  {
    final BytesFullResponseHolder response = post(
        "SELECT DS_HLL(item) AS items FROM %s",
        Map.of("engine", engine, "sqlFinalizeOuterSketches", true)
    );
    assertUnsupported(response, "Column[items] of type[COMPLEX<HLLSketch>] has a value of class[java.lang.");
  }

  @Test
  public void testUnfinalizedAggregationIsAnError() throws Exception
  {
    final BytesFullResponseHolder response = post(
        "SELECT APPROX_COUNT_DISTINCT_DS_HLL(item) AS items FROM %s",
        Map.of("engine", "msq-dart", "finalizeAggregations", false)
    );
    assertUnsupported(response, "Column[items] of type[LONG] has a value of class[");
  }

  private void assertUnsupported(final BytesFullResponseHolder response, final String expectedMessage)
      throws Exception
  {
    final String content = StringUtils.fromUtf8(response.getContent());
    Assertions.assertEquals(501, response.getStatus().code(), content);
    Assertions.assertEquals(MediaType.APPLICATION_JSON, response.getResponse().headers().get("Content-Type"));
    final String message = jsonMapper.readTree(content).get("errorMessage").asText();
    Assertions.assertTrue(message.startsWith(expectedMessage), message);
  }

  private static double estimate(final Object value)
  {
    return Assertions.assertInstanceOf(HllSketchHolder.class, value).getEstimate();
  }

  private FramesTestUtil.Response query(final String sql, final Map<String, Object> context) throws Exception
  {
    final BytesFullResponseHolder response = post(sql, context);
    Assertions.assertEquals(200, response.getStatus().code(), () -> StringUtils.fromUtf8(response.getContent()));
    Assertions.assertEquals(MediaType.APPLICATION_OCTET_STREAM, response.getResponse().headers().get("Content-Type"));
    return FramesTestUtil.decode(response.getContent(), jsonMapper);
  }

  /**
   * Queries through the Router, as a client would.
   */
  private BytesFullResponseHolder post(final String sql, final Map<String, Object> context) throws Exception
  {
    final Request request = new Request(HttpMethod.POST, URIs.toURL(routerEndpoint));
    request.setContent(
        MediaType.APPLICATION_JSON,
        jsonMapper.writeValueAsBytes(
            ImmutableMap.of(
                "query", StringUtils.format(sql, dataSource),
                "resultFormat", ResultFormat.FRAMES,
                "context", context
            )
        )
    );

    return httpClientRef.go(request, new BytesFullResponseHandler()).get();
  }
}
