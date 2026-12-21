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

import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.segment.NestedDataColumnSchema;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.indexing.MoreResources;
import org.apache.druid.testing.embedded.msq.EmbeddedMSQApis;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Ingests complex values with {@code TABLE(REMOTE(...))} from a datasource of the same cluster.
 * Sketches built by aggregations are tested on both source engines.
 * Stored and nested complex columns are tested with {@code msq-dart}, since the native engine rejects them.
 */
public class RemoteComplexTypesTest extends QueryTestBase
{
  private static final String MSQ_DART = "msq-dart";
  private static final List<String> COMPLEX_COLUMNS =
      Arrays.stream(ComplexMetrics.aggregators()).map(aggregator -> aggregator.getName()).toList();

  private EmbeddedMSQApis msqApis;
  private String complexDataSource;
  private String jsonDataSource;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    historical.addProperty("druid.msq.dart.worker.heapFraction", "0.5")
              .addProperty("druid.msq.dart.worker.concurrentQueries", "1");
    broker.addProperty("druid.msq.dart.controller.heapFraction", "0.5")
          .addProperty("druid.query.default.context.maxConcurrentStages", "1");
    return super.createCluster()
                .addCommonProperty("druid.msq.dart.enabled", "true")
                .addExtensions(ComplexMetrics.extensions());
  }

  @Override
  protected void beforeAll()
  {
    msqApis = new EmbeddedMSQApis(cluster, overlord);
    complexDataSource = ingest(
        MoreResources.Task.BASIC_INDEX.get().dimensions("item").metricAggregates(ComplexMetrics.aggregators())
    );
    jsonDataSource = ingest(
        TaskBuilder.ofTypeIndex()
                   .isoTimestampColumn("time")
                   .jsonInputFormat()
                   .inlineInputSourceWithData(
                       """
                       {"time": "2025-06-01T00:00:00Z", "j": {"user": {"name": "a", "tags": ["x", "y"]}, "score": 1.5}}
                       {"time": "2025-06-01T01:00:00Z", "j": {"items": [{"id": 1}, {"id": null}], "big": 9007199254740993}}
                       {"time": "2025-06-01T02:00:00Z", "j": null}
                       """
                   )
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

  /**
   * Runs an ingestion into {@link #dataSource}, where {@code %s} is the remote table.
   */
  private void ingestRemote(final String engine, final String source, final String select, final Map<String, Object> context)
  {
    final String remote = StringUtils.format(
        "TABLE(REMOTE(endpoint => '%s', dataSource => '%s', engine => '%s', transferFormat => 'frames'))",
        getServerUrl(router),
        source,
        engine
    );
    final SqlTaskStatus status = msqApis.submitTaskSql(
        context,
        "INSERT INTO %s " + select + " PARTITIONED BY DAY",
        dataSource,
        remote
    );
    cluster.callApi().waitForTaskToSucceed(status.getTaskId(), overlord.latchableEmitter());
    cluster.callApi().waitForAllSegmentsToBeQueryable(dataSource, coordinator, 100_000L);
  }

  private String columnTypes(final String name)
  {
    return cluster.runSql(
        "SELECT COLUMN_NAME, DATA_TYPE, JDBC_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = '%s' ORDER BY 1",
        name
    );
  }

  @Test
  public void testCopiesStoredComplexColumns()
  {
    final String engine = MSQ_DART;
    ingestRemote(engine, complexDataSource, "SELECT * FROM %s", Map.of());
    Assertions.assertEquals(columnTypes(complexDataSource), columnTypes(dataSource));

    assertSameComplexValues();
  }

  /**
   * With the native engine, stored complex columns reach the source Broker without their types,
   * so the frames result format rejects them, and the ingestion fails with that error.
   */
  @Test
  public void testNativeEngineRejectsStoredComplexColumns()
  {
    final SqlTaskStatus status = msqApis.submitTaskSql(
        Map.of(),
        "INSERT INTO %s SELECT * FROM TABLE(REMOTE(endpoint => '%s', dataSource => '%s', transferFormat => 'frames'))"
        + " PARTITIONED BY DAY",
        dataSource,
        getServerUrl(router),
        complexDataSource
    );
    final TaskStatus taskStatus = cluster.callApi().waitForTaskToFinish(status.getTaskId(), overlord.latchableEmitter());
    Assertions.assertTrue(taskStatus.isFailure());
    Assertions.assertTrue(
        taskStatus.getErrorMsg().contains("reaches the Broker without its type"),
        taskStatus.getErrorMsg()
    );
  }

  @Test
  public void testCopiesDeclaredComplexColumnsInTimeRanges()
  {
    final String engine = MSQ_DART;
    final String columns = Arrays.stream(ComplexMetrics.aggregators())
                                 .map(aggregator -> StringUtils.format(
                                     "\"%s\" TYPE('%s')",
                                     aggregator.getName(),
                                     aggregator.getIntermediateType().asTypeString()
                                 ))
                                 .collect(Collectors.joining(", "));
    final SqlTaskStatus status = msqApis.submitTaskSql(
        Map.of("maxNumTasks", 3),
        """
        INSERT INTO %s
        SELECT *
        FROM TABLE(REMOTE(
          endpoint => '%s',
          dataSource => '%s',
          engine => '%s',
          splitDuration => 'P2D',
          transferFormat => 'frames'
        ))
          EXTEND (__time BIGINT, item VARCHAR, %s)
        PARTITIONED BY DAY""",
        dataSource,
        getServerUrl(router),
        complexDataSource,
        engine,
        columns
    );
    cluster.callApi().waitForTaskToSucceed(status.getTaskId(), overlord.latchableEmitter());
    cluster.callApi().waitForAllSegmentsToBeQueryable(dataSource, coordinator, 100_000L);
    assertSameComplexValues();
  }

  private void assertSameComplexValues()
  {
    // One column at a time, so that a failure names the column.
    for (final String column : COMPLEX_COLUMNS) {
      final String sql = "SELECT __time, item, \"" + column + "\" FROM %s ORDER BY __time";
      final String expected = cluster.runSql(sql, complexDataSource);
      Assertions.assertEquals(10, expected.lines().count(), column);
      Assertions.assertEquals(expected, cluster.runSql(sql, dataSource), column);
    }
  }

  @Test
  public void testCopiesNestedColumn()
  {
    final String engine = MSQ_DART;
    ingestRemote(engine, jsonDataSource, "SELECT __time, j FROM %s", Map.of());
    Assertions.assertEquals(columnTypes(jsonDataSource), columnTypes(dataSource));
    final String sql = """
        SELECT __time, TO_JSON_STRING(j), JSON_VALUE(j, '$.user.name'), JSON_VALUE(j, '$.big' RETURNING BIGINT)
        FROM %s
        ORDER BY __time""";
    Assertions.assertEquals(cluster.runSql(sql, jsonDataSource), cluster.runSql(sql, dataSource));
  }

  @Test
  public void testIngestsPathsOfNestedColumn()
  {
    final String engine = MSQ_DART;
    ingestRemote(
        engine,
        jsonDataSource,
        """
        SELECT
          __time,
          JSON_VALUE(j, '$.user.name') AS name,
          JSON_QUERY(j, '$.user') AS u,
          JSON_OBJECT(KEY 'big' VALUE JSON_VALUE(j, '$.big' RETURNING BIGINT)) AS o
        FROM %s""",
        Map.of()
    );
    Assertions.assertEquals(
        cluster.runSql(
            """
            SELECT
              JSON_VALUE(j, '$.user.name'),
              TO_JSON_STRING(JSON_QUERY(j, '$.user')),
              JSON_VALUE(j, '$.big' RETURNING BIGINT)
            FROM %s
            ORDER BY __time""",
            jsonDataSource
        ),
        cluster.runSql(
            "SELECT name, TO_JSON_STRING(u), JSON_VALUE(o, '$.big' RETURNING BIGINT) FROM %s ORDER BY __time",
            dataSource
        )
    );
  }

  /**
   * Source engine, aggregation that builds a sketch, and an aggregation of the sketch or of its source column.
   */
  public static Stream<Arguments> sketchAggregations()
  {
    final String[][] cases = {
        {"DS_HLL(hll)", "APPROX_COUNT_DISTINCT_DS_HLL(%s)", "hll"},
        {"DS_THETA(theta, 1024)", "APPROX_COUNT_DISTINCT_DS_THETA(%s)", "theta"},
        {"THETA_SKETCH_UNION(DS_THETA(theta, 1024), DS_THETA(item, 1024))", "APPROX_COUNT_DISTINCT_DS_THETA(%s)", "theta"},
        {"DS_QUANTILES_SKETCH(quantiles)", "APPROX_QUANTILE_DS(%s, 0.5)", "quantiles"},
        {"TDIGEST_GENERATE_SKETCH(\"tDigest\", 100)", "TDIGEST_QUANTILE(%s, 0.5)", "\"tDigest\""}
    };
    return Stream.of("native", "msq-dart").flatMap(
        engine -> Arrays.stream(cases).map(c -> Arguments.of(engine, c[0], c[1], c[2]))
    );
  }

  @ParameterizedTest
  @MethodSource("sketchAggregations")
  public void testIngestsSketchesBuiltOnSource(
      final String engine,
      final String aggregation,
      final String estimate,
      final String sourceColumn
  )
  {
    ingestRemote(
        engine,
        complexDataSource,
        "SELECT TIME_FLOOR(__time, 'P1Y') AS __time, " + aggregation + " AS sketch FROM %s GROUP BY 1",
        Map.of("finalizeAggregations", false)
    );
    Assertions.assertEquals(
        cluster.runSql("SELECT " + StringUtils.format(estimate, sourceColumn) + " FROM %s", complexDataSource),
        cluster.runSql("SELECT " + StringUtils.format(estimate, "sketch") + " FROM %s", dataSource)
    );
  }

  @Test
  public void testFunctionsOfSketchesThatRunOnTarget()
  {
    final String engine = MSQ_DART;
    // The SQL API returns an estimate instead of a DS_TUPLE_DOUBLES sketch, so the source returns the stored columns.
    // The target then builds both sketches.
    final String select = """
        SELECT
          TIME_FLOOR(__time, 'P1Y') AS __time,
          DS_QUANTILE_SUMMARY(DS_QUANTILES_SKETCH(quantiles)) AS summary,
          DS_TUPLE_DOUBLES(tuple) AS tuple
        FROM %s
        GROUP BY 1""";
    ingestRemote(engine, complexDataSource, select, Map.of("finalizeAggregations", false));
    Assertions.assertEquals(
        cluster.runSql(
            """
            SELECT
              DS_QUANTILE_SUMMARY(DS_QUANTILES_SKETCH(quantiles)),
              DS_TUPLE_DOUBLES_METRICS_SUM_ESTIMATE(DS_TUPLE_DOUBLES(tuple))
            FROM %s""",
            complexDataSource
        ),
        cluster.runSql(
            "SELECT summary, DS_TUPLE_DOUBLES_METRICS_SUM_ESTIMATE(DS_TUPLE_DOUBLES(tuple)) FROM %s GROUP BY 1",
            dataSource
        )
    );
  }
}
