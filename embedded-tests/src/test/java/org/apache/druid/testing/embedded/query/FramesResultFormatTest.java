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
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchHolder;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.segment.nested.StructuredData;
import org.apache.druid.sql.http.FramesTestUtil;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.ws.rs.core.MediaType;
import java.util.List;
import java.util.Map;

/**
 * Tests that values from data servers reach SQL clients intact in {@link ResultFormat#FRAMES}.
 */
public class FramesResultFormatTest extends QueryTestBase
{
  private String dataSource;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    historical.addProperty("druid.msq.dart.worker.heapFraction", "0.5")
              .addProperty("druid.msq.dart.worker.concurrentQueries", "1");
    broker.addProperty("druid.msq.dart.controller.heapFraction", "0.5")
          .addProperty("druid.query.default.context.maxConcurrentStages", "1");
    return super.createCluster()
                .addCommonProperty("druid.msq.dart.enabled", "true")
                .addExtension(HllSketchModule.class);
  }

  @Override
  protected void beforeAll()
  {
    jsonMapper = overlord.bindings().jsonMapper();
    dataSource = ingestBasicData();
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testSketchAggregation(final String engine) throws Exception
  {
    final double numItems = Double.parseDouble(
        cluster.runSql("SELECT COUNT(*) FROM (SELECT item FROM %s GROUP BY item)", dataSource)
    );
    Assertions.assertTrue(numItems > 1);

    final FramesTestUtil.Response response = query(
        "SELECT DS_HLL(item) AS items FROM %s",
        Map.of("engine", engine)
    );
    Assertions.assertEquals(
        List.of(ImmutableMap.of("name", "items", "type", "COMPLEX<HLLSketch>", "sqlType", "OTHER")),
        response.getHeader().get("columns")
    );
    Assertions.assertEquals(1, response.getRows().size());
    Assertions.assertEquals(numItems, estimate(response.getRows().get(0).get(0)), 0.01);
  }

  @ParameterizedTest
  @ValueSource(strings = {"native", "msq-dart"})
  public void testGroupedSketchAggregation(final String engine) throws Exception
  {
    final FramesTestUtil.Response response = query(
        "SELECT item, DS_HLL(item) AS items FROM %s GROUP BY item",
        Map.of("engine", engine)
    );
    Assertions.assertTrue(response.getRows().size() > 1);
    for (final List<Object> row : response.getRows()) {
      Assertions.assertEquals(1, estimate(row.get(1)), 0.01, () -> "item = " + row.get(0));
    }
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

  @Test
  public void testFinalizedSketchIsAnError() throws Exception
  {
    final BytesFullResponseHolder response = post(
        "SELECT DS_HLL(item) AS items FROM %s",
        Map.of("engine", "native", "sqlFinalizeOuterSketches", true)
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
