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

package org.apache.druid.query.union;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.DefaultQueryRunnerFactoryConglomerate;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.QuerySegmentWalker;
import org.apache.druid.query.QueryToolChest;
import org.apache.druid.query.QueryToolChestTestHelper;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryQueryToolChest;
import org.apache.druid.query.scan.ScanQueryQueryToolChestTest;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;

public class UnionQueryQueryToolChestTest
{
  final UnionQueryLogic queryLogic;
  private ScanQueryQueryToolChest scanToolChest;

  public UnionQueryQueryToolChestTest()
  {
    queryLogic = new UnionQueryLogic();
    scanToolChest = ScanQueryQueryToolChestTest.makeTestScanQueryToolChest();
    DefaultQueryRunnerFactoryConglomerate conglomerate = new DefaultQueryRunnerFactoryConglomerate(
        Collections.emptyMap(),
        ImmutableMap.<Class<? extends Query>, QueryToolChest>builder()
            .put(ScanQuery.class, scanToolChest)
            .build(),
        Map.of(UnionQuery.class, queryLogic)
    );
    queryLogic.initialize(conglomerate);
  }

  @Test
  public void testResultArraySignatureWithTimestampResultField()
  {
    RowSignature sig = RowSignature.builder()
        .add("a", ColumnType.STRING)
        .add("b", ColumnType.STRING)
        .build();

    TestScanQuery scan1 = new TestScanQuery("foo", sig)
        .appendRow("a", "a")
        .appendRow("a", "b");
    TestScanQuery scan2 = new TestScanQuery("bar", sig)
        .appendRow("x", "x")
        .appendRow("x", "y");

    List<Query<?>> queries = ImmutableList.of(
        scan1.query,
        scan2.query
    );

    UnionQuery query = new UnionQuery(queries);


    Assertions.assertEquals(
        sig,
        query.getResultRowSignature()
    );
  }

  static class TestScanQuery
  {
    final ScanQuery query;
    final List<Object[]> results = new ArrayList<>();

    public TestScanQuery(String sourceName, RowSignature signature)
    {
      this.query = Druids.newScanQueryBuilder()
          .dataSource(sourceName)
          .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Intervals.of("2000/3000"))))
          .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
          .columns(signature.getColumnNames())
          .columnTypes(signature.getColumnTypes())
          .build();
    }

    public TestScanQuery appendRow(Object... row)
    {
      results.add(row);
      return this;
    }

    public Sequence<ScanResultValue> makeResultSequence()
    {
      ScanResultValue result = new ScanResultValue(
          QueryRunnerTestHelper.SEGMENT_ID.toString(),
          query.getColumns(),
          convertResultsToListOfLists()
      );
      return Sequences.of(result);
    }

    private List<List<Object>> convertResultsToListOfLists()
    {
      List<List<Object>> resultsRows = new ArrayList<>();
      for (Object[] objects : results) {
        resultsRows.add(Arrays.asList(objects));
      }
      return resultsRows;
    }

    private boolean matchQuery(ScanQuery query)
    {
      return this.query.equals(query);
    }

    public Sequence<Object[]> makeResultsAsArrays()
    {
      ScanQueryQueryToolChest scanToolChest = ScanQueryQueryToolChestTest.makeTestScanQueryToolChest();
      return scanToolChest.resultsAsArrays(query, makeResultSequence());
    }
  }

  @Test
  void testQueryRunner()
  {
    RowSignature sig = RowSignature.builder()
        .add("a", ColumnType.STRING)
        .add("b", ColumnType.STRING)
        .build();

    TestScanQuery scan1 = new TestScanQuery("foo", sig)
        .appendRow("a", "a")
        .appendRow("a", "b");
    TestScanQuery scan2 = new TestScanQuery("bar", sig)
        .appendRow("x", "x")
        .appendRow("x", "y");

    UnionQuery query = new UnionQuery(
        ImmutableList.of(
            scan1.query,
            scan2.query
        )
    );

    QuerySegmentWalker walker = Mockito.mock(QuerySegmentWalker.class);
    Mockito.when(walker.getQueryRunnerForIntervals(argThat(scan1::matchQuery), any()))
        .thenReturn((q, ctx) -> (Sequence) scan1.makeResultSequence());
    Mockito.when(walker.getQueryRunnerForIntervals(argThat(scan2::matchQuery), any()))
        .thenReturn((q, ctx) -> (Sequence) scan2.makeResultSequence());

    QueryRunner<Object> unionRunner = queryLogic.entryPoint(query, walker);
    Sequence results = unionRunner.run(QueryPlus.wrap(query), null);

    QueryToolChestTestHelper.assertArrayResultsEquals(
        Sequences.concat(
            scan1.makeResultsAsArrays(),
            scan2.makeResultsAsArrays()
        ).toList(),
        results
    );
  }

  /**
   * The queries return different columns, and one of them is a union itself.
   */
  @Test
  void testQueryRunnerWithColumns()
  {
    final TestScanQuery scan1 = new TestScanQuery(
        "foo",
        RowSignature.builder()
                    .add("a", ColumnType.STRING)
                    .add("b", ColumnType.LONG)
                    .add("c", ColumnType.STRING)
                    .build()
    ).appendRow("a1", 1L, "c1").appendRow("a2", 2L, "c2");
    final TestScanQuery scan2 = new TestScanQuery(
        "bar",
        RowSignature.builder().add("x", ColumnType.STRING).add("y", ColumnType.DOUBLE).build()
    ).appendRow("x1", 0.5);

    final UnionQuery nestedUnion = new UnionQuery(
        List.of(scan1.query, scan2.query),
        List.of(List.of("b", "a", "c"), List.of("y", "x", "x")),
        RowSignature.builder()
                    .add("u0", ColumnType.DOUBLE)
                    .add("u1", ColumnType.STRING)
                    .add("u2", ColumnType.STRING)
                    .build()
    );
    final RowSignature signature = RowSignature.builder()
                                               .add("v0", ColumnType.STRING)
                                               .add("v1", ColumnType.DOUBLE)
                                               .build();
    final UnionQuery query = new UnionQuery(
        List.of(scan2.query, nestedUnion),
        List.of(List.of("x", "y"), List.of("u2", "u0")),
        signature
    );
    Assertions.assertEquals(signature, query.getResultRowSignature());

    final QuerySegmentWalker walker = Mockito.mock(QuerySegmentWalker.class);
    Mockito.when(walker.getQueryRunnerForIntervals(argThat(scan1::matchQuery), any()))
           .thenReturn((q, ctx) -> (Sequence) scan1.makeResultSequence());
    Mockito.when(walker.getQueryRunnerForIntervals(argThat(scan2::matchQuery), any()))
           .thenReturn((q, ctx) -> (Sequence) scan2.makeResultSequence());

    final Sequence results = queryLogic.entryPoint(query, walker).run(QueryPlus.wrap(query), null);

    QueryToolChestTestHelper.assertArrayResultsEquals(
        List.of(
            new Object[]{"x1", 0.5},
            new Object[]{"c1", 1L},
            new Object[]{"c2", 2L},
            new Object[]{"x1", 0.5}
        ),
        results
    );
  }

  /**
   * A query only starts after all rows of the previous one were read, and each query has its own response context.
   */
  @Test
  void testQueriesRunOneAfterAnother()
  {
    final RowSignature signature = RowSignature.builder().add("a", ColumnType.STRING).build();
    final TestScanQuery scan1 = new TestScanQuery("foo", signature).appendRow("a1");
    final TestScanQuery scan2 = new TestScanQuery("bar", signature).appendRow("a2");
    final UnionQuery query = new UnionQuery(List.of(scan1.query, scan2.query));

    final List<String> events = new ArrayList<>();
    final List<ResponseContext> responseContexts = new ArrayList<>();
    final QuerySegmentWalker walker = Mockito.mock(QuerySegmentWalker.class);
    for (final TestScanQuery scan : List.of(scan1, scan2)) {
      Mockito.when(walker.getQueryRunnerForIntervals(argThat(scan::matchQuery), any()))
             .thenReturn((queryPlus, responseContext) -> {
               events.add("start " + scan.query.getDataSource());
               responseContexts.add(responseContext);
               return (Sequence) scan.makeResultSequence().withBaggage(() -> events.add("end " + scan.query.getDataSource()));
             });
    }

    final ResponseContext responseContext = ResponseContext.createEmpty();
    final Sequence<Object> results = queryLogic.entryPoint(query, walker).run(QueryPlus.wrap(query), responseContext);
    Assertions.assertEquals(List.of(), events);

    final List<Object> rows = results.toList();
    Assertions.assertEquals(2, rows.size());
    Assertions.assertArrayEquals(new Object[]{"a1"}, (Object[]) rows.get(0));
    Assertions.assertArrayEquals(new Object[]{"a2"}, (Object[]) rows.get(1));
    Assertions.assertEquals(List.of("start foo", "end foo", "start bar", "end bar"), events);

    Assertions.assertEquals(2, responseContexts.size());
    Assertions.assertNotSame(responseContexts.get(0), responseContexts.get(1));
    Assertions.assertFalse(responseContexts.contains(responseContext));
  }

  @Test
  void testColumnsAreKept() throws JsonProcessingException
  {
    final ScanQuery scan = new TestScanQuery("foo", RowSignature.builder().add("a", ColumnType.STRING).build()).query;
    final List<List<String>> columns = List.of(List.of("a"), List.of("a"));
    final RowSignature signature = RowSignature.builder().add("u0", ColumnType.STRING).build();
    final UnionQuery query = new UnionQuery(List.of(scan, scan), columns, signature);

    final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();
    for (final Query<?> copy : List.of(
        jsonMapper.readValue(jsonMapper.writeValueAsString(query), Query.class),
        query.withOverriddenContext(Map.of("key", "value")),
        query.withDataSources(List.of(new TableDataSource("bar"), new TableDataSource("bar"))),
        query.withQueries(List.of(scan, scan))
    )) {
      final UnionQuery union = Assertions.assertInstanceOf(UnionQuery.class, copy);
      Assertions.assertEquals(columns, union.getColumns());
      Assertions.assertEquals(signature, union.getSignature());
    }

    final JsonNode jsonWithoutColumns = jsonMapper.valueToTree(new UnionQuery(List.of(scan, scan)));
    Assertions.assertFalse(jsonWithoutColumns.has("columns"));
    Assertions.assertFalse(jsonWithoutColumns.has("signature"));
  }

  @Test
  void testInvalidColumns()
  {
    final ScanQuery scan = new TestScanQuery("foo", RowSignature.builder().add("a", ColumnType.STRING).build()).query;
    final List<Query<?>> queries = List.of(scan, scan);
    final RowSignature signature = RowSignature.builder().add("u0", ColumnType.STRING).build();

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new UnionQuery(queries, null, signature)
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new UnionQuery(queries, List.of(List.of("a")), signature)
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new UnionQuery(queries, List.of(List.of("a"), List.of("a", "a")), signature)
    );
  }
}
