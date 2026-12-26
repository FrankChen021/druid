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

package org.apache.druid.query.groupby;

import com.google.common.collect.ImmutableList;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.aggregation.AggregationTestHelper;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.orderby.DefaultLimitSpec;
import org.apache.druid.query.groupby.orderby.OrderByColumnSpec;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.RowBasedSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;

/**
 * Tests GROUP BY on a column of the type {@code ARRAY<FLOAT>}.
 *
 * Tables don't have such columns. But the results of other queries do, which are read from memory or from frames.
 */
@ParameterizedClass
@MethodSource("constructorFeeder")
public class FloatArrayGroupByQueryTest extends InitializedNullHandlingTest
{
  private static final RowSignature SIGNATURE = RowSignature.builder().add("a", ColumnType.FLOAT_ARRAY).build();

  /**
   * Compared as text, [10.5] would come before [2.5].
   */
  private static final List<Object[]> ROWS = ImmutableList.of(
      new Object[]{new Object[]{10.5f}},
      new Object[]{new Object[]{0.1f, null}},
      new Object[]{null},
      new Object[]{new Object[]{}},
      new Object[]{new Object[]{2.5f}},
      new Object[]{new Object[]{null, 0.5f}},
      new Object[]{new Object[]{2.5f}},
      new Object[]{null}
  );

  @RegisterExtension
  public final TemporaryFolderExtension tempFolder = TemporaryFolderExtension.testCaseScoped();

  private final AggregationTestHelper helper;

  public FloatArrayGroupByQueryTest(final GroupByQueryConfig config)
  {
    this.helper = AggregationTestHelper.createGroupByQueryAggregationTestHelper(ImmutableList.of(), config, tempFolder);
  }

  public static List<GroupByQueryConfig> constructorFeeder()
  {
    return GroupByQueryRunnerTest.testConfigs();
  }

  @Test
  public void testGroupBy()
  {
    assertResults(
        new Object[][]{
            {null, 6L},
            {new Object[]{}, 3L},
            {new Object[]{null, 0.5f}, 3L},
            {new Object[]{0.1f, null}, 3L},
            {new Object[]{2.5f}, 6L},
            {new Object[]{10.5f}, 3L}
        },
        makeQuery().build()
    );
  }

  @Test
  public void testNestedGroupBy()
  {
    assertResults(
        new Object[][]{
            {null, 6L},
            {new Object[]{}, 3L},
            {new Object[]{null, 0.5f}, 3L},
            {new Object[]{0.1f, null}, 3L},
            {new Object[]{2.5f}, 6L},
            {new Object[]{10.5f}, 3L}
        },
        makeQuery()
            .setDataSource(makeQuery().build())
            .setAggregatorSpecs(new LongSumAggregatorFactory("c", "c"))
            .build()
    );
  }

  /**
   * The limit is higher than the number of rows, because equal arrays of different segments have different hash codes.
   * So each of them counts for the limit, and a lower limit could drop other groups.
   */
  @Test
  public void testOrderByDescAndLimit()
  {
    assertResults(
        new Object[][]{
            {new Object[]{10.5f}, 3L},
            {new Object[]{2.5f}, 6L},
            {new Object[]{0.1f, null}, 3L},
            {new Object[]{null, 0.5f}, 3L},
            {new Object[]{}, 3L},
            {null, 6L}
        },
        makeQuery()
            .setLimitSpec(
                new DefaultLimitSpec(
                    ImmutableList.of(
                        new OrderByColumnSpec("a", OrderByColumnSpec.Direction.DESCENDING, StringComparators.NUMERIC)
                    ),
                    100
                )
            )
            .build()
    );
  }

  private static GroupByQuery.Builder makeQuery()
  {
    return GroupByQuery.builder()
                       .setDataSource("test_datasource")
                       .setGranularity(Granularities.ALL)
                       .setInterval(Intervals.ETERNITY)
                       .setDimensions(new DefaultDimensionSpec("a", "a", ColumnType.FLOAT_ARRAY))
                       .setAggregatorSpecs(new CountAggregatorFactory("c"));
  }

  /**
   * Returns three segments with the same rows: in memory, in a columnar frame, and in a row-based frame.
   */
  private static List<Segment> makeSegments()
  {
    final Segment rows = new RowBasedSegment<>(
        Sequences.simple(ROWS),
        columnName -> {
          final int columnNumber = SIGNATURE.indexOf(columnName);
          return row -> columnNumber < 0 ? null : row[columnNumber];
        },
        SIGNATURE
    );
    final CursorFactory cursorFactory = rows.as(CursorFactory.class);
    return ImmutableList.of(
        rows,
        FrameTestUtil.cursorFactoryToFrameSegment(cursorFactory, FrameType.latestColumnar()),
        FrameTestUtil.cursorFactoryToFrameSegment(cursorFactory, FrameType.latestRowBased())
    );
  }

  private void assertResults(final Object[][] expectedResults, final GroupByQuery query)
  {
    final Object[][] results = helper.runQueryOnSegmentsObjs(makeSegments(), query)
                                     .toList()
                                     .stream()
                                     .map(ResultRow::getArray)
                                     .toArray(Object[][]::new);

    for (final Object[] row : results) {
      // Arrays of numbers become lists if they were spilled to disk.
      if (row[0] instanceof List) {
        row[0] = DimensionHandlerUtils.convertToArray(row[0], ColumnType.FLOAT);
      }
    }

    // This also checks that the elements are still of the type Float.
    Assertions.assertArrayEquals(expectedResults, results);
  }
}
