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
 * Tests GROUP BY with a limit on arrays, if several segments contain the same arrays.
 */
@ParameterizedClass
@MethodSource("constructorFeeder")
public class ArrayGroupByWithLimitTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension tempFolder = TemporaryFolderExtension.testCaseScoped();

  private final AggregationTestHelper helper;

  public ArrayGroupByWithLimitTest(final GroupByQueryConfig config)
  {
    this.helper = AggregationTestHelper.createGroupByQueryAggregationTestHelper(ImmutableList.of(), config, tempFolder);
  }

  public static List<GroupByQueryConfig> constructorFeeder()
  {
    return GroupByQueryRunnerTest.testConfigs();
  }

  @Test
  public void testStringArrays()
  {
    testOrderByDescAndLimit(
        ColumnType.STRING_ARRAY,
        new Object[]{"x"},
        new Object[]{"b"},
        new Object[]{"a", null},
        new Object[]{}
    );
  }

  @Test
  public void testLongArrays()
  {
    testOrderByDescAndLimit(
        ColumnType.LONG_ARRAY,
        new Object[]{10L},
        new Object[]{3L},
        new Object[]{2L, null},
        new Object[]{}
    );
  }

  @Test
  public void testDoubleArrays()
  {
    testOrderByDescAndLimit(
        ColumnType.DOUBLE_ARRAY,
        new Object[]{10.5},
        new Object[]{3.5},
        new Object[]{2.5, null},
        new Object[]{}
    );
  }

  /**
   * Expects the first three arrays. The second one is in two rows of each segment.
   */
  private void testOrderByDescAndLimit(
      final ColumnType type,
      final Object[] first,
      final Object[] second,
      final Object[] third,
      final Object[] fourth
  )
  {
    final List<Object[]> rows = ImmutableList.of(
        new Object[]{second},
        new Object[]{fourth},
        new Object[]{first},
        new Object[]{null},
        new Object[]{third},
        new Object[]{second}
    );
    final GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource("test_datasource")
                    .setGranularity(Granularities.ALL)
                    .setInterval(Intervals.ETERNITY)
                    .setDimensions(new DefaultDimensionSpec("a", "a", type))
                    .setAggregatorSpecs(new CountAggregatorFactory("c"))
                    .setLimitSpec(
                        new DefaultLimitSpec(
                            ImmutableList.of(
                                new OrderByColumnSpec("a", OrderByColumnSpec.Direction.DESCENDING, StringComparators.NATURAL)
                            ),
                            3
                        )
                    )
                    .build();

    final Object[][] results = helper.runQueryOnSegmentsObjs(makeSegments(type, rows), query)
                                     .toList()
                                     .stream()
                                     .map(ResultRow::getArray)
                                     .toArray(Object[][]::new);

    for (final Object[] row : results) {
      // Arrays of numbers become lists if they were spilled to disk.
      if (row[0] instanceof List) {
        row[0] = DimensionHandlerUtils.convertToArray(row[0], type.getElementType());
      }
    }
    Assertions.assertArrayEquals(
        new Object[][]{
            {first, 3L},
            {second, 6L},
            {third, 3L}
        },
        results
    );
  }

  /**
   * Returns three segments with the same rows: in memory, in a columnar frame, and in a row-based frame.
   */
  private static List<Segment> makeSegments(final ColumnType type, final List<Object[]> rows)
  {
    final Segment segment = new RowBasedSegment<>(
        Sequences.simple(rows),
        columnName -> row -> "a".equals(columnName) ? row[0] : null,
        RowSignature.builder().add("a", type).build()
    );
    final CursorFactory cursorFactory = segment.as(CursorFactory.class);
    return ImmutableList.of(
        segment,
        FrameTestUtil.cursorFactoryToFrameSegment(cursorFactory, FrameType.latestColumnar()),
        FrameTestUtil.cursorFactoryToFrameSegment(cursorFactory, FrameType.latestRowBased())
    );
  }
}
