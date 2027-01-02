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

package org.apache.druid.segment.nested;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupingEngine;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Reads array elements of a column with mixed types from a projection, which doesn't store these types.
 */
public class VariantColumnProjectionTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();
  @RegisterExtension
  public final CloserExtension closer = new CloserExtension();

  @BeforeAll
  public static void setUpStatic()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  @Test
  public void testArrayElements() throws IOException
  {
    // the projection sorts its rows, so the values are in the same order here
    final QueryableIndex index = makeSegment("x", 5, List.of("y", 8), List.of(6, 7));
    assertFirstElements(index, ColumnType.STRING, null, null, "y", "6");
    assertFirstElements(index, null, null, null, "y", "6");
    assertFirstElements(index, ColumnType.LONG, null, null, null, 6L);
  }

  /**
   * Checks {@code $[0]} with and without vectorization. The query fails if it can't use the projection.
   */
  private static void assertFirstElements(QueryableIndex index, @Nullable ColumnType type, Object... expected)
  {
    // without an expected type, the virtual column has strings
    final ColumnType outputType = type == null ? ColumnType.STRING : type;
    final GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource("test")
                    .setGranularity(Granularities.ALL)
                    .setInterval(Intervals.ETERNITY)
                    .setVirtualColumns(new NestedFieldVirtualColumn("json", "$[0]", "v0", type))
                    .addDimension(new DefaultDimensionSpec("v0", "d0", outputType))
                    .addAggregator(new CountAggregatorFactory("count"))
                    .setContext(QueryContext.ofMap(QueryContextParameters.FORCE_PROJECTIONS, true))
                    .build();
    final RowSignature signature = RowSignature.builder().add("v0", outputType).build();
    final List<List<Object>> expectedRows =
        Arrays.stream(expected).map(Collections::singletonList).collect(Collectors.toList());
    try (CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(
        GroupingEngine.makeCursorBuildSpec(query, null)
    )) {
      Assertions.assertEquals(
          expectedRows,
          FrameTestUtil.readRowsFromCursor(holder.asCursor(), signature).toList()
      );
      Assertions.assertTrue(holder.canVectorize());
      Assertions.assertEquals(
          expectedRows,
          FrameTestUtil.readRowsFromVectorCursor(holder.asVectorCursor(), signature).toList(),
          "vectorized"
      );
    }
  }

  /**
   * Makes a segment with these values, and with a projection that is grouped by them.
   */
  private QueryableIndex makeSegment(Object... values) throws IOException
  {
    final List<InputRow> rows = new ArrayList<>();
    for (Object value : values) {
      rows.add(new MapBasedInputRow(rows.size(), List.of("json"), Map.of("json", value)));
    }
    final AutoTypeColumnSchema column = AutoTypeColumnSchema.of("json");
    final AggregateProjectionSpec projection = AggregateProjectionSpec.builder("projection")
                                                                      .groupingColumns(column)
                                                                      .aggregators(new CountAggregatorFactory("count"))
                                                                      .build();
    return closer.closeLater(
        IndexBuilder.create()
                    .tmpDir(temporaryFolder.newFolder())
                    .schema(
                        IncrementalIndexSchema.builder()
                                              .withDimensionsSpec(new DimensionsSpec(List.of(column)))
                                              .withRollup(false)
                                              .withProjections(List.of(projection))
                                              .build()
                    )
                    .rows(rows)
                    .buildMMappedIndex()
    );
  }
}
