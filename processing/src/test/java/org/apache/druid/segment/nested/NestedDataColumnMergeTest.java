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

import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.IndexMerger;
import org.apache.druid.segment.IndexMergerV10;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.SimpleAscendingOffset;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Checks that merging segments doesn't change the fields of a JSON column.
 * If the raw JSON is not stored, a merge reads rows that {@link StructuredDataBuilder} rebuilt from their fields.
 */
@ParameterizedClass
@MethodSource("constructorFeeder")
public class NestedDataColumnMergeTest extends InitializedNullHandlingTest
{
  private static final String COLUMN = "json";

  @BeforeAll
  public static void setUpStatic()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  public static List<Object[]> constructorFeeder()
  {
    final IndexMerger v9 = TestHelper.getTestIndexMergerV9(OffHeapMemorySegmentWriteOutMediumFactory.instance());
    final IndexMerger v10 = new IndexMergerV10(
        TestHelper.JSON_MAPPER,
        TestHelper.getTestIndexIO(),
        OffHeapMemorySegmentWriteOutMediumFactory.instance()
    );
    return List.of(
        new Object[]{ObjectStorageEncoding.NONE, v9},
        new Object[]{ObjectStorageEncoding.NONE, v10},
        new Object[]{ObjectStorageEncoding.SMILE, v9},
        new Object[]{ObjectStorageEncoding.SMILE, v10}
    );
  }

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();
  @RegisterExtension
  public final CloserExtension closer = new CloserExtension();

  private final ObjectStorageEncoding encoding;
  private final IndexMerger indexMerger;

  private long nextTimestamp = 0;

  public NestedDataColumnMergeTest(ObjectStorageEncoding encoding, IndexMerger indexMerger)
  {
    this.encoding = encoding;
    this.indexMerger = indexMerger;
  }

  @Test
  public void testArrayWithObjectWithoutValues() throws IOException
  {
    assertSameFieldsAfterMerges(
        List.of(
            Map.of("a", List.of("x", Map.of()), "b", 1),
            Map.of("a", List.of("x", Collections.singletonMap("c", null)), "b", 2),
            Map.of("a", List.of("x", List.of(Map.of())), "b", 3),
            Map.of("a", List.of("y", "z"), "b", 4)
        ),
        List.of(
            Map.of("$.a[0]", "x", "$.b", 1L),
            Map.of("$.a[0]", "x", "$.b", 2L),
            Map.of("$.a[0]", "x", "$.b", 3L),
            Map.of("$.a", List.of("y", "z"), "$.b", 4L)
        )
    );
  }

  @Test
  public void testArrayWithSeveralObjectsWithoutValues() throws IOException
  {
    assertSameFieldsAfterMerges(
        List.of(
            Map.of("a", List.of("x", Map.of(), Map.of(), "y", Map.of())),
            Map.of("a", List.of(Map.of(), "x", Map.of(), "y")),
            Map.of("a", List.of(Map.of(), Map.of())),
            Map.of("a", List.of("y", "z"))
        ),
        List.of(
            Map.of("$.a[0]", "x", "$.a[3]", "y"),
            Map.of("$.a[1]", "x", "$.a[3]", "y"),
            Map.of(),
            Map.of("$.a", List.of("y", "z"))
        )
    );
  }

  @Test
  public void testRootAndNestedArrays() throws IOException
  {
    assertSameFieldsAfterMerges(
        List.of(
            List.of("x", Map.of()),
            List.of("y", "z"),
            List.of(List.of("x", Map.of()), "y"),
            List.of(List.of("y", "z"), Map.of())
        ),
        List.of(
            Map.of("$[0]", "x"),
            Map.of("$", List.of("y", "z")),
            Map.of("$[0][0]", "x", "$[1]", "y"),
            Map.of("$[0]", List.of("y", "z"))
        )
    );
  }

  /**
   * If a merge took the first array for ["x"], it would not fail here, because the other row has this value.
   */
  @Test
  public void testSameValuesInOtherArray() throws IOException
  {
    assertSameFieldsAfterMerges(
        List.of(
            Map.of("a", List.of("x", Map.of())),
            Map.of("a", List.of("x"))
        ),
        List.of(
            Map.of("$.a[0]", "x"),
            Map.of("$.a", List.of("x"))
        )
    );
  }

  @Test
  public void testSingleValuesInOtherRow() throws IOException
  {
    assertSameFieldsAfterMerges(
        List.of(
            Map.of("string", List.of("x", Map.of()), "long", List.of(1, Map.of()), "double", List.of(1.5, Map.of())),
            Map.of("string", "y", "long", 2, "double", 2.5)
        ),
        List.of(
            Map.of("$.string[0]", "x", "$.long[0]", 1L, "$.double[0]", 1.5),
            Map.of("$.string", "y", "$.long", 2L, "$.double", 2.5)
        )
    );
  }

  @Test
  public void testSeveralSegments() throws IOException
  {
    final QueryableIndex merged = merge(
        false,
        persist(false, List.of(Map.of("a", List.of("x", Map.of())))),
        persist(false, List.of(Map.of("a", List.of("y", "z"))))
    );
    Assertions.assertEquals(
        List.of(Map.of("$.a[0]", "x"), Map.of("$.a", List.of("y", "z"))),
        readFields(merged)
    );
  }

  @Test
  public void testRollup() throws IOException
  {
    final QueryableIndex persisted = persist(
        true,
        List.of(
            Map.of("a", List.of("x", Map.of())),
            Map.of("a", List.of("x"))
        )
    );
    final List<Map<String, Object>> fields = readFields(merge(true, persisted));
    Assertions.assertEquals(2, fields.size());
    Assertions.assertEquals(
        Set.of(Map.of("$.a[0]", "x"), Map.of("$.a", List.of("x"))),
        Set.copyOf(fields)
    );
  }

  /**
   * Checks the fields of a new segment, after merging it, and after merging the result again.
   *
   * @param expectedFields for each row, the path and value of each field that is not null
   */
  private void assertSameFieldsAfterMerges(List<Object> rows, List<Map<String, Object>> expectedFields) throws IOException
  {
    final QueryableIndex persisted = persist(false, rows);
    Assertions.assertEquals(expectedFields, readFields(persisted));

    final QueryableIndex merged = merge(false, persisted);
    Assertions.assertEquals(expectedFields, readFields(merged));
    Assertions.assertEquals(expectedFields, readFields(merge(false, merged)));
  }

  private QueryableIndex persist(boolean rollup, List<Object> rows) throws IOException
  {
    final AutoTypeColumnSchema schema = new AutoTypeColumnSchema(
        COLUMN,
        null,
        NestedCommonFormatColumnFormatSpec.builder().setObjectStorageEncoding(encoding).build()
    );
    final IncrementalIndex index = closer.closeLater(
        new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                IncrementalIndexSchema.builder()
                                      .withDimensionsSpec(new DimensionsSpec(List.of(schema)))
                                      .withRollup(rollup)
                                      .build()
            )
            .setMaxRowCount(1000)
            .build()
    );
    for (Object row : rows) {
      // equal timestamps allow rollup, different ones keep the rows in order
      final long timestamp = rollup ? 0 : nextTimestamp++;
      index.add(new MapBasedInputRow(timestamp, List.of(COLUMN), Map.of(COLUMN, row)));
    }
    return load(indexMerger.persist(index, temporaryFolder.newFolder(), IndexSpec.getDefault(), null));
  }

  private QueryableIndex merge(boolean rollup, QueryableIndex... segments) throws IOException
  {
    return load(
        indexMerger.mergeQueryableIndex(
            List.of(segments),
            rollup,
            new AggregatorFactory[0],
            temporaryFolder.newFolder(),
            IndexSpec.getDefault(),
            null,
            -1
        )
    );
  }

  private QueryableIndex load(File segment) throws IOException
  {
    return closer.closeLater(TestHelper.getTestIndexIO().loadIndex(segment));
  }

  /**
   * Returns, for each row, the path and value of each field that is not null.
   */
  private static List<Map<String, Object>> readFields(QueryableIndex segment)
  {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (NestedDataComplexColumn column = (NestedDataComplexColumn) segment.getColumnHolder(COLUMN).getColumn()) {
      final SimpleAscendingOffset offset = new SimpleAscendingOffset(segment.getNumRows());
      final Map<String, ColumnValueSelector<?>> selectors = new HashMap<>();
      for (List<NestedPathPart> path : column.getNestedFields()) {
        selectors.put(NestedPathFinder.toNormalizedJsonPath(path), column.makeColumnValueSelector(path, null, offset));
      }
      for (; offset.withinBounds(); offset.increment()) {
        final Map<String, Object> fields = new HashMap<>();
        selectors.forEach((path, selector) -> {
          final Object value = selector.getObject();
          if (value != null) {
            fields.put(path, value instanceof Object[] ? Arrays.asList((Object[]) value) : value);
          }
        });
        rows.add(fields);
      }
    }
    return rows;
  }
}
