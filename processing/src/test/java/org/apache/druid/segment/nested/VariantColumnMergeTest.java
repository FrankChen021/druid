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

import com.google.common.collect.Collections2;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Checks the type of a merged {@code auto} column with values of several types.
 * It must not depend on the order of the segments.
 */
public class VariantColumnMergeTest extends InitializedNullHandlingTest
{
  private static final String COLUMN = "x";

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @BeforeAll
  public static void setUpStatic()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  @Test
  public void testStringsAndNumbers() throws IOException
  {
    assertMergedType(
        ColumnType.STRING,
        List.of(
            List.of(5, "x", "y"),
            List.of(6, 1.5, "z")
        )
    );
  }

  /**
   * Empty arrays have no type, so only the strings and numbers tell the type of the elements.
   */
  @Test
  public void testStringsAndNumbersWithEmptyArrays() throws IOException
  {
    assertMergedType(
        ColumnType.STRING_ARRAY,
        List.of(
            List.of(5, "x", List.of()),
            List.of(5, "x", "y"),
            List.of(6, 1.5, "z")
        )
    );
  }

  @Test
  public void testStringsAndNumbersWithArraysOfNulls() throws IOException
  {
    assertMergedType(
        ColumnType.STRING_ARRAY,
        List.of(
            List.of(5, "x", Collections.singletonList(null)),
            List.of(5, "x", "y")
        )
    );
  }

  @Test
  public void testLongsAndDoublesWithEmptyArrays() throws IOException
  {
    assertMergedType(
        ColumnType.DOUBLE_ARRAY,
        List.of(
            List.of(5, 1.5, List.of()),
            List.of(5, 1.5, 2.5)
        )
    );
  }

  /**
   * Merges the segments in each possible order.
   *
   * @param segments values of the column in each segment, all segments must have the same number of rows
   */
  private void assertMergedType(ColumnType expectedType, List<List<Object>> segments) throws IOException
  {
    for (List<List<Object>> orderedSegments : Collections2.permutations(segments)) {
      final List<InputRow> rows = new ArrayList<>();
      for (List<Object> segment : orderedSegments) {
        for (Object value : segment) {
          rows.add(new MapBasedInputRow(rows.size(), List.of(COLUMN), Collections.singletonMap(COLUMN, value)));
        }
      }
      final IndexBuilder builder = IndexBuilder
          .create()
          .tmpDir(temporaryFolder.newFolder())
          .schema(
              IncrementalIndexSchema.builder()
                                    .withDimensionsSpec(new DimensionsSpec(List.of(AutoTypeColumnSchema.of(COLUMN))))
                                    .withRollup(false)
                                    .build()
          )
          .intermediaryPersistSize(segments.get(0).size())
          .rows(rows);
      try (QueryableIndex merged = builder.buildMMappedMergedIndex()) {
        Assertions.assertEquals(
            expectedType,
            merged.getColumnCapabilities(COLUMN).toColumnType(),
            orderedSegments.toString()
        );
      }
    }
  }
}
