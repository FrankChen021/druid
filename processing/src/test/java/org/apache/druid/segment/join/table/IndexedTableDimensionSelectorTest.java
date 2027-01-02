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

package org.apache.druid.segment.join.table;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.extraction.ExtractionFn;
import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.DruidPredicateMatch;
import org.apache.druid.query.filter.StringPredicateDruidPredicateFactory;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.PossiblyNullDimensionSelector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class IndexedTableDimensionSelectorTest
{
  /**
   * Current row of a left-hand row without a match.
   */
  private static final int NO_MATCH = -1;

  private final InlineDataSource dataSource = InlineDataSource.fromIterable(
      ImmutableList.of(
          new Object[]{ImmutableList.of("a", "b")},
          new Object[]{new Object[]{"b", null}},
          new Object[]{"c"},
          new Object[]{ImmutableList.of()},
          new Object[]{null}
      ),
      RowSignature.builder().add("str", ColumnType.STRING).build()
  );

  private final Closer closer = Closer.create();
  private int currentRow = NO_MATCH;
  private boolean isNull = false;

  @AfterEach
  public void tearDown() throws IOException
  {
    closer.close();
  }

  @Test
  public void test_makeValueMatcher_value()
  {
    final DimensionSelector selector = makeSelector(null);

    Assertions.assertEquals(ImmutableList.of(0), findRows(selector.makeValueMatcher("a"), false));
    Assertions.assertEquals(ImmutableList.of(0, 1), findRows(selector.makeValueMatcher("b"), false));
    Assertions.assertEquals(ImmutableList.of(2), findRows(selector.makeValueMatcher("c"), false));
    Assertions.assertEquals(ImmutableList.of(NO_MATCH, 1, 3, 4), findRows(selector.makeValueMatcher((String) null), false));

    // The list isn't a value.
    Assertions.assertEquals(ImmutableList.of(), findRows(selector.makeValueMatcher("[a, b]"), false));
  }

  @Test
  public void test_makeValueMatcher_valueIncludingUnknown()
  {
    final DimensionSelector selector = makeSelector(null);

    Assertions.assertEquals(ImmutableList.of(NO_MATCH, 0, 1, 3, 4), findRows(selector.makeValueMatcher("a"), true));
  }

  @Test
  public void test_makeValueMatcher_predicate()
  {
    final StringPredicateDruidPredicateFactory greaterThanA = StringPredicateDruidPredicateFactory.of(
        value -> value == null ? DruidPredicateMatch.UNKNOWN : DruidPredicateMatch.of(value.compareTo("a") > 0)
    );

    Assertions.assertEquals(
        ImmutableList.of(0, 1, 2),
        findRows(makeSelector(null).makeValueMatcher(greaterThanA), false)
    );
  }

  @Test
  public void test_makeValueMatcher_extractionFn()
  {
    final DimensionSelector selector = makeSelector(new UpperExtractionFn(null));

    Assertions.assertEquals(ImmutableList.of(0, 1), findRows(selector.makeValueMatcher("B"), false));
    Assertions.assertEquals(ImmutableList.of(), findRows(selector.makeValueMatcher("b"), false));
  }

  @Test
  public void test_makeValueMatcher_belowRightOrFullJoin()
  {
    // In rows without a match on the left-hand side, a right or full join replaces the columns of earlier joins by null.
    final DimensionSelector selector = new PossiblyNullDimensionSelector(makeSelector(null), () -> isNull);
    final StringPredicateDruidPredicateFactory equalToB = StringPredicateDruidPredicateFactory.equalTo("b");
    final StringPredicateDruidPredicateFactory equalToNull = StringPredicateDruidPredicateFactory.equalTo(null);

    isNull = false;
    Assertions.assertEquals(ImmutableList.of(0, 1), findRows(selector.makeValueMatcher("b"), false));
    Assertions.assertEquals(ImmutableList.of(0, 1), findRows(selector.makeValueMatcher(equalToB), false));

    isNull = true;
    final List<Integer> allRows = ImmutableList.of(NO_MATCH, 0, 1, 2, 3, 4);
    Assertions.assertEquals(ImmutableList.of(), findRows(selector.makeValueMatcher("b"), false));
    Assertions.assertEquals(ImmutableList.of(), findRows(selector.makeValueMatcher(equalToB), false));
    Assertions.assertEquals(allRows, findRows(selector.makeValueMatcher("b"), true));
    Assertions.assertEquals(allRows, findRows(selector.makeValueMatcher(equalToB), true));
    Assertions.assertEquals(allRows, findRows(selector.makeValueMatcher((String) null), false));
    Assertions.assertEquals(allRows, findRows(selector.makeValueMatcher(equalToNull), false));
  }

  private DimensionSelector makeSelector(@Nullable final ExtractionFn extractionFn)
  {
    return new IndexedTableDimensionSelector(
        new RowBasedIndexedTable<>(
            dataSource.getRowsAsList(),
            dataSource.rowAdapter(),
            dataSource.getRowSignature(),
            ImmutableSet.of(),
            "0"
        ),
        () -> currentRow,
        0,
        extractionFn,
        closer
    );
  }

  private List<Integer> findRows(final ValueMatcher matcher, final boolean includeUnknown)
  {
    final List<Integer> rows = new ArrayList<>();

    for (currentRow = NO_MATCH; currentRow < dataSource.getRowsAsList().size(); currentRow++) {
      if (matcher.matches(includeUnknown)) {
        rows.add(currentRow);
      }
    }

    return rows;
  }
}
