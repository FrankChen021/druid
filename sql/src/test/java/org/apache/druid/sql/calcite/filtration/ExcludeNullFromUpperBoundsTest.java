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

package org.apache.druid.sql.calcite.filtration;

import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.IsFalseDimFilter;
import org.apache.druid.query.filter.IsTrueDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.ordering.StringComparator;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

public class ExcludeNullFromUpperBoundsTest
{
  private static final RowSignature SIGNATURE =
      RowSignature.builder().add("string", ColumnType.STRING).add("long", ColumnType.LONG).build();

  private static final DimFilter LESS_THAN_B = bound("string", null, "b", StringComparators.LEXICOGRAPHIC);
  private static final DimFilter LESS_THAN_B_NOT_NULL = bound("string", "", "b", StringComparators.LEXICOGRAPHIC);
  private static final DimFilter OTHER = new SelectorDimFilter("long", "1", null);

  @Test
  public void testUnknownIsNoMatch()
  {
    assertFilter(LESS_THAN_B_NOT_NULL, LESS_THAN_B);
    assertFilter(new AndDimFilter(LESS_THAN_B_NOT_NULL, OTHER), new AndDimFilter(LESS_THAN_B, OTHER));
    assertFilter(new OrDimFilter(LESS_THAN_B_NOT_NULL, OTHER), new OrDimFilter(LESS_THAN_B, OTHER));
    assertFilter(new IsTrueDimFilter(LESS_THAN_B_NOT_NULL), new IsTrueDimFilter(LESS_THAN_B));
    // IS NOT TRUE
    assertFilter(
        new NotDimFilter(new IsTrueDimFilter(LESS_THAN_B_NOT_NULL)),
        new NotDimFilter(new IsTrueDimFilter(LESS_THAN_B))
    );
    assertFilter(
        new NotDimFilter(new NotDimFilter(LESS_THAN_B_NOT_NULL)),
        new NotDimFilter(new NotDimFilter(LESS_THAN_B))
    );
  }

  @Test
  public void testUnknownIsMatch()
  {
    assertUnchanged(new NotDimFilter(LESS_THAN_B));
    assertUnchanged(new NotDimFilter(new OrDimFilter(new AndDimFilter(LESS_THAN_B, OTHER), OTHER)));
    assertUnchanged(new IsFalseDimFilter(LESS_THAN_B));
    // IS NOT FALSE
    assertUnchanged(new NotDimFilter(new IsFalseDimFilter(LESS_THAN_B)));
    assertUnchanged(new OrDimFilter(LESS_THAN_B, new SelectorDimFilter("string", null, null)));
  }

  @Test
  public void testLowerBound()
  {
    assertUnchanged(bound("string", "a", "b", StringComparators.LEXICOGRAPHIC));
    assertUnchanged(bound("string", "a", null, StringComparators.LEXICOGRAPHIC));
  }

  @Test
  public void testNumbersAndStrings()
  {
    assertUnchanged(bound("long", null, "2", StringComparators.NUMERIC));
    assertUnchanged(bound("unknown", null, "2", StringComparators.NUMERIC));

    // Strings that are compared as numbers, like CAST(string AS BIGINT) < 2
    assertFilter(
        bound("string", "", "2", StringComparators.NUMERIC),
        bound("string", null, "2", StringComparators.NUMERIC)
    );
    assertFilter(
        bound("unknown", "", "b", StringComparators.LEXICOGRAPHIC),
        bound("unknown", null, "b", StringComparators.LEXICOGRAPHIC)
    );
    // Extraction functions return strings.
    assertFilter(
        new BoundDimFilter("long", "", "b", false, true, null, new UpperExtractionFn(null), null),
        new BoundDimFilter("long", null, "b", false, true, null, new UpperExtractionFn(null), null)
    );
  }

  private static DimFilter bound(
      final String column,
      @Nullable final String lower,
      @Nullable final String upper,
      final StringComparator ordering
  )
  {
    return new BoundDimFilter(column, lower, upper, false, upper != null, null, null, ordering);
  }

  private static void assertUnchanged(final DimFilter filter)
  {
    assertFilter(filter, filter);
  }

  private static void assertFilter(final DimFilter expected, final DimFilter filter)
  {
    Assertions.assertEquals(
        expected,
        ExcludeNullFromUpperBounds.create(SIGNATURE).apply(Filtration.create(filter)).getDimFilter()
    );
  }
}
