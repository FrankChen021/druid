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

import com.google.common.base.Function;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.IsFalseDimFilter;
import org.apache.druid.query.filter.IsTrueDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.ValueType;

import java.util.List;

/**
 * Keeps null out of the matches of {@link BoundDimFilter}, for conditions like {@code x < 'b'}.
 * <p>
 * SQL doesn't return rows for which a condition is unknown,
 * but a bound filter on strings that has no lower bound matches null.
 * So this adds the empty string as the lower bound: all strings are at or above it, only null isn't.
 * <p>
 * Below a {@link NotDimFilter} it's the other way round: there, the filter has to match null, so that NOT excludes it.
 */
public class ExcludeNullFromUpperBounds implements Function<Filtration, Filtration>
{
  private final RowSignature rowSignature;

  private ExcludeNullFromUpperBounds(final RowSignature rowSignature)
  {
    this.rowSignature = rowSignature;
  }

  public static ExcludeNullFromUpperBounds create(final RowSignature rowSignature)
  {
    return new ExcludeNullFromUpperBounds(rowSignature);
  }

  @Override
  public Filtration apply(final Filtration filtration)
  {
    if (filtration.getDimFilter() == null) {
      return filtration;
    }
    return Filtration.create(process(filtration.getDimFilter(), false), filtration.getIntervals());
  }

  /**
   * @param includeUnknown whether the filter has to match when the condition is unknown,
   *                       which depends on the filters around it in the same way as in {@link ValueMatcher#matches}
   */
  private DimFilter process(final DimFilter filter, final boolean includeUnknown)
  {
    if (filter instanceof AndDimFilter and) {
      return new AndDimFilter(and.getFields().stream().map(field -> process(field, includeUnknown)).toList());
    } else if (filter instanceof OrDimFilter or) {
      final List<DimFilter> fields = or.getFields();
      return new OrDimFilter(
          fields.stream().map(field -> isOrNull(field, fields) ? field : process(field, includeUnknown)).toList()
      );
    } else if (filter instanceof NotDimFilter not) {
      return new NotDimFilter(process(not.getField(), !includeUnknown));
    } else if (filter instanceof IsTrueDimFilter isTrue) {
      return new IsTrueDimFilter(process(isTrue.getField(), false));
    } else if (filter instanceof IsFalseDimFilter isFalse) {
      return new IsFalseDimFilter(process(isFalse.getField(), true));
    } else if (filter instanceof BoundDimFilter bound
               && !includeUnknown
               && !bound.hasLowerBound()
               && comparesStrings(bound)) {
      return new BoundDimFilter(
          bound.getDimension(),
          "",
          bound.getUpper(),
          false,
          bound.isUpperStrict(),
          null,
          bound.getExtractionFn(),
          bound.getOrdering(),
          bound.getFilterTuning()
      );
    } else {
      return filter;
    }
  }

  /**
   * Whether the query asks for null too, as in {@code x < 'b' OR x IS NULL}. Then the filter is right as it is.
   */
  private static boolean isOrNull(final DimFilter field, final List<DimFilter> disjunction)
  {
    return field instanceof BoundDimFilter bound
           && !bound.hasLowerBound()
           && disjunction.contains(new SelectorDimFilter(bound.getDimension(), null, bound.getExtractionFn()));
  }

  /**
   * Bound filters on numbers don't match null, so they need no lower bound.
   * If the type of the column isn't known, the ordering tells how the values are compared.
   */
  private boolean comparesStrings(final BoundDimFilter bound)
  {
    return bound.getExtractionFn() != null
           || rowSignature.getColumnType(bound.getDimension())
                          .map(type -> type.is(ValueType.STRING))
                          .orElse(StringComparators.LEXICOGRAPHIC.equals(bound.getOrdering()));
  }
}
