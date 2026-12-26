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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.vector.ReadableVectorMatch;
import org.apache.druid.query.filter.vector.SingleValueStringVectorValueMatcher;
import org.apache.druid.query.filter.vector.VectorMatch;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesQueryEngine;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionDictionarySelector;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.virtual.ListFilteredVirtualColumn;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Tests filters on a field of a JSON column, and the ids that they are based on.
 * These ids are local to the field, so 0 is only the id of null if the field has nulls.
 * If the field has several types, two ids can have the same name, for example the ones of the string '5' and the number 5.
 */
public class NestedFieldDictionaryEncodedColumnTest extends InitializedNullHandlingTest
{
  private static final TimeseriesQueryEngine ENGINE = new TimeseriesQueryEngine();
  private static final VirtualColumn FIELD = new NestedFieldVirtualColumn("json", "$.x", "v0", ColumnType.STRING);
  private static final DimensionSpec FIELD_SPEC = DefaultDimensionSpec.of("v0");
  private static final List<String> MATCH_VALUES = Arrays.asList("a", "b", "z", "5", "5.0", "05", null);

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();
  @RegisterExtension
  public final CloserExtension closer = new CloserExtension();

  @BeforeAll
  public static void setUpStatic()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  /**
   * The values of a field, one per row.
   * Each list is tested with and without a null.
   */
  public static List<List<Object>> fields()
  {
    final List<List<Object>> fields = new ArrayList<>();
    for (List<Object> values : List.<List<Object>>of(
        List.of("a", "b", "c"),
        List.of(4L, 5L, 6L),
        List.of(4.5, 5.0, 6.5),
        List.of("a", 5L),
        List.of("a", 5L, "5"),
        List.of("a", 5.0, "5.0"),
        List.of("5", 5L, 5.0, "5.0")
    )) {
      fields.add(values);
      final List<Object> valuesAndNull = new ArrayList<>(values);
      valuesAndNull.add(null);
      fields.add(valuesAndNull);
    }
    return fields;
  }

  @ParameterizedTest
  @MethodSource("fields")
  public void testFilteredAggregator(List<Object> values) throws IOException
  {
    final QueryableIndex index = makeSegment(values);
    for (String matchValue : MATCH_VALUES) {
      final DimFilter selector = new SelectorDimFilter("v0", matchValue, null);
      assertCount(countEqual(values, matchValue), index, selector);
      assertCount(countNotEqual(values, matchValue), index, NotDimFilter.of(selector));

      if (matchValue != null) {
        final DimFilter equality = new EqualityFilter("v0", ColumnType.STRING, matchValue, null);
        assertCount(countEqual(values, matchValue), index, equality);
        assertCount(countNotEqual(values, matchValue), index, NotDimFilter.of(equality));
      }
    }
  }

  /**
   * In older segment formats, vectorized queries compare ids as well.
   * These formats can't be written anymore, so this test makes the matcher itself.
   */
  @ParameterizedTest
  @MethodSource("fields")
  public void testVectorizedMatcherOnIds(List<Object> values) throws IOException
  {
    try (CursorHolder holder = makeCursorHolder(values)) {
      final VectorCursor cursor = holder.asVectorCursor();
      final SingleValueStringVectorValueMatcher matcherFactory = new SingleValueStringVectorValueMatcher(
          cursor.getColumnSelectorFactory().makeSingleValueDimensionSelector(FIELD_SPEC)
      );
      final ReadableVectorMatch allRows = VectorMatch.allTrue(cursor.getCurrentVectorSize());
      for (String matchValue : MATCH_VALUES) {
        Assertions.assertEquals(
            countEqual(values, matchValue),
            matcherFactory.makeMatcher(matchValue).match(allRows, false).getSelectionSize(),
            matchValue
        );
        // a NOT filter takes the rows that neither match nor are unknown
        Assertions.assertEquals(
            countNotEqual(values, matchValue),
            values.size() - matcherFactory.makeMatcher(matchValue).match(allRows, true).getSelectionSize(),
            matchValue
        );
      }
    }
  }

  /**
   * An allow list is turned into a list of ids, if the selector can look them up.
   */
  @Test
  public void testAllowList() throws IOException
  {
    final QueryableIndex index = makeSegment(Arrays.asList("a", 5L, "5", null));
    final VirtualColumns virtualColumns = VirtualColumns.create(
        FIELD,
        new ListFilteredVirtualColumn("v1", FIELD_SPEC, ImmutableSet.of("5"), true)
    );
    final DimFilter filter = new EqualityFilter("v1", ColumnType.STRING, "5", null);
    Assertions.assertEquals(2, runQuery(index, virtualColumns, filter, QueryContexts.Vectorize.FALSE));
  }

  @ParameterizedTest
  @MethodSource("fields")
  public void testIdLookup(List<Object> values) throws IOException
  {
    try (CursorHolder holder = makeCursorHolder(values)) {
      assertIdLookup(values, makeSelector(holder));
      assertIdLookup(values, makeVectorSelector(holder));
    }
  }

  /**
   * Arrays have no name that could be looked up.
   */
  @Test
  public void testIdLookupOfArrays() throws IOException
  {
    try (CursorHolder holder = makeCursorHolder(List.of(List.of("a"), List.of("b")))) {
      Assertions.assertNull(makeSelector(holder).idLookup());
      Assertions.assertNull(makeVectorSelector(holder).idLookup());
    }
  }

  private static DimensionDictionarySelector makeSelector(CursorHolder holder)
  {
    return holder.asCursor().getColumnSelectorFactory().makeDimensionSelector(FIELD_SPEC);
  }

  private static DimensionDictionarySelector makeVectorSelector(CursorHolder holder)
  {
    return holder.asVectorCursor().getColumnSelectorFactory().makeSingleValueDimensionSelector(FIELD_SPEC);
  }

  /**
   * An id can only be looked up if it is the only one with its name.
   */
  private static void assertIdLookup(List<Object> values, DimensionDictionarySelector selector)
  {
    final IdLookup idLookup = selector.idLookup();
    if (values.stream().filter(Objects::nonNull).map(Object::getClass).distinct().count() > 1) {
      Assertions.assertNull(idLookup);
      return;
    }

    Assertions.assertNotNull(idLookup);
    for (int id = 0; id < selector.getValueCardinality(); id++) {
      Assertions.assertEquals(id, idLookup.lookupId(selector.lookupName(id)));
    }
    for (String name : MATCH_VALUES) {
      Assertions.assertEquals(countEqual(values, name) > 0, idLookup.lookupId(name) >= 0, name);
    }
  }

  private static void assertCount(long expected, QueryableIndex index, DimFilter filter)
  {
    for (QueryContexts.Vectorize vectorize : List.of(QueryContexts.Vectorize.FALSE, QueryContexts.Vectorize.FORCE)) {
      Assertions.assertEquals(
          expected,
          runQuery(index, VirtualColumns.create(FIELD), filter, vectorize),
          () -> StringUtils.format("filter[%s] vectorize[%s]", filter, vectorize)
      );
    }
  }

  private static long countEqual(List<Object> values, @Nullable String name)
  {
    return values.stream().filter(value -> Objects.equals(value == null ? null : value.toString(), name)).count();
  }

  /**
   * As in SQL, a null is not different from a value, but unknown.
   */
  private static long countNotEqual(List<Object> values, @Nullable String name)
  {
    return values.stream().filter(value -> value != null && !value.toString().equals(name)).count();
  }

  /**
   * Counts the matching rows with a filtered aggregator.
   * Unlike the filter of a query, it can't use the indexes of the column.
   */
  private static long runQuery(
      QueryableIndex index,
      VirtualColumns virtualColumns,
      DimFilter filter,
      QueryContexts.Vectorize vectorize
  )
  {
    final TimeseriesQuery query =
        Druids.newTimeseriesQueryBuilder()
              .dataSource("test")
              .intervals(List.of(Intervals.ETERNITY))
              .virtualColumns(virtualColumns)
              .aggregators(new FilteredAggregatorFactory(new CountAggregatorFactory("count"), filter))
              .context(QueryContext.ofMap(QueryContextParameters.VECTORIZE, vectorize))
              .build();
    return Iterables.getOnlyElement(ENGINE.process(query, new QueryableIndexCursorFactory(index), null, null).toList())
                    .getValue()
                    .getLongMetric("count");
  }

  private CursorHolder makeCursorHolder(List<Object> values) throws IOException
  {
    final CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                                     .setVirtualColumns(VirtualColumns.create(FIELD))
                                                     .build();
    return new QueryableIndexCursorFactory(makeSegment(values)).makeCursorHolder(buildSpec);
  }

  /**
   * Makes a segment with the values as field x.
   * The string '5' is always in the dictionary of the column, because another field has it.
   */
  private QueryableIndex makeSegment(List<Object> values) throws IOException
  {
    final List<InputRow> rows = new ArrayList<>();
    for (Object value : values) {
      final Map<String, Object> json = new HashMap<>();
      json.put("x", value);
      json.put("y", "5");
      rows.add(new MapBasedInputRow(rows.size(), List.of("json"), Map.of("json", json)));
    }
    return closer.closeLater(
        IndexBuilder.create()
                    .tmpDir(temporaryFolder.newFolder())
                    .schema(
                        IncrementalIndexSchema
                            .builder()
                            .withDimensionsSpec(new DimensionsSpec(List.of(AutoTypeColumnSchema.of("json"))))
                            .withRollup(false)
                            .build()
                    )
                    .rows(rows)
                    .buildMMappedIndex()
    );
  }
}
