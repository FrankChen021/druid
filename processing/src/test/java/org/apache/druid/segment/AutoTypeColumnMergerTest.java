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

package org.apache.druid.segment;

import org.apache.commons.io.FileUtils;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.data.FrontCodedIndexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexAdapter;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.nested.FieldTypeInfo;
import org.apache.druid.segment.nested.SortedValueDictionary;
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Supplier;

public class AutoTypeColumnMergerTest
{
  private static final DateTime START = DateTimes.of("2025-01-01");
  private static final AggregatorFactory[] AGGREGATORS = {new CountAggregatorFactory("count")};

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private final Random random = new Random(42);

  @BeforeAll
  public static void setUpClass()
  {
    BuiltInTypesModule.registerHandlersAndSerde();
  }

  /**
   * The values of an in-memory index are looked up in its dictionary on the heap.
   * This must write the same files as with the memory mapped dictionaries, which are used for persisted segments.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  public void testHeapDictionaryWritesSameFiles(boolean isV10, boolean isFrontCoded) throws IOException
  {
    final OnHeapMemorySegmentWriteOutMediumFactory mediumFactory = OnHeapMemorySegmentWriteOutMediumFactory.instance();
    final IndexMerger merger = isV10
                               ? new IndexMergerV10(TestHelper.JSON_MAPPER, TestHelper.getTestIndexIO(), mediumFactory)
                               : TestHelper.getTestIndexMergerV9(mediumFactory);
    final IndexSpec indexSpec =
        IndexSpec.builder()
                 .withStringDictionaryEncoding(
                     isFrontCoded
                     ? new StringEncodingStrategy.FrontCoded(4, FrontCodedIndexed.V1)
                     : new StringEncodingStrategy.Utf8()
                 )
                 .build();

    for (int numRows : new int[]{1, 3, 2000}) {
      try (IncrementalIndex index = makeIndex(numRows)) {
        final IndexableAdapter adapter = new IncrementalIndexAdapter(
            index.getInterval(),
            index,
            RoaringBitmapSerdeFactory.getInstance().getBitmapFactory()
        );
        assertSameFiles(
            merge(merger, indexSpec, withoutHeapDictionaries(adapter)),
            merge(merger, indexSpec, adapter)
        );
      }
    }
  }

  private File merge(IndexMerger merger, IndexSpec indexSpec, IndexableAdapter adapter) throws IOException
  {
    return merger.merge(
        Collections.singletonList(adapter),
        false,
        AGGREGATORS,
        temporaryFolder.newFolder(),
        null,
        indexSpec,
        IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
    );
  }

  private static void assertSameFiles(File expected, File actual) throws IOException
  {
    Assertions.assertArrayEquals(expected.list(), actual.list());
    for (String name : expected.list()) {
      Assertions.assertArrayEquals(
          FileUtils.readFileToByteArray(new File(expected, name)),
          FileUtils.readFileToByteArray(new File(actual, name)),
          name
      );
    }
  }

  private static IndexableAdapter withoutHeapDictionaries(IndexableAdapter adapter)
  {
    return (IndexableAdapter) Proxy.newProxyInstance(
        IndexableAdapter.class.getClassLoader(),
        new Class<?>[]{IndexableAdapter.class},
        (proxy, method, args) -> {
          final Object result;
          try {
            result = method.invoke(adapter, args);
          }
          catch (InvocationTargetException e) {
            throw e.getCause();
          }
          if (result instanceof IndexableAdapter.NestedColumnMergable mergable) {
            final SortedValueDictionary dictionary = mergable.getValueDictionary();
            Assertions.assertTrue(dictionary.isOnHeap());
            final TreeMap<String, FieldTypeInfo.MutableTypeSet> fields = new TreeMap<>();
            mergable.mergeFieldsInto(fields);
            return new IndexableAdapter.NestedColumnMergable(
                new SortedValueDictionary(
                    dictionary.getSortedStrings(),
                    dictionary.getSortedLongs(),
                    dictionary.getSortedDoubles(),
                    dictionary.getSortedArrays(),
                    () -> {}
                ),
                fields,
                mergable.isForceNestedType(),
                mergable.isConstant(),
                mergable.getConstantValue()
            );
          }
          return result;
        }
    );
  }

  private IncrementalIndex makeIndex(int numRows)
  {
    final Map<String, Supplier<Object>> suppliers = new TreeMap<>();
    suppliers.put("string", this::randomString);
    suppliers.put("long", this::randomLong);
    suppliers.put("double", this::randomDouble);
    suppliers.put("number", () -> random.nextBoolean() ? randomLong() : randomDouble());
    suppliers.put("mixed", () -> random.nextBoolean() ? randomString() : randomDouble());
    suppliers.put("castToLong", () -> random.nextBoolean() ? randomLong() : randomString());
    suppliers.put("strings", () -> randomArray(this::randomString));
    suppliers.put("longs", () -> randomArray(this::randomLong));
    suppliers.put("stringOrDoubles", () -> random.nextBoolean() ? randomString() : randomArray(this::randomDouble));
    suppliers.put("nulls", () -> null);
    suppliers.put("nested", () -> randomNestedValue(suppliers));

    final List<String> dimensions = List.copyOf(suppliers.keySet());
    final IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            IncrementalIndexSchema
                .builder()
                .withMinTimestamp(START.getMillis())
                .withDimensionsSpec(
                    new DimensionsSpec(
                        dimensions.stream()
                                  .map(name -> (DimensionSchema) new AutoTypeColumnSchema(
                                      name,
                                      "castToLong".equals(name) ? ColumnType.LONG : null,
                                      null
                                  ))
                                  .toList()
                    )
                )
                .withMetrics(AGGREGATORS)
                .withRollup(false)
                .withProjections(
                    List.of(
                        AggregateProjectionSpec
                            .builder("projection")
                            .groupingColumns(
                                AutoTypeColumnSchema.of("string"),
                                AutoTypeColumnSchema.of("long"),
                                AutoTypeColumnSchema.of("double"),
                                AutoTypeColumnSchema.of("strings"),
                                AutoTypeColumnSchema.of("nested")
                            )
                            .aggregators(new CountAggregatorFactory("projectionCount"))
                            .build()
                    )
                )
                .build()
        )
        .setMaxRowCount(numRows)
        .build();
    for (int i = 0; i < numRows; i++) {
      final Map<String, Object> event = new HashMap<>();
      suppliers.forEach((name, supplier) -> {
        // Some of the columns are missing.
        if (random.nextInt(10) > 0) {
          event.put(name, nullOr(supplier));
        }
      });
      index.add(new MapBasedInputRow(START.plusMinutes(random.nextInt(10)), dimensions, event));
    }
    return index;
  }

  private Object nullOr(Supplier<Object> supplier)
  {
    return random.nextInt(10) == 0 ? null : supplier.get();
  }

  private Object randomString()
  {
    return random.nextInt(5) == 0 ? "" : "value" + random.nextInt(random.nextBoolean() ? 10 : 100_000);
  }

  private Object randomLong()
  {
    return (long) random.nextInt(random.nextBoolean() ? 10 : 100_000) - 5;
  }

  private Object randomDouble()
  {
    return random.nextInt(random.nextBoolean() ? 10 : 100_000) / 4.0 - 1;
  }

  private Object randomArray(Supplier<Object> supplier)
  {
    final Object[] array = new Object[random.nextInt(4)];
    for (int i = 0; i < array.length; i++) {
      array[i] = nullOr(supplier);
    }
    return Arrays.asList(array);
  }

  private Object randomNestedValue(Map<String, Supplier<Object>> suppliers)
  {
    final Map<String, Object> value = new HashMap<>();
    suppliers.forEach((name, supplier) -> {
      if (random.nextInt(suppliers.size()) > 1) {
        value.put(name, nullOr(supplier));
      }
    });
    return value;
  }
}
