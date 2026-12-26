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

import org.apache.druid.math.expr.ExprEval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

public class NestedFieldsWriterTest
{
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7})
  public void testSameValuesAsStructuredDataProcessor(int seed) throws IOException
  {
    final Random random = new Random(seed);
    final RandomNestedData nestedData = new RandomNestedData(random, 5);
    final List<Object> rows = new ArrayList<>();
    final Set<String> allPaths = new TreeSet<>();
    for (int i = 0; i < 500; i++) {
      final Object row = nestedData.makeValue(3);
      rows.add(row);
      allPaths.addAll(findValues(row, null).keySet());
    }
    Assertions.assertTrue(allPaths.size() > 200, () -> "Too few paths: " + allPaths);

    // In a merge, all of them are fields.
    testValues(rows, allPaths);
    // The others must not be written, and must not hide paths that are below them.
    final Set<String> somePaths = new TreeSet<>(allPaths);
    somePaths.removeIf(path -> random.nextInt(3) == 0);
    testValues(rows, somePaths);
    testValues(rows, Set.of());
  }

  private static void testValues(List<Object> rows, Set<String> fields) throws IOException
  {
    final Map<String, List<String>> expected = new TreeMap<>();
    fields.forEach(field -> expected.put(field, new ArrayList<>()));
    for (int i = 0; i < rows.size(); i++) {
      final int row = i;
      findValues(rows.get(row), fields).forEach((path, value) -> expected.get(path).add(row + ": " + toString(value)));
    }

    final NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers = makeWriters(fields);
    addRows(rows, new NestedFieldsWriter(writers.navigableKeySet(), writers));
    Assertions.assertEquals(expected, getValues(writers));

    for (int maxParts : new int[]{1, 2, 3, 7, Integer.MAX_VALUE}) {
      final NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> splitWriters = makeWriters(fields);
      final List<NestedFieldsWriter> parts = NestedFieldsWriter.split(splitWriters, maxParts);
      Assertions.assertEquals(Math.min(maxParts, fields.size()), parts.size());
      int numValues = 0;
      for (NestedFieldsWriter part : parts) {
        addRows(rows, part);
        // Every field has at least one value, so no part does nothing.
        final int newNumValues = getValues(splitWriters).values().stream().mapToInt(List::size).sum();
        Assertions.assertTrue(newNumValues > numValues);
        numValues = newNumValues;
      }
      Assertions.assertEquals(expected, getValues(splitWriters), () -> "parts: " + maxParts);
    }
  }

  private static NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> makeWriters(Set<String> fields)
  {
    final NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers = new TreeMap<>();
    fields.forEach(field -> writers.put(field, new RecordingWriter(field)));
    return writers;
  }

  private static void addRows(List<Object> rows, NestedFieldsWriter fieldsWriter) throws IOException
  {
    for (Object row : rows) {
      fieldsWriter.addRow(StructuredData.wrap(row));
    }
  }

  private static Map<String, List<String>> getValues(Map<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers)
  {
    final Map<String, List<String>> values = new TreeMap<>();
    writers.forEach((field, writer) -> values.put(field, ((RecordingWriter) writer).values));
    return values;
  }

  /**
   * Finds all values that are not null, by their path.
   *
   * @param fields paths for which values are needed, null for all
   */
  private static Map<String, Object> findValues(Object data, @Nullable Set<String> fields)
  {
    final Map<String, Object> values = new TreeMap<>();
    new StructuredDataProcessor()
    {
      @Override
      public ProcessedValue<?> processField(ArrayList<NestedPathPart> fieldPath, @Nullable Object fieldValue)
      {
        final String path = NestedPathFinder.toNormalizedJsonPath(fieldPath);
        if (fieldValue != null && (fields == null || fields.contains(path))) {
          final ExprEval<?> eval = ExprEval.bestEffortOf(fieldValue);
          Assertions.assertTrue(eval.type().isPrimitive());
          values.put(path, eval.value());
        }
        return ProcessedValue.NULL_LITERAL;
      }

      @Nullable
      @Override
      public ProcessedValue<?> processArrayField(ArrayList<NestedPathPart> fieldPath, @Nullable List<?> array)
      {
        final String path = NestedPathFinder.toNormalizedJsonPath(fieldPath);
        final ExprEval<?> eval = ExprEval.bestEffortArray(array);
        if (eval.type().isPrimitiveArray() && (fields == null || fields.contains(path))) {
          values.put(path, eval.value());
          return ProcessedValue.NULL_LITERAL;
        }
        return null;
      }
    }.processFields(data);
    return values;
  }

  private static String toString(Object value)
  {
    return value instanceof Object[] ? Arrays.toString((Object[]) value) : value + " " + value.getClass().getName();
  }

  private static class RecordingWriter extends GlobalDictionaryEncodedFieldColumnWriter<Object>
  {
    private final List<String> values = new ArrayList<>();

    private RecordingWriter(String field)
    {
      super("column", field, null, null, null);
    }

    @Override
    public void addValue(int row, Object val)
    {
      values.add(row + ": " + NestedFieldsWriterTest.toString(val));
    }

    @Override
    int lookupGlobalId(Object value)
    {
      throw new UnsupportedOperationException();
    }
  }
}
