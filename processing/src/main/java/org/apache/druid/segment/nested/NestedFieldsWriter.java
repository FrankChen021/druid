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

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;

/**
 * Adds the values of each row of a {@link NestedDataColumnSerializer} to the writers of their fields,
 * either of all fields or of some of them.
 */
class NestedFieldsWriter implements NestedRowWriter
{
  private final NavigableSet<String> allFields;
  private final NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers;
  private final FieldPath rootPath;
  private int rowCount = 0;

  /**
   * Fields are identified by their path in the format of {@link NestedPathFinder#toNormalizedJsonPath}.
   *
   * @param allFields all fields of the column
   * @param writers   writers of the fields that this object is responsible for
   */
  NestedFieldsWriter(
      NavigableSet<String> allFields,
      NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers
  )
  {
    this.allFields = allFields;
    this.writers = writers;
    this.rootPath = new FieldPath(NestedPathFinder.JSON_PATH_ROOT);
  }

  /**
   * Distributes the fields to at most the given number of objects, which different threads can use at the same time.
   */
  static List<NestedFieldsWriter> split(
      NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers,
      int maxParts
  )
  {
    final List<String> fields = new ArrayList<>(writers.keySet());
    final int numParts = Math.min(maxParts, fields.size());
    final List<NestedFieldsWriter> parts = new ArrayList<>(numParts);
    for (int i = 0; i < numParts; i++) {
      // Fields of the same object stay together if possible, so that the other parts don't have to look at it.
      final String first = fields.get(Math.toIntExact((long) i * fields.size() / numParts));
      final String last = fields.get(Math.toIntExact((long) (i + 1) * fields.size() / numParts) - 1);
      parts.add(new NestedFieldsWriter(writers.navigableKeySet(), writers.subMap(first, true, last, true)));
    }
    return parts;
  }

  /**
   * Fields without a value are skipped, because their writers add the missing nulls.
   */
  @Override
  public void addRow(@Nullable StructuredData data) throws IOException
  {
    if (data != null) {
      addValue(rootPath, data.getValue());
    }
    rowCount++;
  }

  /**
   * Adds the value at the given path, or the values below it.
   */
  private void addValue(FieldPath path, @Nullable Object rawValue) throws IOException
  {
    if (path.writer == null && !path.hasWritersBelow) {
      return;
    }
    final Object value = StructuredData.unwrap(rawValue);
    if (value instanceof Map) {
      if (path.hasWritersBelow) {
        for (Map.Entry<String, ?> entry : ((Map<String, ?>) value).entrySet()) {
          if (entry.getValue() != null) {
            final FieldPath fieldPath = path.getField(entry.getKey());
            if (fieldPath != null) {
              addValue(fieldPath, entry.getValue());
            }
          }
        }
      }
    } else if (value instanceof List || value instanceof Object[]) {
      final List<?> array = value instanceof List ? (List<?>) value : Arrays.asList((Object[]) value);
      if (path.isField) {
        final ExprEval<?> eval = ExprEval.bestEffortArray(array);
        if (eval.type().isPrimitiveArray()) {
          if (path.writer != null) {
            path.writer.addValue(rowCount, eval.value());
          }
          return;
        }
      }
      if (path.hasWritersBelow) {
        for (int i = 0; i < array.size(); i++) {
          final Object element = array.get(i);
          if (element != null) {
            final FieldPath elementPath = path.getElement(i);
            if (elementPath != null) {
              addValue(elementPath, element);
            }
          }
        }
      }
    } else if (value != null && path.writer != null) {
      final ExprEval<?> eval = ExprEval.bestEffortOf(value);
      if (eval.type().isPrimitive() || eval.type().isPrimitiveArray()) {
        path.writer.addValue(rowCount, eval.value());
      } else {
        // behave consistently with nested column indexer, which defaults to string
        path.writer.addValue(rowCount, eval.asString());
      }
    }
  }

  /**
   * Whether any of the given fields is part of an object or array at the path.
   */
  private static boolean hasFieldBelow(NavigableSet<String> fields, String path)
  {
    return hasFieldWithPrefix(fields, path + ".") || hasFieldWithPrefix(fields, path + "[");
  }

  private static boolean hasFieldWithPrefix(NavigableSet<String> fields, String prefix)
  {
    final String field = fields.ceiling(prefix);
    return field != null && field.startsWith(prefix);
  }

  private class FieldPath extends NestedPathNode<FieldPath>
  {
    private final boolean isField;
    /**
     * Null if the path is not a field, or if this object is not responsible for it.
     */
    @Nullable
    private final GlobalDictionaryEncodedFieldColumnWriter<?> writer;
    private final boolean hasWritersBelow;

    private FieldPath(String path)
    {
      super(path);
      this.isField = allFields.contains(path);
      this.writer = writers.get(path);
      this.hasWritersBelow = hasFieldBelow(writers.navigableKeySet(), path);
    }

    @Nullable
    @Override
    protected FieldPath makeNode(String path)
    {
      // Objects and arrays without any values have no fields. There can be any number of such paths, so don't keep them.
      return allFields.contains(path) || hasFieldBelow(allFields, path) ? new FieldPath(path) : null;
    }
  }
}
