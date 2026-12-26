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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;

/**
 * Adds the values of each row of a {@link NestedDataColumnSerializer} to the writers of their fields.
 */
class NestedFieldsWriter
{
  private final NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers;
  private final FieldPath rootPath;
  private int rowCount = 0;

  /**
   * @param writers the writer of each field, by its path in the format of {@link NestedPathFinder#toNormalizedJsonPath}
   */
  NestedFieldsWriter(NavigableMap<String, GlobalDictionaryEncodedFieldColumnWriter<?>> writers)
  {
    this.writers = writers;
    this.rootPath = new FieldPath(NestedPathFinder.JSON_PATH_ROOT);
  }

  /**
   * Adds the values of the next row. Fields without a value are skipped, because their writers add the missing nulls.
   */
  void addRow(@Nullable StructuredData data) throws IOException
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
    final Object value = StructuredData.unwrap(rawValue);
    if (value instanceof Map) {
      if (path.hasFieldsBelow) {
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
      if (path.writer != null) {
        final ExprEval<?> eval = ExprEval.bestEffortArray(array);
        if (eval.type().isPrimitiveArray()) {
          path.writer.addValue(rowCount, eval.value());
          return;
        }
      }
      if (path.hasFieldsBelow) {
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

  private boolean hasFieldWithPrefix(String prefix)
  {
    final String field = writers.ceilingKey(prefix);
    return field != null && field.startsWith(prefix);
  }

  private class FieldPath extends NestedPathNode<FieldPath>
  {
    /**
     * Null if the path is not a field.
     */
    @Nullable
    private final GlobalDictionaryEncodedFieldColumnWriter<?> writer;
    private final boolean hasFieldsBelow;

    private FieldPath(String path)
    {
      super(path);
      this.writer = writers.get(path);
      this.hasFieldsBelow = hasFieldWithPrefix(path + ".") || hasFieldWithPrefix(path + "[");
    }

    @Nullable
    @Override
    protected FieldPath makeNode(String path)
    {
      final FieldPath node = new FieldPath(path);
      // Objects and arrays without any values have no fields. There can be any number of such paths, so don't keep them.
      return node.writer != null || node.hasFieldsBelow ? node : null;
    }
  }
}
