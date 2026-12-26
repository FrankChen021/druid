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

package org.apache.druid.timeline;

import javax.annotation.Nullable;
import java.util.Collection;
import java.util.EnumSet;
import java.util.Set;

/**
 * Fields of a {@link SegmentStatusInCluster} that a caller of the Coordinator's used-segments API can ask to leave out
 * of the response, with the {@code excludeFields} query parameter.
 * Only fields that no Broker reads are listed here, so that excluding them cannot change what a Broker serves.
 */
public enum ExcludableSegmentField
{
  /**
   * Brokers prune the load spec when they read a segment.
   */
  LOAD_SPEC("loadSpec"),
  /**
   * The segment ID, which readers rebuild from the other fields.
   */
  IDENTIFIER("identifier");

  private final String fieldName;

  ExcludableSegmentField(String fieldName)
  {
    this.fieldName = fieldName;
  }

  /**
   * Name of the field in the JSON response.
   */
  public String getFieldName()
  {
    return fieldName;
  }

  /**
   * Returns the fields named in the given values, each of which may hold several names separated by commas.
   * Names of fields that cannot be excluded are ignored, so that a newer caller can name a field that an older
   * Coordinator does not know yet; such a field is then written as before.
   */
  public static Set<ExcludableSegmentField> fromFieldNames(@Nullable Collection<String> values)
  {
    final EnumSet<ExcludableSegmentField> fields = EnumSet.noneOf(ExcludableSegmentField.class);
    if (values == null) {
      return fields;
    }
    for (String value : values) {
      if (value == null) {
        continue;
      }
      for (String name : value.split(",")) {
        final String trimmed = name.trim();
        for (ExcludableSegmentField field : values()) {
          if (field.fieldName.equals(trimmed)) {
            fields.add(field);
          }
        }
      }
    }
    return fields;
  }
}
