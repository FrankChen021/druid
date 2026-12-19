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

package org.apache.druid.query.topn;

import org.apache.druid.query.Result;

import javax.annotation.Nullable;
import java.util.Iterator;

/**
 */
public interface TopNResultBuilder
{
  TopNResultBuilder addEntry(
      Object dimValueObj,
      Object dimValIndex,
      Object[] metricVals
  );

  TopNResultBuilder addEntry(
      DimensionAndMetricValueExtractor dimensionAndMetricValueExtractor
  );

  /**
   * Returns the positions, in the "metricVals" array of {@link #addEntry(Object, Object, Object[])}, of the values
   * that {@link #wouldAddEntry(Object[])} reads; or null if this builder cannot tell from metric values alone whether
   * it would retain an entry, in which case there is no point in calling {@link #wouldAddEntry(Object[])}. The
   * returned array must not be modified. It is empty if {@link #wouldAddEntry(Object[])} reads no values, for
   * example when entries are ordered by a constant.
   * <p>
   * Callers can use this to compute just these values for an entry, and to compute the dimension value and the
   * remaining metric values only when {@link #wouldAddEntry(Object[])} returns true.
   */
  @Nullable
  default int[] getMetricPositionsForPrecheck()
  {
    return null;
  }

  /**
   * Returns false if calling {@link #addEntry(Object, Object, Object[])} with these metric values, and any dimension
   * value, would currently leave this builder unchanged; such an entry does not need to be added at all. The answer
   * is only valid until the next entry is added.
   *
   * @param metricVals array with one slot per aggregator, as for {@link #addEntry(Object, Object, Object[])}. Only
   *                   the slots at {@link #getMetricPositionsForPrecheck()} need to be populated.
   */
  default boolean wouldAddEntry(Object[] metricVals)
  {
    return true;
  }

  Iterator<DimValHolder> getTopNIterator();

  Result<TopNResultValue> build();
}
