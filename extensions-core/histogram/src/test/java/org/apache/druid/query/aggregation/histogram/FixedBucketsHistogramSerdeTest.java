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

package org.apache.druid.query.aggregation.histogram;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.serde.ComplexMetricExtractor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class FixedBucketsHistogramSerdeTest
{
  @Test
  public void testExtractValueForOtherAggregator()
  {
    final FixedBucketsHistogram histogram =
        new FixedBucketsHistogram(0, 10, 5, FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW);
    final Map<String, Object> event = new HashMap<>();
    event.put("histogram", histogram);
    event.put("missing", null);
    final InputRow row = new MapBasedInputRow(0, List.of(), event);
    final AggregatorFactory aggregator = new CountAggregatorFactory("count");
    final ComplexMetricExtractor<?> extractor = new FixedBucketsHistogramSerde().getExtractor();
    Assertions.assertSame(histogram, extractor.extractValue(row, "histogram", aggregator));
    Assertions.assertNull(extractor.extractValue(row, "missing", aggregator));
  }
}
