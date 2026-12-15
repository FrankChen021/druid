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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class FixedBucketsHistogramSerdeTest
{
  @Test
  public void testFromTransferredValue() throws Exception
  {
    final FixedBucketsHistogram histogram =
        new FixedBucketsHistogram(0, 10, 5, FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW);
    histogram.add(3);
    histogram.add(12);
    assertTransferred(histogram);

    // Histograms with few empty buckets have another encoding.
    for (int i = 0; i < 10; i++) {
      histogram.add(i);
    }
    assertTransferred(histogram);
  }

  private static void assertTransferred(final FixedBucketsHistogram histogram) throws Exception
  {
    final ObjectMapper jsonMapper = new DefaultObjectMapper();
    final FixedBucketsHistogramSerde serde = new FixedBucketsHistogramSerde();
    final Object transferred = jsonMapper.readValue(jsonMapper.writeValueAsBytes(histogram), Object.class);
    Assertions.assertInstanceOf(String.class, transferred);
    Assertions.assertEquals(histogram, serde.fromTransferredValue(transferred));
    Assertions.assertEquals(histogram, serde.fromTransferredValue(histogram.toBytes()));
    Assertions.assertSame(histogram, serde.fromTransferredValue(histogram));
  }
}
