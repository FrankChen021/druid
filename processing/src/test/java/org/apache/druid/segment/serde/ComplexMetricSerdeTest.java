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

package org.apache.druid.segment.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.query.aggregation.SerializablePairLongDouble;
import org.apache.druid.query.aggregation.SerializablePairLongDoubleComplexMetricSerde;
import org.apache.druid.query.aggregation.SerializablePairLongFloat;
import org.apache.druid.query.aggregation.SerializablePairLongFloatComplexMetricSerde;
import org.apache.druid.query.aggregation.SerializablePairLongLong;
import org.apache.druid.query.aggregation.SerializablePairLongLongComplexMetricSerde;
import org.apache.druid.query.aggregation.SerializablePairLongString;
import org.apache.druid.query.aggregation.SerializablePairLongStringComplexMetricSerde;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesSerde;
import org.apache.druid.segment.nested.NestedDataComplexTypeSerde;
import org.apache.druid.segment.nested.StructuredData;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

public class ComplexMetricSerdeTest
{
  private static final ObjectMapper SMILE_MAPPER = new DefaultObjectMapper(new SmileFactory(), "test");

  @Test
  public void testFromTransferredValueBytes() throws Exception
  {
    final HyperUniquesSerde serde = new HyperUniquesSerde();
    final HyperLogLogCollector collector = HyperLogLogCollector.makeLatestCollector();
    collector.add(new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});

    Assertions.assertEquals(collector, serde.fromTransferredValue(transfer(collector)));
    Assertions.assertSame(collector, serde.fromTransferredValue(collector));
    Assertions.assertNull(serde.fromTransferredValue(null));

    // The position and limit of the original buffer do not change.
    final byte[] bytes = collector.toByteArray();
    final ByteBuffer buffer = ByteBuffer.allocate(bytes.length + 2);
    buffer.position(1);
    buffer.put(bytes);
    buffer.flip();
    buffer.position(1);
    Assertions.assertEquals(collector, serde.fromTransferredValue(buffer));
    Assertions.assertEquals(1, buffer.position());
    Assertions.assertEquals(bytes.length + 1, buffer.limit());
  }

  @Test
  public void testFromTransferredValueUnrecognized()
  {
    // Text is not decoded, because it can mean something else: a decimal such as "1234" is also valid Base64.
    Assertions.assertEquals("1234", new HyperUniquesSerde().fromTransferredValue("1234"));
  }

  @Test
  public void testFromTransferredValuePairs() throws Exception
  {
    assertTransferred(new SerializablePairLongLongComplexMetricSerde(), new SerializablePairLongLong(1L, 2L));
    assertTransferred(new SerializablePairLongLongComplexMetricSerde(), new SerializablePairLongLong(1L, null));
    assertTransferred(new SerializablePairLongDoubleComplexMetricSerde(), new SerializablePairLongDouble(1L, 2.5));
    assertTransferred(new SerializablePairLongDoubleComplexMetricSerde(), new SerializablePairLongDouble(1L, null));
    assertTransferred(new SerializablePairLongFloatComplexMetricSerde(), new SerializablePairLongFloat(1L, 0.1f));
    assertTransferred(new SerializablePairLongFloatComplexMetricSerde(), new SerializablePairLongFloat(1L, null));
    assertTransferred(new SerializablePairLongStringComplexMetricSerde(), new SerializablePairLongString(1L, "a"));
    assertTransferred(new SerializablePairLongStringComplexMetricSerde(), new SerializablePairLongString(1L, null));
  }

  @Test
  public void testFromTransferredValueJson() throws Exception
  {
    final StructuredData data = StructuredData.wrap(Map.of("a", List.of(1, "x", Map.of("b", 2.5))));
    final NestedDataComplexTypeSerde serde = NestedDataComplexTypeSerde.INSTANCE;
    // JSON columns are sent as the values they wrap.
    Assertions.assertEquals(data, serde.fromTransferredValue(transfer(data.getValue())));
    Assertions.assertEquals(StructuredData.wrap("text"), serde.fromTransferredValue("text"));
    Assertions.assertSame(data, serde.fromTransferredValue(data));
    Assertions.assertNull(serde.fromTransferredValue(null));
  }

  private static void assertTransferred(final ComplexMetricSerde serde, final Object value) throws Exception
  {
    final Object restored = serde.fromTransferredValue(transfer(value));
    Assertions.assertEquals(value, restored);
    Assertions.assertEquals(value.getClass(), restored.getClass());
    Assertions.assertSame(value, serde.fromTransferredValue(value));
  }

  /**
   * Writes and reads a value as servers do for scan queries, where the reader does not know its type.
   */
  private static Object transfer(final Object value) throws Exception
  {
    return SMILE_MAPPER.readValue(SMILE_MAPPER.writeValueAsBytes(value), Object.class);
  }
}
