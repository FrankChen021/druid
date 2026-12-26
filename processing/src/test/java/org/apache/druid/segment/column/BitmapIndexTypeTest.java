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

package org.apache.druid.segment.column;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Streams;
import com.google.common.primitives.Ints;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.data.BitmapSerdeFactory;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.data.GenericIndexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMedium;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;
import org.apache.druid.segment.writeout.WriteOutBytes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.IntIterator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class BitmapIndexTypeTest
{
  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();

  private static final List<BitmapSerdeFactory> BITMAP_SERDE_FACTORIES = List.of(
      RoaringBitmapSerdeFactory.getInstance(),
      new ConciseBitmapSerdeFactory()
  );

  /**
   * The rows of three values: [], [1, 2, 5] and [0, 7].
   */
  private static final int[] ROWS = {1, 2, 5, 0, 7};
  private static final int[] ENDS = {0, 3, 5};
  private static final List<List<Integer>> ROWS_BY_VALUE = List.of(List.of(), List.of(1, 2, 5), List.of(0, 7));

  @Test
  public void testWriteDictionaryEncodedValueIndex() throws IOException
  {
    for (BitmapSerdeFactory serdeFactory : BITMAP_SERDE_FACTORIES) {
      // It makes no difference whether one of the values is null.
      for (int nullId = -1; nullId < 3; nullId++) {
        final ByteBuffer buffer = write(BitmapIndexType.DictionaryEncodedValueIndex.INSTANCE, serdeFactory, nullId);
        final GenericIndexed<ImmutableBitmap> bitmaps =
            GenericIndexed.read(buffer, serdeFactory.getObjectStrategy(), null);
        Assertions.assertEquals(
            ROWS_BY_VALUE,
            Streams.stream(bitmaps).map(BitmapIndexTypeTest::getRows).collect(Collectors.toList())
        );
        Assertions.assertFalse(buffer.hasRemaining());
      }
    }
  }

  @Test
  public void testWriteNullValueIndex() throws IOException
  {
    for (BitmapSerdeFactory serdeFactory : BITMAP_SERDE_FACTORIES) {
      for (int nullId = -1; nullId < 3; nullId++) {
        final ByteBuffer buffer = write(BitmapIndexType.NullValueIndex.INSTANCE, serdeFactory, nullId);
        final ImmutableBitmap bitmap = serdeFactory.getObjectStrategy().fromByteBufferWithSize(buffer);
        Assertions.assertEquals(nullId == -1 ? List.of() : ROWS_BY_VALUE.get(nullId), getRows(bitmap));
        Assertions.assertFalse(buffer.hasRemaining());
      }
    }
  }

  private static ByteBuffer write(BitmapIndexType type, BitmapSerdeFactory serdeFactory, int nullId) throws IOException
  {
    try (SegmentWriteOutMedium medium = new OnHeapMemorySegmentWriteOutMedium()) {
      final BitmapIndexType.Writer writer = type.getWriter();
      writer.openWriter(medium, "test", serdeFactory.getObjectStrategy());
      for (int id = 0; id < ENDS.length; id++) {
        final int start = id == 0 ? 0 : ENDS[id - 1];
        writer.addValue(serdeFactory.getBitmapFactory(), id == nullId, ROWS, start, ENDS[id]);
      }
      writer.finalizeWriter(serdeFactory.getBitmapFactory());

      final WriteOutBytes bytes = medium.makeWriteOutBytes();
      writer.writeTo(bytes, null);
      Assertions.assertEquals(writer.getSerializedSize(), bytes.size());
      final ByteBuffer buffer = ByteBuffer.allocate(Ints.checkedCast(bytes.size()));
      bytes.readFully(0, buffer);
      buffer.flip();
      return buffer;
    }
  }

  private static List<Integer> getRows(ImmutableBitmap bitmap)
  {
    final List<Integer> rows = new ArrayList<>();
    final IntIterator iterator = bitmap.iterator();
    while (iterator.hasNext()) {
      rows.add(iterator.next());
    }
    return rows;
  }

  @Test
  public void testNullsOnlySerde() throws JsonProcessingException
  {
    BitmapIndexType strategy = BitmapIndexType.NullValueIndex.INSTANCE;
    String there = JSON_MAPPER.writeValueAsString(strategy);
    BitmapIndexType andBackAgain = JSON_MAPPER.readValue(there, BitmapIndexType.class);
    Assertions.assertEquals(strategy, andBackAgain);
  }

  @Test
  public void testDictionaryIdSerde() throws JsonProcessingException
  {
    BitmapIndexType strategy = BitmapIndexType.DictionaryEncodedValueIndex.INSTANCE;
    String there = JSON_MAPPER.writeValueAsString(strategy);
    BitmapIndexType andBackAgain = JSON_MAPPER.readValue(there, BitmapIndexType.class);
    Assertions.assertEquals(strategy, andBackAgain);
  }
}
