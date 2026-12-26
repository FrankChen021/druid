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

package org.apache.druid.data.input.parquet.simple;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.function.Function;

public class ParquetGroupFlattenerMakerTest
{
  private static final MessageType SCHEMA = MessageTypeParser.parseMessageType(
      "message m { repeated int32 numbers; repeated group items { required int32 price; } }"
  );

  @Test
  public void testJsonPathFunctionsWithArgumentsOnSeveralRecords()
  {
    final ParquetGroupFlattenerMaker flattenerMaker = new ParquetGroupFlattenerMaker(false, false);

    final Function<Group, Object> sum = flattenerMaker.makeJsonPathExtractor("$.sum($.numbers[*])");
    Assertions.assertEquals(6.0, sum.apply(createRecord(1, 2, 3)));
    Assertions.assertEquals(30.0, sum.apply(createRecord(10, 20)));

    final Function<Group, Object> max = flattenerMaker.makeJsonPathExtractor("$.max($.items[*].price)");
    Assertions.assertEquals(3.0, max.apply(createRecord(1, 2, 3)));
    Assertions.assertEquals(20.0, max.apply(createRecord(10, 20)));
  }

  private static Group createRecord(final int... numbers)
  {
    final Group record = new SimpleGroup(SCHEMA);
    for (final int number : numbers) {
      record.add("numbers", number);
      record.addGroup("items").add("price", number);
    }
    return record;
  }
}
