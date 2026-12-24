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

package org.apache.druid.data.input.orc;

import org.apache.hadoop.io.IntWritable;
import org.apache.orc.TypeDescription;
import org.apache.orc.mapred.OrcList;
import org.apache.orc.mapred.OrcStruct;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.function.Function;

public class OrcStructFlattenerMakerTest
{
  private static final TypeDescription SCHEMA =
      TypeDescription.fromString("struct<numbers:array<int>,items:array<struct<price:int>>>");

  @Test
  public void testJsonPathFunctionsWithArgumentsOnSeveralRecords()
  {
    final OrcStructFlattenerMaker flattenerMaker = new OrcStructFlattenerMaker(false, false);

    final Function<OrcStruct, Object> sum = flattenerMaker.makeJsonPathExtractor("$.sum($.numbers[*])");
    Assertions.assertEquals(6.0, sum.apply(createRecord(1, 2, 3)));
    Assertions.assertEquals(30.0, sum.apply(createRecord(10, 20)));

    final Function<OrcStruct, Object> max = flattenerMaker.makeJsonPathExtractor("$.max($.items[*].price)");
    Assertions.assertEquals(3.0, max.apply(createRecord(1, 2, 3)));
    Assertions.assertEquals(20.0, max.apply(createRecord(10, 20)));
  }

  private static OrcStruct createRecord(final int... numbers)
  {
    final TypeDescription numbersType = SCHEMA.getChildren().get(0);
    final TypeDescription itemsType = SCHEMA.getChildren().get(1);
    final OrcList<IntWritable> numberList = new OrcList<>(numbersType);
    final OrcList<OrcStruct> itemList = new OrcList<>(itemsType);
    for (final int number : numbers) {
      numberList.add(new IntWritable(number));
      final OrcStruct item = new OrcStruct(itemsType.getChildren().get(0));
      item.setFieldValue("price", new IntWritable(number));
      itemList.add(item);
    }

    final OrcStruct record = new OrcStruct(SCHEMA);
    record.setFieldValue("numbers", numberList);
    record.setFieldValue("items", itemList);
    return record;
  }
}
