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

package org.apache.druid.data.input.protobuf;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

public class ProtobufFlattenerMakerTest
{
  @Test
  public void testJsonPathFunctionsWithArgumentsOnSeveralRecords()
  {
    final ProtobufFlattenerMaker flattenerMaker = new ProtobufFlattenerMaker(false);
    final Map<String, Object> record1 = Map.of(
        "numbers", List.of(1, 2, 3),
        "items", List.of(Map.of("price", 5), Map.of("price", 4))
    );
    final Map<String, Object> record2 = Map.of(
        "numbers", List.of(10, 20),
        "items", List.of(Map.of("price", 7))
    );

    final Function<Map<String, Object>, Object> sum = flattenerMaker.makeJsonPathExtractor("$.sum($.numbers[*])");
    Assertions.assertEquals(6.0, sum.apply(record1));
    Assertions.assertEquals(30.0, sum.apply(record2));

    final Function<Map<String, Object>, Object> max = flattenerMaker.makeJsonPathExtractor("$.max($.items[*].price)");
    Assertions.assertEquals(5.0, max.apply(record1));
    Assertions.assertEquals(7.0, max.apply(record2));
  }
}
