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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;

/**
 * Makes random nested data for tests: objects and arrays in each other, values of different types at the same path,
 * and keys that must be quoted in a path.
 */
public class RandomNestedData
{
  private static final String[] KEYS = {"a", "b", "long key", "", "x.y", "it's", "\"q\"", "[0]"};

  private final Random random;
  private final int cardinality;

  /**
   * @param cardinality number of different values of each primitive type
   */
  public RandomNestedData(Random random, int cardinality)
  {
    this.random = random;
    this.cardinality = cardinality;
  }

  /**
   * @param maxDepth how many objects and arrays can be in each other, arrays that only have primitives not counted
   */
  public Object makeValue(int maxDepth)
  {
    final int kind = random.nextInt(maxDepth > 0 ? 12 : 6);
    if (kind == 0) {
      return makePrimitiveArray();
    } else if (kind < 6) {
      return makePrimitive(random.nextInt(6));
    }
    return kind < 9 ? makeArray(maxDepth) : makeObject(maxDepth);
  }

  private Map<String, Object> makeObject(int maxDepth)
  {
    final Map<String, Object> object = new LinkedHashMap<>();
    for (int i = random.nextInt(5); i > 0; i--) {
      final Object value = makeValue(maxDepth - 1);
      object.put(KEYS[random.nextInt(KEYS.length)], random.nextInt(10) == 0 ? new StructuredData(value) : value);
    }
    return object;
  }

  private Object makeArray(int maxDepth)
  {
    final Object[] array = new Object[random.nextInt(4)];
    for (int i = 0; i < array.length; i++) {
      array[i] = makeValue(maxDepth - 1);
    }
    return random.nextBoolean() ? array : Arrays.asList(array);
  }

  private Object makePrimitiveArray()
  {
    final Object[] array = new Object[random.nextInt(4)];
    final int type = random.nextInt(6);
    for (int i = 0; i < array.length; i++) {
      array[i] = random.nextInt(8) == 0 ? null : makePrimitive(type);
    }
    return random.nextBoolean() ? array : Arrays.asList(array);
  }

  private Object makePrimitive(int type)
  {
    switch (type) {
      case 0:
        return null;
      case 1:
        return random.nextInt(cardinality);
      case 2:
        return random.nextLong(cardinality);
      case 3:
        return random.nextInt(cardinality) + 0.5;
      case 4:
        return random.nextBoolean();
      default:
        return "value" + random.nextInt(cardinality);
    }
  }
}
