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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

public class NestedPathNodeTest
{
  private static final String[] KEYS = {"a", "b", "", "x.y", "it's", "\"q\"", "[", "]", "[0]", "with space"};

  @Test
  public void testPaths()
  {
    final Node root = new Node(NestedPathFinder.JSON_PATH_ROOT);
    final Random random = new Random(0);
    for (int i = 0; i < 1000; i++) {
      final List<NestedPathPart> parts = new ArrayList<>();
      Node node = root;
      for (int depth = random.nextInt(5); depth > 0; depth--) {
        if (random.nextBoolean()) {
          final String key = KEYS[random.nextInt(KEYS.length)];
          parts.add(new NestedPathField(key));
          node = node.getField(key);
        } else {
          final int index = random.nextInt(12);
          parts.add(new NestedPathArrayElement(index));
          node = node.getElement(index);
        }
      }
      Assertions.assertEquals(NestedPathFinder.toNormalizedJsonPath(parts), node.getPath());
    }
  }

  @Test
  public void testNodesAreKept()
  {
    final Node root = new Node("$");
    final Node field = root.getField("a");
    final Node element = root.getElement(2);

    Assertions.assertSame(field, root.getField("a"));
    Assertions.assertSame(element, root.getElement(2));
    Assertions.assertEquals("$[0]", root.getElement(0).getPath());
    Assertions.assertEquals("$[3]", root.getElement(3).getPath());
    Assertions.assertSame(element, root.getElement(2));
    Assertions.assertEquals(List.of("$.a", "$[2]", "$[0]", "$[3]"), root.requestedPaths);
  }

  @Test
  public void testPathsWithoutNode()
  {
    final Node root = new Node("$");

    Assertions.assertNull(root.getField("none"));
    Assertions.assertNull(root.getField("none"));
    Assertions.assertNull(root.getElement(99));
    Assertions.assertNull(root.getElement(99));
    Assertions.assertEquals("$[100]", root.getElement(100).getPath());
    Assertions.assertNull(root.getElement(99));
    Assertions.assertEquals(List.of("$.none", "$.none", "$[99]", "$[99]", "$[100]", "$[99]"), root.requestedPaths);
  }

  @Test
  public void testNullKey()
  {
    Assertions.assertThrows(NullPointerException.class, () -> new Node("$").getField(null));
  }

  private static class Node extends NestedPathNode<Node>
  {
    private final List<String> requestedPaths = new ArrayList<>();

    private Node(String path)
    {
      super(path);
    }

    @Nullable
    @Override
    protected Node makeNode(String path)
    {
      requestedPaths.add(path);
      return path.endsWith("none") || path.endsWith("[99]") ? null : new Node(path);
    }
  }
}
