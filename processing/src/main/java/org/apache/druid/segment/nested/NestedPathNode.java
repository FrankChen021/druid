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

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A path in nested data, together with the paths below it that were found in the rows so far.
 *
 * Most rows have the same paths. With this tree, the name of a path is only built when it is found for the first time,
 * and what belongs to the path can be kept in its node.
 *
 * @param <T> the subclass, which has what its user keeps for a path
 */
public abstract class NestedPathNode<T extends NestedPathNode<T>>
{
  private final String path;
  @Nullable
  private Map<String, T> fields = null;
  @Nullable
  private List<T> elements = null;

  protected NestedPathNode(String path)
  {
    this.path = path;
  }

  /**
   * Makes the node of a path that is not in the tree. If this returns null, nothing is kept for the path,
   * and this method is called again when the path is found the next time.
   */
  @Nullable
  protected abstract T makeNode(String path);

  /**
   * The path, in the format of {@link NestedPathFinder#toNormalizedJsonPath}.
   */
  public String getPath()
  {
    return path;
  }

  /**
   * Returns the node of a field of the objects at this path, null if {@link #makeNode} doesn't make one.
   */
  @Nullable
  public T getField(String name)
  {
    if (fields == null) {
      fields = new HashMap<>();
    }
    T node = fields.get(name);
    if (node == null) {
      node = makeNode(NestedPathFinder.appendField(path, name));
      if (node != null) {
        fields.put(name, node);
      }
    }
    return node;
  }

  /**
   * Returns the node of an element of the arrays at this path, null if {@link #makeNode} doesn't make one.
   */
  @Nullable
  public T getElement(int index)
  {
    if (elements == null) {
      elements = new ArrayList<>();
    }
    T node = index < elements.size() ? elements.get(index) : null;
    if (node == null) {
      node = makeNode(NestedPathFinder.appendElement(path, index));
      if (node != null) {
        while (elements.size() <= index) {
          elements.add(null);
        }
        elements.set(index, node);
      }
    }
    return node;
  }
}
