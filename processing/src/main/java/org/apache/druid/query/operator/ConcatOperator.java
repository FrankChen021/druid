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

package org.apache.druid.query.operator;

import org.apache.druid.query.rowsandcols.ConcatRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.ArrayList;

/**
 * Combines all {@link RowsAndColumns} of its child into one, in the same order.
 */
public class ConcatOperator implements Operator
{
  private final Operator child;

  public ConcatOperator(final Operator child)
  {
    this.child = child;
  }

  @Nullable
  @Override
  public Closeable goOrContinue(@Nullable final Closeable continuation, final Receiver receiver)
  {
    final ArrayList<RowsAndColumns> racs = new ArrayList<>();
    return child.goOrContinue(
        continuation,
        new Receiver()
        {
          @Override
          public Signal push(final RowsAndColumns rac)
          {
            racs.add(rac);
            return Signal.GO;
          }

          @Override
          public void completed()
          {
            if (racs.size() == 1) {
              receiver.push(racs.get(0));
            } else if (!racs.isEmpty()) {
              receiver.push(new ConcatRowsAndColumns(racs));
            }
            receiver.completed();
          }
        }
    );
  }
}
