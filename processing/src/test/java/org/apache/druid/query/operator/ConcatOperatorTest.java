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

import org.apache.druid.query.operator.window.RowsAndColumnsHelper;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.IntArrayColumn;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ConcatOperatorTest
{
  @Test
  public void testSeveralParts()
  {
    final Operator operator = new ConcatOperator(InlineScanOperator.make(makeRac(3, 1), makeRac(), makeRac(2)));

    new OperatorTestHelper()
        .expectRowsAndColumns(
            new RowsAndColumnsHelper().expectColumn("x", new int[]{3, 1, 2}).allColumnsRegistered()
        )
        .runToCompletion(operator);
  }

  @Test
  public void testOnePartIsReturnedAsItIs()
  {
    final RowsAndColumns part = makeRac(3, 1);

    new OperatorTestHelper()
        .withPushFn(
            () -> rac -> {
              Assertions.assertSame(part, rac);
              return Operator.Signal.GO;
            }
        )
        .withFinalValidation(receiver -> Assertions.assertEquals(1, receiver.getNumPushed()))
        .runToCompletion(new ConcatOperator(InlineScanOperator.make(part)));
  }

  @Test
  public void testNoParts()
  {
    new OperatorTestHelper()
        .expectRowsAndColumns()
        .runToCompletion(new ConcatOperator(InlineScanOperator.make()));
  }

  private static RowsAndColumns makeRac(final int... values)
  {
    return MapOfColumnsRowsAndColumns.of("x", new IntArrayColumn(values));
  }
}
