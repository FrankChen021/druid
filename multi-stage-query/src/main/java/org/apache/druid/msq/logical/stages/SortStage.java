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

package org.apache.druid.msq.logical.stages;

import org.apache.druid.frame.key.ClusterBy;
import org.apache.druid.frame.key.KeyColumn;
import org.apache.druid.msq.kernel.ShuffleSpec;
import org.apache.druid.msq.logical.LogicalInputSpec;
import org.apache.druid.msq.querykit.QueryKitUtils;
import org.apache.druid.msq.querykit.ShuffleSpecFactories;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.planner.OffsetLimit;
import org.apache.druid.sql.calcite.planner.querygen.DruidQueryGenerator.DruidNodeStack;

import javax.annotation.Nullable;
import java.util.List;

/**
 * Sorts all rows into a single partition.
 *
 * Several partitions don't work here. The next stage would read them in parallel, so the order would get lost.
 * If there is no next stage, the controller reads the results, and it starts before the bounds of several partitions are known.
 */
public class SortStage extends AbstractShuffleStage
{
  protected final List<KeyColumn> keyColumns;

  /**
   * Non-null when this sort feeds a downstream {@link OffsetLimitStage}.
   * The shuffle then has a {@code limitHint} derived from the offset and limit.
   */
  @Nullable
  protected final OffsetLimit offsetLimit;

  public SortStage(LogicalStage inputStage, List<KeyColumn> keyColumns, @Nullable OffsetLimit offsetLimit)
  {
    super(
        QueryKitUtils.sortableSignature(inputStage.getLogicalRowSignature(), keyColumns),
        LogicalInputSpec.of(inputStage)
    );
    this.keyColumns = keyColumns;
    this.offsetLimit = offsetLimit;
  }

  @Override
  public RowSignature getLogicalRowSignature()
  {
    return inputSpecs.get(0).getRowSignature();
  }

  @Override
  public ShuffleSpec buildShuffleSpec()
  {
    final long limitHint = offsetLimit == null ? ShuffleSpec.UNLIMITED : computeLimitHint(offsetLimit);
    return ShuffleSpecFactories.singlePartitionWithLimit(limitHint).build(new ClusterBy(keyColumns, 0), false);
  }

  /**
   * Computes the {@link ShuffleSpec#limitHint()} that the upstream sort can use to short-circuit work when the
   * downstream stage applies an offset and limit.
   */
  private static long computeLimitHint(OffsetLimit offsetLimit)
  {
    if (offsetLimit.hasLimit() && offsetLimit.getOffset() + offsetLimit.getLimit() > 0 /* overflow check */) {
      return offsetLimit.getOffset() + offsetLimit.getLimit();
    } else {
      return ShuffleSpec.UNLIMITED;
    }
  }

  @Override
  public LogicalStage extendWith(DruidNodeStack stack)
  {
    return null;
  }
}
