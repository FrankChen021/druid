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

package org.apache.druid.msq.exec;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Test;

public class DecoupledPlanningMSQInsertTest extends MSQInsertTest
{
  @Override
  protected PlannerConfig plannerConfig()
  {
    return PLANNER_CONFIG_DECOUPLED;
  }

  /**
   * Only the decoupled planner supports a UNION ALL that reads external tables.
   */
  @Test
  public void testInsertUnionAllOfExternalTablesAndTable()
  {
    testIngestQuery().setSql(
                         """
                             INSERT INTO foo1
                             SELECT
                               TIME_PARSE(t) AS __time,
                               k
                             FROM TABLE(EXTERN(
                               '{"type":"inline","data":"2001-02-01,a\\n2001-02-02,b"}',
                               '{"type":"csv","columns":["t","k"]}',
                               '[{"name":"t","type":"string"},{"name":"k","type":"string"}]'
                             ))
                             UNION ALL
                             SELECT
                               TIME_PARSE(t),
                               k
                             FROM TABLE(EXTERN(
                               '{"type":"inline","data":"2001-02-03,c"}',
                               '{"type":"csv","columns":["t","k"]}',
                               '[{"name":"t","type":"string"},{"name":"k","type":"string"}]'
                             ))
                             UNION ALL
                             SELECT
                               __time,
                               dim1
                             FROM foo
                             WHERE dim1 = 'abc'
                             PARTITIONED BY ALL"""
                     )
                     .setExpectedDataSource("foo1")
                     .setExpectedRowSignature(
                         RowSignature.builder()
                                     .addTimeColumn()
                                     .add("k", ColumnType.STRING)
                                     .build()
                     )
                     .setExpectedSegments(ImmutableSet.of(SegmentId.of("foo1", Intervals.ETERNITY, "test", 0)))
                     .setExpectedResultRows(
                         ImmutableList.of(
                             new Object[]{978480000000L, "abc"},
                             new Object[]{980985600000L, "a"},
                             new Object[]{981072000000L, "b"},
                             new Object[]{981158400000L, "c"}
                         )
                     )
                     .verifyResults();
  }
}
