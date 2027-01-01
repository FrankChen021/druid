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

package org.apache.druid.server.system.query;

import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.ExpressionDimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests which tables {@link SystemTableFetchPlanner#explain} shows Scans for, and which filters can be pushed to them.
 * {@link SystemTableQueryClientTest} tests what the Scans read when a query runs.
 */
public class SystemTableFetchPlannerTest
{
  private final SystemTableFetchPlanner planner = new SystemTableFetchPlanner(
      Map.of(
          ServerPropertiesTableDescriptor.TABLE_NAME,
          new ServerPropertiesTableDescriptor(),
          QueryContextParametersTableDescriptor.TABLE_NAME,
          new QueryContextParametersTableDescriptor(),
          SupervisorTableDescriptor.TABLE_NAME,
          new SupervisorTableDescriptor()
      )
  );

  @Test
  public void testTableServedByOtherServicesIsReplacedByScan()
  {
    final ScanQuery query = scan(ServerPropertiesTableDescriptor.TABLE_NAME, "property");
    final Query<?> explained = planner.explain(query);

    final QueryDataSource dataSource = Assertions.assertInstanceOf(QueryDataSource.class, explained.getDataSource());
    final ScanQuery fetchScan = Assertions.assertInstanceOf(ScanQuery.class, dataSource.getQuery());
    final SystemTableDataSource table =
        Assertions.assertInstanceOf(SystemTableDataSource.class, fetchScan.getDataSource());
    Assertions.assertEquals(ServerPropertiesTableDescriptor.TABLE_NAME, table.getTable());
    Assertions.assertEquals(
        List.of("broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"),
        table.getNodeRoles()
    );
    Assertions.assertEquals("ALL_NODES", table.getTargetNodes());
    Assertions.assertEquals(List.of("property"), fetchScan.getColumns());
    // No deadline is added, since it would be different each time.
    Assertions.assertEquals(query.getContext(), fetchScan.getContext());
  }

  /**
   * The Broker reads its own rows of {@code sys.query_context_parameters}, and can't read a table without a descriptor.
   */
  @Test
  public void testLocalOrUnknownTableIsNotReplaced()
  {
    for (final String table : List.of(QueryContextParametersTableDescriptor.TABLE_NAME, "unknown")) {
      Assertions.assertInstanceOf(
          SystemTableDataSource.class,
          planner.explain(scan(table, "name")).getDataSource()
      );
    }
  }

  @Test
  public void testTableServedByLeaderShowsLeaderAsTarget()
  {
    final Query<?> explained = planner.explain(scan(SupervisorTableDescriptor.TABLE_NAME, "supervisor_id"));

    final QueryDataSource dataSource = Assertions.assertInstanceOf(QueryDataSource.class, explained.getDataSource());
    final SystemTableDataSource table =
        Assertions.assertInstanceOf(SystemTableDataSource.class, dataSource.getQuery().getDataSource());
    Assertions.assertEquals(List.of("overlord"), table.getNodeRoles());
    Assertions.assertEquals("LEADER_ONLY", table.getTargetNodes());
  }

  /**
   * Only filters that compare raw column values with literals can be pushed to node scans, since node scans read rows
   * before they are authorized.
   */
  @Test
  public void testFiltersOnRawValuesCanBePushedToNode()
  {
    final DimFilter pushable = new SelectorDimFilter("supervisor_id", "supervisor-a", null);

    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(pushable));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(
        new InDimFilter("supervisor_id", Set.of("supervisor-a", "supervisor-b"))
    ));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(
        new EqualityFilter("datasource", ColumnType.STRING, "wikipedia", null)
    ));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(
        new LikeDimFilter("supervisor_id", "supervisor-%", null, null)
    ));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(bound(null)));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(
        new TypedInFilter("supervisor_id", ColumnType.STRING, List.of("supervisor-a", "supervisor-b"), null, null)
    ));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(
        new RangeFilter("supervisor_id", ColumnType.STRING, "supervisor-a", "supervisor-c", null, null, null)
    ));
    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(new NullFilter("supervisor_id", null)));
  }

  /**
   * Expressions and extraction functions run code on the row, which may fail or reveal a hidden row, so filters that
   * use them can't be pushed to node scans.
   */
  @Test
  public void testFiltersThatTransformValuesCannotBePushedToNode()
  {
    final DimFilter notPushable = new ExpressionDimFilter("strlen(spec) > 10", ExprMacroTable.nil());

    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(notPushable));
    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(
        new SelectorDimFilter("supervisor_id", "SUPERVISOR-A", new UpperExtractionFn(null))
    ));
    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(
        new LikeDimFilter("supervisor_id", "SUPERVISOR-%", null, new UpperExtractionFn(null))
    ));
    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(bound(new UpperExtractionFn(null))));
  }

  /**
   * NOT, OR and AND filters can be pushed to node scans only if all their children can.
   * One child that can't be pushed, even under an OR that another child would satisfy, keeps the whole filter back.
   */
  @Test
  public void testCompositeFiltersCanBePushedToNodeOnlyIfAllChildrenCan()
  {
    final DimFilter pushable = new SelectorDimFilter("supervisor_id", "supervisor-a", null);
    final DimFilter notPushable = new ExpressionDimFilter("strlen(spec) > 10", ExprMacroTable.nil());

    Assertions.assertTrue(SystemTableFetchPlanner.canPushToNode(
        new AndDimFilter(new OrDimFilter(pushable, bound(null)), new NotDimFilter(pushable))
    ));

    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(new NotDimFilter(notPushable)));
    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(new OrDimFilter(pushable, notPushable)));
    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(new AndDimFilter(pushable, notPushable)));
    // The filter that can't be pushed is nested two levels deep.
    Assertions.assertFalse(SystemTableFetchPlanner.canPushToNode(
        new AndDimFilter(pushable, new OrDimFilter(pushable, new NotDimFilter(notPushable)))
    ));
  }

  private static BoundDimFilter bound(@Nullable final UpperExtractionFn extractionFn)
  {
    return new BoundDimFilter(
        "supervisor_id",
        "supervisor-a",
        "supervisor-z",
        false,
        true,
        null,
        extractionFn,
        StringComparators.LEXICOGRAPHIC
    );
  }

  private static ScanQuery scan(final String table, final String column)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource(table))
                 .eternityInterval()
                 .columns(column)
                 .build();
  }
}
