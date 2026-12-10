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

package org.apache.druid.server.system.table;

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.query.BadQueryContextException;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.segment.CloseableShapeshifter;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.FilteredSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.DruidNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class SystemTableSegmentWranglerTest
{
  /**
   * A system table that wasn't authorized on this service can't be read.
   */
  @Test
  public void testRequiresAccess()
  {
    final SystemTableSegmentWrangler wrangler = wrangler();
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> wrangler.getSegmentsForIntervals(new SystemTableDataSource("tasks"), List.of())
    );
    Assertions.assertEquals(DruidException.Category.DEFENSIVE, e.getCategory());
  }

  @Test
  public void testRejectsUnservedTable()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> wrangler().getSegmentsForIntervals(
            new SystemTableDataSource("segments").withAccess(SystemTableAccess.ALL_ROWS),
            List.of()
        )
    );
    Assertions.assertEquals("System table[segments] is not served by this service", e.getMessage());
  }

  /**
   * The segment returns only the rows that the attached access allows.
   */
  @Test
  public void testAppliesAccess()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));
    final Segment segment = wrangler().getSegmentsForIntervals(
        new SystemTableDataSource("tasks").withAccess(access),
        List.of()
    ).iterator().next();

    Assertions.assertEquals(
        List.of("task1"),
        SystemTableCursorFactoryTest.readTaskIds(segment.as(CursorFactory.class), CursorBuildSpec.FULL_SCAN)
    );
  }

  /**
   * The segment asks its provider for the columns that the table's row authorizer reads, even if the query doesn't
   * read them, so the rows can be authorized.
   */
  @Test
  public void testPassesAuthorizationColumnsToProvider()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider =
        new SystemTableCursorFactoryTest.RecordingProvider();
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));
    final Segment segment = wrangler(provider, Set.of("datasource")).getSegmentsForIntervals(
        new SystemTableDataSource("tasks").withAccess(access),
        List.of()
    ).iterator().next();

    final List<Object> taskIds = SystemTableCursorFactoryTest.readTaskIds(
        segment.as(CursorFactory.class),
        CursorBuildSpec.builder().setPhysicalColumns(Set.of("task_id")).build()
    );

    Assertions.assertTrue(provider.columns.isRead("datasource"));
    Assertions.assertEquals(List.of("task1"), taskIds);
  }

  /**
   * Window queries read every row of the segment at once, when the rows are first needed.
   * If reading the provider's rows fails, their iterator is still closed.
   */
  @Test
  public void testWindowReadClosesProviderIteratorOnFailure()
  {
    final AtomicBoolean closed = new AtomicBoolean();
    final Iterator<Object[]> failingRows = new Iterator<>()
    {
      @Override
      public boolean hasNext()
      {
        return true;
      }

      @Override
      public Object[] next()
      {
        throw new IllegalStateException("failed to read rows");
      }
    };
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
        () -> CloseableIterators.wrap(failingRows, () -> closed.set(true)),
        columns,
        maxRows
    );
    final SystemTableSegment segment =
        new SystemTableSegment(
            provider,
            SystemTableCursorFactoryTest.SIGNATURE,
            Set.of(),
            SystemTableAccess.ALL_ROWS,
            QueryContext.empty()
        );

    final RowsAndColumns rowsAndColumns = (RowsAndColumns) segment.as(CloseableShapeshifter.class);
    Assertions.assertThrows(IllegalStateException.class, rowsAndColumns::numRows);
    Assertions.assertTrue(closed.get());
  }

  /**
   * Window queries read the segment without a cursor, whose build spec would carry the query's context, so the
   * segment passes the provider the context it was made for.
   */
  @Test
  public void testPassesQueryContextToProviderWithoutCursor() throws Exception
  {
    final QueryContext queryContext = QueryContext.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH, 10);
    final AtomicReference<QueryContext> receivedContext = new AtomicReference<>();
    final SystemTableDataProvider provider = new SystemTableCursorFactoryTest.RecordingProvider()
    {
      @Override
      public Iterable<SystemTableRowGroup> getRowGroups(
          final List<Filter> filters,
          final SystemTableColumnSelection columns,
          final int maxRows,
          final QueryContext context
      )
      {
        receivedContext.set(context);
        return super.getRowGroups(filters, columns, maxRows);
      }
    };
    final Segment segment = wrangler(provider, Set.of()).getSegmentsForIntervals(
        new SystemTableDataSource("tasks").withAccess(SystemTableAccess.ALL_ROWS),
        List.of(),
        queryContext
    ).iterator().next();

    // The rows are read when they're first needed.
    try (CloseableShapeshifter shapeshifter = segment.as(CloseableShapeshifter.class)) {
      ((RowsAndColumns) shapeshifter).numRows();
    }
    Assertions.assertSame(queryContext, receivedContext.get());
  }

  /**
   * An invalid {@code maxStackTraceFrameDepth} fails a window query on {@code sys.stack_trace}, as it fails a Scan.
   */
  @Test
  public void testRejectsInvalidStackTraceDepthWithoutCursor()
  {
    final SystemTableSegmentWrangler wrangler = new SystemTableSegmentWrangler(
        Map.of(
            StackTraceTableDescriptor.TABLE_NAME,
            new StackTraceTableDataProvider(
                new DruidNode("broker", "localhost", false, 8082, null, true, false),
                Set.of(NodeRole.BROKER)
            )
        ),
        Map.of(StackTraceTableDescriptor.TABLE_NAME, new StackTraceTableDescriptor())
    );
    final Segment segment = wrangler.getSegmentsForIntervals(
        new SystemTableDataSource(StackTraceTableDescriptor.TABLE_NAME).withAccess(SystemTableAccess.ALL_ROWS),
        List.of(),
        // The typed builders reject an out-of-range value, so the invalid context is built with the parameter name.
        QueryContext.of(Map.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH.getName(), 1001))
    ).iterator().next();

    final RowsAndColumns rowsAndColumns = (RowsAndColumns) segment.as(CloseableShapeshifter.class);
    final BadQueryContextException e = Assertions.assertThrows(BadQueryContextException.class, rowsAndColumns::numRows);
    Assertions.assertTrue(e.getMessage().contains("maxStackTraceFrameDepth"), e.getMessage());
  }

  /**
   * A window query on a filtered table reads it through a {@link FilteredSegment}, whose rows are read through a
   * cursor built with {@link CursorBuildSpec#FULL_SCAN}, which has no query context.
   * The provider still gets the context the segment was made for.
   */
  @Test
  public void testPassesQueryContextToProviderThroughFilteredSegment() throws Exception
  {
    final QueryContext queryContext = QueryContext.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH, 10);
    final AtomicReference<QueryContext> receivedContext = new AtomicReference<>();
    final SystemTableDataProvider provider = new SystemTableCursorFactoryTest.RecordingProvider()
    {
      @Override
      public Iterable<SystemTableRowGroup> getRowGroups(
          final List<Filter> filters,
          final SystemTableColumnSelection columns,
          final int maxRows,
          final QueryContext context
      )
      {
        receivedContext.set(context);
        return super.getRowGroups(filters, columns, maxRows);
      }
    };
    final Segment segment = new FilteredSegment(
        wrangler(provider, Set.of()).getSegmentsForIntervals(
            new SystemTableDataSource("tasks").withAccess(SystemTableAccess.ALL_ROWS),
            List.of(),
            queryContext
        ).iterator().next(),
        new SelectorDimFilter("task_id", "task1", null)
    );

    try (CloseableShapeshifter shapeshifter = segment.as(CloseableShapeshifter.class)) {
      Assertions.assertEquals(1, ((RowsAndColumns) shapeshifter).numRows());
    }
    Assertions.assertEquals(
        10,
        receivedContext.get().get(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH)
    );
  }

  /**
   * An invalid {@code maxStackTraceFrameDepth} fails a window query on a filtered {@code sys.stack_trace}.
   */
  @Test
  public void testRejectsInvalidStackTraceDepthThroughFilteredSegment()
  {
    final SystemTableSegmentWrangler wrangler = new SystemTableSegmentWrangler(
        Map.of(
            StackTraceTableDescriptor.TABLE_NAME,
            new StackTraceTableDataProvider(
                new DruidNode("broker", "localhost", false, 8082, null, true, false),
                Set.of(NodeRole.BROKER)
            )
        ),
        Map.of(StackTraceTableDescriptor.TABLE_NAME, new StackTraceTableDescriptor())
    );
    final Segment segment = new FilteredSegment(
        wrangler.getSegmentsForIntervals(
            new SystemTableDataSource(StackTraceTableDescriptor.TABLE_NAME).withAccess(SystemTableAccess.ALL_ROWS),
            List.of(),
            // The typed builders reject an out-of-range value, so the invalid context is built with the parameter name.
            QueryContext.of(Map.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH.getName(), 1001))
        ).iterator().next(),
        new SelectorDimFilter("server", "localhost:8082", null)
    );

    final RowsAndColumns rowsAndColumns = (RowsAndColumns) segment.as(CloseableShapeshifter.class);
    final BadQueryContextException e =
        Assertions.assertThrows(BadQueryContextException.class, rowsAndColumns::numRows);
    Assertions.assertTrue(e.getMessage().contains("maxStackTraceFrameDepth"), e.getMessage());
  }

  private static SystemTableSegmentWrangler wrangler()
  {
    return wrangler(new SystemTableCursorFactoryTest.RecordingProvider(), Set.of());
  }

  private static SystemTableSegmentWrangler wrangler(
      final SystemTableDataProvider provider,
      final Set<String> authorizationColumns
  )
  {
    final SystemTableDescriptor descriptor = new SystemTableDescriptor()
    {
      @Override
      public String getTableName()
      {
        return "tasks";
      }

      @Override
      public Set<NodeRole> getNodeRoles()
      {
        return Set.of();
      }

      @Override
      public RowSignature getRowSignature()
      {
        return SystemTableCursorFactoryTest.SIGNATURE;
      }

      @Override
      public SystemTableRowAuthorizer getRowAuthorizer()
      {
        return (authenticationResult, authorizerMapper) -> SystemTableAccess.ALL_ROWS;
      }

      @Override
      public Set<String> getAuthorizationColumns()
      {
        return authorizationColumns;
      }
    };
    return new SystemTableSegmentWrangler(
        Map.of("tasks", provider),
        Map.of("tasks", descriptor)
    );
  }
}
