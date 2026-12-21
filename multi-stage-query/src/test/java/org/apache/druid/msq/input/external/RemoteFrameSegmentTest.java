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


package org.apache.druid.msq.input.external;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.apache.druid.data.input.impl.HttpInputSourceConfig;
import org.apache.druid.data.input.impl.remote.RemoteConnection;
import org.apache.druid.data.input.impl.remote.RemoteFrameTestUtil;
import org.apache.druid.data.input.impl.remote.RemoteInputSource;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class RemoteFrameSegmentTest
{
  private static final RowSignature PLANNED = RowSignature.builder()
                                                          .add("__time", ColumnType.LONG)
                                                          .add("s", ColumnType.STRING)
                                                          .add("n", ColumnType.LONG)
                                                          .build();

  private final ObjectMapper mapper = new DefaultObjectMapper();
  private HttpServer server;
  private volatile byte[] response;

  static {
    ExpressionProcessing.initializeForTests();
  }

  @BeforeEach
  public void setUp() throws IOException
  {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/druid/v2", exchange -> {
      try (exchange) {
        exchange.getRequestBody().readAllBytes();
        exchange.sendResponseHeaders(200, 0);
        try (final OutputStream out = exchange.getResponseBody()) {
          out.write(response);
        }
      }
    });
    server.start();
  }

  @AfterEach
  public void tearDown()
  {
    server.stop(0);
  }

  @Test
  public void testReadsRowsAcrossFrames() throws IOException
  {
    // Two rows per frame, and the filter skips every row of the second frame.
    // The source returns DOUBLE for the planned LONG column, which selectors convert.
    final RowSignature written = RowSignature.builder()
                                             .add("__time", ColumnType.LONG)
                                             .add("s", ColumnType.STRING)
                                             .add("n", ColumnType.DOUBLE)
                                             .build();
    response = RemoteFrameTestUtil.response(
        mapper,
        written,
        2,
        List.of(
            new Object[]{1L, "a", 1.0},
            new Object[]{2L, "b", 2.0},
            new Object[]{3L, "skip", 3.0},
            new Object[]{4L, "skip", 4.0},
            new Object[]{5L, "é", 5.0}
        )
    );
    final CursorBuildSpec spec =
        CursorBuildSpec.builder()
                       .setFilter(new NotDimFilter(new SelectorDimFilter("s", "skip", null)).toFilter())
                       .setVirtualColumns(VirtualColumns.create(
                           new ExpressionVirtualColumn("v", "n * 10", ColumnType.LONG, ExprMacroTable.nil())
                       ))
                       .build();
    final List<List<Object>> rows = new ArrayList<>();
    try (final CursorHolder holder = cursorFactory().makeCursorHolder(spec)) {
      final Cursor cursor = holder.asCursor();
      final DimensionSelector s = cursor.getColumnSelectorFactory().makeDimensionSelector(DefaultDimensionSpec.of("s"));
      final ColumnValueSelector<?> time = cursor.getColumnSelectorFactory().makeColumnValueSelector("__time");
      final ColumnValueSelector<?> n = cursor.getColumnSelectorFactory().makeColumnValueSelector("n");
      final ColumnValueSelector<?> v = cursor.getColumnSelectorFactory().makeColumnValueSelector("v");
      while (!cursor.isDone()) {
        Assertions.assertTrue(s.supportsLookupNameUtf8());
        final String utf8 = StringUtils.fromUtf8(s.lookupNameUtf8(s.getRow().get(0)).duplicate());
        Assertions.assertEquals(s.lookupName(s.getRow().get(0)), utf8);
        rows.add(Arrays.asList(time.getLong(), utf8, n.getLong(), v.getLong()));
        cursor.advance();
      }
      Assertions.assertThrows(DruidException.class, cursor::reset);
    }
    Assertions.assertEquals(
        List.of(
            List.of(1L, "a", 1L, 10L),
            List.of(2L, "b", 2L, 20L),
            List.of(5L, "é", 5L, 50L)
        ),
        rows
    );
  }

  @Test
  public void testEmptyResult() throws IOException
  {
    response = RemoteFrameTestUtil.response(mapper, PLANNED, 2, List.of());
    try (final CursorHolder holder = cursorFactory().makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      final Cursor cursor = holder.asCursor();
      Assertions.assertTrue(cursor.isDone());
      Assertions.assertTrue(cursor.getColumnSelectorFactory().makeColumnValueSelector("n").isNull());
    }
  }

  private CursorFactory cursorFactory()
  {
    final RemoteInputSource source = RemoteInputSource.table(
        new RemoteConnection(URI.create("http://localhost:" + server.getAddress().getPort()), null, null, null, 0, null),
        "events",
        null,
        null,
        null,
        null,
        RemoteInputSource.TRANSFER_FORMAT_FRAMES,
        true,
        new HttpInputSourceConfig(null, null),
        mapper
    ).withPlannedQuery("SELECT __time, s, n FROM events", false, PLANNED, List.of(), Map.of(), null);
    final CursorFactory cursorFactory = new RemoteFrameSegment(source, PLANNED).as(CursorFactory.class);
    Assertions.assertEquals(PLANNED, cursorFactory.getRowSignature());
    return cursorFactory;
  }
}
