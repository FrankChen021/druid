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

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import org.apache.druid.frame.wire.FrameWireTransferable;
import org.apache.druid.guice.DruidSecondaryModule;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.DefaultGenericQueryMetricsFactory;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.operator.window.WindowOperatorFactory;
import org.apache.druid.query.operator.window.ranking.WindowRowNumberProcessor;
import org.apache.druid.query.rowsandcols.LazilyDecoratedRowsAndColumns;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.MultiFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.semantic.DefaultRowsAndColumnsDecorator;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.ArrayListSegment;
import org.apache.druid.segment.FilteredSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class WindowOperatorQueryQueryRunnerFactoryTest
{
  private static final RowSignature SIGNATURE = RowSignature.builder().add("value", ColumnType.STRING).build();

  /**
   * The merged results keep materialized rows that don't fit in one frame as one {@link RowsAndColumns}.
   * Window operators partition each {@link RowsAndColumns} on their own, so a window over all the rows, such as
   * {@code ROW_NUMBER() OVER ()}, would otherwise restart at each frame.
   */
  @Test
  public void testMergedResultsKeepRowsInSeveralFramesTogether()
  {
    final Object[][] values = new Object[1_000][];
    for (int i = 0; i < values.length; i++) {
      values[i] = new Object[]{"value" + i};
    }
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(
        values,
        SIGNATURE
    );
    final LazilyDecoratedRowsAndColumns decorated =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(900), null, null, 4_096L);
    final QueryRunner<RowsAndColumns> runner = (queryPlus, responseContext) -> Sequences.simple(List.of(decorated));

    final WindowOperatorQueryQueryRunnerFactory factory = new WindowOperatorQueryQueryRunnerFactory(
        new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance())
    );
    final List<RowsAndColumns> results =
        factory.mergeRunners(null, List.of(runner)).run(QueryPlus.wrap(query())).toList();
    Assertions.assertNull(decorated.toFrameRowsAndColumns(), "the rows should take several frames");
    Assertions.assertEquals(1, results.size());

    final Operator window = new WindowOperatorFactory(new WindowRowNumberProcessor("rowNumber")).wrap(
        new NaivePartitioningOperatorFactory(List.of()).wrap(new SequenceOperator(Sequences.simple(results)))
    );
    final List<RowsAndColumns> windowed = new OperatorSequence(() -> window).toList();
    Assertions.assertEquals(1, windowed.size());
    final ColumnAccessor rowNumbers = windowed.get(0).findColumn("rowNumber").toAccessor();
    Assertions.assertEquals(900, rowNumbers.numRows());
    Assertions.assertEquals(900, rowNumbers.getInt(899));
  }

  @Test
  public void testImplicitScansRespectMaterializationLimit()
  {
    final ArrayListSegment<String> segment = new ArrayListSegment<>(
        new ArrayList<>(List.of("x".repeat(2_000))),
        column -> row -> "value".equals(column) ? row : null,
        SIGNATURE
    );
    assertLimited(segment, Intervals.utc(0, 1));
    assertLimited(new FilteredSegment(segment, null), Intervals.ETERNITY);
  }

  private static void assertLimited(final Segment segment, final Interval interval)
  {
    final WindowOperatorQueryQueryToolChest toolChest =
        new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance());
    final WindowOperatorQueryQueryRunnerFactory factory = new WindowOperatorQueryQueryRunnerFactory(toolChest);
    final WindowOperatorQuery query = new WindowOperatorQuery(
        new TableDataSource("test"),
        new LegacySegmentSpec(interval),
        QueryContext.ofMap(QueryContextParameters.MAX_BYTES_MATERIALIZED_IN_WINDOW, 1_024L),
        SIGNATURE,
        List.of(),
        List.of()
    );
    final QueryRunner<RowsAndColumns> runner = factory.mergeRunners(null, List.of(factory.createRunner(segment)));
    final ResourceLimitExceededException e = Assertions.assertThrows(
        ResourceLimitExceededException.class,
        () -> toolChest.mergeResults(runner).run(QueryPlus.wrap(query)).toList()
    );
    Assertions.assertTrue(e.getMessage().contains("maxBytesMaterializedInWindow"), e.getMessage());
  }

  @Test
  public void testIntermediateFramesRemainOneLeafAfterTransfer() throws IOException
  {
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.builder()
        .add("value", ColumnType.STRING, "a".repeat(300), "b".repeat(300), "c".repeat(300))
        .build();
    final LazilyDecoratedRowsAndColumns batch =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(3), null, null, 768L);
    final MultiFrameRowsAndColumns leaf = Assertions.assertInstanceOf(
        MultiFrameRowsAndColumns.class,
        intermediateResults(batch).getFirst()
    );
    Assertions.assertEquals(2, leaf.getFrames().size());
    final RowsAndColumns single = leaf.getFrames().getFirst();

    for (final boolean legacy : List.of(true, false)) {
      final List<ObjectMapper> mappers = List.of(
          new DefaultObjectMapper(),
          new DefaultObjectMapper(new SmileFactory(), null)
      );
      for (final ObjectMapper mapper : mappers) {
        DruidSecondaryModule.attachWireTransferables(
            mapper,
            Map.of(StringUtils.toUtf8ByteBuffer(FrameWireTransferable.TYPE), new FrameWireTransferable.Deserializer()),
            legacy
        );
        final byte[] encoded = mapper.writeValueAsBytes(List.of(single, leaf, single));
        final RowsAndColumns[] decoded = mapper.readValue(encoded, RowsAndColumns[].class);
        Assertions.assertEquals(3, decoded.length);
        Assertions.assertEquals(single.numRows(), decoded[0].numRows());
        Assertions.assertEquals(single.numRows(), decoded[2].numRows());
        Assertions.assertEquals(3, decoded[1].numRows());
        Assertions.assertEquals("c".repeat(300), decoded[1].findColumn("value").toAccessor().getObject(2));
        final Operator window = new WindowOperatorFactory(new WindowRowNumberProcessor("rn")).wrap(
            new NaivePartitioningOperatorFactory(List.of()).wrap(InlineScanOperator.make(decoded[1]))
        );
        final RowsAndColumns ranked = new OperatorSequence(() -> window).toList().getFirst();
        Assertions.assertEquals(3, ranked.findColumn("rn").toAccessor().getInt(2));
      }
    }
  }

  @Test
  public void testFramesLargerThanJsonStringLimit() throws IOException
  {
    final String value = "x".repeat(16_384);
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.builder()
        .add("value", ColumnType.STRING, value, value)
        .build();
    final LazilyDecoratedRowsAndColumns batch =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(2), null, null, 24_576L);
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(8_192).build());
    DruidSecondaryModule.attachWireTransferables(mapper, Map.of(), true);
    final byte[] encoded = mapper.writeValueAsBytes(intermediateResults(batch));
    final RowsAndColumns[] decoded = mapper.readValue(new ByteArrayInputStream(encoded), RowsAndColumns[].class);
    Assertions.assertEquals(1, decoded.length);
    Assertions.assertEquals(value, decoded[0].findColumn("value").toAccessor().getObject(1));
  }

  @Test
  public void testMalformedFrameGroup() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    DruidSecondaryModule.attachWireTransferables(mapper, Map.of(), true);
    for (final List<?> invalid : List.of(List.of(), List.of(1))) {
      final byte[] bytes = mapper.writeValueAsBytes(List.of(SIGNATURE, invalid));
      Assertions.assertThrows(MismatchedInputException.class, () -> mapper.readValue(bytes, RowsAndColumns[].class));
    }
  }

  @Test
  public void testIntermediateFramePreservesProjection()
  {
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.builder()
        .add("value", ColumnType.STRING, "one", "two")
        .add("other", new long[]{1L, 2L})
        .build();
    final DefaultRowsAndColumnsDecorator first = new DefaultRowsAndColumnsDecorator(rows);
    first.setOffsetLimit(OffsetLimit.limit(2));
    final ColumnBasedFrameRowsAndColumns backing = Assertions.assertInstanceOf(
        ColumnBasedFrameRowsAndColumns.class,
        ((LazilyDecoratedRowsAndColumns) first.toRowsAndColumns()).toFrameRowsAndColumns()
    );
    final RowsAndColumns projected = new DefaultRowsAndColumnsDecorator(backing).restrictColumns(List.of("value"));
    final List<RowsAndColumns> results = intermediateResults(projected);
    Assertions.assertEquals(1, results.size());
    final ColumnBasedFrameRowsAndColumns frame =
        Assertions.assertInstanceOf(ColumnBasedFrameRowsAndColumns.class, results.getFirst());
    Assertions.assertEquals(SIGNATURE, frame.getSignature());
    Assertions.assertNull(frame.findColumn("other"));
    Assertions.assertEquals("two", frame.findColumn("value").toAccessor().getObject(1));
  }

  @Test
  public void testIntermediateResultsSkipAbsentFrames()
  {
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.builder().add("value", ColumnType.STRING, "a").build();
    final LazilyDecoratedRowsAndColumns empty =
        new LazilyDecoratedRowsAndColumns(rows, Intervals.utc(1, 2), null, null, OffsetLimit.NONE, null, null, null);
    Assertions.assertTrue(intermediateResults(empty).isEmpty());
  }

  private static List<RowsAndColumns> intermediateResults(final RowsAndColumns batch)
  {
    final WindowOperatorQueryQueryToolChest toolChest =
        new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance());
    final WindowOperatorQueryQueryRunnerFactory factory = new WindowOperatorQueryQueryRunnerFactory(toolChest);
    final QueryRunner<RowsAndColumns> runner = (queryPlus, responseContext) -> Sequences.of(batch);
    final QueryRunner<RowsAndColumns> server = toolChest.mergeResults(factory.mergeRunners(null, List.of(runner)));
    return server.run(QueryPlus.wrap(query().withOverriddenContext(QueryContextParameters.UNRAVEL, false))).toList();
  }

  private static WindowOperatorQuery query()
  {
    return new WindowOperatorQuery(
        new QueryDataSource(
            Druids.newScanQueryBuilder()
                  .dataSource(new TableDataSource("test"))
                  .intervals(new LegacySegmentSpec(Intervals.ETERNITY))
                  .columns("value")
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                  .context(new HashMap<>())
                  .build()
        ),
        new LegacySegmentSpec(Intervals.ETERNITY),
        new HashMap<>(),
        SIGNATURE,
        List.of(),
        List.of()
    );
  }
}
