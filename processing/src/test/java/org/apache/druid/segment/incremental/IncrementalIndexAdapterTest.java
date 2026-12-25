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

package org.apache.druid.segment.incremental;

import com.fasterxml.jackson.core.JsonProcessingException;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.BaseProgressIndicator;
import org.apache.druid.segment.CloserExtension;
import org.apache.druid.segment.ColumnTaskRunner;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.IndexableAdapter;
import org.apache.druid.segment.RowIterator;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.CloseableIndexed;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.data.IncrementalIndexTest;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

@ParameterizedClass

@MethodSource("constructorFeeder")
public class IncrementalIndexAdapterTest extends InitializedNullHandlingTest
{
  private static final IndexSpec INDEX_SPEC =
      IndexSpec.builder()
               .withBitmapSerdeFactory(new ConciseBitmapSerdeFactory())
               .withDimensionCompression(CompressionStrategy.LZ4)
               .withMetricCompression(CompressionStrategy.LZ4)
               .withLongEncoding(CompressionFactory.LongEncodingStrategy.LONGS)
               .build();

  public final IncrementalIndexCreator indexCreator;

  @RegisterExtension
  public final CloserExtension closer = new CloserExtension(false);

  public IncrementalIndexAdapterTest(String indexType) throws JsonProcessingException
  {
    indexCreator = closer.closeLater(new IncrementalIndexCreator(indexType, (builder, args) -> builder
        .setSimpleTestingIndexSchema("rollup".equals(args[0]), null, new CountAggregatorFactory("count"))
        .setMaxRowCount(1_000_000)
        .build()
    ));
  }

  public static Collection<?> constructorFeeder()
  {
    return IncrementalIndexCreator.getAppendableIndexTypes();
  }

  @Test
  public void testGetBitmapIndex() throws Exception
  {
    final long timestamp = System.currentTimeMillis();
    IncrementalIndex incrementalIndex = indexCreator.createIndex("rollup");
    IncrementalIndexTest.populateIndex(timestamp, incrementalIndex);
    IndexableAdapter adapter = new IncrementalIndexAdapter(
        incrementalIndex.getInterval(),
        incrementalIndex,
        INDEX_SPEC.getBitmapSerdeFactory().getBitmapFactory()
    );
    String dimension = "dim1";
    try (CloseableIndexed<String> dimValueLookup = adapter.getDimValueLookup(dimension)) {
      for (int i = 0; i < dimValueLookup.size(); i++) {
        BitmapValues bitmapValues = adapter.getBitmapValues(dimension, i);
        Assertions.assertEquals(1, bitmapValues.size());
      }
    }
  }

  @Test
  public void testNumRowsOfClosedIndex()
  {
    final IncrementalIndex index = indexCreator.createIndex("plain");
    IncrementalIndexTest.populateIndex(System.currentTimeMillis(), index);
    final Interval interval = index.getInterval();
    index.close();

    final IndexableAdapter adapter =
        new IncrementalIndexAdapter(interval, index, INDEX_SPEC.getBitmapSerdeFactory().getBitmapFactory());
    // The index has released its rows, but still returns how many it had.
    Assertions.assertEquals(2, index.numRows());
    Assertions.assertEquals(0, adapter.getNumRows());
    Assertions.assertFalse(adapter.getRows().moveToNext());
  }

  @Test
  public void testReadRowsWithHelperThreads() throws Exception
  {
    final long timestamp = System.currentTimeMillis();
    final IncrementalIndex index = indexCreator.createIndex("plain");
    // The dictionary must also have a null if some rows have no value, but these are not part of its rows.
    final Map<String, Map<String, List<Integer>>> expected = new HashMap<>();
    expected.put("always", new HashMap<>());
    expected.put("notInOneRow", new HashMap<>(Collections.singletonMap(null, List.of())));
    expected.put("late", new HashMap<>(Collections.singletonMap(null, List.of())));
    for (int row = 0; row < 5000; row++) {
      final Map<String, Object> event = new HashMap<>();
      event.put("always", List.of("a" + row % 7));
      if (row != 4000) {
        event.put("notInOneRow", List.of("b" + row % 100));
      }
      if (row >= 3000) {
        event.put("late", List.of("c" + row % 2, "d"));
      }
      for (Map.Entry<String, Object> entry : event.entrySet()) {
        for (Object value : (List<?>) entry.getValue()) {
          expected.get(entry.getKey()).computeIfAbsent((String) value, k -> new ArrayList<>()).add(row);
        }
      }
      index.add(new MapBasedInputRow(timestamp + row, List.copyOf(event.keySet()), event));
    }

    final IndexableAdapter adapter = new IncrementalIndexAdapter(
        index.getInterval(),
        index,
        INDEX_SPEC.getBitmapSerdeFactory().getBitmapFactory(),
        new ColumnTaskRunner(new HelperThreadPool(3), new BaseProgressIndicator())
    );

    for (String dimension : expected.keySet()) {
      final Map<String, List<Integer>> actual = new HashMap<>();
      try (CloseableIndexed<String> values = adapter.getDimValueLookup(dimension)) {
        for (int id = 0; id < values.size(); id++) {
          actual.put(values.get(id), new IntArrayList(adapter.getBitmapValues(dimension, id).iterator()));
        }
      }
      Assertions.assertEquals(expected.get(dimension), actual, dimension);
    }
  }

  @Test
  public void testGetRowsIterable() throws Exception
  {
    final long timestamp = System.currentTimeMillis();
    IncrementalIndex toPersist1 = indexCreator.createIndex("rollup");
    IncrementalIndexTest.populateIndex(timestamp, toPersist1);

    final IndexableAdapter incrementalAdapter = new IncrementalIndexAdapter(
        toPersist1.getInterval(),
        toPersist1,
        INDEX_SPEC.getBitmapSerdeFactory()
                  .getBitmapFactory()
    );

    RowIterator rows = incrementalAdapter.getRows();
    List<Integer> rowNums = new ArrayList<>();
    while (rows.moveToNext()) {
      rowNums.add(rows.getPointer().getRowNum());
    }
    Assertions.assertEquals(2, rowNums.size());
    Assertions.assertEquals(0, (long) rowNums.get(0));
    Assertions.assertEquals(1, (long) rowNums.get(1));
  }

  @Test
  public void testGetRowsIterableNoRollup() throws Exception
  {
    final long timestamp = System.currentTimeMillis();
    IncrementalIndex toPersist1 = indexCreator.createIndex("plain");
    IncrementalIndexTest.populateIndex(timestamp, toPersist1);
    IncrementalIndexTest.populateIndex(timestamp, toPersist1);
    IncrementalIndexTest.populateIndex(timestamp, toPersist1);


    ArrayList<Integer> dim1Vals = new ArrayList<>();
    for (IncrementalIndexRow row : toPersist1.getFacts().keySet()) {
      dim1Vals.add(((int[]) row.getDims()[0])[0]);
    }
    ArrayList<Integer> dim2Vals = new ArrayList<>();
    for (IncrementalIndexRow row : toPersist1.getFacts().keySet()) {
      dim2Vals.add(((int[]) row.getDims()[1])[0]);
    }

    final IndexableAdapter incrementalAdapter = new IncrementalIndexAdapter(
        toPersist1.getInterval(),
        toPersist1,
        INDEX_SPEC.getBitmapSerdeFactory()
                  .getBitmapFactory()
    );

    RowIterator rows = incrementalAdapter.getRows();
    List<String> rowStrings = new ArrayList<>();
    while (rows.moveToNext()) {
      rowStrings.add(rows.getPointer().toString());
    }

    Function<Integer, String> getExpected = (rowNumber) -> {
      if (rowNumber < 3) {
        return StringUtils.format(
            "RowPointer{indexNum=0, rowNumber=%s, timestamp=%s, dimensions={dim1=1, dim2=2}, metrics={count=1}}",
            rowNumber,
            timestamp
        );
      } else {
        return StringUtils.format(
            "RowPointer{indexNum=0, rowNumber=%s, timestamp=%s, dimensions={dim1=3, dim2=4}, metrics={count=1}}",
            rowNumber,
            timestamp
        );
      }
    };


    // without sorting, output would be
    //    RowPointer{indexNum=0, rowNumber=0, timestamp=1533347274588, dimensions={dim1=1, dim2=2}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=1, timestamp=1533347274588, dimensions={dim1=3, dim2=4}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=2, timestamp=1533347274588, dimensions={dim1=1, dim2=2}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=3, timestamp=1533347274588, dimensions={dim1=3, dim2=4}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=4, timestamp=1533347274588, dimensions={dim1=1, dim2=2}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=5, timestamp=1533347274588, dimensions={dim1=3, dim2=4}, metrics={count=1}}
    // but with sorting, output should be
    //    RowPointer{indexNum=0, rowNumber=0, timestamp=1533347361396, dimensions={dim1=1, dim2=2}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=1, timestamp=1533347361396, dimensions={dim1=1, dim2=2}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=2, timestamp=1533347361396, dimensions={dim1=1, dim2=2}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=3, timestamp=1533347361396, dimensions={dim1=3, dim2=4}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=4, timestamp=1533347361396, dimensions={dim1=3, dim2=4}, metrics={count=1}}
    //    RowPointer{indexNum=0, rowNumber=5, timestamp=1533347361396, dimensions={dim1=3, dim2=4}, metrics={count=1}}

    Assertions.assertEquals(6, rowStrings.size());
    for (int i = 0; i < 6; i++) {
      if (i % 2 == 0) {
        Assertions.assertEquals(0, (long) dim1Vals.get(i));
        Assertions.assertEquals(0, (long) dim2Vals.get(i));
      } else {
        Assertions.assertEquals(1, (long) dim1Vals.get(i));
        Assertions.assertEquals(1, (long) dim2Vals.get(i));
      }
      Assertions.assertEquals(getExpected.apply(i), rowStrings.get(i));
    }
  }
}
