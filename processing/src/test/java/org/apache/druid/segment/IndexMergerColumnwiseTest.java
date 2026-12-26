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

package org.apache.druid.segment;

import com.google.common.base.Throwables;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.MustBeClosed;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntList;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnFormat;
import org.apache.druid.segment.column.StringUtf8DictionaryEncodedColumn;
import org.apache.druid.segment.data.BitmapValues;
import org.apache.druid.segment.data.CloseableIndexed;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexAdapter;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.nested.GlobalDictionaryEncodedFieldColumnWriter;
import org.apache.druid.segment.nested.NestedDataColumnSerializer;
import org.apache.druid.segment.projections.TableClusterGroupSpec;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.WriteOutBytes;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Tests that {@link IndexMergerBase#mergeColumns} writes the same segments column by column as row by row,
 * and that it cleans up if a column fails.
 */
public class IndexMergerColumnwiseTest extends InitializedNullHandlingTest
{
  private static final int NUM_RANDOM_TESTS = 40;
  private static final HelperThreadPool NO_HELPER_THREADS = new HelperThreadPool(0);
  private static final HelperThreadPool HELPER_THREAD_POOL = new HelperThreadPool(4);
  /**
   * The number of threads determines how many columns of an in-memory index are written together.
   */
  private static final List<HelperThreadPool> HELPER_THREAD_POOLS = List.of(
      NO_HELPER_THREADS,
      new HelperThreadPool(1),
      HELPER_THREAD_POOL
  );
  private static final IndexIO INDEX_IO = TestHelper.getTestIndexIO();
  private static final IndexSpec INDEX_SPEC = IndexSpec.getDefault();
  private static final AggregatorFactory[] AGGREGATORS = {
      new CountAggregatorFactory("count"),
      new LongSumAggregatorFactory("sum", "number")
  };

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private int numRolledUpRows = 0;

  @Test
  public void testSameFilesAsRowByRowV9() throws IOException
  {
    for (int seed = 0; seed < NUM_RANDOM_TESTS; seed++) {
      final HelperThreadPool helperThreadPool = HELPER_THREAD_POOLS.get(seed / 3 % HELPER_THREAD_POOLS.size());
      assertSameFilesAsRowByRow(
          seed,
          new TestMergerV9(true, helperThreadPool, writeOutMediumFactory(seed)),
          new TestMergerV9(false, helperThreadPool, writeOutMediumFactory(seed))
      );
    }
    assertManyRowsRolledUp();
  }

  @Test
  public void testSameFilesAsRowByRowV10() throws IOException
  {
    for (int seed = 0; seed < NUM_RANDOM_TESTS; seed++) {
      assertSameFilesAsRowByRow(
          seed,
          new TestMergerV10(true, writeOutMediumFactory(seed)),
          new TestMergerV10(false, writeOutMediumFactory(seed))
      );
    }
    assertManyRowsRolledUp();
  }

  private void assertManyRowsRolledUp()
  {
    // So many that some of them must be in another block of rows than the first row with the same dimensions.
    Assertions.assertTrue(numRolledUpRows > 1000, "rolled up rows: " + numRolledUpRows);
  }

  private static SegmentWriteOutMediumFactory writeOutMediumFactory(int seed)
  {
    switch (seed % 3) {
      case 0:
        return TmpFileSegmentWriteOutMediumFactory.instance();
      case 1:
        return OffHeapMemorySegmentWriteOutMediumFactory.instance();
      default:
        return OnHeapMemorySegmentWriteOutMediumFactory.instance();
    }
  }

  private void assertSameFilesAsRowByRow(int seed, IndexMergerBase columnwise, IndexMergerBase rowByRow)
      throws IOException
  {
    final RandomIncrementalIndexes data = new RandomIncrementalIndexes(seed);
    final List<QueryableIndex> persisted = new ArrayList<>();
    try {
      for (IncrementalIndex index : data.indexes) {
        final File expected = rowByRow.persist(index, temporaryFolder.newFolder(), data.indexSpec, null);
        final File actual = columnwise.persist(index, temporaryFolder.newFolder(), data.indexSpec, null);
        assertSameFiles(expected, actual, seed);
        persisted.add(INDEX_IO.loadIndex(actual));
        assertBitmapsMatchValues(persisted.get(persisted.size() - 1));
      }

      // Projections without a time column can only be merged from persisted indexes.
      final boolean mergeFromMemory = !data.useProjection && data.random.nextInt(3) == 0;
      final List<IndexableAdapter> adapters = new ArrayList<>();
      for (int i = 0; i < persisted.size(); i++) {
        final IncrementalIndex index = data.indexes.get(i);
        adapters.add(
            mergeFromMemory
            ? new IncrementalIndexAdapter(
                index.getInterval(),
                index,
                data.indexSpec.getBitmapSerdeFactory().getBitmapFactory()
            )
            : new QueryableIndexIndexableAdapter(persisted.get(i))
        );
      }
      final int maxColumnsToMerge = data.random.nextInt(3) == 0 ? 40 : IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE;
      for (boolean rollup : new boolean[]{false, true}) {
        final File expected = rowByRow.merge(
            adapters,
            rollup,
            combiningAggregators(data.aggregators),
            temporaryFolder.newFolder(),
            null,
            data.indexSpec,
            maxColumnsToMerge
        );
        final File actual = columnwise.merge(
            adapters,
            rollup,
            combiningAggregators(data.aggregators),
            temporaryFolder.newFolder(),
            null,
            data.indexSpec,
            maxColumnsToMerge
        );
        assertSameFiles(expected, actual, seed);
        try (QueryableIndex merged = INDEX_IO.loadIndex(actual)) {
          assertBitmapsMatchValues(merged);
          numRolledUpRows += adapters.stream().mapToInt(IndexableAdapter::getNumRows).sum() - merged.getNumRows();
        }
      }
    }
    finally {
      persisted.forEach(QueryableIndex::close);
      data.indexes.forEach(IncrementalIndex::close);
    }
  }

  private static AggregatorFactory[] combiningAggregators(AggregatorFactory[] aggregators)
  {
    return Arrays.stream(aggregators).map(AggregatorFactory::getCombiningFactory).toArray(AggregatorFactory[]::new);
  }

  private static void assertSameFiles(File expected, File actual, int seed) throws IOException
  {
    final TreeMap<String, byte[]> expectedFiles = readFiles(expected);
    final TreeMap<String, byte[]> actualFiles = readFiles(actual);
    Assertions.assertEquals(expectedFiles.keySet(), actualFiles.keySet(), () -> "seed " + seed);
    Assertions.assertFalse(expectedFiles.isEmpty());
    expectedFiles.forEach(
        (name, bytes) -> Assertions.assertArrayEquals(
            bytes,
            actualFiles.get(name),
            () -> StringUtils.format("seed %s, file %s", seed, name)
        )
    );
  }

  /**
   * The contents of all files. Directories have the content null.
   */
  private static TreeMap<String, byte[]> readFiles(File directory) throws IOException
  {
    final TreeMap<String, byte[]> files = new TreeMap<>();
    try (Stream<Path> paths = Files.walk(directory.toPath())) {
      for (Path path : paths.skip(1).collect(Collectors.toList())) {
        files.put(
            directory.toPath().relativize(path).toString(),
            Files.isDirectory(path) ? null : Files.readAllBytes(path)
        );
      }
    }
    return files;
  }

  /**
   * Compares the rows of each value in the bitmap index with the rows that contain the value.
   */
  private static void assertBitmapsMatchValues(QueryableIndex index) throws IOException
  {
    final QueryableIndexIndexableAdapter adapter = new QueryableIndexIndexableAdapter(index);
    for (String dimension : index.getAvailableDimensions()) {
      try (Closeable column = index.getColumnHolder(dimension).getColumn()) {
        if (!(column instanceof StringUtf8DictionaryEncodedColumn)
            || !index.getColumnCapabilities(dimension).hasBitmapIndexes()) {
          continue;
        }
        final StringUtf8DictionaryEncodedColumn strings = (StringUtf8DictionaryEncodedColumn) column;
        final List<IntList> expected = new ArrayList<>();
        for (int id = 0; id < strings.getCardinality(); id++) {
          expected.add(new IntArrayList());
        }
        for (int row = 0; row < index.getNumRows(); row++) {
          final Set<Integer> ids = new HashSet<>();
          if (strings.hasMultipleValues()) {
            final IndexedInts values = strings.getMultiValueRow(row);
            for (int i = 0; i < values.size(); i++) {
              ids.add(values.get(i));
            }
            if (ids.isEmpty()) {
              // Rows without a value are part of the rows of null.
              ids.add(0);
            }
          } else {
            ids.add(strings.getSingleValueRow(row));
          }
          for (int id : ids) {
            expected.get(id).add(row);
          }
        }
        for (int id = 0; id < strings.getCardinality(); id++) {
          final IntList actual = new IntArrayList();
          final IntIterator rows = adapter.getBitmapValues(dimension, id).iterator();
          while (rows.hasNext()) {
            actual.add(rows.nextInt());
          }
          Assertions.assertEquals(expected.get(id), actual, dimension);
        }
      }
    }
  }

  @Test
  public void testOneThread() throws IOException
  {
    final Set<Thread> threads = ConcurrentHashMap.newKeySet();
    final List<IndexableAdapter> adapters = makeAdapters(
        (columnName, row) -> threads.add(Thread.currentThread())
    );
    final SegmentWriteOutMediumFactory writeOutMediumFactory = TmpFileSegmentWriteOutMediumFactory.instance();
    final File expected = merge(new TestMergerV9(false, NO_HELPER_THREADS, writeOutMediumFactory), adapters);
    final File actual = merge(new TestMergerV9(true, NO_HELPER_THREADS, writeOutMediumFactory), adapters);
    assertSameFiles(expected, actual, 0);
    Assertions.assertEquals(Collections.singleton(Thread.currentThread()), threads);
  }

  /**
   * In an in-memory index, the values of a row are close to each other, so its columns must not be read one by one.
   */
  @Test
  public void testColumnsOfInMemoryIndexesAreReadInTurns() throws IOException
  {
    final List<String> reads = new ArrayList<>();
    final List<IndexableAdapter> adapters = makeAdapters((columnName, row) -> reads.add(columnName));
    merge(new TestMergerV9(true, NO_HELPER_THREADS, TmpFileSegmentWriteOutMediumFactory.instance()), adapters);

    // The values of string columns have been copied into arrays before.
    final List<String> columns = List.of("__time", "json", "count", "sum");
    final int lastStart = columns.stream().mapToInt(reads::indexOf).max().getAsInt();
    final int firstEnd = columns.stream().mapToInt(reads::lastIndexOf).min().getAsInt();
    Assertions.assertTrue(lastStart < firstEnd, "last start " + lastStart + ", first end " + firstEnd);
  }

  /**
   * The parts of a nested column can all read the objects of an in-memory index. Those of a segment must be decoded,
   * so they are only read once.
   */
  @Test
  public void testNestedColumnIsOnlySplitInMemory() throws IOException
  {
    final AtomicInteger numSelectors = new AtomicInteger();
    final ReadListener listener = (name, position) -> {
      if ("selector of json".equals(name)) {
        numSelectors.incrementAndGet();
      }
    };
    final List<IndexableAdapter> inMemory = makeAdapters(listener);
    final IndexMerger rowByRow =
        new TestMergerV9(false, NO_HELPER_THREADS, OnHeapMemorySegmentWriteOutMediumFactory.instance());
    try (QueryableIndex segment = INDEX_IO.loadIndex(merge(rowByRow, inMemory))) {
      final List<IndexableAdapter> segments = List.of(
          new ListeningAdapter("segment", new QueryableIndexIndexableAdapter(segment), listener)
      );
      // One part for the objects, and one for each of the two fields if there are enough threads.
      final int[] expectedNumParts = {1, 2, 3};
      for (int i = 0; i < expectedNumParts.length; i++) {
        final IndexMerger merger =
            new TestMergerV9(true, HELPER_THREAD_POOLS.get(i), OnHeapMemorySegmentWriteOutMediumFactory.instance());
        numSelectors.set(0);
        merge(merger, inMemory);
        Assertions.assertEquals(expectedNumParts[i] * inMemory.size(), numSelectors.get());
        numSelectors.set(0);
        merge(merger, segments);
        Assertions.assertEquals(1, numSelectors.get());
      }
    }
  }

  @Test
  public void testValuesOfFinishedColumnsAreReleased() throws IOException
  {
    final List<IndexableAdapter> adapters = new ArrayList<>();
    final List<Boolean> released = new ArrayList<>();
    adapters.addAll(
        makeAdapters(
            (name, position) -> {
              // dim2 has more values than dim1, so it is written first.
              if ("bitmaps of dim1".equals(name) && position == 0) {
                adapters.forEach(adapter -> released.add(isReleased(((ListeningAdapter) adapter).selectors.get("dim2"))));
              }
            }
        )
    );
    merge(new TestMergerV9(true, NO_HELPER_THREADS, TmpFileSegmentWriteOutMediumFactory.instance()), adapters);
    // Both adapters check the selectors of both.
    Assertions.assertEquals(List.of(true, true, true, true), released);
  }

  private static boolean isReleased(WeakReference<?> reference)
  {
    for (int i = 0; i < 100 && reference.get() != null; i++) {
      System.gc();
      Uninterruptibles.sleepUninterruptibly(Duration.ofMillis(10));
    }
    return reference.get() == null;
  }

  @Test
  public void testFailureOfOneColumn() throws IOException
  {
    final Map<String, Integer> failingReads = Map.of(
        "dim1", 1500,
        "dim2", 1500,
        "sum", 1500,
        "__time", 1500,
        "json", 1500,
        "dictionary of dim1", 0,
        "dictionary of json", 0,
        "bitmaps of dim2", 50,
        "row order of adapter 1", 0
    );
    for (HelperThreadPool helperThreadPool : HELPER_THREAD_POOLS) {
      for (Map.Entry<String, Integer> failingRead : failingReads.entrySet()) {
        final RuntimeException failure = new RuntimeException(failingRead.getKey());
        final List<IndexableAdapter> adapters = makeAdapters(
            (name, position) -> {
              if (failingRead.getKey().equals(name) && failingRead.getValue() == position) {
                throw failure;
              }
            }
        );
        final File outDir = temporaryFolder.newFolder();
        final RuntimeException e = Assertions.assertThrows(
            RuntimeException.class,
            () -> merge(
                new TestMergerV9(true, helperThreadPool, TmpFileSegmentWriteOutMediumFactory.instance()),
                adapters,
                outDir
            )
        );
        Assertions.assertSame(failure, e);
        assertNothingLeft(outDir, adapters);
      }
    }
  }

  /**
   * If the data that is written needs memory, only one nested field at a time should need it.
   */
  @Test
  public void testNestedFieldsAreNotFinishedEarlyInMemory() throws IOException
  {
    for (HelperThreadPool helperThreadPool : HELPER_THREAD_POOLS) {
      for (boolean inMemory : new boolean[]{false, true}) {
        final AtomicInteger numCalls = new AtomicInteger();
        merge(
            new TestMergerV9(
                true,
                helperThreadPool,
                directory -> new ListeningMedium(
                    OnHeapMemorySegmentWriteOutMediumFactory.instance().makeSegmentWriteOutMedium(directory),
                    inMemory,
                    numCalls::incrementAndGet
                )
            ),
            makeAdapters((name, position) -> {})
        );
        Assertions.assertEquals(!inMemory && helperThreadPool != NO_HELPER_THREADS, numCalls.get() > 0);
      }
    }
  }

  @Test
  public void testFailureWhileNestedFieldsAreFinished() throws IOException
  {
    for (HelperThreadPool helperThreadPool : HELPER_THREAD_POOLS) {
      if (helperThreadPool == NO_HELPER_THREADS) {
        continue;
      }
      for (int failingCall : new int[]{1, 2, 7, 12}) {
        final RuntimeException failure = new RuntimeException("call " + failingCall);
        final AtomicInteger numCalls = new AtomicInteger();
        final List<IndexableAdapter> adapters = makeAdapters((name, position) -> {});
        final File outDir = temporaryFolder.newFolder();
        final RuntimeException e = Assertions.assertThrows(
            RuntimeException.class,
            () -> merge(
                new TestMergerV9(
                    true,
                    helperThreadPool,
                    directory -> new ListeningMedium(
                        TmpFileSegmentWriteOutMediumFactory.instance().makeSegmentWriteOutMedium(directory),
                        false,
                        () -> {
                          if (numCalls.incrementAndGet() == failingCall) {
                            throw failure;
                          }
                        }
                    )
                ),
                adapters,
                outDir
            )
        );
        Assertions.assertSame(failure, e);
        assertNothingLeft(outDir, adapters);
      }
    }
  }

  @Test
  public void testInterruptWhileNestedFieldsAreFinished() throws IOException
  {
    final Thread callingThread = Thread.currentThread();
    for (SegmentWriteOutMediumFactory mediumFactory : List.of(
        OnHeapMemorySegmentWriteOutMediumFactory.instance(),
        TmpFileSegmentWriteOutMediumFactory.instance()
    )) {
      for (HelperThreadPool helperThreadPool : HELPER_THREAD_POOLS) {
        if (helperThreadPool == NO_HELPER_THREADS) {
          continue;
        }
        final List<IndexableAdapter> adapters = makeAdapters((name, position) -> {});
        final File outDir = temporaryFolder.newFolder();
        final Exception e = Assertions.assertThrows(
            Exception.class,
            () -> merge(
                new TestMergerV9(
                    true,
                    helperThreadPool,
                    directory -> new ListeningMedium(
                        mediumFactory.makeSegmentWriteOutMedium(directory),
                        false,
                        callingThread::interrupt
                    )
                ),
                adapters,
                outDir
            )
        );
        Assertions.assertTrue(Thread.interrupted());
        assertCausedByInterrupt(e);
        assertNothingLeft(outDir, adapters);
      }
    }
  }

  @Test
  public void testInterrupt() throws IOException
  {
    final Thread callingThread = Thread.currentThread();
    for (HelperThreadPool helperThreadPool : HELPER_THREAD_POOLS) {
      final AtomicInteger numReadsAfterInterrupt = new AtomicInteger();
      final List<IndexableAdapter> adapters = makeAdapters(
          (columnName, row) -> {
            if (callingThread.isInterrupted()) {
              numReadsAfterInterrupt.incrementAndGet();
            } else if ("dim2".equals(columnName) && row == 1500) {
              callingThread.interrupt();
            }
          }
      );
      final File outDir = temporaryFolder.newFolder();
      final RuntimeException e = Assertions.assertThrows(
          RuntimeException.class,
          () -> merge(
              new TestMergerV9(true, helperThreadPool, OnHeapMemorySegmentWriteOutMediumFactory.instance()),
              adapters,
              outDir
          )
      );
      Assertions.assertTrue(Thread.interrupted());
      assertCausedByInterrupt(e);
      if (helperThreadPool == NO_HELPER_THREADS) {
        // Only the current block of rows is completed.
        Assertions.assertTrue(numReadsAfterInterrupt.get() < 64, "reads: " + numReadsAfterInterrupt);
      }
      assertNothingLeft(outDir, adapters);
    }
  }

  private static void assertCausedByInterrupt(Exception e)
  {
    // The second one is thrown if the thread was writing a file.
    Assertions.assertTrue(
        Throwables.getCausalChain(e)
                  .stream()
                  .anyMatch(t -> t instanceof InterruptedException || t instanceof ClosedByInterruptException),
        () -> Throwables.getStackTraceAsString(e)
    );
  }

  private static void assertNothingLeft(File outDir, List<IndexableAdapter> adapters) throws IOException
  {
    for (IndexableAdapter adapter : adapters) {
      Assertions.assertEquals(0, ((ListeningAdapter) adapter).numOpenResources.get());
    }
    // No helper thread still writes a column or a dictionary.
    Assertions.assertFalse(
        Thread.getAllStackTraces()
              .values()
              .stream()
              .flatMap(Arrays::stream)
              .map(StackTraceElement::getClassName)
              .anyMatch(
                  className -> className.startsWith(ColumnwiseRowMerger.class.getName())
                               || className.startsWith(DictionaryEncodedColumnMerger.class.getName())
                               || className.startsWith(AutoTypeColumnMerger.class.getName())
                               || className.startsWith(NestedDataColumnSerializer.class.getPackageName())
              )
    );
    // These are the files that the row by row merge leaves too.
    for (String name : readFiles(outDir).keySet()) {
      Assertions.assertTrue(Set.of("version.bin", "factory.json").contains(name), name);
    }
  }

  private static File merge(IndexMerger merger, List<IndexableAdapter> adapters, File outDir) throws IOException
  {
    return merger.merge(
        adapters,
        false,
        combiningAggregators(AGGREGATORS),
        outDir,
        null,
        INDEX_SPEC,
        IndexMerger.UNLIMITED_MAX_COLUMNS_TO_MERGE
    );
  }

  private File merge(IndexMerger merger, List<IndexableAdapter> adapters) throws IOException
  {
    return merge(merger, adapters, temporaryFolder.newFolder());
  }

  /**
   * Makes two adapters with the columns dim1, dim2, json, count and sum, and 3000 rows each.
   */
  private static List<IndexableAdapter> makeAdapters(ReadListener readListener)
  {
    final List<IndexableAdapter> adapters = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      final IncrementalIndex index = new OnheapIncrementalIndex.Builder()
          .setIndexSchema(
              IncrementalIndexSchema
                  .builder()
                  .withDimensionsSpec(
                      new DimensionsSpec(
                          List.of(
                              new StringDimensionSchema("dim1"),
                              new StringDimensionSchema("dim2"),
                              new AutoTypeColumnSchema("json", null, null)
                          )
                      )
                  )
                  .withMetrics(AGGREGATORS)
                  .withRollup(false)
                  .build()
          )
          .setMaxRowCount(100_000)
          .build();
      for (int row = 0; row < 3000; row++) {
        index.add(
            new MapBasedInputRow(
                DateTimes.of("2025-01-01").plusSeconds(row),
                List.of("dim1", "dim2", "json"),
                Map.of(
                    "dim1", "a" + row % 10,
                    "dim2", row == 0 ? List.of("b0", "b1") : "b" + row % (100 + i),
                    "json", Map.of("a", "c" + row, "b", row),
                    "number", row
                )
            )
        );
      }
      adapters.add(
          new ListeningAdapter(
              "adapter " + i,
              new IncrementalIndexAdapter(
                  index.getInterval(),
                  index,
                  INDEX_SPEC.getEffectiveSpec().getBitmapSerdeFactory().getBitmapFactory()
              ),
              readListener
          )
      );
    }
    return adapters;
  }

  /**
   * Calls a listener each time memory or a file is needed to finish a nested field.
   */
  private static class ListeningMedium implements SegmentWriteOutMedium
  {
    private final SegmentWriteOutMedium delegate;
    private final boolean inMemory;
    private final Runnable listener;

    ListeningMedium(SegmentWriteOutMedium delegate, boolean inMemory, Runnable listener)
    {
      this.delegate = delegate;
      this.inMemory = inMemory;
      this.listener = listener;
    }

    @Override
    public boolean isInMemory()
    {
      return inMemory;
    }

    @Override
    public WriteOutBytes makeWriteOutBytes() throws IOException
    {
      for (StackTraceElement element : Thread.currentThread().getStackTrace()) {
        if (element.getClassName().equals(GlobalDictionaryEncodedFieldColumnWriter.class.getName())
            && "finish".equals(element.getMethodName())) {
          listener.run();
          break;
        }
      }
      return delegate.makeWriteOutBytes();
    }

    @Override
    public SegmentWriteOutMedium makeChildWriteOutMedium() throws IOException
    {
      return new ListeningMedium(delegate.makeChildWriteOutMedium(), inMemory, listener);
    }

    @Override
    public Closer getCloser()
    {
      return delegate.getCloser();
    }

    @Override
    public void close() throws IOException
    {
      delegate.close();
    }
  }

  interface ReadListener
  {
    void onRead(String name, int position);
  }

  /**
   * Calls a listener each time a selector is made, or a row of a column, the rows of an id, a dictionary or
   * the row order is read.
   */
  private static class ListeningAdapter implements ColumnarIndexableAdapter
  {
    private final String adapterName;
    private final ColumnarIndexableAdapter delegate;
    private final ReadListener readListener;
    private final AtomicInteger numOpenResources = new AtomicInteger();
    private final Map<String, WeakReference<ColumnValueSelector<?>>> selectors = new ConcurrentHashMap<>();

    ListeningAdapter(String adapterName, ColumnarIndexableAdapter delegate, ReadListener readListener)
    {
      this.adapterName = adapterName;
      this.delegate = delegate;
      this.readListener = readListener;
    }

    @Override
    public TransformableRowIterator getRowsForOrdering()
    {
      readListener.onRead("row order of " + adapterName, 0);
      numOpenResources.incrementAndGet();
      return new ForwardingRowIterator(delegate.getRowsForOrdering())
      {
        private boolean closed;

        @Override
        public void close()
        {
          if (!closed) {
            closed = true;
            numOpenResources.decrementAndGet();
          }
          super.close();
        }
      };
    }

    @Override
    public ColumnValueSelector<?> makeColumnSelector(String columnName, ReadableOffset rowOffset, Closer closer)
    {
      readListener.onRead("selector of " + columnName, 0);
      numOpenResources.incrementAndGet();
      closer.register(numOpenResources::decrementAndGet);
      final ColumnValueSelector<?> selector = delegate.makeColumnSelector(
          columnName,
          new ReadableOffset()
          {
            @Override
            public int getOffset()
            {
              readListener.onRead(columnName, rowOffset.getOffset());
              return rowOffset.getOffset();
            }

            @Override
            public void inspectRuntimeShape(RuntimeShapeInspector inspector)
            {
              rowOffset.inspectRuntimeShape(inspector);
            }
          },
          closer
      );
      selectors.put(columnName, new WeakReference<>(selector));
      return selector;
    }

    @Override
    public boolean isRowBased()
    {
      return delegate.isRowBased();
    }

    @Override
    public Interval getDataInterval()
    {
      return delegate.getDataInterval();
    }

    @Override
    public int getNumRows()
    {
      return delegate.getNumRows();
    }

    @Override
    public List<String> getDimensionNames(boolean includeTime)
    {
      return delegate.getDimensionNames(includeTime);
    }

    @Override
    public List<String> getMetricNames()
    {
      return delegate.getMetricNames();
    }

    @MustBeClosed
    @Nullable
    @Override
    public <T extends Comparable<? super T>> CloseableIndexed<T> getDimValueLookup(String dimension)
    {
      readListener.onRead("dictionary of " + dimension, 0);
      return delegate.getDimValueLookup(dimension);
    }

    @Nullable
    @Override
    public NestedColumnMergable getNestedColumnMergeables(String column)
    {
      readListener.onRead("dictionary of " + column, 0);
      return delegate.getNestedColumnMergeables(column);
    }

    @Override
    public TransformableRowIterator getRows()
    {
      return delegate.getRows();
    }

    @Override
    public IndexableAdapter getProjectionAdapter(String projection)
    {
      return delegate.getProjectionAdapter(projection);
    }

    @Override
    public IndexableAdapter getClusterGroupAdapter(TableClusterGroupSpec spec)
    {
      return delegate.getClusterGroupAdapter(spec);
    }

    @Override
    public BitmapValues getBitmapValues(String dimension, int dictId)
    {
      readListener.onRead("bitmaps of " + dimension, dictId);
      return delegate.getBitmapValues(dimension, dictId);
    }

    @Override
    public ColumnCapabilities getCapabilities(String column)
    {
      return delegate.getCapabilities(column);
    }

    @Override
    public ColumnFormat getFormat(String column)
    {
      return delegate.getFormat(column);
    }

    @Override
    public Metadata getMetadata()
    {
      return delegate.getMetadata();
    }
  }

  private static class TestMergerV9 extends IndexMergerV9
  {
    private final boolean columnwise;
    private final HelperThreadPool helperThreadPool;

    TestMergerV9(
        boolean columnwise,
        HelperThreadPool helperThreadPool,
        SegmentWriteOutMediumFactory writeOutMediumFactory
    )
    {
      super(TestHelper.JSON_MAPPER, INDEX_IO, writeOutMediumFactory, true);
      this.columnwise = columnwise;
      this.helperThreadPool = helperThreadPool;
    }

    @Override
    protected boolean canMergeColumnwise(List<IndexableAdapter> adapters, Collection<DimensionHandler> handlers)
    {
      Assertions.assertTrue(super.canMergeColumnwise(adapters, handlers));
      return columnwise;
    }

    @Override
    protected HelperThreadPool getHelperThreadPool()
    {
      return helperThreadPool;
    }
  }

  private static class TestMergerV10 extends IndexMergerV10
  {
    private final boolean columnwise;

    TestMergerV10(boolean columnwise, SegmentWriteOutMediumFactory writeOutMediumFactory)
    {
      super(TestHelper.JSON_MAPPER, INDEX_IO, writeOutMediumFactory);
      this.columnwise = columnwise;
    }

    @Override
    protected boolean canMergeColumnwise(List<IndexableAdapter> adapters, Collection<DimensionHandler> handlers)
    {
      Assertions.assertTrue(super.canMergeColumnwise(adapters, handlers));
      return columnwise;
    }

    @Override
    protected HelperThreadPool getHelperThreadPool()
    {
      return HELPER_THREAD_POOL;
    }
  }
}
