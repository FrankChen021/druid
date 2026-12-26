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

package org.apache.druid.segment.nested;

import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.io.smoosh.FileSmoosher;
import org.apache.druid.segment.AutoTypeColumnIndexer;
import org.apache.druid.segment.AutoTypeColumnMerger;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.column.BitmapIndexType;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.data.FrontCodedIndexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.file.SegmentFileChannel;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.File;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

/**
 * Tests that several threads write the same files as one.
 */
public class NestedDataColumnSerializerTest extends InitializedNullHandlingTest
{
  private static final int NUM_ROWS = 3000;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private final ExecutorService executor = Execs.multiThreaded(4, "NestedDataColumnSerializerTest-%d");

  @AfterEach
  public void tearDown()
  {
    executor.shutdownNow();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7})
  public void testSameFilesWithSeveralThreads(int seed) throws Exception
  {
    final Random random = new Random(seed);
    final NestedCommonFormatColumnFormatSpec formatSpec = makeFormatSpec(random);
    final RandomNestedData nestedData = new RandomNestedData(random, 5);
    final List<StructuredData> rows = new ArrayList<>();
    for (int i = 0; i < NUM_ROWS; i++) {
      rows.add(makeRow(random, nestedData));
    }

    final Map<String, byte[]> expected = write(
        formatSpec,
        rows,
        serializer -> {
          for (StructuredData row : rows) {
            serializer.serialize(row);
          }
        }
    );
    for (int maxFieldParts : new int[]{1, 3, Integer.MAX_VALUE}) {
      final Map<String, byte[]> actual = write(
          formatSpec,
          rows,
          serializer -> {
            addRowsToParts(serializer.split(maxFieldParts), rows);
            finish(serializer, Long.MAX_VALUE);
          }
      );
      assertSameFiles(expected, actual);
    }
    // Only fields without arrays, or with few of them, can be finished before they are written to the segment.
    final List<Integer> numFinished = new ArrayList<>();
    for (long maxBitmapRows : new long[]{0, NUM_ROWS, NUM_ROWS + 100, Long.MAX_VALUE}) {
      final Map<String, byte[]> actual = write(
          formatSpec,
          rows,
          serializer -> {
            addRowsToParts(serializer.split(3), rows);
            numFinished.add(finish(serializer, maxBitmapRows));
          }
      );
      assertSameFiles(expected, actual);
    }
    Assertions.assertEquals(0, numFinished.get(0));
    for (int i = 1; i < numFinished.size(); i++) {
      Assertions.assertTrue(numFinished.get(i) > numFinished.get(i - 1), () -> "finished fields: " + numFinished);
    }
  }

  /**
   * All fields are finished before the first one is written to the segment. So their buffers must be released before.
   */
  @Test
  public void testFinishedFieldsNeedLessMemory() throws Exception
  {
    final NestedCommonFormatColumnFormatSpec formatSpec = NestedCommonFormatColumnFormatSpec.getEffectiveFormatSpec(
        NestedCommonFormatColumnFormatSpec
            .builder()
            .setDictionaryEncodedColumnCompression(CompressionStrategy.LZF)
            .setLongColumnCompression(CompressionStrategy.LZF)
            .setDoubleColumnCompression(CompressionStrategy.LZF)
            .build(),
        IndexSpec.getDefault().getEffectiveSpec()
    );
    final int numFields = 200;
    final List<StructuredData> rows = new ArrayList<>();
    for (int i = 0; i < NUM_ROWS; i++) {
      final Object longValue = (long) i;
      final Object doubleValue = i + 0.5;
      final Map<String, Object> row = new HashMap<>();
      for (int j = 0; j < numFields; j++) {
        row.put("field" + j, j % 2 == 0 ? longValue : doubleValue);
      }
      rows.add(StructuredData.wrap(row));
    }
    write(
        formatSpec,
        rows,
        serializer -> {
          addRowsToParts(serializer.split(4), rows);
          final long heap = getUsedHeap();
          final long directMemory = getUsedDirectMemory();
          Assertions.assertEquals(numFields, finish(serializer, Long.MAX_VALUE));
          final long newHeap = getUsedHeap();
          Assertions.assertTrue(newHeap < heap, () -> "heap: " + newHeap + " instead of " + heap);
          final long newDirectMemory = getUsedDirectMemory();
          Assertions.assertTrue(
              newDirectMemory < directMemory + numFields * 16384,
              () -> "direct memory: " + newDirectMemory + " instead of " + directMemory
          );
        }
    );
  }

  private static long getUsedHeap()
  {
    System.gc();
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }

  private static long getUsedDirectMemory()
  {
    return ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)
                            .stream()
                            .filter(pool -> "direct".equals(pool.getName()))
                            .mapToLong(BufferPoolMXBean::getMemoryUsed)
                            .sum();
  }

  private static NestedCommonFormatColumnFormatSpec makeFormatSpec(Random random)
  {
    final BitmapIndexType[] indexTypes = {
        BitmapIndexType.DictionaryEncodedValueIndex.INSTANCE,
        BitmapIndexType.NullValueIndex.INSTANCE
    };
    final CompressionFactory.LongEncodingStrategy[] longEncodings = CompressionFactory.LongEncodingStrategy.values();
    final CompressionStrategy[] compressions = CompressionStrategy.values();
    final CompressionStrategy[] dictionaryCompressions = CompressionStrategy.noNoneValues();
    return NestedCommonFormatColumnFormatSpec.getEffectiveFormatSpec(
        NestedCommonFormatColumnFormatSpec
            .builder()
            .setObjectStorageEncoding(
                random.nextInt(3) == 0 ? ObjectStorageEncoding.NONE : ObjectStorageEncoding.SMILE
            )
            .setStringDictionaryEncoding(
                random.nextBoolean()
                ? new StringEncodingStrategy.Utf8()
                : new StringEncodingStrategy.FrontCoded(4, FrontCodedIndexed.V1)
            )
            .setDictionaryEncodedColumnCompression(
                dictionaryCompressions[random.nextInt(dictionaryCompressions.length)]
            )
            .setLongColumnEncoding(longEncodings[random.nextInt(longEncodings.length)])
            .setLongColumnCompression(compressions[random.nextInt(compressions.length)])
            .setDoubleColumnCompression(compressions[random.nextInt(compressions.length)])
            .setLongFieldBitmapIndexType(indexTypes[random.nextInt(2)])
            .setDoubleFieldBitmapIndexType(indexTypes[random.nextInt(2)])
            .build(),
        IndexSpec.builder()
                 .withBitmapSerdeFactory(
                     random.nextBoolean() ? RoaringBitmapSerdeFactory.getInstance() : new ConciseBitmapSerdeFactory()
                 )
                 .build()
                 .getEffectiveSpec()
    );
  }

  @Nullable
  private static StructuredData makeRow(Random random, RandomNestedData nestedData)
  {
    if (random.nextInt(20) == 0) {
      return StructuredData.wrap(nestedData.makeValue(1));
    }
    // Fields for each kind of writer, the random data has almost only fields with several types.
    final Map<String, Object> row = new HashMap<>();
    row.put("long", random.nextInt(4) == 0 ? null : random.nextLong(500));
    row.put("double", random.nextInt(4) == 0 ? null : random.nextInt(500) + 0.5);
    row.put("string", random.nextInt(4) == 0 ? null : "value" + random.nextInt(500));
    row.put("array", random.nextInt(4) == 0 ? null : List.of(random.nextLong(50), random.nextLong(50)));
    row.put("fewArrays", random.nextInt(100) == 0 ? List.of("value1", "value2") : null);
    row.put("random", nestedData.makeValue(2));
    return StructuredData.wrap(row);
  }

  private void addRowsToParts(List<NestedRowWriter> parts, List<StructuredData> rows) throws Exception
  {
    final List<Callable<?>> tasks = new ArrayList<>();
    for (NestedRowWriter part : parts) {
      tasks.add(() -> {
        for (StructuredData row : rows) {
          part.addRow(row);
        }
        return null;
      });
    }
    runTasks(tasks);
  }

  /**
   * Returns the number of fields that were finished.
   */
  private int finish(NestedDataColumnSerializer serializer, long maxBitmapRows) throws Exception
  {
    final List<Callable<?>> tasks = new ArrayList<>();
    for (GlobalDictionaryEncodedFieldColumnWriter<?> writer : serializer.getFieldWriters()) {
      tasks.add(() -> {
        writer.finish(NUM_ROWS, maxBitmapRows);
        return null;
      });
    }
    Assertions.assertTrue(tasks.size() > 50, () -> "fields: " + tasks.size());
    runTasks(tasks);
    return Math.toIntExact(
        serializer.getFieldWriters().stream().filter(GlobalDictionaryEncodedFieldColumnWriter::isFinished).count()
    );
  }

  private void runTasks(List<Callable<?>> tasks) throws Exception
  {
    final List<Future<?>> futures = new ArrayList<>();
    tasks.forEach(task -> futures.add(executor.submit(task)));
    for (Future<?> future : futures) {
      future.get();
    }
  }

  private interface RowsWriter
  {
    void write(NestedDataColumnSerializer serializer) throws Exception;
  }

  /**
   * Writes a column, and returns the contents of all files of the segment by their name.
   */
  private Map<String, byte[]> write(
      NestedCommonFormatColumnFormatSpec formatSpec,
      List<StructuredData> rows,
      RowsWriter rowsWriter
  ) throws Exception
  {
    final AutoTypeColumnIndexer indexer = new AutoTypeColumnIndexer("test", null, null);
    rows.forEach(row -> indexer.processRowValsToUnsortedEncodedKeyComponent(StructuredData.unwrap(row), false));
    final SortedValueDictionary dictionary = indexer.getSortedValueLookups();

    final File outDir = temporaryFolder.newFolder();
    final File mediumDir = temporaryFolder.newFolder();
    final File dictionaryDir = temporaryFolder.newFolder();
    try (Closer closer = Closer.create();
         SegmentWriteOutMedium medium =
             TmpFileSegmentWriteOutMediumFactory.instance().makeSegmentWriteOutMedium(mediumDir)) {
      final NestedDataColumnSerializer serializer = new NestedDataColumnSerializer("test", formatSpec, medium, closer);
      serializer.openDictionaryWriter(dictionaryDir);
      serializer.serializeFields(indexer.getFieldTypeInfo());
      serializer.serializeDictionaries(
          dictionary.getSortedStrings(),
          dictionary.getSortedLongs(),
          dictionary.getSortedDoubles(),
          () -> new AutoTypeColumnMerger.ArrayDictionaryMergingIterator(
              new Iterable[]{dictionary.getSortedArrays()},
              serializer.getDictionaryIdLookup()
          )
      );
      serializer.open();
      rowsWriter.write(serializer);
      try (FileSmoosher smoosher = new FileSmoosher(outDir)) {
        try (SegmentFileChannel channel = smoosher.addWithChannel("test", serializer.getSerializedSize())) {
          serializer.writeTo(channel, smoosher);
        }
      }
    }
    Assertions.assertArrayEquals(new String[0], mediumDir.list());
    Assertions.assertArrayEquals(new String[0], dictionaryDir.list());
    final Map<String, byte[]> files = new HashMap<>();
    for (File file : outDir.listFiles()) {
      files.put(file.getName(), Files.readAllBytes(file.toPath()));
    }
    return files;
  }

  private static void assertSameFiles(Map<String, byte[]> expected, Map<String, byte[]> actual)
  {
    Assertions.assertEquals(expected.keySet(), actual.keySet());
    expected.forEach((name, bytes) -> Assertions.assertArrayEquals(bytes, actual.get(name), name));
  }
}
