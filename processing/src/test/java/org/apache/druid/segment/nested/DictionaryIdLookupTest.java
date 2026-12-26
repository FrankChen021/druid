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

import org.apache.druid.error.DruidException;
import org.apache.druid.segment.AutoTypeColumnMerger;
import org.apache.druid.segment.column.StringEncodingStrategies;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.column.TypeStrategies;
import org.apache.druid.segment.data.DictionaryWriter;
import org.apache.druid.segment.data.FixedIndexedWriter;
import org.apache.druid.segment.data.FrontCodedIntArrayIndexedWriter;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMedium;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;

public class DictionaryIdLookupTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void testIdLookup() throws IOException
  {
    // add some values
    ValueDictionary dictionary = new ValueDictionary();
    dictionary.addStringValue("hello");
    dictionary.addStringValue("world");
    dictionary.addStringValue(null);
    dictionary.addLongValue(123L);
    dictionary.addLongValue(-123L);
    dictionary.addDoubleValue(1.234);
    dictionary.addDoubleValue(0.001);
    dictionary.addStringArray(new Object[]{"hello", "world"});
    dictionary.addLongArray(new Object[]{1L, 2L, 3L});
    dictionary.addDoubleArray(new Object[]{0.01, -1.234, 0.001, 1.234});

    // sort them
    SortedValueDictionary sortedValueDictionary = dictionary.getSortedCollector();

    // setup dictionary writers
    SegmentWriteOutMedium medium = TmpFileSegmentWriteOutMediumFactory.instance()
                                                                      .makeSegmentWriteOutMedium(temporaryFolder.newFolder("medium"));
    DictionaryWriter<String> stringWriter = StringEncodingStrategies.getStringDictionaryWriter(
        new StringEncodingStrategy.FrontCoded(4, (byte) 1),
        medium,
        "test"
    );
    FixedIndexedWriter<Long> longWriter = new FixedIndexedWriter<>(
        medium,
        TypeStrategies.LONG,
        ByteOrder.nativeOrder(),
        Long.BYTES,
        true
    );
    FixedIndexedWriter<Double> doubleWriter = new FixedIndexedWriter<>(
        medium,
        TypeStrategies.DOUBLE,
        ByteOrder.nativeOrder(),
        Double.BYTES,
        true
    );
    FrontCodedIntArrayIndexedWriter arrayWriter = new FrontCodedIntArrayIndexedWriter(
        medium,
        ByteOrder.nativeOrder(),
        4
    );

    File dictTempDir = temporaryFolder.newFolder("dict");

    // make lookup with references to writers
    DictionaryIdLookup idLookup = new DictionaryIdLookup(
        "test",
        dictTempDir,
        stringWriter,
        longWriter,
        doubleWriter,
        arrayWriter
    );

    // write the stuff
    stringWriter.open();
    longWriter.open();
    doubleWriter.open();
    arrayWriter.open();

    File tempDir = dictTempDir;
    Assertions.assertEquals(0, tempDir.listFiles().length);

    for (String s : sortedValueDictionary.getSortedStrings()) {
      stringWriter.write(s);
    }
    for (Long l : sortedValueDictionary.getSortedLongs()) {
      longWriter.write(l);
    }
    for (Double d : sortedValueDictionary.getSortedDoubles()) {
      doubleWriter.write(d);
    }

    Iterable<int[]> sortedArrays = () -> new AutoTypeColumnMerger.ArrayDictionaryMergingIterator(
        new Iterable[]{sortedValueDictionary.getSortedArrays()},
        idLookup
    );

    Assertions.assertEquals(0, tempDir.listFiles().length);

    // looking up some values pulls in string dictionary and long dictionary
    Assertions.assertEquals(0, idLookup.lookupString(null));
    Assertions.assertEquals(1, idLookup.lookupString("hello"));
    Assertions.assertEquals(2, idLookup.lookupString("world"));
    Assertions.assertEquals(3, idLookup.lookupLong(-123L));

    Assertions.assertEquals(2, tempDir.listFiles().length);

    // writing arrays needs to use the lookups for lower value dictionaries, so will create string, long, and double
    // temp dictionary files
    for (int[] arr : sortedArrays) {
      arrayWriter.write(arr);
    }
    Assertions.assertEquals(3, tempDir.listFiles().length);

    Assertions.assertEquals(8, idLookup.lookupDouble(-1.234));
    Assertions.assertEquals(11, idLookup.lookupDouble(1.234));

    Assertions.assertEquals(3, tempDir.listFiles().length);

    // looking up arrays pulls in array file
    Assertions.assertEquals(12, idLookup.lookupArray(new int[]{1, 2}));
    Assertions.assertEquals(13, idLookup.lookupArray(new int[]{4, 5, 6}));
    Assertions.assertEquals(14, idLookup.lookupArray(new int[]{10, 8, 9, 11}));
    Assertions.assertEquals(4, tempDir.listFiles().length);

    // close it removes all the temp files
    idLookup.close();
    Assertions.assertEquals(0, tempDir.listFiles().length);
  }

  /**
   * Looks up all values in the dictionary on the heap and in the memory mapped ones, which must have the same results.
   * A null can be missing in the written dictionaries, or in the dictionary on the heap.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  public void testHeapDictionary(boolean isNullWritten, boolean isNullOnHeap) throws IOException
  {
    final List<String> strings = Arrays.asList("world", "", "hello", "\u4e2d\u6587", "a\uD83D\uDE00");
    final List<Long> longs = Arrays.asList(123L, -123L, 0L);
    final List<Double> doubles = Arrays.asList(1.5, -1.5, 0.0, -0.0, Double.NaN, Double.POSITIVE_INFINITY);

    final ValueDictionary dictionary = new ValueDictionary();
    strings.forEach(dictionary::addStringValue);
    if (isNullOnHeap) {
      dictionary.addStringValue(null);
      dictionary.addLongValue(null);
      dictionary.addDoubleValue(null);
    }
    longs.forEach(dictionary::addLongValue);
    doubles.forEach(dictionary::addDoubleValue);
    final SortedValueDictionary heapDictionary = dictionary.getSortedCollector();
    Assertions.assertTrue(heapDictionary.isOnHeap());

    try (SegmentWriteOutMedium medium = new OnHeapMemorySegmentWriteOutMedium()) {
      final DictionaryWriter<String> stringWriter =
          StringEncodingStrategies.getStringDictionaryWriter(new StringEncodingStrategy.Utf8(), medium, "test");
      final FixedIndexedWriter<Long> longWriter =
          new FixedIndexedWriter<>(medium, TypeStrategies.LONG, ByteOrder.nativeOrder(), Long.BYTES, true);
      final FixedIndexedWriter<Double> doubleWriter =
          new FixedIndexedWriter<>(medium, TypeStrategies.DOUBLE, ByteOrder.nativeOrder(), Double.BYTES, true);
      writeAll(stringWriter, heapDictionary.getSortedStrings(), isNullWritten);
      writeAll(longWriter, heapDictionary.getSortedLongs(), isNullWritten);
      writeAll(doubleWriter, heapDictionary.getSortedDoubles(), isNullWritten);

      final File mappedDir = temporaryFolder.newFolder("mapped");
      final File heapDir = temporaryFolder.newFolder("heap");
      try (
          DictionaryIdLookup mappedLookup =
              new DictionaryIdLookup("test", mappedDir, stringWriter, longWriter, doubleWriter, null);
          DictionaryIdLookup heapLookup =
              new DictionaryIdLookup("test", heapDir, stringWriter, longWriter, doubleWriter, null)
      ) {
        heapLookup.setHeapDictionary(heapDictionary);

        for (String value : strings) {
          Assertions.assertEquals(mappedLookup.lookupString(value), heapLookup.lookupString(value));
        }
        for (Long value : longs) {
          Assertions.assertEquals(mappedLookup.lookupLong(value), heapLookup.lookupLong(value));
        }
        for (Double value : doubles) {
          Assertions.assertEquals(mappedLookup.lookupDouble(value), heapLookup.lookupDouble(value));
        }
        if (isNullWritten) {
          Assertions.assertEquals(mappedLookup.lookupString(null), heapLookup.lookupString(null));
          Assertions.assertEquals(mappedLookup.lookupLong(null), heapLookup.lookupLong(null));
          Assertions.assertEquals(mappedLookup.lookupDouble(null), heapLookup.lookupDouble(null));
        } else {
          Assertions.assertThrows(DruidException.class, () -> heapLookup.lookupString(null));
          Assertions.assertThrows(DruidException.class, () -> heapLookup.lookupLong(null));
          Assertions.assertThrows(DruidException.class, () -> heapLookup.lookupDouble(null));
        }

        final int numValues = strings.size() + longs.size() + doubles.size() + (isNullWritten ? 3 : 0);
        for (int id = 0; id < numValues; id++) {
          Assertions.assertEquals(mappedLookup.getDictionaryValue(id), heapLookup.getDictionaryValue(id));
        }

        Assertions.assertThrows(DruidException.class, () -> heapLookup.lookupString("missing"));
        Assertions.assertThrows(DruidException.class, () -> heapLookup.lookupLong(1L));
        Assertions.assertThrows(DruidException.class, () -> heapLookup.lookupDouble(1.0));

        Assertions.assertEquals(3, mappedDir.list().length);
        Assertions.assertEquals(0, heapDir.list().length);
      }
    }
  }

  /**
   * Half of a surrogate pair is written as '?', so different strings on the heap become the same one,
   * and must have the id that readers find for it.
   */
  @Test
  public void testHeapDictionaryWithUnpairedSurrogates() throws IOException
  {
    final ValueDictionary dictionary = new ValueDictionary();
    Arrays.asList(null, "a", "b?", "b\uD83C", "b\uD83D", "c\uD83D\uDE00").forEach(dictionary::addStringValue);
    final SortedValueDictionary heapDictionary = dictionary.getSortedCollector();

    try (SegmentWriteOutMedium medium = new OnHeapMemorySegmentWriteOutMedium()) {
      final DictionaryWriter<String> stringWriter =
          StringEncodingStrategies.getStringDictionaryWriter(new StringEncodingStrategy.Utf8(), medium, "test");
      writeAll(stringWriter, heapDictionary.getSortedStrings(), true);
      try (
          DictionaryIdLookup idLookup =
              new DictionaryIdLookup("test", temporaryFolder.newFolder("dict"), stringWriter, null, null, null)
      ) {
        idLookup.setHeapDictionary(heapDictionary);

        final int id = idLookup.lookupString("b?");
        Assertions.assertEquals("b?", idLookup.getDictionaryValue(id));
        Assertions.assertEquals(id, idLookup.lookupString("b\uD83C"));
        Assertions.assertEquals(id, idLookup.lookupString("b\uD83D"));

        Assertions.assertEquals(0, idLookup.lookupString(null));
        Assertions.assertEquals(1, idLookup.lookupString("a"));
        Assertions.assertEquals(5, idLookup.lookupString("c\uD83D\uDE00"));
      }
    }
  }

  private static <T> void writeAll(DictionaryWriter<T> writer, Indexed<T> values, boolean isNullWritten)
      throws IOException
  {
    writer.open();
    if (isNullWritten) {
      writer.write(null);
    }
    for (T value : values) {
      if (value != null) {
        writer.write(value);
      }
    }
  }
}
