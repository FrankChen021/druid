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
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.segment.column.StringEncodingStrategies;
import org.apache.druid.segment.column.TypeStrategies;
import org.apache.druid.segment.data.DictionaryWriter;
import org.apache.druid.segment.data.FixedIndexed;
import org.apache.druid.segment.data.FrontCodedIntArrayIndexed;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.file.SegmentFileMapper;
import org.apache.druid.segment.serde.ColumnSerializerUtils;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Value to dictionary id lookup, backed with memory mapped dictionaries populated lazily by the supplied
 * {@link DictionaryWriter}, or with the dictionary on the heap that is being written, see {@link #setHeapDictionary}.
 */
public final class DictionaryIdLookup implements Closeable
{

  private final String name;
  private final File tempBasePath;

  @Nullable
  private final DictionaryWriter<String> stringDictionaryWriter;
  private File stringDictionaryFile = null;
  private SegmentFileMapper stringBufferMapper = null;
  private Indexed<ByteBuffer> stringDictionary = null;

  @Nullable
  private final DictionaryWriter<Long> longDictionaryWriter;
  private File longDictionaryFile = null;
  private SegmentFileMapper longBufferMapper = null;
  private FixedIndexed<Long> longDictionary = null;

  @Nullable
  private final DictionaryWriter<Double> doubleDictionaryWriter;
  private File doubleDictionaryFile = null;
  SegmentFileMapper doubleBufferMapper = null;
  FixedIndexed<Double> doubleDictionary = null;

  @Nullable
  private final DictionaryWriter<int[]> arrayDictionaryWriter;
  private File arrayDictionaryFile = null;
  private SegmentFileMapper arrayBufferMapper = null;
  private FrontCodedIntArrayIndexed arrayDictionary = null;

  @Nullable
  private SortedValueDictionary heapDictionary = null;

  private final Closer closer = Closer.create();

  public DictionaryIdLookup(
      String name,
      File tempBaseDir,
      @Nullable DictionaryWriter<String> stringDictionaryWriter,
      @Nullable DictionaryWriter<Long> longDictionaryWriter,
      @Nullable DictionaryWriter<Double> doubleDictionaryWriter,
      @Nullable DictionaryWriter<int[]> arrayDictionaryWriter
  )
  {
    this.name = name;
    this.tempBasePath = tempBaseDir;
    this.stringDictionaryWriter = stringDictionaryWriter;
    this.longDictionaryWriter = longDictionaryWriter;
    this.doubleDictionaryWriter = doubleDictionaryWriter;
    this.arrayDictionaryWriter = arrayDictionaryWriter;
  }

  /**
   * Looks up strings, longs and doubles in the given dictionary, instead of in memory mapped ones.
   * This is much faster, and doesn't need temporary files.
   *
   * It is not used if it has strings that change when they are written, because half of a surrogate pair is missing.
   * They can become the same string, of which readers only find one id.
   *
   * @param heapDictionary must have the same strings, longs and doubles as the dictionaries that are written,
   *                       apart from null
   */
  public void setHeapDictionary(SortedValueDictionary heapDictionary)
  {
    for (String value : heapDictionary.getSortedStrings()) {
      if (value != null && hasUnpairedSurrogate(value)) {
        return;
      }
    }
    this.heapDictionary = heapDictionary;
  }

  public int[] getArrayValue(int id)
  {
    ensureArrayDictionaryLoaded();
    return arrayDictionary.get(id - arrayOffset());
  }

  @Nullable
  public Object getDictionaryValue(int id)
  {
    if (id < longOffset()) {
      if (heapDictionary != null) {
        return getHeapValue(heapDictionary.getSortedStrings(), stringDictionaryWriter, id);
      }
      ensureStringDictionaryLoaded();
      return StringUtils.fromUtf8Nullable(stringDictionary.get(id));
    } else if (id < doubleOffset()) {
      final int index = id - longOffset();
      if (heapDictionary != null) {
        return getHeapValue(heapDictionary.getSortedLongs(), longDictionaryWriter, index);
      }
      ensureLongDictionaryLoaded();
      return longDictionary.get(index);
    } else if (id < arrayOffset()) {
      final int index = id - doubleOffset();
      if (heapDictionary != null) {
        return getHeapValue(heapDictionary.getSortedDoubles(), doubleDictionaryWriter, index);
      }
      ensureDoubleDictionaryLoaded();
      return doubleDictionary.get(index);
    } else {
      return getArrayValue(id);
    }
  }

  public int lookupString(@Nullable String value)
  {
    final int index;
    if (heapDictionary != null) {
      index = lookupHeapValue(heapDictionary.getSortedStrings(), stringDictionaryWriter, value);
    } else {
      ensureStringDictionaryLoaded();
      final byte[] bytes = StringUtils.toUtf8Nullable(value);
      index = stringDictionary.indexOf(bytes == null ? null : ByteBuffer.wrap(bytes));
    }
    if (index < 0) {
      throw DruidException.defensive("Value not found in column[%s] string dictionary", name);
    }
    return index;
  }

  public int lookupLong(@Nullable Long value)
  {
    final int index;
    if (heapDictionary != null) {
      index = lookupHeapValue(heapDictionary.getSortedLongs(), longDictionaryWriter, value);
    } else {
      ensureLongDictionaryLoaded();
      index = longDictionary.indexOf(value);
    }
    if (index < 0) {
      throw DruidException.defensive("Value not found in column[%s] long dictionary", name);
    }
    return index + longOffset();
  }

  public int lookupDouble(@Nullable Double value)
  {
    final int index;
    if (heapDictionary != null) {
      index = lookupHeapValue(heapDictionary.getSortedDoubles(), doubleDictionaryWriter, value);
    } else {
      ensureDoubleDictionaryLoaded();
      index = doubleDictionary.indexOf(value);
    }
    if (index < 0) {
      throw DruidException.defensive("Value not found in column[%s] double dictionary", name);
    }
    return index + doubleOffset();
  }

  public int lookupArray(@Nullable int[] value)
  {
    ensureArrayDictionaryLoaded();
    final int index = arrayDictionary.indexOf(value);
    if (index < 0) {
      throw DruidException.defensive("Value not found in column[%s] array dictionary", name);
    }
    return index + arrayOffset();
  }

  @Nullable
  public SegmentFileMapper getStringBufferMapper()
  {
    return stringBufferMapper;
  }

  @Nullable
  public SegmentFileMapper getLongBufferMapper()
  {
    return longBufferMapper;
  }

  @Nullable
  public SegmentFileMapper getDoubleBufferMapper()
  {
    return doubleBufferMapper;
  }

  @Nullable
  public SegmentFileMapper getArrayBufferMapper()
  {
    return arrayBufferMapper;
  }

  @Override
  public void close()
  {
    CloseableUtils.closeAndWrapExceptions(closer);
  }

  /**
   * Returns the index of the value in the written dictionary, or a negative number if it is not there.
   */
  private static <T> int lookupHeapValue(Indexed<T> heapValues, DictionaryWriter<T> writer, @Nullable T value)
  {
    final int heapIndex = heapValues.indexOf(value);
    if (heapIndex < 0 && value != null) {
      return heapIndex;
    }
    return heapIndex + getHeapOffset(heapValues, writer);
  }

  /**
   * Returns the value with the given index in the written dictionary.
   */
  @Nullable
  private static <T> T getHeapValue(Indexed<T> heapValues, DictionaryWriter<T> writer, int index)
  {
    final int heapIndex = index - getHeapOffset(heapValues, writer);
    return heapIndex < 0 ? null : heapValues.get(heapIndex);
  }

  /**
   * Returns the difference between the index of a value in the written dictionary and its index on the heap.
   * It is 1 if only the written dictionary has a null, and -1 if only the heap has it, since null is the first value.
   * This is also right for null itself, which has the index -1 where it is missing.
   */
  private static <T> int getHeapOffset(Indexed<T> heapValues, DictionaryWriter<T> writer)
  {
    return writer.getCardinality() - heapValues.size();
  }

  private static boolean hasUnpairedSurrogate(String value)
  {
    int position = 0;
    while (position < value.length()) {
      final int codePoint = value.codePointAt(position);
      if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
        return true;
      }
      position += Character.charCount(codePoint);
    }
    return false;
  }

  private int longOffset()
  {
    return getStringCardinality();
  }

  private int doubleOffset()
  {
    return longOffset() + getLongCardinality();
  }

  private int arrayOffset()
  {
    return doubleOffset() + getDoubleCardinality();
  }

  private void ensureStringDictionaryLoaded()
  {
    if (stringDictionary == null) {
      final String fileName = ColumnSerializerUtils.getInternalFileName(
          name,
          ColumnSerializerUtils.STRING_DICTIONARY_FILE_NAME
      );
      stringDictionaryFile = makeTempDir(fileName);
      stringBufferMapper = closer.register(
          ColumnSerializerUtils.mapSerializer(stringDictionaryFile, stringDictionaryWriter, fileName)
      );

      try {
        final ByteBuffer stringBuffer = stringBufferMapper.mapFile(fileName);
        stringDictionary = StringEncodingStrategies.getStringDictionarySupplier(
            stringBufferMapper,
            stringBuffer,
            ByteOrder.nativeOrder()
        ).get();
      }
      catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private void ensureLongDictionaryLoaded()
  {
    if (longDictionary == null) {
      final String fileName = ColumnSerializerUtils.getInternalFileName(
          name,
          ColumnSerializerUtils.LONG_DICTIONARY_FILE_NAME
      );
      longDictionaryFile = makeTempDir(fileName);
      longBufferMapper = closer.register(
          ColumnSerializerUtils.mapSerializer(longDictionaryFile, longDictionaryWriter, fileName)
      );
      try {
        final ByteBuffer buffer = longBufferMapper.mapFile(fileName);
        longDictionary = FixedIndexed.read(buffer, TypeStrategies.LONG, ByteOrder.nativeOrder(), Long.BYTES).get();
      }
      catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private void ensureDoubleDictionaryLoaded()
  {
    if (doubleDictionary == null) {
      final String fileName = ColumnSerializerUtils.getInternalFileName(
          name,
          ColumnSerializerUtils.DOUBLE_DICTIONARY_FILE_NAME
      );
      doubleDictionaryFile = makeTempDir(fileName);
      doubleBufferMapper = closer.register(
          ColumnSerializerUtils.mapSerializer(doubleDictionaryFile, doubleDictionaryWriter, fileName)
      );
      try {
        final ByteBuffer buffer = doubleBufferMapper.mapFile(fileName);
        doubleDictionary = FixedIndexed.read(buffer, TypeStrategies.DOUBLE, ByteOrder.nativeOrder(), Long.BYTES).get();
      }
      catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private void ensureArrayDictionaryLoaded()
  {
    if (arrayDictionary == null && arrayDictionaryWriter != null) {
      final String fileName = ColumnSerializerUtils.getInternalFileName(
          name,
          ColumnSerializerUtils.ARRAY_DICTIONARY_FILE_NAME
      );
      arrayDictionaryFile = makeTempDir(fileName);
      arrayBufferMapper = closer.register(
          ColumnSerializerUtils.mapSerializer(arrayDictionaryFile, arrayDictionaryWriter, fileName)
      );
      try {
        final ByteBuffer buffer = arrayBufferMapper.mapFile(fileName);
        arrayDictionary = FrontCodedIntArrayIndexed.read(buffer, ByteOrder.nativeOrder()).get();
      }
      catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private File makeTempDir(String fileName)
  {
    try {
      final File f = new File(tempBasePath, StringUtils.urlEncode(fileName));
      FileUtils.mkdirp(f);
      closer.register(() -> FileUtils.deleteDirectory(f));
      return f;
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  public int getStringCardinality()
  {
    return stringDictionaryWriter == null ? 0 : stringDictionaryWriter.getCardinality();
  }

  public int getLongCardinality()
  {
    return longDictionaryWriter == null ? 0 : longDictionaryWriter.getCardinality();
  }

  public int getDoubleCardinality()
  {
    return doubleDictionaryWriter == null ? 0 : doubleDictionaryWriter.getCardinality();
  }

  public int getArrayCardinality()
  {
    return arrayDictionaryWriter == null ? 0 : arrayDictionaryWriter.getCardinality();
  }
}
