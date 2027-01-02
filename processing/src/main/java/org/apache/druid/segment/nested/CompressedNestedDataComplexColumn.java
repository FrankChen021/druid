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

import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.primitives.Doubles;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.common.semantic.SemanticUtils;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Numbers;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.query.extraction.ExtractionFn;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.BaseSingleValueDimensionSelector;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.NilColumnValueSelector;
import org.apache.druid.segment.ObjectColumnSelector;
import org.apache.druid.segment.column.BaseColumnHolder;
import org.apache.druid.segment.column.BitmapIndexType;
import org.apache.druid.segment.column.ColumnBuilder;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.DictionaryEncodedColumn;
import org.apache.druid.segment.column.StringEncodingStrategies;
import org.apache.druid.segment.column.TypeStrategies;
import org.apache.druid.segment.column.TypeStrategy;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.AtomicIntegerReadableOffset;
import org.apache.druid.segment.data.ColumnarDoubles;
import org.apache.druid.segment.data.ColumnarInts;
import org.apache.druid.segment.data.ColumnarLongs;
import org.apache.druid.segment.data.CompressedColumnarDoublesSuppliers;
import org.apache.druid.segment.data.CompressedColumnarLongsSupplier;
import org.apache.druid.segment.data.CompressedVSizeColumnarIntsSupplier;
import org.apache.druid.segment.data.CompressedVariableSizedBlobColumn;
import org.apache.druid.segment.data.CompressedVariableSizedBlobColumnSupplier;
import org.apache.druid.segment.data.FixedIndexed;
import org.apache.druid.segment.data.FrontCodedIntArrayIndexed;
import org.apache.druid.segment.data.GenericIndexed;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.data.ObjectStrategy;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.data.VSizeColumnarInts;
import org.apache.druid.segment.data.WritableSupplier;
import org.apache.druid.segment.file.SegmentFileMapper;
import org.apache.druid.segment.serde.DictionaryEncodedColumnPartSerde;
import org.apache.druid.segment.serde.NoIndexesColumnIndexSupplier;
import org.apache.druid.segment.vector.NilVectorSelector;
import org.apache.druid.segment.vector.ReadableVectorInspector;
import org.apache.druid.segment.vector.ReadableVectorOffset;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Implementation of {@link NestedDataComplexColumn} which uses a {@link CompressedVariableSizedBlobColumn} for the
 * 'raw' {@link StructuredData} values and provides selectors for nested field columns specified by ordered lists of
 * {@link NestedPathPart}.
 * <p>
 * The list of available nested paths is stored in {@link #fieldsSupplier}, and their associated types stored in
 * {@link #fieldInfo} which can be accessed by the index of the field in {@link #fieldsSupplier}.
 * <p>
 * In the case that the nested column has only a single field, and that field is the 'root' path, specified by
 * {@link #rootFieldPath}, the selectors created for the complex column itself will use the 'root' path selectors
 * instead.
 */
public abstract class CompressedNestedDataComplexColumn<TKeyDictionary extends Indexed<ByteBuffer>, TStringDictionary extends Indexed<ByteBuffer>>
    extends NestedDataComplexColumn implements NestedCommonFormatColumn
{
  private static final Map<Class<?>, Function<CompressedNestedDataComplexColumn, ?>> AS_MAP =
      SemanticUtils.makeAsMap(CompressedNestedDataComplexColumn.class);

  private static final ObjectStrategy<Object> STRATEGY = NestedDataComplexTypeSerde.INSTANCE.getObjectStrategy();
  public static final IntTypeStrategy INT_TYPE_STRATEGY = new IntTypeStrategy();
  private final ColumnConfig columnConfig;
  private final Closer closer;
  @Nullable
  private final CompressedVariableSizedBlobColumnSupplier compressedRawColumnSupplier;
  private final ImmutableBitmap nullValues;
  private final Supplier<TKeyDictionary> fieldsSupplier;
  private final FieldTypeInfo fieldInfo;
  private final Supplier<TStringDictionary> stringDictionarySupplier;
  private final Supplier<FixedIndexed<Long>> longDictionarySupplier;
  private final Supplier<FixedIndexed<Double>> doubleDictionarySupplier;
  @Nullable
  private final Supplier<FrontCodedIntArrayIndexed> arrayDictionarySupplier;
  private final SegmentFileMapper fileMapper;
  private final String rootFieldPath;
  private final ColumnType logicalType;
  private final String columnName;
  private final NestedCommonFormatColumnFormatSpec formatSpec;
  private final ByteOrder byteOrder;
  private final ConcurrentHashMap<Integer, BaseColumnHolder> columns = new ConcurrentHashMap<>();
  private CompressedVariableSizedBlobColumn compressedRawColumn;

  public CompressedNestedDataComplexColumn(
      String columnName,
      ColumnType logicalType,
      @SuppressWarnings("unused") ColumnConfig columnConfig,
      @Nullable CompressedVariableSizedBlobColumnSupplier compressedRawColumnSupplier,
      ImmutableBitmap nullValues,
      Supplier<TKeyDictionary> fieldsSupplier,
      FieldTypeInfo fieldInfo,
      Supplier<TStringDictionary> stringDictionary,
      Supplier<FixedIndexed<Long>> longDictionarySupplier,
      Supplier<FixedIndexed<Double>> doubleDictionarySupplier,
      @Nullable Supplier<FrontCodedIntArrayIndexed> arrayDictionarySupplier,
      SegmentFileMapper fileMapper,
      NestedCommonFormatColumnFormatSpec formatSpec,
      ByteOrder byteOrder,
      String rootFieldPath
  )
  {
    this.columnName = columnName;
    this.logicalType = logicalType;
    this.nullValues = nullValues;
    this.fieldsSupplier = fieldsSupplier;
    this.fieldInfo = fieldInfo;
    this.stringDictionarySupplier = stringDictionary;
    this.longDictionarySupplier = longDictionarySupplier;
    this.doubleDictionarySupplier = doubleDictionarySupplier;
    this.arrayDictionarySupplier = arrayDictionarySupplier;
    this.fileMapper = fileMapper;
    this.closer = Closer.create();
    this.compressedRawColumnSupplier = compressedRawColumnSupplier;
    this.formatSpec = formatSpec;
    this.byteOrder = byteOrder;
    this.rootFieldPath = rootFieldPath;
    this.columnConfig = columnConfig;
  }

  public abstract List<NestedPathPart> parsePath(String path);

  public abstract String getField(List<NestedPathPart> path);

  public abstract String getFieldFileName(String fileNameBase, String field, int fieldIndex);

  @Override
  public SortedMap<String, FieldTypeInfo.MutableTypeSet> getFieldTypeInfo()
  {
    SortedMap<String, FieldTypeInfo.MutableTypeSet> fieldMap = new TreeMap<>();
    for (NestedField field : getAllNestedFields()) {
      FieldTypeInfo.TypeSet types = fieldInfo.getTypes(field.fieldIndex);
      fieldMap.put(field.fieldName, new FieldTypeInfo.MutableTypeSet(types.getByteValue()));
    }
    return fieldMap;
  }

  @Override
  public ColumnType getLogicalType()
  {
    return logicalType;
  }

  @Override
  public List<List<NestedPathPart>> getNestedFields()
  {
    return getAllParsedNestedFields().stream().map(pair -> pair.rhs).collect(Collectors.toList());
  }

  public TStringDictionary getUtf8BytesDictionary()
  {
    return stringDictionarySupplier.get();
  }

  @Override
  public Indexed<String> getStringDictionary()
  {
    return new StringEncodingStrategies.Utf8ToStringIndexed(stringDictionarySupplier.get());
  }

  @Override
  public Indexed<Long> getLongDictionary()
  {
    return longDictionarySupplier.get();
  }

  @Override
  public Indexed<Double> getDoubleDictionary()
  {
    return doubleDictionarySupplier.get();
  }

  @Override
  public Indexed<Object[]> getArrayDictionary()
  {
    if (arrayDictionarySupplier == null) {
      return Indexed.empty();
    }
    Iterable<Object[]> arrays = () -> {
      final TStringDictionary stringDictionary = stringDictionarySupplier.get();
      final FixedIndexed<Long> longDictionary = longDictionarySupplier.get();
      final FixedIndexed<Double> doubleDictionary = doubleDictionarySupplier.get();

      return new Iterator<>()
      {
        final Iterator<int[]> delegate = arrayDictionarySupplier.get().iterator();

        @Override
        public boolean hasNext()
        {
          return delegate.hasNext();
        }

        @Override
        public Object[] next()
        {
          final int[] next = delegate.next();
          final Object[] nextArray = new Object[next.length];
          for (int i = 0; i < nextArray.length; i++) {
            nextArray[i] = lookupId(next[i]);
          }
          return nextArray;
        }

        private Object lookupId(int globalId)
        {
          if (globalId == 0) {
            return null;
          }
          final int adjustLongId = stringDictionary.size();
          final int adjustDoubleId = stringDictionary.size() + longDictionary.size();
          if (globalId < adjustLongId) {
            return StringUtils.fromUtf8Nullable(stringDictionary.get(globalId));
          } else if (globalId < adjustDoubleId) {
            return longDictionary.get(globalId - adjustLongId);
          } else if (globalId < adjustDoubleId + doubleDictionary.size()) {
            return doubleDictionary.get(globalId - adjustDoubleId);
          }
          throw new IAE("Unknown globalId [%s]", globalId);
        }
      };
    };
    return new Indexed<>()
    {
      @Override
      public int size()
      {
        return arrayDictionarySupplier.get().size();
      }

      @Nullable
      @Override
      public Object[] get(int index)
      {
        throw new UnsupportedOperationException("get not supported");
      }

      @Override
      public int indexOf(@Nullable Object[] value)
      {
        throw new UnsupportedOperationException("indexOf not supported");
      }

      @Override
      public Iterator<Object[]> iterator()
      {
        return arrays.iterator();
      }

      @Override
      public void inspectRuntimeShape(RuntimeShapeInspector inspector)
      {
        // meh
      }
    };
  }

  public ImmutableBitmap getNullValues()
  {
    return nullValues;
  }

  @Override
  @Nullable
  public Object getRowValue(int rowNum)
  {
    if (nullValues.get(rowNum)) {
      return null;
    }

    if (compressedRawColumn == null && compressedRawColumnSupplier != null) {
      compressedRawColumn = closer.register(compressedRawColumnSupplier.get());
    }

    if (compressedRawColumnSupplier != null) {
      final ByteBuffer valueBuffer = compressedRawColumn.get(rowNum);
      return STRATEGY.fromByteBuffer(valueBuffer, valueBuffer.remaining());
    }

    final List<StructuredDataBuilder.Element> elements = getAllParsedNestedFields()
        .stream()
        .map(pair -> {
          NestedFieldDictionaryEncodedColumn column = (NestedFieldDictionaryEncodedColumn) getColumnHolder(
              pair.lhs.fieldName,
              pair.lhs.fieldIndex
          ).getColumn();
          return StructuredDataBuilder.Element.of(pair.rhs, column.lookupObject(column.getSingleValueRow(rowNum)));
        })
        .collect(Collectors.toList());
    return new StructuredDataBuilder(elements).build();
  }

  @Override
  public ColumnValueSelector<?> makeColumnValueSelector(ReadableOffset offset)
  {
    List<NestedField> allFields = getAllNestedFields();
    if (!logicalType.equals(ColumnType.NESTED_DATA)
        && allFields.size() == 1
        && rootFieldPath.equals(Iterables.getOnlyElement(allFields).fieldName)) {
      return makeColumnValueSelector(
          ImmutableList.of(),
          null /* not used */,
          offset
      );
    }
    final Supplier<Object> valueProvider;
    if (compressedRawColumnSupplier != null) {
      if (compressedRawColumn == null) {
        compressedRawColumn = closer.register(compressedRawColumnSupplier.get());
      }
      valueProvider = () -> {
        final ByteBuffer valueBuffer = compressedRawColumn.get(offset.getOffset());
        return STRATEGY.fromByteBuffer(valueBuffer, valueBuffer.remaining());
      };
    } else {
      List<Pair<List<NestedPathPart>, ? extends ColumnValueSelector>> fieldSelectors =
          getAllParsedNestedFields().stream()
                                    .map(pair -> Pair.of(
                                        pair.rhs,
                                        getColumnHolder(
                                            pair.lhs.fieldName,
                                            pair.lhs.fieldIndex
                                        ).getColumn().makeColumnValueSelector(offset)
                                    ))
                                    .collect(Collectors.toList());
      valueProvider = () -> {
        List<StructuredDataBuilder.Element> elements = fieldSelectors
            .stream()
            .map(c -> StructuredDataBuilder.Element.of(c.lhs, c.rhs.getObject()))
            .collect(Collectors.toList());
        return new StructuredDataBuilder(elements).build();
      };
    }
    return new ObjectColumnSelector()
    {
      @Nullable
      @Override
      public Object getObject()
      {
        if (nullValues.get(offset.getOffset())) {
          return null;
        }
        return valueProvider.get();
      }

      @Override
      public Class classOfObject()
      {
        return getClazz();
      }

      @Override
      public void inspectRuntimeShape(RuntimeShapeInspector inspector)
      {
        inspector.visit("column", CompressedNestedDataComplexColumn.this);
      }
    };
  }

  @Override
  public VectorObjectSelector makeVectorObjectSelector(ReadableVectorOffset offset)
  {
    List<Pair<NestedField, List<NestedPathPart>>> allFields = getAllParsedNestedFields();
    if (!logicalType.equals(ColumnType.NESTED_DATA)
        && allFields.size() == 1
        && rootFieldPath.equals(Iterables.getOnlyElement(allFields).lhs.fieldName)) {
      return makeVectorObjectSelector(
          Collections.emptyList(),
          null /* not used */,
          offset
      );
    }

    AtomicInteger atomicOffset = new AtomicInteger(-1);
    final Supplier<Object> valueProvider;
    if (compressedRawColumnSupplier != null) {
      if (compressedRawColumn == null) {
        compressedRawColumn = closer.register(compressedRawColumnSupplier.get());
      }
      valueProvider = () -> {
        final ByteBuffer valueBuffer = compressedRawColumn.get(atomicOffset.get());
        return STRATEGY.fromByteBuffer(valueBuffer, valueBuffer.remaining());
      };
    } else {
      AtomicIntegerReadableOffset readableAtomicOffset = new AtomicIntegerReadableOffset(atomicOffset);
      final List<Pair<List<NestedPathPart>, ? extends ColumnValueSelector>> fieldSelectors =
          allFields.stream()
                   .map(pair -> Pair.of(
                       pair.rhs,
                       getColumnHolder(
                           pair.lhs.fieldName,
                           pair.lhs.fieldIndex
                       ).getColumn().makeColumnValueSelector(readableAtomicOffset)
                   ))
                   .collect(Collectors.toList());
      valueProvider = () -> {
        List<StructuredDataBuilder.Element> elements = fieldSelectors
            .stream()
            .map(c -> StructuredDataBuilder.Element.of(c.lhs, c.rhs.getObject()))
            .collect(Collectors.toList());
        return new StructuredDataBuilder(elements).build();
      };
    }

    return new VectorObjectSelector()
    {
      final Object[] vector = new Object[offset.getMaxVectorSize()];

      private int id = ReadableVectorInspector.NULL_ID;

      @Override
      public Object[] getObjectVector()
      {
        if (id == offset.getId()) {
          return vector;
        }

        if (offset.isContiguous()) {
          final int startOffset = offset.getStartOffset();
          final int vectorSize = offset.getCurrentVectorSize();

          for (int i = 0; i < vectorSize; i++) {
            vector[i] = getForOffset(startOffset + i);
          }
        } else {
          final int[] offsets = offset.getOffsets();
          final int vectorSize = offset.getCurrentVectorSize();

          for (int i = 0; i < vectorSize; i++) {
            vector[i] = getForOffset(offsets[i]);

          }
        }

        id = offset.getId();
        return vector;
      }

      @Nullable
      private Object getForOffset(int offset)
      {
        if (nullValues.get(offset)) {
          // maybe someday can use bitmap batch operations for nulls?
          return null;
        }
        atomicOffset.set(offset);
        return valueProvider.get();
      }

      @Override
      public int getCurrentVectorSize()
      {
        return offset.getCurrentVectorSize();
      }

      @Override
      public int getMaxVectorSize()
      {
        return offset.getMaxVectorSize();
      }
    };
  }

  @Override
  public VectorValueSelector makeVectorValueSelector(ReadableVectorOffset offset)
  {
    List<NestedField> allFields = getAllNestedFields();
    if (!logicalType.equals(ColumnType.NESTED_DATA)
        && allFields.size() == 1
        && rootFieldPath.equals(Iterables.getOnlyElement(allFields).fieldName)) {
      return makeVectorValueSelector(
          Collections.emptyList(),
          null /* not used */,
          offset
      );
    }
    return super.makeVectorValueSelector(offset);
  }

  @Override
  public int getLength()
  {
    if (compressedRawColumn == null && compressedRawColumnSupplier != null) {
      compressedRawColumn = closer.register(compressedRawColumnSupplier.get());
    }
    return compressedRawColumnSupplier != null ? compressedRawColumn.size() : -1;
  }

  @Override
  public void close()
  {
    CloseableUtils.closeAndWrapExceptions(closer);
  }


  /**
   * Create a selector for a nested path.
   *
   * @param path            the path
   * @param selectorFactory unused
   * @param readableOffset  offset for the selector
   */
  @Override
  public DimensionSelector makeDimensionSelector(
      List<NestedPathPart> path,
      ExtractionFn extractionFn,
      ColumnSelectorFactory selectorFactory,
      ReadableOffset readableOffset
  )
  {
    final Field field = getNestedFieldOrNestedArrayElementFromPath(path);
    if (field instanceof NestedField) {
      DictionaryEncodedColumn<?> col = (DictionaryEncodedColumn<?>) getColumnHolder(
          ((NestedField) field).fieldName,
          ((NestedField) field).fieldIndex
      ).getColumn();
      return col.makeDimensionSelector(readableOffset, extractionFn);
    } else if (field instanceof NestedArrayElement) {
      final ColumnValueSelector<?> elementSelector = makeColumnValueSelector(field, readableOffset);
      return new BaseSingleValueDimensionSelector()
      {
        @Nullable
        @Override
        protected String getValue()
        {
          final Object element = elementSelector.getObject();
          final String value = element == null || element instanceof Object[] ? null : String.valueOf(element);
          return extractionFn == null ? value : extractionFn.apply(value);
        }

        @Override
        public void inspectRuntimeShape(RuntimeShapeInspector inspector)
        {
          elementSelector.inspectRuntimeShape(inspector);
        }
      };
    }
    return DimensionSelector.constant(null);
  }

  /**
   * Create a selector for a nested path.
   *
   * @param path            the path
   * @param selectorFactory unused
   * @param readableOffset  offset for the selector
   */
  @Override
  public ColumnValueSelector<?> makeColumnValueSelector(
      List<NestedPathPart> path,
      ColumnSelectorFactory selectorFactory,
      ReadableOffset readableOffset
  )
  {
    return makeColumnValueSelector(getNestedFieldOrNestedArrayElementFromPath(path), readableOffset);
  }

  private ColumnValueSelector<?> makeColumnValueSelector(@Nullable Field field, ReadableOffset readableOffset)
  {
    if (field instanceof NestedField) {
      final NestedField nestedField = (NestedField) field;
      return getColumnHolder(nestedField.fieldName, nestedField.fieldIndex).getColumn()
                                                                           .makeColumnValueSelector(readableOffset);
    } else if (field instanceof NestedArrayElement) {
      final NestedArrayElement arrayElement = (NestedArrayElement) field;
      final int elementNumber = arrayElement.elementNumber;
      if (elementNumber < 0) {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.INVALID_INPUT)
                            .build(
                                "Cannot make array element selector for path [%s[%s]], negative array index not supported for this selector",
                                arrayElement.arrayField.fieldName,
                                elementNumber
                            );
      }
      final ColumnValueSelector<?> arraySelector = makeColumnValueSelector(arrayElement.arrayField, readableOffset);
      final ColumnValueSelector<?> elementSelector = makeColumnValueSelector(arrayElement.elementField, readableOffset);
      return new ColumnValueSelector<>()
      {
        @Override
        public boolean isNull()
        {
          return DimensionHandlerUtils.isNumericNull(getObject());
        }

        @Override
        public long getLong()
        {
          return Numbers.tryParseLong(getObject(), 0L);
        }

        @Override
        public float getFloat()
        {
          return Numbers.tryParseFloat(getObject(), 0f);
        }

        @Override
        public double getDouble()
        {
          return Numbers.tryParseDouble(getObject(), 0.0);
        }

        @Override
        public void inspectRuntimeShape(RuntimeShapeInspector inspector)
        {
          inspector.visit("arraySelector", arraySelector);
          inspector.visit("elementSelector", elementSelector);
        }

        @Nullable
        @Override
        public Object getObject()
        {
          final Object o = arraySelector.getObject();
          if (o instanceof Object[]) {
            final Object[] array = (Object[]) o;
            return elementNumber < array.length ? array[elementNumber] : null;
          }
          return elementSelector.getObject();
        }

        @Override
        public Class<?> classOfObject()
        {
          return Object.class;
        }
      };

    }
    return NilColumnValueSelector.instance();
  }

  @Override
  public SingleValueDimensionVectorSelector makeSingleValueDimensionVectorSelector(
      List<NestedPathPart> path,
      VectorColumnSelectorFactory selectorFactory,
      ReadableVectorOffset readableOffset
  )
  {
    final Field field = getNestedFieldOrNestedArrayElementFromPath(path);
    if (field instanceof NestedField) {
      NestedField nestedField = (NestedField) field;
      DictionaryEncodedColumn<?> col = (DictionaryEncodedColumn<?>) getColumnHolder(
          nestedField.fieldName,
          nestedField.fieldIndex
      ).getColumn();
      return col.makeSingleValueDimensionVectorSelector(readableOffset);
    } else if (field instanceof NestedArrayElement) {
      throw DruidException.defensive("Array element [%s] is not dictionary encoded", path);
    }
    return NilVectorSelector.create(readableOffset);
  }

  /**
   * Create a selector for a nested path.
   *
   * @param path            the path
   * @param selectorFactory unused
   * @param readableOffset  offset for the selector
   */
  @Override
  public VectorObjectSelector makeVectorObjectSelector(
      List<NestedPathPart> path,
      VectorColumnSelectorFactory selectorFactory,
      ReadableVectorOffset readableOffset
  )
  {
    return makeVectorObjectSelector(getNestedFieldOrNestedArrayElementFromPath(path), readableOffset);
  }

  private VectorObjectSelector makeVectorObjectSelector(@Nullable Field field, ReadableVectorOffset readableOffset)
  {
    if (field instanceof NestedField) {
      NestedField nestedField = (NestedField) field;
      return getColumnHolder(nestedField.fieldName, nestedField.fieldIndex).getColumn()
                                                                           .makeVectorObjectSelector(readableOffset);
    } else if (field instanceof NestedArrayElement) {
      final NestedArrayElement arrayElement = (NestedArrayElement) field;
      final int elementNumber = arrayElement.elementNumber;
      if (elementNumber < 0) {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.INVALID_INPUT)
                            .build(
                                "Cannot make array element selector for path [%s[%s]], negative array index not supported for this selector",
                                arrayElement.arrayField.fieldName,
                                elementNumber
                            );
      }
      if (arrayElement.elementField != null
          || getFieldTypes(arrayElement.arrayField).stream().anyMatch(type -> !type.isArray())) {
        return makeRowByRowVectorObjectSelector(arrayElement, readableOffset);
      }
      final VectorObjectSelector arraySelector = makeVectorObjectSelector(arrayElement.arrayField, readableOffset);
      return new VectorObjectSelector()
      {
        private final Object[] elements = new Object[arraySelector.getMaxVectorSize()];
        private int id = ReadableVectorInspector.NULL_ID;

        @Override
        public Object[] getObjectVector()
        {
          if (readableOffset.getId() != id) {
            final Object[] delegate = arraySelector.getObjectVector();
            for (int i = 0; i < arraySelector.getCurrentVectorSize(); i++) {
              Object maybeArray = delegate[i];
              if (maybeArray instanceof Object[]) {
                Object[] anArray = (Object[]) maybeArray;
                if (elementNumber < anArray.length) {
                  final Object element = anArray[elementNumber];
                  elements[i] = element;
                } else {
                  elements[i] = null;
                }
              } else {
                elements[i] = null;
              }
            }
            id = readableOffset.getId();
          }
          return elements;
        }

        @Override
        public int getMaxVectorSize()
        {
          return arraySelector.getMaxVectorSize();
        }

        @Override
        public int getCurrentVectorSize()
        {
          return arraySelector.getCurrentVectorSize();
        }
      };
    }

    return NilVectorSelector.create(readableOffset);
  }

  /**
   * Create a selector for a nested path.
   *
   * @param path            the path
   * @param selectorFactory unused
   * @param readableOffset  offset for the selector
   */
  @Override
  public VectorValueSelector makeVectorValueSelector(
      List<NestedPathPart> path,
      VectorColumnSelectorFactory selectorFactory,
      ReadableVectorOffset readableOffset
  )
  {
    final Field field = getNestedFieldOrNestedArrayElementFromPath(path);
    if (field instanceof NestedField) {
      NestedField nestedField = (NestedField) field;
      return getColumnHolder(nestedField.fieldName, nestedField.fieldIndex).getColumn()
                                                                           .makeVectorValueSelector(readableOffset);
    } else if (field instanceof NestedArrayElement) {
      final VectorObjectSelector elementSelector = makeVectorObjectSelector(field, readableOffset);
      return new VectorValueSelector()
      {
        private final long[] longs = new long[readableOffset.getMaxVectorSize()];
        private final double[] doubles = new double[readableOffset.getMaxVectorSize()];
        private final float[] floats = new float[readableOffset.getMaxVectorSize()];
        private final boolean[] nulls = new boolean[readableOffset.getMaxVectorSize()];
        private int id = ReadableVectorInspector.NULL_ID;

        private void computeNumbers()
        {
          if (readableOffset.getId() != id) {
            final Object[] elements = elementSelector.getObjectVector();
            for (int i = 0; i < elementSelector.getCurrentVectorSize(); i++) {
              final Number number;
              if (elements[i] instanceof Number) {
                number = (Number) elements[i];
              } else if (elements[i] instanceof String) {
                number = Doubles.tryParse((String) elements[i]);
              } else {
                number = null;
              }
              longs[i] = number == null ? 0L : number.longValue();
              doubles[i] = number == null ? 0.0 : number.doubleValue();
              floats[i] = number == null ? 0f : number.floatValue();
              nulls[i] = number == null;
            }
            id = readableOffset.getId();
          }
        }

        @Override
        public long[] getLongVector()
        {
          if (readableOffset.getId() != id) {
            computeNumbers();
          }
          return longs;
        }

        @Override
        public float[] getFloatVector()
        {
          if (readableOffset.getId() != id) {
            computeNumbers();
          }
          return floats;
        }

        @Override
        public double[] getDoubleVector()
        {
          if (readableOffset.getId() != id) {
            computeNumbers();
          }
          return doubles;
        }

        @Nullable
        @Override
        public boolean[] getNullVector()
        {
          if (readableOffset.getId() != id) {
            computeNumbers();
          }
          return nulls;
        }

        @Override
        public int getMaxVectorSize()
        {
          return elementSelector.getMaxVectorSize();
        }

        @Override
        public int getCurrentVectorSize()
        {
          return elementSelector.getCurrentVectorSize();
        }
      };
    }
    return NilVectorSelector.create(readableOffset);
  }

  /**
   * Makes a vector selector on top of {@link #makeColumnValueSelector(Field, ReadableOffset)}.
   * The vector selectors of the fields can't be used for an element that is in two fields,
   * because each of them casts its values to the type of its own field.
   * They can't be used for a field with arrays and scalars either,
   * because they turn the scalars into arrays with one element.
   */
  private VectorObjectSelector makeRowByRowVectorObjectSelector(
      NestedArrayElement arrayElement,
      ReadableVectorOffset readableOffset
  )
  {
    final AtomicInteger row = new AtomicInteger(-1);
    final ColumnValueSelector<?> selector = makeColumnValueSelector(arrayElement, new AtomicIntegerReadableOffset(row));
    final ExpressionType type = ExpressionType.fromColumnTypeStrict(
        ColumnType.leastRestrictiveType(getFieldTypes(arrayElement))
    );
    return new VectorObjectSelector()
    {
      private final Object[] objects = new Object[readableOffset.getMaxVectorSize()];
      private int id = ReadableVectorInspector.NULL_ID;

      @Override
      public Object[] getObjectVector()
      {
        if (readableOffset.getId() != id) {
          for (int i = 0; i < readableOffset.getCurrentVectorSize(); i++) {
            row.set(readableOffset.getOffset(i));
            objects[i] = ExprEval.ofType(type, selector.getObject()).value();
          }
          id = readableOffset.getId();
        }
        return objects;
      }

      @Override
      public int getMaxVectorSize()
      {
        return readableOffset.getMaxVectorSize();
      }

      @Override
      public int getCurrentVectorSize()
      {
        return readableOffset.getCurrentVectorSize();
      }
    };
  }

  @Nullable
  @Override
  public Set<ColumnType> getFieldTypes(List<NestedPathPart> path)
  {
    return getFieldTypes(getNestedFieldOrNestedArrayElementFromPath(path));
  }

  @Nullable
  private Set<ColumnType> getFieldTypes(@Nullable Field field)
  {
    if (field instanceof NestedField) {
      return FieldTypeInfo.convertToSet(fieldInfo.getTypes(((NestedField) field).fieldIndex).getByteValue());
    } else if (field instanceof NestedArrayElement) {
      final NestedArrayElement arrayElement = (NestedArrayElement) field;
      final Set<ColumnType> elementTypes = new HashSet<>();
      for (ColumnType type : getFieldTypes(arrayElement.arrayField)) {
        elementTypes.add(type.isArray() ? (ColumnType) type.getElementType() : type);
      }
      if (arrayElement.elementField != null) {
        elementTypes.addAll(getFieldTypes(arrayElement.elementField));
      }
      return elementTypes;
    }
    return null;
  }

  @Nullable
  @Override
  public ColumnType getFieldLogicalType(List<NestedPathPart> path)
  {
    final Set<ColumnType> types = getFieldTypes(path);
    return types == null ? null : ColumnType.leastRestrictiveType(types);
  }

  @Nullable
  @Override
  public BaseColumnHolder getColumnHolder(List<NestedPathPart> path)
  {
    final Field field = getNestedFieldOrNestedArrayElementFromPath(path);
    final NestedField nestedField = field instanceof NestedArrayElement
                                    ? ((NestedArrayElement) field).elementField
                                    : (NestedField) field;
    return nestedField == null ? null : getColumnHolder(nestedField.fieldName, nestedField.fieldIndex);
  }

  @Nullable
  @Override
  public ColumnIndexSupplier getColumnIndexSupplier(List<NestedPathPart> path)
  {
    final Field field = getNestedFieldOrNestedArrayElementFromPath(path);
    if (field instanceof NestedField) {
      final NestedField nestedField = (NestedField) field;
      return getColumnHolder(nestedField.fieldName, nestedField.fieldIndex).getIndexSupplier();
    } else if (field instanceof NestedArrayElement) {
      return NoIndexesColumnIndexSupplier.getInstance();
    }
    return null;
  }

  @Override
  public boolean isNumeric(List<NestedPathPart> path)
  {
    final ColumnType type = getFieldLogicalType(path);
    // a non-existent field can be considered numeric via a nil selector
    return type == null || type.isNumeric();
  }

  @SuppressWarnings("unchecked")
  @Nullable
  @Override
  public <T> T as(Class<T> clazz)
  {
    final Function<CompressedNestedDataComplexColumn, ?> asFn = AS_MAP.get(clazz);
    if (asFn != null) {
      return (T) asFn.apply(this);
    } else {
      return super.as(clazz);
    }
  }

  private BaseColumnHolder getColumnHolder(String field, int fieldIndex)
  {
    return columns.computeIfAbsent(fieldIndex, (f) -> readNestedFieldColumn(field, fieldIndex));
  }

  @Nullable
  private BaseColumnHolder readNestedFieldColumn(String field, int fieldIndex)
  {
    try {
      if (fieldIndex < 0) {
        return null;
      }
      final FieldTypeInfo.TypeSet types = fieldInfo.getTypes(fieldIndex);
      final String fieldFileName = getFieldFileName(columnName, field, fieldIndex);
      final ByteBuffer dataBuffer = fileMapper.mapFile(fieldFileName);
      if (dataBuffer == null) {
        throw new ISE(
            "Can't find field [%s] with name [%s] in [%s] file.",
            field,
            fieldFileName,
            columnName
        );
      }

      ColumnBuilder columnBuilder = new ColumnBuilder().setFileMapper(fileMapper);
      // heh, maybe this should be its own class, or DictionaryEncodedColumnPartSerde could be cooler
      DictionaryEncodedColumnPartSerde.VERSION version = DictionaryEncodedColumnPartSerde.VERSION.fromByte(
          dataBuffer.get()
      );
      // we should check this someday soon, but for now just read it to push the buffer position ahead
      int flags = dataBuffer.getInt();
      if (flags != DictionaryEncodedColumnPartSerde.NO_FLAGS) {
        throw DruidException.defensive(
            "Unrecognized bits set in space reserved for future flags for field column [%s]", field
        );
      }

      final Supplier<FixedIndexed<Integer>> localDictionarySupplier = FixedIndexed.read(
          dataBuffer,
          INT_TYPE_STRATEGY,
          byteOrder,
          Integer.BYTES
      );
      ByteBuffer bb = dataBuffer.asReadOnlyBuffer().order(byteOrder);
      int longsLength = bb.getInt();
      int doublesLength = bb.getInt();
      dataBuffer.position(dataBuffer.position() + Integer.BYTES + Integer.BYTES);
      int pos = dataBuffer.position();
      final Supplier<ColumnarLongs> longs = longsLength > 0 ? CompressedColumnarLongsSupplier.fromByteBuffer(
          dataBuffer,
          byteOrder,
          columnBuilder.getFileMapper()
      ) : () -> null;
      dataBuffer.position(pos + longsLength);
      pos = dataBuffer.position();
      final Supplier<ColumnarDoubles> doubles = doublesLength > 0 ? CompressedColumnarDoublesSuppliers.fromByteBuffer(
          dataBuffer,
          byteOrder,
          columnBuilder.getFileMapper()
      ) : () -> null;
      dataBuffer.position(pos + doublesLength);
      final WritableSupplier<ColumnarInts> ints;
      if (version == DictionaryEncodedColumnPartSerde.VERSION.COMPRESSED) {
        ints = CompressedVSizeColumnarIntsSupplier.fromByteBuffer(dataBuffer, byteOrder, columnBuilder.getFileMapper());
      } else {
        ints = VSizeColumnarInts.readFromByteBuffer(dataBuffer);
      }

      final ColumnType theType = types.getSingleType();
      columnBuilder.setHasMultipleValues(false)
                   .setType(theType != null
                            ? theType
                            : ColumnType.leastRestrictiveType(FieldTypeInfo.convertToSet(types.getByteValue())));
      final BitmapIndexType indexType;
      if (theType != null) {
        if (theType.getType() == ValueType.LONG) {
          indexType = formatSpec.getLongFieldBitmapIndexType();
        } else if (theType.getType() == ValueType.DOUBLE) {
          indexType = formatSpec.getDoubleFieldBitmapIndexType();
        } else {
          indexType = null;
        }
      } else {
        indexType = null;
      }

      final ImmutableBitmap nullBitmap;
      if (indexType == null || indexType instanceof BitmapIndexType.DictionaryEncodedValueIndex) {
        GenericIndexed<ImmutableBitmap> rBitmaps = BitmapIndexType.DictionaryEncodedValueIndex.read(
            dataBuffer,
            formatSpec.getBitmapEncoding().getObjectStrategy(),
            columnBuilder.getFileMapper()
        );
        final Supplier<FixedIndexed<Integer>> arrayElementDictionarySupplier;
        final GenericIndexed<ImmutableBitmap> arrayElementBitmaps;
        if (dataBuffer.hasRemaining()) {
          arrayElementDictionarySupplier = FixedIndexed.read(
              dataBuffer,
              INT_TYPE_STRATEGY,
              byteOrder,
              Integer.BYTES
          );
          arrayElementBitmaps = GenericIndexed.read(
              dataBuffer,
              formatSpec.getBitmapEncoding().getObjectStrategy(),
              columnBuilder.getFileMapper()
          );
        } else {
          arrayElementDictionarySupplier = null;
          arrayElementBitmaps = null;
        }
        final boolean hasNull = localDictionarySupplier.get().get(0) == 0;
        nullBitmap = hasNull
                     ? rBitmaps.get(0)
                     : formatSpec.getBitmapEncoding().getBitmapFactory().makeEmptyImmutableBitmap();
        columnBuilder.setHasNulls(hasNull)
                     .setIndexSupplier(new NestedFieldColumnIndexSupplier(
                         types,
                         formatSpec.getBitmapEncoding().getBitmapFactory(),
                         columnConfig,
                         rBitmaps,
                         localDictionarySupplier,
                         stringDictionarySupplier,
                         longDictionarySupplier,
                         doubleDictionarySupplier,
                         arrayDictionarySupplier,
                         arrayElementDictionarySupplier,
                         arrayElementBitmaps
                     ), true, false);
      } else if (indexType instanceof BitmapIndexType.NullValueIndex) {
        nullBitmap = BitmapIndexType.NullValueIndex.read(
            dataBuffer,
            formatSpec.getBitmapEncoding().getObjectStrategy()
        );
        columnBuilder.setHasNulls(!nullBitmap.isEmpty()).setNullValueIndexSupplier(nullBitmap);
      } else {
        throw DruidException.defensive("Unsupported BitmapIndexType[%s]", indexType);
      }

      columnBuilder.setDictionaryEncodedColumnSupplier(() -> closer.register(new NestedFieldDictionaryEncodedColumn(
          types,
          longs.get(),
          doubles.get(),
          ints.get(),
          stringDictionarySupplier.get(),
          longDictionarySupplier.get(),
          doubleDictionarySupplier.get(),
          arrayDictionarySupplier != null ? arrayDictionarySupplier.get() : null,
          localDictionarySupplier.get(),
          nullBitmap
      )));
      return columnBuilder.build();
    }
    catch (IOException ex) {
      throw new RE(ex, "Failed to read data for [%s]", field);
    }
  }

  private static final class IntTypeStrategy implements TypeStrategy<Integer>
  {
    @Override
    public int estimateSizeBytes(Integer value)
    {
      return Integer.BYTES;
    }

    @Override
    public Integer read(ByteBuffer buffer)
    {
      return buffer.getInt();
    }

    @Override
    public Integer read(ByteBuffer buffer, int offset)
    {
      return buffer.getInt(offset);
    }

    @Override
    public boolean readRetainsBufferReference()
    {
      return false;
    }

    @Override
    public int write(ByteBuffer buffer, Integer value, int maxSizeBytes)
    {
      TypeStrategies.checkMaxSize(buffer.remaining(), maxSizeBytes, ColumnType.LONG);
      final int sizeBytes = Integer.BYTES;
      final int remaining = maxSizeBytes - sizeBytes;
      if (remaining >= 0) {
        buffer.putInt(value);
        return sizeBytes;
      }
      return remaining;
    }

    @Override
    public int compare(Object o1, Object o2)
    {
      return Integer.compare(((Number) o1).intValue(), ((Number) o2).intValue());
    }
  }

  private List<NestedField> getAllNestedFields()
  {
    TKeyDictionary fields = fieldsSupplier.get();
    List<NestedField> allFields = new ArrayList<>(fields.size());
    for (int i = 0; i < fields.size(); i++) {
      String field = StringUtils.fromUtf8(fields.get(i));
      allFields.add(new NestedField(field, i));
    }
    return allFields;
  }

  private List<Pair<NestedField, List<NestedPathPart>>> getAllParsedNestedFields()
  {
    TKeyDictionary fields = fieldsSupplier.get();
    List<Pair<NestedField, List<NestedPathPart>>> allFields = new ArrayList<>(fields.size());
    for (int i = 0; i < fields.size(); i++) {
      String field = StringUtils.fromUtf8(fields.get(i));
      allFields.add(Pair.of(new NestedField(field, i), parsePath(field)));
    }
    return allFields;
  }

  /**
   * Returns a representation of a field or array element within a nested object structure, given a path.
   * <p>
   * Returns null if the path does not correspond to any field or array element.
   */
  @Nullable
  private Field getNestedFieldOrNestedArrayElementFromPath(List<NestedPathPart> path)
  {
    final TKeyDictionary fields = fieldsSupplier.get();
    final boolean isArrayElement = !path.isEmpty() && path.get(path.size() - 1) instanceof NestedPathArrayElement;
    final List<NestedPathPart> arrayPath = isArrayElement ? path.subList(0, path.size() - 1) : null;
    NestedField arrayField = null;
    NestedField field = null;
    // fields are sorted by name, and an array has a shorter name than its elements,
    // so the array is found before the loop ends at the element
    for (int i = 0; i < fields.size() && field == null; i++) {
      final String fieldName = StringUtils.fromUtf8(fields.get(i));
      final List<NestedPathPart> fieldPath = parsePath(fieldName);
      if (fieldPath.equals(path)) {
        field = new NestedField(fieldName, i);
      } else if (fieldPath.equals(arrayPath)) {
        arrayField = new NestedField(fieldName, i);
      }
    }
    if (arrayField == null || (field != null && !hasArrayElements(arrayField))) {
      return field;
    }
    return new NestedArrayElement(arrayField, ((NestedPathArrayElement) path.get(path.size() - 1)).getIndex(), field);
  }

  /**
   * Checks if a field has an array with at least one element that is not null.
   * Values are sorted: arrays come last, and arrays with only null elements before all other arrays.
   * So it is enough to check the last value.
   */
  private boolean hasArrayElements(NestedField field)
  {
    final NestedFieldDictionaryEncodedColumn<?> column =
        (NestedFieldDictionaryEncodedColumn<?>) getColumnHolder(field.fieldName, field.fieldIndex).getColumn();
    final Object lastValue = column.lookupObject(column.getCardinality() - 1);
    return lastValue instanceof Object[] && Arrays.stream((Object[]) lastValue).anyMatch(Objects::nonNull);
  }

  /**
   * Represents a single target element within a nested object structure.
   */
  interface Field
  {
  }

  /**
   * Represents a field located within a nested object hierarchy, could be scalar or array.
   */
  private static class NestedField implements Field
  {
    private final String fieldName;
    private final int fieldIndex;

    NestedField(String fieldName, int fieldIndex)
    {
      this.fieldName = fieldName;
      this.fieldIndex = fieldIndex;
    }
  }

  /**
   * Represents an element of an array inside a nested object hierarchy.
   * An array of only strings or numbers is stored as a single field, any other array as a field per element.
   * If a segment has both kinds of arrays at the same path, the values of an element are in two fields,
   * but for each row at most one of them has a value.
   */
  private static class NestedArrayElement implements Field
  {
    private final NestedField arrayField;
    private final int elementNumber;
    /**
     * The field of the element itself, or null if all arrays are in {@link #arrayField}.
     */
    @Nullable
    private final NestedField elementField;

    NestedArrayElement(NestedField arrayField, int elementNumber, @Nullable NestedField elementField)
    {
      this.arrayField = arrayField;
      this.elementNumber = elementNumber;
      this.elementField = elementField;
    }
  }
}
