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

import org.apache.druid.data.input.impl.remote.RemoteInputSource;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.filter.DruidPredicateFactory;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionDictionarySelector;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.ResidentCursorFactory;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.join.filter.AllNullColumnSelectorFactory;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.utils.CloseableUtils;
import org.joda.time.Interval;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.function.Supplier;

/**
 * Segment over a remote Druid read in the {@code frames} transfer format.
 * Its cursor reads the frames as the source wrote them, one at a time, without converting rows to input rows.
 * The read starts when a cursor is made, and cannot be reset.
 */
public class RemoteFrameSegment implements Segment
{
  private final RemoteInputSource inputSource;
  private final RowSignature signature;

  /**
   * @param inputSource a planned remote read, bound to its split, in the {@code frames} transfer format
   * @param signature   the planned signature
   */
  public RemoteFrameSegment(final RemoteInputSource inputSource, final RowSignature signature)
  {
    this.inputSource = inputSource;
    this.signature = signature;
  }

  @Nullable
  @Override
  public SegmentId getId()
  {
    return null;
  }

  @Override
  public Interval getDataInterval()
  {
    return Intervals.ETERNITY;
  }

  @SuppressWarnings("unchecked")
  @Nullable
  @Override
  public <T> T as(@Nonnull final Class<T> clazz)
  {
    if (CursorFactory.class.equals(clazz)) {
      return (T) new FramesCursorFactory();
    }
    return null;
  }

  @Override
  public void close()
  {
    // Nothing to close: each cursor holder owns its read.
  }

  private class FramesCursorFactory implements ResidentCursorFactory
  {
    @Override
    public CursorHolder makeCursorHolder(final CursorBuildSpec spec)
    {
      return new CursorHolder()
      {
        @Nullable
        private FramesCursor cursor;

        @Override
        public Cursor asCursor()
        {
          if (cursor == null) {
            cursor = new FramesCursor(
                inputSource.readFrames(),
                FrameReader.create(inputSource.getSignature()),
                spec
            );
          }
          return cursor;
        }

        @Override
        public void close()
        {
          if (cursor != null) {
            cursor.close();
          }
        }
      };
    }

    @Override
    public RowSignature getRowSignature()
    {
      return signature;
    }

    @Nullable
    @Override
    public ColumnCapabilities getColumnCapabilities(final String column)
    {
      return signature.getColumnCapabilities(column);
    }
  }

  /**
   * Cursor over the rows of each frame in turn, with the {@link CursorBuildSpec} applied to each frame.
   * Selectors follow the cursor from one frame to the next.
   */
  private static class FramesCursor implements Cursor
  {
    private final CloseableIterator<Frame> frames;
    private final FrameReader frameReader;
    private final CursorBuildSpec spec;
    private final DelegatingColumnSelectorFactory columnSelectorFactory = new DelegatingColumnSelectorFactory();
    @Nullable
    private CursorHolder frameCursorHolder;
    @Nullable
    private Cursor frameCursor;
    private boolean done;

    private FramesCursor(
        final CloseableIterator<Frame> frames,
        final FrameReader frameReader,
        final CursorBuildSpec spec
    )
    {
      this.frames = frames;
      this.frameReader = frameReader;
      this.spec = spec;
      try {
        nextFrame();
      }
      catch (Throwable e) {
        throw CloseableUtils.closeAndWrapInCatch(e, frames);
      }
    }

    @Override
    public ColumnSelectorFactory getColumnSelectorFactory()
    {
      return columnSelectorFactory;
    }

    @Override
    public void advance()
    {
      frameCursor.advance();
      if (frameCursor.isDone()) {
        nextFrame();
      }
    }

    @Override
    public void advanceUninterruptibly()
    {
      frameCursor.advanceUninterruptibly();
      if (frameCursor.isDone()) {
        nextFrame();
      }
    }

    @Override
    public boolean isDone()
    {
      return done;
    }

    @Override
    public boolean isDoneOrInterrupted()
    {
      return done || Thread.currentThread().isInterrupted();
    }

    @Override
    public void reset()
    {
      throw DruidException.defensive("Cannot reset a cursor over a remote Druid read");
    }

    /**
     * Moves to the first row of the next frame that has a row matching the build spec, or marks the cursor done.
     */
    private void nextFrame()
    {
      closeFrame();
      while (frames.hasNext()) {
        final Frame frame = frames.next();
        frameCursorHolder = frameReader.makeCursorFactory(frame).makeCursorHolder(spec);
        frameCursor = frameCursorHolder.asCursor();
        if (frameCursor != null && !frameCursor.isDone()) {
          columnSelectorFactory.setDelegate(frameCursor.getColumnSelectorFactory());
          return;
        }
        closeFrame();
      }
      done = true;
      columnSelectorFactory.setDelegate(new AllNullColumnSelectorFactory());
    }

    private void closeFrame()
    {
      frameCursor = null;
      if (frameCursorHolder != null) {
        frameCursorHolder.close();
        frameCursorHolder = null;
      }
    }

    private void close()
    {
      closeFrame();
      CloseableUtils.closeAndWrapExceptions(frames);
    }
  }

  /**
   * Factory whose selectors read from the factory of the current frame, and move to the next one when it changes.
   * Dictionaries differ between frames, so dimension selectors have no dictionary of their own.
   */
  private static class DelegatingColumnSelectorFactory implements ColumnSelectorFactory
  {
    private ColumnSelectorFactory delegate = new AllNullColumnSelectorFactory();
    private long generation;

    private void setDelegate(final ColumnSelectorFactory delegate)
    {
      this.delegate = delegate;
      generation++;
    }

    @Override
    public DimensionSelector makeDimensionSelector(final DimensionSpec dimensionSpec)
    {
      return new DelegatingDimensionSelector(() -> delegate.makeDimensionSelector(dimensionSpec));
    }

    @Override
    public ColumnValueSelector makeColumnValueSelector(final String columnName)
    {
      return new DelegatingColumnValueSelector(() -> delegate.makeColumnValueSelector(columnName));
    }

    @Nullable
    @Override
    public ColumnCapabilities getColumnCapabilities(final String column)
    {
      return delegate.getColumnCapabilities(column);
    }

    /**
     * Holds the selector of the current frame, made again when the frame changes.
     */
    private class Current<T>
    {
      private final Supplier<T> maker;
      private long selectorGeneration = -1;
      @Nullable
      private T selector;

      private Current(final Supplier<T> maker)
      {
        this.maker = maker;
      }

      private T get()
      {
        if (selectorGeneration != generation) {
          selector = maker.get();
          selectorGeneration = generation;
        }
        return selector;
      }
    }

    private class DelegatingDimensionSelector implements DimensionSelector
    {
      private final Current<DimensionSelector> current;

      private DelegatingDimensionSelector(final Supplier<DimensionSelector> maker)
      {
        this.current = new Current<>(maker);
      }

      @Override
      public IndexedInts getRow()
      {
        return current.get().getRow();
      }

      @Override
      public ValueMatcher makeValueMatcher(@Nullable final String value)
      {
        final Current<ValueMatcher> matcher = new Current<>(() -> current.get().makeValueMatcher(value));
        return new DelegatingValueMatcher(matcher);
      }

      @Override
      public ValueMatcher makeValueMatcher(final DruidPredicateFactory predicateFactory)
      {
        final Current<ValueMatcher> matcher = new Current<>(() -> current.get().makeValueMatcher(predicateFactory));
        return new DelegatingValueMatcher(matcher);
      }

      @Override
      public int getValueCardinality()
      {
        return DimensionDictionarySelector.CARDINALITY_UNKNOWN;
      }

      @Nullable
      @Override
      public String lookupName(final int id)
      {
        return current.get().lookupName(id);
      }

      @Nullable
      @Override
      public ByteBuffer lookupNameUtf8(final int id)
      {
        return current.get().lookupNameUtf8(id);
      }

      @Override
      public boolean supportsLookupNameUtf8()
      {
        return current.get().supportsLookupNameUtf8();
      }

      @Override
      public boolean nameLookupPossibleInAdvance()
      {
        return false;
      }

      @Nullable
      @Override
      public IdLookup idLookup()
      {
        return null;
      }

      @Nullable
      @Override
      public Object getObject()
      {
        return current.get().getObject();
      }

      @Override
      public Class<?> classOfObject()
      {
        return current.get().classOfObject();
      }

      @Override
      public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
      {
        inspector.visit("current", current.get());
      }
    }

    private static class DelegatingValueMatcher implements ValueMatcher
    {
      private final DelegatingColumnSelectorFactory.Current<ValueMatcher> current;

      private DelegatingValueMatcher(final DelegatingColumnSelectorFactory.Current<ValueMatcher> current)
      {
        this.current = current;
      }

      @Override
      public boolean matches(final boolean includeUnknown)
      {
        return current.get().matches(includeUnknown);
      }

      @Override
      public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
      {
        inspector.visit("current", current.get());
      }
    }

    private class DelegatingColumnValueSelector implements ColumnValueSelector<Object>
    {
      private final Current<ColumnValueSelector<?>> current;

      private DelegatingColumnValueSelector(final Supplier<ColumnValueSelector<?>> maker)
      {
        this.current = new Current<>(maker);
      }

      @Override
      public double getDouble()
      {
        return current.get().getDouble();
      }

      @Override
      public float getFloat()
      {
        return current.get().getFloat();
      }

      @Override
      public long getLong()
      {
        return current.get().getLong();
      }

      @Override
      public boolean isNull()
      {
        return current.get().isNull();
      }

      @Nullable
      @Override
      public Object getObject()
      {
        return current.get().getObject();
      }

      @Override
      public Class<Object> classOfObject()
      {
        return Object.class;
      }

      @Override
      public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
      {
        inspector.visit("current", current.get());
      }
    }
  }
}
