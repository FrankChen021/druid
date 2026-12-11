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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.BitmapResultFactory;
import org.apache.druid.query.DefaultBitmapResultFactory;
import org.apache.druid.query.Order;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.ColumnIndexSelector;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.FilterBundle;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.filter.vector.VectorValueMatcher;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.NumericColumn;
import org.apache.druid.segment.data.Offset;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.historical.HistoricalCursor;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.vector.BitmapVectorOffset;
import org.apache.druid.segment.vector.DescendingBitmapVectorOffset;
import org.apache.druid.segment.vector.DescendingNoFilterVectorOffset;
import org.apache.druid.segment.vector.FilteredVectorOffset;
import org.apache.druid.segment.vector.NoFilterVectorOffset;
import org.apache.druid.segment.vector.QueryableIndexVectorColumnSelectorFactory;
import org.apache.druid.segment.vector.ReverseVectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorOffset;
import org.apache.druid.utils.CloseableUtils;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntSupplier;

public class QueryableIndexCursorHolder implements CursorHolder
{
  private static final Logger log = new Logger(QueryableIndexCursorHolder.class);
  private final QueryableIndex index;
  private final Interval interval;
  private final VirtualColumns virtualColumns;

  @Nullable
  private final List<AggregatorFactory> aggregatorFactories;
  @Nullable
  private final Filter filter;
  @Nullable
  private final QueryMetrics<? extends Query<?>> metrics;
  private final List<OrderBy> ordering;
  private final QueryContext queryContext;
  private final int vectorSize;
  private final Supplier<CursorResources> resourcesSupplier;
  private final AtomicBoolean resourcesComputed = new AtomicBoolean(false);

  public QueryableIndexCursorHolder(
      QueryableIndex index,
      CursorBuildSpec cursorBuildSpec,
      TimeBoundaryInspector timeBoundaryInspector
  )
  {
    this(index, cursorBuildSpec, timeBoundaryInspector, null);
  }

  /**
   * Variant that overrides the ordering this holder reports and reasons about, instead of taking it from
   * {@code index.getOrdering()}. Used by the clustered single-group cursor path: the group sub-index is physically
   * sorted by the segment ordering with the clustering prefix dropped (e.g. {@code [__time]}), but at the cursor
   * level the clustering columns are injected back as constants, so the cursor actually yields rows in the full
   * segment ordering. Reporting that full ordering keeps a clustered segment's advertised ordering independent of how
   * many groups survive filter pruning.
   */
  public QueryableIndexCursorHolder(
      QueryableIndex index,
      CursorBuildSpec cursorBuildSpec,
      TimeBoundaryInspector timeBoundaryInspector,
      @Nullable List<OrderBy> orderingOverride
  )
  {
    this.index = index;
    this.interval = cursorBuildSpec.getInterval();
    this.virtualColumns = cursorBuildSpec.getVirtualColumns();
    this.aggregatorFactories = cursorBuildSpec.getAggregators();
    this.filter = cursorBuildSpec.getFilter();

    final List<OrderBy> indexOrdering = Cursors.trimOrdering(
        orderingOverride != null ? orderingOverride : index.getOrdering(),
        virtualColumns
    );
    if (Cursors.preferDescendingTimeOrdering(cursorBuildSpec)
        && Cursors.getTimeOrdering(indexOrdering) == Order.ASCENDING) {
      this.ordering = Cursors.descendingTimeOrder();
    } else {
      this.ordering = indexOrdering;
    }

    this.queryContext = cursorBuildSpec.getQueryContext();
    this.vectorSize = cursorBuildSpec.getQueryContext().getVectorSize();
    this.metrics = cursorBuildSpec.getQueryMetrics();
    this.resourcesSupplier = Suppliers.memoize(
        () -> {
          final CursorResources resources = new CursorResources(
              index,
              timeBoundaryInspector,
              virtualColumns,
              Cursors.getTimeOrdering(ordering),
              interval,
              filter,
              cursorBuildSpec.getQueryContext().getOrDefault(QueryContextParameters.CURSOR_AUTO_ARRANGE_FILTERS),
              metrics
          );
          resourcesComputed.set(true);
          return resources;
        }
    );
  }

  @Override
  public boolean canVectorize()
  {
    if (!canVectorizeVirtualColumnsAndAggregators(virtualColumns, aggregatorFactories, queryContext, index)) {
      return false;
    }

    final CursorResources resources = resourcesSupplier.get();
    final FilterBundle filterBundle = resources.filterBundle;
    if (filterBundle != null) {
      if (!filterBundle.canVectorizeMatcher()) {
        return false;
      }
    }

    // Descending time order is handled by iterating the underlying offset back-to-front and reversing the decoded
    // vectors via ReverseVectorColumnSelectorFactory; see asVectorCursor.
    return true;
  }

  /**
   * Whether a cursor's virtual columns and aggregators can be vectorized, given capabilities of the physical columns
   * from {@code inspector}.
   */
  static boolean canVectorizeVirtualColumnsAndAggregators(
      VirtualColumns virtualColumns,
      @Nullable List<AggregatorFactory> aggregatorFactories,
      QueryContext queryContext,
      ColumnInspector inspector
  )
  {
    final ColumnInspector wrappedInspector = virtualColumns.wrapInspector(inspector);
    if (!virtualColumns.isEmpty()) {
      if (!queryContext.getVectorizeVirtualColumns().shouldVectorize(virtualColumns.canVectorize(wrappedInspector))) {
        return false;
      }
    }
    if (aggregatorFactories != null) {
      for (AggregatorFactory factory : aggregatorFactories) {
        if (!factory.canVectorize(wrappedInspector)) {
          return false;
        }
      }
    }
    return true;
  }

  @Override
  public Cursor asCursor()
  {
    if (metrics != null) {
      metrics.vectorized(false);
    }

    final CursorResources resources = resourcesSupplier.get();
    final FilterBundle filterBundle = resources.filterBundle;
    final int numRows = resources.numRows;
    final long minDataTimestamp = resources.timeBoundaryInspector.getMinTime().getMillis();
    final long maxDataTimestamp = resources.timeBoundaryInspector.getMaxTime().getMillis();
    final ColumnCache columnCache = resources.columnCache;
    final Order timeOrder = resources.timeOrder;

    // if filterBundle is null, the filter itself is also null. otherwise check to see if the filter
    // can use an index
    final ImmutableBitmap filterBitmap =
        filterBundle == null || filterBundle.getIndex() == null ? null : filterBundle.getIndex().getBitmap();
    final boolean descending = timeOrder == Order.DESCENDING;
    final Offset offset;

    if (timeOrder == Order.NONE) {
      // Time filter is moved into filterBundle in the non-time-ordered case.
      if (filterBitmap == null) {
        offset = new SimpleAscendingOffset(numRows);
      } else {
        offset = BitmapOffset.of(filterBitmap, false, numRows);
      }
    } else if (filterBitmap != null
               && filterBitmap.size() <= maxBitmapSizeForTimestampChecks(numRows)
               && !resources.hasIntervalOffsets()) {
      // The filter matches so few rows that reading the timestamp of each of them is cheaper than searching the time
      // column for the rows at the start and end of the interval, unless that search was already done to plan the
      // filter.
      final BitmapOffset baseOffset = BitmapOffset.of(filterBitmap, descending, numRows);
      final long timeStart = Math.max(interval.getStartMillis(), minDataTimestamp);
      final long timeEnd = interval.getEndMillis();

      if (descending) {
        for (; baseOffset.withinBounds(); baseOffset.increment()) {
          if (resources.getTimestampsColumn().getLongSingleValueRow(baseOffset.getOffset()) < timeEnd) {
            break;
          }
        }
        offset = new DescendingTimestampCheckingOffset(
            baseOffset,
            resources.getTimestampsColumn(),
            timeStart,
            minDataTimestamp >= timeStart
        );
      } else {
        for (; baseOffset.withinBounds(); baseOffset.increment()) {
          if (resources.getTimestampsColumn().getLongSingleValueRow(baseOffset.getOffset()) >= timeStart) {
            break;
          }
        }
        offset = new AscendingTimestampCheckingOffset(
            baseOffset,
            resources.getTimestampsColumn(),
            timeEnd,
            maxDataTimestamp < timeEnd
        );
      }
    } else {
      // Rows are ordered by time, so the rows of the interval are a contiguous range of offsets. Find the range once,
      // then iterate it without reading the time column again.
      final int startOffset = resources.getIntervalStartOffset();
      final int endOffset = resources.getIntervalEndOffset();

      if (filterBitmap == null) {
        offset = descending
                 ? new SimpleDescendingOffset(startOffset, endOffset)
                 : new SimpleAscendingOffset(startOffset, endOffset);
      } else {
        offset = BitmapOffset.of(filterBitmap, descending, numRows, startOffset, endOffset);
      }
    }

    final Offset baseCursorOffset = offset.clone();
    final ColumnSelectorFactory columnSelectorFactory = makeColumnSelectorFactoryForOffset(
        columnCache,
        baseCursorOffset
    );
    // filterBundle will only be null if the filter itself is null, otherwise check to see if the filter
    // needs to use a value matcher
    if (filterBundle != null && filterBundle.getMatcherBundle() != null) {
      final ValueMatcher matcher = filterBundle.getMatcherBundle()
                                               .valueMatcher(
                                                   columnSelectorFactory,
                                                   baseCursorOffset,
                                                   timeOrder == Order.DESCENDING
                                               );
      final FilteredOffset filteredOffset = new FilteredOffset(baseCursorOffset, matcher);
      return new QueryableIndexCursor(filteredOffset, columnSelectorFactory);
    } else {
      return new QueryableIndexCursor(baseCursorOffset, columnSelectorFactory);
    }
  }

  /**
   * Compute filter to use for cursor creation. For non-time-ordered segments, this includes the query interval
   * as a filter.
   */
  @Nullable
  @Override
  public VectorCursor asVectorCursor()
  {
    final CursorResources resources = resourcesSupplier.get();
    final FilterBundle filterBundle = resources.filterBundle;
    final ColumnCache columnCache = resources.columnCache;
    final Order timeOrder = resources.timeOrder;

    // sanity check
    if (!canVectorize()) {
      close();
      throw new IllegalStateException("canVectorize()");
    }
    if (metrics != null) {
      metrics.vectorized(true);
    }

    // startOffset, endOffset must match the "interval" if timeOrdered. Otherwise, the "interval" filtering is embedded
    // within the filterBundle.
    final int startOffset;
    final int endOffset;

    if (timeOrder != Order.NONE) {
      startOffset = resources.getIntervalStartOffset();
      endOffset = resources.getIntervalEndOffset();
    } else {
      startOffset = 0;
      endOffset = index.getNumRows();
    }

    // For descending time order, the offset iterates the [startOffset, endOffset) range back-to-front (one batch at a
    // time, ascending within each batch), and the column selector factory returned to the caller is wrapped in a
    // ReverseVectorColumnSelectorFactory that flips each batch's decoded values. This keeps the low-level column
    // readers seeing only ascending offsets.
    final boolean descending = timeOrder == Order.DESCENDING;

    // filterBundle will only be null if the filter itself is null, otherwise check to see if the filter can use
    // an index
    final VectorOffset baseOffset;
    if (filterBundle == null || filterBundle.getIndex() == null) {
      baseOffset =
          descending
          ? new DescendingNoFilterVectorOffset(vectorSize, startOffset, endOffset)
          : new NoFilterVectorOffset(vectorSize, startOffset, endOffset);
    } else {
      final ImmutableBitmap bitmap = filterBundle.getIndex().getBitmap();
      baseOffset =
          descending
          ? new DescendingBitmapVectorOffset(vectorSize, bitmap, startOffset, endOffset)
          : new BitmapVectorOffset(vectorSize, bitmap, startOffset, endOffset);
    }

    // baseColumnSelectorFactory using baseOffset is the column selector for filtering. Filtering is order-independent,
    // so it always reads ascending (unreversed) offsets.
    final VectorColumnSelectorFactory baseColumnSelectorFactory = makeVectorColumnSelectorFactoryForOffset(
        columnCache,
        baseOffset
    );

    final VectorOffset cursorOffset;
    final VectorColumnSelectorFactory cursorColumnSelectorFactory;

    // filterBundle will only be null if the filter itself is null, otherwise check to see if the filter needs to use
    // a value matcher
    if (filterBundle != null && filterBundle.getMatcherBundle() != null) {
      final VectorValueMatcher vectorValueMatcher = filterBundle.getMatcherBundle()
                                                                .vectorMatcher(baseColumnSelectorFactory, baseOffset);
      cursorOffset = FilteredVectorOffset.create(
          baseOffset,
          vectorValueMatcher
      );

      // Now create the column selector that will be returned to the caller.
      cursorColumnSelectorFactory = makeVectorColumnSelectorFactoryForOffset(
          columnCache,
          cursorOffset
      );
    } else {
      cursorOffset = baseOffset;
      cursorColumnSelectorFactory = baseColumnSelectorFactory;
    }

    return new QueryableIndexVectorCursor(
        descending
        ? new ReverseVectorColumnSelectorFactory(cursorColumnSelectorFactory)
        : cursorColumnSelectorFactory,
        cursorOffset,
        vectorSize
    );
  }

  @Override
  public List<OrderBy> getOrdering()
  {
    return ordering;
  }

  @Override
  public void close()
  {
    if (resourcesComputed.get()) {
      CloseableUtils.closeAndWrapExceptions(resourcesSupplier.get());
    }
  }


  protected ColumnSelectorFactory makeColumnSelectorFactoryForOffset(
      ColumnCache columnCache,
      Offset baseOffset
  )
  {
    return new QueryableIndexColumnSelectorFactory(
        virtualColumns,
        Cursors.getTimeOrdering(ordering),
        baseOffset.getBaseReadableOffset(),
        columnCache
    );
  }

  protected VectorColumnSelectorFactory makeVectorColumnSelectorFactoryForOffset(
      ColumnCache columnCache,
      VectorOffset baseOffset
  )
  {
    return new QueryableIndexVectorColumnSelectorFactory(
        baseOffset,
        columnCache,
        virtualColumns
    );
  }

  /**
   * Whether the filter of the builder, or any of the filters that it is made of, has an index whose
   * {@link BitmapColumnIndex#estimatedComputeCost()} is more than "cost". A filter that is made of other filters adds
   * no cost of its own.
   */
  private static boolean hasCostlyIndex(final FilterBundle.Builder filterBundleBuilder, final int cost)
  {
    final List<FilterBundle.Builder> childBuilders = filterBundleBuilder.getChildBuilders();
    if (childBuilders.isEmpty()) {
      final BitmapColumnIndex bitmapColumnIndex = filterBundleBuilder.getBitmapColumnIndex();
      return bitmapColumnIndex != null && bitmapColumnIndex.estimatedComputeCost() > cost;
    }
    for (final FilterBundle.Builder childBuilder : childBuilders) {
      if (hasCostlyIndex(childBuilder, cost)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Largest size of an index-backed filter bitmap for which the non-vectorized cursor of a time-ordered segment
   * applies the query interval by reading the timestamp of every row of the bitmap, rather than by searching the time
   * column for the offsets of the start and end of the interval. Each of the two searches reads up to about
   * log2(numRows) timestamps, scattered over the column.
   * <p>
   * Also the estimated cost of computing an index up to which {@link #makeFilterBundle} does not search the time
   * column to plan the filter, on the rough assumption that a unit of that cost is worth about one read of a
   * timestamp, so that skipping such an index would save no more than the search costs.
   */
  @VisibleForTesting
  static int maxBitmapSizeForTimestampChecks(final int numRows)
  {
    return 2 * (Integer.SIZE - Integer.numberOfLeadingZeros(numRows));
  }

  /**
   * Search the time column using binary search. The number of timestamps read is logarithmic in the size of the
   * searched range, however many rows share a timestamp.
   *
   * @param timeColumn the column
   * @param timestamp  the timestamp to search for
   * @param startIndex first index to search, inclusive
   * @param endIndex   last index to search, exclusive
   * @return first index that has a timestamp equal to, or greater, than "timestamp"
   */
  @VisibleForTesting
  static int timeSearch(
      final NumericColumn timeColumn,
      final long timestamp,
      final int startIndex,
      final int endIndex
  )
  {
    // Invariant: rows before minIndex have a timestamp less than "timestamp", and rows at or after maxIndex have a
    // timestamp equal to, or greater than, "timestamp".
    int minIndex = startIndex;
    int maxIndex = endIndex;

    while (minIndex < maxIndex) {
      final int currIndex = (minIndex + maxIndex) >>> 1;

      if (timeColumn.getLongSingleValueRow(currIndex) < timestamp) {
        minIndex = currIndex + 1;
      } else {
        maxIndex = currIndex;
      }
    }

    return minIndex;
  }

  private static class QueryableIndexVectorCursor implements VectorCursor
  {
    private final int vectorSize;
    private final VectorOffset offset;
    private final VectorColumnSelectorFactory columnSelectorFactory;

    public QueryableIndexVectorCursor(
        final VectorColumnSelectorFactory vectorColumnSelectorFactory,
        final VectorOffset offset,
        final int vectorSize
    )
    {
      this.columnSelectorFactory = vectorColumnSelectorFactory;
      this.vectorSize = vectorSize;
      this.offset = offset;
    }

    @Override
    public int getMaxVectorSize()
    {
      return vectorSize;
    }

    @Override
    public int getCurrentVectorSize()
    {
      return offset.getCurrentVectorSize();
    }

    @Override
    public VectorColumnSelectorFactory getColumnSelectorFactory()
    {
      return columnSelectorFactory;
    }

    @Override
    public void advance()
    {
      offset.advance();
      BaseQuery.checkInterrupted();
    }

    @Override
    public boolean isDone()
    {
      return offset.isDone();
    }

    @Override
    public void reset()
    {
      offset.reset();
    }
  }

  private static class QueryableIndexCursor implements HistoricalCursor
  {
    private final Offset cursorOffset;
    private final ColumnSelectorFactory columnSelectorFactory;

    QueryableIndexCursor(Offset cursorOffset, ColumnSelectorFactory columnSelectorFactory)
    {
      this.cursorOffset = cursorOffset;
      this.columnSelectorFactory = columnSelectorFactory;
    }

    @Override
    public Offset getOffset()
    {
      return cursorOffset;
    }

    @Override
    public ColumnSelectorFactory getColumnSelectorFactory()
    {
      return columnSelectorFactory;
    }

    @Override
    public void advance()
    {
      cursorOffset.increment();
      // Must call BaseQuery.checkInterrupted() after cursorOffset.increment(), not before, because
      // FilteredOffset.increment() is a potentially long, not an "instant" operation (unlike to all other subclasses
      // of Offset) and it returns early on interruption, leaving itself in an illegal state.  We should not let
      // aggregators, etc. access this illegal state and throw a QueryInterruptedException by calling
      // BaseQuery.checkInterrupted().
      BaseQuery.checkInterrupted();
    }

    @Override
    public void advanceUninterruptibly()
    {
      cursorOffset.increment();
    }

    @Override
    public boolean isDone()
    {
      return !cursorOffset.withinBounds();
    }

    @Override
    public boolean isDoneOrInterrupted()
    {
      return isDone() || Thread.currentThread().isInterrupted();
    }

    @Override
    public void reset()
    {
      cursorOffset.reset();
    }
  }

  public abstract static class TimestampCheckingOffset extends Offset
  {
    final Offset baseOffset;
    final NumericColumn timestamps;
    final long timeLimit;
    final boolean allWithinThreshold;

    TimestampCheckingOffset(
        Offset baseOffset,
        NumericColumn timestamps,
        long timeLimit,
        boolean allWithinThreshold
    )
    {
      this.baseOffset = baseOffset;
      this.timestamps = timestamps;
      this.timeLimit = timeLimit;
      // checks if all the values are within the Threshold specified, skips timestamp lookups and checks if all values are within threshold.
      this.allWithinThreshold = allWithinThreshold;
    }

    @Override
    public int getOffset()
    {
      return baseOffset.getOffset();
    }

    @Override
    public boolean withinBounds()
    {
      if (!baseOffset.withinBounds()) {
        return false;
      }
      if (allWithinThreshold) {
        return true;
      }
      return timeInRange(timestamps.getLongSingleValueRow(baseOffset.getOffset()));
    }

    @Override
    public void reset()
    {
      baseOffset.reset();
    }

    @Override
    public ReadableOffset getBaseReadableOffset()
    {
      return baseOffset.getBaseReadableOffset();
    }

    protected abstract boolean timeInRange(long current);

    @Override
    public void increment()
    {
      baseOffset.increment();
    }

    @SuppressWarnings("MethodDoesntCallSuperMethod")
    @Override
    public Offset clone()
    {
      throw new IllegalStateException("clone");
    }

    @Override
    public void inspectRuntimeShape(RuntimeShapeInspector inspector)
    {
      inspector.visit("baseOffset", baseOffset);
      inspector.visit("timestamps", timestamps);
      inspector.visit("allWithinThreshold", allWithinThreshold);
    }
  }

  public static class AscendingTimestampCheckingOffset extends TimestampCheckingOffset
  {
    AscendingTimestampCheckingOffset(
        Offset baseOffset,
        NumericColumn timestamps,
        long timeLimit,
        boolean allWithinThreshold
    )
    {
      super(baseOffset, timestamps, timeLimit, allWithinThreshold);
    }

    @Override
    protected final boolean timeInRange(long current)
    {
      return current < timeLimit;
    }

    @Override
    public String toString()
    {
      return (baseOffset.withinBounds() ? timestamps.getLongSingleValueRow(baseOffset.getOffset()) : "OOB") +
             "<" + timeLimit + "::" + baseOffset;
    }

    @SuppressWarnings("MethodDoesntCallSuperMethod")
    @Override
    public Offset clone()
    {
      return new AscendingTimestampCheckingOffset(baseOffset.clone(), timestamps, timeLimit, allWithinThreshold);
    }
  }

  public static class DescendingTimestampCheckingOffset extends TimestampCheckingOffset
  {
    DescendingTimestampCheckingOffset(
        Offset baseOffset,
        NumericColumn timestamps,
        long timeLimit,
        boolean allWithinThreshold
    )
    {
      super(baseOffset, timestamps, timeLimit, allWithinThreshold);
    }

    @Override
    protected final boolean timeInRange(long current)
    {
      return current >= timeLimit;
    }

    @Override
    public String toString()
    {
      return timeLimit + ">=" +
             (baseOffset.withinBounds() ? timestamps.getLongSingleValueRow(baseOffset.getOffset()) : "OOB") +
             "::" + baseOffset;
    }

    @SuppressWarnings("MethodDoesntCallSuperMethod")
    @Override
    public Offset clone()
    {
      return new DescendingTimestampCheckingOffset(baseOffset.clone(), timestamps, timeLimit, allWithinThreshold);
    }
  }

  private static final class CursorResources implements Closeable
  {
    private final Closer closer;
    private final TimeBoundaryInspector timeBoundaryInspector;
    private final int numRows;
    @Nullable
    private final FilterBundle filterBundle;
    private final Order timeOrder;
    private final Interval interval;
    private final ColumnCache columnCache;
    @MonotonicNonNull
    private NumericColumn timestamps;
    // Offsets of the rows of the query interval, for a time-ordered segment. Both are computed by
    // computeIntervalOffsets() when first needed, and are -1 until then. Not thread-safe, like the rest of this class.
    private int intervalStartOffset = -1;
    private int intervalEndOffset = -1;

    private CursorResources(
        QueryableIndex index,
        TimeBoundaryInspector timeBoundaryInspector,
        VirtualColumns virtualColumns,
        Order timeOrder,
        Interval interval,
        @Nullable Filter filter,
        boolean cursorAutoArrangeFilters,
        @Nullable QueryMetrics<? extends Query<?>> metrics
    )
    {
      this.closer = Closer.create();
      this.columnCache = new ColumnCache(index, virtualColumns, closer);
      this.timeBoundaryInspector = timeBoundaryInspector;
      this.timeOrder = timeOrder;
      this.interval = interval;
      try {
        this.numRows = index.getNumRows();
        final Filter filterWithInterval = computeFilterWithIntervalIfNeeded(
            timeBoundaryInspector,
            timeOrder,
            interval,
            filter
        );
        this.filterBundle = makeFilterBundle(
            filterWithInterval,
            cursorAutoArrangeFilters,
            columnCache,
            numRows,
            filterWithInterval == null || timeOrder == Order.NONE
            ? null
            : () -> computeFilterApplyRowCount(filterWithInterval),
            metrics
        );
      }
      catch (Throwable t) {
        throw CloseableUtils.closeAndWrapInCatch(t, closer);
      }
    }

    public NumericColumn getTimestampsColumn()
    {
      if (timestamps == null) {
        final ColumnHolder columnHolder = columnCache.getColumnHolder(ColumnHolder.TIME_COLUMN_NAME);
        if (columnHolder != null) {
          timestamps = (NumericColumn) columnHolder.getColumn();
        }
      }
      return timestamps;
    }

    /**
     * For a time-ordered segment, returns the offset of the first row whose timestamp is at or after the start of the
     * query interval.
     */
    public int getIntervalStartOffset()
    {
      computeIntervalOffsets();
      return intervalStartOffset;
    }

    /**
     * For a time-ordered segment, returns the offset of the first row, at or after {@link #getIntervalStartOffset()},
     * whose timestamp is at or after the end of the query interval; or the number of rows of the segment if there is
     * no such row.
     */
    public int getIntervalEndOffset()
    {
      computeIntervalOffsets();
      return intervalEndOffset;
    }

    /**
     * Whether the offsets of the rows of the query interval were computed already.
     */
    public boolean hasIntervalOffsets()
    {
      // The end offset is the one that is set last.
      return intervalEndOffset >= 0;
    }

    /**
     * Searches the time column for the offsets of the rows of the query interval, unless that was done already. The
     * time column is not read for a bound of the interval that is outside the time range of the segment.
     */
    private void computeIntervalOffsets()
    {
      if (hasIntervalOffsets()) {
        return;
      }

      final int startOffset;
      final int endOffset;

      if (interval.getStartMillis() > timeBoundaryInspector.getMinTime().getMillis()) {
        startOffset = timeSearch(getTimestampsColumn(), interval.getStartMillis(), 0, numRows);
      } else {
        startOffset = 0;
      }

      if (interval.getEndMillis() <= timeBoundaryInspector.getMaxTime().getMillis()) {
        endOffset = timeSearch(getTimestampsColumn(), interval.getEndMillis(), startOffset, numRows);
      } else {
        endOffset = numRows;
      }

      intervalStartOffset = startOffset;
      intervalEndOffset = endOffset;
    }

    /**
     * For a time-ordered segment, returns the number of rows that the filter of the cursor is to be planned for; see
     * {@link #makeFilterBundle}. This is the number of rows of the query interval, which are the only rows that the
     * cursor reads.
     * <p>
     * The number of rows of the segment is returned instead if the filter has a part whose matcher cannot be
     * vectorized, which keeps {@link QueryableIndexCursorHolder#canVectorize()} from changing its answer: a filter
     * whose indexes are all computed needs no matcher, so it does not prevent vectorization, however its matchers are
     * implemented.
     */
    private int computeFilterApplyRowCount(final Filter filterWithInterval)
    {
      if (filterWithInterval.canVectorizeMatcher(columnCache)) {
        return getIntervalEndOffset() - getIntervalStartOffset();
      } else {
        return numRows;
      }
    }

    @Override
    public void close() throws IOException
    {
      closer.close();
    }
  }

  /**
   * Create a {@link FilterBundle} for a cursor hold instance.
   * <p>
   * The provided filter must include the query-level interface if needed. To compute this properly, use
   * {@link #computeFilterWithIntervalIfNeeded}.
   * <p>
   * "filterApplyRowCount" supplies the number of rows that the filter is to be planned for, when that can be fewer
   * than the rows of the segment: for a time-ordered segment, it is the number of rows of the query interval, since
   * the cursor reads no other rows. It is null otherwise. That number is passed to {@link FilterBundle.Builder#build}
   * as "applyRowCount", so that a filter can skip computing an index that costs more than matching the rows of the
   * interval one by one, such as an index that is computed by scanning the dictionary of a column that has more
   * values than the interval has rows. The supplier searches the time column, so it is only called if
   * {@link #hasCostlyIndex} finds an index that could be worth skipping.
   */
  @Nullable
  private static FilterBundle makeFilterBundle(
      @Nullable final Filter filter,
      boolean cursorAutoArrangeFilters,
      final ColumnIndexSelector bitmapIndexSelector,
      final int numRows,
      @Nullable final IntSupplier filterApplyRowCount,
      @Nullable final QueryMetrics<?> metrics
  )
  {
    final BitmapFactory bitmapFactory = bitmapIndexSelector.getBitmapFactory();
    final BitmapResultFactory<?> bitmapResultFactory;
    if (metrics != null) {
      bitmapResultFactory = metrics.makeBitmapResultFactory(bitmapFactory);
      metrics.reportSegmentRows(numRows);
    } else {
      bitmapResultFactory = new DefaultBitmapResultFactory(bitmapFactory);
    }
    if (filter == null) {
      return null;
    }
    final long bitmapConstructionStartNs = System.nanoTime();
    final FilterBundle.Builder filterBundleBuilder = new FilterBundle.Builder(
        filter,
        bitmapIndexSelector,
        cursorAutoArrangeFilters
    );
    final int applyRowCount;
    if (filterApplyRowCount != null
        && hasCostlyIndex(filterBundleBuilder, maxBitmapSizeForTimestampChecks(numRows))) {
      applyRowCount = filterApplyRowCount.getAsInt();
    } else {
      applyRowCount = numRows;
    }
    final FilterBundle filterBundle = filterBundleBuilder.build(
        bitmapResultFactory,
        applyRowCount,
        numRows,
        false
    );
    if (metrics != null) {
      final long buildTime = System.nanoTime() - bitmapConstructionStartNs;
      metrics.reportBitmapConstructionTime(buildTime);
      final FilterBundle.BundleInfo info = filterBundle.getInfo();
      metrics.filterBundle(info);
      log.debug("Filter partitioning (%sms):%s", TimeUnit.NANOSECONDS.toMillis(buildTime), info);
      if (filterBundle.getIndex() != null) {
        metrics.reportPreFilteredRows(filterBundle.getIndex().getBitmap().size());
      } else {
        metrics.reportPreFilteredRows(0);
      }
    } else if (log.isDebugEnabled()) {
      final FilterBundle.BundleInfo info = filterBundle.getInfo();
      final long buildTime = System.nanoTime() - bitmapConstructionStartNs;
      log.debug("Filter partitioning (%sms):%s", TimeUnit.NANOSECONDS.toMillis(buildTime), info);
    }
    return filterBundle;
  }

  /**
   * Returns the query-level {@link Filter} plus, if needed, a {@link RangeFilter} for
   * {@link ColumnHolder#TIME_COLUMN_NAME}. The time filter is added if time order is {@link Order#NONE} and
   * the provided {@link Interval} is not contained entirely within [minDataTimestamp, maxDataTimestamp].
   */
  @Nullable
  private static Filter computeFilterWithIntervalIfNeeded(
      final TimeBoundaryInspector timeBoundaryInspector,
      final Order timeOrder,
      final Interval interval,
      @Nullable final Filter filter
  )
  {
    if (timeOrder == Order.NONE
        && (timeBoundaryInspector.getMinTime().getMillis() < interval.getStartMillis()
            || timeBoundaryInspector.getMaxTime().getMillis() >= interval.getEndMillis())) {
      final RangeFilter timeFilter = new RangeFilter(
          ColumnHolder.TIME_COLUMN_NAME,
          ColumnType.LONG,
          timeBoundaryInspector.getMinTime().getMillis() < interval.getStartMillis() ? interval.getStartMillis() : null,
          timeBoundaryInspector.getMaxTime().getMillis() >= interval.getEndMillis() ? interval.getEndMillis() : null,
          false,
          true,
          null
      );

      if (filter == null) {
        return timeFilter;
      } else {
        return new AndFilter(ImmutableList.of(filter, timeFilter));
      }
    } else {
      return filter;
    }
  }
}
