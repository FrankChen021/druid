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

package org.apache.druid.query.groupby.epinephelinae;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import org.apache.druid.collections.CombiningIterator;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.common.guava.GuavaUtils;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.AbstractPrioritizedCallable;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.orderby.DefaultLimitSpec;
import org.apache.druid.segment.ColumnSelectorFactory;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Grouper based around a set of underlying {@link SpillingGrouper} instances. Thread-safe.
 * <p>
 * The passed-in buffer is cut up into concurrencyHint slices, and each slice is passed to a different underlying
 * grouper. Access to each slice is separately locked. As long as the result set fits in memory, keys are
 * partitioned between buffers based on their hash, and multiple threads can write into the same buffer. When
 * it becomes clear that the result set does not fit in memory, the table switches to a mode where each thread
 * gets its own buffer and its own spill files on disk.
 * <p>
 * {@link #aggregate(Object, int)} takes the lock of an underlying grouper once per row. Callers that aggregate many
 * rows should prefer {@link #createBatch}, which takes it once per underlying grouper per batch of rows. A batch
 * aggregates the rows of one underlying grouper after the other, so rows with different keys are not necessarily
 * aggregated in the order they were added in. Rows with the same key are.
 */
public class ConcurrentGrouper<KeyType> implements Grouper<KeyType>
{
  /**
   * Initial number of rows that a {@link Batch} can hold. Small, so that callers with few rows allocate little.
   */
  private static final int BATCH_INITIAL_CAPACITY = 16;

  /**
   * Number of rows per underlying grouper that a {@link Batch} holds before it aggregates them.
   */
  private static final int BATCH_ROWS_PER_GROUPER = 256;

  /**
   * Upper limit for the number of rows that a {@link Batch} holds before it aggregates them.
   */
  private static final int BATCH_MAX_CAPACITY = 4096;

  /**
   * Number of times in a row that a {@link Batch} checks the locks of all underlying groupers it still has rows for,
   * without getting any, before it waits for a lock.
   */
  private static final int BATCH_MAX_FAILED_PASSES = 64;

  private final List<SpillingGrouper<KeyType>> groupers;
  /**
   * Locks for {@link #groupers}, by position. An underlying grouper must only be used while holding its lock, except
   * when {@link #mergeThreadLocal} is set, or from methods that must not be called concurrently with aggregation.
   */
  private final List<ReentrantLock> grouperLocks;
  /**
   * Position in {@link #groupers} of the grouper that the current thread uses for thread-local grouping.
   */
  private final ThreadLocal<Integer> threadLocalGrouperNumber;
  /**
   * Preserves each worker's grouper assignment across tasks, without keeping query state on idle pooled workers.
   */
  private final ConcurrentMap<Thread, Integer> threadGrouperNumbers = new ConcurrentHashMap<>();
  private final AtomicInteger threadNumber = new AtomicInteger();
  private volatile boolean spilling = false;
  private volatile boolean closed = false;

  private final Supplier<ByteBuffer> bufferSupplier;
  private final ColumnSelectorFactory columnSelectorFactory;
  private final AggregatorFactory[] aggregatorFactories;
  private final int bufferGrouperMaxSize;
  private final float bufferGrouperMaxLoadFactor;
  private final int bufferGrouperInitialBuckets;
  private final LimitedTemporaryStorage temporaryStorage;
  private final ObjectMapper spillMapper;
  private final int concurrencyHint;
  private final KeySerdeFactory<KeyType> keySerdeFactory;
  private final DefaultLimitSpec limitSpec;
  private final boolean sortHasNonGroupingFields;
  private final Comparator<Grouper.Entry<KeyType>> keyObjComparator;
  private final ListeningExecutorService executor;
  private final int priority;
  private final boolean hasQueryTimeout;
  private final long queryTimeoutAt;
  private final long maxDictionarySizeForCombiner;
  @Nullable
  private final ParallelCombiner<KeyType> parallelCombiner;
  private final boolean mergeThreadLocal;
  private final long minSpillFileSize;
  private final GroupByStatsProvider.PerQueryStats perQueryStats;

  private volatile boolean initialized = false;

  public ConcurrentGrouper(
      final GroupByQueryConfig groupByQueryConfig,
      final Supplier<ByteBuffer> bufferSupplier,
      @Nullable final ReferenceCountingResourceHolder<ByteBuffer> combineBufferHolder,
      final KeySerdeFactory<KeyType> keySerdeFactory,
      final KeySerdeFactory<KeyType> combineKeySerdeFactory,
      final ColumnSelectorFactory columnSelectorFactory,
      final AggregatorFactory[] aggregatorFactories,
      final LimitedTemporaryStorage temporaryStorage,
      final ObjectMapper spillMapper,
      final int concurrencyHint,
      final DefaultLimitSpec limitSpec,
      final boolean sortHasNonGroupingFields,
      final ListeningExecutorService executor,
      final int priority,
      final boolean hasQueryTimeout,
      final long queryTimeoutAt,
      final GroupByStatsProvider.PerQueryStats perQueryStats
  )
  {
    this(
        bufferSupplier,
        combineBufferHolder,
        keySerdeFactory,
        combineKeySerdeFactory,
        columnSelectorFactory,
        aggregatorFactories,
        groupByQueryConfig.getBufferGrouperMaxSize(),
        groupByQueryConfig.getBufferGrouperMaxLoadFactor(),
        groupByQueryConfig.getBufferGrouperInitialBuckets(),
        temporaryStorage,
        spillMapper,
        concurrencyHint,
        limitSpec,
        sortHasNonGroupingFields,
        executor,
        priority,
        hasQueryTimeout,
        queryTimeoutAt,
        groupByQueryConfig.getIntermediateCombineDegree(),
        groupByQueryConfig.getNumParallelCombineThreads(),
        groupByQueryConfig.isMergeThreadLocal(),
        groupByQueryConfig.getMinSpillFileSize(),
        perQueryStats
    );
  }

  ConcurrentGrouper(
      final Supplier<ByteBuffer> bufferSupplier,
      @Nullable final ReferenceCountingResourceHolder<ByteBuffer> combineBufferHolder,
      final KeySerdeFactory<KeyType> keySerdeFactory,
      final KeySerdeFactory<KeyType> combineKeySerdeFactory,
      final ColumnSelectorFactory columnSelectorFactory,
      final AggregatorFactory[] aggregatorFactories,
      final int bufferGrouperMaxSize,
      final float bufferGrouperMaxLoadFactor,
      final int bufferGrouperInitialBuckets,
      final LimitedTemporaryStorage temporaryStorage,
      final ObjectMapper spillMapper,
      final int concurrencyHint,
      final DefaultLimitSpec limitSpec,
      final boolean sortHasNonGroupingFields,
      final ListeningExecutorService executor,
      final int priority,
      final boolean hasQueryTimeout,
      final long queryTimeoutAt,
      final int intermediateCombineDegree,
      final int numParallelCombineThreads,
      final boolean mergeThreadLocal,
      final long minSpillFileSize,
      final GroupByStatsProvider.PerQueryStats perQueryStats
  )
  {
    Preconditions.checkArgument(concurrencyHint > 0, "concurrencyHint > 0");
    Preconditions.checkArgument(
        concurrencyHint >= numParallelCombineThreads,
        "numParallelCombineThreads[%s] cannot larger than concurrencyHint[%s]",
        numParallelCombineThreads,
        concurrencyHint
    );

    this.groupers = new ArrayList<>(concurrencyHint);
    this.grouperLocks = new ArrayList<>(concurrencyHint);
    this.threadLocalGrouperNumber = ThreadLocal.withInitial(this::getThreadGrouperNumber);

    this.bufferSupplier = bufferSupplier;
    this.columnSelectorFactory = columnSelectorFactory;
    this.aggregatorFactories = aggregatorFactories;
    this.bufferGrouperMaxSize = bufferGrouperMaxSize;
    this.bufferGrouperMaxLoadFactor = bufferGrouperMaxLoadFactor;
    this.bufferGrouperInitialBuckets = bufferGrouperInitialBuckets;
    this.temporaryStorage = temporaryStorage;
    this.spillMapper = spillMapper;
    this.concurrencyHint = concurrencyHint;
    this.keySerdeFactory = keySerdeFactory;
    this.limitSpec = limitSpec;
    this.sortHasNonGroupingFields = sortHasNonGroupingFields;
    this.keyObjComparator = keySerdeFactory.objectComparator(sortHasNonGroupingFields);
    this.executor = Preconditions.checkNotNull(executor);
    this.priority = priority;
    this.hasQueryTimeout = hasQueryTimeout;
    this.queryTimeoutAt = queryTimeoutAt;
    this.maxDictionarySizeForCombiner = combineKeySerdeFactory.getMaxDictionarySize();

    if (numParallelCombineThreads > 1) {
      this.parallelCombiner = new ParallelCombiner<>(
          Preconditions.checkNotNull(combineBufferHolder, "combineBufferHolder"),
          getCombiningFactories(aggregatorFactories),
          combineKeySerdeFactory,
          executor,
          sortHasNonGroupingFields,
          Math.min(numParallelCombineThreads, concurrencyHint),
          priority,
          queryTimeoutAt,
          intermediateCombineDegree
      );
    } else {
      this.parallelCombiner = null;
    }

    this.mergeThreadLocal = mergeThreadLocal;
    this.minSpillFileSize = minSpillFileSize;
    this.perQueryStats = perQueryStats;
  }

  @Override
  public void init()
  {
    if (!initialized) {
      synchronized (bufferSupplier) {
        if (!initialized) {
          final ByteBuffer buffer = bufferSupplier.get();
          final int sliceSize = (buffer.capacity() / concurrencyHint);

          for (int i = 0; i < concurrencyHint; i++) {
            final ByteBuffer slice = Groupers.getSlice(buffer, sliceSize, i);
            final SpillingGrouper<KeyType> grouper = new SpillingGrouper<>(
                Suppliers.ofInstance(slice),
                keySerdeFactory,
                columnSelectorFactory,
                aggregatorFactories,
                bufferGrouperMaxSize,
                bufferGrouperMaxLoadFactor,
                bufferGrouperInitialBuckets,
                temporaryStorage,
                spillMapper,
                false,
                limitSpec,
                sortHasNonGroupingFields,
                sliceSize,
                minSpillFileSize,
                perQueryStats
            );
            grouper.init();
            groupers.add(grouper);
            grouperLocks.add(new ReentrantLock());

            if (mergeThreadLocal) {
              grouper.setSpillingAllowed(true);
            }
          }

          initialized = true;
        }
      }
    }
  }

  @Override
  public boolean isInitialized()
  {
    return initialized;
  }

  @Override
  public AggregateResult aggregate(KeyType key, int keyHash)
  {
    if (!initialized) {
      throw new ISE("Grouper is not initialized");
    }

    if (closed) {
      throw new ISE("Grouper is closed");
    }

    final int tlGrouperNumber = threadLocalGrouperNumber.get();
    final SpillingGrouper<KeyType> tlGrouper = groupers.get(tlGrouperNumber);

    if (mergeThreadLocal) {
      // Always thread-local grouping: expect to get more memory use, but no thread contention.
      return tlGrouper.aggregate(key, keyHash);
    }

    if (!spilling) {
      // Use keyHash to find a grouper prior to spilling.
      // There is potential here for thread contention, but it reduces memory use.
      final int subGrouperNumber = grouperNumberForKeyHash(keyHash);
      final SpillingGrouper<KeyType> subGrouper = groupers.get(subGrouperNumber);
      final ReentrantLock subGrouperLock = grouperLocks.get(subGrouperNumber);

      subGrouperLock.lock();
      try {
        if (subGrouper.isSpillingAllowed() && subGrouper != tlGrouper) {
          // Another thread already started treating this grouper as its thread-local grouper. So, switch to ours.
          // Fall through to release the lock on subGrouper and do the aggregation with tlGrouper.
        } else {
          final AggregateResult aggregateResult = subGrouper.aggregate(key, keyHash);

          if (aggregateResult.isOk()) {
            return AggregateResult.ok();
          } else {
            // Expecting all-or-nothing behavior.
            assert aggregateResult.getCount() == 0;
            spilling = true;

            // Fall through to release the lock on subGrouper and do the aggregation with tlGrouper.
          }
        }
      }
      finally {
        subGrouperLock.unlock();
      }
    }

    // Thread-local grouping after spilling starts. No thread contention.
    final ReentrantLock tlGrouperLock = grouperLocks.get(tlGrouperNumber);
    tlGrouperLock.lock();
    try {
      assert spilling;
      tlGrouper.setSpillingAllowed(true);
      return tlGrouper.aggregate(key, keyHash);
    }
    finally {
      tlGrouperLock.unlock();
    }
  }

  /**
   * Whether aggregating through a {@link Batch} takes fewer locks than calling {@link #aggregate(Object, int)} for
   * each row. If not, there is no point in using a {@link Batch}.
   */
  public boolean isBatchAggregationUseful()
  {
    return !mergeThreadLocal && concurrencyHint > 1;
  }

  /**
   * Creates a {@link Batch} for the rows of one thread. Unlike this grouper, a batch is not thread-safe.
   *
   * @param rowSetter called with a row right before the key of that row is aggregated, and with null once no more
   *                  keys are going to be aggregated by the current call. Aggregators of this grouper read from the
   *                  row that was set last on the calling thread.
   * @param maxRows   upper limit for the number of rows that the batch holds before it aggregates them. The batch
   *                  may hold fewer. Callers use this to limit the memory that is held through the rows.
   */
  public <RowType> Batch<RowType> createBatch(final Consumer<RowType> rowSetter, final int maxRows)
  {
    Preconditions.checkArgument(maxRows > 0, "maxRows > 0");
    return new Batch<>(rowSetter, maxRows);
  }

  /**
   * Buffers rows and their keys, and aggregates them into the underlying groupers one grouper at a time, so the lock
   * of a grouper is taken once for all buffered rows that belong to it instead of once per row. When the lock of a
   * grouper is held by another thread, rows of other groupers are aggregated first.
   * <p>
   * The outcome is the same as calling {@link ConcurrentGrouper#aggregate(Object, int)} for each row, with these
   * differences: rows are aggregated when the batch is full or when {@link #flush()} is called, rather than
   * immediately. Rows with different keys may be aggregated in a different order than they were added. Rows with the
   * same key are always aggregated in the order they were added.
   * <p>
   * Not thread-safe. All calls for one batch of rows, from the first {@link #add} to {@link #flush()}, must be made
   * by the same thread.
   */
  public class Batch<RowType>
  {
    private final Consumer<RowType> rowSetter;
    private final int maxCapacity;

    private Object[] rows = new Object[0];
    private Object[] keys = new Object[0];
    private int[] keyHashes = new int[0];
    private int size = 0;

    /**
     * Positions in {@link #rows} ordered by underlying grouper, and by position within a grouper.
     */
    private int[] rowsByGrouper = new int[0];

    /**
     * Rows of underlying grouper "i" are at {@link #rowsByGrouper} positions "grouperStarts[i]" (inclusive) to
     * "grouperStarts[i + 1]" (exclusive).
     */
    @Nullable
    private int[] grouperStarts = null;

    /**
     * Scratch space of {@link #groupRowsByGrouper()}, and then the underlying groupers that still have rows to
     * aggregate.
     */
    @Nullable
    private int[] pendingGroupers = null;

    /**
     * Result of the last call to {@link SpillingGrouper#aggregate} made by {@link #aggregateRows}.
     */
    private AggregateResult lastResult = AggregateResult.ok();

    private Batch(final Consumer<RowType> rowSetter, final int maxRows)
    {
      this.rowSetter = rowSetter;
      this.maxCapacity = (int) Math.min(
          maxRows,
          Math.min(BATCH_MAX_CAPACITY, (long) concurrencyHint * BATCH_ROWS_PER_GROUPER)
      );
    }

    /**
     * Adds a row. The row and the key must not be modified until they have been aggregated.
     *
     * @param row     row to pass to the "rowSetter" of this batch when the key is aggregated
     * @param key     key object
     * @param keyHash result of {@link #hashFunction()} on the key
     *
     * @return result that is not ok if a resource limit was hit. This can be due to this row or due to any row added
     * earlier. After a result that is not ok, the batch is empty, and rows that were not aggregated are dropped.
     */
    public AggregateResult add(final RowType row, final KeyType key, final int keyHash)
    {
      if (size == rows.length) {
        if (size < maxCapacity) {
          final int newCapacity = Math.min(maxCapacity, Math.max(BATCH_INITIAL_CAPACITY, size * 2));
          rows = Arrays.copyOf(rows, newCapacity);
          keys = Arrays.copyOf(keys, newCapacity);
          keyHashes = Arrays.copyOf(keyHashes, newCapacity);
        } else {
          final AggregateResult result = flush();
          if (!result.isOk()) {
            return result;
          }
        }
      }

      rows[size] = row;
      keys[size] = key;
      keyHashes[size] = keyHash;
      size++;
      return AggregateResult.ok();
    }

    /**
     * Number of rows that were added and not aggregated yet.
     */
    public int size()
    {
      return size;
    }

    /**
     * Aggregates all rows added since the last call, and empties the batch.
     *
     * @return result that is not ok if a resource limit was hit. In that case, and when this method throws, rows
     * that were not aggregated are dropped.
     */
    public AggregateResult flush()
    {
      if (size == 0) {
        return AggregateResult.ok();
      }

      try {
        if (!initialized) {
          throw new ISE("Grouper is not initialized");
        }

        if (closed) {
          throw new ISE("Grouper is closed");
        }

        return aggregateAll();
      }
      finally {
        rowSetter.accept(null);
        Arrays.fill(rows, 0, size, null);
        Arrays.fill(keys, 0, size, null);
        size = 0;
      }
    }

    private AggregateResult aggregateAll()
    {
      final int tlGrouperNumber = threadLocalGrouperNumber.get();

      // Like aggregate, fail right away when more threads than underlying groupers aggregate.
      Preconditions.checkElementIndex(tlGrouperNumber, groupers.size());

      if (mergeThreadLocal) {
        // Always thread-local grouping. No locking, see aggregate.
        return aggregateRows(groupers.get(tlGrouperNumber), null, 0, size) == size ? AggregateResult.ok() : lastResult;
      }

      if (spilling) {
        // Thread-local grouping after spilling starts.
        return aggregateRowsThreadLocal(tlGrouperNumber, null, 0, size) == size ? AggregateResult.ok() : lastResult;
      }

      // Aggregate the rows of each underlying grouper while holding its lock. Prefer groupers that are not locked by
      // another thread. When all groupers that still have rows are locked, retry a few times, since locks are
      // usually held for a short time, and then wait for one of them.
      int numPending = groupRowsByGrouper();
      int numFailedPasses = 0;

      while (numPending > 0) {
        final boolean waitForFirst = numFailedPasses > BATCH_MAX_FAILED_PASSES;
        int numStillPending = 0;

        for (int i = 0; i < numPending; i++) {
          final int grouperNumber = pendingGroupers[i];
          final int start = grouperStarts[grouperNumber];
          final int end = grouperStarts[grouperNumber + 1];
          final int aggregated =
              aggregateRowsOfGrouper(grouperNumber, tlGrouperNumber, start, end, waitForFirst && i == 0);

          if (aggregated < 0) {
            // Locked by another thread. Try again after the other groupers.
            pendingGroupers[numStillPending++] = grouperNumber;
          } else if (aggregated < end) {
            return lastResult;
          }
        }

        if (numStillPending == numPending) {
          numFailedPasses++;
          Thread.onSpinWait();
        } else {
          numFailedPasses = 0;
        }

        numPending = numStillPending;
      }

      return AggregateResult.ok();
    }

    /**
     * Fills {@link #rowsByGrouper}, {@link #grouperStarts} and {@link #pendingGroupers}.
     *
     * @return number of underlying groupers that have rows, which are the first elements of {@link #pendingGroupers}
     */
    private int groupRowsByGrouper()
    {
      final int numGroupers = groupers.size();

      if (grouperStarts == null) {
        grouperStarts = new int[numGroupers + 1];
        pendingGroupers = new int[numGroupers];
      }

      if (rowsByGrouper.length < size) {
        rowsByGrouper = new int[rows.length];
      }

      // Counting sort by grouper number. Stable, so rows with the same key keep their order.
      Arrays.fill(grouperStarts, 0);
      for (int i = 0; i < size; i++) {
        grouperStarts[grouperNumberForKeyHash(keyHashes[i]) + 1]++;
      }

      for (int i = 0; i < numGroupers; i++) {
        grouperStarts[i + 1] += grouperStarts[i];
        // Next position in rowsByGrouper to write for grouper "i".
        pendingGroupers[i] = grouperStarts[i];
      }

      for (int i = 0; i < size; i++) {
        rowsByGrouper[pendingGroupers[grouperNumberForKeyHash(keyHashes[i])]++] = i;
      }

      int numPending = 0;
      for (int i = 0; i < numGroupers; i++) {
        if (grouperStarts[i + 1] > grouperStarts[i]) {
          pendingGroupers[numPending++] = i;
        }
      }

      return numPending;
    }

    /**
     * Aggregates the rows at {@link #rowsByGrouper} positions "start" (inclusive) to "end" (exclusive), which all
     * belong to the underlying grouper "grouperNumber". This does for these rows what
     * {@link ConcurrentGrouper#aggregate(Object, int)} does for one row.
     *
     * @param wait whether to wait for the lock of the grouper if another thread holds it
     *
     * @return "end" if all rows were aggregated, -1 if no row was aggregated because another thread holds the lock
     * of the grouper and "wait" is false, otherwise the position of the row for which a resource limit was hit, with
     * the result in {@link #lastResult}
     */
    private int aggregateRowsOfGrouper(
        final int grouperNumber,
        final int tlGrouperNumber,
        final int start,
        final int end,
        final boolean wait
    )
    {
      int position = start;

      if (!spilling) {
        final SpillingGrouper<KeyType> subGrouper = groupers.get(grouperNumber);
        final ReentrantLock subGrouperLock = grouperLocks.get(grouperNumber);

        if (wait) {
          subGrouperLock.lock();
        } else if (!subGrouperLock.tryLock()) {
          return -1;
        }

        try {
          if (subGrouper.isSpillingAllowed() && grouperNumber != tlGrouperNumber) {
            // Another thread already started treating this grouper as its thread-local grouper. So, switch to ours.
          } else {
            position = aggregateRows(subGrouper, rowsByGrouper, start, end);

            if (position < end) {
              // Expecting all-or-nothing behavior.
              assert lastResult.getCount() == 0;
              spilling = true;
            }
          }
        }
        finally {
          subGrouperLock.unlock();
        }
      }

      if (position < end) {
        // Do the rest of the aggregation with the thread-local grouper.
        position = aggregateRowsThreadLocal(tlGrouperNumber, rowsByGrouper, position, end);
      }

      return position;
    }

    /**
     * Like {@link #aggregateRows} for the thread-local grouper of the current thread, after spilling started.
     */
    private int aggregateRowsThreadLocal(
        final int tlGrouperNumber,
        @Nullable final int[] positions,
        final int start,
        final int end
    )
    {
      final SpillingGrouper<KeyType> tlGrouper = groupers.get(tlGrouperNumber);
      final ReentrantLock tlGrouperLock = grouperLocks.get(tlGrouperNumber);

      tlGrouperLock.lock();
      try {
        assert spilling;
        tlGrouper.setSpillingAllowed(true);
        return aggregateRows(tlGrouper, positions, start, end);
      }
      finally {
        tlGrouperLock.unlock();
      }
    }

    /**
     * Aggregates rows into a grouper, in order, until all are aggregated or one is not ok.
     *
     * @param positions positions in {@link #rows} of the rows to aggregate, or null to use "start" to "end" directly
     *
     * @return "end" if all rows were aggregated, otherwise the index of the row for which the result, which is then
     * in {@link #lastResult}, was not ok
     */
    @SuppressWarnings("unchecked")
    private int aggregateRows(
        final SpillingGrouper<KeyType> grouper,
        @Nullable final int[] positions,
        final int start,
        final int end
    )
    {
      for (int i = start; i < end; i++) {
        final int row = positions == null ? i : positions[i];
        rowSetter.accept((RowType) rows[row]);
        lastResult = grouper.aggregate((KeyType) keys[row], keyHashes[row]);
        if (!lastResult.isOk()) {
          return i;
        }
      }

      return end;
    }
  }

  @Override
  public void clearThreadLocalState()
  {
    threadLocalGrouperNumber.remove();
  }

  private int getThreadGrouperNumber()
  {
    final Thread thread = Thread.currentThread();
    final Integer grouperNumber = threadGrouperNumbers.get(thread);
    if (grouperNumber != null) {
      return grouperNumber;
    }
    return threadGrouperNumbers.computeIfAbsent(thread, ignored -> threadNumber.getAndIncrement());
  }

  @Override
  public void reset()
  {
    if (!initialized) {
      throw new ISE("Grouper is not initialized");
    }

    if (closed) {
      throw new ISE("Grouper is closed");
    }

    groupers.forEach(SpillingGrouper::reset);
  }

  @Override
  public CloseableIterator<Entry<KeyType>> iterator(final boolean sorted)
  {
    if (!initialized) {
      throw new ISE("Grouper is not initialized");
    }

    if (closed) {
      throw new ISE("Grouper is closed");
    }

    final List<CloseableIterator<Entry<KeyType>>> sortedIterators = sorted && isParallelizable() ?
                                                                    parallelSortAndGetGroupersIterator() :
                                                                    getGroupersIterator(sorted);

    if (sorted) {
      final boolean fullyCombined = !spilling && !mergeThreadLocal;

      // Parallel combine is used only when data is not fully merged.
      if (!fullyCombined && parallelCombiner != null) {
        // First try to merge dictionaries generated by all underlying groupers. If it is merged successfully, the same
        // merged dictionary is used for all combining threads. Otherwise, fall back to single-threaded merge.
        final List<String> dictionary = tryMergeDictionary();
        if (dictionary != null) {
          // Parallel combiner both merges and combines. Return its result directly.
          return parallelCombiner.combine(sortedIterators, dictionary);
        }
      }

      // Single-threaded merge. Still needs to be combined.
      final CloseableIterator<Entry<KeyType>> mergedIterator =
          CloseableIterators.mergeSorted(sortedIterators, keyObjComparator);

      if (fullyCombined) {
        return mergedIterator;
      } else {
        final ReusableEntry<KeyType> reusableEntry =
            ReusableEntry.create(keySerdeFactory.factorize(), aggregatorFactories.length);

        return CloseableIterators.wrap(
            new CombiningIterator<>(
                mergedIterator,
                keyObjComparator,
                (entry1, entry2) -> {
                  if (entry2 == null) {
                    // Copy key and value because we cannot retain the originals. They may be updated in-place after
                    // this method returns.
                    reusableEntry.setKey(keySerdeFactory.copyKey(entry1.getKey()));
                    System.arraycopy(entry1.getValues(), 0, reusableEntry.getValues(), 0, entry1.getValues().length);
                  } else {
                    for (int i = 0; i < aggregatorFactories.length; i++) {
                      reusableEntry.getValues()[i] = aggregatorFactories[i].combine(
                          reusableEntry.getValues()[i],
                          entry2.getValues()[i]
                      );
                    }
                  }

                  return reusableEntry;
                }
            ),
            mergedIterator
        );
      }
    } else {
      // Cannot fully combine if the caller did not request a sorted iterator. Concat and return.
      return CloseableIterators.concat(sortedIterators);
    }
  }

  private boolean isParallelizable()
  {
    return concurrencyHint > 1;
  }

  private List<CloseableIterator<Entry<KeyType>>> parallelSortAndGetGroupersIterator()
  {
    // The number of groupers is same with the number of processing threads in the executor
    final List<ListenableFuture<CloseableIterator<Entry<KeyType>>>> futures = groupers.stream()
                .map(grouper ->
                         executor.submit(
                             new AbstractPrioritizedCallable<CloseableIterator<Entry<KeyType>>>(priority)
                             {
                               @Override
                               public CloseableIterator<Entry<KeyType>> call()
                               {
                                 return grouper.iterator(true);
                               }
                             }
                         )
                )
                .collect(Collectors.toList()
    );

    ListenableFuture<List<CloseableIterator<Entry<KeyType>>>> future = Futures.allAsList(futures);
    try {
      if (!hasQueryTimeout) {
        return future.get();
      } else {
        final long timeout = queryTimeoutAt - System.currentTimeMillis();
        if (timeout > 0) {
          return future.get(timeout, TimeUnit.MILLISECONDS);
        } else {
          throw new TimeoutException();
        }
      }
    }
    catch (InterruptedException | CancellationException e) {
      GuavaUtils.cancelAll(true, future, futures);
      throw new QueryInterruptedException(e);
    }
    catch (TimeoutException e) {
      GuavaUtils.cancelAll(true, future, futures);
      throw new QueryTimeoutException();
    }
    catch (ExecutionException e) {
      GuavaUtils.cancelAll(true, future, futures);
      Throwable cause = e.getCause();
      Throwables.throwIfUnchecked(cause);
      throw new RuntimeException(cause);
    }
  }

  private List<CloseableIterator<Entry<KeyType>>> getGroupersIterator(boolean sorted)
  {
    return groupers.stream()
                   .map(grouper -> grouper.iterator(sorted))
                   .collect(Collectors.toList());
  }

  /**
   * Merge dictionaries of {@link Grouper.KeySerde}s of {@link Grouper}s.  The result dictionary contains unique string
   * keys.
   *
   * @return merged dictionary if its size does not exceed max dictionary size.  Otherwise null.
   */
  @Nullable
  private List<String> tryMergeDictionary()
  {
    final Set<String> mergedDictionary = new HashSet<>();
    long totalDictionarySize = 0L;

    for (SpillingGrouper<KeyType> grouper : groupers) {
      final List<String> dictionary = grouper.mergeAndGetDictionary();

      for (String key : dictionary) {
        if (mergedDictionary.add(key)) {
          totalDictionarySize += RowBasedGrouperHelper.estimateStringKeySize(key);
          if (totalDictionarySize > maxDictionarySizeForCombiner) {
            return null;
          }
        }
      }
    }

    return ImmutableList.copyOf(mergedDictionary);
  }

  @Override
  public void close()
  {
    if (!closed) {
      closed = true;
      try {
        groupers.forEach(SpillingGrouper::close);
      }
      finally {
        threadGrouperNumbers.clear();
      }
    }
  }

  private int grouperNumberForKeyHash(int keyHash)
  {
    return keyHash % groupers.size();
  }

  private AggregatorFactory[] getCombiningFactories(AggregatorFactory[] aggregatorFactories)
  {
    final AggregatorFactory[] combiningFactories = new AggregatorFactory[aggregatorFactories.length];
    Arrays.setAll(combiningFactories, i -> aggregatorFactories[i].getCombiningFactory());
    return combiningFactories;
  }
}
