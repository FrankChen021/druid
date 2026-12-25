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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Maps;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.objects.ObjectAVLTreeSet;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedRow;
import org.apache.druid.data.input.Row;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.query.aggregation.Aggregator;
import org.apache.druid.query.aggregation.AggregatorAndSize;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.segment.AggregateProjectionMetadata;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.DimensionHandler;
import org.apache.druid.segment.DimensionIndexer;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.Metadata;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.projections.AggregateProjectionSchema;
import org.apache.druid.segment.projections.Projections;
import org.apache.druid.segment.projections.QueryableProjection;
import org.apache.druid.segment.virtual.ExprEvalSelectorCache;
import org.apache.druid.segment.virtual.ExpressionSelectors;
import org.apache.druid.utils.RuntimeInfo;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 *
 */
public class OnheapIncrementalIndex extends IncrementalIndex
{
  private static final Logger log = new Logger(OnheapIncrementalIndex.class);

  /**
   * overhead per {@link ConcurrentSkipListMap.Node} object in facts table.
   * With compressed references, a node and its index nodes take about 36 bytes, but rows only get them once they are read.
   * {@link SortOnReadFactsHolder} needs 4 to 6 bytes per row for its list,
   * and {@link RollupFactsHolder} another 11 to 21 bytes for its hash map.
   */
  static final int ROUGH_OVERHEAD_PER_MAP_ENTRY = Long.BYTES * 5 + Integer.BYTES;

  private final ConcurrentHashMap<Integer, Aggregator[]> aggregators = new ConcurrentHashMap<>();
  private final FactsHolder facts;
  private final AtomicInteger indexIncrement = new AtomicInteger(0);
  protected final int maxRowCount;
  protected final long maxBytesInMemory;

  /**
   * Aggregator name -> column selector factory for that aggregator.
   */
  @Nullable
  private Map<String, ColumnSelectorFactory> selectors;
  /**
   * Shared column selector factory for non-complex aggregators and {@link FilteredAggregatorFactory} filters.
   */
  @Nullable
  private ColumnSelectorFactory nonComplexColumnSelectorFactory;
  /**
   * Aggregator name -> column selector factory for the combining version of that aggregator. Only set when
   * {@link #preserveExistingMetrics} is true.
   */
  @Nullable
  private Map<String, ColumnSelectorFactory> combiningAggSelectors;
  @Nullable
  private String outOfRowsReason = null;

  private final SortedSet<AggregateProjectionMetadata> aggregateProjections;
  private final HashMap<String, OnHeapAggregateProjection> projections;
  @Nullable
  private final OnHeapClusteredBaseTable clusteredBaseTable;

  OnheapIncrementalIndex(
      IncrementalIndexSchema incrementalIndexSchema,
      int maxRowCount,
      long maxBytesInMemory,
      // preserveExistingMetrics should only be set true for DruidInputSource since that is the only case where we can
      // have existing metrics. This is currently only use by auto compaction and should not be use for anything else.
      boolean preserveExistingMetrics
  )
  {
    super(incrementalIndexSchema, preserveExistingMetrics);
    this.maxRowCount = maxRowCount;
    this.maxBytesInMemory = maxBytesInMemory == 0 ? Long.MAX_VALUE : maxBytesInMemory;
    if (incrementalIndexSchema.isRollup()) {
      this.facts = new RollupFactsHolder(dimsComparator(), getDimensions(), timePosition == 0);
    } else if (timePosition == 0) {
      this.facts = new PlainTimeOrderedFactsHolder(dimsComparator());
    } else {
      this.facts = new PlainNonTimeOrderedFactsHolder(dimsComparator());
    }

    this.aggregateProjections = new ObjectAVLTreeSet<>(AggregateProjectionMetadata.COMPARATOR);
    this.projections = new HashMap<>();
    initializeProjections(incrementalIndexSchema);

    if (incrementalIndexSchema.getClusterSpec() != null) {
      this.clusteredBaseTable = new OnHeapClusteredBaseTable(
          incrementalIndexSchema.getClusterSpec(),
          incrementalIndexSchema.getVirtualColumns(),
          inputRowHolder,
          incrementalIndexSchema.isRollup(),
          timePosition
      );
    } else {
      this.clusteredBaseTable = null;
    }
  }

  private void initializeProjections(IncrementalIndexSchema incrementalIndexSchema)
  {
    for (AggregateProjectionSpec projectionSpec : incrementalIndexSchema.getProjections()) {
      // initialize them all with 0 rows
      AggregateProjectionSchema schema = projectionSpec.toMetadataSchema();
      aggregateProjections.add(new AggregateProjectionMetadata(schema, 0));
      if (projections.containsKey(projectionSpec.getName())) {
        throw DruidException.defensive("duplicate projection[%s]", projectionSpec.getName());
      }

      final OnHeapAggregateProjection projection = new OnHeapAggregateProjection(
          projectionSpec,
          this::getDimension,
          metric -> {
            MetricDesc desc = getMetric(metric);
            if (desc != null) {
              return getMetricAggs()[desc.getIndex()];
            }
            return null;
          },
          incrementalIndexSchema.getMinTimestamp()
      );
      projections.put(projectionSpec.getName(), projection);
    }
  }

  @Override
  public FactsHolder getFacts()
  {
    return facts;
  }

  /**
   * In clustered mode, the root of the per-tuple sub-index machinery. Null in classic mode. Exposed for downstream
   * consumers like the IndexableAdapter to enumerate per-group facts holders + segment-wide clustering
   * dictionaries at persist time.
   */
  @Nullable
  public OnHeapClusteredBaseTable getClusteredBaseTable()
  {
    return clusteredBaseTable;
  }

  @Override
  protected long getMinTimeMillis()
  {
    // In clustered mode the base facts holder is empty; row timestamps live on the per-group facts holders.
    if (clusteredBaseTable != null) {
      return clusteredBaseTable.getMinTimeMillis();
    }
    return super.getMinTimeMillis();
  }

  @Override
  protected long getMaxTimeMillis()
  {
    if (clusteredBaseTable != null) {
      return clusteredBaseTable.getMaxTimeMillis();
    }
    return super.getMaxTimeMillis();
  }

  @Override
  public Metadata getMetadata()
  {
    Metadata base = super.getMetadata();
    if (!aggregateProjections.isEmpty()) {
      final List<AggregateProjectionMetadata> projectionMetadata = projections.values()
                                                                              .stream()
                                                                              .map(OnHeapAggregateProjection::toMetadata)
                                                                              .collect(Collectors.toList());
      base = base.withProjections(projectionMetadata);
    }
    if (clusteredBaseTable != null) {
      base = base.withClusteredBaseTable(clusteredBaseTable.toMetadataSchema());
    }
    return base;
  }

  @Override
  protected void initAggs(
      final AggregatorFactory[] metrics,
      final InputRowHolder inputRowHolder
  )
  {
    // All non-complex aggregators and filters share a column selector factory. Helps with value reuse.
    nonComplexColumnSelectorFactory = null;
    selectors = new HashMap<>();
    combiningAggSelectors = new HashMap<>();
    for (AggregatorFactory agg : metrics) {
      final ColumnSelectorFactory factory;
      if (agg.getIntermediateType().is(ValueType.COMPLEX)) {
        factory = new CachingColumnSelectorFactory(makeColumnSelectorFactory(agg, inputRowHolder));
        if (agg instanceof FilteredAggregatorFactory) {
          getOrCreateNonComplexSelectorFactory(inputRowHolder);
        }
      } else {
        factory = getOrCreateNonComplexSelectorFactory(inputRowHolder);
      }
      selectors.put(agg.getName(), factory);
    }

    if (preserveExistingMetrics) {
      for (AggregatorFactory agg : metrics) {
        final AggregatorFactory combiningAgg = agg.getCombiningFactory();
        final ColumnSelectorFactory factory;
        if (combiningAgg.getIntermediateType().is(ValueType.COMPLEX)) {
          factory = new CachingColumnSelectorFactory(makeColumnSelectorFactory(combiningAgg, inputRowHolder));
        } else {
          factory = getOrCreateNonComplexSelectorFactory(inputRowHolder);
        }
        combiningAggSelectors.put(combiningAgg.getName(), factory);
      }
    }
  }

  private ColumnSelectorFactory getOrCreateNonComplexSelectorFactory(final InputRowHolder inputRowHolder)
  {
    if (nonComplexColumnSelectorFactory == null) {
      nonComplexColumnSelectorFactory =
          new CachingColumnSelectorFactory(makeColumnSelectorFactory(null, inputRowHolder));
    }
    return nonComplexColumnSelectorFactory;
  }

  @Override
  protected AddToFactsResult addToFacts(
      IncrementalIndexRow key,
      InputRowHolder inputRowHolder
  )
  {
    final List<String> parseExceptionMessages = new ArrayList<>();
    final AtomicLong totalSizeInBytes = getBytesInMemory();

    // In clustered mode, derive the clustering values once, up front, and (when projections exist) materialize any
    // derived clustering columns into key.dims before projections run so a projection grouping on one reads the derived
    // value rather than null (see OnHeapClusteredBaseTable#materializeDerivedClusteringDims). The computed values are
    // reused by the clustered addToFacts below so the clustering derivation happens exactly once.
    final Object[] clusteringValues;
    try {
      clusteringValues = clusteredBaseTable == null
          ? null
          : clusteredBaseTable.prepareClusteringValues(
              key,
              this::getDimension,
              !projections.isEmpty(),
              parseExceptionMessages,
              totalSizeInBytes
          );
    }
    catch (ParseException e) {
      // The row fits no cluster group. Nothing has been added yet, so it can be dropped whole.
      return new AddToFactsResult(getNumEntries().get(), totalSizeInBytes.get(), parseExceptionMessages, e);
    }

    // Projections read filter, aggregator, and virtual-column inputs from the row, so in clustered mode they get a view
    // that also resolves derived clustering columns.
    final InputRow projectionRow = clusteringValues == null || projections.isEmpty()
                                   ? inputRowHolder.getRow()
                                   : clusteredBaseTable.withDerivedClusteringValues(
                                       inputRowHolder.getRow(),
                                       clusteringValues
                                   );

    // add to projections first so if one is chosen by queries the data will always be ahead of the base table since
    // rows are not added atomically to all facts holders at once
    for (OnHeapAggregateProjection projection : projections.values()) {
      projection.addToFacts(key, projectionRow, parseExceptionMessages, totalSizeInBytes);
    }

    if (clusteredBaseTable != null) {
      // Clustered mode: rows live in per-tuple cluster groups, not the base facts holder. Skip the base
      // facts holder entirely, the parent's dimensionDescs etc. exist only to keep the existing
      // toIncrementalIndexRow pipeline working (so timestamps get bucketed, etc.). The segment-wide entry count
      // still tracks per-group fact entries so isEmpty / size-based persist triggers see the real row count.
      final boolean isNewEntry = clusteredBaseTable.addToFacts(
          key,
          inputRowHolder.getRow(),
          clusteringValues,
          parseExceptionMessages,
          totalSizeInBytes
      );
      if (isNewEntry) {
        getNumEntries().incrementAndGet();
      }
      return new AddToFactsResult(getNumEntries().get(), totalSizeInBytes.get(), parseExceptionMessages);
    }

    final int priorIndex = facts.getPriorIndex(key);

    Aggregator[] aggs;
    final AggregatorFactory[] metrics = getMetricAggs();
    final AtomicInteger numEntries = getNumEntries();
    if (IncrementalIndexRow.EMPTY_ROW_INDEX != priorIndex) {
      aggs = aggregators.get(priorIndex);
      long aggSizeDelta = doAggregate(metrics, aggs, inputRowHolder, parseExceptionMessages);
      totalSizeInBytes.addAndGet(aggSizeDelta);
    } else {
      if (preserveExistingMetrics) {
        aggs = new Aggregator[metrics.length * 2];
      } else {
        aggs = new Aggregator[metrics.length];
      }
      long aggSizeForRow = factorizeAggs(metrics, aggs);
      aggSizeForRow += doAggregate(metrics, aggs, inputRowHolder, parseExceptionMessages);

      final int rowIndex = indexIncrement.getAndIncrement();
      aggregators.put(rowIndex, aggs);

      final int prev = facts.putIfAbsent(key, rowIndex);
      if (IncrementalIndexRow.EMPTY_ROW_INDEX == prev) {
        numEntries.incrementAndGet();
      } else {
        throw DruidException.defensive("Encountered existing fact entry for new key, possible concurrent add?");
      }

      // For a new key, row size = key size + aggregator size + overhead
      final long estimatedSizeOfAggregators = aggSizeForRow;
      final long rowSize = key.estimateBytesInMemory()
                           + estimatedSizeOfAggregators
                           + ROUGH_OVERHEAD_PER_MAP_ENTRY;
      totalSizeInBytes.addAndGet(rowSize);
    }

    return new AddToFactsResult(numEntries.get(), totalSizeInBytes.get(), parseExceptionMessages);
  }

  @Override
  public int getLastRowIndex()
  {
    return indexIncrement.get() - 1;
  }

  /**
   * Creates aggregators for the given aggregator factories.
   *
   * @return Total initial size in bytes required by all the aggregators.
   */
  private long factorizeAggs(
      AggregatorFactory[] metrics,
      Aggregator[] aggs
  )
  {
    long totalInitialSizeBytes = 0L;
    final long aggReferenceSize = Long.BYTES;
    for (int i = 0; i < metrics.length; i++) {
      final AggregatorFactory agg = metrics[i];
      // Creates aggregators to aggregate from input into output fields
      final AggregatorAndSize aggregatorAndSize = factorizeAggWithSize(
          agg,
          selectors.get(agg.getName()),
          nonComplexColumnSelectorFactory
      );
      aggs[i] = aggregatorAndSize.getAggregator();
      totalInitialSizeBytes += aggregatorAndSize.getInitialSizeBytes();
      totalInitialSizeBytes += aggReferenceSize;
      // Creates aggregators to combine already aggregated field
      if (preserveExistingMetrics) {
        AggregatorFactory combiningAgg = agg.getCombiningFactory();
        AggregatorAndSize combiningAggAndSize = combiningAgg.factorizeWithSize(combiningAggSelectors.get(combiningAgg.getName()));
        aggs[i + metrics.length] = combiningAggAndSize.getAggregator();
        totalInitialSizeBytes += combiningAggAndSize.getInitialSizeBytes();
        totalInitialSizeBytes += aggReferenceSize;
      }
    }
    return totalInitialSizeBytes;
  }

  /**
   * Performs aggregation for all of the aggregators.
   *
   * @return Total incremental memory in bytes required by this step of the aggregation.
   */
  private long doAggregate(
      AggregatorFactory[] metrics,
      Aggregator[] aggs,
      InputRowHolder inputRowHolder,
      List<String> parseExceptionsHolder
  )
  {
    return doAggregate(metrics, aggs, inputRowHolder, parseExceptionsHolder, preserveExistingMetrics);
  }

  static long doAggregate(
      AggregatorFactory[] metrics,
      Aggregator[] aggs,
      InputRowHolder inputRowHolder,
      List<String> parseExceptionsHolder,
      boolean preserveExistingMetrics
  )
  {
    long totalIncrementalBytes = 0L;
    for (int i = 0; i < metrics.length; i++) {
      final Aggregator agg;
      if (preserveExistingMetrics
          && inputRowHolder.getRow() instanceof MapBasedRow
          && ((MapBasedRow) inputRowHolder.getRow()).getEvent().containsKey(metrics[i].getName())) {
        agg = aggs[i + metrics.length];
      } else {
        agg = aggs[i];
      }
      try {
        totalIncrementalBytes += agg.aggregateWithSize();
      }
      catch (ParseException e) {
        // "aggregate" can throw ParseExceptions if a selector expects something but gets something else.
        if (preserveExistingMetrics) {
          log.warn(
              e,
              "Failing ingestion as preserveExistingMetrics is enabled but selector of aggregator[%s] received "
              + "incompatible type.",
              metrics[i].getName()
          );
          throw e;
        } else {
          log.debug(e, "Encountered parse error, skipping aggregator[%s].", metrics[i].getName());
          parseExceptionsHolder.add(e.getMessage());
        }
      }
    }

    return totalIncrementalBytes;
  }

  private void closeAggregators()
  {
    Closer closer = Closer.create();
    for (Aggregator[] aggs : aggregators.values()) {
      for (Aggregator agg : aggs) {
        closer.register(agg);
      }
    }

    try {
      closer.close();
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  @Nullable
  @Override
  public QueryableProjection<IncrementalIndexRowSelector> getProjection(CursorBuildSpec buildSpec)
  {
    return Projections.findMatchingProjection(
        buildSpec,
        aggregateProjections,
        getInterval(),
        (specName, columnName) -> projections.get(specName).getDimensionsMap().containsKey(columnName)
                                  || getColumnCapabilities(columnName) == null,
        projections::get
    );
  }

  @Override
  public IncrementalIndexRowSelector getProjection(String name)
  {
    return projections.get(name);
  }

  @Override
  public boolean canAppendRow()
  {
    final boolean countCheck = numRows() < maxRowCount;
    // if maxBytesInMemory = -1, then ignore sizeCheck
    final boolean sizeCheck = maxBytesInMemory <= 0 || getBytesInMemory().get() < maxBytesInMemory;
    final boolean canAdd = countCheck && sizeCheck;
    if (!countCheck && !sizeCheck) {
      outOfRowsReason = StringUtils.format(
          "Maximum number of rows [%d] and maximum size in bytes [%d] reached",
          maxRowCount,
          maxBytesInMemory
      );
    } else {
      if (!countCheck) {
        outOfRowsReason = StringUtils.format("Maximum number of rows [%d] reached", maxRowCount);
      } else if (!sizeCheck) {
        outOfRowsReason = StringUtils.format("Maximum size in bytes [%d] reached", maxBytesInMemory);
      }
    }

    return canAdd;
  }

  @Override
  public String getOutOfRowsReason()
  {
    return outOfRowsReason;
  }

  @Override
  public float getMetricFloatValue(int rowOffset, int aggOffset)
  {
    return ((Number) getMetricHelper(
        getMetricAggs(),
        aggregators.get(rowOffset),
        aggOffset,
        Aggregator::getFloat
    )).floatValue();
  }

  @Override
  public long getMetricLongValue(int rowOffset, int aggOffset)
  {
    return ((Number) getMetricHelper(
        getMetricAggs(),
        aggregators.get(rowOffset),
        aggOffset,
        Aggregator::getLong
    )).longValue();
  }

  @Override
  public double getMetricDoubleValue(int rowOffset, int aggOffset)
  {
    return ((Number) getMetricHelper(
        getMetricAggs(),
        aggregators.get(rowOffset),
        aggOffset,
        Aggregator::getDouble
    )).doubleValue();
  }

  @Override
  public Object getMetricObjectValue(int rowOffset, int aggOffset)
  {
    return getMetricHelper(getMetricAggs(), aggregators.get(rowOffset), aggOffset, Aggregator::get);
  }

  @Override
  public boolean isNull(int rowOffset, int aggOffset)
  {
    final Aggregator[] aggs = aggregators.get(rowOffset);
    if (preserveExistingMetrics) {
      return aggs[aggOffset].isNull() && aggs[aggOffset + getMetricAggs().length].isNull();
    } else {
      return aggs[aggOffset].isNull();
    }
  }

  @Override
  public Iterable<Row> iterableWithPostAggregations(
      @Nullable final List<PostAggregator> postAggs,
      final boolean descending
  )
  {
    final AggregatorFactory[] metrics = getMetricAggs();

    {
      return () -> {
        final List<DimensionDesc> dimensions = getDimensions();

        return Iterators.transform(
            getFacts().iterator(descending),
            incrementalIndexRow -> {
              final int rowOffset = incrementalIndexRow.getRowIndex();

              Object[] theDims = incrementalIndexRow.getDims();

              Map<String, Object> theVals = Maps.newLinkedHashMap();
              for (int i = 0; i < theDims.length; ++i) {
                Object dim = theDims[i];
                DimensionDesc dimensionDesc = dimensions.get(i);
                if (dimensionDesc == null) {
                  continue;
                }
                String dimensionName = dimensionDesc.getName();
                DimensionHandler handler = dimensionDesc.getHandler();
                if (dim == null || handler.getLengthOfEncodedKeyComponent(dim) == 0) {
                  theVals.put(dimensionName, null);
                  continue;
                }
                final DimensionIndexer indexer = dimensionDesc.getIndexer();
                Object rowVals = indexer.convertUnsortedEncodedKeyComponentToActualList(dim);
                theVals.put(dimensionName, rowVals);
              }

              Aggregator[] aggs = aggregators.get(rowOffset);
              int aggLength = preserveExistingMetrics ? aggs.length / 2 : aggs.length;
              for (int i = 0; i < aggLength; ++i) {
                theVals.put(metrics[i].getName(), getMetricHelper(metrics, aggs, i, Aggregator::get));
              }

              if (postAggs != null) {
                for (PostAggregator postAgg : postAggs) {
                  theVals.put(postAgg.getName(), postAgg.compute(theVals));
                }
              }

              return new MapBasedRow(incrementalIndexRow.getTimestamp(), theVals);
            }
        );
      };
    }
  }

  /**
   * Apply the getMetricTypeFunction function to the retrieve aggregated value given the list of aggregators and offset.
   * If preserveExistingMetrics flag is set, then this method will combine values from two aggregators, the aggregator
   * for aggregating from input into output field and the aggregator for combining already aggregated field, as needed
   */
  @Nullable
  private <T> Object getMetricHelper(
      AggregatorFactory[] metrics,
      Aggregator[] aggs,
      int aggOffset,
      Function<Aggregator, T> getMetricTypeFunction
  )
  {
    if (preserveExistingMetrics) {
      // Since the preserveExistingMetrics flag is set, we will have to check and possibly retrieve the aggregated
      // values from two aggregators, the aggregator for aggregating from input into output field and the aggregator
      // for combining already aggregated field
      if (aggs[aggOffset].isNull()) {
        // If the aggregator for aggregating from input into output field is null, then we get the value from the
        // aggregator that we use for combining already aggregated field
        return getMetricTypeFunction.apply(aggs[aggOffset + metrics.length]);
      } else if (aggs[aggOffset + metrics.length].isNull()) {
        // If the aggregator for combining already aggregated field is null, then we get the value from the
        // aggregator for aggregating from input into output field
        return getMetricTypeFunction.apply(aggs[aggOffset]);
      } else {
        // Since both aggregators is not null and contain values, we will have to retrieve the values from both
        // aggregators and combine them
        AggregatorFactory aggregatorFactory = metrics[aggOffset];
        T aggregatedFromSource = getMetricTypeFunction.apply(aggs[aggOffset]);
        T aggregatedFromCombined = getMetricTypeFunction.apply(aggs[aggOffset + metrics.length]);
        return aggregatorFactory.combine(aggregatedFromSource, aggregatedFromCombined);
      }
    } else {
      // If preserveExistingMetrics flag is not set then we simply get metrics from the list of Aggregator, aggs,
      // using the given aggOffset
      return getMetricTypeFunction.apply(aggs[aggOffset]);
    }
  }

  /**
   * Clear out maps to allow GC
   * NOTE: This is NOT thread-safe with add... so make sure all the adding is DONE before closing
   */
  @Override
  public void close()
  {
    super.close();
    closeAggregators();
    aggregators.clear();
    facts.clear();
    if (selectors != null) {
      selectors.clear();
    }
    nonComplexColumnSelectorFactory = null;
    if (combiningAggSelectors != null) {
      combiningAggSelectors.clear();
    }
  }

  /**
   * Caches references to selector objects instead of creating them for each row key in order to save heap space and
   * avoid repeated expression planning and selector construction.
   */
  static class CachingColumnSelectorFactory implements ColumnSelectorFactory, ExprEvalSelectorCache
  {
    private final HashMap<String, ColumnValueSelector<?>> columnSelectorMap;
    private final IdentityHashMap<Expr, ColumnValueSelector<ExprEval>> expressionSelectorMap;
    private final ColumnSelectorFactory delegate;

    public CachingColumnSelectorFactory(ColumnSelectorFactory delegate)
    {
      this.delegate = delegate;
      this.columnSelectorMap = new HashMap<>();
      this.expressionSelectorMap = new IdentityHashMap<>();
    }

    @Override
    public DimensionSelector makeDimensionSelector(DimensionSpec dimensionSpec)
    {
      return delegate.makeDimensionSelector(dimensionSpec);
    }

    @Override
    public ColumnValueSelector<?> makeColumnValueSelector(String columnName)
    {
      ColumnValueSelector<?> existing = columnSelectorMap.get(columnName);
      if (existing != null) {
        return existing;
      }

      // We cannot use columnSelectorMap.computeIfAbsent(columnName, delegate::makeColumnValueSelector)
      // here since makeColumnValueSelector may modify the columnSelectorMap itself through
      // virtual column references, triggering a ConcurrentModificationException in JDK 9 and above.
      ColumnValueSelector<?> columnValueSelector = delegate.makeColumnValueSelector(columnName);
      existing = columnSelectorMap.putIfAbsent(columnName, columnValueSelector);
      return existing != null ? existing : columnValueSelector;
    }

    @Override
    public ColumnValueSelector<ExprEval> getOrCreateExprEvalSelector(final Expr expression)
    {
      ColumnValueSelector<ExprEval> selector = expressionSelectorMap.get(expression);
      if (selector == null) {
        // Do not use computeIfAbsent: building the expression selector can re-enter makeColumnValueSelector on this
        // factory through expression bindings.
        selector = ExpressionSelectors.makeExprEvalSelectorUncached(this, expression);
        expressionSelectorMap.put(expression, selector);
      }
      return selector;
    }

    @Nullable
    @Override
    public ColumnCapabilities getColumnCapabilities(String columnName)
    {
      return delegate.getColumnCapabilities(columnName);
    }
  }

  public static class Builder extends AppendableIndexBuilder
  {
    @Override
    protected OnheapIncrementalIndex buildInner()
    {
      return new OnheapIncrementalIndex(
          Objects.requireNonNull(incrementalIndexSchema, "incrementIndexSchema is null"),
          maxRowCount,
          maxBytesInMemory,
          preserveExistingMetrics
      );
    }
  }

  public static class Spec implements AppendableIndexSpec
  {
    private static final boolean DEFAULT_PRESERVE_EXISTING_METRICS = false;
    public static final String TYPE = "onheap";

    // When set to true, for any row that already has metric (with the same name defined in metricSpec),
    // the metric aggregator in metricSpec is skipped and the existing metric is unchanged. If the row does not already have
    // the metric, then the metric aggregator is applied on the source column as usual. This should only be set for
    // DruidInputSource since that is the only case where we can have existing metrics.
    // This is currently only use by auto compaction and should not be use for anything else.
    final boolean preserveExistingMetrics;

    public Spec()
    {
      this.preserveExistingMetrics = DEFAULT_PRESERVE_EXISTING_METRICS;
    }

    @JsonCreator
    public Spec(
        final @JsonProperty("preserveExistingMetrics") @Nullable Boolean preserveExistingMetrics
    )
    {
      this.preserveExistingMetrics = preserveExistingMetrics != null
                                     ? preserveExistingMetrics
                                     : DEFAULT_PRESERVE_EXISTING_METRICS;
    }

    @JsonProperty
    public boolean isPreserveExistingMetrics()
    {
      return preserveExistingMetrics;
    }

    @Override
    public AppendableIndexBuilder builder()
    {
      return new Builder().setPreserveExistingMetrics(preserveExistingMetrics);
    }

    @Override
    public long getDefaultMaxBytesInMemory(final RuntimeInfo runtimeInfo)
    {
      // We initially estimated this to be 1/3(max jvm memory), but bytesCurrentlyInMemory only
      // tracks active index and not the index being flushed to disk, to account for that
      // we halved default to 1/6(max jvm memory)
      return runtimeInfo.getMaxHeapSizeBytes() / 6;
    }

    @Override
    public boolean equals(Object o)
    {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      Spec spec = (Spec) o;
      return preserveExistingMetrics == spec.preserveExistingMetrics;
    }

    @Override
    public int hashCode()
    {
      return Objects.hash(preserveExistingMetrics);
    }
  }

  /**
   * Keeps rows in the order they were added, and sorts them only when a reader asks for an order.
   * Adding a row is a plain append, because finding its position among the rows added so far is much more expensive.
   */
  private abstract static class SortOnReadFactsHolder implements FactsHolder
  {
    final IncrementalIndexRowComparator incrementalIndexRowComparator;
    /**
     * The rows of all {@link #append} calls, in the order they were added.
     */
    @GuardedBy("rows")
    private final List<IncrementalIndexRow> rows = new ArrayList<>();
    /**
     * Held while the subclass adds rows to its sorted collection. Always taken before the lock of {@link #rows}.
     */
    private final Object sortLock = new Object();
    /**
     * Number of elements at the start of {@link #rows} that are in the sorted collection of the subclass.
     */
    @GuardedBy("sortLock")
    private int numSortedRows = 0;
    /**
     * Result of the last {@link #persistIterable()} call, because persisting an index calls it more than once.
     */
    @Nullable
    private volatile List<IncrementalIndexRow> rowsToPersist = null;
    private volatile long minTime = DateTimes.MAX.getMillis();
    private volatile long maxTime = DateTimes.MIN.getMillis();

    private SortOnReadFactsHolder(IncrementalIndexRowComparator incrementalIndexRowComparator)
    {
      this.incrementalIndexRowComparator = incrementalIndexRowComparator;
    }

    /**
     * Must be called before adding the key to any collection, for visibility of rowIndex from concurrent readers.
     */
    final void setRowIndex(IncrementalIndexRow key, int rowIndex)
    {
      key.setRowIndex(rowIndex);
      minTime = Math.min(minTime, key.timestamp);
      maxTime = Math.max(maxTime, key.timestamp);
    }

    final void append(IncrementalIndexRow key)
    {
      synchronized (rows) {
        rows.add(key);
      }
    }

    /**
     * Passes the rows that were appended since the last call to a consumer, which adds them to a sorted collection.
     * Neighbours in the given order are neighbours in that collection, which makes adding them in this order cheap.
     * Rows that are equal in this order are passed in the order they were added.
     */
    final void sortNewRows(Comparator<IncrementalIndexRow> order, Consumer<IncrementalIndexRow> consumer)
    {
      synchronized (sortLock) {
        final IncrementalIndexRow[] newRows;
        // Hold this lock only for the copy, because adding a row needs it too.
        synchronized (rows) {
          newRows = rows.subList(numSortedRows, rows.size()).toArray(new IncrementalIndexRow[0]);
        }
        Arrays.sort(newRows, order);
        for (IncrementalIndexRow row : newRows) {
          consumer.accept(row);
        }
        numSortedRows += newRows.length;
      }
    }

    @Override
    public long getMinTimeMillis()
    {
      return minTime;
    }

    @Override
    public long getMaxTimeMillis()
    {
      return maxTime;
    }

    @Override
    public Iterable<IncrementalIndexRow> keySet()
    {
      return () -> iterator(false);
    }

    @Override
    public Iterable<IncrementalIndexRow> persistIterable()
    {
      final List<IncrementalIndexRow> previous = rowsToPersist;
      final IncrementalIndexRow[] sorted;
      synchronized (rows) {
        if (previous != null && previous.size() == rows.size()) {
          return previous;
        }
        sorted = rows.toArray(new IncrementalIndexRow[0]);
      }
      incrementalIndexRowComparator.sort(sorted);
      final List<IncrementalIndexRow> result = Collections.unmodifiableList(Arrays.asList(sorted));
      rowsToPersist = result;
      return result;
    }

    @Override
    public void clear()
    {
      synchronized (sortLock) {
        synchronized (rows) {
          rows.clear();
        }
        numSortedRows = 0;
        rowsToPersist = null;
      }
    }
  }

  static final class RollupFactsHolder extends SortOnReadFactsHolder
  {
    /**
     * The rows that are not in {@link #rowsByHash}, and those of its rows that the last {@link #getFacts()} call has added.
     * Can't use Set because we need to be able to get from collection.
     */
    private final ConcurrentNavigableMap<IncrementalIndexRow, IncrementalIndexRow> facts;
    /**
     * All rows for which {@link IncrementalIndexRow#isHashCodeConsistentWithCompare()} is true, by their hash code.
     * If another row has that hash code already, the row is at the next free number, see {@link #findHash}.
     * It is not thread-safe, so only the thread that adds rows may use it. Readers must use {@link #getFacts()}.
     */
    private final Int2ObjectOpenHashMap<IncrementalIndexRow> rowsByHash = new Int2ObjectOpenHashMap<>();
    private final List<DimensionDesc> dimensionDescsList;
    private final boolean timeOrdered;

    RollupFactsHolder(
        IncrementalIndexRowComparator incrementalIndexRowComparator,
        List<DimensionDesc> dimensionDescsList,
        boolean timeOrdered
    )
    {
      super(incrementalIndexRowComparator);
      this.facts = new ConcurrentSkipListMap<>(incrementalIndexRowComparator);
      this.dimensionDescsList = dimensionDescsList;
      this.timeOrdered = timeOrdered;
    }

    @Override
    public int getPriorIndex(IncrementalIndexRow key)
    {
      final IncrementalIndexRow row =
          key.isHashCodeConsistentWithCompare() ? rowsByHash.get(findHash(key)) : facts.get(key);
      return row == null ? IncrementalIndexRow.EMPTY_ROW_INDEX : row.getRowIndex();
    }

    @Override
    public int putIfAbsent(IncrementalIndexRow key, int rowIndex)
    {
      setRowIndex(key, rowIndex);
      final IncrementalIndexRow prev;
      if (key.isHashCodeConsistentWithCompare()) {
        prev = rowsByHash.putIfAbsent(findHash(key), key);
        if (prev == null) {
          append(key);
        }
      } else {
        prev = facts.putIfAbsent(key, key);
      }
      return prev == null ? IncrementalIndexRow.EMPTY_ROW_INDEX : prev.getRowIndex();
    }

    /**
     * Returns the number at which {@link #rowsByHash} has the row that is equal to the key, or would have it.
     * Rows are equal when the comparator says so. {@link IncrementalIndexRow#equals} is stricter,
     * and would miss a prior row that only differs in, for example, trailing null dimensions.
     */
    private int findHash(IncrementalIndexRow key)
    {
      int hash = key.hashCode();
      IncrementalIndexRow row = rowsByHash.get(hash);
      while (row != null && incrementalIndexRowComparator.compare(row, key) != 0) {
        hash++;
        row = rowsByHash.get(hash);
      }
      return hash;
    }

    /**
     * Returns {@link #facts} after adding the rows of {@link #rowsByHash} that arrived since the last call.
     */
    private ConcurrentNavigableMap<IncrementalIndexRow, IncrementalIndexRow> getFacts()
    {
      sortNewRows(incrementalIndexRowComparator, row -> facts.put(row, row));
      return facts;
    }

    @Override
    public Iterator<IncrementalIndexRow> iterator(boolean descending)
    {
      return iterator(getFacts(), descending);
    }

    private static Iterator<IncrementalIndexRow> iterator(
        final ConcurrentNavigableMap<IncrementalIndexRow, IncrementalIndexRow> facts,
        final boolean descending
    )
    {
      return (descending ? facts.descendingMap() : facts).keySet().iterator();
    }

    @Override
    public Iterable<IncrementalIndexRow> timeRangeIterable(boolean descending, long timeStart, long timeEnd)
    {
      if (timeOrdered) {
        final IncrementalIndexRow start = new IncrementalIndexRow(timeStart, new Object[]{}, dimensionDescsList);
        final IncrementalIndexRow end = new IncrementalIndexRow(timeEnd, new Object[]{}, dimensionDescsList);
        return () -> iterator(getFacts().subMap(start, end), descending);
      } else {
        return Iterables.filter(
            keySet(),
            row -> row.timestamp >= timeStart && row.timestamp < timeEnd
        );
      }
    }

    @Override
    public Iterable<IncrementalIndexRow> persistIterable()
    {
      // Sorting all rows is cheaper than adding them to the map, but if the map has rows already, some may be only there.
      return facts.isEmpty() ? super.persistIterable() : keySet();
    }

    @Override
    public void clear()
    {
      super.clear();
      facts.clear();
      rowsByHash.clear();
      rowsByHash.trim();
    }
  }

  static final class PlainTimeOrderedFactsHolder extends SortOnReadFactsHolder
  {
    private static final Comparator<IncrementalIndexRow> TIME_COMPARATOR =
        Comparator.comparingLong(IncrementalIndexRow::getTimestamp);

    /**
     * The rows that were added before the last {@link #getRowsByTime()} call, grouped by timestamp.
     * Rows with the same timestamp are in the order they were added.
     */
    private final ConcurrentNavigableMap<Long, Deque<IncrementalIndexRow>> rowsByTime = new ConcurrentSkipListMap<>();

    public PlainTimeOrderedFactsHolder(IncrementalIndexRowComparator incrementalIndexRowComparator)
    {
      super(incrementalIndexRowComparator);
    }

    @Override
    public int getPriorIndex(IncrementalIndexRow key)
    {
      // always return EMPTY_ROW_INDEX to indicate that no prior key cause we always add new row
      return IncrementalIndexRow.EMPTY_ROW_INDEX;
    }

    @Override
    public Iterator<IncrementalIndexRow> iterator(boolean descending)
    {
      return timeOrderedIterator(getRowsByTime(), descending);
    }

    @Override
    public Iterable<IncrementalIndexRow> timeRangeIterable(boolean descending, long timeStart, long timeEnd)
    {
      return () -> timeOrderedIterator(getRowsByTime().subMap(timeStart, timeEnd), descending);
    }

    /**
     * Returns {@link #rowsByTime} after adding the rows that arrived since the last call.
     */
    private ConcurrentNavigableMap<Long, Deque<IncrementalIndexRow>> getRowsByTime()
    {
      sortNewRows(
          TIME_COMPARATOR,
          row -> rowsByTime.computeIfAbsent(row.getTimestamp(), time -> new ConcurrentLinkedDeque<>()).add(row)
      );
      return rowsByTime;
    }

    private static Iterator<IncrementalIndexRow> timeOrderedIterator(
        final ConcurrentNavigableMap<Long, Deque<IncrementalIndexRow>> rowsByTime,
        final boolean descending
    )
    {
      return Iterators.concat(
          Iterators.transform(
              (descending ? rowsByTime.descendingMap() : rowsByTime).values().iterator(),
              input -> descending ? input.descendingIterator() : input.iterator()
          )
      );
    }

    @Override
    public int putIfAbsent(IncrementalIndexRow key, int rowIndex)
    {
      setRowIndex(key, rowIndex);
      append(key);
      // always return EMPTY_ROW_INDEX to indicate that we always add new row
      return IncrementalIndexRow.EMPTY_ROW_INDEX;
    }

    @Override
    public void clear()
    {
      super.clear();
      rowsByTime.clear();
    }
  }

  static final class PlainNonTimeOrderedFactsHolder implements FactsHolder
  {
    private final Deque<IncrementalIndexRow> facts;
    private final IncrementalIndexRowComparator incrementalIndexRowComparator;
    private volatile long minTime = DateTimes.MAX.getMillis();
    private volatile long maxTime = DateTimes.MIN.getMillis();

    public PlainNonTimeOrderedFactsHolder(IncrementalIndexRowComparator incrementalIndexRowComparator)
    {
      this.facts = new ArrayDeque<>();
      this.incrementalIndexRowComparator = incrementalIndexRowComparator;
    }

    @Override
    public int getPriorIndex(IncrementalIndexRow key)
    {
      // always return EMPTY_ROW_INDEX to indicate that no prior key cause we always add new row
      return IncrementalIndexRow.EMPTY_ROW_INDEX;
    }

    @Override
    public long getMinTimeMillis()
    {
      return minTime;
    }

    @Override
    public long getMaxTimeMillis()
    {
      return maxTime;
    }

    @Override
    public Iterator<IncrementalIndexRow> iterator(boolean descending)
    {
      return descending ? facts.descendingIterator() : facts.iterator();
    }

    @Override
    public Iterable<IncrementalIndexRow> timeRangeIterable(boolean descending, long timeStart, long timeEnd)
    {
      return Iterables.filter(
          () -> iterator(descending),
          row -> row.timestamp >= timeStart && row.timestamp < timeEnd
      );
    }

    @Override
    public Iterable<IncrementalIndexRow> keySet()
    {
      return facts;
    }

    @Override
    public Iterable<IncrementalIndexRow> persistIterable()
    {
      final IncrementalIndexRow[] sortedFacts = facts.toArray(new IncrementalIndexRow[0]);
      incrementalIndexRowComparator.sort(sortedFacts);
      return Arrays.asList(sortedFacts);
    }

    @Override
    public int putIfAbsent(IncrementalIndexRow key, int rowIndex)
    {
      // setRowIndex() must be called before rows.add() for visibility of rowIndex from concurrent readers.
      key.setRowIndex(rowIndex);
      minTime = Math.min(minTime, key.timestamp);
      maxTime = Math.max(maxTime, key.timestamp);
      facts.add(key);
      // always return EMPTY_ROW_INDEX to indicate that we always add new row
      return IncrementalIndexRow.EMPTY_ROW_INDEX;
    }

    @Override
    public void clear()
    {
      facts.clear();
    }
  }
}
