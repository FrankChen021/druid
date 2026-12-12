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

package org.apache.druid.query.topn;

import org.apache.druid.collections.NonBlockingPool;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.Result;
import org.apache.druid.query.aggregation.AggregatorAdapters;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.vector.VectorCursorGranularizer;
import org.apache.druid.segment.ColumnInspector;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionDictionarySelector;
import org.apache.druid.segment.TimeBoundaryInspector;
import org.apache.druid.segment.TopNOptimizationInspector;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.utils.CloseableUtils;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * Vectorized engine for {@link TopNQuery}. It handles the queries that {@link PooledTopNAlgorithm} handles for a
 * single-value dimension: the dimension is a dictionary-encoded string column with unique dictionary values and no
 * extraction function, so dictionary ids can be used directly as positions in an aggregation buffer, and
 * {@link DimensionDictionarySelector#lookupName(int)} is only needed for the ids that had rows.
 *
 * Unlike {@link PooledTopNAlgorithm}, this engine always aggregates all of the dictionary ids in a single pass over
 * the cursor. If the processing buffer is too small for that, {@link #process} returns null and the caller is expected
 * to use the non-vectorized engine.
 *
 * Results are built with the same {@link TopNResultBuilder} as the non-vectorized engine, and entries are added to it
 * in the same order (ascending dictionary id).
 */
public class VectorTopNEngine
{
  private VectorTopNEngine()
  {
    // No instantiation.
  }

  /**
   * Whether the dimension of a query can be handled by this engine. This is in addition to
   * {@link CursorHolder#canVectorize()}, which covers the filter, virtual columns and aggregators.
   *
   * @param query     the query
   * @param inspector inspector for the physical columns of the segment, not including virtual columns of the query
   */
  public static boolean canVectorizeDimension(final TopNQuery query, final ColumnInspector inspector)
  {
    final DimensionSpec dimensionSpec = query.getDimensionSpec();

    if (!dimensionSpec.canVectorize() || dimensionSpec.mustDecorate() || dimensionSpec.getExtractionFn() != null) {
      // Extraction functions and decoration can map many dictionary ids to one value, or one row to many values.
      return false;
    }

    if (!dimensionSpec.getOutputType().is(ValueType.STRING)) {
      return false;
    }

    final ColumnCapabilities capabilities = query.getVirtualColumns().getColumnCapabilitiesWithFallback(
        inspector,
        dimensionSpec.getDimension()
    );

    return hasUsableDictionary(capabilities);
  }

  /**
   * Same requirements as the pooled algorithms, plus the column must be known to be single-valued.
   */
  private static boolean hasUsableDictionary(@Nullable final ColumnCapabilities capabilities)
  {
    return capabilities != null
           && capabilities.is(ValueType.STRING)
           && capabilities.isDictionaryEncoded().isTrue()
           && capabilities.areDictionaryValuesUnique().isTrue()
           && capabilities.hasMultipleValues().isFalse();
  }

  /**
   * Whether the non-vectorized engine would pick {@link AggregateTopNMetricFirstAlgorithm} over
   * {@link PooledTopNAlgorithm} for this query, decided the same way as {@link TopNQueryEngine} does it.
   */
  private static boolean prefersAggregateMetricFirst(
      final TopNQuery query,
      final ColumnInspector inspector,
      final int cardinality
  )
  {
    int numBytesPerRecord = 0;
    for (final AggregatorFactory aggregatorFactory : query.getAggregatorSpecs()) {
      numBytesPerRecord +=
          PooledTopNAlgorithm.getMaxIntermediateSizeWithNullsForPooledTopN(inspector, aggregatorFactory);
    }

    final TopNAlgorithmSelector selector = new TopNAlgorithmSelector(cardinality, numBytesPerRecord);
    query.initTopNAlgorithmSelector(selector);
    return !selector.isAggregateAllMetrics() && TopNQueryEngine.shouldUseAggregateMetricFirstAlgorithm(query, selector);
  }

  /**
   * Runs a query on a cursor holder for which {@link CursorHolder#canVectorize()} and {@link #canVectorizeDimension}
   * are both true. The caller is responsible for closing the cursor holder. Everything else that is acquired by this
   * method is released when the returned sequence is closed, or before this method returns if it does not return a
   * sequence.
   *
   * @return the results, one per time bucket, or null if the query must be run by the non-vectorized engine because
   * the dictionary of the dimension cannot be used, because it does not fit in a processing buffer, or because that
   * engine would use {@link AggregateTopNMetricFirstAlgorithm}. When null is returned, no rows have been read.
   */
  @Nullable
  public static Sequence<Result<TopNResultValue>> process(
      final TopNQuery query,
      final CursorHolder cursorHolder,
      @Nullable final TimeBoundaryInspector timeBoundaryInspector,
      @Nullable final TopNOptimizationInspector optimizationInspector,
      final Interval dataInterval,
      final Interval queryInterval,
      final NonBlockingPool<ByteBuffer> bufferPool,
      @Nullable final TopNQueryMetrics queryMetrics
  )
  {
    final VectorCursor cursor = cursorHolder.asVectorCursor();

    if (cursor == null) {
      return Sequences.empty();
    }

    final Closer closer = Closer.create();
    try {
      final VectorCursorGranularizer granularizer = VectorCursorGranularizer.create(
          cursor,
          timeBoundaryInspector,
          cursorHolder.getTimeOrder(),
          query.getGranularity(),
          queryInterval
      );

      if (granularizer == null) {
        return Sequences.empty();
      }

      final VectorColumnSelectorFactory columnSelectorFactory = cursor.getColumnSelectorFactory();

      if (!hasUsableDictionary(columnSelectorFactory.getColumnCapabilities(query.getDimensionSpec().getDimension()))) {
        // The cursor does not offer the dimension in the form that the segment advertised.
        return null;
      }

      final SingleValueDimensionVectorSelector dimSelector =
          columnSelectorFactory.makeSingleValueDimensionSelector(query.getDimensionSpec());
      final int cardinality = dimSelector.getValueCardinality();

      if (cardinality < 0 || !dimSelector.nameLookupPossibleInAdvance() || dimSelector.idLookup() == null) {
        // The dictionary ids cannot be used the way this engine uses them.
        return null;
      }

      if (prefersAggregateMetricFirst(query, columnSelectorFactory, cardinality)) {
        // Leave this to AggregateTopNMetricFirstAlgorithm, which avoids aggregating every metric for every value.
        return null;
      }

      long recordSizeLong = 0;
      for (final AggregatorFactory aggregatorFactory : query.getAggregatorSpecs()) {
        recordSizeLong += aggregatorFactory.getMaxIntermediateSizeWithNulls();
      }

      final ResourceHolder<ByteBuffer> bufferHolder = closer.register(bufferPool.take());
      final ByteBuffer buffer = bufferHolder.get();
      buffer.clear();

      if (cardinality * recordSizeLong > buffer.capacity()) {
        // Not enough space to aggregate all of the dictionary ids in one pass.
        CloseableUtils.closeAndWrapExceptions(closer);
        return null;
      }

      final AggregatorAdapters aggregators =
          AggregatorAdapters.factorizeVector(columnSelectorFactory, query.getAggregatorSpecs());
      closer.register(aggregators::reset);

      final int recordSize = aggregators.spaceNeeded();
      if (recordSize != recordSizeLong) {
        throw DruidException.defensive("Record size[%s] does not match expected size[%s]", recordSize, recordSizeLong);
      }

      if (queryMetrics != null) {
        queryMetrics.dimensionCardinality(cardinality);
      }

      // Range of dictionary ids to aggregate, computed the same way as PooledTopNAlgorithm does it for a single pass.
      // Metric specs that sort by dimension value use this to skip ids that cannot be part of the results.
      final Pair<Integer, Integer> idRange = computeIdRange(
          query,
          dimSelector,
          new TopNCursorInspector(columnSelectorFactory, optimizationInspector, dataInterval, cardinality),
          cardinality
      );
      final int idStart = idRange.lhs;
      final int idEnd = idRange.rhs;
      final boolean allIds = idStart == 0 && idEnd >= cardinality;

      final int numAggregators = aggregators.size();
      final int maxVectorSize = cursor.getMaxVectorSize();
      final int[] positions = new int[maxVectorSize];
      final int[] rows = new int[maxVectorSize];
      // Whether each dictionary id has an initialized record in the buffer. Always all false between time buckets.
      final boolean[] used = new boolean[cardinality];

      return Sequences
          .simple(granularizer.getBucketIterable())
          .map(
              bucketInterval -> {
                final TopNResultBuilder resultBuilder = BaseTopNAlgorithm.makeResultBuilder(
                    DateTimes.utc(bucketInterval.getStartMillis()),
                    query
                );

                if (queryMetrics != null) {
                  queryMetrics.startRecordingScanTime();
                }

                long processedRows = 0;

                while (!cursor.isDone()) {
                  granularizer.setCurrentOffsets(bucketInterval);

                  final int startOffset = granularizer.getStartOffset();
                  final int endOffset = granularizer.getEndOffset();

                  if (endOffset > startOffset) {
                    final int[] ids = dimSelector.getRowVector();
                    final int numRows;

                    if (allIds) {
                      for (int i = startOffset; i < endOffset; i++) {
                        final int id = ids[i];
                        final int position = id * recordSize;
                        if (!used[id]) {
                          used[id] = true;
                          aggregators.init(buffer, position);
                        }
                        positions[i - startOffset] = position;
                      }
                      numRows = endOffset - startOffset;
                    } else {
                      int n = 0;
                      for (int i = startOffset; i < endOffset; i++) {
                        final int id = ids[i];
                        if (id >= idStart && id < idEnd) {
                          final int position = id * recordSize;
                          if (!used[id]) {
                            used[id] = true;
                            aggregators.init(buffer, position);
                          }
                          positions[n] = position;
                          rows[n] = i;
                          n++;
                        }
                      }
                      numRows = n;
                    }

                    if (numRows > 0) {
                      final int[] theRows;
                      if (!allIds) {
                        theRows = rows;
                      } else if (startOffset == 0) {
                        // Rows are 0 to numRows - 1.
                        theRows = null;
                      } else {
                        for (int i = 0; i < numRows; i++) {
                          rows[i] = startOffset + i;
                        }
                        theRows = rows;
                      }

                      aggregators.aggregateVector(buffer, numRows, positions, theRows);
                    }

                    processedRows += endOffset - startOffset;
                  }

                  if (!granularizer.advanceCursorWithinBucket()) {
                    break;
                  }
                }

                // Same order of addEntry calls as PooledTopNAlgorithm: ascending dictionary id.
                for (int id = idStart; id < idEnd; id++) {
                  if (used[id]) {
                    used[id] = false;
                    final int position = id * recordSize;
                    final Object[] vals = new Object[numAggregators];
                    for (int j = 0; j < numAggregators; j++) {
                      vals[j] = aggregators.get(buffer, position, j);
                    }
                    resultBuilder.addEntry(dimSelector.lookupName(id), id, vals);
                  }
                }

                // Release anything that the aggregators hold outside of the buffer before the records are reused.
                aggregators.reset();

                if (queryMetrics != null) {
                  queryMetrics.addProcessedRows(processedRows);
                  queryMetrics.stopRecordingScanTime();
                }

                return resultBuilder.build();
              }
          )
          .withBaggage(closer);
    }
    catch (Throwable t) {
      throw CloseableUtils.closeAndWrapInCatch(t, closer);
    }
  }

  /**
   * Returns the range of dictionary ids, as (start, end exclusive), that can be part of the results. Equivalent to
   * the positions that {@link PooledTopNAlgorithm} does not skip when it processes all of the dictionary in one pass.
   */
  private static Pair<Integer, Integer> computeIdRange(
      final TopNQuery query,
      final DimensionDictionarySelector dimSelector,
      final TopNCursorInspector cursorInspector,
      final int cardinality
  )
  {
    final BaseTopNAlgorithm.BaseArrayProvider<Pair<Integer, Integer>> rangeProvider =
        new BaseTopNAlgorithm.BaseArrayProvider<>(dimSelector, query, cursorInspector)
        {
          @Override
          public Pair<Integer, Integer> build()
          {
            return computeStartEnd(cardinality);
          }
        };

    final Pair<Integer, Integer> range;
    if (query.getDimensionSpec().preservesOrdering()) {
      rangeProvider.ignoreFirstN(0);
      rangeProvider.keepOnlyN(cardinality);
      range = query.getTopNMetricSpec().configureOptimizer(rangeProvider).build();
    } else {
      range = rangeProvider.build();
    }

    // Defensive: never go beyond the dictionary, and never have an inverted range.
    final int end = Math.min(range.rhs, cardinality);
    final int start = Math.min(Math.max(range.lhs, 0), end);
    return Pair.of(start, end);
  }
}
