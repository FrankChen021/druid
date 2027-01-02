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

package org.apache.druid.msq.statistics;

import com.google.common.collect.ImmutableList;
import it.unimi.dsi.fastutil.objects.Object2LongRBTreeMap;
import org.apache.druid.frame.key.ClusterBy;
import org.apache.druid.frame.key.ClusterByPartition;
import org.apache.druid.frame.key.ClusterByPartitions;
import org.apache.druid.frame.key.KeyColumn;
import org.apache.druid.frame.key.KeyOrder;
import org.apache.druid.frame.key.RowKey;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.TreeMap;

public class DistinctKeyCollectorTest
{
  private final ClusterBy clusterBy = new ClusterBy(ImmutableList.of(new KeyColumn("x", KeyOrder.ASCENDING)), 0);
  private final RowSignature signature = RowSignature.builder().add("x", ColumnType.LONG).build();
  private final Comparator<RowKey> comparator = clusterBy.keyComparator(signature);
  private final int numKeys = 100_000;

  @Test
  public void test_empty()
  {
    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        Collections.emptyList(),
        comparator,
        (testName, collector) -> {
          Assertions.assertTrue(collector.isEmpty());
          Assertions.assertThrows(NoSuchElementException.class, collector::minKey);
          Assertions.assertEquals(0, collector.estimatedTotalWeight(), testName);
          Assertions.assertEquals(
              ClusterByPartitions.oneUniversalPartition(),
              collector.generatePartitionsWithTargetWeight(1000)
          );
        }
    );
  }

  @Test
  public void test_sequentialKeys_unweighted()
  {
    final List<Pair<RowKey, Integer>> keyWeights = KeyCollectorTestUtils.sequentialKeys(numKeys);

    final NavigableMap<RowKey, List<Integer>> sortedKeyWeights =
        ClusterByStatisticsCollectorImplTest.computeSortedKeyWeightsFromWeightedKeys(keyWeights, comparator);

    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        keyWeights,
        comparator,
        (testName, collector) -> {
          Assertions.assertEquals(numKeys, collector.estimatedTotalWeight(), numKeys * 0.05);
          verifyCollector(collector, clusterBy, comparator, sortedKeyWeights);
        }
    );
  }

  @Test
  public void test_single_key_addition()
  {
    DistinctKeyCollector distinctKeyCollector = new DistinctKeyCollector(
        clusterBy.keyComparator(signature),
        new Object2LongRBTreeMap<>(comparator),
        2
    );
    List<Pair<RowKey, Integer>> pairs = KeyCollectorTestUtils.sequentialKeys(2);

    distinctKeyCollector.add(pairs.get(1).lhs, pairs.get(1).rhs);
    distinctKeyCollector.downSample();
    distinctKeyCollector.add(pairs.get(0).lhs, pairs.get(0).rhs);
  }

  @Test
  public void test_add_keepsFirstWeightOfEachKey()
  {
    final Random random = new Random(0);
    final List<Pair<RowKey, Integer>> distinctKeys = KeyCollectorTestUtils.sequentialKeys(1000);
    final DistinctKeyCollector collector = DistinctKeyCollectorFactory.create(clusterBy, signature).newKeyCollector();
    final NavigableMap<RowKey, Long> expected = new TreeMap<>(comparator);

    for (int i = 0; i < 10_000; i++) {
      final RowKey key = distinctKeys.get(random.nextInt(distinctKeys.size())).lhs;
      final long weight = 1 + random.nextInt(3);
      collector.add(key, weight);
      expected.putIfAbsent(key, weight);
    }

    assertRetainedKeys(expected, collector);
    Assertions.assertEquals(
        expected.values().stream().mapToLong(Long::longValue).sum(),
        collector.estimatedTotalWeight()
    );
    Assertions.assertEquals(
        expected.keySet().stream().mapToLong(RowKey::estimatedObjectSizeBytes).sum(),
        collector.estimatedRetainedBytes()
    );
  }

  @Test
  public void test_addAll_intoEmptyCollector_copiesKeys()
  {
    final DistinctKeyCollectorFactory factory = DistinctKeyCollectorFactory.create(clusterBy, signature);
    final List<Pair<RowKey, Integer>> keys = KeyCollectorTestUtils.sequentialKeys(numKeys);
    final RowKey minKey = keys.get(0).lhs;
    final DistinctKeyCollector source = factory.newKeyCollector();
    for (int i = 1; i < numKeys; i++) {
      source.add(keys.get(i).lhs, 1 + i % 5);
    }
    while (source.getSpaceReductionFactor() == 0) {
      Assertions.assertTrue(source.downSample());
    }

    final DistinctKeyCollector target = factory.newKeyCollector();
    target.addAll(source);
    assertRetainedKeys(source.getRetainedKeys(), target);
    Assertions.assertEquals(source.getSpaceReductionFactor(), target.getSpaceReductionFactor());
    Assertions.assertEquals(source.getMaxBytes(), target.getMaxBytes());
    Assertions.assertEquals(source.estimatedTotalWeight(), target.estimatedTotalWeight());

    // Later changes to one collector must not affect the other.
    final Map<RowKey, Long> sourceKeys = new LinkedHashMap<>(source.getRetainedKeys());
    target.add(minKey, 6);
    Assertions.assertEquals(minKey, target.minKey());
    Assertions.assertEquals(keys.get(1).lhs, source.minKey());
    assertRetainedKeys(sourceKeys, source);
  }

  @Test
  public void test_snapshot_roundTrip()
  {
    final DistinctKeyCollectorFactory factory = DistinctKeyCollectorFactory.create(clusterBy, signature);
    final DistinctKeyCollector collector = factory.newKeyCollector();
    int weight = 0;
    for (final Pair<RowKey, Integer> key : KeyCollectorTestUtils.uniformRandomKeys(numKeys)) {
      collector.add(key.lhs, 1 + weight++ % 5);
    }
    while (collector.getSpaceReductionFactor() == 0) {
      Assertions.assertTrue(collector.downSample());
    }

    final DistinctKeyCollector copy = factory.fromSnapshot(factory.toSnapshot(collector));
    assertRetainedKeys(collector.getRetainedKeys(), copy);
    Assertions.assertEquals(collector.getSpaceReductionFactor(), copy.getSpaceReductionFactor());
    Assertions.assertEquals(collector.estimatedTotalWeight(), copy.estimatedTotalWeight());
    Assertions.assertEquals(
        collector.generatePartitionsWithTargetWeight(1000),
        copy.generatePartitionsWithTargetWeight(1000)
    );
  }

  @Test
  public void test_uniformRandomKeys_unweighted()
  {
    final List<Pair<RowKey, Integer>> keyWeights = KeyCollectorTestUtils.uniformRandomKeys(numKeys);
    final NavigableMap<RowKey, List<Integer>> sortedKeyWeights =
        ClusterByStatisticsCollectorImplTest.computeSortedKeyWeightsFromWeightedKeys(keyWeights, comparator);

    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        keyWeights,
        comparator,
        (testName, collector) -> {
          Assertions.assertEquals(
              sortedKeyWeights.size(),
              collector.estimatedTotalWeight(),
              sortedKeyWeights.size() * 0.05,
              testName
          );
          verifyCollector(collector, clusterBy, comparator, sortedKeyWeights);
        }
    );
  }

  @Test
  public void test_generateWithNegativeTargetWeight_throwsException()
  {
    Assertions.assertThrows(IllegalArgumentException.class, () -> {
      DistinctKeyCollector distinctKeyCollector = DistinctKeyCollectorFactory.create(clusterBy, signature).newKeyCollector();
      distinctKeyCollector.generatePartitionsWithTargetWeight(-1);
    });
  }

  @Test
  public void test_uniformRandomKeys_unweighted_downSampledToOneKey()
  {
    final List<Pair<RowKey, Integer>> keyWeights = KeyCollectorTestUtils.uniformRandomKeys(numKeys);
    final RowKey finalMinKey =
        ClusterByStatisticsCollectorImplTest.computeSortedKeyWeightsFromWeightedKeys(keyWeights, comparator).firstKey();

    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        keyWeights,
        comparator,
        (testName, collector) -> {
          while (collector.downSample()) {
            // Intentionally empty loop body.
          }

          Assertions.assertTrue(DistinctKeyCollector.SMALLEST_MAX_BYTES >= collector.getMaxBytes());
          Assertions.assertTrue(
              (int) collector.estimatedRetainedBytes() <= DistinctKeyCollector.SMALLEST_MAX_BYTES,
              testName
          );

          // Don't use verifyCollector, since this collector is downsampled so aggressively that it can't possibly
          // hope to pass those tests. Grade on a curve.
          final ClusterByPartitions partitions = collector.generatePartitionsWithTargetWeight(10_000);
          ClusterByStatisticsCollectorImplTest.verifyPartitionsCoverKeySpace(
              testName,
              partitions,
              finalMinKey,
              comparator
          );
        }
    );
  }

  @Test
  public void test_nonUniformRandomKeys_unweighted()
  {
    final List<Pair<RowKey, Integer>> keyWeights = KeyCollectorTestUtils.nonUniformRandomKeys(numKeys);
    final NavigableMap<RowKey, List<Integer>> sortedKeyWeights =
        ClusterByStatisticsCollectorImplTest.computeSortedKeyWeightsFromWeightedKeys(keyWeights, comparator);

    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        keyWeights,
        comparator,
        (testName, collector) -> {
          Assertions.assertEquals(
              sortedKeyWeights.size(),
              collector.estimatedTotalWeight(),
              sortedKeyWeights.size() * 0.05
          );
          verifyCollector(collector, clusterBy, comparator, sortedKeyWeights);
        }
    );
  }

  @Test
  public void test_uniformRandomKeys_barbellWeighted()
  {
    final List<Pair<RowKey, Integer>> keyWeights =
        KeyCollectorTestUtils.uniformRandomBarbellWeightedKeys(numKeys);
    final NavigableMap<RowKey, List<Integer>> sortedKeyWeights =
        ClusterByStatisticsCollectorImplTest.computeSortedKeyWeightsFromWeightedKeys(keyWeights, comparator);

    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        keyWeights,
        comparator,
        (testName, collector) -> {
          Assertions.assertEquals(
              ClusterByStatisticsCollectorImplTest.totalWeight(
                  sortedKeyWeights,
                  new ClusterByPartition(null, null),
                  true
              ),
              collector.estimatedTotalWeight(),
              sortedKeyWeights.size() * 0.05
          );
          verifyCollector(collector, clusterBy, comparator, sortedKeyWeights);
        }
    );
  }

  @Test
  public void test_uniformRandomKeys_inverseBarbellWeighted()
  {
    final List<Pair<RowKey, Integer>> keyWeights =
        KeyCollectorTestUtils.uniformRandomInverseBarbellWeightedKeys(numKeys);
    final NavigableMap<RowKey, List<Integer>> sortedKeyWeights =
        ClusterByStatisticsCollectorImplTest.computeSortedKeyWeightsFromWeightedKeys(keyWeights, comparator);

    KeyCollectorTestUtils.doTest(
        DistinctKeyCollectorFactory.create(clusterBy, signature),
        keyWeights,
        comparator,
        (testName, collector) -> {
          Assertions.assertEquals(
              ClusterByStatisticsCollectorImplTest.totalWeight(
                  sortedKeyWeights,
                  new ClusterByPartition(null, null),
                  true
              ),
              collector.estimatedTotalWeight(),
              sortedKeyWeights.size() * 0.05
          );
          verifyCollector(collector, clusterBy, comparator, sortedKeyWeights);
        }
    );
  }

  /**
   * Checks keys, their order, and their weights.
   */
  private static void assertRetainedKeys(final Map<RowKey, Long> expected, final DistinctKeyCollector collector)
  {
    Assertions.assertEquals(
        new ArrayList<>(expected.entrySet()),
        new ArrayList<>(collector.getRetainedKeys().entrySet())
    );
  }

  private static void verifyCollector(
      final DistinctKeyCollector collector,
      final ClusterBy clusterBy,
      final Comparator<RowKey> comparator,
      final NavigableMap<RowKey, List<Integer>> sortedKeyWeights
  )
  {
    Assertions.assertTrue((int) collector.estimatedRetainedBytes() < collector.getMaxBytes());

    KeyCollectorTestUtils.verifyCollector(
        collector,
        clusterBy,
        comparator,
        sortedKeyWeights
    );
  }
}
