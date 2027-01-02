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

package org.apache.druid.timeline;

import com.google.common.collect.Lists;
import com.google.common.collect.Ordering;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.timeline.partition.NumberedPartitionChunk;
import org.apache.druid.timeline.partition.OvershadowableInteger;
import org.apache.druid.timeline.partition.PartitionChunk;
import org.apache.druid.timeline.partition.PartitionHolder;
import org.joda.time.DateTimeZone;
import org.joda.time.Interval;
import org.joda.time.chrono.ISOChronology;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Checks {@link VersionedIntervalTimeline#lookup} and {@link VersionedIntervalTimeline#lookupWithIncompletePartitions}
 * against a scan of the whole timeline, over random sequences of additions, removals and lookups, with entries of
 * different versions and granularities that overshadow each other, incomplete partitions and objects without data.
 */
public class VersionedIntervalTimelineLookupRandomizedTest
{
  private static final long START_MILLIS = DateTimes.of("2020-01-01").getMillis();
  private static final long HOUR_MILLIS = TimeUnit.HOURS.toMillis(1);
  private static final long HALF_HOUR_MILLIS = HOUR_MILLIS / 2;
  private static final int NUM_HOURS = 240;
  private static final int NUM_ITERATIONS = 150;
  private static final int NUM_OPERATIONS = 250;
  private static final int NUM_LOOKUPS_PER_OPERATION = 6;

  private static final DateTimeZone[] TIME_ZONES = {
      DateTimeZone.UTC,
      DateTimes.inferTzFromString("America/Los_Angeles"),
      DateTimeZone.forOffsetHours(5)
  };

  private int numNonEmptyCompleteLookups;
  private int numPartialLookupsWithSeveralHolders;
  private int numRejectedOperations;

  /**
   * Hours per time chunk and offset in hours of the time chunk grid, by version. All entries of a version are on the
   * same grid, since a timeline does not accept overlapping entries of the same version. A higher version is not
   * always on a finer grid, so that entries are overshadowed partially, fully, and from both sides.
   */
  private static final int[][] GRID_BY_VERSION = {
      {24, 0},
      {6, 0},
      {1, 0},
      {24, 12},
      {7, 3},
      {1, 0},
      {48, 0},
      {5, 0}
  };

  @ParameterizedTest(name = "skipObjectsWithNoData = {0}")
  @ValueSource(booleans = {false, true})
  public void testLookupMatchesFullScan(final boolean skipObjectsWithNoData)
  {
    for (int iteration = 0; iteration < NUM_ITERATIONS; iteration++) {
      final long seed = 7919L * iteration + (skipObjectsWithNoData ? 1 : 0);
      final Random random = new Random(seed);
      final VersionedIntervalTimeline<String, OvershadowableInteger> timeline =
          new VersionedIntervalTimeline<>(Ordering.natural(), skipObjectsWithNoData);
      final List<AddedChunk> addedChunks = new ArrayList<>();

      for (int operation = 0; operation < NUM_OPERATIONS; operation++) {
        final String description = StringUtils.format("seed[%d], operation[%d]", seed, operation);

        // Removals become more likely as the iteration goes on, so that timelines both grow and shrink.
        if (!addedChunks.isEmpty() && random.nextInt(NUM_OPERATIONS) < operation / 2 + 20) {
          final AddedChunk toRemove = addedChunks.remove(random.nextInt(addedChunks.size()));
          timeline.remove(toRemove.interval, toRemove.version, toRemove.chunk);
        } else {
          final AddedChunk toAdd = randomChunk(random);
          timeline.add(toAdd.interval, toAdd.version, toAdd.chunk);
          addedChunks.removeIf(toAdd::isSameChunk);
          addedChunks.add(toAdd);
        }

        checkLookups(timeline, random, skipObjectsWithNoData, description);
      }
    }

    assertLookupsWereMeaningful();
  }

  /**
   * Like {@link #testLookupMatchesFullScan}, but with entries that are not on a grid, in different time zones or
   * empty, with additions in batches, with removals of chunks that are not in the timeline, and with additions that
   * the timeline rejects part of the way through, such as overlapping entries of the same version.
   */
  @ParameterizedTest(name = "skipObjectsWithNoData = {0}")
  @ValueSource(booleans = {false, true})
  public void testLookupMatchesFullScanWithIrregularEntries(final boolean skipObjectsWithNoData)
  {
    for (int iteration = 0; iteration < NUM_ITERATIONS; iteration++) {
      final long seed = 104729L * iteration + (skipObjectsWithNoData ? 1 : 0);
      final Random random = new Random(seed);
      final VersionedIntervalTimeline<String, OvershadowableInteger> timeline =
          new VersionedIntervalTimeline<>(Ordering.natural(), skipObjectsWithNoData);
      final List<AddedChunk> addedChunks = new ArrayList<>();

      for (int operation = 0; operation < NUM_OPERATIONS; operation++) {
        final String description = StringUtils.format("seed[%d], operation[%d]", seed, operation);

        try {
          final int operationType = random.nextInt(10);
          if (operationType < 3 && !addedChunks.isEmpty()) {
            // Sometimes keep the chunk, so that it is removed again later when it is no longer in the timeline.
            final int index = random.nextInt(addedChunks.size());
            final AddedChunk toRemove = random.nextInt(5) == 0 ? addedChunks.get(index) : addedChunks.remove(index);
            timeline.remove(toRemove.interval, toRemove.version, toRemove.chunk);
          } else if (operationType < 8) {
            final AddedChunk toAdd = randomIrregularChunk(random, addedChunks);
            addedChunks.add(toAdd);
            timeline.add(toAdd.interval, toAdd.version, toAdd.chunk);
          } else {
            final List<VersionedIntervalTimeline.PartitionChunkEntry<String, OvershadowableInteger>> batch =
                new ArrayList<>();
            final int batchSize = 1 + random.nextInt(5);
            for (int i = 0; i < batchSize; i++) {
              final AddedChunk toAdd = randomIrregularChunk(random, addedChunks);
              addedChunks.add(toAdd);
              batch.add(
                  new VersionedIntervalTimeline.PartitionChunkEntry<>(toAdd.interval, toAdd.version, toAdd.chunk)
              );
            }
            timeline.addAll(batch.iterator());
          }
        }
        catch (RuntimeException e) {
          // The timeline rejected the addition, possibly after applying a part of it. Lookups must still be the same
          // as a full scan of whatever is in the timeline now.
          numRejectedOperations++;
        }

        checkLookups(timeline, random, skipObjectsWithNoData, description);
      }
    }

    assertLookupsWereMeaningful();
    Assertions.assertTrue(numRejectedOperations > 0);
  }

  private void checkLookups(
      final VersionedIntervalTimeline<String, OvershadowableInteger> timeline,
      final Random random,
      final boolean skipObjectsWithNoData,
      final String description
  )
  {
    assertSortedAndNotOverlapping(timeline.completePartitionsTimeline, description);
    assertSortedAndNotOverlapping(timeline.incompletePartitionsTimeline, description);

    for (int i = 0; i < NUM_LOOKUPS_PER_OPERATION; i++) {
      final Interval lookupInterval = randomLookupInterval(random, timeline);

      final List<TimelineObjectHolder<String, OvershadowableInteger>> expectedComplete =
          lookupByFullScan(timeline.completePartitionsTimeline, lookupInterval, skipObjectsWithNoData);
      assertHolders(
          expectedComplete,
          timeline.lookup(lookupInterval),
          StringUtils.format("%s, lookup[%s]", description, lookupInterval)
      );

      final List<TimelineObjectHolder<String, OvershadowableInteger>> expectedIncomplete =
          lookupByFullScan(timeline.incompletePartitionsTimeline, lookupInterval, skipObjectsWithNoData);
      assertHolders(
          expectedIncomplete,
          timeline.lookupWithIncompletePartitions(lookupInterval),
          StringUtils.format("%s, lookupWithIncompletePartitions[%s]", description, lookupInterval)
      );

      if (!expectedComplete.isEmpty()) {
        numNonEmptyCompleteLookups++;
      }
      if (expectedIncomplete.size() > 1 && expectedIncomplete.size() < timeline.incompletePartitionsTimeline.size()) {
        numPartialLookupsWithSeveralHolders++;
      }
    }
  }

  /**
   * Guards against changes to the generators that would leave the lookups with nothing to find.
   */
  private void assertLookupsWereMeaningful()
  {
    Assertions.assertTrue(numNonEmptyCompleteLookups > 1000, String.valueOf(numNonEmptyCompleteLookups));
    Assertions.assertTrue(
        numPartialLookupsWithSeveralHolders > 1000,
        String.valueOf(numPartialLookupsWithSeveralHolders)
    );
  }

  private static AddedChunk randomIrregularChunk(final Random random, final List<AddedChunk> addedChunks)
  {
    final Interval interval;
    final String version;
    if (!addedChunks.isEmpty() && random.nextInt(4) == 0) {
      // The same instants as an earlier chunk, possibly with another version or time zone.
      final AddedChunk earlier = addedChunks.get(random.nextInt(addedChunks.size()));
      interval = random.nextInt(4) == 0
                 ? new Interval(
                     earlier.interval.getStartMillis(),
                     earlier.interval.getEndMillis(),
                     ISOChronology.getInstance(TIME_ZONES[random.nextInt(TIME_ZONES.length)])
                 )
                 : earlier.interval;
      version = random.nextBoolean() ? earlier.version : "v" + random.nextInt(5);
    } else {
      // Zero to eight hours long, so some of these are empty, and many overlap each other.
      final int startHalfHour = random.nextInt(60);
      final int numHalfHours = random.nextInt(17);
      interval = new Interval(
          START_MILLIS + startHalfHour * HALF_HOUR_MILLIS,
          START_MILLIS + (startHalfHour + numHalfHours) * HALF_HOUR_MILLIS,
          ISOChronology.getInstance(TIME_ZONES[random.nextInt(TIME_ZONES.length)])
      );
      version = "v" + random.nextInt(5);
    }

    final int numPartitions = 1 + random.nextInt(2);
    final int partitionNum = random.nextInt(numPartitions);
    return new AddedChunk(
        interval,
        version,
        NumberedPartitionChunk.make(
            partitionNum,
            numPartitions,
            newObject(version, partitionNum, random.nextInt(1000), random.nextInt(4) != 0)
        )
    );
  }

  private static AddedChunk randomChunk(final Random random)
  {
    final int versionIndex = random.nextInt(GRID_BY_VERSION.length);
    final int hoursPerChunk = GRID_BY_VERSION[versionIndex][0];
    final int offset = GRID_BY_VERSION[versionIndex][1];
    final int chunkIndex = random.nextInt((NUM_HOURS - offset) / hoursPerChunk);
    final Interval interval = hours(
        offset + chunkIndex * hoursPerChunk,
        offset + (chunkIndex + 1) * hoursPerChunk
    );
    final String version = "v" + versionIndex;

    // The shape of a time chunk of a version is fixed, so that chunks added at different times fit together.
    final int shape = Math.floorMod(Objects.hash(versionIndex, chunkIndex), 7);
    final int numPartitions = shape < 3 ? 1 : (shape < 6 ? 2 : 3);
    final boolean hasData = shape != 2 && shape != 5;
    final int partitionNum = random.nextInt(numPartitions);
    final int value = versionIndex * 1_000_000 + chunkIndex * 100 + partitionNum;

    final OvershadowableInteger object = newObject(version, partitionNum, value, hasData);
    return new AddedChunk(interval, version, NumberedPartitionChunk.make(partitionNum, numPartitions, object));
  }

  private static OvershadowableInteger newObject(
      final String version,
      final int partitionNum,
      final int value,
      final boolean hasData
  )
  {
    if (hasData) {
      return new OvershadowableInteger(version, partitionNum, value);
    } else {
      return new OvershadowableInteger(version, partitionNum, value)
      {
        @Override
        public boolean hasData()
        {
          return false;
        }
      };
    }
  }

  private static Interval randomLookupInterval(
      final Random random,
      final VersionedIntervalTimeline<String, OvershadowableInteger> timeline
  )
  {
    switch (random.nextInt(12)) {
      case 0:
        return Intervals.ETERNITY;
      case 1:
        // Empty interval.
        final long instant = START_MILLIS + random.nextInt(NUM_HOURS * 2) * HALF_HOUR_MILLIS;
        return Intervals.utc(instant, instant);
      case 2:
        // Exactly one of the entries of the timeline, if there is any.
        final List<Interval> keys = new ArrayList<>(timeline.incompletePartitionsTimeline.keySet());
        if (!keys.isEmpty()) {
          return keys.get(random.nextInt(keys.size()));
        }
        // fall through
      case 3:
        // Open towards the start or the end of time.
        final long bound = START_MILLIS + (random.nextInt(NUM_HOURS * 2 + 40) - 20) * HALF_HOUR_MILLIS;
        return random.nextBoolean()
               ? Intervals.utc(Intervals.ETERNITY.getStartMillis(), bound)
               : Intervals.utc(bound, Intervals.ETERNITY.getEndMillis());
      default:
        // Starts and ends on half hours, so that it partially overlaps entries. May be entirely outside the timeline.
        final int startHalfHour = random.nextInt(NUM_HOURS * 2 + 40) - 20;
        final int numHalfHours = 1 + random.nextInt(random.nextBoolean() ? 6 : NUM_HOURS);
        return Intervals.utc(
            START_MILLIS + startHalfHour * HALF_HOUR_MILLIS,
            START_MILLIS + (startHalfHour + numHalfHours) * HALF_HOUR_MILLIS
        );
    }
  }

  /**
   * Looks up the given interval by checking every entry of the timeline, as the reference to compare to.
   */
  private static List<TimelineObjectHolder<String, OvershadowableInteger>> lookupByFullScan(
      final NavigableMap<Interval, VersionedIntervalTimeline<String, OvershadowableInteger>.TimelineEntry> timeline,
      final Interval interval,
      final boolean skipObjectsWithNoData
  )
  {
    final List<TimelineObjectHolder<String, OvershadowableInteger>> holders = new ArrayList<>();
    if (interval.getStartMillis() == interval.getEndMillis()) {
      return holders;
    }

    for (Map.Entry<Interval, VersionedIntervalTimeline<String, OvershadowableInteger>.TimelineEntry> entry
        : timeline.entrySet()) {
      final Interval timelineInterval = entry.getKey();
      final VersionedIntervalTimeline<String, OvershadowableInteger>.TimelineEntry timelineEntry = entry.getValue();
      if ((!skipObjectsWithNoData || timelineEntry.getPartitionHolder().hasData())
          && timelineInterval.overlaps(interval)) {
        holders.add(
            new TimelineObjectHolder<>(
                timelineInterval,
                timelineEntry.getTrueInterval(),
                timelineEntry.getVersion(),
                PartitionHolder.copyWithOnlyVisibleChunks(timelineEntry.getPartitionHolder())
            )
        );
      }
    }

    if (holders.isEmpty()) {
      return holders;
    }

    final TimelineObjectHolder<String, OvershadowableInteger> first = holders.get(0);
    if (interval.overlaps(first.getInterval()) && interval.getStart().isAfter(first.getInterval().getStart())) {
      holders.set(
          0,
          new TimelineObjectHolder<>(
              new Interval(interval.getStart(), first.getInterval().getEnd()),
              first.getTrueInterval(),
              first.getVersion(),
              first.getObject()
          )
      );
    }

    final TimelineObjectHolder<String, OvershadowableInteger> last = holders.get(holders.size() - 1);
    if (interval.overlaps(last.getInterval()) && interval.getEnd().isBefore(last.getInterval().getEnd())) {
      holders.set(
          holders.size() - 1,
          new TimelineObjectHolder<>(
              new Interval(last.getInterval().getStart(), interval.getEnd()),
              last.getTrueInterval(),
              last.getVersion(),
              last.getObject()
          )
      );
    }

    return holders;
  }

  private static void assertHolders(
      final List<TimelineObjectHolder<String, OvershadowableInteger>> expected,
      final List<TimelineObjectHolder<String, OvershadowableInteger>> actual,
      final String description
  )
  {
    Assertions.assertEquals(expected.size(), actual.size(), description);
    for (int i = 0; i < expected.size(); i++) {
      final TimelineObjectHolder<String, OvershadowableInteger> expectedHolder = expected.get(i);
      final TimelineObjectHolder<String, OvershadowableInteger> actualHolder = actual.get(i);
      Assertions.assertEquals(expectedHolder.getInterval(), actualHolder.getInterval(), description);
      Assertions.assertEquals(expectedHolder.getTrueInterval(), actualHolder.getTrueInterval(), description);
      Assertions.assertEquals(expectedHolder.getVersion(), actualHolder.getVersion(), description);
      Assertions.assertEquals(
          Lists.newArrayList(expectedHolder.getObject().payloads()),
          Lists.newArrayList(actualHolder.getObject().payloads()),
          description
      );
    }
  }

  /**
   * The lookup relies on this to find the first entry that overlaps an interval without scanning the timeline.
   */
  private static void assertSortedAndNotOverlapping(
      final NavigableMap<Interval, VersionedIntervalTimeline<String, OvershadowableInteger>.TimelineEntry> timeline,
      final String description
  )
  {
    Interval previous = null;
    for (Interval interval : timeline.keySet()) {
      Assertions.assertTrue(interval.getStartMillis() < interval.getEndMillis(), description);
      if (previous != null) {
        Assertions.assertTrue(previous.getEndMillis() <= interval.getStartMillis(), description);
      }
      previous = interval;
    }
  }

  private static Interval hours(final int fromHour, final int toHour)
  {
    return Intervals.utc(START_MILLIS + fromHour * HOUR_MILLIS, START_MILLIS + toHour * HOUR_MILLIS);
  }

  private static class AddedChunk
  {
    private final Interval interval;
    private final String version;
    private final PartitionChunk<OvershadowableInteger> chunk;

    private AddedChunk(
        final Interval interval,
        final String version,
        final PartitionChunk<OvershadowableInteger> chunk
    )
    {
      this.interval = interval;
      this.version = version;
      this.chunk = chunk;
    }

    private boolean isSameChunk(final AddedChunk other)
    {
      return interval.equals(other.interval)
             && version.equals(other.version)
             && chunk.getChunkNumber() == other.chunk.getChunkNumber();
    }
  }
}
