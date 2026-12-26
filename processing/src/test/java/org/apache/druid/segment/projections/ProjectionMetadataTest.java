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

package org.apache.druid.segment.projections;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

class ProjectionMetadataTest
{
  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();

  @Test
  void testSerde() throws JsonProcessingException
  {
    ProjectionMetadata spec = new ProjectionMetadata(
        12345,
        new AggregateProjectionSchema(
            "some_projection",
            "time",
            new EqualityFilter("a", ColumnType.STRING, "a", null),
            VirtualColumns.create(
                Granularities.toVirtualColumn(Granularities.HOUR, "time")
            ),
            Arrays.asList("a", "b", "time", "c", "d"),
            new AggregatorFactory[]{
                new CountAggregatorFactory("count"),
                new LongSumAggregatorFactory("e", "e")
            },
            Arrays.asList(
                OrderBy.ascending("a"),
                OrderBy.ascending("b"),
                OrderBy.ascending("time"),
                OrderBy.ascending("c"),
                OrderBy.ascending("d")
            )
        )
    );
    Assertions.assertEquals(
        spec,
        JSON_MAPPER.readValue(JSON_MAPPER.writeValueAsString(spec), ProjectionMetadata.class)
    );
  }

  @Test
  void testSerdeWithMinMaxTime() throws JsonProcessingException
  {
    final ProjectionMetadata spec = new ProjectionMetadata(
        12345,
        new AggregateProjectionSchema(
            "some_projection",
            "time",
            null,
            VirtualColumns.EMPTY,
            Arrays.asList("a", "time"),
            new AggregatorFactory[]{new CountAggregatorFactory("count")},
            Arrays.asList(OrderBy.ascending("a"), OrderBy.ascending("time"))
        ),
        1_700_000_000_000L,
        1_700_000_999_999L
    );
    final ProjectionMetadata roundTripped = JSON_MAPPER.readValue(
        JSON_MAPPER.writeValueAsString(spec),
        ProjectionMetadata.class
    );
    Assertions.assertEquals(spec, roundTripped);
    Assertions.assertEquals(Long.valueOf(1_700_000_000_000L), roundTripped.getMinTime());
    Assertions.assertEquals(Long.valueOf(1_700_000_999_999L), roundTripped.getMaxTime());
  }

  @Test
  void testInterningKeepsRowCountsOfClusterGroups() throws JsonProcessingException
  {
    // Two segments with the same clustering values, but with different row counts.
    final ProjectionMetadata first = clusteredMetadata(2, 2);
    final ProjectionMetadata second = clusteredMetadata(5, 1);
    Assertions.assertEquals(List.of(2, 2), getGroupRowCounts(first));
    Assertions.assertEquals(List.of(5, 1), getGroupRowCounts(second));

    final ProjectionMetadata roundTripped = JSON_MAPPER.readValue(
        JSON_MAPPER.writeValueAsString(second),
        ProjectionMetadata.class
    );
    Assertions.assertEquals(List.of(5, 1), getGroupRowCounts(roundTripped));
    // Schemas that are really equal still share one object.
    Assertions.assertSame(second.getSchema(), roundTripped.getSchema());
  }

  @Test
  void testEqualsAndHashcode()
  {
    EqualsVerifier.forClass(ProjectionMetadata.class).usingGetClass().verify();
  }

  /**
   * Metadata of a segment that is clustered by tenant, with one group each for acme and globex.
   */
  private static ProjectionMetadata clusteredMetadata(int acmeRows, int globexRows)
  {
    return new ProjectionMetadata(
        acmeRows + globexRows,
        new ClusteredValueGroupsBaseTableSchema(
            VirtualColumns.EMPTY,
            List.of("tenant", ColumnHolder.TIME_COLUMN_NAME),
            List.of(OrderBy.ascending("tenant"), OrderBy.ascending(ColumnHolder.TIME_COLUMN_NAME)),
            RowSignature.builder().add("tenant", ColumnType.STRING).build(),
            null,
            new ClusteringDictionaries(List.of("acme", "globex"), null, null, null),
            List.of(
                new TableClusterGroupSpec(List.of(0), acmeRows),
                new TableClusterGroupSpec(List.of(1), globexRows)
            )
        )
    );
  }

  private static List<Integer> getGroupRowCounts(ProjectionMetadata metadata)
  {
    return ((ClusteredValueGroupsBaseTableSchema) metadata.getSchema())
        .getClusterGroups()
        .stream()
        .map(TableClusterGroupSpec::getNumRows)
        .toList();
  }
}
