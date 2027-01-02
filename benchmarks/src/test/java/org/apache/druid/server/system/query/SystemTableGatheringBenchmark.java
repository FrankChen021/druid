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

package org.apache.druid.server.system.query;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.google.common.collect.Iterables;
import org.apache.druid.client.DirectDruidClient;
import org.apache.druid.client.DirectDruidClientFactory;
import org.apache.druid.client.DruidServer;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.NaiveSortOperatorFactory;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.rpc.indexing.NoopOverlordClient;
import org.apache.druid.segment.InlineSegmentWrangler;
import org.apache.druid.segment.MapSegmentWrangler;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.segment.join.JoinableFactoryWrapper;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.security.SensitiveProperties;
import org.apache.druid.server.system.table.ServerPropertiesTableDataProvider;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableSegmentWrangler;
import org.apache.druid.utils.RuntimeInfo;
import org.easymock.EasyMock;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Measures the Broker's work for native queries on {@code sys.server_properties}, whose rows it gathers from every
 * service, and prints the rows and bytes that the services send for one query.
 *
 * <p>Each service's response is computed by the real table provider and Scan engine, and serialized to Smile, once per
 * node scan during setup. A measured query deserializes the responses and runs on the gathered rows. So the times leave
 * out the network and the scans on the services, which run in parallel on a real cluster.</p>
 */
@State(Scope.Benchmark)
@Fork(
    value = 1,
    jvmArgsAppend = {
        "-Xmx4g",
        "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED"
    }
)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 10, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class SystemTableGatheringBenchmark
{
  private static final int PROPERTIES_PER_SERVICE = 300;
  private static final String FILTERED_PROPERTY = "druid.property.7";

  private static final ServerPropertiesTableDescriptor DESCRIPTOR = new ServerPropertiesTableDescriptor();
  private static final Map<String, SystemTableDescriptor> DESCRIPTORS = Map.of(DESCRIPTOR.getTableName(), DESCRIPTOR);
  private static final SystemTableDataSource TABLE = new SystemTableDataSource(DESCRIPTOR.getTableName());

  private static final JoinableFactoryWrapper JOINABLE_FACTORY =
      new JoinableFactoryWrapper(QueryStackTests.makeJoinableFactoryFromDefault(null, null, null));

  public enum Workload
  {
    /**
     * Compares one property of each service with another property of the same service:
     *
     * <pre>{@code
     * SELECT l.service_name, l."value", r."value"
     * FROM sys.server_properties l
     * JOIN (SELECT server, "value" FROM sys.server_properties WHERE property = '...') r ON l.server = r.server
     * WHERE l.property = '...'
     * }</pre>
     */
    JOIN_WITH_LEFT_FILTER {
      @Override
      Query<?> makeQuery()
      {
        return scan(join(), propertyIs(FILTERED_PROPERTY), "service_name", "value", "j0.value");
      }

      @Override
      int expectedRows(final int numServices)
      {
        return numServices;
      }
    },
    /**
     * Counts the properties of each service, reading two columns of the left table and all of its rows:
     *
     * <pre>{@code
     * SELECT l.service_name, COUNT(*)
     * FROM sys.server_properties l
     * JOIN (SELECT server, "value" FROM sys.server_properties WHERE property = '...') r ON l.server = r.server
     * GROUP BY l.service_name
     * }</pre>
     */
    JOIN_WITHOUT_LEFT_FILTER {
      @Override
      Query<?> makeQuery()
      {
        return GroupByQuery.builder()
                           .setDataSource(join())
                           .setInterval(Intervals.ETERNITY)
                           .setGranularity(Granularities.ALL)
                           .setDimensions(new DefaultDimensionSpec("service_name", "d0"))
                           .setAggregatorSpecs(new CountAggregatorFactory("a0"))
                           .build();
      }

      @Override
      int expectedRows(final int numServices)
      {
        return 1;
      }
    },
    /**
     * Sorts one property of each service by its value:
     *
     * <pre>{@code
     * SELECT service_name, "value" FROM sys.server_properties WHERE property = '...' ORDER BY "value"
     * }</pre>
     */
    ORDER_BY_WITH_FILTER {
      @Override
      Query<?> makeQuery()
      {
        return sort(scan(TABLE, propertyIs(FILTERED_PROPERTY), "service_name", "value"), "value");
      }

      @Override
      int expectedRows(final int numServices)
      {
        return numServices;
      }
    },
    /**
     * Sorts every row, reading two columns:
     *
     * <pre>{@code
     * SELECT property, "value" FROM sys.server_properties ORDER BY "value"
     * }</pre>
     */
    ORDER_BY_WITHOUT_FILTER {
      @Override
      Query<?> makeQuery()
      {
        return sort(scan(TABLE, null, "property", "value"), "value");
      }

      @Override
      int expectedRows(final int numServices)
      {
        return numServices * PROPERTIES_PER_SERVICE;
      }
    },
    /**
     * {@link #JOIN_WITH_LEFT_FILTER} with {@code ORDER BY l."value"}.
     */
    JOIN_WITH_LEFT_FILTER_AND_ORDER_BY {
      @Override
      Query<?> makeQuery()
      {
        return sort(scan(join(), propertyIs(FILTERED_PROPERTY), "service_name", "value", "j0.value"), "value");
      }

      @Override
      int expectedRows(final int numServices)
      {
        return numServices;
      }
    };

    abstract Query<?> makeQuery();

    abstract int expectedRows(int numServices);
  }

  @Param({"10", "100"})
  private int numServices;

  @Param
  private Workload workload;

  private final Closer closer = Closer.create();
  private final ObjectMapper smileMapper = new DefaultObjectMapper(new SmileFactory(), null);
  /**
   * The response of each service to each node scan it was sent. Only setup adds to it.
   */
  private final Map<NodeScan, byte[]> responses = new HashMap<>();
  private QueryRunnerFactoryConglomerate conglomerate;
  private SystemTableGatheringQuerySegmentWalker walker;
  private Query<?> query;
  private long rowsReceived;
  private long bytesReceived;

  private record NodeScan(String host, DimFilter filter, List<String> columns)
  {
  }

  @Setup(Level.Trial)
  public void setup()
  {
    conglomerate = QueryStackTests.createQueryRunnerFactoryConglomerate(closer);
    final Map<String, SystemTableSegmentWrangler> services = new HashMap<>();
    final List<SystemTableNode> nodes = new ArrayList<>();
    for (int i = 0; i < numServices; i++) {
      final DruidNode node = new DruidNode("druid/historical", "host" + i, false, 8083, null, true, false);
      services.put(node.getHostAndPortToUse(), makeService(node));
      final SystemTableNode systemTableNode =
          new SystemTableNode(new DiscoveryDruidNode(node, NodeRole.HISTORICAL, Map.of()));
      systemTableNode.addNodeRole(NodeRole.HISTORICAL);
      nodes.add(systemTableNode);
    }

    final SpecificSegmentsQuerySegmentWalker brokerWalker = closer.register(
        SpecificSegmentsQuerySegmentWalker.createWalker(
            QueryStackTests.injectorWithLookup(),
            conglomerate,
            new MapSegmentWrangler(Map.of(InlineDataSource.class, new InlineSegmentWrangler())),
            JOINABLE_FACTORY,
            QueryStackTests.DEFAULT_NOOP_SCHEDULER
        )
    );
    final SystemTableQueryClient queryClient = new SystemTableQueryClient(
        new SystemTableNodeLocator(EasyMock.mock(DruidNodeDiscoveryProvider.class), new NoopOverlordClient())
        {
          @Override
          List<SystemTableNode> locate(final SystemTableDescriptor descriptor, final Query<?> nodeQuery)
          {
            return nodes;
          }
        },
        new DirectDruidClientFactory(null, conglomerate, null, smileMapper, null, new RuntimeInfo())
        {
          @Override
          public DirectDruidClient makeDirectClient(final DruidServer server)
          {
            return new ServiceClient(server.getHost(), services.get(server.getHost()));
          }
        },
        QueryStackTests.DEFAULT_NOOP_SCHEDULER,
        new MapSegmentWrangler(Map.of()),
        conglomerate,
        DESCRIPTORS,
        new ServerConfig(),
        new DruidNode("druid/broker", "broker", false, 8082, null, true, false)
    );
    walker = new SystemTableGatheringQuerySegmentWalker(brokerWalker, queryClient, new ServerConfig());
    query = authorizeAndGather(workload.makeQuery().withId("benchmark"));

    final int numRows = runQuery();
    if (numRows != workload.expectedRows(numServices)) {
      throw DruidException.defensive("Expected [%s] rows, got [%s]", workload.expectedRows(numServices), numRows);
    }
    System.out.println(
        StringUtils.format(
            "services[%d] workload[%s]: services sent rows[%,d] bytes[%,d]",
            numServices,
            workload,
            rowsReceived,
            bytesReceived
        )
    );
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException
  {
    closer.close();
  }

  @Benchmark
  public void query(final Blackhole blackhole)
  {
    blackhole.consume(runQuery());
  }

  /**
   * Runs the query as the Broker does, and returns the number of result rows.
   */
  private int runQuery()
  {
    return countRows(query);
  }

  private <T> int countRows(final Query<T> query)
  {
    final List<T> results = walker.getQueryRunnerForIntervals(query, query.getIntervals())
                                  .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                                  .toList();
    return results.stream()
                  .mapToInt(result -> result instanceof ScanResultValue scan ? ((List<?>) scan.getEvents()).size() : 1)
                  .sum();
  }

  /**
   * Returns the table as one service serves it, with values of about 30 characters.
   */
  private static SystemTableSegmentWrangler makeService(final DruidNode node)
  {
    final Properties properties = new Properties();
    for (int i = 0; i < PROPERTIES_PER_SERVICE; i++) {
      properties.setProperty("druid.property." + i, node.getHost() + "-value-of-the-property-" + i);
    }
    return new SystemTableSegmentWrangler(
        Map.of(
            DESCRIPTOR.getTableName(),
            new ServerPropertiesTableDataProvider(
                node,
                Set.of(NodeRole.HISTORICAL),
                properties,
                new SensitiveProperties(null, null)
            )
        ),
        DESCRIPTORS
    );
  }

  /**
   * Does what the Broker does to a query before it runs: authorizes its system tables, here for every row, and has
   * their rows gathered from every service.
   */
  private static <T> Query<T> authorizeAndGather(final Query<T> query)
  {
    return query.withDataSource(authorizeAndGather(query.getDataSource()));
  }

  private static DataSource authorizeAndGather(final DataSource dataSource)
  {
    if (dataSource instanceof SystemTableDataSource systemTable) {
      return systemTable.withAccess(SystemTableAccess.ALL_ROWS).withScope(SystemTableDataSource.Scope.CLUSTER);
    }
    return dataSource.withChildren(
        dataSource.getChildren().stream().map(SystemTableGatheringBenchmark::authorizeAndGather).toList()
    );
  }

  private static DataSource join()
  {
    return JoinDataSource.create(
        TABLE,
        new QueryDataSource(scan(TABLE, propertyIs("druid.property.1"), "server", "value")),
        "j0.",
        "(\"server\" == \"j0.server\")",
        JoinType.INNER,
        null,
        ExprMacroTable.nil(),
        JOINABLE_FACTORY,
        JoinAlgorithm.BROADCAST
    );
  }

  private static DimFilter propertyIs(final String property)
  {
    return new EqualityFilter("property", ColumnType.STRING, property, null);
  }

  private static ScanQuery scan(final DataSource dataSource, @Nullable final DimFilter filter, final String... columns)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(dataSource)
                 .eternityInterval()
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                 .filters(filter)
                 .columns(columns)
                 .columnTypes(List.of(columns).stream().map(column -> ColumnType.STRING).toList())
                 .build();
  }

  /**
   * Returns the query that native SQL plans for the scan with an {@code ORDER BY} on the column.
   */
  private static Query<?> sort(final ScanQuery scan, final String column)
  {
    return new WindowOperatorQuery(
        new QueryDataSource(scan),
        scan.getQuerySegmentSpec(),
        Map.of(),
        scan.getRowSignature(),
        List.of(new NaiveSortOperatorFactory(List.of(ColumnWithDirection.ascending(column)))),
        null
    );
  }

  /**
   * Answers node scans in place of a service.
   */
  private class ServiceClient extends DirectDruidClient<ScanResultValue>
  {
    private final String host;
    private final SystemTableSegmentWrangler service;

    private ServiceClient(final String host, final SystemTableSegmentWrangler service)
    {
      super(conglomerate, null, smileMapper, null, "http", host, null, null);
      this.host = host;
      this.service = service;
    }

    @Override
    public Sequence<ScanResultValue> run(
        final QueryPlus<ScanResultValue> queryPlus,
        final ResponseContext responseContext
    )
    {
      final ScanQuery nodeQuery = (ScanQuery) queryPlus.getQuery();
      final byte[] response = responses.computeIfAbsent(
          new NodeScan(host, nodeQuery.getFilter(), nodeQuery.getColumns()),
          nodeScan -> respond(nodeQuery)
      );
      try {
        return Sequences.simple(smileMapper.readValue(response, new TypeReference<List<ScanResultValue>>() {}));
      }
      catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private byte[] respond(final ScanQuery nodeQuery)
    {
      final ScanQuery localQuery = nodeQuery.withDataSource(
          ((SystemTableDataSource) nodeQuery.getDataSource()).withAccess(SystemTableAccess.ALL_ROWS)
                                                             .withScope(SystemTableDataSource.Scope.LOCAL)
      );
      final Segment segment = Iterables.getOnlyElement(
          service.getSegmentsForIntervals(localQuery.getDataSource(), localQuery.getIntervals())
      );
      final ResponseContext responseContext = ResponseContext.createEmpty();
      responseContext.putTimeoutTime(Long.MAX_VALUE);
      final List<ScanResultValue> results = conglomerate.findFactory(localQuery)
                                                        .createRunner(segment)
                                                        .run(QueryPlus.wrap(localQuery), responseContext)
                                                        .toList();
      try {
        final byte[] response = smileMapper.writeValueAsBytes(results);
        results.forEach(result -> rowsReceived += ((List<?>) result.getEvents()).size());
        bytesReceived += response.length;
        return response;
      }
      catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
