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

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.DimFilters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.query.operator.ScanOperatorFactory;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.union.UnionQuery;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.JoinPrefixUtils;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDescriptor;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;

/**
 * Decides which rows and columns of system tables the Broker fetches from the services that serve them.
 *
 * <p>{@link SystemTableQueryClient} uses it to run a query, and {@code EXPLAIN PLAN FOR} uses it to show the Scans
 * that the Broker would send, without sending them.</p>
 */
public class SystemTableFetchPlanner
{
  private final Map<String, SystemTableDescriptor> tableDescriptors;

  public SystemTableFetchPlanner(final Map<String, SystemTableDescriptor> tableDescriptors)
  {
    this.tableDescriptors = tableDescriptors;
  }

  /**
   * Returns the query with each system table that is fetched from other services replaced by the Scan that fetches it,
   * as a subquery. This is for {@code EXPLAIN PLAN FOR}: to run the query, {@link SystemTableQueryClient} replaces the
   * tables with the fetched rows instead. The table in each Scan says which services the Scan is sent to.
   *
   * <p>Tables that the Broker reads by itself are left as they are, and so are tables without a descriptor, which can't
   * be queried.</p>
   */
  public Query<?> explain(final Query<?> query)
  {
    // SQL gives the tables this scope only when it runs the query.
    final Query<?> clusterQuery = query.withDataSource(
        SystemTableDataSource.withScope(query.getDataSource(), SystemTableDataSource.Scope.CLUSTER)
    );
    return query.withDataSource(
        replaceFetchedTables(
            clusterQuery,
            (innerQuery, outerQuery) -> innerQuery,
            (systemTable, owningQuery) -> {
              final SystemTableDescriptor descriptor = tableDescriptors.get(systemTable.getTable());
              if (descriptor == null) {
                return systemTable;
              }
              final ScanQuery fetchScan = makeFetchScan(systemTable, descriptor, owningQuery);
              return new QueryDataSource(fetchScan.withDataSource(withFetchTarget(systemTable, descriptor)));
            }
        )
    );
  }

  private static SystemTableDataSource withFetchTarget(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor
  )
  {
    // Sort the roles, since the order of the set can differ each time.
    final List<String> nodeRoles = descriptor.getNodeRoles().stream().map(NodeRole::getJsonName).sorted().toList();
    return dataSource.withFetchTarget(nodeRoles, descriptor.getTargetNodes().name());
  }

  /**
   * Returns the Scan that fetches a system table from each service for {@code owningQuery}, the innermost query that
   * reads the table. It has the context of that query.
   */
  static ScanQuery makeFetchScan(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor,
      final Query<?> owningQuery
  )
  {
    final Query<?> leafQuery = toLeafScan(owningQuery);
    return Druids.newScanQueryBuilder()
                 .dataSource(dataSource)
                 .eternityInterval()
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                 .limit(Long.MAX_VALUE)
                 .filters(getNodeScanFilter(dataSource, descriptor, leafQuery))
                 .columns(getNodeScanColumns(dataSource, descriptor, leafQuery))
                 .context(owningQuery.getContext())
                 .build();
  }

  /**
   * Returns the datasource of the query with each system table that is fetched from other services replaced.
   *
   * @param limiter  returns its first argument, a query inside its second argument, with the limits of the second
   * @param replacer returns the replacement of a table, given the table and the innermost query that reads it
   */
  DataSource replaceFetchedTables(
      final Query<?> query,
      final BinaryOperator<Query<?>> limiter,
      final BiFunction<SystemTableDataSource, Query<?>, DataSource> replacer
  )
  {
    return replaceFetchedTables(query.getDataSource(), query, limiter, replacer);
  }

  private DataSource replaceFetchedTables(
      final DataSource dataSource,
      final Query<?> owningQuery,
      final BinaryOperator<Query<?>> limiter,
      final BiFunction<SystemTableDataSource, Query<?>, DataSource> replacer
  )
  {
    if (dataSource instanceof SystemTableDataSource systemTableDataSource) {
      if (systemTableDataSource.getScope() != SystemTableDataSource.Scope.CLUSTER) {
        return systemTableDataSource;
      }
      final SystemTableDescriptor descriptor = tableDescriptors.get(systemTableDataSource.getTable());
      if (descriptor != null && descriptor.isLocalOnly()) {
        // This Broker serves the whole table, so read its own rows rather than gathering them from every service.
        return systemTableDataSource.withScope(SystemTableDataSource.Scope.LOCAL);
      }
      return replacer.apply(systemTableDataSource, owningQuery);
    }

    final Query<?> childOwningQuery;
    final DataSource resolvedParent;
    if (dataSource instanceof QueryDataSource queryDataSource) {
      final Query<?> childQuery = queryDataSource.getQuery();
      // An inner query may tighten the outer guardrails, but must not discard them before node fanout.
      childOwningQuery = limiter.apply(childQuery, owningQuery);
      if (childQuery instanceof UnionQuery unionQuery) {
        // Each child of a union is the datasource of one of its queries, which owns that child. Guard the original
        // queries: the guarded union has given every query the union's limits, losing any tighter limits of its own.
        final List<Query<?>> resolvedArms = new ArrayList<>();
        for (final Query<?> arm : unionQuery.getQueries()) {
          final Query<?> guardedArm = limiter.apply(arm, childOwningQuery);
          resolvedArms.add(
              guardedArm.withDataSource(
                  replaceFetchedTables(guardedArm.getDataSource(), guardedArm, limiter, replacer)
              )
          );
        }
        return new QueryDataSource(new UnionQuery(resolvedArms, childOwningQuery.getContext()));
      }
      resolvedParent = new QueryDataSource(childOwningQuery);
    } else {
      childOwningQuery = owningQuery;
      resolvedParent = dataSource;
    }
    final List<DataSource> resolvedChildren = new ArrayList<>();
    for (final DataSource child : dataSource.getChildren()) {
      // The left input of a join that the query reads directly keeps its column names, so what the query reads from it
      // is known.
      final Query<?> childQuery;
      if (resolvedChildren.isEmpty()
          && dataSource instanceof JoinDataSource join
          && join.equals(childOwningQuery.getDataSource())) {
        childQuery = makeLeftInputQuery(join, childOwningQuery);
      } else {
        childQuery = childOwningQuery;
      }
      resolvedChildren.add(replaceFetchedTables(child, childQuery, limiter, replacer));
    }
    return resolvedParent.withChildren(resolvedChildren);
  }

  /**
   * Returns a query on the left input of the join that reads only the rows and columns {@code joinQuery} needs from it,
   * where {@code joinQuery} reads the join directly.
   * Used only to choose what the node scans read: the resolved query still applies its whole filter to the joined rows.
   *
   * <p>Every row of an INNER or LEFT join holds the unchanged columns of one left row, so a conjunct that reads none of
   * the right input's columns gives the same answer before and after the join.
   * A conjunct that reads a virtual column is kept here, but {@link #getNodeScanFilter} never pushes it.
   * RIGHT and FULL joins also return rows whose left side is null, so {@code joinQuery} itself is returned for them, and
   * nothing is pushed into their inputs.</p>
   *
   * <p>If the left input is a join too, the returned query reads that join directly, so its left input is handled the
   * same way.</p>
   */
  private static Query<?> makeLeftInputQuery(final JoinDataSource join, final Query<?> joinQuery)
  {
    if (join.getJoinType() != JoinType.INNER && join.getJoinType() != JoinType.LEFT) {
      return joinQuery;
    }

    final Query<?> query = toLeafScan(joinQuery);
    final List<DimFilter> leftConjuncts = new ArrayList<>();
    if (query.getFilter() != null) {
      for (final DimFilter conjunct : DimFilters.splitConjunction(query.getFilter())) {
        if (conjunct.getRequiredColumns().stream().noneMatch(column -> isRightColumn(join, column))) {
          leftConjuncts.add(conjunct);
        }
      }
    }
    if (join.getLeftFilter() != null) {
      leftConjuncts.addAll(DimFilters.splitConjunction(join.getLeftFilter()));
    }

    // Keep the virtual columns, although some may read right columns: a filter on a virtual column must not be mistaken
    // for a filter on the table's column with the same name.
    final Druids.ScanQueryBuilder builder = Druids.newScanQueryBuilder()
                                                  .dataSource(join.getLeft())
                                                  .eternityInterval()
                                                  .virtualColumns(query.getVirtualColumns())
                                                  .filters(leftConjuncts.isEmpty() ? null : new AndDimFilter(leftConjuncts))
                                                  .context(query.getContext());
    final Set<String> requiredColumns = query.getRequiredColumns();
    if (requiredColumns != null) {
      // The join reads these from the table itself, even if a virtual column has the same name.
      final Set<String> joinColumns = new TreeSet<>(join.getConditionAnalysis().getRequiredColumns());
      joinColumns.removeIf(column -> isRightColumn(join, column));
      if (join.getLeftFilter() != null) {
        joinColumns.addAll(join.getLeftFilter().getRequiredColumns());
      }
      // The columns that the returned query requires leave out every virtual column's name, so if the join reads a column
      // with such a name, have the returned query read every column instead.
      if (joinColumns.stream().noneMatch(query.getVirtualColumns()::exists)) {
        final Set<String> leftColumns = new TreeSet<>(requiredColumns);
        leftColumns.removeIf(column -> isRightColumn(join, column));
        leftColumns.addAll(joinColumns);
        builder.columns(List.copyOf(leftColumns));
      }
    }
    return builder.build();
  }

  /**
   * Returns a Scan that reads the same rows and columns from the query's datasource as the query does, if the query is a
   * {@link WindowOperatorQuery} that starts with a scan. Returns any other query unchanged.
   * Used only to choose what the node scans read.
   *
   * <p>Native SQL runs {@code ORDER BY} on a column other than {@code __time}, and window functions, as a
   * {@link WindowOperatorQuery}. Such a query doesn't report a filter or the columns it reads. The first of its leaf
   * operators holds them, and every later operator reads only that operator's output.
   * For example, the leaf operator of
   * {@code SELECT server, "value" FROM sys.server_properties WHERE property = 'druid.host' ORDER BY server} filters on
   * {@code property} and returns {@code server} and {@code value}.</p>
   *
   * <p>The leaf operator's limit isn't kept: it applies to the rows of all services together, after its filter.</p>
   */
  private static Query<?> toLeafScan(final Query<?> query)
  {
    if (!(query instanceof WindowOperatorQuery windowQuery)
        || windowQuery.getLeafOperators().isEmpty()
        || !(windowQuery.getLeafOperators().getFirst() instanceof ScanOperatorFactory scan)) {
      return query;
    }

    final Druids.ScanQueryBuilder builder = Druids.newScanQueryBuilder()
                                                  .dataSource(query.getDataSource())
                                                  .eternityInterval()
                                                  .filters(scan.getFilter())
                                                  .context(query.getContext());
    if (scan.getVirtualColumns() != null) {
      builder.virtualColumns(scan.getVirtualColumns());
    }
    // Without projected columns, the operator returns every column.
    if (scan.getProjectedColumns() != null && !scan.getProjectedColumns().isEmpty()) {
      final Set<String> columns = new TreeSet<>(scan.getProjectedColumns());
      if (scan.getOrdering() != null) {
        scan.getOrdering().forEach(ordering -> columns.add(ordering.getColumn()));
      }
      builder.columns(List.copyOf(columns));
    }
    return builder.build();
  }

  private static boolean isRightColumn(final JoinDataSource join, final String column)
  {
    return JoinPrefixUtils.isPrefixedBy(column, join.getRightPrefix());
  }

  /**
   * Returns the columns to read on each node, with their types, in the table's order.
   * They are the columns of the table that the query reads, and the columns that the table's row authorizer reads,
   * since the gathered rows are authorized on the Broker.
   * Every column is read when the query reads the table through another datasource, such as the right side of a join, a
   * union datasource or an unnest, whose columns can't be attributed to the table, or when the query can't say which
   * columns it reads.
   * The left table of an INNER or LEFT join is read directly by the query that {@link #makeLeftInputQuery} returns.
   * A subquery owns the table it reads, so its own columns are read.
   */
  private static RowSignature getNodeScanColumns(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor,
      final Query<?> query
  )
  {
    final RowSignature signature = descriptor.getRowSignature();
    final Set<String> requiredColumns = dataSource.equals(query.getDataSource()) ? query.getRequiredColumns() : null;
    final SystemTableColumnSelection columns =
        SystemTableColumnSelection.of(signature, requiredColumns, descriptor.getAuthorizationColumns());
    final RowSignature.Builder nodeScanColumns = RowSignature.builder();
    boolean anyColumn = false;
    for (int column = 0; column < signature.size(); column++) {
      if (columns.isRead(column)) {
        nodeScanColumns.add(signature.getColumnName(column), signature.getColumnType(column).orElse(null));
        anyColumn = true;
      }
    }
    if (!anyColumn) {
      // A Scan without columns reads every column, so read one column when the query reads none, as COUNT(*) does.
      nodeScanColumns.add(signature.getColumnName(0), signature.getColumnType(0).orElse(null));
    }
    return nodeScanColumns.build();
  }

  /**
   * Returns the filter to put on the Scan sent to each node, or null: the part of the query filter that the nodes can
   * apply themselves. It doesn't choose which nodes are queried; {@link SystemTableNodeLocator} does. Filtering on the
   * nodes only reduces the rows they return: the resolved query applies its whole filter to the gathered rows.
   *
   * <p>Only conjuncts that read columns of the table are pushed down, and only for a query that reads the table
   * directly. Virtual columns are never pushed down: a virtual column can replace a column of the table, and the
   * gathered rows must hold the table's own values, which are authorized after they are gathered.</p>
   *
   * <p>For example, take a Scan on {@code sys.server_properties} with the virtual column
   * {@code v0 = upper("property")} and this filter:</p>
   *
   * <pre>
   * AND(
   *   service_name == 'druid/broker',   // reads service_name, a column of the table: pushed down
   *   v0 == 'DRUID.HOST'                // reads v0, a virtual column: not pushed down
   * )
   * </pre>
   *
   * <p>The node scans get only {@code service_name == 'druid/broker'}, and return every column of the matching rows.
   * The resolved query then applies the whole filter, including {@code v0 == 'DRUID.HOST'}, to the gathered rows.</p>
   *
   * <p>Likewise, if the query defines a virtual column named {@code server}, a filter on {@code server} reads that
   * virtual column rather than the table's column, so it isn't pushed down.</p>
   *
   * <p>Of a filter on the root of an INNER or LEFT join, the conjuncts that read only the left table are pushed into
   * that table's node scans, as {@link #makeLeftInputQuery} describes. No filter on the root of a join is pushed into
   * its right table.</p>
   */
  @Nullable
  private static DimFilter getNodeScanFilter(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor,
      final Query<?> query
  )
  {
    // A filter on a composite datasource can't be attributed to one of its system tables, except to the left table of a
    // join, which makeLeftInputQuery returns a query of its own for.
    if (!dataSource.equals(query.getDataSource()) || query.getFilter() == null) {
      return null;
    }

    final List<DimFilter> conjuncts = query.getFilter() instanceof AndDimFilter andFilter
                                      ? andFilter.getFields()
                                      : List.of(query.getFilter());
    final RowSignature tableSignature = descriptor.getRowSignature();
    final List<DimFilter> nodeConjuncts = new ArrayList<>();
    for (final DimFilter conjunct : conjuncts) {
      final Set<String> requiredColumns = conjunct.getRequiredColumns();
      if (requiredColumns.stream().allMatch(tableSignature::contains)
          && requiredColumns.stream().noneMatch(query.getVirtualColumns()::exists)
          && (!descriptor.hasRowLevelAuthorization() || canPushToNode(conjunct))) {
        nodeConjuncts.add(conjunct);
      }
    }
    if (nodeConjuncts.isEmpty()) {
      return null;
    }
    return nodeConjuncts.size() == 1 ? nodeConjuncts.getFirst() : new AndDimFilter(nodeConjuncts);
  }

  /**
   * Whether a filter may be pushed to the node scans of a table with row-level authorization.
   * Those scans run with the Broker's escalated identity, so the filter is evaluated on rows the caller can't see.
   * Only filters that compare raw column values with literals are pushed, since evaluating them on a row can't fail or
   * have effects that depend on the row, and so can't reveal hidden rows.
   */
  @VisibleForTesting
  static boolean canPushToNode(final DimFilter filter)
  {
    return switch (filter) {
      case SelectorDimFilter selector -> selector.getExtractionFn() == null;
      case InDimFilter in -> in.getExtractionFn() == null;
      case BoundDimFilter bound -> bound.getExtractionFn() == null;
      case LikeDimFilter like -> like.getExtractionFn() == null;
      case EqualityFilter _, TypedInFilter _, NullFilter _, RangeFilter _ -> true;
      case AndDimFilter and -> and.getFields().stream().allMatch(SystemTableFetchPlanner::canPushToNode);
      case OrDimFilter or -> or.getFields().stream().allMatch(SystemTableFetchPlanner::canPushToNode);
      case NotDimFilter not -> canPushToNode(not.getField());
      default -> false;
    };
  }
}
