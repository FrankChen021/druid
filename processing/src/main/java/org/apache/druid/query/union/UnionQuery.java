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

package org.apache.druid.query.union;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import com.google.common.collect.Ordering;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QuerySegmentWalker;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.RowSignature.Finalization;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

public class UnionQuery implements Query<Object>
{
  @JsonProperty("context")
  protected final Map<String, Object> context;

  @JsonProperty("queries")
  protected final List<Query<?>> queries;

  @Nullable
  private final List<List<String>> columns;

  @Nullable
  private final RowSignature signature;

  /**
   * Combines queries that return the same columns in the same order.
   */
  public UnionQuery(List<Query<?>> queries)
  {
    this(queries, null, null);
  }

  /**
   * Combines queries that may return different columns.
   *
   * @param queries   the queries
   * @param columns   for each query, the names of the result columns that make up the columns of the union.
   *                  A name may occur more than once
   * @param signature names and types of the union's columns
   */
  public UnionQuery(
      List<Query<?>> queries,
      @Nullable List<List<String>> columns,
      @Nullable RowSignature signature
  )
  {
    this(queries, columns, signature, queries.get(0).getContext());
  }

  @JsonCreator
  UnionQuery(
      @JsonProperty("queries") List<Query<?>> queries,
      @JsonProperty("columns") @Nullable List<List<String>> columns,
      @JsonProperty("signature") @Nullable RowSignature signature,
      @JsonProperty("context") Map<String, Object> context
  )
  {
    Preconditions.checkArgument(queries.size() > 1, "union with fewer than 2 queries makes no sense");
    Preconditions.checkArgument(
        (columns == null) == (signature == null),
        "columns and signature must either both be set, or none of them"
    );
    if (columns != null) {
      Preconditions.checkArgument(columns.size() == queries.size(), "columns must have one list for each query");
      Preconditions.checkArgument(
          columns.stream().allMatch(names -> names.size() == signature.size()),
          "columns must have one name for each column of signature[%s]",
          signature
      );
    }
    this.queries = queries;
    this.columns = columns;
    this.signature = signature;
    this.context = context;
  }

  @Override
  public DataSource getDataSource()
  {
    throw DruidException.defensive("This is not supported. Use getDataSources instead!");
  }

  /**
   * Returns the queries whose results this query combines.
   */
  public List<Query<?>> getQueries()
  {
    return queries;
  }

  /**
   * Returns the names of the result columns of each query that make up the columns of the union.
   * If this is null, the union has all columns of the queries, and they must return the same ones in the same order.
   */
  @Nullable
  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public List<List<String>> getColumns()
  {
    return columns;
  }

  /**
   * Returns the names and types of the union's columns, null if they are those of the first query.
   */
  @Nullable
  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public RowSignature getSignature()
  {
    return signature;
  }

  public List<DataSource> getDataSources()
  {
    List<DataSource> dataSources = new ArrayList<>();
    for (Query<?> query : queries) {
      dataSources.add(query.getDataSource());
    }
    return dataSources;
  }

  @Override
  public boolean hasFilters()
  {
    return false;
  }

  @Override
  public DimFilter getFilter()
  {
    return null;
  }

  @Override
  public String getType()
  {
    return getClass().getSimpleName();
  }

  @Override
  public QueryRunner<Object> getRunner(QuerySegmentWalker walker)
  {
    throw DruidException.defensive("Use QueryToolChest to get a Runner");
  }

  @Override
  public List<Interval> getIntervals()
  {
    return Collections.emptyList();
  }

  @Override
  public Duration getDuration()
  {
    throw methodNotSupported();
  }

  @Override
  public Granularity getGranularity()
  {
    return Granularities.ALL;
  }

  @Override
  public DateTimeZone getTimezone()
  {
    throw methodNotSupported();
  }

  @Override
  public Map<String, Object> getContext()
  {
    return context;
  }

  @Override
  public Ordering<Object> getResultOrdering()
  {
    throw methodNotSupported();
  }

  @Override
  public Query<Object> withOverriddenContext(Map<String, Object> contextOverrides)
  {
    List<Query<?>> newQueries = mapQueries(q -> q.withOverriddenContext(contextOverrides));
    return new UnionQuery(newQueries, columns, signature, QueryContexts.override(getContext(), contextOverrides));
  }

  @Override
  public Query<Object> withQuerySegmentSpec(QuerySegmentSpec spec)
  {
    throw methodNotSupported();
  }

  @Override
  public Query<Object> withId(String id)
  {
    return withOverriddenContext(QueryContextParameters.QUERY_ID, id);
  }

  @Override
  public String getId()
  {
    return context().get(QueryContextParameters.QUERY_ID);
  }

  @Override
  public Query<Object> withSubQueryId(String subQueryId)
  {
    return withOverriddenContext(QueryContextParameters.SUB_QUERY_ID, subQueryId);
  }

  @Override
  public String getSubQueryId()
  {
    return context().get(QueryContextParameters.SUB_QUERY_ID);
  }

  @Override
  public Query<Object> withDataSource(DataSource dataSource)
  {
    throw new RuntimeException("This method is not supported. Use withDataSources instead!");
  }

  public Query<Object> withDataSources(List<DataSource> children)
  {
    Preconditions.checkArgument(queries.size() == children.size(), "Number of children must match number of queries");
    List<Query<?>> newQueries = new ArrayList<>();
    for (int i = 0; i < queries.size(); i++) {
      newQueries.add(queries.get(i).withDataSource(children.get(i)));
    }
    return withQueries(newQueries);
  }

  /**
   * Returns a union of other queries, which must return the same columns as the current ones.
   */
  public UnionQuery withQueries(List<Query<?>> newQueries)
  {
    return new UnionQuery(newQueries, columns, signature, context);
  }

  List<Query<?>> mapQueries(Function<Query<?>, Query<?>> mapFn)
  {
    List<Query<?>> newQueries = new ArrayList<>();
    for (Query<?> query : queries) {
      newQueries.add(mapFn.apply(query));
    }
    return newQueries;
  }

  @Override
  public String toString()
  {
    return "UnionQuery [context=" + context
           + ", queries=" + queries
           + ", columns=" + columns
           + ", signature=" + signature
           + "]";
  }

  private static class OpaqueDataSourceCover implements DataSource
  {
    private DataSource delegate;

    public OpaqueDataSourceCover(DataSource delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public Set<String> getTableNames()
    {
      return delegate.getTableNames();
    }

    @Override
    public List<DataSource> getChildren()
    {
      return delegate.getChildren();
    }

    @Override
    public DataSource withChildren(List<DataSource> children)
    {
      throw methodNotSupported();
    }

    @Override
    public boolean isCacheable(boolean isBroker)
    {
      return delegate.isCacheable(isBroker);
    }

    @Override
    public boolean isGlobal()
    {
      return delegate.isGlobal();
    }

    @Override
    public boolean isProcessable()
    {
      return delegate.isProcessable();
    }

    @Override
    public SegmentMapFunction createSegmentMapFunction(Query query)
    {
      throw methodNotSupported();
    }

    @Override
    public Set<String> getReservedColumns()
    {
      throw methodNotSupported();
    }

    @Override
    public byte[] getCacheKey()
    {
      return null;
    }
  }

  public static DruidException methodNotSupported()
  {
    return DruidException.defensive("Method not supported. This method is not expected to be called!");
  }

  @Override
  public RowSignature getResultRowSignature(Finalization finalization)
  {
    return signature != null ? signature : queries.get(0).getResultRowSignature(finalization);
  }
}
