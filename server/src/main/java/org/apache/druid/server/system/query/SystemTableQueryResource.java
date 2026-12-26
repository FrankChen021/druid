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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryUnsupportedException;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.server.QueryLifecycleFactory;
import org.apache.druid.server.QueryResource;
import org.apache.druid.server.QueryResourceQueryResultPusherFactory;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.ResourceIOReaderWriterFactory;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.security.AuthorizerMapper;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.Path;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

/**
 * Native query endpoint for nodes that serve only local system-table scans.
 */
@LazySingleton
@Path("/druid/v2/")
public class SystemTableQueryResource extends QueryResource
{
  @Inject
  public SystemTableQueryResource(
      final QueryLifecycleFactory queryLifecycleFactory,
      final @Json ObjectMapper jsonMapper,
      final QueryScheduler queryScheduler,
      final AuthorizerMapper authorizerMapper,
      final QueryResourceQueryResultPusherFactory queryResultPusherFactory,
      final ResourceIOReaderWriterFactory resourceIOReaderWriterFactory,
      final ServerConfig serverConfig
  )
  {
    super(
        queryLifecycleFactory,
        jsonMapper,
        queryScheduler,
        authorizerMapper,
        queryResultPusherFactory,
        resourceIOReaderWriterFactory,
        serverConfig
    );
  }

  @Override
  protected Query<?> readQuery(
      final HttpServletRequest req,
      final InputStream in,
      final ResourceIOReaderWriterFactory.ResourceIOReaderWriter ioReaderWriter
  ) throws IOException
  {
    final Query<?> query = super.readQuery(req, in, ioReaderWriter);
    if (!(query instanceof ScanQuery)
        || !(query.getDataSource() instanceof SystemTableDataSource)) {
      throw new QueryUnsupportedException(
          StringUtils.format(
              "This service accepts only Scan queries on a systemTable datasource, not queryType[%s] on dataSource[%s]."
              + " Run other queries on a Broker.",
              query.getType(),
              query.getDataSource()
          )
      );
    }
    return withRowLimit((ScanQuery) query);
  }

  /**
   * Sets {@link QueryContextParameters#SYSTEM_TABLE_ROW_LIMIT} to the most rows the Scan returns, or removes it when
   * the Scan has no limit or sorts its rows, overwriting any value the caller sent.
   */
  static ScanQuery withRowLimit(final ScanQuery query)
  {
    final Map<String, Object> context = new HashMap<>(query.getContext());
    context.remove(QueryContextParameters.SYSTEM_TABLE_ROW_LIMIT.getName());
    if (query.isLimited() && query.getOrderBys().isEmpty()) {
      final long rowLimit = query.getScanRowsLimit() + query.getScanRowsOffset();
      // A sum that overflows means no useful limit.
      if (rowLimit > 0 && rowLimit <= Integer.MAX_VALUE) {
        context.put(QueryContextParameters.SYSTEM_TABLE_ROW_LIMIT.getName(), (int) rowLimit);
      }
    }
    return Druids.ScanQueryBuilder.copy(query).context(context).build();
  }
}
