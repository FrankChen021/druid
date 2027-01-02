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

package org.apache.druid.sql.calcite.sys;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@code EXPLAIN PLAN FOR} shows the Scan that the Broker sends to each service to fetch a system table.
 * The plans of more queries are in {@code systemTableQueryPlan.iq}, which {@code SqlQuidemTest} runs.
 */
public class CalciteSystemTableExplainTest extends BaseCalciteQueryTest
{
  @Test
  public void testExplainShowsFetchScan() throws JsonProcessingException
  {
    msqIncompatible();
    final Object[] row = testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, true))
        .sql(
            """
            EXPLAIN PLAN FOR
            SELECT service_name
            FROM sys.server_properties
            WHERE property = 'druid.host'
            """
        )
        .results()
        .results
        .getFirst();

    final ObjectMapper jsonMapper = queryFramework().queryJsonMapper();
    final JsonNode fetchScan = jsonMapper.readTree((String) row[0]).at("/0/query/dataSource/query");
    Assertions.assertEquals("scan", fetchScan.path("queryType").asText());
    Assertions.assertEquals(
        jsonMapper.readTree(
            """
            {
              "type": "systemTable",
              "table": "server_properties",
              "nodeRoles": ["broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"],
              "targetNodes": "ALL_NODES"
            }
            """
        ),
        fetchScan.get("dataSource")
    );
    Assertions.assertEquals(
        jsonMapper.readTree(
            """
            ["service_name", "property"]
            """
        ),
        fetchScan.get("columns")
    );
    Assertions.assertEquals("druid.host", fetchScan.at("/filter/matchValue").asText());
  }
}
