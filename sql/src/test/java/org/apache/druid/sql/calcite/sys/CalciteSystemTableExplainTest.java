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
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Set;

/**
 * Tests the plans that {@code EXPLAIN PLAN FOR} shows for queries on system tables.
 *
 * <p>The innermost Scans, whose datasource is a {@code systemTable}, are the ones that the Broker sends to each service.
 * The rest of the plan runs on the Broker.</p>
 */
public class CalciteSystemTableExplainTest extends BaseCalciteQueryTest
{
  /**
   * Fields that are left out of the compared plans, since they don't say which rows and columns are read.
   * Fields that are null are left out too.
   */
  private static final Set<String> IGNORED_FIELDS =
      Set.of("context", "intervals", "granularity", "resultFormat", "columnTypes", "legacy");

  @Test
  public void testFilter() throws JsonProcessingException
  {
    assertPlan(
        """
        SELECT service_name
        FROM sys.server_properties
        WHERE property = 'druid.host'
        """,
        """
        {
          "queryType": "scan",
          "dataSource": {
            "type": "query",
            "query": {
              "queryType": "scan",
              "dataSource": {
                "type": "systemTable",
                "table": "server_properties",
                "nodeRoles": ["broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"],
                "targetNodes": "ALL_NODES"
              },
              "filter": {"type": "equals", "column": "property", "matchValueType": "STRING", "matchValue": "druid.host"},
              "columns": ["service_name", "property"]
            }
          },
          "filter": {"type": "equals", "column": "property", "matchValueType": "STRING", "matchValue": "druid.host"},
          "columns": ["service_name"]
        }
        """
    );
  }

  /**
   * The left table is fetched completely, although the query filters it and reads only some of its columns.
   */
  @Test
  public void testJoin() throws JsonProcessingException
  {
    assertPlan(
        """
        SELECT l.service_name, r."value"
        FROM sys.server_properties l
        JOIN sys.server_properties r ON l.server = r.server AND l.property = r.property
        WHERE l.property = 'druid.host'
        """,
        """
        {
          "queryType": "scan",
          "dataSource": {
            "type": "join",
            "left": {
              "type": "query",
              "query": {
                "queryType": "scan",
                "dataSource": {
                  "type": "systemTable",
                  "table": "server_properties",
                  "nodeRoles": ["broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"],
                  "targetNodes": "ALL_NODES"
                },
                "columns": ["server", "service_name", "node_roles", "property", "value", "error_message"]
              }
            },
            "right": {
              "type": "query",
              "query": {
                "queryType": "scan",
                "dataSource": {
                  "type": "query",
                  "query": {
                    "queryType": "scan",
                    "dataSource": {
                      "type": "systemTable",
                      "table": "server_properties",
                      "nodeRoles": ["broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"],
                      "targetNodes": "ALL_NODES"
                    },
                    "columns": ["server", "property", "value"]
                  }
                },
                "columns": ["server", "property", "value"]
              }
            },
            "rightPrefix": "j0.",
            "condition": "((\\"server\\" == \\"j0.server\\") && (\\"property\\" == \\"j0.property\\"))",
            "joinType": "INNER"
          },
          "filter": {"type": "equals", "column": "property", "matchValueType": "STRING", "matchValue": "druid.host"},
          "columns": ["service_name", "j0.value"]
        }
        """
    );
  }

  /**
   * The table is fetched completely, although the query filters it and reads only some of its columns.
   */
  @Test
  public void testOrderBy() throws JsonProcessingException
  {
    assertPlan(
        """
        SELECT service_name
        FROM sys.server_properties
        WHERE property = 'druid.host'
        ORDER BY service_name
        """,
        """
        {
          "queryType": "windowOperator",
          "dataSource": {
            "type": "query",
            "query": {
              "queryType": "scan",
              "dataSource": {
                "type": "systemTable",
                "table": "server_properties",
                "nodeRoles": ["broker", "coordinator", "historical", "indexer", "middleManager", "overlord", "peon", "router"],
                "targetNodes": "ALL_NODES"
              },
              "columns": ["server", "service_name", "node_roles", "property", "value", "error_message"]
            }
          },
          "outputSignature": [{"name": "service_name", "type": "STRING"}],
          "operatorDefinition": [
            {"type": "naiveSort", "columns": [{"column": "service_name", "direction": "ASC"}]},
            {"type": "scan", "projectedColumns": ["service_name"]}
          ],
          "leafOperators": [
            {
              "type": "scan",
              "filter": {"type": "equals", "column": "property", "matchValueType": "STRING", "matchValue": "druid.host"},
              "offsetLimit": {"offset": 0, "limit": 9223372036854775807},
              "projectedColumns": ["service_name"]
            }
          ]
        }
        """
    );
  }

  private void assertPlan(final String sql, final String expectedQuery) throws JsonProcessingException
  {
    msqIncompatible();
    final Object[] row = testBuilder()
        .queryContext(QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, true))
        .sql("EXPLAIN PLAN FOR " + sql)
        .results()
        .results
        .getFirst();
    final ObjectMapper jsonMapper = queryFramework().queryJsonMapper();
    final JsonNode plan = jsonMapper.readTree((String) row[0]);
    Assertions.assertEquals(1, plan.size());
    final JsonNode query = plan.get(0).get("query");
    removeIgnoredFields(query);
    Assertions.assertEquals(jsonMapper.readTree(expectedQuery).toPrettyString(), query.toPrettyString());
  }

  private static void removeIgnoredFields(final JsonNode node)
  {
    if (node instanceof ObjectNode object) {
      object.remove(IGNORED_FIELDS);
      object.properties().removeIf(field -> field.getValue().isNull());
    }
    node.forEach(CalciteSystemTableExplainTest::removeIgnoredFields);
  }
}
