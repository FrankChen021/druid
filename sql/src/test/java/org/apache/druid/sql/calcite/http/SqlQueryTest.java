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

package org.apache.druid.sql.calcite.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.calcite.avatica.SqlType;
import org.apache.druid.frame.FrameType;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.http.ClientSqlParameter;
import org.apache.druid.query.http.ClientSqlQuery;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.sql.calcite.util.CalciteTestBase;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.sql.http.SqlParameter;
import org.apache.druid.sql.http.SqlQuery;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class SqlQueryTest extends CalciteTestBase
{
  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();

  @Test
  public void testSerde() throws Exception
  {
    final SqlQuery query = new SqlQuery(
        "SELECT ?",
        ResultFormat.ARRAY,
        true,
        true,
        true,
        ImmutableMap.of("useCache", false),
        ImmutableList.of(new SqlParameter(SqlType.INTEGER, 1))
    );
    Assertions.assertEquals(query, JSON_MAPPER.readValue(JSON_MAPPER.writeValueAsString(query), SqlQuery.class));
  }

  @Test
  public void testClientSqlQueryToSqlQueryConversion() throws JsonProcessingException
  {
    final ClientSqlQuery givenClientSqlQuery = new ClientSqlQuery(
        "SELECT ?",
        "array",
        true,
        true,
        true,
        ImmutableMap.of("useCache", false),
        null
    );

    final SqlQuery expectedSqlQuery = new SqlQuery(
        "SELECT ?",
        ResultFormat.ARRAY,
        true,
        true,
        true,
        ImmutableMap.of("useCache", false),
        null
    );

    final SqlQuery observedSqlQuery =
        JSON_MAPPER.readValue(JSON_MAPPER.writeValueAsString(givenClientSqlQuery), SqlQuery.class);
    Assertions.assertEquals(expectedSqlQuery, observedSqlQuery);
  }

  @Test
  public void testClientSqlQueryToSqlQueryConversion2() throws JsonProcessingException
  {
    final ClientSqlQuery givenClientSqlQuery = new ClientSqlQuery(
        "SELECT ?",
        "arrayLines",
        false,
        false,
        false,
        ImmutableMap.of("useCache", false),
        ImmutableList.of(new ClientSqlParameter("INTEGER", 1), new ClientSqlParameter("VARCHAR", "foo"))
    );

    final SqlQuery expectedSqlQuery = new SqlQuery(
        "SELECT ?",
        ResultFormat.ARRAYLINES,
        false,
        false,
        false,
        ImmutableMap.of("useCache", false),
        ImmutableList.of(new SqlParameter(SqlType.INTEGER, 1), new SqlParameter(SqlType.VARCHAR, "foo"))
    );

    final SqlQuery observedSqlQuery =
        JSON_MAPPER.readValue(JSON_MAPPER.writeValueAsString(givenClientSqlQuery), SqlQuery.class);
    Assertions.assertEquals(expectedSqlQuery, observedSqlQuery);
  }

  @Test
  public void testSerdeWithFrameType() throws Exception
  {
    final SqlQuery query = new SqlQuery(
        "SELECT 1",
        ResultFormat.FRAMES,
        false,
        false,
        false,
        null,
        null,
        FrameType.ROW_BASED_V2
    );
    final String json = JSON_MAPPER.writeValueAsString(query);
    Assertions.assertTrue(json.contains("\"frameType\":\"ROW_BASED_V2\""), json);
    Assertions.assertEquals(query, JSON_MAPPER.readValue(json, SqlQuery.class));
  }

  @Test
  public void testFrameTypeDefaults() throws Exception
  {
    final SqlQuery query =
        JSON_MAPPER.readValue("{\"query\":\"SELECT 1\",\"resultFormat\":\"frames\"}", SqlQuery.class);
    Assertions.assertNull(query.getFrameType());
    Assertions.assertEquals(FrameType.ROW_BASED_V2, query.effectiveFrameType());
    Assertions.assertFalse(JSON_MAPPER.writeValueAsString(query).contains("frameType"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"typesHeader", "sqlTypesHeader"})
  public void testTypesHeaderWithoutHeader(final String property) throws Exception
  {
    // Frames always have a header with types, so these properties do not need 'header'.
    final String json = "{\"query\":\"SELECT 1\",\"resultFormat\":\"%s\",\"%s\":true}";
    Assertions.assertEquals(
        ResultFormat.FRAMES,
        JSON_MAPPER.readValue(StringUtils.format(json, "frames", property), SqlQuery.class).getResultFormat()
    );

    final Exception e = Assertions.assertThrows(
        Exception.class,
        () -> JSON_MAPPER.readValue(StringUtils.format(json, "array", property), SqlQuery.class)
    );
    Assertions.assertTrue(
        e.getMessage().contains(StringUtils.format("Cannot include '%s' without 'header'", property)),
        e.getMessage()
    );
  }

  @Test
  public void testFrameTypeRequiresFramesResultFormat()
  {
    final Exception e = Assertions.assertThrows(
        Exception.class,
        () -> JSON_MAPPER.readValue(
            "{\"query\":\"SELECT 1\",\"resultFormat\":\"array\",\"frameType\":\"ROW_BASED_V2\"}",
            SqlQuery.class
        )
    );
    Assertions.assertTrue(
        e.getMessage().contains("Cannot use 'frameType' with resultFormat[array]"),
        e.getMessage()
    );
  }

  @Test
  public void testUnsupportedFrameType()
  {
    // Columnar frames are not supported yet, but the request field already accepts the frame type by name.
    final Exception e = Assertions.assertThrows(
        Exception.class,
        () -> JSON_MAPPER.readValue(
            "{\"query\":\"SELECT 1\",\"resultFormat\":\"frames\",\"frameType\":\"COLUMNAR\"}",
            SqlQuery.class
        )
    );
    Assertions.assertTrue(
        e.getMessage().contains("Unsupported frameType[COLUMNAR]. Supported frame types: [ROW_BASED_V2]"),
        e.getMessage()
    );
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(SqlQuery.class).withNonnullFields("query", "queryContext").usingGetClass().verify();
    EqualsVerifier.forClass(SqlParameter.class).withNonnullFields("type").usingGetClass().verify();
  }
}
