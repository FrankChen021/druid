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

package org.apache.druid.data.input.impl;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ParseException;

import java.io.IOException;
import java.util.List;

/**
 * A {@link JsonReader} that uses {@link SchemaDirectedJsonParser} when it can.
 */
class SchemaDirectedJsonReader extends JsonReader
{
  private final JsonReader treeReader;
  private final SchemaDirectedJsonParser parser;

  SchemaDirectedJsonReader(
      final InputRowSchema inputRowSchema,
      final InputEntity source,
      final JSONPathSpec flattenSpec,
      final ObjectMapper mapper,
      final boolean keepNullColumns
  )
  {
    super(inputRowSchema, source, flattenSpec, mapper, keepNullColumns);
    this.treeReader = new JsonReader(inputRowSchema, source, flattenSpec, mapper, keepNullColumns);
    // JsonReader does not use the factory of the mapper either.
    this.parser = new SchemaDirectedJsonParser(
        inputRowSchema,
        flattenSpec,
        new JsonFactory(),
        mapper,
        keepNullColumns
    );
  }

  @Override
  protected List<InputRow> parseInputRows(final InputEntity entity) throws IOException, ParseException
  {
    final List<InputRow> rows = parser.parse(entity);
    return rows == null ? treeReader.parseInputRows(entity) : rows;
  }

  /**
   * The sampler shows the whole event of every row, so there is nothing to skip.
   */
  @Override
  public CloseableIterator<InputRowListPlusRawValues> sample() throws IOException
  {
    return treeReader.sample();
  }
}
