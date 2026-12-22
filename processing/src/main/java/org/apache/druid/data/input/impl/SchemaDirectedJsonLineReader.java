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
 * A {@link JsonLineReader} that uses {@link SchemaDirectedJsonParser} when it can.
 */
class SchemaDirectedJsonLineReader extends JsonLineReader
{
  private final JsonLineReader treeReader;
  private final SchemaDirectedJsonParser parser;

  SchemaDirectedJsonLineReader(
      final InputRowSchema inputRowSchema,
      final InputEntity source,
      final JSONPathSpec flattenSpec,
      final ObjectMapper mapper,
      final boolean keepNullColumns
  )
  {
    super(inputRowSchema, source, flattenSpec, mapper, keepNullColumns);
    this.treeReader = new JsonLineReader(inputRowSchema, source, flattenSpec, mapper, keepNullColumns);
    this.parser = new SchemaDirectedJsonParser(
        inputRowSchema,
        flattenSpec,
        mapper.getFactory(),
        mapper,
        keepNullColumns
    );
  }

  @Override
  public List<InputRow> parseInputRows(final byte[] line) throws IOException, ParseException
  {
    final List<InputRow> rows = parser.parse(line);
    return rows == null ? treeReader.parseInputRows(line) : rows;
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
