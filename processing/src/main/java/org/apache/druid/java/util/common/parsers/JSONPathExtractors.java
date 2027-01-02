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

package org.apache.druid.java.util.common.parsers;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;

import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Creates functions that evaluate a {@link JsonPath} expression on many documents, one after another.
 * Use this instead of keeping a compiled {@link JsonPath}, which is not safe to reuse for all expressions.
 */
public class JSONPathExtractors
{
  /**
   * Matches expressions with a function that has an argument, like {@code $.sum($.n[*])}.
   * A function after a deep scan matches too, because json-path turns {@code $..n[*].sum()} into {@code $.sum($..n[*])}.
   * <p>
   * This can also match text in a filter or a property name, which is only slower.
   */
  private static final Pattern FUNCTION_WITH_ARGUMENT = Pattern.compile("\\w\\([^)]|\\.\\..*\\w\\(", Pattern.DOTALL);

  private JSONPathExtractors()
  {
    // No instantiation.
  }

  /**
   * Compiles the expression and returns a function that evaluates it on a document.
   *
   * @throws com.jayway.jsonpath.InvalidPathException if the expression is not valid
   */
  public static Function<Object, Object> create(final String expr, final Configuration configuration)
  {
    final JsonPath jsonPath = JsonPath.compile(expr);
    if (FUNCTION_WITH_ARGUMENT.matcher(expr).find()) {
      // Evaluating a function changes the compiled path of its argument: json-path removes the first wildcard from it,
      // so the next document would be evaluated with "$.n" instead of "$.n[*]".
      // See https://github.com/json-path/JsonPath/issues/1010.
      return document -> JsonPath.compile(expr).read(document, configuration);
    }
    return document -> jsonPath.read(document, configuration);
  }
}
