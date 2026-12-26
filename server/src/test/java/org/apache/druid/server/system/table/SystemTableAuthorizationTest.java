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

package org.apache.druid.server.system.table;

import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.ExpressionDimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

public class SystemTableAuthorizationTest
{
  private static final AuthenticationResult AUTHENTICATION_RESULT =
      new AuthenticationResult("test-user", AuthConfig.ALLOW_ALL_NAME, null, null);
  private static final DimFilter SAFE = new SelectorDimFilter("datasource", "wikipedia", null);
  private static final DimFilter EXPRESSION =
      new ExpressionDimFilter("strlen(datasource) > 10", ExprMacroTable.nil());

  /**
   * Rows are filtered by READ permission on their datasource, and the authorizer is asked once per datasource.
   */
  @Test
  public void testDataSourceReadRowAuthorizerAsksOncePerDatasource()
  {
    final List<String> authorizedDataSources = new ArrayList<>();
    final Authorizer authorizer = (authenticationResult, resource, action) -> {
      authorizedDataSources.add(resource.getName());
      return "allowed".equals(resource.getName()) ? Access.OK : Access.DENIED;
    };
    final List<Object[]> rows = List.of(
        new Object[]{"s1", "allowed"},
        new Object[]{"s2", "denied"},
        new Object[]{"s3", "allowed"},
        new Object[]{"s4", "denied"}
    );

    final SystemTableAccess access = SystemTableAuthorization.dataSourceReadRowAuthorizer(1)
                                                             .authorize(AUTHENTICATION_RESULT, mapper(authorizer));

    final List<Object> segmentIds = new ArrayList<>();
    access.apply(rows, SegmentsTableDescriptor.ROW_SIGNATURE).forEach(row -> segmentIds.add(row[0]));
    Assertions.assertEquals(List.of("s1", "s3"), segmentIds);
    Assertions.assertEquals(List.of("allowed", "denied"), authorizedDataSources);
  }

  /**
   * The allow-all authorizer allows every row without checking rows one by one.
   */
  @Test
  public void testDataSourceReadRowAuthorizerAllowsAllRowsForAllowAllAuthorizer()
  {
    Assertions.assertSame(
        SystemTableAccess.ALL_ROWS,
        SystemTableAuthorization.dataSourceReadRowAuthorizer(1)
                                .authorize(AUTHENTICATION_RESULT, mapper(new AllowAllAuthorizer(null)))
    );
  }

  /**
   * Only filters that compare raw column values with literals are row-safe, since node scans read rows before they
   * are authorized.
   * An extraction fn or an expression can compute on values of rows the caller can't read, so they are unsafe.
   * A compound filter is safe only when every child is.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("filters")
  public void testIsRowSafeFilter(final String name, final DimFilter filter, final boolean expectedSafe)
  {
    Assertions.assertEquals(expectedSafe, SystemTableAuthorization.isRowSafeFilter(filter));
  }

  private static Stream<Arguments> filters()
  {
    final UpperExtractionFn upper = new UpperExtractionFn(null);
    return Stream.of(
        Arguments.of("selector", SAFE, true),
        Arguments.of("in", new InDimFilter("datasource", List.of("wikipedia"), null), true),
        Arguments.of("bound", new BoundDimFilter("datasource", "a", "b", false, false, false, null, null), true),
        Arguments.of("like", new LikeDimFilter("datasource", "wiki%", null, null), true),
        Arguments.of("equality", new EqualityFilter("datasource", ColumnType.STRING, "wikipedia", null), true),
        Arguments.of(
            "typed in",
            new TypedInFilter("datasource", ColumnType.STRING, List.of("wikipedia"), null, null),
            true
        ),
        Arguments.of("null", new NullFilter("datasource", null), true),
        Arguments.of("range", new RangeFilter("datasource", ColumnType.STRING, "a", "b", false, false, null), true),
        Arguments.of("and of safe", new AndDimFilter(SAFE, SAFE), true),
        Arguments.of("or of safe", new OrDimFilter(SAFE, SAFE), true),
        Arguments.of("not of safe", new NotDimFilter(SAFE), true),
        Arguments.of("selector with extraction fn", new SelectorDimFilter("datasource", "WIKIPEDIA", upper), false),
        Arguments.of("in with extraction fn", new InDimFilter("datasource", List.of("WIKIPEDIA"), upper), false),
        Arguments.of(
            "bound with extraction fn",
            new BoundDimFilter("datasource", "A", "B", false, false, false, upper, null),
            false
        ),
        Arguments.of("like with extraction fn", new LikeDimFilter("datasource", "WIKI%", null, upper), false),
        Arguments.of("expression", EXPRESSION, false),
        Arguments.of("and with expression", new AndDimFilter(SAFE, EXPRESSION), false),
        Arguments.of("not of expression", new NotDimFilter(EXPRESSION), false)
    );
  }

  private static AuthorizerMapper mapper(final Authorizer authorizer)
  {
    return new AuthorizerMapper(null)
    {
      @Override
      public Authorizer getAuthorizer(final String name)
      {
        return authorizer;
      }
    };
  }
}
