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

import com.google.common.collect.Lists;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class TaskTableDescriptorTest
{
  private static final int DATASOURCE_COLUMN = TaskTableDescriptor.ROW_SIGNATURE.indexOf("datasource");

  /**
   * Each row needs DATASOURCE READ on its own datasource, matching the SQL sys.tasks table.
   * A task without a datasource has no resource to authorize, so it is hidden as well.
   * The authorizer isn't an {@link org.apache.druid.server.security.AllowAllAuthorizer}, which would skip row
   * authorization altogether.
   */
  @Test
  public void testRowAuthorizerKeepsOnlyRowsOfReadableDatasources()
  {
    final Authorizer readsWikipediaOnly = (authenticationResult, resource, action) ->
        ResourceType.DATASOURCE.equals(resource.getType())
        && "wikipedia".equals(resource.getName())
        && Action.READ.equals(action) ? Access.OK : Access.DENIED;
    final Object[] readableRow = taskRow("wikipedia");

    final List<Object[]> result = Lists.newArrayList(
        new TaskTableDescriptor().getRowAuthorizer()
                                 .authorize(
                                     new AuthenticationResult("test", "wikipediaOnly", "test", null),
                                     new AuthorizerMapper(Map.of("wikipediaOnly", readsWikipediaOnly))
                                 )
                                 .filter(List.of(taskRow(null), readableRow, taskRow("koalas")))
    );

    Assertions.assertEquals(1, result.size());
    Assertions.assertSame(readableRow, result.getFirst());
  }

  private static Object[] taskRow(final String dataSource)
  {
    final Object[] row = new Object[TaskTableDescriptor.ROW_SIGNATURE.size()];
    row[DATASOURCE_COLUMN] = dataSource;
    return row;
  }
}
