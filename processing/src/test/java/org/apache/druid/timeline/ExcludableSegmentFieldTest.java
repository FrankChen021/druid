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

package org.apache.druid.timeline;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

public class ExcludableSegmentFieldTest
{
  @Test
  public void testFromFieldNames()
  {
    Assertions.assertEquals(Set.of(), ExcludableSegmentField.fromFieldNames(null));
    Assertions.assertEquals(Set.of(), ExcludableSegmentField.fromFieldNames(List.of()));
    Assertions.assertEquals(
        EnumSet.of(ExcludableSegmentField.LOAD_SPEC),
        ExcludableSegmentField.fromFieldNames(List.of("loadSpec"))
    );
    Assertions.assertEquals(
        EnumSet.allOf(ExcludableSegmentField.class),
        ExcludableSegmentField.fromFieldNames(List.of("loadSpec, identifier"))
    );
  }

  /**
   * Unknown names, and names of fields that Brokers need, are ignored rather than rejected, so that a newer Broker can
   * name a field that an older Coordinator cannot leave out.
   */
  @Test
  public void testFromFieldNamesIgnoresOtherNames()
  {
    Assertions.assertEquals(
        EnumSet.of(ExcludableSegmentField.IDENTIFIER),
        ExcludableSegmentField.fromFieldNames(
            Arrays.asList("shardSpec,identifier,,bogus", null, "LOADSPEC", "lastCompactionState")
        )
    );
  }
}
