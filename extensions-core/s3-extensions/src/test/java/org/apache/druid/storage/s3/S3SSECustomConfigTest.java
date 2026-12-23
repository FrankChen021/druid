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

package org.apache.druid.storage.s3;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.metadata.PasswordProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class S3SSECustomConfigTest
{
  private final ObjectMapper mapper = new DefaultObjectMapper();

  /**
   * A key written as plain text, as in existing configurations, is still read.
   */
  @Test
  public void testPlainKey() throws Exception
  {
    final S3SSECustomConfig config = mapper.readValue("{\"base64EncodedKey\": \"a2V5\"}", S3SSECustomConfig.class);
    Assertions.assertEquals("a2V5", config.getBase64EncodedKey());
  }

  /**
   * The key can come from any password provider, such as an environment variable.
   */
  @Test
  public void testKeyFromPasswordProvider() throws Exception
  {
    final String variable = System.getenv().keySet().iterator().next();
    final S3SSECustomConfig config = mapper.readValue(
        "{\"base64EncodedKey\": {\"type\": \"environment\", \"variable\": \"" + variable + "\"}}",
        S3SSECustomConfig.class
    );
    Assertions.assertEquals(System.getenv(variable), config.getBase64EncodedKey());
  }

  /**
   * The key is declared as a password provider, which is how sys.configurations recognizes it as a secret.
   */
  @Test
  public void testKeyIsDeclaredAsPasswordProvider() throws Exception
  {
    Assertions.assertEquals(
        PasswordProvider.class,
        S3SSECustomConfig.class.getDeclaredField("base64EncodedKey").getType()
    );
  }

  @Test
  public void testUnsetKeyIsNull() throws Exception
  {
    Assertions.assertNull(mapper.readValue("{}", S3SSECustomConfig.class).getBase64EncodedKey());
  }
}
