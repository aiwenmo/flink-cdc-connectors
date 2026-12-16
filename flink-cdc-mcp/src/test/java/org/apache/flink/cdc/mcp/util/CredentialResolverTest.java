/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.mcp.util;

import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.error.McpToolException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CredentialResolver}. */
class CredentialResolverTest {

    @Test
    void testResolveExistingVariable() throws Exception {
        Assertions.assertThat(System.getenv()).isNotEmpty();
        Map.Entry<String, String> anyVariable = System.getenv().entrySet().iterator().next();
        String text = "password: ${" + anyVariable.getKey() + "}\nplain: value";
        String resolved = CredentialResolver.resolve(text);
        assertThat(resolved).isEqualTo("password: " + anyVariable.getValue() + "\nplain: value");
    }

    @Test
    void testResolveWithoutPlaceholdersIsIdentity() throws Exception {
        String text = "source:\n  type: values\n";
        assertThat(CredentialResolver.resolve(text)).isEqualTo(text);
    }

    @Test
    void testMissingVariableFailsWithHint() {
        String missingVariable = "FLINK_CDC_MCP_TEST_MISSING_VAR_42F9";
        assertThat(System.getenv(missingVariable)).isNull();
        Throwable thrown =
                Assertions.catchThrowable(
                        () -> CredentialResolver.resolve("password: ${" + missingVariable + "}"));
        assertThat(thrown).isInstanceOf(McpToolException.class);
        McpToolException error = (McpToolException) thrown;
        assertThat(error.getCode()).isEqualTo(McpErrorCodes.INVALID_OPTION);
        assertThat(error.getMessage()).contains(missingVariable);
        assertThat(error.getHint()).contains(missingVariable);
    }

    @Test
    void testFindPlaceholders() {
        assertThat(CredentialResolver.findPlaceholders("a ${FOO} b ${BAR_1} c $NOPE d ${}"))
                .containsExactly("FOO", "BAR_1");
        assertThat(CredentialResolver.findPlaceholders("nothing here")).isEmpty();
    }
}
