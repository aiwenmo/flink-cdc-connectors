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

package org.apache.flink.cdc.mcp.tools;

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.services.ConnectorCatalogService;
import org.apache.flink.cdc.mcp.services.FlinkConfigFactory;
import org.apache.flink.cdc.mcp.services.FlinkRestClient;
import org.apache.flink.cdc.mcp.services.PipelineService;
import org.apache.flink.cdc.mcp.store.FilePipelineStore;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link ValidatePipelineTool}. The values connector is on the test classpath, so
 * compose-level validation runs against real factories without starting a cluster.
 */
class ValidatePipelineToolTest {

    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    private static final String VALID_DEFINITION =
            "source:\n"
                    + "  type: values\n"
                    + "  name: source\n"
                    + "sink:\n"
                    + "  type: values\n"
                    + "  name: sink\n"
                    + "pipeline:\n"
                    + "  name: validation-test-pipeline\n"
                    + "  parallelism: 1\n";

    @TempDir private Path stateDir;

    private ValidatePipelineTool tool;

    @BeforeEach
    void setUp() throws Exception {
        ConnectorCatalogService catalog = new ConnectorCatalogService();
        PipelineService pipelineService =
                new PipelineService(
                        new Configuration(),
                        new FlinkConfigFactory(null),
                        Collections.emptyList(),
                        new FilePipelineStore(stateDir),
                        new FlinkRestClient(),
                        catalog);
        tool = new ValidatePipelineTool(pipelineService);
    }

    @Test
    void testValidDefinitionPassesComposeValidation() throws Exception {
        ObjectNode result = tool.execute(args(VALID_DEFINITION, null));
        assertThat(result.get("valid").asBoolean()).isTrue();
        assertThat(result.get("level").asText()).isEqualTo("compose");
        assertThat(result.get("errors")).isEmpty();
    }

    @Test
    void testValidDefinitionPassesParseValidation() throws Exception {
        ObjectNode result = tool.execute(args(VALID_DEFINITION, "parse"));
        assertThat(result.get("valid").asBoolean()).isTrue();
        assertThat(result.get("level").asText()).isEqualTo("parse");
    }

    @Test
    void testMalformedYamlIsSyntaxError() throws Exception {
        ObjectNode result = tool.execute(args("source: [unclosed\nsink: 1", null));
        assertThat(result.get("valid").asBoolean()).isFalse();
        assertThat(errorCode(result)).isEqualTo(McpErrorCodes.YAML_SYNTAX_ERROR);
        assertThat(result.get("errors").get(0).get("hint").asText()).contains("line");
    }

    @Test
    void testMissingSourceIsMissingField() throws Exception {
        ObjectNode result = tool.execute(args("sink:\n  type: values\n", null));
        assertThat(result.get("valid").asBoolean()).isFalse();
        assertThat(errorCode(result)).isEqualTo(McpErrorCodes.MISSING_FIELD);
        assertThat(result.get("errors").get(0).get("message").asText()).contains("source");
    }

    @Test
    void testUnknownConnectorIsUnknownConnectorAtComposeLevel() throws Exception {
        String definition =
                "source:\n"
                        + "  type: nonexistent-connector-xyz\n"
                        + "sink:\n"
                        + "  type: values\n";
        ObjectNode result = tool.execute(args(definition, "compose"));
        assertThat(result.get("valid").asBoolean()).isFalse();
        assertThat(errorCode(result)).isEqualTo(McpErrorCodes.UNKNOWN_CONNECTOR);
        // The hint keeps the available factory classes reported by the discovery utility.
        assertThat(result.get("errors").get(0).get("hint").asText())
                .contains("Available factory classes");
    }

    @Test
    void testUnknownConnectorPassesParseLevel() throws Exception {
        String definition =
                "source:\n"
                        + "  type: nonexistent-connector-xyz\n"
                        + "sink:\n"
                        + "  type: values\n";
        ObjectNode result = tool.execute(args(definition, "parse"));
        assertThat(result.get("valid").asBoolean()).isTrue();
    }

    @Test
    void testMissingEnvironmentVariableIsInvalidOption() throws Exception {
        String definition =
                "source:\n"
                        + "  type: values\n"
                        + "  password: ${FLINK_CDC_MCP_TEST_MISSING_VAR_42F9}\n"
                        + "sink:\n"
                        + "  type: values\n";
        ObjectNode result = tool.execute(args(definition, null));
        assertThat(result.get("valid").asBoolean()).isFalse();
        assertThat(errorCode(result)).isEqualTo(McpErrorCodes.INVALID_OPTION);
        assertThat(result.get("errors").get(0).get("hint").asText())
                .contains("FLINK_CDC_MCP_TEST_MISSING_VAR_42F9");
    }

    private static String errorCode(ObjectNode result) {
        return result.get("errors").get(0).get("code").asText();
    }

    private static ObjectNode args(String definition, String level) {
        ObjectNode args = JSON.objectNode();
        args.put("definition", definition);
        if (level != null) {
            args.put("level", level);
        }
        return args;
    }
}
