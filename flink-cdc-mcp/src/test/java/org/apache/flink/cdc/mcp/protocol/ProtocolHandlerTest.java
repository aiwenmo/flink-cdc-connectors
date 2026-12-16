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

package org.apache.flink.cdc.mcp.protocol;

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.mcp.services.ConnectorCatalogService;
import org.apache.flink.cdc.mcp.services.FlinkConfigFactory;
import org.apache.flink.cdc.mcp.services.FlinkRestClient;
import org.apache.flink.cdc.mcp.services.PipelineService;
import org.apache.flink.cdc.mcp.store.FilePipelineStore;
import org.apache.flink.cdc.mcp.tools.DescribeConnectorTool;
import org.apache.flink.cdc.mcp.tools.GetPipelineDefinitionTool;
import org.apache.flink.cdc.mcp.tools.GetPipelineExceptionsTool;
import org.apache.flink.cdc.mcp.tools.GetPipelineStatusTool;
import org.apache.flink.cdc.mcp.tools.ListConnectorsTool;
import org.apache.flink.cdc.mcp.tools.ListPipelinesTool;
import org.apache.flink.cdc.mcp.tools.McpTool;
import org.apache.flink.cdc.mcp.tools.StopPipelineTool;
import org.apache.flink.cdc.mcp.tools.SubmitPipelineTool;
import org.apache.flink.cdc.mcp.tools.ToolRegistry;
import org.apache.flink.cdc.mcp.tools.ValidatePipelineTool;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the JSON-RPC 2.0 {@link ProtocolHandler}. */
class ProtocolHandlerTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @TempDir private Path stateDir;

    private ProtocolHandler handler;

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
        List<McpTool> tools =
                Arrays.asList(
                        new ListConnectorsTool(catalog),
                        new DescribeConnectorTool(catalog),
                        new ValidatePipelineTool(pipelineService),
                        new SubmitPipelineTool(pipelineService),
                        new ListPipelinesTool(pipelineService),
                        new GetPipelineStatusTool(pipelineService),
                        new GetPipelineExceptionsTool(pipelineService),
                        new GetPipelineDefinitionTool(pipelineService),
                        new StopPipelineTool(pipelineService));
        handler = new ProtocolHandler(new ToolRegistry(tools), "test-version");
    }

    @Test
    void testInitialize() {
        JsonNode response =
                handler.handleLine("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}");
        assertThat(response.get("jsonrpc").asText()).isEqualTo("2.0");
        assertThat(response.get("id").asInt()).isEqualTo(1);
        JsonNode result = response.get("result");
        assertThat(result.get("protocolVersion").asText()).isEqualTo("2024-11-05");
        assertThat(result.get("capabilities").has("tools")).isTrue();
        assertThat(result.get("serverInfo").get("name").asText()).isEqualTo("flink-cdc-mcp");
        assertThat(result.get("serverInfo").get("version").asText()).isEqualTo("test-version");
    }

    @Test
    void testToolsList() {
        JsonNode response =
                handler.handleLine("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}");
        assertThat(response.get("id").asInt()).isEqualTo(2);
        JsonNode tools = response.get("result").get("tools");
        assertThat(tools).hasSize(9);
        List<String> names = new ArrayList<>();
        tools.forEach(tool -> names.add(tool.get("name").asText()));
        assertThat(names)
                .containsExactlyInAnyOrder(
                        "list_connectors",
                        "describe_connector",
                        "validate_pipeline",
                        "submit_pipeline",
                        "list_pipelines",
                        "get_pipeline_status",
                        "get_pipeline_exceptions",
                        "get_pipeline_definition",
                        "stop_pipeline");
        for (JsonNode tool : tools) {
            assertThat(tool.get("description").asText()).isNotEmpty();
            assertThat(tool.get("inputSchema").get("type").asText()).isEqualTo("object");
            assertThat(tool.get("inputSchema").has("required")).isTrue();
        }
    }

    @Test
    void testToolsCallListConnectors() throws Exception {
        JsonNode response =
                handler.handleLine(
                        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"list_connectors\",\"arguments\":{}}}");
        assertThat(response.get("id").asInt()).isEqualTo(3);
        JsonNode result = response.get("result");
        assertThat(result.hasNonNull("isError")).isFalse();
        JsonNode content = result.get("content");
        assertThat(content).hasSize(1);
        assertThat(content.get(0).get("type").asText()).isEqualTo("text");
        // The text payload is pretty-printed JSON; the values connector is on the test classpath.
        JsonNode payload = MAPPER.readTree(content.get(0).get("text").asText());
        assertThat(payload.has("connectors")).isTrue();
        List<String> identifiers = new ArrayList<>();
        payload.get("connectors").forEach(c -> identifiers.add(c.get("identifier").asText()));
        assertThat(identifiers).contains("values");
    }

    @Test
    void testToolsCallUnknownTool() {
        JsonNode response =
                handler.handleLine(
                        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"no_such_tool\",\"arguments\":{}}}");
        assertThat(response.get("error").get("code").asInt()).isEqualTo(-32602);
        assertThat(response.get("error").get("message").asText()).contains("no_such_tool");
    }

    @Test
    void testUnknownMethod() {
        JsonNode response =
                handler.handleLine("{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"foo/bar\"}");
        assertThat(response.get("error").get("code").asInt()).isEqualTo(-32601);
        assertThat(response.get("id").asInt()).isEqualTo(5);
    }

    @Test
    void testMalformedJsonIsParseError() {
        JsonNode response = handler.handleLine("{not json");
        assertThat(response.get("error").get("code").asInt()).isEqualTo(-32700);
        assertThat(response.get("id").isNull()).isTrue();
    }

    @Test
    void testNotificationWithoutIdGetsNoResponse() {
        assertThat(
                        handler.handleLine(
                                "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}"))
                .isNull();
        assertThat(handler.handleLine("{\"jsonrpc\":\"2.0\",\"method\":\"initialize\"}")).isNull();
        assertThat(
                        handler.handleLine(
                                "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\"}"))
                .isNull();
    }

    @Test
    void testPing() {
        JsonNode response =
                handler.handleLine("{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"ping\"}");
        assertThat(response.get("id").asInt()).isEqualTo(6);
        assertThat(response.get("result").isObject()).isTrue();
        assertThat(response.get("result")).isEmpty();
    }

    @Test
    void testResourcesAndPromptsAreEmpty() {
        JsonNode resources =
                handler.handleLine("{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"resources/list\"}");
        assertThat(resources.get("result").get("resources")).isEmpty();
        JsonNode prompts =
                handler.handleLine("{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"prompts/list\"}");
        assertThat(prompts.get("result").get("prompts")).isEmpty();
    }
}
