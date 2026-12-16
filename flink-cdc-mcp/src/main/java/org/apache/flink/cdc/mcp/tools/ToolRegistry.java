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

import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.error.McpToolException;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Holds the available {@link McpTool tools} and renders {@code tools/list} results and {@code
 * tools/call} MCP content blocks.
 */
public class ToolRegistry {

    private static final Logger LOG = LoggerFactory.getLogger(ToolRegistry.class);

    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, McpTool> tools = new LinkedHashMap<>();

    public ToolRegistry(List<McpTool> tools) {
        tools.forEach(tool -> this.tools.put(tool.name(), tool));
    }

    public boolean hasTool(String name) {
        return tools.containsKey(name);
    }

    /**
     * Builds the {@code tools/list} result: {@code {tools: [{name, description, inputSchema}]}}.
     */
    public ObjectNode listTools() {
        ObjectNode result = mapper.createObjectNode();
        ArrayNode toolList = result.putArray("tools");
        for (McpTool tool : tools.values()) {
            ObjectNode toolJson = mapper.createObjectNode();
            toolJson.put("name", tool.name());
            toolJson.put("description", tool.description());
            toolJson.set("inputSchema", tool.inputSchema());
            toolList.add(toolJson);
        }
        return result;
    }

    /**
     * Executes a tool and wraps its payload into MCP content: {@code {content: [{type: "text",
     * text: PRETTY_PRINTED_JSON}]}}. Domain errors become {@code isError: true} results with a
     * {@code {code, message, hint?}} payload instead of protocol-level errors.
     */
    public ObjectNode callTool(String name, JsonNode arguments) {
        McpTool tool = tools.get(name);
        try {
            ObjectNode payload = tool.execute(arguments);
            return textResult(payload, false);
        } catch (McpToolException e) {
            ObjectNode payload = mapper.createObjectNode();
            payload.put("code", e.getCode());
            payload.put("message", e.getMessage());
            if (e.getHint() != null) {
                payload.put("hint", e.getHint());
            }
            return textResult(payload, true);
        } catch (IllegalArgumentException e) {
            // Raised for missing or malformed tool arguments.
            ObjectNode payload = mapper.createObjectNode();
            payload.put("code", McpErrorCodes.INVALID_OPTION);
            payload.put("message", e.getMessage());
            return textResult(payload, true);
        } catch (Throwable e) {
            // Tools must never take down the server (e.g. linkage errors from connector JARs).
            LOG.warn("Tool {} failed with an unexpected error", name, e);
            ObjectNode payload = mapper.createObjectNode();
            payload.put("code", McpErrorCodes.INTERNAL_ERROR);
            payload.put(
                    "message",
                    String.format(
                            "%s: %s",
                            e.getClass().getSimpleName(),
                            e.getMessage() != null ? e.getMessage() : e.toString()));
            return textResult(payload, true);
        }
    }

    private ObjectNode textResult(ObjectNode payload, boolean isError) {
        ObjectNode result = mapper.createObjectNode();
        ArrayNode content = result.putArray("content");
        ObjectNode text = mapper.createObjectNode();
        text.put("type", "text");
        try {
            text.put("text", mapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload));
        } catch (Exception e) {
            text.put("text", payload.toString());
        }
        content.add(text);
        if (isError) {
            result.put("isError", true);
        }
        return result;
    }
}
