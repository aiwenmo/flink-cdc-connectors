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

import org.apache.flink.cdc.mcp.tools.ToolRegistry;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.NullNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

/**
 * Minimal hand-rolled JSON-RPC 2.0 handler for the Model Context Protocol over newline-delimited
 * JSON. The official MCP Java SDK requires Java 17+, so only the handful of methods needed by an
 * MCP tools server is implemented here.
 */
public class ProtocolHandler {

    private static final Logger LOG = LoggerFactory.getLogger(ProtocolHandler.class);

    public static final String PROTOCOL_VERSION = "2024-11-05";
    public static final String SERVER_NAME = "flink-cdc-mcp";

    private static final int PARSE_ERROR = -32700;
    private static final int INVALID_REQUEST = -32600;
    private static final int METHOD_NOT_FOUND = -32601;
    private static final int INVALID_PARAMS = -32602;
    private static final int INTERNAL_ERROR = -32603;

    private final ObjectMapper mapper = new ObjectMapper();
    private final ToolRegistry tools;
    private final String serverVersion;

    public ProtocolHandler(ToolRegistry tools, String serverVersion) {
        this.tools = tools;
        this.serverVersion = serverVersion;
    }

    /**
     * Handles one request line.
     *
     * @return the JSON-RPC response to write back, or {@code null} for notifications and
     *     unparseable input addressed to no request
     */
    @Nullable
    public JsonNode handleLine(String line) {
        try {
            return handleRequest(line);
        } catch (Throwable t) {
            // A single broken request must never take down the server (e.g. linkage errors
            // from connector JARs during compose-level validation).
            LOG.warn("Unhandled error while processing request line: {}", line, t);
            return errorResponse(
                    NullNode.getInstance(),
                    INTERNAL_ERROR,
                    "Internal error: "
                            + t.getClass().getSimpleName()
                            + ": "
                            + (t.getMessage() != null ? t.getMessage() : t.toString()));
        }
    }

    @Nullable
    private JsonNode handleRequest(String line) {
        JsonNode request;
        try {
            request = mapper.readTree(line);
        } catch (Exception e) {
            LOG.debug("Unparseable request line: {}", line, e);
            return errorResponse(NullNode.getInstance(), PARSE_ERROR, "Parse error: " + line);
        }
        if (request == null || !request.isObject()) {
            return errorResponse(
                    NullNode.getInstance(), INVALID_REQUEST, "Invalid Request: not a JSON object");
        }

        boolean isNotification = !request.has("id");
        JsonNode id = request.get("id");
        JsonNode methodNode = request.get("method");
        if (methodNode == null || !methodNode.isTextual()) {
            if (isNotification) {
                return null;
            }
            return errorResponse(id, INVALID_REQUEST, "Invalid Request: missing method");
        }
        String method = methodNode.asText();
        JsonNode params = request.get("params");

        // A message without an id is a notification and must never be answered (JSON-RPC 2.0).
        if (isNotification) {
            return null;
        }

        try {
            switch (method) {
                case "initialize":
                    return resultResponse(id, initializeResult());
                case "notifications/initialized":
                    return null;
                case "ping":
                    return resultResponse(id, mapper.createObjectNode());
                case "tools/list":
                    return resultResponse(id, tools.listTools());
                case "tools/call":
                    return handleToolCall(id, params);
                case "resources/list":
                    {
                        ObjectNode result = mapper.createObjectNode();
                        result.putArray("resources");
                        return resultResponse(id, result);
                    }
                case "prompts/list":
                    {
                        ObjectNode result = mapper.createObjectNode();
                        result.putArray("prompts");
                        return resultResponse(id, result);
                    }
                default:
                    if (method.startsWith("notifications/")) {
                        // Unknown notifications are ignored per JSON-RPC.
                        return null;
                    }
                    return errorResponse(id, METHOD_NOT_FOUND, "Method not found: " + method);
            }
        } catch (Exception e) {
            LOG.warn("Request {} failed", method, e);
            if (isNotification) {
                return null;
            }
            return errorResponse(
                    id,
                    INTERNAL_ERROR,
                    "Internal error: " + (e.getMessage() != null ? e.getMessage() : e.toString()));
        }
    }

    private JsonNode handleToolCall(JsonNode id, @Nullable JsonNode params) {
        if (params == null || !params.hasNonNull("name")) {
            return errorResponse(id, INVALID_PARAMS, "Invalid params: missing tool name");
        }
        String toolName = params.get("name").asText();
        if (!tools.hasTool(toolName)) {
            return errorResponse(id, INVALID_PARAMS, "Unknown tool: " + toolName);
        }
        JsonNode arguments =
                params.hasNonNull("arguments") && params.get("arguments").isObject()
                        ? params.get("arguments")
                        : mapper.createObjectNode();
        return resultResponse(id, tools.callTool(toolName, arguments));
    }

    private ObjectNode initializeResult() {
        ObjectNode result = mapper.createObjectNode();
        result.put("protocolVersion", PROTOCOL_VERSION);
        ObjectNode capabilities = mapper.createObjectNode();
        capabilities.set("tools", mapper.createObjectNode());
        result.set("capabilities", capabilities);
        ObjectNode serverInfo = mapper.createObjectNode();
        serverInfo.put("name", SERVER_NAME);
        serverInfo.put("version", serverVersion);
        result.set("serverInfo", serverInfo);
        return result;
    }

    private ObjectNode resultResponse(JsonNode id, JsonNode result) {
        ObjectNode response = mapper.createObjectNode();
        response.put("jsonrpc", "2.0");
        response.set("id", id);
        response.set("result", result);
        return response;
    }

    private ObjectNode errorResponse(JsonNode id, int code, String message) {
        ObjectNode response = mapper.createObjectNode();
        response.put("jsonrpc", "2.0");
        response.set("id", id == null ? NullNode.getInstance() : id);
        ObjectNode error = mapper.createObjectNode();
        error.put("code", code);
        error.put("message", message);
        response.set("error", error);
        return response;
    }
}
