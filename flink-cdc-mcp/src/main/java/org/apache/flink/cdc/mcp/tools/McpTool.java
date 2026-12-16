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

import org.apache.flink.cdc.mcp.error.McpToolException;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** An MCP tool exposed through {@code tools/list} and {@code tools/call}. */
public interface McpTool {

    /** The tool name as used in {@code tools/call}. */
    String name();

    /** Human/agent readable description of what the tool does. */
    String description();

    /** Explicit JSON Schema describing the tool arguments. */
    ObjectNode inputSchema();

    /** Executes the tool and returns the result payload (serialized as pretty JSON text). */
    ObjectNode execute(JsonNode arguments) throws McpToolException;
}
