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
import org.apache.flink.cdc.mcp.services.PipelineService;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Validates a pipeline definition without submitting it. */
public class ValidatePipelineTool implements McpTool {

    private final PipelineService pipelineService;

    public ValidatePipelineTool(PipelineService pipelineService) {
        this.pipelineService = pipelineService;
    }

    @Override
    public String name() {
        return "validate_pipeline";
    }

    @Override
    public String description() {
        return "Validates a Flink CDC YAML pipeline definition without submitting it. Level "
                + "'parse' checks YAML syntax and required fields; level 'compose' (default) "
                + "additionally resolves connector factories and their options. Environment "
                + "variable placeholders (${VAR}) are resolved in memory only.";
    }

    @Override
    public ObjectNode inputSchema() {
        ObjectNode properties = JsonSchemas.properties();
        properties.set(
                "definition",
                JsonSchemas.stringProperty("The full pipeline definition as YAML text"));
        properties.set(
                "level",
                JsonSchemas.enumProperty(
                        "Validation depth (default: compose)", "parse", "compose"));
        return JsonSchemas.objectSchema(properties, "definition");
    }

    @Override
    public ObjectNode execute(JsonNode arguments) throws McpToolException {
        String level = arguments.hasNonNull("level") ? arguments.get("level").asText() : null;
        return pipelineService.validate(arguments.required("definition").asText(), level);
    }
}
