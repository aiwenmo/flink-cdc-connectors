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

/** Cancels the job of a submitted pipeline. */
public class StopPipelineTool implements McpTool {

    private final PipelineService pipelineService;

    public StopPipelineTool(PipelineService pipelineService) {
        this.pipelineService = pipelineService;
    }

    @Override
    public String name() {
        return "stop_pipeline";
    }

    @Override
    public String description() {
        return "Cancels the Flink job of a submitted pipeline (write operation). Requires "
                + "confirm: true. Not supported for target 'local' (the job ends when this server "
                + "exits) or for yarn-application/kubernetes-application targets.";
    }

    @Override
    public ObjectNode inputSchema() {
        ObjectNode properties = JsonSchemas.properties();
        properties.set(
                "pipeline_id",
                JsonSchemas.stringProperty("Pipeline name as returned by submit_pipeline"));
        properties.set(
                "confirm",
                JsonSchemas.booleanProperty(
                        "Must be true to actually cancel the job; otherwise the call fails with "
                                + "CONFIRMATION_REQUIRED"));
        properties.set(
                "rest_url",
                JsonSchemas.stringProperty(
                        "Optional Flink REST endpoint overriding the one recorded at submission"));
        return JsonSchemas.objectSchema(properties, "pipeline_id", "confirm");
    }

    @Override
    public ObjectNode execute(JsonNode arguments) throws McpToolException {
        boolean confirm = arguments.hasNonNull("confirm") && arguments.get("confirm").asBoolean();
        String restUrl =
                arguments.hasNonNull("rest_url") ? arguments.get("rest_url").asText() : null;
        return pipelineService.stop(arguments.required("pipeline_id").asText(), confirm, restUrl);
    }
}
