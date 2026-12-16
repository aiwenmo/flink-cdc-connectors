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

/** Returns the live status of a submitted pipeline job. */
public class GetPipelineStatusTool implements McpTool {

    private final PipelineService pipelineService;

    public GetPipelineStatusTool(PipelineService pipelineService) {
        this.pipelineService = pipelineService;
    }

    @Override
    public String name() {
        return "get_pipeline_status";
    }

    @Override
    public String description() {
        return "Returns the live status (state, start time, duration, etc.) of a submitted "
                + "pipeline job via the Flink REST API. Not supported for yarn-application and "
                + "kubernetes-application targets, whose stored id is a cluster id.";
    }

    @Override
    public ObjectNode inputSchema() {
        ObjectNode properties = JsonSchemas.properties();
        properties.set(
                "pipeline_id",
                JsonSchemas.stringProperty("Pipeline name as returned by submit_pipeline"));
        properties.set(
                "rest_url",
                JsonSchemas.stringProperty(
                        "Optional Flink REST endpoint overriding the one recorded at submission"));
        return JsonSchemas.objectSchema(properties, "pipeline_id");
    }

    @Override
    public ObjectNode execute(JsonNode arguments) throws McpToolException {
        String restUrl =
                arguments.hasNonNull("rest_url") ? arguments.get("rest_url").asText() : null;
        return pipelineService.getStatus(arguments.required("pipeline_id").asText(), restUrl);
    }
}
