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

/** Returns the raw stored definition of a pipeline. */
public class GetPipelineDefinitionTool implements McpTool {

    private final PipelineService pipelineService;

    public GetPipelineDefinitionTool(PipelineService pipelineService) {
        this.pipelineService = pipelineService;
    }

    @Override
    public String name() {
        return "get_pipeline_definition";
    }

    @Override
    public String description() {
        return "Returns the raw YAML definition of a submitted pipeline exactly as stored "
                + "(including any ${VAR} credential placeholders).";
    }

    @Override
    public ObjectNode inputSchema() {
        ObjectNode properties = JsonSchemas.properties();
        properties.set(
                "pipeline_id",
                JsonSchemas.stringProperty("Pipeline name as returned by submit_pipeline"));
        return JsonSchemas.objectSchema(properties, "pipeline_id");
    }

    @Override
    public ObjectNode execute(JsonNode arguments) throws McpToolException {
        return pipelineService.getDefinition(arguments.required("pipeline_id").asText());
    }
}
