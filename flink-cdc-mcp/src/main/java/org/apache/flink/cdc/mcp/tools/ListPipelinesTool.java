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

import org.apache.flink.cdc.mcp.services.PipelineService;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Lists all pipelines submitted through this server. */
public class ListPipelinesTool implements McpTool {

    private final PipelineService pipelineService;

    public ListPipelinesTool(PipelineService pipelineService) {
        this.pipelineService = pipelineService;
    }

    @Override
    public String name() {
        return "list_pipelines";
    }

    @Override
    public String description() {
        return "Lists all pipelines submitted through this server (name, job id, target, REST "
                + "URL, submission time, raw definition). Each record is enriched with the live "
                + "job state when the Flink REST endpoint is reachable.";
    }

    @Override
    public ObjectNode inputSchema() {
        return JsonSchemas.objectSchema(JsonSchemas.properties());
    }

    @Override
    public ObjectNode execute(JsonNode arguments) {
        return pipelineService.listPipelines();
    }
}
