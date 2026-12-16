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

import java.util.HashMap;
import java.util.Map;

/** Submits a pipeline definition to a Flink deployment target. */
public class SubmitPipelineTool implements McpTool {

    private final PipelineService pipelineService;

    public SubmitPipelineTool(PipelineService pipelineService) {
        this.pipelineService = pipelineService;
    }

    @Override
    public String name() {
        return "submit_pipeline";
    }

    @Override
    public String description() {
        return "Submits a Flink CDC YAML pipeline definition to a Flink cluster. This starts a "
                + "long-running job (write operation). Submission is idempotent per name: "
                + "re-submitting an unchanged definition returns the existing record instead of "
                + "starting a second job. Environment variable placeholders (${VAR}) are resolved "
                + "in memory only; the raw definition is stored.";
    }

    @Override
    public ObjectNode inputSchema() {
        ObjectNode properties = JsonSchemas.properties();
        properties.set(
                "definition",
                JsonSchemas.stringProperty("The full pipeline definition as YAML text"));
        properties.set(
                "name",
                JsonSchemas.stringProperty(
                        "Optional pipeline name (defaults to the pipeline 'name' in the YAML, or "
                                + "'cdc-pipeline-<hash>')"));
        properties.set(
                "target",
                JsonSchemas.enumProperty(
                        "Deployment target (default: execution.target from the Flink "
                                + "configuration, else 'remote')",
                        "local",
                        "remote",
                        "yarn-session",
                        "yarn-application",
                        "kubernetes-application"));
        properties.set(
                "flink_config",
                JsonSchemas.stringMapProperty(
                        "Optional Flink configuration overrides (key-value strings), merged last"));
        properties.set(
                "rest_url",
                JsonSchemas.stringProperty(
                        "Optional Flink REST endpoint (default: rest.address/rest.port from the "
                                + "Flink configuration, else http://localhost:8081)"));
        return JsonSchemas.objectSchema(properties, "definition");
    }

    @Override
    public ObjectNode execute(JsonNode arguments) throws McpToolException {
        String name = arguments.hasNonNull("name") ? arguments.get("name").asText() : null;
        String target = arguments.hasNonNull("target") ? arguments.get("target").asText() : null;
        String restUrl =
                arguments.hasNonNull("rest_url") ? arguments.get("rest_url").asText() : null;
        Map<String, String> flinkConfig = new HashMap<>();
        if (arguments.hasNonNull("flink_config") && arguments.get("flink_config").isObject()) {
            arguments
                    .get("flink_config")
                    .fields()
                    .forEachRemaining(
                            entry -> flinkConfig.put(entry.getKey(), entry.getValue().asText()));
        }
        return pipelineService.submit(
                arguments.required("definition").asText(), name, target, flinkConfig, restUrl);
    }
}
