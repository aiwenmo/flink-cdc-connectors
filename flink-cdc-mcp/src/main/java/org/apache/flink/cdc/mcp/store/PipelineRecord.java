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

package org.apache.flink.cdc.mcp.store;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import javax.annotation.Nullable;

/**
 * Persistent state of a submitted pipeline. The stored {@code definition} is the raw definition
 * text as supplied by the caller, including any {@code ${VAR}} credential placeholders; resolved
 * secrets are never persisted.
 */
public class PipelineRecord {

    private final String name;
    private final String specHash;
    private final String definition;
    private final String jobId;
    private final String target;

    @Nullable private final String restUrl;
    private final long submittedAt;

    public PipelineRecord(
            String name,
            String specHash,
            String definition,
            String jobId,
            String target,
            @Nullable String restUrl,
            long submittedAt) {
        this.name = name;
        this.specHash = specHash;
        this.definition = definition;
        this.jobId = jobId;
        this.target = target;
        this.restUrl = restUrl;
        this.submittedAt = submittedAt;
    }

    public String getName() {
        return name;
    }

    public String getSpecHash() {
        return specHash;
    }

    public String getDefinition() {
        return definition;
    }

    public String getJobId() {
        return jobId;
    }

    public String getTarget() {
        return target;
    }

    @Nullable
    public String getRestUrl() {
        return restUrl;
    }

    public long getSubmittedAt() {
        return submittedAt;
    }

    public ObjectNode toJson() {
        ObjectNode json = JsonNodeFactory.instance.objectNode();
        json.put("name", name);
        json.put("spec_hash", specHash);
        json.put("definition", definition);
        json.put("job_id", jobId);
        json.put("target", target);
        if (restUrl != null) {
            json.put("rest_url", restUrl);
        }
        json.put("submitted_at", submittedAt);
        return json;
    }

    public static PipelineRecord fromJson(JsonNode json) {
        return new PipelineRecord(
                json.required("name").asText(),
                json.required("spec_hash").asText(),
                json.required("definition").asText(),
                json.required("job_id").asText(),
                json.required("target").asText(),
                json.hasNonNull("rest_url") ? json.get("rest_url").asText() : null,
                json.required("submitted_at").asLong());
    }
}
