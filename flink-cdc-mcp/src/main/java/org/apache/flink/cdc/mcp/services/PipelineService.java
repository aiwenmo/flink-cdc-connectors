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

package org.apache.flink.cdc.mcp.services;

import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.composer.PipelineExecution;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.cdc.composer.flink.deployment.ComposeDeployment;
import org.apache.flink.cdc.composer.flink.deployment.K8SApplicationDeploymentExecutor;
import org.apache.flink.cdc.composer.flink.deployment.YarnApplicationDeploymentExecutor;
import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.error.McpToolException;
import org.apache.flink.cdc.mcp.store.PipelineRecord;
import org.apache.flink.cdc.mcp.store.PipelineStore;
import org.apache.flink.cdc.mcp.util.CredentialResolver;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Orchestrates pipeline validation, submission, inspection and cancellation, keeping track of
 * submitted pipelines in a {@link PipelineStore}.
 */
public class PipelineService {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineService.class);
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
    private static final String DEFAULT_TARGET = ComposeDeployment.REMOTE.getName();

    private final ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());
    private final Configuration globalPipelineConfig;
    private final FlinkConfigFactory flinkConfigFactory;
    private final List<Path> additionalJars;
    private final PipelineStore store;
    private final FlinkRestClient restClient;
    private final ConnectorCatalogService catalog;

    public PipelineService(
            Configuration globalPipelineConfig,
            FlinkConfigFactory flinkConfigFactory,
            List<Path> additionalJars,
            PipelineStore store,
            FlinkRestClient restClient,
            ConnectorCatalogService catalog) {
        this.globalPipelineConfig = globalPipelineConfig;
        this.flinkConfigFactory = flinkConfigFactory;
        this.additionalJars = additionalJars;
        this.store = store;
        this.restClient = restClient;
        this.catalog = catalog;
    }

    // ------------------------------------------------------------------------
    //  validate_pipeline
    // ------------------------------------------------------------------------

    /** Validates a pipeline definition at level {@code parse} or {@code compose} (default). */
    public ObjectNode validate(String definition, @Nullable String level) throws McpToolException {
        String effectiveLevel = level == null ? "compose" : level;
        if (!"parse".equals(effectiveLevel) && !"compose".equals(effectiveLevel)) {
            throw new McpToolException(
                    McpErrorCodes.INVALID_OPTION,
                    String.format("Unknown validation level \"%s\"", level),
                    "Supported levels are \"parse\" and \"compose\"");
        }

        String resolved;
        try {
            resolved = CredentialResolver.resolve(definition);
        } catch (McpToolException e) {
            return validationResult(effectiveLevel, e);
        }

        PipelineDef pipelineDef;
        try {
            pipelineDef = new YamlPipelineDefinitionParser().parse(resolved, globalPipelineConfig);
        } catch (Exception e) {
            return validationResult(effectiveLevel, toToolError(e));
        }

        if ("compose".equals(effectiveLevel)) {
            try {
                FlinkPipelineComposer composer =
                        FlinkPipelineComposer.ofApplicationCluster(
                                StreamExecutionEnvironment.createLocalEnvironment());
                composer.compose(pipelineDef);
            } catch (Exception e) {
                return validationResult(effectiveLevel, toToolError(e));
            }
        }
        ObjectNode result = JSON.objectNode();
        result.put("valid", true);
        result.put("level", effectiveLevel);
        result.set("errors", JSON.arrayNode());
        return result;
    }

    private ObjectNode validationResult(String level, McpToolException error) {
        ObjectNode result = JSON.objectNode();
        result.put("valid", false);
        result.put("level", level);
        ArrayNode errors = JSON.arrayNode();
        errors.add(errorToJson(error));
        result.set("errors", errors);
        return result;
    }

    // ------------------------------------------------------------------------
    //  submit_pipeline
    // ------------------------------------------------------------------------

    /** Submits a pipeline to the requested deployment target. */
    public ObjectNode submit(
            String definition,
            @Nullable String name,
            @Nullable String target,
            Map<String, String> flinkConfigOverrides,
            @Nullable String restUrl)
            throws McpToolException {
        String specHash = sha256Hex(definition);
        String resolved = CredentialResolver.resolve(definition);

        PipelineDef pipelineDef;
        try {
            pipelineDef = new YamlPipelineDefinitionParser().parse(resolved, globalPipelineConfig);
        } catch (Exception e) {
            throw toToolError(e);
        }

        String pipelineName =
                name != null && !name.trim().isEmpty()
                        ? name.trim()
                        : deriveDefaultName(definition, specHash);

        Optional<PipelineRecord> existing = store.find(pipelineName);
        if (existing.isPresent()) {
            if (existing.get().getSpecHash().equals(specHash)) {
                return submitResult(existing.get(), true, null);
            }
            throw new McpToolException(
                    McpErrorCodes.DUPLICATE_PIPELINE,
                    String.format(
                            "Pipeline \"%s\" already exists with a different definition",
                            pipelineName),
                    "Stop the existing pipeline first (stop_pipeline), or submit under a "
                            + "different name");
        }

        org.apache.flink.configuration.Configuration flinkConfig =
                flinkConfigFactory.loadFlinkConfig(flinkConfigOverrides, null);
        String targetName =
                target != null && !target.trim().isEmpty()
                        ? target.trim()
                        : flinkConfig.get(DeploymentOptions.TARGET) != null
                                ? flinkConfig.get(DeploymentOptions.TARGET)
                                : DEFAULT_TARGET;
        ComposeDeployment deployment = toDeployment(targetName);
        flinkConfig.set(DeploymentOptions.TARGET, deployment.getName());

        PipelineExecution.ExecutionInfo info;
        String hint = null;
        try {
            switch (deployment) {
                case LOCAL:
                    info =
                            FlinkPipelineComposer.ofApplicationCluster(
                                            StreamExecutionEnvironment.getExecutionEnvironment())
                                    .compose(pipelineDef)
                                    .execute();
                    hint =
                            "Target 'local' runs the job inside this MCP server process; the job "
                                    + "terminates when the server exits";
                    break;
                case REMOTE:
                case YARN_SESSION:
                    info =
                            FlinkPipelineComposer.ofRemoteCluster(flinkConfig, additionalJars)
                                    .compose(pipelineDef)
                                    .execute();
                    break;
                case YARN_APPLICATION:
                    info = deployYarnApplication(resolved, flinkConfig);
                    break;
                case KUBERNETES_APPLICATION:
                    info = deployKubernetesApplication(resolved, flinkConfig);
                    break;
                default:
                    throw new McpToolException(
                            McpErrorCodes.INVALID_OPTION,
                            String.format("Unsupported deployment target \"%s\"", targetName));
            }
        } catch (McpToolException e) {
            throw e;
        } catch (Exception e) {
            throw toToolError(e);
        }

        String endpoint = resolveRestUrl(restUrl, flinkConfig);
        PipelineRecord record =
                new PipelineRecord(
                        pipelineName,
                        specHash,
                        definition,
                        info.getId(),
                        deployment.getName(),
                        endpoint,
                        System.currentTimeMillis());
        store.save(record);
        LOG.info(
                "Submitted pipeline \"{}\" (job id {}) to target {}",
                pipelineName,
                info.getId(),
                deployment.getName());
        return submitResult(record, false, hint);
    }

    private PipelineExecution.ExecutionInfo deployYarnApplication(
            String resolvedDefinition, org.apache.flink.configuration.Configuration flinkConfig)
            throws Exception {
        String flinkHome = flinkConfigFactory.getFlinkHome();
        if (flinkHome == null) {
            throw new McpToolException(
                    McpErrorCodes.INVALID_OPTION,
                    "Target 'yarn-application' requires a Flink home",
                    "Start the server with --flink-home or set the FLINK_HOME environment variable; "
                            + "FLINK_CDC_HOME with lib/flink-cdc-dist-*.jar is required as well");
        }
        // The YARN application executor reads the pipeline definition from a file path.
        java.nio.file.Path tempFile = Files.createTempFile("flink-cdc-mcp-", ".yaml");
        Files.write(tempFile, resolvedDefinition.getBytes(StandardCharsets.UTF_8));
        tempFile.toFile().deleteOnExit();
        CommandLine commandLine =
                new DefaultParser()
                        .parse(new Options(), new String[] {tempFile.toAbsolutePath().toString()});
        return new YarnApplicationDeploymentExecutor()
                .deploy(commandLine, flinkConfig, additionalJars, new Path(flinkHome));
    }

    private PipelineExecution.ExecutionInfo deployKubernetesApplication(
            String resolvedDefinition, org.apache.flink.configuration.Configuration flinkConfig)
            throws Exception {
        // The K8s application executor passes the pipeline definition text verbatim to
        // CliExecutor.main, which parses args[0] as YAML text.
        String flinkHome = flinkConfigFactory.getFlinkHome();
        CommandLine commandLine =
                new DefaultParser().parse(new Options(), new String[] {resolvedDefinition.trim()});
        return new K8SApplicationDeploymentExecutor()
                .deploy(
                        commandLine,
                        flinkConfig,
                        additionalJars,
                        flinkHome != null ? new Path(flinkHome) : null);
    }

    private ObjectNode submitResult(
            PipelineRecord record, boolean deduplicated, @Nullable String hint) {
        ObjectNode result = JSON.objectNode();
        result.put("pipeline_id", record.getName());
        result.put("job_id", record.getJobId());
        result.put("target", record.getTarget());
        if (record.getRestUrl() != null) {
            result.put("rest_url", record.getRestUrl());
        }
        result.put("deduplicated", deduplicated);
        if (hint != null) {
            result.put("hint", hint);
        }
        return result;
    }

    // ------------------------------------------------------------------------
    //  list_pipelines
    // ------------------------------------------------------------------------

    /** Lists stored pipeline records, enriching them with the live job state when reachable. */
    public ObjectNode listPipelines() {
        ObjectNode result = JSON.objectNode();
        ArrayNode pipelines = JSON.arrayNode();
        for (PipelineRecord record : store.list()) {
            ObjectNode json = record.toJson();
            String state = fetchJobState(record);
            if (state != null) {
                json.put("state", state);
            }
            pipelines.add(json);
        }
        result.set("pipelines", pipelines);
        return result;
    }

    @Nullable
    private String fetchJobState(PipelineRecord record) {
        if (record.getRestUrl() == null || isApplicationModeTarget(record)) {
            return null;
        }
        try {
            JsonNode overview = restClient.get(record.getRestUrl(), "/jobs/overview");
            for (JsonNode job : overview.path("jobs")) {
                if (record.getJobId().equalsIgnoreCase(job.path("jid").asText())) {
                    return job.path("state").asText(null);
                }
            }
        } catch (Exception e) {
            LOG.debug(
                    "Could not fetch live state of pipeline \"{}\": {}",
                    record.getName(),
                    e.getMessage());
        }
        return null;
    }

    // ------------------------------------------------------------------------
    //  get_pipeline_status / get_pipeline_exceptions / get_pipeline_definition
    // ------------------------------------------------------------------------

    /** Returns the live status of a submitted pipeline job via the Flink REST API. */
    public ObjectNode getStatus(String pipelineId, @Nullable String restUrl)
            throws McpToolException {
        PipelineRecord record = findRecord(pipelineId);
        requireQueryableTarget(record, "get_pipeline_status");
        JsonNode job = restGet(record, restUrl, "/jobs/" + record.getJobId());
        ObjectNode result = JSON.objectNode();
        result.put("pipeline_id", record.getName());
        result.put("job_id", record.getJobId());
        if (job.isObject()) {
            result.setAll((ObjectNode) job);
        }
        return result;
    }

    /** Returns the live exception report of a submitted pipeline job via the Flink REST API. */
    public ObjectNode getExceptions(String pipelineId, @Nullable String restUrl)
            throws McpToolException {
        PipelineRecord record = findRecord(pipelineId);
        requireQueryableTarget(record, "get_pipeline_exceptions");
        JsonNode exceptions =
                restGet(record, restUrl, "/jobs/" + record.getJobId() + "/exceptions");
        ObjectNode result = JSON.objectNode();
        result.put("pipeline_id", record.getName());
        result.put("job_id", record.getJobId());
        result.set("exceptions", exceptions);
        return result;
    }

    /** Returns the raw stored definition of a pipeline. */
    public ObjectNode getDefinition(String pipelineId) throws McpToolException {
        PipelineRecord record = findRecord(pipelineId);
        ObjectNode result = JSON.objectNode();
        result.put("name", record.getName());
        result.put("definition", record.getDefinition());
        return result;
    }

    // ------------------------------------------------------------------------
    //  stop_pipeline
    // ------------------------------------------------------------------------

    /** Cancels the job of a submitted pipeline via the Flink REST API. */
    public ObjectNode stop(String pipelineId, boolean confirm, @Nullable String restUrl)
            throws McpToolException {
        PipelineRecord record = findRecord(pipelineId);
        if (!confirm) {
            throw new McpToolException(
                    McpErrorCodes.CONFIRMATION_REQUIRED,
                    String.format(
                            "Stopping pipeline \"%s\" cancels Flink job %s and cannot be undone",
                            record.getName(), record.getJobId()),
                    "Re-call stop_pipeline with confirm: true to proceed");
        }
        if (ComposeDeployment.LOCAL.getName().equals(record.getTarget())) {
            throw new McpToolException(
                    McpErrorCodes.UNSUPPORTED_OPERATION,
                    "Pipelines with target 'local' cannot be stopped via REST",
                    "The job runs inside this MCP server process and terminates when the server "
                            + "exits");
        }
        requireQueryableTarget(record, "stop_pipeline");
        restPatch(record, restUrl, "/jobs/" + record.getJobId() + "?mode=cancel");
        ObjectNode result = JSON.objectNode();
        result.put("stopped", true);
        result.put("job_id", record.getJobId());
        return result;
    }

    // ------------------------------------------------------------------------
    //  Helpers
    // ------------------------------------------------------------------------

    private PipelineRecord findRecord(String pipelineId) throws McpToolException {
        return store.find(pipelineId)
                .orElseThrow(
                        () ->
                                new McpToolException(
                                        McpErrorCodes.JOB_NOT_FOUND,
                                        String.format("Unknown pipeline \"%s\"", pipelineId),
                                        "Use list_pipelines to see the submitted pipelines"));
    }

    /** Application-mode targets store a cluster id, not a Flink job id. */
    private static boolean isApplicationModeTarget(PipelineRecord record) {
        return ComposeDeployment.YARN_APPLICATION.getName().equals(record.getTarget())
                || ComposeDeployment.KUBERNETES_APPLICATION.getName().equals(record.getTarget());
    }

    private static void requireQueryableTarget(PipelineRecord record, String toolName)
            throws McpToolException {
        if (isApplicationModeTarget(record)) {
            boolean yarn = ComposeDeployment.YARN_APPLICATION.getName().equals(record.getTarget());
            throw new McpToolException(
                    McpErrorCodes.UNSUPPORTED_OPERATION,
                    String.format(
                            "%s is not supported for target '%s': the stored id \"%s\" is a %s cluster id, not a Flink job id",
                            toolName,
                            record.getTarget(),
                            record.getJobId(),
                            yarn ? "YARN application" : "Kubernetes"),
                    yarn
                            ? "Inspect the job via the Flink web UI of the YARN application cluster, or manage it with 'yarn application -kill "
                                    + record.getJobId()
                                    + "'"
                            : "Inspect the job via the Flink web UI of the Kubernetes application cluster, or manage it with kubectl");
        }
    }

    private JsonNode restGet(PipelineRecord record, @Nullable String restUrl, String path)
            throws McpToolException {
        String baseUrl = resolveRecordRestUrl(record, restUrl);
        try {
            return restClient.get(baseUrl, path);
        } catch (IOException e) {
            throw unreachable(baseUrl, e);
        }
    }

    private void restPatch(PipelineRecord record, @Nullable String restUrl, String path)
            throws McpToolException {
        String baseUrl = resolveRecordRestUrl(record, restUrl);
        try {
            restClient.patch(baseUrl, path);
        } catch (IOException e) {
            throw unreachable(baseUrl, e);
        }
    }

    private static String resolveRecordRestUrl(PipelineRecord record, @Nullable String restUrl)
            throws McpToolException {
        if (restUrl != null && !restUrl.trim().isEmpty()) {
            return FlinkRestClient.normalizeBaseUrl(restUrl);
        }
        if (record.getRestUrl() != null) {
            return record.getRestUrl();
        }
        throw new McpToolException(
                McpErrorCodes.FLINK_UNREACHABLE,
                String.format("No REST endpoint known for pipeline \"%s\"", record.getName()),
                "Pass rest_url explicitly");
    }

    private static McpToolException unreachable(String baseUrl, IOException e) {
        return new McpToolException(
                McpErrorCodes.FLINK_UNREACHABLE,
                String.format(
                        "Flink REST endpoint %s is not reachable: %s", baseUrl, e.getMessage()),
                "Check that the Flink cluster is running and rest.address/rest.port (or the "
                        + "rest_url argument) are correct");
    }

    private static String resolveRestUrl(
            @Nullable String restUrl, org.apache.flink.configuration.Configuration flinkConfig) {
        if (restUrl != null && !restUrl.trim().isEmpty()) {
            return FlinkRestClient.normalizeBaseUrl(restUrl);
        }
        String address = flinkConfig.get(RestOptions.ADDRESS);
        int port = flinkConfig.get(RestOptions.PORT);
        String host = address != null && !address.trim().isEmpty() ? address.trim() : "localhost";
        return "http://" + host + ":" + port;
    }

    private static ComposeDeployment toDeployment(String targetName) throws McpToolException {
        try {
            return ComposeDeployment.getDeploymentFromName(targetName);
        } catch (IllegalArgumentException e) {
            throw new McpToolException(
                    McpErrorCodes.INVALID_OPTION,
                    e.getMessage(),
                    "Supported targets: local, remote, yarn-session, yarn-application, "
                            + "kubernetes-application");
        }
    }

    /** Maps parser/composer/deployment exceptions to stable tool error codes. */
    private McpToolException toToolError(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            String message = current.getMessage() == null ? "" : current.getMessage();
            if (current instanceof JsonProcessingException) {
                JsonProcessingException jsonError = (JsonProcessingException) current;
                String hint =
                        jsonError.getLocation() != null
                                ? String.format(
                                        "line %d, column %d",
                                        jsonError.getLocation().getLineNr(),
                                        jsonError.getLocation().getColumnNr())
                                : null;
                return new McpToolException(
                        McpErrorCodes.YAML_SYNTAX_ERROR, jsonError.getOriginalMessage(), hint);
            }
            if (message.contains("Missing required field")) {
                return new McpToolException(
                        McpErrorCodes.MISSING_FIELD,
                        message,
                        "Add the missing field to the pipeline definition; use describe_connector "
                                + "to inspect connector options");
            }
            if (message.contains("Cannot find factory with identifier")) {
                String hint = message;
                if (catalog.discoverFactories().isEmpty()) {
                    hint =
                            message
                                    + "\nNo connector jars on classpath; launch with -cp "
                                    + "\"flink-cdc-mcp.jar:<connector-dir>/*\" or pass --jar entries";
                }
                return new McpToolException(
                        McpErrorCodes.UNKNOWN_CONNECTOR, firstLine(message), hint);
            }
            if (current instanceof java.net.ConnectException
                    || message.contains("Connection refused")) {
                return new McpToolException(
                        McpErrorCodes.FLINK_UNREACHABLE,
                        message,
                        "Check that the Flink cluster is running and reachable from this host");
            }
        }
        if (error instanceof IllegalArgumentException) {
            return new McpToolException(McpErrorCodes.INVALID_OPTION, error.getMessage());
        }
        String message = error.getMessage() != null ? error.getMessage() : error.toString();
        return new McpToolException(
                McpErrorCodes.INTERNAL_ERROR, error.getClass().getSimpleName() + ": " + message);
    }

    private static ObjectNode errorToJson(McpToolException error) {
        ObjectNode json = JSON.objectNode();
        json.put("code", error.getCode());
        json.put("message", error.getMessage());
        if (error.getHint() != null) {
            json.put("hint", error.getHint());
        }
        return json;
    }

    private String deriveDefaultName(String rawDefinition, String specHash) {
        try {
            JsonNode nameNode = yamlMapper.readTree(rawDefinition).path("pipeline").path("name");
            if (nameNode.isTextual() && !nameNode.asText().trim().isEmpty()) {
                return nameNode.asText().trim();
            }
        } catch (Exception e) {
            LOG.debug("Could not extract pipeline name from definition", e);
        }
        return "cdc-pipeline-" + specHash.substring(0, 8);
    }

    private static String firstLine(String message) {
        int newline = message.indexOf('\n');
        return newline >= 0 ? message.substring(0, newline) : message;
    }

    private static String sha256Hex(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
