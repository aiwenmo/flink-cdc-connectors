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
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * A {@link PipelineStore} backed by a single JSON file ({@code pipelines.json}) inside the state
 * directory. Writes are atomic (temp file followed by a move) and all methods are synchronized.
 */
public class FilePipelineStore implements PipelineStore {

    private static final Logger LOG = LoggerFactory.getLogger(FilePipelineStore.class);
    private static final String STATE_FILE_NAME = "pipelines.json";

    private final ObjectMapper mapper = new ObjectMapper();
    private final Path stateFile;

    public FilePipelineStore(Path stateDir) throws IOException {
        Files.createDirectories(stateDir);
        this.stateFile = stateDir.resolve(STATE_FILE_NAME);
    }

    @Override
    public synchronized List<PipelineRecord> list() {
        return load();
    }

    @Override
    public synchronized Optional<PipelineRecord> find(String name) {
        return load().stream().filter(record -> record.getName().equals(name)).findFirst();
    }

    @Override
    public synchronized void save(PipelineRecord record) {
        List<PipelineRecord> records = new ArrayList<>();
        for (PipelineRecord existing : load()) {
            if (!existing.getName().equals(record.getName())) {
                records.add(existing);
            }
        }
        records.add(record);
        write(records);
    }

    private List<PipelineRecord> load() {
        List<PipelineRecord> records = new ArrayList<>();
        if (!Files.exists(stateFile)) {
            return records;
        }
        try {
            JsonNode root =
                    mapper.readTree(
                            new String(Files.readAllBytes(stateFile), StandardCharsets.UTF_8));
            JsonNode pipelines = root.path("pipelines");
            if (pipelines.isArray()) {
                for (JsonNode node : pipelines) {
                    records.add(PipelineRecord.fromJson(node));
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to read pipeline state file {}; treating it as empty", stateFile, e);
        }
        return records;
    }

    private void write(List<PipelineRecord> records) {
        ObjectNode root = mapper.createObjectNode();
        root.put("version", 1);
        ArrayNode pipelines = root.putArray("pipelines");
        records.forEach(record -> pipelines.add(record.toJson()));
        try {
            Path tempFile = Files.createTempFile(stateFile.getParent(), "pipelines", ".json.tmp");
            Files.write(
                    tempFile,
                    mapper.writerWithDefaultPrettyPrinter()
                            .writeValueAsString(root)
                            .getBytes(StandardCharsets.UTF_8));
            try {
                Files.move(
                        tempFile,
                        stateFile,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                Files.move(tempFile, stateFile, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to write pipeline state file " + stateFile, e);
        }
    }
}
