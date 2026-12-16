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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link FilePipelineStore}. */
class FilePipelineStoreTest {

    @TempDir private Path stateDir;

    @Test
    void testSaveAndFindRoundTrip() throws Exception {
        FilePipelineStore store = new FilePipelineStore(stateDir);
        PipelineRecord record =
                new PipelineRecord(
                        "my-pipeline",
                        "abc123",
                        "source:\n  type: values\npassword: ${DB_PASSWORD}\n",
                        "job-1",
                        "remote",
                        "http://localhost:8081",
                        1700000000000L);
        store.save(record);

        assertThat(store.find("my-pipeline")).isPresent();
        PipelineRecord loaded = store.find("my-pipeline").get();
        assertThat(loaded.getName()).isEqualTo("my-pipeline");
        assertThat(loaded.getSpecHash()).isEqualTo("abc123");
        // The raw definition with credential placeholders is persisted verbatim.
        assertThat(loaded.getDefinition()).contains("${DB_PASSWORD}");
        assertThat(loaded.getJobId()).isEqualTo("job-1");
        assertThat(loaded.getTarget()).isEqualTo("remote");
        assertThat(loaded.getRestUrl()).isEqualTo("http://localhost:8081");
        assertThat(loaded.getSubmittedAt()).isEqualTo(1700000000000L);
    }

    @Test
    void testFindUnknownName() throws Exception {
        FilePipelineStore store = new FilePipelineStore(stateDir);
        assertThat(store.find("no-such-pipeline")).isEmpty();
    }

    @Test
    void testSaveSameNameReplacesRecord() throws Exception {
        FilePipelineStore store = new FilePipelineStore(stateDir);
        store.save(record("p1", "hash-1", "job-1"));
        store.save(record("p1", "hash-2", "job-2"));

        assertThat(store.list()).hasSize(1);
        PipelineRecord loaded = store.find("p1").get();
        assertThat(loaded.getSpecHash()).isEqualTo("hash-2");
        assertThat(loaded.getJobId()).isEqualTo("job-2");
    }

    @Test
    void testReloadPersistsAcrossInstances() throws Exception {
        FilePipelineStore store = new FilePipelineStore(stateDir);
        store.save(record("p1", "hash-1", "job-1"));
        store.save(record("p2", "hash-2", "job-2"));

        FilePipelineStore reloaded = new FilePipelineStore(stateDir);
        assertThat(reloaded.list()).hasSize(2);
        assertThat(reloaded.list().get(0).getName()).isEqualTo("p1");
        assertThat(reloaded.list().get(1).getName()).isEqualTo("p2");
    }

    @Test
    void testAtomicRewriteLeavesValidJson() throws Exception {
        FilePipelineStore store = new FilePipelineStore(stateDir);
        store.save(record("p1", "hash-1", "job-1"));
        store.save(record("p2", "hash-2", "job-2"));

        Path stateFile = stateDir.resolve("pipelines.json");
        String content = new String(Files.readAllBytes(stateFile), StandardCharsets.UTF_8);
        assertThat(content).contains("\"pipelines\"").contains("p1").contains("p2");
        // No temporary files are left behind.
        assertThat(stateDir.toFile().listFiles()).hasSize(1);
    }

    private static PipelineRecord record(String name, String specHash, String jobId) {
        return new PipelineRecord(
                name, specHash, "source:\n  type: values\n", jobId, "remote", null, 1L);
    }
}
