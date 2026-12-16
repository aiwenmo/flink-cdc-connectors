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

package org.apache.flink.cdc.connectors.hgdb.factory;

import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.composer.PipelineExecution;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.cdc.connectors.values.ValuesDatabase;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * YAML pipeline end-to-end check against a HighGo instance whose address is supplied at launch.
 *
 * <p>Skipped when {@code HGDB_HOSTNAME} is absent. Uses the same connection settings as {@code
 * HgdbSourceE2EITCase}.
 */
class HgdbPipelineE2EITCase {

    private static final Logger LOG = LoggerFactory.getLogger(HgdbPipelineE2EITCase.class);

    private static final Duration SNAPSHOT_TIMEOUT = Duration.ofMinutes(2);
    private static final Duration CHANGE_TIMEOUT = Duration.ofSeconds(90);

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void yamlPipelineSnapshotsAndStreams() throws Exception {
        ConnectionConfig config = ConnectionConfig.fromEnvironment();
        assumeThat(config)
                .as(
                        "HighGo address is not set. Export HGDB_HOSTNAME, HGDB_USERNAME,"
                                + " HGDB_PASSWORD and HGDB_DATABASE, then rerun HgdbPipelineE2EITCase.")
                .isNotNull();

        String suffix = String.valueOf(System.currentTimeMillis() % 1_000_000_000L);
        String table = "hgdb_cdc_yaml_" + suffix;
        String slot = "hgdb_yaml_" + suffix;
        String publication = "hgdb_yaml_pub_" + suffix;
        String qualified = quote(config.schema) + "." + quote(table);
        TableId tableId = TableId.tableId(config.schema, table);
        LOG.info(
                "HighGo YAML pipeline target {}:{}/{} table {} slot {}",
                config.hostname,
                config.port,
                config.database,
                qualified,
                slot);

        try (Connection connection = openConnection(config);
                Statement statement = connection.createStatement()) {
            assertThat(queryString(statement, "SHOW wal_level"))
                    .as("wal_level")
                    .isEqualToIgnoringCase("logical");
            statement.execute(
                    "CREATE TABLE "
                            + qualified
                            + " (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
            statement.execute("ALTER TABLE " + qualified + " REPLICA IDENTITY FULL");
            statement.execute("INSERT INTO " + qualified + " VALUES (1, 'snapshot')");
        }

        ValuesDatabase.clear();
        String yaml = pipelineYaml(config, table, slot);
        LOG.info("Pipeline YAML:\n{}", yaml.replace(config.password, "******"));
        PipelineDef pipelineDef =
                new YamlPipelineDefinitionParser().parse(yaml, new Configuration());
        FlinkPipelineComposer composer = FlinkPipelineComposer.ofMiniCluster();
        composer.getEnv().enableCheckpointing(1000L);
        PipelineExecution execution = composer.compose(pipelineDef);
        AtomicReference<Throwable> pipelineFailure = new AtomicReference<>();
        Thread executeThread =
                new Thread(
                        () -> {
                            try {
                                execution.execute();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            } catch (CancellationException ignored) {
                                // The test stops the streaming pipeline after the assertions.
                            } catch (Throwable thrown) {
                                if (!isCancellation(thrown)) {
                                    pipelineFailure.compareAndSet(null, thrown);
                                    LOG.error("HighGo YAML pipeline failed", thrown);
                                }
                            }
                        },
                        "hgdb-yaml-pipeline");
        executeThread.setDaemon(true);
        executeThread.start();

        try {
            awaitRow(tableId, "name=snapshot", pipelineFailure, SNAPSHOT_TIMEOUT);
            try (Connection connection = openConnection(config);
                    Statement statement = connection.createStatement()) {
                statement.execute("INSERT INTO " + qualified + " VALUES (2, 'inserted')");
                awaitRow(tableId, "name=inserted", pipelineFailure, CHANGE_TIMEOUT);

                statement.execute("UPDATE " + qualified + " SET name = 'updated' WHERE id = 2");
                awaitRow(tableId, "name=updated", pipelineFailure, CHANGE_TIMEOUT);

                statement.execute("DELETE FROM " + qualified + " WHERE id = 2");
                awaitAbsent(tableId, "id=2", pipelineFailure, CHANGE_TIMEOUT);
            }
            assertThat(currentRows(tableId).toString()).contains("name=snapshot");
        } finally {
            executeThread.interrupt();
            executeThread.join(Duration.ofSeconds(30).toMillis());
            dropArtifacts(config, qualified, slot, publication);
            ValuesDatabase.clear();
        }
    }

    private static void awaitRow(
            TableId tableId, String fragment, AtomicReference<Throwable> failure, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        List<String> rows = List.of();
        while (System.nanoTime() < deadline) {
            throwIfFailed(failure);
            rows = currentRows(tableId);
            if (rows.stream().anyMatch(row -> row.contains(fragment))) {
                LOG.info("Sink contains {} in {}", fragment, rows);
                return;
            }
            Thread.sleep(500L);
        }
        throw new AssertionError(
                "Timed out after " + timeout + " waiting for " + fragment + ". Rows: " + rows);
    }

    private static void awaitAbsent(
            TableId tableId, String fragment, AtomicReference<Throwable> failure, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        List<String> rows = List.of();
        while (System.nanoTime() < deadline) {
            throwIfFailed(failure);
            rows = currentRows(tableId);
            if (rows.stream().noneMatch(row -> row.contains(fragment))) {
                LOG.info("Sink no longer contains {} in {}", fragment, rows);
                return;
            }
            Thread.sleep(500L);
        }
        throw new AssertionError(
                "Timed out after "
                        + timeout
                        + " waiting for removal of "
                        + fragment
                        + ". Rows: "
                        + rows);
    }

    private static void throwIfFailed(AtomicReference<Throwable> failure) {
        Throwable thrown = failure.get();
        if (thrown != null) {
            throw new AssertionError("HighGo YAML pipeline failed", thrown);
        }
    }

    private static List<String> currentRows(TableId tableId) {
        try {
            return ValuesDatabase.getResults(tableId);
        } catch (RuntimeException tableNotReady) {
            return List.of();
        }
    }

    private static String pipelineYaml(ConnectionConfig config, String table, String slot) {
        return ""
                + "source:\n"
                + "  type: hgdb\n"
                + "  name: HighGo Source\n"
                + "  hostname: "
                + yamlQuote(config.hostname)
                + "\n"
                + "  port: "
                + config.port
                + "\n"
                + "  username: "
                + yamlQuote(config.username)
                + "\n"
                + "  password: "
                + yamlQuote(config.password)
                + "\n"
                + "  tables: "
                + yamlQuote(config.database + "." + config.schema + "." + table)
                + "\n"
                + "  slot.name: "
                + yamlQuote(slot)
                + "\n"
                + "  decoding.plugin.name: "
                + yamlQuote(config.plugin)
                + "\n"
                + "sink:\n"
                + "  type: values\n"
                + "  name: Values Sink\n"
                + "  materialized.in.memory: true\n"
                + "pipeline:\n"
                + "  parallelism: 1\n"
                + "  schema.change.behavior: EVOLVE\n";
    }

    private static String yamlQuote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static boolean isCancellation(Throwable thrown) {
        Throwable current = thrown;
        while (current != null) {
            if (current instanceof CancellationException) {
                return true;
            }
            String message = current.getMessage();
            if (message != null && message.contains("Job was cancelled")) {
                return true;
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return false;
    }

    private static void dropArtifacts(
            ConnectionConfig config, String qualifiedTable, String slot, String publication) {
        try (Connection connection = openConnection(config);
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + qualifiedTable);
            statement.execute("DROP PUBLICATION IF EXISTS " + publication);
            try (ResultSet resultSet =
                    statement.executeQuery(
                            "SELECT slot_name FROM pg_replication_slots WHERE slot_name = '"
                                    + slot
                                    + "' OR slot_name LIKE '"
                                    + slot
                                    + "\\_%'")) {
                while (resultSet.next()) {
                    String slotName = resultSet.getString(1);
                    try (Statement drop = connection.createStatement()) {
                        drop.execute("SELECT pg_drop_replication_slot('" + slotName + "')");
                    } catch (SQLException dropFailure) {
                        LOG.warn("Failed to drop replication slot {}", slotName, dropFailure);
                    }
                }
            }
        } catch (SQLException e) {
            LOG.warn("Failed to drop HighGo YAML pipeline artifacts", e);
        }
    }

    private static String queryString(Statement statement, String sql) throws SQLException {
        try (ResultSet resultSet = statement.executeQuery(sql)) {
            assertThat(resultSet.next()).isTrue();
            return resultSet.getString(1);
        }
    }

    private static Connection openConnection(ConnectionConfig config) throws SQLException {
        String url = "jdbc:highgo://" + config.hostname + ":" + config.port + "/" + config.database;
        try {
            Class.forName("com.highgo.jdbc.Driver");
        } catch (ClassNotFoundException e) {
            throw new SQLException("com.highgo.jdbc.Driver is not on the classpath", e);
        }
        return DriverManager.getConnection(url, config.username, config.password);
    }

    private static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private static final class ConnectionConfig {
        private final String hostname;
        private final int port;
        private final String username;
        private final String password;
        private final String database;
        private final String schema;
        private final String plugin;

        private ConnectionConfig(
                String hostname,
                int port,
                String username,
                String password,
                String database,
                String schema,
                String plugin) {
            this.hostname = hostname;
            this.port = port;
            this.username = username;
            this.password = password;
            this.database = database;
            this.schema = schema;
            this.plugin = plugin;
        }

        private static ConnectionConfig fromEnvironment() {
//            String hostname = value("hgdb.hostname", "HGDB_HOSTNAME");
//            String username = value("hgdb.username", "HGDB_USERNAME");
//            String password = value("hgdb.password", "HGDB_PASSWORD");
//            String database = value("hgdb.database", "HGDB_DATABASE");
            String hostname = "192.168.102.243";
            String username = "marvels";
            String password = "Db@E3#Xj9!";
            String database = "mrcp";
            if (hostname == null || username == null || password == null || database == null) {
                return null;
            }
            String portText = value("hgdb.port", "HGDB_PORT");
            int port = portText == null ? 5866 : Integer.parseInt(portText);
            String schema = value("hgdb.schema", "HGDB_SCHEMA");

            String plugin = value("hgdb.plugin", "HGDB_PLUGIN");
            return new ConnectionConfig(
                    hostname,
                    port,
                    username,
                    password,
                    database,
                    schema == null ? "public" : schema,
                    plugin == null ? "pgoutput" : plugin);
        }

        private static String value(String property, String environment) {
            String fromProperty = System.getProperty(property);
            if (fromProperty != null && !fromProperty.trim().isEmpty()) {
                return fromProperty.trim();
            }
            String fromEnvironment = System.getenv(environment);
            if (fromEnvironment != null && !fromEnvironment.trim().isEmpty()) {
                return fromEnvironment.trim();
            }
            return null;
        }
    }
}
