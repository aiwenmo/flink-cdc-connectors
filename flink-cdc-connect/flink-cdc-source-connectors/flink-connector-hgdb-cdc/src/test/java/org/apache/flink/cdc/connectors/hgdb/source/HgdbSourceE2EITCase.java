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

package org.apache.flink.cdc.connectors.hgdb.source;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.JobListener;
import org.apache.flink.runtime.client.JobCancellationException;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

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
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * End-to-end check against a HighGo instance whose address is supplied at launch.
 *
 * <p>The test is skipped when {@code HGDB_HOSTNAME} is absent, so a normal build does not require a
 * database. Set the connection with environment variables or {@code -D} system properties:
 *
 * <pre>
 * HGDB_HOSTNAME   / hgdb.hostname   required
 * HGDB_PORT       / hgdb.port       optional, default 5866
 * HGDB_USERNAME   / hgdb.username   required
 * HGDB_PASSWORD   / hgdb.password   required
 * HGDB_DATABASE   / hgdb.database   required
 * HGDB_SCHEMA     / hgdb.schema     optional, default public
 * HGDB_PLUGIN     / hgdb.plugin     optional, default pgoutput
 * </pre>
 *
 * <p>The connecting user needs {@code CREATE} on the schema, {@code REPLICATION}, and {@code
 * wal_level=logical}. The test creates its own table, publication and replication slot, then drops
 * them.
 */
class HgdbSourceE2EITCase {

    private static final Logger LOG = LoggerFactory.getLogger(HgdbSourceE2EITCase.class);

    private static final Duration SNAPSHOT_TIMEOUT = Duration.ofMinutes(2);
    private static final Duration CHANGE_TIMEOUT = Duration.ofSeconds(90);

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void snapshotAndStreamOnConfiguredHighGo() throws Exception {
        ConnectionConfig config = ConnectionConfig.fromEnvironment();
        assumeThat(config)
                .as(
                        "HighGo address is not set. Export HGDB_HOSTNAME, HGDB_USERNAME,"
                                + " HGDB_PASSWORD and HGDB_DATABASE, then rerun HgdbSourceE2EITCase.")
                .isNotNull();

        String suffix = String.valueOf(System.currentTimeMillis() % 1_000_000_000L);
        String table = "hgdb_cdc_e2e_" + suffix;
        String slot = "hgdb_e2e_" + suffix;
        String publication = "hgdb_e2e_pub_" + suffix;
        String qualified = quote(config.schema) + "." + quote(table);
        LOG.info(
                "HighGo CDC e2e target {}:{}/{} schema {} table {} slot {} plugin {}",
                config.hostname,
                config.port,
                config.database,
                config.schema,
                table,
                slot,
                config.plugin);

        try (Connection connection = openConnection(config);
                Statement statement = connection.createStatement()) {
            logServer(statement);
            assertThat(queryString(statement, "SHOW wal_level"))
                    .as("wal_level")
                    .isEqualToIgnoringCase("logical");
            statement.execute(
                    "CREATE TABLE "
                            + qualified
                            + " (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
            statement.execute("INSERT INTO " + qualified + " VALUES (1, 'snapshot')");
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(1000L);

        Properties debezium = new Properties();
        debezium.setProperty("publication.autocreate.mode", "filtered");
        debezium.setProperty("publication.name", publication);

        BlockingQueue<String> records = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> jobFailure = new AtomicReference<>();
        env.registerJobListener(
                new JobListener() {
                    @Override
                    public void onJobSubmitted(JobClient jobClient, Throwable throwable) {
                        rememberFailure(jobFailure, throwable);
                    }

                    @Override
                    public void onJobExecuted(
                            JobExecutionResult jobExecutionResult, Throwable throwable) {
                        rememberFailure(jobFailure, throwable);
                    }
                });
        try (CloseableIterator<String> iterator =
                env.fromSource(
                                HgdbSourceBuilder.<String>builder()
                                        .hostname(config.hostname)
                                        .port(config.port)
                                        .database(config.database)
                                        .schemaList(config.schema)
                                        .tableList(config.schema + "." + table)
                                        .username(config.username)
                                        .password(config.password)
                                        .slotName(slot)
                                        .decodingPluginName(config.plugin)
                                        .debeziumProperties(debezium)
                                        .heartbeatInterval(Duration.ofSeconds(5))
                                        .deserializer(new JsonDebeziumDeserializationSchema())
                                        .build(),
                                WatermarkStrategy.noWatermarks(),
                                "hgdb-cdc-e2e")
                        .executeAndCollect()) {
            Thread reader = startReader(iterator, records, jobFailure);
            try {
                awaitRecord(records, jobFailure, HgdbSourceE2EITCase::isSnapshot, SNAPSHOT_TIMEOUT);

                try (Connection connection = openConnection(config);
                        Statement statement = connection.createStatement()) {
                    statement.execute("INSERT INTO " + qualified + " VALUES (2, 'inserted')");
                    awaitRecord(records, jobFailure, HgdbSourceE2EITCase::isInsert, CHANGE_TIMEOUT);

                    statement.execute("UPDATE " + qualified + " SET name = 'updated' WHERE id = 2");
                    awaitRecord(records, jobFailure, HgdbSourceE2EITCase::isUpdate, CHANGE_TIMEOUT);

                    statement.execute("DELETE FROM " + qualified + " WHERE id = 2");
                    awaitRecord(records, jobFailure, HgdbSourceE2EITCase::isDelete, CHANGE_TIMEOUT);
                }
            } finally {
                reader.interrupt();
            }
        } finally {
            dropArtifacts(config, qualified, slot, publication);
        }
    }

    private static Thread startReader(
            CloseableIterator<String> iterator,
            BlockingQueue<String> records,
            AtomicReference<Throwable> jobFailure) {
        Thread reader =
                new Thread(
                        () -> {
                            try {
                                while (iterator.hasNext()) {
                                    String record = iterator.next();
                                    LOG.info("CDC record: {}", record);
                                    records.put(record);
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            } catch (Throwable thrown) {
                                // Closing the collect iterator cancels the job. That is shutdown,
                                // not the database or CDC failure.
                                if (isCancellation(thrown)) {
                                    LOG.info(
                                            "CDC reader stopped because the collect job was closed");
                                    return;
                                }
                                rememberFailure(jobFailure, thrown);
                            }
                        },
                        "hgdb-cdc-e2e-reader");
        reader.setDaemon(true);
        reader.start();
        return reader;
    }

    private static void awaitRecord(
            BlockingQueue<String> records,
            AtomicReference<Throwable> jobFailure,
            Predicate<String> matcher,
            Duration timeout)
            throws InterruptedException {
        List<String> seen = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Throwable failure = jobFailure.get();
            if (failure != null) {
                throw new AssertionError("CDC job failed. Records so far: " + seen, failure);
            }
            String record = records.poll(500, TimeUnit.MILLISECONDS);
            if (record == null) {
                continue;
            }
            seen.add(record);
            if (matcher.test(record)) {
                return;
            }
        }
        throw new AssertionError(
                "Timed out after "
                        + timeout
                        + " waiting for a matching change. Records so far: "
                        + seen);
    }

    private static void rememberFailure(AtomicReference<Throwable> jobFailure, Throwable thrown) {
        if (thrown == null || isCancellation(thrown)) {
            return;
        }
        if (jobFailure.compareAndSet(null, thrown)) {
            LOG.error("HighGo CDC job failed", thrown);
        }
    }

    /** Collect clients report shutdown as cancellation. The task exception is a different type. */
    private static boolean isCancellation(Throwable thrown) {
        Throwable current = thrown;
        while (current != null) {
            if (current instanceof JobCancellationException) {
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

    private static boolean isSnapshot(String record) {
        return record.contains("\"op\":\"r\"") && record.contains("\"name\":\"snapshot\"");
    }

    private static boolean isInsert(String record) {
        return record.contains("\"op\":\"c\"") && record.contains("\"name\":\"inserted\"");
    }

    private static boolean isUpdate(String record) {
        return record.contains("\"op\":\"u\"") && record.contains("\"name\":\"updated\"");
    }

    private static boolean isDelete(String record) {
        return record.contains("\"op\":\"d\"") && record.contains("\"id\":2");
    }

    private static void dropArtifacts(
            ConnectionConfig config, String qualifiedTable, String slot, String publication) {
        try (Connection connection = openConnection(config);
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + qualifiedTable);
            statement.execute("DROP PUBLICATION IF EXISTS " + publication);
            dropSlots(statement, slot);
        } catch (SQLException e) {
            LOG.warn("Failed to drop HighGo CDC e2e artifacts", e);
        }
    }

    private static void dropSlots(Statement statement, String slotPrefix) throws SQLException {
        List<String> slots = new ArrayList<>();
        try (ResultSet resultSet =
                statement.executeQuery(
                        "SELECT slot_name FROM pg_replication_slots WHERE slot_name = '"
                                + slotPrefix
                                + "' OR slot_name LIKE '"
                                + slotPrefix
                                + "\\_%'")) {
            while (resultSet.next()) {
                slots.add(resultSet.getString(1));
            }
        }
        for (String slot : slots) {
            for (int attempt = 1; attempt <= 10; attempt++) {
                try (Statement drop = statement.getConnection().createStatement()) {
                    drop.execute("SELECT pg_drop_replication_slot('" + slot + "')");
                    LOG.info("Dropped replication slot {}", slot);
                    break;
                } catch (SQLException e) {
                    LOG.warn(
                            "Drop replication slot {} attempt {} failed: {}",
                            slot,
                            attempt,
                            e.getMessage());
                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
    }

    private static void logServer(Statement statement) {
        logQuery(statement, "version()", "SELECT version()");
        logQuery(statement, "server_version_num", "SHOW server_version_num");
        logQuery(statement, "server_version", "SHOW server_version");
        logQuery(
                statement,
                "current_user replication flag",
                "SELECT rolreplication FROM pg_roles WHERE rolname = current_user");
    }

    private static void logQuery(Statement statement, String label, String sql) {
        try {
            LOG.info("{}: {}", label, queryString(statement, sql));
        } catch (SQLException e) {
            LOG.warn("{} failed: {}", label, e.getMessage());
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
            Class.forName(HgdbSourceBuilder.JDBC_DRIVER);
        } catch (ClassNotFoundException e) {
            throw new SQLException(
                    "HighGo JDBC driver "
                            + HgdbSourceBuilder.JDBC_DRIVER
                            + " from com.highgo:HgdbJdbc:6.2.4 is not on the classpath",
                    e);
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
