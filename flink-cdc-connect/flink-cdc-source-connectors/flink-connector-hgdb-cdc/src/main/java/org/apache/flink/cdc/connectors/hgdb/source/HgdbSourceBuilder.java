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

import org.apache.flink.cdc.common.annotation.Experimental;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;

import java.sql.Driver;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Builder for a HighGo CDC source.
 *
 * <p>HighGo streams changes through PostgreSQL logical decoding. This builder keeps that runtime
 * and applies HighGo defaults: port {@code 5866}, decoding plug-in {@code pgoutput}, and JDBC URL
 * scheme {@code highgo}. The official HighGo driver is relocated onto {@code org.postgresql} so
 * replication and type handling keep their existing casts, including SM3 authentication.
 */
@Experimental
public class HgdbSourceBuilder<T> {

    private static final int DEFAULT_PORT = 5866;
    private static final String DEFAULT_PLUGIN = "pgoutput";
    public static final String JDBC_SCHEME_PROPERTY = "database.jdbc.scheme";
    public static final String JDBC_SCHEME = "highgo";
    public static final String JDBC_DRIVER_PROPERTY = "database.jdbc.driver";
    public static final String JDBC_DRIVER = "com.highgo.jdbc.Driver";

    private final PostgresSourceBuilder<T> delegate =
            PostgresSourceBuilder.PostgresIncrementalSource.builder();
    private final Properties debeziumProperties = new Properties();

    private HgdbSourceBuilder() {
        delegate.port(DEFAULT_PORT);
        delegate.decodingPluginName(DEFAULT_PLUGIN);
        applyDebeziumProperties();
    }

    public static <T> HgdbSourceBuilder<T> builder() {
        return new HgdbSourceBuilder<>();
    }

    /** Logical decoding plug-in. {@code pgoutput} is built into HighGo V6 and V9. */
    public HgdbSourceBuilder<T> decodingPluginName(String name) {
        delegate.decodingPluginName(name);
        return this;
    }

    public HgdbSourceBuilder<T> hostname(String hostname) {
        delegate.hostname(hostname);
        return this;
    }

    /** HighGo listens on 5866 unless the instance was installed with another port. */
    public HgdbSourceBuilder<T> port(int port) {
        delegate.port(port);
        return this;
    }

    public HgdbSourceBuilder<T> database(String database) {
        delegate.database(database);
        return this;
    }

    public HgdbSourceBuilder<T> schemaList(String... schemaList) {
        delegate.schemaList(schemaList);
        return this;
    }

    public HgdbSourceBuilder<T> tableList(String... tableList) {
        delegate.tableList(tableList);
        return this;
    }

    public HgdbSourceBuilder<T> username(String username) {
        delegate.username(username);
        return this;
    }

    public HgdbSourceBuilder<T> password(String password) {
        delegate.password(password);
        return this;
    }

    public HgdbSourceBuilder<T> slotName(String slotName) {
        delegate.slotName(slotName);
        return this;
    }

    public HgdbSourceBuilder<T> serverTimeZone(String timeZone) {
        delegate.serverTimeZone(timeZone);
        return this;
    }

    public HgdbSourceBuilder<T> splitSize(int splitSize) {
        delegate.splitSize(splitSize);
        return this;
    }

    public HgdbSourceBuilder<T> splitMetaGroupSize(int splitMetaGroupSize) {
        delegate.splitMetaGroupSize(splitMetaGroupSize);
        return this;
    }

    public HgdbSourceBuilder<T> distributionFactorUpper(double distributionFactorUpper) {
        delegate.distributionFactorUpper(distributionFactorUpper);
        return this;
    }

    public HgdbSourceBuilder<T> distributionFactorLower(double distributionFactorLower) {
        delegate.distributionFactorLower(distributionFactorLower);
        return this;
    }

    public HgdbSourceBuilder<T> fetchSize(int fetchSize) {
        delegate.fetchSize(fetchSize);
        return this;
    }

    public HgdbSourceBuilder<T> connectTimeout(Duration connectTimeout) {
        delegate.connectTimeout(connectTimeout);
        return this;
    }

    public HgdbSourceBuilder<T> connectMaxRetries(int connectMaxRetries) {
        delegate.connectMaxRetries(connectMaxRetries);
        return this;
    }

    public HgdbSourceBuilder<T> connectionPoolSize(int connectionPoolSize) {
        delegate.connectionPoolSize(connectionPoolSize);
        return this;
    }

    public HgdbSourceBuilder<T> startupOptions(StartupOptions startupOptions) {
        delegate.startupOptions(startupOptions);
        return this;
    }

    public HgdbSourceBuilder<T> chunkKeyColumn(String chunkKeyColumn) {
        delegate.chunkKeyColumn(chunkKeyColumn);
        return this;
    }

    public HgdbSourceBuilder<T> debeziumProperties(Properties properties) {
        debeziumProperties.clear();
        if (properties != null) {
            debeziumProperties.putAll(properties);
        }
        applyDebeziumProperties();
        return this;
    }

    private void applyDebeziumProperties() {
        String driverClassName = resolveDriverClassName();
        delegate.driverClassName(driverClassName);
        debeziumProperties.setProperty(JDBC_SCHEME_PROPERTY, JDBC_SCHEME);
        debeziumProperties.setProperty(JDBC_DRIVER_PROPERTY, driverClassName);
        delegate.debeziumProperties(debeziumProperties);
    }

    /**
     * Prefer the relocated HighGo driver when it is already visible as {@code
     * org.postgresql.Driver}. Otherwise use the official {@code com.highgo.jdbc.Driver}.
     */
    public static String resolveDriverClassName() {
        if (acceptsHighGoUrl("org.postgresql.Driver")) {
            return "org.postgresql.Driver";
        }
        return JDBC_DRIVER;
    }

    private static boolean acceptsHighGoUrl(String className) {
        try {
            Class<?> driverClass = Class.forName(className);
            Driver driver = (Driver) driverClass.getDeclaredConstructor().newInstance();
            return driver.acceptsURL("jdbc:highgo://127.0.0.1:5866/highgo");
        } catch (ReflectiveOperationException | SQLException e) {
            return false;
        }
    }

    public HgdbSourceBuilder<T> closeIdleReaders(boolean closeIdleReaders) {
        delegate.closeIdleReaders(closeIdleReaders);
        return this;
    }

    public HgdbSourceBuilder<T> deserializer(DebeziumDeserializationSchema<T> deserializer) {
        delegate.deserializer(deserializer);
        return this;
    }

    public HgdbSourceBuilder<T> heartbeatInterval(Duration heartbeatInterval) {
        delegate.heartbeatInterval(heartbeatInterval);
        return this;
    }

    public HgdbSourceBuilder<T> skipSnapshotBackfill(boolean skipSnapshotBackfill) {
        delegate.skipSnapshotBackfill(skipSnapshotBackfill);
        return this;
    }

    public HgdbSourceBuilder<T> scanNewlyAddedTableEnabled(boolean scanNewlyAddedTableEnabled) {
        delegate.scanNewlyAddedTableEnabled(scanNewlyAddedTableEnabled);
        return this;
    }

    public HgdbSourceBuilder<T> assignUnboundedChunkFirst(boolean assignUnboundedChunkFirst) {
        delegate.assignUnboundedChunkFirst(assignUnboundedChunkFirst);
        return this;
    }

    public HgdbSourceBuilder<T> releaseSnapshotMetadataEnabled(
            boolean releaseSnapshotMetadataEnabled) {
        delegate.releaseSnapshotMetadataEnabled(releaseSnapshotMetadataEnabled);
        return this;
    }

    public HgdbSourceBuilder<T> lsnCommitCheckpointsDelay(int lsnCommitDelay) {
        delegate.lsnCommitCheckpointsDelay(lsnCommitDelay);
        return this;
    }

    public HgdbSourceBuilder<T> includePartitionedTables(boolean includePartitionedTables) {
        delegate.includePartitionedTables(includePartitionedTables);
        return this;
    }

    public HgdbSourceBuilder<T> includeDatabaseInTableId(boolean includeDatabaseInTableId) {
        delegate.includeDatabaseInTableId(includeDatabaseInTableId);
        return this;
    }

    public HgdbSourceBuilder<T> includeLogicalMessages(List<String> prefixes) {
        delegate.includeLogicalMessages(prefixes);
        return this;
    }

    public HgdbSourceBuilder<T> includeSchemaChanges(boolean includeSchemaChanges) {
        delegate.includeSchemaChanges(includeSchemaChanges);
        return this;
    }

    public PostgresSourceBuilder.PostgresIncrementalSource<T> build() {
        return delegate.build();
    }

    PostgresSourceConfig createSourceConfigForTest() {
        return (PostgresSourceConfig) delegate.getConfigFactory().create(0);
    }
}
