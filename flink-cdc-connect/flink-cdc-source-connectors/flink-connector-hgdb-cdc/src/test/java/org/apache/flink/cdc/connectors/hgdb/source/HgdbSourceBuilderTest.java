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

import org.apache.flink.cdc.connectors.hgdb.source.config.HgdbSourceOptions;
import org.apache.flink.cdc.connectors.hgdb.table.HgdbTableFactory;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;

import org.junit.jupiter.api.Test;

import java.sql.Driver;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests HighGo defaults on top of the Postgres CDC runtime. */
class HgdbSourceBuilderTest {

    @Test
    void usesHighGoPortAndPgoutputByDefault() {
        PostgresSourceConfig config =
                HgdbSourceBuilder.<String>builder()
                        .hostname("127.0.0.1")
                        .database("highgo")
                        .username("highgo")
                        .password("highgo")
                        .slotName("flink_hg")
                        .createSourceConfigForTest();

        assertThat(config.getPort()).isEqualTo(HgdbSourceOptions.PORT.defaultValue());
        assertThat(config.getDriverClassName())
                .isIn("org.postgresql.Driver", HgdbSourceBuilder.JDBC_DRIVER);
        assertThat(config.getDbzProperties().getProperty(HgdbSourceBuilder.JDBC_DRIVER_PROPERTY))
                .isEqualTo(config.getDriverClassName());
        assertThat(config.getDbzProperties().getProperty("plugin.name")).isEqualTo("pgoutput");
        assertThat(config.getDbzProperties().getProperty(HgdbSourceBuilder.JDBC_SCHEME_PROPERTY))
                .isEqualTo(HgdbSourceBuilder.JDBC_SCHEME);
        assertThat(config.getDbzProperties().getProperty("slot.name")).isEqualTo("flink_hg");
        assertThat(new HgdbTableFactory().factoryIdentifier()).isEqualTo("hgdb-cdc");
    }

    @Test
    void explicitPortAndPluginOverrideDefaults() {
        PostgresSourceConfig config =
                HgdbSourceBuilder.<String>builder()
                        .hostname("127.0.0.1")
                        .port(5432)
                        .database("highgo")
                        .username("highgo")
                        .password("highgo")
                        .decodingPluginName("wal2json")
                        .createSourceConfigForTest();

        assertThat(config.getPort()).isEqualTo(5432);
        assertThat(config.getDbzProperties().getProperty("plugin.name")).isEqualTo("wal2json");
        assertThat(config.getDbzProperties().getProperty(HgdbSourceBuilder.JDBC_SCHEME_PROPERTY))
                .isEqualTo(HgdbSourceBuilder.JDBC_SCHEME);
    }

    @Test
    void officialDriverAcceptsHighGoUrl() throws Exception {
        Class<?> driverClass = Class.forName(HgdbSourceBuilder.JDBC_DRIVER);
        Driver driver = (Driver) driverClass.getDeclaredConstructor().newInstance();

        assertThat(driver.acceptsURL("jdbc:highgo://127.0.0.1:5866/highgo")).isTrue();
    }
}
