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

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.connectors.hgdb.source.HgdbSourceBuilder;
import org.apache.flink.cdc.connectors.postgres.factory.PostgresDataSourceFactory;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder;

import java.util.Map;
import java.util.Properties;

/** YAML pipeline source for HighGo. The change stream is the Postgres CDC runtime. */
public class HgdbDataSourceFactory extends PostgresDataSourceFactory {

    public static final String IDENTIFIER = "hgdb";

    public static final ConfigOption<Integer> PORT =
            ConfigOptions.key("port")
                    .intType()
                    .defaultValue(5866)
                    .withDescription("Integer port number of the HighGo database server.");

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    protected ConfigOption<Integer> portOption() {
        return PORT;
    }

    @Override
    protected void configureBuilder(PostgresSourceBuilder<?> builder) {
        builder.driverClassName(HgdbSourceBuilder.resolveDriverClassName());
    }

    @Override
    protected Properties getDbzProperties(Configuration config, Map<String, String> configMap) {
        Properties properties = super.getDbzProperties(config, configMap);
        String driverClassName = HgdbSourceBuilder.resolveDriverClassName();
        properties.setProperty(
                HgdbSourceBuilder.JDBC_SCHEME_PROPERTY, HgdbSourceBuilder.JDBC_SCHEME);
        properties.setProperty(HgdbSourceBuilder.JDBC_DRIVER_PROPERTY, driverClassName);
        return properties;
    }
}
