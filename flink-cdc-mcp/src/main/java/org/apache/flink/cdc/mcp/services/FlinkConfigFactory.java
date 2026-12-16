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

import org.apache.flink.cdc.cli.utils.FlinkEnvironmentUtils;
import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.error.McpToolException;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.core.fs.Path;

import javax.annotation.Nullable;

import java.util.Map;

/**
 * Assembles the Flink {@code Configuration} for a submission, mirroring {@code CliFrontend}: the
 * configuration is loaded from Flink home ({@code conf/config.yaml} or legacy {@code
 * conf/flink-conf.yaml}), the deployment target is set, and per-call overrides are merged last.
 * Without a Flink home an empty configuration is used (only target {@code local} works then).
 */
public class FlinkConfigFactory {

    @Nullable private final String flinkHome;

    public FlinkConfigFactory(@Nullable String flinkHome) {
        this.flinkHome = flinkHome;
    }

    @Nullable
    public String getFlinkHome() {
        return flinkHome;
    }

    public org.apache.flink.configuration.Configuration loadFlinkConfig(
            Map<String, String> overrides, @Nullable String target) throws McpToolException {
        org.apache.flink.configuration.Configuration flinkConfig;
        if (flinkHome != null) {
            try {
                org.apache.flink.cdc.common.configuration.Configuration cdcConfig =
                        FlinkEnvironmentUtils.loadFlinkConfiguration(new Path(flinkHome));
                flinkConfig =
                        org.apache.flink.configuration.Configuration.fromMap(cdcConfig.toMap());
            } catch (Exception e) {
                throw new McpToolException(
                        McpErrorCodes.INVALID_OPTION,
                        String.format(
                                "Failed to load Flink configuration from Flink home \"%s\": %s",
                                flinkHome, e.getMessage()),
                        "Check that --flink-home (or FLINK_HOME) points to a valid Flink "
                                + "installation with conf/config.yaml or conf/flink-conf.yaml");
            }
        } else {
            flinkConfig = new org.apache.flink.configuration.Configuration();
        }
        if (target != null) {
            flinkConfig.set(DeploymentOptions.TARGET, target);
        }
        overrides.forEach(flinkConfig::setString);
        return flinkConfig;
    }
}
