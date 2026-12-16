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

package org.apache.flink.cdc.mcp;

import org.apache.flink.cdc.cli.utils.ConfigurationUtils;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.mcp.protocol.ProtocolHandler;
import org.apache.flink.cdc.mcp.services.ConnectorCatalogService;
import org.apache.flink.cdc.mcp.services.FlinkConfigFactory;
import org.apache.flink.cdc.mcp.services.FlinkRestClient;
import org.apache.flink.cdc.mcp.services.PipelineService;
import org.apache.flink.cdc.mcp.store.FilePipelineStore;
import org.apache.flink.cdc.mcp.store.PipelineStore;
import org.apache.flink.cdc.mcp.tools.DescribeConnectorTool;
import org.apache.flink.cdc.mcp.tools.GetPipelineDefinitionTool;
import org.apache.flink.cdc.mcp.tools.GetPipelineExceptionsTool;
import org.apache.flink.cdc.mcp.tools.GetPipelineStatusTool;
import org.apache.flink.cdc.mcp.tools.ListConnectorsTool;
import org.apache.flink.cdc.mcp.tools.ListPipelinesTool;
import org.apache.flink.cdc.mcp.tools.McpTool;
import org.apache.flink.cdc.mcp.tools.StopPipelineTool;
import org.apache.flink.cdc.mcp.tools.SubmitPipelineTool;
import org.apache.flink.cdc.mcp.tools.ToolRegistry;
import org.apache.flink.cdc.mcp.tools.ValidatePipelineTool;
import org.apache.flink.cdc.mcp.transport.StdioTransport;
import org.apache.flink.core.fs.Path;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

/**
 * Entry point of the Flink CDC MCP server: a stdio Model Context Protocol server that lets AI
 * agents manage Flink CDC YAML pipelines.
 *
 * <p>Launch it with the connector JARs on the classpath, e.g. {@code java -cp
 * "flink-cdc-mcp.jar:CONNECTOR_DIR/*" org.apache.flink.cdc.mcp.FlinkCdcMcpServer}, optionally with
 * {@code --flink-home}, {@code --jar} (repeatable), {@code --global-config}, and {@code
 * --state-dir} arguments. All request handling runs on the main thread so that the thread context
 * class loader used for connector discovery stays effective.
 */
public class FlinkCdcMcpServer {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkCdcMcpServer.class);

    private static final String FLINK_HOME_ENV_VAR = "FLINK_HOME";
    private static final String FLINK_CDC_HOME_ENV_VAR = "FLINK_CDC_HOME";
    private static final String DEFAULT_STATE_DIR = ".flink-cdc-mcp";
    private static final String VERSION_RESOURCE = "flink-cdc-mcp-version.properties";

    public static void main(String[] args) throws Exception {
        ServerArgs serverArgs = parseArgs(args);
        if (serverArgs == null) {
            // Help was printed.
            return;
        }

        // Make connector JARs visible to ServiceLoader-based factory discovery. Everything below
        // runs on the main thread, so the thread context class loader sticks.
        if (!serverArgs.jarFiles.isEmpty()) {
            List<URL> urls = new ArrayList<>();
            for (File jarFile : serverArgs.jarFiles) {
                urls.add(jarFile.toURI().toURL());
            }
            URLClassLoader connectorClassLoader =
                    new URLClassLoader(
                            urls.toArray(new URL[0]),
                            Thread.currentThread().getContextClassLoader());
            Thread.currentThread().setContextClassLoader(connectorClassLoader);
        }

        Configuration globalPipelineConfig = loadGlobalConfig(serverArgs.globalConfigPath);

        String flinkHome =
                serverArgs.flinkHome != null
                        ? serverArgs.flinkHome
                        : System.getenv(FLINK_HOME_ENV_VAR);
        if (flinkHome == null) {
            LOG.warn(
                    "Neither --flink-home nor the FLINK_HOME environment variable is set; only "
                            + "target 'local' will work without a Flink configuration");
        }

        java.nio.file.Path stateDir =
                serverArgs.stateDir != null
                        ? java.nio.file.Paths.get(serverArgs.stateDir)
                        : java.nio.file.Paths.get(
                                System.getProperty("user.home"), DEFAULT_STATE_DIR);

        List<Path> additionalJars = new ArrayList<>();
        for (File jarFile : serverArgs.jarFiles) {
            additionalJars.add(new Path(jarFile.getAbsolutePath()));
        }

        ConnectorCatalogService catalog = new ConnectorCatalogService();
        PipelineStore store = new FilePipelineStore(stateDir);
        PipelineService pipelineService =
                new PipelineService(
                        globalPipelineConfig,
                        new FlinkConfigFactory(flinkHome),
                        additionalJars,
                        store,
                        new FlinkRestClient(),
                        catalog);

        List<McpTool> tools =
                Arrays.asList(
                        new ListConnectorsTool(catalog),
                        new DescribeConnectorTool(catalog),
                        new ValidatePipelineTool(pipelineService),
                        new SubmitPipelineTool(pipelineService),
                        new ListPipelinesTool(pipelineService),
                        new GetPipelineStatusTool(pipelineService),
                        new GetPipelineExceptionsTool(pipelineService),
                        new GetPipelineDefinitionTool(pipelineService),
                        new StopPipelineTool(pipelineService));
        ProtocolHandler handler = new ProtocolHandler(new ToolRegistry(tools), loadVersion());

        LOG.info(
                "Starting {} {} (state dir: {}, flink home: {})",
                ProtocolHandler.SERVER_NAME,
                loadVersion(),
                stateDir,
                flinkHome != null ? flinkHome : "<unset>");
        new StdioTransport(handler).run(System.in, System.out);
    }

    private static Configuration loadGlobalConfig(@Nullable String globalConfigPath)
            throws Exception {
        if (globalConfigPath != null) {
            LOG.info("Using global config from --global-config: {}", globalConfigPath);
            return ConfigurationUtils.loadConfigFile(new Path(globalConfigPath));
        }
        String flinkCdcHome = System.getenv(FLINK_CDC_HOME_ENV_VAR);
        if (flinkCdcHome != null) {
            File defaultGlobalConfig = new File(new File(flinkCdcHome, "conf"), "flink-cdc.yaml");
            if (defaultGlobalConfig.isFile()) {
                LOG.info(
                        "Using global config from FLINK_CDC_HOME: {}",
                        defaultGlobalConfig.getAbsolutePath());
                return ConfigurationUtils.loadConfigFile(
                        new Path(defaultGlobalConfig.getAbsolutePath()));
            }
        }
        LOG.info("No global pipeline configuration found; using an empty configuration");
        return new Configuration();
    }

    private static String loadVersion() {
        Properties properties = new Properties();
        try (InputStream in =
                FlinkCdcMcpServer.class.getClassLoader().getResourceAsStream(VERSION_RESOURCE)) {
            if (in != null) {
                properties.load(in);
                String version = properties.getProperty("version");
                if (version != null && !version.trim().isEmpty()) {
                    return version.trim();
                }
            }
        } catch (Exception e) {
            LOG.debug("Could not read {}", VERSION_RESOURCE, e);
        }
        return "unknown";
    }

    @Nullable
    private static ServerArgs parseArgs(String[] args) {
        ServerArgs serverArgs = new ServerArgs();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            String value = i + 1 < args.length ? args[i + 1] : null;
            switch (arg) {
                case "--flink-home":
                    serverArgs.flinkHome = requireValue(arg, value);
                    i++;
                    break;
                case "--jar":
                    serverArgs.jarFiles.addAll(expandJarEntry(requireValue(arg, value)));
                    i++;
                    break;
                case "--global-config":
                    serverArgs.globalConfigPath = requireValue(arg, value);
                    i++;
                    break;
                case "--state-dir":
                    serverArgs.stateDir = requireValue(arg, value);
                    i++;
                    break;
                case "--help":
                case "-h":
                    printUsage();
                    return null;
                default:
                    printUsage();
                    throw new IllegalArgumentException("Unknown argument: " + arg);
            }
        }
        return serverArgs;
    }

    /** A --jar entry may point to a JAR file or to a directory of JAR files. */
    private static List<File> expandJarEntry(String entry) {
        File file = new File(entry);
        List<File> jarFiles = new ArrayList<>();
        if (file.isDirectory()) {
            File[] jars = file.listFiles((dir, name) -> name.endsWith(".jar"));
            if (jars != null) {
                jarFiles.addAll(Arrays.asList(jars));
            }
        } else {
            jarFiles.add(file);
        }
        return jarFiles;
    }

    private static String requireValue(String arg, @Nullable String value) {
        if (value == null) {
            throw new IllegalArgumentException("Missing value for argument " + arg);
        }
        return value;
    }

    private static void printUsage() {
        System.err.println(
                "Usage: java -cp \"flink-cdc-mcp.jar:<connector-dir>/*\" "
                        + "org.apache.flink.cdc.mcp.FlinkCdcMcpServer [options]\n"
                        + "Options:\n"
                        + "  --flink-home <path>     Flink installation directory (default: "
                        + "$FLINK_HOME)\n"
                        + "  --jar <path>            Connector JAR or directory of JARs; "
                        + "repeatable\n"
                        + "  --global-config <path>  Global pipeline configuration file "
                        + "(default: $FLINK_CDC_HOME/conf/flink-cdc.yaml if present)\n"
                        + "  --state-dir <path>      Directory for pipeline state (default: "
                        + "~/.flink-cdc-mcp)\n"
                        + "  --help                  Print this message");
    }

    private static final class ServerArgs {
        @Nullable private String flinkHome;
        private final List<File> jarFiles = new ArrayList<>();
        @Nullable private String globalConfigPath;
        @Nullable private String stateDir;
    }
}
