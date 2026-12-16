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

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.error.McpToolException;
import org.apache.flink.cdc.mcp.util.PlainTextFormatter;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.ServiceLoader;
import java.util.stream.Collectors;

/**
 * Discovers connector {@link Factory factories} via {@link ServiceLoader} (using the thread context
 * class loader) and exposes their metadata to MCP tools.
 */
public class ConnectorCatalogService {

    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    /** Returns all factories visible to the current thread context class loader. */
    public List<Factory> discoverFactories() {
        List<Factory> factories = new ArrayList<>();
        for (Factory factory : ServiceLoader.load(Factory.class)) {
            if (factory != null) {
                factories.add(factory);
            }
        }
        return factories;
    }

    /** Lists connector summaries ({@code identifier}, {@code kind}, {@code factory_class}). */
    public List<ObjectNode> listConnectors() {
        return discoverFactories().stream()
                .map(ConnectorCatalogService::toSummary)
                .sorted(Comparator.comparing(node -> node.get("identifier").asText()))
                .collect(Collectors.toList());
    }

    /** Returns the factory with the given identifier, or throws {@code UNKNOWN_CONNECTOR}. */
    public Factory getFactory(String identifier) throws McpToolException {
        List<Factory> factories = discoverFactories();
        for (Factory factory : factories) {
            if (factory.identifier().equals(identifier)) {
                return factory;
            }
        }
        List<String> available =
                factories.stream().map(Factory::identifier).sorted().collect(Collectors.toList());
        throw new McpToolException(
                McpErrorCodes.UNKNOWN_CONNECTOR,
                String.format("Unknown connector \"%s\"", identifier),
                available.isEmpty()
                        ? "No connector factories found on the classpath; launch the server with "
                                + "-cp \"flink-cdc-mcp.jar:<connector-dir>/*\" or pass --jar entries"
                        : "Available connector identifiers: " + String.join(", ", available));
    }

    /** Describes a connector factory, including required and optional options. */
    public ObjectNode describe(Factory factory) {
        ObjectNode json = toSummary(factory);
        ArrayNode required = JSON.arrayNode();
        factory.requiredOptions().stream()
                .sorted(Comparator.comparing(ConfigOption::key))
                .forEach(option -> required.add(optionToJson(option)));
        ArrayNode optional = JSON.arrayNode();
        factory.optionalOptions().stream()
                .sorted(Comparator.comparing(ConfigOption::key))
                .forEach(option -> optional.add(optionToJson(option)));
        json.set("required_options", required);
        json.set("optional_options", optional);
        return json;
    }

    private static ObjectNode toSummary(Factory factory) {
        ObjectNode json = JSON.objectNode();
        json.put("identifier", factory.identifier());
        ArrayNode kinds = JSON.arrayNode();
        if (factory instanceof DataSourceFactory) {
            kinds.add("source");
        }
        if (factory instanceof DataSinkFactory) {
            kinds.add("sink");
        }
        json.set("kind", kinds);
        json.put("factory_class", factory.getClass().getName());
        return json;
    }

    private static ObjectNode optionToJson(ConfigOption<?> option) {
        ObjectNode json = JSON.objectNode();
        json.put("key", option.key());
        json.put("type", optionType(option));
        if (option.defaultValue() != null) {
            json.put("default_value", String.valueOf(option.defaultValue()));
        } else {
            json.putNull("default_value");
        }
        json.put("description", new PlainTextFormatter().format(option.description()));
        return json;
    }

    /**
     * Extracts the value type of a {@link ConfigOption}. The type accessors are package-private in
     * flink-cdc-common, so they are read reflectively, falling back to the default value's class.
     */
    private static String optionType(ConfigOption<?> option) {
        try {
            Method getClazz = ConfigOption.class.getDeclaredMethod("getClazz");
            getClazz.setAccessible(true);
            Class<?> clazz = (Class<?>) getClazz.invoke(option);
            Method isList = ConfigOption.class.getDeclaredMethod("isList");
            isList.setAccessible(true);
            boolean list = (Boolean) isList.invoke(option);
            String base = clazz.getSimpleName().toLowerCase(Locale.ROOT);
            return list ? "list<" + base + ">" : base;
        } catch (Exception e) {
            Object defaultValue = option.defaultValue();
            return defaultValue == null
                    ? "string"
                    : defaultValue.getClass().getSimpleName().toLowerCase(Locale.ROOT);
        }
    }
}
