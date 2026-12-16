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

package org.apache.flink.cdc.mcp.tools;

import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.mcp.error.McpToolException;
import org.apache.flink.cdc.mcp.services.ConnectorCatalogService;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Describes a connector factory, including required and optional options. */
public class DescribeConnectorTool implements McpTool {

    private final ConnectorCatalogService catalog;

    public DescribeConnectorTool(ConnectorCatalogService catalog) {
        this.catalog = catalog;
    }

    @Override
    public String name() {
        return "describe_connector";
    }

    @Override
    public String description() {
        return "Describes one connector: its kind (source and/or sink) and its required and "
                + "optional options with key, type, default value, and description. Use this "
                + "before writing a pipeline definition for an unfamiliar connector.";
    }

    @Override
    public ObjectNode inputSchema() {
        ObjectNode properties = JsonSchemas.properties();
        properties.set(
                "name",
                JsonSchemas.stringProperty(
                        "Connector identifier, e.g. 'mysql-cdc' (see list_connectors)"));
        return JsonSchemas.objectSchema(properties, "name");
    }

    @Override
    public ObjectNode execute(JsonNode arguments) throws McpToolException {
        Factory factory = catalog.getFactory(arguments.required("name").asText());
        return catalog.describe(factory);
    }
}
