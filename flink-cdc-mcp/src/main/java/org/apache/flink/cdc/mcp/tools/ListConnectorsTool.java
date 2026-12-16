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

import org.apache.flink.cdc.mcp.services.ConnectorCatalogService;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Lists all connector factories visible on the classpath. */
public class ListConnectorsTool implements McpTool {

    private final ConnectorCatalogService catalog;

    public ListConnectorsTool(ConnectorCatalogService catalog) {
        this.catalog = catalog;
    }

    @Override
    public String name() {
        return "list_connectors";
    }

    @Override
    public String description() {
        return "Lists all Flink CDC connector factories visible to this server, sorted by "
                + "identifier. Each entry has an identifier (the 'type' used in pipeline YAML), a "
                + "kind (source and/or sink), and the factory class.";
    }

    @Override
    public ObjectNode inputSchema() {
        return JsonSchemas.objectSchema(JsonSchemas.properties());
    }

    @Override
    public ObjectNode execute(JsonNode arguments) {
        ArrayNode connectors = JsonNodeFactory.instance.arrayNode();
        catalog.listConnectors().forEach(connectors::add);
        ObjectNode result = JsonNodeFactory.instance.objectNode();
        result.set("connectors", connectors);
        return result;
    }
}
