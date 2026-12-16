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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Small builders for the explicit JSON Schemas exposed as tool {@code inputSchema}. */
final class JsonSchemas {

    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    private JsonSchemas() {}

    static ObjectNode objectSchema(ObjectNode properties, String... requiredFields) {
        ObjectNode schema = JSON.objectNode();
        schema.put("type", "object");
        schema.set("properties", properties);
        ArrayNode required = JSON.arrayNode();
        for (String field : requiredFields) {
            required.add(field);
        }
        schema.set("required", required);
        schema.put("additionalProperties", false);
        return schema;
    }

    static ObjectNode properties() {
        return JSON.objectNode();
    }

    static ObjectNode stringProperty(String description) {
        ObjectNode property = JSON.objectNode();
        property.put("type", "string");
        property.put("description", description);
        return property;
    }

    static ObjectNode booleanProperty(String description) {
        ObjectNode property = JSON.objectNode();
        property.put("type", "boolean");
        property.put("description", description);
        return property;
    }

    static ObjectNode enumProperty(String description, String... values) {
        ObjectNode property = stringProperty(description);
        ArrayNode enumValues = JSON.arrayNode();
        for (String value : values) {
            enumValues.add(value);
        }
        property.set("enum", enumValues);
        return property;
    }

    static ObjectNode stringMapProperty(String description) {
        ObjectNode property = JSON.objectNode();
        property.put("type", "object");
        property.put("description", description);
        ObjectNode additional = JSON.objectNode();
        additional.put("type", "string");
        property.set("additionalProperties", additional);
        return property;
    }
}
