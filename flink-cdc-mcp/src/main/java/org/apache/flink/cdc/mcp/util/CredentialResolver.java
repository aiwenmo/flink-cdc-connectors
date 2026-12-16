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

package org.apache.flink.cdc.mcp.util;

import org.apache.flink.cdc.mcp.error.McpErrorCodes;
import org.apache.flink.cdc.mcp.error.McpToolException;

import java.util.LinkedHashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves {@code ${VAR}} placeholders in pipeline definitions from process environment variables.
 * Resolution happens in memory only, right before parsing or submitting; the raw definition text
 * with placeholders is what gets persisted, so secrets never hit the state file.
 */
public final class CredentialResolver {

    private static final Pattern PLACEHOLDER_PATTERN =
            Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)\\}");

    private CredentialResolver() {}

    /** Returns all placeholder variable names occurring in the given text. */
    public static Set<String> findPlaceholders(String text) {
        Set<String> variables = new LinkedHashSet<>();
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(text);
        while (matcher.find()) {
            variables.add(matcher.group(1));
        }
        return variables;
    }

    /**
     * Replaces every {@code ${VAR}} occurrence with the value of the corresponding environment
     * variable.
     *
     * @throws McpToolException if a referenced environment variable is not set
     */
    public static String resolve(String text) throws McpToolException {
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(text);
        StringBuffer resolved = new StringBuffer();
        while (matcher.find()) {
            String variable = matcher.group(1);
            String value = System.getenv(variable);
            if (value == null) {
                throw new McpToolException(
                        McpErrorCodes.INVALID_OPTION,
                        String.format(
                                "Pipeline definition references environment variable \"%s\", which is not set",
                                variable),
                        String.format(
                                "Export the environment variable \"%s\" before calling this tool, or remove the ${%s} placeholder from the definition",
                                variable, variable));
            }
            matcher.appendReplacement(resolved, Matcher.quoteReplacement(value));
        }
        matcher.appendTail(resolved);
        return resolved.toString();
    }
}
