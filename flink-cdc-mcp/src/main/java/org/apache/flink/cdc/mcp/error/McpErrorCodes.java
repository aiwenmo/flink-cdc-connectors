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

package org.apache.flink.cdc.mcp.error;

/** Error codes reported in the {@code code} field of failed tool call payloads. */
public final class McpErrorCodes {

    public static final String YAML_SYNTAX_ERROR = "YAML_SYNTAX_ERROR";
    public static final String MISSING_FIELD = "MISSING_FIELD";
    public static final String UNKNOWN_CONNECTOR = "UNKNOWN_CONNECTOR";
    public static final String INVALID_OPTION = "INVALID_OPTION";
    public static final String FLINK_UNREACHABLE = "FLINK_UNREACHABLE";
    public static final String JOB_NOT_FOUND = "JOB_NOT_FOUND";
    public static final String DUPLICATE_PIPELINE = "DUPLICATE_PIPELINE";
    public static final String CONFIRMATION_REQUIRED = "CONFIRMATION_REQUIRED";
    public static final String UNSUPPORTED_OPERATION = "UNSUPPORTED_OPERATION";
    public static final String INTERNAL_ERROR = "INTERNAL_ERROR";

    private McpErrorCodes() {}
}
