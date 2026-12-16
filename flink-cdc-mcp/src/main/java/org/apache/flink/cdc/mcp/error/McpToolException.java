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

import javax.annotation.Nullable;

/**
 * A domain error of an MCP tool call. Carries a stable machine-readable {@code code}, a
 * human-readable {@code message}, and an optional {@code hint} telling the caller how to recover.
 */
public class McpToolException extends Exception {

    private final String code;

    @Nullable private final String hint;

    public McpToolException(String code, String message) {
        this(code, message, null);
    }

    public McpToolException(String code, String message, @Nullable String hint) {
        super(message);
        this.code = code;
        this.hint = hint;
    }

    public String getCode() {
        return code;
    }

    @Nullable
    public String getHint() {
        return hint;
    }
}
