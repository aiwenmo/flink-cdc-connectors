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

package org.apache.flink.cdc.mcp.transport;

import org.apache.flink.cdc.mcp.protocol.ProtocolHandler;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;

/**
 * Newline-delimited JSON stdio loop. stdout carries only protocol responses; everything else goes
 * to stderr via the logging framework. The loop runs on the calling thread (expected to be the main
 * thread) so the thread context class loader used for connector discovery stays effective.
 */
public class StdioTransport {

    private static final Logger LOG = LoggerFactory.getLogger(StdioTransport.class);

    private final ObjectMapper mapper = new ObjectMapper();
    private final ProtocolHandler handler;
    private final Object writeLock = new Object();

    public StdioTransport(ProtocolHandler handler) {
        this.handler = handler;
    }

    /** Reads request lines until EOF, writing one single-line JSON response per request. */
    public void run(InputStream in, PrintStream out) throws IOException {
        BufferedReader reader =
                new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        PrintWriter writer =
                new PrintWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8), true);
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.trim().isEmpty()) {
                continue;
            }
            JsonNode response = handler.handleLine(line);
            if (response != null) {
                writeResponse(writer, response);
            }
        }
        LOG.info("stdin reached EOF; shutting down");
    }

    private void writeResponse(PrintWriter writer, JsonNode response) throws IOException {
        String serialized = mapper.writeValueAsString(response);
        synchronized (writeLock) {
            writer.println(serialized);
            writer.flush();
        }
    }
}
