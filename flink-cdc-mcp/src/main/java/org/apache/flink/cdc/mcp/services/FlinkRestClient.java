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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;

/**
 * A minimal Flink REST client based on {@link HttpURLConnection} (GET) and a raw socket (PATCH,
 * which {@code HttpURLConnection} does not support on Java 8). All operations use 5 second
 * connect/read timeouts.
 */
public class FlinkRestClient {

    private static final int TIMEOUT_MS = 5000;

    private final ObjectMapper mapper = new ObjectMapper();

    /** Issues a GET request and parses the response body as JSON. */
    public JsonNode get(String baseUrl, String path) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection) new URL(normalizeBaseUrl(baseUrl) + path).openConnection();
        connection.setConnectTimeout(TIMEOUT_MS);
        connection.setReadTimeout(TIMEOUT_MS);
        connection.setRequestMethod("GET");
        connection.setRequestProperty("Accept", "application/json");
        int status = connection.getResponseCode();
        InputStream stream =
                status >= 200 && status < 300
                        ? connection.getInputStream()
                        : connection.getErrorStream();
        String body = readFully(stream);
        if (status < 200 || status >= 300) {
            throw new IOException(
                    String.format(
                            "Flink REST endpoint %s%s answered with HTTP %d: %s",
                            baseUrl, path, status, body));
        }
        return mapper.readTree(body);
    }

    /**
     * Issues a PATCH request and parses the response body as JSON. Implemented over a raw socket
     * because {@code HttpURLConnection} rejects the PATCH method on Java 8.
     */
    public JsonNode patch(String baseUrl, String path) throws IOException {
        URL url = new URL(normalizeBaseUrl(baseUrl) + path);
        int port = url.getPort() >= 0 ? url.getPort() : url.getDefaultPort();
        String requestTarget = url.getFile().isEmpty() ? "/" : url.getFile();
        StringBuilder request = new StringBuilder();
        request.append("PATCH ").append(requestTarget).append(" HTTP/1.1\r\n");
        request.append("Host: ").append(url.getHost()).append(':').append(port).append("\r\n");
        request.append("Accept: application/json\r\n");
        request.append("Content-Length: 0\r\n");
        request.append("Connection: close\r\n");
        request.append("\r\n");

        String response;
        try (Socket socket = new Socket()) {
            socket.connect(new java.net.InetSocketAddress(url.getHost(), port), TIMEOUT_MS);
            socket.setSoTimeout(TIMEOUT_MS);
            OutputStream out = socket.getOutputStream();
            out.write(request.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            response = readFully(socket.getInputStream());
        }

        int headerEnd = response.indexOf("\r\n\r\n");
        String statusLine =
                response.contains("\r\n") ? response.substring(0, response.indexOf("\r\n")) : "";
        String[] statusParts = statusLine.split(" ");
        if (statusParts.length < 2) {
            throw new IOException(
                    String.format(
                            "Malformed response from Flink REST endpoint %s%s: %s",
                            baseUrl, path, statusLine));
        }
        int status;
        try {
            status = Integer.parseInt(statusParts[1]);
        } catch (NumberFormatException e) {
            throw new IOException(
                    String.format(
                            "Malformed status line from Flink REST endpoint %s%s: %s",
                            baseUrl, path, statusLine));
        }
        String body = headerEnd >= 0 ? response.substring(headerEnd + 4) : "";
        if (status < 200 || status >= 300) {
            throw new IOException(
                    String.format(
                            "Flink REST endpoint %s%s answered with HTTP %d: %s",
                            baseUrl, path, status, body));
        }
        if (body.trim().isEmpty()) {
            return mapper.createObjectNode();
        }
        return mapper.readTree(body);
    }

    /** Strips a trailing slash so endpoint paths can be appended directly. */
    public static String normalizeBaseUrl(String baseUrl) {
        String normalized = baseUrl.trim();
        if (!normalized.startsWith("http://") && !normalized.startsWith("https://")) {
            normalized = "http://" + normalized;
        }
        while (normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return normalized;
    }

    private static String readFully(InputStream stream) throws IOException {
        if (stream == null) {
            return "";
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int read;
        while ((read = stream.read(chunk)) != -1) {
            buffer.write(chunk, 0, read);
        }
        return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
    }
}
