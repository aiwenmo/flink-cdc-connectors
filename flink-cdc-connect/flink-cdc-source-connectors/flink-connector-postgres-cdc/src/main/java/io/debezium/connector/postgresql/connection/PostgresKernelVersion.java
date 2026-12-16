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

package io.debezium.connector.postgresql.connection;

/** PostgreSQL kernel version expressed as {@code server_version_num}. */
final class PostgresKernelVersion {

    /** PostgreSQL 9.4, the first release with logical decoding. */
    static final int MIN_LOGICAL_DECODING = 90400;

    private PostgresKernelVersion() {}

    static Integer parse(String serverVersionNum) {
        if (serverVersionNum == null) {
            return null;
        }
        String trimmed = serverVersionNum.trim();
        if (trimmed.isEmpty() || !trimmed.chars().allMatch(Character::isDigit)) {
            return null;
        }
        try {
            return Integer.valueOf(trimmed);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Logical decoding exists when the kernel is at least 9.4. A missing GUC falls back to the
     * version JDBC parsed from the startup packet.
     */
    static boolean accepts(Integer serverVersionNum, int jdbcMajor, int jdbcMinor) {
        if (serverVersionNum != null) {
            return serverVersionNum >= MIN_LOGICAL_DECODING;
        }
        return jdbcMajor > 9 || (jdbcMajor == 9 && jdbcMinor >= 4);
    }

    /** Kernel version number. JDBC major/minor is only a fallback when the GUC is absent. */
    static int versionNum(Integer serverVersionNum, int jdbcMajor, int jdbcMinor) {
        if (serverVersionNum != null) {
            return serverVersionNum;
        }
        return jdbcMajor * 10000 + jdbcMinor * 100;
    }
}
