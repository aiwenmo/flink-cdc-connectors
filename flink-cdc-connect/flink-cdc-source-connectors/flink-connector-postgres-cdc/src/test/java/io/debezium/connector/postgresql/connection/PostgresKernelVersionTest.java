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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests kernel version resolution for PostgreSQL forks that report a product version. */
class PostgresKernelVersionTest {

    @Test
    void parseKeepsNumericGuc() {
        assertThat(PostgresKernelVersion.parse("120007")).isEqualTo(120007);
        assertThat(PostgresKernelVersion.parse(" 150000 ")).isEqualTo(150000);
    }

    @Test
    void parseRejectsProductStrings() {
        assertThat(PostgresKernelVersion.parse(null)).isNull();
        assertThat(PostgresKernelVersion.parse("")).isNull();
        assertThat(PostgresKernelVersion.parse("6.0.4")).isNull();
        assertThat(PostgresKernelVersion.parse("HighGo")).isNull();
    }

    @Test
    void highGoProductVersionIsAcceptedWhenKernelSupportsLogicalDecoding() {
        assertThat(PostgresKernelVersion.accepts(120007, 6, 0)).isTrue();
        assertThat(PostgresKernelVersion.accepts(150000, 9, 0)).isTrue();
        assertThat(PostgresKernelVersion.accepts(90500, 4, 5)).isTrue();
    }

    @Test
    void kernelOlderThanLogicalDecodingIsRejected() {
        assertThat(PostgresKernelVersion.accepts(90300, 12, 0)).isFalse();
        assertThat(PostgresKernelVersion.accepts(null, 6, 0)).isFalse();
        assertThat(PostgresKernelVersion.accepts(null, 9, 3)).isFalse();
        assertThat(PostgresKernelVersion.accepts(null, 9, 4)).isTrue();
        assertThat(PostgresKernelVersion.accepts(null, 12, 7)).isTrue();
    }

    @Test
    void versionNumPrefersServerVersionNum() {
        assertThat(PostgresKernelVersion.versionNum(120007, 6, 0)).isEqualTo(120007);
        assertThat(PostgresKernelVersion.versionNum(null, 12, 7)).isEqualTo(120700);
    }
}
