/*
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.sqlserver;

import org.junit.jupiter.api.Test;

import java.net.SocketException;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

class SqlServerStreamingChangeEventSourceTest {

    @Test
    void shouldRetryConnectionResetWithoutFailingTheOffset() {
        SQLException connectionReset =
                new SQLException(
                        "Connection reset", "08S01", new SocketException("Connection reset"));

        assertThat(
                        SqlServerStreamingChangeEventSource.isRecoverableConnectionFailure(
                                connectionReset))
                .isTrue();
    }

    @Test
    void shouldRetryWhenTheDriverReportsTheConnectionClosed() {
        assertThat(
                        SqlServerStreamingChangeEventSource.isRecoverableConnectionFailure(
                                new SQLException("该连接已关闭。")))
                .isTrue();
        assertThat(
                        SqlServerStreamingChangeEventSource.isRecoverableConnectionFailure(
                                new SQLException("The connection is closed.")))
                .isTrue();
    }

    @Test
    void shouldNotRetryAnOrdinarySqlException() {
        SQLException sqlException =
                new SQLException(
                        "Invalid object name 'dbo.cdc.fn_cdc_get_all_changes_x'.", "S0002", 208);

        assertThat(SqlServerStreamingChangeEventSource.isRecoverableConnectionFailure(sqlException))
                .isFalse();
    }
}
