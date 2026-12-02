# SQL Server CDC 连接断开后的恢复

## 结论

在 `release-3.5` 已复制的 `SqlServerStreamingChangeEventSource` 中处理通信失败。关闭 data/metadata 两条 `JdbcConnection`，清掉本轮缓存的变更表，结束本轮并由现有 `poll.interval` 休眠后再查。不要把这类异常交给 `ErrorHandler`。连续失败只降低日志级别，位点保持为当前 LSN。

Debezium 1.9.8 的 `JdbcConnection.connection()` 在底层连接已关闭时会新建连接。`close()` 会清空 prepared statement 缓存并把内部连接置空。`incrementLsn` 复用缓存中的旧语句，所以只依赖下一次 `connection()` 不会绕开已关闭的连接。

其它 SQL 异常仍交给 `ErrorHandler`。该分支没有 CDC LSN 窗口错误的单独处理。

## 覆盖范围

该类同时服务旧 Source 和增量快照 Source。连接断开后引擎不重启，旧 Source 的 schema history 不会被 `FlinkDatabaseSchemaHistory.stop()` 删掉。位点保持在内存中的 LSN，不触发全量快照。
