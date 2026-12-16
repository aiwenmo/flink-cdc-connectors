# 瀚高数据库 CDC

## 结论

瀚高 CDC 由模块 `flink-connector-hgdb-cdc` 提供。变更日志是 PostgreSQL 逻辑解码，全量分片、复制槽、LSN 和 `pgoutput` 解析沿用 `flink-connector-postgres-cdc`。本模块只固定瀚高的连接默认值，并在 Postgres 连接上用内核版本号代替 JDBC 从启动包读到的产品版本。

SQL 连接器标识是 `hgdb-cdc`。DataStream 入口是 `HgdbSourceBuilder`。YAML Pipeline 的 source 类型是 `hgdb`。JDBC URL 是 `jdbc:highgo://`。复制流使用 `flink-connector-hgdb-jdbc` 重定位后的 `org.postgresql` 类型；普通 JDBC 可以使用 `com.highgo.jdbc.Driver`。

## 默认值

| 项 | 值 |
| --- | --- |
| 端口 | 5866 |
| 解码插件 | `pgoutput` |
| 复制槽名 | `flink`（DataStream）；SQL 里 `slot.name` 必填 |
| JDBC | `jdbc:highgo://`，驱动为重定位后的瀚高 JDBC |

`decoding.plugin.name` 可改成 `wal2json` 或 `decoderbufs`。这两个插件要实例另行安装。V6、V9 使用内置 `pgoutput`。

## 版本识别

建连、当前 LSN 和 `pgoutput` 的 `messages` 选项都读 `SHOW server_version_num`。

- 该值 ≥ `90400` 时允许逻辑解码，并用它选择 `pg_current_wal_lsn()` 或 `pg_current_xlog_location()`。
- 查不到该参数时，退回 JDBC 的主次版本。产品版本 `4.5`、`6.0`、`9.0` 在这条退路上通不过 9.4 门槛。
- 标准 PostgreSQL 的 `server_version_num` 与 JDBC 版本一致，原有分支结果不变。

复制连接上的版本判断走普通 JDBC 连接上的这个值。复制协议连接不执行 `SHOW`。

## 外部引用

版本 `3.7-ss`，`groupId` 为 `org.apache.flink`。构件在私服 Releases：`http://192.168.102.20:28080/repository/maven-releases/`。消费方 POM 声明该仓库后再写依赖。传递依赖里的 `com.highgo:HgdbJdbc:6.2.4` 也从同一仓库解析。

| 用法 | artifactId | 入口 |
| --- | --- | --- |
| Flink SQL、DataStream | `flink-connector-hgdb-cdc` | SQL 连接器 `hgdb-cdc`；DataStream 类 `HgdbSourceBuilder` |
| YAML Pipeline | `flink-cdc-pipeline-connector-hgdb` | source `type: hgdb` |

`flink-connector-hgdb-cdc` 会带上 `flink-connector-postgres-cdc`（已排除 `org.postgresql:postgresql`）、重定位驱动 `flink-connector-hgdb-jdbc` 和官方 `HgdbJdbc`。消费方不要再声明 `org.postgresql:postgresql`。

```xml
<repositories>
  <repository>
    <id>sdses-225</id>
    <url>http://192.168.102.20:28080/repository/maven-releases/</url>
    <releases>
      <enabled>true</enabled>
    </releases>
    <snapshots>
      <enabled>false</enabled>
    </snapshots>
  </repository>
</repositories>

<dependencies>
  <!-- Flink SQL / DataStream -->
  <dependency>
    <groupId>org.apache.flink</groupId>
    <artifactId>flink-connector-hgdb-cdc</artifactId>
    <version>3.7-ss</version>
  </dependency>

  <!-- YAML Pipeline；与上一项二选一 -->
  <dependency>
    <groupId>org.apache.flink</groupId>
    <artifactId>flink-cdc-pipeline-connector-hgdb</artifactId>
    <version>3.7-ss</version>
  </dependency>
</dependencies>
```

`flink-cdc.sh` 的 `lib` 使用 `flink-cdc-pipeline-connector-hgdb` 打包产物。该 jar 已 shade 连接器与驱动，不要再放入 Postgres CDC 连接器。

## 使用

```sql
CREATE TABLE shipments (
  shipment_id INT,
  order_id INT,
  origin STRING,
  destination STRING,
  is_arrived BOOLEAN,
  PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
  'connector' = 'hgdb-cdc',
  'hostname' = '127.0.0.1',
  'username' = 'highgo',
  'password' = 'highgo',
  'database-name' = 'highgo',
  'schema-name' = 'public',
  'table-name' = 'shipments',
  'slot.name' = 'flink_hg',
  'scan.incremental.snapshot.enabled' = 'true'
);
```

库侧条件：`wal_level=logical`，复制槽和 WAL sender 配额，用户具备 `REPLICATION`。YAML Pipeline 解码 UPDATE 和 DELETE 时要求变更前镜像，表需要 `ALTER TABLE ... REPLICA IDENTITY FULL`。每个作业使用独立的 `slot.name`，名称只含小写字母、数字和下划线。

V4.5 内核没有 `pgoutput` 和 `PUBLICATION`。只有实例已经安装 `wal2json` 或 `decoderbufs` 时，才把 `decoding.plugin.name` 改成对应插件。

登录使用瀚高官方驱动 `com.highgo:HgdbJdbc:6.2.4`，驱动类是 `com.highgo.jdbc.Driver`，URL 是 `jdbc:highgo://`。这个驱动实现了 SM3（认证码 13）。CDC 复制流仍依赖重定位后的 `org.postgresql` 类型；`flink-connector-hgdb-jdbc` 在构建时把同一份驱动重定位过去。测试进程如果只带了官方 jar，建连走 `com.highgo.jdbc.Driver`。

## 重定位驱动

`flink-connector-hgdb-jdbc` 没有业务源码。`process-classes` 先打一个只含许可证资源的 jar，shade 再只纳入 `com.highgo:HgdbJdbc:6.2.4`，把 `com.highgo.jdbc` 重定位到 `org.postgresql`。这份 shade jar 就是模块主构件。随后清空 `target/classes` 并解压该 jar，供同一反应器里的下游模块和 IDE 直接引用重定位后的类。

本模块自己的 `.class`、`META-INF/services`、`META-INF/native-image`、`META-INF/versions` 不进入 shade。驱动类只来自官方 jar 的这一次重定位。

## 代码位置

- `flink-connector-hgdb-jdbc`：瀚高官方 `HgdbJdbc` 6.2.4，重定位为 `org.postgresql`，URL 为 `jdbc:highgo://`
- `flink-cdc-pipeline-connector-hgdb`：YAML 工厂，`type: hgdb`
- `flink-connector-hgdb-cdc`：`HgdbTableFactory`、`HgdbSourceBuilder`、`HgdbSourceOptions`
- `HgdbSourceE2EITCase`：对指定瀚高实例做快照和增删改核对
- `PostgresConnection` / `PostgresReplicationConnection`：`server_version_num` 决定内核版本
- `PostgresKernelVersion`：把 GUC 整数和 JDBC 元数据收成同一个判定

YAML Pipeline 的 source 类型是 `hgdb`。`tables` 写法是 `数据库.schema.表名`。`port` 省略时是 5866，解码插件默认 `pgoutput`。

```yaml
source:
  type: hgdb
  hostname: 127.0.0.1
  port: 5866
  username: highgo
  password: highgo
  tables: highgo.public.shipments
  slot.name: flink_hg
```

## 手工验证

`HgdbSourceE2EITCase` 读取连接配置，在指定 schema 中创建临时表，启动 CDC，核对快照以及随后的插入、更新、删除，结束时删除表、发布和复制槽。未配置地址时测试跳过。

连接用户需要能在 schema 上建表，具备 `REPLICATION`，并且 `wal_level=logical`。

```powershell
$env:HGDB_HOSTNAME="127.0.0.1"
$env:HGDB_PORT="5866"
$env:HGDB_USERNAME="highgo"
$env:HGDB_PASSWORD="highgo"
$env:HGDB_DATABASE="highgo"
$env:HGDB_SCHEMA="public"

mvn -pl flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-hgdb -am test "-Dtest=HgdbPipelineE2EITCase" "-DfailIfNoTests=false"
```

可选 `HGDB_PLUGIN`，默认 `pgoutput`。YAML Pipeline 端到端测试是 `HgdbPipelineE2EITCase`。DataStream 端到端测试是 `HgdbSourceE2EITCase`，模块是 `flink-connector-hgdb-cdc`。
