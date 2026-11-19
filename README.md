# Flink CDC 3.7 PostgreSQL Pipeline Sink

这是一个供 Flink CDC 3.7 Pipeline YAML 使用的自定义 PostgreSQL Sink。工程以 D 盘的 MySQL Sink 为接口参考，重新实现了 PostgreSQL 的 schema 映射、DDL、类型映射、`ON CONFLICT` UPSERT 和 JDBC 值转换。

示例场景是 OceanBase/MySQL Binlog Source 同步到 PostgreSQL，也可以接收其他能输出 Flink CDC `Event` 的 Pipeline Source。

## 能力与语义

- Factory identifier：`postgres`，YAML 中写 `sink.type: postgres`。
- PostgreSQL database 必须预先创建；一个作业连接一个目标 database。
- 默认把源 database/schema 映射为同名 PostgreSQL schema，可用 `schema-prefix` 加前缀，或用 `schema-name` 强制汇总到固定 schema。
- 自动 `CREATE SCHEMA IF NOT EXISTS`、`CREATE TABLE IF NOT EXISTS`。
- 原生承接 Flink CDC `route` 的多分表合并结果，并支持在 transform 中重建合并表主键。
- 支持 `transform.primary-keys` 重分配逻辑 UPSERT/DELETE 键；预建目标表可保留不同的物理主键。
- 通过 transform 的 `partition-keys` 为指定合并表创建 PostgreSQL HASH、LIST 或 RANGE 分区表及子分区。
- 支持 ADD COLUMN、RENAME COLUMN、ALTER COLUMN TYPE，以及 Flink CDC 3.7 新增的 ALTER TABLE COMMENT 事件。
- DROP COLUMN、DROP TABLE、TRUNCATE 默认拒绝；仅在 `dangerous-ddl.enabled=true` 时执行。
- INSERT、UPDATE、REPLACE 使用主键 `INSERT ... ON CONFLICT ... DO UPDATE`。
- UPDATE 修改主键时会先按 before image 删除旧主键行，再写入新主键行。
- DELETE 按主键执行。
- 无主键表默认失败。长期 CDC 的 UPDATE/DELETE 和故障重放需要主键保证幂等。
- 收到 Flink CDC `FlushEvent` 或 checkpoint 时执行 batch + commit，确保 schema 变更前清空旧 statement。
- JDBC 暂时失败时保留内存事件并重新建连重试；同表 UPSERT/DELETE 的原始顺序会保留。

这不是 XA 2PC 的严格端到端 exactly-once。checkpoint 前会提交 JDBC 事务，故障恢复时可能重放；主键 UPSERT/DELETE 使重放结果幂等。

## 构建

推荐环境：JDK 11+、Maven 3.8+、Flink 1.20.1、Flink CDC 3.7.0（Maven API 版本 `3.7.0-1.20`）、PostgreSQL 12+。

```bash
./bin/build.sh
```

产物：

```text
target/flink-cdc-pipeline-connector-postgres-sink-3.7.0-1.20.jar
```

产物只 shade PostgreSQL JDBC Driver；Flink 和 Flink CDC API 使用 `provided`，避免运行时 classloader 冲突。

## 安装与提交

```bash
export FLINK_CDC_HOME=/home/hadoop/flink-cdc-3.7.0
./bin/prepare-runtime.sh   # 示例 OceanBase/MySQL source 的依赖
./bin/install.sh

mkdir -p "$FLINK_CDC_HOME/jobs"
cp config/oceanbase-to-postgres.yaml "$FLINK_CDC_HOME/jobs/"
./bin/submit-yarn.sh "$FLINK_CDC_HOME/jobs/oceanbase-to-postgres.yaml"
```

提交前应修改 YAML 中的源端地址、表正则、PostgreSQL 地址、database、凭据和 checkpoint 路径。

`bin/install.sh` 把 JAR 放到 `$FLINK_CDC_HOME/lib`，供 Pipeline CLI 发现 PostgreSQL
Connector Factory；`bin/submit-yarn.sh` 还会把同一个 JAR 通过 `--jar` 提交为作业依赖。
后一步不能省略：Transform UDF 由 Flink 的用户代码 ClassLoader 加载，仅把包含 UDF 的
JAR 放在 `$FLINK_CDC_HOME/lib`，YARN JobManager/TaskManager 不一定可见。

不使用本工程提交脚本时，等价命令为：

```bash
"$FLINK_CDC_HOME/bin/flink-cdc.sh" \
  -t yarn-application \
  --jar "$FLINK_CDC_HOME/lib/flink-cdc-pipeline-connector-postgres-sink-3.7.0-1.20.jar" \
  /path/to/pipeline.yaml
```

如果实际 JAR 不在默认路径，可在调用脚本前设置 `PIPELINE_JAR=/absolute/path/to/jar`。

### Kubernetes Operator 部署

Operator 模式下，`job.jarURI` 通常只指向 `flink-cdc-dist`，不会自动把
`$FLINK_CDC_HOME/lib` 中的自定义 JAR 加入 Transform 的用户代码 ClassLoader。构建
Flink 作业镜像时，应把 PG Sink JAR 加入所有 JobManager/TaskManager 都使用的
`$FLINK_HOME/lib`，然后重新构建镜像并重新部署作业：

```dockerfile
FROM flink:1.20.1-java11
COPY flink-cdc-pipeline-connector-postgres-sink-3.7.0-1.20.jar /opt/flink/lib/
```

不要只替换提交机或正在运行的单个 Pod 内的文件；旧容器不会自动获得新 ClassPath。
可在镜像或提交节点上先确认类确实存在：

```bash
jar tf flink-cdc-pipeline-connector-postgres-sink-3.7.0-1.20.jar \
  | grep 'com/example/flinkcdc/udf/JsonIntFunction.class'
```

## Sink 配置

必要配置：

| 配置 | 说明 |
|---|---|
| `hostname` | PostgreSQL 主机；提供 `jdbc-url` 时可省略 |
| `port` | 默认 `5432` |
| `database-name` | 已存在的目标 database |
| `username` | JDBC 用户 |
| `password` | JDBC 密码，默认空 |

映射与运行配置：

| 配置 | 默认值 | 说明 |
|---|---:|---|
| `jdbc-url` | 自动生成 | 可用于 SSL、PgBouncer 或额外 JDBC 参数 |
| `create-schema.enabled` | `true` | 自动创建目标 schema |
| `create-table.enabled` | `true` | `false` 时复用预建表；仍使用 Transform 重分配后的主键作为逻辑 UPSERT/DELETE 键 |
| `schema-prefix` | 空 | 加在源 schema 前面 |
| `schema-name` | 空 | 非空时全部写入这个固定 schema，优先级高于 prefix |
| `default-schema` | `public` | 事件没有 schema/namespace 时使用 |
| `sink.buffer-flush.max-rows` | `1000` | 达到行数时提交 |
| `sink.buffer-flush.interval` | `2s` | 有后续事件到达时检查时间阈值；checkpoint 也会强制提交 |
| `sink.max-retries` | `3` | JDBC 事务失败后的重试次数 |
| `statement-cache.max-size` | `256` | 每个并行实例缓存的活跃表 statement 数 |
| `server-time-zone` | `Asia/Shanghai` | Flink local-zoned timestamp 转换时区 |
| `partition.default-strategy` | `hash` | 设置了 `partition-keys`、但未设置表级策略时使用 |
| `partition.default-count` | `16` | HASH 分区的默认子分区数，范围 1～1024 |
| `dangerous-ddl.enabled` | `false` | 是否允许 DROP/TRUNCATE |
| `no-primary-key.action` | `fail` | 当前只支持 `fail` |

若使用 `jdbc-url`，仍需填写 `database-name`，它用于显式声明目标 database；URL 中的 database 应与它一致。

## 预建表使用业务唯一键 UPSERT

目标表可以保留自增 `id` 作为物理主键，并用业务唯一键 `uid` 接收 CDC UPSERT。目标表必须
提前建立，且逻辑键必须有 PostgreSQL `UNIQUE` 约束：

```sql
CREATE TABLE app.users (
  id BIGSERIAL PRIMARY KEY,
  uid BIGINT NOT NULL UNIQUE,
  display_name TEXT
);
```

Pipeline 中关闭自动建表，并通过 Transform 重分配逻辑主键：

```yaml
sink:
  type: postgres
  create-table.enabled: false
  # 其余连接配置省略

transform:
  - source-table: app.users
    projection: uid, display_name
    primary-keys: uid
```

生成的写入语句以 `uid` 为冲突目标：
`INSERT ... ON CONFLICT (uid) DO UPDATE`；DELETE 也按 `uid` 执行。`id` 未出现在
projection 中，因此由目标表序列自动生成。额外的目标字段必须允许 NULL 或具有 DEFAULT。
组合逻辑键需要在目标表建立顺序一致的组合 UNIQUE 约束。逻辑主键列不能为 NULL。

`create-table.enabled=false` 只跳过初始 `CREATE TABLE`；后续 ADD/RENAME/ALTER 等 Schema
Evolution 仍按 Pipeline 配置执行。若预建表也由外部系统管理 DDL，应同时选择合适的
`pipeline.schema.change.behavior`。

## 分表合并

分表合并由 Flink CDC 3.7 的 `route` 和 `transform` 完成，Sink 接收到的是已经路由、合并并补齐字段后的目标表事件。因此无需打开额外的 Sink 开关。需要注意的是，不同分表中相同的原始主键会发生冲突，必须像现网 YAML 一样构造全局唯一键：

```yaml
route:
  - source-table: app_db.order_[0-9]+,app_db.order_history
    sink-table: target_db.order_m

transform:
  - source-table: app_db.order_[0-9]+,app_db.order_history
    projection: "*, __table_name__ || '_' || id AS _pk_id"
    primary-keys: _pk_id
```

Flink CDC 的 Schema Operator 会把多个源表的初始 Schema 合并为一个目标 `CreateTableEvent`，后续字段变化会转换为目标表的 Schema 变更事件；PG Sink 按路由后的 `target_db.order_m` 建表并 UPSERT。

## PostgreSQL 分区表

只有 transform 声明了 `partition-keys` 的表才会创建为分区表；未声明的合并表仍是普通 PostgreSQL 表。表级配置放在 `table-options` 中，并覆盖 Sink 的默认策略。

### HASH：适合大量分表合并后的均匀写入

```yaml
transform:
  - source-table: app_db.order_[0-9]+,app_db.order_history
    projection: "*, __table_name__ || '_' || id AS _pk_id"
    primary-keys: _pk_id
    partition-keys: _pk_id
    table-options: "postgres.partition.strategy=hash,postgres.partition.count=32"
```

Sink 会创建父表以及 32 个 HASH 子分区。分区键 `_pk_id` 已包含在主键中，满足 PostgreSQL 分区表唯一约束要求。

### LIST：适合按业务类型或来源分区

```yaml
transform:
  - source-table: app_db.outbound_[0-9]+
    projection: "*, 1 AS wh_type, __table_name__ || '_' || outbound_id AS _pk_id"
    primary-keys: wh_type,_pk_id
    partition-keys: wh_type
    table-options: "postgres.partition.strategy=list,postgres.partition.list.internal=1,postgres.partition.list.supplier=2,postgres.partition.list.third_party=3,postgres.partition.default=true"
```

- `postgres.partition.list.<分区名>=值1|值2` 定义一个 LIST 子分区。
- `postgres.partition.default=true` 创建 DEFAULT 子分区，接住未枚举值。
- 如果同一目标表由多条 transform 规则合并，所有规则必须给出一致的 `partition-keys` 和 `table-options`。
- 若按原始分表名分区，需要在 projection 中加入 `__table_name__ AS _source_table`，并把 `_source_table` 同时加入 `primary-keys` 与 `partition-keys`。

### RANGE：适合按日期区间分区

```yaml
transform:
  - source-table: app_db.order_[0-9]+
    projection: "*, __table_name__ || '_' || id AS _pk_id"
    primary-keys: created_at,_pk_id
    partition-keys: created_at
    table-options: "postgres.partition.strategy=range,postgres.partition.range.p2026_01=2026-01-01|2026-02-01,postgres.partition.range.p2026_02=2026-02-01|2026-03-01,postgres.partition.default=true"
```

- `postgres.partition.range.<分区名>=FROM|TO` 定义一个左闭右开的 RANGE 子分区。
- 边界支持 `MINVALUE` 和 `MAXVALUE`。
- LIST/RANGE 分区在建表阶段按 YAML 静态创建；运行时不会在数据写入线程中执行逐行建分区 DDL。

PostgreSQL 要求分区表的 PRIMARY KEY/UNIQUE 约束包含全部分区键。插件会在建表前校验，不满足时直接报出目标表和缺失分区键，避免作业运行到 JDBC DDL 才得到模糊错误。完整示例见 `config/mysql-shards-to-postgres-partitioned.yaml`。

## 目标端权限

database 需要由管理员先创建，例如：

```sql
CREATE ROLE flink_cdc LOGIN PASSWORD 'StrongPassword';
CREATE DATABASE cdc_target OWNER flink_cdc;
```

如果 database 已有独立 owner，可按实际 schema 授予 `USAGE, CREATE`，并授予表的 `SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER`。保持 `dangerous-ddl.enabled=false` 时可以进一步收紧 DROP 相关治理流程。

## 类型映射

- TINYINT/SMALLINT -> SMALLINT
- INT/BIGINT -> INTEGER/BIGINT
- FLOAT/DOUBLE -> REAL/DOUBLE PRECISION
- DECIMAL -> NUMERIC
- CHAR/VARCHAR -> CHARACTER/VARCHAR；超长字符串 -> TEXT
- BINARY/VARBINARY -> BYTEA
- DATE/TIME -> DATE/TIME WITHOUT TIME ZONE
- TIMESTAMP -> TIMESTAMP WITHOUT TIME ZONE
- TIMESTAMP_LTZ/TIMESTAMP_TZ -> TIMESTAMP WITH TIME ZONE
- ARRAY/MAP/ROW 会显式失败，不做静默字符串化

## 生产注意事项

1. 源表应有主键；目标 UPSERT 的冲突键就是复制出的主键。
2. PostgreSQL 不能通过当前 database 连接透明创建并写入另一个 database，所以本插件把多源库映射成一个 database 下的多个 schema。
3. 不复制二级索引、唯一索引、外键、触发器和 identity/sequence。主键、表注释和字段注释
   会复制；新增 `NOT NULL` 字段会在目标持久化安全默认值，以兼容 Schema 切换前的旧批次
   以及尚未出现该字段的其它分表。
4. 已有数据的表（包括多源合表）新增 `NOT NULL` 字段时，Sink 会自动按“创建可空列 ->
   回填 NULL 历史行 -> 设置 NOT NULL”执行，并允许任务重启后继续未完成的步骤。
   多个源分表重复发送同名字段时，写入 SQL 按列名去重并采用最后一次出现的字段值。
5. ALTER TYPE 使用 PostgreSQL 显式 cast；不兼容或有脏数据时会失败，不会静默截断。
6. 首次同步大量表时，可从并行度 8 开始，结合 source、TaskManager 与 PostgreSQL 写入压力调整。
7. `reWriteBatchedInserts=true` 已写入默认 JDBC URL。自定义 `jdbc-url` 时建议保留该参数。
8. 已存在的普通表不能通过 `CREATE TABLE IF NOT EXISTS` 原地变成分区表。首次启用分区前，应迁移或重建目标表，并从受控的 savepoint/checkpoint 启动作业。

## WMS Mapper 完整配置

`config/mysql-shards-to-postgres18-wms.yaml` 是按 `wms-client` 的 `OrderMapper.xml` 和
`OutboundMapper.xml` 补齐后的可提交配置。目标使用 Kubernetes 内部服务
`postgres18-test-svc.mysql:5432`（从 `chcha` namespace 跨 namespace 访问），database 为 `testdb`，订单与出库合并结果位于
`StoreServerHaV2` schema。

连接器 JAR 内置 `JsonIntFunction`，配置会从 `mem_customer_tracking.param` 提取
`outbound_id`，保证新出库列表中的跟踪状态关联可直接使用。该配置注册了 Java UDF，
所以必须按“安装与提交”一节使用 `--jar` 分发，或在 Kubernetes 镜像中把该 JAR 放入
`$FLINK_HOME/lib`；仅放入 `$FLINK_CDC_HOME/lib` 会导致
`ClassNotFoundException: com.example.flinkcdc.udf.JsonIntFunction`。

## WMS Sink 索引脚本

Sink 只自动复制主键，不复制源库二级索引。`doc/db_structure.sql` 中与
`config/mysql-shards-to-postgres18-wms.yaml` 的 34 张目标表对应的索引已拆分生成：

- `doc/sink_indexes_mysql.sql`：MySQL 8/InnoDB 版本；使用辅助存储过程按索引名跳过
  已存在索引，并要求在线 DDL（`ALGORITHM=INPLACE, LOCK=NONE`）。
- `doc/sink_indexes_postgresql.sql`：PostgreSQL 版本；使用
  `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，因此不能放在事务块中执行。
- `doc/generate_sink_indexes.ps1`：可在 `db_structure.sql` 或 WMS 路由变化后重新生成
  上述两个文件。

脚本除迁移源表二级索引外，还补充了 WMS Mapper 常用的租户/日期过滤和关联索引。
多个源分表合并到同一目标表时，源 `UNIQUE` 索引会降级为普通索引，避免当前表、
年度分表和 history 表中的重复业务键导致建索引失败。目标主键仍由 CDC Sink 维护。

应在首次快照完成、所有目标表已经创建后，于低峰期执行：

```powershell
pwsh -File doc/generate_sink_indexes.ps1
```

```bash
mysql -h <host> -u <user> -p StoreServerHaV2 < doc/sink_indexes_mysql.sql
psql -h <host> -U <user> -d testdb -v ON_ERROR_STOP=1 -f doc/sink_indexes_postgresql.sql
```
