# MySQL → PostgreSQL 按事务应用

构建 `mvn -f tx-bridge/pom.xml install`。该命令安装公共事务模块，供 MySQL Sink 构建使用。独立运行 `java -jar tx-bridge/target/cdc-tx-bridge-0.1.0-all.jar --config tx-bridge/examples/mysql-to-pg.yaml`。在 Flink 1.20.1 提交时指定 `-c com.example.flinkcdc.tx.CdcTxJob`，保持一个逻辑通道一个执行实例。

在 PG 分表库应用 [目标元数据 DDL](sql/postgres-meta.sql)，登记 `apply_progress(channel,source_stream_id)` 和 UID 写权，为样例中的映射表配置目标主键与完整字段。源端建 MySQL 同结构的 `cdc_meta`，启用 ROW/FULL binlog。原有 Pipeline sink 继续由原入口注册。严格模式读取 MySQL 源事务 BEGIN/END，验证同事务内恰有一个标记与单 UID，再按顺序用一个 JDBC 事务提交全部业务 DML、标记和收据。现有 Pipeline 转发路径应剔除这组表。

示例 YAML 使用本地验收的密码环境变量、相对 offset/history。部署给每条链路单独挂持久卷，保存绝对路径。首次运行必须在日志读取与探针持久化期间隔离常规写入。后续缺失已登记的 offset 时停止，保持原位等待恢复。完整四段实验使用 pgcat 分支 `codex/uid-replay-protocol-v2` 的 `cdc-replay-v2/README.md` 与 `scripts/Run-Lab.ps1`。
