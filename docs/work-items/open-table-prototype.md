# 开源表原型实施与验证

日期：2026-10-23。基线 `a6f6530`，分支 `codex/table-access-boundary`，独立 worktree；用户授权 Hudi COW 原型与无事务表读写，不重构公共接口。状态：本次原型完成。

## 实现

- 标准设计区分 Iceberg/Hudi 原生事务与无事务来源，TX 为可替换封装。
- `modules/application/src/open_table_execution.cpp`：普通文件读写；Hudi 组合现有编译、master/Worker 计算和独立 Java 适配。
- `modules/catalog/adapters/hudi/`：原生建表、COW 视图、用户列读取准备、bulk insert、同客户端显式提交、active/archived 结果确认和原生 rollback 后重写。
- `modules/catalog/tests/oracle/hudi/`：Spark 3.5.7/Hudi 1.0.2 独立测试进程，不用于业务执行。
- 普通文件路径不调用 TX 或启动 Java；原 Iceberg 路径保持。frontend/master/Worker 核心、计划与任务协议未改动。

运行限制见[原型说明](../guides/tables/open-tables.md)。读取额外投影并落盘用户列，不宣称直接扫描或性能目标；写入汇总为单输入，最多 100000 行。

## 开发与环境问题

- 系统默认 Java 无法启动，显式选择 Homebrew JDK 17.0.13，不改系统环境。
- Hudi Java 的 provided 依赖需显式补齐 Hadoop client runtime、Avro/Parquet 和 Kryo，与 Spark 分离 classpath。
- 普通文件读写聚焦通过；Hudi 写入被原生 Spark 正确读取。直接 base-file 读取因元字段触发 Worker 列宽校验，已在适配内增加用户列准备，不放宽 Worker 校验。
- Spark upsert 遇到 JOL Serviceability Agent 自动附加在 macOS 挂起，已关闭自动 SA attach；属于验证环境问题，重验后原生 upsert 与读取已通过。旧探针进程 86593/86754、90866/90995 已发送 SIGKILL、SIGCONT/TERM，macOS 仍显示 traced/exiting（TE/?E），未声称已完成 OS 回收；后续测试不再触发 SA attach。

## 最终验证

聚焦：`file_tables` 通过；Hudi 扩展聚焦 `ctest --test-dir build -R '^hudi_cow$' --output-on-failure` 通过（73.94 秒）。覆盖两个真实 Worker、cspark→Spark 读取、Spark upsert→cspark 读取、固定旧视图、提交前真实 Java 进程 SIGKILL、原生回滚后重写、模拟本地成功状态丢失后按原生证据确认、空提交、操作记录丢失拒绝、跨目录 ID 复用拒绝、请求变化拒绝、NULL key 拒绝/放弃，以及 BIGINT/INTEGER/BOOLEAN/VARCHAR/DATE/NULL 和中文值。

最终源码已重新构建，模块边界、文档本地链接及 `git diff --check` 通过。仅执行一次完整主仓库回归：

```sh
ctest --test-dir build --output-on-failure -j 4
```

结果：51/52 通过，362.16 秒。Hudi COW（77.61 秒）、普通文件表、原有 metadata_loop、PG、网络及其他 Iceberg 检查通过。既有 `s3_table_write` 在恢复上下文的扩展目录断言失败：测试比较 canonical 路径，而新 worktree 的 `.deps/duckdb_extensions` 初始为原仓库依赖的符号链接，CLI 保存词法绝对路径。

将该忽略目录改为 worktree 内的实体副本，校验 6 个依赖文件内容与原目录一致；未更改源码或二进制。随后仅复验失败项：

```sh
ctest --test-dir build -R '^s3_table_write$' --output-on-failure
```

结果：1/1 通过，34.76 秒。以上是一次全量 51/52 加环境修正后定向复验通过，不记为一次全量 52/52 全绿，也未重复运行整个回归。日志在 `.deps/final-tests.log`、`.deps/s3-table-recheck.log`；构建/provision 日志在 `.deps/final-build.log`、`.deps/hudi/final-bootstrap.log`。

平台为 macOS 13.5.1 ARM64、JDK 17.0.13、DuckDB 1.4.3、patched PostgreSQL 17.4、Hudi 1.0.2、Spark oracle 3.5.7；仅本地/回环。独立 metadata 后端未改动，未重复运行其单独单元套件。原 main 源码工作区干净；本分支修改尚未提交、未推送。

最终制品 SHA-256：

- `build/cspark`：`5fb38872a864581e2fdba065eac6703e3c718268d812922eaaff5037be3af178`
- Hudi `Main.class`：`33bcc15ef2f7538e9aa95672c45d67f89b1b314efc909984059d94c4ba08e8ef`
- Spark `Oracle.class`：`c96f127f1492e02bd033fb16613ff84fe8bf5ffd1b846c87ca8832d5c61e6205`

原生提交后本地状态丢失为测试恢复记录模拟，不声称已覆盖机器掉电、任意提交瞬间进程退出或全部归档/回滚故障窗口。

## 保留边界

本地、单写者、无分区 COW、固定 Schema；没有 MOR、cspark upsert/delete、Schema 演进、并发维护、远端存储、HA、PG DML 或跨表保证。读取保护依赖保留配置；原生证据不完整时保留 Unknown。
