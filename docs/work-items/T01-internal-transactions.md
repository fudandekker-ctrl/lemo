# T01 内部 Parquet 表自有 transaction

基线：main `265e17dd14febea6c48f30fb25155d851f1a4753`。分支：`codex/internal-table-transactions`。状态：首版完成；最终完整回归 57/57 通过，未合并 main、未推送。

用户确认内部表事务由 cspark 自己实现，借鉴 Iceberg；内部表数据格式可扩展，当前只做 Parquet。外部事务表沿用原生机制，外部非事务表按非事务路径。

## 交付范围

- `table/internal.*`：自有版本化快照、固定 Schema 与历史读取，不依赖 iceberg-cpp。
- `transaction/internal.*`：完整请求日志、单 Stage 有效 Attempt 交接、文件校验与封存、严格版本 CAS、原身份恢复、显式放弃和受限回收。
- `cli/internal_execution.*`：建表、经 PG 编译/master/真实 Worker 的读取和 append/overwrite；恢复命令不重跑计算。
- Catalog 复用现有原子表头/回执/终态、引用索引及围栏；未新增第二个持久化表头。外部格式入口保留。
- 权威设计回写总体设计第 7 节及其链接的内部事务详细设计；用法见内部表说明。

## 验证计划与结果

环境：macOS ARM64，独立 worktree Debug 构建；复用主目录固定 DuckDB/PG/Python/元信息/Hudi 依赖，扩展复制到本 worktree；构建和 runs 独立。

聚焦测试 `internal_transaction` 验证身份、重复 Attempt、指纹、NULL/类型/行数、DECIMAL/DATE、封存恢复、并发 CAS、历史快照及回收。`internal_tables` 使用真实 Catalog、两个 Worker、独立 PyArrow 读结果，覆盖请求/响应丢失、服务重启、调用方 SIGKILL、旧快照与 stale overwrite。

验证结果：

- Debug 构建成功，无新增编译告警；模块归属与 include 边界检查通过（175 个源码/头文件）。
- 聚焦 `internal_transaction|internal_tables|catalog|catalog_service|catalog_gc` 5/5 通过（44.97 秒）；追加多 Task、精度和日志一致性校验后的内部单测 1/1 通过（1.55 秒）。
- 最终只运行一次完整主仓库回归：**57/57 通过，934.28 秒**；包括既有 Iceberg、Hudi COW/分布式写入、resident PG、S3/HDFS、调度与真实进程故障恢复。最后的 network_cluster 248.13 秒通过。
- 独立 C++23 元信息服务源码未改动，复用既有二进制并经 metadata_loop 验证，本轮不重复独立服务单测。新内部事务程序的动态依赖核对无 iceberg-cpp。
- 回归期间产品源码、测试及构建文件指纹未变化。完整命令、每项耗时和源码/二进制 SHA-256 见 [T01-validation.json](T01-validation.json)。原始日志 `/tmp/cspark-internal-full.log`；JUnit `runs/t01-full.xml`，执行产物在本 worktree 的 runs。

早期问题如实保留：首次编译缺 table.hpp include；测试 fixture 使用保留字别名；CLI 结果输出混入执行日志；未登记的 stale begin 无法放弃。均已修复；后者新增携带完整载荷的 Catalog 原子放弃接口，覆盖日志已持久化但权威端无 intent 的永久围栏。最终回归没有环境/bootstrap 或测试失败。

## 限制

首期本地无分区、单表单次写入；并发 append/overwrite 都严格冲突，不自动 rebase。无 PG DML、跨表/多语句事务、分区/Schema 演进、行级更新删除、已提交历史 GC、S3/HDFS 或物理多机保证。既有外部 Iceberg/Hudi 路径不迁移；是否接入任意外部可写 Catalog 另验。

内部 SQL 编译本轮使用显式私有 PG fixture；已有 resident frontend 回归通过，不表示本轮已接通内部表的常驻 PG 注册或 DML。数据格式支持与 SQL 前端能力分开：DECIMAL/DATE 已验证内部存储与恢复，SQL 表达式仍遵守现有前端限制。
