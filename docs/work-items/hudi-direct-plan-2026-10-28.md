# Hudi COW 测试直接计划迁移（2026-10-28）

## 范围与实际改动

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，承接本 worktree 的[扫描测试迁移](scan-direct-plan-2026-10-28.md)与[私有编译路径退役](private-planner-retirement.md)。本片迁移 file_tables/hudi_cow，不扩展 Planner wrapper，不修改 Hudi/Java 或 Spark oracle。

原 open-table CLI 只接受 SQL，故为 file-sql/hudi-sql 增加与主 CLI 一致的 `--native-query` 输入：与 SQL 二选一，经现有 read_bound_plan + lower_bound_plan，继续使用本次发现的文件来源或 Hudi receipt、bind_hudi_scan 和原 NetworkCoordinator。保留正常 resident SQL 分支，不新增 SQL parser 或计划适配器，不放宽来源/Schema/快照约束，不修改提交/恢复状态权威。公开用法由[表指南](../guides/tables/open-tables.md)维护。

新增测试专用 open_table_plan_fixture，只链接 query_plan，用明确选择的四种 shape（rows/filter/join/aggregate）和已知 fixture Schema 生成 owned graph。输入文件、初始 Hudi、Spark 更新后的 Hudi、scalar 表分别声明 Schema；不读取或缓存任何 PG 结果。测试脚本不再调用 SQL 编译，清除 private debug/socket 和 resident DSN 环境；CTest 取消两个入口的 private debug 属性。正式 resident PG、独立 PG oracle 及 Hudi 独立 Spark oracle 均未删除。

## 保留覆盖与新增边界

原有小数据、NULL/重复行、普通文件发布和冲突、Hudi 双向原生互操作、更新后读取与旧 receipt 固定读取、直接过滤/Join/聚合、物理 metadata 列映射、旧版 receipt、文件变更拒绝、重复操作/空提交/NULL key 拒绝、进程 SIGKILL、提交后未知状态确认、rollback/recovery 和 timeline archive 断言保留。Java 启动和故障等待不变。

增加同时给 SQL/计划、两者都不给、计划 Schema 与实际来源不符的拒绝检查，检查具体诊断及未创建作业目录。两个入口不再作为 SQL 编译兼容性证据；SQL 端到端属于正式 resident 前端。尚未完成旧编译器全部消费者迁移，不据此删除其全部实现和专用测试。

## 构建与实施依据

检查了现有 CLI `--native-query` 分支、open_table_execution.cpp 来源解析/物理列映射、read_bound_plan/lower_bound_plan 的现有校验，以及原 Hudi schemaWire/读取逻辑。没有修改新的算子、优化器、调度、存储提交或恢复机制，未作上游机制迁移声明。Hudi 1.0.2 Java 实现和独立 Spark 侧的依赖保持，未修改或重新构建它们。

先移除本 worktree 自己的 build/cspark 符号链接，再在 worktree 实际构建 cspark/open_table_plan_fixture，避免覆盖主目录现有二进制。复用已有依赖安装，不改主目录构建。模块边界检查、Python 语法和注册预览完成。注册逐项确认新的 fixture 参数和无 private debug；TIMEOUT/RUN_SERIAL/标签保持。

## 首次失败与修正

首次最终候选运行 file_tables/hudi_cow：file_tables 通过（1.72 秒）；hudi_cow 在 Spark upsert 后的 read-two 报 `statistics: stale source Schema/snapshot`，正文未完成（19.71 秒）。这不是 bootstrap 故障，也不作为正常完成耗时。

原因是本次初版 fixture 对 Hudi 主键持续声明 non-null，而原生 Spark upsert 的新 snapshot 将 user_id Schema 改为 nullable；实际 read-one/read-two 的 .source.wire 已对照。新增显式 hudi-nullable fixture：更新后新读取使用 nullable，原 read receipt 仍声明 required。保留严格运行时校验，不为通过测试修改 native Schema 或旧 receipt。该修正只改变 Hudi fixture，文件表明确使用 input 模式不受影响，复用其已通过证据。

修正后只重新构建 fixture 并运行失败的 hudi_cow；不因阶段切换重复 file_tables。未重跑完整回归、hudi_distributed、内部表或已验扫描场景，未修改其实际机制/入口。

最终 hudi_cow **1/1 通过，70.33 秒**，完整执行原生双向互操作、固定 COW 读取、进程故障和 native 结果确认。file_tables 的 input 路径及其三项新错误边界与通过候选等价，复用已通过的 1.72 秒证据；这不是同一轮 2/2 CTest 报告。

前一轮已撤回的 Planner wrapper 方案 Hudi 为 76.80 秒，本次单次结果为 70.33 秒；制品与测试准备不同、无独占机器控制，不据此承诺固定加速比例。已确定移除了这组测试的私有 PG 编译依赖；七次独立 Spark oracle 和多次 Java native 操作仍存在，尚未做逐命令耗时归因或 Spark 进程复用。

没有环境/bootstrap 故障；首次失败是本次 fixture 的 nullability 声明错误，现已修正，不将失败等待计入正常耗时。

证据目录 runs/hudi-direct-plan：configure.log、build.log、build-fixture-fix.log、module-boundaries.log、registration.json、selected.txt、final.log/final.xml（首次）、hudi-final.log/hudi-final.xml（修正后）和 artifacts.json。保留失败制品和日志，生成目录不提交。未提交、未 push。


## 后续优化：单项内复用原生 Spark oracle

在前述最终 70.33 秒候选上，新增 Oracle 的 `--session DIRECTORY` 模式，默认单次命令模式保留。测试用 JSON stdin 请求和独立目录中的原子 reply 文件串行交接；每条请求使用 owner.newSession，设置/清除 active session，前后清理共享 cache，并对路径 refreshByPath 后重新执行原 read/upsert/archive 正文。唯一 owner 在 EOF/退出时 stop SparkContext；不对每个子 session 调用会停止共享 Context 的 stop。

OracleSession Python helper 持有单个子进程，启动和请求 100 秒 deadline，finally 关闭 stdin、等待 10 秒，必要时 TERM/KILL 并回收该进程。Hudi Java writer、带 agent 的故障进程、native timeline 与原断言均保持，不跨测试复用，不缓存数据或校验结果。新命令计时记录正常和失败命令，另记 oracle startup；直接 Popen 的故障写入等待尚未全部分段。

### 源码依据及边界

实际查看 Spark **3.5.7** 的 [SparkSession.scala::newSession](https://github.com/apache/spark/blob/v3.5.7/sql/core/src/main/scala/org/apache/spark/sql/SparkSession.scala#L223)（共享 SparkContext/SharedState，独立 SessionState），以及 [CatalogImpl.scala::clearCache/refreshByPath](https://github.com/apache/spark/blob/v3.5.7/sql/core/src/main/scala/org/apache/spark/sql/internal/CatalogImpl.scala#L744)（共享 cacheManager 清除及路径 refresh）。采用现有 API 组织测试 oracle 生命周期，不修改 Spark/Hudi 源码或产品机制。未检查对应上游测试集；尝试的 SparkSessionSuite.scala 路径不存在，不能据此宣称上游缺少测试或完整移植其隔离机制。共享 Hadoop/JVM 状态不因 newSession 完全隔离，因此不跨测试复用，且对真实 native 更新、恢复和 archive 的观察由本次原场景重新验证。

### 隔离构建与预检

现有 `.deps/hudi` 未改写。先在 build/hudi-oracle/classes 以原 launcher 的 JDK 17 和固定 classpath 编译本 worktree Oracle.java，配置 CSPARK_HUDI_TEST_ORACLE 指向新 launcher。随后新增可复现的 scripts/build_hudi_oracle.py，仅从已有 oracle-classpath 编译到新目录，检查 JDK/Spark/Hudi pin 并记录 provenance；build/hudi-oracle-repro 输出 Oracle.class 与实际被测类字节完全一致。该预检不改变最终被测 launcher 或代码，无需为目录不同再跑完整 Hudi。

真实独立预检在同一进程先发 unknown 请求确认拒绝，再执行 read；与新 oracle 默认单次进程对同一已完成原生表的读取作 bag 对照，结果一致，EOF 后干净退出。该检查不改变既有表或旧证据。进程所有权替身测试初次 3/4 通过，一项因测试对象缺 root 字段导致 AttributeError；补齐替身后 4/4 通过，覆盖启动失败清理、超时、TERM/KILL 回收及 BrokenPipe 后回收。不是产品或 bootstrap 失败。

### 最终验证与耗时

配置/注册核对新 launcher、--oracle-session、原 fixture 参数及标签；模块边界、Python 语法与 diff 检查通过。仅最终运行 file_tables/hudi_cow 一次，覆盖计时默认独立/提前返回路径与 session 路径；不扩大到未改入口 hudi_distributed、产品全仓或独立 metadata。

| 入口 | 结果 | 耗时 |
|---|---|---:|
| file_tables | 通过 | 0.82 秒 |
| hudi_cow | 通过 | 47.74 秒 |

**同一最终所选集合 2/2 通过，共 48.57 秒**。七条 Spark 请求共用一个 JVM，启动 1.30 秒，七条请求累计 5.43 秒；其余包含独立 native writer、状态查询、进程故障及清理，未全部分段，不能将差值都解释为 Java 启动。此前单次 70.33 秒到本次 47.74 秒减少约 22.6 秒；同一 C++/fixture 制品，但机器负载与 JIT 等未控制，不承诺固定比例或当前全仓耗时。

本阶段证据在 runs/hudi-oracle-session：javac.log、oracle-provenance.json、isolated-build.log、equivalence.log、ownership-tests.log（首次失败）/ownership-tests-final.log、configure.log、module-boundaries.log、registration.json、selected.txt、final.log/final.xml、artifacts.json。最终两个 artifacts 中的 command-timings.json 保留逐命令记录。尚未改产品路径或其他私有 PG 消费者；未提交、未 push。


## 后续切片：分布式 Hudi oracle 复用

将相同 OracleSession 接到 hudi_distributed 的四次 native Spark read（正常写入、native-receipt/native-write 两种故障后的读取、未知提交确认）。所有原写入、两个 Worker、实际 Worker SIGKILL、新 Attempt、活跃 orphan 围栏、late epoch 拒绝、rollback/rewrite 和 committed reply 丢失断言保留。删除无实际 SQL 消费者的 private debug 标志，CMake 使用同一隔离 oracle launcher 并保留 RUN_SERIAL/TIMEOUT/标签。没有改产品或原生 Hudi 状态机。

只选择 hudi_distributed 最终入口，配置和注册核对后串行一次，**1/1 通过，34.78 秒**。四个 oracle 请求共用一个 JVM，startup 1.43 秒；保留独立 writer/agent 进程。历史 54～63 秒是旧制品背景，不据此承诺受控收益比例。正常成功证据来自前一 C++ 制品；随后内部表 CLI 重建，不将旧 binary hash 覆盖为新制品验证。

复用 helper 原先默认 100 秒适用于 hudi_cow；本片发现 distributed 原命令上限 150 秒，因此给 helper 增加 caller timeout，distributed 明确设置 150 秒，启动与请求均保留该上限，其他调用者默认 100 秒不变。最终增加调用者上限传递检查，ownership/timeout **5/5 通过**。完整成功场景此前均在更紧的 100 秒上限内完成，恢复 150 秒只改变超时边界，复用正常场景证据，不为延长 deadline 再跑整包；其余故障等待未变。

证据 runs/hudi-distributed-session：configure.log、registration.json、final.log/final.xml、timeout-ownership-tests.log、artifacts.json；实际 artifacts 的 command-timings.json 记录四个请求。脚本语法与 diff 检查通过。尚未验证全仓、跨平台或生产，不修改其他活跃安装/测试。未提交、未 push。
