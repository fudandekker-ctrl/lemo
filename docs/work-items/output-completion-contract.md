# 计算输出与作业完成契约

本文记录 2026-10-24 基于 `108f851` 的改动及当时验收。现行执行计划的端口、用途和校验见[执行计划协议](../reference/protocols/execution-plan.md#分布聚合与输出)。标准 Iceberg 的表提交见[受管内表设计](../design/managed-tables.md)。

## 范围与 Spark 对照

用户授权统一中间输出、查询结果及表输出，正常末端计算走类型化片段，沿用现有提交与恢复。算子、类型、表格式功能、事务能力和 AQE 均不扩展。

固定对照 Spark v4.0.1：

- [ResultTask.runTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ResultTask.scala) 在分区迭代器上执行结果函数；末端用途不要求新的业务计算模型。
- [FileFormatWriter.writeAndCommit](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala) 收齐任务提交消息后执行作业提交。
- [FileCommitProtocol](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/internal/io/FileCommitProtocol.scala) 分开 setup/commit/abort Task 与 Job。

lemo 采用分工，不引入 Spark JVM 或假设其文件提交等于内部 Catalog/外部来源事务。现有 QueryService 在 execute_table 后才调用表发布并确认，保留 publication 围栏，不另建提交状态机。

## 实现映射

- plan/protocol：TableOutput 单独保存目标端口及 Schema。中间用途由 Exchange 依赖表达，查询用途由 result_stage/result_port 表达；表输出只能是终端，不能成为下游输入或取得查询消费租约。
- master/planning/output.cpp：字段 ID/名称投影融合进末端模板和每任务覆盖片段，保留 Stage/Task 集合及原输出分区身份；不插入 Gather Stage。目标非空约束不冒充优化器可用的非空事实。
- Worker/executor：类型化输出 writer 保留目标 Parquet 字段 ID、NULL/精度验收；每 Task 一个 Single 文件，取消与原子 Attempt 发布沿用共同路径。
- Coordinator/恢复：validate_output_action 核对执行与恢复动作，选中输出携带表用途并匹配原派发契约；表输出阶段由 `PlanStage::table_output` 持有目标 Schema。计算交接与表提交仍分开；已发布输出只核对/读取，不能恢复执行。
- CLI：内部表、元信息表写和 Hudi 分发改用正常片段与表输出契约。旧 WriteTable 保存计划及显式 SQL 夹具继续解码和执行。
- 协议：新表契约 ExecutionPlan v11 / Task v4 / Result v3；普通图和历史编码不升级。Worker Task 4 / Remote 7，托管集群拒绝旧能力。无新 AQE 改写，表写保持原有不自适应边界。

## 验证

公共协议、末端计算和提交交接跨模块变化，最终准备完成后运行一次完整主 CTest 和独立元信息服务验收。开发先运行 Worker/协议、表写、类型化图与恢复聚焦检查。

首轮聚焦 6/7，25.04 秒；typed_execution 暴露规划错误地要求所有 Single 输出分区为 0，已改为保留合法原分区。其余 Worker、注册、PG 内部写入、旧表写上下文、检查点和协议通过。新增测试最初误用已发布输出的 resume_table，源码核对后改为验收核对/读取且拒绝重跑，不改变生产终态机制。相关日志保留 `runs/output-contract-focused-1.log`。

第二轮 typed_execution / typed_recovery 2/2，6.98 秒；新增三种表写恢复场景覆盖真实 Coordinator SIGKILL、Worker 重启丢失输出和保留预算，原四种查询恢复场景保留。日志 `runs/output-contract-focused-2.log`。

最终聚焦 Worker / registry / typed_execution 3/3，7.03 秒，覆盖 Task 专属片段、目标 NULL 约束、字段 ID、远程发布上下文、输出用途匹配和旧能力拒绝；日志 `runs/output-contract-focused-3.log`。Hudi 故障夹具改为从任务中的表输出声明和 stage 字段定位原生写 Attempt，保留重复提交检查与真实 Worker/Java 进程故障，不写死 Stage 1。

## 最终验收与证据复用

- 首轮主构建无过滤、串行完整回归 67/68，622.79 秒。唯一失败 hudi_distributed，原因是新入口用 0 号 Dataset，违反非零身份约定；不是 Java/bootstrap 故障。原日志 `runs/output-contract-full-regression.log` 及失败目录 `runs/hudi-distributed-8u7bs224/` 保留。
- 完整回归结束后，仅将 `modules/application/src/open_table_execution.cpp` 的 hudi-dispatch 分支中 Dataset ID 及引用从 0/1/2 改成 1/2/3。数据图形状、计算、分区、协议及其他入口不变；差异见本地 `runs/output-contract-hudi-fix.diff`，修复前入口差异保留在 `runs/output-contract-full-hudi-entry.patch`。
- 修复后 hudi_distributed 完整受影响场景 1/1，58.71 秒，包含正常原生写、重复提交、Worker/Java 故障与恢复；日志 `runs/output-contract-hudi-acceptance.log`。复用首轮其余 67 项证据，不宣称单轮 68/68 全绿，不重复全仓或已覆盖 quick。
- 独立元信息构建无待编译项，完整验收 2/2，0.94 秒；日志 `runs/output-contract-metadata-acceptance.log`。主构建及修复构建成功，无新增编译警告。
- 模块边界 204 个源码/头文件、Python 语法、205 个本地文档链接和差异格式检查通过；主注册 68 项、独立注册 2 项，包含 Hudi/S3/PG/console 与完整拆分网络矩阵。
- 机器可读完整主测试名单与选择依据：本地 `runs/output-contract-validation.json`。本轮不改变服务端表提交状态机，QueryService 仍在表适配回执确认后才返回写成功；表候选输出暂不接入输入流水化。

## 限制

只实现既有 Parquet 表输出和原提交语义，不实现通用插件 ABI、多表事务、新表格式、动态覆盖或 AQE。单个表输出不隐式丢弃同片段其他必需输出根，此类组合明确拒绝；历史 SQL 编码仍保留，但正常写入口已迁移。验证范围为 macOS ARM64 本机与回环网络，不代表 Linux 或物理多机。
