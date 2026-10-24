# 开发进展

当前新增：[converter、DOUBLE 与表达式/AVG](../work-items/expression-types.md)，原始 TPC-DS 验证及差异以记录为准。

当前新增：[组合式算子扩展](../work-items/operator-extension.md)，支持多来源 Join、Sort/Limit、多键与 DECIMAL 聚合；验证与限制见记录。

更新日期：2026-10-24。本轮起点为原目录 main `108f851`，前两轮 Dataset/RDD 与任务契约收敛已提交；分布式批处理主链路、范围源文件复用与流水化 P1 已合入，来源分支/worktree 已清理，未推送。本页维护当前状态；阶段过程及原始失败保留在交付记录，不作为当前待办重复累积。

## 1. 当前状态

| 目标 | 当前已接入代码 | 仍需保留的边界 |
|---|---|---|
| 调度与生命周期 | 全局 FIFO、异步任务传输/结果准备、取消/发布围栏、未知预留保留、旧 Attempt 隔离；入口见 task_scheduler/task_set_manager、DAG 与 Coordinator | 继续核对组合改写与恢复后的状态交接；无公平池、推测执行或 Master HA |
| 扫描 | 固定大小/打开开销分组、行组范围、正常 PG/BoundPlan 配置传递；入口见 planning/graph_builder.hpp、worker/local_plan.cpp | 本地文件 RPC 首次仍传完整文件，同 Worker 范围任务可查询内复用；范围是合法行组读取，不是网络范围传输；未知统计及不可拆行组回退 |
| Shuffle | 完整输入暂存准入、任务四路预取、Worker 全局四路/来源端点两路限额、取消、FetchFailed、删除失败保留额度、发送/元数据读取寿命 | 单输入逐行片段已接就绪文件消费；聚合/Join/缓存/范围输入仍等待预取；保持整块读取，暂存额度仍整任务预留 |
| AQE | 有效物化统计绑定、单输入/成对合并、双侧倾斜配对、直接消费者引用展开、多阶段有界决策链及恢复；入口见 planning/dataset.cpp、recovery/execution_context.cpp | 历史独立物化布局的改写证明保留；新固定图不按 Join/聚合额外切 Stage，任务专属片段的 AQE 适配后置 |
| Join | 常规静态 Auto、合法运行时右广播、带摘要的 Worker 查询内文件缓存及容量/释放；入口见 planning/logical.cpp、worker/shuffle_io.cpp | 复用 Parquet 文件，不共享 hash table；缓存阈值不证明解码内存；无通用跨查询持久缓存 |
| 结果交付 | 普通 PG 远端分区结果、Worker 有界保留、发布前 DAG 修复、按需分区暂存、有界游标/异步 Pending、类型化错误、消费租约、关闭/析构清理 | 每次仍下载一个完整分区，须满足暂存预算；发布后消费失败不重算；无 Worker 重启租约重建或持久游标偏移恢复 |

## 2. 当前任务与下一步

本轮转为[TPC-DS 99 条基线](../work-items/tpcds-baseline.md)驱动：固定 DuckDB 1.4.3 原始 SQL/类型，SF 0.01 参考侧 99/99 成功，cspark 0/99 进入执行。已先补 DECIMAL 来源精确映射/单表投影，正常来源映射由 11/24 增至 24/24；查询形状等限制仍在，不能计为查询通过。最终主完整回归 68/68、独立服务 2/2 通过；未提交、未推送。下一完整查询目标为原始 Q96，需要多来源 Join 与通用末端排序/限制；共同缺口及实际限制见本轮记录。

本轮完成[单机多进程闭环验收](../work-items/multiprocess-closure.md)：仅补现有 pg_internal 的双 Worker 参与、原生 PG 聚合/Join 与传输/资源断言，复用已有故障及恢复入口；最终范围 19/19、独立服务 2/2 通过。未修改运行时代码，不外推全仓重验、物理多机或 Linux 验证；本轮改动未提交、未推送。

当前流式修复已完成：主完整回归 67/68，唯一独立 Hudi oracle HTTP 400 项原代码复验 1/1；独立服务 2/2。详见[修复与原始失败记录](../work-items/union-streaming-fix.md)，已本地提交。

当前切片：固定 DAG 的分支、共享 Exchange、汇合与失败恢复。Dataset 同源同分布要求复用生产身份，各消费者保留读取次数；正常/丢失修复与崩溃恢复使用同一保存图。含 Union 的原生片段已改为连接内、本次查询的无隐式顺序流式读取，先前完整物化规避已撤销；详见[流式修复](../work-items/union-streaming-fix.md)。最终主回归 68/68、独立服务 2/2，已本地提交；验收见[固定 DAG 交付](../work-items/fixed-dag-closure.md)。

本轮已完成：统一计算输出与作业完成契约。表输出目的地独立于 LocalPlan 计算，字段映射进入末端分区片段；沿用原有有效输出交接、取消与表提交确认。Spark v4.0.1 的 ResultTask / FileFormatWriter / FileCommitProtocol 已作源码对照。不扩展算子、类型、存储功能或 AQE。首轮全仓 67/68，修复 Hudi 入口身份后受影响 1/1，独立服务 2/2；已本地提交。实际证据见[本轮记录](../work-items/output-completion-contract.md)。

前轮已完成（提交 `108f851`）：以 main `f477481` 为基线，收敛 Stage/Task/Worker 执行契约。正常片段只依赖计算图、端口和输入；历史 SQL 字段进入独立兼容载荷，Worker SQL 执行隔离，保留已有 WriteTable 发布与恢复。主构建完整回归 68/68、独立元信息服务 2/2，通过；随本提交交付。实现、首轮测试失败及最终证据见[本轮记录](../work-items/task-computation-contract.md)。

当前主线是[Dataset/RDD 与固定图框架收敛](distributed-compute-plan.md)：一套模型，Dataset 表达表式数据和转换，RDD 表达分区计算及依赖，Stage 按 Shuffle 依赖划分。已完成代码收敛及源码职责映射，回写[标准设计第 9 节](../design/README.md#91-分布式计算模型已确认决策)，实现和验证状态见[本轮交付](../work-items/dataset-rdd-framework.md)。

当前已经分离 Dataset/RDD、迁移旧图入口、按依赖生成 Stage，并把必要中间验收放回 Task 内；不等形状的任务片段和依赖读取组均进入保存格式。本轮验收已完成：首轮全仓 63/68，修正夹具及 Auto 估算后最终影响范围 25/25，另有独立服务 2/2；保留原始失败，详见本轮交付。AQE 不扩展；含任务专属片段的图没有证明时保持原图。[输入流水化计划](../work-items/input-compute-pipeline.md)的 P2—P5 不再是默认主线。

SQL 扩展、Iceberg/Hudi 扩展、自动历史文件回收、Linux 新路径、物理多机、HA 和性能容量另定范围；已有 AQE 和内部 PG 写入不再列为“尚未实现”。内部 PG 写入仅限[内部表说明](../internal-tables.md)规定的 INSERT SELECT；独立 Iceberg 服务的 PG 写入仍未开放。

本次已重建原目录 build 并完成范围验收；与历史快进集成时未重建的状态分开记录。后续工作范围由用户指定，不自动恢复 AQE 或流水化 P2。

## 3. 最近交付与证据

| 交付 | 实现与集成状态 | 验证及限制 |
|---|---|---|
| [分布式批处理主链路](../work-items/distributed-batch-execution.md) | 已合入 main | [验证记录](../work-items/distributed-batch-validation.md)：42 项分次取得通过证据，包含真实失败和修复，不是一次全仓通过 |
| [范围源文件复用](../work-items/distributed-batch-validation.md#后续切片范围源文件复用验收) | 同 Worker、查询内复用范围任务的完整下载 | Worker 检查与 9 项相关场景通过；首次仍传完整文件，无跨 Worker/查询共享 |
| [流水化 P1](../work-items/input-compute-pipeline.md) | 就绪文件进入单输入逐行计算，复用输出 writer，完整任务发布 | 最终 9/9 相关验收，48.98 秒；未做全仓回归、聚合/Join 流水或性能验收 |
| [main 快进集成](../work-items/distributed-batch-validation.md#main-集成与证据保留) | 56 个来源提交，运行源码一致，20 份日志保留 | 复用上述分支证据，未重新构建原目录或重跑引擎；macOS ARM64/回环 |
| [内部事务与直接输出集成](../work-items/transactions-direct-integration.md) | 已完成的前序集成，包含 T03—T05、S05 和 Worker 输出失效 | 对应历史制品 `60d29bc` 主仓库 68/68、独立服务 2/2；不覆盖此后全部改动 |

其他交付和原始失败见[交付索引](../work-items/README.md)。历史测试只属于对应制品；当前 main 不声明全仓最新回归通过，也没有物理多机、生产容量或性能优势结论。

## 4. 文档分工

| 入口 | 维护内容 |
|---|---|
| [总体设计](../design/README.md) | 目标职责、状态归属与跨模块契约；不代替实现和验收 |
| 本页、[当前目标](goal.md) | 当前状态、下一步、待办及阻塞；目标页提供简短导航 |
| [模块映射](../modules.md) | 当前源码归属与构建依赖 |
| [使用与协议](../README.md) | 入口、配置、接口和支持边界 |
| [交付索引](../work-items/README.md) | 对应制品、实施过程、失败、修复和最终证据 |
| [历史资料](../history/README.md) | 退役路线和历史盘点，不作为当前实施计划 |

## 5. 更新规则

- 开始工作：读取本页、总体设计及相关任务卡，核对实际基线；写清本次目标和下一步。
- 状态使用“待讨论、已确定、进行中、阻塞、完成、取消”；验证状态另写“未验证、聚焦通过、完整回归通过”及对应制品，不能用“完成”替代验证说明。
- 阶段交接：更新已完成部分、剩余工作、阻塞和可直接继续的动作；没有代码变化也可交接设计结论。
- 结束任务：交付记录保存最终证据，本页更新摘要；未完成事项明确转回待办或关联后续任务，不能随任务关闭消失。
- 验证遵循[测试选择规则](../testing.md)：开发按行为聚焦、切片交付覆盖完整影响范围、main 集成按一致制品证据复用规则决定范围；公共变更影响不明时全量。提交本身不触发全量，已覆盖的 quick 不重复，纯文档不重跑引擎。
- 每次更新修改日期；整理基线仅代表首次盘点，后续任务各自记录实际基线。历史交付保留原始验证结论，不改写成当前状态。
