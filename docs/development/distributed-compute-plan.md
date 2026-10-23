# 分布式计算模块整体实施计划

更新日期：2026-10-23。现状基线：`8d8d696`，分支 `codex/spark-scheduling`。本文是开发路线及验收计划，不是第二份架构设计；职责、状态归属与跨角色契约以[总体设计](../design/README.md)为准。后续切片在启动时核对代码并细化任务，不因列入本文而自动获得实施授权。

## 1. 目标与完成口径

将批处理分布式执行管理尽量按 Spark v4.0.1 原有代码结构、对象分工和控制流程移植为 C++；节点内计算复用固定 DuckDB v1.4.3。保留现有注册围栏、共享资源账本、检查点、取消和表输出发布能力。适配差异必须逐项记录，不能只复用类名就宣称完成移植。

目标不包括 Spark JVM、Catalyst、用户 RDD/DataFrame API 或 Streaming。PG 编译、Catalog/TM 有自己的模块计划；本计划只维护它们与执行层的交接。AQE 与缓存暂缓，公平调度、推测执行、自动扩缩容、HA 不作为基础阶段前置。

完成口径分三层，不使用无依据的完成百分比：

| 层次 | 条件 | 当前判断 |
|---|---|---|
| 可运行原型 | 正常执行、并行分支、故障恢复与结果正确性有证据 | 已具备受限闭环 |
| 基础移植闭环 | 规划、DAG、任务调度、输出跟踪、Shuffle 与 DuckDB 交接各有明确对应和验收 | 未完成 |
| 运行成熟度 | 固定制品在 Linux、物理多机、规模和持续故障下有正确性与资源证据 | 未验证，不能外推 Spark 成熟度 |

## 2. 当前整体视图

```mermaid
flowchart TB
    P[PG 自有计划] --> G[Dataset / Dependency / Stage / Task 规划]
    G --> D[DAGScheduler]
    D --> T[TaskSchedulerImpl / TaskSetManager]
    T --> B[SchedulerBackend / 共享资源账本]
    B --> W[Worker / DuckDB]
    W --> O[输出登记与 Shuffle]
    O --> D
    O --> R[结果交付 / 清理 / 表输出交接]
    O -.有效统计.-> A[AQE：暂缓]
    A -.下游调整.-> G
```

| 边界 | 现有实现 | 主要差距 |
|---|---|---|
| 计算图与执行规划 | 类型化 Dataset/Operator、窄依赖、ShuffleDependency、Hash/Broadcast/Gather、Stage/Task | 逐项核对 Stage 边界、读取规格及任务生成；有功能不表示完整移植 |
| DAG 与失败恢复 | S01 正常推进，S02 FetchFailed 事件、缺失任务重提、旧轮次围栏 | 已接 Worker 失效整批撤销和结果依赖驱动的补算，尚未运行验证，见[本次记录](../work-items/worker-output-loss.md)；未覆盖完整 ActiveJob、共享 Stage 和缓存依赖 |
| 任务调度 | 单 Query 多 TaskSet；Attempt、取消、基础设施重试；跨 Query 共享 FIFO/Registry | 每 Query 一个 TaskScheduler；失败体系及资源事件路径仍有适配 |
| Backend / 集群 | 注册心跳、启动实例隔离、原子预留、未知派发核对 | 同步 RPC 轮询；不等同 Spark 的全部资源 offer / 状态回报机制 |
| 输出跟踪 | S03 查询级 OutputTracker 统一有效任务输出、位置/摘要/epoch，物化统计为内部派生视图 | 本地接口已落地，验证见 [S03](../work-items/S03-output-tracker.md)；不是独立 Tracker 服务或 Worker 缓存协议 |
| Shuffle | S04 首片已接入 Manager/BlockResolver/Reader/Writer，保留 Parquet 和文件传输 | S05 已移除 Master 中间镜像，未运行本次测试；第三方替换、独立服务未实现，见 [S05](../work-items/S05-worker-exchange.md) |
| Worker 计算 | 共享 DuckDB 实例、独立任务连接、类型化局部计划 | 输入准备、分区写入及额外物化成本需核对与测量 |
| 结果与清理 | Master 侧最终 DuckDB 物化、批次游标、取消及释放 | 仍需明确不同 Exchange 的生命周期和数据所有权 |
| 验证 | S02 最终完整 CTest 50/50，macOS ARM64 回环 | Linux 新路径、物理多机、规模、性能及持续故障未验证 |

当前源码映射见[模块现状](../modules.md)。S01、S02 的“完成”只针对对应切片，不代表整行能力全部完成。

## 3. 实施顺序与验收

以下编号是后续切片的计划标识，尚未建立实施任务卡。S03 → S04 → S05 是优先主线；S06 在这些交接稳定后收敛调度差异；S07 验证最终基础制品。各阶段先形成聚焦证据，不等到最后才检查正确性。

| 阶段 | 状态与交付边界 | 核心验收 |
|---|---|---|
| S01 基础正常调度 | 已提交 `1f0df14`；DAG → TaskScheduler → TaskSetManager → Backend | 独立 Stage 竞争、完成即推进下游；完整回归 50/50 |
| S02 事件式依赖恢复 | 已提交 `8d8d696`；退役 Stage Attempt、精确失效、必要依赖重提 | 多消费者修复去重、迟到失败/成功围栏、取消禁止重提、兄弟继续运行；完整回归 50/50 |
| S03 输出跟踪 | 本次完成；统一任务选择记录、块位置/摘要、完整阶段视图、epoch 与精确失效，见 [S03](../work-items/S03-output-tracker.md) | 同一输出只有一个有效选择；旧失败不撤销新输出；节点输出失效可定位；多个消费者共享登记并只补缺失任务 |
| S04 Shuffle 控制与数据交接 | 接口首片已实现、仅构建/静态检查，按用户要求不运行测试；先接现有文件实现，见 [S04](../work-items/S04-shuffle-handoff.md) | 按 map/reduce 范围读取；空分区、重复读取、传输损坏、部分写入和 FetchFailed 正确；输出完整发布后才登记 |
| S05 DuckDB 执行与输出生命周期 | 中间镜像移除及 Worker 元数据确认已实现、构建通过，未运行测试，见 [S05](../work-items/S05-worker-exchange.md)；其余输入/输出生命周期核对与运行验收待完成 | NULL/类型/精度与结果一致；取消释放资源；活跃消费者输出不被清理；实际测量额外物化、磁盘/网络/内存成本 |
| S06 调度与 Backend 差异收敛 | 待启动；核对 Query/Job/Stage 关系、失败分类、资源 offer 和状态回报；确定常驻多 Query 的适配方式 | 跨 Query 竞争与取消隔离；重复/乱序事件；Worker 重启/失联及未知终止不超卖；明确保留与移植的每项差异 |
| S07 基础移植整体验证 | 待启动；固定部署、负载、制品及故障矩阵 | Linux 与物理多机正确性、故障恢复、资源释放、容量和长时间运行；分别报告性能与正确性，不宣称完整 Spark 兼容 |

### S03：先统一输出权威

从现有 MaterializationState、Coordinator 的 completed/stage_outputs 及输入绑定逻辑抽取职责，避免再造一份平行权威状态。调度拥有 Attempt 选择，Tracker 登记已验收选择及可用位置，DAG 根据缺失输出决定恢复。持久检查点与 Tracker 的重建关系须明确。

S04 保留 Parquet、文件 RPC、Master 镜像和 DuckDB 算法；S05 移除中间输出镜像，保留文件传输与 DuckDB 算法。Hash Shuffle 的输出跟踪与 Broadcast/Gather/最终结果分别建模，不能把所有 Exchange 直接当作 ShuffleMapStage。

### S04—S05：形成完整数据链路

S04 先用接口接住现有实现，明确 shuffle 注册、完整写入发布、块定位、读取范围、错误分类和释放。S05 已按用户要求移除中间镜像，接入 Worker 元数据确认、恢复与最终结果独立拉取；输出丢失恢复、结果交付和取消清理尚待运行验收，本次明确不跑测试。DuckDB 内部计算与缓冲管理优先复用，不移植 Spark JVM 算子。

输出统计区分行数、文件字节、累计网络传输、磁盘占用和内存峰值。数据格式、传输协议或兼容策略变更在对应切片记录，不隐含于接口整理。

### S06：明确常驻服务适配

Spark Driver 的应用级作用域与本项目常驻多 Query Master 不完全相同。不能把跨 Query 合成一个 TaskScheduler 实例本身作为完成标准；先确定 Query/Job 所有权、资源竞争及隔离契约，再选择共享实例或保留适配结构，并列出相对 Spark 的差异。公平池、本地性和推测执行在基础正确性稳定后独立立项。

## 4. 暂缓能力与扩展入口

| 能力 | 启动前置条件 |
|---|---|
| AQE | 有效 Shuffle 统计与读取规格稳定，明确计划版本和在途任务边界；首个场景单独定范围 |
| 缓存与共享 Stage | 先明确快照、输出引用、跨 Query 生命周期和回收；不从当前输出复用推导出缓存能力 |
| 公平调度、本地性、推测执行 | 基础调度差异有清单，具备相应负载与故障验收 |
| 自动扩缩容、HA | 单 Master 与物理多机验证后单独设计所有权与部署交接 |
| SQL/Catalog/TM 扩展 | 由各模块独立授权；本模块只验证固定来源、取消、结果和有效待提交输出契约 |

## 5. 源码对照与验证规则

固定参考 Spark v4.0.1：[DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[TaskSchedulerImpl](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala)、[TaskSetManager](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala)、[MapOutputTracker](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/MapOutputTracker.scala)、[ShuffleManager](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/shuffle/ShuffleManager.scala)。后续任务记录对应方法、C++ 所有者、输入输出、保留差异及验收，不复制未使用的完整 Spark 子系统。

每个切片按[测试选择规则](../testing.md)完成代码、文档和环境预检，对最终制品验收完整影响范围；开发期间仅运行聚焦测试，main 集成按该规则核对证据复用条件；有运行冲突、组合变化或不明确影响时最终全量一次。提交本身不触发全仓库回归；相关慢测试不因成本省略。模块归属/include 改动检查模块边界。环境/bootstrap 错误单列，不计作功能失败或成功。代码制品未变时不因文档提交重跑引擎测试。

基础闭环验收包含正常多 Stage、多个分支及消费者、分区缺失、Worker 真实失效/重启、未知派发、迟到事件、取消、精度/NULL 和输出清理。性能验收另外固定数据量、分区数、节点配置及计量口径，不从测试通过推导性能优势。

## 6. 当前交付与合并边界

本分支包含 S01、S02 代码及本整体计划。S01/S02 已实现；S03 本次完成，完整回归与 HDFS 超时复验边界以其独立记录为准，S04 接口首片已实现但未测试，S05—S07 与扩展项仍为后续工作。本次计划提交不改变运行代码。

S02 最终完整回归 50/50（660.11s），源码及主程序在回归期间未变；见[S01 验证](../work-items/S01-validation.json)、[S02 实现记录](../work-items/S02-event-recovery.md)及[S02 验证](../work-items/S02-validation.json)。证据限 macOS ARM64 回环多进程，不覆盖 Linux 新路径、物理多机、容量或性能。

合并时保留现有提交顺序并核对主分支新变化；若解决冲突改变代码或构建制品，对合并后的最终制品按受影响范围重新验证。不得把后续计划标为已完成，也不要自动开始 S03。
