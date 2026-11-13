# 当前源码与构建模块

本页维护源码与构建模块的职责入口，不定义新的服务能力或演进路线。主体归属核对始于 2026-10-24 的 `2cbc192`，主链路与生命周期表保留其 2026-10-30 `f710057aa22a` 静态阅读基线；后续模块条目随对应实现更新。2026-11-04 在 `2a58026a` 上补核构建入口、独立 metadata 依赖和内部类型交接，未重新审计整页全部函数或执行引擎回归。目标职责以[标准架构](../design/README.md)为准，目录、构建库和进程不要求一一对应。

模块 include 检查同时覆盖 `.cpp/.c/.hpp/.h/.inc`，识别双引号和 `<cspark/...>` 项目头文件；外部系统头文件不按项目目录推断所有者；frontend 与 Shuffle 无引擎依赖闭包也沿私有相对 include 继续核对。CLI 原生区域解码/重组另有归属约束。该检查与 CMake 传递依赖限制共同约束代码归属，不证明运行时正确性。

## 跨模块主链路核对

核对日期：2026-10-30；源码基线 `f710057aa22a`。下表为正常 PG 计划入口及相关取消、结果与内部写入交接的静态阅读入口，不更新本页其余历史条目的核对基线，不表示这些路径已重新运行验收。总体契约见[架构设计](../design/README.md#跨模块交接契约)。

| 交接 | 实际源码入口与观察 |
|---|---|
| frontend 执行准备 | [pg_gateway.cpp](../../src/frontend/pg_gateway.cpp) 的 `Session::refresh/execute` 先请求 read_context、匹配 Schema/固定快照，再单次提交并取得 master 查询 ID；PG 描述和运行句柄边界见[frontend 参考](frontend.md) |
| 来源与提交组合 | [cluster.cpp](../../src/cli/cluster.cpp) 的 `resolve/authorize/lower` 及 QueryService 构造回调解析来源、编译计划、注入内部表 `publish`；[query_service.hpp](../../include/cspark/master/query_service.hpp) 定义三类解析回调和 PreparedClusterWrite |
| 关系到任务 | [sql_execution.cpp](../../src/cli/sql_execution.cpp) 组合 NativeQuery→原生 LogicalPlan→分布式 PhysicalPlan→RDD→Stage/Task；原生模板由 native_planning 编码，master 拥有合同准备和展开 |
| 请求与终态 | [query_service.cpp](../../src/master/query/query_service.cpp) 的提交分支核对规范请求，`cancel_execution/execute_query/release` 区分取消裁决、publication、执行结果、消费与清理；查询 ID 由 master 分配，释放后移除登记 |
| DAG 与资源 | [dag_scheduler.hpp](../../include/cspark/master/dag_scheduler.hpp) 的串行事件入口和 [task_scheduler.hpp](../../include/cspark/master/task_scheduler.hpp) 的查询上下文/全局宿主分离；[registry.cpp](../../src/master/cluster/registry.cpp) 的 `reserve/accept/finish_query` 核对当前成员并保留未知关闭的预留 |
| Worker 输出 | [task_runtime.cpp](../../src/worker/task_runtime.cpp) 按 canonical 请求去重及管理状态；[server.cpp](../../src/worker/server.cpp) 执行后在原状态锁内原子登记全部 artifact，再调用运行时标记 succeeded；[task_execution.cpp](../../src/worker/task_execution.cpp) 验收完整布局并发布候选目录 |
| 输出与 AQE | [output_tracker.cpp](../../src/master/query/output_tracker.cpp) 登记唯一有效选择，[shuffle_manager.cpp](../../src/master/query/shuffle_manager.cpp) 解析布局和块；[coordinator.cpp](../../src/master/query/coordinator.cpp) 串行核验 AQE 并分步安装，清理先 detach、再关闭 Worker/文件服务与释放输出 |
| 结果交付 | [query_service.cpp](../../src/master/query/query_service.cpp) 从 Coordinator 的 `DeliveredQueryResult` 接收已发布产物路径和远端引用；[result_store.cpp](../../src/worker/result_store.cpp) 属于 `cspark_worker`，拥有结果租约、文件/容量与游标登记，通过 `ResultSource` 持有普通任务产物；网络入口负责协议转换。执行实例通过注入工厂打开读者；[cursor.cpp](../../src/result/cursor.cpp) 的 `fetch_batch_shared/close` 管理最近批次重放、粘性消费错误和读者退出。完整职责及尚未拆出的边界见 [Worker 设计](../design/worker.md#worker-内部职责与依赖边界) |
| 内部提交 | [internal.cpp](../../src/transaction/internal.cpp) 的 `seal/commit/status` 按持久 operation 查证，仅明确版本冲突触发 append rebase；[catalog.cpp](../../src/catalog/catalog.cpp) 维护条件提交和持久回执，master 通过注入回调取得确认 |

已阅读 [result_cursor_test.cpp](../../tests/master/result_cursor_test.cpp) 的重放、失败保持及关闭断言，以及 [consumption_test.cpp](../../tests/master/consumption_test.cpp) 的取消/发布/消费过期竞态场景；仅说明对应断言存在，未执行测试。未逐项审计全部算子、存储适配、Catalog SQL 事务实现、上游失败路径或平台行为，不将接口注释中的历史恢复描述作为当前运行证明。

## 模块生命周期补充核对

核对日期：2026-10-30；源码基线 `f710057aa22a`。仅补充下列关口与所读函数，不扩大前述核对范围，不表示运行验收。对应有效契约在各设计页维护。

| 模块 | 已读取的源码接点 | 设计需要保留的区分 |
|---|---|---|
| 规划 | [sql_execution.cpp](../../src/cli/sql_execution.cpp) 的 compile_native_query；[physical_rdd.cpp](../../src/master/planning/physical_rdd.cpp) 的 lower_physical_partitions | 必须降低与可选规则；初步属性与实际分区域；编译字段链接与运行时选择 |
| 调度与 AQE | [task_set_manager.cpp](../../src/master/scheduling/task_set_manager.cpp) 的结果验收/选择分支；[task_scheduler.cpp](../../src/master/scheduling/task_scheduler.cpp) 的 poll/detach/drain_work；[dag_scheduler.cpp](../../src/master/query/dag_scheduler.cpp) 的 handle_events；Coordinator 的候选快照和分步安装 | 异步就绪与状态生效；当前 TaskSet/轮次围栏；候选形成与多对象安装完成 |
| Worker | [server.cpp](../../src/worker/server.cpp) 的输入缓存、staging_lease、InputCleanup 和执行连接交接；[worker.cpp](../../src/worker/worker.cpp) 的 open_task/configure；[task_execution.cpp](../../src/worker/task_execution.cpp) 的校验和候选目录发布 | 已接纳与正在计算；任务连接与实例；候选目录与服务发布；删除成功与预算归还 |
| Shuffle | [shuffle_io.cpp](../../src/worker/shuffle_io.cpp) 的 reserve_staging/reserve_read_for/fetch/fetch_many | 输入暂存与网络许可；缓存副本与生产输出；读取错误的输入索引与 DAG 修复 |
| frontend | [runtime.c](../../src/frontend/pg/runtime.c) 的 start/run/close_state；[pg_gateway.cpp](../../src/frontend/pg_gateway.cpp) 的 guard/HelperSignalMask/launch_rpc/Session 清理；[plan_adapter.c](../../src/frontend/pg/plan_adapter.c) 的原函数 ACL 和内联依赖 | 缓存描述与运行句柄；辅助线程通知与 RPC 结果；执行/消费/提交未知的错误出口 |
| 类型与编码 | [schema.cpp](../../src/common/schema.cpp) 的 validate_schema/widened_integer_type；[native_plan.cpp](../../src/executor/native_plan.cpp) 的原生提交/批次校验；[result_stream.cpp](../../src/executor/result_stream.cpp) 的 Schema/单元格读取；[output_writer.cpp](../../src/executor/output_writer.cpp) 的批次写出适配 | 公共类型与原生布局；借用批次与拥有对象；原生计算错误与非空/输出合同；结果消费与业务执行 |

资源顺序另核对了 ShuffleReadBudget 的联合许可、BroadcastInputCache 的 loading/回退与 release_query、Worker 输入清理，以及 QueryService 的消费游标释放；文件删除与额度归还见 [staging_cleanup.hpp](../../src/worker/staging_cleanup.hpp)。[Registry](../../src/master/cluster/registry.cpp) 的 expire_locked/register_worker 撤销旧成员域账本，与向原进程确认终止分开；[AsyncWorkPool](../../include/cspark/master/async_work.hpp) 队满返回未接纳，不在控制线程等待排队空间。

已阅读 [worker/execution_contract_test.cpp](../../tests/worker/execution_contract_test.cpp) 的同 owner 等待不占全局许可、备用 owner 许可归还、暂存超限/取消及删除失败后的额度保留与重试断言。仅为局部静态证据，未执行，未证明跨层无环或大负载活性；资源预算不是新的上游机制迁移。

补充阅读了 [control_test.cpp](../../tests/master/control_test.cpp) 的异步完成通知与 offers 断言、[native_plan_test.cpp](../../tests/executor/native_plan_test.cpp) 的原生绑定构造，以及 [worker/execution_contract_test.cpp](../../tests/worker/execution_contract_test.cpp) 的多文件 Schema 拒绝/行袋断言。只据所读场景说明测试意图，未执行，未审计整份故障矩阵。既有设计中的固定 Spark/DuckDB/PG 源码对照保留；本次不声称重新核对全部上游或新增机制迁移。

执行定义的逐字段比较由 `plan/comparison.hpp` 维护，master 的 `plan_comparison.hpp` 仅补充 AQE 版本身份。`plan/typed_execution.cpp` 拥有通用的不可变校验记录和上游依赖失效传播，`plan_codec.cpp` 的快照工厂接纳可选基版本；它们不依赖 AQE 规则或输出选择状态。

master 服务的 DuckDB 规划实例由入口组合层持有并注入 native_planning，分析与规划请求独立创建 Connection；不让 master 控制模块直接依赖 DuckDB。所有权、配置及失败边界见[共享规划实例](../design/physical-plan.md#master-共享规划实例)。

## 可选执行准备模块

`master/execution_preparation.hpp` 与 `master/optional_preparation.hpp` 维护无输出选择权和派发权的准备接口及不可续期的提交期限。DAG 仍是 Stage 转移所有者；Coordinator 仅派生有界选中域并调用附件。`runtime_filter` 是该接口的独立使用者，依赖只读计划与 master 接口头，不链接 master 执行实现；`optimizer/runtime_filter.cpp` 拥有候选选择，`native_planning/filter_proof.cpp` 拥有原生语义证明，`native_planning/scan_preparation.cpp` 拥有原生键域消费适配，`worker/scan_preparation.cpp` 组合既有缓存/读取预算。默认开启、显式关闭、准入、成本与上游差异统一见[可选扫描准备](../design/distributed-execution.md#可选扫描准备与-runtime-filter)。新增 module 的 include 依赖由 `check_module_boundaries.py` 约束，不放宽原角色的反向依赖。

## 现有角色

| 归属 | 源码及接口 | 当前负责什么 |
|---|---|---|
| frontend | `src/frontend/`、`include/cspark/frontend/` | 常驻 PG 扩展、原生协议/权限/Portal、窄 C ABI、自有计划与异步网关 |
| compute-master：集群 | `src/master/cluster/`、`master/registry.hpp` | Worker 成员、租约、容量与跨查询预留 |
| compute-master：规划 | `src/master/planning/`、`master/planning.hpp` | 入口组合层编译 NativeQuery，master 负责显式 PhysicalPlan 的必要属性准备、固定来源分区域和 Stage/Task 展开；不在 Stage 临时选择 Join/聚合策略；已有 Exchange 的代表引用由物理准备层独立选择并验证 |
| compute-master：调度 | `src/master/scheduling/` | TaskSchedulerImpl 唯一推进宿主、TaskSetManager、SchedulerBackend 与共享 FIFO；无独立查询轮询调度模式 |
| compute-master：查询 | `src/master/query/`、`master/{query_service,coordinator,stage_outputs,materialization,stage_statistics}.hpp` | 常驻查询服务、DAGScheduler 正常阶段推进与事件式依赖恢复、单查询协调与输出失效交接、输出验收与物化、统计与结果交付 |
| compute-master：恢复 | `src/master/recovery/`、`master/adaptive_plan_state.hpp` | 内存 AQE 计划状态；查询取消和表输出交接由 Coordinator 内存终态裁决，持久表提交归 transaction/Catalog |
| compute-worker | `src/worker/`、`include/cspark/worker/` | 注册心跳、任务服务、输入准备、固定/共享资源策略、DuckDB 实例与任务连接、输出发布和清理 |
| Catalog | `src/catalog/`、`include/cspark/catalog/` | 当前 SQLite 元信息及条件提交服务，保留已有写入状态和引用记录 |
| 现有事务实现 | `src/transaction/`、`include/cspark/transaction/` | 自有内部表事务、既有 append/overwrite、提交确认、恢复、回收及文件发布；独立 Iceberg 服务见下文 |
| 程序入口与组合 | `src/cli/`、`include/cspark/cli/` | 命令行组装、编译与 lowering 的组合调用、查询输出与表提交恢复的衔接 |

长线 Spark SQL/分布式/AQE 能力在上述 C++ master/worker 中持续迁移，目标计划分层见[标准设计](../design/README.md#plan-evolution)；本页仍只映射现有实现，不把目标优化器、CTE 或通用 AQE 记为已完成，也不引入 JVM Spark/Catalyst/JNI 生产链路。

`scheduler_test` 的子进程宿主只注入异常退出、信号和损坏清单；成功与失败的计算均调用生产任务执行适配。

`src/master/query/result_retention.hpp` 是查询协调层的私有事件准入工具，持有短期请求窗口及续租期限；复用 `worker/client.hpp` 的异步结果租约调用与 transport 取消通知，不增加模块、线程或状态权威。结果选择仍归原 master，上传、未知写入和回收额度仍归 Worker ResultStore。

Shuffle 批量获取仍由 `worker/shuffle_io.cpp` 的原 Executor 准入与计账；`transport/client.hpp` 只提供有界多 key 字节流和逐槽位事实，`transport/server.cpp` 仍拥有 artifact reader/文件工作池。摘要、输入安装及主备策略不下沉到 transport，DAG 的输出选择/失效权威不变，无新模块或线程。

`protocol/task_replay.hpp` 仅描述原canonical元数据字节的分段所有权和精确比较，task.cpp/remote_task.cpp沿同一字段writer输出旧文本或分段凭据；不是计算行值serde。Worker沿私有缓存模板拥有注册/Query内的可选共享字节，TaskRuntime仍拥有接纳回执。见 [精确重放凭据](../design/worker.md#worker-精确重放凭据共享)。

`worker/task_definition_cache.hpp` 的私有模板同时管理计算定义和 Broadcast 元信息，二者分开计费；protocol 拥有元信息提取、完整恢复和指纹，Coordinator 只提供普通 Broadcast 资格提示，最终合法性仍由完整合同判定。没有增加模块依赖。

`worker/task_definition_cache.hpp` 是 Worker 私有的有界不可变定义缓存，不拥有 Attempt、输出或 DuckDB 可变计划；protocol 的定义专用绑定 codec 只能附接受检 base，完整 codec 仍拒绝缺失计算。worker client 的 `TaskDefinitionState` 是 Backend 私有的查询派发辅助索引，只协调已计费的首发等待与提示。TaskSet/Backend 在原取消和接纳期限内退出等待，Registry 与 TaskRuntime 的接纳/未知账本不变，无新模块/线程。

`worker/task_result_metadata.hpp` 是 Worker 私有的有界成功信封构造，复用 protocol 转换和 transport 消息上限；ArtifactLifecycle 保留元数据读者及文件校验。TaskSetManager 的新读取仍在原结果池/额度中执行，Coordinator 做原输出校验，原选择/注册/取消围栏不变，无新模块或线程。

`WorkerNode` 是节点内执行核心，`WorkerServer` 才是完整任务服务。`worker/client.hpp` 是远程调用接口，其构建库不链接 Worker 服务或 DuckDB。master 使用这个客户端，不依赖 Worker 实现。

`src/cli/open_table_execution.cpp` 仅提供文件表及 Hudi 管理入口，`services/hudi/` 独立使用 JDK 17/Hudi 1.0.2；固定读准备和 Hudi 原生事务状态仍在 Java 适配器中。历史操作确认、abort 和 `LegacyWriteFence` 写者封口保留。Hudi 的 Spark oracle 仅用于互操作测试。原型边界与运行条件见[使用说明](../guides/tables/open-tables.md)。

生产查询服务直接接收 ExecutionPlan，不传递反馈对象，也不写空的 `optimizer-feedback.txt`；实际选中输出统计仍归 master。测试模型契约见[优化器反馈](optimizer-framework.md#预计与实际反馈关联)。

## 公共基础

统计事实与估算实现的现有模块归属：`common/statistics.hpp` 和 `src/common/statistics.cpp` 归 `cspark_common`，不依赖引擎/存储/计划；`src/table/parquet.cpp` 归 `cspark_table`，拥有格式解码；`src/plan/physical_estimates.cpp` 归 `cspark_plan`，拥有现有估算公式，与计划容器分开。没有新增库或模块依赖边。详细契约见[统计边界](optimizer-statistics.md#格式统计与估算的扩展边界)。

2026-10-29 新增独立的 `native_planning/` / `cspark_duckdb_planning`，
普通 NativeQuery 编译组合由 `cli/sql_execution.hpp/.cpp` 的 compile_native_query 提供，属于 cspark_entry；调用桥接 build、独立 PP optimizer 的初始广播选择/转换、master prepare/RDD/Stage，再以回调编码片段。native bridge 只持有原生对象和编码，不调用角色服务。来源绑定只返回 NativeTaskSource。

AQE 编译上下文按三方职责交接：`native_planning/adaptive.cpp` 识别原生 Join/RowLocal 区域资格、映射外部输入键，并返回持有查询局部 session/区域封装的重编码能力；`plan/physical_lowering.hpp::AdaptiveFragmentTemplate` 是不含 DuckDB 对象的编译期回调合同，不编码进 Task。`master/planning/adaptive_compilation.cpp` 按 Stage、lowering trace 和计算身份匹配唯一 Hash Join 请求，核对原样重编码后才登记模板；CLI 只注入桥接与广播策略回调并组合流水线，不解码或重组原生区域。可选规则关闭、候选不合格和重编码不一致仍保留原计划，运行时物化选择与安装围栏不变。

该职责整理对照 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AdaptiveSparkPlanExec.scala::createQueryStages/createNonResultQueryStages` 及 `AdaptiveQueryExecSuite.scala::runAdaptiveAndVerifyResult`、SPARK-30291/47148；保留规划、物化和失败取消的边界，不迁移 JVM Stage 对象或新增 AQE 算法，未执行上游测试。

`native_planning/exchange_reuse.cpp` 在同一原生桥接模块内产生 owned Exchange 等价候选及字段映射；入口层独立开关调用；`optimizer/exchange_reuse.cpp` 经 plan 合同校验后选择代表引用，强制校验归 `plan/physical_reuse.cpp`，Stage 展开沿选中引用裁剪重复独占分支，不增加桥接层到角色库的依赖，见[候选证明](optimizer-framework.md#exchange-复用候选证明)。

分支/兼容输入 coalesce 由 `physical_stages.cpp` 的执行区域结果统一声明读取域、`dataset.cpp` 形成连续桶修订，Coordinator 按独立开关核验安装，边界见[物理读取修订](../design/physical-plan.md#单输入-shuffle-coalesce-的物理读取修订)；扫描分区使用固定范围 provider。独立任务仅保留原生片段/ExecutionPlan 编解码和执行合同。详见[物理计划当前边界](../design/physical-plan.md)。

现行 coalesce 的分区/源身份、选中 Attempt、generation 和 live 安装围栏保持原合同。 单输入 coalesce 同样只处理已声明 physical_read 的原生图；分区字节核对和连续边界构造继续在当前物理读取路径完成。
它依赖 `cspark_plan` 及值协议、基础辅助库，
不依赖角色服务、`cspark_storage` 或 `cspark_executor`。
`native_planning/range.cpp` 持有无状态的原生列批次范围路由适配，供 Worker 的
`DuckDBShuffleWriter::append_range` 在计算输出边界调用；不注册标量函数、不构造桶表达式。
当前采样边界由 `range_sample.cpp` 构造和核验原生采样、加权边界及比较键；`physical_range.cpp` 连接 Partial/Final、广播和路由。原生本地排序及旧 MIN/MAX 协议的兼容证明分别保留。
桥接仍不依赖 executor 或角色服务，Worker 使用已有桥接依赖；不增加反向依赖。
当前范围合同见[顺序与范围辅助](../design/physical-plan.md#364-顺序窗口与范围辅助)，早期实现过程见 [RangeSort 工作项](../work-items/native-range-sort.md)。全局窗口分解由私有 `physical_global_window.inc` 选择，固定排名摘要计划与实际树证明归 `rank.cpp`/`fragment_rank.inc`，同源物化输入上的内部重写辅助归私有 `physical_rewrite.inc`，原生状态 Window 的能力/类型证明归 `fragment.cpp`；均在现有 bridge 中，不改变 DuckDB 内核或模块依赖，见[全局窗口合同](../work-items/native-global-window.md)。

`native_planning/row_domains.hpp` 是桥接模块的私有行域构造，保留零列行袋的内部载体；一次闭合求值标记由 PP 校验和 RDD 展开，不新增 Worker 协议或模块依赖，见[行域合同](../design/physical-plan.md#零列空输入与一次求值的行域)。
普通 PG/CLI 编译由 cspark_entry 统一走 owned Query→原生 LogicalPlan→分布式 PhysicalPlan→RDD→Stage/Task；原生 bridge 不直接决定 Stage 或调用 master。物理节点模板包含同目录的 `physical_*.inc` 私有实现片段，编入同一个 `cspark_duckdb_planning`。物理计划合同与实现边界见[分布式物理计划设计](../design/physical-plan.md)。`state.cpp`、`distribution.cpp` 和 codec 保留原生状态与分布合同检查，不构成另一条规划策略后备。
`task.cpp` 的 `restore_native_task_plan` 仅供规划桥接重建代理输入图，不解析物理来源。原生 payload 的固定 I/O 类型和图归同一桥接库；`state.cpp` 只适配输入输出批次及文件级原生类型签名，不注册计算函数。Task 内私有输入的文件读取源由 `task.cpp` 组装，`worker/fragment_execution.cpp` 在消费 DuckDB 输出后引用标量列或调用无损编码，并向既有 Parquet Writer 传入不透明 footer 元数据；executor/Writer 继续核验公开 wire Schema，不解析状态签名，不增加模块依赖。

格式 5 / Task v11 显式保留状态 codec；不放宽 RowLocal/Single，也不增加调度状态权威。
新普通构建只接受当前 owned scoped Query；v9 以前的旧模板编译分支已退出。query.cpp 保留 scoped Query→DuckDB 查询节点、来源布局和来源签名核对，unsupported 形状在新物理工厂明确拒绝。

`plan/native_analysis.hpp` 与 `src/plan/native_analysis.cpp` 归 `cspark_query_plan`，
拥有 metadata-only request/result、Query18/Composition10 purpose 校验及独立 codec；
opaque kernel type 和可选 public DataType 都是值，不链接 DuckDB 或角色实现。
`native_planning/analysis.hpp` / `analysis.cpp` 归 `cspark_duckdb_planning`，
复用内部 `query_internal.hpp` 的来源绑定与 QueryNode builder，只调用原生 Planner 取得类型；
实例内观察器在绑定后移除，不形成 Stage、Worker 调用或执行状态。
`master/query/query_service.cpp` 的 `describe_native` 仅分派到单独注入的 Describe resolver；
CLI 组合层授权/固定来源后调用桥接库，未把 DuckDB 依赖引入 PG/frontend。
`pg_adapter.cpp` 拥有分析模板与结果 C ABI handle，`pg_gateway.cpp` 只做有界异步 RPC。
`pg/resident.c::cspark_pg_describe_native` 在 PG 侧持有请求/异步 RPC/结果生命周期，
`plan_adapter.c::native_prepare_scope` 在含 VALUES、Query19 关系特征或 Query20 SubLinks 的 scope 树中消费结果，自底向上装配 PG
OID/typmod/coercion、派生 Var 与缓存结果签名；不在 frontend 复制通用类型推导。
Query18 分析与生产共用 builder 的 Binder 定型规则，内部 LogicalExpressionGet 跨 Worker
能力用格式14/Task21 隔离，原有调度/输出权威不变。
详细合同见[原生分析协议](protocols/frontend-master.md#共享原生类型分析-v1)和[VALUES 交接](protocols/frontend-master.md#原生-values-与-pg-类型交接)。
Query19/Composition11 的 DISTINCT ON 键及版本校验归 plan，CROSS/comma 和 USING/NATURAL/alias
适配归 frontend；桥接库构造既有 DistinctModifier/JoinRef，Worker 不新增算子/协议。
完整域与普通 HashDistinct 资格保持分离，见[关系语法协议](protocols/frontend-master.md#原生关系语法与-distinct-on)。
Query20/Composition12 的词法 parent、子查询槽和私有外引用值由 plan 编解码/校验，
PG 导出及完整 root/current-scope 观察装配由 frontend 拥有；桥接库构造 SubqueryExpression，
统一交 DuckDB Binder 去关联。实际特殊子查询闭合图由桥接切分器整体降低，格式15/Task22
及 Worker 重验不引入新的 Apply 或相关域执行权威，普通已去关联图保留既有资格。
详见[SubLinks 协议](protocols/frontend-master.md#原生-sublinks-与词法作用域)。
`plan/native_subquery.hpp` 提供无 DuckDB 依赖的直接量化形态判别，owned 校验和桥接 builder 共用；
PG adapter 保留相同单列/单比较/RHS 参数位置门槛，直接形态的构造路线不变。
复杂 owner test 的分阶段 Parsed QueryNode 与隐列由桥接 `query.cpp` 拥有，
只捕获 Column/精确 group/原生 aggregate/GROUPING 并分离 HAVING、window、最终消费；
构造期 RAII 词法 resolver 处理 RHS 外引用，不给 plan/PG 增加另一套运行图或状态权威。
透明分析观察器不改变业务形态，仍由分析实例记录与去除，不形成运行时算子。
Query21/Composition13 的 cell-native VALUES 定型仍由同一桥接 builder 拥有，PG 的
`native_binder_values` 按完整 DAG 中任意 VALUES 选择交接语义（含普通 VALUES/mini-analysis）；
全 NULL 的显式 typed 值归既有 PG 值导出，列共同类型归 Binder。VALUES 列 probe 仅进入独立 analysis 请求，
不增加生产输出或在 frontend 引入通用 common-type 推导，Task22 与运行状态归属不变。
这些实现仍由桥接库拥有，不增加 frontend/基础库到 DuckDB 的反向依赖。
见[聚合记录](../work-items/pg-native-aggregate-gather.md)、
[分组 Hash 记录](../work-items/pg-native-grouped-hash.md)及
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)。
PG 首片范围和证据见[接入记录](../work-items/pg-native-query.md)。

| 模块 | 构建库 | 边界 |
|---|---|---|
| `common/` | `cspark_common` | 接入/协议/持久类型、Schema、表达式；公共取消异常位于 `common/cancellation.hpp`，有界文本字段读取见 `common/wire_text.hpp` |
| `protocol/` | `cspark_query_protocol` | 类型化局部计划、结果 descriptor/批次、QueryStatus/ReadContext 值编码；无角色运行状态或存储依赖 |
| `protocol/` | `cspark_protocol` | Task/Result 与远程任务编码；复用查询协议库 |
| `plan/` | `cspark_query_plan` | NativeQuery、SourceBinding、查询编解码及语义校验；不依赖执行计划、任务协议或角色实现 |
| `duckdb/` | `cspark_duckdb_types` | 固定 DuckDB 类型值与稳定类型编码的唯一无损转换；仅依赖 common 和现有 DuckDB。旧表达式推导实现已从生产库移除，fixture 构造归测试专用库；不持有角色运行状态 |
| `optimizer/` | `cspark_physical_optimizer` | 分布式 PP 广播、Hash 分区利用、WindowGroupLimit 及已有 Exchange 代表选择；只依赖 plan，不链接 master、Worker、native_planning 或执行器；必要准备和复用合同校验不依赖优化库 |
| `plan/` | `cspark_plan` | Dataset 数据图、RDD 分区图、ExecutionPlan、Stage/Exchange/端口校验与编解码；`physical_*` 为生产链使用的 owned 物理节点/图合同，见[设计](../design/physical-plan.md)；保存 DuckDB LogicalType 值，不持有连接/算子对象、物理工作生成策略或物化状态 |
| `transport/` | `cspark_transport` | Endpoint、gRPC unary/文件流、共享 channel 缓存、独立有界控制/文件工作池及文件对象登记/传输；不执行任务。连接生命周期见[传输契约](protocols/transport.md) |
| `common/fingerprint.hpp`、`storage/fingerprint.cpp` | `cspark_fingerprint` | 稳定文件/区间和有序字节流 SHA256；transport 与 storage 共用，前端构建可用，不依赖存储访问或执行引擎 |
| `storage/` | `cspark_storage_base` | URI 校验、文件指纹、不可变发布、S3 写入和 WebHDFS 访问；不链接 DuckDB |
| `storage/` | `cspark_storage` | DuckDB 扫描会话（本地/S3/HDFS 配置、地址、取消及生命周期）、HDFS bridge、原生 FileSystem、固定 HDFS 扩展字节写适配、私有 `HdfsReadBackend`（WebHDFS/可选 libhdfspp）与状态校验；依赖存储基础与执行器，SDK 只作 PRIVATE 依赖 |
| `executor/` | `cspark_executor` | 通过 storage_base 复用有序字节流 SHA256（无 DuckDB 反向依赖）；DuckDBInstance（含在线资源 SET）、DuckDBExecutor、连接取消、Worker 原生局部计划入口及 master 结果流适配器；PG 不链接此模块 |
| `table/` | `cspark_table` | 现有 TableFormat、固定快照扫描、FileIO 适配及受限 Iceberg 编解码；内部细分留待后续讨论 |

表达式只保留 owned 描述及 DuckDB 绑定/构图入口；自动广播选择统一归 `optimizer/broadcast.cpp::select_broadcast_join`；当前合同见[优化器参考](optimizer-framework.md#初始自动广播的选择合同)。

`plan/physical_optimization.hpp` 维护 Hash 复用选择与已证明窗口候选的值合同。`optimizer/hash_partitioning.cpp` 和 `optimizer/window_group_limit.cpp` 拥有选择规则；`plan/physical_optimization.cpp` 的身份/候选来源校验、master 准备中的真实属性推导及桥接中的窗口语义证明仍独立。Hash 选择只控制额外 Exchange 的省略，不清空算子属性；Inner Broadcast 探测侧证明范围见[PP 属性合同](../design/physical-plan.md#pp-职责与-spark-对照审视)。生产入口显式传 Hash 记录及窗口选择器，native_planning 不链接优化库，未注入时采用保守方案。

`native_planning/physical.hpp` / `physical.cpp` 在既有 `cspark_duckdb_planning` 中定义独占会话、原生区域、字段绑定以及已准入算子族的 Draft 构建与编码入口；生产编译已接通 PhysicalPlan→RDD→Stage/Task。公共模型与纯属性合同归 `cspark_plan`；`master/planning/physical.cpp` 在 `cspark_master_planning` 中统一满足输入要求并产生 Prepared；通过后端类型库使用 DuckDB 类型值，不调用执行器。frontend 使用的 query_plan/query_protocol 继续无 DuckDB 依赖，具体编码边界见[类型设计](../design/types.md)。源码边界、当前实现与验证限制见[物理计划设计](../design/physical-plan.md)。

PP 的 `NativeEvaluationDependency` 只表达须保持同一原生求值区域的生产者/消费者路径；由 native_planning 生成，plan 的 clone/替换与 master 的 Exchange 准备保留，master 的 region 选择在编码/派发前校验。入口只对专用可选证明拒绝重建保守候选；该证明不引入 DuckDB→master 依赖、Worker 字段或新的运行状态权威。合同见[闭合子查询](../design/physical-plan.md#闭合子查询的外层分区域执行)。

`plan/rdd.hpp` 定义 `physical::PhysicalRDDGraph` / `PartitionedPhysicalPlan` 和物理端口读取描述。`master/planning/physical_rdd.cpp` 把 Prepared 的已选节点具体化为分区及窄宽依赖；`plan/physical_rdd.cpp` 校验固定源出现次数、范围覆盖、物理来源与分区域。ExecutionPlan/Stage/Task 用于派发和固定任务夹具，合同见[物理计划设计](../design/physical-plan.md)。

`plan/physical_lowering.hpp` 保存 owned 编码请求/返回及物理输出到任务坐标映射。master 私有 `physical_compilation.hpp` 定义计算/分区记录与 ExecutionRegionPlan；`physical_stages.cpp` 具体化已选计算及 Exchange 输出布局，`physical_fragment.cpp` 构造原生请求并校验返回合同，`physical_regions.cpp` 先选 Region、再编译模板并展开最终 Stage/Task。编译记录不进入调度或 wire，最终图由 typed_execution 完整校验。Union 的 BranchProjection/Concatenate 保留独立分支 Schema、出现次数和 read-group。`native_planning/physical.cpp::encode_native_region` 仍负责复制/重绑/编码，不调用 master；Range、聚合状态阶段与闭合域构建分别由 `physical_range.cpp`、`physical_aggregate.cpp`、`physical_closed.cpp` 通过私有受限能力接口实现；共享 CTE 的单一生产者/读取 occurrence 归 `physical_shared.cpp` 的不可复制组件，WindowGroupLimit 的只读选择及未冻结 Region 编辑归 `physical_window.cpp`。Session 保留身份与冻结 Region 的唯一所有权；公共类型、角色依赖、Worker 协议与运行权威不变。合同与源码依据归[物理计划设计](../design/physical-plan.md#执行编译的内部边界)。

共享类型与校验不承担服务决策。物化输出的选择、generation 和失效状态属于 master/query；任务执行函数声明归 Worker。


## 构建依赖与组装

箭头表示“依赖”，下列为主要直接依赖，具体以 `CMakeLists.txt` 为准：

```text
cspark_pg → frontend_runtime → query_plan / query_protocol / transport / common
plan ──────────────────→ protocol → common / storage_base / transport
duckdb_planning ────────→ plan / pinned DuckDB
master_planning ───────→ plan
worker_client ─────────→ protocol / transport
master ────────────────→ master_planning / worker_client / executor
worker ────────────────→ worker_client / storage → storage_base / executor
catalog ───────────────→ common / storage_base / transport / SQLite
table ─────────────────→ catalog / plan / storage
transaction ───────────→ table
entry ─────────────────→ frontend / master / transaction
cspark 可执行程序 ──────→ entry / worker
```

CMake 检查传递依赖：engine-free 公共/查询协议库不依赖角色或 DuckDB；后端 cspark_plan 经 cspark_duckdb_types 复用类型值；frontend 及 PG 模块不依赖 master/worker/Catalog 实现或 DuckDB；master 不链接 Worker 服务；Catalog 不依赖执行、规划、master 或 worker；事务库不反向依赖 master。`scripts/check_module_boundaries.py` 检查源码及公共头的 include 方向，以及每个实现文件恰有一个构建归属，并作为 `module_boundaries` 加入 CTest。

`PUBLIC` 只传播公共头实际需要的编译依赖，角色实现或编码适配所需依赖使用 `PRIVATE`。主要接口边界如下；静态库的私有依赖仍通过 CMake 的 link-only 机制参与最终链接，不表示删除运行依赖。

| 构建库 | 公开编译依赖 | 私有实现依赖 |
|---|---|---|
| `cspark_query_protocol` | common | transport |
| `cspark_query_plan` | query_protocol | transport、生成的 gRPC/Protobuf 编码 |
| `cspark_frontend_runtime` | 公共 C ABI 不要求角色库 | cluster_client |
| `cspark_entry` | master_planning、duckdb_planning | master、worker、transaction、metadata_client、physical_optimizer |
| `cspark_master` | master_planning | result、worker_client、executor、storage_base |
| `cspark_worker` | worker_client、executor | result、storage、duckdb_planning、cluster_client |

公共头确实暴露的原生 DuckDB 类型和 gRPC 模板仍保留相应依赖；不以隐藏依赖为由改变接口。共享 `include/` 根目录仅提供 `cspark/...` 路径，不充当子模块访问权限；源码 include 规则继续检查归属。CMake 分别检查实际链接闭包和公开编译依赖闭包，公开检查跳过静态库的 `$<LINK_ONLY:...>`，实际链接检查仍遍历私有依赖，不能靠改成 `PRIVATE` 绕过角色隔离。

生产 PG 模块与 cspark_frontend_runtime 负责前端接入。native_entry_options 传递物理构建选项，入口调用统一物理链的 compile_native_query；transaction/internal.hpp 维护现行内部表提交；transaction/file_publication.hpp 维护共享发布、确认核对及 Catalog 请求级 S3 回收。旧 Iceberg 日志恢复实现、append.hpp 和手写编码 API 已退役；原生 Iceberg TM 保持独立边界。

## iceberg-cpp 独立构建

`services/catalog/CMakeLists.txt` 分别拥有 `src/catalog/iceberg/sqlite_store.cpp`、`src/catalog/catalog_manager.cpp`、内部/外部目录提供者和 `src/transaction/iceberg/service.cpp`，构建 C++23 的 `cspark_iceberg_store`、`cspark_iceberg_service` 与常驻 `cspark-metadata`。Catalog 管理名称/身份、Namespace 属性和原子管理回执；TM 服务拥有读写生命周期并直接调用 iceberg-cpp。C03 的表列举/存在性与无扫描描述复用同一服务，描述不创建读 pin；管理和读取/提交接口分别保持边界。`catalog/metadata_client.hpp` 是 C++17 RPC 接口，`cli/metadata_execution.cpp` 组合 frontend、master 和客户端；master/Worker 不链接 Catalog/TM 实现。

`transaction/iceberg/service.cpp` 还拥有内表维护任务的后台执行和原生 GC 规划适配；SQLite store 拥有任务、候选代次、版本失效与删除围栏。固定依赖的无删除规划接缝由 `services/catalog/iceberg_gc_patch.py` 纳入来源及包身份校验，不增加执行引擎依赖。

`cli/metadata_read_scope.hpp/.cpp` 属于 cspark_entry，拥有读取身份日志及 TM 收尾适配。Master 只持有通用 `ExecutionLifecycle` 附件并由 Registry 提供精确 Worker/query 的关闭观察，不包含元信息事务身份或链接 TM。`PreparedClusterWrite` 保留完整 `CompiledQuery`，附件不参与计划或 Task 编码。

主构建和独立构建共用的 common Schema、元信息客户端、文件指纹/不可变发布及 transport 源码分别在两套工具链编译，库对象不跨 C++ 标准库边界。源码归属检查只对这些明确列出的基础源码允许两个工具链构建，其他实现仍要求唯一构建归属。实际能力和验证限制见 [iceberg-cpp 接入](../guides/tables/iceberg.md)。

## master 基础接口

- `master/resources.hpp`：现有 `SchedulingWorker` 与 `SchedulingHooks` 的唯一值定义；注册表提供发现、预留、释放、注册有效性、围栏验收与查询结束回调。调用方须保证注册表生命周期覆盖这些回调的使用。
- `master/dispatch_budget.hpp`：调度子系统的本地准备/发送条目及字节额度，不拥有 Registry 资源或 Attempt 状态。
- `master/scheduling.hpp`：统一已有本地 Task/Attempt 报告及网络 `RemoteAttempt` 定义；提供 `validate_task_set` 与 `reserve_worker`，网络调度器直接使用。候选节点占用属于查询局部视图，全局预留仍由注册表原子裁决。返回节点索引时已取得预留；调用者继续负责原有释放及未知结果核对。
- `master/planning.hpp` 与公共 `plan/{plan,dataset}.hpp`：保留当前计划生成接口和值定义，工作定义不引入 Worker 运行状态。来源适配经 `table/parquet.hpp` 读取 Parquet footer 的逐文件/行组元数据（`table/table.hpp` 保留兼容包含），统计值与合并归 `common/statistics.hpp` / `src/common/statistics.cpp`，公共 `plan/logical.hpp` 只承载计划及固定来源组合值；master 规划使用原生类型值，不直接调用 DuckDB 执行器。
- Parquet 源范围值由公共 `protocol/task.hpp` 承载，`plan/plan.hpp` 引用；规划生成与恢复核对属于 master，固定 DuckDB 的范围关系绑定属于 Worker。范围保存计划 v5/Task v3，节点 inventory 与 Registry 准入要求 task_protocol 5，避免旧节点忽略范围。
- 小分区合并候选生成位于 master/planning，消费 master 的完整 Materialization 值并输出计划/输入映射及 generation/Attempt 来源；不进行输出选择或绕过查询协调激活计划。
- 消费合并由 Coordinator 的 DAG 准备回调激活，AdaptivePlanState 在内存安装修订；原 execution.plan 仅作诊断保留。Tracker/lifecycle 仅在整条修改链无尝试/输出时接纳新任务集合。当前规划器复用冻结物理规格及原生区域，提供兼容输入组 coalesce、动态广播、热点分区配对及消费者引用展开；旧 Join inspector、旧 scope9/格式18等兼容路线仍删除并拒绝输入；普通 SQL 当前接入范围以[物理读取修订](../design/physical-plan.md#单输入-shuffle-coalesce-的物理读取修订)为准，内存保存有界决策链。新固定图不因 Join 后聚合额外切 Stage；任务专属片段未建立改写证明时保持原图，历史独立物化布局的 AQE 契约保留，具体适用条件见规划校验和[当前进展](../development/README.md)。
- 双侧 Join 规划同属 master/planning，Coordinator 按局部 Join 子树输入端口取得左右 Materialization；内存决策分别核对两侧 generation/Attempt，不从旧回执重放查询。
- 所有 Exchange 保留独立输入摘要；Remote9 的 BroadcastObject 由 Coordinator 从 OutputTracker 固定快照派生，protocol 拥有对象/版本及完整端口校验，恢复仍核对原计划读取种类与选中回执。worker/shuffle_io 的 BroadcastInputCache 拥有对象加载、内存/磁盘驻留、消费租约及 unpersist/destroy；shuffle_inputs 只提供共享字节预算与 Task 私有路由。WorkerServer/client 提供 incarnation 围栏下的对象生命周期 RPC，沿既有查询/注册围栏最终回收；通用 transport 不解释广播或输出权威。合同见[通用 Broadcast](../design/distributed-execution.md#通用-broadcast-对象共享与生命周期)。
- `master/{query_service,coordinator}.hpp`：保留查询接纳、执行、取消及结果接口；`materialization.hpp` 保留已选择输出的有效性与引用状态。

- `master/dag_scheduler.hpp` / `query/dag_scheduler.cpp`：固定执行图的正常与 FetchFailed 路径，按 Spark DAGScheduler 的 submitStage / submitWaitingChildStages / handleTaskCompletion 分工提交就绪 Stage、处理输入丢失并推进必要依赖。完成/失败事件按 TaskSet 身份及内存 Stage 轮次校验；旧事件不能完成新轮次。StagePlanner 继续拥有固定计划。DAGScheduler 根据 StageOutputTracker 的缺失集合生成任务子集，在唯一 Stage 记录中分配轮次并校验完成/失败/失效及 AQE 替换；Coordinator 回调提供单任务请求适配和输出失效交接，不再判断 Stage 完成。
- `master/task_scheduler.hpp` / `scheduling/task_scheduler.cpp`：常驻 QueryService 拥有一个 `TaskSchedulerImpl`，控制线程统一推进所有查询上下文中的活跃 TaskSetManager。`TaskSchedulerQuery` 隔离查询身份、Attempt 编号预算、历史和事件邮箱；生产 `wait_events` 阻塞消费事件，取消/失败/停服主动唤醒；`poll` 为无等待观察并提示一次宿主推进，不派发任务。TaskSet 接纳即登记 pending 摘要；控制线程先处理完成/失败，再按查询优先级及 Stage ID 分配共享 offers，ClusterRegistry 原子预留。Query ID 与完整 Attempt 身份分别索引查询、当前任务和历史。测试 fixture 通过同一上下文的 `submit_tasks/poll` 事件接口验证边界；生产 Coordinator 仍通过 `DAGScheduler::run` 驱动首次执行及输出丢失后的修复。调用方直接使用 `TaskSchedulerQuery`。查询从空 Attempt 历史初始化，不接收落盘任务目录，不提供历史注入或重启恢复模式；生产 Backend 仅接受 Registry 成员视图，允许等待注册成员加入。
- `master/task_set_manager.hpp` / `scheduling/task_set_manager.cpp`：TaskSetManager 独立持有一个 Stage 轮次内的任务、运行 Attempt、截止时间和已选结果；advance 处理任务状态与基础设施重试，FetchFailed 后成为退役 TaskSet。只取消/核对本任务集在途工作，迟到成功不能进入输出验收；无法确认终止时保留全局预留。
- `master/scheduler_backend.hpp` / `scheduling/scheduler_backend.cpp`：SchedulerBackend 隔离成员刷新、容量视图、submit/status/cancel；NetworkSchedulerBackend 接现有 Worker RPC。托管且具备能力的 Worker 主动上报状态，TaskScheduler 按 Attempt/注册关系收取，终态后经既有 Backend 取一次元信息；旧能力及静态入口保留状态读取。通知不选择输出，也不拥有资源账本。查询关闭通过 TaskScheduler 的查询级委托调用 Backend::close_query；true/false/异常分别表示已关闭/draining/未知。Coordinator 保留重试和 Registry 核对，不再直接发送 close_query RPC。
- 托管TaskSet保留main的事件邮箱、去重runnable队列和截止索引，Query每轮256步、状态推进单TaskSet64步轮转；接纳阶段依TaskSet FIFO消费剩余预算。结果回调统一为必填的 `read_result` 与 `confirm_result`，测试复用同一接口。独立准备/结果读取各最多2项，有状态准备/确认仍串行；发送future最多2项、准备至发送确认管线最多4项，缺少工作额度不提前预留远端槽位。
- `master/scheduling_signal.hpp`：Master内部共享的代次唤醒、订阅令牌与解锁通知，只承载唤醒提示，不持有任务、成员或容量权威。Registry与Coordinator在原锁释放后通知调度，查询状态仍由原控制线程推进。
- `master/dispatch_fence.hpp`：Coordinator在原终态锁下登记本地派发许可，锁外发送；取消关闭入口再排空全部许可，不能据本地额度释放未知远端资源。
- `master/async_work.hpp`：master 内部有界工作池，不依赖 Worker 实现。通信池和结果池分别处理准备/派发/状态/取消与结果验收/诊断，回复经 future 交回控制线程。NetworkSchedulerBackend 的异步传输闭包捕获完整启动实例，不在后台读取可变节点列表。
- QueryService 的 dispatcher 接纳有界查询调用上下文，负责规划、DAG 事件消费及最终交付；不再由固定两个线程同步承担所有查询的任务推进。取消等待不持有查询登记锁；内部 publication 接纳前等待在途取消裁决。Coordinator detach 后才关闭远端查询和销毁输出，构造失败及销毁也停止回调。
- `NetworkSchedulingCallbacks`：同步交接取消检查、与取消串行化的提交、写入目标准备、输出验收准备、状态事件与诊断。PreparedTaskResult 的摘要和选中回调继续在注册围栏内配合原检查点格式使用。
- `master/stage_outputs.hpp` / `query/stage_outputs.cpp` 只保留轮次交接暂存及诊断适配，有效分区/位置/物化/统计统一委托 OutputTracker；StageOutputTracker 核对 FetchFailed 的精确生产者身份，DAGScheduler 决定失效和必要重算。
- 有效分区记录保留可用输出，新的 Stage Attempt 只提交缺失工作。生产者已经在修复时去重，迟报旧输入不能失效替换结果；修复中又丢失其他分区时，当前子集完成后继续提交剩余缺失分区。最终结果丢失也复用同一 DAG 事件泵。
- `TaskFailureReason` 区分 TaskError、ExecutorLost、FetchFailed、Cancelled、InvalidResult。现有 Worker failed 仍是永久 SQL/输入错误，ExecutorLost 可重试，FetchFailed 交 DAG，取消和结果契约错误终止。任务失败计数与原有 query/stage/task 总 Attempt 上限分开；保留总上限，不宣称已完整移植 Spark ExceptionFailure 类型体系。

调度状态转移与线协议、检查点及 AQE 物理修订分层。任务集校验允许依赖恢复提交 Stage 新轮次的缺失任务子集，禁止一次提交混合查询、Stage 或同一物理 Task 的多个 Attempt。调度器按提交顺序返回所选清单，协调器按完整 Attempt 身份读取已验收的 Worker 输出或表交接。查询终止后，Worker close 与全局资源核对继续由协调器组织。master 级 `FifoTaskQueue` 只维护 Query 接纳优先级、TaskSet pending 摘要及派发诊断，不保存每个 Task 的候选 Worker，也不单独裁决跨查询顺序。TaskSchedulerImpl 统一按查询优先级、Stage ID 提供资源，TaskSetManager 的 pending 下标集合选择任务。没有就绪工作或无可用资源的 TaskSet 不占用容量，取消/退役清除其摘要；未知执行的资源仍由注册表和 Worker close 核对。

DAGScheduler 的单一 Stage 记录按固定计划验证依赖与任务子集，分配并校验执行轮次及运行状态。轮次只在当前查询内分配，master 退出后查询失败并重新提交。调度器历史关联 `stage_round`；Task/Attempt 线协议仍沿用现有身份和单调 Attempt 编号，没有新增 AQE 计划版本或 Worker 端 Stage 执行协议；RemoteTask 的可选 log_context 仅把已有 round 和请求/session 作为诊断旁路交给 Worker，不进入规范文本或运行裁决。

共享调度诊断见 `cluster-diagnostics`、服务目录 `scheduling.log` 和查询目录 `events.log`；运行事件共用 `common/log_record.hpp` 的 JSON Lines 编码及 `common/log_context.hpp` 的纯值身份；`protocol/log_context.hpp` 只从已有 TaskIdentity 构造诊断值，范围及兼容读取见 [运行事件日志格式](../design/master.md#运行事件日志格式)；终态查询可显式 `cluster-release`。旧 Join AQE inspector、广播/skew 辅助修订器及其专属测试保持移除；当前物理规则由保留的物理规格及原生编码形成候选，coalesce 沿已有读取组实现。受限AQE范围见本页规划接口及能力入口；公平池、推测执行、自动扩缩容与master HA未实现。

## 当前保留的实现形态

- 常驻 PG frontend 与默认计划型 Coordinator 已接通；Coordinator 从 CLI 注入固定来源解析器，不重新编译自有计划。旧 SQL 回调仅显式兼容模式安装，历史私有 PG 仅 debug fixture。
- master Query 管理幂等计划提交、消费租约、类型化结果游标与清理；结果读取使用 master 独立 DuckDB 连接，frontend 仅消费有界批次。
- 正常阶段推进在 `master/query/dag_scheduler.cpp`，资源竞争在 `master/scheduling/task_scheduler.cpp`，TaskSet 内运行处理在 `task_set_manager.cpp`，RPC 在 `scheduler_backend.cpp`。依赖恢复决策在 DAGScheduler，StageOutputTracker 管理输出事实，Coordinator 衔接 Worker 元信息恢复核验及最终文件交付；没有新增独立服务进程。
- 中间输出由 Worker 直传，Coordinator 保存原 Worker、Manifest 和摘要；输出丢失交 DAG 重算，不创建 Master 中间镜像。普通 PG 结果走远端分区保留、按需完整分区暂存及 DuckDB 有界读取；普通合并 Parquet 导出入口保留。`NetworkServer` 提供通用文件服务，尚无独立 Shuffle 服务。
- 业务来源由 Worker 直接读取存储 URI；lowering 将本地元信息路径规范化为 file:/// URI。PlanInput 不持有 master 文件来源，Coordinator 不创建输入 depot；Worker 仅保留选中 Exchange 的下载/广播缓存。常驻入口保留显式 --shared-table 及 Catalog/表格式来源，元信息读取、结果返回和 Shuffle 各自保持原职责。
- Catalog 中已有 Prepared/Committed/Aborted 写入状态、文件回执和引用记录保留；现有事务和 Iceberg 逻辑保留，不据目录整理宣称完成目标 TM。
- TableFormat、Scan 和 FileIO 仍共处现有 `table/` 模块；执行器与存储适配的公共使用关系保留。

## PG 常驻入口与运行状态

`src/frontend/pg/resident.c` 管理 PG hook、FDW 映射、权限及能力门禁；`pg/plan_adapter.c` 在执行准备入口导出计划，`pg/runtime.c` 管理独立 Portal 引擎、结果及失败清理；本地 PG 对象/回调与 C++ 会话分开，缓存计划只含执行标记和可复制表结构描述，运行句柄归 Portal。`pg_adapter.cpp` 将类型化描述转为共享自有计划，`pg_gateway.cpp` 在线程内执行短 RPC 与消费续租，不调用 PG API。`pg_bridge.h` 是异常安全 C ABI。PG 模块以独立 CMake target 构建，边界检查包含 C 源与头。

master 的 `result_cursor.cpp` 持有最近批次重放与单个待发行；executor 的 `result_stream.cpp` 只适配 master 自有结果文件。共享协议描述数据，不持有这些角色状态。取批/关闭不持有 Query 全局锁；PG 错误/事务/子事务与上下文回调清理本地句柄，master 租约回收失联消费者。当前能力与真实验证见[常驻 frontend](../guides/deployment/frontend.md)。

Registry 的 `offers` 提供已扣除上报/预留并集占用的资源快照，`resource_domain` 仅作为一轮共享快照的身份，不被解引用。TaskScheduler 共享并递减 offers；Registry 的 `reserve` 再原子核对当前代次、状态和真实容量，不使用前序 Task 证明或 `can_reserve` 探测。`occupied_count` 由 inventory、预留、释放和 Query 关闭增量维护，不在每次容量检查重建集合。TaskSetManager 通过独立 `completed` 回执确认终止，及时清除旧活动占用；普通 `release` 保留未知终止语义。inventory 快照序号及短期终止屏蔽防止迟到活动复活，见[集群合同](protocols/cluster.md#task-status-updates)。成员替换与未知终止规则保持原契约。

P06 将公共构建拆为 `cspark_query_plan` / `cspark_query_protocol` 和执行侧 `cspark_plan` / `cspark_protocol`；固定来源引用在 `common/source_snapshot.hpp`。根构建和独立前端构建复用 `cmake/Frontend.cmake`，边界检查同时扫描该清单。详细职责及保留的 TableDefinition 兼容字段见[前端设计](../design/frontend.md)。

QueryService 的 `cancel_execution` 统一显式取消、消费过期和停服交接：仅 Coordinator 接受时保存 `cancel_accepted`；成功发布或失败后的取消返回 terminal。`expired` 仅表达消费终止，正常执行返回仍登记 succeeded，取消异常单独识别。清理未结束时可暂报 running，release 仍等待执行退出。设计见[终态交接](../design/master.md#432-queryservice-与-coordinator-的执行终态交接)，对应制品回归及未验证项见[交付记录](../work-items/query-terminal-handoff.md)。


## 元信息服务的目录与对象访问

独立 C++23 构建中，`cspark_catalog_management` 拥有 `src/catalog/catalog_manager.cpp`；类型化 RPC 方法在既有 Service 中委托来源无关 provider；`cspark_internal_catalog` 拥有 Iceberg 描述加载和对象提供者。公共接口 `catalog/provider.hpp` 不依赖 transaction；具体 Service 注入已有文件 IO 并委托管理/描述，事务处理继续保留。客户端和描述编码仍由 `cspark_metadata_client` / 独立 metadata_foundations 各自在对应工具链编译。兼容与数据处理见[元信息服务](metadata-service.md)。


外部目录由 `src/catalog/external_catalog.*` 的 CatalogRouter 管理挂接、路由及本地来源加载，属于独立服务的 cspark_internal_catalog 构建目标。Schema/表头不复制到挂接表；Iceberg 使用原生文件解码，Hudi 调用现有独立 Java bridge 的 metadata-only describe。公共 provider 接口不包含业务事务，外部执行请求在 dispatcher 围栏。测试专用 Java Iceberg oracle 与生产服务依赖分开，详见[外部目录](../guides/tables/external-catalog.md)。

`transaction/iceberg/validated_files.*` 属于独立服务，使用原生 Iceberg Avro 持久化可重建的 Seal 校验材料及精确身份绑定；依据 SqliteStore 已持久化终态清理材料，失败可在重放/重启重试，不拥有表头或事务状态。`transaction/iceberg/warehouse.*` 属于独立 `cspark_iceberg_service`，拥有受管 warehouse URI、持久配置围栏、HDFS 原子不覆盖发布、读取/回收摘要校验与本地暂存；不拥有另一份表头或编解码器。`storage/hdfs.cpp` 的无引擎 WebHDFS 字节客户端分别在 C++17 storage_base 和 C++23 metadata_foundations 编译，独立服务链接自己的对象及 libcurl，不链接主工程运行库。原生 Iceberg FileIO 继续通过 OwnedIO 预留/确认文件，自动删除仍关闭。边界及限制见[HDFS 内表](../guides/tables/iceberg.md#hdfs-内表-warehouse)。

## 内部表自有 transaction

`table/internal.hpp` / `src/table/internal.cpp` 拥有 `CSPARK_INTERNAL_TABLE 2` 快照、`CSPARK_INTERNAL_MANIFEST 1` 清单编解码、manifest 复用描述、校验展开与固定读取，数据格式目前只接受 Parquet。`transaction/internal.hpp` / `src/transaction/internal.cpp` 拥有选定 Attempt、不可变操作日志、文件发布、快照构造、提交协调与恢复。二者在主 C++17 构建中，不链接 iceberg-cpp；复用既有 CatalogClient/SQLite 的条件提交、持久回执、引用索引及回收围栏，未另建表头权威。

`cli/internal_execution.cpp` 保留旧自有格式管理；`cli/cluster.cpp` 按注册格式组合写入，`cli/metadata_execution.cpp` 拥有 Iceberg 选中输出的不可变本地交接记录、文件锁及原身份恢复调用，不构造 Iceberg 快照。`transaction/iceberg` 与独立 C++23 服务复用原生库执行标准内表事务。计算角色不依赖 transaction；两条格式路径不双写。职责见[元信息设计](../design/metadata.md#内部事务与-catalog)，旧格式见[兼容合同](../design/internal-transactions.md)。

## 常驻 PG 内部表写入

`plan/statement.*` 是查询侧公共逻辑 Statement（输入 NativeQuery 与单一可选 SourceBinding INSERT 目标），`protocol/write_result.*` 是提交结果编码；二者属于 frontend-only 构建闭包，不依赖 DuckDB 或角色实现。`pg/plan_adapter.c` 保存 SELECT 输入与目标权限，`runtime.c` 运行无行描述的写 Portal，`pg_gateway.cpp` 刷新输入/目标上下文、传入独立 operation ID、单次提交并等待事务回执。

master 的 ClusterWriteResolver 只返回执行计划和有效结果发布回调；CLI cluster 负责内部表注册、Writer sink 及 transaction 组合。master 在 Query 锁下裁决取消与 publication，在锁外执行发布，不链接 Catalog/TX 实现。`append_internal_table_sink` 由常驻 master 的入口组合层使用。PG core 补丁只允许非 RETURNING INSERT 走既有外部 Portal 策略，不引入 PG ModifyTable/业务 Executor。

T05 Catalog 在原持久化后端中维护不可变 URI 引用组及操作/快照关联，提供封存、原子提交与可达性围栏；不解析 manifest 或依赖 table/transaction 实现。内部 transaction 解析/验证 manifest 并登记成员，复用已登记旧组。平铺存储、seal、历史回填、提交与 GC 保留；旧平铺只读查询已退役，查询入口和拒绝契约见[Catalog 接口](catalog.md#两层引用索引t05)，角色依赖不变。

## Worker 直接输出交接

Task 的输入由 WorkerServer 准备文件或固定 URI，`TaskInputBinding` 按端口交给 Worker adapter，adapter 负责 DuckDB 本地扫描及原生计划绑定。`master/planning/output.cpp` 在已有末端任务中检查原生输出与目标契约，不增加 Stage；`fragment_execution.cpp` 拥有原生片段的 Writer、取消回调和收尾，保持原生输出资格校验，按端口与 Single/Hash 布局写出正常片段和表候选文件；所有测试使用同一生产 Worker，表输出沿 NativeFragment 的 table_output 合同执行；`task_execution.cpp` 统一拥有候选目录、完整 Manifest、取消和原子发布；`worker/duckdb_shuffle_writer.hpp` / `duckdb_shuffle_writer.cpp` 是 Task 输出与 DuckDB 批次的明确适配层；`executor/output_writer.hpp` / `output_writer.cpp` 通过 storage_base 的增量指纹 API 在最终字节写出时生成 SHA256；该单一头文件依赖受模块检查白名单约束，不开放 executor 到 storage 执行适配层的依赖。Writer 只接收 Schema、目标路径和可选 Hash 列，以 DuckDB 批次 Hash、公共行索引工具和 Parquet copy 回调完成写出与统计；可选受管分区缓冲留在该适配内，按实例预算 spill 和逐批排空，不依赖任务协议或角色实现。任务取消衔接计算连接、Writer 连接及存储扫描会话；HDFS Task、结果消费与表 FileIO/元数据复用 storage 的 HdfsReadSession，executor 仅提供实例内文件系统注册入口；旧显式 HTTP bridge 接口已退役；WebHDFS/libhdfspp 读取后端与独立结果写入继续保留。S3 查询结果通过固定 DuckDB/httpfs 文件接口原样上传已选 Parquet，storage 提供隔离发布头及完整性校验，ResultStore 保持发布、租约、取消和回收额度权威。文件完整验收、目录提交及远程发布继续由原任务路径负责。实现与验证见[直接输出切片](../work-items/worker-direct-output.md)。

## S03 查询级输出跟踪

`master/output_tracker.hpp` / `master/query/output_tracker.cpp` 属于 master/query。OutputTracker 持有每个逻辑任务唯一有效的选中结果、Worker 启动/注册身份、Worker 物理块位置、字节和内容摘要、变更 epoch；MaterializationState 成为其内部完整阶段统计派生视图。Coordinator 不再另外维护 completed 与 stage_outputs；只保留调度围栏回调到 DAG 事件之间的短期待收集队列。输入绑定、精确失效、最终输出及统计读取统一使用 Tracker。Tracker 不探测存储、不选 Attempt、不决定依赖补算；调度、DAG 和验证过的持久检查点继续承担原职责。表发布类型供既有接口复用，不因此取得表提交权。见 [S03 记录](../work-items/S03-output-tracker.md)。

## 批次行分区工具

`common/partition_rows.hpp` / `src/common/partition_rows.cpp` 属于 `cspark_common`，只接收 plain C++ Hash/桶号与行数，返回借用的桶内行索引。executor 编码适配消费它，不引入 Worker、计划或 DuckDB 类型依赖；`partition_rows` 测试仅链接公共基础库。它与 master 的 RDD Partition/Split 分层，完整语义、固定上游依据及未迁移范围见[分区边界](../design/distributed-execution.md#shuffle-partition-boundaries)。

## S04 Shuffle 文件实现交接

`master/shuffle_manager.hpp` / `master/query/shuffle_manager.cpp` 持有查询级 Exchange 布局登记和 Active/Retiring/Released 状态；BlockResolver 通过 OutputTracker 解析生产任务、端口和桶，也提供生产者/桶集合的完整块范围接口。布局登记不复制有效输出权威，不改调度选择或 DAG 恢复。Coordinator 在关闭文件服务并等待在途读取退出后释放登记和运行输出元数据；远程 Worker 仍遵循原 close_query 确认及未知占用规则。

`worker/shuffle_io.hpp` / `worker/shuffle_io.cpp` 承接现有文件 Reader 与原生任务输出 Writer。Reader 使用通用 RpcClient 下载并报告带输入索引的 FetchFailure；历史 Remote 描述可保留回退字段，正常中间输出不创建 master 镜像；URI 与空输入仍走原绑定。`shuffle_io` 不再包含编码 Writer；`worker/duckdb_shuffle_writer` 持有单端口布局与候选文件，复用 executor 的 ParquetOutputWriter；Task 仍负责所有端口完整验收和目录发布，WorkerServer 仍负责远程对象发布。接口未冻结第三方插件 ABI，也没有引入独立 Shuffle 服务。见 [S04 实现记录](../work-items/S04-shuffle-handoff.md)；对应切片的未验证范围保留在该交付记录中。

`worker/shuffle_io` 的 `materialize_shuffle_outputs` 在 Task 本地验收后、远程对象发布前，默认保留直接写出的桶文件；Worker 启动时显式选择 Consolidated 才将多桶 Hash/Range 端口的完整 Parquet payload 顺序合并为每端口一个容器。Worker Entry 持有按 manifest 下标排列的文件/offset/bytes 索引，Master 的选中块身份与 wire 不变；通用 transport 只提供不可变文件区间的 artifact 登记，不解释 Shuffle。Worker 摘要与结果保留读取同一索引，结果租约固定容器 inode 并按整个容器保守计费；查询关闭沿原发送/元数据读者排空后回收。详细布局、流式预留及限制见[Shuffle 设计](../design/distributed-execution.md#shuffle-materialization)。

后续 Reader 的批次并发和 Worker 级读取/暂存许可属于同一 worker/shuffle_io；WorkerServer 组织输入索引、计量及任务退出后的私有输入清理；普通 Shuffle 与广播由 worker/shuffle_io 统一核对并借用本地 artifact，广播缓存仍拥有完整对象介质和退役生命周期。通用 RpcClient 只增加分块取消回调，不依赖 Worker 状态。当前并发交接及未验证边界见[主链路推进](../work-items/distributed-batch-execution.md)。

### Worker 失联与输出失效

NetworkSchedulerBackend 区分调度隔离与确认的输出所有者失效：Registry valid 围栏识别注册过期/替换，direct endpoint 通过独立周期健康探测识别实例更换或连续不可达。TaskSchedulerQuery 在全局宿主推进时按 endpoint/incarnation/registration 去重失效通知，在推进任务集前撤销未完成 TaskSet 中该节点已选中的非持久分区，继续保留未知终止的资源占用语义。DAGScheduler 将通知交给 Coordinator，后者批量撤销 Tracker 和待交接的完整 Attempt、写持久失效记录；DAG 从未完成结果向上寻找缺失依赖，完成下游不因上游文件丢失而失效。新选中输出统一保留 Worker 位置及摘要；历史远端表副本仅按原回执执行协调或释放。该切片仅编译/静态检查，未运行测试，见[实现记录](../work-items/worker-output-loss.md)。

DAGScheduler 统一持有父依赖、合法任务集合、轮次和运行状态。StageOutputTracker 是 OutputTracker/ShuffleManager 的窄交接外观，`register_selected` 只登记当前内存选中输出；不提供 checkpoint 恢复入口，也不再保存 available/completed 等第二份有效结果账本；pending 只覆盖围栏回调至 DAG 事件之间。Worker 摘要、进程信息及资源管理分别使用类型化 Worker.OutputMetadata、Transport.ProcessInfo 和 Worker.Resources/ConfigureResources，不再分配通用命令号。DAG 的父依赖和合法任务子集检查在分配新轮次时执行；已经验收的下游输出不会因为上游后续失联而被否定。

## Dataset/RDD 与原生规划

物理节点目录仅维护 kind、名称及输入元数。实际构造、校验、展开和编码继续由各自节点实现裁决，不以静态列表代替能力检查或运行证据。

`plan/rdd.hpp` 定义 PhysicalRDDGraph、固定来源切片、逐端口读取及依赖域；DatasetId 是物理输出身份。PG 导出 NativeQuery，经 DuckDB LP、PhysicalPlan，由 master 展开 PhysicalRDD/Stage/Task；SourceBinding 承载来源元数据。

原生片段经固定输入重绑定后交 DuckDB 执行；`task_execution.cpp` 负责完整输出和原子发布。`PlanInputPort::read_group`保留，Task 派发继续通过 `plan_task_spec`，不另建执行协议或恢复权威。

生产固定范围 provider 归 `physical_rdd.cpp`；运行中 AQE 变换归 `master/planning/dataset.cpp`，ExecutionPlan 校验归 `plan/typed_execution.cpp`。见[物理计划设计](../design/physical-plan.md)。
已有 Exchange 的代表选择与强制校验归属见[公共基础](#公共基础)，任务展开沿选中引用裁剪重复独占分支。

table 层的显式 Parquet 列统计采集复用现有 DuckDB 依赖，不取得成本或 AQE 决策权。契约见[来源统计](../design/data-description.md#来源统计与中间关系估计)。

`master/compiled_query.hpp` 保存非 wire 的查询编译附件；`master/planning/physical_adaptive.cpp` 使用冻结物理节点、既有编码/组合回调和当前物化生成候选，不保存输出选择。

`master/adaptive_options.hpp` 仅维护规则提交策略，NetworkOptions 携带它；`master/planning/dataset.cpp::select_adaptive_plan` 组合原有纯 AQE 候选。Coordinator 继续拥有触发和持久激活交接，不在配置层、统计层或 Worker 新建计划/输出权威。当前 Join 策略由原生规划器选择，来源统计层不决策。见[优化器边界](../design/data-description.md#optimizer-rbo-cbo-aqe)。

当前 NativeQuery 的 Join 策略入口见 `master/planning.hpp` 与 `native_planning/query.hpp`。

`master/adaptive_diagnostics.hpp`定义有界Query-local候选/生命周期观察类型；planning纯选择器只填写候选结果，Coordinator在内存候选核验及安装位置记录结果，AdaptivePlanState持有codec校验后的独立快照；AQE telemetry 与控制计时也只保留现行记录阶段。诊断文件由Coordinator收尾尽力导出，不参与恢复读取，不增加角色/公共wire依赖。见[运行时契约](../design/master.md#aqe-候选核验和激活诊断)。

阶段统计的纯校验/汇总编译单元 `src/master/query/stage_statistics.cpp` 由 `cspark_master_planning` 编译，供 Dataset 的 AQE 证明核验和查询运行时共同调用，避免 Linux 静态链接从规划库反向引用查询库；源码职责仍属于 master 的统计交接，不引入新的状态所有者。

`cspark_cluster_client` 拥有无角色实现依赖的类型化查询/成员客户端；`plan/query_wire` / `protocol/local_plan_wire` / `protocol/worker_wire` / `transport/value_wire` 在原 owned 值与生成消息间转换。统一 gRPC channel 缓存和按端点/类别准入 `src/transport/rpc_pool.cpp`、RPC 拦截与上下文 `src/transport/rpc_trace.cpp` 与 transport client/server 在主C++17和独立metadata C++23各自编译，不能跨工具链链接同一对象；独立 metadata 的第三方库由 C++23 独立依赖包导入，不链接主工程的 C++17 包；准备/构建阶段及校验归属见[统一入口](../testing/runner.md)。独立metadata foundations同步补齐该源码，模块边界清单按两个工具链拥有者核对。

原生窗口帧扩展沿 frontend 的 v11 owned 值、plan codec、native_planning 原生 WindowExpression
与完整分区域证明接入，格式9/Task15 由实际图推导；无新增库依赖，见[帧扩展](../work-items/native-window-frames.md)。

`plan/native_scalar.hpp` 为原生owned值的公开scalar名字/元数门禁，依赖common已有合同；
不含DuckDB类。native_planning按族构造原生表达式，私有语义占位符仍由拥有阶段控制，
见[标量接入](../work-items/native-scalars.md)。

原生集合扩展的v12查询块仍由plan/frontend拥有，native_planning将其构造为固定DuckDB
SetOperationNode并保留INTERSECT/EXCEPT闭合区域，完整Gather复用现有source producer。
format11/Task18与实际图set_operations能力归protocol，不新增角色依赖，见[集合记录](../work-items/native-set-operations.md)。

`plan/native_aggregate.hpp`为聚合描述的公开名字/元数合同，无DuckDB依赖。
v13描述与作用域引用归plan/frontend，native_planning仅构造固定FunctionExpression；
既有Worker BoundAggregate codec/分布与partial证明保持，见[聚合记录](../work-items/native-aggregate-expressions.md)。

原生v14 grouping_sets值与GROUPING引用继续归plan/frontend，native_planning构造原生GroupByNode
及GROUPING_FUNCTION操作符，不重写本地Expand内核。现有LogicalAggregate codec和普通组资格门禁复用，
见[分组集合记录](../work-items/native-grouping-sets.md)。

### 查询载体与测试边界

生产查询载体为 NativeQuery，来源元数据为 SourceBinding，Worker 执行 NativeTaskFragment。Schema 的演示工厂位于 `tests/schema_fixture.hpp`；测试表达式构造器位于 `tests/expression_builders.cpp`，由 BUILD_TESTING 下的 `cspark_test_expression_builders` 提供。生产 `cspark_duckdb_types` 负责类型适配及从新建受管实例捕获的固定内置函数只读身份，NativeQuery 由原生规划链绑定和检查。

`worker/task_input.hpp` 的 TaskInputBinding 拥有端口、位置、空输入和范围描述。Task 派发通过 `plan_task_spec`，Worker 执行原生能力核对；版本、保留字段和历史载荷拒绝规则由[Task 协议](protocols/task.md)维护。

Describe、Explain 和 Fetch 使用 protobuf 错误字段及 `ResultFetchError`。StageOutputTracker 与 OutputTracker 读取 MaterializationState 独立持有并经 codec 校验的当前计划。生产 QueryService 消费 live Coordinator 返回的选中文件列表；保存计划和远端结果清单的磁盘解析分别位于 `tests/saved_artifact_fixture.hpp` 与 `tests/remote_result_fixture.hpp`。诊断文件不参与查询恢复。

### 查询提交与执行

ClusterQueryService 接收 NativeQuery 并分配服务端查询 ID，INSERT 使用 SourceBinding 目标和独立 operation ID。CLI 的 cluster-submit/cluster-sql 要求 `--native-query` 和 `--principal`；业务 SQL 的解析、权限及绑定由常驻 PG 完成。Query 持有有效原生计划，消费租约和结果 Schema 沿类型化路径处理。

LogicalPlan 保存全局来源描述；查询结果 Schema 由根 NativeQueryBlock 拥有。查询载荷由 native_query_version 与 composition 版本校验；native_analysis_only 禁止分析模板进入执行，PlanHandle 直接读取其查询的分析标志。

Coordinator 交付选中的末端结果；表写入通过 execute_table 返回选中集合交给 QueryService。WriteResult 的 operation ID 承担事务与幂等职责。查询不支持重启恢复；活查询的依赖修复归 DAGScheduler。表事务的历史日志恢复、提交和回收按其独立契约核对。

Worker 客户端与 Coordinator 通过 WorkerAttemptTimings 传递单次 Attempt 计时；日志只在诊断输出边界编码。调度服务 fixture 提交有效 NativeQuery，以测试身份选择慢任务、门闩与任务数场景。故障注入位于测试宿主，复用生产 Worker。

SchedulerBackend 提供异步任务传输；阻塞式测试 Worker 适配位于 `tests/scheduler_backend_fixture.hpp`。整结果临时表的比较实现仅位于 `tests/executor/output_benchmark.cpp`。

## 共用结果读取适配

`src/result/`、`include/cspark/result/` 与 `cspark_result` 拥有批次大小、最近序号重放、粘性错误和关闭取消，不拥有查询调度、Worker 注册或结果保留账本。依赖 executor、protocol 和 transport；Master 与 Worker 分别组合远端批次与本地文件读取。`src/common/runtime_sessions.hpp` 只在调用方持有根目录进程独占锁时回收生成临时会话；持久配置、日志及表存储不在其扫描范围。

Worker 的 `src/worker/shuffle_inputs.{hpp,cpp}` 拥有进程内只读输入路由及共享缓冲额度，按 artifact 读者保护同进程数据；其中 `shuffle_inputs.hpp` 保持无引擎依赖，DuckDB 文件系统工厂声明单独归 `shuffle_input_filesystem.hpp`，仅由执行适配和实现消费；transport 仅提供不强制落盘的有界块回调与本地 artifact 借用（可携带闭合不可变文件的摘要回执，身份变更拒绝复用），不理解 Task 或选择 Attempt。运行时输入绑定只在 Worker 内交接，不扩展 Task wire 或共享给 frontend。

`common/async_log.hpp` 与 `src/common/async_log.cpp` 属于 `cspark_common`，只依赖标准 C++ 和已有 Threads；拥有有界诊断队列、文件句柄及输出线程，不读取调度或 Worker 状态。

QueryService 的 `.query-logs` 仅由诊断队列持有至归档/回收完成，与 Query 数据、结果配额和执行状态分离；硬链接读取入口、回收拒收和故障语义见[日志设计](../design/master.md#运行事件日志格式)。物化的共享只读快照仅延长观察寿命，OutputTracker 的选中/失效权威不变。

内部 Task 嵌套存储描述仍归 common/schema，DuckDB 类型适配归 duckdb/types，Task/Broadcast 文本与 Protobuf 编码各沿原协议模块维护；没有引入新的模块依赖。`validate_schema` 保持公共标量边界，`validate_storage_schema` 只用于内部中间产物。STRUCT 的递归向量适配及父 NULL 路由规范化归 native_planning/state，Parquet 嵌套读写和本地计算归固定 DuckDB。详见 [Task41](protocols/task.md#task41-internal-struct)。

`common/file_segments.hpp` 只描述不可变逻辑字节到物理区间的索引与范围遍历，供输出文件适配、transport 和 Shuffle 读取复用；不含引擎、文件系统 I/O 或 Attempt 选择。实际物理读写、摘要及 reader 租约由各自原所有者承担。

`worker/shuffle_window.cpp` 管理 Task 私有 Shuffle 磁盘窗口，使用原 ShuffleReader、地址/摘要和 Worker 额度；`shuffle_inputs.cpp` 的逻辑句柄通过物理 Read 回调取得临时读者，不让 DuckDB 缓存句柄永久钉住暂存文件。窗口不持有新的 Attempt 账本或引擎计算对象。

Worker 的 `src/worker/resource_configuration.{hpp,cpp}` 属于 `cspark_worker`，独立拥有资源配置状态、持久化回执与更新线程；借用 Worker 原状态锁和条件变量，通过排空、线程增长和实例配置入口连接 Task 运行时与 WorkerNode。只读快照用于原子准入和 inventory；生命周期及锁顺序见 [Worker 资源配置边界](../design/worker.md#资源配置控制器的实现边界)。

Worker 的 `src/worker/task_runtime.{hpp,cpp}` 拥有回执、准入账本、队列、状态转换及取消标记，归 `cspark_worker`；`attempt_artifacts.hpp` 描述独立普通产物持有。Worker 服务通过只读账本视图及清理确认接口交接，普通文件 I/O 交给 ArtifactLifecycle；CleanupClaim 的获取和现有执行/维护线程仍在组合层。锁、通知和产物退出边界见 [Task/Attempt 运行时](../design/worker.md#taskattempt-运行时与普通产物的交接)。

Worker 的 `src/worker/artifact_lifecycle.{hpp,cpp}` 归 `cspark_worker`，拥有 `AttemptArtifacts` 的私有元信息读者、暂存持有、发布与删除重试状态，以及执行作用域的 InputCleanup。TaskRuntime 提出清理需求并等待句柄退出，ResultStore 源读取通过 MetadataRead 保护；消费租约独立。原维护线程、CleanupClaim 与查询/注册协调入口不变，详见 [普通产物生命周期](../design/worker.md#普通产物生命周期与清理交接)。

`native_planning/task.hpp::NativeFilePreparation` 是 Task 内的成功元信息复用与量测容器，由 Worker 持有并沿固定输入传入；物理共享身份由 Worker 已验证块提供，绑定计划、逻辑错误归属与扫描状态不进入该缓存。详细合同见[输入准备复用](../design/distributed-execution.md#多文件输入准备与元信息复用)。

`NativeBoundaryEncoder` 与 decoder 的局部输出包装归 native_planning/state；Worker 各输出及扫描局部状态分别持有，复用描述不复用仍被引用的转换缓冲。`ShuffleReadWindow` 的空闲 LRU/有界句柄缓存仍归 Worker 私有实现；transport 的有界读缓冲不进入引擎资源治理，也不改线协议。见[执行边界开销](../design/distributed-execution.md#执行边界开销收敛)。

`common/managed_buffer.hpp`、`common/block_sink.hpp`只拥有不可变逻辑字节的size/read、共享持有和append/seal接口，不依赖DuckDB、Task或文件。`src/worker/block_store.cpp`属于`cspark_worker`，拥有输出页/磁盘预算、后台迁移、封存文件句柄与删除重试；生产spill放入原Attempt清理目录，ArtifactLifecycle在状态锁外释放块；它不管理DuckDB计算内存或选中Attempt。executor的`OutputFingerprintFileSystem`将固定DuckDB Parquet回调交给注入的sink，保留SHA256；transport持有读取接口，Worker ArtifactLifecycle仍负责发布/撤销，ResultStore仍负责独立结果保留。实际合同见[Shuffle块存储](../design/distributed-execution.md#shuffle-block-storage)。


`tools/console/retention.py` 只管理本地Web会话目录的进程租约、命名范围和无主目录回收；`server.py`继续拥有查询记录、到期与HTTP读者状态及后台触发，不取得Master/Worker/业务表的结果或事务权威。文件删除在查询状态锁和namespace锁外执行，生命周期与升级条件见[控制台生命周期](../guides/deployment/console.md#console-result-lifecycle)。

Worker Shuffle 的进程内取消与代次事件由 [common/cancellation.hpp](../../include/cspark/common/cancellation.hpp) 提供，不持有角色状态或负责资源准入。Worker 的 Attempt/loader 持有取消源，Shuffle 等待者登记通知，transport 的单次 Download 订阅 TryCancel 并排空回调；职责和锁边界见 [Worker 取消交接](../design/worker.md#shuffle-等待的取消交接)。不新增公共线协议或运行时依赖。

结果消费完成通知由frontend Session拥有，客户端沿transport的可取消unary/异步调用传递完成；ResultCursor只持有游标关闭的本地取消源，Master远端读取回调将其传到Worker客户端，不接管Worker计算。前端不链接result/Worker实现，PG backend继续独占PG API调用；见[消费事件合同](../design/frontend.md#完成通知消费背压与取消)。

### HDFS 查询结果候选边界

`storage/hdfs_writer.cpp` / `storage/hdfs_writer.hpp` 只拥有原生字节客户端、调用排空与原始读取适配；不接收 Query 身份、选择、额度和删除策略。`worker/hdfs_results.cpp` / `worker/hdfs_results.hpp` 属于 `cspark_worker`，拥有候选登记、字节计费、持有、选中结果交接和后台删除重试；ResultStore 继续拥有交付租约、游标与保留额度。未选中候选影响 Query draining，已交付租约独立。无 storage→worker 或 frontend→storage 新依赖。

`src/common/durable_metadata.hpp` 为 master/Worker 的结果元信息提供有界、带摘要的原子文件与目录同步，不保存计算 payload。master 的 `result-history` 固定成功与期限；Worker 的 `retained-results` / `hdfs-candidates` 保留已确认文件及创建意图，原维护线程执行物理删除。protocol 拥有 `ArchiveResult` 的纯元信息交接，未增加计算阶段、服务进程或 master 对 Worker 实现的依赖。

结果根的纯配置校验 `query_result_storage_root` 由 `storage/uri.cpp` 的 `cspark_storage_base` 拥有，master 不因此依赖 Worker 实现或完整远端引擎适配。

`frontend/pg/ddl.c` 归 `cspark_pg`：PG Utility、原生目录应用、投影回执、固定内部 SPI 控制目录和一个原生后台恢复进程。`frontend/pg_gateway.cpp` 通过既有异常安全 ABI/异步 RPC 交接 owned Schema 控制值；不链接 Catalog 或 Iceberg。Master 的 Schema resolver 由 CLI 入口注入，只解析来源/授权并连接元信息服务；Metadata 持有原生操作和派生客户端信封。无 Worker、Task 协议或数据计算新增边界，详见[DDL 恢复](../design/metadata.md#sql-新增可空列与-pg-映射恢复)。

### 共享 Shuffle 元数据归属

`plan/shared_shuffle.hpp` 维护无运行状态的生产 map 域和读取区间覆盖证明；不选择 Attempt。`master/shuffle_metadata.hpp` 从 `OutputTracker` 接纳的输出派生不可变 lease，Coordinator 控制回合发布，Cluster服务仅分页读取，注册表弱引用不延长消费者生命周期。`worker/shuffle_metadata_cache.hpp` 是1 MiB有界派生页缓存；Worker将选中位置绑定到当前 Task 的 `ShuffleTaskInputs` 逻辑集合，再交给原下载窗口/广播缓存和 `TaskInputBinding`。payload、quota、失败重算权威不迁入这些元数据组件，合同见[共享 Shuffle 依赖](../design/distributed-execution.md#shared-shuffle-dependencies)。

计划诊断文本由`plan.cpp::describe_plan`负责Stage/Exchange汇总、有限Task样例和构造期字节预算；`query_service.cpp`分别传入EXPLAIN/查询上下文的展示预算，保留自身512 KiB回复校验。文本不提供执行状态、不会改写快照，完整Plan/Task校验仍沿原所有者。输出合同见[EXPLAIN展示](protocols/execution-plan.md#explain-display-boundary)。

`tools/console/diagnostics.py`消费Stage摘要的真实任务数和父依赖，旧平铺日志解析只用于历史文本兼容；`scripts/plan_description.py`供PG/AQE测试共享读取摘要，完整性断言不从Task样例推断。控制台对缺失计数显示未知，查询总计读取头部`summary`并随服务响应交付，不将截断后的子集当完整任务数。
