# M02：master–worker 分布式计算计划实施交接

实施状态：已完成，最终 39/39 回归通过；见 [M02 交付](M02-result.md)与[验证记录](M02-validation.json)。下文保留原设计交接时的基线和范围。

日期：2026-10-22。用户将在另一个窗口继续实施；本窗口只整理并提交设计，没有实施以下新能力。本页定义实施范围、现状与验收，不另设总体架构；设计决策以[标准架构第 9.1—9.6 节](../design/distributed-execution.md#91-分布式计算模型已确认决策)为准。

## 一句话目标

沿用 Spark 的依赖、阶段划分与 Shuffle 机制，在现有 cspark 中打通带 Schema、多输入和单 Task 单输出的计算图到分区任务的规划与恢复，并由 Worker 将类型化局部计划直接接入 DuckDB 优化执行，完成 master–worker 基本分布式计算架构，不做缓存复用、AQE 或性能基线。

## 现有提交与证据

- 已完成实现提交：`a89ba5c`（`Add shared master scheduling and stage execution lifecycle`）。本次设计另有后续文档提交；接手时以当前 HEAD、工作区状态及本文关联的标准设计为准，不回退到历史基线。
- 当前 master 已有：成员注册/租约/重启围栏、共享资源账本、FIFO 就绪裁决、独立网络任务调度、Stage 轮次、依赖修复、取消与结果释放、诊断。
- [M01 交付](M01-result.md)、[M01 验收](M01-validation.json)：完整回归 33/33；最终目录归属检查追加 3/3。一次此前 `-j4` 回归的 HDFS bridge 超时亦有记录，降低并发后通过。不是 bootstrap 失败。
- 验收 JSON 中 `uncommitted: true` 描述当时验证快照；相关实现现已提交为 `a89ba5c`。运行日志/fixture 位于忽略的 `runs/`，不能假设换机器后仍存在；验收记录含代码摘要及路径。
- 未 push。设计讨论后本窗口没有更改运行逻辑，不能把设计视为已实现。

## 已定决策：无需重新争论

1. Dataset 是带 Schema 的分区数据集合描述；Operator 描述 Dataset 之间的转换。Dataset 的存在不表示落盘。
2. 计算图保留多输入、分支和共享读取；Task 只执行一个输出端口，该端口可包含多个桶文件。
3. Dependency、窄依赖父分区映射和 Shuffle 阶段边界直接采用 Spark v4.0.1 的成熟机制。适配已有代码，不另建同义 RDD 框架，不拼接 Flink 的另一套执行模型。
4. 多个窄依赖算子可以组合进同一局部计划和 Stage；必要语义验收边界保留，不按每个 Dataset 机械物化。
5. master 决定分布式计划、读取范围与输入输出契约；DuckDB 决定局部优化和物理执行。
6. Task 下发类型化局部计划，Worker 本地绑定并适配为 DuckDB 原生逻辑计划；SQL 字符串不是长期必经表示。
7. Exchange 描述重分布，Shuffle 沿用成熟机制，适配 DuckDB 的输入输出。Broadcast 与 Hash Shuffle 区分；各 Exchange 的布局独立。
8. 输出分区由执行计划定义。运行时只按单输出端口的完整桶合同发布、验收和选择 Attempt，不另作计算决策。
9. 缓存复用、AQE、性能基线、推测执行、公平池、扩缩容和 HA 不在本目标内。不要再次把基线或缓存优化作为下一步工作。

## 当前代码的真实差距

| 位置 | 当前形态 | 需要演进 |
|---|---|---|
| `include/cspark/plan/dataset.hpp` | Dataset 携带 `operation/local_sql`；分区输入使用 Stage/Task 生产者引用 | 分开数据集合、转换及生成关系；计算图阶段只表达逻辑依赖 |
| `src/master/planning/dataset.cpp` | `dependencies.size() <= 1`；基本一个 Dataset 生成一个 Stage | 多输入依赖、分区映射、窄依赖收集与真正 Stage 划分 |
| `tests/legacy/include/cspark/plan/bound_plan.hpp` | 线性单来源公共计划 | 为范围内的多来源/多输入查询扩展类型化表达和稳定字段引用 |
| `include/cspark/plan/plan.hpp` | 全局 `partition_count`；扁平输入列表及 `left_input_count` | Exchange 独立布局、端口化输入、逻辑读取规格和局部计划引用 |
| `tests/legacy/master/logical.cpp` | 受限原生 Hash/Broadcast Join 另走拼装路径 | 保留其行为与测试，迁入统一计算图/Stage 规划 |
| `src/master/query/coordinator.cpp` | `make_request` 绑定已选块；repair 重算生产者 | 使用新读取规格重新绑定，复用既有轮次、预算和取消/发布围栏 |
| `src/master/scheduling/network_scheduler.cpp` | 固定任务集运行，失败时排空在途任务再同步修复上游 | 保留资源/FIFO 约束，不让新计划适配重新制造依赖等待环 |
| `src/worker/task_execution.cpp` | 创建 input/left_input/right_input view，再执行 `spec.local_sql` | 类型化输入端口、DuckDB 原生局部计划与候选端口输出 |
| `src/executor/executor.cpp` | C API `duckdb_prepare(SQL)` → pending → 执行/批次 | 新增直接计划入口，保留共享实例、每 Task 连接和目标连接取消 |
| `scripts/bootstrap_duckdb.py` / CMake | 校验固定的官方 v1.4.3 动态库和 C 头 | 如接入 C++ 内部 API，显式固定匹配头文件、库和构建配置 |

这些路径用于导航，实施者须读取当前源码，不能仅按表格机械替换。

## 建议实施切片

### A. 先验证 DuckDB 直接计划路径

在独立测试目标或隔离验证目录中构造原生逻辑算子树，优先验证 `LogicalPlanStatement → Connection::PendingQuery(SQLStatement) → 局部优化 → 物理计划 → Executor`。源码入口、限制和链接见标准设计 9.3。

至少覆盖真实输入扫描、Filter、Project、Aggregate，稳定字段映射、NULL/空输入、错误类型、结果批次、取消及后续健康连接。局部计算不能经 SQL 字符串生成再解析；准备测试数据或配置依赖的辅助 SQL 与受测执行路径分开记录。

检查扫描 bind data、聚合/函数本地绑定、根类型、默认列名、`Copy()` 未实现、验证模式及扩展重绑定的影响。不要把符号可见当成 ABI/运行成功，不直接用 master 创建的原生指针或手写物理执行器绕过 ClientContext。

本切片是整个目标的第一个验证门，不是最终交付。若失败，先定位可复现问题；不能无证据宣布不可行，也不能悄悄改回 SQL 后声称达成直接计划目标。

### B. 计算图与 Stage 规划

在现有 plan/master planning 模块内演进 Dataset、Operator、端口和 Spark 风格依赖。实现多输入和窄依赖组合，保持计算图、Stage、物理 Task 与 Attempt 身份分层。独立表达 Exchange，复用现有类型、表达式、固定读取上下文和语义校验，不创建并行总架构。

先验证 Scan→Filter→Project 可在同一 Stage 连续执行；再验证两侧输入汇合及 Join 后聚合。计算图允许真正多输出，但不为没有需求的算子制造输出；保留同 Dataset 多消费者与多输出 Operator 的区别。

### C. 任务、读取和 Worker 适配

规划器输出局部计划、按端口分区读取规格和输出契约；执行时解析有效生产 Attempt 与位置。Worker 本地构造 DuckDB 逻辑计划，保持本地优化及共享实例预算。Shuffle 数据写读与计算交接，不让 master 常规中转全部新 Shuffle 数据成为目标设计。

现有 master 输出镜像是恢复资产，不在此切片无条件删除；根据新契约明确其保留或迁移方式。Shuffle 承接方式（内置/第三方）只实现本目标所需的固定计划数据交换，不把本轮扩大为通用 Shuffle 服务重写。

多输出的端口及必需性由计划指定，部分输出失败不能发布 Task 成功；表提交不并入计算调度。普通单根逻辑计划不自动代表支持多根，适配必须明确并验证。

### D. 接回正常执行与故障恢复

让源扫描、已有聚合及原生 Join 进入统一规划和直接计划执行路径，并打通范围内的真实 SQL 入口。至少用一条 Join 后聚合 SQL 贯穿 PG→master→worker→结果，不能只完成一个孤立计划构造 demo。

固定 Hash Join 与 Broadcast Join 的数据契约，验证至少两次 Exchange、不同 Exchange 布局、空/NULL/重复键、多输入及分支。失败后用同一计算图及分区映射重建必要工作，不维护另一套临时修复计划生成器。

## 完成标准

- Dataset/Operator 分工与多入多出端口契约进入实际主路径；非法端口、字段、Schema、依赖、分区覆盖及环在派发前拒绝。
- 窄依赖组合后 Stage 数由必要边界决定，不再由 Dataset 数决定；语义必须分开的检查仍然保留。
- 源分区、Exchange 布局、读取规格、物理任务、Worker 槽位独立表达；至少验证不同 Exchange 的不同桶数。
- 局部计算以类型化计划直接接入 DuckDB；执行路径不依赖生成并重新解析计算 SQL，源码构建/头文件/ABI 依赖可复现。
- 范围内 Hash/Broadcast Join、聚合及 Join 后聚合正确；与单机 DuckDB 做袋语义对照，覆盖空、NULL、重复键、精度及溢出边界。不以函数同名推定 PG/DuckDB 语义一致。
- 保留完整桶发布与部分发布失败的断言；旧多输出任务保留解码并明确拒绝执行，不强制缓存或共享执行优化。
- 上游输出丢失后重算与重新绑定正确；Worker 失联/重启、派发响应丢失、重试预算、迟到结果围栏、多查询 FIFO、排队和在途取消、资源释放等既有行为保持。
- 计划/Task/Result/恢复格式如需升级，显式版本化；旧资料可按支持的兼容路径恢复，或在任何执行/清理动作前明确拒绝。不静默误读、不删除旧恢复证据。
- 更新标准设计、当前协议/模块说明及实际验收记录。明确已实现、已验证、限制和未实现部分，不以设计、编译或孤立 PoC 宣称 master–worker 全链路完成。

## 验证与交付纪律

按仓库 AGENTS.md：开发阶段运行受改动影响的聚焦测试；代码、文档和依赖预检完成后，对最终版本运行一次范围匹配的完整回归。完整回归覆盖 quick 时不重复 quick。环境/bootstrap 问题与真实测试失败分别记录；不得为了绿色检查删除故障场景或任意放宽超时。

已有重点用例包括 `master_control`、`cluster_registry`、`cluster_service`、`scheduler_retry`、`coordinator_checkpoint`、`dataset`、`task_protocol`、`bound_aggregation_network`、`bound_plan_network`、`network_cluster` 和相应 PG 集成。直接计划与完整桶输出用例的验证，以实际 CTest 列表确定范围。调整 include/归属时运行 `python3 scripts/check_module_boundaries.py`。

交付应包含实现提交、协议/依赖变化、可复现验证命令及结果、故障证据、剩余限制；不要未经用户要求 push，也不要把本机回环结果写成物理多机或规模验证。
