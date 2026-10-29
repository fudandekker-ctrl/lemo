# 分布式执行计划与编码格式

本文描述当前执行图与版本兼容；职责见[分布式执行设计](../../design/distributed-execution.md)，查询失败处理见[指南](../../guides/recovery.md)。定义为 [plan.hpp](../../../include/cspark/plan/plan.hpp)，校验为 [plan.cpp](../../../src/plan/plan.cpp)，构造与 lowering 归 `src/master/planning/`。

## Dataset 与 RDD：单一规划链路

`plan/dataset.hpp` 定义 Dataset、DatasetOperator 和 DatasetGraph，保存表式数据身份、Schema、固定来源及数据转换。Dataset 不保存执行分区、Task 或 Attempt。输入的 Preserve/Hash/Gather/Broadcast 是分布要求，不是已经展开的父分区或物理块。

`plan/rdd.hpp` 定义 RDD、RDDOperator、RDDDependency 和 RDDExchange。RDD 保存执行分区、源 Split、记录描述和对应 Dataset 身份；依赖保存父 RDD 与子分区映射。算子和类型仍使用既有 LocalPlan，不增加 SQL 支持范围。

正常入口依次经过 `build_bound_dataset` / `build_logical_dataset`、`plan_rdds`、`compile_rdd_graph`。源文件分组及行组范围只在 `master/planning/rdd.cpp` 中生成；修改执行并行度无需修改 Dataset 图。`build_bound_rdds` / `build_logical_rdds` 是同一链路的组合入口，不是另一种模型。

旧 `PartitionedDataset`、v1/v2 双形态图及旧图编译器已移除；既有保存的 ExecutionPlan 和显式历史 SQL Task 仍按原协议读取，不重新引入旧 Dataset 编译路径。

StagePlanner 沿 RDD 窄依赖组织计算，仅在 Exchange 与结果处形成阶段，不按 Join、Aggregate、多输出或语义验收切 Stage。多个父分区在任务内先分别执行，再按袋语义合并，不能把其原始输入拼在一起改变分区计算域。不同 Task 的分区映射可产生不同片段形状，以任务片段覆盖 Stage 默认片段，输出端口、Schema 和 required 契约必须一致。

Worker 的 `execute_local_output` 在任务内部完整计算并校验受检查的中间节点，再执行下游。私有临时 Parquet 文件不进入输出 Manifest，查询结束和异常路径清理；正常路径清理失败阻止成功发布。这样保留不可被 HAVING/过滤隐藏的溢出验收，不额外产生分布式 Stage。该实现仍有节点内物化成本，不宣称性能提升。


## 分布、聚合与输出

当前 Preserve/Hash/Gather/Broadcast/Range 各自表达输入布局和完整域要求。窗口按完整 PARTITION BY 键分发，无分区键 Gather；集合按完整行等价类，GroupingSets 按每个 set 的实际组键处理。组合 Hash 仅用于路由，原始键比较始终保留。具体限制见[语义参考](../sql-semantics.md#distribution)。

Auto 的非等值 Inner/Cross Join 可广播经全局 Aggregate 证明至多一行的左输入，并保留另一侧分区；Single属性本身不构成标量证明。物理片段镜像输入与表达式绑定以保留现有右侧完整Broadcast合同。Cross Join裁列保留条件和checked表达式；边界与证据见[Q23标量广播](../../work-items/q23-scalar-cross-broadcast.md)。

Gather 表达的完整域要求可以由已有分布满足，保存图不要求保留 Gather 标签。`typed_execution.cpp` 在匹配/窗口算子处接受单个消费者 Task 的完整读取：Gather/Broadcast 继续核对完整发布块；无 Exchange 的 Narrow 必须精确读取同一生产 Stage/端口的全部输出块且无重复；Source 在唯一消费者 Task 中读取该端口声明的完整固定输入域时也可满足完整域；该证明不推导来源 RDD 分布。混合 Gather/Narrow 逐端口检查，普通单文件或单任务不构成来源 Single 证明；未满足完整域的算子仍须分区键证明，后续完整覆盖和 DAG 校验保留。StagePlanner 继续沿已有物化路径保护单分区计算：Keyed算子RDD只有一个分区时，即使Gather已变成Narrow，也不将其计算克隆进多分区消费者Stage。该修复不改变 wire 版本，反例及验收见[既有失败修复](../../work-items/existing-five-failures.md)。

普通已支持聚合可选择 partial/merge；complete-only、DISTINCT 与统计函数保留完整组。`supports_partial_merge` 表示当前实现是否具备正确合并状态，不能把均值、方差等最终标量直接相加。多键和多参数 COUNT 的状态布局保留全部键及正确偏移。

普通数据端口可以成为依赖或最终结果。表输出单独声明目标端口和 Schema，不作为下游 Exchange 输入。Task 成功表示候选文件完整，执行交接成功不等于原生事务提交。使用计划前须调用输出动作校验，拒绝普通查询与表交接入口混用。

## 编码格式与兼容

编码包含原 query ID 与固定 snapshots；`decode_plan` 校验完整图及预期身份。可解码不表示可恢复查询；当前计划文本只用于通信、诊断和独立快照校验，不承载 Task/Attempt 或输出选择权威。编码按所需能力选择版本，当前最高 v12，不强制所有简单图写成最高版本。

| 格式 | 兼容内容 |
|---|---|
| v1/v2 | 旧 SQL Task 编码，codec 保留读取兼容；不提供旧查询恢复入口 |
| v3 | 类型化 Stage/LocalPlan 及原生执行 |
| v4 | 类型化图中的历史 WriteTable 终端；表交接与查询结果必须选择匹配的输出动作 |
| v5 | 物理输入附 `range 0/1 [begin end]`，保存单文件半开行号范围 |
| v6 | 单侧倾斜读取 `SkewProbe/SkewBuild` 及其索引集合，保留输入范围字段 |
| v7 | 双侧配对 `SkewPairLeft/SkewPairRight`，保持每个匹配对的唯一覆盖 |
| v8 | 倾斜配对阶段可有下游消费者，不再仅限最终结果阶段；格式复用配对读取和范围字段 |
| v9 | 依赖 read_group：按原 RDD 依赖组核验桶覆盖和消费身份 |
| v10 | 每个 Task 的依赖映射与类型化片段覆盖 |
| v11 | 独立 TableOutput 端口及目标 Schema |
| v12 | Range 布局、桶路由与结果分区顺序 |

不同格式保持原字段含义；未知版本和不能证明的读取布局应拒绝。旧源码中的类名和旧 SQL Task 格式不会恢复为第二套正常规划链路。

## 保存字段与校验边界

源码核对：2026-10-27，运行源码基线 `c01c4db`。当前[保存 codec](../../../src/plan/plan_codec.cpp)以 `CSPARK_EXECUTION_PLAN VERSION` 开头，依次保存 query、分区规则、结果 Stage/兼容 SQL、策略说明、固定 snapshots 和 Stage 集合；类型化格式另有 result_port。每个 Stage 保存身份/操作、兼容字段、Schema；v3 起有引号编码的 LocalPlan、Exchange 定义和逐 Task 输入/输出端口。

Task 保存 task ID、兼容分区字段与精确输入集合。输入按 producer（Stage/Task/partition，类型化图再带 port）、empty、uri 或 file 编码。v5 起每项保留 range 标志；输入端口记录读取 kind、Exchange 及输入索引；v9 起可带 read_group，v10 起可带独立 task_plan。v11/v12 的 Stage 先保存 table_output 标志及可选 table_port/目标 Schema，v12 再允许 Range Exchange/OutputLayout。

版本选择由实际特征决定，优先级为 Range→TableOutput→Task 片段→依赖组→倾斜消费者→双侧配对→单侧倾斜→范围输入→类型化/旧扩展图；编码器不会把所有图无条件写成 v12。空的 task_plan 表示沿用 Stage 片段，不是空计算。

解码 payload 非空、最多 8 MiB 且不含 NUL；单个计数最多 10000，累计计数最多 100000。query 必须与调用者预期身份一致，Schema/枚举、依赖拓扑、端口布局、完整读取域和输出动作继续由共享校验器重验。encode_plan 也经过同一 decode 校验，可返回独立解码图供 writer 使用；不能把一份结构可读文本当作有效恢复凭据。

要查看或改变计划应通过公共 API 和规划链路，不直接改写持久文件。旧格式字段顺序和条件分支的精确实现由本节链接的 codec 维护；历史快照仅保存当时示例和验收。

## AQE 与内存权威

当前执行态仅在 master 内存中维护，不提供查询重启恢复。计划 codec 仍用于通信、诊断和独立 Owned 快照校验；输出文件不能授权恢复或新的 Attempt。AQE 候选以活跃图、有效生产者 generation 和已选结果校验后安装，不等待持久修订。详见[master 设计](../../design/master.md#45-aqe-的持续迁移与验证边界)。历史持久链格式和旧反例仅为历史证据，不是当前支持承诺。
