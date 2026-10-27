# 统一执行计划（整理前历史快照）

> 本页保留各版本格式、反例与验收引用。早期“当前”“尚未”仅适用于对应基线；当前接口见[文档导航](../../README.md)。

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

`include/cspark/plan/plan.hpp` 定义查询计划，`src/plan/plan.cpp` 校验依赖；计划构造与 lowering 统一归 `src/master/planning/`，入口声明在 `include/cspark/master/planning.hpp`。`NetworkCoordinator::execute(plan)` 位于 `src/master/query/coordinator.cpp`。原有网络 `aggregate`、`inner_join` 接口只负责构造计划。本地聚合也使用同一个计划构造器，通过 LocalScheduler 执行阶段。

## Dataset 与 RDD：单一规划链路

`plan/dataset.hpp` 定义 Dataset、DatasetOperator 和 DatasetGraph，保存表式数据身份、Schema、固定来源及数据转换。Dataset 不保存执行分区、Task 或 Attempt。输入的 Preserve/Hash/Gather/Broadcast 是分布要求，不是已经展开的父分区或物理块。

`plan/rdd.hpp` 定义 RDD、RDDOperator、RDDDependency 和 RDDExchange。RDD 保存执行分区、源 Split、记录描述和对应 Dataset 身份；依赖保存父 RDD 与子分区映射。算子和类型仍使用既有 LocalPlan，不增加 SQL 支持范围。

正常入口依次经过 `build_bound_dataset` / `build_logical_dataset`、`plan_rdds`、`compile_rdd_graph`。源文件分组及行组范围只在 `master/planning/rdd.cpp` 中生成；修改执行并行度无需修改 Dataset 图。`build_bound_rdds` / `build_logical_rdds` 是同一链路的组合入口，不是另一种模型。

旧 `PartitionedDataset`、v1/v2 双形态图及旧图编译器已移除；既有保存的 ExecutionPlan 和显式历史 SQL Task 仍按原协议读取，不重新引入旧 Dataset 编译路径。

StagePlanner 沿 RDD 窄依赖组织计算，仅在 Exchange 与结果处形成阶段，不按 Join、Aggregate、多输出或语义验收切 Stage。多个父分区在任务内先分别执行，再按袋语义合并，不能把其原始输入拼在一起改变分区计算域。不同 Task 的分区映射可产生不同片段形状，以任务片段覆盖 Stage 默认片段，输出端口、Schema 和 required 契约必须一致。

Worker 的 `execute_local_output` 在任务内部完整计算并校验受检查的中间节点，再执行下游。私有临时 Parquet 文件不进入输出 Manifest，查询结束和异常路径清理；正常路径清理失败阻止成功发布。这样保留不可被 HAVING/过滤隐藏的溢出验收，不额外产生分布式 Stage。该实现仍有节点内物化成本，不宣称性能提升。

## 完整组聚合与输出映射

master 的 `supports_partial_merge` 表示现有标量状态是否具备正确合并实现，不表示函数数学上不可合并。STDDEV_SAMP、COUNT DISTINCT 的整个 Aggregate 节点走 Complete；全局 Gather，分组直接字段按首键 Hash，其余 Gather。混合普通聚合及 AVG 不能退回局部计算后拼接。旧 SUM/COUNT/MIN/MAX 仍按已实现的受限 partial/merge 路径执行；既有辅助聚合构造器也拒绝把新 kind 当作标量合并。

Worker 原生计划出口显式引用所有公共输出列，包括聚合中间验收根；DuckDB 常量/重复分组等优化可以调整内部绑定，但须保留出口 Schema。LocalPlan v3 随原 Task 片段和计划编码保存，恢复/重算读取同一契约；没有新的调度、物化权威或 AQE 扩展。详见[聚合实现与验证](../work-items/architecture-evolution.md#complete-aggregates)。

## 输出用途与保存计划 v11

普通数据端口可由 Exchange 引用，或由 ExecutionPlan 的 result_stage/result_port 选为查询结果。正常表输出在末端 Stage 单独声明 TableOutput（端口与目标 Schema），所有 Task 保持原定义、依赖及并行分区，字段名/ID 映射融合到各自片段；不再为写表插入 SQL Gather Stage。目标非空约束由输出验收，不修改计算推导事实。

声明表输出的计划保存为 v11，在各 Stage 的旧字段之后增加 table_output 标记，存在时保存 table_port 与目标 Schema；同时沿用 v10 的 Task 片段、依赖组和范围结构。无新表契约的图继续使用原版本。旧 v1–v10 包括 WriteTable 终端布局继续读取，正常新增表写使用 LocalPlan，不通过旧 SQL 执行器。

validate_output_action 在派发及恢复时检查计划与动作一致：查询只交付数据端口，表写只交接终端候选文件。表输出不能供其他 Stage 消费。交接发布不代表事务提交，恢复核对沿用同一计划、Attempt 身份和发布回执；已发布执行不能重跑。详见[本轮交付](../work-items/output-completion-contract.md)。

## 依赖读取与保存计划 v9/v10

v9 的输入端口可携带 `read_group`：多个局部输入端口属于同一原始 RDD 依赖时，Shuffle 桶全覆盖、唯一消费及父端口身份按依赖组校验；Worker 仍按实际输入端口执行。普通未复制的端口省略此字段，继续使用旧保存版本。组标识与普通端口标识分属不同命名空间，Source 端口不能声明依赖组。

v10 增加可选 Task 局部计划；未覆盖的 Task 继续使用 Stage 默认计划。编码、解码和 `plan_task_spec` 保持同一选择，恢复不能用默认模板替换已保存的任务片段。v9/v10 保留之前版本的范围、倾斜读取和类型化表输出字段；老二进制拒绝新版本，不声称混合版本部署兼容。

本轮不扩展 AQE。已有规则保留；包含 Task 专属片段的图尚无改写证明时明确保持原图。历史独立物化布局仍保留其 AQE 与恢复验收，不能为了新固定图规则静默改写旧检查点。

## 类型化 Stage 与恢复格式 v3

常规 `build/lower_logical_plan`、`build/lower_bound_plan`、CLI `compile_sql` 及 SQL/BoundPlan 命令入口默认使用 JoinStrategy::Auto，常驻 PG 的计划入口也复用该默认值。单来源旧 BoundPlan v1/v2 接受 Auto，保持原单来源执行；显式 BroadcastRight 仍要求 Join。

当前 Auto 只在右侧固定统计满足存储字节不超过 8 MiB、行数不超过 100000、按 RDD 来源规划估算的实际 probe 任务数计算的复制量不超过 64 MiB 时选择 BroadcastRight；未知/超限则 Shuffle。CLI 的 `--join-strategy shuffle|broadcast-right|auto` 和 C++ 显式参数继续覆盖默认值。规则是受支持范围内的静态启发式，不是完整成本模型，存储字节不等于 hash table 内存，运行时切换与 Worker 广播缓存见后续章节及集群文档，均未运行验证。恢复继续读取保存策略，不按新默认值重规划。新入口改动未编译、未运行验证。

带 Parquet 源范围的执行图使用后续 v5 编码，详见本文末尾。

M02 的 `LocalPlan` Stage 携带类型化局部计划；其旧 `local_sql`、单一输入/输出 Schema、左右边界、DatasetInputKind 和全局分区解释均不参与类型化计算。Schema 由局部计划端口唯一决定。旧计算字段现集中在 `PlanStage::legacy` 和 `PlanTask::legacy`；正常 Stage 默认无旧 Schema，且派发拒绝混入旧载荷。`plan_task_spec` 从同一个不可变任务定义生成协议契约，Coordinator 再绑定有效生产 Attempt 的位置。

- `PlanTask.input_ports`：端口、输入索引、Source/Narrow/Shuffle/Broadcast/Gather 读取种类和 Exchange ID；`PlanInput` 的生产引用增加输出端口，表示 `{stage, task, port, partition}`，不含 Attempt 或物理地址。
- `PlanStage.exchanges`：独立 Exchange 身份、Hash/Broadcast/Gather 方式、输出端口与 Hash 布局；各 Task 的输出契约必须与其一致。
- `ExecutionPlan.result_port`：最终收集的结果端口，避免把其他必需输出混入查询结果；类型化结果收集只允许恒等 COPY，局部计算均在 Worker。

校验除类型化节点/端口和整图环外，还检查生产输出存在、端口 Schema 衔接、Exchange 身份/布局、Shuffle 全部块覆盖与唯一桶所有者、完整 Broadcast/Gather、窄依赖块不重复，以及结果端口。整张物理图的输入引用与输出块各上限 100000；这属于有界元数据协议，不是容量验证。源读取目前以完整文件/对象表达，源分区按逻辑身份完整覆盖；来源列表中显式重复的文件/对象表示不同出现次数，保留袋语义，不按物理路径去重。不能伪装成任意字节 Split。

恢复保存为 `CSPARK_EXECUTION_PLAN 3`，包含类型化片段、Exchange、端口读取和输出布局。v1/v2 的旧 SQL 计划仍走原兼容读取路径；类型化与旧 SQL Stage 不混在同一张新执行图中。未知版本、类型化字段混入旧格式或恢复请求契约与原计划不一致时，在恢复执行前拒绝。Coordinator 的输入丢失修复复用保存的 Stage/Task 和端口读取规格，重新绑定当前完整生产 Attempt；不生成另一套修复计划。

Stage 统计和物化块按端口及分区区分，同 Attempt 的端口/数据不可变检查保留。master 镜像仍作为恢复资产保留，Worker 之间读取以生产者位置为优先、镜像为回退；本轮尚未无条件删除镜像。

`typed_execution` 已在回环 Worker 服务上覆盖手工构造的 Stage DAG：双侧 3 桶 Join → 5 桶 Exchange → 聚合、真正多输出源 Stage、Parquet 结果与 DuckDB 的双向 EXCEPT ALL 对照、上游文件及镜像同时丢失后的同图重算与端口重新绑定、查询恢复记录加载。此证据尚不包含 Dataset/Operator 自动划分 Stage 或 PG Join 后聚合入口，见 [M02 实施进度](../work-items/M02-progress.md)。

## 原生 LogicalPlan lowering

`lower_logical_plan` 的扫描、Hash/Broadcast Join、SUM/COUNT/MIN/MAX 及 Join 后聚合现在也经同一 GraphBuilder 和计算图规划器执行。内部字段按来源身份及稳定字段 ID 展平成无歧义字段，不用 SQL 限定名完成后端绑定；来源字段重名、同表重复引用和输出别名分别表达。

Hash Join 后按其等值键聚合保留已有分布，不增加聚合 Exchange。换键聚合和全局聚合分别增加 Hash 或 Gather；Broadcast Join 的左侧按固定父映射组合到消费任务，右侧每个任务读取完整集合，之后的全局分组仍按需要重分布。初始 Auto 的存储字节/行数/传输阈值规则保留，按实际固定消费任务数计算，不引入 AQE。

可能溢出的聚合参数先以独立 Project 输出验收，再进入 Aggregate，防止正负结果抵消隐藏逐行错误。直接在同一个局部表达式中计算的乘法可以使用不同的显式计算类型，最终类型仍受检。

原生 LogicalPlan 与 PG 生成的公共 BoundPlan v3 均经同一计算图规划器。默认 `scan_plan`、`aggregate_plan`、`inner_join_plan` 也构造类型化 LogicalPlan，Coordinator、`run-aggregate` / `run-join` 及本地 multiprocess 聚合使用这条路径。它们保留原固定 BIGINT 来源和输出 Schema；类型化布局按独立 Exchange 描述，不再要求旧全局取模桶布局。

旧物理 SQL 格式保留显式 `cspark::legacy::{scan_plan,aggregate_plan,inner_join_plan}` 构造器，供旧保存契约、写出/故障兼容测试使用。`aggregate_plan` 的非空 `map_sql` 是调用方明确指定旧自定义 SQL 的入口，保持原语义；空参数默认不走 SQL 路径。旧恢复读取已保存计划，不调用默认构造器重新规划。

## 兼容 SQL 计划描述

- `ExecutionPlan`：分区数、分区规则、阶段列表和结果阶段 ID，以及合并后针对 `input` 视图的 `result_sql` 投影。
- `PlanStage`：阶段 ID、操作、输入/输出结构、DuckDB SQL 和任务列表。
- `PlanTask`：任务 ID、输入列表、输出分区、Join 左侧输入文件数。
- `PlanInput`：二选一，Coordinator 本地文件，或 `{stage_id, task_id, partition}` 生产结果引用。

旧 API 使用 `user_id_modulo_null_zero`：BIGINT 键规范化取模，NULL 到分区 0。SQL 聚合和 Join 使用 `duckdb_hash_1_4_3` 与显式分区键。ScanProject/HashProject 携带通用结构，JoinProject 额外携带右侧结构；边校验按左右输入边界选择对应 Schema。Join 输入列表先左后右；边引用不含 attempt，运行时只能解析到调度器已选中的成功尝试。

校验覆盖阶段/任务 ID 唯一性、输入来源、结构衔接、分区边界、Join 左右边界、缺失生产者、环和无关阶段。执行器按拓扑顺序逐阶段运行；计划数组顺序及阶段/任务 ID 无需连续。阶段内沿用并发任务调度，独立阶段目前顺序执行。外部文件存在性和大小在网络任务下发前检查，真实 Parquet 结构仍由 Worker 检查。

## 可运行示例

先生成输入，在两个独立终端启动 Worker（`serve` 持续运行）：

```sh
./build/cspark demo-data runs/plan-input
./build/cspark serve 127.0.0.1 9101 runs/plan-worker-a
./build/cspark serve 127.0.0.1 9102 runs/plan-worker-b
```

另一个终端提交查询；重复 `--input`、`--left`、`--right` 或 `--worker` 指定多个文件或节点：

```sh
./build/cspark run-aggregate runs/plan-sum --partitions 4 \
  --input runs/plan-input/a.parquet --input runs/plan-input/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102

./build/cspark run-join runs/plan-join --partitions 4 \
  --left runs/plan-input/a.parquet --right runs/plan-input/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102
```

默认两个分区；分区数与文件数、Worker 数独立。每侧文件列表非空，允许零行文件。旧 `cluster`、`cluster-join` 命令保留原来的两文件入口和默认分区数。新命令打印计划，保存 `plan.txt` 和任务描述，最终发布 `result.parquet`，不额外运行单机基准查询。跨主机可用 `--advertise-host HOST`，网络约束见 [网络说明](../guides/recovery.md)。

C++ 可直接生成、检查、修改并执行计划：

```cpp
auto plan = cspark::aggregate_plan({"/data/a.parquet", "/data/b.parquet"}, 4);
std::cout << cspark::describe_plan(plan);
auto result = coordinator.execute(plan);
```

## 边界和验证

这是显式物理执行计划，已有 [有限 SQL 编译器](../guides/sql.md)，尚无代价优化器或通用类型系统。`plan.txt` 是检查用描述，不支持反序列化或重启恢复。分区数的协议上限是 10000，不代表当前服务能承受此规模；Worker 队列、注册表容量及共享 FIFO 背压沿用既有实现，见 [M01](../work-items/M01-result.md)。

`network_cluster` 测试覆盖 1、2、4 个分区；单文件/三文件聚合；多文件 Join；三个阶段的分支依赖图、乱序存放和非连续 ID；非法图与缺失输入拒绝；新旧 CLI。结果用双向 `EXCEPT ALL` 对照单机 DuckDB，保留重复行语义。已有真实 Worker 故障、迟到结果、跨节点重试测试继续经由统一计划执行。验证仍限同机独立进程，不证明多机性能或 Spark 兼容。

## 表写入终端与恢复格式 v4

类型化计算图后可接唯一终端 `WriteTable` Stage。它消费同一上游输出端口的完整有效块集合，具有显式输入 Schema、目标字段 ID/类型/可空性和一条 Worker 局部投影；不得夹带外部来源、重复或遗漏块。其上游仍全部是类型化 LocalPlan，不能借此开放任意类型化/旧图混排。当前终端聚集为一个物理写任务。

此类计划保存为 `CSPARK_EXECUTION_PLAN 4`：沿用 v3 的端口/Exchange 编码，终端 Stage 的 `local_plan` 必须为空，其数据契约按 WriteTable 编码。纯类型化读计划仍保存为 v3；已有 v1/v2/v3 读取保持支持。master 仅交接经过验收和选择的完整 Attempt；TM 提交确认与计算成功分别记录。参见 [Catalog/TM 使用和恢复](../guides/tables/iceberg.md)。

## Parquet 源范围与恢复格式 v5

任一源输入包含行号范围时，保存为 `CSPARK_EXECUTION_PLAN 5`；沿用类型化读图和可选 WriteTable 终端结构，每条 file/uri/empty/producer 后追加 `range 0` 或 `range 1 BEGIN END`。只有非空源文件/对象允许范围，producer/empty 和旧 SQL 计划拒绝范围。范围随 Task、输入端口及原始固定快照保存，不在重试时重新推导；恢复除原契约外逐输入核对范围，篡改或丢失范围会拒绝。无范围图仍使用原 v1–v4 编码。

## 消费链任务的自适应合并

原始 `execution.plan` 保持不变；正常读查询可在消费 Stage 首次提交前，将单输入物化分区按默认 64 MiB 目标合并为更少消费任务。支持最终逐行链读取 Narrow 输出，以及哈希键/分组键一致的单 Hash 输入聚合。该聚合后必须是到最终结果的单一路径、无新 Exchange 的逐行 Filter/Project，每级均为一对一 Narrow 读取；同步合并这些后续任务和生产者引用，确保每个合并结果只读取一次。聚合验收物化边界保留，因此普通聚合可减少 Shuffle 聚合任务及后续投影任务。复杂分支、一般多输入、表写入和后续重新分布不支持；双侧 Join 扩展如下。

双侧 Hash 等值 InnerJoin 也可合并：两侧统计必须属于同一查询计划，键类型和桶数相容，按两侧总字节共同分组，每个任务保持相同左右桶集合。Join 输入前只允许保留 Schema 的 Filter，Join 后仍要求同样的无分支纯逐行链；Join 阶段内的 Aggregate/Union、多 Join、非等值或 Broadcast 路径不进入该变换。此扩展不改变 Join 策略，也不进行倾斜拆分。

`result-coalescing.plan` 是每查询至多一份的不可变激活记录；v2 包含 query、原始计划 SHA256、消费 Stage、统计来源 Stage/generation、完整生产 Attempt 集合、目标字节及有效图，继续读取 v1 最终阶段记录。持久发布后才更新 Tracker/lifecycle 中整条未执行消费链的任务定义并派发；任一修改 Stage 有已预留轮次、选中或待交接输出时拒绝改定义。原输入在合并聚合处完整保留，后续纯逐行链改为读取合并生产者一次，不重新分桶。

双侧 Join 使用 v3，沿用 v2 第一侧记录，并在第一侧 Attempt 列表后保存第二侧 Stage/generation/Attempt 集合，再保存有效执行图。保存时须提供并重验两侧完整 Materialization；恢复分别从两组原选中回执聚合统计，再重放成对变换。缺少第二侧、来源不符或布局不匹配拒绝，不能用单源 v2 记录激活双源候选。记录 v1/v2 保持可读。

恢复先读取选中回执，以原始计划重新聚合统计和重放合并，核对记录中的有效图，再验证 Attempt 请求和来源。缺少回执、身份/基线不符、非法映射及尾随数据拒绝；未发布临时文件不授权合并请求。原生产输出后来失效时，旧回执仍可证明历史变换，不能授权数据复用；数据可用性、FetchFailed、输出重算和新请求绑定仍走既有路径。materialization generation 在每次执行中重建，跨重启核对依靠完整 Attempt 身份及回执，不能仅比较数字。

已发布映射在修复时保持不变，当前恢复不会再次优化布局；统计中的 plan_sha256 仍标识原始计划，读取有效布局还须核对激活记录。当前新增代码未编译、未运行验证。

### 运行时右侧广播读取（代码已接入，未验证）

物理 ExecutionPlan 的 Broadcast 端口允许引用 Hash Exchange，但每个消费任务必须完整覆盖该生产端口的所有 task/partition 块，仍拒绝缺块和重复块。Exchange 的输出布局不变；改变的是消费者读取规格。正常 Dataset→RDD 初始 lowering 的 Broadcast Exchange 契约不变。

正常 prepare 在倾斜候选不适用时尝试运行时右侧广播：双侧有效 Materialization 重验通过、普通单键等值 InnerJoin，Join 的两个输入只允许 Input/Filter，输出必须通过 Filter/Project/Aggregate 单子链依赖该 Join；拒绝 Union 和多个 Join。右侧所消费端口的已存储字节默认最多 8 MiB、最多 100000 行，字节乘消费任务数最多 64 MiB；Parquet 元数据和空块同样计字节，不能用压缩字节代表实际 hash table 内存。左侧原任务/桶读取不变，右侧每任务读取全部块，不合并输出任务，所以后续任务 ID/依赖不变。广播转换仅在两个以上消费者时启用，证明与任务合并资格分开；可保留阶段内聚合、输出 Exchange 和任意已有下游拓扑，不改变它们的任务、Schema、聚合阶段或验收。每任务输入及全图元数据超限时放弃候选，继续原布局。

同一 result-coalescing.plan 新增 v4，沿用双侧绑定格式，在原计划摘要后加入 quoted broadcast_right，再保存 consumer/父 Stage/generation/阈值/完整选中 Attempt 及有效计划。保存与恢复调用同一纯转换逐编码重放，不能把 v3 合并记录解释为策略切换。旧 v1/v2/v3 可读。旧单记录限制已由后文有界版本链扩展，恢复固定记录布局；生产者失效后的读取使用当前选中 Attempt，历史回执只证明原决策。静态 Shuffle 参数提供初始物理布局，当前没有持久的 SQL 强制策略 hint。

### 最终 Join 的左侧倾斜块拆分（代码已接入，未验证）

物理计划 v6 增加读取种类 5=SkewProbe、6=SkewBuild，沿用 v5 的 range 字段布局。无倾斜读取时仍按原规则编码 v1–v5，旧版读取器明确拒绝 v6。该读取契约当前仅允许无 Aggregate/Union、单个等值 InnerJoin 的最终 LocalPlan Stage，输入到 Join 只允许保留键的 Filter；两个 Hash Exchange 桶域/键类型相同，每任务只处理一个桶，输出为 Single partition 0。普通 Shuffle 仍禁止跨任务拆桶。

SkewProbe 在全 Stage 覆盖所有左生产块且每块只读一次；每个任务的 SkewBuild 必须读取该桶全部右生产块，同任务两侧桶号一致。校验不枚举笛卡尔行对，而以左块唯一归属与右桶完整复制证明每个原匹配行对只出现一次。禁止通过这条规则拆聚合，后续 Exchange/聚合必须另有读取重映射与再聚合证明。

正常 AQE 准备顺序改为可用的最终 Join 倾斜拆分、右侧广播、成对合并。按左桶存储字节的较低中位数检测热点，桶字节须同时超过默认 64 MiB 目标及中位数的四倍。热点左块按生产 task ID 形成目标大小的连续完整块组，不重复全块充当范围拆分；不可拆的单块保持原组。右桶额外复制总量 <=64 MiB；每任务/全图输入、输出块和任务数量均受原元数据上限控制，超过则不采用候选。第一子任务保留原 task ID，额外任务使用大于原最大 task ID 的新值；未派发阶段按完整新任务集合交接。

同一 AQE journal v5 保存 quoted skew_left 和双侧 generation/选中 Attempt，重放同一拆分规则并逐编码核对。历史回执只证明原决策，修复继续绑定当前生产者。复制侧走原 Remote v7 摘要及 Worker payload 缓存，不增加新的选中输出权威。当前不处理右侧/双侧拆分、单块行组细分、下游引用重映射、聚合再汇总或每查询多次激活。

### 右侧与双侧倾斜配对（代码已接入，未验证）

当前正常准备回调使用配对拆分：左右分别按固定块字节、中位数四倍与目标（默认 64 MiB）识别热点、按生产 task ID 形成块组，然后对同桶左右组生成全部组合；单侧热点时另一侧只有一组。终态 Join、无 Aggregate/输出 Exchange、每任务单桶等边界不变。额外复制按 left_bytes*(right_groups-1)+right_bytes*(left_groups-1) 计，整个候选最多 256 MiB；组合数、任务/输入/输出块增量沿用元数据上限，超限不采用。

物理 v7 增加 7=SkewPairLeft、8=SkewPairRight（沿用 range 布局）。公共校验要求双侧块全覆盖；相同左组可因不同右组重复读取，但不同左组之间不得共享左块。对每个左组，其所有任务的右块集合须互斥且并集恰好为对应右桶；因此每个生产块对恰好出现一次，不在校验器内逐行或展开所有块对。两侧都可使用原摘要/缓存契约降低实际重复传输，逻辑复制成本与缓存命中后的网络成本分别表达。

AQE journal v6 保存 skew_pair 类型并重放配对规则；保留 v5/skew_left 的原左侧算法、64 MiB 额外复制门槛和原右侧输入序列，以继续重放历史 v6 物理计划。旧物理 v1–v6、AQE v1–v5 可读，新配对记录生成物理 v7。该增量仍不证明实际运行、NULL/精度/故障恢复组合或性能。

### 倾斜生产任务与直接消费者重映射（代码已接入，未验证）

当前准备回调采用 split_skew_join_with_consumers，可拆分未派发的非最终 Join，并保留 Single 或原 Hash 输出布局；Join 片段仍禁止阶段内 Aggregate/Union，不拆聚合算子本身。新任务分别发布完整原输出端口/桶域，映射记录 old producer task → 全部子任务。对每个直接消费者，将其每个旧生产引用替换成这些子任务的相同 port/partition 引用，并展开原输入端口索引；消费者任务 ID、算子、输出、其他来源及依赖 Stage 集合不变。只把实际增加引用的消费者加入 revised_stages，全部必须未派发。

这不是把各子任务的局部聚合结果拼接：拆分 Join 输出仍是原行袋，后续 Aggregate 在原消费任务里先收齐对应子任务的完整行，再按原定义计算。Narrow、Gather、Shuffle、Broadcast 读取沿原规格组合；Hash 生产者的新子任务都发布全部输出桶，下游同桶读取展开全部子任务，因此原分组归属与验收边界不变。直接消费者输出任务集合不变，更远下游无需重写。输入/输出块增加仍纳入全图上限，消费者超每任务/全图输入预算则不采用候选。

非最终或带输出 Exchange 的配对读取保存为物理计划 v8；字段沿 v7，旧 v7 明确拒绝这类非最终语义。原终态配对仍可编码 v7，左侧历史布局 v6 不变。AQE journal v7/skew_consumers 持久绑定双侧证明并重放原引用→子引用展开，仍重验所有 revised_stages。v5/v6 journal 继续按其原终态算法重放，不用新消费者策略解释旧记录。写表模式仍不进入 AQE，本片不新增表写入改写或融合聚合的拆分/再聚合。

### 扫描大小与期望并行度配置（代码已接入，未验证）

ScanPlanningOptions 由 master 规划层拥有：max_partition_bytes 默认 128 MiB（必须大于 0），open_cost_bytes 默认 4 MiB（可为 0），minimum_partitions 默认 0（关闭按并行度推导，最大 10000）。LogicalPlan、旧/新 BoundPlan、CLI compile_sql 共用，PG 正常提交由 master 的固定解析/规划回调应用；不在公共 BoundPlan wire 中增加物理参数。

指定 minimum_partitions 后，每个固定来源独立汇总已知文件/对象的 stored bytes + 每文件打开开销，用 total/minimum 的整数商作为并行度目标，再取 min(max_bytes,max(1,open_cost,quotient))。缺失任一文件大小或总量溢出时回退 max_bytes，未知大小不按 0 处理。空来源不虚构多个空任务。此方向参照固定 [Spark FilePartition.maxSplitBytes](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala)，未实现 Spark 的 maxPartitionNum 二次重分组或动态 Worker 并行度默认值。

同一来源的推导目标用于完整文件分组和已有 Parquet 行组范围；仍受行组不可再拆、元数据预算及字段碰撞等回退限制。来源适配当前仍主要为 >=128 MiB 文件收集行组，较小目标不代表较小文件一定有拆分元数据。目标是提示，超大不可拆文件单独成任务，不重复全文件扫描填足期望数。配置不改变 Shuffle 桶数，也不代表 RPC 下载字节上限（本地来源范围仍完整传输）。

`sql`/`explain` 与 `coordinator-serve` 支持 `--scan-max-bytes`、`--scan-open-cost-bytes`、`--scan-min-partitions`，启动/规划前校验。非默认配置及各来源推导目标进入物理计划 strategy_reason；恢复使用已保存的实际分组/范围，不按新配置重新 lowering。

### 多阶段 AQE 的有界版本链（代码已接入，未验证）

正常查询不再在第一次改写后关闭全部 AQE。每个 Stage 仍只在首次依赖就绪时尝试一次，且所有 revised_stages 必须未派发；后续阶段可以基于前一步有效图和新物化继续改写。第一条 result-coalescing.plan 保留 v1–v7 原格式，后续发布到 adaptive-revisions/1.plan、2.plan…，文件连续、不可覆盖，最多 63 条追加（共 64 次），单文件最多 32 MiB、全部记录最多 64 MiB。达到追加预算返回不采用候选，继续当前图。

追加外层 CSPARK_ADAPTIVE_REVISION 1 保存 query、原 execution.plan 摘要、前一条记录摘要、改写前有效计划的规范编码摘要，以及带原双侧/单侧证明的内层决策。写入前先重放完整已提交前缀并核对当前图；创建记录目录后先同步父目录，随后按原不可变发布同步文件和目录，再交接缓存与生命周期。恢复从原计划按序重放，每步用当时有效图及相应历史选中回执重验统计、读规格和转换，最终图再用于所有请求/输出恢复核对。缺号、孤立链、断摘要、缺回执、尾部篡改均拒绝；未发布 tmp 与严格识别的发布暂存文件不授权任务。

运行时保留物化清单的历史证明副本（最多 100000 清单、编码字节 64 MiB），不扫描仍可能写入的 tasks 目录来补齐证明，也不以副本解析实际输入。副本只供已提交前缀和新决策核对，真正的读取/失效/选择仍归 Tracker；恢复必须来自磁盘回执。回执索引按完整 Attempt 身份查找，拒绝重复身份。资源上限不等同精确进程内存或磁盘硬配额。

恢复只重放已提交版本，不新选 AQE；表写入模式仍跳过 AQE。此实现参考固定 [Spark AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala) 在阶段完成后使用有效物化统计继续优化剩余计划的职责，不承诺 Spark 成本模型、逻辑重优化或全部规则兼容。

## 右广播 Nested Loop

`RelationalImplementation::BroadcastNestedLoopJoin` 在无等值键时选择左 Preserve/右 Broadcast。无谓词关系在 adapter 已明确为 NestedLoopJoin；带谓词 InnerJoin 保留原有有界重关联机会，后备实现只改任务片段 kind 并提升 LocalPlan v4。逻辑字段到 Dataset/RDD/Stage/片段的关联继续验证两侧坐标，原有 equi Join 校验不被放宽。

RDD 与保存计划同时检查右端口读取种类，复用完整 Broadcast 读取证明；左侧必须存在非广播归属。现有 AQE 合并/Hash Join 改写未证明此形状时拒绝改写，保留原计划；不将无键连接冒充 Hash Join。Worker 复用现有 Task、Attempt、原生绑定和发布流程。实际 TPC-DS、空/重复/NULL 及 malformed 读取验证见[记录](../work-items/architecture-evolution.md#nested-loop-slice)。

## 外连接与 Anti 的完整匹配域

LocalPlan v5 的 LEFT/左 Anti 初版保留左分区，右侧完整 Broadcast；RIGHT/FULL/右 Anti 初版 Gather 双侧到单任务。RDD 和保存 ExecutionPlan 拒绝把这些输入替换成不完整 Narrow/分桶读取；FULL 等全局作用域也拒绝多任务。左右未匹配行的输出归属由该域确定，Worker 负责域内原生匹配和 NULL 补齐；没有新 scheduler、状态机或共享结果 producer。

连接字段来源链接仍保留，但 NULL 扩宽侧的列不能从源键继承 Hash 分布证明。现有 InnerJoin/AQE 规则在无外连接证明时保持原图。PG RIGHT_ANTI 在 Worker 原生树中换向为 ANTI，原公共条件的表绑定与输出身份不变。实际范围、75 个真实 Worker 行袋组合、PG ON/WHERE 和常量槽以及原始 TPC-DS 见[唯一记录](../work-items/architecture-evolution.md#outer-join-slice)。

## 集合运算完整输入域

LocalPlan v6 的 INTERSECT/EXCEPT（含 ALL）先双 Gather 到一个 Task；两侧必须各读完整生产者集合，结果只发布一次。持久计划与 RDD 校验拒绝不完整 Narrow/Shuffle 输入或多个全局计算任务；现有 coalesce/Hash Join AQE 缺少相应证明，保守拒绝这些新节点。沿用原 Snapshot、Attempt、端口与结果发布/恢复机制，未新增状态格式或共享计算。保存计划 roundtrip 和真实 Worker 结果证据见[本批记录](../work-items/architecture-evolution.md#set-operations-slice)。

## 整分区窗口完整域

LocalPlan v7 WindowAggregate 先 Gather 全部输入到单 Task，任务内按分区键计算完整 frame 并逐行追加结果。RDD/保存计划拒绝局部分桶、Narrow 替代完整读取或多任务全局计算。原字段前缀身份保留，分区表达式不是输出投影；结果列无原输入身份别名。现有 Hash Join/分组合并 AQE 缺少窗口证明，保守拒绝新形状。沿用原端口、发布与恢复格式；本批 roundtrip 不替代专用故障重放验收。

## RANK 完整 peer 域

v9 WindowRank 共用现有窗口的单 Task/完整 Gather 校验，避免局部分区排名冒充全局或完整逻辑分区排名。保留 child 字段来源，追加结果无输入字段别名；既有 Hash Join/coalesce AQE 保守拒绝新形状。所有排名先在完整输入域计算，再过滤，不能将一个排名的短路条件用于删除另一个排名的输入。未新增恢复状态；持久 roundtrip 不替代独立崩溃重放证明。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，偏移/GROUPS/EXCLUDE 仍拒绝。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](../reference/sql-semantics.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。混合排名/聚合的同一 spec、NTILE/PERCENT_RANK、偏移/GROUPS/EXCLUDE 仍拒绝；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集与标量子查询的公共契约方案为待讨论，尚未实现。

<a id="range-shuffle-v12"></a>
## Hash/Range 分布与保存格式 v12（当前实现）

DatasetInput 追加 Range，RDDDependency 追加 RangeExchange，ExecutionPlan 的 ExchangeKind 追加 Range=3；对应输出布局为 Range=2。Range 与 Hash 同样有固定桶数、稳定键字段、完整生产者块和唯一消费归属，但 Range 键是已计算的 BIGINT 桶号，Writer 直接路由。普通 Hash 的私有组合键使用 LocalPlan v38；RangeBucket 与 PartitionSort 使用 v39。

保存格式按需提升到 v12，在已有 v11 可选表用途/v10 Task 片段布局中保存新枚举；v1–v11 原字节读取保留。不是将旧 Hash 值解释成范围号。Task v5、Result v2/v3、Remote v7 的交接见[任务协议](../reference/protocols/task.md)。

分区窗口及等值外/Semi/Anti Join 现在可读 Hash 完整等价域；集合运算按完整行 Hash；分组集分支按各 set 的真实键 Hash，空总计可复用 scalar partial/merge。持久执行图沿私有 Project 和 Narrow 来源核对键及桶归属，原始谓词、字段身份及袋语义保持。无分区窗口、非等值外连接、Mark 全局 NULL 域及不能合并的无键聚合仍保留完整输入策略。

末端 Sort（可仅后接 Project/Filter）先固定共享输入，再以共用全局 min/max 界生成单调 RangeBucket，按范围 Shuffle 后在各 Task 原生排序。首键相等的行不跨桶，因此完整次级键只在桶内排序即可得到全局有序结果。任务数组必须严格按范围编号排列、每 Task 读取自己的完整范围；方向、NULL 规则、规范片段和桶覆盖重验。未经证明的 per-Task 片段变更或 AQE 改写拒绝。PG 保持分区顺序；CLI 单线程保序拼接已排序文件，不做全量再排序。

当前边界不是采样分位点，浮点/DECIMAL 精度折叠、长文本共同前缀及倾斜可能集中到少数范围，不构成负载均衡或性能保证。有限 TopK 保持候选裁剪；内部排序/Limit、共享排序和宽度/证明预算不足仍保守回退。完整映射、失败与最终验证见[交付记录](../work-items/shuffle-distribution.md)。
