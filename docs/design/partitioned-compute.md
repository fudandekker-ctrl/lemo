# 分区计算内核

状态：2026-10-22 用户授权并实施；核心 API 已接入，最终验证见 work-items/F01-result.md。

## 目标与边界

在 PG 公共计划和现有执行协议之间建立分区数据集及依赖表示。扫描、全局聚合和分组聚合先接入；保留原生路径、DuckDB 计算、固定快照、任务重试与提交机制。不新增 SQL、Join/Sort 算法或 AQE 策略，不照搬 Spark 的用户 RDD API。

PG 输出通过适配层进入自有物理计划，不将 PG 内部对象或节点内算法直接作为分布式契约。节点内片段由 DuckDB 执行；数据集定义描述片段的输入分区、输出分布与依赖，Stage/Task 是其执行展开结果。

## 当前代码与缺口

- `include/cspark/plan.hpp`：ExecutionPlan 已保存快照、Stage、Task 和 ProducerPartition；依赖已经能引用精确生产任务与输出桶，但查询级 partition_count/rule 无法独立描述每个 Exchange。
- `src/bound_aggregation.cpp`：将 PG 聚合直接展开为 map/merge/project 三个 Stage。分布意图与具体任务布线混在一起，尚无可复用的数据集定义。
- `src/plan.cpp`：验证图、Schema 和生产分区；消费者输出分区必须等于输入桶的规则，限制一个 Task 合并读取多个物理桶。
- `src/network_coordinator.cpp`：已有已选 Attempt、Coordinator 镜像、上游修复与恢复检查。执行定义和可变 Selected 状态已经部分分离，应复用这些机制。
- `include/cspark/task.hpp`：ResultManifest 每个物理输出已经包含 rows/bytes。现有查询结束后统计不能替代运行中 Exchange 的物化状态。

## 定义层

PartitionedDataset 是不可变的计算定义：稳定 ID、输出 Schema、分布/排序属性、分区定义、依赖和节点内计算片段。它不保存 Worker、Attempt 或成功状态。

`dataset_properties` 返回执行框架实际保证的输出属性：HashProject 为 DuckDB 1.4.3 Hash 分布、单输出为 Single，其余为 Unknown；排序属性为空，明确不保证顺序。任意 SQL 片段不能凭输入分布获得输出 Hash 保证。HashExchange 依赖要求 HashProject 生产者，Gather 要求一个消费者，Narrow 要求一对一分区。当前每个查询使用一个物理桶数，支持多个依赖边界；不同 Exchange 独立桶数和重新 Shuffle 属于后续扩展，当前不能声明已支持。

分区身份至少区分 dataset/producer partition 与 Exchange bucket。不同 map Task 产生的相同 bucket 是不同物理块；读取某个 hash bucket 需要收集所有 map 的相应块。

依赖分为：

1. Source：固定文件、对象或有 Schema 的空源，保持原始快照。
2. Narrow：明确父分区映射；不要求重新分布。当前可以保留物化屏障，不承诺流水线融合。
3. Exchange：明确 Hash/Gather 分布、生产者集合与消费者读取集合。物理桶数与消费者 Task 数分别表达。

Compute 是可信节点内片段及输入/输出 Schema，执行入口接收分区输入和执行上下文。它复用现有 TaskOperation/local_sql，不引入任意回调的跨进程序列化。

## 运行层

运行状态与定义分离：query、dataset、materialization generation、生产者 Task、已选 Attempt、物理块位置及 rows/bytes。

Exchange 就绪要求本代所有预期生产者都有完整且已验证的已选输出。零行桶仍是有效输出；没有结果与空结果不可混淆。失败 Attempt 的统计不计入有效数据规模。

生产者输出失效时撤销该代就绪状态；修复复用现有精确 lineage 与 attempt 预算。不能把失效物化的统计交给下游重新规划。当前执行仍采用 Stage 屏障；不引入执行中下游撤回和推测执行。

下游 ReadPartitionSpec 显式列出读取的物理桶集合；验证桶覆盖、重复、范围和生产者完整性。合并读取只适用于对应算子允许的分布，不能把任意桶合并后仍宣称满足原 Hash 分区要求。

## 聚合贯通

扫描：Source → 节点内扫描/投影数据集。

全局聚合：Source → partial 数据集 → Gather → merge 数据集 → Narrow → HAVING/project。

分组聚合：Source → partial 数据集 → Hash Exchange(group key) → merge 数据集 → Narrow → HAVING/project。

保留 merge 与 HAVING/project 之间屏障，避免过滤或列裁剪掩盖必须报告的聚合溢出。

## AQE 接入

本阶段交付已提交物化及统计视图、独立下游读取分区集合，不实现策略或成本模型。未来 AQE 消费已就绪 Exchange 的版本化统计，只替换尚未执行的下游定义；固定快照、已提交物理块身份和数据语义保持一致。

## 实施与验收顺序

1. 增加独立数据集/依赖/分布定义与验证，提供到现有 ExecutionPlan 的确定性展开。
2. 扫描及 PG 聚合改用定义层构造，保留既有执行入口和恢复协议。
3. 增加已选物化状态及运行时分区统计，接入现有 Coordinator 的选择与修复节点。
4. 增加受验证的读取分区集合，验证多个物理桶由较少下游 Task 消费的执行能力；不自动决定合并。
5. 聚焦验证错误图、空分区、重复/失败 Attempt、输出丢失、真实 Worker 失败及聚合结果；最终版本一次范围匹配完整回归，本地提交不 push。

若实施需要大幅替换调度器或改变持久恢复协议，先记录原因、兼容影响并重新确定切片；当前设计优先增加可组合定义层和复用运行机制。

## 实现映射与兼容边界

- `include/cspark/dataset.hpp`、`src/dataset.cpp`：Source/Narrow/HashExchange/Gather、Compute 片段及分区依赖验证，展开到已有 ExecutionPlan。一个数据集当前对应一个 Stage；窄依赖保持物化屏障，不承诺流水线融合。
- `src/logical.cpp`：原生扫描/聚合和旧 PG 路径接入；`src/bound_aggregation.cpp`：PG 多聚合接入。`src/bound_plan.cpp` 保留全局 SUM 的空输入和溢出检查。
- `include/cspark/plan.hpp`：Stage 保存 dataset_input，dataset ID 等于 Stage ID，DatasetPartition ID 等于 Task ID；producer 引用保存物理块身份，尚未绑定 Attempt。
- `src/plan_codec.cpp`：包含数据集元信息或显式读取集合的执行计划使用 v2；无新字段的旧计划仍写 v1；读 v1/v2。v2 重新验证依赖和分区覆盖。旧二进制不能恢复 v2，必须使用本版本。Worker Task/RPC 协议未改变，未替换调度器。
- `include/cspark/materialization.hpp`、`src/materialization.cpp`：完整已选输出、逐块 rows/bytes、generation、精确 Attempt 失效、重复提交幂等与过期 Attempt 拒绝；版本为单次 Coordinator 执行生命周期内的版本，恢复后重新构建。
- `src/network_coordinator.cpp`：在下游请求构造前要求父数据集就绪；Stage 完成、生产者输出丢失及修复时更新物化状态。WriteTable 为已有独立事务发布边界，不在 Exchange 状态 API 中。
- `materializations.log` 为运行历史，不参与恢复。日志从可信选择证据重建，结束标记 closed，不能将历史 ready 当作查询结束后仍可读取的数据。

查询级追踪入口：PG export/public bound plan → ExecutionPlan 中 dataset/stage/task/producer 引用 → tasks 中 reservation/request/selected/invalidated → materializations.log 的已选 Attempt 与分区统计 → 最终 publication。最终查询统计仍保持原来的 published_query_only 语义。

## 验证入口

`dataset` 覆盖图展开、分布属性、缺失/重复/错误块、Hash 桶不可拆给多个消费者、旧格式与 v2 往返、重复提交、过期失效、物化版本和计数。

`bound_aggregation_network` 增加真实 Worker 上 4 桶→2 Task→窄依赖投影、删除 Worker 和 Coordinator 上同一块后的生产者重算、generation 变化与 bag 结果对比；原有 NULL/空输入/溢出/Worker 死亡继续覆盖。

`network_cluster` 保留原有镜像回退、级联重算、共享生产者、最终输出丢失、重试上限、取消与清理；PG/Catalog 测试证明前端及固定快照链路没有回退。最终结果和未验证范围见 F01 交付记录。
