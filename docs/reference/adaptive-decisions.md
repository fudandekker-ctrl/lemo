# 查询自适应决策与验收

**本地评估已收尾。** [参数表](query-parameters.md)的 97 项均已按各自范围验收，含退役项和内部规则。[15 项自适应决策](#decisions)均保留现状。当前没有评估中或待验收的决策，本轮未新增自动选型算法。[B01 关闭 AQE 时 Q64 规划失败](#b01) 已修复并复验，单列为正确性修复。[百万行复测](#first-release)仍支持查询分区数默认值 2。保留现有自动规则、手动覆盖和关闭路径。

**何时重开。** 本轮不再重复小样本计时或交换构建侧。远端环境就绪后，可按[正式流程](../testing/runner.md#nightly-测试与显式归档)用 SF10 全部 99 条 SQL 建立基线，先核对结果，再按反复出现的慢查询定位阶段、任务和资源瓶颈。这是后续验证计划，本轮没有远端结论。一次只重开有对应证据的一项。

- [D10 广播准入](#adaptive-broadcast) 的局部任务改善未稳定转化为整个动作的收益。真实负载出现持续的结果任务长尾时，再把新增广播阶段的开销计入对照。
- [D11 倾斜拆分](#skew-join) 可以降低单任务输入，也会增加重复读取。[提交前统计核查](#d11-statistics)明确了可计算的代价。默认门槛下出现持续热点且有可拆的 Map 边界时，再比较端到端耗时、峰值资源和重复读取量。

本页由查询规划、执行与资源模块共同维护，回答哪些选择值得随输入变化、依据是什么、何时可以交付。维护单位是决策，一个决策可以关联多个[查询参数](query-parameters.md)。先判断现有规则能否满足需求，再决定是否增加能力。

[本地基线](#baseline) · [B01 复验](#b01) · [候选清单](#decisions) · [D01](#first) · [Exchange 估算台账](#exchange-estimation) · [D02](#row-groups) · [D03](#packing) · [D04](#join-budget) · [D05](#initial-broadcast) · [D06](#aggregate-stages) · [D07](#dpp-cost) · [D08](#scan-runtime-filter) · [D09](#shuffle-coalescing) · [D10](#adaptive-broadcast) · [D11](#skew-join) · [D12](#rebalance-split) · [D13](#local-read) · [D14](#batch-fetch) · [D15](#worker-admission) · [上游依据](#sources) · [单项验收](#acceptance)

<a id="baseline"></a>
## 修复前的本地正确性基线

`cbc87c334249b7af1cb15d67665900c1555fb3a5`，macOS arm64，单机 10 个逻辑 CPU、16 GiB 内存，PG 常驻入口、双 Worker，默认查询分区数 2。沿用[本地 TPC-DS 入口](../testing/runner.md#本地-tpc-ds-功能观测)，SF 0.01，24 张表共 278,020 行，源 Parquet 共 7,256,010 字节。两次独立启动，按 Q01–Q99 顺序各一轮，先开后关，无单独预热，未开启 trace，SQL、任务和准入各 60 秒。背景负载与缓存未隔离。

| AQE | 严格对照 DuckDB 2.0.0 | 成功查询返回 | 共同成功的 98 条请求耗时合计 / 中位数 / P95 | Runner 报告 ID |
|---|---|---|---|---|
| 开 | 99/99，90 条有序、9 条按袋一致 | 3,937 行，27 条为空 | 85.488 / 0.652 / 2.189 秒 | `20261221T035828Z-c0665de9` |
| 关 | 98/99，89 条有序、9 条按袋一致，Q64 被拒绝 | 3,937 行，26 条为空 | 71.786 / 0.573 / 1.782 秒 | `20261221T040247Z-7dfaacb5` |

两组共同成功的输出文件逐一相同。Q64 单列，未混入耗时对照。计时取 [client.query 前后的 request_seconds](../../scripts/tpcds_baseline.py)，包含客户端等待与结果接收，另行执行的编译检查和参考查询不计入。P95 为 98 条不同 SQL 从小到大第 94 个值，不能代表同一 SQL 重复执行的波动。未测命中率、关键路径、峰值与 spill，不能据此归因、调整 AQE 默认值或外推集群性能。

**复现与来源。** 使用 `LEMO_TPCDS_REQUIRE_MATCH=1`，显式指定 `LEMO_TPCDS_QUERIES` 为包含 q01.sql 至 q99.sql 的只读目录。本机扩展有 20 条与[固定清单](../../scripts/tpcds/query-manifest.json)不同，首次检查在执行前拒绝。使用 [DuckDB v1.4.3 原文](https://github.com/duckdb/duckdb/tree/v1.4.3/extension/tpcds/dsdgen/queries)补齐并核对全部摘要。第二组以 `LEMO_TPCDS_DATASET` 指向首组数据目录。两组 manifest、lemo 和 PG 模块 SHA-256 前 12 位依次为 `8a362581477e`、`ba7205f415f3`、`7739403e34fd`。逐查询记录为 `runs/tpcds-local-{ayggg7hk,6fi1eccj}/observation/report.json`，依次对应开和关。

<a id="b01"></a>
## B01　关闭 AQE 时 Q64 规划失败

**修复范围。** 基线与主干 `20dba0710` 均在关闭 AQE 时复现。PG 编译成功，Master 在规划阶段报 `0A000`。[分组布局校验](../../modules/query/plan/src/typed_execution.cpp)要求实际分组键能回溯至完整的 Hash 分布。原版 Q64 在本数据上返回空集，另用非空输入验证分组结果。

| 暴露位置 | 问题与处理 |
|---|---|
| Stage 94，局部 Sort，没有列来源记录 | 有序广播 Join 的核心请求了分区证明，后接的局部 Sort 没有同步请求。现在沿用既有按绑定列核验的排序编码，未要求证明时不额外生成 |
| 补齐 Sort 后的 Stage 51，广播 Join | 规划时可用构建侧等值键代替探测侧路由键，原生片段却只认证探测侧来源。原生读取规划器停用该扩展，保留探测侧分布，构建侧分组可能增加一次 Shuffle。详见[原生读取的分区证明](spark-plan.md#broadcasthashjoinexec-与-hashedrelationbroadcastmode) |

**依据。** Spark 4.0.1 的 [SortExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala#L49-L56) 保留子分区，[BroadcastHashJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala#L72-L81) 允许关闭等值分区扩展，[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L65-L82) 为未满足的分布补 Exchange。核对了 BroadcastJoinSuite 的探测侧 Hash 展开、PlannerSuite 的不兼容分布及 SortSuite 的排序用例入口，未运行上游测试。原生执行不新增等值证明能力，不跳过实际桶域检查。

**本地验收。** 基于 `20dba0710` 的修复制品（lemo `161180934801`、PG 模块 `94d7a49e086a`）沿用上述 SF 0.01 输入和严格比较，先关后开各一轮。关闭组 `20261221T044028Z-55793d04`、开启组 `20261221T044246Z-c000b6bb` 均为 99/99，90 条按序、9 条按袋匹配，两组输出文件逐一相同。原始记录分别为 `runs/tpcds-local-hwcqndnx/observation/report.json` 和 `runs/tpcds-local-1qr70mxu/observation/report.json`。只用于正确性判断。

[双 Worker 对照](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)（`native_sort_merge_join_rdd_execution`，`20261221T044606Z-53a20b0b`）用含 NULL 和重复键的输入执行四分区 Sort Merge Join、广播 Join、分组计数。按探测侧键分组保留两个 Hash Exchange，按构建侧键分组需要三个。各执行两次，以 DuckDB 双向 EXCEPT ALL 检查结果，并要求篡改桶数后拒绝计划。

<a id="decisions"></a>
## 哪些决策值得自适应

编号代表一个可独立关闭、验证和回退的决策。按决策发生的时间分组，行序不代表收益排名。参数编号、合法值、内部或公开范围统一查[参数表](query-parameters.md)。下表“已有”说明现有行为，评价只针对下一步。已有规则先评估是否足够，允许结论为保留现状。

| 编号与决策 | 已有行为与判断 | 何时可能值得调整 | 独立验收重点 |
|---|---|---|---|
| **D01 初始 Shuffle 分区数** | H01、H02、A18 共用起点。**保留现状**，详见[对照与重开条件](#first) | 首次 Exchange 前比较可信的输入估算、目标字节与可调度容量 | 固定扫描和 Join 策略，核对实际初始桶、最终读分区、空桶和长尾 |
| D02 扫描行组切分 | S01、S03 [保留现状](#row-groups) | 文件少、行组大小悬殊时，观察可切边界与任务耗时 | 单行组、缺失元数据、超大组不强切，核对全部行及任务启动成本 |
| D03 小文件合并 | S02–S04 [保留现状](#packing) | 打开文件耗时占比高且可重复时，区分存储和文件大小 | 同一文件集固定切分，核对重复路径、未知大小、打开次数与尾延迟 |
| D04 Join 顺序搜索 | O03、O14–O16、O26–O27 [保留现状](#join-budget) | 多表查询中规划时间明显或中间结果膨胀且统计可信 | 逐项固定物理策略，对照规划耗时、中间行数和端到端耗时，保留提示和语义限制 |
| D05 初始广播选择 | P01–P04 [保留现状](#initial-broadcast) | 规划时估算与可用预算不匹配，或广播复制代价高 | 区分显式策略、未知大小和非等值限制，核对副本总量、峰值和失败路径 |
| D06 聚合阶段 | P07 [保留现状](#aggregate-stages)，[Bloom 成本对照](#d06-bloom-cost)未达到切换门槛 | 输入行数、分组基数及状态宽度可估时比较传输和计算 | 高低基数、空输入、NULL、溢出，不能用不合法的 Complete 计划作回退 |
| D07 动态分区裁剪 | S05–S10 [保留现状](#dpp-cost) | 实际跳过文件的成本能否覆盖过滤准备与等待 | 固定快照，对照复用、独立作业、统计缺失、未裁剪结果 |
| D08 扫描运行时过滤 | O12 [保留现状](#scan-runtime-filter) | 键域过大、过滤选择性低或到达过晚时可能放弃 | 测准备开销、扫描行数及到达时间。未就绪仍正确，保留 Join 最终判断，O18–O25 不等于已有原生 Bloom |
| D09 Shuffle 读分区合并 | A02、A07–A10 [保留现状](#shuffle-coalescing) | 小任务过多或合并后并行度过低 | 固定初始桶数，核对兼容组、空输入、读域覆盖、任务数和最长任务 |
| D10 物化后 Join 修订 | A03、A11、A15、A17 [保留现状](#adaptive-broadcast) · [Release 复测](#d10-release) · [稀疏时序](#d10-timing) · [准入重选](#d10-admission) · [原因观测](#d10-reasons) · [本地许可重试](#d10-permit-retry) · [派发顺序](#d10-order) · [统计等待](#d10-wait) · [安装前统计](#d10-visibility) · [受控顺序验证](#d10-order-test) · [安装前复核设计](#d10-precommit) · [只读验证](#d10-review-test) · [规划资格](#d10-policy) · [输入绑定](#d10-input-binding) · [候选生命周期](#d10-lifecycle) · [生产观测设计](#d10-observation) · [提案结果](#d10-proposal) · [广播复核](#d10-summary) · [观测成本](#d10-observation-cost) · [自然顺序](#d10-natural) · [统计可见性](#d10-visibility) · [广播准入对照](#d10-admission-cost) · [等量匹配对照](#d10-matched-cost) · [规模对照](#d10-scale-cost) · [阶段拆解](#d10-stage-cost) · [匹配重复度](#d10-multiplicity) · [输出集中度](#d10-concentration) · [等块数对照](#d10-block-layout) | [已发布的 Map 统计](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)推翻初始估算 | 与 D05 分开，核对稀疏输入、保留侧、拒绝原因、实际安装及额外 Shuffle |
| D11 Join 倾斜拆分 | A04、A12、A13、A20 有[绝对与相对门槛](../../modules/query/execution/src/adaptive/optimize_skewed_join.cpp)。[保留现状](#skew-join) · [双侧热点计时](#d11-both-sides) · [单侧对照](#d11-side-cost) · [左右交换](#d11-direction-cost) · [固定规划构建侧](#d11-build-cost) · [物理计划重放](#d11-build-profile) · [反向重放](#d11-reverse-profile) · [块数与行数](#d11-block-rows) · [提交前统计](#d11-statistics) | 热点桶拖长尾且存在合法拆分边界 | 单热键、均匀、门槛相等、不可拆，量化复制增量，核对重复和外连接行 |
| D12 Rebalance 拆分 | A21、A22 限定来源。[保留现状](#rebalance-split) | 非 Join 的重平衡分区过大或碎片过多 | 区分来源与 D11，验证 Map 边界、碎片合并和输出分布 |
| D13 本地 Shuffle 读取 | A16 规划读取，H05 决定本机借用。[保留现状](#local-read) | 已知块位置且可减少下载时比较可用并行度 | 分别测计划修订和物理下载，覆盖失去本地副本、重试与读域不变 |
| D14 小块批量拉取 | H11 已限制相邻块、字节及许可。[保留现状](#batch-fetch) | 小块 RPC 成本高且接收预算充足 | 同源与跨源、许可不足、取消，核对单块回退、峰值和预算归还 |
| D15 Worker 并发准入 | R01–R03、E01–E05 定义容量与引擎边界。[保留现状](#worker-admission) | 队列时间、内存压力及临时存储同时可测时评估并发 | 固定硬上限，核对吞吐、尾延迟、公平性、取消和恢复，禁止在查询间改共享实例全局设置 |

**暂不作为自适应目标。** O01、O02、O10、O11 与 P05、P06 先沿用现有合法性与资格判断，出现可复现的成本反例再拆项。H06–H10、R03–R10 和引擎资源上限作为约束或运维策略，不能为了优化自行放宽。退役参数不重新开放，A05、A06 对应的配对拆分缺少生产安装路径。内部规则排除、强制应用及迭代保护不自动切换。

<a id="first"></a>
## D01 初始 Shuffle 分区数 · 保留现状

**现状。** [PG 入口](../../modules/frontend/postgres/src/pg/resident.c)把未指定值和显式 2 都落为同一个整数，[调用方](../../modules/frontend/postgres/src/pg/runtime.c)按值提交，[简单计划缓存](../../modules/frontend/postgres/src/pg/simple_plan.c)也比较这个数。[规划入口](../../modules/query/integration/src/native_read_planning.cpp)将其用于叶子默认并行度、小文件装箱、Join 选择和分布要求。实际 Exchange 可能因单分区要求或复用而与 H01 不同。[调度器](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)统计可调度的存活 Worker 总槽位，不能当作当前空闲槽位。[读分区合并](../../modules/query/execution/src/adaptive/coalesce_shuffle_partitions.cpp)发生在取得物化统计之后，不能靠合并恢复写出时缺失的并行度。

**首轮取舍。** 这批小聚合维持默认 2，保留现有显式设置和 AQE。没有一档更大的桶数达到预先设定的筛选条件。同一场景四轮至少三轮快于 2 桶且请求耗时中位数下降至少 10%，其他场景中位耗时回退不超过 5%，才值得进一步验证。最接近的均匀输入关 AQE、4 桶中位耗时降了 8.6%，仅一轮更快。首轮未测试 1 桶或大规模输入，不能推断 2 是全局最优值。

**实验条件。** [正式入口](../testing/runner.md#初始-shuffle-分区数对照)报告 `20261221T050751Z-db07bb78` 的 `pg_initial_shuffle_partitions` 六项通过。该轮 runner 自测另有 PG 覆盖率清单计数失败。基于 `3cfe358a4` 的 Debug 主程序 `161180934801`、PG 模块 `94d7a49e086a`，本机 macOS arm64、10 逻辑 CPU、16 GiB，双 Worker 各 2 槽、4 引擎线程、512,000,000 字节共享引擎预算。未独占主机，未控制页缓存。各场景分开生成确定性输入，比较仅限同行。每行固定同一 Iceberg 快照，关闭 S02，执行 [65,536 行按键计数与求和](../../scripts/initial_shuffle_partitions.py)，只改变 H01。均匀和约九成输入为同一键的热点场景各 4 个文件，小文件场景 16 个文件。每次结果与独立 Python 计数、求和预期相符。

每格依次记录 R1–R4 与中位数，单位毫秒。每档先预热一次，四轮交替次序，每档在每个位置各一次。诊断另跑一轮，不计入时间。末列定位本地 `runs/pg-resident-catalog-<后缀>/initial-shuffle.json`。

| 输入 · AQE | 2 桶 | 4 桶 | 8 桶 | 16 桶 | 目录后缀 |
|---|---|---|---|---|---|
| 均匀 · 关 | 255.5 / 246.5 / 239.6 / 180.7 → **243.0** | 258.5 / 198.9 / 245.6 / 186.6 → **222.2** | 224.3 / 262.8 / 253.0 / 218.3 → **238.7** | 261.5 / 257.8 / 330.1 / 292.3 → **276.9** | `3tpk8o2a` |
| 均匀 · 开 | 202.8 / 201.0 / 186.7 / 236.8 → **201.9** | 199.0 / 200.7 / 256.8 / 245.1 → **222.9** | 211.8 / 211.2 / 211.9 / 207.3 → **211.5** | 220.2 / 226.6 / 226.6 / 266.8 → **226.6** | `4kcpecx_` |
| 热点 · 关 | 191.1 / 192.9 / 190.9 / 237.7 → **192.0** | 199.9 / 201.3 / 259.6 / 195.2 → **200.6** | 219.1 / 218.1 / 230.4 / 245.7 → **224.8** | 272.2 / 261.0 / 264.8 / 297.8 → **268.5** | `ls6p613b` |
| 热点 · 开 | 198.5 / 200.5 / 199.5 / 183.1 → **199.0** | 198.1 / 217.8 / 207.2 / 245.7 → **212.5** | 212.7 / 260.1 / 215.2 / 246.3 → **230.7** | 222.9 / 252.2 / 222.8 / 291.2 → **237.6** | `yqmqjx73` |
| 小文件 · 关 | 311.8 / 316.1 / 323.4 / 323.6 → **319.8** | 325.0 / 351.6 / 354.0 / 302.1 → **338.3** | 449.8 / 365.0 / 376.1 / 408.2 → **392.2** | 442.1 / 507.0 / 430.4 / 414.2 → **436.3** | `exw9rquy` |
| 小文件 · 开 | 347.2 / 334.4 / 314.2 / 335.3 → **334.8** | 401.7 / 346.4 / 347.2 / 327.8 → **346.8** | 411.8 / 351.5 / 348.5 / 415.8 → **381.7** | 510.0 / 424.6 / 448.4 / 488.5 → **468.4** | `re2n3xec` |

**机制证据。** 每档诊断均见一个真实 Hash Exchange，4 或 16 个扫描任务与文件数一致，四档均读到全部桶的块。关闭 AQE 时最终读取任务数等于桶数，开启时均为 1。均匀输入和热点输入都先聚合成 1,028 行，小文件为 4,112 行。热点在局部聚合后已被压缩，不支持对倾斜 Shuffle 的结论。2 桶增至 16 桶，均匀输入写出 18,428 → 79,819 字节，小文件写出 73,449 → 319,275 字节。AQE 合并读取不能撤销已发生的写入。小文件开启 AQE 的单次诊断中最长 Task 从 11.6 增至 124.2 毫秒，缺少关键路径、峰值与 DuckDB spill 证据，不能将全部耗时变化归因于写出。

<a id="first-release"></a>
### 百万行 Release 复测

**决策。** 保留默认 2 和显式设置。按首轮门槛逐行比较，10 个场景中没有一个更大档位达到四轮三胜且中位耗时下降至少 10%。高基数开启 AQE 时，4 桶从 227.25 ms 降至 219.13 ms，降幅 3.57%，四轮只赢两轮。同一档在均匀输入关闭 AQE 时回退 5.77%。未调整默认值或新增算法。

**实验条件。** [正式入口](../testing/runner.md#初始-shuffle-分区数对照)报告 `20261221T115202Z-442c0707`，基于 `8fca78c56` 的本机 Release（-O3），主程序、PG 模块和[实验脚本](../../scripts/initial_shuffle_partitions.py)的 SHA-256 前缀依次为 `48866b151d95`、`a9109fdeb0a3`、`9ffcb5178126`。硬件、双 Worker 预算、禁用 S02、单会话、预热和四轮交替顺序同首轮。只在同行比较，不与 Debug 比速度。每行独立建表，同形状开关 AQE 的 Parquet 摘要一致。10 个用例各执行 4 次预热、16 次计时和 4 次独立诊断，全部通过结果检查。

新增两组各 1,048,576 行、4 个文件。金额序列相同，每个文件的前 257 个键各出现一次，其余键在低基数组重复使用另 257 个值，在高基数组全局唯一。对首轮 SQL 加 `HAVING count(*) = 4`，两组都返回相同的 257 行。每次按键核对计数与金额求和。高低基数会改变文件编码和扫描成本，不能把两组耗时差都归因于 Shuffle。

| 输入 · AQE | 2 桶 ms | 4 桶 ms | 8 桶 ms | 16 桶 ms | 诊断读取任务数（依次） | 目录后缀 |
|---|---:|---:|---:|---:|---|---|
| 低基数 · 关 | 181.85 | 186.79 | 204.10 | 232.66 | 2 / 4 / 8 / 16 | `h6fj9em_` |
| 低基数 · 开 | 187.68 | 190.29 | 199.31 | 201.71 | 1 / 1 / 1 / 1 | `aflckpi6` |
| 高基数 · 关 | 244.34 | 243.78 | 254.36 | 292.19 | 2 / 4 / 8 / 16 | `whh7pl8j` |
| 高基数 · 开 | 227.25 | 219.13 | 229.37 | 233.99 | 2 / 4 / 6 / 5 | `oq4lj0ln` |

表中耗时为关闭 trace 的客户端请求中位数。逐轮样本、计划、读取任务耗时和按块关联的读取字节见同一目录规则下的 `initial-shuffle.json` 和 `plan-*.txt`。本地报告目录的 `d01.html` 展开全部十组对照和诊断时间线。高基数开启 AQE 的 4 桶预热曾合并为 3 个读取任务，四次计时和诊断均为 4 个，不能把初始桶数当成实际并行度。

**诊断。** 低基数局部输出 2,056 行，高基数仍有 1,048,576 行。2 桶增至 16 桶，两组写出分别从 29,492 增至 92,196 B、从 9,542,866 增至 10,133,919 B。高基数关闭 AQE 时最长读取任务从 27.44 降至 9.70 ms，但请求中位耗时回退 19.59%。局部任务变短未带来端到端收益。双 Worker 合计 RSS 的采样峰值在低基数组为 187.7–196.8 MiB，高基数组为 345.7–363.8 MiB。每档诊断只有 2–3 次完整采样，均未观察到非零溢写文件，不能排除瞬时溢写。未测多查询竞争、跨机传输和 1 桶。

**重开条件。** [逻辑聚合估算](../../modules/query/catalyst/src/plans/logical/stats_estimation/aggregate_estimation.cpp)要求子计划行数和分组列计数统计，计算全局组数。同一个键可在多个扫描任务中各写一份局部结果。不能直接用全局组数、扫描输入行数或事后统计决定写出桶数。若有持续读取拖尾、空闲槽位或可复现的内存压力，先核对规划时可用的局部输出行数和状态宽度估算，在相同预算下补测并发代价。若收益可重复，先区分默认 2 与显式 2，未知估算沿用现有配置。不得复用数值 2 表示自动或新增第二个分区数名称。

**上游对照。** Spark 4.0.1 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L1339-L1362) 区分初始数与合并后分区。DuckDB 2.0.0 [RadixHTConfig](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/radix_partitioned_hashtable.cpp) 按线程选初始位数，外存分区考虑内存和页成本，核对了 `external_repartition_radix_grow.test_slow` 的低内存用例说明。这是算子内部机制。Doris 3.0.3-rc01 [Coordinator](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/qe/Coordinator.java#L1740-L1758) 区分并行配置与扫描实例，[CoordinatorTest](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/test/java/org/apache/doris/qe/CoordinatorTest.java#L91-L163) 在共置 Join 场景检查实例数受可用桶限制。只借鉴容量与工作量分开观察的做法，没有将实例数或引擎内部位数映射成 H01。

<a id="exchange-estimation"></a>
### D01 的 Exchange 估算台账

这里的编号是 D01 的交付步骤，不增加自适应决策总数。每次只推进一项。分开记录规划时已有事实、估计值、上界和物化后实测。未获得可靠估计时沿用 H01，显式分区数始终优先。

| 编号 | 目标 | 状态 | 判断与验收边界 |
|---|---|---|---|
| D01-E01 | 扫描列统计传递 | 已完成（本地旧 Catalog） | [本地 Iceberg 固定文件](scan-planning.md#显式来源列统计)按字段身份带入范围、NULL 数和可用 NDV。缺失保持未知，固定输入、分区选择和结果不变 |
| D01-E02 | 局部聚合输出行数 | 已完成（仅观测） | [固定扫描单整数键](optimizer-statistics.md#partial-group-rows)按实际任务分别给出精确值、点估计或上界。仅 trace 观测，不改变初始桶数 |
| D01-E03 | Exchange 写出字节 | 已完成（仅观测与实验） | [单键 Partial 后的 Hash Exchange](optimizer-statistics.md#partial-shuffle-bytes)记录存储宽度和非空块上界。离线估算编码与分块成本，不驱动决策 |
| D01-E04 | 对照估计与实测 | 已完成（本地单 Exchange） | [单 Hash Exchange 自动对照](../testing/runner.md#初始-shuffle-分区数对照)核对有效物化代际，记录覆盖率、误差、回退原因和估算耗时。运行后数据只用于验证 |
| D01-E05 | 初始分区数推导 | 等待证据 | 前置估算质量达标后再评估。先区分默认和显式 2，复用上面的收益与回退门槛 |

**立项依据。** 离线核对百万行复测报告中全部 10 个场景的 64 份 Parquet 文件，键列都有标记为精确的上下界和 NULL 数，均未写 NDV。两组百万行输入的文件大小相差 2.46 倍，2 桶写出量相差约 324 倍。本批无 NULL、每个文件独立扫描，逐文件取行数与整数范围跨度（含端点）中的较小值再求和，恰好等于局部输出行数。稀疏键可能使这个上界远高于实际组数，尚未用作估计。

**D01-E01 实现边界。** DuckDB 2.0.0 的 [Parquet 元信息实现](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_metadata.cpp)分别暴露端点精确性、NULL 数及可选 NDV，参考[上游测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/copy/parquet/parquet_metadata.test)。沿用 Lemo 已有页脚解析和证据规则，单独保留逐文件事实，不改全表列范围、CBO 开关、Exchange 选择或 AQE。未运行上游测试。

**D01-E01 验收。** 在 `e848ba608` 基础上的 Release 候选，主程序、PG 模块和实验脚本 SHA-256 前缀为 `67479ac40777`、`a9109fdeb0a3`、`9b0279d46d9c`。`20261221T121643Z-05f1bd4a` 的页脚、固定来源、运行时裁剪、分区域和取消共六个入口通过。`20261221T121723Z-96feb5e9` 的 10 个场景通过，规划日志中键列按 Iceberg 字段 3 关联，范围与 NULL 数覆盖所有文件，NDV 保持未知。对照上一轮相同文件摘要、SQL 和 Worker 配置，去除快照身份及来源 URI 后 40 份初始计划一致。240 次查询结果均符合独立预期，逐次扫描任务数、局部行数与写出字节相同。随后修正 DECIMAL 精确范围的日志计数，`20261221T122455Z-d764f16b` 覆盖来源注册及范围资格。最终主程序 `6105cbbda3d2` 在 `20261221T122517Z-3571158b` 复跑高基数开启 AQE 的 24 次查询，四份初始计划按同一口径与基线一致。未测新增元信息读取的独立耗时，未扩展受管表和远端路径。

**D01-E02 实现边界。** 对照 Spark 4.0.1 的 [AggregateEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/AggregateEstimation.scala) 和 [AggregateEstimationSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/statsEstimation/AggregateEstimationSuite.scala)，沿用非空 NDV 加 NULL 组、受输入行数限制的口径。Spark 估计逻辑聚合，Lemo 按物理扫描任务计算再相加。缺少 NDV 时单独保留可证上界，不用整数跨度填充 NDV。未运行上游测试。

**D01-E02 验收。** 本地 Release `20261221T132037Z-867196c9` 的主程序、PG 模块和实验脚本 SHA-256 前缀分别为 `251ee3ca83c3`、`a9109fdeb0a3`、`cd0108bf97ae`。7 个单测覆盖 NDV、NULL、空输入、切片、重叠装箱、溢出与缺失证据。双 Worker 的 12 组共 288 次查询符合预期。96 次规划观测均只有上界，稀疏键上界 65,536 行，实际 1,028 行。与 E01 的 `20261221T121723Z-96feb5e9` 对照，原 10 组的 40 份初始计划按上述口径一致，240 次扫描任务数、局部行数和写出字节逐次相同。真实点估计误差和规划开销尚未测量。

**D01-E03 依据。** Spark 4.0.1 [ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 与 [SQLMetricsSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/metric/SQLMetricsSuite.scala) 分开处理运行期序列化数据量与记录数。Lemo 使用 Parquet，按 DuckDB 2.0.0 [ParquetWriter](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_writer.cpp) 的物理类型和文件收尾逻辑区分值、编码和每块开销，参考[字典测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/copy/parquet/dictionary_compression_ratio_threshold.test)和[文件元数据测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/copy/parquet/file_metadata.test)。本地拟合不属于上游算法。失败和重试的有效输出选择沿用原有机制，未运行上游测试。

**D01-E03 模型。** 用 E02 `uniform_off` 的 2 桶和 16 桶诊断轮标定。固定 1,028 行，每行键、COUNT、SUM 的 PLAIN 值宽分别为 4、8、16 字节。8 和 64 个非空块分别写出 18,428 和 79,819 字节。两点线性拟合得到每块约 1,096 字节，剩余约为 PLAIN 值字节的 0.336 倍。两项都是拟合量，无法直接分离页脚、字典和压缩的真实贡献。只在相同 SQL 状态布局的实验中代入规划行数上界和非空块上界。先固定系数再换数据验证，不用当前轮实测修正预测。

**D01-E03 验收。** 基于 `d2b9a1a97` 的本地 Release 候选，报告 `20261221T134953Z-b1ded14d`，主程序、PG 模块和实验脚本 SHA-256 前缀分别为 `280f7069306d`、`397ea1e487ec`、`aa21d0605fb7`。9 个单测及双 Worker 的 18 组共 432 次查询通过。对照集成报告 `20261221T132710Z-1997b14d`，原 12 组的 48 份初始计划按 E01 口径一致，288 次扫描任务数、局部行数和写出字节逐次相同。下表取诊断轮，两种 AQE 设置下各档写出量一致。

| 输入 | 局部行数 | 2 桶模型值（字节） | 2 桶实测（字节） | 16 桶实测（字节） |
|---|---:|---:|---:|---:|
| 均匀键（标定） | 1,028 | 18,428 | 18,428 | 79,819 |
| 相同键，仅改变金额分布 | 1,028 | 18,428 | 23,087 | 84,355 |
| 均匀键，仅保留 COUNT | 1,028 | 未标定 | 10,404 | 52,611 |
| 稀疏键 | 1,028 | 624,468 | 19,799 | 82,129 |
| 单值键 | 4 | 4,423 | 4,060 | 4,060 |

单值键各档只有 4 个非空块。移除 SUM 后每行状态宽度从 24 降至 8 字节。金额变化使 2 桶预测偏低 20.2%，稀疏键的行数上界误差使预测达到实测的 31.5 倍。即使状态宽度可知，仍不能把模型值当作写出上界或可靠点估计。保留 H01。额外 trace 回溯耗时见 E04。未验证多 Exchange、跨机、重试或不同写出配置。

**D01-E04 实现边界。** 对照 Spark 4.0.1 [QueryStageExec.computeStats 和 mapStats](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala) 及 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 的复用和空分区情形，只有已物化结果提供运行统计。Lemo 通过[当前选中快照](runtime-observability.md#selected-hash-exchange)读取实际写出，不用 TaskSet 轮次充当代际，也不修改物化、恢复、AQE 或分区策略。未运行上游测试。

**D01-E04 验收。** 基于 E03 候选树 `d3cf708668` 的本地 Release 报告 `20261221T141555Z-cfbeb283`，主程序、PG 模块、分区实验及对照脚本 SHA-256 前缀分别为 `e42db0475655`、`397ea1e487ec`、`bf49f05eccb4`、`022192f9c1f1`。18 组双 Worker 的 432 次查询通过，按 E01 口径与 E03 对比，72 份初始计划、432 次扫描任务数、局部行数和写出字节以及 72 次诊断模型记录一致。

| 诊断项 | 结果 | 判定 |
|---|---|---|
| 有效配对 | 72 / 72，均为第 1 代 | 仅统计成功的执行诊断轮。没有实际补算，失效后第 2 代选择由 dataset 单独覆盖 |
| 行数证据 | 精确 8 次，点估计 0 次，仅上界 64 次 | 单值键精确值全部命中，其余只有上界，无法评估 NDV 点估计质量 |
| 按上界建模的写出量 | 64 / 72，另外 8 次 COUNT 单状态未标定 | 绝对相对误差中位数 3.16%，最差 3,054%。包含标定输入和相同数据的 AQE 开关对照，不能代表推广精度 |
| 两段估算合计耗时 | 中位数 6.79 µs，最大 14.71 µs | 只计 trace 回调内的估算与字段构造。没有测量整条请求增量 |

对照单测 `20261221T141829Z-73eca830` 覆盖重复选择、错误身份、零分母及缺失模型。D01-E05 继续等待证据，稀疏键行数缺少可信点估计，采集和合并方案见 [NDV 专项台账](optimizer-statistics.md#ndv)。显式和默认分区行为均保持原状。

<a id="row-groups"></a>
## D02 扫描行组切分 · 保留现状

**问题与边界。** 单个文件能否通过减小扫描目标减少耗时？[规划入口](../../modules/query/integration/src/native_read_planning.cpp)先按 S01、S03 切分，再由 S02 决定是否合并。[切分器](../../modules/query/plan/src/physical_rdd.cpp)按压缩字节顺序装入完整行组，再尝试保持任务数、不增加最大分区的均衡调整。缺失行组信息或单行组保持整文件，超大组不可拆。超过 10,000 个切分任务时退回原整文件布局。关闭 S02 隔离共用目标，保留 H01 为 2，关闭 AQE。目标缩小可能提高并行度，也会增加调度和局部聚合输出。

**初筛。** [正式入口](../testing/runner.md#扫描行组切分对照)以 128 MiB 为基准。减小目标后同形状请求耗时中位数至少下降 10%、四轮至少三次按相同序号更快，其他形状中位耗时回退不超过 5%，才考虑进一步验证。单行组是负对照。S03 是 Master 级设置，各档独立启动并重新生成同样内容，轮次未交替，不能视为随机配对或生产收益。1 字节只测试最细粒度。

**实测。** 报告 `20261221T053435Z-afb69f64`，基于 `70e9aba6d`，主程序和 PG 模块摘要及双 Worker 资源同 [D01](#first)。每项单文件 65,536 行，单组、均匀八组和不均匀八组的列块压缩字节合计分别为 582,895、577,977、301,478。同形状各档的逐组压缩字节相同。九项分组结果和全表行多重集均匹配，五个原扫描场景、`native_fixed_source_contract` 和 `native_physical_contract` 通过。后两项覆盖元数据不足、超大行组和任务上限等边界。报告整体因既有 runner 自测 PG 清单计数失败。

下表耗时单位毫秒。每档一次预热后连续计时四次。生产阶段列为这四次 Master 记录的第一阶段耗时中位数，最长 Task 列来自另一次诊断的扫描任务，二者不能相减估算启动成本。后缀对应 `runs/pg-resident-catalog-<后缀>/row-groups.json`。

| 布局 | S03 | 扫描任务 | 请求 R1–R4 → 中位数 | 生产阶段 | 最长 Task | 后缀 |
|---|---|---:|---|---:|---:|---|
| 单组 | 128 MiB | 1 | 131.2 / 114.7 / 106.4 / 104.7 → **110.5** | 5.8 | 2.7 | `25yau_o8` |
| 单组 | 192 KiB | 1 | 129.3 / 105.9 / 103.8 / 103.7 → **104.9** | 5.8 | 2.8 | `dydfzeht` |
| 单组 | 1 B | 1 | 133.3 / 103.0 / 102.8 / 103.4 → **103.2** | 5.5 | 3.0 | `a1lvc7_j` |
| 均匀 | 128 MiB | 1 | 126.2 / 104.2 / 106.6 / 99.3 → **105.4** | 5.4 | 2.3 | `sdnl198n` |
| 均匀 | 192 KiB | 4 | 138.6 / 168.8 / 112.0 / 110.2 → **125.3** | 7.8 | 2.9 | `uuaawwiy` |
| 均匀 | 1 B | 8 | 191.3 / 164.1 / 183.6 / 160.5 → **173.9** | 60.5 | 3.0 | `qo_t_kbi` |
| 不均匀 | 128 MiB | 1 | 137.6 / 109.0 / 107.5 / 106.8 → **108.2** | 5.5 | 2.4 | `b8qst77u` |
| 不均匀 | 192 KiB | 2 | 193.5 / 162.6 / 107.5 / 159.1 → **160.8** | 60.7 | 2.6 | `2h9j6rjd` |
| 不均匀 | 1 B | 8 | 211.0 / 165.0 / 120.3 / 126.8 → **145.9** | 37.2 | 3.2 | `07aepgbi` |

**判定与重开。** 保留 S01 开启和 S03 默认 128 MiB。单组始终只有一个任务，耗时中位数仍波动达 6.7%。多组文件减小目标后均未达到门槛，局部聚合输出从 257 行增至最多 2,056 行。不能将退化全部归因于调度，未隔离缓存、排队和下游成本。仅测了远小于默认目标的本地文件，不能据此确定最优分区大小。若出现多行组大文件扫描占据关键路径、空闲执行槽位和可复现的长尾，再用 Release 在相同输入上交替对照，分离任务启动、读取和下游成本，并单独验证显式覆盖与 S02 的交互。

**上游依据。** Spark 4.0.1 [FilePartition.maxSplitBytes](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala#L118-L127)结合总量、并行度、打开成本与上限，[FileSourceStrategySuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala#L356-L374)覆盖不可分文件。DuckDB 2.0.0 [Parquet 扫描](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_multi_file_info.cpp#L596-L604)在引擎内分发行组。Doris 3.0.3-rc01 [FileScanNode](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/datasource/FileScanNode.java#L85-L91)区分会话显式值与默认目标。本次沿用固定行组边界，分别观察可切粒度和实际任务数，未移植字节切片或引擎线程策略。

<a id="packing"></a>
## D03 小文件合并 · 保留现状

**初筛条件。** 固定 H01 为 2、S03 为 128 MiB，关闭行组切分和 AQE，检验 S04 估算是否值得自动调整。比较 1、4、16 MiB，并用关闭 S02 单独检查合并效果。以 4 MiB 为基准，同布局四轮中至少三轮同序号请求更快、耗时中位数降低至少 10%，其他布局中位耗时回退不超过 5%，才考虑进一步验证。16 文件用于控制任务数不变，80 文件用于观察并行度与长尾。服务独立启动、各档未交替，单轮差异不能证明因果。

**现有机制。** [规划入口](../../modules/query/integration/src/native_read_planning.cpp)先确定可读范围，[装箱逻辑](../../modules/query/plan/src/physical_rdd.cpp)只合并长度已知、不超过 S03、没有行范围限制的完整文件。正常可求和时，以文件大小加 S04 后的总和除以 H01，按至少 1 字节和 S04 取下界，再以 S03 封顶。按文件大小稳定降序放入当前任务，先检查下一个文件的长度能否容纳，放入后才计它的打开成本。相同路径的多次出现仍分别计数。总量溢出时沿用 S03 上限。

**实验。** [正式入口](../testing/runner.md#小文件合并对照)报告 `20261221T055115Z-a3347948`，基于 `746f47727`，本机 Debug 制品与双 Worker 资源同 [D01](#first)。每项 81,920 行，三种布局的 Parquet 文件总大小分别为 755,667、894,067、893,348 字节。同布局各档的文件内容 SHA-256 多重集一致。每次聚合对照 Python 计数与求和，另做全表含重复行比较。十个新场景、九个行组场景、五个原扫描策略场景及物理合同通过。runner 自测中既有 PG 清单计数断言失败。

各档预热一次，再连续计时四次。表中 S04 单位 MiB，耗时单位毫秒，生产阶段取计时请求第一阶段中位数，最长扫描任务来自另一次 trace。后缀对应 `runs/pg-resident-catalog-<后缀>/file-packing.json`。

| 文件布局 | S04 | 扫描任务 | 请求 R1–R4 → 中位数 | 生产阶段 | 最长任务 | 后缀 |
|---|---|---:|---|---:|---:|---|
| 16 等量 | 4 | 2 | 275.4 / 163.4 / 215.2 / 161.4 → **189.3** | 7.8 | 3.5 | `azfhwcn0` |
| 16 等量 | 1 | 2 | 210.1 / 156.2 / 206.7 / 217.4 → **208.4** | 7.6 | 3.0 | `g7e280fn` |
| 16 等量 | 16 | 2 | 207.6 / 156.8 / 209.1 / 156.0 → **182.2** | 7.5 | 3.2 | `ghqdfaob` |
| 16 等量 | 关闭合并 | 16 | 242.3 / 189.5 / 227.9 / 221.4 → **224.7** | 41.8 | 3.2 | `21byx1kw` |
| 80 等量 | 4 | 3 | 555.3 / 395.1 / 389.8 / 382.2 → **392.4** | 13.1 | 5.6 | `s3lhqaa4` |
| 80 等量 | 1 | 2 | 568.0 / 392.0 / 437.6 / 376.5 → **414.8** | 16.9 | 6.5 | `hlae2ljy` |
| 80 等量 | 16 | 10 | 562.2 / 424.9 / 445.1 / 388.2 → **435.0** | 21.2 | 5.1 | `bxgfhei1` |
| 80 混合 | 4 | 3 | 563.4 / 457.7 / 394.5 / 426.4 → **442.1** | 13.4 | 5.6 | `_he4hrjt` |
| 80 混合 | 1 | 2 | 558.2 / 444.2 / 464.1 / 432.0 → **454.1** | 13.9 | 6.6 | `k0_al0cv` |
| 80 混合 | 16 | 10 | 632.5 / 409.7 / 390.3 / 417.9 → **413.8** | 38.8 | 4.0 | `q8nlr4oa` |

**判定。** 保留 S02 默认开启和 S04 默认 4 MiB。16 文件关闭合并比默认慢 18.7%，局部聚合输出从 514 行增至 4,112 行。合并开启时三档都是两个任务，中位数仍有波动。80 文件下 1、4、16 MiB 分别产生 2、3、10 个任务。16 MiB 在混合布局四轮有三轮更快，但中位耗时仅降 6.4%，生产阶段中位数反而从 13.4 增至 38.8 毫秒。等量布局请求回退 10.8%。1 MiB 没有改善任何布局的中位耗时。

**证据边界与重开条件。** 每次诊断中所有路径各有一次[读取器准备事件](../../modules/query/native_fragment/src/task_file_inputs.cpp)，这一步可复用初始读取器，未测得 OS 打开次数或耗时。不能凭任务数推断文件打开次数，也不能从请求耗时反推 S04。若在目标存储上可重复观察到打开延迟占关键路径较大比例，再用 Release 固定文件与缓存条件，交替测量打开、读取、排队、下游输出及任务长尾。届时按存储和文件大小分别评估，显式配置优先，缺少可靠观测时保持现值。

**上游对照。** Spark 4.0.1 [FilePartition](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala#L61-L126)先检查长度再计打开成本。[FileSourceStrategySuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala#L79-L103)中三个 5 字节文件在目标 11、打开成本 1 时分为两组，对应本地[重复路径与边界测试](../../modules/query/lowering/physical/tests/physical_contract_test.cpp)。DuckDB 2.0.0 [TryOpenNextFile](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/common/multi_file/multi_file_function.hpp#L505-L526)按线程数限制提前打开的范围。Doris 3.0.3-rc01 [FileScanNode](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/datasource/FileScanNode.java#L265-L289)切分时保留会话显式值。Lemo 继续用 H01 作为并行度参考，未把引擎线程数或块大小换算成打开成本。

<a id="join-budget"></a>
## D04 Join 顺序搜索 · 保留现状

**初筛。** 原生三表查询同时启用内部 O14、O15，固定物理策略和输入，只改变 O16。阈值 2 跳过搜索，3 允许搜索。每档一次预热后交替四轮，以允许搜索相对跳过的规划加执行中位耗时至少下降 10%、四轮至少三轮更快，作为进一步验证的条件。另用相同输入数的链形和星形图检查搜索开销。提示、缺统计和关闭场景必须保持合法，单个小数据样本不能支持默认开启。

**边界。** O03 同时控制普通重排和成本重排。[原生会话](../../modules/query/integration/src/native_read_planning.cpp)的内部 O14、O15 默认关闭，单开 O03 不会进入 DP。[规则](../../modules/query/catalyst/src/optimizer/cost_based_join_reorder.cpp)只提取无提示的可重排内连接区域。要求有条件、所有输入行数已知且输入数在 3 到 O16 之间，含上限。超限保留进入该规则时的顺序，不承诺恢复原始 SQL 顺序。O16 限制输入数，不限制毫秒或已经枚举的候选对数。

**三表实测。** 基于 `38af4b146` 的本地 macOS arm64 Debug，报告 `20261221T062336Z-adae7c1f`。用 [native_shuffled_join_rdd_execution](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)（二进制 SHA-256 前缀 `f4a3d766d90c`）对照 A.key = B.key 和 B.value = C.key。A、B、C 分别 11、6、3 行，含重复路径、重复键和 NULL。关闭 AQE，先核对优化后的底层 Join，再施加 Shuffle Hash 提示。两种顺序都是四桶、五阶段、14 个选中任务。每次结果与 DuckDB 双向 EXCEPT ALL 一致，末阶段均为 20 行。

每轮新建规划环境，复用两个 Worker。规划含创建环境、编译、测试断言及规划对象释放，执行只计协调器 execute 调用。逐轮相加后取中位数，排除协调器构造和结果校验。以下时间均为毫秒。中间行数与字节来自每轮首个 Join 完成事件的输出，非网络流量。

| O16 | 首个 Join | 中间行 / 字节 | 规划中位 | 执行中位 | 合计 R1–R4 → 中位数 |
|---|---|---:|---:|---:|---|
| 2 | A、B | 15 / 1,115 | 40.37 | 111.23 | 199.13 / 144.45 / 154.66 / 148.28 → **151.47** |
| 3 | B、C | 4 / 594 | 43.22 | 111.91 | 100.85 / 207.21 / 155.73 / 153.86 → **154.80** |

**搜索规模。** [catalyst_cost_based_join_reorder](../../modules/engine/duckdb/tests/cost_based_join_reorder_test.cpp)（`c0a96cdbbc3a`）用单键等值图，末表 10 行，其余各 1,000 行，列统计设为连续唯一键，无 NULL。O16 为 12，O26 为 0.7，关闭 O27。每组预热一次，交替测四轮规则 apply，含诊断回调，不执行数据。链形图连通子集是连续区间，星形图是含中心的子集及单独的叶子。校验每个连通子集对应一个保留状态，状态数不等于枚举次数。

| 输入数 | 链形状态 | 链形 R1–R4 → 中位数 | 星形状态 | 星形 R1–R4 → 中位数 |
|---|---:|---|---:|---|
| 4 | 10 | 2.87 / 2.74 / 2.80 / 2.78 → **2.79** | 11 | 3.17 / 3.08 / 3.04 / 3.03 → **3.06** |
| 6 | 21 | 15.60 / 15.47 / 15.40 / 15.58 → **15.53** | 37 | 26.55 / 26.09 / 26.46 / 26.44 → **26.45** |
| 8 | 36 | 57.65 / 58.09 / 58.05 / 58.00 → **58.02** | 135 | 192.79 / 251.32 / 194.31 / 195.17 → **194.74** |

**判定与重开条件。** 该实验保留独立原生会话的默认值，O03 开启、O14 和 O15 关闭、O16 为 12。当前 [Master](../guides/deployment/cluster.md#cbo-controls) 默认开启 O14 和 O15。上述三表实验中，允许搜索仅一轮更快，规划加执行中位耗时增加 2.2%。能减少中间输出，无法证明抵消规划成本。相同输入数下两种图的成本差异说明只按表数预测并不精确。未测 12 表附近、真实业务统计误差、并发或生产规模。若多表负载有可靠统计、Join 输出或规划耗时持续主导关键路径，在 Release 下按图形和选择率重测，先采集候选对数、峰值内存和顺序收益，再讨论搜索预算及超限回退。

**复验。** 运行 `python3 scripts/run_tests.py --suite all --tests catalyst_cost_based_join_reorder native_shuffled_join_rdd_execution`。CTest 报告可能截断标准输出，下一次构建前保留本次构建目录的 `Testing/Temporary/LastTest.log`，本次副本在上述报告目录的 `join-budget.log`。用 `join_budget` 的查询和中间阶段编号关联 `stage_state` 完成事件，`join_search` 记录规则时间，均排除第 0 轮。报告 `20261221T062615Z-d496c9b6` 的 native_optimizer_read、native_optimizer_rules 和 pg_optimizer_next 三个四表场景通过。PG 对照验证公开规则与结果，未打开内部搜索配置。

**上游依据。** Spark 4.0.1 [CostBasedJoinReorder](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala#L38-L89)及 [JoinReorderSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/joinReorder/JoinReorderSuite.scala#L118-L311)是现有资格判断、输出次序和提示边界的对照。DuckDB 2.0.0 [PlanEnumerator](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/join_order/plan_enumerator.cpp#L583-L610)按表数或候选对预算转近似搜索，核对了 `required_cross_product_activation.test` 的阈值对照。Doris 3.0.3-rc01 [JoinOrderJob](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/jobs/joinorder/JoinOrderJob.java#L82-L99)枚举失败后尝试简化图再枚举，[GraphSimplifierTest](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/test/java/org/apache/doris/nereids/jobs/joinorder/hypergraph/GraphSimplifierTest.java#L76-L166)覆盖星形、环和团。此次只借鉴区分图形和统计搜索量的方法，未引入贪心或图简化回退。

<a id="initial-broadcast"></a>
## D05 初始广播选择 · 保留现状

**初筛。** 关闭 AQE 和小文件合并。固定 P01 为 auto 比较 P03 默认 10 MiB 与 -1，在不同 Worker 数量和右表大小下观察左外等值 Join。以默认设置为基准，同布局四轮按序至少三轮更快、请求耗时中位数至少下降 10%，其他布局回退不超过 5%，才进一步验证调整默认策略的必要性。各档独立启动，非随机配对。两档均走 Shuffle，另加 P01 显式 broadcast-right 对照，观察变更物理策略的效果。非等值行数限制单独验证。

**统计边界。** [查询准备](../../modules/query/integration/src/native_read_planning.cpp)先冻结运行时阈值，再应用初始阈值。[初始选择](../../modules/query/execution/src/join_selection.cpp)保留显式策略和类型约束，自动广播还要满足[逻辑字节估算非负且不超过阈值](../../modules/query/catalyst/src/optimizer/join_selection_helper.cpp)。非等值自动候选另受 P04 行数限制。

[旧 Catalog](../../modules/query/integration/src/read/fixed_sources.cpp)的本次固定扫描有行数和存储字节。[NativeFixedScan](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)对此仅报告行数和可用列统计，不以 Parquet 压缩大小替代逻辑字节。[扫描统计转换](../../modules/query/catalyst/src/plans/logical/data_source_relation.cpp)缺少逻辑大小时使用保守默认值。没有整表统计、具有快照和 selected_file_rows 的另一条路径可按行宽估算，本轮 PG 未走该路径。另用[原生双 Worker](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)的已知统计和 CBO 设置核对无提示时按阈值选择左右构建侧及关闭时的归并 Join。

**本地实验。** [正式入口](../testing/runner.md#初始广播-join-对照)报告 `20261221T064724Z-bb1bcb64`，基于 `9a02bcdd8`，本机 Debug 主程序、PG 模块与每个 Worker 的资源同 [D01](#first)。左表 65,536 行分四个文件，右表单文件。相同规模各档的两表内容摘要一致。各档预热一次、计时四次，另跑诊断。右表两种存储大小分别为 3,771 和 397,296 字节。默认与禁用都产生两个四桶 Hash Exchange，强制右侧只产生一个广播 Exchange，三档末尾均有单分区汇总。

下表按右表行数和 Worker 数分组。耗时单位毫秒。右表输出为诊断查询生产阶段物化字节，接收端为四个 Join 任务的右表输入所在 Worker 去重数。RSS 是同一次诊断中所有 Worker 进程驻留集之和的采样最大值，单位 MiB，包含进程基线，可能重复计共享页。每次仅 2–3 个样本，不能证明哈希表峰值或安全余量。后缀对应 `runs/pg-resident-catalog-<后缀>/initial-broadcast.json`。

| 行数 / Worker | 策略 | 请求 R1–R4 → 中位数 | 右表输出 | 接收端 | RSS | 后缀 |
|---|---|---|---:|---:|---:|---|
| 256 / 1 | 默认 | 264.3 / 207.2 / 206.8 / 214.1 → **210.7** | 4,695 | 1 | 165.5 | `dfklox8x` |
| 256 / 1 | 禁用 | 265.3 / 205.3 / 205.3 / 207.3 → **206.3** | 4,695 | 1 | 162.1 | `dafswaj2` |
| 256 / 1 | 强制右侧 | 239.1 / 180.6 / 186.8 / 193.0 → **189.9** | 3,437 | 1 | 155.2 | `ii0t_yo5` |
| 256 / 2 | 默认 | 273.4 / 205.3 / 212.0 / 212.2 → **212.1** | 4,695 | 2 | 321.2 | `mwfscmt1` |
| 256 / 2 | 禁用 | 275.7 / 205.3 / 257.6 / 207.9 → **232.7** | 4,695 | 2 | 320.4 | `8e3yfl83` |
| 256 / 2 | 强制右侧 | 258.9 / 233.1 / 178.6 / 180.4 → **206.8** | 3,437 | 2 | 305.7 | `monzp_no` |
| 32768 / 1 | 默认 | 267.7 / 222.3 / 211.0 / 210.0 → **216.7** | 374,722 | 1 | 166.4 | `5gl_si0f` |
| 32768 / 1 | 禁用 | 274.2 / 223.0 / 214.9 / 215.4 → **219.2** | 374,722 | 1 | 166.3 | `nm6iw4b0` |
| 32768 / 1 | 强制右侧 | 261.2 / 193.0 / 185.5 / 181.6 → **189.2** | 373,551 | 1 | 157.7 | `wrw1ivw8` |
| 32768 / 2 | 默认 | 322.5 / 213.7 / 259.7 / 258.4 → **259.1** | 374,722 | 2 | 325.0 | `91r5xj7h` |
| 32768 / 2 | 禁用 | 305.2 / 246.9 / 191.3 / 244.0 → **245.5** | 374,722 | 2 | 319.4 | `b3no27wf` |
| 32768 / 2 | 强制右侧 | 262.0 / 206.8 / 207.9 / 204.0 → **207.4** | 373,551 | 2 | 320.0 | `sbtmg2kc` |

**判定。** 保留自动策略与 10 MiB 阈值。这次默认与禁用未改变计划，两者间的耗时差不能归因于广播。强制广播在 32,768 行右表下单、双 Worker 中位耗时分别降低 12.7% 和 20.0%，各四轮均快。双 Worker 上换序复验同样文件，先强制广播（`20261221T065037Z-ebcde8f0`，`ccp5r6wc`）310.84 / 246.52 / 193.91 / 193.84 → 220.22，后默认（`20261221T065056Z-635df37f`，`kte0m_pj`）302.15 / 242.66 / 242.54 / 241.09 → 242.60。改善 9.2%，只两轮更快，未重复达到初筛门槛。单 Worker 同样换序，先强制广播（`20261221T065647Z-3602978d`，`81u56a38`）242.13 / 183.78 / 197.94 / 183.01 → 190.86，后默认（`20261221T065702Z-78d7d952`，`6p89j4r2`）247.42 / 191.84 / 193.65 / 196.74 → 195.19。三轮更快但仅改善 2.2%。强制策略有局部收益信号，无法据此标定自动阈值。

**副本与重开条件。** 按[每个接收 Worker 一份](../../modules/cluster/worker/src/shuffle_io.cpp)估算，双 Worker 两种右表的广播副本总量分别为 6,874 和 747,102 字节，未扣除本地复用，不能当作网络流量。若要重开，先在有可信逻辑字节的受管表上用 Release 测量接近阈值的窄表、宽表与并发压力，交替比较实际传输、建表峰值、探测侧节省的 Shuffle 和总耗时。未知统计继续走保守路径，不从本次强制对照推导通用广播规则。

**验证范围。** 正式报告中 12 个新场景和 8 个 Catalog 回归通过。catalyst_join_selection_helper、spark_join_selection、native_fixed_scan_contract、native_read_planning、native_shuffled_join_rdd_execution 对照了阈值边界、未知统计、非等值行数保护、显式优先级和实际执行。runner 自测 117/118，既有 PG 清单计数断言失败，报告整体失败。另见 `20261221T065021Z-a0b8548a` 的 [worker_shuffle_contract](../../modules/cluster/worker/tests/execution_shuffle_contracts.cpp)，覆盖广播读取失败、取消与释放。

**上游依据。** Spark 4.0.1 [JoinSelectionHelper](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala#L290-L368)、[SparkStrategies](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala#L234-L325)及 [JoinSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala#L156-L223)分别对照大小、构建侧、提示和物理候选。DuckDB 2.0.0 [BuildProbeSideOptimizer](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/build_probe_side_optimizer.cpp#L186-L265)用行宽与基数估算本地建表成本。Doris 3.0.3-rc01 [CostModelV1](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/cost/CostModelV1.java#L421-L439)在广播代价中考虑构建侧大小和执行实例数。这里分别观测物化量与接收端，不把本地哈希表估算或其他系统的成本系数直接用作 P03。

<a id="aggregate-stages"></a>
## D06 聚合阶段 · 保留现状

**初筛。** [本地双 Worker 对照](../testing/runner.md#分组聚合阶段对照)仅改变 P07，比较同一查询的 Partial/Final（开）与 Complete（关）。在相同布局和聚合列下，关闭后取完结果的请求中位数至少降低 10%，四轮按序至少三轮更快，才反序复测。各档独立启动，按序比较仅用于初筛。只在同布局内比较时间，跨布局的返回行数和文件压缩率可能不同。

**合法性。** [AggUtils](../../modules/query/execution/src/aggregate/agg_utils.cpp) 在无 DISTINCT 且有聚合函数时按开关选择阶段。[执行区域](../../modules/query/integration/src/native_rdd_execution_regions.cpp)拒绝需要收集多分区原始行的全局 Complete。没有合法等价计划时不能凭成本绕过检查。只考察分组聚合，不改变默认值、状态格式、恢复和重试逻辑。

**上游依据。** Spark 4.0.1 [AggUtils.planAggregateWithoutDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala#L126-L172) 把局部缓冲交给 Final，[DataFrameAggregateSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameAggregateSuite.scala#L55-L90) 核对分组求和与计数。DuckDB 2.0.0 [RadixPartitionedHashTable](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/radix_partitioned_hashtable.cpp#L824-L845) 在非外存、单线程且未弃表时可省本地合并，[COUNT 用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/count_execution_paths.test)核对 NULL 计数。Doris 3.0.3-rc01 [流式聚合](https://github.com/apache/doris/blob/3.0.3-rc01/be/src/pipeline/exec/streaming_aggregation_operator.cpp#L535-L655) 按哈希表规模和已观测缩减率决定是否扩表。这里借用缩减率观察文件内重复，任务内哈希表仍归 DuckDB 管理。没有移植流式切换、核验 Doris 故障恢复或执行上游测试。

**观测。** `20261221T070841Z-d0d57116`，基于 `3525c990d` 的本地 Debug，主程序与 PG 模块 SHA-256 前缀为 `fb04b6572a71`、`94d7a49e086a`。同布局文件内容摘要一致，分散和集中两种布局的逻辑输入摘要相同。每个诊断查询的两个 Worker 都有任务记录，资源配置一致。每次一个四桶 Hash Exchange，两阶段各四个任务，无重试。下表为预热后四轮的客户端毫秒数及中位数，行数和字节取生产阶段输出，六次查询一致。字节是物化量，不能等同于内存占用或跨机流量。末列对应 `runs/pg-resident-catalog-<后缀>`。

| 布局 | 聚合 | P07 | 四轮请求 → 中位数 (ms) | 输出行 | 输出字节 | 后缀 |
|---|---|---|---|---:|---:|---|
| 64 组 | 窄 | 开 | 181.7 / 150.2 / 147.7 / 159.9 → **155.1** | 256 | 14,147 | `lme_bidw` |
| 64 组 | 窄 | 关 | 169.2 / 131.3 / 179.5 / 133.1 → **151.2** | 65,536 | 251,414 | `v8rul77f` |
| 64 组 | 宽 | 开 | 189.6 / 152.6 / 145.8 / 183.7 → **168.2** | 256 | 38,797 | `dv44v80g` |
| 64 组 | 宽 | 关 | 179.2 / 143.8 / 141.6 / 141.0 → **142.7** | 65,536 | 251,414 | `ljledg0g` |
| 分散 | 窄 | 开 | 334.8 / 305.6 / 317.2 / 306.1 → **311.7** | 65,536 | 525,888 | `0ydulmqd` |
| 分散 | 窄 | 关 | 333.8 / 300.2 / 306.6 / 338.9 → **320.2** | 65,536 | 490,940 | `r3uyja_h` |
| 分散 | 宽 | 开 | 497.7 / 471.9 / 480.6 / 519.6 → **489.1** | 65,536 | 995,097 | `gpy6tst8` |
| 分散 | 宽 | 关 | 500.2 / 452.4 / 459.2 / 465.2 → **462.2** | 65,536 | 490,940 | `_pawc4ev` |
| 集中 | 窄 | 开 | 394.0 / 312.1 / 332.1 / 318.1 → **325.1** | 16,384 | 176,247 | `vs8dexp7` |
| 集中 | 窄 | 关 | 338.7 / 300.7 / 315.8 / 300.2 → **308.2** | 65,536 | 341,774 | `vlki1eoc` |
| 集中 | 宽 | 开 | 503.1 / 478.0 / 479.2 / 476.2 → **478.6** | 16,384 | 349,992 | `9mc2ifoe` |
| 集中 | 宽 | 关 | 508.0 / 477.4 / 501.3 / 475.1 → **489.3** | 65,536 | 341,774 | `al6eiucn` |

**验证范围。** 12 个实验场景通过，runner 自检 117/118，整体报告失败。既有 PG 覆盖清单实际 10 个源文件，断言仍期望 9 个。另见 `20261221T070619Z-d4e54b75` 的 spark_agg_utils、native_aggregate_state_binding、native_read_planning、pg_distributed_aggregates 和 pg_resident_decimal，覆盖状态资格、全局 Complete 拒绝、空输入、NULL 和 DECIMAL SUM 溢出。溢出用例验证报错，未双档比较溢出。没有新增执行或故障处理路径，未做故障注入。

**Debug 判定。** 只有 64 组宽聚合通过初筛，先关后开时关闭快 15.1%，四轮均快。同文件反序复测，先开（`20261221T071035Z-6a62ecd9`，`g2bdu1vh`）185.7 / 146.9 / 152.9 / 149.5 → 151.2 ms，后关（`20261221T071050Z-55086d83`，`aoufcdp7`）223.7 / 190.1 / 182.8 / 132.1 → 186.4 ms。关闭慢 23.3%，只快一轮，未复现收益。

### D06 Release 复测 · 字节方向与请求耗时

**结论。** 保留 P07 默认开启和显式关闭。集中布局的宽聚合在两种执行顺序下都通过关闭门槛。分散布局的宽聚合关闭后物化字节减少更多，取完结果却慢了 14.9%。不能仅凭预计减行比和状态宽度自动关闭。

本地 `4a9abc1c1` Release，主程序与 PG 模块 SHA-256 前缀为 `1b98f2a2172d`、`31b2f2876620`。首轮 `20261222T053342Z-d9e54e14` 通过 12 项。沿用上述 [PG 夹具](../../scripts/aggregate_stages.py)，每档独立启动、预热一次、关闭 trace 完整取数四次，再单独开 trace 核对计划和执行。每档六次结果与独立生成的期望值一致，生产阶段输出行数和字节稳定，无重试。双 Worker 资源配置相同，同布局文件摘要相同，分散和集中布局逻辑输入摘要相同。原始样本见各报告 `pytest/pg_aggregate_stages.json` 中 fixture 指向的 `aggregate-stages.json`。

**估算口径。** 在诊断查询中按 query_id 和生产阶段核对 `selected_hash_exchange`，按 trace_parent 和 shuffle_id 对齐[规划日志](optimizer-statistics.md#partial-task-estimate)。旧 Catalog 的 INT 键只有上界，六档开启场景共 24 个任务均为 `bound`，点值覆盖 0/24。下表上界取四任务之和，本批恰好等于实际输出行数。按所有值均存在的 PLAIN 口径，开时每行键 4 字节、状态窄 16 或宽 48 字节，关时按键和 BIGINT 输入每行 12 字节换算，共 786,432 字节。只比较此口径下的大小方向。上界较大时无法据此断定实际值更大。

| 布局与聚合 | 开时行数上界 | 开时 PLAIN 字节（按上界） | 实际物化字节 开 / 关 | 取完结果中位 ms 开 / 关 | 关相对开耗时变化 | 关更快轮次 |
|---|---:|---:|---:|---:|---:|---:|
| 64 组窄 | 256 | 5,120 | 14,147 / 251,414 | 120.9 / 166.4 | +37.7% | 0/4 |
| 64 组宽 | 256 | 13,312 | 38,797 / 251,414 | 181.5 / 186.7 | +2.9% | 2/4 |
| 分散窄 | 65,536 | 1,310,720 | 525,888 / 490,940 | 274.1 / 268.3 | −2.1% | 3/4 |
| 分散宽 | 65,536 | 3,407,872 | 995,097 / 490,940 | 394.9 / 453.7 | +14.9% | 0/4 |
| 集中窄 | 16,384 | 327,680 | 176,247 / 341,774 | 319.3 / 336.4 | +5.3% | 2/4 |
| 集中宽 | 16,384 | 851,968 | 349,992 / 341,774 | 527.1 / 398.5 | −24.4% | 4/4 |

**决策检查。** 若强行按上述字节较小的一侧选，首轮与物化量方向一致 6/6，与耗时中位数方向一致 5/6。建议关闭的三组中仅集中宽通过初筛。若上界超过原始输入换算值就放弃判断，则只能支持三组保留开启，无法识别集中宽。这些是六组小样本的回看，未验证受管表 NDV 的预测准确率。

**反序复测。** 集中宽首轮先关后开。再先开（`20261222T053626Z-5b7fa0e2`，423.7 / 356.7 / 375.1 / 361.4 ms），后关（`20261222T053640Z-daada978`，249.9 / 267.2 / 271.7 / 237.4 ms），中位数从 368.3 降到 258.6 ms，下降 29.8%，四轮均快。按每次请求相加两个 [Stage 轮次耗时](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)再取中位数，首轮开 / 关为 35.2 / 19.8 ms，复测为 21.3 / 13.0 ms。阶段差距远小于请求差距，尚未定位其余耗时，不能将整段变化归因于聚合计算或网络。

### D06 受管 BIGINT 单文件任务 · 点估计验证

**结论。** [文件级 NDV](optimizer-statistics.md#ndv-task) 可以区分重复键和唯一键。按 PLAIN 估算选字节较小的一侧，四种场景均与物化量方向一致，两种顺序下仅 4/8 与计时中位数方向一致。没有一组在两种顺序下都满足关闭后中位数降低至少 10% 且四轮至少三轮更快的门槛。保留 P07，暂不自动切换。

**方法。** [ManagedSingleFileTaskGroupDecisions](../../modules/query/integration/tests/native_distributed_ndv_test.cpp) 使用真实 Metadata、Master 和两个注册 Worker，同一受管表版本有两个文件，每文件一个任务，文件内 i 为 0 至 4095。重复键取 i % 257，唯一键取 i，稀疏列再乘 1,000,003。两文件键集合相同，四列各做 GROUP BY 和 COUNT(*)，不含 NULL。先通过分组需求触发采集，用 DuckDB approx_count_distinct 与文件行数上限核对缓存，再关后台采集、开观测、关 AQE 和装箱，固定两桶。每档重启 Master 和 Worker，按开、关、关、开运行。每列每档预热一次、计时四次、另开 trace 诊断一次。96 次结果均与 DuckDB 双向 EXCEPT ALL 一致。

**分组与物化。** 两档开启的诊断共 16/16 个任务命中 file-ndv。每任务行数上界均为 4,096。实际组数由造数规则确定，生产阶段总行数和选中输出均核对。开时两个任务组数点值之和乘 16（键与计数各 8 字节），关时原始键 8,192 × 8 = 65,536 字节。只按上界换算会对四组都给出 131,072 字节，失去区分能力。物化量是生产阶段实际存储字节。

| 键 | 单任务点值 / 实际 | 相对误差 | 开时 PLAIN 点值 | 物化字节 开 / 关 | 首轮 ms 开 / 关 | 反序 ms 开 / 关 |
|---|---:|---:|---:|---:|---:|---:|
| 密集重复 | 254 / 257 | −1.2% | 8,128 | 5,290 / 6,966 | 27.91 / 29.52 | 36.31 / 30.00 |
| 稀疏重复 | 251 / 257 | −2.3% | 8,032 | 6,386 / 6,718 | 28.97 / 26.93 | 36.13 / 29.74 |
| 密集唯一 | 3,950 / 4,096 | −3.6% | 126,400 | 36,178 / 34,662 | 28.50 / 27.39 | 35.82 / 33.42 |
| 稀疏唯一 | 4,096 / 4,096 | 0% | 131,072 | 55,778 / 51,156 | 29.06 / 28.36 | 37.14 / 38.60 |

**计时边界。** 表中取每次提交至取得制品描述的耗时加下载耗时，再取四轮中位数。排除中间的 observe、释放及参考校验。通过 request_id 对齐 Master 的 query_state，用执行 query_id 关联选中输出。各档四轮中位数范围为规划至进入执行 7–9.5 ms，进入执行至结果就绪 18.5–27.5 ms，客户端下载 0.57–0.81 ms。前两项按 Master 毫秒时间戳计算，包含阶段外开销。独立进程有波动，密集唯一反序关闭时一轮达 87.95 ms，保留全部样本。这是原生客户端本地制品下载，不能和上面的 PG 全量取数直接比较。

**证据。** 基于 `f471ffb8f` 的本地 Release，`20261222T054734Z-00c19f25` 下保留 `d06.log` 和 `d06.sha256`。IT、主程序、Metadata 的 SHA-256 前缀依次为 `ee43ee90f868`、`0efe3ece4d43`、`9075d433f038`。复测用 `python3 scripts/run_tests.py --build-type Release --tests native_distributed_ndv`，从该构建目录 Testing/Temporary/LastTest.log 提取 d06_ 开头的记录。d06_sample 依次记录批次与场景、请求 ID、提交至制品描述和下载的纳秒数，轮次 1–4 用于比较。

### D06 受管 BIGINT 多文件装箱 · 文件间重复键

**结论。** [N10 文件 HLL 合并](optimizer-statistics.md#ndv-packed)在三种重叠程度下均能区分任务内组数。按 PLAIN 点值选字节较少的一侧，三种场景都与实际物化量方向一致，和两轮计时中位数方向一致 5/6。部分重叠与完全分离时，关闭 P07 在两轮各四次都更快，但没有一组在两种顺序下都达到 10% 门槛。保留手动开关。

**方法。** [ManagedPackedTaskGroupDecisions](../../modules/query/integration/tests/native_distributed_ndv_test.cpp) 沿用上一节的本地双 Worker、计时和开关顺序。启用小文件合并，四个文件各 2,048 行，每文件键为行号对 1,536 取余。三列分别共享全部键、仅共享前 768 个键、完全不共享，私有键按文件编号偏移。每个任务装入两文件。按[文件大小稳定降序](../../modules/query/plan/src/physical_rdd.cpp)确定参考文件对，DuckDB 分别计算精确去重数和 approx_count_distinct。12/12 条任务诊断命中 packed-file-ndv，点值均与直接读取对应文件对一致，相对精确值的最大绝对百分比误差为 1.52%。两轮重复使用同一表版本，共六个不同的任务与列组合。

| 键重叠 | 每任务真实组数 | 两任务点值 | PLAIN 点值合计 | 物化字节 开 / 关 | 首轮 ms 开 / 关 | 反序 ms 开 / 关 |
|---|---:|---:|---:|---:|---:|---:|
| 全部 | 1,536 | 1,533 / 1,533 | 49,056 | 15,570 / 16,062 | 25.00 / 22.88 | 23.33 / 23.70 |
| 一半 | 2,304 | 2,297 / 2,269 | 73,056 | 21,933–21,941 / 21,645 | 25.07 / 22.64 | 26.30 / 22.66 |
| 无 | 3,072 | 3,075 / 3,088 | 98,608 | 28,115–28,128 / 26,815 | 24.23 / 23.08 | 24.44 / 22.64 |

**判定边界。** 每任务上界仍为 4,096 行。将文件精确组数直接相加会把三种情况都算成 3,072 组。局部聚合按每组 16 字节、关闭按原始键合计 65,536 字节换算，前者在每任务 2,048 组处与后者相等。该交点仅适用于此处的固定宽度换算。全部重叠时开启节省了物化量，但首轮关闭快 8.49%，反序关闭慢 1.58%。一半重叠时关闭分别快 9.70% 和 13.83%，完全分离时分别快 4.75% 和 7.35%。比较只在同一列内进行，跨列结果分别为 1,536、3,840、6,144 行。

**证据。** 基于 `b6bc4d0e4` 的本地 Release，`20261222T055822Z-887c0e99` 的 native_distributed_ndv 共 22 项通过。装箱实验 72 次请求均通过双向 EXCEPT ALL，48 次计时样本全部保留，表内物化量取计时样本范围。各档规划、执行至结果就绪、下载中位数分别在 5.5–7、16–18.5、0.50–0.57 ms。复用上一节命令，提取本用例的 d06_ 记录。报告目录保留 `packed.log`、`packed.csv` 和 `packed.sha256`，IT、主程序、Metadata 的 SHA-256 前缀为 `c067689eaf67`、`c352f593f41c`、`936d58ae2e33`。未测 NULL、超过两文件的任务或不同状态宽度对收益的影响。

### D06 受管本地行组切片 · 页脚点值和回退

**结论。** 单文件、装箱、切片三种任务都完成了本地小数据实验，均未发现满足正反两轮关闭门槛的场景。保留 P07 默认开启和显式关闭。切片实验中，即使局部聚合把 8,192 行降到 23 行，物化量仍可能上升。不能直接用组数乘固定宽度判断编码后的大小或请求收益。

**方法。** [ManagedSliceTaskGroupDecisions](../../modules/query/integration/tests/native_distributed_ndv_test.cpp) 使用受管 Metadata 枚举和[本地切分](optimizer-statistics.md#ndv-managed-slice)。固定一个 8,192 行文件，四个行组各 2,048 行，将切分目标设为 1 字节以强制每任务只读一个完整行组。关闭装箱、后台 NDV 采集和文件缓存观测。沿用单文件实验的双 Worker、两桶、COUNT(*)、AQE 关闭、开关顺序和计时口径。四个任务的实际组数由 DuckDB 按 file_row_number 取区间独立分组确认，另核对生产阶段合计与诊断查询选中输出。没有在默认 128 MiB 目标下测大文件。

| 键 | 每任务组数点值 | 实测局部总行数 | 开时 PLAIN 点值（字节） | 物化字节 开 / 关 | 首轮 ms 开 / 关 | 反序 ms 开 / 关 |
|---|---|---:|---:|---:|---:|---:|
| 混合 | 4、17、1、1 | 23 | 368 | 4,175 / 2,013 | 32.82 / 32.64 | 34.35 / 31.86 |
| 稀疏重复 | 各 257 | 1,028 | 16,448 | 12,789 / 12,927 | 33.27 / 34.07 | 35.20 / 33.68 |
| 稀疏唯一 | 缺失，仅上界 2,048 | 8,192 | 缺失 | 57,875 / 52,259 | 34.39 / 36.99 | 37.84 / 34.82 |

**覆盖。** 混合列依次包含带 NULL 的三个非空键、17 个键、常量和全 NULL。另两列分别将行号对 257 取余及直接使用行号，再乘 1,000,003。最终返回 19、257、8,192 行。按[行组证据规则](optimizer-statistics.md#ndv-slice)，两档开启的 24 条任务诊断中，16 条 row-group-ndv 点值均与精确组数一致。唯一键的四个列块均缺少 distinct_count，两轮共 8 条 rows-only 诊断没有点值，上界碰巧等于实测。关闭时按 65,536 字节换算，限有点值的两列，PLAIN 较小的一侧与实测物化量方向一致 1/2，与计时中位数方向一致 1/4。未将缺失点值计为预测。三列关闭后的中位数变化依次为 −0.57% / −7.24%、+2.40% / −4.32%、+7.55% / −7.96%。没有定位物化量反转的具体编码开销。

**证据。** 基于 `48e701740` 的本地 Release，`20261222T061642Z-ec9710df` 的 native_distributed_ndv 共 23 项通过，包含单文件、装箱和两条受管读取路径的切分回归。切片实验 72 次请求全部通过双向 EXCEPT ALL，计时样本 48 个。各档规划、执行至结果就绪、下载中位数分别在 13–15、17.5–22、0.475–0.640 ms。复用单文件实验命令，提取本用例 d06_ 记录。报告目录保留 `slices.log`、`slices.csv`、`slices.sha256`，IT、主程序、Metadata 的 SHA-256 前缀依次为 `8c7cbbcd1d99`、`c352f593f41c`、`936d58ae2e33`。

补充 rows-only 原因断言后，IT 摘要为 `8f1c537a4e83`。切片用例两次均通过。`20261222T062224Z-ef36968e` 的 PackedOccurrences 触发[双 Worker 参与断言](optimizer-statistics.md#ndv-map-placement)，同制品 `20261222T062329Z-33890428` 全部 23 项通过。该次单节点参与的具体原因未确认。合入双 Worker 夹具修复后，Release `20261222T062928Z-244b1846` 的 23 项通过。表内计时保留首轮完整样本。

### D06 行组切片的 Shuffle 编码成本

**结论。** 混合键的 23 行局部结果比 8,192 行原始键占用更多存储，主要线索是原始键从字典编码中获益。控制非空片段数后，关闭字典使两侧差距从 2,162 缩至 489 字节，缩小 77.4%。关闭列统计后差距仍为 1,896 字节。四档均未消除反转。继续保留 P07 和写入默认值。

**对照方法。** [ManagedSliceShuffleEncoding](../../modules/query/integration/tests/native_distributed_ndv_test.cpp) 复用上一节同样的造数、切分、聚合和参考校验。沿用[写入实验入口](../testing/runner.md#受管行组的-shuffle-编码对照)，各组合独立启动 Master 和两个 Worker 进程，使用同一受管表版本，固定同一 P07 档下各列的计划。只统计选中的生产阶段。每项一次 trace，计量存储字节，未测稳定时延、网络传输或压缩 CPU 收益。下表每格为 P07 开 / 关，均取自同一诊断制品。

| 分组列 | 默认 | 关 Bloom | 关字典 | 关列统计 | 每侧非空 Parquet 片段 |
|---|---:|---:|---:|---:|---:|
| 混合 | 4,175 / 2,013 | 4,175 / 1,806 | 4,175 / 3,686 | 3,707 / 1,811 | 6 |
| 稀疏重复 | 12,789 / 12,927 | 12,373 / 10,703 | 12,453 / 11,055 | 12,037 / 12,535 | 8 |
| 稀疏唯一 | 57,875 / 52,259 | 57,459 / 52,259 | 60,303 / 52,259 | 57,123 / 51,891 | 8 |

**定位。** 混合列按四个行组分别对照。关字典后局部结果各任务字节均不变，而直接写原始键的任务分别增加 462、514、697、0 字节。第四个行组全 NULL。关闭 Bloom 只使原始键合计减少 207 字节。稀疏重复列关闭 Bloom 后，物化量较小的一侧从开变为关。稀疏唯一列关闭字典后，局部结果增加 2,428 字节，原始键不变。字典收益取决于实际写出的键和状态列分布，不能将其视为每行恒定成本。

**源码依据与限制。** 核对 DuckDB 2.0.0 的 [COPY 选项](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_extension.cpp)、[StandardColumnWriter](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/include/writer/templated_column_writer.hpp) 和 [PrimitiveColumnWriter](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/writer/primitive_column_writer.cpp)。字典为空或已满时改用其他编码，写字典时也可能构建 Bloom。关闭字典会连带改变相关路径，表内各列差值不能相加分摊。对照了 [Bloom 测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/copy/parquet/bloom_filters.test) 和[字典测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/copy/parquet/dictionary_compression_ratio_threshold.test)中的元数据检查，未运行上游套件。[现有写入器](../../modules/engine/executor/src/output_writer.cpp)复用原生选项，关列统计使用[诊断补丁](../../patches/duckdb/0002-shuffle-parquet-options.patch)。未逐页拆分编码、压缩和文件元数据。

**证据。** 基于 `b1b8581f4` 的本地 Release 诊断构建 `20261222T072152Z-df80ed53`，24 个 IT 用例通过。编码用例的 24 次结果均与 DuckDB 双向 EXCEPT ALL 一致。96 个 Map 写入记录逐任务与片段输出字节核对，合计与选中 Exchange 及阶段输出一致，没有失败或重试。原始日志、任务表和摘要见报告目录 `encoding.log`、`encoding.csv`、`encoding.sha256`。诊断库、IT、主程序 SHA-256 前缀分别为 `77081b7765a9`、`e7ff88627b9d`、`508417c688e8`。普通 Release `20261222T072319Z-6f50e261` 同样通过 24 个 IT 用例，IT 与主程序摘要前缀为 `35513fc5bae6`、`bc9dac7a85cf`。三档共 18 个组合的物化字节均与诊断构建相同。上述编码实验在关闭 Master 前先停止 Worker。双 Worker 持续心跳期间的停机验证见 [Master 生命周期](../design/master.md#master-heartbeat-shutdown)。

<a id="d06-encoding-choice"></a>
### D06 Shuffle 编码选择 · 保留默认

**先验证一个问题。** 固定 P07 与分桶，对所有消费者都完整扫描的临时 Shuffle，关闭 Parquet Bloom 能否稳定缩短请求耗时？保留 DuckDB 原生字典选择与列统计。当前没有自动选择器，不新增公开参数。P07 继续独立决定聚合阶段，编码实验不能改变计划合法性。

**配对复核。** 以上述诊断版 `encoding.csv` 为准（SHA-256 前缀 `e6e4886ce781`），按 P07、分组列和 Map 编号配对。每组四档各一条，行数和非空片段数一致。下表的节省量为默认字节减实验字节，正值表示写得更少。每个 P07 档各有 12 对，合计仅描述这个样本。

| 单独关闭 | 变小 / 持平 / 变大（任务对） | P07 开节省字节 | P07 关节省字节 | 单任务节省范围（字节） |
|---|---:|---:|---:|---:|
| Bloom | 15 / 9 / 0 | 832 | 2,431 | 0 至 556 |
| 字典 | 8 / 9 / 7 | −2,092 | 199 | −697 至 469 |
| 列统计（仅诊断版） | 24 / 0 / 0 | 1,972 | 962 | 5 至 188 |

在普通构建可用的三个实验档中，每个任务关闭 Bloom 的字节数都小于或等于默认和关字典。因此即使事后逐任务选最小值，也只与固定关 Bloom 持平。这批数据无法支持按 NDV 设置编码阈值。总共少写的 3,263 字节中，2,224 字节来自 P07 关闭的稀疏重复列。该列默认时 P07 开少写 138 字节，关 Bloom 后反而多写 1,670 字节。比较 P07 必须固定写入策略，不能把编码差异计入聚合收益。

**读写边界。** DuckDB 2.0.0 的 [ParquetReader](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_reader.cpp) 可用 Bloom 排除行组，[上游测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/copy/parquet/bloom_filters.test)包含等值探测。即使 [Shuffle](../design/execution/shuffle.md) 按完整 payload 取回数据，解码时仍需单独核查谓词下推。[原生文件输入](../../modules/query/native_fragment/src/task_file_inputs.cpp)的 `private_file_query` 默认使用 1024 加输入端口，[扫描注册](../../modules/query/native_fragment/src/fragment_sources.cpp)对端口大于等于 1024 且无需原生值编解码的列允许过滤下推，`FileScan::forward` 将过滤器传给 Parquet。下文用指定 Worker 任务验证了 BIGINT 等值过滤可以触发 Bloom 裁剪。

[写入器](../../modules/engine/executor/src/output_writer.cpp) 在 COPY 绑定前读取 Worker 进程级实验配置，无法由该配置表达每个 Exchange 的消费条件。

| 判定顺序（拟议） | 行为 |
|---|---|
| 已显式指定实验档 | 沿用现有 trace 要求、诊断构建限制和非法配置报错，不自动覆盖 |
| 非临时 Shuffle、空桶，或自动选择未经验证、未启用 | 沿用原路径，空桶仍不写 Parquet |
| 有消费者可能做 Bloom 裁剪，或无法证明所有消费路径都完整扫描 | 保留默认。共享、复用以及 AQE 可能改写消费路径时也须覆盖所有可能读者 |
| 已证明完整扫描，且独立对照满足下述验收 | 才可考虑仅关闭 Bloom。由查询规划侧在生产前确定，写入器按固定选择绑定，同一输出重试保持一致 |

首轮决策禁止使用本次写完才得到的行数、片段数、字节或耗时。未绑定时证据不足就用默认，绑定后写入失败沿用原有失败和重试路径，不在同一输出中途换档。现有协议不传递上述选择，本轮不改协议或执行路径。

### D06 消费端 Bloom 裁剪 · 固定任务验证

**结论。** 保留默认 Bloom。完整扫描未探测 Bloom，但命中可下推的等值过滤时，即使整个块已经传到消费 Worker，Bloom 仍能跳过一个行组的解码。过滤值存在时仍须读字典页。这个反例排除了“一律关闭也不会失去读端裁剪”的假设。它没有证明保留 Bloom 的端到端耗时更短。

[双 Worker 测试](../../modules/cluster/worker/tests/native_fragment_network_test.cpp)用一个 Hash 桶写出 8,192 行 BIGINT 偶数键，0 到 510 各重复 32 次。两档都核对同一行组的最小值、最大值、字典和 Bloom 元数据，默认档还用 DuckDB `parquet_bloom_probe` 确认 201 可以被排除。每次读取启动独立接收进程，按选中输出和摘要跨 Worker 读取，结果与直接生成的数据做双向 EXCEPT ALL。每格为默认 / 关 Bloom，按该次 Shuffle 输入路径合计。

| 消费条件 | 两档各返回行数 | Bloom 检查 | 有 Bloom 的检查 | Bloom 排除行组 | 读取字典页 |
|---|---:|---:|---:|---:|---:|
| 完整扫描 | 8,192 | 0 / 0 | 0 / 0 | 0 / 0 | 1 / 1 |
| k = 201，范围内缺失 | 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 1 |
| k = 200，存在 | 32 | 1 / 1 | 1 / 0 | 0 / 0 | 1 / 1 |
| k = 512，范围外 | 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

**口径。** [诊断补丁](../../patches/duckdb/0002-shuffle-parquet-options.patch)的 `bloom_checks` 表示满足检查条件，即使文件没有 Bloom 也可计数。只有 `bloom_rejects` 直接记录原生 `BloomFilterExcludes` 排除。两档对 201 和 200 各检查一次列统计，均未由统计排除。512 未观察到行组统计检查，不能据此指定更早的裁剪位置。诊断库的[追踪开关](../../patches/duckdb/0001-parquet-diagnostics.patch)现读取 `LEMO_QUERY_TRACE_ENABLED=1`。旧构建未发出内部事件时不能按零次处理。

**验证范围。** [复跑入口](../testing/runner.md#shuffle-消费端-bloom-对照)使用本机两个独立 Worker 进程，验证固定片段的写入、交换和读取。没有经过 PG、Master 规划或 AQE，不推断生产查询中出现这类谓词的频率。未运行 DuckDB 上游套件。 基于 `021304974` 加本次改动，诊断 Release `20261222T083816Z-8f40ccc2` 与普通 Release `20261222T083848Z-f5821c62` 均通过 `native_shuffle_bloom`、网络与启动前取消三个入口。每个构建的八组结果均一致，上表内部计数来自诊断版，原始摘录及摘要见该报告目录的 `bloom.log` 和 `bloom.sha256`。

<a id="d06-bloom-cost"></a>
### D06 双 Worker 端到端成本 · 保留默认 Bloom

**结论。** 24 个场景中，关闭 Bloom 后没有一个在正反两种顺序下均达到耗时中位数降低至少 10%、四轮至少三轮更快的门槛。按未舍入数值，12 个场景交换顺序后快慢反转。即使没有过滤条件，写得更少也不足以支持自动关闭。P07、生产写入默认值和 trace 要求保持不变。

**对照。** [测试入口](../testing/runner.md#shuffle-bloom-成本对照)每次运行两个本地 Worker 进程。主对照固定同一文件的 131,072 行，k 为 0 到 510 的偶数。按 k 和第二个键分组，第二键取模 8 或 128，得到 2,048 或 32,768 行，排序后写一个 Hash 桶。窄状态只写 COUNT(*)，宽状态另写 COUNT(v)、MIN(v)、MAX(v)，状态值分别为 1 和 4 列 BIGINT。过滤位于跨 Worker 读取侧，按 k 合并。两个窄状态对照分别令局部结果的 k 全 NULL 或唯一，均保持 32,768 行。全 NULL 时三个等值条件都不命中。

每格为关闭 Bloom 相对默认的耗时中位数变化，默认先跑 / 关闭先跑，负值表示关闭更快。字节列为默认 / 关闭。两种顺序都从生产任务提交计至最终结果下载完成，含状态轮询、摘要获取、跨进程传输和两侧执行。右侧四列独立比较，不跨不同输出量比较耗时。

| 局部结果与状态 | 物化字节 | 全扫 | k = 201 | k = 200 | k = 65536 |
|---|---:|---:|---:|---:|---:|
| 2,048 窄 | 2,842 / 2,204 | +7.01% / -7.62% | +6.15% / -8.74% | -5.96% / +3.24% | +6.18% / -13.82% |
| 2,048 宽 | 19,842 / 19,148 | -6.45% / -8.49% | +0.94% / +1.16% | -0.88% / +11.22% | -2.00% / -4.09% |
| 32,768 窄 | 5,247 / 4,383 | -0.88% / +8.01% | +2.19% / -0.63% | -2.46% / -1.37% | -0.38% / -1.33% |
| 32,768 宽 | 284,128 / 283,208 | +1.37% / -4.44% | -1.55% / -8.23% | +1.77% / +2.88% | -0.55% / -0.03% |
| 全 NULL 窄 | 132,421 / 132,368 | +0.13% / +0.63% | -1.99% / -1.13% | +0.13% / +1.20% | +1.01% / +1.01% |
| 唯一窄 | 131,982 / 131,876 | +0.01% / -0.03% | -5.43% / +4.25% | +1.14% / -0.51% | -2.29% / +4.66% |

**反例。** 2,048 行窄状态全扫少写 638 字节（22.4%），正序从 4.507 增至 4.823 ms，反序从 5.108 降至 4.719 ms。该布局查询 65536 时，反序快 13.8% 且四轮都快，正序却慢 6.2%。全 NULL 和唯一键默认档的 k 列都没有 Bloom，仍有其他列写出 Bloom。不能用整块节省量推算单个过滤键的裁剪收益。

**成本与限制。** 48 组顺序对照中，默认 / 关闭两档的生产段中位数再取中位为 5.181 / 5.157 ms，消费及取回段为 1.888 / 1.883 ms。按进程统计，生产 Worker 的累计 CPU 中位数为 90.93 / 89.99 ms，消费 Worker 为 50.42 / 50.18 ms。峰值 RSS 中位数分别为 64.79 / 64.80 MB 和 52.81 / 52.81 MB（十进制）。进程计数含启动、预热、四轮计时和清理，不能分摊为单次读写成本。该轮为本机共享环境，未测 PG、Master、AQE、并发、多机带宽及内存压力。未从小幅差异推断因果。

**证据与重开条件。** 基于 `021304974` 和本地改动，普通 Release `20261222T085649Z-3faab4d5` 的计时程序 SHA-256 前缀为 `af9511b409fe`。480 次含预热均与单阶段直接聚合双向 EXCEPT ALL 一致，384 次计时。每档物化大小稳定。报告目录保留 `cost.log`、`summary.csv`、`replay.py` 和 `cost.sha256`。初筛 `20261222T084929Z-737a6890` 同时改变了输入量，`20261222T085119Z-25bc96dc` 单独编译了写入器，两轮均未合入本表。最终版共用执行器写入器，仅计时目标提供独立的 trace 校验。普通 Worker 拒绝无 trace 的 no-bloom 请求，诊断版 `20261222T085748Z-e58a35a3` 也已复验该拒绝路径和读取计数。若大块、带宽受限或高并发场景中出现可复验的收益，再验证写前能否识别所有消费者及其谓词。只有独立样本上优于固定策略才考虑自动选择。

<a id="dpp-cost"></a>
## D07 动态分区裁剪 · 保留现状

**初筛。** [独立准备实验](../testing/runner.md#独立动态分区裁剪对照)只切换 S08。开时只允许复用广播，此处没有可复用广播，作为基线。关时允许独立准备。两轮交换顺序，在只命中一个分区时，独立作业需使请求中位数下降至少 10%，四次按序至少三次更快，且命中全部分区时回退不超过 5%，才考虑进一步验证。两种命中范围返回行数不同，只在相同查询内比较。两档都关闭 P05，实验不能代表生产默认组合。

**源码边界。** Spark 4.0.1 [PartitionPruning](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PartitionPruning.scala#L114-L190) 和 [DynamicPartitionPruningSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala#L565-L595)区分复用、列统计和回退比例。[本地规则](../../modules/query/execution/src/dynamicpruning/partition_pruning.cpp)同样要求独立准备的预计节省严格大于代价，独立模式缺少逻辑大小时还可用运行时过滤扫描的行数估算。[绑定](../../modules/query/integration/src/query_preparation.cpp)检查目录修订、快照、表标识和元数据位置，再交给[原生准备](../../modules/query/integration/src/native_read_planning.cpp)安装子查询结果并发布键。日志记录了统计开关和回退值，不能证明某次实际采用了哪种估算。未执行上游测试，本项不涉及 DuckDB 任务内过滤或 Doris 运行时过滤器。

**正式观测。** 报告 `20261221T072612Z-8355a262`，`runs/pg-iceberg-97wadvh0/dpp-cost.json`。基于 `531550bfa` 的本地 Debug，主程序与 PG 模块 SHA-256 前缀为 `fb04b6572a71`、`94d7a49e086a`。四次启动的双 Worker 资源配置一致。48 次查询逐次核对完整结果、主查询生产阶段行数、键发布与读取事务释放，无阶段重试。每次允许独立准备都发布对应的 1 或 12 个键。下表按档展示，第二轮实际先关后开。变化按未舍入中位数计算，括号内为独立作业按序更快的次数。文件列为诊断查询目标表去重路径数量及这些文件的存储总字节，不能据此推断实际 I/O。准备列为四次计时查询中，从首次阶段运行到键发布的 Master 日志时间差中位数，不含此前规划或后续主查询准备。

| 轮 | 命中分区 | S08 | 四轮请求 → 中位数 (ms) | 关闭后变化 | 文件 / 字节 | 准备 (ms) |
|---|---:|---|---|---|---:|---:|
| 1 | 1 | 开 | 178.4 / 185.8 / 179.6 / 186.2 → **182.7** | — | 12 / 104,796 | — |
| 1 | 1 | 关 | 189.1 / 195.2 / 195.8 / 240.4 → **195.5** | +7.0% (0/4) | 1 / 8,779 | 20.0 |
| 1 | 12 | 开 | 470.4 / 416.9 / 413.0 / 411.4 → **415.0** | — | 12 / 104,796 | — |
| 1 | 12 | 关 | 424.7 / 421.0 / 436.5 / 432.0 → **428.4** | +3.2% (1/4) | 12 / 104,796 | 20.0 |
| 2 | 1 | 开 | 206.6 / 177.3 / 171.5 / 196.0 → **186.7** | — | 12 / 104,796 | — |
| 2 | 1 | 关 | 186.3 / 169.6 / 179.6 / 179.2 → **179.4** | -3.9% (3/4) | 1 / 8,779 | 19.0 |
| 2 | 12 | 开 | 369.8 / 380.4 / 405.0 / 374.5 → **377.5** | — | 12 / 104,796 | — |
| 2 | 12 | 关 | 404.4 / 386.6 / 393.2 / 391.2 → **392.2** | +3.9% (1/4) | 12 / 104,796 | 18.0 |

**判定。** 保留 S08 默认只复用广播。命中一个分区时，目标表生产阶段从 24,576 行减至 2,048 行，但请求首轮慢 7.0%，反序快 3.9%，均未达门槛。命中全部分区时，两轮分别慢 3.2% 和 3.9%。本地文件合计仅约 102 KiB，不能推出远程大文件的盈亏分界。待有更大快照或高延迟存储，再固定结果规模，用 Release 对照实际读取字节、过滤侧重复扫描、键发布等待与并发，另测真实广播复用。暂不调整 S09 或 S10。

**验证范围。** 规则测试 spark_plan_dynamic_pruning_filters 核对不同值数、缺统计与成本相等的边界。native_independent_dpp_execution 和 native_broadcast_join_rdd_execution 核对双 Worker 独立准备与广播绑定，PG 原有 14 项 Join 裁剪和新实验通过。共享环境自检 110 项通过，runner 自检 117/118，既有 PG 覆盖清单断言期望 9 项、实际 10 项，整体报告失败。先导报告 `20261221T072302Z-6e5f11dd` 未纳入表格，正式版增加逐请求生产行数检查和准备区间记录。未改生产路径，未注入恢复故障。

<a id="scan-runtime-filter"></a>
## D08 扫描运行时过滤 · 保留现状

**初筛。** [本地双 Worker 对照](../testing/runner.md#广播键行过滤对照)在相同文件和查询下只切换 O12。关闭后客户端请求中位数至少降低 10%，且四次按序至少三次更快，才交换开关顺序复测。各档独立启动，首轮仅用于筛选。固定右侧广播，关闭 AQE，未评估自动选广播的命中率。

**生效边界。** [候选](../../modules/query/integration/src/rdd_graph/attachments.cpp)从 Inner Hash Join 经独占的 Hash Exchange 回溯到扫描。本次探测侧是单键 DISTINCT。[准备](../../modules/query/integration/src/query_preparation.cpp)在分区裁剪后绑定，合计至多 16 项。[键未就绪](../../modules/query/runtime_filter/src/program.cpp)时[调度器](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)可暂缓该阶段，[默认等待预算](../../modules/query/runtime_filter/include/lemo/runtime_filter/program.hpp)为 100 ms。约 1 MiB 的限制用于键域引用描述，不能视作键值总量上限。[Worker](../../modules/cluster/worker/src/scan_preparation.cpp)可跳过获取失败的可选输入，取消仍向上传播。[扫描绑定](../../modules/query/native_fragment/src/scan_preparation.cpp)用 DuckDB 半连接提前筛选，保留最终 Join。

**上游依据。** Spark 4.0.1 [InjectRuntimeFilter](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala#L55-L76) 和 [InjectRuntimeFilterSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/InjectRuntimeFilterSuite.scala#L300-L310)核对 Bloom 构建侧与应用侧门槛。DuckDB 2.0.0 [ShouldBuildBloomFilterInSink](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/join/physical_hash_join.cpp#L380-L405)会比较建表侧与探测侧估算，[内连接测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/join/inner/test_inner_join_filter_pushdown.test)核对过滤下推结果。另查下表 Doris 的 IN 集合放弃逻辑。本次只借鉴分开衡量键数量与过滤效果的思路，未迁移 Bloom 或上游阈值，未运行上游测试。

**正式观测。** `20261221T074808Z-cd454483`，基于 `3cd069e74` 的本地 Debug，主程序与 PG 模块 SHA-256 前缀为 `fb04b6572a71`、`94d7a49e086a`。六档探测输入摘要及资源一致，同布局的构建侧摘要相同。每档诊断查询都有两台 Worker 参与，规划绑定一项或零项行过滤，分区绑定为零。每次开启都收到四份就绪记录，关闭时均为零。每轮初始探测输入 65,536 行，表中是局部去重后的 Shuffle 输出行和物化字节，未直接测量 Parquet 解码行数。列出四次客户端耗时，变化按未舍入的中位数算，括号为关闭更快的次数。末列对应 `runs/pg-resident-catalog-<后缀>`。

| 构建键 / 匹配键 | O12 | 四次请求 → 中位数 (ms) | 关闭后变化 | 输出行 / 字节 | 启动差 (ms) | 就绪 (ms) / 准备 (µs) | 后缀 |
|---|---|---|---|---:|---:|---:|---|
| 32 / 32 | 开 | 246.2 / 193.7 / 191.1 / 204.0 → **198.8** | — | 128 / 4,220 | 4 | 7.5 / 54.8 | `fhcgi7m2` |
| 32 / 32 | 关 | 248.4 / 191.5 / 190.9 / 194.4 → **193.0** | -2.9% (3/4) | 32,768 / 135,080 | 0 | — | `0o66yyh2` |
| 8192 / 32 | 开 | 251.7 / 196.6 / 194.6 / 195.5 → **196.1** | — | 128 / 4,220 | 4.5 | 7.5 / 69.8 | `9gbwebgt` |
| 8192 / 32 | 关 | 304.5 / 188.2 / 195.0 / 203.4 → **199.2** | +1.6% (1/4) | 32,768 / 135,080 | 0 | — | `eqsa8vzp` |
| 8192 / 8192 | 开 | 325.7 / 316.4 / 261.6 / 317.0 → **316.7** | — | 32,768 / 135,080 | 4.5 | 12 / 70.7 | `9qorra5p` |
| 8192 / 8192 | 关 | 339.4 / 266.7 / 309.0 / 303.1 → **306.1** | -3.3% (2/4) | 32,768 / 135,080 | 0 | — | `_6a5pj5m` |

启动差为探测阶段与构建阶段开始运行的时间差。就绪为构建阶段开始至最后一项 Worker 输入就绪。两者均取四轮中位数，按同机毫秒日志计算，包含调度，不能当作纯等待时间。准备取 16 个任务的 `prepare_ns` 中位数，仅含可选输入准备，不含 DuckDB 半连接。跨布局的结果大小不同，耗时只在同一布局内比较。

**判定。** 保留 O12 默认开启。两种稀疏布局都将输出从 32,768 行降到 128 行。全命中时不减行，关闭快 3.3%，四次仅快两次。没有一组达到复测条件。不能仅按 8,192 个键决定是否放弃。重开时用 Release 固定结果规模，增加并发和广播延迟，测量解码行数、半连接开销、实际传输及超时占比。当前没有实测延迟注入或可供规划直接使用的匹配率。

**验证范围。** 先导 `20261221T074346Z-0901950a` 验证小键集开启。首轮 `20261221T074433Z-94f77893` 的关闭档把 NULL 也计入局部分组，实际普通内等值连接每文件输出 8,192 个非空键，结果多重集正确。修正夹具后六档均通过，另用 `20261221T074855Z-612e230e` 复验原广播夹具。首轮的 pg_distributed_subqueries_boundaries、native_broadcast_join_rdd_execution、runtime_filter_contract、master_control、cluster_scan_preparation_unit 和 catalyst_runtime_filter_optional 均通过，覆盖资格、超预算、未就绪释放、可选读取失败、取消和 Bloom 边界。首轮 runner 自检 117/118，既有 PG 覆盖清单断言期望 9 项、实际 10 项，首轮报告整体失败。

<a id="shuffle-coalescing"></a>
## D09 Shuffle 读分区合并 · 保留现状

**初筛。** [双 Worker 分组聚合实验](../testing/runner.md#shuffle-读分区合并对照)固定 16 个写桶，保持 AQE 开启，只切 A02。相同文件和 SQL 下，关闭后取完结果的请求中位数至少下降 10%，四次按序至少三次更快，才交换开关顺序复测。每档独立启动，组数不同时返回行数也不同，仅在同一组数内比较。

**依据。** Spark 4.0.1 [CoalesceShufflePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala#L59-L103)按兼容组分配并行度，[ShufflePartitionsUtil](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L48-L75)限制目标大小。核对了[聚合结果和读取数](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/CoalesceShufflePartitionsSuite.scala#L97-L131)及[多输入桶数不一致、最小并行度](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/ShufflePartitionsUtilSuite.scala#L96-L220)用例，未执行上游测试。

本次 PG 原生读取由[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)在 Exchange 准备完成后传入可调度槽位数。[物化发布](../../modules/query/integration/src/native_read_adaptive_preparations.cpp)使用各桶存储字节，[组预算](../../modules/query/execution/src/adaptive/coalesce_shuffle_partitions.cpp)和[连续区间](../../modules/query/execution/src/adaptive/shuffle_partitions_util.cpp)沿用上述算法。固定两个 Worker 各两槽，单组目标按总字节除以 4 向上取整，再限制在 1 MiB 至 64 MiB。下列三档据此推算的目标为 1,048,576、1,048,576、1,827,189 字节。最小目标和相邻小段合并会影响最终任务数，四槽不保证产生四个读任务。原始生产桶保持不变。

**正式观测。** `20261221T081921Z-61727bd8`，基于 `a253acc5d` 的本地 Debug，主程序与 PG 模块 SHA-256 前缀为 `fb04b6572a71`、`94d7a49e086a`。同组开关两档的四文件内容摘要、资源及生产输出字节相同。各档六次执行的读任务数一致，结果全部核对，无阶段重试。诊断查询中两个 Worker 都参与，64 个 Map 与桶组合各出现一次，每个读任务覆盖连续区间。最大档合并后分别读取桶 0–2、3–5、6–9、10–15。

下表列四次客户端请求和中位数，按未舍入值计算变化，括号内为关闭更快的次数。读阶段为同四次最终阶段耗时中位数，含最终聚合和输出。最长任务只取另一次开启跟踪的诊断查询中读任务的最大 `task_ns`，不能与计时轮直接相减或推断尾延迟分位数。末列对应 `runs/pg-resident-catalog-<后缀>`。

| 组数 | A02 | 四次请求 → 中位数 (ms) | 关闭后变化 | 物化字节 | 读任务 | 读阶段 (ms) | 最长任务 (ms) | 后缀 |
|---:|---|---|---|---:|---:|---:|---:|---|
| 256 | 开 | 209.4 / 178.4 / 190.6 / 186.4 → **188.5** | — | 136,877 | 1 | 35.1 | 108.0 | `dpow1j7f` |
| 256 | 关 | 300.2 / 256.9 / 253.3 / 251.4 → **255.1** | +35.4% (0/4) | 136,877 | 16 | 61.0 | 7.0 | `5n8gy_ca` |
| 16,384 | 开 | 571.9 / 564.6 / 534.6 / 535.6 → **550.1** | — | 1,926,689 | 1 | 42.7 | 36.1 | `ksvfk2yx` |
| 16,384 | 关 | 552.1 / 586.2 / 611.7 / 581.5 → **583.9** | +6.1% (1/4) | 1,926,689 | 16 | 52.3 | 9.8 | `abswd265` |
| 65,536 | 开 | 1613.9 / 1530.4 / 1582.7 / 1612.4 → **1597.5** | — | 7,308,755 | 4 | 38.5 | 29.7 | `ex0tgok_` |
| 65,536 | 关 | 1626.9 / 1537.2 / 1686.0 / 1594.8 → **1610.8** | +0.8% (1/4) | 7,308,755 | 16 | 61.0 | 9.7 | `35k73mux` |

**判定。** 保留默认合并和现有目标。小档单读任务的诊断耗时较长，但关闭后请求中位数增加 35.4%，中档增加 6.1%，大档增加 0.8%。没有一档达到反序复测条件。未尝试中间目标，不能据此判断中档一个任务最优。若在并发或热点负载下反复出现槽位空闲且读阶段成为瓶颈，再以 Release 交替测量不同目标、逐任务尾延迟、资源占用和请求耗时。

**验证范围。** 先导 `20261221T081839Z-984f9720` 只跑最大档开启。正式六档和 spark_shuffle_partitions_util、dataset、native_aqe_read_occurrences、native_aqe_read_occurrences_coalesce_off、native_aqe_read_occurrences_missing_proof、native_aqe_repartition_shared_loss 通过，另覆盖空桶、组预算、兼容读取、关闭规则、证明缺失及共享物化丢失。runner 自检 117/118，既有 PG 覆盖清单断言期望 9 项、实际 10 项，整体报告失败。

<a id="adaptive-broadcast"></a>
## D10 物化后 Join 修订 · 保留现状

**初筛。** [本地双 Worker 左外连接](../testing/runner.md#物化后广播-join-对照)只切 A03，初始禁用自动广播，关闭合并以观察原桶。两侧都先按键重分区。相同数据下，关闭 A03 后请求中位数至少下降 10% 且四次按序至少三次更快，才交换开关顺序复测。每档独立启动，按序比较只用于初筛。D05 的强制初始广播没有同样的前置工作，不能合并比较。

**源码边界。** [规划入口](../../modules/query/integration/src/native_read_planning.cpp)在覆盖初始门槛前冻结运行时阈值，A03 开启时默认 10 MiB，关闭时为 -1。[选择器](../../modules/query/catalyst/src/optimizer/join_selection_helper.cpp)区分运行时统计和初始估算。[动态规则](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)只读取已经发布的 Map 统计，按非零字节桶比例严格落在 (0, 0.2) 判断稀疏。左外连接只能广播右侧。当右侧自身不稀疏、左侧已知稀疏时抑制右侧广播。已有策略提示优先，A17 默认 0，常规正建议值下不偏好 Shuffle Hash。允许改写仍须经过[原生计划重编译](../../modules/query/integration/src/native_source_replan.cpp)和[图安装](../../modules/query/integration/src/aqe_observer/source_observer.cpp)。

**上游依据。** Spark 4.0.1 [DynamicJoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala#L40-L102)和 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L699-L767)核对了稀疏侧、外连接和统计到达顺序。沿用这套判定，本地以原生阶段和 [Worker 读取链接](../../modules/cluster/worker/src/server.cpp)核实实际消费。上游用例允许多次尝试等待特定结果，这里保留所有轮次。未执行上游测试。

**本地对照。** Debug `fb04b6572a71`、PG `94d7a49e086a`，每台 Worker 2 槽、4 线程、共享预算 512,000,000 字节。按输入文件 SHA-256 和资源状态核对各组。除标注外为 16 桶。首轮按密集小表开关、密集大表关开、稀疏开关执行，再反序复测达标组。追加 2 桶沿用密集大表的同一批文件，先开后关，仍关闭合并。仅分区数取默认值。

“左 / 右”表示先记录完成的来源，“广 / 原”表示该轮有追加广播阶段或保留三阶段计划。顺序不等同于决策时的统计可见性。追加字节列为计时轮中切换一次的输出量，四轮均未切换记 0。每个夹具在 `runs/pg-resident-catalog-<后缀>` 留有计划和事件。括号为按序关闭更快的次数。

| 左侧 / 右表行数 | A03 | 四次请求 → 中位数 (ms) | 关闭后变化 | 完成顺序与策略 | 左 / 右 / 追加物化字节 | 夹具后缀 |
|---|---|---|---|---|---|---|
| 密 / 256 | 开 | 522.4 / 507.5 / 500.7 / 458.0 → **504.1** | — | 左广 左广 左广 右广 | 158,630 / 9,436 / 9,436 | `5vrs9aw8` |
| 密 / 256 | 关 | 470.3 / 406.7 / 400.2 / 409.5 → **408.1** | -19.0% (4/4) | 左原 左原 左原 左原 | 158,630 / 9,436 / 0 | `o6s2d0uu` |
| 密 / 8192 | 开 | 538.1 / 478.6 / 522.4 / 467.4 → **500.5** | — | 左广 右广 右广 左广 | 158,630 / 103,223 / 103,223 | `l2u8k288` |
| 密 / 8192 | 关 | 493.8 / 422.3 / 428.1 / 422.5 → **425.3** | -15.0% (4/4) | 右原 左原 左原 左原 | 158,630 / 103,223 / 0 | `_0akpza_` |
| 疏 / 256 | 开 | 429.7 / 471.2 / 483.1 / 357.2 → **450.4** | — | 左原 右广 右广 左原 | 69,864 / 9,436 / 9,436 | `kb1iih2q` |
| 疏 / 256 | 关 | 458.2 / 381.6 / 402.1 / 388.2 → **395.2** | -12.3% (2/4) | 右原 左原 左原 左原 | 69,864 / 9,436 / 0 | `z619c4aw` |
| 密 / 8192（2 桶） | 开 | 542.2 / 402.7 / 471.6 / 410.2 → **440.9** | — | 左广 左广 左广 左广 | 134,832 / 94,226 / 94,226 | `v_p0g974` |
| 密 / 8192（2 桶） | 关 | 427.1 / 367.1 / 389.4 / 325.7 → **378.2** | -14.2% (4/4) | 右原 右原 右原 左原 | 134,832 / 94,226 / 0 | `d_p63aai` |

**反序复测。** 每档重新启动并独立预热。

| 左侧 / 右表行数 | A03 | 四次请求 → 中位数 (ms) | 关闭后变化 | 完成顺序与策略 | 左 / 右 / 追加物化字节 | 夹具后缀 |
|---|---|---|---|---|---|---|
| 密 / 256 | 开 | 494.7 / 418.7 / 511.5 / 502.1 → **498.4** | — | 左广 左广 右广 右广 | 158,630 / 9,436 / 9,436 | `g7ci99l4` |
| 密 / 256 | 关 | 501.9 / 450.8 / 482.7 / 487.7 → **485.2** | -2.6% (2/4) | 左原 左原 左原 右原 | 158,630 / 9,436 / 0 | `yi_869k3` |
| 密 / 8192 | 开 | 563.2 / 563.4 / 558.9 / 528.3 → **561.0** | — | 右广 右广 右广 右广 | 158,630 / 103,223 / 103,223 | `swio3jnd` |
| 密 / 8192 | 关 | 505.2 / 430.4 / 397.0 / 408.9 → **419.7** | -25.2% (4/4) | 右原 右原 左原 左原 | 158,630 / 103,223 / 0 | `zxzjqpf0` |
| 密 / 8192（2 桶） | 开 | 433.9 / 368.6 / 388.6 / 393.1 → **390.9** | — | 左广 左广 左广 左广 | 134,832 / 94,226 / 94,226 | `ujcbg1sx` |
| 密 / 8192（2 桶） | 关 | 398.0 / 334.1 / 344.2 / 367.7 → **355.9** | -8.9% (4/4) | 左原 左原 左原 右原 | 134,832 / 94,226 / 0 | `4xuqzod6` |

**实际消费。** 16 桶密集组诊断中，左侧 64 个非空块均读取一次。原计划按桶读右侧 16 块。改写后先读这 16 块，再由 16 个最终任务各读全部 16 个广播块，共 256 条广播读取记录。2 桶对应 4 条。稀疏组左侧只读桶 0、9 共 8 块，开启时诊断用了广播，四次计时中两次保留原计划。读取记录包含可能命中缓存的访问，不能换算成网络流量。探测侧的读布局也会变化，未单独分离调度、读取、计算与返回耗时。

**判定与重开条件。** 16 桶、右表 8,192 行时，关闭 A03 两轮分别节省 15.0% 和 25.2%，值得保留为回归样本。小右表、2 桶的反序改善分别只有 2.6% 和 8.9%，稀疏组首轮仅两次更快。保留 A03 和现有阈值。当前只测了单机双 Worker、强制初始重分区且不合并的左外连接，无法据此确定在哪个字节数或并行度应放弃广播。若在常规合并、跨机及更大探测侧仍稳定复现，且能在决策时取得可信的接收任务数，再评估按追加物化量和读取扇出拒绝候选，同时保留广播有利的反例。未改生产执行、恢复语义或开关。

**最终脚本回归。** 追加两桶用例后按注册顺序重跑八项。16 桶大表差距收窄至 1.8%，稀疏组四次计时均保留原计划，单独的诊断请求则触发广播并追加物化 9,436 字节。没有一档在所有观测批次都稳定通过初筛。

| 左侧 / 右表行数 | A03 | 四次请求 → 中位数 (ms) | 关闭后变化 | 完成顺序与策略 | 左 / 右 / 追加物化字节 | 夹具后缀 |
|---|---|---|---|---|---|---|
| 密 / 256 | 开 | 557.4 / 517.1 / 529.5 / 488.2 → **523.3** | — | 右广 右广 右广 右广 | 158,630 / 9,436 / 9,436 | `0fjs8z5a` |
| 密 / 256 | 关 | 461.8 / 400.5 / 410.1 / 469.2 → **435.9** | -16.7% (4/4) | 左原 左原 左原 右原 | 158,630 / 9,436 / 0 | `dhss87s_` |
| 疏 / 256 | 开 | 469.4 / 421.6 / 385.5 / 408.8 → **415.2** | — | 左原 左原 左原 左原 | 69,864 / 9,436 / 0 | `5jnemkfx` |
| 疏 / 256 | 关 | 455.5 / 413.9 / 390.2 / 396.7 → **405.3** | -2.4% (3/4) | 左原 左原 右原 左原 | 69,864 / 9,436 / 0 | `5akpzphe` |
| 密 / 8192 | 开 | 599.5 / 494.3 / 544.9 / 494.9 → **519.9** | — | 右广 左广 右广 左广 | 158,630 / 103,223 / 103,223 | `y0qbygp2` |
| 密 / 8192 | 关 | 560.1 / 512.3 / 499.0 / 509.3 → **510.8** | -1.8% (2/4) | 左原 左原 左原 左原 | 158,630 / 103,223 / 0 | `v2v2e94r` |
| 密 / 8192（2 桶） | 开 | 444.3 / 368.1 / 383.5 / 373.4 → **378.5** | — | 左广 左广 左广 左广 | 134,832 / 94,226 / 94,226 | `d87qe56i` |
| 密 / 8192（2 桶） | 关 | 425.8 / 365.5 / 372.6 / 354.3 → **369.1** | -2.5% (4/4) | 左原 左原 左原 左原 | 134,832 / 94,226 / 0 | `yx25apg3` |

**验证索引。** 本地 `runs/test-runner` 下首轮 `20261221T083937Z-edb2adb5`，六个 PG 用例及 `spark_query_stage`、`spark_aqe_optimizer`、`catalyst_join_selection_helper`、`native_read_planning`、`native_aqe_source_graph` 通过，覆盖阈值与提示、候选拒绝、安装和选中 Attempt 丢失。该批 runner 自检 117/118，PG 覆盖清单断言预期 9 份、实际 10 份。反序小表关开、大表开关依次为 `20261221T084508Z-2c7afa41`、`20261221T084525Z-ae2e16cd`、`20261221T084542Z-2f117b64`、`20261221T084559Z-13ce045b`。两桶开关、关开依次为 `20261221T084629Z-af19849b`、`20261221T084650Z-bdb01b61`、`20261221T084720Z-0ce4edaf`、`20261221T084737Z-569e8cd5`。最终八项 `20261221T084754Z-1d48904c` 全部通过。未做远端或并发负载验证。

<a id="d10-release"></a>
### D10-01 Release 复测 · 保留现状

**默认配置下未复现稳定退化。** 关闭 A03 后，首轮请求中位数增加 0.5%，反序降低 3.6%，均未达到 10% 门槛。保留现有规则和默认值，暂不引入成本模型。

本地 Release 主程序 SHA256 前缀 `14c8ebae4069`、PG 模块 `31b2f2876620`。[用例和复测方法](../testing/runner.md#物化后广播-join-对照)沿用上面的左外连接，双 Worker 串行，每个 Worker 共享模式、2 槽、4 线程、512,000,000 字节。固定组沿用原控制条件，合并组只恢复默认 A02，默认组沿用分区数、初始策略、AQE 和小文件装箱的默认值，关档仅关 A03。所有组统一使用夹具的 2500 ms 结果租约。各组初始计划均有两个 Hash Exchange。每格依次列 A03 开 / 关的四次请求中位数（ms）、关闭后的变化和按序更快次数。首轮按注册顺序，稀疏达标组、历史大表及默认对照另起进程交换开关顺序复核。两轮分别统计。

| 配置 / 桶数 | 左侧 / 右表行数 | 首轮 | 反序 | 开档实际广播次数（首轮 / 反序） |
|---|---|---|---|---|
| 固定 16 | 密 / 256 | 238.5 / 221.8，-7.0%，4/4 | — | 4 / — |
| 固定 16 | 密 / 8192 | 242.7 / 235.5，-3.0%，1/4 | 274.2 / 256.8，-6.3%，2/4 | 4 / 4 |
| 固定 16 | 疏 / 256 | 275.7 / 211.1，-23.4%，3/4 | 549.4 / 226.2，-58.8%，4/4 | 2 / 2 |
| 固定 2 | 密 / 8192 | 201.4 / 202.9，+0.7%，2/4 | — | 4 / — |
| 合并 16 | 密 / 256 | 236.9 / 217.8，-8.1%，3/4 | — | 4 / — |
| 合并 16 | 密 / 8192 | 248.8 / 229.2，-7.9%，4/4 | 278.9 / 221.2，-20.7%，4/4 | 4 / 4 |
| 合并 16 | 疏 / 256 | 205.3 / 204.0，-0.6%，3/4 | — | 1 / — |
| 合并 2 | 密 / 8192 | 202.4 / 205.4，+1.5%，1/4 | — | 4 / — |
| 默认 2 | 密 / 8192 | 195.9 / 197.0，+0.5%，1/4 | 228.3 / 220.0，-3.6%，4/4 | 4 / 4 |

**实际消费。** 16 桶密集组开启广播时，合并使最终任务从 16 降为 1，追加的广播阶段仍有 16 个任务。首轮诊断读块链接从 336 降为 96，关档均为 80。默认组左侧四文件装成两个 Map，开关档分别有 8 和 6 条链接。链接数不能直接换算为网络流量。诊断独立执行，计时轮逐请求按阶段判定，关档均无追加阶段。

**剩余疑点。** 只有固定 16 桶稀疏组两轮都过初筛。每轮开档四次中仅两次转广播，反序连保留原计划的两次也耗时 371.3 和 508.1 ms。恢复合并后首轮差距仅 0.6%。[D10-02](#d10-timing) 进一步核对了稀疏组的阶段时序。当前样本不足以归因，未覆盖跨机、并发或稳定受益的广播负载。

首轮 `20261222T103531Z-586ea133` 18 项，反序同日按稀疏、固定大表、合并大表、默认组依次为 `103738Z-dbcfac84` / `103747Z-80c3bce7`、`103800Z-c7cf898c` / `103810Z-7aacc660`、`103819Z-3022fec1` / `103828Z-487f6ab0`、`103836Z-7c5d4366` / `103844Z-3e8f930c`。156 次结果多重集一致，其中计时 104 次，任务无失败或重试。26 次诊断均有两个 Worker 参与。首轮报告目录保留 `d10-requests.csv` 和 `d10-reverse.csv`，可按查询 ID 回查夹具。

<a id="d10-timing"></a>
### D10-02 稀疏输入决策时序 · 保留现状

**统计顺序能解释本次选型，关闭 A03 的收益未稳定复现。** 沿用 D10-01 Release 制品、输入摘要、双 Worker 资源和结果核对。复用固定组两轮和合并组首轮的 24 次稀疏计时，另用 [同一入口](../testing/runner.md#物化后广播-join-对照) 按开、关、关、开独立启动四次固定 16 桶用例。新增 16 次计时，四次预热和四次独立诊断均不计时。下表按各轮分别计算，单位 ms。

| 固定组 | A03 开的四次请求 | A03 关的四次请求 | 中位数 开 / 关 | 关闭后变化及胜次 | 开档广播轮次 |
|---|---|---|---|---|---|
| 复核一 | 354.5 / 304.7 / 179.5 / 186.7 | 241.0 / 186.9 / 184.8 / 202.4 | 245.7 / 194.7 | -20.8%，2/4 | 1、2 |
| 复核二 | 273.8 / 211.7 / 229.3 / 213.2 | 268.6 / 193.6 / 202.8 / 222.0 | 221.2 / 212.4 | -4.0%，3/4 | 3 |

**物化与决策。** [DAG 调度器](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)提交选中输出、记录阶段完成，再由[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)调用[物化观察者](../../modules/query/integration/src/aqe_observer/source_observer.cpp)发布统计。按同一查询的历史事件顺序判断哪侧先完成，无法精确计量规则计算时间。40 次计时中，A03 开档右侧先完成 8 次，均注册广播作业、追加构建阶段，左侧先完成 12 次，均保留原计划。关档 20 次均未广播。开档从最后输入完成到最终阶段启动，广播组 14–72 ms（含构建），保留组 0–2 ms。两侧输入可并行，不能累加阶段耗时。

**拖尾发生在多个阶段。** 计时请求中有 5 次出现同一轮同一 Attempt 换 Worker 再派发，共 8 个任务（左输入 2、广播构建 2、最终阶段 4）。两次派发间隔 54–60 ms，重新派发后 Master 记录的 running 至选中仅 1.4–2.8 ms，均比同阶段倒数第二个选中任务晚 50–60 ms。[调度代码](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)在提交返回 busy 且可保留准备预算时，释放原绑定、等待 50 ms 再选 Worker，沿用 Attempt 身份。日志符合该路径，未直接记录触发 busy 的具体原因。复核一前两次左侧在广播构建前就已换 Worker，落后右侧 55、59 ms，最终阶段又各出现一次换 Worker。不能把这些等待全计为广播成本，也不能将其直接换算为可节省时间。

**反例与边界。** D10-01 反序固定开档没有重复派发。其最慢请求 701.0 ms 中，Master 规划阶段 207 ms、执行阶段 127 ms（含广播构建 19.5 ms）、游标打开至关闭 222 ms、接入 1 ms。客户端计时减去 Master 创建至游标关闭还剩约 144 ms，缺少更细的同期证据。只核对了本地共享环境，未测主机争用。[D10-03](#d10-admission) 进一步核对了准入等待。

按 `request_id` 关联规划，按 `query_id` 关联阶段，再按阶段、轮次、任务、Attempt 顺序核对 `master/logs/scheduling.log` 的派发与 `master/logs/query-history.log` 的选中 Worker。计时及独立诊断合计 50 个请求、1,076 个选中任务。新增报告依次为 `20261222T115356Z-4fb257fe`、`20261222T115406Z-db979944`、`20261222T115413Z-0cdeb1e6`、`20261222T115421Z-a19d1360`。本地 `runs/d10-02/` 保留时间轴、逐请求表与离线分析脚本。

<a id="d10-admission"></a>
### D10-03 任务准入与 Worker 重选 · 保留现状

**先区分发送前未获许可和远端拒绝。** 稀疏组补采中，两个拖尾任务的首次派发都没有对应的提交 RPC 记录。原 Worker 在每段等待内各完成了 5 个随后派发的任务。现有证据不支持把整个等待归因于 Worker 持续满槽，也不足以确认某次锁竞争。保留 A03 和现行退避。

| 样本 | 调度派发 | 选中任务 | 配对的提交 RPC | 同一 Attempt 换 Worker |
|---|---:|---:|---:|---:|
| D10-02 稀疏计时 40 次 | 856 | 848 | 未开 trace | 8 |
| D10-01、D10-02 独立诊断 30 次，含密集组 | 538 | 536 | 536 | 2，均为密集组 |
| 本次稀疏组独立诊断 1 次 | 39 | 37 | 37 | 2 |

复用相同 Release 主程序和 PG 模块。补采沿用 [固定 16 桶](../testing/runner.md#物化后广播-join-对照) `sparse_probe_on`，预定最多 8 次，首次独立诊断出现重选即停。首个用例即复现，不能用来估算发生率。按请求、查询、阶段、轮次、任务、Attempt 与 Worker 注册身份核对派发、成功诊断和选中输出。按 trace、客户端 span 与服务端父 span 配对提交，再从状态通知关联 Attempt。573 对提交两端均记录成功。日志有界，计时请求不能借用诊断的 RPC 结论。

**本次现场。** 查询 `1abc5a2fcfa4ee9ced2cc7ec00b3bf82` 以 Master 进入 execution 为零点，时间单位 ms。原节点端口 65475，重选后 65473。两个任务的提交记录均只对应第二个 Worker，后续都选中了 Attempt 0。最后一列是同阶段最晚与次晚选中的时间差，不能当作可节省的请求耗时。

| 阶段与任务 | 首次派发 → 重选 | 提交开始 | 选中 | 原节点随后派发的 5 项全部选中 | 阶段拖尾 |
|---|---|---:|---:|---:|---:|
| 广播构建 S4 T8 | 16 → 77 | 77.176 | 79 | 23 | 56 |
| 最终阶段 S3 T5 | 88 → 148 | 148.840 | 152 | 107 | 45 |

**如何解释。** [Registry](../../modules/cluster/membership/src/registry.cpp)按有效代次核对预留与活动任务。[TaskSetManager](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)在预留后记录派发，随后才检查[发送许可](../../modules/query/runtime/master/include/lemo/master/dispatch_fence.hpp)。[提交客户端](../../modules/cluster/worker/src/client.cpp)可能因本地未获许可、预算到期或远端 Busy 返回明确未接纳。[Worker](../../modules/cluster/worker/src/server.cpp)还会独立检查注册、资源就绪和内存准入，[任务运行时](../../modules/cluster/worker/src/task_runtime.cpp)在执行退出时释放槽位。成功可见与退出之间存在窗口，正常终态推送在释放后。既有日志没有同步的槽位快照，未证实本次存在资源视图偏差。

**退避边界。** [重选](../design/master.md#busy-target-reservation)沿用原接纳截止时间。当时即使调度器被唤醒，未到 `next_submit` 仍会跳过该任务。仅依靠 Worker 释放通知无法覆盖本地未获许可的情况。[D10-04](#d10-reasons) 已补充分类观测。提交结果未知仍须维持原围栏，不得直接重用身份。

补采 `20261222T122913Z-e1221d7c`，集成验证 `20261222T122730Z-c1e6ee45` 覆盖许可竞争、明确未接纳与重选、结果未知、成功可见但执行尚未退出。夹具验证路径存在，无法回推原 8 次的具体原因。本地 `runs/d10-03/` 保留时间轴、派发与 RPC 明细和离线复核脚本。

<a id="d10-reasons"></a>
### D10-04 提交准入原因观测 · 已验证

**两次重选都发生在 Master 取得发送许可之前。** [诊断事件](../design/master.md#busy-target-reservation)均为 `dispatch_permit`、`not_admitted`，第一次派发未进入提交 RPC。一次转广播，一次保留原计划。只定位本次两条记录，不能回填 D10-02、D10-03 的原因。未改调度策略、重试期限、RPC 协议或 A03。

本地 Release 主程序 SHA256 前缀 `c83a112b244f`，PG 模块 `31b2f2876620`。按 [D10-01 固定组](../testing/runner.md#物化后广播-join-对照)独立运行 8 次 `sparse_probe_on`，输入文件摘要和双 Worker 资源一致。全部 48 次取完结果并核对多重集。40 次关闭跟踪的请求（含预热）均未输出新事件。8 次独立诊断共 202 条派发、200 个选中任务、200 对成功的提交 RPC，均用状态通知关联到对应 Attempt。第 3、4 次各出现一次重选，其他 6 次无重选。下表时间相对 Master 进入 execution，单位 ms。

| 轮次 / 最终阶段 | 策略 | 首次派发 / 未获许可 | 再派发 | 提交开始 | 选中 | 两次派发间隔 | 同阶段最后两项选中时间差 |
|---|---|---:|---:|---:|---:|---:|---:|
| 3 / S3 T2 | 广播 | 27 | 80 | 80.180 | 83 | 53 | 41 |
| 4 / S3 T4 | 保留 | 12 | 68 | 68.692 | 71 | 56 | 48 |

**恢复策略评估。** [查询围栏](../../modules/query/runtime/master/include/lemo/master/dispatch_fence.hpp)尝试取得终态锁，失败时返回空许可。[调度锁](../../modules/cluster/membership/include/lemo/cluster/scheduling_signal.hpp)已有竞争后解锁通知。原实现仍以 `next_submit` 限制最早重试时刻。事件本身不能指认持锁方。后续[本地许可重试](#d10-permit-retry)复用现有通知和定时兜底，未按两次样本拟合退避参数。

对照 Spark 4.0.1 的 [CoarseGrainedSchedulerBackend](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala#L150-L178)、[TaskSchedulerImpl](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala#L853-L866) 和 [TaskSchedulerImplSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala#L199-L220)。任务终态归还核心并触发资源提供，另有周期唤醒及失败后重新请求资源，测试核对核心不足时不派发。仅借鉴事件与定时兜底的组合，保留本地许可、预留和未知发送围栏，未运行上游测试。

本地 `runs/d10-04/` 的 `samples.csv` 关联八份原报告，`tasks.csv`、`delays.csv` 及 `report.html` 可按任务复核。调度集成验证见 `20261222T125029Z-9e034fee`，客户端 15 项单测见 `20261222T130032Z-2107c989`。定义等待的单测按到期和撤销分别驱动回调，只核对原因和返回值。共享单机小样本，未测并发和跨机负载。

<a id="d10-permit-retry"></a>
### D10-05 本地发送许可的事件驱动重试 · 已验证

**本地许可竞争的等待缩短，整条查询未证实稳定加速。** [重试合同](../design/master.md#busy-target-reservation)只允许明确未接纳且未取得查询许可的 Attempt 首次按执行通知提前重试。未收到通知或再次竞争失败，仍按 50 ms 退避。保留原截止时间、绑定校验、预留与发送预算、取消和未知提交围栏。无新增开关，A03 和 Worker 资源策略不变。沿用 [D10-04 的 Spark 依据](#d10-reasons)，本地按查询许可通知触发，不能由普通资源变化直接越过退避。

按 D10-04 的本地 Release、固定 16 桶、双 Worker 和 `sparse_probe_on` 夹具，先新版、切回旧版、再恢复新版。主程序 SHA256 前缀分别为 `c7622c7febfd`、`c83a112b244f`、`c7622c7febfd`。PG 模块 `31b2f2876620`、输入摘要和资源配置一致。每组独立启动 8 次，每次预热 1 次，关 trace 计时 4 次，另开 trace 诊断 1 次，144 次完整行多重集均一致。

| 组别 | 诊断派发 / 选中 | 诊断中本地许可重选间隔（ms） | 计时请求中位数（ms） | 计时转广播次数 |
|---|---|---|---:|---:|
| 新版首轮 | 237 / 232 | 0、5、0、0、1 | 271.8 | 9/32 |
| 旧版复核 | 202 / 200 | 53、51 | 246.9 | 12/32 |
| 新版复核 | 217 / 216 | 1 | 239.8 | 6/32 |

诊断按同一查询、阶段、轮次、任务和 Attempt 关联两次派发，核对原目标的 `dispatch_permit`、`not_admitted`、提交 RPC 和最终选中身份。0 ms 表示同一毫秒刻度。新版 6 个重选任务至多晚于同阶段其他任务 1 ms，旧版 2 个各晚 37 ms。关 trace 时新版首轮第 7 组第 2 个计时请求仍有一次同一任务连续三次派发，间隔 0 和 60 ms，无法据此确认拒绝原因。共享主机、按批运行且实际广播次数不同，局部拖尾变化不能直接换算为查询收益。未验证跨机或并发负载。

调度测试见 `20261222T131732Z-45838da0`，包含提前与延迟通知、兜底、重复竞争、准备预算已满、原截止时间、实际锁竞争与取消，以及原有远端 Busy 和未知提交回归。补测 `20261222T133134Z-fd5884a5` 覆盖执行通知与资源通知隔离、Job 重绑、未知提交后许可拒绝和超时原因。本地 `runs/d10-05/index.html` 汇总各批逐次耗时、时间轴和原始报告。D10 的 Join 策略保持现状。

<a id="d10-order"></a>
### D10-06 稀疏输入的派发顺序与广播选择 · 保留现状

**完成顺序解释了三批样本里全部 96 次计时决策。** 沿用 [D10-05](#d10-permit-retry) 的数据和制品，按查询关联历史、调度日志及 `adaptive-join.json`。左、右输入分别为 69,864 和 9,436 字节。右侧先完成的 27 次都注册了广播作业，左侧先完成的 69 次都保留原计划。两输入完成时间没有同毫秒并列。另计预热与诊断共 48 次，右先 13 次、左先 35 次，均符合相同关系。

| 计时组 | 右侧在前四个任务中 | 右侧排第五仍先完成 | 右侧先完成且广播 | 左侧先完成且保留 |
|---|---:|---:|---:|---:|
| 新版首轮 | 8 | 1 | 9 | 23 |
| 旧版复核 | 12 | 0 | 12 | 20 |
| 新版复核 | 6 | 0 | 6 | 26 |

**五个输入任务竞争四个槽。** 按 Master 派发序号，取阶段、轮次、任务和 Attempt 的首次派发。左侧四个任务，右侧一个。前四只表示派发序号，有一次第四个任务派发时首个输入任务已经选中。右侧进入前四的 26 次均先完成。排第五的 70 次有一次反例，晚派发 6 ms，仍早完成 2 ms。[调度器](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)按阶段 ID 遍历可调度的任务集，[任务集](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)还要检查准备状态、预算和可用资源。现有日志无法确定每轮哪些任务已准备好，也无法据此证明调度策略导致了波动。

[动态 Join 选择](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)只使用已物化的 Map 统计。左外连接右侧可构建广播，若此时已知左侧大量分区为空，规则会抑制右侧广播。完成顺序是统计可见性的间接证据，日志没有记录每次规则读取统计的瞬间。不能把前四个任务的派发顺序用作选型条件。

**60 ms 个案。** 新版首轮第 7 次启动、第 2 个计时请求（`283eb5bc41418778c056121e18130479`）即上面的反例。以广播注册为 0 ms，右、左输入分别在 −5、−3 ms 完成，广播构建在 +14 ms 完成。最终阶段 S3 T8 第 1 轮 Attempt 0 在 +29、+29、+89 ms 派发，最后一次更换 Worker，+94 ms 选中，晚于同阶段倒数第二项 54 ms。因此这次重派影响最终阶段，发生在选型之后。按[重选路径](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)，同一 Attempt 首次同毫秒重选符合一次提前重试，此后再次未接纳须按 50 ms 退避。未开启跟踪，无法区分第二次许可竞争、客户端额度不足、远端 Busy 等[未接纳原因](../../modules/cluster/worker/src/client.cpp)，也不能将 60 ms 全算作许可等待。

整合复验单列，未混入上表。相同数据、SQL 和资源下，`1439f4279`（`20261222T140113Z-f733b85a`）计时 4 次中右侧先完成并广播 1 次。发布版 `7fc527bf4`（`20261222T140929Z-78f7abc5`）计时 4 次及预热、诊断均左侧先完成并保留原计划。两次运行均通过完整结果对照，不能据此推断广播频率变化。

本地 `runs/d10-06/report.html` 关联逐次报告、决策和重派记录。保留 A03、派发顺序与重试上限。若继续调查，优先在独立诊断请求中关联任务准备完成、首轮资源分配和每次准入原因。

<a id="d10-wait"></a>
### D10-07 是否等待另一侧统计 · 保留现状

**不新增固定等待或参数。** 右侧先完成时，稀疏与密集输入都可能在几毫秒内等到左侧。只有完成顺序不足以预测是否该放弃广播。现有日志能区分阶段完成、广播注册和阶段启动，不能直接计量规则读取统计、候选生成和安装之间的耗时。

**上游对照。** Spark 4.0.1 [AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L283-L354)取到一个完成事件后取走已排队的其他事件，发布结果或清理失败，再按需重规划。没有为另一个输入额外设置等待窗口。[DynamicJoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala#L51-L86)只使用已物化且有 Map 统计的阶段。[SPARK-37753 测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L679-L717)明确允许左外连接右侧先完成时未能抑制广播，重试以观察左侧稀疏时的分支。只读核对，未执行上游测试。

**本地边界。** [物化观察者](../../modules/query/integration/src/native_adaptive_result_action.cpp)接收完成回调并推进规划。[AQE](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)批量处理已入队事件，跳过已退役输出，先处理失败再尝试重规划。[原生候选](../../modules/query/integration/src/native_adaptive_spark_plan.cpp)等待准入期间，新的完成与失败事件保留在队列，回执后恢复处理。[DAG](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)在父输出就绪后才调用[阶段准备](../../modules/query/runtime/master/src/query/coordinator.cpp)。因此即使广播在两侧完成后才注册，也不能断定选型时已读到两侧统计。[本地规则测试](../../modules/query/execution/tests/query_stage_test.cpp)还区分左侧稀疏、两侧稀疏和广播资格。

**实测。** 复用 [D10-06](#d10-order) 的 96 次稀疏计时。27 次广播中右侧先完成 1–50 ms，中位 2 ms。广播注册和构建启动均在左侧完成后 2–6 ms。最后输入完成到最终阶段启动的中位间隔为广播组 18 ms、保留组 1 ms。两组由运行时顺序形成，不能把差值当作避免广播的收益。两次整合复验的 8 次计时另列。密集反例取 [D10-01](#d10-release) 固定 16 桶的 `dense_small_on` 和 `dense_large_on` 共 12 次计时，均广播，其中右先 3 次，分别早 1、3、3 ms。密集小表有一次同样追加 9,436 字节。制品不同，不跨组比较耗时。

**离线估算。** 只对右先样本，假设完成时间不变、完成即统计可用，完成差不大于窗口算覆盖。累计等待为逐次取窗口与完成差的较小值再求和。实际等待可能与已有工作重叠，覆盖不保证改变决策。时间戳只有毫秒精度。

| 假设上限（ms） | 稀疏覆盖 / 27 | 稀疏累计（ms） | 密集覆盖 / 3 | 密集累计（ms） |
|---:|---:|---:|---:|---:|
| 1 | 11 | 27 | 1 | 3 |
| 2 | 20 | 43 | 1 | 5 |
| 3 | 23 | 50 | 3 | 7 |
| 5 | 23 | 58 | 3 | 7 |
| 10 | 25 | 75 | 3 | 7 |
| 50 | 27 | 117 | 3 | 7 |

**重开条件。** 先在独立诊断请求中关联同一候选的统计可见性、生成、准入回执和广播注册。若确有左侧统计已可用但错过本次决策的情况，再评估不增加等待的做法。需保留失败、取消、失效和单一候选约束，并以相同制品验证稀疏收益和密集代价。本地 `runs/d10-07/report.html` 可调窗口并链接逐次原始报告。

<a id="d10-visibility"></a>
### D10-08 广播候选安装前的统计可见性 · 保留现状

**安装前可以已有两侧物化结果，当前候选仍可能只用到一侧统计。** 当右侧先产生待准入的重规划候选，左侧随后完成时，左侧统计可随完成事件排队。安装校验会核对选中输出是否仍有效，不会为该候选重跑 Join 选择。保留 A03 和现有准入流程，不新增等待参数。

| 时点 | 能看到的内容与约束 |
|---|---|
| 输入完成 | [Shuffle 观察者](../../modules/query/integration/src/aqe_observer/source_observer.cpp)认证来源和代次，`settle_source` 构造 Map 统计，`deliver` 将事件入队。[完成回调](../../modules/query/integration/src/native_adaptive_result_action.cpp)记录物化快照并推进规划。 |
| 规则选型 | [DynamicJoinSelection](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)只读已物化 QueryStage 的统计。[AQE 控制器](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)在已有候选等待准入时暂停处理队列，后到的成功和失败事件都留待回执后处理。 |
| 准备与安装 | [原生重规划](../../modules/query/integration/src/native_coalesced_revision.cpp)编译暂存的物理计划，把已完成来源加入校验集合。[执行上下文](../../modules/query/runtime/master/src/recovery/execution_context.cpp)核对当前快照和选中身份，[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)校验并尝试安装。拒绝时保留原计划，安装后发现输入不一致则报错。回执结清后恢复队列处理。 |

[Spark 4.0.1](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L307-L355)处理同批完成事件，比较成本并采用候选后继续建阶段。Lemo 还需等原生计划准入回执。[上游左外连接测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L696-L716)覆盖统计顺序影响。[本地广播重规划用例](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)覆盖稀疏构建侧降级和候选拒绝。这些断言无法证明某次左侧完成事件在候选生成后才入队。本轮只读核对源码和既有报告。

**诊断复核。** 取 [D10-07](#d10-wait) 对应的 29 个夹具，每个只取一次开启跟踪的独立诊断，未混入计时请求。按查询和 trace ID 关联，使用同一进程的单调时钟。间隔从第二个输入的 `stage.completed_callback` 结束算起，准备指最终阶段首次 `stage.prepare`，转换指其中的 [`spark_read.lower_source_replan`](../../modules/query/integration/src/native_source_replan.cpp)。单位 μs，表内为中位数。

| 输入与实际决策 | 次数 | 第二个回调耗时 | 至准备开始 | 至原生 RDD 转换开始 |
|---|---:|---:|---:|---:|
| 稀疏，左先，保留 | 17 | 685.0 | 4.4 | 未出现 |
| 稀疏，右先，广播 | 9 | 54.6 | 4.3 | 263.0 |
| 密集，左先，广播 | 3 | 440.8 | 4.5 | 255.3 |

9 次稀疏广播的转换均在左侧完成回调结束后 224–305 μs 开始。12 次广播均记录一次编译复用，复用数为 2，不能据此推断规则读过两侧统计。回调时长也无法证明事件是否排队。现存日志缺少同一候选的生成时刻、当时两侧已发布的统计和准入前队列状态。逐次关联见本地 `runs/d10-08/report.html`。

<a id="d10-order-test"></a>
### D10-09 固定左右输入完成顺序 · 已验证

**右先时，候选可在左侧统计发布前生成，并在两侧原生结果已到达时按原身份接受或拒绝。** [双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)在 `source_broadcast_join_replan` 中通过扫描 URI 区分两侧，暂缓第二侧的任务预留，直到第一侧进入完成回调。规划线程串行处理事件，不靠睡眠或耗时阈值。本节稀疏组左外连接固定 4 桶，左侧恰好 1 桶非空，右侧至少 2 桶非空，稀疏比例门槛 0.5。三个场景都核对实际阶段、最终 Join 和 DuckDB 双向 `EXCEPT ALL`。

| 可单独选择的 IT | 第二侧完成回调进入时 | 准入及最终执行 |
|---|---|---|
| `native_aqe_broadcast_probe_first` | 仅左侧统计已发布，没有广播候选 | 保留 Shuffle，不新增广播构建阶段 |
| `native_aqe_broadcast_build_first` | 仅右侧统计已发布，已有广播候选 | 原候选获准，追加广播构建阶段，最终使用广播 |
| `native_aqe_broadcast_reject_build` | 同样已有广播候选 | 测试驱动拒绝广播，原候选收到拒绝回执，最终保留 Shuffle |

**核对边界。** 右先两例在原生提案中核对两侧物化快照，到取出回执、交给规划器前仍只有右侧统计可见。结果提交时，三个场景均已发布两侧统计。另对右先提案副本替换当前左侧快照并增加代次，[生产准入检查](../../modules/query/runtime/master/src/recovery/execution_context.cpp)在调用许可回调前拒绝过期来源。该组查询继续使用原始快照。真实丢块见 [D10-14](#d10-lifecycle)，安装写入中的失效未覆盖。

[上游依据和差异](#d10-wait)沿用 Spark 4.0.1 的已发布统计语义，本地额外验证原生准入回执。与 D10-08 的历史请求分开，受控样本不能反推其候选生成时刻。Release 共享运行 `20261222T144658Z-c16ac3c3` 覆盖三个新入口及原降级和投影场景。按表中顺序独立运行 `20261222T144819Z-282c4ead`、`20261222T144823Z-446d7bdf`、`20261222T144826Z-ab411467` 均通过。保留 A03、重规划和执行路径，无新增参数。

<a id="d10-precommit"></a>
### D10-10 广播候选安装前复核 · 设计与验证边界

**建议先只记录复核判断，保持现有准入结果。** [D10-09](#d10-order-test) 已证明原生输入快照和规划器可见统计存在时间差，尚未证明拒绝这类广播能加速查询。目标是在不等待、不发布排队事件、不新增用户参数的前提下，识别因探测侧统计晚到而可能多做的广播。目前仅在[受控测试](#d10-review-test)中调用只读判断，生产未启用，A03、A11、A15、A17 与默认行为均不变。

**最小范围。** 仅考虑 A03 开启、动态 Join 规则生效、无显式策略提示的单个等值左外连接。已安装计划必须能继续使用原有的双 Hash Shuffle，新候选只增加可选的右侧广播并改变该 Join 的消费方式。两侧必须各自唯一对应原始 Shuffle，且能证明生成候选时右侧统计已发布、左侧未发布。初始或必要广播、复用或共享输入、倾斜拆分、读分区改写、其他同时发生的计划变化，以及无法确认来源或规则状态的情况均走现有路径。不得只凭计划中出现 Broadcast 节点或阶段编号推断资格。

**复核位置与状态。**

1. 生成候选时，仅为当前候选保留规则实际看到的两侧统计可见性与输入绑定。关联查询、原计划版本、候选身份、Exchange、生产阶段和输出端口。不能从安装时的完成顺序倒推。拒绝、安装、失效或查询结束时随候选释放。
2. [协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)调用 `prepare_source_revision` 时，[原生准入](../../modules/query/runtime/master/src/recovery/execution_context.cpp)已提供选中快照一致性检查。建议在提交前的 `validate_source_revision` 路径内，原有校验通过后只读复核一次。使用同一提案的两侧快照，核对代次、选中 Attempt、端口和原始桶域，沿用[按桶统计口径](../../modules/query/integration/src/aqe_observer/common.cpp)。不得另取最新快照拼接，不读文件、不发 RPC、不消费规划事件。
3. [原生驱动](../../modules/query/integration/src/native_coalesced_revision.cpp)在安装后的 `finish` 也调用 `validate_prepared`。必须把策略判断与该共用函数分开，提交后不再改变决定。复核不构造新计划，也不调用第二次优化器。后续若允许实际拒绝，只能在提交前走现有拒绝回执，保留原计划，交还规划器处理队列。正常校验失败、过期、取消和执行错误仍走原处理，不能当成可忽略的统计缺失。

| 已通过原校验时的输入 | 观测结论 | 若后续获准启用 |
|---|---|---|
| 左侧统计晚到且稀疏，右侧有非空桶且不稀疏，其余资格均满足 | 记录建议拒绝及两侧桶数 | 仅拒绝当前可选广播 |
| 左侧不稀疏、两侧都稀疏、等于门槛、空桶域或任一侧全零 | 不建议拒绝 | 维持原准入 |
| 未到齐、无法唯一绑定、无选中 Map 或超出支持范围 | 跳过并记录原因 | 不等待，维持原准入 |

稀疏沿用 [DynamicJoinSelection](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp) 的严格条件，非零字节桶数大于零且占比小于本次查询的 A15。提取共用判定，保留右侧自身稀疏时外连接的优先分支。若会触发其他策略偏好则跳过。与 [Spark 4.0.1](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala#L51-L86) 的差异是在 Lemo 开启 trace 时于原生安装前多看一次已选中、尚未发布的输入统计。上游的[完成事件处理](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L307-L355)和[顺序测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L696-L716)没有提供这一准入步骤。

**验证与停止条件。**

- [D10-11](#d10-review-test) 已完成固定顺序的只读验证。[D10-12](#d10-policy) 已核对规划条件与输入校验异常。[D10-14](#d10-lifecycle) 已覆盖写入前取消和安装后丢块。[D10-17](#d10-summary) 在生产路径区分观测与准入。无法绑定输入或证明可选广播时跳过。
- 运行观测用现有诊断链路关联候选生成、准入、建议和实际回执。分开记录策略建议、Worker 能力拒绝和版本失效。不能将策略拒绝归入当前通用的 `worker-capability-rejected`。统计可复核次数、错判和额外处理时间。此处已发生原生编译，不把编译成本计入可节省量。
- 只有观测成立且另行确认改变准入后，才做行为对照。保持 A03 开启，比较仅复核行为不同的版本。使用[本地双 Worker 入口](../testing/runner.md#物化后广播-join-对照)，分别测试固定 16 桶稀疏、密集小表和大表、默认分区及合并，交换版本顺序。核对完整结果、广播构建、读取、回退和尾延迟。沿用 D10 初筛，稀疏组请求中位数至少下降 10% 且四次至少三次更快，再反序复核。建议密集及默认组中位数回退不超过 5%。未达标、未实际改变选型、出现重复候选或恢复异常，均保留现状。不能以减少广播次数替代请求收益。

<a id="d10-review-test"></a>
### D10-11 广播安装前只读复核 · 受控验证通过

[只读函数](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)与现有规则共用 [Spark 4.0.1 的稀疏判定](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala#L35-L86)。[单测](../../modules/query/execution/tests/query_stage_test.cpp)覆盖稀疏、密集、等于门槛、双稀疏、空域和全零，并验证缺失或相同 Shuffle、规则关闭、提示、其他策略及发布顺序不符时跳过。

[D10-09 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)仅在原计划无广播、待安装提案新增广播且原校验通过时复核。按提案绑定的两份快照和生产端口还原原始桶，核对右侧已发布统计，确认左侧在复核前后均未发布。建议只用于测试断言，不参与回执。

| 双 Worker 固定顺序 | 只读建议 | 实际结果 |
|---|---|---|
| 探测侧先完成 | 无广播提案，未调用 | 保留 Shuffle |
| 构建侧先完成，接受 | 建议拒绝一次 | 安装广播 |
| 构建侧先完成，注入拒绝 | 建议拒绝一次 | 拒绝后保留 Shuffle，后续非广播修订不再复核 |

本地 Release `20261223T075606Z-135da02b` 通过 49 个单测和 5 个双 Worker 场景，含广播降级及投影探测侧对照。三种固定顺序均与 DuckDB 双向 `EXCEPT ALL` 对齐。首轮 `20261223T074638Z-3777d5ed` 在拒绝后误检查后续修订，收紧到新增广播后通过。

<a id="d10-policy"></a>
### D10-12 从规划器读取广播复核条件 · 受控验证通过

[规划条件判断](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)由[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)调用。对原始输入计划和待安装候选分别查找唯一可见的物理 Join，要求从 Shuffle 左外连接改为右侧构建的广播 Hash 左外连接。两侧键和附加条件必须语义相同。缺少原始逻辑 Join 关联时跳过。提示读原始关联，避免把重优化推导的策略当成用户输入。

- 按查询配置读取广播门槛、A17 和 AQE 排除名单。与 Spark 4.0.1 [AQEOptimizer](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala#L45-L67) 及 [SPARK-32717](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L1468-L1482) 一致，排除规则按完整名称匹配。上游 [DynamicJoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala#L90-L117) 逐侧保留提示。这里任一侧有策略提示便跳过整次只读复核。
- [LateProbePlannerPolicy](../../modules/query/execution/tests/query_stage_test.cpp) 对照原始关联缺失、既有广播、无改写、多 Join、键或条件变化、左右提示、规则排除、关闭广播及其他策略。构建侧先完成时，复制真实提案，分别替换探测侧代次、在读取选中输入时抛出 `Cancelled`。两者都在[准入回调](../../modules/query/runtime/master/src/recovery/execution_context.cpp)之前终止，原提案仍按 D10-11 验证。
- 本地 Release `20261223T080919Z-a1f13c38` 通过 51 个单测和 5 个双 Worker 场景。仅覆盖选中输入校验期间的取消异常，未模拟真实查询取消与安装并发。生产接入见 [D10-17](#d10-summary)，无选型变化或收益结论。

<a id="d10-input-binding"></a>
### D10-13 广播候选与原 Shuffle 输入绑定 · 受控验证通过

[只读复核](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)新增输入绑定条件，缺失时跳过。[固定顺序夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)在候选出现时核对已安装与待安装的物理树，再沿用 D10-09 的候选身份及选中快照校验。仅证明这个单 Join 形状中两个输入的对应关系。生产准入、发布顺序和回执均未改变。

| 观察位置 | 接受条件 |
|---|---|
| 两个输入 | 两个不同的直接 Hash Shuffle，桶数一致。左右 Stage 对象分别保持原身份，拒绝编号相同的替代对象、共享或复用输入、倾斜和 AQE 读分区改写。 |
| 已安装 Join | 左外连接的键和附加条件与候选一致。SortMergeJoin 可带与子节点要求完全一致的局部排序，不接受全局排序或不同排序。 |
| 广播候选 | 探测侧直接沿用左 Stage。右侧新增广播，下面只允许原右 Stage 或一层全列同序投影。列身份、类型和元数据保持不变，允许非空列恢复为可空。Join 外层投影必须逐项相同。 |

对照 Spark 4.0.1 的 [QueryStageExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala#L189-L219)、[局部读取](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeShuffleWithLocalRead.scala#L58-L68)、[排序要求](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L220-L226)和[复用测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L521-L555)。Lemo 只在上述窄范围内给建议，复用和局部读取仍按原路径执行。

本地 Release `20261223T082224Z-2a6614a8` 通过 53 个单测及 5 个双 Worker 场景。[单测](../../modules/query/execution/tests/query_stage_test.cpp)覆盖匹配、输入调换、替代、复用、读改写及排序和投影边界。真实构建侧的 `IS NOT NULL` 使 Stage 键变为非空，投影恢复为可空。定向验证据此沿用[原生重规划](../../modules/query/integration/src/native_source_replan.cpp)的单向空值约束。构建侧先完成的接受和拒绝两例均仅建议拒绝一次，探测侧先完成时未触发。

绑定函数依赖规划器和原生准入检查，不独立验证 Hash 分区表达式与 Join 键的兼容性或广播模式。未做跨阶段共享分析，生产观测范围见 [D10-17](#d10-summary)。

<a id="d10-lifecycle"></a>
### D10-14 广播候选生命周期 · 受控验证通过

[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)用弱引用关联复核、安装及查询结束时的同一份执行图。收到安装或拒绝回执时清除待审身份和判断依据，保留建议供断言。取消未收到回执时，由关闭回调清理观察状态。每个场景单独创建查询和 Worker，仅共享固定输入文件。

| 场景 | 注入时机 | 验证结果 |
|---|---|---|
| `native_aqe_broadcast_cancel_build` | 已建议拒绝，[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)即将写入新图时调用 `request_cancel()` | 执行和关闭均收到 `Cancelled`，关闭一次，无安装或拒绝回执，无广播或结果任务派发。 |
| `native_aqe_broadcast_probe_loss` | 广播已安装，Result 已提交，在派发结果任务前删除选中探测侧的非空 Shuffle 块 | 触发 FetchFailed，仅失效并替换丢块的生产 Attempt，物化代次递增。图只安装一次，Result 只提交一次，无重复建议。与 DuckDB 双向 `EXCEPT ALL` 一致。 |

[原三种顺序](#d10-order-test)及两个新场景均在查询所有者退出后检查受审快照已释放。首次合跑 `20261223T083346Z-7741ddbd` 在拒绝场景过早要求查询返回即销毁快照，当时[编译所有者](../../modules/query/integration/include/lemo/cli/native_read_planning.hpp)仍存活。最终检查分别覆盖回执结算和资源销毁，未证明关闭回调返回时所有生产引用均已消失。

参考 Spark 4.0.1 [AQE 失败清理](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L876-L894)、[取消测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L912-L960)及 [FetchFailed](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2042-L2100) 和[重试测试](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1000-L1020)。Lemo 沿用已有的安装前取消检查与选中 Attempt 恢复。未改变生产重试、执行图提交或选型。

本地 Release `20261223T083523Z-f711b5c7` 通过 7 个广播场景。取消和丢块分别独立运行 `20261223T083625Z-172460c7`、`20261223T083629Z-145e0a0c` 通过。未覆盖写图期间并发失效、任意故障时序或生产观测开销。

<a id="d10-observation"></a>
### D10-15 广播复核的生产观测 · 设计边界

[D10-16](#d10-proposal) 已接入提案结果。[D10-17](#d10-summary) 已接入只读建议，保留原选型。

#### 现有证据能说明什么

| 位置 | 已有行为 | 解释限制 |
|---|---|---|
| [规划侧准备](../../modules/query/integration/src/native_adaptive_result_action.cpp) | `prepare_source_revision` 可以在一次调用内结算回执并继续处理排队的完成事件。部分候选在[编译或能力检查](../../modules/query/integration/src/native_coalesced_revision.cpp)时已回退。 | 协调器拿到空值时，无法区分未生成候选和内部已回退。不能用它统计全部规划尝试。 |
| [协调器](../../modules/query/runtime/master/src/query/coordinator.cpp) | source 分支在安装成功、`finish_source_revision` 返回且当前图核对通过后写 `adaptive_source_revision`。后面的 trace 事件 `adaptive_decision` 属于另一条选型路径。 | 缺少安装日志无法证明拒绝。已安装图也可能只修改读取方式，不能按事件数统计广播。 |
| [原生准入与提交](../../modules/query/runtime/master/src/recovery/execution_context.cpp) | 先检查修订次数和选中输入，再调用许可回调，之后复验来源和字节预算，提交前再次检查代次和 Attempt。开启 trace 的图提案传入可选诊断对象。 | 回调将 [Worker 能力检查](../../modules/query/runtime/master/src/query/adaptive_installation.hpp)与 source 校验短路串联。底层通用诊断将两种拒绝合并，协调器按实际返回的分支区分。准入通过也可能在写入前取消。 |
| [回执与关闭](../../modules/query/integration/src/native_coalesced_revision.cpp) | 安装成功后 `finish` 会再次调用 `validate_prepared`。失败或取消可直接进入关闭路径。 | 在共用校验函数内发事件可能重复计数。未收到回执的取消不能记为策略拒绝。 |

参考 Spark 4.0.1 [AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L357-L407) 的候选比较与计划更新，以及 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L65-L88) 对更新事件的观察。Lemo 另有原生准入、提交和回执，必须分别核对。实际覆盖见下节，未测线上事件覆盖率或开销。

<a id="d10-proposal"></a>
### D10-16 提案实际结果 · 本地验证通过

[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)复用默认关闭的查询 trace，通过[提案诊断](../../modules/query/runtime/master/src/query/source_proposal_trace.hpp)区分 Worker 短路拒绝、source 校验拒绝、预算限制、安装与回执异常。字段和统计口径见[运行观测](runtime-observability.md#source-proposal)。关闭时不分配提案序号、不为事件遍历图。开启时检查原图和候选图的 Stage 与 Exchange。提案记录不另发 RPC 或同步刷盘，广播复核读取的统计见下节。

本地 Release `20261224T004011Z-840f3dea` 的 11 个入口均通过。[诊断单测](../../modules/query/runtime/master/tests/coordinator_admission_test.cpp)覆盖关闭、重复摘要、接收器拒收、检查短路、预算和模拟回执异常。[双 Worker 用例](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)读取真实事件，验证探测侧先完成时没有新增广播样本，构建侧先完成时能区分安装与 source 拒绝，写入前取消没有完成回执，探测侧丢块恢复不重复记录。另用关闭 trace 的广播安装保留原成功事件。未注入真实写图中断或日志队列饱和。

<a id="d10-summary"></a>
### D10-17 关联广播建议与实际回执 · 本地功能验证通过

[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)仅在查询 trace 开启且原图无广播、候选图新增广播时传入可选定长摘要。[规划侧](../../modules/query/integration/src/native_coalesced_revision.cpp)先通过原有校验，再在同一次调用内复核。安装后校验不传摘要。观测异常记为跳过，原有准入返回值、回执、PG 和 RPC 不变。[字段说明](runtime-observability.md#source-proposal)区分建议原因与真实拒绝原因。

[规划器](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)等待提案准入期间不发布队列里的完成事件，因此校验时可直接检查两侧可见性。沿用 [D10-13](#d10-input-binding) 的单 Join 绑定，按生产 Stage 和端口从同一提案的两份选中快照临时还原桶字节，核对构建侧已发布统计。仅返回标量，不保留计划、快照或桶数组。复用 Spark 4.0.1 [DynamicJoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala) 的严格非空比例和外连接分支优先级。Lemo 额外观察尚未发布的探测侧，不提前发布或改写 Join。

本地 Release `20261224T013031Z-02ac1840` 的 13 个入口通过。与接入前 `20261224T004739Z-6f16be7f` 相同的[双 Worker 用例](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)中，探测侧先完成时无新增广播，构建侧先完成的安装、拒绝、写入前取消、丢块恢复各有一条新增广播事件。四例均建议拒绝（探测侧 1/4，A15 为 0.5），实际结果与基线一致。关闭 trace 的广播对照未请求摘要。保留和跳过的策略边界由 `spark_query_stage` 覆盖，未逐项验证对应的生产日志。

<a id="d10-observation-cost"></a>
### D10-18 广播复核成本与事件覆盖 · 本地小样本通过

[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)的 `native_aqe_broadcast_build_first` 仍为一个具名 IT。固定左外连接、构建侧先完成、探测侧 4,096 行、4 桶、A15 为 0.5。三组共用 Worker，每组固定文件和配置，独立创建查询与作业目录。两臂均开 trace、执行原校验和夹具的独立判断。对照臂仅由测试驱动拦下可选摘要指针，保留提案事件。先对照、复核、复核、对照，再反序各跑一遍。生产配置和准入不变。

本地 Release 单独运行 `20261224T014003Z-b624a429`，每臂 4 次，表内为中位数。动作耗时从调用 `execute_source_action` 到返回，包含调度、读写和夹具回调，不含之前的编译、之后的排空和结果对照。两臂均含独立判断，开启臂额外核对摘要字段，动作差值不能单独归因于生产复核。复核耗时来自 [review_us](runtime-observability.md#source-proposal)，包含在动作内。事件字节为单条新增广播提案 JSON 的长度，不含换行。

| 输入与规则 | 复核臂建议 | 对照动作 ms | 复核动作 ms | 复核 μs | 事件字节（对照 → 复核） |
|---|---|---:|---:|---:|---:|
| 1/4 非空 | 建议拒绝 | 43.788 | 43.633 | 24.5 | 586 → 770 |
| 4/4 非空 | 保留 | 43.694 | 43.892 | 28 | 586 → 774 |
| 1/4 非空，排除 DynamicJoinSelection | 跳过 | 44.103 | 43.870 | 26 | 586 → 767 |

24 次各记录一条提案和一条安装事件，均安装原广播，结果与 DuckDB 双向 `EXCEPT ALL` 一致。在动作前和日志排空后读取同一进程的 [logging_status](runtime-observability.md)，文件和进程队列拒收、写入失败及捕获失败的增量均为零。计数由报告外复核，非零不会自动使 IT 失败。单独运行后从本次 `LastTest.log` 提取 `AQE_REVIEW` 行，保存为报告目录内的 `aqe-review.json`。复测需在下次运行覆盖日志前提取，XML 只报告整个用例。共享回归 `20261224T014142Z-127bc80e` 的 8 个入口通过，未混入计时样本。

未模拟日志队列饱和。动作耗时差异方向不一致，不能据此判断性能收益、线上日志丢失率或自然完成顺序下的命中率。

<a id="d10-natural"></a>
### D10-19 自然完成顺序下的复核覆盖 · 本地小样本通过

[双 Worker IT](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) 新增独立入口 `native_aqe_broadcast_natural`。沿用 D10-18 的左外连接、4,096 行探测侧、4 桶、A15 为 0.5，保持动态选型与 trace 开启，去掉任务预留限制和固定顺序观察器。每轮交替跑稀疏和密集各 12 次。按原始两个生产 Stage 的物化回调区分先后，不推断 Worker 实际结束时刻。每次核对图提案序号、安装图摘要、回执、最终 Join、任务和 DuckDB 双向 `EXCEPT ALL` 结果。查询所有者退出后逐一核对安装图释放。每轮只有一个具名 IT，内部查询数不计作入口数。

本地 Release 独立运行 `20261224T015840Z-f499b219`、`20261224T020050Z-6cb07110`、`20261224T020055Z-2ea36ad8`，按查询去重共 72 次。各轮从对应的 `LastTest.log` 读取 `AQE_NATURAL` 行，保留到报告目录的 `aqe-natural.json`。共享回归 `20261224T020059Z-71e2c101` 的 9 个入口通过，未混入统计。

| 输入 | 先完成侧 | 查询 | 图提案 | 新增广播 | 复核结果 |
|---|---|---:|---:|---:|---|
| 稀疏 | 探测 | 34 | 34 | 0 | 未执行 |
| 稀疏 | 构建 | 2 | 2 | 2 | 建议拒绝，实际安装 |
| 密集 | 探测 | 31 | 62 | 31 | 无法绑定输入，跳过 |
| 密集 | 构建 | 5 | 5 | 5 | 建议保留 |

103 条图提案中有 38 条新增广播，分布在 38/72 次查询中。按[事件口径](runtime-observability.md#source-proposal)，只有 `keep` 和 `would_reject` 计作明确建议，共 7/38（18.4%）。建议拒绝占全部查询 2/72，占稀疏组 2/36。三轮分别新增广播 12、12、14 次，只有第三轮出现建议拒绝。所有新增广播均按原准入安装。补齐图释放断言前的三轮（`015329Z`、`015446Z`、`015452Z`）另有 72 次查询，37 次新增广播、5 次明确建议、1 次建议拒绝，未并入表中。样本未覆盖线上负载，不能从建议次数推断收益。

31 次 `unbound_inputs` 均先安装了不含广播的图，第二条提案才新增广播。绑定检查早于可见性检查，旧日志无法判断这 31 次复核时统计是否已发布。下节使用新样本直接核对。

<a id="d10-visibility"></a>
### D10-20 广播输入绑定与统计可见性 · 本地验证通过

**保留现有绑定范围与准入行为。** 新样本中 36 次无法绑定的广播提案均已发布两侧统计。即使放宽绑定，这些提案仍会因探测侧已发布而跳过。4 次探测侧统计尚未发布的提案均通过绑定并给出建议。没有观察到因绑定失败而遗漏的晚到样本。

[自然顺序夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)在提交前的原生校验通过后、安装前读取候选图。先核对提案的两份选中快照，再按扫描对应的生产 Stage 识别两侧，直接读取 `is_materialized()`，仅对已发布侧读取 `map_stats()`，核对 Shuffle ID、端口和各桶字节。另用[生产绑定函数](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)判定原图与候选图的输入关系，按提案摘要关联实际事件。可见性单独测量，绑定算法本身未得到独立验证。未新增生产观测字段、开关或执行步骤。

| 输入与完成顺序 | 查询 | 新增广播 | 绑定 | 探测侧统计 | 构建侧统计 | 建议 |
|---|---:|---:|---|---|---|---|
| 稀疏，探测侧先 | 32 | 0 | 不适用 | 未采样 | 未采样 | 未执行 |
| 稀疏，构建侧先 | 4 | 4 | 成功 | 未发布 | 已发布 | 建议拒绝，实际安装 |
| 密集，探测侧先 | 36 | 36 | 失败 | 已发布 | 已发布 | 跳过 |

本地 Release `native_aqe_broadcast_natural` 独立运行 `20261224T021638Z-8106a3b8`、`20261224T021710Z-1b35c346`、`20261224T021715Z-68705046`。沿用 [D10-19](#d10-natural) 的输入和采集方式，72 个不同查询共 108 条图提案、40 次新增广播。`aqe-natural.json` 中 `bound`、`probe_published`、`build_published` 的 -1 表示没有广播样本。共享回归 `20261224T022415Z-43a8da8d` 的 9 个入口均通过，未计入表中。自然顺序无法保证每轮都观察到密集组构建侧先完成。未回填旧样本，未推断线上命中率或性能收益。

<a id="d10-admission-cost"></a>
### D10-21 稀疏探测侧的广播准入对照 · 本地小样本通过

**值得扩大测试，暂不改变生产准入。** 构建侧先完成时，拒绝广播后保留原 Shuffle Join，共完成 8 个任务。安装广播时原 8 个任务之外还完成 4 个广播构建任务。两条路径均完成 4 个结果任务。48 对计时中，拒绝广播每对都更快，合并动作耗时中位数下降 12.56%。这是固定时序、极小构建表和完全不匹配的左外连接，不能从这组数据推断常规查询收益。

[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)新增具名 IT `native_aqe_broadcast_admission_cost`。每轮开启 AQE、广播和 trace，关闭分区合并与本地读取，固定 4 桶、A15 为 0.5。探测侧为 4,096 行，键均为 100，只有 1 桶非空。构建侧文件按 a、b、a 读取，键为 1、2 或 NULL，至少 2 桶非空。两臂复用文件、Worker 和相同配置，每次独立编译和执行。两臂均先通过原校验并得到建议拒绝，仅拒绝臂由测试驱动返回拒绝。核对真实回执、最终 Join、原始任务身份、额外广播阶段和 DuckDB 双向 `EXCEPT ALL`。重复任务或重试会使测试失败。

| 本地 Release 独立运行 | 安装中位数 ms | 拒绝中位数 ms | 中位数降幅 | 拒绝更快 |
|---|---:|---:|---:|---:|
| `20261224T022958Z-312d1146` | 44.061 | 39.019 | 11.44% | 16/16 |
| `20261224T023110Z-8fcb5344` | 43.934 | 38.400 | 12.60% | 16/16 |
| `20261224T023116Z-02f69fc5` | 43.914 | 38.304 | 12.78% | 16/16 |

每轮单独启动，先安装、拒绝各预热一次（pair 0），再跑 16 对，奇数对先拒绝、偶数对先安装。每轮 34 次查询只计一个 IT。逐次记录来自对应 `LastTest.log` 的 `AQE_ADMISSION_COST`，下次运行前提取至报告目录 `aqe-admission-cost.json`。三轮去预热后每臂 48 次，安装与拒绝中位数为 43.914 和 38.398 ms，按升序第 46 个样本取 P95 为 47.759 和 40.990 ms。百分比按未舍入数据计算。共享回归 `20261224T023121Z-ee84cd8c` 的 10 个入口通过，未混入计时。

计时从调用 `execute_source_action` 到返回，包含调度、执行、原生重规划、诊断采集及夹具回调，排除初始编译、前后日志排空、验数和用例收尾。使用同机两个 Worker，单入口串行测量，未隔离整机负载或清空缓存。动作差值不能单独归因于少 4 个任务，也不能替代 [D10 完整请求验收](#d10-precommit)。

<a id="d10-matched-cost"></a>
### D10-22 重复键与等量匹配对照 · 本地小样本通过

**保留生产准入。** 同一匹配量下，拒绝广播在稀疏和密集输入上都更快。当前证据不足以把收益归因于稀疏度，或据此调整 A15。两组拒绝后均少了 4 个广播构建任务，额外阶段的固定成本可能影响结果，尚未单独测量。

[双 Worker IT](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) 新增 `native_aqe_broadcast_matched_cost`。沿用 [D10-21](#d10-admission-cost) 的 4 桶、A15、构建表、固定时序、trace、动作计时和任务校验。两组各 4,096 行，4 个 BIGINT 键各出现 1,024 次，键 1 在构建侧匹配 5 行，其余 3 个键不匹配。按 DuckDB 的桶哈希选择未匹配键，稀疏组与键 1 同桶，密集组填满其余 3 个桶。独立核对实际非空桶数、5,120 行匹配结果和 8,192 行左外连接输出。重复行和 NULL 由 DuckDB 双向 `EXCEPT ALL` 校验。

| 探测侧 | 首次建议 | 接受广播中位数 | 拒绝广播中位数 | 降幅 | 拒绝更快 | 接受 / 拒绝任务数 |
|---|---|---:|---:|---:|---:|---:|
| 1/4 桶非空 | 拒绝 | 43.780 ms | 37.883 ms | 13.47% | 48/48 | 12 / 8 |
| 4/4 桶非空 | 保留 | 43.731 ms | 37.547 ms | 14.14% | 48/48 | 12 / 8 |

**密集组的拒绝路径有两次提案。** 首次由测试驱动拒绝后，原图不变。探测侧统计发布后，规划器再次提出广播，复核跳过并记录 `not_late_probe`。测试驱动再次拒绝，保留 Shuffle Join。核对两个不同的候选图摘要、同一原图、选中输入、两次回执与快照释放。动作耗时包含第二次规划和拒绝。该路径没有重复执行任务，不能当作自动拒绝一次的效果。

本地 Release 独立运行 `20261224T024616Z-364467b2`、`20261224T024650Z-a2114d87`、`20261224T024657Z-25926274`，每轮一个具名 IT。两组各预热 1 对，再各测 16 对，逐对反转准入顺序，每两对反转稀疏与密集顺序。每轮 68 次查询，三轮去预热后共 192 次。逐次数据取自对应 `LastTest.log` 的 `AQE_MATCH_COST` 行，保存为报告目录下的 `aqe-matched-cost.json`。表中降幅按未舍入中位数计算。共享回归 `20261224T024704Z-ca366efe` 的 11 个入口通过，未混入计时。

<a id="d10-scale-cost"></a>
### D10-23 探测侧规模与广播准入 · 本地小样本通过

**保留生产准入，不把稀疏建议直接改成拒绝。** 同样只有 1/4 的桶非空，16,384 行时拒绝广播 24 对都更快，262,144 行时接受广播 24 对都更快。65,536 行时两条路径接近。密集组在 65,536 行时仍以拒绝较快，262,144 行时差距很小。规模和数据分布都值得继续验证，当前四档不足以设定通用切换阈值。

[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)新增具名 IT `native_aqe_broadcast_scale_cost`。沿用 [D10-22](#d10-matched-cost) 的构建文件、4 桶、4 个等频键、A15、trace 和固定构建侧先完成的顺序。探测侧每档乘 4，1/4 的行各匹配 5 条构建记录，左外连接输出总行数为输入的 2 倍。每次用 DuckDB 核对匹配行数、总行数及双向 `EXCEPT ALL`。每次均完成 8 个原始任务，接受广播再完成 4 个构建任务。测试驱动在稀疏组拒绝一次，密集组拒绝两次，后者包含第二次提案的开销。

| 探测行数 | 非空桶 | 接受中位数 ms | 拒绝中位数 ms | 拒绝耗时变化 | 拒绝更快 | 配对节省中位数 ms（升序 / 降序） |
|---:|---:|---:|---:|---:|---:|---:|
| 4,096 | 1/4 | 44.270 | 38.501 | −13.03% | 24/24 | 5.697 / 5.605 |
| 4,096 | 4/4 | 44.283 | 38.326 | −13.45% | 24/24 | 5.905 / 6.170 |
| 16,384 | 1/4 | 44.649 | 38.877 | −12.93% | 24/24 | 5.578 / 5.877 |
| 16,384 | 4/4 | 44.713 | 38.815 | −13.19% | 24/24 | 6.224 / 5.721 |
| 65,536 | 1/4 | 46.435 | 46.891 | +0.98% | 6/24 | −0.373 / −0.131 |
| 65,536 | 4/4 | 46.490 | 40.784 | −12.27% | 19/24 | 4.375 / 3.178 |
| 262,144 | 1/4 | 60.235 | 67.998 | +12.89% | 0/24 | −7.598 / −7.499 |
| 262,144 | 4/4 | 61.133 | 61.299 | +0.27% | 9/24 | −0.091 / −0.312 |

拒绝耗时变化按未舍入的中位数计算，相对接受广播为正表示拒绝更慢。最后一列先逐对计算接受耗时减去拒绝耗时，再按规模方向分别取中位数。计时仅覆盖 `execute_source_action`，含调度、执行、重规划和夹具回调，排除初始编译、前后日志排空、验数和用例收尾。未隔离整机负载，探测行数与输出量同步增长，不能由此判断读取、计算和输出各自的贡献。

本地 Release 独立运行 `20261224T025817Z-8e85c050`、`20261224T025948Z-b12f0170`、`20261224T030011Z-4293b42e`。每轮一个 IT，同一对 Worker 先升序后降序，各档独立生成探测文件和作业目录。每个方向、每档、每种密度预热 1 对再测 4 对，轮换准入顺序与密度顺序。每轮 160 次查询，三轮共 480 次，排除预热后 192 对。逐次数据来自对应 `LastTest.log` 的 `AQE_SCALE_COST` 行，保存在各报告目录的 `aqe-scale-cost.json`。共享回归 `20261224T030033Z-12bceffb` 的 12 个入口通过，未混入计时。

<a id="d10-stage-cost"></a>
### D10-24 广播构建和结果阶段 · 本地小样本通过

**保留当前准入。** 两种方案分给每个结果任务的探测块相同。262,144 行稀疏组里，唯一有探测数据的任务始终最慢，拒绝广播后它的耗时配对中位数增加 9.000 ms，24 对中有 22 对的整个动作更慢。65,536 行稀疏组里，最慢任务的差距只有 3.428 ms，结果阶段耗时接近，省去广播构建后多数动作更快。该档胜负与 D10-23 不稳定，不能据此设行数阈值。

| 探测行数 / 非空桶 | 按桶物化字节（桶 0 至 3） | 广播构建 ms | 结果阶段 ms（接受 / 拒绝） | 最慢结果任务 ms（接受 / 拒绝） | 整个动作配对差 ms | 拒绝更慢 |
|---|---|---:|---:|---:|---:|---:|
| 65,536 / 1 | 264341、0、0、0 | 7.292 | 13.558 / 13.605 | 6.720 / 10.134 | −5.232 | 6/24 |
| 65,536 / 4 | 66056、65898、65895、65923 | 7.297 | 7.807 / 13.650 | 5.805 / 8.076 | −0.452 | 8/24 |
| 262,144 / 1 | 1054279、0、0、0 | 7.293 | 19.816 / 26.068 | 14.879 / 24.456 | +3.158 | 22/24 |
| 262,144 / 4 | 261999、261842、261837、261867 | 7.329 | 13.873 / 19.922 | 11.912 / 18.223 | +0.469 | 13/24 |

沿用 [D10-23](#d10-scale-cost) 夹具、计时边界和预热规则。阶段和任务列分别取中位数，广播构建仅接受时存在。差值先逐对算拒绝减接受，再取中位数。Master 的 `stage_state.duration_ns` 覆盖运行轮次，Worker 的 `attempt_diagnostic.duration_ns` 取每次查询四个成功结果任务中的最大值。两者有重叠，不能相加。按最终计划的 Map 和桶范围关联选中清单，检查探测块不重复、行数完整。物化字节不代表网络流量。结果任务同时包含读取、Join 和输出，尚未隔离各自成本。

本地双 Worker Release 的 `native_aqe_broadcast_scale_cost` 三轮报告为 `20261224T031146Z-c4990e4d`、`20261224T031310Z-1ffdb022`、`20261224T031337Z-50e58f2f`。从各轮 `LastTest.log` 提取 `AQE_SCALE_COST`、`AQE_STAGE_IDS`、`AQE_PROBE_READ`、`AQE_DURATION` 及阶段完成事件，按查询、阶段和任务核对数量、身份及探测总字节，保存到报告目录的 `aqe-scale-cost.json`。两档含预热 240 次查询，去预热后 96 对。未隔离整机负载，不与上轮合并。

<a id="d10-multiplicity"></a>
### D10-25 构建键重复度与输出放大 · 本地小样本通过

**保持现有准入。** 输出为探测行数的 3 倍时，接受广播在 48 对中更快 45 次。即使探测字节近似均分到四个桶，单个结果任务仍会输出 589,824 行，占总量的 75%。在这组输入上，仅按非空桶数或最大探测桶字节判断，无法区分三档输出压力。

| 非空桶 | 键 1 匹配数 | 输出行数 | 单任务最大输出行数 | 最慢结果任务 ms（接受 / 拒绝） | 动作配对差 ms | 拒绝更慢 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 262,144 | 262,144 | 19.760 / 29.440 | +2.460 | 15/24 |
| 1 | 5 | 524,288 | 524,288 | 27.569 / 45.568 | +10.390 | 22/24 |
| 1 | 9 | 786,432 | 786,432 | 33.796 / 57.558 | +19.979 | 23/24 |
| 4 | 1 | 262,144 | 65,536 | 12.818 / 21.156 | +1.221 | 14/24 |
| 4 | 5 | 524,288 | 327,680 | 21.514 / 33.966 | +1.370 | 16/24 |
| 4 | 9 | 786,432 | 589,824 | 28.115 / 47.707 | +13.314 | 22/24 |

沿用 [D10-24](#d10-stage-cost) 的双 Worker、构建侧先完成、阶段和任务计时口径。动作配对差为逐对计算拒绝减接受后取中位数。固定 262,144 行探测，四键等频，仅键 1 匹配。构建侧按 A、B、A 读取 14 行，其中 4 行为空键。仅改变 A 中键 1 和键 2 的分配，键 2 不匹配。各布局的探测块分配在所有档位一致。按左外连接公式核对总行数，并与 DuckDB 双向 `EXCEPT ALL` 对照。

三轮中，9 次匹配组两种布局的动作配对差中位数均为正，四桶组的 1 次和 5 次匹配在不同轮次有正有负。构建键分布也随重复度变化，1 次匹配组投影的非空构建值更少。最慢任务包含读取、连接与输出，且本机负载未隔离，不能将差值全部归给输出或直接决定生产阈值。

本地 Release 的 `native_aqe_broadcast_multiplicity_cost` 三轮报告为 `20261224T032658Z-2c3eed9e`、`20261224T032938Z-e8b98eb4`、`20261224T033048Z-5253375f`。每轮按重复度升序再降序，每档每种布局预热 1 对再测 4 对，轮换密度与准入顺序。共 360 次查询，排除预热后 144 对。各轮从 `LastTest.log` 提取 `AQE_MULTIPLICITY_COST` 和阶段、任务、探测块记录，按查询和任务关联到报告目录的 `aqe-multiplicity-cost.json`。共享回归 `20261224T033158Z-bfcafbea` 的 13 个入口通过，不计入样本。

<a id="d10-concentration"></a>
### D10-26 等量输出下的匹配集中度 · 本地小样本通过

**保持现有准入。** 两组均输出 786,432 行。集中组的最大任务承担 75% 输出，在 48 次计时查询中均为最慢结果任务。均匀组每个任务承担 25%。集中组接受广播的配对节省较大，但第二轮两组仅相差约 0.05 ms，不能由这组样本推出稳定的收益幅度。

| 每键匹配数 | 最大任务输出行数 | 最慢结果任务 ms（接受 / 拒绝） | 动作配对节省 ms | 逐轮配对节省 ms | 接受更快 |
|---|---:|---:|---:|---|---:|
| 3 / 3 / 3 / 3 | 196,608 | 11.092 / 19.438 | 2.566 | 4.580 / 1.749 / 5.026 | 17/24 |
| 9 / 1 / 1 / 1 | 589,824 | 17.816 / 30.088 | 7.766 | 14.938 / 1.803 / 6.605 | 20/24 |

沿用 [D10-24](#d10-stage-cost) 双 Worker、构建侧先完成和计时口径。任务列为各方案中位数，动作节省按每对拒绝减接受后取中位数。探测侧四桶各 65,536 行，四键全命中，构建侧 12 行，投影值统一为 10。每次核对完整结果与 DuckDB 双向 `EXCEPT ALL`。按查询、阶段和任务关联 `AQE_CONCENTRATION_COST` 与诊断记录，核对探测块分配一致、总行数与各任务输出分布。

首次运行 `20261224T033840Z-9aa0deec` 的均匀构建物化 5,028 字节，超过夹具 4,096 字节门槛，未产生广播候选。仅此用例两组统一使用 8,192 字节自适应门槛。集中组构建物化 2,512 字节。两组探测物化均为 1,047,545 字节，结果输出分别为 1,719,336 和 1,430,531 字节。构建非空块数及结果编码大小也随分布变化，且未隔离整机负载，不能把耗时差单独归因于最大任务行数。

本地 Release 的 `native_aqe_broadcast_concentration_cost` 三轮报告为 `20261224T034043Z-872b8f04`、`20261224T034212Z-9bdf18fb`、`20261224T034235Z-1f2be060`。每轮正反序各一遍，每种分布每遍预热 1 对再测 4 对，交替准入顺序。共 120 次查询，排除预热后 48 对，逐次数据在各报告目录的 `aqe-concentration-cost.json`。共享回归 `20261224T034256Z-d14b7705` 的 14 个入口通过，不计入样本。

<a id="d10-block-layout"></a>
### D10-27 固定构建块数与每块行数 · 本地小样本通过

**保留当前广播准入，结束这组小样本对照。** 固定构建侧块数后，集中组最慢结果任务的配对节省中位数为 7.109 ms，但整个动作只节省 0.279 ms，第二轮方向反转。均匀组同样没有稳定收益。仅凭输出集中度不足以增加准入规则。

| 每键匹配数 | 最大任务输出行数 | 最慢结果任务 ms（接受 / 拒绝） | 动作配对节省 ms | 逐轮配对节省 ms | 接受更快 |
|---|---:|---:|---:|---|---:|
| 3 / 3 / 3 / 3 | 196,608 | 7.931 / 13.269 | −1.791 | −3.540 / +0.198 / −3.496 | 9/24 |
| 9 / 1 / 1 / 1 | 589,824 | 10.957 / 18.082 | +0.279 | +0.273 / −0.477 / +0.445 | 17/24 |

沿用 [D10-26](#d10-concentration) 的四桶全匹配、统一投影值、8,192 字节测试门槛、计时和配对口径。均匀组轮换 3 行块的键，1 行块固定使用第四个键。集中组固定 3 行块的键，轮换 1 行块的键。逐次从选中清单检查三个构建任务各写两个不同桶的非空块，分别为 3 行和 1 行。两组构建物化总量均为 2,511 字节，探测物化均为 1,047,545 字节。输出同为 786,432 行，编码大小仍分别为 1,719,336 和 1,430,531 字节。

两组接受广播时新增构建阶段的耗时中位数均为 7.198 ms。阶段与任务耗时不能直接相加推导动作收益。各轮未隔离整机负载，不能把相对 D10-26 的变化归因于块数。后续若有真实负载中持续的结果任务长尾，再验证准入时可取得的统计能否预测整个动作收益。

本地双 Worker Release 的 `native_aqe_broadcast_block_layout_cost` 三轮报告为 `20261224T045534Z-a889f148`、`20261224T045629Z-22763424`、`20261224T045642Z-77c32863`。每轮正反序各一遍，每种分布每遍预热 1 对再测 4 对，轮换准入顺序。120 次查询均通过 DuckDB 双向 `EXCEPT ALL`，排除预热后 48 对。按查询、阶段和任务关联 `AQE_BLOCK_LAYOUT_COST` 与诊断事件，核对探测块分配和任务输出，逐次数据在报告目录的 `aqe-block-layout-cost.json`。共享回归 `20261224T045659Z-a2fcb2c3` 的 15 个入口通过，不计入样本。

<a id="skew-join"></a>
## D11 Join 倾斜拆分 · 保留现状

**目标与停止条件。** 对比一个热点桶由单任务读取和按 Map 范围拆分时的最大任务输入、总读取量和重复读取量。左右外连接只拆保留侧，内连接检查每个 Map 组合完整且恰好一次。重复、NULL、未匹配行及丢块恢复必须与原合同一致。均匀大桶、等于门槛和单 Map 不可拆作为反例。若只能证明单任务输入下降而总读取增加，缺少稳定的长尾与端到端收益，保留门槛和开关。

**判定路径。** [查询配置](../../modules/query/integration/src/native_read_planning.cpp)把 A04 传给 [OptimizeSkewedJoin](../../modules/query/execution/src/adaptive/optimize_skewed_join.cpp)。先按两侧各自的物化桶大小计算中位数，至少取 1 字节。热点须严格超过 A12（默认 256 MiB）与中位数乘 A13（默认 5）的较大值。拆分目标取非热点均值和 A07（默认 64 MiB）的较大值，没有普通桶就用 A07。[拆分器](../../modules/query/execution/src/adaptive/shuffle_partitions_util.cpp)按连续 Map 范围分组，缺少有效大小或只能形成一段时保留整桶。分布要求不满足时默认放弃改写，A20 可允许补 Exchange，不能绕过 A04。

**上游与本地差异。** 核对 Spark 4.0.1 [OptimizeSkewedJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L64-L196)、[ShufflePartitionsUtil](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L380-L409) 和 [SPARK-29544](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L819-L900)。沿用分侧判断、内连接分片组合和外连接保留侧限制。Lemo 在已安装的原生计划中核对 Map 区间与发布块，恢复仍按[物化修订合同](../design/planning/adaptive.md)选择 Attempt。未运行上游测试。

**本地小数据。** [规则测试](../../modules/query/execution/tests/query_stage_test.cpp)用合成统计验证均匀的三个 300 MiB 桶、等于绝对或相对门槛、缺失大小和单 Map 均不拆。150 MiB 热桶在生产下限下不拆，把下限调为 64 MiB、中位数 10 MiB、倍数 5 时拆成两段。[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)固定 4 桶，左右各 3 个 Map，每个 Map 读取同一侧的三行文件，键均为 1。禁用初始及运行时广播。仅在夹具中把建议值设为 1 字节，对照 A04 关闭、A04 开启且沿用默认下限、下限调至 1 字节。前两种不安装倾斜读取。后者另查候选被拒绝、丢块后只修复失效 Map，并用 DuckDB 双向 `EXCEPT ALL` 比对结果。

**读取代价。** 用故障注入前首次发布的非空块存储字节，按已安装任务的读取区间展开。六个块各读一次的总和也是原热点桶由一个任务读取的输入量。每个左右 Map 组合恰好出现一次，内连接两侧各块读 3 次，外连接保留侧各读 1 次、另一侧各读 3 次。表中任务数不含三个空桶任务，重复量为总量减去去重后的字节。未计缓存、重试和实际网络传输。

| Join | 热点任务数 | 原热点输入 B | 拆后单任务最大 B | 拆后总读取 B | 重复读取 B |
|---|---:|---:|---:|---:|---:|
| 内连接，双侧拆分 | 9 | 2,577 | 859 | 7,731 | 5,154 |
| 左外，只拆左侧 | 3 | 2,577 | 1,711 | 5,133 | 2,556 |
| 右外，只拆右侧 | 3 | 2,586 | 1,734 | 5,202 | 2,616 |

外连接另有 `l.value > r.value` 条件。右外连接的非保留左侧可以[提前过滤](../../modules/query/catalyst/src/optimizer/infer_filters_from_constraints.cpp) NULL，每个左 Map 输出 2 行，其余每个 Map 输出 3 行。两种外连接按各自的发布块计算。

**验证索引。** 基于 `33cc5c01d` 的本地 Debug，报告目录为 `runs/test-runner`。首轮 `20261221T090031Z-9feb3ec6` 的 `spark_query_stage` 和 `native_read_planning` 通过，测试程序 SHA-256 前缀分别为 `5e57df30974e`、`0c802401a1e9`。共享夹具因新增断言误把右外连接左侧也计作每 Map 3 行而失败。修正该测试断言后，`20261221T090250Z-8db8d593` 的 `native_aqe_source_graph`、`native_aqe_projected_skew_join`、`native_aqe_skew_outer_join`、`native_aqe_skew_merge_join` 通过，程序前缀 `fb5080067a57`。上表可从该报告的 `shared-environments/test-shared-4_hpxp0b/worker.log` 搜索 `SKEW_READ` 复核。

**结论与重开条件。** 保留 A04、A12、A13、A20 现状。内连接最大输入降至三分之一，但总读取升至三倍。外连接总读取约翻倍。小数据只证明拆分粒度与复制代价，未测 PG、跨机、生产规模长尾或耗时收益。后续若在默认门槛下观测到持续的热点任务长尾，且存在可拆的 Map 边界，再按单侧与双侧热点分别测量复制量、峰值资源和端到端耗时，评估是否限制拆分。

<a id="d11-both-sides"></a>
### D11-01 双侧热点内连接 · 本地小样本通过

**保留生产门槛和开关。** 24 对中，开启拆分有 23 对缩短最慢结果任务，但有 23 对增加整个动作耗时。逐对计算开启减关闭的中位数，最慢任务减少 10.460 ms，结果阶段增加 1.517 ms，整个动作增加 10.167 ms。三轮动作差分别为 +14.531、+10.295、+9.005 ms。

| 拆分 | 热点任务 / 结果任务 | 单任务最大输入 B | 总读取 B | 重复读取 B | 最慢结果任务 ms | 结果阶段 ms | 动作 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 关闭 | 1 / 4 | 9,114 | 9,114 | 0 | 16.122 | 19.807 | 63.108 |
| 开启 | 9 / 12 | 3,038 | 27,342 | 18,228 | 5.499 | 21.375 | 74.488 |

表中时间为各组中位数。固定四桶、双 Worker、两侧各三个 Map，每个 Map 256 行，同一非空键，投影值含 NULL。使用 Shuffle Hash Join，关闭广播、合并和本地 Shuffle 读取，夹具将 A12 和 A07 均设为 1 字节，仅切换 A04。按最终计划区间与首次发布清单核对九个 Map 组合各一次，开启后每个块读三次。逻辑读取量不等于网络流量。结果均与 DuckDB 双向 `EXCEPT ALL` 一致，热点任务由一个输出 589,824 行变为九个各输出 65,536 行。

按查询、阶段和任务关联 `AQE_SKEW_COST`、`stage_state` 和 Worker 成功事件。动作计时只覆盖 `execute_source_action`，包含调度、执行和自适应修订，排除初始编译、日志排空和验数。任务、阶段和动作计时重叠。结果文件总字节中位数由 55,558 增至 74,586。任务数、读取量与输出编码均有变化，未隔离本机负载，无法把差值全部归因于重复读取，也未验证默认门槛下的收益。

首次运行 `20261224T050828Z-95fe79e6` 误将关闭拆分等同禁止全部图修订，已改为核对实际准入计划及读取范围。本地 Release 的 `native_aqe_skew_join_cost` 三轮报告为 `20261224T050930Z-20a1435e`、`20261224T051033Z-1d48e093`、`20261224T051045Z-fa33261d`。每轮预热 1 对再交替测 8 对，逐次数据在报告目录的 `aqe-skew-cost.json`。共享回归 `20261224T051054Z-8940a177` 的 21 个入口通过，不计入样本。

<a id="d11-side-cost"></a>
### D11-02 同一热点只拆一侧 · 本地小样本通过

**保留现有策略。** 18 组中，只拆左侧的整个动作每次都快于双侧拆分，组内节省中位数 7.326 ms。但相对不拆，只拆左侧仅 4 组更快，组内耗时差中位数为 +2.881 ms。两种拆分在全部 18 组都缩短了最慢结果任务。这个样本没有证明拆分能加快整个动作。

| 方案 | 热点任务 / 结果任务 | 每个热点任务输出行数 | 单任务最大输入 B | 总读取 B | 重复读取 B | 最慢结果任务 ms | 结果阶段 ms | 动作 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 不拆 | 1 / 4 | 589,824 | 9,114 | 9,114 | 0 | 16.903 | 19.844 | 65.125 |
| 只拆左侧 | 3 / 6 | 196,608 | 6,036 | 18,108 | 8,994 | 8.325 | 20.108 | 69.568 |
| 双侧拆分 | 9 / 12 | 65,536 | 3,038 | 27,342 | 18,228 | 5.721 | 21.533 | 75.525 |

沿用 [D11-01](#d11-both-sides) 的双 Worker、输入、逻辑读取量及计时口径，表中耗时为各方案中位数。每轮先关闭 A04 预热，按选中清单计算左右热点桶的存储字节，分别为 4,617 和 4,497。只拆一侧时开启 A04，A12 取中点 4,557 字节，双侧拆分时取 1 字节。A07 均为 1 字节。每次核对两侧大小未变及九个 Map 组合各出现一次。只拆左侧时，左侧每块读一次，右侧每块读三次。门槛仅用于夹具，不修改生产设置。未覆盖右侧单独拆分、跨机传输和默认门槛下的大输入。

本地 Release 的 `native_aqe_skew_side_cost` 三轮报告为 `20261224T051611Z-301a5775`、`20261224T051710Z-2e75b8ae`、`20261224T051721Z-04e801f9`。每轮三种方案各预热一次，再按六种排列各测一组。共 63 次查询，去预热后 54 次。按查询、阶段和任务关联 `AQE_SKEW_SIDE_COST` 与诊断记录，核对任务输出分布及读取量。三种方案的总读取均等于最大任务输入乘热点任务数，因此各热点任务读取量相同。逐次数据见各报告目录的 `aqe-skew-side-cost.json`。共享回归 `20261224T051732Z-4516c33c` 的 22 个入口通过，不计入样本。

<a id="d11-direction-cost"></a>
### D11-03 交换热点输入 · 本地小样本通过

**保留现有策略。** 交换输入后，单侧拆分从左移到右，提交的 `ShuffledHashJoinExec` 构建侧从右移到左。两种布局都拆分规划中的探测侧，不能据此比较拆构建侧与拆探测侧，也未观测 DuckDB 内部构建方向。[规划选边](../../modules/query/catalyst/src/optimizer/join_selection_helper.cpp)在两侧均可构建时按估计字节数选较小侧，同值选右侧。

| 输入 | 规划构建侧 | 方案 | 最慢结果任务 ms | 结果阶段 ms | 动作 ms | 单侧比同向不拆更快 |
|---|---|---|---:|---:|---:|---:|
| 原向 | 右 | 不拆 | 12.888 | 15.823 | 57.139 | — |
| 原向 | 右 | 拆左 | 6.547 | 16.497 | 60.555 | 4/18 |
| 原向 | 右 | 双侧 | 4.436 | 24.428 | 71.726 | — |
| 交换 | 左 | 不拆 | 13.274 | 15.861 | 55.799 | — |
| 交换 | 左 | 拆右 | 6.551 | 16.465 | 59.546 | 3/18 |
| 交换 | 左 | 双侧 | 4.444 | 24.524 | 71.944 | — |

表中时间取各方案中位数。逐组计算单侧拆分减去同向不拆的动作耗时，原向中位数 +3.370 ms，交换后 +4.096 ms。直接比较单侧动作，交换减原向的三轮中位数为 −0.348、−1.466、+0.248 ms，方向不稳定。输入交换也改变输出列顺序，本机负载未隔离，无法归因于左右位置。

复用 [D11-02](#d11-side-cost) 的四桶双 Worker 夹具、计时与门槛校准。4,617 和 4,497 字节的热点对调，单侧门槛仍为 4,557 字节。两种布局下单侧读取均为 18,108 字节，三个热点任务各读 6,036 字节、输出 196,608 行，左右九个 Map 组合各覆盖一次。每种方案相邻运行两种布局，按组轮换先后顺序，每轮先预热六次，再测三种方案的六种排列。

本地 Release 的 `native_aqe_skew_direction_cost` 三轮报告为 `20261224T052946Z-ee3b48a4`、`20261224T053049Z-7ee24d21`、`20261224T053103Z-ac3b2b49`。126 次查询均通过 DuckDB 双向 `EXCEPT ALL`，去预热后 18 组共 108 次。逐次关联 `AQE_SKEW_DIRECTION_COST`、阶段和任务记录，保存到各报告目录的 `aqe-skew-direction-cost.json`。共享回归 `20261224T053118Z-321283ef` 的 23 个入口通过，不计入样本。

<a id="d11-build-cost"></a>
### D11-04 固定输入和规划构建侧 · 本地小样本通过

**现有测试入口可以固定规划构建侧。** 三轮 126 次查询的初始计划和最终提交计划都遵循单侧提示。只拆左侧时，指定左侧构建相对指定右侧构建的动作耗时差中位数为 +0.337 ms，各轮为 +1.322、−0.366、−0.602 ms。方向不稳定，保留当前策略。

[双 Worker 夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)在相同输入上通过 `ExplicitJoinFixture` 分别为左侧或右侧添加 `SHUFFLE_HASH`，关闭该场景中强制使用 Shuffle Hash Join 的测试选项。[JoinSelection](../../modules/query/execution/src/join_selection.cpp)优先尝试显式提示，[倾斜修订](../../modules/query/execution/src/joins/shuffled_hash_join_exec.cpp)重建子节点时保留构建侧。夹具核对初始与提交的 `ShuffledHashJoinExec`，不新增用户开关。

**执行边界。** [原生区域编译](../../modules/query/spark_task/src/region.cpp)按原顺序编译两个子节点，[普通等值内连接](../../modules/query/spark_task/src/join.cpp)将左右输入按该顺序交给 DuckDB 的 `LogicalComparisonJoin::CreateJoin`，此处未按 `build_side` 调换。D11-04 未观测 DuckDB 的物理构建侧。这组结果只能比较两种规划提示，不能归因于 Worker 构建哈希表的方向。

| 规划构建侧 | 拆分方案 | 总逻辑读取 B | 重复读取 B | 最慢结果任务 ms | 结果阶段 ms | 动作 ms |
|---|---|---:|---:|---:|---:|---:|
| 右 | 不拆 | 9,114 | 0 | 16.911 | 19.844 | 63.275 |
| 右 | 只拆左侧（规划探测侧） | 18,108 | 8,994 | 8.314 | 20.066 | 69.345 |
| 右 | 双侧 | 27,342 | 18,228 | 5.375 | 21.298 | 76.166 |
| 左 | 不拆 | 9,114 | 0 | 17.513 | 19.913 | 64.359 |
| 左 | 只拆左侧（规划构建侧） | 18,108 | 8,994 | 8.343 | 19.959 | 68.962 |
| 左 | 双侧 | 27,342 | 18,228 | 5.795 | 21.612 | 77.132 |

表中耗时取各组中位数，差值先按组相减再取中位数。沿用 [D11-02](#d11-side-cost) 的原向输入、门槛和计时范围。只拆左侧相对同一构建侧不拆的动作耗时差，在右侧构建时为 +4.183 ms，左侧构建时为 +3.029 ms，两者都只有 5/18 组更快。未隔离整机负载，未测默认门槛下的大输入。

本地 Release 的 `native_aqe_skew_build_cost` 三轮报告为 `20261224T054937Z-40bb4ce6`、`20261224T055052Z-1bee917c`、`20261224T055113Z-ec49d0d6`。每轮预热六次，再测三种拆分的六种排列，每种方案相邻运行两个构建侧，按组轮换先后。去预热后共 18 组、108 次查询。按查询、阶段和任务核对 `AQE_SKEW_BUILD_COST` 与诊断事件，逐次数据见各报告目录的 `aqe-skew-build-cost.json`。共享回归 `20261224T055132Z-b970e441` 的 24 个入口通过，不计入样本。

### D11-05 从提交计划到物理构建侧 · 源码核查完成

[Worker](../../modules/cluster/worker/src/fragment_execution.cpp) 用 [restore_native_task](../../modules/query/native_fragment/src/task.cpp) 恢复逻辑树。本例的普通内连接片段（格式 27）没有走固定 Join 的区域路径。[执行器](../../modules/engine/executor/src/native_plan.cpp) 提交 `LogicalPlanStatement`，原有任务耗时和 Shuffle 读取量无法识别最终构建侧。

核对 DuckDB 2.0.0 的 `src/main/client_context.cpp`、`src/planner/planner.cpp`、`src/optimizer/optimizer.cpp`、`src/optimizer/build_probe_side_optimizer.cpp` 和 `test/sql/optimizer/plan/test_disable_build_side_probe_side.test`。逻辑树仍可经过连接顺序优化和构建侧交换。`src/execution/physical_plan/plan_comparison_join.cpp` 与 `src/execution/operator/join/physical_hash_join.cpp` 表明物理哈希连接用优化后的第二个子节点建表。保留 DuckDB 原有优化器，仅在测试中读取物理树。

<a id="d11-build-profile"></a>
### D11-06 倾斜任务物理计划重放 · 本地小样本通过

**两种提示下的六次重放都用左侧建表。** 沿用 D11-04 固定输入，每种提示先关闭 A04 校准，再开启 A04、只拆左侧。每次查询的双 Worker 输出均为 589,824 行，双向 `EXCEPT ALL` 无差异。

| 提交计划的构建侧 | 重放热点任务数 | 重放构建侧和行数 | 探测侧和行数 | 每任务输出行数 |
|---|---:|---|---|---:|
| 右 | 3 | 左 256 | 右 768 | 196,608 |
| 左 | 3 | 左 256 | 右 768 | 196,608 |

[测试夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)在首次调度结果任务时，按选中的 Map 和桶定位仍由 Worker 持有的文件。每个热点任务在独立 DuckDB 连接上恢复提交片段，以 `QueryProfiler` 读取唯一 `HASH_JOIN` 的两个直接子节点实际输出行数。本例所有键都相同且全部匹配，左侧一个块、右侧三个块，行数可以唯一识别来源。缺失物理树、方向无法判别或输出行数不符均使测试失败。测试允许 DuckDB 自行选边。

重放连接直接读取文件并物化结果，没有采集 Worker 原连接的物理树。不能据此断言 Worker 每次选边相同，不能回填 D11-04 的耗时归因。保留现有 AQE 门槛和选边策略。

本地 Release 的 `native_aqe_skew_build_profile` 最终单项报告为 `20261224T062712Z-b4488c09`，逐任务记录见同目录 `aqe-skew-build-profile.json`。共享回归 `20261224T062103Z-e40c45f2` 共 25 项通过，未将共享运行计入方向样本。

<a id="d11-reverse-profile"></a>
### D11-07 交换输入验证物理构建侧 · 本地小样本通过

**交换输入后，重放时的构建侧从左侧变为右侧。** 两种规划提示下，DuckDB 都在单块的 256 行上建表，用另一侧的 768 行探测。四组各重放三个热点任务，每个输出 196,608 行。

| 输入顺序 | 提交计划的构建侧 | 左侧行数 | 右侧行数 | 重放构建侧 |
|---|---|---:|---:|---|
| 原向 | 右 | 256 | 768 | 左，3/3 |
| 原向 | 左 | 256 | 768 | 左，3/3 |
| 交换 | 右 | 768 | 256 | 右，3/3 |
| 交换 | 左 | 768 | 256 | 右，3/3 |

[原重放用例](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)把两种输入顺序与两种提示交叉，在 A04 关闭和只拆一侧时各跑四次。沿用 D11-06 的校准方式，较大字节桶随数据换到右侧。每次都校验初始和提交计划、九组 Map 配对、读取量、任务身份及双 Worker 的 589,824 行结果，双向 `EXCEPT ALL` 无差异。重放时先核对选中的块数和每块行数，再按两侧行数辨认物理构建侧，允许优化器选择任一侧。

单块、行数较少和同一份源数据在本例中始终同时出现。结果只说明方向能随输入交换，无法单独确定哪个因素驱动选边。重放边界同 [D11-06](#d11-build-profile)，不据此调整 AQE 默认值或推断耗时收益。

本地 Release 单项报告 `20261224T063916Z-3aa45406` 同目录的 `aqe-skew-build-profile.json` 保存了 12 条逐任务观测。共享回归 `20261224T064009Z-25f6673d` 的 10 项通过，未计入样本。

<a id="d11-block-rows"></a>
### D11-08 单块侧行数超过三块侧 · 本地小样本通过

**三块合计从 768 行降到 192 行时，重放构建侧从单块切换到三块。** 交换左右输入、分别提示左侧或右侧构建，四种组合的观察一致。本例中构建侧始终是行数较少的一侧，不能用块数或规划提示单独判断方向。

| 每个热点任务的输入 | 重放构建侧 | 重放任务数 | 每任务输出行数 | 双 Worker 每次查询输出行数 |
|---|---|---:|---:|---:|
| 1 × 256 行与 3 × 256 行 | 单块，256 行 | 12/12 | 196,608 | 589,824 |
| 1 × 256 行与 3 × 64 行 | 三块，192 行 | 12/12 | 49,152 | 147,456 |

[重放夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)复用同一对 Worker，两组数据分别建目录、校准 A12。每组四种组合各跑 A04 关闭和只拆较大字节桶两种设置，共 16 次查询。每次核对九组 Map 配对、块行数、读取量、任务身份和双向 `EXCEPT ALL`。仅重放单侧拆分后的热点任务，按选中块数和逐块校验的行数判别两侧，行数相等时拒绝判定。测试不强制选边。

DuckDB 2.0.0 的 `BuildProbeSideOptimizer::TryFlipJoinChildren` 比较构建成本，还会考虑动态过滤等因素。本次缩短输入也改变了数据内容、输出规模和存储字节。独立连接重放没有采集 Worker 原连接的物理树或优化器估算，不能证明行数是唯一原因，也没有测量收益。保留现有 AQE 策略。

本地 Release 单项报告 `20261224T065606Z-44f2771f` 同目录的 `aqe-skew-build-profile.json` 保存 24 条逐任务观测。共享回归 `20261224T065738Z-40eb4c06` 的 10 项通过，未计入方向样本。

<a id="d11-statistics"></a>
### D11-09 提交前可用的统计 · 源码核查完成

**保留按字节拆分的规则，结束本地 D11。** 在 `655e4daf7` 核对了原生 Shuffle 物化到 [OptimizeSkewedJoin](../../modules/query/execution/src/adaptive/optimize_skewed_join.cpp) 生成候选的路径。提交前可以推算候选增加的逻辑读取字节。当前规则没有逐桶或逐块的行数输入。本项仅核查源码，没有新增统计接口、运行时计数或成本规则。

| 位置 | 已有数据和使用边界 |
|---|---|
| [物化统计汇总](../../modules/query/integration/src/aqe_observer/common.cpp) | 两侧各自的选中输出按端口和桶记录实际行数与存储字节。`selected_shuffle_statistics` 汇总行数和字节，[提交对象](../../modules/query/integration/src/aqe_observer/source_observer.cpp)保留总量。全侧总行数不能代替热点桶或 Map 范围的行数。 |
| [规则侧统计](../../modules/query/rdd/include/lemo/rdd/map_output_statistics.hpp) | `MapOutputStatistics` 提供各桶字节数。[Map 大小索引](../../modules/query/integration/include/lemo/cli/native_shuffle_map_sizes.hpp)按选中的 Map 顺序提供指定桶的逐块字节数。空块为 0，缺失 Map 为负值。 |
| [拆分与回退](../../modules/query/execution/src/adaptive/shuffle_partitions_util.cpp) | 任一 Map 大小未知或只能生成一个范围时，该侧该桶保留整桶读取。另一侧仍可按连接类型独立拆分。重复、越界或不完整的已发布块布局由索引校验报错。 |

对同一桶，设左右原始字节为 `L`、`R`，各自生成 `m`、`n` 个不重叠且完整覆盖的范围，未拆的一侧取 1。规则把两侧范围两两配对，左侧每个范围读 `n` 次，右侧每个范围读 `m` 次。相对各读一次，额外逻辑读取量为 **`(n − 1) × L + (m − 1) × R`**。只拆左侧为三份时，额外读取两份右侧。两侧都拆为三份时，总读取为原来的三倍。该口径与[既有夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)的 Map 配对和块字节断言一致，不代表实际网络流量、哈希表内存或请求耗时。

[D11-08](#d11-block-rows) 的行数来自测试夹具核对的选中块，物理构建侧来自独立连接重放。不能将重放结果用作提交前的已知条件。若重开，先用上述字节估算与真实请求对照，确认逐块行数能额外改善决策后再评估接口变更。

<a id="rebalance-split"></a>
## D12 Rebalance 拆分 · 保留现状

**目标与停止条件。** 先区分 PG 生成重平衡 Exchange 与实际采用拆分读取。按 A21 关闭、默认目标和小目标核对同一有键热点的任务分布，再核对无键轮转、片段合并边界和下游写入。每个 Map × 原始桶必须恰好覆盖一次，结果袋不变。若只证明测试目标能拆、未观察到默认目标下的持续热点及耗时收益，保留现状。

**入口与边界。** [策略选择](../../modules/query/execution/src/spark_strategies.cpp)将无键和有键 Rebalance 分别标为 `REBALANCE_PARTITIONS_BY_NONE`、`REBALANCE_PARTITIONS_BY_COL`。无键且未指定分区数的 `RepartitionByExpression` 也走前者。原生读取中，[物化 CTE 替换](../../modules/query/catalyst/src/optimizer/replace_cte_ref_with_repartition.cpp)可为确定性、有符号整数输出、分区数大于 1 的物化 Union 生成这一路径。[PG 用例](../../scripts/pg_native_query_grouping_sets.py)用 `lemo_compile` 绑定后交给原生执行，非空和空输入的计划均有一个两桶 RoundRobin 和两个共享读分支。它只验证来源与结果，不能据此认定分支实际拆分，也未证明 PG 接受 Spark 的 REBALANCE 提示。

**规则。** [A21](../../modules/query/execution/src/adaptive/optimize_skew_in_rebalance_partitions.cpp)默认开启，仅处理上述两种来源，已有 AQE 读取保持原样。目标优先取 Exchange 专属值，其次取 A07（默认 64 MiB）。单桶严格超过目标才请求各 Map 大小，不看 D11 的中位数倍数。缺失选中块大小或只有一段时保留整桶。[连续区间合并](../../modules/query/execution/src/adaptive/shuffle_partitions_util.cpp)在相邻两段总和小于目标的 1.2 倍，或任一段小于目标乘 A22（默认 0.2）时合并。A21、A22 是内部配置。

**上游对照。** Spark 4.0.1 [OptimizeSkewInRebalancePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewInRebalancePartitions.scala#L39-L96)、[ShufflePartitionsUtil](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L323-L409)、[SPARK-35725](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L2239-L2276) 与 [SPARK-37357](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L2568-L2599)覆盖两类来源、目标优先级和小片段合并。Lemo 沿用这些规则，通过[原生读取规格](spark-aqe.md#aqe-terminal-rebalance-split)核对安装与恢复。未运行上游测试。

**碎片边界。** [规则测试](../../modules/query/execution/tests/query_stage_test.cpp)将目标设为 100 字节。两块为 101、19 时尾段过小，99、20 时合计不足 120，两者均合回整桶。100、20 同时等于两条边界，保留两个连续区间。Exchange 单独指定 200 字节时，88、97、97 在因子 0.2 下得到两段，在 0.5 下合回整桶。另核对等于目标、单 Map、无统计、规则关闭及非 Rebalance 来源。

**双 Worker 对照。** [原生夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)注入 Rebalance，开启 AQE、关闭合并，固定三个 Map 与四个原始桶。按计划读取区间和故障前首批发布块统计输入，含空桶的 12 个坐标各覆盖一次。行数按任务从小到大列出。只计算非空块存储字节，不含重试、缓存及网络开销。

| 来源与读取方式 | A21 | 目标 | 各任务输入行数 | 最大输入 B | 总输入 B |
|---|---|---|---|---:|---:|
| 有键，终端 | 关 | 1 B | 0、0、0、9 | 1,296 | 1,296 |
| 有键，终端 | 开 | 默认 64 MiB | 0、0、0、9 | 1,296 | 1,296 |
| 有键，终端或下游 Hash 写入 | 开 | 1 B | 0、0、0、3、3、3 | 432 | 1,296 |
| 无键轮转，下游 Hash 写入 | 开 | 1 B | 12 个任务各 1 行 | 419 | 5,028 |

有键组每个 Map 读取相同的三行，键均为 1。无键组每个 Map 读取四行，单独核对分布。写入组跟踪下游四个结果任务使用更新后的完整 Map 域，丢块场景确认只补算失效 Map 并重试受影响任务。各组以 DuckDB 双向 `EXCEPT ALL` 核对重复行和结果。

**验证索引。** 基于 `fb0e5f061` 的本地 Debug。报告目录 `runs/test-runner` 下，`20261221T091328Z-2669f827` 的 `pg_native_query_grouping_sets_composition` 只选 `shared_scalar_aggregate_boundaries`，计划见 `runs/pg-resident-t6vvppin/shared-cases/shared_scalar_aggregate_boundaries/*shared-scalar-observed-plan.txt`。`20261221T091507Z-d3a7f41a` 的 `spark_query_stage`、`native_aqe_rebalance_rectangles`、`native_aqe_source_graph`、`native_range_shuffle_execution` 均通过。表中数值见该批次 `shared-environments/test-shared-4jw_ka43/worker.log` 的 `REBALANCE_READ`。三个测试程序 SHA-256 前缀依次为 `b3d1981236e4`、`6e2628f5d4c3`（中间两项共用）、`9d2cc9dbe67c`。

**结论与重开条件。** 保留 A21、A22 和默认目标。测试目标下有键热点的最大输入减少三分之二，总读取字节不变，但任务数从 4 增至 6。未验证跨机或生产规模的耗时收益。若实际查询在默认目标下持续出现可拆的长尾任务，或拆分后小任务调度成本过高，再按相同来源、数据与并发比较任务长尾和请求耗时。

<a id="local-read"></a>
## D13 本地 Shuffle 读取 · 保留现状

**目标与停止条件。** 固定输入和桶数，分别切换 A16 的读取规划、H05 的本 Worker 借用，比较任务数、实际落点和传输文件数。覆盖所有非空块且不重复，结果、丢块恢复和取消必须保持正确。若减少传输依赖当轮落点，或没有稳定的端到端收益，不调整默认策略。

**三处决策。** [A16](../../modules/query/execution/src/adaptive/optimize_shuffle_with_local_read.cpp)默认开启。合格的已物化 Shuffle 可按 Map 改写，支持分布要求产生的 Exchange 和无键 Rebalance，排除 SinglePartition。现有 AQE 读再改写只接受前一种来源。广播 Hash Join 可改写探测侧。若目标并行度不少于 Map 数，每个 Map 将桶分为目标并行度除以 Map 数向下取整的组数，否则合并相邻 Map 并读全部桶。

[Master](../../modules/query/runtime/master/src/query/coordinator.cpp)根据读取范围提供[位置偏好](../../modules/query/runtime/master/include/lemo/master/shuffle_metadata.hpp)。Map 范围优先考虑选中输出的 Worker，普通完整桶在两维均少于 1,000 时也可偏好持有该桶至少 20% 字节的 Worker。[调度器](../../modules/query/runtime/master/src/scheduling/scheduling.cpp)允许回退到其他可用位置。[H05](../../modules/cluster/worker/src/server.cpp)默认开启，同 Worker 的合格 Exchange 输出可以[直接借用并校验](../../modules/cluster/worker/src/shuffle_io.cpp)，关闭后即使在同一 Worker 也走传输。A16 不保证落点，H05 不改变逻辑范围。

**上游对照。** Spark 4.0.1 [OptimizeShuffleWithLocalRead](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeShuffleWithLocalRead.scala#L68-L95) 和 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L258-L313)对照了合并前后的并行度。[ShuffleBlockFetcherIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala#L386-L470) 和[混合读取用例](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala#L299-L355)区分执行器本地、同宿主及远端块。Lemo 沿用按 Map 选区间的规则，借用限于同一 Worker，同宿主上的另一 Worker 仍需传输。未运行上游测试。

**本地对照。** [双 Worker 夹具](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)使用同一进程内两个独立 Worker 服务、文件输出、4 桶 RoundRobin，关闭合并与 Rebalance 拆分。每个 Map 读同样的四行（NULL、1、1、2），每桶一行。A16 关时按桶读，开时 3 Map 各读一整组，5 Map 分成 2、1、1、1 四组。[H05](../../modules/query/integration/tests/file_backed_aqe_fixture.hpp)仅在构造 Worker 时覆盖。每轮独立启动，各组调度落点可不同。

根据选中 Attempt 的端点和实例身份统计跨 Worker 的块数。准备阶段完成后到取回结果之间，逐台核对[传输层文件计数](../../modules/foundation/transport/src/server.cpp)增量，扣除每个结果任务交付给 Master 的一个文件，得到 Shuffle 下载数。H05 开启时仅跨 Worker 的块需要下载，关闭时同 Worker 也下载。每个 Map × 桶恰好读一次，不能把文件数换算成 RPC 次数、网络字节或耗时。

| Map | A16 | H05 | 结果任务 | 跨 Worker 块（两轮） | Shuffle 下载（两轮） |
|---:|---|---|---:|---:|---:|
| 3 | 关 | 开 | 4 | 6 / 6 | 6 / 6 |
| 3 | 开 | 开 | 3 | 0 / 0 | 0 / 0 |
| 5 | 关 | 开 | 4 | 10 / 10 | 10 / 10 |
| 5 | 开 | 开 | 4 | 4 / 0 | 4 / 0 |
| 3 | 关 | 关 | 4 | 6 / 7 | 12 / 12 |
| 3 | 开 | 关 | 3 | 0 / 0 | 12 / 12 |
| 5 | 关 | 关 | 4 | 10 / 10 | 20 / 20 |
| 5 | 开 | 关 | 4 | 4 / 8 | 20 / 20 |

**正确性与故障。** 各组用 DuckDB 双向 `EXCEPT ALL` 核对 NULL 和重复行。独立故障场景删除读域内最后一个 Map 的选中块，验证 Fetch 失败后只补算该 Map、重试原结果分区，另查运行中取消和释放。没有强制故障时消费者与丢块所在 Worker 相同。故障轮不计入上表。

**验证索引。** 本地 Debug 基线 `b3ecfe9e9`，报告位于 `runs/test-runner`。`20261221T103406Z-9e6d3411` 的 `spark_query_stage`、`master_control`、`native_fragment_network`、`native_aqe_source_graph` 通过，覆盖规则、调度偏好、独立进程借用与下载、共享夹具默认行为。首轮 `native_range_shuffle_execution` 的新增断言把共享调度器的历史当作两个独立列表而失败。按 Stage 区分后，`20261221T103702Z-ce877269`、`20261221T103800Z-87413456` 均通过，程序 SHA-256 前缀 `2753a42c365b`。两份报告目录保留了 CTest 原始输出副本 `local-read-ctest.log`，搜索 `LOCAL_READ maps=` 复核。

**结论与重开条件。** 保留 A16、H05 默认开启。小数据下两者配合减少了下载，但 3 Map 时任务数也减少，5 Map 时实际落点会影响传输。未测多机负载或端到端收益。若实际工作负载持续出现按 Map 读取后远端传输仍多、并行度下降且请求变慢，再按同一输入和并发比较每任务字节、跨机传输及等待时间。

<a id="batch-fetch"></a>
## D14 小块批量拉取 · 保留现状

**目标与停止条件。** H11 开关对照以服务端收到的 DownloadBatch、Download 次数为准。保持两块内容和接收预算不变，核对同源、跨源、恰好 1 MiB、超出 1 字节和只剩一个许可。每个输入独立完成，取消或失败后预算必须可复用。若符合条件时两次请求降为一次、其余安全回退且无证据支持扩大批次，保留默认开启和现有限制。

**规则与上游依据。** Spark 4.0.1 [ShuffleBlockFetcherIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala#L1457-L1515) 可合并同一 Map 的连续分区，[ShuffleBlockFetcherIteratorSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala#L522-L621)核对在途字节和单地址块数。Lemo 的[读取执行器](../../modules/cluster/worker/src/shuffle_io.cpp)只看已准入队列中的相邻项，要求同一调用、同一实际来源、主备状态相同。每次最多两块，不等待凑批。两块各占一份读取许可，独立校验和完成，详见[有界批量获取](../design/execution/shuffle.md#有界-shuffle-批量获取)。未运行上游测试。

**本地对照。** [shuffle_batch](../../modules/cluster/worker/tests/shuffle_batch_test.cpp)使用真实 ShuffleReader 和回环 gRPC 测试服务，两个不同键、内容分别为重复的 a 和 b。普通组为 4 KiB 与 8 KiB，门槛组为 512 KiB 与 512 KiB，超限组仅将第二块增加 1 字节。每次由测试预先向 [ShuffleInputStore](../../modules/cluster/worker/src/shuffle_inputs.cpp)申请恰好能放下两块的容量，确认额外 1 字节申请失败。表中峰值仅为这两块的预留量，不含 gRPC、服务端及其他进程内存。上限约束单次批量 RPC，两次单块读取可合计超过 1 MiB。

| 条件 | H11 | DownloadBatch | Download | 接收缓冲峰值 B | 释放后 B |
|---|---|---:|---:|---:|---:|
| 同源普通组 | 关 | 0 | 2 | 12,288 | 0 |
| 同源普通组 | 开 | 1 | 0 | 12,288 | 0 |
| 同源合计 1 MiB | 开 | 1 | 0 | 1,048,576 | 0 |
| 同源超出 1 字节 | 开 | 0 | 2 | 1,048,577 | 0 |
| 两个来源 | 开 | 0 | 2 | 12,288 | 0 |
| 同来源两份许可预占一份 | 开 | 0 | 2 | 12,288 | 0 |
| 全局四份许可预占三份 | 开 | 0 | 2 | 12,288 | 0 |

**故障与释放。** 每组逐块比对内容及完成次数，检查队列、运行项和调用批次排空。分别对每个使用的主来源同时重新申请两份来源许可和两份通用许可，验证四份全局许可可复用。原有故障组覆盖取消、超时、部分成功、Busy、主备失败、协议错误、旧端回退和回调异常，本轮也核对这些路径能重新取得许可。取消时首块已完成，第二块只通知一次失败。备用服务的许可未逐来源单独重取。

**验证索引。** 基于 `a6c844d59` 的本地 Debug，`runs/test-runner/20261221T105129Z-d77e1c87` 下 `shuffle_batch`、`worker_multi_fetch_cost`、`worker_shuffle_io_retry`、`worker_shuffle_busy`、`worker_input_budget` 均通过。随后将七组边界对照拆成独立 GoogleTest 用例，跨来源服务只接受各自的键，取消时按输入编号核对回调。复跑 `runs/test-runner/20261221T105958Z-ee72a27e` 中的七组对照和原有故障与传输组全部通过，`shuffle_batch_test` 的 SHA-256 前缀为 `25c3fff56452`。表中计数取自复跑目录的 `batch-fetch-ctest.log` 中的 `BATCH_FETCH case=`。

**结论与重开条件。** 保留 H11 默认开启、最多两块及合计 1 MiB 限制。符合条件的一对小块少一次 RPC，逻辑块数和接收缓冲需求不变。未测真实跨机流量、查询耗时或并发吞吐。若线上同源小块占比高且请求开销主导，再以相同输入、并发和预算对照等待时间、吞吐及尾延迟，评估是否需要调整批次。

<a id="worker-admission"></a>
## D15 Worker 并发准入 · 保留现状

**决策。** 保留 `worker_slots` 默认 2 和现有进程压力保护。满槽时拒绝未预取消的新执行请求，释放一槽后原请求可以重试，另一槽中的任务继续运行。本次未发现需要按查询调整共享实例设置的依据。R02 是规划并行度，不能用它替代 Worker 准入，见[资源参数](query-parameters.md#worker-budget)。

**准入和退出。** [WorkerServer](../../modules/cluster/worker/src/server.cpp) 在接纳时检查配置状态和内存余量。[TaskRuntime](../../modules/cluster/worker/src/task_runtime.cpp) 对已登记请求先核对重放，新任务按尚未释放的执行数检查槽位，排队也占槽。满槽时未预取消的新执行请求返回 Busy，不新增回执。预取消请求可登记取消回执，不占执行槽。配置或内存未就绪也会返回 Busy，不能只凭错误码判断原因。执行退出才归还槽位，收到终态后仍须核对容量。进程有上限时，[MemoryAdmission](../../modules/cluster/worker/src/memory_admission.hpp) 在 RSS 达到约 90% 时暂停，回落至约 80% 时解除暂停，接纳还需留出实例内存预算的 1/8。没有可用上限时不启用该保护。详见[进程压力准入](../design/worker.md#实例与-shuffle-存储计费及进程压力准入)。

**本地并发对照。** [worker_resources](../../scripts/test_worker_resources.py) 在同一回环 Worker 上固定两槽、5 线程、128,000,001 B 实例内存和 64 MiB 临时空间。两个长任务都在运行时，提交短任务返回 `RESOURCE_EXHAUSTED`，查该任务为 `NOT_FOUND`，前后容量均为运行 2、排队 0。取消第一个长任务并等到运行 1、排队 0 后，重试同一请求。短任务逐个提交，每个执行一次、成功并返回结果清单。第二个长任务在首组结束时仍在运行，取消并排空后再测空载组。

| 背景负载（按执行顺序） | 短任务成功数 | 观测完成率（个/秒） | 中位数 ms | P95 ms | 最大值 ms |
|---|---:|---:|---:|---:|---:|
| 一个长任务 | 20/20 | 447.2 | 2.202 | 2.539 | 2.757 |
| 空载 | 20/20 | 451.5 | 2.208 | 2.380 | 2.494 |

请求预先构造，复用同一 gRPC 通道。单次从提交到观察到终态和容量恢复，含 RPC 与 1 ms 间隔轮询。完成率按 20 除以整组秒数，P95 取升序第 19 个样本。满槽拒绝和等待取消不计入。每组仅一轮，顺序固定，无法分离预热及轮询误差。结果只说明短任务能完成，长任务保持运行状态不能证明其计算进展或公平性。

**故障与引擎边界。** 同一入口还检查配置排空、三槽并发、重启及 OOM 后无输出并可复用。独立的 [RSS 边界](../../modules/cluster/worker/tests/memory_budget_test.cpp) 用模拟读数验证暂停、恢复和未知值，[引擎测试](../../modules/engine/executor/tests/engine_output_contract_test.cpp) 验证降额失败保留原预算和 256 KiB 临时空间耗尽后释放。对照 DuckDB 2.0.0 的 `TemporaryMemoryManager::UpdateState`、[调度公平性测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/api/test_scheduler_fairness.cpp)与[临时空间测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/storage/temp_directory/max_swap_space_error.test)，实例内的保留量、局部调度和溢写继续由 DuckDB 负责。未运行上游测试。

**验证索引。** 基于 `8fa5b77b3` 的本地 Debug，`runs/test-runner/20261221T112752Z-50aec87b` 中 `worker_resources`、`worker_memory_budget`、三项 `memory_admission_*`、`cluster_runtime_boundaries`、`worker_task_runtime` 和 `engine_output_contract` 通过。两组原始纳秒样本在 `main-it-results.xml` 的 `admission` 字段。测试结束后单独计算并保存在同目录 `admission.sha256` 的 Worker 夹具和 Python 脚本 SHA-256 前缀分别为 `02956d7f6aa5`、`edec3b4486d2`。

**重开条件。** 本轮绕过 Master，未测调度排队时间，未同时施加 RSS 和临时空间压力。若持续出现排队或长短任务相互阻塞，先关联同一时间窗的等待、Busy、RSS、溢写、任务进度和取消释放，再在相同硬上限下交替比较固定与自适应准入的吞吐、尾延迟和公平性。

<a id="sources"></a>
## 上游依据与适用边界

| 对照源码 | 已核对的处理 | 在本项目中的取舍 |
|---|---|---|
| Spark 4.0.1 [SQLConf](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala#L5313-L5318) 与 [CoalesceShufflePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala#L53-L103) | 初始覆盖依赖 AQE 与合并同时开启，合并按兼容组及统计量分配目标并行度 | D01 与 D09 分开测。前者需要估算，后者可用实际输出，不能把后验数据当作首轮输入 |
| DuckDB 2.0.0 [TemporaryMemoryManager::UpdateState](https://github.com/duckdb/duckdb/blob/v2.0.0/src/storage/temporary_memory_manager.cpp) | 依据剩余需求、最低保留、可用内存和临时目录调整保留量 | D15 只研究 Worker 准入。[本地内存和 spill](../design/README.md#single-engine-execution-boundary)仍由 DuckDB 负责，不能按进程剩余量给每个任务重复授信 |
| Doris 3.0.3-rc01 [runtime_filter.cpp](https://github.com/apache/doris/blob/3.0.3-rc01/be/src/exprs/runtime_filter.cpp#L451-L514) | 合并过滤器时，纯 IN 达到数量门槛可放弃，混合模式可转为 Bloom | D08 先衡量准备成本和可放弃条件。引入原生 Bloom 涉及另外的能力边界 |

这里只核对上述源码分支。每项进入设计时再检查对应版本的上游用例、失败和恢复行为，记录采用与保留的差异。没有执行上游测试。

<a id="acceptance"></a>
## 单项交付规则

同一时间只推进一项。启动时在原行写明状态并链接本页的单项记录，先写目标、反例和停止条件，评审范围后才实现。未达标先补证据或修正，遇阻记下缺口，不能把下一项改动混入同一轮验证。

| 阶段 | 进入下一阶段的条件 |
|---|---|
| 候选 → 评估中 | 明确目标查询、当前决策者、可观测信号、预期收益、对照及不可突破的约束 |
| 评估中 → 待验收 | 产品方案通过评审并实现。自动、手动、关闭各自的作用域、优先级与默认值可解释，统计未知或过期有合法回退，错误和损坏不能静默跳过 |
| 待验收 → 已完成 | 下列四类证据齐全，独立审查关闭发现，写明制品、报告、适用范围、未覆盖项、回滚办法和默认启用结论。默认启用需单独依据 |
| 评估中 → 保留现状 | 证明已有策略已足够，或收益不足以覆盖风险。记录证据与重开条件，明确结束该项后才能开始下一项 |

1. **正确性。** UT 验证边界、缺失与溢出。IT 核对真实消费者、规则关闭、显式覆盖、缓存隔离和实际生效。E2E 核对 PG、双 Worker 与独立参考结果，包含非空、空、NULL、重复、排序及相关类型。
2. **可观测性。** 记录请求、决策阶段、统计来源与有效期、候选值、最终值、拒绝或回退理由。用[规划与 AQE 事件](../testing/benchmarking.md#规划与-aqe-决策)区分提出、安装和实际消费。
3. **故障与资源。** 针对受影响路径验证取消、超时、重试、统计失效和释放。遵守[物化与修订边界](../design/planning/adaptive.md)，不得改变已发布结果的身份或越过硬预算。无关项注明理由。
4. **收益与发布。** 对照现有默认、手动值及自动值，保留不利样本、并发代价和波动。同步配置、参数表和负责模块的设计说明，验证停用后能恢复原路径。记录结论变化时更新同一行。

参数成熟度仍由[查询参数表](query-parameters.md)维护，Spark 移植范围见[原有 AQE 合同](spark-aqe.md)。如形成正式工作项，按[事项流程](../README.md#issue-recording-workflow)关联现有编号，派单与发布状态只维护在统一总览。
