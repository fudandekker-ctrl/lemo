# 优化器统计信息与使用边界

本页维护来源统计的单位、获取成本与实际消费者。层次职责见[数据描述](../design/data-description.md#来源统计与中间关系估计)，来源操作见[扫描规划](scan-planning.md#显式来源列统计)，策略见[广播选择合同](optimizer-framework.md#初始自动广播的选择合同)。

## 格式、统计与估算的扩展边界

- **格式适配**：`storage/parquet.hpp` / `modules/storage/formats/src/parquet.cpp` 负责 Parquet Schema、页脚和 row-group 解释，读取经过既有 FileIO。`table/parquet.hpp` 负责查询 TableDefinition 与 Storage 元数据的适配，旧 `table/table.hpp` 只作兼容包含；将来新增格式提供自己的解码适配，不在统计消费者内增加 URI 或格式分支。当前 `TableDefinition.file_row_groups` 仍是显式 Parquet 分片提示，不据本次拆分宣称 ORC 或统一格式扫描协议已经实现。
- **统计事实**：`common/statistics.hpp` 及其实现仅依赖通用 Schema/类型，拥有可选值、证据、袋合并、简单 NDV 推导和精确范围资格；不依赖格式读取、存储客户端、逻辑/物理计划或 DuckDB。格式适配提取事实，统计层决定证据是否足以作精确范围证明。规划通过 `statistics_has_exact_range` 消费，格式来源名单不散落在规划器中。保留现有枚举数值、序列化含义与资格，不扩展可信来源。
- **估算与选择**：`modules/query/plan/src/physical_estimates.cpp` 单独拥有现有行宽/大小估算公式；`PhysicalEstimate` 继续绑定计划输出身份，优化器消费估算选择策略。估算值与固定来源事实不互相冒充。该拆分不修改公式、默认宽度、阈值或可选策略；尚无完整时间代价模型。

存储介质、网络拓扑、延迟与带宽属于未来估算器的独立环境输入，不写入列统计、格式 Schema 或页脚解码。当前没有新增未被使用的环境参数、CostEvaluator 接口、网络自适应或完整 CBO；未来引入其运行能力仍需单独设计和验证。Shuffle 格式继续归 Shuffle，本次未将其重定义为普通表格式。

实际阅读 Spark **4.0.1** 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Statistics.scala`（统计值及 runtime 标记）和 `execution/adaptive/costing.scala`（Cost/CostEvaluator）以核对事实/估算与评估策略的职责分离。采用职责边界，不迁移 JVM 接口或 Spark 完整 AQE 代价机制；公式及 DuckDB 值类型仍沿本项目现有适配。未运行上游测试套件。

## 来源信息

`TableStatistics` 描述整个固定来源袋，`ColumnStatistics` 按字段 ID 和类型绑定。定义与证据资格见[通用统计契约](../../modules/foundation/common/include/lemo/common/statistics.hpp)，袋合并及简单事实推导见[statistics.cpp](../../modules/foundation/common/src/statistics.cpp)，Parquet 解码见[parquet.cpp](../../modules/storage/formats/src/parquet.cpp)。值存在、值合法与规划器实际使用是三件不同的事。

| 指标 | 含义与获取 | 缺失或限制 |
|---|---|---|
| rows | 固定文件袋行数；本地/远端 Parquet footer，保留重复文件重数 | rows_known=false 表示未知，不是零行 |
| stored bytes | 压缩存储字节；固定文件元数据，按袋累加 | data_bytes_known=false 表示未知，不是零字节 |
| NULL count | 全部行组合法 NULL 计数的和 | 缺项不能当作零 |
| min/max | 支持的整数及有限 DATE 的包含范围 | 缺失、非法或不支持类型保持未知；精确极值与包含范围分开 |
| NDV | 不含 NULL 的全袋不同值数 | 多文件/行组 NDV 不能相加；仅接纳可证明完整的值或空/全 NULL、单点域推导 |
| 平均有效载荷宽度 | 非 NULL VARCHAR 的 UTF-8 / BLOB 字节平均值 | 默认未知，不以压缩列块大小除行数代替 |
| 单列常见值频率 | 已有来源统计提供的有符号整数精确频率；每列最多 16 项、每来源最多 16 列，NULL 另计 | 缺失保持未知，不主动扫描补齐 |

### 查询内的统计读取与汇总

[StatisticsSummary](../../modules/foundation/common/include/lemo/common/statistics_summary.hpp) 分开返回实测行数、存储字节和规划估计行数。三项均可缺失。没有输入证据时返回空值，已确认零行的文件仍可有非零字节。按互斥分区或文件出现次数汇总时，缺项或加法溢出只使对应指标未知。列事实和仅供估算的列信息保留各自的证据检查，不按分区累加 NDV。

- [固定来源](../../modules/query/plan/include/lemo/plan/fixed_statistics.hpp)借用当前绑定的表或文件统计。整表优先使用原有 TableStatistics。选中文件行数仅作估计，附带的列成本须匹配快照版本、文件顺序、重数和行数。按文件序号下钻仅查该文件已有证据；显式调用 `rollup_fixed_files` 才遍历整个文件袋，不回填表统计。运行时裁剪后的扫描沿用原有拒绝继承规则。
- [OutputTracker::statistics](../../modules/query/runtime/master/src/query/output_tracker.cpp) 只读取当前物化结果，可按 Stage 输出端口、分区和完整 TaskIdentity 查询。结果附带查询、计划摘要和物化代次。未完成、失效、已释放、旧 Attempt 或范围不匹配时无结果。压缩为空桶位图的输出按已验证的零行零字节计。控制轮次切换后须重新查询。该接口不改变调度、恢复或 AQE 的有效性判定。
- 按端口汇总只遍历已有分区计数，按 Task 查询复用已选输出索引和空桶位图。不会读取数据文件、启动额外 Task 或持久化运行时统计。Task 内部算子未报告的指标继续缺失。

[端口汇总](../../modules/query/adaptive/contracts/include/lemo/adaptive/output_statistics.hpp)供诊断、普通及自适应 Shuffle、预执行和广播读取。各入口先按原有职责确认物化来源、绑定和代次。已知端口缺少预期桶、布局不符或统计与选中清单不一致仍按原路径拒绝，不能解释为空输入。诊断按无符号 64 位逐项检查溢出，AQE 汇总保留 Catalyst 大整数精度。

| 已物化 Shuffle | 行数与存储字节 | MapStats |
|---|---|---|
| 计划确认没有 Map 任务 | 合计均为 0，不能按 Task 或桶下钻 | 空值 |
| 有 Map，全部为已证明的无载荷空桶 | 合计均为 0，可按桶下钻 | 原分区数的全零向量 |
| 有 Map，零行但有文件字节 | 行数为 0，保留实际字节 | 各桶实际字节 |

[运行时适配](../../modules/query/integration/src/native_runtime_statistics.hpp)只在规划回调内构造属性映射。预留的列统计按输出 ExprId 与类型匹配，当前生产路径没有执行列统计提供方，属性映射为空。不会继承扫描前的源列值。未物化的 QueryStage 不发布运行时统计，LogicalQueryStage 仍可回退到逻辑估计。

对照 Spark 4.0.1（上文固定提交）的 `QueryStageExec.computeStats`、`ShuffleExchangeExec.mapOutputStatisticsFuture/runtimeStatistics`、`BroadcastExchangeExec.runtimeStatistics`、`MapOutputTracker.getStatistics`、`MapOutputTrackerSuite` 的输出注销用例和 `AdaptiveQueryExecSuite` 的 SPARK-35442。采用物化后读取和零 Map 语义，实际计数沿用 Lemo 已选清单和有效代次。未运行上游测试。

<a id="fixed-scan-statistics"></a>
### 固定扫描的规划跟踪

开启查询跟踪后，按 `trace_parent` 和 `source` 对照两个事件。[来源解析](../../modules/query/integration/src/sql_execution.cpp)的 `source_statistics` 只检查 `TableStatistics`，因此 `missing-table-statistics` 仍可能对应已知行数。[固定扫描](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)每次实际调用 `estimate_statistics()` 时用 `fixed_scan_statistics` 记录交给 Catalyst 的结果。统计缓存命中时可能没有新事件，同一来源也可能多次估算。该事件不能证明某条 CBO 规则使用了这些值或改变了计划。

| 字段 | 读法 |
|---|---|
| `rows`、`rows_source` | 行数来自表统计 `table-statistics` 或已选文件合计 `selected-file-rows`。已知零行保留 0，未知时仅给出 `rows_reason`，例如 `missing-file-rows`、`row-count-overflow` 或 `runtime-pruned` |
| `logical_bytes`、`bytes_source` | `rows-times-read-width` 表示行数乘以含行头的读取宽度。扫描未提供逻辑大小时省略数值，标记 `default` 并给出 `bytes_reason`，例如 `no-logical-size` 或 `size-overflow`。[Catalyst 转换](../../modules/query/catalyst/src/plans/logical/data_source_relation.cpp)随后使用规划默认值，压缩文件大小不参与替代 |
| `null_count_columns`、`min_max_columns`、`ndv_columns` | 分别统计通过校验并上报 NULL 数、完整范围、NDV 的列数。各项独立计数，允许同一列同时贡献多项。计数为 0 表示没有上报该指标 |
| `columns_source`、`column_reason` | 来源包括表统计 `table-statistics`、清单 `manifest`、整表估计 `whole-table-costs` 及两者合并的 `manifest-and-ndv`。整表 NDV 为估计值。缺失时可见 `no-column-costs`、`no-usable-columns` 等原因。优先记录首个被拒绝的值对应的原因，其次记录首个有具体缺失证据的原因，能定位到指标时用 `column_metric` 标明。例如多行组只有 NULL 数和范围时仍可看到 `ndv` 和 `requires-scan`。已通过校验的指标仍计入。整表成本与输入不匹配时记录 `cost-input-mismatch` |

## 实际消费者

| 消费层 | 当前使用的信息 | 边界 |
|---|---|---|
| Catalyst 逻辑计划与 CBO | [扫描报告](#catalyst-v2-source-statistics)中的可选行数、逻辑大小和列统计 | 依当前输出的 ExprId 绑定。列统计可用性和是否进入 Join 搜索分别判断 |
| DuckDB 规划代理 | rows_known=true 的来源总行数及可靠类型化列范围 | 行数仅为 estimated cardinality；列范围供原生优化器证明谓词/空 Join，不提供 NULL 性、分布或最大行数证明 |
| 分布式 PhysicalPlan | 独立已知的 rows、stored bytes，以及匹配字段的 average_width | 按下节规则生成可选规模估计；不是 Hash 内存或网络流量保证 |
| 自动广播 | 合法侧的可选规模 bytes | 未知侧不参与，关闭自动规则或没有合格候选时保持保守方案 |
| AQE | 已验收、选中且代际有效的 Attempt 输出 rows/bytes | 不提供 Shuffle 列统计，不改变输出选择权威 |

**成本估算与执行证明**

- [FilterEstimation](../../modules/query/catalyst/src/plans/logical/stats_estimation/filter_estimation.cpp) 对支持的谓词使用 NULL 数、NDV、范围或直方图等信息。[JoinEstimation](../../modules/query/catalyst/src/plans/logical/stats_estimation/join_estimation.cpp) 对满足条件的连接键使用 NDV 或直方图估算。具体估算值依赖表达式和统计完整性。
- [AggregateEstimation](../../modules/query/catalyst/src/plans/logical/stats_estimation/aggregate_estimation.cpp) 要求子计划行数已知。分组表达式须为有 NDV 和 NULL 计数的属性。每列按 NDV 加可能的一个 NULL 组计算，乘积以输入行数为上限。无分组键时估为一行。该乘积不能作为多列联合 NDV 的观测值。
- [成本 Join 重排](catalyst-rules.md#cost-based-join-reorder)在检查输入数、阈值和条件后，按顺序读取各输入的行数。已知零行通过行数检查，缺失行数则停止本次搜索。仅有默认大小时，行数仍未知。

这些估计服务于 Catalyst。原生桥接没有把所有指标注册为 DuckDB 列统计，固定来源也不从常见值频率生成直方图。受管分组观测的 HLL 见 [N10](#ndv-packed)。逻辑估计不能作为裁剪证明、实际内存占用或 CPU、I/O 耗时。

<a id="ndv"></a>
## 列不同值数（NDV）专项

**N01 结论。** 优先验证 DuckDB 原生聚合状态，先覆盖固定输入的单整数列。现有页脚快路径不变。N02 已统一统计校验，N03 已验证本地状态往返，N04 已验证双 Worker 合并，N05 已验证受管目录内的持久化。N06 提供默认关闭的后台采集。规划观测与 [CBO 连接键估计](#cbo-join-key-counts)分别控制。

### 先确定统计范围

两个文件的键分别为 {1, 2, 3} 和 {2, 3, 4}，不含 NULL。两个独立任务的 Partial 共输出 6 行，装入一个任务时输出 4 行，整表 NDV 始终是 4。若某个任务含 NULL，还应给该任务加一个 NULL 组。[局部聚合估算](#partial-group-rows)要先在任务内求并集，再累加任务输出行数。整表 NDV 不能代替任务 NDV。

- [Parquet 读取](../../modules/storage/formats/src/parquet.cpp)仅在单行组且计数可用时采纳页脚 NDV。[统计合并](../../modules/foundation/common/src/statistics.cpp)不累加不同值数，可推导空输入或全 NULL 为 0、存在非空值的单点域为 1。[扫描适配](../../modules/query/table_access/src/scan.cpp)保留逐文件统计，[固定扫描](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)检查非空行数约束。
- [逻辑聚合](../../modules/query/catalyst/src/plans/logical/stats_estimation/aggregate_estimation.cpp)和[物理任务](../../modules/query/spark_task/src/partial_group_rows.hpp)使用不同输入域。[E04 对照](adaptive-decisions.md#exchange-estimation)有 8 次精确、64 次仅上界，未得到普通 NDV 点估计。原有 distinct_count 只承载精确事实。

### N02 统计模型

[Ndv](../../modules/foundation/common/include/lemo/common/ndv.hpp) 统计非 NULL 的不同值数。全 NULL 可以有精确值 0，未知则无数值并保留来源和不可用原因。NULL 组由分组估算单独计算。

- **精确值**来自当前固定输入。按字段 ID、完整类型和来源证据读取，检查已知行数、可信 NULL 数及精确整数或日期范围。非空行存在时 0 无效，两个端点不同时 1 无效。对已进入 `TableStatistics` 的数据，矛盾的 NDV 退回未知，独立有效的 NULL 数仍可用。若 Parquet 解码时已因页脚矛盾丢弃整列统计（如已知有非空行但 NDV 为 0），此处无法恢复 NULL 数。合并后推导单值需要可信的非空计数和精确端点。
- **近似值**单独存放在内存中。来源方提供不可变版本和完整输入范围标识，包含切片及重复次数。读取时逐项比对来源、版本、范围、字段 ID、类型、算法和算法版本。缺项、过期或不匹配时返回未知。沿用 Spark 的非空行数约束，接收端拒绝越界值，避免掩盖来源错误。
- **使用边界**由 `exact()` 和 `for_cost()` 区分。固定扫描和来源日志的列事实只接收通过校验的精确 NDV。[单文件](#ndv-task)与[装箱任务](#ndv-packed)观测单独使用近似值。近似值仅供成本估计，不能证明结果、排除数据或生成硬上界。[合同测试](../../modules/foundation/common/tests/statistics_test.cpp)覆盖身份与失效，N03 用真实估计验证成本接口。N06 已接入后台采集。N07 的分组观测不参与决策，受管连接键的成本估计见[适用条件](#cbo-join-key-counts)。

### 源码依据与取舍

1. **DuckDB 2.0.0。** [DistinctStatistics](https://github.com/duckdb/duckdb/blob/v2.0.0/src/storage/statistics/distinct_statistics.cpp) 的采样更新与合并维护样本量和总量，[聚簇数据测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/storage/distinct_statistics_sample.test)检查采样偏差。原型建议先用完整输入的 [approx_count_distinct](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/aggregate/distributive/approx_count.cpp)，单独评估算法误差。[状态测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregate_state_export/approx_count_distinct_export_state.test)覆盖导出、合并后与直接估算一致、空输入及全 NULL。该版本导出精度 10 和 1,024 个寄存器，按寄存器取最大值合并。导入校验精度、长度、空字段和寄存器范围。先验证 Lemo 的[聚合绑定](../../modules/query/native_planning/src/state_binding/aggregate_state_binding.cpp)和[嵌套载体](../../modules/query/native_fragment/src/state.cpp)能否支持该状态，不另写序列化器。
2. **Spark 4.0.1。** [CommandUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/command/CommandUtils.scala) 用 HLL++ 估计并限制到非空行数。[HyperLogLogPlusPlus](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/HyperLogLogPlusPlus.scala) 跳过 NULL 并合并缓冲区，[测试](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/aggregate/HyperLogLogPlusPlusSuite.scala)覆盖 NULL、误差参数与合并。[AggregateEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/AggregateEstimation.scala) 单独计算 NULL 组并限制到输入行数，见[测试](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/statsEstimation/AggregateEstimationSuite.scala)。借鉴消费口径，不假定 HLL++ 与 DuckDB 状态兼容。限幅不会使估计成为精确值。
3. **Doris 3.0.3-rc01。** [StatisticsJobAppender](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/statistics/StatisticsJobAppender.java) 按列优先级入队，[StatisticsAutoCollector](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/statistics/StatisticsAutoCollector.java) 取任务后再次判断是否需要分析，选择全量或抽样并处理失败。[OlapAnalysisTask](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/statistics/OlapAnalysisTask.java) 另行选择抽样行数与估算模板。核对了[优先级测试](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/test/java/org/apache/doris/statistics/StatisticsAutoCollectorTest.java)和[抽样测试](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/test/java/org/apache/doris/statistics/OlapAnalysisTaskTest.java)。借鉴候选列筛选和执行前复核，不直接套用 Tablet 抽样公式。
4. **Iceberg。** Java 1.9.2 的 [NDVSketchUtil](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/NDVSketchUtil.java) 按快照读取，生成 Theta 摘要及 NDV 属性。[ComputeTableStatsSparkAction](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/ComputeTableStatsSparkAction.java) 写 Puffin 再提交统计引用，[测试](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/spark/v3.5/spark/src/test/java/org/apache/iceberg/spark/actions/TestComputeTableStatsAction.java)覆盖无快照、NULL、无效列和跨快照 Schema。本项目固定的 iceberg-cpp 62c5c2f81b1d 有[按快照设置和移除统计](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/update/update_statistics.cc)及[替换和冲突重试测试](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/update_statistics_test.cc)。借鉴快照和字段身份。按 [Puffin 规范](https://iceberg.apache.org/puffin-spec/)区分摘要格式，不能把 HLL 写成 Theta。Lemo 尚未验证摘要持久化和提交链路。

### 进度与验收

| 编号 | 状态 | 最小范围和验收条件 |
|---|---|---|
| N01 源码调研 | 已完成（静态） | 已核对上述实现和测试源码，未运行上游测试 |
| N02 统计模型 | 已完成（本地） | 区分精确值、近似值、未知及原因，明确来源、字段 ID、类型、输入范围和算法版本。覆盖 0 与缺失、超界、过期、类型不符。近似值不得用于正确性证明、排除数据或硬上界 |
| N03 本地采集 | 已完成（本地原型） | 固定整数列，对比 DuckDB 直接估计、状态往返和精确去重。覆盖稀疏、倾斜、空输入、NULL、损坏状态。记录误差、耗时和内存 |
| N04 分布式合并 | 已完成（双 Worker） | 双 Worker 验证重叠、重复文件、装箱、切片与重试。只合并范围完整且兼容的已选状态，核对同输入直接估计。范围不明时回退 |
| N05 持久化与失效 | 已完成（受管目录内部） | SQLite 派生缓存随表头变化失效。覆盖删除、字段演进、冲突、回滚、重启和旧库升级 |
| N06 自动维护 | [已完成（本地，默认关闭）](#ndv-maintenance) | 明确手动关闭、列优先级、更新触发、资源限额与取消。验证关闭无额外扫描，失败不发布部分结果，不阻塞普通查询 |
| N07 规划消费 | [单键分组观测](#ndv-single-group)、[CBO 连接键](#cbo-join-key-counts) | 分组估计仍仅供观测。连接键可用整表缓存，未验证性能收益 |
| N08 文件级统计 | [采集与复用已完成（本地）](#ndv-files) | 同版本、完整单文件的单键分组观测。任务映射见 [N09](#ndv-task) |
| N09 单文件任务 | [D06 估计对照已完成（本地）](#ndv-task) | 完整单文件按路径绑定，切片另见 N11，未启用自动选型 |
| N10 装箱任务 | [D06 多文件并集观测已完成（本地）](#ndv-packed) | 完整文件合并 DuckDB HLL，单独验证小文件合并开关 |
| N11 行组切片 | [D06 切片观测已完成（本地）](#ndv-slice) | 已有 Parquet 页脚统计按任务范围对齐，无法证明键域并集时回退 |
| N12 受管行组 | [元信息枚举和固定清单](#ndv-managed-slice) | 超过目标的文件限量补充页脚，沿用已有切分开关 |

N02 本地 Release 验证覆盖统计、Parquet、固定扫描、来源桥接及局部聚合（`20261221T144845Z-43689e5c`），以及运行时裁剪和双 Worker PG（`20261221T145221Z-3dcc9557`）。与 E04 相同 SQL、文件内容及 Worker 资源下，18 个场景的 72 份计划去除来源路径和快照标识后相同，432 次执行的分区数、扫描任务数、局部聚合行数及 Shuffle 字节数一致。此对照只验证已有路径，未测近似算法误差或提速。

N02 只涉及统计语义和验证。新增公共字段、持久化格式、执行阶段或后台任务须另行评估。N01–N12 不增加自适应决策总数。

### N03 本地采集验证

[native_local_ndv](../../modules/query/native_planning/tests/local_ndv_test.cpp) 复用[聚合状态夹具](../../modules/query/native_planning/tests/state_codec_contracts.hpp)，7 个输入用例和 1 个损坏恢复用例分别创建独立实例。通过片段绑定、序列化与恢复执行 DuckDB `approx_count_distinct(v) EXPORT_STATE`。原生嵌套列经带元数据的边界解码后，在同进程另一 DuckDB 实例执行 `finalize`。7 组的往返值均与直接估计一致。所有直接估计经 N02 校验仍为近似值，包括与精确值相等的结果。空精度、错精度、寄存器不足、NULL 寄存器、寄存器越界分别核对导入错误，每次拒绝后都能在同一接收端恢复正确结果。

本地 Apple M5，Release，DuckDB 2.0.0，两个实例各 1 线程，生产端关闭优化器。输入为内存表 BIGINT 列，空表以外前三组各 8,192 行，后三组各 16,384 行。建表和输入计数不计时。每组预热一轮，随后按精确、直接、往返顺序重复三轮，表中为墙钟中位数。精确和直接计时包含 SQL 解析到结果读取，往返含片段和载体处理、接收端查询与读取。各路径工作量不同，不据此推断提速。

| 输入 | 精确 NDV | 直接及往返 NDV | 相对误差 | 精确 µs | 直接 µs | 往返 µs |
|---|---:|---:|---:|---:|---:|---:|
| 空表 | 0 | 0 | 无分母 | 84 | 67 | 4599 |
| 全 NULL | 0 | 0 | 无分母 | 122 | 66 | 3993 |
| 常数 | 1 | 1 | 0% | 114 | 74 | 3970 |
| 混合 NULL | 24 | 24 | 0% | 117 | 70 | 3948 |
| 稀疏键 | 4096 | 4006 | -2.20% | 192 | 101 | 4238 |
| 倾斜键 | 129 | 129 | 0% | 139 | 95 | 4212 |
| 全唯一 | 16384 | 15600 | -4.79% | 225 | 91 | 4258 |

每个单行编码批次的 `DataChunk::GetAllocationSize()` 均为 4,112 字节。该数只描述批次分配量，不能代表进程峰值、网络字节或每组增量。原始记录在 `20261221T151427Z-d29741c5/n03.log`，同目录 `n03.sha256` 记录测试制品、夹具和 DuckDB 动态库。误差仅适用于这些固定样本。此处未验证分布式规划的聚合绑定资格、实际 Shuffle 或多状态合并。

### N04 双 Worker 合并

[原生聚合绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)保留 DuckDB 的顺序依赖标记。对单个无额外类型注解的 BIGINT 参数，`native_source_combinable_aggregate` 恢复私有定义，与系统目录重新绑定的 `approx_count_distinct` 核对回调、属性、参数和返回类型，要求能恢复状态且支持导入、导出和合并。沿用 DuckDB 2.0.0 的 HLL 寄存器逐位取最大值和[原生聚合状态通道](aggregation.md)，不累加局部 NDV。没有增加 PG 函数、新阶段或独立序列化协议。

[分布式用例](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)使用两个进程内 Worker 服务、静态计划和文件型 Shuffle。每份 Parquet 含 8,192 行，4 个行组。A、B 键域重叠，NULL 比例不同。输入 A、B、A 共 24,576 行、21,210 个非空值。HLL 无法单独识别重复消费，故同时比对总行数、非空数和最终选中的任务尝试。

| 同一输入的布局或故障 | 选中 Partial 数 | 合并 NDV | 对照 |
|---|---:|---:|---|
| 整文件 | 3 | 10,684 | 与完整输入直接估计一致 |
| 小文件装箱 | 2 | 10,684 | 同上 |
| 按行组切片 | 12 | 10,684 | 同上 |
| 移除一份已选输出 | 3 | 10,684 | 读取失败一次，丢失的生产任务和最终任务选中第 2 次尝试，其他生产任务仍用第 1 次 |

另测全 NULL 输入返回 0。重试对照 Spark 4.0.1 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 FetchFailed 处理和[重提测试](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala)，使用现有 Coordinator 的输出选择与失效逻辑，未修改调度策略。INTEGER 未获本项资格，遗漏文件出现次数的分区计划和混入其他函数元数据的状态被拒绝。估计值经 N02 成本接口校验，覆盖标识缺失或次数不符时保持未知。标识由测试夹具提供，尚未自动生成或发布统计。

本地 Release `20261221T153302Z-5c883c0f` 的 `native_distributed_ndv`、`native_local_ndv`、`catalyst_native_aggregate`、`native_aggregate_rdd_basic` 共 20 个用例通过，原始结果与制品摘要见 `n04.log`、`n04.sha256`。本轮验证状态合并一致性，未验证 AQE 改写、跨进程故障、持久化或性能收益。

### N05 持久化与失效

首版选择[受管目录内的 SQLite 派生缓存](metadata-service.md#managed-ndv)。受管删表路径尚未接管统计文件的归属和回收，不能直接写 Puffin。本轮只保存可丢弃的单列估计值与校验依据，不能用它重建 HLL 或增量合并。完整性优先，Schema 变化、分区清空、维护改写等任何表头变化都保守失效。

源码对照固定 iceberg-cpp `62c5c2f81b1d` 的 [SqlCatalog::UpdateTable](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/catalog/sql/sql_catalog.cc)、[SQL Store](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/catalog/sql/catalog_store_sqlpp23_internal.h) 和[旧表头冲突测试](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/sql_catalog_test.cc)。沿用对预期 metadata 位置的条件检查。另核对 [UpdateStatistics](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/update/update_statistics.cc) 和[按快照替换与重试测试](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/update_statistics_test.cc)。本地缓存不会创建统计文件、推进表头或将过期结果重试到新版本。未运行上游测试。

本地 C++23 Release `20261221T155525Z-8dcd4fe2` 的 5 个入口共 54 个用例通过，制品摘要在同目录 `n05.sha256`。[存储单测](../../modules/catalog/metastore/tests/iceberg_store_unit_test.cpp)覆盖旧目录升级、并发冲突、未提交及损坏记录、故障回滚和旧读取围栏。[运行时集成](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp)复用 Schema 与分区覆盖流程，以真实受管表、固定读取和人工构造的候选统计验证发布、版本变化、同名重建、分区过滤和服务重启。两个流程共用 `metadata_runtime` 的一个报告用例。此处单独验证 N05，跨进程采集和发布见 N06b。

<a id="ndv-maintenance"></a>
### N06 自动维护

目标是给有需求的列补齐缺失统计。普通查询可以在任何时刻沿统计未知的路径继续。已实现服务端决策、单次发布和内部后台队列。常驻 Master 可在成功发布查询结果后触发采集，默认关闭。

| 子项 | 状态 | 交付和验收条件 |
|---|---|---|
| N06a 采集决策 | 已完成（内部） | 固定读取、按字段优先级去重、单次行数和文件数预算、关闭、取消及缓存探测。验证选列、发布、再次决策和表头变化 |
| N06b 采集执行 | 已完成（单次调用） | 由查询侧在单独的完整读取上执行 N04，核对同一字段、算法版本、总行数、NULL 数、无残余过滤及选中输出，才允许 N05 发布。双 Worker 对照直接估计。丢失输出、取消、失败或表头变化均不得发布部分估计 |
| N06c 自动维护 | 已完成（本地 Master） | 从实际 Join 和分组键提取优先需求，其他被引用列次之。按表、表头、字段和算法版本合并重复需求，调度前重查。限制并发、累计扫描量和重试间隔。验证提交冲突、资源不足、重启及取消后释放 pin，前台查询不等待维护 |
| N06d 控制和观测 | 已完成（本地） | [启动参数](configuration.md#master-自动-ndv-采集)控制采集、预算和退避。记录跳过原因、队列年龄、尝试耗时、计费量与发布结果。默认启用需另行评估 |

**决策合同。** [选择逻辑](../../modules/catalog/transaction/src/iceberg/service_algorithms.hpp)接受调用方提供的键列与其他列，组内保持输入顺序。只考虑当前 Schema 中明确请求的 BIGINT 字段 ID。每次最多选一个缺失列，返回的决定只适用于本次输入。行数取固定文件记录总数，重复文件按出现次数计，等于预算允许。默认关闭，两个预算默认零。关闭、取消、未知行数、空表、超预算或没有合格字段均可在探测前退出。取消也在探测返回后复核，不能中断已在执行的元数据 I/O。

[目录服务](metadata-service.md#managed-ndv)对一次决策最多复核一次完整文件列表，每个候选列独立检查当前表头和活动读取。跳过已有值或不可用记录后继续尝试下一列。全部占键时优先报告不可用记录。决策不读数据页，不建立后台线程。并发决策可能选到同一列，N05 仍负责最终冲突检查。单次预算无法限制全局负载。

**源码依据。** 复核 N01 所列 Doris 3.0.3-rc01 的 StatisticsJobAppender、StatisticsAutoCollector 和优先级测试，采用按需分级、去重和执行前复核，暂不引入队列和抽样。Spark v4.0.1 [AnalyzeColumnCommand](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/command/AnalyzeColumnCommand.scala) 和 [StatisticsCollectionSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/StatisticsCollectionSuite.scala)核对选列、类型和空表。自动维护遇到不合格列时跳过，保留其他候选。核对 DuckDB v2.0.0 [PhysicalVacuum](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/helper/physical_vacuum.cpp) 的列类型筛选、局部状态合并与最终安装，以及[空表测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/fuzzer/afl/analyze_empty_table.test)。本地对空表免扫描，沿用 N04 的类型范围。未执行上游测试。

**验证。** 本地 Release `20261221T161229Z-11d077e1` 共 6 个入口 80 个用例通过，制品摘要见同目录 `n06.sha256`。[算法单测](../../modules/catalog/metastore/tests/metadata_algorithms_unit_test.cpp)核对探测次数、优先级和预算，[存储单测](../../modules/catalog/metastore/tests/iceberg_store_unit_test.cpp)核对损坏记录仍占键，[运行时测试](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp)使用受管表和人工候选值验证决策与发布交互。未验证跨进程自动采集或性能收益。

#### N06b 单次采集与发布

[collect_managed_ndv](../../modules/query/integration/src/metadata_maintenance.cpp) 接受专用的整表读取、算法版本、预算和同步执行回调。关闭时不调用元数据服务。得到 `Collect` 后由字段 ID 找到逻辑列序号，复用[固定读取转换](../../modules/query/integration/src/read/fixed_sources.cpp)保留快照、存储 Schema 和文件列表。执行方须对该输入无过滤执行 [build_native_ndv_aggregate](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)，只返回已选最终结果的唯一一行。采集器复核总行数、非空数、估计界限和取消，再调用[统计发布 RPC](metadata-service.md#managed-ndv)。成功返回 `Collect` 表示提交已确认。失败沿调用栈传出，后台调用见 N06c。

沿用 Spark v4.0.1 AnalyzeColumnCommand 先计算再更新目录的顺序，以及 N04 DuckDB 2.0.0 合并和 N05 iceberg-cpp 表头保护。只发布近似数，不推进表头。常驻服务由 master_ndv_executor 下发。回调负责无残余过滤、选中尝试和实际运行版本的一致性，行数校验无法识别等行数的输入替换。

本地 Release [双 Worker 用例](../../modules/query/integration/tests/native_distributed_ndv_test.cpp) `20261221T164047Z-61e5b4d0` 共 8 例通过。独立 C++23 元数据进程与两个进程内 Worker 读取两个受管 Parquet 文件，优先取第二列，16 行、12 个非空值，三个聚合结果与直接 DuckDB 一致。检查两名 Worker 的选中输出、执行异常、部分返回、执行后取消、发布后免扫描和跨读取复用。[元数据测试](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp) `20261221T163050Z-c4b1328d` 覆盖过滤、计数不符及过期发布。未验证远端集群、后台任务、提交中断或性能收益。

#### N06c 后台维护

[NdvMaintenance](../../modules/query/integration/src/ndv_maintenance.cpp) 的 [内部接口](../../modules/query/integration/include/lemo/cli/ndv_maintenance.hpp) 接受已授权的受管表映射、绑定后的 NativeQuery 和当前固定来源。观察端只提取列需求和表版本，不持有前台读取、查询对象或文件列表。无对应映射、无固定快照、非常规来源和非 BIGINT 列跳过。按块内输入编号定位直接基表，以字段 ID、名称和类型核对固定 Schema。直接分组列及合取条件中跨输入的等值列优先，投影、过滤、聚合参数、窗口和排序等直接引用次之。复用[表达式遍历](../../modules/query/plan/src/native_values.cpp)，覆盖量化子查询和生成器参数。相关引用按词法父块深度定位，不跨派生列追溯血缘。

- 一个实例绑定一个算法版本。目录、表 ID、metadata 路径、字段 ID 相同时合并需求，包含正在执行和等待重试的项。重复请求可提升优先级，不能重置退避。容量包含在途项，满时丢弃新需求。观察端不做 RPC、等待执行或等待队列腾空。
- 单线程按优先级和就绪顺序取任务。资源回调拒绝时推迟整队检查，不申请读取。每次尝试重新申请独立整表读取，核对表头、修订和快照，旧需求丢弃。单次超过窗口总量时沿 N06a 跳过，累计超限时释放读取并延后至新窗口。[固定时间窗口](../../modules/query/integration/src/ndv_scan_budget.hpp)按行数和文件出现次数计费，在决策 RPC 完成、即将进入执行回调时检查窗口并扣除，失败不返还。窗口与退避由调用方显式设置，范围为 1 毫秒至 24 小时。
- 执行异常后依次等待一个、两个退避间隔，第三次失败后移除该项。之后的新需求可以重新触发。停止时请求协作取消并等待线程退出。执行回调须接入协调器生命周期，参与 Worker 关闭得到确认后，原 MetadataReadManager 才能完成读取。队列与预算不持久化，重建实例从新观察开始，N05 缓存和既有读日志各自负责恢复。
- 对照 Doris 3.0.3-rc01 [AnalysisManager](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/statistics/AnalysisManager.java) 的有界列队列、N01 的 StatisticsJobAppender 与 StatisticsAutoCollector，以及[列合并和容量测试](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/test/java/org/apache/doris/statistics/StatisticsJobAppenderTest.java)。Spark v4.0.1 [AsyncEventQueue](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/AsyncEventQueue.scala) 和 [SparkListenerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/SparkListenerSuite.scala)提供有界投递、丢弃计数和停止行为依据。本地停机放弃未执行的可选需求，只排空在途读取。重试次数和双预算是本地策略，未运行上游测试。

**验证边界。** 本地 Release `20261221T170056Z-2a8bb306` 覆盖原读取管理、结束重试、维护合同与双 Worker。复审修订后 `20261221T170939Z-a8d4ac64` 的 6 个查询合同用例通过，[12 个 NDV 用例](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)覆盖同名外层引用、量化条件、生成器、跨窗口扣费、绑定 Join 和分组列、资源不足、重复及满队列、失败计费与延后、连续失败、两名 Worker 的关闭证明、取消、实例重建后复用以及仅变更 Schema 的提交冲突。资源不足由回调注入。取消在执行回调内协作完成，两名 Worker 的关闭证明覆盖成功路径。未做多机验证或前台性能测量。

#### N06d 常驻 Master 和观测

[启动入口](../../modules/application/src/cluster.cpp)只在显式启用时安装观察回调。前台固定来源完成权限检查后提取受管表需求，只保留字段与版本标识。普通读的本地结果或远端结果发布成功后，在注册表锁外按启动时的角色白名单复核并投递。写入、分析、失败和内部维护读不投递。观察异常不影响前台返回。关闭时没有后台读取、扫描或发布入口。

[内部读任务](../../modules/query/runtime/master/src/query/query_service.cpp)共享查询注册、维护额度、低优先级调度和取消，复用 [N04 静态聚合](../../modules/query/integration/src/native_read_planning.cpp)，禁止结果配方复用与缓存替换。单行结果仅在进程内消费，不向客户端发布。独立读取由采集方持有至目录发布完成。停机先断开投递，取消并等待后台任务退出，再停止读取管理器。沿用现有维护槽位算法，不新增 PG 语法或阶段类型。文件统计的内部 RPC 见 [N08](#ndv-files)。

每次尝试记录 `ndv_decision`。消息区分 `no_maintenance_slot`、`window_exhausted`、`stale`、`cached`、`published`、失败和各项服务端决策。按表 ID 和字段 ID 定位。`age_ms` 是投递到本次尝试开始的时间，包含之前的重试。`attempt_ms` 包含读取、执行及发布。`charged_rows` 和 `charged_files` 表示进入执行时预扣的完整输入，失败也计费。`pending`、`dropped`、`merged` 和 `prior_failures` 是尝试前的队列和重试状态。

本地 Release `20261222T023856Z-97d481cc` 的 14 个 NDV 用例包含规划期间取消，检查回调退出后由维护方继续持有读取。诊断能观察内部任务，客户端等待、查询状态、读取结果、取消和释放均拒绝内部 ID。[常驻进程用例](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)启动独立 Master 和 Metadata，注册两个本机 Worker。比较默认关闭、开启但零额度、开启且有额度和再次读取。四次前台输出均与 DuckDB 的 16 行结果一致，只有有额度的首次采集发布，后续命中缓存。Master 退出后检查关闭模式的完整日志。测试只读核对 SQLite 中唯一记录的字段 ID、16 行、4 个 NULL 及 DuckDB 直接估计值。直接调度夹具只在各 Map 的首次成功预留时交替使用两个 Worker。Worker 拒绝接纳后，同一 Attempt 可重新选址。重试和常驻 Master 的放置保持原样。单次前台耗时仅供排查，未评估稳定开销、HDFS 归档、多机负载或收益。规划观测见下节。

<a id="cbo-join-key-counts"></a>
### 受管表 Join 键的成本估计

[Master 的 CBO 开关](../guides/deployment/cluster.md#cbo-controls)默认开启。即使关闭规划观测和成本重排，Master 仍可向 Metadata 查询已有的[整表缓存](metadata-service.md#managed-ndv)。仅对已授权、由 Metadata 枚举文件的受管前台读取生效。直接 BIGINT 列间的普通等号连接可使用已缓存的非空 NDV 估计和 NULL 行数。表达式键、NULL 安全等号、单独的分组键和其他类型不产生这类需求。CBO 不触发采集，采集关闭或刚导入的表可能没有缓存。

仅为 CBO 查询时，若同一版本的所有读取都在获取时提示[整表 NDV 缓存为空](metadata-service.md#managed-ndv)，Master 跳过该批 `LookupNdv`。这次规划可能看不到获取后才发布的统计，新读取会重新检查。任一别名提示未知或开启观测时仍按原流程查询。Master 不跨查询缓存未命中结果。

[批量读取](../../modules/query/integration/src/ndv_maintenance.cpp)与 N07 共用活动读取和预算，同一版本的列合并请求，优先保留连接键。只有观测开启时才输出观测日志或请求分组文件样本。未命中、输入范围不明、服务错误和超时保留原估算，查询取消继续传播。[查询准备](../../modules/query/integration/src/query_preparation.cpp)向本次规划传递缓存命中值，不为带缓存 NDV 估计的查询复用或保存旧计划模板。

[固定扫描](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)优先采用已有表统计。只有缺少表统计、清单行数可用且表 ID、修订、元数据路径、快照、文件顺序及重数一致时，才按字段 ID、类型、覆盖范围、算法和引擎版本复核计数。NDV 必须为正且不超过非空行数。全 NULL 列不提供这组估计，避免两个零 NDV 进入比值计算。运行时裁剪后不继承整表估计。近似值只进入 Catalyst 的规划统计，不写回 `TableStatistics`，不决定扫描范围、结果或任务输出上界。

Spark 4.0.1 的 [ValueInterval](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/ValueInterval.scala#L47-L67) 把缺少端点的数值区间当作空区间。Lemo 的整表计数不采集端点。[估算时](../../modules/query/catalyst/src/plans/logical/stats_estimation/value_interval.cpp)若 BIGINT 列有正 NDV 和 NULL 计数，两个端点均未知，则等值连接按两侧行数乘积除以较大 NDV 向上取整，连接键不推断端点。等值和 IN 过滤按候选非空值去重后的数量与 NDV 之比估计，最多为 1。全 NULL、单端点缺失和已知区间不相交仍按原规则处理。

依据 Spark 4.0.1 的 [CommandUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/command/CommandUtils.scala#L360-L365)、[V2 列统计映射](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Relation.scala#L235-L272)、[JoinEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/JoinEstimation.scala#L214-L227) 和 [FilterEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/FilterEstimation.scala#L291-L394)，核对了 StatisticsCollectionSuite、JoinEstimationSuite 和 FilterEstimationSuite。沿用本项目的 DuckDB 估计及版本检查，不引入 Spark 的 HLL++ 状态。未运行上游测试。

<a id="ndv-observation"></a>
### N07 规划观测

`--master-ndv-observation-enabled` 默认关闭，独立于 N06。观测与 CBO 均关闭时不保留观测读取、不调用统计查询 RPC。开启后，[查询准备](../../modules/query/integration/src/query_preparation.cpp)只在已授权的前台读固定来源后、选择计划之前，借用本次 Metadata 枚举的文件与活动事务。排除写入、仅分析、内部任务、外部表和 Master 自行枚举的清单。无合格字段时不发请求。观察结束后释放临时读取描述，不改变 pin 的所有权。

参考 Spark 4.0.1 [CatalogStatistics.toPlanStats](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/catalog/interface.scala#L766) 的按需列映射与缺失回退，以及 [StatisticsCollectionSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/StatisticsCollectionSuite.scala#L732) 的分区裁剪和写入后失效用例。Lemo 沿用字段 ID 和固定版本，只有整表输入证据适用。单独开启观测不影响计划选择。[CBO 读取](#cbo-join-key-counts)独立于该开关。未运行上游测试。

[观测器](../../modules/query/integration/src/ndv_maintenance.cpp)沿用 N06 的直接 BIGINT 列需求和优先级。每次查询最多选择 64 列，同一版本一次[批量查询](metadata-service.md#managed-ndv)。不同别名文件范围冲突时跳过。所有批次共用 100 ms 的 RPC 预算，发送前按剩余时间设置超时。它不限制本地编码和日志开销。失败或超时沿原计划继续，前台取消仍生效。

- `ndv_lookup` 每次有合格需求时记录总列数 `eligible`、选取数 `selected`、查询尝试数 `requests`、命中数 `hits` 与 `lookup_ns`。覆盖率用命中数除以合格列数。计时从提取需求开始，含 RPC 和逐列日志提交，不含固定读取本身和异步日志写盘。
- `ndv_observation` 按请求、表 ID、修订、字段 ID 和引擎版本定位。只有 `hit` 记录 `rows`、`non_null` 和 `approx_ndv`。区分 `missing`、`invalid_input`、`unknown_input`、`budget` 和 `lookup_failed`，缺失不能按零计算。`budget` 表示发起前剩余不足 1 ms。查询失败时的 `budget_exhausted` 记录捕获异常时是否已达到 100 ms 总期限（1 或 0）。传输层可能合并超时与连接失败，不能从该标记判定网络错误的具体原因。
- 沿用 [E04](adaptive-decisions.md) 的估计和独立实测分离原则。这里比较同一完整输入的精确非空去重数，不用各 Map 的局部分组行数代替。

本地 Release `20261222T025853Z-0f1170c1` 覆盖客户端、协议、元数据运行时、参数和[双 Worker 对照](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)。`20261222T030554Z-d86940ce` 补充超时、异常响应与双开关验证后 15 例通过。独立 Master 和 Metadata、同一张 16 行表、2 个文件、4 个 NULL，七组配置共八次查询，实际计划描述逐字一致，结果袋均与 DuckDB 一致。最后一轮冷缓存 0/1 命中，观测耗时 841167 ns，热缓存 1/1 命中，耗时 981375 ns。同时开启后台采集与前台观测时 1/1 命中，耗时 832667 ns，后台复用已有记录。热缓存估计值和独立 `count(distinct k)` 均为 9。显式关闭后不发观测事件。另用延迟服务验证超时取消，观测路径用时约 105 ms，含 RPC 以外的本地开销。

<a id="ndv-distributions"></a>
#### N07 第二阶段，六列精度与批量读取

本地 Release `20261222T031524Z-bface1c7`，[DistributionAccuracyAndBatchedLookupCost](../../modules/query/integration/tests/native_distributed_ndv_test.cpp) 使用两个各 4096 行的 Parquet 文件，行号 i 从 0 到 8191。独立 Master 和 Metadata 进程、两个本机 Worker，查询分区数 2，文件整理关闭，测试维护额度 100%。每列的非空数和精确 NDV 同时由造数规则与 DuckDB 直接查询核对。缓存估计和规划观测值均与完整文件上的 `approx_count_distinct` 一致。相对误差为（估计值 − 精确值）除以精确值，精确值为零时只核对绝对误差。

| 分布 | 造数规则 | 非空行 | 精确 NDV | 估计 NDV | 相对误差 |
|---|---|---:|---:|---:|---:|
| 低基数 | i 对 4 取模 | 8192 | 4 | 4 | 0% |
| 高基数稀疏键 | i 对 4096 取模后乘 1000003，两文件的键集合相同 | 8192 | 4096 | 4290 | +4.74% |
| 倾斜 | 前 7800 行为零，其余取行号 | 8192 | 393 | 401 | +2.04% |
| 大量 NULL | 每 32 行取一个值，按 64 个键循环 | 256 | 64 | 64 | 0% |
| 常数 | 全部为 42 | 8192 | 1 | 1 | 0% |
| 全 NULL | 没有非空值 | 0 | 0 | 0 | 绝对误差 0 |

按相同投影分别与双开关关闭时的计划描述和完整结果袋对照。共 16 次前台查询，均一致。仅开观测时冷缓存单列命中 0/1、六列 0/6，关闭服务后仍无缓存。双开关开启时先查低基数列，命中 0/1，等待该列发布再查六列，命中 1/6。等待全部发布后交替执行五轮单列和六列读取。14 次开启观测的查询每次均只发起一个批量请求，逐请求核对字段及命中值。

| 热缓存投影 | 命中列次 | `lookup_ns` 中位数 | 最小值至最大值 |
|---|---:|---:|---:|
| 低基数单列 | 5/5 | 606417 | 582833–658583 |
| 全部六列 | 30/30 | 726250 | 640000–757167 |

原始观测与制品摘要在同一报告目录的 `distributions.log` 和 `ndv.sha256`。首次运行 `20261222T031216Z-6a38a08f` 的分布对照通过，原 AllNull 夹具在 Worker 拒绝接纳后仍绑定原节点而等待超时。修订夹具后以真实注册表核对同一 Attempt 释放后可改选另一节点，17 例全部通过。未调整生产调度或超时。

<a id="ndv-map-placement"></a>
**双 Worker 参与验证。** [NDV 夹具](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)按选中的 Map 统计参与节点。首次预留不能保证实际执行，忙时[调度器](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)可在同一 Attempt 内改选另一台 Worker。双节点场景按任务分配首轮目标，仅在排在最前的待预留 Map 曾被拒绝时，才将候选限制为该 Map 的原目标，保留实际容量约束。这让稍后就绪的队首任务也能取得自己的目标节点。独立检查用未过滤的注册表验证同一 Attempt 可以更换节点，并模拟乱序就绪和两台同时释放预留。保留结果对照与丢失重算，生产调度、超时和资源额度不变。本地 Release `20261222T061612Z-7ea2c0a1` 的 22 项通过。

**决策边界。** 五轮数据只描述这台机器上的热缓存观测成本，未测多表并发、冷启动分位数或计划收益。六列均为单列 NDV，不能推导联合 NDV。

<a id="ndv-single-group"></a>
#### N07 第三阶段，单键 GROUP BY 分组数观测

在原观测开关下复用同一次批量读取。仅处理单表整表扫描、单查询块、直接 BIGINT 列分组且固定来源无表统计的情形。WHERE、采样、Join、表达式键、多键、分组集、SELECT DISTINCT、窗口、子查询、HAVING 和切片均排除。聚合函数自身的 FILTER 和 DISTINCT 不改变分组键集合，聚合参数中引用的其他列只做原有列观测。

- **现有估计**。受管来源有输入行数，缺少分组列的去重数和 NULL 计数。[Catalyst 回退](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)只估算字节数。观测器在编译前根据输入事实记录 `group_baseline=missing_column_stats`，没有可比较的旧分组数，也不将输入行数当作分组数。
- **候选估计**。参考 Spark 4.0.1 [AggregateEstimation.estimate](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/AggregateEstimation.scala#L31) 和 [AggregateEstimationSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/statsEstimation/AggregateEstimationSuite.scala) 的单列规则。仅命中时在分组键的 `ndv_observation` 中记录 `null_group = (non_null < rows ? 1 : 0)` 和 `estimated_groups = min(rows, approx_ndv + null_group)`。缺失、失效或读取失败只记原因。未运行上游测试。Lemo 使用近似值，仅写日志，不回填 Catalyst 或改变 D01、Join、Shuffle 和 AQE。
- **实测分组数**。本地 Release `20261222T032704Z-ebad4bce` 复用[六列夹具](#ndv-distributions)。以分布定义核对双 Worker 最终输出行数，并与 DuckDB 对相同文件执行 GROUP BY 的结果双向做 EXCEPT ALL。原始记录见报告目录 `ndv-groups.log`，制品校验值见 `ndv.sha256`。

| 分组键 | NULL 组 | 估计组数 | 实测组数 | 相对误差 |
|---|---:|---:|---:|---:|
| 低基数 | 0 | 4 | 4 | 0% |
| 稀疏 | 0 | 4290 | 4096 | +4.74% |
| 倾斜 | 0 | 401 | 393 | +2.04% |
| 大量 NULL | 1 | 65 | 65 | 0% |
| 常数 | 0 | 1 | 1 | 0% |
| 全 NULL | 1 | 1 | 1 | 0% |

同一表版本下，关闭、冷缓存和热缓存三组的六条分组查询及一条过滤对照，执行计划描述逐条一致。关闭无事件，冷缓存无估计，过滤对照热缓存仍无分组估计。新增可空列后旧读取失效，新版本低基数分组查询未命中，仍正确返回四组。不同表版本之间未比较计划。以上结果仅支持观测，未测计划收益。[任务级对照](#partial-task-estimate)沿用固定扫描统计，仍保留 [D06](adaptive-decisions.md#aggregate-stages) 的开关行为。全局分组数无法单独预测局部聚合收益。

<a id="ndv-files"></a>
### N08 文件级 NDV 采集与复用

沿用 [N07 单键分组](#ndv-single-group)的受管 BIGINT 直接列范围。文件统计按[受管目录合同](metadata-service.md#managed-ndv)独立于整表统计。每个表版本最多支持 64 个文件，超出后只走原整表路径。没有新开关。

- 后台由 `--master-auto-ndv-enabled` 控制。只有成功查询的合格分组键触发。整表尝试完成或跳过后，同一队列项转入文件阶段。每次重新获取独立读取，探测完整清单，选择一个非空、缺失且单文件行数符合窗口预算的文件。按实际文件行数和一个文件扣费，失败保留扣费。继续沿用容量检查、取消和重试。成功后排到队尾重新探测，状态完整、计数损坏占键和超出单文件预算的文件跳过。仅缺合并状态时按 N10 补采。整表与逐文件分别计算，首次可能重复扫描，未证明性能收益。
- 前台由 `--master-ndv-observation-enabled` 控制。原批量读取共用 100 ms 预算，逐文件记录 `ndv_file_observation`。用请求、表 ID、修订、字段和 `file_index` 定位，记录 `rows`、原因和版本。仅命中时有 `non_null`、`approx_ndv`、`estimated_groups`。文件内有 NULL 加一组。整表命中计数不包含文件。后台 `ndv_decision.scope` 区分 `table` 与 `file`。
- 对照 Iceberg C++ `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `table_scan.cc`、`table_scan_test.cc`，按完整数据文件的 `record_count` 核验，不分摊到切片。复用 DuckDB 2.0.0 [近似聚合与状态测试](#ndv)的完整输入算法。按 Spark 4.0.1 [CommandUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/command/CommandUtils.scala#L360) 在 Master 的 DuckDB 结果读取处对整表和文件的新估计统一取非空行数与近似值的较小者，RPC 和 SQLite 仍拒绝越界输入。未运行上游测试。

**本地验收。** Release `20261222T035405Z-32c87400` 初验存储和服务。首次双 Worker `20261222T035621Z-ac53df85` 在稀疏列等待超时。每个文件包含相同的 4,096 个不同键，原始估计超过文件行数。补充采集端限幅和拒绝非法发布的断言后，`20261222T040042Z-bc9983b8` 的客户端、Metadata 运行时及 17 个分布式 NDV 用例通过。该轮删表测试跨连接访问临时表失败，改为同一连接后 `20261222T040352Z-915ddfad` 存储单测通过，覆盖重启、冲突、回滚、更新与删除。

单文件表的整表扫描也会遇到同样的高估。独立评审后将限幅移到共用的结果读取处，避免整表重试耗尽时阻断文件采集。`20261222T040511Z-05da1725` 的 18 个分布式用例全部通过，包含整表和文件同时高估时均得到 4,096 的回归。

[分布对照](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)复用 N07 六列、两个文件。每个文件分别用 DuckDB 直接计算非空数与限幅后的近似值。热缓存 12/12 命中，按文件顺序的分组估计分别为低基数 4/4、稀疏 4096/4096、倾斜 1/401、大量 NULL 65/65、常数 1/1、全 NULL 1/1。整表结果与计划描述对照通过。原始记录见分布式测试报告目录的 `ndv-files.log`。单独的 8 行、1 文件窗口对照中，16 行整表超限，两个文件跨窗口分别发布，重复投递没有重新扫描。旧版本、部分输入、错误文件下标和行数不符不能发布。

<a id="ndv-task"></a>
### N09 单文件任务的分组估计

仅在 N08 前台观测和查询 trace 同时开启时，将已命中的逐文件值用于 [D06](#partial-task-estimate) 的规划日志。[查询准备](../../modules/query/integration/src/query_preparation.cpp)在复用键检查之后将观测值附到当前固定来源，独立于列统计，不写入查询协议或结果复用键。不新增读取、扫描或开关。

[任务估算](../../modules/query/spark_task/src/partial_group_rows.hpp)要求一个扫描分区仅含一个未切片的完整文件，按完整路径或对象 URI 关联，不依赖任务顺序。沿用 N08 的受管 BIGINT 单键范围，核对表 ID、不可变 metadata 路径、文件、字段 ID、类型、算法及 DuckDB 版本。已有点值优先。行数或可信 NULL 数冲突时保留原估计。缺失、失效、切片和多文件输入继续走原有逻辑。

按 [Spark 4.0.1 单键规则](#ndv-single-group)，有 NULL 补一组。完整文件按 Iceberg C++ [N08 所列版本](#ndv-files) 的记录数取得行数上界，保留原有更紧的值域上界。近似结果只作为点值，`partial_task_estimate.reason=file-ndv`，记录 `estimated_rows` 及可用时的 `state_plain_bytes_at_point`，不产生 `exact_rows`。不按字节比例推断切片 NDV。多文件有重叠时不能相加估算并集。

**本地验证。** Release `20261222T041432Z-9894d839` 覆盖精确值优先、身份冲突、切片和多文件回退。`20261222T041826Z-5e82a17b` 完成首次双 Worker 对照。改为只读回调后，`20261222T042120Z-00c583bc` 的 18 项 NDV 和 6 项查询准备测试通过。实际计划描述和查询结果袋按开关对照，冷缓存、关闭观测和版本变化后没有沿用旧文件估计。原始明细见该报告目录 `ndv-tasks.log`。

[分布夹具](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)扩至七列，关闭小文件合并，每文件 4,096 行。按请求 trace 关联 COUNT 聚合的两个任务，逐文件执行 DuckDB GROUP BY 独立核对。按任务 0、1 的顺序列出结果。最后一列按每组 8 字节换算，仅代表未编码的 COUNT 状态列。

| 分布 | 实际组数 | 估计组数 | 估计状态字节 |
|---|---:|---:|---:|
| 低基数 | 4 / 4 | 4 / 4 | 32 / 32 |
| 全部不同的稀疏键 | 4096 / 4096 | 4096 / 4096 | 32768 / 32768 |
| 倾斜 | 1 / 393 | 1 / 401 | 8 / 3208 |
| 大量 NULL | 65 / 65 | 65 / 65 | 520 / 520 |
| 常数 | 1 / 1 | 1 / 1 | 8 / 8 |
| 全 NULL | 1 / 1 | 1 / 1 | 8 / 8 |
| 重复稀疏键 | 257 / 257 | 251 / 251 | 2008 / 2008 |

重复稀疏键取 `(i % 257) * 1000003`。点估计相对误差 −2.33%，行数上界仍为 4,096。上界不参与点估计误差比较。两文件共享全部 257 个键，两个任务各输出 257 组，最终只有 257 组。装箱后的并集估计见 N10。

<a id="ndv-packed"></a>
### N10 装箱任务的分组估计

**扫描与观测分开控制。** Iceberg C++ 版本与 [N08](#ndv-files) 相同，按 `table_scan.cc` 和 `table_scan_test.cc` 的完整文件范围，从清单取 `file_size_in_bytes`。受管读取通过 [MetadataRead](metadata-service.md#managed-ndv) 传递有序文件大小。[固定来源](../../modules/query/integration/src/read/fixed_sources.cpp)只登记存储字节，不推导行数。沿用 [小文件合并](configuration.md) 的目标、打开成本和查询分区数。默认开启时，原来缺大小的受管扫描可能减少任务。关闭合并后即使有 NDV 也不装箱。

**采集。** 对照 DuckDB 2.0.0 的 `extension/core_functions/aggregate/distributive/approx_count.cpp`、`src/include/duckdb/common/types/hyperloglog.hpp` 和 `test/sql/aggregate/aggregate_state_export/approx_count_distinct_export_state.test`。原生 `approx_count_distinct` 忽略 NULL，导出精度 10、1,024 个寄存器，全 NULL 时为全零。[维护专用投影](../../modules/query/spark_task/src/aggregate.cpp)按原生导出结构读取精度和寄存器列表。最终结果通道不支持 UTINYINT[]，仅在维护结果写入和读取时由 DuckDB 在 VARCHAR 与 STRUCT 间转换（对照 `src/function/cast/list_casts.cpp` 和 `string_to_list_roundtrip.test`）。沿用原有分布式聚合、选中输出和 Parquet 结果通道。[Master](../../modules/query/integration/src/ndv_maintenance.cpp)校验长度及 0–55 的寄存器值，用原生 `HyperLogLogP<10>::Count` 取估计并按非空数限幅。整表仅保存数值。文件状态是同一版本内的派生缓存，无跨版本合并、Puffin 或新执行阶段。

**任务边界。** 沿用 N09 的查询、trace 和身份要求。[任务估算](../../modules/query/spark_task/src/partial_group_rows.hpp)仅对至少两个互不重复的完整文件调用 DuckDB 原生 `Merge`。每个文件都须通过计数、版本与状态校验。合并后统一按非空行数限幅，任一文件有 NULL 时只补一组，再受既有上界约束。日志原因 `packed-file-ndv` 只给点估计。切片、缺失、损坏、过期或溢出时走原估算。近似值不改变扫描、PG、AQE 或聚合阶段选择。未运行上游测试或跨机性能对照。

**本地验收。** Release `20261222T045103Z-de280c9a` 的 9 个入口共 113 项通过，包含 19 项分布式 NDV 测试。制品摘要和任务记录见报告目录 `ndv.sha256`、`ndv-packed.log`。前两次查询验证暴露最终结果类型限制和聚合状态需显式转为 STRUCT 的要求。采集通过后，补齐夹具的请求 trace 和实际阶段输出断言。单测覆盖重叠与分离的寄存器、全 NULL、截断、非法寄存器、计数不一致、切片和旧版本回退。SQLite 对照覆盖旧标量、补写、摘要损坏、重开与冲突。

[双 Worker 对照](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)用四个各 1,024 行的受管文件，每个文件含相同的 257 个非空键及 NULL。首次关闭装箱和观测，开启后台采集，随后关闭采集，仅复用缓存。四次结果均与 DuckDB 双向 EXCEPT ALL 一致。

| 小文件合并 | NDV 观测 | 实际扫描任务 | 局部输出总行数 | 每任务估计组数 |
|---|---|---:|---:|---:|
| 关 | 关 | 4 | 1,032 | 无 |
| 开 | 关 | 2 | 516 | 无 |
| 开 | 开 | 2 | 516 | 252 |
| 关 | 开 | 4 | 1,032 | 252 |

装箱时每个任务实际 258 组，点估计与 DuckDB 对相同键域的直接估计一致，误差 −2.33%。每任务行数上界 2,048，COUNT 状态列点估计 2,016 字节。只切换观测时计划描述不变。这组输入键域完全重叠，不能据此推断其他分布的误差或性能收益。

<a id="ndv-slice"></a>
### N11 按行组切片估计任务分组数

**来源。** 对照 DuckDB 2.0.0 的 `primitive_column_writer.cpp`，字典编码列块写入字典大小作为 distinct_count。[Parquet 元数据函数](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_metadata.cpp) 按行组和列返回可选统计，源码测试见 `test/sql/copy/parquet/parquet_metadata.test` 和 `parquet_column_statistics_option.test`。本项目复用[现有页脚读取](../../modules/storage/formats/src/parquet.cpp)，不重新扫描数据，也不使用整文件 HLL 估算切片。只保留有符号整数直接列的有效非空去重数、NULL 数和可用的精确端点。全 NULL、仅一行非空和精确常量域可直接推导。沿用 10,000 个列块预算，按文件校验列序号、类型映射、行组编号和范围。预算不足或列块不完整时不发布部分覆盖。

**执行边界。** 固定 Parquet 来源及[本地 Iceberg 清单规划](../../modules/query/table_access/src/scan.cpp)可提供行组统计。N11 验证时受管表两条路径都只读清单。后续受管文件支持见 [N12](#ndv-managed-slice)。切分沿用 `--query-source-row-group-splitting-enabled` 和原字节目标，观测沿用 D06 的查询 trace。无需开启后台 NDV 或文件缓存观测，不改持久化、任务分配和 PG 协议。

**合并与回退。** [任务估算](../../modules/query/spark_task/src/partial_group_rows.hpp)按路径、字段 ID、类型及连续的半开行范围匹配。只接受完整行组。多个非空行组须能按精确端点证明键域互斥，重复常量只计一次。沿用 [Spark 单键分组规则](#ndv-single-group)，任一行组含 NULL 时统一补一组。部分切片、跨组重叠无法判定、字段不符、缺失或与原上界冲突时保留原估算。日志 `partial_task_estimate.reason=row-group-ndv` 只补点估计和可用的状态列字节，不改变硬上界或自动选型。

**本地验收。** Release `20261222T051221Z-a8f14722` 四个入口共 74 项通过。[存储单测](../../modules/storage/formats/tests/parquet_contract_test.cpp)验证字典统计、对象路径映射、无去重数及预算回退。[任务单测](../../modules/query/spark_task/tests/partial_group_rows_test.cpp)验证部分行组、跨组键域、重复常量、NULL 和字段冲突。[双 Worker 对照](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)使用同一个 8,192 行文件，四个行组各 2,048 行。按 file_row_number 在 DuckDB 分别执行 GROUP BY 核对，四种路径均按双向 EXCEPT ALL 得到相同的 19 组。原始观测和制品摘要见报告目录 `ndv-slices.log`、`ndv.sha256`。

| 读取方式 | 扫描任务数 | 每任务估计组数 | 依据 |
|---|---:|---|---|
| 本地 Catalog，切分开，目标 1 字节 | 4 | 4、17、1、1 | 与四段独立分组一致，扫描阶段实测输出 23 行 |
| 本地 Catalog，切分关 | 1 | 未知 | 仅值域上界 1,001 |
| 受管 Metadata 枚举 | 1 | 未知 | 缺少逐文件行组证据 |
| 受管 Master 固定快照 | 1 | 未知 | 仅行数上界 8,192 |

第四个行组全为 NULL。跨任务有重复键，23 是局部输出总数，不能用作整表组数。该轮仅验证本地观测与结果，未运行上游测试，未量化收益。

<a id="ndv-managed-slice"></a>
### N12 受管 Iceberg 文件的行组统计

[受管文件切分](scan-planning.md#managed-row-groups)定义入口、预算和回退。沿用 N11 的统计语义和 D06 的观测范围。分片由既有开关和字节目标控制，与 NDV 后台采集及缓存观测无关。没有新增 RPC、持久化或执行阶段。

对照 N08 固定的 iceberg-cpp `table_scan.cc` 中 FileScanTask 的文件大小、范围和估计行数，以及 `test/table_scan_test.cc` 的 PlanFilesWithDataManifests。保留清单的文件选择，切片使用物理页脚的连续行范围。DuckDB 2.0.0 对照 `extension/parquet/parquet_metadata.cpp`、`parquet_reader.cpp`、`test/parquet/test_parquet_schema.test`、`parquet_virtual_file_row_number.test` 和 `parquet_row_group_row_count.test`，复用原生元数据函数、行号及字段校验。Master 只采集页脚，业务数据和执行期校验仍由 Worker 读取。未运行上游测试。

**远端对象。** HDFS 和 S3 使用相同的预算及字段校验。沿用 DuckDB v2.0.0 的 Parquet 文件尾读取和行组元数据函数，参考其 `test/sql/copy/parquet/parquet_metadata.test` 与 `parquet_column_metadata_corruption.test`。页脚是可选证据。读取失败或大小不符时，原文件仍由 Worker 扫描，取消不降级。[分布式用例](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)在 WebHDFS 夹具上比较已注册表与两条受管读取路径，检查切分、独立分组结果和失败回退。

**历史本地验收。** Release `20261222T052517Z-43c1517b` 的 5 个入口共 81 项通过。原始观测和制品摘要见该报告目录 `ndv-slices.log`、`ndv.sha256`。[固定来源测试](../../modules/query/native_planning/tests/fixed_source_test.cpp)覆盖字段 ID、文件大小、行数冲突、远端跳过、缺失文件、64 个文件预算及取消。[双 Worker 对照](../../modules/query/integration/tests/native_distributed_ndv_test.cpp)复用 N11 数据和独立分组核验，七种模式均与 DuckDB 双向 EXCEPT ALL 一致，最终 19 组。

| 受管读取 | 切分与目标 | 额外页脚尝试 | 实际任务数 | 每任务估计组数 |
|---|---|---:|---:|---|
| Metadata 枚举、Master 固定快照 | 开，1 字节 | 各 1 | 各 4 | 4、17、1、1 |
| Metadata 枚举、Master 固定快照 | 关，1 字节 | 0 | 各 1 | 无切片估计 |
| Metadata 枚举 | 开，目标等于文件大小 | 0 | 1 | 无切片估计 |

另两组为原 Catalog 开关基线。两条受管切片路径均按行组计入 4 个列块，实测局部输出合计各 23 行。未量化额外规划耗时和并发影响，尚未启用 D06 自动选型。

## 固定来源到 DuckDB 的列范围交接

native_planning 在来源绑定时，按字段 ID、完整类型及物理列布局，将固定来源的可靠非 NULL 范围注册到当前编译连接的 TableFunction `statistics` 回调。仅接纳范围完整、`range_exact` 有效、证据可用且来源为 ParquetFooter/FullScan/Derived 的整袋统计；Unknown/Provided、部分或非法范围及未支持类型保持未知。当前范围类型沿 `statistics_valid_range`，不将浮点/DECIMAL 转成整数或 DOUBLE。范围不提供 NULL 性、精确计数或新的上界证明。

Parquet 的精确 DECIMAL 范围使用原类型的 scale 和有符号未缩放端点，仅以 `statistics_has_exact_decimal_range` 供固定来源 Join 键物化消费。整袋合并覆盖每份文件的精确范围或有证据的全 NULL 文件，不把该范围转换成已有整数统计，也不将其注册给通用统计传播。

DuckDB 原生优化器负责范围传播、谓词简化和永不匹配 Join 的空结果裁剪；桥接层不改 Join 条件、求值顺序或 AQE。统计属于固定输入的编译证据，不进入 NativeFragmentSource/Task 线协议；同一连接的计划复制保留它，其他连接和 schema-only 注册不取得其他连接的范围，冲突注册拒绝。已有来源快照/Schema 校验继续先于绑定，字段重排按实际物理序号交接，不能将整来源统计附给任意 Task 分片。

实际核对固定 DuckDB v2.0.0 的 `TableFunction::statistics`、`StatisticsPropagator::PropagateStatistics(LogicalGet/LogicalJoin)`、`propagate_comparison.cpp`、`NumericStats::CreateUnknown/SetMin/SetMax`，以及 `statistics_early_join_range.test`、`statistics_join.test` 和 `test_throwing_filter_pushdown.test`。采用原生统计消费和空 Join 裁剪；保留 C++ 固定来源、连接状态和现有执行协议，未修改内核或运行上游套件。列范围也会激活原生整数压缩。已有闭合区域的输入准入仅对 `CMHelper::CreateDefaultStatsAwareCast` 产生、由 `CMUtils::GetExpressionType` 核对内部 bind/deserialize 身份、单个本层字段输入且输入输出均为整数的 CAST 认可其原生范围证明，保留计算原样，不将其误收成普通危险 CAST 的单任务域；用户显式 CAST、算术及其他 CM 变体不获得该资格。另实际核对 `compressed_materialization.cpp` 的统计感知 CAST 构造及 `compressed_materialization_utils.cpp` 的身份标记和禁止用户绑定路径。统计裁剪产生的类型化 EmptyResult 沿现有 EmptyNode 作为闭合区域的完整输入交接，保留 MARK 等子查询的原 probe 分区域，不将空 build 误作缺失输入或改写 Join。缺乏范围证明时，不承诺无匹配 Join 避免比较侧表达式溢出；真正执行的溢出仍由原生内核报告。

## 原生物理计划的统计交接

`PhysicalPlan::estimates()` 按当前计划的 `OutputRef` 保存可选规模信息。Source 从固定 `TableDefinition.statistics` 读取独立已知的 rows 与 stored bytes；`stored_bytes` 始终表示整个固定来源袋，重复文件不在桥接层去重。没有统计不生成零值，来源列裁剪不改变来源行数。

Source 列裁剪和普通 Filter/Project 参照 Spark **v4.0.1** `SizeInBytesOnlyStatsPlanVisitor.visitUnaryNode` 与 `EstimationUtils.getSizePerRow`：以八字节通用行开销和类型宽度比例传递 `bytes` 估计，最小为一；这不是 logical bytes、实际传输或 Hash 内存保证。已有合法 VARCHAR/BLOB `average_width` 优先于类型默认宽度，字符串按 Spark 增加 12 字节对象开销；没有平均长度时 VARCHAR 使用 20、BLOB 使用 100。LIST/MAP 按一个元素/键值对、STRUCT 按字段和估计；DuckDB 固定 ARRAY 按已知元素数，UUID/无符号数/Time/INTERVAL 按本项目类型适配。默认长度不是实测列统计，不写回来源 `ColumnStatistics`。直接字段投影保留平均长度，表达式生成的新 ValueId 不继承输入字段平均长度。

估计的回退顺序为：已有输入 bytes 按模型行宽比例折算；bytes 缺失但来源精确 rows 已知时，用 rows 乘投影后模型行宽（不填充 stored_bytes）；类型仍未覆盖时，纯字段子集/重排可保留未折算输入 bytes，新表达式或重复扩展保持未知；缺输入或算术溢出保持未知。Filter 不估计选择率，清除精确 rows，只保留 row_upper。Project 不改变行数。Semi/Anti Join 参照 Spark `visitJoin`，沿保留侧按输出列折算规模、保留行数上界，不声称所有输入行均匹配；包括 DuckDB 优化后的右侧保留实现。NDV、列分布及其他 Join/聚合/Union 的一般规模尚未传播。

Inner Join 的点估计由固定 DuckDB 2.0.0 已优化 LP 提供，native_planning 仅在两个物理输入有行数事实、行数上界或已交接的点估计，并且对应原生节点的 `has_estimated_cardinality` 有效时交接；不调用 `EstimateCardinality` 的缺省递归估算，不重跑优化器。通用 `PhysicalEstimate.estimated_rows` 和 `cardinality_origin` 保存预计行数及来源，与 `rows`（固定来源已知计数）、`row_upper`（上界）、`stored_bytes`（实际固定来源存储大小）独立。Inner Join 输出不继承输入计数事实、上界或存储大小；对应输出字段沿用已有平均长度估计，再按预计行数乘统一输出行宽生成 `bytes`，最小为一。估计为零不证明空关系，类型不支持和溢出仍保留未知大小。`PhysicalSizeBasis` 区分输入大小折算、已知行数模型和预计行数模型；均不是 Hash 内存或实际传输字节保证。

Project 保持点估计并按输出列重新计算大小；Inner Join 之后的 Filter 清除父节点的点估计，若其原生节点有有效基数则交接新的点估计，否则仅保留保守的输入大小折算。已有 Source Filter 的 size-only 路径不增加手写选择率。统计按实际 `OutputRef` 绑定，只有语义对应的原生输出可交接，不给 Partial/Final 等展开节点套用同一个 LP 行数。初始 Broadcast 规则继续消费可选 `bytes`，不更改阈值、Join 顺序、AQE 或 Worker 协议。

估计随 clone、必要准备保留；替换物理节点会使既有估计失效，必须重新建立。插入的 Exchange/Sort 不自动获得来源估计。统计不参与分布满足证明，不传入 Worker 协议，也不向 DuckDB Binder 声称零行。自动广播选择按可选估计 bytes 逐侧生成候选；默认开启，未知侧不参与。选择规则、阈值、显式优先与未应用物理改写的边界统一见[选择合同](optimizer-framework.md#初始自动广播的选择合同)。

源码对照：Spark v4.0.1 的 [size-only visitor](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/SizeInBytesOnlyStatsPlanVisitor.scala)、[EstimationUtils](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/EstimationUtils.scala) 及 `BasicStatsEstimationSuite` 的统计模型；该对照不表示实现了完整列分布估计器；实际广播转换由选择合同维护。Inner Join 交接另核对 Spark v4.0.1 `JoinEstimation`、`EstimationUtils.getOutputSize` 及 `BasicStatsEstimationSuite` 的统计与基数分离、输出列宽模型；基数计算复用固定 DuckDB 2.0.0 的 `join_order/query_graph_manager.cpp::GenerateJoins`、`relation_manager.cpp` 及 `LogicalOperator` 的已优化标记，不迁移 Spark NDV/直方图公式，不把估计当作结果或分布证明。

<a id="广播判断的字节口径"></a>
<a id="partial-group-rows"></a>
## 单键局部聚合的输出行数

仅在 trace 开启时，`NativeAggregatePhaseBinding::prepare_actual` 校验普通 Partial 后记录 `partial_group_rows`。按分组输入位置回溯直接属性及其别名，再按扫描映射取字段 ID。只支持固定扫描的单个有符号整数键。缓存、过滤、计算键或其他无法回溯的输入不提供数值。此记录不写入 PhysicalEstimate，也不改变 Exchange 或 AQE。

- 每个扫描任务单独计算。已知行数是第一道上界。可信整数端点给出至多 `max - min + 1` 个非空键，再按文件非空行数收紧。NULL 存在或未知时预留一组，总数不超过切片行数。端点跨度用 128 位计算。
- 空输入、单行、已证全 NULL 或可证明的单值及其 NULL 组可给精确值。整文件有可信非空 NDV 和 NULL 数时，用 NDV 加实际存在的 NULL 组作点估计。切片不按比例分摊 NDV，可用的行组级证据见 [N11](#ndv-slice)。任务内多个非空文件的键域可能重叠。缺少 [N10](#ndv-packed) 要求的完整状态时只累加上界。
- 任务间相同键会分别输出。对所有任务累加 `upper_rows`，全部精确才写 `exact_rows`，都有数值但部分为估计才写 `estimated_rows`。有任务仅能给上界时保留上界及原因。缺失输入行数或累加溢出时不报总行数。各项计数都描述局部聚合输出，不能推断最终结果行数。

<a id="partial-shuffle-bytes"></a>
## 单键 Partial 后的 Hash Exchange 写出规模

`partial_shuffle_bytes` 仅在 trace 中记录。规划侧验证 Hash 分区绑定后，检查直接上游是普通单键 Partial，按首列分组键路由且有状态列。重新沿实际输入回溯固定扫描，沿用上节的行数证据，不依赖日志先后顺序。无法回溯或行数未知时保留原因。未覆盖其他 Exchange，不改变规划或运行统计。

- 按已绑定的存储 Schema 统计键和聚合状态的 Parquet PLAIN 值宽。小整数占 4 字节，BIGINT 占 8 字节，HUGEINT 的 UUID 载体占 16 字节。变长、布尔位打包和嵌套状态没有该口径的宽度，整组省略值字节。乘积溢出时不输出对应值。
- `plain_bytes_at_row_cap` 假设行数达到上界且每列值均存在，`plain_bytes_at_point` 仅在行数有精确值或点估计时提供。二者都不含定义层级、页、字典、压缩或文件元数据，不能当作实际写出字节的上界。
- 每个任务每桶最多一个逻辑 Parquet 块，空桶不写文件。`nonempty_blocks_upper` 按任务取桶数和局部行数上界的较小值再累加。同桶碰撞会进一步减少非空块。该值与 AQE 后续合并出的读取任务数无关。
- [本地实验](adaptive-decisions.md#exchange-estimation)用独立的历史样本标定编码和分块成本，系数只在测试脚本中使用。运行时字节仍由有效物化输出提供。

<a id="partial-task-estimate"></a>
### D06 任务级分组数与状态列大小 · 已完成观测

[规划绑定](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)复用同一次分区遍历。以 `trace_parent`、`shuffle_id` 关联 `partial_shuffle_bytes` 和 `partial_task_estimate`。明细按扫描顺序最多留前 16 个分区，用 `scan_partition` 标识，`task_details` 与 `scan_tasks` 可判断覆盖范围。每条按上述规则给出 `reason`、可用的 `upper_rows` 和可选的 `exact_rows` 或 `estimated_rows`。缺失或溢出会使汇总不可用，仍保留范围内各任务的独立证据。没有把整表 N07 估计分摊到各任务。

汇总和任务明细都以 `state_plain_bytes_at_row_cap`、`state_plain_bytes_at_point` 分别记录行数上界、点值乘以所有状态列的固定宽度。乘法独立检查，溢出省略该值并记录 `state_cap_reason` 或 `state_point_reason`。沿用 DuckDB 2.0.0 的 `extension/parquet/parquet_writer.cpp` 类型映射，核对了 `parquet_write_uuid.test` 和 `parquet_test_all_types.test`，未运行上游测试。使用已绑定的载体，假设状态均非空，排除分组键。该值不能代表内存中哈希表大小或编码后文件字节。

本地 Release [PG 双 Worker 对照](../testing/runner.md#初始-shuffle-分区数对照)，每例 65,536 行、4 档桶数、24 次查询。每个任务处理一个文件，依据造数规则独立计算组数，再核对完整查询结果与生产阶段输出总行数。下表字节均为单任务状态列按上述宽度换算的值。

| 场景 | 任务数 | 组数上界 / 实际 | 按上界 / 实际组数换算的字节 | 报告 |
|---|---:|---:|---:|---|
| 单值键，AQE 关 | 4 | 1 / 1 | 24 / 24 | 20261222T033924Z-4aba4d6d |
| 稀疏键，AQE 开 | 4 | 16,384 / 257 | 393,216 / 6,168 | 20261222T033945Z-82ce7f2f |
| 仅 COUNT，AQE 关 | 4 | 257 / 257 | 2,056 / 2,056 | 20261222T033957Z-09066fdf |
| 小文件，AQE 开 | 16 | 257 / 257 | 6,168 / 6,168 | 20261222T034010Z-9342f8f6 |

仅单值键能给出精确点值。其余文件没有 NDV，即使上界碰巧等于实测也只报上界。稀疏键的上界约为真实组数的 63.75 倍。[N09](#ndv-task) 另用受管 BIGINT 文件级 NDV 做单文件任务对照。未启用自动阶段选择。

## PhysicalEstimate 的字节口径

本节说明物理计划 `PhysicalEstimate::bytes` 的 size-only 估计。默认 C++ Spark JoinSelection 使用逻辑计划的 `sizeInBytes`，其固定来源统计交接见[永久 V2 扫描统计](#catalyst-v2-source-statistics)。物理估计有两种来源，优先使用已有字节数：

| 阶段 | bytes 的当前公式/来源 | 能说明什么 |
|---|---|---|
| 来源有 data_bytes | Parquet `file_size_bytes`，或固定来源已有存储大小；按完整 Schema 与扫描输出的模型行宽比例折算 | 以压缩存储为基底的裁列估计，不能解释为解码内存 |
| 来源缺 bytes、但 rows 已知 | `max(1, rows × 输出模型行宽)` | 基于类型和平均长度的行模型，含通用 8 字节行开销；不是 DuckDB 实测布局 |
| Filter/Project | 已有 bytes × 输出模型行宽 / 输入模型行宽；Filter 清除精确 rows，但不乘选择率 | 可能省列，不根据谓词缩减估计行数 |
| Semi/Anti | 沿保留侧按上述公式折算，保留行数上界 | 不把保留侧上界升级为实际输出规模 |
| Inner Join | 原生节点满足上节资格时，按点估计行数乘输出模型行宽 | 其他普通 Join、聚合和 Union 仍缺少通用输出估计交接 |

`stored_bytes` 始终保留完整固定来源袋的存储大小；裁列和 Filter 不把它改成中间输出大小。已有 bytes 优先意味着相同数据只改变统计可用性，就可能改变估计的基底：一百万行、两列 BIGINT 的行模型为 24000000 字节；若该来源实际压缩文件小于默认 10MiB，两种物理估计可能分别落在 10 MiB 两侧。这个例子只说明估计口径差异。

以物理估计为输入的广播比较使用 Join 输入的可选 bytes，不直接读取 rows 或 stored_bytes。Worker 的 `logical exchange read bytes` 包含缓存命中，是消费量而非真实网络流量，亦不能反向当作解码大小。来源对象大小、估计值、实际中间文件大小与逻辑读取量必须分别报告。

受控入口、同一查询 Auto/强制 Shuffle 的隔离条件与保留证据见[选择对照方法](../testing/benchmarking.md#已有分区下的初始-join-选择对照)。不为补统计主动扫描来源，不在对照中改变优化算法。

## 获取边界

默认本地及精确远端 Parquet 发现会读取页脚列统计，不读数据页、不做去重扫描。列统计最多256列，每个来源最多10000个列块元信息条目；预算不足放弃这次部分列事实、记录 budget-exceeded，保留已有行数/字节及已提供统计。重复路径保留袋重数，但同一文件页脚缓存复用。格式层用 `collect_parquet_metadata_statistics` 补采已固定的本地文件统计，传入远端对象时将列统计标记为 `unsupported-source`。远端统计由 `inspect_parquet_objects` 在 FileIO 元数据会话内采集，预算及身份边界见[扫描规划](scan-planning.md#remote-parquet-column-statistics)。

不提供主动扫描数据补齐统计的 API 或 CLI 入口；页脚缺项保持未知。页脚收集不会覆盖合法已有来源统计。没有固定来源统计时不会凭空建立零行统计。本地文件仍须遵守不可变约定；核对Schema、行数和大小不构成事务快照或内容摘要。

每个可选指标独立保存来源（provided/parquet-footer/derived/type-model；兼容已有 full-scan 来源标签）和未知原因。rows_known 与 data_bytes_known 独立；兼容已有聚合初始化的默认 true 表示其数值已知，包括真实零。元信息非法、预算不足、未采集和不适用分别可辨；explain显示前四列的来源和原因。全NULL列没有均值/极值，不应伪造0平均宽度。

## 缺失信息的处理

已知零、精确计数、上界、模型估计和未知分别保存。Filter 不以未知选择率生成精确输出行数；row_upper 只表示上界。变量宽度默认值属于类型模型，不写回为来源实测值。缺输入、类型未覆盖或算术溢出按现有回退保留可用信息或保持未知，不用零填充。

统计只影响可选策略，不证明分布满足、完整输入域或文件保留。固定来源身份、Schema、版本及 Attempt/generation 核对独立执行；不为补齐统计追加业务数据扫描，也不要求所有指标同时存在。

## 原生规划的来源行数

[source_statistics](../../modules/query/native_planning/src/query/query_sources.cpp) 提取固定来源已知的行数并检查空来源。恢复 LP 时只预注册来源名称和类型，接收端核对固定字段与快照后再安装行数和可用列范围。普通绑定与恢复共用统计提取和安装，提前退出仅检查统计。[source_cardinality](../../modules/query/native_fragment/src/fragment_sources.cpp) 返回只含估计行数的 NodeStatistics。缺失或 `rows_known=false` 保持未知，已知零与未知区分。

同连接相同端口的已知估计冲突拒绝；Schema 重注册不清除估计，不同连接隔离。该状态不增加 Source/Task wire 字段，不读取业务数据，不升级为 max/分布证明，也不成为快照权威。原生规划器由这些实际输入选择计划，内部状态与 GroupingSets 的承接合同见[物理计划](../design/planning/operators.md#内部宽整数与已展开-groupingsets)。

<a id="catalyst-v2-source-statistics"></a>
## 永久 V2 扫描到 LP/CBO 的列统计交接（LP 报告合同部分聚焦验证）

[ScanStatistics](../../modules/query/catalyst/include/lemo/catalyst/connector/read/statistics.hpp)现在承接固定源 Statistics/ColumnStatistics/Histogram/HistogramBin 的完整可选报告字段：rows、计划 bytes、NDV、typed min/max、NULL count、avg/max length 和等高 histogram。NamedReference 以不可变 fieldNames 路径值快照交接，保留单个带点字段名与多段嵌套路径的区别；不持有 provider/LP 图，不解析显示名称，也不复制 JVM Object 值转换。端点为真实 DuckDB Value，并经既有 native 值资格取得 owned 快照；未知指标仍为空，不以零替代。

[DataSourceRelationBase::compute_stats](../../modules/query/catalyst/src/plans/logical/data_source_relation.cpp) 在下推前访问原始关系时，测试模式报内部错误。普通模式经 `SupportsRead` 创建 ScanBuilder 并构造 Scan。缺失必要接口、构造失败或提供者抛错时直接失败。[DataSourceScanRelation::compute_stats](../../modules/query/catalyst/src/plans/logical/data_source_scan_relation.cpp) 则使用已有的 Scan。

两条路径都通过 `SupportsReportStatistics` 获取报告。缺少该接口时只使用配置的默认大小，行数未知。收到报告时，`DataSourceRelation::transform_scan_stats` 分别处理行数与大小，缺失大小沿用默认值，已知零值保留。两处调用都未传入可选的 `read_schema`，因此按当前输出名称精确匹配单段列路径，并将统计绑定到当前 ExprId。显示名不匹配、嵌套路径或不在输出中的列不会自动继承。

转换时校验已匹配列的计数、长度、端点类型和直方图边界。非法报告会报错。输出与读取布局的执行资格仍由原生读取和 BatchScan 边界检查。

[NativeFixedScan](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)只从本查询不可变固定来源袋读取已有事实，以 schema 字段 ID 和完整 `LogicalType` 对应 ColumnStatistics。现有可用证据的 NDV/NULL count 在 Long 域及已知 rows 内独立上报；矛盾 NDV 不裁成虚假精确数。整数/DATE 范围复用 `statistics_has_exact_range` 的原证据门槛，生成同原生类型的端点；VARCHAR/BLOB 已知非负有限的平均 payload bytes 向上取整交 Long avgLen，不把它当 maxLen。缺失/非法/溢出或类型不合格的单项保持未知。未使用数据页扫描、MCV 合成 histogram 或 NDV 袋相加；maxLen/histogram/更广端点的 native producer 仍待相应真实事实。原 stored bytes 继续不写入 Catalyst sizeInBytes。

受管 Iceberg 的[文件列表响应](metadata-service.md#单表只读事务协议)可以单独提供所选文件的记录数。在没有既有表统计且固定版本与文件集合未变时，NativeFixedScan 将其作为静态 numRows，以读取 Schema 的行宽乘记录数估算 sizeInBytes。行宽采用 Catalyst `EstimationUtils::get_size_per_row` 的 8 字节行头与各列 DuckDB TupleDataLayout 数据宽度。参考 Iceberg 1.10.0 的 SparkScan.estimateStatistics、SparkSchemaUtil.estimateSize 和 TestSparkScan、TestSparkSchemaUtil，适配 Lemo 的本地类型布局。行数超出有符号 Long 时两项均未知，仅乘积溢出时保留行数，大小回退到原默认值。重写输入缩减时丢弃该计数，运行时裁剪改变文件集合后不报告原集合统计。估算仅供原有规划规则使用，不代表过滤结果、实际内存或实测字节数。初始阈值、禁用策略和 AQE 运行时统计的优先级不变。

默认由 Metadata 枚举文件时，CBO 开启时，Master 在普通只读查询的 `EXPLAIN` 和执行规划中都将[清单列汇总](metadata-service.md#manifest-column-costs)交给固定扫描。只绑定相同表身份、版本、快照、元信息 URI、按顺序保留重复项的文件列表和行数。按字段 ID 和类型接收 NULL 数、支持的整数及有限 DATE 的包含范围。它们仅供成本估算，不写入 `TableStatistics`，不作为精确极值、裁剪证明或 NDV。仅固定快照、运行时改选文件或缺失汇总时保持原有回退。

[查询准备](../../modules/query/integration/src/query_preparation.cpp)直接复用读事务响应。`EXPLAIN` 读取清单列汇总无需作业执行器，也不额外查询或采集 NDV。需要预执行子查询时，按[只规划解释](protocols/frontend-master.md#planning-only-explain)展示当前物理树。执行规划可合并同一输入的缓存 NDV，NULL 数冲突时舍弃该列 NDV。因此两条路径共享清单估计，但缓存命中或 AQE 调整后计划仍可能不同。

沿用 Spark 4.0.1 的 `DataSourceV2Relation.transformV2Stats` 和 `FilterEstimation` 的可选列指标模型。叶节点 `IS NULL` 和 `IS NOT NULL` 可单独使用 NULL 数，等值常量在范围外可估为零。只有 NULL 数时，除可确认全 NULL 与非空常量比较外，等值选择率保持未知。除 [DATE 按天估算](catalyst-logical-plan.md#filter-estimation)外，普通范围比较仍需 NDV。与 Spark 对完整统计的处理相比，VARCHAR/BLOB 原本没有 NDV 时，`IS NULL` 过滤后仍保留未知，以免两侧字符串区间默认相交时连接估算用两个零 NDV 做除法。扫描报告有列指标不表示每个过滤或连接都能据此估算。

实际消费继续是原 LogicalPlanStats 缓存/两种 visitor、Project 的 Alias/输出统计映射、FilterEstimation 的计数/范围选择率、AggregateEstimation 的分组 NDV 和 JoinEstimation/CostBasedJoinReorder。没有第二份统计表或新 CBO 开关；原未知回退和禁用策略保持。每个 Scan 的报告只描述实际 read shape；本固定 Scan 尚未声明过滤/聚合下推，不能把它的整袋事实移给另一个改变行域的 Scan。原 clone/newInstance/改写后的实际输出重建 AttributeMap；缓存仍保留首次查询配置的结果，显式 invalidate 后重读，AQE reOptimize 仍用原失效入口及 runtime Stage 统计，不把静态报告标成 isRuntime。统计不证明 Hash/排序/输入域、权限或快照保留。

**实际源码依据：** 固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 DataSourceV2Relation.scala::computeStats/transformV2Stats、Statistics.java 及 colstats/ColumnStatistics、Histogram、HistogramBin；读取 DataSourceV2Suite 的 size/rows reporter、现有 C++ data_source_v2_scan_relation/fixed_scan 测试的报告/缓存/未知及 CBO 场景和各下游估算器源码。source 的 NamedReference 描述文本匹配在这里适配为精确原子路径和当前输出名称；native 值代替 JVM Object。ScanRelation 不再通过 read schema 重定位列统计，符合源 metadata 描述域。LP 全量逐项复核批次已扩展实例与 native 门禁断言；`runs/test-runner/20261201T182719Z-916bbde3/report.json` 的 relation/scan 实例及现有 scan consumer 通过，扫描报告属性的新增拒绝断言异常类型预期有误，随后修正。独立审查发现旧 stats/schema 耦合并按源修订，新增无 schema 的 rows/bytes/列名称匹配反例，修订经独立复审，`runs/test-runner/20261201T183400Z-a23a8341/report.json` 通过 scan 描述/统计及 native 门禁和 consumer；只覆盖这些 LP 报告边界，不宣称固定来源全列统计 producer 或完整 raw fallback/CBO 组合验收。未覆盖的真实 PG/CBO 选型变化、完整嵌套/非法数据或 AQE 生命周期组合仍不能据此认证。


<a id="v2-cbo-field-audit"></a>
### 第二包逐字段与缓存复核（2026-12-07）

本次沿当前 fixed_scan→transform_v2_stats→LogicalPlanStats→估算器/JoinReorder 静态阅读，未编译、运行或复核历史报告。使用原 T24/CORE-V2-COLUMN-STATISTICS 记录，不新增统计权威。

| 字段 | 固定来源报告与 LP 交接 | 使用/缺失边界 |
|---|---|---|
| rows | rows_known 且位于 int64 域才报告；LP 转 BigInt，保留已知零与未知区别 | DP 要求全部 item 行数已知；缺任一输入行数走原不搜索路径。 |
| sizeInBytes | 固定来源未将 stored file bytes 上报为计划 bytes；通用 V2 可独立报告，缺失使用配置默认 | 不能把 footer 文件大小当内存 Hash 表大小。默认 JoinSelection 的本地 Hash/广播资格需按真实估计及策略另核。 |
| NDV、NULL count | 逐字段 ID/类型及 evidence 校验，计数越界/超过已知行数保持未知；NDV 与非空行数矛盾时撤回 NDV | LP 属性绑定当前输出 ExprId；Filter/Join 选择率和 Aggregate 分组估算沿已有计数消费者。未知不能补零。 |
| min/max | 固定来源仅 exact range 已认证整数/DATE；typed Value 转入 ColumnStat，通用 V2 对端点类型校验 | Filter 范围与 Join 区间估算已有；更宽类型端点 producer 是独立事实来源工作。 |
| avgLen | VARCHAR/BLOB 的已知有限平均 payload bytes 向上取整 | LP 保留 avgLen；输出大小与 Join 统计消费者复用，不能推成 maxLen。 |
| maxLen、histogram | 通用 V2/LP 描述和转换已有；固定来源未生成这些字段 | 缺少真实 native producer，不能由平均宽度或 MCV 袋拼成事实。Join 既有 histogram/NDV 分支按实际字段选择。 |

已读 [LogicalPlanStats](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp) 的首次缓存与 invalidate_stats_cache 递归失效、[AQE reOptimize](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp) 的失效调用，以及原 [ScanRelation 测试](../../modules/query/catalyst/tests/data_source_scan_relation_test.cpp) 的未知/零/独立rows-bytes/失效断言。缓存键未自动跟随任意 SQLConf 改写；已有查询快照及显式失效合同保持。该静态调用存在不代表缓存/物化/AQE全生命周期组合已验收。

**本轮出口与下一项。** 字段报告、LP转换与估算消费的限定接线已有，本轮未发现可直接修复的字段丢失；缺失 maxLen/histogram 等归事实 producer，保持未知。下一核默认 JoinSelection 的 size-only/本地 Hash/广播选择与三表 CBO post-DP SHJ hint 测试之间的覆盖边界，再决定需要补事实、资格还是仅复用现有证据。三表 CBO→RDD/EP/双 Worker 的已有 off/on/unknown 和重放断言不重复新增。


<a id="default-join-selection-audit"></a>
### 默认 Join 选择与 CBO 组合边界（2026-12-07）

已读 execution/join_selection.cpp、catalyst/optimizer/join_selection_helper.cpp、join_selection_test.cpp、native_read_session_test.cpp 的 cbo_physical_preparation，以及 native_gather_rdd_execution_test.cpp 的 PostCBOHashHint/compile_cbo_join/run_cbo_join。未重新核读固定上游 JoinSelection 全文或运行任何测试，本轮不认证完整策略迁移。

| 决策 | 当前选择合同 | 已有证据边界 |
|---|---|---|
| 等值无 hint 默认路径 | 按 broadcast_hash(false)→shuffle_hash(false)→sort_merge 的顺序尝试；还须满足 Join 类型、合法构建侧、键类型/原生后端能力 | join_selection_test 已有独立策略/构建侧及递归 Planner/EnsureRequirements 断言；不是实际PG入口和全部CBO组合的运行证明。 |
| 自动广播 | 使用 LP sizeInBytes 与 threshold，runtime 统计可取 adaptive threshold；构建侧依 Join 类型及合法候选大小选择 | 固定来源没有将 stored file bytes 冒充该值；缺可靠大小时保留原默认估计，不因已知rows就自动证明可广播。 |
| 自动 Shuffled Hash | 非 hint 路径要求 preferSortMergeJoin=false、可建本地Hash的大小判断及 muchSmaller，或原限定测试强制开关；原prefer-shuffle-hash hint另有分支 | can_build_local_hash_map 使用 threshold×shuffle partitions，muchSmaller 使用 size×factor；单独关闭 preferSortMergeJoin 不保证选 SHJ。 |
| 三表 CBO 网络组合 | 原公开 User Provided Optimizers 扩展在DP后才注入 SHUFFLE_HASH；首次观察要求DP输入无hint并断言中间Join | 真实三来源/双Worker/off-on-unknown/replay已覆盖此组合，不能将显式hint的构建侧/算法结论扩大为自动选型。 |
| 默认Session三表物理准备 | cbo_physical_preparation 无Join hint，显式关闭广播和AQE；检查实际优化中间Join进入ShuffledJoin与必要要求准备 | 证明目标是受约束配置下的默认Planner交接，源码未运行；不能覆盖默认阈值下广播或AQE策略。 |

**第二包出口。** 本轮没有确认默认 JoinSelection 生产缺陷。统计逐字段及策略接线核对完成，T24 的完整验收保留；真实默认阈值下的CBO自动选型与列统计/缓存/AQE组合仍是待核实证据范围。生产源码已有上述策略与回退，不能以尚未读取匹配报告为由重新实现选择器或新增同类测试。

**下一包。** 第三包先核 Join 输入属性与当前 computed-input 消费者，重点对照旧“同键嵌套 Join 要求实际 Shuffle RDD”限制是否已由后续实现覆盖。沿实际 producer、output lineage、分区事实、RDD→EP输入证明核对，确认缺口后再确定最小代码包。保持原开关、阈值和分布要求，当前只改代码且不编译测试。
