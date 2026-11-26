# 全局窗口的上游源码对照

当前分解合同由[全局窗口设计](../design/planning/windows.md)维护，支持与验证状态见[能力矩阵](../development/capabilities.md#验证边界)。本页只保留固定上游源码、采用方式和差异，不维护开发阶段或运行历史。

## 固定源码与适配差异

实际读取固定 DuckDB v2.0.0 的 `window_segment_tree.cpp::WindowSegmentTreeLocalState::Evaluate/EvaluateLeaves/Combine`、`aggregate_export.cpp::AggregateStateCombine/CombineAggrBind`、`aggregate_state_serialization.cpp`，以及状态导出的 `test_state_export_string_agg.test`（验证 source/target 拼接方向）、`test_combine_aggr.test`、`minmax_export_state.test`、`test_state_export_struct.test`、`test_stddev_export_state.test`、`test_covar_export_state.test`、`bool_and_export_state.test`、`first_last_export_state.test` 和 `test_sorted_aggregate_state_types.test`。采用上游子帧有序拼接、原生状态及字符串所有权机制，分布式扫描仍沿本项目既有实现；未移植上游段树、排序缓冲或 spill。BLOB 状态准入已读取 MIN/MAX 实现文件，范围与剩余布局核查见[聚合状态参考](../reference/aggregation.md#已有入口的标量状态布局核查)；不据此推断全部函数/类型组合都可导出。

源码依据为固定 DuckDB v2.0.0 `window_boundaries_state.cpp::FrameBegin/FrameEnd` 的 ROWS/GROUPS 夹取及 peer 边界，`window_value_function.cpp::WindowFirstValueExecutor/WindowLastValueExecutor/WindowNthValueExecutor` 的子帧取值与空帧，`window_rownumber_function.cpp::WindowNtileExecutor::GetData` 的逐行参数校验、商/余数及 NULL 行为；对应 `test_empty_frames.test`、`test_ntile.test`，并对照 Spark v4.0.1 `DataFrameWindowFunctionsSuite` 的 offset frame、NULL 保留与 nth 越界测试。采用其坐标/子帧/原生计算语义；分布式分解仍是 cspark 已有状态扫描和位置查找的扩展，不声称直接移植了 Spark 的无分区窗口算法。未执行上游测试；项目验证限制见[能力矩阵](../development/capabilities.md#验证边界)，不承诺该多阶段方案对所有数据规模有性能收益。

源码依据为 DuckDB **v2.0.0** `bind_window_expression.cpp` 的 RANGE 类型统一与方向转换、`window_boundaries_state.cpp::FrameBegin/FrameEnd/FindTypedRangeBound` 的动态 ROWS/GROUPS、NULL、负值、RANGE peer 与查找边界；实际读取 `test_window_rows.test`、`test_window_groups.test_slow`、`test_window_range.test_slow`、`test_negative_range.test`。Spark **v4.0.1** `WindowExecBase.requiredChildDistribution` 仍要求完整组；本项目沿已有 owner 重叠建立局部完整帧，不声称移植 Spark 无分区窗口的全局切分。失败与补算继续由已有 Task/Shuffle 选中输出机制承担，没有改变状态权威或恢复语义。未执行上游套件。

源码依据仍是 DuckDB **v2.0.0** `window_boundaries_state.cpp::FrameBegin/FrameEnd/FindTypedRangeBound`、`window_value_function.cpp` 与对应 ROWS/GROUPS/RANGE/负值用例；补充实际读取 `physical_asof_join.cpp::AsOfProbeBuffer::ResolveJoin` 的有序 inclusive 最近匹配、空侧处理，以及 `test/sql/join/asof/test_asof_join.test` 的严格/非严格比较和时间值。采用最近边界匹配语义，适配为已有排序/状态扫描组合，未移植原生 ASOF 的迭代器、索引或 spill。另读取 `window_executor.cpp` 对边界表达式的注册及 `window_rank_function.cpp` 的排名边界需求，不能仅因排名忽略帧就删掉可能失败的表达式。Spark **v4.0.1** 普通 Window 的完整组要求不变；本项目仅扩展已建立的显式分解。不改变恢复权威，不声明性能收益。

DuckDB **v2.0.0**，本地固定源包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/function/window/window_rank_function.cpp` 与 `window_rownumber_function.cpp`：peer、rank、dense_rank、percent_rank、cume_dist、NTILE 的编号语义；浮点转换顺序与整数除法/余数桶分配均保留。
- `src/function/window/window_aggregate_function.cpp`、`window_aggregate_states.cpp`、`window_segment_tree.cpp`：整分区常量聚合与帧状态由原生窗口实现负责。
- `src/function/aggregate/sorted_aggregate_function.cpp::FunctionBinder::BindSortedAggregate` 与 `window_segment_tree.cpp::WindowSegmentTreePart`：原生有序聚合与 order-sensitive 左右段状态合并。owner 摘要由已完整合并的坐标状态按原坐标排序生成，不能任意合并来自不同文件的 order-sensitive owner 部分状态。
- `src/function/scalar/system/aggregate_export.cpp`：原生状态导出、合并与最终化；BoundWindow 序列化没有可直接借用的 EXPORT_STATE 模式恢复，因而不向窗口内核强塞该模式。
- `src/function/window/window_value_function.cpp::LeadLagIndex`：固定正/负偏移与溢出饱和处理；`src/function/scalar/create_sort_key.cpp::CreateSortKeyBind`：完整多列排序修饰和原生有序键；`test/sql/window/test_window_rows.test` 的有限 ROWS 边界。
- `modules/foundation/common/src/types.cpp::LogicalType::WithExtensionInfo` 与 `src/include/duckdb/common/extension_type_info.hpp`：扩展属性是无序映射。类型身份对这些属性执行确定顺序重建后仍使用原生序列化，完整保留 modifiers/属性，并验证原生类型等价，避免 Copy/Deserialize 的属性排列变化误报类型不同；不跳过比较或存储校验。
- 补充核对 `window_value_function.cpp::WindowNthValueExecutor::GetData` 的 NULL/非正/越界位置和 first/last 的完整帧取值；Spark v4.0.1 `DataFrameWindowFunctionsSuite` 的 nth_value 默认 NULL 保留、offset frame 和越界场景。复用现有分布式位置查找，不迁入 IGNORE NULLS 或节点内索引树。
- `src/planner/expression/bound_window_expression.cpp`：完整 Window 规格与 Copy/Equals。
- `test/sql/window/test_rank.test`、`test_dense_rank.test`、`test_rank_orderby.test`、`test_ntile.test`、`test_empty_frames.test`、`test_window_constant_aggregate.test`。

Spark **v4.0.1** 官方源文件：

- [WindowExecBase.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala)：无 partitionSpec 仍为 AllTuples，不能据此声称普通 Window 已有通用分布式算法。
- [ZippedWithIndexRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ZippedWithIndexRDD.scala) 与 `RDDSuite.scala` 的 zipWithIndex 测试：按分区计数、前缀索引与分区内编号。
- `WindowGroupLimitExec.scala` 的 Partial/Final 与 `DataFrameWindowFunctionsSuite.scala` 排名、NTILE、完整帧测试。固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `InferWindowGroupLimit::apply/isExpandingWindow` 及 SPARK-45543 同帧/整分区函数反例要求：仅在资格证明允许时先裁候选，再求最终窗口。cspark 的全局 `GlobalRank` 专用路径同样在 Range 交换前消费已选局部候选；不放宽函数/帧/大小依赖门禁。关闭 WindowGroupLimit 时仍可采用 GlobalRank 分解；关闭 GlobalRank 时普通 Window 仍可消费局部候选。两条路径均未使用时，普通 Window 的多分区原始行 Gather 受[Stage 前校验](../design/planning/compilation.md#stage-生成前的单任务检查)约束。`native_window_group_limit` 核对局部候选实际存在、协议与双 Worker 行袋；不迁移 Spark 的逐行迭代器，也不声称消除候选本地窗口计算成本。

采用原生聚合状态语义及分区计数前缀机制；将排名适配为本项目 Range 文件 Exchange 和显式摘要阶段。Spark 普通 Window 并未提供本项目整条排名分解实现；不能称为直接移植。没有运行上游测试，也未审查其完整 spill、故障恢复与所有窗口函数。

Spark v4.0.1 的 [WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala#L32) 与 Doris 3.0.3-rc01 的 [LogicalWindowToPhysicalWindow](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalWindowToPhysicalWindow.java#L138) 分别以 AllTuples 或 Gather 声明无分区键窗口的完整输入。Spark 的 [InferWindowGroupLimit](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InferWindowGroupLimit.scala#L48) 排除依赖总行数的窗口，SPARK-45543 测试覆盖同一节点包含完整帧函数的反例。Doris 的 [LogicalWindow](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/trees/plans/logical/LogicalWindow.java#L185) 限定 PartitionTopN 的函数与帧，[回归用例](https://github.com/apache/doris/blob/3.0.3-rc01/regression-test/suites/query_p0/sql_functions/window_functions/test_partition_topn.groovy#L59) 验证按分区的 row_number 条件。cspark 采用输入分布合同及单独的优化准入。对于无法使用既有分布式路径的有限消费形状，cspark 在已证明会集中多分区原始行时返回规划错误，上游普通窗口会执行完整域计划。cspark 也对普通无分区键的 Window 后备执行 [Stage 前校验](../design/planning/compilation.md#stage-生成前的单任务检查)，沿已识别的单输入链证明实际多生产分区的 Gather 集中原始行时拒绝。一个目标桶仍可能接收多个生产分区。

Spark 的 NTILE 桶数在分析时要求可折叠。DuckDB v2.0.0 的 `WindowNtileExecutor::GetData` 则在输出批次按行检查动态桶数。SQL LIMIT 在缺少终端 ORDER BY 时允许任意结果子集，后段非法桶数是否在 LIMIT 结束前被某个并行批次评估也受调度影响。验证以规划域、匹配配置下的原生错误及可比较的结果为准。上游源码和测试已核对，未运行上游测试套件。
