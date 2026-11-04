# 全局窗口的分布式执行

## 范围与机制

在 NativePlanningSession 中选择经过证明的两个函数族，保留 DuckDB 的 Task 内执行边界，不改变一般 Window 的完整输入域校验。

- 整分区、可合并的聚合窗口（显式排序时还要求聚合与顺序无关）：使用现有原生 Partial/Final 状态接口；原始输入只构造一次，部分状态汇总后最终标量广播，与各原始分区配对。空输入仍输出零行，COUNT、FILTER、NULL 与结果类型由 DuckDB 保持。
- ROW_NUMBER、RANK、DENSE_RANK、PERCENT_RANK、CUME_DIST、正整常量 NTILE：显式 Local/Count/Prefix/Apply。排序窗口先完整 Range 分布，同一个首排序键的值进入同一个桶，完整 peer 元组不会跨桶。Local 保留原始数据和局部排名；Count 与 Apply 读取同一份 Local 物化；Prefix 仅汇总每分区的行数与 peer 组数，再广播。

局部窗口、聚合、前缀与编号修正均是绑定后的 DuckDB 原生计划。固定内部摘要公式不重建业务 SQL，不新增 DuckDB 算子、聚合状态实现、逐行传输适配函数或恢复权威。计算类型和 Shuffle 存储类型沿用既有边界。排名不建立查询结果的交付顺序。

GlobalRank 独立物理规格冻结阶段、数据宽度、函数/NTILE 常量、完整排序键及计算类型。格式47/48 对应 Task58/59，空块外层能力取与计算能力的最大值，不能降级到 Task57；Worker 重建固定阶段模板并核对实际原生树、来源、表达式、回调、帧和类型。执行计划还校验摘要完整覆盖、分区身份、同一物化来源与 Range 顺序。阶段间禁止流水线融合，不准计算变体、表输出或部分文件范围读取。

滑动/累计聚合帧、带显式排序且依赖顺序的聚合、不可合并聚合、DISTINCT 窗口聚合、动态/NULL/非正 NTILE 和未证明的键/求值形态保留原路径。特别是没有把普通全局 Window 的 Single 要求改成 RowLocal。未实现全局任意帧窗口。

## 实际检查的上游依据

DuckDB **v2.0.0**，本地固定源包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/function/window/window_rank_function.cpp` 与 `window_rownumber_function.cpp`：peer、rank、dense_rank、percent_rank、cume_dist、NTILE 的编号语义；浮点转换顺序与整数除法/余数桶分配均保留。
- `src/function/window/window_aggregate_function.cpp`、`window_aggregate_states.cpp`、`window_segment_tree.cpp`：整分区常量聚合与帧状态由原生窗口实现负责。
- `src/function/scalar/system/aggregate_export.cpp`：原生状态导出、合并与最终化；BoundWindow 序列化没有可直接借用的 EXPORT_STATE 模式恢复，因而不向窗口内核强塞该模式。
- `src/planner/expression/bound_window_expression.cpp`：完整 Window 规格与 Copy/Equals。
- `test/sql/window/test_rank.test`、`test_dense_rank.test`、`test_rank_orderby.test`、`test_ntile.test`、`test_empty_frames.test`、`test_window_constant_aggregate.test`。

Spark **v4.0.1** 官方源文件：

- [WindowExecBase.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala)：无 partitionSpec 仍为 AllTuples，不能据此声称普通 Window 已有通用分布式算法。
- [ZippedWithIndexRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ZippedWithIndexRDD.scala) 与 `RDDSuite.scala` 的 zipWithIndex 测试：按分区计数、前缀索引与分区内编号。
- `WindowGroupLimitExec.scala` 的 Partial/Final 与 `DataFrameWindowFunctionsSuite.scala` 排名、NTILE、完整帧测试。

采用原生聚合状态语义及分区计数前缀机制；将排名适配为本项目 Range 文件 Exchange 和显式摘要阶段。Spark 普通 Window 并未提供本项目整条排名分解实现；不能称为直接移植。没有运行上游测试，也未审查其完整 spill、故障恢复与所有窗口函数。

## 验证

合并主线后的交付验证：`20261104T052131Z-63a0a309` 中 14 项通过：Task 协议、typed_execution、原生片段、全局窗口、物理/分布合同、已有排序/聚合状态/分区窗口/COUNT、Worker Shuffle、Registry 与模块边界。文档检查的6个契约测试通过，276份 Markdown 无错误或待复核提示。新增 PG 场景的 NULL NTILE 测试最初误用 bigint 参数，前端在函数解析阶段拒绝；改为 PG 的 integer 参数后，仅补跑 `pg_global_windows`，报告 `20261104T052445Z-33adb82b` 通过，不重跑已通过的引擎检查。

`native_global_windows` 的9个场景对照固定 DuckDB，覆盖整分区 COUNT/SUM、私有宽整数收尾、空/全 NULL 输入和有序/无序排名；同时检查四阶段选择、Worker 公式篡改拒绝及摘要/数据/顺序来源。Task 协议覆盖四个阶段、格式47/48、sparse 标志、文本/protobuf/共享快照往返及降级拒绝。PG 的19个场景分别检查前端结果与三分区、双 Worker 原生执行，包括 FILTER、全帧排序、并列/分数排名、NTILE 大桶/动态/NULL、聚合与排名混用、过滤消费者、空/单行与滑动帧保留路径。性能、上游完整套件和未准入窗口算法不属于本次验证范围。

最终 push 前同步主线的文件生命周期、私有输入别名复用及不可变计算缓存变更后，仅补验直接受影响的 `native_global_windows` 与 `pg_global_windows`；报告 `20261104T052829Z-309c86b4` 两项通过，其余验证复用上述结果。

push 的快进检查又遇到主线并发更新；最终同步保留排名原有 Task 上下文绑定，OFFSET 使用主线新增的证明后常量绑定。排名路径语义未改，复用上述执行证据；最终同步只补构建与静态检查，不再次运行引擎回归。
