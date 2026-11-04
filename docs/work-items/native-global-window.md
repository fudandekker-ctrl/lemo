# 全局窗口的分布式执行

## 范围与机制

在 NativePlanningSession 中选择经过证明的两个函数族，保留 DuckDB 的 Task 内执行边界，不改变一般 Window 的完整输入域校验。

- 整分区、可合并的聚合窗口（显式排序时还要求聚合与顺序无关）：使用现有原生 Partial/Final 状态接口；原始输入只构造一次，部分状态汇总后最终标量广播，与各原始分区配对。空输入仍输出零行，COUNT、FILTER、NULL 与结果类型由 DuckDB 保持。
- ROW_NUMBER、RANK、DENSE_RANK、PERCENT_RANK、CUME_DIST、正整常量 NTILE：显式 Local/Count/Prefix/Apply。排序窗口先完整 Range 分布，同一个首排序键的值进入同一个桶，完整 peer 元组不会跨桶。Local 保留原始数据和局部排名；Count 与 Apply 读取同一份 Local 物化；Prefix 仅汇总每分区的行数与 peer 组数，再广播。

局部窗口、聚合、前缀与编号修正均是绑定后的 DuckDB 原生计划。固定内部摘要公式不重建业务 SQL，不新增 DuckDB 算子、聚合状态实现、逐行传输适配函数或恢复权威。计算类型和 Shuffle 存储类型沿用既有边界。排名不建立查询结果的交付顺序。

GlobalRank 独立物理规格冻结阶段、数据宽度、函数/NTILE 常量、完整排序键及计算类型。格式47/48 对应 Task58/59，空块外层能力取与计算能力的最大值，不能降级到 Task57；Worker 重建固定阶段模板并核对实际原生树、来源、表达式、回调、帧和类型。执行计划还校验摘要完整覆盖、分区身份、同一物化来源与 Range 顺序。阶段间禁止流水线融合，不准计算变体、表输出或部分文件范围读取。

有界 ROWS/GROUPS、CURRENT ROW 到 CURRENT ROW 的 RANGE 聚合/取值窗口、固定整数偏移 LAG/LEAD 新增逻辑分片重叠输入路径：全局唯一行位置与 NTILE 分片建立一次，按分片汇总最小/最大位置，只把帧所需的邻接行复制到对应逻辑分片。原生 Window 按 owner 完整 Hash 分区执行，完成后才剔除边界副本。ROWS 支持 NO OTHERS/CURRENT ROW 排除，peer 空间支持 GROUP/TIES；动态或非法偏移、未证明的 RANGE 帧、求值不稳定/可能抛错的参数仍保留原路径。唯一 tie-break 使用原生 create_sort_key，不用于传输编码。

LAG/LEAD 在无额外参数排序、无 NULL 跳过且参数纯净时，按 DuckDB `LeadLagIndex` 的行号/偏移/目标查找算法拆为分布式等值 Left Join。原始值/偏移/默认值先对同一物化源求值；Hugeint 目标位置运算避免中间整数溢出，仅在真实行域内转为 BIGINT。NULL 偏移直接输出 NULL，缺失目标使用默认值，目标值自身为 NULL 不误用默认值。固定及动态偏移使用同一机制；带未证明帧属性或可失败求值的情况保留原路径/有限帧路径，不新增 DuckDB 算子或函数。

具备原生状态导出/合并能力的累计/后缀聚合（UNBOUNDED PRECEDING 到 CURRENT ROW 或反向后缀）采用原生状态扫描：按唯一行位置或完整 peer 组导出原生聚合状态，owner 内以原生 combine_aggr Window 扫描，owner 摘要通过原生有序 combine_aggr 按坐标合并，只保留每分片一份状态，摘要前缀/后缀广播后由原生 combine/finalize 收尾，再按唯一位置/peer 身份与原数据分布式连接。ROWS 不混淆并列行位置；RANGE/GROUPS 不拆 peer。格式49、Task60 单独准入原生状态 Window，Worker 重新绑定 combine_aggr 并核对状态类型、直接输入、回调与 bind data；仍限 Single 或完整 HashWindow 域，旧格式不接纳状态 Window。

带偏移的无界累计帧、带数值/日历偏移的 RANGE、带显式排序且依赖顺序的整分区聚合、不可合并整分区聚合、动态/NULL/非正 NTILE 和未证明的键/求值形态保留原路径。DISTINCT 窗口聚合及 IGNORE NULLS 尚非当前 PG 前端支持面，不能归类为已有 SQL 的单机分布式缺口。特别是没有把普通全局 Window 的 Single 要求改成 RowLocal。未声称支持全局任意帧窗口，带偏移 RANGE 及动态边界仍需单独证明。

有限帧语法不改变排名函数的完整分区语义。重叠分片路径只接纳聚合、FIRST_VALUE/LAST_VALUE/NTH_VALUE 及已证明的 LAG/LEAD；带帧偏移而未满足 GlobalRank 准入的排名窗口保留现有完整输入路径，不按 owner 重启排名，也不把 peer 排序改为唯一行号。回归场景对有限 ROWS 帧的 RANK/DENSE_RANK/PERCENT_RANK/CUME_DIST 比较完整结果，包含重复值、NULL、空输入和全 NULL 输入。

## 实际检查的上游依据

DuckDB **v2.0.0**，本地固定源包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/function/window/window_rank_function.cpp` 与 `window_rownumber_function.cpp`：peer、rank、dense_rank、percent_rank、cume_dist、NTILE 的编号语义；浮点转换顺序与整数除法/余数桶分配均保留。
- `src/function/window/window_aggregate_function.cpp`、`window_aggregate_states.cpp`、`window_segment_tree.cpp`：整分区常量聚合与帧状态由原生窗口实现负责。
- `src/function/aggregate/sorted_aggregate_function.cpp::FunctionBinder::BindSortedAggregate` 与 `window_segment_tree.cpp::WindowSegmentTreePart`：原生有序聚合与 order-sensitive 左右段状态合并。owner 摘要由已完整合并的坐标状态按原坐标排序生成，不能任意合并来自不同文件的 order-sensitive owner 部分状态。
- `src/function/scalar/system/aggregate_export.cpp`：原生状态导出、合并与最终化；BoundWindow 序列化没有可直接借用的 EXPORT_STATE 模式恢复，因而不向窗口内核强塞该模式。
- `src/function/window/window_value_function.cpp::LeadLagIndex`：固定正/负偏移与溢出饱和处理；`src/function/scalar/create_sort_key.cpp::CreateSortKeyBind`：完整多列排序修饰和原生有序键；`test/sql/window/test_window_rows.test` 的有限 ROWS 边界。
- `src/common/types.cpp::LogicalType::WithExtensionInfo` 与 `src/include/duckdb/common/extension_type_info.hpp`：扩展属性是无序映射。类型身份对这些属性执行确定顺序重建后仍使用原生序列化，完整保留 modifiers/属性，并验证原生类型等价，避免 Copy/Deserialize 的属性排列变化误报类型不同；不跳过比较或存储校验。
- `src/planner/expression/bound_window_expression.cpp`：完整 Window 规格与 Copy/Equals。
- `test/sql/window/test_rank.test`、`test_dense_rank.test`、`test_rank_orderby.test`、`test_ntile.test`、`test_empty_frames.test`、`test_window_constant_aggregate.test`。

Spark **v4.0.1** 官方源文件：

- [WindowExecBase.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala)：无 partitionSpec 仍为 AllTuples，不能据此声称普通 Window 已有通用分布式算法。
- [ZippedWithIndexRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ZippedWithIndexRDD.scala) 与 `RDDSuite.scala` 的 zipWithIndex 测试：按分区计数、前缀索引与分区内编号。
- `WindowGroupLimitExec.scala` 的 Partial/Final 与 `DataFrameWindowFunctionsSuite.scala` 排名、NTILE、完整帧测试。

采用原生聚合状态语义及分区计数前缀机制；将排名适配为本项目 Range 文件 Exchange 和显式摘要阶段。Spark 普通 Window 并未提供本项目整条排名分解实现；不能称为直接移植。没有运行上游测试，也未审查其完整 spill、故障恢复与所有窗口函数。

## 验证

本批代码在三分区、双 Worker 环境对照固定 DuckDB，未运行性能或上游完整套件，迭代期间没有同步主线。

- `20261104T065124Z-564e92f3`：PG 全局窗口33个场景、模块边界与文档检查通过。覆盖有限 ROWS、空帧、排除当前行、GROUPS/TIES、当前 RANGE peer、SUM/COUNT/FILTER 前缀、MIN/MAX 后缀、AVG 与 GROUPS 后缀、固定/动态/NULL/负/零导航偏移及默认值，并实际检查分布式阶段能力，不只比较单机结果。
- `20261104T064858Z-ac774392`：原生窗口27个场景及 PG 窗口通过，含原始排名、空输入/全 NULL、有限帧与原生状态前缀/后缀；状态 Window 叶子精确展开检查两阶段、Task60 与旧格式拒绝。最终导航查找路径由上一份 PG 报告覆盖。
- `20261104T064048Z-86042a1f`：native_state_codec、Task 协议及原生窗口通过。状态类型复制/反序列化身份保持、不同函数属性不得共享身份；状态 Window 的文本/protobuf/不可变快照往返、sparse 包装、能力降级拒绝通过。该报告中 PG 停在融合后格式的测试断言，已按实际 Task 能力修正，并由后续 PG 执行报告补齐。
- `20261104T064323Z-39ed3dc0`：原生聚合状态、片段 codec、typed_execution 与模块边界通过，覆盖规范化类型身份的已有交互；PG 的 order-sensitive AVG 准入缺口随后由原生有序 owner 摘要修复并补验。
- `20261104T063045Z-34923e95`：Registry、Worker Shuffle、物理/分布合同与序列场景通过，复用这些不受后续 Window 内部构造影响的证据。序列含固定范围、投影 seed、表达式 seed、负步长、空/NULL、ordinality、极值端点、聚合消费者与双 Worker 执行。

初次验证的用例问题（公开 SUM 收尾、PG 不接纳列运算的序列参数、融合后的格式断言）和状态身份顺序/owner 摘要顺序问题均已修正；新增类型身份夹具的编译错误在运行前修复。没有通过扩大 wire 输入数或放松 Window 完整域校验消除失败。

当前并未证明全局任意帧、数值/日历偏移 RANGE、带偏移的无界累计帧、任意 FIRST/LAST/NTH 全局帧或含可失败/易变参数的改写。已支持 SQL 的剩余形态保留原合法路径；前端尚未支持的 DISTINCT/IGNORE NULLS 窗口另行归类。
