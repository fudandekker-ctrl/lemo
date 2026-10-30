# 原生窗口 peer 帧、排除及相对排名

基线 `e4b8e58`。本批沿现有完整窗口分区链路开放 ordered default RANGE、无偏移 RANGE、
GROUPS 的非负整数偏移、四种 EXCLUDE，以及 PERCENT_RANK/CUME_DIST。
数值或时间 RANGE 偏移、窗口 FILTER/DISTINCT、取值函数仍未开放；原生路径默认关闭。

## 计划及执行合同

Native Query v11 / composition3 在窗口原有边界/offset 后增加 frame_unit 与 exclusion；
旧 v10 / composition2 的字节布局不变。ROWS 按行、GROUPS 按 peer 组计数，RANGE CURRENT ROW
使用完整 peer 边界，不将 ordered default RANGE 改写成 ROWS。无排序默认完整分区仍可沿旧描述。
PG Portal 继续验证 ROWS/GROUPS offset 的 NULL 和负数，不能依赖 DuckDB 的 GROUPS NULL 行为。
排名函数不消费用户帧，adapter 沿用规范 ROWS UP/CURRENT 的表示；相对排名返回 DOUBLE。

分布合同不变：实际分区键证明 HashWindow、否则完整 Single/Gather。节点内按完整分区生成
peer、frame 和排除子帧；不在交换边界传窗口状态，不增加调度或恢复状态权威。
上层全局聚合或保守 CTE 区域仍可选择更强的完整 Single 域。

片段从实际 BoundWindowExpression 图推导 window_frames：相对排名、非默认 EXCLUDE、
GROUPS 或新 RANGE peer 边界需要格式9/Task15。原排名函数不带 EXCLUDE 时忽略用户帧，原生 SQL 默认 RANGE 也沿旧能力；
旧无排序默认 UP/CURRENT_RANGE 无表达式聚合帧保留格式8；两端均无界的帧在 DuckDB 图中不区分单位，语义相同，不额外要求新能力。
Worker 恢复时重验真实图与声明，降级或伪造 capability 均拒绝。RANGE 偏移即使绕过 PG
直接进入原生 SQL 或片段也不能通过白名单；Task14 Worker 不接纳新格式。

## 实际上游依据与差异

固定 DuckDB 2.0.0 归档 `.deps/duckdb/v2.0.0-source.tar.gz`，SHA256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `parser/expression/window_expression.hpp` 的 WindowBoundary 分开表示 ROWS/RANGE/GROUPS，
  WindowExcludeMode 保存四种排除模式，描述与原生 codec 继续复用。
- `function/window/window_boundaries_state.cpp::FrameBegin/FrameEnd`：RANGE/GROUPS CURRENT ROW
  直接引用 PEER_BEGIN/PEER_END；GROUPS 偏移通过 order_mask 的 FindPrevStart/FindNextStart
  遍历组边界。该实现将 GROUPS NULL offset 当作当前 peer 边界，因此 PG 前端值预检仍必需。
- `function/window/window_aggregator.hpp::EvaluateSubFrames` 与
  `window_aggregator.cpp::InitSubFrames`：先对原 frame 以 MaxValue(end, begin) 规范空域，
  再计算 CURRENT/GROUP 的两子帧或 TIES 的三子帧，TIES 不能把当前行添回原空帧。
- `function/window/window_rank_function.cpp::WindowPercentRankExecutor/WindowCumeDistExecutor`：
  无参数内排序时只依赖完整 partition 与 peer；PercentRank 单行返回0，否则(rank-1)/(n-1)，
  CumeDist 取(peer_end-partition_begin)/n。不引入 DuckDB 参数内 ORDER BY 扩展。
- `test/sql/window/test_window_groups.test_slow` 的单/多排序键 GROUPS、前后偏移与 EXCLUDE；
  `test_window_exclude.test_slow` 的 RANGE 三种排除及分区案例；`test_empty_frames.test`
  的逆序空帧 COUNT0、EXCLUDE TIES 不复活空帧；`test_cume_dist_orderby.test` 用于区分
  DuckDB 参数内 ORDER BY 的扩展，本批仍拒绝该扩展。

Spark 3.1.3 commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `sql/core/.../window/WindowExec.scala::requiredChildDistribution/requiredChildOrdering`：
  无分区 AllTuples、有分区 ClusteredDistribution；节点内按分区键与窗口顺序组织输入。
- `sql/catalyst/.../windowExpressions.scala::RangeFrame/CumeDist/PercentRank`：peer 与完整
  partition 大小决定相对排名；CumeDist 在 Spark 使用 RANGE UP/CURRENT，DuckDB 无参数内排序
  时直接消费 peer 边界，因此 adapter 的规范 ROWS 帧不改变结果。
- `DataFrameWindowFunctionsSuite` 的 `rank functions in unspecific window` 与 RANGE 聚合案例。
  已读的 Spark 版本只提供 RowFrame/RangeFrame，不将 GROUPS/EXCLUDE 声称为 Spark 移植；
  这两项直接复用固定 DuckDB，PG 帧与权限仍由前端负责。

PG17.4 `windowfuncs.c::window_percent_rank_support`（288–319）和
`window_cume_dist_support`（371–402）将非聚合相对排名规范为 ROWS UP/CURRENT，
与无 frame 依赖的执行实现一致；前端读取的其他精确源码见集成记录。未运行上游回归，未全面验证窗口
spill、生产恢复或性能规模。

## 验证

规划合同覆盖 peer RANGE、GROUPS+EXCLUDE、逆序空 ROWS 排除、相对排名的全局完整域、
v11 owned WindowExpression、Task15 派发能力、恢复图 downgrade/伪造拒绝与 RANGE 偏移拒绝。
最终聚焦 runner 结果及网络/PG 案例见后续集成记录。

## 集成与验证制品

上一阶段提交为 `e4b8e58`，本批在该基线上继续；本记录随帧扩展实现一并提交，未推送。
保持固定 DuckDB2.0.0/PG17.4 的只读依赖安装，无依赖升级。
选定 native_fragment、native_fragment_network、pg_adapter、bound_plan、pg_native_query、
typed_execution、task_protocol、cluster_registry、worker_local_plan、module_boundaries：
覆盖值信封/帧映射、Task15兼容、Stage完整分区与真实Worker/PG交接，不扩大到全仓回归。

`--check-only` 报告已有构建配置过期，未作为产品失败；统一入口准备报告
`runs/test-runner/20261029T150857Z-eb6fad4a/report.json` 已编译/配置/注册成功。
最终十项报告 `runs/test-runner/20261029T150951Z-307c54a7/report.json`：9/10通过。
PG端到端（44.95秒）与网络均通过，native_fragment发现旧rank默认RANGE误标新能力，
属于能力兼容产品缺陷。按旧rank无EXCLUDE的frame独立性修复后，仅补验native_fragment与
native_fragment_network，报告 `runs/test-runner/20261029T151208Z-2ee24d33/report.json`：2/2通过，
原生规划0.97秒、网络25.01秒。十项选定检查均取得有效通过证据，无全仓回归结论。
其余成功证据复用：新frame/fractional判定与PG规范ROWS排名路径未改变，协议载体和组件无新改动。
网络新增21个帧/分数排名场景，保留先前22个窗口场景；PG新增对应帧、参数重绑定及错误边界。
文档本地链接与 diff 检查通过。未运行上游测试，未作生产多机、容量、spill及完整HA验收。


## 有类型RANGE偏移

基线 `b35c4f9`。Query17/Composition9保存数值offset和calendar值树，
master直接构造EXPR_PRECEDING_RANGE/EXPR_FOLLOWING_RANGE及原生表达式。
无typmod NUMERIC的偏移使用稳定nominal+规范十进制元数据，NULL/1.5/.125重绑不改变声明树；
真实DECIMAL精度由当前值确定，中间运算不强制nominal CAST，不以DOUBLE损失精度。
calendar复用有限值树并构造DuckDB INTERVAL和原生算术，不采用旧evaluate_calendar边界算法。
PG无限INTERVAL无内核表示，明确0A000拒绝；不以最大有限值替代。

实际读取固定DuckDB2 `bind_window_expression.cpp`、`window_range_info`、
`sql_export_window.cpp::ReconstructWindowFrame/RangeOffset`、`window_boundaries_state.cpp`及
BoundWindow codec：208/209端点、215/216 retained offset、217 order type、218/219 origins、220 order casts。
绑定后端点是ORDER值加减offset，且可能有CAST。WindowRangeCast/WindowRangeBoundary的Match仅是可用旁证：
RetainSQLRange仅保留绑定时常量，SQL exporter的保守还原失败不代表执行图无效。
Worker按实际ORDER字段身份、原生二元加减、offset的数值/INTERVAL及初始化期性质重验，
保留零偏移等于ORDER、typed NULL及全常量折叠端点；原生代数可改变算术符号，
负值由FindTypedRangeBound真实消费检查，不自行实现边界搜索或提前求值。
已读 `test_window_range.test_slow`、`test_negative_range.test`、`window_null_range`与range optimisation相关测试；
TSTZ新增项目oracle场景，不声称完整上游TSTZ窗口回归。

typed NULL按peer域，负值按原生实际消费报错；空输入/LIMIT0不强制提前初始化。
PG保留原显式calendar运算函数权限与缓存依赖；现检查器不捕获内部in_range OID，本批不扩大权限模型。
实际有界RANGE图要求格式13/Task20，沿完整HashWindow/Gather；旧Worker19在派发前拒绝。
准备 `runs/test-runner/20261029T174410Z-9d3e03e9/report.json` 通过。
首轮所选8项合同/执行与documentation报告 `runs/test-runner/20261029T174610Z-09c7e7b9/report.json` 中
bound_plan、pg_adapter、task_protocol、cluster_registry、module_boundaries及documentation通过，
执行项暴露把SQL导出origin当执行前提的问题。
诊断 `runs/test-runner/20261029T175113Z-2a7476d4/report.json` 明确typed NULL无origin/retained，
按上述实际绑定形状适配并补精确DECIMAL(12,3)/0.125 EXCLUDE TIES及伪造字段反例后，
native_fragment在 `runs/test-runner/20261029T180047Z-ee5feb83/report.json` 通过。
PG/网络补验 `runs/test-runner/20261029T180327Z-b13604f3/report.json` 中网络通过；
PG普通RANGE与numeric重绑通过，generic INTERVAL被默认Query walker绕过WindowClause上下文。
按PG17.4 `nodeFuncs.c` 的QTW_EXAMINE_SORTGROUP机制修正局部遍历（不全局开放INTERVAL），
最终PG `runs/test-runner/20261029T182216Z-d89b2104/report.json` 通过，92.75秒。
九项所选证据齐备；网络12例含分区/时间/混合窗口/重算，PG27例及numeric/interval各8组绑定，
跨Portal类型稳定、旧Worker拒绝及原权限保持。未扩大为全仓/生产容量验证。
