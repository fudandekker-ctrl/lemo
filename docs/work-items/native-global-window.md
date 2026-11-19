# 全局窗口的分布式执行

## 范围与机制

在 NativePlanningSession 中按函数、帧与求值证明选择分解，保留 DuckDB 的 Task 内执行边界，不改变一般 Window 的完整输入域校验。

- 整分区、可合并的聚合窗口由 `select_global_aggregate_window` 校验帧、顺序依赖、参数和状态资格，交出已绑定的原生聚合。Draft PP 构造器复用普通 Partial/Final 状态接口。部分聚合和标量配对引用同一个已求值的输入，最终标量沿现有 Cross Join 合同交接给每个原始分区。物理准备满足聚合和连接各自的分布要求，RDD 和 EP 落实读取映射。空输入仍输出零行，COUNT、FILTER、NULL 与结果类型由 DuckDB 保持。Spark v4.0.1 的整帧在完整窗口组上聚合一次并复用结果，cspark 以现有分布式状态聚合和标量配对实现同一语义。[Spark WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) · [Spark UnboundedWindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala)
- ROW_NUMBER、RANK、DENSE_RANK、PERCENT_RANK、CUME_DIST、正整常量 NTILE：显式 Local/Count/Prefix/Apply。排序窗口先完整 Range 分布，同一个首排序键的值进入同一个桶，完整 peer 元组不会跨桶。Local 保留原始数据和局部排名；Count 与 Apply 读取同一份 Local 物化；Prefix 仅汇总每分区的行数与 peer 组数。Draft PP 连接 Count → Prefix 和 Prefix → Apply，Draft 校验阶段身份和来源，公共物理准备按完整单分区与复制元数据要求插入 Gather 和 Broadcast，并继续严格校验这两条 Exchange 边。

`select_global_rank_window` 在构造 Draft PP 前校验排名函数、正整数 NTILE 常量和排序规格，交出已选窗口和函数描述。构造器据此冻结四个阶段规格。RDD 让 Apply 继承 Local 数据分区，并读取完整 Prefix 元数据，EP 沿该映射生成 Task。Spark v4.0.1 的 RankLike 在完整排序组内识别 peer 并更新排名。cspark 沿用现有的局部排名与分片摘要组合。[Spark RankLike](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) · [Spark WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala)

局部窗口、聚合、前缀与编号修正均是绑定后的 DuckDB 原生计划。固定内部摘要公式不重建业务 SQL，不新增 DuckDB 算子、聚合状态实现、逐行传输适配函数或恢复权威。计算类型和 Shuffle 存储类型沿用既有边界。排名不建立查询结果的交付顺序。

GlobalRank 独立物理规格冻结阶段、数据宽度、函数/NTILE 常量、完整排序键及计算类型。格式47/48 对应 Task58/59，空块外层能力取与计算能力的最大值，不能降级到 Task57；Worker 重建固定阶段模板并核对实际原生树、来源、表达式、回调、帧和类型。执行计划还校验摘要完整覆盖、分区身份、同一物化来源与 Range 顺序。阶段间禁止流水线融合，不准计算变体、表输出或部分文件范围读取。

有界 ROWS/GROUPS、CURRENT ROW 到 CURRENT ROW 的 RANGE 聚合/取值窗口、固定整数偏移 LAG/LEAD 新增逻辑分片重叠输入路径：全局唯一行位置与 NTILE 分片建立一次，按分片汇总最小/最大位置，只把帧所需的邻接行复制到对应逻辑分片。原生 Window 按 owner 完整 Hash 分区执行，完成后才剔除边界副本。ROWS 支持 NO OTHERS/CURRENT ROW 排除，peer 空间支持 GROUP/TIES；动态或非法偏移、未证明的 RANGE 帧、求值不稳定/可能抛错的参数仍保留原路径。唯一 tie-break 使用原生 create_sort_key，不用于传输编码。

LAG/LEAD 在无额外参数排序、无 NULL 跳过且参数纯净时，按 DuckDB `LeadLagIndex` 的行号/偏移/目标查找算法拆为分布式等值 Left Join。原始值/偏移/默认值先对同一物化源求值；Hugeint 目标位置运算避免中间整数溢出，仅在真实行域内转为 BIGINT。NULL 偏移直接输出 NULL，缺失目标使用默认值，目标值自身为 NULL 不误用默认值。固定及动态偏移使用同一机制；带未证明帧属性或可失败求值的情况保留原路径/有限帧路径，不新增 DuckDB 算子或函数。

FIRST_VALUE、LAST_VALUE、NTH_VALUE 的 `UNBOUNDED PRECEDING … UNBOUNDED FOLLOWING` 整帧复用上述同源编号与等值 Left Join 查找。目标位置分别为1、总行数和当前行的 N；不复制完整帧。NULL/非正/超出行域的 N 返回 NULL，目标行值为 NULL 时仍返回 NULL。保持与普通导航相同的纯净参数、排序键、无 IGNORE NULLS/参数内排序/排除规则门禁；其他帧仍由原有 Window 或已有有界路径处理。该补充已由本机双 Worker 的原生窗口场景核验，含动态/NULL/非正/极值位置和关闭全局窗口优化的回退；报告入口见[能力矩阵](../development/capabilities.md#物理计划的既有验证证据)。

具备原生状态导出/合并能力的累计/后缀聚合（UNBOUNDED PRECEDING 到 CURRENT ROW 或反向后缀）采用原生状态扫描：按唯一行位置或完整 peer 组导出原生聚合状态，owner 内以原生 combine_aggr Window 扫描，owner 摘要通过原生有序 combine_aggr 按坐标合并，只保留每分片一份状态，摘要前缀/后缀广播后由原生 combine/finalize 收尾，再按唯一位置/peer 身份与原数据分布式连接。ROWS 不混淆并列行位置；RANGE/GROUPS 不拆 peer。格式49、Task60 单独准入原生状态 Window，Worker 重新绑定 combine_aggr 并核对状态类型、直接输入、回调与 bind data；仍限 Single 或完整 HashWindow 域，旧格式不接纳状态 Window。

未证明边界求值域的 RANGE、状态能力不足的顺序敏感整分区聚合、不可合并整分区聚合、未证明的 NTILE 参数求值、键或其他求值形态保留原路径。DISTINCT 窗口聚合及 IGNORE NULLS 尚非当前 PG 前端支持面，不能归类为已有 SQL 的单机分布式缺口。特别是没有把普通全局 Window 的 Single 要求改成 RowLocal。未声称支持全局任意帧窗口，值域重叠、坐标定位与动态边界的精确范围见下节。

位置查找路径在 LP→Draft PP 由 `select_global_navigation_window` 核对函数、参数、帧和排序键，并把已通过的窗口规格交给构造器。构造器建立编号、位置计算和 LEFT JOIN，物理准备及 RDD 沿这些节点的公共合同落实分布与读取，EP 执行相应原生片段。未通过资格时继续检查已有有界帧等路径。Spark v4.0.1 的 WindowExecBase 对无分区键窗口声明 AllTuples，导航函数由独立 offset frame 求值。cspark 的分布式位置查找沿用现有 DuckDB 导航语义及 LEFT JOIN 实现。[WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) · [WindowEvaluatorFactoryBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactoryBase.scala)

## 无界聚合帧的排除与有序状态

`select_global_state_frame_window` 在构造 Draft PP 前检查完整消费、状态布局和帧端点。选择结果携带聚合模板、peer 坐标要求及可证明为空的残段。构造器据此生成有序状态扫描、必要的有限残段与位置连接。物理准备满足各节点的分布要求，RDD 和 EP 沿已选依赖交接。Spark v4.0.1 的窗口帧实现提供完整分区内的求值对照，cspark 的排除及有序状态合并沿用 DuckDB 子帧和现有分布式摘要合同。[Spark WindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala)

本批代码补充至少一端无界的聚合窗口 EXCLUDE CURRENT ROW / GROUP / TIES；边界沿既有 ROWS/GROUPS 动态坐标及数值/日历 RANGE 定位，完整 peer 边界与唯一行号分别使用。原生逐行聚合状态按左段、可选当前行、右段的顺序合并，不使用状态相减。无界段复用 owner 状态扫描及坐标等值查找；有限残段只对状态列使用已有有界原生 Window/重叠输入，能够静态证明为空的残段不构造窗口。大偏移可能扩大状态重叠输入，未增加任意阈值，也未证明性能收益。

显式排序的整帧、顺序敏感且具备完整状态能力的聚合复用同一路径。DuckDB `combine(source,target)` 将 source 并入 target，因此左右拼接必须使用 `combine(right,left)`；既有累计扫描的 owner 前缀拼接一并按此方向修正。原生 owner 摘要及局部扫描继续按坐标排序。空帧由原聚合的原生空输入结果收尾，COUNT 的非空属性沿 COALESCE 证明保留。新路径要求完整消费证明、纯净参数/FILTER、已准入排序键和原生状态布局；关闭状态或 Range 优化、有限消费或资格不足仍保留合法原路径。没有新增执行节点、协议、状态算法或恢复权威。

状态能力审查同时补齐原生 VARCHAR 状态列（例如字符串 MIN/MAX）的存储准入；引用原生列缓冲区及字符串堆，完整类型/构建身份仍由已有文件元数据校验。数值及已支持 STRUCT 状态沿原实现；资格由绑定后的完整状态类型、combine、成对导入/导出回调及列存储能力决定，不以聚合函数名替代证明。参数内 ORDER BY 的排序缓冲、DISTINCT 残留调用、LIST 等未支持状态布局和缺少回调的调用保留完整聚合。没有扩展公开聚合函数集合或添加逐值序列化回退。

实际读取固定 DuckDB v2.0.0 的 `window_segment_tree.cpp::WindowSegmentTreeLocalState::Evaluate/EvaluateLeaves/Combine`、`aggregate_export.cpp::AggregateStateCombine/CombineAggrBind`、`aggregate_state_serialization.cpp`，以及状态导出的 `test_state_export_string_agg.test`（验证 source/target 拼接方向）、`test_combine_aggr.test`、`minmax_export_state.test`、`test_state_export_struct.test`、`test_stddev_export_state.test`、`test_covar_export_state.test`、`bool_and_export_state.test`、`first_last_export_state.test` 和 `test_sorted_aggregate_state_types.test`。采用上游子帧有序拼接、原生状态及字符串所有权机制，分布式扫描仍沿本项目既有实现；未移植上游段树、排序缓冲或 spill。后续 BLOB 状态补充已读取 MIN/MAX 实现文件，范围与剩余布局核查见[聚合状态参考](../reference/aggregation.md#已有入口的标量状态布局核查)；不据此推断全部函数/类型组合都可导出。

**验证边界：本批仅实现与静态核对，按用户要求未构建、未运行项目或上游测试。** 已补后续 EXCLUDE、有序整帧、开关/有限消费、空输入/全 NULL、长字符串状态生命周期的回归夹具；下文旧报告验证的是此前制品，不覆盖本节新增改动。

## 坐标帧、偏移扫描与动态桶数

`select_global_cumulative_window` 在构造 Draft PP 前检查状态聚合资格、端点与消费范围，交出聚合模板、扫描方向和坐标信息。构造器按选中的规格建立局部状态扫描及跨分片摘要，把结果沿原坐标连接回原行。Prepared PP、RDD 和 EP 按各节点的分布及读取合同交接。Spark v4.0.1 在完整窗口组内执行无界前缀或后缀帧。cspark 在现有分区和全局摘要上组合 DuckDB 原生状态，保留正向与反向扫描各自的合并顺序。[Spark WindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala) · [Spark 窗口测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameWindowFunctionsSuite.scala)

位置帧复用同一物化输入的全局行号、dense peer 编号和现有 HashJoin。常量非负 ROWS/GROUPS 偏移先在 HUGEINT 域计算，再夹到有效坐标域，只有有效坐标转为 BIGINT 查找键；不以逐行序列化或复制整个帧实现。CURRENT ROW 的 RANGE 沿完整 peer 边界处理；带数值/日历偏移的 RANGE 和动态帧偏移按下文的有界重叠或无界坐标定位选择。

偏移累计/后缀帧沿原原生状态扫描形成各坐标的前缀/后缀结果，再按偏移目标坐标 Left Join 回原行。越过完整输入的边界按相应方向夹取；真正空帧以同一原生聚合的空输入结果收尾，不按函数名猜测 COUNT 的零或其他函数的 NULL。局部状态、owner 有序摘要、FILTER、combine/finalize 与原有状态 Window 格式保持，新增的是普通关系组合。

已有整帧导航和有界重叠策略保持优先；尚未覆盖的 FIRST/LAST/NTH_VALUE 位置帧转换为至多三个连续子区间，覆盖 NO OTHERS、CURRENT ROW、GROUP、TIES；GROUP/TIES 使用原 ORDER 的完整 peer 边界，不能把唯一行号当成 peer。按有效子区间长度选首、末或第 N 个位置，再复用原同源值查找；NULL、非正或帧外的 N 返回 NULL，命中 NULL 值不替换默认值。仅准入原有纯净参数和键，不将 IGNORE NULLS、函数参数内 ORDER BY 或未证明的动态帧一并开放。

动态 NTILE 复用全局编号和分区计数；参数先在同一物化生产者上求值；由于 NTILE 自身也可能对后续行报错，所有动态桶数分解都要求既有需求分析证明 Complete、无有限来源且不可跳过，未知或有限消费者保留原生求值位置。保留原生 NTILE 调用，以唯一行号作为 singleton 逻辑分区验证每行参数：NULL 产生 NULL，非正桶数由 DuckDB 原调用报错。随后使用与已有常量 NTILE 相同的商/余数分桶公式在原生 HUGEINT 表达式中计算全局桶号。空输入不执行参数校验；有限求值区域仍由已有 ClosedEvaluation 保护。动态/NULL/非法常量 NTILE 与普通排名按既有拆窗链分组，避免一个不满足常量排名合同的调用阻塞其他排名；恢复原输出列序。没有新增错误标量函数、Task 协议或恢复权威。

源码依据为固定 DuckDB v2.0.0 `window_boundaries_state.cpp::FrameBegin/FrameEnd` 的 ROWS/GROUPS 夹取及 peer 边界，`window_value_function.cpp::WindowFirstValueExecutor/WindowLastValueExecutor/WindowNthValueExecutor` 的子帧取值与空帧，`window_rownumber_function.cpp::WindowNtileExecutor::GetData` 的逐行参数校验、商/余数及 NULL 行为；对应 `test_empty_frames.test`、`test_ntile.test`，并对照 Spark v4.0.1 `DataFrameWindowFunctionsSuite` 的 offset frame、NULL 保留与 nth 越界测试。采用其坐标/子帧/原生计算语义；分布式分解仍是 cspark 已有状态扫描和位置查找的扩展，不声称直接移植了 Spark 的无分区窗口算法。未执行上游测试；本机功能核验及最终有限消费门禁的补验入口见下节，不承诺该多阶段方案对所有数据规模有性能收益。

`select_global_dynamic_ntile` 在构造 Draft PP 前检查完整消费、参数与公共窗口排序规格。构造器按已选规格接入全局编号、总行数和原生参数校验，然后计算每行桶号。准备、RDD 与 EP 沿各节点的分布和读取合同交接。Spark v4.0.1 的 NTILE 在分析阶段要求桶数可折叠，其 LIMIT 测试覆盖先计算窗口再截取的顺序。cspark 的动态桶数路径继续遵循 DuckDB 的逐行参数与错误语义。[Spark NTile](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) · [Spark 窗口测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameWindowFunctionsSuite.scala)

`select_global_framed_value_window` 在构造 Draft PP 前校验取值函数、帧端点、消费范围和排序规格，交出所选端点及 peer 坐标要求。构造器沿现有排除规则计算目标位置，再用 LEFT JOIN 查找同一输入的值。物理准备、RDD 和 EP 按各节点的普通分布和读取合同交接。Spark v4.0.1 的 NthValue 和对应窗口测试覆盖输入顺序、NULL 取值与位置边界，cspark 的位置分解继续遵循 DuckDB 的子帧语义。[Spark NthValue](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) · [Spark 窗口测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameWindowFunctionsSuite.scala)

## 动态有界帧与值域重叠

`select_global_bounded_window` 在构造 Draft PP 前校验帧和消费需求，产出坐标域、常量前后范围和动态偏移表达式。构造器按此结果生成分片摘要、重叠输入、按 owner 分组的原生 Window 及最终归属行过滤。物理准备按 Window 的完整分组要求补齐 Exchange，RDD 和 EP 逐分片交接完整帧输入。Spark v4.0.1 在完整窗口组内滑动帧，cspark 沿用现有分片扩展，由 DuckDB 对扩展后的组执行原生帧。[Spark WindowEvaluatorFactory](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactory.scala) · [Spark SlidingWindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala)

`build_global_bounded_window` 复用原有完整 owner 分区与边界重叠。有限 ROWS/GROUPS 的非恒定 BIGINT 偏移先在同源编号输入中求值，再按 owner 汇总前向/后向所需的最大范围；扩展后的原生 Window 保留原偏移、FILTER、帧和 exclusion，最后仅选 owner 原始坐标。偏移扩大以 HUGEINT 计算，不缩窄极值；负值或 NULL 不通过摘要替代校验，原始行始终进入其 owner，由原生 Window 保留 ROWS 的 NULL/负值错误、GROUPS 的 NULL 当前 peer 与负值错误。已有 v19 表达式字段在 ROWS/GROUPS 按当前输入作用域校验列引用，RANGE 仍保持原有无来源偏移限制；没有增加字段或 wire 版本，PG 对帧偏移不得引用当前行的语法限制保持不变。

有限 RANGE 的 Binder 已将数值或日历偏移转换为带类型的 ORDER +/- 表达式，并按 DESC 翻转算术。边界摘要复用这些原生表达式和排序键的最小/最大值包络，按值域补入边界行；NULL 排序键的 owner 同时取得完整 NULL peer。内部 owner 仍按全局 peer 坐标分段，原 ORDER、原边界、SQL RANGE 诊断元数据及 exclusion 交由 DuckDB 执行，不将时间区间换算为行数。包络可多取行，但不得漏掉 owner 任一行的帧成员。

两种补充都要求需求分析证明 Complete、无有限来源且不可跳过；边界和参数必须满足各自一致性/纯净门禁。有限消费者、未证明函数或比较域保留已有路径；无界端点采用下文坐标定位。RANGE 与导航、以及有界帧与排名混合时，不能直接共用重叠 Window；通过执行族拆分后分别选择已证明策略。该适配扩展既有重叠，不引入新执行阶段类型、Task I/O 编码或自有帧内核；大偏移可能复制大部分输入，尚无性能收益证明，也不宣称一般动态帧均已分布式。

源码依据为 DuckDB **v2.0.0** `bind_window_expression.cpp` 的 RANGE 类型统一与方向转换、`window_boundaries_state.cpp::FrameBegin/FrameEnd/FindTypedRangeBound` 的动态 ROWS/GROUPS、NULL、负值、RANGE peer 与查找边界；实际读取 `test_window_rows.test`、`test_window_groups.test_slow`、`test_window_range.test_slow`、`test_negative_range.test`。Spark **v4.0.1** `WindowExecBase.requiredChildDistribution` 仍要求完整组；本项目沿已有 owner 重叠建立局部完整帧，不声称移植 Spark 无分区窗口的全局切分。失败与补算继续由已有 Task/Shuffle 选中输出机制承担，没有改变状态权威或恢复语义。未执行上游套件。

本机三分区、双 Worker 验证由 `runs/test-runner/20261104T093748Z-57d61c2a/report.json` 的通过项承接：`native_global_window_halos` 22个场景覆盖动态 ROWS/GROUPS、NULL/负值错误、有界 RANGE 升降序/空帧/排除规则、关闭优化、有限消费及排名/导航混合回退；查询合同覆盖来源作用域、版本拒绝和往返，片段 codec、相关需求/错误、模块边界与文档检查通过。该报告的 PG 入口48个主场景通过，末端 COUNT LIMIT 0 夹具误用了 NTILE 的 Integer 类型断言；修正后 `runs/test-runner/20261104T094200Z-d76c9d94/report.json` 的 PG 窗口入口完整通过，含数值/日历 RANGE 及非法偏移/空消费对照。既有窗口和位置帧通过项复用 `runs/test-runner/20261104T093237Z-7c901753/report.json`；未将其中两个失败入口算作通过。没有性能或物理多机验证。

IGNORE NULLS 已对照 DuckDB **v2.0.0** `window_value_function.cpp` 的有效值 mask/子帧选择，以及 `test_ignore_nulls.test` 的 FIRST/LAST/NTH、LEAD/LAG、零偏移与全 NULL 行为。现有 `NativeQueryWindow` 没有此修饰字段，PG 入口也不接纳该语法；这属于前端/owned 协议准入缺口，不能删除 PP 门禁后宣称支持。需要单独确认协议与入口范围后再实施，当前保持拒绝。

## 无界偏移与混合调用

常量、动态 ROWS/GROUPS 和带值偏移 RANGE 共用目标坐标描述。动态偏移仅在 Complete、无有限来源且不可跳过的输出域内展开；ROW/GROUP 偏移须纯净，RANGE 边界须一致且非易变。原生 singleton COUNT Window 保留原边界表达式和 RANGE 诊断元数据，验证 ROWS 的 NULL/负值、GROUPS 的 NULL 当前 peer/负值和 RANGE 的非法边界；其 0/1 结果参与目标表达式，不另造错误函数。动态 GROUPS 的 NULL 在校验后映射为零偏移。有限消费者和未证明表达式保留原求值域。

累计/后缀聚合复用既有原生状态扫描，按动态目标坐标回接；FIRST/LAST/NTH_VALUE 复用既有子区间长度与位置查找。未命中的累计帧仍使用原生空聚合结果，取值窗口仍按 native NULL/非正/越界 N 语义处理。

RANGE 目标定位复用有序最近匹配的语义：同源数据输出排序键和 peer 坐标，边界请求输出原生类型的边界键和唯一行身份；二者 UNION ALL 后按键及事件先后排序，inclusive MAX 前缀或 MIN 后缀给出最近 peer 坐标，再以唯一行身份等值回接。仅合并键/坐标/请求身份，不复制各行的整个无界帧，不使用全体行两两比较。排序、坐标扫描、聚合状态和 Join 全由已有原生片段及分布式节点承担；没有新增 ASOF 节点、协议或帧内核。RANGE 的 NULL 边界按原排序键定位当前 peer，超出输入域映射为空帧；DESC、数值与日历类型继续使用 Binder 的原生边界表达式。

同规格调用先物化共享键，再按既有拆窗链细分执行族，恢复原输出槽顺序；不同规格仍先拆开后分别准备键，不能以第一套排序覆盖其他规格。有界重叠本来能共同执行的聚合/取值调用保持合并；排名、导航与聚合/取值需要不同策略时才拆开。参数和键要求纯净，可能抛错的边界仅在完整消费证明下准入；排名和导航忽略的帧属性，只有表达式本身无失败/易变风险时才能省去求值。未证明调用不因共组而放松门禁。

源码依据仍是 DuckDB **v2.0.0** `window_boundaries_state.cpp::FrameBegin/FrameEnd/FindTypedRangeBound`、`window_value_function.cpp` 与对应 ROWS/GROUPS/RANGE/负值用例；补充实际读取 `physical_asof_join.cpp::AsOfProbeBuffer::ResolveJoin` 的有序 inclusive 最近匹配、空侧处理，以及 `test/sql/join/asof/test_asof_join.test` 的严格/非严格比较和时间值。采用最近边界匹配语义，适配为已有排序/状态扫描组合，未移植原生 ASOF 的迭代器、索引或 spill。另读取 `window_executor.cpp` 对边界表达式的注册及 `window_rank_function.cpp` 的排名边界需求，不能仅因排名忽略帧就删掉可能失败的表达式。Spark **v4.0.1** 普通 Window 的完整组要求不变；本项目仅扩展已建立的显式分解。不改变恢复权威，不声明性能收益。

统一验证范围为18项，首轮 `runs/test-runner/20261104T101450Z-0e270bd4/report.json` 的通过项涵盖既有窗口、位置窗口、GroupingSets/原生子查询、分布合同和片段 codec；其中3个失败入口不作为通过证据。共享键先准备再拆分、排名非空保证及相关门禁修正后，`runs/test-runner/20261104T102443Z-0a12ee52/report.json` 的11项检查全部通过，包括 PG 全局窗口54个主场景、分区窗口、分布式子查询17个场景（含下游聚合、窗口、DISTINCT、UNION/INTERSECT）、有界/无界窗口、公开边界、需求、错误及模块/文档检查。最终单行 NULL/负值和空消费夹具由 `runs/test-runner/20261104T103218Z-13513817/report.json` 的两项补验通过：动态无界和 RANGE 无界各14个场景。证明范围为本机双 Worker、三分区功能及结构，不外推为所有 SQL、物理多机或性能验收。

有限帧语法不改变排名函数的完整分区语义。重叠分片路径只接纳聚合、FIRST_VALUE/LAST_VALUE/NTH_VALUE 及已证明的 LAG/LEAD；带帧偏移而未满足 GlobalRank 准入的排名窗口保留现有完整输入路径，不按 owner 重启排名，也不把 peer 排序改为唯一行号。回归场景对有限 ROWS 帧的 RANK/DENSE_RANK/PERCENT_RANK/CUME_DIST 比较完整结果，包含重复值、NULL、空输入和全 NULL 输入。

## 实际检查的上游依据

DuckDB **v2.0.0**，本地固定源包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/function/window/window_rank_function.cpp` 与 `window_rownumber_function.cpp`：peer、rank、dense_rank、percent_rank、cume_dist、NTILE 的编号语义；浮点转换顺序与整数除法/余数桶分配均保留。
- `src/function/window/window_aggregate_function.cpp`、`window_aggregate_states.cpp`、`window_segment_tree.cpp`：整分区常量聚合与帧状态由原生窗口实现负责。
- `src/function/aggregate/sorted_aggregate_function.cpp::FunctionBinder::BindSortedAggregate` 与 `window_segment_tree.cpp::WindowSegmentTreePart`：原生有序聚合与 order-sensitive 左右段状态合并。owner 摘要由已完整合并的坐标状态按原坐标排序生成，不能任意合并来自不同文件的 order-sensitive owner 部分状态。
- `src/function/scalar/system/aggregate_export.cpp`：原生状态导出、合并与最终化；BoundWindow 序列化没有可直接借用的 EXPORT_STATE 模式恢复，因而不向窗口内核强塞该模式。
- `src/function/window/window_value_function.cpp::LeadLagIndex`：固定正/负偏移与溢出饱和处理；`src/function/scalar/create_sort_key.cpp::CreateSortKeyBind`：完整多列排序修饰和原生有序键；`test/sql/window/test_window_rows.test` 的有限 ROWS 边界。
- `src/common/types.cpp::LogicalType::WithExtensionInfo` 与 `src/include/duckdb/common/extension_type_info.hpp`：扩展属性是无序映射。类型身份对这些属性执行确定顺序重建后仍使用原生序列化，完整保留 modifiers/属性，并验证原生类型等价，避免 Copy/Deserialize 的属性排列变化误报类型不同；不跳过比较或存储校验。
- 补充核对 `window_value_function.cpp::WindowNthValueExecutor::GetData` 的 NULL/非正/越界位置和 first/last 的完整帧取值；Spark v4.0.1 `DataFrameWindowFunctionsSuite` 的 nth_value 默认 NULL 保留、offset frame 和越界场景。复用现有分布式位置查找，不迁入 IGNORE NULLS 或节点内索引树。
- `src/planner/expression/bound_window_expression.cpp`：完整 Window 规格与 Copy/Equals。
- `test/sql/window/test_rank.test`、`test_dense_rank.test`、`test_rank_orderby.test`、`test_ntile.test`、`test_empty_frames.test`、`test_window_constant_aggregate.test`。

Spark **v4.0.1** 官方源文件：

- [WindowExecBase.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala)：无 partitionSpec 仍为 AllTuples，不能据此声称普通 Window 已有通用分布式算法。
- [ZippedWithIndexRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ZippedWithIndexRDD.scala) 与 `RDDSuite.scala` 的 zipWithIndex 测试：按分区计数、前缀索引与分区内编号。
- `WindowGroupLimitExec.scala` 的 Partial/Final 与 `DataFrameWindowFunctionsSuite.scala` 排名、NTILE、完整帧测试。固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `InferWindowGroupLimit::apply/isExpandingWindow` 及 SPARK-45543 同帧/整分区函数反例要求：仅在资格证明允许时先裁候选，再求最终窗口。cspark 的全局 `GlobalRank` 专用路径同样在 Range 交换前消费已选局部候选；不放宽函数/帧/大小依赖门禁。关闭 WindowGroupLimit 时仍可采用 GlobalRank 分解；关闭 GlobalRank 时普通 Window 仍可消费局部候选。两条路径均未使用时，普通 Window 的多分区原始行 Gather 受下文 Stage 前校验约束。`native_window_group_limit` 核对局部候选实际存在、协议与双 Worker 行袋；不迁移 Spark 的逐行迭代器，也不声称消除候选本地窗口计算成本。

采用原生聚合状态语义及分区计数前缀机制；将排名适配为本项目 Range 文件 Exchange 和显式摘要阶段。Spark 普通 Window 并未提供本项目整条排名分解实现；不能称为直接移植。没有运行上游测试，也未审查其完整 spill、故障恢复与所有窗口函数。

## 有限消费窗口的物理校验

普通无分区键窗口仍声明完整输入域。有限消费者下，能证明合法的 Range、前缀或状态分解继续由原有构造器选择。原生规划会话用已有的求值需求识别保留的普通 Window，并从单输入或多输入 ClosedEvaluation 的原生体识别 LIMIT 下的全局窗口。分区确定后，仅在已识别的完整执行路径会把多个物理生产分区的原始行送入同一个 Task 时拒绝。来源证明沿 Scan、行局部 Projection/Filter 和 UNION ALL，连续窗口保留输入行域。混合 UNION ALL 按 RDD 的拼接或对齐方式核对源分区下界，常量分支和已局部归约的输入不增加原始行分区证据。

对于闭合区域内的 `MATERIALIZED CTE`，从有限消费者沿绑定的 `LogicalCTERef` 进入其可见的生产者。窗口子树中实际使用的输入代理映射到 Prepared PP 的对应端口。原始行证明可穿过只转发原分区的 `SharedRead` 和 `SharedBoundary`，同一物化生产者被多次读取时只计算一次分区来源，遇到聚合等归约算子停止。DuckDB v2.0.0 的 `bind_cte_node.cpp` 和 `test_materialized_cte.test` 提供绑定身份、作用域和有限消费对照。

Stage 编译继续接收已选并校验的物理计划，Worker 的 DuckDB 原生窗口、求值和内存职责沿用既有接口。

Spark v4.0.1 的 [WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala#L32) 与 Doris 3.0.3-rc01 的 [LogicalWindowToPhysicalWindow](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalWindowToPhysicalWindow.java#L138) 分别以 AllTuples 或 Gather 声明无分区键窗口的完整输入。Spark 的 [InferWindowGroupLimit](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InferWindowGroupLimit.scala#L48) 排除依赖总行数的窗口，SPARK-45543 测试覆盖同一节点包含完整帧函数的反例。Doris 的 [LogicalWindow](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/trees/plans/logical/LogicalWindow.java#L185) 限定 PartitionTopN 的函数与帧，[回归用例](https://github.com/apache/doris/blob/3.0.3-rc01/regression-test/suites/query_p0/sql_functions/window_functions/test_partition_topn.groovy#L59) 验证按分区的 row_number 条件。cspark 采用输入分布合同及单独的优化准入。对于无法使用既有分布式路径的有限消费形状，cspark 在已证明会集中多分区原始行时返回规划错误，上游普通窗口会执行完整域计划。cspark 也对普通无分区键的 Window 后备执行 [Stage 前校验](../design/physical-plan.md#stage-生成前的单任务检查)，沿已识别的单输入链证明实际多生产分区的 Gather 集中原始行时拒绝。一个目标桶仍可能接收多个生产分区。

Spark 的 NTILE 桶数在分析时要求可折叠。DuckDB v2.0.0 的 `WindowNtileExecutor::GetData` 则在输出批次按行检查动态桶数。SQL LIMIT 在缺少终端 ORDER BY 时允许任意结果子集，后段非法桶数是否在 LIMIT 结束前被某个并行批次评估也受调度影响。验证以规划域、匹配配置下的原生错误及可比较的结果为准。上游源码和测试已核对，未运行上游测试套件。

## 验证

原生验证按 `native_global_windows`、`native_global_window_positions` 与 `native_global_window_halos` 分开登记，复用同一双 Worker 夹具，分别拥有既有窗口、坐标位置与有界重叠场景；另有 `native_global_window_dynamic_tails` 与 `native_global_window_range_tails` 分别拥有无界动态/值域坐标场景；五个入口均保留120秒期限和既有输入规模。PG 正式入口仍由 `pg_global_windows` 承接。拆分只分开行为集合，不删除旧场景、不增加超时或复用旧结果冒充本批运行。

本批代码在三分区、双 Worker 环境对照固定 DuckDB，未运行性能或上游完整套件，迭代期间没有同步主线。

偏移扫描、取值子帧和动态 NTILE 的批量报告 `runs/test-runner/20261104T083917Z-618769ae/report.json` 中，PG 42个主场景及原生错误/有限空消费对照、既有原生窗口、新增位置窗口、模块边界和文档检查均通过。此前更广的物理合同、聚合状态、需求、错误、排序及开关检查见 `runs/test-runner/20261104T081244Z-28ec3a99/report.json` 的通过项；该报告中两个窗口失败不作为通过证据。最终动态 NTILE 有限消费门禁、恢复既有窗口策略优先级及相关需求/错误路径由 `runs/test-runner/20261104T085144Z-2c5b04f1/report.json` 的3项聚焦检查补验通过；新增位置窗口共20个场景。

- `20261104T065124Z-564e92f3`：PG 全局窗口33个场景、模块边界与文档检查通过。覆盖有限 ROWS、空帧、排除当前行、GROUPS/TIES、当前 RANGE peer、SUM/COUNT/FILTER 前缀、MIN/MAX 后缀、AVG 与 GROUPS 后缀、固定/动态/NULL/负/零导航偏移及默认值，并实际检查分布式阶段能力，不只比较单机结果。
- `20261104T064858Z-ac774392`：原生窗口27个场景及 PG 窗口通过，含原始排名、空输入/全 NULL、有限帧与原生状态前缀/后缀；状态 Window 叶子精确展开检查两阶段、Task60 与旧格式拒绝。最终导航查找路径由上一份 PG 报告覆盖。
- `20261104T064048Z-86042a1f`：native_state_codec、Task 协议及原生窗口通过。状态类型复制/反序列化身份保持、不同函数属性不得共享身份；状态 Window 的文本/protobuf/不可变快照往返、sparse 包装、能力降级拒绝通过。该报告中 PG 停在融合后格式的测试断言，已按实际 Task 能力修正，并由后续 PG 执行报告补齐。
- `20261104T064323Z-39ed3dc0`：原生聚合状态、片段 codec、typed_execution 与模块边界通过，覆盖规范化类型身份的已有交互；PG 的 order-sensitive AVG 准入缺口随后由原生有序 owner 摘要修复并补验。
- `20261104T063045Z-34923e95`：Registry、Worker Shuffle、物理/分布合同与序列场景通过，复用这些不受后续 Window 内部构造影响的证据。序列含固定范围、投影 seed、表达式 seed、负步长、空/NULL、ordinality、极值端点、聚合消费者与双 Worker 执行。

初次验证的用例问题（公开 SUM 收尾、PG 不接纳列运算的序列参数、融合后的格式断言）和状态身份顺序/owner 摘要顺序问题均已修正；新增类型身份夹具的编译错误在运行前修复。没有通过扩大 wire 输入数或放松 Window 完整域校验消除失败。

当前并未证明全局任意帧或任意可失败/易变参数的改写；动态 NTILE 的可失败参数仅在上述完整求值域门禁内准入。常量位置帧的偏移扫描、取值子帧与动态 NTILE 的实现和证据边界见上节。已支持 SQL 的剩余形态保留原合法路径；前端尚未支持的 DISTINCT/IGNORE NULLS 窗口另行归类。
