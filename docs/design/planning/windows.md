# 全局窗口分解合同

本页维护全局窗口的分解资格、原生计算与输入域合同；普通 Window 的完整输入要求保持不变。概览见[算子合同](operators.md#全局窗口的可合并聚合与排名)，实现与验证状态见[能力矩阵](../../development/capabilities.md)，上游对照见[源码分析](../../work-items/native-global-window.md)。

## 范围与机制

- 整分区、可合并的聚合窗口按分解资格校验帧、顺序依赖、参数和状态资格，交出已绑定的原生聚合。Draft PP 构造器复用普通 Partial/Final 状态接口。部分聚合和标量配对引用同一个已求值的输入，最终标量沿现有 Cross Join 合同交接给每个原始分区。物理准备满足聚合和连接各自的分布要求，RDD 和 EP 落实读取映射。空输入仍输出零行，COUNT、FILTER、NULL 与结果类型由 DuckDB 保持。Spark v4.0.1 的整帧在完整窗口组上聚合一次并复用结果，Lemo 以现有分布式状态聚合和标量配对实现同一语义。[Spark WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) · [Spark UnboundedWindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala)
- ROW_NUMBER、RANK、DENSE_RANK、PERCENT_RANK、CUME_DIST、正整常量 NTILE：显式 Local/Count/Prefix/Apply。排序窗口按完整排序元组建立 Range 分布，完整 peer 元组不会跨桶；首排序键相同、后续键不同的行可以进入不同桶。Local 保留原始数据和局部排名；Count 与 Apply 读取同一份 Local 物化；Prefix 仅汇总每分区的行数与 peer 组数，再广播。

排名分解在构造 Draft PP 前校验排名函数、正整数 NTILE 常量和排序规格，交出已选窗口和函数描述。构造器据此冻结四个阶段规格。RDD 让 Apply 继承 Local 数据分区，并读取完整 Prefix 元数据，EP 沿该映射生成 Task。Spark v4.0.1 的 RankLike 在完整排序组内识别 peer 并更新排名。Lemo 沿用现有的局部排名与分片摘要组合。[Spark RankLike](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) · [Spark WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala)

局部窗口、聚合、前缀与编号修正均是绑定后的 DuckDB 原生计划。固定内部摘要公式不重建业务 SQL，不新增 DuckDB 算子、聚合状态实现、逐行传输适配函数或恢复权威。计算类型和 Shuffle 存储类型沿用既有边界。排名不建立查询结果的交付顺序。

GlobalRank 独立物理规格冻结阶段、数据宽度、函数/NTILE 常量、完整排序键及计算类型。格式47/48 对应 Task58/59，空块外层能力取与计算能力的最大值，不能降级到 Task57；Worker 重建固定阶段模板并核对实际原生树、来源、表达式、回调、帧和类型。执行计划还校验摘要完整覆盖、分区身份、同一物化来源与 Range 顺序。阶段间禁止流水线融合，不准计算变体、表输出或部分文件范围读取。

PG/Spark 入口的普通无分区窗口由 `complete_window_parent_scope` 校验完整单分区。对已绑定的正整数常量 NTILE，当窗口子树通过固定扫描、确定性投影和过滤或 Union 提供可重复采样的输入时，原生读规划可将 Spark 为该窗口插入的 Single Shuffle 替换为实际的 Range Shuffle。Local 的同一份物化结果交给 Count 和 Apply，Prefix 完整读取分区摘要并供 Apply 复用。阶段沿现有 Spark 计划、RDD 生产链和 Worker 协议执行。

GlobalRank Local 的现有执行计划校验要求多分区输入来自具有完整输出键证明的 Range Sort。当前 Spark 固定边界的 Range map 在 Shuffle 输出端按原生比较键分桶。与该路径集成时，Local 必须能从实际读取证明完整键类型、方向和 NULL 顺序，证明每个分区只读取对应的完整桶，并维持桶序与分区编号一致。仅有 Range Exchange 或分区数量相等不足以证明上述条件。

固定边界的 Range writer 直接写入目标桶；旧 Range Sort 片段则要求输入带有 Range Route 产生的末尾隐藏桶列。接入固定边界路径时，以已校验的 writer 分桶程序及每桶的完整 Shuffle 读取为依据。Local 自身的 DuckDB 窗口负责桶内排序。Count 即使遇到空桶也须产生一行摘要，Prefix 对全部桶生成累计行数，并向 Apply 提供同一全局总行数。

常量 NTILE 的阶段编码以原 Window 为依据。窗口内的所有调用须为已经绑定的正整数 NTILE，并共享直接输入排序键及标准排名帧。Local、Count、Apply 逐键核对原生绑定后的槽位、类型、方向和 NULL 顺序。Prefix 只读取摘要，保持无排序键的阶段合同。

显式选择分阶段 NTILE 的 WindowExec 要求有序分区，输出只声明实际分区数量。RDD 绑定验证全局 Sort 对应的固定 Range Shuffle、每个完整桶与对应分区的一对一映射，并拒绝截断过的 WindowGroupLimit 输入。普通 Window 编译入口拒绝这一执行模式，四阶段执行图负责生成片段。

有界 ROWS/GROUPS、CURRENT ROW 到 CURRENT ROW 的 RANGE 聚合/取值窗口、固定整数偏移 LAG/LEAD 可采用逻辑分片重叠输入路径：全局唯一行位置与 NTILE 分片建立一次，按分片汇总最小/最大位置，只把帧所需的邻接行复制到对应逻辑分片。原生 Window 按 owner 完整 Hash 分区执行，完成后才剔除边界副本。复制原生 Window 表达式时，按输入槽一次映射原始列引用，保留连接两侧的列身份。ROWS 支持 NO OTHERS/CURRENT ROW 排除，peer 空间支持 GROUP/TIES；动态或非法偏移、未证明的 RANGE 帧、求值不稳定/可能抛错的参数仍保留原路径。唯一 tie-break 使用原生 create_sort_key，不用于传输编码。

LAG/LEAD 在无额外参数排序、无 NULL 跳过且参数纯净时，按 DuckDB `LeadLagIndex` 的行号/偏移/目标查找算法拆为分布式等值 Left Join。原始值/偏移/默认值先对同一物化源求值。跨 Binder 复制参数时，每个原始列引用按输入槽映射一次，保留外连接两侧各自的列身份。Hugeint 目标位置运算避免中间整数溢出，仅在真实行域内转为 BIGINT。NULL 偏移直接输出 NULL，缺失目标使用默认值，目标值自身为 NULL 不误用默认值。固定及动态偏移使用同一机制；带未证明帧属性或可失败求值的情况保留原路径/有限帧路径，不新增 DuckDB 算子或函数。

PG/Spark 入口对固定域之外的 LAG、LEAD 和 NTH_VALUE 保留 `BoundValueWindow` 的逐行控制和值参数，由 DuckDB v2.0.0 的对应原生窗口函数在完整窗口输入上求值。编译时验证实际内核、参数类型和帧，片段恢复时再次验证内核与类型。NULL 控制、目标行和默认值依照 DuckDB 的窗口求值规则处理。该路径不参加 WindowGroupLimit，也不改变固定控制走标准窗口的路径。

PG/Spark 的固定 NULL ROWS 边界保留 PRECEDING 或 FOLLOWING 方向和 BIGINT NULL。消费边界的 DuckDB 窗口报出对应错误，忽略边界的固定导航函数可保留原结果。带缩放的日历 RANGE 将已绑定的 INTERVAL 算术留在边界表达式内，由窗口初始化求值。其乘除重用 DuckDB v2.0.0 的原生签名，保留除零和空结果的消费语义。

FIRST_VALUE、LAST_VALUE、NTH_VALUE 的 `UNBOUNDED PRECEDING … UNBOUNDED FOLLOWING` 整帧复用上述同源编号与等值 Left Join 查找。目标位置分别为1、总行数和当前行的 N；不复制完整帧。NULL/非正/超出行域的 N 返回 NULL，目标行值为 NULL 时仍返回 NULL。保持与普通导航相同的纯净参数、排序键、无 IGNORE NULLS/参数内排序/排除规则门禁；其他帧仍由原有 Window 或已有有界路径处理。验证状态见[能力矩阵](../../development/capabilities.md#验证边界)。

具备原生状态导出/合并能力的累计/后缀聚合（UNBOUNDED PRECEDING 到 CURRENT ROW 或反向后缀）采用原生状态扫描：按原输入槽一次映射聚合参数与 FILTER 的列引用，再按唯一行位置或完整 peer 组导出原生聚合状态，owner 内以原生 combine_aggr Window 扫描，owner 摘要通过原生有序 combine_aggr 按坐标合并，只保留每分片一份状态，摘要前缀/后缀广播后由原生 combine/finalize 收尾，再按唯一位置/peer 身份与原数据分布式连接。ROWS 不混淆并列行位置；RANGE/GROUPS 不拆 peer。格式49、Task60 单独准入原生状态 Window，Worker 重新绑定 combine_aggr 并核对状态类型、直接输入、回调与 bind data；仍限 Single 或完整 HashWindow 域，旧格式不接纳状态 Window。

未证明边界求值域的 RANGE、状态能力不足的顺序敏感整分区聚合、不可合并整分区聚合、未证明的 NTILE 参数求值、键或其他求值形态保留原路径。DISTINCT 窗口聚合及 IGNORE NULLS 尚非当前 PG 前端支持面，不能归类为已有 SQL 的单机分布式缺口。特别是没有把普通全局 Window 的 Single 要求改成 RowLocal。未声称支持全局任意帧窗口，值域重叠、坐标定位与动态边界的精确范围见下节。

位置查找路径在 LP→Draft PP 核对函数、参数、帧和排序键，并把已通过的窗口规格交给构造器。构造器建立编号、位置计算和 LEFT JOIN，物理准备及 RDD 沿这些节点的公共合同落实分布与读取，EP 执行相应原生片段。未通过资格时继续检查已有有界帧等路径。Spark v4.0.1 的 WindowExecBase 对无分区键窗口声明 AllTuples，导航函数由独立 offset frame 求值。Lemo 的分布式位置查找沿用现有 DuckDB 导航语义及 LEFT JOIN 实现。[WindowExecBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) · [WindowEvaluatorFactoryBase](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactoryBase.scala)

## 无界聚合帧的排除与有序状态

无界状态帧分解在构造 Draft PP 前检查完整消费、状态布局和帧端点。选择结果携带聚合模板、peer 坐标要求及可证明为空的残段。构造器据此生成有序状态扫描、必要的有限残段与位置连接。物理准备满足各节点的分布要求，RDD 和 EP 沿已选依赖交接。Spark v4.0.1 的窗口帧实现提供完整分区内的求值对照，Lemo 的排除及有序状态合并沿用 DuckDB 子帧和现有分布式摘要合同。[Spark WindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala)

当前分解支持至少一端无界的聚合窗口 EXCLUDE CURRENT ROW / GROUP / TIES；边界沿既有 ROWS/GROUPS 动态坐标及数值/日历 RANGE 定位，完整 peer 边界与唯一行号分别使用。原生逐行聚合状态按左段、可选当前行、右段的顺序合并，不使用状态相减。无界段复用 owner 状态扫描及坐标等值查找；有限残段只对状态列使用已有有界原生 Window/重叠输入，能够静态证明为空的残段不构造窗口。大偏移可能扩大状态重叠输入，未增加任意阈值，也未证明性能收益。

显式排序的整帧、顺序敏感且具备完整状态能力的聚合复用同一路径。DuckDB `combine(source,target)` 将 source 并入 target，因此左右拼接必须使用 `combine(right,left)`；既有累计扫描的 owner 前缀拼接一并按此方向修正。原生 owner 摘要及局部扫描继续按坐标排序。空帧由原聚合的原生空输入结果收尾，COUNT 的非空属性沿 COALESCE 证明保留。新路径要求完整消费证明、纯净参数/FILTER、已准入排序键和原生状态布局；关闭状态或 Range 优化、有限消费或资格不足仍保留合法原路径。没有新增执行节点、协议、状态算法或恢复权威。

状态能力审查同时补齐原生 VARCHAR 状态列（例如字符串 MIN/MAX）的存储准入；引用原生列缓冲区及字符串堆，完整类型/构建身份仍由已有文件元数据校验。数值及已支持 STRUCT 状态沿原实现；资格由绑定后的完整状态类型、combine、成对导入/导出回调及列存储能力决定，不以聚合函数名替代证明。参数内 ORDER BY 的排序缓冲、DISTINCT 残留调用、LIST 等未支持状态布局和缺少回调的调用保留完整聚合。没有扩展公开聚合函数集合或添加逐值序列化回退。

## 坐标帧、偏移扫描与动态桶数

累计状态分解在构造 Draft PP 前检查状态聚合资格、端点与消费范围，交出聚合模板、扫描方向和坐标信息。构造器按选中的规格建立局部状态扫描及跨分片摘要，把结果沿原坐标连接回原行。Prepared PP、RDD 和 EP 按各节点的分布及读取合同交接。Spark v4.0.1 在完整窗口组内执行无界前缀或后缀帧。Lemo 在现有分区和全局摘要上组合 DuckDB 原生状态，保留正向与反向扫描各自的合并顺序。[Spark WindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala) · [Spark 窗口测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameWindowFunctionsSuite.scala)

位置帧复用同一物化输入的全局行号、dense peer 编号和现有 HashJoin。常量非负 ROWS/GROUPS 偏移先在 HUGEINT 域计算，再夹到有效坐标域，只有有效坐标转为 BIGINT 查找键；不以逐行序列化或复制整个帧实现。CURRENT ROW 的 RANGE 沿完整 peer 边界处理；带数值/日历偏移的 RANGE 和动态帧偏移按下文的有界重叠或无界坐标定位选择。

偏移累计/后缀帧沿原原生状态扫描形成各坐标的前缀/后缀结果，再按偏移目标坐标 Left Join 回原行。越过完整输入的边界按相应方向夹取；真正空帧以同一原生聚合的空输入结果收尾，不按函数名猜测 COUNT 的零或其他函数的 NULL。局部状态、owner 有序摘要、FILTER、combine/finalize 与原有状态 Window 格式保持，新增的是普通关系组合。

已有整帧导航和有界重叠策略保持优先；尚未覆盖的 FIRST/LAST/NTH_VALUE 位置帧转换为至多三个连续子区间，覆盖 NO OTHERS、CURRENT ROW、GROUP、TIES；GROUP/TIES 使用原 ORDER 的完整 peer 边界，不能把唯一行号当成 peer。按有效子区间长度选首、末或第 N 个位置，再复用原同源值查找；NULL、非正或帧外的 N 返回 NULL，命中 NULL 值不替换默认值。仅准入原有纯净参数和键，不将 IGNORE NULLS、函数参数内 ORDER BY 或未证明的动态帧一并开放。

动态 NTILE 复用全局编号和分区计数；参数先在同一物化生产者上求值；由于 NTILE 自身也可能对后续行报错，所有动态桶数分解都要求既有需求分析证明 Complete、无有限来源且不可跳过，未知或有限消费者保留原生求值位置。保留原生 NTILE 调用，以唯一行号作为 singleton 逻辑分区验证每行参数：NULL 产生 NULL，非正桶数由 DuckDB 原调用报错。随后使用与已有常量 NTILE 相同的商/余数分桶公式在原生 HUGEINT 表达式中计算全局桶号。空输入不执行参数校验；有限求值区域仍由已有 ClosedEvaluation 保护。动态/NULL/非法常量 NTILE 与普通排名按既有拆窗链分组，避免一个不满足常量排名合同的调用阻塞其他排名；恢复原输出列序。没有新增错误标量函数、Task 协议或恢复权威。

动态 NTILE 分解在构造 Draft PP 前检查完整消费、参数与公共窗口排序规格。构造器按已选规格接入全局编号、总行数和原生参数校验，然后计算每行桶号。准备、RDD 与 EP 沿各节点的分布和读取合同交接。Spark v4.0.1 的 NTILE 在分析阶段要求桶数可折叠，其 LIMIT 测试覆盖先计算窗口再截取的顺序。Lemo 的动态桶数路径继续遵循 DuckDB 的逐行参数与错误语义。[Spark NTile](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) · [Spark 窗口测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameWindowFunctionsSuite.scala)

位置取值分解在构造 Draft PP 前校验取值函数、帧端点、消费范围和排序规格，交出所选端点及 peer 坐标要求。构造器沿现有排除规则计算目标位置，再用 LEFT JOIN 查找同一输入的值。物理准备、RDD 和 EP 按各节点的普通分布和读取合同交接。Spark v4.0.1 的 NthValue 和对应窗口测试覆盖输入顺序、NULL 取值与位置边界，Lemo 的位置分解继续遵循 DuckDB 的子帧语义。[Spark NthValue](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) · [Spark 窗口测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameWindowFunctionsSuite.scala)

## 动态有界帧与值域重叠

有界重叠分解在构造 Draft PP 前校验帧和消费需求，产出坐标域、常量前后范围和动态偏移表达式。构造器按此结果生成分片摘要、重叠输入、按 owner 分组的原生 Window 及最终归属行过滤。物理准备按 Window 的完整分组要求补齐 Exchange，RDD 和 EP 逐分片交接完整帧输入。Spark v4.0.1 在完整窗口组内滑动帧，Lemo 沿用现有分片扩展，由 DuckDB 对扩展后的组执行原生帧。[Spark WindowEvaluatorFactory](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactory.scala) · [Spark SlidingWindowFunctionFrame](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala)

有界重叠路径复用原有完整 owner 分区与边界重叠。有限 ROWS/GROUPS 的非恒定 BIGINT 偏移先在同源编号输入中求值，再按 owner 汇总前向/后向所需的最大范围；扩展后的原生 Window 保留原偏移、FILTER、帧和 exclusion，最后仅选 owner 原始坐标。偏移扩大以 HUGEINT 计算，不缩窄极值；负值或 NULL 不通过摘要替代校验，原始行始终进入其 owner，由原生 Window 保留 ROWS 的 NULL/负值错误、GROUPS 的 NULL 当前 peer 与负值错误。现行表达式字段在 ROWS/GROUPS 按当前输入作用域校验列引用，RANGE 仍保持原有无来源偏移限制；没有增加字段或 wire 版本，PG 对帧偏移不得引用当前行的语法限制保持不变。

有限 RANGE 的 Binder 已将数值或日历偏移转换为带类型的 ORDER +/- 表达式，并按 DESC 翻转算术。边界摘要复用这些原生表达式和排序键的最小/最大值包络，按值域补入边界行；NULL 排序键的 owner 同时取得完整 NULL peer。内部 owner 仍按全局 peer 坐标分段，原 ORDER、原边界、SQL RANGE 诊断元数据及 exclusion 交由 DuckDB 执行，不将时间区间换算为行数。包络可多取行，但不得漏掉 owner 任一行的帧成员。

两种补充都要求需求分析证明 Complete、无有限来源且不可跳过；边界和参数必须满足各自一致性/纯净门禁。有限消费者、未证明函数或比较域保留已有路径；无界端点采用下文坐标定位。RANGE 与导航、以及有界帧与排名混合时，不能直接共用重叠 Window；通过执行族拆分后分别选择已证明策略。该适配扩展既有重叠，不引入新执行阶段类型、Task I/O 编码或自有帧内核；大偏移可能复制大部分输入，尚无性能收益证明，也不宣称一般动态帧均已分布式。

IGNORE NULLS 已对照 DuckDB **v2.0.0** `window_value_function.cpp` 的有效值 mask/子帧选择，以及 `test_ignore_nulls.test` 的 FIRST/LAST/NTH、LEAD/LAG、零偏移与全 NULL 行为。现有 `NativeQueryWindow` 没有此修饰字段，PG 入口也不接纳该语法；这属于前端/owned 协议准入缺口，不能删除 PP 门禁后宣称支持。需要单独确认协议与入口范围后再实施，当前保持拒绝。

## 无界偏移与混合调用

常量、动态 ROWS/GROUPS 和带值偏移 RANGE 共用目标坐标描述。动态偏移仅在 Complete、无有限来源且不可跳过的输出域内展开；ROW/GROUP 偏移须纯净，RANGE 边界须一致且非易变。原生 singleton COUNT Window 按输入槽一次映射原始列引用，保留原边界表达式和 RANGE 诊断元数据，验证 ROWS 的 NULL/负值、GROUPS 的 NULL 当前 peer/负值和 RANGE 的非法边界；其 0/1 结果参与目标表达式，不另造错误函数。动态 GROUPS 的 NULL 在校验后映射为零偏移。有限消费者和未证明表达式保留原求值域。

累计/后缀聚合复用既有原生状态扫描，按动态目标坐标回接；FIRST/LAST/NTH_VALUE 复用既有子区间长度与位置查找。未命中的累计帧仍使用原生空聚合结果，取值窗口仍按 native NULL/非正/越界 N 语义处理。

RANGE 目标定位复用有序最近匹配的语义：同源数据输出排序键和 peer 坐标，边界请求输出原生类型的边界键和唯一行身份；二者 UNION ALL 后按键及事件先后排序，inclusive MAX 前缀或 MIN 后缀给出最近 peer 坐标，再以唯一行身份等值回接。仅合并键/坐标/请求身份，不复制各行的整个无界帧，不使用全体行两两比较。排序、坐标扫描、聚合状态和 Join 全由已有原生片段及分布式节点承担；没有新增 ASOF 节点、协议或帧内核。RANGE 的 NULL 边界按原排序键定位当前 peer，超出输入域映射为空帧；DESC、数值与日历类型继续使用 Binder 的原生边界表达式。

同规格调用先物化共享键，再按既有拆窗链细分执行族，恢复原输出槽顺序；不同规格仍先拆开后分别准备键，不能以第一套排序覆盖其他规格。有界重叠本来能共同执行的聚合/取值调用保持合并；排名、导航与聚合/取值需要不同策略时才拆开。参数和键要求纯净，可能抛错的边界仅在完整消费证明下准入；排名和导航忽略的帧属性，只有表达式本身无失败/易变风险时才能省去求值。未证明调用不因共组而放松门禁。

有限帧语法不改变排名函数的完整分区语义。重叠分片路径只接纳聚合、FIRST_VALUE/LAST_VALUE/NTH_VALUE 及已证明的 LAG/LEAD；带帧偏移而未满足 GlobalRank 准入的排名窗口保留现有完整输入路径，不按 owner 重启排名，也不把 peer 排序改为唯一行号。回归场景对有限 ROWS 帧的 RANK/DENSE_RANK/PERCENT_RANK/CUME_DIST 比较完整结果，包含重复值、NULL、空输入和全 NULL 输入。

PG 入口为 RANK 保留可绑定的稳定 ROWS 边界表达式，由普通 Window Task 初始化。DuckDB v2.0.0 的 `WindowExecutor` 注册并初始化边界表达式，`WindowRankExecutor` 用分区与同值组计算排名。初始化失败沿 Worker 错误路径传播，已消去 Window 的 `LIMIT 0` 不求值。Spark 的标准排名帧校验仍应用于未选择原生 ROWS 语义的窗口。

## 有限消费窗口的物理校验

普通无分区键窗口仍声明完整输入域。有限消费者下，能证明合法的 Range、前缀或状态分解继续由原有构造器选择。原生规划会话用已有的求值需求识别保留的普通 Window，并从单输入或多输入 ClosedEvaluation 的原生体识别 LIMIT 下的全局窗口。分区确定后，仅在已识别的完整执行路径会把多个物理生产分区的原始行送入同一个 Task 时拒绝。来源证明沿 Scan、行局部 Projection/Filter 和 UNION ALL，连续窗口保留输入行域。混合 UNION ALL 按 RDD 的拼接或对齐方式核对源分区下界，常量分支和已局部归约的输入不增加原始行分区证据。

当前 Spark 规划路径允许完整消费的无分区键动态 NTILE 由现有 Single Window Task 读取 Gather 的输入。上游窗口的结果一旦被后续阻塞排序完整读取，也按完整消费处理。在有限消费下，实际窗口输入经局部计算或连续 Window 追溯到汇集多个可能含原始行的生产分区时，规划拒绝该路径。已绑定的固定输入为空，或其所有选中文件的确切行数均为零时，该输入的执行分区不增加原始行来源计数。统计缺失时仍按物理分区计数。已消去窗口的 `LIMIT 0` 不触发该检查。

对于闭合区域内的 `MATERIALIZED CTE`，从有限消费者沿绑定的 `LogicalCTERef` 进入其可见的生产者。窗口子树中实际使用的输入代理映射到 Prepared PP 的对应端口。原始行证明可穿过只转发原分区的 `SharedRead` 和 `SharedBoundary`，同一物化生产者被多次读取时只计算一次分区来源，遇到聚合等归约算子停止。DuckDB v2.0.0 的 `bind_cte_node.cpp` 和 `test_materialized_cte.test` 提供绑定身份、作用域和有限消费对照。

闭合窗口沿实际读取的输入端口识别 Hash Join、Broadcast Join 和 `PartitionedNestedLoopJoin` 的逐行输出。校验读取 RDD 推导的实际输出分区，Broadcast Join 取 Probe 侧分区。真实单分区仍可执行完整窗口，聚合状态及已归约输入沿用各自的处理合同。Stage 编译继续接收已选并校验的物理计划，Worker 的 DuckDB 原生窗口、求值和内存职责沿用既有接口。

GlobalRank 的 Apply 输入映射见 [RDD 下沉](../../../modules/query/lowering/physical/src/physical_rdd.cpp)，摘要来源及阶段关联校验见 [物理计划](../../../modules/query/plan/src/physical_plan.cpp)。原生窗口的分布执行与 PG 正式入口分别有 [原生执行场景](../../../modules/query/integration/tests/native_window_rdd_execution_test.cpp)和 [PG 窗口专项](../../testing/README.md)可供核验。
