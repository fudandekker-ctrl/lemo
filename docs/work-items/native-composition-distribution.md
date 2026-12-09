# 原生查询组合的分布式执行

基线 `ef2afe9`。本批在既有 v9 查询组合之上，扩展 DISTINCT 的 Hash 计算域、
UNION ALL 窄依赖拼接和可证明总性共享 MATERIALIZED CTE 的独立生产 Stage。
该次交付未增加 Attempt、输出选择、恢复或调度权威，且当时默认关闭。下文格式和能力门禁对应历史制品。现行 DISTINCT 与集合的完整键分布证明见[算子合同](../design/planning/operators.md#distinct-与集合运算的完整元组组分布)。

## DISTINCT 与 UNION DISTINCT

普通 LogicalDistinct 必须以全部子输入字段为去重目标、目标均为实际 BoundColumnRef，
不带 DISTINCT ON 排序。选择第一个完整去重目标的真实类型和来源字段作为 Hash 键；
完整元组相同必然该键相同，因此同一桶包含该元组全部重复项。其余去重目标继续由
固定 DuckDB 在桶内比较，不能把 Hash 相同当作行相等，也不声称使用多字段 Hash。

支持与既有 GROUP BY 相同的公开 Hash 类型：整数、DECIMAL、BOOLEAN、FLOAT/DOUBLE、
无 collation 的 VARCHAR、日期时间、UUID、BLOB；未知类型/形状保持完整 Gather。
UNION DISTINCT 保持分支公共类型投影，将原生 UNION ALL 的袋结果再交完整元组 DISTINCT。
新增 HashDistinct scope(6)、片段格式7 / Task13；Worker 根据实际图重建同一键证明，
禁止 state codec/TopN 候选元数据与该 scope 混用。旧格式6的 Single 仍是更强的完整域合同。

## UNION ALL

每个分支继续递归降低 Join/聚合/排序，输出按公共 Schema 固定。末端用共同的 RowLocal
输入代理保存原投影/过滤，每个子分区对应一个 Narrow Task，不生成 Gather，不在各分支
单独截断最终 LIMIT。现有 read_group 按分支保存父 Dataset 身份：同一代理端口可以在
不同 Task 读取不同父 Stage，但一个分组只能对应一个父输出，分区读取完整且不得重复。
空分支仍发出真实 typed-empty 生产块，不能用缺失分区冒充空集合。

## 共享 CTE 与求值边界

固定 DuckDB 的 MATERIALIZED 不是无条件提前完整求值承诺。PipelineBroadcastExchange
使用 STOP_WHEN_UNCONSUMED；多个引用也可能全部提前停止。因此本批仅在同一生产者有至少
两个保留引用，且实际生产者无副作用、所有原生表达式均 !CanThrow 且 !IsVolatile 时提取。
聚合 transition 的总性未由子表达式证明，当前含聚合生产者保守不提取。单引用、可失败或
其他未证明生产者保留原完整 CTE/CTERef 图，在一个完整域 Task 中沿 DuckDB 原需求运行。

合格的 LogicalMaterializedCTE 生产子图递归降低一次；每个 CTERef 按实际 CTE index 替换为
独立代理输入。引用的 source placeholder Stage 改读同一生产 Stage 的选中输出：RowLocal
计算按生产分区建立 Narrow Task，不能分区执行的计算保留一个完整 Gather Task。
多个别名仍各执行原过滤/投影，不能因为来源和键相同就合并不同引用计算。
本批不合并未证明计算等价的 Hash 路由 Stage。

生产 Stage 完成后现有 DAG 依赖才激活消费者，丢失输出沿原失效和重算路径修复。
不同引用共享固定生产输出，不把 CTE 变成 Catalog 表，不创建第二份恢复或输出状态。

## 实际阅读的固定上游与适配

Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `Optimizer.scala::ReplaceDistinctWithAggregate` 及 `ReplaceOperatorSuite` 的 Distinct 测试：
  全部输出字段组成去重分组，保留完整元组等价类；本批用一个真目标键做分布、原生全元组去重。
- `basicPhysicalOperators.scala::UnionExec` 与 `UnionRDD.scala::getPartitions/getDependencies/compute`：
  分支分区串接、RangeDependency、子分区读取其确定父分区；本批以现有 Narrow/分支 read_group 表达。
- `RDDSuite` 的 nums.union(nums) 和 SparkContext.union：重复输入保留袋次数和独立分区。
- `exchange/Exchange.scala::ReusedExchangeExec`：复用同一子计算，引用端恢复各自输出字段身份；
  本批仅复用已固定 CTE 生产者，不按名字/相同键猜测计算相等。
- `DAGScheduler.scala` FetchFailed 分支只注销失效 map 输出、忽略旧阶段失败，及
  `DAGSchedulerSuite` 的 executor fetch failure/重复 fetch failure 场景相关片段。
  原 lemo 输出失效/Attempt 选择机制保持，不声称此次移植全部 Spark 恢复实现。

DuckDB **2.0.0** 归档 SHA256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `plan_set_operation.cpp` 的 UNION 拼接及非 ALL 完整组去重，`plan_distinct.cpp` 按每个目标字段
  建 Hash 分组；`test/sql/setops/test_pg_union.test` 的 UNION/ALL、重复与共同类型。
- `hash.cpp::FloatingPointEqualityTransform/Hash(float/double)` 规范化负零和 NaN，字符串按真实字节
  Hash；与固定 DuckDB 的真实去重/Hash 输出交接，未增加自定义比较或 Hash 函数。
- `logical_materialized_cte.hpp` 与 `logical_cteref.hpp`：生产者 table_index、引用 cte_index 与
  引用自身 table_index 分开；替换按实际身份和位置，不用 SQL 别名猜来源。
- `physical_cte.cpp::Sink/BuildPipelines/SourceFinished`、`pipeline_broadcast_exchange.cpp` 的
  DIRECT_ONLY/BUFFERED 与消费者注销；`plan_cte.cpp` 的 STOP_WHEN_UNCONSUMED 选择。
  原生 Expression::CanThrow 与 BoundFunctionExpression::CanThrow 读取函数错误模式及子表达式。
- `test/sql/cte/materialized/test_materialized_cte.test` 的 LIMIT 避免后部 error()、DIRECT/MIXED
  fanout，`materialized_cte_parallel_buffered.test` 的早停、嵌套和稀疏/空输入。
  据此对未证明总性的生产者保留原需求语义，不将“共享”误解释为提前完整求值。

未运行上游回归；本批阅读不是 Spark4.0.1 全量迁移或 DuckDB spill/恢复全审计。

## 验证

编译合同新增 HashDistinct 桶域与删块拒绝、UNION ALL 分支 Narrow、共享生产文件恰好一次与
多消费 fanout、需求敏感 CTE 回退。协议合同与真实网络/PG 场景由对应子任务补齐。
最终统一 runner 选择、报告、首次失败和修正由主 agent 收尾补充。
本批随本记录本地提交、未推送；多机、容量和生产 HA 未验证。


## 选定验证范围与入口

统一入口先 --list 核对八项：native_fragment、native_fragment_network、pg_native_query、
typed_execution、task_protocol、cluster_registry、worker_local_plan、module_boundaries。
本批不改前端 Query codec/adapter，复用 `ef2afe9` 的对应前端组件证据；真实 PG 专项仍验证新计划。
调度/输出选择和失效处理代码未改，新共享生产 DAG 的实际输出丢失恢复放在 native 网络用例内，
不按名称扩大到全部恢复模块或表格式套件。

`runs/test-runner/20261029T121344Z-ac38d25a/report.json` prepare-only 构建/注册通过；
首轮选定范围运行 `20261029T121550Z-377a5168`，5/8 通过，三个超时及后续修正如下。测试并发 `--jobs 2`、构建
`--build-jobs 4`，避免已知重测试并发影响；未调整数据、断言、故障强度或超时。
固定依赖只读复用 `/Users/dekker/code/ai/lemo/.deps/duckdb` 与
`/Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e`，构建和运行目录属于本 checkout。

网络新增十六个场景，包括三文件输入上的整型/文本/DECIMAL/DOUBLE 去重，NaN/±0/Inf/NULL、
完整复合元组、无 Gather UNION ALL、共享生产的多消费和输出丢失后单次修复；可失败 CTE 早停回退
与固定 DuckDB oracle 比较。协议补充 Task13 往返/降级/伪造与 Narrow 分组缺失/重复/混合来源拒绝。


首轮八项报告保留：PG 180 秒、native_fragment 30 秒、native_fragment_network 60 秒超时。
只读调查定位为产品死锁：CTE 引用替换事务回调内再次调用来源注册，注册函数本身进入
RunFunctionInTransaction，重复获取同一 DuckDB ClientContext 锁；不是依赖安装或单纯环境慢。
修正为在事务外预收集引用、注册来源并构造 QueryNode，事务内仅做 Binder::Bind、绑定重写与图校验。
其余新 UNION/DISTINCT 路径的注册也已核对在回调外。未提高超时或改变断言以规避失败。
原未受影响检查沿同一制品继续完成；随后只补受此修正影响的编译、native 网络和真实 PG 三项。


静态复核同时补齐 CTE 占位分区展开后的传递：记录旧 Task 到新 Task 集合，Shuffle/Gather
读取扩展所有对应块，Narrow 继续按父分区展开 Task 并传递身份映射，保留桶、端口和分支 read_group。
否则共享生产者文件数大于一时下游仍只读原占位 Task0，会被完整覆盖校验拒绝。
修正后受影响三项复验报告为 `20261029T122339Z-26c93894`，编译合同通过，两个新增 fixture 问题如下。
首轮 typed_execution 52.25 秒通过，其余四个未受影响合同/模块检查通过，不因重建规划桥接重复执行。


`20261029T122339Z-26c93894` 复验中 native_fragment 2.60 秒通过；PG 新增 VARCHAR 用例使用了
尚未开放的 PG CoerceViaIO（整数转文本），改为已有 CASE 文本表达式，仍验证 NULL/重复/UTF-8。
网络在需求敏感 CTE 的实际执行成功后，oracle 的外层 WITH/EXCEPT ALL 改变了原查询的消费管线，
使后部可失败表达式被消费；该用例改为直接执行裸 SELECT 后对结果行作袋比较，保持原需求域。
其他 NaN/±0 类型用例继续使用 SQL 等价比较，未放宽产品图证明或分布断言。
两项复验报告 `20261029T122830Z-c1975fba` 中 PG 通过、网络的并行早停假设失败（后述）；规划生产代码自前一轮后未变。

首轮超时遗留的独立 PG 服务（本 checkout 的 `runs/pg-resident-8sygo_ca/frontend/data`）已关闭，
保留全部数据/日志证据；没有停止其他 checkout 的测试或服务。


`20261029T122830Z-c1975fba` 中真实 PG 37.31 秒通过。网络需求敏感 LIMIT 用例又一次出现
后部溢出，这次发生在实际原生 Single 回退执行中；前一轮同一实际执行曾成功。原生回退并未拆分
CTE，但固定 DuckDB 的并行生产/取消可在所有 LIMIT 消费者完成前预读后部数据，因此不能用
“LIMIT1 必然不触发后部错误”作为确定断言。没有将此次差异归为固定来源/分布重写错误，也未接受
任意运行结果作为通过。

保留原 LIMIT 查询的编译结构断言（一个原生 CTE 生产者、多引用、Single 完整区域），运行验证
拆为同数据/同 guard 的完整消费必报错，以及未使用表达式可裁剪的成功场景。两侧用裸查询比较
明确的错误类别或行袋；数据规模、线程、故障和超时保持。该调整消除无保证的并行时序假设，
不是绕过产品校验；不宣称已经证明 DuckDB 各种物化消费者的取消时序。


最终网络新增场景共 17 个，其中原需求敏感 LIMIT 场景只做规划/编解码/保留 CTE 结构检查；
另一个同规模全消费场景严格核对 native 与裸 DuckDB 均 Overflow、没有最终结果选择且永久错误不重试。
上游 `materialized_cte_mixed_fanout.test_slow` 的错误用例也要求完整消费；
`test_materialized_cte.test` 的提前停止示例使用大域，部分在单线程配置中运行，不能推断任意
小域并行调度总能在预读错误前取消。本批没有调整线程或数据规模来复现该时序。
生产代码自锁/Task 引用修正后冻结；最终仅复验修改过的网络和 PG 入口，报告
`runs/test-runner/20261029T123340Z-489014c2/report.json` 最终 2/2 通过，网络 22.56 秒、PG 39.57 秒。


最终八项均取得分轮通过证据，不表述为同一次完整回归。最终源码摘要（文档收尾前）
`fb70d845361fc12b4fe2eef8334fb25b32ebd72777fb5db7a2dad0638b723af4`。原生编译合同的生产代码自其通过后未变；
之后只修正 PG/网络新增 fixture 的类型准入和无保证的并行时序假设。
最终 Markdown 本地目标及 `git diff --check` 通过。运行限 macOS ARM64 本机 loopback，
没有多机/容量或生产 HA 验证；默认开关仍关闭，本批随本记录本地提交、未推送。
