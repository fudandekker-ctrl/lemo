# SQL 公共关联域规则实施

基线 `3e55c37`，分支 `codex/work-20261028`。用户已授权按[源码审计](../development/sql-opensource-adoption-audit.md)的有限方案实施；本记录区分设计、实现和实际验证，不继承旧持续目标。

## 固定语义与范围

- 不要求PG首错顺序一致；必须消费的错误不能丢失，未消费的受保护分支不能提前报错。已有保护不得先删除。
- 保留已有三类延迟错误和窗口参数保护，补固定验收组合；一般可失败算术/CAST是转换约束，不默认实现任意异常捕获。
- A1–A9及Q01–Q12为验收输入族。新反例归属这些不变量，不自动追加批次；原范围查询的拒绝不能作为完成证据。
- 类型采用既有固定DuckDB方向与登记例外。递归、非内联/原生UDF及TIMESTAMPTZ日历时区仅评估，不实施。不合并其他分支、不推送。

## 实际上游依据与适配

Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`DecorrelateInnerQuery.scala::decorrelate/rewriteDomainJoins`按外部引用建立去重参数域、NULL-safe回接原外输入；Aggregate/Window/SetOperation携带域字段，空全局聚合用存在标记恢复。阅读对应Suite的non-equality、SPARK-36124集合、SPARK-36191切片、window案例，以及SubquerySuite的SPARK-15370/43098。

DuckDB 1.4.3归档SHA256 `b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`：`flatten_dependent_join.cpp::PushDownDependentJoinInternal`按算子重绑定、补域分组/窗口分区/集合列；`plan_subquery.cpp`将标量候选值与COUNT分开。相应scalar/any_all/CTE/window测试已阅读，skip案例不作支持证据。PG17.4 `planner.c:1009–1067`用于HAVING输入与结果边界。

适配方向：使用PG已绑定Query作转换期辅助，不重新解析业务SQL；仍由原PG初始Plan导出owned图。生成现有Project/Join/Aggregate/Window/SetOperation，不引入DuckDB前端依赖、JVM或运行期Apply。只在纯候选上共享/提前域计算，现有可失败路径保留。字段以位置及声明身份对应，不按显示标签猜测。

正常/失败路径：去重外参数仅减少内层纯计算，最终回接原外袋；域NULL安全等价不改变原业务严格比较。全局空聚合与显式缺组区分，标量计数包括NULL及重复，基数错误在原消费点发生。新图继续原固定读取、Stage/Attempt选择和输出验收，不改变恢复权威；未审计上游调度/崩溃恢复，不宣称迁移。

## 环境及验证安排

原SQL工作树被外部清理，其PG安装路径失效；其他现存PG安装补丁摘要不匹配。准备本树独立`.deps/pg-sql-adoption`，复用已校验17.4归档；主树DuckDB只读复用。bootstrap故障与产品失败分开。开发仅聚焦新增域及受影响保护；首次联合验收、由失败触发的修订及最终结果分别记录如下。


## 实现边界与旧路径关系

- `plan_adapter.c::decorrelate_domain/domain_lower/domain_from`为原转换的纯候选后备规则，旧等值/生成错误状态转换仍先执行。新规则统一外字段域、JOIN双侧对齐、外连接NULL扩展、空聚合存在标记、集合列映射、窗口域分区及ROW_NUMBER/RANK切片；不新增整条SQL模板分支。域使用现有共享CTE，原MATERIALIZED CTE按声明层级引用，不能复制为另一生产者。它承接原有非等值/非固定组/集合窗口门禁中已证明的部分，没有未经等价证明删除旧保护。
- `pg_operator_graph.cpp`保留排序/独占/纯过滤证明，新增窗口输出字段依赖并设置LocalPlan69。Worker任务内`LogicalWindowConsumer/PhysicalWindowConsumer`适配固定DuckDB Filter/Projection/StreamingLimit：单线程有序逐行评估已扫描行的延迟窗口结果和谓词，满足OFFSET+LIMIT后停止；不提前评估剩余行。共享生产者不缩减完整域。
- 额外实际阅读DuckDB1.4.3的`physical_filter.cpp`、`physical_projection.cpp`、`physical_streaming_limit.cpp`、`logical_extension_operator.cpp`和`filter_pushdown.cpp`，采用其ExpressionExecutor、OperatorState、FIXED_ORDER/非并行及FINISHED推进方式。原生Extension只在Task绑定时产生，不序列化进公共/持久计划；异常、取消与Attempt丢弃沿原链路。
- 多层PG窗口的纯上层输出qual接入已有post-predicate。依据PG17.4 `allpaths.c::check_and_push_window_quals`及`nodeWindowAgg.c`，下层排名runCondition是执行优化，顶层严格结果过滤仍须保留。仅已证明总性的上层窗口新增该路径，不能据此开放任意可失败窗口runCondition。
- 完整Narrow域证明沿固定Spark4.0.1 `partitioning.scala::SinglePartition.satisfies0`的完整分区前提适配：实际块集合恰等于同一生产端全部块且消费Stage单Task；不接受普通Source冒充完整输入，Broadcast-required保持。新增缺块、重复、外端口反例。原先仅改Gather标签为Narrow的反例改为实际缺块，保留拒绝不完整域的要求。
- LocalPlan69仅增加能力版本，无新字段/节点；旧reader拒绝69，新Worker拒绝旧版本描述的新消费形状。类型数量、外层Task/BoundPlan/保存图布局不变；不宣称已验证混合版本部署。

新纯域规则仍不接分组集、相关CTE定义、一般LATERAL、祖先混合域和内部未证明动态切片初始化；原有已开放路径保持。一般可失败RHS仍不凭去相关规则放开。此处是固定范围实现，不能据此宣布原八项全部SQL组合完成。

## 开发期证据与失败归类

独立PG17.4 bootstrap、C++构建和模块边界通过。`runs/sql-domain-adoption/`保留每轮聚焦日志，具体SQL/期望/实际/错误在对应`runs/pg-resident-*/domain-adoption.json`。开发聚焦不是最终联合回归。

- 初始域用例通过后，扩展同一不变量的外连接、集合量化、多窗口、CTE和参数边界暴露真实转换缺口，分别修复域对齐、稳定输入快照、上层窗口qual、CTE层级及组后计数nullable。没有以拒绝这些正例作为通过。
- Worker跨6000行/原生chunk的输出Filter+OFFSET检查通过，未请求后段错误不触发、扫描前缀错误保留；旧v68能力拒绝也有直接检查。
- 新核心测试最初把Global Values生产者复制为两个Task，先被已有全局单Task校验拒绝；改为合法分区Input生产者，明确检查完整块证明。窗口数据表达式最初没有按预期产生足够匹配行，已改为条件失败表达式，未降低6000行规模。
- 既有TopK断言与main已有`lower_zero_limit_inputs`冲突：LIMIT0现在明确断言Empty、无输入/排序初始化，保存图及结果检查保持。没有修改TopK生产实现。
- 较大的typed_execution开发检查随后在空窗口阶段报告连接超时/无可用Worker；原始事件保留于`/var/folders/ff/vh9xx0px0d90_cc0tg0vt76m0000gn/T/cspark-typed-execution-47085/window-0-1-0/events.log`，对应`focused-core-4.log`。未据此认定SQL结果失败或测试通过；最终结果单列，不修改连接超时或故障强度。

## 最终验收选择

生产、测试与文档准备完成后，一次执行本树注册的完整CTest集合；注册快照`runs/sql-domain-adoption/registration.json`。其中域、Worker、协议、类型化执行、PG接入和保存恢复均受影响。未注册的可选Hudi/外部元信息安装不伪装为通过；不改这些服务或其依赖。

额外仅选择未被注册集合覆盖的旧生成错误/ACL代表场景：nested-slice、mixed-group-control、multi-aggregate、parameter-acl，统一计入同一最终验收清单，不再重复已覆盖的quick。若失败先按环境/真实产品/既有断言定位，只有变更或未解决风险才追加受影响复验。不推送，不恢复持续目标。

## 首次联合验收与修订

首次98项CTest为81通过、17失败，1310.42秒，原始`final-ctest.log/xml`及`artifact.json`保留，不回改为通过。新增域用例68项、Worker/LocalPlan及原窗口帧/初始化、量化子查询通过。补充mixed-group-control、parameter-acl通过；nested-slice被完整域校验拒绝，multi-aggregate在预期成功查询遇到容量等待超时，日志显示两Worker连接errno60，未认定为SQL语义通过或环境根因已证明。

- 环境：本树缺固定httpfs扩展引用，Catalog绑定前失败；补现有固定扩展的只读链接。重新配置后hdfs_bridge也具备注册条件，修订清单为99项，不隐去新增入口。integer-series/instant-range误带私有调试变量，修复居民测试排除清单，不开放生产调试路径。
- PG17.4 `planner.c::optimize_window_clauses`可改frameOptions但保留原offset指针；`nodeWindowAgg.c::ExecWindowAgg`按FRAMEOPTION_START/END_OFFSET决定初始化。adapter改为同样检查帧标志，修复NTILE优化帧被误标初始化；实际需要的初始化/越界保护保留。
- 完整单Task域允许完整Gather/Broadcast及证明完整的Narrow组合，覆盖原嵌套标量VALUES。Gather被满足为Narrow后，`compute_graph.cpp::collect_node`仍保留单分区Keyed计算边界，避免向多Task UNION复制。该兼容修正与另一个活动分支的已记录问题相同，只检查相关源码/记录，不合并该分支或其优化器增量。
- main已有Hash满足/交换复用改变物理图，五类自连接断言统一核对一个正确键/三桶生产Exchange及三任务各两消费端口；重复Exchange、错误键、缺消费端口三个负向变异拒绝。diamond核对共享Exchange与关闭hash-satisfaction的对照，结果袋、共享输出丢失/只修复一次和保存图断言保留。恢复检查按保存图逐一匹配全部非结果Stage的attempt-0任务身份，替代固定数量，不减少故障矩阵。
- 原不支持断言对新增支持转为明确结果或基数/越界错误：非固定分组多行标量、纯切片组、有限窗口输入过滤/分区首行、NTILE、LAG帧参数。保留完整消费及OFFSET后的报错反例；不以扩大未定义行为或删除SQL收口。

修订构建、模块边界及Python语法通过；聚焦`revision-focused-2.log`中correlated-subquery/values-subqueries/aggregate-demand/lag-lead通过，NTILE继续核对已支持形状的旧断言。最终修订结果另列。

## 原八项的本轮增量

审计表保留当时源码/历史验证边界；本表只列本轮源码增量，不将范围内代表例外推为任意SQL组合支持。

| 原项 | 本轮可复用成果/增量 | 保留边界与直接证据 |
|---|---|---|
| 已有成果整合 | 在main基线整合已有图、三类错误状态、类型及恢复机制；不合并活动优化分支 | `plan_adapter.c::decorrelate_scalar`仍先调用existing；原独立机制未全部删除 |
| 窗口函数 | 原函数复用，补纯输出依赖Filter的有序有限消费；共享生产者完整发布 | `pg_operator_graph.cpp::window_prefix_safe`、Worker `PhysicalWindowConsumer`；6000行跨chunk与domain-adoption的W1/W2 |
| 窗口帧 | 原ROWS/GROUPS/RANGE/EXCLUDE复用；修正PG优化后NTILE帧初始化判断 | `plan_adapter.c`的WindowAgg分支；非总性窗口/未证明需求仍有保护，未新增时区库 |
| VALUES | 既有Values节点复用，完整Narrow/Broadcast混合域校验接通嵌套标量输入 | `typed_execution.cpp::complete_port`与`pg_values_subqueries`；单Task及完整块要求保留 |
| 子查询/非递归CTE | 新增纯候选参数域、非等值/非固定组、标量计数、三值量化、全局空聚合恢复；共享CTE不复制 | `decorrelate_domain/domain_lower/domain_from`；不接相关CTE定义、一般LATERAL和混合祖先域 |
| 关系运算组合 | 域字段穿过JOIN/外连接、聚合/HAVING、排序/切片、窗口及集合；保留单分区计算边界 | 同上及`compute_graph.cpp::collect_node`；显式分组集及内部未证明动态切片不由新后备规则放开 |
| 表达式与类型 | 沿原类型规则，补精确Decimal38、UUID/BLOB标量候选检查；保留一般可失败算术/CAST转换约束 | `scripts/sql_domain_cases.py`；不改登记方言，不实现任意异常捕获 |
| 扩展能力评估 | 对已有IntegerSeries、安全SQL内联及未实现扩展校准文档/旧断言 | 递归、原生UDF/UDAF、Python、多SRF zip、TIMESTAMPTZ日历时区仍仅评估，不计为实现 |

B1以审计/机制映射落地；B2采用现有节点承载参数域；B3覆盖既有状态与选定窗口消费者，未把全部历史局部需求规则替换成新框架；B4按冻结制品实际结果收口。没有追加第五批或以拒绝固定正例代替实现。

## 修订制品的实际交付与验证限制

修订制品完整CTest为 **98/99通过**，998.61秒。唯一失败`pg_internal`在查询完成后的即时成员快照中读到reserved=0、occupied=1；原脚本不变单独复验通过（17.09秒）。`ClusterRegistry::occupied`合并最近Worker inventory与预留身份；本次未进一步证明该瞬态的根因，不能把第一次失败从联合结果中删掉。

新增域68项、原SQL综合/权限/参数、类型化执行、默认及分项保存恢复、Worker/协议和共享输出修复在该次联合回归中通过。补充nested-slice、mixed-group-control、parameter-acl通过。**完整连续multi-aggregate未通过**：两轮分别在不同SQL遇到容量等待超时，另有隔离诊断遇到连接errno60；不能据此认定SQL结果错误，也不能仅凭重试通过断定环境根因。未改变调度、Worker生命周期、资源权威、超时或失败预算来获得通过。

为检查SQL语义，额外使用生成于runs的诊断副本，将原六类多聚合和两类HAVING逐族用新fixture执行，保留全部custom/generic、分组/非分组、参数、结果/错误断言及Decimal38附加检查。七族一次通过；limit_first在附加重复Decimal检查连接超时后，完整该族单独复验通过。逐条JSON去重与原循环笛卡尔积精确比较，覆盖 **142个唯一组合，无缺项/额外项**，结果与错误一致。该证据证明这些隔离输入，不能替代原连续用例的稳定性验收；此项仍未闭环，不声明全仓库全绿或原八项任意组合完成。后续是否进入连接/资源运行稳定性定位，另行讨论范围。

唯一报告即本文。原始证据位于本树`runs/sql-domain-adoption/`：

- `revision-registration.json`：99项注册/标签；`revision-artifact.json`：源码、测试与二进制摘要；`revision-artifact-check.json`及隔离诊断结束复核均确认冻结内容未改变。
- `revision-final-ctest.log`、`revision-ctest.xml`及`revision-results.json`：真实联合与补充结果；`revision-internal-recheck.log`保留内部表单项复验。
- `multi-isolated-results.json`、`multi-isolated-limit-first-recheck.log`及`multi-isolated-coverage.json`：隔离诊断及142项精确覆盖核对，包含实际acceptance JSON路径与摘要。
- 历史`final-*`、`focused-*`及`revision-focused-*`保留开发/失败定位过程，不冒充修订制品联合验收。

构建、221项源码/头文件模块边界、Python语法、修改文档本地链接与diff检查通过。单机回环测试不代表物理多机、容量或性能验证；未安装的可选Hudi/外部元信息不计通过。未推送、未合并其他分支；本轮交付后停止，不创建持续目标。
