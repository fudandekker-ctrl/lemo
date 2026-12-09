# SQL 公共关联域规则实施

本文记录基于 `3e55c37` 的关联域方案、实现与当时的运行证据。下文的 DuckDB 1.4.3 是该次源码核查基线。当前子查询交接及准入范围见[SQL 基础契约](../reference/sql-foundations.md#标量子查询与消费边界)和[能力矩阵](../development/capabilities.md)。

后续授权的有界长连接修正及最新联合验收见[最后一节](#有界长连接修正与剩余验收)；早期失败与隔离验证保留原状，不替代最新制品证据。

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
- 较大的typed_execution开发检查随后在空窗口阶段报告连接超时/无可用Worker；原始事件保留于`/var/folders/ff/vh9xx0px0d90_cc0tg0vt76m0000gn/T/lemo-typed-execution-47085/window-0-1-0/events.log`，对应`focused-core-4.log`。未据此认定SQL结果失败或测试通过；最终结果单列，不修改连接超时或故障强度。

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

## 连续多聚合连接故障的根因调查

用户另行授权继续定位、先查清根因。调查基线`634ad9f`，生产源码和二进制未修改；本节是诊断与待讨论的修正方案，不代表剩余验收已完成。证据目录为本树`runs/connection-investigation/`。

### 已观测的触发机制

`transport/detail.hpp::rpc/connect_to`每次RPC新建TCP连接；`NetworkServer::Impl::start/handle`处理一帧、发送响应后立即关闭连接。默认客户端连接/收发超时500ms，服务端3000ms。当前没有连接池或多帧连接生命周期。

在本机Darwin22.6.0/XNU8796.141.3上，对空闲原生Worker只发串行health请求、不提交任何SQL：第12857号请求首次连接超时，此后又出现两次，Worker始终存活。失败时精确观测到同一对端点：客户端`127.0.0.1:60245 → 60244 SYN_SENT`，反向`60244 → 60245 TIME_WAIT`。临时端口范围49152–65535，TCP MSL15000ms。证据为`short-result.json`、`short-connections.log`和三个`short-failure-*-netstat.txt`，不是通过SQL形状推断网络错误。

独立TCP关闭方对照也复现：服务端立即关连接在15212号请求后连接超时；仅改为等客户端EOF，在15749号请求后变成errno49、无法分配临时地址。因此把TIME_WAIT简单搬给客户端不能解决高频短连接。`close-ownership-result.json`保留两种结果。隔离多帧原型则在一个连接上完成60000次串行请求、500ms超时、零错误（`persistent-control-result.json`）；它不是生产补丁或吞吐能力验证。

读取与运行内核版本相同的[Apple XNU tcp_input.c](https://github.com/apple-oss-distributions/xnu/blob/xnu-8796.141.3/bsd/netinet/tcp_input.c)：TIME_WAIT收到新SYN并非无条件重建，存在序列号等约束。这里可确定的是短连接端口复用与旧TIME_WAIT重叠导致建连失败；未采集包级序列号，不声称已证实某个唯一内核分支或所有平台均同样失败。

### 与SQL故障及容量超时的关联

一次不变SQL连续运行通过（70个结果、72个预期错误），见`continuous-1.log`。第二次诊断保留现场，捕获Master到Worker、Worker到Worker的三组`SYN_SENT`/反向`TIME_WAIT`同时存在，日志出现相同errno60。Worker进程仍存活；采样时执行线程及RPC线程处于等待，监听线程仍在poll，没有观测到整进程崩溃或所有RPC线程卡在DuckDB。证据为`second/syn-timewait-pairs.json`、线程sample及`lsof-failure.txt`。

第二次调查前段与独立短连接对照有过时间重叠，不能作为原默认负载的独立验收；上述SQL中的成对状态在之后仍被捕获。首次无附加压力的原生Worker最小复现已独立证明连接层可以触发该故障。诊断fixture的暂停只发生在异常之后、清理之前；未暂停业务中途、修改SQL或修改超时。结束后仅恢复自身fixture清理，原始文件保留。

容量超时还存在明确的放大链：`TaskSetManager::advance`遇NetworkError进入`lose`，将该查询视图中节点`alive=false`，保留完成情况未知Attempt的全局预留；`NetworkSchedulerBackend::refresh`对于相同registration仅刷新schedulable/slots，不自行确认未知Attempt终止或恢复alive。没有可选节点时，达到原admission期限后报告cluster capacity wait deadline exceeded。Registry心跳自身也经过同一短连接路径，可能进一步触发成员过期。故容量错误不能直接解读为DuckDB内存/槽位实际耗尽；也不能为消除症状而清空未知预留或跳过现有围栏。

### 上游依据与最小候选修正（尚未实施）

固定Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

- [TransportClientFactory.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java)::createClient按peer维护有界连接槽，复用active连接，失活后重建；并发创建在槽锁内再次核对。
- [TransportChannelHandler.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/server/TransportChannelHandler.java)::channelRead0/channelInactive/exceptionCaught/userEventTriggered分别处理消息、失联、失败及空闲关闭；不在每次响应后强制断开。
- [TransportClientFactorySuite.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/test/java/org/apache/spark/network/client/TransportClientFactorySuite.java)：顺序/并发复用上限、不同server隔离、失活client不返回、factory关闭和idle超时。原始文件及SHA在`upstream/manifest.json`；未审计Netty全部实现，不宣称已迁移。

推荐有限transport修正：复用上述按peer有界连接、失活剔除和生命周期机制，适配现有C++ CSP1同步帧；不引入JVM/Netty依赖。候选契约如下，须讨论后再实现：

1. 明确协商连接是否支持连续帧，保持旧单帧客户端可用；新客户端对旧server的探测不得发送或重放业务操作。具体协商命令需核对现有命令表后确定，不占用角色私有命令。
2. 每连接同一时刻只有一个请求/响应，完整读完响应才归还池；pool总量、peer槽、空闲回收有界。连接/读取/协议错误剔除连接并向原调用方报告，不自动重放可能已提交的RPC；Task/Attempt重试权威保持。
3. 服务端空闲连接不能占满现有六个RPC处理线程；使用就绪检测后派发，维持同连接串行与现有队列边界。文件流首批可维持原独立连接，但必须覆盖其关闭/取消与池隔离，不让文件字节混入RPC响应。PG backend不能跨fork共享连接或锁。
4. 不修改SQL、错误消费、调度放置、成员/预留权威、超时和Attempt预算。查询内失联视图及未知Attempt核对作为单独状态契约问题记录，不通过放松它来掩盖传输故障。

验收应固定：超过临时端口范围的连续RPC及实际连接复用证据；并发响应隔离、失活/旧注册、旧客户端兼容、空闲连接不占RPC线程、部分响应/丢回复不重放、文件下载/取消、PG进程隔离；随后原完整multi-aggregate连续运行及受影响公共transport/保存恢复验收。由于涉及共享传输实现，最终范围需要按测试规则覆盖frontend、master、worker和协议交接，不能只用health原型宣布闭环。

此修正将把当前源码的“一连接一帧后关闭”扩展为协商后的多帧连接生命周期，属于公共通信契约变化。遵循仓库AGENTS.md的“Do not independently change ... public contracts”及先给证据、影响和最小方案再讨论的要求，根因阶段不直接实施该扩展。剩余连续验收保持未闭环，不以单次通过覆盖既有失败。

<a id="有界长连接修正与剩余验收"></a>
## 有界长连接修正与剩余验收

用户随后授权按固定Spark机制实现有界长连接，并明确研发阶段不需要旧客户端/服务端兼容。本节取代上节候选方案的协商/回退要求；不增加兼容探测命令或隐式重提。实施基线`677b587`，SQL实现仍为`634ad9f`，固定依赖不变。

### 已实施机制及与上游差异

- `transport/rpc_pool.cpp`承接Spark4.0.1 `TransportClientFactory::createClient`的按peer有界槽、复用前检查、并发独占取得、失活剔除及factory资源生命周期。lemo适配为进程内32个peer、每peer4连接，固定总上限128；只驱逐不忙的peer，15秒idle在后续取得时懒回收。临时RpcClient对象共享pool，不将pool寿命绑到一次调用。
- 每连接一个请求/响应在途，完整响应才可归还。失败、超时、半帧、非法/错误响应均丢弃连接；没有自动业务重放。发请求之前发现idle连接EOF可重新建连，尚未发送业务字节，不等价于重放。pool等待有界且沿原timeout_ms；未知Attempt继续由原调度/回执核对。
- `NetworkServer`复用Spark `TransportChannelHandler`的连续消息、失联及idle关闭边界，适配既有CSP1顺序帧。poll负责idle连接就绪、EOF与30秒回收，再交原六个RPC线程；保留32待处理请求限制，新增128连接总限制。没有为每条idle连接创建常驻执行线程。
- TCP_NODELAY/SO_KEEPALIVE沿固定Spark client bootstrap选项；未提高原500ms客户端/3000ms服务端超时。文件command4维持原独立流、长度/取消/临时文件/artifact租约；不把文件字节交给metadata响应池。正常完成只改变连接生命周期，不改变SQL/Stage/Attempt/资源权威。
- PG fork准备与连接初始化/安装交接互斥，子进程关闭继承的pool连接并重建池和等待状态；不借用父进程busy连接。普通多peer连接初始化仍可并发，不持有全局pool锁等待网络连接。
- 不引入Netty/JVM、异步请求ID或同连接多路复用。Spark整体事件循环、所有重试/Chunk协议未迁移；此处是上述固定机制与测试约束的有界C++适配。当前帧与连接合同唯一正文为[通用传输协议](../reference/protocols/transport.md)。

### 聚焦证据与夹具适配

新增`transport_rpc`直接使用真实C++ RpcClient/NetworkServer：60000次health由实际accepted=1、requests=60000证明复用；并发响应隔离、每peer上限、池忙的有界等待及未发送请求、idle连接不占RPC线程、服务端128连接上限、空闲/在途连接时fork隔离、文件下载/取消、实例替换后失活剔除均有检查。模拟对端执行一次业务后只返回半个响应，断言动作数仍为1，下一次显式调用新建连接，禁止自动重放未知结果。

最初测试在仍持有旧NetworkServer对象时重绑其端口，被原listen生命周期正确拒绝；改为先销毁自身旧服务再启动替换服务，不修改生产bind选项。聚焦`transport_rpc`、原成员/生命周期以及内部表/依赖恢复/重试预算通过。原完整multi-aggregate连续运行已通过70个结果与72个错误检查；这次早期聚焦不是最终修订制品的完整验收。

Catalog commit丢请求/丢成功回执、frontend结果丢回复与Exchange提交门控代理原来每连接只转发一帧，现更新为持续转发当前协议，并主动关闭自身idle连接以清理。丢弃位置、持有成功回执、阻止旧不确定提交转发、SIGKILL及结果/修复断言保持；不通过断开每个正常请求让新pool退回短连接。相关代理的全部已注册调用入口纳入最终验收。

证据位于本树`runs/connection-investigation/`的`pool-build-*`、`pool-focused-*`、`pool-multi-focused.log`与`pool-proxy-focused.log`。共享transport影响全角色及文件交接；完成构建/文档/模块/注册预检后，对冻结制品执行一次完整CTest并保留原四组补充输入。新测试入口计入注册，旧阶段失败不回改。

### 最终制品验收结果

完整注册集合 **100/100通过**，0失败、0跳过，972.48秒。包括新增transport_rpc、综合PG/权限/取消/断线、内部表、Catalog/原生写入丢回执、类型化执行与保存恢复、重算/预算、NetworkServer启停及文件交接。原剩余内部表即时成员检查在这次联合回归中通过，不以先前单项复验拼接代替。

| 原固定补充入口 | 同一冻结制品实际结果 |
|---|---|
| multi-aggregate | **完整连续运行通过**，119.36秒；同一个fixture内70个PG结果、72个预期错误，共142组合，不再以隔离输入族替代 |
| nested-slice | 通过，110.32秒；原动态参数、排序/切片、错误和门禁检查保持 |
| mixed-group-control | 通过，145.57秒；118个结果、162个错误及13个保护检查 |
| parameter-acl | 通过，6.71秒；未消费分支不能跳过权限核对 |

本轮没有再出现连接/容量超时。上述结果闭合本任务固定范围的剩余验收，不宣称任意SQL组合、任意网络故障或物理多机容量已验证。连接层改造未修改节点失联、全局预留、Query关闭及Attempt核对策略；真实未知结果继续沿原权威处理。文件流仍独立，pool固定上限与idle规则以通用传输参考为准。

制品摘要`pool-artifact.json`记录全部修改的生产/测试文件及本构建执行制品；`pool-artifact-check.json`和结束后再次核对均为changed空列表。`build/lemo` SHA256为`355d2bf8dc3ffb2b36385ae6b56d6880f916e384cfc4de4f5da0bd5b688499af`。注册/标签为`pool-registration.json`，实际结果为`pool-results.json`、`pool-ctest.xml`及`pool-final-*.log`。这些原始生成证据保留在本树`runs/connection-investigation/`，不提交查询数据。

最终构建、222项源码/头文件归属检查、Python语法、文档本地链接和diff检查通过。未安装的可选Hudi/外部元信息不计通过，未执行性能/物理多机验证。没有提高既有超时、减少SQL/参数或故障强度；通过后不重复同一制品quick。研发构建直接采用当前连接契约，没有兼容协商/旧版本回退。仅本地交付，不推送、不合并其他分支；本任务验收闭环后停止。
