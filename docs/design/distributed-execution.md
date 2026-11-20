# 分布式计算与 Shuffle 设计

本文细化[总体设计](README.md)。Dataset/RDD 数据描述以[分层设计](data-description.md)为准；当前编码见[协议参考](../reference/protocols/execution-plan.md)。

## 阅读导航

| 阅读目的 | 入口 |
|---|---|
| 查看 Shuffle 的行为和失败条件 | [功能契约](#shuffle-functional-contract)、[块生命周期](#块输入副本与读取许可的生命周期) |
| 查看组件、权威与数据链路 | [Shuffle 架构与问题](#shuffle-architecture) |
| 查看 Hash/Range 分桶、文件布局和 Writer | [分桶边界](#shuffle-partition-boundaries)、[物化容器](#shuffle-materialization)、[Writer](#shuffle-writer-evolution) |
| 区分当前物化与未来流式 | [Exchange 模式](#exchange-的两种执行模式) |
| 理解 Dataset/RDD、Stage 与输入绑定 | [公共模块与计算模型](#9-公共模块与核心抽象)、[Stage 边界](#dependencyexchange-与-stage采用-spark-机制)、[物化绑定](#分区读取与物化绑定) |
| 查上游依据和测试范围 | [实现与证据索引](#shuffle-evidence)；字段和网络预算见[集群协议](../reference/protocols/cluster.md)、[transport](../reference/protocols/transport.md) |

<a id="8-shuffle"></a>
## 可选扫描准备与 Runtime Filter

本节描述独立可选优化的基础接口与首期实现边界，不代表远端 SF10 性能验收。Runtime Filter 默认开启，通过 `--native-optimizer-rule runtime-filter=off` 可显式关闭；关闭时不安装准备工厂、不增加等待或辅助输入。Q58 的半连接下推是业务逻辑计划的独立等价改写，不随 Runtime Filter 开关变化。AQE 更换活动计划后，行过滤辅助输入仍停用；受管文件裁剪仅在重新核对目标计算、来源文件集合、生产端输出 Schema 和原业务 Broadcast exchange 的完整消费关系后复用当前计划的已选输出，否则保守扫描。

### 基础设施职责

- `ExecutionPreparationFactory` 是查询编译附件，不进入固定执行图或持久恢复状态。每次执行创建独立实例，缺省无扩展。`ExecutionPreparation` 只接收有界的已选完整域视图，返回可选准备期限和扫描辅助输入；没有派发 Task、选择 Attempt 或修改输出的接口。
- DAG 的 `OptionalPreparation` 只管理就绪 Stage 的可选提交延迟。首个期限一旦确定不得延长，底层上限为 1000ms；到期执行原路径。没有回调时不改变原提交顺序。等待不持有 Worker 槽位、下载许可或输入内存；沿现有查询事件驱动与取消检查推进，不新增线程、调度器或业务 Stage。
- 完整域视图仅从当前计划和 OutputTracker 已选完整物化派生。辅助引用不进入普通 Task 数据依赖、不另选生产者、不成为 FetchFailed 恢复权威。视图最多 64 个块、1MiB 存储字节；缺失、失效或超预算均不给优化使用。空域必须由选中空块明确证明，不能以未就绪代替空集合。
- Worker 复用现有 BroadcastInputCache、ShuffleReadBudget 和 ShuffleInputStore 的准入、摘要核验及租约，不通过 master 中转数据，不新增下载/存储账本。网络准备或缓存准入不可用时省略该可选约束；取消继续传播。协议或 Schema 损坏必须拒绝。

### 独立模块的支持范围

纯选择规则在 `optimizer/runtime_filter.cpp`；原生表达式证明在 `native_planning/filter_proof.cpp`；Stage 映射、环检查与有限等待策略在独立 `runtime_filter` 模块；入口层仅组合。master 不包含 Runtime Filter 规则或键集合，生命周期仍由原有输出与查询所有者维护。扩展通过每次读取当前完整域响应失效，不缓存已失效的选中事实。

首期只接纳 Inner 普通等值业务 Join、同类型有符号整数直接键和已选小型广播 build。单跳基础路径及多跳扩展均要求来源证明；仅经过已证明安全的逐行 Filter/Project、Inner Join、Exchange，外连接只允许沿保留侧追踪直接字段。对重复值槽、共享输出、多消费域、未知/超预算规模、派生键或键类型转换、函数计算、聚合、外连接补NULL侧、Anti、LIMIT、窗口与不明确映射保守跳过。build 接受可证明重复读取语义稳定的固定来源及简单 Filter/Project；受管文件裁剪还可使用已选且完整的 RightSemi 输出作为过滤后的业务键域，仍须核对实际业务 Join 的 Broadcast 消费和固定快照字段。生产 Stage 依赖目标扫描 Stage 时不接纳，禁止增加循环等待。

跨 Stage 多跳传播复用已存在的小广播输出：规划器沿普通 Inner 等值键建立字段来源关系，以具有业务谓词的小维表为起点，允许已被键域限制的小维表从另一整数列继续发布键域。独立起点须估算不超过1MiB；每个中间来源须是已经选中的、估算解码大小不超过8MiB的单来源 Filter/Project 广播输出，实际完整域传输仍受原有1MiB存储字节上限约束；不复制业务 Join 子树、不增加业务 Stage 或公共协议。目标来源及字段路径要求单消费者；键的只读来源追踪与提前裁剪目标分开证明，来自另一生产分支的可能抛错表达式不因此被删除或重排；无法提前裁剪的生产路径必须已位于现有Exchange物化边界后，防止过滤后的空对端跳过其求值；目标裁剪路径仍保留异常求值屏障。只允许穿过安全 Filter/Project、Inner Join，或外连接的保留侧，不穿过外连接的补 NULL 侧、聚合、窗口、LIMIT 或共享求值屏障。表达式证明沿DuckDB的不会抛错、非易变且一致的求值合同接受安全残余表达式；这不把计算后的派生键当作来源直通列。

选择器的工作队列只扩展从有效过滤来源可达的路径，不把未过滤小表独立当作新起点。编译器同时核对业务依赖和已接纳的辅助依赖，拒绝环、同 Stage、自依赖和多义映射。完整输出的选择/租约仍由原有运行时拥有；没有新增派发或恢复权威。中间过滤未就绪或被省略时，其完整业务输出仍是安全的键域超集，不得误当空集。

收益准入先采用保守的有效过滤来源策略：小型 build 还必须在自己的安全来源链上具有原生 owner 可识别的业务过滤谓词。owner 通过只读回调提供事实，独立 optimizer 规则决定准入；probe 的过滤不能当作 build 的过滤。首期按原始 owned Query 的直接来源实例及当前作用域输入序号，识别 WHERE 中列与常量（包括仅包裹常量的 `CAST`）的比较以及保守的 AND/OR 组合；此处只证明常量侧不引用来源列，不预先求值或吞掉转换错误。不以优化后谓词的存在代替来源证明，Join 推导的值域条件和 `IS NOT NULL`、常量条件不算独立起点；可选动态过滤仅作为从已准入起点继续传播的路径依据。同一输入来源端口重复出现、子查询结果再过滤或无法识别时保守跳过，不能把一个别名的过滤借给另一个别名；无回调也跳过。`runtime_filter_admission` 记录 `skipped_no_reduction` 和后续候选数量。该策略不构造缺失的 NDV，不把存在谓词等同于已测净收益；未筛选但实际键域很窄的 build 也会保守跳过。列统计交集、完整成本模型、运行时暂停及原生过滤对象跨 Task 接入不在此范围。关闭开关仍完全不调用准入回调，不改变固定执行图。

编译附件保留业务 Join，只额外声明 build 输出到原始 Scan 的完整键域限制。单跳有限等待100ms；多跳按已接纳辅助链深度给予100ms/跳、最多1000ms的固定等待期限，重复轮询不续期，超时后照常提交；就绪的过滤输入由当前选中输出绑定到请求。Worker 能力不足时客户端去掉可选扫描准备，仍提交原业务 Task。

普通扫描 SEMI 的候选映射还要求已证明的业务 Join 与目标 Source 不在同一个 Stage；同 Stage 的受管文件裁剪有下述单独条件。Join 身份来自物理候选、执行区域来自 lowering trace；同一 Stage 已能由 DuckDB 沿原有业务 Join 提供本地过滤，不重复添加扫描 SEMI。缺失或多义的 Join 映射保守跳过；此规则只决定可选附件，不修改 Stage/Task 图或业务 Join。`runtime_filter_selection` 记录候选、安装、同区域及多义跳过数量，Worker 的 `optional_scan_input_ready` 记录实际辅助输入准备；采集容器日志必须保留 stdout 和 stderr。

直接日期条件的常量侧即使被识别为有效来源，同 Stage 的文件裁剪仍要求目标受管快照的分区字段匹配，并证明每个目标 Task 都消费这一完整广播；条件不满足时保守跳过。跨查询块的 UNION/CTE 来源也不由该直接来源证明追踪。来源准入、附件安装和实际减少扫描文件是三个独立的验收事实。

<a id="runtime-filter-subquery-partition-pruning"></a>
### 子查询约束的日期广播裁剪

Q58 的三个销售分支用嵌套标量子查询和 `IN` 求目标周。基线 `5073c84d` 在物理规划阶段把普通 Join 封入无流输入的 `ClosedSubquery`；修复后，已有分布式构造支持的 ComparisonJoin 在封闭子查询子节点输出处分界。原样执行随后暴露另一层缺口：三个业务广播来自完整 `date_dim`，不是目标周的 `date_sk` 键域；仅放宽[来源谓词识别](../../src/native_planning/filter_proof.cpp)会得到错误的裁剪依据。

当前[原生逻辑改写](../../src/native_planning/physical.cpp)仅在 RightSemi 的普通等值键直接属于下层纯 Inner Join 的一个输入、输出列编号和类型保持一致时，把半连接移到该输入上；生产侧标量子查询仍由原计划求值。过滤后的日期维表输出成为事实表业务 Join 的实际 Broadcast build，[选择器](../../src/optimizer/runtime_filter.cpp)将已选完整 RightSemi 输出视为候选键域。受管文件裁剪沿现有可选准备读取选中输出；AQE 修订后逐项重核目标计算、来源文件、生产 Schema 和原业务 Broadcast exchange 的完整覆盖，失配或版本失效则扫描原文件。编译与修订重核共用[完整广播消费判定](../../include/lemo/plan/broadcast_coverage.hpp)，不能把来自相同 Stage 的另一条广播误认作业务 Join 的键域。固定 Spark 4.0.1 `PartitionPruning.scala`/`PlanDynamicPruningFilters.scala` 提供“过滤侧完整域、可复用广播或独立子查询、无收益则放弃”的依据；本项目只复用业务侧真实过滤输出，不复制子查询或增加业务 Stage。DuckDB 2.0.0 `filter_pushdown.cpp`/`pushdown_semi_anti_join.cpp` 的过滤下推发生在 Join 重排前，尚不处理重排后出现的 RightSemi；本项目补此窄范围重排。上游源码已静态阅读，未运行上游测试。

验收以原样 Q58、同一快照和资源对照开关核对三表实际打开文件及有序结果；空域、NULL、标量子查询错误和广播版本失效属于本机制的失败边界，未经相应验证前不能外推为完整覆盖。

<a id="runtime-filter-shared-aggregate-partition-pruning"></a>
### 共享周聚合的日期分区裁剪

**未实现目标，已接受待实施。** Q59 的两个分支分别用月份条件筛选周，随后消费同一个 `wss` 聚合。当前 [Runtime Filter 选择器](../../src/optimizer/runtime_filter.cpp) 在聚合和共享求值路径停止追踪，原样 Q59 记录 `candidates=0`、`installed=0`。本地开关对照均打开 151 个分区、181 个文件，100 行与 DuckDB 同序一致。复现用统一 runner 的 `pg_iceberg_master_scan`，设置 `LEMO_MASTER_SCAN_DAILY_QUERY=q59`。

Spark 4.0.1 本地对照使用同一批 75,500 行销售数据，按 `ss_sold_date_sk` 重写为 151 个 Parquet 日期分区，并显式保留该键的 BIGINT 类型。原样 Q59 在 DPP 关闭、DPP 开启及 DPP+AQE 开启时均返回相同的 100 行；前两组销售 Scan 均读取 151/151 个分区和文件，AQE 最终计划中的两个销售 Scan 也只有 `IS NOT NULL` 分区条件，没有动态裁剪表达式。Spark 将共享聚合展开为两个销售分支，常规 DPP 未从下游月份条件推导出完整日期键域。因此本目标是超出该对照中 Spark 常规 DPP 的跨聚合约束推导，不能当作既有 DPP 规则的遗漏来修。该对照重写了物理文件布局，不用于比较 Spark 与 lemo 的文件数或耗时。

后续证明共享聚合所有消费者所需分组的并集，将周键映射成完整日期键域，再评估能否复用已有固定快照的 Split 裁剪。跨月周须保留参加该周聚合的完整日期，任一消费者缺少安全约束时保留原扫描。验收覆盖原样 Q59、两个分支的不同月份条件、跨月周及存在未受约束消费者的反例。

<a id="runtime-filter-partition-pruning-validation"></a>
### 受管分区裁剪的性能与恢复验证

**证据缺口，待专项验证。** 2026-11-16 本地 SF10 先关后开各执行原样 99 条 SQL 一轮，共用构建、双 Worker 配置及三张销售表的销售日期快照。两轮各成功 99 条，按该次要求记录了返回行数，省略 DuckDB 结果比对。开启时 41 条触发裁剪，其中 40 条实际少打开 Parquet 文件。累计 SQL 耗时为关闭 571.7 秒、开启 548.1 秒。未触发裁剪的 58 条累计从 339.2 秒变为 344.7 秒。本轮报告位于 `runs/pg-iceberg-vcph_nx3/pruning-sf10-comparison.html`，单轮先后顺序和本地缓存波动仍需控制。

验证优先核对首次 manifest 保留分区值及派发取键成本，使用固定快照交替运行开关，分别比较全量与触发裁剪的查询。真实 HDFS 仍需补同配置测量和广播失效故障注入，核对旧 Attempt 输出撤销、新版本重筛及无法取键时的保守扫描与查询正确性。本次销售日期布局的 Q62 使用发货日期过滤，发货日期分区已有独立小样本对照。

### 原生消费及成本

首期传输复用完整的小型广播输出，而不是自定义 Bloom 二进制或 master 构造的 IN 数组。扫描 Worker 以这些已核验文件绑定 DuckDB 原生 SEMI 键域限制，保留探测行的重复数、普通等值的 NULL 语义和完整空域语义，再在最终 Worker 逻辑计划上调用固定 DuckDB `JoinFilterPushdownOptimizer` 连接原生 Join/Scan。所有匹配、哈希构造、扫描过滤及 spill 由 DuckDB 执行；不添加逐行回调或 Task I/O 编解码层，不重新解析业务 SQL。该额外 SEMI 是原生键域消费适配，不替代后面的业务 Join。

完整小输入可能在多个 Worker 上重复准备，并增加下载、绑定、原生哈希构造和扫描等待；缓存命中不等于这些成本消失。`optional_scan_input_ready` 记录准备耗时与目标位置，跳过记录说明原因。收益须比较扫描/Exchange 输出与端到端成本，不能由过滤器生成或绑定成功推断 Parquet 裁剪成功。首期不承诺 Bloom、分区 build 合并、运行中推送或迟到更新，也不移植 Doris 的全部执行恢复机制。

已取得的辅助输入绑定具体生产 Attempt、incarnation、端口/分区、Schema 和摘要，租约覆盖扫描执行。后续生产位置丢失不改变已验证不可变内容；未取得的可选输入可以省略。正在计算时发生的本地读取错误不伪装成已过滤成功；业务输入恢复仍只由原有数据依赖驱动。

### 上游依据与验证边界

多跳选择对照 Spark v3.5.2 的 `InjectRuntimeFilter.scala`（等值键、选择性来源和成本准入）与 `InferFiltersFromConstraintsSuite.scala` 的多表 Inner、Full Outer 反例；消费对照固定 DuckDB v2.0.0 的 `join_filter_pushdown_optimizer.cpp`、`pushdown_inner_join.cpp` 和 `join_filter_pushdown.test`、`join_filter_build_side.test`。采用安全键关系和原生SEMI消费；保留区别是复用已有小广播输出逐跳传播，不复制Spark子查询、不跨进程传递DuckDB动态过滤对象。未执行上游测试。

实际核对 Doris `3.0.8-rc01` 提交 `09b0cc49a60ffdd444df3e40e5f3dc180299b561` 的 `RuntimeFilterGenerator`、`RuntimeFilterPushDownVisitor`、`IRuntimeFilter::publish`、`RuntimeFilterMgr` 与 `RuntimeFilterConsumer`：采用规划证明过滤关系、只使用完整生产域、过滤可选和有界等待的语义。不同之处是本项目不从引擎内部抽取哈希状态、不设置独立过滤合并服务，首期复用现成的小广播文件且只在启动前绑定。

收益准入另核对同提交的 `RuntimeFilterPruner::visitPhysicalHashJoin/visitPhysicalFilter/isEffectiveRuntimeFilter`，采用有效业务过滤来源准入及无依据时保守裁剪的策略。Doris 的列统计 NDV 交集分支和有效过滤器传播未移植；本项目使用更窄的原生谓词识别，并排除仅由 Join 产生的非空守卫，不承诺与 Doris 选择相同候选。未运行 Doris 上游测试。

实际阅读固定 DuckDB v2.0.0（源码归档 SHA-256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `join_filter_pushdown_optimizer.cpp`、`physical_hash_join.cpp` 和对应头文件，以及 `test/optimizer/pushdown/join_filter_pushdown.test`、`test/sql/join/external/external_join_runtime_filter.test`。复用原生动态过滤的类型/Join 限制，保留 build spill 与错误估算不能丢失匹配行的约束；未运行上游测试，也未证明完整 Doris 机制迁移。仓库聚焦测试入口为 `runtime_filter_contract`、`physical_optimizer`、`task_protocol`、`master_control`、`master_control_recovery` 和 `native_runtime_filter`；实际报告才是运行证据。

## Shuffle

Shuffle 职责为中间数据写入、完整发布、存储与索引、块集合读取、统计交接和释放。当前控制能力在 master 侧，数据能力内置于 Worker；计算数据路径为生产 Worker 的 artifact 服务 → 消费 Worker，master 不常规中转或全量镜像中间 payload。尚无独立 Shuffle 服务或已冻结第三方插件 ABI；同 Worker 的不可变 artifact 可直接借用，远端按已绑定的 RPC 地址下载。

读写契约区分逻辑数据身份与当前位置，并表达 Exchange、生产 Attempt、桶及可独立读取边界。当前读取范围组合生产者集合与桶集合，最小粒度是一个生产 Attempt 在某端口/桶的完整 Parquet payload。Consolidated 的物理段共同承载一个完整逻辑 payload，段本身不保证可独立解码；读取端按不可变索引还原逻辑字节，不提供任意远端范围请求。

Worker 对下载并发和输入暂存分别准入：成功地址的读取许可覆盖下载和摘要校验；主位置失败先释放原许可，再按备用地址实际端点重新申请全局/每 owner 许可。私有磁盘输入按有界窗口预留；每个进入计算的块须先完整验证，窗口可淘汰并按固定身份重新获取，额度覆盖窗口持有直到清理确认。取消及异常须先停止并等待在途读取，再删除私有输入并归还预算；删除失败不能当作容量已释放。消费者输入副本与生产者的有效 Shuffle 输出生命周期分别管理，输入清理不撤销输出选择权威。

<a id="shuffle-functional-contract"></a>
### Shuffle 功能契约

本节维护可观察的数据、失败与生命周期行为；下节说明实现组件及架构机制，详细布局和预算分别在后续专节与协议参考维护。

master 调度选择有效 Attempt；Shuffle 提供布局及块访问，OutputTracker 持有选中输出与派生有效统计；AQE 决定下游读取映射。统计仅将已选完整输出计入有效规模，不合计失败和重复 Attempt。空结果与未知统计分开。

运行期间的依赖修复、已终结结果的交付故障与 master 重启分别处理。暂停 Portal 时计算可能已终结，不能用删除终态记录模拟运行中故障。依赖修复依据当前内存图和有效选中输出；master 退出后未完成查询失败，旧日志、计划和结果文件不能授权接管。

自适应读取映射必须在消费阶段首次派发前完成证明核验并安装到查询内存，绑定原计划身份、产生统计的 generation 与完整选中 Attempt 集合。运行期间的依赖修复核对当前有效任务定义与选中输出，不从旧磁盘回执重放查询。历史统计只证明决策来源，不授权复用已失效数据；重试保持已安装读取映射及单调 Attempt。已派发阶段不得以改写任务数替换原身份空间；master 退出后未完成查询失败。

任务专属片段的限制应针对本次改写域：当前单输入合并只改写使用共同 Stage 片段的消费阶段及可证明逐行组合的下游；任一被改写阶段含任务覆盖片段时保守拒绝。未改动的生产者覆盖片段不构成全图禁用理由，其定义及输出契约保持，运行期间的依赖修复仍按当前内存图和有效选中输出重验候选。Join/倾斜候选保留各自独立限制，不由此放宽。

改变中间消费任务数时，后续依赖引用必须同步调整；整条受影响消费链均须未派发，不能只更新生产者而让旧消费者重复读取合并输出。聚合结果的验收边界继续保留；对可逐行组合的后续阶段可同步重映射，对需要成对分区或新分布的后续操作须另证等价变换。

Hash 等值 Join 的合并必须共同考虑两侧有效物化，保持相同桶集合的成对读取，并证明键类型和哈希布局相容。仅取得一侧统计不足以授权双侧变换；两侧 generation 和选中 Attempt 均须进入决策及恢复核对。倾斜拆分还须表达被复制侧和配对关系，不能当作普通桶合并处理。

中间 Shuffle 空桶使用 [Task57 显式空块](../reference/protocols/task.md#task57空-shuffle-块) 合同：完整发布仍覆盖每个桶，消费端仅对已选中的空块构造 typed empty，不创建空 Parquet、下载或额外逐行处理。最终结果与表写入继续遵循各自文件合同。

### 通用 Broadcast 对象、共享与生命周期

通用 Broadcast 是查询内固定、不可变的完整消费域，不限于 Join 哈希表。Worker 缓存入口统一接收完整 `BroadcastObject`，单块域也显式携带生产者身份、Schema 和内容版本，不从单块下载请求合成广播身份。Coordinator 在依赖就绪后从 `StageOutputTracker.inputs()` 的不可变选中记录派生描述，不增加输出选择账本。普通 Broadcast 和 PartitionPairs 的缓存资格沿原计划读取种类派生；后者描述本 Task 的完整配对消费域，不冒充全表广播。描述随 Remote9/10 进入规范重放及 protobuf；当前 Worker 拒绝只有逐块缓存资格、缺少完整对象的广播请求，历史 Remote7/8 仅保留解码，不允许绕过对象围栏。描述包含：

- `id`：master 会话、查询、固定计划摘要、Exchange/读取种类和生产输出坐标派生的逻辑身份；消费 Task/Attempt、端点和本地路径不参与。
- `version`：逻辑身份、查询、Parquet payload 合同、完整 Schema，以及按出现顺序排列的生产 Task/Attempt、Worker incarnation、输出端口/分区、字节数和选中摘要的指纹。重试更换生产 Attempt 得到新版本；输入索引仅作消费路由，不参与版本。位置变化不授权另选输出。
- `port/schema/blocks/empty_blocks`：消费端口及其完整有序覆盖。重复出现保留，禁止去重或新旧版本拼接；空域保留 Schema；显式空块不读取 payload，但保留生产 Attempt 证明并参与版本。接收方核对端口覆盖、Schema、查询、选中摘要及版本，不仅检查指纹格式。

Worker `BroadcastInputCache` 在通用任务私有内存分配之前按 `(query,id,version)` 查重；内存和磁盘是同一条目的驻留介质。共享内存沿 `ShuffleInputStore` 的 Worker 全局接收/驻留预算，额度绑定到共享数组的最终释放，不因缓存条目或某个路由先退出而提前归还；磁盘沿广播缓存预算；同一对象可按块分别驻留。一次为完整对象取得不等待的驻留准入，不能带部分磁盘预留等待同预算空间。内存、磁盘或身份额度不足时可驱逐无读者副本；准入丢弃暂定预留，在锁外删除返回后重新核对退役、同键加载、完整介质选择和全部额度，不沿用锁外操作前的判断。对象与其退役标记按同一个身份计数，上限 4096，保证已接纳对象在满额时仍可退役；并发共享加载上限 64。准入仍不足回退既有任务私有输入，保持原固定来源/摘要。Broadcast接收副本不做内存到磁盘后台迁移或通用LRU；借用的生产端受管块仍服从其独立驻留合同。

一个 Task 的多个广播对象以最多4个准备线程并行取得，需远端读取的同一对象仍由缓存的唯一 loader 加载，所有网络读取共享 Worker 全局/owner 许可；任一准备失败会取消本组等待并 join，已经完整验证的缓存对象继续服从原驻留及读者合同。已取得普通输入内存额度的预取在广播等待前启动，磁盘读取保持在窗口暂存准入之后，小工作集预取、大工作集按需获取；没有先持部分磁盘额度再等待扩大预留。引擎输出发布前检查两组预取的全部结果，取消先排空读取。固定 Spark v4.0.1 `BroadcastSuite` 多线程访问及 `TorrentBroadcast` 按对象加载锁提供独立对象可并行、同对象共享加载的依据；这里不新增无界下载线程或另一套网络额度。

对象 `loading → ready` 只在全部块校验成功后发布；部分成功不向消费者开放。加载线程归缓存所有，各调用者独立登记需求、可取消等待；首个调用者取消不影响其他等待者，最后一个等待者取消可中断加载。完成/失败线程随条目回收，缓存析构先取消并 join，不能越过读取预算的寿命。文件适配器仅给各 Task 绑定私有路由及取消/错误回调，不能把某一消费者回调写进共享缓冲。共享失败按块序号重新映射每个消费者自己的输入索引，保留 FetchFailed 精确恢复入口。

对象有效性与驻留分开：

| 操作 | 新获取与在途读者 | 回收责任 |
|---|---|---|
| 释放消费租约 | 对象有效，其他消费者不受影响 | 可继续缓存 |
| `unpersist(query,id,version)` | 标记当前副本待驱逐；已取得/正在取得的读者排空，期间新调用可回退私有输入；删除后可重新加载 | Worker 回收该版本的驻留资源，不删除生产输出 |
| `destroy(query,id,version)` | 先登记该精确版本退役标记，禁止新获取/私有回退；取消未完成加载，已有可读 payload 的消费者继续持有 | 排空后删除；退役标记保留到查询清理完成，其他版本不受影响 |
| 查询/注册关闭 | 既有 Worker 查询/注册围栏阻止新接纳，任务取消/退出后清理全部对象 | 删除失败保留条目和额度，由维护线程重试 |

`NetworkClient.broadcast_lifecycle` / Worker `BroadcastLifecycle` 提供 incarnation 围栏下的对象级驱逐/退役交接；返回 `closed` 或 `draining`，后者需重试核对，不能当作围栏已安装或副本已删除。该操作与查询/注册清理共用 cleanup claim，锁外执行文件删除；查询已关闭但仍排空时继续回复 draining，避免查询最终清理后重新插入退役标记。调用者须先停止给新 Task 绑定将退役的版本；RPC 只核对共享缓存的读者与删除；私有回退副本继续由原 Task 生命周期回收。RPC 不选择有效版本、不取消业务 Task，也不触发重算。当前 Coordinator 在查询结束统一清理，没有新增基于下游完成的提前退役策略。对象退役和删除完成不能混为一谈。

本地驱逐后沿同一固定内容重新获取；加载时摘要不符或单个地址不可达先沿固定备用地址处理；全部合法来源不可用才按原输入编号交现有 `input_lost` / DAG 修复。资源准入失败与消费者取消不报生产数据丢失。OutputTracker 仍决定当前有效选中输出；DAG 仍核对陈旧失败、失效范围和精确补算。替代 Attempt 形成新版本，旧缓存不能自行延长旧选中输出的有效性；普通单输出路径已验收下游不因随后退役而撤销；多输出共享计算按下述一致性回滚合同撤销全部传递下游候选。

固定上游依据为 Spark **v4.0.1** 的 [BroadcastManager](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/broadcast/BroadcastManager.scala)（ID/缓存）、[TorrentBroadcast](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/broadcast/TorrentBroadcast.scala) 的 `readBroadcastBlock`/按 ID 的加载锁、分块验证与存储，[Broadcast](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/broadcast/Broadcast.scala) 的 `unpersist`/`destroy` 区分，以及 [BroadcastSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/broadcast/BroadcastSuite.scala) 的惰性获取、并发对象实例共享、磁盘缓存和驱逐后复用/退役后拒绝场景；均静态阅读，未运行上游测试。采用稳定身份、单次加载、介质共享及有效性/驻留分离；lemo 保留 Worker 生产 payload、显式预算/RAII 和原查询围栏，不迁移 Driver 集中物化、JVM 弱引用或 GC 清理。本轮不实现多节点副本登记/再次分发、DuckDB 解码或 Join 执行对象共享，也不声明迁移 Spark MemoryStore 的全部淘汰、网络重试和 SQL BroadcastExchange 机制。

任务结束不等于 Shuffle 可释放，查询协调根据依赖及恢复需要组织释放。Worker 失联不直接证明独立 Shuffle 数据丢失；输出不可用时向 master 报告，由执行层组织重算。Shuffle 不决定表事务、Join 策略或任务拆并算法。

<a id="broadcast-hit-loading-request-cost"></a>
### Broadcast 缓存命中与加载准备

`BroadcastInputCache::acquire` 先校验完整内容版本和每块选中 Exchange 证明，再查同版本缓存。首次查找即命中已有 ready/loading entry 的调用直接复用 entry，不构造私有 `ShuffleReadRequest` 数组或本地借读槽。仅首次发现 miss 后，才在缓存锁外构造加载准备；重新加锁后重复 stopping、退役及同 key 查找，另一个调用已安装的 entry 优先于本地准备，随后仍按原路径重检并发准入与额度。先 miss 后在重检中命中的竞争者可能已构造私有准备，不承诺消除此类竞争成本。未移除完整版本核验、每块消费租约或 Task 路由，不能宣称命中路径的全部工作变成 O(1)。

采用固定 Spark **v4.0.1** `TorrentBroadcast.readBroadcastBlock` 先查 cachedValues、miss 后获取块的惰性边界，保留上述既有单加载者与驻留/有效性分离；实际对照 `BroadcastSuite` 的多线程访问、单 executor 单实例、内存受限复用和 unpersist/destroy 断言。lemo 继续使用 Worker 生产 payload、既有全局缓存锁重检、预算/RAII 及查询围栏，不引入 JVM 值反序列化、弱引用或 Spark 分块重传机制，未运行上游套件。

`worker_shuffle_contract` 覆盖 ready 内存/磁盘命中、同 Worker 本地借读、loading 共享与取消、驱逐准入竞争、destroy/退役、失败输入映射及清理；命中仍拒绝无来源证明请求，并保留取消检查。这里只确认移除了已命中调用中丢弃的加载准备对象，未量测分配、准备延迟、CPU 或端到端收益。

<a id="shuffle-architecture"></a>
### Shuffle 架构与端到端交接

```mermaid
flowchart TD
    P[master 规划：Exchange / 桶域 / ProducerPartition] --> SM[ShuffleManager：布局与生命周期]
    W[生产 Worker：批次 Writer / 完整候选 / artifact 发布] --> TS[TaskScheduler：验收并选择 Attempt]
    TS --> OT[OutputTracker：唯一有效输出与位置 / 摘要 / 统计]
    SM --> BR[ShuffleBlockResolver]
    OT --> BR
    BR --> C[Coordinator：固定 RemoteTask 输入及摘要]
    C --> R[消费 Worker：缓存 / 暂存 / ShuffleReader]
    W -->|完整逻辑块的 gRPC Download| R
    R --> E[固定原生片段 / DuckDB]
    R -->|带输入编号的 FetchFailed| DAG[DAG：核对当前生产者并修复依赖]
    DAG --> OT
```

| 层次与源码 | 拥有的状态和架构边界 |
|---|---|
| 规划与任务协议 | Exchange 身份、Schema、桶域及生产者引用属于工作定义；ProducerPartition 不预先指定某次 Attempt 或当前位置 |
| [ShuffleManager / Resolver](../../src/master/query/shuffle_manager.cpp) | 查询级布局登记及 Active→Retiring→Released；按 Exchange 校验生产者/桶，解析完整块。Manager 不保存第二份选中输出，不执行远端删除 |
| [OutputTracker](../../src/master/query/output_tracker.cpp) | 保存已选完整 Attempt、Worker 归属、逻辑块位置/字节/摘要及派生统计。Worker 成功、存储路径存在均不能自行登记为有效选择 |
| [StageOutputTracker](../../src/master/query/stage_outputs.cpp) / [Coordinator](../../src/master/query/coordinator.cpp) | 短期待交接选择收集后进入 Tracker；消费 Stage 就绪时取得不可变选中记录引用，调度准备管线逐 Task 按 ProducerPartition 展开 RemoteFile 和 input_sha256，广播/倾斜缓存资格独立标记。`StageOutputTracker::input` 通过 `ShuffleBlockResolver::block` 逐块解析。 |
| [Worker Writer](../../src/worker/duckdb_shuffle_writer.cpp) / [物化存储](../../src/worker/shuffle_io.cpp) | Writer 按既定布局写完整候选；materialize_shuffle_outputs 返回与 manifest 同序的位置索引，Direct 保留文件，Consolidated 使用容器区间；开启受管输出时使用不可变字节句柄及其驻留store。全部 artifact 登记后才报告成功，随后仍须 master 选择 |
| [ShuffleReader / ReadBudget / Cache](../../src/worker/shuffle_io.cpp) | Reader 拉取并校验不可变 payload；ReadBudget 管私有输入字节与全局/owner 并发，缓存持有独立预算和消费租约；URI 和 empty 输入绕过文件 Reader |
| [通用 transport](../../src/transport/server.cpp) | 根据服务端 artifact key 提供受管字节、整文件或固定区间流，批量登记与 reader 撤销/排空；不解释 Exchange、不选择 Attempt，也不创建复制副本 |

选中 Attempt 接纳时，从完整 Manifest 派生 `(port, partition) → 输出序号` 的不可变索引，Task 绑定与块解析复用它，不逐次扫描全部桶。索引不进入协议、检查点或选中身份，重放及替代 Attempt 均从已验证 Manifest 重建；旧输入快照保留自己的索引。固定 Spark v4.0.1 `IndexShuffleBlockResolver.getBlockData` 的分区索引定位提供按块坐标解析的依据；lemo 使用多输出端口索引，保留完整 Stage 就绪与原有 Attempt 校验。

`OutputTracker::block` 与 `ShuffleBlockResolver::block` 始终要求生产 Stage 完整就绪；没有跳过检查的参数。取得消费 Stage 输入快照同样要求所有被引用生产 Stage 完整就绪。部分选中输出的观察使用 `selected()`，不授权下游绑定。

正常读取按如下顺序交接：生产端完整候选及服务发布 → 调度选择完整 Attempt → Tracker 登记 → 依赖就绪及消费任务绑定 → Worker 本地块借用或远端内存/磁盘获取、长度与选中摘要核对 → 原生片段消费。远端 Shuffle 优先预留 Worker 共享内存缓冲；块过大、额度不足或分配失败时落盘，磁盘路径先写临时文件再改名。完整字节和内容摘要都合格才接受输入。缓存命中只省重复下载，不改变逻辑消费次数或输出权威。

备用位置只用于同一选中块：Reader 支持 RemoteFile 的主/备用地址，但正常中间输出不自动创建 master 镜像，也未部署自动多副本服务。存在 fallback 字段不表示每块都具备备用副本。读取失败先保留输入索引交给 DAG，DAG 对照当前生产者及失效关系，Shuffle 层不自行选择另一个 Attempt；已完成下游不因上游随后失效而回滚。

AQE 可在未派发消费链上重映射完整桶/生产者集合；StageOutputTracker 更新有效任务时先构造修订 ShuffleManager，再沿原安装路径更新 Tracker、Manager 和计划。它不是跨多个对象的持久原子事务，异常安装边界由[master AQE 设计](master.md#adaptive-plan-evolution)维护，不在 Shuffle 层引入另一套恢复权威。

当前没有按 Stage 或逐块引用计数提前回收生产输出；查询清理先停止消费者和重试，再组织 Worker close、文件读者排空及 Manager/Tracker 释放。Manager 的 release 清内存布局，既不证明远端文件已删除，也不清除独立结果租约。输入副本删除、生产输出释放和 master 选中引用失效分别处理。

<a id="result-retention-fingerprint"></a>
独立结果保留的首次 `ResultStore::hold` 先持有原 Attempt 元信息读者，在 Worker 状态锁外按完整 Task/output 身份取得本地 artifact 读者；仅当buffer身份（若有）、物理文件、偏移、逻辑长度和完整段索引与来源一致时复用已验证 SHA256。普通文件每次取得artifact读者均先复验逻辑区间摘要，身份戳不能免除扫描，核验沿[传输合同](../reference/protocols/transport.md)执行。没有登记或没有闭合文件回执时仍完整计算逻辑payload摘要；受管输出由发布时验证的完整回执交接，预期摘要不符或登记布局变化明确拒绝。验收后重新核对 Attempt 有效性，再建立独立结果租约；配额、硬链接/段提取、失败删除及重复 hold 的原合同不变。文件路径由transport完成一次内容复验后向ResultStore交接，避免调用方再重复扫描；不可变buffer保留回执复用。不代表SQL总体性能收益。

本地读者持有与失败释放对照固定 Spark v4.0.1（提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `BlockManager.getLocalBlockData/getLocalBytes/doGetLocalBytes/handleLocalReadFailure`、`DiskStore.put/getBytes`，以及 `BlockManagerSuite` 的disk/memory getLocalBytes与SPARK-15736丢失文件、`DiskStoreSuite`的读出字节一致性断言。采用读前取得持有、成功交给消费者、失败释放的边界；Spark的本地磁盘路径并无本项目按文件戳缓存SHA256的机制，不将其描述为摘要实现的来源。lemo保留自身选中SHA256合同，对带回执文件每次借用在锁外复验精确逻辑字节，允许内容未变的硬链接操作；不移植JVM BlockManager，也不声称避免任意借用后的外部改写。未运行上游测试；本项目 `worker_input_budget` 覆盖不变/陈旧文件戳、恢复mtime、硬链接和失败释放，`worker_result_store` 独立覆盖结果保留的文件回执/无回执路径、整文件/连续段/离散段及取消边界。

元数据共享核对 Spark v4.0.1 的 [MapOutputTracker.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/MapOutputTracker.scala)（ShuffleStatus、登记/失效、按 reduce 范围展开）、[SortShuffleManager.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/shuffle/sort/SortShuffleManager.scala) 的 getReader、[ShuffledRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ShuffledRDD.scala) 的 compute，以及 [ContextCleaner.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/ContextCleaner.scala) 的 registerShuffleForCleanup/doCleanupShuffle。采用 Tracker 单一权威、消费时展开和显式撤销；lemo 使用进程内不可变共享记录及查询结束清理，保留精确大小/摘要和既有 Worker Task wire，不引入 Spark 的压缩 MapStatus、广播缓存或 JVM 弱引用清理。静态阅读 [MapOutputTrackerSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/MapOutputTrackerSuite.scala) 的登记/注销、重复 map 失效和 epoch 更新后获取失败断言；本轮未构建、未运行本项目或上游测试，也未核验 Spark 全部清理故障测试。

固定上游机制与保留差异由[源码依据](#固定上游实现依据与保留差异)和[批次分桶对照](#shuffle-partition-boundaries)维护。这些依据不覆盖 External Shuffle Service、Spark 全套 sorter/spill 或网络流式 Exchange；未明确部分只保留目标与待解问题。

### 共享 Shuffle 依赖

<a id="shuffle-dependency-metadata"></a>

<a id="shared-shuffle-dependencies"></a>
生产 Exchange 保存一次有序 map Task ID 域、输出端口及原始 bucket 数。消费者的 `SharedShuffleRead` 只保存 map ordinal 半开区间和 bucket 半开区间；非连续 Task ID 通过共享域映射，不按 ID 加减推断。窄依赖和旧平铺计划保持原格式，新的 Exchange lowering 不构造每个 reducer 的 map 块向量。规划预算统计实际保存记录，原单项、累计、字节和逻辑输出块上限不变。

AQE coalesce 合并相邻读取区间，保留原始 bucket；skew 使用 map 子区间与分区配对合同；广播转换保留完整 build 域及各 probe map 域。生产 Task 数变化时重新绑定完整 map 域，不能未经证明搬用部分 map 范围。完整性校验对读取矩形做区间扫描，证明无缺失、重复和跨桶读取；配对算子证明两侧分组乘积覆盖，不枚举其块对。关闭 AQE 的基础计划同样使用共享依赖并接受相同校验。

校验展开原生执行区域时，共享读取和生产 Exchange 域都使用该校验视图重绑定后的节点与端口。复用校验结果时，map 或 bucket 区间变化会触发重新校验。

`OutputTracker` 仍是选中输出的唯一权威。Coordinator 在控制回合从已接纳输出生成不可变 metadata lease：token 绑定查询、Exchange、完整 map 域、每个选中 Attempt/incarnation 和输出内容摘要；每个 Exchange 共享一次。Task 派发只带 token、范围与 metadata endpoint。`Cluster.ShuffleMetadata` 每页最多128块，Worker 以完整 token/范围/cursor 为键保留1 MiB有界派生缓存，按原始 bucket/map 顺序解析。lease 由 Task factory/发送请求持有，注册表只留弱引用；旧读者不会混入新 Attempt。退役、查询取消和 RPC 错误仍被检查，不引入第二份恢复状态。

Worker 在接收边界生成当前 Task 的实际文件句柄集合，逻辑 Task 输入槽不展开。空块检查 SHA-256 空证明后不下载；非空块继续走既有有界下载窗口、同机借用和完整内容校验。共享 Broadcast/配对 build 读取在接收端适配已有查询内原子对象缓存，缓存键包含选中快照与范围；不把逐块地址重新塞进派发请求。运行时当前读取集合仍与实际块数成正比，真实输出清单/统计仍可能是 M×R，这不是把所有 Shuffle 元数据降到 O(M+R) 的声明。

下载失败回传逻辑 input 加实际 producer Attempt、incarnation、端口、bucket 和 snapshot。DAG 根据该 Task 原绑定范围及当前选中输出核对：当前失效输出触发原有 Stage 修复，已进入修复的重复事件合并，旧 Attempt 的迟到失败不能撤销替代输出；恶意或不属于原读取域的身份拒绝。重算沿原 DAG 围栏和整 map Task 重试，不由 metadata 服务选新输出。协议版本和兼容见[计划格式](../reference/protocols/execution-plan.md)与[传输](../reference/protocols/transport.md)。

2026-11-10 的共享依赖验证覆盖 10001 个 map 的元数据、两个微型非空块的真实 Worker 读取、失效输出与替代 Attempt、含 NULL 和重复行的结果对照，以及 AQE 和恢复路径。SF1000 的规模证据限于 [Q2 只规划验收](physical-plan.md#sf1000-q2-task-input-validation)。10001 个 map Task 同时运行及 28 Worker 执行均未在该次验证中覆盖。

固定上游为 Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际读取 `ShuffledRDD` 的共享 `ShuffleDependency`/reader，`ShuffledRowRDD` 的 coalesced/partial-reducer partition specs，`MapOutputTracker` 的按范围查询、epoch与缺失输出处理，`DAGScheduler` 的 FetchFailed/Stage attempt 围栏，以及 `BlockStoreShuffleReader` 的有界拉取；另读 `CoalesceShufflePartitions`、`OptimizeSkewedJoin` 和对应 suite、`MapOutputTrackerSuite` 缺失/注销断言、`DAGSchedulerSuite` 失败重试/迟到失败断言。采用共享依赖、范围读取、唯一选中状态与失败围栏；lemo 使用 C++ 原生片段、不可变 token 分页及既有 DAG 恢复，而非 JVM broadcast/taskBinary、Spark epoch缓存或 External Shuffle Service；没有运行上游测试。

#### Shuffle 代码问题与待验证项

以下区分当前限制、静态性能/清理风险与受控损坏测试失败；不据此认定正常查询已发生错算。读许可公平按下表区分共享执行器及直接许可接口的受控验证边界；2026-11-05 在 `4bada02f` 补核 `server.cpp` 的窗口准入、`shuffle_window.cpp` 的完整块获取/回读、`output_writer.cpp` 与 `output_fingerprint.hpp` 的容器段写出及 `materialize_shuffle_outputs` 的回执校验，移除完整输入一次暂存与事后合并目录的旧限制。相关测试源码存在，不作为本次运行通过证据；其余条目保留原证据边界。

| 问题或限制 | 已核对事实与影响 | 后续证据需求 |
|---|---|---|
| <a id="shuffle-q4-plan-capacity"></a>SF1000 Q4 规划容量未复核 | 2026-11-09 在 28 Worker、256 分区、AQE 开启的配置下试跑一次，约 4.664 秒时在规划阶段触发当时 100 万项预算的 `physical graph metadata limit`，未派发 Task，也未留存两个计数。共享依赖修复后的规模验证限于 [Q2 只规划](physical-plan.md#sf1000-q2-task-input-validation) | 按 Q4 原输入单独复核规划容量 |
| 块数量与请求放大 | 非空桶是独立完整 Parquet 块；Task57 中间输出的空桶保留逻辑清单但不创建 payload 或发起下载；Consolidated 只减少物理文件数，非空块仍逐逻辑块请求和消费暂存 | 大生产者数×桶数下的清单、请求、空桶开销及正常Task准备、Worker绑定/解码耗时 |
| 同机复制及大输入准入 | 普通同 Worker 输出按 artifact key 借用受管字节、原文件或精确容器段；完整广播统一经过对象接收/共享路径，同 Worker 广播命中本地不可变 artifact 时直接借用，未命中或需备用地址时才接收副本；远端优先内存、容量不足落盘。磁盘私有输入按有界窗口预留，单块完整验证后按原生读取需求交接；逻辑句柄允许回读被淘汰的块 | 同机网络/磁盘复制、单块超限、窗口回读流量和多个消费者持有预算的进展；不以磁盘实际减少推断账本已释放 |
| 输出持有与磁盘峰值 | 没有逐块提前释放；Consolidated 通过物理段索引直接写容器；缓冲 Writer、必要 spill 和独立结果保留仍有各自持有成本 | 高桶数、长查询、倾斜与消费暂停时的磁盘/RSS/FD 峰值；输出外围统一额度缺口同时见[Worker 问题](worker.md#task-execution-architecture) |
| 清理扫描及删除反馈 | transport.erase_artifacts 从有序表 lower_bound 定位前缀区间，仅遍历匹配对象，保留在途 reader 的退役/排空；当前 Writer 不再建立事后合并的临时桶目录；Attempt 私有目录由 Worker artifact 清理路径负责，删除失败保留清理责任及额度 | 大前缀区间下锁持有与关闭延迟，删除失败后的诊断及重试；撤销成功不能替代远端物理删除确认 |
| <a id="shuffle-read-fairness"></a>读取接纳公平性的生产验证边界 | 共享执行器限制批次与owner已接纳份额，并对批次及批内owner轮转；读取额度不足的owner留在原调用者待办中，不占工作线程。主备切换归还原份额后重新接纳。机制和受控夹具见[共享执行器](#shuffle-prefetch-thread-creation)；阻塞式 `reserve_read_for` 仍是直接许可接口，当前源码调用者为测试，不以其50ms等待解释正常下载 | 有限竞争下的轮转机会不等于Query级严格公平或任意负载无饥饿。仍需生产队满频率、owner/批次等待分布、动态到达与慢回调的数据；不扩大总容量、不提前占部分读取许可、不改变取消排空 |

<a id="shuffle-write-cost-breakdown"></a>
##### Shuffle 写出耗时细分与性能优化

**分类：性能归因与优化候选；状态：按用户决定暂缓，后续专项处理，不纳入自动修复或优化选题。** 当前继续保留 Parquet 生产编码；既有格式对照没有证明换成原生批次格式能稳定改善整个 Shuffle。原生编码节省的时间可能被更大的传输量及消费成本抵消，固定条件与历史样本见[格式对照](../work-items/shuffle-block-storage.md#开发验证与格式选择)。不据单个 Writer 耗时认定 Parquet 选型错误，也不把关闭压缩、字典或 BloomFilter 当作已确定优化。

定位基线为 `d34a2764e3b535b86046b2f2642f5267bbd7bf29` 的 SF10 Q64/Q67/Q72 单次 trace：单机双 Worker、共享准入、无独立预热，三条执行成功且与同文件 oracle 一致。Q64 Stage 22 与 Q72 Stage 3 的前台编码输出全部经过内存页，前台落盘字节为零；该计数不覆盖封存后后台迁移或 DuckDB 自身 spill。Q64 S22/T1 的 Parquet finalize 约 928ms、内存块 seal 约 0.55ms；Q72 S3/T6 的 combine 约 129ms、finalize 约 22ms、seal 约 0.25ms。Combine/finalize 仍可能处理剩余行组，不能解释成单纯落盘或关闭等待。计时有嵌套及并发，不相加为 SQL 墙钟；这是具名历史观察，不代表后续 HEAD 的性能结论。原始证据在忽略目录 `runs/nightly/20261110t073040z-ea785f5c/`，细分分析在 `runs/shuffle-stage-analysis/q64-q72-writer-analysis.json`；未归档 nightly，不保证其他 checkout 保有这些原始文件。

后续需细分分桶/切片、行组缓冲与编码、压缩、统计/Bloom、SHA256、内存追加、封存、内部等待及 spill 成本。该 trace 未开启 Parquet 内层诊断，尚不能确认编码与压缩各自占比或其中某项是主因。重新启动专项时，优先沿现有诊断入口补齐 `buffer_ns`、`prepare_ns/prepare_cpu_ns`、`compress_ns`、`flush_ns/flush_lock_ns`，并同时核对下游读取、编码字节、预算和完整结果。任何候选均须比较读写总成本及 SQL 总耗时；保留原格式、类型、分区/Attempt 身份、摘要、取消、额度与清理合同，不在本待办中预先批准格式替换、预算扩张或并发策略变化。

<a id="shuffle-download-busy"></a>
#### 下载繁忙与背压

生产端仍限制每个 Worker 至多 36 条活动 artifact 流，停止服务返回 UNAVAILABLE，流额度不足返回 RESOURCE_EXHAUSTED。消费端继续使用共享读取线程、单 Worker 在途额度和每来源额度；这些局部额度不代表跨所有消费者的汇总上限。下载返回 WorkerBusy 或结构化暂时性 I/O 错误（UNAVAILABLE、DEADLINE_EXCEEDED、本流 watchdog 取消）时，读取执行器归还读许可与批次/来源接纳份额，将原块放回原批次，延后该批次同一来源的后续接纳；等待不占读取线程，其他来源保持原公平轮转。每块在同一选中地址最多延迟重试 3 次，每次等待 5 秒；原 Task 的取消/期限检查持续生效，不产生新的 Task 或重新选择 Attempt。每次重新下载从块起点覆盖私有内存或新临时文件，完整字节及选中摘要校验成功后才发布一次成功完成；中间重试不发完成回调，繁忙与暂时 I/O 共用每地址的 3 次预算。预算耗尽沿既有选中 fallback 路径（若存在）读取，否则携带原输入索引报 FetchFailed；缺失、摘要/长度损坏与其他不可恢复错误继续原失败路径，不归入传输重试。

固定依据为 Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `ShuffleBlockFetcherIterator.fetchUpToMaxBytes`（在途字节/请求/每来源块约束及延后队列）、`RetryingBlockTransferor`（有限延迟重试未完成块、每块一次终态回调）、`TransportConf`（默认 3 次/5 秒），以及 `ChunkFetchRequestHandler` / `TransportRequestHandler` 的服务端过载拒绝。已阅读 `ShuffleBlockFetcherIteratorSuite`、`RetryingBlockTransferorSuite` 的可恢复/不可恢复失败、已完成块不重试和次数耗尽断言；未运行上游测试。本项目保留 gRPC RESOURCE_EXHAUSTED、同一选中输出及校验后的 fallback，不复制 Spark 的关闭 Netty 连接方式或新增重试线程池；采用结构化繁忙和暂时性 I/O 的延迟重试，其他网络/损坏错误仍沿既有恢复路径。自身入口 `worker_shuffle_busy`、`worker_shuffle_io_retry` 覆盖文件/内存部分传输后重试、等待期间其他来源进展、取消、次数耗尽与永久失败；真实集群容量以专项报告为准。

<a id="shuffle-partition-boundaries"></a>
普通 Exchange 读取按三类本地介质绑定：同 Worker 原输出借用、远端已验证内存缓冲、远端磁盘副本。只按当前 Worker 的完整 endpoint 和本进程 artifact 表识别本地，不按同主机推断跨进程路径；artifact 读者保护覆盖整文件和容器段。Worker 内部只读文件适配器按逻辑块范围提供随机读取，不将本地路径/偏移增加到远端协议。

远端内存缓冲由 Worker 唯一 `ShuffleInputStore` 管理，`LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES` 默认256MiB，0关闭。完整块大小先预留，下载中与已驻留数据同额计账；超大块、总剩余额度不足或分配失败时直接选择磁盘，不等待内存、不依赖 OOM 后重试。缓冲在最后一个真实读者退出后销毁并归还额度；任务注册表只持弱路由，不延长 payload 生命周期。这是任务输入缓冲，不新增跨查询结果复用或活跃缓冲后台迁移；远端块并发预取，文件打开只等待对应完整块验证成功；原生绑定如需逐文件 footer/类型预检，仍可能等待多个块，不保证任意计划都实现下载与计算重叠。

同进程借用复用闭合 Writer 随字节写出生成的 SHA256 回执；artifact 原子登记同时记录设备、inode、大小、mtime/ctime（纳秒）。借用时检查身份稳定及选中摘要一致；文件登记戳未变化时不再次扫描 payload。ctime 单独变化时（例如结果保留硬链接的创建或删除），按[传输契约](../reference/protocols/transport.md)在读者保护下、传输锁外核验已发布区间摘要，成功后更新登记戳。没有回执的通用/历史发布仍计算摘要，不凭路径或长度假定内容相同；变更、撤销和错误保持原 fallback/FetchFailed。回执仅适用于本 Worker 私有且已闭合、之后只读的文件，不是对外部可变文件或介质静默损坏的重新校验。

后台预取持有原网络/暂存许可，文件系统打开等待单块完成摘要校验，未验证数据不可读。Task 发布前 `finish` 校验所有选中输入；任何输入失败保留原输入索引，即使其余块已计算也不得发布部分结果。异常/取消先停止并 join 下载，后删除暂存文件和归还额度。单块完整下载保留，不新增远端随机 range 协议；磁盘窗口的回收与回读规则见下段。

普通远端磁盘输入使用 Task 私有 `ShuffleReadWindow`。去重后的私有磁盘总量不超过 Worker 暂存上限及当时可用磁盘时，先非阻塞、原子地尝试取得完整工作集额度；成功则整个 Task 持有该额度，已下载块不会因窗口容量被淘汰，绑定页脚、状态身份预检和实际扫描可复用同一完整验证副本。额度不足不保留部分扩容，也不等待完整驻留，直接回退原有窗口准入。回退窗口预留为 `min(私有磁盘总量, max(最大单块, min(64MiB, Worker暂存上限)))`；单块超过 Worker 上限仍在执行前失败，多个块的总量可以超过上限。整个窗口一次取得 Worker 额度，Task 内不再逐块追加申请同一额度。全部工作集能放下时后台预取，较大工作集按需求下载；网络仍受既有全局/owner 许可控制。完整驻留和回退共用原输入清理所有者：先排空读者，再删除文件，确认删除后才归还实际取得的全部额度；删除失败继续保留额度。该优化不保证超过可用预算的工作集只下载一次，也不代表端到端性能收益。

窗口只在实际物理 Read 期间持有块，逻辑文件句柄不长期持有物理 FD；没有读取或加载中的副本可按最近使用顺序删除，确认删除后才复用窗口空间。原生句柄后续随机读或重开时，沿原选中地址、备用地址与摘要重新取得完整块。窗口不重新选择 Attempt，不按“已经读过”推断 DuckDB 不再读取，也不管理 DuckDB 页缓存、内存或 spill。淘汰可能增加下载及摘要计算，当前实现不保证吞吐改善。未被计算消费的选中块仍在发布前验证；源失败保留原 input 编号，暂存/删除故障保持 Task 资源失败。

磁盘窗口在下载及选中摘要校验完成时保存缓存文件的 device/inode、长度及纳秒级 mtime/ctime；每次物理读取前后均核对路径与实际打开的描述符，不能以首次打开或重新打开时的文件身份替代验证基线。缓存文件被替换或同长度改写时，沿现有 `ShuffleStagingError` 拒绝，不能将改变后的字节交给原生计算；关闭描述符缓存同样执行检查。正常淘汰后重新下载、验摘要并建立新的基线。该检查防止验证后可观测的文件变化，不代替初次 SHA256，也不承诺抵御文件系统隐瞒元信息变化的损坏。

完整性边界对照 Spark v4.0.1 `ShuffleBlockFetcherIterator.next` 的损坏读取检测及 `ShuffleBlockFetcherIteratorSuite` 的 `retry corrupt blocks`、`big blocks are also checked for corruption`：读取阶段仍须拒绝损坏内容。lemo 保留完整块 SHA256 和本地暂存故障分类，以文件身份检查适配可随机读取的磁盘窗口，不迁移 Spark 流包装或改变生产者恢复策略；未运行上游测试。项目 `worker_input_budget` 覆盖首次读取前替换、同长度改写、已打开描述符及缓存关闭路径，并保留淘汰重取、取消和额度检查。

采用固定 Spark v4.0.1 `ShuffleBlockFetcherIterator.next/cleanup` 与输入流关闭释放 ManagedBuffer 的有界持有原则；固定 DuckDB v2.0.0 `CachingFileHandle::ReadUncached/GetFileHandle` 可在长寿命句柄上继续随机读，不能直接照搬 Spark 的顺序迭代释放点。适配保留原生随机读取：预算允许时 Task 内完整驻留，否则物理 Read 沿原窗口重取，逻辑文件与原生计算不变。实际对照固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的大请求落盘、`registerTempFileToClean/cleanup` 和 Suite 的提前完成释放、请求超阈值落盘断言；不把 Spark 的网络在途预算等同 lemo 的磁盘驻留预算。取消排空初始预取后再删除 Task 私有文件；删除失败继续持有原窗口暂存额度，确认删除才归还。没有跨查询缓存或新增恢复权威。

完整广播对象与普通 Shuffle 共用 `borrow_local_shuffle_input`：仅在同一完整 Worker endpoint 命中本进程 artifact 时借用，核对字节/选中 SHA256，持有原文件/容器段读者。缓存条目统一拥有本地租约、内存或磁盘介质；Task 只复制路由和取消回调，不修改共享块。销毁版本仍拒绝重开，unpersist/destroy 等最后读者退出后归还租约；查询及注册退出先等待相关 Task 停止，再退役广播缓存并释放缓存持有的本地租约，最后回收生产文件；实际读者仍阻止删除。新对象的全部块均已成功借用时，在原缓存锁内直接标记就绪，不为无远端工作的对象启动loader；无payload的合法空对象沿同一就绪出口。任何块仍需远端获取时保留原唯一loader及完整对象发布。`worker_shuffle_contract` 覆盖网络读许可占满下的双本地块取得与destroy读者保护，以及本地/远端混合对象在远端许可释放、字节和摘要校验前不得返回；既有空对象身份额度、取消及退役断言保留。借用失败按同一选中摘要走原主/备用地址，未验证块不得交接；远端块复用已有受限 `fetch_many` 并发和 owner 许可，全部成功后才发布完整对象。固定 Spark 4.0.1 `TorrentBroadcast.readBlocks/releaseBlockManagerLock` 及 `BroadcastSuite` 的本地、多线程、unpersist/destroy 测试提供本地优先、校验和锁持有依据；lemo 不迁入 JVM 反序列化或另一份输出权威。

采用 Spark v4.0.1 [ShuffleBlockFetcherIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala) 的本地块解析、ManagedBuffer 读者持有及大请求直接取到磁盘的约束；参考其 [Suite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala) 的本地读取和关闭释放断言。lemo 使用 Worker 级统一输入内存预算和完整 Parquet 块，保留现有网络并发许可、摘要、fallback 与 FetchFailed，不迁移 Spark Netty、流式 iterator 或 JVM 内存机制。本次实际核对 `initialize/fetchLocalBlocks/next/cleanup`、Suite 的并发/额度、损坏回退和完成清理，以及 `IndexShuffleBlockResolver.getBlockData` 的区间借用。采用块级就绪、读者持有和取消排空；保留 lemo 完整 Parquet 块的强摘要校验及有界磁盘窗口准入，不声称迁入 Spark 的记录流。未运行上游测试。

DuckDB 固定 v2.0.0，核对 [VirtualFileSystem](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/virtual_file_system.cpp) 的子系统注册快照和读路由、[CachingFileSystem](https://github.com/duckdb/duckdb/blob/v2.0.0/src/storage/external_file_cache/caching_file_system.cpp) 的文件句柄/缓存所有权、ParquetReader 的定位读取，以及 [test_file_system.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/test/common/test_file_system.cpp) 的读写、seek 和虚拟文件系统断言。本地固定头文件只读核对，未修改依赖；适配器仅注册一次，任务退出删除路由，不动态卸载正在使用的文件系统。源码对照不证明性能收益，验证以对应 runner 报告为准。生产输出仍保留到查询退出，不能按单个消费者完成提前删除。


### 分区身份、批次分桶与引擎适配

| 层次 | 当前表示与责任 | 不承担 |
|---|---|---|
| 规划的 Partition/Split | RDD 分区 ID、SourcePartition 的固定输入范围、RDDDependency 的父分区映射和 RDDExchange 的桶域；master 生成并验证 | 不由 Worker 按实时数据重划输入域 |
| 批次分桶 | `common/partition_rows.hpp` 的 `PartitionRowSplitter` 将给定 Hash 或既定桶号映射为行索引区间 | 不定义值 Hash、Range 边界、Schema、Task、文件或 spill |
| Worker 引擎适配 | `DuckDBShuffleWriter` 将 Task 输出契约适配为 `ParquetOutputWriter` 的候选路径/布局，桥接 DuckDB 批次、取消及输出统计 | 不选 Attempt 或提前发布 |
| 物化 Shuffle 核心 | `shuffle_io` 的块位置、整块读取/校验、预算及存储策略；master 管理 Exchange 布局与当前选中输出引用 | 不接收 DuckDB chunk、连接、执行器或内部对象 |

中立的物化数据交接仍是现有逻辑块、端口/桶、完整 payload、位置/长度和摘要，不新建通用行对象、未接入的虚拟 Writer 或插件 ABI。DuckDB 批次只穿过明确的 Worker 适配层；`ParquetOutputWriter` 作为编码实现只引用公共行索引工具，不引用 Shuffle/Task/远端角色。`shuffle_io` 和行索引工具的头文件/实现依赖闭包由模块检查阻止引入 executor/DuckDB。未来流式仍需另行设计有界批次传输合同，不能把本地行索引当网络协议。

`PartitionRowSplitter` 采用单批次的计数→前缀区间→稳定散发行索引：给每桶一段索引范围，行值留在原批次，由适配器借用 selection 做切片。索引工作区按显式最大行数和桶数预分配并复用，空间为 `O(batch_rows + buckets)`，不缓存整 Stage 的数据。读取视图只在下一次 split 前有效；非法容量、缺失输入或越界桶拒绝，split 失败后旧 selection 不可再次读取，空批次清空全部桶。DuckDB 适配器默认按其向量容量创建工作区，较大合法批次先显式扩容，不截断行号。

Range Writer 直接借用原生桶号 Vector 与 UnifiedVectorFormat 的选择向量，Splitter 一次检查桶域并建立稳定行索引；不再复制到中间 `range_partitions` 数组。存在 NULL mask 时仍按选中行核对 NOT NULL，未选中的字典元素不参与路由。该变化仅减少边界批次复制/重复检查，不改变路由算法或逐桶物化合同。

Hash 仍由固定 DuckDB 适配计算，再按既有无符号 64 位 Hash 取模；不替换为 Spark JVM 的 `hashCode`、NULL→0 或 signed `nonNegativeMod`。Range 仍消费计划已生成的非 NULL BIGINT 桶号，不在批次工具中重新采样或计算边界。每行恰好进入一个桶、桶内输入相对顺序和重复次数保持，空桶仍由编码器输出有效 Schema 文件。分桶不附加 SQL 排序保证。

源码对照固定为 Spark **v4.0.1** 的 [Partition](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Partition.scala)、[Partitioner/HashPartitioner](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Partitioner.scala)、[PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala)、[ShuffleInMemorySorter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/sort/ShuffleInMemorySorter.java) 与对应 [Suite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/java/org/apache/spark/shuffle/sort/ShuffleInMemorySorterSuite.java)。采用分区身份/分区映射分离、确定性桶域及只组织记录引用的原则；既有规划模型保持，不新增第二份 Partition/Split，也不宣称完整 RDD/sorter 迁移。Spark 的指针排序与内存页服务跨批次数据，不直接替换此处单个向量批次的 selection。

批次内机制适配固定 DuckDB **v2.0.0** 的 [PartitionedColumnData::BuildPartitionSel/AppendInternal](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/types/column/partitioned_column_data.cpp)：计数、前缀位置和一个可按分区切片的 selection。核对 `test/sql/copy/partitioned/partitioned_group_by.test` 及 `hive_partitioned_delayed_flush.test` 的多行、倾斜分区、NULL 和后续聚合边界；它们不是本项目的运行验收。保留差异是使用固定桶域的稠密偏移数组和 plain C++ 行号，不导入上游 map 类型、ColumnDataCollection、分区缓冲及 flush 策略。直接桶文件、可选合并、摘要、取消和 DAG 重算机制不变；行索引工具本身不提供跨批次缓冲/spill；已接入的可选缓冲路径及其限制见[Writer 演进](#shuffle-writer-evolution)。

### 块、输入副本与读取许可的生命周期

| 资源 | 拥有者 | 释放条件 |
|---|---|---|
| 有效逻辑块身份与位置 | master OutputTracker；ShuffleManager 提供布局/解析 | 经完整生产者身份失效或查询生命周期退出，不由消费者删除副本撤销 |
| 生产 payload/物理容器 | Worker 的成功 Attempt 及 artifact 服务 | 撤销新读取并排空传输/元数据读者后才删除；独立结果保留另计 |
| 私有输入暂存 | 消费 Worker 的 Attempt | 下载和本地消费者退出且文件删除成功后归还，删除失败保留额度 |
| 广播/固定源共享副本 | Worker 输入缓存与各消费持有 | 全部本地消费者退出后按缓存/查询合同回收；不能因首个任务取消而提前删除 |
| 网络读取许可 | Worker ShuffleReadBudget | 主地址读取/校验失败退出后，再按备用 owner 申请；许可不决定哪个 Attempt 有效 |

Worker 先借用同进程输出、预留远端内存，再为剩余磁盘私有输入一次预留有界窗口；总输入可超过窗口，但单块必须能完整放入。小工作集可预取，大工作集按原生读取需求获取与淘汰；打开 DuckDB 执行器后仍须等待实际读取块完整验证。网络许可随对应下载/校验退出释放；内存和本地输出读者覆盖原生读取，磁盘额度在删除确认后归还。单块超出磁盘暂存上限仍会在计算前拒绝；原生绑定/元信息预检仍可能阻塞读取，需按计划测量实际重叠。跨层获取与等待关系见[Worker 资源设计](worker.md#跨层资源获取与等待关系)。

当前 Reader 在带选中摘要时校验完整块；主地址失败可读取同一摘要的备用位置，不重新选择生产者。两个地址均失败保留输入索引交给 FetchFailed；取消优先，不能把校验失败改成空输入。多路下载失败先停止并等待其余读取退出，再把错误交回 Task，防止清理与在途写入竞态。

窗口暂存和网络并发分别准入：单块超出窗口上限明确失败，容量暂时不足可响应取消地等待。普通来源无摘要时只有原读取检查，不能冒充选中 Shuffle 输出的内容证明。各模式与当前限制由[集群协议](../reference/protocols/cluster.md)维护；跨 Worker 缓存、任意段读取和传输中的 exactly-once 均不能由这些本地持有规则推导。

<a id="shuffle-block-storage"></a>
### 介质与编码独立的 Shuffle 块

`BlockSinkFactory/BlockSink` 接收已编码字节；`seal()` 返回不可变 `ManagedBuffer`，只要求完整可读，不要求文件路径或磁盘备份。transport 对受管字节和旧文件/段采用同一批量发布、撤销和读者排空合同。master 的 OutputTracker 仍是唯一有效输出权威，完整端口/桶验收、完整 Stage 就绪和 SHA256 不变。编码与驻留策略分开；生产编码保持 Parquet，接口没有 Parquet 依赖。

Worker 可选 `ShuffleBlockStore` 用64KiB页先预留后分配，封存后可立即发布内存句柄；超过内存预算75%或前台页预留失败时，单个维护线程尝试后台落盘。完整磁盘副本关闭写句柄后才切换驻留，新读取使用磁盘，已经取得旧内存快照的读取继续持有其页及额度。迁移不变更逻辑身份、选中Attempt或内容摘要；失败保留完整内存副本，并可重试。维护候选最多65,536项，当前按登记候选扫描，不宣称实现自适应LRU。

<a id="local-artifact-stamp-resolution"></a>
前台内存不足时，尚未封存的输出可以转入独立有界磁盘预算；复制和写出可能阻塞，磁盘额度不足则失败，不能把“后台”解释为永不背压。append失败后禁止seal，部分输出销毁；删除失败保留磁盘收费并重试。生产spill位于原Attempt私有目录，原清理确认仍覆盖其物理文件；各Attempt共享Worker级store预算和维护线程。块释放的文件清理在Worker状态锁外执行。封存的磁盘块不永久占用FD，读取短暂打开，并在读取前后核验封存的设备/inode与长度。写入时按原有64KiB逻辑页增量计算SHA256，封存时完成尾页摘要；预期摘要只随块对象保存在Worker内存，不增加磁盘头、旁文件或wire字段。直接落盘与后台迁移使用相同写入/封存路径。每次读取在私有64KiB缓冲中取得请求触及的完整页，核对写入摘要后才从该快照复制请求区间，不重新读取未验证字节；同尺寸改写即使mtime被恢复、ctime同粒度不变，也不能绕过内容校验。文件替换/截断仍拒绝；不把mtime/ctime相同作为内容证明。小范围读取只验证触及页，不逐次重扫整个块，也不承诺发现从未读取的坏页。校验失败关闭本次读描述符，持有块的调用方仍负责其生命周期和额度；最后读者退出再按原删除/重试规则回收。每页增加64字节SHA256文本摘要（另有容器容量和对象开销），每个并发磁盘读取使用64KiB临时缓冲；这些元数据/缓冲不改变原载荷账本，也不构成RSS硬预算或性能收益证明。持有块对象保护其文件直到读取退出。停机先停止维护及新写入，已经取得的不可变句柄继续保护其内容。维护异常围栏新写，已有输出保持最后的可读驻留。

受管spill完整性对照固定Spark v4.0.1（提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `DiskBlockObjectWriter.setChecksum/initialize/commitAndGet/revertPartialWritesAndClose` 与 `ShuffleChecksumHelper.calculateChecksumForPartition/diagnoseCorruption`：写侧累计预期校验，重读实际字节区分磁盘与网络损坏；并核对 `DiskBlockObjectWriterSuite` 的正常提交、回滚、幂等关闭，以及 `DiskStoreSuite` 的不同读取方式字节一致性断言。Spark的该helper按分区重读用于诊断，并非每次本地随机读取的校验器；lemo将写/读字节校验原则适配到既有64KiB页，使用已有SHA256基础库，在返回请求数据前校验触及页。没有迁入Spark校验旁文件、CRC/Adler算法、JVM或重试权威；校验元数据不进入master输出选择或持久恢复。未核对专门checksum诊断Suite，未运行上游测试，未声称迁移完整Spark损坏诊断机制。`worker_output_contract`覆盖直接/后台spill、跨append/跨页/尾页读取、恢复mtime后的邻接字节改写、替换、截断、校验失败释放及原删除失败重试。

开启受管输出时，普通本地及Broadcast借用完整逻辑句柄，远端仍沿原RPC取得完整字节并校验；Consolidated只用于旧文件路径。块丢失仍交现有精确输入FetchFailed/DAG修复；不为内存块建立第二份选择/恢复账本。表输出显式不用此store；最终结果保留把受管字节有界复制到独立结果文件，继续遵守其租约、预算和取消合同。DuckDB计算内存/内部spill仍归引擎。

配置由[Worker操作说明](../reference/protocols/cluster.md#worker-输出块驻留)维护；默认启用512MiB受管输出，显式预算0独立关闭并恢复文件路径。原生批次编码仅有固定DuckDB2.0.0的隔离实验适配器，没有生产格式协商或任意类型支持承诺；同进程DuckDB对象指针不能跨Worker传输。固定源码、实验条件及实际验证见[Shuffle接口、驻留与格式对照](../work-items/shuffle-block-storage.md)。流式Exchange、独立Shuffle服务、master重启接续和新核心依赖不在本次实现中。

### 有界 Shuffle 批量获取

`ShuffleReadBudget::Executor` 在既有准入之后，仅将同一调用批次、同一实际 owner、同为主位置或备用位置的相邻可执行小块合并下载。最多两个块、合计不超过 1MiB；不扫描越过其他来源/调用者，不等待凑批，不跨查询，不提前拉取 backlog。仍按逻辑块占用原全局/owner 读取许可、batch_share/owner_share 和待办份额，默认全 Worker 4 块、同来源 2 块；retain_read 的单块兼容调用保持原持有语义。不能以一个物理 RPC 替代两份额度。合批只减少请求，不拼接 Parquet 或更改分区身份。

每块结束后核对完整长度、选中摘要及独立文件/内存安装，最多通知一次；前一块可以先唤醒消费者。最后一份逻辑读取许可覆盖物理 RPC 终态排空；本地临时文件清理后才结束整批。内存/磁盘暂存的消费与删除额度仍归原持有者，不随网络完成提前归还。取消停止准入、取消所属流并排空，迟到完成不能重新发布。锁内只修改状态/计账，网络、摘要和完成回调保持锁外。

已确认块不因后续流故障重传。未完成主位置块按原 NetworkError 分类处理，原调用排空并归还主位置份额后，才进入备用 owner 的原公平队列；备用位置仍从头读取并核对同一摘要。取消、协议错误和本地文件错误不伪装为源丢失。主备均失败仍抛准确原输入索引的 ShuffleFetchFailure；TaskSet/StageOutputTracker/DAGScheduler 继续复核当前轮及选中 key/owner，只修复确认失效的生产者。成功块仅属于当前 Attempt，不新增跨 Attempt 缓存或新的恢复权威。

连接/无数据进展仍使用原 3000ms 超时，单流逐块发送，不用其他块交错进展掩盖当前块停滞；Task 总期限继续约束排队及执行。`LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED=0` 独立关闭优化，完整退回原单块路径；默认开启，阈值是保守边界，不是实测最优值。大块、无相邻候选或额度不足不合批；后台维护及消息粒度不变。

批量流每次消费帧后恢复下一次 Read/Finish 的空闲计时，用户消费回调期间仍暂停网络停滞计时。单个块已完整校验并交付的完成不撤销、不重复；剩余块的 Busy/暂时 I/O 与单块路径共用每地址三次、每次五秒的重试预算，先归还读取与接纳份额再重新排队，重试等待不占 reader。主地址次数耗尽才转备用地址，取消与永久失败沿既有围栏排空。对照固定 [Spark RetryingBlockTransferor](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/RetryingBlockTransferor.java) 的未完成集合、有限重试和恰好一次回调，以及对应 Suite 的第二块失败不重试已成功首块；保留本项目逐块摘要、有界池、取消 token 和 gRPC watchdog，不引入 Netty 或另一套重试线程池。上游测试未运行。

依据固定 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`ShuffleBlockFetcherIterator.collectFetchRequests/fetchUpToMaxBytes/sendRequest/cleanup` 与其额度、部分成功和损坏测试；`OneForOneBlockFetcher.start/ChunkCallback` 与 `OneForOneBlockFetcherSuite` 的多块、顺序及部分失败；`DAGScheduler` FetchFailed 分支与 DAGSchedulerSuite 的迟到失败测试。采用有界来源分组、逐块完成及原恢复权威；保留 lemo 公平轮转、显式取消/排空及摘要验证。Spark 的批量打开加 chunk 获取不直接等于本项目单个 gRPC 批量流；不引入 Netty、额外 OpenBlocks 往返、连续分区合并或 JVM 缓冲治理。上游源码和测试已阅读，未执行上游套件；多机加速仍需独立测量。

### Exchange 的两种执行模式

Exchange 的逻辑合同拥有 Schema、字段身份、分区规则和完整输入域，不以文件路径定义一张关系。分区由多个生产任务的贡献组成；存储位置可变化，逻辑块身份仍关联查询、Exchange、生产任务/Attempt、端口和桶。沿用现有 Dataset/RDD、Exchange、OutputTracker 与输入绑定，不建立 Catalog 中间表或第二份有效输出账本。

| 执行模式 | 就绪和输入合同 | 实现状态 |
|---|---|---|
| 物化 Materialized | 生产输出完整验收并经调度选中后，下游扫描固定块集合；有效数据在查询恢复需要期间可重读 | 当前执行路径 |
| 流式 Pipelined | 接收端先准备，上下游重叠执行；输入是有界批次通道及显式完成/失败状态 | 仅设计预留，未实现 |

Hash/Range/Gather 等分布语义与执行模式正交。未来流式输入不能被强制转换成“已完成文件列表”，也不能用完整物化块的 ready/replay 保证冒充活跃通道能力。现在不增加无消费者的模式枚举、线协议字段或通用插件框架；引入流式时须显式协商能力，旧节点不能忽略模式并误执行。

流式预留的边界是 Exchange Sink/Source：上游路由批次，下游经独立输入适配交给 DuckDB；不用 DuckDB 对象指针或 DataChunk 内存布局充当跨节点协议。接收就绪、通道及生产 Attempt 代次、批次顺序、每个预期 sender 的结束标志、完整输入域、背压/字节预算、取消排空和错误传播都属于必须设计的合同。网络批次到达不保证 Join/Sort 等阻塞算子立即产生结果。

流式不沿用当前“完整上游选中后才派发下游”的就绪条件。调度需证明上下游能共同取得推进资源，防止接收任务占满槽位、发送任务无法启动的死锁。下游已消费失败 Attempt 的数据后，不能仅重发新 Attempt：必须先确定可重放/去重机制，或受影响执行区域整体重启；这项恢复语义和状态权威变更在实现前单独讨论。已派发流式消费者不能套用当前依赖完整物化统计的 AQE 修订。当前不实现流式网络、调度、接收缓冲或其 spill。

<a id="shuffle-materialization"></a>
### 物化输出：逻辑块与物理容器

物化存储默认采用 Direct：保留 Task 直接生成的最终桶文件。显式选择 Consolidated 时，多桶 Hash/Range 的 Parquet Writer 将各桶逻辑字节流交错追加到 Attempt 私有 `port-<port>.data`。容器本身不是可直接扫描的 Parquet 文件；一个桶的全部物理段按逻辑偏移连接后是完整 Parquet，仍只有该逻辑文件自己的 Schema/footer。旧文件路径的Single及单桶输出、所有表输出保留普通文件；受管块模式见[块存储](#shuffle-block-storage)，空Shuffle桶沿Task57合同。

`MaterializedShuffleBlock` 保存原逻辑长度、SHA256 及共享不可变段索引 `(logical_offset, physical_offset, bytes)`；段索引留在当前 Worker 进程代内，不进入任务或下载协议，不用于重启恢复。每个容器最多一百万段，连续物理写合并索引项；索引持有内存有成本，不把它描述为零开销。

Consolidated 的发布顺序为：

1. DuckDB 保持每个逻辑 Parquet Writer 的行组和追加偏移；存储适配器在容器写锁内分配物理区间，再以独立的定位写并发写出字节，按各逻辑流增量计算摘要。批次写出与内存约束见[Writer 架构](#shuffle-writer-evolution)。
2. 全部端口完成异步写和 footer 后，验收各逻辑段连续覆盖、物理段无重叠/缺口、容器最终长度及摘要回执，再发布整个候选目录；不生成再复制独立桶文件。
3. 文件服务按原对象 key 原子登记全部逻辑文件；远端 Download 按段发送同一个完整 Parquet 流，同 Worker 的文件适配器把逻辑随机读映射到物理段。读者持有整个不可变索引和原 artifact 租约，撤销/失败回退保持原合同；结果保留按段提取独立文件后再交接。

固定 DuckDB v2.0.0 `ParquetWriter::FlushRowGroup/Finalize` 以逻辑文件偏移维护页和 footer；保留该实现，不改 Parquet 编码和引擎内存治理。固定 Spark v4.0.1 `IndexShuffleBlockResolver.getBlockData` 的逻辑块/物理位置分离提供身份依据，但其单一连续区间不能直接支持多个原生 Parquet 流穿插写出，因此本适配只扩展为物理段索引，不迁移 Spark sorter 或记录序列化。项目验证覆盖 finish 前写出、段跨界读取、摘要、完整发布、结果保留及失败清理；未执行上游测试。

<a id="shuffle-writer-evolution"></a>
### Writer 架构与性能约束

目标是减少正常路径重复读写和编解码，同时保持内存有界、完整输入域和原恢复边界。合并文件数不是独立优化目标。Direct 和 Consolidated 共用现有 Parquet Writer、逻辑桶与下游读取；没有数据支持时默认 Direct，不依据一个桶数阈值自动切换。Worker 启动配置见[部署指南](../guides/deployment/worker.md#shuffle-storage-policy)。

后续 Writer 的机制对照固定为 Spark v4.0.1 的 [BypassMergeSortShuffleWriter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/sort/BypassMergeSortShuffleWriter.java)、[UnsafeShuffleWriter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/sort/UnsafeShuffleWriter.java)、[ShuffleExternalSorter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/sort/ShuffleExternalSorter.java) 和 [LocalDiskSingleSpillMapOutputWriter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/sort/io/LocalDiskSingleSpillMapOutputWriter.java)。Bypass 自身也先写各分区再合并，适用性受 map-side combine 和分区数条件限制；它不能证明事后复制在本项目总有收益。Unsafe 路径先在受管内存中组织记录，按分区号写出运行文件，内存不足时 spill；只有一个运行文件且后端支持时直接接管，多文件才选择合并。`UnsafeShuffleWriterSuite` 的无 spill、强制 spill、压缩/加密合并及失败清理分别提供边界反例；本项目当前未迁移这套完整 Writer。

原生分区写入候选路径通过 `LEMO_WORKER_SHUFFLE_NATIVE_COPY_ENABLED=1` 在 Master 和 Worker 同时启用，调度要求 Worker Remote v13。单输出、稀疏、多桶 Hash、Direct Shuffle 可将列批次路由与固定 DuckDB 的 `LogicalCopyToFile` 接在同一计算管线。DuckDB 持有写入、背压和文件轮转。Worker 校验原生文件收据，将同一桶的多个完整 Parquet 文件按稳定顺序拼接成一个受摘要校验的逻辑块，元数据保留各文件长度。读端用各自的只读文件视图交给 Parquet，保留已有选中 Attempt、下载完整性和目录清理。候选在 Attempt 私有目录暂存，须显式配置 `LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES=9223372036854775807`；验证集群保留宿主机磁盘余量保护。已启用候选且符合布局条件的任务遇到有限或未配置的磁盘额度时，在写入前拒绝。未启用候选的任务仍使用现有 Writer。Range、非 Direct、多个输出、最终结果和表写沿用原路径。

已编码的 Worker Shuffle 输出页受独立存储上限约束，DuckDB 实例预算覆盖原生计算和编码缓冲。两类驻留均计入进程 RSS，见[Worker内存保护](worker.md#worker-process-memory-admission)。

常规 Writer 的多桶 Hash/Range Shuffle 在 Direct 和 Consolidated 下共用可 spill 的原生批次路径，涵盖 `immediate` 和 `partitioned`。Single、单桶及非 Shuffle 的 Immediate 表输出沿用原生 sink。分桶后，带类型的数据追加到每桶的有界 DuckDB `ColumnDataCollection`，使用 `BUFFER_MANAGER_ALLOCATOR`，与计算连接共享实例内存及临时磁盘预算。临时追加状态在每次追加后释放 pins，使 BufferManager 能在内存压力下驱逐各桶的块。

批次按 Parquet `desired_batch_size`、`CopyFunctionBatchAnalyzer` 和 `CopyBatchSlicer` 选择行数及字节范围，字节目标取 DuckDB 实例内存预算的 1/8。达到目标或 finish 收尾时，串行 sink 将原集合直接交给 `prepare_batch`，再由 `flush_batch` 写出行组并释放编码状态。各桶只保留尾批。字节目标约束单次准备的输入，编码临时对象、受管输出、网络及其他并发 Task 的开销仍由 Worker 层统筹。最低工作集或临时磁盘额度不足时，写出可失败且候选不会发布。

固定 DuckDB **v2.0.0** 的 `src/common/types/column/{column_data_collection,column_data_allocator,column_data_collection_segment}.cpp` 和 `src/storage/standard_buffer_manager.cpp` 提供块持有、字符串重定位和临时块读写。批次交接沿用 `PhysicalCopyToFile::PrepareBatch/PrepareAndFlushBatch`、`CopyFunctionBatchAnalyzer`、`CopyBatchSlicer` 和 Parquet 的 `ParquetWriteDesiredBatchSize/PrepareBatch/FlushBatch`，直接转移列集合。源码对照覆盖 `test_capi_v2_column_data_collection.cpp` 的扫描生命周期、`failed_spill_keeps_block_evictable.test` 与 `temp_file_truncation.test` 的 spill 失败和容量释放，以及 `parquet_verify_row_group_size.test_slow` 与 `row_group_size_bytes_wide.test` 的行组边界。未执行上游测试。

Spark v4.0.1 的对照提供受管缓冲、内存压力下 spill、按分区排空及失败时中止提交的约束。lemo 使用 DuckDB 类型化列集合和实例内存治理，最终文件由 Writer 直接生成。spill 回读和编码仍有 IO 与内存开销，独立编码运行文件合并及流式 Exchange 仍待实现。

测试入口 `partitioned_output` 覆盖内存内、32 MiB 预算真实 spill、禁止 spill、取消、Range 空桶与文件失败；`partitioned_output_types` 覆盖现有 19 种类型的 Hash 往返。`shuffle_materialization` 比较 immediate/partitioned 与 Direct/Consolidated 的组合，核对 Worker 启动配置、实际 row group、结果保留和清理。指标边界以[计量指南](../testing/benchmarking.md#shuffle-storage-comparison)为准，固定本机对照不能证明生产性能收益。

### 固定上游实现依据与保留差异

物化布局参考 Spark **v4.0.1** 的 [LocalDiskShuffleMapOutputWriter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/sort/io/LocalDiskShuffleMapOutputWriter.java)（递增分区写出、记录长度、完整提交/abort）、[IndexShuffleBlockResolver](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/shuffle/IndexShuffleBlockResolver.scala)（合并 data、offset 索引、文件区间解析）及 [IndexShuffleBlockResolverSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/shuffle/sort/IndexShuffleBlockResolverSuite.scala)（重复提交、data/index 一致性、缺失文件和分段长度）。采用逻辑块与合并文件分离、精确区间和完整后可见约束；保留 lemo 的目录/对象发布、调度输出选择及进程代生命周期，不移植 Spark 的多次提交复用或重启能力。当前未迁移 Spark sorter/spill、Netty 或 External Shuffle Service。

Parquet payload 继续采用固定 DuckDB **v2.0.0**：核对 [ParquetWriter::Finalize](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_writer.cpp) 的 Schema/footer 完成和 `test/parquet/parquet_bound_schema_roundtrip.test` 的独立文件读取/绑定反例；本地固定源码归档摘要由 `scripts/bootstrap_duckdb.py` 维护。本布局不改 DuckDB Writer、Parquet footer 或读取类型合同，只在传输前后保留完整文件字节。Doris 流式仅作为未来 Exchange Sink/Source 的方向，尚未完成固定版本的调度、背压、重试源码与测试对照，不能宣称机制已经迁移。

<a id="9-公共模块与核心抽象"></a>
## 公共模块与核心抽象

### 表与存储访问

| 模块 | 职责 | 使用边界 |
|---|---|---|
| TableFormat / 表适配 | 固定读取、扫描、Writer 约束、发布和结果确认；内部表交自有 transaction，外部按来源接入 | 按职责服务 frontend、master 和 Worker，外部来源不强制经内部 TX |
| Scan / Split | 将固定文件集合组织成合法读取范围 | master 生成源任务，Worker 执行分配范围 |
| FileIO | 持久存储访问、规范化对象身份及后端能力 | 按需服务表格式、计算及事务模块 |

frontend 获取编译所需 Schema、固定来源引用和规划属性，不要求编译前枚举全部文件。master 按已固定读取视图获取文件与 Split，不改读 latest。Split 策略可配置，文件、范围及格式边界分别表达，不将文件数绑定到 Worker 数；格式适配负责避免遗漏与重复。

完整文件可以组成一个逻辑扫描分区；组织任务时计入存储字节及每文件打开开销，大小未知的来源不能按零字节合并。文件大小只服务规划，不替代固定快照或对象版本的权威。大文件范围须由格式适配证明可独立读取，不能通过多任务重复全文件扫描模拟。Exchange 的桶数独立于扫描任务数。

同一查询的多个合法范围可在同一 Worker 上复用完整源文件副本，保持每个范围自己的读取任务和行袋。副本按固定来源身份、字节及查询隔离，有界准入、并发下载归并、消费持有和查询回收；不足时回退私有读取。该副本沿用查询期源文件不可变约定，不成为来源版本权威，也不替代选中 Shuffle 输出的摘要证明；首次下载仍可为完整文件。

扫描任务只携带 Worker 可访问的固定存储 URI、Schema 和范围。master 不发布业务输入文件或提供下载回退；Worker 缺失来源、无权限或读取失败均明确失败，不能跳过文件或改读另一份来源。共享本地部署须保证所有候选 Worker 在相同绝对路径访问同一不可变数据，S3/HDFS 保留原存储身份。

来源适配提供按规范文件/对象身份关联的逐文件统计，来自固定读取视图；远端对象规划不要求 master 使用本地文件系统探测。编译计划不夹带执行时文件清单或统计作为来源权威，master 在已固定读取视图中取得这些规划属性。

格式范围必须保留在查询内存中的执行图与派发任务中，运行期间的依赖修复核对范围而不重新取得 latest 或静默退回整文件。Parquet 可按连续行组对应的文件行号区间交接；Worker 在源读取关系上施加范围过滤并移除辅助列。辅助列名字冲突、不可分格式或规划元数据预算不足时保留完整文件任务。范围裁剪和底层网络传输粒度分别说明，不能以计算范围声称已经实现字节范围传输。

### 执行与基础契约

| 抽象 | 定义 |
|---|---|
| Dataset | 上层表式数据身份、Schema、来源及数据转换关系，不要求已落盘 |
| RDD | 下层分区集合、计算定义、lineage 与分区依赖，不包含某次执行状态 |
| Exchange | 显式数据重分布，具有独立方式、键语义和目标布局 |
| Stage | 按分区展开、具有输入输出边界的一段连续计算 |
| 逻辑 Task | 由逻辑分区确定的工作及输入输出要求 |
| 物理 Task | 可派发的具体读取范围、计算片段和输出契约 |
| Attempt | 某个物理 Task 的一次实际执行 |
| 物化结果 | 有效输出块、来源身份、位置及统计，与计算定义分开 |

Dataset、RDD 与 Stage 不固定一一对应。文件、Split、RDD 分区、Exchange bucket、物理块、Task、Worker 和槽位不能混为一个“分区数”。各 Exchange 独立表达布局；任务读取规格与桶数分开，支持默认一对一以及语义合法的拆并。拆分聚合或 Join 时所需额外合并、复制或配对必须进入计划。

公共库还包括类型、Schema、表达式、稳定身份、自有计划及版本化任务/结果契约。类型、函数、存储、表格式和安全能力通过明确接口扩展；不预先冻结插件 ABI。类型/函数同名不代表跨 PG、DuckDB 与 Shuffle 的比较、Hash、NULL、排序、时区或溢出语义相同。不确定、副作用或非确定性计算的重排及重试受语义约束。

<a id="91-分布式计算模型已确认决策"></a>
### 分布式计算模型：已确认决策

计算模型的分层契约：采用一套计算模型，Dataset 与 RDD 必须分层。Dataset 采用表式数据抽象，RDD 采用 Spark 式分区计算抽象；这不表示移植 Flink 运行时、任意对象 RDD API 或现有产品 API。计划分层与物理节点合同见[数据分层](data-description.md)和[物理计划设计](physical-plan.md)，源码归属见[模块参考](../reference/modules.md)。

```text
固定来源与已绑定计划
  → Dataset / 数据转换图
  → RDD / 分区计算与依赖图
  → 按 Shuffle 依赖划分 Stage
  → TaskSet / Task
  → Attempt 与输出选择
```

Dataset 描述表式数据的身份、Schema、字段及来源，Operator 描述 Dataset 之间的数据转换。源 Dataset 引用固定读取上下文，派生 Dataset 引用唯一生成端口；一个 Dataset 可以被多个转换引用。Dataset 不拥有执行分区数、父分区映射、任务或实际物化文件。

RDD 描述如何按分区完成计算：分区集合、分区计算定义、父 RDD 依赖、输入输出端口及分区映射。RDD 可引用执行所需的记录描述和稳定字段，不是无类型字节流；这些记录描述由 Dataset 规划派生，不成为另一份表元信息权威。源 RDD 取得固定来源拆分，派生 RDD 持有分区计算及 lineage。RDD 定义不包含 Worker、Attempt 或当前物理输出位置。

分区读取的成员检查先核对 `partition < domain.size()` 且 `domain[partition] == partition`，成立即可接受；否则保留完整成员查找。生成的连续分区不再逐次扫描整个分区域，非连续或重排编号仍按实际成员判定，不增加缓存/索引或改变分区身份。执行 Region 展开定位父 Task 时采用同样的“位置和身份同时匹配才直接取得，否则完整查找”规则，保留原缺失父分区拒绝。依据固定 [Spark 4.0.1 RDD.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/RDD.scala) 的分区数组/index一致约束及 `RDDSuite` 的基础 mapPartitionsWithIndex 测试；lemo 不强制来源编号连续，保留上述回退。未运行上游测试，不据此声明端到端性能提升。

Dataset 到 RDD 是分布式规划，不是把一个类改名。一个数据转换可以规划为多个 RDD 计算节点，也可以与相邻转换共同生成片段；两层身份通过规划映射关联，不要求一一对应。计算定义只有这一条主链路，不长期保留按版本切换的两套图编译器；版本化序列化不等于两套内部模型。

| 对象 | 权威内容 | 不应包含 |
|---|---|---|
| Dataset | 表式数据身份、Schema、固定来源或生成端口 | 执行分区、Task、Worker、Attempt、运行状态 |
| 数据转换 Operator | Dataset 输入输出端口、转换语义及语义约束 | 父执行分区映射、调度放置 |
| RDD | 分区集合、分区计算、依赖与执行端口；执行记录描述 | 可变表目录、资源预留、有效输出位置 |
| Dependency | 父 RDD 与子分区所需父分区，依赖性质 | Worker 和 Attempt 选择 |
| Exchange | 显式分布转换、键语义、目标布局与输出要求 | 算子业务语义、调度状态 |
| Stage 定义 | RDD 连续计算片段、边界读取、任务展开与输出契约 | 当前执行轮次、重试历史和物化位置 |
| Task | 一个 Stage 输出分区的固定工作及输入输出契约 | 某次执行的节点和观测状态 |
| Attempt | 一次 Task 执行身份、节点绑定及运行状态 | 改写 Task 的计算语义 |
| 有效物化结果 | 已选 Attempt 的完整输出、位置、摘要与统计 | 另一份计算定义或输出选择策略 |

多输入、分支与共享引用由分布式规划明确；同一 Task 可执行多个输出端口，每个端口可以包含多个分区文件，全部端口作为一个候选 Attempt 提交与重试。正常 PG 提交 NativeQuery，固定 Binder/Planner/Optimizer 处理关系语义，master 生成分布要求、Exchange、Stage 和原生任务片段；来源元数据使用独立 SourceBinding。查询描述、计划与 Task 各自承担相应的版本、字段及区域校验；Worker 只执行固定原生片段，不建立第二套 SQL 规划入口。

### Dependency、Exchange 与 Stage：采用 Spark 机制

RDD 层沿用 `Dependency`、`NarrowDependency.getParents(child_partition)` 与 `ShuffleDependency` 的组织方式。窄依赖不限于一对一，必须明确子分区的父分区集合并保持计算域；多输入不是 Shuffle 的充分条件。跨分区重新组织数据时由规划生成显式 Shuffle 依赖，不能用任意父分区映射掩盖宽依赖。

Dataset 转换描述语义和分布要求；RDD 规划选择可满足要求的依赖和 Exchange。StagePlanner 只沿已确定的依赖生成阶段：窄依赖在同一 Stage 内组织计算，Shuffle 依赖形成边界，最终结果形成结果 Stage。不能因某个节点名为 Join、Aggregate、存在多个输出或执行时需要阻塞，就额外切一个 Stage。

Exchange 的分布语义与具体传输方式分开。Hash 与需要跨分区收集的 Gather 在 RDD 图中明确数据交换依赖；Broadcast 的生产准备和完整数据分发须有独立明确契约，不强行解释为 Hash Shuffle，也不能因为消费者含 Join 就切分。Stage 规划消费该依赖契约，不分析业务算子名。

当前 PP lowering 已将唯一直接消费者的恒等 Hash/Gather/Broadcast Exchange writer 接到生产计算 Task：保留 PP/RDD Exchange 身份及完整输出发布，省去其前的普通中间文件。共享输出、非恒等槽映射保留显式物化/映射；这不是任意窄依赖链融合。具体资格与当前验证边界由[物理计划](physical-plan.md#分区非等值-inner-join)维护。

执行分区、源 Split、Exchange 桶、物理输出块、Task 与 Worker 槽位分别表达。依赖负责 RDD 分区关系，Task 读取规格负责物理输出引用，运行绑定再补选中 Attempt 和位置。数据依赖不提前指向某次执行。

节点内局部阻塞和必要语义验收由 Worker 执行适配承担。master 降低后保留的显式兼容守卫须按声明的消费与求值边界执行，不能被 lemo 关系改写绕过；普通任务内表达式的裁剪及计算错误由固定 DuckDB 决定，不强制求值已裁剪子树，也不因表达式可能失败增加物化或 Stage。统一语义见[类型与计算契约](README.md#type-computation-contract)及[Worker 执行边界](worker.md)。

纯计算的共享引用可以按明确规划重复展开或共享；副作用、非确定性与重试须遵守原语义。Stage 规划不申请资源，不选择 Worker，不因下游运行失败修改 RDD 定义。

同一固定 RDD 输出的相同 Exchange 契约（种类、桶数和字段键）使用同一 Exchange 身份及生产 Stage；不同来源输出或分布要求不得合并。各消费者保留自己的读取端口和父分区映射，共享生产不等于合并消费次数，分支汇合必须保留袋语义。已完成的独立分支可继续使用其有效输出；多输出共享生产者失效时，所有传递下游候选及旧 TaskSet 轮次一并撤销，防止重试前后求值混用。修复只补缺失生产任务，并沿原图重新绑定选中 Attempt，不按消费者数量重复修复共享生产者。

基础 RDD/Stage 定义固定分区计算与依赖，AQE 按[master 契约](master.md#adaptive-plan-evolution)对未执行域形成显式修订；不能由某项运行时策略反向定义基础模型，也不能在基础调度中隐式改变计算。

### 计划下发与 DuckDB 交接

确认采用：master 决定分布式物理计划，DuckDB 决定计算片段内部的局部物理实现。Task 携带可序列化的类型化局部计划及输入绑定；不规定必须将计算转回 SQL。DuckDB 原生对象在 Worker 本地构造，不跨进程发送绑定了连接、目录或函数指针的内存对象。

```text
PG 编译与自有计划适配
  → master：固定来源、分布要求、Exchange、Stage 与分区任务
  → 序列化局部计划 + 本任务边界输入 + 输出契约
  → Worker：本地输入/字段/函数绑定
  → DuckDB 原生逻辑计划
  → DuckDB 局部优化、物理计划生成与执行
  → 按计划将输出交给 Shuffle 或结果发布
```

master 固定任务读取范围、分布式依赖、计算语义、字段类型和输出 Schema/分布。DuckDB 可以选择本地算子实现、做保持契约的局部优化并管理向量化、线程、内存与 spill，但不能改变输入范围、全局 Exchange 或输出分布契约。Worker 内部绑定不是重新选择全局业务表、快照或 SQL 语义。

#### 原生计划接入约束与历史源码依据

固定依赖为 DuckDB 2.0.0；以下是原生计划接入必须核对的生命周期与绑定约束。具名上游依据见[规划内核集成设计](duckdb-distributed-planning.md#11-开源设计依据)；旧版本反例按[版本审计](../work-items/duckdb-2-upgrade-audit.md)解释，不自动成为当前版本缺陷结论。

- `LogicalPlanStatement(unique_ptr<LogicalOperator>)` 可以包装 DuckDB 原生逻辑算子树；其 Binder 接收已经具备必要类型和绑定的计划，不替我们补全任意未绑定表达式。
- 对象形式的 `Connection::PendingQuery(SQLStatement)` 可以进入 Planner、逻辑优化器、`PhysicalPlanGenerator` 和 Executor。接入应保持这条完整生命周期路径，不绕过 ClientContext 直接驱动裸物理算子。
- Worker 适配器必须处理扫描函数及其 bind data、稳定字段到 ColumnBinding 的映射、标量/聚合函数解析、类型和空值语义、根输出类型。计划根 Schema 必须与分布式契约核对。
- `LogicalPlanStatement::Copy()` 与 `ToString()` 未实现；普通 Prepare 流程、查询验证及某些扩展重绑定路径可能触发复制。不得将当前 `duckdb_prepare(SQL)` 原样替换后就宣布接通，也不能忽略扩展配置对路径的影响。
- 该 Binder 默认生成 `col0` 等结果名；字段身份、别名和可空性须由适配层及输出校验明确衔接。
- `PendingQueryResult` 提供执行推进和结果读取；连接 `Interrupt()` 走 ClientContext 的中断状态。必须实测任务级取消、连接复用及异常清理，不能从源码入口存在直接推广为所有阶段均可取消。
- 普通入口承接一个逻辑计划根及查询结果，不自动支持任意多根、多输出执行图。执行规划与适配层为每个 Task 固定一个输出根/Sink，运行时按完整分区布局发布并验收。

原生 Relation/语句对象也有不经完整 SQL 文本解析的构造路径，但不等价于已绑定逻辑计划。不要为了方便把已确认的直接计划接入目标悄悄退化为 SQL 字符串生成；如果主路径遇到实际阻碍，先提交精确源码、错误和可复现证据，再说明适配选项。

### 分区读取与物化绑定

分区读取分两层：规划层表达逻辑要求，运行层选择和绑定实际物化输出。

| 读取种类 | 规划描述 | 运行绑定 |
|---|---|---|
| Source | 固定来源与合法文件/Split 范围 | 本次任务可读取的精确对象或范围 |
| Shuffle | Exchange 身份、目标桶及所需生产者范围 | 当前有效生产 Attempt 的完整输出块、位置与校验信息 |
| Broadcast | 广播输入身份、完整输出集合要求 | 有效完整数据的位置与可用性 |
| Gather | 要求汇入的逻辑分区集合 | 对应有效输出块 |

读取规格按输入端口区分，不以扁平文件列表和 `left_input_count` 代替一般输入模型。Exchange 桶、RDD 执行分区、物理输出块和 Task 数量分开表达；基础图描述固定工作；AQE 对未派发部分的修订须遵守[激活契约](master.md#adaptive-plan-evolution)。格式不支持的任意字节切分不得伪装成合法读取范围。

物化绑定在派发前根据已选择的完整输出生成。输出丢失后沿同一计算图和分区映射重算必要生产者，再重新绑定位置；Dataset/Operator 与 RDD 定义不因某个 Worker 失联而改写。原有查询快照、尝试编号、取消围栏、Stage 轮次和恢复预算继续生效。

### 输出与执行管理的界限

输入/输出数量、端口 Schema、输出分布、消费关系及是否形成任务边界，由执行计划决定。调度器只执行这些工作定义，不能重新解释 SQL 操作或自行发明多输出策略。

每个 Shuffle 输出 sink 必须应用其绑定后的输出表达式，不能把优化器裁剪、合并或重排后的子节点批次直接当作端口 Schema。字段重复或重排由 DuckDB 原生 `PhysicalProjection` 产生；只有表达式逐列引用整个输入且顺序一致时才省略投影。各端口独立保留该映射，随后沿既有原生批次和输出验收路径写出，不新增 Stage、行编码或数据中转。实现依据为固定 DuckDB 2.0.0 的 `src/execution/physical_plan/plan_projection.cpp`，采用同样的恒等投影判定；本地管线测试覆盖两种字段顺序、重复列及共享生产者的两个不同输出端口，上游测试未运行。

每次物理执行以明确端口报告候选输出。计划指定的必需输出完整发布和验收后，master 才能选用该 Attempt；不得把同一 Task 不同 Attempt 的输出混在一起。表发布由相应适配承接，内部表以自有事务回执为准、外部事务表以原生提交结果为准，不把 Task 成功等同于表写入成功。分布式状态及资源占用不进入 Worker 本地算子定义。

中间交换、查询结果和表输出是计算输出的不同用途。中间数据由 Exchange 与读取依赖声明，查询结果由指定 Stage/端口声明，表输出另有目标字段和写出验收契约；不以专用计算算子枚举替代输出用途。纯字段映射可以在末端分区片段内完成，不能仅因写文件额外产生 Gather 或 Stage；需要重分布时仍由显式依赖表达。计算推导的可空性与目标列非空约束分开，目标约束在候选写出时验收，不向优化器提供未经证明的非空事实。

任务候选输出、作业有效输出交接和表事务提交是不同完成边界。表写任务完成后，master 验收并交接选中 Attempt 的文件；表适配获得提交确认后，查询服务才报告写入成功。输出发布后的核对与读取不得重新授权计算。此分工参考 Spark v4.0.1 的 [ResultTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ResultTask.scala)、[FileFormatWriter.writeAndCommit](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala) 与 [FileCommitProtocol](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/internal/io/FileCommitProtocol.scala)；lemo 的表事务仍由现有来源适配负责，不将 Spark 文件提交等同于通用数据库事务。

### 关系示例与接口职责

以过滤后的 A 与 B 按 k Join 后再按 k 聚合为例：

```text
D_A → Filter → D_AF → Hash Exchange X ─┐
                                     Join → D_J → Aggregate → D_R
D_B ───────────────→ Hash Exchange Y ─┘
```

X/Y 的键语义与布局相容时，分区 Join 可消费相应桶；若 Join 输出保留了按 k 的合法分布，后续按 k 聚合不必机械增加一次 Shuffle。若条件不满足，则由分布式规划补上所需 Exchange。采用 Broadcast 方案时，由计划改用完整小侧输入的消费关系，不由 Worker 自行切换全局策略。具体算子组合仍须满足函数及聚合语义。

| 职责接口（名称不是 ABI 承诺） | 输入 → 输出 | 所有者 |
|---|---|---|
| 校验数据图 | Dataset/Operator/端口/Schema → 合法性或明确拒绝 | 公共 plan |
| 规划分区计算 | 数据图 + 固定来源 + 分布要求 → RDD 图与依赖 | master 规划 |
| 校验分区计算图 | RDD/分区/依赖/执行端口 → 合法性或明确拒绝 | 公共 plan |
| 查询父分区 | Dependency + 子分区 → 父分区引用 | 依赖定义与 master 规划 |
| 划分阶段 | RDD 图及已确定的交换依赖 → Stage DAG 与局部计划 | master 规划 |
| 展开任务 | Stage + 分区 → 局部计划引用、读取规格、输出契约 | master 规划 |
| 绑定输入 | 读取规格 + 当前有效物化结果 → 实际输入 | master 执行管理 |
| 构造和执行本地计划 | 局部计划 + 绑定输入 → 候选端口输出 | Worker / DuckDB 适配 |

参考源码：[Spark Dependency](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Dependency.scala)、[DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[ShufflePartitionSpec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala)、[DuckDB LogicalPlanStatement](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/parser/statement/logical_plan_statement.hpp)、[逻辑计划绑定](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/statement/bind_logical_plan.cpp)、[ClientContext](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/client_context.cpp)、[PendingQueryResult](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/pending_query_result.cpp)。

<a id="shuffle-prefetch-thread-creation"></a>
## Task 输入读取的共享执行器与剩余线程成本

每个 Worker 的 `ShuffleReadBudget` 懒初始化一个共享有界读取执行器，线程数等于既有全局读取上限（生产默认4），一个输入组同时最多运行4项。`fetch_many` 的文件/内存请求与带预算的单文件 `fetch`（包括磁盘窗口）共用此入口，不再按请求组新建下载线程。全局及每 owner 的读取许可仍由原预算拥有，在同一锁下联合、非阻塞地取得；额度不满足的请求留在待办集合，读取线程选择其他已入队且可执行的 owner。没有可执行请求时线程空闲等待额度归还、新请求或取消通知，不进入阻塞式 reserve_read。所有回调在预算锁外执行。

执行器仍至多接纳256项（排队与运行之和），预算构造可显式设置容量C。每批已接纳上限为 `min(4,max(1,C/2))`，每owner为 `min(原owner读取上限,max(1,C/2))`；整除取下界，C=1时份额均为1。批次及全局份额包含正在读取、校验及完成回调的作业；owner份额在读取校验结束且归还读取许可后、交付完成回调前释放，避免回调启动另一批同owner读取时被已完成的owner份额阻挡。不增加全局或owner读取许可。owner的实际读取许可已满时，暂不接纳它的新请求；读许可仍在真正开始读取时由原预算原子取得，不因排队而提前占有。

每个调用者一次构造原输入的索引链和主/备owner组，尚未接纳的请求只保留在调用者索引中，不复制文件/内存字节；索引成本随调用者原输入数量和不同owner数量增长，不计入已接纳作业数，不能将256项当成RSS硬上限。活跃调用者以借用的侵入式环登记；每次从当前批次接纳至多一项，再把轮次交给下一批，批内也轮转owner组。同owner保持各组索引的先后，额度不足的owner不挡住同批或其他批的可执行owner；队满时仅调用者等待并检查取消。等待者登记数受实际调用者生命周期约束，没有另一份逐请求全局无界队列；这提供有限竞争下的轮转机会，不承诺持续任意负载的等待时间上界或Query级严格公平。

主地址失败先归还原全局/owner读取许可及该作业的接纳份额，再把同一输入的索引放入批内备用owner组，按普通轮次和份额重新接纳；尚未接纳的重试不执行IO、不持有原slot或部分读取额度。主备不会并行读取同一输入，重试仍须计入原全局容量后才能开始；首个失败分类、输入身份、摘要和主备选择不变。单文件fetch的成功许可仍交还调用方，覆盖既有验证持有期；批量读取在完整字节及摘要校验后归还许可再交付完成回调。

已接纳作业存储在首次启动读取线程前按容量预分配，所有主/备owner组在登记批次前建立，重排链接不分配节点。owner接纳计数的分配异常在作业入队前记录为同批失败；读取许可、trace、IO、校验和完成回调异常也进入原失败/排空出口，不逃出读取线程。取消或首个失败围栏同组新接纳，删除已排队作业及其份额，等待已运行的读取、校验与回调退出，再撤销批次登记；返回前不遗留引用调用方请求或回调的作业。无接纳作业但仍有本地待办的批次也参与取消及停服通知。原内存/磁盘窗口、广播缓存和暂存清理所有者保持：先排空读取，再删除文件，删除确认后才归还暂存额度。

`worker_input_budget` 的受控回环夹具检查慢owner仍受限时其他owner完成、先登记批次获得后续轮次、批次/owner份额与全局容量、满队列和未接纳等待者取消、容量1下主备重新接纳；正常并发和清理由既有Worker交接测试覆盖。这些断言不是生产队满频率、吞吐收益或多机公平性的测量。
固定源码依据：Spark **v4.0.1**（提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [ShuffleBlockFetcherIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala) 的 fetchUpToMaxBytes/sendRequest/cleanup、[TransportClientFactory](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java) 的共享 EventLoopGroup，以及 [ShuffleBlockFetcherIteratorSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala) 的全局字节/每地址块数限制、远端失败与提前结束释放断言。采用额度不足延后、其他地址继续推进、共享执行资源及取消后清理的约束；Spark的队列归Task迭代器所有且初始请求随机化，不提供本项目Worker全局有界接纳器的严格公平保证，批次/owner份额与确定性轮转是本项目的兼容适配；lemo 保留同步 C++ gRPC、原预算/选中输入与暂存所有者，不迁入 Netty/JVM、无界结果队列或第二份输出权威。上游测试未运行。

`worker_input_budget` 观察慢 owner 绕行、共享线程复用、有界队满取消与原有按块就绪；`worker_shuffle_contract` 承接主备、摘要、部分传输取消和广播缓存消费者；`native_fragment_network` 观察真实 Worker 交接。测试通过范围以 runner 报告为准，源码结构不证明端到端提速。 既有2/4/8输入的文件/内存回调屏障继续核对完整内容、输入身份和最多四个执行上下文，线程亲和性改为共享读取线程、调用者只等待；广播对象获取的调用者参与不受影响。显式 `worker_multi_fetch_cost` 入口仍保留相同5字节块、每样本16组、预热和五个样本；当前计量包含复用线程后的真实回环RPC、校验及测试清理，不与旧临时子线程样本直接拼接为收益结论。

剩余问题分类：静态风险（性能/资源），实际收益尚未测量。预取、广播对象准备和磁盘窗口仍有原有 loader，逐下载无进展 watchdog 仍创建自己的线程；这些不计入共享读取执行器的线程上限。共享超时管理与短 Task/多输入性能测量是独立后续范围，当前不声明 Worker 总线程数已有硬上限。

单块 `ShuffleReader::fetch` 同样必须显式提供 `ShuffleReadBudget`，经预算所有者的有界执行器读取；测试与格式实验不再提供无预算同步旁路。成功读取的实际 owner 许可随返回租约持有，失败主副本切换、取消、摘要校验和失败输入身份沿同一条路径处理。

广播对象分组的 `BroadcastInputCache::acquire_many` 由 Worker 输入准备线程同步调用；R≥2时同样由调用者参与一个获取通道，创建 `min(4,R)-1` 条子线程，总获取并发仍为 `min(4,R)`。空组与单对象路径不变，对象内部loader、共享缓存身份、租约、读取额度及回退语义保持；组取消、resolver失败或部分线程创建失败后仍join已启动通道再返回。该局部适配保留既有等待方参与与排空原则，Spark有界请求和清理约束不变，获取通道不新增线程池，其内部远端读取共享上文执行器。`worker_shuffle_contract` 的2/4/8对象屏障断言覆盖调用线程参与、最多四个获取通道、本地租约及释放；双对象取消和resolver异常断言覆盖错误传播及返回前排空。这里只减少每组一条获取子线程，需远端读取的对象loader仍独立存在；未注入操作系统线程创建失败，也未测量吞吐或RSS收益。

<a id="shuffle-bucket-chunk-wrapper-cost"></a>
## Shuffle 活跃桶切片的批次内包装复用

`ParquetOutputWriter::append` 对非空、需要分桶的输入，在活跃桶循环之前取得一次类型列表并初始化一个空 `DataChunk` 包装；每个桶仍通过 `Slice(original_chunk, selection, count)` 从原批次重新绑定全部列和行数，不在前一桶切片上继续切片。复用仅限当前 append，跨批次仍重新创建包装；空输入及 Single 原路径保持。Hash/直接 Range、Immediate/Buffered 共用此循环，不改路由或 Task 协议。

实际读取固定 DuckDB **v2.0.0** 源归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `data_chunk.cpp::InitializeEmpty/GetTypes/Slice`、`vector.cpp::Reference/Slice`、`parquet_extension.cpp::ParquetWriteSink` 和 `column_data_collection.cpp::Append`：Slice 从原列重新引用并建立 selection；Immediate sink 与 Buffered 集合均通过原生 collection 追加函数保存数据，不持有调用方 DataChunk 指针。对照 `test_cpp_api_column_data_collection.cpp` 的临时 chunk 多次 Append 与 round-trip 断言。采用既有原生切片与集合所有权，不增加数据编码、计算或 spill 机制；未运行上游套件。

`partitioned_output_slices` 用多批次的反向 dictionary 输入，验证两种路由及两种写出模式下每桶完整袋结果（长文本、NULL、DECIMAL、UBIGINT、BLOB），涵盖原输入包装在 append 后释放。完整 `partitioned_output` 同时保留 spill、拒绝 spill、取消、Range 空桶、容器和指纹合同。循环外只减少项目侧重复类型列表与空包装构造，原生 Slice、sink 和 Buffered collection 的必要工作保持；未测量分配、CPU、写出或端到端收益。

## 通用 RPC 连接生命周期

内部通信统一使用 gRPC：控制消息为 unary RPC，来源、Shuffle 和结果文件为流式 RPC。角色身份、消息版本与提交权威保持；控制与文件读取使用独立有界工作池和 channel。连接、多路复用及流控由框架负责，业务暂存预算和 reader 排空仍由所有者管理。具体 deadline、fork 和停止规则见[transport契约](../reference/protocols/transport.md)。

控制调用与文件流使用分域缓存的 gRPC channel；连接建立、多路复用、流控与重连由框架管理。transport 不自动重放业务请求，超时仍表示结果未知，由原状态所有者核对。文件流的取消、完整性校验与 reader 排空继续服从输出生命周期；业务围栏不依赖传输连接是否复用。具体资源上限和错误映射由[transport 参考](../reference/protocols/transport.md)统一维护。

### 文件读取的完整性与备用副本

所有正常 Exchange 输入都携带选中输出摘要，独立于广播缓存资格。文件 Reader 先下载并核对字节数/摘要，验证成功才接受该地址。主地址的传输失败或摘要不符均可沿已有 fallback 地址读取，仍要求同一选中输出摘要；失败地址释放读取许可后再申请备用地址许可。两个地址均失败保留原输入索引的 FetchFailed，交给原 DAG 恢复，不选择其他 Attempt 或改变输出权威。取消优先于备用读取。普通来源无选中输出摘要时保持既有传输检查，不因此获得选中 Shuffle 块证明。详见[摘要回退修复](../work-items/shuffle-digest-fallback.md)。


<a id="shuffle-evidence"></a>
## 实现与证据索引

| 主题 | 详细来源与适用范围 |
|---|---|
| 当前组件与数据交接 | [架构源码表](#shuffle-architecture)，不以历史首片描述覆盖当前能力 |
| 分区身份和批次行索引 | [分桶源码对照](#shuffle-partition-boundaries)，区分 Spark 跨批次 sorter 与本项目单批 selection |
| 文件容器与 Writer | [固定上游依据](#固定上游实现依据与保留差异)、[Writer 机制与测试入口](#shuffle-writer-evolution)；保留 DuckDB 2.0.0 和 Spark v4.0.1 各自作用域 |
| 原生计划接入反例 | [历史取证边界](#原生计划接入约束与历史源码依据)，旧 DuckDB 缺陷不自动推广到当前版本 |
| 性能对照口径 | [Shuffle 计量指南](../testing/benchmarking.md#shuffle-storage-comparison)；文件数减少不等于整体收益 |

### 设计验证要求

验证须覆盖 Exchange 登记、块范围与完整覆盖、Broadcast 完整域、摘要与备用副本、输入索引、取消排空、缓存退出及 Writer 发布失败。物理容器与缓冲策略组合分别核对逻辑块不变、结果保留和清理；运行中恢复另覆盖 FetchFailed 与迟到输出。实际入口见[测试规则](../testing/README.md)，性能观测见[计量指南](../testing/benchmarking.md#shuffle-storage-comparison)，不从布局或源码存在推导容量与生产收益。

### Task 私有执行准备复用

Worker 一次取得经工厂校验的不可变区域描述，输出叶与恢复共用该描述；连接内绑定、共享 CTE 一次求值及错误语义不变，不复用跨连接的已绑定计划。普通 Shuffle 输入在同一 Task 内按 owner/key、字节数、fallback/key 与 SHA256 合并物理副本；逻辑输入、读取范围和重复行袋保留，别名使用独立路由与失败回调。重试不跨 Attempt 复用，取消及额度归还仍等待原预取/磁盘窗口排空。广播对象保持既有独立生命周期。

批次路由仅维护本批活跃桶的计数及稳定 selection，保持桶号顺序与桶内行序，Writer 仅访问活跃桶。依据固定 DuckDB v2.0.0 `PartitionedColumnData::BuildPartitionSel` 的活跃分区计数/selection 与 `partitioned_group_by.test`，保留 plain C++ 行号与既有 Parquet 批次机制；块持有参考 Spark v4.0.1 `ShuffleBlockFetcherIterator.releaseCurrentResultBuffer/cleanup` 及其 Suite 的关闭释放与失败断言，不迁移 Spark 记录解码或新增缓存权威。未运行上游测试，未据静态减少操作量断言吞吐收益。

### 窗口与传输分片定向量测

`shuffle_io_measurement` 由统一 runner 构建和运行：4 MiB 固定块首次校验后，重复 10,000 次 4 KiB 驻留随机读；随后三次完整读取同一 artifact，记录字节、回调数及耗时。不用耗时阈值判正确，不关闭摘要或取消检查，不构造逐值载荷。历史本机 Debug 样本仅覆盖回环读取，未覆盖远程带宽、并发与冷盘，不足以证明生产吞吐收益。具名报告为 `runs/test-runner/20261104T052456Z-20b3267f/report.json`；当前有界句柄复用与读缓冲合同见[执行边界开销收敛](#执行边界开销收敛)。

OFFSET 的编译片段仍保留可验证的分区号标记；Worker 在片段校验、恢复之后按当前 Task id 替换为 DuckDB 原生 BIGINT `BoundConstantExpression`，不将标量回调留在计算流水线。每次 Attempt 独立绑定，不把某个分区常量写回共享描述；原 Schema、完整 Count/Prefix/Apply 及错误、取消和重试合同不变。对照固定 DuckDB v2.0.0 `ConstantFoldingRule::Apply` 与 `test/optimizer/constant_folding.test` 的原生常量表示，本处只绑定已知 Task 元数据，不新增优化器规则，也不对业务表达式求值；未运行上游测试。

### 多文件输入准备与元信息复用

Worker 保留一个原生多文件扫描的集合绑定；对每个完整文件，使用固定 DuckDB MultiFile reader 的物理根列描述逐列核对数量、顺序、名字和精确类型，不以投影、隐式转换或按名合并放宽校验。带行范围的输入保留原生逐文件绑定及范围过滤。对照 DuckDB v2.0.0 `MultiFileBindData.initial_reader`、`MultiFileReader::CreateReader`、`ParquetMultiFileInfo::CreateReader` 和 `test/parquet/parquet_bound_schema_validation.test`；只适配既有默认 Parquet 读取选项，不改原生文件调度、解码或 spill，未运行上游测试。

`NativeFilePreparation` 仅存在于一次 Task 恢复期间，缓存成功核验的物理 Schema、footer 类型元信息与不可变 decoder，不缓存绑定计划、扫描状态或错误。缓存键来自 Worker 已验证物理块的共享身份，普通逻辑别名复制该身份；无此证明的路径保持逐文件校验。每个逻辑输入重新核对自身完整声明并拥有独立路由/取消/失败回调；每个扫描仍复制原生 FunctionData。重试创建新的缓存，不跨 Attempt 或查询复用，不改变输入多重性。缓存仅由串行绑定阶段访问，不接管 DuckDB 内存或数据批次。

边界类型元信息仍由固定DuckDB的`parquet_kv_metadata`读取。单个逻辑输入的路径互异时，把尚未由已验证物理身份缓存覆盖的文件列表交给一次原生查询，按返回的`file_name`逐项匹配；缺失文件元信息、重复目标key、NULL值及未知文件均拒绝，不依赖返回顺序。路径重复时保持逐项查询，以免把独立物理身份的验证按字符串路径合并；同一已验证物理身份的别名仍按原缓存复用。完整输入列表及扫描次数不变，元信息查询不构成业务数据物化，也不新增跨Task缓存。

对照固定DuckDB **2.0.0**源码`parquet_extension.cpp`中元信息函数注册、`MultiFileReader::CreateFunctionSet`的文件列表重载，以及`parquet_metadata.cpp`的KEY_VALUE_META_DATA输出与多文件迭代；核对`test/sql/copy/parquet/kv_metadata.test`、`kv_metadata_null.test`的缺失/NULL及BLOB元信息边界，未运行上游测试。只采用原生批量查询，保留本项目逐文件类型、取消、失败及不可变身份合同。

验证入口 `native_state_codec` 覆盖同一物理文件的逻辑别名、聚合状态、HUGEINT、UHUGEINT、STRUCT、独立身份分别验证及坏数据拒绝；历史基线报告为 `runs/test-runner/20261104T053922Z-24b7ff4a/report.json`。适配层调用次数不等同底层磁盘 I/O，短样本不能证明吞吐收益。

### 执行边界开销收敛

- Task 私有窗口为所有条目预建可 splice 的活跃/空闲节点，最后读者退出时转入空闲 LRU，淘汰不再扫描完整输入集合。窗口最多缓存 64 个物理读句柄；缓存满且句柄都在使用时只开本次读的临时句柄，不抢占活跃读者。缓存句柄不钉住文件或额度，淘汰仍须确认删除；每次读核对路径的设备、inode 和大小，保留 NOFOLLOW、取消、源摘要与资源失败边界。逻辑 DuckDB 句柄仍不拥有窗口文件。
- artifact 磁盘读量默认 1 MiB，可用 `ServerOptions.artifact_read_bytes` 在 64 KiB–1 MiB 的整数倍内设置；网络消息仍不超过 64 KiB，客户端及线协议不变。一份有界缓冲供后续消息使用，耗尽后才重新提交磁盘工作；分段读取和发送都检查取消。现有最多 36 个 artifact 流使读缓冲上界为 36 MiB，另计各流 64 KiB 消息及已有 RPC 开销，不改 DuckDB 内存治理。
- GlobalRank 与 OFFSET 都在固定片段验证、恢复后绑定当前 Task 的原生 BIGINT 常量；Count/Apply 的分区标记不再留作运行时回调。共享编译描述不写入 Task 常量，失败重试重新绑定。
- 广播磁盘副本的租约携带不可变物理身份，通过独立逻辑文件路由交给 `NativeFilePreparation`；读取持有原缓存租约，各逻辑输入仍有独立失败和取消回调。
- 分桶先识别已排序的活跃桶并直接保留顺序；对无序稀疏活跃桶排序，对无序且活跃桶超过桶域四分之一的批次按计数表线性重建有序桶集合；桶号及桶内行序不变。`dense_fallback=false` 保留等价的排序策略供对照，不影响分区语义。
- Consolidated 只在分配互不重叠物理区间时持有容器锁，实际定位写在锁外执行；每个逻辑 Parquet 流仍串行写入和计算摘要。失败可以留下私有未完成区间，但 Task 的所有输出必须成功结束、完整校验后才发布，不能暴露部分容器。
- 编码器、扫描局部 decoder 和 Range 路由复用 DataChunk 包装及类型描述。重新绑定时丢弃上一批引用，需要转换的列分配新原生缓冲，避免覆盖消费者仍引用的上一批；不缓存完整数据、不新增逐行编码、函数或 BLOB 信封。Shuffle 输出 sink 保持原有非并行调用合同，各输出端口拥有独立包装。

源码依据仍为固定 Spark v4.0.1 `ShuffleBlockFetcherIterator.next/cleanup` 与对应 Suite 的读者释放、失败和取消，以及 DuckDB v2.0.0 `DataChunk::InitializeEmpty/Reference`、`Vector::ReferenceAndSetType`、`ParquetWriter::FlushRowGroup/Finalize` 和原生定位写机制。保留 lemo 的完整块摘要、Task 发布围栏和窗口重取，不迁移 Spark Netty 或自建引擎内存/spill。历史定向量测见 `runs/test-runner/20261104T060356Z-31ad67eb/report.json`，仅覆盖本机驻留随机读取及固定消息大小的回环传输，不外推集群吞吐；未运行上游测试。

### Worker Shuffle 的事件等待与取消

Shuffle 输入预算、联合网络许可、批次完成、预取就绪、磁盘窗口及共享广播 loading 等待使用状态变化通知，不再以 10/20/50ms 定期检查完成或取消。等待者在外部取消检查之前记录通知代次，释放角色锁后检查，再按同一代次等待；通知先于真正入睡仍可观察，唤醒后重新检查状态。完成、失败、许可/Pin 归还及取消都发通知，不改变全局/owner/批次并发上限、轮转和备用 owner 重新排队策略。

Attempt 的进程内取消 token 随输入准备传递；Prefetch、Window 和批次另有局部停止源。取消先停止接纳/排队，向正在下载的 RPC 请求取消，等待读取线程及回调退出后才移除批次、归还剩余许可或清理文件。取消请求不代表 RPC 已结束；失败批次同样取消并排空兄弟读取。仅有检查回调适用于同步检查，阻塞调用必须携带所有异步变化来源的 token。没有取消 token 的可变标记不能替代通知。

共享广播加载属于对象 Entry，独立于首个需求方的 Attempt。每个 acquire 单独登记需求；单个需求取消只离开自身，最后一个 loading 需求离开、对象 destroy、查询关闭或 cache 停止才取消 loader。多对象 acquire 的首次失败取消本组其余需求并 join，其他组仍需要的共享加载继续运行。unpersist、磁盘删除失败保账、对象身份及普通私有输入回退保持原合同。

本次机制对照固定 Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）：读取 `ShuffleBlockFetcherIterator` 的 fetch 回调、`results.take`、请求/字节额度释放与 cleanup，及 `ShuffleBlockFetcherIteratorSuite` 的提前结束、损坏和 OOM 场景；读取 `Task.kill`、`TaskContextImpl`、`TorrentBroadcast`、`KeyLock` 和对应广播测试。采用完成入队/阻塞等待、取消隔离、退出排空和共享加载需求分离；保留本项目已有有界 reader pool、公平准入、完整 Parquet 块交接和失败分类，不引入 Spark JVM 队列、线程中断或逐块流式消费。上游测试未运行；本地运行证据以交付报告为准，不据静态对照声称跨查询无死锁或集群性能提升。

源码依据仍为固定 Spark v4.0.1 `ShuffleBlockFetcherIterator.next/cleanup` 与对应 Suite 的读者释放、失败和取消，以及 DuckDB v2.0.0 `DataChunk::InitializeEmpty/Reference`、`Vector::ReferenceAndSetType`、`ParquetWriter::FlushRowGroup/Finalize` 和原生定位写机制。保留 lemo 的完整块摘要、Task 发布围栏和窗口重取，不迁移 Spark Netty 或自建引擎内存/spill。定向量测报告 `runs/test-runner/20261104T060356Z-31ad67eb/report.json`：10,000 次驻留 4 KiB 读取，句柄打开 10,000→1、约 104→38 ms；4 MiB 回环传输始终 64 个消息，三种读缓冲的样本中位耗时约 7.15/7.45/6.30 ms。它们只证明该样本的调用与时延，不能外推集群吞吐；未运行上游测试。

#### Shuffle 传输重试与恢复计数

传输重试保持同一份选中输出的身份、地址、长度与摘要，不创建新 Task。到达传输预算或不可恢复错误后才上报 FetchFailed；Master 校验输出身份后按既有依赖失效规则重算，不引入存在性探测或第二份输出权威。Task Attempt 编号跨 Stage 轮次单调分配，仅用于围栏；真实 Task 执行/Executor 丢失失败独立计数，成功选择输出后清零，取消旧轮次不消耗该失败预算。FetchFailed 按有效 Stage 失败轮次去重计数，仍使用原 max_attempts 预算；成功完成 Stage 后清零连续失败轮次，迟到事件不增加次数。

固定依据为 Spark v4.0.1 `RetryingBlockTransferor`、`TransportChannelHandler`、`TaskSetManager` 和 `DAGScheduler`，以及 `RetryingBlockTransferorSuite` 的已完成块不重试/次数耗尽，`RequestTimeoutIntegrationSuite` 的空闲失败，`DAGSchedulerSuite` 的连续失败轮次和迟到 FetchFailed 断言。采用分层失败预算、同块重试与旧代次围栏；保留 gRPC 每流计时及现有有界共享执行器，不照搬 Netty 连接级 120 秒默认值或 JVM 重试线程池。上游源码固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；未运行上游测试。
