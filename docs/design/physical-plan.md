# 分布式物理计划设计

后端列、Hash和聚合签名使用 DuckDB `LogicalType`，只在实际交接边界编码为稳定 Schema；类型完整性与物化能力分开校验，详见[类型设计](types.md#2-逻辑类型物理表示与公共schema)。

## 1. 状态、目标与范围

状态：**W01～W07 架构切换阶段已完成；原 29 类物理节点均已接通所选实现的构造、属性准备、RDD、Stage 与原生编码；代表性运行范围和参数限制见下表**。节点类接通不表示所有 SQL、类型或参数组合均恢复。生产入口保持 `NativeQuery → DuckDB LogicalPlan → PhysicalPlan → RDD → Stage/Task → Worker`，没有旧 BoundPlan、raw SQL 或直接 Stage 后备。自有物理优化入口已接初始自动广播选择及合法侧转换，选择合同见[优化器参考](../reference/optimizer-framework.md#初始自动广播的选择合同)；窄链组合的当前范围和验证见[执行区域](#窄依赖与-mapreduce-执行区域)，不新增 AQE 策略。

核对环境为 macOS ARM64 / Debug、本机两个注册 Worker；架构首批实现基线为 `2098137`；后续源码审计基线为 `85b3d542`（`codex/physical-plan`）；该实现系列已在 `96c03bee` 合入本地 main，未推送；后续工作区改动的运行范围须以对应 runner 报告为准。实际证据由统一 runner 的 `native_physical_pipeline`、`native_physical_contract` 和 `pg_resident --case physical-operators-first-batch` 提供。组合验证由 `pg_resident --case physical-combinations` 补充。协议描述测试使用不执行的片段工厂，不能替代查询结果；原 PG 首批入口另由 `physical-pipeline` 覆盖。没有物理多机、故障恢复、完整 SQL 或全部旧测试通过的结论。

目标是在 DuckDB LogicalPlan 与已有 Stage/Task 之间建立显式、完整、可校验的分布式 PhysicalPlan，将散落的物理决策收敛到这一层。沿现有 Dataset/RDD 和原生片段能力演进，不从零重写执行引擎。总体角色见[总体设计](README.md)，关系/字段/Dataset/RDD 的数据视角见[数据分层](data-description.md)，DuckDB 接入见[规划复用](duckdb-distributed-planning.md)。

本改造采用一次性架构切换，以目标结构落地为完成标准。允许直接重做内部接口、图/Task 编码和协议，放弃旧保存计划、历史 reader、混版本运行和中间版本可用性；不建设过渡兼容层或长期双路径。允许现有 SQL 能力、优化、AQE、恢复及其他交互暂时缺失，后续另设独立事项恢复，不作为本改造的阻塞门槛。该范围约束后续各工作包，实际实现和参数限制见下方实现表。

自有物理优化入口目前只接初始广播选择及 Hash→Broadcast 分布实现转换；DuckDB 自带关系优化保留。首期不新增复杂优化器：不新增成本搜索、Join 重排、通用表达式等价推理、自动子图物化、跨查询缓存或新的 AQE 策略。DuckDB 关系规划和节点内计算职责保留。下文的类型、输入域、分区、状态和顺序合同描述目标架构应表达的语义，不要求此次完成全部行为恢复或运行证明。

剩余查询的定位边界：Q43/Q59 的 DECIMAL scale 损失发生在 LP 形成前，已沿[入口定型合同](duckdb-distributed-planning.md#34-语义与权限)修正无约束 NUMERIC NULL。Q64/Q72 在 `0c824c53` 上加临时编译诊断复现原有 20 秒超时（`runs/tpcds-local-_zig_oak/observation/report.json`）。对 Q64 的 15 个、Q72 的 10 个普通 Join，逐一比较 LP 区域与编码后重新解码的原生片段：Join 类型、条件数和条件文本一致；Q72 后续 Join 的三条等值与数量不等式均保留，不能把仅一个 Hash 分布键误解为仅执行一个谓词。编译/执行两次会话均核对，原始映射与编码记录在同目录 `lp-pp-join-audit.txt`。两个热点 SingleJoin 各是一个完整域 Task，两侧各读一次声明输入，未发现重复分区读取。

已确认的物化代价：Q64 的客户人口属性不等值连接映射为 PP node 31 / Stage 58，完整写出 295,157,808 行、211,060,684 存储字节，耗时约 13.24 秒；后续 Stage 59 重分区在取消前已运行约 5.80 秒。Q72 的日期不等式连接映射为 PP node 11 / Stage 20，完整写出 93,776,165 行、53,409,257 存储字节，耗时约 4.40 秒；Stage 21 重分区约 5.61 秒，Stage 22 的后续等值连接尚未完成便被取消。行数和字节来自该次 master `materializations.log`，时长来自 `events.log`；取消时长不是完成耗时。以固定数据独立计算婚姻状态频数乘积及三份 date_dim 连接基数，分别与上述 Stage 行数完全一致（`runs/tpcds-local-svjudym2/join-cardinality-audit.json`；runner `20261031T124007Z-dfe3d0b1`），只证明这两处基数，不能替代完整 SQL 结果比较。

因此当前证据支持“LP 已有大中间关系，PP 又逐 Join 物化并重分区”的执行区域边界限制，而非已复现的丢谓词或重复行缺陷。固定 DuckDB v2.0.0 的 `plan_comparison_join.cpp` 保留全部条件选择 Hash/range/nested-loop 实现，`physical_operator.cpp::BuildPipelines` 按 source/sink 与管线组织本地执行；已读取相应源码，未运行上游测试。当时普通 Join 分别生成 Stage。当前[窄链组合](#窄依赖与-mapreduce-执行区域)接通了可证明的广播等值链与逐分区计算，但非等值规格、共享及求值边界仍保留独立实现；不会未经证明合并跨 Shuffle 的 HashJoin，不能据此承诺解决两条超时。本轮未调整 Join 顺序、算法策略、超时、数据或 AQE，临时 C++/oracle 诊断入口已撤销，未交付运行代码变更。

本轮 NUMERIC NULL 修正后的同一制品分两批覆盖全部原始 99 条 TPC-DS SQL：97 条与固定 DuckDB oracle 一致，仅 Q64/Q72 保留原有 20 秒超时，Q43/Q59 均恢复完整有序结果。首批 runner 在 Q65 后达到其 300 秒整体上限（报告状态为 failure，观测报告仍标记 running），随后仅补跑 Q66–Q99；这不是一次完成的 99 条运行。两批主程序 SHA256 为 `909d123c960220dff132893cc3a72590330936b8ee8bb1696b535d3187c71194`，前端模块为 `bc0bcb7d06b38409d9036f919eab18d48525f8566354b02de20c784099f60d51`，数据清单相同；汇总及两份原始报告指针见 `runs/tpcds-decimal-final-coverage.json`。环境仍为 SF 0.01、macOS ARM64/Debug、本机双 Worker、AQE 关闭；未修改查询、数据或单条超时，不能外推性能、多机或全部 SQL 能力。

### 分区非等值 Inner Join

`PartitionedNestedLoopJoinNode`（O29）接通固定左侧 streamed、右侧完整复制的普通非等值 Inner comparison Join。LP→PP 在无可用等值键、条件确为非等值比较、谓词无易变/副作用时选择该规格；左侧继承已有 RDD 分区域，不要求可 Hash 列，不新增行路由 Exchange。不使用统计信息、成本模型、Join 重排或 AQE。Outer/Semi/Anti/Cross 和其他形态保留已有实现，不能把此规格当作通用后备。

规格冻结原生谓词区域和左右端口；属性准备只要求右 Broadcast，左侧为 Any，RDD/Stage 沿左侧分区域逐任务完整读取右侧。全图验证拒绝重复 streamed 桶、复制侧缺块/角色交换；native codec 重新核对实际图的左右来源、Inner 类型和全部非等值谓词。输出保留任务分区域；原 streamed 分布键仍可见且类型/比较语义一致时保留其分布保证，不新增排序保证。后续 HashJoin 和 Exchange 的语义及分布要求不变。来源空输入、NULL、重复行及可失败表达式继续由原生模板负责，恢复/取消/Attempt 选择权威不变。

原生格式 20、scope 12、Task 29 与 Protobuf 新枚举显式区分该能力，详见[Task 协议](../reference/protocols/task.md#task-v29-分区非等值-inner-join)。`fragment.cpp::partition_contract` 的既有二来源等值 Hash 合同不被放宽，三输入组合和跨 Join 片段融合未接入。直接合成全局 SingleRegion 会改变父 HashJoin 的分桶；固定 DuckDB `physical_join.cpp::BuildJoinPipelines` 的右 build 依赖也意味着简单合并不能保证消除巨大状态，故不据此宣称解决 Q64/Q72。

源码依据为固定 Spark v4.0.1 [BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 的输入分布、Inner 行对枚举与 streamed 分区域，以及 [EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 的显式分布要求；已读取 [JoinSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala) 的非等值结果和分布选择测试。节点内算法仍由固定 DuckDB v2.0.0 `plan_comparison_join.cpp` 选择，比较/NULL 语义不重写。只采用完整复制、分区覆盖与唯一输出约束，不移植 Spark JVM/codegen、自动广播阈值或优化规则；未运行上游测试。

计算后接 Exchange 的展开沿既定 RDD 依赖接入生产 Task 的输出 writer，而非先写普通文件再由独立 Task 读回分桶。Hash/Gather/Broadcast 共用该路径：生产输出只有一个直接消费者、不是公共结果/显式 SharedBoundary、Exchange 槽映射和 Schema 恒等、生产任务尚未拥有 Exchange 布局时，将既定输出布局附到生产 Stage。PP 与 RDD 节点保留，计算和 Exchange trace 指向同一 Stage；`LoweringResult.inline_outputs` 标记未物化的内部输出，不为它伪造文件坐标。共享消费者或非恒等映射保留独立读取/映射，不能覆盖已有输出、忽略投影或改变字段身份。Worker 已有 query chunk→Shuffle writer→完整发布路径不变，重试仍重做整个 map Task，消费方仍只读选中 Attempt 的完整桶。

新增源码依据为固定 Spark v4.0.1 [ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 的 child.execute→prepareShuffleDependency，和 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的窄依赖连续执行与 Shuffle Stage 边界；读取 DAGSchedulerSuite 的缓存祖先、失败/取消及 FetchFailed 场景。采用生产计算直接进入 Shuffle writer 的边界，保留 cspark C++ 原生片段和文件/块合同，不迁移 Spark 调度器或恢复权威，未运行上游测试。该 Exchange writer 步骤与后续[窄链组合](#窄依赖与-mapreduce-执行区域)分别持有自己的输入映射与分区证明。不按 TPC-DS 编号、表名、列名、行数或超时选择路径。

本轮最终制品验收：`runs/test-runner/20261031T140319Z-308c0f10/report.json` 的 native_physical_pipeline、native_physical_contract、typed_execution、module_boundaries、documentation 全部通过。新增合同覆盖非连续源分区身份、Hash/Gather 直接 writer、共享消费者保留物化及非法桶合同；真实 Worker 场景覆盖非等值后接分组聚合、NULL/重复行/空输入/自连接与已有完整输入拒绝。`pg_resident --case physical-runtime-boundaries` 四项取消、超时保存点恢复、溢出、多行 scalar 错误通过（`20261031T140418Z-dbadc9b6`）。未运行上游测试、全部历史测试入口或完整 99 条查询，代表通过不外推任意窄依赖链组合。

原始 Q64/Q72 同一制品复跑见 `runs/tpcds-local-20n_hhms/observation/report.json`，汇总和实际 Stage 片段见 `runs/tpcds-standard-exchange-final.json`。环境维持 SF 0.01、本机双 Worker、Debug、AQE 关闭、statement_timeout=20 秒；两条均编译接受且直接写 Hash Shuffle，但最终仍超时、结果对照未运行。Stage 数分别由原 84/48 降为 48/26。Q64 streamed 源只有一个分区，非等值 Join 不人为再分桶扩任务，其计算连同 Shuffle 写出约 17.97 秒完成，后续等值 Join 约 1.21 秒后被取消；Q72 非等值加 Shuffle 两个任务约 2.40/3.69 秒，后续等值 Join 约 16.02 秒后被取消。这是一次本地观测，不是性能基准；没有减少 LP 连接基数、改变 Join 顺序或保证 20 秒完成的结论。runner 的 passed 仅表示观测流程完整结束，不能计为 SQL 通过。

按剩余超时来源复核：Q64 的非等值+Hash 写出两桶为 149,515,036/145,642,772 行，总和仍为独立核算的 295,157,808；Q72 为 46,744,711/47,031,454，总和仍为 93,776,165，没有观察到 Shuffle 放大或严重桶倾斜。Q72 后续等值 Join 的另一输入共 23,490 行，大输入仍是上述日期组合。保存的 LP/编码审计与当前 builder/codec/restore 调用链未见左右交换、谓词丢失或重复读取；Worker query chunk 直接进入既定 writer。Q72 两 Worker 本次查询累计 input_fetch 约 0.12/0.15 秒，execute 约 19.67/18.44 秒，进程 user CPU 约 21.18/19.81 秒；指标包含该查询全部任务，不冒充单个 HashJoin profile。现有证据指向大中间结果的节点内计算，不是网络/派发等待；改变连接顺序、选择 build 侧或提前减少输入归优化策略，本轮不改。没有发现新的非等值主干合同缺陷，不据耗时继续改写语义；尚未完成的通用窄链融合不等于可以跨必要 Shuffle 消除这次大输入。该次 20 秒运行未完成结果对照，hash build/probe/spill 各自耗时未单独测得；完整结果证据见下段。原始计数摘录见 `runs/tpcds-timeout-classification.json`。

完整功能核验随后沿同一 runner 作延长等待诊断，不变更 SQL、数据、资源或优化器/AQE：Q64 请求约 19.77 秒，Q72 约 100.13 秒，均执行成功、完整有序结果与固定 DuckDB oracle 精确文本一致。汇总 `runs/tpcds-q64-q72-completion-final.json`；原始报告分别在 `runs/tpcds-local-_klhwo5d/observation/report.json`（Q64）及 `runs/tpcds-local-_dw63ptj/observation/report.json`（Q72）。两轮及前述 20 秒运行的主程序、PG 模块和数据 manifest SHA256 均一致。首次仅放宽 statement 的 Q72 诊断仍遭默认 60 秒 Task deadline，不能计为通过；最终 Q72 同时显式设置 statement/Task/admission 240 秒等待，保留外层 runner 期限。延长诊断不代表通过默认 20 秒基线。

独立只读频数核算（`pg_resident --case tpcds-cardinality-audit`，`runs/tpcds-cardinality-5pvmctl3/report.json`）表明，Q72 后续 inventory/date 等值 Join 在当前 LP 顺序下应产生 1,205,693,550 行，不能只用前一级 93,776,165 行估算总计算量。完整结果匹配支持本数据/环境下 LP→PP→Shuffle→Worker 路径功能正确；本轮没有发现需继续修改的非等值主干合同缺陷。减少此类中间结果或调整 build 侧留给优化策略，不能把两条完成证据外推为全部 SQL、所有分区布局或性能验收。

非等值路线的结论必须分三层：固定右完整复制的纯 comparison Inner 路线已有结果与覆盖验证，但不是所有非等值 Join 的完整实现。Outer/Semi/Anti、任意 OR/Any 谓词、左 build 与两侧大输入的分区配对执行不由该节点接通；非恒等映射及任意窄依赖链也没有全部融合。右侧固定复制是当前已选策略，不能冒充 Spark 的统计/提示驱动多策略选择。没有本轮语义错误证据，不等于一般类型、内存压力、多机失败或全部策略已验证。

大中间关系也不是 SQL 的必要计算量。新增只读基数实验（`runs/tpcds-cardinality-czgnkdtg/report.json`）显示：Q64 从 store_sales 的 28,810 行沿销售客户、销售人口属性和客户当前人口属性的等值关系绑定后，比较候选为 26,270 行，不等谓词保留 21,095；不必先产生两个人口属性表的 295,157,808 行组合。Q72 先应用既有销售侧 cd/hd 条件得到 540 行，再绑定 sold/ship 日期与年条件得到 158 行，日期不等式保留 147；全部 Inner 条件结合后为 6 行（尚未做两个 Left Join/最终聚合）。这些是不同合法连接顺序的关系前缀计数，包含提前应用的原有等值/过滤条件，不能说仅更换非等值算法便使相同关系的基数下降；没有改生产 SQL/LP 或部署重排。

固定 Spark v4.0.1 源码对照：SparkStrategies 对有等值键的 Join 提取 equi keys 与 residual condition；无等值键时按广播资格/提示选 BroadcastNestedLoopJoin，InnerLike 可用 CartesianProduct，最后仍可能退到昂贵/内存不足的广播 NestedLoop。BroadcastNestedLoopJoinExec::innerJoin 本身仍枚举 streamed×build 候选并检查条件，若固定相同关系与条件，其输出行袋基数不能神奇减少。Catalyst ReorderJoin/PushDownPredicates 可重组连续 Inner 区域及安排已有条件；CostBasedJoinReorder 另要求开关、各输入 rowCount 和 DP 数量门槛（SQLConf 中 CBO/reorder 默认均关闭）。不能把 Spark 的所有这类改善都归给 CBO/AQE，也不能保证启用它们必得好计划。已读取 SparkStrategies、BroadcastNestedLoopJoinExec、CartesianProductExec、joins.scala、Optimizer、CostBasedJoinReorder、SQLConf 和 JoinSuite 相关非等值/广播测试；未做同数据 Spark EXPLAIN 或耗时实测，未运行上游测试，不给出 Spark 相对耗时结论。

优化入口受控对照进一步区分了下压与重排：`runs/native-optimizer-audit-20261031T150932Z/summary.json`（runner `20261031T150956Z-d9ee297e`，仅规划诊断模式）使用同一 owned Query、Schema、规则与固定 DuckDB 2.0.0；当前来源回调未知，对应基数估计回退为 1。基线中 Q72 的 year/cd/hd 条件、Q64 的价格/颜色/年份等条件已经出现在对应 Filter，并非未做下压。仅在测试 LogicalGet 上注入固定数据 manifest 的真实行数后，Q64 的两人口属性独立不等连接、Q72 的独立日期不等连接均消失；原不等谓词附在带等值键的 Join 上，含义未删除。回调命中 Q64=38/Q72=22、未命中均为 0；没有传列 NDV/min/max，没有新增规则或改生产接口。Q64 的不等条件随 customer→sales 等值条件检查；Q72 的日期不等式随 ship date 等值条件检查。因此这两条坏顺序与来源行数未交给已有内核优化器有直接受控计划证据，不能归为“单纯条件没下压”，也不需要先另写一套关系优化器。该受控对照只证明行数交接对这两条计划的影响；生产交接与执行验证见下文。来源统计从固定来源合同取得，缺失仍保持未知，测试 manifest 行数不进入生产代码。

实际核对的固定 DuckDB 源码为 `LogicalGet::EstimateSourceCardinality`、`NodeStatistics`、`RelationStatisticsHelper::ExtractGetStats` 与 Planner::Optimize 入口，并读取 `test/optimizer/joins/relation_statistics_bindings.test` 的绑定/统计对齐场景。诊断只替换测试扫描实例的估计回调，保留生产代理不可执行和绑定校验；没有迁移或修改上游优化算法，也未运行上游测试。

来源行数生产交接已接通（固定来源 rows_known→连接本地回调，缺失未知/已知零/冲突/跨连接隔离另有合同测试）。普通构造继续运行固定 DuckDB 规则，未新增优化规则或 AQE。真实总行数使既有 Join 重排消除 Q64/Q72 的独立非等值维表组合，并使 Q64 触发原生 partial aggregate pushdown。

#### 通用聚合状态物化边界

DuckDB 已生成的 export / Join / combine_aggr / finalize 保留原生表达式及频次参数。普通 LP Aggregate 即使导出状态也选择 CompleteAggregate，按原分组键保证同组完整；只有显式构造并拥有 Partial/Merge/Final 合同的执行链才逐分区执行 Partial。状态类型不决定执行阶段。Project、Filter、Join、SharedBoundary/SharedRead 保留状态的 ValueId、槽位和 AggregateState 角色；没有基于查询编号或“含状态”新增 SingleRegion。现有完整域算子的必要 Gather 不因此消除。

原生模板中的状态仍为 AGGREGATE_STATE；Task 的输入/输出 Schema 使用 BLOB。编码器在最终输出槽投影之后调用现有 pack，消费端按冻结的原生输入类型调用 unpack；纯 Exchange/共享读取只搬运信封，不反复解包。PP 状态身份使用固定构建与完整 BinarySerializer 类型签名，不能用省略函数参数的类型显示名作身份；聚合 Spec 签名随 Stage 请求交接，并与冻结模板核对。状态不能作 Hash、分组比较或排序键，不能作为公共结果。Worker 沿既有 codec 核验构建、类型、长度、完整消费及 NULL 信封；失败仍走普通任务失败/候选输出发布合同，没有新增恢复权威或 Task 字段。

上游依据为 Spark **v4.0.1** 的 [AggUtils.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 与 [BaseAggregateExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala)：显式阶段、缓冲区身份及 Clustered/AllTuples 输入要求；DuckDB **v2.0.0** 的 `src/optimizer/partial_aggregate_pushdown.cpp` 和 `test/optimizer/partial_aggregate_pushdown.test`：状态导出、合并、Join 重数及空/NULL 语义。保留的架构差异是 cspark 传输 DuckDB 版本化状态信封，而非导入 Spark JVM 缓冲区与运行时；未迁移新的优化器、调度或 AQE 机制，未执行上游测试套件。

#### 内部宽整数与已展开 GroupingSets

普通 GROUP BY 使用 GROUPING 时，DuckDB LogicalAggregate 或 owned 查询块的空 grouping_sets 列表表示隐含的完整键集合。LP→PP 在普通与闭合 grouping 两个构造入口将其具体化为一次完整键集合；显式空集合（列表中的空成员）、顺序和重复集合保持原样。GroupingSetsSpec 的非空集合校验不放宽，Worker 继续执行原有 DuckDB 片段。

本处适配实际读取了固定 DuckDB **v2.0.0** 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）中的 `src/planner/binder/query_node/plan_select_node.cpp`（向 LogicalAggregate 传递 grouping_sets/grouping_functions）、`src/planner/operator/logical_aggregate.cpp`、`src/execution/physical_plan/plan_aggregate.cpp` 和 `src/execution/operator/aggregate/physical_hash_aggregate.cpp` 构造函数（空列表展开为全部 group 键），并核对 `test/sql/aggregate/grouping_sets/grouping.test` 的普通 GROUP BY 返回 GROUPING=0、多键、NULL 与显式 CUBE 场景。采用相同隐含集合语义，具体化位置提前到 cspark 的严格物理合同边界；不迁入新的聚合算法、恢复机制或复杂类型能力。未执行上游测试套件，项目验证范围见[当前工作项](../work-items/native-planning-completion.md#pg-native-query-split-open)。

Q14 的 owned 根块带 GroupingSets，但固定 DuckDB v2.0.0 已把它展开成普通 CTE、状态聚合与 Union。LP→PP 仅在优化后仍有多 grouping set 内核时选择原有 GroupingSets 完整输入实现；已展开的计划逐节点转换，不再按原 SQL 标记把整个查询当作单完整输入，也不再选择 `grouping_sets_state` 或 `compressed_aggregate` SingleRegion builder。各分组聚合沿原键聚集，原生 grouping mask、合成 NULL 和重复分支保持原表达式及 Union 槽身份。

Q14/Q17/Q29 另共同暴露 `finalize(state) → HUGEINT → CAST/除法` 的中间边界。HUGEINT 是原生精确值，不是 Decimal38，也不是业务 BLOB。新增内部 NativeValue 角色覆盖 HUGEINT/UHUGEINT，借用现有值序列化管线使用独立 `cspark_native_value_pack_v1/unpack_v1` 及 `CSPARK_VALUE_1:` 信封；完整 128 位、NULL、类型和构建身份随值传输。同一固定类型/构建的宽整数采用规范编码，等值分组可对信封按现有 BLOB Hash 分桶，再恢复原生值完成组内比较；该证明不等于原生整数 Hash 值相同，也不提供字节序排序。AggregateState 仍不能作键，NativeValue 不能作排序键或公共结果。内部 STRUCT 的受控扩展见下文；不开放公共宽整数/PG 参数返回。Worker 恢复原生 HUGEINT 后继续执行原 CAST、除法与错误，不移动求值位置、不增加强制 Single。

内部 NativeValue 也接受递归具有规范编码的 STRUCT：叶子限于可公开编码的精确标量及 HUGEINT/UHUGEINT，排除 FLOAT/DOUBLE、带 collation 文本和其他复杂类型。pack/unpack、反序列化与类型身份使用同一递归判定，保持字段顺序、字段类型、嵌套结构和容器 NULL；NULL STRUCT 与字段全部 NULL 的非 NULL STRUCT 不合并。完整固定类型的相等值具有相同信封，沿现有 BLOB Hash 分桶，再恢复原生 STRUCT 执行 DuckDB 组内比较。此分桶证明不声称信封 Hash 等于 DuckDB 原生 STRUCT Hash。没有 COUNT/REGR_COUNT 特判、构造键盲目摊平或强制 Single，也未改变公共 Schema/Task 协议。

实际上游依据为固定 DuckDB v2.0.0 `src/common/types/value.cpp::SerializeInternal/SerializeChildren`（NULL 标记、按字段顺序递归编码）和 `src/common/value_operations/comparison_operations.cpp::ValuePositionComparator`（STRUCT 子值按 NotDistinctFrom 比较），以及 `test/sql/types/struct/struct_comparison.test`、`test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`。本项目复用原生无损序列化，增加固定构建/类型/长度/完整消费校验；未运行上游测试套件。浮点序列化保留原始表示，而等值语义合并正负零及 NaN，因此不能借此接入浮点复合键。后续须分离无损值传输与等值路由键；不得在 pack 中改写原值，或把普通 BLOB Hash 冒充原生 STRUCT Hash。当前聚合剩余失败与验证见[复合键工作项](../work-items/native-planning-completion.md#pg-native-query-split-open)。


依据实际读取的 DuckDB **v2.0.0** `src/common/types/value.cpp::SerializeInternal/Deserialize`（INT128 原样编码）、`extension/parquet/column_writer.cpp`（HUGEINT/UHUGEINT 默认写 DOUBLE）、`src/optimizer/grouping_sets_optimizer.cpp::TryRewriteGroupingSets` 与 `test/optimizer/grouping_sets_optimizer.test`（CTE 级联、分支、NULL 与重复集合）。另核对 Spark **v4.0.1** 的 `ShuffleExchangeExec.prepareShuffleDependency`、`UnsafeRowSerializer` 与 `UnsafeRowSerializerSuite`（行字节往返、空输入关闭、spill 与 SortShuffleManager 场景）：分区键决定 Shuffle 目标、计算值用引擎内部表示传输，消费端恢复行值。本项目保留 DuckDB 向量执行与现有 BLOB 文件边界，使用原生 Value 序列化而非移植 JVM UnsafeRow；这里只采用无损类型和值传输合同，不声称迁移 Spark 二进制布局或其整套 spill。沿项目原有 BinarySerializer/任务失败和发布合同适配，未导入新的上游优化规则、JVM 执行链或恢复权威。不是采用有损 Parquet 默认映射；未执行上游测试套件。

本轮 99 条观测进一步揭示 Q70/Q86 的真实错误：旧选择把所有 STATE_EXPORT 聚合当成 Partial，最细分组按源文件分裂，粗级 combine 汇总却正确。固定 DuckDB 的 GroupingSets 级联会直接 finalize 最细层已完成的分组状态，因此函数导出标记不是分布式 Partial 执行阶段。现已删除该隐式 Partial 选择；普通逻辑聚合保持 Complete，带组时沿原键 Hash 聚集，全局聚合遵循 AllTuples。codec 根据已选 Complete 合同复核真实导出聚合的分组键，编码为 HashAggregate/必要 Single；Worker 重新推导同一完整分组证明。原有显式 Partial 片段及 Partial/Merge/Final 选择保持独立，不放宽未证明的域。新增用例让最细组横跨两个源文件，并保留重复 grouping set，验证完整行袋而非只核对粗级总数。

新增函数需要同步版本部署，`native_fragment_build_id` 更新为同一 DuckDB 摘要的 `cspark-native-2`；任务 Schema 和字段布局不变。旧 Worker 即使有同一 Task 能力号，也因构建标识不符在执行前拒绝，不静默回退。历史 native-1 状态/片段不作为 native-2 的可重放兼容承诺。

通用状态传输已提交为 `122140e7`，适配 main 的原生类型及单输出接口后合入本地 main `19eb40a8`，未推送。上述正常状态级联、宽整数及完整分组修复的验证基线为 `19eb40a8` 加本节所述改动；精确提交与集成关系以 Git 历史为准。

最终制品验证：`runs/test-runner/20261031T170240Z-44ee44ab/report.json` 的 pipeline（含跨文件最细组/重复 grouping set）及模块边界通过；`runs/test-runner/20261031T170033Z-7c457dd3/report.json` 的原生 codec 通过，未重复运行已覆盖的场景。其他未变化的物理节点/Task 协议合同复用 `runs/test-runner/20261031T165209Z-6222434a/report.json`；这些独立检查不作为上游完整测试套件、跨架构或多机恢复证明。

最终本机双 Worker、SF 0.01、默认 20 秒、AQE 关闭的原始 TPC-DS **99/99 执行成功且结果完整匹配**：`runs/tpcds-local-yddkpyz8/observation/report.json`，runner `runs/test-runner/20261031T170425Z-ede7763d/report.json`，binary SHA256 `e7530666a247cee5396dc2370dc6e8d641f975322e7c8e554cc603fa5e6c3eeb`。Q14/Q17/Q29 请求耗时约 4.007/0.522/0.449 秒，Q64/Q72 约 0.922/0.500 秒，Q70/Q86 约 0.948/0.653 秒，均 ordered_equal。中途 `runs/tpcds-local-e6hbwlbs/observation/report.json` 的 97/99 暴露了最细层状态分组错误，不作为当前能力结果。没有修改查询、数据、超时、优化器或 AQE 规则取得通过；此规模功能验证不外推为全部 SQL、容量或物理多机性能。

### RANGE 键物化的类型提升

窗口 ORDER 键被物化为列时，RANGE endpoint 也必须消费同一个值。Binder 可把 ORDER 提升为更宽类型，但 endpoint 的原生算术仍保留提升前的操作数签名；仅替换整棵 ORDER cast 会漏掉该原始操作数。键物化沿普通 cast 链逐层调用固定 DuckDB `BoundCastExpression::CastIsInvertible`，只有每层都可逆且不是 try-cast 才从物化键恢复原操作数类型，再替换 endpoint 引用。原算术函数签名、结果类型和 NULL 行为保持，未知/不可逆链不借此放行；原身份、边界方向和 offset 检查继续执行。此规则同样覆盖合法 DECIMAL 宽化与 DATE→TIMESTAMP 提升，不按 SQL 或 offset 字面量特判。

实际读取固定 DuckDB v2.0.0 `src/planner/binder/expression/bind_window_expression.cpp::BindRangeExpression/BindWindowExpression` 的边界绑定与共同类型提升、`src/planner/expression/bound_cast_expression.cpp::CastIsInvertible` 的可逆证明（BOOL、FLOAT/DOUBLE、有损数值转换等拒绝），及 `test/sql/window/test_window_range.test_slow` 的 numeric 类型与 RANGE 场景。采用其原生操作数类型和可逆判定，不放松片段身份校验、不新增窗口执行算法。归档摘要同上，未执行上游套件；已有 PG RANGE 场景和最终交互验证见[当前工作项](../work-items/native-planning-completion.md#pg-native-query-split-open)。

### 当前实现与验证边界

公共模型、typed Spec、visitor、克隆和结构校验由 `cspark_plan` 拥有；[节点目录](../../include/cspark/plan/physical_node_list.inc)现为 30 类。普通编译组合归 [sql_execution.cpp](../../src/cli/sql_execution.cpp)，原生会话、值槽和模板归 [physical.cpp](../../src/native_planning/physical.cpp)。模板不含运行状态，Stage 展开只消费已选方案，Worker 继续执行固定原生片段。

| 节点 | 已接通实现与选定合同 | 代表验证与保留限制 |
|---|---|---|
| Source / Empty / PartitionLocal / SingleRegion | 固定来源、typed empty、逐分区 Filter/Project；无源 SingleRegion 只求值一次 | 读取、过滤、投影、空输入、Values seed；动态/存储侧过滤、公开零列及一般零列 CTE、虚拟/嵌套列与未证明的 NOT NULL 仍拒绝。非无源 SingleRegion 接通显式 `grouping_sets_input` 完整域和必要的 `evaluation_demand` 求值域，不作为通用后备 |
| Values / Generator | 0 输入独立 Single，或完整 Single seed 后逐行展开；受控 integer generate_series | VALUES 重复行/NULL、生成器及空生成器；不开放任意 LATERAL 或多 SRF zip |
| Exchange / HashPartitionedJoin / BroadcastJoin / SingleJoin | Hash/Gather/Broadcast/Range 显式布局；Hash 单个直接等值键；固定 BroadcastRight；其他完整域 Cross/非等值 Join | Inner、Left/Right/Full、固定广播 Inner/Left、NOT NULL 侧的扩展/保留；Semi/Anti 使用相同已绑定类型和分区合同，不推导输出 Hash；没有独立覆盖所有 JoinType 的运行结论。Full Broadcast、非法 build 侧和自动广播不开放 |
| CompleteAggregate | 普通分组按首键聚集，全局为 Single；可输出已声明签名的状态信封，不拆分最终标量 | SUM DOUBLE 分组/全局/空输入；HUGEINT 不直接成为边界列；全局与所选分组收尾片段可保留内部值，HUGEINT 内部传输见上文，公共宽整数仍拒绝 |
| PartialAggregate / MergeAggregate / FinalAggregate | `NativePlanningOptions.state_aggregates=true` 明确选择；原生 export → BLOB 状态封装 → combine → finalize | 分组/全局/空域及签名/阶段篡改拒绝；限定原生回调齐备的 COUNT、数值 SUM/AVG、固定宽度 MIN/MAX；DISTINCT/FILTER/ORDER 不强拆。默认不主动拆分；DuckDB 已生成的逻辑状态导出仍保持完整分组，无新增拆分规则 |
| GroupingSetsAggregate | 一个经证明的完整物化输入/直接分组键；DuckDB 优化出的内部 CTE/状态留在同一模板 | 普通/重复 grouping set、COUNT/GROUPING 掩码；保留 set occurrence、真实/合成 NULL；复杂来源须满足有限完整输入证明，相关或未闭合状态仍拒绝 |
| Distinct / OrderedDistinct | 显式完整 Single；Distinct On 携带选行排序，不宣称全局保序 | 普通去重、Distinct On、NULL/重复行；未恢复分布式 HashDistinct 选择规则 |
| UnionAll / SetOperation | Union 按有序分支拼接新分区域，保留重复 producer；Intersect/Except 完整 Single | ALL/DISTINCT、重复消费、非连续分区 ID 和可空性扩宽；协议测试拒绝错列、收窄与假冒 Union，普通 Narrow 不放宽 |
| Sort / TopN / Limit | 显式全局 Sort、完整 Single GlobalFinal TopN、全局 offset/Limit；没有局部候选优化 | 多键方向/NULL、TopN、无序 Limit、Limit 0；9 个真实 PG 隐藏键场景覆盖终端投影、表达式/Join/聚合排序、空域/Limit 0；中间 Project/Filter/Limit 已有完整排序键存活与消费合同，动态/百分比 Limit、WITH TIES 仍拒绝 |
| Window | 完整 Single 的窗口区域，显式输入分组键/排序要求，不宣称结果有序 | 分区排序 ROW_NUMBER；不同 partition/order/frame（含实际 offset/exclusion）规格拆成连续窗口节点，并恢复原始列序；其他函数仍由原生模板/codec准入，未恢复 Hash 窗口布局 |
| RangeBounds / RangeRoute | `NativePlanningOptions.range_sort=true` 选 ExistingNativeRangeV1；同一已求值数据袋求 min/max、广播边界、路由、Range Exchange、末端桶内 Sort | 一键排序与空域；隐藏桶列不返回。只支持末端可见直接键，非末端排序/额外上层投影不声称可用；不新增采样或均衡算法 |
| SharedBoundary / SharedRead | 非递归物化 CTE 的显式 SharedId/occurrence；producer 编译一次，读取保留实际分区域 | 共享自连接、重复 Union 消费；不自动共享相似子图，不开放递归、相关或未消费物化域 |
| PartitionedNestedLoopJoin | 固定左流分区、右完整复制；非等值 Inner、完整原生谓词 | 继承 streamed 分区和完整复制覆盖，格式 20 / Task 29；不支持 Outer 或三输入融合 |
| ClosedSubquery | 经原生去关联的 Scalar/Mark/Single/Delim 封闭区域；自包含输入子图按端口绑定完整 Single 域 | 标量、相关 EXISTS、NOT IN/NULL、多行错误；保留原生三值与基数错误，不新增跨 Task Apply；无外部来源采用显式独立一次求值；一般相关形态及部分公开 NOT NULL 证明仍有限制 |

[shared](../../src/native_planning/physical_shared.inc)、[subquery](../../src/native_planning/physical_subquery.inc)、[aggregate](../../src/native_planning/physical_aggregate.inc)、[range](../../src/native_planning/physical_range.inc)及[私有分组状态](../../src/native_planning/physical_private_states.inc)是同一 session 实现的私有片段，不是第二个编译器。state/range 的显式选项由现有编译 API 接收，当前 PG 常驻默认路径不自动选择它们，也没有新增对应 SQL 语法或 CLI 开关。

普通分组的字符串压缩不再选取旧 `compressed_aggregate` SingleRegion builder。压缩 Projection、按键聚集的普通 Aggregate 与解压 Projection 各自保留在 PP 中，UHUGEINT 由内部精确信封传输；输入 Hash 的资格来自规范编码的等值证明，完整组内计算仍由 DuckDB 完成。没有改写压缩/解压表达式、移动 Filter/Limit 或改变 Join 顺序。

源码依据为固定 DuckDB v2.0.0 的 `src/optimizer/compressed_materialization/compress_aggregate.cpp::CompressAggregate`、`compressed_materialization.cpp::CreateDecompressProjection` 和 `src/function/scalar/compressed_materialization/compress_string.cpp`、`compressed_materialization_utils.cpp`；已读取 `test/optimizer/compressed_materialization.test_slow` 的内部函数拒绝及压缩/解压计划断言、`compressed_materialization_grouping_sets.test` 的分组和 NULL 场景。适配只负责计算区域边界，节点内算法和调度/恢复合同不变；未运行上游测试。项目回归入口为 `native_physical_pipeline`，检查跨分区 Union、长字符串/NULL/重复/空输入及计算快照拒绝；原始 Q66 通过 `pg_resident --case tpcds-local` 按查询 ID 单独观察，不据单条结果外推其他宽整数查询。

### 窗口 COUNT 的非空证明

物理规划对原生绑定为 BIGINT `count` / `count_star` 的窗口聚合保留非空输出证明：空帧、全 NULL、FILTER 与排除边界仍由 DuckDB 内核计算，COUNT 返回计数值；其他窗口结果继续保守标记为可能 NULL。证明来自绑定后的函数身份和返回类型，不采信调用者要求的非空 Schema，也不改变窗口算法或执行分布。

依据固定 DuckDB v2.0.0 的 [count.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/aggregate/distributive/count.cpp)（计数 finalize 与窗口零值）、[window_aggregate_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/window/window_aggregate_function.cpp)（窗口聚合选择）和 [test_empty_frames.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/window/test_empty_frames.test)（COUNT 空帧与排除边界）；未运行上游测试。项目通过 `native_physical_pipeline` 核对 COUNT 可证明、SUM／值窗口不可冒充非空，通过 `worker_execution` 核对多参数 COUNT、NULL、ROWS／RANGE、空帧与空输入。此 COUNT 证明不覆盖标量非空推导或任意关闭区域。

ROW_NUMBER（BIGINT）、PERCENT_RANK／CUME_DIST（DOUBLE）另外按绑定窗口函数的名称、内核枚举和返回类型证明非空。依据固定 v2.0.0 的 [window_rownumber_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/window/window_rownumber_function.cpp) 和 [window_rank_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/window/window_rank_function.cpp)：这些执行器为每个消费行写入数值，比例排名的短分区／空帧分支写入零；同一空帧测试提供对应回归。NTILE 的 NULL 参数／空域可产生 NULL，不能套用此证明。其他排名函数、标量表达式及关闭区域仍不在此范围；未运行上游测试。

局部投影另外识别绑定后的 BOOLEAN `IS DISTINCT FROM`／`IS NOT DISTINCT FROM` 为非空，NOT 仅在其子表达式已有同一局部证明时继承；普通等号及 NOT 的可空子表达式继续拒绝非空声明。依据固定 v2.0.0 的 [is_distinct_from.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/vector_operations/is_distinct_from.cpp)、[boolean_operators.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/vector_operations/boolean_operators.cpp)、`bind_operator_expression.cpp` 和 `execute_operator.cpp`，以及 [is_distinct_from_validation.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/fuzzer/pedro/is_distinct_from_validation.test)。只补充投影属性，不改变三值逻辑、求值／错误顺序或关闭区域；项目正反例由 `native_physical_pipeline` 验证，完整 NULL 真值表和重复行由 `worker_execution` 验证，未运行上游测试。

数值 greatest／least 仅在至少一个同返回类型参数已有局部非空证明时标记非空；CONCAT_WS 仅在 VARCHAR 分隔符已有证明时标记非空。不能因其他字符串参数非空而忽略可空分隔符，也不能把所有参数均可空的极值函数认作非空。依据固定 v2.0.0 的 [least.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/scalar/generic/least.cpp)、[concat_ws.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/string/concat_ws.cpp) 及 [test_least_greatest.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/function/generic/test_least_greatest.test)、[test_concat_ws.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/function/string/test_concat_ws.test)；仅推导属性，不删除参数求值或修改内核 NULL 行为。项目由 `native_physical_pipeline` 检查证明／拒绝边界，`worker_execution` 检查原混合类型、NULL、空串、Unicode 和多批次行袋；未运行上游测试。

关闭区域的直接输出证明按精确叶节点身份和输出槽接回已建立的物理输入列属性，不从公共 Schema 反推；通过直接列投影、Filter、常量 Limit、Order／TopN 和窗口输入透传列保留。新增窗口结果复用同一 COUNT／受限排名证明，其他窗口值仍可空；不跨 Join、Union、CTE 等未证明的内部节点传播，所以外连接补 NULL 的列不能继承源表非空属性。依据固定 v2.0.0 的 [logical_window.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_window.cpp)、[logical_limit.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_limit.cpp)、[logical_projection.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_projection.cpp) 的列绑定规则；窗口值语义仍由前述固定内核负责，未改变消费、分布、求值顺序或调度。`native_physical_pipeline` 覆盖可信非空输入正例和可空输入／外连接／可空窗口反例；`worker_execution` 保留 6000 行完整分区仅消费一行输出的 SUM／COUNT 断言。未运行上游测试。

### 整数序列的非空证明

整数序列的非空属性只来自已核对固定内置函数身份、三列 BIGINT 流式参数及列映射的 `generate_series`。按 LogicalGet 的实际绑定，只证明本节点生成的 BIGINT 值／ordinality，不给透传种子列附加非空属性。INTEGER 输出经过固定内置的普通 BIGINT→INTEGER CAST 时，仅继承直接输入列已有的证明；不覆盖 TRY_CAST、自定义转换、其他类型转换或可空输入，不从公共 Schema 反推。越界仍报错，不将可能报错等同于可能产出 NULL。

依据 DuckDB v2.0.0 的 [range.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/table/range.cpp)（序列向量、NULL 参数与零步长）、[physical_tableinout_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/projection/physical_tableinout_function.cpp)（ordinality 与种子透传）、[logical_get.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_get.cpp)（生成列／种子列绑定）和 [cast.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/operator/cast.cpp)（普通 CAST 报错与 TRY_CAST 区分）；另核对 [test_range_function.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/table_function/test_range_function.test) 与 [ordinality_inout.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/ordinality/ordinality_inout.test)。项目只补物理属性，不改序列执行、参数消费、分布或错误优先级。`native_physical_pipeline` 覆盖 INTEGER／BIGINT、有无 ordinality、函数身份与可空输出／转换拒绝；`worker_execution` 的 6001 行正常序列使用原生片段，零步长、NULL、LIMIT 0 的旧专项断言保留。未运行上游测试。

### 多输入 UNION ALL 的分区局部证明

原生片段新增受限 UnionLocal：仅接受至少两个不同固定来源端口各出现一次，经确定性投影／过滤和 UNION ALL 连接的树。UNION DISTINCT、Limit、排序、聚合、窗口、Join、CTE、重复来源端口、易变或有副作用区域不取得该证明；仍沿既有完整域或其他专用合同执行。序列化和恢复都从实际原生树推导，不从调用者 scope 反推。RowLocal 的单来源限制保持不变。格式23／Task32 的版本与能力门禁见[协议参考](../reference/protocols/task.md#格式23多输入-union-all-与-task32)。本阶段只接通独立 Source 端口的固定 Task 图，不接通共享／Shuffle 菱形图，不改主规划器分支拼域和恢复机制。

已核对固定 Spark 4.0.1 的 [UnionRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 与 [RDDSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala) 的分区来源映射和重复 Union，以及固定 DuckDB 2.0.0 的 [physical_union.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_union.cpp) 的分支执行。保留拼接与重复行语义；cspark 只增加多输入任务局部计算的证明，不引入 Spark RDD 运行时或改写 DuckDB Union 算法。`typed_execution` 保留原 Union 空分支的三个 Task、输入端口1／2、输出端口0、显式空输入与完整行袋；`native_physical_pipeline` 检查全局／重复来源和伪造证明拒绝，`task_protocol` 检查格式往返和旧 Worker 门禁。未运行上游测试。

### 菱形共享输入的袋局部证明

GroupedUnionLocal 独立于单来源 RowLocal 和独立 Source UnionLocal。先读取实际原生树，保留每个来源到输出的投影／过滤顺序；仅将列引用按当前输入槽规范化，遵循 `exchange_reuse.cpp::ProofBuilder` 的固定内核 Copy／Equals 比较方式，使用计算链多重集而非去重集合或SQL／哈希文本。来源的完整物理名称／类型、输出类型、槽映射、表达式函数／绑定数据和每条链的出现次数均须对应。规范化仅比较，不改执行树、不交换链内算子。证明有深度、节点、表达式和叶子预算；拒绝可变／有副作用／可能报错表达式及未闭合域。默认优化器将完全相同子计划物化为CTE时仍拒绝，不关闭优化或改用Single宣称已接通。

固定菱形由两个生产Task的Hash三桶输出，交给三个消费Task；消费的两个端口经同一read_group完整读取同一桶。新证明专门验证单一父Stage／输出／Exchange身份和逐桶完整且唯一的覆盖，再复用原有Schema、重复块、全组覆盖及FetchFailed追踪。输入端口按扫描0→1、消费0／1→1／2映射，输出0、group0、Stage／Task／ProducerPartition身份保持。原normal／loss测试继续核对重复行、NULL、编解码／诊断计划、仅生产Task0的attempt1补算一次及不生成重启恢复状态；没有新增调度、OutputTracker或恢复权威。协议门禁见[格式24](../reference/protocols/task.md#格式24共享分组袋局部证明与-task33)。

源码依据为固定 DuckDB 2.0.0 的 [expression.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/expression.cpp)、[physical_union.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_union.cpp) 与 [common_subplan_optimizer.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/common_subplan_optimizer.cpp)，以及固定 Spark 4.0.1 的 [UnionRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 和 [RDDSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala) 的父分区映射／重复Union。仅适配cspark现有片段和共享读取合同，不引入Spark运行时，不把这项受限证明外推为任意DAG等价或CTE执行能力。项目验证入口为native_physical_pipeline、typed_execution、task_protocol、native_fragment_codec、worker_execution、cluster_registry及模块／文档检查；未运行上游测试。

### 空结果的非空证明

只有固定内核实际生成的 `LOGICAL_EMPTY_RESULT` 获得零行域的非空证明：该节点保留原类型与列绑定，物理执行直接结束，不输出任何值，也不输出 NULL。证明不依赖公共 Schema、估算行数或“可能过滤为空”；DummyScan 仍是单行种子，维持原保守属性。空输入上的全局聚合会产生新结果行，SUM 的 NULL 行为继续由聚合自身证明，不能继承 Empty 的零行属性；外连接仍由原有补 NULL 合同处理。

依据固定 DuckDB v2.0.0 的 [logical_empty_result.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_empty_result.cpp)、[physical_empty_result.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/scan/physical_empty_result.cpp) 和 [filter_pushdown.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/filter_pushdown.cpp)，另核对 [test_sum.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregates/test_sum.test) 的空输入 SUM。项目只修正物理属性，不新建空结果算子或更改优化器规则。`native_physical_pipeline` 核对真实 Empty、实际含 NULL 的非空结果和空输入 SUM 的拒绝边界；`worker_execution` 直接空结果使用原生片段，保留 INTEGER NOT NULL／DECIMAL／VARCHAR 原 Schema、零行／无虚假 NULL 行及空输入 COUNT=0／SUM=NULL 断言。未运行上游测试。

<a id="global-aggregate-finalize"></a>
全局聚合的收尾 `Projection → … → Aggregate`（中间可含常量 Limit/Offset）在具有原生整数 SUM 的 HUGEINT 中间值、输入与最终输出均为已有业务类型时，LP→PP 选择 `SingleRegion(ClosedNativeRegion, global_aggregate_finalize)`。区域保留原生 SUM/COUNT、除法及显式最终 CAST，完整输入和单行结果沿既有 Single 合同传递；空输入和全 NULL 的 NULL/COUNT 行为、累计溢出及最终 CAST 错误由固定 DuckDB 执行。仅接受无分组键/分组函数的全局聚合，宽值必须来自已有有符号整数 SUM，拒绝易变或有副作用区域。常量切片保留在原 LP 位置，不删除、不跨越投影；OFFSET 跳过单行聚合结果时，上层可失败 CAST 不提前执行。动态/百分比或带未消费剪枝状态的切片仍拒绝，分组收尾不因此穿过 Limit。区域编码复核家族和冻结快照；不新增公共宽整数、分组聚合区域、部分聚合策略或优化器规则。

已证明的全局聚合收尾区域允许把 VALUES/Dummy 等无外部来源的输入完整保留在原生体内，此时没有外部输入端口，仍只生成一个 Task；这不将其他闭合原生族改为任意无输入区域。LP 家族证明、编码时冻结计算核对及恢复绑定检查保持生效。依据固定 DuckDB 2.0.0 的 `plan_aggregate.cpp` 无分组聚合分支、`plan_dummy_scan.cpp`，以及 `test_empty_aggregate.test`、`test_sum.test` 的聚合与空输入语义；本次仅修正 cspark 外部输入准入，未更换上游算法或运行上游测试。

混合普通聚合和 DISTINCT 时，固定 DuckDB 的 `multi_stage_aggregate_rewriter.cpp` 会生成共享 MaterializedCTE 及 CrossProduct 的单行全局聚合分支。收尾家族也接受这一有限结构：共享 producer 自包含且无相关列，每个分支无分组键，跨分支合并仍为单行；所有业务输入及最终输出可无损编码，内部宽值只允许有符号整数 SUM。保留原生 CTE producer 的单次求值与 NULL/空输入语义，不把 HUGEINT 分支拆到文件边界。对照上游 `test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`、`test/sql/aggregate/aggregates/test_sum.test` 和 `test/issues/rigger/big_sum_cast_bug.test`，未运行上游测试；项目管线覆盖重复/NULL、空输入、全 NULL 及超过 BIGINT 的精确混合 SUM 结果。

固定 DuckDB v2.0.0 `src/optimizer/aggregate_function_rewriter.cpp::AvgRewriteRule` 对全局 AVG 生成 SUM/COUNT 及最终除法；这里保留生成后的 LP，不自行重写 AVG。已读取 `test/optimizer/avg_rewrite_profitability.test` 的共享状态/NULL 边界和 `test/sql/aggregate/aggregates/test_avg.test`、`test_bigint_avg.test`；未运行上游测试。项目 `native_physical_pipeline` 覆盖跨分区全局 AVG/SUM/COUNT、超过 BIGINT 的精确 SUM、空输入/全 NULL、最终 CAST 越界、LIMIT 0 和冻结证明拒绝。原始 Q13 通过 TPC-DS 单查询入口观察，不把该区域外的 HUGEINT 拒绝或其他查询自动计为已恢复。常量切片适配另对照 `src/execution/physical_plan/plan_limit.cpp`、`src/execution/operator/helper/physical_streaming_limit.cpp` 及 `test/sql/limit/limit_exceeds_child_cardinality.test`、`test_limit0.test`；只保留原生切片和终止行为，不迁移其可选 DISTINCT 算法。项目管线增加大于单行结果的 LIMIT、OFFSET 跳过越界 CAST、LIMIT 0、实际消费报错及空/全 NULL 场景；原始 Q97 独立观察。

分组聚合的连续收尾投影采用现有 `CompleteAggregate`：原 LP 的聚合输入是唯一片段输入，物化业务键按首键 Hash 聚集，全部分组键和聚合表达式留在原生片段，收尾后才输出公共类型。宽中间值的识别沿上述有符号整数 SUM 合同，不创建新的节点类型、聚合算法或分布策略。分组键仍须为已物化直接列；分组函数、非普通 grouping set、易变表达式及未登记 codec 的跨 Task 类型继续拒绝。存在可失败收尾表达式时，构造必须从现有 `evaluation_demands` 取得该投影的 Complete 输出需求；有限/未知需求不提升为完整消费。若原生 LP 已把最终求值放在 Limit 上方，宽整数信封可保留该控制边界，不能据旧的 HUGEINT 不可物化限制继续拒绝。片段编码重查 LP 形态、冻结分组键及原生 HashAggregate 合同，Stage/RDD 沿既有分区合同展开，不降为全局 Single。

源码对照包括固定 `AvgRewriteRule::ShouldRewrite` 在 AVG 与同参数 SUM/COUNT 共存时的分组改写、`test/optimizer/avg_rewrite_profitability.test` 的不同 NULL 模式反例，以及 `src/execution/physical_plan/plan_aggregate.cpp` 的分组列/分区输入核对。cspark 只保留既有 LP 的聚合与收尾计算区域，Worker 继续选择本地物理算法；未迁移上游优化规则，未运行上游测试。`native_physical_pipeline` 覆盖多文件重复组、NULL 键、复合计算键、空/全 NULL、超过 BIGINT 的 AVG 累计、三分区展开、分组键/片段键篡改拒绝及有限消费拒绝；原始 Q17 由 TPC-DS 入口单独观察。

Join 或物化 CTE 的消费者不能保证完整消费分组收尾时，不能把 Unknown/Prefix 需求提升为 Complete。对于已识别的有符号整数 SUM 收尾，LP→PP 可选择显式 `SingleRegion(ClosedEvaluation, aggregate_demand)`：要求区域根是完整消费的 Join 或物化 CTE，保留可失败收尾及控制其启动、停止的本地消费者，外部纯业务输入仍通过既有 PP 子图提供。内部宽值不成为传输列，CTE producer 和每个 read occurrence 不复制；普通完整消费的分组仍使用 Hash CompleteAggregate，共享域仍沿既有 Shared 路径。含易变、副作用、顺序或未闭合绑定的候选不准入，不以普通构造失败作为选择条件。

为使排序保持显式 PP，物化 CTE 的作用域可穿过直接列引用投影，以及确实会完整读取输入的 Order/正数、零 offset、无动态剪枝 TopN 外壳；保持原绑定和输出类型，不跨表达式投影、Filter、Join 或 Limit，不改变 producer/read、Join 顺序或表达式。显式聚合状态与私有 GroupingSets 状态不走此归一化。编码重新验证区域家族和冻结证明；Stage/RDD 复用既有 ClosedEvaluation 的完整 Single 输入合同。该有限适配不提供任意部分消费子图的自动闭合。

源码依据为固定 DuckDB v2.0.0 的 `src/execution/physical_plan/plan_cte.cpp`、`src/execution/operator/set/physical_cte.cpp`：纯 CTE 的 `STOP_WHEN_UNCONSUMED` 与 consumer 注销控制 producer 生命周期；`logical_materialized_cte.hpp` 的输出绑定/类型来自 continuation。已读取 `test/sql/cte/materialized/test_materialized_cte.test` 的多次读取、LIMIT、排序和 Join 场景；保留原生消费和报错机制，未运行上游测试。项目 `native_physical_pipeline` 覆盖 Join 收尾、共享双读/外层 TopN、未启动与实际消费的越界 CAST 及冻结证明拒绝；原始 Q75/Q78/Q83 由 TPC-DS 入口独立观察。

区域编码在 Binder 分配的新索引上重绑，普通区域按 child 边界，封闭/状态/Range 区域仅递归替换已声明代理叶。会话内代理身份与片段 wire 端口分开：先在原会话复制模板，再于独立编码连接逐代理重绑为本片段 1…N；同步生成输入绑定及 Hash/Broadcast/Range 端口。单片段真实输入仍最多 128，不以累计编译身份消耗 wire 预算；原来源、固定 Schema 和会话模板不被重注册覆盖。复制树后解析类型；构造 TableFunction 的取锁调用在事务外。Source/Filter/Join 的内部 payload 通过显式输出投影恢复所选列槽，不截断批次。外连接 NULL 扩展创建新的 ValueId，保留侧不变。状态阶段和 GroupingSets 参数冻结到区域，prepare 只可重绑 producer，不可改变阶段、签名、set occurrence 或值槽。

有序 Project/Filter 通过 `LocalRegionSpec.input_order` 要求完整 Single 输入和全部排序键，输出必须保留这些值及原有证明；公共结果的裁剪使用 ResultContract 显式映射。顺序字段沿行保持链传递，并在关系域边界停止；完整构造与来源依据见[字段需求与顺序传递](#内部字段需求与顺序传递)。

隐藏键验收由 `pg_resident --case physical-hidden-order`（9 场景）与 `native_physical_contract` 的终端投影合同提供；实际运行报告为 `runs/test-runner/20261030T104110Z-4668f5b6/report.json`，物理合同/原有主干/模块边界与文档检查报告为 `runs/test-runner/20261030T104230Z-d7048d96/report.json`。字段名和列数保持公共输出，完整行序与固定 DuckDB oracle 比较；这些证据不包含中间多层裁剪、Range 上层投影或所有方言组合。

多窗口构造沿固定 DuckDB v2.0.0 `src/execution/physical_plan/plan_window.cpp::CreatePlan` 的分组、窗口链和最终输出投影恢复机制；在已有逻辑模板层完成必要拆分，然后逐个构造现有 WindowNode，每个节点继续要求完整 Single 输入与其 partition/order。cspark 按完整 partition/order/frame、实际 StartExpr/EndExpr 与 exclusion 保守分组，不采用上游共享排序前缀或跨 frame 合并优化。`LogicalWindow::GetColumnBindings` 的“输入列＋窗口列”完整输出逐槽恢复；`ColumnBindingRewrite::ApplyToChild` 只改当前父子边界，并向祖先传递完整绑定映射，避免改写新窗口链内部引用。核对的上游测试包括 `test_duplicate_partition.test`、`test_rownumber_orderby.test`、`test_window_rows.test`，未运行上游测试。无新增窗口函数、类型或自有优化规则。

多窗口实际验证由 `pg_resident --case physical-multi-window` 提供：10 个场景覆盖不同 partition/order/frame offset/mode/exclusion、交错结果列序、后续 Filter/Join、分组后窗口与空输入。真实 PG → 常驻 master → 两个注册 Worker 的行序、结果类型及列名与固定 DuckDB oracle 一致；报告为 `runs/test-runner/20261030T105142Z-8184d430/report.json`，逐场景记录在 `runs/pg-resident-wg4a_u2x/physical-multi-window.json`。不外推未登记窗口函数、动态范围、任意相关子查询或物理多机。

RDD 的 `concatenated_inputs` 和 `replicated_input` 明确标记 Union 分支和复制输入；验证器按物理 kind/角色核对，不由分区数量猜测。Union 仅允许 nullable false→true，且字段身份、名称、类型和逐组覆盖必须匹配；普通 Narrow 仍精确保留分区和 Schema。Range 的 Gather/Broadcast/Range Exchange 落实到已选生产输出布局，以保存 Bounds/Route 对同一数据袋的证明，不合并计算区域。

旧 split/stage/partial 直接 Stage 分派、属性准备/Exchange 复用规则和历史保存计划编译入口保持删除。现存 LocalPlan、Dataset/RDD、Worker codec、调度/恢复及旧 AQE 辅助消费者不作为新查询后备。旧测试中仍有已删除接口引用，不从具名聚焦通过外推旧测试全集可编译。

### 源码完整性审计（2026-10-30）

首轮审计起点为 `85b3d542`；已实施的合同状态随下文回填，工作分支 `codex/physical-plan`。本节依据当前构造、校验、属性准备、RDD、Stage 和编码源码逐项核对，不以历史完成说明或 SQL 通过替代实现结论。**28 类目录均有选定合同的下游 visitor，但不等于完整 DuckDB LP 转换器。** 同一节点的输入形态、字段映射、行域及原生 codec 准入仍有限；28 类也是本项目的分布式节点集合，不是 DuckDB 全部 LogicalOperator 的一一枚举。

审计读取：[构造与编码](../../src/native_planning/physical.cpp)、[共享输入](../../src/native_planning/physical_shared.inc)、[闭合区域](../../src/native_planning/physical_subquery.inc)、[状态聚合](../../src/native_planning/physical_aggregate.inc)、[Range](../../src/native_planning/physical_range.inc)、[结构校验](../../src/plan/physical_nodes.cpp)、[结果校验](../../src/plan/physical_plan.cpp)、[属性合同](../../src/plan/physical_properties.cpp)、[准备](../../src/master/planning/physical.cpp)、[RDD 展开](../../src/master/planning/physical_rdd.cpp)与[校验](../../src/plan/physical_rdd.cpp)、[Stage 展开](../../src/master/planning/physical_stages.cpp)、[生产组合入口](../../src/cli/sql_execution.cpp)、原生 task/fragment、Worker 输出和 PG 结果描述接点。未逐项重审调度恢复、所有原生函数、存储格式或平台实现；本段是静态索引，运行证据按对应专项另列。

#### 28 类节点逐项结论

“接通”仅指表内选定合同的构造和下游链闭合；“有限”表示还有明确未接形态。“验证缺口”独立于实现状态；代表运行范围仍以上表为准，不因本次审计扩大。

| 节点 | 静态结论 | 已有合同与通用限制 |
|---|---|---|
| Source | 有限 | 固定代理、普通标量列和固定文件/范围；动态/存储过滤、虚拟/嵌套列仍拒绝；无业务列需求保留已选载体，不承诺任意零列来源 |
| Empty | 接通所选叶子合同 | 保留 typed empty；可空性保守，公共 NOT NULL 描述仍受结果合同限制 |
| Values | 有限 | 独立 Single 或完整 Single seed；表达式仍由原生 codec 准入，非任意 LATERAL |
| Generator | 有限 | 固定 BIGINT generate_series 合同；非通用表函数、多 SRF 接口 |
| PartitionLocal | 有限 | Filter/Project 构造接通；默认构造仍传完整输入，显式槽位映射可选列/重排；已声明有序的行保持链保留全部键，普通无序节点仍不推断文件顺序 |
| Exchange | 接通选定布局 | Hash/Gather/Broadcast/Range；Hash writer 单键，Range 依赖显式 Bounds/Route，末端 Exchange 结果仍需计算节点 |
| HashPartitionedJoin | 接通所选合同，部分变体缺独立验证 | 首个可用直接等值/NOT DISTINCT 键分桶，完整连接条件保留；多条件 SQL 不因此被简化为单条件 |
| BroadcastJoin | 有限 | 显式合法 BroadcastRight；build 完整复制，probe 按既定 RDD 域消费；支持所选 Narrow/Shuffle/Gather，已复制 probe 仅一次完整消费 |
| SingleJoin | 接通所选完整域 | Cross 和不满足分区准入的非等值使用显式 Single；完整 predicate 由 DuckDB 执行 |
| ClosedSubquery | 有限 | Scalar/Mark/Single/Delim 闭合域；无外部叶的闭合计算已用独立一次求值合同接通；一般 Apply 及更广相关形态未通用接入；Delim 不能由 EXISTS 示例推导全部已验证 |
| CompleteAggregate | 接通普通所选合同 | 全局 Single 或按首组键聚集，原生计算保留全部组键；依赖直接物化键和可支持中间类型 |
| PartialAggregate | 有限、显式选项 | 固定状态 export/codec，非 DISTINCT/FILTER/ORDER 自动分解 |
| MergeAggregate | 有限、显式选项 | 固定签名 combine，分组按已选键聚集；状态/阶段有冻结校验 |
| FinalAggregate | 有限、显式选项 | 固定状态 finalize；保留状态签名与最终公共结果合同 |
| GroupingSetsAggregate | 有限 | 专用闭合区域保留 set occurrence/原生内部状态；经绑定与求值域证明的 Join、投影、普通聚合及 Union 输入可先形成物理子图，不能外推任意派生形态 |
| Distinct | 接通完整 Single | 去重语义由原生模板保持；分布式 Hash 去重是可选布局，不是必补正确性机制 |
| OrderedDistinct | 接通完整 Single | 选行排序为输入合同；不据此宣称物化输出全局有序 |
| UnionAll | 接通分支拼域合同 | occurrence、重复 producer 和非连续分区有专用校验；逐分支投影保留各自完整文件 Schema 和槽映射，再汇入统一输出；公共结果可显式选列/重排 |
| SetOperation | 接通完整 Single | Intersect/Except 的 ALL/DISTINCT 保留原生语义；其他并行算法是可选实现 |
| Sort | 有限 | 全局 Single 和选定桶内排序；排序键在行保持链内部存活，在最终公共输出裁剪；更广 LP/codec 形态仍受准入限制 |
| TopN | 有限 | 完整域 GlobalFinal；局部候选是优化，动态/剪枝形态未统一构造 |
| Limit | 有限 | 常量 limit/offset、完整 Single 及 required_order；动态/百分比、WITH TIES 等尚未通用接入 |
| Window | 接通所选完整域，多规格已拆链 | 完整 Single、partition/order 输入合同和原始列序恢复；非易变计算键已在输入物化；函数/范围 codec 和非空证明仍有限 |
| RangeBounds | 有限、显式选项 | 同一已求值数据袋的单键 min/max，非通用采样或成本选择 |
| RangeRoute | 有限、显式选项 | 固定边界广播和桶路由，当前消费者/末端形态受限；普通 Single Sort 已有正确实现 |
| SharedBoundary | 有限 | 非相关物化 CTE producer 一次；无保留读者的求值边界未接通 |
| SharedRead | 有限 | SharedId/occurrence 与完整宽度对应；每个读取 occurrence 有独立输出 ValueId，同次读取内保留重复值；无递归/相关读和通用列子集映射，不把文件行序当排序保证 |
| SingleRegion | SourceFree、有限分组与需求闭合域接通 | DummyScan 一次求值；`ClosedEvaluation/evaluation_demand` 保留显式 Limit/CTE 内部求值；`grouping_sets_input` 完整私有域有专用证明和冻结校验；已展开状态级联走普通节点；其他 family 仍拒绝，不是任意 LP 的兜底 |

#### 按调用链复核的覆盖索引

本表依据代码分支和测试断言存在性归类；“已有观察点”不等于该组全部形态已运行。各族都经过节点校验、prepare、RDD/Stage 与原生编码；Worker 继续使用同一恢复/执行入口。本轮未重审全部 Worker 标量内核、存储适配、调度恢复和跨平台行为。

| 节点范围 | 构造/执行责任接点 | 已有观察点 | 剩余边界 |
|---|---|---|---|
| Source、Empty、PartitionLocal | `source/local/build`；Source split、unary RDD、区域编码 | `native_physical_contract/pipeline`；row-domains、order-demand | 动态/虚拟来源；LocalRegionSpec 步骤/计算区域/输入顺序已冻结核对 |
| Values、Generator、SingleRegion | `extended/build`；Single seed、独立/逐 seed 校验 | seed/zero-column 合同；first-batch、row-domains | seed/模板行数/生成函数/结果类型/端点/ordinality、SourceFree、有限分组域及 evaluation_demand family 已冻结；一般表函数/LATERAL 未准入；前端 generator 参数中的 unary-minus 表达式仍拒绝（显式负数字面值可用） |
| Hash/Broadcast/Single Join | `relational/extended`；输入布局满足、逐端口 RDD reads | input-read 正反例；first-batch | 类型/谓词区域/左右键及等值模式、Broadcast 角色已冻结；各类型与布局组合仍应分项补证 |
| CompleteAggregate | `relational`；首组键聚集或全局 Single | computed-key、first-batch、closed-inputs | 完整分组列表与计算区域已冻结；中间类型准入及全部函数组合仍有限；PG 前端聚合内 ORDER BY 明确拒绝，未恢复 |
| Partial/Merge/FinalAggregate | `physical_aggregate.inc`；显式状态阶段、codec 签名 | pipeline 的显式阶段执行与状态篡改拒绝 | 阶段/分组/计算区域及完整状态签名已冻结；仅显式选项，不自动 partial，状态函数有限 |
| GroupingSetsAggregate | `closed_subquery`；输入子图与原生状态闭合域 | occurrence/端口/键身份反例；closed-inputs | 任意嵌套和无绑定证明形态；不引入 Expand |
| ClosedSubquery | `closed_input/closed_subquery`；完整域或独立 seed | scalar 多行、EXISTS/NULL、切片及独立求值 | mode/NULL 感知/多行错误/相关键/区域/独立 seed 已冻结；一般相关/LATERAL、递归域仍有限 |
| Distinct、OrderedDistinct | `extended`；Single 与 selection order | computed-key、first-batch；冻结键/选择顺序反例 | 易变计算键；不扩展为 Hash 去重 |
| UnionAll、SetOperation | `extended`；拼域 occurrence 或二输入 Single | Union 重复/非连续分区反例；集合 mode/ALL 冻结反例 | Union 异构源宽度/槽映射已分阶段接通；每个分支增加一次物化 |
| Sort、TopN、Limit | `relational`；Single/必要顺序及切片 | frozen-spec、order-demand；shared-read 顺序切片 | 动态/百分比/剪枝 slice；局部候选为延后优化 |
| Window | 多规格拆链、输入键物化；完整 partition/order/frame | frozen-spec、multi-window、expression-keys | 易变计算键及未登记类型/函数；全部帧组合未全验 |
| RangeBounds、RangeRoute | `physical_range.inc`；同袋 Bounds、广播、Range Exchange | pipeline 显式 Range 与空输入 | BoundsId、桶数、算法、order、bucket_output 及独立 Range 请求已核对；显式单键，不自动 Range |
| SharedBoundary、SharedRead | `physical_shared.inc`；一次 producer、独立 read 绑定 | shared identity 合同；非等值自连接顺序切片 SQL | SharedId/occurrence/生产完成要求与逐槽读写视图已冻结；未消费/递归/相关 CTE 仍拒绝 |

本轮已确认并修复的代码问题：SharedRead 原先复用 producer ValueId，非等值自连接后左右流值可能被排序映射混同；改为读取 occurrence 独立身份并保留逐槽数据来源。另对 Distinct、OrderedDistinct、SetOperation 保存冻结 Spec，拒绝同模板/Schema 下改变键、选择顺序、集合模式和 ALL。两者属于接线/合同错误，不是缺少新的 SQL 算法。

PartitionLocal 现已保存冻结步骤列表及 input_order，编码前核对步骤类型、次数、计算区域和输入顺序；合法输入重绑继续按端口、ValueId 和列比较合同核对，不新增多步融合。

Join、Complete/Partial/Merge/FinalAggregate、Values、Generator、SingleRegion 已沿同一快照机制补齐计算字段核对。Hash 算法/桶数、Exchange 与分区坐标仍由独立布局合同校验，不被冻结为原生计算语义。

新增 `physical-computation-contracts` 以原生 PG→master→双 Worker 路径核对 11 条实际查询，覆盖多 Join 残余条件、NULL/空输入、复合组键、FILTER/DISTINCT、VALUES 重复与空聚合、生成器空域/显式负步长及共享 CTE 行袋；另核对 2 项前端能力拒绝。聚合内 ORDER BY 和 generator 参数中的 unary-minus 表达式由 PG adapter 明确拒绝，不作为执行通过；显式负数字面值与一般负号表达式区分。共享行袋场景不证明所有易变函数的精确求值次数，一次 seed 仍沿既有行域合同验证。

ClosedSubquery、Range 和 Shared 参数保护已补齐；Union 按选定分支槽映射展开显式两阶段片段。本地合同包含 Closed 模式/NULL 感知/相关键篡改、Range Spec 与独立请求分歧、Shared 三视图/occurrence/列身份篡改及真实 Gather 重绑；Union 单保留分支/零输入拒绝、3/2 列描述级分支合同与 4/2 列真实 Worker 重排/重复来源行袋分别验证。`physical-boundary-contracts` 的 14 个 PG/双 Worker 场景通过（含 scalar 多行预期错误）。普通 SQL 可能已被 DuckDB 统一分支形状，不能代替上述人工 PP 槽映射的实际执行证明；Range 仍由显式 C++ 选项场景验证，不声称默认 PG SQL 已选择 Range。

后续继续核对来源与尚未覆盖的关系组合、空输入/NULL/重复/求值域，不把已知未支持的语法、类型和布局称为已恢复。明确拒绝的能力与缺验证分别维护，不以 SQL 数量或 28 类 visitor 数量推算完成百分比。

### 主干验收范围与门槛

主干完整度按选定合同闭环验收，不能按 28 类节点、SQL 接受数或 TPC-DS 通过比例计算。每个“通过”必须绑定制品和实际观察；预期能力拒绝、类型阻断、错误结果、执行超时及尚未验证分别登记。

| 门槛 | 所需证据 | 当前边界 |
|---|---|---|
| 代码到合同 | kind/Spec、必要属性满足、RDD 分区域、Stage 输入、原生编码均有正反例 | 28 类有选定实现，不等于其全部参数已支持 |
| SQL 到预期物理路径 | 原始 SQL、固定数据、EXPLAIN/计划与真实 Worker 执行；只被前端接受不算通过 | 空输入可能被裁剪为 Empty，不能据此证明预期 Join/Window 已实际运行 |
| 结果与异常 | 非空、空输入、NULL、重复、列槽/公共类型、行袋/顺序及预期错误，与固定 DuckDB 对照 | 错误结果不能因为属于暂缓的类型工作就记为通过 |
| 跨边界组合 | 集合→NULL-aware 子查询→分组、共享读取→有限/完整消费、排序隐藏键→切片、多规格窗口等 | 每类各有一条 SQL 不代表组合闭合；发现差异须回到通用合同修复 |
| 选定策略与未恢复能力 | 默认 PG 路径与显式 API 选择分别报告；范围外形态明确拒绝 | Partial/Merge/Final、Range 由 API 选项验证，普通 SQL 数量不能证明这些策略已选择 |

工程完成标准是：声明支持范围内各主干族都有非空结果、边界和关键组合的有效证据，没有未解释的正确性差异；范围外能力清楚拒绝。测试不构成任意 SQL 的穷尽证明。类型、优化器和 AQE 的实施顺序可以后置，但消费需求导致的额外求值/错误属于主干正确性。


### 求值需求与物化边界：集中审计

静态审计基线为 `31eed8ac`；该轮未运行反例。后续 `b92f68be` 的真实 PG/双 Worker 观测已复现一个跨物化需求差异，见下方运行证据。静态结论、已复现范围与未验证效果分别保留，不据单个反例推断全部表达式或精确求值次数。

**审计基线结论：分层职责可保留，但“每个算子无条件完整物化”缺少通用的求值安全合同。** 当前节点/输入/行袋/排序/计算规格校验，不能证明表达式在原有需求范围和次数内执行。这是区域切分与物化策略的机制缺口；不足以推出需要重写 LP→PP→RDD→Stage/Task→Worker 架构。普通纯且不会失败的计算完整物化通常只增加成本；完整排序/TopN 的候选键本来就可能要求全域，不能把所有额外读取称为语义错误。

#### 审计基线的控制流与保留能力

| 路径 | 实际控制流/现有保护 | 结论边界 |
|---|---|---|
| 普通 Project/Filter→Limit | `physical.cpp::build/local` 递归构造独立区域；`physical_stages.cpp::computation` 逐节点物化；`DAGScheduler::parents_ready` 等全部父 Stage Completed；`worker/fragment_execution.cpp` 的消费回调始终返回 true | Limit 可以在自己的原生片段内早停，但不能撤销已完成的父区域求值；普通链没有通用 CanThrow/效果分析与切分证明 |
| Worker Fetch/停止 | `executor/native_plan.cpp` Fetch 至 EOF，消费回调 false 会取消本任务 | 当前任务取消不是消费者“需求已满足”的成功完成合同；不能借取消机制发布任意截断的父输出 |
| ClosedSubquery | 保留 scalar FIRST/count/CASE/error guard；`closed_input` 在非 full demand 下保守拒绝 CanThrow/IsVolatile 子树切出；无外部叶有独立 seed | 保护闭合体内部切分，不证明外部已物化 Shared/普通 producer 保持相同需求 |
| Shared CTE | `physical_shared.inc` 先构造 producer，并固定 `complete_production=true`；occurrence/值身份、一次生产及完整文件读取已保护 | 没有按所有消费者需求决定完成模式、完成/退订或提前停止生产的合同；“生产一次”不等于“仅求值所需部分” |
| GroupingSets | 聚合输入建立 full demand，部分行保持边传播；Join/Limit 等停止传播 | 完整聚合输入不自动证明所有内部 CTE producer 都必须到 EOF；结构上的 producer 标记仍需独立需求证明 |
| CASE/聚合 FILTER/窗口参数 | 未被切开的表达式及原生区域继续由 DuckDB 执行；键物化另拒绝易变 Window/Distinct 计算键 | 不能据单个区域内正确，推断跨 Stage 的短路、窗口输出需求或外部生产者也正确 |
| Union 适配 | BranchProjection 只执行已选列槽映射，Concatenate 只组合规范化输出 | 映射和行袋已验；新增纯映射本身不合成 volatile 计算，但也没有补上跨 Stage 需求传递 |

现有 `ConsumptionDomain::Complete` 表示分布式输入域覆盖，`independent_evaluation` 表示无源闭合体只展开一个 seed，`SharedSpec.complete_production` 表示完整发布承诺。三者不能替代表达式求值需求，也不能把公开结果行数当成实际函数调用次数。

#### 通用缺口与优先级

| 缺口 | 需要表达/证明的内容 | 当前证据等级 |
|---|---|---|
| G1 消费需求模型 | 完整/有限/零/未知消费，需求列、条件分支与求值作用域；Filter 前的所需输入行数不能简单等于 Limit 的 n | 已新增 native_planning 内部输出需求分析；列级/条件分支需求仍未统一 |
| G2 表达式效果分类 | 纯确定且不会失败、可能失败、易变、具有副作用分别处理；CanThrow、IsVolatile、HasSideEffects 不互相替代 | 显式有限域已有 CanThrow/IsVolatile 检查；逐函数、列级及全部可达差异未全审 |
| G3 切分安全证明 | 对每个拟物化边界证明完整生产与原生需求等价；结果列/顺序/Spec 一致只覆盖其中一部分 | 显式 Limit/CTE 有限域已有构造前闭合与输出槽保护；其他切分形态仍待逐项验证 |
| G4 共享 producer 的完成政策 | 需求按所有活跃/可能活跃消费者合并；需要完整消费的读者不能被另一有限读者截断；完成模式受效果分类约束 | 已有按 cte_index 合并与必要原生域闭合；多读者晚错误的 oracle 不稳定/超时仍未完成验收 |
| G5 需求与错误的验证 | 保存最终 LP/PP/Stage 形状、固定 DuckDB 实际结果或异常、cspark 实际结果或异常；次数证明需可计数探针 | 现有 SQL 行数、共享值相等及预期拒绝不能证明精确求值次数 |

`pg_resident --case physical-chain-audit` 在 `b92f68be` 上记录四个独立观测（`runs/test-runner/20261030T234433Z-edcc16f5/report.json`；详细 SQL、原生 EXPLAIN、oracle 与产品结果位于 `runs/pg-resident-ppwerfdj/physical-chain-audit.json`）。EXCEPT ALL 非空输入、INTERSECT ALL 含 NULL 输入经过 NOT IN 与 GroupingSets 的结果一致。有限 Shared CTE 场景中，固定 DuckDB 返回一行 `1`，cspark 在 Worker 抛出后部 `'bad'`→BIGINT 转换错误；增加完整 SUM DOUBLE 消费者后，两端均按预期报错。序列规模与晚错误边界采用固定上游 `test_materialized_cte.test` 的 1000 万/500 万行参数，不调大超时、删掉晚错误或修改生产策略取通过。观测完成不代表产品全部通过；此报告的 `product_pass=false`。

上述反例证明有限需求未贯穿当前物化路径，涉及完整生产与上游表达式求值边界；不能仅凭这条 SQL 把唯一根因归给 SharedRead，也不证明精确调用次数或 volatile 行为。它不是类型转换能力缺失：同一已支持的转换在完整消费者存在时，两端一致报错。该反例促成下述有限/完整需求合并与安全切分合同；实现保留所有本地读者和内部原生控制点，没有把单个 LIMIT 简单下推后截断所有共享读者。

固定 DuckDB v2.0.0 `physical_streaming_limit.cpp::Execute` 到达需求后返回 FINISHED；`physical_projection.cpp::Execute` 只计算收到的 chunk，`physical_filter.cpp::ExecuteInternal` 对收到的 chunk 做选择。`plan_limit.cpp` 的实现选择说明不能从 SQL 文本假定所有 Limit 都走同一路径。实际读取 `limit_exceeds_child_cardinality.test`、`case_short_circuit.test`、`top_n_limit_zero.test`、`test_volatile_independence.test` 和 `volatile_aggregate.test`：表达式内 CASE 保护、Limit 零域与 volatile 独立性各有原生边界；精确次数的上游测试使用专用计数函数，行数不能代替计数证据。未运行上游测试。

本轮实际复核依赖只读归档 `v2.0.0-source.tar.gz` 内的 `plan_cte.cpp`、`physical_cte.cpp`、`pipeline_broadcast_exchange.cpp` 和 `test_materialized_cte.test`，未运行上游测试。共享侧更直接的依据是同一版本 `plan_cte.cpp` 按 CTE body 的 HasSideEffects 选择 RUN_TO_COMPLETION 或 STOP_WHEN_UNCONSUMED；`physical_cte.cpp` 记录提前停止，`pipeline_broadcast_exchange.cpp` 在后一模式且无活跃消费者时停止。`test_materialized_cte.test` 以千万行输入、后半部才触发 error 的 CTE 加 LIMIT 5，期望返回前五行且不触发晚错误。`PhysicalCTEConsumerSource::SourceFinished` 退订消费者，`ShouldUseBufferedConsumer` 根据 `CanStopSourceEarly` 区分有限读者，`CompletePush` 同时检查 direct 与 buffered 消费者才允许停止。这说明物化 CTE 在固定内核中可以按需求停止，不应把“物化”直接解释为无条件算到 EOF。该测试使用的 range/error 不是本项目 PG 准入证明，不能直接宣称是 cspark 运行复现；`lazy_cte_bind.test` 的未使用 CTE 惰性绑定也不等于执行时惰性。

#### 现有证据与需要补的诊断

`physical-row-domains` 验证零列行袋、typed empty、独立 seed 及 scalar 多行错误；`physical-order-demand` 验证顺序/隐藏键和若干切片后计算；闭合输入场景包含可失败表达式与切片。它们没有完整覆盖普通切片前 Project、共享 producer 有限消费及跨区域条件需求。resident 的普通 orders 夹具只有 1000 行；2050 行零列逻辑夹具证明跨 chunk 行数，不证明跨 chunk 晚错误抑制。`cte-inline` 中 random/nextval 的 0A000 与 sequence 未变化是准入拒绝断言，不是已执行 volatile 的次数证明；本轮未重新运行这些测试。

下一轮诊断候选：

1. 普通 `CAST(CASE WHEN i=late THEN 'bad' ELSE '1' END AS bigint)` 在 Limit 前/后及 Filter 前/后的对应形状。
2. 保持同一原生表达式的 CASE 与布尔条件保护，和跨 Stage 生产者的条件消费分别检查；不按 AND 的文本顺序承诺短路。
3. MATERIALIZED CTE 分别被有限读者、完整读者、多个不同需求读者及 EXISTS/scalar 消费，检查晚错误与完整生产政策。
4. Limit 0 与被消除的分支检查最终优化形状；普通 Sort/TopN/Window 检查需求针对键、payload 还是输出，避免把完整行域等同于所有子表达式必须求值。

输入必须跨 chunk，失败点置于足够晚的位置并考虑内核并行/预取；先观察固定 DuckDB 的实际行为，不预设 LIMIT 1 必然只计算一行。无序 Limit 的具体选行不是唯一判据，可用恒定安全输出及异常差异区分。若准入拒绝或优化器已删去目标节点，应单列而非算作按需执行通过。未来新增诊断须经统一 runner，禁止为测试放开随机/序列或引入生产副作用函数。

#### 有限需求与共享消费者的实现合同

`native_planning/evaluation_demand.hpp` 在最终 LP 构造之后、PP 构造之前分析输出消费需求：None 仅为合并初值，Prefix 保存直接前缀上界，Unknown 不等于 Complete，Complete 表示该节点输出完整消费；同时保存有限消费来源及读者是否可能未启动。所有 CTE 引用按 cte_index 合并：多个直接前缀取较大值，Unknown 与前缀合并仍为 Unknown，确证完整读者保留 Complete。先分析 continuation（含嵌套 producer），再分析其 producer；不能按第一个读者截断共享输入。前缀只用于证明，不下推成生产行数限制。

Project 传递输出需求；Filter 的有限输出不证明有限输入行数；Union 的部分消费不证明各分支必达；Join 等未证明的关系边标记 Unknown。完整消费的 Aggregate/Order/TopN/Window/Distinct 可要求完整输入；已确定启动的 Aggregate/Order/TopN 即使只需有限输出仍要求完整候选输入，但可能未启动的 Union/Join 分支不能据阻塞算子升级为 Complete。无有限来源的普通 Join Unknown 不自动触发本次 CTE 闭合。任何内层 Limit 都重新建立前缀需求，故完整 CTE 输出不意味着其内部每个表达式完整求值。以上是输出行域分析，不替代参数、列级或条件表达式的需求证明。区域的公开输出还必须显式投影固定槽顺序，避免内部 Cross Join 重排改变结果列位置。

针对显式 Limit 或物化 CTE 控制范围内、非完整需求下的 CanThrow/IsVolatile 计算，构造前选择最近的控制祖先为必要求值域；CTE producer 的控制祖先包含 owner、producer 和全部本地读者。复用已有原生叶替换机制，只提取固定 Source/外部 Shared 叶，不把域内危险 Project 提前物化；内部原始 Limit、Filter、共享读者仍由固定 DuckDB 执行。采用 `SingleRegion(ClosedEvaluation, evaluation_demand)`，不是构造失败后兜底，也不按 SQL 名称选路。不增加网络流式共享、Task 提前成功、取消转成功、恢复状态或自有优化规则；Stage 正常完成后发布这个有限结果域的完整输出。

准入要求为已支持的常量/UNSET Limit 或 CTE 根、公共中间类型、非副作用、无内部排序需求且作用域闭合；百分比、动态与 scan-pruned offset 不借此区域放开。未知/相关/递归节点、未闭合依赖、排序或私有类型缺少证明时明确拒绝。已有 GroupingSets/private-state/subquery 专用区域保持原合同。`SharedSpec.complete_production` 仍是跨 Stage 完整发布承诺，不能直接改为 false 代表流式早停。ClosedEvaluation family、理由、完整外部输入、单次独立 seed 及冻结计算规格分别校验；任意 family 不可作为单机后备。

适用范围仅为上述显式消费控制边界；没有 Limit/CTE 控制祖先的 Unknown（例如普通 Join 两侧的条件可达性）、列级和窗口参数需求、精确 volatile 次数、固定 Source 的存储/解码晚错误仍未统一解决。不得据新增合同宣称全部求值边界已完整。

跨 Stage streaming、消费者退订及共享广播 exchange 是更大的调度/发布生命周期改造，不能作为本轮静默修复。保留必要原生求值区域也不承诺解决存储 I/O、取消/重试或任意副作用语义；本轮未集中审计这些路径。自有优化器、成本规则与 AQE 均不在建议实施范围内。

#### 通用缺口与代码顺序

| 优先级 | 通用代码任务 | 源码依据与完成边界 |
|---|---|---|
| P0 | 统一公共结果合同与内部计算证明 | 已完成公共 ResultContract 与内部证明分离；仅在结果边界允许 nullable false→true，内部精确校验及 gateway descriptor equality 保留。未登记的非空证明仍拒绝，不按 COUNT 特判放宽普通边界 |
| P1 | 闭合 producer→输入槽→原生 binding→结果槽映射 | 显式输入/结果子集与重排基础已实现：完整文件 Schema、消费者投影和公共结果分离，按 binding/ValueId 重绑。重复公共标签及受限闭合/Range/Union 变体仍未开放，不能误归因于 Join 内部身份 |
| P1 | 统一后续列需求和顺序消费 | 排序相关需求已统一：行保持链保留完整键，`input_order` 明确消费要求，关系域/CTE producer 恢复原输入签名并停止继承顺序，公共输出最后裁列。消费者仍重建排序；Hash 属性传播省 Exchange 属另一项优化 |
| P1 | 全族核对 typed Spec 与冻结 Region 语义 | 状态阶段/签名、GroupingSets 已有逐项核对，TopN 的编码合同也会在 Stage 与所选合同精确比对；Sort/Limit/Window 已保存只读 typed Spec 快照，并在编码前按输入端口、ValueId、类型及比较证明归一核对。合法 producer/槽位重绑可通过；排序键/方向/NULL/范围、切片值/角色/必要顺序及窗口分组/排序/函数/帧/排除变化均拒绝。Distinct/OrderedDistinct/SetOperation 也保存只读 Spec 并核对键、选择顺序、mode/ALL；PartitionLocal 冻结核对步骤和输入顺序；其他族仍按各自现有检查，不能外推为全部 Spec 字段已统一冻结 |
| P2 | 统一必要的表达式键物化 | 普通 Aggregate/Sort/TopN/Distinct/Window 的剩余计算键已统一在直接输入物化，并恢复原输出绑定/宽度；`value_ref` 继续只接 depth=0 的直接列，越界/缺绑定仍拒绝。构造不跨 Filter/Limit、不恢复原生优化删除的键、不做表达式 CSE；Window/Distinct 易变计算键及未登记类型/codec 仍拒绝。GroupingSets/闭合区域专用路径不据此获得通用输入能力 |
| P2 | 对齐 PP 输入要求与 Stage 读取适配 | 普通计算节点已统一消费经校验的 RDD reads；不再按 Join/Range 角色重选逻辑分区，Broadcast probe 不再限 Narrow。build/元数据仍读完整 replicated partition 0，probe 保留原域，Stage 保留所选 Exchange 读取种类；执行校验保留精确覆盖及桶唯一消费。专用 Union occurrence 和 Range 布局适配继续独立校验，不据此声称所有布局组合已开放 |
| P2 | 统一零列行域、typed empty、一次 seed | 普通已准入零列 Projection/VALUES/Empty/集合及行保持组合已用内部 RowWitness 保留行袋，并在零列外连接后归一载体，禁止作为公开值。typed empty 保持零行；无外部输入的 ClosedSubquery 显式独立求值且只展开分区 0。公开零列协议、一般零列 CTE/未登记来源仍未开放，不放宽普通 Schema 校验 |
| P2 | GroupingSets/闭合区域消费已有物理子图 | 已用明确输入边界替代单直接来源特例；按 ColumnBinding→输入端口/槽/ValueId 重绑，保留 set occurrence、合成 NULL、基数守卫及不可跨任务内部状态。只切分自包含且求值域安全的已准入子图；不引入 Expand 或自动 partial 优化 |

P0 的可空性/名称对齐、P1 的显式列子集/重排基础及排序所需字段沿行保持链的传递已完成；重复公共标签、易变 Window/Distinct 计算键、未登记键类型/codec、最小列裁剪优化及受限布局的更广映射仍未开放。HUGEINT/UHUGEINT 的无损表示、复杂/递归类型不是这种局部接线；继续单列类型合同，不提前转 Decimal38 或借 DOUBLE 绕过。

**不列为正确性欠账：** 完整 Single 的 Join/去重/集合/窗口实现，Join 用一个必要等式分桶但保留全谓词、聚合按完整有序组键分桶，均可满足当前语义。自动 partial、Hash Distinct/Window、局部 TopN、自动 Range、大小驱动源分区、成本选择和 AQE 是可选策略/实现，保持延后；初始自动广播、已有单键 Hash 利用及已有 Exchange 复用已按独立开关接入，具体范围以[优化器合同](../reference/optimizer-framework.md)为准；不为“凑齐算子”强加这些算法。固定来源 provider、可变端口上限 128、未登记 LP/函数形态等限制应明示，不能外推全 SQL 支持。

**优化器钩子已具备：** `PhysicalOptimizerOptions` 与 `optimize_physical_plan` 独立声明，实现原样返回；生产入口固定为 optimize→prepare→RDD→Stage，强制合同准备不受可选规则开关控制。`NativeOptimizerOptions` 控制 DuckDB 原生关系优化，和自有 PP 优化器不同。本次无需新增规则、成本模型、注册框架或 AQE 钩子实现。

审计实际另读固定 DuckDB v2.0.0 的 logical_get/empty/comparison_join、CTE bindings 与 materialized CTE 列裁剪，以及 count.cpp 和 `test/sql/aggregate/aggregates/test_count.test`，用于确认字段/COUNT 的原生语义；未运行上游测试，未重新核查全部 Spark 分布实现。后续机制实现仍须按对应任务核查固定上游源码与测试。

上述审计是静态结论；后续按通用合同实施并验证，不按 SQL 新增实现分支。

中间制品 `physical-evaluation-demand` 的扩展观测（`runs/pg-resident-3zuq9nv2/physical-evaluation-demand.json`）有 10 项 matched、2 项 oracle_blocked，整个 runner 入口失败，不能报告全部通过。两有限读者的相同 SQL，在 `ppp4o3r8` 的 oracle 返回四行，在 `3zuq9nv2` 的 oracle 抛晚转换错误，而产品返回四行；完整读者在前的 oracle 超时。保留为基线不稳定/错误行为分歧与基线超时，未归因为产品缺陷或上游 bug，不能选一次成功覆盖差异。项目 generator 为带 seed 的 builtin in-out，独立 SQL oracle 是 standalone source；源码表明管线模式与预取可不同，但未采集这几次 oracle 实际管线/调度，不能推断唯一原因。原始错误探针不删改、不缩规模、不调整超时。

最终工作树制品的编译及合同正反例通过（`runs/test-runner/20261031T002721Z-17707aae/report.json`）。`physical-chain-audit` 四项均 matched（`runs/pg-resident-fgfgjfb7/physical-chain-audit.json`），包含原单有限 CTE 反例已返回一行、完整消费者仍触发晚错误。`physical-shared-prefix-rows` 两项 matched（`runs/pg-resident-gr69tvzw/physical-shared-prefix-rows.json`）：确定性双读者排序/Offset 行袋，以及不同聚合结果的 Cross Join 公开列槽；后者与 Q28 修复共同保护区域内重排后的输出顺序。这些证据不能替代上述不稳定的多读者晚错误边界。

同一最终制品另行完成全部 99 条 TPC-DS 观测（`runs/test-runner/20261031T003019Z-d40d00be/report.json`；`runs/tpcds-local-26rmhb1w/observation/report.json`）：80 条一致（74 ordered、6 bag），Q14/Q28 一致；原 Q43/Q59 结果差异、16 条宽整数拒绝、Q64 原 20 秒超时保留。二进制 SHA256 为 `5dc1ed76d4c649d76acce4414cd3cff88f53f34fe89cb3186e88350610c2cf23`，不是把中间 99 条与修复后聚焦结果拼成全量声明。无控制祖先的 Join Unknown、逐列/窗口参数需求及存储晚错误仍是后续审计范围。

### 零列、空输入与一次求值的行域

零列是列宽属性，不是行数证明。原生桥接在 PP 构造前保留已准入零列 Projection、ExpressionGet、EmptyResult、集合及行保持组合的真实行袋：每个原行对应一个内部常量载体，空输入仍为零行。零列外连接可能把载体 NULL 扩展，故在下游集合/去重比较前重新投影为相同的零元组载体，避免载体值影响行袋。`RowWitness` 不是业务值或行 ID；PP 公开 ResultContract 禁止直接输出它，DummyScan 原有无业务含义槽同样标记此角色。来源仍按固定文件/范围读取，不用空文件或 DummyScan 替代真实来源；无业务列需求时保留 DuckDB 已选行载体，COUNT(*) 不改成 COUNT(载体)。

EmptyResult 保留类型且不产行，空输入全局聚合仍执行原生聚合，不能上拉成空结果。DummyScan 是它所在原生查询作用域的一行 seed。ClosedSubquery 若无外部叶，必须显式声明 `independent_evaluation` 且不得再带外部输入；RDD 只展开逻辑分区 `{0}`，encoder 与冻结区域核对 seed 合同。这个标记只限定闭合体求值一次，不承诺闭合体只返回一行；原始 scalar 多行错误、NULL/EXISTS、内部 DummyScan/VALUES 作用域均保留，不改写成任意 SingleRegion 或通用兜底。

边界：非空的现有文件/片段 Schema 合同保持；公开零列结果仍明确拒绝。一般零列 CTE 元数据、未登记零列 ChunkGet/来源及未准入形态尚未通用化，不据此声称所有零列 LP 都能转换。固定 DuckDB 优化器已为裁成空的普通全局聚合保留 COUNT(*)；本桥接不合成新的聚合优化规则。纯内置无来源 SQL 可能按既有前端策略在 PG 本地执行，不能把它当作分布式 seed 运行证明；VALUES/owned Query 的新链验证另行观察。

本地合同验证：零列 VALUES/投影保留 0、1、3、2050 行，typed empty 保持零行，零列 Union/Intersect/Except ALL 与 Full Join 保留重复及未匹配两侧；seed 构造、冻结快照、单分区与公开载体拒绝均有正反例。`native_physical_contract`、`native_physical_pipeline` 通过。实际 PG/双 Worker `physical-row-domains` 14 个场景通过（含预期 scalar 多行错误）；受影响的首批算子 23 个场景通过。纯零列逻辑树的载体验证是 Native LogicalPlan 合同夹具，不将其宣称为完整 PG 零列协议已通；未运行全库或上游测试。

### 必要的表达式键物化

固定 DuckDB 关系优化及多规格窗口拆分完成后，原生桥接统一检查 Aggregate groups、Order/TopN orders、Distinct targets/selection order，以及 Window partition/order。已有直接列引用保留；其余所需表达式在紧邻该消费者的输入 Projection 中成为 owned 列，消费者改用直接绑定。此步骤属于必要的物理构造，不由自有优化器开关控制，不穿越 Filter/Limit 或关系域，不恢复已被 DuckDB 删除的表达式，也不做通用表达式去重。

投影保留原输入并追加内部键，消费者之后以 Projection 恢复原输出绑定、列序和宽度；父节点用 BindingReplacementGraph/ColumnBindingRewrite 更新，公共 ResultContract 不暴露新增列。Window 同规格函数按表达式对应同一组已计算键，保留分区列表的排列和重复 occurrence，不要求列表长度相同；易变 Window/Distinct 计算键明确拒绝，因为原生排序、partition hash 和 RANGE collection 的求值次数不能由单次共享推断。RANGE 端点中的相同 ORDER 操作数同步替换为键列，原始边界运算、offset、方向和类型校验保留；不将帧端点整体提前求值。

本构造仅处理现有普通消费者和原生 codec 已准入表达式。相关引用、未登记函数/中间类型，以及 GroupingSets/闭合区域专用来源和状态路径的限制继续保留；不代表任意表达式或复杂类型均已支持。

本地验证覆盖四类计算键消费者的完整编码及缺失绑定/越界键反例、公开输出宽度、计算 RANGE 边界和等价重复分区列表。真实 PG/双 Worker `physical-expression-keys` 的 11 个场景通过；受影响的 `physical-operators-first-batch` 23 个及 `physical-order-demand` 15 个场景通过（包含已有预期错误）。未运行上游测试、全库回归或易变键的实际执行验收。

### PP 输入合同与 Stage 读取方式

PP 定义消费域和分布要求，prepare 满足必要布局，RDD 派生并校验精确分区域。普通计算节点的 Stage 逐端口调用 `PartitionedPhysicalPlan::reads`，按其已声明的父逻辑分区取已选生产坐标；不再自行按 Broadcast Join 或 Range Route 的角色推断 partition 0/同号分区。`replicated_input` 仍要求唯一完整 Broadcast 域，普通同域读取保留生产输出的 Narrow/Shuffle/Gather 种类和 Exchange 身份。UnionAll 的 occurrence 拼域和 Range writer 布局仍有专用展开，不把它们当成普通同域计算。

Broadcast probe 的 PP 要求保持 Any，RDD 输出域精确沿用 probe；Stage 不额外限制为 Narrow。执行合同接受原有 Narrow、Shuffle 和 Gather 读取；若 probe 本身来自逻辑单分区 Broadcast，只允许一个完整消费者，不能把 probe 当 build 重复到多个任务。原有完整块覆盖、重复块拒绝、Exchange 身份/种类和 Shuffle 桶唯一归属校验继续生效；不更改 Worker 协议、布局选择、AQE 或恢复状态。

已知独立限制：显式 BroadcastRight 仍固定选择优化后逻辑 Join 的右侧。DuckDB 关系优化可能将 Left Join 调成 Right Join，导致固定 build 侧不能保留未匹配行而被拒绝；本轮保留这项安全拒绝，不修改原生优化配置或自动选择 build 侧。它与 probe 读取方式无关，归入后续显式策略与 Join 方向接线。

合同验证覆盖直接接在 Broadcast probe 前的 Hash/Gather/Broadcast Exchange：RDD 域不变、build 固定完整域、Stage 读取方式保持所选合同，缺块/重复块/错误 Exchange 读取种类均拒绝；三种输入均经双 Worker 执行与 DuckDB 对照。`native_physical_contract`、`native_physical_pipeline` 通过；`physical-input-reads` 的 7 个真实 SQL 正例及上述 2 个已知拒绝边界通过，`physical-operators-first-batch` 的 23 个既有场景（含预期错误）通过。

追加的旧 `typed_execution` 测试未通过：停在旧 Dataset/RDD 自动 Exchange 复用断言，未完成整项验证；其所检验的自动复用路径未在本轮修改，不为通过该断言恢复优化。未运行全库或上游测试，未外推任意 SQL/布局组合或恢复行为。

### 物理规格与原生片段的一致性

Sort、Limit、Window 在原生区域构造时保存 owned、只读的具体节点快照；Stage 请求另携带所选节点快照。encoder 在生成可执行片段前比较两者，输入键经各自 SlotBinding 归一到端口及 ValueId/类型/nullable/role/comparison，不比较可合法改变的 producer 身份与源列序。Sort 比较完整有序键序列、方向、NULL 与作用范围；Limit 比较可选数量、offset、角色与 required_order；Window 比较分组/排序、函数 RegionRef、帧模式、两端种类和 offset RegionRef、排除方式。函数和 offset 表达式归不可变原生区域所有，不额外复制 AST 或把表达式降成数值摘要。合成 Sort 没有原始 Region，故核对所选快照与实际构造参数；Range 的最终 Sort 采用同一冻结路径。

PartitionLocal 同样保存只读快照，并核对完整 LocalStep 列表及 input_order。改 Filter/Project 类型、增减步骤、换计算区域或改变必要输入顺序均不能继续编码旧模板；缺失 selected snapshot 明确拒绝。单步冻结合同继续保留；编码后的执行区域可由[窄链组合](#窄依赖与-mapreduce-执行区域)进一步组合。

Join 快照核对类型、完整谓词 RegionRef、有序左右键及 NULL 等值模式，Broadcast 另核对 build/probe 角色；普通及显式状态聚合核对完整有序分组列表、计算区域和完整有序状态签名。阶段由具体类固定。Values 核对 expression/seed/template_rows，Generator 核对 function/parameters/seed/result_type/inclusive_end/ordinality，SingleRegion 核对原因、计算区域和闭合描述。现有 Generator 仅准入固定 BIGINT generate_series，因此 inclusive_end=true；不据此开放 range 或一般表函数。

编码先保留已有阶段/状态签名诊断，再核对冻结计算；缺少 selected snapshot 不能绕过。seed 模式切换引起的输入数变化仍在结构校验拒绝，不能将此当作快照覆盖证据。计算核对允许合法 producer/槽位重绑；桶数/Hash、物理 Exchange 和 Task 布局继续由原有合同验证。

ClosedSubquery 冻结 mode/computation/correlation/null_aware/reject_multiple_rows/independent_evaluation，保留原生 MARK 三值、SINGLE/Scalar 基数错误和完整域。Range Bounds/Route 冻结 BoundsId、桶数、算法、完整排序合同及 bucket_output；这些字段参与固定 Range 模板，不能当成任意可变布局。独立 request.range 的角色、端口、键、桶数和桶列另与所选 Spec 核对。

Shared 没有原生计算 Region，故采用 session 的 NodeId→owned 节点快照表。冻结共享生产/读取身份、完整生产要求、occurrence、输入/输出端口、DatasetId、列身份及槽映射；encoder 核对 selected_node、node 描述和 FragmentInput 三份视图。prepare 可更换 schema 保持的 producer，不允许通过更换列身份或片段输入 Schema 偷换 SharedRead 的逐槽含义，也不伪造 Region。当前 Shared 输入仍要求完整列宽，未由此开放任意共享读取子集。

该快照仅存在于编译期，不新增 Worker 协议或执行策略。已有 TopN 精确 codec 合同、聚合状态阶段/签名与 GroupingSets 校验保留。差异在编译期明确拒绝，不返回部分执行计划，不新增重试/恢复、优化规则或 AQE。

合同测试 `native_physical_pipeline` 已覆盖合法 prepare producer 重绑、缺失快照、PartitionLocal 步骤替换/重复/计算区域及必要顺序方向/NULL/删除反例、Sort 键/方向/NULL/范围、Limit 数量/offset/角色/required_order、Window 分组/排序/帧/排除的编码反例；非法函数/offset RegionRef 在 typed 构造时拒绝。`native_physical_contract` 同时通过。SQL 验证复用 `physical-order-demand` 的 15 个 PG/双 Worker 场景和 `physical-multi-window` 的 10 个场景，均通过，覆盖隐藏键、嵌套切片、后续关系域以及不同窗口分组/排序/offset/帧模式/exclusion、交错输出和空输入。上述证据限本地固定依赖与所选形状，不代表任意 SQL 或全族规格审计已完成。

### 公共结果边界：可空性与名称对齐

`ResultContract.columns` 是公开描述视图，生产节点的 ValueId、type、comparison、role 和内部 nullable 证明保持不变。公开结果仅可将内部 nullable=false 放宽为 true；反向收窄仍须已有非空证明，不放松普通输入或中间输出的精确匹配。Stage 为选定结果的计算节点及 Union 根统一应用公共名称与 nullable，并设置仅存在于内部 lowering 的 `FragmentRequest.public_result` 标记；encoder 只在这个标记下接受该安全拓宽，类型和字段 ID 仍严格匹配。Gateway 的完整 descriptor equality 保留，没有通过忽略 nullable 绕过错误。公共结果现可按显式 SlotBinding 选列/重排，重复公共标签尚未开放。

来源证据为固定 PostgreSQL 17.4 `execTuples.c::ExecTypeFromTLInternal` 与 `tupdesc.c::TupleDescInitEntry`（表达式结果描述保守初始化 attnotnull=false）、`printtup.c` 的 RowDescription，以及固定 DuckDB v2.0.0 `count.cpp` 的 COUNT/COUNT_STAR BIGINT 非空结果和 `test/sql/aggregate/aggregates/test_count.test`。PG 还核对了 `src/test/regress/sql/aggregates.sql` 的 COUNT/分组场景。保留差异是 cspark 显式区分公开视图与分布式内部证明，不改变两引擎的计算或引入新类型；未运行上游测试。

闭合原生区域中的 COUNT/COUNT_STAR 也保留其非空证明：按原生列绑定穿过直接投影和 Filter/Limit/Order/TopN，不凭公共 Schema 收窄，也不跨越可能补 NULL 的 Join 或任意计算表达式。此适配另核对固定 DuckDB v2.0.0 的 `propagate_projection.cpp`、`propagate_columnref.cpp` 与 `test_count_star.test`；只传递已知 COUNT 语义，不复制统计优化器或改变聚合执行。`native_physical_pipeline` 增补普通、空及全 NULL 输入上的全局/分组 COUNT、COUNT_STAR 与宽 SUM 混合结果，以及伪造 SUM 非空声明的拒绝断言。

真实 `pg_resident --case physical-result-contract` 的 7 场景（COUNT(*)、nullable 参数 COUNT、空 COUNT、分组、Join 后计数、Union 计数、常量输出）已通过，与 DuckDB oracle 比较结果、类型和公共名称。报告为 `runs/test-runner/20261030T111025Z-bbb743c1/report.json`，逐场景记录 `runs/pg-resident-ki_0sffz/physical-result-contract.json`。合同测试覆盖内部证明保留、终端标记、普通边界不放宽、禁止无证明收窄和类型/字段身份变更；原生编码另有标记缺失及类型/字段/收窄篡改负例。不扩展 HUGEINT、NOT NULL 表达式证明或重复公共标签支持。

### 显式列槽映射的实现边界

`FragmentInput` 分开保存完整生产者 `source_columns/schema` 与消费者 `columns/bindings`。读取 Parquet 时仍按完整文件 Schema 精确校验，再用 SlotBinding 的 source→target 选择和排列列；不会把消费者子集当成实际文件。原生区域按冻结 ValueId/原输入槽重绑，并恢复透传算子的冻结输出槽序，避免 TopN/Limit/Window 等跟随新输入列序改变字段含义；局部 Projection 可以省略未引用的输入，仍被计算引用或隐式输出选择需要的字段不得删除；闭合区域仍要求其冻结代理所需列齐全。排序在完整来源上以限定列引用构造，避免重排后的目标别名误绑定源排序键。Hash/TopN 资格键继续使用生产者位置，不误用消费者 target ordinal。

公共 `result_bindings` 在原有计算（包括 Sort/TopN）之后由显式原生投影实现列子集/重排，然后应用 P0 的公开名称与安全 nullable 视图。内部计算和完整谓词不被省略。普通 Exchange 会按已选输入映射和输出值序编码；写桶键按输出 ValueId 重新定位，不复用生产者 ordinal。Union 的 BranchProjection 阶段按每个分支的完整源 Schema/SlotBinding 投影到 Union 声明 Schema，Concatenate 阶段只读取规范化后的中间输出并保留单个终端结果 Stage；两阶段在编译期 FragmentRequest/trace 显式标记。分支输入不伪装成已投影文件，不拓宽原来源 Schema；安全 nullable 拓宽只发生在 adapter 输出。不同列宽、重排和列子集不再要求共用一个源形状，同 producer 的重复 occurrence 保留独立 adapter 与 read_group。这是分支映射的语义合同；当前[Union 窄链组合](#窄依赖与-mapreduce-执行区域)可在独占且可证明的路径消除分支复制物化，不能证明的分支保留原实现。Range 的直接布局复用不能通过改 metadata 伪装列投影/重排，其输入证明仍受既有恒等限制；没有放松 Range/TopN 的资格核对。重复公共标签和自动最小列裁剪仍属后续合同；排序相关中间字段存活见下节。

依据固定 DuckDB v2.0.0 `ColumnBindingRewrite::ApplyToChild`、严格 projection-map 重绑与 `Planner::VerifyPlan`：只重写当前父子边界；不全局改写新后代。阅读 `projection_pullup_projection_map.test`、`common_subplan_projection_map.test`，并核对本项目 `source_key`/TopN/Range 的来源位置证明。未运行上游测试，不宣称迁移了上游列裁剪优化。

`native_physical_contract` 覆盖完整三列来源→两列消费者重排、公共结果子集/重排、字段/类型/映射越界负例；`native_physical_pipeline` 另以两个 Worker 实际执行五类映射（公共重排、公共子集、计算区域输入重排、完整文件→Gather 选列→Union 重复消费、TopN 输入重排后隐藏排序键），与 DuckDB oracle 行袋一致，并拒绝删掉仍被引用的值。合同报告为 `runs/test-runner/20261030T112545Z-5094dc70/report.json`，五类实际映射及原有 C++ 主干报告为 `runs/test-runner/20261030T113019Z-fc77e2bf/report.json`。已有 23 个真实 PG 首批算子场景通过（`runs/test-runner/20261030T112439Z-8a40e0e8/report.json`）；9 个真实 PG 隐藏键场景和 7 个公共结果场景也通过（报告分别为 `runs/test-runner/20261030T113100Z-590d195f/report.json`、`runs/test-runner/20261030T113352Z-47d90757/report.json`）。不从这些结果外推所有闭合/Range/Union 变体。

### 内部字段需求与顺序传递

构造阶段在多窗口拆分之后保存根公开 bindings，再按已有 LP 的字段需求和完整 SQL 顺序处理树；这属于必须满足的结构构造，不是自有优化规则。Project 只为尚未输出的排序键追加已计算值的直接引用；Filter/Order 按 binding 保持原 projection-map 选择，再追加仍需的键。既有公开槽序保持为前缀，原字段 ValueId/role 不因“隐藏”而改变，不复制原排序表达式或改变其求值次数。Limit 消费完整顺序，不能在中间裁键后只按可见前缀排序。

Join、Aggregate、Window、Set、Distinct 等关系域停止继承输入顺序；新增边界投影按原输入 binding 序恢复列，保留内部 Sort/Limit 已确定的行集合，不把内部列变成去重/集合比较字段。物化 CTE producer 同样在边界恢复其原公开签名，SharedRead 不继承生产文件顺序；CTE continuation 可以保留自己的输出顺序。边界投影明确停止顺序需求，不能随后又把刚裁掉的键补回。父子引用和 projection map 通过固定 DuckDB 的 ColumnBindingRewrite 重绑，不能按变化前的 ordinal 猜测。

`LocalRegionSpec.input_order` 适用于单个 Project 或 Filter：要求完整 Single 与全序列键，输出保留全部键和值证明，derive 显式输出顺序。没有该要求的普通 Local 不宣称有序；已有单键 Hash 可在独立开关控制下沿 Filter/直接列 Project 和 Inner Join 传播以省略已满足要求的 Exchange，见[分区利用合同](../reference/optimizer-framework.md#已有单键-hash-分区利用)。每个物化消费者仍通过 FragmentInput.ordering 重建所需排序，不把 Single 或 Parquet 行序当作自动证明。根 ResultContract 的完整顺序可以引用内部列，公开列通过保存的根 bindings 映射到扩展输出，编码最后才移除内部列；替代了原先只允许终端 Project 的 opaque 顺序特例。

固定源码证据：DuckDB v2.0.0 的 column_lifetime_analyzer.cpp、plan_select_node.cpp、logical_filter.cpp、logical_order.cpp、column_binding_replacer.cpp，以及 test_order_by.test、projection_pullup_projection_map.test；另核对 PhysicalProjection/PhysicalFilter 的逐批投影和选择行为。Spark v4.0.1 官方 [ProjectExec/FilterExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala)、[AliasAwareQueryOutputOrdering](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/AliasAwareOutputExpression.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 及 PlannerSuite 的顺序前缀/缺排序测试。采用其显式需求、别名重绑及必要 Sort 约束；cspark 额外保留完整隐藏键直到正确消费边界，而不是把可见前缀冒充完整语义顺序。不引入 Spark JVM、优化规则或文件行序假设，未运行上游测试。

`physical-order-demand` 的 15 个真实 PG/双 Worker 场景覆盖派生表隐藏排序、嵌套 Limit/Offset、Project/Filter、Join/Aggregate/Window/Distinct/Union 停止边界、CTE 连接/重复消费、切片后的可失败投影、空域和 Limit 0；结果/顺序、类型与字段名匹配 DuckDB oracle。报告 `runs/test-runner/20261030T115046Z-631126f2/report.json`，逐场景 `runs/pg-resident-cn5ww1bu/physical-order-demand.json`。测试最初的整数→文本转换因前端未登记而拒绝，已改用既有文本→整数转换，没有新增方言能力。合同测试另覆盖有序 Project→Filter→Limit、根公开子集、缺键/错误域/缺少排序证明，以及普通 Local 不推断排序。

本轮统一的是排序相关的内部字段存活及行保持链顺序消费，不实现任意表达式键物化、最小列裁剪优化、动态切片、一般相关 Apply 或更广闭合/GroupingSets/Range 形态；这些仍由各自准入合同检查。

### 架构阶段收尾与后续事项

| 工作包 | 完成边界 |
|---|---|
| W01 | 28 类节点、typed Spec、身份/列槽模型、visitor 和结构校验 |
| W02 | 原生 session、Region 模板、字段/代理绑定及受控编码生命周期 |
| W03 | 确定性节点构造和必要的 Exchange/Sort 合同满足；优化器为空接口 |
| W04 | 固定来源、分区域、窄/宽/联合/复制读取与覆盖校验 |
| W05 | 所选物理节点的 Stage/Task 展开、原生片段编码和端口映射 |
| W06 | PG/CLI NativeQuery 生产入口接入统一物理链 |
| W07 | 旧直接 Stage 分派及查询后备退出；独立消费者不作为后备 |

以上完成指架构和选定实现接通，并有开头所列代表性证据；不包含所有参数/类型组合、完整旧测试迁移或生产验证。后续缺口按下表单独推进，不重新算作 W01/W02 未完成，也不授权合并 main。

| 后续事项 | 范围和完成证据 | 状态 |
|---|---|---|
| 类型与输出合同 | HUGEINT 中间结果、重复列名/列槽映射和未证明的 NOT NULL；保留值域/溢出语义，补对应合同与 PG 场景 | 未启动 |
| 算子组合 | Join→聚合→HAVING→排序→Limit、三表 Join、嵌套聚合、聚合 CTE 多消费者、EXISTS 后聚合、Union 后聚合、窗口后过滤、GroupingSets/HAVING/切片、空 Join 全局聚合 | 首批 9 场景通过；其余组合未验证 |
| 运行边界 | PG 取消、事务内超时、Worker 算术溢出/标量基数错误与连接复用 | 首批 4 场景通过；资源限制、输出失效、物理多机/恢复及 HDFS 取消未验证 |
| 可选优化 | 成本搜索、新 AQE 策略 | 保持延后；窄链组合的有限实现和验证见下节 |

首批组合验证采用现有 DOUBLE 聚合路径，真实 PG → 常驻 master → 两个注册 Worker，与固定 DuckDB 比较行袋/顺序和结果类型；报告为 `runs/test-runner/20261030T102432Z-8911ecab/report.json`，逐场景结果在 `runs/pg-resident-vd8t1som/physical-combinations.json`。本轮构建和 9 个组合均通过，未修改执行源码；HUGEINT 与其他类型对齐单独暂缓，不能从这些结果外推任意 SQL 组合。

运行边界通过 `pg_resident --case physical-runtime-boundaries` 验证（`runs/test-runner/20261030T103035Z-b74cae7b/report.json`，逐场景 `runs/pg-resident-ex1dn1_m/physical-runtime-boundaries.json`）：真实 PG、常驻 master、一个注册 Worker，观察运行中 CancelRequest、保存点内 statement_timeout、Join 后 BIGINT 溢出和 Scalar 多行错误；错误返回后没有结果行，查询登记和 Worker running/queued 清空，清理后无最终结果文件，同连接可继续读取。它不证明所有取消时序、资源额度归还或从未短暂产生候选文件。首次连接复用探针 `COUNT(*)` 曾遇到 `result descriptor mismatch`；当时改用已验证读取隔离运行边界。其公共可空性与内部证明不一致的问题现由下述公共结果边界统一修复。

本轮只增加验证代码，未改变现有取消/错误机制。固定 DuckDB v2.0.0 的 `duckdb_interrupt → Connection::Interrupt → ClientContext::Interrupt/InterruptCheck` 及 `pipeline_executor.cpp` 中断检查，与 `test_query_result_stream.cpp`、`test_query_result.cpp`、`test_pending_query.cpp` 的中断及后续连接使用场景已做源码核对，未运行上游测试。静态审查另见 `fragment_execution.cpp` 的 writer 停止回调覆盖 `task_execution.cpp` 注册的 HDFS bridge 回调；普通本地 Parquet 场景不经过该旁支，HDFS 取消接线另行修复，不能由本轮通过推断无缺口。

具体已知支持与拒绝仍由上方实现表及[能力矩阵](../development/capabilities.md)维护，不在后续事项中另抄一套能力清单。架构收尾仅复用既有验证证据，文档变更不触发引擎回归。

### 1.1 两个独立完成标准

- **架构切换完成**：唯一的 LogicalPlan→PhysicalPlan→Stage/Task 构建链明确且实现归属收敛，选定范围的节点/端口/展开接口存在，旧的绕过路径已退出；以代码和结构审查交接，不要求测试、兼容、全量 SQL 可用、故障恢复或性能证明。
- **能力恢复与可用性完成**：逐项恢复计算/协议/优化/恢复行为，并取得对应测试和运行证据；由后续独立事项负责，不混入架构切换验收。

暂缺能力应在交接清单中明确记录，不得把未验证实现称为已正确或可用。放弃兼容不授权清理原工作区的数据、安装、构建、进程或其他任务的工作；这里只涉及目标改造代码和接口的取舍。

## 窄依赖与 Map/Reduce 执行区域

普通窄依赖不是 Stage 或文件边界。分布式节点与字段/输入域合同继续保留；Stage 展开应沿同分区依赖组成一个 Map/Reduce 原生区域，仅在真正 Exchange、显式共享/物化和结果交付边界发布输出。广播 build 独立准备，probe 上的连续 Source/Filter/Project/广播 Join 留在同一任务中。排序/聚合的节点内阻塞与 spill 由 DuckDB 处理，不据此逐算子建立分布式文件交接。

迁移采用 Spark 的 NarrowDependency 连续执行、ShuffleDependency 划 Stage 以及完整 Map Attempt 输出选择语义；Worker 仍执行 DuckDB 原生树，不引入 JVM/codegen。组合必须保留已选物理节点的冻结计算、字段/槽映射、完整分区域、广播 build/probe 合法侧和查询求值边界。原生组合片段需显式证明多个 build 的完整域与唯一 probe 域，旧 Worker 按能力版本拒绝。内部输出不登记虚假文件坐标；一个组合 Map 失败时重做整个 Task，仍仅验收完整 Attempt。关闭可选组合时保留当前合法的物化执行路径。

实现沿已验证的 PP→RDD→Stage 展开结果组合独占的逐分区窄链，使用固定 DuckDB LogicalOperatorDeepCopy 重建表索引及绑定后再编码，不跳过原节点合同。Union 将父分区计算保存为 Stage 内的 Task 变体，分别保留分支读取域和父逻辑分区身份，避免写出后再复制。`--narrow-pipeline on|off` 控制这一步，默认开启；关闭时保留逐区域合法执行。协议和变体合同见 [Task31](../reference/protocols/task.md#格式22窄依赖-map-与-task31)。SF0.01 本机双 Worker、AQE off 的原始 TPC-DS 99 条已逐条与 oracle 一致（`runs/native-map-pipelines-20261101/mac-final99/report.json`，逐查询报告 `runs/tpcds-local-6wn23oru/observation/report.json`）；三机 SF10 的最终 Q60 开关对照每轮 100 行一致，Stage 48→12、Task 691→117；后三轮中位数 12.060→4.233 秒（关闭组存在 9.606–12.405 秒波动，按开启→关闭顺序跑），报告 `runs/native-map-pipelines-final-20261101/report.html`，远程 runner `runs/native-map-pipelines-final-20261101/runner/report.json`。这是 Q60 对照，不能外推全99多机验证。非等值 Join、Top-N/Range、显式共享/求值边界以及无法证明安全的组合保留独立边界。

编译会话保存独立的 typed TaskProgram：原生计算树、固定输入类型和端口、输出 Schema 及已选分区编码模式。Partial/Merge/Final 模板直接传递 AGGREGATE_STATE，宽整数同样保持原生类型；模板与组合树均不嵌入数据 pack/unpack。窄链及 Union 变体组合读取编译器拥有的 typed 程序，按完整类型（包括 collation 和聚合函数信息）重绑内部边；不能从 BLOB 文件 Schema 猜测状态类型。生成候选片段仍用于既有 Stage/Task 合同校验，候选编码不作为下一次组合的计算树。每个最终片段只在需要原生计算的外部输入解码、产生新私有值的输出编码，内部边不经过 codec。仅含直接列引用的单源投影链（包括改名、选列、重排和重复列）按字段槽证明字节透传，不把共享/联合搬运的既有信封解码再编码；含计算、筛选、排序或特殊分区证明的图不走此证明。采用固定 DuckDB `PhysicalProjection` / `ExpressionExecutor::Execute(BoundReferenceExpression)` 的向量引用语义，另读取 `projection_pullup_projection_map.test` 的重复列和槽修复场景；不删除可能失败的表达式，也不改变行袋。编译会话结束即释放这些原生对象，ExecutionPlan 与 Worker 只持有原有 owned 字节，不新增运行时句柄或恢复权威。

该边界适配对照 Spark v4.0.1 的 `DAGScheduler::getShuffleDependenciesAndResourceProfiles` 及其 direct-shuffle-parents、one-to-one dependency 测试，和 `CollapseCodegenStages` 对已选物理算子的组合；DuckDB v2.0.0 的 `AggregateStateSerialization::SerializeStates`、`ExportAggregateFunction`、`combine_aggr/finalize` 及现有导出状态/NULL 场景。沿用 cspark 的数据传输信封和逐端口域证明，不移植 Spark 的 JVM 行布局或 DuckDB 的执行器。实际 codec 的坏构建/类型、截断、尾随字节及 NULL 防护继续保留；未运行上游测试。验证入口为 `native_physical_pipeline`（含嵌套 grouping、Map 聚合、开关两态及内部 codec 数量约束）、`native_fragment_codec` 与 `native_physical_contract`；本次精确制品和 Q67 结果见 `runs/task-native-boundaries/report.html`，不能据此宣称扩大现有窄链准入形态。

Worker 在 `restore_native_task` 完成文件绑定和 Map 合同校验后，将已选 ComparisonJoin 降低为连接私有的 `LogicalExtensionOperator`。扩展向局部优化器暴露输入和条件表达式，但不重新暴露可任意重排的关系 Join 图；类型、列绑定（含左右侧与残余条件）及最终物理算子均委托固定 DuckDB 原生 Join 实现。已选输出 projection map 的完整输入布局作为显式依赖保留，不能由通用裁列改写隐藏的位置。其他局部表达式、过滤和输入优化保持可用，不修改共享数据库的 optimizer 配置，也不按 SQL、表名或统计阈值选择保护。该扩展仅存在于执行连接，不进入冻结片段、组合器或线协议；关闭窄链仍使用原有合法物化路径。

本次适配实际阅读 Spark v4.0.1 [CollapseCodegenStages](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala)、[BroadcastHashJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) 及 `WholeStageCodegenSuite` 的广播重复行、连续 Join、外连接残余条件和 semi/anti 场景：采用物理连接选定后再组合执行的边界，不迁移 JVM/codegen。DuckDB v2.0.0（源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）实际阅读 `LogicalExtensionOperator`、`ColumnBindingResolver::VisitOperator`、`PhysicalPlanGenerator::CreatePlan`、`plan_comparison_join.cpp`、JoinOrder 的 `RelationManager`、BuildProbeSide、RemoveUnusedColumns、ColumnLifetimeAnalyzer，以及 `test_recursive_join_order_guard.test` 和 `test_disable_build_side_probe_side.test`。采用标准扩展、原生绑定及物理 Join；保留 cspark 已选连接关联，由 DuckDB 管理局部算法、执行内存和 spill。未修改固定内核或运行上游测试。验证结果另见本次报告，不能将规则分析或 EXPLAIN 视为完整 SQL 执行通过。

实际阅读的固定上游为 Spark v4.0.1 的 DAGScheduler::getShuffleDependenciesAndResourceProfiles、MapPartitionsRDD::compute、UnionRDD::getDependencies/compute，以及 DAGSchedulerSuite 的 trivial shuffle with fetch failure、RDDSuite 的 SparkContext.union 重复分支/分区测试；DuckDB v2.0.0 的 LogicalOperatorDeepCopy（含绑定替换）和 CTE inlining、full outer join union 测试。采用窄依赖连续执行和 Union 父分区映射，保留 C++ master 的现有 Attempt/恢复权威与 DuckDB 局部执行；未迁移 Spark JVM、whole-stage codegen，也未执行上游测试。

## 可组合的计算身份与 Shuffle 读取修订

状态：通用机制已实现；本机聚焦、AQE on 原始99条及三机 Q60 四组对照已完成。本节扩展既有执行区域和单输入读取修订，不增加优化器、调度或恢复权威。

- 计算身份由 native bridge 独立分析，Exchange 复用消费分析结果。按固定来源袋、原生表达式、输入端口/列位置、节点语义和输出映射自底向上规范化；使用固定 DuckDB 的表达式 Equals 比较规范化输入引用，不以 SQL、表名、payload 摘要或统计证明等价。Join 类型、全部条件（含残余/NULL 比较）及输出映射参与身份；未知、易变、副作用或求值边界不共享。完整值比较避免摘要碰撞授权。
- Shuffle 读取以输入端口、Exchange、分支读取域和原始桶区间描述，计算变体与 Task 编号不充当分布证明。同一计算的协同分区输入必须共用区间，完整广播输入不参与桶合并；Union 分支独立形成组。Stage 后接输出 Exchange 不影响读取资格，原输出 Hash 规则和桶数保持不变。
- 读取合同从组合后的真实计算与输入图统一推导、保存并严格校验；不因窄链/Union 变换清除优化资格。未知算子、缺失分区证明、局部 Top-N/Range 等计算给出明确跳过原因。关闭 AQE/coalesce 仍保留合法原始桶和执行路径。
- 独立组按各自完整选中物化逐次修订，兼容组一起修订。每次候选仍经现有纯选择器和 AdaptivePlanState 重算，核对选中 Attempt、generation、原计划与未启动域，再沿现有安装流程生效；不改已运行 Task。输出 Exchange 的生产 Task 减少后，所有未启动消费者引用按真实剩余生产 Task 重映射并去重，原桶身份不变。无法保持 Narrow 消费域时保守拒绝。

运行证据：`runs/composable-exchange-aqe-20261101/report.html` 汇总源码/制品身份和实际结果。原始99条在 SF0.01、本机双 Worker、AQE on 下全部与 oracle 一致；末次仅增加表达式序列化不可用时的保守跳过，之后两平台聚焦验证及三机最终二进制 Q60 完成。四组 Q60 各4轮均为相同100行：复用关闭/开启时初始 Stage 18→10；开启合并后，实际 Task 115→23，每轮4次修订激活。后三轮中位数：两项都关4.135秒、仅复用3.189秒、仅合并4.523秒、两项都开3.691秒。合并本次没有额外性能收益；另一次单轮诊断的 AQE 决策/记录核验/激活约0.640秒，保留现有逐组修订及完整核验的代价，不把任务减少等同于性能提升。详细范围和限制以报告为准，不外推全99三机或完整Spark策略。

固定依据：Spark v4.0.1 QueryPlan.doCanonicalize/sameResult、ReuseExchangeAndSubquery、CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads、AQEShuffleReadExec.partitionSpecs；测试依据为 ReuseExchangeAndSubquerySuite 的重复 Join/CTE 引用及 AdaptiveQueryExecSuite 的合并读取/复用/开关断言。DuckDB v2.0.0 BoundColumnRefExpression/Expression::Equals、ExpressionIterator 和 LogicalComparisonJoin 提供固定绑定及表达式比较。采用计算规范化、输入兼容组及读取安排独立于输出 Exchange；保留本项目 C++ master、文件 Shuffle 与逐候选核验，不迁移 JVM 或完整 Catalyst 规则系统。上游测试仅阅读，不执行。

改动归属：native_planning 的计算身份与复用；公共 plan 的分支读取合同/编码/校验；master planning 的按统计合并和输出引用重映射；Coordinator 的独立组激活与诊断。Worker Task 计算和输出协议不扩展。验证覆盖独立与协同输入、重复/NULL/空桶、变体/输出 Exchange、开关组合、损坏/陈旧证明、真实 Worker 结果与安装围栏；最后用三机原始 Q60 比较优化命中和性能，不按其编号选择任何路径。

## 2. 计划分层与职责

```text
PG analyze/rewrite Query → owned 语义/身份/参数
  → DuckDB LogicalPlan：绑定、关系优化后的关系语义
  → cspark 分布式 PhysicalPlan：选定物理算子、Exchange、输入输出合同
  → RDD 分区具体化 → Stage/Task + DuckDB 局部逻辑片段
  → Worker 固定输入 → DuckDB 本地 PhysicalPlan → 执行及候选输出
```

| 层次 | 输入和产物 | 决策权与禁止事项 |
|---|---|---|
| LogicalPlan | DuckDB 原生逻辑树、完整输出类型/字段及来源绑定 | 关系语义与优化归 DuckDB，兼容例外沿既有桥接；不创建 Worker/Task，不复制 Catalyst/自有 Analyzer |
| 分布式 PhysicalPlan | 从逻辑树选择出的具体物理节点、显式 Exchange、属性、局部区域引用 | 唯一决定分布策略、build 侧、聚合阶段、全局顺序实现和发布边界；不能只保存原逻辑树等待 Stage 层再决定 |
| RDD / Stage / Task | 已确定的物理图落实为源 Split、父分区映射、片段和输出规格 | 具体化、校验和展开；不能重新选择 Join 策略、聚合分解或添加隐藏的物理执行方案 |
| 调度与运行 | 选择 Worker/Attempt，解析选中输出和物理位置 | 保持原有状态权威、资源、取消和恢复合同；不依据方便派发而改变计划语义 |
| Worker / DuckDB 本地 PhysicalPlan | 固定片段和输入，生成本地算子及执行管线 | Scan/Join/Aggregate/Sort、向量化、内存和 spill 继续由 DuckDB 执行；局部优化不得改变全局输入域或输出合同 |

旧原生直接 Stage 分派已在 W07 删除，普通入口源码走 W06 统一链。既有 DatasetGraph 的自有 LocalPlan 载荷不作为新原生 PhysicalPlan。“代码可分模块”不等于“同一物理决策可多处独立实现”。

### 2.1 分布式与本地物理计划的边界

本设计不先取得 DuckDB PhysicalPlan 再替换节点。固定 DuckDB 的物理计划使用 arena 管理算子引用，并接入本地 Source/Sink、Pipeline 和运行上下文；原生逻辑片段继续作为跨 Worker 的计算描述，本地物理对象不跨进程传递。这是接入边界选择，不是认定物理计划扩展在技术上不可行。

cspark 的物理算子负责描述分布式实现并提供 lowering 合同，不重写本地 Hash 表、探测、排序或聚合执行。交换方式与本地 Join 算法是两个维度：Broadcast 也可配合本地 Hash Join；按 Hash 分区不等于已强制局部 Hash Join。因此首期使用 `HashPartitionedJoin` / `BroadcastJoin` 设计名。若以后声明 `ShuffleHashJoin`，须证明本地 Hash 算法确实被固定，不能只改名字。

### 2.2 基本概念与关系（设计合同）

先固定概念，再定义算子；下面的定义适用于整个节点目录，不因某个节点暂未实现而留白。SQL 表、关系输出、执行分区和物化文件是不同对象，不能共用一个 ID 或“分区数”代替。

| 概念 | 定义与拥有者 | 与其他概念的关系 |
|---|---|---|
| LogicalPlan / 逻辑算子 | DuckDB 持有的关系语义图，输出已定型 | 物理选择引用其语义；一个逻辑节点可展开多个物理节点，多个局部逻辑节点也可组成一个区域 |
| PhysicalPlan / PhysicalNode | cspark 唯一的已选分布式方案图 / 图中一种具体实现 | 节点是描述，不是运行实例；不含线程、可变 Hash 表或 Attempt 状态 |
| Dataset / 输出关系 | 某个输出端口产生的类型化关系，含有序列槽、值身份和行袋语义 | 关系不要求已物化；DatasetId 标识该输出关系，不是 Catalog TableId 或 RDD ID |
| Value / 输出列槽 | ValueId 标识本次编译中的已绑定值；列槽标识它在某个输出中的出现位置 | 一次投影可以输出同一值两次；需用 `(OutputRef, ordinal)` 区分列槽，不能要求 ValueId 在 Schema 中唯一 |
| 表字段 / 值来源 | 表字段身份属于固定来源；Value 的来源是编译期 provenance | 两次扫描同一表的相同列不自动成为同一关系值；直接别名可传递来源，计算表达式产生新值，不凭名字推导相等 |
| InputPort / OutputPort | 节点消费/生产数据的带 Schema 端口 | 输入引用唯一生产 OutputRef 并保存位置/值映射；多个输入可以引用同一生产端口，消费次数不能丢失 |
| Edge / Dependency | Edge 是物理图输入引用形成的连接；Dependency 是具体化后的父分区读取关系 | 一个 Edge 可展开成多个父分区读取；共享完成的控制依赖必须明确标为控制，不伪装为数据列 |
| SourceBinding / Snapshot | 此次读取的固定来源及版本/范围合同 | Source 引用它；快照身份、文件路径、SQL 别名和统计不是同一权威 |
| Partitioning / Ordering | 已选输出分布和分区内顺序的保证 | 绑定输出端口和语义合同；输入要求不等于输出事实，Hash 不表示排序 |
| Exchange / Layout | Exchange 是重组完整输入域的物理节点；Layout 描述其桶/分区组织 | Hash/Broadcast/Gather/Range 是不同合同；Exchange 不是网络连接、文件或 Stage 本身 |
| Partition / Split / Bucket | Partition 是某派生 RDD 的计算分区；Split 是固定源读取范围；Bucket 是 Exchange 布局域中的目的桶 | Source Partition 可包含多个 Split；Task 可能读取多个桶；桶数不等于 Worker 数或所有阶段的 Task 数 |
| NativeRegion / Fragment | Region 是 session 中的局部逻辑模板；Fragment 是绑定输入合同后可传递的 owned 编码 | 物理节点引用区域；融合后一个片段可含多个节点。RegionId 不进入跨进程运行合同 |
| Stage / Task / Attempt | Stage 是按依赖组织的工作阶段；Task 是固定分区工作；Attempt 是一次运行尝试 | Stage/Task 从物理计划展开，运行层才选择 Attempt/Worker；不能用节点 ID 当任务 ID |
| Manifest / Materialization | Worker 候选输出清单 / master 选中输出的物化事实 | 位于运行层；计划输出不代表已有文件，复用或读取不能仅凭计划身份授权 |
| ResultContract | 根输出 Schema、列槽映射、行袋和显式顺序/切片合同 | 不是 Result Stage，也不是客户端游标；消费和表提交归原组合/运行职责 |

```mermaid
flowchart TD
    L[DuckDB LogicalPlan] -->|构建| P[PhysicalPlan]
    P -->|拥有| N[PhysicalNode]
    N -->|生产端口| D[Dataset / 列槽 / Value]
    D -->|输入引用 Edge| N
    N -->|要求与保证| A[Distribution / Ordering]
    N -->|RegionId| R[NativePlanningSession 中的 Region]
    P -->|具体化| G[RDD / Partition / Dependency]
    G -->|展开与区域编码| T[Stage / Task / Fragment]
    R -->|片段工厂| T
    T -->|调度| X[Attempt / Worker / DuckDB 本地执行]
    X --> M[候选输出 / 选中物化]
```

图中 N→D→N 表示不同生产/消费节点的引用关系，不允许实际物理图有环。SharedRead 只能引用拓扑上已定义的非递归 SharedBoundary；递归 CTE 不在本设计范围。

### 2.3 基数、求值与共享的公共合同

关系默认是无序行袋，重复行和空输入有语义；没有 ORDER BY 不承诺结果行序。`ConsumptionDomain` 明确 `PerPartition / CoPartitioned / Complete / ReplicatedBuild`，不能仅以“有输入”表示已经获得完整域。每个实际输入只按边合同消费，多个相同引用保留 SQL 要求的重复次数。

列槽序号为 0-based，ValueId 为图内非零值身份。输出的 ValueId 列表允许重复；输入映射使用源列槽与目标列槽，并同时核验 ValueId/类型。重复 ValueId 不使两个重复行去重，两个不同 ValueId 也不自动证明值不等。原生 ColumnBinding 的映射是区域上下文中的多项映射，不能要求一个全局 ValueId 只有一个 DuckDB 绑定位置。

纯局部融合不能改变 CASE/子查询、异常和有限消费的显式求值边界。共享只在显式 SharedBoundary 上发生：多个消费者读取同一次完整生产的结果；如果语义要求分别求值，就保留独立生产区域。统计、结构相似和单个父节点引用不授权自动共享。取消/重试时的实际发布和输出选择不进入这些编译对象。

## 3. PhysicalPlan 与物理算子结构

下列为目标设计名，不是已存在的类或 wire API。PhysicalPlan 是有向无环图而非必须为树，以表达显式共享边界。它是唯一的分布式物理工作定义；不在 DatasetGraph 旁再建立长期双份可变物理图。

| 结构 | 必需内容 |
|---|---|
| `PhysicalPlan` | 编译/修订身份、节点集合、根输出端口、固定来源引用、全局结果合同和原生区域引用；根不得残留未选择的逻辑 Join 或占位实现 |
| `PhysicalNode` | 节点 ID、具体 kind、输入输出端口、Schema/值映射、到逻辑节点的追溯、已选实现参数、要求/保证、原生区域 ID、必要能力与决策理由 |
| `PhysicalEdge` | 生产节点输出与消费输入的显式连接、消费次数/共享身份；Shuffle/Broadcast/Gather/Range 为显式 Exchange 节点，不是边上的隐含默认行为 |
| `NativeRegion` | 规划上下文拥有的 DuckDB 局部逻辑子图及入口/出口绑定；公共描述仅存 owned ID。保持不可变或复制后改写，不用裸指针跨协议 |
| `LoweringResult` | 物理端口→RDD/Stage/Task/片段端口的完整映射与验证证据；具体任务数可由 Split 决定，但不能改变物理实现 |

节点目录和参数合同先完整定义，运行能力随后逐类接通；不按 DuckDB 每个逻辑节点复制一个物理节点。连续分区内 Filter/Project 可以组成 `PartitionLocal` 区域；Join、聚合阶段、全局排序/Limit、窗口分布、Exchange 和共享发布边界必须显式可见。`SingleRegion` 是对已准入完整域计算的明确实现，不能成为隐藏另一套分布式规划的黑盒。

| 物理节点族 | 选择后固定的合同 | lowering 的工作 |
|---|---|---|
| Source / PartitionLocal | 固定源、范围/Schema；分区内逻辑片段及字段映射 | 用现有扫描策略生成 Split，将局部计算绑定到输入，允许合法窄依赖融合 |
| HashPartitionedJoin | Join 类型/完整条件、两侧键映射、共同布局、桶数；本地算法由 DuckDB 选择 | 消费显式 Exchange/已证明布局，构造配对分区输入和本地 Join 片段，不再选广播 |
| BroadcastJoin | 合法 build/probe 侧、完整广播域及分发方式 | 完成生产准备、完整广播读取及 probe 分区任务；不把广播当普通重复行袋 |
| CompleteAggregate / PartialAggregate / FinalAggregate | 分组键、聚合阶段、状态和最终值类型、现有合并资格 | 生成已有 DuckDB 聚合/状态片段；Exchange 在物理图已明确，不在此重新判断是否分解 |
| Sort / TopN / Limit / Window | 局部或全局范围、顺序、NULL、offset/帧及输入要求 | 生成已选局部/全局步骤；全局 LIMIT 不直接逐分区执行；局部排序不得冒充全局交付顺序 |
| Exchange | Hash/Broadcast/Gather/Range、完整输入域、键/布局、输出 Schema | 展开生产输出和消费依赖，使用已有 Shuffle/发布机制 |
| SingleRegion / SharedBoundary | 完整域、求值/共享次数及发布合同 | 接通时使用完整域 DuckDB 区域与显式共享；未接通则明确拒绝 |

### 3.1 与 Dataset/RDD 的关系

演进现有 DatasetGraph，Dataset 继续表达输出关系和端口，DatasetOperator 演进为 PhysicalNode；新主链只使用原生区域引用，不要求为历史 LocalPlan 保留双载荷分支。详细合同采用 `PhysicalPlan` 作为唯一图名，直接演进/替换 DatasetGraph；不保留两个需手工同步的权威图。原生语义不降回旧 LocalPlan；历史 reader 不要求保留，可随旧路径一起删除。

PhysicalPlan 在交给 RDD 前必须完成策略选择、Exchange 和语义所需排序。RDD 不是新的计划决策层，而是物理计划的分区具体化表示。Stage/Task 是展开产物，已有 `ExecutionPlan` 名称继续表示这一可执行任务图，不直接重命名为 PhysicalPlan 混淆两个层次。

### 3.2 Join 示例

```text
LogicalPlan：Join(A, B, Inner, A.k = B.k)
                  ↓ 确定性物理选择与合同准备
PhysicalPlan：HashPartitionedJoin(k, N)
                ├─ HashExchange(A.k, N) ← Source(A)
                └─ HashExchange(B.k, N) ← Source(B)
                  ↓ 分区具体化与 lowering
Stage/Task：左右生产 Task 分桶；Join Task i 读取两侧所有生产者的桶 i
                  ↓ Worker 输入绑定
DuckDB 本地 PhysicalPlan：执行该片段的 Join，输出分区结果
```

分布式 Join 算子的 lowering 定义如何展开，但 Exchange、端口、分区覆盖、编码和依赖构造使用公共设施，避免每个算子重写调度器。需要另一种执行方式时，必须先产生另一份有效物理方案，不能由 Task 构造分支暗中替换。

### 3.3 首批模型的确定选择

为保证交接后不重新选择架构，首批采用以下合同。下面的接口/文件名是实施约定，不表示代码已经存在；必要变更应先更新本文及受影响工作包，而不是各实现者自行产生不同版本。

| 项目 | 确定选择 |
|---|---|
| 唯一图 | 直接将 DatasetGraph 的物理职责演进为 `PhysicalPlan`，保留 Dataset 输出关系值，DatasetOperator 的决策进入 `PhysicalNode`；不增加旁路镜像图，不为旧图建设兼容适配 |
| 算子形式 | C++17 轻量节点类体系：抽象 PhysicalNode、按输入形状复用的辅助基类、具体 final 节点及 typed Spec。PhysicalNodeKind 由具体类固定返回；不使用 kind+variant 作为内存节点模型。节点只拥有计划描述，不拥有执行状态；取舍见第 3.9 节 |
| 规则组织 | 原生桥接按逻辑类型分派到物理节点构造器；master 的合同准备统一插入 Exchange/必要顺序；lowering 用外部 typed visitor 访问已选具体节点。构造、合同准备与展开不互相选策略，未接通目录项保留显式拒绝项 |
| 原生载荷 | 图只存 `RegionId`，桥接会话持有逻辑模板、表达式与绑定映射；物理节点参数中的键/类型必须与模板一致。模板不是第二份物理图 |
| 编译状态 | `DraftPhysicalPlan` 可变，仅由物理构建/准备持有；`PreparedPhysicalPlan` 通过完整结构校验后生成，只读交给 lowering。禁止直接用 Draft 构造 Stage/Task |
| 下层工作 | RDDGraph 是 PreparedPhysicalPlan 的派生产物，必须保存物理来源映射，不是策略权威。ExecutionPlan 只表示 Stage/Task 产物 |
| 首期默认 | 普通等值 Inner Join 固定双侧 Hash Exchange；聚合固定 complete，分组按键 Hash、全局 Gather；全局排序/Limit 固定 Gather。无需自动广播、partial、Range 或属性消除即可完成首条架构链 |
| 非首批能力 | Broadcast、partial/final、Range、Window、共享/相关/集合等完整族保留目标合同和恢复条目，但不要求此轮接通。缺失返回明确能力错误，不得生成占位成功计划或回旧链 |

“首批”是架构闭合的最低节点范围，不等于恢复现有能力。直接字段键不符合固定 Hash 类型/等价合同、复杂聚合或顺序形状不具备构造能力时可以拒绝；不得推测能够正确执行。扩充节点必须通过同一 Prepared 边界。

### 3.4 标识、端口和参数的字段合同

| 值 | 字段/约束 |
|---|---|
| `PlanId` / `Revision` | 编译身份与查询内修订分别保存；首批只有初始 revision，不模拟 AQE 接续；不同编译的引用不可混用 |
| `PhysicalNodeId` / `DatasetId` / `RegionId` / `ValueId` | 独立类型，图内非零唯一；0 表示无引用，不以数字恰好相同推断对应。RegionId 仅在拥有它的 session 中有效 |
| `OutputRef` | `(node_id, port)`；port 可为 0。输入保存该引用，输出保存 DatasetId/Schema/有序 ValueId 列表（允许同值重复列槽）；边由输入引用推导，避免同时维护可变 children 与 edges |
| `InputPort` | 节点内唯一 port、producer OutputRef、值映射、消费域、InputRequirement；同一表的不同关系出现有独立来源绑定，重复引用不自动去重 |
| `ValueBinding` | 输出 ValueId 对应完整类型/NULL；映射到 session 内实际 ColumnBinding 和区域输入位置。别名沿直接值映射，派生表达式分配新 ValueId；外连接 NULL 扩展等改变类型/NULL 合同的输出也分配新值并保留来源映射；名字、树路径和局部列序号不能替代稳定身份 |
| `SourceSpec` | 固定 SourceId/快照/Schema、源范围集合引用与出现次数；位置可用于读取，不成为计算等价依据。空源具有类型，不创建虚假的文件路径 |
| `JoinSpec` | join_type、两侧输入端口、完整谓词 RegionId、左右键 ValueId 对、Hash 合同、桶数；Broadcast 另外明确 build/probe。首批只接直接同域键 Inner，不丢弃残余谓词 |
| `AggregateSpec` | complete/partial/merge/final、分组键及输出映射、聚合模板 RegionId、输出 Schema；非 complete 还需状态 Schema/codec 标识。未知状态不当最终标量 |
| `OrderSpec` / `SliceSpec` | 有序键/比较语义/方向/NULL、局部或全局范围；limit/offset 保持绑定值与越界检查。不得把窗口帧误作结果 LIMIT |
| `ExchangeSpec` | kind、数据输入、输出 Schema/ValueId 映射、Hash 合同/桶数或 Range 证据、完整域；不保存 Worker、Attempt 或当前物理块位置 |
| `ResultContract` | 根 OutputRef、公开 Schema/输出映射、行袋及顺序/切片合同；数据写入/结果发布依旧归入口及运行层，不在物理节点里提交表 |

具体节点类与其 typed Spec 必须一一匹配，kind 由类固定而非调用者指定，Join 两输入、Exchange 单数据输入、Source 无输入；非首批共享多根图在未接通前拒绝。图无环且根可达，悬空引用和未引用的旧分支不能藏在交付图中。准备完成前每个节点均有具体实现，不以“Unknown implementation”通过。

### 3.5 原生区域持有与字段改写

`NativePlanningSession` 在桥接内拥有 Database/Connection、优化逻辑树的受控副本、区域模板和值映射；构建返回 move-only 会话与 owned Draft 图。区域切割后边界由输入代理替换，模板记录真实谓词/表达式，不能靠公共键字段重建完整 Join 语义。重复输出经列槽保持，不用 ValueId 去重；新增表索引由固定 Binder 分配，不用自增公共 ValueId 代替 DuckDB 表索引。

公共图拷贝不拷贝原生对象，图上的 RegionId 与 session 身份绑定；不能把某次编译的图交给另一 session 编码。会话至少活到所有 Stage 片段编码完成，随后输出 ExecutionPlan 完全拥有 payload，允许销毁 session。局部物理计划的创建继续在 Worker 连接内完成。编译异常销毁本次产物，不安装半成品。

### 3.6 完整物理节点目录与共同合同

“完整”限定为本项目当前已知 SQL 计算族及本方案的分布式支撑节点，不代表 Spark/DuckDB 全部功能。目录对每个族给出可选定的具体实现和拒绝边界，不是只列 enum。所有 **O01～O28** 的具体类/参数形状、构建/校验分派项和能力状态必须先定义；运行接通仍可只实现首批，不得等实现窗口/共享时才决定基础字段。

每个节点合同统一包含：`kind/参数 → 输入数与消费域 → 语义载荷/输出映射 → 输入要求 → 输出保证 → lowering/边界 → 非法/未恢复处理`。表中的 Schema、完整类型/NULL、值映射、模板/session 身份、完整域和公共错误合同继承第 3.4、5.4 节。输出基数由 DuckDB 语义决定，不要求新增估算器。输出保证只声明下表允许的内容；没有声明的属性为 Unknown/无顺序，不能自动继承。

`kind` 对应下列 28 项；`Exchange.kind`、JoinType、阶段角色和集合模式是有界参数，不再为每个 SQL 函数或每种 Join 保留侧复制类。与旧 LocalNodeKind 不是逐名一对一关系。

#### 3.6.1 来源与分区内计算

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O01 Source | SourceSpec；0 输入、1 输出，固定源 Schema/值槽 | 输入无；输出分布未知，只有经来源布局证明才可增强；无 SQL 顺序 | 固定范围→Source Partition；重复范围保留，来源不完整拒绝，不访问 latest |
| O02 Empty | 公开 Schema/值槽；0 输入、1 个零行袋输出 | Single 的显式空分区；无顺序推论 | 零输入 typed empty Task；父级全局聚合仍执行并产生初始化结果，不删除父节点 |
| O03 Values | 有序列型、行模板 RegionId、独立/关联域模式；0 或 1 seed 输入、1 输出 | 默认完整 Single 域；有 seed 时消费全部 seed 行并保留每行展开次数 | 全部输入 Gather 后由 DuckDB 求值；关联模板的词法外引用未封闭则拒绝，不按源文件重复完整常量表 |
| O04 Generator | 函数/参数模板、类型/端点/步长、ordinality 和 seed 绑定；0 或 1 输入、1 输出 | 固定受控生成器合同，默认 Single；不从 ordinality 宣称全局交付顺序 | seed 完整域执行；错误/NULL/零步长遵循已选模板；任意 LATERAL/多 SRF zip 未定义则能力拒绝 |
| O05 PartitionLocal | 非空 Filter/Project/表达式步骤与 RegionId、值槽映射；1 输入、1 输出 | PerPartition；Filter 不移动行，直接 Project 可映射分区保证；局部顺序须另有保序证明 | 按父分区执行，可沿合法 Narrow 融合；模板不能含隐藏 Join/全局聚合/全局 Limit/Exchange |

Scan 是 Source 对固定读取的描述，不另造重复 Scan 节点。原生片段里的 Input 是端口绑定，不是生产图的“未知来源”节点。普通标量函数/CAST/UDF 内联表达式归 O05/对应模板，不为每个函数新增分布式节点。

#### 3.6.2 Join 与封闭子查询

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O07 HashPartitionedJoin | JoinSpec、完整条件与 residual、等值比较模式；2 输入、1 输出 | CoPartitioned；两侧 Hash 合同及桶组相容；普通 Inner 可保留对应键，Semi/Anti/Outer 只传播经证明的保留侧 | 对每个桶组执行完整本地 Join；Outer 未匹配行仅归属所属桶；无等值键/比较域不合法拒绝，不用 Hash 相等替代完整匹配 |
| O08 BroadcastJoin | JoinSpec + 明确 build/probe 侧；2 输入、1 输出 | probe PerPartition、build 完整 ReplicatedBuild；通常保留 probe 分布，无顺序保证 | build 全量发布后每个 probe Task 读取一次；Inner 可任选合法侧，Left/左 Semi/左 Anti 只能 build 右侧，Right/右 Semi/右 Anti 反之；Full 不支持此实现，除非另行设计全局未匹配归属 |
| O09 SingleJoin | Join 类型、完整谓词/输出模板；2 输入、1 输出 | 两侧 Complete+Single；输出 Single，无顺序 | Gather 两侧后执行非等值、Cross 或完整域 Join；条件为空仅在 Cross 合法。不能把此合同当作每分区重复读两侧完整表 |
| O29 PartitionedNestedLoopJoin | Inner 类型、完整谓词、streamed/replicated 端口；2 输入、1 输出 | 左 Any、右完整 Broadcast；保留仍可证明的 streamed 分布，不新增顺序保证 | 逐 streamed 分区执行一次，完整复制右输入；原生片段重证非等值及固定左右角色 |
| O10 ClosedSubquery | Scalar/Mark/Single/Delim 模式、外层/相关域键、NULL/多行处理、原生封闭区域；按区域声明 1..N 输入、1 输出 | 每个声明输入为 Complete+Single；输出 Single；Scalar/Mark 的值和错误语义由原生区域实现 | 完整域一次执行；Mark 的三值逻辑、Scalar 多行错误、Delim 相关域不可丢。外引用未封闭或需要跨 Task Apply 时拒绝，不新增任意分布式 Apply |

O07 的 JoinType 目录包含 Inner、Left/Right/Full、左右 Semi/Anti；每一项是否运行可用单独标记。SQL NOT IN 不能未经 NULL/三值证明直接标为普通 Anti。构建首批只接 Inner；其他类型不是默认成功。O10 允许封闭区域内部保留 DuckDB 去关联产生的局部 Join，但必须标明封闭原因、输入域和模式，不允许区域内部启动另一个分布式编译器。

#### 3.6.3 聚合、去重和集合

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O11 CompleteAggregate | 分组值/完整聚合模板、公开输出映射；1 输入、1 输出 | 分组 Clustered 或 Single；无分组必须 Complete+Single；输出只保留直接分组值保证 | 每组完整输入交 DuckDB；空输入总计与 NULL/溢出由模板处理；不可将最终 AVG 当可合并状态 |
| O12 PartialAggregate | 分组键、函数/状态 codec、state Schema 与角色标记；1 输入、1 输出 | PerPartition；输出为分组键+状态，非最终值，无全局组唯一性 | 每个父分区导出原生状态；DISTINCT/FILTER/ORDER 和函数组合必须具备专门合并资格，不满足不能强拆 |
| O13 MergeAggregate | 与 Partial 匹配的状态签名、分组映射；1 输入、1 输出 | 全局合并时要求组 Clustered/Single；输出仍为状态，保留已证明分组布局 | 调 DuckDB combine，不 finalize；不同引擎/函数/类型/codec 状态拒绝混合 |
| O14 FinalAggregate | 状态签名、finalize 模板及公开输出；1 输入、1 输出 | 覆盖组的完整状态域；输出键+最终值，不暴露 state 字段 | 可结合 combine+finalize；状态域不完整拒绝。多个 partial 空输出仍须恢复全局总计语义 |
| O15 GroupingSetsAggregate | 有序 grouping_sets 列表、重复次数、grouping 掩码/合成 NULL 映射、聚合模板；1 输入、1 输出 | 保守完整 Single；输出 Single | 一次完整原生区域或显式展开 O11+O18 子图；若展开必须先进入物理图。重复集合不去重，真实 NULL 与合成 NULL 区分；不隐含通用 Expand |
| O16 Distinct | 完整去重列/比较域模板；1 输入、1 输出 | 按完整行等价类 Clustered 或 Complete+Single；输出每个等价类一行 | Hash 分布必须与实际 NULL/NaN/类型等价一致；无合法 Hash 走显式 Single 或拒绝，不能只比较摘要 |
| O17 OrderedDistinct | DISTINCT ON 键、选行排序、NULL/比较域和结果映射；1 输入、1 输出 | 首选 Complete+Single，输入满足指定局部排序；输出 Single，只有保序证明才保留顺序 | 排序后每组选第一行；不是普通 Distinct，不能先 LIMIT 再选行；同序 tie 不擅加 SQL 未要求的稳定顺序 |
| O18 UnionAll | 有序输入端口、逐列同型映射、消费次数；1..N 输入、1 输出 | 每分支完整消费，可各自多分区；输出分区为新联合域，默认 Unknown/无顺序 | 重编号/组合父分区或组合局部片段；保留同一生产者被引用两次的袋次数；UNION DISTINCT 显式为 O18→O16 |
| O19 SetOperation | Intersect/Except + ALL/DISTINCT、左右公共域及模板；2 输入、1 输出 | 保守两侧 Complete+Single；输出 Single | NULL-safe 行等价；ALL 按次数取 min/差，DISTINCT 归一；输出列位置映射明确，不把类型相同当计算相同 |

聚合状态属于 `AggregateStateSignature`：固定引擎/函数及参数类型、状态 codec、分组映射、状态列槽角色；不另写每种函数的执行算法。GroupingSets 中重复 set 是输入语义，展开必须保留 set occurrence 身份。各节点当前接通与参数限制见开头的实现表，不能从目录定义推断全部组合可用。

#### 3.6.4 顺序、窗口与范围辅助

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O20 Sort | OrderSpec + PartitionLocal/Global 范围；1 输入、1 输出 | Local 为 PerPartition；Global 必须 Single 或相同 Range 边界+桶消费顺序；建立指定局部排序保证 | 每个相应域 DuckDB Sort；Global 消费合同未实现则 Gather；Hash 或 Range 路由本身不声明桶内有序 |
| O21 TopN | 排序键、N、offset、LocalCandidate/GlobalFinal 角色；1 输入、1 输出 | Local 仅产生候选，不是完整查询结果；Global 完整 Single，但可以是有后继 Exchange 的中间节点 | 可选图为 local top(N+offset)→Gather→global top/offset；保留候选规模溢出/错误合同，任何阶段未定义时使用显式全局 Sort→Limit 或拒绝 |
| O22 Limit | limit/offset 的已绑定值、LocalCandidate/GlobalFinal、必要顺序引用；1 输入、1 输出 | Global 首批 Complete+Single；不自行建立排序，继承需证明 | 无序 LIMIT 也不得各分区 offset 后拼接；有限消费的求值需求沿原模板，WITH TIES 等未定义扩展拒绝 |
| O23 Window | 同 spec 函数组、分组键、排序、ROWS/RANGE/GROUPS 帧/排除、导航/default 模板、输出映射；1 输入、1 输出 | 同窗口分组完整 Clustered+组内排序，无分组为 Single；输出保持行袋并附加窗口值 | 每个完整窗口域执行原生模板；多 spec 可明确串联节点，不能错误共享排序/帧；保留 peer、空帧、导航越界和求值边界，不推断结果已全局有序 |
| O24 RangeBounds | 排序/类型合同、桶数、确定的边界算法与空/全相等/NULL 策略；1 数据输入、1 边界输出 | Complete+Single，输出标记为边界元数据，不是业务行袋 | 通过原生/受控边界工厂产生绑定本次 Plan/Revision 的 BoundsId；参数只写“自动采样”而无算法合同不能 Prepared；不要求首期实现采样或均衡算法 |
| O25 RangeRoute | BoundsId、排序合同、bucket 输出隐藏槽和等值边界归属；数据+边界 2 输入、1 数据输出 | 数据 PerPartition；所有 Task 使用同一完整边界；每行且仅一 bucket | O24→边界广播→O25→Range Exchange→Local Sort；NULL/边界重复需唯一归属，隐藏桶号不能暴露为业务列。缺少相同边界证据拒绝 |

Top-N 的 GlobalFinal 约束作用于它自己的完整输入域：单 Task、单完整 Gather/Single Narrow 输入；不要求它是查询末端，也不禁止其结果继续进入 Join 或其他 Exchange。固定 Spark v4.0.1 的 [limit.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 中 `TakeOrderedAndProjectExec.doExecute/outputPartitioning` 将 Top-N 汇成 SinglePartition，后继分布由 [EnsureRequirements.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 按消费者要求补齐；已读取 [TakeOrderedAndProjectSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/TakeOrderedAndProjectSuite.scala) 的空/单/多分区、非根节点和投影对照，并核对实现中的 offset 处理；未运行上游测试。cspark 继续使用自有 Stage/Task 与 DuckDB 片段，不引入 Spark JVM 或改动局部候选算法。`native_physical_pipeline` 验证两个子查询 Top-N 接 LEFT/INNER JOIN 的真实结果，并保留多 Task 和分区输入的拒绝反例；PG 正式入口由 resident 场景观察。

Range 算法是 O24 参数合同的一部分：只登记 `ExistingNativeRangeV1`，绑定当前固定 `range.cpp::execute_bucket` 工厂身份及 `split.cpp` 的完整域 min/max 图构造，不新设采样算法。参数包括单键完整类型、min/max 元数据、N、descending、nulls_first；N=1 全入桶 0，NULL 按 nulls_first 进入首/尾桶。数值/时间和文本/UUID/BLOB 路由必须沿该固定工厂实际语义，含浮点转换、共同前缀及非有限值分支，不能误称精确整数边界或保证均衡。空业务域无路由行，全相等非 NULL 的基础比例为 0（降序反转为 1）；桶选择有上下界限制。BoundsId 证明使用同次完整域和同一工厂，不仅是 min/max 相同。类型/多键或比较域超出已固定工厂合同就拒绝；新增算法须另行定义参数、同值归属和单调性条件。该条是已有机制的描述归属，不是本次运行证明或新增 Range 实现。

#### 3.6.5 交换、共享与完整域区域

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O06 Exchange | ExchangeSpec；1 数据输入、1 数据输出；Range 另有显式 BoundsId 证据 | Hash→确定键/Hash/桶布局；Gather→完整 Single；Broadcast→带模式的完整复制；Range→共用边界/桶序。所有交换默认无局部顺序 | 生产/消费依赖和读集合显式生成；交换不是必须独立一个计算 Task。Range 的边界依赖作为控制/元数据依赖，不凭文件名证明相同 |
| O26 SharedBoundary | SharedId、完整生产域、求值/发布合同；1 输入、1 共享输出 | 不增加分布保证；选定 Single/Hash 等原布局，物化后不自动保序 | 明确一次生产、多次消费；不因消费者 LIMIT 缩短生产域；控制其发布但不另选有效 Attempt |
| O27 SharedRead | SharedId/生产 OutputRef、消费 occurrence、列槽重映射；1 共享依赖、1 输出 | 读取约定生产域及布局；布局变化须显式 Exchange；不自发复用其他同名 CTE | 多引用每次消费次数保留；无法解析或递归引用拒绝；多个别名不改变共享生产次数 |
| O28 SingleRegion | 白名单语义原因、区域类型、所有外部输入/值映射；0..N 输入、1 输出 | 每个业务输入 Complete+Single，输出 Single；无源常量可为 0 输入 | 保留不可切分的局部闭合区域，如已标明求值边界；不能用“其他所有算子”包住整条分布式查询，也不能调用旧 split/Stage 编译器 |

O26/O27 是计算共享而非 Catalog 中间表；SharedRead 的生产引用构成拓扑依赖，不新增任意查找的运行时共享缓存。O28 白名单原因只允许 `SourceFree / ClosedEvaluation / ClosedNativeRegion`，其中 ClosedNativeRegion 必须附目录中涉及语义族、封闭必要性及不得跨越的边界；可直接表达的首批 Join/聚合不能用它绕过目录。

#### 3.6.6 参数总表、角色和排除范围

除第 3.4 节外，目录要求以下 owned 参数族：`EmptySpec`、`ValuesSpec`、`GeneratorSpec`、`LocalRegionSpec`、`ClosedSubquerySpec`、`AggregateStateSignature`、`GroupingSetsSpec`、`DistinctSpec`、`SetSpec`、`WindowSpec`、`BoundsSpec`、`RouteSpec`、`SharedSpec`、`SingleRegionSpec`。其中表达式和窗口帧的原生对象仍归 Region；公共值存已绑定的键、模式、类型、角色与边界摘要，并在编码时和模板重验，不复制全部 DuckDB AST。

节点目录只维护 kind、名称和输入元数，不保存另一份静态“已接通”能力表。构建、合同验证、展开/编码和运行证据分别核对：Prepared 的门槛是本次实际图通过对应构造与校验，后续展开和编码仍须通过各自节点实现；未接通的实际操作显式拒绝，不能从 enum 或目录项推断运行可用。已验证能力与范围由实现表及专项证据说明。

本目录不新增流处理/递归 CTE、一般跨节点 Apply、一般 UDF/UDAF 注册执行或 Distributed SortMergeJoin 算法。DuckDB 局部选择 Merge/NestedLoop/Hash 不等于 cspark 已支持相应跨节点物理实现。写入候选由根 ResultContract/既有写入组合交接，Catalog 提交、DDL、Portal 和游标不是本计算图的新物理算子；若以后改变这些职责需单独设计。

### 3.7 现有语义族到目录的覆盖

| 当前名称/语义 | 物理描述归属 | 不得遗漏的区别 |
|---|---|---|
| Input、Filter、Project、标量表达式 | 输入端口 / O01 / O05 | Input 不是来源解析，列槽重复与计算值身份分开 |
| Inner/Outer/Semi/Anti、NestedLoop、Cross | O07/O08/O09 的实现选择及 JoinType | Join 语义与分布策略分开；NOT IN/Mark 的三值规则不混为 Anti |
| Scalar/Mark/Single/Delim 子查询 | O10，必要时 O28 的明确封闭求值区域 | 去关联归 DuckDB，不重新实现一般 Analyzer/Apply |
| Aggregate、GroupingSets、聚合状态 | O11～O15 | 状态、final 值、grouping 生成 NULL 和重复 set occurrence 分开 |
| UnionAll、Intersect/Except、DISTINCT、DISTINCT ON | O16～O19 / O20 | 行袋次数、NULL-safe 等价和排序选行不能合并为一个去重模式 |
| Sort、PartitionSort、LocalTopK、Limit | O20～O22 | 局部/全局/候选角色显式，offset 只在最终域应用 |
| WindowAggregate/Rank/Rows/Range/RowNumber 等 | O23 的函数模板与帧参数 | 每函数不新增分布式类；排序 spec、帧、导航需求仍完整 |
| Empty、Values、IntegerSeries、ProjectSet | O02～O04 | 固定常量域与逐 seed 行展开不同，ordinality 不证明查询顺序 |
| Hash/Broadcast/Gather/Range、范围辅助 | O06/O24/O25 | 算法/边界/桶域和物化位置不同 |
| 显式共享 CTE、完整域计算 | O26/O27/O28 | 共享发布边界与普通多引用不同，模板不能变成隐藏编译器 |

### 3.8 组合推演与模型闭合检查

以下是设计推演，未执行。与第 5.5 节首批样例一起审阅，不能因某个族只在后续接通就不定义它和其他概念的关系。

| 形状 | 完整物理组合 | 模型应说明的内容 |
|---|---|---|
| 分布式 Join 后 AVG | 两侧 O06(Hash)→O07→O12→O06(Hash/Gather)→O14；首批可用 O11 替代整段状态拆分 | group 值、state 角色、final 输出列槽分别映射，不拿 AVG 标量做合并 |
| 分区窗口后全局 LIMIT | O06(Hash window key)→O20(Local)→O23→O06(Gather)→O20(Global 若 SQL 要求)→O22 | 窗口组顺序不自动成为结果顺序；不能提前裁掉窗口域 |
| 同一共享 CTE 被 JOIN 两次 | producer→O26；两个 O27 消费 occurrence→各自所需 O06→O07 | 一次生产、两份消费映射；图是 DAG、多个输出列槽可引用同值，但行袋次数不消失 |
| UNION DISTINCT | O18→O06(完整等价域 Hash 或 Gather)→O16 | 父分支分区重新编号、重复消费保留；不能继承第一分支 Hash/顺序 |
| DISTINCT ON + ORDER BY | O06(Gather)→O20→O17，再按根要求输出 | 去重键、选行顺序、公开列和最终排序合同分开 |
| 终端范围排序 | O24→边界广播→O25→O06(Range)→O20(Local)，根 ResultContract 声明桶序消费 | BoundsId 一致、业务流与元数据流区分、每行唯一归桶；结果服务未接桶序消费则改为显式 Gather+Sort 或拒绝 |

设计闭合要求：每个逻辑语义族均落到具体目录项或明确排除；每个物理输入可定位到关系/端口/值槽；每个布局要求有显式满足来源；每个 Stage/片段可追溯物理节点；共享和完整域区域不能保留未解释的外引用。它是文档与结构审查条件，不是本次必须恢复所有运行行为的条件。

### 3.9 节点类体系与 kind+variant 的取舍（确定决策）

**采用轻量节点类体系作为内存计划模型。** 以 Spark 的节点合同和替换子输入方式为主，参考固定 Velox 的 C++ 具体节点、类型化参数和 visitor；kind+variant 不作为本项目内存节点表示。该决定只改变计划表示，不新增优化器、执行算法或运行状态。O01～O28 的语义合同不因表示改变而删减。

#### 3.9.1 实际上游做法

- Spark 4.0.1 的 `SparkPlan` 是物理节点基类，提供输入分布/排序要求、输出分区保证及逻辑来源；叶/单输入/双输入辅助类型和具体 Exec 组织结构。`TreeNode.withNewChildren` 和 `transformUp` 支持以新节点替换子结构；并非所有字段完全不可变，但主要图改写使用复制/替换。SparkPlan 同时包含执行入口和运行环境，我们只采用计划侧合同，不复制这部分执行耦合。
- Velox 固定 commit `944677660a9a50974d3f10179b9540ab63bf3b42` 的 `PlanNode` 提供 ID、输出类型和只读 sources；具体 Join/聚合类拥有专属参数。`PlanNodeVisitor` 和节点 `accept` 做类型化访问。其节点常用 `shared_ptr<const PlanNode>` 连接，聚合用 Step 区分阶段；它不是 kind+variant 总表，也不能据此推断它提供 Spark 同样的通用 withNewChildren 框架。

版本、具名源码和已读测试见第 10 节。以下取舍是 cspark 针对这些来源的设计判断，不是两项目的性能结论。

#### 3.9.2 方案比较与适用边界

| 维度 | 具体节点类 | kind+variant 值节点 | 本项目的选择理由 |
|---|---|---|---|
| 参数不变量 | 具体构造器只接受对应 Spec，类固定 kind；局部不变量就近表达 | 使用单一 variant 并从 alternative 推导 kind 同样可类型安全；若独立保存 kind 则需防不一致 | 28 类合同和不同输入形状适合具体类组织，不以“variant 天生不安全”论证 |
| 遍历与准备 | 通用图遍历 + 虚接口/typed visitor；每类可提供纯要求/推导 | std::visit 对闭合集合可做穷尽访问，规则也可外置 | 两者都能实现；类体系更直接对应 Spark/Velox 的已读节点组织 |
| 改写与共享 | immutable 节点替换、受控重连；需要显式 clone/with_inputs | 值复制容易，但图引用/缓存/Region 身份仍需校验 | 采用 Spark 式替换，保留 cspark ID 图，不复制 Scala 反射或 Velox 指针所有权 |
| 扩充节点 | 新类、构造/clone、visitor overload 和注册；没有 visitor 门禁也可能遗漏 | 新 alternative 需要更新 variant、visitor、构造和编码；可编译期检测穷尽 | 两者都有维护成本；采用无默认成功分支的 visitor，不能声称继承自动穷尽 |
| 生命周期和性能 | 多态分配、虚调用和克隆实现成本 | variant 大小受最大 alternative 影响，visit/模板和拷贝也有成本 | 未基准，不宣称任何一方更快；本次按清晰合同和上游对照选择 |
| 编码 | 外部 encoder 将具体类转为 discriminator+字段；不序列化 vtable/指针 | 字段编码直接，但 variant index 不应当作稳定 wire tag | 不兼容旧 wire 也要明确本次 tag；两者与网络协议不是同一选择 |
| 执行边界 | 可把计划行为和执行行为分开，也可能误塞运行状态 | 同样可保持纯描述，也可能存入运行句柄 | 采用类不意味着照搬 Spark execute 或 DuckDB PhysicalOperator；两者都需遵守 I4/I9 |

本次不采用“双表示”：内存类图与另一份可变 variant 图互相同步。仅允许 encoder/decoder 使用临时字段记录；它们不拥有第二套策略或图。typed Spec 内部仍可使用小范围 enum/optional/variant 表达参数选择，禁止恢复一个覆盖全部节点的 NodePayload variant。

#### 3.9.3 基类、具体类与接口归属

```text
PhysicalNode（计划描述、只读公共字段、纯虚合同/clone/accept）
  ├─ LeafPhysicalNode → SourceNode / EmptyNode
  ├─ UnaryPhysicalNode → PartitionLocalNode / ExchangeNode /
  │   CompleteAggregateNode / PartialAggregateNode / MergeAggregateNode /
  │   FinalAggregateNode / GroupingSetsAggregateNode / DistinctNode /
  │   OrderedDistinctNode / SortNode / TopNNode / LimitNode / WindowNode /
  │   RangeBoundsNode / SharedBoundaryNode / SharedReadNode
  ├─ BinaryPhysicalNode → HashPartitionedJoinNode / BroadcastJoinNode /
  │   SingleJoinNode / SetOperationNode / RangeRouteNode
  └─ VariableInputPhysicalNode → ValuesNode / GeneratorNode /
      ClosedSubqueryNode / UnionAllNode / SingleRegionNode
```

四个辅助基类只复用输入数校验/访问，不引入深层算法继承和多重继承；Variable 的具体构造器再限制 0..1、1..N、2..N 等目录域。每个 O 编号一一对应同名 `*Node` final 类；四个聚合阶段保留四个具体类，共用状态签名/Spec 辅助函数而不另存可与类型冲突的可变阶段字段。该细分是 cspark 的目录选择，Velox 的单 AggregationNode+Step 只是对照，不宣称逐类复制。

公共字段由基类私有保存 `NodeId / InputPorts / Outputs / RegionRefs / LogicalProvenance`，派生类私有保存自己的 typed Spec，公开只读 accessor。统一类名后缀为 Node，不用 Exec 暗示它能直接运行。基类不提供 `params()` 返回全量 variant，也不允许 caller 设置 kind；例如 HashPartitionedJoinNode 构造器只接受 JoinSpec，其 `kind()` 以 final override 固定返回对应枚举。

```cpp
// 合同草图；只有声明，不是已写入代码的实现。
using PhysicalNodePtr = std::unique_ptr<const PhysicalNode>;
class PhysicalNode {
public:
    virtual ~PhysicalNode() = default;
    virtual PhysicalNodeKind kind() const noexcept = 0;
    const InputPorts &inputs() const;
    const PhysicalOutputs &outputs() const;
    virtual InputRequirements required_inputs() const = 0;
    virtual PhysicalOutputProperties derive_output_properties(
        const ChildProperties &) const = 0;
    virtual void validate(const NodeValidationContext &) const = 0;
    virtual PhysicalNodePtr with_inputs(InputPorts) const = 0;
    virtual void accept(PhysicalNodeVisitor &, VisitContext &) const = 0;
};
```

`required_inputs/derive_output_properties/validate` 是公共计划层的纯合同计算，只读 owned 参数和传入的子属性；仅可使用固定 DuckDB 的类型值/完整性检查，不能访问 Catalog、DuckDB 连接/执行、网络、统计服务或 master 角色。Region/表达式语义证明仍由桥接提供。输出保证的最终证据只存 Prepared 图按 OutputRef 索引的准备结果，不同时存一份可变节点缓存；实现选择与 Exchange 插入仍由 master prepare/桥接构建负责，不隐藏进 accessor。

节点没有 `execute / doExecute / lower_to_tasks` 方法，不持有 FragmentFactory 或 master 上下文；lowering 由 master 的外部 `PhysicalLoweringVisitor` 完成，编码由桥接工厂完成。`PhysicalNodeVisitor` 在公共 plan 层只声明节点类型访问接口，I/O/Task 构造实现不反向进入 plan 库。

#### 3.9.4 图所有权与改写

保留唯一 ID 图：PhysicalPlan 的节点表拥有 `PhysicalNodeId → unique_ptr<const PhysicalNode>`，边仍只在 inputs 的 OutputRef 中，不再用 shared_ptr children 建立另一套连接。节点之间不拥有指针，DAG 多次消费和 SharedBoundary 仍沿显式端口合同表示。这是对 Spark 树和 Velox sources 指针组织的有意适配，满足已有多端口、关系 ID 和物化交接，不能称为逐行移植。

Draft 的“可变”指其拥有者可以替换节点表条目，不是开放节点 setter。`with_inputs` 返回同具体类的新节点并保留 typed Spec/来源；输入顺序、数量、列槽类型有变化时重验，不合格就拒绝，不能盲拷旧输出保证。改变输出或语义参数通过对应 typed factory 重建，分配新值并重做映射；与 Spec 关联的 Region 若不能匹配则由桥接显式派生新 Region。

拓扑更新作为一次 Draft 事务提交：新节点及所有受影响引用/输出映射准备齐全后替换，校验通过再封装 Prepared。节点 ID 可在同次准备的局部替换中保留，但 Prepared 的证据、RDD、片段不可跨修订沿用。图复制/变换必须保留共享节点一次、多条消费边；不套用未经处理的树 transform 复制共享生产。session 仍独立覆盖编码生命周期。

#### 3.9.5 visitor、编码与未接通节点

使用一份 O01～O28 目录维护 `O ID ↔ Node 类 ↔ 固定 kind ↔ typed Spec ↔ visitor overload ↔ 编码工厂` 对应。可用小型编译期目录减少重复声明，但不引入运行时插件注册系统。

执行相关 visitor 的每个 `visit(const XxxNode &, VisitContext &)` 必须声明；基类不提供泛化成功处理。未接通节点的派生处理显式返回 `physical_capability_unavailable`。新增目录项必须更新构造/prepare/具体化/lowering/encoder/decode 的覆盖表；纯虚接口有助于发现漏声明，不代表已经有对应正确行为。Explain 等非执行 visitor 可以有通用元信息打印，但不得被 lowering 复用为默认成功处理。

序列化使用固定 kind 和显式 owned 字段；不能写出 vtable、地址、RTTI 名字或 variant.index。decoder 的 switch 可以集中按 kind 调 typed constructor：switch 用于外部记录构造，不意味着回到总表 variant 模型。构造器先查局部形状/参数，图级 validate 再查引用、Schema、消费域和区域身份，prepare 再证明布局要求。所有声明完整与运行接通状态仍按第 3.6.6 节分开。

#### 3.9.6 交接与未来变更边界

W01 必须提交完整类声明、typed Spec、kind 对应和 visitor/clone/构造覆盖，包含未接通 28 类的拒绝路径；不能只改基类后继续把所有参数放在可变 map/variant 中。W03/W05 只能增加对应类的构造和外部访问实现，不自行改回另一套节点表示。

本决策以清晰合同和可对照的上游结构为依据，没有性能基准。若以后有实际编译时/内存/维护证据要改用纯 variant，需要重新比较并统一替换内存模型；不能在个别模块另建长期 variant 镜像。复杂优化器、通用 canonicalization 和任意复制规则不因选择类体系而自动进入本批。

## 4. 物理属性与输入输出合同

下表是目标结构合同，名称为设计名，不是已存在的 C++ API。它们作为 PhysicalPlan 节点的合同，应归并到现有 plan 值类型和 master 物理准备结果，避免与 NativeDistribution、RelationalProperties 长期并列维护三套事实。这里的 owned 描述可以是多态节点类，不要求所有公共模型都是 POD/variant 值结构。

| 设计结构 | 必需字段及语义 |
|---|---|
| `PhysicalValueRef` | 编译图内的输出关系/端口及稳定值 ID、完整类型、NULL 属性、比较语义标识。DuckDB ColumnBinding 与局部位置通过按区域保存的多项映射连接；显示名和可变树路径不是身份 |
| `PhysicalKey` | 有序值引用列表；直接字段或已物化隐藏表达式。表达式等价证明归桥接，公共结构不复制 DuckDB 表达式。不同类型转换、NULL 等价规则、collation 不得仅凭同名视为相同键 |
| `InputRequirement` | `Any / Single / Clustered / Broadcast / Ordered` 分布要求、键匹配模式、可选分区数、广播完整侧；另有局部排序要求和多输入共同分区组。`Any` 不等于保留属性，`Ordered` 不等于局部已排序 |
| `PartitioningGuarantee` | `Unknown / Single / Hash / Range / Replicated`，已知分区数、键、Hash 合同或 Range 边界证据、桶到消费分区的映射引用。Replicated 必须与广播消费模式绑定，不能当普通关系重复累加 |
| `OrderingGuarantee` | 有序键序列、ASC/DESC、NULL 顺序、比较语义；只声明分区内顺序。全局有序还要求相同 Range 边界、端点约定、分区消费顺序；Single 上局部有序可满足全局要求 |
| `PhysicalOutputProperties` | 每个输出端口的已选布局及有证据的替代保证集合、排序保证、字段映射与证据引用。多个候选是替代保证，不代表按多键共同 Hash；未知顺序不从 SQL 以外的算法偶然推导 |
| `PhysicalImplementation` | 选定实现、子输入要求、输出推导规则、原生区域 ID、聚合 complete/partial/merge/final 阶段、状态合同引用及决策理由。保留到逻辑节点的追溯，不携带 Worker/Attempt |
| `PhysicalEstimate` | 行数、字节、估计来源与未知状态，单独关联输出。可保留现有策略所需估计；首期不新增成本搜索，估计不能构造分区或资源保证 |
| `PropertyEvidence` | 本次编译/修订标识、输出端口、字段映射、规则及父证据引用；来源布局、Exchange 和选中物化边界分别标记。用于校验和 Explain，不是可跨重启复用的授权 |

第一版键匹配采用保守的完整匹配，以及显式证明的替代单键保证。后续可增加 Clustered 的子集键匹配，但必须独立定义同值聚集与共同分区规则：按 `k` Hash 可使 `(k,x)` 相同的行聚集，反向一般不成立；无分组键的全局聚合仍要求 Single。普通聚合、完整状态导出和状态合并按完整有序组键生成 Hash；Stage Exchange 与 Task 输出的 `key_fields` 保留整个元组，单键/Range 沿用 `key_field`，两者不能混用。执行计划 v17 和 Task v34 显式传输复合键，旧 Worker 不准入需要 v34 的 Task。Writer 按固定 DuckDB v2.0.0 的 `DataChunk::Hash` 顺序调用 `VectorOperations::Hash`/`CombineHash`，再对原始桶数做 unsigned modulo；Immediate/Buffered 共用同一分桶路径。NULL、NaN、宽数值和已登记 codec 继续服从固定引擎及既有类型合同，AQE 只合并现有桶读，不改变 Hash 元组或模数。Join 的单等式选键、Distinct/Window 的选键策略不在本次扩展中。

源码对照：Spark v4.0.1 `partitioning.scala` 的 `ClusteredDistribution.createPartitioning`、`areAllClusterKeysMatched` 和 `HashPartitioningLike.satisfies0`，`EnsureRequirements.scala` 及 `EnsureRequirementsSuite.scala` 中复合键/不兼容 Shuffle 场景；采用有序完整键、签名和分布兼容校验，不改用 Spark Murmur3。DuckDB v2.0.0 已读取 `data_chunk.cpp::Hash`、`vector_hash.cpp::Hash/CombineHash` 和 `hash_func.test`，采用其向量化元组 Hash；未运行上游测试。项目验证由 `task_protocol`、`partitioned_output`、`native_physical_contract`、`native_physical_pipeline` 覆盖传输、固定引擎分桶、篡改拒绝及多列/NULL/空输入聚合；远端性能观察仅限 Q67，不代表 TPC-DS 99 条回归。

Hash 合同包含固定引擎/算法版本、键顺序与类型域、NULL/NaN 等价规则及无符号桶映射。保留当前 DuckDB Hash 语义，不改成 Spark Murmur3。普通 Hash 布局的桶数与 Task 数分开；AQE 合并桶保留原 Hash 布局和桶集合，不能改写成对新 Task 数取模的 Hash。

Range 证据包含边界生产身份、键方向/NULL 规则及桶顺序；仅“桶数相同”不能证明相同 Range。属性引用不包含文件路径作为关系身份，实际读取位置在选中输出解析时取得。来源只有受验证的布局合同才能声明 Hash/Range；单个源文件或预计一行不能自动声明 Single。

### 4.1 满足、兼容与传播

统一提供三类纯判断：`satisfies(output, requirement)` 检查单输入；`compatible(inputs, group)` 检查共同分区；`derive(implementation, inputs)` 推导每个输出。返回满足/不满足及具体原因，损坏证据报错，不能伪装为普通不满足。

| 场景 | 规则 |
|---|---|
| 未知输入 | 可满足 Any，不能证明 Single/Hash/Range/排序；零行仍保留完整类型和算子语义 |
| Hash Join 两侧 | 核对等值条件两侧的值映射、Hash 合同、桶数和桶组对应；两个各自合法的 Clustered 输入仍需共同分区校验。不同键、类型、桶映射不能按相同 Task 编号配对 |
| Single 输入 | 完整域确实在唯一分区时可满足聚集要求；双侧 Single 可单 Task Join。一侧 Single、另一侧多分区不能直接逐分区 Join，须显式广播或交换 |
| 桶合并与复用 | M 桶合成 N 个读取组须有完整映射；既有 `bucket % N` 规则仅在 M 为 N 整数倍且 Hash 合同一致时可用。不能据桶数整除就推断计算等价 |
| Filter / Project | Filter 保留分区；Project 只经直接值映射传播，隐藏键仍在输出且身份一致才可用。排序仅在实际局部计算保序的证明下传播；不从逻辑 Filter/Project 名称推断 Worker 必然保序 |
| Join 输出 | Inner 可传播经证明的对应键；Semi/Anti 与外连接按保留侧分别定义，NULL 扩展侧不套用 Inner 规则。未迁移类型清除属性、显式选择已接通的完整域方案或报告能力未恢复；本次不要求保持全部旧语义支持 |
| 聚合 | complete/final 分组键满足聚集要求后才能分区内计算；输出只保留能映射到分组值的保证。partial 不承诺分组全局唯一；状态列与最终标量不可互换 |
| Union / 集合操作 | 不自动继承任一父 Hash/顺序；保留每次输入的行袋次数。需要完整 NULL/重复值语义的区域可作为 Single 区域保留 |
| Window / Sort / Limit | Window 要求分组聚集和组内排序；无分区窗口需完整域。Sort 只建立已执行范围内的顺序；LIMIT/OFFSET/TopN 保留全局消费和必要嵌套顺序，不能逐分区应用全局 offset |

插入 Exchange 后默认清除输入顺序，重新推导父输出；随后满足局部排序要求。Range Exchange 本身不声明桶内已排序。相同前缀排序是否满足由方向、NULL/比较语义和局部读取保证共同判断，不跨越未证明的物化读取保序边界。

## 5. 构建、校验与 lowering 顺序

首期采用确定性规则，由明确的固定规则选择目标实现，不做多候选全局成本搜索；不要求保留旧配置和全部策略。必须能够在不增加任何复杂优化规则的情况下产生完整 PhysicalPlan。

| 顺序 | 处理及产物 | 边界 |
|---|---|---|
| 0 | 固定来源与 DuckDB 关系规划，冻结结果/来源语义 | 权限、参数、类型、作用域、必要兼容求值及共享边界完整 |
| 1 | 逻辑节点/区域映射为具体物理节点 | 物理层集中选择 Join 分布/build 侧、聚合阶段、完整域/Range 等实现；使用选定的简单策略，不生成 Task |
| 2 | 自底向上满足输入分布与多输入兼容，插入显式 Exchange，再推导输出 | 未知时使用合法保守交换；键和字段变化使原证据失效 |
| 3 | 满足语义所需顺序、Limit 和共享发布合同，校验完整 PhysicalPlan | Exchange 后重新处理顺序；完整结果、聚合状态、能力和片段均可实现。未完成计划不能交给 lowering |
| 4 | RDD 具体化来源 Split、布局与父分区映射 | 只落实计划；若实际域与保证不符，返回物理层修复或报错，不在下层换策略 |
| 5 | Stage/Task 展开、合法窄依赖融合、片段编码 | Exchange/发布依赖形成边界；记录物理节点与任务映射，不凭 Join/阻塞名称另切 Stage |
| 6 | 最终计划/编码校验，交既有调度和 Worker 执行 | 输出和读取合同保持；Worker/Attempt 的选择归运行层 |

每次输入保证建立后才推导父节点，不能从尚未满足的布局生成假保证。正确性校验始终开启，不随优化选项关闭。布局具体化失败时，物理层仅对受影响位置增加保守 Exchange 或撤销不成立的满足决定，重新校验；相同问题再次出现即报契约错误，不能无限重试。准备应幂等，不重复插入交换或排序。编译期回退不适用于已 Submit 的未知执行结果，也不能回退到历史 SQL 规划路径。

### 5.1 不做复杂优化器仍需保留的逻辑

必须保留输入域、共同分区兼容、字段/类型、状态阶段和全局顺序的校验；这些属于正确性。可以先多做合法 Shuffle，不能因为“不优化”而少读输入。属性用于说明/验证已选执行方案，通用属性推理、自动消除 Exchange/Sort、自动复用和成本搜索不作为首期完成条件。

现有优化不要求同步迁移；不能接入目标结构的旧优化/AQE 路径可删除或暂时不接入，并登记到后续恢复清单。第一阶段不新增广播启发式、复用能力或 AQE 范围。未来可在 LogicalPlan→PhysicalPlan 或完整 PhysicalPlan 上增加可选优化 pass，但输出仍须经过同一校验和 lowering。

### 5.2 接口与调用顺序

公共 master 接口只使用 owned 值。以下为签名合同草案，辅助容器、错误载体和命名空间可按仓库约定实现，输入输出所有权及层间方向不得改变：

```cpp
// native_planning：不调用 master，不生成 ExecutionPlan。
NativePhysicalBuild build_native_physical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions &);
NativeTaskFragment encode_native_region(
    NativePlanningSession &, const FragmentRequest &);

// master/planning：使用 DuckDB 类型值，不持有原生算子/连接。
PreparedPhysicalPlan prepare_physical_plan(
    DraftPhysicalPlan, const PhysicalPreparationOptions &);
PartitionedPhysicalPlan lower_physical_partitions(
    const PreparedPhysicalPlan &, const SourceSplitProvider &);
LoweringResult lower_physical_stages(
    const PreparedPhysicalPlan &, const PartitionedPhysicalPlan &,
    const NativeFragmentFactory &);
```

`NativePhysicalBuild` 包含 Draft 图及独占 session；`NativeFragmentFactory` 是接收 owned FragmentRequest、返回 owned NativeTaskFragment 的回调。入口组合层在 `src/cli/sql_execution.cpp` 组织 build→prepare→partition→stage，回调借用当前 session 且不保存到运行层。当前 main 已删除 raw SQL 编译入口，只有 NativeQuery 进入物理链。原 `compile_native_query` 若保留名字，只能作为新链组合入口，不再在桥接内直接 lower Stage。

`SourceSplitProvider` 接收 SourceId 与固定范围，返回有确定分区 ID 的源分组；不能刷新 latest 或更改行袋。默认使用现有 `fixed_source_partitions`；旧独立扫描策略 helper 已删除。`PartitionedPhysicalPlan` 包含 PhysicalRDDGraph 和 `OutputRef→RDD 输出/分区` 映射；引用匹配相同 PlanId/Revision/Session。它是既有 RDD 模块中新链的派生值类型，不填造旧 RDDOperator 必填的 LocalPlan；旧类型删除归入口切换后的 W07。

`FragmentRequest` 必须包含 PlanId/Revision、已选节点与拓扑、RegionId 集合、逐入口 Source/Shuffle/Gather 绑定、值到片段位置映射、输出端口/Schema 和布局合同。工厂只做原生区域组合、字段重绑定、资格核验与编码；不能返回新物理方案、增加 Exchange 或决定 Task 数。不能组合的片段报错，不靠工厂调用旧 `lower_native_query` 修复。

### 5.3 lower 合同与保守行为

| 物理形状 | 分区具体化 | Stage/片段展开 |
|---|---|---|
| Source→PartitionLocal | Split 覆盖源范围和重复次数；空源显式 typed empty | 对每个合法源分区绑定局部区域。多文件读取保持完整域，不凭一个文件声明 Single |
| HashExchange→Join | 两侧采用同一已选 Hash/桶域；桶 i 读取左右所有生产分区的 i 桶 | 生产输出分桶；每个 Join Task 固定两侧端口，局部完整谓词由模板执行 |
| Gather→全局聚合/Sort/Limit | 唯一消费分区读取所有父分区，空输入仍有类型 | 只在完整域执行全局步骤；排序/limit 不下推为逐源文件裁剪 |
| HashExchange→complete 分组 | 每个组键同值的完整输入进入一个桶 | 单桶局部完整 DuckDB 聚合；不要求 partial 状态、自动消除第二次交换 |
| 窄依赖局部链 | 父子分区映射固定，禁止跨域复制/遗漏 | 公共 StagePlanner 可合并局部区域；FragmentRequest 显式列出组合，不能跨 Exchange/共享发布边界融合 |

初始首批不要求跨物理节点的 Exchange 复用、自动改分区数或数据倾斜拆分；当前已有 Exchange 的保守复用已作为独立规则接入，见[复用合同](../reference/optimizer-framework.md#exchange-复用候选证明)，不扩展改分区数或倾斜策略。不同合法路径的冗余交换仍允许存在。Narrow 不等于任意可融合，缺少原生组合能力时明确报告待恢复，不能临时引入另一套生产 SQL 生成链。

### 5.4 计划状态、错误与不变量

状态顺序为 `Draft → Prepared → Partitioned → Encoded`。不保留回到历史编译器的状态转换。Prepared 后禁止任意修改拓扑；需要修复输入布局时，在物理层生成新 Draft、重新 prepare，并废弃旧的 partition/fragment 映射。lowering 不能修改只读输入使其“刚好匹配”。

| 错误类别 | 示例 | 处理 |
|---|---|---|
| 能力未恢复 | Broadcast/窗口/codec 尚未接通 | 返回 `physical_capability_unavailable`，记录节点/阶段与恢复条目；不运行旧路径，不当空结果 |
| 图或绑定错误 | 悬空端口、错 session、Schema 不一致、节点类型/参数合同不符 | `invalid_physical_plan`；停止编译，不能降为 Gather 掩盖 |
| 具体化不成立 | 桶集合覆盖/共同分区与 Prepared 不符 | `physical_layout_mismatch`；拒绝或由物理准备进行一次有记录的保守修复 |
| 原生构造/编码异常 | 模板复制、Binder、序列化失败 | 保留原错误及阶段/RegionId 上下文；销毁本次编译产物 |

错误诊断不是新的 SQLSTATE/wire 兼容合同，入口可直接调整旧接口。运行时结果未知继续与编译期不支持区分，但其完整恢复行为可后续处理。

不变量编号用于交接审查：**I1** 所有新业务路径经过 PreparedPhysicalPlan；**I2** 唯一物理图；**I3** Task 构造无策略选择；**I4** 后端计划仅保存 DuckDB 类型值，不持有引擎连接/算子，frontend 协议闭包保持无 DuckDB；**I5** 完整字段/输入/输出映射；**I6** session 覆盖片段编码；**I7** 未恢复能力不隐式成功或回旧链；**I8** 首期不夹带复杂优化器；**I9** 编译计划与 Worker/Attempt 状态分离；**I10** O01～O28 全部有参数/校验/分派合同，定义完整与运行接通分开；**I11** 同值重复列槽、重复行袋和重复消费分别保留，不能按 ValueId/SourceId 去重；**I12** 节点用只读具体类/typed Spec，kind 固定、无总表 variant 镜像、外部 lowering 无默认成功路径。

### 5.5 首批确定性构建表与设计样例

`PhysicalBuildOptions` 首期只要求显式桶数 N（1～4096）和必要资源/来源配置，不提供 Auto/CBO 入口。优化后的 DuckDB 子节点顺序沿用内核结果，cspark 不重新搜索 Join 顺序。满足求值合同后优先匹配已支持具体算子；只有下述显式 Limit/CTE 需求域因不能安全切分而采用 ClosedEvaluation，不以整个查询封装 SingleRegion 作为通用后备。

| 逻辑输入 | 首批确定构建 | 不满足首批条件时 |
|---|---|---|
| 固定 Scan、分区内 Filter/Project | Source→PartitionLocal，保留模板表达式及值映射 | 来源或表达式桥接缺失明确拒绝，不生成业务 SQL 回退 |
| 普通 Inner 比较 Join | 按优化树条件顺序选择首个直接、同类型域、受支持的等值键，完整条件含 residual 保留；两侧 HashExchange(N)→HashPartitionedJoin | 无合法键或非 Inner 作为未恢复能力；不自动 Broadcast、不丢 residual、不隐式改为 Gather Join |
| 普通 complete GROUP BY | 选择首个具备 Hash 合同的直接分组值，HashExchange(N)→CompleteAggregate；其余分组键保留在模板 | 分组形状/类型未接通则拒绝，不临时猜测 partial 状态 |
| 全局无分组聚合 | Gather→CompleteAggregate；空输入语义由 DuckDB 模板实现 | 公共输出类型或模板缺失明确拒绝 |
| 普通结果 ORDER BY / LIMIT / OFFSET | Gather→Sort/Limit；原 TopN 可表达为全局排序+切片，非必要保留的优化形式 | 嵌套需求/帧/求值边界未覆盖则拒绝，不逐分区 offset |
| 无源/typed empty | 允许显式零输入 SingleRegion，固定唯一 Task 和公开 Schema | 工厂未支持该形状则拒绝，不冒充文件 Scan |
| 其余图/共享区域 | 不在首批默认构建范围 | 使用统一能力错误并登记恢复类，不能调用旧 finish/split 路径 |

以下是设计期推演，不是已运行的 DuckDB 计划快照。正式实现须将实际优化树的 ValueBinding 对应到这些形状，不能假定内核永远产生相同节点顺序或编号。

| 查询形状 | 预期物理图 | 向 Stage/Task 交接 |
|---|---|---|
| `SELECT k FROM a WHERE k > 0` | Source(a)→PartitionLocal(Filter/Project) | 每个源 Split 一个分区计算；没有为 Filter 添加 Shuffle |
| `SELECT a.k FROM a JOIN b ON a.k=b.k` | 两个 Source/局部链→两侧 HashExchange→HashPartitionedJoin→局部 Project | 左右生产阶段；Join 桶 i 的 Task 读两侧所有生产者的 i 桶；公开输出映射为 a.k 对应值 |
| 上述 Join 后 `GROUP BY a.k` | Join→新 HashExchange→CompleteAggregate | 首批允许第二次交换；不要求传播 Join Hash 来消除它，聚合 Task 消费完整组 |
| `SELECT SUM(v) FROM a` | Source/局部链→Gather→CompleteAggregate | 全部源分区进入唯一聚合 Task；不把各分区 SUM 的最终值直接相加 |
| `SELECT k FROM a ORDER BY k LIMIT 10 OFFSET 5` | Source/局部链→Gather→Sort→Limit | 唯一完整域消费者排序后裁剪；局部区域可融合，不能把 offset 分发到每个源 Task |

这些推演用于 W03/W04/W05 接口审阅，要求实现者说明每个公开输出/隐藏键/聚合值如何从模板映射到物理节点、RDD 和片段端口。只画出“有几个 Stage”不足以交接。

## 6. 现有代码收敛

| 现有位置 | 目标职责与退出条件 |
|---|---|
| `native_planning/query.cpp` compile/finish | 保留固定来源、DuckDB 关系规划和结果校验，调用 LogicalPlan→PhysicalPlan→lowering；不按算子形状直接选择 Stage 编译器 |
| `split.cpp`、`partial.cpp`、`range.cpp` | 将 Join 策略、聚合分解、全局顺序与区域选择迁入 PhysicalPlan 构建；局部树改写/状态/隐藏键作为桥接工厂；最终 Task 展开迁入公共 lowering |
| `distribution.cpp`、RelationalProperties/RelationalDecision | 合并重复要求/保证规则；原生桥接提供值映射，统一物理层做满足/共同兼容判断；保留独立安全校验，不再独立选策略 |
| `master/planning/dataset.cpp` | 基于同一物理图完成合同准备；复用/满足规则可后续恢复，首期不为保留它们建设过渡接口 |
| `master/planning/relational.cpp` | 原生入口不绕经旧关系优化图；不要求适配历史图，可直接删除旧生产链，不新增第二份计划权威 |
| `master/planning/rdd.cpp`、StagePlanner、`native_planning/stage.cpp` | 复用来源/依赖/任务展开设施，生产原生路径退出直接 Stage 构造；有界历史 fixture 不成为隐式后备链 |
| `fragment.cpp`、`task.cpp` | 保留固定 codec、原生区域封装和 Worker 输入重建，核验物理选择而不重选方案 |
| 原生 Inspector 与 master AQE | 旧 Join 算法 Inspector 不注入；组合后的分支/兼容输入组以显式桶区间修订驱动 coalesce；其他运行时算法改写仍待恢复 |
| Worker / Executor | 继续固定输入、LogicalPlanStatement 提交、批次与输出发布；不引入全局物理规划或跨进程 DuckDB PhysicalOperator |

owned 计划描述和结构校验归 `plan/`，物理决策与公共 lowering 归 master 规划，DuckDB 树遍历/改写/codec 归 `native_planning/`。入口层通过 owned 描述和回调组合，原生区域持有者必须覆盖构建和片段编码生命周期；异常和重复编译不能留下悬挂引用。公共 plan、frontend、transport 和调度不能引入 DuckDB 内部类型，桥接不反向链接 master 角色。实施时核对[模块归属](../reference/modules.md)和 include/CMake 边界。

编译期 PhysicalPlan 与任务传输仍是不同职责，但内部图和 Task 协议可以直接按目标接口修改。无需保留历史编码 reader、旧版本兼容、旧配置映射或版本协商。需要怎样表示新节点由目标结构决定，不以旧协议限制反向扭曲模型；后续部署、兼容及恢复另行处理。

## 7. 架构切换实施顺序与交接

以下顺序用于拆解架构实现，不要求每阶段保持系统可运行。每个行为只有一个物理决策所有者；直接按目标接口修改上下游，删除旧分支，不维护兼容路由或失败后备链。

| 阶段 | 范围 | 架构完成门槛 |
|---|---|---|
| P0 全目录模型与合同 | 先冻结概念、O01～O28 合同和第 3.9 节类体系决策，再定义全量具体类、接口与 typed visitor | 概念无歧义、全部族有归属、组合推演闭合；未接通 kind 有显式拒绝；不得只定义首批节点 |
| P1 主链切换 | Source/PartitionLocal/普通 Join 经过 PhysicalPlan，再展开 Stage/Task 和局部片段 | 代码主链只走新分层，物理选择不再隐含于 Task 构造；无需以真实 Worker 运行作为本阶段门槛 |
| P2 逐类接通 | 在 P0 已定义的完整目录上接通首批聚合/顺序等构建与展开，复杂族可继续未恢复 | 接通不重新发明基础字段；目录项状态独立登记，未恢复节点不能藏入旧编译器 |
| P3 收敛与交接 | 删除重复物理决策和旧生产链，直接调整内部协议；交付能力恢复清单 | 接口与代码归属一致、无长期双路径；不以旧 reader、混版本、现有优化/AQE、测试通过或全部查询可用为门槛 |

每项交接记录旧决策位置、新所有者、旧分支是否删除、实现/未实现状态及剩余恢复事项。未恢复能力列明节点或交互、当前缺口和所属接口即可，不要求先实现兼容或补测试才交接。对架构内仍未确定的核心接口应在实施前解决，不能把“后续恢复”变成重新决定主分层。

后续独立事项负责 SQL 行为恢复、协议/部署整理、优化/AQE/恢复机制和相应测试验收；本设计只记录恢复边界，不创建或启动其他聊天任务。

### 7.1 可交接工作包

本表是后续实施任务，不是已完成记录。工作包负责人的名字在实际分配时填写；ownership 按文件/职责确定，跨包共享接口以 W01 合同为准，不要求在此阶段保持可运行。工期为单人净实现量的初步区间，不含后续行为恢复/测试，不构成运行交付承诺。

| 包 | 依赖 / 负责范围 | 必交产物与结构完成标准 | 估算 |
|---|---|---|---|
| W00 概念/全目录/表示决策 | 无；本文第 2.2～2.3、3.6～3.9、10 节 | 固定 Spark/Velox 源码；比较类体系/variant，明确基类、typed Spec、所有权、clone 和外部 visitor；文档已补，尚未实现；审阅后进入 W01 | 本次设计产物 |
| W01 全目录模型定义（代码已定义，未编译/测试） | W00；`plan/dataset.hpp` 演进及 `plan/physical_plan.hpp` 目标值头、相应图校验实现 | 一次定义全部 28 个 final Node/typed Spec、辅助基类、固定 kind、with_inputs 和 visitor overload；节点表唯一拥有，建立图级校验和 Draft/Prepared 边界；覆盖 I2/I4/I10～I12，未接通项显式拒绝 | 3～5 人日 |
| W02 原生会话与值映射（代码已定义，未编译/测试） | W01；`native_planning/fragment.*`、目标 `native_planning/physical.*` 与 query 构建 | 独占 session、RegionId/ValueId/列槽/ColumnBinding 多项映射、Source/PartitionLocal 区域工厂；未接通族的模板入口明确拒绝；I5/I6/I11 有静态调用说明；Region 注册不保存节点可变指针 | 2～4 人日 |
| W03 物理构建与准备 | W01、W02；桥接逻辑→物理构造器；`master/planning/dataset.cpp` 演进及目标 `physical.cpp` | 首批构造、纯属性合同、master prepare 和 typed 重绑定源码已写入；未构建/测试，未接执行；其余节点显式拒绝，不新增成本策略 | 3～5 人日 |
| W04 RDD 具体化 | W01、W03；`master/planning/rdd.cpp`、`plan/rdd.hpp` 及公共读取映射 | Prepared→Partitioned、固定出现次数覆盖、桶/父读取和来源映射源码已写入，未构建/测试；新链无重复策略，旧链退出归 W06/W07 | 2～3 人日 |
| W05 Stage 与片段编码 | W02、W04；`master/planning/compute_graph.cpp`、`native_planning/task.*`、片段工厂 | 首批独立区域 Stage/Exchange map 展开、编码/重绑定/来源 trace 源码已写入；其余 overload 明确拒绝；未构建/测试，窄链融合尚未恢复 | 3～5 人日 |
| W06 唯一入口切换 | W03～W05；`cli/sql_execution.*`、原生 Query/raw SQL 调用点及组合层 | 普通 NativeQuery 入口源码已统一，末端公开 Schema 接入，优化器为空；未构建/测试 | 1～2 人日 |
| W07 旧链退出与协议清理 | W06；`split.cpp`、`stage.cpp`、旧自有规划/reader/codec 生产消费者及 CMake | 已删除原生直接 Stage、旧属性满足/复用选择，断开 CLI native AQE 注入；独立历史/表操作基础仍保留；未构建/测试 | 2～4 人日 |
| W08 结构审查与交接 | W01～W07；文档/源码归属/恢复清单 | 按 I1～I12 和 O01～O28 逐项审阅参数/构建/展开/状态；检查复杂组合是否仍符合概念合同；无需测试或运行贯通 | 1～2 人日 |

定义全目录后的净实现量初估约 **17～30 人日**，用于本次缩减后的架构切换；不是之前“完整保能力迁移与验收”估算的简单折扣。原生模板组合和旧链消费者数量是主要不确定项。工作包仍可缩减具体能力，但不能以空接口/未决策略节点代替架构闭合。

关键路径为 `W00 概念/全目录/类体系决策 → W01 全量类模型定义 → W02 → W03 → W04 → W05 → W06 → W07 → W08`。当前不分派子代理或创建其他聊天。以后多人实施时，先冻结接口再切分 ownership；W02/W03 对原生构造文件、W04/W05 对 RDD/Stage 共享头的修改必须按依赖交接，不把有依赖的接口变更当成独立并行工作。

### 7.1.1 全目录定义门槛与可交接表

W00/W01 的退出标准是全部概念和目录定义完整，而不是所有节点都能运行。每个节点使用固定交接行：`O 编号 / 具体 final 类与固定 kind / typed Spec / with_inputs / visitor overload / 输入端口与域 / 输出列槽与值映射 / 分布和顺序要求 / 允许保证 / Region 入口 / lowering 分派 / 未接通错误 / contract、builder、lowering、runtime 四维状态 / 负责包`。缺失任一合同字段视为定义未完成，未运行不视为合同缺失。不得以通用 NodePayload 或 switch 默认分支代替具体类/visitor 的目录覆盖。

当前运行构建和代表验证范围见[实现边界](#当前实现与验证边界)。O28 继续要求白名单和区域审核，不能以 Single 支持一切代替其他目录项。任何参数范围和缺口都须分别报告，不能将具名代表场景通过写成整个 SQL 组合域已恢复。

### 单输入 Shuffle coalesce 的物理读取修订

初始 PreparedPhysicalPlan 的计算、Schema、Hash 算法及输出桶数保持固定。当前新编译在窄链和 Union 组合结束后，统一从实际片段和输入图推导 `PhysicalShuffleReadGroup`；每组记录参与端口/Exchange/read_group、Task 身份、原桶数和连续边界。旧 v14 `physical_read` 只保留编码与独立合同兼容，普通 SQL 使用 v16 分支读取组。完整设计见[可组合合同](#可组合的计算身份与-shuffle-读取修订)。

兼容组的所有 Shuffle 输入必须有相同桶归属；完整广播 build 不参与桶合并。相同计算变体、独立 Union 分支分别分组，完整覆盖各自原桶域；有后继输出 Exchange 不再作为拒绝理由。当前实际准入 RowLocal、HashAggregate/PartialAggregate、HashDistinct/HashWindow、无输出 lineage 的普通 HashJoin，以及 BroadcastJoin/MapPipeline；仍需实际端口、完整桶和计算合同成立。Top-N/Range、输出 lineage、非 Shuffle 分区输入、表输出和无法证明的消费域保守跳过。当前兼容组使用至多两个 Shuffle 生产者快照，符合现有可合并一元/二元计算前沿；不等于任意多输入/混合 skew 重规划。

Coordinator 在全部依赖就绪且消费者未启动时，按独立组的完整物化逐次修订；多输入兼容组汇总双方实际字节，共用桶区间。每轮候选经既有 AdaptivePlanState 重算，核对选中 Attempt、generation、原计划摘要和当前图，再安装未启动域。输出 Exchange 的桶布局不变，下游对合并生产者的引用去重；无 Exchange 的 Narrow 链仍须证明不会复制整个合并结果。计划快照比较覆盖 Task 变体、父分区身份、全部变体计算和读取组，不能以遗漏字段的比较授权安装。

大小策略适配 Spark v4.0.1 的 `CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads`、`ShufflePartitionsUtil.coalescePartitions`（无 skew）和 `AQEShuffleReadExec.partitionSpecs`：按实际字节连续装箱，小分区优先与较小邻居合并。沿用项目 64MiB 目标和 min(1MiB,target) 最小分区；尚不迁移 Spark defaultParallelism 分配策略。Parquet 空块含文件头，仍完整覆盖，不复制 Spark 对零字节块的省略。读取组编码/校验见[ExecutionPlan v16](../reference/protocols/execution-plan.md#编码格式与兼容)。

实际阅读 ReuseExchangeAndSubquerySuite 的重复 Join/CTE 引用、AdaptiveQueryExecSuite 的合并读取与 SPARK-42101 Union 独立合并断言；上游测试未运行。EXPLAIN 的 `shuffle_read_group`/`shuffle_read_skipped` 说明初始合同/拒绝原因；AQE advisory 的 coalesce candidate reason 区分选中、没有缩减/缺少协同来源、输入预算及未证明的消费域。诊断不授权共享或替代当前物化证明。安装仍是既有串行流程，不新增原子回滚、master 重启接续或完整 Spark AQE 保证。

### 7.2 文件与旧决策退出清单

| 旧决策/入口 | 新所有者 | 退出要求 |
|---|---|---|
| `query.cpp::finish_query` 按图形选择 lower_* | W03 物理构建 + W06 入口 | finish 不再返回直接构造的阶段图 |
| `split.cpp::lower_native_query/aggregate/order` 选择并直接拼 Stage | W03 物理节点 + W04/W05 展开 | 分离可复用区域工厂，删除生产直接 Stage 分支；保留函数名也不得保留旧行为 |
| `distribution.cpp::native_distribution_requirements/native_partitioned_group_key` 与 Dataset 双重满足判断 | W02 值适配 + W03 唯一合同准备 | 无两套相互独立的满足/策略权威；独立结构校验可保留 |
| `stage.cpp::native_hash_join_stages` | W04/W05 | 普通生产调用退出，不能在某些 Join 形状下继续绕过物理图 |
| `dataset.cpp::prepare_dataset_physical/prepare_exchange_reuse` | W03 唯一 prepare | 替换旧图依赖；复用未恢复可删除入口，不为其保存旧图 |
| 旧 `plan_rdds` / `compile_rdd_graph` | physical_rdd.cpp / physical_stages.cpp | 旧图模型与编译器已删除；只展开 Prepared 的显式物理布局 |
| `compile_native_query` 直接产 ExecutionPlan | W02 构建接口 + W06 组合入口 | 统一委托新链或删除旧签名，raw SQL 不能成为另一条分布式路径 |
| 原生 AQE Inspector/任务图改写入口 | 旧 Join 算法 Inspector 保持断开；coalesce 使用显式分支/兼容输入读取修订 | lowering 固定消费节点和原 Hash 桶域，运行时先生成连续桶边界，再展开 Task；不重新选择 Join 算法 |

退出依据必须包含调用方，不以“某文件已删除”代替全部生产路径已切换。保留与物理规划无关的元信息绑定、事务和来源解析职责，不按函数名批量删除整个模块。接口可以破坏兼容，但不能误把源解析或最终写入组合当作旧优化器。

### 7.3 交接材料与审查方式

每个包使用以下固定字段更新本节或交付说明，避免只写“已重构”：`包号/代码提交或未提交差异 → 修改文件与决策 → 提供/消费接口 → 已删除旧调用点 → I1～I12 对照 → 未完成/恢复项 → 构建与测试实际状态`。提交不是自动授权；是否提交按实施时用户指令。

接收方按提供接口和数据字段审阅代码，重点检查是否有另一条默认入口、下层策略分支、session 悬挂引用或未恢复能力静默回旧链。拒绝交接的结构条件包括：只有类定义而入口仍直出 Stage、同时维护两份物理图、FragmentFactory 内调用旧 lowering、以不透明 SingleRegion 隐藏另一套分布式编译器。缺少测试不拒绝本次架构交接，但必须如实标记“未验证”。

变更分三类：字段/接口局部调整但不改变数据权威可由负责包修改正文并通知消费者；涉及计划分层、DuckDB 依赖方向、物理决策权或首批能力范围必须先更新合同并讨论；新增复杂优化器、行为恢复和测试属于后续独立工作，不自动扩入本批。

### 7.4 后续能力恢复登记

以下是后续事项的初始边界，不是此次必须修完的缺陷或测试列表；尚未实现，不能标记已经退化。实施交接时按实际删改收窄，补具体消费者和当前表现。

| 恢复类 | 初始范围 | 与架构交接的接口 |
|---|---|---|
| R01 SQL/类型/错误行为 | 非首批 Join、复杂键、状态聚合、窗口/集合/子查询/CTE、全局有序交付 | 物理节点构造器、NativeRegion/ValueBinding、ResultContract |
| R02 优化与 AQE | 广播选择、partial/final、分区满足/复用、Range、coalesce/skew/运行时修订 | Prepared 图及显式修订，不恢复旧任务图策略权威 |
| R03 运行与写入交互 | Worker 能力/任务协议、取消、失效/重试、结果/表写入交接 | ExecutionPlan/NativeTaskFragment 与原运行层；不改变本次架构完成标准 |
| R04 验证与工具 | 编译问题、旧测试适配、计划断言、单机对照、多 Worker/故障、文档与诊断 | 测试范围另定；历史通过不外推新代码 |
| R05 兼容/部署 | 若未来需要旧保存计划读取或混版本升级，再独立决定 | 默认不恢复，不为可能需要预留兼容层 |

## 8. 后续执行、失败与生命周期的目标边界

本节定义恢复工作应遵守的最终职责，不要求本次恢复全部行为。PhysicalPlan 不持有可变 Worker/Attempt、当前物理位置或选中输出状态。源读取继续固定；任务与 Attempt 分开；Worker 成功仅产生候选，仍由 master 选择有效输出。阶段准备、编码、网络提交、任务成功、查询成功和结果消费是不同边界，沿[master](master.md)、[Worker](worker.md)及[分布式执行](distributed-execution.md)合同。

已物化选中边界参与修订时作为固定输入，保留 generation、Attempt 和原桶读取组证据。改变未执行部分策略须重新校验物理图、生成对应 Stage/Task，并沿原激活围栏安装；不能因为有 PhysicalPlan 就宣称安装已原子化或支持 master 重启接续。首期不扩展这些保证。

## 9. 架构审查与后续验证清单

此次架构交接以源代码和结构审查为准：物理决策全部有明确归属、Stage/Task 不重新选策略、被替代旧分支已删除、内部接口按目标统一。Explain/诊断设计应区分分布式与本地物理计划，并可记录节点到任务的映射；未实现或未验证部分明确列入交接，不要求完整诊断功能先恢复。

本次架构切换不要求新增或运行计算测试、网络贯通、故障矩阵和完整回归，也不把编译成功当成行为正确。构建是否执行及结果如实报告，不额外设为用户未要求的切换门槛。下面保留的是后续独立能力恢复工作的验证候选，不是此次实施任务或完成条件。

| 受影响行为 | 现有入口候选，实施前核对注册 | 关键场景 |
|---|---|---|
| 模型/属性/RDD | `dataset`、`bound_plan`、`native_fragment` | 图完整性、端口/字段、单边/双边布局、键/类型/Hash/桶数不符、幂等、完整输入覆盖 |
| 原生链路/Join | `native_fragment_codec`、`native_source_layout`、`native_plan`、`native_physical_pipeline`、`pg_native_query` | 跨 chunk、多 Worker、空输入/NULL/重复行、Hash/Broadcast 合法侧、未知/损坏片段拒绝 |
| 聚合/顺序/复杂区域 | `native_physical_pipeline`、`native_physical_contract`、`task_protocol` 与对应已注册 PG 专项 | 状态合并、全局排序/offset、窗口 peer/帧、共享次数、集合行袋、现有错误边界 |
| 已启用复用/AQE与恢复 | `native_adaptive`、`dataset` 的变换合同，按当前实际接通的运行行为选择 `scheduler_retry` / `network_cluster` 场景 | 值合同与选中输出/generation 固定、实际运行中 FetchFailed/取消/迟到事件；不将退役直接 Stage 的激活测试算作新 PP 已接通 AQE |
| 编码/依赖/文档 | 相关 codec、`module_boundaries`、`documentation` | 历史 reader、未知版本拒绝、区域生命周期、无反向依赖、目标与现状区分 |

新增计划断言应观察具体物理节点、Exchange、阶段/字段映射及下层不重选策略；结果检查保留行袋、类型、顺序和错误边界。复用优化需要单独观察实际生产次数/读映射；无 ORDER BY 的顺序不要求一致。DuckDB 是已采用计算语义的 oracle，PG 兼容例外依现有合同，Spark 是机制与反例参考。

后续启动测试恢复时，准备、注册和运行继续经 `python3 scripts/run_tests.py`，按[测试规则](../testing/README.md#1-选择规则)另选范围；不预先要求架构切换跑一轮完整回归。此次文档更新只做 documentation、内容和 diff 检查，不构建或运行引擎。已通过的历史测试只能说明原制品，不能证明新架构正确。

## 10. 开源依据与保留差异

本方案静态读取 Spark **v4.0.1** 官方源码相关片段；仓库登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，本次未独立校验 tag 与 commit 的对应关系。固定网页标签用于本次设计对照，实现前应按仓库固定来源核验。

| 已读取源码/测试 | 采用的机制 | 保留的差异 |
|---|---|---|
| [partitioning.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala)：Distribution、Partitioning.satisfies、HashShuffleSpec/Coalesced 相关定义 | 要求与保证分离，满足与共同布局兼容分离；合并后保存原桶布局 | owned C++ 值与现有桶组协议；DuckDB Hash 而非 Spark Murmur3，不复制 Catalyst 表达式 |
| [EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)：ensureDistributionAndOrdering；[EnsureRequirementsSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala)：键顺序/重复键/子集和不兼容分区相关测试 | 自底向上补交换，协调多输入布局，再满足排序；借鉴负例 | 初期完整键和受证明单键，保留保守交换；不复制 Storage Partition Join、全部排序/表达式匹配或 Spark 分区数启发式 |
| [AggUtils.planAggregateWithoutDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) | partial 与 final 阶段及 final 输入聚集要求显式化 | 状态由 DuckDB EXPORT_STATE/combine/finalize，资格沿已有实现；未据此开放完整 DISTINCT 聚合 |
| [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala) | 规范化后只复用独立 Exchange/子查询边界，保存消费输出映射 | 原生值/来源/求值与布局需单独证明，不依赖 Spark canonicalized 对象，不新增输出权威 |

DuckDB 固定 **v2.0.0**，设计依据包含只读原工作区源码归档并核对 SHA-256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，与 `scripts/bootstrap_duckdb.py` 一致，未复用或修改其构建。实际读取 `src/planner/binder/statement/bind_logical_plan.cpp::Binder::Bind`、`src/execution/physical_plan_generator.cpp::ResolveAndPlan` 及 `src/include/duckdb/parser/statement/logical_plan_statement.hpp`：确认已绑定树接入、最大表索引状态、类型/列绑定到局部物理生成的顺序，且 statement 的 Copy/ToString 仍未实现。

另读取 `src/include/duckdb/execution/physical_plan_generator.hpp` 中 PhysicalPlan 的 arena/算子引用管理与 `src/include/duckdb/execution/physical_operator.hpp` 的状态、Source/Sink/Pipeline 接口，作为分布式描述与本地执行对象分离的依据。继续走 ClientContext 提交生命周期，不跨 Worker 传递物理算子对象；未据这些接口宣称跨进程物理算子重建不可能。

本次目录覆盖另静态核对 `protocol/local_plan.hpp::LocalNodeKind`、`plan/native_join.hpp`、`plan/dataset.hpp`、`plan/rdd.hpp`、`native_planning/split.cpp` 的完整域/CTE/集合/去重/窗口分支及 `native_planning/range.cpp::execute_bucket`。这些只说明本项目当前结构和需要表达的语义族，不证明新目录实现或上游全部机制迁移。

本次没有读取 DuckDB 全套优化器/聚合状态/序列化测试，也没有审计 Spark 完整 DAGScheduler、AQE 激活和恢复实现。架构实现前按实际机制核对原生 Copy/绑定/codec 生命周期、状态回调和排序/窗口/Range 源码；对应行为测试推迟到后续独立事项，能力恢复阶段按需补复用、AQE、QueryStage/分区读取及失败测试；旧图兼容不属于强制恢复范围。机制源码核对是对应实现的前置审计，测试缺口属于能力恢复事项，不作为“已经迁移 Spark 机制”的证据。


### 10.1 节点表示选型的固定源码证据

Spark 主参照继续为 **v4.0.1**；Velox 的辅助参照固定到 **`944677660a9a50974d3f10179b9540ab63bf3b42`**，由官方仓库 refs/heads/main 查询取得 SHA 后，改用该 SHA 的原始文件读取，以下链接均固定提交。未引入 Velox 依赖，未本地构建或运行任何上游测试。

| 实际读取的来源 | 所读机制/测试片段 | 采用与适配 |
|---|---|---|
| Spark [QueryPlan.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala)、[SparkPlan.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) | output、inputSet、outputOrdering、requiredChildDistribution/Ordering、outputPartitioning、逻辑来源、Unary/Binary/Leaf 类型及执行入口 | 采用节点输入输出与要求/保证合同；不引入 SparkSession、RDD execute、metrics 运行状态到 plan 类 |
| Spark [TreeNode.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala)、[ShuffledHashJoinExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) | withNewChildren 的输入数检查、mapChildren、transformUp 的子后父替换；具体 Join 的键/build/condition/children 参数 | 采用受控 with_inputs 和 typed 参数；ID DAG 需保留共享，不能直接照抄树遍历；不绑定本地 Hash 算法 |
| Spark [TreeNodeSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/TreeNodeSuite.scala)、[SparkPlanSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/SparkPlanSuite.scala) | withNewChildren 的惰性 children、copy/transform 标签传播；canonicalized plan 不能执行及未降低节点拒绝 | 作为克隆/来源/未决节点边界反例；不据此承诺完整 canonicalization 或移植整个规则框架 |
| Velox 固定提交的 [PlanNode.h](https://github.com/facebookincubator/velox/blob/944677660a9a50974d3f10179b9540ab63bf3b42/velox/core/PlanNode.h) | PlanNode 的虚析构、ID/outputType/sources/accept；AbstractJoinNode/HashJoinNode 参数和 NULL 模式；AggregationNode::Step；同文件 PlanNodeVisitor overload | 参考 C++ 只读基类/具体类、typed 参数及外部 visitor；cspark 使用 unique_ptr ID 节点表而非 shared_ptr children，保留多端口；不复制 Velox 表达式、folly 或执行器 |
| Velox 固定提交的 [PlanNodeTest.cpp](https://github.com/facebookincubator/velox/blob/944677660a9a50974d3f10179b9540ab63bf3b42/velox/core/tests/PlanNodeTest.cpp) | findFirstNode/findNodeById/is、重复排序键构造拒绝、NestedLoopJoin 输出类型错误、PartitionedOutput 参数反例、聚合阶段相关构造 | 作为构造/图访问/参数核验的设计依据；不将其字段名唯一性或拒绝重复排序键直接施加到 cspark SQL，后者仍需保留重复列槽和既有语义 |

核对结论：两上游实际采用节点类体系，因此类体系具有直接可参照的组织方式；这不证明 variant 不可行或继承性能更好。cspark 的 ID 图、Region/session、阶段派生与外部 lowering 是因既有职责作出的兼容适配。只读过上述相关片段，未审计 Velox 全套图序列化/执行 lowering 或 Spark 全部改写规则，没有测试/性能结论；后续实施仍按每个机制核对对应固定来源，测试运行可按已确认范围留到独立恢复事项。

### 10.2 W02 绑定与区域边界的源码依据

依赖保持固定 DuckDB v2.0.0，源码归档摘要沿上节。实际读取 `src/planner/binder/statement/bind_logical_plan.cpp::Binder::Bind`、`src/include/duckdb/planner/operator/logical_{get,filter,projection}.hpp`、`column_binding.hpp`、`optimizer/column_binding_replacer.hpp` 和 `src/optimizer/column_binding_replacer.cpp::ColumnBindingRewrite::ApplyToChild`：采用 root Binder 在复制树的最大表索引之后分配代理绑定、通过子 Binder 建立输入、同时修复表达式引用与 projection map 的机制。重复绑定只建立一条替换边，列槽与多项 Value 映射仍保留，避免把同值重复列错误当成多次不同重写。

本项目实际核对 `fragment.cpp` 的来源注册/Copy/校验、`query.cpp` 的 register_source/bind_sources/build_query、raw admission 和类型转换接口，静态读取 `tests/native_planning/source_layout_test.cpp` 及 `fragment_test.cpp` 的源布局/重复输入/投影映射相关场景。上游只读 `test/optimizer/common_subplan_projection_map.test`、`test/optimizer/projection_pullup_projection_map.test` 和具名 binder/重写源码相关片段；没有运行这些测试，也未审计整个优化器。

差异：DuckDB 提供绑定、复制与列映射修复，cspark 增加 session/RegionId/ValueId/端口身份及 Source/PartitionLocal 工厂；区域模板不运行、不输出 Shuffle，未接通形状和失败直接退出并销毁本次会话，没有计算重试、恢复或兼容迁移。本次遵守不构建、不测试的范围，仅作源码和 diff 审阅；源代码存在不代表这些接口已链接或经过运行验证。

### 10.3 W03 固定规则与关系工厂的源码依据

本包实际静态读取 Spark v4.0.1 `EnsureRequirements.scala::ensureDistributionAndOrdering` 的先分布后顺序及多输入布局协调片段、`EnsureRequirementsSuite.scala` 的不兼容 HashShuffleSpec/分区数场景，以及 `AggUtils.scala::planAggregateWithoutDistinct` 的 partial/final 组织。采用要求与保证分离、自底向上显式补交换后补排序的机制；首批布局由同一 JoinSpec 精确固定，不移植多候选布局搜索、表达式等价、分区数启发式或 Spark 聚合状态。complete 聚合是既定首批范围，与 Spark 两阶段聚合有明确差异。

DuckDB 仍固定 v2.0.0（归档摘要见本章前文）。实际读取 `logical_comparison_join.hpp`、`logical_aggregate.hpp`、`logical_order.hpp`、`logical_limit.hpp`、`logical_top_n.hpp`、`logical_dummy_scan.hpp`、`logical_empty_result.hpp`、`bound_result_modifier.hpp`、`bound_constant_expression.hpp`，复用 W02 的 Binder/ColumnBindingRewrite 区域切分；静态读取上游 `test/optimizer/topn/complex_top_n.test` 和 `issue_topn_window_elimination_cte_mixed_partition_types.test` 相关片段。本项目核对 `distribution.cpp` 的 Hash 类型资格、`dataset.cpp` 的既有属性满足路径及 `common/partition_rows.cpp` 的 uint64 模桶；没有调用旧分布要求推导或 Dataset 策略作为新图后备。

失败行为是构建或 prepare 抛出显式错误并销毁本次 owned 产物，不修改运行中查询；没有新增重试或恢复状态。未审计 Spark 完整聚合/排序/恢复机制，未运行任何上游或项目测试，未证明区域重绑定、Hash 布局或顺序的运行结果。

### 10.4 W04 分区依赖的源码依据

主参照为 Spark **v4.0.1**（登记 commit 与 tag 核验边界同本章前文）。实际读取官方 [Dependency.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Dependency.scala) 的 NarrowDependency/getParents、OneToOneDependency、ShuffleDependency；[ShuffledRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ShuffledRDD.scala) 的 getPartitions 和 compute 中单个 reduce 分区的读取；[ZippedPartitionsRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/ZippedPartitionsRDD.scala) 的等分区数检查与逐分区输入迭代。采用明确窄/宽依赖、固定 Shuffle 目的分区域和同号多输入消费；Hash 语义仍固定 DuckDB，并以 cspark 的物理 Exchange 节点为布局权威。只读了 ShuffleDependency 的运行注册/清理相关片段，没有移植注册回调、ShuffleManager、Fetcher、失败重试或恢复机制。

上游静态读取 [ZippedPartitionsSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/ZippedPartitionsSuite.scala) 的不同每分区行数但等分区数消费场景，以及 RDDSuite 的基本 map/filter、空 RDD 和 partitioner-aware union 相关片段；本包不恢复 Union。项目静态读取 `tests/master/dataset_test.cpp` 的固定源拆分/typed empty、RDD 输入覆盖拒绝和重复上游场景，核对旧 `master/planning/rdd.cpp`、`plan/dataset_graph.cpp`、`compute_graph.cpp` 的分区选择/读取调用链。没有执行测试。

差异：cspark 使用 owned ID/端口描述和 compact 父分区/桶读取规则，不移植 Scala RDD 对象、执行闭包或 Spark HashPartitioner。固定源默认整范围分区；未知总行数的文件不做 row-group 裁切。结构/身份/域不符或 provider 失败时终止派生，不修改 Prepared 或运行中查询；尚无 Stage、文件发布或故障恢复交接。本包只完成源码及 diff 审阅，未编译、未运行模块检查或测试，不宣称已具备 Spark RDD 执行能力。

### 10.5 W05 Stage 与编码的源码依据

Spark 仍固定 v4.0.1。实际读取官方 [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 getOrCreateShuffleMapStage、getMissingAncestorShuffleDependencies、getShuffleDependenciesAndResourceProfiles 和 createResultStage，以及 [ShuffleMapStage.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala) 的生产/可用性与缺失分区接口；静态读取 [DAGSchedulerSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的直接 Shuffle 父依赖、多输入窄/宽依赖和失效生产结果/迟到完成片段。采用共享祖先一次构建、Exchange map 输出与消费桶区分、输入域确定后展开任务的机制；本版主动保留每区域物化，不宣称等同 Spark 仅在 Shuffle 划分并流水化窄依赖的 Stage 算法。

DuckDB 固定 v2.0.0，归档摘要同前。沿固定 `Binder::Bind(LogicalPlanStatement)`、`ColumnBindingRewrite::ApplyToChild`、`BinarySerializer` 和已有 `serialize_native_fragment/native_task_fragment` 编码，保留原生输出类型/资格复核。实际静态核对归档的 bind_logical_plan.cpp、column_binding_replacer.cpp 相关函数和 binary_serializer.hpp 接口，以及项目 fragment.cpp/task.cpp 的 Copy/序列化/恢复/资格推导、native_planning/stage.cpp、master/compute_graph.cpp、typed_execution.cpp、protocol/task.cpp 的现有生成/读取/覆盖校验。静态读取 fragment_test.cpp 的源代理、序列化、Hash/全局片段相关场景，没有运行它们。

失败行为为请求身份/值槽/Schema/资格、端口预算或 Stage 覆盖不符时抛错，不返回部分 ExecutionPlan；已准备的物理/RDD 图不修改。session 编码串行，失败期间注册的私有代理随 session 释放；没有运行中任务或恢复动作。未迁移或审计 Spark 完整 DAGScheduler 调度/重试、MapOutputTracker、失效传播，也未取得 DuckDB 编码往返或任务执行证明。本次未构建、未运行测试或模块检查，只有源码和差异审阅。

### 10.6 W06/W07 源码核对与保留差异

本包属于入口组合/旧分派删除，不新增上游优化、Shuffle 或恢复机制；物理合同、分区与 Stage 的固定 Spark v4.0.1 / DuckDB v2.0.0 依据沿 10.3～10.5，不据此称已迁移 Spark 优化器。本轮实际核对 PG/CLI compiler 回调、query/raw_query 的 source binding→finish/lower、CMake 角色依赖、旧 Dataset 满足→RDD→Stage 复用调用链，以及 typed_execution/query_service/coordinator 对末端片段投影与结果收集的职责约束；保留已有 Worker 与结果服务权威，以末端片段签名适配公开列名。

没有运行上游或项目测试，也没有读取/实现新的 Spark optimizer batch 或成本策略。失败保持新链明确报错，不调用旧 lower 兜底；native Query v9 以前的模板、未接通形状、非缺省扫描策略/固定 Broadcast 和结果 Schema 缺口均须后续独立恢复。

### 10.7 算子族接通的补充源码依据

固定版本仍为 Spark v4.0.1 和上述校验摘要的 DuckDB v2.0.0。实际核对 Spark `UnionRDD.scala`/`RDDSuite.scala` 的联合域及重复父依赖，`WindowExecBase.scala` 的分布/排序要求，`BroadcastHashJoinExec.scala`/`BroadcastJoinSuite.scala` 的 build/probe 合法性，以及依赖先行的 DAGScheduler 片段。采用其消费域和任务展开约束，不移植 Scala 对象、成本策略、自动共享或恢复状态。Window 保守 Single、逐区域物化与 Spark 的分布/流水线实现有明确差异。

DuckDB 实际读取 logical_expression_get、logical_distinct、logical_set_operation、logical_window、LogicalJoin/AnyJoin/CTERef、plan_subquery、plan_get/plan_filter/plan_projection/plan_top_n、aggregate_export 的 export/combine/finalize 及现有状态封装和 Range 工厂；读取对应 projection map、union、distinct on、materialized CTE pruning、complex topn、combine/count/sum export-state 测试片段。复用绑定、原生局部语义、状态及固定路由，不增加私有状态格式或本地执行算法。未运行上游测试，也未审计完整排序/Join/window spill、Spark 调度恢复及完整优化器。失败为显式拒绝或原生错误，运行重试/选中输出权威保持既有实现。

### 10.8 Sort/Limit/Window 规格核验依据

其余计算族的补充依据为固定 DuckDB v2.0.0 `logical_comparison_join.hpp` 的 Join 类型与 conditions、`logical_aggregate.hpp` 的 groups/expressions、`logical_expression_get.hpp` 及 `physical_expression_scan.cpp::Execute/EvaluateExpressionInternal` 的逐 seed/模板行求值、`range.cpp::RangeFunctionBind/RangeFunctionBindData` 的 generate_series 端点/NULL/步长，以及 `logical_dummy_scan.cpp` 的单行 seed。实际读取 `test_join_is_not_distinct.test`、`test_aggregate_state_bind_data.cpp` 相关片段、`generate_series_null.test` 和 `generate_series_overflow.test`。本项目只冻结已有 PP 计算描述，继续让不可变 Region 与原生函数持有表达式和算法；不迁移上游调度、恢复或 generator fanout，不新增聚合/生成器算法。未运行上游测试，ordinality 执行与全部 VALUES 标量组合未完整审计。

固定 DuckDB v2.0.0，归档摘要同本章前文。实际读取 `bound_result_modifier.cpp` 的 BoundOrderByNode Copy/Equals、`serialize_logical_operator.cpp` 的 LogicalOrder/LogicalLimit/LogicalWindow 字段及 `bound_window_expression.cpp` 的窗口相等与序列化；另读 `test/sql/order/test_order_by.test` 的隐藏排序键和 Limit/Offset、`test/sql/window/test_rownumber_orderby.test` 的帧边界、`test_window_rows.test` 的 exclusion 场景。采用其排序表达式/方向/NULL、切片和完整窗口帧语义，统计信息不参与计算相等。

实际读取 Spark v4.0.1 `ValidateRequirements.scala` 的递归分布/顺序检查、`EnsureRequirements.scala` 的必要排序插入，以及 `PlannerSuite.scala` 的顺序前缀、同 ExprId 不同 qualifier 与不匹配反例。采用绑定语义与要求独立核验；本项目的 LP 区域/PP 双快照是 cspark 编译边界的适配，并非复制 Spark 同名机制。未运行上游测试，未审计完整排序/窗口 spill、优化器、AQE 或恢复机制。

### 10.9 输入读取合同的补充依据

实际读取固定 Spark v4.0.1 的 [BroadcastHashJoinExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) requiredChildDistribution、outputPartitioning 和 doExecute：build 需 Broadcast，streamed/probe 无特定分布要求，执行逐 probe 分区配完整 build。读取 [EnsureRequirements.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 的分布满足/必要交换插入，以及 [BroadcastJoinSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/BroadcastJoinSuite.scala) 的条件 Join 和固定 build side 相关测试片段。采用完整 build 与 probe 域不被隐式重选的语义；不迁移 Spark 内存 HashedRelation、分区属性扩展、调度或故障恢复。

本项目实际核对 PP properties/prepare、RDD domain/reads/replicated marker、Stage input 及 typed_execution 的覆盖、重复块、桶归属和 Exchange 身份校验。cspark 的 build 仍是选中输出的文件完整读取，由 Worker 内 DuckDB 完成 Join；已复制 probe 仅一个完整消费者是本项目逻辑单分区文件表示的适配。未运行上游测试，未核对全部 Spark Shuffle/取消/恢复机制。

### 10.10 表达式键物化的固定源码依据

实际读取本地固定 DuckDB v2.0.0 归档（摘要同本章前文）的 `plan_aggregate.cpp::ExtractAggregateExpressions`、`plan_distinct.cpp`、`plan_order.cpp`：采用输入投影、直接键引用和输出恢复；每个所需键 occurrence 独立，不添加 CSE。读取 `plan_window.cpp` 的分组/非易变 CSE、`physical_window.cpp` 的统一排序定义、`common/sort/hashed_sort.cpp` 的附加 payload 及 partition hash、`window_executor.cpp` 的 RANGE collection 注册与 `window_shared_expressions.cpp` 的非易变共享。因本项目跨物化边界使用列绑定，需显式修复 RANGE 端点 ORDER 操作数；未复制原生排序算法或扩大 Worker 协议。

实际读取上游 `test_group_on_expression.test`、`test_volatile_independence.test`、`remove_redundant_order_keys_side_effects.test`、`functions_that_error_are_not_reordered.test` 和 `window_expression_comparison.test` 的相关场景。采用只处理优化后保留键、守住条件/切片边界和易变独立性的约束；Distinct ON 的 ORDER 会复制到各 FIRST 聚合，提前共享易变键可能减少求值，因此对不能证明安全的易变 Window/Distinct 键保留拒绝。未运行上游测试，未审计完整 spill、UDF/所有表达式副作用或全部 Window 优化路径。

### 10.11 行域合同的固定源码依据

实际读取本地固定 DuckDB v2.0.0（归档摘要同前）的 `LogicalGet::GetAnyColumn/ResolveTypes`、`remove_unused_columns.cpp` 的基数载体保留及空聚合补 COUNT(*)、`logical_dummy_scan.hpp/.cpp` 与 `physical_dummy_scan.cpp`、`logical_empty_result.cpp` 与 `physical_empty_result.cpp`。采用零宽与基数分离、typed empty 零行、DummyScan 单行的语义，不把未知来源当空表。

另读 `physical_column_data_scan.cpp` 的零列 chunk cardinality、`data_chunk.cpp` 的零列 count，以及 `sql_export_values.cpp` 的每个真实零列行导出一列占位和零行 EmptyResult：采用内部载体这一兼容方式。cspark 用 RowWitness/常量投影适配现有非空文件 Schema，不复制 SQL 导出协议，不凭行袋相等推断任意 effectful/chunk-sensitive 重分块等价。读取 `empty_result_pullup.cpp` 对全局聚合及 Join 保留侧的区分；本轮不移植其优化规则。

实际读取测试 `test/sql/sql_export/zero_column_relations.test` 和 `test/sql/join/full_outer/test_zero_column_materialized_join.test`，覆盖跨 chunk、切片、集合、空输入和零列 Full Join 未匹配两侧。未运行上游测试，未审计完整恢复、全部零列来源、递归/一般零列 CTE 或所有有副作用函数。无外部输入闭合体的独立一次求值是现有 cspark Region/RDD 边界适配；没有新增调度、重试或状态权威。


无外部来源的查询根若包含已闭合子查询，先选择独立求值域，再处理其局部 CTE；不能先将 CTE 的 Dummy/VALUES 生产者拆成外部共享输入。无外部来源且自包含、无副作用/易变表达式的排序或窗口根使用 `SingleRegion(SourceFree, source_free_ordered)`，保留内部排序、peer 过滤及最终投影；片段编码重新验证家族、来源和绑定证明。这些区域只生成一个 Task，不依赖可选窄链组合，不改变有文件来源的分布规划。分析模板在生产编译入口明确拒绝执行。

补充读取固定 DuckDB 2.0.0 的 `physical_cte.cpp::BuildPipelines/Finalize`、`plan_window.cpp`、`plan_order.cpp`，以及 `materialized_cte_sibling_column_pruning.test`、`annotated_and_auto_materialized.test`、`test_rank.test`。采用原生 CTE producer/consumer 身份和窗口/排序语义，整个局部区域保持原生执行；不复制内核流水线、改变恢复权威或运行上游测试。

### 10.12 GroupingSets 与闭合区域的派生输入依据

Closed 冻结另实际读取固定 DuckDB v2.0.0 `plan_subquery.cpp` 的 scalar COUNT/FIRST/CASE error 和 MARK/SINGLE 构造，以及 `test_complex_correlated_subquery.test`。共享身份核对 `physical_cte.cpp` 的 consumer_idx、独立消费状态和共享 exchange 引用，以及 `annotated_and_auto_materialized.test`；只采用生产对象与消费 occurrence 分开的合同，保留 cspark 完成后文件物化，不引入上游流式交换或注销生命周期。Range 冻结沿本项目既有 ExistingNativeRangeV1 模板与第 10.7 节固定来源，不修改采样/路由算法。未运行上游测试，未重审完整 CTE finalize 或恢复。

固定 DuckDB v2.0.0 `pushdown_set_operation.cpp` 在 Union 中删除空 children，但保留单个存活 child 的 LogicalUnion；全部为空时另生成 LogicalEmptyResult。`plan_set_operation.cpp` 将当前 children 列表交给 PhysicalUnion。故 PP UnionAll 允许 1..N 个已保留输入，零输入仍拒绝；这是承接已优化 LP 的构造合同，不自行实现空分支裁剪规则，也不恢复已删除输入。

Union 逐分支/逐分区域沿固定 Spark v4.0.1 `UnionRDD.scala` 的 parentRddIndex/parentPartition 与重复 occurrence，以及 DuckDB v2.0.0 `physical_union.cpp` 的独立子 pipeline 汇合；读取 `test_full_outer_join_union.test` 的重复分支及自连接行袋反例。cspark 为保持现有单结果 Stage、完整文件 Schema 和逐分支选择，在同一 PP Union 节点的 Stage 展开中增加显式规范化片段，不迁移 Spark 调度器或 DuckDB pipeline 状态。未运行上游测试。

PartitionLocal 冻结校验另实际读取固定 DuckDB v2.0.0 `logical_filter.hpp`、`logical_projection.hpp` 与 `projection_pullup_projection_map.test`：Filter 的谓词及 projection_map、Projection 的表达式及独立输出绑定分别保留。cspark 不修改这些计算，只在已有区域快照中核对步骤类型、顺序和计算身份，按同一输入绑定规则允许 producer 重绑。未运行上游测试，未审计或迁移上游恢复机制。

共享读取身份另核对固定 DuckDB v2.0.0 `binder/tableref/bind_basetableref.cpp`：每次 CTE 引用通过 GenerateTableIndex 生成独立关系绑定；`logical_cteref.hpp::GetColumnBindings` 使用本次 table_index。读取 `test/sql/cte/materialized/test_materialized_cte.test` 的同读者重复投影、双读者笛卡尔积及顺序/Limit 场景。cspark 采用相同的引用身份区分，SharedBoundary 数据仍只生产一次；SharedRead 按 source ValueId→本次新 ValueId 建图，同次重复槽保留等价。输入 SlotBinding 仍指向共享生产者原值，不把读取身份修改为重算或第二份数据。未迁移上游 CTE streaming/fanout、取消或恢复机制，未运行上游测试。

去重/集合冻结核对实际读取同一版本 `logical_distinct.hpp`（distinct_type/targets/order_by）、`logical_set_operation.hpp`（operator type/setop_all），以及 `distinct_on_order_by.test`、`except_intersect_collation.test`。cspark 只校验 PP 选定语义与模板一致，继续由 DuckDB 执行比较、选行及集合算法；没有新增去重或集合优化规则。

实际读取固定 DuckDB v2.0.0 `logical_get.cpp` 的函数/绑定序列化、`bind_logical_plan.cpp` 的 Binder 表索引起点，以及 cspark 来源连接状态与替换测试；新增片段本地端口重绑复用这些函数与绑定约束，不改变 Worker wire、调度或恢复权威。分组输入另核对 `in_clause_rewriter.cpp`、`compressed_materialization/compress_aggregate.cpp`、`compress_string.cpp`、`compressed_materialization_utils.hpp` 与 `compressed_materialization_grouping_sets.test`。只适配既有优化后 LP，不导入相应优化规则，未运行上游测试。

实际读取固定 DuckDB v2.0.0 `grouping_sets_optimizer.cpp` 的 expansion、cascade、state CTE 与 finalize/UNION 重绑，`aggregate_rewrite_helper.cpp` 的易变键/参数提前物化及 ColumnBinding 替换，以及 `column_binding_replacer.cpp::ApplyToChild` 和 `test/optimizer/column_binding_rewrite.cpp`。读取 `grouping_sets_optimizer.test` 与 `multiple_empty_grouping_sets.test` 的重复集合、真实/合成 NULL、计算键、FILTER、空输入和展开分支；未运行上游测试。

cspark 保留 DuckDB 关系优化产生的内部状态、combine/finalize 及相关子查询基数守卫，只把经证明自包含的完整输入子图切出到已有 PP 工厂。逐条父子边界向上更新 binding 与 projection map，不按列名猜测。GroupingSets 键沿普通恒等投影/普通完整分组/内部 CTE 槽追踪，不跨合成 NULL 分组建立恒等关系；原始集合 occurrence 不去重。冻结模板编码同时核对输入端口、槽和 ValueId，公开结果依原始 binding 映射，隐藏排序字段不冒充公开分组输出。

普通 PP 切分不跨未知来源、外部相关引用、Delim 或不支持的中间类型；可能失败或易变表达式仅在完整消费域内切分，Limit/Join 等不传播完整需求证明。GroupingSets 保持一个完整输入，Union 输出成为这个输入的独立关系域，不把 Union 列错误等同于某个分支列。必要时预先选择有限的 `SingleRegion(ClosedNativeRegion, grouping_sets_input)`，整体保留输入子树中的表达式、内部类型和短路位置；边界输出必须是公共业务类型，未知节点、游离相关/CTE 依赖仍拒绝；标量基数守卫仅在完整私有输入域内与原子树一起保留，不单独抽出或提前执行。无法证明唯一输入时明确能力拒绝，不构造违反单输入合同的 GroupingSets。

Grouping 输入中的非相关大 IN 列表可按固定 DuckDB 改写保留局部 MARK Join 和 CHUNK_GET；集合/NULL 语义仍由原生区域执行，不将 MARK 拆出成跨任务状态。普通输入切分继续拒绝 SINGLE 与标量基数守卫；完整私有输入在自包含、完整消费和绑定证明齐备时保留原生 FIRST/COUNT/CASE/error 及 SINGLE。Delim、自由相关依赖和未闭合 CTE 作用域继续拒绝。原生分组压缩函数以 `CMUtils` 内置函数身份及精确字符串/整数签名证明原业务键来源；整数压缩还要求原整数域常量 min、直接列和严格缩窄 unsigned 结果。任何输出沿该压缩或其恒等别名传播的候选都不直接成为业务输入边界，压缩投影继续留在原生分组域。该证明与普通 ColumnBinding 恒等边分开，压缩 UHUGEINT 保留在模板内，不加入公共类型映射。

选定根 GroupingSets 构造前，由 `cte_scopes.hpp` 按 table-index、词法 owner 和全部 read occurrence 证明输入作用域。仅对无 state、无相关/递归、无易变/副作用且依赖可见的业务 producer，将原 owner 连同 producer 的 owned 节点移动到覆盖所有读取的完整 UnionAll 输入；目标可含已移动的业务 owner 外壳。原 owner 位置剥除，不复制 producer、不修改 CTE index、read table-index 或字段绑定。依赖 owner 内层先处理；Join/Limit 不作为透明边，域外消费者、producer 的不可见依赖或无完整目标时保持原树；归一化本身不是通用自由引用验证器，后续 Binder 与完整输入校验仍须拒绝未闭合读取。该步骤归分组输入绑定准备，不注册优化规则，不改变 CTE 的生产/停止模式或恢复权威。

固定 DuckDB v2.0.0 的 `plan_cte.cpp`、`LogicalMaterializedCTE/LogicalCTERef`、`CTEFilterPusher::FindCandidates` 和 `plan_subquery.cpp` 提供 owner/读取身份、STOP_WHEN_UNCONSUMED 与 scalar 守卫依据；实际读取 `test_materialized_cte.test` 中 MATERIALIZED+LIMIT 的后部错误不得触发反例，以及 `materialized_cte_sibling_column_pruning.test` 的作用域与独立字段保留。cspark 只适配有限完整输入的 owner 归属；不迁移上游 CTE exchange/fanout 或相关优化规则，未运行上游测试。

嵌套 grouping 的 export/combine/finalize 级联现在通过普通 SharedBoundary/SharedRead 和分布式聚合承接，不再选取旧 `grouping_sets_state` 完整 Single builder。当前合同与源码依据见[状态及内部宽整数](#内部宽整数与已展开-groupingsets)。source-free 子查询仍遵循既有独立一次求值合同；其他复杂 GroupingSets 的资格以实际优化后 LP、键和类型合同为准。

另读取 `remove_unused_columns.cpp::CTERefPruner`：原生剪列会更新 types/chunk_types 和绑定，但保留 bound_columns 标签。SharedRead 以压缩后的类型、比较合同及生产者槽校验，保留生产者内部标签，公开名称仍来自 ResultContract；不据标签长度拒绝合法读取。普通及闭合编码的重复 ValueId 优先按明确 source→target 槽保留 occurrence；缺少必要重复槽时拒绝，不用另一同 ValueId 槽顶替，唯一值仍允许已有子集/重排。正常 count-only CTE 剪列保留载体列，一般真正零列 CTE 元数据仍不在本轮支持范围。


2026-10-31 的片段端口与分组域修复以 `96c03bee` 加本轮工作区源码构建，`native_physical_contract`、`native_physical_pipeline` 与模块边界检查通过（`runs/test-runner/20261030T162821Z-b922a87f/report.json`）。新增合同覆盖 session 累计身份超过 128、真正 wire 超限拒绝、不同来源连接复用局部端口、Grouping 输入键与快照篡改、长 IN/MARK/NULL、Union 字符串压缩键、嵌套状态与独立外层 Window。相同生产制品的 `physical-closed-inputs` 16 场景及 `physical-boundary-contracts` 14 场景也通过（对应 `runs/test-runner/20261030T163139Z-e8ee22c7/report.json` 和 `runs/test-runner/20261030T163223Z-607162d2/report.json`），包含 NULL/空输入、切片和 scalar 多行预期错误；不把合同构造等同于 SQL 通过。

同一 SF 0.01 数据、macOS ARM64/Debug/双 Worker、AQE 关闭的 99 条原始 TPC-DS SQL 观测已完成（`runs/test-runner/20261030T162859Z-e4ef84c9/report.json`；逐查询及制品摘要见 `runs/tpcds-local-1hzyp3cl/observation/report.json`）。与修复前 66 条一致相比，现为 79 条结果一致，其中 56 条有数据、23 条为空；此前一致查询无回退。Q43/Q59 数值差异与 16 条 HUGEINT/UHUGEINT 拒绝仍留待类型工作；该观测时 Q14 的跨 CTE/标量输入尚未闭合，Q64 已越过编码限制但触发既有 20 秒查询超时，均未计为通过；Q14 的后续聚焦证据见下方。未修改查询文本、数据、超时或优化/AQE 策略来取得通过；没有大规模性能、物理多机、故障恢复或全部 SQL 能力的结论。

Q14 的后续修复基线为 `d144b55f` 加工作区改动：owner 作用域合同与物理 pipeline 检查通过（`runs/test-runner/20261030T232621Z-3801dd28/report.json`），包括 2/3 分支依赖 owner 的节点/读取身份不变、可失败 producer 仍保持原表达式、sequence/volatile 不搬移，以及 Join/Limit/未知 owner 负例。`physical-cte-inputs` 专项通过（`runs/test-runner/20261030T232704Z-31ff0818/report.json`）：7 个正常结果、1 个 scalar 多行预期错误，以及 1 个 Union 域外标量读取的预期能力拒绝；后者不算执行通过。已拥有的物化 CTE producer 只移动一次，私有分组状态 owner 不移动，没有新增类型转换或查询特判。

对受影响的全部 9 条含 ROLLUP/grouping sets 的原始 TPC-DS SQL 聚焦回归通过（`runs/test-runner/20261030T232802Z-ae6d5b9b/report.json`）：Q05/14/18/22/67/70/77/80/86 均有非空结果并与 DuckDB 完整顺序一致，Q14 为 100 行；查询及制品摘要见 `runs/tpcds-local-6zz1_zx7/observation/report.json`。Q14 修复轮次只运行这 9 条，没有将旧 99 条与聚焦结果拼接成全量声明。随后在 `b92f68be` 上另行完成一次完整 99 条观测（`runs/test-runner/20261030T233954Z-00e21c9a/report.json`）：80 条一致，其中 57 条非空、23 条为空；Q43/Q59 数值差异、16 条宽整数拒绝和 Q64 超时保持不变。完整原始结果见 `runs/tpcds-local-i4o1detj/observation/report.json`。该通过数不覆盖前述物化需求反例，也不构成物理多机/恢复结论。

`pg_resident --case physical-closed-inputs` 当前 16 个本地 PG/双 Worker 场景全部通过（`runs/test-runner/20261030T141151Z-ed72c3b0/report.json`），覆盖 Join/计算投影/普通聚合/Union 派生输入、重复集合、真实与合成 NULL、空输入、物化 CTE 重复读取、相关子查询切片、EXISTS、可失败表达式切片及 scalar 多行错误；新增共享 CTE 非等值自连接的完整顺序和 Limit，修复前已复现结果不一致。合同测试新增派生 Join 物理子图存在性、键绑定、重复 occurrence、输入缺绑定/改端口/异生产者拒绝。该证据限已列形状与固定本地依赖，不表示全部相关子查询或 GroupingSets 组合已通过。

### 已有 Exchange 的代表引用

已有 Hash/Broadcast Exchange 的等价候选由固定原生桥接证明，master 在必要准备之后选择只读代表引用，展开任务前重新核验。保留冻结物理/RDD合同图及引用方字段身份，实际展开沿代表前进并裁剪重复独占祖先；逻辑等价不是任意字段或生产者替换权限，不引入新的物化边界、Task协议或运行输出权威。当前准入、开关、正常执行证据及未完成的故障专项见[复用合同](../reference/optimizer-framework.md#exchange-复用候选证明)。


### 排名上界的 WindowGroupLimit

LP→PP 的可选候选证明为安全排名上界选择显式 O30 Partial，分组、排序和界值由 typed Spec 及冻结区域
共同核验。Partial 只保留每个输入分区内的候选，最终由现有完整域 Window 和原过滤重新计算；
不宣称局部排名是最终排名，不把普通 LIMIT 当作并列排名裁剪。
准入、开关、固定 Spark/DuckDB 源码依据及保留差异统一见[窗口合同](../work-items/native-window.md#windowgrouplimit-的候选裁剪合同)。
