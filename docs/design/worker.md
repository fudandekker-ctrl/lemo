# Worker 与节点内执行设计

本文细化[总体设计](README.md)。部署参数见[Worker 指南](../guides/deployment/worker.md)，历史资源策略证据见[交付索引](../work-items/README.md)。

Worker 只执行 master 下发的 NativeTaskFragment 任务；输入、计算与输出契约由 master 固定。测试复用生产 Worker，故障注入只放在测试宿主。实现归属见[模块参考](../reference/modules.md)。

Worker 本地状态通知回调同步接收对应 `TaskStatusUpdate` 的只读借用；回调不得重入 Worker 或保留该引用，需要异步消费时复制状态值。替换回调时返回原回调，允许宿主组合既有通知；注册循环仍只唤醒原通知线程，线上状态协议与 Attempt 选择权不变。恢复测试在专用 Worker 宿主组合该回调，在实际 running 通知处暂停自身进程，不在生产 Worker 安装故障开关。

## Worker 内部职责与依赖边界

按状态所有权划分模块，不要求拆成独立进程、端口或公开构建库。目标边界如下；结果保留、资源配置、Task/Attempt 状态和普通产物生命周期已分别拥有独立组件，`WorkerServer::Impl` 仍承担执行驱动及查询/注册清理协调等组合职责，不能把目标表视为全部完成。

| 职责 | 拥有的状态与决策 | 交接约束 |
|---|---|---|
| Worker 服务 | 节点启动、注册、心跳、健康与停止顺序；组装依赖 | 驱动各所有者退出，不承接其内部账本 |
| 网络入口 | 端口、RPC 编解码、大小与身份校验、错误映射 | 调用类型化业务接口，不直接修改任务、租约和额度容器 |
| 分布式数据服务 | Broadcast、Shuffle、结果的不可变载荷、索引、读者与回收 | 可分别实现三个所有者；本地读取也服从同一持有规则；不决定 master 的有效 Attempt |
| 运行环境 | 配置解析与快照、节点身份、目录和本地文件系统前置条件 | 不成为任意可变状态容器；预算准入和业务文件删除由各自所有者负责 |
| 资源管理 | 本地准入、预留、有效配置与版本、生效围栏 | DuckDB 管理计算线程、内存和 spill；OS 管理进程硬限制；单共享实例不承诺每任务硬内存隔离 |
| Task/Attempt 运行时 | 请求去重、本地队列、执行驱动、取消、状态回执与普通产物持有 | 不承担 master 的跨节点调度；计算退出、产物退出、回执退出分别推进 |
| 执行适配 | 将固定输入与 NativeTaskFragment 交给 DuckDB，连接原生批次输出 | 任务执行和结果读取可共用实例入口，数据服务不通过 Task 管理器反向取得 engine |

已交付结果由内部 `worker_detail::ResultStore` 管理：独立拥有已交付结果的文件、租约期限、保留容量、游标身份和回收重试。网络层保留 incarnation、请求大小和协议对象转换；结果模块不依赖 gRPC 请求、响应或上下文，也不查看 Attempt 回执。

保留新结果时，Task 所有者在已有状态锁内核验成功 Attempt 与完整 manifest，交出 `ResultSource`。该句柄持有源文件读者资格，提供锁外取消检查与锁内身份复核；结果模块完成摘要检查和硬链接/段提取后，在状态锁外销毁句柄。新结果的私有段提取在状态锁外进行，由唯一 key、publishing 状态及源读者句柄共同保护，不竞争全局清理互斥量；并发 release 仅标记退役，发布返回后复核并回收，不能把其他结果的清理竞争变成查询失败。重复 hold 先核验既有租约，故普通 Task 已回收仍可重放成功 hold。已交付结果不随普通 Query 关闭或注册退役撤销。

结果保留借用原 Worker 状态锁与清理互斥量，保留原维护线程和停止顺序；不同时重写锁模型。释放先撤销新传输读取，再等待既有传输读者退出，关闭游标并删除文件；删除失败保留记录与额度。游标打开及关闭均在状态锁外进行。资源配置与 Attempt 状态管理的边界分别见[资源配置控制器](#资源配置控制器的实现边界)和[Task/Attempt 运行时](#taskattempt-运行时与普通产物的交接)；普通产物由 [ArtifactLifecycle](#普通产物生命周期与清理交接) 管理，执行驱动与各所有者的清理协调仍由原组合层负责。

源码依据为固定 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BlockInfoManager.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockInfoManager.scala) 的 `lockForReading/lockForWriting/removeBlock` 和 [BlockInfoManagerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/BlockInfoManagerSuite.scala) 的读者阻止写者、移除须持写锁断言，以及 [TaskResultGetter.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskResultGetter.scala) 的间接结果获取、丢失处理和消费后删除。保留读者退出先于删除、结果载荷独立持有的约束；lemo 延续原显式租约、Parquet 文件和有界批次协议，不复制 JVM 锁、线程池或结果序列化。未执行上游测试。

## 阅读导航

| 阅读目的 | 入口 |
|---|---|
| 理解 Worker 和单机 engine 的边界 | [执行模型](#5-compute-worker-与-duckdb) |
| 查看接纳、运行、成功和取消的行为 | [功能契约](#task-execution-contract)、[本地执行与退出](#attempt-的本地执行与退出) |
| 查看输入到 DuckDB/Writer 的实现链路 | [执行架构与问题](#task-execution-architecture) |
| 查看预算、等待和资源退出 | [跨层资源关系](#跨层资源获取与等待关系)、[活性边界](#资源退出与活性边界) |
| 查看共享策略、固定份额目标和在线配置 | [资源状态归属](#51-资源管理的范围与状态归属)、[固定份额目标](#52-单实例-task-固定份额目标尚未实现)、[配置更新](#配置更新与动态生效边界) |
| 查源码、上游依据和验证范围 | [实现与证据索引](#worker-evidence)；参数使用见[部署指南](../guides/deployment/worker.md) |

<a id="5-compute-worker-与-duckdb"></a>
## compute-worker 与 DuckDB

Worker 包含节点内执行管理与单机 engine 适配两层：前者负责 Task/Attempt、队列、输入下载、发布和清理，后者将固定原生片段恢复为 DuckDB 计划并连接批次 Writer。DuckDB 拥有局部优化、物理算子、向量化、内部线程调度、内存和 spill；Worker 不另建 SQL engine。

目标是一个 Worker 只有一个长驻 DuckDB 实例，两种策略分别为 Task 固定份额与 DuckDB 原生共享。原生共享已实现并保持默认，并发任务使用独立连接。单实例固定份额尚未实现，另行设计；实际边界见[Worker 指南](../guides/deployment/worker.md)。SQL 内部并发、线程调度、内存管理、spill 和连接临时对象直接复用 DuckDB，不再自建一套 SQL 执行调度系统。

实例资源配置在启动时初始化，之后按[配置更新边界](#配置更新与动态生效边界)的参数作用域及生效边界在线调整；spill 上限直接传给 DuckDB，不代表输入、候选输出和发布恢复文件的总磁盘配额。执行器保留原始错误诊断，并在 DuckDB API 提供时携带结构化错误类型；不根据错误文本推断类型，也不把一次可恢复 OOM 后的可用性推广为所有内部故障都能恢复。

执行适配器将 Stage 计算片段转换为 DuckDB 可执行操作；一个物理 Task 可以使用多条语句。DuckDB 可优化片段内部，不改变全局分布契约。任务取消定位到目标连接，并停止该任务后续语句及成功发布；不能关闭整个共享实例。

MapPipeline 与执行区域在验证分布合同后，直接向 DuckDB 提交局部关系树。普通外连接由原生 Join 统计传播处理 NULL 扩展，父表达式不得沿用已失效的非空证明。局部裁列、动态过滤和连接选边沿用 DuckDB 优化器，无需为选定 Map 重跑过滤下推。决策权限和保序边界见 [Task 内 Join](planning/compilation.md#task-local-joins)。

外连接统计依据为 DuckDB v2.0.0 的 `statistics/operator/propagate_join.cpp`、`statistics/expression/propagate_operator.cpp` 和 `test/optimizer/statistics/statistics_coalesce.test`。源码归档摘要见[物理计划固定依赖](planning/operators.md#内部宽整数与已展开-groupingsets)。

任务内表达式、聚合和标量子查询交给固定 DuckDB 在同一原生计划中优化执行，不因表达式可能失败而逐节点写临时 Parquet。DuckDB 决定未消费计算的裁剪及原生计算错误；lemo 不强制求值已经裁剪的子树。输出批次检查列数、类型及非空约束，不重复逐值检查 DECIMAL 精度或将其转换为字符串。

正常 Task 不在执行前全量扫描输入做数据质量检查；Reader 按固定 Schema 和读取范围处理读取、格式及类型错误，DuckDB 报告计算错误，Writer 保证输出契约与完整发布。Stage 间消费已选择的完整输出，继续校验身份、完整性和 Schema；不重复逐行预检上游结果。Reader/Writer 的进一步抽象及异常分类独立完善，不作为恢复全量预检的理由。

任务的整文件集合逐文件检查物理列名、顺序和类型后，使用一个 DuckDB 原生多文件扫描节点；严格 Schema 检查不要求将执行计划展开为逐文件 UNION。重复路径保留袋语义，空文件及 NULL 由原生读取处理。范围及混合输入仍按每个绑定的文件内行号独立过滤，必要时以平衡 UNION ALL 合并，不能按文件名合并重复路径的不同范围。辅助行号与真实源列冲突时拒绝，不隐藏源列。物理规划继续拥有文件集合与范围分区，Worker 不重新划分全局输入域。实现及实测边界见 [SF10 验证记录](../work-items/tpcds99-sf10-main-20261029.md)。

文件绑定阶段保留完整物理 Schema 预检：后续文件的列名、顺序或类型错误必须在交付结果前失败。单文件复用已绑定的逻辑扫描，多文件保留一个原生集合扫描，避免关系构造时隐式绑定和输入替换时重复绑定。私有状态扫描缓存已验证的原生绑定模板，每次执行复制绑定数据，不能共享 Reader 游标；元数据校验不改为逐行预检。因此多文件仍需完成 Schema 预检，不承诺消除所有首批等待。依据固定 DuckDB v2.0.0 的 `TableFunctionRelation`、`MultiFileBindData::Copy` 和 Parquet 绑定 Schema 测试；保留 lemo 更严格的完整 Schema 契约，未执行上游测试。

单次 Task 片段恢复中，输入核对、输出签名检查和事务内计划恢复共用同一连接解码的 I/O 布局。DuckDB v2.0.0 的 `Binder::BindLogicalType` 只解析含 `UNBOUND` 的类型。发现这类字段（含嵌套字段）时，各检查点仍重新解码和绑定。每次均复核绑定环境并创建 Binder 检查深度。逻辑计划仍由 DuckDB 在恢复事务内反序列化，核对实际来源和结果类型。布局不跨片段、连接或重试保留。

Worker 通过 DuckDB v2.0.0 的 `TableFunctionRelation::GetTableRef` 和 `Binder::Bind(TableRef &)` 直接绑定片段的 Parquet 扫描。按返回顺序显式填充 `LogicalGet` 的全部列号，包含范围读取显式启用的行号，再核对类型。保留字段 ID 映射、完整物理列预检及上层的过滤和投影。私有状态读取只复用验证后的扫描绑定，各次扫描仍有独立的读取状态。

Worker 在片段恢复事务内用 DuckDB v2.0.0 的 `LogicalPlanStatement` 初始化表索引分配器，再用同一分配器绑定本次独占的普通文件输入。最后一次引用直接接收计划，先前各次引用仍用 `LogicalOperatorDeepCopy` 独立复制并重映射索引。一般跨连接输入仍独立复制。保留来源校验、列映射和计划验证，遵循 Spark 4.0.1 的 `FileSourceScanExec` / `FileScanRDD` 各次读取独立的语义，读取和绑定仍由 DuckDB 完成。

Worker 对单输出、无共享和拼接、每个节点恰好被消费一次的普通执行区域，在片段内再核对每个输入代理只出现一次。各本地连接独立恢复并绑定文件，仅共用 DuckDB 的表索引分配器。参照 DuckDB v2.0.0 的 `CTEInlining::Inline` 和 `LogicalOperatorDeepCopy`，按后序收集新片段和新扫描的表索引，先排除歧义，再由 `TableBindingReplacer` 更新列引用。接入的上游子树已有独立索引，直接转移给消费方或唯一 Shuffle 输出，保留投影、绑定环境检查及各连接到查询结束的生命周期。无法证明安全的算子、索引冲突、私有输入或重复代理使当前片段沿用原复制路径。单次消费树中，每生成一个节点就加入一棵待消费子树，每条内部输入边消耗一棵。回退后若还有其他分支待消费，继续复制。只剩一棵中间子树且通过验证时，保留刚完成绑定的本地 Binder 作为后续索引分配器。DuckDB 的 `Binder::Bind(LogicalPlanStatement &)` 从原树最大表索引之后开始分配，子 Binder 共用该计数器，复制接入的各输入与新投影都在这一索引空间内。下一节点仍须独立通过所有权与索引检查，才直接接收上游。恢复或输出失败仍终止本次尝试，重试从不可变片段重新恢复。

私有文件扫描的运行时代理声明原生 `filter_prune`，分别按 Parquet 实际保留的扫描投影和代理请求的输出投影构造存储列、decoder 映射及最终引用；即使全列保留，输出重排也不能误用为扫描顺序；过滤列不能占据另一列的输出位置。私有值上的过滤仍在恢复原生类型后执行，不把 HUGEINT 条件交给 UUID 载体比较。完整元数据与 Schema 先验仍在裁列前完成，预检及已验证绑定复用不改变。实际核对固定 DuckDB v2.0.0 的 `remove_unused_columns.cpp`、`plan_get.cpp`、`MultiFileFunction::InitializeDecodeChunk/MultiFileInitGlobal` 和 `test/optimizer/pushdown/type_pushdown_projection_index.test`；采用原生过滤列裁剪和投影位置合同，未运行上游套件。


完整执行计划检查属于计划建立、接收和修订边界。运行中的 Stage 完成基于本阶段有效 Task Attempt 的输出登记、齐备性和统计，不因完成事件重查整份查询计划或重新证明上游计算正确。物化状态持有隔离于调用方可变引用的计划定义；修订必须通过既有声明变更和有效输出契约后才能安装。读取失败、输出失效及 Attempt 选择继续由原有调度与 Shuffle 权威处理。

局部计算结果按批次交给任务输出 Writer，由 Writer 按已确定的输出布局分桶、写候选文件并累计统计，不要求先写整张临时表再逐桶扫描。输入准备与端口绑定、局部计算、候选写出、完整发布分别交接；Writer 不选择有效 Attempt，也不自行提前发布。所有必需端口完成及契约验收后才发布；可下载候选文件通过 transport 批量登记，后续文件校验或 key 冲突不能留下部分可下载输出。失败和取消先关闭写入资源再清理半成品。合法多输出 Region 通过同一个原生执行图向各端口交付批次，共享节点遵循[多输出区域协议](../reference/protocols/task.md#原生多输出区域)的声明与校验。

Worker 管理 DuckDB 外部的分布式资源：Task/Attempt、输入下载、网络操作、不完整输出和发布状态。调用方正确释放连接及结果句柄；任务临时对象使用连接局部对象。任务结束不销毁实例，也不整体删除共享 spill 目录。

HDFS Task 使用原生 `HdfsReadSession`，取消通过 StorageScanSession 停止所选后端的排队及在途请求；会话销毁撤销能力路由，已打开句柄继续持有停止状态至退出。DuckDB 计算中断不能替代后端请求排空，输入取消与输出 Writer 的停止处理在执行期间均须保留。没有本机 HTTP listener，也不依赖 httpfs 重试设置。模拟验证覆盖阻塞读取时的会话销毁、Task/Worker 取消、目录与槽位清退及另一会话继续读取；具体后端边界见 [HDFS 指南](../guides/storage/hdfs.md#取消与资源释放)。

Worker 只校验容量并执行 master 分配的工作，不做全局任务放置。它发布候选输出，master 验收并选择有效输出；表文件由 TM 决定提交，Shuffle 输出按下游及查询生命周期释放。

<a id="registration-reentry"></a>
### 注册重入与旧工作退出

普通任务归属于 worker_id/incarnation/registration；endpoint 仅为位置。WorkerRegistration 在同一 incarnation 内从 Worker 分配单调的本地注册请求序号，唯一在途注册 future 关联该序号；安装回复时核对当前请求，迟到或冲突回复拒绝，同序号同 token 幂等。该序号不替代 master 的 registration 权威，不提供 master 重启后的接管。

安装新 token 与 Submit 接纳共用 Worker 锁：先改变当前 token，再登记所有其他 registration 的普通任务及查询缓存清理责任。旧 queued 任务撤队，running 任务请求停止，terminal 任务也需回收；清理期间本地拒绝新接纳，正常 inventory/心跳继续。不能用 CloseQuery 实现注册清理，因为它会暂时拒绝同 incarnation 内同 Query 的合法新 Attempt。

既有 Worker 后台维护线程周期重试 registration 清理：active 任务保留至线程退出，metadata_readers 和文件发送未排空时保留任务目录；先撤销普通 artifact 的新读取，再确认删除并释放暂存持有，最后删除 Attempt 条目和旧状态通知。旧任务全部退出后释放相应查询输入缓存；此时新任务尚未接纳，没有新旧缓存所有者交错。删除失败保留条目和清理集合，不声明 ready；重复重入合并既有责任，不重置遗漏它们。退休标记随 Attempt 保留；本地注册循环重启后即使重新取得相同活跃 token，也不能复活已撤销条目。

计算线程退出可以释放计算槽，文件/缓存清理额度继续由各自持有者保留。registration_ready 仅在安装非空 token、旧 Attempt 及缓存清理集合均为空时成立；后续报告携带 installed_registration、retiring_attempts 和共享观察序号。独立结果硬链接及其租约不计入这项普通清理，不阻止 ready；其释放/到期沿原规则执行。表提交和旧 session 恢复材料不由注册清理删除。进程重启使用新 incarnation；本合同不新增旧 session GC。

与 Spark v4.0.1 WorkerLatestState/未知 Executor 终止机制的对应在[master 合同](master.md#large-cluster-architecture)。这里取消并排空 Task，不终止整个共享 DuckDB/Worker 进程；master 撤销旧输出资格与 Worker 物理清理是独立交接。

<a id="task-execution-contract"></a>
### Task 到达后的功能契约

本节说明执行行为及成功/失败含义；下节架构说明组件如何实现这些行为。入口接收的是 master 已分配的固定工作，不接受 Worker 自行改写全局分区或补算上游。

- SubmitTask accepted 表示规范请求已接纳或同内容重发，不代表开始计算。完整 Attempt 身份去重；同身份不同内容、旧进程代、旧注册和已关闭查询分别按既有围栏拒绝。
- 排队后进入 running，覆盖输入等待、下载、计算和发布准备；running 不代表 DuckDB 正在使用 CPU。输入摘要/读取失败以输入索引报告，不能把缺失输入当空输入继续执行。
- 普通 Task 按固定端口、Schema、文件集合及范围绑定原生计划。空输入、NULL、重复文件和重复行保留其语义；输出布局由 master 指定，Worker 只执行，任务内临时对象不变成跨任务共享结果。
- 所有必需端口成功后才能交付完整候选。计算返回、Writer finish、候选目录 rename、artifact 登记、master 选中和表提交是不同完成条件；单端口成功不能使整个 Task 成功。
- Worker 在取消围栏内登记全部 artifact 并设置 succeeded；完成线程随后仍需退出连接、输入清理并清除 active。成功状态不证明本地占用已归还，也不证明 master 已选中或业务表已提交。
- 队列中取消移除待执行工作；运行中取消标记 Attempt、停止相关连接/I/O 并等待退出。terminal 之后的 CancelTask 不回退成功；Query 关闭和独立结果租约分别管理文件保留。
- FetchFailure、NetworkError 和其他异常在服务执行线程分别映射为 fetch_failed、lost、failed；已标取消时报告 cancelled。该本地分类不代替 master 的重试、依赖修复和最终查询裁决。

查询关闭与 Task 提前取消使用 Worker 进程内的短期取消标记；master 退役 TaskSet 并排空本地派发 future 后组织取消和关闭，旧 incarnation/registration 的请求仍由既有注册围栏拒绝。未知 Task 的取消先保存其精确 Attempt 身份，匹配 Submit 到达时登记 cancelled 终态但不执行；接纳后由原 Attempt 去重记录持有，不再保留待匹配标记。已终态任务的取消不改变原成功或失败事实。

标记保留 120 秒，维护线程每 10 秒清理过期记录。该窗口适配两次发送及最长 60 秒 RPC 的现行范围，不承诺任意延迟后的永久身份拒绝。尚未排空的查询继续由 closing_queries 和原文件/额度所有者持有，标记到期不能提前释放在用资源；没有新增查询登记 RPC 或取消记录持久化。

机制核对固定 Spark 4.0.1 的 [Executor.killTask/launchTask/killMarks](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/executor/Executor.scala)、[TaskSetManager.resourceOffer/suspend/maybeFinishTaskSet](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala)、[CoarseGrainedExecutorBackend.onDisconnected](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/executor/CoarseGrainedExecutorBackend.scala)，以及 [ExecutorSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/executor/ExecutorSuite.scala) 的 SPARK-15963 运行期间取消场景。采用停止派发、短期内存取消标记及完整任务身份；Spark 的标记 TTL/扫描周期为 10 秒，lemo 保留共享 Worker 和原注册代次隔离，按本项目 RPC 范围扩大保留期，不复制失联即退出整个 executor 的进程策略。未运行本项目及上游测试，未将该上游用例当作 TTL 或跨网络乱序验收。

#### Attempt 的本地执行与退出

#### Task/Attempt 运行时与普通产物的交接

`worker_detail::TaskRuntime` 属于 `lemo_worker`，拥有精确去重回执、已接纳的排队/运行账本、本地队列、状态转换、取消与查询关闭标记。所有操作继续由原 Worker 状态锁串行化；运行时不新增锁、线程、全局调度器或资源额度。网络入口先验收并编码同一 owned 请求，再将资源配置可用性、有效槽位、版本和注册围栏快照在同一状态锁内交给运行时完成准入。相同 canonical 的重放不重复入队，也不重新申请容量；身份内容冲突仍拒绝。资源配置控制器只读已接纳账本的排空条件。

Worker 收到关闭请求后，在取得状态锁前构造一次 `QueryLookup`。`remote_task_key` 的查询 ID 使用十六进制编码，查找前缀包含其后的分隔符。TaskRuntime 在有序回执表中从该前缀开始访问，遇到不同查询 ID 即停止。后台回收使用同一查找规则。普通输出读者退出时，Worker 从输出键中取出完整的 Attempt 键，查到仍在关闭的查询才唤醒清理线程。

接纳、实际派发和退出分别推进：派发才增加执行计数；运行中取消只标记并中断对应连接，计算及辅助 I/O 退出后才释放执行占用。取消先于提交的标记仍保留原 120 秒窗口，预取消任务建立 cancelled 回执但不占槽或入队。CancelTask 不改写已发布成功；显式 Query 关闭和注册退役仍可标记其普通产物不可继续保留，终态本身不回退。服务侧状态通知沿原时点发出，继续共用 inventory/status 观察序号，运行时不建立第二条序号或状态通道。

`AttemptArtifacts`独立描述普通不可变块（文件或受管字节）、输出元数据、元信息读者及暂存持有。运行时在执行退出或队列取消时请求清理；原 Worker 维护线程仍协调各所有者，通过 CleanupClaim 在状态锁内撤销新读者、非阻塞取得清理资格，缓存回收和 ArtifactLifecycle 的文件删除在锁外进行。执行槽、文件/预算和去重回执分别退出：文件删除失败或读者未排空时保留产物记录及额度；仅普通产物确认退出后，清理所有者才调用运行时的回执回收接口。查询关闭在全部普通产物及缓存排空后确认完成，取消标记过期不能丢弃正在进行的清理责任。已交付结果继续由 ResultStore 独立持有，不随普通 Attempt 的执行占用一起释放。

本切片将队列状态收归运行时，但执行线程的创建、等待、执行适配及 join 次序保留在 Worker 组合层。DuckDB 仍拥有局部计算与资源；未添加 Task 数据编码或新的物化边界。

上游核对为 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [Executor.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/executor/Executor.scala)：launchTask 登记 runningTasks、消费 killMarks，killTask 处理先到取消，TaskRunner.run 的 finally 退出运行登记；并阅读 [ExecutorSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/executor/ExecutorSuite.scala) 中取消/FetchFailure 竞态与 numRunningTasks 退出、RUNNING→KILLED/FAILED 通知断言。采用运行登记随执行退出、取消覆盖提交竞态的约束；保留 lemo 已有精确 canonical 回执、120 秒标记、显式关闭与独立清理机制，不复制 Spark 的 10 秒 TTL、JVM 线程池或 TaskReaper。未运行上游套件。


#### 普通产物生命周期与清理交接

`worker_detail::ArtifactLifecycle`（`lemo_worker` 内部）拥有普通 Attempt 的发布元数据、元信息读者计数、暂存额度持有和删除重试状态。`AttemptArtifacts` 是随回执交接的共享句柄，字段由生命周期组件私有管理；TaskRuntime 只通过 request_cleanup 提出清理需求。沿用 TaskRuntime 的唯一 Attempt 身份账本，不另建任务身份或执行状态权威。

元信息读取在 Worker 状态锁内取得不可复制的 MetadataRead；其 `manifest()` 只在该资格存活期间提供已发布 Manifest 的只读借用，未发布的资格拒绝此访问。发布入口拒绝覆盖已有 Manifest，也拒绝在存在读者时发布；清理仍等待读者排空。FetchTaskResult 与旧 OutputMetadata 直接使用该借用，不再复制一份中转 Manifest，返回消息仍独立拥有编码后的数据。取消、注册退役、完整 Manifest 一致性校验、文件/段校验及最终回执复核保持原边界。这项接线未编译、未运行测试或测量性能。

快照物理块后交给 ResultStore 的源读者也持有同类资格。资格销毁必须在状态锁外，由生命周期组件重新取得原锁、减少读者计数，再唤醒原维护线程推进查询清理；读者退出回调不执行物理回收，异常沿既有维护线程重试。元信息指纹检查继续按原规则验证文件/段大小与已发布摘要，不增加全文件重算。传输读者仍由 transport 的 revoke/drain 保护。

Worker 在本地借用、内存预取、广播复用和物理输入去重后，按实际私有下载请求建立磁盘暂存。没有这类请求时，仅保留任务目录，不创建私有输入目录、不查询输入磁盘余量或申请零字节租约。存在请求时仍按完整清单检查总量和最大块，预留后复核可用空间，零字节请求仍由磁盘窗口拒绝。执行中的私有输入使用 InputCleanup 持有暂存租约；此路径沿原执行者独占约束在 Worker 状态锁外安装持有，守卫的位置仍晚于暂存预留、早于下载与原生读者。下载、计算及相关读者先退出，守卫再删除私有输入；删除失败记录原诊断并保留租约。执行退出由 TaskRuntime 请求后续清理，不能因执行槽已释放就提前归还磁盘额度。

`CloseQuery` 只在原状态锁内登记关闭、围栏后续接纳并取消未退出任务，随后唤醒已有 retained reaper；RPC 不释放广播缓存、不遍历删除 Task 目录，也不等待读者排空。首次关闭及未完成清理的重复请求返回 `draining`；只有 reaper 确认回收完成后才返回 `closed`，重复确认不重新登记清理。空查询同样经过后台确认。元信息/传输读者退出仅唤醒维护线程。关闭标记的既有保留窗口、取消状态与注册身份不变。

查询关闭、注册退役和维护扫描继续由 Worker 组合层协调。执行退出、元信息读者排空及传输撤销/排空的检查时点和顺序不变；清理仍在原 Worker 状态锁内非阻塞取得同一 CleanupClaim，再通过 claim.run 释放状态锁进行删除。生命周期组件接管文件 I/O、首次失败/恢复诊断和重试状态：删除失败保留句柄及额度，重复失败不重复刷该诊断；成功删除输入仅释放相应持有，保留成功输出；全任务删除成功后才清空普通产物句柄，允许 TaskRuntime 确认回执退出。广播缓存保持自己的所有者与原回收顺序。

显式单副本 DISK_ONLY 表缓存的 Worker 文件组件保存独立的缓存分区世代。调用者交付已选中 Attempt、输出端口、分区和指纹；ArtifactLifecycle 按普通输出读持有核对并固定完整 Parquet 文件。写入缓存所有权后释放普通文件持有，校验完成才允许新读。旧世代失效或 UNCACHE 立即阻止新读，既有读租约持有路径和磁盘额度直到排空。读者无法打开或验证文件时凭该租约撤销对应发布，迟到的失败无法撤销替代文件。磁盘删除失败保持额度并可重试。该组件按 RDD 缓存实例隔离文件。Master 可用[缓存控制 RPC](../reference/protocols/task.md#disk-cache-control)发布已选中的完整文件。生产 CacheManager、缓存读取计划与 AQE 提交接线仍待完成。

机制对照固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ContextCleaner.keepCleaning/doCleanupShuffle`、`BlockManagerMaster.removeShuffle(blocking)` 和 `BlockManagerStorageEndpoint` 的 `RemoveShuffle/doAsync`，以及 `ContextCleanerSuite` 的显式清理、强引用保护和释放引用后回收断言：采用关闭请求与耗时物理回收分开推进。保留 lemo 显式 Query/Attempt 身份、原维护线程、`closed/draining` 与删除后归还额度，不引入 GC、Spark 线程池或新协议；未运行上游测试。后台回收可能延后磁盘额度可用时间，不承诺提高并发吞吐。

ResultStore 的保留文件、游标和消费租约不进入普通产物删除范围。普通输入/输出与已交付结果分别拥有自己的持有，关闭查询或退役注册不撤销已交付结果；源持有仅覆盖普通文件到独立结果保留的交接。本切片不添加状态锁、清理线程、消费协议或 Task 数据编码，不改变 DuckDB 计算/内存/spill 的归属。

ResultStore 使用关闭请求的同一前缀，在自己的有序结果表中取消该查询尚未完成的发布。按查询释放和续期也限定在对应的键范围内。续期在状态锁内先验证全部目标租约，全部可用后再写入同一个期限。若恢复时发现归档键与记录的查询 ID 前缀不符，该 ResultStore 保留全表查找并按记录中的查询 ID 筛选，避免遗漏可恢复的结果。

ResultStore 创建/删除整文件硬链接后，新普通本地读者按[传输契约](../reference/protocols/transport.md)处理文件借用：每次保留读者保护，在传输锁外核验已发布区间摘要；ctime单独变化且内容不变时仍允许硬链接交接，文件戳相同不免除摘要扫描。验收覆盖硬链接交接及释放后新建普通读者、保留期间撤销/排空，以及普通产物删除后独立消费租约仍有效。此处的稳定文件摘要核验是 lemo 原有文件指纹机制的复用，不声称来自 Spark 的 inode 校验实现。

源码对照为固定 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BlockInfoManager.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockInfoManager.scala) 的 lockForReading/lockForWriting/removeBlock，以及 [BlockInfoManagerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/BlockInfoManagerSuite.scala) 的读者阻止写者、删除需要写锁及删除后阻塞调用返回 None 的断言。保留读者退出先于删除的约束，延续 lemo 的共享状态锁、CleanupClaim、物理删除后归还额度及显式重试，不复制 JVM 块锁或后台线程。未执行上游测试。

TaskRuntime 拥有请求去重、排队和状态转换，WorkerServer 驱动执行及候选发布；WorkerNode 提供实例与连接，Task 执行适配只处理本次固定工作。不能以一个 DuckDB 连接的生命周期代替整个 Attempt。

| 阶段 | 持有与退出约束 |
|---|---|
| 接纳与排队 | 按完整 Attempt/规范请求去重；注册、容量和配置状态均须允许接纳，同身份不同内容拒绝 |
| 输入准备 | 取得共享副本持有或私有暂存预算，再按读取许可下载；已接纳任务可能等待输入资源，槽位不等于计算已开始 |
| 原生绑定与计算 | 为本任务创建连接，按端口绑定固定来源/范围；批次为回调内借用，跨批次保存须复制或由明确拥有者持有 |
| 候选写出与提交 | 所有必需端口完成、输出布局验收、本次查询/Writer 结果句柄退出后发布候选目录；HDFS 最终结果端口可原生直写远端候选；本地 rename 或远端 close 均不等于 master 已选中 |
| 服务发布 | WorkerServer 在取消裁决内登记全部 artifact，完成后才报告 succeeded；随后 master 仍须验收并选择 |
| 成功/失败/取消退出 | 先等待计算、Writer、下载和辅助连接退出，再清理私有输入/半成品；删除失败继续持有暂存额度，取消不删除共享实例 spill 或来源文件 |

HDFS 结果直写使用明确的最终结果端口，候选与交付结果的所有者仍在 Worker。DuckDB Writer/Task 回调必须先退出；已经复制到原生字节客户端的在途操作可由独立候选记录持有并后台排空，不保留 DuckDB 连接或借用批次指针，不提前归还候选字节额度。取消只作用于本文件，不能停止共享客户端运行时；未知 CREATE 的责任不能因客户端退出而消失。具体配置和剩余验证边界见 [HDFS 指南](../guides/storage/hdfs.md#select-临时结果直接写出)。

远端小块可在原准入之后使用有界批量流，逐块完成、计费和校验；同来源/调用者公平性及取消、主备切换、DAG 恢复不变，见[批量获取合同](execution/shuffle.md#有界-shuffle-批量获取)。

Worker 在开启计算连接前建立输入绑定、读者持有和预算预留，不要求所有远端块此时均已下载。远端内存输入可并发预取，普通远端磁盘输入使用有界窗口预取或按需下载；每个块完整下载并通过摘要校验后才可读，Task 发布输出前仍须确认所有选中输入验证完成。原生绑定的 footer/类型预检可能等待多个块，因此不保证任意计划都能让下载与计算重叠。这不允许读取未选中生产 Attempt 的活跃通道；具体读取、排空及失败恢复规则见[Shuffle/执行契约](execution/shuffle.md#shuffle-partition-boundaries)。

成功元信息的 FetchTaskResult 与旧 OutputMetadata 共用 MetadataRead 及原文件/ManagedBuffer 校验，最后重验回执、取消和退役状态。新方法只交付元信息，不将 Worker 成功回执变成 master 选中输出；完整合同见[成功交接](master.md#task-成功元信息一次性交接)。

<a id="task-execution-architecture"></a>
### 节点内执行架构与单机 engine 边界

```mermaid
flowchart TD
    S[WorkerServer：接入 / 执行驱动 / 生命周期] --> A[TaskRuntime：去重 / 准入 / 排队 / 状态与取消]
    A --> I[输入缓存 / ShuffleReader / 暂存与读取许可]
    I --> N[WorkerNode：实例选择与独立任务连接]
    N --> T[execute_task：Attempt 私有目录与完整清单]
    T --> F[execute_fragment：恢复执行图并绑定输出端口]
    F --> L[原生片段：按固定输入恢复逻辑树]
    L --> D[DuckDB：局部优化 / 物理执行 / 批次结果]
    D --> W[DuckDBShuffleWriter / ParquetOutputWriter]
    W --> T
    T --> P[WorkerServer：布局验收 / 可选存储适配 / artifact 批量登记]
    P --> M[master：候选验收与 Attempt 选择]
```

| 组件与源码 | 持有的状态与交接 |
|---|---|
| [TaskRuntime](../../modules/cluster/worker/src/task_runtime.cpp) | 保存规范请求回执、准入账本、队列和状态；普通产物通过独立 AttemptArtifacts 句柄交接给 ArtifactLifecycle，不以连接退出代替产物清理 |
| [ArtifactLifecycle](../../modules/cluster/worker/src/artifact_lifecycle.cpp) | 拥有元信息读者、暂存持有、普通产物发布与删除重试状态；通过现有清理 claim 进行锁外 I/O |
| [WorkerServer](../../modules/cluster/worker/src/server.cpp) | 组合接入、执行驱动及各所有者的清理协调；执行线程通过运行时取得工作，RPC handler 不直接运行长查询。按配置槽位创建线程，缩容后多余线程停止取任务 |
| [WorkerNode](../../modules/cluster/worker/src/worker.cpp) | 拥有长期实例及资源配置，open_task 创建新连接，execute 校验连接属于本 Worker；所有 Task 连接使用同一实例。它不重新选择分布式目标 |
| [execute_task](../../modules/cluster/worker/src/task_execution.cpp) | 检查输入及 Task，创建本调用独占的 output.tmp，建立端口绑定，组织 HDFS/S3 适配、完整清单和本地 rename。独立调用者可自建执行器，服务路径传入 WorkerNode 的连接 |
| [execute_fragment](../../modules/cluster/worker/src/fragment_execution.cpp) | 为输出端口准备各自的写出路径；合法多输出 Region 通过按端口绑定的 sink 消费同一原生执行图的批次。各端口完成后汇总候选文件 |
| [原生片段执行](../../modules/cluster/worker/src/fragment_execution.cpp) | 校验端口/范围及计划，恢复固定 DuckDB 原生逻辑图；严格核对文件 Schema，不执行全量数据质量扫描，不重新确定全局 Join/Exchange 策略 |
| [DuckDBExecutor 原生入口](../../modules/engine/executor/src/native_plan.cpp) | 通过 Submit 和 QueryResultStream 执行原生计划。Worker 的 query 回调只借用当前 DataChunk，返回 false 会请求取消并抛出 Cancelled。独立的 [NativeQueryStream](../reference/spark-plan.md#native-query-stream) 拉取接口随批次保留执行器，关闭查询后仍可读取已交付的批次 |
| [DuckDBShuffleWriter](../../modules/cluster/worker/src/duckdb_shuffle_writer.cpp) / [ParquetOutputWriter](../../modules/engine/executor/src/output_writer.cpp) | 常规 Writer 使用同实例的独立 sink 连接。Single 和单桶直接写出，多桶 Hash、Range 和 RoundRobin 使用[受管批次](execution/shuffle.md#shuffle-writer-evolution)。启用稀疏输出的多桶 Shuffle 对空桶只登记[显式空块](../reference/protocols/task.md#task57空-shuffle-块)，非稀疏路径保留带 Schema 的空 Parquet |

Parquet 扩展的加载状态由当前 DuckDB 实例管理。每个 Writer 在独立 sink 连接上检查 `DatabaseInstance::ExtensionIsLoaded`。尚未加载时执行 `LOAD parquet`，由 DuckDB 处理并发加载和失败；已加载时保留 DuckDB 2.0.0 `PhysicalLoad` 的连接搜索路径刷新，省去重复提交 SQL。两个路径都为本次写出单独开启事务、查找并校验 COPY 回调、按输出 Schema 绑定。

原生提交边界保留 Task 声明的完整输出列绑定。独立逻辑树的根尚无最终 Projection 时，`DuckDBExecutor` 在 `Submit` 前用原生列引用建立输出投影，表索引在整棵树的既有索引之外分配；已有根投影继续复用。局部优化可以增加辅助分组键或重写 Window，但结果必须仍是提交时选定的列、顺序和类型。批次宽度、类型及 NULL 合同检查保持严格，不在 Fetch 后截列，不关闭局部优化，也不引入新的物化或编码。

依据固定 DuckDB 2.0.0 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `WindowSelfJoinOptimizer::OptimizeInternal`、`Binder::PlanSelectNode`、`Binder::Bind(LogicalPlanStatement)` 和 `plan_window.cpp`：分区全帧窗口可改为带辅助分组键的 Join，普通 SELECT 的最终投影承接列绑定重写；独立 Task 根须保留相同输出约束。已读 `test/sql/optimizer/test_window_self_join.test`、`test/sql/window/test_window_cse.test` 和窗口 Filter 下推测试；沿用其优化与 NULL 分区语义，只适配原生树直接提交边界，未修改 DuckDB 内核，未运行上游测试。

Task 内的原生区域沿 DuckDB 图连接，不在局部算子之间增加文件或通用 serde。计算中间数据的传输和物化由 Shuffle Writer/Source 承担；它们消费和返回原生列批次。不得将逐值 pack/unpack 包装成 Task I/O 适配；原则见[单机 engine 边界](README.md#single-engine-execution-boundary)。最终结果和表输出沿各自既有合同交付。

正常原生片段主路径不经过 SQL 文本重新编译或整张 computed 临时表；SQL 查询接口仍用于配置和辅助读取；旧 computed 临时表物化仅保留在输出基准测试中，不能据其存在描述正常片段必经临时表。Writer 的辅助连接和计算连接共享实例预算，事务只覆盖 Writer 的节点内工作，不代表分布式表事务。

任务支持多个独立布局的输出端口，每个端口可发布多个 Hash/Range 逻辑块（文件或受管字节）；所有端口共同构成一个候选 Attempt，任一输出失败或取消均不得部分发布。输出数量和用途须通过当前 Task 协议校验。Shuffle 输入先取得所需磁盘暂存额度，并发预取；文件打开等待对应块完整验证，Task 发布前所有选中输入必须成功。原生绑定可能预检多个 footer，保留重复文件、NULL 和跨文件计算语义。

计算和 Writer 结束后，execute_task 验收布局、写 manifest 并 rename 候选目录；调用者提供的计算连接此时可以仍然存活。WorkerServer 再读取完整结果、调用配置的原生表/存储适配并按 Direct/Consolidated 生成物理块，最后在状态锁内批量登记 artifact 并设 succeeded。连接释放和 active 清除在执行线程收尾，文件消费持有及查询关闭仍可继续存在。

#### 执行路径问题与待验证项

以下是当前源码限制和待验证风险，未据此认定已发生故障。Writer 额度在 `4bada02f` 静态复核；任务失败事实、执行器诊断及 RPC 交接见下文。其余项不据此更新核对基线或运行验证状态。

| 问题或限制 | 源码事实与影响 | 后续所需证据 |
|---|---|---|
| <a id="writer-output-budget"></a>Writer 与外围资源的统一额度仍有剩余范围 | [fragment_execution](../../modules/cluster/worker/src/fragment_execution.cpp) 按输出端口创建 Writer，[ParquetOutputWriter](../../modules/engine/executor/src/output_writer.cpp) 持有各桶原生状态和缓冲。已编码的受管输出页使用 Worker 独立存储额度；Writer 的原生编码缓冲仍计入 DuckDB 实例预算，磁盘额度及后台迁移保持，见[Shuffle块存储](execution/shuffle.md#shuffle-block-storage)；旧文件输出、URI I/O及各类外围缓冲仍没有统一额度；这不等于所有原生缓冲都逃离 DuckDB 内存管理，也不证明已发生 OOM | 输出页的独立计费及进程准入见下节；输入/URI I/O、编码临时对象与 allocator 开销仍非完整原生计费，不能据此承诺进程硬隔离 |
| 取消与资源链活性未整体证明 | 输入等待、桥接请求、计算、Writer、传输 reader 和清理各有退出条件；共享实例没有每Task固定资源份额或严格公平性 | 结合下节等待关系验证取消、慢文件系统、spill/OOM 和并发任务进展，不能仅凭局部取消检查承诺固定退出时延 |

<a id="publication-cleanup-evidence"></a>
### 发布、执行退出与清理交接

完整端口完成、候选目录就位、可下载产物发布、物理执行退出和文件删除是不同边界。`fragment_execution.cpp::execute_fragment` 完成所有端口Writer后才返回；`task_execution.cpp` 验收完整布局、写manifest、检查停止后rename候选目录。`ArtifactLifecycle::publish_locked` 调用transport批量登记，全部文件和key校验完成后才整体安装；Worker在状态锁内检查取消、发布并设置成功。成功回执可重放，但执行局部对象退出前仍占用原槽位，关闭查询不能提前归还槽位。`execution_exited_locked` 后才释放执行资源并通知接纳；正常注册下发出终态通知，已关闭查询不再新增通知。

输入guard在读取资源退出后尝试删除输入；删除失败保留真实暂存lease，执行槽位仍可归还。后台清理在状态锁外删除文件，慢删除不阻止其他查询执行；失败保留文件、额度和关闭责任，重试确认删除后才释放。查询关闭先撤销新读取，元信息和transport读者全部退出后才能删除普通产物。独立持有的已交付结果仍归ResultStore，不随普通查询清理撤销。

`worker_publication_cleanup` 编译真实Worker服务、artifact及fragment源码作为测试宿主，仅在测试翻译单元对输入暂存预留、候选manifest读取、输入guard退出、后台删除和Writer finish设置屏障/失败，生产库没有注入开关。共享远端块的单槽用例在磁盘输出下切换输入内存额度，核对暂存量、结果和失败身份。双槽用例在首个任务占满共享输入内存后，验证同一 Worker 的另一个任务落盘和额度归还，见[测试规范](../testing/README.md#test-layer-standards)。原有发布和清理故障组固定单槽、磁盘输出和磁盘 Shuffle 输入，通过真实 RPC 观察以下行为。合法共享输入的双端口完整结果；成功但未退出时重放一次、拒绝新任务、退出后发出有序终态通知并接纳后续查询；第一端口已完成而第二端口finish失败；rename后关闭查询；第二个key冲突时整批发布失败且已有对象不变；输入删除失败保留额度，后台慢删除/重复失败期间其他查询仍完成；未关闭查询保留成功输出和重放回执，关闭查询继续排空，恢复删除后回收文件与额度。失败输出在执行仍被屏障持有、后台尚不能撤销时检查NOT_FOUND，避免清理掩盖部分发布。

`worker_shuffle_contract` 补充真实文件系统删除错误、并发CloseQuery及活动transport读者跨查询关闭完成下载；`worker_node` 保留元信息读者、独立结果持有和暂存所有权的组件反例。上述受控同机验证补齐原跨层故障交错证据缺口；不承诺任意文件系统/网络下的固定清理时延，也不代替下项资源链的整体活性证明。固定上游读锁/删除约束及差异见[源码依据](#worker-内部职责与依赖边界)，上游套件未运行。

各预算的获取/等待及退出边界见下节；相关源码见[查询执行源码导航](../reference/modules.md#查询执行源码导航)。

原生执行器保留错误原文和失败阶段，通过 `QueryResult`/`QueryResultStream::GetErrorType` 或 `ErrorData` 取得内核类型；普通 C++ 适配错误及内核未知类型保持未设置，主动取消仍抛 `Cancelled`。类型数值映射对照固定 DuckDB v2.0.0 的 `common/exception.hpp`、`duckdb.h` 和 `main/capi/v1/helper-c.cpp::ErrorTypeToC`；采用其既有映射，不链接私有 C API helper。异常解码、流式错误和连接释放依据 `common/error_data.cpp`、`main/query_result_stream.cpp`，并阅读 `test/api/test_pending_query.cpp` 的绑定/流式执行错误及连接复用断言；未运行上游测试。本项目 [native_plan_test](../../modules/engine/executor/tests/native_plan_test.cpp) 覆盖 Prepare/Pending/Fetch 类型、原文、无类型适配异常、取消优先及出错后连接复用；Worker、TaskStatus RPC 与 master 的 Attempt 历史和终止事件使用下面的同一失败对象；日志不再单独保存 DuckDB 字段。

<a id="native-error-type"></a>
TaskRuntime 在原状态锁内唯一保存 `TaskFailure`：类别为 Execution、Fetch 或 Infrastructure，携带原始消息；Fetch 必须携带原输入索引，Execution 可携带引擎名称/版本、阶段及可选原生错误码。普通执行异常不虚构引擎诊断，错误码不代替任务类别。两条终止日志出口共用该回执和 `error_reported`，TaskStatus 的同步/异步客户端及 master 消费同一对象，不分别拼装错误事实。字段与非法组合拒绝统一见[状态与失败协议](../reference/protocols/cluster.md#task-attempt-failure)。

取消是独立终态：若取消已先裁决，执行退出异常只作为取消原因，不携带失败对象或 Fetch 索引；终态重放保持原分类与消息。成功状态有 ResultManifest 且无失败/取消原因，排队/运行无终态载荷；失败与结果不能共存。Worker 不发送 retryable 或失败预算决策，master 保持既有 Execution→永久 TaskError、Fetch→依赖修复、Infrastructure→Attempt 丢失处理，原预算与围栏不变。

该分层对照 Spark v4.0.1 `TaskEndReason.scala` 的 ExceptionFailure、FetchFailed、ExecutorLostFailure、TaskKilled，以及 `TaskSetManagerSuite` 的异常失败、Fetch/ExecutorLost/TaskKilled 分类场景：采用失败事实与原生异常诊断分层、取消独立的边界，不复制 JVM Throwable、堆栈序列化或 Spark 异常重试策略。未运行上游套件。本项目协议拒绝、Worker 回执、真实同步/异步 RPC、master 终态分类和网络恢复分别由 task_protocol、worker_node、native_fragment_network、master_control 及 network/scheduler 专项观察；运行证据按最终交付报告解释，不外推 PG SQLSTATE 或表提交恢复。

查询/注册退役及结果租约清理先在状态锁内撤销 artifact 读取资格，再非阻塞尝试取得独立清理互斥量；繁忙时保留记录并返回 draining 或交维护线程重试。持有清理资格时释放 Worker 状态锁进行文件删除及广播副本回收，成功后重新加锁删除去重记录、归还额度；删除失败仍保留记录和额度。任务 active、元信息读者和传输读者退出条件不变。扫描结果租约的候选期限须在每次实际清理前复核，避免锁外删除其他文件期间误清理已续租对象。广播缓存也在锁内标记删除、锁外做 I/O；删除中的同键获取回退私有下载，不复用其路径。

机制核对固定 Spark 4.0.1 的 [BlockManagerStorageEndpoint](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/BlockManagerStorageEndpoint.scala)、[BlockManager.removeBlock](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/BlockManager.scala) 及 [BlockManagerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/BlockManagerSuite.scala) 的移除与重复移除场景：沿用撤销可见性、等待读者、独立执行慢删除的边界。lemo 保留已有维护线程及受信任本地目录，使用串行清理资格，不复制 Spark 线程池/块管理器；删除失败继续保留额度是原有本地合同，未运行上游测试。短状态交接及查询关闭 marker 的持久围栏仍按原职责执行，不声明所有文件系统操作或取消退出均有固定时延。

Worker 的 Attempt 生命周期分成三个独立对象，既有 RPC 与 Master 的选择权威不变：

| 对象 | 持有内容 | 退出条件 |
|---|---|---|
| `RunningAttempt` | 完整任务请求、执行连接与 active 状态；`running_attempts` 只登记已排队/正在退出的计算 | 执行线程、Writer 和辅助工作退出后释放；排队取消直接释放。接纳只按该登记与执行槽位判断，终态回执和输出不占运行名额 |
| `AttemptReceipt` | 身份、注册代次、canonical、状态/错误及诊断；终态重放仍比较完整请求并返回原状态 | 查询关闭或注册退役时删除；不因计算或无效文件已清理而丢掉去重凭据，回执数量不参与运行准入 |
| `AttemptArtifacts` | 输入暂存额度、成功 manifest/块索引、元信息读者和文件删除重试状态 | 成功任务先清理输入，输出保留到查询关闭；失败/取消在读者排空后清理整个私有目录，删除成功后释放文件清理对象。删除失败继续保留该对象和额度，由维护线程重试 |

独立结果租约仍持有自己的文件/游标，查询关闭不撤销已交付结果。计算退出、文件清理和回执删除分别推进；无效结果元数据在读者排空后释放，原始错误写入普通日志并在回执中保持到原去重生命周期结束。canonical 使用下述分段字节凭据，保持原精确重放语义，没有改为摘要或按时间淘汰历史回执；去掉累计条数上限不代表进程内存有硬隔离，回执仍受实际查询生命周期约束。

对照 Spark v4.0.1 的 [Executor.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/executor/Executor.scala)（launchTask、TaskRunner.run 的 finally 删除 runningTasks）、[CoarseGrainedExecutorBackend.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/executor/CoarseGrainedExecutorBackend.scala) 的 LaunchTask，以及 [ContextCleaner.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/ContextCleaner.scala) 的独立 Shuffle 清理，采用运行登记随任务退出、输出独立保留的生命周期。静态阅读 [ExecutorSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/executor/ExecutorSuite.scala) 的 runningTasks/心跳与成功结果断言；未运行上游或本项目测试。lemo 保留现有请求应答式 Submit、查询级精确去重回执、查状态和显式查询关闭，不引入 JVM 弱引用清理，也不声明复刻 Spark 全套派发或清理协议。

任务执行描述保存在接纳后的内存请求中；来源 URI 和实际输入暂存沿任务绑定核对。任务资源观测文件是尽力诊断，写入失败单独报告，不能阻止计算或候选发布。

### Worker 精确重放凭据共享

Worker 的 `TaskReplayProof` 是原 canonical 文本的私有分段表示，不新增 wire/保存版本。其所有片段顺序拼接必须逐字节等于 `encode_remote_task()`。完整请求、计算引用和 Broadcast 元信息引用均先恢复原完整请求并完成原合同校验，再进入同一个 TaskRuntime。公开文本编码仍使用同一字段 writer，旧解码及超大请求保留原路径；TaskSpec 内部引号与 Remote 外层转义分开处理，不能直接引用未转义的计算文本。

首批共享受检计算定义在 Remote 外层的转义字节和每个 BroadcastObject 正文，保留字段顺序、重复 occurrence 与空块。文件列表、摘要索引、scan_keys 和其他 Task 动态字段仍逐 Task 编码。回执持有独立不可变字节，不持有计算图、完整请求、RPC 缓冲或公共缓存对象。比较先核对总长度，再沿逻辑字节流精确比较，允许分段不同；仅同一不可变字节缓冲的相同区间可跳过读取。摘要只用于池索引，命中仍逐字节核对原内容及对应转义；不匹配回退完整字符串，不能凭 definition_id/metadata_id/hash/对象身份接纳重放。

共享片段池按当前注册与 Query 隔离，配置 `LEMO_WORKER_REPLAY_CACHE_BYTES` 默认64MiB、`LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES` 默认32MiB；单条按保存字节+256计费，最多256索引、4个并发缓存装载。零额度关闭共享；额度拒绝、同键装载竞争、超过256片段或没有受检 base 时使用原完整字符串，不新增Busy、排队或接纳上限。计费是保留字节的逻辑预算，不等于进程RSS上界；普通完整回退回执继续遵守原Query生命周期。没有受检派生上下文的公共片段仍需格式化、摘要查找和精确候选核对；完整Task/Remote校验、动态字段编码及最终精确比较保留，不声称消除所有编码和扫描。

受检原生Broadcast描述可附带私有派生memo：每个对象按Remote9与Remote10/11的空块计数形态独立首次生成正文，旧完整编码和派生路径共用同一字段writer。命中前核对当前注册、Query/Stage及对象全部正文域；包括端口、绝对输入索引、Schema、顺序、重复occurrence、生产Attempt/incarnation和空块，不能仅按id/version复用。是否写空块计数由整个Task的编码形态决定，即使当前对象没有空块，Remote10/11也必须写零计数。Task75结果包装与内层实际计算能力仍按当前Task编码。

受检计算定义同样惰性复用Remote外层已转义字节：私有包装保存不可变计算base、原protobuf精确比较字节及注册/Query/Stage作用域。命中必须是该工厂创建的同一不可变base，并通过作用域检查；不同base即使编码相同也走完整字符串回退。完整请求与引用请求仍完成动态绑定校验，Task/Attempt、输出目录、结果意图不进入公共片段。重复完整提交除指纹外还精确比较原protobuf表示。首次构造通过原replay池完成转义及精确查找，热命中不再扫描公共原文或计算摘要；缓存弱引用失效、锁竞争、额度不足及构造失败沿原完整回退。

派生memo仅保存replay池字节的弱引用，不持有字节额度；槽位与弱控制块开销纳入原生描述的保守计费。正文只在共享开启且实际需要时生成，先沿原池接纳/精确比较，成功后记住弱引用。驻留期间命中免于再次格式化与摘要查找；索引淘汰且最后字节持有者退出后，弱引用过期，下次可以重新生成。并发构造资格用短try-lock取得，格式化和池发布在memo锁外；竞争、构造失败或额度拒绝不等待、不新增Busy，沿原完整字符串回退。失败释放构造资格；memo不成为有效版本、注册或Task接纳权威。

公共描述的canonical准备入口只通过Worker私有RPC上下文传递，不放入回执。Broadcast描述不进入Task；计算Task继续借用原缓存Record的base别名，保持执行期间的定义额度寿命，索引清理不提前退款。包装和精确protobuf字节纳入原wire×128+64KiB计费，估算超过预留时不驻留。回执继续只持有独立不可变字节，原生缓存清理不使精确凭据失效；弱memo也不阻止replay池空闲驱逐。单Attempt取消不撤销兄弟任务的正文；Query/注册清理继续先围栏，再清索引，原池加载代号和发布前围栏阻止迟到复活。最后持有者退出才归还原bytes+256额度，不引入引用环、线程、TTL、持久化或新wire格式。

构造、池查找及编码在Worker状态锁外；装载发布在原状态锁内重检停止、注册和Query围栏，锁内只发布引用。原同Attempt不同内容拒绝、取消先于提交、排队/运行取消、终态重放及未知接纳规则保持。原TaskRuntime接纳锁仍是唯一裁决点，不能按共享缓存命中跳过完整绑定检查。

清除池索引不使回执失效，也不提前归还仍被回执持有的字节额度。计算/输入/文件清理不删除精确凭据；Query关闭与注册替换先沿原围栏阻止新接纳，再撤销共享索引。回执仍等待执行退出、读者排空和文件删除成功才移出；删除失败继续持有凭据。最后字节归还由最后持有者退出决定，生产reaper取出已清理回执后沿既有cleanup claim在状态锁外销毁；重放或拒绝的候选凭据同样由调用方在解锁后释放。没有新增后台维护线程、TTL或持久回执。

上游为Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TaskDescription.encode/decode`：直接写入已有任务载荷，decode用ByteBuffer.slice保留子缓冲；已读TaskDescriptionSuite的全字段/载荷往返与超长属性值反例。另核对Executor.launchTask、取消/执行退出及ExecutorSuite的KILLED和numRunningTasks退出断言。另核对同提交DAGScheduler.submitMissingTasks的一次taskBinary序列化及ResultTask.runTask的逐Task恢复。采用公共载荷一次编码复用和独立执行寿命；上游所核对入口不提供本项目长期精确canonical回执，因此lemo保留原比较、注册与显式Query清理合同，不复制JVM缓冲或改变生产职责。未执行上游测试，未测量端到端性能收益。

<a id="admission-computation-reuse"></a>
`SubmitDefinitionTask` 解码计算定义时，协议适配检查字段和大小，`make_task_computation_base` 校验指标定义与计算内容，并按顺序保留 Region 和 Range 的受检子节点。Region 仍校验完整图关系。Range Sample 和 Map 用子节点的规范编码重建外层并精确比对，任何失败都不能发布定义。普通 Task 解码仍独立校验原始 fragment。

Worker 为普通请求建立不可变 `TaskComputationBase`，替换原 `native_fragment` 值；已有base时不重建，二者同时出现仍按原合同拒绝。工厂保留计算/区域图校验，后续Task动态绑定校验、协议能力推导、canonical编码与局部执行复用同一受检计算。canonical与原编码器字节等价，保留完整Task/输入/注册/摘要内容并按原Attempt精确比较，不能只凭身份或摘要跳过验证。兼容路径的对象只沿本请求及其RunningAttempt拥有；新能力路径可借用下节的受检不可变定义。执行退出按原生命周期释放计算描述，终态回执保留原canonical用于重放；缓存不取得执行或输出权威。为不收窄原接纳域，计算规范文本超过既有base的16MiB容量时保持原值路径；不捕获并吞掉工厂的合同错误。

普通 Broadcast 元信息使用同一私有不可变缓存算法，值为受检原生描述与精确protobuf比较字节；命中后直接完成原生绑定；完整Task校验和动态canonical编码保留，公共对象正文按上文弱派生memo复用。缓存借用不扩展到Attempt生命周期。独立额度：`LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES` 默认64MiB、`LEMO_WORKER_BROADCAST_METADATA_CACHE_PER_QUERY_BYTES` 默认32MiB，零值关闭驻留；最多256条索引、4个 loader，按 wire×128+64KiB 保守计费。这是缓存保留值的逻辑上界，不是进程 RSS 上界。只驱逐空闲索引，最后借用者退出才归还额度；额度不足的完整描述仍正常接纳而不驻留，不持额度等待。恢复出的 Task 请求及 canonical 副本仍由原请求/Attempt 生命周期拥有。查询/注册围栏先于缓存索引清理，迟到 loader 不得重新发布；无后台线程或持久化。见 [Broadcast 元信息合同](../reference/protocols/task.md#broadcast-公共输入元信息复用)。

<a id="worker-definition-cache"></a>
公共计算定义缓存由 Worker 私有 `TaskDefinitionCache` 持有，不存 DuckDB 可变计划、连接、输入位置或行数据。默认总计费 64 MiB、单查询 32 MiB，可由 `LEMO_WORKER_DEFINITION_CACHE_BYTES` / `LEMO_WORKER_DEFINITION_CACHE_PER_QUERY_BYTES` 调整（0 禁用驻留）；最多256个索引、4个缓存装载。每份定义保守计费为 wire大小×128+64KiB，覆盖保存编码、原生值与解析子 Region 的元数据留存；这是逻辑保守计费，不等于 allocator/RSS 测量。传输临时载荷仍沿原消息/控制队列上限，完整非缓存 Task 沿原执行预算。不得用缓存命中提高 Task 并发或省略完整绑定校验。

索引和计费使用私有短锁，解析/校验、对象销毁在锁外，锁内不等待其他装载。压力下撤销无人持有的索引，归还只在实际最后持有者退出时发生；撤销尚未完成装载使其发布失败。缓存拒绝仍执行完整请求。注册替换和 CloseQuery 在原 Worker 围栏之后清索引，大对象释放在 Worker 状态锁外；停服仍由原 transport/执行排空保证无装载越过服务所有者。详细协议归 [Task 定义复用](../reference/protocols/task.md#worker-公共计算定义复用)。

开启`LEMO_QUERY_TRACE_ENABLED=1`时，`submit_task_timing`按原Task/Attempt与submission trace记录SubmitTask回调进入后到处理池开始的`queue_ns`、请求解码及输入摘要合同检查的`decode_ns`、任务校验/规范化/接纳的`handle_ns`和请求字节数。仅在成功接纳/重放回复路径尽力记录，不改变协议或接纳结果；不包含回调进入前的传输/Protobuf解析，也不包含回复日志之后的发送与Task执行，不能将其与完整RPC跨度混为同一计时边界。

执行错误写入根目录的 `logs/worker.log`，与临时会话分开轮转；低层析构删除失败写入进程日志。目录删除失败保留清理责任及尚未归还的暂存额度，由维护线程重试；任务目录和独立结果的首次失败及恢复分别记录，广播缓存首次失败记入进程日志，重复失败不逐周期刷日志。关闭中的查询、注册退役、失败广播加载及独立结果租约均沿各自所有者重试，确认物理删除后才归还额度。进程正常停止排空执行和传输后再尝试一次私有任务回收；诊断不是恢复账本，重启取得根目录独占锁后回收旧临时 session，失败由维护线程重试。独立调用 execute_task 的调用方仍负责其目录生命周期。

### 跨层资源获取与等待关系

下面描述当前物化执行路径的资源顺序，不是一笔跨 master/Worker/DuckDB 的原子预留。每项预算只由其所有者核算；既有数值和配置入口仍由[集群资源协议](../reference/protocols/cluster.md)及[Worker 指南](../guides/deployment/worker.md)维护。

| 阶段/资源 | 取得时已持有的资源 | 等待、拒绝及归还方式 |
|---|---|---|
| master 准备/派发额度 | 当前 Query/TaskSet 身份 | 检查本查询管线额度后才尝试 Registry 预留；后台池满不阻塞控制线程，已取得的预留仍保留到重试排入或退出核对 |
| Registry 槽位与 Worker 接纳 | 指定 Attempt/注册关系及 master 本地管线额度 | Worker 仍可因容量/配置拒绝；提交未知不能归还为“未执行”，同身份核对；成员代次失效的账本边界另见下文 |
| 广播 payload 共享 | 已接纳 Attempt 的固定完整广播描述；先于通用私有输入分配 | 按对象/版本归并加载，内存共用 Shuffle 输入预算、磁盘使用广播预算；独立需求取消、租约排空、空闲驱逐与对象退役见[通用 Broadcast](execution/shuffle.md#通用-broadcast-对象共享与生命周期)；准入不足回退固定私有输入 |
| Shuffle 输入内存 | 已接纳的 Worker Attempt | Worker 全局预留整个远端块；接收中和驻留缓冲都计账，额度不足直接转磁盘；实际缓冲销毁后归还。与 DuckDB 计算内存分别核算 |
| 私有输入暂存 | 已取得的缓存副本及 Worker Attempt 接纳 | 一次预留未被本地借用、内存或广播缓存满足部分的有界磁盘窗口；单块超上限明确失败，输入总量可超过窗口，总容量暂缺可取消地等待，不逐文件追加申请形成同预算的部分持有链 |
| 全局/每 owner 网络许可 | 对应缓存字节或私有暂存预算 | 两项并发条件在同一预算锁下满足后一起登记；等待某 owner 不先占全局许可。主地址失败释放后按备用 owner 重取 |
| DuckDB 计算及输出连接 | Shuffle 输入已登记，按块等待验证，分别持有本地读者、内存缓冲或磁盘暂存预算；存储来源按固定 URI 直接读取 | 在 Worker 实例中取得独立连接，计算/Writer 共享实例内存及 spill；OOM 或 spill 失败按原错误退出，不从未使用的槽位推导可借独占额度 |
| 候选文件/合并容器/artifact | 输入、连接及 Writer 状态可部分重叠 | 当前没有覆盖全部候选文件与编码开销的统一节点磁盘/RSS 预留；Direct/Consolidated 的峰值分别核算，发布不自动归还全部输入或输出资源 |
| master 结果消费批次 | Worker 已建立的独立结果保留 | Worker 本地解码，Master 只转发有界批次，不下载完整分区；Worker 游标关闭/释放按原读者退出契约处理 |

URI 直读、DuckDB/HDFS 适配自己的缓存及 I/O 不全经过私有文件暂存和 Shuffle 网络许可，不能从表内两项额度推导它们已被覆盖。文件系统剩余空间检查不是物理空间预留；多个服务或历史目录仍可能竞争同一磁盘。

并行下载与原生执行按完整块交接；发布前确认全部下载成功，异常/取消和清理前全部 join；摘要校验失败的文件不能交给计算。输入文件由统一清理路径删除，staging_lease 随清理结果释放，删除失败仍保留对应预留。

### 资源退出与活性边界

暂存额度等待和文件清理通过 Attempt 关联的本地事件观察，字段及去重规则归[运行观测参考](../reference/runtime-observability.md#暂存等待与清理积压)。这些快照随原预算与清理所有者读取，日志在预算锁和 Worker 状态锁外构造并异步入队。

取消应依次阻止新接纳/派发，唤醒可取消等待，中断计算/下载，排空后台使用，再清理私有对象。归还 Attempt 的本地执行占用前须等待其计算、Writer 和辅助工作退出；实例销毁/重建另须排空全部相关连接，shared 模式仍允许其他连接并发使用同一实例。缓存或结果文件仍有读者时不能用 Task 已结束作为删除证据。删除失败继续占原暂存/保留预算，后续清理成功再归还；不为让新任务通过而把账本先清零。

Registry 的未知占用规则针对当前有效成员域：成员仍有效但关闭未知时保留预留；成员被判 lost 或新注册代次安装时，旧域的预留账本会撤销，新域按实际 inventory 重建占用。这个调度围栏不证明旧进程已经停止，也不授权释放来源 pin 或删除可能仍在读取的外部数据，不能把旧账本清除解释为物理资源确认回收。

现有磁盘窗口预留、缓存回退和网络许可联合准入只解决各自的局部等待关系。缓存加载、暂存、实例执行、编码、文件系统和远端 reader 可跨阶段持有，尚未证明完整等待图无环、等待有界或跨查询公平。继续设计时应先列明每条等待的持有集合、可取消点和退出证据，再选择局部修正；不直接增加统一全局大锁或第二套调度器。

验收需分别观察容量暂缺与单项超限、同 owner 等待与其他 owner 进展、缓存 loading 失败/取消、读取线程退出时网络许可归还、删除失败后额度保留及清理重试、URI 旁路预算、输出合并峰值、结果容量拒绝与旧成员退出未知。当前源码断言只覆盖其中的具名局部场景，未形成整条资源链的活性或压力验收。

## 资源策略与配置

<a id="51-资源管理的范围与状态归属"></a>
### 资源管理的范围与状态归属


#### 资源配置控制器的实现边界

`worker_detail::ResourceConfiguration`（`lemo_worker` 内部）拥有有效/目标配置、配置版本、Master 确认状态、更新请求去重及磁盘回执，以及原有资源更新线程。`WorkerServer` 只转换请求、组装依赖和按既定顺序停止；不再修改资源状态字段。控制器不拥有 Task 队列、Attempt 容器、执行实例或数据模块的预算。

Task 运行时通过状态锁内的排空谓词与线程增长入口交接；WorkerNode 通过锁外配置入口应用引擎参数。准入在同一 Worker 状态锁内读取控制器的可用性、有效槽位和版本，并登记 Attempt；有效槽位从已发布配置读取，不另设可偏离的容量副本。Master 的跨节点预留账本保持原所有者。

锁与线程顺序保持既有合同：配置请求先取得独立请求串行锁，再短暂取得 Worker 状态锁；等待旧资源线程 join 时不持有状态锁。仅线程预算变化进入 draining；受集群管理时先等待 Master 确认同一更新请求，再等待已接纳 Attempt 排空。条件等待释放状态锁，配置及回滚调用也在锁外进行；线程增长、持久化完成后的状态发布和准入快照交接仍在原状态锁内。持久化失败不能发布新有效版本，回滚成功为 failed，回滚失败为 unavailable；状态、请求回执、重启恢复和错误文本沿原实现。

停止仍由 Worker 设置共享停止标志并唤醒等待；传输排空后在状态锁外 join 控制器的原更新线程，再 join Task 执行线程。共享互斥量、条件变量、Task 状态和 WorkerNode 均须活到该线程退出。控制器不增加后台线程、独立状态锁、资源策略或进程硬隔离。

上游边界核对采用 Spark v4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CoarseGrainedExecutorBackend.scala`（RegisteredExecutor、LaunchTask、Shutdown）及同版本 `CoarseGrainedExecutorBackendSuite.scala` 的资源解析和不足拒绝测试：服务接入、Task 执行和资源描述分别交接，退出不能在 RPC 回调内等待自身传输关闭。上述源码没有被用来宣称已迁移在线配置事务；本切片保留 lemo 原配置回执、版本和回滚机制，不引入 Spark 进程布局或资源插件。DuckDB 配置继续沿既有 WorkerNode→DuckDBInstance 路径，未修改其局部线程、内存、spill 或计算机制。另核对固定 DuckDB v2.0.0 源码归档中的 `src/parallel/task_scheduler.cpp` 的 `SetThreads/SetThreadsInternal` 及 `test/sql/settings/setting_threads.test`，确认线程设置继续由引擎入口处理；不将这些设置测试当作 lemo 配置事务或回滚的证明。未执行上游套件。

[资源配置校验](../../modules/cluster/protocol/src/worker_resources.cpp)只接受 `shared`。当前支持在线修改槽位、线程、实例内存、临时磁盘上限和分段调度。单实例 Task 固定份额仍是设计目标，旧多实例 `fixed` 模式已退役。配置方法见[Worker 说明](../guides/deployment/worker.md#资源策略与在线管理)。Worker 管理本地 Attempt 的资源，不决定 SQL 能力、Stage 划分或 Shuffle 分区。

Worker 持有本地资源策略、实例/槽位归属、配置版本和 Attempt 资源租约；master 的集群模块继续拥有跨查询的槽位预留账本。两者分别检查本地可执行性和全局可派发容量，不能增加一个独立的查询调度权威。执行槽位是 Attempt 准入单位，不等于一个 CPU 核；原生共享模式的一个 Attempt 可以利用实例的多个执行线程。

Worker 配置分别表达执行槽位数、DuckDB 线程预算、DuckDB 内存预算、spill 预算、策略标识与受校验的策略参数。运行报告还应区分请求配置、当前生效配置、配置更新状态与失败原因；配置版本与 Worker incarnation、registration 各自独立。当前实际值、请求目标和观测占用不得共用同一个含义不明的资源数值。

线程预算限制 DuckDB 执行并行度，不是 CPU 使用率、CPU 时间或绑核保证；查询调用线程也参与执行，原生共享的多个调用线程必须纳入实际并发核算。内存预算限制 DuckDB 管理的内存，不是进程 RSS 硬上限；spill 预算不包括输入下载、桥接文件、候选输出和发布恢复文件。这些外围资源及进程开销不能由 DuckDB 预算反推为已被覆盖。

<a id="worker-process-memory-admission"></a>
### 实例与 Shuffle 存储计费及进程压力准入

生产 Worker 的 `ShuffleBlockStore` 用自身容量约束已编码的驻留页，额度不足时走既有磁盘路径。后台迁移及在途读者退出后才归还驻留页额度，保留输出身份和摘要。Task 计算和 Writer 的原生缓冲共享 DuckDB 实例预算；已编码的存储页由 Worker 管理，生命周期与 DuckDB 实例分离。Worker 的 RSS 准入覆盖两者的实际驻留。

`LEMO_WORKER_PROCESS_MEMORY_BYTES` 是可选的启动期进程保护上限，要求正整数字节；Linux 默认读取可见 cgroup v1/v2 有限上限，并取显式值与可见限制的较小值。未取得有限 cgroup 上限且没有显式值时，不把整机物理内存当成独占预算，进程准入保护不启用；实例与存储额度仍生效。进程上限不改变原 DuckDB 预算或 OS 限额，不随在线实例配置更新自动变化。

[WorkerServer](../../modules/cluster/worker/src/server.cpp) 在状态锁外采样 RSS，在锁内用 [MemoryAdmission::allow](../../modules/cluster/worker/src/memory_admission.hpp) 做两项检查。

- 启用进程保护后，RSS 达到上限的 90% 或采样失败时暂停新任务。后续采样降到 80% 及以下才解除暂停。
- 每次提交还要求从当前 RSS 到 90% 阈值之间的剩余空间至少为有效实例内存预算的 1/8。余量不足可以单独拒绝此次提交，无须等 RSS 达到 90%。这项检查不预扣内存，不能把已计入 RSS 的实例内存与输出驻留页再加一次。

[TaskRuntime](../../modules/cluster/worker/src/task_runtime.cpp) 把检查结果与资源配置就绪状态、有效槽位一起用于新 Attempt 准入。精确重放和预取消沿用原合同。进程压力不会改写 inventory 的 `resource_ready` 或 Master 的预留账本。返回 WorkerBusy 后，Master 按[派发结果是否确定](master.md#busy-target-reservation)决定能否释放预留和重选节点。

维护循环等待通知或 100 ms 超时后，在状态锁外采样。若 DuckDB 已用内存达到实例预算的 80%，[WorkerNode](../../modules/cluster/worker/src/worker.cpp) 会请求迁移已驻留的 Shuffle 输出页。进程准入暂停或提交时余量不足也会触发迁移请求。这些请求不会终止已接纳的 Attempt，也不保证立即释放内存。编码临时对象、输入与网络缓冲、分配器保留页以及共享 cgroup 的其他进程仍可能造成 OOM。进程硬隔离由 OS 或 cgroup 提供。

固定 DuckDB 2.0.0 的 `StandardBufferManager::ReserveMemory` 把外部预留计入 EXTENSION，回收需要调用方归还。已编码的 Shuffle 页已有自身驻留上限和迁移机制，因此由存储层独立核算，进程压力仍用 RSS 判断。

<a id="52-单实例-task-固定份额目标尚未实现"></a>
### 单实例 Task 固定份额（目标，尚未实现）

一个 Worker 只有一个 DuckDB 实例。启动时配置最多同时承载 S 个 Task，每个 Task 的线程、内存及适用的 spill 预算分别限定为 Worker 总预算的 1/S；不是按当前活跃 Task 数均分，其他份额闲置也不能借用。计算连接、物化和输出辅助连接共同归属同一 Task 配额，不因增加连接重复领取预算。

例如配置 12 个 Task 份额时，即使只有一个 Task，该 Task 也只可使用 1/12 的额度。实现必须有实际资源计费与执行约束，不能把连接级优化预算、准入槽位或实例全局 SET 当成完整的 Task 份额限制，也不能以每槽位新建实例替代单实例要求。

#### 需求与范围

启动时确定执行槽位上限 S 和获授权的执行资源总预算，不按当前活跃 Task 数量重新均分。Task 可以随时到达；先到 Task 不得占用后来 Task 对应的份额。最多 S 个 Attempt 同时取得执行份额，超出容量的工作由现有调度/接纳路径等待或拒绝，不能增加执行份额。资源归属以 Attempt 为单位，重试不与仍可能执行的旧 Attempt 共用同一份额。

| 项目 | 固定份额要求 |
|---|---|
| 启动预算 | 明确 S、线程总预算 T、DuckDB 管理内存总预算 M，以及显式 spill 总预算 D；公共状态和外围开销的预算边界须单列，不能宣称 M 是整个 Worker 的 RSS 限额 |
| 份额计算 | 每份线程、内存和 spill 分别为向下整除的 T/S、M/S、D/S，余数不分配；0 spill 表示禁止 spill。线程/内存不足以提供 S 个有效份额时拒绝配置，不能静默增加总预算 |
| 空闲行为 | 份额是使用上限，不要求 Task 消耗满；只有一个 Task 时也不能借用其他 S−1 份资源 |
| 共同归属 | 同一 Attempt 的多条语句、计算连接、物化及输出辅助连接共享一份额度；增加连接、算子或输出端口不增加份额 |
| 执行约束 | 线程约束覆盖该 Attempt 的实际执行并发，包括参与计算的调用线程；内存须共同计费，不能把每算子预算当成整个 Attempt 的总预算 |
| 超额行为 | 内存不足时走支持该行为的原生 spill 路径；不能 spill 或 spill 额度耗尽时明确失败，不借用其他份额；额度内也不承诺任意查询一定成功 |
| 释放与复用 | 成功、失败或取消后，等待相关连接、后台工作和资源退出才复用份额；取消请求、RPC 超时和结果未知不能视为资源已释放 |
| 职责 | Worker 管理本地接纳、份额归属和生命周期；DuckDB 执行路径落实资源约束；master 保持现有全局预留、Attempt 选择与恢复权威 |

例如 S=12、T=24、M=96 GiB、D=120 GiB 时，每份为 2 个执行线程、8 GiB DuckDB 管理内存、10 GiB spill；仅一个 Task 运行也保持该上限。该例不表示整机只需这些资源，不包含尚未划定预算的公共/外围开销，也不承诺磁盘/网络带宽、绑核或 OS CPU/RSS 硬隔离。

固定份额的在线调整及与 shared 的切换另行设计，[当前更新接口](#配置更新与动态生效边界)只处理 shared 配置，历史多实例 fixed 的更新机制不能直接沿用；实施前必须明确在途 Attempt 的额度稳定性和配置生效边界。本需求不改变当前 shared 默认值，不把历史 fixed 重新标记为单实例实现。

#### 当前实现与差距

以下保留固定 DuckDB 2.0.0 的既有源码依据，用于说明资源接口为何不能直接证明 Task 固定份额；不作为当前制品的运行验收：

| 位置 | 已有行为与差距 |
|---|---|
| `WorkerNode::environment_configuration`、`instance_resources`、`open_task`（`modules/cluster/worker/src/worker.cpp`） | 启动可确定槽位和线程/内存/可选 spill 预算；仅 shared 创建一个实例并共享预算，尚不提供单实例固定份额 |
| `modules/engine/executor/src/native_plan.cpp`、`modules/engine/executor/src/output_writer.cpp` | 物化与输出辅助连接复用计算实例；已有实例归属不等于同一 Attempt 的独立额度计费 |
| DuckDB `src/parallel/pipeline.cpp::Pipeline::TryGetMaxThreads`、`src/parallel/task_scheduler.cpp` | Pipeline 并行上限取实例调度线程数；已检查路径未提供 lemo Attempt 级固定并发份额 |
| DuckDB `src/main/client_data.cpp`、`modules/storage/files/src/temporary_memory_manager.cpp` | 连接可提供 operator_memory_limit，TemporaryMemoryManager 调整算子 reservation；这些不构成所有连接/分配共同受限的 Attempt 总额度 |
| DuckDB `test/sql/settings/operator_memory_limit.test` | 上游测试明确区分受限算子及绕过该设置的 string_agg、list、cross join，不能用该参数冒充完整内存隔离 |
| DuckDB `src/main/settings/custom_settings.cpp::MaxTempDirectorySizeSetting` | spill 上限交给实例 BufferManager，不是 Attempt 独立上限 |

上游版本由 `scripts/bootstrap_duckdb.py` 固定为 2.0.0；既有阅读使用的源码包 SHA-256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，与脚本一致。未全面审计内存分配器、共享缓存、扩展、后台 I/O 和全部调度/失败路径，尚不能给出完整改造点或覆盖保证。DuckDB 内部接口、补丁和构建方案保持待设计，不在这里预定具体机制。

旧多实例 fixed 的退役与迁移见[Worker 指南](../guides/deployment/worker.md)，不能证明单实例目标。实现前须讨论实例共享资源与 Task 私有资源的计费、线程与 spill 约束、失败隔离及在线调整机制，不预定 DuckDB 内部补丁。验证原则见[验证边界](#验证边界)。

### DuckDB 原生共享策略

所有执行槽位共用一个 DuckDB 实例，Task 各用独立连接；总线程、内存和 spill 预算只配置一次，不能乘以槽位数或连接数。没有其他计算时，单个 Task 可以利用实例中适合其计划的资源；并发时由 DuckDB 内部执行和内存管理机制共享，不为每 Task 固定保留份额。

首期开放经过明确校验的原生参数，包括分段调度开关，默认关闭分段执行，保留固定版本的普通构建行为。`scheduler_process_partial` 是这一个策略的参数，不是新的资源模式。开启后，支持分段执行的内部 Task 执行一段工作再入队；普通 Pipeline Task 的工作预算是 50 个 chunk，不是固定时长。它能改善查询间获得后台线程的机会，但队列、长算子和 I/O 不提供严格公平份额、抢占或最大等待时间保证。

并发查询的调用线程可以推进自己的工作，共享后台线程也执行各查询的工作。`threads` 不应被描述为包括任意数量调用线程在内的进程硬并发上限。内存由共享 Buffer Pool 和相关算子的 TemporaryMemoryManager 管理；reservation 属于算子状态，不是每查询的独占配额。新 Task 到来不触发旧 Task 立即返还正在使用的内存；可驱逐数据可以回收或落盘，不能回收的部分可能导致新内存申请 OOM。任务完成释放资源不代表其他已选择的执行方式立即重规划。

共享策略保留有界 Attempt 准入，槽位数与引擎并行度分别配置；不新增按实时压力自动扩缩并发的算法，也不承诺任意数量重任务均可运行。预算利用率与后来任务的等待、OOM 风险需要通过实际并发负载分别衡量，不能从单查询 spill 成功推导并发无饥饿。

### 配置更新与动态生效边界

资源更新采用完整目标配置。[ResourceConfiguration::update](../../modules/cluster/worker/src/resource_configuration.cpp) 比较目标线程数和有效线程数，决定是否等待排空。两种更新期间都暂停新任务准入，已接纳的任务继续执行。只有线程数变化时进入 `draining`，其余更新进入 `applying`。[DuckDBInstance::configure](../../modules/engine/executor/src/executor.cpp) 在现有实例上应用变更。

| 更新内容 | 生效方式 | 对运行中 Attempt 的边界 |
|---|---|---|
| `memory_limit` | 在线更新实例 Buffer Pool 上限；升额与降额分别校验 | 全实例共享变化，不保留每 Task 旧额度；降额尝试驱逐，不能回收足够内存时拒绝，不杀任务强行兑现 |
| `max_temp_directory_size` | 显式上限执行 SET，恢复默认执行 RESET。两者均核对配置记录。显式上限还会在实际 swap 限额可读时比对数值 | 不删除在用 spill。设置失败尝试恢复旧值，恢复默认不会给出固定字节数承诺 |
| `threads` | 实际实例线程数变化时先停止新接纳，等已接收任务退出，再 SET 并核对实际线程数 | 报告 draining，保留状态查询、心跳与取消；不为应用更新强行终止任务，不重建实例或重启 Worker |
| `scheduler_process_partial` | 在线修改实例全局调度参数 | 后续调度读取新设置；已进入长算子或 PROCESS_ALL 的内部工作不被立即抢占，不声称只影响新查询 |
| 执行槽位数 | 调整本地接纳上限，按需增加调用线程。Master 通过成员上报更新容量 | 降容允许活动数暂时超过新上限。超出新范围的线程停止取新任务，不取消已接纳的工作 |

当前接口拒绝模式切换。未来若需重建实例或改变隔离结构，还须满足下文的退出和重建条件。

DuckDB 2.0.0 的 `threads` SET 先记录请求线程数，清理路径再调用 RelaunchThreads；增减都会 join 旧后台线程。Worker 因此仅在线程数确实变化时等待任务排空，不在持有 node/instance 管理锁时等长任务退出；不涉及线程数的内存、spill、分段调度参数更新继续在线应用。应分别报告请求线程数和实际调度线程数，不能只读 current_setting 就宣称实际并行度已下降。查询调用线程、已启动 Pipeline 和 OS 调度边界仍见[资源归属](#资源管理的范围与状态归属)及[原生共享策略](#duckdb-原生共享策略)。管理连接更新过程可能阻塞，不给接口承诺固定生效时延，也不在持有 master 全局资源锁时执行 DuckDB 调用。

旧版 v1.4.3 的 MaxMemorySetting 先写配置再调用 Buffer Pool SetLimit，失败可能使配置与实际上限不一致；2.0.0 调整为实际更新成功后写配置。项目仍保留失败恢复与实际值核对，不能据此推断其他参数也已具有原子更新。更新失败必须核对实际 Buffer Pool 上限与配置值，必要时恢复一致后再允许新的更新；不能仅凭 current_setting 或异常返回推断已回滚。其他参数同样按实际运行状态确认；无法核对时报告状态未知并暂缓新接纳，不伪造已生效或已回滚。

更新请求须有目标 Worker、期望配置版本与幂等身份，串行校验并记录目标版本；过期请求拒绝，一个 Worker 首期只保留一个待完成请求。参数集采用有边界的契约，未知参数或不合法预算拒绝，不开放任意 SQL。配置与应用记录须持久化，响应丢失后按同一请求核对；请求目标、实例实际值、Worker 汇总值和 master 已确认值分别报告。

Attempt 在接纳时保存配置版本。执行线程打开连接后才读取实例参数用于诊断，这两个时点之间可能已有在线更新。运行中的任务也受共享实例设置影响，接纳版本只能用于追溯。

多参数更新不是 DuckDB 提供的原子事务。应用前校验完整目标；部分 SET 成功、部分失败时恢复实例到上一完整配置，核对成功才报告失败并保留旧版；无法核对恢复则报告 unavailable 和最后确认配置，停止新接纳，不能把旧配置对象当作全局回滚。恢复一致前暂停新接纳，不强行终止在途工作。

配置更新不改变 Worker 的 incarnation、registration、Attempt 身份、Task 定义或已选输出。Master 根据[成员上报的有效版本](../reference/protocols/cluster.md#注册与资源围栏)调整可预留槽位。仍可能执行、正在取消或派发结果未知的 Attempt 继续占用原账本，缩容不会提前释放它们。

托管 Worker 改变线程数时，需先收到与当前更新请求对应的心跳上报确认，再等本地活动 Attempt 集合清空。独立 Worker 只等待本地排空。Master 对结果未知派发的预留另行核对。Worker 本地发布 `applied` 后，托管模式的 `confirmed_revision` 仍可能落后于 `revision`。见[集群资源与派发契约](master.md#集群资源与派发契约)。

**未来重建实例的条件**

若新策略需要重建，所有相关计算与辅助连接、I/O、回调及实例拥有的对象退出后，才销毁旧实例并重建新实例组织，避免双倍预算；网络服务、Worker incarnation、已有输出文件和表发布恢复证据保留。实例无引用不代表输出文件无人引用，切换不能删除仍被下游消费的数据，不能把未确认发布当成功。若实现选择重启进程而非原地重建，还须额外满足网络输出继续可读或现有恢复契约，不能把进程重启当作模式切换的必要条件。

新实例初始化、设置核对或 master 配置确认失败时保留真实生效/部分生效状态并停止不符合契约的新接纳；不存在可用旧实例时保持不可用。未达到边界时报告应用中或等待 drain，不因超时自行杀任务、触发重算或删除恢复证据。强制中断是另一个明确操作。只有实例实际配置和 master 的相关容量视图核对后，才能报告整个更新已生效。

### 策略扩展与任务生命周期

资源策略放在 Worker 内部，执行器继续只管理一个实例及其连接。策略接口按职责提供配置校验/规范化、实例组织、取得与释放 Attempt 执行租约、能力和生效配置报告；它不解释业务计划，不接管 SQL 算子调度，也不决定全局 Worker 选择。Task 计划不硬编码策略分支，frontend、表适配和 Shuffle 不按策略分别实现一套计算路径。

扩展策略使用稳定标识与有边界的参数契约，显式声明支持的隔离等级、实例共享范围和参数生效边界。当前配置校验只允许原生共享，单实例固定份额仍待设计，不预设插件动态装载或稳定 ABI，不开放任意 SET/SQL 注入配置。未来的策略切换须保持计划及结果语义；不支持的模式或保证明确拒绝。

资源租约从本地接纳起关联完整 Attempt 身份、实例归属和接纳配置版本，实例在线更新按[配置更新边界](#配置更新与动态生效边界)记录后续生效版本。取消先定位该 Attempt 的计算及辅助连接/I/O，等待执行与回调退出，再释放槽位；取消已请求、客户端超时或派发响应丢失均不等于资源已释放。共享策略不关闭整个实例来取消单个 Task；未来的隔离策略也须等待辅助连接退出后再回收资源。失败、取消和正常完成均不得删除其他槽位或其他任务的 spill 和输出。

实例全局初始化按所属实例管理。单实例固定份额目标中的 Task 私有资源与实例共享初始化必须区分。单次 Task 结束不销毁长驻实例；可恢复 OOM 后是否可复用按错误及现有生命周期核对，fatal/internal 错误不能当作已与其他槽位完成硬故障隔离。

master 继续按真实生效槽位预留，不从 DuckDB 线程数反推槽位，不依据待生效配置派发。当前报告区分 Worker 槽位、共享实例预算和配置版本。若未来提供固定份额，还须单独表达每个 Task 的额度。旧 inventory 的线程/内存字段不能在不同模式下无说明地改换含义。不能识别新策略契约的成员不应被视为已具备相应能力。

<a id="56-验证边界"></a>
### 验证边界

单实例固定份额的未来验收必须证明同一实例内 Task 不借用空闲份额，并核对计算/辅助连接共同计费。现有历史 fixed 多实例验收不能替代该证据。共享与现有生命周期验收覆盖：计算和物化辅助连接归同一租约；原生共享中先到长查询、后到短查询及相反顺序；分段调度对后台线程可得性和吞吐的影响；先到查询持有内存时后到查询的完成、spill 或 OOM；取消一个 Attempt 后其他连接继续执行；参数在线更新影响在途 Task、线程实际收敛、内存/spill 降额失败及部分成功后的核对；槽位调整与排队、取消、未知派发/发布和输出保留的竞态；配置应用或 master 配置确认失败不误报已生效。

并行度、进程 CPU 时间、DuckDB 管理内存、进程峰值 RSS、spill 与外围磁盘分别观测。固定模式的额度隔离不能只检查 current_setting，原生共享的公平性不能只检查两条查询最终都结束；需观察后来任务的进展和等待。源码路径、配置读取成功、原型测试与平台/容量实测分别记录，不从机制存在推导严格无饥饿、RSS 硬限制或生产容量结论。


<a id="worker-evidence"></a>
## 实现与证据索引

| 主题 | 唯一详细来源 |
|---|---|
| 组件、调用链与状态归属 | [执行架构](#task-execution-architecture)的源码表；构建归属见[模块参考](../reference/modules.md) |
| 原生计划、批次输出与版本适配 | [直接输出记录](../work-items/worker-direct-output.md)、[DuckDB 2.0.0 审计](../work-items/duckdb-2-upgrade-audit.md) |
| 实例配置与准入的断言 | [更新、回滚与重启](../../modules/cluster/worker/tests/resource_configuration_contracts.cpp)、[RSS 与余量](../../modules/cluster/worker/tests/memory_admission_test.cpp)、[实例与输出独立计费](../../modules/cluster/worker/tests/memory_budget_test.cpp) |
| 批次与输出的断言 | [拉取批次生命周期](../../modules/engine/executor/tests/native_query_stream_test.cpp)、[多桶写出与 spill](../../modules/engine/executor/tests/partitioned_output_test.cpp)、[稀疏空桶](../../modules/cluster/worker/tests/execution_shuffle_contracts.cpp) |
| 固定份额目标与已读上游路径 | [当前实现与差距](#当前实现与差距)；历史多实例 fixed 不证明单实例目标 |

采用固定 DuckDB 2.0.0 的原生计划提交、批次消费、Parquet copy 回调和实例资源管理；上表记录版本适配和既有源码审计。lemo 调用链核对不代替 DuckDB 优化器、物理算子、spill 及完整故障恢复审计。

### 设计验证要求

验证须观察同一 Worker 中的取消隔离、计算与辅助连接退出、完整桶发布、输入/输出失败清理以及资源不足后的实例可复用性。shared 的预算与进展、固定份额的实际执行约束、外围 I/O 与结果保留分别验证，不能只检查配置值或两条查询最终结束。测试入口由[测试规则](../testing/README.md)选择，历史制品结果不作为当前 engine 全链路通过声明。

资源模型清理核对固定 DuckDB 2.0.0 的 [DatabaseInstance 初始化](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/database.cpp)、[Connection 生命周期](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/connection.cpp) 和 [配置测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/api/test_config.cpp)：沿用实例拥有调度/内存、连接持有实例的边界；lemo 保留既有参数失败恢复及持久回执，不新增 Task 配额，不声称运行上游测试。

### Master 失联与会话回收

注册成功后的心跳失败连续计数，成功响应清零；默认60次，`LEMO_WORKER_HEARTBEAT_MAX_FAILURES` 可配置为1..100000。已注册心跳失败按心跳间隔抖动重试，达到阈值主动清空本地注册、停止接纳、取消旧任务并交给既有清理所有者回收普通输出，无需等待 Master 恢复或返回 reregister。旧任务和读者退出、文件删除及广播清理完成前保持 reconciling；失败保留责任重试。重新注册至少等待原成员租约窗口过去，避免同一 Master 将请求识别为旧注册的丢回复重试。已发布结果仍服从独立消费租约，注册变化不能立即破坏仍在消费的结果。

依据 Spark v4.0.1 `Executor.reportHeartBeat` 的失败计数/成功清零/达到阈值退出，以及 `CoarseGrainedExecutorBackend.onDisconnected` 的 Driver 断连退出。lemo Worker 是常驻服务，适配为废止执行注册并自动重连，不退出进程；gRPC 无等价的 Driver 连接生命周期事件，主要使用有限截止心跳失败。心跳成功只证明该控制链路响应，不证明调度进度；这不是查询卡住检测。阅读了 `ExecutorSuite` 的心跳接收及 SPARK-34949 关闭时禁止重注册断言，未找到该 Suite 的失败阈值退出专测，未执行本项目或上游测试。

cluster 下 Worker 的 Task、缓存、spill、结果暂存都位于 `tmp/session-<incarnation>/`。正常停机在所有使用者退出后尝试移除此目录。接入 Catalog 后候选、归档回执和稳定身份由 Catalog 保存，会话内的副本仅用于启动重建。Worker 重启时在持有 worker.lock 后回收旧生成会话目录，当前会话除外；配置、日志和任何非会话目录不删除，不从旧文件恢复任务或重新发布输出。会话删除失败每 5 分钟重试。取消标记仍按独立的 10 秒周期清理。此处采用 Spark `DiskBlockManager.doStop` 的临时数据由执行所有者回收原则；根目录独占锁下的重启扫描是 lemo 适配，不声称 Spark 具有相同扫描实现。核对了 `DiskBlockManagerSuite` 的临时目录构造、stop teardown 和块枚举断言。

Worker 错误日志在根目录 `logs/worker.log`，保留当前和一个约8MiB轮转文件；日志失败只报告 stderr，不进入执行恢复或阻止回收。

源码依据：[Executor.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/executor/Executor.scala)、[CoarseGrainedExecutorBackend.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/executor/CoarseGrainedExecutorBackend.scala)、[ExecutorSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/executor/ExecutorSuite.scala)、[DiskBlockManager.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/DiskBlockManager.scala)及[DiskBlockManagerSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/DiskBlockManagerSuite.scala)。结果路径另核对了 `TaskResultGetter.enqueueSuccessfulTask` 与 `TaskResultGetterSuite` 的大结果和已取结果移除断言；采用 payload 所在节点与消费传输分离原则，lemo 的 Worker 类型化分批 Parquet 读取是既有协议适配，不是 Spark 原生协议复制。

普通同 Worker Shuffle 通过当前 artifact 登记借用原文件及容器段，并持有传输层读者租约；不同 Worker 不按主机名直接读取路径。本地校验快照、Spill 读页和远端输入共享 `LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES`，默认256MiB，0禁用；所有任务及共享广播合计；远端申请优先，本地复用超额或被回收时继续读取原块，远端普通输入超额直接写磁盘，广播先按对象共享再选择内存/磁盘。内存缓冲不落临时文件，Parquet 通过 Worker 私有只读文件适配器随机读取；磁盘私有输入及广播磁盘缓存继续按各自预算与清理责任处理。此预算限定接收/保留的 Shuffle payload，不包括 gRPC 小块缓冲、元数据、DuckDB 解码及引擎缓存，不能解释为进程 RSS 总上限。实现与上游依据由[Shuffle 读取合同](execution/shuffle.md)维护。

### Shuffle 等待的取消交接

`TaskRuntime` 为每个 Attempt 持有进程内取消源；显式取消、预先取消、查询关闭、旧注册退役与停服沿既有状态入口置位并通知。输入准备携带该 token，局部 loader 停止源与其组合。通知回调只允许唤醒独立事件状态或调用单个 RPC 的 TryCancel，不得取得 Worker/cache/budget 角色锁、执行 I/O、join 或重入取消源；因此状态锁内取消不会反向进入输入锁。角色状态与额度仍由各自原锁唯一裁决，外部取消检查在这些锁外运行。订阅析构会撤销并排空已进入的回调，再销毁其捕获对象。

完成、取消、额度归还、共享广播需求和在途读取排空的完整边界见 [Worker Shuffle 事件等待](execution/shuffle.md#worker-shuffle-的事件等待与取消)。心跳、探活、GC、租约及删除失败重试的后台维护频率不属于本次修改。

### HDFS 成功结果的持久保留

接入 Catalog 的 S3 结果也使用下述归档回执与期限，原生 CREATE 意图仅适用于 HDFS。

master 固定成功结果的期限，`ArchiveResult` 只接受当前 incarnation 和既有已确认结果 key，不接受调用方任意 URI。Worker 将字节数、摘要、期限和稳定身份写入 Catalog 归档记录，不从普通 Attempt 恢复计算。原 reaper 执行到期删除与失败重试；保留期限和短期读者租约分别约束新读者与已有读者，只有物理删除及记录删除都成功才归还容量。元信息磁盘 I/O 不持有 Worker 状态锁。重复归档不延长保留期，也不重置活跃读者的短租约；已归档原生候选重启后继续占用原候选额度，持久结果回执在物理删除后移除才释放相应责任。

Catalog 候选记录中的意图先于 CREATE，拥有确认先于提供可发布 Buffer；已知候选重启后清理，已归档候选将责任交给持久结果记录。未知 CREATE 保留隔离记录并围栏新的 HDFS 结果写入，不以空额度计数声称未知数据已删除。普通 Shuffle 和 Task 仍使用原临时会话清理；稳定记录不属于旧 session 清理范围。恢复前提与保留时长由[部署指南](../guides/deployment/cluster.md#远端结果存储)维护。

<a id="shuffle-prefetch-thread-creation"></a>
## 输入准备与执行适配

### Task 输入读取的共享执行器与剩余线程成本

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

### Task 私有执行准备复用

Writer 的块 receipts 在执行完成后由 Worker 移动交给 `materialize_shuffle_outputs`。该函数按值消费 vector，沿原顺序核对 Manifest 布局、取消、receipt 完整性、摘要格式及对应关系、文件大小和区间覆盖，成功后直接返回同一份 vector 存储；不再为返回结果复制路径、摘要及块描述。普通左值调用仍复制并保留原值。失败释放已消费的 receipt 持有，Task 目录与未发布产物的清理仍由原调用方负责，不改变摘要生成、Manifest 落盘、表上传、artifact 发布或 Master 选中权威。

对照固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `IndexShuffleBlockResolver.writeMetadataFileAndCommit/checkIndexAndDataFile` 及 `shuffle/sort/IndexShuffleBlockResolverSuite` 的重复提交、丢失文件和 checksum 元数据断言：保留输出元数据与数据文件的一致性核对、提交及清理边界。本项目仍强制完整 SHA256 receipts，不采用上游 checksum 的尽力而为语义。原 Shuffle 物化场景补充 vector 存储转移和取消后目录归属断言，缺失/损坏 receipt 拒绝与独立文件摘要核对保持。源码已修改，未编译、未运行本项目或上游测试；托管 buffer 的异常释放、真实发布及性能收益仍需运行验证。

Worker 一次取得经工厂校验的不可变区域描述，输出叶与恢复共用该描述；连接内绑定、共享 CTE 一次求值及错误语义不变，不复用跨连接的已绑定计划。普通 Shuffle 输入在同一 Task 内按 owner/key、字节数、fallback/key 与 SHA256 合并物理副本；逻辑输入、读取范围和重复行袋保留，别名使用独立路由与失败回调。磁盘窗口的全局失败保留真正失败的输入索引；等待或读取其他逻辑输入时，不将该失败记到当前句柄。别名仅重映射自身物理输入的失败，最终通过原共享块路由交给 Master，避免撤销未失败的生产 Attempt。重试不跨 Attempt 复用，取消及额度归还仍等待原预取/磁盘窗口排空。广播对象保持既有独立生命周期。

批次路由仅维护本批活跃桶的计数及稳定 selection，保持桶号顺序与桶内行序，Writer 仅访问活跃桶。依据固定 DuckDB v2.0.0 `PartitionedColumnData::BuildPartitionSel` 的活跃分区计数/selection 与 `partitioned_group_by.test`，保留 plain C++ 行号与既有 Parquet 批次机制；块持有参考 Spark v4.0.1 `ShuffleBlockFetcherIterator.releaseCurrentResultBuffer/cleanup` 及其 Suite 的关闭释放与失败断言，不迁移 Spark 记录解码或新增缓存权威。未运行上游测试，未据静态减少操作量断言吞吐收益。

### 多文件输入准备与元信息复用

Worker 的执行闭包已经持有受检 `TaskComputationBase` 时，恢复执行树、安装 metrics 和 offset/rank 分区绑定统一读取该基底的 fragment，不再另外复制完整 fragment。没有计算基底的普通原始请求保留闭包拥有的 fragment 后备；Region 和 Range sample/map 沿原入口创建所需基底。该持有方式不复用连接内执行树或扫描状态，不改变 Task 连接、取消订阅、Writer、输出发布及清理边界，也不新增缓存。固定 DuckDB v2.0.0 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `Connection` 独立 ClientContext、`MultiFileBindData::Copy` 及逐文件行号测试仍作为保留连接/扫描状态隔离的依据；本项只整理 Lemo 不可变定义的持有，不迁移原生资源机制。

`worker_input_binding` 的真实 execute_task 多文件场景以 Immediate 原始 fragment 和 Buffered 受检计算基底分别覆盖 whole/ranged 输入，并保留完整重复/NULL/空文件行袋、字段 ID 映射、混合读取契约拒绝及清理后重试断言。它不构成 offset/rank/metrics 的新增专项运行证据。源码已修改，未编译、未运行本项目或上游测试；取消与异常退出、专项算子及性能收益仍需实际验证。

Worker 的 `execute_task` 按端口组装一次 `TaskInputBinding`：首个输入确定读取 Schema，后续输入逐项核对一致性，不重复复制相同 Schema。私有 `execute_fragment` 按值接收并消费这组描述，将位置列表、行范围及读取 Schema 移入 `NativeFileInput`，再由执行闭包持有。转换仍逐 occurrence 保留输入顺序和重复性，并补充原有物理块身份、私有 catalog 和 scan-key 信息；StorageScanSession、运行时 Shuffle 输入、取消与清理继续由原 owner 管理，不把租约变成借用，也不增加缓存。Region 内局部端口重绑定与 DuckDB 扫描状态的独立副本保持原机制。

本项对照固定 DuckDB v2.0.0 原始源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `MultiFileBindData::Copy`、`test/sql/multi_file/multi_file_file_row_number.test` 、`test/parquet/parquet_bound_schema_validation.test` 和 `test/sql/copy/parquet/writer/parquet_write_field_id.test`：只转移调用方自有元数据，保留原生绑定/扫描状态复制、逐文件范围及完整类型校验。`worker_input_binding` 原多文件场景补充真实 `execute_task` 的 Immediate 普通读取 / Buffered 显式字段 ID 读取交接、独立 SQL 行袋对照、混合读取契约拒绝及清理后重试断言。源码已修改，未编译、未运行本项目或上游测试；不宣称总体性能收益。

Worker 保留一个原生多文件扫描的集合绑定；对每个完整文件，使用固定 DuckDB MultiFile reader 的物理根列描述逐列核对数量、顺序、名字和精确类型，不以投影、隐式转换或按名合并放宽校验。带行范围的输入保留原生逐文件绑定及范围过滤。对照 DuckDB v2.0.0 `MultiFileBindData.initial_reader`、`MultiFileReader::CreateReader`、`ParquetMultiFileInfo::CreateReader` 和 `test/parquet/parquet_bound_schema_validation.test`；只适配既有默认 Parquet 读取选项，不改原生文件调度、解码或 spill，未运行上游测试。

[普通 Shuffle 多文件扫描](../../modules/query/native_fragment/src/task_file_inputs.cpp)在逐文件校验时保留本次扫描已读取的 Parquet 页脚。仅当每个输入都有已验证的物理块身份、独立读取器且文件顺序与 DuckDB 展开结果完全一致时，才把整组交给当前扫描的 `union_readers`。首个文件保留读取器，其余文件由 DuckDB 使用已读元数据打开。沿用 DuckDB v2.0.0 的 `MultiFileReader::BindSampledReader`、`ParquetReader::GetUnionData` 和 `MultiFileInitGlobal`，不启用按名合并 Schema。别名仅命中已有校验信息、带范围、按字段 ID 映射或使用边界解码器时，仍走各自原有路径。页脚的生命周期延长至该扫描使用或释放，原生绑定副本不继承这些读取器。

`NativeFilePreparation` 仅存在于一次 Task 恢复期间，缓存成功核验的物理 Schema、footer 类型元信息与不可变 decoder，不缓存绑定计划、扫描状态或错误。缓存键来自 Worker 已验证物理块的共享身份，普通逻辑别名复制该身份；无此证明的路径保持逐文件校验。每个逻辑输入重新核对自身完整声明并拥有独立路由/取消/失败回调；每个扫描仍复制原生 FunctionData。重试创建新的缓存，不跨 Attempt 或查询复用，不改变输入多重性。缓存仅由串行绑定阶段访问，不接管 DuckDB 内存或数据批次。

边界类型元信息仍由固定DuckDB的`parquet_kv_metadata`读取。单个逻辑输入的路径互异时，把尚未由已验证物理身份缓存覆盖的文件列表交给一次原生查询，按返回的`file_name`逐项匹配；缺失文件元信息、重复目标key、NULL值及未知文件均拒绝，不依赖返回顺序。路径重复时保持逐项查询，以免把独立物理身份的验证按字符串路径合并；同一已验证物理身份的别名仍按原缓存复用。完整输入列表及扫描次数不变，元信息查询不构成业务数据物化，也不新增跨Task缓存。

对照固定DuckDB **2.0.0**源码`parquet_extension.cpp`中元信息函数注册、`MultiFileReader::CreateFunctionSet`的文件列表重载，以及`parquet_metadata.cpp`的KEY_VALUE_META_DATA输出与多文件迭代；核对`test/sql/copy/parquet/kv_metadata.test`、`kv_metadata_null.test`的缺失/NULL及BLOB元信息边界，未运行上游测试。只采用原生批量查询，保留本项目逐文件类型、取消、失败及不可变身份合同。

验证入口 `native_state_codec` 覆盖同一物理文件的逻辑别名、聚合状态、HUGEINT、UHUGEINT、STRUCT、独立身份分别验证及坏数据拒绝；历史基线报告为 `runs/test-runner/20261104T053922Z-24b7ff4a/report.json`。适配层调用次数不等同底层磁盘 I/O，短样本不能证明吞吐收益。


### 全图迁移集中运行发现的清理寿命缺口

2026-11-25 collector d9131b900的 `20261125-planning-graph-registered-consumers-r5` 中native_global_window_dynamic_tails在失败尾部SIGSEGV；macOS `native_physical_pipeline_test-2026-11-25-024239.ips`触发线程沿BroadcastInputCache::Impl析构→local artifact Lease析构→NetworkServer::Impl::release_reader→Worker artifact_drained回调，回调遍历receipts时访问无效map节点。Worker Impl字段声明中attempts晚于broadcast_cache、transport早于两者，逆序字段析构令该回调可能在receipts析构后触发；当前析构体虽join执行/transport线程，却未闭合这些租约的回调生命周期。此为已定位的失效路径，不将其归为规划heap拒绝，也不以一次重跑通过关闭。

生产调用链已核对：`borrow_local_shuffle_input` 仅对来源 endpoint 等于当前 transport endpoint 的 ExchangeOutput 借用本地 artifact；Worker 调用方传入自己的 transport，远端来源走网络读取。ShuffleInputStore 只登记 weak_ptr，Task 执行退出释放输入；BroadcastInputCache 析构取消并 join loader，再释放驻留条目。因此在 transport、资源与 Task 执行线程全部 join 后，显式销毁 Broadcast 缓存，使租约释放回调仍可访问存活的 ResultStore、receipts、ArtifactLifecycle 与 mutex，再执行最终产物清理。`reap_attempts` 在缓存已销毁的最终清理阶段跳过缓存自身的失败项回收，产物 reader 围栏与清理路径保持。没有清空回调或绕过读者计数，也没有新增状态权威。实现待正式动态尾部与相关本地输入场景验证；不能据此关闭全图迁移父项。

上游依据为固定 Spark 4.0.1 `BlockManager.scala` 的 `stop`、`releaseLockAndDispose` 与 `BlockManagerSuite.scala` 的 `afterEach`：保留停止活动及在所有者存活期间释放块资源的约束；C++ 本地租约回调与 receipts 析构顺序属于本项目适配，未执行 JVM suite。通用外部调用方跨 NetworkServer 寿命持有 LocalArtifact 不在本次已证实的 Worker 生产路径范围内。

本次三项验证首轮在测试编译阶段停止、零测试执行：`multi_fetch_contracts.cpp` 单次 fetch 仍传旧 `&budget`，现按已有 `ShuffleReadBudget &` 合同传入原 budget，不改重试、配额或断言。首轮报告保留在 collector 的 `runs/test-runner/20261125-worker-resident-lease-shutdown-r1/report.json`；待同组三项重验。

驻留本地租约的退出触发由 `native_global_window_dynamic_tails`、[worker_input_budget](../../modules/cluster/worker/tests/input_budget_test.cpp) 和 [worker_publication_cleanup](../../modules/cluster/worker/tests/publication_cleanup_test.cpp) 保护。终态诊断夹具只统计 `terminal_diagnostic`，不将 listener 附属事件混入同一 attempt 的唯一终态计数；phase/type、重放、取消及成功统计断言保持。上述范围不等于所有 Worker 或整图迁移验收，也不包含新增独立审查。

r5 native_fragment_network 的诊断读取夹具在相同 attempt_key 下返回第一条日志；TaskContext listener 附属诊断先于终态，因此读到了 phase=task_context_listeners，而实际后一条 failed 日志已有 engine_phase=prepare、engine_error_code=9（Serialization）、完整身份和原错误。现 diagnostic_line 明确等待同一 attempt 的 attempt_diagnostic 终态 failed/cancelled/succeeded，保原 phase/type、失败重放、取消无engine错误、成功timing/output totals等全部断言，不改Worker日志、错误或wire。两条实际证据取自原失败留存 `lemo-native-network-18043/second/logs/worker.log`；修正未重验。

读取与计数现复用同一 terminal_diagnostic 筛选，仍严格 count==1；不降低事件保留或改变生产诊断，补验待执行。

两轮只调整fixture终态筛选，Worker产品未变；不把listener附件删掉或混同终态，也不宣称整个调度/Worker已验收，未新增独立审查。
