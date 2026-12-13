# Task、原生片段、远端封装与结果协议

Worker 只执行 NativeTaskFragment。protobuf 操作码固定为 9，文本固定写入 `operation local_plan`，所有解码边界继续拒绝其他操作。protobuf TaskSpec 字段 5（local_plan）与旧字段 8 reserved 并在接收边界明确拒绝，即使同时携带原生片段也不忽略旧字段。

Worker 接纳 1–128 个独立布局的输出端口，每个端口可包含多个 Hash/Range 桶；全部端口共同提交、选择和重试一个 Attempt。公共定义见[TaskSpec / ResultManifest](../../../modules/cluster/protocol/include/lemo/protocol/task.hpp)和[NativeTaskFragment](../../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp)，编码见[task.cpp](../../../modules/cluster/protocol/src/task.cpp)。

Task 文本使用 `LEMO_TASK` 版本区分计算格式与附加合同。当前保存格式上限见[版本表](#协议对象和版本)，请求实际需要的能力按所用字段和计算形状推导。上限由 `current_task_protocol` 定义。例如 Task75 携带查询结果端口，Task119 携带受管表固定分区规格。原生片段、Region 子计算和输出合同共同决定最低 Worker 能力。编码与拒绝规则以 [Task codec](../../../modules/cluster/protocol/src/task.cpp)及本文对应格式说明为准。

RemoteTask 的 protobuf 字段 3、5 保留不用，接收时出现对应载荷必须拒绝；文本 Remote 的 has_publication 槽只接受 0，不提供上传发布载荷或恢复执行。表/Catalog 回执遵守各自独立格式。

<a id="ordered-outer-join-lineage"></a>

### 有序外连接的保留侧分区证明

左外连接使用 format 106，右外连接使用 format 107。片段只记录保留侧直接输出的路由键，Worker 恢复时从实际 Join 类型、绑定槽和成对路由键重算并检查来源。父 Join 校验完整、有序的键元组与实际 Hash bucket。源键不兼容时沿用 EnsureRequirements 的 Shuffle 路径。现有无输出证明的 format 72/92 与内连接 format 99 保持各自的解码合同。新片段需要 Task117，与 RoundRobin 输出组合时需要 Task118。


内部 RPC 使用生成的 protobuf；下文版本号是保存格式及能力门禁，不是网络文本信封。

Master 在当前计划中按 Stage 和计算变体持有 `StageTaskBase`：公共原生计算由受检工厂一次生成不可变 `TaskComputationBase`，保存独立受检值、精确文本编码、最低协议能力及已解析的 Region/输出映射。工厂先验证对象，按需解析 Region 一次，再生成保存编码；不通过文本往返构造内存对象。编译期结构化 Region 使用与外部解码相同的图约束，持有受检子计算；内部校验展开复用这些子对象。可变片段与附加对象完整内容不一致时重新验证；附加对象不进入 wire。逐 Task 校验直接引用基底中的 Region，只检查自身绑定和输出布局，不重新解析公共载荷。每个 Task 只绑定自己的身份、输入、输出布局和表输出合同；`TaskSpec` 的独立片段与共享 base 只能存在一个。计划修订安装后撤销 base 索引，已在途 Task 继续持有原版本；不跨查询复用。支持可选 Worker 定义缓存，协议及生命周期见下节。

本地 `make_remote_task_snapshot` 仅对 Task 增量使用私有绑定 codec，保留原解码器的身份、版本、字符串、输入覆盖和容量检查；省略的不可变 base 字节仍计入原 16 MiB TaskSpec 总预算。Remote 外壳复用信封校验并保留 Endpoint 检查、源占位/缺省 fallback 规范化、Remote7 摘要补全和 Remote8 全部 Exchange 摘要覆盖。公开 codec 不提供跳过外部计算校验的入口；独立 Task 仍走完整原路径。

旧节点和关闭 `task-definition-reuse` 时仍发送完整 protobuf 请求。支持 `task_definition_protocol=1` 且已报告安装当前 registration 的托管节点可使用 `SubmitDefinitionTask`：首次完整计算与独立绑定一起提交，后续请求携带定义指纹与绑定；计算载荷和绑定内的 inline fragment 不能同时出现。原完整 `SubmitTask` 保留，公开完整 Task codec 不接纳缺失计算的值。直接/静态登记及尚未安装注册关系时，调度视图使用完整请求；raw capability 仍保持同 incarnation 不变。新增定义信封若超出现行消息预算，在客户端直接回到原完整请求，不收窄旧合法请求域。

### Worker 公共计算定义复用

定义指纹由 `lemo-task-definition-v1` 域及完整 NativeTaskFragment protobuf 值生成，包含原生版本、引擎/build、Schema、Region 与计算合同。Backend 为该查询派发域独立生成 owner，作为正式字段发送，不借用诊断 master_session。缓存键为 registration、owner、query、Stage 和指纹；incarnation 在每次 RPC 外围检查。相同内容的 variant 可共享，变化的内容必须换指纹。输入位置、完整 Exchange/Broadcast 证明、输出与表写合同仍逐 Task 传递和校验，最低 Task 能力按完整绑定推导。

首发完整请求仍直接沿原 Task 接纳执行；缓存额度拒绝不增加一次回退 RPC。后续引用必须先借用受检 base，再校验动态绑定并生成原 canonical；公共计算的外层转义字节可按[Worker精确重放凭据共享](../../design/worker.md#worker-精确重放凭据共享)惰性复用，动态字段及精确比较保留。重复完整定义必须逐字节匹配缓存中的protobuf表示，不能只凭definition_id命中。完整与引用请求最终交给同一 TaskRuntime；同 Attempt 不同内容仍拒绝，终态回执不改为只比较摘要。引用 miss 明确表示本次未新增接纳，不能覆盖先前发送未知；同身份、同目标完整回退一次后使用原重试/排空规则。坏指纹、非法绑定及围栏失败不是 miss。

Task提交客户端将已构造的protobuf请求移动给在途RPC，由RPC持有至回调退出；正常发送不再深拷贝一份请求。提交回复未知时，沿原重试次数从保留的不可变Task及原完整/引用模式重建，保持同一incarnation、Attempt、base身份与动态绑定；引用miss仍按原完整请求回退。旧节点已触发的辅助字段省略在重建后保留。重建不重新发现位置、不重新取得当前计划，也不改变原截止时间、发送额度及未知接纳判断；此优化不新增共享请求缓存或wire版本。

Master 按精确 Worker 注册代与定义合并首发，等待者仍持有原派发计费，通过完成事件恢复；取消 Stage/Query 立即结束未发送等待者。等待及回退不重置原接纳期限，不增加线程、Worker 发送额度或缓存本地性优先级。驻留确认仅作提示，miss 后该查询内的对应提示退回完整请求，不循环补装。Worker 只允许同键一个缓存装载；重复完整调用在装载未完成时仍可走独立完整校验/接纳，不阻塞控制线程等待缓存。

Master 的 Backend 描述符索引每查询最多 256 项、保守计费 32 MiB。达到上限时按最近使用顺序优先回收最久未用且仅由索引持有的项。首发等待、在途调用和重试持有的描述符继续计费。回收仅移除 Master 的序列化描述符，Worker 的驻留提示独立保留。再次需要时由原不可变计算重建相同指纹，不能容纳时沿原完整请求回退。查询遥测开启时，`task_definition_bypass` 记录回退原因和请求大小。

缓存与 Task/输出权威分离：清除索引不取消执行，计算 miss 不构成 FetchFailed。查询关闭、注册退役先围栏再清除索引，迟到装载不能复活；运行 Task 持有不可变 base 的同时保留计费，最后一位持有者退出才归还。重启无持久缓存；DAG 输入丢失仍走原恢复，同内容可复用，新计算采用新指纹。缓存内存边界及配置归 [Worker 设计](../../design/worker.md#worker-definition-cache)，正常执行与输出选择不因缓存命中跳过围栏。

### Broadcast 公共输入元信息复用

`broadcast_metadata_protocol=1` 仅在当前精确注册关系已安装、定义引用能力也可用时开放。`broadcast_metadata_reuse` 默认开启；关闭、旧节点、PartitionPairs 或不合格绑定保持原请求。首批只复用 Coordinator 标记的普通 Broadcast 完整输入集合，端口、绝对输入索引、顺序和重复 occurrence 必须一致；不提供通用索引重映射，不改变输出选择或读取范围。

`SubmitDefinitionTask` 的 `metadata_id/metadata` 携带整份 Broadcast 描述包或其引用。包内保存完整 BroadcastObject、对应端口、按索引排序的 TaskInput/RemoteFile、全部选中摘要及空块证明；binding 保留完整输入槽位和端口，对被引用的输入/文件仅保留空占位，不能同时携带另一份值或摘要。专用恢复 codec 检查精确覆盖与信封形状，再由原完整 Task/Remote 合同检查 Schema、生产 Attempt/incarnation、版本和端口。完整 codec 不接受省略输入，规范重放和 TaskRuntime 仍只消费完整请求。

原 `BroadcastObject.version` 是位置无关的内容身份，保持不变。`metadata_id` 是 `lemo-broadcast-metadata-v1\n` 加完整 protobuf 描述包的 SHA256，另覆盖主备 endpoint/key、输入路由和空块；位置改变产生新元信息身份，仍可复用同一内容版本的数据缓存。缓存按注册代、独立 owner、Query、消费 Stage 和 metadata_id 隔离；owner 不取自 advisory 日志。

Master 的请求工厂在创建时固定持有一代不可变选中输出快照。普通 Broadcast 按计算变体、完整端口路由、绝对输入索引和生产者坐标精确分组；同组首次串行物化完成描述构造、校验、公共 protobuf 编码和 `metadata_id` 计算，后续 Task 复制受检原生字段并只编码动态绑定。并行准备只读该描述，不增加加载等待、线程或 RPC。公共描述的复用不省略动态请求校验；客户端使用前精确核对身份、Schema、输入、位置、摘要和生产者证明，内容不一致明确拒绝，不能凭指针或摘要放行。完整 native 请求仍保留，完整 codec、旧节点和大信封回退不变。

辅助描述额度独立于原派发额度：`LEMO_MASTER_BROADCAST_DESCRIPTION_BYTES` 默认64MiB、`LEMO_MASTER_BROADCAST_DESCRIPTION_PER_QUERY_BYTES` 默认32MiB，零值关闭；进程最多1024组、Query最多256组。首次构造前非阻塞预留，使用选中字段与Schema的保守估算×128+64KiB及分组键计费，并核对构造后的保守字节数；计费是保留元数据的逻辑上界，不是进程RSS。分组与首次构造另限4096个输入/端口/索引/类型工作项；超限、额度不足、竞争接纳失败或带范围的绑定保留原逐Task路径。不得持额度等待更多空间。描述和在途请求保留额度凭据，最后持有者退出才归还；每个Task仍按完整逻辑请求计费，原发送许可和公平策略不变。

Stage退休、取消或DAG重算不更新旧描述。工厂退出后不再发布新请求，在途准备按原轮次围栏丢弃或排空；Query取消在物化循环及发布前后协作检查。新执行轮次/AQE计划创建新工厂和新快照，即便Stage ID相同也不跨代复用；旧快照存活只保证读取生命周期，不证明当前有效。已有主备位置读取不改变描述，位置内容变化通过原失效/重新选择路径形成新描述及`metadata_id`，不新增位置权威。

Worker元信息缓存保存受检、不可变的原生公共输入描述，以及用于完整提交精确比较的原protobuf表示字节；不保存首次Task的计算定义、Attempt、结果意图或总输入槽数，其canonical公共正文可沿独立replay额度复用，规则见[Worker精确重放凭据共享](../../design/worker.md#worker-精确重放凭据共享)。首次完整描述沿原恢复和完整Task/Remote校验构造缓存值；引用命中先检查当前Query/Stage、精确端口路由和空占位（含未知字段），再直接复制原生公共输入、位置、摘要与生产证明，完成动态字段解码后仍执行原完整校验。部分绑定不从协议内部逃逸，不开放跳过校验入口。同一元信息可用于普通输入数不同的合法绑定，每个Task都重新检查与当前计算定义的Schema/端口匹配。重复完整提交除指纹外还须逐字节匹配原protobuf表示；指纹不是精确比较的替代。

首次加载沿原缓存发布资格：同键一个loader可以发布；其他完整请求不等待，独立走完整恢复与校验，纯引用遇到Loading按原missing处理。不承诺所有并发冷请求只解码一次。原wire×128+64KiB计费、64MiB总量/32MiB每Query、256条索引和4个loader上限保留，并核对原生描述的保守保留值估算；超额不驻留，完整请求仍合法。原生值不回持缓存lease；借用仅覆盖RPC恢复/接纳，最终Task独立拥有完整字段，不新增Attempt生命周期的元信息持有。空闲淘汰和Query/注册清索引不提前归还借用额度；发布时复查原Worker围栏及加载generation，旧loader不能复活已清索引。

客户端以计算定义和元信息身份的完整组合合并首发，首次提交顺带安装，不增加预安装 RPC。只有两者均确认驻留才使用该组合的引用；不同组合不交叉持有加载所有权等待。Worker 分别缓存受检不可变值；同键重复完整提交可以不驻留而正常执行，不在控制线程等待 loader。全部引用恢复后才接纳，任一缺失回复 missing，沿原绝对期限同身份完整回退一次；先前未知提交仍保持未知。非法指纹/覆盖/绑定不是 miss，不能降级吞错。新信封超过现有消息上限时发送前回退原完整请求。

Stage/Query 取消复用原未发送等待者退出及在途排空；单个等待者保留自身期限。驻留提示只是辅助索引，不影响 offers、FIFO、发送许可或完整逻辑字节计费。元信息缓存与 Broadcast payload 缓存独立：元信息 miss/额度拒绝不报 FetchFailed，数据读取仍沿原全局/owner 额度、主备切换及精确输入失败恢复。unpersist 可重新加载，destroy 的既有 payload 退役标记不能被元信息引用或完整回退绕过；此路径不新增有效版本权威或提前退役策略。

Query 关闭及注册替换先安装原围栏再清理索引，加载代号阻止迟到发布；重启不继承缓存。DAG 仍从 OutputTracker 的选中快照构造请求，新生产 Attempt 形成新描述；陈旧失败和共享生产者重算继续由原 DAG/TaskSet 围栏判断。不得混合旧元信息与新选中输出。

固定上游为 Spark v4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：已读 `MapOutputTrackerWorker.getStatuses/updateEpoch` 的按键首次获取、Executor 缓存及恢复失效，`TorrentBroadcast.readBroadcastBlock` 的同对象加载锁与完整发布；已读 `MapOutputTrackerSuite` 的注销、远端广播获取和销毁描述拒绝，以及 `BroadcastSuite` 的多线程、单实例和 unpersist/destroy 测试。采用共享不可变元信息、精确版本及完整发布约束；保留 lemo 首次 Task 顺带交付、选中 Attempt 身份和注册围栏，不引入拉取服务、全局 epoch、Torrent/P2P 或新执行阶段。未执行上游测试。Master公共描述复用另采用 `ShuffleStatus.serializedMapStatus` 的一次序列化缓存与 `invalidateSerializedMapOutputStatusCache` 的失效约束；适配为请求工厂内不可变快照，不迁入全局epoch或可变位置服务。Worker命中路径复用已恢复的原生公共描述，采用 `MapOutputTrackerWorker.getStatuses` 的缓存反序列化结果机制；保留非阻塞控制线程，未搬入其阻塞加载锁。Task公共字段复制、完整请求校验、动态canonical编码和最终请求编码仍存在，未测端到端收益。



Worker接纳后的canonical可用私有分段凭据共享公共字节；wire与保存编码不变，完整和引用恢复后沿同一精确比较，额度拒绝/超大请求仍使用原完整字符串。生命周期及兼容合同见 [Worker精确重放凭据](../../design/worker.md#worker-精确重放凭据共享)。


## 协议对象和版本

| 对象 | 当前最高版本 | 职责 |
|---|---|---|
| Task | v119 | Query/Stage/Task/Attempt 身份、输入、原生片段、输出端口和布局 |
| Remote | v14 | 输入定位、来源分类、全部 Exchange 摘要和独立缓存资格；旧发布槽只接受占位值 0 |
| Result | v7 | 完整 Attempt 输出清单、物理输出格式、表输出及匹配行数；按实际字段选择 v2–v7 |

Task 78 在既有 Task 外层携带受管表的 BIGINT identity 源字段 ID，可组合固定 Parquet 字段 ID 的 Task 77。仅受管表末端 Single 输出使用此格式。Result 的输出文件序号从零连续，允许一个成功 Attempt 交付多个候选；每个文件的 URI 由原 Attempt 和序号确定，真实分区值由 TM 验证 Parquet 后写入 Iceberg。旧任务格式和普通 Shuffle 布局继续按原合同验收。

Task 79 在 HDFS 分区写入时携带上传登记服务地址。Worker 在首个 CREATE 前登记已封存的完整候选清单。

Task 80 携带 COW UPDATE 的匹配行数合同。Task 81 为未分区 HDFS 内表的原生写入携带上传登记服务地址，可包装普通表输出或 Task 80。候选仍用原单文件 Attempt 路径。Worker 在 CREATE 前登记文件摘要，收到 inode 后先向 TM 绑定再发送数据。

开发阶段 Master 和 Worker 使用同版本。所有 Worker 广告当前 Task 协议版本。原生 HDFS writer 是构建能力，Worker 在接纳要求原生表写入的任务时直接检查。gRPC 提交沿用 `TableOutput.upload_registry`，Task 81 文本用于任务快照和 Attempt 精确重放比较。
原生格式 1 提交前须确认 Task 至少 6；格式 2/Hash 要求至少 7，不降回 LocalPlan/SQL。
同 incarnation 不得更改计算协议能力，见[Registry 校验](../../../modules/cluster/membership/src/registry.cpp)。
编码器按原生片段实际字段选用兼容版本；
未知能力必须拒绝。此兼容检查不等于一般混合版本滚动部署验收。

逐版条目中的版本和能力上限描述各格式引入时的基线。当前 Worker 广告 Task119 / Remote14；成员注册按 [Registry 校验](../../../modules/cluster/membership/src/registry.cpp)准入，派发再核对具体请求所需能力。内部 RPC 使用 protobuf，表中的最高版本指文本保存格式。

旧 SQL Task 专属的 compute-profile 文件、Profile RPC 和 master 自动收集回调已删除；AttemptTimings 与选中输出统计继续沿现有接口提供。

计划内批量校验按 Stage/variant 复用受检不可变 `StageTaskBase`，直接读取外层 Region/内部叶的绑定视图，检查输入、端口、输出布局及动作约束，不构造临时 TaskSpec 或虚构身份/路径。快照保留这些base供描述、派发和结果验收共享，不逐Task复制计算payload。实际派发仍绑定真实身份、路径和输入；真实 TaskSpec 入口在共享绑定规则之外完整检查身份、实际位置及字节声明。输入绑定变化仍重新检查；计算或表输出合同变化重新创建base。`TaskSpecValidator` 保留给独立值调用者，只复用最近一次完全相同片段的合法性检查；计划和运行请求路径分别逐项检查所在边界的动态合同，失败不更新证据。没有跨查询计算复用；Worker可选驻留定义按上节复用。Worker接纳中的[单请求计算复用](../../design/worker.md#admission-computation-reuse)沿既有不可变base实施。独立片段的公开编解码和网络入口仍完整校验。


### Remote9 广播对象

`RemoteTask.broadcasts`（protobuf 字段 9）携带完整 BroadcastObject：逻辑 id、不可变 version、消费 port、Schema 和有序块引用（input、生产 TaskIdentity/incarnation、输出 port/partition）。对象内容、大小和摘要的版本证明独立于 RemoteFile 位置；更换生产 Attempt 必须更换 version，重路由输入索引或更换同内容地址不改变 version。对象覆盖必须与整个消费端口的非空输入及 Schema 一致，空域仍携带 Schema，重复出现不得省略。所有缓存资格都须被对象覆盖；仍保留 Remote7/8 历史解码及低层独立块测试适配；当前 master 派发完整对象，当前 Worker 拒绝缺少对象的逐块广播接纳，以免绕过对象退役。

文本 Remote9 在 Remote8 空 `native_write` 槽后增加 `broadcast_objects`，纳入同 Attempt 规范内容；本地 snapshot、文本和 protobuf 均保留对象。广播对象引入时的最低能力是 Remote9；独立客户端对对象请求检查 Remote9 能力，旧端不能静默忽略对象合同。无广播对象的文本仍可用其既有最低版本。对象身份与驻留/退役的职责由[通用 Broadcast](../../design/execution/shuffle.md#通用-broadcast-对象共享与生命周期)维护。

## 身份与发布

Worker 接纳后的行为与本地成功条件见[执行功能契约](../../design/worker.md#task-execution-contract)，原生片段到单机 engine 的组件链路及代码问题见[执行架构](../../design/worker.md#task-execution-architecture)。

当前 Task/Attempt 的请求快照、结果选择和 Stage 轮次只保存在 master 内存。正常执行不写恢复回执，也不从目录重建查询；编码与结果验收仍适用。[当前边界](../../design/master.md#45-aqe-的持续迁移与验证边界)。

`query/stage/task/attempt` 标识执行，Worker incarnation 和注册关系区分进程实例。相同 Attempt 和规范描述重发幂等；不同描述不能复用身份。只有关闭完整文件并生成成功清单后才报告成功，调度器验收并选择一个完整 Attempt；失败/迟到输出不参与结果。

`RemoteTask.log_context`（protobuf 字段 8，类型 AttemptLogContext）仅携带可选的 request_id、stage_round、master_session。它不进入 TaskSpec 或 Remote8 规范文本，不增加 Task/Remote 版本，不作为重复接纳内容、Stage 状态、恢复或校验依据；非法诊断文本丢弃，缺失上下文不拒绝合法计算。同 Attempt 首次接纳后诊断值固定，重放只补足原执行确认，不能覆盖已有日志上下文。旧 Remote8 文本工具往返会丢弃这些诊断值，不据此声称新的 Stage 执行协议或混合版本滚动兼容。身份含义及日志传递见[运行日志身份作用域](../runtime-observability.md#身份作用域与显式传递)。

数据端口、目标 Schema、分区编号、文件大小及摘要按相应格式校验。输出清单不授权表提交；表适配收到选中候选并确认原生提交后，才能报告写入成功。

扩展分区 nested-loop Join 使用格式34/Task44（纯标量）或格式35/Task45（原生 codec 载荷），明确携带 streamed/build 端口；格式20/Task29的 Inner 非等值证明不变。分区 DISTINCT ON 使用格式36/Task46，要求单来源 HashDistinct 完整组和 composition 标志，Worker 复核实际 DISTINCT_ON 目标及原生选行区域。格式36不取得其他复合、窗口或子查询能力。格式36的 DISTINCT ON 标识优先于格式30的通用 codec-bearing HashDistinct；带原生宽类型时仍保留格式36及其 state_codec，不得降成普通完整元组去重。Worker 继续重证真实 DISTINCT ON 目标与来源。嵌套 region 逐叶解码并提升到最高 Task 能力，禁止旧版本信封隐藏新叶节点。

### Task v51/v52 逐种子生成器

格式41要求 Task51；带无损 codec 的格式42要求 Task52。要求 generators 标志、单固定来源 RowLocal、codec 与格式严格一致，禁止其他图功能、TopN/Range/Hash/Map/Broadcast 角色或 lineage 混用。Worker 从实际内置三 BIGINT streaming generate_series 树重证唯一局部种子输入；无 projected_input 的连续全输入 ordinality 仍拒绝此分区域。原格式16保持完整域。常量单种子分片使用普通 UnionAll/Project 与这些原生生成器，不新增端点 wire 或输出选择状态。

### Task v49/v50 局部排序及有限候选

格式39要求 Task49，带无损 codec 的格式40要求 Task50；两者只接纳单来源 RowLocal，禁止 Hash/Broadcast/Map 角色、TopN/Range 元数据及其他图能力混用。codec 标志必须与格式40一致。Worker 重建实际树后只允许 Project/Filter/Sort 单子链与最多一次常量正 Limit，局部 offset 必须为零，输入必须是唯一登记代理；聚合、Window、Join、独立种子与 OFFSET-only 均拒绝。冻结的物理计算区分局部候选、最终 Limit 与逐分区有序程序；候选的最终 N+offset 配对和完整消费在物理图校验，最终 Limit 仍通过完整域执行。旧 RowLocal 格式不能冒充此能力。

### Task v82：显式 local Sort lineage（format66，实现待验证）

format66 是新增资格的 wire 唯一标识，复用 `native_join_keys` 中的显式 `state_codec` flag 和 `native_lineage` 的输出字段→来源端口/字段映射，不增加第二个可独立切换的 wire bool。只允许 RowLocal、单来源、实际包含 Order 的 Project/Filter/Order 单子链；不混入 Limit/Offset/TopN/Join/Aggregate/Window/Set/Generator/Range、Hash/Map/Broadcast 角色或来源重组。旧39/40不携 lineage，继续沿原49/50及原 matcher；格式65 另由后续[Task86 有序 Inner Join 合同](#ordered-inner-join)管理，不能仅凭 Sort66/82 能力认定支持 SMJ。

Native owner 在 encode 与 restore 使用同一 matcher，从实际 bound ColumnBinding/Slot 逐层追溯每个直接输出的来源和完整 native 类型；Project 计算列不提供 lineage，Order/Filter 只能传递真实 binding，最终 lineage 必须与重新计算结果完全一致。native aggregate state 只可作为同 native 类型的直接非 key payload，不能充当排序/Hash键；相同 BLOB carrier 本身不构成 state 或 key 身份。协议值层只验证非空、唯一、字段/端口/类型等结构，不能从 carrier 猜 AggregateState；实际语义由 native restore 重证，不能以 wire metadata 自证。

Driver 的既有 Final54/56 Narrow 证明可沿实际 Sort66→Hash reader21/28 的准确映射继续回溯到真实 HashShuffle，完整 key tuple、Hash family、来源字段及 bucket 归属仍须一致，state/producer/phase 证书不变。普通map Partial不因格式新增而获得继承桶证明，Final不伪装RowLocal，不新增Task/Stage物化。消费范围见[SortAggregate交接](../spark-plan.md#local-sort-lineage-codec-decision)。

format66 最低 Task82，包含它的 Region 取所有子计算最高能力；最终选择该fragment后，即使经原Task75结果端口或ordinary sparse封装，required能力仍为82，旧Worker81在dispatch前拒绝。只补本范围已有封套交接，不自动开放其它表写/read-schema wrapper组合。`task_protocol` 的结构往返、Region/result/sparse/Protobuf/snapshot与旧Worker拒绝，以及native Sort tests的实际映射/篡改恢复场景已准备，尚未构建或执行该修订制品。

### Task v47/v48 分区闭合区域

格式37要求 Task47；带原生 codec 的格式38要求 Task48。复用 MapPipeline scope 的 `probe_port/build_ports` 布局，保留闭合树实际包含的 subqueries、composition、window、values 等功能标志；去相关后的普通 Left Join/敏感聚合闭合区域不伪造 subqueries 标志。禁止 join_keys、TopN/Range 元数据、Hash 键、Broadcast 二元角色或输出 lineage 混用。codec 标志必须与格式38严格一致，所有来源恰好具有一个 probe 或完整 build 角色。

该格式不借用格式22的普通 map-join lowering。Worker 从真实原生树重证唯一 row-local probe、来源不越域重读、完整 build 覆盖、确定性及保留外层行的 Join 方向；字段、codec 和 Delim 域仍逐项检查。旧格式15的 Single 约束、旧格式22的 join_keys 及功能限制不变；新叶嵌入 region 时提升整个 Task 的最低能力，低版本 Worker 在派发前拒绝。

## 局部分组能力

无状态局部分组使用原生格式46/Task56/scope19 `PartialGroups`，与主线已发布的 Task41 内部嵌套存储、scope18 `RangePartialBounds` 分开。Worker 恢复时仍证明单来源、普通非空完整分组、无聚合调用和逐行输入，不能沿旧格式接纳新能力。

## RangeSort 输出字段证明

原生格式45/Task55 在已有 RangeSort 合同上增加 `NativeRangeContract.output_keys`（protobuf 字段8；文本 `native_range_output_keys`）。`keys` 继续指排序输入位置，`output_keys` 指投影后的输出位置，不能把两者当成相同下标。Worker 沿真实投影、原生 codec 和 Order 来源逐键核对字段身份、方向与 NULL 顺序；位置、类型和原有完整 Range 输入校验保持不变。

仅在 Offset 消费边界且全部排序键仍出现在中间输出中时选择此能力，末端公共裁列可以继续使用旧格式33。下游有序 Offset 要求 Apply 键与上游已证明的 output_keys 一致，而不是直接比较排序输入下标。格式45允许既有无损 codec 标志，并要求非空、完整的输出键合同；旧格式不得附带该字段。原生 region 可承接格式45并将最低 Task 能力提升为55，仍禁止嵌入 Offset 阶段。

## 分布式 OFFSET-only

原生格式43/Task53 和带原生值 codec 的格式44/Task54 携带独立 `NativeOffsetContract`：Count、Prefix、Apply 角色，原始 offset，数据端口、元数据端口及完整排序键/计算类型身份。文本 `native_offset` 与 protobuf `NativeTaskFragment.offset`（字段24）对应；每个键包含位置、方向、NULL 顺序和类型身份。格式与 offset 字段双向绑定，codec 与格式44严格相等，旧 Worker 不接收新能力。

Count 为单来源 RowLocal，Prefix 为单来源 Single，Apply 为唯一数据 probe 加完整 metadata build 的 MapPipeline。三者不允许混入其他业务算子能力；Prefix 只允许已证明的 SUM ROWS 前缀窗口。这里的 ROWS 帧属于已有基础窗口族，不设置扩展 window_frames。MapPipeline 复用端口角色，不进入格式22的 map-join lowering。

Worker 对真实原生树检查固定 COUNT(*)、任务身份回调、SUM 的参数/帧、跳过量算术公式、metadata 的本 Task 等值选择和原生无界 Limit。Apply 必须只返回原数据字段，有序消费必须显式按全部计算类型排序，不能比较 BLOB 运输信封。任务编号来自现有 TaskIdentity 的 task_id，经连接局部上下文提供；缺少上下文时报错，不默认为零。未携带新能力的原生树不得使用该内部函数。

执行计划必须证明计数和截断读取相同已物化分区、计数及广播完整无重复、有序前缀与 Range 桶顺序一致。Offset 阶段不能嵌入格式26的 region，不能更换原生计算变体；数据与计数输入不接受部分文件范围。机制职责与保守边界见[物理设计](../../design/planning/operators.md#offset-only-的分区计数前缀)。

## Task 外壳兼容

| 版本 | 新增内容 |
|---|---|
| v1 | 已退役，拒绝解码；不保留 SQL Task 或旧模分区规则 |
| v2 | 已退役，拒绝解码 |
| v3 | 已退役；当前输入范围由原生 Task 合同描述 |
| v4 | 已退役；当前表输出使用原生 Task 合同 |
| v5 | 已退役；当前 Range 由原生片段合同描述 |
| v6 | DuckDB 原生逻辑片段，仍使用 local_plan 操作及既有 Attempt/Result |
| v7 | 原生格式 2 的分区执行合同与 Hash 输出；旧图编码已退役 |

字符串使用 `std::quoted`，不是 JSON。路径、计数、输入范围、Schema、版本、输出覆盖和尾随内容由 codec 与验收层拒绝检查；不能忽略范围后读取整个文件。源文件行号属于各文件，不能当作多文件全局行号。

### Task v6 原生片段

值定义为 [NativeTaskFragment](../../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp)，
不包含 DuckDB C++ 类型。前缀及身份后依次保存 `operation local_plan`、`table_output 0`、
`output_directory`、`native_fragment FORMAT ENGINE BUILD HEX_PAYLOAD`、`native_sources N`，
逐来源 `native_source PORT IDENTITY` / `native_schema`，然后 `native_output`、
已有 input_ports/output_ports/inputs。每个输入仍显式编码 `range 0`。
原生二进制逐字节转成小写 hex 后再引用，不以 NUL 结尾、不使用 SQL。

格式 1 使用引擎 v2.0.0，build identity 固定源归档 SHA-256 和 lemo 原生接口版本；
不匹配在解码/执行前拒绝。原生 payload 最多 1 MiB（hex 2 MiB），来源最多 128，
port 限于 1..128，identity 非空、无 NUL、最多 4096 字节；Schema 沿公共合同校验。
接收后还须由原生 codec 检查实际函数、来源标签、输入类型/列序及结果签名。
它使用已有受信任 Task 通信边界，不是向任意客户端开放 DuckDB 原生反序列化接口。

原生 I/O 内部载荷 v2 在计划之外携带[查询语义环境](../planning-kernel.md#查询语义环境的固定与执行交接)。该内部版本与 Task 外层版本、算子 format 分开；旧 I/O v1 拒绝，不能用默认环境补齐。Worker 在绑定原生类型、恢复函数/计划前按固定环境校验并安装连接设置；组合区域各节点及最终执行连接保持同一环境，重试保留原载荷。它是编译元信息，不是 Task 行数据编码，也不代表任意扩展/UDF 已跨 Worker 合法部署。

首个网络实现只支持完整已暂存 Parquet 文件或有类型 empty；不接受 URI、range、
Hash/Range 输出、表输出、legacy 计算或同时提供 LocalPlan。只有一个 port=0、Single 输出。
来源/输出身份、文件传输、资源、取消和 Manifest 发布继续使用既有流程；
原生片段不自行选择 Attempt 或回读 latest。格式 1 保留以上限制。
后续格式 2 见下节；首片证据见[网络片段记录](../../work-items/duckdb-native-network.md)。

### Task v7 原生分区合同

原生格式 2 保留 v6 字段，在 `native_output` 后新增
`native_partition scope key_count`，然后每个键为 `native_key port field_id`。
scope 为 Single(0)、RowLocal(1)、HashJoin(2)；Single/RowLocal 无键，
RowLocal 必须一个来源；HashJoin 必须两个不同来源、两个同类型整数键。
字段使用来源 Schema 的字段 ID，不是 DuckDB 表索引或输出序号。
Worker 在输入替换前从实际原生图重新推导合同并比较，拒绝不符载荷。

输出仍只有 port=0；可为 Single 或 Hash，Hash 桶数 1..4096、partition=0、
键必须存在于输出 Schema。使用既有 ShuffleWriter/DuckDB Hash，空桶也发布带 Schema 文件。
不增加 URI/range、Range、表输出或任务内第二套发布路径。
Task v6 只接受格式 1，v7 只接受格式 2；客户端须确认 Worker Task 能力至少 7。
Stage 端还需证明任务数、输入域、分区覆盖与成对 Join 布局，见
[执行图格式](execution-plan.md#原生-stage)和[实现记录](../../work-items/duckdb-native-hash-stage.md)。

### Task v8 分组聚合分区合同

原生格式 2 新增 scope HashAggregate(3)：必须恰有一个来源和一个来源字段键；
键使用完整公共类型，Worker 从实际普通 Aggregate 的分组表达式和来源绑定重新推导。
只有普通完整分组集、可证明的直接输入键才允许该合同；全局聚合、多个 grouping sets、
未证明的键保持 Single。历史 v8 多键分组用其中一个键共同定位，组内完整比较由 DuckDB 执行；当前完整元组协议见下方 Task v34。
表达式键由规划桥接在 Exchange 输出边界物化，不传递 SQL 或 PG 指针。

原生格式 2 的 HashAggregate 使用 Task v8，v7/v8 不能更改版本号相互重解释；
不含状态 codec 的原 Single/RowLocal/HashJoin 仍编码为 v6/v7，不改变已有 wire。
客户端在派发格式 2 HashAggregate 前要求能力至少 8，旧 Worker 明确拒绝，无降级重提。
状态格式和当前 Worker 最大能力见下节。

Worker 保留旧完整 Gather 聚合片段声明 Single 的兼容：实际图可证明 HashAggregate 时，
Single 是更强的完整域要求；仅允许此保守兼容。RowLocal、错误分组字段、全局聚合伪装
HashAggregate 等其他不符声明仍拒绝。输入完整性和桶归属由 Stage 校验承担，
HashAggregate 的多任务输入必须为匹配键的 Shuffle，沿用完整覆盖和唯一桶消费者约束。
实际源码与验证见[分组 Hash 记录](../../work-items/pg-native-grouped-hash.md)。

### Task v9 聚合状态片段

原生格式 3 沿用格式 2 的字段布局，表示载荷含固定 DuckDB 状态值 codec；所有该格式的
生产/消费 Task 均要求 v9，包括 scope 为 Single 或 HashAggregate 的最终合并片段。
当前最高能力见本页版本表，成员准入见[集群协议](cluster.md#能力准入的检查层次)。
客户端按片段格式/作用域检查最低能力，旧 Worker 在接收状态任务前拒绝，不降级重提。
Task v9 只接受格式 3；更改版本号冒充 v6/v7/v8 拒绝，旧片段仍按原版本读取。

新增 PartialAggregate(4) 作用域，只允许格式 3。单来源的局部聚合可以无 Hash 键；
融合在 Join 上方的局部聚合必须携带两个来源的成对 Join Hash 键，沿用同类型整数键、
一致桶域和完整覆盖检查。局部分组不要求此时同组共同定位，最终合并端仍须满足
HashAggregate 或全局 Single 完整域。Worker 从真实图的 EXPORT_STATE 聚合重新推导
作用域，不能用普通最终标量聚合冒充局部状态。

STATE_EXPORT 描述原生函数结果类型，不独立授权分布式 Partial。已选 CompleteAggregate 的导出聚合仍声明 HashAggregate（无组为 Single），两端由真实聚合组键/输入来源证明完整域；显式 Partial/Final 才允许局部状态，Final 原生片段内合并并计算最终值。

`lemo-native-13` 的 opaque payload 一次声明原生输入/输出类型及固定 DuckDB 逻辑图，两者必须一致。公开 Schema 对可无损存入 Parquet 的固定标量聚合状态使用底层列类型，顶层 HUGEINT/UHUGEINT（包括该底层类型的状态）使用内部 UUID 固定 16 字节载体，对可映射 STRUCT 递归使用原生嵌套列，对其他不支持的私有状态及 STRUCT 布局明确拒绝，不提供逐值 BLOB 回退；Task 输入源按批次读取固定 Parquet、恢复原生 Vector，Worker 在结果消费回调中适配输出。计算图不注册或插入自定义 pack/unpack 标量函数。私有列输入直接委托固定 DuckDB Parquet 的 global/local/scan 回调，在调用者的原生 pipeline 中读取、按批恢复 Vector；不再打开第二个数据 QueryResultStream 或共享串行取批次游标。固定文件先按完整 Schema 校验身份，再允许投影；仅未编码类型允许普通 filter pushdown，HUGEINT/状态的 UUID 存储排序不能冒充业务排序。范围读取由原生 file_row_number 比较与 Union 表达。保留 metadata-only footer 查询，不迁移全部 Parquet 统计或复杂过滤回调。

HUGEINT 的 UUID 只作为内部存储载体，不生成 UUID 业务表达式；计算图继续使用 HUGEINT。普通 UUID 文件必须经过完整原生类型校验，不能仅凭相同物理列类型冒充该载体。NULL 沿列 validity 传递；其 Hash 合同使用实际 UUID 存储类型保证同值同桶，不宣称与旧 BLOB Hash 相同，不提供排序证明。

UHUGEINT 的 UINT128 与 UUID 的 INT128 对象类型不同，因此只在 Task I/O 局部引用上展平后整批复制固定宽度对象表示和 validity，不进行数值 cast 或逐值序列化。完整真实类型仍由 footer 校验，HUGEINT、UHUGEINT、业务 UUID 不能互相冒充。

固定标量状态及 HUGEINT 的列缓冲区直接通过 `Vector::Reinterpret` 引用；NULL validity 与选择向量保留，不进行逐状态 BinarySerializer 编码。所有含私有类型的输出文件在现有 Parquet footer 的 `lemo.native_io.v1` 中写入版本、固定构建和完整原生列类型（上限 8 MiB）。读取端在列裁剪前校验每个文件的完整身份与物理 Schema，再按投影恢复原生状态；缺失、重复、NULL、错配、损坏或尾随元数据拒绝。空输出分区同样携带元数据，显式空输入没有文件或数据批次。固定构建已更新为 `lemo-native-13`，旧 Worker、native-3/native-4 文件不能混用，不新增 Task 字段、独立元数据文件或输出选择权威。

私有状态只允许无损原生列布局，不允许逐值单值 Vector、BinarySerializer/Deserializer 或 BLOB 信封。文件级完整类型/构建元数据保留，但不在每个值中重复携带。可选部分聚合在建立状态阶段前检查布局能力，不支持时继续原完整组聚合；显式要求不支持的私有列跨 Shuffle 时明确拒绝。

PP 的 AggregateState/NativeValue 角色及状态签名继续随冻结模板和 Stage 校验；状态不得作为业务分区/排序键或公共结果。规范私有值的相等载体/信封保持等值共同定位，消费端恢复原生比较；不宣称字节 Hash 等于原生 Hash，也不按信封排序。纯传递片段同样遵守输入输出适配，不再依赖计算图中的 codec 剥离逻辑。

不新增 Task 外层字段或改变 Attempt/Shuffle 布局；旧 Worker 因固定 build 身份不符拒绝 native-9 片段。格式 3 的状态能力标记现在与真实图的原生私有输入/输出类型核对，不能降为普通格式 2。状态只用于匹配引擎/构建的临时交接，不承诺跨 DuckDB 版本持久兼容；无进程指针或聚合器内存布局复制。源码依据为固定 DuckDB v2.0.0 的 Vector::Reinterpret、ArrowTableFunction 的全局/局部扫描状态，以及状态导出/计数/SUM/溢出测试；本项目对顶层 HUGEINT 引用 UUID 列缓冲区，经现有固定 16 字节 Parquet 路径无损交接，避免 HUGEINT 默认转 DOUBLE；UHUGEINT 在 Task I/O 以批量对象表示复制交接 UUID 固定列，不支持的私有布局明确拒绝列式交接，不改 DuckDB 单机计算。

## Task v10 Join 分布复用的完整聚合

原生格式 4 沿用格式 2 字段布局，不含状态 codec，仅用于 HashJoinAggregate(5)。
格式 4 的该作用域使用 Task v10；旧格式 1/2/3 与 Task v6/v7/v8/v9 合同保持，不能通过
修改版本号相互重解释。客户端在派发前检查最低能力；当前最高能力见本页版本表，成员准入见[集群协议](cluster.md#能力准入的检查层次)。

片段保留完整 Aggregate/HAVING/Project，两个输入仍是成对 Join Hash 端口。Worker
从实际原生图重新证明普通分组键继承同一个 INNER Join Hash 等值键，再提取两侧
同类型整数输入键；computed/cast、外连接、全局及未证明分组形状不获此作用域。
Stage 仍核对相同桶数、键类型和完整生产者覆盖，不凭载荷声明跳过检查。
此格式不新增输出分区事实，也不开放 Narrow 边；详见
[Exchange 复用记录](../../work-items/native-exchange-reuse.md)。

## Task 与 Result 字段顺序

当前[Task codec](../../../modules/cluster/protocol/src/task.cpp)按字段顺序解析，不能忽略未知字段。类型化 Task 在前缀、执行身份和 operation 后编码表输出信息（若有）、output_directory、原生 native_fragment、input_ports、output_ports 和 inputs。输入为本地 input/path/bytes、object/URI 或 empty；object URI 可为 S3/HDFS 或显式共享本地 file:///（[部署契约](../scan-planning.md#显式共享本地文件)），共享本地不携带网络源；原生版本保留 range 标志以及 table_output 0/1、可选 `table_port`/table_schema 的字段顺序。

Result 前缀和相同执行身份后是 operation、可选 table_output 标志、`status succeeded` 与 outputs。v1 每项为 partition/path/rows/bytes；v2/v3 在 partition 前增加 port，v3 要求 LocalPlan 操作且 table_output=1。v4 的每项输出另带 URI 和 SHA-256。表写入的 v4 回执在 status 前保存 table_output=1。未携带该标志的 v4 回执按普通输出解码，随后仍须通过 Task 输出意图和布局校验。原生片段输出的 SHA-256 随最终 Parquet 字节写出计算，成功关闭后通过 Worker 本地回执交给发布；摘要覆盖 footer，写失败/取消不发布。每文件采用 DuckDB 的 CONCURRENT_SEQUENTIAL 队列，按逻辑偏移顺序更新摘要，保留实际定位写入的并发；全部写入关闭成功后才采用回执。容器的每个独立 Parquet 段在 Writer 关闭时产生回执，发布核对回执、段长及容器最终大小，不再复制已完成 payload；旧原生写入和 S3 新任务发布回调已删除，历史发布副本只保留回执协调与释放。普通输出元数据RPC读取绑定成功Attempt的摘要并检查逻辑块大小（文件或受管句柄），不重新扫描内容；分段元数据仍按对应区间实际核对。磁盘下载在接收并写入临时文件时增量校验选中摘要，避免完成后再完整读一遍本地副本；损坏回退和结果保留的内容校验保持。开启受管输出时，清单path仍是稳定逻辑位置，不保证存在桶文件；Worker本地receipt携带不可变字节句柄并核验size/摘要，原子artifact发布后才报告成功。具体驻留和封存语义见[Shuffle块存储](../../design/execution/shuffle.md#shuffle-block-storage)，不增加Task/Result线协议字段。普通成功清单本身不包含 SHA-256；摘要由输出元数据/选中回执和发布契约绑定，不能仅凭清单字节大小认定内容相同。清单需要结合 Task 完整布局验收，不能从 Result 解码成功推断已选中或已提交。

写出摘要依据 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DiskBlockObjectWriter::initialize/commitAndGet`、`BypassMergeSortShuffleWriter::write` 及 `BypassMergeSortShuffleWriterSuite` 的 checksum 文件对照测试：随最终字节更新、关闭/提交成功才采用，部分写失败不发布。保留本项目 SHA256、Attempt/布局绑定及下游摘要失败回退，不采用 Spark 默认 ADLER32，也不将其诊断用途等同于本项目全部输入校验。DuckDB 依据固定 2.0.0 源码的 `ParquetWriter::Finalize`、`AsyncFileWriter::Close` 和 `ManagedAsyncWriteStreamQueue`：等待全部写出（含 footer）成功，以现有 CONCURRENT_SEQUENTIAL 模式保持摘要接纳顺序和后端写并发，等待时响应取消/失败；文件系统按实例注册一次，路径登记按 Writer 释放。上游测试仅阅读，未执行；未迁移 Spark spill/加密或 push-based Shuffle 机制。

## Remote v8 输入证明与缓存资格

Remote v8 的 input_sha256 保存所有 Exchange 输入索引和选中完整块 SHA-256；broadcast_inputs 仅决定缓存资格，且必须与对应输入摘要一致。广播标记要求完整 Exchange 文件，不与 URI、empty 或 range 混用。Worker 下载后核对字节与摘要，失败按对应索引报告 FetchFailed。恢复对全部输入摘要核对选中回执，对广播资格另外核对原消费端口。网络使用 `Worker.SubmitTaskRequest` 的结构化 RemoteTask/TaskSpec/NativeTaskFragment；本节文本编码仅用于本地保存与检查点。

有证明且具有缓存资格的完整 payload 才可按既有容量和生命周期规则复用；普通 Exchange 即使不缓存，也必须下载后核对选中摘要。旧保存格式的解码不构成匹配新网络服务的执行保证。

### Task v11 局部 Top-N 候选配对

原生格式 5 沿用分区合同字段，在 `native_partition` / `native_key` 后增加：

```text
native_topn role limit offset state_codec key_count
native_order_key column_index descending nulls_first
...
```

role 为 Local(0) 或 Global(1)。limit 必须为正，limit/offset 及其和不超过 INT64_MAX；
keys 非空且最多 10000。列为已核验候选 Schema 内零基位置：Local 使用完整 output_schema，
Global 使用唯一输入 source.schema。方向与 NULL 顺序必须与真实 TopN 的直接列绑定匹配。
显式 state_codec 标志与真实图核对，支持局部候选包住原有状态合并/解码图；
旧格式 3 仍按原隐式状态格式读取，不能向旧格式添加显式标志或新元数据。

Local 必须 offset=0，保留底层 RowLocal/HashJoin/HashAggregate/HashJoinAggregate scope 与 keys；
不能用 PartialAggregate 或 Single。Worker 要求 Local 根为有限 TopN、无 unpruned_offset，
剥去该根后重新推导底层合同；Global 可有上层投影，但真实 TopN 的 limit/offset/orders 必须
对应单输入代理及声明，分区合同仍为 Single。同形节点的用途由显式角色和 Stage 配对共同证明。

两种角色的非复合键任务使用 Task v11；复合 Hash 的能力提升见 v34，旧格式 1..4 编码不变。
ExecutionPlan 禁止 Local 成为结果、表输出或旁路输入，只能经唯一 Gather 交给唯一完整 Global
Task；候选 Schema/keys 相同且 local.limit=global.limit+global.offset，完整生产者覆盖继续严格校验。
见[执行图](execution-plan.md#原生-stage)与[验证记录](../../work-items/native-local-topn.md)。


### Task v12 完整域查询组合

原生格式 6 在分区字段后增加 `native_composition 1 STATE_CODEC`，标记允许含
LogicalUnion、LogicalDistinct、非递归 LogicalMaterializedCTE/LogicalCTERef 的固定 DuckDB 图。
只有 `Single`、无分区键、无局部/全局候选元数据的完整域片段可使用该格式；不扩大 RowLocal、
HashJoin 或聚合分区证明。保留显式状态 codec 位供完整域中的状态函数使用。
图编解码与 Worker 重建核对实际组合算子和 capability 标志，不能通过旧格式隐式开放算子。
所有该片段输入均须通过单 Task 的完整 Source/Gather 域校验；共享 CTE 的 producer/ref 保留在
同一原生片段内，执行一次的保证限每个 Attempt，不表示失败重试时只计算一次。

格式 6 要求 Task v12。
派发时按片段要求核对能力，旧 Worker 11 不会收到组合任务；旧格式 1..5 与 Task 6..11 编码不变。
来源固定、有效 Attempt 选择、输出发布和恢复权威均不改变。见[查询组合语义](../sql-semantics.md#查询组合的身份与求值边界)。


### Task v13 分布式 DISTINCT

原生格式 7 沿用格式 6 的 `native_composition 1 STATE_CODEC`，分区 scope 新增 HashDistinct(6)。
此格式严格要求一个输入来源、一个实际 DISTINCT 等价键的 Hash 路由证明，composition=true，
state_codec=false 且无 Top-N 元数据。重复行的全部 DISTINCT 键相等必然使所选路由键相等；
Worker 重建时核对真实 DISTINCT 目标与键绑定，再由 DuckDB 比较完整元组去重，Hash 碰撞不替代比较。
每个消费桶须读取全部生产 Task 的对应桶，不能只在任意文件或任意子集内去重。
旧格式 6 继续只允许 Single 完整域；不能用格式 6 降级携带 HashDistinct。
格式 7 要求 Task13，Task12 Worker 派发前拒绝。Remote 仍为 7，旧 Task 编码保持不变。

native RowLocal 片段可通过既有 Narrow 逐分区读取上游；`read_group` 仅在该组合下标记分支来源，
同组只能引用同一生产 Stage/端口且必须完整、无重复覆盖其输出。此读取不新增 Worker 算子或 Task 字段。
UNION ALL 保留所有分支分区，重复引用仍保持袋次数；共享 CTE 的多个消费域相互独立，
不把不同消费者的过滤/投影合并成一份计算。见[分布式组合记录](../../work-items/native-composition-distribution.md)。


### Task v14 原生窗口

原生格式 8 在分区字段后保存 `native_window 1 COMPOSITION STATE_CODEC`。
window 标志必须为真，composition 独立反映实际图是否同时包含 CTE/集合/去重结构；旧格式 1..7
不得携带窗口图。格式 8 允许 Single 无键完整域，或新 HashWindow(7) 单来源、单分发键证明。
HashWindow 禁止 composition、状态 codec 和 Top-N 候选元数据，Single 可保留完整区域所需状态 codec。
Worker 从真实 LogicalWindow、窗口分区表达式及来源绑定重新核对 window/分区能力，不能按声明跳过证明。

普通窗口分区的完整元组相等必然使选中的实际分区键相等，因此可按一个真实键分发，
桶内 DuckDB 仍按全部 PARTITION BY 和 ORDER BY 字段计算；每个桶须读取全部生产任务的对应块。
无分区或无法证明的窗口使用完整 Gather，不能按文件独立执行全局排名/窗口聚合。
同一片段中的窗口必须具备一致分区域；不同规格的切分或 Single 回退由 master 决定，Worker 不重选全局分布。

格式 8 要求 Task14，旧 Worker13 在派发前拒绝；Remote 仍为7，旧窗口之外的编码和 scope 不变。
局部排序/窗口缓冲/聚合计算仍归固定 DuckDB，不增加调度、Attempt 或恢复权威。
见[窗口语义](../sql-semantics.md#窗口帧取值与绑定依据)。


### Task v15 原生窗口帧与分数排名

原生格式 9 沿格式 8 的 `native_window 1 COMPOSITION STATE_CODEC`，随后增加
`native_window_frames 1`。此标志由实际图推导：分数排名、非默认 peer RANGE/GROUPS
或 EXCLUDE 需要它，旧格式 8 不得夹带新能力。UP..UF 等语义无差别的完整分区及
无排序默认完整 RANGE 仍可使用旧能力；旧排名在无 EXCLUDE 时帧独立，也保留旧能力。不能仅凭前端版本决定 Worker 最低版本。
格式 9 仍只允许 Single 或 HashWindow，状态/组合及 Top-N 限制沿格式 8。
Task14 Worker 在派发前拒绝该片段，Task15 不改变 Remote7 或 Attempt/输出恢复权威。
帧边界、排除和函数由固定 DuckDB 执行，完整分区需求保持，见[窗口帧语义](../sql-semantics.md#窗口帧取值与绑定依据)。


### Task v16 完整域任意条件 Join

原生格式10在分区字段后保存
`native_any_join ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`，ANY必须为1，其他位反映实际图。
仅实际LogicalAnyJoin需要新能力；普通comparison Join无Hash资格完整域执行仍沿既有格式。
格式10强制Single无键、单Task完整输入，不带Top-N候选；可同时保留窗口/帧/CTE/状态codec标志，
WINDOW_FRAMES不能脱离WINDOW。旧格式不得夹带ANY图，新格式不能仅声明空能力而无实际ANY图。
Worker恢复时重验真实图标志与Single分区合同；Task15及以下在派发前拒绝格式10，不降级。
完整域Join不新增状态权威，沿原有生产/完整Gather/Attempt输出及丢失重算；Remote仍7。
见[Join完整域记录](../../work-items/native-complete-join.md)。


### Task v17 原生固定对象输入

原生片段的实际输入含精确object URI时，外壳使用Task17，片段format与计算能力保持原值。
编码器与客户端按`required_task_protocol(TaskSpec)`同时计算图能力和对象输入能力，旧Worker16
在派发前拒绝；解码Task17必须确实含原生URI输入，旧Task6..16不得夹带URI后静默升级。
仍沿既有`object URI`及`range 0`编码，Remote7沿已有对象来源标记，不新建下载协议。
URI须精确、无glob；path/bytes/empty不能同时携带，不接受range。纯本地文件原生Task维持原版本。
Worker按既有输入配置解析共享file、S3与HDFS，再把明确locations绑定至原生scan；不能枚举新对象。
来源URI不进入原生计算载荷，EXPLAIN报告每Stage真实最低Task能力。
见[固定对象接入](../../work-items/native-object-sources.md)。


### Task v18 INTERSECT / EXCEPT

原生格式11在分区字段后保存
`native_set_operations SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`。
SET与COMPOSITION必须为1，其余位从实际图推导，WINDOW_FRAMES依赖WINDOW。
实际INTERSECT/EXCEPT图仅允许Single无键完整域，无Top-N候选；同一图可保留ANY/窗口/状态codec，
不能仅修改旧format冒充支持新集合节点。旧Worker17在派发前拒绝。

最低Task版本同时覆盖计算图与对象输入，故集合图含URI仍为Task18，不能降为Task17。
Remote仍7；输出、Attempt与恢复权威不变。原生逻辑集合的ALL次数与NULL等价由固定DuckDB执行。
见[集合语义依据](../sql-semantics.md#集合次数与分组集合的源码依据)。


### Task v19 窗口取值与 FILTER

原生格式12保存
`native_window_values VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`。
VALUES与WINDOW必须为1，其他位反映实际图；实际LAG/LEAD、FIRST/LAST/NTH、NTILE、
窗口FILTER或新增统计/布尔窗口需要该能力，Query v15被优化消去窗口后不强制升档。
窗口保留Single完整输入或HashWindow完整分区域；HashWindow不得混入组合/状态/ANY/集合图。
组合集合仍要求Single及COMPOSITION，ANY仍要求Single，无Top-N候选元数据。

旧Worker18在Submit前拒绝。Task19同时保留对象输入、帧、组合等已有能力，不降为Task17。
Worker恢复重验真实图标志和分区域；Remote7及Attempt/输出选择、取消和重算权威保持。
详见[窗口取值语义](../sql-semantics.md#窗口帧取值与绑定依据)。


### Task v20 有类型 RANGE 偏移

原生格式13保存
`native_window_ranges RANGE VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`。
RANGE、WINDOW、WINDOW_FRAMES必须为1，其他位反映实际图。实际EXPR_PRECEDING_RANGE/
EXPR_FOLLOWING_RANGE需要新能力；消去的新窗口按实际剩余图选择旧能力。
分区域沿Single完整输入或干净HashWindow，集合/ANY仍只允许完整Single；不携带Top-N候选元数据。

Worker重验单个ORDER键及端点结构；实际窗口的原生边界回调消费帧起止时，
再重验实际字段身份/原生加减、offset类型与初始化期属性。未提供回调时保守执行完整校验。
不消费帧的窗口保留原生表达式及其求值，不以帧类型限制拒绝计划；
可用SQL origin/cast作为旁证，不将缺失的SQL导出信息判为无效执行图。
零偏移和typed NULL优化仍按固定内核合同保留。旧Worker19在派发前拒绝，
对象URI与其他图能力同时保留，Remote7和Attempt/选中输出权威保持。
详见[有类型RANGE](../sql-semantics.md#窗口帧取值与绑定依据)。

### Task v21 原生 VALUES 图

原生格式14新增内部 `LogicalExpressionGet` 能力，保存：

```text
native_values VALUES RANGE WINDOW_VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC
```

VALUES 必须为 1，其他位反映实际图能力，沿用原来源、Schema、分区和 payload 字段。
格式14要求 Single 完整输入域，不携带 Top-N 候选元数据；不将 VALUES 复制到每个来源分区。
纯 VALUES 图可为零来源、零输入的完整 Task，混合来源沿既有完整 Gather 交接。
实际图若已消去 ExpressionGet，则根据剩余图选择原格式，不由 Query18 强制升档。

Worker 恢复时重新核对真实图的 VALUES 标志、单 child、列类型/行宽，以及最多10000行、
10000列和10000单元格预算；逐单元表达式沿已有类型化原生检查。
该门槛只开放 LogicalExpressionGet，不因名字相近放开任意 ChunkGet、TableFunction 或相关输入。
旧 Worker20 在派发前拒绝，不能降级删标记；对象输入及窗口/集合等实际图能力同时保留。
Task21 不改变 Remote7、Attempt 选择、完整输出验收、取消和恢复权威。
PG 值描述与 Describe 类型交接见[原生 VALUES 协议](frontend-master.md#原生-values-与-pg-类型交接)，
实现证据见[整体迁移记录](../../work-items/native-planning-completion.md#原生-values-接入)。

### Task v22 闭合子查询图

原生格式15新增：

```text
native_subqueries SUBQUERIES VALUES RANGE WINDOW_VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC
```

SUBQUERIES 必须为1，其余位反映实际图。实际 Mark/Single Join、DelimJoin/DelimGet，
以及固定内核标量 FIRST/cardinality-error 图需要该能力；整个依赖域为 Single 完整输入，
无分区键或 Top-N 候选元数据，不能拆开相关域后向每个来源分区复制子查询。
Query20 若已去关联成普通 SEMI/ANTI 等现有图，继续沿该图原有 Hash/完整域证明和协议，
不因前端版本强制 Task22。

Worker 恢复时核对真实能力、Mark/Single Join 签名，DelimJoin 的域侧及去重列，
DelimGet 必须位于匹配类型的闭合祖先域内；不接受游离 DelimGet。
尚未降低的 BoundSubquery 或 depth>0 的相关列不得进入 Task，固定 scalar FIRST 与
cardinality guard 的签名/身份也须重验，不顺带开放任意 error 函数或逐行 Apply。
旧 Worker21 在派发前拒绝，VALUES/窗口/集合/状态等实际能力位不能被降级删除。
Remote7、Attempt 选择、输入覆盖、取消与完整输出验收继续沿原合同，不新增恢复权威。
Query 值和词法关系见[SubLinks 协议](frontend-master.md#原生-sublinks-与词法作用域)，
实现及选定证据见[迁移记录](../../work-items/native-planning-completion.md#原生-sublinks-首批接入)。

### Task v23 原生片段表输出

Task23 仅新增 `native_fragment` 与 `table_output` 的组合，不新增原生图格式；
图继续按实际算子使用格式1..15。普通原生 SELECT 仍按实际图及对象输入选择原协议，
Task17 仍表示原生对象输入兼容能力，不表示表写出。组合任务必须在派发前确认 Worker 能力至少23；
Task22及更旧 Worker 拒绝，不能降级成普通查询输出。

外壳保存 `table_output 1`、`table_port 0` 与 `table_schema`，随后为已有原生片段和输入输出字段。
只允许一个 port=0 的 Single 文件输出；目标列数、逐位置精确类型与合法字段 ID 必须匹配。
`native_output` 保留真实计算列名、字段 ID、类型及可空性，目标 Schema 独立保存；
不能通过修改计算签名伪装目标类型或 NOT NULL。
Worker先恢复并验证原生图和计算chunk，再由既有 Parquet writer 按位置写目标名称和字段 ID，
使用 Immediate 模式；目标 NOT NULL 在写出验收。空结果仍生成带目标 Schema 的完整文件。

Result仍使用表用途的v3，Remote仍v7；完整文件与Manifest发布、取消、Attempt选择及内部表
prepare/seal/commit权威均不变。无提交方的旧 Hudi `NativeTableWriter` 回调已删除；
该类型化表输出继续沿现有 Parquet 输出与内部表发布链执行。
实现及待验证项目见[原生 INSERT SELECT](../../work-items/native-insert-select.md)。

### Task v24 流式整数生成器

实际保留固定DuckDB builtin integer generate_series in-out图时，使用格式16与Task24。
`native_generators`依次保存generators、subqueries、values、window_ranges、window_values、
set_operations、any_join、window、window_frames、composition、state_codec。
格式16要求generators=true、完整Single域且无Top-N片段元数据；旧格式拒绝该标志。
Worker按真实图校验固定builtin身份、三BIGINT输入、seed子树和函数状态合同，不能仅凭函数名称放通。

只有实际图触发新能力；Query22或被优化消除的生成器不强制Task24。
若同时有table_output则要求max(Task23,实际图能力)，生成器写表仍为Task24。
旧Worker23在派发前拒绝，Remote7/Result/Attempt/提交权威不变。
本批Task24组合已完成所选验收；范围和证据见[整数生成器迁移](../../work-items/native-generators.md)。

### Task v25 原生文件行范围

Task25承载原生片段输入的既有`range 1 BEGIN END`，区间为每个物理文件的零起始半开行号，
不是多文件全局行号。不新增原生graph format；要求max(实际图能力、table intent的23、对象输入的17、range的25)。
无range仍沿已有选择规则，旧Worker24及以下派发前拒绝有range的原生任务；伪降级不能绕过解码后的精确版本校验。

range必须非空、begin<end<=INT64_MAX，不能用于empty或producer Exchange文件。
编译器以固定来源元数据核完整row-group边界和多重集覆盖；Worker逐location保留range，
独立核各文件物理列名/类型，再启用DuckDB file_row_number过滤并投影原Schema；混合/多range输入按UNION ALL保留重复。
公开来源列与file_row_number同名时不生成range，手工伪造range也拒绝，不能隐藏真实列。

完整文件传输、选中Attempt、取消及Shuffle重算权威不变；range是文件内读取范围，不宣称字节网络Range读取。
实现及已完成的本批所选验收见[原生扫描配置](../../work-items/native-source-scans.md)。

### Task v26 原生 Join 分布合同

实际Broadcast Join或新增普通直接同型宽键Hash资格使用图格式17/Task26；
已有整数Hash、窗口/Distinct宽键不因前端版本或Worker库存机械升级。
`native_join_keys`依次保存join_keys、build_port、probe_port、generators、subqueries、values、
window_ranges、window_values、set_operations、any_join、window、window_frames、composition、state_codec。
格式17要求join_keys=true。无Broadcast两port均0；BroadcastJoin追加scope8，携带两个实际Join键和不同的合法build/probe端口。
历史scope0..7不变。Task能力取max(实际图、range25、table23、object17)，旧Worker25派发前拒绝。

Broadcast首批仅普通等值INNER/LEFT/SEMI/ANTI的合法right build；特殊Generator/Mark/Delim仍完整Single。
right保留原SQL右侧身份；Worker恢复时核实际Join类型、左右来源与声明角色，不能凭标志换算法。
旧saved Single及已有Window/Distinct宽键不按新分布资格重新解释。
Stage要求probe为无Exchange的Narrow，每个生产块在全Stage恰好一次；
build为Broadcast，每个消费者读取完整已选生产块集合。来源Schema、完整覆盖和选中Attempt证明沿原合同，
不能以Source/Table文件伪装已物化build。

新宽键仍直接同型公共标量；不开放任意复合/不透明类型或computed key，不重解释旧Hash合同。
实现及已完成的本批所选验收见[原生 Join 策略](../../work-items/native-join-strategies.md)。


### 原生 Range 的计算输出与 Shuffle 存储

固定构建 `lemo-native-13` 保留图格式19和既有 Range 角色/端口/桶域字段，明确区分两种输出：Route 的 DuckDB 图仅投影原始数据列及来自完整 Broadcast 的低/高边界两列；Shuffle Writer 消费该原生批次，以数据键和固定方向/NULL 合同批量生成 BIGINT 桶号。写出的 Schema 为原始数据列加末尾桶列，不写低/高边界列。`bucket_column` 表示 Writer 的输出槽位，不再指向 DuckDB 桶表达式。

编译/恢复分别严格核对原生数据与边界列的来源绑定、类型、列序以及存储 Schema，禁止旧私有路由标量函数。Route 原生输出宽度为存储宽度加1，差异只能来自已声明的两列边界→一列桶号适配；不放宽其他片段的输出一致性。新固定 build 拒绝旧片段/文件混用。旧格式 Bounds 仍为原生全局 MIN/MAX，Sort 仍在完整单桶域内由 DuckDB 排序；Shuffle/Attempt 发布及恢复合同不变。

<a id="retired-skew"></a>
### Task v27 / 图格式18（已退役）

旧倾斜 Join 的 Task v27、图格式18和 scope9 已退役，接收端拒绝 Task v27、图格式18及 scope9，不提供旧 skew 计划执行兼容。scope9 的 protobuf 编号及名称保留为 reserved；后续 RangeRoute(10)、RangeSort(11)、PartitionedNestedLoopJoin(12) 等编号不重排。执行计划读取种类 5..8 同样废弃且不得复用。

普通 BroadcastJoin(8)、Task v26 / 图格式17及现行广播读取、缓存不受影响。当前 AQE 的物理候选使用新合同，见[物理读取修订](../../design/planning/adaptive.md#单输入-shuffle-coalesce-的物理读取修订)。

### Task v29 分区非等值 Inner Join

原生格式 20 使用独立 scope `PartitionedNestedLoopJoin(12)`，固定左侧 streamed、右侧完整复制，两个来源端口必须不同，`keys` 为空，不携带等值 Join 的 `join_keys` 或其他图能力。格式复用 `native_join_keys` 行中的角色字段，但其布尔值必须为 0；它不是格式 17 的等值 Hash 合同。接收端必须重新解码实际 LP，核对普通 Inner comparison Join、非空且不含等值/NULL 等值条件、无易变/副作用、两侧独立 row-local 来源与固定左右角色；伪造为非等值的等值 payload 必须由 Worker 拒绝。

PP 冻结完整谓词和 streamed/replicated 角色，streamed 侧分布要求为 Any，继承其已有分区域，不强制插入 Hash Exchange；右侧沿已有 Broadcast Exchange 交接。Stage/RDD 保留 streamed 分区域，逐任务验证其唯一消费及右侧完整复制，不能重复消费 streamed 分区或只读取复制侧子集。输出只保留仍可证明的 streamed 分布，不新增顺序；后续 Exchange 仍须满足消费者自己的合同。计算可直接按既定输出合同写 Shuffle 桶，不要求中间普通文件；格式 20 / Task 29 不变。取消、重试、Attempt 选择和完整输出发布复用原路径。

Task 最低能力为 29，格式 20 不能降为 Task 28 或伪装其他 scope；Protobuf 分区枚举新增值 12，旧 Worker 在派发前被能力门禁拒绝。普通等值广播、Range 和既有格式的最低版本不变。首期不支持 Outer/Semi/Anti/Cross、任意三输入组合或自动成本选择。

## 格式21：直接输出列来源与 Task30

在可利用 Hash 属性的 Filter/Project、Inner Hash Join 和 Inner Broadcast Join 片段中，`output_lineage` 按输出字段记录直接输入 `(port, field)`，只保留类型不变的直接列；不是对任意表达式或外连接的等价声明。格式21要求非空、唯一且类型匹配的来源，保存文本及 Protobuf 字段22携带相同内容。Task校验沿 Narrow 来源追到真实 HashExchange，对照键和逐任务桶归属；Worker恢复原生树后重新推导来源并精确核验。缺失/伪造证明、错误桶归属或降为Task29均拒绝。格式21最低Task30，旧格式的最低能力保持不变。开关边界见[优化器合同](../optimizer-framework.md#已有单键-hash-分区利用)。

广播的格式21只允许记录 probe 端口的直接列，禁止借用 build 侧分布；Worker 重证实际原生 Inner Join 的列来源，后续 Hash 消费者沿真实 probe 读取追溯原桶。格式字段和 Task30 最低能力不变，旧实现不能据相同格式编号推断已支持广播血缘，部署仍须匹配固定原生构建。

## 格式22：窄依赖 Map 与 Task31

格式22以 scope13（MapPipeline）声明一个逐分区 probe 和多个完整广播 build；`native_map` / `native_build` 保存角色，Protobuf 的 partitioning 字段4、5传递相同值。角色必须互斥、无重复且完整覆盖全部来源。Worker 恢复实际原生树后逐层验证普通等值广播 Join 的合法 build 侧、唯一 probe 来源及每个 build 叶子；允许末端已拆分的 partial aggregate，不把完整聚合放宽成逐分区求值。聚合状态仍由既有 state_codec 及实际原生树一致性检查约束。Task31 是最低派发能力；旧 Worker 不接收这类计算。

ExecutionPlan15 在 Stage 内保存去重的原生计算变体，每个 Task 选择一个变体，所有变体输出 Schema 相同。Union 拼接 Task 编号与父逻辑分区身份分别保存；Hash 来源证明按父分区身份核对，不能以拼接后的 Task 编号推断原桶。各分支的 read_group 分别进行完整覆盖和唯一桶归属验证，不能混合不同父数据域。变体只在派发前解析为既有 TaskSpec，不增加 Worker 运行时执行分支或第二套 Attempt 权威。历史编码仍按各自格式读取；当前运行验证范围见[执行区域](../../design/planning/compilation.md#窄依赖与-mapreduce-执行区域)。

## 格式23：多输入 UNION ALL 与 Task32

scope14（UnionLocal）只用于不同来源端口各出现一次的扫描／确定性投影／过滤／UNION ALL 树；必须有 composition 能力、至少两个来源且无全局算子或其他能力混用。RowLocal 仍严格只允许一个来源。格式23通过现有 native_join_keys 能力段携带标志，无 Map 角色字段；最低 Task32，Worker32 才声明接纳，旧格式和最低版本不变。原生树恢复后重新推导证明，声明 scope 不能替代实际树校验。

格式23/24的 `state_codec` 是列边界类型适配能力，与 Union 分区能力正交，不表示 Union 执行聚合。生成、编解码和恢复须保留该标记；Worker 根据恢复后的实际原生树重新核对类型能力和 Union 结构。普通值与聚合状态列均沿现有列契约处理，不能仅凭该标记接纳不兼容的类型、状态布局或非法算子；Union 不解释或合并状态，不增加逐行编码或 Shuffle。native-14 构建围栏拒绝旧实现混用。设计对照 Spark v4.0.1 `UnionExec` 的行/列批次联合与 `UnionRDD` 的窄依赖；DuckDB 类型与状态布局继续由固定原生引擎拥有。

UnionLocal 可读取独立 Source，或经过完整父任务域覆盖/同 Task ID/单父分区证明的 Narrow 输入；后者用于含共享引用的逐分区 Union；父域可为输出域的子集，缺失分支显式使用带类型的空 Source，不能伪造父块或复制父求值。不得以仅有相同分区数量替代父分区对应证明；固定 native-14 构建围栏拒绝旧 Worker 混用。

ExecutionPlan 不接纳 read_group、Shuffle／Gather，也不据此接通任意共享菱形图。端口、显式空输入与来源 Schema 沿既有 TaskSpec 和原生恢复路径校验。同域共享 Union 使用逐分区对应；其余 Union 保留逐分支拼域，Task 变体和恢复权威保持既有合同。

## 格式24：共享分组袋局部证明与 Task33

scope15（GroupedUnionLocal）与格式24／Task33一一对应；仍使用既有 composition 能力和来源列表，不改 RowLocal、UnionLocal 或旧格式。恢复原生树后，按来源槽规范化各端口的扫描／投影／过滤链，再用固定 DuckDB Expression::Equals 比较计算链多重集，保留重复次数和链内顺序。只接纳各来源完整物理名称／类型一致、链多重集对称的纯 UNION ALL 树；拒绝相关／参数／聚合／窗口／易变／可能报错表达式和预算外树，CTE及其他算子不进入证明。格式24不得套入Task23／25等历史信封，旧Worker32不接收；Worker和注册能力上限同步为33，旧任务最低版本不变。

ExecutionPlan 首批只允许一个共享 read_group：全部端口为 Shuffle，来自同一父Stage／输出端口／Hash Exchange，Schema精确一致。每个Task完整读取一个桶，全部桶由互不重复的Task覆盖；不允许跨桶、缺块、重复块、分组混用、变体／物理读取修订或额外消费端Exchange，输出保持单端口Single。已有read_group及ProducerPartition编码继续负责来源身份，派发不增加第二套恢复状态。

### Task v34 复合 Hash 键

Task 输出和 Stage Exchange 从运行时到文本及 Protobuf 都只使用有序 `key_fields` 列表：Single 为空，单列 Hash/Range 一列，复合 Hash 多列。文本输出端口统一保存 port、layout、buckets、partition、键数量和键 ID，不再按 Task 版本切换键表示。Protobuf 只使用 `TaskOutputPort.key_fields`（字段 6），不声明或转换标量 `key_field`；未知输出端口字段明确拒绝。每列须属于输出 Schema，列表大小、Hash 键顺序及 Range 单列约束继续校验。Task 的计算能力版本门禁保持，不承担旧键编码兼容。

ExecutionPlan v18 同样直接保存键列表。分桶沿固定 DuckDB 有序 Hash/CombineHash 和原始桶数的 unsigned modulo；AQE 只能修改桶读集合，不能缩短 Hash 元组。输入校验继续比较完整有序键列表、类型、块覆盖、唯一消费者及计算片段证明。来源与机制边界见[物理 Hash 合同](../../design/physical-plan.md)。


## 格式25：局部排名候选与 Task35

旧局部候选资格以 scope16 `PartialWindow` 对应格式25 / Task35，仅用于单来源、无私有 codec 的局部排名候选图；
保留格式17后的能力段，window 为真，其他专用能力（除实际帧标记）为假。分区键列表为空，
不声明完整窗口域或 HashWindow；允许逐输入分区读取。Worker 还须从恢复树重证纯投影、排名上界、
同规格 rank/dense_rank/row_number 及全部原始输入槽保留。旧 Worker34 不得接收。
Task35 输出 port 沿用 Task34 的有序复合键尾部编码，即使本任务没有复合输出也写键数 0。
新格式和旧 scope 互相伪装、能力混用、旧 Task 信封和不合法实际计算图均拒绝；正常失败/重试及输出选择合同不变。扩展的有序单键候选另见 [format89 / Task100](#ordered-window-group-limit)，不改变本节 format25 的空键列表或图资格。

### Task v37 分区配对读取资格

图格式27在原 HashJoin scope2 上增加 `partition_pairs=true`，文本信封在分区键后追加 `native_partition_pairs 1`，protobuf NativeTaskFragment 使用新字段23。旧图格式18、scope9与Task27继续拒绝；不重排已有编号。Task最低能力为37，旧Worker36派发前不得接收该片段。

仅接受两个来源、两个实际等值键、无宽 Join/聚合状态/窗口/Range/Union 等混合能力的普通 Inner 图。Worker 恢复实际 LP 后再次核验 Inner、Hash 分区资格和固定键；标志不授权 Outer 拆分。配对完整性由执行计划的 PartitionPairs(9) 读取集合证明；Task仍携带不可变的实际文件集合，不新增 Worker 调度权威。MapRange(10) 是 master 的 Shuffle 读取安排，供广播/MapPipeline probe、终端 RoundRobin Local Read 以及终端或供给新 Hash Exchange 的 Rebalance 热点拆分使用。Worker 仍接收现有的已解析文件输入。

## 格式26：完整执行区域

格式26 的 payload 是有界拓扑计算图，每项保存既有原生片段及输入端口到先前计算或区域外部端口的唯一绑定。payload v2 为计算节点增加 `shared` 位（固定 build `lemo-native-13`）；仅 shared 节点允许被多个后续端口引用，恢复为一次原生 CTE 生产；V3 按显式输出和引用关系核对共享。V1/V2 已退役，读取入口拒绝。图不允许嵌套区域、前向/循环引用、未声明共享的重复引用、内部重复求值、游离节点、重复或缺失外部输入以及 Schema 不一致；区域输出由 V3 的 `(port,node)` 映射声明。外层 Single 是无键的图信封，不表示全局单任务，完整输入域由内层计算合同与任务映射共同验证。

master 通过编译期展开复用逐节点完整输入、Hash/广播域和块覆盖验证；Worker 恢复并检查每个原生载荷，再将内部边重绑为同一次本地执行的原生树。内部边不产生文件、Attempt 或独立恢复状态。范围/排序及聚合私有值合同不因包装成区域而放宽。格式26 的计算协议从 Task36 起，取内部叶节点能力的最大值；格式27配对叶节点独立要求Task37，格式28 codec/lineage叶节点独立要求Task38，Region 包装保留内部实际最高能力，消息编码与解码均核对内部实际最高能力，并保留输出布局尾部编码及实际图能力校验。

区域图含1至128个计算（Union 的某个任务分支可只有根计算），外部端口与 payload 继续遵守既有128端口/1MiB上限。超过能力明确拒绝，不自动退回逐算子文件执行。执行失败重试整个区域分区任务，Exchange 失效沿已有选中输出与 FetchFailed 路径处理；不引入 master 重启恢复。


### 复合 Join 元组格式51 / Task62

格式51仅接纳普通 HashJoin 或合法 BroadcastJoin，两个来源、N≥2 个键对；`native_partition` 的键序列固定为 `[L0…L(N-1), R0…R(N-1)]`。每半段属于同一来源，两侧来源不同；左右同位置类型必须相同，顺序与重复 occurrence 都保留，总键数不超过10000。完整原生谓词载荷保留等值/NULL-safe 模式和残余条件。`join_keys=true`，可携带既有 state_codec，不混入 lineage、窗口、TopN、Range、子查询、生成器或集合能力。

Worker 从实际固定原生树重新提取全部合格键，并与声明序列精确比较；漏键、换位、跨来源借键或类型不符均拒绝。Hash 分区计划逐输入核对完整有序 Shuffle 字段、桶数及实际桶归属，复合 Hash 输入不借用单键 Narrow 血缘。旧格式仍采用原单键解释；格式51必须使用 Task62，region 继承内部最高能力，低版本包装和旧 Worker 能力不足均拒绝。Remote10、Attempt 身份、输出选择、取消与恢复权威不变。

### 保留侧 Join 血缘格式50 / Task61

格式50沿用格式21/28的 `native_join_keys`、`native_lineage` 字段，可携带既有 `state_codec`。它仅扩展直接列血缘证明：INNER 两侧、LEFT/SEMI/ANTI 左侧、RIGHT/RIGHT_SEMI/RIGHT_ANTI 右侧；FULL 和补 NULL 的一侧不提供证明。Broadcast 还要求来源为 probe。Worker 从冻结原生树、实际输出绑定和类型重证全部血缘，不按声明猜测来源。格式21/28保持原 INNER 准入，不能通过降级版本获得新证明。

格式50要求 Task61；region 的最低能力为内部片段能力的最大值。旧 Worker 能力不足时拒绝派发，伪造低 Task 版本及格式降级由解码或原生重证拒绝。仅执行定义新增能力门禁，Attempt 选择、Shuffle 桶身份、取消与恢复权威不变。单键 modulo 布局、键身份/比较/Hash 合同及独立复用开关仍按[优化器参考](../optimizer-framework.md#已有单键-hash-分区利用)维护。

## 格式28：内部值 codec 与 Hash lineage（Task38）

格式28 显式组合 `state_codec=true` 与非空 `output_lineage`，复用格式21的字段布局，不修改旧格式21的含义；格式21继续拒绝codec。最低能力为Task38，文本/Protobuf、计算基对象、执行区域内层与Worker派发均核对该能力，旧Worker37不能接收。其他片段仍按实际图推导原最低能力，不统一升级所有Task。

该组合仅准入RowLocal、Inner HashJoin或既有probe侧BroadcastJoin的普通计算图；窗口、集合、子查询、生成器、TopN、Range及分区配对能力不能借此混入。内部值或聚合状态封装只是值的传输方式，不授予额外的分区保持资格。

证明分为两条独立检查：

- lineage只记录类型不变的直接输出列，使用稳定输出字段ID及输入port/字段ID；普通Filter、直接列Project与Inner Join按原规则追踪，Broadcast只接受probe侧来源。pack/unpack表达式不作为直接列lineage；两个存储字段类型相同（包括 HUGEINT 载体与业务 UUID）也不足以证明原生内容身份。
- codec沿固定DuckDB原生类型构造与恢复：HUGEINT等私有值和AggregateState由文件级完整原生类型身份区分，列载体及文件元数据校验固定构建、类型与内容。Worker重新推导真实图的codec存在性及全部lineage；遗漏标志、伪造同类型来源或不匹配的封装继续拒绝。codec不使状态值成为合法Hash键，也不提供排序证明。

典型触发路径是多个DISTINCT聚合分支合并：原生SUM的HUGEINT中间值需要codec，旁边的原分组键仍可保留直接字段身份。支持该组合不要求关闭Hash复用或将整个查询变成Single；关闭可选复用仍由必要准备补齐Exchange。

源码依据为固定DuckDB 2.0.0（归档SHA-256由`scripts/bootstrap_duckdb.py`维护）的`modules/query/optimizer/src/multi_stage_aggregate_rewriter.cpp`及`test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`：保留各DISTINCT输入域、分组键的NULL安全分支连接以及原生中间类型。值封装沿用lemo既有`native_planning/state.cpp`的绑定和类型/构建校验，不复制DuckDB聚合实现。分布要求采用Spark 4.0.1 [`EnsureRequirements`](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)及其[测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala)的原则：满足要求才省略Exchange，否则保守准备；lemo保留C++ master和自身跨Task协议。上游源码与测试为阅读依据，不表示运行了上游测试。

## 格式29：分区窗口与内部值 codec（Task39）

格式29要求 `window=true`、`state_codec=true`、单来源单键 HashWindow，使用既有完整 feature 字段编码；不允许 composition、Join、子查询、生成器、TopN、Range 路由或 output_lineage。frame/value/RANGE-offset 标记仍逐项校验实际树。旧格式8/9/12/13的 HashWindow 继续拒绝 codec，不能通过改旧版本号获得能力。

Worker 恢复重新证明实际窗口分区键至来源字段的直接映射，以及 pack/unpack 的固定构建和完整类型身份；codec 是非路由载荷的无损表示，不是 Hash 等值键。首键、帧和输出类型仍校验，旧 Worker38 在派发前拒绝 Task39；格式26 区域包含格式29时按最高内层能力提升到39。Task39 延续现有任务布局、取消和发布语义，不引入新的恢复权威。

`task_protocol` 验证文本/Protobuf/区域往返、旧 Worker 与降级拒绝、必要标记缺失拒绝；`native_fragment_codec` 验证真实宽整数窗口树恢复和伪造路由字段拒绝；`pg_partitioned_window` 验证 SUM(BIGINT)、FILTER 与 RANGE 帧的多桶结果。


## 格式30：完整元组组的分布执行（Task40）

新增 scope17 `HashSet`：要求 composition、set_operations、双来源双键，左右键类型和 Hash 语义一致，各自对应同一元组位置。允许既有内部值 codec 作为非路由载荷；不允许窗口、Join、子查询、生成器、TopN、Range 或 output_lineage。格式30 的另一路径是带 state_codec 的单来源 HashDistinct，不允许 set_operations；无 codec 的普通 HashDistinct 继续使用格式7。

编码核对不可变 PP 的模式、ALL、键及桶数；Worker 根据真实树重新推导来源字段和分布合同。完整元组比较、NULL 等价及 ALL 重复次数仍由 DuckDB 原生算子负责。Task 验证双侧共同桶域、每桶唯一消费和完整生产者块覆盖。格式30 最低 Task40，区域按最高内层能力提升；旧 Worker39、旧格式伪装、新格式缺少必要 feature 均拒绝。格式29及更旧能力门禁保持。重试、取消和发布沿用既有 Task 生命周期。

<a id="task41-internal-struct"></a>
## Task41：内部 STRUCT 存储列

内部 `DataType::InternalStruct` 的序号为 19，标量 `TypeKind::Last` 仍为 UBigInt，公共 SQL/PG 编码器和 `validate_schema` 不开放它；Task I/O 使用 `encode_duckdb_storage_type` 与 `validate_storage_schema`。每个内部 STRUCT 保存有序字段名及递归子类型，不改变顶层列数。树深度最多 32、节点最多 10000，不接纳空 STRUCT、重复字段名、非法参数或非标量叶子。实际无损映射和完整原生身份由 native_planning 另行证明。

文本 Schema 在内部 STRUCT 的 kind/precision/scale 后增加子字段数量及递归的 quoted-name/kind/precision/scale；标量文本保持原样。Protobuf DataType 增加 child_names(4) 和 children(5)，对 STRUCT 两者必须等长；基础 LIST 值转换的形状与枚举见[通信合同](transport.md#服务与消息)，不扩大本节的 Task 准入。完整树参与类型相等、Broadcast 版本摘要与 Exchange 复用签名，不能仅比较顶层 kind。标量协议仍沿用原能力；包含嵌套存储的片段及区域至少要求 Task41，Worker40 在派发前不具备资格。固定 native 构建升级为 `lemo-native-13`，拒绝旧文件与旧执行片段。Remote9 外层保持，嵌入 Task41 提供门禁。

每层 STRUCT 的父 NULL 独立保留，DuckDB 原生 Parquet definition levels 负责写读；I/O 适配不注入表达式或接管聚合。路由前把父 NULL 下的后代有效位规范为 NULL；容器独立，必要叶子复制通过原生向量操作完成，避免修改借用缓冲区。旧 BLOB 分桶证明不适用于新嵌套列，完整比较域仍绑定真实原生类型与固定构建。空 STRUCT、不支持叶子或超限类型树整体回退；不能把实际 STRUCT 文件伪装为 BLOB Schema。

源码核对、测试覆盖及运行证据见[工作项的 Task41 验证记录](../../work-items/native-state-io-columnar.md#task41-verification)。

### 原生多输出区域

Region 接纳 V3，以及[受限多父组合的 V4/Task99](#native-many-to-one-region)。两版必须显式声明非空 `outputs` 和 `(port,node)`；单输出声明 `(0,末节点)`。V1/V2 在解析拓扑和进入执行前明确拒绝，不自动迁移、重放或恢复旧载荷。文本 Task、Protobuf 内嵌片段和计算定义使用同一校验入口；singleton 仍原样保留已校验的 V3 工厂产物。

开发阶段 master、Worker 及相关客户端使用同一份源码统一构建并重启，不维护跨版本混部、滚动升级或旧任务接续路径。Region 使用实际内部计算协议，不设置独立升级围栏；Task75 只表示结果交付包装，仍保留其与普通计算消息的格式区分。Region V3/V4、叶子计算、输出映射和消息内容的合法性校验始终执行，V1/V2 明确拒绝。native build 与内部值编码不因本次调整改变。

首项必须是 port=0，端口与节点唯一，覆盖所有 Task 输出。每个输出独立匹配叶节点 Schema、布局和桶域；内部引用或输出重复消费同一节点时必须声明共享。编译校验可展开为独立证明节点，运行时保持一个原生共享 CTE 图，各 Shuffle sink 直接消费借用批次。任一 sink 失败不得发布其余端口，取消中断同一连接；见[共享计算合同](../../work-items/native-task-multi-output.md)。

Range role 新增 PartialBounds=3、FinalBounds=4，scope 新增 RangePartialBounds=18。前者在每个原始分区以原生 MIN/MAX 产生两列摘要，Gather 仅收摘要；后者合并后 Broadcast。Route 必须证明摘要与回放数据来自同一求值，不用重新计算原表达式代替。

## 格式32：带内部值载荷的局部 TopN（Task42）

Local、零 offset、非空完整排序键、单来源 RowLocal 和 state_codec 必须同时成立。Worker 从真实 LogicalTopN 重证界值及列位置；外部投影只可按原位置保留全部直接字段，不允许重排、丢列或新增计算。计算片段保持原生类型，存储适配沿既有 Task I/O，不插入 pack/unpack。HUGEINT/UHUGEINT 排序要求独立计算类型及冻结来源证明。唯一 Gather/Global 配对、候选上界、相同键/Schema 和完整生产者覆盖保持不变，不能降为格式5规避新能力门禁。

## Task43：完整计算类型的 Range

格式33携带 `key_type_identity`，允许完整多键桶内排序及原生私有值载荷；格式45进一步证明输出字段位置。Partial/Final Bounds 沿主线已有角色3/4和 scope18/Single，分别执行逐原分区 MIN/MAX 及完整摘要 MIN(low)/MAX(high)。输入和 Route 必须引用相同已物化数据，Worker 从真实表达式核对字段和类型；路由由列批次 Shuffle writer 完成。旧格式19的标量合同保留，不能携带新增类型签名或借旧能力取得多键/私有值资格。

## 格式34至42：分区执行扩展

格式34/Task44 与私有值格式35/Task45承接保留侧分区的确定性非等值/Any Join；完整 build 和保留侧方向从真实树重证。格式36/Task46承接按 DISTINCT ON 目标键聚集完整组后的原生有序 FIRST，不以输出排序代替选行顺序。格式39/Task49 与40/Task50只接独立单来源 RowLocal 的局部 Order/有限候选 Limit。格式41/Task51 与42/Task52只接已证明的内置三 BIGINT generate_series 逐种子分区；全输入连续 ordinality 仍须完整域，不能逐 Task 重置。私有值变体仍执行完整类型与来源检查；所有新叶子嵌入 region 时提升最低 Task 能力。格式37/38的闭合子查询合同见上文。

## Task57：空 Shuffle 块

`sparse_shuffle`（TaskSpec protobuf 字段11）声明中间分区输出允许显式空块；Task57 在 `output_directory` 前编码该标志及 `computation_task_protocol`，后者保留 Task6–56 的原能力与严格校验，外层 Task57 只增加空块能力。混合多个非空/empty 输入的端口同样要求 Task57，标志为 false 时仍保留普通输出文件。当前 master 只给支持稀疏输出的非结果 Stage 启用此能力，带 range_partition 的 Task 维持普通文件；旧 Worker 在执行前按能力拒绝，不把空块解释为缺失文件。

空 Shuffle 桶保留完整输出坐标和 Manifest 记录，以 rows=0、bytes=0、空内容 SHA256 表示，无物理文件、artifact 或下载。Worker 发布前校验空回执；master 只把已选中的这种块绑定为 Schema 来自原片段的 typed empty，保留原 input 索引；同一端口的非空输入继续正常读取，全空端口仍执行 DuckDB 原生空输入语义。非空块返回零字节仍是 FetchFailed。最终结果及表输出保留其文件合同。重放、完整桶覆盖、Attempt 失效和取消发布围栏继续沿原路径。

Remote10 的 BroadcastObject 增加 `empty_blocks`（protobuf 字段6）：仅保存显式空块的原输入路由、生产 Attempt、Worker incarnation 和输出坐标，不触发下载。空块生产者参与稳定逻辑 id 的坐标证明，并纳入版本，生产者重试必须得到新版本。Remote9 无空块证明的对象保持旧版本指纹及历史解码；携带空块证明的对象要求 Worker 至少支持 Remote10。

采用固定 Spark v4.0.1 `MapOutputTracker.convertMapStatuses` 对零长块的过滤、`IndexShuffleBlockResolverSuite` 含零长分区的提交测试，以及 `ShuffleBlockFetcherIteratorSuite` 对非空请求收到零长缓冲的失败断言。lemo 额外保留完整 Schema 和空内容摘要，不迁入 Spark 记录序列化；未运行上游测试。


## Task58/59：经过证明的全局排名阶段

原生格式47/48 携带 `NativeRankContract`（protobuf NativeTaskFragment 字段25），分别要求计算 Task58/59；48 额外声明既有私有列 I/O。Local/Count/Prefix/Apply 冻结数据宽度、排序列/方向/NULL/计算类型、函数与 NTILE 常量、数据/元数据端口。Worker 根据固定版本 DuckDB 模板重证实际树、函数、帧与公式；不能把普通全局 Window 的 Single 要求放开。

Task58/59 保留 Task57 引入的 `sparse_shuffle` 与 `computation_task_protocol` 外层字段；最低版本取实际计算能力和空块能力的最大值，不能用 Task57 包装更高计算后向旧 Worker 广告。旧 Task57 与计算6–56 的保存格式保持原样。Stage 图另证 Count/Apply 同一物化、摘要完整覆盖及 Range 排序来源，禁止排名阶段融合、变体、部分文件范围读取与表输出。

排名窗口与整分区聚合窗口的分解、保留路径、上游依据见[全局窗口合同](../../design/planning/windows.md)。

## Task60：原生聚合状态窗口

格式49 显式准入内部 `combine_aggr(AGGREGATE_STATE)` Window，状态列仍沿现有 native I/O 边界传输。只允许唯一原生输入的 Single 或完整 HashWindow 域，禁止与 Join、生成器、子查询、排名、TopN、Range 路由等能力混合。Worker 按精确状态类型重新绑定原生 combine_aggr，核对直接参数、回调与 bind data；实际树必须含该能力，旧格式不能借用它。一般 Window 的公开函数准入及完整分区域证明不变。

Task60 同样保留 sparse_shuffle/computation_task_protocol 包装；包含格式49 叶子的不可变 region 取子计算最高版本60，不能降级为旧 Task。该能力要求 Worker 支持 Task60。分布式扫描及验证范围见[全局窗口合同](../../design/planning/windows.md)。


## Task63：采样 Range 边界

原生格式52独占`range.sampled=true`（Protobuf NativeRangeContract字段9），保留PartialBounds/FinalBounds/Route角色及既有来源、桶数、键、类型身份和codec字段。局部摘要为BLOB完整排序键及DOUBLE权重；最终输出为一个原生STRUCT边界列及BIGINT边界计数。STRUCT字段b1至b(N−1)均为BLOB，已选边界严格递增，未使用字段为尾部NULL。Route原生输出是业务数据＋原生比较键＋边界STRUCT；Shuffle writer输出仍为业务数据＋BIGINT桶号。有限样本内的LIST不跨Task边界。

格式52叶子的原生计算载荷上限为2 MiB，文本十六进制按同一格式门禁解码，原生文本信封上限5 MiB；其他格式维持1 MiB载荷/3 MiB信封，整个Task仍受16 MiB上限约束，region保留自身既有预算。文本与Protobuf均拒绝超限或借旧格式携带大载荷。4096桶固定边界配方约1.25 MiB，此预算用于计算描述，不是样本数据额度。

格式52不与Join/Window/子查询等通用能力混用；固定内部原生配方中的聚合、UNNEST、窗口由独立的完整树证明覆盖，不授予任意UNNEST执行能力。该计算最低要求 Worker Task63；能力低于63的 Worker 及把新计算降为Task62或旧格式33的包装均拒绝。文本以格式52明确算法，Protobuf另携带sampled字段并核对一致；稀疏Shuffle/执行region保留最高计算能力门禁。Remote10、Attempt、选中输出、取消和恢复权威不变。格式19/33/45继续按原极值/排序合同解释，不把旧载荷当作采样边界。机制和上游差异见[Range设计](../../design/planning/operators.md#364-顺序窗口与范围辅助)。


## Task64：INNER/CROSS 分区配对

原生格式53使用既有 `partition_pairs` 字段和 `PartitionedNestedLoopJoin` scope，要求两来源、空键列表及两个明确端口。原有 broadcast 角色槽在该格式中仅标明左右角色（probe 为左、build 为右），不声明完整复制；输入读取种类必须是 PartitionPairs。格式27仍只表示 Hash 桶内配对，不改变其键/桶校验。格式20/34/35仍要求完整复制，不能用旧版本冒充格式53。

Worker 重建原生树后重证无副作用/易变的 INNER comparison/Any 或 Cross，以及来源角色；拒绝外连接、存在连接和混合能力。全图另证父输出域完整、无重复和无遗漏的配对。格式53沿用普通叶子的1 MiB预算；region取最高 Task 能力64，文本与Protobuf均沿公共校验，旧Worker拒绝。Task总预算16 MiB、Remote10和恢复权威不变。

## Task65：普通单组键聚合输出分布证明

格式54复用 output_lineage 的输出字段到输入端口/字段映射，并保留 state_codec。仅单来源普通单键 HashAggregate（输入键恰为该映射）或已有 Hash 域的 PartialAggregate/PartialGroups 可携带本证明；不赋予未知输入 Hash，不接纳聚合结果列、GroupingSets、复合键或其他算子。Worker 从真实组 binding 与直接投影重证映射；全图沿选中输入追溯 Hash 合同、桶归属及完整覆盖，输出 Task 身份必须对应原桶。

格式21/28/50保持原有 RowLocal/Join 范围。格式54及含该叶子的 region 最低 Task65，旧 Worker 明确拒绝，文本/Protobuf/sparse wrapper 均保留能力门禁。叶子1MiB、Task16MiB和Remote10不变，未新增执行阶段、数据编码或恢复状态。

## Task66：普通 Window 复合路由

原生格式55接纳单来源普通 HashWindow 的有序键元组（至少两项），逐项携带输入端口/字段，允许同一来源不同类型或重复键；完整逻辑分区键资格、顺序、类型和来源由 Worker 从实际 Window 树重新推导。旧单键格式的键数与端口约束不放宽。格式55保留既有 window/frame/value/range/state_codec 标志，禁止混合其他算子能力及输出沿用证明；combine_aggr 状态窗口继续独立使用格式49。

完整元组对应真实 Shuffle 的相同键序列、类型/比较语义及桶域；全图拒绝键遗漏、重排、伪造与缺桶。region 取最高能力 Task66，文本、Protobuf与sparse包装同步，旧Worker及版本降级明确拒绝。叶子1MiB、Task16MiB、Remote10与既有恢复/取消机制不变。

## Task67：局部状态聚合的既有 Hash 证明

格式56仅承载单来源、无分区键声明的 PartialAggregate 状态导出及非空组键输出 lineage，state_codec 必须启用；沿实际普通聚合树重证直接分组输出和来源，不把局部分组变成完整组。Narrow 读取仍沿上游已证明的 Hash 桶域核对身份和完整覆盖。格式54保持既有能力，不接纳格式56的新状态导出形态；格式3继续不携带输出证明。Task67及包含该叶子的region不能降级包装，旧Worker明确拒绝，文本/Protobuf/稀疏包装一致。叶子1MiB、Task16MiB及Remote10不变，没有新增执行阶段或聚合状态编码。

## Task68：普通 DISTINCT 复合路由

格式57只接纳单来源普通HashDistinct的至少两个有序键；composition必须启用，允许混合类型、重复键和既有state_codec，禁止其他算子能力和输出lineage混用。Worker从实际完整DISTINCT目标/直接输入列重推全部键、顺序和来源，不能用目标子集冒充完整元组。旧格式7/30/36仍保留单键门禁；DISTINCT ON、集合与窗口不借此扩展。包含新叶子的region和稀疏包装提升到Task68，旧Worker明确拒绝；叶子1MiB、Task16MiB、Remote10不变，没有新执行阶段或中间编码。

## Task69：DISTINCT ON 复合路由

格式58接纳单来源DISTINCT ON、2–10000个有序目标键、composition及既有state_codec；禁止普通DISTINCT、其他算子能力及输出lineage混用。Worker恢复时按实际DISTINCT ON目标列表重证完整键序列/类型/来源，保留原生选行排序，不从公开输出列猜键。旧格式36仍只接纳单键，格式57不取得DISTINCT ON能力；Task69及region/稀疏包装不得降级，旧Worker拒绝。叶子1MiB、Task16MiB、Remote10不变；没有新阶段、编码或恢复状态。

## Task70：INTERSECT/EXCEPT 完整对应元组

格式59要求两个来源、HashSet、composition和set_operations，keys为左元组后接等宽右元组，每侧至少两项且两侧合计至多10000。端口按侧连续，同位置类型必须相同，允许同侧混合类型/重复字段和既有state_codec；禁止其他算子能力或输出lineage混用。Worker从实际Set节点重证完整元组及ALL标志，保留节点内NULL/次数语义，不能用格式标签替代证明。旧格式30仍是双侧各一键；包含新叶子的region及稀疏包装最低Task70，旧Worker明确拒绝。宽度或类型不具资格的规划保留旧合法路径，叶子1MiB、Task16MiB和Remote10不变，无新增阶段或中间状态编码。

## Task71：复合 Hash Join 沿用

格式60的普通双来源 HashJoin 使用 Task71。完整有序键序列与格式51相同，原生计算树重证可选 `output_lineage` 的直接列来源。FULL 或无可见直接列时允许空证明，下游只有在证明非空且完整时才可沿用。格式51仍禁止列来源证明且不能消费复合 Narrow 布局。Region 和稀疏包装继承最低 Task71。

格式60的复合键 Broadcast 使用 Task124。至少保留一个流侧直接列的来源，Worker 从实际计算树重证，执行计划继续沿真实 Hash 读取检查下游所需分桶键和桶归属。低于 Task124 的 Worker 或降级包装拒绝此变体。普通 Region 继承所含片段的最低能力。固定 Task101／102 的通用 Range 包装拒绝包裹该能力。沿用既有字段、输出布局和远程传输。

计划校验把每端口完整键序列一起追溯：每步全部字段必须映射到同一已证明来源域，源HashExchange的字段顺序/类型/原桶数精确相同，Narrow的生产Task保持本逻辑桶身份。复合read_group/bucket_groups不作为普通桶，缺失证明、换位、混域和桶号篡改拒绝。按片段建立不可变字段索引，避免每个键重新扫描全部lineage。Filter与直接列投影可复用现有格式21/28/50的多条输出来源记录，输出仍需全元组可见；计算替换、删除键继续补Exchange。重复ValueId但槽位不同的初始复合Shuffle缺少别名等价证明时保守保留Exchange。

## Task72：普通 Window 输出分布证明

格式61只接纳单来源HashWindow，一到10000个有序路由键、window=true及非空output_lineage，允许既有frame/value/RANGE-offset/state_codec标志；禁止Join、集合、composition、子查询、TopN、Range路由或其他能力混用。Worker沿实际Window输入binding与直接投影重证来源，新增窗口结果列不能伪装为输入键；缺失/伪造映射和旧格式降级拒绝。复合键完整路由沿既有元组证明，旧格式8/9/29/55仍不接受输出lineage。

region/稀疏包装继承最低Task72，旧Worker拒绝。全图沿输出来源映射核对共同Hash元组、桶数、完整桶覆盖及Task逻辑桶身份，不能凭窗口输出标签取得布局。内部combine_aggr状态窗口不进入普通输出复用选择，保持格式49。无新增执行阶段、字段、逐行函数或状态编码；叶子1MiB、Task16MiB、Remote10不变。

## Task73：复合聚合分布证明

格式62仅接纳单来源普通HashAggregate、PartialAggregate或PartialGroups，完整有序输入组键2–10000项、非空output_lineage；每个输出来源必须是所声明的组键。PartialAggregate必须携带既有state_codec，PartialGroups仍按实际纯分组图重证。禁止Join/Window/集合/子查询/生成器/TopN/Range等其他能力；旧格式54/56仍仅单键，不放宽旧局部聚合的Any输入合同。

Worker从实际普通LogicalAggregate重建全部组键与直接组输出映射；GroupingSets、聚合结果冒充组键、漏键、换序或不符的来源拒绝。Partial/PartialGroups的键声明只为选中Hash沿用任务增加可验证的输入前提，全图从实际 Shuffle/Narrow 读取证明 Hash 路由键属于完整分组键集合，并核对逻辑桶身份及覆盖。路由所需映射缺失、来源混合或桶不完整均拒绝。额外分组列无需出现在路由中，Join 两侧仍按完整配对键证明桶布局。新叶子及region/稀疏包装最低Task73，旧Worker与降级包装拒绝。叶子1MiB、Task16MiB、Remote10不变，无新字段/阶段/逐行函数或编码层。

## Task74：普通 DISTINCT/Set 输出分布证明

格式63接纳单来源HashDistinct（一到10000个有序键）或双来源HashSet（等宽左右键元组，共2–10000键），composition=true、非空output_lineage。set_operations与HashSet精确对应，可保留既有state_codec；禁止Join、Window、子查询、生成器、TopN、Range等能力。HashSet每条输出来源必须属于声明的左端口，Worker按实际Set输出位置重证；HashDistinct仅普通DISTINCT，DISTINCT ON的实际树不能冒充。

Worker重新推导路由键、直接输出来源和类型；缺映射、右侧来源冒充、换字段或旧格式携带证明拒绝。旧格式7/30/57/59保持原解释。全图对下游Narrow沿实际来源追溯完整Hash字段、桶数和逻辑桶身份，不能由同类型或算子名字推断。region/稀疏包装最低Task74，旧Worker及降级包装拒绝。无新字段、阶段或编码层，叶子1MiB、Task16MiB、Remote10不变；ALL与DISTINCT的值/次数仍由DuckDB执行。

## Task75：显式查询结果端口

`TaskSpec.result_port` 为可选端口编号，protobuf 字段12保留 presence，端口0同样有效。它必须存在于输出端口集合，且不得与 table_output 同时出现。Master 从计划的 result_stage/result_port 赋值，不从 Single/Hash 布局、文件名或 Stage 编号推断结果用途。中间端口及旧任务无该字段，继续采用原编码与本地 Shuffle 语义。

保存格式为 `LEMO_TASK 75`、`result_port N`、`ordinary_task`，随后直接嵌入一份普通 Task，禁止递归包装；包含 Task76 计算时整体最低能力仍为76，不能以结果包装降级。不可变计算基底仍按原方式共享，身份、绑定、原生计算最低能力及16 MiB总预算继续校验；该意图要求 Worker Task75，Remote10不变。网络继续使用结构化 protobuf，不发送此文本信封。

结果端口只表达用途，不携带存储 URI、凭据或选中 Attempt；Worker 依部署配置选择候选存储，Master 仍是唯一选择权威。HDFS 候选与独立结果租约交接见 [结果存储参考](../result-storage.md)。

## Task76：Inner/Cross 左侧完整复制

格式64复用现有 `PartitionedNestedLoopJoin` scope 和 build/probe 端口字段，不新增 protobuf 字段。仅接纳当前已准入的确定性 Inner comparison/Any Join 或 Cross：原生树左侧为完整 build，右侧为 streamed，独立 row-local 来源、完整谓词及输出位置不变。可携带既有原生 codec；禁止等值 Hash 标记、分区配对、Window、聚合图、子查询、生成器、TopN、Range 和其他混合能力，不开放 Outer/Semi/Anti 的新方向。

Worker 解码实际 LP 后重证 Inner/Cross 类型、两侧来源与精确端口，外连接冒充、相同端口、缺来源、旧格式携带左侧复制及篡改方向均拒绝。旧格式20/34/35/53保持原合同；固定右侧复制和分区配对仍可沿旧格式执行。PP 冻结保留计算身份和字段映射，仅对 Inner/Cross 允许受检的分布角色选择；RDD/Stage 与执行图按选中端口验证 streamed 唯一覆盖及 build 完整复制，不把两侧交换成新的关系树。

格式64及包含该叶子的 Region、sparse 和结果包装最低 Task76；旧 Worker 或降级 Task 拒绝。该格式沿用既有 Remote、native build、叶子及消息大小预算。自动广播关闭、未知或超门限且无合格侧时保留原分区配对和10000任务保护，必要准备及校验始终执行。

## Task76：受管表候选写入

`TableOutput.destination` 固定表的操作专属 data 目录，protobuf 字段3；普通结果不得携带该字段。Worker 使用 Stage/Task/Attempt 文件名独占写入并关闭后，`OutputFile.uri/sha256`（字段6/7）报告精确 URI 和完整文件摘要，其他输出字段继续报告行数/大小/端口。Master 验收 URI 必须精确匹配任务目标，拒绝其他 Attempt、未知摘要、混合意图和不完整输出，不下载表 payload。普通表输出 destination 为空只用于旧自有格式。

保存 Task76 包装 `table_destination` 与一份最高 Task76 的普通表任务。以首字段区分 `table_destination` 包装与 `query` 开头的 Task76 计算任务，禁止嵌套、无表意图或空目标；Task75 结果包装与表输出互斥。Result v4 保存候选 URI/摘要，v2/v3 保留旧含义。ExecutionPlan v19 将目标纳入保存及快照身份；普通无目标计划保持 v18，不能用 v18 编码携带新目标。派发要求 Worker 至少 Task76，Remote10不变；部署仍要求同版本统一构建。表事务的状态与回收由 [Iceberg 写入合同](../../guides/tables/internal.md)拥有。

## Task77：固定 Iceberg Parquet 读取 Schema

`TaskInput.parquet_read_schema`（protobuf 字段6）仅由固定内表来源设置，完整携带真实 Iceberg 字段 ID/名字/类型/可空性，独立于计算中间列 ID。空值保持普通文件/Shuffle 原合同；同端口输入必须一致。Worker 原生按 ID 投影并检查文件 ID/类型，缺 optional 列补 NULL。

保存文本 `LEMO_TASK 77`、`read_schemas N`、逐输入 `mapped 0|1` 及非空 `read_schema`、`ordinary_task` 后嵌一份最高76的旧任务（可含75/76意图包装）；禁止内层77。总载荷预算及每 Schema 最多1000列保持生效。Protobuf、不可变快照和绑定比较都保留映射；最低 Worker Task77，旧 Worker 不能忽略后降级读取，Remote10不变。ExecutionPlan v20 仅用于含映射的计划，在每个输入范围之后保存 Schema，并纳入计划身份/计数预算；普通计划保持18/19。


### DuckDB 原生 Shuffle 块

`RemoteFile.shuffle_format` 和 `OutputFile.shuffle_format` 缺省为 Parquet。Remote14
支持显式 DuckDB 格式。该格式携带一份完整、已 checkpoint 并关闭的 DuckDB 文件，
禁止 Parquet parts 和行组范围。接收端以只读方式打开 `main.payload`，
按原生片段的完整列类型绑定扫描，包括 DuckDB 聚合状态。Parquet 仍使用已有边界编码。现有块定位、摘要验证、下载及选中 Attempt 不变。
默认写出 Parquet。启用 DuckDB 原生格式需要在 Master 和 Worker 同时设置
`LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED=1`，并使用同一集成制品的 Remote14 Worker。此前集群实验制品也声明 Remote14，
其结果字段编号与集成版不同，切换时须统一更新 Master 和 Worker。恢复默认配置时移除
`LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED` 和分区 COPY 实验开关 `LEMO_WORKER_SHUFFLE_NATIVE_COPY_ENABLED`。


## Task80 表更新命中计数

UPDATE 表输出的 `count_matched_rows` 声明终端片段最后一列为可空 BOOLEAN。Worker 只统计 true，写入 Parquet 前移除该列，在单文件关闭回执保存 `matched_rows`，含显式零。Master 核对计数存在且不超过输出行数后才接受该 Attempt。Task80 声明能力，结果文本 v7 保存计数，旧 Worker 不接纳该任务。

### Task v83：无源空计算

实际 LogicalEmptyResult 及 Project/Filter 包装由 native restore 重证为无源 RowLocal。该计算最低 Task83；Region、ComputationBase、结果端口与 sparse 包装沿既有最高能力传播，Worker82 在派发前拒绝；降级/错误能力号在解码拒绝。没有增加消息字段，不改变 Remote/EP 格式。format67 专用于实际零上界 LocalLimit 单源 pipeline，保留原 state_codec 槽；恢复时要求实际零 bound，旧 format39/40 仍要求正 bound。正上界片段保持 Task49/50 及原包装资格。表写、上传、mapped-read 包装组合保持拒绝。本批验证状态见[零域 owner](../spark-plan.md#source-free-zero-partition-boundary)。


<a id="parallel-collection-partition"></a>
### Task v84：并行集合 Partition 绑定

format68 仅允许无外部源、无混合算子的 RowLocal 原生集合叶子。`collection_partitions` 声明共享集合的真实分片数（2～10000），native restore 独立核对实际 LogicalColumnDataGet、集合类型/容量及行数不少于分片数。Worker 按 Task 的 `collection_partition` 索引和 Spark 的 floor 公式选片，缺失、越界或用于其他计算的索引一律拒绝；索引 0 必须保留存在性。

Task84 文本在 `computation_task_protocol` 后编码 `collection_partition`；Protobuf 使用 NativeTaskFragment 字段26和 TaskSpec optional 字段13。原计算定义缓存、RemoteTask、快照、重放及结果端口封装均保留该绑定，最低能力为84，旧 Worker83在派发前拒绝。没有新增 Stage 类型或 Attempt 权威，不将分片编码为 native_variants；完整 Stage 校验每片恰有一个 Task。当前不开放 Region 内嵌、表写、稀疏 Shuffle 或 mapped-read 组合。单片/空集合沿原格式，不要求 Task84。

本次未编译或执行测试。分片、调用链、上游依据及原生快照适配差异归 [RDD owner](../rdd-core.md#native-local-table-rdd)。


集合载荷的 VALUES 分类只排除由原生集合证明返回的精确 `LOGICAL_CHUNK_GET` 叶子；生成和恢复均先证明叶子及完整按序 column_ids。该叶子由 collection_partitions 自身声明，format68/70/74 继续禁止通用 values 标志混入。其他常量集合/LogicalExpressionGet 保留通用 VALUES 能力和完整 Single 输入域，不能通过删除集合元数据或 values 标志绕过。此修复不更改保存格式、版本或 Task 索引字段；生成端与 Worker 恢复端均须包含该修复，旧恢复实现仍会错误拒绝集合载荷。源码依据与待运行验收状态见 [RDD 集合合同](../rdd-core.md#native-local-table-rdd)。

<a id="ordered-inner-join"></a>
### 有序双输入 Inner Join：format65 / Task86

显式 format65 使用既有 native Join flags、两来源和成对 Hash 键（单键或复合键），最低 Task86；format65 不代表 Spark 本地 merge 算法。协议层拒绝非 HashJoin、非法编解码或广播等混合能力、缺失或不成对的键及类型/端口不一致。Worker 恢复原生树时重证普通 Inner、隔离来源、完整同序排序与输出排序，具体合同归[SMJ owner](../spark-plan.md#ordered-hash-join-codec-decision)。不放宽旧 Hash Join/Sort 编码。

Region V3/V4 的写出与读取共用子计算格式检查，允许既有有序 Join format65/72/76/77。Region 取子计算和封套的最高能力；普通、计算定义、结果端口和 sparse 封套保留86，Worker85 在派发前拒绝。使用原 WorkerInventory.task_protocol 上限，不新增 Protobuf 字段、数据传输或执行阶段。有序 Inner Join 的 Task86 和 Task110 可用普通表输出字段执行内部表 INSERT：无目标 URI、上传登记、分区或 matched-row 包装。其他有序 Join/Expand 表写组合与映射读取继续受原门禁限制。能力计算不能被较旧封套遮蔽。PG SQL 聚焦场景验证了含 format65 的 Region 按 Task86 派发、两台 Worker 执行及与 DuckDB 一致的完整结果行袋。


Task 110 接纳有序 Inner Join 的 fragment format99。片段保留有序 Join 的输入键及排序契约，另用 `native_lineage` 记录可见输出的直接 Hash 路由键来源。协调器沿真实生产者和桶身份验证下游窄读取，Worker 从恢复的原生计划重新推导来源并核对。format65 / Task86 保留原有契约。普通 Sort Merge Inner Join 在物理准备中只向下游声明与本次左右 Join 键按序匹配的 Hash 候选。较早 Join 留下的其他等值列仍可作为输出，现有片段没有该列的路由证明时由 EnsureRequirements 为其消费者建立所需分布。两侧均为完整 Single 时仍可复用。

Task122 复用格式65、92、93、99、107 既有的 `state_codec` 标志，为普通 Inner、Right、Full 的非路由 HUGEINT 载荷启用已存在的原生边界编解码。生成和恢复两端均从实际原生输入和输出校验类型。Hash 键、局部排序、外连接输出、直接键血缘以及隔离的双输入约束沿用各原格式。Region、稀疏和结果端口沿用原封装并保留最低能力 122；Worker121 在派发前被排除。旧格式无此标志时保持原最低能力。已有 LEFT 的资格沿用原最低能力。Task122 使用原字段和 WorkerInventory 能力等级，限定普通读和输出绑定，拒绝映射读取、表写及 RoundRobin 输出。

Task123 为格式94的 ReplicateRows 使用既有 `state_codec` 标志，限于一个实际输入列上的 HUGEINT 倍数。生成与恢复均校验源列身份、唯一私有类型及到 BIGINT 的检查转换，保持公开输出和倍数溢出语义。Region 和结果端口封装保留最低 Worker 能力 123。普通 BIGINT 倍数沿用 Task105。此能力限于普通读和输出绑定，拒绝映射读取、表写及 RoundRobin 输出。

<a id="ordered-existence-join"></a>
### 有序 Semi/Anti Join：format76/77 / Task90

format76 严格 native SEMI，format77 严格 native ANTI；两者最低Task90。恢复时分别重证实际类型、隔离来源、完整同序Hash键、双侧局部Sort和左键输出排序；互改76/77或降级成65/72均拒绝。输出仅左schema，不使用null-aware Anti合同。Inner65/86、LEFT72/88及输入P/F70/71/87保持。普通/Region/计算定义/结果/sparse保留90，Worker89在派发前拒绝，表写/mapped-read组合继续拒绝。无新行编码、Protobuf字段或Stage；语义和未验证范围归[SMJ owner](../spark-plan.md#ordered-hash-join-codec-decision)，该实现尚无编译或运行证据。

<a id="ordered-mark-join"></a>
## Task113 有序 ExistenceJoin

格式102沿用有序 Join 的编码结构及双输入 Hash 分区合同。实际片段是隔离的等值 MARK 比较 Join，执行完整 ON 条件，双侧局部排序并恢复左侧输出排序。Join 继承左字段并新增 BOOLEAN 标记，原生投影将 MARK 的 UNKNOWN 变成 FALSE。Worker 恢复时重证同序键元组、实际左右数据来源、排序及标记投影。普通 Task、Region、计算定义、结果及 sparse 封套保留 Task113 的最低能力。旧 Worker、降级片段、表写及 mapped-read 组合拒绝。沿用现有消息字段及 Shuffle。

<a id="ordered-left-join"></a>
### LeftOuter 有序 Join：format72 / Task88

format72 使用既有 Join flags、双来源与成对完整 Hash 键，严格 ordinary LEFT；最低Task88，旧Worker87在派发前拒绝。恢复时复用有序图证明但按 exact LEFT 验证；Inner65/86仍只接Inner，禁止互相改标。两侧分区内ASC NULLS FIRST和左键输出顺序保持，右键不提供输出等价性。普通/Region/计算定义/结果/sparse封套保留88；表写/mapped-read组合继续拒绝。没有新Protobuf字段、行编码或Stage，语义与未验证范围归[SMJ owner](../spark-plan.md#ordered-hash-join-codec-decision)。该实现尚无编译或运行证据。

<a id="range-input-partition"></a>
### Task v85：Range 输入分片

format69 专用于独立非空多分片 Range 叶子；shared range_input 保存 start/end/step/partitions，Task 的 optional range_partition 保存真实 RDD 索引，0 保留存在性。Text 在 native_partition 后记录 native_range_input，Task 在 computation_task_protocol 后记录 range_partition；Protobuf 使用 NativeTaskFragment 字段27及 TaskSpec optional 字段14。原 Single/空集合/LocalTable 协议不变，Range 单片不要求 v85。

编解码拒绝零步长、非法参数方向/片数、混合能力、无索引/越界索引及用于其他计算的索引。native restore 再证明真实 fixed exclusive BIGINT range、三常量参数、ordinal 输出投影和步长排序，重算每片饱和边界及 signed ordinal 容量；不会按函数名放行其它回调。完整 Stage 校验真实分片覆盖唯一且完整，Task 重试保留分片索引。缓存、快照、Remote 和结果端口封装传播最低能力85，Worker84在派发前拒绝；当前不开放 Region 内嵌、表写、稀疏 Shuffle 或 mapped-read 组合。

Range 输入 Stage 可作为 Gather 或 Hash 的生产者。Gather 每个生产 Task 发布一个桶，Hash 每个生产 Task 发布完整桶域（含空桶）。Master 为带 range_partition 的 Task 保留 dense 输出，重试仍按原分片索引和同一桶域发布。上游来源、原生适配差异和当前能力范围归 [Range RDD owner](../rdd-core.md#native-range-rdd)。


<a id="partition-input-evaluator"></a>
### Task v87：分片输入上的 P/F evaluator

format70 是多片 LocalTable 的 Project/Filter pipeline，format71 是多片 Range 的 Project/Filter pipeline。沿用 format68 的 collection_partitions 与 format69 的 range_input 定义及 TaskSpec optional 索引字段，不新增 Protobuf 消息字段。Task87 文本复用现有 collection_partition / range_partition 字段名及索引，不增加区分字段，且不能同时携带两类索引。范围、缺失、越界、能力混合、缓存及 Stage 完整覆盖仍由原合同验证。

Worker 在执行 P/F 前选定本片原生输入；恢复证明只接受单输入 Project/Filter 外层及原来的集合/Range 内层，不接受全局算子或混合状态能力。旧 format68/69 不放宽。最低能力87经缓存、Remote、快照和结果端口传播，Worker86在派发前拒绝；Region 内嵌、表写和 sparse/mapped-read 组合继续拒绝。源码依据、原生适配差异及未运行验证状态归[分片 evaluator owner](../rdd-core.md#native-partition-input-pipeline)。

<a id="partition-input-limit-evaluator"></a>
### 分片输入的局部 LIMIT evaluator

format74 为多片 LocalTable 的 P/F/LocalLimit 或 Collect Candidate，format75 为对应 Range 输入。两者最低要求 Task89；旧 format68/69 纯叶子与 format70/71 P/F 证明不放宽。延用 collection_partitions/range_input 和 TaskSpec 的 collection_partition/range_partition，不新增 Protobuf 字段。Task89 文本沿用 Task87 分片字段位置和编码，须与计算最低版本精确匹配；缓存、Remote、结果端口包装及重试保留相同实际分片索引。

原生恢复重新证明 unary P/F/LogicalLimit 链落在原受证叶子：Limit 必须是非负常量、最多 INT64_MAX，offset 为未设置或常量零。先按 Task 的真实索引绑定源分片，再由 DuckDB 执行 Limit，不允许每片应用全局 offset。Single Collect Final 和其 Gather 沿现有格式；新格式仍是独立计算，不可混入通用 region、Join、聚合或新增 Sort。超过容量、缺少/重复/越界索引和旧 Worker 均沿现有入口拒绝。执行语义、上游依据及未运行验证范围见 [RDD LIMIT 合同](../rdd-core.md#native-partition-input-limit)。

<a id="partition-input-topk"></a>
### 分片输入 TopK：format78/79 / Task91

format78 为 LocalTable Candidate，format79 为 Range Candidate。最低 Task91，保持原 collection_partitions/range_input 及 collection_partition/range_partition 保存字段；Task91 沿 Task87/89 的同一分片字段位置解码，计算版本须精确匹配，旧 Worker 拒绝新格式。二者仍为独立 source-free 计算，不可嵌入通用 region，禁止通用 topn/values、Join、聚合、额外来源等混合能力；真实集合叶子的 VALUES 豁免仍须重新证明。

恢复端要求根为实际 LogicalTopN、一个实际子树、正的有界 limit、offset=0、无动态过滤或 unpruned offset；排序键为 child 中的直接绑定列，保留精确类型及 ASC/DESC、NULL FIRST/LAST。其下只接受既有 P/F 和无 offset 常量局部 Limit，最后必须落到原受证集合或有序 Range 叶子。Task 先选择真实来源分片再运行 TopN，不允许在 Candidate 投影掉键或应用全局 offset。单片来源 Final 沿已有完整 Single 原生能力；多片 Gather/Final 复用既有 TopN 合同。执行语义、上游差异和未运行验证状态见 [RDD TopK owner](../rdd-core.md#native-partition-topk)。

<a id="partition-input-local-sort"></a>
### 分片输入局部 Sort：format80/81 / Task92

format80 为 LocalTable 的 P/F/局部 Limit/Sort pipeline，format81 为对应 Range pipeline，最低要求 Task92。复用 collection_partitions/range_input、Task collection_partition/range_partition 的原定义与位置，不新增 Protobuf 字段；计算所需版本与 Task92 必须匹配，旧 Worker 拒绝。保持独立 source-free RowLocal 图，不能嵌入通用 region 或混入通用 VALUES、TopN、Join、聚合、外部来源等能力。

恢复端要求至少一个显式 LogicalOrder，每个显式 Order 保完整输出、一个实际 child、非空直接列排序键，按绑定身份与精确类型重证 ASC/DESC、NULL FIRST/LAST；允许同一实际 unary pipeline 的 P/F 和无 offset 常量局部 Limit。集合按原完整列布局/容量证明选择本片；Range 末端固有的步长 Order 必须再通过旧纯 Range 证明，不能替代显式 Sort，也不能作为任意 Order 的逃逸口。缺少 Sort、投影映射、错列/类型、混合能力或非法分片仍拒绝。执行语义、上游证据、适配差异和未运行验收范围归 [RDD owner](../rdd-core.md#native-partition-local-sort)。


<a id="ordinary-sort-range-shuffle"></a>
### 普通 Sort 的采样与固定 Range 路由：format84/85 / Task94/95

format84 是构造期 RangePartitioner sampling Job 的 mapPartitions 计算，最低 Task94。封套保留经过原格式完整校验的 source-free LocalTable/Range（可含实际 P/F）计算、输入分片数、排序键、seed 与 sketch 的正数预算或 Bernoulli 的 `(0,1]` fraction。sketch 输出固定 `(partition INTEGER, key BLOB, count BIGINT)` 样本元数据；count 是 DuckDB 原生 reservoir 的完整输入计数，空片无样本；Bernoulli 只为选中源片返回候选键，count 槽为零。禁止外部 source、Shuffle 输入、table_output、sparse_shuffle 以及嵌套 sample/map/Region 封套。

format85 是完成构造后的固定 Range map，最低 Task95。封套保存同一实际 source-free 输入定义、输入分片数、全部原排序键及严格递增的 native BLOB 边界；实际 bucket 数为边界数加一，上限 4096。Task 输出只能是对应 Range 布局，业务 schema 不变，key_fields 指向首个业务排序键作布局身份，partition sidecar 只用于 writer 路由，不写入业务行。该格式不使用旧 Range Route 的尾部隐藏 Bucket 列；旧格式的宽度/Bounds/域证明保持严格。允许已有 sparse 封装，不允许外部输入、表写入或 nested Region。

TaskSpec 新增存在性字段 `input_partition`（protobuf values.proto 字段 15、文本同名），只用于 Task94/95，指原输入 RDD split，索引零也必须显式存在。sketch/map Stage 覆盖全部原分片，resample Stage 可以只含真实剪枝分片，Task.id 为 dense index，input_partition 保持原索引；不得同时使用 collection_partition/range_partition，后两者仍封存在经过原格式校验的 child recipe 中并在恢复时绑定。immutable TaskComputationBase 缓存解析后的 spec 和 checked child，实际 Task 不重新解析用户 SQL。格式封套分别有 3/5 MiB payload 上限，保留原 child 的 payload 限制；旧 Worker 无 Task94/95 能力时拒绝派发，不能降级执行。结果端口和 Remote/快照/重放沿既有封装，计算版本必须精确匹配。

行为与源码适配范围统一见[普通全局 Sort](../rdd-core.md#native-ordinary-global-sort)。本次只补源码与测试源码，未编译、未运行测试。

<a id="native-expand"></a>
### 分区内 Expand：format82 / Task93

源码已接入，未编译、未运行测试。format82 是独立的 Spark Expand 原生树资格：恰好一个 typed proxy 输入、非零存储输出、RowLocal 且无分布键/输出 lineage，不携聚合状态、Window、Join、其它 Generator、Range 或 TopN 能力。实际 payload 的 builtin、UNNEST、类型/槽及确定性证明由 [Expand owner](../spark-plan.md#native-expand-codec-decision)维护，并在 native 编码与 Worker 恢复两端重证；transport 的元数据校验不替代 native 树证明。

最低 Task93 从 format82 及其 Region/缓存计算定义传播至派发、文本/Protobuf、结果与 sparse 封套；Worker92 不具备该能力。旧格式不能因 Task header 升级而获得 Expand 资格，Task93 与实际计算能力不一致必须拒绝。本首域不接受表输出或 Parquet 字段映射封套，不修改旧 codec 准入、行数据编码或 Attempt/选中输出权威。协议、原生片段与真实 RDD/网络用例仅写入源码，尚无本批运行报告。

来源/消费者扩展沿已有 Region 组合，不放宽82的树形或混合能力门禁。原来源 recipe、单 typed-input 82 body、普通 P/F/Limit/Sort 分别为既有计算节点，由实际窄依赖融合。零业务输出通过82标准单字段 STRUCT 的私有行数 marker 与普通零业务 Projection 两计算，后者才签 exact-root row-domain proof；82自身仍非零存储输出。内层 Range/Collection recipe 使用既有 V4/Task99，独立82最低仍Task93。直接 RDD 的分片选择是封存源身份后的本地恢复参数，不新增 wire 字段，也不修改 Worker 已固定的 recipe。资格、非确定/可失败 projection 拒绝及未运行范围统一见[Expand owner](../spark-plan.md#native-expand-codec-decision)。

Expand 后普通 COUNT 的分阶段接入复用 Region26/format82/Task93，复合键 Final 的字段来源证明沿已有 format62，direct Partial 组合先展平已有 P/F Region；未新增 wire 格式，资格及未运行验证范围见 [Expand COUNT owner](../spark-plan.md#native-expand-count)。

<a id="native-collect-tail"></a>
### CollectTail 的显式原生封套：format88 / Task98

`NativeTailProgram` 保存非负 `limit`、Candidate/Final 标记和一个独立验证的单输入计算。format88 的业务存储 Schema 与输入完整一致，包含零业务列时原有的私有行数载体；Candidate 是 RowLocal，Final 是 Single。封套不接受嵌套 Tail、Region 或 Range sample/map，不接受输入 schema/输出 schema、能力字段或 phase 被拼接替换；外层 3 MiB payload 限制不放宽内层原格式限制。计算最低要求 Task98，旧 Worker、降级文本头和错误 computation protocol 都明确拒绝。已有 protobuf fragment 的 format/payload 字段直接承接该封套，不增加逐行数据协议。包含 Tail 的 Region 取子计算要求的最高协议版本。

RDD 执行沿 Spark 的每分区 `takeRight`、原有 Single Shuffle、最终 `takeRight`；零 bound 或零父分区返回一个 typed empty 分区，单父分区不增加 Shuffle。EP 用 `SliceSpec::from_end` 区分取尾与取头，比较与 Candidate/Final 配对包含该字段，通用旧 Limit encoder 拒绝把 Tail 当普通 LIMIT 编译。Tail 各 phase 消费认证的计算输出而非重新执行 PP 子树；具体 RDD 输入域见 [CollectTail](../rdd-core.md#native-collect-tail-rdd)。

Worker 恢复时由 DuckDB 原生无分组、无排序的 `ROW_NUMBER` 记录当前输入迭代序号，再用原生 TopN 按序号降序保留末 N 行、Order 按序号升序恢复这些行的输入顺序，最后删去内部序号。重复值、NULL 及零列载体仅为 payload，不参与尾部选择。内存、排序和 spill 仍归 DuckDB。已认证 fragment/Region 的 Tail 事实显式传到 `DuckDBPlan::preserve_input_order`，仅在该 Task 连接内将 `preserve_insertion_order` 设为 true 并在结束恢复，优先于既有 Union 的 bag-result collector 适配；不通过业务列名、表达式别名或 SQL 文本判断 Tail。

Shuffle reader 沿现有 `ShuffleMetadataStore::page` 的固定 map ordinal 及 bucket ordinal 返回选中块，Worker 缓存/下载按原块序保留；DuckDB 的保序文件读取消费同一 location 顺序。该顺序是既定输入迭代域的具体化，不发布任意业务排序保证。Tail 不参与 AQE 新策略、Attempt 选择或来源版本更新；失败/取消沿原 Task、DuckDB stream 与输入 lease 退出，不保留自有行队列。

实际读取固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `limit.scala::CollectTailExec.doExecute/takeRight`、`SparkPlan.scala::executeTail/executeTake(takeFromEnd)` 和 `DataFrameSuite.scala` 的 `head, take and tail` 断言（官方固定提交源码），以及固定 DuckDB 2.0.0 归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `plan_window.cpp`、`physical_streaming_window.cpp/.hpp`、`physical_window.cpp/.hpp`、`window_rownumber_function.cpp`。DuckDB 的 streaming window 为 FIXED_ORDER；无 PARTITION/ORDER 的 blocking window 标记 order-dependent，`ParallelSink=false`，并保持 insertion order。采用这些原生机制，保留 C++ RDD/Shuffle 与既有发布合同，未迁 Spark `HybridRowQueue` 内核或 Java serializer。新增 `native_collect_tail_rdd` 覆盖 phase/codec/存储输入顺序、重复/NULL及空输入场景的源码断言；上述断言仍缺少编译和运行证据。


<a id="native-many-to-one-region"></a>
### 多父窄依赖的原生组合：Region V4 / Task99

`format26` 保留既有 Region 封套；普通单父图继续写 `LEMO_REGION 3`，有序多父端口或分片配方绑定使用 `LEMO_REGION 4`，最低 Task99。V4 的每个端口只能选择 `node`、`external`、有序 `nodes` 三者之一；多父引用必须严格拓扑、schema 一致，重复引用仍要求原生共享声明。没有外部文件或通用行值编解码层参与内部连接。

每个源分片配方节点保存 `partition_id` 与原始 `computation_identity`。前者选择原 Range/LocalTable 切片，不改变外层 TaskContext；后者使 typed execution 能在整个真实任务域校验同一固定配方的全部分片完整且无重复。节点仍有独立编译 occurrence identity，不能把不同父分片误记成同一计算。Range 构造期 sample/map 包装、nested Region、offset/rank 包装仍不得嵌入；Range/collection 仅允许已有受检配方且 partition 索引合法。

Coalesce 的通用父输入设置编译期 `require_inline_inputs`，所有窄父必须归属同一原生 Task，否则明确拒绝，不能退化为中间落盘。Worker 复制并重新绑定原生子图后，用 DuckDB `LogicalSetOperation(UNION ALL, allow_out_of_order=false)` 按端口的父发生次序连接；原生执行计划同时保留输入顺序设置。各父片内 Limit/Sort/投影先在各自子图求值，再拼接，不能移动到合并后的行域。真实 Shuffle 仍是原来的物化边界，没有新增 Stage 类别或输出选择权威。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CoalescedRDD.compute/getDependencies` 与 `RDDSuite` 的 coalesced RDD 分片/依赖断言，约束多父委托、完整行袋和不扩宽分区域。实际核读 DuckDB v2.0.0 的 `logical_set_operation.cpp`、`plan_set_operation.cpp`、`physical_union.cpp`，采用其原生 UNION ALL 和显式有序 pipeline 依赖，保留由 DuckDB 管计算、内存与 spill 的边界；未读取完整 DuckDB UNION 测试族。现有 128 节点、片段 payload、Task variant 容量界限保持，超限拒绝，不以落盘绕过。本次仅修改源码与测试断言，未编译、未运行测试；不据静态接线宣称完整取消、恢复或 AQE 已验收。


<a id="fixed-source-range-shuffle"></a>
### 固定外部来源 Range Shuffle：format86/87 / Task96/97

format86 是固定单外部来源的 Range sampling，最低 Task96；format87 是对应已完成固定边界的 Range map，最低 Task97。共享无源 sampling/map 的参数定义与 bounded payload/envelope 上限，但封套必须含一个与 checked child 完全相同的 source port/Schema/identity，child 为已校验的 RowLocal 原生来源计算，不接受 nested sample/map/Region、TopN/Offset/Rank 或多来源。旧 format84/85 仍只能是无外部来源，不能靠提高 Task header 获取新资格。Task96/97 与实际计算能力精确匹配，旧 Worker 拒绝；Expand82/Task93 和既有 collection/Range-input Task84/85 互不混用。

沿用 `input_partition` 标记原 RDD split，且保留现有 TaskInput/PlanInput 的固定 URI、empty、行组 range、parquet_read_schema 和单 Source 输入端口，不新增 Task 消息字段。非空字段映射沿既有 Task77 外层承载，内层只额外准入本次 Task96/97，完整派发能力仍为96/97；旧 mapped-read 组合不因此取得新计算资格。Stage 的 sketch/map 覆盖原输入域；Bernoulli resample 允许真实剪枝子集但保留原索引；外部输入不得含 producer/shared shuffle，也不得携带表写入。sample 输出元数据、map 的业务 schema/partition sidecar、strict boundary/NUL 保真均沿原合同。TaskComputationBase 缓存 spec/checked child，恢复时将实际已解析的文件输入交给原 child，再构造原生键投影；不是传输用户 SQL 或新增通用行编码。

读取版本、独立准备 Job 持有和源码/验证边界统一见[固定单来源排序](../rdd-core.md#native-fixed-source-global-sort)。本次已补测试源码，未编译、未运行测试。

<a id="general-range-actions"></a>
### 通用 child 的 Range actions：format90/91、Task101/102

通用 Range 包装 Region 时，外部输入端口按任务绑定。不同任务可在同一个端口编号读取不同 Region 分支的输入。外层逐任务核对输入 Schema、生产者和 Exchange，跨任务的读取类型、数据集身份及覆盖仍由同一批任务的内层 Region 图验证。

format90 为通用键采样、format91 为通用 Range map；最低 Worker 能力分别为 Task101/102。保留已有 sample/map 参数、实际 input_partition、严格递增 bounds、键方向/NULL 顺序及 BLOB 元信息，只将 child 输入扩为原已验证的单输出原生计算或 Region。原子计算保持自己的版本与完整来源 Schema/port；外层不带假 Scan，不准嵌套 Range action，不把多输出 Shuffle sinks 当一份输入。旧 format84–87 仍按原无源/单固定来源合同解码，改 header 不能升级旧载荷。新 sample/map 载荷上界分别 3/5 MiB，沿现有有界文本 hex、protobuf、共享 TaskBase/snapshot/Remote 字段传递，不新建行 serde。

Task input_partition 绑定原父 RDD 分区，resample Task ID 可稠密重排。存在时的 read-schema、结果端口与 sparse Shuffle 封套保留实际计算所需的101/102能力；旧 Worker 不接收。Worker 先按实际输入端口恢复 child，再执行原采样/route；有序 child 的输入顺序与分区绑定不能丢失。通用输入只通过调度 Job 的已解析 Task 输入执行，未开放通用 in-process RDD input adapter。

Range map 在[完整 Region 收尾](../rdd-core.md#native-range-writer-finalization)后封装，不作为 Region V4 的内部节点；窄融合先于 writer action，原格式不借此接纳嵌套 Range。

Worker 在 Region 拼装及 Range 键投影期间保留可复制的 DuckDB Join 树。DuckDB 2.0.0 的 `LogicalOperatorDeepCopy::DeepCopy` 调用 `LogicalOperator::Copy`，后者需要序列化往返，因此只在整个 Task 树组装完成后安装执行期 `lemo_map_join`，再由 DuckDB 生成物理计划。该扩展没有反序列化入口，元数据恢复也保留可复制的逻辑树。

外层 schema/输出及内部原 Join/聚合/Region 语义图同时检查，具体分桶、选中分区/完整 map 域、构造期 Job/固定读取生命周期见[唯一 owner](../rdd-core.md#native-general-range-input)。没有新 Coordinator、Stage 类型、Attempt 或恢复状态权威。该格式尚无编译、运行或独立审查证据；协议往返、旧 Worker 拒绝和真实多 Stage 输入尚待运行验收。

<a id="ordered-window-group-limit"></a>
### 有序 WindowGroupLimit 候选：format89 / Task100

下述格式尚无编译或运行证据。format89 对应单键直接列 ROW_NUMBER 候选的原生排序恢复资格；最低 Task100 由叶子向 Region、共享计算基底及外层封套传播，旧 Worker 不得接收。原 format25/Task35 的候选证明保持原范围，提升外层 Task header 不能把旧片段升级为有序候选。

编码与恢复两端对同一 native tree 重证：显式顶层 Order、真实子输出直接列、原宽度/列序/类型、纯候选 Filter/Window/Projection 图、单分组键 ROW_NUMBER、直接排序键以及临时排名列不导出；拒绝丢列、计算排序表达式、混入其它未认证能力或缺失 Order。format89 恰好保留一个经实际 native 树导出的来源分组键，表达候选身份与输出保列事实；PartialWindow 仍为候选局部域，不证明完整分组；完整组仍由真实 Hash Shuffle 和 Final RDD/输入资格证明。Region 沿现有能力取最大值规则传播，不以 Region 外壳替代候选及实际输入域校验。

### Right/Full SMJ 与集合复制：format92–94 / Task104–105

format92/93 分别认证原生RIGHT/FULL Join，均最低Task104；与原65/72/76/77共享实际双Hash域、完整配对键及双侧局部Sort证明，Right输出按右键排序，Full无输出Order。互改类型、键或Sort必须在native恢复拒绝。format94 的普通倍数使用 Task105，HUGEINT 倍数沿用上文的 Task123 能力门禁，均显式使用 generators 标志、唯一typed proxy和RowLocal，实际流式range及payload/参数由原生恢复独立重证；EP仅专用spark_replicate_rows角色编码为94，零业务列marker仅归Expand，不是通用Generator或UNNEST资格。完整机制和范围见[消费者owner](../catalyst-rules.md#optimizer-basic-sql-closure)。

两类资格经Region、缓存定义、派发、文本/Protobuf、结果及sparse传播，旧Worker在准入时拒绝。保持未知格式拒绝；不接受表输出、Parquet字段映射或混合算子标志，不新增Stage类型、行编码或Protobuf字段。带指标时保留Task103外封套，最低Worker取max(103,实际计算协议)，内层104/105保持精确匹配；不能把新计算能力隐藏在103资格下。

### Full BNLJ 完整输入阶段：format95/96 / Task106

源码接入、未编译/未测试。format95 是专用 build 行编号，format96 是去 NULL 的全局匹配 ID 集合；两者只接受唯一 typed 来源、完整 Single 域及互斥能力。95 独立重证原生 row_number 函数身份、完整输入透传及固定无分区无排序 frame；96 重证单 BIGINT 原槽的 IS NOT NULL 与单组 DISTINCT，无聚合状态。master 只将专用 `WindowSpec.full_outer_numbering` / `DistinctSpec.full_outer_match_set` 编码为对应格式，不能用普通 Window/Distinct 资格替代。最低 Task106 沿 Region/base/sparse/结果/Protobuf 和既有指标封套传播；旧 Worker、降级封套、表输出、mapped-read 及未知格式拒绝。未增加 Worker 行数据字段，机制及恢复边界见[消费者 owner](../catalyst-rules.md#optimizer-basic-sql-closure)。

## Task114 RoundRobin Shuffle 输出

RoundRobin 输出布局(3)要求一个普通 Shuffle 输出端口、至少两个桶及空键列表。发送前要求 Worker 宣告 Task114。生产 Task 在 DuckDB 内稳定排序，按不含 Attempt 的 Task ID 派生起桶，再用现有 Parquet writer 的独立桶号向量路由。桶号不进入数据文件的业务 Schema。首批接受有符号整型、BOOLEAN 和无排序规则的 VARCHAR。能力范围及验收见 [RoundRobin 前置包](../spark-aqe.md#aqe-round-robin-prerequisite)。


<a id="disk-cache-control"></a>
## Worker 磁盘缓存控制

内部 ControlCache RPC 绑定 Worker incarnation 和当前 registration。Master 在该注册内单调分配缓存 ID，登记时指定分区数和磁盘预算。Worker 返回本地注册代次，后续请求必须携带该代次。旧 Worker 可返回 UNIMPLEMENTED，调用方保留原计算输入。Worker 用 LEMO_WORKER_DISK_CACHE_BYTES 限定所有实例的总保留量，默认 1 GiB，零值拒绝登记。有效 ID 因容量拒绝时封住该 ID 的迟到登记，并向声明能识别终态拒绝的调用方返回 rejected。旧 Worker 的 missing 回执无法单独确认超时登记已结束。若同一 Worker incarnation 的 inventory 已确认安装不同的非空注册，旧注册由 Worker 维护线程排空，Master 停止重试旧登记；否则继续保留释放责任。

发布携带缓存分区代次、已选中 Attempt、输出端口、输出分区及完整 Parquet 文件的指纹。Worker 核对成功回执，固定完整文件或本地受管缓冲，并在状态锁外有界复制到磁盘。长度和 SHA-256 一致后才可安装分片，随后核对回执和注册再公开不可变文件键。文件下载沿用现有传输。重复请求必须匹配原代次和输出回执。撤销先封住同一代次后续发布，再阻止新下载并等待读者排空。后续代次独立发布。释放封住整个缓存实例，在文件、读者及在途写入都排空后返回 closed。注册更换同步撤销旧文件的新传输资格，再由维护线程确认排空，普通查询关闭后已发布缓存仍可读取。

读取复用远程 Task 的文件键、长度与 SHA-256 字段。由缓存发布的 `disk-cache-<local-id>-<partition>-<version>-data` 文件必须是带摘要的完整 Parquet 文件，沿现有文件传输校验长度和内容。Master 仍以计划中的缓存世代和分片识别失败并退役该世代。广播和 Shuffle 仍使用各自的输入身份。文本和 Protobuf 字段及版本保持原样，实际缓存读取要求接收端支持该准入规则。

依据固定 Spark 4.0.1 的 [DAGScheduler.handleTaskCompletion](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1813) 和 [BlockManager.handleLocalReadFailure](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockManager.scala#L878)，采用成功后公开、缺失后撤销原发布的边界。Lemo 使用自己已选中的 Attempt、缓存世代和 SHA-256，Worker RPC 只核对调用者交付的选中身份，OutputTracker 仍负责选择。


## Task119：受管表固定分区规格

Master 从固定表版本取得 Iceberg 分区规格。对单列 identity 或 day 写入，Task 携带规格 ID、源字段 ID、分区字段 ID、名称和变换，Worker 按该规格绑定写入列。Task119 文本封套校验内嵌任务的旧 identity 源字段与规格一致。Protobuf 使用结构化规格字段，派发要求 Worker 支持 Task119。旧 Task78/79 沿用原源字段解释。

保存执行计划有固定规格时使用 v28，有固定规格和缓存输入时使用 v29。v26/v27 仍可读取。计划恢复和自适应复用比较完整规格。day 只接受 TIMESTAMP/TIMESTAMPTZ 源列及追加，普通及 HDFS 上传任务沿用原有候选文件和完整 Attempt 文件组合同。新增往返和能力门槛断言，未编译或运行。

<a id="task83-empty-table-output-handoff"></a>
## Task83 空写入交接待核查

状态：L2 专项分析，待分配。`pg_iceberg_sql_ddl` 在 `INSERT INTO dates.events SELECT DATE '1970-01-01', user_id FROM business.input WHERE false` 返回 XX000：Task83 的 source-free empty 计算在 `modules/cluster/protocol/src/task.cpp` 拒绝 table_output。该拒绝与现有合同一致，但上游表写入生成了不能通过合同的请求；不能据此把合法空 INSERT 改成预期失败。PG UT 补强候选与恢复 HEAD `fe2a0a148` 的五个前端生产文件的控制制品均复现同一错误；单纯前端私有提取不是该拒绝的新增来源。

下一步沿空关系 lowering、表写入目标和 Worker writer 核对合法空输出的承接者、调用形状及必要版本门槛，保留完整选中输出与提交语义。尚未完成对应固定 DuckDB/Spark 实现与测试的机制核查，不在 UT 目标中放宽协议或补写入能力。完成条件为合法空写入的生产形状与拒绝边界一致，正常/零行提交及真实交接有证据。PG 测试目标引用本条，不另建第二份修复待办。
