# Task、原生片段、远端封装与结果协议

Worker 只执行 NativeTaskFragment。protobuf 操作码固定为 9，文本固定写入 `operation local_plan`，所有解码边界继续拒绝其他操作。protobuf TaskSpec 字段 5（local_plan）与旧字段 8 reserved 并在接收边界明确拒绝，即使同时携带原生片段也不忽略旧字段。

Worker 接纳 1–128 个独立布局的输出端口，每个端口可包含多个 Hash/Range 桶；全部端口共同提交、选择和重试一个 Attempt。公共定义见[TaskSpec / ResultManifest](../../../modules/cluster/protocol/include/lemo/protocol/task.hpp)和[NativeTaskFragment](../../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp)，编码见[task.cpp](../../../modules/cluster/protocol/src/task.cpp)。

Task 文本使用统一的 `LEMO_TASK 3` 外壳；计算形态和附加合同使用结构化字段。配套节点要求相同格式代际，详见[统一 Task 外壳](#统一-task-外壳)。

RemoteTask 的 protobuf 字段 3、5 保留不用，接收时出现对应载荷必须拒绝；文本 Remote 的 has_publication 槽只接受 0，不提供上传发布载荷或恢复执行。表/Catalog 回执遵守各自独立格式。

<a id="ordered-outer-join-lineage"></a>

### 有序外连接的保留侧分区证明

左外连接使用 format 106，右外连接使用 format 107。片段只记录保留侧直接输出的路由键，Worker 恢复时从实际 Join 类型、绑定槽和成对路由键重算并检查来源。父 Join 校验完整、有序的键元组与实际 Hash bucket。源键不兼容时沿用 EnsureRequirements 的 Shuffle 路径。现有无输出证明的 format 72/92 与内连接 format 99 保持各自的解码合同。新片段需要 Task，与 RoundRobin 输出组合时需要 Task。


内部 RPC 使用生成的 protobuf；Task 外壳代际、原生计算形态和可选服务能力分别校验，不把算子组合编号当作网络协议版本。

Master 在当前计划中按 Stage 和计算变体持有 `StageTaskBase`：公共原生计算由受检工厂一次生成不可变 `TaskComputationBase`，保存独立受检值、精确文本编码、本地绑定校验分类及已解析的 Region/输出映射。工厂先验证对象，按需解析 Region 一次，再生成保存编码；不通过文本往返构造内存对象。编译期结构化 Region 使用与外部解码相同的图约束，持有受检子计算；内部校验展开复用这些子对象。可变片段与附加对象完整内容不一致时重新验证；附加对象不进入 wire。逐 Task 校验直接引用基底中的 Region，只检查自身绑定和输出布局，不重新解析公共载荷。每个 Task 只绑定自己的身份、输入、输出布局和表输出合同；`TaskSpec` 的独立片段与共享 base 只能存在一个。计划修订安装后，新工厂使用新快照的基座索引，已提交的工厂和在途 Task 继续使用原版本，不跨查询复用。支持可选 Worker 定义缓存，协议及生命周期见下节。

本地 `make_remote_task_snapshot` 仅对 Task 增量使用私有绑定 codec，保留原解码器的身份、版本、字符串、输入覆盖和容量检查；省略的不可变 base 字节仍计入原 16 MiB TaskSpec 总预算。Remote 外壳复用信封校验并保留 Endpoint 检查、源占位/缺省 fallback 规范化、Remote7 摘要补全和 Remote8 全部 Exchange 摘要覆盖。公开 codec 不提供跳过外部计算校验的入口；独立 Task 仍走完整原路径。

旧节点和关闭 `task-definition-reuse` 时仍发送完整 protobuf 请求。支持 `task_definition_protocol=1` 且已报告安装当前 registration 的托管节点可使用 `SubmitDefinitionTask`：首次完整计算与独立绑定一起提交，后续请求携带定义指纹与绑定；计算载荷和绑定内的 inline fragment 不能同时出现。原完整 `SubmitTask` 保留，公开完整 Task codec 不接纳缺失计算的值。直接/静态登记及尚未安装注册关系时，调度视图使用完整请求；raw capability 仍保持同 incarnation 不变。新增定义信封若超出现行消息预算，在客户端直接回到原完整请求，不收窄旧合法请求域。

### Worker 公共计算定义复用

定义指纹由 `lemo-task-definition-v1` 域及完整 NativeTaskFragment protobuf 值生成，包含原生版本、引擎/build、Schema、Region 与计算合同。Backend 为该查询派发域独立生成 owner，作为正式字段发送，不借用诊断 master_session。缓存键为 registration、owner、query、Stage 和指纹；incarnation 在每次 RPC 外围检查。相同内容的 variant 可共享，变化的内容必须换指纹。输入位置、完整 Exchange/Broadcast 证明、输出与表写合同仍逐 Task 传递和校验，Task 格式代际精确匹配，完整绑定仍独立校验。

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

| 对象 | 当前格式 | 职责 |
|---|---|---|
| Task | v3 | `LEMO_TASK` 必须匹配 [current_task_protocol](../../../modules/cluster/protocol/include/lemo/protocol/task.hpp)，计算形态和附加动作由字段表达 |
| Remote | v15 上限，按实际字段选择 | 输入位置、共享读取、来源证明、缓存资格及可选的 Shuffle 输出资格核验 |
| Result | v7 上限，按实际字段选择 | 完整 Attempt 输出清单与独立结果合同 |

### 统一 Task 外壳

Task 使用一份结构化任务描述。`current_task_protocol=3` 仅表示外壳的解析代际，不随 Join、聚合、Range、结果端口、指标或表分区组合递增。Worker 注册、查询资格检查、同步及注册异步提交均要求与当前代际精确相等；0、其他代际和未知能力均不接纳。当前部署使用配套制品，不提供混合版本执行或保存 Task 的历史转换器。受管 S3 目标扩展了合法绑定域，旧2代 Worker 会拒绝此任务，因此统一改为3代，在注册及派发资格阶段拒绝旧2代，不增加 S3 专属协议族。

计算由 `NativeTaskFragment` 的形态标签、原生载荷、Schema、来源和分区合同表达，附加动作直接由 `TaskSpec` 字段表达。`native_task_validation_class` 和不可变计算基底的 `validation_class()` 仅供本进程选择既有绑定校验，不是传输格式、Worker 能力或持久恢复版本。它们保留当前各计算形态的合法性限制，不参与注册和派发的版本比较。原生恢复继续核对固定 DuckDB 版本及 `native_engine_build_id`，Task 外壳解析成功不授权执行不匹配的原生载荷。

文本的唯一结构如下。字符串使用 `std::quoted`；可选字段使用 `0` 表示不存在、`1 VALUE` 表示存在，包括合法的零值。省略必填标签、非法布尔/计数、重复或尾随字段均拒绝，不从后续字段或计算类型猜测字段是否存在。

| 顺序 | 字段 | 合同 |
|---|---|---|
| 1 | `LEMO_TASK 3`、任务身份、`operation local_plan` | 身份完整；只允许原生计算操作 |
| 2 | `table_output BOOL` | 无表输出时不写表专用字段；存在时写下列全部表字段 |
| 3 | `table_port`、`table_schema`、`table_destination`、`partition_source`、`upload_registry`、`count_matched_rows` | 候选写入合同，不表示已经提交；标量值可为空/零，但仍有标签 |
| 4 | `partition_spec BOOL` | 存在时写 `partition SPEC SOURCE FIELD NAME TRANSFORM`、`partition_fields COUNT` 和逐项 `partition_field`；不再用不同外壳区分字段数 |
| 5 | `sparse_shuffle BOOL` | 显式空块及混合输入合同 |
| 6 | `result_port`、`range_partition`、`collection_partition`、`input_partition` | 每项独立保存存在标志及可选值，不靠格式号推断 |
| 7 | `output_directory`、原生计算描述 | 计算描述包含指标；私有基底快照可省略已经固定持有的计算字节 |
| 8 | `input_ports`、`output_ports` | 完整端口、索引、布局、桶域及键；RoundRobin 直接由布局枚举表达 |
| 9 | `inputs` | 每项位置/对象/空块、`range BOOL [BEGIN END]`、`read_schema`；无映射时也写零列 Schema |

固定分区规格与旧 identity 源字段不能同时生效，匹配行计数与物理表 Schema 的关系继续由共享绑定校验检查。文本编解码不再通过临时追加列或递归包装改变表 Schema。LIST、内部值、Join 来源证明等计算资格由实际类型、形态与绑定校验决定，不再提高外壳版本。

[task.cpp](../../../modules/cluster/protocol/src/task.cpp) 的 `encode_task_spec_impl` 与 `decode_task_spec_impl` 共用这一结构。解码总预算仍为16 MiB（包含外部固定计算基底），集合计数、Schema、原生载荷及实际 Task 绑定继续有界校验。`task_text_parts` 只把同一编码分为前缀、共享不可变计算和后缀，拼接必须等于完整 Task；它不引入另一种保存格式。

#### 生产、消费与验证边界

| 边界 | 当前入口 | 校验／证据 |
|---|---|---|
| 计划绑定与编码 | TaskSpec／StageTaskBase、`encode_task_spec` | 普通计算、结果和表输出共用外壳，不新增执行阶段或状态所有者 |
| 正式 RPC | [worker_wire.cpp](../../../modules/cluster/protocol_wire/src/worker_wire.cpp) | 结构化字段转换；reserved 字段及非法操作仍拒绝，不能靠 protobuf 能解码就认为可执行 |
| 成员接纳与派发 | [Registry](../../../modules/cluster/membership/src/registry.cpp)、[TaskScheduler](../../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)、[WorkerClient](../../../modules/cluster/worker/src/client.cpp) | 精确匹配当前 Task 格式代际，不再按大于等于比较算子能力 |
| 内部快照／Remote | `make_task_spec_snapshot`、[remote_task.cpp](../../../modules/cluster/protocol/src/remote_task.cpp) | 固定计算基底和普通计算快照保留同一字段及预算；Remote 外壳仍是独立合同 |
| 本地保存任务 | `write_task_spec`、测试本地 [read_task_spec](../../../tests/saved_artifact_fixture.hpp) | 只生成/读取当前格式，不保留历史解释或转换入口 |
| 描述与测试选择 | [plan.cpp](../../../modules/query/plan/src/plan.cpp) | `required_task_protocol` 只显示当前格式；有界 `region_fragment` 展示节点形态，测试按真实形态/输入域判断，不再借外壳号识别 Join |

具名 `TaskProtocol.StructuredEnvelopeAndExactGeneration` 覆盖同一外壳、可选零值、精确 Worker 代际、共享计算拼接、缺字段、非法布尔、尾随字段及未知格式拒绝；由现有 `task_protocol` 注册入口运行。现有 Task/Remote/表规格/指标/Region 的文本、protobuf 与快照往返断言同步迁移。上述是断言源码，**本次按用户要求未编译或运行测试**；不能据此声明新制品已通过注册、网络、PG 或多 Worker 验收。

上游依据为 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [TaskDescription](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskDescription.scala) 与 [TaskDescriptionSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskDescriptionSuite.scala)：内部任务描述显式交接身份、资源、依赖和任务载荷，成对编解码并逐字段比较，包括较大的属性值。采用任务结构与计算种类分离、完整字段往返及配套内部交接的原则；保留 Lemo 的 protobuf、独立进程、原生构建身份、字节预算及绑定拒绝，未移植 JVM 任务对象或序列化依赖。DuckDB v2.0.0 的 [Task](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/parallel/task.hpp) 是进程内执行对象，[逻辑算子序列化](https://github.com/duckdb/duckdb/blob/v2.0.0/src/storage/serialization/serialize_logical_operator.cpp)按节点类型和字段恢复；这里只用于边界对照，没有迁移其线程调度或新增存储兼容保证。上游源码/上述 Spark 测试已静态阅读，均未运行。

<a id="collecttail-的显式原生封套format88--task98"></a>
<a id="disk-cache-control"></a>
<a id="fixed-source-range-shuffle"></a>
<a id="full-bnlj-完整输入阶段format9596--task106"></a>
<a id="general-range-actions"></a>
<a id="leftouter-有序-joinformat72--task88"></a>
<a id="native-collect-tail"></a>
<a id="native-expand"></a>
<a id="native-many-to-one-region"></a>
<a id="ordered-existence-join"></a>
<a id="ordered-inner-join"></a>
<a id="ordered-left-join"></a>
<a id="ordered-mark-join"></a>
<a id="ordered-window-group-limit"></a>
<a id="ordinary-sort-range-shuffle"></a>
<a id="parallel-collection-partition"></a>
<a id="partition-input-evaluator"></a>
<a id="partition-input-limit-evaluator"></a>
<a id="partition-input-local-sort"></a>
<a id="partition-input-topk"></a>
<a id="range-input-partition"></a>
<a id="retired-skew"></a>
<a id="rightfull-smj-与集合复制format9294--task104105"></a>
<a id="task-v10-join-分布复用的完整聚合"></a>
<a id="task-v11-局部-top-n-候选配对"></a>
<a id="task-v12-完整域查询组合"></a>
<a id="task-v13-分布式-distinct"></a>
<a id="task-v14-原生窗口"></a>
<a id="task-v15-原生窗口帧与分数排名"></a>
<a id="task-v16-完整域任意条件-join"></a>
<a id="task-v17-原生固定对象输入"></a>
<a id="task-v18-intersect--except"></a>
<a id="task-v19-窗口取值与-filter"></a>
<a id="task-v20-有类型-range-偏移"></a>
<a id="task-v21-原生-values-图"></a>
<a id="task-v22-闭合子查询图"></a>
<a id="task-v23-原生片段表输出"></a>
<a id="task-v24-流式整数生成器"></a>
<a id="task-v25-原生文件行范围"></a>
<a id="task-v26-原生-join-分布合同"></a>
<a id="task-v27--图格式18已退役"></a>
<a id="task-v34-复合-hash-键"></a>
<a id="task-v37-分区配对读取资格"></a>
<a id="task-v47v48-分区闭合区域"></a>
<a id="task-v49v50-局部排序及有限候选"></a>
<a id="task-v51v52-逐种子生成器"></a>
<a id="task-v6-原生片段"></a>
<a id="task-v7-原生分区合同"></a>
<a id="task-v8-分组聚合分区合同"></a>
<a id="task-v82显式-local-sort-lineageformat66实现待验证"></a>
<a id="task-v84并行集合-partition-绑定"></a>
<a id="task-v85range-输入分片"></a>
<a id="task-v87分片输入上的-pf-evaluator"></a>
<a id="task-v9-聚合状态片段"></a>
<a id="task113-有序-existencejoin"></a>
<a id="task114-roundrobin-shuffle-输出"></a>
<a id="task119受管表固定分区规格"></a>
<a id="task41-internal-struct"></a>
<a id="task41内部-struct-存储列"></a>
<a id="task43完整计算类型的-range"></a>
<a id="task57空-shuffle-块"></a>
<a id="task5859经过证明的全局排名阶段"></a>
<a id="task60原生聚合状态窗口"></a>
<a id="task63采样-range-边界"></a>
<a id="task64innercross-分区配对"></a>
<a id="task65普通单组键聚合输出分布证明"></a>
<a id="task66普通-window-复合路由"></a>
<a id="task67局部状态聚合的既有-hash-证明"></a>
<a id="task68普通-distinct-复合路由"></a>
<a id="task69distinct-on-复合路由"></a>
<a id="task70intersectexcept-完整对应元组"></a>
<a id="task71复合-hash-join-沿用"></a>
<a id="task72普通-window-输出分布证明"></a>
<a id="task73复合聚合分布证明"></a>
<a id="task74普通-distinctset-输出分布证明"></a>
<a id="task75显式查询结果端口"></a>
<a id="task76受管表候选写入"></a>
<a id="task80-表更新命中计数"></a>
<a id="保留侧-join-血缘格式50--task61"></a>
<a id="分区内-expandformat82--task93"></a>
<a id="分布式-offset-only"></a>
<a id="分片输入-topkformat7879--task91"></a>
<a id="分片输入局部-sortformat8081--task92"></a>
<a id="原生-range-的计算输出与-shuffle-存储"></a>
<a id="原生多输出区域"></a>
<a id="固定外部来源-range-shuffleformat8687--task9697"></a>
<a id="复合-join-元组格式51--task62"></a>
<a id="多父窄依赖的原生组合region-v4--task99"></a>
<a id="普通-sort-的采样与固定-range-路由format8485--task9495"></a>
<a id="有序-semianti-joinformat7677--task90"></a>
<a id="有序-windowgrouplimit-候选format89--task100"></a>
<a id="有序双输入-inner-joinformat65--task86"></a>
<a id="格式21直接输出列来源与-task30"></a>
<a id="格式22窄依赖-map-与-task31"></a>
<a id="格式23多输入-union-all-与-task32"></a>
<a id="格式24共享分组袋局部证明与-task33"></a>
<a id="格式25局部排名候选与-task35"></a>
<a id="格式28内部值-codec-与-hash-lineagetask38"></a>
<a id="格式29分区窗口与内部值-codectask39"></a>
<a id="格式30完整元组组的分布执行task40"></a>
<a id="格式32带内部值载荷的局部-topntask42"></a>
<a id="通用-child-的-range-actionsformat9091task101102"></a>

## 身份与发布

Worker 接纳后的行为与本地成功条件见[执行功能契约](../../design/worker.md#task-execution-contract)，原生片段到单机 engine 的组件链路及代码问题见[执行架构](../../design/worker.md#task-execution-architecture)。

当前 Task/Attempt 的请求快照、结果选择和 Stage 轮次只保存在 master 内存。正常执行不写恢复回执，也不从目录重建查询；编码与结果验收仍适用。[当前边界](../../design/master.md#45-aqe-的持续迁移与验证边界)。

`query/stage/task/attempt` 标识执行，Worker incarnation 和注册关系区分进程实例。相同 Attempt 和规范描述重发幂等；不同描述不能复用身份。只有关闭完整文件并生成成功清单后才报告成功，调度器验收并选择一个完整 Attempt；失败/迟到输出不参与结果。

`RemoteTask.log_context`（protobuf 字段 8，类型 AttemptLogContext）仅携带可选的 request_id、stage_round、master_session。它不进入 TaskSpec 或 Remote8 规范文本，不增加 Task/Remote 版本，不作为重复接纳内容、Stage 状态、恢复或校验依据；非法诊断文本丢弃，缺失上下文不拒绝合法计算。同 Attempt 首次接纳后诊断值固定，重放只补足原执行确认，不能覆盖已有日志上下文。旧 Remote8 文本工具往返会丢弃这些诊断值，不据此声称新的 Stage 执行协议或混合版本滚动兼容。身份含义及日志传递见[运行日志身份作用域](../runtime-observability.md#身份作用域与显式传递)。

数据端口、目标 Schema、分区编号、文件大小及摘要按相应格式校验。输出清单不授权表提交；表适配收到选中候选并确认原生提交后，才能报告写入成功。

## 原生计算字段与资格

`NativeTaskFragment.format_version` 是当前原生载荷的形态标签，用来选择实际的绑定和恢复校验。它不表示“兼容到第几代 Task”，不能拿它与 Worker 广告值比较。简单扫描、区域组合、排序 Join、Range actions 等可同时使用不同形态；只有当前实现实际支持的形态及字段组合才合法。

| 字段或边界 | 当前约束 |
|---|---|
| `engine_version`、`build_id`、`payload` | 固定引擎及 Lemo 原生 ABI 身份；恢复前核对，不提供旧构建载荷转换 |
| `sources`、`output_schema` | 固定端口、来源身份、类型、字段 ID 和输出 Schema；原生恢复重新证明绑定槽、来源与输出一致 |
| `partitioning`、路由键、来源证明 | 证明完整计算域和实际 Hash/Range/广播关系；名称或 Hash 碰撞不能代替字段身份和布局证明 |
| Region | 有界节点、明确输入/输出、共享计算身份及分区绑定；子图连通、来源覆盖和输出映射均核对，不通过 Task 外壳号授权图形态 |
| Range/collection/input Partition | 由实际计算形态决定哪项分区字段必须存在；不能把存在的0当成缺失，也不能在不适用形态中附加分区字段 |
| 内部值与状态 | 仅通过已采用的 DuckDB 原生边界编解码；聚合中间状态不等于最终标量。内部类型、键资格、空值及排序/Hash语义逐形态校验 |
| Join/Expand/Sample/宽载荷 | 保留各形态对 Single 结果、表写、映射读取和 RoundRobin 的既有资格限制；同代 Task 不是放宽这些限制的凭据 |
| 指标 | 原生计算描述保存完整指标定义，固定基底保留绑定及结果预期；指标不再用另一份 Task 包装计算 |

语义与完整边界由[共享 Task 绑定校验](../../../modules/cluster/protocol/include/lemo/protocol/detail/task_binding_validation.hpp)、[原生片段合同](../../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp)、[Task 校验实现](../../../modules/cluster/protocol/src/task.cpp)及实际 DuckDB 恢复共同落实。当前分组、窗口、Join、Range、TopN、集合及子查询的实际执行资格和限定证据分别归 [RDD 核心](../rdd-core.md)、[原生语义绑定](../planning-kernel.md)、[AQE](../spark-aqe.md)与[类型语义](../sql-semantics.md)。本页不把节点能表示或 codec 能往返扩成一般 SQL/类型支持。

### 结果端口与表候选

`result_port` 必须引用真实输出端口；执行成功、结果保留、客户端消费和资源释放仍是不同事实。结果批次及租约见[集群协议](cluster.md)，Task 不持有客户端游标状态。

表输出使用固定的 `TableOutput`。identity 源与固定分区规格互斥，规格字段数由列表表达；matched-row 计数与物理表 Schema 的关系由绑定校验直接核对。`destination` 是原操作目录，`upload_registry` 沿原候选上传登记；Task 仍只产生候选，完整选中集合经表适配取得提交证据后才报告表写成功。详见[受管表写入交接](../../design/managed-tables.md#与前端计算的交接)。

读取 Schema 在每个 `TaskInput` 中独立保存，以固定字段 ID 验证文件映射，不靠路径或显示名称推断。没有映射时保存零列 Schema；存在映射也不能绕过当前计算形态的准入限制。

<a id="task83-empty-table-output-handoff"></a>
<a id="task83-空写入交接待核查"></a>

#### 无源空结果与受管表写入

[Task 校验](../../../modules/cluster/protocol/src/task.cpp)拒绝直接给无源空计算（本地校验类别 83）附加 `table_output`。[写入准备](../../../modules/query/integration/src/query_write_preparation.cpp)对受管追加和显式分区覆盖先检查单 Stage、单 Task 的无源片段，恢复原生计划，剥离可选的单输入投影和过滤后，确认根节点是无子节点的空结果。满足条件时，按原输出 Schema 绑定显式空输入，再附加表输出并重新校验计划。零行 Attempt 的封存及提交见[受管表合同](../../design/managed-tables.md#显式分区覆盖)。

原 `INSERT INTO dates.events SELECT DATE '1970-01-01', user_id FROM business.input WHERE false` 曾在 Task 校验处被拒绝。[DATE 分区用例](../../../scripts/metadata_partition_sql_cases.py)在空表和已有数据时都检查零行追加后元信息位置不变。`pg_iceberg_sql_ddl_partition_identity` 的 `identity_date` 在 2026-12-14 本地制品（lemo 摘要前缀 `ff8215b88f1f`）上通过。该证据限于当时的日期分区追加场景。

### 输出布局与显式空块

布局由 `OutputLayout` 枚举和端口字段表示：Single、Hash、Range、RoundRobin 具有各自完整桶域/键要求。RoundRobin 不新增外壳版本，实际实现仍负责稳定输入次序和按 Task 身份派生起桶；不能按 Attempt 改变路由。

`sparse_shuffle` 允许受支持的多桶 Shuffle 用明确零行/零字节和空摘要表达空块；该桶不生成 payload，仍属于完整 manifest 和选中域。普通结果及表写的空输出继续遵从自己的 Schema/文件合同，不因启用空块而省略。具体 Writer、段和受管缓冲校验见[Shuffle](../../design/execution/shuffle.md)。

## Remote 输入与结果

RemoteTask 继续显式保存 incarnation、registration、TaskSpec、输入块/共享读取、Broadcast 和控制相关身份。Remote 文本格式与 Task 外壳是不同合同，字段及能力归[Remote 编解码](../../../modules/cluster/protocol/src/remote_task.cpp)和[集群协议](cluster.md)；本次不改变输入副本、选中输出或恢复权威。

Exchange 输入需要完整生产者/Stage/Attempt/端口/分区域及摘要证明，Master 的 OutputTracker 是唯一选中输出权威。共享读取按固定快照解析位置，不能重新选择上游 Attempt；缺失或损坏沿原 FetchFailed 链交给 DAG，不在 codec 中静默替换计算。Broadcast 固定完整对象身份、版本、空块与内容证明，Worker 缓存仅复用有效驻留，不成为第二份逻辑有效性权威。

Result 文本按实际字段使用独立格式，完整保存 Attempt 和所有输出端口/分区。候选 URI、文件格式、Parquet parts、表写摘要和 matched-row 元信息按实际结果验收。单个端口成功不等于完整 Attempt 成功；清单解码成功不表示已被 Master 选中或已提交表事务。

结果输出仍由 Writer 在最终字节封存后交付位置及摘要 receipts。Worker 校验所有 receipts 和完整布局、原子登记 artifact 后才报告候选成功；它不从普通文件回退重建 receipts。位置可以是文件、容器段或不可变受管缓冲，不要求逻辑 manifest 路径总有独立桶文件。身份、大小、摘要、消费读者和删除责任见[Shuffle 物化](../../design/execution/shuffle.md)及[结果租约](cluster.md)。

## Worker 磁盘缓存控制

`CacheUsage` 和 `EvictCache` 仅报告/驱逐各自拥有的空闲缓存，不授权撤销选中输出、活动读者或表文件。控制请求和结果字段以 [Worker 协议](../../../modules/cluster/protocol/include/lemo/protocol/remote_task.hpp)及[集群协议](cluster.md)为准。进程代次、注册围栏、未知回复、取消确认和物理清理仍沿原所有者核对，不因 Task 格式统一而合并状态。

代际2引入、当前代际3保留的 TableOutput 字段包含可选 `table_storage_schema`，字段身份、名称、可空性与逻辑输出一致，只接受受管存储允许的精确类型适配。普通输出不携带此字段。变化属于外壳结构升级，不保留代际1解析器或混合制品执行；保存 Task 需由配套制品重新生成。逻辑 TIME 的整数微秒存储沿[内表类型合同](../../design/managed-tables.md#内表逻辑类型与-parquet-存储类型)，只在该表明确声明物理 Schema 时生效。

TableOutput 的 `preserve_input_file`（Protobuf 字段9）只允许完整单文件来源、单输出、非分区且非 COW 计数的表输出，并要求实际物理 Schema。Worker 在读取前重证原生树为完整逐列恒等复制，拒绝过滤、计算和列重排；随后复制封闭输入字节、执行 DuckDB 验证扫描，再沿原输出文件及位置/指纹回执发布。该位不是通用跳过计算的许可。文本/typed Task、保存计划32及复用比较均包含该位。

受管 S3 目标沿同一 `TableOutput` 及上传登记地址，规范目标为 `s3://`；仍使用当前 Task 代际，不另设 S3 执行族。Worker 在原逐文件上传清单登记后条件发布字节，成功关闭后才返回候选；不使用 HDFS inode 绑定，详细所有权及限制见[S3 warehouse](../../guides/tables/internal.md#s3-内表-warehouse)。
