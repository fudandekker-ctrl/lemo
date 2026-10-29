# 集群成员、资源与结果保留协议

本文维护集群接口和预算契约。部署见[指南](../../guides/deployment/cluster.md)，SQL 计划/结果接口见[frontend–master](frontend-master.md)。以下条目单独标注原记录的验收缺口，不能从接口实现推断已运行通过；完整原文见[历史快照](../../history/cluster-snapshot-2026-10-27.md)。

当前准入固定 DuckDB `v2.0.0` 与 Hash 标识 `duckdb_hash_2_0_0`；旧版本 Worker 和旧 Hash 标识均拒绝。Hash 分区保存计划也使用新标识，旧 Hash 保存计划需由旧运行制品处理；未承诺跨版本恢复或滚动升级。

## 能力准入的检查层次

核对日期：2026-10-30；成员/状态合同沿main `bb3b260`，原生Task能力沿本任务分支。静态阅读不是新运行验收。以下区分 codec 能读、集群可接纳和某查询可执行，不新增协商接口。

| 检查 | 当前源码与合同 |
|---|---|
| 成员固定兼容性 | [registry.cpp](../../../src/master/cluster/registry.cpp) 的 compatible 要求 worker_id 匹配，DuckDB v2.0.0、Remote 7、duckdb_hash_2_0_0 精确匹配，Task允许5..18；每次派发还须按真实片段检查最低Task能力，不能仅凭成员注册通过推导查询可执行 |
| 同 incarnation 能力稳定 | resource_update 拒绝 result_lease_protocol/task_status_protocol 在同一进程代变化；资源配置允许按其独立 revision 和确认合同更新，不能据此改变功能能力 |
| inventory 编码与缺省 | [remote_task.cpp](../../../src/protocol/remote_task.cpp) 的 decode_worker_inventory 读取 v1—v4；缺失 result_lease_protocol 或 task_status_protocol 的旧编码显式为 0。Task/Remote 号不推导这两项能力 |
| 游标结果能力 | [coordinator.cpp](../../../src/master/query/coordinator.cpp) 的 validate_worker 只在 remote_result 模式启用，按 endpoint/incarnation 查询并最多缓存256项；要求结果保留协议精确为1，不按 registration 或资源版本另建能力值 |
| 准备顺序 | [task_set_manager.cpp](../../../src/master/scheduling/task_set_manager.cpp) 先取得 offer/预留，再 validate_worker，再 prepare_attempt 和 Submit；托管模式走原有界 I/O 池，静态驱动保持同一先后关系。拒绝不构成全查询派发前预检 |
| LocalPlan 内层要求 | [local_plan.cpp](../../../src/protocol/local_plan.cpp) 校验版本范围及逐类型/函数/节点最低版本；[WorkerInventory](../../../include/cspark/protocol/remote_task.hpp) 当前没有独立 LocalPlan 最高版本或逐算子/函数清单，不宣称自动匹配任意内层版本 |

结果保留不足抛 WorkerCapabilityError，QueryService 映射为0A000；这是查询准备失败，不能靠普通 Attempt 重试循环假装取得该能力。原注册/取消和未知占用规则仍适用。此查询可能已在别的 Worker 执行工作，失败退出须继续清理；transport 不替调用方自动重放或协商降级。

已阅读 [consumption_test.cpp](../../../tests/master/consumption_test.cpp) 的 capability_rejection 场景：旧能力 Worker 的游标查询失败且未向该 Worker Submit，随后独立的旧交付入口仍可使用它。此场景不证明整个混合能力集群可自动避让。[registry_test.cpp](../../../tests/master/registry_test.cpp) 包含旧 inventory 能力缺省及状态能力解码断言；本次未执行这些测试，也未验证跨版本滚动部署。


## 线协议

复用[gRPC内部通信](transport.md)的 service command 6，正文以 `CSPARK_CLUSTER 1` 开头。文本字段用 `std::quoted`，拒绝 NUL/额外字段，最大 1MiB。身份 1..80 字符，允许字母、数字、`-`、`_`。

| 操作 | 正文剩余字段 | 响应 |
|---|---|---|
| register | `"worker_id" "incarnation" "endpoint"` | `"registration"` |
| register_with_lease | `"worker_id" "incarnation" "endpoint"` | `"registration" lease_ms` |
| heartbeat_report | `"worker_id" "incarnation" "registration" "inventory"` | `accepted` 或 `reregister` |
| heartbeat | `"worker_id" "incarnation" "registration"` | `accepted` |
| task_status_updates | `"worker_id" "incarnation" "registration" "status_batch"` | `accepted` |
| diagnostics | 无 | FIFO、资源与查询状态文本快照 |
| release | `"request_id"` | `released`，仅终态且清理完成 |
| members | 无 | `CSPARK_MEMBERS 1 N`，随后 N 行上述成员字段 |
| drain / resume | `"worker_id"` | `accepted` |
| submit | `"request_id" partitions "sql"` | `accepted` |
| status | `"request_id"` | `CSPARK_QUERY 1 state "detail" "opaque_key" bytes "sha256"` |
| cancel | `"request_id"` | `accepted` 或 `terminal` |

status 成功时返回服务登记的结果对象 key，文件通过现有 command 4 获取，不接受客户端路径。未成功的 key/hash 为空、bytes 为零。错误使用现有 RPC error，不伪装成成功正文。

同一有效注册关系的重试直接返回原 registration，不重新读取 inventory 或重建容量账本。其他注册在 Registry 锁外读取 inventory；开始读取时记录 registration 和租约失效状态，安装时在锁内重新核对。期间已有不同注册关系生效或租约失效状态变化时，拒绝旧读取结果并提示重试；并发完成的相同有效注册关系可直接返回当前 registration。迟到请求不能覆盖新 incarnation 或清空新预留。

Worker inventory command 16 仍要求最前的 incarnation 信封；旧 v1 响应为 `CSPARK_WORKER_INVENTORY 1 "worker_id" "duckdb_version" task_protocol remote_protocol "hash_semantics" slots threads memory_bytes active_count "attempt_key"...`，活动 key 唯一且数量最多 4096。Remote v5 沿用 v4 全部输入来源和 publication 字段，末尾新增 `registration "token"`，托管 Worker submit 验证该 token。旧独立 Worker/静态入口仍支持 Remote v1–v4，不隐式依赖成员服务。

inventory v3 在 v2 的资源 revision/ready/config 后追加 result_lease_protocol，当前 Worker 通告 1；客户端仍读 v1/v2，缺失能力明确为 0，不从 Task/Remote 版本推断。结果保留能力在同一进程代内固定，Registry 在同代资源更新时拒绝改变。远端游标查询在每个选中 Worker 的第一次任务准备中读取该能力（每查询最多缓存 256 个 endpoint/incarnation），要求精确版本 1；不支持时在该节点实际 Submit 前以 0A000 使查询失败，不会等到结果发布才发现。旧整文件查询不要求该能力，原注册兼容检查保持；混合能力集群尚未增加自动过滤/路由池，不会自动降级重提查询。托管检查在已有有界 I/O 池中执行，静态入口用相同准备顺序；记录 Attempt/预留并通过原关闭确认清理，不新增能力权威。

<a id="task-status-updates"></a>
### 主动 Task 状态通知

当前 Worker 通告 inventory v4：在 v3 的 `result_lease_protocol` 后再追加 `task_status_protocol`，当前为 1。新客户端读取 v1–v3 时明确为 0；同一 incarnation 内能力不得变化。新 master 接受旧 Worker 并保留既有状态读取；旧 master 不支持 v4，升级应先 master 后 Worker，不承诺任意混合版本滚动升级。

批次为 `CSPARK_TASK_STATUS_UPDATES 1 count`，随后每项为 `sequence "query_id" stage_id task_id attempt_id state`。最多64项、编码最多64KiB，序号非零；状态为 queued/running/succeeded/failed/fetch_failed/cancelled/lost。批次只带状态，不复制 ResultManifest 或错误正文；终态后复用既有 Worker status command 3 取一次完整元信息，随后继续原校验与选择，类似 Spark 间接结果取得。托管运行期间无逐 Task status RPC；查询或 Stage 的管理时钟不因此取消。

Worker 每个 Attempt 最多保留一个尚未确认的最新通知，序号单调递增；旧确认不能删除更新的终态。网络错误可重发该通知，不能因此重执行 Task。成功确认仅表示 master 接收了该观察；未知/已结束查询或旧 Attempt 被忽略，不再建立调度状态。新注册代次丢弃旧通知，暂时断线后重获相同注册关系则仍可重发。

接收端校验 Worker ID、incarnation、registration 及通知能力，状态消息不延长成员租约。查询调度邮箱还核对当前派发的完整 Attempt 和 Worker 身份，按序号去重且终态不可退回运行态。Worker 的终态通知在执行线程清理后发送；退休 Task 的迟到成功只确认终止，不选择输出。没有通知、通信不确定、取消尚未完成等情况继续沿既有超时/失联/关闭核对，不提前归还资源。通知与一次取得的终态矛盾时显式失败，不靠错误文本猜测重试。

资源扩展使用 inventory v2，在 v1 的活动 Attempt 列表后追加 `resource_revision resource_ready "resource_config"`，头版本改为 2；配置格式见[Worker 管理](../../guides/deployment/worker.md#资源策略与在线管理)。资源更新 RPC 为 command 19（18 保留给通用进程信息），支持 `get` 与 `set expected_revision "request_id" "resource_config"`，仍使用 incarnation 信封。master 仅接受单调资源版本；无新版本的预算跳变拒绝，合法更新不更换 registration 或清空未知预留。更新中成员状态 updating，不接纳新预留；在线缩容允许实际活动/预留暂时高于新容量，停止超额派发。
## 大规模成员生命周期

新 Worker 使用 `register_with_lease`：首次注册仍反向核验 endpoint 上的 incarnation、稳定身份和 inventory；并发核验最多 2 项，超额返回既有 status 3 / WorkerBusy，由 Worker 退避重试。相同活跃身份、实例和地址的重发返回原 registration，不更新租约，不重复反向核验；它只恢复丢失的注册确认，后续心跳才续租，并且只有已确认的上报心跳能确认Worker当前资源版本/更新围栏，不能用旧注册回复确认新配置。核验开始与结束之间注册代次发生变化时，较早核验不能覆盖已经生效的新代次。

`heartbeat_report` 携带与 command 16 相同的 inventory v1–v4 编码（嵌套引号转义，完整集群请求仍不超过 1 MiB）。接收端在同一成员锁内校验当前代次、协议/能力、单调资源版本和预算后安装快照并续租；此路径不反向访问 Worker。未知、失联或被替换的关系返回 `reregister`，不会由心跳复活旧代次。非法 inventory 不更新资源或续租；Task 状态通知仍不续成员租约。

关闭结果未知的查询继续保留预留。上报心跳成员的后续关闭核对交给 2 个固定后台线程，每 Worker 最多一项在途；每轮一个查询，未确认时至少间隔 1 秒并在该 Worker 的待关闭查询间轮转。代次更换后旧关闭确认不能释放新账本。旧 `register`/`heartbeat` 保留原回复和同步反向核对语义；旧路径不属于万级组群优化路径。先升级 master，再升级 Worker；新 Worker 不向旧 master 自动降级。

成员表当前总记录上限 65536（包含尚未回收及显式排空的失联身份）。到期索引每身份仅一项，续租不累计历史定时器；失联立即撤销活跃地址/注册索引、围栏旧代次，清除该代次账本。普通 lost 记录再保留 `max(2 × lease_ms, 60000ms)` 后回收；显式 draining 策略保留到 resume，以免节点重新加入后绕过排空。新身份可以复用已失联身份的 endpoint；清理历史不能令旧 token 有效。达到总量上限仍明确拒绝，不驱逐活跃或显式排空身份来接纳新节点。

调度的可选版本快照仅包含成员身份、容量与可调度状态；draining/updating 仍是有效输出所有者，不能被当成 lost。只有身份、容量或状态变化才更新视图版本；普通心跳不令调度反复重建成员表。预留、释放、输出接纳和未知终止的权威不变，快照不授权绕过账本。

## Worker 输入下载准入

显式 Remote v7 广播输入另走 Worker 临时副本复用，默认容量 256 MiB，启动时 `CSPARK_BROADCAST_CACHE_BYTES` 可调整，0 关闭。按查询、源地址、选中块 key、字节和摘要隔离；相同块的并发请求等待同一下载，发布前验证摘要。消费任务持有副本租约，成功共享的输入不再计入其私有输入暂存预留。容量不足、单块过大或条目达到 4096 时回退到原校验下载路径，不等待缓存容量。

本地源范围任务也复用这一临时副本容量：仅 Task 范围非空且来源为 CoordinatorSource 时启用，按查询、depot 地址/key/整文件字节隔离，与 Exchange 摘要键分域。多个范围仍独立读取，不合并或去重结果；URI 直读和普通完整文件任务保持原路径。容量同为上述 256 MiB/4096，0 同时关闭两类复用，超大文件回退；所有任务退出并关闭查询后回收。普通源仍依赖固定文件查询期间不可变，不新增来源 SHA 证明或跨查询缓存。source_bytes 继续计每次逻辑消费的完整来源字节，实际节省应使用 transport files_sent/bytes_sent，不能把缓存命中当成网络传输。

查询关闭后等待全部任务退出，再在原 reap 流程删除广播副本；有租约或删除失败时保留条目和容量，不提前确认完整清理。只复用查询内 Parquet payload，不共享 DuckDB hash table，不跨查询/Worker 重启持久复用；缓存预算独立于下述私有下载预算和 DuckDB spill。

文件输入在计算前并发预取：每任务最多 4 个读取线程，共享每 Worker 最多 4 个读取/校验许可，以及每个实际来源端点最多 2 个许可；两种额度原子申请，端点等待不占全局许可。主位置失败先归还原额度，再按镜像实际端点申请；成功许可覆盖摘要校验，广播/倾斜缓存首次下载共用。暂存预留覆盖整个任务的完整文件输入集合，默认 8 GiB，可在启动 Worker 时用正整数 `CSPARK_SHUFFLE_STAGING_BYTES` 调整；任务自身超过预算明确失败，容量暂时不足则等待，并响应取消及停机。不会部分预留输入集合后继续占用更多空间。

预留覆盖 `.download` 与完整输入，任务退出后删除私有 inputs 目录，再释放容量；删除失败保留预留；后续取消清理确认整任务目录删除成功时立即归还，仍失败则继续保留到查询清理确认移除。保留 Attempt 去重记录不再延长已删除输入的额度占用。下载每 64 KiB 检查取消，单次连接/收取仍受现有 3000 ms RPC 超时约束。此预算不含 DuckDB spill、URI 读取缓存、生产输出或恢复文件；文件系统剩余空间检查也不能保证其他进程不会耗尽磁盘。

## 分区结果暂存预算

Coordinator 的 `--result-staging-bytes BYTES` 控制当前服务按需结果分区共享暂存预算，默认 8589934592，0 拒绝非空分区消费。PG 游标正常提交仅发布远端清单，首次消费某分区才申请完整大小并下载，EOF/Close 关闭流并确认删除副本后归还额度；删除失败保留到查询清理。容量不足在 fetch 时明确失败，不等待其他消费者，也不倒退执行成功事实。每查询同时只有一个下载分区；旧整文件下载、spill、源镜像、元数据和历史会话不计入此预算。diagnostics 返回 CSPARK_RESULT_STAGING 1 CAPACITY RESERVED，不能作为实测物理磁盘指标。详见[结果交付契约](frontend-master.md)。

## 扫描规划配置

`coordinator-serve` 可指定 `--scan-max-bytes BYTES`（默认 134217728）、`--scan-open-cost-bytes BYTES`（默认 4194304）、`--scan-min-partitions N`（默认 0，最多 10000）。配置应用于正常 PG 的固定来源 lowering 及 SQL 兼容编译回调，服务启动后捕获固定值。`sql`/`explain` 命令也可使用这三个选项。

扫描期望并行度与 Shuffle 的 --partitions 分开；目标大小与文件分组/已有行组范围共用，但不是实际任务数或磁盘/网络字节硬上限。未知元数据回退、不可拆文件、默认行组元数据收集门槛与恢复规则见 [执行计划](execution-plan.md)。未从实时 Worker 数动态重规划，不宣称性能收益已验证。

Worker 的查询关闭围栏保存在当前 `session-<incarnation>/closed-queries/` 下，以编码查询身份命名的空文件表示，不在常驻内存中累积历史查询集合；内存集合只跟踪仍待任务或缓存清理的查询，排空后移除。关闭在原有互斥边界内先建立标记，再取消和清理任务；写入失败返回错误，调用方可重试。同一 incarnation 内重复关闭幂等，任务清理后仍拒绝该查询的所有迟到 Submit。标记不按 TTL 删除，每个历史查询保留一条磁盘目录项；它们不是重启恢复状态，新 incarnation 先拒绝旧 RPC，再使用自己的空围栏目录，旧 session 保留既有清理规则。

通用 artifact 清理现在区分撤销和排空：erase_artifacts 撤销前缀下的新下载，有在途发送时返回 false 并保留注册，调用者不得删除文件或归还额度。发送者在打开文件前取得持有计数，流关闭后释放；最后一个已撤销发送者退出，在传输锁外通知所有者重试。Worker close_query 因此可能在计算已结束时仍返回 draining，并在发送退出后再 reap；取消执行后的私有目录清理也遵守传输排空。Master 结果 release 若仍在下载则明确要求重试，查询目录及预留继续保留；过期查询由现有 sweep 重试。传输排空本身不提供查询执行后的消费租约；独立结果保留由下文结果租约负责，仍不提供重启持久保留。

Worker RPC command 21 提供 incarnation 范围的结果保留：`hold <lease_ms> <output_index> "<sha256>" "<完整 ResultManifest>"` 返回确定性 artifact key，`renew <lease_ms> "<key>"` 续租，`release "<key>"` 返回 released/draining。TTL 为 100..3600000 ms；默认每 Worker 独立保留上限 8 GiB/4096 条，普通文件按完整文件字节计费；合并 Shuffle 输出按每个租约固定的整个容器文件字节保守计费，同容器的多个租约不去重。硬链接不额外复制内容，下载仍只返回被保留块的区间。首次 hold 检验成功任务的完整 manifest 和文件 SHA，在锁外摘要后重新核对条目，建立 session/results 独立硬链接；重复 hold 绑定原 manifest 摘要与 payload，不更换身份。close_query 的 closed 只确认普通任务清理，不代表这些独立结果保留被释放。

结果保留不占计算槽，续租不接受已经过期/撤销的条目；后台约 100 ms 检查周期触发到期撤销与排空，删除失败保留额度继续重试，最后一个发送者退出也触发清理。此周期不保证实时回收/取消上限。保留仅在当前 Worker 进程代内有效，不提供跨重启结果恢复，旧 session 文件不被新进程自动重新发布，也未新增旧 session GC。正常 QueryService/PG 已接入该保留及逐分区获取；消费续租与远端保留续租分开，见结果交付契约。

Master 执行 API 新增 execute_remote_partitioned：身份投影查询保留选中的 Worker 结果后发布 result-remote.txt，不下载最终 payload，也不创建 result-data。execution.context 使用 remote_partitioned_query，清单 CSPARK_REMOTE_RESULT 1 最多 10000 条/4 MiB，绑定 query、stage/task/attempt、输出下标、owner/incarnation/key/bytes/SHA。发布和取消沿用原 Publishing fence/receipt；发布不确定时保留远端引用与暂存清单，发布前失败按 Worker 的 release_query 批量尝试回收，通信不确定由 TTL 兜底。

发布前的 hold/renew 按协议状态区分：连接失效或状态 2（输出/租约不可用、原文件失效）交给原 DAGScheduler.output_lost，放弃本轮保留并按单调 Attempt/既有重试预算重算，再准备完整清单；状态 1 的畸形请求、manifest/保留身份冲突和容量不足保持终态失败，不据错误文字猜重试。准备与发布分开，Publishing 以后不会进入此循环。并发同身份 hold 在摘要后再次检查已有保留，可幂等续租，不能覆盖其他身份。确认与发布之间仍可能发生 Worker 失效，消费阶段按原失败规则处理。

恢复只在清单与回执摘要一致、有效计划结果任务完整且各引用匹配非失效选择回执后确认远端选择；PublishedQueryArtifact.remote_result 明确标记该交付模式。这是发布事实确认，未证明 Worker 当前存活、租约未到期或 payload 可读；消费者必须续租并在下载时验摘要，失败不得消费中途重算。正常 QueryService/PG 游标已采用该模式；活跃消费约每 10 分钟续租远端保留，失败约 1 分钟重试，下载前再次确认。release/消费过期锁外尽力批量释放，未确认的远端条目保留 Worker 额度并由 TTL 回收。

正常 PG 取批使用 fetch_batch 2 的 Pending 轮询，分区下载/解码在独立 4 线程、64 排队作业工作池，每查询仅一份在途序号；不会占用通用 RPC 线程等待整个大分区。Pending 轮询续消费租约，停止轮询仍会过期清理，Close 可中断取得回调。队列满继续 Pending，不预留文件额度；旧 fetch_batch 1 同步接口保留。服务关闭先中断游标、再排空工作池，迟到结果不交付。无性能与取消时延测量。

Worker output_metadata 的摘要读取现在在成功且未关闭的条目上取得元数据读持有计数，锁外逐文件分块计算；query close 会撤销新读并使既有读在取消检查处退出，reap 仍先撤销下载地址，但在摘要或传输未排空前不删除任务目录。最后一个元数据读者退出后对已关闭查询再 reap，取消执行的目录删除也遵守计数。此计数不增加计算槽占用，不改变摘要 wire 或选中输出权威，文件系统调用本身不保证可中断。

结果 hold 的原输出摘要阶段现与 output_metadata 共用同一元数据读持有：在锁内核对成功 manifest 并登记，锁外计算，直到锁内重验及建立独立链接完成后释放。close_query 在这段时间保留原任务目录，Worker 停机时不新接 hold，也不接受停机后的校验完成。已存在独立保留的幂等续租无需重新持有已清理的原任务；保留容量和 Task/Attempt 权威不变。


## 显式延长正确性验证期限

`coordinator-serve`接受`--task-timeout-ms`及`--admission-timeout-ms`，均为1..3600000毫秒，分别传入既有NetworkOptions任务/容量等待期限；省略时保留60000毫秒默认值。不修改RPC期限、max_attempts、调度顺序或消费租约，期限仍写入原执行上下文以供恢复。该入口用于用户授权的长查询正确性验证，不能将延长时限结果计作默认时限通过。

原始TPC-DS runner可显式传`--timeout 1800 --coordinator-timeout-ms 1800000`，同时对齐语句期限与两个Coordinator期限，并在报告中分别记录。省略新参数时不改变历史默认环境；SQL、来源类型、oracle和精确比较器不变。范围与历史实测结果见[开发状态](../../development/README.md)。
