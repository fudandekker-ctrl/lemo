# 常驻 Coordinator 集群与基础调度

默认 Coordinator 已接受自有计划和固定来源，生产接入见[常驻 PG frontend](resident-frontend.md)及[计划/结果协议](frontend-master-protocol.md)。本页以下 SQL CLI 示例属于显式 `--sql-compat on` 兼容接口，历史基线 `df3124d` 及 K01 只证明对应交付；共享成员、调度及诊断仍适用当前计划入口。

## 启动与查询

依赖准备和构建见仓库 README。默认可注册多个 Parquet/Catalog 来源；本节兼容示例注册本地 Parquet，同名 `--table` 可重复指定多个文件。文件在 Coordinator 主机上，运行时沿用现有源文件固定和传输链路。此兼容 SQL 回调只接受本地来源；使用常驻 DSN 编译或显式私有 debug fixture。Catalog 计划入口见上述新协议。

三个终端分别运行，根目录彼此独立：

```sh
CSPARK_PRIVATE_PG_DEBUG=1 ./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator --sql-compat on --table orders=/absolute/a.parquet --table orders=/absolute/b.parquet
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

绑定端口可为 `0`，从输出读取实际地址。跨机器寻址使用真实地址和 `--advertise-host HOST`，Coordinator 的查询文件服务也使用该通告主机；回环地址不能跨机器访问。此轮只验证本机真实进程与回环 TCP，不宣称物理多机可用性或性能。

```sh
./build/cspark cluster-members 127.0.0.1:19090
./build/cspark cluster-sql 127.0.0.1:19090 runs/query-001 --sql 'SELECT user_id,COUNT(*) AS n,SUM(amount) AS total FROM orders GROUP BY user_id' --partitions 3
```

`cluster-sql` 要求新建输出目录，自动生成 request ID，提交后等待完成，下载并核验 SHA-256，打印结果路径。中断客户端不等于取消远端查询；保留输出中的 request ID 后可继续查看或取消。

异步接口允许显式指定 request ID：

```sh
./build/cspark cluster-submit 127.0.0.1:19090 example-001 --sql 'SELECT COUNT(*) AS n FROM orders'
./build/cspark cluster-status 127.0.0.1:19090 example-001
./build/cspark cluster-result 127.0.0.1:19090 example-001 runs/result-001.parquet
./build/cspark cluster-cancel 127.0.0.1:19090 example-001
```

同一进程内相同 ID、SQL 文本和分区数重复提交幂等；ID 搭配不同参数拒绝。结果目标文件必须不存在。状态为 queued/running/succeeded/failed/cancelled，失败细节在 status 中。取消排队查询立即转 cancelled；运行查询接受取消后等待任务退出和清理，终态不再发布结果。终态取消返回 terminal。

## 优化开关使用手册

### 配置入口和生效范围

Master编译开关统一使用 `--optimizer-rule NAME=on|off`，可重复指定，支持 `coordinator-serve`、`sql`、`explain`。只接受小写 `on` / `off`；未知规则名和非法值直接报错。同一规则重复配置时，最后一个值生效。

- 常驻PG/psql业务：在 `coordinator-serve` 启动时配置，作用于该Coordinator后续新编译的查询。修改时正常重启服务，不清理原查询目录；先妥善处理在途查询。
- `sql` / `explain`：为本次编译传参，正常SQL编译仍要求已有 `CSPARK_FRONTEND_DSN`；显式 `--bound-plan` 可使用已有语义输入。`sql` 的输出目录必须新建。
- 不是SQL `SET` 参数，也不是Worker参数；`cluster-sql` / `cluster-submit` 不接收这些编译开关，应配置服务端。
- 保存的执行计划已经固定选择；改变开关不会修改旧图，恢复仍按原图执行。关闭优化不关闭类型、NULL、分区兼容、行袋及发布校验，显式共享输出边界继续保留。

### 本轮三项默认关闭的规则

|规则名|默认|作用与边界|
|---|---|---|
|`auto-mapjoin`|off|执行前根据来源统计自动选广播。仅Auto等值InnerJoin可选任一侧，LeftSemiJoin只选右侧；保留Probe分区。未知或超限仍选Hash。|
|`projection-normalization`|off|批处理单消费者安全纯投影链，帮助后续识别完整生产等价；保留类型、NULL、求值及独立输出边界。|
|`composite-hash-satisfaction`|off|追踪多列隐藏Hash的有序列来源，已有相同桶布局可满足后续要求时沿用分区，避免重复Shuffle。|

`--projection-normalization on|off` 是第二项的兼容别名，与 `--optimizer-rule projection-normalization=on|off` 修改同一字段，仍按参数顺序最后一个值生效。

MapJoin只沿安全Project/Filter传递完整固定来源统计，不猜过滤比例，不推测Join/Aggregate等中间结果规模。候选限制：来源stored bytes≤8MiB、rows≤100000、stored bytes×规划分区数≤64MiB。stored bytes是压缩文件量，不是解压后Hash表内存，限制是规划启发式；本轮没有新增阈值CLI。显式 `sql` / `explain --join-strategy shuffle` 不会被自动MapJoin覆盖；`--join-strategy broadcast-right` 仍是原有显式策略，不是自动选择。

先只试MapJoin，其他两项保持默认关闭；以下命令替换README中的Coordinator启动命令，Worker和常驻PG部署方式不变：

```sh
./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator-mapjoin \
  --table orders=runs/input/a.parquet --frontend-role "$USER" \
  --optimizer-rule auto-mapjoin=on
```

需要对照三个开关的组合时，保留其余服务参数，追加：

```sh
--optimizer-rule auto-mapjoin=on \
--optimizer-rule projection-normalization=on \
--optimizer-rule composite-hash-satisfaction=on
```

上述片段是追加参数，不是单独命令。回退本轮三项新规则时分别改为 `off`，或省略这三项以使用默认值；已有Exchange复用仍保持默认开启。

单次查看计划的完整示例（来源文件需存在，SQL编译服务须已部署）：

```sh
./build/cspark explain \
  --table orders=runs/input/a.parquet \
  --sql 'SELECT l.user_id AS left_id, r.user_id AS right_id FROM orders l JOIN orders r ON l.user_id = r.user_id' \
  --optimizer-rule auto-mapjoin=on \
  --projection-normalization off \
  --optimizer-rule composite-hash-satisfaction=off
```

此示例使用同表自连接展示MapJoin配置；是否触发取决于来源统计及阈值，可通过计划说明检查。

### 已有默认开启的16项规则

|规则名|作用|
|---|---|
|`remove-identity-project`|删除恒等投影|
|`collapse-project`|原有投影合并|
|`push-filter`|安全过滤下推|
|`prune-project`|投影裁列|
|`reassociate-join`|受限Join重排|
|`project-join-keys`|Join键投影优化|
|`top-k`|有界TopK选择|
|`range-sort`|末端Range排序选择|
|`hash-satisfaction`|已有单键Hash满足要求|
|`single-satisfaction`|已有Single满足要求|
|`semi-hash-propagation`|SemiJoin同键属性传递|
|`aggregate-hash-propagation`|聚合分组键属性传递|
|`exchange-reuse`|完整生产计算等价的已有Exchange复用|
|`aggregate-exchange-reuse`|将上述复用扩展到AVG/SUM、已准入可失败表达式、Scalar/Empty/Gather|
|`bucket-reuse`|Hash桶数整除兼容复用|
|`source-packing-reuse`|直接来源扫描打包不同仍可复用|

例如只关闭桶数兼容扩展，追加 `--optimizer-rule bucket-reuse=off`；只关闭AVG/SUM等扩展，追加 `--optimizer-rule aggregate-exchange-reuse=off`。后者保留原有受限聚合复用，不意味着全部聚合禁止共享。

规则配置字段独立，机会存在自然依赖：关闭 `exchange-reuse` 后，聚合、桶数和扫描打包扩展都不再发挥复用作用；关闭属性传播会减少Hash满足机会。复合Hash沿用不要求普通 `hash-satisfaction` 开启。不同规则可能产生相同最终图，因此不能要求每次开关都改变Stage数。

### AQE、检查与性能对照

`coordinator-serve --aqe on|off` 是独立的运行时总开关，默认on；AQE子策略目前尚未逐条拆分。它与执行前MapJoin、投影规范化和复合Hash沿用不是同一个开关。隔离初始规划效果时在服务启动参数中使用 `--aqe off`，正常默认值保持on。

`explain` 的计划说明包含 `optimizer_rules=...`；投影另有 `projection_normalization` / `normalization_rewrites`，MapJoin触发时说明包含 `auto MapJoin build=0|1`、来源规模及阈值（0是左侧，1是右侧）。先确认配置与触发原因，再核对结果、实际保存执行图中的Stage和Exchange。Exchange/Stage编号可以不连续，不能按最大编号计数；一条规则没触发时先检查统计是否缺失、规模是否超限或算子是否不在支持范围。

同一数据、制品和并行度下逐项开关对照，保持AQE配置一致，分别记录结果、实际Stage/Exchange和请求耗时；不要把Stage减少直接视为提速。当前SF0.01原Q14/Q64：默认46/49个Stage，仅MapJoin为36/27，三项组合为29/27；同制品三轮测量的Q14组合耗时中位数高于默认，因此三项继续默认off。这只是本机小数据证据。完整制品、结果及性能样本见[验收记录](work-items/q14-q64-exchange-closeout.md#initial-mapjoin)。

## FIFO 与执行诊断

真实集群在 Registry 同一把容量锁下检查前序就绪任务、成员资格并预留，防止槽位在探测与预留之间释放时后序查询插队。master 按查询接纳顺序裁决已就绪任务，查询内按就绪登记顺序；仅排队或编译中的前序查询不占槽，不抢占在途任务。前序任务在可用节点上无法执行时，后续查询可以使用剩余容量。普通重试保留查询优先级，输入丢失的依赖修复经原查询协调器重新提交任务子集，不改变固定计划。输入失效时该任务集先退役并停止新派发，后台核对旧在途执行；DAG 可以组织必要上游修复，其他查询及无关分支继续使用可用容量。未知终止仍保留预留。

```sh
./build/cspark cluster-diagnostics 127.0.0.1:19090
./build/cspark cluster-release 127.0.0.1:19090 example-001
```

`diagnostics` 返回 FIFO 接纳序号、就绪数量、累计派发数和等待原因（`no_ready_tasks` / `waiting_capacity` / `fifo_predecessor`），随后列出 Worker 容量、活动/预留 Attempt、待确认关闭的查询及查询终态。各部分分别加锁取快照，不承诺跨模块原子快照。服务的 `scheduling.log` 记录有序的全局槽位授予事件及 ready-to-reserve 的 `wait_ns`（包含容量等待，不是单次裁决耗时）；它表示预留成功，不保证 Worker 已接收。日志失败在诊断中标注 `diagnostic_failed=1`，不会撤销已经成功的资源预留。

查询目录 `stages.log` 记录依赖等待、就绪、提交、完成、失效、失败及取消；`stage-rounds/` 标记消费过的轮次。恢复时仍须重验原有 Attempt 检查点与输出；Stage 日志不能作为结果证据。`events.log` 保留原有列并追加 `round=N` 关联执行轮次；恢复的旧 Attempt 没有新轮次证据时为 0。成功与失败 Attempt 不合计为有效数据统计。

旧 SQL 兼容接口结果完成后仍由客户端持有消费权，不自动删除；新类型化计划接口另有消费租约和结果游标引用。`release` 只接受终态且已清理完成的查询：撤销结果下载入口、释放内存索引并删除该查询目录中的生成文件，不删除注册表来源文件或其他查询数据。该操作会放弃此查询的手动恢复资料，需在结果消费完成后调用。相同 ID 的重复 release 幂等；同一服务启动内保留小型 released 标记，原 ID 不可重新提交。服务重启仍按独立 session 命名空间处理。

## 成员与资源

Worker 根目录 `worker.id` 是 32 位十六进制稳定身份；每次进程启动的新 incarnation 标识本次执行进程。注册记录另含 registration，租约过期重入及重启均更换，正常注册重发不更换。活跃身份不能被另一地址覆盖；换地址重启需等待旧租约过期。根目录独占锁防止同目录两个 Worker 同时运行，不能把 worker.id 复制给另一个节点。

Worker 主动每 500ms 心跳；Coordinator 对 Worker 反向读取 inventory，默认 5000ms 未完成有效心跳即标记 lost。inventory 核对稳定 ID、incarnation、DuckDB v1.4.3、Task v4/Remote v7、Hash 语义及当前生效资源版本/预算。Worker 使用 `CSPARK_WORKER_THREADS` / `CSPARK_WORKER_MEMORY_BYTES` 设置；默认两个槽位共享一个常驻实例；fixed 配额及在线调整详见[单机 Worker](worker.md)；资源预留是槽位准入，不是操作系统内存硬限制。

members 每行字段为 ID、incarnation、registration、endpoint、state、slots、threads、memory_bytes、reserved、occupied。occupied 是实际活动和预留 Attempt key 的并集；实际活动包含正在取消但尚未退出的执行器，因此瞬时值可以高于槽位，期间停止新预留。每个任务原子预留后才能提交，多个查询共享同一成员表。

```sh
./build/cspark cluster-drain 127.0.0.1:19090 WORKER_ID
./build/cspark cluster-resume 127.0.0.1:19090 WORKER_ID
```

draining 节点不接新任务，已接任务可以完成；resume 恢复接任务。排空意图跨节点失联和重入保留，Coordinator 重启后不保留。失联及网络超时不证明旧进程停止：未确认结束的预留保守保留到查询关闭确认或该注册代失效，不会立刻给另一查询复用。新一代 inventory 中的旧活动任务继续占槽。心跳会重试未完成的 query close 以回收资源。

Worker 重连前清空本地 admission token，注册成功后安装新 token。迟到 submit 若 token 过期被拒绝；尚待注册则返回 busy。已运行任务不因换 token 自动消失；Coordinator 只能在同一注册代租约有效时选中结果。任务依然保存 Attempt reservation、请求、选择日志、查询终态和物化统计，沿用原重试/lineage 修复路径。

## 服务边界与关闭

当前常驻 master 使用一个全局 TaskScheduler 控制线程；最多 64 个活跃查询调用上下文、64 个排队项及 1024 个保留查询。调用上下文承担规划、DAG 事件消费和最终交付，活跃名额满时新接请求继续排队，排队或登记满时显式拒绝；不再固定为两个同步查询执行线程。通信池为 8 线程、结果池为 4 线程，各最多 256 个待执行工作；饱和时调度等待，不增加 Worker 槽位。采用上述就绪任务 FIFO；没有公平调度、多租户配额或动态资源分配保证。保留查询可显式 release，避免终态索引永久占满。无 Worker 时已接查询可以等待加入，最长受现有 admission timeout 约束。参数错误和不支持的 SQL 在编译阶段转 failed，不回退其他绑定器。

Coordinator 根目录由进程锁独占，每次启动创建新的 `session-*` 命名空间。成员表、request ID、状态索引只在内存；重启后 Worker 会自动重新注册，但旧查询不会自动接管，旧 request ID 不具备跨进程幂等保证。持久查询目录和原恢复工具保留，人工恢复需在原入口的约束下使用；不可把此能力当作 Coordinator HA。SIGINT/SIGTERM 会取消在执行查询、加入查询线程后退出；编译中的私有 PG 调用须先返回。

SQL 仍为一个注册来源，INTEGER/BIGINT/TEXT/BOOLEAN/DATE、已有过滤/投影、单键分组、多聚合和受限 HAVING。Join、DECIMAL 来源/算术、INSERT SELECT 明确拒绝。分布式成本优化、AQE、独立 Shuffle Service、持久成员管理和 HA 后续分别实施。测试页面仍走原静态入口，本轮未迁移。

## 线协议

复用现有 bounded TCP RPC 的 service command 6，正文以 `CSPARK_CLUSTER 1` 开头。文本字段用 `std::quoted`，拒绝 NUL/额外字段，最大 1MiB。身份 1..80 字符，允许字母、数字、`-`、`_`。

| 操作 | 正文剩余字段 | 响应 |
|---|---|---|
| register | `"worker_id" "incarnation" "endpoint"` | `"registration"` |
| heartbeat | `"worker_id" "incarnation" "registration"` | `accepted` |
| diagnostics | 无 | FIFO、资源与查询状态文本快照 |
| release | `"request_id"` | `released`，仅终态且清理完成 |
| members | 无 | `CSPARK_MEMBERS 1 N`，随后 N 行上述成员字段 |
| drain / resume | `"worker_id"` | `accepted` |
| submit | `"request_id" partitions "sql"` | `accepted` |
| status | `"request_id"` | `CSPARK_QUERY 1 state "detail" "opaque_key" bytes "sha256"` |
| cancel | `"request_id"` | `accepted` 或 `terminal` |

status 成功时返回服务登记的结果对象 key，文件通过现有 command 4 获取，不接受客户端路径。未成功的 key/hash 为空、bytes 为零。错误使用现有 RPC error，不伪装成成功正文。

Worker inventory command 16 仍要求最前的 incarnation 信封；旧 v1 响应为 `CSPARK_WORKER_INVENTORY 1 "worker_id" "duckdb_version" task_protocol remote_protocol "hash_semantics" slots threads memory_bytes active_count "attempt_key"...`，活动 key 唯一且数量最多 4096。Remote v5 沿用 v4 全部输入来源和 publication 字段，末尾新增 `registration "token"`，托管 Worker submit 验证该 token。旧独立 Worker/静态入口仍支持 Remote v1–v4，不隐式依赖成员服务。

当前 inventory v3 在 v2 的资源 revision/ready/config 后追加 result_lease_protocol，当前 Worker 通告 1；客户端仍读 v1/v2，缺失能力明确为 0，不从 Task/Remote 版本推断。结果保留能力在同一进程代内固定，Registry 在同代资源更新时拒绝改变。远端游标查询在每个选中 Worker 的第一次任务准备中读取该能力（每查询最多缓存 256 个 endpoint/incarnation），要求精确版本 1；不支持时在该节点实际 Submit 前以 0A000 使查询失败，不会等到结果发布才发现。旧整文件查询不要求该能力，原注册兼容检查保持；混合能力集群尚未增加自动过滤/路由池，不会自动降级重提查询。托管检查在已有有界 I/O 池中执行，静态入口用相同准备顺序；记录 Attempt/预留并通过原关闭确认清理，不新增能力权威。代码未编译、未运行验证。

资源扩展使用 inventory v2，在 v1 的活动 Attempt 列表后追加 `resource_revision resource_ready "resource_config"`，头版本改为 2；配置格式见[Worker 管理](worker.md#资源策略与在线管理)。资源更新 RPC 为 command 19（18 保留给通用进程信息），支持 `get` 与 `set expected_revision "request_id" "resource_config"`，仍使用 incarnation 信封。master 仅接受单调资源版本；无新版本的预算跳变拒绝，合法更新不更换 registration 或清空未知预留。更新中成员状态 updating，不接纳新预留；在线缩容允许实际活动/预留暂时高于新容量，停止超额派发。
## Worker 输入下载准入

显式 Remote v7 广播输入另走 Worker 临时副本复用，默认容量 256 MiB，启动时 `CSPARK_BROADCAST_CACHE_BYTES` 可调整，0 关闭。按查询、源地址、选中块 key、字节和摘要隔离；相同块的并发请求等待同一下载，发布前验证摘要。消费任务持有副本租约，成功共享的输入不再计入其私有输入暂存预留。容量不足、单块过大或条目达到 4096 时回退到原校验下载路径，不等待缓存容量。

本地源范围任务也复用这一临时副本容量：仅 Task 范围非空且来源为 CoordinatorSource 时启用，按查询、depot 地址/key/整文件字节隔离，与 Exchange 摘要键分域。多个范围仍独立读取，不合并或去重结果；URI 直读和普通完整文件任务保持原路径。容量同为上述 256 MiB/4096，0 同时关闭两类复用，超大文件回退；所有任务退出并关闭查询后回收。普通源仍依赖固定文件查询期间不可变，不新增来源 SHA 证明或跨查询缓存。source_bytes 继续计每次逻辑消费的完整来源字节，实际节省应使用 transport files_sent/bytes_sent，不能把缓存命中当成网络传输。

查询关闭后等待全部任务退出，再在原 reap 流程删除广播副本；有租约或删除失败时保留条目和容量，不提前确认完整清理。只复用查询内 Parquet payload，不共享 DuckDB hash table，不跨查询/Worker 重启持久复用；缓存预算独立于下述私有下载预算和 DuckDB spill。当前代码未编译、未运行验证。

文件输入在计算前并发预取：每任务最多 4 个读取线程，共享每 Worker 最多 4 个读取/校验许可，以及每个实际来源端点最多 2 个许可；两种额度原子申请，端点等待不占全局许可。主位置失败先归还原额度，再按镜像实际端点申请；成功许可覆盖摘要校验，广播/倾斜缓存首次下载共用。暂存预留覆盖整个任务的完整文件输入集合，默认 8 GiB，可在启动 Worker 时用正整数 `CSPARK_SHUFFLE_STAGING_BYTES` 调整；任务自身超过预算明确失败，容量暂时不足则等待，并响应取消及停机。不会部分预留输入集合后继续占用更多空间。

预留覆盖 `.download` 与完整输入，任务退出后删除私有 inputs 目录，再释放容量；删除失败保留预留到查询清理移除目录为止。下载每 64 KiB 检查取消，单次连接/收取仍受现有 3000 ms RPC 超时约束。此预算不含 DuckDB spill、URI 读取缓存、生产输出或恢复文件；文件系统剩余空间检查也不能保证其他进程不会耗尽磁盘。当前新增代码未编译、未运行验证。

## 分区结果暂存预算（代码已接入，未验证）

Coordinator 的 `--result-staging-bytes BYTES` 控制当前服务按需结果分区共享暂存预算，默认 8589934592，0 拒绝非空分区消费。PG 游标正常提交仅发布远端清单，首次消费某分区才申请完整大小并下载，EOF/Close 关闭流并确认删除副本后归还额度；删除失败保留到查询清理。容量不足在 fetch 时明确失败，不等待其他消费者，也不倒退执行成功事实。每查询同时只有一个下载分区；旧整文件下载、spill、源镜像、元数据和历史会话不计入此预算。diagnostics 返回 CSPARK_RESULT_STAGING 1 CAPACITY RESERVED，不能作为实测物理磁盘指标。详见[结果交付契约](frontend-master-protocol.md)。

## 扫描规划配置（代码已接入，未验证）

`coordinator-serve` 可指定 `--scan-max-bytes BYTES`（默认 134217728）、`--scan-open-cost-bytes BYTES`（默认 4194304）、`--scan-min-partitions N`（默认 0，最多 10000）。配置应用于正常 PG 的固定来源 lowering 及 SQL 兼容编译回调，服务启动后捕获固定值。`sql`/`explain` 命令也可使用这三个选项。

扫描期望并行度与 Shuffle 的 --partitions 分开；目标大小与文件分组/已有行组范围共用，但不是实际任务数或磁盘/网络字节硬上限。未知元数据回退、不可拆文件、默认行组元数据收集门槛与恢复规则见 [执行计划](execution-plan.md)。未从实时 Worker 数动态重规划，不宣称性能收益已验证。

通用 artifact 清理现在区分撤销和排空：erase_artifacts 撤销前缀下的新下载，有在途发送时返回 false 并保留注册，调用者不得删除文件或归还额度。发送者在打开文件前取得持有计数，流关闭后释放；最后一个已撤销发送者退出，在传输锁外通知所有者重试。Worker close_query 因此可能在计算已结束时仍返回 draining，并在发送退出后再 reap；取消执行后的私有目录清理也遵守传输排空。Master 结果 release 若仍在下载则明确要求重试，查询目录及预留继续保留；过期查询由现有 sweep 重试。此机制只覆盖正在进行的发送，不提供查询执行后的远端结果消费租约或重启持久保留。当前代码未编译、未运行验证。

Worker RPC command 21 提供 incarnation 范围的结果保留：`hold <lease_ms> <output_index> "<sha256>" "<完整 ResultManifest>"` 返回确定性 artifact key，`renew <lease_ms> "<key>"` 续租，`release "<key>"` 返回 released/draining。TTL 为 100..3600000 ms；默认每 Worker 独立保留上限 8 GiB/4096 条，计入完整 payload bytes，硬链接不额外复制内容。首次 hold 检验成功任务的完整 manifest 和文件 SHA，在锁外摘要后重新核对条目，建立 session/results 独立硬链接；重复 hold 绑定原 manifest 摘要与 payload，不更换身份。close_query 的 closed 只确认普通任务清理，不代表这些独立结果保留被释放。

结果保留不占计算槽，续租不接受已经过期/撤销的条目；后台约 100 ms 检查周期触发到期撤销与排空，删除失败保留额度继续重试，最后一个发送者退出也触发清理。此周期不保证实时回收/取消上限。保留仅在当前 Worker 进程代内有效，不提供跨重启结果恢复，旧 session 文件不被新进程自动重新发布，也未新增旧 session GC。正常 QueryService/PG 已接入该保留及逐分区获取；消费续租与远端保留续租分开，见结果交付契约。新增代码未编译、未运行验证。

Master 执行 API 新增 execute_remote_partitioned：身份投影查询保留选中的 Worker 结果后发布 result-remote.txt，不下载最终 payload，也不创建 result-data。execution.context 使用 remote_partitioned_query，清单 CSPARK_REMOTE_RESULT 1 最多 10000 条/4 MiB，绑定 query、stage/task/attempt、输出下标、owner/incarnation/key/bytes/SHA。发布和取消沿用原 Publishing fence/receipt；发布不确定时保留远端引用与暂存清单，发布前失败按 Worker 的 release_query 批量尝试回收，通信不确定由 TTL 兜底。

发布前的 hold/renew 按协议状态区分：连接失效或状态 2（输出/租约不可用、原文件失效）交给原 DAGScheduler.output_lost，放弃本轮保留并按单调 Attempt/既有重试预算重算，再准备完整清单；状态 1 的畸形请求、manifest/保留身份冲突和容量不足保持终态失败，不据错误文字猜重试。准备与发布分开，Publishing 以后不会进入此循环。并发同身份 hold 在摘要后再次检查已有保留，可幂等续租，不能覆盖其他身份。确认与发布之间仍可能发生 Worker 失效，消费阶段按原失败规则处理。

恢复只在清单与回执摘要一致、有效计划结果任务完整且各引用匹配非失效选择回执后确认远端选择；PublishedQueryArtifact.remote_result 明确标记该交付模式。这是发布事实确认，未证明 Worker 当前存活、租约未到期或 payload 可读；消费者必须续租并在下载时验摘要，失败不得消费中途重算。正常 QueryService/PG 游标已采用该模式；活跃消费约每 10 分钟续租远端保留，失败约 1 分钟重试，下载前再次确认。release/消费过期锁外尽力批量释放，未确认的远端条目保留 Worker 额度并由 TTL 回收。代码未编译、未运行。

正常 PG 取批使用 fetch_batch 2 的 Pending 轮询，分区下载/解码在独立 4 线程、64 排队作业工作池，每查询仅一份在途序号；不会占用通用 RPC 线程等待整个大分区。Pending 轮询续消费租约，停止轮询仍会过期清理，Close 可中断取得回调。队列满继续 Pending，不预留文件额度；旧 fetch_batch 1 同步接口保留。服务关闭先中断游标、再排空工作池，迟到结果不交付。当前未编译、未运行验证，无性能与取消时延测量。

Worker output_metadata 的摘要读取现在在成功且未关闭的条目上取得元数据读持有计数，锁外逐文件分块计算；query close 会撤销新读并使既有读在取消检查处退出，reap 仍先撤销下载地址，但在摘要或传输未排空前不删除任务目录。最后一个元数据读者退出后对已关闭查询再 reap，取消执行的目录删除也遵守计数。此计数不增加计算槽占用，不改变摘要 wire 或选中输出权威，文件系统调用本身不保证可中断。代码未编译、未运行验证。

结果 hold 的原输出摘要阶段现与 output_metadata 共用同一元数据读持有：在锁内核对成功 manifest 并登记，锁外计算，直到锁内重验及建立独立链接完成后释放。close_query 在这段时间保留原任务目录，Worker 停机时不新接 hold，也不接受停机后的校验完成。已存在独立保留的幂等续租无需重新持有已清理的原任务；保留容量和 Task/Attempt 权威不变。当前代码未编译、未运行验证。


## 显式延长正确性验证期限

`coordinator-serve`接受`--task-timeout-ms`及`--admission-timeout-ms`，均为1..3600000毫秒，分别传入既有NetworkOptions任务/容量等待期限；省略时保留60000毫秒默认值。不修改RPC期限、max_attempts、调度顺序或消费租约，期限仍写入原执行上下文以供恢复。该入口用于用户授权的长查询正确性验证，不能将延长时限结果计作默认时限通过。

原始TPC-DS runner可显式传`--timeout 1800 --coordinator-timeout-ms 1800000`，同时对齐语句期限与两个Coordinator期限，并在报告中分别记录。省略新参数时不改变历史默认环境；SQL、来源类型、oracle和精确比较器不变。最新范围与实测结果见[开发状态](development/README.md)。
