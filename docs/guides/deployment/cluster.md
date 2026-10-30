# 常驻集群部署与管理

默认 master 接收自有计划和固定来源，正常业务 SQL 通过[常驻 frontend](frontend.md)。依赖、构建和首次部署见[项目 README](../../../README.md)，Worker 资源配置见[指南](worker.md)。

需要重复部署独立 Linux/Docker 集群时，使用[统一部署脚本](script.md)；版本打包、动态库检查、分发与验收在那里维护。

## 部署前准备

首次部署先完成[依赖与构建](../../../README.md#构建与演示)，使用同一套匹配的 master、Worker、PG 和扩展制品。正常入口需要仓库固定且带 Portal 补丁的 PG；系统已有 PostgreSQL 不能直接视为兼容替代。

启动前确定以下内容：

- 每个进程独立的工作目录、监听端口和可达地址；示例路径相对仓库根目录，首次演示使用未占用的新目录，不覆盖已有部署。
- 实际存在的输入 Parquet、master 注册来源名和 PG Foreign Table 映射；第一次建议使用[README 演示数据](../../../README.md#常驻集群示例)。
- PG 用户、认证文件及 master 的 frontend 角色白名单，按[frontend 指南](frontend.md#一次部署常驻运行)配置。
- Worker 的槽位、线程、内存与 spill，以及输入/输出暂存磁盘空间；资源配置见[Worker 指南](worker.md)。

首次闭环使用单机回环地址，成功后再按实际网络规划部署地址。master、Worker 和 PG 各自保持常驻；以下命令分别在独立终端执行。

## 启动与查询

各进程使用独立根目录；输入文件须存在，且来源与 frontend 映射匹配：

```sh
./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator --table orders=/absolute/a.parquet --frontend-role "$USER"
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

内部 gRPC channel 缓存默认保留 128 项。需要调整时，在各进程启动环境设置 `CSPARK_RPC_CHANNEL_CACHE_CAPACITY`（1..131072）；配置及淘汰语义见[通信契约](../../reference/protocols/transport.md#客户端生命周期与超时)。

按 frontend 指南 init/start/bind 后使用 psql。AQE 默认开启；master 启动参数 `--aqe on|off` 只影响新查询策略，活跃查询按其已接纳配置和内存修订执行。

```sh
./build/cspark cluster-members 127.0.0.1:19090
./build/cspark cluster-status 127.0.0.1:19090 REQUEST_ID
./build/cspark cluster-cancel 127.0.0.1:19090 REQUEST_ID
```

跨机器使用互相可达的真实地址和 `--advertise-host HOST`，并保证查询文件服务可达；回环地址不能跨机器使用。地址接口存在不代表物理多机已验证。

旧 `cluster-sql` / `cluster-submit --sql` 需要显式 `--sql-compat on`，仅作为兼容入口，不用于正常 PG 部署。旧命令、私有 fixture 与历史 SQL 限制见[历史记录](../../history/cluster-snapshot-2026-10-27.md)。

## 部署验收与停止顺序

1. 用 `cluster-members` 确认预期 Worker 在线，检查 slots、threads、memory_bytes 与计划配置一致。
2. 用 `python3 scripts/pg_frontend.py status runs/frontend` 确认 PG 实例运行，再通过 psql 执行绑定表的聚合查询；与已知演示输入或独立预期结果核对，不能仅以没有报错作为正确性验收。
3. 保存制品版本、启动参数、目录、来源映射及查询结果。此闭环只确认本次部署和来源，其他存储、表写、故障恢复另按对应指南验收。

计划停服时先停止接入新业务请求，等待在途查询执行并消费完结果；需要中止的查询按[取消与恢复指南](../recovery.md)处理。随后执行 `python3 scripts/pg_frontend.py stop runs/frontend`，再向 master、Worker 发送 SIGINT/SIGTERM 并等待退出。PG stop 使用 fast shutdown；master/Worker 收到信号会处理在途执行后退出。不要通过删除工作目录代替停服。

master 重启使用新 session，不自动接管旧查询；保留旧目录并按恢复指南核对。升级 PG 或扩展按[部署隔离](frontend.md#升级与部署隔离)使用匹配的新安装和部署目录。

## 启动后的检查与常见故障

完成 frontend 绑定后，先用 psql 执行部署指南中的聚合查询，再用 cluster-members 核对 Worker 的启动身份、成员状态和生效槽位。成功返回行才说明本次查询链路可用，不代表其他来源或故障恢复已经验证。

| 现象 | 首先检查 | 处理边界 |
|---|---|---|
| 无法连接 PG | frontend status、socket/port、认证及密码文件 | 按[frontend 部署](frontend.md#一次部署常驻运行)修正连接，不改用私有 PG 掩盖故障 |
| Worker 不在线或被拒绝 | members、Worker 启动日志、相互可达地址、Task/Remote/依赖版本 | 修正部署或升级匹配制品，不通过降低版本检查让未知节点进入 |
| 查询等待容量 | cluster-status 与 cluster-diagnostics 的等待原因、成员 slots/reserved/occupied | 区分排队、drain 与未知在途任务，不强行释放尚未确认终止的预留 |
| 来源/Schema 不匹配 | master 来源注册、Foreign Table 映射及缓存 PREPARE | 按固定 Schema 同步映射并重新准备，不静默改读 latest 或改写来源类型 |
| 查询成功但取结果失败 | 消费租约、Worker 原进程代、结果暂存预算和摘要 | 执行成功与消费失败分别报告；游标已返回行后不自动重跑，见[结果契约](../../reference/protocols/frontend-master.md#分区结果与结果游标) |
| 写入连接中断或提交未知 | 原操作 ID、不可变日志及提交回执 | 按[恢复指南](../recovery.md)核对，不换身份重写或删除文件 |

## 显式 SQL 兼容入口

此入口只用于需要旧 SQL 服务接口的调试/兼容调用，正常用户仍使用 PG。前提是 master 注册本地来源并显式传 `--sql-compat on`；编译使用已有 resident DSN，无私有 PG 回退。输出目录和文件目标必须新建：

```sh
./build/cspark cluster-submit 127.0.0.1:19090 example-001 --sql 'SELECT COUNT(*) AS n FROM orders'
./build/cspark cluster-status 127.0.0.1:19090 example-001
./build/cspark cluster-result 127.0.0.1:19090 example-001 runs/result-001.parquet
./build/cspark cluster-cancel 127.0.0.1:19090 example-001
```

cluster-result 仅在查询成功后取回结果，并核对大小/SHA-256；异步 submit 返回 accepted 不表示完成。相同 request ID/SQL/分区数重放幂等，不同内容拒绝；中断客户端不等于远端取消，需保存 ID 再查状态。消费完成再 release，release 会删除该查询的恢复资料。默认 master 没有打开 SQL 兼容入口时应拒绝，不回落到本地业务执行。

历史基线保留旧命令和初次验收；本节才是兼容入口的当前操作说明。

## 优化开关使用手册

### 配置入口和生效范围

Master编译开关统一使用 `--optimizer-rule NAME=on|off`，可重复指定，支持 `coordinator-serve`、`sql`、`explain`。只接受小写 `on` / `off`；未知规则名和非法值直接报错。同一规则重复配置时，最后一个值生效。

- 常驻PG/psql业务：在 `coordinator-serve` 启动时配置，作用于该Coordinator后续新编译的查询。修改时正常重启服务，不清理原查询目录；先妥善处理在途查询。
- `sql` / `explain`：为本次编译传参，正常SQL编译仍要求已有 `CSPARK_FRONTEND_DSN`；显式 `--bound-plan` 可使用已有语义输入。`sql` 的输出目录必须新建。
- 不是SQL `SET` 参数，也不是Worker参数；`cluster-sql` / `cluster-submit` 不接收这些编译开关，应配置服务端。
- 已编译的执行计划固定选择；改变开关不会修改活跃查询的原图，旧诊断计划不授权重启续跑。关闭优化不关闭类型、NULL、分区兼容、行袋及发布校验，显式共享输出边界继续保留。

### 编译规则清单

源码核对：`e82816c` 的 `relational_optimizer.cpp` 内置描述与 `relational_optimizer.hpp`、`plan/dataset.hpp` 默认配置。共 26 项，21 项默认开启、5 项默认关闭；AQE 子规则是独立配置，不计入本表。其他文档引用此表，不再复制数量和默认值。

| 规则名 | 默认 | 作用 |
|---|---|---|
| `remove-identity-project` | on | 删除恒等投影 |
| `collapse-project` | on | 安全投影合并 |
| `push-filter` | on | Filter 穿过安全 Project |
| `combine-filters` | on | 合并单消费者相邻安全 Filter |
| `push-join-predicates` | on | InnerJoin 单侧谓词下推与跨侧条件归入 Join |
| `prune-columns` | on | 传播列需求并裁剪输入/输出 |
| `reorder-inner-joins` | on | 有界 InnerJoin 启发式重排 |
| `prune-project` | on | 投影裁列 |
| `reassociate-join` | on | 受限 Join 重关联 |
| `project-join-keys` | on | Join 键投影 |
| `top-k` | on | 有界 Top-K 选择 |
| `range-sort` | on | 末端 Range 排序 |
| `hash-satisfaction` | on | 已有单键 Hash 满足要求 |
| `single-satisfaction` | on | 已有 Single 满足要求 |
| `semi-hash-propagation` | on | SemiJoin 同键属性传递 |
| `aggregate-hash-propagation` | on | 聚合分组键属性传递 |
| `exchange-reuse` | on | 完整生产等价的 Exchange 复用 |
| `aggregate-exchange-reuse` | on | 受控聚合及相关算子的 Exchange 复用扩展 |
| `bucket-reuse` | on | Hash 桶数整除兼容复用 |
| `source-packing-reuse` | on | 直接来源扫描打包不同仍可复用 |
| `auto-mapjoin` | on | 来源统计驱动的初始自动广播 |
| `projection-normalization` | off | 安全纯投影链规范化 |
| `composite-hash-satisfaction` | off | 复合 Hash 分布沿用 |
| `redundant-sort` | off | 相邻相同直接字段 Sort 清理 |
| `cost-based-join` | off | 有界 Hash/Broadcast 传输成本比较 |
| `cost-based-reorder` | off | 有预算的左深 Join 顺序搜索 |

### 原生入口的显式 Join 策略

`sql` / `explain` 的原生BoundPlan入口与 `coordinator-serve` 支持 `--join-strategy auto|shuffle|broadcast-right`。
`auto`保持保守Hash，`shuffle`显式选择可证明的Hash，`broadcast-right`保留原SQL右侧身份，
在普通等值INNER/LEFT/SEMI/ANTI中完整广播build并唯一消费probe分区。
不合法right-build、computed/non-equi或特殊闭合域保留explain fallback reason；无Join的显式Broadcast请求拒绝。
Task26只按实际新图能力要求，旧saved Single和旧Window/Distinct宽键不重新解释。
本批所选验收及范围见[工作项](../../work-items/native-join-strategies.md)；下文自动MapJoin/CBO属于旧规划链能力，
不能据显式策略贯通推断这些自动策略已迁入原生路径。raw CLI默认切换与原生AQE仍有独立门槛。

### MapJoin、投影规范化与复合 Hash 沿用

`--projection-normalization on|off` 是第二项的兼容别名，与 `--optimizer-rule projection-normalization=on|off` 修改同一字段，仍按参数顺序最后一个值生效。

MapJoin只沿安全Project/Filter传递完整固定来源统计，不猜过滤比例，不推测Join/Aggregate等中间结果规模。候选限制：来源stored bytes≤8MiB、rows≤100000、stored bytes×规划分区数≤64MiB。stored bytes是压缩文件量，不是解压后Hash表内存，限制是规划启发式；阈值不提供 CLI 配置。显式 `sql` / `explain --join-strategy shuffle` 不会被自动MapJoin覆盖；`--join-strategy broadcast-right` 仍是原有显式策略，不是自动选择。

MapJoin 默认开启，其他两项保持默认关闭；以下命令显式写出默认设置，Worker和常驻PG部署方式不变。需要关闭时改为 `--optimizer-rule auto-mapjoin=off`：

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

上述片段是追加参数，不是单独命令。关闭上述三项规则时分别改为 `off`；省略参数时采用上表默认值；已有Exchange复用仍保持默认开启。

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

### 规则依赖与回退

四项 RBO 规则复用编译开关、改写记录和预算；适用条件及保守边界见[关系规则设计](../../design/data-description.md#首个-rbo-规则切片)。它们不启用 CBO 或修改 AQE。只回退这四项时分别追加 `combine-filters=off`、`push-join-predicates=off`、`prune-columns=off`、`reorder-inner-joins=off`，每项前均加 `--optimizer-rule`；已有规则继续独立生效。

例如只关闭桶数兼容扩展，追加 `--optimizer-rule bucket-reuse=off`；只关闭AVG/SUM等扩展，追加 `--optimizer-rule aggregate-exchange-reuse=off`。后者保留原有受限聚合复用，不意味着全部聚合禁止共享。

规则配置字段独立，机会存在自然依赖：关闭 `exchange-reuse` 后，聚合、桶数和扫描打包扩展都不再发挥复用作用；关闭属性传播会减少Hash满足机会。复合Hash沿用不要求普通 `hash-satisfaction` 开启。不同规则可能产生相同最终图，因此不能要求每次开关都改变Stage数。

### AQE、检查与性能对照

`coordinator-serve --aqe on|off` 是独立的运行时总开关，默认on；AQE 子策略可通过 `--aqe-rule` 独立控制，名称、默认值及总开关关系见下文 `--aqe-rule` 参数说明。它与执行前MapJoin、投影规范化和复合Hash沿用不是同一个开关。隔离初始规划效果时在服务启动参数中使用 `--aqe off`，正常默认值保持on。

`explain` 的计划说明包含 `optimizer_rules=...`；投影另有 `projection_normalization` / `normalization_rewrites`，MapJoin触发时说明包含 `auto MapJoin build=0|1`、来源规模及阈值（0是左侧，1是右侧）。先确认配置与触发原因，再核对结果、实际保存执行图中的Stage和Exchange。Exchange/Stage编号可以不连续，不能按最大编号计数；一条规则没触发时先检查统计是否缺失、规模是否超限或算子是否不在支持范围。

SF10 三机本地副本的较新对照及 Worker 多文件绑定优化见[完整基线与聚焦优化记录](../../work-items/tpcds99-sf10-main-20261029.md)。它不改变上述全局默认值；对已验证的专用工作负载，可保留现有数据、资源及 AQE 设置，仅显式启用 `auto-mapjoin`，并保留无收益、退化及失败查询。

同一数据、制品和并行度下逐项开关对照，保持AQE配置一致，分别记录结果、实际Stage/Exchange和请求耗时；不要把Stage减少直接视为提速。当前SF0.01原Q14/Q64：默认46/49个Stage，仅MapJoin为36/27，三项组合为29/27；同制品三轮测量的Q14组合耗时中位数高于默认，因此三项继续默认off。这只是本机小数据证据。完整制品、结果及性能样本见[验收记录](../../work-items/q14-q64-exchange-closeout.md#initial-mapjoin)。


## FIFO 与执行诊断

任务优先级与具体 Worker 放置是两个层次；当前按下标偏移环绕寻找可预留节点，精确规则及 Busy/未知派发行为见[Task 分配设计](../../design/master.md#task-placement)。

master 按查询接纳优先级、查询内 Stage ID 排序已就绪 TaskSet，再让各 TaskSet 的 pending 队列消费共享资源 offers。顺序不再按单个 Task 的全局就绪登记时间确定。同一注册表一轮共享容量快照，预留时仍原子核对当前成员资格和容量；资源变化可以使快照过期，但不能超额预留。仅排队或编译中的前序查询不占槽，不抢占在途任务；无可用资源的 TaskSet 允许后续使用剩余容量。查询状态锁忙时跳过该查询，避免其准备工作阻塞其他查询，此时不保证严格先后。普通重试保留查询优先级；输入失效使原 TaskSet 退役，DAG 在原查询内提交新的缺失任务子集，未知终止仍保留预留。

```sh
./build/cspark cluster-diagnostics 127.0.0.1:19090
./build/cspark cluster-release 127.0.0.1:19090 example-001
```

`diagnostics` 返回 FIFO 接纳序号、TaskSet pending 总数、累计派发数和等待状态（`no_ready_tasks` / `waiting_capacity`），随后列出 Worker 容量、活动/预留 Attempt、待确认关闭的查询及查询终态。各部分分别加锁取快照，不承诺跨模块原子快照。服务的 `scheduling.log` 记录有序的全局槽位授予事件及 任务自进入 pending 至预留成功的 `wait_ns`（包含容量等待，不是单次裁决耗时）；它表示预留成功，不保证 Worker 已接收。日志失败在诊断中标注 `diagnostic_failed=1`，不会撤销已经成功的资源预留。

Stage 状态与轮次由 master 内存维护，当前不生成 `stages.log` 或 `stage-rounds/` 恢复标记。查询目录 `events.log` 记录 Attempt 事件，并以 `round=N` 关联执行轮次；诊断文件不授权 master 重启后接管查询。有效数据统计只使用验收并选中的完整输出，不累加历史失败或重复 Attempt。

旧 SQL 兼容接口结果完成后仍由客户端持有消费权，不自动删除；新类型化计划接口另有消费租约和结果游标引用。`release` 只接受终态且已清理完成的查询：撤销结果下载入口、释放内存索引并删除该查询目录中的生成文件，不删除注册表来源文件或其他查询数据。需在结果消费完成后调用；保留的诊断资料不提供查询重启恢复。相同 ID 的重复 release 幂等；同一服务启动内保留小型 released 标记，原 ID 不可重新提交。服务重启仍按独立 session 命名空间处理。

## 成员与资源

Worker 根目录 `worker.id` 是 32 位十六进制稳定身份；每次进程启动的新 incarnation 标识本次执行进程。注册记录另含 registration，租约过期重入及重启均更换，正常注册重发不更换。活跃身份不能被另一地址覆盖；换地址重启需等待旧租约过期。根目录独占锁防止同目录两个 Worker 同时运行，不能把 worker.id 复制给另一个节点。

`join-worker` 默认每10000ms主动上报心跳，正常间隔随机分散在目标的80%–120%；`--heartbeat-ms MS` 可设50..60000ms，注册后还会按 master 返回的租约将目标间隔限制在租约的1/4以内。`coordinator-serve` 默认60000ms未完成有效心跳即标记lost，`--member-lease-ms MS` 可设500..3600000ms。首次注册反向核验Worker，之后新心跳直接携带本地inventory，不逐次反向读取。inventory 核对稳定 ID、incarnation、DuckDB v2.0.0、Task v5/Remote v8、Hash 语义及当前生效资源版本/预算。Worker 使用 `CSPARK_WORKER_THREADS` / `CSPARK_WORKER_MEMORY_BYTES` 设置；默认两个槽位共享一个常驻实例；fixed 配额及在线调整详见[单机 Worker](worker.md)；资源预留是槽位准入，不是操作系统内存硬限制。

大规模启动与网络恢复时，Worker 初次注册随机分散在最多2秒的窗口；通信失败按随机指数退避重试，最大退避30秒，成功后复位。单次丢确认不清空注册关系，只有master明确返回重新注册才更换本地关系；租约届满仍按正常旧代次围栏处理。Task状态通知有独立的有界随机退避，不因失败重提Task。成员协议、过期与清理界限见[集群协议](../../reference/protocols/cluster.md#大规模成员生命周期)。

按1万以上Worker准备部署时，master入口的32768连接上限包含空闲长连接、查询客户端和其他RPC。应按实际连接数与其他文件预留配置服务进程的文件描述符软/硬上限，例如至少65536，并核对操作系统listen backlog限制；服务管理器或容器的限制也需一致。普通Worker/其他服务仍使用小型默认连接预算。代码边界和12000逻辑成员测试不代表已完成同等机器/进程数的物理集群容量验收，相关源码取舍见[组群机制对照](../../work-items/large-cluster-membership.md)。

members 每行字段为 ID、incarnation、registration、endpoint、state、slots、threads、memory_bytes、reserved、occupied。occupied 是实际活动和预留 Attempt key 的并集；实际活动包含正在取消但尚未退出的执行器，因此瞬时值可以高于槽位，期间停止新预留。每个任务原子预留后才能提交，多个查询共享同一成员表。

```sh
./build/cspark cluster-drain 127.0.0.1:19090 WORKER_ID
./build/cspark cluster-resume 127.0.0.1:19090 WORKER_ID
```

draining 节点不接新任务，已接任务可以完成；resume 恢复接任务。排空意图跨节点失联和重入保留，Coordinator 重启后不保留。失联及网络超时不证明旧进程停止：未确认结束的预留保守保留到查询关闭确认或该注册代失效，不会立刻给另一查询复用。新一代 inventory 中的旧活动任务继续占槽。新上报心跳路径将未完成的 query close 交给有界后台核对，只有确认关闭后才回收对应资源；旧心跳接口保留同步核对。

Worker 初次加入或收到master明确的重新注册要求时清空本地 admission token，注册成功后安装返回的 token；短暂通信失败和丢确认保留原关系重试。迟到 submit 若 token 过期被拒绝；尚待注册则返回 busy。已运行任务不因换 token 自动消失；Coordinator 只能在同一注册代租约有效时选中结果。任务依然保存 Attempt reservation、请求、选择日志、查询终态和物化统计，沿用原重试/lineage 修复路径。

## 服务边界与关闭

当前常驻 master 使用一个全局 TaskScheduler 控制线程；最多 64 个活跃查询调用上下文、64 个排队项及 1024 个保留查询。调用上下文承担规划、DAG 事件消费和最终交付，活跃名额满时新接请求继续排队，排队或登记满时显式拒绝；不再固定为两个同步查询执行线程。通信池为 8 线程、结果池为 4 线程，各最多 256 个待执行工作；饱和时调度等待，不增加 Worker 槽位。采用上述 TaskSet FIFO；没有公平调度、多租户配额或动态资源分配保证。保留查询可显式 release，避免终态索引永久占满。无 Worker 时已接查询可以等待加入，最长受现有 admission timeout 约束。参数错误和不支持的 SQL 在编译阶段转 failed，不回退其他绑定器。

Coordinator 根目录由进程锁独占，每次启动创建新的 `session-*` 命名空间。成员表、request ID、状态索引只在内存；重启后 Worker 会自动重新注册，但旧查询不会自动接管，旧 request ID 不具备跨进程幂等保证。查询目录可保留计划与诊断，但旧续跑工具已撤下；未完成查询需重新提交，不提供 Coordinator HA。SIGINT/SIGTERM 会取消在执行查询、加入查询线程后退出；编译中的私有 PG 调用须先返回。

SQL 支持范围见[能力矩阵](../../development/capabilities.md)；受限 AQE 已接入，独立 Shuffle Service、HA 和容量仍需独立工作与验证。


## 输入、结果预算与恢复

输入下载准入、广播 payload、结果保留和本地结果暂存分别计量，不与 DuckDB 内存预算混为一谈。完整分区需能容纳在相应预算内；删除失败或在途发送未排空时不能提前归还容量。字段、默认预算和能力协商见[集群协议参考](../../reference/protocols/cluster.md)。

服务重启不会自动接管所有旧查询；未完成查询的重新提交及原生表提交边界见[查询失败指南](../recovery.md)。查询执行终态、消费失效和资源释放分别处理。

### 本地来源元信息统计

来源统计只读取文件页脚/已有元信息；缺失指标保持未知，不提供额外扫描数据补齐统计的开关。已有来源统计供关系估计与显式 CBO 选项使用，AQE 仍读取有效输出的实际规模。详情见[来源元信息与固定文件约定](../../reference/scan-planning.md#来源元信息统计)。

<a id="optimizer-rule-controls"></a>
### RBO、成本选择和 AQE 子规则

编译开关 `--optimizer-rule redundant-sort=on`、`--optimizer-rule cost-based-join=on` 均默认关闭，分别清理相邻相同字段排序和启用有界 Hash/Broadcast 传输成本比较。来源分析与成本开关独立；没有列统计仍可利用固定宽度/行数，未知或溢出保留 Hash。显式 Join 策略优先于成本，可用取值以 CLI 原接口为准。

sql 和 coordinator-serve 的 `--aqe on|off` 控制总开关；`--aqe-rule coalesce=off`、`broadcast=off`、`skew=off` 可逐项关闭（默认均开启），`--aqe-rule avoid-sparse-broadcast=on` 启用非空桶比例低于20%时的广播抑制（默认关闭）。每项均需重复写完整 `--aqe-rule` 参数，未知名称/非 on-off 状态拒绝。总开关 off 时子规则 on 不生效。子规则仅控制新提交查询；活跃查询的已安装内存修订不会被后续配置撤销；master 退出后查询失败，不重放旧修订。详见[机制和限制](../../design/data-description.md#optimizer-rbo-cbo-aqe)。

### Join 顺序搜索开关

`--optimizer-rule cost-based-reorder=on` 默认关闭，sql/explain 和 coordinator-serve 都沿现有规则解析入口使用。本地来源统计来自页脚/已有元信息，信息不足时保守回退，不扫描补齐。该规则独立于 `cost-based-join`：前者选择安全内连接的顺序，后者选择Hash/Broadcast；父优化器关闭或显式Join策略时，顺序搜索不生效。最多8个关系，统计不足/预算不足或没有严格成本下降时保留原顺序。完整边界和explain含义见[契约](../../design/data-description.md#estimation-and-join-order)。

### 所有 Worker 均有本地副本

常驻类型化入口可用 `coordinator-serve ... --shared-table orders=/absolute/path/data.parquet` 声明所有候选 Worker 都具有相同不可变本地副本。逐文件重复该参数。启用前核对各机摘要并以只读方式挂载；缺失文件会失败，不从 master 补下载。普通 `--table` 仍采用 master 文件传输。完整边界见[共享本地文件](../../reference/scan-planning.md#显式共享本地文件)。

调试固定计划也可使用 `cluster-submit ENDPOINT REQUEST_ID --bound-plan FILE --principal ROLE`，或 `cluster-sql ENDPOINT NEW_JOB --bound-plan FILE --principal ROLE`。它们使用已有 SubmitPlan 协议；ROLE 须由 coordinator 的 `--frontend-role` 授权，固定来源与计划仍由服务端校验。此模式与 `--sql` 互斥，不需要开启 SQL compatibility。
