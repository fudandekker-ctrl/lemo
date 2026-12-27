# 单机 Worker：DuckDB 管理与任务执行

参数统一查阅[配置与参数参考](../../reference/configuration.md)。仅接受规范名称；旧 CLI、环境和实例字段须按迁移表更新，PG 同样不接受旧名称。

功能契约见[Task 到达后的行为](../../design/worker.md#task-execution-contract)，组件、实例模型与 engine 边界见[节点内执行架构](../../design/worker.md#task-execution-architecture)。本页维护资源配置和操作方法，运行结论以实际 runner 报告为准。

## 资源策略与在线管理

设计以[Worker 资源策略与配置](../../design/worker.md#51-资源管理的范围与状态归属)为准。当前仅支持 `shared`：一个常驻 DuckDB 实例，Task 使用独立连接，共享实例线程、内存和 spill 总预算；连接临时对象与取消相互隔离，不提供 OS CPU/RSS 硬隔离。单实例 Task 固定份额尚未实现。

[启动资源配置](../../reference/configuration.md#worker-资源)默认使用 2 个槽位，分段调度关闭。槽位控制接纳数量，不拆分实例预算。旧 `fixed` 多实例模式已退役，启动和在线更新均不接受。

先查询当前生效的 `revision`、`effective_config` 和更新状态。以下命令在仓库根目录执行，地址换成目标 Worker 的监听地址。

```sh
./build/test-runner/lemo worker-resources 127.0.0.1:19091
```

更新提交的是**完整目标配置**。要保留的值也须填写，尤其是 spill 上限。`default` 表示使用 DuckDB 默认限制，`0` 禁止 DuckDB 临时盘溢写。参数顺序见[配置参考](../../reference/configuration.md#worker-资源)。

假定当前 `revision=1`，目标是 shared 模式、2 个槽位、4 个线程、512000000 字节实例内存、1000000000 字节 spill 并开启分段调度。提交后再次查询当前状态。

```sh
./build/test-runner/lemo worker-resources 127.0.0.1:19091 1 tune-1 shared 2 4 512000000 1000000000 1
./build/test-runner/lemo worker-resources 127.0.0.1:19091
```

[状态响应](../../../modules/cluster/protocol/src/worker_resources.cpp)的格式为 `LEMO_RESOURCE_STATUS 1 revision target_revision "state" "request_id" "error" "effective_config" "target_config" confirmed_revision`。两份配置都按 `LEMO_RESOURCES 1 "mode" slots threads memory_bytes has_spill spill_bytes process_partial` 编码。要区分默认 spill 和显式 0，先看 `has_spill`。

| 状态 | 如何处理 |
|---|---|
| `applying` / `draining` | 已接纳，尚未完成。轮询无更新参数的 `worker-resources`，暂不提交其他更新。 |
| `applied` | 核对请求 ID、生效版本和配置。托管 Worker 再核对 `confirmed_revision` 是否追上 `revision`。 |
| `failed` | 查看错误，按当前生效配置和版本决定是否发起新请求。不能把目标版本当成已生效版本。 |
| `unavailable` | 停止接纳新任务。不能仅凭 `effective_config` 判断实例仍可用，需排查实例回滚或持久化失败。 |

若以上请求已成功且当前版本仍为 2，才可用以下新请求关闭分段调度。

```sh
./build/test-runner/lemo worker-resources 127.0.0.1:19091 2 resize-2 shared 2 4 512000000 1000000000 0
```

- 内存、spill 和分段调度参数等不改变实际实例线程数的在线更新报告 applying，不等待业务任务全部结束；管理 SET 可能阻塞，期间状态查询和心跳继续服务。共享模式修改影响实例已有连接，不是仅对新 Task 生效。成功后的实际线程数经过核对；内存降低失败恢复配置值与实际 Buffer Pool 上限，spill 低于已用空间会拒绝。spill SET/RESET 失败后强制恢复旧值，核对 DuckDB 配置记录。使用显式上限且实际 swap 限额可读时，还会比对两者；恢复未确认时后续回滚仍强制重试，不能因缓存额度相等跳过。
- 实际实例线程数变化报告 draining，停止新接纳。托管 Worker 还须等对应的心跳上报被 Master 接受。已接纳任务排空后才在同一实例上执行 SET；等待时状态查询、心跳和取消保持可用，不强行杀任务。DuckDB 2.0.0 增减线程均会 join 旧线程，不能在管理锁中等待长查询退出。
- shared 槽位数量在线调整；降容不取消已有 Attempt，活动数暂时可以高于新槽位数，期间不超额接纳。后台执行调用线程按已配置槽位增长，退休槽位不再取新任务。
- 多参数 SET 不构成原子事务；失败时尝试恢复实例设置。确认恢复成功报告 failed 并保留旧 revision；无法确认恢复则 unavailable，停止接纳，不能伪报回滚成功。在线更新期间暂缓新接纳，既有任务继续执行。新 effective/revision 先作为独立候选快照保存，全部保存步骤成功后才对外发布；保存失败及实例回滚期间继续报告旧版本和更新中状态，避免心跳先看到新版本再倒退。
- [资源控制器](../../../modules/cluster/worker/src/resource_configuration.cpp)在 Worker 根目录保存 `resources.state` 和每个请求的 `resource-request-<id>.state`。回复丢失时，用原请求 ID、原预期版本和相同目标重放。换版本或改目标都会冲突。历史回执不会随后续心跳刷新，当前状态另行查询。

重启时，若没有保存的状态或状态中的请求 ID 为空，Worker 从环境读取实例预算。已有管理请求时，`applying` 和 `draining` 按保存的目标配置和目标版本创建实例，其他状态使用保存的生效配置。实例成功初始化后，旧 `unavailable` 转为 `failed`。只修改 `worker.conf` 中的线程、槽位或引擎内存不能覆盖已保存的管理配置。

排查配置更新时，先用 `lemo worker-resources ENDPOINT` 查看最新状态。若托管 Worker 已显示 `applied`，但 `confirmed_revision` 落后于 `revision`，继续核对注册关系与心跳。集群端如何判定 `updating`、停止新预留并保留已有占用，见[成员与资源围栏](../../reference/protocols/cluster.md#注册与资源围栏)。内部 gRPC 使用匹配构建，历史 inventory 的本地文本兼容性不能证明混合版本可滚动部署。

[执行线程](../../../modules/cluster/worker/src/server.cpp)在打开任务连接后尝试写入 `resources.txt`。其中 `resource_revision` 是接纳时的版本，`threads`、`memory_bytes` 和可选的 `max_temp_bytes` 是记录时的实例设置。两个时点之间可能发生在线更新，排查时应对照持久化的配置回执。诊断写入失败只记日志，缺少文件不能证明任务未执行。资源变更不改变 Task 的工作定义或重试身份。

## 注册到常驻 master

Worker 通过现有注册入口启动，不能作为 SQL 提交端，也不提供独立 serve 部署模式：

```sh
LEMO_WORKER_ENGINE_THREADS=4 LEMO_WORKER_ENGINE_MEMORY_BYTES=512000000 \
  ./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-local
```

Worker 注册后，从另一个终端查询统计。

```sh
./build/test-runner/lemo worker-stats 127.0.0.1:19091
```

master 必须已启动。Worker 注册后续租并执行 master 派发的 Task；业务 SQL 通过[前端](../sql.md)提交给 master。master 的集群提交接口接收已编译的 NativeQuery。S3 发布及原生表输出回调统一在注册式启动入口安装。内部协议、资源和版本限制见[集群入口](cluster.md)及[任务协议](../../reference/protocols/task.md)。

## 模块与调用链

```text
WorkerServer（注册身份、队列、Attempt、输入准备、发布与清理）
  ↔ NetworkServer（公共 RPC 与文件服务）
  → WorkerNode.open_task()（在同一实例创建独立连接）
  → WorkerNode.execute(TaskSpec, connection)
  → execute_task（输入视图、局部计算、输出及清单）
  → 关闭连接，保留 Worker 实例
```

`lemo_worker` 位于 `modules/cluster/worker/src/`、`modules/cluster/worker/include/lemo/worker/`，包含任务服务、执行核心和注册心跳；依赖公共协议、通信、存储和执行器，不依赖 master、catalog 或 frontend。`WorkerNode` 是无网络依赖的执行核心；`WorkerServer` 组合公共 `NetworkServer`，负责可配置执行槽位、任务身份、取消路由、结果发布和清理。`NetworkServer` 本身不包含 Task/Attempt 或 DuckDB 状态，也用于 Catalog 和 Coordinator 文件服务。`execute_task` 接口保留给一次性子进程等调用方，声明迁至 `worker/task_execution.hpp`。

执行器分为持有 `duckdb_database` 的 `DuckDBInstance` 和持有独立 `duckdb_connection` 的 `DuckDBExecutor`。Worker 启动监听前创建唯一实例；每个任务新建连接，结束后断开，不复用带任务状态的连接。连接持有实例的共享所有权，防止实例先销毁。原独立 `DuckDBExecutor(path[, resources])` 仍可使用，默认 2 线程、256000000 字节；它不影响常驻 Worker 的配置。

## 资源与隔离

从环境初始化时，Worker 的 `LEMO_WORKER_ENGINE_THREADS` 默认 4，范围 `1..INT32_MAX`；`LEMO_WORKER_ENGINE_MEMORY_BYTES` 默认 512000000，范围 `1..INT64_MAX`，均只接受无符号十进制整数，非法值在监听前拒绝。shared 配置是整个 DuckDB 实例的线程/内存预算，槽位共享。一个任务可使用当前可用预算，多个任务在同一实例中竞争；不提供每任务最低资源保证。DuckDB 内存限制不等于整个 Worker 进程的 RSS 硬限制。

可选 `LEMO_WORKER_ENGINE_MAX_TEMP_BYTES` 范围为 `0..INT64_MAX`，同样只接受无符号十进制字节数；未设置时保留 DuckDB v2.0.0 的默认 spill 限制，0 禁止 DuckDB 使用临时盘溢写。该配置在实例创建时传入 `max_temp_directory_size`，多个任务共享；不包含下载输入、Parquet 输出或表发布恢复文件。即便设为 0，[受管 Shuffle 输出](#shuffle-storage-policy)仍可按自身磁盘额度迁移已编码的页。`resources.txt` 仅在显式配置时增加 `max_temp_bytes` 行，服务启动后通过上述版本化管理接口在线调整。

历史 v1.4.3 实测仅通过 open-time config 设置上限时，设置值虽然可读回，实际排序仍能越过 0 字节上限写盘。因此实例创建后、对任务开放前，通过临时连接执行一次 `SET max_temp_directory_size` 并关闭连接；设置失败则启动失败。这与[该版本的设置实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/settings/custom_settings.cpp)一致：数据库存在时，SET 才调用 buffer manager 的 `SetSwapLimit`。该反例属于旧版本，不推断 2.0.0 仍有相同缺陷；当前保留显式 SET 与真实写盘限制验收，不能只检查 `current_setting`。依赖升级依据见[2.0.0 审计](../../work-items/duckdb-2-upgrade-audit.md)。

输入视图、连接临时对象和 profiling 参数按连接隔离；输出与 HDFS 读取会话仍按 Attempt 隔离。取消只中断目标连接和它登记的 I/O handler；不对整个数据库发取消。共享 spill 位于 `worker-root/session-<incarnation>/spill`，由实例管理，不能随某个任务目录一起删除。任务连接先退出，再允许清理该 Attempt 的文件；关闭实例回收共享临时文件。

任务连接创建后登记到 Worker 的 Attempt，再记录资源快照和执行任务语句，取消可从第一条语句起定位到连接。配置在实例创建/更新时核验，不逐 Task 比较配置相等，避免与在线 SET 竞争。永久停止标记跨语句保留，执行适配在清单生成和目录发布前再次检查；最终对外成功状态仍由 WorkerServer 与取消共用同一把状态锁裁定。文件目录改名本身不代表已对 master 宣告成功。执行失败时，在本次调用的语句/结果句柄及自有连接、桥接资源释放后，清理本次创建的 `output.tmp`；已有临时目录、成功输出及共享 spill 不归该清理器删除。取消的整个 Attempt 文件仍由服务在连接退出后清理。

httpfs 扩展和 S3 Secret 在同一实例内串行初始化一次，初始化失败不登记完成，可由后续任务重试。配置来自进程环境，按实例初始化时固定；修改端点或凭据应重启 Worker，不支持每任务切换配置。Secret 不写入计划、任务或诊断日志。

HDFS 读取默认通过 libhdfspp 原生协议，构建须包含固定 SDK，运行须提供 RPC 端点；显式 `LEMO_STORAGE_HDFS_READ_BACKEND=webhdfs` 保留兼容后端。两者均通过原生文件系统会话接入，不再加载本机 HTTP 转接服务，也不为 HDFS 设置 `http_retries=0`。混合 S3 输入仍初始化 httpfs；S3 默认重试和表发布的独立 PUT/回执逻辑保留。

## 错误与执行 API

`DuckDBQueryError` 保留原始 `what()` 和失败阶段。SQL C API 分支的 prepare/pending 仅保存诊断，execute/fetch 通过 `duckdb_result_error_type` 保存可选类型；原生片段执行分支在 prepare/pending/fetch 保留内核提供的可选类型，普通适配异常仍可无类型。Worker 的 `attempt_diagnostic` 日志、TaskStatus RPC 与 master 共享结构化 TaskFailure。日志记录 `failure_category`，有原生诊断时附带 `engine`、`engine_version`、`engine_phase` 和可选数值 `engine_error_code`；取消原因单独保留，不携带失败对象，不按文本或引擎码推断重试。主动取消抛 `Cancelled`。失败模型及其协议边界见 [Worker 错误类型](../../design/worker.md#native-error-type)。有限 OOM 后复用已有测试场景，不承诺 fatal/internal 错误后的实例自动恢复。

NativeTaskFragment 恢复原生逻辑计划，经 `LogicalPlanStatement → Submit → QueryResultStream` 执行。单输出片段可将原生结果批次交给同实例的 Writer；支持的多输出 Region 按端口交给对应的 sink。计算和 Writer 共享实例预算，取消会停止计算及已登记的 Writer/I/O。Region 的合法输出组合见[任务协议](../../reference/protocols/task.md#原生多输出区域)。

SQL 兼容入口内部保留 2.0.0 仍提供的已弃用入口 `duckdb_pending_prepared_streaming`，以保留分批读取结果的行为；原生片段和 Parquet 结果流使用 `Submit` + `QueryResultStream`。Task/Worker 接口不暴露该 API；迁移时需单独验证大结果内存和计算中断，不能直接换成物化结果接口并视为等价。

## 已验证与边界

测试覆盖共享数据库/独立连接、同名临时对象并发、真实任务输出隔离、取消一个任务而另一个继续、断开连接清除临时对象、OOM 后同实例复用、实际排序 spill 与实例退出清理、真实服务进程的资源设置和忙碌退出。完整回归同时保留网络重试、表读写与恢复检查，具体结果以 E02 验证记录为准。

默认两个槽位与既有集群账本保留，资源策略与动态配置见[在线管理](#资源策略与在线管理)；不增加连接池、每任务 OS 内存隔离、优化器、AQE 或独立 Shuffle 服务。没有测量吞吐提升、峰值 RSS 或物理多机容量。

## 每次 Attempt 的只读计时

`Worker.AttemptTimings` 使用 incarnation + TaskIdentity 围栏，返回类型化 AttemptTimingsResponse，包含 ready、started_ms、finished_ms、total_ns、input_fetch_ns、task_execute_ns、publication_ns。ready 为 false 表示尚未完成采集，不能把零值当作实测耗时。总耗时和各阶段使用 Worker 单调时钟，起止时间为 Worker Unix 毫秒；总耗时含未单列的校验等准备开销。task_execute_ns 包含原生计算和候选写出；publication_ns 还包含可选表/存储适配与 Shuffle 物理输出整理，不等于业务表提交耗时。

计时覆盖实际执行的成功/失败 Attempt。旧 SQL Task 的 `LEMO_PROFILE_TASKS` 文件收集及 Profile RPC 已退役。master 在已确认的成功、执行失败和输入失败路径读取并保留有界诊断，Worker 失联时不伪造实测值。诊断读取失败不改变调度选择或查询结果。接口不保留任务文件、不改变清理状态，原有执行协议和版本号保持不变。

## 输入准备与输出发布

Worker 登记固定输入后，文件读取等待对应块完成摘要验证；普通磁盘输入使用有界、可回读的窗口，不要求整个输入集同时落盘。暂存按窗口一次预留，单块必须能放下；失败或取消按统一输入清理路径回收，删除失败保留额度。Task 支持完整原生多输出区域，全部端口完成后原子发布；完整桶覆盖、共享计算单次求值、重复行和 NULL 语义保持。

`Worker.Timings` 与 `Worker.AttemptTimings` 保留类型化计时消息；fetch 记录输入准备，execute 记录计算及写出，不再提供旧下载/计算流水线。

2.0.0 的兼容计算 profile 显式启用 `legacy_metrics_format=true`，先选 JSON 再设置 `.json` 输出路径，保持现有摘要消费者字段。该上游格式开关已弃用；新格式迁移不在本次升级范围内。升级源码和验证边界见[审计记录](../../work-items/duckdb-2-upgrade-audit.md)。

<a id="shuffle-storage-policy"></a>
## 物化 Shuffle 存储选择

Worker 默认启用受管 Shuffle 输出。`LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES` 默认为 512 MiB，`LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES` 默认为 8 GiB。将输出内存上限设为 0 可使用文件输出路径，再通过下方配置选择文件布局。配置与驻留规则见[输出块驻留协议](../../reference/protocols/cluster.md#worker-输出块驻留)。

`LEMO_WORKER_SHUFFLE_STORAGE_MODE=direct|consolidated` 在 Worker 启动时读取并固定，文件输出路径默认 `direct`；空值和未知值使启动失败，不静默回退。它不通过在线资源更新改变，也不改变 Exchange 的分区或 Attempt 选择语义。`direct` 直接发布 Task 已写出的桶文件，不做额外合并复制；`consolidated` 将各桶的逻辑 Parquet 流交错写入每端口容器，由不可变段索引恢复完整桶文件，不再全量缓冲所有桶或完成桶文件后复制合并。后者减少物理文件数，仍有原生行组缓冲、spill、段索引和消费窗口成本，不保证查询更快。格式和生命周期见[Shuffle 设计](../../design/execution/shuffle.md#shuffle-materialization)。

若成员仍显示 `alive` 且有空槽，提交却返回 WorkerBusy，除并发变化外还应检查[进程内存准入](../../design/worker.md#worker-process-memory-admission)。`LEMO_WORKER_PROCESS_MEMORY_BYTES` 可在启动时指定正整数字节，Linux 同时存在有限 cgroup 上限时取较小值。两者都没有时不启用这项保护。

RSS 达到上限的 90% 或采样失败会暂停新任务，回落至 80% 及以下才解除暂停。即使低于 90%，若到该阈值的余量小于实例内存预算的 1/8，提交仍可能被拒绝。例如进程上限 1,000 MB、实例预算 512 MB 时，RSS 为 850 MB，距 900 MB 仅剩 50 MB，少于要求的 64 MB。这个判断不会终止已接纳的任务。在线修改实例内存会改变余量要求，进程上限保持不变。

从启动环境移除 `LEMO_WORKER_SHUFFLE_BUFFERING_MODE` 和 `LEMO_SHUFFLE_BUFFERING`。Worker 会拒绝这两个名称。常规 Writer 的多桶 Shuffle 始终使用 DuckDB 受管批次，每批追加后释放固定页，按实例内存和临时磁盘预算溢写。达到批次目标或写入结束时编码 Parquet 行组。Single、单桶及表输出沿原路径。Direct/Consolidated 决定文件输出路径的物理布局；不据本次内存修复承诺性能提升，批次准备目标也不等于进程 RSS 硬限制。资源及上游适配限制见[Writer 设计](../../design/execution/shuffle.md#shuffle-writer-evolution)。

Worker 连续心跳失败达到 `LEMO_WORKER_HEARTBEAT_MAX_FAILURES`（默认60）后主动退役旧执行注册，停止旧任务并自动重连；短暂丢回复不会立即取消。进程根目录需独占，重启自动回收旧临时会话。Attempt 诊断写入 `logs/worker.log`，清理积压等事件还需查看进程日志，见[运行日志参考](../../reference/runtime-observability.md#排查入口)。

Shuffle 输入采用本地借用、远端内存和磁盘三类介质。`LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES` 设置每个 Worker 的远端输入、本地文件校验快照及本地 Spill 读页的共享内存上限，默认256MiB；接收中和驻留数据都计入，0关闭内存层。远端输入优先，可回收本地复用的字节。本地复用失败或被回收时读取原块，远端输入超额或分配失败时落盘。磁盘副本继续受 `LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES` 管理，同 Worker 原输出和内存输入不重复计入私有磁盘暂存。同 Worker 直接读取仍验证选中摘要并等待读者退出后清理。

`LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED` 默认为1，设为0可单独关闭同 Worker 直读并回到既有 RPC/磁盘路径；与输入内存上限独立。内存层关闭不影响本地直读，本地直读关闭不影响其他 Worker 的内存输入。

远端 Shuffle 小块默认可批量获取，设置 `LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED=0` 独立退回原单块下载。在 Worker 启动前设置，取值遵循[环境布尔规则](../../reference/configuration.md#当前生效与优先关系)。不改变计算槽、读取并发、同来源额度或后台维护周期。限制及恢复边界见[批量获取合同](../../design/execution/shuffle.md#有界-shuffle-批量获取)。

### 暂存额度等待与清理失败排查

在 Worker 进程日志中按 incarnation、query_id、task_id 和 attempt_id 关联 `shuffle_staging_wait` 与 `artifact_cleanup` 事件。字段与去重规则见[运行观测参考](../../reference/runtime-observability.md#暂存等待与清理积压)。

1. 查看等待事件的 requested_bytes、used_bytes 和 limit_bytes，确定窗口请求及当时额度占用；等待开始的时间戳和结束的 wait_ns 用于观察持续时长。Task 已被接纳时，暂存等待计入任务总超时。master 的 `--task-execution-timeout-ms` 默认 60000 ms，0 关闭固定执行期限；超时或显式取消仍需等待执行及 I/O 退出。
2. 按 artifact_cleanup 的 path、error_category、error_code 和最近 error 核对文件系统状态。恢复对应挂载、写入权限及目录删除条件后，当前进程的后台清理会继续重试。staging_reserved_bytes 表示该记录保留的暂存窗口额度。
3. 观察 recovered 事件和后续 acquired 事件，核对清理恢复与等待推进。查询取消、执行槽位释放和文件删除分别完成；原有 attempt_diagnostic 的 cleanup_failed/cleanup_completed 继续可用。
4. 需要取消查询时，用 master 返回的查询 ID 调用 `lemo cluster-cancel MASTER_ENDPOINT QUERY_ID`。默认 Task 超时及有限重试会终结持续失败的执行，清理仍由原 Worker 所有者继续处理。

Worker 启动时持有服务根独占锁，并尝试删除旧生成 session 目录。启动清理失败由 runtime_session_cleanup_failed 或 runtime_session_cleanup_unavailable 报告；当前进程的 Attempt 清理重试处理自身记录。重启后仍需核对启动清理日志和实际文件，底层持续删除故障会继续保留占用。当前作用域和引用排空条件见[Worker 生命周期](../../design/worker.md#资源退出与活性边界)。
