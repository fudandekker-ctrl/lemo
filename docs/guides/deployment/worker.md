# 单机 Worker：DuckDB 管理与任务执行

功能契约见[Task 到达后的行为](../../design/worker.md#task-execution-contract)，组件和 engine 边界见[节点内执行架构](../../design/worker.md#task-execution-architecture)；实例模型见 [E02](../../work-items/E02-result.md)，生命周期与资源证据见 [E03](../../work-items/E03-result.md)。

## 资源策略与在线管理

设计以[标准架构第 5.1—5.6 节](../../design/worker.md#51-资源管理的范围与状态归属)为准。当前默认 `shared` 为单实例原生共享。代码中的 `fixed` 是历史多实例配额实现，**不满足单 Worker 单实例的 Task 固定份额目标**；该目标另行设计，本次升级不新增或宣称完成它。以下表格描述现有运行代码：

| 配置 | shared | fixed（历史实现） |
|---|---|---|
| 实例 | 一个常驻实例，Task 独立连接 | 每槽位一个常驻实例，一个槽位同时只承担一个 Attempt |
| 线程/内存/spill | 实例共享总预算 | 总预算按槽位向下整除；余数不用，闲置额度不借用 |
| 隔离 | 连接临时对象和取消隔离，资源共享 | 实例预算与目录分开，仍不提供 OS CPU/RSS 硬隔离 |

启动环境增加 `CSPARK_WORKER_RESOURCE_MODE=shared|fixed`、`CSPARK_WORKER_SLOTS=1..64` 和 `CSPARK_WORKER_PROCESS_PARTIAL=0|1`；默认 shared、2 槽位、分段调度关闭。线程/内存/spill 环境变量沿用原义，均为 Worker 总预算；fixed 要求显式 spill 总预算，0 禁止 spill。计算及原生结果物化连接使用同一槽位实例，不会重复领取预算。

查询配置：

```sh
./build/cspark worker-resources 127.0.0.1:19091
```

更新使用完整目标配置、当前生效 revision 和唯一请求 ID；参数依次为 endpoint、revision、request ID、mode、slots、threads、memory bytes、spill bytes（shared 可用 default）、分段调度 0/1。例如从 revision 1 在线调整共享预算，再在 revision 2 切成固定配额：

```sh
./build/cspark worker-resources 127.0.0.1:19091 1 tune-1 shared 2 4 512000000 1000000000 1
./build/cspark worker-resources 127.0.0.1:19091
./build/cspark worker-resources 127.0.0.1:19091 2 switch-2 fixed 2 4 512000000 1000000000 0
```

后一个更新须等待前一个完成后提交；示例不表示两条更新可无等待连续执行。响应为 `CSPARK_RESOURCE_STATUS 1 revision target_revision "state" "request_id" "error" "effective_config" "target_config" confirmed_revision`；config 为有版本的 `CSPARK_RESOURCES 1 "mode" slots threads memory_bytes has_spill spill_bytes process_partial`。`effective` 是最后核对的配置；unavailable 时不能据它推断当前实例仍可用。`confirmed_revision` 是 master 已确认的版本；独立 Worker 等于本地生效版本，托管 Worker 的配置整体确认需等心跳核对。历史幂等重放返回该请求回执，不冒充当前最新状态；读取当前状态用 get。

- 内存、spill 和分段调度参数等不改变实际实例线程数的在线更新报告 applying，不等待业务任务全部结束；管理 SET 可能阻塞，期间状态查询和心跳继续服务。共享模式修改影响实例已有连接，不是仅对新 Task 生效。成功后的实际线程数经过核对；内存降低失败恢复配置值与实际 Buffer Pool 上限，spill 低于已用空间会拒绝。spill SET/RESET 失败后强制恢复旧值，同时核对 DuckDB 配置记录和已初始化的实际 swap 上限；恢复未确认时后续回滚仍强制重试，不能因缓存额度相等跳过。
- 实际实例线程数变化报告 draining，停止新接纳，等已接收任务退出后对同一实例执行 SET；等待时状态查询、心跳和取消保持可用，不强行杀任务。DuckDB 2.0.0 增减线程均会 join 旧线程，不能在管理锁中等待长查询退出。
- 模式切换与 fixed 槽位增减报告 draining，拒绝新的本地接纳，等待已接收的排队/活动/取消中任务退出，再原地重建实例。保留 Worker incarnation、网络服务、已发布输出及恢复证据；不调用会取消业务任务的 stop。实例重建失败时清除部分实例；`WorkerNode` 重试相同目标也必须重新创建完整实例集合，不能因配置值相同而空操作成功。
- shared 槽位数量在线调整；降容不取消已有 Attempt，活动数暂时可以高于新槽位数，期间不超额接纳。后台执行调用线程按已配置槽位增长，退休槽位不再取新任务。
- 多参数、多实例 SET 不构成原子事务；失败时尝试恢复全部实例。确认恢复成功报告 failed 并保留旧 revision；无法确认恢复则 unavailable，停止接纳，不能伪报回滚成功。在线更新期间暂缓新接纳，既有任务继续执行。新 effective/revision 先作为独立候选快照保存，全部保存步骤成功后才对外发布；保存失败及实例回滚期间继续报告旧版本和更新中状态，避免心跳先看到新版本再倒退。
- 请求及应用状态保存在 Worker root 的 `resources.state`，历史请求/生效配置分别保留 `resource-request-*.state`、`resource-revision-*.state`。同 ID 同内容可重试；ID 冲突、过期 revision、并行更新与未知模式明确拒绝。接受过管理更新后，持久配置优先于启动环境；未接受过管理更新则重启读取环境配置。重启时无在途本地执行，恢复持久 pending 目标并重新核对实例。

实现归属：`WorkerNode` 管理实例组织及 SET/恢复；`DuckDBInstance` 管理单实例实际设置；`WorkerServer` 管理异步更新、持久回执、接纳围栏及 Attempt 版本。master `ClusterRegistry` 依据类型化 WorkerInventory 的资源版本接受合法容量变化，保留 incarnation/registration 与预留账本。更新中成员标记 updating，停止新的全局预留，已有工作和输出仍有效。历史 inventory 本地文本格式的兼容读取不构成网络能力协商；当前内部网络使用匹配构建的 gRPC，不能宣称混合版本滚动兼容。

每次 Attempt 的 `resources.txt` 增加接纳时 `resource_revision`，线程/内存/spill 为其实际实例快照；执行期间的在线变更通过持久版本记录追溯，不把接纳配置当作全程保底配额。TASK/Remote 工作定义与重试身份不因资源更新改变。

## 独立启动

Worker 可以独立启动，不需要 Coordinator 或 PG 数据库：

```sh
CSPARK_WORKER_THREADS=4 CSPARK_WORKER_MEMORY_BYTES=512000000 \
  ./build/cspark serve 127.0.0.1 19091 runs/worker-local
./build/cspark worker-stats 127.0.0.1:19091
```

Worker 的当前最高任务能力为 Task 5 / Remote 8，并按对应 codec 保留旧格式读取；准入及版本规则见[任务协议](../../reference/protocols/task.md)。已有 `sql --worker HOST:PORT` 和保存计划入口继续使用同一 Worker 执行链路；不提供 master 重启后接续旧查询。Worker 不加载 PG 或决定分布式计划；加入常驻集群使用 `join-worker`，见[集群入口](cluster.md)。独立 `serve` 安装旧 Catalog S3 发布回调；原生表写和普通任务的入口能力分别核对，不从通用文件服务推断所有写入已接入。

SIGINT/SIGTERM 触发停止接收任务、取消在途执行、等待连接退出，然后释放 DuckDB 实例。文件传输和网络读取遵循原超时，S3 发布不确定时仍保留恢复证据；不把退出当作表发布成功或孤儿数据回收。SIGKILL 的进程故障语义保留。

## 模块与调用链

```text
WorkerServer（注册身份、队列、Attempt、输入准备、发布与清理）
  ↔ NetworkServer（公共 RPC 与文件服务）
  → WorkerNode.open_task()（按策略选择实例并创建独立连接）
  → WorkerNode.execute(TaskSpec, connection)
  → execute_task（输入视图、局部计算、输出及清单）
  → 关闭连接，保留 Worker 实例
```

`cspark_worker` 位于 `src/worker/`、`include/cspark/worker/`，包含任务服务、执行核心和注册心跳；依赖公共协议、通信、存储和执行器，不依赖 master、catalog 或 frontend。`WorkerNode` 是无网络依赖的执行核心；`WorkerServer` 组合公共 `NetworkServer`，负责可配置执行槽位、任务身份、取消路由、结果发布和清理。`NetworkServer` 本身不包含 Task/Attempt 或 DuckDB 状态，也用于 Catalog 和 Coordinator 文件服务。`execute_task` 接口保留给一次性子进程等调用方，声明迁至 `worker/task_execution.hpp`。

执行器分为持有 `duckdb_database` 的 `DuckDBInstance` 和持有独立 `duckdb_connection` 的 `DuckDBExecutor`。Worker 启动监听前按策略创建实例；每个任务新建连接，结束后断开，不复用带任务状态的连接。连接持有实例的共享所有权，防止实例先销毁。原独立 `DuckDBExecutor(path[, resources])` 仍可使用，默认 2 线程、256000000 字节；它不影响常驻 Worker 的配置。

## 资源与隔离

Worker 的 `CSPARK_WORKER_THREADS` 默认 4，范围 `1..INT32_MAX`；`CSPARK_WORKER_MEMORY_BYTES` 默认 512000000，范围 `1..INT64_MAX`，均只接受无符号十进制整数，非法值在监听前拒绝。默认 shared 配置是整个 DuckDB 实例的线程/内存预算，槽位共享；fixed 按上节规则分配。一个任务可使用当前可用预算，多个任务在同一实例中竞争；不提供每任务最低资源保证。DuckDB 内存限制不等于整个 Worker 进程的 RSS 硬限制。

可选 `CSPARK_WORKER_MAX_TEMP_BYTES` 范围为 `0..INT64_MAX`，同样只接受无符号十进制字节数；未设置时保留 DuckDB v2.0.0 的默认 spill 限制，0 禁止磁盘 spill。该配置在实例创建时传入 `max_temp_directory_size`，多个任务共享；不包含下载输入、Parquet 输出或表发布恢复文件。`resources.txt` 仅在显式配置时增加 `max_temp_bytes` 行，服务启动后通过上述版本化管理接口在线调整。

历史 v1.4.3 实测仅通过 open-time config 设置上限时，设置值虽然可读回，实际排序仍能越过 0 字节上限写盘。因此实例创建后、对任务开放前，通过临时连接执行一次 `SET max_temp_directory_size` 并关闭连接；设置失败则启动失败。这与[该版本的设置实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/settings/custom_settings.cpp)一致：数据库存在时，SET 才调用 buffer manager 的 `SetSwapLimit`。该反例属于旧版本，不推断 2.0.0 仍有相同缺陷；当前保留显式 SET 与真实写盘限制验收，不能只检查 `current_setting`。依赖升级依据见[2.0.0 审计](../../work-items/duckdb-2-upgrade-audit.md)。

输入视图、`computed` 临时表和 profiling 参数按连接隔离；输出与 HDFS bridge 仍按 Attempt 隔离。取消只中断目标连接和它登记的 I/O handler；不对整个数据库发取消。共享 spill 位于 `worker-root/session-<incarnation>/spill`，由实例管理，不能随某个任务目录一起删除。任务连接先退出，再允许清理该 Attempt 的文件；关闭实例回收共享临时文件。

任务连接创建后登记到 Worker 的 Attempt，再记录资源快照和执行任务语句，取消可从第一条语句起定位到连接。配置在实例创建/更新时核验，不逐 Task 比较配置相等，避免与在线 SET 竞争。永久停止标记跨语句保留，执行适配在清单生成和目录发布前再次检查；最终对外成功状态仍由 WorkerServer 与取消共用同一把状态锁裁定。文件目录改名本身不代表已对 master 宣告成功。执行失败时，在本次调用的语句/结果句柄及自有连接、桥接资源释放后，清理本次创建的 `output.tmp`；已有临时目录、成功输出及共享 spill 不归该清理器删除。取消的整个 Attempt 文件仍由服务在连接退出后清理。

httpfs 扩展和 S3 Secret 在同一实例内串行初始化一次，初始化失败不登记完成，可由后续任务重试。配置来自进程环境，按实例初始化时固定；修改扩展路径或凭据应重启 Worker，不支持每任务切换配置。Secret 不写入计划、任务或诊断日志。

httpfs 扩展参数虽然在 `duckdb_settings()` 中标为 GLOBAL，实测 `SET http_retries=0` 只改变当前连接，其他连接仍为默认 3。HDFS 保留每个任务连接设置重试为 0，以便取消桥接 I/O；不把这个设置缓存为实例级初始化。S3 默认重试和表发布的独立 PUT/回执逻辑保留。

## 错误与执行 API

`DuckDBQueryError` 保留原始 `what()` 和失败阶段。SQL C API 分支的 prepare/pending 仅保存诊断，execute/fetch 通过 `duckdb_result_error_type` 保存可选类型；正常原生 LocalPlan 分支当前只记录 prepare/pending/fetch 阶段及诊断，未填写可选类型。Worker 状态进一步保存 failed/detail，不承诺结构化类型端到端保留，也不按文本推断重试。主动取消抛 `Cancelled`。有限 OOM 后复用已有测试场景，不承诺 fatal/internal 错误后的实例自动恢复。

正常 LocalPlan 直接构造原生逻辑计划，经 `LogicalPlanStatement → Submit → QueryResultStream` 执行。多输出根分别执行，结果批次直接交给同实例的 Writer 辅助连接写 Parquet，不必经整张任务私有临时表；materialize helper 的 computed 表不代表正常执行主路径。计算和 Writer 连接共享实例预算，取消同时停止计算及已登记的 Writer/桥接 I/O；当前不提供多根共享执行。

SQL 兼容入口内部保留 2.0.0 仍提供的已弃用入口 `duckdb_pending_prepared_streaming`，以保留分批读取结果的行为；原生 LocalPlan 和 Parquet 结果流使用 `Submit` + `QueryResultStream`。Task/Worker 接口不暴露该 API；迁移时需单独验证大结果内存和计算中断，不能直接换成物化结果接口并视为等价。

## 已验证与边界

测试覆盖共享数据库/独立连接、同名临时对象并发、真实任务输出隔离、取消一个任务而另一个继续、断开连接清除临时对象、OOM 后同实例复用、实际排序 spill 与实例退出清理、真实服务进程的资源设置和忙碌退出。完整回归同时保留网络重试、表读写与恢复检查，具体结果以 E02 验证记录为准。

默认两个槽位与既有集群账本保留，资源策略与动态配置见上节；不增加连接池、每任务 OS 内存隔离、优化器、AQE 或独立 Shuffle 服务。没有测量吞吐提升、峰值 RSS 或物理多机容量。

## 每次 Attempt 的只读计时

`Worker.AttemptTimings` 使用 incarnation + TaskIdentity 围栏，返回类型化 AttemptTimingsResponse，包含 ready、started_ms、finished_ms、total_ns、input_fetch_ns、task_execute_ns、publication_ns。ready 为 false 表示尚未完成采集，不能把零值当作实测耗时。总耗时和各阶段使用 Worker 单调时钟，起止时间为 Worker Unix 毫秒；总耗时含未单列的校验等准备开销。task_execute_ns 包含原生计算和候选写出；publication_ns 还包含可选表/存储适配与 Shuffle 物理输出整理，不等于业务表提交耗时。

计时覆盖实际执行的成功/失败 Attempt，不依赖 `CSPARK_PROFILE_TASKS`。master 在已确认的成功、执行失败和输入失败路径读取并保留有界诊断，Worker 失联时不伪造实测值。诊断读取失败不改变调度选择或查询结果。接口不保留任务文件、不改变清理状态，原有执行协议和版本号保持不变。

## 就绪文件消费

正常 Worker 入口对多完整文件、单输入/输出端口、仅 Input/Filter/Project 的 LocalPlan 自动采用就绪文件消费。四个槽包含下载中、等待消费和消费中的文件；每个文件成功消费并删除后才重新使用该槽。输入按就绪顺序执行，查询无序结果的重复行和 NULL 语义保持；所有文件共用同一输出端口 writer，最后才发布完整任务清单。任何失败先回收读取线程，再由既有任务清理撤销临时输出和输入。

聚合、Join、多端口/多根、URI、范围及缓存输入继续走预取整批后执行路径。暂存仍整任务预留，提前删除文件尚不提前归还字节额度。`Worker.Timings` 与 `Worker.AttemptTimings` 返回类型化计时消息；输入管线的未隐藏等待计入 fetch，文件消费计入 execute，不能将重叠下载与计算耗时直接相加。管线范围与原实现证据见[输入计算管线](../../work-items/input-compute-pipeline.md)。

2.0.0 的兼容计算 profile 显式启用 `legacy_metrics_format=true`，先选 JSON 再设置 `.json` 输出路径，保持现有摘要消费者字段。该上游格式开关已弃用；新格式迁移不在本次升级范围内。升级源码和验证边界见[审计记录](../../work-items/duckdb-2-upgrade-audit.md)。

<a id="shuffle-storage-policy"></a>
## 物化 Shuffle 存储选择

`CSPARK_SHUFFLE_STORAGE=direct|consolidated` 在 Worker 启动时读取并固定，默认 `direct`；空值和未知值使启动失败，不静默回退。它不通过在线资源更新改变，也不改变 Exchange 的分区或 Attempt 选择语义。`direct` 直接发布 Task 已写出的桶文件，不做额外合并复制；`consolidated` 保留显式对照路径，完整桶文件写出后再合并为每端口容器，由文件服务返回对应区间。后者减少最终文件数，但增加复制及峰值磁盘占用，不保证查询更快。格式和生命周期见[Shuffle 设计](../../design/distributed-execution.md#shuffle-materialization)。

`CSPARK_SHUFFLE_BUFFERING=immediate|partitioned` 独立控制 Worker 编码适配，启动时固定，默认 `immediate`，空值/未知值拒绝启动。`partitioned` 先在共享 DuckDB 实例的受管列集合中缓冲多桶 Hash/Range 数据，按原内存/临时磁盘预算 spill，结束后逐桶按批次编码最终 Parquet；Single、单桶和表输出沿原路径。与存储选择正交，例如 `partitioned` + `direct` 不做事后容器复制。此选项仍需按数据形状测量，可能增加内存复制、spill IO 和小行组；不自动切换，也不保证加速。资源及上游适配限制见[Writer 设计](../../design/distributed-execution.md#shuffle-writer-evolution)。
