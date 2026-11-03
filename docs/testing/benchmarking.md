# 性能计量与诊断方法

源码核对：2026-10-29，`e326dd4`。本文说明当前查询、Worker 和 AQE 观测的范围及比较方法，不保存实验成绩、旧制品通过数或一次性输出目录。部署与优化开关见[使用手册](../guides/README.md)，测试准备与执行统一遵循[测试入口](runner.md)。

## 测量前固定条件

先确定要回答的问题：SQL 请求延迟、编译时间、Worker 执行、输入传输、调度等待或原生表提交分别计量。固定源码/制品、依赖、查询、来源类型、数据摘要、并行度、资源预算与配置；缺失信息标未知，不用近似值补成“相同环境”。

比较前检查结果正确性：无序结果按袋比较，有 ORDER BY 的结果按序列比较，NULL、重复、类型和精度按已采用合同检查。失败、超时、拒绝及结果不同分别报告，不能删除困难查询或改写 SQL 后声称同一基线通过。

端点数不是物理节点数。记录实际主机、CPU/内存限制、控制进程与 Worker 布局，核对两边真正使用的读取路径。本地副本、Coordinator 传送来源、共享文件、S3/HDFS 直读不是同一种数据通路，文件内容相同不代表 I/O 条件相同。

区分服务启动、首次查询与预热执行。未清 page cache 的首次执行不叫冷盘；保留多轮原始样本并说明执行顺序、缓存与背景负载。CPU、DuckDB buffer 预算、JVM heap、容器上限和进程 RSS 含义不同，不能混为相同资源配额。

测试环境准备和测试运行必须通过 `scripts/run_tests.py`；`--list` 只核对源码选择，不是实际注册或测试通过。当前统一入口没有通用性能 suite，不能凭旧实验脚本制造一个已支持的性能入口；需要自动运行新的基准场景时，先在统一入口补齐相应准备、隔离和选择路径。

## DuckDB 初始化的独立计量

`CSPARK_INIT_DUCKDB_ROOT=/已校验的固定依赖目录 python3 scripts/run_tests.py --tests duckdb_initialization` 只编译并运行独立 C++ 小程序，不构建 cspark、不启动集群；先用同一选择执行 `--list`。依赖只读且核对既有来源摘要。普通 `DuckDB(nullptr, &config)` 与 `DuckDB::CreateEmpty(&config)` 使用同一库和配置，分别测默认配置及关闭外部访问/扩展自动加载与安装的规划限制配置；保留其他默认选项。每种配置各测十对、逐对交换顺序，不另做预热，保留首样本与全部原始值。计时拆为配置、实例及 Connection 创建，查询可用性检查和销毁不计入；不按耗时设通过阈值。报告仅证明当前平台的局部初始化开销，不等同完整规划、异常路径或生产性能验收。该入口须按名称显式选择，不随默认回归执行。

## 跨机调度计量

共享 TaskSet 调度的显式跨机入口为 [scheduler_remote](runner.md#显式跨机-taskset-验证)。先做只读容量检查，再使用独立容器、固定 CPU/内存上限和动态端口；构建与测试继续由统一 runner 接管。固定 Worker 数，通过增加 Task 数和并发查询数观察 pending 状态、派发等待、master CPU 与内存；不能从这种实验推导 Worker 数增长时的复杂度。

固定一行来源、逐 Task 计算和最终结果袋验证用于隔离大数据扫描成本。ready-to-reserve 等待包含 FIFO/容量等待；端到端批次墙钟还含轮询、真实 Worker 计算、结果收集和查询清理，不等同纯调度时间。资源受限且背景业务仍运行，报告必须保留 CPU 配额、主机负载、样本顺序及预热边界。单轮观测只用于定位风险，未做同条件基线对照时不报告优化倍数。

## SQL 请求、编译与结果消费

PG 客户端的一次请求可包含绑定、规划、提交、等待及取回结果；首次 Execute 与后续 Portal fetch 的时间分别记录。Bind/Describe 不提交任务。CLI 启动、独立 oracle 和结果比较若处于计时之外，必须明确写出。

任务内 SQL/原生算子的耗时不是请求总耗时。结果已经计算完成但客户端仍在下载或消费时，Coordinator 执行时间不能代替端到端请求时间。query ID、Worker incarnation、任务数与计数快照用于核对是否观测同一次执行，不赋予旧查询续跑资格。

## Worker 计数与输入传输

`cspark worker-stats HOST:PORT` 提供当前 Worker incarnation 的累计计数和计时。差值用于隔离测量窗口，要求没有额外查询干扰；重启会清零，进程死亡会丢失未完成尝试的计时。分开 RPC 获取的计数不是跨调用原子快照。

`input_fetch_ns` 是输入准备墙钟，`task_execute_ns` 包括任务内 DuckDB 读取、计算、校验与输出，`total_ns` 还可能包含准入等待和清理。并发尝试的墙钟之和不能直接解释为单条 SQL 延迟，更不等于 CPU 时间。

`source_fetch_ns/source_bytes` 区分 Coordinator 本地原始输入，`exchange_fetch_ns/exchange_bytes` 区分上游发布输入；无法分类的旧输入保持 unknown，不按文件名猜来源。时间可能包含重试、fallback、缓存等待和准入；字节按成功逻辑输入累计，不包含失败连接部分流量或完整协议开销。广播缓存命中仍可能计入逻辑 Exchange 字节，不能据此推算物理网络节省。

来源/Exchange 的并发文件时间可以大于整个批次墙钟。压缩文件大小、实际网络流量、解压后逻辑量、Hash 内存和 spill 分别计量；DuckDB operator profile 的行数/字节字段不得直接冒充存储或链路 I/O。

## Coordinator 墙钟与控制阶段

正常执行尽力导出 `coordinator-timings.json`，字段定义见 `src/master/query/coordinator.cpp::save_timings`。`setup_ns`、`stages_ns`、`final_fetch_ns`、`finish_ns`、`cleanup_ns` 描述执行内不同阶段；`statistics_ns` 是统计导出视图，不能无条件再加到父阶段。`total_ns` 不包含所有客户端、PG 规划或后续结果消费时间。

成功或失败都可能缺少诊断，旧目录中的文件也可能属于较早调用，必须核对 query、制品和执行边界。进程 CPU 时间由独立字段表达；并发多查询下它还可能包含其他工作，不能把累计墙钟当 CPU。

控制阶段由 `include/cspark/master/control_timings.hpp` 定义，覆盖 AQE、准备/派发、结果完成三组及嵌套细项。`coverage_ns` 是 Stage 窗口的八个互斥覆盖桶，位 1/2/4 对应三组；并发重叠进入组合桶，不能把各累计阶段直接相加。桶 0 包含 Worker 工作、等待和未覆盖工作，不等于“纯框架开销”。`dropped_spans` 非零时不能宣称完整归因。

### 控制阶段计时

`task_request_save` 计量 RemoteTask 编解码及不可变内存快照；`result_checkpoint` 计量内存请求和选中结果校验。磁盘和同步开销须按实际调用核对，不能由字段名称推断。

<a id="aqe-activation-trace-and-metrics"></a>
## AQE 观测与内存修订

统一设置 `CSPARK_QUERY_TRACE=1` 开启可选性能 trace；未设置、空值或 `0` 均关闭。frontend、master、Worker 使用同一个开关名；部署时必须向所有角色传入同一配置。`CSPARK_QUERY_TRACE_DIR` 只指定各进程可写的本地诊断根，不隐式开启采集。旧 AQE、Worker interval、Query interval、artifact 独立开关已移除。默认不收集详细控制区间、不为诊断额外请求 Attempt timings；运行状态、基础累计指标和正确性/恢复记录不由 trace 控制。

采集是有界尽力行为，导出失败不改变查询结果。AQE 的父子 inclusive 时间和并行 Task 时间不可相加；Worker 本地时钟未证明同步，不用于精确计算跨机等待。输出目录没有自动保留期限或恢复权威。

<a id="aqe-decision-record-timing"></a>
### 本次上游依据与剩余边界

核对 Spark v4.0.1 的 [SQLExecution](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SQLExecution.scala)、[EventLoggingListener](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/EventLoggingListener.scala) 与 [EventLoggingListenerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/EventLoggingListenerSuite.scala)。采用执行身份贯通、生命周期事件和可选记录的原则；保留 cspark 原有 C++/PG 协议、角色与状态权威，不声称迁移 Spark Listener 或完整 tracing 系统。未运行上游测试。

### 服务端追踪边界

追踪范围以服务端为准：起点是 frontend 接收完整协议请求，终点是服务端完成本次响应输出，或进入失败、取消、断连终态。不要求客户端计时，也不把服务端写出完成解释为客户端已收到。

PG 作为整体，只区分其与后端的交接：

| 区间 | 开始与结束 |
|---|---|
| 服务端请求 | 完整请求已接收 → 响应输出完成或异常终态 |
| PG 接入准备 | 完整请求已接收 → 向 master 提交 |
| 后端查询 | master 接纳 → 计算结果可读；保留规划、调度、Stage/Task/Attempt 细分 |
| PG 结果交付 | 获取后端结果并编码发送；记录实际批次区间和阻塞等待 |

这些是嵌套/可能重叠的区间，不要求相加等于请求总时间。PG 内部 Parse、绑定、改写不做阶段归因。请求、预备语句、Portal、分布式 Query 仍须保留不同身份及关联，避免预备语句复用和多次取数串账。Portal 暂停与后续 Execute 属于不同协议请求；客户端思考/停顿不算服务端正在处理的耗时。Simple Query 的多语句请求保留请求整体和各业务 Query 的关联；扩展协议的 Sync/ReadyForQuery 不直接等同单条 SQL 执行结束。

PG 17.4 当前 Portal engine ABI 2 的回调晚于协议入口。先复用既有请求与 Portal 生命周期；只有无法获得外层接收、输出完成和异常终态时，才增加窄的只读观测接点，不为细分 PG 内部过程扩展 hook。服务端外层边界目前尚未贯通，不能以 PortalStart 或 Gateway session 冒充完整请求。

### 当前 record 阶段的含义

Coordinator 使用 `AdaptivePlanState` 生成并接纳候选；快照核验图、物化来源与容量合同，安装时核对基版本与允许修改的 Stage。`record_proofs` / `ProofValidation` 观察证明处理，`record_candidate` 观察候选生成，`record_payload_encode` 观察修订容量计数。父子计时不能相加。诊断不授权恢复；master 退出后未完成查询失败。

### 开关对照

`coordinator-serve --aqe on|off` 只选择新查询策略，子策略独立配置，见[开关手册](../guides/deployment/cluster.md#优化开关使用手册)。总开关 off 不关闭类型、完整输入、输出验收和运行中重试，也不创建任何旧查询恢复上下文。

on/off 使用相同制品、数据、拓扑和 telemetry 配置；同时比较请求延迟、任务数、Worker 工作和 AQE 成本。关闭 AQE 可能增加任务，不能把 AQE 阶段耗时直接当作预计收益。一组先 on 后 off 的样本只是诊断，不能作为稳定性能结论。

## 细分查询时间的可选观测

`CSPARK_QUERY_TRACE=1` 是统一的细粒度观测开关，默认关闭；PG、Gateway、master、Worker 使用同一开关。`CSPARK_QUERY_TRACE_DIR` 仅指定输出位置，单独设置不会启用观测；未指定时使用各进程工作目录下的 `cspark-traces`。部署时应给同机进程设置同一个明确目录，跨机收集各自目录及 Worker session 下的 `execution-traces`。AQE 策略开关独立于观测开关。

观测边界是服务端收到完整协议请求到响应写出、失败或连接退出。PG 作为整体阶段，不拆内部 Parse/Bind 耗时；保留协议请求、Prepared Statement、Portal 与分布式 Query 的关联。首次 Execute 和后续 Portal 消费分别保留请求边界，不把两次请求之间的客户端停顿算成计算时间；`response_pending` 可能包含等待 Flush/Sync，不是 CPU 时间。结束表示服务端传输完成，不表示客户端已收到；强杀、磁盘失败或记录上限可能丢失观测，必须报告 incomplete。

统一查看入口是 `python3 scripts/summarize_query_trace.py TRACE_ROOT --workers WORKER_ROOT ...`，也可输入单个 Query 目录，生成可加载到 Chrome/Perfetto 的 `query-trace.json`。根目录输出同时包含仅在 PG 内处理的请求（例如解析错误）、各 Query 和去重后的协议区间。汇总检查丢失区间、文件结束标记、Worker Attempt 和身份；异常文件显式报告，不以零耗时补齐。查询目录使用 master 分配的 Query ID，Worker 使用执行 ID，由 QueryService 的稳定执行身份及事件日志关联。PG 在提交前只记录 Gateway 的稳定 operation 身份，由 Gateway 导出的 operation→Query 映射串起链路；不会让 PG 线程读取辅助线程正在修改的 Query ID。旧记录仍可按请求 ID 直接关联。

Gateway 在异常展开时保留 refresh、submit、query_wait、open、fetch_rpc 已消耗的时间，并记录是否尝试提交、提交是否得到确认。QueryService 和 Coordinator 从成功、失败、取消出口独立导出，不依赖客户端稍后成功 release；未进入的后续阶段明确标注。Worker 保留 admission queue、执行和 publication，排队取消以独立终态标记结束；文件无完整结束标记时不能宣称完整。Attempt counter RPC 可能在取消时缺失，原始 Worker 生命周期区间仍必须核对，不能把缺失的 Worker 证据视为零开销。

QueryService 的 `plan_snapshot` 独立记录编译结果移交及内存快照验收；共享入口的 Coordinator `setup_validation` 不再包含重复建快照，分析前后版本时须计入这段迁移，不能把计时位置变化当收益。`planning.region_materialize` 每段表示一次新计算形状的Region构造，Task动态绑定不计为重建。`planning.source_proxy_bind` 记录私有来源函数的实际 Binder 回调；可用它区分纯注册/AST构造与正式绑定，仍沿同步规划上下文和统一开关，不另启用日志。

master 的 `query-service-timings.json` 同时包含 `planning.*` 子区间：来源解析、数据库初始化、查询树、逻辑绑定/优化、物理构造/准备、分区/Stage 展开、片段复制/编码和 AQE 模板复核。沿同步编译调用借用当前 Query 的既有 sink，返回或异常时恢复线程上下文；不传播到 Worker 或运行时 AQE。每个同名区间是一轮调用，次数由区间数得到；父区间包含子区间，不能把编码和物化、Stage 展开和编码直接相加。无当前启用的 trace 时不读阶段时钟、不分配区间；没有第二个开关或独立汇总文件。共享规划实例接入后，既有 `planning.database_init` 名称仍记录整个 NativePlanningSession 的请求准备（配置核对和独立 Connection），不再代表每请求创建数据库；服务实例创建在启动阶段，不计入 SQL 请求。比较前后须按这个阶段实际工作解释。类型分析 RPC 等待仍包含其请求准备和 Binder 工作，不能直接等同实例创建时间。这些观测不改变 DuckDB 2.0.0 的 `Planner::CreatePlan`/`Optimize`、片段绑定或校验顺序。

所有区间为含子阶段的墙钟视图，PG、Gateway、master 和 Worker 的嵌套或并发时间不能相加。观测开销、缺失记录和 dropped spans 都须报告；没有可靠时钟映射时不能跨物理主机推导同步关键路径。`complete` 只表示所收集边界与组件记录覆盖，不表示 CPU 归因或跨机时钟已校准。

实现依据为固定 PostgreSQL 17.4 的 `PostgresMain`/`ReadCommand`、`internal_flush`、`EmitErrorReport` 和 `proc_exit_prepare`，以及 `portals.sql`、libpq pipeline 的 prepared/pipeline_abort 协议样例。新增协议观测 ABI 1 与原 Portal engine ABI 2 分离，仅观察已有状态，不改变 PG 的执行、事务恢复或输出语义；回调不使用 PG 分配和错误机制，保留 errno。该依据是源码审查，不声称运行过上游回归。完整性验收使用 `run_tests.py --tests pg_resident --case trace-contract`，在显式开启 trace 时检查成功、解析/执行错误、取消、超时、断连、Prepared/Portal 和最终汇总；默认关闭验证使用独立小查询场景，不以两组不同场景推算性能开销。

2026-11-03 最终小规模验收：远端 `172.18.128.194` 使用专用 2 CPU / 8 GiB 容器、双 Worker、本机回环控制连接及 PG Unix socket，其他依赖只读挂载；未运行 TPC-DS 性能回归。关闭时 duplicate-labels 通过；开启时 trace-contract 的 25 个分布式 Query、162 个协议请求闭合，151 succeeded、4 terminated、4 failed、2 cancelled、1 disconnected，统一汇总无缺失项。`runs/trace-complete-remote-20261103/trace-verification.json` 保存开关、Worker 区间、资源和最终覆盖证据，容器已退出。该验收证明所列小场景，不证明进程强杀后的记录完整性、跨主机时钟同步或观测开销大小。源码快照基于 `6039b837` 加当前未提交改动，归档 SHA-256 见同目录 `source-manifest.json`。本地 Gateway、Worker、开关计时与模块边界通过，汇总 8 项和 runner 39 项通过；上游 PG 回归未运行。

以下旧计量命令仅分析已有输出，不启动测试或准备环境；目录须符合各脚本输入合同：

```sh
python3 scripts/summarize_query_cycles.py RUN_DIRECTORY
python3 scripts/summarize_worker_intervals.py RUN_DIRECTORY
python3 scripts/summarize_sql_breakdown.py RUN_DIRECTORY
```

`summary` 只反映捕获到的任务与区间；缺失或失败查询不能产生完整覆盖声明。保留未知桶与并发重叠，不能为了让百分比合计漂亮而把无法归属的时间分摊给某个组件。

## 表提交、存储与 profiler

内部表和外部格式的提交成本与分布式查询成本分开。`commit-timings.json` 等诊断须结合当前调用范围判断，提交响应丢失时以对应持久事务合同核对状态，不以计时文件有无推断成功或授权重试。表提交恢复与 master 查询重启不同。

HDFS/S3 请求计数要区分 fixture、来源扫描、发布和结果校验；进程 CPU、响应字节、存储对象大小及逻辑读取量不是同一指标。mock 观测验证请求组织，不能证明真实集群容量、延迟或吞吐。

DuckDB profile 必须说明采集的是哪条原生语句、是否包含输入绑定、验证/COPY 和输出，不能把部分算子时间当成整条查询。旧脚本按 `.selected` 文件采集或汇总的流程不适用于当前内存查询状态；有脚本或环境变量不等于普通 Worker 路径已支持完整采集。需要新增正常路径的 profile 能力时先明确实现和输入合同，不沿用旧恢复目录假设。

## 报告与结论

按问题报告实际制品、环境、输入、资源、正确性、计时范围、样本与未知项；需要对外复核时再提供适当附件格式，不强制为每轮内部实验制作 HTML、归档所有日志或新增长期工作项。可复用的性能方法留在本文，实际采用的设计结论归其责任文档；失败和未测范围不能写成通过。

<a id="shuffle-storage-comparison"></a>
## 物化 Shuffle 存储对照

通过统一入口运行固定对照，不直接启动测试可执行文件：

```sh
python3 scripts/run_tests.py --tests shuffle_materialization --list
python3 scripts/run_tests.py --tests shuffle_materialization --jobs 1 --build-jobs 3
```

该入口使用固定 32768 行的 NULL/重复值数据，分别覆盖 8 桶窄行、128 桶窄行及 128 桶宽行倾斜。每个场景分别对 immediate/partitioned 编码路径按 Direct→Consolidated、Consolidated→Direct 两轮运行，共 24 个样本，每个样本是全新子进程，使用 2 线程/256000000 字节 DuckDB 预算；测试在本次 CTest 中串行，不能排除其他 checkout/应用干扰。它验证结果行袋、每桶 Hash 路由和同一编码路径内 Direct/Consolidated 的完整 payload 摘要一致，不同编码路径可能产生不同 row group 和压缩文件字节，以行袋/路由验证等价；不要求其摘要相等，不设时间阈值或性能胜负断言。

每个样本输出 `sample.json`，`buffering` 区分编码路径、`mode` 区分存储布局：`write_seconds` 包含来源读取、本地计算、Parquet 写出及本地结果验收；`publication_seconds` 包含布局选择/合并、摘要和对象登记；`fetch_seconds` 是回环网络逐块下载及摘要核验；`scan_seconds` 是下载后完整扫描。来源生成、服务启动、最后的袋/分桶正确性检查不在四个阶段内，不能把它们之和称为用户 SQL 请求延迟。进程 CPU 覆盖四阶段之间的完整区间，峰值 RSS 还包含来源生成；`ru_inblock/ru_oublock` 保留平台原始计数，不换算为物理读写字节。

`consolidation_copy_bytes` 是合并循环实际复制的 payload 字节；Consolidated 为一份输出大小，Direct 为零，不代表缓存、Parquet spill、文件系统或网络的总 IO。`physical_output_files` 只统计生产端最终数据文件，排除 manifest、来源和消费者暂存文件。夹具及测量保留在输出打印的私有临时目录，失败样本同样保留；它们不是默认冷缓存样本，也不验证真实多机及容量。比较结果需连同固定源码/制品、主机负载、原始样本和注册报告一起解释；两轮样本只作诊断，不产生稳定百分比收益结论。

三机部署验收可复用同一个 `shuffle_materialization` 注册入口，设置 `CSPARK_TEST_SHUFFLE_WORKERS=host1:port,host2:port,host3:port` 和三台 Worker 以相同绝对路径挂载的 `CSPARK_TEST_SHUFFLE_SHARED_ROOT`，仍通过 `run_tests.py --tests shuffle_materialization` 执行。参数只接受三个不同主机上的专用空闲 Worker；未设置时保留原本机对照。附加场景仅执行原生重复/NULL Join 和空输入 Join，与单机 DuckDB 做完整行袋比较，要求三机均参与、无重试、有 Exchange 字节且结束后无活跃 Attempt，并保留 `external-cluster/cluster-summary.json`。先分别启动 immediate、partitioned 的同资源 Worker 组，再按组运行；这是一轮部署正确性验收，不是吞吐或稳定性能排名。

## 调度控制面规模 fixture

`scheduler_scale`使用真实TaskSchedulerImpl、FIFO、ClusterRegistry和NetworkSchedulerBackend，轻量NetworkServer测试端只解码请求并返回合成结果。默认在本机执行64/512任务、1/8查询；不运行DuckDB、传输结果文件或验证SQL数据面。它验证选中数和清理后的预留均正确，并记录任务吞吐、从各Query提交到选中的p50/p95、进程CPU、进程累计峰值RSS及控制步骤数。延迟包含积压等待，吞吐不包含最终关闭清理；CPU同样截止全部选中，RSS峰值可能来自前一组，不可当作单组增量内存。

统一入口先执行`python3 scripts/run_tests.py --list --tests scheduler_scale`，再按runner指南选择准备和运行参数。默认运行是自包含检查，不能当作跨机器成绩。跨机模式通过`CSPARK_SCHEDULER_SCALE_ENDPOINT`指定**本次独占测试端**，`CSPARK_SCHEDULER_SCALE_REPORT`指定新的JSONL结果路径；固定执行1024/10000任务、1/8查询、各3轮。不能指向生产Worker：测试端使用专有合成输出，没有真实SQL结果。

专用端由已通过runner构建的`scheduler_scale_test --fixture-worker HOST:PORT NEW_DIRECTORY`启动，按隔离部署规则设置容器CPU/内存/PID限制，只读挂载匹配制品及依赖，使用独立目录和端口。停止只针对本次拥有的进程或容器，保留结果和环境记录。使用远端模式运行测试仍经`python3 scripts/run_tests.py --tests scheduler_scale`，不直接执行benchmark分支绕过runner。

单独设置`CSPARK_SCHEDULER_SCALE_DIAGNOSTIC=1`时，只运行一组10000任务/8查询，用保持原裁决语义的hook包装计数placement调用和TaskSet placement墙钟时间；逐Task前序证明已移除，不再输出前序身份计数。该额外诊断组与普通3轮成绩分别报告，不混用带计量和未计量的时间。

此fixture使用兼容Worker的状态读取路径，不包含主动状态通知批处理、PG规划、DAG多Stage、结果文件验收或物理万节点。它能帮助识别任务积压、多Query的TaskSet资源供给、同步RPC及有界工作池的控制面成本；不能外推为业务SQL吞吐或集群容量。共享机器上的资源上限也不提供CPU独占，必须随结果记录背景负载。

## 已有分区下的初始 Join 选择对照

`native_join_choice_audit` 是受控诊断入口，通过统一 runner 先 `--list`、再 `--prepare-only` 和执行同名 `--tests`。它使用现有常驻 master 服务和真实 WorkerRegistration 默认注册循环（默认 60 秒成员租约），不是短租约故障夹具；单机双 Worker、三桶和固定生成的实际 Parquet 来源；既有布局来自前置真实 Hash Join，不假设文件天然分桶。固定 LP 连接顺序及 build/probe 顺序，启用 Hash 分区利用，关闭 AQE 和 Exchange 复用；两组只切换 Auto 与强制 Shuffle，保留默认广播阈值。

四表链为 `(大表 l JOIN 大表 r) JOIN 小表 s JOIN 大表 t`，保留最终输入字段，避免列裁剪把大来源意外变成小候选。实际页脚大小必须满足大小侧前提，否则诊断失败；不通过伪造来源统计、修改超时或缩小原有测试获得通过。结果逐轮与独立 DuckDB oracle 比较，耗时不设胜负断言。

来源准备、编译和执行分别计量；两组预先编译，常驻服务仅交付同一已选计划，执行计时从提交到结果下载，包含同样的服务/调度/消费开销。先各执行一次预热，再按 Auto/Shuffle、Shuffle/Auto、Auto/Shuffle 记录三组样本，不清 page cache，不称为冷盘。每轮读取 Worker 计数前先等待本夹具的任务退出，另保留 Coordinator Attempt 历史及 FetchFailed/失败数量，发现补算仍保留整轮，不把它当作无故障的纯策略时延。Worker 报告资源配置、逻辑来源/Exchange 读取量和完成 Attempt 数；逻辑字节包含缓存命中，不能作为网络带宽结果。没有进程 RSS 采样或多机环境时，不推导内存安全、物理网络代价或普遍性能结论。

另以同一真实压缩来源只切换 `data_bytes_known`，做完整页脚统计与仅行数统计的规划对照，不执行这组反事实统计查询。估计口径归[统计参考](../reference/optimizer-statistics.md#广播判断的字节口径)。

成功后在当前 checkout 的 `runs/join-choice-audit/` 保留小型 `report.json`、来源行数/大小/摘要、逐节点估计/选择、两组编码计划、oracle SQL、owned Query、原始样本、逐轮事件日志和 Coordinator 计时；生成数据及 Worker 临时目录按夹具退出清理。证据目录以进程及单调时钟区分，不覆盖已有记录；失败时保留现场，不将半份报告当作通过。runner 的通过只证明条件/结果断言成立，性能结论需读取原始样本并考虑回环、缓存和背景负载。
