# 性能计量与诊断方法

源码核对：2026-10-29，`e326dd4`。本文说明当前查询、Worker 和 AQE 观测的范围及比较方法，不保存实验成绩、旧制品通过数或一次性输出目录。部署与优化开关见[使用手册](../guides/README.md)，测试准备与执行统一遵循[测试入口](runner.md)。

## 测量前固定条件

先确定要回答的问题：SQL 请求延迟、编译时间、Worker 执行、输入传输、调度等待或原生表提交分别计量。固定源码/制品、依赖、查询、来源类型、数据摘要、并行度、资源预算与配置；缺失信息标未知，不用近似值补成“相同环境”。

比较前检查结果正确性：无序结果按袋比较，有 ORDER BY 的结果按序列比较，NULL、重复、类型和精度按已采用合同检查。失败、超时、拒绝及结果不同分别报告，不能删除困难查询或改写 SQL 后声称同一基线通过。

端点数不是物理节点数。记录实际主机、CPU/内存限制、控制进程与 Worker 布局，核对两边真正使用的读取路径。本地副本、Coordinator 传送来源、共享文件、S3/HDFS 直读不是同一种数据通路，文件内容相同不代表 I/O 条件相同。

区分服务启动、首次查询与预热执行。未清 page cache 的首次执行不叫冷盘；保留多轮原始样本并说明执行顺序、缓存与背景负载。CPU、DuckDB buffer 预算、JVM heap、容器上限和进程 RSS 含义不同，不能混为相同资源配额。

测试环境准备和测试运行必须通过 `scripts/run_tests.py`；`--list` 只核对源码选择，不是实际注册或测试通过。当前统一入口没有通用性能 suite，不能凭旧实验脚本制造一个已支持的性能入口；需要自动运行新的基准场景时，先在统一入口补齐相应准备、隔离和选择路径。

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

### 遗留字段名与当前实际动作

字段保留不表示旧机制仍在运行。普通 TaskSet 路径的 `task_request_save` 当前对应 RemoteTask 编解码及不可变内存快照；`result_checkpoint` 对应内存请求和选中结果校验。它们不是保存 `.remote/.selected` 文件或 fsync 的证明。

`checkpoint_read/write/file_sync/directory_sync` 等名字仍可出现在稳定计时枚举中；是否有调用须按当前正常路径的计数和源码判断，不能从字段存在推导磁盘开销。保留在源码中的历史恢复工具也不代表已进入当前查询执行链。

<a id="aqe-activation-trace-and-metrics"></a>
## AQE 观测与内存修订

master 设置 `CSPARK_AQE_TELEMETRY=1` 时收集有界阶段计时，尽力导出 `aqe-trace.json` 与 `aqe-metrics.prom`。默认关闭；trace 采用查询局部单调时钟，不是跨机器同步 trace。阶段调用数不是成功激活数，error 与缺失记录分别判断，父子 inclusive 时间不能相加。

`CSPARK_AQE_TELEMETRY_DIR` 可指定独立本地诊断根，按查询目录导出，避免查询 release 后只剩临时目录。输出位置不转移任何执行或数据所有权，也没有自动保留期限服务；导出失败不改变查询结果。`CSPARK_AQE_DIAGNOSTICS` 与 `CSPARK_AQE_DIAGNOSTICS_DIR` 控制独立候选/核验诊断，具体开关语义由当前源码维护。

<a id="aqe-decision-record-timing"></a>
### 当前 record 阶段的含义

正常 Coordinator 使用 `AdaptivePlanState`，候选经图、生产者和物化证明核验后，在内存编码/独立解码并安装。`record_proofs` / `ProofValidation` 计量当前候选的内存校验及编码，不再计量历史 Manifest 复制；父子计时仍不能相加。`record_plan_encode` 等阶段可能仍测量编码和校验，但没有旧持久修订链、落盘后接管或 fsync 的前提。

旧 `record_write/publish/previous_digest` 等字段即使仍在 telemetry 名称表中，也不表示正常路径会写磁盘修订。分析时先看有效调用和实际调用点，不能套用旧 AdaptivePlanWriter 的磁盘阶段解释当前内存状态。诊断从来不能授权恢复；master 退出后未完成查询失败。

### 开关对照

`coordinator-serve --aqe on|off` 只选择新查询策略，子策略独立配置，见[开关手册](../guides/deployment/cluster.md#优化开关使用手册)。总开关 off 不关闭类型、完整输入、输出验收和运行中重试，也不创建任何旧查询恢复上下文。

on/off 使用相同制品、数据、拓扑和 telemetry 配置；同时比较请求延迟、任务数、Worker 工作和 AQE 成本。关闭 AQE 可能增加任务，不能把 AQE 阶段耗时直接当作预计收益。一组先 on 后 off 的样本只是诊断，不能作为稳定性能结论。

## 细分查询时间的可选观测

`CSPARK_WORKER_INTERVAL_TRACE=1` 提供 Worker 单机尝试区间，`CSPARK_QUERY_INTERVAL_TRACE=1` 辅助关联 PG、Gateway、master 与请求区间。观测开销、缺失记录和 dropped spans 都须报告；没有可靠时钟映射时不能跨物理主机直接合并纳秒区间。

PG 的 Portal/编译阶段、Gateway RPC/取批和 master 控制阶段是嵌套视图，不是可直接相加的 SQL 分解。Worker 执行还含局部规划、I/O、输出和校验；请求时间减去某个阶段不自动等于网络、PG 规划或调度开销。

以下命令仅分析已有输出，不启动测试或准备环境；目录须符合各脚本输入合同：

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

三机部署验收可复用同一个 `shuffle_materialization` 注册入口，设置 `CSPARK_TEST_SHUFFLE_WORKERS=host1:port,host2:port,host3:port` 和三台 Worker 以相同绝对路径挂载的 `CSPARK_TEST_SHUFFLE_SHARED_ROOT`，仍通过 `run_tests.py --tests shuffle_materialization` 执行。参数只接受三个不同主机上的专用空闲 Worker；未设置时保留原本机对照。附加场景仅执行原生重复/NULL Join 和空输入 Join，与单机 DuckDB 做完整行袋比较，要求三机均参与、无重试、有 Exchange 字节且结束后无活跃 Attempt，并保留 `external-cluster/cluster-summary.json`。先分别启动 immediate、partitioned 的同资源 Worker 组，再按组运行；这是一轮部署正确性验收，不是吞吐或稳定性能排名。 旧 LocalPlan 值型部分和聚合场景已删除，不再保留其三机两阶段、3＋6 Task 的特定验收；聚合结果与 NULL／空输入、原生聚合状态由 `typed_execution` 和 `native_physical_pipeline` 的当前路径检查，不将这些本地证据解释为该旧三机拓扑仍受验收。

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
