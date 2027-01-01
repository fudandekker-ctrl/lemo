# 性能计量与诊断方法

RPC 追踪源码核对：2026-11-03。本文说明当前查询、Worker 和 AQE 观测的范围及比较方法，不保存实验成绩、旧制品通过数或一次性输出目录。部署与优化开关见[使用手册](../guides/README.md)，测试准备与执行统一遵循[测试入口](runner.md)。

## 测量前固定条件

先确定要回答的问题：SQL 请求延迟、编译时间、Worker 执行、输入传输、调度等待或原生表提交分别计量。固定源码/制品、依赖、查询、来源类型、数据摘要、并行度、资源预算与配置；缺失信息标未知，不用近似值补成“相同环境”。

比较前检查结果正确性：无序结果按袋比较，有 ORDER BY 的结果按序列比较，NULL、重复、类型和精度按已采用合同检查。失败、超时、拒绝及结果不同分别报告，不能删除困难查询或改写 SQL 后声称同一基线通过。

端点数不是物理节点数。记录实际主机、CPU/内存限制、控制进程与 Worker 布局，核对两边真正使用的读取路径。本地副本、Coordinator 传送来源、共享文件、S3/HDFS 直读不是同一种数据通路，文件内容相同不代表 I/O 条件相同。

区分服务启动、首次查询与预热执行。未清 page cache 的首次执行不叫冷盘；保留多轮原始样本并说明执行顺序、缓存与背景负载。CPU、DuckDB buffer 预算、JVM heap、容器上限和进程 RSS 含义不同，不能混为相同资源配额。

本地测试由 `scripts/run_tests.py` 统一准备和执行。远端打包测试遵循[三阶段流程](runner.md#nightly-测试与显式归档)。`--list` 只预览源码选择，不能证明实际注册或测试通过。当前统一入口没有通用性能 suite，新增自动化基准场景需在对应入口补齐准备、隔离和选择路径。

## Nightly 性能对比

先核对部署目录的 `nightly-config.json`。`main_commit` 取自安装时当前 checkout 的 HEAD，`source_sha256` 来自所用基础包的源码快照。复用包或有本地改动时，应结合包的 `source-manifest.json` 和构建配置确认实际制品。对照时还要核对数据、SQL 清单、Worker 布局、资源分配和轮次。

完整 Nightly 的 `Lemo / Spark` 是耗时比。例如 1.25× 表示 Lemo 用时比 Spark 多 25%。集合比值用两边的合计秒数相除，不能对逐条比值取平均。合计包含失败尝试，先按[报告口径](runner.md#nightly-报告固定格式与计数口径)检查失败及比较状态。

[双引擎分批模式](runner.md#nightly-测试与显式归档)先跑完 Lemo，再运行 Spark。每条 SQL 的计时不含服务交接，报告的首尾总时长包含交接。后运行的引擎可能受前一批文件缓存影响，只在同一执行顺序和资源配置下比较。

逐条性能表要求双方正式轮全部成功且双引擎比较一致，才会从“仅尝试耗时”变为“可比”或“共享环境参考”。该判断没有检查两边的 oracle 结果，仍需单独核对。共享环境耗时只供参考。需要独占对照时，在安装阶段申请 `--nightly-exclusive`，并检查实际资源分配与背景负载。历史 Spark 单轮对照和开启采样的 trace 应分别说明采样条件，不据此推断同期性能变化。

## DuckDB 初始化的独立计量

`LEMO_INIT_DUCKDB_ROOT=/已校验的固定依赖目录 python3 scripts/run_tests.py --tests duckdb_initialization` 只编译并运行独立 C++ 小程序，不构建 lemo、不启动集群。可用同一选择加 `--list` 预览。依赖只读且核对既有来源摘要。普通 `DuckDB(nullptr, &config)` 与 `DuckDB::CreateEmpty(&config)` 使用同一库和配置，分别测默认配置及关闭外部访问/扩展自动加载与安装的规划限制配置；保留其他默认选项。每种配置各测十对、逐对交换顺序，不另做预热，保留首样本与全部原始值。计时拆为配置、实例及 Connection 创建，查询可用性检查和销毁不计入；不按耗时设通过阈值。报告仅证明当前平台的局部初始化开销，不等同完整规划、异常路径或生产性能验收。该入口须按名称显式选择，不随默认回归执行。

## 跨机调度计量

共享 TaskSet 调度的显式跨机入口为 [scheduler_remote](runner.md#显式跨机-taskset-验证)。先做只读容量检查，再使用独立容器、固定 CPU/内存上限和动态端口；构建与测试继续由统一 runner 接管。固定 Worker 数，通过增加 Task 数和并发查询数观察 pending 状态、派发等待、master CPU 与内存；不能从这种实验推导 Worker 数增长时的复杂度。

固定一行来源、逐 Task 计算和最终结果袋验证用于隔离大数据扫描成本。ready-to-reserve 等待包含 FIFO/容量等待；端到端批次墙钟还含轮询、真实 Worker 计算、结果收集和查询清理，不等同纯调度时间。资源受限且背景业务仍运行，报告必须保留 CPU 配额、主机负载、样本顺序及预热边界。单轮观测只用于定位风险，未做同条件基线对照时不报告优化倍数。

## SQL 请求、编译与结果消费

PG 客户端的一次请求可包含绑定、规划、提交、等待及取回结果；首次 Execute 与后续 Portal fetch 的时间分别记录。Bind/Describe 不提交任务。CLI 启动、独立 oracle 和结果比较若处于计时之外，必须明确写出。

任务内 SQL/原生算子的耗时不是请求总耗时。结果已经计算完成但客户端仍在下载或消费时，Coordinator 执行时间不能代替端到端请求时间。query ID、Worker incarnation、任务数与计数快照用于核对是否观测同一次执行，不赋予旧查询续跑资格。

现有 `python3 scripts/run_tests.py --tests pg_optimizer --case money_left_input` 可显式设置 `LEMO_ARCHITECTURE_TIMING=1`，在 `money_left_input` 夹具内附加三条固定小数据 SQL（Join、Join 聚合、嵌套排序）的 PG 请求计时。每条两轮预热、九轮测量，轮转查询顺序；从 query 调用至完整行消费，固定结果检查在计时外，保留失败及全部原始样本于夹具的 `architecture-timing.json`。该选项默认关闭，不改变原 case 断言或 fixture 生命周期；不增加服务编排。 `LEMO_ARCHITECTURE_TIMING_TRACE=1` 仅在该计时调用内保存并开启 PG session trace，退出时恢复原值；样本另存 Unix/monotonic 起止锚点，以对齐已有日志，不把不同进程的未校准时钟直接相减。可用 `LEMO_ARCHITECTURE_TIMING_CASES=join,aggregate_join` 显式选择诊断子集，未知、空或重复项拒绝；默认仍执行全部三条，报告列出实际 SQL，局部成功不能覆盖其他 SQL 的失败。恢复 trace 的次生错误单列，保留原查询异常。前后版本使用相同 helper、SQL、输入摘要及构建配置，跨会话平衡顺序，避免与构建并行测量。它只量小数据端到端请求，不代表大数据吞吐；依赖、其他代码或配置同时变化时仅可报告整体版本差异，不能全部归因于边界整理。

**参数变化对照。** 同一入口单独选择 `LEMO_ARCHITECTURE_TIMING_CASES=parameter_generic` 或 `parameter_custom`，分别强制 PG 的 generic 或 custom 计划。每条 PREPARE 执行 22 次，用 `pg_prepared_statements` 验证所选模式。只计 SQL EXECUTE 到完整取数，排除 PREPARE、SET、计数读取、结果校验与清理。此模式使用固定预期，不与 `LEMO_ARCHITECTURE_TIMING_DUCKDB=1` 组合。

单表过滤和三表连接分组各有 2 轮预热及 9 轮测量。每轮把重复使用的金额上限 10 或 20（hot）与一个首次使用的上限（fresh）配对。夹具金额为 ID 的十倍，同一对选中相同行，扫描按行袋核验，分组按顺序核验。两种形状轮流先执行，同一行数下交替 hot 和 fresh 的先后。每条样本保存实际 SQL 和预期行。使用 `LEMO_MASTER_READ_PLAN_REUSE_ENABLED=0` 可关闭 [Master 单阶段只读复用](../reference/spark-aqe.md#单阶段只读定义的重新绑定)。追踪轮按请求 ID 关联 Master 的 `query_state` 和同一 `trace_parent` 下的 `bound_result_reused`，实际规则执行看 `rule_executor_timing`。PG 计划选择、Master 复用和片段复用分别统计。普通计时关闭追踪。这组小数据对照不覆盖选择率剧变或多客户端争用。

分层诊断可显式选用 `LEMO_ARCHITECTURE_TIMING_CASES=scan,filter,aggregate,plain_join,join,aggregate_join,multi_join`。其中 scan 和 plain_join 在计时外按多重集校验，保留原始顺序。join 包含排序，multi_join 用三份关系输入和全局聚合。对照组可用 `LEMO_ARCHITECTURE_TIMING_DUCKDB=1` 在同一夹具内交替执行嵌入式 DuckDB 并取完结果。该选项要求关闭会话追踪和 Worker 任务活动采集。

开启 trace 后，Master 的 `query_execution.analysis`、`query_execution.optimizer` 和 `query_execution.physical_plan` 分别记录按依赖顺序读取惰性计划的区间，含缓存命中。`query_execution.optimize` 包含分析和优化，`query_execution.prepare` 记录随后读取准备计划的区间。Worker 的 `native_region.restore` 包含逐节点的 `native_region.connection`，`native_plan.submit` 只覆盖 DuckDB Submit 调用，后续 Fetch 仍可能执行计算。嵌套区间不可相加，多任务累计时间不代表关键路径。macOS 详细 trace 会额外解析调用栈符号，延迟基线使用关闭 trace 的独立样本。

在上述 PG 夹具开启 trace 时，每次完整消费结果后在计时外读取 `SHOW lemo.session_last_query_id`。服务日志关闭后，`architecture-execution.json` 按请求关联 Master 选中的 Attempt、Worker 的 `fragment_execution_timing` 和同一 `trace_parent` 的 `native_plan.submit`。在同一 Worker 实例的单调时钟上，对各次 Submit 开始到 `query_end_steady_ns` 的区间取并集，得到 `execution_window_ns`。请求耗时减去该并集得到 `outside_execution_ns`。每个任务自身的绑定早于 Submit，只有与其他任务执行区间重叠的部分会被扣除。区间包含 DuckDB 内部准备、Fetch 以及区间内的输出回调，差值含 trace 成本，不能当作纯计算或无追踪框架耗时。按轮次核对 Stage 起止与选中数量，再核对 Worker 任务身份和片段集合。跨实例、重试、缺失或歧义记录标记为 `unavailable`，不填估算值。无法确定受影响请求的日志损坏会使该批分解不可用，原始计时仍保留。

同一批有效样本另给出 `post_submit_window_ns` 和 `outside_post_submit_ns`。前者逐任务改用 `native_plan.submit` 计时结束到片段查询结束的区间，重新取并集；相同端点贡献零时长。后者为完整请求减去该并集。两种窗口外时间之差只包含未与其他任务后续执行重叠的 Submit 时间，不能直接累加各任务提交耗时。DuckDB 2.0.0 的 `ResultStreamBase::FetchUnitInternal` 可驱动任务执行或等待，提交与取数也可能同后台计算重叠。两种口径用于判断计量边界的影响，均不直接代表纯 SQL 计算。

为区分输出回调与 DuckDB 取数，同步原生查询在 trace 开启且完整读到 EOF 后记录一条 `native_fetch_timing`。它按同一 `trace_parent` 汇总各次 `QueryResultStream::Fetch` 墙钟，含末次空取数，排除两次调用之间的消费、取消检查与结果处理。每个选中任务的 `fetch_calls` 必须等于非空批次数加一。仅当任务的提交返回至片段查询结束区间互不重叠时，报告才将各任务的取数时间相加得到 `fetch_window_ns`，并给出请求总调用数 `fetch_calls` 和完整请求减去取数时间的 `outside_fetch_ns`。区间重叠时，累计值不足以还原并集。此时或关联汇总缺失、重复、计数或耗时不合法时，单列 `fetch_unavailable`，保留可核实的原窗口。Fetch 仍包含等待和可能由 DuckDB 触发的写出，后台执行也可能发生在 Fetch 之外。三种口径仅用于衡量窗口选择的影响。

为减少把 Submit 准备、取数等待和输出时间算入 SQL 计算的偏差，开启 trace 时还记录 DuckDB 的任务活动。Worker 在片段绑定末尾向当前连接临时注册 `ClientContextState`，在查询结束或异常退出时撤销。依据 DuckDB 2.0.0 的 `src/parallel/{executor_task,task_executor,task_notifier}.cpp` 和 `test/api/test_lifecycle_hooks.cpp`，按线程配对 `OnTaskStart` 与 `OnTaskStop`，允许嵌套。每个线程扣掉自己进入 Worker 的 `append` 回调的时间，再对所有线程的活动区间取并集，其他线程仍在执行时继续计时。

`fragment_execution_timing` 只保存活动并集时长、任务启动次数及首次启动与末次停止的单调时钟读数。仅当所有选中片段都有完整记录、各自首尾在 Submit 开始至查询结束内且片段间任务首尾区间互不重叠时，才汇总请求的 `duckdb_task_active_ns` 和 `duckdb_task_starts`，用完整请求减去并集得到 `outside_duckdb_tasks_ns`。已有请求关联有效但任务活动不可核实时单列 `duckdb_activity_unavailable`，不影响其他窗口。此口径仍包含任务内部的 I/O、等待和调度，无法覆盖未通知此连接的工作，也受追踪本身影响。不可当作纯 SQL CPU 时间或与其他窗口直接相加。

完整 trace 还在 `fragment_execution_timing` 中记录同一连接最外层任务数从零重新变为正之前的空档。每段从最后一个任务停止至下一个启动，不含首次启动前和末次停止后。总时长为 `duckdb_between_tasks_ns`，最长一段的单调时钟起点和时长为 `duckdb_longest_gap_begin_ns` 和 `duckdb_longest_gap_ns`，并列取最早一段，没有正长度空档时两者为零。任务内进入 append 会暂停原活动计时，不结束任务。任务之间的 append 可能落入空档。缺少完整回调时不输出活动明细。

如有扫描会话计数，在最长空档两端取差，`gap_range_requests`、`gap_status_requests` 表示期间计数新增的请求，`gap_range_bytes` 为新增的范围读取字节，`gap_range_read_counter_ns` 是底层读取耗时计数的增量。并发请求可以跨越边界，计数独立读取，不能将差值视作空档中的 I/O 墙钟。按同一 Worker 和唯一 trace_parent 对齐 `native_fetch_timing`，`longest_fetch_call` 从 1 开始并包含 EOF，`longest_fetch_begin_ns` 和 `longest_fetch_ns` 给出最长 Fetch 区间。DuckDB 2.0.0 的 QueryResultStream::Fetch 可以驱动任务或等待结果，空档与 Fetch、扫描、其他连接重合不能单独证明调度等待。

Master 成功结果路径中，`result.complete_adaptive` 包含最终交付与 `result.advance_final_plan`，后者通过执行查询 ID 关联规划线程。`result.release_action` 从结果动作成功返回后开始，覆盖动作和工厂局部变量退出作用域，不能等同于最终资源销毁。`result.finish_read` 包含读作用域结束，`read_scope.finish_lock` 计量取锁，`read_scope.save_finish` 计量保存。`planning_heap_shutdown` 仅对新建的私有规划堆在退出后按捕获的 trace_parent 发出，记录同一单调时钟下的关闭和最终显式回收起止及回收前对象数。共享堆、分配触发的回收和其他显式收集不在此记录中。先核实区间包含关系，再归因耗时，不能叠加嵌套区间。

在常驻 PG 夹具中，可用下列命令单独采集 Worker 任务活动，避免详细追踪的 RPC 记录和调用栈符号化开销。保持同一构建和输入，另跑关闭该开关的完整请求，交替顺序核对观测扰动。

```bash
LEMO_ARCHITECTURE_TIMING=1 LEMO_ARCHITECTURE_TIMING_TRACE=0 LEMO_QUERY_TRACE_ENABLED=0 LEMO_WORKER_TASK_ACTIVITY_ENABLED=1 \
  python3 scripts/run_tests.py --tests pg_optimizer --case money_left_input
```

所有计时模式都保存 PG 会话追踪设置并在退出时恢复。除显式请求完整追踪外，无探针对照、轻量模式和 DuckDB 对照都临时关闭 PG 会话追踪，避免继承已有会话设置。进程级追踪独立控制后台清理等 RPC 的记录，性能对照两侧都应关闭 `LEMO_QUERY_TRACE_ENABLED`。轻量模式完整取数后在计时外读取请求 ID。报告以 `worker_activity_only` 标明模式。用 Master 选中的 Attempt 与 Worker 的 `candidate_output_published` 核对轮次和实例，再按执行身份关联 `worker_task_activity`。只验证活动首尾落在对应片段的查询区间内，沿用单 Worker、活动区间互不重叠等条件。身份不匹配、记录缺失或重复时给出 `unavailable`，不推算 Submit 和 Fetch 窗口。若同时指定 `LEMO_ARCHITECTURE_TIMING_TRACE=1`，本次测量使用完整追踪并复用同一观察器。任务活动仍受回调和日志开销影响。

排序 Join 的 Range 采样可按同一请求的 trace ID 核对。`spark_read.range_partitioning` 从构造 RangePartitioner 到生成分区边界，含采样 Job 和可能的重采样。`spark_read.range_sample_read` 从 Job 返回并检查交付物后开始，到该次本地读取器释放为止。其中 `preparation_reader.acquire` 覆盖[借用实例](../reference/rdd-core.md#preparation-job-artifact-lifetime)，未命中才嵌套 `preparation_reader.database`（实例构造）。`preparation_reader.connect`、`preparation_reader.parquet_query`、`preparation_reader.close` 分别测连接创建、同步 Parquet 查询和关闭连接、撤销授权及归池检查。未归池实例在成员析构时销毁，该销毁只计入外层回读。`spark_read.range_sample_consume` 覆盖类型核对、Fetch 和样本收集。配置、路径授权、查询结果对象析构及计时记录等开销未单列。子查询也使用同一读取器，统计 Range 时只取回读区间内的事件。

### 本地 TPC-DS 完整请求对照

按[本地 TPC-DS 功能观测](runner.md#本地-tpc-ds-功能观测)准备固定输入。用同一份 SF 0.01 数据、相同 SQL 顺序和执行配置对照两个版本。记录各轮主程序、PG 模块、脚本和数据清单的摘要，逐条核对 SQL 摘要。下例测量完整清单，运行前确认没有设置查询子集、额外优化规则或诊断超时。

```bash
LEMO_TPCDS_REQUIRE_MATCH=1 LEMO_TPCDS_TELEMETRY=0 LEMO_TPCDS_AQE=on \
  python3 scripts/run_tests.py --build-type Release --tests pg_resident_tpcds_local
```

[观测脚本](../../scripts/tpcds_baseline.py)先执行参考查询和独立编译探测，再用同一 PG 会话发送原始 SQL。`queries[].request_seconds` 从发送前计到收齐结果，包含请求自身的规划、执行与返回。参考查询、编译探测、结果比较和环境准备均在区间外。先前的读取可能影响缓存，因此该值不代表冷启动延迟。

1. **比较整组耗时。** 先验证每轮 99 条都通过严格对照，再逐轮求和，报告各轮总耗时和总耗时的中位数。逐条中位数之和回答的是另一个问题。固定对照组时，按基线预先选定慢查询并保留相同 ID。按实际命中分组的结果只用于解释机制。
2. **检查波动。** 交替版本顺序，记录共享主机负载。前后对照若出现反转，同时检查未命中组的变化。不同轮次重复使用同一份样本时标出重叠，避免将其计为独立复测。
3. **定位重复工作。** 另开 `LEMO_TPCDS_TELEMETRY=1` 的诊断轮。按 `request_begin_unix_ns`、`request_end_unix_ns` 和追踪上下文匹配真实请求，排除独立编译和辅助 EXPLAIN。用前端类型准备、Master 编译及 Worker 任务记录定位原因。嵌套 RPC 和并行任务不能直接求和换算为请求收益，调用数相同也不能证明输入、权限或快照相同。

## HDFS SELECT 结果写出对比

显式入口与配置见[runner](runner.md#hdfs-select-结果写出性能对比)。同一 Release 制品只切换本地封存后 WebHDFS 上传与原生 HDFS 直写，两套计算实例使用相同数据、SQL、资源和读取后端；一次只运行一条查询。记录 Shuffle 输出内存配置，不能把禁用内存存储的磁盘路径结果外推为所有默认配置收益。热缓存预热和交替顺序固定，不清共享缓存；单机 NN/DN、同一数据盘及复制数1的观察不外推物理多机。

正式时间从 PG Parse/Bind/Describe/Execute 发出到全部 DataRows 与 CommandComplete，分别记录首行与完整结果；Portal 关闭、正确性校验、数据准备、实例启动和后台清理另计。R0 在首行后暂挂 Portal，检查 HDFS 文件与本地保留副本，再读完结果；包含此探测暂停的 R0 时间不能混入正式结果。正式轮用同一 SQL 的独立生成值做完整行序/NULL/摘要校验；报告每轮、双方中位数、范围、配对方向与样本数，不以最快一次或中位数略优宣布稳定收益。

Worker `/proc/PID/io` 差值是整个进程的调用字节/脏页写入计数，包含其他 Task 文件活动；`rchar` 不等于物理磁盘读字节。预热探测的本地文件与 HDFS 字节仅作为该固定结果体量/路径的证据，不能伪称正式轮逐次文件审计。首行时间包含规划、计算、写出、发布及首次读取，不单独代表写文件耗时。NameNode 的未完成确认到最终关闭间隔属于请求内等待，不与总耗时相加；只有日志和固定源码共同支持时，才把它归因于具体客户端重试。

## Worker 计数与输入传输

`lemo worker-stats HOST:PORT` 提供当前 Worker incarnation、文件服务累计发送字节/文件数和执行次数。不再提供 Worker 内部阶段计时。计数差值要求窗口内没有其他查询干扰；重启、缓存和本地读取都影响解释，传输字节不能等同逻辑输入字节。

<a id="aqe-activation-trace-and-metrics"></a>
<a id="aqe-decision-record-timing"></a>
## RPC 边界追踪

PG session 使用 `SET trace = on` 为后续查询开启追踪，`SET trace = off` / `RESET trace` 关闭，默认关闭；`SET LOCAL trace = on` 遵循 PostgreSQL 的事务提交/回滚恢复规则。不需要重启服务。Frontend 在提交业务 Query/Portal 时捕获采集决定，后续改变 session 设置不追改该查询。异步 helper、Master Query、Worker Task 和后续 RPC 持有各自上下文，并在作用域退出、失败或取消后恢复线程原上下文。不同 session 可并发选择开/关，不使用进程环境变量实现动态配置。`LEMO_QUERY_TRACE_ENABLED=1` 仅保留为非 session 入口及启动诊断的兼容默认值；请求上下文有优先权，服务端不凭环境默认值为未采样请求开启追踪。AQE 策略开关与追踪独立。


会话和 RPC 采样沿用 PostgreSQL 17.4 的 `DefineCustomBoolVariable`、assign hook 与 `SET LOCAL` GUC 栈恢复（`src/backend/utils/misc/guc.c`、`src/test/regress/sql/guc.sql`），以及 gRPC 1.76.0 固定提交的 client/server interceptor metadata 钩子和 end-to-end 测试；未改动依赖库或增加数据消息字段。

原生 AQE Result action 在每次执行时捕获当前 RPC 父上下文。规划线程处理准入、阶段完成、重规划和清理时在回调范围内恢复该上下文，空父上下文明确关闭采集，避免每个计时点重新读取进程默认值。非会话入口已启用追踪但没有父上下文时，由本次执行创建追踪根。工厂重放重新捕获，不将追踪身份写入执行图。会话追踪中的 `spark_read.lower_source_replan` 属于 `stage.prepare` 内的重规划工作，不与外层耗时相加。跨版本对照时应单独报告新增采样产生的开销。

统一 gRPC 拦截器为每次调用记录 CLIENT / SERVER span，包括方法、trace ID、span ID、parent span ID、进程实例身份、墙钟/单调时钟开始时间、单调时钟持续时间及 gRPC 终态。上下文使用 W3C `traceparent` 的 `00`、采集标志 `01` 子集，通过 metadata 传递；客户端仅在当前上下文决定采集时新建或派生 trace；服务端只接受合法且带 `01` 采集位的父上下文，无 metadata 或非法值按关闭处理。它不读取 SQL 或业务正文，也不改变业务消息、deadline、重试或错误分类。

同步调用和 callback 调用在最终状态接收时结束客户端 span；流式 Download 记录整条流，不逐 chunk 记录。服务端从接收 metadata 到调用生命周期释放，包含已有派发队列等待；发送状态与客户端观测可能不同，服务端结束不证明客户端收到响应。调用销毁但没有观察到最终状态时记录 UNKNOWN 和 `status_observed=0`，不猜测成功或取消；同步流异常退出未调用 Finish 也会关闭本地 span。RPC span 只量到调用边界。要区分进程内规划、AQE、输入准备、Task 执行与发布，使用下文各阶段的附加事件。

异步 Task 在接纳时保存提交 RPC 的服务端上下文，完成/失败/取消状态沿现有 `TaskStatusUpdates` 通知。每项更新可附带 `trace_parent`，与 Task/Attempt 身份一起形成 `rpc_task_link`；一批通知可以关联多个查询。通知有自己的 span，不能复用提交 span ID。混合开/关查询的一批通知从已采样项选择父上下文，只为有合法提交 trace 的项建立关联；未采样项不因同批其他查询被采集。上下文缺失、非法或记录丢失不影响状态验收、去重、确认和恢复。同一 master 进程可用 `begin_steady_ns` 计算提交到通知的间隔；该本地时间差包含排队、执行及通知传输，不等同 Worker 纯执行时间。

Master 结果池在每次读取或确认回调内恢复对应 Attempt 请求中的追踪上下文，退出时还原线程原有状态。可沿查询 trace 关联 `FetchTaskResult` 或回退时的 `OutputMetadata`，并结合 `task_result_confirmation_timing` 分析确认开销。采样关闭或父上下文无效时不沿用其他查询的采样决定。事件数量受采样及日志完整性影响，不能直接代表 RPC 次数的变化。

`rpc_span` 和 `rpc_task_link` 复用现有有界异步运行日志出口。常驻服务在运行日志中输出事件，选定 SQL trace 的 runner 按[专项约定](runner.md#选定-sql-的-rpc-trace-诊断)另行采集并生成报告。队列拒收/写入失败通过既有 logging status 计数观察；强杀或日志丢失可能使 trace 不完整。日志接入方按 ID 关联；不承诺自动全局汇总或跨主机时钟同步。持续时间由各进程单调时钟测量，不能跨主机时间戳相减推导精确网络耗时。

`spark_read.request_capture` 单独记录原 `PlanningRequestContext::capture`，包含 call-site 捕获与线程属性快照；不代表纯属性复制耗时。

`call_site.backtrace` 只覆盖原生栈地址采集；`call_site.symbolize_format` 覆盖后续逐帧 `dladdr` 查询、短/长式文本组装和返回值准备，不是符号查询的独占耗时。这两个 trace 区间嵌套于调用它们的请求捕获；不相加到外层墙钟，也不改变无 trace 时的来源采集。

macOS 原生调用来源的正常记录与显式 trace 展示策略见 [RDD 来源参考](../reference/rdd-core.md#原生调用栈的记录与展示)。因此开启 trace 的符号计时不代表关闭 trace 后仍支付相同成本；端到端收益必须比较匹配条件下的无 trace 样本。

开启查询 trace 时，Master 用 `read_acquisition_shadow` 记录成功返回的表身份、元数据位置和 Schema 的 SHA-256 摘要、revision、snapshot ID、schema ID、请求核对结果及读取模式。用 `scope_id` 关联持久绑定后的 `read_scope_bound`，按同一请求与实际执行 ID 比较各准备 Job 和主读取。同域共享时每个作用域仅首次绑定记录事件。按请求核对准备事件、实际执行 ID、读取身份与 BeginReadTransaction RPC 数，不能用准备 Job 数推算获取次数。缺少绑定、取消、分域回退或不同保护要求不能推断为可共享。事件不参与事务及恢复决策。

元数据服务对观察请求和开始读事务记录 `metadata_lock_timing`，其 `trace_parent` 标识对应的 SERVER span。目录锁和表锁的 `*_wait_ns` 从尝试获取至成功或异常退出，含取消检查和竞争时的限时等待。`*_retries` 计立即获取失败后进入限时等待的次数，锁释放时可提前唤醒，不能用次数乘以 10 ms 推算耗时。`*_acquired` 标记是否获取，`table_requested` 区分未尝试表锁。获取时间在服务端 RPC 内，不含持锁后的业务处理，不能与 RPC 总时长相加。

实现对照固定 gRPC 1.76.0（`f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`）的 `support/interceptor.h`、`support/client_interceptor.h`、`support/server_interceptor.h`、`src/cpp/client/client_interceptor.cc`、`support/sync_stream.h`、`examples/cpp/interceptors/server.cc` 及客户端 interceptor end-to-end 测试；采用 metadata/状态生命周期观察及原请求继续执行，未采用缓存/hijack。OpenTelemetry C++ v1.23.0 的 [gRPC 客户端](https://github.com/open-telemetry/opentelemetry-cpp/blob/v1.23.0/examples/grpc/client.cc)和[服务端](https://github.com/open-telemetry/opentelemetry-cpp/blob/v1.23.0/examples/grpc/server.cc)用于核对 CLIENT/SERVER、父子上下文和 metadata 传递。保留 C++17 和现有日志设施，不引入 OpenTelemetry SDK、Collector、采样系统或内部阶段埋点；未运行上游回归。

### 规划与 AQE 决策

查询采样开启后，Master 进程日志记录 Parquet footer 条目预算和文件覆盖、来源列范围是否可用、来源分区选择、Join 两侧估算与广播门限、Hash 分区复用、Exchange 复用及运行时过滤器候选。用 `query_state` 的 `trace_parent` 关联规划事件与 `request_id`，包括创建执行 Query 前的失败。容量拒绝的操作数、实际阈值和越线位置随原错误返回，关闭追踪时仍可用。

`adaptive_decision` 记录实际进入 AQE 选择的消费者 Stage、物化来源及 generation、策略门限和结果。Join 候选使用所读 Exchange 端口的实际字节。广播、倾斜和合并各有决策原因；已生成的候选可以因 Worker 能力或修订预算被拒绝，只有安装完成才记 `installed`。候选比较参考 Spark v4.0.1 的 [JoinSelectionHelper](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala)、[AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala) 和 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 的广播选择与拒绝场景。lemo 使用现有本地决策证据和异步日志，未运行上游测试。

`native_region_clone` 仅在 trace 开启时记录一次公开 `clone_native_region` 调用及其递归：`copy_calls` 是已成功返回的 `make_copy` 次数，不是整次编译的 heap 分配量；`retained_boundaries` 是保留实际身份并停止向下复制的边界出现次数。`source_plan_ids` 按访问顺序保留至多 256 个输入 PP 的 ID（可重复），`ids_truncated` 标识是否截断；这些 ID 属于本次调用看到的输入，不能追溯此前已生成副本的原始祖先。按查询 trace/时间窗去重输入 ID 可观察重复访问，截断或日志缺失时不能声称完整覆盖。`begin_unix_ns` / `duration_ns` 包含递归复制和计数，排除该条日志组装与写出；多调用区间先核对重叠再汇总，不与包含它的 `to_rdd` / 编译阶段相加。失败记录 `completed=0` 和已经完成的部分计数，不能混入成功复制总量。关闭 trace 走不收集 ID/计数/时钟的分支；复制策略、Metrics/AQE/带指标 Generate 的保留身份规则不变。此记录不进入 Task 协议、计划校验、缓存、回放或恢复决策。

`native_region.layout_prepare` 计时覆盖默认/显式输出值的资格与取值准备，既用于受管 layout 构造，也用于独立 schema 值准备，不等同于 layout 对象分配次数；`native_region.output_layout` 对应显式受管布局准备入口。字段读取和已准备对象传递不会重新进入这两个准备入口。编译复用命中仍核验输入布局与独立声明，不以计数下降证明运行资格或总体加速。


规划入口的 `query.read_scope_create` 覆盖读取作用域身份预留和内存注册。创建时不再同步保存空日志。普通固定来源的首次读取意图保存计入 `query.fixed_sources`，发生在 `BeginReadTransaction` 之前。比较不同版本时应同时检查这两个阶段。

从 `0c49085d6` 起，`query.prepare_native_read` 计时只覆盖 [prepare_standard_read](../../modules/query/integration/src/native_read_planning.cpp) 内的标准配置、分区配置回调与规划编号创建。共同请求校验和策略诊断在计时范围外。命中单表片段时不会进入该函数，NDV 或缓存重试等使用同一准备函数的路径也可能产生记录。按请求和用途区分调用，不能直接与早期包含共同校验的准备耗时比较。`spark_read.owner_setup`、`spark_read.roots_setup` 分别覆盖选择或创建规划堆与默认 roots 组装。上述区间仅在跟踪开启时记录，与 `query.compile` 中后续准备 Job 和等待分开解释。

`native_region.*` 的 `startup_timing` 另覆盖 output layout 构造/校验，以及 Sort、CollectLimit、TopK、Aggregate、Window 绑定证书校验。它们是嵌套的本地墙钟区间，可能互相包含；先按 trace 及查询窗口关联，再核对重叠，不将累计校验耗时直接加到编译时间，也不据校验耗时判定可删除正确性检查。

`rule_executor_timing` 沿用相同 trace 开关。原生读取编译入口在既有 captured request 作用域内安装词法观察回调；Catalyst 只产出标准库纯数据，不依赖日志、进程配置或服务。进入的每次 `RuleExecutor::execute` 结束仅输出一条汇总，不逐规则写日志。未安装观察回调的其他调用入口不输出该记录。`executor` 标识执行器；`begin_steady_ns`、`begin_unix_ns` 和 `duration_ns` 给出本次词法执行窗口（不含本条汇总组装/写出）。`apply_ns` / `apply_calls` 包括普通规则 apply 和 testing 模式 Once 幂等重放；`compare_ns` / `compare_calls` 包括有效改写判断、每轮收敛比较及幂等结果比较；`validate_ns` / `validate_calls` 包括启用的初始 full 校验及有效改写后的 full/lightweight 校验。PlanChangeLogger 自己的比较、规则批次准备、配置、计量记账和日志不归入这三项；剩余墙钟不能直接归某一项。

各 `*_failed` 只计对应被测调用抛出异常的次数；校验正常返回拒绝理由、随后由执行器抛出的错误表现为 `completed=0`，不计作校验调用抛出。失败汇总保留已完成的部分计量，不能混入成功运行。现有 QueryPlanningTracker/QueryExecutionMetering 的规则耗时仍保持原先仅包住 apply 的口径，不被这份诊断统计替代。嵌套执行器可包含于外层 apply，按窗口区分外层和子执行器，不将全部汇总相加；trace 有计时及日志开销，诊断墙钟不用于宣称无观测性能收益。关闭 trace 时不采集新增时钟、不输出汇总，也不改变规则、固定点、验证、失败与重试顺序。

### AQE 后续规划的分段计时

原生读取规划在已有查询 trace 作用域内记录 Master 的本地墙钟区间。按同一进程、trace 和 `begin_steady_ns` 匹配，先分开首轮与后续各次 `spark_read.prepare_next`，排除另行运行的 EXPLAIN。关闭采样时不安装观测回调，不读取新增计时时钟。

- `startup_timing` 的 `spark_read.advance_adaptive` 覆盖主查询已有控制器的一次推进。`spark_read.compile_exchange_graph` 仅覆盖把已编译分支合并成请求图，`spark_read.prepare_dependencies` 从绑定 RDD 后端开始，覆盖消费需求分析、子查询和 Range 等依赖遍历，遇到需要执行的准备动作即返回。收尾 `spark_read.finalize` 单独计算。
- `adaptive_planning_timing` 的 `phase` 分别记录逻辑阶段替换 `replace_logical_stages`、含统计失效的 `logical_optimization`、生成物理计划 `physical_plan`、物理准备 `physical_preparation`、原生连接子计划复用及要求检查 `reuse_join_subplans`、候选校验 `validate_candidate` 和成本比较及采纳决定 `compare_and_adopt`。后者包含拒绝或延后采纳，正常返回不证明已安装。
- `create_stages` 覆盖一次阶段创建遍历，`submit_stages` 覆盖同步启动物化，不含随后异步等待。`physical_rule` 在物理准备内，`stage_rule` 在阶段优化时记录，`rule` 给出规则名。两项都包括对应循环内的检查与变更日志。`rule_executor_timing` 的 AQEOptimizer 计时位于逻辑优化内。阶段创建也可能包含广播编译。计算覆盖量应取区间并集，不能叠加内外层。
- `completed` 仅表示区间退出时是否正在传播新异常。候选拒绝可能被上层处理，不能据单条记录判断 SQL 失败。只在执行了对应分支时才有计时，采样与日志本身也有成本。

### Worker 片段与候选发布的附加诊断

同一查询采样上下文下，成功完成的原生片段额外尽力输出 `fragment_execution_timing`：`setup_ns` 为 Writer/输入描述准备，`bind_ns` 为原生计划恢复与输入绑定，`query_ns` 包含绑定、DuckDB Submit/Fetch 以及输出回调，`append_ns` 为输出回调累计耗时（含必要原生边界编码和 Writer append），`finish_ns` 为 Writer finish，`fragment_ns` 覆盖上述片段区间。另记录 `append_calls`、`native_sinks`、输出行数与编码字节数。finish 包含尚未写完的分区批次、Parquet finalize、指纹回执与文件尺寸核验，不等同单一磁盘 flush。

`optimizer_assembly_timing` 在同一查询 trace 开启时按每次 `Optimizer::batches()` 汇总批次组装耗时及成功/失败状态。`services_calls/services_ns/services_failed` 与 `values_expression_calls/values_expression_ns/values_expression_failed` 保留原诊断字段，分别计显式 `OptimizerAssemblyTrace::services` 和 `values_expression` 包装的调用；旧默认路径曾用它们包住完整参数组装及其中的 `configuration().services->values()` 表达式。默认批次现已改为按需访问，不再进入这两个包装，因此这两组计数为零；它们不计 `service_context()` 或字段读取成本，也不能用零计数宣称服务访问零成本或总体延迟下降。批次组装总耗时仍包含新的访问路径，并包含在对应 RuleExecutor 总区间内，不能相加。嵌套组装各自计数，不把内层包装调用重复计入外层；非组装窗口的包装调用不计入。关闭 trace 不输出记录，也不读取新增计时时钟；不改变批次、服务读取频次、配置生效或异常传播。

`native_read_validation` 沿用既有查询 trace 决定，每次原生读取准入结束输出一条汇总，失败时保留部分计数。`phase` 区分 analyzer、optimizer.before、optimizer.after；同名阶段可能由不同调用边界触发，须按查询窗口和事件顺序关联，不能推断每查询仅执行一次。`duration_ns` 覆盖该次准入，`compile_calls` / `compile_failed` 计局部表达式 compile 调用及抛出，`compile_ns` 只累计最外层 compile 区间以免递归重复相加；`bound_visit_calls` 是 compile_bound 访问次数，不是对象分配数。编译区间包含在准入区间内，不叠加求和。关闭 trace 不读取这些新增时钟；计数本身不能证明端到端稳定收益。

`task_execution_timing` 的 `task_ns` 从 execute_task 进入到候选目录 rename 完成，`publication_ns` 只覆盖片段和连接退出后的布局校验、Manifest 写出与 rename；不包括 WorkerServer 后续 artifact 登记或 master 验收。关闭 trace 不读取这些诊断时钟；失败路径不补造成功计时。

启动分项诊断沿用查询采样决定（非 session 入口兼容 `LEMO_QUERY_TRACE_ENABLED=1`）：`startup_timing` 记录本进程单调时钟起点、持续时间、阶段名和成功/异常退出标记；C++记录另有wall-clock锚点和当前RPC父上下文。Master覆盖来源解析、原生绑定/优化、物理构造、分区与区域编译、快照、首次摘要及DAG初始化。PG C层只在成功返回后记录类型准备、作用域分析、分析请求及owned计划组装；该层早期记录没有统一query ID，按同一后端进程及串行查询窗口关联，不能凭窗口证明并发查询归属。nightly trace仅从frontend日志提取这些结构化记录到 `results/frontend-startup.json`，不保留frontend数据目录或其他PG日志。关闭开关不读取这些诊断时钟，不改变PG错误跳转、请求重试、校验和执行策略。嵌套阶段不能相加；父阶段残余包含未打点工作及子阶段日志开销，不自动归为某个组件。新增观测与收益对比分开制品，不能将观测运行当作无观测性能基线。

Master 收尾沿用 `startup_timing`。按同一 `trace_parent` 和最后结果 Stage 的时间窗口定位，准备 Job、异常清理也可能有同名记录。`result.cleanup` 覆盖 Coordinator 清理，内含 `result.close_workers`（选择参与者、等待关闭批次及处理回执）和可能的 `read_scope.save_local_drained`。后者与 `read_scope.save_finish` 仅记录直接尝试写本地退出和结束意图的区间，从调用 save 前到释放作用域锁，包含编码、持久化和状态更新，不含等待锁和后台补写。本地先退出时，合并写只计入 `read_scope.save_finish`。结束意图先到且本地执行仍在进行时，之后的退出另计入 `read_scope.save_local_drained`。读取成功路径在 finish 返回后进入 `result.publish`，包含结果登记、适用时的归档及成功通知，退出时可能与另一线程的 WaitQuery 回复重叠。使用同一 Master 的单调时钟计算区间，嵌套区间不重复求和；`completed` 仅表示计时区间未因异常展开，不能证明远端已关闭、读取事务已提交或客户端已收到结果。

C++ Spark 读规划路径另以 `spark_read.*` 阶段记录初始构造、准备遍历、执行计划、Range 结果安装、RDD 生成、输入分析、计算描述及执行区域组装。相同阶段可因准备 Job 和正式执行重复出现；按实际查询窗口、父上下文及时间区间区分，父子区间不重复求和。准备阶段包含真实采样 Job，不将整个 `query.compile` 当作纯优化器 CPU 时间。

开启 trace 时，每次进入计算描述的列事实收集后，`computation_description_timing` 在退出时汇总一次。按同一 Master 的 `trace_parent` 和单调时钟区间匹配外层 `spark_read.describe_computations`。`begin_steady_ns` 起于列事实收集前，`duration_ns` 截止于汇总日志组装前。`regions_started` 计进入的血缘区域，异常展开时 `completed=0`，只反映已走过的部分。

下列字段均带 `_ns` 后缀，互斥累计之和等于 `duration_ns`。`column_facts` 含列事实与遍历准备，`boundary` 识别区域边界，`layout` 准备并核验输出布局，`input_columns` 建立输入列映射，`provenance` 解析值来源，`output_columns` 构造输出列，`node` 构造节点及输入端口，`validation` 建立并校验节点请求，`partitions` 构造分区和读写依赖，`selection` 选择区域输入及关联布局，`encoding` 登记编码和后续输出。NTILE、Coalesce 和 Union 提前结束本次迭代的专用分支从进入起统一计入 `special`。每段包含进入下一段前的局部清理和嵌套日志开销，不与已有布局计时或外层计时相加。

这些是本地只读诊断日志，不是 Task 协议、状态权威或恢复材料。`bind_ns` 与 `append_ns` 嵌套在 `query_ns` 内；有 native sinks 时输出回调可能与其他 DuckDB 工作并行，累计耗时不能直接从墙钟中扣除。无 native sinks 的正常逐批消费路径可核对 query 扣除 bind/append 后的残余，但残余仍含 Submit/Fetch、扫描和本地算子等，不能称纯扫描或纯 CPU 时间。`setup_ns + query_ns + finish_ns` 与片段区间核对；跨 Task、跨 Stage 不相加为 SQL 墙钟。trace 包含计时与日志开销，必须保留原始逐 Attempt 记录并核对成功结果；算子级或 CPU 归因仍需适用的独立 profiler 证据。

### Shuffle Writer 的细分诊断

trace 开启时，每个成功完成的 Parquet Writer 输出 `shuffle_writer_timing`，以 `output_path` 关联所属 Task/输出端口。`validation_ns`、`hash_ns`、`partition_ns`、`slice_ns` 分别覆盖批次合同校验、DuckDB Hash/CombineHash、行索引分桶和借用列切片；`open_ns` 覆盖 Parquet 全局/局部状态初始化。`sink_ns`、`combine_ns`、`finalize_ns`（以及 buffered 路径的 `prepare_batch_ns` / `flush_batch_ns`）为原样调用 DuckDB Parquet 回调的累计墙钟，不是纯压缩 CPU 时间，也不改变写入选项；分区 Shuffle 的 immediate 配置也采用原生受管批次路径，按事件字段中的实际 buffered 值解释。

同一 Writer 的私有指纹文件系统累计成功调用的 `write_ns` / `write_calls` / `write_bytes`、`close_ns`、`sync_ns` / `sync_calls`，另记顺序写入锁与 offset 准入等待 `ordered_wait_ns` 和 SHA256 更新/收尾 `fingerprint_ns`。底层 Write 是文件系统调用边界，可能只写到页缓存，不能当作物理磁盘服务时间；未调用 Sync 就不报告已同步落盘。文件写入可以异步或并行，与 Parquet 回调嵌套，累计时间不能无条件从回调墙钟相减。Hash 分桶与 SHA256 完整性指纹是不同工作，必须分列。

源码依据为固定 DuckDB 2.0.0 的 `extension/parquet/parquet_extension.cpp` 中 `ParquetWriteSink` / `ParquetWriteCombine` / `ParquetWriteFinalize`，以及 `parquet_writer.cpp` 中 `PrepareRowGroup` / `FlushRowGroup` / `Flush` / `Finalize`：sink 缓冲并按阈值 flush；combine/finalize 仍可能编码、压缩和写出剩余行组，因此不能把 finish 全归磁盘 I/O。本诊断只在既有适配调用和文件系统边界记录计时，没有修改 DuckDB 库或迁移新的写出机制；未运行上游测试。成功路径统计不覆盖失败调用成本，采样开销与未分离的编码/压缩/缓冲/等待须随结果报告。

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

该入口使用固定 32768 行的 NULL/重复值数据，分别覆盖 8 桶窄行、128 桶窄行及 128 桶宽行倾斜。每个场景分别对 immediate/partitioned 两个内部写入参数按 Direct→Consolidated、Consolidated→Direct 两轮运行，共 24 个样本，每个样本是全新子进程，使用 2 线程/256000000 字节 DuckDB 预算；测试在本次 CTest 中串行，不能排除其他 checkout/应用干扰。它验证结果行袋、每桶 Hash 路由和同一场景下不同内部参数、布局和轮次的完整 payload 摘要一致。多桶 Shuffle 固定使用受管批次路径，历史 immediate Direct 样本的 row group 和压缩字节不能作为当前配置差异。继续以行袋/路由验证等价，不设时间阈值或性能胜负断言。

每个样本输出 `sample.json`，`internal_mode_argument` 记录内部写入参数，`mode` 区分存储布局：`write_seconds` 包含来源读取、本地计算、Parquet 写出及本地结果验收；`publication_seconds` 包含块回执校验、摘要核验和对象登记；`fetch_seconds` 是回环网络逐块下载及摘要核验；`scan_seconds` 是下载后完整扫描。来源生成、服务启动、最后的袋/分桶正确性检查不在四个阶段内，不能把它们之和称为用户 SQL 请求延迟。进程 CPU 覆盖四阶段之间的完整区间，峰值 RSS 还包含来源生成；`ru_inblock/ru_oublock` 保留平台原始计数，不换算为物理读写字节。

`consolidation_copy_bytes` 是样本 JSON 的兼容字段，固定为零。Consolidated 在 Parquet 写出期间填充容器。分析 IO 时可查看样本中的 `ru_inblock/ru_oublock` 平台计数和各阶段耗时。`physical_output_files` 只统计生产端最终数据文件，排除 manifest、来源和消费者暂存文件。夹具及测量保留在输出打印的私有临时目录，失败样本同样保留；它们不是默认冷缓存样本，也不验证真实多机及容量。比较结果需连同固定源码/制品、主机负载、原始样本和注册报告一起解释；两轮样本只作诊断，不产生稳定百分比收益结论。

三机部署验收可复用同一个 `shuffle_materialization` 注册入口，设置 `LEMO_TEST_SHUFFLE_WORKERS=host1:port,host2:port,host3:port` 和三台 Worker 以相同绝对路径挂载的 `LEMO_TEST_SHUFFLE_SHARED_ROOT`，仍通过 `run_tests.py --tests shuffle_materialization` 执行。参数只接受三个不同主机上的专用空闲 Worker；未设置时保留原本机对照。附加场景仅执行原生重复/NULL Join 和空输入 Join，与单机 DuckDB 做完整行袋比较，要求三机均参与、无重试、有 Exchange 字节且结束后无活跃 Attempt，并保留 `external-cluster/cluster-summary.json`。使用相同资源配置的 Worker 运行。内部模式对照只在本地样本执行，三机场景只验证部署正确性。

## 调度控制面规模 fixture

原 `scheduler_scale` 已退役。当前可用 `--tests master_offer_alignment` 观察[候选身份对齐](../../modules/query/runtime/master/tests/offer_alignment_contracts.cpp)，分别在 1024 和 8192 个合成 Worker 下测量 1、8、32 个查询的组合。按 `OFFER_ALIGNMENT` 的 `warmup` 区分预热和正式样本。`OFFER_INDEX_WIDTH` 只报告表示宽度。跨机 TaskSet 与真实 Worker 数量对照分别见[跨机调度验证](runner.md#显式跨机-taskset-验证)和[远端派发对比](runner.md#显式远端-1001000-worker-派发对比)。三者的计时边界不同。

解读旧 `scheduler_scale` 报告时，区分以下负载。

- 本机为 64 或 512 个任务、1 或 8 个查询。旧跨机 JSONL 为 1024 或 10000 个任务、1 或 8 个查询，各三轮。单独的 placement 诊断只测 10000 个任务和 8 个查询，附加调用计数和墙钟计时，不并入普通轮次。
- 调度端使用 TaskSchedulerImpl、FIFO、ClusterRegistry 和 NetworkSchedulerBackend，测试端返回合成结果。检查选中数和清理后的预留。提交到选中的 p50/p95 含积压等待，任务吞吐和进程 CPU 截止全部选中，不含最终关闭清理。峰值 RSS 是进程累计值，可能来自上一个样本。
- 旧夹具走兼容状态读取路径，未覆盖主动通知批处理、PG 规划、多 Stage、DuckDB 计算和结果文件验收。样本不能证明业务 SQL 吞吐或物理集群容量。

## 已有分区下的初始 Join 选择对照

旧 `native_join_choice_audit` 已退役。以下内容用于解读既有计划和样本。当前[初始广播 Join 对照](runner.md#初始广播-join-对照)使用 PG 与 Iceberg 左外等值连接，不能据此认定下述四表布局复用断言已恢复。

旧实验使用常驻 Master 和默认 Worker 注册循环（60 秒成员租约），单机双 Worker、三桶和固定生成的 Parquet 来源。既有布局来自前置 Hash Join。固定 LP 连接顺序及 build/probe 顺序，启用 Hash 分区利用，关闭 AQE 和 Exchange 复用。两组只切换 Auto 与强制 Shuffle，保留默认广播阈值。

四表链为 `(大表 l JOIN 大表 r) JOIN 小表 s JOIN 大表 t`，保留最终输入字段，避免列裁剪把大来源意外变成小候选。实际页脚大小必须满足大小侧前提，否则诊断失败；不通过伪造来源统计、修改超时或缩小原有测试获得通过。结果逐轮与独立 DuckDB oracle 比较，耗时不设胜负断言。

来源准备、编译和执行分别计量；两组预先编译，常驻服务仅交付同一已选计划，执行计时从提交到结果下载，包含同样的服务/调度/消费开销。先各执行一次预热，再按 Auto/Shuffle、Shuffle/Auto、Auto/Shuffle 记录三组样本，不清 page cache，不称为冷盘。每轮读取 Worker 计数前先等待本夹具的任务退出，另保留 Coordinator Attempt 历史及 FetchFailed/失败数量，发现补算仍保留整轮，不把它当作无故障的纯策略时延。Worker 报告资源配置、逻辑来源/Exchange 读取量和完成 Attempt 数；逻辑字节包含缓存命中，不能作为网络带宽结果。没有进程 RSS 采样或多机环境时，不推导内存安全、物理网络代价或普遍性能结论。

另以同一真实压缩来源只切换 `data_bytes_known`，做完整页脚统计与仅行数统计的规划对照，不执行这组反事实统计查询。估计口径归[统计参考](../reference/optimizer-statistics.md#广播判断的字节口径)。

旧夹具成功后在当时 checkout 的 `runs/join-choice-audit/` 保留小型 `report.json`、来源行数/大小/摘要、逐节点估计/选择、两组编码计划、oracle SQL、owned Query、原始请求墙钟样本和逐轮事件日志；生成数据及 Worker 临时目录按夹具退出清理。证据目录以进程及单调时钟区分，不覆盖已有记录；失败时保留现场，不将半份报告当作通过。对通过的历史报告，runner 状态只证明条件/结果断言成立，性能结论需读取原始样本并考虑回环、缓存和背景负载。

## 选配 Parquet 内部计时制品

`--duckdb-parquet-diagnostics` 可用于本地准备及远端选定 SQL trace。远端构建、安装和执行参数见 [runner 的三阶段说明](runner.md#跨-stage-多跳过滤对照)。该制品从固定 DuckDB 2.0.0 源归档应用[普通制品的基础补丁](runner.md#固定-duckdb--httpfs-取消适配)，再叠加 Parquet 观测和 Shuffle 写入选项补丁，独立保存已打补丁头文件、配方及实际库摘要。选定 SQL 的诊断部署在 Worker 进程设置 `LEMO_QUERY_TRACE_ENABLED=1`，DuckDB 内部计时直接读取此设置。仅有 PG 会话追踪无法代替该设置。进程级开关也可能增加后台日志，对照组须保持一致。报告的 `hdfs_reads` 按执行查询 ID 关联[原生读取计数](../guides/storage/hdfs.md)，没有记录时不得推断等待或压缩耗时为零。内部计时在 `LEMO_QUERY_TRACE_ENABLED=1` 时开启，观测本身沿用原压缩参数、行组阈值、回调和执行顺序。

原生结果专项的 `hdfs_result_writes` 按执行查询 ID 汇总 Worker 已封存的候选文件。`bytes` 为每个候选的字节数，`ready_ns`、`append_ns`、`close_ns` 分别累计等待写入器就绪、追加和关闭调用的墙钟时间。调用可能与后台写重叠，不含全部创建和持久化成本。封存后仍需 Master 选中，检查实际候选数、查询校验及 `result-cleanup.json`，不能仅凭候选日志判断交付和清理成功。选定 SQL 单轮仅描述本次结果规模，不替代[独立写出对比](#hdfs-select-结果写出对比)。

每个完整 Parquet 文件的 `parquet_internal_timing` 以 `output_path` 关联 Task/Attempt/端口/桶：`buffer_ns` 为原生 ColumnDataCollection 追加（包含其分配/复制及可能的内部等待，不是纯 memcpy）；`prepare_ns` 为 PrepareRowGroup 的扫描、类型转换、统计、编码及压缩，`prepare_cpu_ns` 为同线程 CPU；`compress_ns` 为其内部 CompressPage（含压缩输出分配），已嵌套，不能重复相加。`flush_ns` 为 FlushRowGroup 的写出交接，`flush_lock_ns` 只计其显式锁获取，不代表所有队列/调度等待。CPU 与墙钟差额不直接等同锁等待。固定源码读取了 ParquetWriteSink/Combine/Finalize、PrepareRowGroup/FlushRowGroup/Flush、CompressPage；未运行 DuckDB 上游测试，不声称迁移新机制。

Writer 的 `store_append_ns` / `store_seal_ns` 补足受管 sink 调用范围；原 `write_ns` 仍只计原文件系统 Write，不表示受管磁盘零成本。`shuffle_store_timing` 逐块记录前台内存复制 `copy_ns`、页预算/分配 `page_ns`、owner 锁获取 `owner_wait_ns`、磁盘预算/清理 `disk_budget_ns`、打开 `disk_open_ns` 与同步写调用 `disk_write_ns`，以及复制/写出字节数。磁盘写入包含从内存转盘时的旧页；后台迁移不计入该前台记录。页预算和磁盘预算含锁及记账，不能统称纯等待；Write 可能只进入页缓存。外层 store/Parquet 与内层明细存在嵌套和异步重叠，不能把所有数字求和后当 Stage 墙钟。逐批计时有开销，诊断样本不用于宣称无观测性能收益。

### Shuffle Parquet 单项对照

仅选定 SQL trace 可配合诊断库使用 `--trace-shuffle-parquet baseline|no-bloom|no-dictionary|no-statistics`。实验只改变 Hash/Range Shuffle 输出，普通运行、最终结果和表写入保持默认；对照使用同一制品、资源和数据，并在安装时申请 `--nightly-exclusive`。构建和安装都要指定 `--duckdb-parquet-diagnostics`，具体步骤见[对照流程](runner.md#跨-stage-多跳过滤对照)。第二份固定源码补丁 `0002-shuffle-parquet-options.patch` 提供独立统计选项，默认开启；不扩展序列化 COPY 合同。

`no-bloom` 使用原生 `write_bloom_filter=false`；`no-dictionary` 使用原生 `dictionary_size_limit=0`，改变编码并可能增加传输量，不能把字典当作可直接丢弃的读提示。`no-statistics` 停止 StandardColumnWriter 的可选统计收集并省略列统计页脚；特殊列 Writer 的内部统计仍保留。所有组保留行数、Schema、NULL 层级、编码描述和完整性校验，保留原生编码选择所需的 Analyze。

写出事件记录实际 `metadata_stats` / `metadata_bloom` / `metadata_dictionary` 数量。`parquet_reader_timing` 记录统计检查、存在、裁剪次数，Bloom 探测、存在、裁剪次数以及实际字典页解码；`scan_ns` 是原生 Process 回调累计墙钟，包含读取、过滤及解码，并非纯解码。`shuffle_input_link` 将合成输入路径关联到查询/Task；`shuffle_input_io` 记录文件句柄实际读调用累计耗时和字节、输入就绪等待。读取、下载、解码存在嵌套，不与 SQL 墙钟直接相加；统计检查为零不等于整个系统永远不使用统计。固定上游统计/Bloom 实现及 Bloom/NaN 测试作为源码依据，未运行上游测试。

## 独立区域片段编译测量

旧 `native_region_compile_audit` 已退役。当前查询可通过 [RPC 边界追踪](#rpc-边界追踪)核对 `native_region.*` 分项。`--tests native_region_clone_trace` 只检查[克隆追踪合同](../../modules/query/spark_task/tests/native_region_clone_trace_test.cpp)，包括计数、身份、失败范围及关闭追踪时的行为，不测量整个片段编译。

旧夹具模拟固定来源 Schema、文件清单及查询形状，不打开 Parquet 或启动 PG、Worker。绑定、区域请求、片段编码和合同校验使用当时的生产实现。每种形状两轮预热、五轮计时、单独一轮分配观测。输入准备和首次请求捕获在计时外。历史 `runs/region-compile-audit/<单调时钟-PID>/samples.json` 记录原始轮次、片段数、完整输出编码摘要、进程 CPU 和墙钟时间。它不含整个区域融合与最终 Task 图验证，不能视为 Q4 原 160 ms 的完整重放。

旧夹具的全局 `new` 观察器只计可拦截的 C++ 分配请求次数及字节数，使用单次 4096 字节请求校准。它不覆盖 malloc、DuckDB 私有分配器、mmap、净存活量或 RSS。计时轮关闭计数，分配轮不混入 CPU 汇总。两侧使用同一观察器和配置。本机 Debug 样本只说明合成输入的局部成本。集群 Release、真实 Q4 和 SQL 总时间需要另行配对测量。

## 同一固定 SQL 的 DuckDB 路径参考

在已有 `pg_optimizer / money_left_input` 入口启用 `LEMO_ARCHITECTURE_TIMING=1 LEMO_ARCHITECTURE_TIMING_DUCKDB=1`，可与相同 Parquet 文件的 DuckDB 进程内连接交替计时。沿用已有 `LEMO_ARCHITECTURE_TIMING_CASES`、2 轮预热、9 轮正式样本和完整结果 expected；路径先后顺序逐轮交替。DuckDB 连接、视图和配置准备不计入 SQL 时间，`execute + fetchall` 计入，结果文本归一及核对在计时之外；Lemo 沿用 PG 请求到完整结果消费。参考连接由该诊断作用域创建和关闭，固定 4 线程、512000000 字节内存上限，不修改既有 oracle 连接。

原始 JSON 保留 Lemo `samples`，另记 `reference_samples`、Python DuckDB 实际版本/模块摘要及有效线程和内存配置；任一侧失败或结果错误均保留并使该场景失败。此模式拒绝同时启用 trace。计时后另存 `architecture-duckdb-plans.json` 的 `EXPLAIN ANALYZE`，不得混入正式样本。两个接口和原生制品不同，PG/服务/调度/结果交付开销也不同；这是完整调用路径参考，不能把耗时差直接称为纯引擎或纯框架成本，更不能只凭版本号声称使用同一个二进制。
