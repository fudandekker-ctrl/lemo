# DuckDB 1.4.3 → 2.0.0 升级源码审计

日期：2026-10-28。状态：源码审计和升级适配已完成；用户已接受原生策略线程更新边界，单实例固定份额另行设计。最终完整回归结果见文末。

## 范围与固定基线

- cspark：`3e55c3745ba3f1b7a7d158302f451105ad27acf8`，分支 `codex/main-work-20261028`。
- 当前依赖：`scripts/bootstrap_duckdb.py` 固定 v1.4.3，官方源码包 SHA-256 为 `b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`。
- 目标：官方 v2.0.0，GitHub tree API 返回提交 `d54cbbe3df17e8e5ce68312f483b4155836112aa`。新源码通过版本 tag 下载；本轮未核验发布二进制、签名扩展或其摘要，不能视为依赖安装验收。
- 首轮授权为源码差异审计，后续用户追加授权在本 worktree 完成升级适配和验证，并保留原依赖环境。保留既有执行架构、公共计划、错误边界和表提交权威，不扩展 SQL 支持范围。

官方入口：[发布记录](https://github.com/duckdb/duckdb/releases/tag/v2.0.0)、[公告与迁移提示](https://duckdb.org/2026/10/21/announcing-duckdb-200)。原始下载及抓取结果临时保存在 `/tmp/cspark-duckdb-upgrade-audit-20261028/`，不是长期制品，也不是项目默认依赖目录。

## 已检查的项目调用链

`Worker LocalPlan → src/worker/local_plan.cpp` 构造 DuckDB 原生逻辑算子和表达式，交给 `DuckDBPlan::bind`；`src/executor/native_plan.cpp` 解析类型后通过 `LogicalPlanStatement` 提交，驱动 pending task，并逐批 Fetch。`src/executor/executor.cpp` 另保留 SQL/C API 兼容入口。`src/executor/output_writer.cpp` 使用 DuckDB Vector Hash 和输出回调；结果消费还涉及 `src/executor/result_stream.cpp`。

相关约束来自 [总体设计](../design/README.md)、[模块归属](../reference/modules.md)、[Worker 部署说明](../guides/deployment/worker.md)及[测试选择规则](../testing/README.md)。PG 不链接 DuckDB；master 继续拥有分布式计划和调度，Worker 内部适配不改变公共协议。

## 已确认的源码差异

以下上游路径均相对 `duckdb/duckdb` 仓库；1.4.3 与 2.0.0 对应文件已下载并检查相关声明或函数体，除另行说明外未运行上游测试。

| 项目接入点 | 实际检查的上游源码 | 发现与最小适配方向 |
|---|---|---|
| `native_plan.cpp` 的 `Connection::PendingQuery`、PendingExecutionResult | `src/include/duckdb/main/connection.hpp`、`src/main/connection.cpp`、`src/include/duckdb/main/query_result.hpp`、2.0 的 `query_result_stream.hpp` 与 `src/main/query_result_stream.cpp` | 2.0 Connection 提供 Submit，原 PendingQuery 声明已不在该接口中。拟采用 Submit(LogicalPlanStatement) 后将 handle 所有权交给 QueryResultStream，保留逐批消费；不能用 Complete/物化结果替代。具体错误阶段映射仍需实现时核对。 |
| C 连接句柄转 C++ Connection | 1.4.3 `src/main/capi/duckdb-c.cpp`；2.0 `src/main/capi/v1/duckdb-c.cpp` 的 connect/disconnect | 两版均由 new Connection 创建并转换为 C 句柄。当前转换假设在所查源码中仍成立，但仍是内部实现耦合，不属于跨版本 ABI 承诺。 |
| 异常展开时显式 Destroy | 两版 `src/main/client_context.cpp`；2.0 `src/main/connection.cpp` | 2.0 ClientContext 析构仍在 UncaughtException 时直接返回，Destroy 仍包含事务处理和 CleanupInternal。不能以升级为由删除现有显式清理；必须验证取消、异常及后台任务退出。 |
| UNION 的连接级 preserve_insertion_order 覆盖 | 两版 `src/include/duckdb/main/client_config.hpp`，项目 `UnionResultOrder` | 2.0 不再包含当前直接访问的 set_variables，改有 LocalUserSettings user_settings 等接口。现有代码不能照搬；设置入口、恢复原值和隔离语义需要继续核对。尚未检查新 PhysicalUnion，不能断言少行缺陷已修复。 |
| 函数绑定与目录名称 | 两版 `src/include/duckdb/function/function_binder.hpp`、`src/include/duckdb/planner/binder.hpp` | 2.0 多处使用 Identifier、绑定函数结构及新增参数形式；CreateBinder 仍存在。必须逐处核对现有 BindScalarFunction、BindAggregateFunction 调用及目录查找，不以名称相同推断参数兼容。 |
| 窗口兼容代码手工驱动 aggregate state | 两版 `src/include/duckdb/function/aggregate_function.hpp`，项目 local_plan.cpp 的 frame_aggregate | 初始化签名改用 AggregateStateInput、状态指针数组及 count；finalize 改用 AggregateFinalizeInputData，新增 finalize local state。现有 initialize(function, memory) / finalize(... AggregateInputData ...) 不能照搬。需沿新版本实际执行器调用方式继续审计，保留 arena、析构及变长值拷贝生命周期。 |
| SQL/C API pending streaming | 两版 `src/include/duckdb.h` | 2.0 仍声明 duckdb_pending_prepared_streaming、pending_execute_task 和 fetch_chunk，因此“已弃用”不等于“本轮必须替换”。先保留兼容入口，另测结果 drain、错误与取消。C API 实现的完整状态转换尚未核对。 |
| spill 上限 | 2.0 `src/main/settings/custom_settings.cpp` | SET 路径仍调用 buffer_manager.SetSwapLimit。尚未追完初始化路径，不能证明 open-time config 已足够；保留实例开放前显式 SET，继续以真实写盘限制验收。 |
| 构建标准 | 两版根 CMakeLists.txt | 2.0 明确允许 C++17 及更高标准；当前 C++17 无需因本轮升级而改变。尚未进行平台链接、符号和运行库验证。 |

这些差异支持沿现有 executor/worker 边界适配，尚无证据要求改变 master、PG 或公共计划职责。升级版本本身不授权改变查询错误时机、分布语义或恢复权威。

## 上游测试证据与采用约束

实际阅读 2.0 的 `test/api/test_pending_query.cpp`、`test_query_result_stream.cpp`、`test_stream_result_buffer.cpp` 中对应案例与断言：

- Submitted query 区分 retained 和 streamed 消费；同一连接已有 open result 时第二次 Submit 被拒绝，旧 handle 不被覆盖。
- Stream 中断应报 EXECUTION_ERROR；首批之后发生错误也必须显式报告，不能把空 chunk 当作成功结束。
- Close 部分消费的只读 stream 后连接可用；写入语句提前关闭可能回滚或使事务失效，不能将只读行为推广到 COPY/RETURNING。
- 流式 buffer cap、单线程消费和 buffered chunk 下的中断有专用断言。buffer cap 不是进程 RSS 上限。

拟采用其 Submit → draining stream 的所有权和终止语义、取消/错误检查及 Close 生命周期；cspark 继续用自有 Cancelled、QueryStats、Task/Attempt 输出验收和表提交协议。尚未执行这些上游测试，也未证明新接口在 cspark 原生逻辑计划上可运行。

## 后续实施顺序与验收门槛

1. **补齐源码审计。** 新版本 aggregate state 的实际执行器调用链、LocalUserSettings 设置/恢复、PhysicalUnion 与 Mark Join、原生 Window/Expression 结构、Hash、扫描与 profiler 格式仍需核对。以实际使用符号建立编译检查清单，记录不能兼容的具体接口。
2. **隔离准备依赖。** 2.0 头文件、库、httpfs/iceberg/avro、Python oracle 分别固定版本和摘要，使用独立目录；不覆盖 `/Users/dekker/code/ai/cspark/.deps`。当前 worktree 无 `.deps`，属于未准备环境，不是产品失败。构建可使用现有 DUCKDB_ROOT；扩展路径在 CMake/脚本中有默认值，需要检查配置传递，避免加载旧扩展。
3. **先打通最小执行链。** 新库编译/链接、常量原生计划、分批读取、主动取消、消费回调提前结束、异常退出与同实例新连接可用。保持流式与错误检查；不引入新查询架构。
4. **逐块适配函数、聚合和窗口。** 对照上游实际执行方式修改，不靠改签名掩盖生命周期变化。UNION、Mark Join、RANGE、LIMIT 的既有反例必须保留，旧 workaround 仅在源码和反例都充分时移除。
5. **配套环境与文档。** 更新 bootstrap、扩展摘要、Python 版本检查及当前部署说明。历史工作项、TPC-H/TPC-DS 原始 SQL 和来源 manifest 保留旧证据；如使用新版生成数据或 oracle，另建带版本标识的证据，不能全局替换版本号。
6. **一次最终完整 CTest。** 先预览注册与标签并修复环境，再对稳定的最终制品运行完整 CTest。依赖版本影响广泛，无法仅以单模块测试收口；完整测试覆盖的 quick 不重复运行。性能与真实远端环境验证单独报告，不能由正确性通过推断。

迭代候选入口包括 CMake 已注册的 executor、worker_local_plan、worker_node、worker_resources、pg_window_prefix、pg_window_initialization、pg_window_values、pg_window_frames，以及对应 UNION/相关 EXISTS、类型、取消、恢复和存储场景。实施时须按最终注册选择精确场景，不将本表视为已执行或完整清单。

## 数据、oracle 与回退

官方说明 2.0 创建的数据库文件不能由旧版本读取。先盘点实际 `.duckdb` 文件的所有者、用途和恢复路径；测试 fixture/oracle 复制或重建，不用旧版本回读新文件作为回退方案。Parquet 和自有持久协议须分别核对，不能将 DuckDB 数据库格式变化直接推断为所有数据均不兼容。

现有独立 PG oracle、人工反例、类型及错误边界断言继续有效。新 DuckDB 同时作为引擎和 oracle 时仍可能掩盖共同变化；旧版结果差异必须分类为上游修复、项目适配错误或待决语义变化，不自动接受。集群混合 DuckDB 版本的 Hash/状态/重算兼容性尚未证明，不能承诺滚动升级；部署采用整套一致版本，并保留旧运行制品和旧数据恢复点。

## 首轮审计的验证边界（历史阶段）

首轮仅新增审计文档及索引，执行差异与本地链接检查；未安装新库、未编译、未运行引擎或上游测试、未取得性能结果。未核验二进制/扩展摘要、目标平台符号、完整聚合执行器及全部算子实现。结论是存在明确的内部接口适配工作，并非“改版本即可”，也不是升级已交付。

## 实施阶段补充审计（2026-10-28）

以下为后续实际源码检查及适配，不覆盖前文第一轮的历史状态。已取得完整 v2.0.0 源码包（SHA-256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`），独立存于本 worktree `.deps/duckdb-2.0.0/upstream`。原工作区 `.deps` 未替换。

| 剩余主题 | 检查到的实现/测试 | 采用、差异及验证边界 |
|---|---|---|
| aggregate state | `src/execution/operator/aggregate/physical_ungrouped_aggregate.cpp` 的状态初始化、Sink、Finalize；`function/aggregate_state.hpp`；`test/api/test_aggregate_state_bind_data.cpp` | 使用 BoundAggregateFunction、携带 bind data 的 AggregateStateInput、批量指针初始化、通用 update 回调及 AggregateFinalizeInputData（原生建立 finalize local state）。保留逐帧 arena、异常析构及变长结果复制，不将原生状态跨 Task 传输。 |
| 原生表达式/窗口 | `planner/expression/bound_{function,aggregate,window,comparison,columnref}_expression.hpp` 及对应实现；`function/function_binder.cpp` 的 ResolveFunction/BindWindowFunction；`function/window/window_value_function.cpp` | 使用正式访问器、TableIndex/ProjectionIndex；比较由 Create 构造函数表达式。LocalPlan 先完整组装窗口参数/帧，返回逻辑树前通过 LogicalOperatorVisitor 与 catalog 绑定非聚合窗口，采用原生绑定回调、参数转换及 bind data。LAG/LEAD 的 offset/default 改为原生 children；保留已采用的 PG 求值/帧边界。 |
| UNION | `execution/operator/set/physical_union.cpp::BuildPipelines`；`test/sql/setops/union_all_preserve_insertion_order.test_slow` | 新版先分配分支 batch index 再构建分支，区别于旧少行故障。仍保留局部无隐含顺序覆盖，使用 LocalUserSettings::IsSet/SetUserSetting/ClearSetting 精确恢复，避免顺带改变全局设置。项目 native_plan 测试检查三类嵌套、NULL/重复、显式排序、大数据多批、迟发错误、取消及其他连接隔离，已通过聚焦验证。未据源码断言所有 UNION 缺陷均解决。 |
| Mark Join | `execution/nested_loop_join/nested_loop_join_mark.cpp::Perform`、`operator/join/physical_nested_loop_join.cpp`；`test/sql/join/mark/hash_nested_operator_semantics.test` | 新 nested-loop Mark 明确仅接受单条件，不再是旧版逐条件 OR 实现。保留无等值键时私有公共等值键，仍使用原生 Hash Mark 计算完整 AND，不改变公共比较或分布键。项目 pg_compound_exists 已通过。 |
| Hash | `common/vector_operations/vector_hash.cpp`、`common/types/hash.cpp`、`test/fuzzer/duckfuzz/hash_constant.test` | NULL 固定 hash、浮点规范化及 combine/复合向量实现由新库拥有；没有跨版本 Hash 稳定保证。输出 Writer 保留 VectorOperations::Hash，更新选择向量容量。新标识 duckdb_hash_2_0_0 用于计划、Task 和 Registry，明确拒绝旧 Worker/旧 Hash。不迁移既存 Hash checkpoint。 |
| Parquet 范围与 Copy | `extension/parquet/parquet_reader.cpp`、`test/sql/copy/parquet/parquet_virtual_file_row_number.test`；`planner/operator/logical_get.hpp`、`function/copy_function.hpp` 与项目 Writer 调用 | file_row_number 仍表示文件行位置；项目仍按固定文件范围过滤。LogicalGet 使用 BoundTableFunction，列名用 Identifier，Writer 保留 copy bind/global/local/sink/combine/finalize 生命周期。worker_local_plan、Iceberg encoding、Moto S3 scan 聚焦通过。未在真实 HDFS/S3 或 Linux 运行。 |
| C API streaming | `src/main/capi/v1/{pending-c,result-c}.cpp` 与 `duckdb.h` | pending wrapper 使用 Submit/Poll/ExecuteTask，stream result 转交 QueryResultStream，destroy 关闭 handle。保留 C API 兼容路径及原始错误，不依诊断文本推断错误类型。项目 executor、native_plan、result_stream、result_cursor 聚焦通过。 |
| spill/内存 | `main/settings/custom_settings.cpp` 的 MaxTempDirectorySize/MaxMemory 设置；`storage/standard_buffer_manager.cpp` | spill 的 open-time 配置和实际 SetSwapLimit 仍是两条路径，保留任务开放前显式 SET。2.0 MaxMemory 在实际 SetMemoryLimit 成功后才写 config，区别于旧先写 config；项目保留失败恢复与实际值核对。没有声称 RSS 硬限制。 |
| profiler | `main/query_profiler.cpp::ToResultTree/ToLegacyResultTree`、`test/sql/pragma/profiling/{test_legacy_metrics_format,test_profiling_output_file_overwrite}.test` | 2.0 默认 grouped metrics，且先设置 .json 路径会因默认 query_tree 格式失败。兼容入口先设置 legacy_metrics_format=true 和 json，再设置输出路径，保留现有统计消费者。此开关在上游已弃用，后续升级需另行迁移格式。task_protocol 和独立 local/Moto profile probe 已通过；probe 不是性能基准。 |
| DATE/DECIMAL | `extension/core_functions/scalar/date/date_part.cpp`、`scalar/math/numeric.cpp`、`src/function/function.cpp` 的 GetConstant；`aggregate/distributive/sum.cpp::DecimalSumOperation::Finalize`、`test_sum_decimal_overflow.test` | date_part 可返回 DOUBLE，已在历法年修正前显式转 BIGINT，保持公开 INTEGER 结果。DECIMAL trunc 的 NULL precision 新绑定期拒绝，项目通过仍求值参数的 strict NULL 回调保留已采用行为。SUM 现在在 finalize 直接检查 DECIMAL(38) 范围；保留 Task 不发布/清理断言，测试接受该明确原生溢出诊断及原项目精度诊断。 |
| 在线线程调整 | `parallel/task_scheduler_pool.cpp::SetThreads/RelaunchThreads`、`parallel/task_scheduler.cpp` 与实际 Worker 进程 sample | 新版增减线程均先停止并 join 旧池，PROCESS_ALL 长任务下会阻塞 SET；项目 worker_resources 已真实复现。旧版在线增线程验收不再成立。用户后续接受线程数变化等待排空的边界，WorkerServer 已沿原持久更新流程适配，详见最终记录。 |

平台官方发布包改为 `duckdb-shared-libs-*.tar.gz`，bootstrap 已适配，保留三平台明确大小/SHA-256；扩展三平台 avro/iceberg/httpfs 也已重新固定下载摘要。实际只在 macOS arm64 加载执行，下载其他平台制品不构成其运行验证。Python DuckDB 2.0.0 独立 venv，测试用 Arrow/Moto/PyIceberg 从旧测试环境只读导入；原有 Python 包未升级或卸载。PG 原有安装补丁摘要均与当前源码不匹配，因此在本 worktree 新建匹配 PG 17.4，而不是改写旧安装的 provenance。

### 聚焦检查与基线复现

原始日志和依赖 manifest 保存在本 worktree `runs/duckdb-2-upgrade/`。当前不是最终完整回归报告。

- 第一轮执行器相关 8 项：6 通过；worker_local_plan 暴露 DATE 返回类型，worker_resources 暴露线程池阻塞。DATE/trunc 和原生 DECIMAL SUM 诊断适配后，worker_local_plan 单项通过。
- 其余 core 21 项：19 通过；task_protocol 暴露 profiler 输出顺序变化，修复后单项通过。typed_execution 的 TopK physical selection 断言也在干净旧版基线复现。
- Iceberg encoding/Moto S3 scan 首次缺少 pyarrow/boto3，属于环境问题；补齐独立 venv 的只读依赖路径后两项通过。
- 8 个窗口场景（pg_time_range、pg_calendar_range、pg_floating_range、pg_range_offsets、pg_ntile、pg_window_values、pg_window_frames、pg_lag_lead）出现当前项目计划校验失败。已从 git archive 的未修改 `3e55c37` 源码、原 DuckDB 1.4.3、新匹配 PG 独立构建并复现；`baseline-comparison.json` 核对全部 8 项首个失败的 SQL/错误完全一致。没有为使升级测试变绿而放宽这些断言或修复无关 master 规划。
- 模块边界检查通过；新原生窗口接入仍位于 Worker，PG、公共协议头和 master 不新增 DuckDB 依赖。

该阶段尚未完成线程更新契约讨论与适配、最终完整 CTest 和文档/差异检查；后续收尾见文末。没有提交或推送，也没有生产、多机、Linux 或真实远端存储验证结论。

后续类型聚焦检查：pg_internal、pg_relational、pg_aggregation 通过；pg_resident_temporal / pg_resident_integer_types 的 Exchange 数量断言失败，也已在独立 1.4.3 基线复现（baseline-types-test.log）。累计识别 11 个基线失败场景，不等于完整回归仅有这 11 个失败。线程更新未决期间没有启动最终完整回归。旧动态库实际读取版本仍为 v1.4.3，新动态库为 v2.0.0，见 library-isolation.json。

### 用户范围确认与资源更新收敛

用户明确两种目标策略均须一个 Worker 一个 DuckDB 实例；现有多实例 fixed 不是该目标的正确实现。补充检查 2.0.0 的 pipeline.cpp::TryGetMaxThreads、main/client_data.cpp 的 ClientBufferManager、storage/temporary_memory_manager.cpp 及 test/sql/settings/operator_memory_limit.test：并行度来自实例 TaskScheduler，连接 operator_memory_limit 不覆盖 string_agg/list 等分配，spill 上限仍实例级。未用这些不完整接口冒充严格的 Task 固定份额。

用户最终选择“先完成升级，固定份额另行设计”，本轮不补丁 DuckDB 内核、不源码重建官方库、不实现新的固定份额策略。现有 fixed 代码仅作为历史实现保留，设计/指南已明确该差距。

用户接受原生策略中的线程更新变化。WorkerServer 在目标实际实例线程数变化时沿既有持久 draining/接纳围栏等待已接收任务退出；等待在 node/instance 配置锁之外，保留状态、心跳和取消。排空后对原实例 SET，不重建 shared 实例。不改变线程数的内存/spill 等参数继续在线更新。聚焦资源测试验证在线更新不杀长任务、线程变更等待、期间状态可读/拒绝新任务/可取消、应用后继续执行、幂等回执及重启恢复。

## 最终交付与验证结果

机器可读摘要：[验证记录](duckdb-2-upgrade-validation.json)。基线为 `3e55c3745ba3f1b7a7d158302f451105ad27acf8`；实际 cspark/PG 模块/新动态库摘要和运行源码差异摘要均保存在该记录中。

| 阶段 | 实际结果 | 证据/解释 |
|---|---|---|
| 最终构建、注册与环境预检 | 构建通过，105 项注册及层级标签检查通过；模块边界、Python 语法、改动文档本地链接和 diff 检查通过 | `runs/duckdb-2-upgrade/build-final.log`、`final-registration.json`；预检漏掉的两项测试 ENVIRONMENT 问题在下一行独立记录，不归入产品失败 |
| 一次完整 CTest | 105 项，76 通过、29 失败，859.29 秒 | `full-regression.log` / `full-regression.xml`。不是完整通过；本轮未重复已通过的全包 |
| 失败项修复与聚焦复验 | 6 项中 4 通过、2 失败 | `repair-tests.log` / `repair-tests.xml`；执行器运行源码和 cspark/PG 模块制品未变化，仅修改 Python 消费 API、两处错误文本断言及两项测试环境注册 |
| 旧版对照 | 最终剩余 25 项均复现相同首个失败 | `baseline-final-comparison.json`，来源为干净 git archive 源码 + 原 DuckDB 1.4.3 + 同一匹配 PG；SQL/错误或断言位置逐项比较，不只按错误类别猜测 |
| 其他聚焦证据 | executor/native_plan/worker_local_plan/资源管理、profile local/Moto 探针及相关存储场景已有通过记录 | 实际范围见前文和原始日志；不把多次聚焦结果拼接成一次全包通过 |

完整回归暴露并修复的兼容问题：

- Python 2.0 移除 `fetch_arrow_table`，改用 `to_arrow_table`，保留全结果 Arrow Table 语义；PG 计划测试和 S3 基准调用同步更新。Relation 不再支持 `fetchone`，S3 表写入 oracle 的单行聚合改用 `fetchall()[0][0]`。实际接口说明来自安装的 2.0.0 Python API；两项真实集成复验通过。
- 网络聚合测试原来只接受项目 `exceeds declared DECIMAL precision` 文本，新版 SUM finalize 更早以 `Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(38)` 拒绝。仅增加该明确原生错误，保留跨 partial state 溢出和隐藏聚合不得发布结果的断言；两项网络场景通过。
- 原注册漏掉 pg_integer_series / pg_instant_range，错误注入 CSPARK_PRIVATE_PG_DEBUG=1，测试在入口退出。仅将这两个生产 resident 测试加入现有排除列表；前后仍为同样 105 项，注册 JSON 比较仅这两项 ENVIRONMENT 不同。正确环境复验进入正文后，暴露已有分区键校验失败；同 SQL/错误在旧版正确环境直接运行中也复现。

其余失败集中于已有全局匹配域/分区键检查、帧版本校验、Exchange/TopK 物理计划断言和 diamond producer selection 断言。没有修改 master 规划、放松这些 SQL/恢复断言或改动其数据量来获得通过。最终证据按每项最新结果汇总为 80 通过、25 个已复现基线失败，**不等于最终制品一次 105/105 通过**；失败场景后续未执行的断言仍未验证。

范围收尾：官方 DuckDB 2.0.0 库和匹配 C++ 头、三平台明确下载 pins、匹配扩展及独立 Python 环境均已准备/适配；实际运行只覆盖 macOS arm64。Linux 库只据官方发布元数据固定摘要，未在 Linux 执行；三平台扩展均已下载并固定摘要。原依赖目录仍为 1.4.3，未升级、删除或重装；新库/构建/PG/测试数据都在本 worktree。原环境已有的 Hudi/metadata oracle、metadata 可执行文件及 Python 测试依赖仅复用，未重新构建其全部依赖。

本轮不包含单实例固定份额资源组实现、DuckDB 核心补丁、旧 Hash checkpoint 迁移、混合版本滚动兼容、Linux/物理多机/真实远端存储验收或性能提升结论。原生共享策略线程变更按用户接受的 draining 边界交付；固定份额另行设计。


## 升级后既有失败修复（2026-10-28）

用户追加授权修复上节 25 项失败。原始 105 项回归和 1.4.3 基线对照保留为历史证据；本节记录后续修复制品，不覆盖原运行结果。

### 根因、源码依据与适配

- **完整单任务域（16 个首错）**：`dataset.cpp::prepare_dataset_physical` 可因 Single satisfaction 省略 Gather，`compute_graph.cpp::collect_node` 将 source-less/共享生产者读取保存为 Narrow；`typed_execution.cpp` 原先只承认显式 Gather。现按单 Task 的实际生产者块集合与该 Stage/端口全部输出块核对完整域，Source 保留固定输入域；不改变分区要求、wire 或恢复权威。新增 VALUES→全局窗口保存图执行与以空输入替换生产块的拒绝反例。继续运行 resident 综合项时，Q49 暴露另一个同类边界：Single matching 节点在 Gather 消失后被 UNION 融入多 Task Stage。扩展 `collect_node` 现有全局融合保护，保留 Single matching 的单 Task 物化边界；新增窗口→重复 UNION 的行数与 Stage 契约检查。
- 源码参照 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`**：实际检查 `partitioning.scala::Partitioning.satisfies0/SinglePartition`、`EnsureRequirements.scala::ensureDistributionAndOrdering`、`WindowExecBase.scala::requiredChildDistribution`（无 PARTITION BY 要求 AllTuples）与 `ExchangeSuite.scala` 的 SinglePartition 交换结果测试。采用“完整 Single 可满足 AllTuples/聚簇要求”的约束；cspark 用自身持久化块集合复核，不引入 Spark RDD 运行时。不宣称执行过 Spark 测试。
- **窗口帧（2 个首错）**：实际检查当前 pinned PG **17.4** 的 `planner.c::optimize_window_clauses`、`windowfuncs.c::window_ntile_support`、`nodeWindowAgg.c` offset 初始化及 `src/test/regress/sql/window.sql` 的帧优化回归。PG 仅改 frameOptions，保留旧 offset 指针；原 adapter 将旧指针误当有效边界。现使用 WindowAgg 的局部副本按 START_OFFSET/END_OFFSET 标志裁掉失效指针；不修改 PG 原计划。LocalPlan 仍保留全部约束，只拆分错误信息以标明失败条件。
- **测试契约**：5 个类型用例检查共享 Hash Exchange 的两个逻辑输入和三桶读取；LIMIT 0 检查 Empty、无排序/输入初始化；恢复检查全部非结果 Stage 的精确任务集合而非旧固定数量。独立 Exchange-equivalence diamond 单测关闭 Hash satisfaction，以保留它要验证的交换边界；真实恢复仍使用默认优化。SIGKILL、Worker 重启、丢输出、预算与重复行比较保持。
- 越过首错后检查到后续旧断言：NTILE 的 Filter/分区有限消费者已在现有前端与 Worker 需求掩码中实现，改验实际返回与未请求行错误隔离；相关来源见 [SQL 基础闭环](sql-foundations.md)。DuckDB 2.0 为 joined-table alias 自动去重列名，与 PG 重复显示标签不同；仅移除 oracle 中未引用的 alias，保留原 SQL 和严格标签、类型、行袋检查。另将原生零 FOLLOWING peer 诊断更新为 2.0.0 已修复的完整 peer 计数；LAG 有效帧 offset 的窄化表达式按已有 v65 初始化能力检查运行时溢出与正常结果，不再期待“不支持”。

### 验证

记录见机器可读验证报告的 `baseline_failure_repair` 字段。完整旧依赖环境继续保留（原 DuckDB 实测仍为 v1.4.3），固定份额资源策略仍另行设计。

最终验证：

| 范围 | 实际结果 | 原始记录 |
|---|---|---|
| 主构建最终完整 CTest | **103/105 通过**，1117.39 秒；无跳过 | `runs/duckdb-2-upgrade/repair-final-regression.log` / `.xml` |
| 完整批次两项失败复验 | **2/2 通过**，151.09 秒；制品与运行源码摘要未变 | `repair-transport-recheck.log` / `.xml` |
| 独立元信息服务 | **2/2 通过**，复用原有元信息服务制品 | `repair-metadata-regression.log` / `.xml` |
| 静态与环境检查 | 105 项注册/标签未变，模块边界、Python 编译、文档本地链接、JSON、diff 通过 | `repair-final-registration.json` 及本报告摘要 |

完整批次的两项失败是 `pg_resident`、`pg_correlated_subquery` 在不同 SQL 上的 localhost TCP connect `errno=60`，并非本轮原始分区/窗口/断言错误。未确定该连接异常的根因，也未改传输机制；迭代中同类超时日志保留，不能将其归因为 DuckDB 或声称已修复网络问题。该批不是单次全绿；同一最终制品逐项最新证据为 **105/105 通过**，不据后续复验改写完整批次的 103/105。

新增或受影响的聚焦执行包括 worker_local_plan、pg_adapter、dataset、bound_plan、typed_execution、typed_recovery、local_plan，以及原 25 项中的类型、VALUES、窗口、RANGE/序列/偏移/CAST/EXISTS等。首次完整聚焦阶段越过原首错后暴露的旧断言均沿源码和独立结果核对后修正。一次编译因误用枚举名失败后已修正；由该失败构建后误启动的旧制品测试已中断并排除，最终构建记录为 `repair-final-build2.log`。不隐去失败，不以过时制品当验证证据。

未运行 Linux、多机、真实远程存储、容量/性能和上游完整测试套件；未宣称旧 Hash 检查点迁移或混合引擎滚动升级。未推送。

- 继续执行 resident 综合项后核对 DuckDB **2.0.0 / d54cbbe3df17e8e5ce68312f483b4155836112aa** 的 `extension/core_functions/aggregate/algebraic/stddev.cpp`、`include/core_functions/aggregate/algebraic/stddev.hpp` 与 `test/sql/aggregate/aggregates/test_stddev.test`：非有限输入遵循 NaN 传播，旧“必须 out-of-range”断言已改为明确 NaN 结果检查，并同步[差异清单](../reference/type-semantics-differences.md)。未更改统计实现或误差容差。

- resident 后段保留了一条“IMMUTABLE SQL 常量函数必须不支持”的旧断言，但 H3 已交付受控 SQL 表达式内联。现明确验证该函数返回 1，并另以 SECURITY DEFINER 同函数检查 0A000，保留本地函数执行围栏；无 UDF 实现变化。
