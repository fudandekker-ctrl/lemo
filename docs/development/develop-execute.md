# develop-execute 设计与任务进度

**DuckDB Frontend 可将一次绑定的 LP 交给 Master，Master 负责分布式规划和任务图。** [认证交接](#exec-13)与[普通单表读](#exec-11)共用片段展开和 getSplit。未选择 LP 的请求仍提交 NativeQuery。[统一验证](#execution-acceptance)和[早期交接实验](#pre-submit-projection)只说明各自基线的结果，当前认证路径待统一验收。

<a id="overall-progress"></a>
## 整体计划与剩余工作

| 阶段 | 已经做到哪里 | 剩余工作 |
|---|---|---|
| [EXEC-00](#exec-00) / [01](#exec-01) 设计与接入点 | 已核对 LP、两层 PP、执行 DAG、Job 与固定来源的接入点 | 设计和静态核对只覆盖固定读，生产准入需单独评估 |
| [EXEC-02](#exec-02) / [03](#exec-03) / [04](#exec-04) 片段与 Exchange | 跨实例投影、分组、双表连接与换键对照通过，漏读和错误路由被拒绝 | 无可信多任务共置证明时继续交换。更广的投影改写仍须逐形状证明 |
| [EXEC-05](#exec-05) 共享与恢复 | [跨 Stage 多消费者](#shared-stages)、失效、重派、迟到回执和读者排空对照通过 | 未覆盖任意分支数和跨机故障 |
| [EXEC-06](#exec-06) 读取修订 | 已核对桶覆盖、旧计划拒绝和沿用已安装区间补算 | 不推及运行中改写已启动任务或多个分支联合改写 |
| [EXEC-07](#exec-07) 能力取舍 | [分组](#fragment-adaptive-group)、[连接](#fragment-adaptive-join)、[共享 CTE](#fragment-shared-job)、[服务交接](#scoped-fragment-read)、[归档恢复](#multi-task-archive)、[重试计数](#fragment-metric-retry)和[安装中断](#fragment-install-delivery)对照通过 | 确认[六项取舍](#fragment-convergence)的适用范围 |
| [EXEC-08](#exec-08) 统一 LP 入口 | 已区分前端绑定、Master 规划和 Job 交付，列出剩余的关系块依赖 | 设计未改变生产路由 |
| [EXEC-09](#exec-09) 真实 SQL 对照 | 两种分片布局均命中隔离片段，标准读结果一致。已核对未接纳、拒绝、取消和交付失败 | 同机真实 Catalog 见 EXEC-11，跨机部署仍需验证 |
| [EXEC-10](#exec-10) 单表规划 | LP 展开与 Job 校验均不回读关系块。独立校验来源字段、快照及公开结果 | 普通结构化请求仍需绑定，认证交接见 EXEC-13 |
| [EXEC-11](#exec-11) 默认读路径 | 删除试点开关，单表投影与允许的过滤默认优先使用片段 | 补跨机故障、归档中断、资源与重复查询成本证据 |
| [EXEC-12](#exec-12) 旧链依赖 | [输出和裁剪](#bound-column-reuse)复用 LP 检查结果，[Job](#fragment-job-stages)、[AQE](#aqe-read-replay) 与[表写](#write-plan-reuse)复用已校验的任务图 | [前端交接和 Master 恢复](#bound-submission)、[普通读校验](#checked-read)、[片段准入](#typed-admission)、[Job 准备](#job-admission)和[片段编译](#read-finalization)已收敛。第二至第十批待验收 |
| [EXEC-13](#exec-13) 前端计划交接 | 单表、两表内等值 Join、单键分组和[共享 CTE 的双分组及自连接](#bound-cte-groups)已接入绑定 LP | 待验收认证、策略回退、结果和交付失败 |

### 后续迁移顺序

1. **验收已接入的形态。** [EXEC-13](#exec-13) 先核对同一次绑定、一次提交和接收方独立复核，再对照 EXPLAIN、任务依赖、结果及失败后的资源释放。
2. **验收共享读取。** 核对同一来源下分组和自连接的准入差异、双读口身份与同键分布。分布从 DuckDB LP 推导，沿用原有规划策略。
3. **随迁移删除旧实现。** [EXEC-12](#exec-12) 按消费者核对旧关系块、Catalyst、SparkPlan、RDD 和共享规划宿主。某一职责被接管后即删除失去调用方的转换、配置和生成器。缓存失效、指标、写入输入、丢块补算或 AQE 仍使用的结构，先迁移实际依赖并核对恢复语义。
4. **持续验证执行图。** 复用原 getSplit、Shuffle、调度、归档和恢复机制。每批验证对应的资源、失败及结果边界。跨机故障与归档中断归 EXEC-11，性能结论单独测量。

**验收口径。** 对片段路径而言，全局 TopN、多表优化、关联子查询和窗口等仍是[设计验证边界](roadmap.md#fragment-design-validation)中的开放问题。[普通读入口](#production-admission)已按能力选择。全量替换仍需逐项消除兼容链依赖。

[任务看板](spark-tracker/index.html#execute-tasks)中选择 `EPIC-DUCKDB-EXECUTION`，或搜索 `EXEC-`。目标分支为 `develop-execute`。本页维护任务边界、依据和交接结果，[总账](spark-tracker/spark-work-tracker.json)的 `issue_model` 维护状态、依赖、下一步及验收记录。Spark 迁移和本分支分别核验，不共用完成结论。

<a id="execution-acceptance"></a>
## 统一验证与架构结论

本地 `develop-execute` 的代码基线为 `21ddae7af`。`python3 scripts/prepare_dev.py --build-jobs 2 --build-keep-going` 完成主程序和 PG 增量编译，报告为 `67223bee50c5-prepare-only`。统一验证报告 `20261231T021010Z-ecb7e722` 的 31 个入口全部通过，逐项记录 189 个 UT、269 个 IT、2 个 PG E2E 和 13 个检查，共 473 项。按报告的逐项结果计数，不叠加早期或定向复验次数。文档后续修订单独检查。

```sh
python3 scripts/run_tests.py --tests native_read_comparison native_read_execution_comparison native_fragment_archive fragment_read \
    native_read_planning query_preparation metadata_read_scope stage_core \
    stage_metadata native_job native_exchange_preparation native_broadcast_join_rdd_execution \
    dataset dag_event_contract dag_recovery_contract dag_installation_contract \
    worker_input_budget metrics_completion_contract scheduler_lifecycle_contract cluster_result_lifecycle \
    native_aqe_result_actions native_aqe_final_result_recovery module_boundaries documentation \
    cluster_service_remote_result pg_resident_shared_aqe_result_retention pg_resident_shared_aqe_result_read_loss native_rdd_metrics \
    native_rdd_generate_metrics native_rdd_map_generate_metrics native_rdd_inline_stack_metrics \
    --jobs 2 --build-jobs 2 --build-keep-going
```

| 证据 | 本次观察及边界 |
|---|---|
| 裸执行图与片段 Job | `fragment_read` 37 例。另有 `native_read_comparison` 37 例、`native_read_execution_comparison` 121 例、`native_fragment_archive` 8 例。后三组合计 166 例，含双路径、拒绝和故障用例。片段沿用 getSplit 的多文件合并和行组范围，Job 不重新切分 |
| 依赖与修订 | 单表分组、共享自连接和双侧 Hash Join 可在首次派发前合并读取。合并关闭时保留原布局。双侧分别丢块只补对应 map。检查了稀疏结果位置和安装中断后停止派发，未证明跨机原子回滚 |
| 指标和归档 | 显式计数投影重试前后均为 3。重复状态行被拒绝，规划实例读文件权限不变。多任务归档覆盖重开、过期清理、提交应答丢失和中间空分区。作用域入口未普遍开启 SQL 行数计数 |
| 原 PG 查询链 | 保留失败时 Stage 3 的 Task 0 补算一次，只发布一次，两个分支和共享 Shuffle 未重算，10 行与 DuckDB 一致。另一次读取 3 行后损坏下一对象，收到 `08006`，无重放和补算，游标关闭、消费者脱离，4 个归档对象保留。两例验证共用组件，PG 没有切入片段路径 |

**首轮失败与修订。** 初测 `20261231T014259Z-d69c029c` 暴露了过期的 Worker 路径、远端保留假设和 Parquet 夹具缺少字段 ID。修正夹具后，`20261231T015045Z-7a12a06d` 进一步暴露原 PG 链的保留重试和归档读损坏问题。指标回执和隔离权限的中间复验为 `20261231T015531Z-ad50c881`、`20261231T015717Z-4876d9f0` 和 `20261231T020121Z-84448bea`。改用真实 Worker 状态、按已提交日志核对 PG 生命周期后，定向复验 `20261231T020553Z-a4a8622f` 通过。最终以统一报告为准。

- [指标回执](../../modules/query/native_fragment/src/metrics.cpp)读取复用 DuckDB v2.0.0 的 `src/main/config.cpp` 中 `AddAllowedPath` 和 `CanAccessFile`。核读 `test/sql/settings/allowed_paths.test`、`test/sql/copy/parquet/parquet_external_access.test`、`extension/parquet/parquet_extension.cpp` 和 `test/sql/copy/parquet/writer/parquet_write_field_id.test`。单独实例仅放行本次已核对的本地文件，恢复方言后锁定配置。规划实例维持原限制。未测每次创建实例的成本。
- [结果保留](../reference/result-storage.md)恢复沿用[补算依据](#fragment-install-delivery)中 Spark 4.0.1 的缺失分区语义和[按位置去重](#fragment-metric-retry)。此前整查询释放会让健康分区进入回收。现在仅释放退出选择的结果键，对仍选中的文件重新核验租约。键、归档和租约均为 Lemo 自有合同。仅证实已建立且可续租的同批输出可复用，旧上传仍在进行时 Worker 仍可拒绝请求。未运行上游测试。

<a id="exec-08"></a>
## EXEC-08 · DuckDB Frontend 到统一 LP 的入口

**结论。** 复用 main 已有的 [DuckDB Frontend](../design/frontend.md#duckdb-frontend)。沿用 `NativeQuery` 跨进程提交，把[统一关系表示](../design/planning.md#duckdb-fragment-entry)限定在 Master 内部。首批不增加 SQL 提交 RPC、不跨进程传 Binder，也不在前端创建分布式计划。两端的实测边界见 [EXEC-09](#exec-09)。

### 前端和 Master 的调用链

1. [Execute](../../modules/frontend/duckdb/src/service.cpp) 以服务角色校验来源，通过 `ReadContext` 取得固定描述。[prepare_read](../../modules/frontend/duckdb/src/adapter.cpp) 按作用域创建独立占位表，调用 DuckDB Binder，把未优化树映射为 NativeQuery。普通查询按结果位置返回字段并请求游标。EXPLAIN 单独规划。提交应答丢失不能重发 SQL。WaitQuery 返回繁忙时只能按[原查询编号](../reference/protocols/frontend-master.md)重试等待。
2. [标准 Master](../../modules/application/src/cluster.cpp) 的两个读回调都调用 [compile_master_read](../../modules/query/integration/src/query_preparation.cpp)。普通读和 EXPLAIN 默认优先尝试[单表片段](#exec-11)。通用 `operator()` 仍走 `Route::Standard`，`compile_isolated_read` 单独保留实验范围。普通执行共用 `bind_final_read`。
3. 普通读先由 [fragment_rules_allow](../../modules/query/integration/src/native_read_planning.cpp) 检查规则开关、来源布局、选择器和共享规划所有者。[compile_fragment_candidate](../../modules/query/integration/src/fragment_job.cpp) 调用 [TypedRead::admit](../../modules/query/native_planning/src/query/fragment_read.cpp) 核对来源和请求形态，提前排除计算列及需要标准规划的过滤。通过后才保存 Job 合同。随后 `build_fragment_read` 绑定实际扫描端口并构造 QueryNode，交给 DuckDB 优化和解析类型。
4. 认证 LP 从 [compile_projection_job](../../modules/query/integration/src/fragment_job.cpp) 进入恢复流程。两种入口仅在需要扫描时经 `fragment_split_provider` 调用原分片策略。同一文件可分给多个任务，多个文件也能分给一个任务。两者都在 `finish_fragment_job` 中核对结果和直接父依赖并组装 Job。提交成功后仍由原服务负责结果游标和归档。前端收到相同的行不能证明哪条规划路径被选中。

| 规划位置 | 必须保留的依据 | 当前边界 |
|---|---|---|
| `fragment_rules_allow` 与 `TypedRead::admit` | 规则开关、来源和请求形态 | [普通读 Job](#job-admission)共用候选筛选，单表 Job 的最终形态判断见 [EXEC-13](#exec-13) |
| `build_fragment_read` | 输出 Schema、引用身份、广播构建侧、共享定义与独立读口 | 绑定时保留分布角色，调用分片提供者前固定结果字段。Join 和 CTE 保留入口角色判断 |
| `ReadContract::compile_stages` 与 Job 构建 | 任务覆盖、端口、直接父集合、输出位置和指标归属 | 按[独立合同](#exec-10)校验已通过计划检查的图和直接父依赖 |

**上游依据。** 核读固定 DuckDB v2.0.0 的 [Planner::CreatePlan](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/planner.cpp#L191-L210)、[基表绑定](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/binder/tableref/bind_basetableref.cpp#L182-L219)和 [ClientContext::ExtractPlan](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/client_context.cpp#L472-L499)。Binder 产生名称、类型和逻辑树。直接提取计划还会优化并解析列绑定，不能假定其结果与当前片段切分用的树处于相同阶段。未找到表时可能尝试替代扫描，因此继续限制来源并使用显式绑定。[计划复制用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/api/test_plan_serialization.cpp#L21-L75)在连接上下文中复制并再次优化，不能证明前端临时表可在 Master 恢复。未运行上游测试。

<a id="exec-09"></a>
## EXEC-09 · 首批真实 SQL 对照

[DuckDBFragmentRead](../../modules/query/integration/tests/duckdb_fragment_read.hpp) 通过实际客户端、[前端服务](../../modules/frontend/duckdb/src/service.cpp)和 gRPC 提交 SQL。[测试 Master](../../modules/query/integration/tests/native_read_comparison_test.cpp) 选择标准或隔离编译回调，使用固定来源描述、受控元数据服务、真实 Worker 和测试归档存储。仅从返回行无法识别规划路径，用例直接检查 `native_job->fragment`。标准 Master 的后续接入见 [EXEC-11](#exec-11)。

```sql
SELECT k, v AS a, v AS b FROM orders WHERE v IS NOT NULL
```

两个可空 BIGINT 字段 `k`、`v` 的来源 ID 为 11、29，快照 ID 为 31。前端绑定的三个结果位置为 `k,a,b`，两个别名均引用字段 29。两条路径各自对照预期行袋 `(NULL,2,2),(1,3,3),(1,3,3)`，保留重复行。

| 检查点 | 实测结果 |
|---|---|
| 原分片策略 | 标准和隔离读各跑两种布局。两个小文件合入一个 Task。单个 4096 行 Parquet 文件分成 `[0,2048)` 和 `[2048,4096)` 两个 Task，两个行组各贡献一条重复行。均为一个 Result Stage、零 Exchange |
| 合法未接纳 | 增加 ORDER BY 和 LIMIT 或关闭列裁剪时走标准链。恒假谓词在本批走标准链，现已改为[零任务片段](#empty-projection) |
| 提交与交付 | 成功请求各规划和发布一次。按请求编号与执行编号核对游标打开、关闭、分离及归档提交，非空读取在 Worker 排空后释放 |
| 拒绝与中断 | 越权未请求读上下文，快照不匹配未完成编译。选择输出后经前端取消返回 `57014`。远程结果交付后注入失败，原租约不能续期。两种中断均未重新提交或发布成功结果，Master 在终态后各释放一次请求 |

**验证记录。** 各次复验有重叠，按报告分别列出。

| 报告 | 范围与结论 |
|---|---|
| `20270101T044249Z-b5980d93` | 首次运行误判空结果无执行编号。改为核对真实游标和元数据绑定 |
| `20270101T044521Z-de0f77a7` | 适配、传输、两组读对照、归档、默认路径 SQL 和模块边界共七个入口 317 项通过 |
| `20270101T044922Z-f0c337a6` | `68d8ad707` 补入取消用例后复验归档 19 项和模块边界 1 项通过 |
| `20270101T045559Z-5acd8004` | `87e96d5a6` 恢复显式停机并加强失败请求释放断言，归档 19 项、传输 8 项和默认路径 SQL 102 项通过 |

[前端回调](../../modules/frontend/duckdb/src/service.cpp)通过 `NetworkServer::dispatch` 调度。正常退出和启动异常均在销毁网络对象前停机并等待回调结束。[传输层](../../modules/foundation/transport/src/server.cpp)的内部析构不足以保护仍在使用外层对象的回调。关闭顺序经独立静态复核，未动态复现停机竞态。等待繁忙由独立的 `duckdb_frontend_transport` 用例验证，本组没有注入该故障。未覆盖真实 Catalog 部署、跨机故障或生产片段路由。

<a id="exec-10"></a>
## EXEC-10 · 单表片段展开与独立 Job 校验

**适用范围。** 已准入的固定单表过滤和直接投影。沿用[入口约束](#exec-08)、授权和固定快照。`NativeQuery` 仍用于提交、候选筛选、设置方言和构造 DuckDB 查询。没有增加分布式关系节点或执行阶段。

1. [片段编译](../../modules/query/native_planning/src/query/fragment_read.cpp)在申请分片前固定结果列和分布角色。DuckDB 优化并解析类型后，已接纳的单表投影若被证明为空，生成[零任务结果](#empty-projection)。`expand_fragment_read` 根据优化树、绑定端口、固定来源、结果 Schema 和分布选项填充执行图，并返回结果 Stage。仍按原策略逐来源取得切片，保留 Task 编号与输入次序。共用展开逻辑的 Join 和共享 CTE 沿用原来的广播端口和读者角色。
2. [ReadContract](../../modules/query/integration/src/fragment_job_contract.hpp)在普通读通过候选检查后、片段绑定前保留端口、来源名、字段、快照、公开结果和已有的分布角色。它不持有表达式、文件列表或关系块引用。[Job 校验](../../modules/query/integration/src/fragment_job.cpp)在整图验证后逐项核对这些预期，直接生成写端和结果端的 Job Stage，再绑定运行时来源、指标及交付动作。来源校验包含字段 ID。结果校验按位置覆盖别名、类型和可空性。该校验不重新推导表达式语义。
3. [四个具名反例与对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)覆盖两类风险。分片回调改写原请求的字段 ID、别名、可空性和快照后，展开仍保留原值，原合同接纳该图。另三例分别用更换字段 ID、更新快照和交换重复列别名的输入生成合法图，再用原合同检查，三者均被拒绝。

**依据与验证。** 复核[固定 DuckDB v2.0.0 的绑定及计划复制用例](#exec-08)与 [LogicalOperator::ResolveOperatorTypes](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/logical_operator.cpp)。沿用同一连接中的 Binder、优化树与类型解析。Lemo 自行核对快照、端口及任务覆盖。未运行上游测试。`847383ddf` 对应报告 `20270101T051224Z-9dd57091`，裸片段 37 项、规划对照 41 项、执行对照 121 项、归档及前端交接 19 项、模块边界 1 项，共 219 项通过。首次构建 `20270101T051146Z-ed9878ad` 遗留旧变量名，修正后重跑相同范围。

<a id="exec-11"></a>
## EXEC-11 · Master 默认优先使用单表片段

普通读和只规划 EXPLAIN 默认使用相同的单表资格检查。旧启动参数与配置字段已移除，升级说明见[单表片段规划](../reference/configuration.md#single-table-fragments)。仅接受固定单表直接列投影及可选确定性过滤。没有改变前端 RPC、Worker 协议或结果日志格式。

### 实际入口与限制

| 源码位置 | 当前行为 | 对接入的影响 |
|---|---|---|
| [Master 组装](../../modules/application/src/cluster.cpp)与[读应用工厂](../../modules/query/integration/src/native_read_application.cpp) | 两个读回调共用 `ScopedQueryCompiler::compile_master_read`。工厂使用[双参数构造](../../modules/query/integration/src/native_read_planning.cpp)，没有传入共享 `PlanningHeapHost` | 标准实例不受 `has_shared_planning_owner()` 阻挡。显式共享宿主继续原链，保留缓存替换、失效和固定版本重读 |
| [QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) | 写入和内部维护读单独处理。普通执行优先使用 `job_plan_resolver`，解释只调用 `plan_resolver`。`SubmitCursorPlan` 和启用日志的普通 `SubmitPlan` 都走分区交付 | 两者使用同一 Master 准入判断。提交形式、主体名、方言和 SQL 文本均不能标识调用前端。合格普通读默认优先使用片段 |
| [编译入口](../../modules/query/integration/include/lemo/cli/query_preparation.hpp)与[现有资格检查](../../modules/query/native_planning/src/query/fragment_read.cpp) | `compile_isolated_read` 要求执行器，已有准入还覆盖分组、Join 和物化 CTE | 标准 Master 用单表资格限制范围，隔离实验保持原覆盖 |
| [读取准备](../../modules/query/integration/src/query_preparation.cpp)与[固定来源](../../modules/query/integration/src/read/fixed_sources.cpp) | 默认由元数据端规划扫描。Master 自行规划扫描时，部分分区表可产生待处理的文件选择器。标准链默认允许按 `ReadKey` 复用满足条件的计划配方 | 非空选择器继续原链，不能为了命中片段而丢弃。命中片段会跳过配方查找及插入，未证明重复查询变快 |

### 选择与失败边界

1. **请求用途。** 由应用组装明确区分普通执行和只规划解释。通用写准备、重写、导入、维护、Describe 和分析入口保持原样。通用 `operator()` 不按 `jobs` 自动分流。Master 默认执行资格判断，不改提交协议。
2. **共同准备。** 复用同一次 `SourceAccess::Read` 授权、快照核验、文件与行组收集、必要配置和取消检查。普通执行在 `check_read_request` 及 [bind_metadata_read_jobs](../../modules/query/integration/src/read/metadata_read_scope.cpp) 后、独立分区裁剪与配方查找前尝试。保留当前 `scope` 和 `fixed_jobs` 条件。解释复用只规划的读取作用域，不构造虚假执行器。
3. **准入。** 普通读由 `try_compile_scoped_fragment` 筛选固定单表的非物化、无聚合 SELECT，排除[已知不适用的投影](#typed-admission)，再用[优化前的 LP](#exec-13)核对直接列投影和可选过滤。逐位置核对投影，重复列的各个别名也必须保留可空性。Parquet 字段映射本身无法证明非空，输出要求非空时由标准规划按[映射列约定](../reference/catalyst-catalog.md)处理。沿用现有校验对排序、LIMIT、关闭所需规则、特殊布局及未决裁剪的处理。文件数、行组数、Task 数均不参与判断。[现有分片提供者](#fragment-split-admission)按原策略展开。
4. **唯一返回原链的位置。** 合法但资格不足时，继续使用当前 `fixed`、配置和作用域进入标准路径。已接纳的单表投影若被优化为空，直接交付带类型的零任务结果。不能捕获编译错误再试另一条链。授权、快照、绑定、分片覆盖或图校验失败均直接结束本次请求。
5. **选定后。** 成功编译的片段经原 `bind_final_read` 绑定执行生命周期，保留发布观察回调。执行、结果保留和归档错误沿现有失败与清理流程处理，丢失分区可在原 DAG 内补算。不得重新授权、重发 SQL 或构造第二个标准 Job。现有 `CachePartitionUnavailable` 仅用于持有缓存回退合同且命中具体缓存输入的请求。

[EXPLAIN](../reference/protocols/frontend-master.md#planning-only-explain) 不登记请求、不派发任务、不创建结果或消费租约。命中时在原规划前缀后写入 `read_path fragment`，按原解释流程释放作用域。[实际执行](../../modules/query/runtime/master/src/query/query_service.cpp)在安装计划时从 `definition.native_job->fragment` 取得路径，以 `query_state.read_path` 记入查询历史。按 `request_id` 与 `query_id` 关联。仅凭 `planning_path native`、结果相同或 Stage 数均无法证明命中片段。解释和执行各自固定来源，两次之间目录版本可能变化。

### 结果交付与验证范围

沿用[分区交付](../reference/result-storage.md)及 [Catalog 日志适配器](../../modules/application/src/result_journal.hpp)。Master 和 Worker 启动时认领代次，分页恢复目录并逐条加载记录。[Catalog 服务](../../modules/catalog/transaction/src/iceberg/service.cpp)校验所有者和更新内容。Master 在 `archive_result` 中先保存未提交历史，再逐文件核对 Worker 的键、身份、字节、摘要和到期时间，最后尝试写提交标记。写入结果未知时由恢复流程读取持久化状态，不能假设未提交并删除分区。保留原发布与取消仲裁，归档成功后才通知读取成功。

| 验证入口 | 可判定的行为 |
|---|---|
| [读规划](../../modules/query/integration/tests/native_read_planning_test.cpp)与[读对照](../../modules/query/integration/tests/native_read_comparison_test.cpp) | 共享宿主和未决选择器保留原路径。检查关闭必需规则、单文件拆分和小文件合并 |
| [native_fragment_archive](../../modules/query/integration/tests/duckdb_fragment_read.hpp) | 真实前端与受控读取对端。Master 编译入口覆盖两种分片、列裁剪关闭、隐式转换、优化为空、过期快照、取消和交付故障。核对未重交及请求释放 |
| [duckdb_frontend_fragments](../../scripts/e2e_duckdb_fragments.py) | 复用[进程夹具](../../scripts/spark_sql_cluster_fixture.py)的独立 Catalog、Master、两个 Worker 和前端，存储使用 WebHDFS 夹具。对照解释、实际路径、行袋、游标和归档。重复提交同一投影，两次都应命中片段。另在重启时关闭列裁剪，按原编号重新导出，再核对新查询进入兼容路径 |
| [元数据分页](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp)、[换盘恢复](../../scripts/test_pg_iceberg.py)与[对象存储重开](../../scripts/test_s3_managed.py) | 已有用例与本试点的受测范围分开。跨机宕机、Catalog 代次竞争、分页和不完整归档未在本次真实片段进程场景中注入 |

```sql
SELECT user_id, amount AS a, amount AS b
FROM slice_source
WHERE amount IS NOT NULL
```

按现有十行种子，预期无序结果为 `(1,4,4)`、`(1,6,6)`、`(2,10,10)`、`(4,12,12)`、`(4,-1,-1)`、`(NULL,7,7)`、`(0,50,50)`。加 `ORDER BY user_id NULLS LAST, amount LIMIT 2` 验证回到标准链，按序得到 `(0,50,50)` 和 `(1,4,4)`。不要通过关闭日志或指定单文件来制造对照。

**依据与取舍。** 核读固定 Spark 4.0.1 的 [QueryExecution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L167-L235)、[计划隔离用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/QueryExecutionSuite.scala#L169-L212)和[分析失败用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/QueryExecutionSuite.scala#L388-L399)。借鉴分析校验在先、规划与执行隔离和失败留在原阶段的约束。片段决策、固定读取和 Catalog 归档由 Lemo 负责。未运行上游测试。

### 默认路由验证

`f36f23dc5` 删除 Master 启动开关、编译选项及测试注入。两种分片布局的兼容对照直接使用通用编译器。Master 用例不再切换配置。报告 `20270101T115839Z-523bdd7e` 有 362 项通过，含集成检查 210 项、DuckDB 前端 102 项、默认路由 9 项、PG 查询 40 项和模块边界 1 项。默认路由用例分别观察解释、执行与标准读准备次数。重复投影生成不同请求编号并均走片段。重启时禁用列裁剪，旧结果按原编号重开，新投影走兼容链。

原先只有兼容规划回调记录[扫描分区事件](../reference/scan-planning.md)。扫描仍存在时，两条路径都经 [plan_read_partitions](../../modules/query/integration/src/native_read_planning.cpp) 调用一次原分片函数并记录本次结果。启用跟踪时，有扫描的单表片段执行和 EXPLAIN 各记录一次 `source_partitions`。扫描被消除时均无此事件。解释还要核对分区数与 Stage 任务数一致。提交 `6dde95a86` 对应的 `20270101T122208Z-573730d3` 通过 215 项，含 200 项集成检查、9 项默认路由、5 项 PG 分片策略和 1 项模块边界。未重复计算此前报告覆盖的场景。

### 原试点历史证据（当时默认关闭）

实现提交 `569f98357`，准入修正与用例补充见 `f143bb8b6`。以下是同一工作树的分批报告，重叠场景不累计。

| 报告 | 结果与处理 |
|---|---|
| `20270101T060303Z-c613f3d8` | 初始规划与归档对照 67 项通过 |
| `20270101T060426Z-0f7dd102`、`20270101T060521Z-a8962689` | 首轮进程用例在错误的仓库目录检查日志，6 项失败。按 Catalog 目录改为 `warehouse/data/result-journals` 后 6 项通过 |
| `20270101T060858Z-1b8996b8` | 十个入口中 307 项通过，含默认读的 102 项 SQL。另 1 项错误地预期 `amount = 5` 命中片段 |
| `20270101T061950Z-49056945` | 修正映射列和重复输出准入后，片段、归档、可空性、规划与执行对照、进程用例和模块边界共 236 项通过。进程用例逐项关闭集群，避免与回切集群并存 |
| `20270101T062215Z-ceeac1b4` | [前端绑定](../../modules/frontend/duckdb/tests/adapter_test.cpp) 31 项与进程场景 9 项通过。BIGINT 与整数常量比较保留了 `Cast`，该条件的解释与执行均走标准链。双列同时判空命中片段，零行结果仍有 Worker 归档。关闭试点重启后，原请求重新读出七行，新请求恢复标准链 |

**剩余范围。** 仍需评估重复查询跳过计划配方的影响，并验证跨机故障、归档异常和资源边界。普通聚合、Join、CTE 和更复杂 SQL 的生产放行分别决策。

<a id="exec-12"></a>
## EXEC-12 · 哪些中间表示可以退出

**首批已让命中片段的读跳过标准规划对象的构造。** 在 `ce005ea0e` 上，成功的单表片段已经绕过 Catalyst、SparkPlan 和 SQLPlanningRDD。直接删掉这些类不会再缩短这条路径，反而会影响尚未迁移的查询。下面按[信息归属](../design/planning.md#duckdb-plan-ownership)核对可达调用。范围是当前读入口及直接相邻消费者，没有证明全仓任一库已无引用。

| 对象 | 仍在使用它的代码 | 退出条件 |
|---|---|---|
| `NativeQueryBlock` 和表达式 | [前端](../../modules/frontend/duckdb/src/service.cpp)仅在普通提交时从根块返回结果列，认证提交复用已签名载荷中的公开列。[Master](../../modules/query/runtime/master/src/query/query_service.cpp)校验提交、保存请求、解码解释。[PG 计划句柄](../../modules/frontend/postgres/src/pg_plan_handle.hpp)也持有该类型 | [EXEC-13](#exec-13)已让接纳的读绕开关系块。写入、分析、其他客户端和不适用的读仍需分别迁移 |
| `SQLConf`、分区配置回调、计划和会话编号 | [读准备](../../modules/query/integration/src/query_preparation.cpp)仅在需要标准规划时调用 [prepare_standard_read](../../modules/query/integration/src/native_read_planning.cpp)，用于独立裁剪、配方复用和编译 | 已移出片段命中路径。标准链和显式指标仍有配置依赖 |
| Catalyst、SparkPlan、PlanningRDD | [compile_with_recipe](../../modules/query/integration/src/native_read_planning.cpp)在未复用配方时构造 Catalyst 树。常规 [QueryExecution::to_rdd](../../modules/query/execution/src/query_execution.cpp)、AQE 候选和固定终态均有执行消费者。[写入准备](../../modules/query/integration/src/query_write_preparation.cpp)沿用通用编译入口 | 排序、聚合、Join、CTE、写入输入等仍需合法计划。逐类验证可选规则关闭、空输入及结果布局后再退役对应生成器 |
| Dataset 描述、缓存与读取修订 | [缓存命令](../../modules/query/execution/src/datasources/v2/cache_table_exec.cpp)消费 Session 的 QueryExecution。[读取修订](../../modules/query/integration/src/native_coalesced_revision.cpp)仍读取 Shuffle RDD 血缘 | 未发现单表片段必须经过统一 Dataset 对象的依据。不能把数据集编号、缓存身份和 RDD 依赖一并删除。须验证缓存失效、固定版本重读和丢块补算 |
| 规划堆、应用上下文和指标 | [显式行数指标](../../modules/query/integration/src/fragment_job.cpp)仍用规划堆绑定。即使不计数，[片段 Job](../../modules/query/integration/src/native_job_compilation.cpp)仍取资源配置、调用位置、局部属性，并为 Hash 写端分配 Shuffle ID | 普通片段读无需执行指标专用绑定。移除整个上下文或 GC 前须另查共享宿主、指标和剩余规划对象的寿命 |
| EP、Stage、Task 与 Job | [CompiledQuery](../../modules/query/api/execution/include/lemo/query/compiled_query.hpp)继承 [ExecutionPlan](../../modules/query/plan/include/lemo/plan/plan.hpp)。片段展开已直接生成带端口的 Stage 和 Task。[Job 校验](../../modules/query/runtime/master/src/query/native_job.cpp)使用计划证明、父依赖及结果位置 | 当前单表路径没有另一棵逐算子 EP 树可删。保留任务图及执行绑定，避免为同一计算再建关系树 |
| 分片与 Worker | [两条读取路径](../../modules/query/integration/src/native_read_planning.cpp)共用 `read_split_policy` 和 `split_read_source`。[source_tasks](../../modules/query/native_planning/src/query/fragment_read.cpp)按分片提供者返回值建任务。[Worker](../../modules/cluster/worker/src/fragment_execution.cpp)恢复本次输入，交给 DuckDB 执行 | 保留 getSplit、小文件合并、行组切分和分区覆盖验证。文件、Task 和 Pipeline 的数量没有一一对应关系 |

### 第一批实现与验证边界

`0c49085d6` 将共同请求校验和策略记录放入 `check_read_request`。保留来源布局、查询、分区数校验和初始广播阈值归一化。只有继续标准规划时，才在 `prepare_standard_read` 内创建本次 SQLConf、配置回调及计划和会话编号。未改变分片、调度和结果协议。

[真实进程用例](../../scripts/e2e_duckdb_fragments.py)逐次读取 Master 的异步跟踪，分别等到 EXPLAIN RPC 或执行编译结束。每次有一组 CBO、LIMIT 和物理策略记录。以 `query.prepare_native_read` 统计标准准备，以 `read_path` 独立核对路由。命中片段的两种请求均为零次。已接纳后优化为空的投影也为零次。关闭列裁剪、带类型转换的过滤、排序、聚合、Join 和 CTE 均为一次。该计数仅针对本次读取准备，不能推论进程内已无任何 SQLConf 或规划堆分配。

[请求准备](../../modules/query/integration/tests/query_preparation_test.cpp)、[Master 交付](../../modules/query/integration/tests/duckdb_fragment_read.hpp)、[规划反例](../../modules/query/integration/tests/native_read_comparison_test.cpp)和[配方与映射列](../../modules/query/integration/tests/native_read_planning_test.cpp)补充核对原有取消、规则关闭、未决选择器和共享宿主行为。未对这些组合逐一做进程级计数，未比较性能。

**机制对照。** Spark 4.0.1 的 [QueryExecution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L199-L246)在需要时准备执行计划并包装 SQLExecutionRDD。[SPARK-28346](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/QueryExecutionSuite.scala#L169-L212)核对各阶段计划的隔离。这里保留按需构造和阶段隔离，片段直接生成任务图。未运行上游测试。

<a id="bound-column-reuse"></a>
### 第二批 · 复用绑定列和过滤条件

**前端输出。** 单表和双表投影的提交前处理见[第六批](#bound-submission)。普通请求只保存根块的结果 Schema。[认证提交](../../modules/frontend/duckdb/src/service.cpp)完成签名后，将同一组编码列转入游标响应。EXPLAIN 不携带结果列，超限回退不提前写入响应。

**固定来源。** [计划检查](../../modules/engine/duckdb/src/projection.cpp)按每个过滤表达式所在位置记录列绑定。[文件裁剪](../../modules/query/integration/src/read/fixed_sources.cpp)同步使用该树上的原始谓词和列位置，不再重新识别投影、聚合与 Join。元数据端仍只接收单个 BIGINT 等值条件，Master 自行规划扫描时仍由原策略决定是否跨 Join 键传播。借用的表达式仅在原树有效时读取，不进入凭证、表描述、统计记录或任务图。Master 恢复后独立检查，绑定真实文件后再核对 Binder 副本。跨树比较列位置和条件数量，不比较表达式地址。

**依据与待验收范围。** DuckDB 2.0.0 的 `LogicalGet::GetColumnBindings`、`LogicalJoin::GetColumnBindings` 和 `ExpressionIterator::EnumerateChildren` 分别提供扫描列绑定、连接两侧顺序和原表达式引用。核对了 `src/optimizer/pushdown/pushdown_get.cpp` 与 `test/optimizer/pushdown/{table_filter_pushdown,join_filter_pushdown}.test`。Lemo 只用这些绑定缩小候选文件范围，完整行过滤仍由 DuckDB 执行。[前端用例](../../modules/frontend/duckdb/tests/adapter_test.cpp)对照左右表宽度不同、重复字段 ID 与别名。[交接用例](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)对照恢复前后谓词、分组隐藏列、等值传播开关、快照失效和取消。新增代码未编译，项目与上游用例均未运行。

<a id="fragment-job-stages"></a>
### 第三批 · 用已校验的 Exchange 依赖组装 Job

**直接父依赖。** `51c7c1ec0` 让[读合同](../../modules/query/integration/src/fragment_job.cpp)在逐个 Task 核对端口和读范围后，直接生成 Job 的 Stage 列表。[运行信息绑定](../../modules/query/integration/src/native_job_compilation.cpp)不再从首个 Task 重新遍历依赖。写端编号沿用来源登记顺序，父依赖按读取端口排列。两个共享读口各自校验，只登记一个写端。窄依赖分组不增加 Shuffle。Join 后重新分组时，结果只依赖中间写端。空结果仍有一个无父依赖的结果 Stage。

**指标与上下文。** `476871611` 在整图与校验证明匹配后，直接读取[不可变任务模板](../../modules/query/plan/src/validation_build.inc)中的完整指标绑定，保留原计数器身份校验和每次执行独立的完成处理。只有显式统计输出行数才在此处使用规划堆和 SQLConf [绑定聚合状态](../../modules/query/spark_task/src/metrics.cpp)。应用上下文仍提供调用位置、资源配置、局部属性、Hash 写端的 Shuffle 编号和每次尝试的任务指标。[Master](../../modules/query/runtime/master/src/query/native_job.cpp)在执行前独立核对计划、来源和直接父依赖。getSplit、尝试选择和丢块恢复沿用原实现。

**上游依据。** 对照 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `DAGScheduler.scala` 中 Stage 创建、`getShuffleDependenciesAndResourceProfiles`、`handleTaskCompletion` 和 `updateAccumulators`，以及 `DAGSchedulerSuite.scala` 中共享 Shuffle、跨窄依赖寻找直接父级及重新提交后的累加器用例。保留直接依赖去重和结果不重复计数的约束。片段路径从受检端口取得依赖，无需重建 RDD 血缘。

**规划堆的实际使用方。** [生产 Master](../../modules/application/src/cluster.cpp)通过[应用工厂](../../modules/query/integration/src/native_read_application.cpp)创建读应用，不传共享规划堆。[标准规划](../../modules/query/integration/src/native_read_planning.cpp)在 `compile_with_recipe` 内按查询创建宿主和协作者，局部根句柄先于宿主释放。显式传入共享宿主时，`fragment_policy_allows` 排除普通片段路径，[读取准备](../../modules/query/integration/src/query_preparation.cpp)保留缓存失效后所需的固定来源。不能直接移除共享宿主分支。

**待验收。** [读对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)覆盖来源逆序、末个 Task 缩短读取范围、空结果、模板身份及重试计数。[交接对照](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)核对绑定结果对应的 Stage。[进程用例](../../scripts/e2e_duckdb_fragments.py)为每条 EXPLAIN 和执行请求分别检查标准准备、请求上下文捕获、宿主选择和默认根对象创建。当前夹具中片段路径预期各零次，标准路径预期各一次。计数不覆盖显式行数指标的局部绑定，也不证明宿主关闭时机。未编译或运行用例。[第四批](#aqe-read-replay)继续核对 AQE 和缓存失效依赖。

<a id="aqe-read-replay"></a>
### 第四批 · AQE 复用已验证的读取组和任务计算

**读取修订。** [Shuffle 读取](../../modules/query/adaptive/native/src/shuffle_reads.cpp)沿用同一份不可变计划。修订仅调整 Task 和输入坐标，DuckDB 计算、源文件切片和 Exchange 分桶保持不变。

| 场景 | 使用的数据和处理 |
|---|---|
| 上层已选定读取区间（`da074067c`） | 按拓扑顺序处理请求。未被前序修订改写的 Stage 直接读取快照内的分组分析。边界不变时返回原快照。前序修订已重绑的下游按当前输入重新分析。候选通过整图校验后才更新证明 |
| 下游窄依赖（`fa4ee9184`） | 转移合并前的 Task 列表，供后继核对原输出、完整覆盖和幸存 Task ID。无需再复制整个 Stage。按变体从快照读取计算模板，沿用单输入、逐行计算和输出一致性约束 |
| 按物化字节选择区间（`154d1268c`） | 保留选中输出、统计和完整读取域核验。只有至少一组确实减少区间时才复制执行图。未减少时不生成新版本 |

**仍需保留的依赖。** [标准 AQE](../../modules/query/integration/src/native_coalesced_revision.cpp)仍须核对原 Shuffle RDD、读取位置和当前选中物化。共享 Exchange 的不同出现位置可能选择不同区间，仅靠 Exchange ID 不能确定读取位置。[缓存回退](../../modules/query/runtime/master/src/query/query_service.cpp)只接受原计划引用的失效缓存分区，交付已发布后禁止回退。[重编译](../../modules/query/integration/src/query_preparation.cpp)保留固定表、元数据版本和分区选择，绕过缓存，复核使用的快照及输出 Schema。未删除相应的固定输入。

**丢块恢复。** [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)按失败输入和直接父依赖确认丢失输出。片段首次派发后重试复用已安装的读取区间。[提交修订](../../modules/query/runtime/master/src/recovery/execution_context.cpp)仍复核选中输出对象、代次和 Attempt。本批不改变恢复流程和状态归属。

**依据与验收。** 对照 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `CoalesceShufflePartitions.apply`、`collectCoalesceGroups`、`AdaptiveQueryExecSuite` 空输入和显式分区数用例，以及 `DAGScheduler` 的 FetchFailed 处理和 `DAGSchedulerSuite` 补算用例。沿用兼容分组、无变化时保留原图和失效后按选中输出补算的约束。Lemo 用自身的计划快照和按 Task 绑定的读范围。[dataset](../../modules/query/runtime/master/tests/dataset_test.cpp)新增未变化及非法请求、两级窄依赖、跨 Stage 稀疏编号与统计验证用例。[片段交付](../../modules/query/integration/tests/native_read_comparison_test.cpp)已有共享读取、单侧丢块和过期安装用例。未编译或运行，未测量性能。写入输入见[第五批](#write-plan-reuse)。

<a id="write-plan-reuse"></a>
### 第五批 · 在已有任务图上绑定表写

[写入准备](../../modules/query/integration/src/query_write_preparation.cpp)直接使用已绑定的语句输入。只有保留原文件的导入需要补充 Parquet 物理读取 Schema，才复制该查询。写入仍使用标准规划，尚未接入前端 LP 认证提交。

| 变更 | 保留的约束 |
|---|---|
| `99293be4f`、`92ef3e1a2` 删除两处整图复制、临时输出描述和端口重建 | [输出绑定](../../modules/query/lowering/physical/src/output.cpp)把完整 TableOutput 放在原结果 Stage 上。拒绝时撤回该输出。已有 Job 必须匹配原定义，没有 Job 时核对输入证明或重新校验。无源空结果仅在独占的写入准备中适配，失败后丢弃并结束生命周期 |
| `d594a69bd` 复用[已校验计算](../../modules/query/plan/src/validation_build.inc) | 读写使用不同的任务模板。每个变体的片段必须与缓存完全一致才能共用计算。写入的字段、存储映射、目的地、分区与 UPDATE 标记仍须通过[任务绑定校验](../../modules/cluster/protocol/include/lemo/protocol/detail/task_binding_validation.hpp) |
| `3cab161b8` 删除普通写入的查询副本，转移目标 Schema | 不改变源快照、getSplit、准备 Job、选中 Attempt 和[事务交接](../design/managed-tables.md#与前端计算的交接) |

**上游依据。** Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `DataWritingCommand.query` 和 `logicalPlanOutputWithNames` 使用已分析的子查询，按位置绑定输出名称。`CreateTableAsSelectSuite` 覆盖写入失败时 Job 中止。Lemo 复用 DuckDB 计算并单独绑定目标字段 ID，事务提交与中止仍由现有元数据链处理。

**待验收。** [query_write_preparation](../../modules/query/integration/tests/query_write_preparation_test.cpp)覆盖错误目的地、过期输入、失效片段及读写模板隔离。[Dataset.NativeRange](../../modules/query/runtime/master/tests/dataset_test.cpp)核对多阶段输出绑定与拒绝。[导入夹具](../../scripts/e2e_deployment.py)核对保留文件和缺失字段 ID。未编译、未运行用例。

<a id="bound-submission"></a>
### 第六批 · 复用绑定结果，统一 LP 导出和恢复

| 阶段 | 已删除的重复处理 | 保留的约束 |
|---|---|---|
| `9d12583c0` [前端](../../modules/frontend/duckdb/src/adapter.cpp)和[列检查](../../modules/engine/duckdb/src/projection.cpp) | 无交接凭证时跳过单表 LP 检查。单表和 Join 按 SELECT 顺序读取直接列，不再为根投影构建列绑定映射。单表、双表和共享 CTE 共用交接入口 | 交接成功不建关系块。提交前放弃交接时，沿用已检查的输出和原 Binder。直接列复用源位置，聚合按绑定引用区分 MIN、MAX 及重复输出。中间投影仍按层更新列绑定 |
| `2525ed298` [扫描替换](../../modules/query/native_fragment/src/fragment_sources.cpp)和[恢复](../../modules/query/native_fragment/src/fragment_restore.cpp) | 删除双表两端各自寻找 Join 的逻辑和恢复后按子树重新收集端口的步骤 | 先核对两侧扫描，再临时替换。导出失败或返回时恢复原树。Master 在接收端核对来源、字段和左右端口次序，结构相同也不能互换 |
| `6d65f1457` [接收端优化](../../modules/query/native_planning/src/query/fragment_read.cpp) | 删除仅供用例调用的单表恢复入口 | 真实来源统计在恢复后安装。优化前按原树核对 Binder 副本，环境不一致直接拒绝 |

**上游依据。** 对照仓库固定的 DuckDB 2.0.0 源码包。核对了 `plan_select_node.cpp`、`plan_joinref.cpp` 和 LogicalGet、LogicalProjection、LogicalJoin、LogicalAggregate 的 `GetColumnBindings`。直接使用绑定位置和聚合引用。按 `LogicalOperator::Copy`、`LogicalOperatorDeepCopy` 和 `Planner::Optimize` 区分序列化、重新分配表索引和优化。查阅了 `test_group_by_alias.test`、`test_group_by_error.test`、`cte_colname_issue_10074.test`、`test_plan_serialization.cpp` 和 `cte_statistics_propagation.test`。Lemo 另行校验 Catalog 身份、接收端环境、端口和公开类型，保留整数 SUM 的 DECIMAL(38,0) 输出。

**待验收。** [前端用例](../../modules/frontend/duckdb/tests/adapter_test.cpp)覆盖无凭证与放弃交接后的请求一致性、字段身份及分组 Join 的聚合引用。[跨实例用例](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)覆盖导出失败恢复、端口互换、扫描估算和设置不一致。未编译、未运行。

<a id="checked-read"></a>
### 第七批 · 普通读共用请求校验，按需构造扫描

**校验范围。** `cb934cc39`、`e97883991` 将一次普通读编译的结构校验放在[读准备](../../modules/query/integration/src/query_preparation.cpp)。片段准入、构建及未接纳后的标准规划同步借用同一个受检请求。独立入口和缓存失效后重新编译各自校验。校验结果不进入缓存或 Job。编码、来源快照、列类型、分片覆盖及新生成计划仍按各自合同检查。

**固定来源。** `e5292b062` 删除[标准规划](../../modules/query/integration/src/native_read_planning.cpp)为覆盖 Parquet 映射而复制的整份查询。子查询与集合分支共用来源索引，[创建扫描表](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp)时按固定快照应用映射，每次引用保留自己的列身份。命中可直接恢复的结果计划时跳过扫描构造与逻辑计划翻译。沿用原有 getSplit 和分片分配。

**依据。** 对照 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `QueryExecution.lazyAnalyzed`、`CheckAnalysis`、`DataSourceV2Relation.create/newInstance` 和 `QueryExecutionSuite`、`DataSourceV2Suite` 中的失败、计划隔离、自连接及裁剪用例。这里复用单次请求的校验结果，保持引用身份独立，沿用同步调用与失败传播，无需引入跨阶段的惰性分析缓存。

**待验收。** [片段入口](../../modules/query/integration/tests/native_read_comparison_test.cpp)核对独立调用时的拒绝和重新提交，[标准规划](../../modules/query/integration/tests/native_read_planning_test.cpp)核对取消优先、分析模板拒绝及 UNION ALL 两支的映射与独立列身份。[DuckDB 进程用例](../../scripts/e2e_duckdb_fragments.py)分别对 EXPLAIN 和执行记录入口校验、标准规划构建和结果复用次数。[PG 常驻实例用例](../../scripts/pg_resident_lifecycle.py)复用已有的重复查询，要求首次构建一次，命中后零次，关闭复用时再次构建。未编译、未运行。

<a id="typed-admission"></a>
### 第八批 · 在创建片段连接前排除不适用的投影

**普通读。** `9ec9e65ef` 将[单表 Job](../../modules/query/native_planning/src/query/fragment_read.cpp)的计算列和需要标准绑定的过滤条件提前交回标准规划。过滤中的 INTEGER 字面量拓宽至 BIGINT 仍可继续。提前退出时检查取消，沿用[固定来源准备](../../modules/query/native_planning/src/query/query_sources.cpp)和[来源合同](../../modules/query/native_fragment/src/fragment_sources.cpp)核对快照、字段、行数和范围，不创建片段连接、不注册扫描、不申请分片。真正进入片段绑定后仍由 DuckDB 决定列来源与类型，错误直接传播。认证 LP、通用片段编译与 getSplit 不变。

**入口和输出。** `caae618ef` 删除合并请求检查与标准配置的旧 C++ 函数，调用方按[当前入口](../reference/modules.md)分别使用 `check_read_request` 与 `prepare_standard_read`。`3c01b95f0` 仅在需要将 HUGEINT 转为 DECIMAL(38,0) 时构造额外的[结果投影](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp)。同一输出或同一集合分支内的转换共用输入索引，各分支仍保留独立属性。

**依据。** 核读 DuckDB v2.0.0 的 `bind_table_function.cpp`、`bind_cast_expression.cpp`、`aggregate/distributive/sum.cpp` 和 `test_table_function.test`、`old_implicit_cast.test`、`test_sum.test`。表函数的列信息、转换与整数 SUM 的原生类型仍由 DuckDB 绑定。对照 Spark 4.0.1 的 `namedExpressions.scala` 和 `NamedExpressionSuite`，实际输出别名保留独立身份。提前筛选和对外 DECIMAL 映射归 Lemo。

**待验收。** [进程对照](../../scripts/e2e_duckdb_fragments.py)分别核对 EXPLAIN 和执行的 `fragment.compile_read` 次数。[读编译用例](../../modules/query/integration/tests/native_read_comparison_test.cpp)覆盖失效快照、空来源统计冲突和取消，[来源用例](../../modules/query/native_planning/tests/source_bridge_contract_test.cpp)通过实际固定入口核对布局和重复注册，[输出用例](../../modules/query/native_planning/tests/catalyst_query_test.cpp)核对重复 SUM 前后的列位置。未编译、未运行。

<a id="job-admission"></a>
### 第九批 · 通过候选检查后再准备 Job

**普通读。** `96080aff7` 让[候选查询、Master 编译和直接构造 Job](../../modules/query/integration/src/fragment_job.cpp)使用同一个[准入入口](../../modules/query/native_planning/src/query/fragment_read.cpp)。第八批已能提前排除的投影仍检查固定来源和取消，跳过 Job 合同、输出指标和片段连接。通过初筛的请求才保存独立校验信息，仍可能在 DuckDB 绑定或优化后退出。已提交的认证 LP 继续独立复核，恢复失败直接报错。

**共享读取。** `34c0db552` 将共享定义、两个显式引用、内连接或 UNION ALL 的结构检查合并。独立编译允许两个逐行分支，分布式 Job 对分组分支另核对同一分组键、字段和可空性。`ec77988e1` 按分支顺序分配可用端口，跳过固定扫描和两个读者占用的端口，去掉为分配端口复制的整组列定义。前端导出、Master 恢复和 Job 校验共用绑定来源到任务字段的映射，接收端仍从固定来源读取物理布局与统计。

**结果。** `e86168468` 将展开入口和分布选项收回编译文件。普通读同步绑定时借用输出列，进入 getSplit 前保存最终结果字段。[Job 合同](../../modules/query/integration/src/fragment_job_contract.hpp)独立保存预期字段，按位置核对实际图。文件合并、行组拆分和 Task 分配仍由原分片提供者负责。

**依据。** 对照 DuckDB v2.0.0 的 `Planner::CreatePlan`、`plan_cte.cpp`、`union_all_projection_pushdown.test` 和 `materialized_cte_sibling_column_pruning.test`，保留绑定输出及按定义识别共享读者的约束。对照 Spark 4.0.1 的 `DAGScheduler.handleJobSubmitted` 和 `DAGSchedulerSuite` 中的取消与零分片用例。Lemo 在准备 Job 前检查取消，已证明的空结果沿用零任务交付。没有迁移调度器或改动恢复流程。

**待验收。** [进程用例](../../scripts/e2e_duckdb_fragments.py)对照普通读保存合同与编译片段的次数。[读编译用例](../../modules/query/integration/tests/native_read_comparison_test.cpp)覆盖提前退出、反向分支、五个独立端口及分片回调后的输出和快照。未编译、未运行。

<a id="read-finalization"></a>
### 第十批 · 普通读与恢复的 LP 共用优化和执行图校验

**来源。** `368881e5e`、`1f6d99212` 将普通查询的扫描绑定留在构造 QueryNode 的模块内。恢复 LP 时，[RestoredScan](../../modules/query/native_planning/src/query/query_sources.cpp) 从绑定关系生成一次任务列和 DuckDB 代理，用同一端口恢复计划并安装接收端统计。扫描代理没有字段 ID、可空性与快照，因此固定来源返回后仍核对完整关系。两种入口共用[统计提取与安装](../reference/optimizer-statistics.md)，连接键、分组键的范围限制不变。

**优化。** `7c41de96b` 在 [try_optimize_bound_read](../../modules/query/native_planning/src/query/fragment_read.cpp) 中统一事务、Planner、优化前的形态复核、类型解析和环境检查。普通读构造查询，恢复路径通过接收端 Binder 复制已有 LP。原树与副本的引用位置一致后，沿用优化前的统计列顺序，整图校验成功后才交给调用方。

**执行图。** `a96bf54ec`、`adc118501` 让普通扫描、共享分组和零任务结果都经 `finish_plan` 指定结果 Stage、推导读取组并校验。Job 保留验证结果，独立编译沿用完整校验。输入列移交片段后，从该片段读取来源位置来连接分片和 Exchange。保留原 getSplit、任务编号、广播方向和独立的 Job 合同。

**依据。** 核读 DuckDB v2.0.0 的 `LogicalGet::EstimateSourceCardinality`、`Planner::Optimize` 和 `test/api/test_plan_serialization.cpp`。沿用当前连接的表函数统计、接收端 Binder 和 DuckDB 优化器。Lemo 负责固定来源、分片和执行图，未改变调度、Shuffle 或恢复状态。

**待验收。** [来源用例](../../modules/query/native_planning/tests/source_bridge_contract_test.cpp)检查非法统计不发布扫描。[交接用例](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)检查字段身份、可空性、两种接收端行数、分片失败后统计列不被覆盖及空图校验。[Join 对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)核对反向注册后两种策略的来源顺序。未编译、未运行。下一步检查片段编码和任务组装间的来源签名与载荷副本，保留 Worker 独立校验。

<a id="exec-13"></a>
## EXEC-13 · DuckDB 前端与 Master 共用一次绑定的 LP

**实现已接通，尚未统一编译和运行验收。** 同一套[认证交接协议](../reference/protocols/frontend-master.md#authenticated-duckdb-lp)覆盖一个固定来源或两个不同的固定来源。未配置密钥时，DuckDB Frontend 仍可走普通提交。

### 从一次绑定到片段 Job

1. [前端服务](../../modules/frontend/duckdb/src/service.cpp)取得有序的 ReadContext。[bind_read](../../modules/frontend/duckdb/src/adapter.cpp)在 Binder 存活期间检查未优化的 LP，取得去重后的公开列名、类型与可空性。符合条件时，[导出器](../../modules/query/integration/src/fragment_job.cpp)将临时表扫描替换为可恢复的来源端口，直接交接 LP。提交前未接纳时，原绑定仍可用于生成 NativeQuery。
2. [接收端](../../modules/query/integration/src/query_preparation.cpp)在凭证验证后重新授权。[片段编译](../../modules/query/native_planning/src/query/fragment_read.cpp)在 Master 的连接恢复 LP，先核对来源、输出和分组或连接键，再按过滤条件固定读取范围。绑定真实扫描统计后，按原始列位置复核副本，交 DuckDB 优化。Master 不重新解析业务 SQL。
3. 单表分组在完整本地输入上执行，跨任务时按键交换。双表单键 BIGINT 内等值 Join 后的分组只在分布证明成立且允许复用时沿用原分布，否则按分组键重新交换。Job 复核图和端口，文件合并与行组拆分始终归 getSplit。

[绑定检查](../../modules/engine/duckdb/src/projection.cpp)接纳直接列投影、受支持的行过滤，以及按一个 BIGINT 直接列分组。分组可以只返回键，也可含 COUNT(*)、COUNT、SUM、MIN、MAX，带参数时限 BIGINT 直接列。无聚合调用时仍记录分组键，重复投影保留各自输出位置。多键、全局聚合、多个分组集、HAVING 和聚合 DISTINCT 继续走普通提交。

**只输出键的依据。** DuckDB 2.0.0 的 [Select 规划](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/binder/query_node/plan_select_node.cpp)在有分组表达式时创建聚合，[逻辑聚合](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_aggregate.cpp)先生成组键绑定，[物理规划](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_aggregate.cpp)按是否有组键区分全局聚合。对照[分组测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/group/test_group_by.test)与[无聚合调用的 NULL 分组](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/group/test_group_by_null_length.test)。Lemo 仅保证同键行到达同一计算片段，分组和 NULL 语义由 DuckDB 执行。未运行上游测试。

<a id="bound-cte-groups"></a>
### 共享 CTE 的两个读口

[前端](../../modules/frontend/duckdb/src/adapter.cpp)复用已核对的词法作用域。一个普通 CTE 直接投影一个固定来源，两个读口各引用一次。先核对同一 BIGINT 定义输出位置，再映射到扫描列。不同位置即使来自同一个底层字段也不共用分布。

- **双分组**各按该位置分组，再按位置 UNION ALL。可返回组键、COUNT(*)、COUNT、MIN、MAX，参数限 BIGINT 直接列。两个分支按位置合并可空性。
- **自连接**按该位置做单键内等值 Join。允许反写等式、重排及重命名两侧直接列。严格等号排除 NULL 键，重复键保留所有配对。两侧输出和统计引用分别编号，指向同一张表的同一份快照。

分支过滤、SUM、集合去重、额外连接条件和不同键位等形态仍走普通提交。

候选在一个 Binder 中绑定，只有定义里的扫描替换为来源代理。两个引用的表编号各自独立，定义编号相同。接纳时不生成关系块，导出后被拒绝则从同一棵树生成普通请求。未通过形态检查的候选可在提交前退回逐块绑定。接收端在固定文件前和 Binder 复制后分别核对定义、两个引用、键位置和输出。统计引用按两个分支的顺序映射回真实来源。

[展开器](../../modules/query/native_planning/src/query/fragment_read.cpp)只给原 getSplit 一个扫描域。单任务保留完整 DuckDB 树。多任务复用[现有共享图](#fragment-shared-job)，两个读口共享一个 Hash 写端。分组各自计算后进入 UNION ALL，自连接在同一任务内读两次对应桶，由 DuckDB 完成配对。[Job 校验](../../modules/query/integration/src/fragment_job.cpp)分别核对两条读取依赖后才合并重复父节点。任务重试和回收规则不变。

[单来源凭证](../reference/protocols/frontend-master.md#authenticated-duckdb-lp)单独签入共享自连接权限。强制右侧广播或关闭 JoinOrder 时，前端在提交前放弃该形态的 LP 交接，单表和双分组仍可交接。Master 以签发时留存的权限和当前策略复核，在固定文件前拒绝越权自连接。提交后不再改送普通请求。

**上游依据。** DuckDB 2.0.0 的 `bind_cte_node.cpp`、`bind_basetableref.cpp` 与 `plan_setop.cpp` 分别维护定义、引用及集合对位。`serialize_logical_operator.cpp` 保存 CTE 编号和物化属性，`logical_operator_deep_copy.cpp` 同步重映射引用与定义，`cte_inlining.cpp` 保留强制物化。核对 `test/sql/cte/materialized/test_cte_materialized.test` 和 `test/optimizer/materialized_cte_sibling_column_pruning.test`。另核对了 `plan_joinref.cpp` 的 `CreateJoinCondition`、`plan_cte.cpp` 和 `test/sql/cte/materialized/test_cte_hash_join_exchange.test`。沿用 DuckDB 的独立引用编号和等式左右归一化。JoinOrder 限制只影响 Lemo 的交接选择。这里仅对已证明可共享的直接投影固定物化，计算保留在 DuckDB，跨任务复用 Lemo 现有 Exchange。未执行上游测试。

**待验收。** [前端用例](../../modules/frontend/duckdb/tests/adapter_test.cpp)对照别名、拒绝与普通请求。[跨实例用例](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)覆盖引用错绑、公开列可空性、单任务和多任务结果。[凭证用例](../../modules/query/runtime/master/tests/coordinator_admission_test.cpp)覆盖标志篡改和重放。跨实例用例还检查无权提交与策略变化均不选择文件。[进程用例](../../scripts/e2e_duckdb_fragments.py)核对一次扫描、合并依赖、分组与自连接的 NULL 和重复键语义，以及强制广播或关闭 JoinOrder 时自连接和单表分组的不同路径。本批未编译或运行。

### 普通提交为什么仍需再次绑定

未选择认证 LP 时，[客户端](../../modules/cluster/client/src/cluster.cpp)提交 NativeQuery。[Master](../../modules/query/native_planning/src/query/query.cpp)仍需从关系块构造 QueryNode，以真实来源重新绑定。多作用域查询不能假定前端已经持有可整体导出的一棵树。

### 为什么直接复制临时表计划不够

核对固定 DuckDB v2.0.0。[Planner](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/planner.cpp#L191-L210)由 Binder 取得逻辑树、名称和类型。[LogicalGet](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_get.cpp#L343-L445)按表函数恢复绑定数据。普通 [TableScanDeserialize](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/table/table_scan.cpp#L1149-L1186)在目标 ClientContext 按限定名查目录。目标连接没有此前的临时表，单凭同名同类型的表也无法证明快照和字段 ID 相同。上游[计划复制用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/api/test_plan_serialization.cpp#L21-L75)即使附加另一数据库，复制与再优化仍用同一个连接。未执行上游测试。

Lemo 已有更接近目标的机制。[来源代理](../../modules/query/native_fragment/src/fragment_sources.cpp)保存端口、身份、列名、类型及切片标记，恢复时与连接注册表核对。[片段输入校验](../../modules/query/native_fragment/src/fragment_restore.cpp)检查实际扫描、列绑定与端口。[现有测试](../../modules/query/native_fragment/tests/input_contract_test.cpp)覆盖过期身份、错误布局和重试时复验。代理自身没有完整的 Catalog 快照、字段 ID、公开可空性及授权证明。普通读在片段编译前从请求构造 [ReadContract](../../modules/query/integration/src/fragment_job.cpp)。认证路径提前固定来源和公开结果，在 `compile_bound_projection` 成功后结合已核验的分组键和连接角色构造合同。两种入口均从图外取得预期字段和快照，授权由外层负责。

### 跨实例恢复的实验依据

[PlanHandoff](../../modules/query/integration/tests/duckdb_plan_handoff.hpp) 在 `native_read_execution_comparison` 中用具名用例验证交接。现有前端 `prepare_read` 和片段 Job 提供执行对照，手写预期以双向 `EXCEPT ALL` 检查行与重复次数。实验没有修改[前端运行库](../../modules/frontend/duckdb/runtime.cmake)。

1. 实例 A 用临时视图引用注册的来源代理，绑定 SELECT 后在优化前序列化 DuckDB 逻辑树，带出结果名称、类型和绑定环境。测试函数返回时实例与连接被销毁。普通临时表对照在 B 端恢复时报告目录项缺失。通过 [ErrorData](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/error_data.cpp#L29-L91) 核对类别为 CATALOG、原因为 MISSING_ENTRY、名称为 orders。
2. 实例 B 通过 [RestoredScan](../../modules/query/native_planning/src/query/query_sources.cpp) 注册来源代理，在本地事务中恢复 LP 并校验环境、列位置、类型和输入。确认扫描和分布键后，核对固定来源，在原端口安装接收端统计。通过 [copy_native_logical_plan](../../modules/query/native_fragment/src/fragment_plan_copy.cpp) 用新 Binder 分配表编号，经共用入口运行 DuckDB Planner::Optimize，复核端口并编码 Worker 片段。B 的计算入口没有业务 SQL、QueryNode 或整段查询的 `CreatePlan` 调用，仍有图复制和函数恢复成本。
3. [try_expand](../../modules/query/native_planning/src/query/fragment_read.cpp) 直接消费恢复的 LP 和固定来源，用[原分片提供者](../../modules/query/integration/src/native_read_planning.cpp)生成 Task。测试用例独立提供固定关系描述和公开输出，[ReadContract](../../modules/query/integration/src/fragment_job.cpp) 据此校验已通过计划检查的图。关闭 B 后按原协议派发给 Worker。先执行恢复图，再编译现行前端对照查询。合并两个小文件得到一个任务，判非空返回七行。只把谓词改为判空，得到一行 `(2,NULL,NULL)` 和两行 `(3,NULL,NULL)`。两列各自都有 NULL，同时判空则交付保留列结构的零行文件。另一份 4096 行文件按真实页脚拆成两个各 2048 行的任务，共返回三行，含跨行组的重复行。
4. 同一份无过滤 LP 分别交给两个注册了 10 行与 4096 行的实例。按 DuckDB [统计传播](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/statistics/operator/propagate_get.cpp#L142-L147)与[来源估计](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_get.cpp#L305-L321)的分工，优化后直接检查扫描节点已标记的估计值，分别为 10 和 4096。断言前不调用可能重新计算的估计接口。
5. 端口、结果别名位置和 `default_order` 不匹配被拒绝，正确输入仍可恢复。未验证任意函数、扩展或所有配置项。另用改变字段 ID 或快照的独立 ReadContract 验证拒绝同一张合法图。这两项保护来自请求与执行图的交叉核对，原生扫描代理本身无法提供。

### 第二批的分片和回切边界

分片提供者仍然决定一个任务读取哪些文件或行组。两个小文件合并和单文件按行组拆分均只调用一次提供者。另一用例关闭小文件合并，第一次故意漏掉一个分片，覆盖校验必须拒绝。用同一 LP 在新实例重新展开后保留提供者给出的任务编号 19、7，并实际交付四行。该用例验证重新规划，不涉及调度器重试。

| 触发条件 | 当前处理与证据 |
|---|---|
| 仍有扫描，运行时过滤后零行 | 调用一次 getSplit，Worker 交付有类型的空文件。不得根据结果行数取消任务 |
| 优化后为 `LOGICAL_EMPTY_RESULT`，外层只有可剥离的投影或过滤 | 恢复实验与现行 [Master 对照](../../modules/query/integration/tests/duckdb_fragment_read.hpp)均对已接纳的单表投影生成[零任务结果](#empty-projection)，不取分片。Master 将结果归档为 `sealed_empty` |
| 禁用必要规则、带未决分区选择器或请求带排序和 LIMIT | [准入检查](../../modules/query/integration/src/native_read_planning.cpp)提前返回未接纳。[读取作用域](../../modules/query/integration/src/query_preparation.cpp)保留授权、快照和原查询，再准备标准规划。该判断来自现行入口，跨实例实验尚未接入此入口 |
| 快照或字段身份过期、输出错误、分片覆盖缺失 | 直接报错，不能转换为未接纳。即使谓词恒假，前两类检查也在取得分片前生效 |

**上游依据。** DuckDB v2.0.0 的[过滤下推](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/pushdown/pushdown_filter.cpp#L9-L25)与[空结果传播](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/empty_result_pullup.cpp#L70-L89)消除不可能返回行的扫描，另核读[常量折叠用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/optimizer/constant_folding.test)。Lemo 只识别优化后已消失的扫描。Spark 4.0.1 的 [FilePartition](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala#L52-L80) 和[小文件用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala#L49-L68)按实际分组决定任务。Lemo 沿用原 Parquet 行组与打包策略。未运行上游测试。

### 第三批 · 先判断规划条件，再检查计算形态

[fragment_policy_allows](../../modules/query/integration/src/native_read_planning.cpp) 只读取规划宿主、分区预算、配置和未决文件选择器。现行 `is_fragment_candidate` 复用这一判断，仍须继续检查关系块、策略和来源。通过策略检查不能替代授权、形态准入或快照核对。

在跨实例测试中，夹具使用可信的单表计划，独立提供固定来源和输出，由接收端判断投影资格。用回调统计向 B 交接 LP 的次数和分片提供者的调用次数。这里的交接是同机测试内传值，生产 RPC 仍使用 NativeQuery。

| 条件 | LP 交接次数 | getSplit 次数 | 处理 |
|---|---|---|---|
| 禁用过滤下推或列裁剪、有未决文件选择器、强制单分区或自定义来源布局 | 0 | 0 | 策略不接纳，不调用选择器或布局回调。实验未执行兼容规划 |
| 非法分区数，即使另有未决选择器 | 0 | 0 | 直接报错 |
| 单表投影仅关闭 Join 顺序优化 | 1 | 1 | 沿原策略展开任务 |
| 已接纳的投影优化为空 | 1 | 0 | 构造带列类型的零任务结果，保留固定快照 |

普通请求由 `check_read_request` 先检查来源布局，自定义布局会以 `0A000` 拒绝。共享规划宿主在[读应用用例](../../modules/query/integration/tests/native_read_planning_test.cpp)中分别核对策略检查和候选筛选均拒绝。单表策略不能外推到 Join 或共享关系。接收端只有在配置、固定来源和选择器信息齐备后才有条件提前判断，前端不能自行假定这些信息。

### 第四批 · 由绑定后的 LP 决定是否展开单表 Job

[候选筛选](../../modules/query/integration/src/native_read_planning.cpp)只核对请求、策略和来源。单表路径删除了旧的谓词白名单和从投影表达式推断输出可空性的逻辑。原协议还要检查列引用上的可空标记，DuckDB 的 ColumnBinding 不带该字段。[普通读提前筛选](#typed-admission)排除计算投影、过滤中的 Scalar 和不符合下表字面量约定的 Cast，包括嵌套调用。共享 CTE、分组和 Join 保留各自的准入条件。裸片段编译仍允许独立实验使用更宽的表达式范围。

[try_optimize_bound_read](../../modules/query/native_planning/src/query/fragment_read.cpp) 在当前连接创建 Planner。普通请求调用 CreatePlan，恢复路径在接收端 Planner 上重编号并安装恢复的 LP。两者在同一处判断资格，再调用 Planner::Optimize。接收方无需为资格判断额外绑定一次 SQL。授权、固定快照、输入签名和结果列由调用方独立提供或校验。

| 检查点 | 判定与后果 |
|---|---|
| 优化前的投影和过滤 | 仅接纳单一扫描上的直接列、常量比较、列比较、空值检查及 AND / OR 组合。计算投影、其他函数、列上的类型转换、排序和 LIMIT 未接纳。不能先把表达式折叠成常量再决定 |
| 列来源 | 按扫描的 GetColumnIds 找到固定列。每层投影用输入绑定产生新的输出绑定，过滤保留子节点绑定。按最终槽位逐列核对类型和可空性，允许重排和多次引用同一列。映射列没有独立非空证明时不能承诺非空 |
| 字面量 | 允许同类型常量、定型 NULL 和 INTEGER 字面量到 BIGINT 的无损拓宽。后者由[绑定检查](../../modules/engine/duckdb/src/projection.cpp)核对 DuckDB 内置转换实现，排除 TRY_CAST。普通请求重建已声明类型的常量另按 `TypedRequest` 规则检查。见[配置示例](../reference/configuration.md#single-table-fragments) |
| 晚期未接纳 | 优化前不满足条件时在 getSplit 前返回，清除旧校验凭据。现行 Master 继续在本次授权和快照下使用原请求做兼容规划，不重交。绑定、取消、来源和分片错误继续传播 |

**上游依据。** 核读 DuckDB v2.0.0 的 [LogicalGet](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_get.cpp)、[LogicalProjection](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_projection.cpp)、[LogicalFilter](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_filter.cpp)、[Planner](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/planner.cpp)、[比较绑定](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/binder/expression/bind_comparison_expression.cpp)、[类型转换](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/expression/bound_cast_expression.cpp)、[整数用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/binder/integer_literal_binding.test)、[值到表达式](https://github.com/duckdb/duckdb/blob/v2.0.0/src/parser/expression/value_expression.cpp)、[字面量往返用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/common/test_value_to_expression.cpp)和[计划复制用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/api/test_plan_serialization.cpp)。复用上游的绑定和优化策略，Lemo 仅限定可按切片独立计算的范围并复核固定来源与公开结果。未执行上游测试。

**对照范围。** [同一组 SQL](../../modules/query/integration/tests/duckdb_plan_handoff.hpp) 分别经过现行前端提交结构与可信 LP 恢复，核对是否展开、校验凭据及分片调用次数。另以可空与必填两列换序、重复别名和 Parquet 映射区分列号与表字段。[Master 用例](../../modules/query/integration/tests/duckdb_fragment_read.hpp)检查有转换的谓词只提交一次且结果正确。[兼容函数用例](../../scripts/spark_sql_value_cases.py)在没有排序和 LIMIT 的单表请求中检查投影和过滤内的 REVERSE。后两类通过原请求运行，未验证跨 RPC 只传 LP。

<a id="empty-projection"></a>
### 第五批 · 单表投影优化为空时直接交付

**如何判断。** [片段展开](../../modules/query/native_planning/src/query/fragment_read.cpp)只看 DuckDB 优化后的 LP。已接纳、逐行、无显式输出计数器的单表投影沿一元投影和过滤下探，叶子为 `LOGICAL_EMPTY_RESULT` 时保留这份有类型的计划。仍检查固定快照和行组覆盖，损坏输入报错，既不请求分片也不转入兼容规划。仅有行数估计、数据文件为空、运行时过滤掉所有行都不能据此消除扫描。多输入、分组、显式计数和不带 Job 凭据的编译入口不新增该能力。

**任务图与交付。** [Job 校验](../../modules/query/integration/src/fragment_job.cpp)用编译前保存的来源、端口、字段、快照和公开结果核对整图。消失的来源身份只用于核对，不注册成运行时端口。图只有一个 Result Stage，无父节点、Exchange、Task 和结果文件。[Master](../../modules/query/runtime/master/src/query/native_job.cpp)沿用 [Coordinator::finish_empty](../../modules/query/runtime/master/src/query/coordinator.cpp) 和 [QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 的发布与恢复。回执须对应同一份计划且标记 `sealed_empty`，取消与过期快照仍报错。保留扫描时照常由 getSplit 合并小文件或拆分大文件。

**依据和差异。** DuckDB v2.0.0 的 [LogicalEmptyResult](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_empty_result.cpp)保留类型和列绑定，[PhysicalEmptyResult](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/scan/physical_empty_result.cpp)直接结束。另核读[统计过滤](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/statistics/operator/propagate_filter.cpp)和[裁剪用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/optimizer/statistics/statistics_filter_pruning.test)。Spark 4.0.1 的 [EmptyRelationExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/EmptyRelationExec.scala#L30-L43)、[EmptyRDD](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/EmptyRDD.scala#L26-L32)、[DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L891-L904)与[零分区用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L3739-L3745)提供零分区无需调度任务的参照。Lemo 保留结果 Stage 承载类型与交付合同，复用现有归档。未运行上游测试。

**证据分层。** [跨实例用例](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)让接收实例对同一份 LP 和相同的列范围分别设置精确和非精确标记，前者零次取分片，后者一次。与现行结构化请求对照到任务图。[固定输入用例](../../modules/query/integration/tests/native_read_comparison_test.cpp)覆盖行组缺口、快照和回执错配。[真实进程](../../scripts/e2e_duckdb_fragments.py)用现行提交协议检查 EXPLAIN、执行、重启后原请求的列名、类型和零行结果。跨实例 LP 尚未通过公开 RPC 走到归档恢复。

<a id="pre-submit-projection"></a>
### 第六批 · 认证交接前的进程内选择实验

**当时的普通提交。** [前端绑定](../../modules/frontend/duckdb/src/adapter.cpp)在单表直接投影时用 DuckDB 去重后的名称和绑定类型生成顺序编号的结果列，按原扫描核对临时表身份。可空性取自固定来源字段。例子中 `SELECT v AS k, k, v FROM orders` 的原字段 ID 依次为 29、11、29，公开列为 `k,k_1,v`。即便列名与来源相反，也按原字段取类型和可空性。现有提交只需把这些位置编码成列引用，再转换子树中的过滤，不再遍历投影表达式重建公开描述。其他计算和多作用域查询仍经原转换器。[服务](../../modules/frontend/duckdb/src/service.cpp)从准备结果取公开列。

**一次选择。** [共享检查](../../modules/engine/duckdb/src/projection.cpp)从未优化的列绑定追到扫描，区分普通谓词、改变类型的常量转换和其他谓词，不访问目录或决定分布式策略。[接收方判断](../../modules/query/integration/src/native_read_planning.cpp)复用现有规则和分片策略检查，再用[同一投影条件](../../modules/query/native_planning/src/query/fragment_read.cpp)校验固定输入、类型和可空性。仅当接收方在同一进程中持有读取作用域并可作出判断时，才可在 Binder 存活期间同步查看 LP。绑定引用不得逃逸。接收回调前沿用公开列校验，超过 10000 列时直接拒绝。特殊编码、不可编码的定型 NULL 和非简单谓词仍交给已有转换器处理。例如 `CAST(NULL AS INTERVAL) IS NULL` 不能因可折叠而越过前端类型限制。

| 接收条件 | 提交前处理 |
|---|---|
| 接收方具备固定来源和允许的规则，且认可绑定投影 | 进程内回调可直接接收，不构造关系块。优化和分片仍由接收方负责 |
| 没有接收方、禁用必要规则、有待决分区选择器、映射不能证明非空或计算形态未接纳 | 使用本次绑定构造原请求，不重复解析、取目录或绑定，不提前执行分区选择器 |
| 固定来源已过期、绑定失败、接收方抛错 | 错误直接传播，不再尝试另一种提交 |

**证据边界。** [适配器用例](../../modules/frontend/duckdb/tests/adapter_test.cpp)对照不同类型、可空性、重名、普通读与 EXPLAIN，验证未接纳时的编码往返和异常不重试。[进程内对照](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)让相同 SQL 分别经过前端选择、代理扫描恢复和现行请求，检查选择与最终能否展开一致。代理计划仍独立绑定。进程内回调验证到接收决策，没有把前端临时表直接交给另一实例，也没有替代 RPC。

**上游依据。** 核读 DuckDB v2.0.0 的 [Planner::CreatePlan](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/planner.cpp#L199-L220)、[QueryResult::DeduplicateColumns](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/query_result.cpp)、[LogicalGet](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_get.cpp)、[LogicalProjection](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_projection.cpp)、[投影绑定用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/planner/projection_binding.test)及[视图重名列用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/catalog/view/test_view_duplicate_columns.test)。复用 Binder 的名称、类型和槽位关系。固定字段 ID、可空性、快照与授权由 Lemo 保留。未运行上游测试。

### 认证交接的待验收范围

- [前端适配](../../modules/frontend/duckdb/tests/adapter_test.cpp)核对别名、重复输出与拒绝导出后的普通请求。检查不支持的形态没有交给接收回调。
- [跨实例交接](../../modules/query/integration/tests/duckdb_plan_handoff.hpp)核对快照、非空证明、扫描裁剪、分组和 Join 的分布要求，以及重放、错误输出和优化为空等边界。[准入用例](../../modules/query/runtime/master/tests/coordinator_admission_test.cpp)另查凭证时效。
- [真实进程](../../scripts/e2e_duckdb_fragments.py)对照 EXPLAIN 与执行，检查跨文件 NULL 组、分区复用及换键、零任务结果和游标释放。下列既有报告不覆盖这些新增路径。

### EXEC-12 与 EXEC-13 的本地证据

第六批 `3f1b31302` 的 `20270101T141509Z-29f23ca6` 通过 11 个入口共 401 项，含 102 项前端 SQL、40 项 PG 查询和模块边界。独立审查后 `8695ff4dd` 保留回调前结果校验和不支持类型的拒绝行为。`20270101T142302Z-71a7f833` 通过 7 个入口共 259 项，含 35 项前端适配、8 项传输、42 项读编译、136 项执行对照、27 项归档、10 项真实进程片段及模块边界。两次结果不累计。

第五批 `61af20221` 的 `20270101T134938Z-a83c7f44` 通过 8 个入口共 256 项，含 PG 查询和模块边界。`5cd1a9f0a` 补充精确范围对照，`20270101T135511Z-30656c2b` 通过 135 项。独立审查发现空图绕过行组校验，`c80697aae` 恢复相同的固定输入检查并补负例。修订后 `20270101T135833Z-0bc116c3` 通过 42 项读编译、135 项执行对照、27 项归档和 10 项真实进程用例，共 214 项。三轮有重叠，不累计。

第四批 `532a42186` 的 `20270101T131704Z-ad6edf2d` 通过 9 个入口共 360 项，含 12 项 PlanHandoff、27 项归档及 Master 对照。覆盖两种前端读请求、兼容函数和模块边界。之前 `20270101T125417Z-a05af9aa` 和 `20270101T130422Z-12e6ba97` 暴露了同类型常量转换和已定型 BIGINT 重建时的误拒绝，均由本轮复验覆盖。

`3b7ee61b9` 仅补充[真实进程对照](../../scripts/e2e_duckdb_fragments.py)，`20270101T132435Z-82315534` 通过 10 项。固定相同的列比较与判空条件，换序并重复投影时走片段，将最后一列改为加法时走兼容规划。分别核对 EXPLAIN、执行记录、结果行和请求登记。与上一轮 9 项路由对照重叠，不累计。

第三批 `3bf98cd55` 的 `20270101T120701Z-dc463f4d` 通过 210 项，含 131 项执行对照（10 项 PlanHandoff）、42 项读取对照、26 项片段归档、1 项读规划、9 项默认路由和 1 项模块边界。与默认路由及前两批报告重叠的场景不累计。

第二批 `4f3d7ad8d` 的 `20270101T085133Z-b0d80d5f` 通过 208 项，包括 130 项执行对照（9 项 PlanHandoff）、42 项读取对照、26 项片段归档、9 项真实进程和 1 项模块边界。`20270101T085503Z-50ceba49` 另通过 33 项分析合同。跨实例部分仅覆盖同机、固定构建、可信测试输入。没有新增客户端提交方式或跨机恢复证据。

`c205faa6b` 的统一报告 `20270101T083112Z-9d5ff2c9` 包含 11 个入口共 280 项通过。其中内核片段输入合同 61 项、读写准备及来源等集成检查 209 项、真实进程 9 项、模块边界 1 项。五个 PlanHandoff 场景已计入 126 项执行对照。范围限同机、固定 DuckDB 构建及上述场景。

分步报告保留修订过程。首次 `20270101T081807Z-e8261050` 的 15 项集成检查通过，9 个进程场景未读到解释策略事件。客户端显式启用跟踪并等待异步日志的完成事件后，`20270101T082413Z-0737ea2b` 的 9 项通过。首次跨实例对照 `20270101T082804Z-12dbc27d` 有 1 项未拆分。夹具只提供文件大小却标记行数为已知零，扫描器按约定拒绝了不一致的页脚。修正为行数未知并直接核对页脚的行数和行组数后统一复验。未修改分片策略。

补充零行交付与接收端估计后，`20270101T083724Z-87c6dfec` 通过 128 项，1 项失败。临时表缺失已触发预期目录错误，但 DuckDB 重抛时使用基类异常。改用结构化错误信息后，`5cef9201b` 对应的 `20270101T083950Z-3d9096f1` 通过全部 197 项，含 128 项执行对照（其中 7 项 PlanHandoff）、42 项读取对照、26 项片段归档和 1 项模块边界。与统一报告的重叠用例不重复计数。此轮只调整测试。

<a id="scope"></a>
## 范围与已有交付

设计基线 `2dfb0d00b` 已进入本地 `develop-execute`，相对 `4a3956fa9` 只改文档。该基线的 `documentation` 检查通过 12 项，报告标识为 `20261229T030351Z-d61d20c5`。当时默认读入口仍走 Catalyst、SparkPlan 和 RDD。现行默认路径见 [EXEC-11](#exec-11)。

当前按[统一关系表示](../design/planning.md#duckdb-distributed-planning)、[片段和 Exchange](../design/physical-plan.md#fragment-dag)、[分区与任务](../design/planning/compilation.md#fragment-task-mapping)组织执行。现行入口与未完成项见[整体进度](#overall-progress)。

<a id="evidence"></a>
## 首批实验

本地 `develop-execute` 包含 `bb85e8e9b` 的静态调查、`ad729166a` 的单片段、`1eab8c585` 的分组、`d53d3c6cb` 和 `12e0150ac` 的连接与换键、`b940379b4` 的重算与取消用例、`a1927c0a0` 的读取组，`e7c7c60de` 的构建和报告修正，以及 `ee68f8f14` 的稀疏来源端口修正和补充用例。

通过源码注册检查后，以本地 runner 执行以下选择。代码版本 `ee68f8f14` 的报告 `20261229T054748Z-b8c284db` 记录 15 个具名集成用例、1 项模块边界检查和 12 项文档检查全部通过。

```sh
python3 scripts/run_tests.py --tests fragment_read module_boundaries documentation --jobs 2 --build-jobs 2
```

| 验证对象 | 在本次测试中观察到的行为 | 证据边界 |
|---|---|---|
| 单片段 | 销毁规划实例，编解码计划，通过协调器与一个本地 Worker 执行。重复投影、重复行、NULL 和空表计数符合预期。过期的字段 ID 被拒绝 | 另查计划列序和类型。恢复时新连接采纳 PostgreSQL 方言，已冻结的冲突连接拒绝且环境不变。未注入跨版本错配 |
| 分组 | 空表分组返回零行。相同行袋在单任务下无中间交换，两个文件时按字段 17 交换一次。四个读者各读一桶的全部 map。少读一个 map 被拒绝 | 文件内同键集中也保留交换，仍缺可信的多任务共置证明 |
| 连接 | 完整输入、双侧 Hash 和右侧广播分别得到相同的五行。等桶数但右侧改用错误字段被拒绝。使用来源编号 1 和 3，增加一条客户记录后按地区换键得到 `(10,27)` 和 `(20,3)` | 首批只验证了显式派生表边界，单层对照见[后续实验](#optimized-group) |
| 共享与失败 | 两个探测任务共用广播。派发前删除一个已选中块，该生产任务重算一次，其他生产任务没有重算，结果行袋未变。查询预取消未派发且未发布结果 | 未注入旧 Attempt 迟到或运行中取消 |
| 合并读取 | 双侧四个桶合为 `[0,2)`、`[2,4)` 后仍返回同一行袋。缺桶和右侧旧计划摘要均被拒绝 | 规划清单由夹具构造，候选计划独立执行。未验证在途切换 |

测试使用固定预期和双向 `EXCEPT ALL` 比较无序行袋。覆盖范围限于分支入口，无生产 SQL 前端、多机网络、全量 SQL、上游测试或性能结论。

<a id="sequence"></a>
## EXEC-00 至 EXEC-07 的设计与实验记录

[首批实测](#evidence)和后续对照各自限定代码版本与查询形态。当前工作顺序见[整体计划](#overall-progress)。

<a id="exec-00"></a>
### EXEC-00 · 明确计算与编排的边界

交付依据见[设计基线](#scope)。验收时用[按地区汇总取前十](../design/physical-plan.md#沿一次查询确定切分点)解释为什么 Join 内部的 Pipeline 可以留在一个片段、地区相同的订单却可能需要重分布。只验收设计表述。

<a id="exec-01"></a>
### EXEC-01 · 找出第一个可复用的接入点

以 `2dfb0d00b` 为基线静态追踪固定来源的过滤与投影查询。下表列出生产路径和核对问题。

| 路段 | 已见事实 | 要追踪的生产者和消费者 |
|---|---|---|
| [QueryExecution](../../modules/query/execution/src/query_execution.cpp) 到[读规划](../../modules/query/integration/src/native_read_planning.cpp) | 优化后的关系计划经物理准备生成 RDD | 来源版本、方言、列身份和可空性在哪里固定？跨实例恢复依赖哪些上下文？ |
| [RDD 展开](../../modules/query/integration/src/native_rdd_lowering.cpp) 到[执行区域](../../modules/query/lowering/physical/src/physical_regions.cpp) | 现有编译器已能沿窄依赖合并计算，展开端口、分区和任务 | 去掉逐算子描述后，谁仍能证明父分区覆盖、重复引用与任务归属？ |
| [Task 载荷](../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp) 到[片段恢复](../../modules/query/native_fragment/src/task.cpp)和 [Worker](../../modules/cluster/worker/src/fragment_execution.cpp) | 已有版本、构建身份、输入、输出 Schema 及原生计算载荷 | 哪些字段可原样使用？缺失、错序或版本不兼容时在哪里拒绝？哪些对象只在连接存活期有效？ |

对照[区域选择断言](../../modules/query/lowering/physical/tests/region_selection_test.cpp)中同一生产者被同一任务重复引用和被两个任务消费的差异。再核对[网络夹具](../../modules/cluster/worker/tests/native_fragment_network_test.cpp)如何直接构造原生片段，标明它绕过的生产规划步骤。已有测试源码只提供参照。

#### 接入结论

| 必需事实 | 产生与保留 | 最后消费者与缺失后果 |
|---|---|---|
| 关系出现、Schema、固定快照 | [bind_sources](../../modules/query/native_planning/src/query/query_sources.cpp) 经 [require_fixed_native_source](../../modules/query/native_planning/src/fixed_source/fixed_source.cpp) 比较来源签名，以端口关联出现位置 | 生成文件任务时必须引用同一已固定目录。重新按名称发现文件会改变重试输入 |
| 方言、类型与输出位置 | `configure_native_query_dialect` 后用 [build_query](../../modules/query/native_planning/src/query/query.cpp) 和 DuckDB Planner 绑定，保留环境与列序 | [任务编译](../../modules/query/native_fragment/src/task_compilation.cpp)核对输出签名。按列名去重会丢失重复投影 |
| 计算域和路由键 | [原生片段序列化](../../modules/query/native_fragment/src/fragment_serialization.cpp)从实际 DuckDB 树推导分区合同，任务编译将键位置映射为字段 ID | [执行计划校验](../../modules/query/plan/src/typed_execution.cpp)核对完整输入或分组共置。文件数、文件顺序均无法证明共置 |
| 分片与消费映射 | [固定来源分区](../../modules/query/plan/src/physical_rdd.cpp)按出现次数划分，[端口绑定](../../modules/query/plan/src/source_inputs.cpp)保留 URI、范围、空输入和物理 Schema | 调度器根据 PlanTask 绑定选中输出。按路径去重会减少行数，少读一个生产分区会丢组 |

最小接入点在 query 的 `bind_sources` 和 `build_query` 之后。对已固定的只读输入使用 DuckDB Planner，编码受检模板，复用 PlanStage、PlanTask 和 `validate_plan` 交接现有调度器。网络夹具直接解析局部 SQL，绕过 NativeQuery 和固定关系的核对，不能充当新入口。复用它覆盖的 Worker 交接方式，并在集成测试中从 NativeQuery 进入。保持生产默认入口不变。

DuckDB v2.0.0 的 `src/planner/planner.cpp` 在 CreatePlan 绑定语句，Optimize 执行原生优化。`test/api/test_plan_serialization.cpp` 覆盖计划复制与再优化，不能单独证明跨实例执行。Spark 4.0.1 [ShuffledRowRDD.compute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala#L175-L199)区分完整 reducer 区间与受限 map 范围。整桶消费必须覆盖全部 map，沿用现有 SharedShuffleRead 表达范围。

<a id="exec-02"></a>
### EXEC-02 · 一个片段，零次中间交换

分支入口 [compile_fragment_read](../../modules/query/native_planning/src/query/fragment_read.cpp) 使用现有来源代理、DuckDB Planner 和原生片段合同，直接生成受检 ExecutionPlan。[fragment_read 集成测试](../../modules/query/runtime/master/tests/fragment_read_test.cpp)在销毁规划实例后通过现有协调器向真实 Worker 派发。此入口要求调用方已完成授权和固定读取，不承担 SQL 前端或租约管理。

从已绑定的固定来源生成模板，在另一 DuckDB 实例上绑定实际输入。使用 `SELECT k, v AS a, v AS b FROM t WHERE v > 0` 检查同一列的两个输出位置、重复行、NULL 和空输入。核对实际片段和交换数量、类型、列序与行袋，绑定环境或输入 Schema 与模板不兼容时必须拒绝。再用单任务可完整读取的分组，检查 DuckDB 内部出现多条 Pipeline 时不会增加分布式边。必须说明测试实际经过的入口，直接构造载荷只能证明恢复环节。

<a id="exec-03"></a>
### EXEC-03 · 同一查询，对照零次和一次 Hash Exchange

```sql
SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t GROUP BY k;
```

首批实验使用单个完整输入对照双文件分散布局。当前固定文件合同没有多任务共置凭证，因此第一种双文件布局也要交换。按多任务共置证明消除交换仍待验证。

固定两列为可空整数。关闭预聚合，先让 DuckDB 对完整的组执行聚合。两个布局使用相同的行袋。

| 输入布局 | 分片 0 | 分片 1 | 要观察的计划 |
|---|---|---|---|
| 来源提供可验证的按键共置保证 | (1, 2)、(1, 2)、(1, NULL) | (2, NULL)、(NULL, 5)、(NULL, 7) | 保持完整组时可省去分组交换 |
| 同键分散在不同任务 | (1, 2)、(2, NULL)、(NULL, 5) | (1, 2)、(1, NULL)、(NULL, 7) | 在多任务分组方案中按 k 交换一次 |

期望无序结果为 `(1, 3, 4)`、`(2, 1, NULL)`、`(NULL, 2, 12)`。再移除第一种布局的分布证明，确认规划不能依靠样本巧合省略必要准备。另查空桶和空表。记录每个消费者实际读到的生产分区、桶和选中输出，区分分组交换与最终结果交付。

<a id="exec-04"></a>
### EXEC-04 · 双输入与连续交换

分支先覆盖一个完整任务、双侧 Hash 及显式右侧广播。广播使用既有 MapPipeline 合同，按逻辑右子树确定来源，保留 DuckDB 自行选择物理 Join 方向的自由。

<a id="optimized-group"></a>
#### 从优化后的 LP 决定分组交换

```sql
SELECT c.v AS region, SUM(o.v) AS total
FROM orders o JOIN customers c ON o.k = c.k
GROUP BY c.v;
```

[分支编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)先绑定和优化完整查询。同一任务可以完整读取两侧时，自动策略保留整棵树。需要分布式连接时，`group_boundary` 穿过结果投影和过滤，检查普通聚合的输入。派生表是否出现在原查询中不再决定交换位置。

| 输入组织 | 分组要求 | 分支实际计划 |
|---|---|---|
| 两侧输入完整，自动策略 | 地区 | 一个任务完成连接和汇总，无中间交换 |
| 按客户键双侧 Hash | 客户 | 两侧各一次 Hash，Join 和聚合共用末段 |
| 按客户键双侧 Hash | 地区 | 两侧各一次 Hash，Join 结果再按地区 Hash，四个 Stage |
| 右侧广播，左侧按文件分片 | 客户 | 一次广播和一次 Hash。同一客户的订单可能跨文件 |
| 多任务 Join，无分组键 | 全部行 | 在规划时拒绝。该入口尚未为全局聚合生成 Gather |

[分布证明](../../modules/query/native_fragment/src/distribution.cpp)追踪真实连接等值键及其投影。需要换键时，`detach_input` 取出聚合的子树作为生产片段，按输出位置建立中间 Schema，在同一 Binder 的表索引空间内绑定新的输入代理。按位置核对宽度、类型和排序规则后，只改聚合对原子树的列引用。两个片段分别经过原生签名和分区校验，实际路由字段由消费片段给出。未复制表达式求值逻辑或新增协议。

本次对照 DuckDB v2.0.0 的 `src/planner/binder.cpp`、`src/planner/planner.cpp`、`src/optimizer/column_binding_replacer.cpp` 和 `test/api/test_plan_serialization.cpp`。沿用子 Binder 共享表索引、按位置替换绑定及计划验证。分布判断沿用[现有 Spark 4.0.1 对照原则](../design/physical-plan.md#fragment-dag)，未移植新的调度或恢复机制。上游测试未运行。

代码 `3b4f4eca4`、用例 `36b3bec81` 已进入本地分支。执行 `python3 scripts/run_tests.py --tests fragment_read module_boundaries --jobs 2 --build-jobs 2`，报告 `20261229T055922Z-2a4b5165` 记录 21 个集成用例及模块边界检查通过。[具名用例](../../modules/query/runtime/master/tests/fragment_read_test.cpp)对照单层写法和派生表写法，地区总额均为 `(10,27)`、`(20,3)`。另查过滤、HAVING、NULL 分组、重复输出列和无可用分组键的拒绝路径。覆盖范围仍是固定来源、一个本地 Worker，未验证任意复杂子树。

沿设计中的订单例子对照广播、兼容共置和双侧重分布。固定为等值内连接，覆盖客户键重复、NULL、两侧桶数相同但路由不兼容，以及下游按地区重新聚集。验收看输入配对、行数和分组总额。多表 Join 重排、全局 TopN 优化和其他 Join 类型留作独立取舍。

<a id="exec-05"></a>
### EXEC-05 · 共享输出与失败恢复

两个探测任务完整复用右侧广播。测试沿用 typed_execution 的磁盘输出配置和调度钩子，在首个探测任务派发前删除一份已选中输出，要求仅重算丢失的生产任务。另查派发前取消。

共享输出丢失的结果见[双读口实验](#shared-cte)。旧 Attempt 迟到、运行中取消与清理见[后续恢复对照](#shared-recovery)。故障注入限于测试宿主。

<a id="shared-cte"></a>
#### 两个读口共用一个物化 CTE

[分支编译入口](../../modules/query/native_planning/src/query/fragment_read.cpp)接受单一固定来源上的显式物化 CTE，生产端限于可按行处理的投影和过滤。自动策略下，完整输入保留在一个 DuckDB 计划内。跨分区处理时，先在优化后的 LP 中确认定义、两处引用和完整消费需求，再取出生产子树。引用分别绑定新端口，按位置校验字段。相同表名不足以证明共享。

| 两处引用的用法 | 生成的执行计划 | [集成用例](../../modules/query/runtime/master/tests/fragment_read_test.cpp)观察结果 |
|---|---|---|
| 同键等值内连接 | 两个生产任务共用一个 Hash Exchange。四个消费任务各用两个读口读取本桶，两口均覆盖全部生产任务 | 与单任务一样得到 14 行，保留重复配对，NULL 键不匹配。少读一个 map、两侧换用不同路由字段均被拒绝 |
| 自连接后按其他字段分组 | 连接后使用新端口重新分桶 | 三个 Stage，分组计数为 `(5,4)`、`(7,2)`、`(4,2)` |
| 两个过滤分支做 UNION ALL | 每个分区一个任务，原生执行区域内共享一个定义，无 Exchange | 两条 `k=2` 的输入各命中两个分支，共保留四条。去掉共享标记或给分支加 LIMIT 均被拒绝 |

在自连接消费任务派发前删除一个已选中的块。原调度器仅重算丢块的生产任务一次，两个读口得到正确结果。正常路径按第一个 Stage 的任务核对首次执行和重试次数。该证据能区分一份和两份生产任务，尚未测量 DuckDB 内逐表达式求值次数，也未覆盖任意多个独立下游 Stage、易变表达式、旧 Attempt 迟到或运行中取消。

DuckDB v2.0.0 对照 `src/planner/operator/logical_cteref.cpp`、`logical_materialized_cte.cpp`、`src/execution/operator/set/physical_cte.cpp` 的 `BuildPipelines` 及 `test/sql/cte/materialized/test_cte_hash_join_exchange.test`、`test/optimizer/materialized_cte_sibling_column_pruning.test`。沿用定义身份与各读者列绑定分离的语义，任务内物化由 DuckDB 执行。Spark 4.0.1 对照 [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala)、[ReusedExchangeExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala) 和 [SPARK-32041 用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ReuseExchangeAndSubquerySuite.scala)。保留共享输出与独立读口，限定为同一个显式定义，未引入规范化子树缓存。上游测试未运行。

本地提交 `6322ac301`、`38d90532f`、`98084442b`。以 `98084442b` 执行 `python3 scripts/run_tests.py --tests fragment_read module_boundaries --jobs 2 --build-jobs 2`，报告 `20261229T061654Z-ee0fcc9d` 记录 29 个集成用例和模块边界检查通过。范围为固定 NativeQuery 和一个本地 Worker。

<a id="shared-recovery"></a>
#### 共享输出失效、取消与释放

沿用[执行交接](../design/distributed-execution.md#端到端执行交接)。分布式 PP 只固定生产 Stage、输出端口、map 范围和桶范围。选中哪个 Attempt、哪些读者还在用它、何时可删除文件，都留给运行时。两个读口属于同一消费 Stage，[DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 按下游 Stage 计数。这里不能据读口数推断多个下游 Stage 的回滚行为。

以两个 map 共同供给自连接为例，两个读口最初都读快照 `[A0, B0]`。A0 丢失后，第二个读口在补算期间报告同一故障时只能指向待修复的 Stage。补算完成后，新读取绑定 `[A1, B0]`。旧快照仍能描述 A0 的位置，但 A0 已撤销，不能再选用。旧读者退出后，旧令牌失效。保留旧元数据的目的在于识别在途请求，不能凭它续用旧输出。

| 触发时点 | 期望与判错依据 | 本地提交和具名用例 |
|---|---|---|
| 新任务回执已到，DAG 尚未收取 | 重放上一轮完成事件，不应提前提交或消耗新回执。处理新回执后再次重放，健康 map 和下游均只派发一次 | `fa2482e8f` · [LateMapCompletionCannotCollectThePendingRepair](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp) |
| 两个读口先后报告 A0 丢失，修复后又收到 A0 成功和失败 | [输出跟踪器](../../modules/query/runtime/master/src/query/output_tracker.cpp)拒绝旧回执。两个读口的迟到失败均不能撤销 A1。两个旧视图引用依次释放，最后一个退出后旧快照不可查询 | `17b7ccffc` · [LateSharedAttemptCannotReplaceOrRevokeTheRepairedMap](../../modules/query/runtime/master/tests/fragment_read_test.cpp) |
| Worker 已请求共享块的元数据，首个响应尚未回送 | [测试 RPC 宿主](../../tests/registered_cluster_fixture.hpp)调用协调器取消。要求查询以取消结束，无结果、无重试。收到 Worker 关闭确认后检查活动任务与尝试目录 | `6c303fc86` · [CancelDuringSharedJoinReadFencesPublicationAndDrainsAttempts](../../modules/query/runtime/master/tests/fragment_read_test.cpp) |
| 两个独立消费者已打开同一块，生产端开始回收 | 阻止新借读。取消并关闭第一个句柄只归还它的内存，第二个仍可读原内容。末个句柄关闭后才通知一次排空，额度归零 | `c440338c4` · [CancellingOneBorrowKeepsTheSharedOutputUntilTheLastHandleCloses](../../modules/cluster/worker/tests/input_budget_test.cpp) |

[Master 的选择与提交](../design/master.md#异步工作与有效输出的交接)、[Shuffle 读者](../design/execution/shuffle.md#块输入副本与读取许可的生命周期)和 [Worker 退出](../design/worker.md#资源退出与活性边界)分别判定。元数据用例采用真实编译计划和合成回执。Worker 借读用例隔离两个独立消费者的取消上下文，不假设同一自连接任务内的两个端口能分别取消。运行中取消用例检查接纳取消后的收尾，未覆盖发布已胜出、远端失联或进程崩溃。

上游对照 Spark 4.0.1 [DAGScheduler.handleTaskCompletion](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1908-L1956)、[cancelRunningIndependentStages](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2774-L2817) 和 [DAGSchedulerSuite 的迟到失败及完成用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1444-L1610)。沿用按轮次过滤迟到事件、避免重复补算的约束。这里用 TaskSet、轮次、精确 Attempt 和 Worker 实例识别旧事件，未引入 Spark 的多 Job 取消流程。读取侧对照 [ShuffleBlockFetcherIterator.cleanup](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala#L184-L236) 和[提前结束用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala#L578-L620)，本地用句柄持有借读和额度，沿用原有取消与回收路径。

上述断言由 `dag_recovery_contract`、`fragment_read` 和 `worker_input_budget` 覆盖，见[统一验证](#execution-acceptance)。

<a id="shared-stages"></a>
#### 一个 Hash 输出供两个独立 Stage 消费

[片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)仍从固定 NativeQuery 进入。下面的 SQL 说明用例语义，不经过生产 SQL 入口。

```sql
WITH s AS MATERIALIZED (SELECT k, v FROM events)
SELECT k, count(*) AS n FROM s WHERE v <= 5 GROUP BY k
UNION ALL
SELECT k, count(*) AS n FROM s WHERE v >= 5 GROUP BY k
```

```text
                            ┌─ S1 按 k 分组 ── 同号分区 ─┐
S0 固定分片 ── Hash(k) ─────┤                            ├─ S3 UNION ALL
                            └─ S2 按 k 分组 ── 同号分区 ─┘
```

完整输入沿用单任务。跨分区时，S0 只写一套桶。编译器从优化后的 DuckDB LP 取出两棵分组子树，分别核对它们对同一物化定义的引用，以及原生 `HashAggregate` 合同映射回生产端的字段序列。S1 和 S2 都要读取各自桶内的全部 map。S3 用原 `UNION ALL` 的两处输入分别连接 S1、S2 的同号任务，保留重复行。每个分支的过滤、分组和计数都在 DuckDB 中执行。

两个独立的分组结果要经任务输出交接给 S3。窄依赖省去再次分桶，仍有物化和读取成本。此切分用于考察独立消费和恢复，未比较与本地融合的性能。只有过滤与投影时仍按[双读口设计](#shared-cte)在同一任务共享。多分区下，分组键不同、全局聚合或一支分组一支逐行处理的组合不走这条路径。未增加第二套写出、公共协议或调度状态。

| 情形 | 预期行为 | 用例入口 |
|---|---|---|
| 两文件、四桶，含 NULL 键、重复值和过滤条件交集 | 与完整输入一样得到六行。`(1,2)` 和 `(NULL,1)` 各两次，`(2,2)`、`(2,3)` 各一次。第二支漏读一个 map、汇合时交换两个桶、分组键不兼容都须拒绝 | [fragment_read](../../modules/query/runtime/master/tests/fragment_read_test.cpp) 的独立分组、完整输入和异键用例 |
| 首个分组任务派发前删除 S0 的一个块 | 原生产任务仅补算一次，健康任务不重跑，两支汇合行袋不变 | `LostSharedMapFeedsBothIndependentGroupsAfterOneRepair` |
| 共享结果已被两支消费，汇合已选中但尚未对外发布 | 撤销两个直接消费者与汇合结果。独立旁支和健康 map 保持原选择。检查重派请求实际使用的输入 key | [dag_recovery_contract](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp) 的 `SharedMapLossRevokesBothBranchesAndMergeButPreservesIndependentInputs` |
| 汇合回执已接纳，DAG 尚未收取 | 撤销待收取的回执，迟到完成事件不能提交。汇合任务两次派发，只产生一个有效代次 | `SharedMapLossFencesAnAcceptedButUncollectedMerge` |

前两行使用分支编译入口和本地 Worker 夹具。后两行在 DAG 夹具中另加一个与 S0 无关的旁支，使用合成回执隔离调度顺序。该图的 S3 是旁支，S4 是汇合点。失效规则沿用[原调度器](../reference/spark-scheduler.md#native-fetch-recovery)。一个 Stage 内两次引用与两个 Stage 各读一次对恢复范围的影响不同。

DuckDB v2.0.0 对照 `LogicalSetOperation::GetColumnBindings/ResolveTypes`、`column_binding_replacer.cpp`、`materialized_cte_sibling_column_pruning.test` 和 `test_moderate_union_all.test`，保留集合节点的独立输出绑定和分支列序。Spark 4.0.1 对照 [Exchange 复用](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala#L36-L47)、[SPARK-32041](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ReuseExchangeAndSubquerySuite.scala#L26-L63)、[共享 Stage 查找](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L430-L451)、[后继收集](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2165-L2185) 和 [SPARK-25341](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2990-L3033)。沿用一份生产身份和按依赖追踪受影响后继的方式。本项目以显式 CTE 和相同路由为前提，沿用跨 Stage 共享的撤销规则，未引入 Spark 的子树缓存或不确定性分类。

本地提交 `ff4d45285`、`84c1f4be7`、`e12fa59ad`、`2a8f21f94`。四个集成用例和两个 DAG 用例与[共享恢复](#shared-recovery)一并纳入统一验证。任意分支数与跨机恢复仍无结论。

<a id="exec-06"></a>
### EXEC-06 · 只修订未执行的读取

[首批实验](#evidence)用合成清单生成候选，再从实际文件执行修订计划。双输入 4 桶按 `[0,2)` 和 `[2,4)` 读取，校验缺桶、过期摘要和原计划不变。该记录没有覆盖运行中安装。

#### 在线修订和恢复

沿用[桶映射](../design/planning/compilation.md#fragment-task-mapping)与[自适应规划](../design/planning/adaptive.md)。[片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)在 `finish_plan` 声明读取组。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)在父 Stage 提交后取得已选物化，按读取组计算大小。[AdaptivePlanState](../../modules/query/runtime/master/src/recovery/execution_context.cpp)准备候选，经 Worker 能力检查后，由 [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)检查所有待替换 Stage 尚未尝试，再安装输出跟踪器和任务映射。分支直接提交现有 ExecutionPlan，沿用原生合并规则。DuckDB 的局部计算、生产入口、公共协议和状态归属保持不变。

| 任务 | 场景与验收条件 | 本地提交 |
|---|---|---|
| EXEC-06-03 | 同一份双输入 Join 计划分别关闭和开启 AQE。小输入下，期望两侧各保留两个 map，结果任务从四个减到一个。单输入分组也要合并。每侧仍覆盖两个 map 的全部四桶，包含空桶，行袋及原计划不变 | `6eb36d836` |
| EXEC-06-04 | 替换集合含已启动 Stage 时，不进入安装回调。读取 Stage 运行中、提交后、结果丢失重新等待时均拒绝替换。重试沿用原任务编号和有效父输出 | `0a8b5ea97` |
| EXEC-06-05 | 自连接两个端口共用一个 Hash 输出，可合在一个任务中读取。独立分组后按同号分区汇合的 `UNION ALL` 无法单侧缩减，[合并规则](../../modules/query/adaptive/native/src/shuffle_reads.cpp)应拒绝候选，两支和汇合各保留四个任务 | `02ea2f8d4` |
| EXEC-06-06 | 合并后丢失共享块，要求只补算丢失的 map，读取任务换轮次和快照，仍读完整区间。另用合成回执模拟末桶迟到失败与旧成功，检查两个读口的旧通知和旧视图释放。首个元数据响应前取消时检查无结果、无重试和 Worker 排空 | `98539fc7a` |

[片段用例](../../modules/query/runtime/master/tests/fragment_read_test.cpp)按已派发任务和 Worker 请求的元数据核对覆盖，用双向 `EXCEPT ALL` 比较结果。相同快照可命中缓存，RPC 次数不能证明读口数。元数据证明请求范围，结果比较另查漏行与重复行。[DAG 用例](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp)使用测试后端控制事件交付，单独检查替换时机。

对照 Spark 4.0.1 [读取分组](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala#L63-L166)、[连续区间合并](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L214-L304)和 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L1985-L2064) 中的保留原计划与 Union 用例。采用同组区间对齐和无法合并时保留原计划的约束。Spark 的 Union 可分组处理子计划，本例的双输入 Narrow 汇合要求同号任务配对，暂不支持独立修订。[DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2042-L2078) 和 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1798-L1831) 用于核对失败轮次和重试。本分支继续按选中 Attempt 和快照判断失效，恢复边界见[共享读者](#shared-recovery)。

相对 `98084442b`，EXEC-05 和 EXEC-06 共增加 13 例，其中 `fragment_read` 8 例、`dag_event_contract` 1 例、`dag_recovery_contract` 3 例、`worker_input_budget` 1 例。[统一验证](#execution-acceptance)包含上述入口。仍未覆盖多机运行、多个分支联合修订和生产 SQL 控制器。

<a id="exec-07"></a>
### EXEC-07 · 决定哪些表示可以收敛

**固定来源读查询建议只维护两种规划视角。** DuckDB LP 描述关系计算，分布式 PP 描述片段如何协作。对已经选定的方案，直接用现有 `ExecutionPlan`（EP）承载展开后的分布式 PP。保留分区依赖的语义，暂不为分支补建通用 RDD 图。生产链仍需解决 Job 来源、结果交付和自适应规划的依赖。

表示取舍最初基于 `b76764fff`。`ac01f3d66` 为[片段 Job](#isolated-fragment-job)的源码基线，`4715820ab` 为[本地服务夹具](#fragment-service-read)基线，`49eef412c` 包含[远程交付与额度对照](#remote-native-action-comparison)。[跨 Stage 共享](#shared-stages)、[在线修订](#exec-06)和本节双路径对照见[统一验证](#execution-acceptance)。

#### EXEC-07-01 · 追踪同一份信息

```text
生产读路径  已授权的固定输入 + NativeQuery
              → Catalyst LP → SparkPlan 与必要准备 → SQLPlanningRDD
              → EP + Job 来源、结果动作等执行上下文

分支实验    已授权的固定输入 + NativeQuery
              → DuckDB LP → 切分并直接填充 EP
                               ├─ Stage 模板、端口、Exchange
                               └─ Task 输入范围、读取组和结果归属

共同执行    查询绑定的 EP 快照 → 绑定本次 Attempt 和已选输入
              → Worker 恢复计算片段 → DuckDB 生成本地 PP 并执行
```

[生产编译入口](../../modules/query/integration/src/query_preparation.cpp)在授权与固定来源后调用 `compile_with_recipe`。[QueryExecution](../../modules/query/execution/src/query_execution.cpp)分别生成优化 LP、物理候选和准备后的计划。[读规划](../../modules/query/integration/src/native_read_planning.cpp)从普通、已固定或自适应选择的方案生成 SQLPlanningRDD。[NativeRDDGraphCompiler::lower](../../modules/query/integration/src/native_rdd_execution.cpp)核验实际 SQLExecutionRDD，分析依赖、描述计算并组装执行定义。这里的生产 RDD 具有会话和执行来源，不能仅凭[分区图结构](../../modules/query/plan/include/lemo/plan/rdd.hpp)中有相似字段就判断可删除。

[分支入口](../../modules/query/native_planning/src/query/fragment_read.cpp)的 `TypedRead::admit` 用 NativeQuery 限定可处理的形态，独立编译通过 `check_read` 检查更宽的形态范围。`optimize` 在绑定环境内调用 DuckDB Planner，`group_boundary` 等函数检查优化后的 LP，`encode_template` 校验并[序列化片段](../../modules/query/native_fragment/src/fragment_serialization.cpp)。`finish_plan` 推导读取组并校验执行图。这条路径尚未提供适用于任意 LP 子树的切分算法。

**本地 PP 的生成时点很重要。** [NativeTaskFragment](../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp)保存版本、逻辑计算载荷、端口和分区合同。[Worker](../../modules/cluster/worker/src/fragment_execution.cpp)在 `execute_fragment` 中绑定本次输入，调用 `restore_native_task` 并交给本地执行器。分布式层封装的是一段可独立执行的计算。DuckDB 可以把它组织成多个 Pipeline，Pipeline 数量不决定 Stage 数量。

#### EXEC-07-02 · 分布式 PP 必须留下什么

沿用[片段合同](../design/physical-plan.md#fragment-dag)和[任务映射](../design/planning/compilation.md#fragment-task-mapping)。下表把每项事实落到现有对象，避免为同一决定再建一份可独立修改的图。

| 事实 | 分支的承载位置与使用时点 | 缺失时的反例 |
|---|---|---|
| 计算与列身份 | 片段模板保存计算，端口绑定列位置、类型和字段身份。绑定环境和构建版本随模板校验 | 同名投影可以出现两次，按名称合并会丢列 |
| 每个输入引用与固定范围 | `PlanTask.inputs` 和 `input_ports` 记录来源、范围、类型化空输入或上游引用。共享写出仍有独立读口 | 按文件名去重会丢失重复输入，按生产者去重会吃掉自连接的一侧 |
| 分布要求及已选布局 | 切分时从 LP 推导要求，`PlanStage` 的模板、输出端口和 `PlanExchange` 固定布局，校验键和消费方式 | 相同桶数不能证明不同键共置，广播也不能证明探测侧已按键分区 |
| 分区依赖和可变读取区间 | 任务记录父任务或 map 范围、桶区间。`shuffle_reads` 关联必须对齐的读口及任务，修订时生成新快照 | 少读一个 map 会漏组。只缩减同号汇合的一支会错配父任务 |
| 结果归属与版本 | [EP 及快照](../../modules/query/plan/include/lemo/plan/plan.hpp)保存结果 Stage、端口、拓扑、查询身份和定义摘要 | 迟到的候选若只核对 Stage 编号，可能套用到其他版本 |
| 正在运行的事实 | [DAG](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)管理轮次，[输出跟踪器](../../modules/query/runtime/master/src/query/output_tracker.cpp)管理选中 Attempt 和失效。派发时绑定 Worker 和当前输入 | 丢失后要替换某个 map 的选择，不能改写已借出的读取视图 |

以[按客户连接后按地区求和](#optimized-group)为例，双侧按客户 Hash 只保证同一客户的记录相遇。若客户分散在不同桶，同一地区仍可能跨任务。规划器须在 Join 和地区聚合之间再按地区交换。若改按已证明等价的客户键分组，聚合可以留在 Join 片段。两种情况下，下游都只需知道端口与分区映射，调度器无需解释 Join 或聚合表达式。

#### EXEC-07-03 · 哪些对象可以省，哪些职责要保留

| 对象 | 建议与适用范围 | 代价或尚缺的证明 |
|---|---|---|
| NativeQuery 与 Catalyst LP | 保留前端绑定、权限、方言和固定来源交接。分支覆盖的计算由 DuckDB LP 表达，可省去对应的 Catalyst 计算树 | 尚未证明复杂作用域、重复求值、关联子查询、窗口和全局顺序等价。不能据此删除生产分析器 |
| 分布式 PP 与逐算子 SparkPlan | 保留切分、分布证明、必要准备和全局选择。分支可省去逐算子镜像 | 直接生成 EP 适合少量确定方案。多表比较若需反复展开全部任务，先在 LP 上比较移动代价和所需属性，再展开胜出的方案。尚无性能数据 |
| RDD | 固定读可把父分区映射直接落在任务上，省去独立计算谱系。保留读口、分区覆盖和可重算的固定定义 | 生产 Job 仍读取真实 RDD 来源。多消费者、任意分区变换、缓存和准备作业尚无通用替代证据 |
| EP 和执行快照 | 保留 EP 作为已选分布式 PP 的具体形式。快照为校验、派发、修订提供共同版本 | EP 已展开到任务，规模随分片和读口增长。若后续测得展开成本过高，优先检查既有区间表示和模板复用 |
| Job、Stage、Task、Shuffle | 保留执行、选择、重试、发布和释放职责。计算模板只读 | 直接用裸 EP 做实验绕过了部分生产上下文，不能据此省掉生命周期和发布约束 |

全局决策放在能看到所需信息的时点。优化后的 LP 用于证明共置与换键，选定交换前比较移动和复制成本。若多表顺序需要更早介入 DuckDB 优化，先记录具体反例。统计未知时只选能证明正确的方案。已物化后按[现有 AQE 合同](../design/planning/adaptive.md)修订尚未尝试的读取，关闭优化仍须校验覆盖和输入完整性。

<a id="fragment-read-migration"></a>
<a id="fragment-convergence"></a>
#### EXEC-07-04 / 68 · 六项能力对照与收敛决策

**固定来源隔离读可共用一个执行 DAG。** DuckDB LP 描述计算。分布式 PP 只组合本地片段、输入输出端口和 Exchange。展开后的受检 EP 就是调度依赖图，Job 引用其快照，绑定本次请求、结果动作与完成通知。已覆盖的形状可以省去平行的 RDD 依赖图，仍需保留分区范围、直接父集合、来源和轮次。暂不移除生产 RDD 或切换 PG 入口。

初次取舍基于 `5ab6ffb86`。表中早期三个历史报告分别通过 15、21、29 例，选择有重叠。[本次证据](#execution-acceptance)覆盖后续隔离 Job 和服务对照，六项结论仅适用于列出的查询形状。

| 能力 | 生产路径的职责与依据 | 分支已有证据 | 取舍与证据边界 |
|---|---|---|---|
| 固定来源与绑定 | [ScopedQueryCompiler](../../modules/query/integration/src/query_preparation.cpp)把主体、取消检查和读取作用域传给来源解析，保留快照、分片策略及必要准备。[读取作用域](../../modules/query/integration/src/read/metadata_read_scope.cpp)负责最终租约和借用后的交接 | [首批实验](#evidence)拒绝过期字段和冲突方言。[分支编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)接收调用者给定的目录，按固定范围生成任务 | **保留统一绑定。** 两条路径先固定读取再分流。沿用 [getSplit](#fragment-split-admission) 的多文件和局部切片，Job 不重新切分。已核对[隔离服务](#scoped-fragment-read)的租约交接，PG 权限和 Portal 仍归原入口 |
| 计算片段与结果交付 | [结果组装](../../modules/query/integration/src/rdd_graph/attachments.cpp)按公开位置绑定存储槽。[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)从结果端口取存储 Schema，调用结果动作，处理本地文件或远程分区及成功回调 | [首批实验](#evidence)在规划连接释放后恢复片段，检查过重复投影、NULL 和空表计数。裸 EP 只给出结果 Stage、端口和存储列 | **合并至原结果动作。** 保留存储槽、回执、租约、归档与发布。已核对[远程文件](#fragment-remote-delivery)、[稀疏输出位置与失败清理](#fragment-install-delivery)和[归档恢复](#multi-task-archive) |
| Stage 与分区依赖 | [Job 捕获](../../modules/query/integration/src/native_job_compilation.cpp)沿真实来源依赖记录父 Stage、资源与确定性。[执行 Job](../../modules/query/runtime/master/src/query/native_job.cpp)按执行 Stage 关联来源、轮次和指标 | [分组与 Join](#evidence)检查过同桶配对、错误路由和漏读 map。[换键分组](#optimized-group)显示客户分区可以复用，按地区则需再交换 | **片段直接取受检 EP 的父集合。** 保留来源类别和[指标角色](#fragment-metric-retry)。生产中多个来源归入同一执行 Stage 时，资源、确定性与来源指标仍需原记录，不能据此删除通用依赖图 |
| Exchange 与共享 | [生产 CTE 复用](../../modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp)按定义身份共享，独立于可选的结构复用。读取按各引用绑定 | [共享读口](#shared-cte)覆盖一个生产者、两个读口、重复匹配和分区内 Union | **共用写端，保留独立读口。** [共享 Job](#fragment-shared-job)按引用取数，父依赖去重。已核对[跨 Stage 消费](#shared-stages)的独立失效和释放。跨查询缓存复用证据不足 |
| 自适应重规划 | [来源结果动作](../../modules/query/integration/src/native_adaptive_result_action.cpp)接管时只由来源决策。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)在未启动的消费阶段安装通过校验的修订 | [首批实验](#evidence)用合成统计生成两个连续区间，单独执行修订计划并拒绝过期摘要 | **保留单一决策方。** 隔离 Job 只在首次派发前合并[分组](#fragment-adaptive-group)与[连接](#fragment-adaptive-join)的最终读取。来源控制的重规划仍走原链。已核对关闭优化、旧快照拒绝和[中断](#fragment-install-delivery) |
| 失败恢复与取消 | [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)控制轮次，[OutputTracker](../../modules/query/runtime/master/src/query/output_tracker.cpp)选择或撤销输出。服务和 Job 分别完成读取清理及终态通知 | [广播](#evidence)和[共享自连接](#shared-cte)丢失输出后仅补算丢失的 map。派发前取消未发布结果 | **共用 DAG 和输出跟踪器。** 已核对[迟到回执](#shared-recovery)、[最终文件补算](#result-fetch-recovery)、[计数去重](#fragment-metric-retry)和[取消与发布](#publication-boundary)。Worker 进程退出与实际租约联动仍缺证据 |

**分流时点。** [查询准备](../../modules/query/integration/src/query_preparation.cpp)完成来源准备和固定读取绑定后，显式隔离读才尝试 [try_compile_scoped_fragment](../../modules/query/integration/src/native_read_planning.cpp)。接纳后仍须绑定最终读取。未获准的形状沿用原配方，包括依赖缓存、动态裁剪或来源重规划的路径。执行中出现异常须由已选路径处理，不能重走另一条路径发布第二份结果。

<a id="fragment-read-pilot"></a>
#### EXEC-07-05 · 首批隔离验证范围

**首个本地交付对照。** 该用例使用[单表对照](#fixed-read-comparison)中的确定性过滤、直接列投影与重复别名。用例选择一张已授权且版本固定的表，输入为一个只出现一次的完整 Parquet 文件，按现行策略恰好产生一个任务。要求单个结果 Stage、零 Exchange、普通标量输出和本地文件交付。过滤后零行仍须保留输出结构。不得通过合并分片、忽略请求策略或更改交付方式凑出这个范围。

单文件仅是该用例的输入。现行[片段任务展开](#fragment-split-admission)按分片分配读取范围。实际外部请求的交付形式与生产准入条件见[生产读入口](#production-admission)。

选择单文件作为第一个对照，是为了隔离[结果拼接](../../modules/query/runtime/master/src/query/coordinator.cpp)的顺序差异。`finish` 对一个结果文件直接暂存。多个文件由 DuckDB 读取并合并。生产 Native Job 要求按计划顺序拼接，普通裸 EP 在没有 RangeSort 时未要求同样的顺序。[结果回执用例](../../modules/query/runtime/master/tests/native_job_test.cpp)还专门检查任务编号 5、2 对应输出位置 0、1。双向 `EXCEPT ALL` 看不出分区顺序或回执错位。这是现有交付行为的兼容问题，无序 SQL 本身不提供排序保证。

| 交接点 | 建议复用 | 首批验收与停止条件 |
|---|---|---|
| 派发前 | integration 既有主体校验、来源固定、方言及取消检查。在启动准备作业或结果动作之前选择唯一路径 | 未覆盖的合法查询仍由原链规划。缓存、动态裁剪、准备作业、排序、远程分区和表写入不在这组本地对照内。权限拒绝、签名错误、校验失败或取消须直接结束，禁止换链重跑 |
| 计算与结果绑定 | 让 DuckDB 处理本地表达式，沿用已校验的 EP、查询快照、任务派发、结果存储和读取作用域 | 核对每个公开列的位置、名称、类型、可空性和对应存储槽，包括同一输入值的两列。确认查询绑定前后版本不变。需要的来源证明或结果动作缺失时须拒绝派发 |
| 发布与终止 | 沿用 Coordinator 的发布边界和 QueryService 的生命周期处理。区分 Job 结果回执和服务对用户的交付 | 成功只发布一次。编译失败或取消生效时须结束读取、释放租约并阻止未提交结果发布。发布已成功后，监听器报错不得撤销结果。派发后由原调度器恢复，切回旧入口只影响新请求 |

**Job 来源的取舍。** [CompiledQuery::bind_execution](../../modules/query/api/execution/include/lemo/query/compiled_query.hpp)把执行定义绑定到查询。[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)在没有结果动作工厂时可直接派发。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)只在收到 `native_job` 时建立 `NativeJobExecution`，接入阶段启动、提交、指标、结果回执和关闭回调。直接派发适合隔离实验，省略这些回调会改变现有生产观察行为。首批即使只有一个任务也要解决这项交接。

[NativeCompiledStage](../../modules/query/api/execution/include/lemo/query/native_job.hpp)分别记录来源和执行坐标。[Stage 来源](../../modules/query/scheduler/include/lemo/scheduler/native_stage_input.hpp)还包括调用位置、资源配置、确定性、RDD 信息与指标注册，不能从 EP 编号推导。任务重试继续以已选 Attempt 和当前定义为准，来源信息不另存一份调度状态。

已核对一个可能的复用点。[单 Stage 结果配方](../../modules/query/integration/src/native_result_stage.cpp)可以在新查询上重新绑定，但捕获时要求原生结果工厂、有效 Job、校验记录和匹配环境。[形状捕获与重绑](../../modules/query/integration/src/native_job_compilation.cpp)还要从既有来源取得 RDD 信息、父依赖和资源配置。它能复用已认证的生产计划，无法为刚生成的片段 EP 提供首次来源证明。保留现有生产链可维持这些语义，同时生成两份生产计划则增加规划成本和身份一致性风险。

<a id="single-stage-job"></a>
#### EXEC-07-06 · 单 Stage 的 Job 与结果交接（设计）

**建议由 Job 引用执行 DAG，调度器直接消费同一份受检快照。** [片段与任务映射](../design/planning/compilation.md#execution-dag)说明了图的两种粒度。Job 只绑定本次要交付的结果及其上下文。即使整张图只有一个节点，也要区分任务完成、结果发布和请求结束。

以下是 `799ea240c` 的现有边界。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)从 `active_plan` 和输出跟踪器建立 [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)，不要求存在 `NativeJobExecution`。后者存在时通过 `before_begin`、`committed` 等回调观察实际轮次。调度器从任务的 `input.producer` 取父 Stage，按目标反查未完成的依赖，向任务调度器提交缺失任务。运行中的消费者保留已绑定输入，上游丢失通知本身不足以证明该消费者需要重跑。

| 事实 | 由谁提供 | 单 Stage 下如何使用 |
|---|---|---|
| 图版本、计算和分区 | [EP 与查询快照](../../modules/query/plan/include/lemo/plan/plan.hpp)提供目标 Stage、端口、模板、任务、输入范围及输出 Schema | 直接复用受检任务。一个无父节点的结果 Stage 仍是一张合法 DAG。任务输出为空不等于没有任务 |
| 请求与交付 | [服务](../../modules/query/runtime/master/src/query/query_service.cpp)持有主体、取消与交付方式，integration 固定来源、租约、公开列和结果动作 | 在服务能看到交付方式时限定候选，再用实际来源及计划检查资格。Job 引用结果位置与回调，不复制任务表 |
| 来源与指标 | [NativeStageInput](../../modules/query/scheduler/include/lemo/scheduler/native_stage_input.hpp)分开保存执行分区与来源。[Stage](../../modules/query/scheduler/src/stage.cpp)可在无运行时 RDD 对象时观察 master 轮次，但仍校验 RDD 信息、资源配置、确定性及指标注册器 | [现有分区实现](../../modules/query/runtime/master/src/query/native_job.cpp)已按快照校验任务。可沿用这部分。调用位置和资源配置应来自真实请求与调度环境，确定性须由规划证明，RDD 身份不能用 Stage ID 代填 |
| 运行与恢复 | [master 调度](../design/master.md#查询执行与状态交接)掌握轮次、任务尝试和选中输出 | Job 可记录输出位置是否已通知。哪些任务需要重算、当前选中哪个 Attempt 仍由调度与输出管理决定 |
| 发布与通知 | Coordinator 发布，Job 观察回执，服务负责对外交付和结束读取 | 只接受当前定义、当前结果轮次与有效选择。区分执行结果已发布、监听器失败和服务已向调用方交付 |

**单任务示例。** 对一份固定文件执行 `SELECT k, v AS a, v AS b FROM t WHERE v > 0`。假设结果端口属于 Stage S，唯一的任务为 T。下列顺序用于设计首个交接用例，沿用现有 [NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp) 的回执约束。

1. **绑定。** 授权、固定来源和验证计划后，结果动作引用查询快照、S 的结果端口及公开列绑定。两个别名各占一个公开位置。动作实例和监听器只用于本次请求。
2. **派发。** 调度器确认 S 没有未完成父依赖，从输出跟踪器取得缺失任务 T。首次 `before_begin` 在完整任务域上注册结果 Job。随后按实际轮次派发，计算仍由 Worker 内的 DuckDB 完成。
3. **完成与补算。** S 提交后，若最终文件在获取时不可用，Coordinator 通过 `output_lost` 把丢失身份交回 DAG，再运行缺失任务。保留同一个结果 Job 和输出位置，旧 Attempt 的成功不能成为新的选择。此时尚未通知结果成功。
4. **发布。** `prepare_result` 只借用当前选中的物化结果。文件发布成功后，`published` 用有效快照、轮次、选中清单和发布凭证通知输出位置 0。该位置与 T 的数值无关。重复终态通知不能造成二次发布。
5. **收尾。** 取消在发布前生效时，停止新派发并按原清理流程结束读取。发布已提交时，后续回调失败单独记录。Job 解绑和观察者释放沿用现有关闭顺序，不能把监听器返回当作所有在途任务均已排空。

**与 Spark 4.0.1 的对照。** [createResultStage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L646-L664) 从 RDD 的 Shuffle 依赖取得父 Stage，[handleJobSubmitted](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1378-L1401) 把最终 Stage 和监听器绑定到 ActiveJob，再提交 Stage。[取消用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L914-L927)检查失败与清理，[共享父阶段用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2689-L2717)检查获取失败后重新提交与通知时机。这里沿用目标与依赖调度的分工，父依赖直接取自 EP 的任务输入。跨 Job 共享不在本次设计范围内。

**实现取舍。** 保留现有生产 Job 的 RDD 来源。片段路径复用同一张 DAG、输出跟踪器和发布流程。另建 Job 调度图会重复维护父依赖与修订版本，伪造 RDD 信息则会误导指标和历史记录。[隔离实现](#isolated-fragment-job)通过进程内附件交接来源和通知。

**交接验收范围。** 下列场景纳入执行对照。服务用例中由测试回调选择生产编译或片段编译。

| 场景 | 要核对的证据 | 可复用的局部依据 |
|---|---|---|
| 正常返回与全部过滤 | 单一结果任务，别名和重复位置正确，零行仍有正确类型。生产侧核对一次发布通知及输出位置 0 | [单任务本地交付对照](#single-task-local-delivery)、[NativeJob 的选择与回执](../../modules/query/runtime/master/tests/native_job_test.cpp) |
| 派发前拒绝与取消 | 来源或授权失败不启动任务，保留原错误。取消生效后不交付结果，已取得的读取租约完成释放 | [固定快照与取消交接](#before-dispatch)、[query_preparation](../../modules/query/integration/tests/query_preparation_test.cpp)、[metadata_read_scope](../../modules/query/integration/tests/metadata_read_scope_test.cpp) |
| 最终结果文件丢失 | 只补缺失任务，发布回执引用补算后的选择 | [双任务补算对照](#result-fetch-recovery) |
| 取消或异常与发布相遇 | 检查文件提交前后取消、监听器和服务回调异常，确认可见性和终态通知次数 | [服务交付与独立 Job 对照](#publication-boundary)、[已有 Job 终态用例](../../modules/query/runtime/master/tests/native_job_test.cpp) |

<a id="single-task-local-delivery"></a>
#### EXEC-07-07 · 单任务本地交付对照

[NativeReadExecutionComparison](../../modules/query/integration/tests/native_read_comparison_test.cpp) 新增两个独立 IT。每例创建一个 Parquet 文件，两条路径分别使用注册的单 Worker 和 Coordinator，关闭 AQE，显式请求 `LocalFile`。计划须只有一个结果 Stage、一个 Task、一个来源读口和零 Exchange。两侧都检查公开投影对应的存储列、唯一选中尝试、实际文件的字节数和指纹，并在发布后检查取消请求不再生效。

| 用例 | 独立预期 |
|---|---|
| `SingleTaskLocalDeliveryPreservesAliasesAndDuplicates` | 交付列依次为 `k, a, b`，保留一行 `(NULL,2,2)` 和两行 `(1,3,3)`，排除零值和 NULL 谓词输入 |
| `SingleTaskLocalDeliveryKeepsSchemaAfterFilteringAllRows` | 输入有三行，交付文件零行，仍有三个 BIGINT 列。必须实际执行并选中任务，不能走零任务的 `sealed_empty` 路径 |

生产路径保留[原生结果动作](../../modules/query/integration/src/native_result_action.cpp)。从查询历史核对 Job 注册、Stage 完成、Job 成功、输出位置 0 的一次通知和 Job 关闭。将[默认监听器](../../modules/query/runtime/master/src/query/native_job.cpp)记录的 Task、Attempt、轮次、定义指纹及发布指纹与执行记录、查询绑定的 EP 和实际文件交叉核对。片段路径只派发编解码后的 EP，预期看到 Stage 完成且没有原生 Job 事件。这一差异用于记录待补的来源与通知，不能据此宣称 Job 已等价。

两例复用[现有 IT 注册](../../modules/query/tests/registration/main.cmake)及双向行集比较。测试目标通过 `lemo_table` 从实际文件读取列名和类型。这两例未经过 QueryService，未证明授权、租约或服务交付行为。

<a id="before-dispatch"></a>
#### EXEC-07-08 · 派发前拒绝与取消

读取作用域可以早于执行 DAG 存在。来源解析报错时，[ScopedQueryCompiler](../../modules/query/integration/src/query_preparation.cpp)负责结束已经取得的读取。编译成功后，若取消已生效，[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)接收迟到的编译结果并在创建 Coordinator 之前结束读取。两处都不能依赖 Job 的关闭回调。

[三条 IT](../../modules/query/integration/tests/native_read_comparison_test.cpp) 通过 ClusterClient 提交固定版本的单表查询，使用真实查询服务、[来源解析](../../modules/query/integration/src/read/fixed_sources.cpp)和[读取管理器](../../modules/query/integration/src/read/metadata_read_scope.cpp)。元数据端使用[受控 RPC 服务](../../modules/query/integration/tests/read_scope_peer.hpp)和独立日志目录。两条取消用例等到单任务计划编译完成并确认读取尚未释放，才请求取消。规划回调收到取消通知后仍返回有效计划，以便单独检查服务的清理责任。

| 用例 | 触发条件与预期 |
|---|---|
| `MismatchedSnapshotAbortsAcquisitionBeforeDispatch` | 表身份与目录版本匹配，元数据端返回另一快照。生产编译入口应在固定来源解析时拒绝，保留原错误与 SQLSTATE `0A000` |
| `CancelBeforeDispatchReleasesCompiledProductionRead` | 生产编译返回带原生 Job 的计划，服务应在规划阶段以 `57014` 结束 |
| `CancelBeforeDispatchReleasesCompiledFragmentRead` | 测试回调将读取作用域附在片段 EP 外的 CompiledQuery 上，未创建原生 Job。服务应执行相同的取消清理 |

三例均要求服务没有安装执行计划、记录任务或发布文件，结果描述为空。元数据端应先收到原事务的撤销，再删除读取日志。删除前检查持久化的撤销决定、本地已退出、尚未绑定执行身份及未登记 Worker。这里未注册 Worker，不能据此推断派发后的远端排空行为。片段接线仅在测试内，未改变生产规划入口或验证完整 Catalog 权限。

<a id="result-fetch-recovery"></a>
#### EXEC-07-09 · 最终结果获取失败与补算

[两条 IT](../../modules/query/integration/tests/native_read_comparison_test.cpp)各用一个注册 Worker、两个输入文件和一个无 Exchange 的结果 Stage。关闭 AQE，显式请求本地文件交付。首次物化选中两个任务后，测试观察器按 Worker 会话、任务尝试、端口和分区定位第二个任务的文件，核对大小后删除一次。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)获取失败后，应把该输出交回 [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)。

两例预期同一计划产生两次物化、三条执行记录。第一轮的两个 Attempt 中，第一个继续有效，第二个因文件不可用而失效。第二轮只为缺失任务增加一个 Attempt。最终文件须保留 `k, a, b` 的列名和类型、一行 `(NULL,2,2)`、两行 `(1,3,3)` 和一行 `(4,7,7)`。重复行来自不同任务，可检查补算后是否漏行或重复交付。

| 用例 | 发布与通知预期 |
|---|---|
| `ProductionJobPublishesOnlyRepairedSelectionAfterResultLoss` | 保留原生结果动作。Job 注册、成功、关闭各一次。两个输出位置各收到一次回执，分别引用保留的 Attempt 和替换后的 Attempt。两者均使用第二轮的结果及同一份最终文件指纹 |
| `FragmentDagRecomputesOnlyMissingResultWithoutJob` | 片段 EP 经编解码后直接派发。记录两次 Stage 完成，没有原生 Job 事件 |

对照 Spark 4.0.1 的 [submitMissingTasks](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1581-L1585) 和 [DAGSchedulerSuite 获取失败用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1000-L1022)，沿用保留有效结果、只重提缺失分区的约束。Spark 用例触发 Shuffle 获取失败。这里触发最终 Worker 文件获取失败，回执时点按 Lemo 的[发布流程](../../modules/query/runtime/master/src/query/native_job.cpp)核对。两例未经过 QueryService，未覆盖远程分区交付、Worker 下线或跨机恢复。

<a id="publication-boundary"></a>
#### EXEC-07-10 · 结果发布、取消与回调异常

**先区分三个时点。** [调度器](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)提交选中输出后，文件仍可能丢失，取消仍可生效。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)的 `publish_result` 持终态锁检查取消、重命名本地文件并登记指纹。此后取消应被拒绝。[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)稍后登记结果令牌、列和成功终态，客户端此时才能打开游标。服务释放请求再回收文件。

[六条服务 IT](../../modules/query/integration/tests/native_read_comparison_test.cpp)使用真实注册的单 Worker、一个结果任务、本地文件和关闭的 AQE。每个场景分别以 `Production` 和 `Fragment` 为用例名前缀。前者保留绑定原生 Job 的结果动作，后者只将 EP 放入 CompiledQuery。两侧共用服务交付流程，分别检查服务历史、执行身份、Job 事件和最终文件释放。

| 用例后缀 | 触发时点 | 独立预期 |
|---|---|---|
| `CancelAfterSelectionPreventsPublication` | 在物化完成回调暂停，文件尚未提交 | 取消获准，执行阶段以 `57014` 结束。文件和游标不可用，服务无成功回调。生产 Job 失败并关闭 |
| `CancelAfterFileCommitPreservesResult` | 在物化观察器成功关闭时暂停，已能读取文件指纹，服务仍在执行 | 服务尚不能打开游标，取消被拒绝。服务成功后交付同一指纹，成功回调恰好一次 |
| `ThrowingServiceCallbackPreservesResultAndNextQuery` | `read_published` 在服务成功后抛错 | 等待回调持有者释放，再读取完整结果。释放查询后，同一服务可再次提交并以新令牌读取相同数据 |

成功路径通过客户端开游标，检查三个 BIGINT 列 `k, a, b`，以每批至多两行读取到 EOF，保留一行 `(NULL,2,2)` 和两行 `(1,3,3)`。以上场景用测试目录绑定固定文件，未接入真实元数据读取租约，也未验证远程分区或归档交付。

**原生 Job 的监听器异常单独核对。** [原生结果动作](../../modules/query/integration/src/native_result_stage.cpp)要求编译对象身份一致。`NativeJobListenerFailureKeepsNextReceiptAndPublishedFile` 单独调用 Coordinator 的 Job 入口，复制编译附件注入测试监听器，未经过该工厂。首个输出通知抛错时，[NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp)应将原异常交给动作错误回调和监听器失败回调，继续通知第二个输出，最后向动作观察器同时交付发布回执和原异常。该例核对两个任务对应的位置、同一发布指纹与文件内容。不能由此推断原生结果动作接到错误后对服务调用者的行为。

核读 Spark 4.0.1 的 [handleJobCancellation](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2859-L2868)、[取消清理](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2996-L3007)和[取消用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L914-L926)，并对照[结果处理器异常](#result-source-evidence)。保留按 Job 状态决定是否取消、清理后通知和异常后继续处理查询的要求。Spark 向动作调用方报告包装异常。Lemo 的本地文件提交、分区通知和服务成功回调有各自的时点，文件提交后不因回调错误回滚。未运行上游测试。

<a id="execution-handoff"></a>
#### EXEC-07-11 · 职责划分与接入决策

**固定读只展开一次任务依赖。** 选定片段、分布和交换后，直接将任务及其读口写入 EP。Job 引用检查过的图和目标输出，附上本次请求需要的来源、动作和通知。一次补算可以改变选中的 Attempt，保持 Job 身份和请求的输出位置不变。只有计划本身获准修订时才更换快照。

| 对象 | 固定读建议 | 决策依据 |
|---|---|---|
| DuckDB LP 与片段 | 关系计算保留在 LP 中。先比较跨节点移动和分区要求，再展开选定方案。Worker 绑定实际输入后生成本地 PP | [切分与展开](#exec-07)中的换键示例。局部 Pipeline 的增减不改变父分区覆盖 |
| RDD 分区依赖 | 用 EP 的来源范围、父任务、读口和桶区间表达可重算的输入。已能完整描述这几项的固定读无需再生成一张 RDD 计算图 | [共享读口](#shared-cte)说明共享写出仍须保留每个输入引用。[最终文件补算](#result-fetch-recovery)补充同一图内保留和替换输出的验证条件 |
| DAG 与运行状态 | EP 快照定义合法任务。DAGScheduler 选择当前需要执行的子集。输出管理保存有效选择，TaskScheduler 分配尝试并调度 | [调度职责](../design/master.md#查询执行与状态交接)。若 Job 也保存每个任务的最新成功尝试，文件丢失时就有两处需要一起撤销 |
| Job 与来源 | Job 保留请求目标、输出位置及通知进度。现有 RDD 编译链继续提供真实来源和指标。片段路径的来源需要单独证明 | [来源捕获](../../modules/query/integration/src/native_job_compilation.cpp)读取根 RDD、窄依赖祖先、资源配置、确定性及原始指标。[来源校验](../../modules/query/scheduler/src/stage.cpp)要求这些信息匹配，Stage 编号无法替代 |
| 服务请求 | 保留授权、固定来源、取消、读取租约、对外可见性和释放。它们的生命周期可跨越 Job 的创建和结束 | [派发前取消](#before-dispatch)、[发布窗口](#publication-boundary)与[执行期读取释放](#action-read-scope)均有执行对照 |

**同一张图仍需说明请求的用途。** 例如准备广播时，EP 的结果端口仍描述列，但载荷归 Shuffle。[端口选择](../../modules/query/runtime/master/src/query/task_result_port.hpp)及[对应单测](../../modules/query/runtime/master/tests/native_job_test.cpp)根据动作区分普通读、准备和表写入。因此首批仅讨论普通读。沿用 Spark 的[分区与来源约束](#single-stage-job)，把已展开的任务依赖交给现有 DAG。没有证据支持把所有准备作业、缓存、表写入一起改为裸 EP。

执行发布、动作返回和客户端可见性分别核对。具体交接见[原生结果动作失败](#action-failure)，来源和指标的保留条件见[片段来源](#fragment-provenance)。

[片段 Job 的进程内合同](#fragment-result-job)已用于隔离入口。[服务准入与远程交付](#production-admission)仍需单独评审。

<a id="action-failure"></a>
#### EXEC-07-12 · 原生结果动作失败时，文件、请求与读取如何结束

**文件已经提交，查询仍可能失败。** 以下为 `4f327c999` 的静态推演。限定为单个固定文件、单任务普通读、本地交付，排除缓存重试、写入和准备作业。假设已进入原生结果动作，最后一个分区的监听器抛出可传递的普通 `std::runtime_error`，此前没有取消或其他错误。

| 时点 | 负责者与可观察事实 |
|---|---|
| 文件提交 | [Coordinator::publish_result](../../modules/query/runtime/master/src/query/coordinator.cpp) 在终态锁内检查取消、重命名并记录指纹。此后请求取消返回拒绝。此时服务没有结果令牌 |
| Job 通知 | [NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp) 先完成最后一个输出位置的记账并解除 Job 关联，再调用监听器。异常经 `action_failed` 和 `job_failed` 传递。动作观察器收到发布回执及首个动作错误。不能重新派发，也不能再报一次 Job 结束 |
| 动作返回 | [结果动作桥](../../modules/query/integration/src/native_result_action.cpp) 优先记录错误。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 已按成功路径执行清理并返回文件描述，随后 [MaterializationHandle::get_ready](../../modules/query/execution/src/adaptive/materialization_future.cpp) 重新抛错。[原生结果 Stage](../../modules/query/integration/src/native_result_stage.cpp) 将失败传给本次提交，服务未取得交付值 |
| 请求结束 | [QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 的 `execute_read` 抛错，跳过 `finish(true)`、结果登记和 `read_published`。作用域守卫请求 `finish(false)`。普通错误预期为 `failed / execution / XX000`，保留错误内容，游标不可打开。带 SQLSTATE 的异常或真实取消另按现有分类处理 |
| 文件与读取回收 | 服务显式释放或消费到期清理经 `retire_query_files` 回收本次目录。[元数据读取作用域](../../modules/query/integration/src/read/metadata_read_scope.cpp) 独立记录首次结束决定，等待本地退出和已登记 Worker 的关闭确认，再撤销读取并删除作用域日志。关闭未知或写日志失败按既有机制重试。服务报错、文件回收都不能代替 Worker 关闭证明 |

正常返回时先由服务调用 `finish(true)`。守卫析构再调用 `finish(false)` 时，[Scope::finish](../../modules/query/integration/src/read/metadata_read_scope.cpp) 保留第一次决定。若抛错的是服务登记成功后的 `read_published`，服务只记录回调异常，客户端仍能读取结果。两个故障注入点必须分开。

**验证边界。** [已有网络夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)和[服务回调用例](#publication-boundary)将原生动作与监听器异常分开检查。[新增两例](#action-read-scope)联合检查以下过程。

用例在 `make_native_result_action_factory` 之前装入测试监听器，保留校验记录和编译对象身份。执行期核对非空执行身份及实际 Worker。

1. 通知到达时文件指纹与回执一致，服务尚无游标。失败例只触发一次原异常，执行记录没有第二次尝试，服务成功回调为零。成功例应取得同一文件的令牌与列。
2. 暂缓转交 Worker 关闭证明，确认读取日志仍在，未提前结束事务。放行后核对同一事务的撤销或提交及日志删除。单独核对客户端释放后目录被回收，两条清理链之间不规定先后。
3. 在同一服务上再提交独立请求，核对新执行身份与结果。若只能在动作返回后包装抛错，证据仅覆盖服务，不能据此声称验证了动作桥。

<a id="fragment-provenance"></a>
#### EXEC-07-13 · 脱离 RDD 计算图后仍需要的来源与指标

**将来源证明与任务依赖分开。** [生产捕获](../../modules/query/integration/src/native_job_compilation.cpp)依赖真实 RDD 及窄依赖祖先。片段路径沿用注册上下文和资源配置，另行签发来源证明。下表列出接入条件，当前实现范围见[隔离入口](#isolated-fragment-job)。

| 事实 | 最小来源与消费位置 | 必须阻止的错误 |
|---|---|---|
| 来源与执行身份 | integration 从已授权的固定读取、任务输入范围、结果端口及计划校验记录建立片段来源。执行时再核对查询快照及目标。调用位置取自当前请求，StageInfo 明示片段来源 | 同列名的另一快照、来自另一编译对象的附件、用 Stage ID 充当 RDD ID。现有 [RDD 配方重绑](../../modules/query/integration/src/native_job_compilation.cpp) 仍只接收合格 RDD 来源 |
| 资源配置 | 从真实上下文取得默认 ResourceProfile 和调用位置。任务资源仍由现有调度与 Registry 决定 | 用常量假定默认配置，丢掉自定义资源、Barrier 或其他前置约束 |
| 可重算性 | 首批限固定输入、直接列投影和已证明确定的逐行过滤。校验绑定环境和实际读取范围。无顺序保证的 SQL 按行袋验收 | 仅因只有一个文件就声明确定。依赖不稳定函数、输入顺序或未固定外部状态时，保留原规划路径 |
| 每轮 Stage 指标 | [Stage::observe_native_attempt](../../modules/query/scheduler/src/stage.cpp) 先检查任务域、轮次与任务数，再由原注册上下文创建新的 TaskMetrics。保留同一 Stage 的轮次来源 | 复用旧轮指标实例，因 Job 重建而重置轮次，或在过期绑定上注册指标 |
| SQL 指标和累加器 | [原始目标捕获](../../modules/query/integration/src/native_job_compilation.cpp)保留定义与原始句柄。[MetricsCompletion](../../modules/query/integration/src/metrics_completion.cpp)准备更新，[TaskSetManager](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)在选中前提交。按真实结果任务角色去重 | 无法证明原目标时静默删掉指标，用 Job 成功回调再累计一次，或将相同 Attempt 的冲突摘要当作重放 |

**补算反例。** 同一查询、Stage、Task 的 Attempt 0 已提交结果指标，文件丢失后 Attempt 1 被选中。最终回执必须指向 Attempt 1。结果指标按逻辑任务去重，不能因为回执换了 Attempt 就再加一次。相同 Attempt 重放要求摘要一致，提交冲突应重新准备，不能提前把任务标成已选中。这个约束限于结果任务，不能推广到所有 Shuffle 指标。可复用 [MetricRolesFollowSourceStages 和 SharedStagePreservesSourceOrderAndFencesTheWholeRound](../../modules/query/runtime/master/tests/native_job_test.cpp) 的角色和轮次断言，仍需为片段补上指标绑定和丢失重算的联合证据。

**上游依据。** 固定 Spark 4.0.1 提交同[结果源码对照](#result-source-evidence)。[依赖与资源遍历](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L715-L737)沿窄依赖收集资源与 Shuffle 边界，[资源用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L3648-L3687)区分默认配置和冲突。[结果任务完成](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1921-L1938)和[重复完成用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2424-L2456)要求同一结果只累计一次。[不确定 Stage 的部分结果用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L3171-L3214)说明已交付部分结果会改变可恢复性。Lemo 首批只接纳确定性有依据的普通读，保留原有指标提交与补算流程。未移植 Spark 的资源合并或不确定 Stage 回滚，也未运行上游用例。

<a id="fragment-result-job"></a>
#### EXEC-07-14 · 最小片段 Job 方案

**只扩展来源和结果动作，复用现有 Job 生命周期。** 以一张表、一个完整输入文件、一个结果任务的过滤投影为例。设执行 Stage 为 S，任务为 T，结果端口为 P。分区通知位置是 0，即使 T 的编号不为 0。下图只描述拟议的进程内交接。

```text
固定输入 → DuckDB LP → 片段 → EP〔S、T、P〕
CompiledQuery
  ├─ EP → 绑定查询身份 → 受检快照
  └─ 进程内附件 → 来源证明、指标工厂、结果动作
ResultAction → Coordinator
  ├─ DAGScheduler → TaskScheduler → Worker
  └─ NativeJobExecution 观察同一快照的轮次与发布
动作成功返回 → QueryService 登记结果
```

**候选方案比较。** 裸 EP 可验证数据和调度，但缺少生产 Job 的来源、指标及动作错误交接。再跑一遍 RDD 编译以取得这些信息，需要证明两份独立规划的任务和指标逐项对应。隔离实现沿用 [CompiledQuery](../../modules/query/api/execution/include/lemo/query/compiled_query.hpp) 的附件及 [NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp) 的分区回执。

| 接口与归属 | 职责 | 沿用的约束 |
|---|---|---|
| integration 读应用 | 在[已有应用上下文](../../modules/query/integration/src/native_read_application.cpp)内构造片段的来源和结果动作。由同一次编译产生计划、校验记录和附件，编译时不分配 Worker 或 Attempt | 复用[上下文的默认资源配置与调用位置](../../modules/query/rdd/src/native_spark_context.cpp)。不得将上下文、回调或选中 Attempt 编码进 EP |
| [NativeCompiledStage](../../modules/query/api/execution/include/lemo/query/native_job.hpp) 与 scheduler | 来源作为互斥选择，保留原有 RDD 来源，增加持有校验依据的片段来源。每个来源显式关联执行 Stage 和端口。只有一个最终结果动作，无准备目标。[固定分组](#fragment-group-job)可带一个 Map 父依赖，[双表 Join](#fragment-join-job)可带两个 Map 或一个内部广播收集父依赖 | [Stage](../../modules/query/scheduler/src/stage.cpp)按来源分别校验。片段分支须落实[来源与指标](#fragment-provenance)，StageInfo 及其消费者须能识别该来源。原 RDD 校验和配方命中条件不放宽 |
| master 结果 Job | 复用 `StageIndex`、`Domain`、`before_begin`、`stage_completed`、`prepare_result` 和 `published`。用原任务顺序映射输出位置。只在当前来源和编译记录匹配快照时注册 | [Domain](../../modules/query/runtime/master/src/query/native_job.cpp)核对真实任务与读口。首轮接收完整任务域，补算只接受当前缺失子集。新轮次撤销旧准备视图，保留原 Job，按最终有效选择通知 |
| integration 结果动作 | 在已有 `ResultActionFactory` 接口提供只服务片段的实现。工厂捕获编译身份及证明，每次执行创建独立观察器。复用 `make_result_observer` 和 Coordinator 执行入口 | 入口核对同一编译附件、计划、目标与交付方式。成功须有同一查询、定义、结果轮次、交付类型和指纹的回执。动作错误按[异常交接](#action-failure)处理。原生工厂继续校验真实 SparkPlan 与 Session |

**如何防止混用。** 读应用生成片段绑定，不能从已保存的 EP 或用户设置恢复注册资格。查询绑定后再由 [NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp) 核对计划与来源映射。具体字段见[片段来源与指标接口](#fragment-job-interfaces)。

**实施界限。** Worker 仍执行同一片段，任务协议、Shuffle、恢复、资源预留和发布锁都无需新增状态。首批不接受替换计划、缓存或准备作业。缺少必需的指标工厂、过期快照或冲突的目标端口均应在启动相关任务前拒绝。原有 RDD 路径保持可用，关闭可选优化不能跳过来源和覆盖校验。

**对照原则。** 同一份片段 EP 分别执行裸 DAG 与附 Job 两条路径。预期任务、输入范围、行袋及补算范围一致，附 Job 的一侧额外具有真实来源和一次终态通知。保留[现有裸 EP 用例](#result-fetch-recovery)作为对照。生产准入另按下一节决定。

<a id="production-admission"></a>
#### EXEC-07-15 · 生产读入口与首批准入依据

**本地文件限定无法命中已核对的标准 master 外部读请求。** [ClusterClient](../../modules/cluster/client/src/cluster.cpp)根据调用参数选择提交 RPC。[服务](../../modules/query/runtime/master/src/query/query_service.cpp)在接收请求时决定交付形式。普通读只要请求游标或启用了结果日志，就使用远程分区。[标准 master](../../modules/application/src/cluster.cpp)直接安装 [Catalog 结果日志](../../modules/application/src/result_journal.hpp)。本地导出文件也不能证明服务内部走了本地交付。

| 调用方 | 提交方式 | 标准 master 的交付 |
|---|---|---|
| [DuckDB Frontend](../../modules/frontend/duckdb/src/service.cpp) | 普通查询调用 `submit_plan(..., true)`，使用 `SubmitCursorPlan` | 远程分区，走结果归档 |
| [PG 会话](../../modules/frontend/postgres/src/pg_session.hpp)与 [Spark SQL CLI](../../modules/frontend/spark_sql/src/cli.cpp) | 读请求显式传入 `true`，使用 `SubmitCursorPlan` | 远程分区，走结果归档 |
| [cluster-sql 与普通集群提交](../../modules/application/src/cluster.cpp) | 默认 `SubmitPlan` | 结果日志使普通读也走远程分区和归档 |
| [分支服务夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp) | 未安装结果日志，分别请求 `SubmitPlan` 和 `SubmitCursorPlan` | 本地文件或远程分区，均不含归档 |

**输入资格和交付资格分开决定。** [生产读路由设计](#fragment-route)限定[固定过滤投影](#fragment-split-admission)如何使用同一份固定输入。服务保留原请求的交付方式。要求远程结果及归档合同通过验收，不能为试点关闭结果日志、改变客户端请求或增设本地文件特例。显式接入范围见 [EXEC-11](#exec-11)。

**远程交付仍需证明的边界。** [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)对选中输出保留、续租并发布远程清单，[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)负责归档、对外登记和消费释放。下表列出完整要求，[新增远程用例](#remote-read-comparison)只覆盖其中一部分。

| 条件 | 必须看到的事实 | 已有局部依据 |
|---|---|---|
| 有行或全部被过滤 | 回执指纹对应远程清单，逐文件摘要另行核对。全过滤的真实任务仍保留一个空输出和正确列，不能与零任务的 `sealed_empty` 混用 | [结果描述](../../modules/query/api/execution/include/lemo/query/query_result.hpp)、[原生结果动作夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) |
| 发布前保留或续租失败 | 记录可能已经生效的请求，尝试释放本轮临时持有。能定位具体输出的 `NetworkError` 交原 DAG 补算，不能把任意异常归为输出丢失。取消获准后不能发布 | [保留窗口用例](../../modules/query/runtime/master/tests/result_retention_contract_test.cpp)、[最终结果恢复夹具](../../modules/query/integration/tests/native_job_final_recovery.hpp) |
| 清单已提交、原生动作抛错 | 核对服务登记前的主动清理与接管后的独立责任 | [服务对照](#remote-native-action-comparison)、[Worker 单测](#remote-worker-capacity)和[交接实现](#remote-handoff-implementation) |
| 归档、重启与客户端释放 | 归档先记录待完成状态，再核对 Worker 身份、逐文件摘要和到期时间，最后提交。提交结果未知时不能擅自删除。客户端在保留期内释放只分离消费者，需另证到期回收 | [服务归档与恢复](../../modules/query/runtime/master/src/query/query_service.cpp)、[游标重放和关闭](../../modules/query/runtime/master/tests/result_cursor_test.cpp) |

默认启用仍待确认。[动作失败清理](#remote-handoff-implementation)和[归档、重启与到期清理](#fragment-archive)已纳入统一验证。

<a id="action-read-scope"></a>
#### EXEC-07-16 · 最后一个分区通知与读取释放

`fab6bed95` 在[现有执行对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)加入成功和抛错两例。两例均通过固定来源解析器、真实 MetadataReadManager、QueryService、Registry 和一个 Worker，Catalog 由测试端提供。为在身份绑定前注入监听器，[测试编译入口](../../modules/query/integration/tests/observed_native_read.hpp)自行组合原生 Session、SQL RDD、真实 lowering 和结果动作工厂，未覆盖读应用的缓存选择与规划入口。未更改生产回调。

| 观察窗口 | 两例共同要求 | 抛错例的差异 |
|---|---|---|
| 最后一个分区回调暂停 | 本地文件与回执的字节数、摘要相同。请求仍在执行，没有令牌，不能打开游标 | 放行后由该回调抛出指定异常 |
| 原生动作结束 | 唯一尝试被选中，Job 成功记账一次并关闭一次。正常例的服务成功回调一次，游标保留列、重复行和 NULL | 错误按 `action_failed → job_failed` 传递，异常对象相同。请求以 `failed / execution / XX000` 结束，保留错误信息，无成功回调或可读结果 |
| Registry 已确认关闭，暂缓通知读取管理器 | 读取日志仍在，只有一次申请。客户端释放后结果目录消失，读取事务仍在等待 | 与成功例相同，释放文件不能代替 Worker 关闭证明 |
| 转交真实关闭确认 | 核对同一事务、非空执行身份、Worker 标识和实例、参与者已关闭及本地已退出。正常例提交读取，最后删除日志 | 撤销同一读取。两例都在同一服务和规划宿主上再提交一次独立固定文件请求，核对新的执行身份及游标结果 |

后续请求直接使用夹具的固定文件，未再次申请元数据读取。这里控制的是关闭确认的**转交时点**，未模拟 Worker 失联或进程重启。

<a id="remote-read-comparison"></a>
#### EXEC-07-17 · 远程分区交付

`42a93ee01` 用 [SubmitCursorPlan](../../modules/cluster/client/src/cluster.cpp) 进入未装结果归档日志的服务。生产编译的原生结果动作和片段裸 EP 各有两例。每例一个真实任务。第一组要求游标读出一行 `(NULL,2,2)` 和两行 `(1,3,3)`，第二组全部过滤后仍提供三列 BIGINT、一个真实空文件和 EOF，不能返回零任务标记。

从物化观察器取得实际选中尝试，向同一 Worker 实例续租并下载文件。用下载内容的指纹、选中坐标、持有键和实例重建 [远程清单](../../modules/query/runtime/master/src/query/coordinator.cpp)，与服务给出的字节数和摘要比较。生产侧另查分区通知中的清单摘要，裸 EP 不应出现 Job 事件。服务目录不应有本地交付文件。关闭游标后仍可续租，显式释放请求后须收到 [ResultStore](../../modules/cluster/worker/src/result_store.cpp) 的租约不可用错误，其他网络错误不能充当释放证明。这里核对逻辑持有，未测磁盘空间最终回收。

<a id="remote-read-recovery"></a>
#### EXEC-07-18 · 远程结果丢失与补算

`156a9b068` 复用[本地结果丢失夹具](#result-fetch-recovery)，分别通过生产结果动作与裸 EP 请求远程交付。第二个任务的已选中文件在第一次保留前被移除。只允许该任务因保留失败失效并进入第二轮，首个任务沿用 Attempt 0。两轮合计三次尝试，最终清单按原任务顺序引用完好输出与替代输出，原生 Job 只通知最终选择。

用两个真实文件重建清单，逐项核对返回的 Worker、持有键、长度与摘要，再用双向 `EXCEPT ALL` 核对跨文件重复行、NULL 与过滤结果。丢失尝试不可续租，最终两项须可续租。此处由直接消费者调用 `release_results`，收到确认后逐项核对不能续租。这不证明失败轮次的每次临时保留都曾生效或已被单独撤销，也不覆盖释放响应丢失、到期或 Catalog 归档恢复。

**源码对照。** 核读固定 Spark 4.0.1 的 [DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1959-L2004)、[结果处理器异常后继续查询](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2354-L2378)和[缺失输出重提](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1000-L1022)。借用最后一项先记账、再回调，以及按缺失分区恢复的约束。Spark 的重提交用例注入 Shuffle 读取失败，Lemo 在最终文件保留时注入丢失。远程清单、读取事务与 Worker 租约遵循本项目合同。未运行上游用例。

<a id="fragment-job-interfaces"></a>
#### EXEC-07-19 · 片段来源与指标接口

**同一套 Stage 和 Job 接受两种互斥的来源。** [冻结逻辑](../../modules/query/scheduler/src/stage.cpp)在 RDD 分支要求根 RDD 和非空 RDDInfo。片段来源仅公开坐标，由 Job 持有身份和完整校验记录。具体依赖见[模块分界](../reference/modules.md)。

| 位置 | 输入和输出 | 校验及生命周期 |
|---|---|---|
| scheduler 的 `NativeStageProvenance` | 公共字段保留 `call_site`、`profile_id`、`determinism`、`make_registered_metrics`。`RddOrigin` 持有根 ID 和祖先列表，`FragmentOrigin` 记录执行 Stage、端口和仅写端持有的 Shuffle ID | 来源用 `variant` 表达。Job 用同一次编译产生的不可变来源对象核对身份。scheduler 保留 RDD 冻结和根一致性校验，片段分支检查写端身份与父依赖 |
| integration 与 [NativeJobCompilation](../../modules/query/api/execution/include/lemo/query/native_job.hpp) | `FragmentJobBinding` 只关联来源对象和 `definition`。完整快照、任务、读口、文件与范围由校验记录覆盖。结果工厂捕获原 Job | 一次编译一个身份，禁止根据 EP 摘要重建。调用位置、默认资源、指标注册来自真实应用上下文。片段不能命中 RDD 配方捕获或重绑 |
| master 的 `StageIndex` 与 `Domain` | 先核对 Job、来源、动作工厂同属一次编译，再用既有计划校验记录和执行快照检查读口、任务域和目标。来源 Stage 的 `id`、EP 的 `execution_stage`、任务 ID 和输出位置分别解析 | 固定投影与单任务分组只接收一个完整 Result，多任务分组还需一个 Hash 写端。来源与绑定必须成对存在，错配在注册指标或派发前失败。轮次、缺失子集和有效尝试仍取自原 DAG 与输出管理 |
| scheduler 的 `StageInfo` | 只暴露来源类别和片段执行坐标。片段的 RDD 列表为空，RDD 路径继续复制原列表 | 调用者按来源分支，不能靠空列表猜测。不得向诊断对象泄露编译身份、事务、回调或文件租约。首批不改序列化格式 |

**两种指标的寿命不同。**

1. 每轮 Stage 的 `make_registered_metrics()` 从原上下文注册全新的 TaskMetrics。沿用 `observe_native_attempt` 的域、轮次、任务数和实例校验，构造 StageInfo 时再次核对绑定。失败不能发布新一轮信息。
2. 每次执行的 SQL 指标复用 [capture_metrics](../../modules/query/integration/src/native_job_compilation.cpp) 的目标解析。遍历受检任务模板与所有变体，按累加器 ID、类别及定义核对原始句柄。首批只接纳能证明目标完整的片段。确实没有目标时保留空目标工厂，不能用空目标掩盖缺失的计数器。
3. 沿用 `make_metrics_completion() → MetricsPreparation`，每次执行创建一个 [MetricsCompletion](../../modules/query/integration/src/metrics_completion.cpp)，跨补算轮次保留。依据[受检快照](../../modules/query/api/execution/include/lemo/query/detail/native_metric_targets.hpp)和 StageIndex 的真实 Result 角色准备提交。完成流程在选中前调用提交函数，冲突返回 false 时重新准备。监听器只消费发布回执。
4. 重放同一已登记尝试须匹配摘要。不同尝试命中同一结果输出键 `(query, stage, task)` 时，不再累计。第二轮的 Stage 指标仍须是新实例，回执仍须指向新尝试。该规则沿用[结果去重依据](#fragment-provenance)，不扩展到 Shuffle。

**验证边界。** 先对照同一片段的裸 DAG 与附 Job 版本。空目标用例不能替代真实非空指标的补算验证。生产路由、归档和协议不随此步启用。

<a id="isolated-fragment-job"></a>
#### EXEC-07-20 · 两种 Stage 来源

`7c6ecfed6` 在 [NativeStageProvenance](../../modules/query/scheduler/include/lemo/scheduler/native_stage_input.hpp) 中区分 RDD 和片段。[Stage](../../modules/query/scheduler/src/stage.cpp) 对片段要求确定性、无父依赖的 Result，首轮覆盖全部分区。[StageInfo](../../modules/query/scheduler/src/stage_info.cpp) 保留片段坐标，RDD 列表为空。注册器按轮创建 TaskMetrics，诊断对象不持有编译证明或注册回调。

#### EXEC-07-21 · 编译身份与指标提交

`51b9686eb` 复用[读应用的上下文和指标捕获](../../modules/query/integration/src/native_job_compilation.cpp)。[Master](../../modules/query/runtime/master/src/query/native_job.cpp) 在创建观察者之前核对不可变来源、计划证明和结果端口。拒绝混搭来源、缺少指标工厂或替换图。编译身份保留在进程内，裸 EP 不携带这些资格。

核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1923-L2003) 与 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2354-L2455)，结合[默认资源与重复完成](#fragment-provenance)及[丢失补算](#remote-read-recovery)。保留按逻辑结果去重、完成后通知和回调异常传播。Lemo 的 [MetricsCompletion](../../modules/query/integration/src/metrics_completion.cpp) 跨补算轮次持有提交记录，选中尝试与文件失效仍由原有输出跟踪器处理。这里没有移植 Spark 的 RDD 遍历或恢复状态机，也未运行上游用例。

#### EXEC-07-22 · 固定投影的本地结果动作

`6298926cd` 和 `ac01f3d66` 增加显式入口 [compile_fragment_job](../../modules/query/integration/src/fragment_job.cpp)。读取由调用方固定并持有。最初覆盖单表、直接列投影与受限的确定性过滤。扩展范围见[当前准入](#scoped-fragment-read)。[扫描任务](#fragment-split-admission)由固定分片展开。可选行数指标通过既有 DuckDB 绑定器生成，在优化后添加到输出端。[片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp) 返回 EP 及同一次校验的证明，无需再生成 RDD 图或再校验一次整图。

结果工厂每次创建独立动作。首批动作交付本地文件，核对本次编译与查询快照，允许测试观察物化及失效。返回前要求一次终态通知、有效轮次和匹配的文件指纹。取消或失败沿现有异常路径返回。无新增执行阶段或 Worker 协议。[远程分区](#fragment-remote-delivery)随后在隔离服务接入。生产路由、缓存、准备作业和整图替换仍不在范围内。已接入的读取修订仅限[单表分组的最终读口](#fragment-adaptive-group)。

<a id="fragment-job-comparison"></a>
#### EXEC-07-23 · 同一张执行图的对照

| 位置 | 新增 | 待核对的行为 |
|---|---|---|
| [stage_core](../../modules/query/rdd/tests/stage_core_test.cpp) | 2 | 每轮指标实例、StageInfo、拒绝 Shuffle 和不稳定来源 |
| [metrics_completion_contract](../../modules/query/integration/tests/metrics_completion_contract_test.cpp) | 1 | 同一尝试重放须匹配摘要，另一尝试不重复提交同一输出 |
| [native_read_comparison](../../modules/query/integration/tests/native_read_comparison_test.cpp) | 2 | 固定快照、文件和列投影限制，等价计划交换校验记录时拒绝 |
| [native_read_execution_comparison](../../modules/query/integration/tests/native_read_comparison_test.cpp) | 7 | 同一 EP 带或不带 Job 对照 NULL、重复行、全过滤和文件丢失。另查行数去重、取消后新动作、错误工厂与交付方式、Master 拒绝错配 |

`ae9303dcc` 中的非空指标用例要求删除第一次选中的文件后只补算丢失任务。即使执行两次，计数器的期望值仍为三行。以上均为源码预期。

<a id="fragment-service-read"></a>
#### EXEC-07-24 · 通过隔离服务提交片段 Job

[读取对照夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)通过真实 [QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 接收请求。最初由夹具管理来源解析和作用域交接，现已[交给 ScopedQueryCompiler](#scoped-fragment-read)。

这是进程内 IT。元数据服务由受控的 gRPC 对端提供，派发场景使用注册的 Worker。未改 PG 生产路由、规划接口或 Worker 协议。本节只针对本地文件，未启用归档。

#### EXEC-07-25 · 分开观察结果释放和读取结束

`4715820ab` 复用 [MetadataReadManager](../../modules/query/integration/src/read/metadata_read_scope.cpp) 与服务的 `watch_query_drain`。夹具 `DeferredDrain` 只延迟转交 Registry 取得的关闭确认，保持真实执行身份、Worker 实例和注册信息。等待确认期间先释放客户端请求。此时结果文件应已清理，读取日志仍须存在，`query_drained` 应为假。转交确认后核对同一事务的结束决定、本地退出、参与者关闭、日志删除及 `query_drained`。派发前失败则不应登记参与者。

[读取作用域](../design/metadata.md)保护输入快照，[结果生命周期](../design/master.md#result-storage-modes)管理输出和消费者。二者可以先后结束。无须让 Job 记录第二份文件持有表或 Worker 关闭状态。

#### EXEC-07-26 · 本地服务交接

| 边界 | 预期请求结果 | 预期副作用 |
|---|---|---|
| 元数据返回同表同修订的另一快照 | 规划失败，`0A000` | 撤销原申请，无执行图或任务 |
| 编译完成、尚未交给服务时取消 | 规划取消，`57014` | 丢弃已绑定的 Job，撤销读取，无 Worker 登记 |
| 已选中输出、文件尚未发布时取消 | 执行取消，`57014` | 无文件和游标，等待关闭确认后撤销读取 |
| 文件发布后请求取消 | 取消被拒，动作成功，服务通知一次 | 核对文件与回执指纹、游标列类型、NULL 和重复行，关闭确认后提交读取 |
| 真实片段动作验收回执后，外层动作抛错 | 执行失败，`XX000`，保留注入的错误 | Job 成功记录仍在，无成功通知或游标，关闭确认后撤销读取 |

最后一例在测试工厂包裹的动作返回服务前抛错，未替换片段身份或内部监听器。[原生监听器异常](#action-read-scope)由另一组用例负责。执行取消和动作失败后还会在同一服务提交独立的夹具固定文件请求，核对完整游标结果，后续请求没有再次申请元数据读取。

核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [handleJobCancellation](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2859-L2868)、[末次结果通知](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1970-L2003)、[取消用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L914-L927)和[异常回调用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2354-L2378)。沿用执行完成与回调失败分开判定、失败后继续服务的原则。读取日志、Worker 退出证明和客户端游标按 Lemo 自身合同检查，未运行上游用例。

<a id="remote-action-ownership"></a>
#### EXEC-07-27 · 远程清单发布后动作失败（问题基线）

`6f0d14de3` 的 [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 已在终态锁内提交清单，并将文件向量移入交付值。[原生动作桥](../../modules/query/integration/src/native_result_action.cpp)仍可能在获取终态或核对回执时抛错。此时服务没有收到文件描述，普通请求释放找不到目标。Worker 的查询关闭和结果租约独立，未归档文件只能等待独立租约回收。补充的[接管逻辑](#remote-handoff-implementation)已纳入统一验证。

<a id="remote-native-action-comparison"></a>
#### EXEC-07-28 · 远程原生动作交付对照

`6ed555482` 扩展[原生动作夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)。两例均使用一个固定文件、真实 QueryService、一个注册 Worker、受控元数据对端和 `SubmitCursorPlan`。结果由该 Worker 在临时目录独立保留，未安装归档日志。这里的远程表示通过 Worker RPC 交付，未涉及 S3、HDFS 或物理多机。

在最后一个分区回调暂停时，按选中的 Attempt 和输出序号定位持有键，下载实际文件并重建清单，核对 Job 回执的长度和摘要。此时请求应仍在执行，无本地结果文件、令牌或可读游标。两例分别检查以下预期。

| 用例 | 动作与服务结果 | 文件与读取 |
|---|---|---|
| `RemoteNativeActionTransfersLeaseToServiceBeforeReadCommit` | 正常返回。服务通知一次，游标保留 NULL、重复行和列类型 | 释放请求后该键不可续租。登记的 Worker 退出确认转交后提交输入读取 |
| `RemoteNativeCallbackFailureReleasesLeaseBeforeClientRelease` | 监听器抛错。Job 成功事件保留，动作和监听器报告同一异常，请求失败，无游标和成功通知 | 客户端释放请求之前原始键已不可续租。Worker 关闭确认转交后撤销读取 |

两例均在同一服务上再次提交远程查询，要求新的执行身份、正确的游标结果与正常释放。`6ed555482` 最初记录[交接空档](#remote-action-ownership)，此处列出[实现接管](#remote-handoff-implementation)后的预期。检查租约时会续租，无法据此测量自然到期时间。

上游回调依据同[本地服务交接](#fragment-service-read)。另核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [TaskResultGetter](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskResultGetter.scala#L72-L98)。Spark 的间接结果取回后可以移除对应块。Lemo 的 Worker 结果在动作返回后还要服务客户端游标，不能在第一次读取或 Job 关闭时直接移除。

<a id="remote-worker-capacity"></a>
#### EXEC-07-29 · 结果额度何时归还

`49eef412c` 在 [ResultLifecycle](../../modules/cluster/worker/tests/result_lifecycle_test.cpp) 调用真实 [ResultStore](../../modules/cluster/worker/src/result_store.cpp) 的恢复、持有、续租、释放与回收逻辑。由一条受控的归档记录占用当前 8 GiB 上限中除三字节外的额度。实际输入文件只有三字节，传输读者、远端存储和日志回应用夹具控制。

每例先证明可以保留第一份结果，另一任务因字节上限被拒。撤销后旧键应拒绝续租，下列任一条件未满足时新任务仍应因同一额度错误被拒。恢复后允许一份新结果，再多一份仍应被拒，检查重复释放不会重复归还额度。

- **传输读者退出。** 撤销未确认时保留本地文件，读者退出后回收该文件。
- **远端对象删除确认。** 首次删除未确认时保留日志，重试须使用相同 URI、长度与摘要，成功后再删除记录。
- **持久记录删除确认。** 对象已删而日志删除失败时，重试只需处理记录，不能再次删除对象。

对照同一固定提交的 [BlockInfoManager](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockInfoManager.scala#L503-L530) 及 [BlockInfoManagerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/BlockInfoManagerSuite.scala#L265-L341)，保留读者阻止删除的约束。Lemo 还须遵守[独立结果租约和删除责任](../design/worker.md)。这三例只核对 Worker 内部的接纳决定，未直接测量上节服务请求的物理磁盘、真实远端容量或删除时延。未运行上游测试。

<a id="remote-release-handoff"></a>
#### EXEC-07-30 · Coordinator 和 QueryService 的清理责任交接

**服务登记完整清单才算接管。** [QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 从 `execute_read` 得到值后，还要结束输入读取、组织续租、创建令牌或检查归档条件。只在动作内部拦截异常无法覆盖外层失败，动作返回时解除保护又会遗漏登记前的异常。当前采用[普通远程读交接合同](../reference/result-storage.md#result-publication-handoff)，实现与证据范围见[本轮记录](#remote-handoff-implementation)。

<a id="fragment-remote-admission"></a>
#### EXEC-07-31 · 片段 Job 的远程准入（设计，限隔离服务）

[裸片段远程对照](#remote-read-comparison)和[原生动作对照](#remote-native-action-comparison)分别覆盖两段路径。[带片段 Job 的服务对照](#fragment-remote-delivery)已覆盖以下要求。

1. **先满足失败清理合同。** 确定[服务接管点](#remote-release-handoff)，验证未接管时不会泄露清理责任、已接管时不会提前撤销。处理失败不得回退到另一条计算链重跑查询。
2. **再做单文件隔离交付。** 保留原固定快照、投影、任务和编译身份校验。核对交付类型、同一执行定义、最终轮次与远程清单指纹，要求无本地文件。每个文件须来自最终选中的任务、正确端口和 Worker 实例。全部过滤时仍交付一个有列定义的空文件，不能与零任务封存结果混用。
3. **分别验证消费与恢复。** 用相同输入对照正常、空结果、取消、保留失败补算、动作异常和请求释放。单独覆盖启用日志后的归档、重启、部分交接和过期清理，再按[生产准入](#production-admission)评估前端路径。不得为试点关闭日志或改变客户端交付方式。

<a id="remote-handoff-implementation"></a>
#### EXEC-07-32 · 发布时保护最终清单

`4f78ce0aa` 在 [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 对服务普通远程读接入 [RemoteResultHandoff](../../modules/query/runtime/master/src/query/remote_result_handoff.hpp)。只保存最终顺序和文件身份，不复制结果内容。发布前若取消，原有未发布清理仍负责已尝试保留的文件。发布后缓存异常不能再触发整条查询重跑。

#### EXEC-07-33 · 登记时接管

[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 校验动作返回值，失败时仍按 Coordinator 保存的原始身份清理。普通消费和带日志的归档都在服务锁内按同一执行身份接收清单。服务已经接管时，即使后续归档应答未知，交接对象也不再释放。独立 Coordinator 调用、表写入、本地交付和准备作业保持原有责任。

#### EXEC-07-34 · 动作与登记失败

[远程原生动作](#remote-native-action-comparison)中的失败例已改为要求客户端释放前该键不可续租，夹具不再代为清理。另增 `RemoteRegistrationFailureReleasesDeliveredLeaseBeforeClientRelease`，在真实动作返回、服务校验交付值之后，通过测试读取作用域在 `finish(true)` 抛错。要求 Job 完成记录不变、监听器无异常、服务保留注入错误、无游标，已交付文件失去续租资格。等 Worker 关闭证明转交后撤销输入读取，后续查询仍可消费。

依据仍为[末次回调与 Job 完成](#fragment-service-read)及[独立结果持有](#remote-native-action-comparison)。本轮复核 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DAGScheduler` 和 `DAGSchedulerSuite`。沿用回调失败保留执行完成事实和原错误的约束。Lemo 额外处理跨 Worker 文件租约，未改变上游调度算法或执行上游测试。

#### EXEC-07-35 · 清理与重复接管

[ResultRetentionContracts](../../modules/query/runtime/master/tests/result_retention_contract_test.cpp) 直接核对发布前取消、多文件释放时排空和回复丢失、错误描述不能重定向清理、登记目标错配、已接管后重复接管及归档异常、零任务封存。受控释放回调还会让诊断抛错，要求其他文件仍得到处理，首个动作错误保持不变。

尚未实测真实 RPC 超时、旧实例拒绝、S3/HDFS 删除、部分归档或重启恢复。[Worker 额度用例](#remote-worker-capacity)与服务交接分开验收。

<a id="fragment-remote-delivery"></a>
#### EXEC-07-36 · 片段 Job 远程交付

`612e7fb34` 在[片段结果动作](../../modules/query/integration/src/fragment_job.cpp)保留同一次编译与固定快照，要求每个任务有一个单分区输出口，端口与结果端口一致。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 在派发远程片段 Job 前要求已挂接[服务清理责任](#remote-handoff-implementation)。独立片段动作仍可交付本地文件。裸 EP 和已有原生读动作沿用各自的调用合同。

动作检查实际交付类型、同一执行快照、非零 Stage 轮次和清单指纹。远程交付按[有效输出顺序](#fragment-split-admission)核对查询、Stage、任务及输出序号，拒绝本地文件和零任务封存标记。Coordinator 从最终选中尝试的结果端口生成清单，QueryService 在接管前核对每个文件和 Worker 身份。Job 无需维护另一份选中记录或负责续租。

#### EXEC-07-37 · 远程消费与失败对照

[服务夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)通过 `SubmitCursorPlan` 请求远程分区，复用[固定读取与延迟转交关闭证明](#fragment-service-read)。动作返回前，按选中任务的持有键下载文件，以实测摘要、Worker 实例和任务身份重建清单。服务此时不能提供游标或本地文件。保留前取消例在选中时暂停，不要求已存在文件租约。

| 场景 | 预期 |
|---|---|
| 正常消费 | 清单发布后取消被拒绝，游标保留 NULL 和重复行，关游标后仍可续租，释放请求后不能续租 |
| 全过滤 | 一个有类型的零行文件，三个 BIGINT 列，游标到达 EOF |
| 选中后取消 | 保留前取消成功，无已发布清单、游标或可续租文件，读取撤销 |
| 首次保留失败 | 移除首次选中的 Worker 文件，原 DAG 使尝试 0 失效，仅第二轮的尝试 1 进入清单与 Job 通知 |
| 真实动作交付后抛错 | 保留 Job 成功记录，服务返回注入错误，客户端释放前旧键已拒绝续租，读取撤销 |

成功场景再用生产编译器读取同一文件，分别按手写行集合和列定义验收。失败场景再次提交片段 Job，要求新执行身份可消费、可释放。第二次请求直接使用夹具固定的输入，不重复申请元数据事务。沿用[固定 Spark 4.0.1 源码依据](#isolated-fragment-job)，本轮核读 `DAGScheduler` 的最终分区通知以及 `DAGSchedulerSuite` 的回调失败和重复完成用例。Worker 文件保留与重试复用 Lemo 的[既有恢复路径](#remote-read-recovery)。未运行上游测试。

这里的远程指进程内服务与 Worker 间的 RPC。下节单独核对启用结果日志后的行为。未改变生产路由或归档策略。

<a id="fragment-archive"></a>
#### EXEC-07-38 · 片段 Job 的归档交接

`848cbe6ee` 为[读取对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)增设 `native_fragment_archive` 入口。用[标准 WebHDFS 夹具](../../scripts/hdfs_fixture.py)启动独立的 GoogleTest 组，避免给普通读取对照增加存储环境。单文件与[多任务对照](#multi-task-archive)均通过隔离服务调用真实的读编译器。没有额外的执行阶段或生产路由。

[测试日志适配器](../../modules/query/integration/tests/fragment_archive_journal.hpp)通过现有 `ResultJournal` 接口将查询清单、Worker 文件记录保存到服务会话之外。真实 [Worker](../../modules/cluster/worker/src/result_store.cpp) 写入意图和上传确认，[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 写入待提交清单，Worker 持久化归档回执，最后服务提交清单。按选中尝试定位 WebHDFS 夹具中的实际文件，重算文件摘要和有序清单指纹，分别核对 Worker 回执、查询记录及 Job 通知。Job 的成功通知不能单独证明客户端结果已提交。

#### EXEC-07-39 · 单文件重启和到期

重建同地址的 Master 和 Worker，沿用稳定 Worker ID，确认新实例已由 Master 标记为可用。恢复期间规划回调不得再次执行。每例独立建表描述、文件、日志和运行目录。

| 场景 | 首次执行预期 | 重启预期 |
|---|---|---|
| 普通 `SubmitPlan` | 日志使普通请求走远程交付。游标验证列定义、NULL 和重复行，释放只分离消费者 | 使用原请求 ID 和新游标从头读取，令牌、摘要及期限不变 |
| 提交写入前抛错 | Worker 已归档，Master 仅持有待提交记录。服务处于发布阶段，返回 `08007`，不能打开游标 | Worker 登记前看到失败记录，登记后按原键撤销文件，先移除文件记录再移除查询记录 |
| 提交已写入但应答丢失 | 客户端同样收到 `08007`，持久记录已提交 | 可读出原结果，不能按待提交记录删除 |
| 启动时已过期 | 成功消费并释放。停机后仅将两份测试记录中的期限改为过去 | Worker 回收对象及文件记录，Master 删除历史，原键不可续租，原请求不再接纳游标 |

后三例请求 `SubmitCursorPlan`。复核 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler 和回调异常测试](#isolated-fragment-job)，沿用结果任务完成与外层动作成败分开的约束。持久化语义以 [Lemo 的结果生命周期](../design/master.md#result-storage-modes)为准。未改调度、恢复算法或公共协议，未运行上游测试。

**证据界限。** 两个角色均在进程内依次销毁和重建。日志故障发生在测试适配器，文件服务模拟 WebHDFS。未覆盖真实 Catalog 的代次竞争与分页、进程崩溃、自然跨过期限的活跃读者、真实 HDFS 或 S3。[生产读路由设计](#fragment-route)另行核对权限、快照与拆分策略。

<a id="fragment-route"></a>
#### EXEC-07-40 · 普通读的选择位置（已接入隔离服务）

**隔离服务在 [ScopedQueryCompiler](../../modules/query/integration/src/query_preparation.cpp) 内完成选择。** 具体位置在 `check_read_request` 和 `bind_metadata_read_jobs` 返回之后，早于 `prepare_standard_read`、复制缓存回退来源、绑定独立分区裁剪、查找 `ReadKey` 配方和调用 `compile_with_recipe`。此时已有请求配置、固定输入和作业适配器，尚未启动准备作业。若等到 [SQLPlanningRDD](../../modules/query/integration/src/native_read_planning.cpp) 才分流，可能已经复用配方或执行了子查询及 Exchange 准备。

| 边界 | 已核对的行为 | 隔离实验约束 |
|---|---|---|
| 请求用途 | [QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)区分写、维护与普通读。[标准 master](../../modules/application/src/cluster.cpp)为普通读注册带作业执行器的规划回调。写准备也使用同一编译器 | 仅从普通读回调允许尝试。不能单凭 `jobs != nullptr` 推断用途。排除写、删除条件、重写、导入、维护、分析、描述与 EXPLAIN |
| 主体与版本 | `FixedQuerySources` 沿用请求主体和 `SourceAccess::Read`。[固定来源解析](../../modules/query/integration/src/read/fixed_sources.cpp)在本次读取作用域内取得托管版本并确定文件范围 | 复用经授权的固定目录与租约。Describe 不能代替 Read。保留 [来源校验](../../modules/query/native_planning/src/fixed_source/fixed_source.cpp)对模式、快照有无、表 ID、目录修订、元数据 URI 和快照 ID 的检查。版本改变不能改读最新值 |
| 请求配置 | 现有编译器收集可用的[行组信息](../../modules/query/table_access/src/scan.cpp)、统计与成本，按条件创建成功观察回调，冻结分区参数并[绑定作业与版本](../../modules/query/integration/src/read/metadata_read_scope.cpp) | 两条路线共用这段准备。资格判断只读借用数据，不移动配置或来源，不重复解析。首批要求分区选择器为空，不需要额外准备动作。带共享规划宿主的请求沿原链，保留其缓存替换与回退 |

按[提交入口](#production-admission)，普通读可共用 `SubmitCursorPlan`，规划回调不能据此区分调用前端或推断最终交付方式。[Master 默认读路径](#exec-11)按请求用途限制准入，并要求 EXPLAIN 使用相同的单表选择条件。

#### EXEC-07-41 · 查询准入与任务展开分开

**初筛只检查计算能力、固定绑定和请求约束。** 单个 SELECT 块中，一个固定来源允许直接列投影与可选的确定性逐行过滤，或[受限的单键分组](#fragment-group-job)。两个不同固定来源允许[受限的等值内连接](#fragment-join-job)和[连接后单键分组](#fragment-join-group)。另支持[显式物化 CTE 上的同键自连接或两个独立分组再 UNION ALL](#fragment-shared-job)。合法的无快照读取、排序、LIMIT、其他聚合、窗口、其他子查询或普通自连接仍沿原链。输入文件数、文件大小、行组和任务数均不参与路由决定。初筛后按 DuckDB 优化的实际结果决定是否展开分片，详见[空结果处理](#optimized-empty-read)。

[任务展开](#fragment-split-admission)调用既有分片策略，按已校验的分区与切片生成读取任务。损坏的来源、行组或分片覆盖必须保留原错误。禁止通过更改分片策略迁就结果动作。

#### EXEC-07-42 · 只对合法但不适用的请求沿用原链

| 决定 | 后续行为 |
|---|---|
| 合法但不适用 | 继续执行原有裁剪、配方查找与编译。保留原链的缓存失效处理。不能先试编译片段再捕获 `invalid_argument`，来源错误也可能属于该异常类型 |
| 符合资格 | 只编译一次片段 Job。核对一个结果 Stage、完整分区覆盖、任务的来源或交换端口、允许的交换形态，以及快照、输入、输出列顺序、类型、可空性和指标约定。产物不符合约定即失败 |
| 授权、绑定或快照校验失败，取消，选定后编译或动作失败 | 保留原错误和现有清理责任。允许既有 DAG 内的恢复，禁止改走另一条编译链重跑 |

**两条路径必须汇合到同一处读生命周期交接。** 保留 `bind_final_read`、`compiled.read_published` 和缺省作用域绑定。编译异常仍由现有保护调用 `scope->finish(false)`。服务接管后按原顺序确认结果交接、结束读取、归档和通知成功。读取结束早于归档，归档失败不能反向改写已结束的读取。不要在片段分支提前返回裸 Job。

**验证范围。** [统一验证](#execution-acceptance)覆盖隔离编译与取消、部分优化规则关闭和归档恢复。现行默认入口和类型转换反例见 [EXEC-11](#exec-11)。更广的方言、指标开关、DuckDB 调用中的中断时机和真实租约行为仍需分别核对。

#### EXEC-07-43 · 分阶段验收

[隔离资格判断与分片展开](#fragment-split-admission)和[真实读编译回调](#scoped-fragment-read)已编码。[归档恢复对照](#multi-task-archive)已接入相同的隔离入口。

| 阶段 | 验证入口 | 必须能区分的行为 |
|---|---|---|
| 资格判断 | `native_read_comparison`、`native_read_planning` | 对照上表的切分、打包、重复出现与空来源。合法排序或 LIMIT 能继续原链。过期快照和损坏行组保留具体错误。判断前后固定输入不变 |
| 隔离接入真实编译回调 | `native_read_execution_comparison`、`metadata_read_scope` | 一次授权与版本固定，拒绝访问不发任务，版本变化不换读，取消不重跑，成功通知与失败释放各按所属阶段发生 |
| 决定是否启用前 | [远程交接](#remote-handoff-implementation)与 `native_fragment_archive` | 用同一选择入口对照全过滤、发布失败、归档恢复与释放。关闭选择后新请求沿原链，在途 DAG 不变 |

**上游依据。** 核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [QueryExecution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L180-L253)、[计划隔离](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/QueryExecutionSuite.scala#L169-L212)与[分析失败用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/QueryExecutionSuite.scala#L388-L399)，沿用分析检查先于缓存替换和执行、失败保留在原阶段的约束。[文件扫描](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala#L715-L753)、[FilePartition](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala#L52-L88)与[分区数上限用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala#L554-L571)说明要在切分和分组后判断分区。Lemo 继续按固定 Parquet 行组和本地任务预算处理，保留自身的读取作用域与归档合同。未运行上游用例，未证明两侧分区数或恢复行为相同。

<a id="fragment-split-admission"></a>
#### EXEC-07-44 · 固定投影的隔离准入

[is_fragment_candidate 与片段 Job](../../modules/query/integration/src/fragment_job.cpp)共用[固定来源与形态检查](#job-admission)。待裁剪、共享规划宿主、强制单分区的写入用途以及关闭过滤下推或列裁剪等情形不进入试点。授权、读取作用域与请求用途由外层保证。候选筛选不求分片、不持有文件和任务信息，不创建规划堆或提交作业。

#### EXEC-07-45 · Split 到 Task、DAG 和 Job

`35a5792fc` 取消了 `47c56c30d` 的单文件、单切片和单任务准入条件。确定性过滤与直接列投影的结果 Stage 无父依赖和 Exchange。分组复用相同切分规则，见[分组 Job](#fragment-group-job)。

1. **复用拆分。** [读应用](../../modules/query/integration/src/native_read_planning.cpp)向片段编译器提供同步回调，复用 [NativeFixedBatch](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp) 所用的 `read_split_policy` 和 `split_read_source`。行组拆分、小文件合并、打开成本、并行度与预算均沿用[现行规则](../reference/scan-planning.md)。没有改动分片算法。独立裸 EP 对照入口仍默认按整文件出现次数分区。
2. **展开一次。** [source_tasks](../../modules/query/native_planning/src/query/fragment_read.cpp) 对每个来源调用一次提供者，校验范围覆盖，再按返回顺序与 ID 建 Task。[append_fixed_source_inputs](../../modules/query/plan/src/source_inputs.cpp) 保留同一读口的多个文件、重复引用、半开行区间及带类型空输入。每个任务复用同一个 DuckDB 模板。行组损坏或分片缺失在建图时抛错。
3. **按图执行。** [片段绑定](../../modules/query/api/execution/include/lemo/query/native_job.hpp)只保存校验证明和结果来源。[Stage](../../modules/query/scheduler/src/stage.cpp) 的任务域保持完整，轮次记录本轮缺失数。[NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp) 仍按计划顺序映射输出位置，并复用已有指标提交与补算机制。
4. **核对交付。** [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 对本地结果按任务顺序拼接。远程交付省略零行输出，全部为空时保留第一个带模式文件。结果动作按结果 Stage 的任务顺序核对清单，服务交接核对最终尝试与文件身份。Job 回执覆盖所有结果任务，不由远程文件数推算。

依据见[固定版本的扫描分片](#fragment-route)和[结果完成与指标去重](#isolated-fragment-job)。另核读 Spark 4.0.1 的 [DAGScheduler.submitMissingTasks](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1581-L1634)，沿用完整结果域与本轮待算分区分开的约束。Lemo 从现有输出跟踪器取得有效尝试，远程文件保留和丢失补算继续遵循本仓库合同。未运行上游用例。

#### EXEC-07-46 · 多任务对照

| 入口 | 核对的行为 |
|---|---|
| [stage_core](../../modules/query/rdd/tests/stage_core_test.cpp) | 以任务 19、7 建立完整域。拒绝首轮残缺的结果域。第二轮只计算一个分区，保留原域并使用新指标 |
| [native_read_comparison](../../modules/query/integration/tests/native_read_comparison_test.cpp) | 原链与片段对照行组边界和不同并行度下的小文件分配。检查提供者只调用一次、非连续任务编号、切片顺序、重复 URI、带类型空输入及缺失覆盖 |
| 同一夹具的 `native_read_execution_comparison` | 新增六例。真实 Parquet 行组、合并重复文件、本地丢失一个输出后的计数去重、远程第二个输出丢失、部分和全部过滤。对照结果行袋、最终回执与文件释放 |

<a id="scoped-fragment-read"></a>
#### EXEC-07-47 · 通过读编译器选择片段 Job

`e9cd245d9` 在 [ScopedQueryCompiler](../../modules/query/integration/src/query_preparation.cpp) 增加显式入口 `compile_isolated_read`，仅由隔离服务的普通读 Job 回调调用。当时标准 Master、写入与 EXPLAIN 沿用原入口。现行标准 Master 的普通读与解释见 [EXEC-11](#exec-11)。隔离读与常规读共用主体授权、固定快照、行组信息、请求配置和成功通知。传入作业执行器本身不会开启片段路径。

1. [读应用](../../modules/query/integration/src/native_read_planning.cpp)在[请求准备完成后](#fragment-route)检查资格。仅在合法但不适用时返回空值，后续裁剪和配方编译使用同一份固定输入。选定后的错误沿原请求返回。没有第二轮授权、切分或跨编译链重试。
2. [片段 Job](../../modules/query/integration/src/fragment_job.cpp)与常规读共用 [bind_final_read](../../modules/query/integration/src/read/metadata_read_scope.cpp) 和成功通知交接。编译失败由编译器撤销读取。服务接管后沿用原有发布和 Worker 排空逻辑，Job 无须保存租约副本。
3. 片段规划连接和可选的指标绑定连接复用 [NativePlanningCancellation](../../modules/engine/duckdb/src/planning_connection.cpp)。订阅先于连接析构。切分后、优化后和签发校验证明前检查请求。遇到 DuckDB 中断时由原请求判断是否取消。分片算法和 Task 输入不变。

**依据。** 路由顺序沿用[上文核对的 Spark 4.0.1 约束](#fragment-route)。核读 DuckDB 2.0.0 的 [Connection::Interrupt](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/connection.cpp)、[ClientContext::Interrupt 和 InterruptCheck](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/client_context.cpp)及[中断用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/api/test_api.cpp)。复用连接级中断信号，Lemo 的请求令牌仍负责识别取消和隔离后续请求。连接在 DuckDB 检查点响应，不能据此保证任意调用立即停止。未运行上游测试。

#### EXEC-07-48 · 隔离服务与编译取消对照

[对照用例](../../modules/query/integration/tests/native_read_comparison_test.cpp)沿用[现有注册](../../modules/query/tests/registration/main.cmake)。以下是验收条件。

| 入口 | 观察点 |
|---|---|
| `native_read_comparison` | 在分片回调内触发取消，提供者只调用一次，不产生校验证明，下一次独立编译能生成有效证明 |
| `native_read_execution_comparison` | 拒绝授权返回 `42501`，不申请读取。过期快照和派发前取消不启动任务。关闭列裁剪时走常规 Job，仍只授权和固定一次 |
| 同一执行夹具 | [本地](#fragment-service-read)和[远程](#fragment-remote-delivery)交接从真实编译回调进入。两文件场景也由元数据对端返回清单，核对全过滤、部分过滤和单个输出丢失。成功通知来自编译器，释放结果后仍须等待 Worker 关闭确认再结束读取 |

主体授权由测试回调控制，元数据使用进程内 gRPC 对端。保留裸 EP 和后续独立请求作对照。未覆盖完整生产权限、真实跨机存储或服务进程崩溃。

<a id="optimized-empty-read"></a>
#### EXEC-07-49 · 在任务展开前识别被消除的扫描

独立审查发现，合法的 `WHERE 1=0` 可通过形状初筛，DuckDB 优化却可能移除整个扫描。此时沿用原表端口会违反[片段输入校验](../../modules/query/native_fragment/src/fragment_restore.cpp)要求的实际来源与声明端口一致性。

识别与交付边界现由 [EXEC-13](#empty-projection) 维护。保留扫描的空输入和运行时全部过滤继续按原有分片与交付规则处理。

<a id="multi-task-archive"></a>
#### EXEC-07-50 · 从读编译器到多任务结果归档

`18c504ab8` 将[归档夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)接入[隔离读编译器](#scoped-fragment-read)。[四例单文件对照](#fragment-archive)和下列四例多任务对照沿用同一个 [GoogleTest 入口](../../modules/query/tests/registration/main.cmake)及 WebHDFS 夹具。文件列表来自测试元数据服务，分片仍由现有扫描策略产生。

- **输入读取。** 核对只授权、固定、规划和完成结果 Stage 各一次。夹具延迟转交真实 Worker 关闭确认，确认前应保留输入租约。即使随后归档提交报错，成功交付给服务的读取也应按原决定提交。客户端成功通知只在服务发布成功后出现。
- **输出清单。** [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)可并发保留文件。[测试日志](../../modules/query/integration/tests/fragment_archive_journal.hpp)按文件键核对上传意图和确认，允许不同文件交错。全部确认后才持久化待提交清单，随后按清单次序归档。用原执行身份、端口、实例、文件键和实际文件摘要重构清单指纹。Job 回执核对所有选中任务，清单只核对发布的文件。
- **重新打开。** 两个服务停止后，移除夹具创建的输入文件。重启使用原公布地址、同一 Worker ID 和新实例。恢复的查询不应出现新的执行计划或启动时间，规划回调再次调用即失败。按首次停机时的日志长度定位新增记录，允许写入消费事件，拒绝新增 Job、Stage 或任务尝试记录。该检查覆盖 Master 执行历史，未逐条统计 Worker RPC。成功结果核对原令牌、列定义、指纹和实际行顺序，释放消费句柄后核对持久记录与文件仍在。这里的顺序只约束按已发布清单消费，不承诺无 `ORDER BY` 的 SQL 全局顺序。

#### EXEC-07-51 · 四个多任务恢复场景

| 场景 | 判据 |
|---|---|
| 三任务中间一个全过滤 | 结果任务 0、1、2 都有 Job 回执。清单和游标按 0、2 的顺序消费两个文件。任务 1 没有归档对象或可续租的键 |
| 待提交清单只完成第一个归档 | 停机后将第二份文件记录换回这一执行实际写过的上传确认。重启不接纳游标。第一份按原键撤销，第二份允许 Worker 自行回收。两份对象和回执都清除后才能删除查询历史 |
| 两份文件均归档，提交应答丢失 | 首次请求报告 `08007`，持久记录已提交。重启后按原清单取得 NULL 和重复行，释放后保留两份文件及原期限 |
| 两份文件均到期 | 停机后将查询和两份回执置为相同的过去期限。重启清理全部文件及记录，不按未提交状态撤销。两个键都不能续租 |

**依据与限制。** 复核 Spark 4.0.1 固定提交的 [结果位置和通知顺序](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1962-L2004)及[回调失败用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2354-L2377)。沿用任务完成与外层结果处理分开的约束。持久化与恢复遵循 [Lemo 结果合同](../design/master.md#result-storage-modes)。部分归档通过停机后还原日志状态构造，未注入真实进程崩溃。仍为单 Worker、模拟 WebHDFS 和测试日志，未验证多 Worker、真实 Catalog 或对象存储。未运行上游测试。

<a id="fragment-group-job"></a>
#### EXEC-07-52 · 零次或一次 Hash Exchange 的分组 Job

**一个 Result Job 请求最终端口，沿同一份受检 EP 执行零次或一次交换。** [裸 EP 实验](#exec-03)已有两种形态。[片段 Job](#fragment-job-interfaces)直接绑定同一张 DAG。保留 DuckDB LP、扫描分片、Shuffle 传输、输出选择和恢复各自的现有职责。

首批从单个已授权且固定快照的表读取。沿用[分组夹具](../../modules/query/runtime/master/tests/fragment_read_test.cpp)的能力边界，按一个可空的 BIGINT 来源列分组，支持 `COUNT(*)` 和对可空 BIGINT 来源列求 `SUM`。分组键和求和参数直接引用来源列。夹具中计数列为非空 BIGINT，求和列为可空 DECIMAL(38,0)。按绑定后的列与函数签名判断，允许列别名和投影重排。先走[完整聚合](../design/planning/operators.md)，不交换聚合状态。无分组总计、分组集、DISTINCT、聚合内排序或过滤、HAVING、Join、缓存替换和 AQE 图替换保留原路径。分组暂不合并 WHERE 过滤或输出行数标记。直接编译和[隔离读](#scoped-fragment-read)共用准入条件，生产读入口及写入保持原样。

**如何形成图。** [片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)已有 `writer`、`hash_output`、`read_bucket` 和 `finish_plan`。复用[既有分片策略](#fragment-split-admission)，每个来源只调用一次提供者。由返回的完整任务域决定图形，Job 不参与切分。

| 输入与证明 | 展开后的 EP | Job 看到的目标 |
|---|---|---|
| 一个 Task 覆盖全部输入，含多文件合并或带类型的空输入 | 在同一个 Task 内由 DuckDB 执行完整分组 | 一个无父依赖的 ResultStage，无 Shuffle ID |
| M 个扫描任务，M 大于 1，单键 `HashAggregate` 合同成立 | M 个 Map Task 写 B 个桶，B 个 Result Task 各读一个完整桶并执行完整聚合 | 一个 ShuffleMapStage 和一个以它为父的 ResultStage。Job 只请求后者的结果端口 |

`B` 取本次规划确定的正桶数。表中列出初始任务布局，[在线合并](#fragment-adaptive-group)可以减少最终读取任务数，保留原桶数。即使只有一个桶，分散在多个扫描任务上的组仍要汇合。只有[优化明确消除扫描](#optimized-empty-read)等合法不适用情形才能在分片前结束候选选择。分片损坏、来源错配、选定后合同不成立或执行失败直接报错，不跨链重算。

```text
                         同一个 Result Job 的执行 DAG
Source splits ──→ M 个扫描 Task ── Hash(k) ──→ B 个完整分组 Task ──→ Result 端口
                   DuckDB 读取      Shuffle        DuckDB 聚合
```

分区键从[优化后的分组列到来源字段的映射](../../modules/query/native_fragment/src/fragment_partition.cpp)取得，按[现有计划校验](../../modules/query/plan/src/typed_execution.cpp)证明路由键、端口、类型和整组覆盖。夹具中的字段 ID 17 与投影位置、桶号无关。

**必须分别处理计划顺序和 Shuffle 读取顺序。** 以 M=2、B=4、提供者按 `[19, 7]` 返回扫描任务为例。

| 使用位置 | 顺序及含义 |
|---|---|
| EP 与 [Master 的 Domain 和 Availability](../../modules/query/runtime/master/src/query/native_job.cpp) | 保留 `[19, 7]` 及每个 Task 的实际切片。若任务 7 的输出丢失，`Availability` 返回缺失位置 1，DAG 补算的任务 ID 为 7 |
| [PlanShuffleDomains](../../modules/query/plan/include/lemo/plan/shared_shuffle.hpp) | 以升序 `[7, 19]` 建立稳定 map 域。桶 2 的读口覆盖 map 位置 `[0,2)` 和桶区间 `[2,3)`，起点任务 ID 为 7，两个生产者的空块也在覆盖范围内 |
| Result 回执 | 按结果 Stage 的计划位置通知。Map 位置、结果位置和 Task ID 不互换 |

**全域读取起点已修正。** 原 [read_bucket](../../modules/query/native_planning/src/query/fragment_read.cpp) 取首个扫描任务 19，与 `PlanShuffleDomains::check` 要求的 7 冲突。`f4f46851c` 在生产端任务集合固定后，以 `first_map_id` 一次求出全域最小 ID，供各桶复用。分组、Join 与 Broadcast 共用此规则。保留原有分片提供者和任务顺序，不逐桶排序。局部区间的起点仍按实际 `map_begin` 定位。

#### EXEC-07-53 · 把受检 DAG 绑定到一个结果动作

保留现有 [NativeCompiledStage 和 FragmentJobBinding](../../modules/query/api/execution/include/lemo/query/native_job.hpp)。直接从 `result_stage` 和 `result_port` 定位终点，沿任务输入的 `producer`、读口的 Exchange ID 及生产输出端口找唯一父边。多个桶引用同一父 Stage，在 `parents` 中只记一次，各自的读取范围留在 EP。`NativeJobCompilation::result_stage` 指向 Job 内的来源 ID，`NativeCompiledStage::execution_stage` 指向 EP 的 Stage ID，最终应命中 `ExecutionPlan::result_stage`。两者分别解析，不能靠数值相等、容器首项或文件数量判断角色。

| 位置 | 校验对象 | 实现边界 |
|---|---|---|
| [读应用](../../modules/query/integration/src/fragment_job.cpp) | `ReadContract::compile_stages` 与远程结果清单 | 分开校验扫描端、交换边与结果端。扫描端核对固定来源和实际切片，结果端核对公开 Schema 和输出位置。远程清单只遍历实际结果 Stage 的任务 |
| [来源捕获](../../modules/query/integration/src/native_job_compilation.cpp) | `capture_fragment_job_metadata` | 复用真实上下文的调用位置、资源配置和指标工厂。按图签发 Result 来源和可选的 Map 来源。Map 记录生产端口、Exchange ID 和 Shuffle ID。Result 只记录父来源 ID 和目标，不携带写端身份 |
| [scheduler](../../modules/query/scheduler/src/stage.cpp) | 片段 Stage 构造与轮次 | [FragmentOrigin](../../modules/query/scheduler/include/lemo/scheduler/native_stage_input.hpp) 记录可选的写端 Shuffle ID。单表分组使用无父的 Map 和有零到一个片段 Map 父节点的 Result。多来源角色见[Join 绑定](#fragment-join-job)。保留确定性、完整任务域、轮次和新指标检查。现有 RDD 来源规则不变 |
| [Master](../../modules/query/runtime/master/src/query/native_job.cpp) | `validate_fragment_job` 与已有的 `StageIndex`、`ensure_stage` | 绑定中保留原校验证明、原 Result 来源对象和可选的原 Map 来源对象。先按 EP 精确核对来源集合、对象和共享所有权、两端坐标、父关系及写端身份，再注册观察者和指标。拒绝孤立、额外、重复、混用 RDD 或跨编译替换的来源 |

**Shuffle 身份。** 仅在确有交换时，通过[读应用上下文](../../modules/query/integration/src/native_read_application.cpp)调用一次 [new_shuffle_id](../../modules/query/rdd/src/native_spark_context.cpp)，在同一 Job 的补算中保持不变。该 ID 供原生 Stage 与诊断关联，实际物化继续按本次查询的生产 Stage、端口、桶及选中尝试解析。Exchange ID 只标识图上的边。上下文缺少声明能力或返回非法 ID 时不得填常量。现有 `NativeShuffleRegistration` 要求真实的 RDD 依赖，片段不构造虚拟 RDD、Dependency 或 Handle。这个选择限定在原生读应用的无外部驱动配置，不能据此承诺支持外部 Shuffle 注册。

**取舍。** 为 Map 单独提交准备 Job 会多出独立终态和物化交接，本例的父依赖已经足够。保留一个 Result Job 只需扩展进程内来源与准入检查，DAG 继续拥有调度顺序，Worker 协议、分片策略及 Shuffle 数据路径均无需变化。

#### EXEC-07-54 · 调度、失败和结果交接（设计约束）

1. **正常执行。** [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)从受检输入提取父依赖。沿用 `NativeJobExecution::before_begin`，首次启动 Map 时建原生 ShuffleMapStage，消费端必须等待父输出完整就绪。首次启动 Result 时复用该父对象，登记一次 ActiveJob。编译时目标已确定，运行中无需提前登记一份 Map Job。
2. **Map 提前失败或取消。** 若 Result 尚未启动，允许没有 ActiveJob。沿原关闭流程撤销读取、排空 Worker、结束结果动作观察，不能发出成功回执或虚构 Result 监听器事件。服务接管前后的清理分界沿用[读取交接](#scoped-fragment-read)。
3. **拉取失败。** [StageOutputTracker](../../modules/query/runtime/master/src/query/stage_outputs.cpp)拥有选中尝试。[DAG 恢复](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)按实际丢失身份失效，按既有规则决定缺失任务和轮次。旧尝试的迟到失败不能撤销新选择。Map 的可用性由 `Availability` 查询，补算不重取分片，也不重建 Job。关闭后保留的来源可读，动态可用性必须失效。
4. **结果和指标。** [指标完成](../../modules/query/integration/src/metrics_completion.cpp)沿用 Map 与 Result 的实际角色，结果位置去重只适用于 Result。第一批保留每轮 TaskMetrics 和现有指标工厂，不新增聚合状态或行数标记。结果 Task 的输出位置来自计划顺序。空桶参与完成，远程文件沿用全空与部分空规则。发布后只对结果位置通知，归档与消费沿用[既有合同](#multi-task-archive)。

**上游依据。** 核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [createResultStage 与父 Stage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L646-L675)、[提交缺失分区](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1547-L1617)、[FetchFailed](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2042-L2106)及[两生产分区丢失其一的恢复用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1000-L1022)。沿用父 Stage 可用性、缺失分区和过期失败隔离原则。Lemo 从 EP 读取依赖，用本地输出跟踪器管理尝试，不照搬 Spark 的 RDD 遍历及按宿主失效策略。

核读 DuckDB 2.0.0 的 [PhysicalPlanGenerator::CreatePlan(LogicalAggregate)](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_aggregate.cpp#L249-L308)、[分组](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/group/test_group_by.test#L48-L71)和[空输入总计](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregates/test_empty_aggregate.test)用例。分布式层保证整组到达同一任务，具体聚合算法由 DuckDB 选择。空分组输入返回零行，无分组总计另有语义。未运行上游用例。

#### EXEC-07-55 · 两批交付与验证范围

| 批次 | 代码与用例 | 关键断言 |
|---|---|---|
| 1 · 直接编译和执行 | `f4f46851c`、`d603d7a74` 的[编译与执行对照](../../modules/query/integration/tests/native_read_comparison_test.cpp) | 小文件合并后本地聚合，单文件行组拆分后两个 Map 对应一桶或四桶。按 `[19, 7]` 展开，接受起点 7，拒绝 19 和漏读 Map。手写期望结果对照 NULL、重复行、全空与类型 |
| 1 · 来源与反例 | [StageCore](../../modules/query/rdd/tests/stage_core_test.cpp) 与编译夹具中的 `GroupedJobRejectsForeignWriterOrChangedEdgeBeforeObservation` | 写端身份、父依赖、每轮指标、完整任务域。跨编译替换来源和 Shuffle ID、错端口、错误交换边或缺少来源均须在观察者启动前拒绝 |
| 2 · 恢复与服务 | `9b2daf4f1` 的[Master 用例](../../modules/query/runtime/master/tests/native_job_test.cpp)和[分组服务夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp) | Master 以位置 1 补算任务 7，拒绝旧尝试迟到失效。服务夹具在两个 Map 选定后删除一个非空块，检查保留另一 Map、四个结果位置、一次 Job 登记和一次发布。另覆盖本地交付、全空远程桶、Map 完成时取消、交付后失败与排空后释放读取 |

**静态复核修订。** `c8f47fc1c` 按公开输出位置核对表达式类型、可空性和原表分组键。块内列引用使用第一个输入的序号，交换边使用全局来源端口。夹具以端口 9、字段 17 和块内序号 1 对照。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 在准备片段 Stage 时检查取消，默认保留原图。[显式合并最终读取](#fragment-adaptive-group)有独立的准入条件。调度仍可补算缺失任务。参考 Spark 4.0.1 [取消后忽略完成事件](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1909-L1914)与[父级重试期间取消的用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2273-L2312)。本地用例在父级首次完成时取消，要求结果 Job 尚未登记，关闭记录只出现一次。

**证据边界。** 稀疏 ID 分别在编译器和 Master 夹具核对。片段来源的独立用例调换来源顺序并改用 41、72 两个 Job 内编号，检查 Map 补算前后及 Result 的指标角色，重选后再次失效旧尝试须返回失败。该用例观测指标路由，不证明实际 SQL 累计值。服务用例采用真实分片策略，故障注入只改动测试 Worker 的选中输出。交付后失败发生在结果动作完成、服务接收结果之前，检查客户端无游标且读取中止。生产入口沿用原来的编译链。没有新增 Worker 协议、Shuffle 存储或调度阶段。

**分组验证范围。** 本次覆盖 `stage_core`、`native_job`、`native_read_comparison`、`native_read_execution_comparison` 和 `fragment_read`，同时复核投影归档。扩大查询范围和生产切换另行决定。

<a id="fragment-join-job"></a>
#### EXEC-07-56 · 双表等值内连接

**一个最终结果动作可以依赖两个 Hash 写端，也可以依赖一个内部广播收集端。** DuckDB 决定任务内如何连接，分布式规划保证同键记录在同一个任务内相遇，Job 只绑定已选 DAG 的来源与动作。分支保持 [ExecutionPlan 作为执行 DAG](../design/planning/compilation.md#fragment-task-mapping)，不增加 Join 专用的调度算子、通用 RDD 层或 Worker 协议。

在 `35eaca69f` 中，[片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)把请求策略交给原来的 `build_fragment_read`，两种入口共用展开逻辑。[读应用](../../modules/query/integration/src/fragment_job.cpp)沿受检结果任务的输入端口解析各直接写端，将编译身份绑定到原 EP。仅用于[隔离普通读](#scoped-fragment-read)与直接编译，保留生产、写入、EXPLAIN 和缓存路径。

**首批查询边界。** 以[双表夹具](../../tests/native_query_fixture.hpp)的绑定结构为准。一个 SELECT，两个不同的固定表引用，各有已授权的快照。根为普通内连接，条件为两侧各一个直接 BIGINT 列的 `=`，输出为两侧直接列，可重排、重命名和重复。按块内输入序号找到来源端口，再按字段 ID 核对名称、类型与可空性。条件两端可以交换书写。NULL 键不匹配，重复键保留全部配对。第三批增加[单键分组](#fragment-join-group)。排除自连接、共享 CTE、复合键、空值安全等号、额外谓词、其他聚合、排序、窗口和切片。原决策点继续处理合法的不适用请求。

1. [读应用](../../modules/query/integration/src/native_read_planning.cpp)保留现有请求限制。分别用 `require_fixed_native_source` 核对固定表描述与版本。快照按来源核对，不能仅凭 `snapshots.size() == 2` 判断两端正确。两端都合法但有来源未固定快照时不选片段。已绑定版本或字段签名错配沿原错误返回。保留原先的单表投影与分组范围。
2. 两个片段入口都把请求的 `join_strategy` 传给 `build_fragment_read`，单表继续沿用原策略。Join 接受 `Auto`、`Shuffle` 和 `BroadcastRight`。暂不引入自动广播、运行时裁剪或 AQE 改图。存在分区选择器、共享宿主或无法遵守的优化开关时，在切分前保留原链。当前 `optimize` 直接调用 DuckDB 优化器，关闭 Join 重排时不选双表片段。关闭可选广播仍能选合法 Hash 方案。
3. 复用一次授权读取作用域，两个来源均由原解析流程固定。若优化明确产生无来源空结果，在任何切分前退出候选。其余情况由[原分片策略](#fragment-split-admission)分别展开两个输入，各调用一次提供者。类型化空输入仍是完整输入。分片损坏、选定后分布证明失败、执行错误均不跨链重试。

#### EXEC-07-57 · 从两端输入得到执行图

记左右扫描任务数为 M、N，规划桶数为 B，三者相互独立。单个任务可有多个切片。下表描述直接输出连接结果时 `build_fragment_read` 的展开规则和 Job 角色。[连接后分组](#fragment-join-group)可能增加下游交换。

| 请求与输入 | 阶段及交接 | 最终结果域 |
|---|---|---|
| `Auto` 且 M=N=1 | 一个 Task 通过 `append_complete` 同时持有两侧的完整来源端口，直接执行 Join | 1 个 Result Task，无父依赖，无 Shuffle ID |
| `Auto` 且任一侧有多个任务，或显式 `Shuffle` | 左右各一个独立的 Hash 写端。M 与 N 个 Task 各自路由到相同的 B 个桶。Result 有两个直接 Map 父节点 | B 个 Result Task。每个任务分别读两侧同号完整桶 |
| 显式 `BroadcastRight` | 逻辑右侧 N 个任务写一个单桶 Broadcast，左侧复用 M 个原扫描任务，每个任务读取完整右侧 | M 个 Result Task，只有一个广播构建端父节点 |

显式策略即使两侧都只有一个任务也保留所请求的交换。B=1 时两个 Hash 写端仍然独立。对 `Auto`，一个任务完整覆盖左侧、右侧拆成多个任务时，不能仅按任务位置配对，也不能把左侧默认为广播。

```text
左侧原始切片 → M 个扫描任务 → Hash(左键) ─┐
                                         ├→ B 个 DuckDB Join 任务 → 结果端口
右侧原始切片 → N 个扫描任务 → Hash(右键) ─┘
```

**交接代价。** 双侧 Hash 需要两个写端，广播需要每个 probe 任务都能读取完整右侧。广播缓存可能减少重复传输，实际代价取决于 Worker 分布、驻留和重取。首次实现只比较正确性，不根据文件数、任务数或未实测的速度自动改变策略。

**用不对称输入检查配对。** 左端任务顺序为 `[19,7]`，右端为 `[42,5,11]`，B=4。消费桶 2 需要两个读口。左端起点 7，map 位置 `[0,2)`。右端起点 5，map 位置 `[0,3)`。两侧桶区间均为 `[2,3)`。即使一侧为空也要保留覆盖证明。EP 仅为每侧每桶记录一个区间，避免在 Job 内再次展开 M×B 和 N×B 个块。交换 ID、任务 ID 和两个来源的字段 ID 允许处在不同的编号空间。

由[优化后的分区合同](../../modules/query/native_fragment/src/fragment_partition.cpp)按来源端口取各自的键，复用 [typed_execution](../../modules/query/plan/src/typed_execution.cpp) 的键、桶数和任务所有权检查，以及 [SharedShuffleCoverage](../../modules/query/plan/include/lemo/plan/shared_shuffle.hpp) 的完整性检查。即使两端各自覆盖全部桶，把右端的 2、3 两个桶互换仍应拒绝。右侧 Join 键的字段 ID 也可以与左侧不同。完整本地 Join 以两个完整输入为准，不要求存在交换。

#### EXEC-07-58 · 一份受检 DAG，按直接依赖绑定来源

**只扩展现有来源附件。** 继续使用 [NativeCompiledStage 与 FragmentJobBinding](../../modules/query/api/execution/include/lemo/query/native_job.hpp)。用 `writers` 按 EP 生产 Stage 和输出端口索引原始来源对象，保留原 Result 对象与校验证明。这里只保存编译身份。任务、分片、读区间、计算模板、选中尝试和父边的事实都来自原有对象。为左右两端硬编码两个字段会在下游换键时再改接口，另建一张 Job 图还需要处理两份图的一致性。

| 所有者 | 最小变化与校验 |
|---|---|
| [读应用](../../modules/query/integration/src/fragment_job.cpp) | 从实际结果 Stage 和端口反查，若有换键则沿中间写端追到扫描。逐个输入端口区分 Source、Shuffle 与 Broadcast。完整本地 Join 校验两个来源，Hash 形态校验两侧写端与成对读口，广播形态校验探测侧切片和完整构建域。输出按公开位置校验。远程交接继续只认结果 Stage |
| [来源捕获](../../modules/query/integration/src/native_job_compilation.cpp) | 接收读应用按来源端口解析的写端集合，记录生产 Stage、输出端口、Exchange ID 和种类。多个消费任务共用同一份写端来源。每个 Hash 写端仅从原上下文申请一次独立的 Shuffle ID，补算复用。按拓扑关系填现有 `parents`，不传递祖先列表 |
| [scheduler](../../modules/query/scheduler/src/stage.cpp) | 片段 Result 或连接后的 Hash 写端可接收两个不同的片段 ShuffleMapStage 或一个内部广播收集 ResultStage。结果端也保留零父、单 Map 父形态和完整域检查。拒绝重复、自己作为父节点、RDD 混入及写端身份错配。后续仅按已准入的角色组合扩展，RDD 构造规则不变 |
| [Master](../../modules/query/runtime/master/src/query/native_job.cpp) | 复用 `validate_fragment_job`、`StageIndex` 和 `ensure_stage`。在注册前按 EP 逐一核对原对象及共享所有权、角色、写端坐标、Shuffle ID 和精确直接父集合。拒绝漏边、额外或孤立来源、跨编译替换及同号冒用。Job 内 ID 可重排，EP ID 与容器位置分别解析 |

[DAG](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)继续按任务输入判断就绪。两侧 Hash 可以独立完成，任一侧缺失都不能开始对应消费。首次启动结果阶段登记最终 ActiveJob。若右端任务 5 的选中输出丢失，[输出跟踪器](../../modules/query/runtime/master/src/query/stage_outputs.cpp)按完整身份失效，右端缺失位置为 1。补算任务 5，保留左端和右端其他有效尝试。已重选后的旧尝试迟到失败不能撤销当前选择。不给每个 Hash 父节点另开准备 Job。保持[既有固定图、指标和结果通知规则](#fragment-group-job)。

#### EXEC-07-59 · Broadcast 的内部收集与最终发布

**一次查询只有一个面向调用方的结果动作，广播构建端沿用已有的内部收集 Job。** [原生 Job](../../modules/query/runtime/master/src/query/native_job.cpp)已通过 `broadcast` 标志把构建端识别为 ResultStage。沿用此语义可以复用现有的轮次、选中清单、监听器和关闭流程。把广播写端标成 ShuffleMapStage 会要求不存在的 Shuffle ID，还会改变指标和完成通知的角色。

- **选择来源。** 依据逻辑 Join 右子树的输入序号找到 build 端口，左侧为 probe。复用 [MapPipeline](../../modules/query/native_fragment/src/fragment_partition.cpp) 的 `probe_port` 与 `build_ports`。DuckDB 可内部交换物理左右侧。原始分片归属、广播对象和公开列顺序不随之交换。
- **签发身份。** 构建来源保留执行 Stage、输出端口和 Broadcast Exchange ID，设置 `broadcast=true`，不申请 Shuffle ID。在 [FragmentOrigin](../../modules/query/scheduler/include/lemo/scheduler/native_stage_input.hpp) 区分内部广播收集和最终 Result，Master 核对原对象与真实交换种类。scheduler 只接受已声明为广播收集的 ResultStage 作为此类父节点，不能因为两者都没有 Shuffle ID 而接纳任意 Result 父节点。
- **交接数据。** N 个构建任务的输出完整就绪后，`stage_completed` 按计划位置核对本轮选中尝试，解除收集 Job 关联，发送内部回执。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 对共享区间发送带广播标记的读取描述。[Worker](../../modules/cluster/worker/src/server.cpp) 分页获取有效块、核对空块证明，非空时复用[广播缓存](../design/execution/shuffle.md)。所有 probe 任务都读取同一完整构建域。[最终结果端口](../../modules/query/runtime/master/src/query/task_result_port.hpp)只交给真正的结果 Stage。验证远程清单时检查 Stage 身份，即使两端 Task ID 相同也不能混入构建输出。
- **恢复与关闭。** 丢块按实际生产尝试失效，补算只提交缺失的构建任务。既有收集 Job 已完成时，新一轮可重新登记内部收集 Job，完成时须验证新的完整物化版本。旧版本不得冒充当前版本，最终结果只发布一次。取消或失败时，未完成的收集 Job 由原关闭流程处理。若最终 Job 尚未登记，禁止虚构其监听器事件。成功通知和两个固定来源的释放仍走[读作用域交接](#scoped-fragment-read)。

<a id="fragment-join-group"></a>
#### EXEC-07-60 · Join 后分组与分批验收

**按优化后的分布证明决定是否交换。** `e2f975fc0` 将原[单层换键实验](#optimized-group)接入隔离 Job。[准入与切分](../../modules/query/native_planning/src/query/fragment_read.cpp)复用 `fixed_group`、`group_boundary` 和 `grouped_reader`。同一个 SELECT 中按一侧直接 BIGINT 列分组，支持 `COUNT(*)`、`SUM(BIGINT)` 及其组合，求和输出可空 DECIMAL(38,0)。引用分组列同时比对块内输入序号和字段 ID。两端同号字段不互换。无键总计、聚合过滤、DISTINCT、HAVING、分组集和分层子查询保留原准入边界。

| 输入与证明 | 执行图 | 最终结果的直接父节点 |
|---|---|---|
| 默认策略且两端各一个完整扫描任务 | 1 个 Stage，DuckDB 在同一任务完成连接和分组 | 无 |
| 双侧 Hash，优化后证明分组键共置且允许复用 | 3 个 Stage，两个扫描写端供 B 个 `HashJoinAggregate` 任务读取 | 两个扫描写端 |
| 双侧 Hash，需要换键或关闭多桶复用 | 4 个 Stage，两个扫描写端供 B 个 Join 任务读取，再按分组键写给 B 个分组任务 | 一个 Join 写端，直接依赖两个扫描写端 |
| 显式右侧广播，按客户或地区分组 | 3 个 Stage，右侧收集，左侧 M 个探测任务按分组键写给 B 个分组任务 | 一个 Join 写端，直接依赖右侧收集端 |

[读应用](../../modules/query/integration/src/fragment_job.cpp)逐任务核对端口、键和全域读取。末段读取中间数据时按写端输出 Schema 校验，原表签名和版本在真实来源处核对。[来源捕获](../../modules/query/integration/src/native_job_compilation.cpp)按生产端优先顺序分配身份。每个 Stage 只记录其直接生产者。[Master](../../modules/query/runtime/master/src/query/native_job.cpp)在观察者注册前核对来源与 EP 的一一映射，以及每层的父集合。编译身份不能代替已选物化，重试仍由原 DAG 和输出跟踪器决定。

**分区复用开关。** `a79db6337` 对齐[已有配置语义](../reference/catalyst-physical-properties.md)。关闭 `reuse_hash_partitioning` 后，多桶同键 Join 也走一次下游 Hash。单桶仍可使用已有分布证明。完整本地输入、已经需要换键或广播后分组的图不额外增加交换。编译用例核对三种策略，执行用例对照复用开关两侧的客户汇总。

**第三批用例。** [StageCore](../../modules/query/rdd/tests/stage_core_test.cpp)新增一例写端父依赖检查。[读对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)新增三例编译和八例执行。客户 2 同时属于两个地区，用手写结果检查重复贡献，另覆盖空分组键、全空求和、列重排和父边篡改。`f1d21cb80` 的服务用例调换来源登记顺序，对两种换键图分别删除一个非空中间块，要求保留上游选择、补算一个中间任务、只发布一次，广播收集只完成一轮。另检查中间写端完成时取消和交付失败后的两笔读取释放。`7b5ff5beb` 在两种图上重送中间写端的旧轮次完成与旧尝试失效，要求重选输出、上游物化与最终 Job 身份保持有效。尚未在该多层图中注入连续多级丢失。

**源码依据。** 除下文的分布要求与失败用例，还核读 Spark 4.0.1 [createShuffleMapStage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L516-L545) 及 [createResultStage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L646-L675)。两种 Stage 各自解析直接父依赖，Lemo 从已有 EP 输入端口获取这份关系。核读 DuckDB 2.0.0 [plan_aggregate.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_aggregate.cpp) 与 [test_sum.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregates/test_sum.test)。沿用本地分组算法选择，在交换边传递连接结果，聚合状态留在 DuckDB 内。

| 批次 | 最小独立交付 | 可判定的验收条件 |
|---|---|---|
| 1 · 完整输入与双侧 Hash | 贯通直接编译和隔离读、策略传递、两个固定来源、两份 Map 身份和一个结果动作 | [编译与执行对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)核对 `1×1`、`1×N`、`M×N`、B=1 和 B=4，含文件合并、行组拆分和非单调 ID。按[五行手写结果](#fixed-read-execution)双向比较重复次数，任一空侧返回有类型的零行。错字段、错桶、漏 Map、跨编译换号和缺父边均须在派发前拒绝。分别丢失左右一个选中输出，核对另一侧选择、唯一发布及取消排空 |
| 2 · 显式右侧广播 | 接入完整构建域、内部收集和本地与远程交付 | 对照同一行袋，交换来源登记顺序，保持逻辑右端角色。核对全空构建、空 probe、构建域漏块、旧轮次完成、物化后丢块与取消。参考[原收集生命周期夹具](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)区分内部与最终事件，远程清单只含最终胜出尝试 |
| 3 · Join 后分组 | 放行已证明的同键融合和换键交换，支持有父写端 | 复用[分组行袋](#fixed-read-execution)。双侧 Hash 的客户分组为三个 Stage，地区分组为四个 Stage。广播后分组为三个 Stage。核对直接父集合、旧尝试迟到失效、中间输出补算和唯一最终发布 |

**前两批用例。** `35eaca69f`、`cdb6468f4` 和 `93b004d7a` 在[读对照夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)新增三例编译、十二例执行，在 [StageCore](../../modules/query/rdd/tests/stage_core_test.cpp) 新增一例父节点组合检查。用例覆盖以下边界。

- 编译对照让同一个 Join 的左侧按行组拆分、右侧合并小文件。独立的非单调 ID 用例逐口核对起点和完整区间，并破坏键、桶配对或读取范围。
- 执行对照以手写行袋核对完整输入、单桶与多桶 Hash、显式广播、两端分别为空。用原始 Job 来源创建执行对象，检查父边缺失、重复或替换，广播补算时拒绝旧轮次完成，最终 Job 对象保持不变。
- 隔离服务通过测试 Catalog 固定两份快照，读取真实 Parquet。用例检查一次授权，两笔读取各自结束。左右 Hash 写端分别注入文件丢失，保留另一侧选择。广播用例区分每轮收集与最终结果通知。交付检查本地游标、远程清单与全空结果，取消和交付失败时检查两侧读取都随 Worker 排空释放。

保留标准入口、单表投影和单表分组对照。现有 [fragment_read](../../modules/query/runtime/master/tests/fragment_read_test.cpp) 验证目标是裸 EP，既有 RDD 用例使用 RDD 来源，均不能代替新片段 Job 的端到端证据。

**上游依据与差异。** 核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L56-L189)、[广播收集](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/BroadcastExchangeExec.scala#L175-L264)、[直接父依赖用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2884-L2906)和[依赖复用后的拉取失败用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1798-L1822)。沿用分区兼容、只登记直接父依赖、完整收集与[失效隔离](#fragment-group-job)。Lemo 读取 EP 和选中清单，保留原生块交接与 Worker 缓存，不在 Master 构造 Spark 的哈希关系。未核实广播超时与 Spark 配置逐项等价，未评估自动广播阈值。

核读 DuckDB 2.0.0 的 [PhysicalPlanGenerator::CreatePlan(LogicalComparisonJoin)](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_comparison_join.cpp#L181-L249)、[重复键](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/join/inner/test_join_duplicates.test)与[空输入](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/join/empty_joins.test)用例。任务内算法选择与重复匹配由 DuckDB 负责，分布式 Hash 路由不指定 DuckDB 的本地物理算子。未运行上游用例，暂无性能结论。

统一验证按[现有注册](../../modules/query/tests/registration/main.cmake)选择下文所列目标，并用 `native_broadcast_join_rdd_execution` 对照原有收集生命周期。生产切换单独决定。

<a id="fragment-shared-job"></a>
#### EXEC-07-61 · 共享 CTE 与多消费者

`00ff6d5eb` 将[双读口](#shared-cte)和[两个独立分组](#shared-stages)接入直接编译和隔离服务。仅限一个已固定快照的显式物化定义，两处引用使用同一 BIGINT 路由列。与双表 Join 分开准入。同名扫描、异键、共享广播、自连接后聚合和仅逐行处理的 UNION ALL 暂不接入。多个输入分片仍由原有 getSplit 分配，生产端只展开一次。

| 查询 | 受检执行 DAG | Job 登记 |
|---|---|---|
| 自动策略且一个任务覆盖全部输入 | 一个任务内由 DuckDB 执行定义及两处读取 | 仅 Result |
| 同键等值自连接，多个任务或显式 Shuffle | 一个 Hash 写端。每个连接任务的两个端口分别读取同号完整桶 | 一个 ShuffleMap 和一个 Result，只有一条父依赖 |
| 两个可独立过滤的同键分组再 UNION ALL，多个任务 | 同一写端供两个分组 Stage 读取。汇合任务从各分支读取同号任务的输出 | Result 沿两条窄依赖找到同一个 ShuffleMap。两个分组 Stage 保留在执行 DAG 中 |

[应用](../../modules/query/integration/src/fragment_job.cpp)先核对固定快照、所有任务的读口、路由键、覆盖和分支输出。[Job 编译](../../modules/query/integration/src/native_job_compilation.cpp)只在父集合中合并相同写端。[Master](../../modules/query/runtime/master/src/query/native_job.cpp)独立按执行 Stage 和输出端口核对原绑定、父集合和窄分支覆盖，拒绝漏登记、重复登记及多余 Stage。当前只穿过这一级无 SQL 指标的分组分支，遇到 Exchange 即停止。任务轮次、失效与选中输出由原 DAG 和输出跟踪器管理。

[新增对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)含三例编译与五例执行。编译检查单任务、显式单桶、行组切分、第二处读取漏 map 及准入条件。执行检查本地和分布式结果行袋，含重复配对、NULL 分组和过滤条件交集，另检查父依赖被删或重复。服务用例删除一个已选非空块，要求只补缺失 map、保留健康选择，区分自连接结果重试和汇合前的分支恢复。

`e568b044e` 检查固定列、投影表达式与共享定义输出的可空性。UNION ALL 按位置检查两支，任一分支可能产生 NULL 的列都不能声明为非空。对照 Spark 4.0.1 的 [Union.mergeChildOutputs](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala#L465-L477) 和 [SPARK-10707](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SQLQuerySuite.scala#L2002-L2029)。本项目保留前端声明，冲突时不走隔离路径。用例包括只有右支第二列可空的情形。

`6a5890af1` 按 [DAGScheduler::output_lost](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 的回调顺序区分写端丢块与下游撤销。若有分组任务已选中旧输出，用例要求最终同一任务的 Attempt 编号递增。是否已有旧输出取决于派发时序。取消用例检查无游标和读取释放。

**上游依据与差异。** 核读 Spark 4.0.1 的 [DAGScheduler 直接父依赖](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L715-L737)、[复用依赖的补算用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1798-L1822)和 [Exchange 复用用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ReuseExchangeAndSubquerySuite.scala#L32-L85)，采用沿窄依赖查找首个 Shuffle 并按身份去重的语义。核读 DuckDB 2.0.0 的 [PhysicalCTE::BuildPipelines](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_cte.cpp) 和 [CTE 连接用例](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/cte/materialized/test_cte_hash_join_exchange.test)，保留独立读者。复用依据限于显式定义和受检路由。未实现任意子树复用或通用窄依赖遍历。

<a id="fragment-adaptive-review"></a>
#### EXEC-07-62 · 片段 Job 与在线读取合并（接入前核查）

**结论。** 基线 `35ae8e6a3` 的[裸 EP](#exec-06)已有按物化统计合并读取的路径，当时的片段 Job 固定原图。以下对照记录该基线的限制与接入方案，当前实现见 [EXEC-07-63](#fragment-adaptive-group) 和 [EXEC-07-64 / 65](#fragment-adaptive-join)。

**取舍。** 保持固定计划可保留现有交付保证，但小输入仍须启动原定数量的读取任务。直接放开全部原生 AQE 规则会超出片段 Job 已证明的计算与父依赖范围。建议复用[现有读取组](../design/planning/adaptive.md#单输入-shuffle-coalesce-的物理读取修订)和单次安装流程。代价是检查统计、生成候选快照与逐任务核对 Worker 能力。没有新增数据扫描或 Exchange，耗时与资源收益待测。

**任务怎么变。** 假设 `getSplit` 给出两个扫描任务，各写四桶。原 Result 的四个任务分别读一个桶。若已有规则选出边界 `[0,2,4]`，则保留任务 0 和 2，分别从两个 map 读取 `[0,2)` 和 `[2,4)`。每个桶恰好读一次，空桶也计入覆盖。两个扫描任务、切片、Hash 模数、写端、分组表达式和结果 Schema 全部不变。最终有两个输出位置，编号 0、1，分别对应任务 0、2。[计划头](../../modules/query/plan/include/lemo/plan/comparison.hpp)的 `partition_count` 保持原值 4。派发、结果登记与交付按已安装的 Result 任务列表取数。

| 读者关系 | 可以复用的行为 | 首批决定 |
|---|---|---|
| 单表分组，一个 Hash 写端、一个最终读口 | 完整 map 域上的连续桶可以归入同一个任务 | 首批候选。完整单任务本地计划、单桶或无缩减收益时保留原布局 |
| 同键自连接，同一写端的两个读口 | [分组计量](../../modules/query/runtime/master/src/query/coalesce_groups.hpp)按生产 Stage 和输出端口收集一次物化。[合并规则](../../modules/query/adaptive/native/src/shuffle_reads.cpp)按两个输入口分别计算读取量、应用同一组边界并保留各自的读口 | [已编码](#fragment-adaptive-join)。只登记一个父依赖，保留两次逻辑读取 |
| 双表 Hash Join | 两个写端都已选定时，同组两侧必须一起合并 | [已编码](#fragment-adaptive-join)。已核对双来源统计与任一侧补算 |
| 同一写端供两个分组 Stage 读取，再按同号任务做 UNION ALL | 每支都有完整读取，但 `remap_consumer_chain` 要求可证明的单输入逐行窄链。现有双输入汇合会返回 `unproved-narrow-consumer-domain` | 两支及汇合保持原布局。若将来允许单边缩减，必须先解决另一支和汇合任务的配对 |
| 广播、换键产生的中间写端、图替换 | 可能改变收集角色、map 域或向下游传播多个 Stage 的修订 | 保留原图。首批也不调整 Join 策略、热点拆分或指标归属 |

**接入前的调用链与最小改动。**

1. **授权与候选。** [FragmentJobBinding](../../modules/query/api/execution/include/lemo/query/native_job.hpp)由读应用在初始校验后签发。建议只在该进程内绑定上记录允许合并的最终 Stage，默认空。初始图仍完整校验单桶覆盖，保留原验证对象和每个写端的来源。隔离请求明确选择，读侧允许合并且运行时 AQE 与 coalesce 都开启才尝试。仅打开 Coordinator 的默认 AQE 不改变既有 Job。禁止从裸 EP、观察器或查询 ID 推导授权。
2. **选择与统计。** [Coordinator 的 prepare 回调](../../modules/query/runtime/master/src/query/coordinator.cpp)当前遇到片段 Job 检查取消后直接返回。建议保留取消检查，只对已获准且从未尝试的 Result 进入原生 `coalesce_group_bytes → prepare_revision`。排除来源重规划、缓存填充和其他物理规则。现有观察器路径要求单来源且 `shuffle_statistics` 有值，[服务夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)的 `ExchangeObserver` 只观察物化并返回空。片段路径继续通知完成和失效，统计取当前选中物化，不能让观察器接管决策。生产来源控制器保留原合同。
3. **证明与安装。** [NativeJobExecution::prepare_plan](../../modules/query/runtime/master/src/query/native_job.cpp)当前拒绝所有片段替换。建议在 Master 内让片段专用准备入口接收同一个 [PreparedRevision](../../modules/query/runtime/master/include/lemo/master/adaptive_plan_state.hpp)，同时读取候选与受检证明。仅有 [ValidatedAdaptivePlan](../../modules/query/adaptive/contracts/include/lemo/adaptive/validated_plan.hpp) 无法从公开字段确认规则和修订集合。要求基准快照就是当前已安装对象，候选与证明指向同一快照，规则为 `Coalesce`，修订集合恰为获准的 Result，无替换编译、退役 Stage 或图变更。由 Coordinator 在原生选择路径递交，来源控制器不能递交同名规则。复用原来源索引、父集合和已创建的写端域，保留现有通用入口对片段的拒绝。
4. **提交与派发。** [AdaptivePlanState](../../modules/query/runtime/master/src/recovery/execution_context.cpp)的原生路径在准入前后比较物化证据。提交时检查选中指针、generation 和 Attempt 的 `source_fences_` 由来源修订路径填充。原生调用当前传空回调。首批应在同一串行控制回合内持有写端物化，提交前核对选中对象、generation 和 Attempt 集合均未改变，沿用现有取消检查、Worker 能力准入和版本校验。[DAG](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)先核对轮次为零、等待中、无 TaskSet 且父集合不变。[安装顺序](../../modules/query/runtime/master/src/query/adaptive_installation.hpp)为输出跟踪器、Job、DAG 任务域、Coordinator 当前快照，回调完成后推进修订状态。第一次 `before_begin` 用生效后的完整任务域登记 Result Job。安装失败沿既有中止和排空逻辑处理，不在部分安装后回退到初始计划。
5. **回执与交付。** [FragmentAction](../../modules/query/integration/src/fragment_job.cpp)目前要求回执指向初始快照，远程清单也按初始列表校验。保留入口和观察器创建时的初始绑定。每次执行的观察器只接收原 Job 发布的回执。由 `prepare_result` 对照已安装快照和当前物化，发布前核实准备结果仍对应已安装对象，再由 `published` 传出该对象。固定模式继续要求初始对象相同。获准合并时以这份受检终态回执中的任务列表核对远程顺序、成员、端口及交付摘要，沿用 QueryService 对获胜 Attempt 与租约的检查。禁止仅凭相同查询名或摘要接受外来计划。

**版本和恢复。** [MaterializationState](../../modules/query/runtime/master/src/query/materialization.cpp) 进行读取修订时替换计划引用，保留查询原始摘要。`ordered_selection` 仍按初始摘要检查物化统计。结果通知的 `definition_sha256` 则来自实际完成的计划。丢块后仅补缺失 map，按新选中 Attempt 重取读取视图，已经尝试的 Result 沿用已安装的区间和任务 ID。回到 Waiting 也不能重新切分。候选过期、错读口和覆盖损坏必须拒绝。无适用候选或 Worker 不支持优化时继续执行合法原布局。发布后观察失败遵守原有交付与清理合同。

**验收范围。** 首批改动须覆盖应用编译与结果动作、Master 准备和安装，以及现有隔离服务的本地与远程交付。实施后的用例范围与证据缺口见下节。

| 验收边界 | 必须能区分的结果 |
|---|---|
| 关闭与准入 | 默认、AQE 关闭、合并关闭、无可缩减区间或能力拒绝，均保持原任务。显式开启并具备统计时四桶合为一个或两个任务。原始 EP 不变 |
| 版本与失败 | 外来基准、旧安装凭据、物化在准入期间失效、改写写端或计算、Result 已尝试都不能安装。安装中异常须停止派发，无结果发布 |
| 结果与恢复 | 以 NULL、重复键、空桶和全空输入核对双向行袋差异。丢最后一桶时只换缺失 map，旧成功和旧失败均不影响新选择。检查一次 Job 登记、按最终位置通知、结果轮次和两个摘要各自的含义 |
| 服务与排空 | 本地文件和远程清单都使用最终选择。远程测试包括稀疏任务 ID、跳空、全空保留一份、错误 Task 及旧 Attempt。取消或交付失败无可见游标并排空读取。原固定图用例继续保留 |

统一验证复用 [dataset](../../modules/query/runtime/master/tests/dataset_test.cpp)、[fragment_read](../../modules/query/runtime/master/tests/fragment_read_test.cpp)、[dag_event_contract](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp)、`dag_recovery_contract`、[native_job](../../modules/query/runtime/master/tests/native_job_test.cpp)、`native_read_comparison`、`native_read_execution_comparison` 和已有模块、文档检查。旧用例可对照选择、拒绝和恢复边界，仍缺片段 Job 成功安装后直至交付的证据。

**上游对照。** 核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [CoalesceShufflePartitions](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala#L63-L171)、[SPARK-34899 与 SPARK-34980](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L1985-L2064)、[FetchFailed 处理](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2042-L2078)与[复用依赖补算用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1798-L1831)。沿用协同读取对齐、无收益保留原计划、旧轮次失败隔离和缺失输出补算。Spark 可以独立合并无需配对的 Union 子计划。本项目的同号窄依赖需要更强的配对证明。未核查任意多分支联合改写或多机时序，未运行上游测试。

<a id="fragment-adaptive-group"></a>
#### EXEC-07-63 · 单表分组最终读取合并

`d12bbe406` 接入[上一节](#fragment-adaptive-review)的单来源方案。沿用其中核读的 Spark 4.0.1 读取分组与失败隔离语义。PG 侧的权限、固定快照与 Portal 消费不变。隔离读直接编译使用 `NativePlanningOptions`，隔离服务使用 `ScopedQueryCompilerOptions`。两者都要显式打开 `coalesce_fragment_result` 并允许 `adaptive_coalesce`。运行时还需开启 AQE 和 coalesce。默认固定布局，未增加 PG 参数、传输字段或执行阶段。

- [读应用](../../modules/query/integration/src/fragment_job.cpp)为一个扫描 Hash 写端、一个读取组、一个读口且有多个结果任务的单表分组签发合并许可。getSplit 结果、输入范围、原计划校验记录、Job 父集合及 DuckDB 计算保持不变。
- [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)在首次派发前取选中的写端物化。观察器继续收取完成与失效通知。片段合并不向观察器索取统计。[AdaptivePlanState](../../modules/query/runtime/master/src/recovery/execution_context.cpp)调用原生选择器和 Worker 准入，把这次物化交给原有提交校验，核对对象、代次及选中 Attempt。无合适候选时继续执行原布局。
- [Job](../../modules/query/runtime/master/src/query/native_job.cpp)只允许专用准备入口接收该候选，通用替换入口保持关闭。按已安装的结果任务顺序登记位置。丢块重试继续用原区间。发布回执携带实际完成的快照，结果动作据此检查远程输出成员和顺序。物化统计继续沿用初始计划摘要。
- [新增用例](../../modules/query/integration/tests/native_read_comparison_test.cpp)沿用 `NativeReadComparison.*` 和 `NativeReadExecutionComparison.*` 注册。一个编译对照检查默认关闭、单桶、本地和不支持图形。一个执行对照用两个 map、每桶各 32 字节、目标 128 字节推导边界 `[0,2,4]`，核对过期物化、重复安装、旧快照和补算。`aadf09b69` 继续用合成清单完成第二轮结果，核对位置 0、1 对应任务 0、2，拒绝按初始快照准备结果。六个服务对照分别覆盖本地合并、远程丢块、全空远程结果、交付失败与两个运行时开关关闭。合并用例独立构造四桶归入任务 0 的预期快照，核对结果历史、行袋和释放。

<a id="fragment-adaptive-join"></a>
#### EXEC-07-64 / 65 · 共享自连接与双表 Hash Join 协同读取

沿用[单表分组](#fragment-adaptive-group)的隔离入口、开关和首次派发前的一次安装。[读应用](../../modules/query/integration/src/fragment_job.cpp)仅对受检的最终 Hash Join 开放双读口合并，要求一个读取组覆盖全部结果任务，初始任务数大于一。广播、融合分组、换键后分组和同号汇合的 UNION ALL 保留原布局。PG 权限、固定快照、Portal、getSplit、写端 Hash 模数与 DuckDB 计算保持不变。

| 形态 | 父依赖与物化 | 两个读口的覆盖 |
|---|---|---|
| EXEC-07-64 · `9e2bf6d24` 共享自连接 | 两个别名共享一个父 Stage、一个 Hash 输出和一份选中证明 | [合并规则](../../modules/query/adaptive/native/src/shuffle_reads.cpp)按逻辑端口分别累加字节。两个口各读一次同一区间的全部 map，保留重复匹配 |
| EXEC-07-65 · `4d2517a38` 双表连接 | 两个独立父 Stage，各自保留已选物化和完整 map 域 | 每桶汇总两侧字节后只选一组连续边界。两侧 map 数量可以不同，任一侧缺失时不能单独修订另一侧 |

[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)按生产 Stage 取得当前物化。[AdaptivePlanState](../../modules/query/runtime/master/src/recovery/execution_context.cpp)复用原生选择器，保留每个写端的对象、generation 和选中 Attempt。[Job](../../modules/query/runtime/master/src/query/native_job.cpp)按初始绑定逐个核对写端和已创建的任务域，提交前再由原修订流程核对所有物化。没有可缩减的候选或 Worker 不接受时沿用原任务。派发后丢块只补缺失 map，两个口沿用已安装区间，从当前选择重新读取。

**上游依据与差异。** 复核[固定 Spark 4.0.1 源码及用例](#fragment-adaptive-review)，包括 [collectCoalesceGroups、collectShuffleStageInfos 和 updateShuffleReads](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala#L146-L210)、SPARK-34899、SPARK-34980、DAGScheduler 的 FetchFailed 和复用依赖丢块补算用例。沿用兼容输入同组合并、无收益时保留布局和旧轮次隔离。这里由既有 EP 读取组描述两个端口，由输出跟踪器确认写端，未引入新的 Stage、传输字段或独立的 Union 改写。

**用例与证据边界。** [新增 2 例编译与 9 例执行对照](../../modules/query/integration/tests/native_read_comparison_test.cpp)，沿用[原有注册](../../modules/query/tests/registration/main.cmake)。合成清单中每个 map 每桶 32 字节。共享自连接的两个 map 被读取两次，每桶 128 字节。双表两侧分别有 2、3 个 map，每桶共 160 字节。目标分别设为 256、320 字节，两者都应得到边界 `[0,2,4]`，回执位置 0、1 对应任务 0、2。另核对缺少一侧、重复来源、逐侧失效、准入拒绝和补算。服务用例覆盖本地别名配对、共享及左右侧分别丢块、空结果、交付失败和关闭合并。

双读口的稀疏回执仍以合成清单对照。下述真实文件用例限单表分组，不能推及 Join 的多机交付。

<a id="fragment-metric-retry"></a>
#### EXEC-07-66 · SQL 计数与重试归属

`32f920dcb` 增加[两例远程投影](../../modules/query/integration/tests/native_read_comparison_test.cpp)。直接编译片段 Job 时显式开启计数，从原累加器上下文取回 SQL 行数指标。两份输入经过滤分别贡献 1、2 行，重复行照计。首次选中后丢失任务 1 的保留文件，重试回执须改为 Attempt 1，观察到的累计值应为 `[3,3]`。另一例选中后取消，预期计数保留 3，成功通知为零且无可见游标。

[MetricsCompletion](../../modules/query/integration/src/metrics_completion.cpp)按尝试核对重放摘要，Result 另按查询、执行 Stage、逻辑任务去重。Shuffle 新尝试按尝试记账。提交发生在选中时，游标发布和取消不重写该账目。[Job](../../modules/query/runtime/master/src/query/native_job.cpp)按实际角色准备指标，每轮 Stage 的 TaskMetrics 独立。作用域入口未开启这项 SQL 计数，不能把直接编译的投影用例推广到 PG 查询、分组或 Join。

**上游依据。** 核读 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1920-L1996) 和 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2457-L2492)。沿用成功 Result 按输出去重、Map 单独处理的语义。Lemo 以选中输出为准，未引入失败或被杀任务的通用累加器策略。

<a id="fragment-install-delivery"></a>
#### EXEC-07-67 · 稀疏远程交付与安装中断

- `6c2e95d72` 在[服务夹具](../../modules/query/integration/tests/native_read_comparison_test.cpp)增加三例。单表四桶在中间两桶各写 16,384 行，成对正负值使各组总和为零。按 8 KiB 目标和最小值核对实际块大小，预期边界 `[0,2,4]`。删除桶 2 对应的非空块，核对补算与任务 2 的新尝试。按输出位置 0、1 下载任务 0、2 的 Parquet，逐文件核对键、计数、总和，再核对回执、游标和释放。另覆盖交付后失败、合并前取消。
- `5ab6ffb86` 增加四例。在输出跟踪器替换未启动任务后、Job 安装新快照后，分别注入取消和普通异常。复用真实 DAG、任务调度器与 Job，写端用合成已选清单。要求保留原异常，停止新派发，未完成修订不进入自适应状态，不发布结果，关闭时只通知一次。已更新对象可以保留新布局，不能继续执行半安装计划。这里验证中断后停止，未模拟进程崩溃或跨机原子回滚。

**上游依据。** 同一提交的 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1798-L1831)覆盖复用输出丢失后只重算缺失分区。另核读取消和回调失败用例、[AdaptiveSparkPlanExec.cleanUpAndThrowException](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L876-L903) 与 [AdaptiveQueryExecSuite 的 SPARK-47148](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L912-L958)。沿用错误后停止提交并保留原异常的约束，Lemo 仍由串行安装回调、DAG 和文件租约处理。未运行上游测试。

[六项取舍](#fragment-convergence)已结合[统一验证](#execution-acceptance)复核。现有输入和故障点仅覆盖上述布局与中断时序。

<a id="fixed-read-comparison"></a>
#### 单表编译对照

`04ece80a4` 在 [native_read_comparison](../../modules/query/integration/tests/native_read_comparison_test.cpp) 中使用同一份 NativeQuery 与固定目录，分别调用 `NativeReadPlanningApplication::compile` 和 `compile_fragment_read`。对照查询为 `SELECT k, v AS a, v AS b FROM t WHERE v > 0`。标准规划对照关闭 AQE、合并读取和 Exchange 复用。两个编译器各自生成计划。用例不打开文件，也不启动 Worker。

| 情形 | 检查的编译合同 |
|---|---|
| 两个不同文件 | 公开列依次为 `k, a, b`。生产侧按结果绑定检查公开位置与存储槽，分支按 EP 结果端口检查三个槽位。两份计划均须各读两个完整文件一次 |
| 相同路径出现两次 | 按来源端口统计 URI 的出现次数，保留两次读取，允许任务数和内部编号不同 |
| 类型化空输入 | 保留一次空输入及三列输出，不虚构文件 |
| 非空字符串键与可空整数值 | 核对键和值的类型与可空性，防止相同宽度掩盖错位 |
| 字段 ID 过期 | 先编译合法对照，再只改固定目录中的字段 ID。生产入口须报告 `0A000` 并保留来源签名错误，分支须报告 `source_binding/stale_source_signature` |

分支返回的 EP 没有生产侧的公开列对象和表达式 ID。这里按手写预期核对位置与类型，没有把生产元数据补到分支。两份计划的列结构相同仍不能证明表达式取值或过滤结果相同。整文件读取要求不含行范围，行组切分另验。

[注册配置](../../modules/query/tests/registration/main.cmake)最初为五个具名 GoogleTest 用例单设 `native_read_comparison` 入口，沿用生产规划测试的资源类别。

<a id="fixed-read-execution"></a>
#### 双路径执行对照

[`native_read_execution_comparison`](../../modules/query/integration/tests/native_read_comparison_test.cpp) 中下列双路径用例为每例生成一批固定 Parquet 文件。两侧使用相同查询和文件，各自启动一个 Worker 和 Coordinator。除[自适应对照](#adaptive-read-comparison)外，均关闭 AQE。生产侧保留 Job，绑定查询后经结果动作工厂执行。分支侧对 EP 编解码后直接派发。两侧都从交付文件读取结果，分别与手写预期做双向 `EXCEPT ALL`，检查少行、多行和重复次数。

| 用例与提交 | 预期交换 | 手写结果要点 |
|---|---|---|
| 过滤与重复投影 `0b9704bb4` | 无 | 保留一行 `(NULL,2,2)` 和跨文件的两行 `(1,3,3)` |
| 两个文件的行全部被过滤 `0b9704bb4` | 无 | 结果为零行，保留三个输出槽 |
| 分组计数与求和 `a9c56646d` | 一次四桶 Hash | 跨文件合并 NULL 键。全 NULL 值组的行数为 2，非空值数为 0，和为 NULL |
| 双侧重分区 Join `38d0b2a08` | 两次四桶 Hash | 键 1 的两侧各两行产生四行，键 2 产生一行。NULL 键和未匹配键不输出 |
| 右侧广播 Join `38d0b2a08` | 一次单桶 Broadcast | 广播端绑定右表的两个文件，保留与双侧重分区相同的五行 |
| Join 后按客户求和 `ec5444983` | 两次四桶 Hash | 结果 Stage 直接读两侧同号桶，客户总额为 `(1,24),(2,6)` |
| Join 后按地区求和 `ec5444983` | 三次四桶 Hash | Join 后增加一次地区交换，地区总额为 `(10,27),(20,3)` |

用例按来源端口检查文件出现次数和整文件范围，按各自计划检查输出槽、Exchange 类型与桶数，以及每个任务是否都有一个选中尝试。允许两侧的任务编号和文件组合不同。这些检查仅覆盖单 Worker 的固定读取，未覆盖生产服务的权限、租约、在线修订或多机恢复。生产入口和 Job 来源保持原状。

两例 Join 后求和使用相同的数据和单层查询结构，只改变分组列和输出名称。在普通 Join 的右表加一条 `(2,10)`，客户 2 的金额 3 同时计入地区 10 和 20。地区 10 还要合并客户 1 的四笔匹配金额。两例总额都是 30，只对总额无法识别分错组。

两条路径分别经[生产读口绑定](../../modules/query/integration/src/rdd_graph/read_domains.cpp)和[分支读口生成](../../modules/query/native_planning/src/query/fragment_read.cpp)描述桶范围。三个双侧 Hash Join 用例都沿读口核对生产 Stage、Exchange 和输出端口。每个 Join 任务须从两个不同的来源 Stage 各读同一桶的全部 map。换键时，四个地区分组任务还须各读 Join Stage 的全部 map 中对应的一桶。每轮消费应恰好覆盖桶 0 到 3 各一次。这里的拓扑预期限定在双侧独立来源、强制 Shuffle、四桶和关闭 AQE 的夹具内。

<a id="shared-read-comparison"></a>
#### 物化 CTE 的双路径对照

`fa7719eb9` 把[分支实验](#shared-cte)的同键自连接移到[共用查询夹具](../../tests/native_query_fixture.hpp)。定义从 `events` 选择 `v > 0` 的行，两个别名按 `l.k = r.k` 连接，返回 `(l.v,r.v)`。两条路径都关闭 AQE 和可选 Exchange 复用，要求只有一个来源 Stage 和一个发布的 Exchange。文件按定义内的出现次数计数。

| 路径 | 用例预期与依据 |
|---|---|
| 生产 | 用夹具快照和所选文件总行数提供小输入估计。[CTE 重写](../../modules/query/catalyst/src/optimizer/replace_cte_ref_with_repartition.cpp)为该投影请求单分区，[强制共享](../../modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp)按定义 ID 复用。预期一个 Gather，结果任务可通过两个端口各读全部 map。如果[区域合并](../../modules/query/lowering/physical/src/physical_regions.cpp)只保留一个外部读口，则还须证明内部共享节点被引用两次，两条路径都到达输出 |
| 分支 | 同一个四桶 Hash 输出供四个结果任务使用。每个任务有两个不同的读口和输入位置，引用同一生产端口，各读本桶的全部 map。四个任务覆盖四桶 |

| 输入 | 手写预期 |
|---|---|
| 两文件间有重复值、NULL 键和负值 | 键 1 的三行产生九对，键 2 的两行产生四对，键 4 过滤后只剩一对。NULL 键不匹配，共 14 行 |
| 同一文件在定义内出现两次 | 两个有效键各出现两次，`(5,5)` 与 `(3,3)` 各四行，共 8 行。共享定义必须保留两次文件输入 |

共享用例检查计划中的读写依赖、选中任务和最终行袋。没有测量底层文件打开次数或 DuckDB 内的表达式求值次数。

<a id="adaptive-read-comparison"></a>
#### 双侧 Hash Join 的自适应对照

`1fc41939f` 加强原有多对多 Join 用例，新增两个开启 AQE 的用例。三例使用相同数据和查询，强制双侧 Hash，每侧两个整文件生产任务，初始四桶。关闭自动广播、倾斜拆分和本地 Shuffle 读取，合并目标为 64 MiB，最小分区为 1 MiB。小输入下的预期如下。

| AQE | 合并读取 | 预期选中的结果任务数 | 每侧预期请求的原始桶区间 |
|---|---|---|---|
| 关闭 | 关闭 | 4 | `[0,1)`、`[1,2)`、`[2,3)`、`[3,4)` |
| 开启 | 关闭 | 4 | 同上，单独检查关闭合并规则的行为 |
| 开启 | 开启 | 1 | `[0,4)` |

开启 AQE 时，生产侧经[来源准入](../../modules/query/integration/src/native_adaptive_plan_services.cpp)和[结果动作](../../modules/query/integration/src/native_adaptive_result_action.cpp)控制重规划。分支侧沿用 [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 的原生合并规则。用例在物化回调中检查决策归属，避免生产侧意外落入原生规则仍通过结果对照。生产侧原始快照须继续匹配编译校验记录，分支侧派发前后的原始 EP 编码须相同。

[测试 RPC 夹具](../../tests/registered_cluster_fixture.hpp)观察 Worker 请求的区间和对应的 Shuffle 元数据页。按生产 Stage 核对 Exchange、输出端口、完整 map 范围和独立快照。分页或重复请求按块身份去重。两侧合计须覆盖 16 个块位置，包含空桶。两边各自核对选中任务及五行手写结果。元数据页没有消费任务 ID，区间按生产端统计，不能据此推断单个任务的实际网络传输量。

[统一验证](#execution-acceptance)包含上述编译、执行和归档对照。沿用[查询目标](../../modules/query/tests/registration/main.cmake)和 [Worker 目标](../../modules/cluster/tests/registration/main.cmake)既有注册、过滤和资源配置。

双路径用例的证据范围见[六项能力对照](#fragment-read-migration)，后续接入条件见[生产准入](#production-admission)。

<a id="result-source-evidence"></a>
#### 源码对照与限制

结果交接复核使用 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。[SparkPlan.executeCollect](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala#L458-L466) 消费收集到的分区结果。[DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1959-L2006) 按输出位置去重和通知，[异常处理用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2354-L2377)检查结果处理器抛错后仍可提交后续作业。这里沿用输出位置与终态通知的区分。Lemo 按本地文件或远程分区发布，回执顺序和已发布结果的保护以本仓库的 Coordinator 与 NativeJobExecution 为准。本次没有运行上游用例，也没有复核 Spark 全部收集实现。

对照本仓库[固定的 DuckDB v2.0.0](../../scripts/bootstrap_duckdb.py) 源码包，`src/planner/planner.cpp`、`src/main/client_context.cpp` 和 `src/execution/physical_plan_generator.cpp` 分开执行逻辑优化与物理生成。`test/api/test_plan_serialization.cpp` 经逻辑计划复制后重新优化，只能作为本地序列化参照。跨实例恢复依赖本项目的环境、来源及端口校验。

Spark 4.0.1 的 [QueryExecution.toRdd](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L246-L266) 和 [Dependency](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/Dependency.scala#L36-L80) 区分执行入口、窄依赖的父分区和 Shuffle 依赖。[EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L51-L120) 与 [PlannerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala#L313-L388) 分别核对输入要求和多侧兼容性。分支保留这些判定，固定范围由端口和任务直接描述。[DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2321-L2353) 还覆盖混合依赖下的本地性，本轮未证明分支与其放置策略等价。
