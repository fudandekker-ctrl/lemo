# 查询参数评估与验收

本页由查询规划、执行和资源模块随行为变更共同维护。先确认开关确实控制目标行为，再支持独立覆盖和观测，最后评估自适应算法。公开用法与取值范围见[配置参考](configuration.md)，可选优化与必要准备的边界见[优化器合同](optimizer-framework.md#可选优化的独立开关)。这里记录每项的判断、设计选择和验收证据。

**验收概览**　共 97 项，已完成 97，待验收 0，待决策 0，待核实 0，需修正 0。按编号统计，评价变更时同步更新。

**验收范围**　按原编号保留已退役项和内部规则。每项的证据仅覆盖对应行注明的路径，未评估性能增益。对比 Shuffle 时需固定扫描切片。跨参数对照、已知组合限制和后续选择见[查询自适应决策与验收](adaptive-decisions.md)。

[逻辑优化](#logical) · [物理计划](#physical) · [扫描](#scan) · [Shuffle](#shuffle) · [AQE](#adaptive) · [调度与资源](#resource) · [DuckDB](#engine) · [增删改建议](#changes)

## 怎样读和更新

首轮静态基线为 `e81809090`。后续修改以各行注明的范围为准。表内值是该基线的入口默认值、内部声明或计算依据，部署可覆盖。运行验收记录见[首批验证](#first-check)。已有实现和未发现问题的参数也需要核对证据，不能据此推断功能失效。每节源码链接适用于该节各行。

| 评价 | 如何判断 | 下一步 |
|---|---|---|
| 待核实 | 已看到入口、定义或候选，尚缺实际消费者或作用域证据 | 追到决策点，检查同名规则和绕行路径 |
| 需修正 | 已找到具体冲突或违背约定的行为 | 先写明触发条件与影响，修正后补反例 |
| 待决策 | 当前行为明确，是否拆分、开放、改名或保留内部值仍需取舍 | 写明采用的方案和理由，允许原样保留 |
| 待验收 | 当前设计可保留，尚缺本行的验收证据 | 先复用适用的已有报告，再补缺口 |
| **已完成** | 本行范围内无已知未决问题，实际行为、说明与证据一致 | 同行写明结论、制品版本和证据链接。发生变化时重新评估 |

每行编号固定，搜索编号可定位。修改时直接更新原行的判断和证据。新增独立行为分配新编号，合并或退役保留旧编号、替代入口和兼容验证。跨模块事项按[统一记录流程](../README.md#issue-recording-workflow)关联原事项，评价描述参数成熟度，派单状态仍归[统一总览](../development/spark-tracker/index.html)。

- **策略开关**允许或禁止候选。以同一输入比较开启命中、关闭消失和开启但不合格，核对结果、必要分布、排序和其他独立规则。参数解析成功不足以验收。
- **数值与策略选择**分别核对默认、显式覆盖、临界值、非法值和统计未知。已有自动计算的项还要记录输入事实、计算值和最终选择。只有推导依据可靠时才建议开放 `auto`。
- **资源与保护边界**核对限额、超限、失败和释放。必要校验始终执行。决定保留内部常量时，说明理由和验证范围即可完成，无需新增用户开关。
- 运行结论链接实际报告及具名用例，注明环境和未覆盖路径。纯静态事实可用固定版本源码和完整调用链闭合。性能收益另需同制品、同数据、同资源的对照。

<a id="first-check"></a>
### 首批验证

本地 macOS Debug，基线 `e81809090` 加本批改动。下列编号对应本地 `runs/test-runner/<编号>/report.html`，制品用 SHA-256 前 12 位标识。报告不随源码分发，具名用例可由正式入口重跑。

- `20261220T154351Z-c953ea39` 的 H01 通过 [CLI](../../modules/application/tests/cli_admission_test.cpp)、[客户端](../../modules/cluster/client/tests/cluster_client_contract_test.cpp)、[Master 原始 RPC](../../modules/query/runtime/master/tests/metadata_planning_test.cpp)、PG Gateway、Console 和 [native_read_planning](../../modules/query/integration/tests/native_read_planning_test.cpp)。R02 通过 [scheduler_offers](../../modules/query/runtime/master/tests/scheduling_offers_test.cpp) 和 [master_dispatch_pipeline](../../modules/query/runtime/master/tests/dispatch_pipeline_contracts.cpp)。O12 在 [native_broadcast_join_rdd_execution](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp) 显式构造 Hash 重分区，开关两侧结果与独立 SQL 多重集一致。Worker 的 3 个扫描任务各收到一个包含 2 个块的非空键域，制品 `e2d664349868`。此轮 AQE 广播断言失败，倾斜外连接共享环境清理未确认，以下列复测为准。
- `20261220T155026Z-a1e2e1b9` 的 [PG 会话](../../scripts/pg_resident_lifecycle.py) 70 例和 [Console](../../scripts/test_console_resident.py) 15 例通过。主程序 `b27125e95530`，PG 模块 `a151367d1e5f`。广播对照用左外连接固定合法构建侧，避免默认阈值下两侧均可广播时错误限定选择。
- `20261220T155348Z-7a823944` 复测 [AQE](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) 的广播降级、热点拆分、外连接、归并连接、动态内连接与右连接，制品 `843417b3f28a`。6 项通过且共享夹具确认清理，另通过左侧构建的广播连接。未做性能归因。

<a id="logical"></a>
## 1. 逻辑优化器

O01–O12 记录 Master `--query-optimizer-rule NAME=on|off` 的规则，其中 O04–O09 已退役。保留的六项及 [merge-count-branches](spark-plan.md#merge-count-branches)、[merge-cte-aggregates](spark-plan.md#merge-cte-aggregates) 均默认开启。见[规则解析与映射](../../modules/query/native_fragment/src/optimizer.cpp)、[规划实例默认处理](../../modules/query/native_fragment/src/runtime.cpp)、[Catalyst 批次](../../modules/query/catalyst/src/optimizer/default_batches.cpp)与[Spark 规则组装](../../modules/query/execution/src/spark_optimizer.cpp)。规划实例的 DuckDB 设置不能证明 Worker 或 Catalyst 同名规则改变。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| O01 | `filter-pushdown` | 开 | 已完成 | [规则排除](#kernel-retirement) 关闭排除 PushDownPredicates，其他扫描过滤仍可执行。 |
| O02 | `unused-columns` | 开 | 已完成 | [规则排除](#kernel-retirement) 关闭排除 ColumnPruning，保留必要的输出绑定。 |
| O03 | `join-order` | 开 | 已完成 | [规则排除](#kernel-retirement) 关闭同时排除 ReorderJoin 和 CostBasedJoinReorder。开启仍受 O14、O15 等成本门槛限制，不强制物理策略。 |
| O04 | `build-side-probe-side` | 已删除，不提供别名 | 已完成 | [退役依据](#kernel-retirement) 构建侧由物理 Join 选择，见 P01–P04。 |
| O05 | `top-n` | 已删除，不提供别名 | 已完成 | [退役依据](#kernel-retirement) 分布式候选用 O10 控制。 |
| O06 | `in-clause` | 已删除，不提供别名 | 已完成 | [退役依据](#kernel-retirement) 保留规划内核 IN_CLAUSE 固定关闭。Catalyst OptimizeIn 独立。 |
| O07 | `grouping-sets` | 已删除，不提供别名 | 已完成 | [验收](#grouping-check) 生产绑定路径不执行 DuckDB 级联聚合改写。固定关闭。 |
| O08 | `distributed-grouping-sets` | 已删除，不提供别名 | 已完成 | [验收](#grouping-check) 旧规则仅覆盖 O07。[主链](../../modules/query/integration/src/native_read_session.cpp)调用[分组展开](../../modules/query/native_planning/src/catalyst_ingress/catalyst_grouping_sets.cpp)时无需可选开关。 |
| O09 | `closed-input-pushdown` | 已删除，不提供别名 | 已完成 | [验收](#limit-check) 没有可选输入前置的消费者。拒绝旧名，保留完整输入和标量多行校验。 |
| O10 | `distributed-topn` | 开 | 已完成 | [验收](#limit-check) 关闭走完整排序与原 LIMIT / OFFSET。AQE 读者更新后仍按最终截取范围计算延迟列。 |
| O11 | `window-group-limit` | 开 | 已完成 | [验收](#limit-check) 关闭排除 InferWindowGroupLimit，保留最终窗口和过滤。原生 BIGINT 资格见[排名上界](catalyst-rules.md#infer-window-group-limit)。 |
| O12 | `runtime-filter` | 默认开，可用 [trace](../../scripts/nightly_remote.py) 显式传参 | 已完成 | [显式重分区](#first-check)与 [PG 单键分组](#group-filter-check)均验证开关与扫描绑定。DPP 独立。 |

<a id="kernel-retirement"></a>
**O01–O06 归属**　对照 DuckDB 2.0.0 的 `src/optimizer/optimizer.cpp`，六个名称曾映射到 DuckDB 逻辑优化批次。Master 的[类型分析](../../modules/query/native_planning/src/query/analysis.cpp)只绑定语句，用户查询由[原生会话](../../modules/query/integration/src/native_read_session.cpp)使用 Catalyst 规则与 Spark 物理策略规划。规划连接还会查询[函数目录](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_settings.cpp)，不能据此认定用户计划采用 DuckDB 的同名改写。Worker 不继承这些 Master 设置。合入 `3275e1977` 后 O01–O03 由 Catalyst 实际消费，按查询追加到 excludedRules。O04–O06 移除无效覆盖，规划内核保留原默认值。脚本按需使用 P01 的初始 Join 策略和 O10 的候选开关。

<a id="grouping-check"></a>
**O01–O03 合并验证**　与主干 `b2db91511` 整合后，`20261221T030812Z-bb4c3a7e` 的 [native_optimizer_rules](../../modules/query/integration/tests/native_read_planning_test.cpp)（`8e90627cc638`）单独关闭、全部关闭、全部开启时逐次核对 Catalyst 规则调用。O03 同时排除普通和成本重排，必要的 RewritePredicateSubquery 仍执行。同轮 [CLI](../../modules/application/tests/cli_admission_test.cpp) 与 [native_fragment_codec](../../modules/query/native_planning/tests/fragment_codec_test.cpp) 核验合法名称、退役名称和固定 DuckDB 配置。该轮 Python 参数表测试误把四个无旧名的扫描选项当成了旧名，另行复验。

`20261221T031405Z-1647598d` 中 `application_contracts` 已通过。PG 窗口和集合运算用例核对关闭 O01、O02 后的结果，`pg_optimizer_next` 核对同一四表 Join 在 O03 开、关时的结果，并检查本地输出目录没有旧执行文件。同轮 Console 用例原先假定 HTTP 返回时读事务仍活跃且单文件求和必有父阶段。结合主干的及时释放和单分区规划，`20261221T032918Z-9bf726d4` 中 `metadata_read_scope` 和 `metadata_read_poll_schedule` 验证释放条件与轮询，`20261221T033526Z-74866d91` 中 `console_resident` 用两个文件关闭 S02，核对新增事务提交、阶段依赖和结果，15 项通过。

**O04–O06 验收**　`20261220T170112Z-81935e5e` 中 [CLI](../../modules/application/tests/cli_admission_test.cpp) 和[规划内核](../../modules/query/native_planning/tests/fragment_codec_test.cpp)校验旧名拒绝和固定禁用集。PG 覆盖四表 Join、分组集、窗口、集合运算、LIMIT 与 TopN。选中行报错用例在 O10 单列。`20261220T171143Z-463b1219` 补验 ColumnPruning 和 OptimizeIn。

**O07、O08 验收**　DuckDB 2.0.0 的 `src/optimizer/grouping_sets_optimizer.cpp` 与 `test/optimizer/grouping_sets_optimizer.test` 用级联 CTE 复用聚合。Lemo 的[分析入口](../../modules/query/native_planning/src/query/analysis.cpp)只用 CreatePlan 绑定，读查询由 Catalyst 展开。直接给 DuckDB 发送 ROLLUP 的对照无法证明用户查询有可切换路径。两个旧名均退役，保留原默认禁用集合与分组语义。`20261220T165227Z-e03b0963` 的 [CLI](../../modules/application/tests/cli_admission_test.cpp) 和 [optimizer_contract](../../modules/query/native_planning/tests/fragment_codec_test.cpp) 验证旧名拒绝、配置不变与固定禁用。[PG 组合与边界](../../scripts/pg_native_query_grouping_sets.py)验证重复分组、空分组、大量分组与上游分页，主程序 `0cbfbf10f21d`。

<a id="limit-check"></a>
**O09–O11 验收**　沿用首批本地环境与报告编号规则。

- `20261220T160835Z-2087e04c` 验证原 [Catalyst 窗口规则](../../modules/query/catalyst/tests/infer_window_group_limit_test.cpp)、[双 Worker 窗口](../../modules/query/integration/tests/native_window_rdd_execution_test.cpp)及[排序执行](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)。窗口对照覆盖 1、3、1000、1001、INT64_MAX、并列、重复和 NULL。
- `20261220T161156Z-ac4a4085` 通过规则拒绝、[原生编译](../../modules/query/integration/tests/native_read_planning_test.cpp)、[内核选项](../../modules/query/native_planning/tests/fragment_codec_test.cpp)及 [PG 用例](../../scripts/pg_resident_special_read_cases.py)，包括子查询求值边界、TopN 偏移与空输入、排名并列。主程序 `8e9f99d8a1f7`。
- `20261220T161803Z-3f9c6742` 通过 CLI、模块边界、双 Worker 及 PG 计划断言。主程序 `1ae0fbc4626c`、PG 模块 `a151367d1e5f`。LIMIT 4 OFFSET 3 开启时局部取 7、最终取 4，关闭时按 Range 完整排序后截取。ROW_NUMBER = 2 对照候选片段和结果。
- `20261220T163111Z-c23f00ef` 的窗口 IT 补验严格上界、反向比较、零上界和下界回退。该次 PG 分组用例失败，见下方 O12 修正后复验。
- `20261220T164625Z-f801d7af` 的[排序复测](../../scripts/pg_native_query_ordering.py)覆盖两个入口。关闭 O10 后，普通多分区输入在执行时采样，封存计划有双桶 Range Exchange。物化 CTE 的单分区读取保留 Gather。两者均无局部 TopN 候选，结果与参考 SQL 一致。[Catalyst 断言](../../modules/query/catalyst/tests/infer_window_group_limit_test.cpp)直接核对 `rn < 3` 和 `3 > rn` 均只取前 2 条候选，保留最终过滤。

- `20261220T170112Z-81935e5e` 的 selected_case_error 在禁用 O10、默认 AQE 下提前报输入不匹配。[Limit](../../modules/query/spark_task/src/native_rdd.cpp)现在先核对实际读者的 RDD 身份和输出列再建立绑定。对照 Spark 4.0.1 [BaseLimitExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 消费实际子节点。`20261220T171143Z-463b1219` 通过 Limit、CollectLimit、Range 以及两行成功、三行转换失败对照，另四个 PG 用例在夹具收尾时超时。

- `20261220T172025Z-5baeb0c8`（主程序 `2a6e317ec1a8`）通过全部六个 pg_distributed_topn_errors 用例。夹具预热与执行共用同一参数顺序，未更改资源或超时。该报告也通过 O04–O06、P01–P07 对应的 CLI、读取准备、分布、复用、聚合和 PG 对照。前一轮 CLI 把 true 错当非法值，四表 Join 在测试期间加载了不同版本脚本，均以本次固定版本为准。

**O09–O11 控制范围**　[规则解析](../../modules/query/native_fragment/src/optimizer.cpp)不再接收 O09。[查询准备](../../modules/query/integration/src/native_read_planning.cpp)将 O10 关闭映射为 [SpecialLimits](../../modules/query/execution/src/spark_strategies.cpp) 的回退阈值 0，将 O11 关闭映射为 [SparkOptimizer](../../modules/query/execution/src/spark_optimizer.cpp) 规则排除。规划日志 `limit_candidates` 记录两个开关，是否命中还需检查实际计划。

<a id="group-filter-check"></a>
**O12 验收**　`20261220T163336Z-89697831` 的 [grouped_runtime_filter](../../scripts/pg_resident_special_read_cases.py) 在两个 Worker、3 个查询分区、固定右侧广播及关闭 AQE 下执行 PG 编译的 SQL，主程序 `7b30858afc0d`。单键 DISTINCT 和纯 GROUP BY 均有一个候选，开启绑定一个，关闭绑定零个。两次开启均观察到 Worker 收到一个非空键域块。计算键、多键、带 COUNT 均无候选。五组开关结果分别与独立 SQL 多重集相同。`20261220T163509Z-e91c6e98` 复验原广播路径、窗口、PG 子查询边界、模块边界与文档。此次未验证自动选广播的命中率。

**O12 控制范围**　[降级到执行图时](../../modules/query/integration/src/rdd_graph/attachments.cpp)只为带选择性过滤的广播 Inner Hash Join 寻找行过滤候选。构建侧仅允许固定扫描及确定、不会抛错的过滤和投影，避免重试选出不同键集。探测侧须经一个独占的 Hash Exchange 回溯至扫描，键为同类型的直接 INT 或 BIGINT 列。允许穿过[分组阶段](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)已证明同一键的 LocalKeys 与 GlobalKeys，只追踪直接引用和别名，拒绝聚合函数、共享读取和 LIMIT。复用已有广播，保留分组和最终 Join。[查询准备](../../modules/query/integration/src/query_preparation.cpp)先绑定 DPP，再按开关在剩余预算内绑定行过滤，共最多 16 个。规划日志 `broadcast_scan_preparation` 分别记录开关、候选数、行过滤及分区裁剪绑定数。[键域未及时就绪或超过预算](../../modules/query/runtime_filter/src/program.cpp)时继续原扫描。同阶段扫描不附加行过滤。独立的 [Catalyst Bloom 规则](../../modules/query/catalyst/src/optimizer/inject_runtime_filter.cpp)见 O18。

<a id="optimizer-controls"></a>
**优化器控制**　[Master](../guides/deployment/cluster.md#cbo-controls) 默认开启 O14 和 O15，并将两项设置传入每次查询的 SQLConf。独立原生会话的两项默认值仍为关闭。没有新增 PG 会话参数。

**成本重排跟踪**　[查询准备](../../modules/query/integration/src/native_read_planning.cpp)记录 `cbo_policy`。成本规则关闭、被排除或没有匹配区域时可以没有区域事件。每次[评估区域](../../modules/query/catalyst/src/optimizer/cost_based_join_reorder.cpp)的 `cbo_join_reorder` 记录下列字段。

- `input_relations` 是提取的输入数，`checked_row_counts` 和 `known_row_counts` 分别是已检查和已知行数的输入数。遇到首个未知行数即停止，不读取后续统计。
- `dp_search` 取 `too_few_inputs`（不足三个输入）、`above_threshold`（超过上限）、`no_conditions`、`missing_row_count`、`single_input_condition`（[单个输入已覆盖某个条件的全部引用](catalyst-rules.md#cost-based-join-reorder)）、`unestimated_branch`（限制[缺乏键依据的新分支](catalyst-rules.md#cost-based-join-reorder)后没有可用的新顺序，保留原区域，`join_order_changed=0`）、`wide_unestimated_branch`（[提前携带宽列的代价过高](catalyst-rules.md#cost-based-join-reorder)，保留原区域，`join_order_changed=0`）、`performed` 或 `failed`。错误继续向调用方传播。完成搜索时 `search_ns` 只计动态规划搜索时间，`join_order_changed` 比较有序 Join 树及输入身份，忽略为列裁剪或输出顺序恢复插入的属性投影。
- 完成搜索时，`join_keys` 统计两端均为直接列引用的普通等号条件数，`join_keys_with_stats` 统计其中两端均有 NDV 和 NULL 计数的条件数。计算表达式和 NULL 安全等号不计入。可选诊断缺失时不按零解释。搜索完成、顺序变化和性能收益须分别验证。

**O14、O15 验收**　Release `20261224T111109Z-9f033e41` 覆盖参数解析、四种配置组合、规则排除、重排前后树形、超阈值与缺行数短路、统计异常传播及双 Worker 结果。[pg_optimizer_next](../../scripts/pg_resident_special_read_cases.py) 现检查 Master 默认双开、单独关闭 CBO 和单独关闭成本重排。此前 Release `20261224T111429Z-fb59bdbc` 中，主程序 `3c69d181aac5` 的 `four_way_cbo` 观察到 4 个已知行数、3 对直接等值键中 0 对具有完整计数统计，搜索完成且 Join 顺序改变，结果与 DuckDB 对照一致。此例不证明其他查询的触发率或性能收益。

**原有验证**　`20261220T165227Z-e03b0963` 的 catalyst_rules、catalyst_optimizer_framework、spark_aqe_optimizer、native_optimizer_read、catalyst_cost_based_join_reorder 与 native_shuffled_join_rdd_execution 均通过。同一[成本重排测试](../../modules/engine/duckdb/tests/cost_based_join_reorder_test.cpp)的 cost_contracts 覆盖行数与字节冲突、权重端点、零成本和大整数，graph_filters_and_star_search 覆盖混合、全星型和非星型图。双 Worker 测试制品 `1184f5281da6`。初始子查询保护复用 `20261220T164105Z-264f7808` 的 native_read_planning。

- [Catalyst 固定点](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer.hpp)按配置迭代。[执行器测试](../../modules/query/catalyst/tests/rules_test.cpp)区分正常收敛、测试模式超限报错和生产模式发出警告后把末次结果交给下一批。单次规则不受此值控制。
- [原生设置](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)冻结统计与搜索配置。[四种开关组合](../../modules/query/native_planning/tests/optimizer_read_test.cpp)检查搜索次数和输出列身份，[搜索边界](../../modules/engine/duckdb/tests/cost_based_join_reorder_test.cpp)区分三表阈值 2 和 3、零阈值错误、行数未知及提示边界。[双 Worker](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)对照已知行数、关闭和未知行数下的实际 Join 次序和多重集。未比较耗时或评估所有表格式的统计质量。
- [初始规则](../../modules/query/catalyst/tests/optimizer_framework_test.cpp)保护必要改写，普通子查询谓词降级见[原生规划](../../modules/query/integration/tests/native_read_planning_test.cpp)。[AQE 规则](../../modules/query/execution/src/adaptive/aqe_optimizer.cpp)构造时固定迭代预算，每次组装重读独立排除列表。[批次测试](../../modules/query/execution/tests/aqe_optimizer_test.cpp)检查单条排除、整批移除、清空恢复。[物理准备](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)独立执行 EnsureRequirements。

<a id="bloom-scope"></a>
**O18–O25 范围**　保留 Spark 内部 SQLConf 和规划门槛，不提供公开的 Bloom 执行开关。[会话接口](../../modules/query/execution/include/lemo/execution/query_execution.hpp)默认无后端。[SparkOptimizer](../../modules/query/execution/src/spark_optimizer.cpp)安装 [InjectRuntimeFilter](../../modules/query/catalyst/src/optimizer/inject_runtime_filter.cpp)，实际原生会话在搜索 Join 前返回原计划。O12 另走广播键域。按[优化器合同](optimizer-framework.md#runtime-filter-injection)，本组仅验收内部参数到绑定请求及不适用时的回退。

- `20261220T190314Z-941f61e2` 的 [原生会话](../../modules/query/integration/tests/native_read_planning_test.cpp)（`3e31a500a5b7`）断言未安装后端，[规则组装](../../modules/query/execution/tests/spark_optimizer_test.cpp)（`0a4318b1512e`）与[可选后端测试](../../modules/query/catalyst/tests/runtime_filter_optional_test.cpp)（`93918ec9e931`）通过，覆盖此前 `20261220T171143Z-463b1219` 的默认值、覆盖、计划身份、相关子查询绕过与空输入拒绝。
- 关闭初始广播后，等值 Join 两侧分别为 800、80 字节。应用下限 800 和构建上限 80 时请求绑定，分别改为 801 或 79、关闭 O18 或 O19 设为 0 时均不请求。预算为 1 的两个 Join 都能尝试不支持的键对，未消耗预算。无后端时，同样合格的输入仍返回原计划。
- 测试替身只用 BIGINT 键传递类型，到聚合绑定即抛出携带请求参数的异常。无行数时不传估计，开启成本估算后的等值过滤传 1，四个设置按 7、11、64、128 原样到达。没有生成谓词、执行哈希或分配状态。对照 Spark 4.0.1 [注入规则](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala#L55)、[计数测试](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/InjectRuntimeFilterSuite.scala#L376)和[聚合构造](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/BloomFilterAggregate.scala#L54)。未来安装真实后端时需重验成功注入、数量耗尽、截断、NULL 语义与执行结果。

以下列出 `spark.sql.` 配置后缀。见[SQLConf 声明](../../modules/query/sql_configuration/src/internal/sql_conf_module.cpp)、[规则排除](../../modules/query/catalyst/src/optimizer/optimizer.cpp)、[成本重排](../../modules/query/catalyst/src/optimizer/cost_based_join_reorder.cpp)与[Bloom Filter 注入](../../modules/query/catalyst/src/optimizer/inject_runtime_filter.cpp)。未确认这些键可由 PG 直接设置。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| O13 | `optimizer.maxIterations` | 100 | 已完成 | [终止保护](#optimizer-controls) 普通固定点批次读取会话值，AQE 构造时捕获。保留内部上限。 |
| O14 | `cbo.enabled` | Master 开，SQLConf 原始值关 | 已完成 | [统计估算](#optimizer-controls) 可独立于成本重排启用。 |
| O15 | `cbo.joinReorder.enabled` | Master 开，SQLConf 原始值关，依赖 O14 | 已完成 | [成本重排](#optimizer-controls) 两项同时开启才搜索，缺行数保留原顺序。普通 ReorderJoin 独立。 |
| O16 | `cbo.joinReorder.dp.threshold` | 12 | 已完成 | [搜索上限](#optimizer-controls) 必须为正，按提取的 Join 输入数计，等于阈值仍可搜索。 |
| O17 | `optimizer.excludedRules` | 未指定 | 已完成 | [初始优化器排除](#optimizer-controls) 仅供内部使用。保留不可排除清单，O11 复用此入口。 |
| O18 | `optimizer.runtime.bloomFilter.enabled` | 开 | 已完成 | [内部保留](#bloom-scope) 开关只控制 Catalyst 注入。没有原生后端时原样返回，不影响 O12。 |
| O19 | `optimizer.runtimeFilter.number.threshold` | 10 | 已完成 | [内部保留](#bloom-scope) 只在计划实际变化后计数。当前不会消耗过滤器预算。 |
| O20 | `optimizer.runtime.bloomFilter.creationSideThreshold` | 10 MiB | 已完成 | [内部保留](#bloom-scope) 构建侧估算大于上限时跳过，等于仍可继续资格判断。 |
| O21 | `optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold` | 10 GiB | 已完成 | [内部保留](#bloom-scope) 应用侧取最大扫描字节数，须大于等于门槛。 |
| O22 | `optimizer.runtime.bloomFilter.expectedNumItems` | 100 万 | 已完成 | [内部保留](#bloom-scope) 构建侧行数缺失或转换后非正时不传估计值。预期基数交给后端。 |
| O23 | `optimizer.runtime.bloomFilter.maxNumItems` | 400 万 | 已完成 | [内部保留](#bloom-scope) 按原值传递最大基数，当前未发生截断。 |
| O24 | `optimizer.runtime.bloomFilter.numBits` | 8,388,608 位 | 已完成 | [内部保留](#bloom-scope) 按位传递默认大小，当前无 Bloom 状态分配。 |
| O25 | `optimizer.runtime.bloomFilter.maxNumBits` | 67,108,864 位 | 已完成 | [内部保留](#bloom-scope) 最大位数只约束未来单个过滤器的绑定，不能当成查询总内存保护。 |
| O26 | `cbo.joinReorder.card.weight` | 0.7 | 已完成 | [成本测试](#optimizer-controls) 行数比与字节比的加权几何均值，小于 1 时替换。保留内部权重，0 只计字节，1 只计行数。 |
| O27 | `cbo.joinReorder.dp.star.filter` | 关 | 已完成 | [星型搜索](#optimizer-controls) 只剪枝混合图。星型子图完成前不能接入非星型表，全星型或无星型不增加限制。保持默认关。 |

<a id="physical"></a>
## 2. 物理计划

采用[Master 语义名](configuration.md#master-查询规划)。见[查询配置](../../modules/query/integration/src/native_read_planning.cpp)、[Join 选择](../../modules/query/execution/src/join_selection.cpp)、[聚合](../../modules/query/execution/src/aggregate/agg_utils.cpp)和[分布要求](../../modules/query/execution/src/exchange/ensure_requirements.cpp)。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| P01 | `query_join_strategy` | auto，可指定 shuffle 或 broadcast-right | 已完成 | [初始策略](#join-check) 显式策略优先。强制右建表须满足算子资格，强制 Shuffle 拒绝空值感知反连接。 |
| P02 | `query_auto_broadcast_enabled` | 开，仅初始自动候选 | 已完成 | [初始候选](#join-check) 关闭后初始阈值为 -1。显式广播、保证语义的回退和 A03 分别控制。 |
| P03 | `query_broadcast_threshold_bytes` | 10 MiB，负值关闭初始自动候选 | 已完成 | [字节条件](#join-check) 保留显式值。估算字节非负且不超过阈值才可自动广播，运行时阈值单独冻结。 |
| P04 | `query_non_equi_broadcast_max_rows` | 10000，0 只允许已知零行 | 已完成 | [行数条件](#join-check) 自动非等值 Inner/Cross 还需已知行数，即使上限为 UINT64_MAX。超限或未知时检查分区配对资格。 |
| P05 | `query_exchange_reuse_enabled` | 开 | 已完成 | [复用](#physical-check) 按规范化计划复用 Exchange。消费端口与属性仍独立。关闭时也约束 S08 的广播复用。 |
| P06 | `query_hash_partition_reuse_enabled` | 开 | 已完成 | [分布](#physical-check) 关闭时对继承的多分区 Hash 补 Exchange。直接 Exchange 和单分区保留，仍须通过分布校验。 |
| P07 | `query_state_aggregates_enabled` | 开 | 已完成 | [聚合](#physical-check) 关闭时普通聚合走 Complete。多分区全局聚合若须收集全部原始行仍拒绝，单分区可执行。 |

<a id="join-check"></a>
**P01–P04 初始 Join**　`20261220T172736Z-2585aaf3` 的 CLI 和 [native_read_planning](../../modules/query/integration/tests/native_read_planning_test.cpp)（`4f85edf29d35`）覆盖 P03 最小值、相邻值、最大值和越界拒绝。Spark 4.0.1 的 [JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) 按键、类型、提示与统计选择候选。Lemo 另有显式策略和非等值行数保护。通用规划器用空值表示未指定行数保护，生产查询总是传入上限。P03 的最小有符号 64 位值在 SQLConf 解析绝对值时会溢出，查询准备将该值映射为 -1，跟踪保留配置原值。P03 也参与 Shuffle Hash 的局部建表判断，此处估算须严格小于阈值乘分区数。`20261220T171143Z-463b1219` 中[选择器](../../modules/query/execution/tests/join_selection_test.cpp)与[统计比较](../../modules/query/catalyst/tests/join_selection_helper_test.cpp)覆盖强制策略、非法侧、负值、相等、超限、未知行数、零行及最大上限。

<a id="physical-check"></a>
**物理策略与结果**　`20261220T172025Z-5baeb0c8` 的 pg_optimizer_next 对比默认 auto 与显式 shuffle、禁用初始自动广播和最大行数。开启查询跟踪后，`physical_policy` 记录 P01–P07 的配置与初始有效广播阈值。负阈值采用十进制字符串，以免被记录成无符号数。实际选择还要核对执行计划与 AQE 事件。

- [等价 Exchange](../../modules/query/execution/tests/reuse_exchange_and_subquery_test.cpp)检查碰撞、作用域和属性映射。[PG 自连接](../../scripts/pg_spark_aqe_composition.py)比较两个读取端口对应一个或两个生产域。
- [分布要求](../../modules/query/execution/tests/ensure_requirements_test.cpp)覆盖继承属性、分区集合、直接 Exchange 幂等和单分区。`20261220T170112Z-81935e5e` 的分区窗口与 EXCEPT ALL 分别在关闭和开启 AQE 时对比两种复用设置。
- [普通聚合](../../modules/query/execution/src/aggregate/agg_utils.cpp)在存在聚合函数且无 DISTINCT 时选择 Complete 或分阶段计算。纯分组与 DISTINCT 仍保留必要准备。[PG 用例](../../scripts/pg_native_query_aggregates.py)按[单任务准入](../design/planning/compilation.md#stage-生成前的单任务检查)区分单分区、空输入与多分区全局 COUNT，并交叉测试分组 TopK 与 AQE。

<a id="scan"></a>
## 3. Scan 与裁剪

S01–S04 由 [Master 启动参数](configuration.md#master-查询规划)写入[规划字段](../../modules/query/native_planning/include/lemo/native_planning/query.hpp)。[文件分组](../../modules/query/plan/src/physical_rdd.cpp)只对合格整文件按总成本除以 H01 推导目标，以打开成本和目标大小约束。缺少大小信息的文件不能据此合并。裁剪见[查询准备](../../modules/query/integration/src/query_preparation.cpp)和[DPP 合同](spark-aqe.md#dpp-与缓存-querystage-的生产消费者)。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| S01 | `--query-source-row-group-splitting-enabled` | 开，按固定行组信息切分 | 已完成 | [扫描对照](#scan-check) 只沿已知完整行组分界。单组再大也不切，缺行数或分组信息保留整文件。 |
| S02 | `--query-source-small-file-packing-enabled` | 开 | 已完成 | [扫描对照](#scan-check) 只装入完整、已知大小、未超目标的文件。重复路径按输入次数保留。 |
| S03 | `--query-source-partition-bytes` | 128 MiB | 已完成 | [扫描对照](#scan-check) 正字节目标同时约束两步，行组切分用原值，合并还受 H01 和打开成本限制。 |
| S04 | `--query-source-file-open-cost-bytes` | 4 MiB | 已完成 | [扫描对照](#scan-check) 非负，零表示只计文件大小。保持手动覆盖，不从存储类型猜测实际延迟。 |
| S05 | `query_iceberg_partition_pruning_enabled` | 开 | 已完成 | [裁剪对照](#prune-check) Master 扫描总开关。关闭时不提取静态值域，也不给 Join 提供文件选择器。Metadata 规划有独立的等值路径。 |
| S06 | `query_iceberg_join_partition_pruning_enabled` | 开 | 已完成 | [裁剪对照](#prune-check) 在 S05 开启时控制等值传播及动态文件选择器。关闭仍保留直接过滤。OR、外连接等缺少必需等值的场景不能据此排除文件。 |
| S07 | `spark.sql.optimizer.dynamicPartitionPruning.enabled` | 内部开 | 已完成 | [内部策略](#prune-check) SQLConf 控制逻辑标记、广播文件绑定和独立作业。产品路径默认开启，无独立 Master 入口。保留内部规则，Iceberg 由 S05、S06 限制适用范围。 |
| S08 | `--query-dpp-reuse-broadcast-only` | 开 | 已完成 | [独立准备](#prune-check) 默认只复用广播。关闭后仍需 P05 关闭、S05/S06 开启、合格的固定快照、可执行准备作业及收益通过判断。 |
| S09 | `spark.sql.optimizer.dynamicPartitionPruning.useStats` | 内部开 | 已完成 | [收益判断](#prune-check) 两侧各引用一列且分区侧不同值数大于过滤侧时使用 1 − 过滤侧不同值数 / 分区侧不同值数。保留内部统计策略，缺少有效统计时用 S10。 |
| S10 | `spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio` | 内部 0.5 | 已完成 | [收益判断](#prune-check) 估计可省扫描字节的比例。预计节省严格大于准备成本才值得单独执行。保留内部经验值，未据此推断实测增益。 |

<a id="scan-check"></a>
**扫描对照**　[查询准备](../../modules/query/integration/src/query_preparation.cpp)按次传递四项设置。[固定扫描](../../modules/query/integration/src/native_read_planning.cpp)先切分，再打包，指定单分区的导入和重写仍优先。参照 Spark 4.0.1 [FilePartition](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala) 与 [FileSourceStrategySuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala)。Lemo 只使用固定快照已有的行组和文件元信息，[保留完整覆盖校验](scan-planning.md#数据流与接口)。

**S01–S04 证据**　主程序 `a23f327a7b58`，PG 模块 `56f62d377462`。本次验收限于使用固定快照已有事实，未增加文件探测或改变 PG 协议。

- `20261220T174104Z-06b9c14e` 的 [CLI](../../modules/application/tests/cli_admission_test.cpp)、名称表、[固定来源](../../modules/query/native_planning/tests/fixed_source_test.cpp)、[装箱](../../modules/query/lowering/physical/tests/physical_contract_test.cpp)和扫描合同通过。受管表测试预期获得行组与大小，实际[默认响应](../../modules/catalog/model/include/lemo/catalog/metadata_model.hpp)只有文件列表，两个任务保持不变。`20261220T175214Z-e7e082a6` 的 [scan_policy_metadata](../../scripts/pg_resident_special_read_cases.py)验证两行组文件在该路径上即使目标为 1 字节也完整单任务读取。没有在默认受管表上证明切分或打包。
- `20261220T174656Z-c27e269e` 的[查询配置](../../modules/query/integration/tests/native_read_planning_test.cpp)覆盖切分、合并与强制单分区的八种组合，检查未知大小独立、已知文件合并及输入覆盖。
- `20261220T175214Z-e7e082a6` 和 `20261220T175341Z-abd0381e` 的 Catalog 组缺少跟踪日志。`20261220T175430Z-8aa8e8a6` 的 [Catalog 用例](../../scripts/test_pg_resident_catalog.py)直连 Master，PG 设置 `trace=on`，固定两文件、各两行组、H01 为 1、AQE 关闭。默认合并为 1，目标改为 1 字节时切为 4，同时关闭切分恢复 2。单独关闭合并或把打开成本调至 128 MiB 均为 2。逐项核对 EXPLAIN、`source_partitions` 事件及含 NULL、重复行、两文件独有记录的结果。另对该报告的原始日志人工复核，按 trace ID 区分两次规划，只有一次关联运行任务。按查询、阶段、任务和尝试编号匹配 Master 的 `rpc_task_link` 运行记录与 Worker 的 `task_execution_timing`，五组实际执行数分别为 1、4、2、2、2。已转为自动断言，要求只有 SELECT 发起任务，成功任务与执行记录逐次一致。
- `20261220T191445Z-629ab1c0` 统计信息组通过，扫描夹具因局部变量覆盖计时器在清理阶段失败。改名后 `20261220T191612Z-966392ae` 五组扫描通过（主程序 `fa815e2759a6`，PG 模块 `505265523634`），执行数与先前人工核对一致。针对异步日志，夹具最多等待 5 秒并只解析完整行，`20261220T192000Z-978a6b55` 五组复验通过。

<a id="prune-check"></a>

**S05–S10 证据**　`20261220T181203Z-7ed9df1a`，主程序 `2e812f163742`，PG 模块 `56f62d377462`，规则测试 `104f9db838f0`。初次对照 `20261220T180736Z-79e3fe3a` 的 CLI 测试误判了退役提示，`20261220T180928Z-375446d4` 及本次均验证旧名拒绝且提示规范名。

- [PG 场景](../../scripts/test_pg_iceberg.py)与[文件断言](../../scripts/metadata_master_scan_cases.py)固定两表元数据，开启 AQE，关闭初始自动广播和 Exchange 复用。五组都核对策略日志、Worker 实际打开的目标文件、独立键发布次数和查询结果。直接等值过滤在 S05 开启时读 1 份，关闭时读 3 份。分区列与非分区列的 OR 始终读 3 份。S08 关闭时仅 S05 和 S06 同开才独立发布 1 个键、读 1 份，其余三组均不发布、读 3 份。两者同开再单独开启 S08 也不发布、读 3 份。另有 13 项 Join 对照覆盖直接过滤、多跳等值、OR、类型转换与外连接。
- [双 Worker](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)在同样提供固定分区值时关闭 S07，独立准备作业从 1 次变为 0 次，保留两个文件、结果不变。[广播绑定](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)在 O12 关闭时单独切换文件过滤。S07、S09、S10 都是内部 SQLConf，未新增产品入口。
- [规则及统计测试](../../modules/query/execution/tests/plan_dynamic_pruning_filters_test.cpp)核对[收益判断](../../modules/query/execution/src/dynamicpruning/partition_pruning.cpp)。扫描 10000 字节、准备 5000 字节、不同值数 100 对 25 且回退比例 0.25 时，使用统计才插入独立候选。50 对 25 时恰好持平，不插入。缺统计时 0.5 不插入、0.51 插入。参照 Spark 4.0.1 [PartitionPruning](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PartitionPruning.scala#L143) 与[回退测试](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala#L421)。Lemo 独立路径遇到默认未知大小时还可使用固定来源已有行数估算。统计正例使用显式列统计，未证明每个 PG 来源都能提供不同值数。

<a id="shuffle"></a>
## 4. Shuffle 与查询分区

[PG 会话](../../modules/frontend/postgres/src/pg/resident.c)和[提交入口](../../modules/application/src/cluster.cpp)与 Master 共用[查询分区数定义](../../modules/foundation/common/include/lemo/common/query_partitions.h)。[Spark Read](../../modules/query/integration/src/native_read_planning.cpp) 的 `prepare_native_read_query` 要求 1–4096。H01 同时用于扫描打包、Range / LocalTable、Join 与分布准备。Worker 项使用[资源语义名](configuration.md#worker-shuffle-与缓存)，见[输入与缓存](../../modules/cluster/worker/src/server.cpp)及[输出](../../modules/cluster/worker/src/worker.cpp)。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| H01 | `query_partitions` | PG `lemo.query_partitions`、CLI `--query_partitions`、[Console](../guides/deployment/console.md) `query_partitions`，默认 2，范围 1–4096 | 已完成 | [首批验证](#first-check)覆盖默认值、1、4096、越界拒绝与 PG 原值保留。查询、游标、写入、EXPLAIN 共用校验，旧拼写拒绝。 |
| H02 | `spark.sql.shuffle.partitions` | 内部默认 200，查询创建时由 H01 覆盖 | 已完成 | [分区选择](#shuffle-count) 保留内部默认值，不开放第二个入口。查询先写入 H01，实际 Exchange 仍由分布要求决定。 |
| H03 | `worker_shuffle_storage_mode` | direct | 已完成 | 文件输出、分区布局且多桶时才选择每桶文件或每端口容器。默认 H08 开启时受管块优先。[文件与失败](#worker-shuffle-check) |
| H04 | `worker_shuffle_buffering_mode` | 已删除 | 已完成 | 退役。常规多桶 Shuffle 必须使用 DuckDB 受管批次释放固定页。原开关不改变此行为，部署校验和 Worker 拒绝两种旧名。[批次保护](#worker-shuffle-check) |
| H05 | `worker_shuffle_local_read_enabled` | 开 | 已完成 | 同 Worker 合格输入可借用，关闭时同一 Worker 也经传输层下载。与 A16 的读取分区规划分开。[本地对照](#worker-shuffle-check) |
| H06 | `worker_shuffle_input_memory_bytes` | 256 MiB | 已完成 | 下载与广播可共用输入内存。0 禁止该层分配，仍允许本地借用和落盘。[输入预算](#worker-shuffle-check) |
| H07 | `worker_shuffle_input_staging_bytes` | 8 GiB | 已完成 | 输入暂存必须为正，优先完整预留，必要时按窗口读取。单块超限拒绝，清理失败继续持有额度。[输入预算](#worker-shuffle-check) |
| H08 | `worker_shuffle_output_memory_bytes` | 512 MiB | 已完成 | 已编码输出页独立计费。0 关闭受管输出，文件路径可按 H03 选择布局。内存不足可迁移到磁盘。[输出预算](#worker-shuffle-check) |
| H09 | `worker_shuffle_output_disk_bytes` | 8 GiB | 已完成 | 约束受管输出溢写。超过限额不能发布部分块。H08 为 0 时不创建此存储，非所有文件的总额度。[输出预算](#worker-shuffle-check) |
| H10 | `worker_broadcast_cache_bytes` | 256 MiB | 已完成 | 只限制接收端广播缓存的磁盘占用。0 仍可借用本地块及 H06 内存。与 Join 准入和 A14 无关。[缓存淘汰](#worker-shuffle-check) |
| H11 | `worker_shuffle_batch_fetch_enabled` | 开 | 已完成 | 同一批次中相邻、同源、同一回退状态的普通小块可成对拉取，合计至多 1 MiB 且须获得第二份许可。关闭改走单块请求。[批量拉取](#worker-shuffle-check) |

<a id="shuffle-count"></a>
**H02、A18 分区选择**　`20261220T172025Z-5baeb0c8` 的 spark_physical_preparation_rules（`bb454d8b169b`）验证默认值、拒绝零、AQE 关闭、合并单独关闭和同时开启。[SQLConf](../../modules/query/sql_configuration/src/internal/sql_conf_module.cpp)分别提供默认与初始数，[读会话](../../modules/query/integration/src/native_read_session.cpp)将两者传入分布要求。原生入口只设置前者。[原生查询](../../modules/query/integration/tests/native_read_planning_test.cpp)检查 1 与 4096，[内部配置](../../modules/query/execution/tests/physical_preparation_rules_test.cpp)比较 17 与 31。

<a id="worker-shuffle-check"></a>

**H03–H11 验收**　`20261220T182557Z-05bb47b3`，主程序 `5bceda946587`，布局测试 `48d048d7ba74`，双 Worker 网络测试 `19089251a909`，执行合同 `59651b35400b`。前轮 `20261220T181648Z-488c3d54`、`20261220T181937Z-fa9079fd`、`20261220T182022Z-ada629ae`、`20261220T182212Z-70132b2a` 分别补齐传输、写入、双桶清理与策略日志。当前配置以[配置参考](configuration.md#worker-shuffle-与缓存)为准。

- [文件布局](../../modules/cluster/worker/tests/shuffle_materialization_test.cpp)对照 8 / 128 桶、均匀或倾斜数据、两轮相反布局顺序及内部模式。逐桶核对行、摘要、文件数与位置。[发布清理](../../modules/cluster/worker/tests/publication_cleanup_test.cpp)在合并文件路径确认两桶容器存在，取消、发布冲突及第二端口写入失败均无部分结果。仅在本机验证，未测外部三机集群。
- [Shuffle Writer](../../modules/cluster/worker/src/duckdb_shuffle_writer.cpp) 向[原生写入器](../../modules/engine/executor/src/output_writer.cpp)标记分区 Shuffle。常规多桶强制缓冲，单桶不启用该缓冲，表写入保持原路径。`20261220T183545Z-33151cd0` 的[写入器测试](../../modules/cluster/worker/tests/shuffle_writer_unit_test.cpp)（`956717fd9c3b`）对 Hash、Range、RoundRobin 分别传入两种内部模式，六组均断言 `shuffle_writer_timing` 中桶数为 2、`buffered` 为 1。实验性 [native COPY 和 storage](../../modules/cluster/worker/src/fragment_execution.cpp) 可绕过此写入器，不在这项断言内。[内部写入测试](../../modules/cluster/worker/tests/execution_output_contracts.cpp)仍覆盖两种模式、尾批和失败。已核对 DuckDB 2.0.0 的 `extension/parquet/parquet_extension.cpp` 中 `ParquetWriteDesiredBatchSize`、`ParquetWritePrepareBatch`、`ParquetWriteFlushBatch` 及 `batched_write` 下行组与内存用例。保留现有批次和 spill 约束。`20261220T182949Z-0653a4b2` 的 [partitioned_output](../../modules/engine/executor/tests/partitioned_output_test.cpp)（`f4bdf2c15eb8`）验证 256 桶下的溢写、禁用溢写及取消。PG 和 AQE 文件丢失夹具仅指定文件输出与 direct 布局。
- [同机和跨进程](../../modules/cluster/worker/tests/native_fragment_network_test.cpp)核对 H05 开启同机零下载、关闭同机一次下载及含重复行、NULL 的完整结果。输入内存设 0 时走暂存，重复逻辑输入只下载一次。[暂存](../../modules/cluster/worker/tests/input_budget_test.cpp)覆盖单块超限、取消、清理重试和额度复用。
- [内存](../../modules/cluster/worker/tests/memory_budget_test.cpp)核对输出迁移、在途读者和 DuckDB 调低额度。[块存储](../../modules/cluster/worker/tests/execution_output_contracts.cpp)覆盖磁盘不足、禁止失败后封装、延迟删除与归还额度。
- [读取实现](../../modules/cluster/worker/src/shuffle_io.cpp)与[缓存合同](../../modules/cluster/worker/tests/execution_shuffle_contracts.cpp)核对广播命中、零磁盘本地借用、内存与磁盘淘汰及活动租约。[传输](../../modules/cluster/worker/tests/shuffle_batch_test.cpp)核对默认一次批量、关闭两次单块、非法值不发请求、旧对端回退、部分失败只重试尾块及取消后归还许可。

<a id="adaptive"></a>
## 5. AQE

A02–A04 为 `--query-aqe-rule` 名称。区分 [Native 候选](../../modules/query/adaptive/native/src/physical_candidates.cpp)的[选项](../../modules/query/compilation/include/lemo/compilation/adaptive_options.hpp)与 [Spark 查询配置](../../modules/query/integration/src/native_read_planning.cpp)的[内部默认](../../modules/query/sql_configuration/src/internal/sql_conf_module.cpp)。下表点号键省略 `spark.sql.adaptive.` 前缀。

[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 带 `shuffle_policy` 时只保留合并候选并读取该策略的大小，不能据此认定其他路径也关闭了动态广播或倾斜。Spark 侧另有[运行时广播判断](../../modules/query/catalyst/src/optimizer/join_selection_helper.cpp)、[倾斜判断](../../modules/query/execution/src/adaptive/optimize_skewed_join.cpp)和[自适应规则组装](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)。验证时标明实际执行路径，区分候选、选中和安装成功。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| A01 | `query_aqe_enabled` | 开 | 已完成 | [生产对照](#aqe-policy) 总开关关闭时不安装自适应修订，任务域不变。表写入单独限制。[Q64 分组证明修复及双组 99 条复验](adaptive-decisions.md#b01)。 |
| A02 | `coalesce` | 开，传入查询配置与 Native 选项 | 已完成 | [生产对照](#aqe-policy) 关闭时不合并读取任务，允许其他 AQE 修订。保留原始物化桶和覆盖校验。 |
| A03 | `broadcast` | 开，关闭时 Spark 运行时自动广播阈值设为 -1 | 已完成 | [首批验证](#first-check)固定初始禁用自动广播，对照运行时广播候选和实际安装。保留初始策略、稀疏侧降级和必要广播。 |
| A04 | `skew` | 开，同步设置 Spark skewJoin.enabled | 已完成 | [首批验证](#first-check)覆盖开关、候选拒绝、热点拆分、丢块恢复和结果。A21 独立。 |
| A05 | `non-equi-split` | 公开入口已删除 | 已完成 | [退役](#pair-retirement) 生产计划不能安装配对拆分，拒绝旧规则。原始配对与校验保留。 |
| A06 | `query_aqe_non_equi_target_pairs` | 公开入口已删除 | 已完成 | [退役](#pair-retirement) 拒绝长短两种旧拼写。内部候选仍用 1 亿行对作为目标，不作为生产建议值。 |
| A07 | `target_bytes / advisoryPartitionSizeInBytes` | 默认均为 64 MiB | 已完成 | [阈值对照](#aqe-thresholds) 生产读取策略从查询配置取得建议值，控制合并目标和倾斜拆分粒度。倾斜资格单独使用 A12、A13。 |
| A08 | `coalesce_min_bytes / coalescePartitions.minPartitionSize` | 默认均为 1 MiB | 已完成 | [内部验收](#aqe-internal) 目标下界，不保证每个实际分区都有这么大。空桶、尾段与相邻区间单独处理。 |
| A09 | `coalesce_parallelism` | 运行时按组分配，结构初值 1 | 已完成 | [内部验收](#aqe-internal) 按组字节占比分配并四舍五入，每组至少 1。总量为零时每组取原预算。来源为 R02。 |
| A10 | `coalescePartitions.parallelismFirst` | 开 | 已完成 | [内部验收](#aqe-internal) 开启用实际并行度，关闭以 1 为基准。两者仍受建议字节与最小目标约束。 |
| A11 | `broadcast_bytes / autoBroadcastJoinThreshold` | 生产默认 10 MiB，旧候选 1 MiB | 已完成 | [阈值对照](#aqe-thresholds) 生产查询冻结初始策略覆盖前的运行时阈值。保留旧候选内部值，不对外提供第二个开关。 |
| A12 | `skewJoin.skewedPartitionThresholdInBytes` | 生产 256 MiB，旧候选使用 A07 | 已完成 | [阈值对照](#aqe-thresholds) 生产倾斜下限独立于 A07。即使可拆，未严格超过下限仍不拆。 |
| A13 | `skew_factor / skewJoin.skewedPartitionFactor` | 均为 5 | 已完成 | [阈值对照](#aqe-thresholds) 生产取绝对下限与中位数乘倍数的较大值。等于倍数门槛不拆。 |
| A14 | `replication_bytes` | Native 256 MiB | 已完成 | [旧候选复制预算](#replication-budget) 广播计全部副本，配对拆分只计额外副本。按候选累计，等于上限允许，超限或溢出放弃候选。与生产 Spark Join 和 H10 分开。 |
| A15 | `nonEmptyPartitionRatioForBroadcastJoin` | 0.2 | 已完成 | [内部验收](#aqe-internal) 已发布统计且非空比例大于零、严格小于阈值才算稀疏。外连接和反连接区分保留侧，已有策略提示优先。 |
| A16 | `localShuffleReader.enabled` | 开 | 已完成 | [读取改写](#adaptive-reads) 内部 SQLConf。允许合格的 Shuffle Stage 和广播探测侧按 Map 范围读取。H05 独立控制 Worker 是否能借用本地块。 |
| A17 | `maxShuffledHashJoinLocalMapThreshold` | 0 | 已完成 | [内部验收](#aqe-internal) 建议值和每个分区均不超过门槛才建议 Shuffle Hash。零默认不命中常规正建议值。 |
| A18 | `coalescePartitions.initialPartitionNum` | 未设 | 已完成 | [分区选择](#shuffle-count) 只在 AQE 与合并同时开启时覆盖初始数。原生查询未写此项，继承 H02。 |
| A19 | `optimizer.excludedRules` | 未设 | 已完成 | [AQE 逻辑排除](#optimizer-controls) 保留内部使用。与 O17 独立，物理要求补齐不属于其批次。 |
| A20 | `forceOptimizeSkewedJoin` | 关 | 已完成 | [内部验收](#aqe-internal) 允许在必要时补 Exchange 再满足分布，简单成本评估也读取此值。不能绕过 A04 关闭。 |
| A21 | `optimizeSkewsInRebalancePartitions.enabled` | 开 | 已完成 | [Rebalance](#adaptive-reads) 内部 SQLConf，只处理两种 Rebalance 来源。按建议大小和 Map 输出边界拆分，保持独立于 A04。 |
| A22 | `rebalancePartitionsSmallPartitionFactor` | 0.2 | 已完成 | [内部验收](#aqe-internal) 内部 Rebalance 规则要求 0 < 因子 < 1，传给拆分函数，普通倾斜 Join 保持 A23 默认值。 |
| A23 | `small_partition_factor` | 内部常量 0.2 | 已完成 | [内部验收](#aqe-internal) 保留算法默认值，任一相邻段严格小于目标的 0.2 倍可合并，Rebalance 可由 A22 覆盖。 |
| A24 | `merged_partition_factor` | 内部常量 1.2 | 已完成 | [内部验收](#aqe-internal) 保留内部算法常量。相邻段总量严格小于目标的 1.2 倍可合并，等于时仍需检查 A23。 |
| A25 | `forceApply` | 关 | 已完成 | [内部验收](#aqe-internal) 无 Exchange 时也可请求控制器，不能绕过 AQE 关闭、逻辑关联或执行资格。 |
| A26 | `applyFinalStageShuffleOptimizations` | 开 | 已完成 | [内部验收](#aqe-internal) 关闭只跳过最终阶段的 Shuffle 读取规则。开启也须满足最终分布，非最终阶段独立。 |
| A27 | `customCostEvaluatorClass` | 未设 | 已完成 | [内部验收](#aqe-internal) 未指定时使用简单成本。原生会话不提供外部类加载，指定未知实现直接拒绝。 |

A03、A04 的[配置来源](../../modules/application/src/cluster.cpp)沿[查询准备](../../modules/query/integration/src/query_preparation.cpp)传到[查询级 SQLConf](../../modules/query/integration/src/native_read_planning.cpp)，重编译沿用同一份选项。已核对 [native_read_planning](../../modules/query/integration/tests/native_read_planning_test.cpp) 的四种组合，以及 [native_aqe_broadcast_demotion 和 native_aqe_projected_skew_join](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) 的计划和结果。

<a id="aqe-thresholds"></a>
**A07、A11–A14 路径区分**　`20261220T184145Z-13120efe`。生产[读取策略](../../modules/query/integration/src/rdd_graph/input_analysis.cpp)复制 SQLConf 的建议值。[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)拒绝同时带有 Join 区域的策略，使用策略建议值并关闭旧 Join 候选。双 Worker 的 [projected skew](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)（`a2ae7aa31d51`）检查区域为空，并验证修订和结果。旧候选的 1 MiB 广播门槛、64 MiB 倾斜下限和 256 MiB 复制预算不参与这次执行。

- [查询准备](../../modules/query/integration/tests/native_read_planning_test.cpp)（`b56a9e3ae432`）核对默认值、P03 设为 4096 字节和 A03 关闭。[广播选择](../../modules/query/catalyst/tests/join_selection_helper_test.cpp)（`db616099a82a`）对 20 / 5 MiB 等值内连接使用运行时统计，10 MiB 选右侧、改为 1 MiB 则两侧均不选。这里改变的是同一选择器的门槛，未运行旧候选。对照 Spark 4.0.1 [canBroadcastBySize](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala#L336)。
- [倾斜规则](../../modules/query/execution/tests/query_stage_test.cpp)（`0f8e02b8f41b`）使用模拟分桶统计 10、10、150 MiB，建议值 64 MiB。下限 256 MiB 时不读块大小。下限调为 64 MiB，倍数为 15 时仍不拆，倍数为 5 时只拆最后一桶的两个 75 MiB Map 块，读取分区从 3 增到 4。对照 Spark 4.0.1 [OptimizeSkewedJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L56) 和 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L766)。

<a id="replication-budget"></a>
**A14 内部预算**　[旧候选](../../modules/query/adaptive/native/src/physical_candidates.cpp)使用同一个[复制量计算](../../modules/query/adaptive/native/src/replication_cost.hpp)。广播按构建侧字节乘探测任务数。热点拆分和非等值配对按左侧字节乘右侧新增组数，加右侧字节乘左侧新增组数。保持 Spark 4.0.1 [左右分组全配对](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L166)，复制预算是 Lemo 的附加限制。零字节一侧不扣额度。累计前检查余量，无法以 uint64 表示时拒绝候选并省略该估值，避免抛出溢出异常或发布截断值。物化证据异常仍报错。

`20261220T184753Z-73470a7f` 的 [native_adaptive_api](../../modules/query/adaptive/native/tests/api_fixture.cpp)（`ea59b5889827`）直接验证默认 256 MiB、零预算、双侧分组、跨桶 25 + 10 字节在预算 34 拒绝而 35 接受，以及乘法、双侧相加和跨桶累加溢出。dataset、typed_execution 与模块边界通过。验证限于候选的预算判断，不声称旧候选在生产查询中安装过。

[Native 合并目标](../../modules/query/adaptive/native/src/coalesce_sizing.cpp)按组计算 `max(最小值, min(建议值, 向上取整(组字节数 / 组并行度)))`。对照实验应同时记录这三项输入和最终读取任务数。[拆分常量](../../modules/query/execution/include/lemo/execution/adaptive/shuffle_partitions_util.hpp)只说明算法默认值。

<a id="aqe-policy"></a>
**A01、A02 生产对照**　[PG 组合查询](../../scripts/pg_spark_aqe_composition.py)强制初始 Shuffle，比较结果、实际选中任务和 `adaptive_source_revision`。开启组 `20261220T172025Z-5baeb0c8` 出现读取任务减少。关闭 AQE 及只关闭合并两组 `20261220T172736Z-2585aaf3`（主程序 `1193e30435ac`）分别验证无修订与不减任务，另有 native_aqe_read_occurrences 开关对照。[查询准备](../../modules/query/integration/src/query_preparation.cpp)对写表关闭读取路径的 AQE 与合并。

<a id="adaptive-reads"></a>
**A16、A21 读取规则**　沿用 `20261220T173309Z-ce6311ad` 的 [QueryStage](../../modules/query/execution/tests/query_stage_test.cpp) 两项具名测试，`OptimizeShuffleWithLocalRead` 和 `OptimizeSkewInRebalancePartitions` 均覆盖关闭短路及来源限制。最终阶段还服从[阶段总开关](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)。

- A16 的[本地读取规则](../../modules/query/execution/src/adaptive/optimize_shuffle_with_local_read.cpp)只改写合格的读取范围。`20261220T182557Z-05bb47b3` 的 [native_range_shuffle_execution](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)（`6b3e2fcf57b4`）使用 3 或 5 个 Map、4 个桶对照普通 Shuffle 与 MapRange，检查输入完整性、丢块和取消。`20261220T182949Z-0653a4b2` 的 [native_aqe_projected_broadcast_probe](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) 验证广播转换后保留 Project、完整构建侧和本地探测侧。能否省去网络下载仍取决于实际位置和 [H05](#worker-shuffle-check)。
- A21 的[拆分规则](../../modules/query/execution/src/adaptive/optimize_skew_in_rebalance_partitions.cpp)要求桶大于建议值且实际有可拆分的 Map 边界。无统计、持平或不可拆分保留原 Stage。`20261220T183240Z-c38f95da` 的[物化 CTE 用例](../../modules/query/catalyst/tests/replace_cte_ref_with_repartition_test.cpp)（`f94fd54fc1a3`）验证符合条件的整数 Union 经[常规替换](../../modules/query/catalyst/src/optimizer/replace_cte_ref_with_repartition.cpp)和[物理规划](../../modules/query/execution/src/spark_strategies.cpp)产生 `REBALANCE_PARTITIONS_BY_NONE`。`20261220T182949Z-0653a4b2` 的 native_aqe_rebalance_rectangles（`1005ba9a3dd6`）通过测试规则构造 Rebalance，关闭时为 4 个 Shuffle 读取任务，开启时为 6 个 MapRange 任务。来源证明和实际拆分分开验证，未证明普通 PG CTE 必然触发拆分，也未增加 PG Hint 入口。

<a id="aqe-internal"></a>
**AQE 内部验收**　`20261220T173309Z-ce6311ad` 在本地验证以下范围。SQLConf 与内部算法没有新增外部入口。规则夹具使用受控统计，不能据此推断生产查询的命中率。

- A08–A10 见[组预算](../../modules/query/adaptive/native/src/coalesce_sizing.cpp)、[读取策略](../../modules/query/integration/src/rdd_graph/input_analysis.cpp)和[合并规则](../../modules/query/execution/src/adaptive/coalesce_shuffle_partitions.cpp)。[dataset](../../modules/query/runtime/master/tests/dataset_test.cpp)（`f9c8c1881cdb`）对照 90∶10 分配 16 得 14 和 2，覆盖空组、溢出、最小尾段、上下界。并行度供给见 R02。测试模式另将最小值限制为建议值的五分之一。
- [sql_conf](../../modules/foundation/configuration/tests/sql_conf_test.cpp)（`7c3e074fd368`）与 [spark_query_stage](../../modules/query/execution/tests/query_stage_test.cpp)（`0ebb96ca2cf4`）核对默认与覆盖。DynamicJoinSelection 检查[稀疏判定和本地哈希表门槛](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)，包括空统计、比例相等、64 与 63、单个超限分区。OptimizeSkewedJoin 检查[强制补充 Exchange](../../modules/query/execution/src/adaptive/optimize_skewed_join.cpp)。OptimizeSkewInRebalancePartitions 覆盖 [A22](../../modules/query/execution/src/adaptive/optimize_skew_in_rebalance_partitions.cpp) 的 0.2、0.5 和非法值，未证明 PG 可产生 Rebalance。
- A23、A24 对照 Spark 4.0.1 [ShufflePartitionsUtil](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala) 和 [Suite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/ShufflePartitionsUtilSuite.scala)。[拆分测试](../../modules/query/execution/tests/shuffle_partitions_util_test.cpp)（`87b740b386fb`）在目标 100 时分别检查 100+20 保持、99+20 合并和 101+19 双向合并。
- A25–A27 由 AdaptiveInsertionAndHelpers、AqeShuffleCoalescing、OptimizeShuffleWithLocalRead 和 AdaptiveAssemblyDependencies 验证[插入条件](../../modules/query/execution/src/adaptive/insert_adaptive_spark_plan.cpp)、[最终阶段](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)和[会话成本接口](../../modules/query/execution/src/query_execution.cpp)。只有测试会话提供自定义实现。

<a id="pair-retirement"></a>
**A05、A06 退役依据**　`20261220T172736Z-2585aaf3` 的 [CLI](../../modules/application/tests/cli_admission_test.cpp)、lemo_identity、native_physical_contract、compilation_contracts_api 和 native_adaptive_api 通过。[旧物理编译](../../modules/query/lowering/physical/src/adaptive_compilation.cpp)可以为 format 53 配对片段生成端口，只有[合同测试](../../modules/query/lowering/physical/tests/adaptive_compilation_test.cpp)调用此入口。[生产降级](../../modules/query/integration/src/rdd_graph/attachments.cpp)只附加 Shuffle 读取策略，[结果动作](../../modules/query/integration/src/native_adaptive_result_action.cpp)补充物化观察器。[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)要求该策略下 Join 重规划区域为空，明确关闭内部非等值拆分。[候选算法](../../modules/query/adaptive/native/src/physical_candidates.cpp)保留，不宣称生产执行过拆分。

<a id="resource"></a>
## 6. 调度与资源

见[调度选项](../../modules/query/runtime/master/include/lemo/master/scheduling.hpp)、[容量统计](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)、[Worker 配置](../../modules/cluster/worker/src/worker.cpp)与[进程准入](../../modules/cluster/worker/src/memory_admission.hpp)。超时、重试和资源保护不随优化开关关闭。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| R01 | `worker_slots` | 2，范围 1–64 | 已完成 | [接纳对照](#worker-budget) 限制并发接纳的 Task，已有连接保持独立。只改槽位不拆分实例内存或线程，不等待现有任务排空。 |
| R02 | `default_parallelism` | [存活且可调度 Worker 槽位之和](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)，最小 1，最大 UINT32_MAX | 已完成 | [首批验证](#first-check)覆盖空集、繁忙槽、死亡及不可调度成员、溢出饱和。保持内部计算。 |
| R03 | `worker_process_memory_bytes` | 可选，Linux 结合可见 cgroup 上限取小 | 已完成 | [进程准入](#worker-budget) 仅有一项时用该项，两项都有时取小，两项均缺失时禁用。显式 0 拒绝。只控制新接纳，不终止已运行的任务。 |
| R04 | `--task-execution-timeout-ms` | 60000 | 已完成 | [期限与清理](#scheduler-check) 确认提交后开始计时，0 关闭固定执行期限。远端结果首次保留和每次读取的 RPC 期限独立固定为 60000 ms。 |
| R05 | `--task-admission-timeout-ms` | 60000 | 已完成 | [调度对照](#scheduler-check) 容量等待与派发接纳使用独立期限。0 关闭固定期限，执行超时仍可生效。保留取消和回收保护。 |
| R06 | `rpc_timeout_ms` | 内部 500 ms | 已完成 | [调度对照](#scheduler-check) 1–60000 ms。控制提交、状态、退役和关闭。部分元信息与续租请求至少 3000 ms，不代表查询总耗时。 |
| R07 | `max_attempts` | 内部 3 | 已完成 | [调度对照](#scheduler-check) 1–1000，包含首次尝试。执行器丢失可重试，确定的执行失败和非法结果直接失败，FetchFailed 交给 Stage 恢复。 |
| R08 | `max_consecutive_stage_attempts` | 内部 3 | 已完成 | [调度对照](#scheduler-check) 1–INT32_MAX。按失败 Stage 轮次计数，成功后清空，达到上限不再为该失败修复父阶段。 |
| R09 | `max_stage_attempts` | 内部 INT32_MAX | 已完成 | [调度对照](#scheduler-check) 1–INT32_MAX。生效上限取 R08 与 R09 的较大值。成功后的结果丢失重算仍计入总次数。 |
| R10 | `--query-result-retain-concurrency` | 4，范围 1–4 | 已完成 | [调度对照](#scheduler-check) 远端结果发布前的保留与续租窗口。同一所有者至多一个在途请求，设为 1 时全局串行。独立于 Task 并行度。 |

<a id="scheduler-check"></a>
**R04–R10 验收**　`20261220T185534Z-27f13718` 的[命令行测试](../../modules/application/tests/cli_admission_test.cpp)（`ac877d6fc614`）对照 0、3600000 和越界期限，保留并发对照 0、1、4、5。合法值通过解析，测试在缺少注册源时停止。

- [任务管理](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)在确认提交后启动执行计时。仅在开启成功元信息交接、Worker 支持协议 1 且调度器在截止前处理成功通知时，等待元信息才不再受 Task 执行期限限制。该分支为源码核对，以下超时用例未覆盖。两项期限都非零时还参与 Stage 总期限估算。关闭固定期限仍保留回收和网络超时。[状态用例](../../modules/query/runtime/master/tests/control_test.cpp)与[事件用例](../../modules/query/runtime/master/tests/scheduler_event_contracts.cpp)在 `20261220T190739Z-cb6efde2`（master_control_test `3514bcfeca31`）通过。覆盖分别超时、分别关闭、同时关闭、无容量零派发、超时取消一次、晚到通知不读取结果、未确认时不释放预留以及按原注册关闭。
- [协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)首次创建调度器且开启跟踪时，在 `scheduling_policy` 中分别记录 `task_execution_timeout_ms` 和 `remote_result_rpc_timeout_ms`。首次保留和[游标每次读取](../../modules/query/runtime/master/src/query/query_service.cpp)共用[内部期限](../../modules/query/runtime/master/src/query/result_retention.hpp) 60000 ms。R04 可独立关闭或延长，结果租约、续租、取消、重试和游标关闭期限不变。
- 设计参照 Spark 4.0.1 的 [RpcTimeout](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rpc/RpcTimeout.scala) 与 [RpcEnvSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rpc/RpcEnvSuite.scala#L151) 按调用设置期限。Lemo 使用现有 gRPC 客户端，沿用默认 60 秒，不新增参数。此前 `20261220T192343Z-cde6f2b2` 和 `20261220T192808Z-73c5bfbe` 复现 R04 为 0 时首次保留缩到 3 秒、为 120 秒时首次保留和读取均随之延长。
- `20261221T023309Z-c3c8ae04`（主程序 `5172a10c37e0`，PG 模块 `505265523634`，master_control_test `b4d8c04e83a9`）12 个入口、35 个用例通过，覆盖独立期限、调度日志、取消、结果保留、读取丢失恢复及模块边界。
  - [发布前期限对照](../../modules/query/runtime/master/tests/result_prepublication_contracts.cpp) 在模拟 Worker 检查 gRPC 截止时间。R04 设为 0、60000、120000 ms，首次保留均为 60000 ms，默认 R06 下续租均为 3000 ms，租约均为 3600000 ms。断言计入固定版 [gRPC 的向上取整](https://github.com/grpc/grpc/blob/f5ffb68d8a2fd603dff16287e90a4ac571e1fec6/src/core/lib/transport/timeout_encoding.cc#L159-L175)。
  - [PG 读取期限对照](../../scripts/test_pg_resident_catalog.py) 的 `pg_catalog_result_deadlines` 分别使用默认值、0 和 120000 ms。按 PG 请求编号找到 `result_cursor_opened`，远端游标 `remote_result_read_timeout_ms` 均为 60000。按 trace ID 匹配 Worker 成功的 `ReadResult`，结果含 NULL 和中文。该组验证读取客户端配置和实际请求，未模拟网络超时或测量读取服务端截止时间。
- `20261220T190056Z-a15de11e`（master_control_test `d4d71b765916`）核对调度日志、生效 Stage 上限、非法预算及实际 SubmitTask 请求的 5000 ms 截止时间。[网络后端](../../modules/query/runtime/master/src/scheduling/scheduler_backend.cpp)与[客户端](../../modules/cluster/worker/src/client.cpp)还将 R06 用于状态、取消和关闭。定义复用的提交还受剩余时限约束。未逐 RPC 注入网络超时。
- `20261220T185534Z-27f13718` 的 [Task 重试](../../modules/query/runtime/master/tests/scheduler_lifecycle_test.cpp)（`5252d369b19f`）用预算 2 检查首败后成功、两次丢失耗尽、永久错误无重试和 FetchFailed 分流。[Stage 预算](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp)（`33a5acdb743c`）与 [DAG 恢复](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)对照连续失败、成功清零、总预算耗尽与下限。对照 Spark 4.0.1 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L232)、[连续失败测试](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1206)、[TaskSetManager](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala#L999)与[失败计数测试](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala#L480)。保留分层预算，具体可重试类别按 Lemo 的失败分类。
- 同轮[窗口测试](../../modules/query/runtime/master/tests/result_retention_contract_test.cpp)验证首次失败后停止新增请求。`20261220T190615Z-6a6e40d8` 的[发布前对照](../../modules/query/runtime/master/tests/result_prepublication_contracts.cpp)（`6ddc62bc8770`）用四个本地模拟 Worker 和 16 份结果元信息，检查保留与续租峰值均为 1、2、3、4，同一所有者互斥，结束时无在途请求。未传输结果载荷。

<a id="engine"></a>
## 7. DuckDB 执行引擎

见[资源设置](configuration.md#worker-资源)、[引擎实例配置与更新](../../modules/engine/executor/src/executor.cpp)和[单机执行边界](../design/README.md#single-engine-execution-boundary)。Worker 为共享实例提供预算，局部计算、状态和溢写由 DuckDB 管理。

| 编号 | 参数或规则 | 当前依据 | 评价 | 判断与验收要点 |
|---|---|---|---|---|
| E01 | `worker_resource_mode` | shared | 已完成 | [实例对照](#worker-budget) 只接受 shared。一个 Worker 一个实例，每个 Task 一条独立连接。保留显式模式校验，拒绝 fixed。 |
| E02 | `worker_engine_threads` | 4 | 已完成 | [实例对照](#worker-budget) 线程数属于实例。修改线程数须先排空 Task，其他连接能读到更新后的引擎设置。 |
| E03 | `worker_engine_memory_bytes` | 512000000 字节 | 已完成 | [下调对照](#worker-budget) 实例共享的缓冲池预算。下调失败保留原值，进程 RSS 准入另见 R03。 |
| E04 | `worker_engine_max_temp_bytes` | 未设沿用内核默认 | 已完成 | [溢写对照](#worker-budget) 整个实例共用。未配置时保留 DuckDB 默认值，显式 0 禁止溢写。额度耗尽时查询失败并释放已占空间。 |
| E05 | `worker_engine_process_partial_enabled` | 0 | 已完成 | [分段调度](#worker-budget) 设置 DuckDB 实例的 scheduler_process_partial，允许未完成的局部任务重新排队。不能改变 Master 槽位、Stage 调度或强制抢占。 |

<a id="worker-budget"></a>
**R01、R03、E01–E05 验收**　`20261220T185027Z-636d26a4` 与 `20261220T185534Z-27f13718`。在本机运行，Worker 进程测试使用专用夹具。启动时开启跟踪可查看 [worker_resource_policy](../../modules/cluster/worker/src/server.cpp)，含生效版本、实例预算和进程准入限额。后续变更以[资源状态中的 effective 配置](../guides/deployment/worker.md)为准。

- [Worker 主机](../../modules/cluster/worker/tests/host_contract_test.cpp)（`8ca75f9af848`）核对默认值、槽位边界、无效模式、跨连接实例身份、临时表隔离和启动日志。未设临时空间时只记录未配置标记，显式 0 同时记录数值。[并发对照](../../scripts/test_worker_resources.py)（测试结束后对本地 worker_server_fixture 单独计算 SHA-256 前缀 `803581c8e0d1`）验证两槽并发、取消隔离、排空、更新到三槽并发、不同环境重启后恢复生效配置和 OOM 后复用。
- [内存准入](../../modules/cluster/worker/tests/memory_budget_test.cpp)（`32d4e7d9d117`）核对显式和探测值的组合、cgroup v1/v2 挂载及祖先限制。RSS 达到约 90% 暂停，回落至约 80% 恢复，接纳时额外检查实例内存预算八分之一的余量。已设限时未知 RSS 暂停。覆盖[极值及恢复](../../modules/cluster/worker/tests/memory_admission_test.cpp)，Linux 文件解析使用临时目录，未在实际 Linux 容器内验证。
- [执行器测试](../../modules/engine/executor/tests/engine_output_contract_test.cpp)（`750bf30a33e4`）禁用溢写，保留百万行数据，内存从 64 MiB 降至 1 MiB 失败。检查 Lemo 资源记录、DuckDB 的 current_setting 和 pragma_database_size() 均保持 64 MiB，行数完整，随后调至 32 MiB 成功。另以 256 KiB 临时空间触发写盘失败，未留下目标表，临时字节归零。[分区写入](../../modules/engine/executor/tests/partitioned_output_test.cpp)（`67c25db2bb1f`）验证实际溢写、禁止溢写和取消后的释放。
- 同一实例两条连接读取分段调度关闭、开启、再关闭及线程数，核对求和结果。源码对照 DuckDB 2.0.0 的 `TaskScheduler::TryDequeueAndProcessTask`、`Executor`、`MaxMemorySetting::SetGlobal`、`BufferPool::SetLimit` 与 `MaxTempDirectorySizeSetting`，以及上游 `test_scheduler_fairness.cpp`、`evict_unpinned_without_temp_directory.test` 和 `max_swap_space_error.test`。沿用引擎的重新排队和内存回退机制。未运行上游测试，未衡量公平性或吞吐收益。

<a id="changes"></a>
## 参数增删改建议

以下是设计取舍，尚未新增 CLI、GUC 或运行时协议。决定后将结果和证据归回对应行，撤下已解决的建议。

| 关联项 | 建议 | 决策依据 |
|---|---|---|
| H01、H02、S03 | 评估新增扫描并行度覆盖，未指定时沿用现有查询预算 | 固定扫描切片数和文件集合后，单独改变 Shuffle 桶数 |
| 全部 | 记录配置来源、请求值、生效值、决策路径、选择或拒绝原因 | 复用已有 Coordinator 日志，先补缺失字段。优先验证能否解释一次开关对照 |
