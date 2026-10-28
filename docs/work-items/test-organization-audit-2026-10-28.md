# 测试组织与耗时审计（2026-10-28）

## 范围与制品

基线 `3e55c3745ba3f1b7a7d158302f451105ad27acf8`，检查主构建的测试定义、现有 build 注册、三份历史成功回归日志及测试准备代码。此次仅修改文档；未改变测试注册、断言、并发、等待、数据规模或依赖，未运行引擎测试。工作区已有 `.DS_Store` 保留。

原始注册快照、逐项计时、日志摘要和补丁摘要见 [audit.json](../../runs/test-organization-audit-20261028/audit.json) 与 [registration.json](../../runs/test-organization-audit-20261028/registration.json)。当前选择规则由[测试规则](../testing/README.md)维护，本文保存本次事实和后续候选，不另立规则。

## 注册与环境差异

以下保留审计时的 74 项快照；后续已完成新 PG 环境与 105 项注册修复，见[修复记录](test-environment-repair-2026-10-28.md)。后续专项通过不改写本次历史快照。

| 层级 | 当前源码分类清单 | 现有 build 注册 |
|---|---:|---:|
| core | 28 | 28 |
| integration | 63 | 32 |
| system | 14 | 14 |
| 合计 | 105 | 74 |

105 是源码分类清单数量，不是新配置后已确认的注册数；可选依赖仍决定最终注册。现有 build/CTestTestfile.cmake 时间为 10 月 26 日，当前 CMakeLists.txt 为 10 月 28 日。缺少的 31 个入口与已注册 pg_lag_lead 位于同一 CSPARK_S3_TEST_PYTHON 条件内，未发现对这 31 项单独关闭的条件；静态证据表明现有生成注册落后于源码。

缺失入口：`pg_aggregate_demand`、`pg_boolean_exists`、`pg_calendar_expression`、`pg_calendar_range`、`pg_cast_boundary`、`pg_comparison_exists`、`pg_compound_exists`、`pg_correlated_subquery`、`pg_count_domains`、`pg_deferred_scalar`、`pg_exists_subquery`、`pg_expression_exists`、`pg_extension_assessment`、`pg_floating_range`、`pg_fractional_ranking`、`pg_instant_range`、`pg_integer_series`、`pg_lazy_offset`、`pg_literal_values`、`pg_ntile`、`pg_quantified_subquery`、`pg_range_offsets`、`pg_regr_demand`、`pg_scalar_consumers`、`pg_sql_udf`、`pg_time_range`、`pg_values_subqueries`、`pg_window_frames`、`pg_window_initialization`、`pg_window_prefix`、`pg_window_values`。

另外，build/CMakeCache.txt 指向 `.deps/pg-function-acl`；该安装 portal-build.json 的 patch_sha256 与当前 Portal 补丁 SHA-256 不同。cmake/Frontend.cmake 明确要求一致，因此使用该缓存依赖重新配置会触发前置拒绝。此次未尝试重配或覆盖安装。不能以旧 build 的 74 项预览作为当前源码完整注册，也不能以现有二进制作为本次重新构建制品。

后续验收前应按 frontend 部署/bootstrap 指引在新目录准备与当前补丁一致的 PG（或验证已有匹配安装），保留旧安装；检查 Python、metadata、Hudi/oracle 和扩展后，在验收构建中显式选择匹配依赖并重新配置、构建，比较注册、命令和标签。可选依赖缺失要逐项说明，不能单用总数判断完整性。此项为准备步骤，本次未实施。

## 历史耗时与覆盖边界

采用三份完整成功的 68 项主构建日志：

- [scalar-functions](../../runs/scalar-functions-validation/main-ctest.log)
- [relational-scopes](../../runs/relational-scopes-validation/main-ctest.log)
- [framework-main](../../runs/framework-main-integration/ctest-full.log)

| 层级 | 历史入口数 | 标签累计时间范围 |
|---|---:|---:|
| core | 28 | 48.45～84.81 秒 |
| integration | 26 | 317.81～433.45 秒 |
| system | 14 | 313.43～354.22 秒 |
| 全部 | 68 | 墙钟 729.20～832.00 秒 |

均不含构建/bootstrap；标签时间是 sec*proc，不能在并行运行时直接视为墙钟。本组累计时间与串行整批墙钟相近。入口数不等于 UT 断言或 SQL 条数；当前 63 个 integration 的完整耗时未知，不能将旧 68 项时间线性外推为 105 项。

三份日志中平均最慢的十个入口（表中为各自最小/最大时间）：

| 入口 | 秒 |
|---|---:|
| `hudi_cow` | 112.22～126.27 |
| `pg_resident` | 61.08～171.94 |
| `hudi_distributed` | 54.62～63.05 |
| `network_cluster` | 35.50～44.78 |
| `internal_tables` | 37.96～40.92 |
| `s3_table_write` | 34.55～37.17 |
| `pg_internal` | 25.77～29.08 |
| `metadata_loop` | 23.72～26.41 |
| `hdfs_bridge` | 19.83～21.07 |
| `cluster_service` | 17.96～22.68 |

失败/超时单独保留：[Shuffle 集成](../../runs/shuffle-main-integration/ctest-full.log) 62/68，2336.60 秒，含三项超时及三项失败；不能当作成功基线或在本次未经诊断就归类为环境故障。CTestCostData 混合不同轮次、失败和过时入口，本次未将其用于正常耗时估算。

## 分层及选择审计

层级分类完整性有 CMake 检查，但不保证行为覆盖或注册新鲜度。core/integration/system 同时表达成本与 fixture 性质，非严格单元/集成/端到端层级。模块标签覆盖面较粗，SQL 专项同时标多个模块；选择时必须结合真实行为。测试规则后半部分有具体语义专项及历史批次范围，不能把历史“本批仅运行”解读为永久排除规则。

测试规则入口已增加行为选择表、执行前检查及层级边界说明；没有改变原有验收要求。精确 SQL/窗口需求边界仍按原专项说明选择，避免复制整套矩阵。

## 提速候选及优先顺序

1. **准确选择集合、保存注册快照**：开发阶段只跑行为相关入口，最终验收一次完整所需集合。收益是减少无关执行；不减少相关故障场景。这次发现注册过时说明该预检应先于计时。
2. **resident 专项准备分段计时**：scripts/test_pg_resident.py 在进入多种专项分支前生成通用 Parquet/TPC-DS fixture，启动 master/Worker 并 init/start PG；每个独立 CTest 入口重复自己的准备。候选是按场景裁剪不需要的准备，或在严格重置前提下批量共享只读/服务准备；必须保留映射、权限、会话隔离及停止 PG 后的恢复断言。目前只有源码证据，缺少准备/执行/校验分段计时，不承诺节省比例。
3. **优先分析 Hudi 与 pg_resident**：历史 hudi_cow 为 112～126 秒、hudi_distributed 为 55～63 秒；pg_resident 为 61～172 秒且波动明显。应先区分 Java 启动、oracle、提交/恢复和计算时间，判断是否重复初始化；不能仅凭总时长缩减等待或测试内容。
4. **继续利用已有网络拆分和私有 Planner 复用**：network_cluster 已有 TIMING，网络恢复已独立注册；frontend/扫描 wrapper 已复用 Planner。避免重复实施既有优化，或把恢复专项并回大入口以牺牲聚焦能力。
5. **并行作为后续独立评估**：现有注册有 6 项 RUN_SERIAL，无 RESOURCE_LOCK。resident 使用私有临时目录/socket，固定 PG 端口本身不证明冲突（部分禁用 TCP）；仍须核对所有入口端口、共享安装写入、路径、线程/内存、Java 与故障注入。当前规则保留串行，不修改 -j、RUN_SERIAL 或资源声明。

所有候选均未实施、未计量收益。下一项最小实现建议是仅加入 resident 准备/执行/校验分段计时，先获得成本分解，再决定是否复用 fixture；这不代表本次已经授权或完成后续实现。

## 本次验证与状态

完成源码分类、注册差集、历史日志 68 项完整性与逐项耗时提取；文档相对链接与 git diff 检查结果见本次交付说明。未运行 CTest 测试体、未构建或修改环境，未把历史成功记录合并成当前通过声明。未提交、未 push。
