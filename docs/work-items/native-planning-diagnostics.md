# 原生规划诊断、显式路径边界与只规划 Explain

日期：2026-10-29。基线是当前工作树：`013b339` 后已有未提交的 Join 分布复用改动；
本批保留该制品，不混淆前后两阶段的验证结果。当前契约见
[frontend](../design/frontend.md#原生规划诊断与-explain)、
[Explain RPC](../reference/protocols/frontend-master.md#只规划解释-v1)和[使用指南](../guides/sql.md#原生路径的选择与诊断)。

## 范围与调用链核对

目标是为已有原生入口补齐拒绝阶段、路径选择边界和真实 Stage Explain，保持默认开关关闭。
没有新增算子、分布策略、调度状态、恢复权威、自动能力路由或运行后跨路径重执行。

实际链路核对：`resident.c` 在 analyze 阶段按 GUC 选择原生准备或旧 Query 转换；
`plan_adapter.c` 的原生入口直接交接 Query 值，缓存保存路线标记；`cli/cluster.cpp` 固定来源后
按标记选择原生编译；`native_planning/query.cpp` 构造 DuckDB Parsed 节点、绑定并切分 Stage。
这些位置没有等价的自动回退合同，不能在后段 catch 任意错误后调用旧规划器。
本批保持 `on` 强制原生、`off` 显式旧路径，缓存计划在执行时不因 GUC 变化重解释。
权限错误、固定来源漂移和任务执行错误不会成为跨路径重提的理由。

原 PG 普通 Explain 仅适配、展示 Portal 引擎，未向 master 规划，不能据此描述真实 Stage。
本批新增 `explain_plan`，复用 resolver 的身份授权、固定来源和编译，再返回 `describe_plan()`。
请求没有 Query 身份，不入队、不联系 Worker、不调用 write resolver、不生成计算结果。
响应明确区分 planning_path、fallback 禁用和 Worker 能力尚未检查，避免将规划成功当成可执行性保证。
PG 通过异步 C ABI 等待，使用 PG Explain 文本属性呈现；取消/错误清理继续沿现有 PG/RPC 生命周期。
Analyze 也展示当前参数的初始规划，再经正常 PortalRun 执行一次；所示计划不冒充 AQE 最终运行计划。
原生 Stage 的 required_task_protocol 仅表示片段最低版本要求，不探测 Worker 库存。
CLI `--native-query` 根据原生标记选择同一编译器，不重新解析 SQL。

## 诊断边界

PG 原生前端在 `frontend` 阶段使用稳定拒绝代码：statement/window/set_function/subquery/set_operation、
grouping_sets/distinct/order/limit/security/from/join/source_count 均带 `unsupported_` 前缀；
另有 `unsupported_parameter`、`unsupported_aggregate` 和 `numeric_output_typmod`。
这些代码表示具体拒绝条件；权限检查仍保留 PG 原错误。master 对已明确的
`std::invalid_argument` 使用 `NativeQueryPlanningError`，保留 phase、code 和原始 reason。
阶段为 query_validation、source_binding、expression_adapter、native_binding、distributed_planning；
来源缺失、Schema/快照漂移与来源实现不支持分别标识。这个类型不携带可回退或可重试授权。

未知 DuckDB/系统异常保留原类型，不按错误消息猜测类别。PG 原生权限 SQLSTATE 保持原样；
Explain RPC 使用既有错误信封，显式 ClusterQueryError 保持状态码，已知拒绝为 0A000、
内存分配失败为 53200，其余标准异常为 XX000，文本最多 4096 字节。
计划拒绝不会被 frontend Explain handle 误报为网络失败。执行路径的恢复与失败处理未改变。

## 固定上游源码与差异

实际只读检查的 PostgreSQL 为本地固定 **17.4**，来源
`.deps/pg-test-20261028-91a68f1e/postgresql-17.4/`；`portal-build.json` 登记发行归档 SHA-256
`c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7`，
Portal 补丁 SHA-256 `91a68f1e30f181c9ed79daed43070490e97a7814e06442fb98b35b10529a387b`、ABI 2。
本批读取元信息与下列片段，未再次独立计算整个安装目录摘要。

- `src/backend/commands/explain.c::ExplainOnePlan`：本项目既有 externalExecution hook
  在创建 PG QueryDesc/Executor 前交给 Portal engine；非外部 Explain 按 analyze 区分执行选项。
- 同文件 `ExplainOnePlan` 的 Query `ExplainOpenGroup` / `ExplainCloseGroup`：外部 hook 在标准
  Query 分组创建前返回，因此 Portal Explain 必须自行成对输出分组，保证 JSON/XML/YAML 结构。
- `src/include/utils/elog.h` 的 `PG_TRY` / `PG_FINALLY` / `PG_END_TRY`：宏保存并恢复
  error_context_stack；新增回调必须在 PG_TRY 内安装，避免正常返回后恢复为栈上的失效回调。
- 同文件 `ExplainPropertyText` / `ExplainProperty`：按 TEXT/XML/JSON/YAML 规则编码文本属性，
  原生 Stage 描述通过现有格式化接口输出，不手拼 JSON/XML。
- `src/test/regress/sql/explain.sql`：TEXT/ANALYZE 及 JSON 结果的过滤和有效 JSON 检查，
  用作输出格式场景依据；未运行上游回归。

采用现有 PG 外部 Explain 分派和属性编码，远程规划仍由 C++ master 承担；没有调用业务 PG Executor。
本批实现核对实际读取固定 DuckDB **2.0.0** 归档 `.deps/duckdb/v2.0.0-source.tar.gz`
中的下列片段（路径相对 `duckdb-2.0.0/`）：

- `src/planner/planner.cpp::Planner::CreatePlan(SQLStatement&)`：按 ErrorData.Type 处理
  PARAMETER_NOT_RESOLVED，其他异常重新抛出/交扩展；`Planner::VerifyPlan` 只容许
  NOT_IMPLEMENTED；也核对 `Planner::Optimize` 的调用位置。
- `src/main/client_context.cpp::CreatePreparedStatementInternal`：规划 rebind 仅在注册 state
  显式请求时进行，否则重新抛出；`ClientContext::BindStatement` 区分可恢复绑定错误与 database-fatal。
- `src/common/exception.cpp::ExceptionTypeToString` 与 `NotImplementedException`：使用显式
  异常类型，不通过错误消息猜测 unsupported。
- `test/api/test_bind_statement.cpp`：结果/参数 Schema、不中断 live streaming result、失败后
  enclosing transaction 仍可使用，以及 autocommit 错误隔离用例。
- `test/sql/aggregate/group/test_group_by.test`：未分组且非 aggregate 列、nested aggregate 的拒绝用例。

另核对 `ClientContext::RunFunctionInTransactionInternal` 与 `src/common/error_data.cpp::ErrorData::Throw`：
事务包装器重抛通用 Exception，并在 ErrorData 中保留 BINDER 等结构化类别；测试按该类别验证，
不要求保留 BinderException 的 C++ 动态类型。
采用阶段诊断和明确错误分类；cspark 没有复制上游自动 rebind 或新增 fallback。
未运行 DuckDB 上游测试，未审计完整异常、事务恢复和全部规划规则；未检查类别不宣称已经归类。
本批没有迁移新的 Spark 调度、恢复或分布优化机制。

## 验证与交付

开发期间集中完成后由统一 runner 做首轮范围匹配验证，失败后只复验受影响项。已覆盖：

- Join、分组、全局聚合、HAVING 的真实 Stage/Exchange Explain，以及分布复用的原因；
- 原生前端拒绝原因、参数/聚合资格及 master 来源错误的 phase/code；
- 无 Worker 时只规划成功、resolver 授权失败、畸形请求拒绝、无 Query/调度副作用；
- cached native 计划关闭 GUC 后仍按原生载荷解释；权限与执行失败不触发旧路线重提；
- 普通 Explain 不执行，Analyze 沿正常 Portal；相关 CLI 原生绑定文件入口。

最终运行源码摘要（文档收尾前）：`c08ef15d8c4fe280644898a478827e4fd46beac88383e4b49624ea978f263ca0`。
预检 `runs/test-runner/20261029T093005Z-9bfda0a6/report.json` 构建/注册通过。
本批选定 native_fragment、pg_gateway、pg_native_query、pg_network_frontend、typed_execution、
module_boundaries，共六项最终均已取得通过证据，非最终制品一次六项全跑通过：

- 首轮 `runs/test-runner/20261029T093106Z-2a5a2811/report.json`：四项通过；native_fragment
  新测试错误要求 BinderException 动态类型，pg_native_query 发现外部 Explain 未打开 Query 分组，JSON 无效。
- 修复后 `runs/test-runner/20261029T093351Z-c1610953/report.json`：native_fragment 通过；
  pg_native_query 继续暴露新错误上下文回调在 PG_TRY 外注册，后续错误触发悬空回调崩溃。
  随后的 pg_ctl 清理超时是该产品缺陷的后果，非独立 bootstrap 故障。保留原运行目录及日志，
  仅终止已确认属于此失败运行的残留进程，没有删除证据或停止其他 checkout 服务。
- 修复回调注册生命周期后 `runs/test-runner/20261029T093621Z-40423c9a/report.json`：
  pg_native_query 通过（包含普通/Analyze JSON、文本、CLI、三/四/单 Stage、缓存和 ACL/执行错误边界）。
  后两次修复只影响 PG 前端格式/回调及新增测试的异常类别断言；首轮四项的生产实现与测试未变，
  复用其通过证据，未重复执行。

入口编译与执行协议未改变，不重跑前阶段 Hash Exchange 网络恢复、Task codec 或 Worker 库存测试；
这些已有证据不作为本批 Explain 的通过证据。未运行全仓或上游回归。
默认开关保持关闭，本机 loopback 验证，不宣称真实多主机或生产 HA。
本批与前一 Exchange 复用阶段的改动仍在工作区，未提交、未推送；最近提交仍为 `013b339`。

后续提交状态：本阶段已随 `46b13e1` 统一本地提交，未推送；上述验证记录不因此重复运行。
