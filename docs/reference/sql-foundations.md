# SQL 基础转换与执行契约

查询与来源交接见[NativeQuery / SourceBinding](protocols/bound-plan.md)，支持范围见[能力矩阵](../development/capabilities.md)，计算语义与兼容例外见[SQL 语义](sql-semantics.md)和[类型差异](type-semantics-differences.md)。

## 职责与规划

PG 负责解析、前端绑定、权限检查和 Portal。适配器通过 [NativeQuery](protocols/bound-plan.md#当前格式与交接) 传递查询作用域、字段身份、参数及方言映射。常规读查询由 master 的 [C++ Spark 规划入口](../../modules/query/integration/src/native_read_planning.cpp) 构造 Catalyst 逻辑计划，经会话分析、优化和物理准备后，从 RDD 展开 Stage 和 Task。DuckDB 提供原生计算语义绑定，Worker 在固定输入上执行 DuckDB 片段。详见[规划内核集成](planning-kernel.md)和[规划总览](../design/planning.md)。

<a id="aggregate-input-evaluation"></a>
## 分组、聚合与 FILTER

聚合参数、FILTER、DISTINCT 与显式消费边界由查询描述保留；前端规范化不得提前计算受保护表达式。聚合状态、完整组域和空输入合同见[聚合参考](aggregation.md)。

<a id="window-filter-case"></a>
## 窗口求值

窗口函数与帧由固定 DuckDB 执行；分布式片段必须满足完整分区域和顺序要求。求值与准入范围见[窗口语义](sql-semantics.md#windows)及[能力矩阵](../development/capabilities.md)。

<a id="deferred-scalar-v58"></a>
## 标量子查询与消费边界

标量子查询、相关引用和显式求值边界通过 NativeQuery 交给固定规划内核；准入和组合限制由[能力矩阵](../development/capabilities.md)维护。任务内普通求值、裁剪与计算错误由固定 DuckDB 负责，详见[总体语义合同](../design/README.md#type-computation-contract)。

<a id="sql-expression-udf"></a>

## 函数内联与尚未实现的扩展

受控 SQL 表达式函数依赖 PG 对 IMMUTABLE、无表的单条 SELECT 的安全内联，完成原函数和依赖 ACL 后，只接收现有白名单表达式。默认/命名参数按 PG 绑定，替换、撤权、search_path 与缓存依赖仍需核对。复杂实参的求值次数及所有组合不因基本内联可用而获得保证。

残留的非内联函数、易变/副作用函数、表访问、递归、通用原生 UDF 加载、Python UDF 与一般 UDAF 注册和分发不开放。[原生标量执行节点](spark-plan.md#native-scalar-eval)的源码范围与外部函数部署分别核对。原生注册的候选合同须包含稳定身份/实现摘要、精确类型、NULL、确定性/状态性、取消与失败、Worker 分发及状态合并；这些是未来设计前提，不是已实现 API，不预冻结动态插件 ABI。

[PG 导出](../../modules/frontend/postgres/src/pg/plan_adapter.c)区分 [WITH RECURSIVE 中的无自引用定义](planning-kernel.md#bound-acyclic-recursive-keyword)和[真正的递归定义](planning-kernel.md#bound-recursive-cte)。后者要求锚点与递归项使用 UNION 或 UNION ALL，递归定义顶层不能附加排序、LIMIT 或 OFFSET。SEARCH 和 CYCLE 在导出时拒绝。[逻辑计划构造](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp)用 UnionLoop 和 UnionLoopRef 表达循环及工作表引用。[PG 作用域用例](../../scripts/pg_native_query_scopes.py)的 `check_recursive_cte_boundaries` 检查导出标记和拒绝条件。默认物理策略仍缺少循环执行算子，不能从编译成功推断支持递归查询执行。

<a id="function-acl-bind-execute"></a>
### 函数 ACL 与已启动 Portal 的执行时机

PG在Portal准备时检查原始函数身份。固定 PostgreSQL **17.4** 的 [`postgres.c::exec_bind_message`](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/tcop/postgres.c) 在Bind结束前调用 `PortalStart`，[`pquery.c::PortalStart`](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/tcop/pquery.c) 调用 `ExecutorStart`，表达式初始化中的 [`execExpr.c::ExecInitFunc`](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/executor/execExpr.c) 检查函数EXECUTE权限。[`privileges.sql`](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/privileges.sql) 的函数授权/撤权与非owner拒绝用例提供权限基础；上游回归未运行。不能将已启动Portal的后续Execute等同于重新Bind，也不能据缺少每次取数时的同名函数检查就判定越权。

lemo的Portal engine沿同一准备边界进入 `runtime.c::start` 和 `plan_adapter.c::lemo_pg_adapt_owned_plan`，核对所保留的原始函数ACL；实际业务提交仍在Execute。已成功Bind的只读Portal，在另一连接提交函数撤权后，首次Execute可以继续，符合所对照的PG执行边界；新的事务中重新Bind须按当前ACL拒绝。关系权限在执行前的现有 `ExecCheckPermissions` 保持，不从函数时机推导关系权限、角色切换或所有函数族的通用兼容性。

[check_bind_function_revocation](../../scripts/pg_native_query_core.py#L7) 使用独立读者/管理连接，在Bind及Describe确认之后、首次Execute之前提交REVOKE；对照PG本地系统表查询和真实business查询。两路均使用参数，并检查 `pg_prepared_statements` 的generic/custom计数，分别核验两个强制缓存模式。测试断言Bind不提交业务、原Portal返回完整预期结果、新事务中Bind以42501拒绝，以及拒绝不产生新的master查询ID；finally释放Portal并恢复fixture的函数ACL。此证据闭合原Bind/首次Execute窗口的疑点，不增加执行期函数鉴权机制，也不声称已覆盖全部PG权限、函数/聚合/转换组合或角色切换。
