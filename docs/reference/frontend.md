# 前端实现参考

本文描述 PostgreSQL 前端的源码与调用链。Spark SQL 本地 CLI 的会话与提交入口见 [cli.cpp](../../modules/frontend/spark_sql/src/cli.cpp)。职责与不变量见[前端设计](../design/frontend.md)，部署见[指南](../guides/deployment/frontend.md)，SQL 支持范围见[能力矩阵](../development/capabilities.md)。

```text
psql / libpq → 常驻 PG 17.4
  → modules/frontend/postgres/src/pg/resident.c（PG hook、FDW、权限与能力门禁）
  → modules/frontend/postgres/src/pg/plan_adapter.c（PG Query 的作用域、身份、参数与方言导出）
  → modules/frontend/postgres/src/pg_adapter.cpp（窄 C ABI、原生 Query 值及 Analyzer 交接）
  → modules/frontend/postgres/src/pg_gateway.cpp（异步传输、固定上下文刷新、Portal 消费）
  → master ScopedQueryCompiler / C++ Spark 规划 → Stage / Worker DuckDB 执行
  → master 有界结果批次 → pg/runtime.c → PG Datum / 原生协议
```

业务查询使用 `lemo_pg_adapt_native_query`，类型分析使用 `lemo_pg_adapt_native_analysis`；`LemoPgQuery` 是这些入口共用的 owned 描述。`pg_adapter.cpp` 管理 NativeQuery 句柄、SourceBinding 与写入语句包装。INSERT 和受限 COW DELETE/UPDATE 的适配入口分别构造 `StatementPlan`，保留独立目标和写入约束。保存格式见[Statement 编码](protocols/bound-plan.md#statement-编码)，提交准入见[frontend–master 协议](protocols/frontend-master.md)。

PG 侧内部职责由现有入口分工。`resident.c` 初始化时注册准入钩子，查询准备阶段执行现有权限和读取事务检查，缓存执行阶段复核权限。`plan_adapter.c` 的 `native_prepare_scope` 编排类型准备，`native_analyze_scope` 消费后端分析结果，`native_apply_scope_types` 回写 PG 声明。`PlanContext` 内的 `NativeBlockContext` 保存当前查询块的字段映射、窗口、聚合和生成器状态，在查询块边界整体保存及恢复；`NativeAnalysisContext` 保存跨块共享的分析观察和 probe 状态。参数、来源绑定和转换预算仍归请求级上下文。`native_cache_query` / `native_cached_query` 集中构造与读取 SELECT 缓存描述，`native_adapt_write` 解包写入目标及操作信息，并复用同一 SELECT 适配入口。SQL 函数展开中的即时权限检查和写入专用准入仍由原调用点负责。

缓存描述仅含可复制自有计划；运行句柄在每次执行独立建立。PG 错误只在 C++ 调用返回后触发，PG API 不在后台助手线程调用。取消/事务及子事务回调主动清理，master 消费租约兜底 backend 死亡。源码和构建归属见[模块表](modules.md)，协议见[frontend–master](protocols/frontend-master.md)。

`PlanContext` 只保存实际的词法作用域、参数、分析与校验状态，以及 RANGE、VALUES、生成器和聚合/窗口归属。外层列按祖先作用域解析，子查询和生成器校验身份。分析模板与执行计划的隔离保持不变。

## 编译与部署边界

生产扩展采用 PG Portal core 补丁，在分派层接管业务查询，绕过 PG Executor/CustomScan。PG 17.4 的原生权限、会话和客户端协议保留，后端结果通过 Portal 返回。

生产模块链接 `lemo_frontend_runtime`，不链接 DuckDB、后端角色实现或 libpq。PG 客户端的业务 SQL 经常驻 PG 提交，Worker 执行 master 分派的任务；模块目标与源码归属见[模块参考](modules.md)。

## 绑定、缓存与权限的源码依据

`PlannedStmt` 承载 PG 缓存、Describe、Portal、权限及依赖元信息，业务计算由 master 规划。执行时刷新固定读取上下文并复查映射和权限；当前 SQL 范围由能力矩阵维护，不能从早期接入切片推导限制。

既有源码对照采用 PostgreSQL 17.4：`pquery.c` 的 externalExecution 分派与 Executor 围栏、`plancache.c` 的角色/RLS/search_path 和依赖失效、`extract_query_dependencies` 的查询依赖提取，以及 `analyze.c::transformSelectStmt` 与 `primnodes.h` 的 FROM/rtable/Join 身份。对应上游测试为 `plancache.sql`、`privileges.sql` 和 `prepare.sql`。采用 PG 的绑定、权限、缓存及 Portal 机制；原生 AST 由 adapter/builder 交接，不迁移 PG 业务物理计划。

固定依赖身份、DuckDB QueryNode/Binder 和分布式规划依据统一见[规划内核集成设计](planning-kernel.md#111-依赖身份和阅读方式)。上述为保留的源码对照依据；文档整理未重新审计或运行上游测试，当前项目验证结论只来自对应制品的 runner 报告。

## 已确认的查询身份

`lemo.session_last_query_id` 是 PG 内部只读会话值，保存最近一次已确认的 master Query ID；不按 backend PID 或提交时间推算。Portal 等待/接收结果时通过 `lemo_pg_session_query_id` 在 Session 互斥锁下读取一次已分配身份，赋值后字符串保持不变，PG 在释放 Session 前复制到 GUC。身份尚未确认时不补造 ID，不授权提交重放或恢复。控制台在业务语句结束后读取该值，按精确 ID 关联 master 观测；多 Statement/Portal 不把它当作完整请求追踪。RPC trace 的上下文、时间与异步 Task 关联归[性能计量](../testing/benchmarking.md#rpc-边界追踪)。

## 结果批次的完成通知

Session 辅助线程按需调用 Master FetchBatch；正常请求等待当前批次就绪后返回，不通过每批固定休眠等待准备完成。批次或错误发布到 Session 状态后，通过非阻塞、close-on-exec pipe 唤醒 PG 主线程；PG 使用 WaitLatchOrSocket 同时处理完成描述符、取消、中断及 postmaster 死亡，保留 20ms fallback。通知只提供就绪提示，poll/原状态仍是唯一结果或错误权威；进入下一批前在同一 Session 锁内排空提示，避免旧信号造成忙等，先发布后通知避免丢失早到完成。释放 Session 先终止并 join 辅助线程，再关闭描述符。查询状态轮询、批次/字节限制、按需背压及结果租约保持原合同。

机制依据为 Spark 4.0.1 的 [SparkExecuteStatementOperation](https://github.com/apache/spark/blob/v4.0.1/sql/hive-thriftserver/src/main/scala/org/apache/spark/sql/hive/thriftserver/SparkExecuteStatementOperation.scala)（collect/toLocalIterator、getNextRowSetInternal）和 Hive 4.0.1 的 [SQLOperation](https://github.com/apache/hive/blob/rel/release-4.0.1/service/src/java/org/apache/hive/service/cli/operation/SQLOperation.java)（getNextRowSet→driver.getResults）。采用其按需取批、就绪后返回和取消/超时约束；适配为既有有界 C++ 读取池与异步 RPC 回调，不迁入 JVM、全量收集或滚动游标。已阅读 Spark FetchIteratorSuite 的分批/EOF 断言和 HiveThriftServer2Suites 的超时测试；其中旧 JDBC cancel 测试为 ignored，不作为取消已验证的证据。本项目验证见实际 runner 报告，不将上游源码阅读记作执行上游测试。

### 类型准备中的来源描述复用

[plan_adapter.c](../../modules/frontend/postgres/src/pg/plan_adapter.c) 的 `native_describe_scope` 先检查完整词法图。中间观察或集合探测可以按 RTE 出现位置投影同一次准备的固定绑定，用原 Binder 描述封闭子树。外层 Var 或聚合引用、参数、NULL 或未知常量、CTE 引用、递归、子链接、窗口、LATERAL 等无法证明独立的输入保留词法根。最终完整查询仍交原 Binder。判定参考 PostgreSQL 17.4 `var.c` 的层级遍历和 `parse_cte.c` 的可见性，以及 DuckDB 2.0.0 `bind_subqueryref.cpp`、`bind_subquery_expression.cpp` 和 `bind_setop_node.cpp` 的相关列与 NULL 上下文。上游回归参照 PG 的 subselect、with、union 及 DuckDB 的 test_correlated_set_op。

顶层普通 CTE 定义的中间类型观察也可使用封闭子树。要求定义本身是非集合 SELECT，未要求物化且不含易变调用，外层未用 WITH RECURSIVE。逐层核对派生表与父节点的身份和上述独立性条件，包含其他 CTE 定义或引用时仍描述完整词法图。投影固定来源后，`native_cte_description_root` 在仅供描述的图中用 `SELECT 1 FROM cte` 引用该定义。这样原 Binder 仍在 CTE 子作用域绑定表达式，常量只作为观察入口的输出。类型由定义内的原始表达式观察返回。最终绑定和执行继续使用完整图及真实引用，保留共享和物化语义。

这里沿用 PostgreSQL 17.4 `parse_cte.c` 的词法可见性和 DuckDB 2.0.0 `bind_cte_node.cpp` 中 `PrepareCTE`、`CTEBindState::Bind` 的按引用绑定与 NULL 上下文。观察入口是 Lemo 对 metadata-only 图的适配。上游边界用例见 PG `with.sql` 及 DuckDB `cte_describe.test`、`cte_null_values.test` 和 `lazy_cte_bind_correlated.test`。本地[作用域用例](../../scripts/pg_native_query_scopes.py)对照完整路径的列描述和结果，并分别核对两张表的权限。

仅在同一分析图内，`native_forward_cte_column` 可将已完成绑定的顶层普通 CTE 单列类型直接传给只投影该列的中间 SELECT。沿 PG 的 CTE 词法层级定位同一声明和列位置，要求无过滤、计算、分组、排序、切片、递归或额外输入，且更新后的 Var 与 Binder 返回的有符号 SMALLINT、INTEGER、BIGINT、FLOAT 或 DOUBLE 声明一致。物化定义、数值拓宽、定点数与排序规则等保留独立描述。该路径仅省去一次重复的 DescribeNative，保留整图检查和最后一次完整绑定。跟踪事件为 `frontend.forward_cte_column`。含 NULL 和空集的结果语义见 [repeated_cte_membership 与 empty_cte_membership](../../scripts/pg_native_query_scopes.py)。

一次 `native_prepare_query_types` 的作用域树在本次准备内复用已取得的固定来源描述；集合运算类型探测创建的临时树指向同一准备所有者。只按已映射的来源名匹配，缺项沿原有批量读取路径获取。每个关系出现位置仍执行 PG mapping/Schema 核验，各作用域仍执行权限及参数检查，类型由原生 Binder 确定。描述不跨语句、重新准备或 Portal 执行共享；正式计划构造和执行时读取上下文刷新保持原路径。

这只消除重复元数据往返，不合并存在依赖的作用域绑定，也不缓存分析结果。对应上游 PostgreSQL 17.4 `parse_cte.c::transformWithClause/analyzeCTE` 与 `src/test/regress/sql/with.sql` 的作用域依赖顺序保持；来源描述复用为本项目的远端来源适配，PG 本身没有相同远端描述接口。

### 分析请求与聚合描述的准备成本

PG resident 的类型分析传递由 adapter 构造并验证的 owned analysis 句柄，提交入口检查句柄用途并复制其不可变 wire 后启动异步请求，不再把同一 wire 解码成临时对象后丢弃。通用字符串分析入口仍完整解码，Master 仍解码与核验接收请求，权限、响应校验、取消/错误清理不变；句柄可在异步请求完成前释放。

每个作用域的聚合描述容量采用本作用域 `Aggref` 出现次数（排除子查询/CTE及非本层聚合）作为不同导出聚合数量的上界，最多预留 10000 槽。重复聚合仍由原有相等判断去重，不因出现次数超过上限提前拒绝；不同聚合的 10000 上限保持。`hasAggs=false` 的作用域不分配聚合数组，保留容量核验及作用域切换恢复。上游依据为 PostgreSQL 17.4 `parse_agg.c` 的所属层级/hasAggs、`prepagg.c` 的聚合识别与共享，以及 `aggregates.sql`；这里只调整本项目 ABI 描述空间，不替代 PG 语义或 DuckDB 聚合实现。

trace 模式的 `startup_cost` 记录重复解码、聚合空间预留的墙钟、进程 CPU 与显式申请字节；空探针用于观察计时本身的开销。CPU 为同一 PG backend 进程的累计 user+system 差值，不是排他线程采样。申请字节不等于峰值内存、RSS或底层分配次数；小于计时分辨率的差异不作收益结论。

## 类型字面值与 Portal 参数

参数按既有 PG OID/typmod 映射读取当前 Portal 私有 Const；缓存描述使用类型化 NULL，当前值不写回缓存 Query。日期、UUID、BYTEA 和时间值通过规范化载体及显式目标 CAST 交原生 Binder，不把显示文本当作目标类型。固定 NUMERIC precision/scale 与输出签名保持稳定；无约束 NUMERIC 的准入见[类型差异](type-semantics-differences.md)，不因参数接入而放开无限精度或新类型。

Simple/Extended、Describe、generic/custom 缓存及 NULL/text/binary 绑定须共享声明类型。TIMESTAMPTZ 规范到 UTC 时间点，会话时区仅影响显示；真实二进制参数测试应使用 PG 编码，不能转成文本绕测。既有依据为 PG 17.4 `execExprInterp.c`（paramFetch/ptype）、`numeric.c`（typmod/定标）、`timestamp.c::timestamp2tm` 及 `date_send/time_send/timestamp_send/numeric_send/uuid_send`；DuckDB 2.0.0 `Value::DefaultCastAs`、`bind_constant_expression.cpp`、`string_cast.cpp` 和 `test_blob_cast.test` 提供原生 CAST/NULL/逐字节值依据。此处归位既有源码对照，未重新审计或运行上游测试。

<a id="insert-target-projection-followup"></a>
## 新建类型表的 INSERT target projection 待核查

**待核实（L2）**　`8ebf47dff` 的 [plan_insert()](../../modules/frontend/postgres/src/pg/plan_adapter.c) 仍要求按列序直接引用输入 Var。自 `d074e3ed3` 调整写法后，现有 [create_basic_column_lifecycle](../../scripts/metadata_create_sql_cases.py) 属于 `pg_iceberg_sql_ddl`，使用 `CAST(-12.34 AS NUMERIC(12,2))`。该用例在 2026-12-14 的本地制品（lemo 摘要前缀 `ff8215b88f1f`）上通过，未覆盖下述原写法。现有 [Schema 恢复专项](../testing/runner.md#iceberg-schema-recovery) 不执行此用例。

复核时需在同一制品上对照两种写法的 PG 改写结果，检查第六列是否仍需目标转换，并核对写入结果、精度和溢出行为。

**历史复现**　当时的 `pg_iceberg_schema_recovery` 在 `metadata_create_sql_cases.py` 的六列 `basic_column_types` 创建、目录身份、字段类型和 Describe 断言通过后，执行 `INSERT INTO created.basic_column_types AS target SELECT user_id, -42::INTEGER, TRUE, '你好'::TEXT, DATE '2024-02-29', -12.34::NUMERIC(12,2) FROM business.input WHERE user_id=1` 返回 0A000：`INSERT target mapping/defaults/generated columns are unsupported`。PG UT 候选与将五个改动的前端生产文件恢复到 HEAD `fe2a0a148` 的控制制品均复现。控制报告为 `runs/pg-ut-baseline-matrix/report/report.html`；这不是完整干净 HEAD 测试，当时的支持用例保留了夹具修正。

`pg/plan_adapter.c` 的 `plan_insert()` 要求每个目标 TargetEntry 是按顺序的 Var，且不是 dropped/generated/identity 列。窄诊断已采集 PG rewritten Query：前五列为 Var，第六列为内置 NUMERIC typmod 转换 FuncExpr（函数 OID 1703、目标 NUMERIC(12,2)），因非纯 Var 被拒绝；日志在 `runs/pg-iceberg-apdalwn9/frontend/postgres.log`，正式失败报告为 `runs/pg-ut-insert-shape/report.html`。固定 PG 17.4 的 [INSERT 分析](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/parser/analyze.c)、[目标赋值转换](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/parser/parse_target.c)和 [typmod coercion 识别](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/nodes/nodeFuncs.c)保留目标转换；不能通过删除转换或放松列序/身份校验修复。NUMERIC [实现](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/utils/adt/numeric.c)与[回归用例](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/numeric.sql)提供先定标、再检查溢出的语义依据。当时只核查来源，没有移植 PG ModifyTable 或 NUMERIC 执行器。

独立 `pg_iceberg_create_recovery` 已运行通过 CREATE 竞争、退出、名称/Schema 冲突、PG/metadata 重启及 retired 身份围栏，报告为 `runs/test-runner/20261213T044705Z-34ca8b4d/report.html`；它不执行前置类型写入和动态数据生命周期，不能证明上述六列写入正确。当时未验证的目标适配修改已撤回。
