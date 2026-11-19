# DuckDB 规划内核集成参考

本文维护固定 DuckDB 的接入位置、来源代理、字段/原生对象、片段 codec、实例及模块适配；规划决策权与阶段交接归[规划总览](../design/planning.md)，物理合同归[物理计划](../design/physical-plan.md)。保留既有固定源码对照及未核实边界，不据文档重组声明重新审计上游或运行通过。

## PG 与 Binder 接入

<a id="3-pg-入口及多前端"></a>
### PG 入口及多前端

<a id="31-主要接入点"></a>
### 主要接入点

PG 17.4 的 `postgres.c` 中，`pg_analyze_and_rewrite_*` 先分析再调用
`pg_rewrite_query`；`pg_plan_query` 随后调用 `planner()`。
`cspark_pg_plan_business()` 从该入口接收改写后的 Query，在权限和形状检查后导出 owned 查询描述；业务计算不生成 PG 物理树。

保留 PG rewrite 是为了不绕开已采用的查询展开及权限语义；视图、规则、RLS、
多 Query 改写等逐项核定准入，不因改入口自动开放。直接 Query 导出不能宣称恢复了
PG analyze 已折叠或拒绝的原表达式。

<a id="32-两个编译时机一个语义实现"></a>
### 两个编译时机、一个语义实现

- **分析及 Describe：** 现有 post-parse-analyze 接口在 PG rewrite 前触发。
  继续用于保存原始 ACL/函数依赖及在缓存结果类型冻结前协调公共定型。
  不能用这份早期 Query 替代改写后最终 Query；支持 rewrite 的形状须核验前后签名。
  公共分析不派发计算任务，不选择 Worker，也不读取业务行。
- **规划入口：** 从改写后的 Query 构造最终查询描述，复核签名与能力；不调用业务
  `standard_planner`。保留 PG 所需的外部 PlannedStmt/缓存承载对象，但它不是计算计划。
- **Portal/Execute：** 缓存模板不写入参数值、运行句柄或 Worker 身份。
  Bind 保留协议解码及 Portal 私有参数；首次 Execute 固定一次执行读取上下文。
  在该上下文下绑定/刷新来源并生成可执行分布式计划，后续取批沿用同一查询。
  缓存的结果签名若因 Schema/函数/配置变化失效，按明确合同重分析或拒绝。

跳过 PG planner 必须补回关系/函数依赖、失效、target list/结果签名、statement tag、
参数描述和 Portal 所需字段，并保留现有 `ExecCheckPermissions` 及执行期复核。
`PlannedStmt` 的拷贝、缓存重建和外部载荷清理须覆盖；不能假定空 `planTree` 可直接满足
全部 PG 调用方。所需最小 core 补丁先按调用者审计，禁止回退业务 PG Executor。

<a id="33-adapter-输出与进程边界"></a>
### adapter 输出与进程边界

语义目标是 **DuckDB 原生查询结构**，再由原生 Binder 完成分析。
PG 的已绑定字段按作用域及位置转成唯一内部别名/引用，保留显式 CAST、
关联层级、CTE 身份、聚合/FILTER、窗口及排序/截断，不重新用展示名猜绑定。
原始名称、错误位置和 PG 权限身份作为映射信息保留，不把 OID 当公共函数 ID。

使用 DuckDB 的 adapter builder 归 master 的规划桥接模块；PG backend
继续经窄 C 描述和 RPC 交接，不加载 DuckDB 计算运行时。C 描述是 PG 专用的传输适配，
只覆盖准确翻译所需结构，不发展成另一套通用 AST/关系优化体系。
wire 必须具备版本、深度/大小上限和作用域校验；字段由[frontend–master 协议](protocols/frontend-master.md)维护。
其他前端各自构造同一 DuckDB 查询结构，不先翻译成 PG Query，也不重新解析生成的业务 SQL。

DuckDB `QueryNode` 已有 Serialize/Deserialize，但 `SQLStatement` 不提供同样的通用
基类序列化接口；不能只写“序列化任意 SQLStatement”就认为入口已解决。
是否复用 QueryNode codec，取决于 builder 放置和 statement 种类，须用实际入口证明。
旧 BoundPlan 不作为新入口的长期中转，避免先手写完整逻辑计划再绑定到 DuckDB。

<a id="34-语义与权限"></a>
### 语义与权限

PG 先做的名称解析和权限处理可保留；函数/运算符转换必须核对参数、返回值、NULL、
排序规则和错误合同，不能仅按同名映射。PG 隐式 CAST 与用户显式 CAST 需可区分。
PG 过早拒绝、折叠或内联造成的缺口，需要前端更早的有限适配；不能靠后置 Binder
恢复。原 SQL、参数和来源类型保持，现有兼容例外逐项登记，不借改造静默改语义。
其他前端必须提供其身份和授权路径，不因接入 DuckDB Binder 获得 PG 权限。

无固定 typmod 的 NUMERIC NULL 在原生分析期间沿已有 `__cspark_native_analysis_numeric` 空 lexeme 路径生成待推导 NULL，由固定 DuckDB Binder 选择 CASE/COALESCE 的公共类型；不会因桥接默认 `DECIMAL(38,0)` 而把同分支的 `DECIMAL(7,2)` 逐行舍入。仅调整 `plan_adapter.c::owned_expr_impl` 的分析输入；固定 typmod NULL、真实 CAST、RANGE 专用数值及最终结果定型继续走原有路径，不在 PP 猜测 scale，也不改变关系优化或执行算法。

源码依据为固定 PostgreSQL 17.4 的 `parse_expr.c::transformCaseExpr`、`parse_coerce.c::select_common_type` 和固定 DuckDB v2.0.0 的 `bind_case_expression.cpp::ExpressionBinder::BindExpression`；已读取 `test/sql/function/generic/case_condition.test`、`case_null_fill.test` 的分支/NULL 选择场景。cspark 只适配前端预定型的无约束 NULL，公共类型与分支 CAST 仍由原生 Binder 负责；未迁移 PG/DuckDB 类型算法，未运行上游测试。

<a id="4-规划接管的精确位置"></a>
### 规划接管的精确位置

<a id="41-采用的入口"></a>
### 采用的入口

源码中的 `ClientContext::CreatePreparedStatementInternal` 依次执行：

1. 创建 `Planner`，调用 `CreatePlan(statement)`；
2. 参数具备条件时调用 `Planner::Optimize()`；
3. 把逻辑计划交给 `PhysicalPlanGenerator::Plan()`。

分布式规划应接在 **优化完成之后、本地物理生成及位置绑定之前**。
桥接模块保留 Binder、ClientContext、Catalog/事务及必要资源的生命周期，
直到计划完成切分和序列化；不让上下文指针逃逸到 Task 或缓存协议。
精确入口采用固定内部接口封装，先证明官方库导出符号和对象生命周期；如确需补丁，
只增加窄的逻辑计划取得/提交接口，不先 fork 优化器。

`OptimizerExtension` 提供前/后置回调，是候选接管点，但回调不等于“停止自动生成本地
物理计划”；且扩展调用受优化开关影响。不能把必需的分布式编译只挂到可跳过的回调上。

<a id="42-不直接使用-extractplan"></a>
### 不直接使用 ExtractPlan

`ClientContext::ExtractPlan(query)` 虽返回 LogicalOperator，却会先调用
`ColumnBindingResolver`。后者把 `BoundColumnRefExpression(table,column)`
替换为 `BoundReferenceExpression(position)`。切分前需要的是原有绑定身份，
因此该便利接口不是默认入口，也不采用 SQL 字符串往返。

`LogicalPlanStatement` 适合 Worker 提交已绑定、已规划的局部图，不能替代上游 Binder：
其 Bind 分支主要转移现有计划、设置类型和 table index；规划器还跳过普通查询的
去关联步骤。直接手造该图再期待 DuckDB 修复未绑定语义是不成立的。

<a id="43-优化分阶段"></a>
### 优化分阶段

先运行 DuckDB 原生关系优化，再按[分布式物理计划设计](../design/physical-plan.md)生成具体物理节点、
Exchange 和输入输出合同，首期采用确定性规则，不增加复杂分布式成本搜索或 Join 重排。
已有已启用策略保留；后续若有网络成本证据需要扩展搜索，应沿原生图演进，
不转换回自有关系图另跑一套长期 RBO。不承诺单机关系优化结果的网络成本最优。

逐项审核优化器对输入域和执行环境的假设，重点包括 JoinOrder、partial aggregate、
TopN、row-group pruning、late materialization、partitioned execution 和运行时 Join filter。
元信息代理无法支持的访问能力不得发布。全局规划阶段和 Worker 局部阶段分别定义
优化配置；局部优化只能改变固定片段内部，不穿过 Exchange 或换成 latest 来源。
不要先禁用全部优化；存在具体不兼容时才保留子树、调整对应规则或补最小接口。
`Planner::Optimize` 中关闭可选优化仍执行的必须聚合降低也须保留。

## 来源、字段与执行片段

### 固定来源的直接查询节点

来源解析继续核对固定 Schema、快照和文件/对象/空输入互斥；物理到逻辑列布局继续检查维度、唯一映射、类型及 NULL 性。连接级来源注册表持有物理合同、行数估计和[可靠列范围](optimizer-statistics.md#固定来源到-duckdb-的列范围交接)，连接级编译元信息只持有逻辑投影映射。查询 builder 直接构造 `TableFunctionRef`，固定限定到 `system.main` 的既有私有来源函数；外包 `SelectNode/SubqueryRef`，无布局时保持 `SELECT *`，有布局时按逻辑列序生成带明确内部来源别名的投影。外层 occurrence 继续使用原 block/input 别名和列别名，不创建临时视图，不复用可变 parsed/bound 子树。注册或构造节点不提前调用 Binder，正式关系绑定和完整校验保留；失败不发布执行图，重复端口注册及未注册来源仍拒绝。分析与执行共用该实现，不增加分析专用类型规则。

依据项目固定 DuckDB **v2.0.0** 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）：`TableFunctionRelation::InitializeColumns`、`ProjectionRelation`/`CreateViewRelation`/`ViewRelation` 构造及 `Relation::CreateView` 会预绑定或进入元数据 DDL；采用其 parsed 表函数、投影和子查询节点表示，沿原 Binder 完成类型/作用域解析。已读 `bind_table_function.cpp`、`bind_subqueryref.cpp`、`bind_basetableref.cpp` 的别名、VIEW_BINDER 隔离与相关引用检查，以及 `table_view_alias.test`、`test_view_alias.test`、`test_correlated_subquery_cte.test` 的正反例。新内部投影不包含用户表达式/CTE，函数与内部列显式限定；现有用户词法树和物化 CTE 边界不变，不把普通子查询宣称为通用视图替代。未执行上游测试。此步不改变实例创建/销毁、`CreateEmpty`、实例池、协议或跨请求缓存。

<a id="5-来源代理字段身份和执行边界"></a>
### 来源代理、字段身份和执行边界

<a id="51-来源元信息代理"></a>
### 来源元信息代理

规划连接中注册 cspark 来源代理，通过已授权的 Schema、固定来源身份和可用统计完成绑定。
不能创建空 DuckDB 表冒充业务数据：空表统计可能使优化器错误消除非空来源。
未知统计保持未知，不能置零；只有已核定可证明的布局才上报为分布/排序保证。
master 的扫描入口不执行数据计算，明确分离绑定期允许的元信息访问与任务期业务读取。

优先用可注册的 table function/必要 catalog 适配表达源扫描、Exchange 读取。
Source bind data 只引用固定来源合同；Worker 的读取端口再映射到已选中 Manifest。
所有需要反序列化的自定义函数均在相关规划/执行上下文中显式注册。

<a id="52-字段与切分"></a>
### 字段与切分

全局优化结束后读取原生 `GetColumnBindings`，建立该计划修订内的绑定与现有稳定 field ID
映射；DuckDB 的 table/column index 不被视为跨查询、跨优化或持久 Catalog 身份。
Exchange 端口保存输出顺序、原生类型、NULL 合同和消费映射，消费者按其新的本地
scan binding 重写全部引用。记录逻辑、片段及执行端口的关联供 explain/AQE 使用。

每个 Worker 片段只在实际输入绑定完成后运行本地 ColumnBindingResolver。
切分、裁列或重绑定之后不沿用旧 position reference；类型和字段映射必须重验。

分布式图采用“原生逻辑子树/片段 + cspark 分布式边和属性”的组合，
不复制 Filter/Project/Join 表达式成为第二套通用节点。Exchange 优先放在外层，
Worker 只见合法本地 scan。只有外层图不能表达实际需求时，才评估 LogicalExtensionOperator；
其存在不证明所有 DuckDB 规则都支持任意自定义节点。

<a id="7-原生片段传输"></a>
### 原生片段传输

<a id="71-原生-codec-加有限外壳"></a>
### 原生 codec 加有限外壳

原生逻辑子树优先用 DuckDB Serialize/Deserialize；cspark 外壳只增加：

- 外壳协议版本、固定 DuckDB 制品/构建身份、扩展及兼容语义配置指纹；
- 查询/修订和片段身份、结果签名、参数描述；
- 固定来源引用、端口/字段绑定、分布与排序合同；
- 既有执行协议中的依赖、Task 输入输出及失败身份。

不把 DuckDB C++ 对象、函数指针、CatalogEntry 或连接地址写进协议。
原生 Copy 通过序列化实现，但不是所有节点都保证可序列化；LogicalGet 对 process-local
bind input 明确拒绝，Deserialize 在缺少自定义 codec 时可能重新调用 bind。
因此必须先实现固定来源/端口 codec，禁止重绑定读取 latest 或扫描新的输入域。

解析端限制载荷/计数/递归深度，验证允许的节点、函数、扩展及端口；不接受任意客户端
提交可打开文件、修改数据库或调用未授权函数的原生计划。相同版本字符串不等于相同内部 ABI。
版本/函数/来源不匹配明确拒绝；重试不得以重新解析 SQL 或重新读 latest 掩盖失败。

现有上游 BWC 测试证明它测试了若干旧计划兼容场景，不保证 cspark 自定义函数、
所有版本或不同进程/平台完整兼容。首期只承诺经验证的固定制品组合。

<a id="72-查询描述与执行片段的边界"></a>
### 查询描述与执行片段的边界

NativeQuery 表达前端交接语义，SourceBinding 固定来源，原生片段表达 Task 内计算。三者各自校验身份和版本，不相互替代。生产只保留一个正常查询编译链路，不经第二套关系图重建 DuckDB 语义，也不以解析 SQL 作为失败后备。Worker-local factory 只持有局部上下文，不直接序列化对象或运行句柄。

## 规划实例与共享身份

### Master 共享规划实例

master 组合入口创建服务生命周期的 `NativePlanningRuntime`，同时交给类型分析与正式规划。每次请求仍创建独立 Connection、事务、来源/投影注册状态、类型观察收集器和可变查询树；物理规划会话保留 runtime 所有权直到片段编码及其保留的自适应上下文释放。服务停止接纳并排空既有请求后才释放共享实例，不使用进程全局实例或实例池；独立编译 API 未注入 runtime 时保留自己的实例。

实例保留完整 DuckDB 初始化及原有外部访问/扩展自动安装和加载限制，不采用 `CreateEmpty`。固定 DuckDB v2.0.0 `Optimizer::OptimizerDisabled` 从 `DBConfig` 读取实例级 disabled optimizers，`DisabledOptimizersSetting` 只实现全局设置；因此 master 继续使用启动时固定的优化器配置，请求先核对经既有 IN/GroupingSets 默认处理后的有效规则集，差异明确拒绝，绝不临时改共享配置再恢复。分布式规则仍由请求规划选项控制；不声称支持同一实例内不同的内核优化器配置。

类型观察函数仅共享固定回调定义，收集器由 Binder 的当前 ClientContext 查找；函数定义不持有请求对象。私有函数注册继续串行并核对已有定义，来源端口相同不意味着 Schema/统计相同，实际合同仍从当前连接读取。普通分析/绑定失败由 `RunFunctionInTransactionInternal` 回滚并销毁请求连接，其他请求不受连接中观察和来源状态影响；实例整体失效时后续请求明确失败，不自动创建替代实例。取消隔离沿原有请求/Connection 边界，不增加跨请求 Interrupt。

已读同一固定源码包的 `database.cpp`、`client_context.cpp`、`client_data.cpp`、`connection_manager.cpp`、`transaction_context.cpp`、`meta_transaction.cpp`，以及 `test_concurrent_schema_creation.test`、`drop_create_rollback.test`、`concurrent_catalog_usage.test` 的并发/回滚场景；采用实例共享、连接/事务及绑定状态独立的机制。未迁移上游服务管理器或更改 DuckDB 内核；未执行上游测试，运行验证以本轮最终制品报告为准。

### 复用实例的固定内置身份

Master 的 `NativePlanningRuntime` 与 Worker/执行器的 `DuckDBInstance` 在实例发布前初始化固定 DuckDB 2.0.0 的三参数 BIGINT `generate_series` 定义。首个受管所有者完成进程只读缓存的初始化，后续所有者复用该定义；缓存不持有数据库或 Connection。BIGINT `+` 在物理规划会话的 catalog 事务内取得定义。标量子查询基数守卫在检查表达式的连接及事务内取得 VARCHAR `error` 定义，并核对原生错误消息。

服务实例和配置的隔离保持：一个 Master 仍向规划/分析会话注入同一 Runtime，各请求独立 Connection；Worker 共享模式仍使用其共享执行实例。独立服务的配置和引擎失效不互相传播，显式隔离执行模式不被强行改成共享。没有服务所有者的旧独立编译 API 在首次核验时，通过统一的短生命周期 standalone Runtime 捕获同一只读快照并立即释放，后续复用定义；这是保留独立 API 合同的后备，不能宣称这些入口也只使用调用者的实例。生产 Master/Worker 已在实例发布前捕获，不经过此后备。

源码依据为固定 DuckDB 2.0.0 `range.cpp` 的内置函数注册、NULL/overflow 测试及既有标量函数身份核验合同。只调整固定定义的取得与所有权，不改变生成算法、聚合/窗口计算或恢复行为。捕获在实例启动时记录 `native.builtin_identity_capture`；须同时报告启动和查询边界，不能把初始化时机变化本身等同于节约相同工作。

## 模块边界与源码依据

<a id="9-模块与依赖边界"></a>
### 模块与依赖边界

规划桥接封装 DuckDB 内部 API、规划上下文、adapter builder、原生 codec 和兼容函数注册。master 规划组合层使用桥接，调度、Catalog 权威和 transport 依赖 owned 值合同。PG 扩展不链接 master/Worker，也不直接包含 DuckDB 规划头；公共协议不包含原生对象。具体源码和构建依赖见[模块参考](modules.md)。

<a id="11-开源设计依据"></a>
### 开源设计依据

<a id="111-依赖身份和阅读方式"></a>
### 依赖身份和阅读方式

既有设计依据为 DuckDB 2.0.0、PostgreSQL 17.4 与 Spark 4.0.1（登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）。DuckDB 源码归档 SHA-256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，固定来源由 `scripts/bootstrap_duckdb.py` 维护。以下保留原设计具名源码阅读的结论和未证明范围；文档整理没有重新审计上游或运行其测试。PostgreSQL 入口依据为 `postgres.c`、`analyze.c` 与 `plancache.c` 的调用链和缓存边界。

<a id="112-duckdb-源码及测试"></a>
### DuckDB 源码及测试

下列路径相对已校验归档 `duckdb-2.0.0/`；只读过具名函数/相关片段，不表示全面审计。

| 实际读取位置 | 可确认的机制 / 本方案采用点 | 仍未证明 |
|---|---|---|
| `src/main/client_context.cpp::CreatePreparedStatementInternal`、`ExtractPlan` | CreatePlan→Optimize→本地物理生成；ExtractPlan 提前做位置绑定 | 分布式接管 API 的库符号和线程/事务集成 |
| `src/planner/planner.cpp::CreatePlan`、`Optimize` | Binder、post-bind、去关联；必须聚合降低不完全等于可选优化 | 现有全部兼容错误合同可直接迁移 |
| `src/planner/binder/statement/bind_logical_plan.cpp::Bind` | 现成 LP 提交入口，不重新完成普通语义绑定 | 接受任意未绑定图 |
| `src/execution/physical_plan_generator.cpp::ResolveAndPlan`、`src/execution/column_binding_resolver.cpp::VisitReplace` | 本地 resolve types、绑定到位置、生成物理实现 | 跨片段绑定已正确实现 |
| `src/optimizer/optimizer.cpp::Optimize`、`RunBuiltInOptimizers`；`optimizer_extension.hpp` | 前后回调、Join/TopN/聚合等规则顺序；关闭优化仍有必须降低 | 全部规则对代理扫描和分布式切分都可无条件运行 |
| `src/planner/logical_operator.cpp::Copy`、`src/planner/operator/logical_get.cpp::Serialize/Deserialize` | Copy 依赖 codec；scan 对本地 bind input 拒绝；反序列化可能重 bind | 任意 scan 可跨 Worker 固定重建 |
| `src/include/duckdb/parser/query_node.hpp`、`sql_statement.hpp`、`logical_plan_statement.hpp` | QueryNode 有 codec；LogicalPlanStatement Copy/ToString 未实现 | 通用 statement 任意缓存/序列化 |
| `src/planner/operator/logical_extension_operator.cpp`、对应头 | 注册扩展的 codec、本地物理入口和引用解析接口 | 自定义 Exchange 对所有优化规则透明 |
| `aggregate_function.hpp` 的状态回调、`aggregate_state_serialization.hpp/.cpp`、`multi_stage_aggregate_rewriter.cpp` 相关片段 | 原生状态导出/导入、合并及所有权；多阶段改写已存在 | 全部函数可合并、网络可移植或现有类型可承载 |
| `test/api/test_plan_serialization.cpp`、`test/api/serialized_plans/test_plan_serialization_bwc.cpp` | 上游测试 Copy、反序列化执行及部分历史计划 | cspark 自定义 scan/函数跨进程兼容 |
| `test/optimizer/partial_aggregate_pushdown.test` | 原生预聚合下推与 combine_aggr 用例 | 原生单机优化等于跨机 partial/merge |
| `test/sql/aggregate/aggregate_state_export/{count_export_state,avg_time_export_state,ordered_export_state_layout,combine_aggr_count_overflow}.test`、`test/api/test_aggregate_state_bind_data.cpp` | 状态签名、空值/时间、排序布局、溢出和 bind data 的具体边界 | cspark Shuffle/Parquet 状态往返、重试与资源界限 |

<a id="113-cspark-与-spark-对应"></a>
### cspark 与 Spark 对应

Worker 的 [native_plan.cpp](../../src/executor/native_plan.cpp) 通过 `LogicalPlanStatement` 提交已绑定局部计划。[DuckDBPlan](../../include/cspark/executor/native_plan.hpp) 是局部 factory，不直接序列化。

既有设计读取 Spark 4.0.1 的
既有设计读取 Spark 4.0.1 的
[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)
的分布/排序要求入口、
[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala)
的交换与统计/取消接口、
[AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala)
的聚合模式及 FILTER 处理、
[ExchangeSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala)
的 Shuffle/Broadcast 测试片段。采用要求/保证分离、Exchange 边界和聚合阶段约束；
保留 DuckDB 类型/Hash/状态与本项目 Manifest/Attempt 权威，不迁移 JVM 本地算子。
上述阅读未覆盖完整 Spark 故障恢复、AQE 实现或全部测试，不宣称其机制已经迁移。
