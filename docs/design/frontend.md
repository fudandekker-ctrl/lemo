# 前端设计

<a id="duckdb-frontend"></a>
## DuckDB Frontend

默认客户端连接一个或多个无状态前端副本。每个服务进程只信任部署配置的角色与读取范围，客户端不能指定 principal。所有副本应使用同一配置、同一 Master 和同一版本。服务仅适用于受信任网络，一个池内的客户端共享角色和结果访问边界。多用户认证与隔离仍需独立设计。

1. 使用固定 DuckDB 2.0.0 的 `Parser::GetBuiltinParser` 和 `ParseQuery` 取得单条语句，在绑定前检查允许的关系、函数和表达式。关闭外部访问和扩展自动安装、加载。
2. 先按精确来源名单或显式配置的受管 schema 授权。受管模式使用 DuckDB `BaseTableRef` 的 `QualifiedName` 检查限定符，把表名转换为既有 `managed:<schema>:<table>` 身份，由 Master 解析 namespace。递归检查所有查询块，将去重的来源名一次交给 `ReadContext` 取得独立 Catalog 的字段和快照。同表的不同引用共用快照，各自绑定到请求连接中独立的空临时表。无来源字面量跳过来源请求。不能把本地表或文件路径当成业务来源。
3. `Planner::CreatePlan` 调用原生 Binder。[单表直接投影](../development/develop-execute.md#pre-submit-projection)复用绑定后的名称、类型和源列位置，按固定字段取可空性。符合[认证交接条件](../reference/protocols/frontend-master.md#authenticated-duckdb-lp)时，直接导出本次绑定的 LP。已核对两侧身份的双表内等值 Join 若在提交前放弃直接投影交接，复用本次绑定的左右列位置生成输出。普通提交按表索引、列位置和固定字段 ID 将未优化的绑定树转为 NativeQuery，保留别名、类型、排序、NULL 位置与聚合身份。沿用未标记的原生会话语义。拒绝无法表达的算子和类型。业务 SQL 不交给前端执行器。
   - DuckDB 2.0.0 的 `plan_joinref.cpp` 会交换部分 RIGHT JOIN 的输入，并将单侧 ON 谓词推入子树。按绑定表身份还原每个输入，将下推的谓词保留在所属 JOIN 的 ON 条件中。外连接只扩展引用列的可空性，保留 Catalog 字段和子查询的原始输出结构。
   - [共享 CTE 双分组与自连接](../development/develop-execute.md#bound-cte-groups)按已核对的定义和引用整体绑定。共享自连接还需单来源凭证明确允许远程交接。导出后未被接纳时，沿用该定义和两个引用生成普通请求。其他多块查询按子块在前的顺序绑定。普通 CTE 按声明顺序进入作用域，引用共享定义块，内层同名定义遮蔽外层定义。带 schema 的表仍走来源授权。派生表只暴露子块的输出。结果列名由 `QueryResult::DeduplicateColumns` 去重。
   - 标量、EXISTS 和 IN 子查询用 `NativeQuerySubquery` 交接。关联列保留词法深度、输入位置和字段 ID，只在表达式子查询中向外查找。父子块分别绑定时用内部类型参数表示对另一作用域的引用，客户端不能传入参数。IN 左值在绑定时保留原始类型，再按 DuckDB 的 ANY 规则用 `TryGetMaxLogicalType` 确定比较类型。Master 收到完整的比较谓词及外层 NOT，保留空集、NULL 和重复值语义。非关联标量子查询多行时由执行层返回 `21000: SCALAR_SUBQUERY_TOO_MANY_ROWS`。
   - USING 和 NATURAL JOIN 采用 DuckDB `bind_joinref.cpp` 生成的等值条件和合并键，保留 FULL JOIN 两侧键的 COALESCE。WHERE 和 HAVING 分别作用于聚合前后，FILTER 只附在所属聚合或窗口调用上。
   - 逗号连接和 CROSS JOIN 经 `plan_joinref.cpp` 绑定为交叉积。NativeQuery 要求非叶连接含有条件，因此用 INNER JOIN ON TRUE 表达交叉积，原 WHERE 留在所属查询块。普通 BETWEEN 沿用 `bind_between_expression.cpp` 生成的两次含端点比较，不自行复制需要单次求值的输入。常量 IN 列表沿用 `bind_operator_expression.cpp` 的公共类型和转换。DuckDB 的 LIKE 默认无转义字符，交接时显式传入空转义串。
   - 窗口保留分区键、排序键、NULL 位置、帧和排除规则。数值 RANGE 按 `bind_window_expression.cpp` 记录的排序方向和转换匹配原始偏移量，避免再次对已计算的端点加减。NTILE 沿用现有 INTEGER 桶数和槽位，在引用处转回 DuckDB 的 BIGINT。
   - 按 `plan_select_node.cpp` 的顺序，将含 QUALIFY 的 SELECT 表达为两个既有查询块。内层计算窗口和过滤条件，外层过滤后再计算最终投影、去重、排序和分页。DISTINCT ON 使用绑定的目标表达式和同一组排序键，避免重复使用 `plan_query_node.cpp` 复制到去重算子的排序。
   - 按 `plan_select_node.cpp` 和 `base_select_binder.cpp` 的分组键位置交接分组集，保留集合顺序、重复项、空集合及省略键产生的 NULL。GROUPING 的参数顺序决定掩码位序。现有 INTEGER 掩码最多使用 31 位，在引用处恢复 DuckDB 的 BIGINT 结果。
   - DuckDB 的 `arithmetic.cpp` 会按物理存储宽度和小数位数调整 DECIMAL 操作数。Master 重新绑定加、减、乘时需要原始逻辑类型。前端对照 `GetLogicalArguments()` 仅移除绑定器添加的外层转换，保留用户显式转换和原结果类型。
   - 集合分支先独立绑定，再由 DuckDB 根据分支输出结构确定公共类型和排序列。按 `bind_setop_node.cpp` 保留分支的无类型 NULL，遇到同位置有类型的列时向下补齐类型，所有分支均为裸 NULL 时沿用 DuckDB 的 INTEGER 默认值。连续 UNION 按顺序组成二元块，外层排序与分页保留在集合根块。
4. Master 复核角色、来源和快照，沿现有生产链规划和执行。客户端保存查询编号、游标和下一批序号，Master 持有查询与游标状态。副本失效时通过其他副本继续消费，同一提交不能因断线而重复执行。详见[前端接口](../reference/protocols/frontend-master.md#duckdb-client)。

上游依据为 DuckDB v2.0.0 的 `src/parser/parser.cpp`、`src/main/client_context.cpp`、`src/planner/planner.cpp`、`src/planner/binder/tableref/bind_basetableref.cpp` 和 `test/common/test_parser_statement.cpp`、`test/api/test_bind_statement.cpp`。使用底层 Planner 保留列绑定和表达式树，避免仅凭结果签名推导计划。只允许固定来源，不触发文件替代扫描。查询转换对照同一版本 Binder 的 `bind_cte_node.cpp`、`bind_columnref_expression.cpp`、`bind_subquery_expression.cpp`、`plan_select_node.cpp`、`bind_window_expression.cpp` 和 `bind_setop_node.cpp`。前端保留作用域与子查询描述，把去关联和物理计划选择留给后端。

## PostgreSQL 兼容前端

本文细化[总体设计](README.md)的前端职责：PG 完成协议、会话、解析绑定、权限和改写；adapter 交接 owned 查询语义；master 沿 C++ Spark 链完成全局规划，并使用固定 DuckDB 绑定计算语义；Worker 执行固定片段。实际支持与限制见[能力矩阵](../development/capabilities.md)。

## 1. 目标和边界

业务查询默认从 analyze/rewrite 后、业务 `standard_planner` 前交接 owned Query，
经 NativeQuery 进入 master 的 C++ Spark 规划链。PG 的 PlannedStmt 承载权限、Describe、缓存和 Portal 元数据。
业务准备和缓存失效后的重新规划使用同一原生入口；非业务系统查询保留 PG planner。入口选择不因能力拒绝或执行错误自动改变。

### 原生 Query 入口

adapter 从 analyze/rewrite 后的 Query 导出 NativeQuery，SourceBinding 独立描述来源与写入目标。它与语句公开结果、OpenResult 返回的 ResultDescriptor 采用同一套[逻辑字段定义](types.md#type-model)。PG 的 PlannedStmt 是权限、Describe、缓存和 Portal 的外壳，不是后端业务计算计划；PG 及其适配器不链接 DuckDB。公共传输描述只包含 owned 值，不包含 PG 指针、OID 内存结构、DuckDB 对象或运行句柄。

只读视图查询先保留原始函数权限，再等 PostgreSQL 展开视图后判定业务归属。改写后的权限节点由 PG 检查，默认以视图所有者身份核对基表权限，`security_invoker` 则核对调用者权限。规划器同时补收集改写展开的函数权限，Portal 在重新绑定时按原有合同复验。只有改写后指向已映射业务来源的视图进入原生执行。[PostgreSQL 17 视图权限](https://www.postgresql.org/docs/17/sql-createview.html#SQL-CREATEVIEW-NOTES)

master 将受检描述交给生产 C++ Spark 规划链，按[物理计划设计](physical-plan.md)形成分布式方案。DuckDB 负责 Task 内原生计算。前端不按 SQL 形状指定 Stage 数量、Join 算法、聚合分解或 Exchange 复用，物理策略由后端在完整输入域和类型证明下选择。

#### 作用域、字段与关系边界

查询块保留词法 parent、来源身份、局部输入、输出位置和共享定义身份。显示别名不能替代绑定身份；外引用解析必须遵守词法层级和同名遮蔽。派生表、CTE、集合分支及嵌套排序/切片保留各自作用域，不通过扁平化丢失求值边界。普通派生关系不强制物化，显式 MATERIALIZED 的共享求值要求交给原生规划保留。

递归子查询优化只继承其词法位置可见的 CTE 定义，各引用保留独立输出绑定，外层规划负责降低共享定义。

Join 分别保存 ON 与 WHERE，外连接的可空性扩宽不改变来源 Schema。USING/NATURAL/Join alias 沿 PG 已绑定列序与表达式展开，保留 FULL COALESCE 和 nullingrels。子查询保存 Scalar/EXISTS/ANY/ALL 的完整 test 与捕获身份，由原生 Binder 去关联；不能先把相关 RHS 拆成独立查询定型，也不从 PG SubPlan 选择后端算法。NULL、重复行、标量多行错误与空全局聚合语义不能因分布式切分改变。

#### 类型、参数与结果签名

分析和 Describe 使用同一 metadata-only builder，默认从完整词法 root 观察所需作用域。仅当子树能证明没有外层绑定依赖时，允许中间类型观察或集合探测以该子树为根。完整词法图的权限、参数、映射和固定来源检查以及最终整树复核仍须执行；不执行数据、不调度 Task。来源固定合同仍由连接注册表持有，builder 直接生成私有表函数引用及必要的逻辑列投影，不经 Relation 的预绑定或临时视图 DDL。每个来源 occurrence 拥有独立 parsed 节点，保留原作用域别名；内部物理列显式限定来源别名，避免意外捕获外层列。正式 `CreatePlan`/Binder 及后续 PG 类型回写不变。VALUES 的共同列类型由真实 cell CAST/typed NULL 参与原生绑定，不能先用名义输入 Schema 强制转换；子查询、集合和派生引用沿结果重绑。前端不得另写一套仅供 Describe 的类型公式。

用户显式 CAST 必须保留，不能因 PG 原定型时它恰好无操作而丢失。派生类型变化后的隐式共同类型转换由原生 Binder 重新确定；显式 CAST 不适用该处理。未定标 NUMERIC NULL、公开整数/DECIMAL 边界及 RANGE 精确载荷沿[类型设计](types.md)与[SQL 转换契约](../reference/sql-foundations.md)处理。

缓存模板只保存描述和类型化参数位置；每个 Portal 的 Bind 拥有当前解码参数值，Execute 核验固定结果签名。首次执行刷新来源并核对 Schema，后续取批和重试沿同一执行上下文，不重新解释缓存语义或读取 latest。

#### 顺序、集合与生成器

ORDER BY 保留方向、NULL 顺序和隐藏键；LIMIT/OFFSET、WITH TIES 与 DISTINCT ON 保留全局消费和选行边界。无 ORDER BY 不承诺固定子集或文件顺序。集合操作保存 ALL/DISTINCT、分支出现次数、输出槽映射与公共类型，不能通过分区局部去重改变全局重复次数。

生成器与 ProjectSet 显式保存 seed、展开阶段、结果类型及端点/步长语义；分组、窗口、排序与 DISTINCT ON 的引用决定展开顺序。DISTINCT ON 无显式 ORDER 时先展开再选组；有显式 ORDER 且未引用 SRF 时先选 seed 再展开。生成器不能按来源分区重复执行同一完整 seed，不能把支持一个 SRF 推广为通用 zip 或相关 LATERAL。

具体描述字段、版本和拒绝规则由[frontend–master 协议](../reference/protocols/frontend-master.md)维护，前端不复制版本演进表。未支持形态明确拒绝，不回退 PG Executor 或另一条查询编译链。

### 原生规划诊断与 Explain

所有新业务准备使用同一原生 Analyzer。未支持的形状、权限错误、固定来源漂移和执行错误均不触发跨路径重提。
有效的缓存原生 generic 计划按载荷执行；非业务系统查询保留 PG planner。

PG 原生入口对形状、参数和聚合资格给出阶段与稳定拒绝代码；master 的
`NativeQueryPlanningError` 为已明确分类的计划拒绝保留 phase、code 和原始 reason。
阶段包括 query_validation、source_binding、expression_adapter、native_binding 与 distributed_planning。
固定来源身份/Schema/快照错误与不支持的来源分别标识，不能据此自动回退或重试。
未知 DuckDB/系统异常保持原异常类型，不从消息文本猜测 SQLSTATE；PG 自身权限错误保持原 SQLSTATE。

普通原生 `EXPLAIN` 刷新读取上下文、适配当前参数并调用 master 的只规划 `explain_plan`：
复用正常 resolver 的授权、固定来源和编译，展示真实 Stage、Exchange 与 strategy reason。
该请求不创建 Query 身份、不进入调度队列，也不申请 Worker、执行任务或发布结果。
Explain 明确标注 Worker 能力尚未检查；版本门槛仍在实际派发前核验。
`EXPLAIN ANALYZE` 展示当前参数的初始规划，再沿正常 Portal 执行并统计结果；
它不是 AQE 最终运行计划，也不在执行错误后回退重提。
普通业务 Explain 使用同一类型化请求。SELECT 与 INSERT 都经现有 Statement 解码；INSERT 只解释其中的输入查询，标注 `Planning Scope: INSERT source query`，不展示目标发布或提交计划，也不执行写入。`EXPLAIN ANALYZE INSERT` 继续明确拒绝。
接口及大小限制见[frontend–master 协议](../reference/protocols/frontend-master.md#只规划解释-v1)，
实现与选定验证见[诊断记录](../work-items/native-planning-diagnostics.md)。

真实 PostgreSQL 17.4 服务及 backend 进程保留连接、认证、协议、会话、解析、绑定、改写及已采用的前端规范化。关系优化、分布式物理规划和 AQE 由 master 的 C++ Spark 链承担，DuckDB 提供计算语义绑定与 Worker 局部计算；本设计不接入 JVM Catalyst/Spark Driver/Executor 或 JNI 计算路径。业务查询编译后在 Portal 执行分派层接管，由 adapter 转公共计划交 lemo master/worker。PG 的本地执行、数据存储及事务不承担业务数据职责。PG 元信息/会话事务仍正常服务编译与协议。

PG core 适配须保持协议、缓存与 Portal 生命周期；跨模块接口变化遵守现有职责和契约，不由前端引入全局规划或执行权威。

## 2. 调用链与接管

Simple：exec_simple_query 解析消息后，通常经 analyze/rewrite、pg_plan_queries 生成本次计划。符合下文条件时可由 PG 会话提供计划。两条路径都在规划快照弹出后创建独立 Portal，沿 PortalDefineQuery → PortalStart → PortalRun 执行。

Extended：Parse 保存 Query/CachedPlanSource；Bind 经 GetCachedPlan 取得初始计划并调用 PortalStart；Describe 返回已固定结果类型；Execute 调用 PortalRun，未完成则 PortalSuspended，后续 Execute 继续原 Portal。

业务入口使用明确的外部执行标记与 Portal 策略。SELECT 使用带外部执行标记的 PG 计划外壳；受限 INSERT 经 PG 原生解析/绑定后，规划输入 SELECT 并附加固定目标契约及目标权限，业务入口不生成 PG ModifyTable，也不包装 CustomScan。PortalStart 在 ExecutorStart 之前分派：业务分支经 adapter 转公共计划、准备 Schema 和运行状态；PortalRun 由专属引擎提交/取批，不调用 PG Executor。普通 PG 本地系统查询继续原路径。业务计划进入 Executor 时 core 强制报错，禁止回退。

可缓存标记/描述与运行句柄分开，复制和缓存重建须验证。PlannedStmt 保存 externalExecution 与 externalBindings（编译期稳定表结构描述、全局排序要求及 converter 输出签名），不保存运行句柄；PortalStart 只从这些描述转换，不再次读取远端 head。Bind/Describe 不提交任务，首次实际 Execute 获取一次执行读取上下文、刷新固定版本并提交一次，分批/限行消费保持同一查询。

SELECT 的 Portal 准备直接读取本次 adapter 已生成 owned handle 的固定输出 Schema，完成描述构造后释放；不为读取 Schema 再对 wire 做一轮整图编解码。wire 复制和 PG 描述分配由 PG_TRY/PG_FINALLY 保证清理，运行对象仍按 Portal 独立建立，不跨缓存计划保存。

### 简单查询的会话计划复用

[PG 17.4 补丁](../../patches/postgresql/0001-portal-engine.patch)在简单协议的单条 SELECT 规划处查询后端私有回调。缺少回调、存在其他分析或规划 hook、[关闭复用](../reference/configuration.md#pg-会话参数)或条件不符时保留普通路径。扩展协议和显式 PREPARE 保留 PG 自身的准备与失效机制。

[复用入口](../../modules/frontend/postgres/src/pg/simple_plan.c)只处理 READ COMMITTED 自动提交、显式指定 Schema 且带固定表身份的映射表和受限语法树。排除视图、非整数常量、参数、显式转换、行锁和未通过不可变性检查的函数等。普通语句必须重新解析。相同文本不足以证明绑定相同，例如日期字面量受 DateStyle 影响，未限定表名可能被新建的同名表遮蔽。

- 首次仍分析、改写、规划并执行原始查询。PG 的 CreateCachedPlan、CompleteCachedPlan 和 SaveCachedPlan 保存可失效的分析副本，首次重复提交时由 GetCachedPlan 建立通用计划。
- 每次复用都核对文本、原始语法树、角色、搜索路径、Master 端点、分区配置、PG 查询标识计算状态与失效状态。出现共享失效消息即保守放弃。PG 重新获取规划和执行锁后再次检查，复核来源映射及 Schema 使用权限。失效后普通提交允许新的输出描述。
- 仅在当前后端轮换保存 16 个条目，限 8192 字节 SQL、16 个表引用。分析与通用计划各自在准入时检查其上下文分配量，超过 512 KiB 则放弃对应复用。瞬时引用受 ResourceOwner 保护，复制到本次消息后释放。执行错误和取消按原出口处理，不能自动重提。

每次执行仍须复核函数、表和列权限，检查映射及签名，并按下文刷新来源。提交后的事务、调度、结果与清理均独立。会话缓存不保存 Portal、运行句柄或查询结果。

### 来源描述与执行读取的生命周期

普通 SELECT 在分析根作用域时将本次使用的来源描述暂存在原始查询树上。PostgreSQL 17.4 的 [Query 补丁](../../patches/postgresql/0001-portal-engine.patch)用 `copy_as(NIL)` 在 `copyObject` 时清空 `externalSourceBindings`，该字段也不参与结构比较、查询指纹及读写序列化。即使同一条 Simple Query 消息中的 PREPARE 和 EXECUTE 共享命令编号与语句时间，复制出的查询树也会重新获取规划描述。持久化视图不保存这些描述。PG 服务与前端模块须使用同一补丁构建。

规划时，[adapter](../../modules/frontend/postgres/src/pg/plan_adapter.c) 核对本地事务、命令编号、语句开始时间、角色 OID 和名称、Master 端点及按出现顺序排列的关系 OID 和来源名称。匹配时复用分析描述，省去规划时的 `ReadContext`。缺失或上下文不符时仍走原有来源读取。权限、逐个关系的映射、表身份和 Schema 检查始终执行，校验失败直接拒绝。INSERT 输入不走此复用路径。构建 Portal 缓存时仅保留原有绑定和查询树，去掉根上的分析描述。首次 Execute 仍刷新来源，不能用分析描述代替执行快照。

绑定描述与本次执行版本分开：`get_bindings` 在无缓存种子时通过 `read_context` 取得来源，缓存种子路径复核 PG 映射；首次实际执行由网关刷新来源及写入目标，保持原 Schema 与稳定表身份，master 再校验固定身份。具有固定来源身份的 PG 映射保存 table_id；同名重建须显式刷新映射并重新准备，不能仅凭 Schema 相同自动接管新表。Describe/PortalStart 不提交计算，但不能据此声称所有元信息访问都无 pin 副作用。

PG 的 `Context`/owned plan 和 Portal 运行 Session 只拥有本地对象或远端 Query/游标身份。`lemo_pg_context_free` 不结束 TM 事务；Session 清理的 cancel/close_result/release 也不携带来源事务身份。Query 消费租约只兜底查询与结果清理，不能用来证明来源 pin 已退出。来源保护、resident 的持久作用域及退出确认统一见[读取生命周期](metadata.md#描述版本与读取持有)。

绑定失败、断线或 backend 被杀不能作为来源持有已释放的证据；提交结果未知仍按原 Query 身份核对，不通过换请求刷新版本来继续同一次执行。PG 本地事务结束不承担内部/外部来源的文件回收职责。

## 3. 分层与所有权

- PG core 补丁：Portal 策略、分派回调、业务计划标记、Executor 围栏、清理及 EXPLAIN 分派。
- resident.c：PG hook、业务归属、权限和能力门禁、Foreign Table 元信息映射；保留改写/常量折叠前检查。
- plan_adapter.c：PG Query/Expr → owned C 描述；分析阶段调用共享定型并映射结果描述，执行准备阶段转换实际计划和参数。
- pg_adapter.cpp：owned native Query/分析描述、来源绑定、保存计划解码和 INSERT 包装；正常语义分析交固定 Binder。不拥有通用类型推导或关系优化实现。
- runtime.c：Portal 私有状态、结果描述/Slot、限行/EOF、DestReceiver 调用及幂等清理，无业务 EState/PlanState。
- pg_gateway.cpp：后端 RPC、固定上下文、查询/游标身份、批次序号、续租、取消和释放。
- 公共模块：类型、Schema、SourceSnapshot、查询计划/表达式和协议；Stage/Task 与运行状态仍归后端。

分析 hook 在 PG 缓存结果描述之前调用同一 C++ converter 的类型推导；以合法 PG coercion 节点映射输出 OID/NUMERIC typmod，保持 PG 函数签名及 sort/group 元数据正确，保留原始 SQL 和来源定义。输出签名随缓存计划保留，最终公共投影显式恢复该签名，防止 PG 常量折叠缩窄结果精度；Portal 再从公共输出 Schema 映射同一描述，语句 Describe、Portal Describe 和实际返回不得各选一套结果规则。编译和定型不提交任务，不绑定 Worker/Attempt。整数及 DECIMAL `/` 按采用的 DuckDB 规则转换为 DOUBLE 运算；AVG 的公共结果签名与降低结果一致；SUM/COUNT 状态及 NULL 保护由 master 构造，复用须保留完整聚合身份。

两段 adapter 控制 PG ERROR/longjmp 和 C++ 异常边界。PG 指针、OID 和回调不跨服务；C++ 异常在窄 ABI 内捕获，后台线程不调用 PG API。

聚合适配保留原函数身份、参数、DISTINCT、FILTER、类型与可空性，结果签名须与缓存 Describe 和 Portal 一致。master 按完整聚合调用与参数身份建立状态、降低 FILTER 和 AVG 等关系语义，不能将普通 COUNT 与 COUNT DISTINCT 合并。分布、完整组与 partial/merge 选择归 master；具体聚合签名、去重、窗口及参数组合的支持范围由[能力矩阵](../development/capabilities.md)和[聚合契约](../reference/aggregation.md)维护。编译期语义由 NativeQuery 交固定 Binder 处理，Worker 只接受固定输入的 NativeTaskFragment，版本按实际能力选择。

<a id="semantic-admission"></a>
### 类型语义接入与方言规范化（目标）

类型/局部计算采用[标准设计的固定DuckDB基准](README.md#type-computation-contract)；本节只细化PG接入，已登记兼容差异与待明确项见[差异清单](../reference/type-semantics-differences.md#semantic-baseline-migration)。PG可解析某种SQL或DuckDB存在同名函数均不构成准入证明。

1. **解析/绑定。** PG保留名称解析、参数推断、重载和权限。adapter核对其绑定是否能准确表达采用的语义；需要不同参数/结果规则时在相关PG折叠和缓存Describe前通过合法coercion/函数绑定规范化。若PG原生绑定过早拒绝所需签名，须明确增加对应前端绑定入口/补丁或继续拒绝，不假定后置adapter可以补救解析失败。不篡改原始SQL或来源列定义。
2. **统一定型。** 公共推导固定输入/结果、共同类型、CAST和nullable，再映射PG OID/typmod及sort/group属性。Statement Describe、Portal Describe和实际返回共用该签名；绑定参数不得使返回Schema随值改变，依赖参数值才能决定返回类型的签名须限制或重编译并遵守协议。无对应PG类型/编码的新类型须先完成映射或拒绝，不用text冒充。
3. **常量与求值。** 先审计PG analyze/rewrite/planner各阶段的常量折叠和函数内联，再确定最早必要的规范化点。对数值舍入、除零、文本locale等差异，常量/列/参数应满足同一采用规则；不能通过先执行未知用户函数来验证。CASE/FILTER等受保护分支和函数参数求值次数必须保留；未能证明一致的入口明确限制。
   聚合参数、FILTER、DISTINCT 与显式消费边界须保持[既定求值语义](../reference/sql-foundations.md#aggregate-input-evaluation)；不得由前端规范化提前计算受保护表达式。SQL 显式排序/截断和 MATERIALIZED 共享边界必须保留。
4. **会话与方言。** 方言别名、语法糖及默认参数在前端解析/规范化，公共计划保存解析后函数身份和精确类型；有语义影响的timezone、collation、日期解析等上下文按实际能力固定并随计划/执行传递，或在前端限制。缓存键/依赖及重放核对相关上下文；Worker不从本机会话重新猜方言，不解释业务SQL。PG 入口将 OID 和 typmod 映射到 Lemo 逻辑声明。现有 Spark SQL 入口在[适配层](../../modules/frontend/spark_sql/src/adapter.cpp)处理类型名称和赋值约束，复用同一份逻辑字段。各方言的运算规则另行验收。
5. **来源与输出。** Catalog/原生外部格式提供固定Schema与字段身份；PG OID/typmod只是该Schema的接入表示。各来源读写能力分别登记，参数解码、文本/二进制结果编码处理NULL、非有限值及精度，不把传输格式误当计算语义。PG本地系统/会话查询继续原生PG执行，其范围与远端业务计算清楚区分。
6. **函数与依赖。** 内置函数保留原声明ACL身份；安全SQL UDF仅在依赖/权限完成且可证明安全时展开为公共表达式。CREATE OR REPLACE、撤权、search_path及相关Schema变更要触发失效或执行前拒绝；原生UDF解析出实现摘要交Worker核对。定义权威、缓存失效和持久重放未闭环前不开放通用注册。

当前分析hook与Portal已共用部分公共推导并保存结果签名，但这不证明所有PG绑定/折叠都采用了目标语义。后续分别验证Simple/Extended、常量/列/参数、两种Describe、文本/二进制返回、上下文变更及替换/撤权；Bind/Describe不调度计算，业务执行不回退PG Executor。

### 3.1 PG 描述到 C++ 关系语义

adapter 保留绑定身份、作用域、表达式、聚合/FILTER、窗口、集合、切片与显式兼容求值边界；PG 负责原权限与缓存依赖。master 在 Catalyst 中分析和优化关系计划，按适用条件改写相关子查询。DuckDB 提供计算语义绑定和 Task 内计算。必要降低不受可选优化开关控制。

跨 ABI 和服务只交接 owned 值。PG 接受 SQL、adapter 可以表示以及后端可以执行是不同能力门槛，均须明确校验；不能由其中一层支持推断整条链路支持。函数别名及隐式转换的适配不得改变用户显式 CAST、NULL/重复语义、捕获层级和错误边界。

### 3.2 自有计划到物理执行与 AQE

NativeQuery 是前端交接描述，不是第二套逻辑优化图。master 从 NativeQuery 构造 Catalyst 逻辑计划，经优化后选择 SparkPlan，准备分布与排序合同，具体化 RDD 并展开 Stage/Task。字段、来源及逻辑区域的关联必须跨层保留，frontend 不决定分区、Worker 或有效输出。细节统一见[规划内核集成](planning.md)、[数据分层](data-description.md)和[物理计划](physical-plan.md)。

AQE 在 master 使用当前有效物化结果修订未执行部分，保持固定来源、字段、完整计算域与选中输出权威。Worker 的局部优化不改变全局分布；frontend 不重提 SQL 实现自适应。更广重规划属于待明确目标，须先闭合物化关联、激活及失败边界，见[master 设计](master.md#adaptive-plan-evolution)。

## 4. Portal、结果及取消

Portal 持有独立引擎状态而非 QueryDesc/EState。结果通过公共类型转换为 PG Datum/虚拟 Slot，调用 DestReceiver startup/receiveSlot/shutdown，复用 PG 文本/二进制与 RowDescription。CommandComplete、PortalSuspended、Sync/ReadyForQuery 继续由原生协议循环发送。

每次 Execute 不超过限行，保留未消费批次，明确 EOF；重复 Execute 不重新提交。描述类型在 Parse/Describe 前固定，执行时核对全部来源 Schema/字段身份。权限在执行准备及首次提交前显式复核。

等待循环处理 CHECK_FOR_INTERRUPTS，不在信号处理器中 RPC。PortalFailed、Close、事务/子事务回滚、断线及退出均执行远端清理；失败不能照搬 PG Executor 的“靠本地事务回收”假设。先摘除句柄，再按下表清理，错误不覆盖原错误。backend SIGKILL 由 master 租约兜底。

### Portal、辅助线程与错误出口

| 边界 | 所有者与要求 |
|---|---|
| 缓存计划 → Portal | PG 保存可复制标记/描述；PortalStart 建立本 Portal 的 owned 计划、参数副本及结果描述，不缓存 Session 指针 |
| Portal → 首次执行 | 实际正向取数或写执行前检查权限与允许的事务模式，再创建 Session；取数次数为零不等于 SQL 的 LIMIT 0，两者不能用同一副作用假设替代 |
| PG backend → 网络辅助线程 | 窄 C ABI 转自有值并捕获异常；辅助线程不调用 PG API、继承屏蔽信号，完成通知只唤醒 backend，不携带 RPC 成功权威 |
| 执行错误 → PG | 结构化 SQLSTATE 在原边界保持；未知错误不按文本猜类型，计算、提交未知和消费失败分别报告 |
| Portal 结束/失败 → 清理 | 先摘除本地句柄，等待辅助线程完成清理。SELECT 已确认成功、打开游标并发布校验通过的 EOF 批次且辅助线程无错误时，省去只会返回 terminal 的 CancelQuery。其余有查询身份的路径仍先请求取消。已打开的游标均先 CloseResult，再 ReleaseQuery。来源 pin 另按元信息合同处理 |

结果批次重放只覆盖当前游标最近序号，不提供客户端事务级 exactly-once 或跨断线恢复。SELECT 消费错误不重跑已成功执行；内部 INSERT 中断可能处于原生提交结果未知，须保留 operation 核对，不能由 PG ROLLBACK 宣称业务回滚。

现有关系/函数 ACL 检查和 PG 缓存依赖分别承担权限与失效，不构成任意 UDF/远程身份系统已完成的证明。参数、两种 Describe、缓存失效与来源刷新须保持同一类型签名；尚未闭合的会话语义、函数替换/撤权组合仍由[类型语义差异](../reference/type-semantics-differences.md#semantic-baseline-migration)及[函数准入](../reference/sql-foundations.md#函数内联与尚未实现的扩展)界定。

### 完成通知、消费背压与取消

EOF 表示远端已交付最后一批，PG 可能仍在逐行消费。即使最后一批非空，也只在 Session 退出时关闭和释放，Portal 挂起期间继续续租。关闭失败仍尝试释放原查询，最多三次。未收到提交回复时没有可清理的查询身份，不重提。

SQL 完成复用 Master 的 WaitQuery：终态变化立即回复，到达等待期限返回当前状态以继续观察/续租。CLI cluster-sql 同样使用 WaitQuery，成功后只获取一次 artifact 描述，不再每100ms查询状态。通信失败的50→100→200→250ms退避、连续10秒失败预算及独立RPC deadline保留，等待到期不等于SQL失败。

Session 保留一个辅助线程，使用完成通知和下一次续租的绝对期限等待，不再每100ms检查进展。一次只允许一个在途 FetchBatch，等待长Fetch时仍可按原1秒周期续消费租约；当前批次未消费时不发下一批。lemo_pg_session_next 在锁内归还批次、登记需求并通知。公共 FetchBatch 只接受 batch/error，旧25ms Pending重试分支删除；内部延期回复标记仍由QueryService拥有。序号、最近批次重放、Fetch限额和Worker读取并发不变。

Query ID分配、批次就绪及失败先发布状态再写完成管道。尚无批次时，poll在状态锁内取走通知，backend随后核对Query ID；有批次/失败时保持可读，直到消费者确认，通知先于等待不会丢失。PG只等待有效FD、自己的latch及postmaster死亡，不再用20ms超时发现进展；Describe/Explain等现有完成FD调用者共用该等待。缺失FD是错误，不以旧定时轮询兜底。辅助线程不调用PG API，PG中断和statement timeout继续由backend处理。

Session关闭先设置停止围栏，再取消所属的观察/Fetch RPC并唤醒辅助线程；Fetch回调退出后才销毁其捕获状态。结果游标显式close先发本地取消通知，中断所属Master→Worker ReadResult，等待fetch退出再关闭Worker读者。取消一个前端Fetch观察者或其deadline不取消共享读取，不提前释放服务器延期名额；保持同序号重试合同。关闭后的迟到结果不发布，不把成功SQL重跑，也不将内部INSERT的结果未知解释为回滚；清理RPC使用独立生命周期通道及原有超时/重试。

机制核对：Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 JobWaiter、SparkContext.submitJob、RDD.toLocalIterator，以及JobCancellationSuite的job group隔离与部分缓存拒绝；采用完成Promise、按需求推进和异步取消，保留lemo有界批次而非整分区收集。PostgreSQL 17.4的latch.h、latch.c、pqcomm.c规定先清通知再查状态、FD/latch阻塞及可中断输出；test_shm_mq的worker与SQL场景提供消息/停止交接参照。gRPC v1.76.0（`f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`）的server_callback.h生命周期、ClientContext.TryCancel与ClientCallbackEnd2endTest.CancelRpcBeforeStart支持单RPC取消及完成回调后回收。未运行上游测试；本地测试结果以交付报告解释，不声称已证明集群性能提升。

<a id="result-fetch-followup"></a>
### 查询结果获取待办

以下两项由前端设计维护，工作线待分配，总览待同步。基于 `1b0f3370` 静态核对，均为 Task，待讨论、未实施、未验收。现有[结果游标合同](../reference/protocols/frontend-master.md#分区结果与结果游标)继续有效，尚无性能对照数据。

<a id="pg-result-prefetch"></a>
**PG-RESULT-PREFETCH · 评估 PG 单批预取（frontend，证据缺口，L2）**

[Portal](../../modules/frontend/postgres/src/pg/runtime.c) 消费完当前批次才通知 [Session](../../modules/frontend/postgres/src/pg_session.hpp) 请求下一批。多批查询的取数与 PG 转换、发送串行，单批查询没有这段批间等待。先在相同批次限制下对照快慢客户端，分别测量查询成功到首行、完整消费耗时、RPC 次数和峰值内存。

参考 Doris 4.1.3 [ResultReceiverConsumer](https://github.com/apache/doris/blob/4.1.3/fe/fe-core/src/main/java/org/apache/doris/qe/ResultReceiverConsumer.java#L93-L126)，评估当前批接收校验后最多提前请求一批。以明确收益与额外内存、无效读取代价，给出是否调整按需取数合同的结论为完成条件。须覆盖限行挂起、超大行分片、丢回复重放、预取错误交付时点、取消和 EOF，保持单个在途序号。跨分区并行准备可另参考 Spark 4.0.1 [按序发送分区结果](https://github.com/apache/spark/blob/v4.0.1/sql/connect/server/src/main/scala/org/apache/spark/sql/connect/execution/SparkConnectPlanExecution.scala#L164-L230)，不纳入单批预取。

<a id="web-result-preview"></a>
**WEB-RESULT-PREVIEW · 评估 Web 按需预览（application/console、frontend、query，静态风险，L3）**

[控制台](../../modules/application/console/server.py) 只保留最多 100 行、1 MiB 的预览，但在 DuckDB 和 PG 入口都读完全部行并计数。两个入口的[CSV 下载](../../modules/application/console/resident.py) 按同一查询 ID 从头再读，未重跑 SQL。大结果即使只看预览也要等待全部消费。DuckDB 和 PG 都在消费完末批后才交接保留租约，提前停止读取可能遗漏后续转换错误或释放下载所需的结果。

由控制台与结果生命周期维护者先明确精确总行数来源、预览成功与后续行错误的关系、游标关闭和租约交接条件。以形成可验收的按需预览方案或明确保留全量消费的理由为完成条件。核验空结果、超预览预算、尾部转换失败、重复下载、断连与过期，按[现有下载用例](../../scripts/test_console_resident.py)对照预览读取量和完整 CSV。

两项均不改变[结果发布与保留](../reference/result-storage.md#result-publication-handoff)。若考虑交互查询在发布前流式返回，须另行讨论已交付行与 Attempt 重试、慢客户端反压和结果重开的取舍。

## 5. 旁路与范围

普通业务 EXPLAIN 转换/展示但不提交；EXPLAIN ANALYZE 经专属路径远端执行，不调用本地 Executor。SQL PREPARE/EXECUTE 与前向 DECLARE/FETCH/CLOSE 接入 Portal 分派；SCROLL/WITH HOLD、SPI/函数包装、COPY/CTAS 等未支持路径明确拒绝，不退回本地业务扫描或写入。

外部参数沿用 PG 类型推断、Bind 文本/二进制解码及 SQL PREPARE/EXECUTE 的 ParamListInfo。PG 初始规划不使用绑定值做常量折叠，避免 NULL/false 折叠改变支持形状。分析后先做值无关的类型及表达式检查；PortalStart 的 adapter 将 PARAM_EXTERN 复制为 Portal 私有的带类型 Const，再转换成公共计划常量。共享 Query/PlannedStmt 不被改写，也不携带运行绑定值；不同 Portal 独立，后续 Execute 沿用已转换计划与同一次后端查询。PG Result 的参数门控条件转换为公共过滤条件，不调用 PG ExecQual。PARAM_EXEC 按生产者定义作用域与完整捕获位置转换为 owned 绑定；缺失、类型不匹配、越界作用域或不支持类型明确报错。

参数层沿用公共类型、表达式和固定读取边界，具体签名与限制见[能力矩阵](../development/capabilities.md)及[参数操作](../guides/deployment/frontend.md#外部参数)。参数复制、wire 和错误清理由 Portal 内存上下文与清理回调管理；Bind/Describe 不提交计算。TableDefinition 的历史物理字段保留兼容，公共出站计划仍拒绝物理来源；这不等于已完全拆分逻辑/物理表类型。

### 5.1 内部表 SELECT 与单语句 INSERT

内部表使用已有 Foreign Table 映射及固定读取上下文。入口按注册选择标准 Iceberg 内表的独立服务，或旧自有格式 InternalTableFormat；PG 不理解具体快照编码。INSERT 首期只接受完整有序目标列、精确类型的受支持 SELECT；目标必须注册为内部表，Iceberg 路径还复核内部 Catalog 和受管归属。PG 解析绑定原始 INSERT，检查目标 INSERT 和输入 SELECT 权限；adapter 规划输入 SELECT，保存只含逻辑名称、Schema 和固定版本的目标 binding，目标权限追加到 PlannedStmt 并在实际 Execute 复核。目标 trigger/rule/check constraint、默认/生成列展开、RETURNING、ON CONFLICT 和 VALUES 在该 INSERT 路径明确拒绝，不落回 PG Executor/FDW writer。

原生输入 SELECT 保留计算签名，目标 Schema 独立映射，Worker 按 [Task 表输出合同](../reference/protocols/task.md#task76受管表候选写入)写出。标准受管内表另有受限 COW DELETE 和 UPDATE，adapter 在其各自入口核对语句形状及权限；操作范围见[内部表指南](../guides/tables/internal.md)。

公共 StatementPlan 包含 NativeQuery、可选单一目标和对应写入模式的约束。PortalStart/Bind/Describe 只适配并固定输出描述，INSERT 返回 NoData。首次实际 Execute 按当前执行上下文刷新输入及目标版本、检查 Schema，然后提交一次。PG 预先生成独立写入 operation ID，提交后使用 master 返回的查询 ID 观察和取消；首次提交回复丢失不自动重发，仍保留 operation 供事务核对。master 使用入口注入的写入解析/发布回调，执行已有 WriteTable sink、选择有效 Attempt，再交内部 transaction；不在 master 内解释原生事务或链接事务实现。持久回执确认后才返回 INSERT 0 N。append 的并发重试由内部 transaction 承接；PG 校验同一 operation/table ID 及提交版本大于固定目标版本，允许多轮追加后得到更大的 revision。查询输入仍保持固定快照。同一 Portal 重复 Execute 不重复提交，未显式设置操作 ID 时，新的 PREPARE Execute 使用新操作身份。

内部 INSERT 只允许 writable autocommit、READ COMMITTED；显式事务及多语句 Simple Query 批次拒绝，不把 PG COMMIT/ROLLBACK 绑定为内部表事务。普通 EXPLAIN 无副作用；EXPLAIN ANALYZE INSERT 拒绝。业务 Executor 和 CustomScan 计数继续为零。

取消与发布在 master 的查询锁下裁决，进入 publication 之前可取消；进入之后 RPC 在锁外进行，取消、消费租约和正常停止不能把已提交结果改成 cancelled。写入中断或提交确认未知保守报告 08007 并保留操作 ID；版本冲突返回 40001。backend 最近操作身份可通过只读 lemo.session_last_write_operation 查询，在语句错误后保留；断连前已设置客户端操作 ID 的受管 Iceberg 写入可跨连接只读查询 TM 持久回执，查询身份由 PG 实例、数据库和有效角色限定。既有自动分配身份由管理员依据持久日志核对。未知不能据此换身份重写或删除文件。操作见[PG 断连后查询写入回执](../guides/tables/internal.md#pg-断连后查询写入回执)。

## cluster 目录恢复

[PG 启动入口](../../modules/frontend/postgres/runtime/pg_frontend.py)只从 `conf/` 读取持久配置，PGDATA 在 `tmp/` 重建。日志采用 PostgreSQL REL_17_4 的 `syslogger.c` 原生轮转，核对 `pg_ctl` 的 `001_start_stop.pl`、`002_status.pl` 启停与状态场景。Lemo 在现有后台恢复进程中按时间和数量清理已关闭日志，依据 `current_logfiles` 排除当前文件，无法确认时跳过。轮转阈值不构成硬容量上限，同秒轮转可能继续使用同名文件。上游测试未运行。具体周期见[部署指南](../guides/deployment/script.md#cluster-的本地目录与清理)。

接入 Catalog 的 cluster 支持一个活动的常驻 PG 目录。PG 仍负责认证、权限、依赖、事务和 OID 分配。Catalog 只保存经过加密和完整性校验的[目录投影](../../modules/frontend/postgres/src/pg/projection.h)。内容包括登录角色及验证器、成员关系、业务 Schema、lemo 外表和绑定选项、视图、对象与默认 ACL、DDL 来源标识、回执及恢复诊断。重建后通过稳定编号重新关联角色和命名空间，不能仅凭同名替代原身份。客户端显式写入 ID 在此模式按来源标识及有效角色的稳定编号隔离。PGDATA、会话参数、游标、临时表、普通 PG 堆表、任意扩展和用户函数不属于恢复格式。

[内部 RPC](../reference/protocols/frontend-master.md#pg-目录交接)经 Master 转送 Catalog。PG 在提交前锁定目录版本行，读取本次事务的最终目录状态，上传候选。回滚不会发布。PG 写入原生提交记录后、释放锁和返回成功前，按上一版本切换当前投影。若提交后无法确认发布，停止 PG 实例，重新启动按 Catalog 当前版本恢复。未确认的操作需要对账，不能盲目重跑。业务表已远端提交、PG 映射还未提交时继续使用原 [DDL 恢复机制](managed-tables.md)。确认远端 DDL 前，后台必须核对包含本地回执的目录版本已经发布。普通查询不写目录快照。初始管理员必须保持原名、可登录和超级用户权限。视图按依赖顺序重建，拒绝提交自引用和跨视图循环。重放授权时先恢复 Schema 权限，再处理表和列，保留原授权人及各对象的授权顺序。若原授权人之后失去 Schema USAGE，在隔离的恢复事务中仅为重放该条授权临时授予并立即撤销 USAGE。

上游核对 PostgreSQL REL_17_4 的 `xact.c` 中 CommitTransaction、`utility.c`、`user.c`、`aclchk.c`、`pg_namespace.c` 的角色、授权和命名空间创建路径，以及 pg_dumpall 的 dumpRoles、dumpRoleMembership、pg_dump 的 dumpNamespace、dumpTableSchema、getDependencies、pg_dump_sort.c 的 TopoSort、create_view.sql 的视图替换用例和 dumputils 的 buildACLCommands、buildDefaultACLCommands。参考 transactions.sql、create_role.sql、privileges.sql 的事务中止、角色继承、授权选项和撤权场景。保留 PG 原生角色和授权语义、先恢复对象再恢复权限的顺序，适配为受管目录的固定投影，未引入通用 PG 备份服务。核对 pg_ctl 的 001_start_stop.pl、002_status.pl 和 syslogger.c 的时间轮转与截断条件。上游测试仅阅读。

## 实现、操作与验证入口

当前实现分层见[前端参考](../reference/frontend.md)，部署和升级见[前端指南](../guides/deployment/frontend.md)，支持范围只在[能力矩阵](../development/capabilities.md)维护。协议见[frontend–master](../reference/protocols/frontend-master.md)，历史接入与验收见[工作项](../work-items/README.md)。

受管 Iceberg 新增可空列后，旧映射与旧 PREPARE 的新执行按完整 Schema 拒绝；管理员同步本地映射并重新准备。已有 Portal 固定原 metadata revision/Schema，继续由读取作用域保护。元信息 API 路径不实现跨独立 PG 实例的主动失效广播；SQL 新增列同步目标映射并采用原生 PG 缓存失效；具体合同见[元信息设计](managed-tables.md#内表新增可空列)。

SQL 新增可空列沿 Utility→owned DDL 控制请求→Master 来源授权→独立元信息服务提交，PG 原生目录事务和应用回执同步提交。一个 PG 后台恢复进程处理原 operation，不执行数据计算；固定内部控制 SQL 与用户 SQL 的权限/规划作用域分离。锁、事务限制、同名映射身份及恢复状态由[元信息设计](managed-tables.md#sql-新增可空列与-pg-映射恢复)拥有。配置数据库以外的 PG 数据库需独立部署恢复配置。

受管内表 DROP TABLE 复用相同控制链和 PG 恢复进程。PG 原生 RESTRICT 及映射删除先在未提交的目录事务内执行。远端提交后，本地持久提交删除和回执，原生关系失效通知使缓存计划重新验证。详见[内表 SQL DROP TABLE](managed-tables.md#内表-sql-drop-table)。
