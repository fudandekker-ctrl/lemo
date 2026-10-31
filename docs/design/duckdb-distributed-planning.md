# 目标方案：复用 DuckDB 规划内核，扩展分布式计算

状态：**整体改造仍为目标方案**。原始设计于 2026-10-29 按工作树基线
`47224538306dc4bdac89be23572d465426a0a515` 核对。用户确认的方向是尽量复用
DuckDB 的描述、分析、关系优化和局部执行，只为分布式计算增加必要机制。
原生规划桥接已从早期跨实例实验接入可选 PG Query→master/Stage→Worker 链路，
当前准入以[frontend](frontend.md#原生-query-入口)和[能力矩阵](../development/capabilities.md)为准；
默认原生入口的切换已实现；旧链隔离、物理能力收尾及最终验收仍在推进。早期实验范围和证据见[首片记录](../work-items/duckdb-native-fragment.md)。
后续 Task v6 / Worker 原生执行实现见[网络片段记录](../work-items/duckdb-native-network.md)。
原生图的输入分布需求分析见[分布记录](../work-items/duckdb-native-distribution.md)，
其后已增加显式两侧原生 Hash Join 的 Stage lowering 和覆盖校验，见
[Hash Stage 记录](../work-items/duckdb-native-hash-stage.md)；尚非任意完整原生图自动切分。
随后新增 `lower_native_query`：完整单 Join 原生图自动生成生产/消费片段与 Stage，
覆盖 Filter/Project 管线，见[自动切分记录](../work-items/duckdb-native-auto-stage.md)。
PG 已增加显式开关控制的 Query 首片入口，范围见[PG 接入记录](../work-items/pg-native-query.md)。
后续表达式与按 Portal 绑定参数见[参数记录](../work-items/pg-native-expressions-parameters.md)。
已增加单 Join 上方完整原生聚合：Hash Join 输出 Gather 后由一个 Task 执行聚合/HAVING，
见[聚合记录](../work-items/pg-native-aggregate-gather.md)。后续普通分组已增加按键 Hash
完整聚合，全局保留 Gather，见[分组 Hash 记录](../work-items/pg-native-grouped-hash.md)；
随后已增加受限 partial/final 状态路径，复用 DuckDB EXPORT_STATE、combine_aggr 和
finalize；不符合条件的聚合保留完整路径，见[分段聚合记录](../work-items/pg-native-partial-aggregate.md)。
现已对可证明沿用 INNER Join Hash 键的普通分组，将完整聚合融合进 Join 消费 Stage，
省去第二次 Exchange 和最终合并 Stage；未证明时沿用上述路径，见
[Exchange 复用记录](../work-items/native-exchange-reuse.md)。
PG 新业务编译默认使用原生 Query；不能把默认入口切换解释为整体迁移完成。
现行入口、依赖和协议仍按[总体设计](README.md)、[frontend](frontend.md)及
[模块参考](../reference/modules.md)执行。本提案不把尚未完成的迁移记为当前能力。

整体迁移已作为持续目标推进，当前剩余阶段、能力缺口与完成门槛见
[整体迁移跟踪](../work-items/native-planning-completion.md)。
LogicalPlan → 分布式 PhysicalPlan → Stage/Task → 执行的独立分层、物理节点与代码收敛，
统一维护于[分布式物理计划设计](physical-plan.md)。首期采用确定性规则，不建设复杂优化器；
W01～W07 首批源码和普通入口切换已写入，但尚未构建/测试；不能将既有 Dataset 路径能力或旧验证计入新链。

## 1. 决策与范围

1. 不再以自建完整 LogicalPlan、Analyzer、表达式及单机优化器为默认路线。
   首选直接复用固定 DuckDB 的 `SQLStatement` / `QueryNode`、Binder、Planner、
   `LogicalOperator`、Expression 和选定 Optimizer 流程。
2. cspark 负责固定全局来源、分布属性、网络成本、Exchange、分区、Stage/Task、
   Attempt 输出、恢复和 AQE。Spark 是这些分布式机制的主要源码参照；不再要求
   为复现 Catalyst 而重写 DuckDB 已提供的关系分析和优化。
3. PG 从 analyze/rewrite 后、业务 `standard_planner` 前的 Query 接入；
   协议、参数解码、权限、缓存、Describe、Portal 和系统查询仍由 PG 集成层承接。
4. 生产使用独立 NativeQuery / SourceBinding；旧 BoundPlan reader 和自有关系编译只留在测试 fixture 库。
   运行时目标是 DuckDB 原生逻辑计划，加 cspark 的来源、字段及分布式边界描述。
5. 本提案明确改变“master 规划不依赖 DuckDB”和“PG Plan 为最终业务翻译入口”的
   既有目标约束；不改变 Catalog、事务、Attempt 和有效输出的状态权威。
   依赖调整限于规划桥接模块，不让通用 transport、调度器或 PG core 依赖 DuckDB 内部类。

原始源码审计证明复用接口存在；后续首片验证了所用内部入口可以链接及部分片段可跨独立实例
重建，尚未证明跨进程传输、全部内部入口或全部旧 SQL 等价迁移。
第 10 节的门槛通过后才能切换生产路径。

## 2. 总体链路与职责

```text
PG Query / 其他前端结构
    → frontend adapter（语法/身份/方言映射）
    → DuckDB SQLStatement / QueryNode
    → DuckDB Planner::CreatePlan（绑定、规划及去关联）
    → Planner::Optimize（按分布式策略选定的优化）
    → 保留 ColumnBinding 的 DuckDB LogicalOperator 图
    → cspark 分布式策略、属性满足和 Fragment/Exchange
    → RDD / Stage / Task + DuckDB 原生逻辑片段
    → Worker 重建固定来源与输入绑定
    → DuckDB 局部优化、ColumnBindingResolver、PhysicalPlanGenerator
    → 局部执行、候选输出 → 既有验收与 Attempt 选择
```

| 所有者 | 职责 | 不承担 |
|---|---|---|
| PG 集成层 | 协议/会话、原始权限和缓存依赖、参数、Describe、Portal | 业务表计算和全局优化 |
| frontend adapter | 外部节点到 DuckDB 查询构造、身份和显式兼容映射 | 第二套 Analyzer、去关联、聚合分解和 Join 优化 |
| DuckDB 规划桥接 | 规划上下文、来源元信息代理、绑定/定型/去关联、关系优化、原生 codec 封装 | 全局有效输出、调度与业务提交 |
| cspark 分布式规划 | 分布与排序要求/保证、成本、Exchange、切片、状态合并资格、字段关联 | 重写通用函数绑定和局部算子执行 |
| Worker/DuckDB | 固定端口绑定、本地物理规划、执行、资源和取消 | 修改全局来源或独立选择有效 Attempt |

公共 Analyzer 在此方案中指 DuckDB Binder/Planner 及窄的兼容校验封装，
不是新建的完整 cspark 分析器。兼容层登记 PG 例外，不复制普通类型推导公式。

## 3. PG 入口及多前端

### 3.1 主要接入点

PG 17.4 的 `postgres.c` 中，`pg_analyze_and_rewrite_*` 先分析再调用
`pg_rewrite_query`；`pg_plan_query` 随后调用 `planner()`。
当前 `cspark_pg_plan_business()` 已经接收这里的 Query，并在权限和形状检查后调用
`standard_planner()`。目标从同一钩子导出 Query，不再为业务计算生成 PG 物理树。

保留 PG rewrite 是为了不绕开已采用的查询展开及权限语义；视图、规则、RLS、
多 Query 改写等逐项核定准入，不因改入口自动开放。直接 Query 导出不能宣称恢复了
PG analyze 已折叠或拒绝的原表达式。

### 3.2 两个编译时机、一个语义实现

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

### 3.3 adapter 输出与进程边界

语义目标是 **DuckDB 原生查询结构**，再由原生 Binder 完成分析。
PG 的已绑定字段按作用域及位置转成唯一内部别名/引用，保留显式 CAST、
关联层级、CTE 身份、聚合/FILTER、窗口及排序/截断，不重新用展示名猜绑定。
原始名称、错误位置和 PG 权限身份作为映射信息保留，不把 OID 当公共函数 ID。

推荐把使用 DuckDB 的 adapter builder 放在 master 的规划桥接模块；PG backend
继续经窄 C 描述和 RPC 交接，不加载 DuckDB 计算运行时。C 描述是 PG 专用的传输适配，
只覆盖准确翻译所需结构，不发展成另一套通用 AST/关系优化体系。
正式 wire 必须具备版本、深度/大小上限和作用域校验；完整字段在接口验证切片中确定。
其他前端各自构造同一 DuckDB 查询结构，不先翻译成 PG Query，也不重新解析生成的业务 SQL。

DuckDB `QueryNode` 已有 Serialize/Deserialize，但 `SQLStatement` 不提供同样的通用
基类序列化接口；不能只写“序列化任意 SQLStatement”就认为入口已解决。
是否复用 QueryNode codec，取决于 builder 放置和 statement 种类，须用实际入口证明。
旧 BoundPlan 不作为新入口的长期中转，避免先手写完整逻辑计划再绑定到 DuckDB。

### 3.4 语义与权限

PG 先做的名称解析和权限处理可保留；函数/运算符转换必须核对参数、返回值、NULL、
排序规则和错误合同，不能仅按同名映射。PG 隐式 CAST 与用户显式 CAST 需可区分。
PG 过早拒绝、折叠或内联造成的缺口，需要前端更早的有限适配；不能靠后置 Binder
恢复。原 SQL、参数和来源类型保持，现有兼容例外逐项登记，不借改造静默改语义。
其他前端必须提供其身份和授权路径，不因接入 DuckDB Binder 获得 PG 权限。

无固定 typmod 的 NUMERIC NULL 在原生分析期间沿已有 `__cspark_native_analysis_numeric` 空 lexeme 路径生成待推导 NULL，由固定 DuckDB Binder 选择 CASE/COALESCE 的公共类型；不会因桥接默认 `DECIMAL(38,0)` 而把同分支的 `DECIMAL(7,2)` 逐行舍入。仅调整 `plan_adapter.c::owned_expr_impl` 的分析输入；固定 typmod NULL、真实 CAST、RANGE 专用数值及最终结果定型继续走原有路径，不在 PP 猜测 scale，也不改变关系优化或执行算法。原始 Q43/Q59 的旧错误已在 LP→PP 前存在，诊断基线保留于 `runs/tpcds-local-p6yrqkoz/observation/report.json` 及同目录 `logical-plans.txt`。

源码依据为固定 PostgreSQL 17.4 的 `parse_expr.c::transformCaseExpr`、`parse_coerce.c::select_common_type` 和固定 DuckDB v2.0.0 的 `bind_case_expression.cpp::ExpressionBinder::BindExpression`；已读取 `test/sql/function/generic/case_condition.test`、`case_null_fill.test` 的分支/NULL 选择场景。cspark 只适配前端预定型的无约束 NULL，公共类型与分支 CAST 仍由原生 Binder 负责；未迁移 PG/DuckDB 类型算法，未运行上游测试。项目 `pg_resident --case conditional-decimal-avg` 的 119 个用例通过（`runs/test-runner/20261031T121958Z-baceab11/report.json`），覆盖小数 CASE 两分支/simple CASE、COALESCE、显式固定 NULL/最终 CAST、空/全 NULL，以及既有 AVG、子查询和错误边界；不使用数值容差。通用 Binder/Describe/参数专项 `native-analyzer` 也通过（`runs/test-runner/20261031T122102Z-0b596973/report.json`）；原始 Q43/Q59 的聚焦结果见 `runs/tpcds-local-ghd6izh2/observation/report.json`，后续 99 条分批覆盖及中断边界见[物理计划证据](physical-plan.md#当前实现与验证边界)前的制品说明。

## 4. 规划接管的精确位置

### 4.1 采用的入口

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

### 4.2 不直接使用 ExtractPlan

`ClientContext::ExtractPlan(query)` 虽返回 LogicalOperator，却会先调用
`ColumnBindingResolver`。后者把 `BoundColumnRefExpression(table,column)`
替换为 `BoundReferenceExpression(position)`。切分前需要的是原有绑定身份，
因此该便利接口不是默认入口，也不采用 SQL 字符串往返。

`LogicalPlanStatement` 适合 Worker 提交已绑定、已规划的局部图，不能替代上游 Binder：
其 Bind 分支主要转移现有计划、设置类型和 table index；规划器还跳过普通查询的
去关联步骤。直接手造该图再期待 DuckDB 修复未绑定语义是不成立的。

### 4.3 优化分阶段

先运行 DuckDB 原生关系优化，再按[分布式物理计划设计](physical-plan.md)生成具体物理节点、
Exchange 和输入输出合同，首期采用确定性规则，不增加复杂分布式成本搜索或 Join 重排。
已有已启用策略保留；后续若有网络成本证据需要扩展搜索，应沿原生图演进，
不转换回自有关系图另跑一套长期 RBO。不承诺单机关系优化结果的网络成本最优。

逐项审核优化器对输入域和执行环境的假设，重点包括 JoinOrder、partial aggregate、
TopN、row-group pruning、late materialization、partitioned execution 和运行时 Join filter。
元信息代理无法支持的访问能力不得发布。全局规划阶段和 Worker 局部阶段分别定义
优化配置；局部优化只能改变固定片段内部，不穿过 Exchange 或换成 latest 来源。
不要先禁用全部优化；存在具体不兼容时才保留子树、调整对应规则或补最小接口。
`Planner::Optimize` 中关闭可选优化仍执行的必须聚合降低也须保留。

## 5. 来源代理、字段身份和执行边界

### 5.1 来源元信息代理

规划连接中注册 cspark 来源代理，通过已授权的 Schema、固定来源身份和可用统计完成绑定。
不能创建空 DuckDB 表冒充业务数据：空表统计可能使优化器错误消除非空来源。
未知统计保持未知，不能置零；只有已核定可证明的布局才上报为分布/排序保证。
master 的扫描入口不执行数据计算，明确分离绑定期允许的元信息访问与任务期业务读取。

优先用可注册的 table function/必要 catalog 适配表达源扫描、Exchange 读取。
Source bind data 只引用固定来源合同；Worker 的读取端口再映射到已选中 Manifest。
所有需要反序列化的自定义函数均在相关规划/执行上下文中显式注册。

### 5.2 字段与切分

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

## 6. 分布式改变哪些计算

| 形状 | 必须保持的合同 | 首选实现 |
|---|---|---|
| Scan/Filter/Project | 完整扫描域、字段与重复次数；分区内语义一致 | 原生子树，cspark 仅组织 Split 和端口 |
| 等值 Join | 两侧完整覆盖、同键同桶、共同类型/Hash；广播侧不重复贡献 | 规划 Hash/Broadcast，Worker 运行原生 Join；局部 build 侧仍可由 DuckDB 选择 |
| 外连接/Semi/Anti/Mark | 未匹配行、NULL 和存在性判断的完整域 | 分别证明分布策略，不能套用 InnerJoin 规则 |
| Aggregate | partial 状态与最终值分开；DISTINCT/FILTER、空组/NULL及溢出一致 | 优先原生状态导出/合并/finalize；无资格时按完整组或 Gather 执行原生聚合 |
| Sort/TopN/Limit | 全局顺序、NULL 顺序、OFFSET/WITH TIES；局部排序不是全局排序 | 全局 Gather 或已证明 Range/合并；局部 TopN 必须保留最终步骤 |
| Window | 同一分区/peer/frame 具备完整输入与排序 | 按完整 PARTITION BY Exchange，无键则 Gather，再原生执行 |
| DelimJoin/DelimGet、CTE、多消费者 | 捕获域、共享生产者、内部引用和求值次数一致 | 首先保留依赖闭合区域为完整片段；证明后再分布式拆分 |
| 集合、DISTINCT | 完整行等价类、NULL、重复次数 | 按完整键/行分发或 Gather，保留原生计算 |

保留 CTE 的共享求值合同不等于要求单任务。对完整固定输入的分组 COUNT 和 DECIMAL SUM，
可用实际本地 Parquet footer 行数沿 UNION/Inner Join 建立保守行数上界，再以参数类型范围证明
计数与 SUM 累加、合并和最终精度不会溢出；仍检查参数、分组及子树的可失败/易变表达式。
通过证明的 producer 沿已有分布式聚合状态路径执行，各引用保持独立字段身份和同一选中输出；
不能以估计行数、仅确定性或最终结果恰好未溢出来替代该证明。未知、远端不可读取的 footer、
宽精度未证明 SUM、窗口等继续保留既有求值边界，不能直接放开全部聚合。

输入完整域与数据物化分开处理：已声明 Worker 共同可读的固定 `file://` 来源可直接绑定到
消费任务，保留全部路径、重复次数及范围，不先读写一份原表副本。临时数据是否合理取决于用途，
并非“非 Shuffle 一律不落盘”：真正 Exchange、广播缓存、共享计算结果缓存、内存不足时的
落盘及 spill 均可有独立价值；不可仅为了普通来源交接而重复转存已有可直接读取的数据。
当前切片及尚未消除的其他闭合区域见[完整输入合同](../work-items/gather-input-contract.md)。

完整片段/Gather 是同一分布式规划器可选择的正确实现，不是回退 PG 或旧 SQL 执行器。
它不代表可以随意收集无限数据：仍须遵守资源预算、spill 和明确失败。
递归、易变/副作用函数、未开放 DML 等不因原生引擎支持而自动开放。

### 6.1 原生聚合状态优先

固定 2.0.0 的状态能力不止进程内 `combine`：存在 AggregateStateSerialization、
状态布局/导出回调以及 EXPORT_STATE、combine_aggr、finalize 的测试。
优先复用这些机制，而不是为每种 AVG/方差自写分解公式，也不通过发送原始内存块实现跨机合并。

计划 codec 中聚合函数的 Serialize/Deserialize 回调与**运行中聚合状态**序列化不同。
状态路由必须验证原生函数身份、参数类型、bind data、状态类型、DISTINCT/FILTER/排序要求、
可合并性与数据所有权。源码中的 BORROWED 状态必须在输入销毁前消费；跨异步生命周期
需要 OWNED 或已有安全拷贝合同。

现有公共类型/Parquet 链路没有因此自动支持 AGGREGATE_STATE、STRUCT/LIST 等布局。
先验证原生状态的无损传输和跨实例重建；不支持时先采用完整组原生聚合，
不要悄悄转成最终标量。浮点合并次序和现有错误合同单独验收，不能放宽结果比较掩盖差异。

## 7. 原生片段传输与 BoundPlan 退出

### 7.1 原生 codec 加有限外壳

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

### 7.2 现有结构的处理

| 当前结构 | 演进策略 |
|---|---|
| BoundPlan v1–v7 | 生产退役；reader/validator 与旧 lowering 仅属于测试 fixture |
| 新编译请求 | 新版本/新 kind 明确区分 native-query 与 legacy-bound，不能修改旧版本含义 |
| `BoundOperatorGraph`、自有表达式/RBO | 按行为迁移并退出生产新查询路径；旧输入必要转换集中在兼容入口 |
| 旧 DatasetGraph | 已删除；物理输出/端口、DatasetId 和属性职责归 PhysicalPlan |
| PhysicalRDDGraph、Stage/Task | 保留分区、依赖、Attempt 和输出合同；旧 RDDGraph 编译模型已删除，协议不变 |
| LocalPlan | 旧任务读取/执行兼容；新原生片段不先降回 LocalPlan 再重新构建 DuckDB 图 |
| `DuckDBPlan` | 保留 Worker-local factory 的生命周期边界，增加受控原生片段重建入口 |

生产已拆为 NativeQuery 与 SourceBinding；不能在旧版本内塞原生二进制并沿用旧 reader。
不得将新原生图反向投影为只支持旧算子的 LocalPlan，造成“复用节点但仍重写 Binder”的结果。
迁移期间用显式测试入口对照，最终只保留一个正常新查询编译链路，不建立自动旧路径后备。

## 8. 生命周期、失败与 AQE

规划上下文按一次分析/编译拥有，参数未解析时仅提供固定签名，不宣称已生成可执行计划。
绑定/优化/codec 失败不提交 Task；异常与取消释放连接、事务及中间计划，不改共享会话设置。
Worker 仅在本次有效输入完整绑定和输出校验成功后发布候选；计划重建失败、状态类型不匹配、
来源变化和执行错误均不能变成空结果或成功。

保持现有 Task/Attempt/generation、Manifest、Shuffle 丢失重算和迟到事件围栏；
不把 DuckDB 本地事务变成业务表提交权威。固定原生片段可以在新 Attempt 的新上下文中重建，
但不能复用上次进程的绑定指针或未选中输出。

AQE 首先仅修改未派发分区、Exchange 读取布局及可证明兼容的物理策略；若要重新运行
原生关系优化，必须建立新修订的字段/来源映射并保留已选物化结果边界。
统计只能来自当前有效输出；原生逻辑节点 ID 不授权结果复用。
本改造不增加 master 重启后的查询恢复保证。

## 9. 模块与依赖改造范围

新增 DuckDB 规划桥接库（名称在实施时确定），封装内部 API、规划上下文、adapter builder、
原生 codec 和兼容函数注册。master 的规划组合层链接它；调度、Catalog 权威和 transport
继续依赖值合同。PG 扩展不链接 master/Worker，也不直接包含 DuckDB 规划头。
共享协议只承载有界载荷及 cspark 外壳，不包含原生对象。

需要按本方案更新模块边界规则并运行相应检查，不通过让 common/protocol 传递链接 DuckDB
来绕过既有限制。暂不更换存储格式、资源管理、调度器、表事务或引入 JVM/Rust 优化器。

## 10. 最小实施顺序与通过门槛

| 阶段 | 最小完整交付 | 通过门槛 |
|---|---|---|
| A：原生逻辑入口 | 固定依赖 provenance/符号、事务及上下文封装；直接取得未位置绑定的 LP | Filter/Project/Join/子查询能用原生 Binder/Optimizer；保留字段身份；关闭优化仍正确 |
| B：可移植片段 | source/Exchange input 代理、绑定映射、原生 codec 和 Worker 重建 | 两个独立实例及两 Worker 上跨边界执行；原上下文销毁后仍正确；未知函数/版本/来源明确失败 |
| C：分布式计算 | 按现有框架实现扫描、Hash/Broadcast Join、完整组与状态聚合、全局 Sort/Limit | 多分区结果/Schema 一致；空/NULL/重复/不同键布局；状态无损、错误不发布；资源失败正确 |
| D：PG Query 接入 | Query builder、签名分析、外部缓存/Portal承载；退出业务 standard_planner | Simple/Extended、参数、Describe、权限变化、失效重编译、取消/限行及受支持 INSERT 不退化 |
| E：复杂闭合区域与退出 | CTE/Delim/窗口/集合等按已有能力逐项迁移，独立前端 builder 接同一内核 | 不减少原支持 SQL；新旧显式对照；旧转换不再用于正常新查询；新制品最终范围验收 |

A/B 是机制可行性门槛，不用一个简单 Scan 成功代替。B 必须包含跨实例函数重绑定、
优化后投影裁剪、交换端口、源重复次数、取消/异常清理；不是只做 codec 往返。
C 的状态聚合资格失败时报告具体布局/类型或接口障碍及最小调整，不能未经讨论转成另一套
通用 Analyzer 或发明无证据的状态协议。D 前保留旧生产入口，不让不完整的 builder 接管业务。

验证统一使用 `python3 scripts/run_tests.py`，从 `--list` 核对当前注册，
新增实验需先登记 runner 再准备/运行；不在别的活跃工作树构建或改依赖。
迭代仅聚焦新增行为；代码、文档、依赖及环境预检通过后，最终制品只做一次范围匹配回归。
公共计算/协议改造若无法可靠限定影响，须说明原因并执行完整注册集合。
上游测试作为用例和合同来源，未运行不能写成已通过。

## 11. 已读取的源码证据与未验证项

### 11.1 依赖身份和阅读方式

- cspark：上述固定基线，读取当前 frontend、BoundPlan、规划/执行接口、类型/模块合同。
- DuckDB：固定 **2.0.0**。只读打开原 checkout 的
  `.deps/duckdb/v2.0.0-source.tar.gz`，实际计算 SHA-256 为
  `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，
  与本树 `scripts/bootstrap_duckdb.py::SOURCE_SHA256` 一致。
  从归档直接阅读源码和测试，没有安装、构建或改变该 checkout 的依赖。
- PostgreSQL：只读核对原 checkout `.deps/pg/postgresql-17.4` 下的
  `src/backend/tcop/postgres.c`、`src/backend/parser/analyze.c` 和
  `src/backend/utils/cache/plancache.c` 的调用链及缓存入口。
  本次未重验 PG 全部源文件与发行包的一致性。
- Spark：固定 **4.0.1**，仓库登记 commit
  `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；本次通过官方 v4.0.1
  源码网页读取下表相关片段，未本地校验整个 tag 与 commit 的一致性。

### 11.2 DuckDB 源码及测试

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

### 11.3 cspark 与 Spark 对应

当前 Worker 的 [native_plan.cpp](../../src/executor/native_plan.cpp) 通过
`LogicalPlanStatement` 提交原生 LP，局部构造在
[local_plan.cpp](../../src/worker/local_plan.cpp)；这证明已有执行入口，
不证明 master/worker 原生图传输已经存在。
[DuckDBPlan](../../include/cspark/executor/native_plan.hpp) 明确是局部 factory，不能直接序列化。

本次读取 Spark 4.0.1 的
[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)
的分布/排序要求入口、
[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala)
的交换与统计/取消接口、
[AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala)
的聚合模式及 FILTER 处理、
[ExchangeSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala)
的 Shuffle/Broadcast 测试片段。采用要求/保证分离、Exchange 边界和聚合阶段约束；
保留 DuckDB 类型/Hash/状态与本项目 Manifest/Attempt 权威，不迁移 JVM 本地算子。
本次未审计完整 Spark 故障恢复、AQE 实现或全部测试，不宣称其机制已经迁移。

### 11.4 本次结果

原始设计阶段完成源码静态分析与设计，当时运行实现仍为原基线。该阶段未运行编译、引擎测试、上游测试、
真实跨进程 codec、状态传输、PG Query 导出或性能实验；不把源码接口存在当作验收通过。
原始文档阶段只要求内容、本地链接和 diff 检查，不准备依赖或运行引擎回归。
后续首片实现及实际验证仅以链接的首片记录为准，不据此宣布整体方案完成。

### 当前显式 Join 策略增量

M5B已完成合法原SQL右侧Broadcast与直接同型公共宽键的所选验收，保留旧saved Single及Window/Distinct合同。
完整build/唯一probe证明沿既有Stage和选中Attempt，Auto仍保守Hash；computed/non-equi与特殊域不扩大资格。
源码、上游依据和证据统一见[工作项](../work-items/native-join-strategies.md)。CBO、通用复用、RangeSort、AQE及默认切换仍待完成。
