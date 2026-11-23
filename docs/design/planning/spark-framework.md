# Spark 规划框架与 DuckDB 计算语义

## 1. 状态与目标

本文拥有长期规划框架的职责、接口和适配原则；阶段、依赖及验收只在[迁移计划](../../development/roadmap.md#spark-framework-migration)维护。现有生产链路见[规划总览](../planning.md)，模块实际归属见[模块参考](../../reference/modules.md)。

长期方向已明确；下文描述目标合同，具体实现及验证边界见[规划内核参考](../../reference/planning-kernel.md#自有-lp-的首条执行链)。源码核查基线为 b115a500e2c178e6617be7b205e025d1fb1d6df8（2026-11-19）。已有局部语义接口和显式 Scan/Filter/Project 迁移入口；默认生产入口尚未切换，不能据本文宣称目标链路已完成或 Spark 机制已全部迁移。上游测试只读取、未运行。

### 实施方式与当前结构纠偏

实施以 Spark **4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e** 的源码为底稿：先移植分层、抽象、节点定义和机制，再适配 PG 与 DuckDB。框架合同与算子功能覆盖分开；单个函数、重载和复杂类型分支的非阻塞缺口归入现有owner待办，注明影响、归属与完成条件，不要求先全部补齐才推进主干接口；未支持路径明确拒绝。验证按完整批次及模块里程碑组织，迭代保持聚焦，不因每个节点重跑相邻回归；首批只执行部分节点，不授权建立另一套临时树模型、表达式模型或优化器。每个模块动手前须登记固定源码文件、类、关键合同、测试和必要差异；未核对项先核对，不从名称相似推定符合。

当前新增小型 LP 是语义适配与执行验证原型，不是已经完成的 Spark 框架。它的 `variant<Node>`、原生表达式槽、聚合 groups/calls 模型和 LP→DuckDB 关系树→既有 PP 的入口，须按下表替换或收敛；此前 SQL/接口测试只保留其实际适配与执行证据。下一步先对齐永久接口，不继续给该原型追加 RuleExecutor 或扩展算子来逼近 Spark。

固定模块、源码文件、类/声明导航、关键合同、测试与当前候选位置统一维护于[移植对应清单](../../reference/spark-porting.md)，逐文件摘要与完整目录见其 JSON 索引。已知结构差距仍为：小型 LP 缺统一 TreeNode/QueryPlan/Expression 合同，Project 未区分 Attribute/Alias 身份，Aggregate 字段更接近 DuckDB 模型，当前入口先转 DuckDB 关系树再由桥接生成 PP。它们须按永久结构替换；现有 PP 属性、Spec 和运行设施逐项核对后迁入，不因类名相似默认保留。

### 首批永久接口与调整顺序

首批建立下列长期合同；功能实现可以分批，接口及机制不得另走简化版本：

1. **TreeNode<T>**：统一 children、with_new_children、map_children、transform_up/down、find/collect/foreach、fast_equals，保留 Origin/tag 与树形状约束；使用 C++ 显式复制和受控共享替代 Scala 反射及 GC。pattern/pruning 的机制也在对应清单，不因首批不用而换成不兼容遍历。
2. **Expression / NamedExpression / AttributeReference / Alias / ExprId**：统一表达式树、引用与作用域身份、canonicalized/semantic_equals、类型/NULL/确定性事实；具体计算不落到 C++ eval。DuckDB 语义附件与全局表达式身份分离；绑定环境缺项须补引擎或桥接接口。
3. **QueryPlan<T> / LogicalPlan / PhysicalPlan**：LP/PP 使用同一树基础；统一 output/expressions/references、表达式改写、完整性与逻辑链接。按 Spark 类定义节点字段和叶/单子/双子节点；当前小型 variant LP 不再作为长期接口。
4. **Rule<T> / RuleExecutor<T> / Batch / Once / FixedPoint**：遵循固定源码的执行、终止、校验和观测合同；Analyzer、Optimizer、物理准备规则消费同一基础。Once 与 FixedPoint(1) 不混为一谈。
5. **QueryPlanner / Strategy / PhysicalPlan 的属性接口**：策略基于自有 LP 选择物理树；required_child_distribution / required_child_ordering 与 output_partitioning / output_ordering 分离，EnsureRequirements 负责必要满足。物理树之后才生成运行图，不能以 DuckDB 全局树作中间规划权威。
6. **DuckDB 语义服务与 Task backend**：服务只绑定类型、函数/UDF、转换、聚合状态和属性；backend 消费已冻结的本地计算区域，一次构造完整原生 Task 计划。普通 operator 间不增加强制数据边界；原生表达式/状态定义的编译期重建不等于行数据导出导入。

调整先后为：固定源码/测试清单与永久合同 → 通用树/表达式/QueryPlan 和 RuleExecutor 机制 → 按上游节点重建当前 LP、校正 Alias/聚合字段及 adapter → 长期 PP 树/策略/属性准备，并收敛已有端口图为 lowering 表示 → 完整 Task backend 与已有执行用例重新接通 → 真实 PG 验收 → 后续算子/规则/统计/AQE 覆盖。已存在代码仅在对应核对后迁入，替换部分及时退出；不把原型包一层基类就算移植完成。

固定源码目录与入口对应已经建立；各模块的合同逐项核对、移植和运行验证仍依[路线图](../../development/roadmap.md#spark-framework-migration)推进。源码/测试的读取不等于迁移或运行验证；完整框架移植与功能覆盖分别验收。确需改变 Spark 核心职责、状态转换或正确性机制时，先列出具体不兼容点、最小适配及影响，再讨论。

目标：以固定 Spark 为依据，用 C++ 建立 LP、PP、规则框架、关系优化、物理规划和 AQE；复用现有 RDD、Stage/Task、Shuffle、调度及恢复。DuckDB 提供类型、函数/UDF、转换、局部计算、聚合状态、内存及 spill；PG 提供前端绑定、权限、协议和会话。

“完整”是既定批处理 OLAP SQL 主链路闭合，不等于一次实现全部 Spark API、流处理、数据源和 JVM 执行器。固定上游目录中的节点、规则、策略须逐项登记为机制迁移、语义适配、已有实现待核对、未实现或范围外；同名类不能证明完成。

## 2. 唯一主链路

    PG Parser → Analyze / Rewrite → PG Query
        → adapter → owned ScopedLogicalQuery
        → DuckDB 语义绑定 + cspark 关系分析
        → AnalyzedLogicalPlan
        → 必要语义降低 + C++ 逻辑优化
        → OptimizedLogicalPlan
        → C++ 物理选择 → DraftPhysicalPlan
        → 分布/排序要求准备 → PreparedPhysicalPlan
        → RDD / Stage / Task
        → DuckDB 原生片段 → Worker 执行

PG 接入点仍在业务 standard_planner 前。Parser 产生原始树，Analyze/Rewrite 后的 Query 才是 adapter 输入；PG 的本地算法和 Path 成本不成为全局物理选择。

| 所有者 | 目标职责 | 边界 |
|---|---|---|
| PG/frontend | 原始绑定与权限、参数、Portal、Describe 和公开结果类型 | 不链接 DuckDB、不选择分布策略 |
| adapter | Query 到 owned LP/表达式的结构、身份和方言映射 | 不承担 Join 重排、去关联算法或全局优化 |
| cspark 分析/优化 | 关系作用域、规范化、子查询降低、规则批次、统计及成本 | 不另造函数执行和类型提升内核 |
| DuckDB 语义桥接 | 函数/聚合/窗口/转换绑定、类型、能力、常量计算 | 不决定整个查询的关系结构、Join 顺序及分布 |
| cspark PP | 实现选择、输入要求、输出保证、Exchange、lowering 合同 | RDD/Worker 不临时补选算法 |
| cspark AQE | 有效物化替换剩余 LP 叶子，复用同一规划入口 | 不重读 latest 或另选 Attempt |
| Worker/DuckDB | 固定片段局部绑定/优化/执行、内存/spill、候选输出 | 不改变全局输入域、字段身份和发布合同 |

一次查询只有一个全局规划权威。目标链路不先执行 DuckDB 整体关系优化再猜回分布式节点。语义绑定内部可产生局部原生对象，但它们不成为第二份全局可变计划。

## 3. LP 与表达式模型

以固定 Spark 的 TreeNode、Expression、QueryPlan、LogicalPlan 和 SparkPlan 源码为底稿移植，保留类型树、复制/替换、结构相等和受语义约束的规范化机制。现有 PP 访问方式经对应核对才迁入，不作为长期树接口的先决约束；不另存可能与具体类冲突的可变 kind/payload。

现有类、模块拆分和兼容链路不是目标架构约束；原实现符合目标合同才复用，否则在明确行为边界内替换或重构。不要求为了兼容历史树形识别而牺牲新的 LP/PP 结构，也不把最小代码 diff 作为架构完成标准。

| 对象 | 必需内容 |
|---|---|
| NodeId / ExprId / ScopeId | 唯一身份、clone/别名映射；显示名称不能作身份 |
| Attribute / Alias / OuterReference | 来源、输出、类型、NULL 性和词法作用域；保留自连接和重复槽 |
| Expression | 引用、绑定计算身份、转换、结果类型、NULL/稳定性/异常/副作用、求值边界 |
| LogicalPlan | children/output、局部表达式、固定来源、共享身份、约束及可选统计 |
| SubqueryExpression | Scalar/Exists/Any/All、相关字段、比较条件、消费上下文 |
| BindingEnvironment | 引擎构建、函数/扩展目录版本、时区、语义设置、PG 兼容规则版本 |

LP 的 ExprId 与现有 PP ValueId 通过显式映射交接，不再建立另一份独立字段权威；作用域内身份、输出出现位置和跨层映射分别表达。native ColumnBinding 只属于所生成片段的局部绑定域，不能反向成为全局 LP 身份。

第一份覆盖清单包括现有 Relation/Empty/Values/Generator、Project/Filter、Join、Aggregate/GroupingSets、Distinct/DistinctOn、Union/Intersect/Except、Sort/TopN/Limit/Offset/WithTies、Window、CTE/共享、子查询和受管写入输入。Spark 无同名节点的功能登记为适配，不能顺带丢掉现有 SQL 能力。

LP、分析完成和优化完成分别校验。游离字段、未解析参数、未降低的执行语义不得进入 PP。必要降低不受可选优化开关控制。未知关系节点不能自动包成整个单任务区域。

## 4. DuckDB 语义服务

### 4.1 绑定合同

拟议职责为 BindExpression、BindAggregate、BindWindow、BindCast、EvaluateConstant、CheckBoundaryCapability；名称不是已存在 API。请求携带已声明作用域、精确类型与 BindingEnvironment；返回完整 LogicalType、实际重载、插入的转换、必要 bind data、NULL/稳定性/异常属性和能力证明。

不得只返回函数名和类型字符串。未知语义属性显式为 Unknown，不能猜成 pure/total。PG 的绑定承担权限和来源身份；DuckDB 决定后端计算定型，两者差异通过已有兼容规则与显式转换交接。PG 已折叠常量不能静默改义，Describe/执行/结果签名必须一致。

Master 后端 LP 可沿用当前 duckdb::LogicalType，包含 DECIMAL 参数、嵌套结构和 collation；这不等于复用 DuckDB 全局 LogicalOperator。frontend、协议和持久 Schema 继续使用 engine-free owned 表示，不跨进程传 Catalog 指针、回调或 Connection。

绑定可借原生 Binder/FunctionBinder 或隔离局部构造，必须证明没有顺带全局关系选择。当前 analyze_native_query 使用完整 QueryNode 和 Planner::CreatePlan，只能作为兼容期分析或对照，不可直接改名为目标服务。首个增量验证局部绑定 API、批量请求和查询内缓存，防止逐表达式重绑整个查询。

上述是已确定的引擎接口职责，不是是否采用本架构的可行性条件。优先复用现有 DuckDB 能力；接口不足时，在固定 DuckDB 上补充语义绑定、片段构造或计算定义导入/导出能力。扩展保持版本、补丁、来源和测试明确，不另造 cspark 类型/计算内核，也不改回 DuckDB 全局规划。

绑定有两个使用时机：全局规划期间查询类型、转换和语义属性；Task 内对固定片段完成原生绑定和局部物理优化。两者均由 DuckDB 实现，但后者不改变 cspark 已选的全局结构。bind data 可从固定计算定义和绑定环境在新实例重新生成；仅对确需传输的内容提供稳定导出/导入，不要求序列化所有内部对象。

### 4.1.1 原生结构类型与字段注释

计算类型继续以 DuckDB LogicalType 为唯一权威；Spark StructField 的名称、nullable、metadata 属于规划 Schema 注释，不能因原生类型不携带它们而在规则里删除。现有 StructField/PlanSchema 通过不可变 TypeAnnotations 承接递归字段注释，并在工厂及消费者校验原生字段位置和类型；具名 STRUCT 校验精确名字，原生 TUPLE 由按位置的附件承接逻辑名字。Attribute/Alias、投影、字段/元素抽取、Schema/LocalRelation、属性绑定与具体子查询已有承接；未知附件与已知空附件分开，类型改写使旧证明失效。其余表达式的注释生成/合并、Union 合并和跨进程 Schema 尚待接入，不能宣称完整合同闭合。

推进 CreateNamedStruct/AliasHelper.trim/CleanupAliases 前，先补齐按原生字段位置对应的结构注释承接：原生类型及嵌套形状由 DuckDB 定型，规划注释沿 AttributeReference、Alias/toAttribute/newInstance、投影输出及 GetStructField ordinal 抽取保留；递归形状与原生类型不一致必须拒绝。原生函数输出未提供注释证明时须与明确的空 metadata 区分，不能用空注释覆盖已有字段事实。完整相等/规范化和 schema 比较分别沿对应 Spark 合同处理注释，不把字段 metadata 放进自制计算类型表或隐藏的类型字符串。

字段名由 DuckDB 对符合条件的常量表达式求值。绑定事实须关联名字表达式及原生返回类型，改写名字/类型后重新核验；struct 内容由原生 struct 构造完成，不增加逐值创建行、导出导入或物化。空 struct、重复/大小写字段名及原生字段命名规则必须逐项查固定引擎源码和实际入口；原生能力不足则按版本化扩展闭合，不能静默更名、丢字段或转 Gather。

这是现有原生类型与框架 Schema 注释边界的必要补齐；嵌套注释接口已有局部实现，CreateNamedStruct 已有局部原生构造验证，重复/空字段名已有局部原生适配，完整 Task/结果协议仍待闭合。具体源码对应、当前缺口和实施顺序由[AliasHelper/struct 前置](../../reference/catalyst-expressions.md#alias-struct-prerequisites)维护，不能只增加 CreateNamedStruct 类型标记就启用会删除 metadata 的 trim 规则。

### 4.2 函数与 UDF

分别声明可绑定、可在目标 Worker 执行、可无损交接、可作 Hash/分组/排序键、状态可合并及可跨实例恢复。绑定成功不证明其余能力。

函数身份含重载、实现/扩展版本、语义设置和 bind data 恢复合同。Worker 接纳前匹配能力，缺扩展或版本冲突拒绝，不以同名重新选择。query/transaction 稳定不等于跨 Task 常量；仅在合法求值位置固定值，保留次数和错误域。

这里的“恢复”包括依据固定描述重新绑定并校验，不专指搬运 Master 的原生对象。局部缓存、预编译对象或指针在新执行实例重建；若确需额外引擎支持，按上一节扩展接口处理。

现有项目没有通用 UDF 分发和完整注册系统。首增量使用已部署内置函数；UDF 注册、发布、撤销、版本和状态分别作为后续完整能力交付，不因加入 FunctionId 就宣称已支持。

### 4.3 比较与聚合

Join 比较、分组、DISTINCT、Hash 路由和排序引用同一引擎语义域。沿用 DuckDB 批次 Hash/CombineHash 与版本合同，不复制 Spark Murmur3 或专属类型转换表。必要 CAST 由绑定确定，值域改变不当作字段别名。
比较键可执行不等于等式可用于任意表达式的值替换；约束推导须消费后端等价域证明，未知域保留原约束，不改变并行规划。当前证明、原生反例与剩余范围归[约束模块](../../reference/catalyst-logical-plan.md#query-plan-constraints)。

聚合提供原生状态、combine/finalize 和列布局能力。全局聚合先局部归约，再合并状态；有组聚合可以按完整组并行，不要求所有函数都有 Partial。UDAF 状态没有稳定合并/恢复合同，不能因单机可算就宣称分布式可算。

## 5. C++ 规则与物理规划

沿固定 Spark RuleExecutor 建立 Rule/Batch/Once/FixedPoint、稳定点、迭代预算和完整性校验。规则改写产生新节点，重证字段、作用域、类型、求值和结果合同。预算耗尽的报错或最后有效图行为逐批定义，真实校验错误不能伪装成“不适用”。

规则清单记录来源提交、入口/测试、必要或可选、依赖、DuckDB 语义差异、开关及验收；顺序按上游依赖核对。必要 lowering 不可关闭；每个可选优化关闭后保留合法保守计划，尚无合法实现则报能力错误。

| 类别 | 采用与适配 |
|---|---|
| 字段裁剪、投影/别名、谓词组织 | Spark 关系机制，以引用和副作用/异常属性验收 |
| 常量、CAST、NULL 推导 | 调 DuckDB 语义服务，不执行 volatile 副作用或复制 Spark 类型提升 |
| 子查询、聚合、集合、窗口降低 | Spark 关系分解，DuckDB 局部语义与状态能力约束资格 |
| Join 重排/CBO | 在 owned LP 与统一统计上搜索，不以关闭 DuckDB 全局优化后重编整条查询作为长期机制 |
| 物理策略 | 显式 Join/聚合阶段/顺序实现、requiredChildDistribution/ordering 和 outputProperties |

统计分来源事实、估算和有效物化；未知统计不证明分布。成本考虑网络/复制、计算、状态宽度、物化和并行度；初版启发式合法选择不称为完整 Spark CBO。

初始和 AQE 使用同一物理选择入口。现有 PP、prepare、RDD/Stage 是复用起点；类名不同但合同等价则登记映射，不为改名重写成熟模块。

## 6. 单点和局部 lowering

算子只依赖自身输入合同、类型/表达式和可用事实，不依赖任意祖先树外形。可并行主体不能因边界类型或保护未支持而整体 Gather；TopN/Limit 最终选择、全局归约和控制摘要允许必要 Single 收尾。

初始分布式能力与运行时选择分别验收：AQE 合并/热点拆分合理，不能建立“所有可并行节点永远至少两个 Task”的约束。自然只有一个有效输入分区不等于缺少并行实现；初始规划不能以数据较小为理由，用整体 Gather 替代本应具备的分布式实现。

lowering 消费已选 PP 和绑定表达式，构造 DuckDB 原生计算片段，由 DuckDB 完成本地物理规划。局部优化可融合/选本地算法，但不能改变端口、完整域、状态、求值或输出。PP 若声明具体本地算法，必须证明能固定它。

边界能力在候选选择前反馈：不合格可选择另一合法实现；冻结后的绑定/编码错误直接失败。保护留在明确表达式和关系边界上，不通过删保护、提前求值或包住整树解决。ClosedRegion 最终只承接明确的引擎私有局部计算，其内可分布式关系必须可见。

原生批次、状态和列式 Shuffle 遵守[单机边界](../README.md#single-engine-execution-boundary)，不新增逐行通用 serde、本地算子内核或 Master 表数据中转。

Task 执行是固定输入与计算定义到候选输出的完整 DuckDB 工作单元：读取原始数据分片或已选 Shuffle、局部绑定/优化、计算及数据生成、写出 Shuffle/结果/目标表数据。cspark 定义输入范围、分区路由和输出合同，并拥有传输、调度及发布元信息；内容读取、计算与实际数据写出由 DuckDB 原生能力承接。现有批次边界适配是胶水，不成为第二套行值计算或读写引擎。

例如按客户地区汇总订单再取金额前十：adapter 构造 Project/Limit/Sort/Aggregate/Join/Relation，而不是先构造 DuckDB 全局树。语义服务绑定 Join 比较、SUM 参数/状态、金额类型和排序域；规则可生成 TopN 及聚合阶段。物理选择可以产生按客户键的 Hash Join、局部 Partial、按地区键 Shuffle、Final、LocalTopN 和 GlobalTopN。客户键与地区键不同，不能因为 Join 已有 Hash 就省掉聚合所需 Exchange；最终单任务只消费候选。该图是合法形状示例，不承诺无条件下推聚合或固定 Stage 数。关闭 TopN 等可选优化时必须保留 Range Sort 与合法 Limit，而不是全量单机排序。

## 7. 子查询语义

| 形状 | 目标合同 |
|---|---|
| WHERE EXISTS/IN、NOT EXISTS | 规范化 Semi/Anti；不能把所有表达式 IN 当普通 Semi |
| 表达式 EXISTS | 显式 Existence 标记和外侧行归属 |
| IN/NOT IN、ANY/ALL | 保留三值 MARK、空集和完整候选域；null-aware 规则独立证明 |
| 相关 Scalar | LeftSingle 或已证明单行的 LeftOuter，原生检查每个外侧行的全部匹配 |
| 非相关 Scalar | 独立生产与 0/1/多行守卫；全局守卫不限制输入生产并行 |
| Delim/domain | 将绑定相关信息映射为显式 domain、去重与回连，复用普通关系节点 |
| COUNT/HAVING/相关 LIMIT | 区分无匹配和已匹配 NULL；LIMIT 按相关域排名，不误用全局 Limit |

不同外侧行即使相关键相同，也不能合并 volatile/副作用求值。SINGLE 只有在每个 Task 覆盖该外侧行所有可能匹配时才可局部检查；跨 Task 分散多匹配会漏报。一般 domain 不能直接重跑 DuckDB 全局去关联，也不增加隐藏的跨 Task Apply 引擎。

首个子查询增量优先已去关联、键域明确的 SINGLE/存在连接；一般 domain、NULL-aware 多列条件和相关排名分别交付。不能为一次覆盖而取消既有求值保护。

## 8. AQE 与恢复

复用 QueryService、DAGScheduler、TaskScheduler、Registry、OutputTracker、Shuffle 和 Worker 的现有权威，不另建调度器。

有效物化成为 LogicalQueryStage 类叶子，含逻辑输出映射、运行时统计和物化身份；对剩余 LP 执行专用规则，调用同一物理规划/准备，比较并安装候选。存储字节不是解码内存或 Hash 表额度。

引用核验 Query、Stage 轮次、generation、选中 Attempt、端口、字段/Schema、Hash/顺序和版本。失效撤销事实，已启动任务不原地改写；取消阻止新安装，重试使用固定来源和语义环境。拒绝候选保留原有效图，安装异常沿原失败/清理路径退出。

跨实例恢复的默认单位是 Task 重执行：在另一 Worker 创建新的 DuckDB 上下文，读取同一固定输入、执行同一计算定义，产生新候选输出。不迁移旧 Hash 表、聚合器、连接、内存或 spill 状态。运行时有局部状态不影响该重执行模型；前提是固定输入仍可读、引擎/函数环境匹配及必要查询级值已按语义固定。业务表写入仍以 Attempt 隔离候选和唯一提交协调防止重复提交；可重执行计算不等于可以重放未知结果的业务提交。

现有多对象安装没有已证明的完整原子性；扩展 AQE 前验证基版本、逐步安装失败围栏及清理，详见[现有 owner](../master.md#aqe-激活异常与独立快照契约)。不因此宣称具备 master 重启接续、HA 或跨查询结果复用。本次未重新完整审计 Spark 调度器和 Shuffle 丢失恢复，不能登记其已 1:1 迁移。

## 9. 现有模块的复用与替换

| 现有归属 | 目标变化 |
|---|---|
| frontend/pg/plan_adapter.c、NativeQuery | 保留权限/作用域出口，映射 owned LP；协议版本化，Describe/执行共用语义绑定 |
| plan/、physical_*、typed_execution | 在现有归属增加 LP/表达式；复用 PP 属性、prepare 和校验 |
| native_planning/query/analysis/physical | 全局 QueryNode→Optimizer→LP 选择退役；收敛为语义绑定和原生 lowering |
| optimizer/ | owned LP 规则、统计/CBO与策略；迁移已有 Join/Hash/Exchange/runtime-filter 机制 |
| cli/query_planning.cpp | 仅组合阶段和附件，不成为规则所有者 |
| master/planning/与 recovery/ | 保留 RDD/Stage/物化/安装，替换 DuckDB 树形识别的 AQE 模板 |
| worker/、executor/、shuffle | 保留原生计算与批次/发布，补新合同和版本校验 |
| Catalog/transaction/表适配 | 保留固定读取和提交；不转移 Worker 写入与元信息提交权威 |

归属与依赖在已授权移植范围内按固定源码和模块对应落实；新增库或 include 依赖先核对[模块边界](../../reference/modules.md)；公共合同扩展需完整 codec、版本/能力门禁和旧 Worker 拒绝验证。

## 10. 实际读取的上游依据

Spark 为 4.0.1，commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e。DuckDB v2.0.0 归档 SHA256 为 7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00，本次实际核对摘要并读取。Spark 使用固定提交官方源码，没有使用版本未确认的本地参考目录。

| 已读入口与测试 | 采用机制与保留差异 |
|---|---|
| [QueryExecution][sq]、[basicLogicalOperators][sl]、[Expression][se] | 明确阶段、节点输出和表达式属性；类型及函数仍归 DuckDB |
| [RuleExecutor][sr]、[RuleExecutorSuite][st]、[Optimizer][so] | 批次、稳定点、迭代限制、完整性和必要规则；不迁入 Spark 类型语义 |
| [SparkPlanner][sp]、[SparkStrategies][ss]、[ShuffledJoin][sj] | 策略与输入分布；保留现有 PP/RDD 和 DuckDB Hash，未读完整 CBO 与全部策略测试 |
| [subquery][su]、[DecorrelateInnerQuery][sd]、[HashJoin][sh]、[BroadcastNestedLoopJoinExec][sn] | Semi/Anti/Existence/LeftSingle、domain 和多行检查；MARK 三值不能与存在标记等同 |
| [SubquerySuite][sut]、[DecorrelateInnerQuerySuite][sdt]、[ValidateSubqueryExpression][sv] | NULL/重复、多行错误、COUNT 空集、相关 LIMIT、非确定性边界；未逐 SQL 复现新链路 |
| [AdaptiveSparkPlanExec][sa]、[AdaptiveQueryExecSuite][sat] | 有效物化、逻辑叶子、重优化及同一 Planner；保留 generation/Attempt/多端口体系，未读全部失败分支 |
| DuckDB plan_subquery.cpp、flatten_dependent_join.cpp、physical_left_delim_join.cpp、join_hashtable.cpp；test_correlated_side_effects.test | 原生 FIRST/COUNT/error、Delim 去重、SINGLE、多值 MARK 与相关组 NULL/空集；相同键不能合并副作用 |
| 当前 analysis.cpp、physical.cpp、physical_closed.cpp、fragment.cpp、PP/RDD/AQE 接口、scalar_boundary_contracts.hpp | 现有全局绑定、闭合资格、流式端口和片段边界；仅静态基线 |

以上测试仅读取，未运行。一般 bind data 重建/必要导入导出、UDF、完整 CBO/统计与全部调度恢复清单尚未核对，分别是后续实现取证项，不是推翻架构方向的条件。移植代码保留实际来源的许可证/NOTICE；依赖升级须重核受影响语义与协议。

## 11. 验收与未决项

结果 oracle 以固定 DuckDB 和明确的 PG 兼容例外为准；Spark 用于机制、结构及选型反例，只有计算语义一致时才比较其 SQL 结果。

验收分层覆盖 adapter 身份/作用域、绑定、规则与关闭路径、PP 分布/输入域、双 Worker、PG/Describe/Portal、状态/取消/失效重算及能力版本。并行能力检查真实读取域，不只数 Task。性能收益独立实测。

待细化的是局部绑定 API 的复用或 DuckDB 扩展方案、bind data 重建/必要导入导出、UDF 发布、完整规则清单、CBO 公式与统计覆盖、一般 Delim 映射、扩展 AQE 安装异常。语义服务与 Task 整体执行归 DuckDB、跨实例以固定定义重执行的边界已确定。首条垂直链用正常及反例验证实现；不预估确定排期，不以文档完成替代接口已可执行。

[sq]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala
[sl]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala
[se]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Expression.scala
[sr]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala
[st]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/RuleExecutorSuite.scala
[so]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala
[sp]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlanner.scala
[ss]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala
[sj]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala
[su]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala
[sd]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala
[sh]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala
[sn]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala
[sut]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SubquerySuite.scala
[sdt]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuerySuite.scala
[sv]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/ValidateSubqueryExpression.scala
[sa]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala
[sat]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala

[s-tree]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala
[s-query]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala
[s-plan]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala
[s-part]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala
[s-ensure]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala
[s-lqs]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/LogicalQueryStage.scala
[t-tree]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/TreeNodeSuite.scala
[t-planner]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala
[t-aqe]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala
