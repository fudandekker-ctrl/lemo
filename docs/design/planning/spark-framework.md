# Spark 规划框架与 DuckDB 计算语义

## 1. 状态与目标

本文限定于现行 C++ Spark 规划链。文中的永久节点、移植目标与实现约束适用于该链。`develop-execute` 的[规划目标](../planning.md#duckdb-distributed-planning)另行定义关系表示和分布式物理计划。本文维护 Spark 框架的职责、接口和适配原则；阶段、依赖及验收只在[迁移计划](../../development/roadmap.md#spark-framework-migration)维护。现有生产链路见[规划总览](../planning.md)，模块实际归属见[模块参考](../../reference/modules.md)。

下文描述 Spark 迁移目标合同，具体实现及验证边界见[规划内核参考](../../reference/planning-kernel.md#自有-lp-的首条执行链)。SELECT 和写入输入查询统一采用永久 Catalyst LP，经 C++ Spark 规划后交 Worker DuckDB 执行。早期小型 LP 原型已退役，不能据此宣称目标链路已完成或 Spark 机制已全部迁移。

### 实施方式与当前结构纠偏

实施以 Spark **4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e** 的源码为底稿：先移植分层、抽象、节点定义和机制，再适配 PG 与 DuckDB。框架合同与算子功能覆盖分开；单个函数、重载和复杂类型分支的非阻塞缺口归入现有owner待办，注明影响、归属与完成条件，不要求先全部补齐才推进主干接口；未支持路径明确拒绝。验证按完整批次及模块里程碑组织，迭代保持聚焦，不因每个节点重跑相邻回归；首批只执行部分节点，不授权建立另一套临时树模型、表达式模型或优化器。每个模块动手前须登记固定源码文件、类、关键合同、测试和必要差异；未核对项先核对，不从名称相似推定符合。

规划框架直接沿永久 Catalyst TreeNode、Expression、LogicalPlan 和 SparkPlan 演进，不再保留早期小型 LP 适配原型。原型退役及行为覆盖边界由[规划内核参考](../../reference/planning-kernel.md#自有-lp-的首条执行链)维护。

固定模块、源码文件、类/声明导航、关键合同、测试与当前候选位置统一维护于[移植对应清单](../../reference/spark-porting.md)，逐文件摘要与完整目录见其 JSON 索引。现有 PP 属性、Spec 和运行设施逐项核对后迁入，不因类名相似默认保留。

<a id="bound-pg-migration-scope"></a>
### 已绑定 PG 查询之后的翻译边界

本项目的迁移输入是 **PG 已解析、绑定和必要改写后的查询表示**，经现有 NativeQuery/owned 描述适配为永久 LP，再沿固定 Spark 的范围内机制走到 EP。1:1 指这段机制的职责、调用关系、状态转换和正确性约束，不要求复制整个 Catalyst 前端。

PG 已承担的名称/星号展开、未绑定关系和函数查找、View 名称及定义解析不列为主动补齐目标；已翻译代码保留，不据目录完整性继续扩展。共享组件只有指出实际绑定后消费者、输入/输出事实和不可省略的必要性，才作为下游依赖推进。分析阶段保留字段身份/作用域适配、LP 完整性检查、必要语义降低及表达式改写后的绑定事实失效/重绑，不按 Analyzer 类名一概删除或补全其所有职责。DuckDB 保留类型/函数绑定与 Task 内计算权威，PG 绑定结果也不能直接替代后端执行事实。

主干依赖顺序为：绑定表示→LP 身份/作用域适配→完整性与必要语义准备→Optimizer（含统计/CBO）→Planner/SparkPlan→物理属性/执行准备→RDD/Stage/Task→DuckDB；QueryExecution 从第一批起贯穿各阶段及对象/失败生命周期。AQE 闭环依赖真实物化交接，再复用同一 LP 优化、规划和准备入口安装修订，不以 observer 或独立 controller 存在代替。类型/函数/UDF 的非阻塞策略差异留原 owner，不要求先完成全域对齐。当前具体包和状态仍归[路线图](../../development/roadmap.md#spark-framework-migration)，此处不另建完成率清单。

AQE 的不可变约束作用于每个已发布的计划版本和实际执行事实，不要求整个查询始终使用初始 Stage 集或父域。source 重优化产生的新计算和新 Exchange 应沿同一 native lowering 形成下一执行版本，替换尚未启动的后缀；已物化输出身份、已派发 Task 契约及原有 Attempt/输出/恢复权威保持。旧读区间修订要求固定 Stage 和父域。普通 Hash 的 Source 候选已接入后缀重编译及安装，合并后的生产接线仍待运行验收。完整交接与剩余输入域见[AQE 后继包](../../reference/spark-aqe.md#native-source-replan-graph)。

### 首批永久接口与调整顺序

首批建立下列长期合同；功能实现可以分批，接口及机制不得另走简化版本：

1. **TreeNode<T>**：统一 children、with_new_children、map_children、transform_up/down、find/collect/foreach、fast_equals，保留 Origin/tag 与树形状约束；使用 C++ 显式复制和受控共享替代 Scala 反射及 GC。pattern/pruning 的机制也在对应清单，不因首批不用而换成不兼容遍历。
2. **Expression / NamedExpression / AttributeReference / Alias / ExprId**：统一表达式树、引用与作用域身份、canonicalized/semantic_equals、类型/NULL/确定性事实；具体计算不落到 C++ eval。DuckDB 语义附件与全局表达式身份分离；绑定环境缺项须补引擎或桥接接口。
3. **QueryPlan<T> / LogicalPlan / PhysicalPlan**：LP/PP 使用同一树基础；统一 output/expressions/references、表达式改写、完整性与逻辑链接。按 Spark 类定义节点字段和叶/单子/双子节点；不建立另一套临时 LP 模型。
4. **Rule<T> / RuleExecutor<T> / Batch / Once / FixedPoint**：遵循固定源码的执行、终止、校验和观测合同；Analyzer、Optimizer、物理准备规则消费同一基础。Once 与 FixedPoint(1) 不混为一谈。
5. **QueryPlanner / Strategy / PhysicalPlan 的属性接口**：策略基于自有 LP 选择物理树；required_child_distribution / required_child_ordering 与 output_partitioning / output_ordering 分离，EnsureRequirements 负责必要满足。物理树之后才生成运行图，不能以 DuckDB 全局树作中间规划权威。
6. **DuckDB 语义服务与 Task backend**：服务只绑定类型、函数/UDF、转换、聚合状态和属性；backend 消费已冻结的本地计算区域，一次构造完整原生 Task 计划。普通 operator 间不增加强制数据边界；原生表达式/状态定义的编译期重建不等于行数据导出导入。

调整先后为：固定源码/测试清单与永久合同 → 通用树/表达式/QueryPlan 和 RuleExecutor 机制 → 按上游节点完善永久 LP、Alias/聚合字段及 adapter → 长期 PP 树/策略/属性准备，并收敛已有端口图为 lowering 表示 → 完整 Task backend 与已有执行用例重新接通 → 真实 PG 验收 → 后续算子/规则/统计/AQE 覆盖。已存在代码仅在对应核对后迁入，替换部分及时退出；不把原型包一层基类就算移植完成。

固定源码目录与入口对应已经建立；各模块的合同逐项核对、移植和运行验证仍依[路线图](../../development/roadmap.md#spark-framework-migration)推进。源码/测试的读取不等于迁移或运行验证；完整框架移植与功能覆盖分别验收。确需改变 Spark 核心职责、状态转换或正确性机制时，先列出具体不兼容点、最小适配及影响，再讨论。

目标：以固定 Spark 为依据，用 C++ 建立 LP、PP、规则框架、关系优化、物理规划和 AQE；复用现有 RDD、Stage/Task、Shuffle、调度及恢复。DuckDB 提供类型、函数/UDF、转换、局部计算、聚合状态、内存及 spill；PG 提供前端绑定、权限、协议和会话。

“完整”是既定批处理 OLAP SQL 主链路闭合，不等于一次实现全部 Spark API、流处理、数据源和 JVM 执行器。固定上游目录中的节点、规则、策略须逐项登记为机制迁移、语义适配、已有实现待核对、未实现或范围外；同名类不能证明完成。

### 算子迁移范围

迁移以批处理 OLAP SQL 的必要职责为边界，不以固定 Spark 类目录或功能家族作为必做清单。每项先判断产品是否需要，再确定唯一承接者、必要语义与验证；已有定义、未实现、语言或目录名称都不能单独决定保留或删除。

流处理、任意 Python/Pandas/R 用户代码、外部脚本、Dataset 对象函数/iterator/encoder 执行及 JVM 对象聚合不属于当前产品目标。源清单保留身份与排除理由，范围外项不计活动任务或验收分母，也不作为实现完成。名字位于 Python/Object 域而实际承担原生表达式或批处理辅助职责的代码，按真实职责保留或收敛。

数据源只有 Read / Write 能力合同，Hive 可提供目录/分区元信息，不另建 Hive/V1 reader 或两代连接器执行体系。统一 Scan 继续承担固定身份、Schema、分片和可证明的下推/分布属性；文件读写、提交与恢复仍遵守各自 owner，不凭旧节点声明省略必要 Shuffle。 批处理数据源不暴露微批、连续读取或流式写入能力标记与构造接口；混合扫描/RDD 描述仍可保留流式身份用于准入拒绝，不构成流执行支持。

批处理 Session 窗口目标保留；未接通的执行节点和现行拒绝应与后续实现分开记录，不因其名字或流式邻接字段而删除。常规 SQL 关系优化、分布式规划、调度、Shuffle、AQE 和故障清理按既有职责继续推进，局部计算、聚合状态、内存和 spill 仍由 DuckDB 拥有。

## 2. 唯一主链路

    PG Parser → Analyze / Rewrite → PG Query
        → adapter → owned ScopedLogicalQuery
        → DuckDB 语义绑定 + lemo 关系分析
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
| lemo 分析/优化 | 关系作用域、规范化、子查询降低、规则批次、统计及成本 | 不另造函数执行和类型提升内核 |
| DuckDB 语义桥接 | 函数/聚合/窗口/转换绑定、类型、能力、常量计算 | 不决定整个查询的关系结构、Join 顺序及分布 |
| lemo PP | 实现选择、输入要求、输出保证、Exchange、lowering 合同 | RDD/Worker 不临时补选算法 |
| lemo AQE | 有效物化替换剩余 LP 叶子，复用同一规划入口 | 不重读 latest 或另选 Attempt |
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
| BindingEnvironment | frontend 确定的方言/兼容版本、引擎构建、函数/扩展目录版本、时区、collation、语义设置及已有兼容规则版本 |

LP 的 ExprId 与现有 PP ValueId 通过显式映射交接，不再建立另一份独立字段权威；作用域内身份、输出出现位置和跨层映射分别表达。native ColumnBinding 只属于所生成片段的局部绑定域，不能反向成为全局 LP 身份。

第一份覆盖清单包括现有 Relation/Empty/Values/Generator、Project/Filter、Join、Aggregate/GroupingSets、Distinct/DistinctOn、Union/Intersect/Except、Sort/TopN/Limit/Offset/WithTies、Window、CTE/共享、子查询和受管写入输入。Spark 无同名节点的功能登记为适配，不能顺带丢掉现有 SQL 能力。

LP、分析完成和优化完成分别校验。游离字段、未解析参数、未降低的执行语义不得进入 PP。必要降低不受可选优化开关控制。未知关系节点不能自动包成整个单任务区域。

## 4. DuckDB 语义服务

### 4.1 绑定合同

拟议职责为 BindExpression、BindAggregate、BindWindow、BindCast、EvaluateConstant、CheckBoundaryCapability；名称不是已存在 API。请求携带已声明作用域、精确类型与 BindingEnvironment；返回完整 LogicalType、实际重载、插入的转换、必要 bind data、NULL/稳定性/异常属性和能力证明。

不得只返回函数名和类型字符串。未知语义属性显式为 Unknown，不能猜成 pure/total。PG 的绑定承担权限和来源身份；DuckDB 决定后端计算定型，两者差异通过已有兼容规则与显式转换交接。PG 已折叠常量不能静默改义，Describe/执行/结果签名必须一致。

Master 后端 LP 可沿用当前 duckdb::LogicalType，包含 DECIMAL 参数、嵌套结构和 collation；这不等于复用 DuckDB 全局 LogicalOperator。frontend、协议和持久 Schema 继续使用 engine-free owned 表示，不跨进程传 Catalog 指针、回调或 Connection。

绑定可借原生 Binder/FunctionBinder 或隔离局部构造，必须证明没有顺带全局关系选择。`analyze_native_query` 对符合条件的 PG 纯投影使用[局部标量绑定](../../reference/planning-kernel.md#自有-lp-的局部语义绑定基础)，在单次批量请求内复用绑定结果。其余查询的完整 QueryNode 和 `Planner::CreatePlan` 仍限于兼容期类型分析，不参与全局关系规划。

上述是已确定的引擎接口职责，不是是否采用本架构的可行性条件。优先复用现有 DuckDB 能力；接口不足时，在固定 DuckDB 上补充语义绑定、片段构造或计算定义导入/导出能力。扩展保持版本、补丁、来源和测试明确，不另造 lemo 类型/计算内核，也不改回 DuckDB 全局规划。

绑定有两个使用时机：全局规划期间查询类型、转换和语义属性；Task 内对固定片段完成原生绑定和局部物理优化。两者均由 DuckDB 实现，但后者不改变 lemo 已选的全局结构。bind data 可从固定计算定义和绑定环境在新实例重新生成；仅对确需传输的内容提供稳定导出/导入，不要求序列化所有内部对象。

### 4.1.1 原生结构类型与字段注释

计算类型继续以 DuckDB LogicalType 为唯一权威；Spark StructField 的名称、nullable、metadata 属于规划 Schema 注释，不能因原生类型不携带它们而在规则里删除。现有 StructField/PlanSchema 通过不可变 TypeAnnotations 承接递归字段注释，并在工厂及消费者校验原生字段位置和类型；具名 STRUCT 校验精确名字，原生 TUPLE 由按位置的附件承接逻辑名字。Attribute/Alias、投影、字段/元素抽取、Schema/LocalRelation、属性绑定与具体子查询已有承接；未知附件与已知空附件分开，类型改写使旧证明失效。其余表达式的注释生成/合并、Union 合并和跨进程 Schema 尚待接入，不能宣称完整合同闭合。

推进 CreateNamedStruct/AliasHelper.trim/CleanupAliases 前，先补齐按原生字段位置对应的结构注释承接：原生类型及嵌套形状由 DuckDB 定型，规划注释沿 AttributeReference、Alias/toAttribute/newInstance、投影输出及 GetStructField ordinal 抽取保留；递归形状与原生类型不一致必须拒绝。原生函数输出未提供注释证明时须与明确的空 metadata 区分，不能用空注释覆盖已有字段事实。完整相等/规范化和 schema 比较分别沿对应 Spark 合同处理注释，不把字段 metadata 放进自制计算类型表或隐藏的类型字符串。

字段名由 DuckDB 对符合条件的常量表达式求值。绑定事实须关联名字表达式及原生返回类型，改写名字/类型后重新核验；struct 内容由原生 struct 构造完成，不增加逐值创建行、导出导入或物化。空 struct、重复/大小写字段名及原生字段命名规则必须逐项查固定引擎源码和实际入口；原生能力不足则按版本化扩展闭合，不能静默更名、丢字段或转 Gather。

这是现有原生类型与框架 Schema 注释边界的必要补齐；嵌套注释接口已有局部实现，CreateNamedStruct 已有局部原生构造验证，重复/空字段名已有局部原生适配，完整 Task/结果协议仍待闭合。具体源码对应、当前缺口和实施顺序由[AliasHelper/struct 前置](../../reference/catalyst-expressions.md#alias-struct-prerequisites)维护，不能只增加 CreateNamedStruct 类型标记就启用会删除 metadata 的 trim 规则。

<a id="dialect-semantic-binding"></a>
### 4.1.2 多方言语义与编译期实现绑定（目标，尚未完整实现）

#### 三类交付目标与类型归属

方言工作按三个Epic组织，目标与设计原则先确定，具体接口、兼容行为、实现及验证细节由执行者在推进中补充，遵循[任务委托流程](../../README.md#task-delegation)。

| Epic | 交付目标与取舍 | 完成判断 |
|---|---|---|
| EPIC-DIALECT-BASE / 方言基础能力完善 | 扩展固定DuckDB的类型、绑定、表达式/函数/聚合与执行支撑，共用类型描述、无损交接、绑定环境和实现身份；随Spark/PG真实需求完善，不另造两套基础机制 | 本阶段承诺的基础能力有真实消费者及匹配验证，优化前语义确定，Worker、AQE、重试和重建不改义，必要缺口闭合 |
| EPIC-DIALECT-SPARK / Spark 方言兼容完善 | 以Spark 4.0.1及明确兼容模式为目标，逐步承接类型、运算、CAST、函数、聚合、比较、NULL/错误和必要读写；由DuckDB及扩展实现，不将默认DuckDB行为冒充Spark行为 | 本阶段兼容范围有固定目标引擎依据和端到端验收，差异、限制和剩余范围明确；首包通过不等于完整Spark兼容 |
| EPIC-DIALECT-PG / PG 方言兼容完善 | 以PostgreSQL 17.4及明确兼容配置为目标，逐步承接相应计算行为及前端结果合同；既有DuckDB基准与PG兼容例外须显式决定保留或迁移，不能静默改义 | 本阶段兼容范围从绑定到计算及PG返回一致，具备目标引擎对照与验收；协议接入不等于完整PG兼容 |

类型不再单列泛化的完善Epic，任务按要兑现的目标归属：共用表示、无损交接和绑定机制归基础能力；Spark要求的类型映射及Parquet精度/身份保持归Spark方言；PG类型映射、numeric精度、OID/typmod和Describe/Portal/实际返回一致性归PG方言。任务归属不限制修改目录，方言任务负责完整行为交付，共用缺口通过关联任务/依赖由基础能力承接，避免重复实现。

已有类型任务的编号、成果、承诺和限定证据保留，先核实再建立确认缺口的实现或补证任务。格式/协议不支持时研究无损适配或提出有依据的限制，不静默截断、降精度、改成文本后宣称兼容；原承诺未满足须保留缺口，不能借归类消除。新增类型由对应目标方言的独立Feature承接，不要求创建任务时预先设计所有类型。Epic状态、归属及历史编号映射统一在[看板](../../development/spark-tracker/index.html)维护；归类不表示已实现或已验收。

<a id="dialect-function-selection"></a>
#### 统一多方言函数绑定与物理实现选择

T50 的目标是让内置函数、运算符、转换及获准的 UDF/UDAF 共享一套选择依据。前端保留已完成的绑定和权限事实，提供版本化的兼容要求。Lemo 依据方言、查询设置、参数类型和必要的语义参数选择物理候选。DuckDB 负责候选内部的原生重载、绑定和计算。T32 约束函数身份与求值，T33 的单机和分布式等价原则约束算子选择。具体方言的兼容范围各自验收。

方言身份由前端请求确定，查询绑定环境保留该身份及其版本。引擎兼容开关是执行配置。多个方言可以要求同一引擎配置，也可以共享函数实现。任何一项相同都不足以复用另一个方言的绑定结果。无标记旧查询保留原生会话设置。引擎提供的索引基准等能力只约束实际适配方式，不改变查询方言。

先按逻辑操作校验参数数量和允许的输入域。仅允许该方言声明的显式选项覆盖方言默认值，未标记请求使用原生设置。用冻结的有效配置和实际重载匹配唯一候选，再按函数合同落实 NULL、异常和求值顺序。诊断只能观察已绑定的选择，不能决定执行路径。

增加方言时，在 `DialectProfile` 登记版本化身份、后端模式、算术规则、函数族的差异策略和比较策略。比较策略统一声明等值、排序、Hash 的键和省略 NULLS 时的排序来源。分区与窗口复用同一键需要通过等价性校验。函数族根据所需策略生成适用方言集合，并核对各输入域的唯一候选。复用已有策略的方言无需给 Join、Shuffle、聚合和排序分别添加身份分支。延迟编译、缓存复用及 Worker 恢复都消费同一份冻结环境。新增候选不得使原有输入出现歧义。具体编码和候选示例见[查询语义环境](../../reference/planning-kernel.md#查询语义环境的固定与执行交接)。

逻辑函数定义名称与身份、参数约束、结果推导、NULL、异常和求值义务。物理实现声明原生入口、支持的输入域、配置条件、绑定数据和恢复要求。解析器根据已确认的方言要求、配置、类型和语义参数匹配实现。已绑定函数保留选中实现及完整的类型和语义事实。四项职责可以复用现有表达式、原生 Binder 和快照，具体接入范围见[规划与执行交接](../../reference/planning-kernel.md#查询语义环境的固定与执行交接)。

同一逻辑调用可以选择不同实现，多个方言也可以共享同一实现。先按语义和输入域排除不匹配的候选，再检查目标执行环境与物理能力，最后才允许按成本选择。重载歧义、缺失必需参数或无法证明语义等价时，按绑定合同延期或明确拒绝。重新绑定只发生在拥有语义决定权的规划阶段。Worker 恢复原生对象时若发生原生重绑，仍要满足原定义。 当前内置候选按函数族登记，要求每种合法输入与配置恰好命中一项，具体重载交给 DuckDB。Join、Shuffle 的键和聚合状态继续由各自的比较、分区和合并合同约束。

| 选择依据 | 必须区分的情形 | 可观察的验收结果 |
|---|---|---|
| 配置与方言 | 例如除法、取余的错误、NULL 和浮点行为 | 常量、列和参数按同一规则求值。不同会话隔离，默认值改变或跨 Worker 重试不改义 |
| 类型与语义参数 | 例如 ROUND、TRUNC 的 DECIMAL 精度与普通运行时精度 | 精度影响返回类型时提前确定并参与身份。普通参数保留运行时求值，改变语义参数后旧定义失效 |
| 比较与分区 | 例如大小写不敏感的字符串键 | 对任何可匹配的两键，按同一 Hash 合同和桶数计算的桶号必须相等。无法证明时使用已准备的合法键、其他合法计划或拒绝 |
| 状态与合并 | 分组代表值、状态布局、版本、合并及最终结果 | 能力证明随环境和函数定义失效。部分聚合与完整组结果一致，未获合并资格的状态不跨 Task 合并 |

验证同时观察分析类型、优化前后结果和错误、真实物理实现及跨分区交接。分桶一致只保证可能匹配的行能相遇，最终相等仍由 Join 谓词判定。普通等号与 NULL 安全等号保留各自的 NULL 行为。实现可以共享原生绑定入口和快照，不要求为每个函数再建同构的逻辑节点或注册表。

#### 设计选择与职责

方言由 frontend 确定，类型、表达式、运算符、CAST、函数/UDF 与聚合/UDAF 的后端计算语义统一由固定 DuckDB 及其版本化扩展承担。PG、MySQL、Spark 等是目标方言来源，不表示这些 frontend 或完整兼容能力已经开放。相同 SQL 在不同方言下允许产生不同类型、结果和错误；每种方言只承诺经过明确准入的兼容范围。

Lemo 共用关系规划、分布式算子、RDD/Stage/Task、Shuffle、调度和恢复；不在 Catalyst 或 Worker 外另造方言计算器、类型提升表或聚合状态实现。DuckDB 侧的“统一承担”包括语义一致的原生实现、原生表达式组合、扩展函数以及确有必要的固定内核修改，不意味着现成 DuckDB 已提供所有方言语义，也不把全局关系规划重新交给 DuckDB。

| 所有者 | 本合同中的职责 |
|---|---|
| frontend / adapter | 决定方言及会话输入；保留名称、作用域、权限、参数、已绑定身份与转换，输出 owned 描述；客户端结果展示仍归 frontend |
| DuckDB 语义服务 | 按固定环境解析计算类型、选择重载和必要转换，返回语义属性、比较域及执行能力；实现方言计算差异 |
| Lemo 分析/优化/PP | 消费已绑定事实，执行合法关系改写、分布与算法选择；不以 Spark 类型规则覆盖目标方言 |
| Task backend / Worker | 将固定定义实例化为完整原生片段，校验实现及环境并执行；不按函数显示名或可变会话重新选择方言 |

#### 从逻辑名称到固定执行定义

    frontend：SQL + 方言/兼容配置
        → owned 查询 + BindingEnvironment
        → DuckDB 局部语义绑定
        → 有类型、有语义身份的 LP
        → Lemo 关系优化与分布式物理规划
        → DuckDB 固定计算定义与 Task 片段编译
        → Worker 校验、实例化、执行

逻辑名称与执行实现分离。例如 `add` 可以是多个方言共用的逻辑名称，但名称本身不证明结果类型、溢出或 NULL 行为相同。逻辑优化之前必须确定准确类型、必要转换、语义合同和优化所需属性；不能把这些决定一起推迟到编译末尾。具体函数实现可以在语义绑定时选定，也可以在最终片段编译时从满足同一合同的实现中选择，不强制设置一个统一的末尾绑定阶段。

下表描述目标交接事实，不预冻结类名、注册 API 或 wire 字段：

| 描述 | 必须固定的事实 |
|---|---|
| 绑定环境 | 方言及兼容规则版本、影响语义的会话设置、时区/collation、函数目录快照或等价版本身份、引擎与扩展实现版本 |
| 已解析逻辑调用 | 逻辑身份、精确参数/结果类型、显式转换、必要语义参数、NULL/稳定性/异常/副作用与求值边界、语义合同身份 |
| 原生执行定义 | 实现身份/版本、实际重载、必要 bind data 或可重建描述、目标 Worker 能力及输入/输出校验合同 |

语义合同身份区分“什么行为”，实现身份区分“哪个版本实现它”；同一实现可服务语义一致的多个方言。相等、规范化、公共表达式复用和计划缓存必须纳入相关身份及环境，不能只比较函数名或原生类型。表达式、参数类型或语义参数改变后，旧绑定事实必须重新核验。

普通输入值在执行时仍是参数或列值。只有影响重载或计算行为且必须编译期确定的参数才纳入绑定身份；此类值变化后重新绑定，未确定时延期编译或拒绝，不猜测。query/transaction 稳定值由其合法作用域固定，不在每次 Task 重试时重新读取当前时间或会话值。

PG 已完成的绑定、CAST、常量折叠和权限检查是不可丢弃的输入。若前端已按某种规则折叠，后端不能恢复原表达式后改成另一规则；适配应在不可逆处理之前参与，或完整保留已有行为并按合同准入。Describe、Portal 和执行使用同一绑定结果。当前 PG 接入仍保留已登记的 DuckDB 基准与 PG 兼容例外，本设计不静默改变已有查询结果。

#### 类型、运算与比较的实现边界

类型的语义身份、逻辑参数和物理表示分别表达。相同宽度的整数可以复用原生向量，但运算的溢出/转换合同仍须准确绑定；不同方言的同名类型也不必各造一份向量布局。后端计算类型仍归 DuckDB LogicalType；若需要新增值域、collation 或独立类型能力，在 DuckDB 类型/绑定机制中补齐，不用 Lemo 的字符串标签假装已获得原生支持。

实现选择按下列顺序研究，语义不符时不得仅因可执行而采用：

1. 复用符合合同的 DuckDB 原生类型、函数、CAST 和比较实现。
2. 用原生表达式组合准确表达差异，保留短路、NULL、错误行域和参数求值次数。
3. 增加版本化 DuckDB 扩展函数/聚合；类型提升、特殊求值或原生能力缺口确需修改内核时，补齐对应绑定或执行入口及测试。

最终参数/类型适配不能悄悄改变已分析的返回类型、NULL、错误或比较合同；如需改变，返回语义分析重新绑定。前端名称映射、函数别名或最终结果 CAST 均不能单独证明兼容。

Join、GROUP BY、DISTINCT、排序和 Shuffle 引用同一原生比较域及一致的 Hash 合同。等价关系、NULL、NaN、正负零、collation 和嵌套值须按目标能力逐项闭合；仅替换标量等号而保留不相容的原生分组/Hash 不构成合法方言实现。原生 Hash 版本合同继续适用，不另造一套方言 Hash 内核。

#### 优化、UDAF 与执行约束

优化器只消费绑定事实及规则所需证明。可失败算术不能无条件按实数代数重排，有副作用/易变函数不能任意复制、合并或提前求值；未知属性保持保守。必要语义降低不可关闭，可选优化关闭后仍保留合法计算与分布路径。

UDF 与内置函数使用同一绑定合同，额外核对注册身份、实现版本、部署及权限依赖；它不自动开放任意动态库或其他语言运行时。UDAF 的 initialize/update/combine/finalize、状态类型与版本、空输入、NULL、DISTINCT/FILTER 和顺序约束由原生实现提供。Lemo 根据能力选择部分聚合或完整组执行；存在 combine 回调不证明跨 Task 合并、状态恢复或任意合并顺序合法。函数扩展和发布前提仍由[类型设计](../types.md#函数扩展的前置契约目标尚未实现)维护。

影响物理形状的分组、排序、状态合并能力必须在 PP 选择前可查询；最终绑定验证满足这些要求，不在 Worker 偷换算法。关闭部分聚合等优化时，完整组执行也必须满足原有分布及资源准入。

执行期允许数据相关分支、原生局部优化和执行状态分配，但不得读取可变方言配置来重新决定计算行为。片段恢复可以按固定身份重建原生对象，不能按同名重新挑选语义。Master/Worker 使用相同引擎、扩展和定义版本；缺实现、环境不符或声明不符时明确失败，不降级为默认 DuckDB 行为。缓存失效、AQE 重规划、重试及跨实例重建均沿同一固定环境，原 Task/Attempt 输出及提交权威不变。

#### 当前依据、差距与验证要求

已静态读取固定 DuckDB **v2.0.0** 的 [FunctionBinder](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/function_binder.cpp) 与 [函数执行入口](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/expression_executor/execute_function.cpp)：可复用实际重载、转换、BoundFunctionExpression、bind data 和原生向量执行。该依据不证明所有方言都已有对应实现。

该版本的 [DialectCompatibilityMode](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/common/enums/dialect_compatibility_mode.hpp) 包含 NONE/SPARK；[lambda 执行辅助对象](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/lambda_functions.cpp) 读取连接的兼容模式，选择从 1 或 0 开始的索引。它是已有局部兼容机制，同时说明“所有方言行为已在编译期冻结”尚不成立；实施本目标须逐入口处理，不能只在 Lemo 计划加一个 dialect 字段。

本项目已有局部语义绑定、原生函数/聚合描述及表达式快照恢复。快照 v3 和原生 I/O 载荷 v2 接入有限设置集的查询语义环境，覆盖连接固定、RDD/AQE 编译继承和 Worker 恢复前安装；范围、固定源码依据及场景归[规划内核参考](../../reference/planning-kernel.md#查询语义环境的固定与执行交接)。完整 BindingEnvironment、函数目录/通用 UDF 部署身份、全部设置与 frontend 配置映射仍未闭合。完整方言类型/CAST/比较/函数/UDAF 实现及相应上游测试尚未逐项核查，不据局部入口宣称整体可直接复用。

后续实现先选择明确的方言版本、模式和独立行为，验证从 frontend 到 DuckDB 绑定、LP 优化、Task 与结果的完整边界，不在此预选或承诺完整 PG/MySQL/Spark 支持。至少覆盖：

- 同名表达式在各已声明方言下的类型、结果、NULL 和错误差异；常量、列值与参数路径，Describe/执行一致性。
- 数值边界、CAST 舍入/失败、短路和求值次数；折叠/下推/重排前后与相关优化关闭时保持语义。
- 比较等价类、分组/DISTINCT、排序与跨分区 Hash；聚合空输入、NULL、有序及状态合并资格。
- 同一进程中不同方言会话隔离；缓存失效、错误实现/版本拒绝、配置变化及重试不改义。

目标方言兼容行为以固定版本的该引擎及明确例外为 oracle，DuckDB 默认合同仍以固定 DuckDB 为 oracle；不能用 DuckDB 自身结果证明与另一方言一致。公开协议、依赖/补丁、部署和状态编码的具体变更须在对应实现范围明确后设计及授权，本节不冻结 ABI 或授权实现。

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

<a id="optimizer-migration-goal"></a>
### 优化器迁移目标与任务原则

Spark优化器完善覆盖固定Spark 4.0.1的规则框架、批次、关系改写、统计及成本选择和真实规划接入，不将目标缩为NULL或异常保护。具体规则或紧密相关规则组作为Feature，框架接线、统计接入、现状核实和验收作为Task，确认缺陷作为Bug；遵循[任务委托流程](../../README.md#task-delegation)，创建时明确目标、完成条件和原则，具体适配及验证方案由执行者补充。

默认保留固定Spark的规则机制、顺序、适用条件和正确性约束；改写必须服从[已绑定的目标方言语义](#dialect-semantic-binding)，类型、NULL、溢出、异常、确定性和求值义务不足时保持保守，并关联方言基础/兼容任务补齐证明。DuckDB拥有Task内局部优化与计算，C++规划拥有全局关系及分布式选择，不各造一套计算内核。可选优化独立关闭后仍有合法计划；必要语义降低、分布/排序准备及正确性校验不可随之关闭。

先沿固定源清单、当前实现、真实消费者和已有证据核实覆盖，保留已完成的限定范围，再登记确认的实现或补证缺口，不从同名规则或缺报告推定完成/未实现。默认排除须记录原因、剩余工作及接纳条件，不能用长期排除隐去迁移缺口。阶段验收要求本阶段承诺规则的实际接入、合法启用组合和关闭路径均有匹配证据；切片通过不代表整个优化器完成。状态及任务总账由[看板](../../development/spark-tracker/index.html)维护，不在本页另建进度表。

### 规则与规划合同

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

Task 执行是固定输入与计算定义到候选输出的完整 DuckDB 工作单元：读取原始数据分片或已选 Shuffle、局部绑定/优化、计算及数据生成、写出 Shuffle/结果/目标表数据。lemo 定义输入范围、分区路由和输出合同，并拥有传输、调度及发布元信息；内容读取、计算与实际数据写出由 DuckDB 原生能力承接。现有批次边界适配是胶水，不成为第二套行值计算或读写引擎。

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

普通广播 `LeftSingle` 的物理图使用 `ClosedSubquery(Single)`，对应现有分区子查询 Task 编码。外侧输入保留实际分区，右侧完整复制到各读取 Task，DuckDB 检查每个外侧行的多匹配并返回无匹配的 NULL。

首个子查询增量优先已去关联、键域明确的 SINGLE/存在连接；一般 domain、NULL-aware 多列条件和相关排名分别交付。不能为一次覆盖而取消既有求值保护。

## 8. AQE 与恢复

<a id="aqe-migration-goal"></a>
### AQE迁移目标与任务原则

Spark AQE完善覆盖固定Spark 4.0.1的自适应规划机制、具体优化能力及真实生产控制链：有效物化统计驱动剩余计划优化、重规划、校验安装及后续执行。阶段创建/就绪、统计交接、重规划安装和分区合并、倾斜处理、动态Join选择、复用等分别形成可独立交付任务；任务只需先明确目标和原则，执行者沿原owner形成具体方案，不在创建时预设每个机制实现。

AQE拥有后续计划的策略修订；既有运行时继续拥有Task/Attempt、选中输出、物化有效性、取消恢复和执行安装事实。新AQE接管同一域策略后旧策略退出，不保留第二决策者；规划图生命周期沿现有owner/GC方案闭合，不重新选型，也不把GC当作取消、发布或资源释放。AQE复用初始规划入口并服从已绑定方言语义，DuckDB继续拥有Task内计算。

先核实当前组件、真实消费者及已有证据，再补确认缺口。规则验收和“物化完成→取得有效统计→重规划→校验安装→后续执行”的真实控制链验收分别记录，并覆盖相关失败、取消、迟到事件、安装异常和图生命周期；可选AQE/规则关闭或候选不合格时保持合法静态计划，合同损坏明确报错。阶段关闭须有承诺范围内的实际接入与匹配证据，不能由抽象Stage或局部规则通过推定完整AQE。任务状态仍归[看板](../../development/spark-tracker/index.html)，当前实现/证据见[AQE参考](../../reference/spark-aqe.md)。

### 自适应与恢复合同

复用 QueryService、DAGScheduler、TaskScheduler、Registry、OutputTracker、Shuffle 和 Worker 的现有权威，不另建调度器。

有效物化成为 LogicalQueryStage 类叶子，含逻辑输出映射、运行时统计和物化身份；对剩余 LP 执行专用规则，调用同一物理规划/准备，比较并安装候选。存储字节不是解码内存或 Hash 表额度。

引用核验 Query、Stage 轮次、generation、选中 Attempt、端口、字段/Schema、Hash/顺序和版本。失效撤销事实，已启动任务不原地改写；取消阻止新安装，重试使用固定来源和语义环境。拒绝候选保留原有效图，安装异常沿原失败/清理路径退出。

跨实例恢复的默认单位是 Task 重执行：在另一 Worker 创建新的 DuckDB 上下文，读取同一固定输入、执行同一计算定义，产生新候选输出。不迁移旧 Hash 表、聚合器、连接、内存或 spill 状态。运行时有局部状态不影响该重执行模型；前提是固定输入仍可读、引擎/函数环境匹配及必要查询级值已按语义固定。业务表写入仍以 Attempt 隔离候选和唯一提交协调防止重复提交；可重执行计算不等于可以重放未知结果的业务提交。

现有多对象安装没有已证明的完整原子性；扩展 AQE 前验证基版本、逐步安装失败围栏及清理，详见[现有 owner](../master.md#aqe-激活异常与独立快照契约)。不因此宣称具备 master 重启接续、HA 或跨查询结果复用。本次未重新完整审计 Spark 调度器和 Shuffle 丢失恢复，不能登记其已 1:1 迁移。

## 9. 现有模块的复用与替换

| 现有归属 | 目标变化 |
|---|---|
| [PG 适配器](../../../modules/frontend/postgres/src/pg/plan_adapter.c)、NativeQuery | 保留权限/作用域出口，映射 owned LP；协议版本化，Describe/执行共用语义绑定 |
| plan/、physical_*、typed_execution | 在现有归属增加 LP/表达式；复用 PP 属性、prepare 和校验 |
| native_planning/query/analysis/physical | 全局 QueryNode→Optimizer→LP 选择退役；收敛为语义绑定和原生 lowering |
| optimizer/ | owned LP 规则、统计/CBO与策略；迁移已有 Join/Hash/Exchange/runtime-filter 机制 |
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

现有结果 oracle 以固定 DuckDB 和明确的 PG 兼容例外为准；目标多方言的 oracle 选择见[方言语义绑定](#dialect-semantic-binding)。Spark 的规划机制对照不自动作为默认 DuckDB 计算的结果 oracle，只有已声明的语义合同一致时才比较 SQL 结果。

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
