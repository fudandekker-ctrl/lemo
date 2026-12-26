# Catalyst 规则执行移植

本页维护通用 RuleExecutor、指标和查询级跟踪的实际合同。[固定移植清单](spark-porting.md#rules)维护上游定位，[框架设计](../design/planning/spark-framework.md)维护长期职责。通用执行器与多个实际逻辑规则已在独立测试中消费；Analyzer/Optimizer基类和Resolver后处理已有内部消费者；生产读会话装配 [ReadOptimizer](../../modules/query/integration/src/native_read_session.cpp#L603) 和查询级 SQLConf。当前 SQL 支持范围见[能力矩阵](../development/capabilities.md)，早期接入缺口与验证范围见[收口记录](#optimizer-basic-sql-closure)。

<a id="optimizer-basic-sql-closure"></a>
## 优化器收口与基本 SQL 接入缺口

本节是固定43文件源码迁移后的接入缺口 owner；[覆盖账](../development/spark-tracker/index.html#optimizer-source-migration)保留逐文件源位置、分支和四类状态，不另建能力完成率。核查基线 `0f6a8f86a404e32196acd8958f37cfd18f4a99e2`，仅静态源码及已有审查记录；没有编译、执行测试或SQL。本次复审针对状态矛盾、必要接口归类与正式入口的关键接缝，没有重新独立审计43份全部既有算法。独立静态复审发现的旧状态残留已清理，v2复审无剩余可操作文档问题；不扩展为全仓或运行验收结论。

### 收口结论

| 旧命题或易混淆项 | 当前结论与处置 | 尚未取得的证据 |
|---|---|---|
| 19仍写Object四规则未翻译、默认批次未装入 | 失效。41四规则主体及helpers已补，原批次按固定顺序装入；19改为引用41，不重复记缺失 | 源码与静态复审不证明默认整链运行通过 |
| 41有序函数组合consumer仍拒绝全部输入 | 失效。已沿现有恢复接口生成DuckDB invoke/CASE；未知叶provider和快照环境不符仍拒绝 | 新增调用次数、NULL、异常、嵌套与快照断言均未运行 |
| 38补了14种表达式 | 只有优化器类型选择及必要role接口；Base64/TryEval/GetDateField/LastDay/ExtractIntervalPart/ArraySetLike/AddMonths/DateAddInterval/DateDiff/DateAddYMInterval/TimestampAddYMInterval/TimeAdd/FindInSet/BinaryPredicate的对应表达式算法、构造及native消费者不因此完成 | 不把接口记为表达式算法覆盖 |
| 31、41必要对象/高阶节点已存在 | 31含DML谓词承载结构、ArrayFilter/ArrayExists/MapFilter规划及绑定；41含对象LambdaVariable/MapObjects/ExternalMapToCatalyst规划结构；Invoke仅有本规则所需身份接口。它们不是整个上游表达式文件或执行器迁移 | 高阶函数/对象转换的DuckDB执行未补齐 |
| 文件主体已对账，所以基本SQL已可运行 | 不成立。已翻译规则与正式入口可接受的LP/表达式、实际services、PP/RDD消费者及运行证据分开；下面按完整接缝登记 | 不用工厂数、旧SQL结果或接口存在推导贯通 |

### 基本 SQL 的核查边界

该次核查聚焦当时显式启用的 **Spark 读规划链**，从 PG 已绑定查询描述经过 Catalyst LP、Optimizer、Spark 物理规划和 RDD，直至 DuckDB Task。下表按该次核查的接缝和证据记录。基本集合包括普通批查询的投影/过滤/CASE/算术与类型绑定、Join、GROUP BY/HAVING与常见聚合/DISTINCT、子查询、排序/Limit/Offset和集合组合；不把所有日期函数、复杂对象、Python、写入或流式能力纳入“基本SQL”。下面是集中缺口清单，尚非全量SQL兼容声明。

| 编号/优先级 | 当前实现与确认缺口 | 最小完整闭合边界及后续证据 |
|---|---|---|
| B01 / 首要：子查询完整降低链 | 已沿既有描述接入Scalar/Exists/InSubquery及显式OuterReference；Before递归核对原生绑定/外层作用域，After拒绝残留相关表达式；domain比较、原生First、空输入聚合、Limit/Offset服务已装配。nullable值位置IN使用独立NullableMarkJoin；semi/anti及COUNT/HAVING仍沿原规则。存在性、nullable mark及LeftSingle以完整build接原生dependent-join/布尔量化；计算型build与typed空build复用既有交接。仅源码实现，未编译或运行 | 完成条件为正式入口到PP/RDD/Task的同一机制闭合：TRUE/FALSE/UNKNOWN、空域、标量0/1/>1行及COUNT/HAVING修正；新增/既有断言均待运行。volatile/复杂相关类型和原生域资格仍有限定，不能由节点构造或43文件核对推导任意子查询已支持；见下方实现与资格边界 |
| B02 / 必要：聚合及降低产物的消费者闭合 | 普通native聚合、DISTINCT重写、Expand、AggUtils和原生状态机制均已有；入口已补完整已准入scalar分组表达式→聚合输出身份，复用源PullOutGroupingExpressions及现有派生key Project。LP准入要求Complete，物理相位另由AggUtils/producer认证；顺序依赖和Expand确定/不抛错门禁保留。源码修改与新增断言未编译未运行；见下方B02范围 | 核对常见COUNT/SUM/AVG/MIN/MAX、全局空输入、nullable分组、HAVING、单/多DISTINCT与FILTER从绑定→重写→Partial/Final或合法Complete→结果类型的完整边界。区分已有守卫、真正缺消费者与尚无运行证据；不预先宣称现有限定均须放开 |
| B03 / 必要：表达式、类型绑定与准入闭包 | 入口已接通用已绑定Add/Subtract/Multiply、限定整除/Divide、ABS、decimal/浮点/DATE字面量及DATE±day；比较按原生type-only选择目标并显式Cast。CASE/COALESCE/NULL及隐藏计算排序键沿真实槽交接，准入恢复完整定义，Filter/Join保留error barrier。DOUBLE默认除法继续保留既有资格门禁；未认证表达式族仍拒绝，38的日期等role接口不算全算法完成 | 按基本表达式族核对PG已定型描述→永久节点→native绑定/重绑定→Before/After准入→Task编译；先闭合CASE/COALESCE、普通算术/比较、NULL、decimal及常见日期时间类型的实际绑定合同。保留collation、精度、ANSI/TRY、错误/确定性/NULL附件证明；不按函数名字放行或重新解析业务SQL |
| B04 / 必要：正式入口与批次组合证据 | 正式入口已有LP→Before→Session→Analyzer/Optimizer→PP/RDD/Task交接；本轮补native profile的PlanSubqueries递归准备，并解除已有NAAJ消费者前的旧拒绝。默认批次/终止/非可排除规则已静态核对；运行证据仍缺 | 前三包接缝就绪后，以同一制品、同一query SQLConf及来源快照核对实际Analyzer/Optimizer/PP/RDD/Task计划、来源/输出身份、失败与可选优化关闭路径；保留当前单引擎职责，不能调用另一个planner补失败。该项是集成/证据工作，不再添加零散SQL特判 |

### B01–B04 第一包复核记录（2026-12-07）

本次静态复核基线为 fda4f4917，工作区另有路线图/看板整理和重复 PG 拓扑断言清理。未编译、未运行测试或读取历史运行报告；下表记录已读接线与断言，父包保持待验收。

| 包 | 本次已读交接及现有断言 | 处理与剩余边界 |
|---|---|---|
| B01 子查询 | make_native_read_optimizer_settings 供给 decorrelation、predicate/scalar subquery 服务；正式应用夹具已有嵌套标量准备、0/1/2 行基数、错误与上下文恢复断言 | 保留已有降低与准备 Job 实现。fixture 结果执行器证明准备交接，真实 Worker 查询结果仍须匹配运行证据；本轮未发现可直接修改的生产缺口。 |
| B02 聚合 | default_batches 的聚合/Distinct 降低与原服务装配已有；正式应用夹具含计算分组、HAVING、FILTER 和多个 DISTINCT 的编译消费者 | 原有限定聚合消费者继续复用；完整状态、类型及结果仍按本节 B02 逐域验收。不能从单条 Cast 或 Join 测试扩大本包状态。 |
| B03 表达式 | 默认工厂供给 native Cast、比较、constant evaluator 和 associative arithmetic；Before/After 按实际绑定递归检查，已有规则/Task 与入口夹具分别覆盖 | integer Cast 新增断言只补默认批次/PG 组合。DOUBLE 除法、未知对象/类型、Rand 等资格门禁各自保留；未因缺本轮运行证据重新实现表达式算法。 |
| B04 默认组合 | ReadOptimizer→SparkOptimizer 与 QueryExecution 实际 native 准备接线已有；正式入口夹具已有默认批次、不可排除降低、可选关闭及标量准备断言 | 已有完整源码接线与未验证域分别保留。下一步逐个确认 fixture 的排除理由、规则 provider 资格和实际 LP producer，确认缺口后再形成实施包。 |

**启用边界对账。** [default_batches.cpp](../../modules/query/catalyst/src/optimizer/default_batches.cpp)依据本次 SQLConf 的 excludedRules 装配规则；[原生工厂](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)供给 query-owned 服务，未统一写入旧七项排除。optimizer_read/native_read_session 等 fixture 的七项列表只说明各自测试配置。OptimizeRand 的 native random_range 未由本工厂供给，[规则](../../modules/query/catalyst/src/optimizer/optimize_rand.cpp)在缺资格时保留原表达式；这与删除整条规则的默认批次位置不同。EliminateSerialization 已装配，但 [read proof](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_read.cpp)对 SerializeFromObject/DeserializeToObject 等缺实际 native 消费者的节点仍明确拒绝，不能通过取消排除获得对象执行能力。

**下一执行项。** 复用现有 OPTIMIZER-INVENTORY 和规则源卡，对 Rand、对象序列化及 JSON/CSV 的实际 producer、资格服务、消费者与 fixture 排除逐项核清；其余 Cast、NullPropagation、PushFoldableIntoBranches、整数重排按已有默认工厂及规则 owner 回填限定域。首先核 Rand 的真实来源与 DuckDB 随机函数语义资格，当前仅确认缺 native random_range 供给，尚未确认需要新增 provider 或放宽任何门禁。该项仍属核对阶段，不改变核心架构或默认配置。

### 对象序列化与 JSON/CSV 复核（2026-12-07）

本次只读当前源码与断言，未运行或新增产品实现；对象规则、JSON 和 CSV 的进度分别记录。

| 能力 | 实际生产接线与已有断言 | 缺口及下一步 |
|---|---|---|
| EliminateSerialization | default_batches 已装配；本地四类对象改写使用 identity_codec 及类型/annotations/nullable 证明。SparkStrategies 已能生成 SerializeFromObjectExec/DeserializeToObjectExec | native read proof 仍拒绝 SerializeFromObject、DeserializeToObject、TypedFilter、AppendColumns 等缺合格消费者节点，基础读工厂没有因此获得对象执行能力。非 identity codec 的逆转换证明也未实现；归对象表达式/执行专项，不能只解除 fixture 排除。 |
| JSON schema 裁剪 | native settings 已供给 NativeFormatOptimizerBackend，默认 OptimizeCsvJsonExprs 消费 format_expressions；原生 JsonToStructs/StructsToJson 恢复和 read proof 已接。optimizer_read_test 的 json_pruning_profile 去掉自身排除后检查 parser 宽度和输出身份 | 已有默认批次消费者及断言，退出“缺 provider/未装配”的待办。资格只覆盖获准类型、空 options、无时区/duplicate-key/required-schema/annotations 等条件；PG 业务表达式入口及完整运行证据另行核实。 |
| JSON 往返消除 | json_round_trip_domain 与 provider 的 can_eliminate_round_trip 认证限定容器；json_round_trip_profile 已有显式排除/开启、LocalRelation 原生值对照与输出身份断言 | 沿已有严格类型、NULL、metadata 与选项合同复用。源码断言存在不证明当前制品运行通过；未知数值/时区等域保持原资格。 |
| CSV 标量解析与裁剪 | 规则候选及 CsvToStructs 描述已有；format_template 明确拒绝并给出缺 native scalar CSV provider 的原因 | DuckDB read_csv 为表函数，不能直接充当逐行标量解析器。实现前先核官方标量能力/格式选项、错误与NULL合同及逐行消费者；本轮未读上游CSV源码，不据此断言上游完全没有可适配机制。 |

定位依据为 [对象规则](../../modules/query/catalyst/src/optimizer/eliminate_serialization.cpp)、[普通物理策略](../../modules/query/execution/src/spark_strategies.cpp)、[read proof](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_read.cpp)、[格式 provider](../../modules/query/native_planning/src/catalyst_binding/catalyst_optimizer_primitives.cpp)、[默认服务](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)、[格式规则](../../modules/query/catalyst/src/optimizer/optimize_csv_json_exprs.cpp)和[已有默认批次夹具](../../modules/query/native_planning/tests/optimizer_read_test.cpp)。全文中历史批次的“JSON/CSV 排除”只适用于其具名配置或历史迁移范围；当前基础工厂已供给 JSON provider，不再据该措辞判断所有 JSON 未实现。

**后续顺序。** Rand、对象执行与 CSV 标量 provider 分别登记前置能力，保留现有拒绝/资格。下一步核第一包尚余 NullPropagation、PushFoldableIntoBranches、整数重排和 Cast 的实际默认资格与消费者；复用已有算法与断言，核完后汇总第一包的确认缺口及依赖，再决定实施包。

<a id="optimizer-first-package-audit"></a>
### 第一包剩余四组与核对出口（2026-12-07）

| 规则组 | 本次已读源码事实 | 结论与边界 |
|---|---|---|
| NullPropagation | default_batches 装配，native settings 供给可信 Count 身份/重建、Cast 服务；规则对丢弃表达式、IN/子查询及 Window 采用 deterministic/nonthrowing/相关性等证明 | 限定实现和服务已有。fixture 排除不能代表基础工厂无接线；全部错误域及实际默认执行证据仍归本规则 owner。保留未知查询失败/来源错误边界，不通过删除门禁扩大接纳。 |
| PushFoldableIntoBranches | 默认批次直接装配六分支；safe_to_move 检查 deterministic/nonthrowing；右侧 IF/CASE 另查条件提前求值安全；既有表达式 binder/消费者按节点资格处理 | 源分支及错误保护已有。role allowlist 只证明结构识别，未实现表达式族仍是前置能力；历史 invalid_boolean 失败不改写为已通过，当前制品是否仍触发需匹配验证。 |
| ReorderAssociativeOperator | 默认服务绑定 native arithmetic；规则先做保求值顺序的 +0/*1 恒等消除，进一步 flatten/reorder 要求 can_reassociate；catalyst_arithmetic 的原生定义明确返回 false | 接线已有，checked 算术的结合律证明尚缺。不能为启用优化将 can_reassociate 改 true；先证明中间溢出/类型/求值合同后再决定扩展。 |
| Cast 比较 | 默认工厂供给 numeric/temporal literal、qualification、comparison/IN/InSet binder；规则按 native builtin/类型/异常资格处理；原有完整规则测试及新增默认批次/PG断言已有 | 限定消费者已有，DATE→TIMESTAMP 全域、别名/自定义转换、未资格类型等保留原式。新增断言未运行，整条规则不能标为已验证。 |

定位依据为 [NULL规则](../../modules/query/catalyst/src/optimizer/null_propagation.cpp)、[分支下推](../../modules/query/catalyst/src/optimizer/push_foldable_into_branches.cpp)、[整数重排](../../modules/query/catalyst/src/optimizer/reorder_associative_operator.cpp)、[原生算术资格](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)、[Cast证明](../../modules/query/native_planning/src/catalyst_binding/catalyst_cast_proofs.cpp)及前文默认批次/服务/夹具。本轮没有重新核读这些规则的完整固定上游算法，相关历史源证据仍见各原节。

**第一包出口。** 本轮限定范围的源码接线核对完成，未发现可直接修复的生产装配缺口；不关闭 OPTIMIZER-INVENTORY 或 B01–B04 的集成验收。已确认的前置能力归 Rand Task provider、对象执行、CSV 标量 provider 与 checked arithmetic 结合律证明；限定 JSON、Cast、NULL及分支下推实现沿现有服务复用。默认SQLConf完整组合、现制品错误/Worker结果、历史失败是否仍可达属于待核实或补证。本轮不新增规则或测试，不运行任何验证。

**下一包。** 按路线图推进 T24：先逐字段核 V2来源报告→LP转换→估算器/JoinReorder 的实际消费，记录缺失字段的未知回退和缓存/失效；随后核默认 JoinSelection 与已有 post-DP SHJ hint 见证的差异。已有三表网络测试直接复用，不能把缺当前运行报告写成生产实现缺失。

### B01 原生等价接入（源码实现，未运行）

本项沿原显式Spark读入口实施，不改用旧planner兜底。固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的规则装配、批次、遍历及COUNT/HAVING纠正保持；nullable值位置与原生局部计算的适配差异如下。

| 接缝 | 当前源码实现 | 资格与证据边界 |
|---|---|---|
| PG已绑定描述→永久LP | [Builder](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)复用现有subquery槽、lexical parent和outer-ref深度；每次出现独立构造子计划与字段身份。IN/NOT IN承接有序等值ANY/不等值ALL描述；CASE/COALESCE保留已定型分支 | FROM派生查询和集合分支传递真实祖先作用域，非LATERAL派生查询禁止捕获同层输入；任意量化比较函数家族不随之开放；不重新解析SQL |
| services与准入 | 同一query-owned Connection/SQLConf供给domain比较、原生BOOLEAN First(false)、零元组聚合、ROW_NUMBER与Offset+Limit；相关SQLConf条件按固定源key/default取值。Analyzer/Before递归校验外层真实ExprId和子计划；After只保留可进入原PlanSubqueries准备的非相关表达式 | First仍有顺序依赖及Spark允许的Partial/Final非确定性，未改写成MIN/MAX或忽略NULL；实际定义/回调与状态producer仍受既有原生认证 |
| 值位置IN与存在性 | 原Filter semi/anti及NULL-aware NOT IN分支保留。值位置IN/NOT IN使用[NullableMarkJoin](../../modules/query/catalyst/include/lemo/catalyst/plans/join_types.hpp)，与非空BOOLEAN ExistenceJoin分开。相关域条件以可遍历IF守卫区分，UNKNOWN仅由成员比较产生 | 这是对固定Spark值位置existence结构的明确原生适配，保留SQL三值结果；nested self-reference仍按真实输出身份dedup |
| PP→RDD→Task | [JoinSelection](../../modules/query/execution/src/join_selection.cpp)为上述mark/存在性/LeftSingle选择完整BuildRight BNLJ保守路径。[原生Join编译](../../modules/query/spark_task/src/join.cpp)将完整比较投影成单列BOOLEAN，再构造TRUE=ANY式LogicalDependentJoin；SINGLE在相关RHS内Filter后交原生cardinality检查。同Task Binder调用FlattenDependentJoins并检查无dependent残留 | 不把任意谓词直接塞入不支持它的MARK/SINGLE，不新增Join计算kernel、整查询planner或DuckDB补丁；分布式更窄的Join策略不在此适配中冒称已证明 |
| 完整build及空域 | 原[广播RDD](../../modules/query/spark_task/src/native_rdd_planning.cpp)识别已有固定源和明确计算型producer。entry原计算输出→Broadcast Exchange→完整build输入链保留。零partition build通过真实父域认证的既有Coalesce(1)形成typed空分区；不制造数据行 | [既有partitioned_subquery片段](../../modules/query/native_fragment/src/fragment.cpp)及Worker复核认证probe仅出现一次、其余完整build来源。缓存/checkpoint、未知producer或schema/上下文不一致仍拒绝 |
| 非相关结果准备 | 原PlanSubqueries生成实际SubqueryExec；[正式入口](../../modules/query/integration/src/native_read_planning.cpp)遍历真实物理子查询，沿原CollectLimit(2)和既有lowering准备独立Job，owner外执行、读取实际完成artifact并发布不可变原生结果。[backend](../../modules/query/spark_task/src/native_rdd.cpp)按同查询实际节点登记/单次发布，ScalarSubquery保留0行NULL、1行取值、>1行错误（21000）；[Task适配](../../modules/query/spark_task/include/lemo/spark_task/completed_subquery.hpp)只消费完成Literal/InSet | 准备Job须有绑定实际validation/result Stage的进程内NativeSubqueryPreparation凭据，Master继续禁止表写入；不增加Worker wire或阶段类型。准备独立于外侧是否有行；owner不等待Task，编译表达式不提交查询。失败/取消沿原Job和请求生命周期退出；已启动子树只允许幂等确认原backend，首次绑定或更换仍拒绝，整树先核验再安装；DPP广播provider不随之开放 |

原生依据实际核读当前依赖DuckDB 2.0.0的 `planner/binder/query_node/plan_subquery.cpp`、`LogicalDependentJoin`、`FlattenDependentJoins`、`PhysicalHashJoin`、MARK计数/UNKNOWN路径及 `first_last_any.cpp`，同时核对旧[query描述适配](../../modules/query/native_planning/src/query/query.cpp)的布尔量化wrapper与完整子查询域。直接多列相关MARK的限制由单列BOOLEAN payload等价降低避开，不等于DuckDB没有对应SQL语义。[固定Spark First](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/First.scala)的首次值/已设标志、保NULL和合并约束由原生First状态承接，不搬JVM缓冲布局。

[Task 去关联](../../modules/query/spark_task/src/region.cpp)在调用 DuckDB `DecorrelateIndependent` 时局部保留 Delim Join 形状，避免 DuckDB 继续将其改写为内部物化 CTE。调用退出时恢复连接设置。既有 probe/build 分区证明与 Worker 恢复复核继续适用。相关量化比较中可能抛错的左操作数仍受求值位置校验。

Task 片段按 DuckDB `STATE_EXPORT` 模式与 `AGGREGATE_STATE` 返回类型识别 Partial FIRST 的中间态，由现有聚合状态和分区契约校验。标量子查询的普通 FIRST 签名与多行错误检查继续适用。

当前默认接入只表示上述入口/services/消费者源码已连接。volatile/no-dedup及LIST等复杂相关类型的分支即便可构造，也可能被原片段repeatability、私有row-number probe及类型资格拒绝；尚未证明这些域正式可执行。JSON/CSV、Rand既有门禁和其他专项能力边界不变。普通聚合、表达式与来源本身仍受B02/B03既有资格；不以B01改动宣称这些父域全量完成。

新增及修订断言覆盖入口作用域/Before-After分离、nullable与复合比较MARK、空RHS、keyless存在性及多行SINGLE、普通SubqueryExec结果登记/未就绪/typed空结果/重复发布与原生First资格；既有标量与COUNT/HAVING规则断言复用。所有断言均未编译、未执行，正式入口运行、错误传播及完整组合仍待授权验证；静态review不替代运行证据。 固定完整源码快照独立静态复审已完成；发现的派生/集合祖先作用域和准备后同backend接续问题已修正并复核，无剩余可操作finding，未扩称全Worker/Shuffle/类型域审计。

### B02 聚合输入与降低产物消费者（源码接续，未运行）

本项沿固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `PullOutGroupingExpressions`、`PhysicalAggregation`、`RewriteDistinctAggregates` 和 `AggUtils` 接续。核对结果是已有规则与原生消费者主体可复用；本次必要代码改动为完整分组表达式的入口/输出身份交接，不重写聚合算法或放开所有表达式、状态和来源资格。

| 机制 | 当前源码与本次处理 | 保留边界 |
|---|---|---|
| 分组输入/输出身份 | [入口Builder](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)保留已准入scalar的完整分组表达式，非NamedExpression以Alias输出；同一完整描述共享一个输出，分组tuple仍保留重复顺序。投影、嵌套表达式及HAVING按完整已绑定描述引用该输出；原始子列仍不可越过聚合边界 | construction-local映射只含描述和实际ExprId，计入既有展开预算；不按显示名匹配，不增加公共描述/协议。未准入算术和其他表达式族仍归B03；GROUPING SETS仍只接原单Column/COUNT特例，不随普通分组表达式扩展 |
| 表达式提取→物理key | 复用[源规则](../../modules/query/catalyst/src/optimizer/pull_out_grouping_expressions.cpp)的canonical去重、首次顺序、foldable和AggregateExpression递归屏障；[PhysicalAggregation](../../modules/query/catalyst/src/planning/patterns.cpp)与[原Session backend](../../modules/query/integration/src/native_read_session.cpp)将派生key放在Partial前的真实Project | 保持原规则装配和遍历；不提前把原始输入列暴露给HAVING。nullable键和常量键保留本来分组域；全常量分组不能改成空输入仍产生一行的全局聚合 |
| 普通COUNT/SUM/AVG/MIN/MAX及结果类型 | [绑定owner](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)认证实际定义/空输入值/状态。[AggUtils](../../modules/query/execution/src/aggregate/agg_utils.cpp)保留Partial→完整分组Shuffle（全局为Gather）→Final及原FILTER相位规则；[RDD phase](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)核对完整key/state/producer与offset | SUM等内部结果沿DuckDB真实类型，HUGEINT到NUMERIC桥仅沿既有public出口Cast；真实state/export/combine与内部Schema资格仍必要，不能按函数名字推导全部类型可执行 |
| 单/多DISTINCT及FILTER | 原RewriteDistinctAggregates的去重、gid、filter MAX与普通First修正保留；单DISTINCT按AggUtils四相位及完整参数集合认证；多DISTINCT沿真实Expand和下层全局唯一域证明，上层First继续要求实际gid=0单行证据 | `NativeCountDistinctRole`名称不等于所有路径只支持COUNT；实际按function/state、tuple/producer和First证明准入。专项COUNT形态证书仍保持本范围，不据通用底座删除限定。Expand投影的确定/不抛错条件和未降低DISTINCT FILTER拒绝不放开 |
| 空域/NULL/失败 | 复用零partition与typed空输入交接、PropagateEmptyRelation的分组空域、全局原生聚合初始/最终状态，以及原COUNT/HAVING修正；原生局部NULL、聚合错误、内存和spill仍由DuckDB负责 | 不新增C++聚合值计算、状态codec、阶段或Worker wire；本次未取得正式执行/错误/取消证据 |

新增未运行断言覆盖非列分组、独立但相同的描述、重复键、嵌套输出、HAVING、原始子列越界拒绝、常量/Cast键及源提取的实际身份；[正式应用入口夹具](../../modules/query/integration/tests/native_read_planning_test.cpp)补计算键/FILTER/HAVING和常见聚合的共享/多个DISTINCT完整编译交接断言。夹具沿自身SQLConf选择，不代表B04全默认装配已验证；COUNT/SUM/AVG/MIN/MAX、全局空输入及DISTINCT结果仍须在解除禁令后取得真实运行证据。已阅读固定Spark `PlannerSuite` 的普通/混合DISTINCT Partial断言和DuckDB 2.0.0 `group_binder.cpp`、`physical_hash_aggregate.cpp`、`test_group_by.test` 的表达式分组与聚合/NULL输入域，未执行上游测试。 本轮完整固定快照独立静态复审未发现可操作finding；不据此关闭B03表达式族、B04默认批次组合或任何运行验证缺口。

### B03 已认证表达式域接入（源码实现，未运行）

本轮补入口与已有原生定义/编译消费者的接缝，不翻写 Spark 算术规则或扩大完整数学、日期函数家族。固定来源为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `arithmetic.scala`、`ArithmeticExpressionSuite`、`LiteralExpressionSuite`，结合本项目既有[二元算术](catalyst-expressions.md#binary-arithmetic)和[分支表达式](catalyst-expressions.md)合同；局部值计算继续采用 DuckDB 2.0.0。

| 接缝 | 当前源码实现 | 资格及剩余范围 |
|---|---|---|
| 普通算术→冻结定义 | [Builder](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)接 Add/Subtract/Multiply 的完整左右子树及现有ABS定义；原BIGINT column-offset形状保留等价绑定。不限于单来源P/F、根Alias或WHERE操作数，真实作用域仍必要 | [原native binder](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)继续核对原始/准备后完整域、Literal上下文、精度、callback/快照、ANSI身份和当前环境；不按名字放行，不实现Legacy环绕或TRY |
| 除法 | 有符号整型由现有BIGINT IntegralDivide与显式输入/输出Cast承接；FLOAT 与 DOUBLE 由同宽 Divide 承接 | IntegralDivide仍须error_on_division_by_zero=true；浮点 Divide 按连接的实际DuckDB配置绑定，包含默认IEEE=true，并在恢复时核对冻结的配置；不改query或Task全局设置。Decimal 除法及其他未认证域仍拒绝 |
| 字面量/比较/日期类型 | Decimal/Double/DateLiteral按准确声明类型交DuckDB转换；常见timestamp/time/tz类型沿原Cast。异型比较只做原生TryBindComparison类型准备，必要转换成为可遍历永久Cast，随后原binding与Before/After重认证。DATE左操作数±准备好的INTEGER day复用原DateAdd/Sub | 未加入C++值比较/日期计算，不重解析业务SQL。无日期算法的14类role不能据此转为已实现；完整interval/时区运算与函数家族不扩大。非法type/precision/scale或失效定义保持拒绝 |
| 分支/NULL/聚合/Join | 同一scalar构造路径允许算术嵌套于CASE/COALESCE/NULL测试、聚合参数/分组/HAVING和实际Join域；Analyzer/Before/After按真实子属性递归检查并恢复定义 | CASE/COALESCE仍要求PG已对齐分支类型；普通聚合和Join消费者仍受B01/B02的真实producer/状态/完整域资格。不能把非BOOLEAN值用作Filter |
| 隐藏排序计算 | 已选计算表达式按实际Alias.child匹配；其它已准入隐藏计算键由原Project新增私有Alias，重复键共享一个实际输出，Sort消费槽后恢复原公开输出。原属性缺列及受控offset路径继续复用源helper | 不以单调性换原列，不更改SpecialLimits阈值/最终offset，不新增阶段/协议。DISTINCT排序仍须已选择相应表达式；一般Range输入域仍需已有sampling/Task资格，LP构造不代表所有来源组合已执行 |
| 错误及求值域 | [编译器](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)在Filter的preserve_checked_arithmetic环境中，对实际可抛错ANSI二元、unary及DATE算术复用DuckDB ExpressionBarrier；所有BOOL子树（含值位置比较及IN降低）也保护含此类计算的操作数，Join另沿原Required/Wrap保护候选谓词 | 避免本地移项/推送丢失溢出或跨越安全Filter域；保留原CASE/IF分支计算，不吞错误、不关闭整个optimizer。该屏障不承诺同一WHERE书写顺序；普通无比较算术Project保持既有优化合同，不让Project/CASE比较移项消掉原运算错误 |

实际读取 DuckDB `arithmetic.cpp` 的intrinsic overload及Divide注册、`settings.json` 的两个除法设置、`expression_barrier.hpp` 的候选行域合同及 `move_constants.cpp` 的全operator表达式改写；本地既有算术Task测试已含native值/NULL/空输入/溢出、decimal精度和恢复环境反例，本轮仅阅读。新增未运行断言覆盖嵌套INTEGER/Decimal/DOUBLE、typed NULL/日期/temporal Cast、整除输出Cast、DOUBLE门禁、重复隐藏计算排序槽、原始越界和未绑定拒绝；本地Task断言覆盖嵌套算术的TRUE/UNKNOWN、溢出、Project值比较移项反例、未选分支及实际相邻安全Filter域；正式应用compile断言覆盖CASE、算术WHERE、聚合参数/分组及HAVING。所有断言未编译、未运行，完整默认SQLConf、Worker、错误/取消和B04组合证据仍未取得。 固定完整源码快照独立静态复审已完成，值位置比较/IN的屏障问题已修正并复核；文档旧位置门禁和Join屏障接法已同步，无剩余可操作finding。

### B04 正式入口及默认组合（静态接线，未运行）

基线 `72ce6830c72adda5ddc9bfdc0aeef5eb81745d52`。本轮沿 [正式应用入口](../../modules/query/integration/src/native_read_planning.cpp) 的同一次构建核对：已绑定描述→LP/Before→真实Session→Analyzer/Optimizer/After→Planner→native准备→RDD→Task/EP validation。入口不切换、不重新解析业务SQL，也不借另一planner补失败。固定43文件的算法不重做，核对范围是默认装配、必要服务交接与失败边界。

| 接缝 | 当前处理及源码依据 | 保留边界 |
|---|---|---|
| 默认优化器及终止 | [默认批次](../../modules/query/catalyst/src/optimizer/default_batches.cpp)、[Spark扩展](../../modules/query/execution/src/spark_optimizer.cpp)按固定Optimizer.scala与SparkOptimizer.scala顺序组装真实规则；空extension批次按源过滤。原RuleExecutor保持先规则顺序折叠，再检查迭代上限，最后比较收敛；Once的测试幂等、FixedPoint(1)及SQLConf最大迭代数不改 | 不新增规则、不把可组装等同于每个provider/表达式都已资格。excludedRules仍不能剔除必要降低规则；JSON/CSV排除、Rand门禁保持 |
| Session物理子查询准备 | [QueryExecution](../../modules/query/execution/src/query_execution.cpp)在native六规则profile前调用实际PlanSubqueries，保固定QueryExecution.scala:531–563中先子查询、后清理/requirements顺序；递归的prepare_executed_plan使用同一Session及native profile，不再落入另一普通准备序列。保原clone、tracker、日志、LazyTry失败缓存及不重跑分析/优化合同 | 先前正式native入口漏调用该规则，B01已有收集provider因此不可达；本项修正入口接缝。不是新增执行阶段/协议，不扩大AQE、DPP或reuse；合并时保留main既有可选Hash Exchange复用 |
| 子查询准备准入 | [preflight](../../modules/query/execution/src/native_preparations.cpp)只接物理ScalarSubquery及其单列SubqueryExec(maxNumRows=2)，递归检查子树/inner children；逻辑子查询、未限定普通SubqueryExec、广播/DPP/reused及外来描述仍拒绝 | 低层prepare_native_batch_plan无Session，不构造子查询；完成结果仍沿B01的真实准备Job、owner外执行和单次发布。不能只删除检查或给未知子计划通行证 |
| NOT IN默认特殊分支 | 固定JoinSelection的单列NAAJ分支及开关不改。[入口to_rdd准入](../../modules/query/execution/src/query_execution.cpp)移除对其旧拒绝，交原NativeBroadcastJoinPlanningRDD认证完整BuildRight和null-aware mode，原Task以DuckDB MARK→NOT/Filter处理TRUE/FALSE/UNKNOWN及空RHS | 已有消费者与真实合同仍强制核对；未添加Join算法。其原生空/NULL/重复key断言见[spark_join_test](../../modules/engine/duckdb/tests/spark_join_test.cpp)，本轮仅阅读 |
| 完成、失败及身份 | 实际validation/result Stage凭据、源/输出ExprId、SubqueryExec→CollectLimit(2)→准备Job→实际artifact→不可变结果→Literal/Task原链保持；缺执行器仍0A000，标量多行21000，准备错误/取消保留并恢复请求上下文 | Master不替Worker计算数据、不在owner等待Task，不增加提交或恢复权威；静态接线不是正式执行证明 |

[正式入口断言源码](../../modules/query/integration/tests/native_read_planning_test.cpp)新增真实Session默认批次名称/顺序、FixedPoint终止参数与non-excludable保护检查。已有计算分组、普通/单多DISTINCT FILTER、HAVING、CASE及算术组合改用无旧七规则排除的默认SQLConf；新增相关/非相关、值/Filter位置IN/NOT IN/EXISTS组合及可选规则/清理关闭路径。非相关EXISTS保留源RewriteNonCorrelatedExists的INTEGER scalar准备，嵌套标量以实际scan避免默认单行子查询内联；两者及非相关标量断言经过应用compile的真实准备交接，fixture Job executor只生成明确类型及0/1/2行的原生结果artifact，检查owner外调用、精确凭据、无表写、21000、执行错误、取消及不重复提交；它不执行输入数据源，不认证真实Coordinator/Worker运行。低层preflight另有物理bounded scalar正例与逻辑/foreign/unbounded反例。

本轮实读固定Spark的QueryExecution.scala、execution/subquery.scala、basicPhysicalOperators.scala、Optimizer.scala、SparkOptimizer.scala、RuleExecutor.scala及SubquerySuite、BroadcastHashJoinExec.scala、JoinSuite的相关段落；核对其递归准备、两行基数见证、嵌套/空标量、NAAJ空域与NULL分支。局部计算复用B01已核读的DuckDB 2.0.0 MARK和原生结果交接，不搬JVM行数组或hash布局；未重新审阅所有Worker、数据源及恢复实现。固定完整源码快照独立静态复审及v2增量复审已完成；两处新增fixture前提（单行子查询内联、非相关EXISTS准备/类型）已修正，无剩余可操作finding。所有新增与修改断言均未编译、未运行；默认SQLConf组合、真实Worker错误/取消及结果验收仍待用户解除禁令。B01–B04当前可交付的是限定域源码接续，不能据此宣布基本SQL运行验收完成。

定位依据（均为本次实读）：B01的[入口Builder](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp) `Builder::build_block` 和 [标量转换](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp) `Builder::scalar_value`、[准入](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_read.cpp) `validate_native_optimizer_read_plan/check_expression`、[services](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp) `make_native_read_optimizer_settings`、[谓词降低](../../modules/query/catalyst/src/optimizer/rewrite_predicate_subquery.cpp) `domain/in_conditions/handle_unary`，以及[join执行](../../modules/query/execution/src/joins/broadcast_hash_join_exec.cpp) `do_execute`和[JoinSelection](../../modules/query/execution/src/join_selection.cpp)。B02为同Builder的`aggregate`、准入的Aggregate/Expand分支和[聚合策略](../../modules/query/execution/src/aggregate/agg_utils.cpp)依赖；未重新逐函数审计所有聚合kernel。B03为同Builder/准入和[编译器](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp) `compile_bound`。B04另见上方完整接缝及固定源码依据；默认旧链、全部Task算子/数据源和生产部署状态不在本次复审范围。

### Join／集合操作消费者接续（源码接入，运行未验证）

用户已确认两项必要扩展，按先Join后ALL实施：Right/Full SMJ显式片段及Worker资格；仅INTERSECT ALL／EXCEPT ALL所需ReplicateRows物理描述、窄RDD及DuckDB Task。仍禁止编译、全部测试及runner预览。前轮受管构建已主动中断，未取得完整构建或测试结果；原验收夹具修改保留。

| 机制 | 已有消费者及本轮实现 | 默认接入、DuckDB资格及剩余范围 |
|---|---|---|
| 普通Join | 原SHJ的Right BuildLeft与Full、限定BHJ/BNLJ完整build路径复用；[SMJ执行](../../modules/query/execution/src/joins/sort_merge_join_exec.cpp)、QE和RDD补Right/Full，沿实际双Hash Shuffle、完整同序键和配对reducer，不改JoinSelection分支 | [ordered_join_contract](../../modules/query/native_fragment/src/fragment_partition.cpp)为RIGHT格式92、FULL格式93重证真实类型与双侧ASC NULLS FIRST局部Sort；Right重证右键输出顺序，Full拒绝声明输出有序。最低Task104，经Region/缓存/结果/sparse/Protobuf传播，旧Worker拒绝。非等值BNLJ Full的消费者接续见下文，仅接已认证谓词域 |
| DISTINCT集合及Union | Builder已有七种集合节点；UNION ALL、Distinct→Aggregate、INTERSECT/EXCEPT DISTINCT→NULL-safe semi/anti已有路径 | 不重写源集合规则；保持INTEGER/BIGINT结果tuple等现有资格，不据ALL接入扩大类型族 |
| INTERSECT ALL／EXCEPT ALL | 复用[原Rewrite规则](../../modules/query/catalyst/src/optimizer/replace_operators.cpp)的Union标记、Count/Sum、全tuple分组、正值过滤及min/差值；Before接已认证集合键，After只接非outer的ReplicateRows Generate。[BasicOperators](../../modules/query/execution/src/spark_strategies.cpp)补[ReplicateRowsExec](../../modules/query/execution/include/lemo/execution/replicate_rows_exec.hpp)，连接实际同query父RDD和OneToOne依赖 | [原生Task](../../modules/query/spark_task/src/replicate_rows.cpp)固定0、倍率、1及payload，使用DuckDB原生流式range的projected_input携列，不逐副本重算。EXCEPT ALL 在原生 SUM 的 HUGEINT 正数过滤后投影受检 BIGINT 乘数；复制任务读取 BIGINT。0/负值生成0行。格式94／最低Task105由[独立原生树证明](../../modules/query/native_fragment/src/fragment_replicate_rows.cpp)重证唯一typed来源、精确range函数身份、参数、槽和RowLocal；不开放通用Generate，不增加Stage/Worker数据字段或DuckDB补丁 |

正式RDD→EP入口另核验Right/Full SMJ及集合复制的完整消费者：实际生成body与上层Project/Filter按OneToOne父域切分，复用现有GeneratorNode并使用专用`spark_replicate_rows`角色；master编码严格对应格式94，零业务列marker仍只属于Expand。集成复审发现并补齐该层旧白名单、body选择与编码校验；正式compile断言涵盖默认/可选清理关闭的Right/Full和ALL，均未运行。

最低Worker资格取完整计算能力与指标封套能力的最大值；保留既有Task103指标封套，嵌套104/105/106并按实际计算能力派发，不能因带指标退回103。未知格式、混合能力及表输出继续拒绝；普通 Expand/ReplicateRows 的字段 ID 读取映射在原生扫描层消费，宽乘数的独立限制保留。原producer、复制body和消费者沿现有Region组合，实际选中Shuffle输入、取消、Attempt发布及回收权威不变；未对失败恢复作运行验证。

上游实读固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的SortMergeJoinExec、OuterJoinSuite、Optimizer.scala的RewriteExceptAll/RewriteIntersectAll、SetOperationSuite、generators.scala的ReplicateRows及GenerateExec：保留重复/NULL/空域、完整分组和倍率/payload先求值。DuckDB 2.0.0实读`src/function/table/range.cpp`、`physical_tableinout_function.cpp`、`plan_get.cpp`、`logical_get.cpp`，采用原生流式in/out及原生列引用；列表range的`2^32`限制不适用于此实现。保留DuckDB局部计算、内存/spill和native SUM返回类型，不迁JVM行循环。只认证源规则所需绑定属性payload，不迁通用generator表达式求值及terminate能力。

本轮补充codec/RDD/正式PG入口断言源码，覆盖Join类型/排序/完整键及拒绝，复制倍率、NULL重复、空输入、格式篡改和旧Worker拒绝；没有运行这些断言。隔离完整快照的独立静态复审发现旧文档及协议断言夹具问题，均已修正；结论限于静态源码，不将接线记为运行贯通，B01–B04运行验收保持暂停。

本次继续接入非等值 Full BNLJ，用户已确认沿原生等价语义实施。[Full 规划展开](../../modules/query/spark_task/src/full_outer_join.cpp)保留 JoinSelection 已选 BuildLeft/BuildRight：实际 build 经 Single Shuffle 后由专用 `FullOuterStageExec(NumberBuild)` 执行原生 `row_number() OVER ()`，每个行实例单独编号；业务和仅编号的 marker 分支复用同一已编号 producer。局部使用保 stream 的 LEFT/RIGHT Join，marker 经 Single Shuffle、去 NULL 和全局单 BIGINT 分组生成匹配集合；实际 build 按编号 ANTI，补 stream 的 typed NULL，最后 UNION ALL。逻辑列顺序、ExprId、元数据及 Full 双侧 nullable 保留，重复业务值不合并，空 stream 的尾部仍消费完整 build。

正式默认调用链为原 Full BNLJ `do_execute` → 同 backend 的组合 PP → 原窄/Broadcast/Shuffle/Union RDD → application 的实际 body/cutoff → 既有 Window/Distinct EP → DuckDB Task；不调用旧 planner，也不重新解析业务 SQL。`WindowSpec.full_outer_numbering` 与 `DistinctSpec.full_outer_match_set` 是限定角色，master 编码必须分别精确对应格式95/96，唯一 typed 完整输入和 Single 域由[原生树证明](../../modules/query/native_fragment/src/fragment_full_outer_join.cpp)重证，最低 Task106，经 Region/base/结果/sparse/Protobuf/指标封套传播。伪造函数、窗口 frame/partition/order、缺 NULL-marker 过滤、混合能力和旧 Worker 拒绝。

编号 producer 只按实际 RDD 对象共享，是匹配身份正确性要求，不依赖可选等价复用开关；业务分支上层 Filter/Project 不截断 marker 全域。现有 Broadcast 声明复用仅放行该编号 producer，取消/Attempt 发布及回收仍归原 Shuffle/DAGScheduler；实际多消费者登记触发既有 `output_lost` 后代退休，避免编号重算与旧匹配集合混用，不新增状态权威、Stage 类型、Worker 行数据协议或 DuckDB 补丁。完整 build Gather 和编号/匹配集合物化是此机制成本，未测量性能。

资格保持现有安全分解域：ON 的原生表达式必须 `!CanThrow()`、非 volatile、一致且无子查询；输入原有确定性/未缓存门禁保留。含可能抛错的 BIGINT 算术谓词继续拒绝，Rand 资格不扩大。源码依据实读固定 Spark `BroadcastNestedLoopJoinExec.scala::defaultJoin/getMatchedBroadcastRowsRDD/doExecute` 及 `OuterJoinSuite`：保留每个 build 行的全局匹配事实和一次性未匹配尾部，使用原生编号/去重/ANTI 替代 JVM bitmap/行循环；DuckDB 2.0.0 `physical_nested_loop_join.cpp`、`physical_blockwise_nl_join.cpp`、`outer_join_marker.cpp` 的局部匹配状态不能当作跨 Task 匹配归并。本项目已有旧原生 Full 分解可复用机制证据，旧入口固定右 build 与新路径保留实际 build 的差异见[算子合同](../design/planning/operators.md#非等值与任意条件-joindistinct-on)。未运行上游测试。

新增断言源码：正式 compile 默认/可选关闭的专用95/96消费者、两 build 方向的实际 RDD 分支/身份、codec 空/NULL/重复行编号和匹配集合及篡改拒绝、Task106 全封套/旧 Worker 拒绝，以及注册的双 Worker 非等值 Full bag oracle 场景（多分区、重复文件/行、NULL、两侧空域、上层过滤、OR/区间、两 build 方向及重复执行）。预期来自固定 Spark 与独立 DuckDB FULL oracle，初始交付只完成静态审查。2026-11-27 的八模块后工作区已构建并执行该 Full 用例，结果为 Stage0 完成后 Stage1 未完成、180 秒超时；同时运行的 Expand 消费者结构断言失败。后续源码修正将 NumberBuild 的标准 ROW_NUMBER 绑定移至恢复事务之前，避免在 DuckDB 2.0.0 非递归连接锁下重复入锁；完整 builtin/frame/参数/顺序和输入 proof 保留。配套重复恢复断言及 Expand 夹具 fresh ExprId 修正均未编译、未运行。范围、历史报告和静态归因边界见[实际验证证据](../testing/README.md#module-decoupling-20261127)。实现、默认接线、DuckDB资格仅为静态源码状态；两位独立agent在完整隔离快照静态审查发现新用例分类/资源登记及旧Join拓扑/计数断言遗漏，修正后复审确认关闭且无新增可操作问题；上述初始复审限于静态源码；当前限定运行验收未通过，不据静态结论声称运行通过。

### 普通聚合窗口消费者接续（源码接入，未运行）

用户确认的最小范围为 COUNT(*)/COUNT/SUM/AVG/MIN/MAX 的既有原生认证类型；同一 PARTITION/ORDER/frame 下多个调用，支持完整分区 ROWS UP/UF、显式 ROWS UP/CURRENT ROW、保留 peers 的 RANGE UP/CURRENT ROW。无 ORDER 的默认完整分区沿 PG 已有规范描述；显式无 ORDER RANGE 前缀因所有行均为 peers，可等价转为完整分区。ranking 原有归一化不套用于有 ORDER 的聚合。固定源/确定性 Project/Filter、直接 partition/order、无终端 ORDER/slice 的原输入资格保留；不同 frame 混用、多层 Window、Join/聚合输入、LAG/LEAD、偏移 RANGE、GROUPS、EXCLUDE、DISTINCT/FILTER 不在本包范围，继续拒绝。

| 交接 | 本次源码接入及必要证明 |
|---|---|
| 绑定与输出 | [Builder](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_analytics.cpp)构造现有 NativeAggregateFunction → Complete AggregateExpression → WindowExpression；原生聚合窗口槽沿实际绑定结果类型/nullable，PG临时返回类型不是强制cast。COUNT保留非空，SUM/AVG/MIN/MAX保留原生NULL政策及最终公共出口适配 |
| 函数、frame、重绑定 | [原生窗口适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate_window.cpp)恢复已有私有聚合定义快照，逐参数原槽/类型替换，再按DuckDB原生结构构造BoundWindowExpression；不用SQL重解析，不新增C++聚合状态。Before/After、QE、RDD metadata及重绑定同时核对完整函数/frame；不同frame不能借EP首函数描述放行 |
| 完整输入与顺序 | 原WindowExec的AllTuples/ClusteredDistribution及必需局部排序不变。复用Single/完整Hash Shuffle和现有Window RDD；无partition/order的完整窗口允许直接消费实际Single reader，不能强造排序键；有partition仍保留实际分区排序。WindowGroupLimit只允许原源规则可安全提前截断的ROWS前缀，不能裁断完整/peer聚合域 |
| 正式EP及Worker | [正式EP](../../modules/query/integration/src/native_rdd_execution.cpp)从实际共同frame填写WindowSpec，去除ranking-only的非空ORDER假设；Hash完整域、存储槽、原producer和OneToOne交接照旧。原Window/frame/codec资格和Worker恢复复用，不新增Stage类型、Worker数据字段、Task版本或DuckDB补丁。计算、状态、内存/spill仍属DuckDB |

实读固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的WindowExecBase、WindowEvaluatorFactoryBase、WindowExec、windowExpressions及DataFrameWindowFunctionsSuite，保留完整分区、必需排序和frame/peers约束；采用DuckDB 2.0.0 `bind_window_expression.cpp` 的真实聚合函数/bind_info/children交接及 `window_aggregate_function.cpp`、`physical_window.cpp` 的局部原生计算，不迁JVM窗口循环。未运行上游测试，未测量性能。

断言依据：同值排序行的RANGE前缀必须共享peer聚合结果；ROWS前缀按实际行域累计；完整窗口不可被候选前缀截断；空输入零行，非空全NULL组COUNT(value)=0而SUM/AVG/MIN/MAX为NULL；重复文件/行保持bag，函数输出沿原生类型/nullable。新增正式compile默认/可选关闭、绑定和拒绝断言源码，以及独立注册的双Worker聚合窗口用例（完整/ROWS/RANGE、Single/Hash、NULL、重复文件/行、typed空输入、重放）；业务expected由独立DuckDB FULL窗口SQL和双向EXCEPT ALL给出，不从actual回填。所有新增断言均未编译、未运行；两位独立agent在完整隔离快照该快照的静态复审未发现可操作问题。正向参数主要是BIGINT，不能外推全部既有类型；默认/关闭仅为compile断言，网络矩阵显式关闭AQE。WGL父级重绑定现已按[原owner](spark-plan.md#native-window-group-limit)补源码，仍未编译/运行，真实child图扩展仍归[输入包](rdd-core.md#native-general-window-input)；本包不据源码或历史ranking结果声称运行贯通。

### WindowGroupLimit Final 父级重绑定

本包只修已授权的Final → Window接缝。Root cause、完成条件、阶段/排序/函数身份与范围、断言依据集中维护在[候选执行owner](spark-plan.md#native-window-group-limit)：Window重证Final自身Sort与既有ROW_NUMBER定义；原Partial/Final/Hash、同query完整layout、实际Final cutoff及普通Sort/Single分支保留。原生 BIGINT 的受限推导见[规则说明](#infer-window-group-limit)。既有单键/ROW_NUMBER/N≤1000门禁不放宽，无新Stage、Worker数据协议或DuckDB补丁。仅静态源码与新增未运行断言，不把生产者推导资格、默认接入和运行验证合并为“已支持”。

### 可选或专项能力

Bloom/runtime filter、CBO/metadata-only等可选优化的provider，MapObjects/ExternalMapToCatalyst及JVM对象适配、Python/Pandas/UDTF、流式和写入能力单列，不阻挡基本读SQL收口。可选优化关闭时仍应有合法的基础执行计划；缺必需的普通Join/聚合消费者不能伪装成“可选优化未开”。JSON/CSV继续排除；Rand维持已确认资格门禁，随机执行合同不扩展。完整日期/集合函数家族也不因B03涉及日期类型而自动纳入。

### 验证阶段（尚未授权执行）

禁止编译和跑测试的限制仍有效，文档检查runner也未运行。只有用户明确解除后，按既有`prepare_dev.py`/`run_tests.py`正式入口：先定位并解决构建/准备问题，再执行与上述机制对应的规则和消费者测试；以正式Spark入口跑代表性SQL并核对结果、优化/物理计划和失败语义，最后一次范围匹配回归。环境故障与产品失败分开，不复用旧快照结果冒充本次通过，不默认追加nightly或全仓回归。B01实现按上方源码边界登记；不得据此写成运行验收通过，后续验证仍须明确解除禁令。

## 全图所有权迁移状态（实现中，未验证）

隔离全图分支已将 [Analyzer](../../modules/query/catalyst/include/lemo/catalyst/analysis/analyzer.hpp)、[Optimizer](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer.hpp) 基座、查询级 Settings 与 [AnalyzerResolutionServices](../../modules/query/catalyst/include/lemo/catalyst/analysis/analyzer_resolution_services.hpp) / [OptimizerServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer_services.hpp) 改为受 owner frame 约束的图：派生基座消费 protected `BaseGCArgs`，构造链只作 `noexcept` 移动；实际字段是 `PlanningFields` tuple，图边为 `cppgc::Member`，公开读取返回当前帧 Borrow 或局部 recipe。基座继续允许缺失 Catalog 的独立派生实现，仅真正访问 Catalog 时拒绝。 Resolver、ResolverGuard 与 RelationResolution 同样提供 protected `prepare_base` / `BaseGCArgs` 消费链，保留原非 final、虚方法派生角色；直接工厂与派生构造共同执行一次原准备逻辑，Catalog 门禁和错误顺序不变。此构造适配仅静态核对，尚未构建验证。

[原生 Analyzer](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_settings.cpp)、[原生 Optimizer](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp) 与[类型转换供给](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp) 的持久回调已改为 `PlanningClosure` 的 typed captures 与无捕获函数指针。捕获的是实际 Catalog/Hint 图边，以及来源受控的同一 Connection / SQLConf lease；没有把开放的 `std::function`、外来 shared control block 或整个 Settings 宣布为 native-safe。SQLConf 标量/过滤器仍在组装时读取，lightweight validation 仍经同一 SQLConf 的实时 getter；CBO 六项快照及原 NaN-aware ratio drift 检查保留。`ResolveSubquery` 对 Analyzer 的回链也通过闭合捕获存为 Member。

具体规则 `EliminateDistinct`、`RemoveRedundantAggregates`、`ReplaceNullWithFalseInPredicate`、`EliminateResolvedHint`、`RewriteLateralSubquery`、`ReplaceCurrentLike` 与 `OptimizeOneRowRelationSubquery` 的实际字段、工厂及其源码消费者已随同转为闭合存储；warning 回调有独立 typed closure，Hints/Catalog 依赖是 Borrow/Member。这些是源码实现状态，尚无本轮构建或执行结果。

具体规则已按同一构造合同闭合的源码还包括 distinct/冗余聚合、resolved hint、当前目录/用户上下文、NULL predicate、lateral/单行子查询，以及 LookupFunctions、ResolveCatalogs、ResolveRelations、ResolveAggregateFunctions、ResolveInlineTables 和 RewriteCollationJoin。目录、collation 和 inline evaluator 的实际协作者以 Member 保存，长期 warning/cast/类型服务以精确 closed Stored 保存；同步 BuildOperator 等局部回调仍限于当前调用帧。EvaluateUnresolvedInlineTable 是被实际规则引用的同一个 managed helper，没有第二套 native helper 图。NULL predicate 的原 native volatility/error 资格、未支持的分支及既有错误顺序保持；这里的已实现状态不代表默认装配已可构建或测试通过。

`CTESubstitution`、`ResolveAliases` 与 `ResolveNaturalAndUsingJoin` 现也采用 private prepare / `noexcept` 消费构造；名称比较器为 traced closure，collation 协作者为 Member。固定 Spark `CTESubstitution.scala` 与 `Analyzer.scala` 对应规则的 CTE 优先级/递归门禁、alias 分支顺序、左右完整 key 解析顺序、自然连接精确名称交集和 hidden-output 标签保持；Unpivot 的可选局部列表先绑定 snapshot，避免解引用临时 optional 后悬垂。这些源码尚未构建或执行。

`ResolveRandomSeed` 将可调用的 SeedGenerator 单独存为 traced closure；其私有 native RNG payload 只有 mutex 与延迟初始化的引擎。调用仍在锁内，默认随机熵仍到首次需要种子时才取得。[FinishAnalysisServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/finish_analysis_services.hpp) 是原有协作者描述的独立头，避免基座与内嵌 FinishAnalysis 声明的 include 回环；规则仍在 prepare 阶段按原顺序建好后发布为 Member 序列。

<a id="optimizer-service-access"></a>
服务所有权、借用/长期持有、线程权限及访问成本的规范正文归[规划服务的所有权与访问契约](../design/planning.md#planning-service-ownership)。以下只说明当前源码接入与未迁移范围，不将局部验证外推为全量符合。

Optimizer 服务按需访问先覆盖 `finish_analysis_batch`：`Optimizer::service_context()` 只读取已有 Settings 中的服务 Member，返回当前 owner frame 的受控 Borrow；`OptimizerServices::finish_analysis()` 只读取该规则组的八项依赖/配置，不重建完整 Settings 或 完整 `Arguments`。服务继续归查询级 `OptimizerServices` 持有，规则 prepare 后以自身 Member 保活；没有新增缓存、跨查询共享或裸引用。缺服务上下文仍抛 `UnsupportedOptimizerPath`，七个必需语义服务缺失仍由原 FinishAnalysis prepare 拒绝，17 条规则及 FixedPoint(1) 顺序保持。`rewrite_with_expression_batch` 也通过受控服务上下文仅读取自身两个标量选项，规则仍自行保存选项值；非默认别名命名和 testing 冲突检查由实际 batch 组装用例承接。`ConvertToLocalRelation` 的 early batch 组装仅读取 evaluator 借用与零列物化开关，规则仍以自身 Member 保活 evaluator；实际 batch 用例覆盖缺依赖拒绝、两种开关值及 optimizer 释放后跨 frame/GC 的原生求值和末根释放。同一 early batch 的 `PropagateEmptyRelation` 仅读取 Cast 受管回调与投影选项，回调仍由规则保活；实际组装用例承接外连接补 typed NULL、非默认投影选项、按需缺回调拒绝及跨 GC 使用/末根释放。因此该 early batch 已无整包服务展开；全链迁移范围及剩余边界见下文，不据此推断总体延迟已下降。底层连接的检查与环境描述导出边界见[原生绑定环境](sql-semantics.md#native-binding-environment)。

最后两个 batch 也已收敛：Object Expressions 的 ObjectSerializerPruning 经 `named_struct_binder()` 直接读取 NormalizeFloatingNumbersBindingsStored 的 named-struct 字段，不先 pin/read 其他浮点服务；NormalizeFloatingNumbers 经同名窄入口读取确实需要的完整五项绑定/资格。现有字段和规则 Trace 保活保持，没有增加存储、缓存或默认 Struct 分解资格。framework 的实际四规则 Object batch/单规则 Normalize batch 用例要求无整包展开，独立根跨 GC 后分别验证根/嵌套 serializer 裁剪、typed NULL 对齐和原生 NULL/字段值，以及原生 Join normalization/equality、NULL/-0/NaN/有限值、幂等与未资格 Struct 拒绝；无关 normalizer/evaluator/window 连接和末根释放均检查。上述结论原先仅覆盖 Catalyst 基类，不能外推到 SparkOptimizer 补充组；其遗漏及当前边界见下一段。这里的读取清零不代表所有服务创建成本已消失，也没有总体耗时收益测量。

SparkOptimizer 补充组的八处整包读取现已迁移：early scan 的 PruneFileSourcePartitions 读取 statistics；PartitionPruning 读取 statistics/default-literal，RowLevelOperationRuntimeGroupFiltering 读取 predicate-subquery 参数并继续持有递归 OptimizeSubqueries owner；InjectRuntimeFilter 读取 statistics/default-literal；MergeScalarSubqueries 读取 named-struct binder，其后 RewriteDistinctAggregates 读取 distinct-aggregate 参数。default-literal 与 named-struct 均直接读取已有浮点绑定存储中的单个字段，不先 pin 整组。活动 Session provider 来源、规则顺序、Once/FixedPoint(1)、中央排除及失败位置保持。基类和补充组现均无旧 helper 调用，因此删除 protected `Optimizer::services()`；`Arguments/values()` 的显式装配和测试用途保留。补充组用例覆盖四组零展开、规则顺序及各规则独立根跨 GC 的合法不适用路径，以及 default-literal 字段导出的闭包在服务释放/GC 后调用时的捕获值；实际计算和拒绝边界另由现有规则与原生规划测试承接，不将不适用路径测试视为原生回调执行证明。完整 Settings 的消费收敛见下一段，服务创建成本仍待后续独立处理，本次不增加缓存、不改变创建时机，也未测量整体提速。

Optimizer 的剩余 Settings 消费也已收敛：执行前后各按原位置读取一次已有 read-plan validator；read-profile 判断继续检查同一能力的存在，不新增布尔状态。完整/轻量计划校验只读取 grouping-type 回调；排除日志只在原事件位置读取 log sink；OptimizeSubqueries 的 COUNT 保护复用现有标量入口，仅在原分支读取完整 CollapseProject 参数组。私有 `configuration()` 已删除，原 `OptimizerSettings` 构造存储与显式 FieldRead 契约保留。RuleExecutor 自己所需的 settings 读取、实时 lightweight-validation provider、SQLConf 作用域/排除快照和递归 optimizer Member 均保持；没有缓存、第二份配置或创建策略变化。framework 边界用例覆盖真实 execute 的 Before→规则→After 顺序、三个阶段及日志故障的短路/错误传播、规则/整组排除日志顺序、read-profile 有/无，以及 validator/log/rule 捕获跨 GC 保活和末根释放；原 COUNT 保护、分组校验和原生读取链承接其他行为。这里仅闭合该 Optimizer 的完整 Settings 消费，不代表所有 RuleExecutor 配置读取已最小化，也未测量总体耗时收益。 RuleExecutor 在每次 execute 仍读取一次自身所需的完整配置；其中日志参数转移给本次调用的 logger，不再为交接复制过滤集合及 sink。迭代上限的非抛错警告也由同一 logger 使用原 sink 发出，保留固定 WARN 级别且不受规则/批次过滤影响；其余配置字段与延迟 provider 仍留在本次调用的 configuration 中，不改变配置来源、捕获时机、日志过滤或异常行为；这不消除配置适配本身，也未测量延迟收益。

Pullup Correlated Expressions、Subquery、RewriteSubquery 和 Infer Filters 四个组合 batch 已沿相同契约改为读取现有完整依赖：OneRow 的两个开关复用 CollapseProject/投影参数；PullOutNested 只读自身开关和投影；Pullup 读取确实需要的完整 DecorrelateInnerQueryServices 与 Pullup options；RewritePredicateSubquery 读取自身完整参数组；Infer Filters 一次读取现有约束参数并与当前 Size 语义及比较 binder 组成 Generate 参数。没有新参数存储、配置或缓存，也不改变中央排除、规则顺序和迭代策略。OptimizeSubqueries 为递归调用原 optimizer，继续持有所属 optimizer 的 Member；这一必要 owner 关系不能按无关服务保活删除。framework 实际完整 batch 用例要求无整包读取，覆盖非默认快照、Pullup 相关谓词提升、两个 OneRow 消费者、IN 原生 semi-join equality、Generate 的正大小/非 NULL 过滤及禁用约束传播。独立规则根跨 GC 仅保留自身依赖；纯选项 PullOutNested 不保留连接；OptimizeSubqueries 的独立根则按合同保留 owner 图，末根释放后两类连接均释放。原有子查询递归/held plan、错误与 Generate 数据回归继续承接行为边界，不将本次访问迁移视为完整 SQL 或性能验收。

其他独立 batch 的六项依赖交接也已改用现有存储：Eliminate Distinct 复用 distinct_keys；Update CTE Relation Stats/Join Reorder/Distinct Aggregate Rewrite 分别读取完整 StatisticsOptions、CostBasedJoinReorderOptions、RewriteDistinctAggregateBindings；Replace Operators 借用已有 set_operations backend；Decimal Optimizations 在原排除判断之后读取一次 decimal backend，原缺 backend 拒绝和 read-profile 分支保留。统计参数继续使用同一查询冻结来源，不额外推导 CBO 或创建服务；规则继续以原 Trace 字段保活。framework 实际 batch 场景要求六组完整列表无整包读取，并验证非默认快照、独立规则根跨 GC 后的 MAX/COUNT DISTINCT 区别、七行 Range 的 CTE 统计传递、三输入 CBO 阈值门禁、DISTINCT Expand/两层聚合、Deduplicate 的原生 First 及 checked Decimal(38,1) SUM finalization。缺 set/decimal backend 拒绝、Decimal 排除时不要求服务上下文、无关连接/末根释放一并覆盖。本次不改变这些 batch 的算法与默认能力，也未测量延迟收益。

Operator Optimization 的最后四个宽读取消费者已改用已有字段的窄读取：OptimizeRand 只读取 random_range 资格；RemoveRedundantAggregates 读取 distinct_keys 并复用 alias_projection；OptimizeCsvJsonExprs 只借用 format_expressions backend；UnwrapCastInBinaryComparison 读取 comparison/IN/InSet binder、统一 numeric literal/qualification 与 temporal literal 六项回调，旧分片服务继续为空。未添加参数存储或缓存，规则既有 Trace/Member、配置来源、资格和错误分类保持。至此 `operator_optimization_rule_set()` 本体无 `services()` 整包读取；其他 batch、OptimizerServices 的创建及剩余 `values()` 消费不因此完成。framework 的实际完整 factory 用例要求启用/分别排除四规则时整包读取计数均为零，并覆盖独立根跨 GC 后的 Rand 端点与缺资格保持、冗余聚合投影/禁用 distinct-key 快照、原生 SMALLINT widening 比较/IN/InSet 的类型和 NULL 结果、原生 JSON 字段裁剪与固定值，以及无关连接/末根释放。Rand 使用显式规划资格夹具，不安装原生随机执行；CSV 与 temporal 等能力范围继续由各原 owner 和已有回归描述，不因接口迁移扩大。此项尚无总体延迟收益测量。

Operator 的 RewriteCorrelatedScalarSubquery 经 `scalar_subqueries()` 读取已有 ScalarSubqueryRewriteOptions（domain、evaluator 与 testing 开关）；RewriteLateralSubquery 经 `lateral_domain()` 直接读取 DecorrelateInnerQueryServicesStored 的 domain 字段，不先读取/pin 整组去关联服务。原整组读取继续供其他消费者使用，没有增加第二份服务或参数缓存。两 factory 沿原保护逻辑读取，仍属于不可排除的必需 lowering；规则以已有受管字段持有所需回调；完整默认去关联工厂的创建成本未因此改变。framework 的实际 factory 用例在排除其余四个宽读取消费者后要求整包读取为零，并确认必需 lowering 在排除请求下仍构造；同时承接非默认查询快照、独立规则根跨 GC 后的原生空输入 Cast 求值/LEFT_SINGLE/测试注释拒绝，以及 Lateral 的 Union 域比较绑定、分组映射、Join 类型、条件顺序、输出身份和右 hint；同时检查无关 evaluator/window/整组空输入服务连接释放与末根释放。Scalar 的 COUNT/HAVING、domain 错误和完整 Pullup 组合继续由各现有规则场景承接，不将本次访问边界迁移视为完整 SQL/Worker 验收或提速测量。

Operator Optimization 的四条 Join 消费者在自身排除判断之后读取现有存储：ReorderJoin 读取星型检测/统计参数，EliminateOuterJoin 读取 evaluator/约束/唯一键参数，PushDownLeftSemiAntiJoin 读取 Join 选择参数及 default-literal/hash 资格和合取配置，OptimizeJoinCondition 读取 NULL-safe equality binder。它们分别使用 `reorder_join()`、`eliminate_outer_join()`、`semi_anti_push_down()`、`join_condition_equality()`，不重建 完整 Arguments；规则仍以已有受管字段保活具体依赖，没有新增存储、缓存或 SQLConf 接线。framework 的实际 factory 用例覆盖启用/排除时无整包读取增量、非默认参数快照、独立规则根跨 GC 后的 Join 重排与输出恢复、原生 NULL 拒绝、semi/anti Aggregate 广播资格和原生 NULL-safe equality 绑定，以及无关连接/末根释放。hash/default-literal 使用 INTEGER 能力夹具，仅证明依赖交接，不声明新增生产 hash 布局资格；各规则既有算法、上下文拒绝和错误分类保留。此项不表示整个 Operator 组已无宽读取或测得延迟收益。

Operator Optimization 中的 `CollapseProject`、`CombineUnions`、`PushdownPredicatesAndPruneColumnsForCTEDef` 在各自排除判断之后按需读取现有 `CollapseProjectOptions`，不展开整包服务。规则及其内部 CollapseProject/PhysicalOperation 继续自行保活回调，前后两轮仍共享原规则对象；非默认选项、各消费者的实际行为、独立规则根跨 GC 使用/末根释放由 framework 用例承接。CombineUnions 显式采用的保守内联策略保持；仅取 Project 参数中个别回调的其他消费者仍待各自核验。

同组 `ConstantFolding` 与 `ReorderAssociativeOperator` 在排除判断后仅读取已有常量 evaluator/算术 binder；COUNT bug 保护开关直接读取保存的标量，不重建完整 Settings。规则仍保存自身受管回调，配置捕获时机和三态求值/错误分类不变。framework 的实际组装用例承接成功折叠、折叠后重新绑定、COUNT 开关两值、原生加零简化、溢出敏感重排保留及独立根跨 GC 使用/末根释放；原生算术仍声明 `can_reassociate=false`，此迁移不放开重排。常量折叠的条件失败、能力拒绝与致命错误传播继续由既有 `catalyst_constant_folding` 场景承接，运行状态以正式报告为准。

同组的 `EliminateLimits`、`EliminateOffsets`、`LimitPushDown` 按需取得各自已有的参数结构，保留 evaluator/Least 与共享 Add 回调的职责、冻结算术模式和投影选项。framework 用例承接实际组装、可选排除、原生 Least 求值、Add 操作数/ANSI 模式、非默认投影选项、Legacy 明确拒绝及独立规则根跨 GC 使用/末根释放。原 BIGINT 跳过、NULL/类型/缺服务拒绝、延后求值与溢出行为不变，继续由各规则现有场景承接；不以 C++ 算术替代原生计算，不修改 AQE 的窄创建路径。

相同能力的其他消费者已复用既有窄接口：Union 与 RewriteSubquery 中的 Project 合并、RewriteSubquery 和 Extract Python UDFs 中的 LimitPushDown、四个扫描准备消费者的 Project 参数，以及 InjectRuntimeFilter 的常量 evaluator，共九个读取位置。它们取得查询已有服务，不在 batch 内创建新服务或参数缓存；完整组装后中央过滤、原规则顺序及活动 Session provider 来源保持。framework/SparkOptimizer 用例承接组装顺序、非默认参数及扫描规则合法不适用路径，原生规划回归承接真实组装链。Infer window group limit 整组也经同一受控入口按需读取窗口参数和现有 Limit/常量能力：先保留缺 evaluator 的原拒绝，再校验窗口阈值并按原五规则顺序构造 Once batch，仍由中央逻辑过滤排除规则。窗口参数保留现有阈值快照及 backend Member；完整组阈值边界、原生结果、失败优先级和独立窗口/折叠规则根跨 GC 使用/末根释放由窗口及 SparkOptimizer 用例承接。原生工厂仍只注入 backend、阈值沿用既有默认值；SQLConf 阈值接入及 BIGINT 排名谓词推断域不在本次迁移范围。分区裁剪后的 PushDownPredicates、清理组的 BooleanSimplification 和 Python 提取后的 PushPredicateThroughNonJoin 也只读取自身的 `CommutativeOptions`。该参数实际为交换律规范化阈值的纯整数值，不是原生比较回调；查询服务保存配置快照，规则分别保存该值，组合规则通过 Member 持有子规则，不新增连接保活或共享状态。非默认阈值经真实规则生成表达式的规范化结果验证，独立规则根在 optimizer 离开作用域并 GC 后继续使用；原组顺序、迭代策略与中央排除逻辑保持。同一清理组的 PruneFilters 也按需读取自己的参数，至此该组三规则不再展开整包服务。规则保存流式裁剪策略、约束选项和重建谓词的阈值；约束 equality 回调继续由规则字段追踪保活，成功推导的约束描述仍归子计划原有 lazy 字段。本次不改变约束算法或配置捕获时机。组级用例覆盖 TRUE/FALSE/NULL、流式开关、中央排除、约束传播关闭、部分/全部消除与剩余阈值；独立规则根跨 GC 的故障回调夹具覆盖保活、非确定谓词短路及确定谓词的原错误传播，不代表新增原生 equality 执行域。Operator Optimization 中的 PruneFilters 也在自身排除判断之后使用同一个 prune_filters() 入口，不再为这一条规则展开 完整 Arguments；两轮继续共享原规则对象。framework 用例比较启用/排除 PruneFilters 时的组装 trace，要求启用它不额外增加整包读取，并验证非默认流式策略、约束传播、谓词重建阈值及独立规则根跨 GC 后的回调保活和末根释放。保活/故障夹具只验证回调边界，不增加原生 equality 执行能力；全组当前迁移状态见本节前述结论，不据此声明总体延迟降低。Operator 组的 PushDownPredicates 和 BooleanSimplification 也在各自排除判断后沿用 predicate_comparisons() 窄入口。查询服务持有的 CommutativeOptions 仍只有一个整数阈值；BooleanSimplification 保存该值，PushDownPredicates 的三个子规则分别保存该值并由组合规则 Member 保活，不新增连接持有或 SQLConf 接线。实际 Operator factory 用例分别比较启用/排除时的整包读取增量，并以阈值 2/99 验证独立规则根跨 GC 后的相邻 Filter 合并、Aggregate/Join 下推和 De Morgan 结果；调用方参数修改不影响捕获值，无关 native 连接不被这两类规则保留。Operator 的 LimitPushDownThroughWindow 在排除判断后只读取现有窗口参数存储中的 top-K 整数阈值，不展开整包参数，也不 pin 窗口 backend；没有第二份配置存储。完整窗口组仍通过 window_group_limit() 取得自身所需的 backend。framework 用例覆盖严格阈值 3/2/0/-1、参数快照、组装读取增量及独立规则根跨 GC 后的下推与无关连接释放；未修改算法或 SQLConf 接线，未测量延迟收益。Operator 的 OptimizeWindowFunctions 也在排除判断后仅借用已有 window_functions backend；规则继续以自身 Member 保留 backend，native backend 继续持有原连接租约。真实组装用例覆盖无整包读取增量、独立规则根跨 GC 后两种 NULL 策略与两种上界的 First→已绑定 NthValue 改写、无关 evaluator 连接释放及末根释放；既有缺 backend 拒绝/排除场景保留。此项不改变窗口算法、backend 能力或连接检查，全组迁移状态见本节前述结论，未测得提速。Operator 的 ColumnPruning 在自身排除判断后只读取已有 NestedColumnAliasingOptions 快照；嵌套裁剪开关、大小写策略与投影参数仍作为一组简单值存储，不新增缓存或 native 依赖。framework 用例核对全部字段快照、启用/排除时整包读取增量、独立根跨 GC 后嵌套字段提取开关及普通列裁剪、非默认投影限制、既有 ordering compatibility 覆盖和无关连接回收。大小写解析及 generator 组合的完整行为仍由原专项用例承接；未改算法或 SQLConf 接线，其他 batch 的同类消费者未在本轮迁移。Operator 的 SimplifyConditionals 在排除判断后只取得既有 CollapseProjectOptions 存储中的 null_safe_equality 回调，不展开整包服务或整个 Project 参数组，也不新增回调存储。规则继续通过可追踪字段保留该依赖；完整 Project 读取仍保留原行为。framework 用例覆盖整包读取增量、独立规则根跨 GC 后的原生 NULL-safe 绑定与 TRUE/FALSE/NULL 正反 IF 结果、无关 evaluator 连接回收、末根释放、非空条件无须回调，以及缺能力/故障回调的原错误传播。故障注入仅在测试闭包中，不改算法、SQLConf 或生产错误分类，不外推完整条件表达式执行域或延迟收益。Operator 的 TransposeWindow 在排除判断后复用已有 alias_projection() 入口，仅保存投影参数的两个简单值。framework 用例覆盖整包读取增量、调用方参数修改隔离、独立根跨 GC 后的直接窗口交换和中间 Project 路径、原输出身份/顺序、投影参数来源、重复应用稳定及等分区不适用；无关 native 连接不因该规则保留。窗口交换算法、现有其他资格检查和 SQLConf 语义不变，完整窗口规则专项继续承接原有行为范围，不代表新增生产窗口执行能力或测得提速。Operator 的 NullPropagation 在排除判断后仅读取已有 Cast 与 Count 识别/绑定依赖；沿用规则自身可追踪持有，不新增参数存储或缓存。framework 用例覆盖实际组装读取增量、独立规则根跨 GC 后 Count(NULL) 原生 Cast 零值及 Count(1) 重建、当前 NULL IN empty 为 FALSE、无关 evaluator 释放与末根回收。源 Count 资格、缺服务和表达式失败保护继续由 NULL 专项用例承接，不改变算法、SQLConf、默认规则排除列表或扩大执行域。跨 batch 收口复用已有谓词/裁剪入口：Push extra predicate through join 整组、RewriteSubquery 的谓词和列裁剪、Extract Python UDFs 和 InjectRuntimeFilter 的列裁剪参数，共五处宽读取位置；规则顺序、策略及中央排除保持。framework/SparkOptimizer 核对读取范围、非默认参数和实际谓词下推/普通列裁剪；InjectRuntimeFilter 只在无 backend 的合法不适用路径核验，不声明新增 runtime-filter 生产能力。其他复杂依赖仍保留原读取，未声称整个 batch 无宽读取或测得提速。Operator 的 SimplifyCasts、LikeSimplification 和 CombineConcats 在各自排除判断后只读取现有绑定参数组，分别保存原生资格与重绑闭包，不新增服务副本或缓存。framework 用例从真实 factory 导出各条独立规则，核对整包读取增量与排除，跨 GC 后实际执行安全 Cast 重绑及不安全链保留、LIKE 前缀绑定、Concat 子项顺序重绑和固定 NULL/非 NULL 原生结果，检查无关 evaluator 连接释放与末根回收。其余 LIKE/Concat/Cast 能力、缺服务、资格拒绝和失败边界仍由原专项场景承接；不修改算法、SQLConf、原生语义证明或声明全组已无宽读取及延迟收益。Operator 的 OptimizeIn、SimplifyCaseConversionExpressions、EliminateAggregateFilter 在排除判断后分别读取已有阈值/绑定组、大小写资格回调、空聚合求值回调，不再展开整包服务；规则继续自行保存配置值和可追踪依赖。framework 用例覆盖启用/排除时的读取增量、IN 阈值 2/3/-1 与调用方修改隔离、跨 GC 后 IN/InSet/Equality 原生绑定及固定三值结果、四种大小写嵌套的 ASCII/NULL 结果、Count/Sum 空输入原生结果及 TRUE/FALSE/NULL 过滤行为、无关连接释放与末根回收。资格、缺能力、异常及更广类型/字符域仍由现有专项用例承接；不修改算法、SQLConf、聚合状态归属或声明全组迁移完成/延迟收益。简单配置跨 batch 收口复用既有存储：RemoveRedundantAliases 的子查询引用保护在 Operator/RewriteSubquery、Cartesian 开关在独立检查/Extract Python UDFs、分区参数在 RemoveRedundantSorts/Replace CTE with Repartition，共六处读取均按需取得纯值。framework/SparkOptimizer 用例覆盖配置修改隔离、实际组装读取范围、Operator 排除、独立规则根跨 GC 后别名保护及 Cartesian 两值行为、排序替换和 CTE 共享 producer 的非默认分区数与 AQE 可选字段、无关连接回收。规则仍保存原值，原中央排除、顺序、策略与 native read-profile 选择保持；分区专项继续承接原物理/共享边界，本轮不新增分区能力或 SQLConf 接线。Operator 的 SimplifyExtractValueOps 只读取已有 CollapseProjectOptions 存储中的 equality/map_keys 两个回调，OptimizeUpdateFields 只读取已有 update_fields_binder；两者都在原排除判断后取得，不展开整个 Project 参数组或 Arguments，也不新增依赖副本。framework 用例从真实 factory 导出独立规则，跨 GC 后调用原生 Map key 证明/等值绑定及字段更新重绑，核对固定命中/缺失/NULL 结果、属性输入原生批次的字段更新最后写入/NULL guard、两种冻结 resolver 模式、输出类型注解、读取增量及必要连接保活/无关连接释放/末根回收。完整 Project 读取保留原行为；更广结构类型、Map 资格、副作用和错误域继续归专项用例，不改变算法、Analyzer 路径、SQLConf 或计算引擎职责，不据此宣称全组完成或提速。其余规则的宽读取仍未迁移。其他剩余服务读取不因此视为完成。

NativeReadSession 在准备原 Optimizer 时以 Member 引用同一 OptimizerServices，以可追踪字段引用原 grouping/log 闭包；AQE 输入只读取所需依赖，default literal 复用既有 typed sentinel，不重新创建完整 Settings 或 backend。缓存统计沿同一服务读取统计参数，并在每次调用时从原 SQLConf 读取 `cbo_enabled`，保留调用边界快照；不复用早期 CBO 布尔值、不缓存统计结果。两个入口仍执行原连接附件的有效性/取消检查及 SQLConf lease 校验。写分布服务直接借用 options 中原 Member。派生 Session 继续按其独立配置正常准备服务，不跨 Session 共用另一配置的快照。此配套仅完成源码修改与静态审阅，未编译、未运行测试。

Analyzer 的已有服务图通过纯 `resolution_service_context()` 借用；原 `resolution_services()` 保留为校验入口，按字段检查固定点路径、必需能力、当前 ANSI string promotion provider 及 inline-table 两项配对后返回同一服务 Borrow，不展开完整 Arguments。执行前后、已分析标记、Identifier 重入和原批次准备仍沿各自原校验边界；规则通过原 Member/闭合捕获保留依赖，递归继续使用原 Analyzer。Analyzer 自身参数访问按实际 Settings 组读取，不为取得某组展开完整 Settings；Resolution 的列解析参数在组内读取一次。完整服务准备/替换所需的 `values()` 仍保留，本项不重写原生 provider、改变规则顺序或迁移额外输入域。此项仅源码修改与静态审阅，未编译、未运行测试。

`FinishAnalysis::prepare` 仅接收 CatalogManager 的当前帧借用和该组服务参数，不依赖整个 Optimizer。batch 从原受管 Catalog 字段取得借用；缺服务仍先拒绝，缺 Catalog 仍在构造 ReplaceCurrentLike 的原位置抛出 `UnsupportedOptimizerPath`。规则继续自行以 Member 保活 Catalog，17 条规则及其顺序不变。 FinishAnalysis 外层仅保存子规则序列；HintErrorHandler 由实际使用它的 EliminateResolvedHint 通过 Member 保活，不在外层重复持有，准备时的必需服务检查保留。直接规则夹具可在不构造 Optimizer 的情况下供给 Catalog；具体运行范围以报告为准。

该访问方式参考项目固定 DuckDB v2.0.0 源归档中的 `src/include/duckdb/optimizer/optimizer.hpp`、`src/optimizer/optimizer.cpp` 与 `src/include/duckdb/optimizer/filter_pushdown.hpp` / `src/optimizer/filter_pushdown.cpp`：Optimizer 持有 Binder/ClientContext 引用，FilterPushdown 持有 Optimizer 引用并按需获取上下文。Lemo 保留规划堆的 Borrow/Member 与组内局部 recipe，不直接引入裸引用。已核读对应 `test/optimizer/filter_pushdown/filter_pushdown_into_subquery.test` 的结果语义断言，未运行上游测试；它不证明 Lemo 的 GC 合同。后者由 `catalyst_finish_analysis_pipeline` 的真实 batch 缺服务拒绝、跨 frame/GC 使用及末根回收场景验证，运行状态以实际报告为准。

该流水线另有 `OnDemandRuleOwnsAndReleasesNativeConnection` 用例：连接仅在创建规则的 owner frame 内持有外部强句柄，退出后只留下规则根与连接弱引用；GC 后实际执行时间替换及 inline table 求值，扫描原生批次核对固定的 7、11 两行，再在操作帧退出、最后规则根释放及 GC 后检查连接弱引用失效。它补充底层 Connection 的独立保活/回收断言，不以原有 hint handler 析构或外层连接仍存活的用例替代；不证明全部七项服务的每个方法、取消、登记失败或环境校验成本均已验收。运行结果以对应正式报告为准。

所有权与访问契约另对照以下固定来源的相关源码/测试片段，均只作机制依据，未运行上游测试：

| 固定来源 | 实际核读范围 | 对本项目的启发与保留差异 |
|---|---|---|
| 项目内 DuckDB v2.0.0 源归档 | `common/optional_ptr.hpp`、`common/unique_ptr.hpp`、`main/client_context.hpp` / `client_context_state.hpp`，以及 `test/api/test_pending_query.cpp`、`test_prepared_api.cpp` 的相关拒绝/恢复断言（头文件路径均相对 `src/include/duckdb/`） | 部分内部签名以 `ClientContextLock &` 表达锁定前提；optional_ptr 的空值检查不是悬垂检查。Lemo 沿既有 owner/frame 与租约传递适用前提，不逐层新增锁，也不因此删除 Borrow 检查。Submit API 测试带隐藏标签，不能据源码存在声称默认回归覆盖 |
| PostgreSQL 17.4 / `REL_17_4` | 项目归档中的 `src/backend/utils/mmgr/README`、`mcxt.c`，`src/backend/utils/resowner/README`、`resowner.c`、`src/include/utils/resowner.h`；[资源所有者说明](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/utils/resowner/README)及 `src/test/modules/test_resowner/` 的 basic/SQL 相关片段 | 内存生命周期与非内存资源分开管理；获取前预留登记空间、释放阶段/优先级及释放后误用测试体现异常安全责任。Lemo 借鉴责任、顺序和反例，不照搬 PG 三阶段释放、全局 current owner 或 C 错误展开机制 |
| LLVM 19.1.7 / `llvmorg-19.1.7` | [ValueHandle.h](https://github.com/llvm/llvm-project/blob/llvmorg-19.1.7/llvm/include/llvm/IR/ValueHandle.h) 的 AssertingVH/TrackingVH/WeakTrackingVH 及 `llvm/unittests/IR/ValueHandleTest.cpp` 相关删除/替换断言；[STLFunctionalExtras.h](https://github.com/llvm/llvm-project/blob/llvmorg-19.1.7/llvm/include/llvm/ADT/STLFunctionalExtras.h) 的 function_ref 和 `llvm/unittests/ADT/FunctionRefTest.cpp` | 显式区分删除、替换的引用行为与同步非拥有回调；AssertingVH 的检查受构建配置约束。Lemo 明确失效事件与捕获期限，不引入 LLVM 依赖或自动追随替换的句柄语义 |

上述核读不证明所有资源、回调和失效路径已迁移；Lemo 的具体改动仍须按规范正文中的修改触发条件核对消费者及自身证据。

失败域仍须单独核实：开放异常派生不因继承受支持的 base 自动获得 native 资格。[原生字符串转换 cause 适配](../../modules/query/native_planning/include/lemo/native_planning/catalyst_conversion_failure.hpp)只认证固定 DuckDB 2.0.0 的精确 `ConversionException`，以及 `ErrorData::Throw` 实际重抛的精确 `Exception`；两者另须具有 CONVERSION 类别。高层资格检查原始异常对象，基础 Failure 的 external witness 绑定同一 `exception_ptr`、完整对象地址及动态类型，记录与重抛均不把派生异常复制成 base。未认证的派生类（包括 `throw_with_nested` 产生的类型）和其他类别原样透传，不进入该 native cause 记录；没有给 DuckDB 异常基类或任意 shared control block 通用资格。

固定依据是 DuckDB `exception.hpp:98–154`、`exception/conversion_exception.hpp:16–35` 的无附加实例字段定义，`exception.cpp:20–49` 将消息与 extra-info 立即编码为自有 runtime-error 文本，`default_casts.cpp:75–79` 的直接 conversion 抛出，以及 `error_data.cpp:84–91` 的精确 base 重抛。`extraInfo` 在异常对象内不是 map、Connection 或查询对象引用。[真实 coercion 夹具](../../modules/engine/duckdb/tests/string_literal_type_coercion_test.cpp)保留原分析错误与原生计算断言，并检查原异常身份、精确类型、消息/extra-info 的跨帧 GC 重放及未知派生拒绝。本条为已实现、未构建/未运行的配套，不据此推导其他 engine/plugin 错误或失败记录全域已闭合。

本组已提交的 QueryPlan / LogicalPlan、具体 Rule、分析服务和实际生产调用方迁移目前仅完成静态核对与 `git diff --check`，**未构建、未运行测试**。原有注册夹具继续按 LP、Resolver、CTE、窗口、聚合、Join、Limit 和子查询的实际行为边界迁移；保留原独立预期、图身份、可选规则关闭及真实 native 执行对照。受控 native 快照按值比较，内部已拥有的附件复用与图身份分别检查；owner frame 的 pin 会保活至最外层帧退出，不能把局部 Borrow 析构宣称为即时回收。整图源码和夹具仍须汇合为同一制品，集中核验默认入口、关闭排空、失败重放及 collector；源码提交或断言存在不代表运行通过。下文既有测试入口或迁移前报告不作为本轮制品已通过的证据。

## 固定来源和对应

底稿统一为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际读取固定归档中的以下源码及测试，不以名字或概念代替源码核对。

| 上游文件 / 类 | C++ 对应 | 采用机制 |
|---|---|---|
| `sql/catalyst/.../rules/Rule.scala` | [rule.hpp](../../modules/query/catalyst/include/lemo/catalyst/rules/rule.hpp) | 不可变 canonical ruleName、延迟登记 RuleId、apply 输入/输出同一树族；ID 仍由固定表校验，不为任意规则自动分配 |
| `sql/catalyst/.../rules/RuleExecutor.scala`：RuleExecutor / Strategy / Batch | [rule_executor.hpp](../../modules/query/catalyst/include/lemo/catalyst/rules/rule_executor.hpp) | 串行 batch、串行 rule；Once / FixedPoint 区分；每批固定点；上限及 errorOnExceed；Once 测试幂等与排除表；初始输入和每个有效改写校验 |
| 同文件：PlanChangeLogger | 同上 | 仅有效规则输出变化；独立 rule/batch 名称过滤；同批无变化可观测；执行指标独立于 rule/batch 过滤 |
| `sql/catalyst/.../rules/QueryExecutionMetering.scala` | [query_execution_metering.hpp](../../modules/query/catalyst/include/lemo/catalyst/rules/query_execution_metering.hpp)、[实现](../../modules/query/catalyst/src/rules/query_execution_metering.cpp) | 进程共享、按 canonical ruleName 汇总总调用/有效调用/总耗时/有效耗时，快照相减、reset 和空集合 dump |
| `sql/catalyst/.../QueryPlanningTracker.scala` | [query_planning_tracker.hpp](../../modules/query/catalyst/include/lemo/catalyst/query_planning_tracker.hpp)、[实现](../../modules/query/catalyst/src/query_planning_tracker.cpp) | 线程局部 tracker scope；规则调用累计；阶段首 start/末 end；失败阶段不记完成区间；top-K；analysisFailed/analyzed 可重复通知、ready 只通知一次 |
| `sql/catalyst/.../rules/RuleIdCollection.scala` | [RuleId](../../modules/query/catalyst/include/lemo/catalyst/rules/rule_id.hpp) | 固定名称、范围与 Unknown 语义，详见[树模块](catalyst-trees.md) |
| `sql/catalyst/.../internal/SQLConf.scala` 中两个 validation 配置 | RuleExecutorSettings | full 默认随 testing，lightweight 默认 true；full 优先且替代 lightweight |

上游测试实际核读 `sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/RuleExecutorSuite.scala` 和 `sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/QueryPlanningTrackerSuite.scala`。固定清单提供精确文件路径和摘要；此表用 `...` 缩短包路径显示。源码检查还核对了现有 `plan/native_optimizer.hpp`、`native_planning/optimizer.cpp` 的入口归属，以及既有 `optimizer/physical.hpp` / Hash 选择器的数据合同；旧优化器没有被包装为新 RuleExecutor，也没有据此宣称已经符合新机制。

<a id="analysis-context"></a>
## AnalysisContext 与 Analyzer 动态执行入口

[analysis_context.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/analysis_context.hpp) / [实现](../../modules/query/catalyst/src/analysis/analysis_context.cpp)按固定Spark 4.0.1 `analysis/Analyzer.scala:146–243` 移植线程局部查询状态和scope；这不是Analyzer本身。状态包含catalog/namespace、view深度/首次配置上限、共享relation cache、临时view/function/variable引用、outerPlan、execute-immediate、collation和typed bridge引用。C++用Values只读访问器、共享可变容器与RAII表达原case class/copy及try/finally；普通状态不放进进程全局单例。

- with_new_analysis_context重置普通状态并保留Hybrid管理的bridge引用，退出恢复原context对象；正常、异常与嵌套均沿同一恢复路径。
- with_outer_plan/with_execute_immediate_context作原浅复制，继续共享relation cache和临时function集合；view scope则创建新context，仅共享relation cache，从view元数据恢复临时引用/collation，增加深度、继承首次max深度及execute-immediate，不继承outerPlan或bridge。
- ViewMetadata只投影源CatalogTable在该scope读取的五组getter；由后续PG/catalog adapter提供冻结元数据，context不做catalog I/O。配置上限由查询配置快照显式传入，不新增全局SQLConf；嵌套view沿首次上限，深度越界校验仍归关系解析规则，context不擅自新增检查。
- [time_travel_spec.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/time_travel_spec.hpp)保留固定TimeTravelSpec.scala的AsOfTimestamp/AsOfVersion冻结值身份，用于源relation-cache key（限定名+optional spec）。这里只实现值描述与等价，不实现JVM时间表达式eval或options解析，不代表已支持SQL time-travel；这些求值应由DuckDB语义适配提供。

RuleExecutor.execute与execute_and_track已保留源动态覆盖合同：继承的tracked入口在tracker scope内动态调用派生execute，避免未来Analyzer.execute的AnalysisContext入口被静态绑定绕过。Analyzer.scala:319–340及HybridAnalyzer.scala:189–194已核对：execute只执行规则；executeAndCheck/Hybrid再检查；CheckAnalysis.scala:231–252显示InlineCTE和全部检查成功后才setAnalyzed；QueryExecution.scala:96–118的analysis phase/完成失败通知不应移进context或RuleExecutor。当前没有以resolved替代检查，也没有提前标记analyzed。

[catalyst_analysis_context](../../modules/query/catalyst/tests/analysis_context_test.cpp)覆盖嵌套view元数据/深度/共享和隔离、outer/execute-immediate、新查询reset、返回值/异常恢复、限定名及两类time-travel cache身份、线程隔离，并用正式RuleExecutor和LogicalPlan验证基类tracked入口→派生execute→新context，异常恢复tracker，规则执行后计划仍未analyzed。测试中的ScopedExecutor只是动态入口探针，不登记为Analyzer或默认批次。实际结果以runner报告为准。

仍待完成的主干：Analyzer完整源批次/配置与现有规则组合、CheckAnalysis原生能力装配及剩余节点域（[检查主体](#check-analysis-body)已接入当前节点域）、默认Analyzer完整规则/检查（[入口](#analyzer-hybrid-entry)及Hybrid/Guard/Runner阶段合同已接入当前节点域）、QueryExecution阶段权威和PG接线。[AnalyzerBridgeState及UnresolvedRelation](catalyst-logical-plan.md#unresolved-relation-bridge)已有真实结构键map与非空context承载；RelationId provider/bridge已按源接入，Hybrid双路机制与metadata消费已按下节接入；legacy真实目录发布点仍缺失，测试通过明确Analyzer fixture发布元信息，不能据此推导默认Analyzer或业务目录完成。TimeTravelSpec native factory、view/catalog适配属于对应能力覆盖待办，不阻塞其他固定点分析结构；实际要接受这些路径前仍须补齐并验证。未运行Spark JVM测试。

<a id="analyzer-check-lifecycle"></a>
## Analyzer 执行基类与 CheckAnalysis 生命周期

[analyzer.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/analyzer.hpp)按固定Analyzer.scala:299–395保留RuleExecutor/CheckAnalysis职责组合、查询配置快照、execute→新AnalysisContext→executeSameContext、ExprId完整性钩子、固定点上限100及errorOnExceed/配置key。CatalogManager、ResolverExtension保留typed接口；目录handle缺失时访问明确拒绝。三组resolution扩展和两组single-pass扩展保留源默认空集合；这不是将核心规则置空。

**该Analyzer仍为抽象类：is_view与默认规则/原生依赖必须由完整实现提供；check_analysis0已有[具体检查主体](#check-analysis-body)；execute_and_check已按源进入Hybrid。** [默认批次顺序](#analyzer-default-batches)已有16个保留批次的实际组装入口，缺失批次在组装时明确拒绝，尚不能运行完整默认链；Hybrid机制已有下节组件，已由继承的execute_and_check入口装配，默认规则/检查仍缺，不创建能接受SQL的半成品默认Analyzer。单独execute仍只执行规则，不检查或提前标记analyzed；execute_and_check不以固定点路径硬编码替代Hybrid模式选择。AliasHelper/ColumnResolutionHelper、目录解析及默认具体检查/规则仍按源模块接入。

[check_analysis.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/check_analysis.hpp) / [实现](../../modules/query/catalyst/src/analysis/check_analysis.cpp)保留CheckAnalysis.scala:231–252的成功门禁：准备计划后清理旧延迟错误，运行[具体check_analysis0](#check-analysis-body)，抛出最高优先级延迟错误，finally清理，再对原计划递归setAnalyzed。只有AnalysisException附带checked plan，其他异常保留原类型传播。extended_check_rules保留接口，执行位置仍归完整check_analysis0（源:948），不移动到生命周期wrapper里。

CTE准备现已调用真实[InlineCTE](#inline-cte)的 `always_inline=true, keep_dangling_relations=true` 配置：保留未引用原定义供检查，不以引用替换或NoOp代替。准备发生在延迟错误清理之前；准备阶段的AnalysisException附原计划，检查阶段的AnalysisException附内联后计划，普通异常保留原类型。准备失败不进入检查体或清理阶段；检查体收到内联后计划；全部成功后递归标记原计划。该接线闭合准备生命周期，检查体见[当前实现](#check-analysis-body)；默认Analyzer与生产装配仍未完成。

PreemptedError保留源CheckAnalysis.scala末尾的单个最高优先级错误：INTERNAL_ERROR前缀默认1、其他结构化错误默认2，显式优先级可覆盖，严格更高才替换，平级保留先到者。C++内部以 `Member<const PlanningFailure>` 保留受支持异常的实际记录身份，接口要求现有结构化错误家族；clear删除当前图边。该可变对象沿源checker实例所有，不据此宣称共享checker跨查询并发已验证。

[ExtendedAnalysisException](../../modules/query/catalyst/include/lemo/catalyst/extended_analysis_exception.hpp)保留结构化condition/sql_state/parameters/Origin与owned plan，plan不在构造异常时格式化。C++what/get_simple_message保留原简单消息，显式get_message按源附加plan文本；避免在noexcept what中运行树渲染，也不会重新包装时把旧plan写入简单消息。AnalysisException 对外持有显式 Root 的 failure/cause handle，Extended 包装保留同一 cause 记录；内部延迟槽仅保存 Member，不持久保存该外部 facade 或 exception_ptr；JVM stack/QueryContext的完整对接尚不由当前基础接口提供，未声称这些已迁入。

### 固定Analyzer批次对应（完整通用域仍待装配）

Analyzer.scala:393–519的顺序如下；当前只登记源合同，不安装空批次或空核心规则冒充完成：

| 顺序 | 源batch | 策略与关键位置 |
|---|---|---|
| 上游1–4 | Substitution；Disable Hints；Hints；Simple Sanity Check | FixedPoint；Once；FixedPoint；Once。Hints最后追加hintResolutionRules；上游第5个旧输出兼容批次已移除 |
| 6 | Resolution | FixedPoint；ResolveReferences紧邻ResolveLateralColumnAliasReference；SubstituteExecuteImmediate后接ANSI/非ANSI typeCoercionRules，再接ResolveWithCTE/ExtractDistributedSequenceID、ResolveUpdateEventTimeWatermarkColumn、extendedResolutionRules |
| 7–10 | Remove TempResolvedColumn；Post-Hoc Resolution；Remove Unresolved Hints；Nondeterministic | 均Once；Post-Hoc先ResolveCommandsWithIfExists，再postHocResolutionRules |
| 11–13 | ScalaUDF Null Handling；UDF；DML rewrite | FixedPoint；Once；FixedPoint。编码器解析在DML重写前，不因DuckDB后端就随意改变源职责顺序 |
| 14–17 | Subquery；Cleanup；HandleSpecialCommand；Remove watermark for batch query | Once；FixedPoint；Once；Once |

本批[catalyst_analyzer_lifecycle](../../modules/query/catalyst/tests/analyzer_lifecycle_test.cpp)验证错误优先级/动态异常类型、立即/延迟/普通异常、清理与复用、只有成功才标记整个计划、plan诊断附带、CTE准备异常附原计划与清理时机/未引用定义检查失败/成功标记原树、抽象类不可直接构造、目录缺失拒绝、Analyzer固定点上下文/tracker恢复、ExprId校验钩子及达到上限报错。测试AnalyzerFixture/Checker只探测契约，不作为默认检查器或默认批次发布；fixture没有Hybrid时明确拒绝execute_and_check。实际结果以runner报告为准，未运行Spark JVM suite。

后续真正阻塞：完整默认批次装配及必要规则、CheckAnalysis原生能力装配/目录接口（Hybrid模式及完整schema/bridge合同已有实现，[NormalizePlan前置](catalyst-query-plan.md#normalize-plan)已单独移植当前节点域）、QueryExecution及PG交接。函数/类型分支缺口仍在对应owner待办；接受相应路径前明确拒绝，不自动Gather或退回旧规划链。

<a id="deduplicate-relations"></a>
## DeduplicateRelations 输出身份与引用更新

[永久规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/deduplicate_relations.hpp)及[实现](../../modules/query/catalyst/src/analysis/deduplicate_relations.cpp)对应固定 Spark 4.0.1 `DeduplicateRelations.scala:1–510`，全文已核读。第一阶段按实际节点类及原始 `exprId.id` 分桶，依次更新 children、嵌入 SubqueryExpression，再更新重复输出；streaming 子树保持原引用。第二阶段按源 childrenResolved/noMissingInput 门禁处理 Join/LateralJoin/Intersect/Except 与非 by-name Union。collector 在可更新输出的生产者处停止，使用结构键 last-wins 映射及 transformUpWithNewOutput 传播位置输出映射；找不到生产者时保持冲突，交后续分析检查拒绝，不能宣称成功。Union 的投影去重是源专有分支，不用作通用去重替代，也不引入 Gather。

当前覆盖 MultiInstanceRelation、Project、Aggregate、SerializeFromObject、Generate、Expand、Window。保留重复 Alias 的 AttributeMap 一致身份、tags、Project/Aggregate 的唯一 Alias 数屏障、Expand renewal 更新全部输出而 collector 仅更新 producedAttributes 的区别。`QueryPlan::rewrite_attrs` 的属性更新同时保留目标原生类型及嵌套 TypeAnnotations，原 name/nullable/metadata/qualifier 按源保留；避免新 ExprId 配上退化的嵌套 schema。

源码测试依据：已核读 AnalysisSuite:1463–1498/1640–1742/1751–1775 的重复子树、嵌套子查询、CTE重复属性/Alias；DataFrameSelfJoinSuite:34–74/352–369 的自连接及 tags。它们是 Analyzer/查询组合测试，未运行 JVM suite，不冒称独立 helper 的上游测试。[本地聚焦测试](../../modules/query/catalyst/tests/deduplicate_relations_test.cpp)验证规则本体与嵌套类型映射，不证明完整 Analyzer 或 SQL 生产链。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| CoGroup、六种 Python/Arrow 输出节点 / logical-nodes + analysis | 节点尚未定义；引入时必须移植源 renewal/collector 及 CoGroup 专用字段更新，不能沿普通 rewriteAttrs 误更新反序列化字段；当前不宣称支持这些路径 |
| AsOfJoin、MergeIntoTable / logical-nodes + analysis | AsOfJoin 正式节点及第二阶段去重见[合同](#rewrite-as-of-join)。MergeIntoTable 沿固定 Spark DeduplicateRelations，仅在两侧已解析、ExprId 冲突且源子树无缺失输入时更新源子树，保留目标与命令表达式。[回归夹具](../../modules/query/catalyst/tests/deduplicate_relations_test.cpp)覆盖源侧去重及缺失输入保护，未编译或运行。 |
| 完整组合验证 / analysis | 已供真实 InlineCTE 输出重建消费；完整 Analyzer 接入后补 ListQuery childOutputs、自连接歧义诊断及尚未直接覆盖的分支测试。不由独立规则测试推导完整分析成功 |

<a id="inline-cte"></a>
## InlineCTE 与分析检查准备

[InlineCTE/CTEReferenceInfo](../../modules/query/catalyst/include/lemo/catalyst/optimizer/inline_cte.hpp)及[实现](../../modules/query/catalyst/src/optimizer/inline_cte.cpp)对应固定 Spark `InlineCTE.scala:1–263`，全文已核读。保留默认两项false配置、根逻辑Subquery跳过、按ID排序统计表、先登记全部definitions再收集引用、表达式子查询遍历、重复自包含WithCTE撤销container outgoing引用、倒序扣除零引用定义的outgoing计数。CTEReferenceInfo以C++值复制表达case class，计数采用int64_t；本规则内部不依赖Scala mutable.Map的跨副本别名。

内联资格保留源顺序：alwaysInline；仅引用一次；确定性且无同ID UnionLoopRef；直接计划表达式包含OuterReference。先递归更新被引用的definition再决定；`keep_dangling_relations`保留**原definition**且不递归改写其child。ref.outputSet与definition.outputSet相等时直接取child，其他情况通过实际DeduplicateRelations对child自连接取右树，再按位置zip投影到目标name/ExprId，保留源属性语义相等的短路。缺失definition ID按map.at失败，不隐式读取目录或回退旧规划。

[逻辑Subquery](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/subquery.hpp)对应 `basicLogicalOperators.scala:54–70`：OrderPreservingUnaryNode、child/correlated、输出透传、fromExpression关联判断及复制；这是优化边界描述，不是执行子查询或SubqueryAlias。C++沿既有基类携带只读AliasProjectionOptions。

C++构建适配：InlineCTE虽然保留源optimizer目录/Rule身份，但被CheckAnalysis和优化阶段共同消费，故与DeduplicateRelations一起构建在 `lemo_catalyst_analysis`，现有optimizer库继承该依赖；不增加analysis↔optimizer库环、不复制第二份实现。源Spark把两者置于同一Catalyst模块，没有该链接拆分。完整默认Optimizer仍未装配。

已核读上游测试：InlineCTESuite全文（仅SPARK-48307具名批次案例）；CTEInlineSuite:684–818的SPARK-45752未引用错误检查、SPARK-48307兄弟引用、SPARK-49816引用计数与重复自包含计划。后者部分为完整SQL组合测试，未运行JVM或声称全部SQL迁移。[catalyst_inline_cte](../../modules/query/catalyst/tests/inline_cte_test.cpp)验证默认/强制资格、输出去重、表达式子计划、未引用原定义、引用计数清理、重复WithCTE、递归保护及Subquery边界；非确定性fixture仅提供规划元信息，无C++ RNG。[生命周期测试](../../modules/query/catalyst/tests/analyzer_lifecycle_test.cpp)验证检查体看到真实准备结果、未引用检查失败不接受原计划、成功标记原CTE树。

未内联定义的原最终降低已由[ReplaceCTERefWithRepartition](#replace-cte-ref-with-repartition)接入；这不等于完整CTE数据执行。

剩余主干边界仍为CheckAnalysis剩余能力域及默认Analyzer、[CTE substitution](#cte-substitution)已按当前节点域移植，[ResolveWithCTE解析](#resolve-with-cte)已有，完整默认Analyzer及目录生产接线仍待完成、Hybrid与QueryExecution组合；不能由该准备规则证明PG SQL接受或完整CTE执行。DeduplicateRelations未定义节点分支及后端函数细节沿各owner待办，不阻塞当前规则结构。完整命令节点/真实Rand的源组合案例等未覆盖项，待其永久节点或DuckDB能力接入时补对应验证，不以fixture冒充执行证明。

<a id="resolution-validator"></a>
## 单次解析的身份管理与后序校验

[ResolutionValidator](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolution_validator.hpp)、[ExpressionResolutionValidator](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/expression_resolution_validator.hpp)、[AttributeScopeStack](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/attribute_scope_stack.hpp)与[ExpressionIdAssigner](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/expression_id_assigner.hpp)按固定Spark4.0.1同名源码建立长期结构。前三份源全文及ExpressionIdAssigner的mappingStack/createMapping/mapExpression/companion冲突检查已逐段核读；不是在普通resolved标志上加一层检查。

校验器按源后序遍历：Project/Aggregate使用独立scope验证孩子与输出列表，再向外覆盖输出；Filter要求Boolean并校验条件引用；Alias/Distinct/Limit沿各自源分支；WithCTE先定义再主体，定义ID不得重复、引用必须已登记。输出必须是AttributeReference且在当前AttributeSet内。Union要求至少两支、输出等长、原生类型结构兼容；按源忽略STRUCT字段名、metadata和嵌套NULL注释，原生叶子参数及collation仍比较，固定ARRAY长度保留DuckDB类型差异。既有Union.output仍要求native类型预先对齐，因此不同STRUCT字段名虽通过结构检查，仍在输出构造时明确拒绝，不能宣称该路径已通过。每个节点完成后由ExpressionIdAssigner检查孩子间冲突：同一支内重复ExprId允许，跨支重复拒绝。未知计划节点明确拒绝，MultiInstanceRelation沿源通用关系分支接纳。

ExpressionResolutionValidator保留源分派顺序（AttributeReference/Alias/BinaryExpression/Literal/Predicate/普通Expression），普通表达式递归检查children和check_input_data_types；Project列表只接受AttributeReference/Alias。Predicate以C++标记mixin表达原trait，不按Boolean结果类型猜测分类。当前算术/比较/Cast的输入检查消费已有DuckDB原生绑定事实，无绑定或失效事实不能据元信息冒充通过。该校验器不执行表达式、不补类型转换、不标记analyzed，不替代固定点CheckAnalysis。

ExpressionIdAssigner保留每支独立mappingStack、左最分支传播、createMapping仅一次、old/new输出位置映射、映射后ID的identity项、属性重复引用复用、左最Alias首遇保留/再遇更新、其他分支Alias每遇更新以及tags复制。with_new_mapping正常/异常都恢复外层。未知NamedExpression按源UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE拒绝；缺mapping、重建mapping、输出长度不等和跨支ID冲突为内部错误。计数/ID使用既有ExprId及其完整process identity，不按裸整数混同进程。

validate_plan沿源catch-all将失败包装为INTERNAL_ERROR/XX000并附原计划；C++用nested_exception保留原异常。错误模板依据固定QueryCompilationErrors.resolutionValidationError及error-conditions.json；断言采用运行时检查，Release也生效。实例状态沿源为单次解析使用，不承诺复用一个validator跨查询或并发安全。

已读固定ResolutionValidatorSuite全文：Project重复/越界、Filter类型与引用、比较/算术输入、时区缺失及Resolver方法对应检查。ExpressionIdAssignerSuite实际读取46–180的缺mapping/重复创建/长度错误、左右分支Attribute/Alias案例，未将后续SQL/DataFrame组合案例视作已验证。[本地聚焦测试](../../modules/query/catalyst/tests/resolution_validator_test.cpp)验证作用域/错误附计划与cause、CTE/Union边界、真实DuckDB比较绑定及失效拒绝、mapping隔离/恢复与Alias身份。未运行JVM套件或完整Resolver/PG查询；不是单次解析入口已接通的证明。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| View、ResolvedInlineTable及view schema显式metadata / logical-nodes + resolver validation | View正式描述已有[合同](#eliminate-view)，single-pass 视图配置/validator 已按[ViewResolver](catalyst-catalog.md#single-pass-view-resolver)接续；[ResolvedInlineTable正式描述与原生求值](#eval-inline-tables)已有，single-pass inline rows Validator/Guard/Resolver 已按[算子解析包](#resolver-operator-dispatch)接续；原生表达式范围仍受现有 binder 限制。源 schema binding 及 AUTO_GENERATED_ALIAS 忽略合同已写入，同包未执行运行验证 |
| Union不同STRUCT字段名的原生类型对齐 / analysis type coercion + logical Union | [UnionResolver](#union-resolver) 已将该形状路由原 native wider/Cast 边界，既有 Union.output 仍拒绝未对齐类型；生产 wider 策略与 native 值组合仍未安装/验收，不靠删除输出校验或静默 Gather 接受 |
| ArraysZip/TimeZoneAwareExpression / expressions + resolver validation | ArraysZip仍缺names描述；[TimeZoneAwareExpression及validator的时区分支](#compute-current-time)已有。当前Cast沿已确定DuckDB语义检查native binding，不臆造JVM逐表达式timezone；完整原生BindingEnvironment仍待闭合 |
| 完整ExpressionIdAssigner/Resolver组合验证 / analysis resolver | 类机制及[UnionResolver](#union-resolver) 的真实叶子/分支 mapping 消费已写入；仍需运行核验选中输出、嵌套分支、名称/metadata及源SQL/DataFrame组合。直接类测试不等于数据帧API支持 |
| 默认Analyzer与QueryExecution / analysis | Runner/Hybrid已按各自合同组合当前节点域；默认Analyzer仍抽象。Runner每次创建validator、执行CleanupAliases及扩展检查。不能把此校验器用作固定点CheckAnalysis替代品或提前发送tracker分析完成事件 |

<a id="cte-scope-registry"></a>
## Resolver 的 CTE 作用域与子节点解析

[CteScope/CteRegistry](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/cte_scope.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolver/cte_scope.cpp)按固定Spark `resolver/CteScope.scala`全文移植。每个WITH作用域分别维护已知定义的有序列表与当前可见名称表；底层定义可遮蔽外层同名定义。查询root初始 `isRoot=true,isOpaque=true`。`resolve_cte_name` 从栈顶向外查找，opaque scope允许本地命中、阻断继续向外；查名不把子scope的名字复制到父scope。

`isRoot`与`isOpaque`职责分开：退出非root child时只按顺序合并known definitions，visible names不向外泄漏；root child保留自己的WithCTE定义集合，不向父层合并。with_new_scope按源finally在正常和异常退出时都pop并合并。C++ scope用shared_ptr保持对象地址稳定；合并可能分配内存，因此显式完成finally并用closed标志避免失败后再次pop，不在unwinding析构器里执行可能抛错的合并。返回值保留，异常传播不把已恢复父scope再次弹出。

[KeyTransformingMap](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/key_transforming_map.hpp)/[IdentifierMap](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/identifier_map.hpp)对应固定同名源码全文：get/put/contains/computeIfAbsent/add/remove都归一key；compute回调收到规范key，仅缺失或存储null时调用，计算得到null不新增映射；get将null变为None，contains仍可区分已存储null。C++以optional表示Java put返回的旧值，以const entries视图提供遍历，不移植Java iterator的原地结构修改API。IdentifierMap按源始终大小写不敏感，不另造case-sensitive模式；当前支持ASCII折叠，非ASCII标识符明确拒绝，Locale.ROOT完整Unicode折叠留在同owner待办。它不是SQL表达式函数，不做DuckDB数据计算。

同一WITH的重名定义由源parser负责拒绝，registry自身保留源覆盖可见名称、追加known列表的行为；PG adapter接线后须保留前端检查，不把registry误写成重复名称检查权威。源Resolver.resolveWith:249–283已核对：它分别进入NameScope、ExpressionIdAssigner mapping和CteRegistry scope；解析definitions后再解析主体，仅在root放置WithCTE。当前已接入非递归owned LP的定义/主体组合，见下文；View和表达式子查询的独立root/opaque入口仍未接，不能由这些组件推导完整WITH SQL解析成功。

[ResolvesOperatorChildren](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolves_operator_children.hpp)保留固定同名trait全文的泛型withResolvedChildren：按原children顺序调用传入resolver，再调用withNewChildren保留节点类别；不在helper里自行创建分支ID映射或插入CTE host。它是原方法的C++模板表达，不是另一套解析调度框架。

证据范围：搜索固定上游测试未发现直接引用CteScope/CteRegistry/IdentifierMap的独立suite；已核读上述源类的遮蔽、合并、表达式子查询与View边界示例，以及固定sql-tests/inputs/cte.sql中View内表优先于顶层CTE的案例。ResolverSuite已读扩展测试入口，未冒称其覆盖CTE registry。本地[catalyst_cte_scope](../../modules/query/catalyst/tests/cte_scope_test.cpp)验证标志独立性、遮蔽/known顺序/visible隔离、异常finally、map缺失/null/覆盖及子节点解析顺序/失败；不运行上游SQL/JVM或真实Resolver查询。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Locale.ROOT完整Unicode标识符折叠 / resolver IdentifierMap | 当前明确拒绝非ASCII名称；补固定Unicode/扩展映射案例，不以ASCII近似放行 |
| 前端同一WITH重复名称检查 / PG adapter + Resolver | registry保持源职责；PG长期LP adapter正式接线前，证明重复名称拒绝与scope边界传递 |
| View与表达式子查询调用点 / analysis resolver | Resolver.resolveWith已消费NameScope/ID mapping/CteRegistry并验证owned LP组合；View和表达式子查询的root/opaque配置入口仍未接，须保留源可见性与收集边界，不把两个标志合并或只靠InlineCTE替代解析 |

### Resolver 的 WITH 定义与引用接线

[Resolver::resolve_with / resolve_relation](../../modules/query/catalyst/src/analysis/resolver/resolver.cpp)已按固定`Resolver.scala:249–283,402–434`接入当前非递归owned LP。按声明顺序，定义分别进入NameScope新scope → ExpressionIdAssigner新mapping（默认非左最分支）→ CteRegistry新scope；解析成功、记录输出并退出这些scope之后，才向当前CTE scope注册CTERelationDef。主体在新的CTE scope内解析，最后检查所有定义/主体输出之间的ExprId冲突；只有isRoot时构造WithCTE，否则返回主体并由registry向上合并known定义。

UnresolvedRelation先按源name查可见CTE，命中则构造SubqueryAlias(name, definition)再走同一个Resolver，沿既有CTERelationDef→CTERelationRef/newInstance路径分配引用输出ID。定义与引用由cte_id关联，不用definition输出ExprId充当reference输出身份；定义本身保留至Optimizer/InlineCTE决定是否内联。普通嵌套WITH的known定义汇入根host，但visible名称不随known列表向外泄漏，内层遮蔽退出后恢复外层可见性。

未命中CTE时现由[metadata provider](catalyst-catalog.md#metadata-provider)查询已预取map；缺provider明确拒绝，bridge miss按源报TABLE_OR_VIEW_NOT_FOUND且不回查。原生metadata lookup仍拒绝，不伪造目录结果或回退旧planner。ViewResolver.withSourceUnresolvedRelation 与 opaque/root CTE、metadata 递归已按[原模块](catalyst-catalog.md#single-pass-view-resolver)接续；生产/native 资格未闭合，不能推导正式 PG SQL 入口完成。原UnresolvedWith.allow_recursion在这段源方法中没有独立处理，本批不据此声明递归解析；自引用未命中时拒绝，UnionLoop/递归CTE机制仍待对应原模块。

异常退出按既有三个scope合同恢复栈；之前已注册的定义不会被整个WITH事务回滚，失败的一次性Resolver必须丢弃。未引用定义也先解析，不能通过省略它们掩盖非法名称/未支持表达式。一个WITH内重名仍属于前端Parser/PG Analyze检查责任，不在此重设计registry规则。

固定源码依据除上述Resolver方法外，已核读CteScope.scala:26–197的遮蔽/known-vs-visible/root/opaque示例，以及`sql/core/.../SQLQuerySuite.scala:571–598`的CTE和内层引用外层案例；这里只借鉴解析合同，不声明该含算术/Union/表读取的SQL已在C++运行。[catalyst_resolver_cte](../../modules/query/catalyst/tests/resolver_cte_test.cpp)构造永久LP，实际组合定义声明顺序、fresh ID、嵌套遮蔽、definition内嵌WITH的known收集与名称隔离、未引用定义保留、前向引用拒绝、非法未引用定义拒绝和失败状态。成功结果交给真实ResolutionValidator及既有InlineCTE，未运行PG/JVM、目录查询、递归CTE、View或表达式子查询执行。

<a id="lateral-alias-registry"></a>
## 横向列别名的注册、依赖层级和引用标记

[LateralColumnAliasRegistry](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/lateral_column_alias_registry.hpp)、[Impl](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/lateral_column_alias_registry_impl.hpp)、[Prohibited](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/lateral_column_alias_prohibited_registry.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolver/lateral_column_alias_registry.cpp)按固定Spark同名三份源码全文移植。它们是NameScope/ExpressionResolver的状态组件，不是表达式计算或独立SQL分析入口。

Impl以IdentifierMap保存同名属性的列表及其dependencyLevel；初始输入属性登记为level 0，每次withNewLcaScope压入新level 0，body成功返回Alias后登记，再finally弹出。getAttribute未命中返回None，多于一个候选时抛AMBIGUOUS_LATERAL_COLUMN_ALIAS/42702（name/n），唯一命中时将当前层更新为 `max(current, referenced + 1)`。完成Alias依层级保持登记顺序，使后续ProjectResolver可分层构造投影；这里只记录依赖，不自行创建Project或物化。按源仅在下一层不存在时追加一层，异常调用顺序不会通过自动填补层级伪装成功。

引用标记与查找分开：getAttribute不自动mark。referencedAliases按源Java HashSet<Attribute>采用完整结构相等，**不能使用仅比较ExprId的AttributeSet**；同ExprId但name/nullable/metadata/qualifier不同的属性不能误认作已标记。标签不参与结构身份。C++hash数值不要求与JVM一致，只要求与结构equals一致。

Prohibited严格按源代码：with_new_lca_scope只执行body；get_attribute、get_alias_dependency_levels、mark_attribute_laterally_referenced、is_attribute_laterally_referenced均抛内部错误。不因源注释中的“Non-getter idempotent”就把mark改成NoOp。C++以const Levels视图提供依赖结果，不暴露Java ArrayList的外部原地修改；回调只表达源call-by-name解析过程。异常恢复只承诺源finally层级栈语义，不引入跨字段事务回滚。

NameScope.scala、NameTarget.scala及其LCA fallback/普通列优先合同现已移植当前属性域，见[名称作用域](#name-scope)；registry仍不能直接当普通名称解析入口。NameScopeSuite实际已读100–207的空scope/重复/大小写及380–444嵌套字段/查找断言；固定测试检索未发现直接引用LateralColumnAliasRegistryImpl的独立suite。已读LateralColumnAliasSuite:736起的Project链式SQL例作为组合行为依据，未运行JVM或声称该SQL已接通。错误依据QueryCompilationErrors.ambiguousLateralColumnAliasError、DataTypeErrorsBase.toSQLId、error-conditions.json；标识符解析与反引号转义复用已有AttributeNameParser/诊断helper。

[本地聚焦测试](../../modules/query/catalyst/tests/lateral_alias_registry_test.cpp)直接覆盖多层/最大依赖、同层登记顺序、重复输入/别名歧义、查找与引用标记分离、结构相等、body失败恢复、嵌套Alias回调及disabled各分支；这些是registry元信息验证，没有C++算术/RNG或DuckDB计算替身。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 名称作用域与真实Resolver组合 / analysis resolver | NameScope/Stack/Target已由真实ExpressionResolver和ProjectResolver组合，选择许可/mark/分层投影已接入受支持LP；metadata/provider入口已在当前节点域接入，ResolverRunner已接当前节点域，Hybrid已接当前节点域，PG未接，不能据此声明SQL接线 |
| Unicode IdentifierMap归一 / resolver identifiers | 继承现有明确拒绝；按Locale.ROOT补完整域及验证，未实现前不声明Unicode LCA名称支持 |
| ProjectResolver/ExpressionResolver / analysis resolver | 合法Alias解析已调用withNewLcaScope并按源mark/构造分层投影，见[真实组合](#single-pass-resolver)；native目录/类型准备与默认Analyzer仍未接，Runner阶段合同已接入，不是自动接受横向别名SQL |
| UnresolvedStar与完整名称解析诊断 / analysis expressions | Star/ResolvedStar描述已有[节点合同](catalyst-expressions.md#star)；UnresolvedStar未定义，现有NameScope.expand_star仍明确拒绝，后续按原expandStar合同实现；建议排序对应函数已移植，不据此声明完整Star/名称诊断完成 |

<a id="name-scope"></a>
## NameScope / NameScopeStack / NameTarget

[NameScope与栈](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/name_scope.hpp)、[NameTarget](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/name_target.hpp)及同名实现按固定Spark `resolver/NameScope.scala`、`NameTarget.scala`全文移植。Scope保留不可变output、fromNormalOutput的AttributeSeq、懒初始化attributesByName/attributeIds与LCA registry；不通过简化字符串查找替代原两阶段候选机制。

多部名称解析先getCandidatesForResolution，只有普通候选为空且调用方允许时才查LCA；LCA候选再次经fromNormalOutput匹配。resolveCandidates继续使用**原普通查找的nestedFields**，不随意改写源字段提取合同。只有结果为单个Alias时拆出child与aliasName；NameTarget同时携带原output供诊断和原lateralAttributeReference供调用者标记。普通列优先于LCA，查询拼写与多部限定名规则由现有AttributeSeq保留。find_attributes_by_name单纯保留所有匹配位置，和候选去重是不同接口；has_attribute_with_id使用完整ExprId（含process identity）。

NameTarget保留0/1/多候选选择，未命中按源UNRESOLVED_COLUMN.WITH/WITHOUT_SUGGESTION（42703），歧义按AMBIGUOUS_REFERENCE（42704）并排序AttributeReference的完整限定名。建议算法在[原StringUtils对应入口](../../modules/query/catalyst/include/lemo/catalyst/util/string_utils.hpp)：按共同qualifier去前缀、保序按Levenshtein距离排序，错误参数最多5项；引用名使用源toSQLId的生成限定名前缀清理及既有反引号/AttributeNameParser规则。C++在诊断内将UTF-8转为UTF-16计算JVM字符单元距离/排序，属于名称诊断，不是SQL值计算、行codec或执行物化。当前使用C++17标准转换能力；不据本地SDK通过承诺未来标准库版本兼容。

NameScopeStack初始空scope，overwrite_top创建新scope（不会修改保留的旧scope引用），with_new_scope正常/异常退出均恢复原栈；每次重建都获得新的懒缓存与LCA状态。C++以shared_ptr表达源对象引用。NameScopeSettings为源SQLConf.resolver及LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED的只读快照，默认比较复用现有AttributeSeq的DuckDB Identifier规则、LCA默认开启；可显式传比较器。完整session/View局部配置与此快照的交接尚未接入，不把固定默认配置当已实现SQLConf。

源disabled registry的约束继续保留：LCA关闭时调用方必须在不允许横向引用的路径传false；若普通候选为空而仍请求LCA，进入Prohibited registry并报错，不静默绕过保护。IdentifierMap上的Unicode限制沿既有owner明确拒绝；不以本批证明任意Unicode标识符都与Spark等价。

固定测试依据：已核读NameScopeSuite的空/重复/大小写100–207、多部名233–262、嵌套字段263起及380–444；NameScopeStackSuite444–527的空栈/overwrite/多层scope。StringUtilsSuite的SPARK-43841混合单部/多部建议案例，QueryCompilationErrors的未解析/歧义构造、DataTypeErrorsBase.toSQLId、AnalysisException默认位置信息及error-conditions.json已实际核对。仅声明这些范围，不声称执行JVM suite。[catalyst_name_scope](../../modules/query/catalyst/tests/name_scope_test.cpp)验证上述主要合同、STRUCT提取与LCA优先/许可、候选诊断、建议排序及栈恢复；未运行真实Resolver或PG SQL。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| UnresolvedStar / analysis expressions | 节点与UnresolvedStarBase尚未定义；NameScope保留expand_star长期接口，当前明确抛UnsupportedAnalysisPath，未以output全展开假装实现。引入后须保留源metadataOutput空、AttributeSeq.resolve、suggested output、cleanupNestedAliasesDuringStructExpansion=true等合同并验证 |
| 完整名称/类型域 / expressions + resolver | MAP/ARRAY字段提取及native binding的剩余范围归已有表达式owner；本批STRUCT元信息验证不代表任意复杂类型已绑定执行，Unicode域仍需按既有IdentifierMap待办补齐 |
| ExpressionResolver / ProjectResolver / ResolverRunner / analysis | 名称结果、Attribute诊断位置、LCA mark/分层投影已在[真实组合](#single-pass-resolver)接入当前节点域；ResolverRunner后处理已接入当前节点域，完整Analyzer/PG仍未接。NameTarget标准错误本身不附解析节点位置，位置由调用者补充，不用组件绿测代替完整SQL分析 |
| Session/View SQLConf交接 / analysis | 构造每个scope前应提供有效查询/局部配置快照；当前View描述和配置隔离尚未接线，不能外推动态View配置正确性 |

<a id="expression-resolution-support"></a>
## ExpressionResolver 共享合同

固定Spark 4.0.1的`analysis/resolver/TreeNodeResolver.scala`、`ExpressionResolutionContext.scala`、`ResolvedProjectList.scala`、`ResolvesExpressionChildren.scala`及`ProducesUnresolvedSubtree.scala`已全文核读并移植对应支撑结构；同时实际核读`ExpressionResolver.scala`全文和`BinaryArithmeticResolver.scala:94–112`的子树消费位置。这些支撑结构不是独立SQL分析入口；真实主体的已接范围及剩余边界见[解析器组合](#single-pass-resolver)。

| 原结构 | C++永久接口 | 合同与必要适配 |
|---|---|---|
| TreeNodeResolver | [tree_node_resolver.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/tree_node_resolver.hpp) | unresolved/resolved树类型化入口；C++使用owned不可变节点引用和虚析构。源SQLConfHelper/QueryErrorsBase是环境及诊断mixin，不在这个trait创建另一份配置或错误权威；查询配置适配仍未接线 |
| ExpressionResolutionContext | [expression_resolution_context.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/expression_resolution_context.hpp) | 默认三个false标志，merge逐项OR且不更改child context；聚合、属性、LCA事实独立，不用resolved代替 |
| ResolvedProjectList | [resolved_project_list.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolved_project_list.hpp) | 有序NamedExpression列表与三个独立结果标志；结构值相等，不是表达式计算或自动聚合改写 |
| ResolvesExpressionChildren | [resolves_expression_children.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolves_expression_children.hpp) | 逐位置按原顺序调用callback，再withNewChildren；保持具体节点类别/参数，不回退原树、不绕过失败 |
| ProducesUnresolvedSubtree | [produces_unresolved_subtree.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/produces_unresolved_subtree.hpp) | body之前标记原children，仅解析替换结果的children，不再次解析替换root；不以resolved标志代替单次消费标签 |
| ExpressionResolver companion tags | [expression_resolver_tags.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/expression_resolver_tags.hpp) | C++ companion存储，Unit适配为std::monostate，保留源标签名single_pass_subtree_boundary/single_pass_is_lca；后续真实ExpressionResolver消费相同存储，不另建第二套标签 |

边界标签由源`ExpressionResolver.tryPopSinglePassSubtreeBoundary`在遇到节点时移除并返回原节点。ProducesUnresolvedSubtree本身没有异常finally清标签：body或后续callback失败直接传播，原树可能保留标记，遵循源一次性Resolver生命周期，不能用失败树重试并宣称安全恢复。这里不新增跨查询共享、执行阶段、物化或运行时回滚机制。

固定源码测试检索覆盖归档`src/test` Scala中的上述五类引用，未找到独立同名suite；已读TimezoneAwareExpressionResolverSuite:29–57的typed resolver测试替身，及ExpressionResolver/BinaryArithmeticResolver实际调用顺序作为合同依据。新增[catalyst_expression_resolution_support](../../modules/query/catalyst/tests/expression_resolution_support_test.cpp)覆盖上下文合并、project结果相等、typed callback/不可变copy、叶子identity、失败传播、替换子树边界及标签消费。该support测试中的消费者是fixture；真实ExpressionResolver现已消费相同标签存储，实际组合证据见下一节。没有运行上游JVM或PG SQL。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Resolver/ExpressionResolver/AliasResolver对象组合 / analysis resolver | Resolver拥有共享NameScopeStack，ExpressionResolver拥有唯一ExpressionIdAssigner，AliasResolver借用二者；叶节点先create_mapping再map_expression。当前literal/attribute/alias和LCA组合已闭合，叶节点负责初始化mapping；不得在表达式侧自动补建。其余节点和native目录仍须继续按源组合，Runner见[完成解析](#resolver-runner) |
| 泛化与专用类型准备 / analysis resolver与DuckDB语义适配 | 已有算术native binder可反映参数转换到永久Cast；现有比较binder要求同类型，尚无任意永久节点的统一原生类型准备入口。按原resolver位置适配DuckDB的overload/cast规则，不机械移入Spark类型选择清单，不把children已解析等同原生绑定完成；未接路径明确拒绝 |
| FunctionResolution/FunctionResolver / analysis与目录适配 | Spark的builtin/temp/V1/V2 lookup职责须逐项对应DuckDB函数目录与PG作用域；现有metadata::CatalogManager不是catalyst::CatalogManager。UnresolvedFunction七字段节点及注册表基础已按[函数注册表合同](#function-registry)移植；SessionCatalog/FunctionResolution元信息分流已按[目录合同](catalyst-catalog.md#function-metadata)接入，[函数解析主链](#resolve-functions)已接普通scalar/aggregate包装和native builder，永久/V2/window等分支及单次FunctionResolver仍未完成；可分批支持函数，不建立简化字符串表冒充整个合同 |
| 子树边界真实消费 / analysis resolver | 真实ExpressionResolver须在上下文push前消费边界，并保留源tags复制及未解析结果拒绝；真实主体已在上下文push前消费，已接源tags复制和未解析结果拒绝；仍须随专用类型resolver接入验证，不能据此声明完整单次分析完成 |

<a id="single-pass-resolver"></a>
## Resolver / ExpressionResolver / AliasResolver / ProjectResolver 组合

[Resolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolver.hpp)、[ExpressionResolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/expression_resolver.hpp)、[AliasResolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/alias_resolver.hpp)、[ProjectResolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/project_resolver.hpp)及同名实现已接入真实对象组合。依据固定Spark4.0.1 `Resolver.scala`、`ExpressionResolver.scala`、`AliasResolver.scala`、`ProjectResolver.scala`全文，不把当前受支持分派范围等同原文件完整功能覆盖。

| 已闭合合同 | 当前行为与边界 |
|---|---|
| 原所有权关系 | Resolver拥有唯一NameScopeStack/CteRegistry，ExpressionResolver拥有唯一ExpressionIdAssigner；AliasResolver与ProjectResolver保存这些真实依赖的Member，不保存父对象回链，不复制名称缓存或身份映射。C++显式owner入口及校验见下文 |
| 一次性解析生命周期 | 表达式先withOrigin/log、消费子树边界、push context、分派、复制tags、merge/pop、拒绝未resolved结果、记录结果；operator tree入口finally恢复parent/context。解析错误不承诺清理所有内部状态，失败Resolver与失败树须丢弃，不作为可重试对象 |
| 叶节点与身份 | LocalRelation/OneRowRelation沿源左最分支保持ID并create_mapping；CTERelationDef生成CTERelationRef，由MultiInstanceRelation.new_instance重建引用并创建新旧映射；UnresolvedWith和CTE命中的UnresolvedRelation已按[上述组合](#cte-scope-registry)接入。extension返回叶节点进入同一处理；其他分支保留源重建/表达式映射路径。不是表达式侧自动create_mapping |
| 命名表达式 | Literal、UnresolvedAttribute、AttributeReference、Alias、UnresolvedAlias已实际分派；NameTarget诊断在attribute调用边界附源位置，已解析属性去除源DataFrame自连接两项metadata后映射并检查scope。UnresolvedAlias经真实AliasResolution；源只匹配Alias/MultiAlias的结果约束保留，不自行扩展不匹配结果 |
| Project与LCA | child/列表在新NameScope内解析；隐式/显式Alias在registry scope内解析/登记，attribute查找显式mark LCA。按依赖级仅为被引用别名构造Project，顶层将被引用Alias换成Attribute；退出child scope后只暴露最终用户输出。isLcaEnabled=false时不触碰禁止registry |
| Project聚合结构 | 保留源hasAggregateExpressions分支、LCA-in-Aggregate拒绝与MISSING_GROUP_BY检查、无grouping的Aggregate构造。但AggregateExpressionResolver未接，普通入口遇聚合仍明确拒绝；该分支目前没有真实聚合解析运行证据 |
| Operator结果检查 | SubqueryAlias沿源copy建立新节点，child不变时也不沿用旧analyzed状态；Project/Filter/SubqueryAlias/Distinct、上述叶节点与extension结果均经missingInput及resolved检查；Filter要求DuckDB BOOLEAN，保留源condition/SQLSTATE与参数。未知operator抛UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE，未知NamedExpression同样结构化拒绝，不gather或回退旧planner；保留plan_id tag |

[ResolverExtension](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolver_extension.hpp)及[DelegatesResolutionToExtensions](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/delegates_resolution_to_extensions.hpp)按固定同名源全文移植，`LogicalPlanResolver`对应`analysis/resolver.scala`的原type alias。每个extension只调用一次，继续检查后续匹配，多个匹配抛AMBIGUOUS_RESOLVER_EXTENSION/XX000并附原位置，不选第一个静默通过。C++以extension.name()/operator.node_name()适配JVM反射诊断名，无业务路由含义；扩展自身负责调用传入的typed resolver解析引入的子树，不在delegate helper私自添加新遍历阶段。

[PlanLogger](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/plan_logger.hpp)按源四个事件入口、plan/expression独立级别及延迟render接入query settings/sink，不引入JVM Logging/MDC；配对树已按源sideBySide逐行输出差异标记、补齐短侧并对齐；当前宽度按UTF-8字节，源JVM按UTF-16单元，非ASCII展示对齐仍属非阻塞待办。SQLConf和日志级别由查询快照提供，session/View局部配置尚未接线。`ExplicitlyUnsupportedResolverFeature`保留独立控制流异常类别；仅使用源明确允许的MultiAlias等拒绝分支，不能把所有缺口转换成该异常以取得未来Hybrid fallback资格。

**目录与原生语义的明确限制：** [CatalogManager/LookupCatalog](catalyst-catalog.md)已有目录身份与namespace骨架，`FunctionResolution`的metadata组件已有[目录合同](catalyst-catalog.md#function-metadata)，此Resolver仍只有typed引用，Resolver已构造名称展开用RelationResolution及MetadataResolver，并接[bridge provider](catalyst-catalog.md#metadata-provider)；实际native关系lookup仍明确拒绝，FunctionResolution尚未构造。无catalog fixture仍拒绝metadata入口；非空catalog可经bridge元信息或无关系计划进入lookup_metadata_and_resolve，这不是生产PG入口，也不代表完整目录解析已完成。FunctionResolution的typed句柄当前为空且不消费，接入真实函数分派前必须构造有效对象，不能用空句柄成功处理函数。泛化表达式已按[类型/时区流程](#single-pass-expression-type-flow)接真实 helper 与 native binder；默认 transformation 策略或对应 binder 缺失仍明确拒绝，不按 resolved 直接透传；Limit 的原生求值/校验已按[LimitExpressionResolver](#resolver-operator-dispatch)接续，缺 native evaluator 仍明确拒绝。类型、函数、计算、常量求值与spill仍由DuckDB负责，未引入C++求值或中间物化。

固定Spark `AliasResolver.scala` 的构造参数为 `expressionResolver`，`resolve`/`handleResolvedAlias`通过该对象解析child并访问其唯一ExpressionIdAssigner；`ProjectResolver.scala` 的构造参数为 `operatorResolver`/`expressionResolver`，从前者取得NameScopeStack并解析child，再由后者解析project list。C++为避免在GC消费构造中保存尚未发布的父对象，采用 `TreeNodeResolver<Unresolved, Resolved, Owner>` 的显式 `resolve(ownerBorrow, nodeBorrow)`；默认 `Owner=void` 仍只有原单参数入口。Alias的resolved入口同样显式传当前ExpressionResolver。helper在调用开头先以受检Member转换验证owner所属heap，再以实际对象身份核对Alias的scope/assigner或Project的scope/expression resolver；Project同时核对LCA配置。Resolver与ExpressionResolver的private prepare分别建立唯一scope与assigner，不接受外部替换该身份权威。这里没有新的调度入口、数值owner标识或长期Borrow回链。`catalyst_resolver_composition`保留原组合断言，并增加另一个Resolver、同scope但不同assigner的ExpressionResolver及resolved Alias入口的foreign-owner拒绝断言，校验拒绝发生在scope/context mutation前。全图迁移源码与夹具尚待集中构建和执行；这些静态实现不代表生产解析范围已扩大。

固定测试依据已核读`ResolverSuite.scala`全文的单extension/未命中/歧义与单次调用，`ExpressionIdAssignerSuite.scala:413–464,590–617`的多层Project、重复Alias ID、查询拼写/metadata，以及ProjectResolver源码的LCA依赖级案例。新增[catalyst_resolver_composition](../../modules/query/catalyst/tests/resolver_composition_test.cpp)实际组合Resolver→ProjectResolver→ExpressionResolver→AliasResolver，覆盖nested Project、SubqueryAlias新实例/analyzed重置、自连接metadata清理、同Alias跨层重映射、LCA链/禁用、隐式literal命名、NameTarget错误位置、scope/origin失败恢复、缺mapping拒绝、真实子树边界消费、未绑定generic拒绝、Lambda控制流拒绝、扩展匹配/歧义/缺失输入保护及独立日志级别，并将可接受结果交给真实ResolutionValidator。未运行JVM、PG SQL、完整Analyzer/ResolverRunner、函数/聚合/类型准备或Task执行。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| MetadataResolver/BridgedRelationMetadataProvider、RelationResolution与FunctionResolution / analysis与目录适配 | metadata入口/预遍历/bridge身份与持续性已按源接入；native table/temp-view/time-travel和完整FunctionResolution/永久函数目录仍拒绝或未接入，继续接受控PG/DuckDB目录，不以测试fixture的None替代真实查询。全局规划仍只有新框架，不能为接线调用旧整体DuckDB planner |
| 其余operator resolver与配置 / analysis resolver | UnresolvedWith、UnresolvedRelation的CTE命中及已预取metadata/bridge命中路径已接入；View 已按[原模块](catalyst-catalog.md#single-pass-view-resolver)接续，Union 已按[原模块](#union-resolver)写入；inline table、subquery 列别名和 Local/GlobalLimit 已按[算子解析包](#resolver-operator-dispatch)接续；真实 native 关系 lookup 和专用表达式解析仍未完成；补原职责与scope/mapping/config调用，再验证合法/拒绝路径，不能从节点已定义推导解析已支持 |
| 专用表达式resolver与原生类型准备 / analysis及DuckDB适配 | TimeZone 与 TypeCoercionResolver 已按[类型/时区流程](#single-pass-expression-type-flow)接入，native Cast/CreateNamedStruct binder 已写入；[UnaryMinus/Conditional 专用分派](#single-pass-specialized-type-resolvers)已写入；BinaryArithmetic/Predicate/Function/Aggregate/UpCast 等专用分派和默认 transformation/native 策略仍待接，缺失处明确拒绝；按源相同位置与顺序调用DuckDB并回写永久Cast/绑定事实，未支持重载/类型分支登记而不吞错误 |
| Star/View-column及诊断 / analysis expressions | Star/ResolvedStar描述已有[节点合同](catalyst-expressions.md#star)，UnresolvedStar/Base 已有永久节点，NameScope.expand_star 已按[Star 消费包](#resolve-references-star)接入；View-column 与 single-pass Guard/ExpressionResolver 已按[ViewResolver](catalyst-catalog.md#single-pass-view-resolver)接续；Star 的 Project 专用展开和 outside-Project 控制流异常已按[算子解析包](#resolver-operator-dispatch)写入，不能据源码接线称已放行 SQL。已有UnresolvedNamedLambdaVariable按源抛ExplicitlyUnsupportedResolverFeature，不把其他未知NamedExpression归入Hybrid可回退类 |
| ResolverRunner/Hybrid/默认Analyzer / analysis | owned LP、metadata与[ResolverRunner](#resolver-runner)的context/独立validator/CleanupAliases/extended checks已组合；Hybrid已接当前节点域；native元信息/函数类型、默认Analyzer及PG仍未接。不声明已经生产切换 |
| PlanLogger非ASCII展示宽度 / analysis诊断 | ASCII逐行差异与对齐已实现；源JVM为UTF-16单元宽度，当前按UTF-8字节。后续统一元信息字宽并补非ASCII展示验证，不影响本批名称/身份合同 |

<a id="single-pass-expression-type-flow"></a>
## single-pass 类型转换与时区解析流程

ExpressionResolver 保持专用分派优先级：现有 BinaryArithmetic、Predicate 在专用 helper 尚未迁移时明确拒绝；UnaryMinus/ConditionalExpression 已由[专用 helper](#single-pass-specialized-type-resolvers)接续，RuntimeReplaceable 先走带类型转换的通用路径；不会因为未来同时实现时区接口而跳过原专用职责。尚无永久节点的 TimeAdd/GetTimeField/MakeTimestamp 等源分支仍不宣称覆盖。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 TimezoneAwareExpressionResolver.scala 与 TypeCoercionResolver.scala 全文机制已写入[时区声明](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/timezone_aware_expression_resolver.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolver/timezone_aware_expression_resolver.cpp)和[类型声明](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/type_coercion_resolver.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolver/type_coercion_resolver.cpp)，由同一个 ExpressionResolver 持有。通用表达式沿原 with_resolved_children→TypeCoercionResolver→native binding；CreateNamedStruct 沿固定源的 generic 路径，只解析 children 再绑定；Cast/TimeZoneAwareExpression 沿时区专用分派。最终仍由原 preserve_tags、expression context merge、resolved 检查及 plan logger 处理，不重建父 resolver/assigner/scope。

TimezoneAwareExpressionResolver.resolve 先解析 child，再获取实际会话时区；已有 timeZoneId 的真正 TimeZoneAwareExpression 保原字段，缺失才 with_time_zone。with_resolved_timezone_copy_tags 在改变节点后明确复制原 tags；with_resolved_timezone 路径不自行复制 tags，留给转换节点的原构造合同。原 USER_SPECIFIED_CAST 等标记沿前者保留。C++ 用既有显式 ownerBorrow resolve(owner,expression) 交接原 ExpressionResolver，调用前验证 helper 身份和 heap，prepare 不保存尚未发布父对象回链。普通 with_resolved_timezone 方法不重新解析 children。

TypeCoercionResolver 保**整个有序序列执行完，再把整个序列执行第二遍**，不变成每条规则连续执行两次或一个无界 fixed point。自定义 nonempty transformations 完整替代默认表；空自定义表按创建时 ANSI 快照选择默认源顺序。普通默认表有18个位置（含 BooleanEquality、末尾 StringLiteral），ANSI 有17个位置（不含上述两个、末尾 GetDateField），全部固定源位置由 default_order 显式登记。Kind 对应源 transformation 身份，实际类型策略由 query-owned typed ApplyDefault(kind,expression,ansi) 消费；自定义及默认 provider 都用 PlanningClosure/FieldCodec/Trace，transform 返回 null 或 foreign heap 明确失败。当前 native 工厂没有安装完整默认 ApplyDefault；需要该路径时明确 UnsupportedAnalysisPath，未放置空规则或伪造默认转换成功。

每遍转换前保存 old children，转换后按固定源 zip 与旧位置比较；仅 new child 是 Cast 且与 old child **对象身份不同**时，调用 with_resolved_timezone(new,session_zone)。结构相等的新实例仍须走此步骤；同一实例即使未填时区，也不重复处理。保源 zip 的截短行为，最终仍由实际节点 with_new_children 维护其 arity 合同，不新增全树递归、对子节点再次完整 resolve 或将所有已有 Cast 一起重绑。这样新增 Cast 的环境准备留在原调用点，不污染 USER_SPECIFIED_CAST 来源。

**DuckDB Cast 适配：** 当前永久 Cast 已采用既定 native 模型，时区由真实连接环境承担。专用 BindNativeCast(cast,zone) 复用 CatalystExpressionCompiler.bind_cast 的 type-only reference probe；先以现有 ClientContext setting API 核对真实 native TimeZone 与所请求 SQLConf zone **字符串精确相等**，不一致/缺失明确拒绝。不虚构 UTC、不修改连接时区、不添加 JVM 转换字段。此处 alias zone 的等价归一化、captured View 服务及更广环境冻结仍未资格。Native with_native_binding 自身保持已有 tags 行为；helper 的 copy-tags/no-explicit-copy-tags 两入口仍分开。返回节点必须保原 child、目标 AnnotatedType、CastMode 和有效原生绑定，并经过当前 owner 校验。

原 generic native binder 新增 typed recipe，绑定结果须为同一具体节点类型，保持每个已解析 child；类型转换在其前发生，binder 只负责绑定事实。native 工厂当前只给 CreateNamedStruct 复用 bind_named_struct：field-name 常量与值类型探针仍由已有 compiler/原 DuckDB 承担，实际数据行不在 resolver 求值。其它未资格节点明确拒绝。只有传入完整真实 transformations/default provider 后，通用类型流程才能运行；binder 不以 check_input_data_types/resolved 或无类型变化替代原生事实。

依赖沿原 ResolverSettings 的 ExpressionTypeSettings 传入，包含 zone、native Cast、custom/default transformations、native expression binder 和 ANSI；设置由 FieldCodec 存储，协作者由 Member/Trace 持有，consume 构造 noexcept。native 工厂传真实 query ANSI，zone 沿原活动 SQLConf 取值，Cast/binder 捕获原 NativePlanningConnection 租约。没有新增 Connection、求值器、规则批次、全局配置堆栈或状态恢复权威。

源码实际读：固定两个 resolver 全文、ExpressionResolver 的相应分派与 generic 两方法、Cast 的 tags/source timezone角色、当前 Cast.with_native_binding 与 compiler.bind_cast/bind_named_struct，以及 native_current_time.cpp 使用同一 ClientContext setting API 的既有边界。固定 TimezoneAwareExpressionResolverSuite 全文的 child 替换/USER_SPECIFIED_CAST 保留，以及 TypeCoercionResolverSuite 全文的新增 child Cast/未变化 child 身份场景只作源码依据；均未执行。没有独立验证任意 source timezone descriptor、默认18/17个转换的真实 native 策略或 PG/多 Worker/Oracle 组合。**本包没有编译、测试、新增/修改测试或独立 review**；核心 helper 调用/状态流程已写入，默认 transformations、其他专用表达式 resolver/native binding、captured 配置资格和正式入口仍在原范围内待续。

<a id="single-pass-specialized-type-resolvers"></a>
## UnaryMinusResolver 与 ConditionalExpressionResolver

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [UnaryMinusResolver.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/resolver/UnaryMinusResolver.scala) 和 [ConditionalExpressionResolver.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/resolver/ConditionalExpressionResolver.scala) 全文控制流程已分别写入 [unary 声明](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/unary_minus_resolver.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolver/unary_minus_resolver.cpp)和 [conditional 声明](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/conditional_expression_resolver.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolver/conditional_expression_resolver.cpp)。原 ExpressionResolver 创建并持有二者，分别在固定源 UnaryMinus 与 ConditionalExpression 位置分派；If、CaseWhen、Coalesce 沿既有 ConditionalExpression 基类进入。父 resolver 的 scope、ExprId、context、tags 和 logger 仍是原实例，不重新构建。

两个 helper 都先用原 ExpressionResolver.resolve 按原 children 顺序解析，再调用**自己持有的 TypeCoercionResolver**。UnaryMinus 的源列表为 Implicit→DateTimeOperations；Conditional 的源列表为 CaseWhen→FunctionArgument→If。ANSI 和非 ANSI 列表顺序相同，实际 transformation 身份由创建时捕获的 ANSI 值交给原 typed ApplyDefault(kind,expression,ansi) 选择；不得替换成通用18/17列表。TypeCoercionResolver.select_transformations 将固定位置编成 closed PlanningClosure，每个 closure 的 provider、Kind、ANSI 都有 FieldCodec/Trace，整序列两遍及新增 child Cast 的时区处理仍完全由[原 TypeCoercionResolver](#single-pass-expression-type-flow)负责。ExpressionTypeSettings.transformations 只覆盖通用表达式路径，不覆盖这两个源专用列表。

C++ 适配沿已有显式 ownerBorrow 调用，执行前核对 helper 属于该父 ExpressionResolver 及同一 heap；prepare 只保存 TypeCoercionResolver Member，不捕获尚未发布的父对象。返回后在父 resolver 的既有 native binder 入口形成绑定事实，仍保其节点类型和已解析 children 合同；不是另造 C++ 计算或在 helper 中执行数据。源 helper 自身不增加通用 binder、额外求值或类型检查批次。

**当前交付边界：** 两个 helper 的源职责、专用列表、ANSI 选择、实例关系和父级接线已写入。native 工厂尚未安装真实 ApplyDefault，也尚未安装这两个节点族的 bind_expression；缺 provider 在第一条专用转换明确 UnsupportedAnalysisPath，缺 binder 在原 binder 入口明确拒绝，不能仅凭 children resolved 放行。已有 native implicit/conditional/arithmetic 服务只作为下一批完整策略装配的依赖，不宣称本批已经接入或任意 SQL 可执行。默认 provider 与 native 资格保留为独立待办，不以固定点 Analyzer、空 transformation 或 Generic fallback 代替源专用机制。

源码实际读取包括上述两个 resolver 全文，既有 TypeCoercionResolver/TimezoneAwareExpressionResolver/ExpressionResolver、ConditionalExpression/Coalesce 继承、native Cast/UnaryArithmetic/Conditional compiler 边界。固定 catalyst resolver 测试目录没有同名专用 suite（只列目录确认，不声称上游没有相关覆盖）；TypeCoercionSuite.scala 与 AnsiTypeCoercionSuite.scala 的 If/CaseWhen 相关片段、当前 resolver_composition_test.cpp 的 Coalesce 缺 native 服务拒绝片段只作源码依据。Unary 专用测试覆盖尚未全面追踪。**未编译、运行测试、修改测试或发起独立 review；未证明真实 PG/多 Worker/native 执行。**

<a id="union-resolver"></a>
## UnionResolver：分支身份、两层去重与类型合并

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 UnionResolver.scala 全文已翻译到[声明](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/union_resolver.hpp)和[实现](../../modules/query/catalyst/src/analysis/resolver/union_resolver.cpp)，并由原 Resolver 创建/持有和 Union typed 分派调用。完整顺序为 old output/old child outputs（仅输入已 resolved）→各分支新 NameScope 和原 ExpressionIdAssigner 新 mapping→projection-based 去重→individual-output 去重→按需类型检查/转换→跨分支 ID 冲突断言→Union.merge_child_outputs/overwrite_top→外层 create_mapping(new,old)→复制原 Union。不是调用 fixed-point ResolveUnion 或 WidenSetOperationTypes 来代替此 single-pass 模块。

每个 child 严格按声明顺序由同一个 Resolver 解析；只有第0个 child 将 leftmost=true 传入原 mapping 栈，该标志仍与外层 leftmost 合取，不能把嵌套右支变成全局左最分支。作用域与 mapping 正常/异常退出都沿既有 RAII 恢复。合并后才创建外层 mapping，保部分 resolved DataFrame 子树的旧输出位置映射和原 ExprId/process identity；不新增另一份 ID 分配器、引用表或候选缓存。

projection-based compatibility 去重只在 old child outputs 存在时运行；对 **解析后的 LeafNode 跳过且不登记其 old IDs**。其余 child 按源 exists 顺序检查老身份冲突，不用已被 assigner 重分配的新身份判断。冲突时为该分支全部输出放 Alias/Project，不将该分支 old IDs 加入共享集合；无冲突才登记该分支 old IDs。源这个看似冗余的投影层用于保持 fixed-point 计划形状，不能因为 native ID 已唯一就删除。

individual-output 去重在每个 child 内单独登记 seen ExprId；首个保原 Attribute，后续相同身份创建新 Alias，并把该属性原 metadata 加 `__is_duplicate = null`。这是名字解析候选抑制标记，不是 SQL NULL 结果或跨支去重。只有本支确实有重复时才创建 Project；保分支/列顺序和新输出身份。这样 `a,a UNION a,b` 的第二列不会在后续 distinct/grouping 中被身份折叠；没有在此实现集合行去重或引入执行算子。

类型 widening 保源“按 child 顺序 fold、每 child 从左到右逐列 pairwise”的调用关系，不将所有输入一次性集合合并或只看第一对。列数不等先抛源 NUM_COLUMNS_MISMATCH/42826；需要 widening 但无 native provider 为 UnsupportedAnalysisPath，不能伪装类型不兼容；provider 返回 nullopt 才是 INCOMPATIBLE_COLUMN_TYPE/42825，真实绑定异常原样传播。目标类型必须 complete。转换只给严格 AnnotatedType 不等的输出创建原 CastSupport.native Cast→Alias→Project，完全相同者保原 Attribute/identity；类型/表达式值由 DuckDB 绑定和执行，helper 不计算或引入 SQL 字符串 planner。

**必要 native 适配：** 源 needToCoerceChildOutputs 使用 equalsStructurally(ignoreNullability=true)。DuckDB LogicalType 不存 nested nullable/metadata，原注解合并继续由已有 Union.merge_child_outputs/union_annotations 承担；native 类型完全相同的输入跳过 widening。DuckDB STRUCT 的字段名属于实际 native 类型，而既有 Union merge 要求类型精确对齐，因此 differing STRUCT field names 也走显式 wider/Cast 边界，不沿源的“仅结构相同”直接送给严格 merge。不删除或放宽 merge 校验，不自行生成一套 C++ type lattice；未安装对应 provider 时该域明确未资格。类型名诊断使用原 DuckDB ToString，完整 Spark 类型名/注解文字仍是外围映射待办。

**配置及 C++ 存储：** 原 ResolverSettings 增加 typed `union_wider_type(left,right,ansi)`、原 CastFactory 和 `union_ansi_enabled`（组件默认沿 Spark4 ANSI=true），由 FieldCodec/PlanningFields 存储/Trace。ANSI 与源 private val typeCoercion 一样在创建 helper 时固定，不在每对类型合并时重选；native Analyzer 工厂从真实 query SQLConf 传入该值，并复用原 services.cast。构造纯 Resolver 不新增 SQLConf 全局 runtime 访问要求。Query-owned wider provider 可以区分 ANSI/普通策略，生产 read profile 本来排除 mixed-type，当前没有虚构完整 native wider 策略。helper 沿 Project/View 的显式 ownerBorrow 调用，真正执行前核对自身、scope、ExpressionResolver、assigner 的原对象身份；不在 prepare 保存未发布父对象回链。长期只有原 Member/Closure/native bool，所有 children/outputs/old outputs 是当前帧借用，consume 构造 noexcept。

错误沿原 QueryCompilationErrors 两工厂，保 source ordinalNumber（0=first、1=second、2=third）的格式和 UnionResolver **实际传参**：numColumnsMismatch 是 childIndex+1；incompatible 的 columnIndex 不增、table 为源两次增量 childIndex+2。这里不根据诊断“应该是第几列/分支”擅自修正固定源下标约定。保 operator/type/hint/原 Union origin 与 SQLSTATE；错误声明和工厂存在不作为运行诊断已验证的证据。

**保留边界与证据：** 原 Guard 已允许 positional Union，并保持 byName/allowMissingCol=false；direct helper 对这两种不合格形状也明确拒绝，不把它们按位置解释。单 child 最终仍由原 resolved/Validator 域约束；不是移植整个 set operation 家族。真实 PG、默认 Hybrid 开关、single-pass inline/limit 已由[算子解析包](#resolver-operator-dispatch)接续，函数/类型 resolver、生产 mixed-type/STRUCT 对齐 provider 和 Worker 执行均未由此开放。读取固定 UnionResolver.scala 全文、原 Resolver 构造/分派、QueryCompilationErrors:4298–4338 与 QueryErrorsBase.ordinalNumber 及对应错误资源；固定 DataFrameSetOperationsSuite 的多支 UNION ALL、distinct 嵌套、unionByName 类型与列数错误只作源合同参照，不能当 positional single-pass 已验收。未定位同名 UnionResolverSuite（固定树无该文件），不把404当测试结果；现有 resolution_validator_test.cpp:79–93 的跨支冲突/单支/arity/STRUCT 对齐断言与 ExpressionIdAssigner 原实现已读取。**本包没有编译、测试、新增/修改测试或独立 review**；只记录源码及调用接线，不宣称 native wider 或正式 SQL 已跑通。

<a id="resolver-operator-dispatch"></a>
## Resolver 算子解析：inline table、列别名、Limit 与 Project Star

本包继续固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 Resolver.scala 算子层，补写原 resolveSubqueryColumnAliases、resolveGlobalLimit/resolveLocalLimit、resolveInlineTable/ResolvedInlineTable 叶子分派及 handleUnmatchedOperator；连同完整 [LimitExpressionResolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/limit_expression_resolver.hpp) / [实现](../../modules/query/catalyst/src/analysis/resolver/limit_expression_resolver.cpp)、原 ExpressionResolver 的 Project Star/Limit 调用及 Guard/Validator 配套推进。没有另建 analyzer 批次、fallback planner、目录或运行状态权威，也不称完整 ExpressionResolver 已移植。

列别名先用原 Resolver 解析 child，从当前 NameScope 输出严格核对 names 数量，数量不符沿原 ASSIGNMENT_ARITY_MISMATCH 工厂/源 origin 报错；随后逐位置 Alias→同一个 ExpressionIdAssigner.map_expression→overwrite_top→Project。保 alias 的新身份和左右分支映射，不复用 child attribute 仅改文字，也不新建 scope/assigner。生成的 Project 继续交原 ResolutionValidator 校验。

GlobalLimit/LocalLimit 保 child→limit expression 的解析顺序，父算子仍传入同一个 ExpressionResolver expression context。resolve_limit_expression 消费真正解析后的表达式，再交原 LimitExpressionResolver；不会校验后丢弃返回值或把所有 bound expression 当可执行。helper 保 foldable→INTEGER→恰好一次 native evaluation→非 NULL→非负四道源校验，0 合法，返回原 expression pointer 而非新 Literal。错误保 INVALID_LIMIT_LIKE_EXPRESSION 的 IS_UNFOLDABLE/DATA_TYPE/IS_NULL/IS_NEGATIVE、42K0E、name=limit、expr、必要 dataType/v 和 expression.origin。字符串、BIGINT、非 foldable 在 evaluator 触碰前拒绝；evaluator 未配置、无结果、类型失配与真实求值异常分别沿既有 native capability/内部错误/原异常传播，不能改成普通负值或类型不支持。ConstantEvaluation 与 CheckAnalysis 共用，只借 native DuckDB 求值，不增加 C++ eval 或缓存。

inline table 沿源逐行/逐格调用 resolve_expression_tree_in_operator(expression,original_table)，保原 operator/row origin。全部表达式解析后重建原 UnresolvedInlineTable，调用**已有** EvaluateUnresolvedInlineTable.evaluate_unresolved_inline_table，再递归交同一个 Resolver 消费 LocalRelation 或 ResolvedInlineTable；二者都走原 handle_leaf_operator，右支/复用分支的输出仍由唯一 ExpressionIdAssigner 重新映射。维度、evaluable、common type、Cast、CURRENT_LIKE 延后及物化仍归[既有 owner](#resolve-inline-tables)/[原生求值](#eval-inline-tables)，不在 Resolver 复制规则或逐行计算。

ResolverSettings 新增调用期 recipe `limit_evaluator` 与 managed `inline_tables` helper，用 FieldCodec/Member/Trace 存储。native Analyzer 工厂复用原 check_analysis.constant_evaluator，并用同一个 query NativePlanningConnection 构造已有 NativeInlineTableEvaluator 及 EvaluateUnresolvedInlineTable。它们不是新 Connection、数据行 codec 或物化发布权威；helper 构造不执行值计算。不改变 fixed-point 的 inline 服务装配或默认 Hybrid 开关，native read verifier 仍保原输入域。

Project 顶层 **UnresolvedStar** 在 resolve_project_list 里直接由原 NameScope.expand_star 展开为有序 NamedExpression 列表；沿固定源不把展开项重送通用解析、不单独 merge `hasAttribute` context 或强制 remap ExprId。其他元素仍逐个解析/merge 原 context。非 Project 顶层位置的 UnresolvedStar 精确抛源 ExplicitlyUnsupportedResolverFeature("Star outside of Project list")，不把其他未知 NamedExpression 归类为可回退。resolve_star 保 star.origin。

Guard 新增 UnresolvedSubqueryColumnAliases 的 child 递归、Unresolved/ResolvedInlineTable 的完整 row expression 递归及 UnresolvedStar 源 leaf 分支。Guard 的配置/变量门禁与其它未知形状仍保留。Validator 对 ResolvedInlineTable 先遍历 rows 调用原 ExpressionResolutionValidator，再沿 handle_operator_output 核验 AttributeReference 与作用域；Limit/生成 Project 沿原 Validator 分支，无伪造 validator shortcut。Source-only Guard 通过不证明实际 native 类型/函数可解析。

未知算子仍先尝试原扩展委派；无扩展时，只对固定源 allowlist 中已存在的 **具体 DataSourceV2Relation 类型**抛 ExplicitlyUnsupportedResolverFeature，保 Hybrid 原控制流。没有按 node_name 字符串/NamedRelation 基类/任意失败分类；其余未知算子仍为 UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE。固定源另外两个 StreamingRelation 节点当前未定义，尚未宣称其 allowlist 已迁移。类型/函数服务缺失和真实目录/绑定错误不因此变成 fallback 资格。

**证据与未闭合范围：** 实读固定 Resolver.scala 的上述全部函数/分派、ExpressionResolver.resolveProjectList/resolveLimitExpression/resolveStar/resolveNamedExpression、LimitExpressionResolver.scala 全文、ResolverGuard 对应形状、ResolutionValidator.validateInlineTable、ExplicitlyUnsupportedResolverFeature.scala 全部 allowlist 及 EvaluateUnresolvedInlineTable 的实代码。固定 LimitExpressionResolverSuite 的 valid/foldable/type/null/negative 源案例全文已读；本地 Guard 的 nested Limit/未知 child/非 native shape 断言和旧 inline helper 合同仅作源码参照，未执行。native generic/专用 Cast、算术/函数表达式解析仍未补齐，因此本包不声明任意 Limit 计算式、CURRENT_LIKE 或 VALUES SQL 可执行；inline 类型归一化差异、captured View native 服务资格、目录生产入口和真实 PG/Worker/Oracle 组合仍留原 owner。**没有编译、测试、测试修改或独立 review**；完整 Resolver/Analyzer 及 LP→EP 主干仍移植中。

<a id="resolver-runner"></a>
## ResolverRunner 完成解析的阶段合同

[ResolverRunner](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolver_runner.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolver/resolver_runner.cpp)按固定Spark4.0.1 `analysis/resolver/ResolverRunner.scala`全文移植。源码中的resolutionPostProcess匿名RuleExecutor用C++私有PostProcessing类表达；仍只有源`Post-process / Once / CleanupAliases`批次，不自行替换为直接调用cleanup helper或增加规则。

| 顺序与职责 | 当前合同 |
|---|---|
| 新AnalysisContext | 整个resolve包在既有with_new_analysis_context内，成功/异常均恢复原context引用。沿源reset保留已跟踪的bridge引用，但不把显式bridge参数写成新的全局context；普通outerPlan/relation cache等按reset建立新状态 |
| 调用原Resolver | 使用构造时传入的同一个一次性Resolver，先lookup_metadata_and_resolve；bridge参数原样传入。Runner不自行创建另一个Resolver/ExprIdAssigner，不负责把同一Resolver重置成可跨查询复用对象；调用方必须按源one-shot责任构造 |
| 可选独立校验 | ANALYZER_SINGLE_PASS_RESOLVER_VALIDATION_ENABLED源默认true已核对SQLConf.scala；每次启用时创建新的真实ResolutionValidator并验证原resolvedPlan。失败直接传播，不进入后处理/扩展检查，不捕获改成优化不适用 |
| 必须后处理 | 真实RuleExecutor执行一次CleanupAliases批次，消费既有指标、Tracker、日志和Once合同；即使关闭可选validator也必须执行，不因此接受未完成的metadata解析 |
| 最后扩展检查 | 按传入顺序对同一个post-processed计划调用extended checks；失败停止后续检查并传播。成功返回该计划，不调用set_analyzed、不提前发布Tracker analyzed事件，不替代CheckAnalysis/Hybrid/QueryExecution |

ResolverRunnerSettings为源SQLConf/RuleExecutor配置的查询适配，保留validation默认true；日志及规则测试配置复用既有RuleExecutorSettings，不建立另一个规则系统。更改该配置的适配与完整View动态SQLConf仍待真实会话接线，不据静态快照外推所有配置组合。

实际核读源ViewResolverSuite.scala:162–170的Runner入口组合，以及ResolutionValidator.validatePlan/wrapErrors和QueryCompilationErrors.resolutionValidationError：validator异常是附plan的ExtendedAnalysisException/INTERNAL_ERROR，不能误报为普通CatalystInternalError。没有运行JVM View suite，也没有因此声明本地View解析完成。

新增[catalyst_resolver_runner](../../modules/query/catalyst/tests/resolver_runner_test.cpp)用真实Resolver、bridge元信息、ResolutionValidator和CleanupAliases验证嵌套Alias清理/有序检查/不标记analyzed、context/cache隔离与tracked bridge保留、validator失败阻止后处理、可选validator关闭仍保留cleanup及检查、metadata失败和extended check失败的恢复。测试中Repartition由明确的extension fixture原样返回，用于触发validator未支持算子的保护与配置分支；不表示普通Resolver或生产SQL已支持该operator。未验证默认Analyzer、Hybrid、PG SQL、完整View/native关系查询或Task执行。

| 剩余主干 / 所属模块 | 完成条件 |
|---|---|
| HybridAnalyzer/ResolverGuard与默认Analyzer / analysis | Guard已按下节接当前节点形状域；[Hybrid](#hybrid-analyzer)已接单双路选择、bridge恢复与比较、失败分类和Tracker顺序；默认Analyzer实际目录发布与完整配置装配仍待接。Runner只是完成单次解析结果处理，不把validator或post-processing当完整Analyzer批次/CheckAnalysis |
| native关系/函数/类型与PG入口 / analysis及DuckDB、PG适配 | metadata、表达式resolver和目录owner的明确拒绝仍有效；Runner不会修复未绑定计划或吞掉失败。接真实能力后验证整个入口，不以fixture结果代替生产来源 |
| 查询/View配置与一次性对象生命周期 / analysis | Resolver由调用方按查询创建；Runner不支持用已有mapping的Resolver再次分析新查询。View 递归已按[ViewResolver](catalyst-catalog.md#single-pass-view-resolver)保同一实例及 opaque CTE/context/config 恢复；生产配置资格未闭合，不能据 Runner 入口推导已验收，也不能靠重建 resolver 丢掉 scope/bridge |

## 执行及失败合同

每条规则先 apply、计时并判定结构是否变化。有效改写先累计有效指标、输出日志，再运行 full 或 lightweight 校验；通过后再累计总调用并通知查询 Tracker。规则本身异常不计成功调用、不继续批次；校验失败保留已经产生的有效指标，不登记为一次完整成功调用。这与上游顺序一致，不在外层吞掉错误重跑旧链。

初始输入只接受 full 校验。之后 full 启用时替代 lightweight；仅结构相等的输出跳过逐规则校验，即使返回了另一实例。两个校验都关闭也不允许空计划指针进入后续规则。校验错误保留上游 error class 与 rule/batch/reason 等结构字段；异常类型适配为 C++ runtime_error 派生类，PG 公共错误映射尚未接入。

每一轮后先增加轮次、检查最大迭代数，再判断结构固定点。因此最后允许的一轮恰好收敛，仍可能先触发上限。最大次数为 1 时，按上游不报告“多轮超限”；FixedPoint(1) 只执行一轮，不作 Once 幂等检查。Once 在 testing 且批次未排除时，将全部规则再跑一遍检查幂等，检查过程不加入正式运行指标/Tracker。超过多轮上限时 testing 或 errorOnExceed 抛错，否则告警并返回最后计划。

QueryPlanningTracker 仍假设单线程规划，不把共享 Tracker 的并发修改变成新的支持承诺；TLS 只传递其非拥有引用，scope 生命周期内调用者保证实例存活。全局 metering 使用互斥锁替代 Guava AtomicLongMap，支持不同规划线程累计；一次执行前后全局快照之差可能包含其他并发规划，与上游同边界。每查询精确统计使用查询自己的 Tracker。

## 语言与后端适配

Rule 和 Executor 显式提供 canonical 名称，替代 JVM 类名反射；RuleId 延迟查表行为保留。Strategy 用不可混淆的 Once / FixedPoint kind 表达 Scala case object / case class；Batch 字段仍为名称、策略和有序规则序列。节点继续使用[永久通用树接口](catalyst-trees.md)，不接入小型 LP 原型。

RuleExecutorSettings 是每次执行读取的配置快照；[typed SQLConf工厂](#rule-executor-sql-conf)已提供testing/full与日志配置，并保留lightweight首次有效改写时的懒读取。正式会话/Analyzer/Optimizer供给点仍待query-context安装，不建立另一套进程全局SQLConf。PlanChangeLogger 通过带级别的 sink 输出 C++ 诊断，替代 JVM Logging/MDC；计划对照保留左右变化展示，空 sink 不输出。日志文本排版和哈希不承担跨进程身份或协议兼容。

Tracker 的 LogicalPlan 回调使用正式永久类型，不用旧 variant LP 或 AnyTreeNode 替代。通用rules_test的空引用夹具只验证通知次数；[QueryExecution实际LP交接](#rule-executor-core-contracts)另核成功时已分析计划身份、失败时原计划身份及相应phase边界，仍不代表默认生产规划链接通。top-K 用 partial_sort 替代 BoundedPriorityQueue，返回范围和按耗时降序合同相同，不承诺相同耗时的顺序。

## 验证与未完成边界

[rules_test.cpp](../../modules/query/catalyst/tests/rules_test.cpp) 由 runner 的 `catalyst_rules` 入口执行：

全图迁移集中注册消费者构建（collector 4e8556c99，424个所选登记入口）发现旧接口搜索未覆盖的已迁移夹具配套缺口。首组修正覆盖Lazy成功对象Borrow身份、Tracker嵌套恢复、Project/表达式成员视图取值/显式vector快照、ExpressionResolutionContext托管实例与访问器、Catalog派生类型命名遮蔽、Column owner参数、RandomFixture类型名和validator头路径。Catalog/Hint测试内原native集合观察改用已支持vector字段存储，出口仍还原同一set值，临时视图保唯一成员判断；未加入set通用字段豁免。CheckAnalysis为原可清理deferred状态补protected清理方法，仍沿同一PreemptedError清理，不导出可持有引用/不另建状态；原生命周期夹具消费该方法。ReusedSubquery夹具显式调用原SparkPlan生命周期prepare，避免与私有分配工厂同名遮蔽。原断言数与字符串均保留（仅纠正一个错误include字符串）。本组修正已实现、未重新构建/执行；固定collector仍在原快照集中收集错误，native RDD/QE消费者缺口另待收敛。不能将424个选择名单或构建步骤当成运行通过证据。


- 覆盖上游幂等、只跑一次、固定点、多轮上限、初始输入校验、有效改写校验、full/lightweight 四种组合、空指标 dump。
- 增加 Once 排除、上限先于收敛、生产告警与 errorOnExceed、batch/rule 串行顺序、规则异常后的 TLS 恢复与未计成功调用、结构化错误字段。
- 覆盖 Tracker 嵌套/线程隔离、阶段合并、失败阶段、规则累计、top-K、回调次数；增加日志过滤、全局指标并发累计和快照差值。

这些是 C++ 规划机制合同测试。未执行 Spark JVM suite，未证明 DuckDB 语义绑定、真实 LP/PP 规则批次、可选优化开关、PG 入口或 AQE 运行时行为。Analyzer/Optimizer 必要规则与可排除规则的名单及批次组织须继续按其固定源码迁移，不能把通用执行器通过替代为优化器完成。


<a id="rule-executor-core-contracts"></a>
### RuleExecutor核心错误与失败顺序

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本批逐项核对Rule、RuleExecutor/PlanChangeLogger、RuleIdCollection、QueryExecutionMetering、QueryPlanningTracker及两个对应suite、QueryExecutionErrors。原RuleExecutor.scala:209–318执行序列与当前C++相符；固定registry的154个名称/顺序、134个生产及20个测试登记经独立只读核对，并由主线程复核，不额外增加名字或对子规则伪造ID。未运行上游JVM suite。

本批补齐两项原结构化错误：

- Once整批重跑不幂等时，用原PlanValidationError保留QueryExecutionErrors.scala:1492–1499的`_LEGACY_ERROR_TEMP_2172`、`batchName`及side-by-side `plan`。复用现有对照生成器，不拼成两棵树的无结构文本。仍只在testing且批次未排除时检查，探测重跑不计正式metrics/Tracker。
- RuleId缺失时，[RuleIdNotFoundError](../../modules/query/catalyst/include/lemo/catalyst/rules/rule_id_error.hpp)保留同源:1502–1507的`RULE_ID_NOT_FOUND`/`ruleName`。保留既有C++invalid_argument父类和消息，Rule的call_once仍延迟到首次读取ID，异常不将失败缓存成unknown；测试专用ID仍按显式testing registry准入。错误头只由实际抛出/捕获方包含，不改变RuleId/TreeNode依赖或登记表。

[rules_test](../../modules/query/catalyst/tests/rules_test.cpp)新增完整顺序断言：有效改写计数→日志→full/light校验→总调用和Tracker→后续规则；验证失败保留有效计数、不登记成功调用/Tracker、不执行后续规则并恢复外层TLS。另核Once成功/失败探测均不累计正式调用、排除只作用目标batch、结构化参数与左右计划、未登记ID延迟失败/重复访问、生产/测试登记分离。主要expected来自固定RuleExecutor/RuleIdCollection/QueryExecutionErrors，不以当前actual或单次绿测定语义。[QueryExecution测试](../../modules/query/execution/tests/query_execution_test.cpp)补实际成功/失败LP指针身份回调，沿既有阶段服务/缓存/失败夹具消费QueryPlanningTracker；Analyzer/Resolver/Optimizer继续使用实际基类，测试配置的规则/Session不能冒充完整默认装配。

验证范围为 rules、trees/ID pruning、TypeCoercionRule、AnalysisContext 动态入口、Optimizer 框架、Resolver 后处理、QueryExecution 及模块边界；这些局部合同不构成整个模块认证。源码核对与实际执行、独立交付审查分别判断。

**仍待完成，非重复台账：** 正式SQLConf→RuleExecutorSettings及日志配置供给/会话装配归[query-context owner](catalyst-catalog.md)，完整默认Analyzer/Optimizer内容归本页对应节；核心执行器不以空规则或默认子集解除拒绝。通用模块的完整公开接口/组合及最终源码证据仍需里程碑核证，不能仅凭本批八项将状态升级为模块闭合。[QueryExecutionMetering原公开getter和dump行资格](#query-execution-metering-contracts)已在后继批次补齐，剩余更多日志/展示边界按本owner后补；全局快照差值可包含其它线程，与每查询Tracker隔离合同分开。这些最终范围须按原机制补齐/核证，不能因推迟而删除；没有在本批扩展为生产多机或AQE验证。


## 首个逻辑规则：EliminateResolvedHint

[EliminateResolvedHint](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_resolved_hint.hpp)及[实现](../../modules/query/catalyst/src/optimizer/eliminate_resolved_hint.cpp)归独立 lemo_catalyst_optimizer，单向依赖规划节点/Rule/RuleExecutor。固定来源为 Spark 4.0.1 EliminateResolvedHint.scala 全文；实际核读 JoinHintSuite 的 intersect/except、hint merge、nested hint 与 FixedPoint(10) 幂等场景，以及 PULL_HINTS_INTO_SUBQUERIES 默认 true 配置。完整 Optimizer 及批次顺序尚未移植，本规则不是替代 Optimizer。

apply 保留源三阶段：先普通树 transformUp，为没有任何 JoinHint 的 Join 分别从左右孩子提取并合并 HintInfo；按查询快照开关将根部可提取提示移入未带 hint 的实际 SubqueryExpression；最后普通树 transformUp 对余下 ResolvedHint 调用 joinNotFound 回调后剥除。已有 Some(empty HintInfo) 仍是已有 JoinHint，不能按 strategy 缺失把它当 NONE 重写。回调由构造时注入的查询级 HintErrorHandler 拥有，冲突/拒绝异常不被吞掉，不在规则中实现日志策略或物理 Join 选择。

extractHintsFromPlan 按原分支从外到内收集 ResolvedHint，穿过 UnaryNode，并只穿过 Intersect/Except 的左支；其他计划停止。merge 保持外层策略优先，并经原 HintInfo.merge 报告被覆盖策略。右支未提取的提示由普通树清理阶段报告；不从更多 BinaryNode 自动传播，也不进行额外的子查询内部遍历。拉取子查询提示只匹配 SubqueryExpression，不匹配所有 PlanExpression；已有子查询提示不变，关闭开关后也不擅自清理内部计划。

[catalyst_hint_elimination](../../modules/query/catalyst/tests/hint_elimination_test.cpp)使用正式节点与真实 RuleExecutor，验证上下层合并顺序、双侧独立提示、原字段保留、幂等、FixedPoint、已有空值提示、冲突回调异常、Intersect/Except 左支、剩余提示告警、子查询开关/已有提示及内外作用域。这是逻辑规则与合同证据，没有 Spark JVM、完整 Analyzer/ResolveHints、Optimizer 批次、物理策略或 PG SQL 验收；仅有提示字段不证明广播/Shuffle 执行。


## 别名消除与 Distinct 替换

[EliminateSubqueryAliases](../../modules/query/catalyst/include/lemo/catalyst/analysis/eliminate_subquery_aliases.hpp)及[实现](../../modules/query/catalyst/src/analysis/eliminate_subquery_aliases.cpp)对应固定 Analyzer.scala 同名 object，归单独 lemo_catalyst_analysis，依赖永久规划库而不反向挂进规划节点。apply 保留 AnalysisHelper.allowInvokingTransformsInAnalyzer 作用域和带 ruleId 的 transformUpWithPruning(AlwaysProcess)，剥除当前普通计划树上的 SubqueryAlias；不改成 resolveOperators，不跳过 analyzed 子树，也不另加子查询内部遍历。离开规则后分析期普通 transform 保护继续有效。该库另已接入[非确定性表达式提取](#pull-out-nondeterministic)，尚无完整 Analyzer。

[ReplaceDistinctWithAggregate](../../modules/query/catalyst/include/lemo/catalyst/optimizer/replace_distinct_with_aggregate.hpp)及[实现](../../modules/query/catalyst/src/optimizer/replace_distinct_with_aggregate.cpp)对应固定 Optimizer.scala 同名 object，使用原 DISTINCT_LIKE 模式、ruleId 和 transformWithPruning，替换为 Aggregate(child.output, child.output, child)。分组和输出保留全部原属性身份，不另选计算/分布策略；嵌套 Distinct 由原 top-down 遍历继续处理。它不获得别名规则的分析期 transform 特许。

实际核读上述规则全文、EliminateSubqueryAliasesSuite 全部 top/mid/nested 场景，以及 ReplaceOperatorSuite 的 Distinct -> Aggregate 场景。[catalyst_alias_distinct](../../modules/query/catalyst/tests/alias_distinct_test.cpp)使用真实节点/规则/RuleExecutor，验证 Once 别名消除及 FixedPoint(100) 替换、解析后引用不失效、幂等/未变化身份、分析期特许与作用域恢复、嵌套 Distinct 和精确分组/输出形状。没有运行 SimpleAnalyzer、上游 JVM suite、完整 Optimizer 批次或真实 DuckDB 聚合执行；规则可单独运行不代表 Analyzer/Optimizer 已移植完成。

## Union 投影下推

[PushProjectionThroughUnion](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_projection_through_union.hpp)和[实现](../../modules/query/catalyst/src/optimizer/push_projection_through_union.cpp)直接移植固定 Spark 4.0.1 Optimizer.scala 的完整同名 object，公开 pushProjectionThroughUnion helper，已由 [CombineUnions](#combine-unions) 消费。来源测试是 PushProjectThroughUnionSuite 全文，重点为 SPARK-25450：后续分支不能复用首分支 Alias ExprId，否则常量传播会跨分支污染。完整默认 Optimizer 与集合算子的执行后端仍待接通。

apply 保留源码 transformWithPruning 的自上而下处理与 UNION/PROJECT 两项 pattern 门禁。只匹配 Project(Union)，全部投影 deterministic 且 Union 非空时下推；不增加 resolved、nullable、throwable 或未在源码出现的资格门槛。非确定性投影和空 Union 保持原树。该源码不指定 ruleId，因此沿 unknown_rule_id 执行，不为规则虚构 RuleIdCollection 条目。

首分支创建 Project(originalProjectList, firstChild)，完整保留原投影身份。后续各分支按首分支 output 与本分支 output 的位置建立 AttributeMap，仅改写普通表达式树中的 Attribute；缺失映射或列数不一致明确报错，不吞异常当作优化未命中。对改写结果的顶层 Alias 按原 Alias(child,name)() 重建：分配新 ExprId，qualifier、explicitMetadata、nonInheritableMetadataKeys 使用默认值；嵌套 Alias 不额外重置。Union 保留原字段、分支顺序与配置。多层 Project 继续由普通遍历和真实 FixedPoint 批次消费，不借助 SQL 字符串、原生全局规划器或数据物化。

查询配置适配采用 Project.projection_options 的只读快照：新 Project 保留 alias candidate_limit；Empty2Null 排序兼容性证明属于原孩子关系，换成独立分支时清除该证明，后续须按[原生排序证明边界](catalyst-logical-plan.md#project-alias-ordering)重新取得。未引入第二套类型/计算规则。

原UnionProjection注册夹具现已迁移同owner NodeFactory/Member与受管FixedPoint executor；保实际Source属性、非确定child和单分支fail_output门禁。原别名/位置/分支身份、关闭开关及逐批原生值/NULL/throwable合同完整保留；未改本规则；collector `a839e60a7` 的Union/列域首轮四项集中构建通过，本UnionProjection实际运行通过，原23处check、4处rejects文本计数及全部字符串预期保留。实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-union-columns-r1/report.json`。

[catalyst_union_projection](../../modules/engine/duckdb/tests/union_projection_test.cpp)使用正式 Union/Project、真实 FixedPoint(100) RuleExecutor 和 DuckDB 原生表达式编译，验证多分支顶层 Alias 全部独立、首分支身份不变、后续默认字段、位置引用改写、查询快照/证明失效、多层投影引用闭合、规则排除与幂等、非确定性/空与单分支边界、非法映射/列数失败及 Analyzer 误用保护。逐分支原生批次对比规则开启/关闭后的字符串、常量与 NULL/If 结果，并确认确定但可能抛错的 Cast 仍可下推。[FoldablePropagation](#foldable-propagation) 已迁入当前 native 批处理 LP 域；其独立测试另补 SPARK-25450 的原两规则组合。本节测试本身证明身份前提及下推结果，不冒称完整 Optimizer 批次、Union Task/PP 或 PG SQL 路径。Spark JVM suite 未运行。

## 批处理 RemoveNoopUnion

[RemoveNoopUnion](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_noop_union.hpp)及[实现](../../modules/query/catalyst/src/optimizer/remove_noop_union.cpp)按固定 Optimizer.scala 移植 Distinct(Union) 和 Deduplicate(keys,Union) 两个批处理分支。实际核读完整 object 和 RemoveNoopUnionSuite 的 SPARK-34474/34548 所有案例。本轮固定源码顺序核对补齐 DeduplicateWithinWatermark 分支及独立永久逻辑节点；其 references 合并 keys 和携带 watermark delay metadata 的孩子输出，复制、GC 与结构身份保持独立，不冒充流式状态或执行能力。默认装配和运行证据另行登记。

apply 沿 transformUpWithPruning，要求 DISTINCT_LIKE 和 UNION 两项 pattern，不在普通 UNION ALL 根上删除重复分支。比较键只剥掉紧邻的 alias-only Project：列数与孩子相同、各列按顺序为 Attribute 或一层 Alias(Attribute)，且与孩子对应属性 semanticEquals；换列、丢列和计算投影均保留。随后取 canonicalized 作为集合键，按完整计划相等而不是单个 hash 判重。仅用于比较的简化/规范化树不能成为保留代表：始终保留各等价组首次出现的原孩子，保持分支顺序、输出身份与元信息。

唯一孩子直接替代 Union，但保留外层 Distinct/Deduplicate 及其原 keys；剩余多个孩子按源 u.copy(children=...) 保留 byName/allowMissingCol 和查询配置并重建 Union。子节点数量变化不能走 TreeNode.withNewChildren 的固定 arity 接口。空 Union 描述保持其无代表边界。源码未指定 RuleId，沿 unknown_rule_id，不新增注册表条目；不存在对源未要求的全列 keys 条件。

[catalyst_noop_union](../../modules/query/catalyst/tests/noop_union_test.cpp)使用正式节点和真实 Once RuleExecutor，覆盖普通 UNION ALL 不变、规则排除、Distinct 与完整/子集/空 keys 的 Deduplicate、重复分支删除、多个代表及原顺序、故意哈希碰撞、首代表含别名元信息时的身份/keys 闭合、必要计算/换列/丢列投影、空/单分支、嵌套自下而上改写、幂等及 Analyzer 误用保护。叶子为具有独立身份的元信息夹具，不以该测试证明真实 Scan/LocalRelation 的等价归并、原生去重/聚合、完整 Union Task 或 PG SQL 执行；Spark JVM suite 未运行。

## CollapseProject

[CollapseProject](../../modules/query/catalyst/include/lemo/catalyst/optimizer/collapse_project.hpp)及[实现](../../modules/query/catalyst/src/optimizer/collapse_project.cpp)按固定 Spark 4.0.1 Optimizer.scala 同名 object 的全文接入，已全文核读 CollapseProjectSuite 与依赖 AliasHelper/AttributeMap/AttributeReference 的实现。类同时暴露源 canCollapseExpressions 两类输入、isCheap 和 buildCleanedProjectList，供后续 OperationHelper 使用，不把可否内联策略移交任意回调。

apply 保留向上遍历、PROJECT pattern/RuleId 和源分支顺序：相邻 Project、Project→Aggregate，以及纯重命名越过 GlobalLimit→LocalLimit、LocalLimit、Repartition、Sample。Aggregate 保留 grouping/hint，拒绝把含相关子查询的投影并入 Aggregate；其余 wrapper 的顺序和参数不变。新投影使用 lower 的配置并清除已不适用的 native Empty2Null ordering 证明；输出名、ExprId、qualifier 和 metadata 沿已有 replaceAliasButKeepName 保留。没有新增 Gather、物化或计算实现。

引用机制保留三种语义：先用按 ExprId 的 AttributeSet/producer map 选中消费者；收集这些消费者中的所有 Attribute 出现（不去重、不只收集 producer 的引用）；按完整结构相等/hash 分组计数；producer 查找与 relatedConsumers 又按 ExprId。原生注释/collation 随属性结构相等保留；不把这个分组换成 AttributeMap。返回 eligibility 前要求 producer.deterministic，然后才判断单次消费、alwaysInline 或廉价内联。

廉价性采用源 Attribute/OuterReference、foldable、Alias/ExtractValue 递归分支。集合构造并不直接当作廉价：ExtractOnlyRef 只沿 Alias.child 或 ExtractValue.children.head 追主链，整体内联后把真实 fake Project/LocalRelation 交给 FixedPoint(10) 的 SimplifyExtractValueOps→ConstantFolding→SimplifyConditionals，再判断结果。每个 reference 的所有 relatedConsumers 共用一个 nonCheapAccessSeen，最多放行一次非廉价访问；两个不同昂贵字段访问仍保留上游 TODO 的保守拒绝。嵌套执行器只接收既有原生绑定/求值事实服务，不自造替代简化器。

isRenaming 保留源逐位置条件：semanticEquals，或上层 Alias(Attribute) 的 child.metadata 为空且 child.name 等于对应 lower 输出名；第二分支不额外要求 ExprId/type 相等。输入计划的作用域/类型合法性仍由分析与完整性合同保证。alwaysInline 为查询级固定快照；原 RuleId 无效标记不会因对同一树临时换参数而自动失效，跨配置测试使用独立计划。

原生异常资格：被引用 producer 除 deterministic 外还须 nonthrowing，单次引用、廉价 foldable 与 alwaysInline 都不能绕过。原下层 Project 必求值的坏 CAST 内联到上层未选中的 If/CaseWhen 后可能不再求值；引用次数只能判断成本，不能证明异常义务不变。当前新增结构保护和原生两段 Project/直接 If 的独立对照案例，尚未编译/运行。此限制不扩大到未引用输出的裁剪，也不修改仅重命名跨 Limit/Repartition/Sample 的原路径；后者没有把表达式移过 wrapper。 固定 DuckDB v2.0.0 的 `projection_pullup.cpp:280–294` 与 `projection_placement.cpp:282–287/759–764` 同样将 IsVolatile/CanThrow 作为表达式移动门禁；`execute_case.cpp:35–88` 为分支选择的独立依据，均从项目固定归档核读。

后端差异：NativeScalarUDF 保留源标量 UDF 的专门廉价分支与 `spark.sql.optimizer.avoidCollapseUDFWithExpensiveExpr`（默认 true）配置：开启时递归检查全部参数，关闭时该标量描述为廉价。泛化原生调用仍不获得此例外；该源码成本判断不授予普通表达式或未绑定函数执行资格。集合探测实际使用前述原生异常/等式兼容门禁，证明不足时维持原投影，不能通过强制单 task 补偿。

依赖 AliasHelper 的 trimAliases 已按固定源码校正：CreateNamedStruct 中直接携带非空 metadata 的 Alias 整个子树保持原引用，不再继续裁剪其内部 Alias；普通节点和 metadata 为空的 Alias 仍按原规则裁剪。[AliasHelper 测试](../../modules/query/catalyst/tests/alias_helper_test.cpp)保留嵌套子树反例。

[collapse_project_test.cpp](../../modules/engine/duckdb/tests/collapse_project_test.cpp)覆盖引用计数/同 ExprId 不同结构分组、强制内联/非确定性门禁、独立投影、重复昂贵访问、集合真实简化和共享 visitor、四种 wrapper、Aggregate/相关子查询、输出身份/metadata/名称、规则排除及两段原生批次与合并后的逐值对照。[OperationHelper/PhysicalOperation/ScanOperation](catalyst-query-planner.md#operationhelperphysicaloperation-与-scanoperation)已接入；完整 Optimizer/Analyzer、扫描策略和生产 LP/Task 接线仍待闭合；测试不代表任意 Python 用户代码或集群执行已验收。

## SimplifyExtractValueOps

[SimplifyExtractValueOps](../../modules/query/catalyst/include/lemo/catalyst/optimizer/simplify_extract_value_ops.hpp)及[实现](../../modules/query/catalyst/src/optimizer/simplify_extract_value_ops.cpp)按固定 Spark 4.0.1 `optimizer/ComplexTypes.scala` 同名 object 的完整匹配顺序接入：GetStructField(CreateNamedStruct)、GetStructField(UpdateFields)、GetArrayStructFields(CreateArray)、GetArrayItem(CreateArray,IntegerLiteral) 和 GetMapValue(CreateMap)。已核读该 object 全文及 complexTypesSuite 的结构、基础/嵌套字段更新、数组/Map 与非顶层提取案例。Source 场景同时依赖 CollapseProject/OptimizeUpdateFields/ConstantFolding 等完整批次；本规则接入不代表这些批次已全部完成。

计划和表达式两层均按 EXTRACT_VALUE 与同一 RuleId pruning，表达式向上改写。字段更新只在 structExpr 不是另一个 UpdateFields 时提取 newExprs；同源 GetStructField 直接保留，新增/异源字段在 nullable base 时保留 If(IsNull(base),typed NULL,value)。数组字段提取下推到每个成员，并保留 useStringTypeWhenEmpty。索引只匹配原 IntegerLiteral，不把其它整数宽度强制转换成该模式。

必须保留的 DuckDB 适配：构造器原本会计算的未选值，只在 deterministic 且 nonthrowable 时允许省略；字段更新还要求其 structExpr 安全，Map 查找键重复求值也必须安全。严格数组越界继续保留原式和错误，宽松越界才可生成带原 TypeAnnotations 的 NULL。空的无类型数组无法证明提取元素类型，保留原表达式。上述门禁不增加 Exchange/Gather，也不把绑定错误解释为可降级的优化不适用。

Map 转 CaseKeyWhen 之前，规则内检查值/查找键的求值边界，再调用 [map_lookup_rewrite_keys_safe](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)取得原生键校验与等式兼容证明。固定 DuckDB 2.0.0 的 map_extract.cpp/ListSearchOp、comparison_operators.cpp、collation_binding.cpp、radix.hpp 与 TypeVisitor 已核读：原始 Map 搜索与 SQL equality 在所有类型上不自动等价。原始类型树用 Contains 检查，避免 VisitReplace 重建容器丢失 alias；别名、显式或实际绑定引入的 collation、UNION、INTERVAL 以及尚未完成表示证明的 BIGNUM/BIT/TYPE/GEOMETRY/VARIANT 域保留原 Map。普通内核物理分派和未包装的 BoundReference 比较只是组合证明的一部分，不能单独视为全类型语义证明。

键还须是安全常量；使用原生 Map 构造对原键和哑值求值，确认 NULL/重复键校验成功，未成功时保留原式。动态键不靠样例数据证明其运行时约束，也不删除本应发生的 eager 值错误。空 Map 在准入通过后返回原结果类型 NULL，避免构造无类型空 CASE。普通 CaseKeyWhen 的相等表达式由原生工厂绑定，不以自定义 C++ 值比较代替。

[独立测试](../../modules/engine/duckdb/tests/simplify_extract_value_ops_test.cpp)覆盖源节点匹配/保留、严格与宽松边界、eager 错误、字段 NULL guard、嵌套字段更新屏障、规则排除/Analyzer 门禁与真实 FixedPoint（SimplifyExtractValueOps→ConstantFolding→SimplifyConditionals）组合；原生批次对照整数/字符串/浮点 NaN 与 ±0/嵌套 LIST 与 STRUCT 的值和 NULL。另核对 UNION active-NULL、nested MAP/INTERVAL 的原生反例以及 alias/collation 门禁。它证明本轮独立表达式链，不证明全类型域、PG/完整 Task 或集群接线。

## ConstantFolding

[ConstantFolding](../../modules/query/catalyst/include/lemo/catalyst/optimizer/constant_folding.hpp)及[实现](../../modules/query/catalyst/src/optimizer/constant_folding.cpp)按固定 Spark 4.0.1 `optimizer/expressions.scala` 的同名 object 全文移植控制流；已全文核读 `ConstantFoldingSuite.scala`，并核对 SQLConf 中 COUNT-bug 保护默认 true。采用原 RuleId、AlwaysProcess 计划遍历和 mapExpressions；表达式由该规则自行递归，不能改为统一 transformUp 后逐节点求值。

非 foldable ConditionalExpression 首先将所有普通孩子（包括 predicate）以 conditional=true 递归，并直接返回；foldable 条件表达式整体交给引擎求值，保留不可达分支短路。Literal 复用原节点；安全的集合长度分支先于 FAILED_TO_EVALUATE tag；失败 tag 先于通用 foldable 和 ScalarSubquery 分支。普通父节点在孩子改写后重新检查 foldable，在同一次 apply 中消费新出现的常量。ScalarSubquery 先保留 mayHaveCountBug=true 的情形（可用显式快照参数关闭该保护），再仅凭 plan.maxRows=0 生成类型化 NULL；LocalLimit 的每分区上限不能替代全局零行证明。嵌入子查询计划不因普通表达式遍历而跨作用域优化。

每次求值前调用 freshCopyIfContainsStatefulExpression；成功后用 DuckDB Value 生成 Literal，校验原生类型并保留原 TypeAnnotations。条件分支中普通求值错误保留原节点，并设置原名 FAILED_TO_EVALUATE 的 Unit/monostate tag，避免后续计划/批次重复求值；非条件路径重新抛出原 exception_ptr。规则开关由 RuleExecutor 的规则排除消费，不改变必要类型/绑定校验。

常量折叠改写已绑定的二元算术子节点后，若原绑定失效，主优化批次通过既有查询级
原生算术服务重新绑定。只有新绑定有效且输入与结果类型、结果注解保持一致时才接受；
缺少该服务或重绑结果不满足这些条件时保留原表达式。原生绑定继续校验依赖字面量值的参数。

[ConstantEvaluation](../../modules/query/catalyst/include/lemo/catalyst/expressions/constant_evaluation.hpp)是语言/后端接缝，区分 value、not-foldable 和 recoverable execution error，不保留引擎连接或计算状态。[原生编译器 evaluate_for_folding](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)先完成编译/重绑定，再按 DuckDB 原生 IsFoldable/IsConsistent/IsVolatile 准入；不满足时原式保留且不加失败 tag。仅执行阶段采用固定 DuckDB Exception::IsExecutionError/ErrorData 分类返回可延迟错误；编译/绑定失败及取消、OOM、内部/非执行错误直接传播。已核读固定 DuckDB 2.0.0 的 ExpressionExecutor::EvaluateScalar/TryEvaluateScalar、ConstantFoldingRule 及异常分类源码。没有启用 allow_unfoldable，也没有通过文本解析执行用户 SQL；普通 UDF/自定义异常的完整错误域还需随生产函数服务接线核对。

保留的原生差异：hasNoSideEffect 中 CAST 不使用 Spark !ansiEnabled 的推断，而要求原生绑定证明转换不会抛错且孩子安全。CreateArray 的安全结构长度可折成 INTEGER；DuckDB map() 的 NULL/重复键校验属于 fallible 计算，CreateMap 不提供 NoThrow 证明，因此不消除其求值；常量 Map/Size 仍可通过原生完整求值折叠。这些是既定 DuckDB 计算语义适配，不更改 Source 的遍历/失败状态和规则批次机制，也不以 Gather 回退。

原ConstantFolding注册夹具已迁移同owner NodeFactory：两个真实Once/FixedPoint executor、求值/equality服务、计数及fresh-copy观察保存traced字段；回调显式捕获原受控Connection和输入属性，取消/OOM/绑定故障类别按值捕获，不保存compiler或计数栈引用。原34处check、13处rejects文本计数及全部字符串预期保留，包含一次失败尝试与tag、stateful复制、统计消费者、native InSet和条件错误惰性。只适配原夹具，未改产品规则；collector `4d317c68c` 的常量/NULL三项集中构建与本常量项实际运行均通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-null-constant-r2/report.json`），包括原统计消费者与延迟错误。

[constant_folding_test.cpp](../../modules/engine/duckdb/tests/constant_folding_test.cpp)通过真实 RuleExecutor Once/FixedPoint 和 DuckDB 表达式编译器，覆盖常量与部分常量、条件短路及失败 tag、原生 CAST/Map 安全门禁、stateful fresh copy、嵌套注释、空标量子查询/COUNT 保护和同轮父节点再折叠（SPARK-53360）、规则排除与 Analyzer 门禁。包含延迟错误在实际批次的不可达/可达运行边界；取消/OOM/绑定错误的传播合同用回调故障验证，不声称执行了真实引擎 OOM 或集群取消。完整 Optimizer 批次、全类型/函数环境与 Task/PG 接线仍待完成。

## SimplifyConditionals

[SimplifyConditionals](../../modules/query/catalyst/include/lemo/catalyst/optimizer/simplify_conditionals.hpp)及[实现](../../modules/query/catalyst/src/optimizer/simplify_conditionals.cpp)逐分支移植固定 Spark 4.0.1 `optimizer/expressions.scala` 同名 object；已全文核读该 object 和 `SimplifyConditionalSuite.scala`。计划层保持 IF/CASE_WHEN pruning 与原 RuleId，节点内采用 transformExpressionsUp，每次匹配只执行源码中首个满足的分支，不立即重访替代结果；需要多轮的组合由真实 RuleExecutor FixedPoint 消费。

If 保留常量条件、Boolean 输出、确定性条件下的等值输出，以及仅非 nullable 条件适用的 NULL/Boolean 四种 And/Or 改写。CaseWhen 保留单分支 Boolean、false/NULL 条件剔除、首分支 true、截断确定 true 后继、等值输出和显式 NULL else 删除的原有顺序。所有输出等价时，只删除最后一个非确定或可能抛错条件之后的安全尾部；If 等值输出也要求条件 deterministic 且 nonthrowing。此处比固定 Spark 增加原生异常资格：DuckDB BoundCaseExpression 先求条件，不能因输出相等而丢弃 CAST 等条件错误。不把非确定性表达式的指针相等当作 semanticEquals。

生成的 EqualNullSafe 通过显式查询级 EqualityFactory 使用 DuckDB 原生绑定；规则只接受原操作数和有效绑定，不自造函数稳定性/异常事实。缺少服务或返回失配绑定明确报错，不能以 Gather、吞异常或省略该分支回退。类型化 NULL 使用 DuckDB Value 和原表达式的嵌套类型注解；条件与布尔组合仅为描述，求值仍由 DuckDB 完成。生产绑定服务与完整 Optimizer 批次尚未接通。

原SimplifyConditionals注册夹具已迁移：Flagged child、FixedPoint equality服务和计数使用traced字段/受管捕获，实际Connection及input属性显式同源保存，不保compiler或计数栈引用。原216输入输出、四次绑定计数、不可达错误及普通比较/NULL-safe CASE顺序对照保持；原21处check、8处rejects文本计数与全部字符串预期保留。collector `4b700fcf0` 三项集中构建与本条件项实际运行通过（同上述conditional-rules-r1报告），未改产品规则。三份新迁移均完成作者自检，未新增独立审查，不把本组三项升级为整Expr/LP族通过。

[独立测试](../../modules/engine/duckdb/tests/simplify_conditionals_test.cpp)覆盖源码分支、改写优先级、FixedPoint、非确定性前缀、规则排除、Analyzer 门禁、嵌套类型 NULL、缺失/无效绑定；同一原生批次比较改写前后完整 Boolean/NULL 输入输出矩阵，并核对不可达异常分支与 DuckDB SQL。[BooleanSimplification](#boolean-simplification) 已移植，完整默认优化批次仍待接入；已接入的扫描模式见[OperationHelper](catalyst-query-planner.md#operationhelperphysicaloperation-与-scanoperation)。

本次等值输出异常保护已补充规划事实断言和真实 native CAST 条件的 If/CaseWhen/隐式 NULL ELSE 对照；两形态均应保留转换错误，安全 CASE 尾部仍可删除。依据为固定 DuckDB v2.0.0 `execute_case.cpp:35–88` 及 `case_simplification.cpp:14–43`。本补丁未编译/未运行测试，前述历史通过记录不覆盖本补丁；不宣称完整原生资格或当前制品已验证。

## CombineFilters

[CombineFilters](../../modules/query/catalyst/include/lemo/catalyst/optimizer/combine_filters.hpp)与[实现](../../modules/query/catalyst/src/optimizer/combine_filters.cpp)直接移植固定 Spark 4.0.1 Optimizer.scala 的完整同名 object，包括公开 applyLocally 局部匹配。实际核读该 object 全文、FilterPushdownSuite 的 redundant filters、identical non-deterministic filters、combines filters 及 SPARK-46707 的 throwable 门禁案例。Sequence、Rand 和完整 FilterPushdown 批次未据此登记为已移植。

apply 保留源码 transformWithPruning 的自上而下改写、FILTER pattern 和原 RuleIdCollection.CombineFilters ID。局部只处理相邻 Filter(fc,Filter(nc,child)) 且 nc.deterministic 的情形；不跨 Project/Limit/Exchange 等节点寻找可合并条件，也不增加原源码未要求的整层 resolved 或 nonthrowable 门禁。

外层按 splitConjunctivePredicates 顺序拆分，仅 deterministic 且 !throwable 的 conjunct 进入候选；其他部分保留为 rest。候选经 ExpressionSet 语义去重并减去内层 conjunct 集合，有剩余时按原序左结合 And 后构造 Filter(And(nc,additional),child)，无剩余则复用原内层 Filter。rest 仍按序左结合，不进行 set 去重，并保留为合并结果之外的一层 Filter。内层可能抛错仍可合并确定且安全的外层候选，非确定内层则不合并；不能把该合同简化为“整层全可抛错就全部拒绝”或任意扁平化。

C++ 必要配置适配：规则持有查询的 CommutativeOptions 快照供新 And 使用；Filter.projection_options 暴露只读快照，新建层保留相应 alias candidate_limit，条件/输入关系变化时清除 Empty2Null 原生排序兼容证明。确定性与 throwable 来自实际表达式/后端事实，不在规则中定义类型转换、UDF 或异常表。

原CombineFilters注册夹具已迁移到真实NodeFactory/Member和同owner RuleExecutor，Source/Flagged保原字段与资格。QueryPlan.expressions现按值返回受检Member view，旧“取容器地址”断言不再适用；依据实际每个QueryPlan独有cache_fields及clone重建合同，改为同时持有原/clone view、重写clone派生计划后核原与clone缓存仍指向a、派生计划指向b，继续核独立schema缓存地址。原32处check、4处rejects文本计数及全部字符串预期保留；Boolean/NULL的27组合及原错误门禁未减少。仅夹具适配、未改产品规则；collector `7eecf89d7` 的两项集中验证已通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-filter-rules-r1/report.json`），覆盖全部原三值逻辑、配置/异常/clone边界。作者自检完成，未新增独立审查，不认证完整默认规则族。

[catalyst_combine_filters](../../modules/engine/duckdb/tests/combine_filters_test.cpp)使用正式 Filter、真实 FixedPoint(100) RuleExecutor 和原生比较/CAST 绑定，验证语义重复/反向等式、只消除外层冗余、危险/非确定 rest 的顺序和重复次数、可抛错内层、不可移动外层、相邻性/Limit 边界、多层固定点、Or 不拆分、配置/证明失效、规则排除、幂等及 Analyzer 误用保护。用 DuckDB ExpressionExecutor.SelectExpression 和 DataChunk.Slice 执行 27 种 Boolean/NULL 组合，逐行对照原两层选择与合并后的行身份/顺序；规划器没有行值计算或新编码层。Flagged 谓词仅为资格测试夹具；真实原生 Cast 的异常属性另行验证。局部选择向量对照不证明完整 Filter Task、所有异常次序、完整优化器、PG 或恢复边界；Spark JVM suite 未运行。

## CollapseRepartition

[CollapseRepartition](../../modules/query/catalyst/include/lemo/catalyst/optimizer/collapse_repartition.hpp)与[实现](../../modules/query/catalyst/src/optimizer/collapse_repartition.cpp)按固定 Optimizer.scala 移植完整 object，使用 transformUpWithPruning、REPARTITION_OPERATION/REBALANCE_PARTITIONS 两项任一 pattern 和原 RuleIdCollection ID。实际核读 CollapseRepartitionSuite 全文及 SPARK-36703/37904 场景，相邻[OptimizeRepartition](#optimize-repartition)已迁原单case，EliminateSortsBeforeRepartition仍未因此迁入。

保留四组源码分支：Repartition 接 RepartitionOperation 时，外层 coalesce 且内层 shuffle 的情况仅在外层目标数量 >= 内层数量时取内层，目标更小时保留原两层；其他组合保留外层字段并跳过内层。RepartitionByExpression 跳过子 RepartitionOperation 或全局 Sort，但保留局部 Sort 屏障。Rebalance 跳过局部/全局 Sort、RepartitionOperation 或另一个 Rebalance。普通 Repartition 不新增对 Rebalance 的处理分支。

规则按原 copy/withNewChildren 保留上层表达式、shuffle 标志、可选数量/advisory 与查询配置；它不解释数据大小、改变 native 类型或强制把未知情况变成单 task。固定点批次可进一步处理新出现的相邻层，单次自下而上改写不伪装为已经消费所有后续规则。

[catalyst_repartition](../../modules/query/catalyst/tests/repartition_test.cpp)通过真实 FixedPoint(10) RuleExecutor，覆盖 coalesce/repartition 双方 shuffle 组合与大小边界、distribute 上下层组合、全局/局部 Sort 差异、Rebalance 六种前缀、上层字段及身份保留、规则排除、幂等和 Analyzer 误用保护。数据源是元信息夹具；未据此证明实际 RDD coalesce、shuffle、AQE 重分区或全局排序执行。

<a id="cartesian-products"></a>
## CheckCartesianProducts

[CheckCartesianProducts](../../modules/query/catalyst/include/lemo/catalyst/optimizer/check_cartesian_products.hpp)与[实现](../../modules/query/catalyst/src/optimizer/check_cartesian_products.cpp)按固定 Spark 4.0.1 Optimizer.scala 的完整同名 object 移植。实际核读 CheckCartesianProductsSuite 全文、SQLConf.CROSS_JOINS_ENABLED 默认 true、QueryCompilationErrors.joinConditionMissingOrTrivialError 及 error-conditions.json 的 `_LEGACY_ERROR_TEMP_1211`。规则归 lemo_catalyst_optimizer，仅依赖正式 LP/表达式与规则执行器，无原生执行、调度或旧 planner 依赖。

构造时捕获查询级 cross_join_enabled；true 直接返回原树。false 使用源码自上而下 transformWithPruning 与 INNER_LIKE_JOIN/OUTER_JOIN 任一 pattern，仍用 unknown_rule_id，不安装无效规则缓存。仅对 Inner、LeftOuter、RightOuter、FullOuter 要求非平凡连接条件；Cross、Semi、Anti、ExistenceJoin 和 LeftSingle 不在该匹配分支，但其普通孩子仍会遍历。Join Hint 不豁免校验。

is_cartesian_product 将 condition 按 And 分解；恰好只有一个 Boolean false 或 Boolean NULL Literal 时返回 false。不能把多个 false conjunct、任意 foldable false、其他类型 NULL 或表达式求值混入该特例。否则要求至少一个 conjunct 的 references 同时涉及左右 outputSet；来自两个不同 conjunct 的单边引用不能合并证明。条件可以不是等值比较，名称/qualifier 也不代替 ExprId，规则不自行验证字段绑定、重排 Join 或生成 Gather。

失败通过 CartesianProductError 保留源条件 `_LEGACY_ERROR_TEMP_1211` 和 joinType/leftPlan/rightPlan 三项参数，计划文本作诊断并 trim。C++ 异常消息只给简明原因；完整 JVM AnalysisException 的模板渲染、PG SQLSTATE/错误传递仍待分析与入口接缝迁移，不宣称已经兼容公共 PG 报错。

[catalyst_cartesian_products](../../modules/query/catalyst/tests/cartesian_products_test.cpp)使用真实 Once RuleExecutor，迁移源 suite 的配置开启、四种要求条件的 Join、跨两侧条件、三种豁免 Join 场景，补充 Cross/LeftSingle、false/NULL 特例及反例、同名不同身份、改名相同身份、Hint 不豁免、嵌套非法 Join、重复成功/失败与不同配置互不污染。Source 是字段元信息夹具，没有真实笛卡尔数据执行；JVM suite 未运行。

固定 Optimizer 将此校验放在 Join Reorder 和 LocalRelation 批次之后。C++ 的完整 Optimizer/Join 重排、LocalRelation/空关系传播批次尚未接通，当前是可独立验证的规则，不能提前装到生产旧链或以它代替这些前置步骤。Limit/Offset 消除另依赖 LocalRelation、Least/Add 与原生 foldable 常量求值，仍按对应源码推进，未在本规则范围内补临时计算或空关系模型。

<a id="propagate-empty"></a>
## PropagateEmptyRelation 基类与当前节点分支

整图隔离源码中该实际基类消费 protected BaseGCArgs，Rule 名、CastSupport 的精确闭合工厂和 AliasProjectionOptions 均在 prepare 阶段准备，consume 仅作 noexcept 移动；Trace 合并 Rule、CastSupport 和投影字段。默认空 CastFactory 仍到真正需要 NULL cast 时才拒绝，不为分组/全局空聚合、流标记、root repartition 或原未支持 AQE 分支另加策略。本存储迁移尚未构建或运行。

[PropagateEmptyRelationBase/PropagateEmptyRelation](../../modules/query/catalyst/include/lemo/catalyst/optimizer/propagate_empty_relation.hpp)及[实现](../../modules/query/catalyst/src/optimizer/propagate_empty_relation.cpp)以固定 PropagateEmptyRelation.scala 全文为底稿，实际核读 PropagateEmptyRelationSuite 的 Union/SPARK-32241、Join 空侧矩阵/SPARK-28220、基本一元/分组聚合、流标记守卫及 Repartition/SPARK-39915 场景；同时核读 timeZoneAnalysis.scala 的 CastSupport。当前已接入正式类型分支和基类合同，尚未覆盖整文件全部节点。

基类保留 is_empty/non_empty/can_execute_without_join/apply_internal 覆盖点及 common_apply_func。默认空/非空证明仅来自 LocalRelation 的真实集合长度，不以任意 maxRows=0/1 或叶节点名字代替。empty 使用原 output 和 isStreaming 构造正式 LocalRelation。common_apply_func 区分未匹配与命中但返回原计划，供后续 AQE 分支按源 partial-function 语义组合，不能因“结果没变”把两者合并。

普通规则按源 transformUpWithPruning 及 LOCAL_RELATION/TRUE_OR_FALSE_LITERAL 任一 pattern 运行，保留 RuleIdCollection 的原 PropagateEmptyRelation ID。apply 先标记根用户 Repartition：只沿 Project/Filter 前缀寻找，Repartition 总是用户指定；RepartitionByExpression 仅当指定数量或非空 keys 时算用户指定。空子节点传播至该根时，删除 ROOT_REPARTITION 标签并保留算子；未标记的内层 repartition 可消除。标签、规则缓存及复制沿既有 TreeNode 机制，不另建节点位置或全局状态权威。

| 当前节点 | 保留的源条件与结果 |
|---|---|
| Union | 移除已证空的孩子；全空转 LocalRelation。剩一个取原孩子，多个按源新建 positional Union（byName/allowMissing 重置）；输出 ExprId 变化时 Alias 回原 name/ExprId，metadata 不同才传 explicitMetadata，nullability 可随剩余分支变化 |
| Join | 流标记孩子不消除；InnerLike 空侧/FalseLiteral 转空；Semi/Anti/Outer 按源分支顺序处理，单侧可执行守卫只应用在源码要求的位置。非空 FullOuter 的 false 条件仍保留；Boolean NULL 不是 FalseLiteral |
| 外连接 NULL 侧 | Project 保留非空侧，并为另一侧生成 Alias(Cast(NULL,type),name)(原 ExprId)；不以源字段的 metadata/qualifier 额外覆盖这些 Alias。实际值由 DuckDB Cast 绑定/执行 |
| Project/Filter/Sort/Offset/Rebalance/Sample/Expand/Window | 直接空 LocalRelation 孩子时转空；保留原输出和标记 |
| GlobalLimit/LocalLimit | 同上，流标记时保留；Tail 不新增传播分支 |
| RepartitionOperation | 根用户标记按上述保留，其余空输入可转空 |
| Aggregate | 仅有 grouping expressions 且非流标记时传播；空组全局归约保留，不能丢失其单行结果 |

[CastSupport](../../modules/query/catalyst/include/lemo/catalyst/analysis/cast_support.hpp)保留 cast(child,type) 角色，C++ 的查询级 CastFactory 取代 SQLConf 时区和 Spark Cast 的计算语义；调用方可用既有 CatalystExpressionCompiler.bind_cast 组合。它只在需要 NULL 侧投影时调用，返回已绑定的正式 Cast，核验原输入、完整目标类型、Native mode 和绑定/解析事实。绑定缺失或不兼容直接失败，不折叠成手造值、不保留原 Join 掩盖错误，也不回退旧规划器。工厂仅由查询规则持有，产生的 LP 不携带连接/执行器；完整 BindingEnvironment 及跨实例函数环境仍待其既有接缝闭合。新建 Project 保留候选预算并清除与旧关系绑定的 Empty2Null 排序证明。

[正式 Sample/Expand](catalyst-logical-plan.md#sample-expand)已接入，[Window 关系节点](catalyst-logical-plan.md#window-node)也已接入；[Generate 关系节点](catalyst-logical-plan.md#generate-node)已接入，[真实 Explode 描述](catalyst-expressions.md#collection-generators)及 Generate(Explode) 空传播分支已接入，其他 Generator 不因基类相同而匹配；[LogicalQueryStage类型/统计桥](spark-aqe.md)已有定义，该规则的stage分支仍尚未接入；根前缀中的 DeserializeToObject 也尚未移植。AQE 需要进一步覆盖基类的阶段空/非空证明和单独执行资格。这里没有以 kind/payload 或 nodeName 假装剩余长期类已经存在；保守不改写这些未覆盖形状不代表源分支已迁移。完整 LocalRelation 规则批次仍缺 ConvertToLocalRelation/UpdateAttributeNullability 等消费者和必要准备，不将本规则单独安装到生产旧链。

[catalyst_propagate_empty](../../modules/query/catalyst/tests/propagate_empty_relation_test.cpp)通过真实 FixedPoint RuleExecutor 和正式原生 LocalRelation，覆盖上述当前节点、Union metadata/首字段身份、批次/显式 keys 根分区、按上游守卫保留的节点、规则排除及基类 canExecuteWithoutJoin/partial-function 覆盖点。外连接 NULL Cast 经真实 DuckDB 绑定和常量求值验证；缺失/错误工厂传播失败。测试直接构造源优化前置后的 LP，不声称已移植 suite 中依赖其他规则的完整 SQL 路径；没有运行 JVM suite、完整 Join/聚合 Task、Shuffle、PG 或 AQE 阶段执行。

<a id="pull-out-nondeterministic"></a>
## 分析期非确定性表达式提取

[PullOutNondeterministic](../../modules/query/catalyst/include/lemo/catalyst/analysis/pull_out_nondeterministic.hpp)与[实现](../../modules/query/catalyst/src/analysis/pull_out_nondeterministic.cpp)对应固定 Spark 4.0.1 analysis/PullOutNondeterministic.scala，归 lemo_catalyst_analysis。实际核读完整规则、getNondeterToAttr、PullOutNondeterministicSuite 全部 filter/sort/aggregate 场景，以及 Analyzer.scala 的 Nondeterministic/Once 批次位置。该批次在 Remove Unresolved Hints 之后、ScalaUDF Null Handling 之前；本规则不重排为优化器规则，也没有用测试执行器代替完整 Analyzer 批次。

apply 使用普通 resolveOperatorsUp，跳过 analyzed 子树，不自动进入 expression-held subquery。局部规则的源顺序为：unresolved、Project、Filter 原样返回；若 Aggregate 分组项含非确定性，提取分组子树并同时重写所有普通聚合/分组表达式，在 child 前增加 Project；CollectMetrics 保留；Generate 的专用 UDTF 保留；最后才处理与 child 输出结构相同且含非确定性表达式的 UnaryNode。unresolved 只是局部跳过，已解析普通孩子仍可先改写；analyzed 则跳过整个普通子树。apply_locally 保留部分函数的未匹配与匹配原样返回的差别。

一般单子节点改写为外 Project（只保留原输出）→ 原节点（读取新槽）→ 内 Project（原孩子输出加提取列）。Aggregate 特殊分支只增加内 Project，不增加外 Project；原输出 ExprId、名称、hint 及字段通过正常复制保留。输出相等按 Attribute 结构逐项判断，不能用 shared_ptr 地址或 ExprId 集合相等替代。新增投影仍属关系表达式位置调整，不增加 Shuffle、Gather、Stage/Task 或物化边界，也不自行执行随机函数。

getNondeterToAttr 只扫描非确定性根，在普通表达式树收集 Nondeterministic 或 deterministic=false 的 UserDefinedExpression；每个根内部结构去重，最后按结构键合并映射，跨根相同键保留最后一个 NamedExpression 值。不能用 semanticEquals（非确定性表达式的语义等价受限）或指针地址去重。已是 NamedExpression 时保留该节点/身份；否则生成名为 _nondeterministic 的新 Alias。内部 Map 值遍历次序不承诺与 Scala HashMap 数字顺序相同，槽引用与同一映射保持一致，原外部输出顺序不变。没有增加 source 不存在的空映射早退，也不把 arbitrary deterministic=false 自动当成已正确分类的 native function。

[nondeterministic.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/nondeterministic.hpp)按固定 Expression.scala 接入 Nondeterministic 的规划分类与 final deterministic=false/foldable=false，通过 C++ 自类型组合避免第二个 Expression 基类；UserDefinedExpression 保留 owned name 接口。UserDefinedGenerator 是 source PythonUDTF 专用节点豁免的后端类型对应，描述原生 UDTF，计算语义不迁入 PythonFunction/JVM/Python evaluator。它与[后续 UDTF 逻辑承接基类](catalyst-logical-plan.md#optimized-integrity)区分表达式分类和计划承接职责。具体原生函数绑定必须提供正确分类，并在结构参数中保留原生调用身份、必要 call-site/seed 区别；不能把所有同名 volatile 调用视为结构相等，也不能在本规则把源结构相等偷换成语义等价。完整原生函数描述与身份冻结仍待接线，不由元信息夹具证明。分类不能靠函数字符串命名、是否叶子或全局 volatility 猜测来替代。

Spark Nondeterministic 的 initialize/evalInternal/JVM 求值状态不是 C++ 规划器职责；Task 局部初始化、函数求值、状态和恢复后重执行由 DuckDB backend 承接。该规划合同仍限于已准入的函数、seed/partition 环境及初始化路径。实际读取 NondeterministicSuite 的 MonotonicallyIncreasingID/SparkPartitionID/InputFileName 运行主题，未复制这些值实现，也未运行 JVM suite。native random 的类型/volatile/foldable 事实由真实 DuckDB 绑定检查，规划测试没有计算随机值。

[catalyst_pull_out_nondeterministic](../../modules/query/catalyst/tests/pull_out_nondeterministic_test.cpp)覆盖源三个主题、Aggregate 输出及 hint、结构相同的独立表达式去重、相同结构但不同指针的输出、NamedExpression 身份、UDF/专用 UDTF、CollectMetrics/unresolved/analyzed/子查询作用域、partial-function 边界、tags、重复应用及实际 RuleExecutor 固定点测试，并以原生分组能力上下文检查改写后的 Aggregate 完整结构合法性。随机/UDF/UDTF 夹具只提供元信息，不作为内核执行或单次值求值次数的证据；生产 Analyzer 与 DuckDB Task lowering 仍未接线。

CleanupAliases 的独立规则、完整节点分支及后端依赖见[下节](#cleanup-aliases)；完整 Analyzer 批次仍待闭合。

<a id="resolve-unpivot"></a>
## ResolveUnpivot：缺省列推导与 Expand 降低

[规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_unpivot.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_unpivot.cpp)对应固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 Analyzer.ResolveUnpivot 全对象。保留源 canonical RuleId `org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveUnpivot`、UNPIVOT pruning 与 resolveOperatorsWithPruning 的向下遍历，跳过 analyzed/ineffective 范围；不进入子查询所持 LP。此规则在固定 Analyzer Resolution 固定点批次中位于 ResolvePivot 之后、ResolveOrdinalInOrderByAndGroupBy 之前；本项目尚无完整 Analyzer 批次，不能把独立规则声明为已启用分析链。

缺省推导只接受已解析的具体 AttributeReference：ids 定义而 values 缺失时，从 child.output 按完整 ExprId 集合排除 ids，其余列各成为一组；反向推导用展平 values 的集合排除子输出得到 ids。保留子输出顺序；定义为空与缺失不同，不把 Alias 或任意 NamedExpression 当作可用于推导的列。一次规则匹配完成推导后不在相同节点再降低；随后由固定点下一轮处理。

降低前按源码次序检查孩子、ids、非空 values、各值解析状态、各组宽度及 valuesTypeCoercioned。前项失败不提前读取后项，不转换错误输入类型、不增加临时 Gather。就绪节点变为 Expand：每组投影为 ids + 原生字符串 Literal 标签 + 该组 values；标签来自显式 alias、单值名字或多值名字用下划线连接。输出为 id.toAttribute、非空 VARCHAR 变量列、各值位置的新 AttributeReference；值列外层可空性取所有组 OR，计算类型和递归类型附件取第一组，根 metadata 默认为空。结构事实沿既有 Schema 附件承接，没有引入 C++ 逐行展开/求值。

保留源 zip 的阶段边界：直接构造 aliases 长度不一致的节点时，投影数按 zip 取短；输出 NULL 性仍检查全部值组。这不是 SQL 参数合法性的替代；CheckAnalysis 及前置输入规则仍须补齐。TypeCoercionBase.UnpivotCoercion 已核读；原生共同计算类型查询和 Cast 目标附件接口见下节，规则接线见下节；没有共同类型的位置继续保留原表达式，不能把该规则接入当作任意类型的 SQL 已可执行。

[catalyst_resolve_unpivot](../../modules/query/catalyst/tests/resolve_unpivot_test.cpp)验证双向推导、ExprId/顺序、新输出身份、标签与多值位置、NULL/递归注释、缺值/未解析/宽度/类型 guard、只接受真实列、alias zip、向下遍历与下一轮重访父节点、subquery/analyzed/tag 边界，并用真实 RuleExecutor 的固定点夹具验证推导→降低收敛。固定 Parser.UnpivotParserSuite 提供节点形状、DatasetUnpivotSuite 提供缺列/类型/别名与 NULL 主题，精确停止顺序和 zip 断言从固定规则源码推导；未运行 Spark JVM suite、PG SQL 或完整 Task。Expand 的实际原生 lowering 和生产分析链仍待接通。

<a id="unpivot-native-types"></a>
## UnpivotCoercion 的原生类型与目标 Schema 接口

固定 TypeCoercionBase.UnpivotCoercion 保持按值位置先查共同类型、再为类型不同的值增加 Alias(Cast(value, target), value.name)，没有共同类型的位置保留原值；TypeCoercionHelper.findTypeForComplex 为 Struct/Array/Map 递归合并类型/可空性，重建 Struct 字段时不自动保留旧 metadata。该规则及复杂目标 Schema 合并的当前实现见下节；原生语义服务本身不等同于完整分析链。

[find_native_unpivot_type](../../modules/engine/duckdb/src/semantic.cpp)按固定 DuckDB 2.0.0 `extension/core_functions/scalar/list/list_value.cpp` 的 UnpivotResolveTypes 使用顺序一致的 TryGetMaxLogicalType 与 NormalizeType，不执行实际值、Cast kernel 或全局 Planner。类型不兼容仅在原生 API 返回 false 时成为空结果；不完整类型明确拒绝，其余错误传播，不宽泛捕获 BinderException 当作“不适用”。查询在连接上下文内执行，遵从其原生隐式转换设置。计算类型规则不复制 Spark 的 string/decimal 数值表；这是已确定的 DuckDB 语义职责适配。还实际读取 bind_pivot.cpp 使用 unpivot_list 的入口、types.cpp 的上下文分派及固定 `test/sql/pivot/unpivot_types.test`。

[duckdb_semantics](../../modules/engine/duckdb/tests/semantic_test.cpp)将类型查询与真实 unpivot_list FunctionBinder 的返回 LIST 元素类型对照，覆盖整数/小数/NULL/日期/列表/结构/Map/多输入、无共同类型、不完整类型、空输入和隔离连接设置变化；没有通过全局关系计划查类型。Cast 的目标 Schema 附件及原生转换验证由[Cast 参考](catalyst-expressions.md)维护。计算类型与目标字段注释已通过下节 UnpivotCoercion 接线，复用既有 CastSupport 原生工厂；未知注释仍显式未知，不为了降低成功伪造空事实。

<a id="unpivot-coercion"></a>
## UnpivotCoercion 与复杂 Schema 注释合并

[UnpivotCoercion](../../modules/query/catalyst/include/lemo/catalyst/analysis/unpivot_coercion.hpp)及[实现](../../modules/query/catalyst/src/analysis/unpivot_coercion.cpp)对应固定 TypeCoercionBase.UnpivotCoercion 全对象。保持普通 resolveOperators 向下遍历，先 canBeCoercioned/!valuesTypeCoercioned，再为首组每个位置收集全部组的类型；全部目标选好后，逐值为完整类型不同的项增加新 Alias(Cast(value,target), value.name)，无共同目标的位置保留原值。ids/aliases/变量与值列名字/child 不变，analyzed 范围及持有的 subquery LP 遵循普通 AnalysisHelper 边界。错误的组宽度沿源码索引拒绝，不添加独立语法修补。

FindWiderType 从查询绑定环境注入；[上层编译器](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)使用原生共同类型查询，再承接规划注释。AnnotatedType 仅将原生 LogicalType 与已校验的 TypeAnnotations 配对，不增加类型表或计算内核；它的完整相等包括字段注释，用于源 value.dataType != target 判断。CastSupport 校验原生 Cast 工厂的 child/type/mode/绑定/解析状态，再由 Cast.with_target_annotations 附上共同目标 Schema。缺少能力、损坏工厂或引擎异常继续报错，不吞成“优化不适用”或 Gather。

[merge_common_type_annotations](../../modules/query/catalyst/src/expressions/type_annotations.cpp)以原生返回类型为前提，不选择计算类型。相同完整 Schema 保留附件，SQLNULL 不删除另一输入的类型事实；新合并 Struct 字段 metadata 按 TypeCoercionHelper.findTypeForComplex 的重建机制清空，递归子类型若未变则保留其已有事实。具名字段与原生名字对齐，TUPLE 按 ordinal 保留首个已知逻辑名字；未知 TUPLE 名字不合成为生成名。LIST/ARRAY/MAP 递归承接子附件，字段缺失/事实未知/发生原生转换而缺少非空证明时取保守可空。原生类型、字段合并及转换规则服从 DuckDB；不复制 Spark Cast.forceNullable 的计算规则，不能将该保守注释宣称为精确的全部嵌套 NOT NULL 推导。

[catalyst_unpivot_coercion](../../modules/engine/duckdb/tests/unpivot_coercion_test.cpp)通过真实 DuckDB 验证整数宽化、局部无共同类型、Alias 新身份/输出名、无回调/无效工厂拒绝、不提前求值错误输入、同 Schema/NULL/未知附件、TUPLE 空名与 metadata 重建、LIST/ARRAY/Map 递归、实际输入批次 Cast→字段抽取，并用 RuleExecutor 夹具组合 ResolveUnpivot 与 UnpivotCoercion 到 Expand 固定点。对应源码与测试依据仍为前两节列明的固定 TypeCoercionBase/Helper、DatasetUnpivotSuite 和原生 unpivot_types.test；源 SDK 为当前已校验 release 包，没有运行 Spark JVM 或 DuckDB debug 构建。完整 TypeCoercionBase/Analyzer 批次、全部类型/扩展、精确非空证明、PG/原生 Expand/完整 Task 接线仍待闭合。

全图迁移隔离分支已适配Unpivot原完整消费者：NodeFactory创建原图，Resolution Batch强Member持原ResolveUnpivot与UnpivotCoercion；公共类型/正常及坏Cast工厂采用现有确切PlanningClosure。行批次服务显式捕获受控连接和真实输入Attribute列表，保原字段身份与AttributeSeq输入域，不再捕获栈上compiler引用。保留原21处check调用（含辅助函数）、7处rejects调用及全部原字符串，实际类型查询、坏输入不提前求值、局部无公共类型、metadata/NULL/嵌套附件及tuple批次计算场景未缩减。未改产品规则、Expand降低或类型策略；collector 7edd33b12的集合操作三项记录集中构建及实际执行全部通过，含原Unpivot全部场景；不作为生产完整Unpivot接线或独立审查证据。

<a id="cleanup-aliases"></a>
## CleanupAliases

[CleanupAliases](../../modules/query/catalyst/src/analysis/cleanup_aliases.cpp)按固定 Spark 4.0.1 Analyzer.scala 完整同名对象移植：resolveOperatorsUpWithPruning(ALIAS/MULTI_ALIAS)、UnknownRuleId 及 analyzed 子树跳过。Project 输出 trimNonTopLevelAliases；Aggregate 分组 trimAliases、输出保留顶层 Alias；Window 输出、partition/order 分别处理并保留 hint；CollectMetrics 保留 name/dataframeId；Unpivot 保留 optional ids/values/aliases 及分组形状。Project 另保留本项目既有 projection_options 快照，这是 SQLConf 访问的 C++ 适配。

ObjectConsumer、ObjectProducer、AppendColumns 依靠实际类型跳过本节点编码表达式，其孩子仍按底向上遍历。其他节点按源码 transformExpressionsDown 仅删除 Alias 本身，不删除 MultiAlias；替换后访问替换结果的孩子，不重新匹配该结果根。因此嵌套 Alias 的默认分支可能需要后续规则迭代；规则不会为了加速清理改成递归 trim。新建 Project 等节点的固定点比较是结构相等，不要求返回相同指针。

实际读取固定 Analyzer.scala 同名对象、AnalysisHelper.resolveOperatorsUpWithPruning、AliasHelper 及对应节点合同；测试断言从这些源码及已有 NamedExpressionSuite metadata 场景推导，未运行上游 JVM suite。[catalyst_callable_cleanup](../../modules/engine/duckdb/tests/callable_cleanup_test.cpp)覆盖全部上述分支、编码局部跳过/孩子仍遍历、顶层身份与 struct metadata、默认遍历方向、MultiAlias 保留及 analyzed 跳过。这是独立分析规则验证；未接入完整 Analyzer/Cleanup 批次或生产 SQL。


<a id="resolve-aliases"></a>
## ResolveAliases 与 CollationRulesRunner

[ResolveAliases](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_aliases.hpp)与[实现](../../modules/query/catalyst/src/analysis/resolve_aliases.cpp)对应固定 Spark 4.0.1 Analyzer.scala 全对象；表达式依赖见 [AliasResolution](catalyst-expressions.md#alias-resolution)，节点依赖见 [Pivot](catalyst-logical-plan.md#pivot-node)。保留 canonical RuleId `org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveAliases`、UNRESOLVED_ALIAS 剪枝、resolveOperatorsUpWithPruning、analyzed/ineffective 子树跳过。底向上在孩子解析后处理 Aggregate、group list 已定义的 Pivot、Unpivot、Project、CollectMetrics；不会据名字把其他节点套入，也不进入子查询 LP。

Aggregate 只分配 outputs，groups 保留，重建时按固定源码使用默认 hint；Pivot 只分配 groups，值/aggregates 保留，不代替 ResolvePivot；Unpivot 保留 optional ids/nested values/aliases 与所有其他字段；Project 保留本项目配置快照 projection_options；CollectMetrics 保留 name/dataframeId。不能把 CleanupAliases 的清理、hint 复制机制机械移入此规则。

[CollationRulesRunner](../../modules/query/catalyst/include/lemo/catalyst/analysis/collation_rules_runner.hpp)按固定同名 Scala 文件保留 apply-default-collation → collation-type-casts 的 foldLeft 顺序，后一项消费前一项结果。ResolveAliases 先执行整个 prepass，再进入别名 pattern/analyzed 判断；`run_collation_before_alias_assignment` 按固定 SQLConf 的 RUN_COLLATION_TYPE_CASTS_BEFORE_ALIAS_ASSIGNMENT 默认 true，显式 false 才跳过。规则异常继续传播，C++ 后端接口空结果明确拒绝。

必要语义适配：两步接收真实 native 规则提供者，因为类型、函数及 collation 转换规则由 DuckDB 拥有。启用时构造器要求完整提供者，不能以空实现或自动 false 假装处理完成。runner 的次序/配置合同及 [CollationTypeCasts 的通用传播/孩子就绪门禁](#type-coercion-rule)已接入，已有[原生coercion工厂](../../modules/query/native_planning/src/catalyst_binding/catalyst_collation.cpp)，消费真实DuckDB比较binder/PushCollation；同型普通比较实际准备collation，未知/异型域拒绝。ApplyDefaultCollationToStringType已移植实际AnalysisContext.collation=None分支，保留原对象；Some（含显式binary/空串）、Command/View及表达式内View明确拒绝，完整DDL默认字符串传播仍待接。没有添加原RuleId表不存在的ID。固定 CollationTypePrecedenceSuite 的 lateral alias strength 场景只作为后续原生语义对照，不将 Spark 的 collation 类型提升表复制为 C++ 计算域。

[catalyst_resolve_aliases](../../modules/query/catalyst/tests/resolve_aliases_test.cpp)覆盖全部当前节点分支、上下遍历/孩子就绪/analyzed、无 pattern 跳过、Aggregate hint 行为、默认开启/显式关闭、两项顺序及中间输出承接、prepass 后才分配名字、缺失提供者/NULL/错误拒绝。ProbeRule 是控制流夹具，不是 native collation 证明；完整 Analyzer 批次、原生 collation 提供者、PG 及 Task 链路仍未接通。


<a id="type-coercion-rule"></a>
Window默认分析衔接沿固定CollationTypeCoercion.scala:95的case other透传精确非scalar结构角色，native ranking及WindowExpression另核当前private Definition；不调用未完成WindowSpec的scalar类型检查或填充frame/order，未知表达式仍拒绝。实际运行状态与来源统一归[Window RDD owner](rdd-core.md#native-window-rdd)。

## TypeCoercionRule、CombinedTypeCoercionRule 与 CollationTypeCasts

固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的对应如下；不复制 Spark 类型提升表或转换 kernel。

| 固定源码/类 | C++ 对应 | 关键合同 | 测试依据 |
|---|---|---|---|
| analysis/TypeCoercion.scala 的完整 TypeCoercionRule trait | [type_coercion_rule.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/type_coercion_rule.hpp)、[实现](../../modules/query/catalyst/src/analysis/type_coercion_rule.cpp) | transformUpWithBeforeAndAfterRuleOnChildren、analyzed/ineffective 剪枝、childrenResolved 门禁、只在孩子身份改变时传播类型，再对本节点表达式向上改写；完整 ExprId 映射 | 固定完整实现；TypeCoercionSuite 的 make-sure-rules-do-not-fire-early、SPARK-32638 引用更正主题已读取，后者属于 WidenSetOperationTypes 背景，不当作此 trait 的直接 suite |
| analysis/TypeCoercionBase.scala 的完整 CombinedTypeCoercionRule | 同上 | 每次构造 transform 先取各规则 transform，再对每个表达式 foldLeft；不逐项调用 plan.apply；最终引用未变时 partial function 不匹配 | 固定完整实现推导；未找到对应独立直接 suite |
| analysis/CollationTypeCasts.scala 的完整同名对象 | [collation_type_casts.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/collation_type_casts.hpp) | TypeCoercionRule 的全部传播机制；表达式 childrenResolved=false 时原样返回，否则交 CollationTypeCoercion | 固定完整实现及 TypeCoercionSuite 的早触发门禁主题；原生 collation 算法尚待提供 |

传播先从 plan.references 取 resolved Attribute，按完整 ExprId 与新 inputSet 匹配；只有完整类型或 root nullable 不同才更新本节点的 AttributeReference。native 类型含 collation，递归 Schema 附件承接 Spark 复杂 DataType 内的字段名字/NULL 性/metadata；未知附件与已知附件不同，保守地使用新输入事实。root 名字、qualifier 或 root metadata 单独变化不触发传播；更新时使用完整新输入 Attribute，而非只改一个 type 字段。没有孩子改写时不主动修补已有悬空/过时引用，不进入子查询所持 LP。

保留 canonical RuleId，包括 Combined 的 `org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CombinedTypeCoercionRule` 与 CollationTypeCasts。组合后的 partial function 依引用身份决定是否有结果，不以结构相等提前消除；正常 TreeNode 仍自行处理结构固定点。C++ closure 额外保留规则 shared ownership，以承接 Scala closure 的实例生命周期；空 train 合法，空提供者/NULL 结果明确拒绝，错误传播。原生 CollationTypeCoercion 是必填 total callback，不以 no-op 默认值宣称原生转换已完成；它属于已有 DuckDB 类型/函数职责适配，规划库不依赖引擎语义服务。

[catalyst_type_coercion_rule](../../modules/query/catalyst/tests/type_coercion_rule_test.cpp)覆盖多层类型和单独 NULL 性传播、原生嵌套附件、root 名字/metadata 不触发、未解析引用/孩子、完整 UUID、analyzed/ineffective、合法 Analyzer guard、子查询作用域、组合中间结果/一次捕获/引用判定、closure 生命周期、缺失及错误边界，并由实际 CollationTypeCasts → CollationRulesRunner → ResolveAliases 验证先转换再命名。类型变化由结构夹具显式提供，不计算行值；夹具各用独立测试 RuleId，避免不同转换共享 ineffective 状态。这不证明 Spark 的具体数值提升规则、原生 collation precedence、默认 collation DDL、完整 Analyzer 或生产 SQL 已迁入。


<a id="widen-set-operation-types"></a>
## WidenSetOperationTypes

[规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/widen_set_operation_types.hpp)与[实现](../../modules/query/catalyst/src/analysis/widen_set_operation_types.cpp)按固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 TypeCoercionBase.WidenSetOperationTypes 全对象移植：resolveOperatorsUpWithNewOutput、Except/Intersect/位置 Union 的完整 guard、先逐列查询全部目标、再逐孩子增加 Project(Alias(Cast(...)))，以及旧首孩子输出到新首孩子输出的映射。该遍历按源没有 RuleId/pattern 剪枝；analyzed、ReferenceAllColumns、父/子查询外层引用更新沿永久 QueryPlan/AnalysisHelper，不另写局部替换器。

门禁保留 childrenResolved、等宽且未 resolved；Union 另排除 byName。列目标 None 保留该列，全 None 返回原计划；已有目标但孩子没有字段变化则保留孩子，不强制 Project。改变的字段使用新 Alias ExprId 和原字段名字，Cast 及目标递归 Schema 附件来自原生服务；Except/Intersect 保留 isAll，Union 保留 children/byName/allowMissingCol，本项目已有 options 快照也保留。所有目标查询先完成再创建 Cast，错误不吞成“不适用”，不增加 Gather、行 serde 或普通算子间物化。

必要语义适配分为两个永久服务接口：独立 [find_native_set_operation_type](../../modules/engine/duckdb/src/semantic.cpp)逐输入调用固定 DuckDB 2.0.0 bind_setop_node.cpp 的 ForceMaxLogicalType，并在 can_contain_nulls=false 时调用原生 ContainsNullType/ExchangeNullType；[CatalystExpressionCompiler.find_set_operation_type](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)附加既有共同 Schema 注释合并并提供规则回调。不能复用 Unpivot 的 TryGetMaxLogicalType/NormalizeType：INTEGER/VARCHAR 是当前可见差异。是否保留 SQLNULL 是查询绑定范围参数，默认按顶层查询换成 INTEGER，包括嵌套 NULL 类型；完整 BindingEnvironment 尚待接通。类型选择、转换合法性和 Cast 求值均由 DuckDB 提供，不搬 Spark numeric/string/decimal 提升表。ForceMax 的目标仍须通过原生 Cast 绑定，不能据“找到类型”宣称任意类型组合可计算。

实际核读固定 Spark 完整对象和 buildNewChildren/getWidestTypes/widenTypes、QueryPlan.transformUpWithNewOutput/AnalysisHelper 调用，TypeCoercionSuite 的 Except/Intersect、n 路 Union、decimal 转换及 SPARK-32638 引用映射/ReferenceAllColumns 场景；固定 DuckDB bind_setop_node.cpp 的位置定型、expression_binder.cpp 的 NULL 类型处理，以及 test_union_type_cast.test/test_union_error.test。未运行上游 JVM 或原生源码测试集。

[catalyst_widen_set_operation](../../modules/engine/duckdb/tests/widen_set_operation_test.cpp)覆盖双输入/n 路结构、ALL 标志、fresh Alias/父引用、原生类型查询与 SQL 返回类型对照、真实批次 Cast 的负值/NULL/正值、NULL 范围、native 复杂 Schema、先查询后 Cast、无目标及局部无目标、byName/宽度/未解析/analyzed 门禁、服务缺失/绑定错误；同一测试用实际 RuleExecutor 验证固定点，并用对应上游的未解析 ReferenceAllColumns 夹具验证不读取危险 references 仍传递映射。测试中的单机 SQL 仅作为 DuckDB 定型 oracle，不是本项目新 LP 的完整 SQL 执行。[ResolveUnion 按名/递归补列](#resolve-union)已另行接入；完整 Analyzer、原生集合节点 lowering、PG 与分布式 Task 尚未闭合；本增量不代表整套集合算子迁移完成。

全图迁移隔离分支已适配WidenSetOperation原完整消费者：实际规则/Resolution Batch经NodeFactory创建并由Member持有，ReferenceAllColumns原未解析夹具使用现有UnaryNode托管孩子合同；类型查询/Cast及先查询后Cast的计数观察采用显式PlanningClosure捕获实际服务和owner内计数对象。保原28处check调用（含辅助函数）、6处rejects调用、全部原字符串及SQL；双输入/n路结构、ALL、fresh Alias/父映射、真实DuckDB负值/NULL批次、未解析门禁及后列失败前不构造Cast均保留。未改产品集合算子或类型策略。 不据此关闭完整Analyzer或生产集合lowering。

ResolveUnion 的完整对象及原生递归组合已接入，见下节；完整 Analyzer/CheckAnalysis、Union PP 和生产 SQL 仍待闭合。


<a id="resolve-lambda-variables"></a>
## ResolveLambdaVariables

[规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_lambda_variables.hpp)与[实现](../../modules/query/catalyst/src/analysis/resolve_lambda_variables.cpp)按固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 analysis/higherOrderFunctions.scala 同名对象移植。实际核读完整对象、SQLConf.CASE_SENSITIVE 与 ALLOW_SUBQUERY_EXPRESSIONS_IN_LAMBDAS_AND_HIGHER_ORDER_FUNCTIONS、QueryCompilationErrors 的子查询辅助及 error-conditions.json。canonical RuleId、HIGH_ORDER_FUNCTION/LAMBDA_FUNCTION/LAMBDA_VARIABLE 剪枝和 resolveOperatorsWithPruning 向下遍历保留；analyzed/ineffective 子树跳过，普通表达式不进入所持 subquery LP。

| 固定分支 | C++ 机制 |
|---|---|
| createLambda：bound LambdaFunction | 原样返回，假设已有参数正确，不重新分配 ExprId/value identity，也不补参数或重验名字 |
| createLambda：unbound LambdaFunction | 先参数数目，后 canonical 名字去重；按原名字与给定原生类型/NULL/注释创建 NamedLambdaVariable；新 LambdaFunction 按源用默认 hidden=false |
| createLambda：独立表达式 | 生成 col0/col1 参数并 hidden=true；实际计算仍留在表达式体 |
| resolve：resolved | 首先原样返回；不得把后续子查询门禁提前到此分支之前 |
| resolve：HigherOrderFunction | argumentsResolved 且 checkArgumentDataTypes 成功后，检查子查询，bind，再按原 parent map 解析普通孩子；guard 不在孩子改写后立即重跑，嵌套情形由固定点迭代完成 |
| resolve：unbound LambdaFunction | 检查子查询后保持原状，既不解析体也不暴露名字 |
| resolve：bound、非 hidden LambdaFunction | 复制 parent map 并用本层名字覆盖，再递归；同层已绑定参数重复时保留 source map 的后者覆盖行为 |
| resolve：非空 UnresolvedNamedLambdaVariable | 找到第一段名字则从实际参数起，用 ExtractValue 和配置 resolver 逐层提取字段；找不到则恢复 UnresolvedAttribute 全部原始 nameParts |
| resolve：其余（含 hidden lambda） | 用原 parent map 解析孩子；hidden 参数不进入可见名字表，允许同名外层捕获 |

必要名字语义适配：case_sensitive 默认 false、allow_subqueries 默认 false，均为查询配置快照；名字与字段比较沿当前永久 AttributeSeq 的 DuckDB 标识符策略，大小写不敏感时使用引擎 StringUtil::Lower 的 ASCII 字节规则，区分非 ASCII 名字，不复制 JVM 默认 locale 的 String.toLowerCase。固定 DuckDB 2.0.0 string_util.cpp 的 Lower/CIEquals 和 Identifier 头文件已核读。该差异限于前端/后端名字语义适配；lambda 嵌套、隐藏、覆盖、绑定次序及失败合同保留，不引入另一个名字解析阶段。

错误使用已有 AnalysisException：NUM_ARGS_MISMATCH/DUPLICATE_ARG_NAMES 保留 `INVALID_LAMBDA_FUNCTION_CALL.*`、SQLSTATE 42K0D、expectedNumArgs/actualNumArgs、args/caseSensitiveConfig 及原 lambda Origin；默认禁止的子查询保留 `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION`、0A000 和空参数。已 resolved 的表达式按源先返回，不把该规则当作全局 CheckAnalysis 或强化后的安全检查。

[catalyst_resolve_lambda_variables](../../modules/query/catalyst/tests/resolve_lambda_variables_test.cpp)按固定 ResolveLambdaVariablesSuite 的 no-op/simple/nested/hidden/重名/arity 场景扩展 C++ 合同断言，并通过实际 RuleExecutor 固定点执行。覆盖内层遮蔽、hidden 同名外层捕获、未命中转普通列、字段提取、大小写/UTF-8 策略、未绑定 dangling lambda、已绑定参数复用、类型门禁、默认/显式允许子查询、resolved 先返回及 analyzed 跳过。此测试仅为规划/分析 UT；[ArrayTransform 原生编译](catalyst-expressions.md#array-transform-native)另有组合验证。绑定环境、完整 Analyzer 批次及 PG/Task 仍未接入，没有执行上游 JVM suites。


<a id="resolve-union"></a>
## ResolveUnion 的按名对齐与递归补列

[resolve_union.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_union.hpp)与[实现](../../modules/query/catalyst/src/analysis/resolve_union.cpp)以 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 analysis/ResolveUnion.scala 全文为底稿。

| 固定源码合同 | C++ 采用与必要适配 |
|---|---|
| apply | resolveOperatorsUpWithPruning(UNION, ruleId)，childrenResolved 先行，只有 byName 进入 reduceLeft；analyzed/子查询边界沿 AnalysisHelper；原生执行不在规则中发生 |
| checkColumnNames | 两侧顶层重名检查，按 caseSensitive 配置归一化、排序后选择第一个重复名；COLUMN_ALREADY_EXISTS/42711；采用既有 DuckDB ASCII Lower 名称合同，未复制 JVM 默认 locale 的 Unicode lower |
| compareAndAddFields | 左序查找右侧第一个同名属性；结构不同才 fresh Alias，结构相同保留属性；缺列按开关补同目标类型及附件的 NULL 或报源 legacy 条件；不插 Cast，不把叶子类型差异当结构差异 |
| addFields / mergeFields | 目标字段序递归匹配/补 NULL，再按源输入序附加额外字段；可空 struct 外包 If(IsNull(col), typed NULL, newStruct)，非空 struct 不包；缺字段 FIELD_NOT_FOUND/42704；Map 内 struct 保留原列，交后续分析 |
| transformArray | 真实 NamedLambdaVariable、LambdaFunction 与 ArrayTransform，元素类型/附件/containsNull 来自输入；数组嵌套数组、struct 内数组和数组内 struct 沿同一递归处理，不删数组分支 |
| unionTwoSides | right.output.diff(rightProjectList ++ aliased) 保留结构多重集语义和额外列，由后续 CheckAnalysis 判失败；总为右侧构造 Project；allowMissing 时反向补左，仅输出属性改变才构造左 Project；产生普通位置 Union，逐对保留配置快照，无 Gather |

原生 struct 返回类型通过显式 BindNamedStruct 回调绑定，analysis 库不依赖 DuckDB 绑定服务；回调必须保留原表达式孩子并产生已解析的真实 CreateNamedStruct，服务缺失/绑定失败直接报错。PG、类型系统、计算内核和 Task 协议均未改变。[原生闭包](catalyst-expressions.md#array-transform-native)执行递归数组 body，[Literal/条件表达式附件](catalyst-expressions.md#union-schema-annotations)承接目标 Schema，[Union 输出](catalyst-logical-plan.md#union-node)按位置合并嵌套 NULL 事实。

实际核读 ResolveUnionSuite 全文及 DataFrameSetOperationsSuite 的 SPARK-35290 嵌套顺序、SPARK-35756 struct 重排/多余字段拒绝、SPARK-36546 普通/嵌套/多级数组场景；类型前置核读 DataType.equalsStructurallyByName、StructType.unionLikeMerge/mergeInternal、SchemaUtils.checkColumnNameDuplication 与 QueryCompilationErrors/错误目录。原生修正另核读固定 DuckDB 2.0.0 的 FunctionBinder 具名参数重载/候选选择、struct_pack.cpp、BoundFunctionExpression/FunctionSerializer 恢复及 struct_pack_list.test：struct_pack 使用原目录 kwargs 签名，避免旧 positional-only 副本在恢复时找不到函数；重复/空名继续用合法原生 row/TUPLE。

[catalyst_resolve_union](../../modules/engine/duckdb/tests/resolve_union_test.cpp)覆盖源重排/两侧缺列/三路 reduceLeft、错误标识/排序/大小写、叶子类型留后续并由 RuleExecutor 组合 WidenSetOperationTypes、复杂 struct 双向递归、整体 NULL guard、数组 NULL/空/NULL 元素/数组嵌套数组、Map 保留、未解析/analyzed/重复应用边界、配置/tags、Literal 附件与 Union 嵌套 NULL 事实。生成的 Project 用真实编译器转原生表达式，在独立引擎恢复并执行；它不是新 LP 的完整 Union 执行器或 PG SQL/分布式 Task 验证。完整 CheckAnalysis 和 Analyzer 批次尚未接入，不能把保留的非法 Map/额外列当作已完成错误交付。

全图迁移隔离分支已适配ResolveUnion原完整消费者：规则/计划及Resolution实际规则列表经NodeFactory/Member存储，named-struct绑定及后续WidenSetOperation类型/Cast服务显式持同一受控连接；敏感大小写及缺失服务实例仍走真实规则。保原40处check调用（含辅助函数）、3处rejects调用、全部原字符串/SQL和独立引擎恢复计算。未改按名对齐/补列、结构化错误、递归数组/struct、父输出或类型策略。 不替代完整Analyzer/生产集合执行闭合或独立审查。


<a id="rewrite-distinct-aggregates"></a>
## RewriteDistinctAggregates

实际核读固定 Spark 4.0.1 `optimizer/RewriteDistinctAggregates.scala` 全文及 `RewriteDistinctAggregatesSuite.scala` 全文。[规则接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp)与[实现](../../modules/query/catalyst/src/optimizer/rewrite_distinct_aggregates.cpp)归 lemo_catalyst_optimizer，直接消费永久 Aggregate/Expand、AggregateExpression/Function、ExpressionSet、属性身份与原 RuleExecutor。按源 transformUpWithPruning(AGGREGATE) 执行，使用 unknown RuleId，不向源未注册的 RuleIdCollection 添伪条目。

单个无 FILTER 的 DISTINCT 集合通常原样返回，即使同时有普通聚合；语义等价参数经 ExpressionSet 分组后仍是单组也不展开。多集合、带 FILTER 的 DISTINCT、全局且存在参数全 foldable 的 DISTINCT 生成外 Aggregate → 内 Aggregate → Expand。全 foldable 集合至少展开第一个参数，防止 COUNT(DISTINCT 1) 等在空输入时被错误处理；其函数本身保留常量参数。这个规则提供关系分解，不实现任何聚合值计算。

### 身份、布局及相等合同

- Expand 输出依序为 grouping attributes、DISTINCT 参数属性、非 NULL INTEGER gid、DISTINCT filter 属性、普通参数/filter 属性。DISTINCT、filter、regular 中间属性均 fresh 且 nullable=true，不复用原 Attribute，避免 regular 误绑定到 DISTINCT 分支置 NULL 的槽位。grouping 已命名项保留 toAttribute，其余按原 SQL 名字/type/nullable 建新属性；重复和顺序不删。
- DISTINCT 集合使用语义 ExpressionSet；跨集合参数列表、regular 参数/filter 列表使用结构 distinct；canonicalized DISTINCT key 后再做结构 lookup，且 foldable key 不进入替换表。filter 收集不去重，重复 filter 仍有独立属性和 Max alias，结构 lookup 最后项胜出。最终先线性查非 foldable grouping 的 semanticEquals，再查结构 transformations；不能把全部表统一为一种相等关系。
- DISTINCT 每组用 gid=组号筛选，原 FILTER 则先在内层对同一值组做 Max，再与 gid 条件 AND；表达“至少一行满足过滤”，不能随意取某一行。DISTINCT wrapper copy 保留原 mode/resultId，改函数输入、isDistinct=false 和新 FILTER。
- regular 判据精确为 `!isDistinct && aggregateExpression.children.exists(!foldable)`，不改成函数参数判据；wrapper 首个孩子 AggregateFunction 本身不 foldable，所以常量/零参数普通函数也进入 regular 分支。先收集全部 regular 函数参数，再接全部 filterAttributes，结构去重后 fresh 化；FILTER 中的 Attribute 同步替换。
- 内层执行 regular operator 并用新 Alias 输出；外层 First(ignoreNulls=true) 用 gid=0 取回结果，有 patched function.defaultResult 才包 Coalesce。默认值来自函数，不按名字硬编码 COUNT=0。内层 grouping 为 G+D+gid，外层只有 G；新建两层 Aggregate 均沿源默认 hint，而非保留原 hint。

DuckDB LogicalType 与分离的 TypeAnnotations 同时沿 fresh 属性及 typed NULL 保留，承接 Spark dataType 中原有的嵌套 Schema 信息；新列 metadata 本身沿源为空。gid/NULL/Literal 只构造原生类型的规划常量，没有 C++ 行值计算或新状态 codec。C++ 组容器使用首次遇到的等价组顺序，使 gid 可重复构造；源 hash-map 顺序并非语义合同，gid 只在本次重写内部配对，不向外作为固定编号承诺。

### 原生绑定接缝与当前证据

Max、First(ignoreNulls=true)、EqualTo 由显式 query-scoped bindings 提供。规则检查返回函数的孩子、类型/annotations 与 resolved 状态，以及等值描述的原生 binding；缺失或不符明确报错，不伪造计算内核、隐式转换或 Gather。函数真正具有 Max / First 忽略 NULL 的计算语义，仍由原生提供方及其适配验证负责；[原生 Max/First 描述绑定](catalyst-expressions.md#native-aggregate-functions)已有实现与独立计算验证，默认查询上下文/优化批次的组装仍待接入。无需改写的输入不要求这些 bindings。

本轮原filtered DISTINCT场景实际报live-owner错误；源码确认`AggregateExpression::filter()`按值返回optional<Borrow>，原局部引用在临时optional析构后悬垂。现仅保存实际filter Borrow值，保持原filter身份、fresh属性、Max和最后写入映射顺序；重新核读固定Spark `29434ea` RewriteDistinctAggregates.scala:263–271，源对实际filter构造expression/attribute pair及Max不变。修复在collector `5a13399ac` 的DISTINCT聚焦复验通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-relation-rules-r3/report.json`），不改变规则资格或错误合同。

原DISTINCT聚合重写注册夹具已迁移NodeFactory：函数child/defaultResult、实际绑定闭包和FixedPoint executor均可追踪；equality捕获原受控Connection及实际input属性，不保存compiler栈引用。AggUtils metadata backend从原请求逐字段构造实际SortAggregate，观察其Member列表中的两阶段及原aggregate表达式，不把含Borrow请求装入native持久容器。原28处check、6处rejects文本计数、全部字符串预期、Expand原生向量与FILTER/身份/缺服务/错误绑定拒绝保留；不实现Max/First计算。首轮因旧Hint/规则构造编译失败；四项r2构建成功、另三项通过，本项暴露上述实际optional寿命缺陷，修复后r3原完整场景通过。三项未消费该独立helper，复用r2证据；不拼称全仓同快照通过。新包已做作者自检，未新增独立审查。

[catalyst_rewrite_distinct_aggregates](../../modules/engine/duckdb/tests/rewrite_distinct_aggregates_test.cpp) 对照专属上游 suite 的单组不变、多组 Expand、cosmetic 分组归并、SPARK-49261 常量 grouping，并补充上游 suite 未直接断言的 filtered DISTINCT Max、重复 filter 最后映射、fresh regular/distinct 身份、First/defaultResult、常量/零参数 regular、全局全常量 DISTINCT、固定点、hint 默认行为、嵌套 Struct 注释及缺失/错误绑定拒绝。真实 CatalystExpressionCompiler 和 DuckDB ExpressionExecutor 执行 Expand 的投影向量，检查值、NULL、gid 和分支隔离；聚合函数 fixture 只提供元数据，不计算 Max/First/COUNT。

上述历史测试将重写后的 Aggregate 交给 PhysicalAggregation/AggUtils，只证明当时的规则及规划交接，不证明当前完整制品或跨 Worker 执行验收。

### 默认装配与原生消费者（源码已改，未编译/运行）

[默认工厂](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)现按原 query-scoped closure 合同装配 native Max、First(ignoreNulls) 和 EqualTo。默认批次及 SparkOptimizer 的规则顺序未改；规则本体的 trigger/no-op、transformUp、FILTER Max、gid 隔离、First/defaultResult 和两层逻辑 Aggregate 保持固定上游流程。重新核读 `29434ea` 的 RewriteDistinctAggregates.scala、专属 suite、SparkStrategies.Aggregation、AggUtils 的两层/四层，以及 Count.scala 的多参数 NULL 条件；本地规则和 suite 文件 SHA256 与库存记录一致。上游测试未执行。

[绑定入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)保留完整参数元组、DISTINCT、Boolean FILTER 和既有 PG canonical builtin 指令，并接入所需的原生 Cast 参数。Analyzer/Optimizer read check 不再用整数 COUNT 的输出形状充当整个聚合族的资格；仍逐个认证私有原生定义、实际参数/FILTER 作用域、类型、ExprId 和绑定环境。入口仅接收原 PG 已承认的指令，字符串不是 OID 证明；原先的前端 namespace/OID 权威未迁移。

[物理工厂](../../modules/query/integration/src/native_read_session.cpp)把派生 grouping key 交给现有 ProjectExec 求值，保持原属性身份，再交给原 HashAggregate/AggUtils。[RDD 阶段绑定](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)按实际键元组、Partial producer、Hash/Single 分区域、opaque state 身份及 buffer occurrence 认证分组/去重与合并，不再假定一个 DISTINCT、一个参数或最后一个 DISTINCT 调用；同集合多函数和普通聚合的 PartialMerge/Partial 各保真实 mode。完整参数集合不同仍由原规则拆分，不能只凭函数名、宽度或一个 DISTINCT 标记跳过去重。最终 [Task 编译器](../../modules/query/spark_task/src/aggregate.cpp)及既有 EP/Worker 状态消费者仍负责 native export/combine/finalize；没有新增协议、执行阶段、状态权威或传输 codec。

原生 First 的 order-dependent 事实未关闭。只有从实际全局内聚合追溯到真实 Expand，验证业务分组、gid、gid=0 时其余去重键全为 NULL、键值未经输出计算替换，以及 First 的 native ignoreNulls 与绑定的 gid=0 FILTER 后，才颁发上层 Partial 的 singleton 资格；Final 必须消费该真实 Partial 的同一状态。仅保持业务分组与 gid 值的投影/排序/过滤可交接这份证明；非关键载荷可以是计算结果，First 参数也允许 FoldablePropagation 产生的常量，任意同名 Alias 或更改 gid 的计算不能替代。普通、无证明的 First 仍拒绝。分组原值恢复另由独立 First(false) 资格核对其实际 prepared grouping source 与真实 Partial，见[原生分组键准备](planning-kernel.md#native-grouping-keys)，不复用此 gid singleton 证明。 与 main 的无状态去重消费者集成时，仍先输出完整键元组，再用公开 Project 选择结果；保留无状态 SortAggregate 的排序/Complete 域证明，以及 NULL-safe Join 键的既有独立准入。

必要 DuckDB 适配：多参数 COUNT 保留 Catalyst 参数元组，沿既有 native v16 count-compatibility 语义，由原生 COUNTSTAR 和“所有参数非 NULL”的内部 FILTER 计算；Task 编译将外部 FILTER 与内部 mask 合并，不能覆盖 mask；内部 mask 的参数及公共 FILTER 只准入原生非抛错、无 volatile 且 consistent 的表达式，不从 Boolean 真值等价推定任意异常/短路行为也等价；不在 C++ 内实现计数值或 JVM buffer。新增通用 native binder 从原生空输入计算取得非 NULL defaultResult。常量 FILTER 消去全部函数后仍沿原两阶段分组/全局聚合保留行域，复用已有零列 row-witness 适配，全局空输入不丢行。

**仍未实现/未开放的域**：当前生产 Hash/native 类型与 annotations、Expand 非抛错投影及内部 FILTER 非抛错资格政策未扩成全表达式/全类型；超出现有标量 IO 域的 collation 业务类型/状态及 DISTINCT 参数转换、order-dependent 聚合（除上述已证明的 First）、不能原生绑定或不能 export/combine 的函数/对象状态仍拒绝。PG integer SUM 的既有 public-result 转换不由本次裸 aggregate binder 自动替代，返回域与 descriptor 不符仍报错。这些是剩余消费者/语义能力，不能计为完成或伪称必要的 Spark 分支删除；不支持所有 Spark UDAF，也不表示整个默认优化器已闭合。JSON/CSV 不纳入，Rand 资格门禁未改。

[真实 RDD/Worker 测试源码](../../modules/query/integration/tests/native_aggregate_rdd_execution_test.cpp)新增单 FILTER DISTINCT、多集合/多参数、重复 FILTER、普通 Max/Decimal Sum/FILTER COUNT、同集合 Count/Sum 的四阶段 no-op、全 foldable DISTINCT、NULL FILTER、无函数常量聚合的空/非空及分组/全局组合，并复用原执行器检查行袋、Exchange 域、owner 释放和同 EP 重放；原 Count-only 准入拒绝断言改为正式准入，同时保留非法槽位/类型/缺字段，补任意 First、错误 gid 过滤和丢失业务分组的真实阶段绑定拒绝。[原生函数测试源码](../../modules/engine/duckdb/tests/native_aggregate_function_test.cpp)补多参数 COUNT 的 NULL/空输入。**这些新增和受影响用例均未编译、未运行**；独立静态 review 与运行验收分开报告。


<a id="optimize-in"></a>
## OptimizeIn

[规则接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimize_in.hpp)与[实现](../../modules/query/catalyst/src/optimizer/optimize_in.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:318–348`。属于既有 lemo_catalyst_optimizer，消费永久 In/InSet、Literal、ExpressionSet 和 RuleExecutor，不安装另一套优化框架，也不负责值计算。实际核读该段全文、OptimizeInSuite 的所列场景、SQLConf 配置及 EmptyInSuite/ConstantFoldingSuite 相关断言。

LP 使用 transformWithPruning(IN,ruleId)，每个 LP 的表达式使用 transformExpressionsDownWithPruning(IN,ruleId)，均为向下遍历。保留同一个已登记 RuleId、无效规则裁剪、Origin 和 tags；不把它改为自底向上，不清除无效标记来支持同一计划中途更改配置。配置/绑定服务属于同一查询快照，测试更换阈值时使用新计划。

源分支顺序保持为：空列表统一直接 false；然后仅在列表全部 Literal 时构造 ExpressionSet 去重；去重后单项且 value/该项都不是 CreateNamedStruct **实例**时优先 EqualTo；否则去重后数量严格大于阈值才取 Literal 存储值构成 InSet；否则仅在数量减少时重建 In；其余保留原表达式。STRUCT 类型的 Literal 不因类型本身而被排除。非 Literal 的 foldable、Attribute 或 volatile 表达式不会由本规则求值或去重，volatile probe 本身也不会被擅自当作禁止结构改写的理由。

配置依据为固定 `SQLConf.scala:346–352`：conversion threshold 是 Int，默认10，**没有非负校验**。C++ 保存 int32_t 并显式处理负数，不能先转 unsigned；阈值0、负数和 Int 极值仍服从前置空列表/单项分支。历史optional Boolean及其`!ansiEnabled`默认getter已删除。In/InSet和NativeInBinding不再保存该值，NullPropagation的专属Options/服务字段及准入模式比对一并退出。原生工厂仍读取有符号conversion threshold，并在装配前后检测阈值漂移；ANSI的其他语义快照继续独立校验。

Bindings 只为新 EqualTo、去重 In、InSet 提供查询级原生准备。规则先决定完整目标描述，再校验回调保留实际操作数指针、列表代表/顺序、原始 hset backing，以及 binding_matches_input。原生服务缺失、错误返回或抛错均明确失败并向上传播，不能吞成“不适用”或改变语义；无需改写和空列表分支不要求这些服务。原 Literal.eval(EmptyRow) 在此只是读取 Literal.value，不调用任意 evaluator。[原始集合身份的 DuckDB 适配](catalyst-expressions.md#in-set-native)继续适用；此规则不实现 JVM HashSet、比较内核或 Gather。

[独立验证](../../modules/engine/duckdb/tests/optimize_in_test.cpp)通过真实永久树、原生绑定和 DuckDB 向量执行，覆盖默认/恰好阈值/11项、去重后阈值与单项优先、0/负数/Int 极值、结构构造器精确门禁、foldable/Attribute/volatile 非 Literal 保持、volatile probe 保守属性、collation 原始集合保留、ANSI×规则开关×IN/NOT IN矩阵及转换前后 NULL 结果。还验证外层 IN 先于内层改写、Project/Filter LP 遍历、Origin/tags、两层无效规则裁剪的公开回调行为，以及缺失/错误/抛错原生服务的拒绝。

SQL 原生入口在候选类型对齐后、DuckDB eager IN 资格检查完成前，使用已有的原生常量求值器证明可能抛错的确定性候选。只有成功返回同类型值时才替换为 Literal，保留类型注解和 NULL。失败的常量或未能证明安全的行相关候选继续被入口拒绝。这一步提供执行所需的资格，OptimizeIn 仍只负责可选的去重与集合选择。

RuleExecutor组合夹具保留OptimizeIn→ConstantFolding的固定点链。空列表无论规则是否启用都沿同一FALSE合同，直接规则不再生成历史If；非空NULL探针、异常/volatile候选的保护保持。固定Spark4.0.1的predicates.scala In.eval/doGenCode和InSet.eval，以及OptimizeInSuite的空列表/NULL子查询用例已重新核读；有意删除上游历史模式，保留当前分支顺序和阈值机制。固定DuckDB v2.0.0的execute_operator.cpp要求原生IN至少两个孩子，故空集合继续显式生成原生FALSE，不传入非法一孩子COMPARE_IN；in_clause_rewriter.cpp的局部比较/MARK仍归DuckDB。本次未运行上游JVM或DuckDB上游测试；DuckDB专属测试文件未取得，不宣称其测试迁移完成。

[NullPropagation](#null-propagation) 的测试另补源 OptimizeInSuite 的原四规则 FixedPoint 批次及前置 EliminateSubqueryAliases，验证 NULL/空列表和重复单项收敛，不等于源 suite 全量移植。默认 `make_native_read_optimizer_settings` 已装配真实 EqualTo/In/InSet 绑定并读取阈值，保留两个 Operator Optimization FixedPoint 批次的规则位置与顺序。前后置 read proof 对In/InSet核对已有绑定、重新取得 DuckDB 事实并编译，随后递归校验所有子表达式；未绑定、过期或被篡改的描述明确失败。原生编译继续由 DuckDB 完成，不新增逐值求值或 JVM 执行。`modules/query/native_planning/tests/optimizer_read_test.cpp::optimize_in_default_profile` 补写默认工厂/完整默认批次的阈值、去重、单项优先、ANSI×规则开关×IN/NOT IN、原生 NULL 结果、原式消费者和配置/绑定损坏边界；本次新增代码未编译、未运行，不能复用旧独立规则证据宣称默认链已验收。其余未迁批次、完整 BindingEnvironment、完整生产 CBO、生产 adapter/Stage/AQE/恢复仍未闭合。原生向量测试不等于经完整 Task 优化后的任意 UDF 副作用/求值次数或真实集群验收；本节不宣称这些已完成。

<a id="star-schema-detection"></a>
原OptimizeIn注册夹具已迁移NodeFactory/Member：原Connection与输入属性作为显式闭包捕获，FixedPoint executor通过FieldCodec保存实际绑定及ConstantEvaluator，遍历记录由受管Visits保存。有符号阈值、原生NULL等价、错误绑定与LP向下遍历继续保留；历史空列表模式断言已随配置退役迁移到单一FALSE语义、规则开/关和ANSI独立性，实际审查与运行结论以本次报告为准。

## StarSchemaDetection

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/star_schema_detection.hpp)与[实现](../../modules/query/catalyst/src/optimizer/star_schema_detection.cpp)移植固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/catalyst/.../optimizer/StarSchemaDetection.scala:25–352`。它是原 ReorderJoin 和 JoinReorderDPFilters 的统计辅助模块，返回原输入计划的星型子序列，不自己创建 Join、不执行 SQL、不安装规则。独立库归 `lemo_catalyst_optimizer`，沿已有永久 LP、StatisticsOptions、PredicateHelper、NodeWithOnlyDeterministicProjectAndFilter 和 PhysicalOperation 依赖，不增加运行库或反向依赖。

| 固定源码 | 保留机制 |
|---|---|
| 79–114 | 少于两个输入返回空；所有输入都须由确定性 Project/Filter 落到有 rowCount 的叶；按访问基数稳定降序；第二大表严格大于 ratio×最大表时拒绝 |
| 115–164 | 收集与 fact 相连的所有比较条件；统计存在及维表唯一性均扫描全局 allFactJoinCond；至少两个合格维表，fact 在前，维表保留降序 |
| 178–243 | 字段追溯只穿 Filter 和 Project.outputSet 的 semanticEquals 身份，不展开 Alias；唯一性看叶统计、完整 NDV/NULL 和 nullCount<=0，允许 rowCount=0，不看字段 nullable 标志 |
| 253–264 | 条件只收 BinaryComparison，再依次排除左侧可执行、右侧可执行、双方之外的引用；保留 Scala 严格 Seq 的逐阶段读取/异常次序 |
| 271–307 | PhysicalOperation 发现维表本地或已下推条件；仅排除顶层 IsNotNull；CBO 开且访问计划有行数才用上层估计，否则读叶行数 |
| 317–346 | reorder 输入只选具体 Inner；星型还须有 selective 维表；返回 fact 后接稳定升序的维表；其余输入由调用方处理 |

必要适配限于显式查询配置快照：StatisticsOptions 贯穿每次 stats，fact_table_ratio 默认0.9、ndv_max_error 默认0.05，CollapseProjectOptions 供 PhysicalOperation 使用。固定 SQLConf 的上述 double 配置没有范围校验，本模块也不另加。BigInt 只表示规划统计；依源码先转换 Double 再相除/比较，保留0/0、Inf/Inf产生NaN而不命中唯一性的行为，不替换成已存在的精确十进制比例工具。C++ BigInt/Double 转换是语言原语适配，超大计数的代表性边界有测试，不宣称任意值均与 JVM bitwise 一致。配置改变后仍遵守现有统计缓存失效合同，不在检测器内建立另一份缓存。

实际核读 `StarSchemaDetection.scala` 全文、`SQLConf.scala:3019–3026,3125–3137`、`StarJoinReorderSuite.scala` 和 `JoinReorderPlanTestBase.scala`。上游 suite 同时执行谓词下推、ReorderJoin、列裁剪等规则，且 helper 对 Join 不比较谓词或类型；因此它只提供所断言拓扑/输出的证据，不是 helper 单测，更不证明本地所有条件保全。[本地验证](../../modules/query/catalyst/tests/star_schema_detection_test.cpp)以源6/5/4/3/2行关系为衍生夹具，使用真实 DuckDB 比较绑定，直接验证返回计划身份/顺序、普通及NULL-safe等值、不等值与复杂条件、缺失/不完整统计、非唯一/NULL、复杂及非确定性访问、Alias新身份、CBO过滤基数与叶统计、selectivity、IsNotNull、Cross排除、并列稳定排序、配置边界、0/负数/400位计数、引用门禁的逐阶段错误次序和错误短路。另有重复字段身份的纯元数据反例，防止将源全局 exists 改写成新的图算法；这不是合法 SQL 覆盖证明。上游 JVM suites 未运行。

[ReorderJoin](#reorder-join)已作为正式规则消费本 helper，其 [Join 内谓词门禁](catalyst-expressions.md#join-predicate-eligibility)及 [ListQuery/Exists](catalyst-logical-plan.md#predicate-subqueries)前置合同已迁入。[JoinReorderDPFilters 与 CostBasedJoinReorder](#cost-based-join-reorder)已迁入独立规则/搜索；完整默认批次、生产入口及分布执行仍未闭合。


<a id="reorder-join"></a>
## ReorderJoin

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/reorder_join.hpp)/[实现](../../modules/query/catalyst/src/optimizer/reorder_join.cpp)移植固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/joins.scala:45–122`。它是基于连接条件的位置重排，不能冒称 CostBasedJoinReorder/JoinReorderDP。仍用相同 Rule、TreePattern/RuleId、ExtractFiltersAndInnerJoins、长期 Join/Filter/Project 和字段身份；不会生成执行 Task、Exchange 或 Gather。

create_ordered_join 保留源 tail recursion 的迭代写法：大于两项时，先从左到右找第一个可连接的 right，按源先排除引用完全落在左侧或右侧的非空谓词，再检查剩余引用是否在两侧输出的并集中。C++ 在同一步内复用谓词引用集合及左侧输出集合，避免为每个候选重新构造。候选判断仍包含空引用条件，谓词能否进入 Join 在选定候选后判定。以选中 right 的 Inner/Cross 标签构造新 Join；递归项的标签重置 Inner；从 rest 删除所有引用同一 right 对象的项，结构相等但不同实例的计划不随之删除。二项终结分支仅以 canEvaluateWithinJoin 分流条件，不加新的引用范围校验；两边都为具体 Inner 才保留 Inner，否则 Cross；其余谓词按原顺序放在 Filter。输入计划是否合法仍由 Analyzer/CheckAnalysis 负责，helper 不替代其作用域校验。

apply 依固定 TreeNode 委托执行 down/pruning，使用已登记的 ReorderJoin ruleId；只有多于两个输入且条件非空才重排。star 开启且 CBO 关闭时调用 StarSchemaDetection，成功后将原输入剩余项按源 tuple 结构相等规则追加，失败回到普通位置重排；CBO 开启不读 star 统计。最终按 sameOutput 检查顺序，必要时补 Project 恢复原始输出。配置是显式查询快照，不在本规则里造默认 Optimizer 或全局可变配置。

Lemo 在开启统计估算时对首对带范围条件的内连接做一项候选排序调整。若各输入都是确定性投影和过滤下的叶子，连接链上的谓词均确定、不可抛错且可在 Join 内求值，前两表有直接列间普通等号，且范围条件同时引用这两表并且不引用其他表，且右表行数大于非空左表，则优先尝试与左表有直接等值连接、带有效过滤且行数更少的输入。列裁剪在左侧内连接链插入的纯属性投影按 [CostBasedJoinReorder.extractInnerJoins](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala) 的边界展开，候选未改变顺序时保留原投影。拒绝展开含别名、表达式或产生输入属性冲突的投影。范围比较两边限直接列或已证明安全的数值扩宽，保留原绑定。行数取叶子统计，单独的 `IsNotNull` 不算有效过滤。候选内的相对次序和其余输入的相对次序均保持。沿用 Spark [StarSchemaDetection](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/StarSchemaDetection.scala) 区分本地条件和已下推过滤的做法，不假定等值键唯一，不开启 DP 搜索。仍由原有 `create_ordered_join` 分配谓词并恢复公开列序。关闭统计、禁用重排或缺少上述依据时不应用此调整。

[验证](../../modules/engine/duckdb/tests/reorder_join_test.cpp)使用真实 DuckDB 比较绑定，将普通 Inner、全 Cross、混合标签三个源例子作完整树比较，独立检查每个谓词的出现次数/原绑定身份、Join 类型和输出列顺序，不沿用忽略条件的上游星型比较 helper。还覆盖规则 guard、重跑稳定、两项四种标签、终结分支范围边界、同指针全部移除、无引用 EXISTS/常量对选序的影响、相关 EXISTS 保留 Filter，以及真实 star consumer 和 CBO 门禁。部分重复实例/越界引用 fixture 仅验证源 helper 合同，不作为合法 SQL 能力证据。

该原夹具的图对象和规则现在通过当前 owner frame 的 `NodeFactory` 构造，读取使用受检 Borrow；统计 Source 的属性、列统计和读数存于实际 traced tuple。`output()` 不读取列统计，CBO 门禁的零次统计读取断言保持；完整树、谓词出现次数、native binding 身份和引用相同/结构相等不同实例的断言均保留。此次夹具适配仅完成固定源对照和静态 diff 核对，尚未构建或运行。实际注册消费者横跨 `tests/catalyst`、`tests/duckdb` 与 `tests/native_planning`；单目录的静态盘点不作为本模块全部注册夹具已迁移或已通过的证据。

源依据实际核读 `JoinOptimizationSuite.scala:50–126` 的 extractor 直接断言及组合规则完整计划期望、`joins.scala:45–122` 与 `predicates.scala:203–222`；上游 JVM suites 未运行。尚未默认安装到完整 Optimizer，未执行 PG SQL、分布式 Join 或恢复验收；必要准备和单机计算仍由其原 owner 负责。


<a id="cost-based-join-reorder"></a>
## CostBasedJoinReorder 与 JoinReorderDP

原 `modules/engine/duckdb/tests/cost_based_join_reorder_test.cpp` 已迁移到实际 NodeFactory/同 owner frame：Source 保存 traced output/Statistics，行数修改先完整资格重建后原位发布；调试日志和默认 Literal 工厂使用真实 managed capture，未保存栈容器或原生回调里的规划对象。原三/四/五星图、weighted cost、输出全排列、重复memo稳定性、hint/unknown-stats/关闭开关和marker清理断言保留。重新核读固定 `29434ea` 的 CostBasedJoinReorder.scala 与 joinReorder/JoinReorderSuite.scala 三/四表与属性顺序主题；本包未修改产品规则；collector `fcf7ad527` 的两项集中验证均通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-join-rules-r2/report.json`），包括本CBO原断言。原54处check、8处rejects文本计数和全部原字符串预期保留；不替代生产默认族验收。

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/cost_based_join_reorder.hpp)/[实现](../../modules/query/catalyst/src/optimizer/cost_based_join_reorder.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/CostBasedJoinReorder.scala:36–496`，包括 CostBasedJoinReorder、OrderedJoin、JoinReorderDP/JoinPlan、Cost、JoinReorderDPFilters 和 JoinGraphInfo。归 `lemo_catalyst_optimizer`，复用永久 LP/ExpressionSet/AttributeSet、已接入的 Join/Project 统计和 StarSchemaDetection；不定义 SQL 计算内核或另一个全局优化器。

| 固定源码 | 采用机制 |
|---|---|
| 38–70 | CBO 与 joinReorder 双门禁；down/pruning/ruleId；无 hint、带条件的 InnerLike 或其纯 Attribute Project 为入口；按数量、阈值、条件、所有 item 行数的顺序决定是否搜索，不搜索也标记连续区域 |
| 77–113 | 左/右/当前条件顺序提取，条件归 ExpressionSet；只穿纯 Attribute Project 提取 item，但 marker 替换通过 Project 时没有该限制；OrderedJoin 是四字段 BinaryNode，output 原样拼接左右，其类型/完整条件内容均参与结构身份和 hash |
| 151–243 | 按 item index 初始化分层 memo；LinkedHashMap 的覆盖不移动原位置、严格更好才替换；等层候选从当前位置开始；搜索到最后一层唯一完整计划，并恢复源输出的结构/语义顺序 |
| 271–324 | 先拒绝 item-set 相交，再做可选星型过滤；按两侧 canEvaluate 与联合引用范围的三个 eager 阶段筛条件，不加其他 Join 谓词门禁；较深侧放左，新 Join 一律 Inner；保存本次/左/右条件，依剩余条件和 topOutput 裁剪列 |
| 345–378 | 叶 item 根成本为0且不读统计；其他 item 使用已裁剪根计划的 rowCount/size；累计中间根，最终根自身不计成本；other 的 card/size 任一为0立即返回 false，否则各自 BigDecimal 比值转 Double 后做权重几何平均，严格小于1才优于 |
| 417–487 | 独立 DP star 开关；star 与 non-star 都非空才建图；计划结构相等作 itemIndex.toMap 的键，重复键后者覆盖；先拒绝相交，再允许 union⊆star、star⊆union、union⊆non-star 或任一分类为空 |

必要语言适配：C++ 的插入保序 memo 使用 list 节点与 hash 索引，覆盖只改原节点的值；动态 `set<int32_t>` 表达源 Set[Int]，没有增加64项位图上限。迭代循环保留 tail/层次枚举语义。Cost 的 BigInt 只用于规划统计；源 BigDecimal 比例复用现有 decimal_ratio_to_double，不提前转 Double。pow 使用 native 数学原语，不宣称所有边界逐位等同 JDK Math.pow。可选 debug_log 接缝承接源完成耗时/item数/memo总状态数诊断；无运行角色日志依赖，没有第二份状态权威或搜索缓存。

配置沿固定 `SQLConf.scala:3077–3137,6254–6269,6309–6311` 的六项 typed 声明/getter接入[默认 native 工厂](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)：`spark.sql.cbo.enabled=false`、`spark.sql.cbo.joinReorder.enabled=false`、`spark.sql.cbo.joinReorder.dp.threshold=12`（>0）、`spark.sql.cbo.joinReorder.card.weight=0.7`（[0,1]，NaN不合法）、`spark.sql.cbo.joinReorder.dp.star.filter=false`、`spark.sql.cbo.starJoinFTRatio=0.9`（源无额外范围校验）。工厂统一冻结 StatisticsOptions，并供给 CTE stats、DP 与 ReorderJoin 的统计消费者；现有 evaluator/distinct-key 配置保留，不能让较早读者以另一份 CBO=false 填入首读统计缓存。两次准入均拒绝这六项的配置漂移，下一 query 的新工厂取得新值；已有迭代/排除配置的动态读取不因此改变。独立 SQLConf 默认关闭 CBO 和成本重排，[Master](../guides/deployment/cluster.md#cbo-controls) 默认开启基础 CBO 和成本重排。DP star 与启发式 starSchemaDetection 分别控制，后者未由本次打开。`planStats.enabled` 属 CatalogStatistics gate，不关闭 V2 Scan 自身的已知行数报告。

**候选成本比较。** 固定 Spark 在构造候选 Join 和必要的 Project 后比较累计成本。由于该成本只依赖两侧已有子计划的累计成本和根成本，Lemo 在确认连接边有效后就能比较。对同一输入集合，只为首个候选和后续严格更优的候选构造 Join、合并已消费条件并按原规则裁剪列。已有成本的行数或字节数为零时保留原计划，等成本时也保留原计划。枚举顺序、搜索阈值和成本公式保持不变。可选 `debug_log` 中的 `eligible pairs` 统计通过过滤且存在连接边的候选数，`joins built` 统计实际构造的 Join 数（含后来被替换的计划），`number of plans in memo` 统计各层保留的计划数（含叶节点）。

**新分支的统计依据。** 如果两个输入分别接入同一棵树，各自都有不依赖对方的连接条件，DP 却选择先将两者单独连接，Lemo 会检查这条新边的[键统计和唯一性](catalyst-logical-plan.md#join-estimation)。若没有可用的双侧键计数，也无法证明任一侧连接键唯一，则保留原区域。其他边的统计不能代替该边。原有输入对和只有一条接入路径的普通链不触发保护。

**利用额外连接键。** 固定 Spark 的 `CostBasedJoinReorder.scala` 在 `buildJoin` 中检查连接图和可用条件。Lemo 在原计划的一对直接相连输入 A、B 上检查另一种机会。若 X、Y 分别直接接入 A、B 且不同时连接两侧，并且 X 和 Y 之间有直接列等号，则该区域可以先分别连接 A 与 X、B 与 Y，在两侧相遇时同时使用原键和附加键。两个输入都接在 A 一侧，或只有非等值附加条件时，不据此改变搜索。

在这样的区域内，判断独立接入时要求两输入都能单独连接到更早的同一棵子树。若该子树本身是连接，枚举两输入候选时就限制缺乏键依据的新边。该边不能单独促成连接，其条件仍参与列裁剪，在两侧相遇时同时求值。若公共子树只有单个输入，两条接入边可能对称，只在搜索后检查选中结果，避免同时排除两条边。若受限后没有完整候选或顺序不变，则保留原区域并[记录原因](query-parameters.md#optimizer-controls)。检查沿用区域提取的输入身份和纯属性投影边界，无额外扫描或统计预热。独立调用 `JoinReorderDP::search` 时没有原计划，不施加这项限制。

**避免过早携带宽列。** 当原先直接相连的两个输入在 DP 结果中分别先与其他输入连接，再由两个复合分支相接，且原连接缺少可用的双侧键计数和键唯一性时，行数乘积回退可能掩盖投影后的行宽代价。Lemo 在搜索后对两个方向分别检查，沿用 `EstimationUtils::get_size_per_row` 的类型布局和可用平均列长。对每个方向，用新增列宽减去裁掉的列宽，再乘以该侧原输入行数。如果结果严格超过对侧原输入的全部估算字节，且增宽侧只提前连接了没有键估算依据、没有选择性过滤的简单输入，则保留原区域。两个原输入都须有正行数，按行数单独打分时跳过。等值保留 DP 的选择。若两个分支在重新相接时各提供一个来自新增输入的列，组成额外的直接等值连接键，该键可能减少重复匹配，单纯的行宽比较不再适用。非等值条件不享受此例外。

简单输入按 `PhysicalOperation` 提取到叶节点。过滤条件沿用 Spark 4.0.1 `StarSchemaDetection.isSelectiveStarJoin` 的区分，只有 `IS NOT NULL` 不视为选择性过滤。新增的连接都是单个输入逐次接入这侧的链，链上任一连接有键统计或唯一性依据都不触发该方向的保护。该检查是本地的规划启发式，假设增宽一侧行数不变，对侧最多省去原输入的全部字节。它不预测实际匹配率或压缩率，不读取额外文件，不改变 DP 候选比较。回退会同时放弃该区域内其他改序机会，包括对侧可能有效的提前过滤。

**单输入条件保护。** 固定 Spark 的 `buildJoin` 只接收两侧均不能单独求值的条件。已有 ON 中可能保留单侧条件，例如包含可能抛错的转换的表达式，见[谓词下推](#push-predicate-through-join)。这种条件不会成为任何 DP 连接边，剩余引用可能使最终 Project 多出列。即使输出保留全部相关列，条件本身仍可能丢失。Lemo 在行数检查通过后按相同的引用范围判断：若任一合取项的引用是某个提取输入输出的子集（包括空引用常量），保留整个连续区域原有的连接和谓词位置，不尝试下推或重排。[跟踪](query-parameters.md#optimizer-controls)记录跳过原因。直接调用 `JoinReorderDP::search` 时还核对最终计划的 ExpressionSet 与输入条件集合，未消费的确定性条件导致规划错误。原有输出集合与顺序校验仍生效。

配置校验同时保留规则构造/直接搜索边界。统计未知只走源不搜索路径；真实统计、默认 Literal 提供者或接缝异常不被吞掉。公共 search 对不连通/无法生成唯一最终计划保持源断言性质的错误，不静默改成 Cartesian/Gather。普通来源条件的有效性、连接图准备和规则前置批次仍由相应 owner 负责。[配置测试](../../modules/foundation/configuration/tests/sql_conf_test.cpp)及[真实 fixed Scan→默认 SparkOptimizer 测试](../../modules/query/native_planning/tests/optimizer_read_test.cpp)新增默认 off、双开关、低成本三表选择、未知行数、阈值/star filter、六项漂移及新工厂消费断言；本增量已由CBO集中记录完成所选配置/默认Optimizer验证，不把既有 DP 算法报告扩为本次集成证据，也不宣称完整 CBO、目录统计或 PG/Task 链闭合。

[直接验证](../../modules/engine/duckdb/tests/cost_based_join_reorder_test.cpp)使用真实 DuckDB 比较绑定和源统计夹具，检查三表中间行数成本1000优于4000、四表 bushy 成本6000、纯属性投影裁剪、六种输出排列、投影叶 item、Cross→Inner、Union/Hint/Outer/非属性 Project 内的递归边界、配置关闭/阈值/未知统计短路及失败、NULL-safe 默认 Literal 贯穿。对每个结果独立检查完整条件集合、实际 Join 类型和精确输出；OrderedJoin 还验证条件身份、父节点 mapChildren 保留条件改写以及最终清除，不沿用只比较拓扑的较弱 helper。

成本/过滤的源衍生断言另覆盖 other零成本、权重0/1与非法值、400位比例、根投影统计、断开图错误、星型真值分支、结构相等索引的最后覆盖、固定输入顺序的平成本选择与重复搜索稳定、实际 memo 状态计数，以及 StarJoinCostBasedReorderSuite 的五表星型图。source 中“生成多少计划”的注释不当作上游断言；memo数是本地实际观察。特殊 marker 类型、断开图和索引重复等 helper 夹具不是合法 SQL 全覆盖证明。

实际核读完整 CostBasedJoinReorder.scala、SQLConf 上述配置、JoinReorderSuite 和 StarJoinCostBasedReorderSuite 及其共同 helper；三/四表与投影 fixture、SPARK-33935 的 Cost(300,80) vs Cost(500,30)和五表关系来自固定测试。测试多数依赖多规则批次；共同 helper 不比较 Join condition/type，JVM suites 未运行。SPARK-32687 的源码要求保序 memo，但不同输入排列得到同一计划仍是上游 TODO，本模块不作此保证。

当前仅独立规则/搜索和所列消费验证闭合。尚未安装完整默认 Optimizer、谓词下推/列裁剪等所有前置批次，未运行 PG SQL/分布式 Task、取消/恢复或性能验收；不以估算成本降低推导实际查询更快。QueryExecution、全局生产切换、AQE 和统计采集仍未闭合。


<a id="push-predicate-through-join"></a>
## PushPredicateThroughJoin

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_predicate_through_join.hpp)/[实现](../../modules/query/catalyst/src/optimizer/push_predicate_through_join.cpp)移植固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:1998–2113` 全部 Join 类型分支。规则归 lemo_catalyst_optimizer，使用已有 JoinType、PredicateHelper/原生确定性与异常事实；不根据 SQL 文本改写，不创建 Gather、Task 边界或计算内核。apply 是普通 down transform；公开 apply_locally 保留 partial function 的“未匹配”与“匹配但不变”，供 [PushDownPredicates](#push-predicate-through-non-join) 的源 orElse 组合消费。

split 先完整分出 deterministic && !throwable，再完整分左引用、右引用；空引用优先归左，残余顺序为 common ++ 不安全条件。不提前按 side 处理每个谓词，不用 ExpressionSet 去重；重复条件和各组顺序保留。WHERE 的原 ON 作为单个表达式追加在新 common 条件之后，不先展平。

| 类型 | WHERE 的单侧推送 | ON 的单侧推送 |
|---|---|---|
| Inner/Cross | 左右分别推到对应子树；common 还需 canEvaluateWithinJoin && !throwable，剩余留 Filter | 左右分别推到对应子树 |
| RightOuter | 只推右；left ++ common 留 Filter | 只推左；right ++ common 留 ON |
| LeftOuter | 只推左；right ++ common 留 Filter | 只推右；left ++ common 留 ON |
| LeftSemi | 只推左 | 左右均推 |
| LeftAnti/ExistenceJoin | 只推左 | 只推右 |
| LeftSingle | 只推左 | 先执行 split 再返回原 Join，异常/读取不可跳过 |
| FullOuter 等 | 不匹配，不读取谓词事实 | 不匹配，不读取谓词事实 |

单侧推送不调用 canEvaluateWithinJoin：例如 deterministic、不可抛错、只引用左侧的 Exists 可形成左 Filter；但包含 Exists 的跨侧 OR 不进入 ON。所有复制保留 hint；RightOuter 使用相同源类型。C++ 查询快照承接新 And 的 CommutativeOptions，普通新 Filter 沿既有默认的保守属性合同；完整 session/BindingEnvironment 接入仍由查询上下文 owner 负责。

规划图适配已完成原 PushPredicateThroughJoin 注册夹具：Facts 的元数据事件通过显式 managed Events 保持原先读取顺序；输入/策略/Planner、HintHandler、JoinSelection backend、统计 Source 与 RuleExecutor 批次均使用 NodeFactory/Member/Trace。72组 Task 前后等价及原异常顺序、LeftSingle/FullOuter门禁与556行统计交接断言保留。本包未改产品规则；collector `fcf7ad527` 的两项集中验证均通过（同上述join-rules-r2实际报告），包括本夹具全部72组原生等价、元数据与失败门禁、tracker有效调用及556行估计交接。原35处check、5处rejects文本计数和全部原字符串预期保留。r1仅因旧QueryPlanningTracker栈构造编译失败、零测试执行，补用真实NodeFactory后复验；不将其归为环境故障或替代完整默认Optimizer族。作者自检完成，依停止新增代理要求未做新独立审查，保留待审。

[验证](../../modules/engine/duckdb/tests/push_predicate_through_join_test.cpp)直接比较 WHERE/ON 九类 Join 的整树方向、条件次序、hint、原 ON 嵌套和重复条件。真实 VARCHAR→INTEGER Cast 再接原生比较，先确认 deterministic=true/throwable=true，再验证不会推送；error() 的 volatile/fallible 双重性质未被当作 throwable 单因素证明。元数据夹具还覆盖 eager 检查异常次序、非确定性对 throwable 的短路、FullOuter 不读事实和 LeftSingle 先 split。Semi/Anti 上含非法右引用的局部矩阵仅验证源 helper 分组，不宣称是 Analyzer 合法 SQL。

同一测试另以已有 SparkPlanner、JoinSelection、BasicOperators、EnsureRequirements 和 compile_native_task_region，构造一次完整 DuckDB 原生 Task 树执行推送前后计划，比较72组行袋（九类 Join 的 WHERE/ON、FALSE/NULL/空输入/重复行），并验证每个输入仅构造一次。再验证真实转换在合法值上的等价和非法值错误传播。它是 DuckDB 同后端的前后等价，不是独立 Spark 结果 oracle，也不证明真实分布式 Task 已运行。

真实 RuleExecutor 的源衍生批次进一步串联 CombineFilters/ReorderJoin/本规则与 CostBasedJoinReorder，检查源 FilterEstimation 对 `[1,10]>5` 给出的 `ceil(1000×5/9)=556` 行、最终 Join 树和 tracker 的有效规则调用。该 fixture 只提供上述交接证据，未伪装为完整默认 Optimizer。

实际核读 `Optimizer.scala:1998–2113`、`FilterPushdownSuite` 的单侧/Outer/Semi/Anti/Existence、相关 Exists、跨侧子查询和 throwable 场景，以及 `FilterPushdownOnePassSuite:34–117`。上游测试多数经过多个规则，OR 推导等其他规则行为不归本模块；JVM suites 未运行。独立 agent 已只读复核固定代码 SHA 与原始报告，使用共享 checkout，没有独立源码/机器环境。

[ColumnPruning](#column-pruning) 已在当前 native 批处理 LP 域接入；默认 Optimizer 安装、PG SQL 与多 Worker/Shuffle/恢复仍未闭合；本增量不替代这些模块的逐项移植。

<a id="push-predicate-through-non-join"></a>
## PushPredicateThroughNonJoin 与 PushDownPredicates

[NonJoin 接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_predicate_through_non_join.hpp)/[实现](../../modules/query/catalyst/src/optimizer/push_predicate_through_non_join.cpp)及[组合接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_down_predicates.hpp)/[实现](../../modules/query/catalyst/src/optimizer/push_down_predicates.cpp)采用固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:1790–1985`。实际核读两个 object、FilterPushdownSuite 的 Project/Aggregate/Window/Union/Generate/Expand/Rebalance 相关场景，以及 FilterPushdownOnePassSuite 的批次、deep Projects、Aggregate/Join 场景。后者是多规则组合，不能将整套预期归给单个 NonJoin 规则；其中 ignored 的复杂 Window partition 用例不计作支持证据。

NonJoin 使用普通向下 transform，公开 apply_locally 区分不匹配与匹配后原样返回，不额外指定 ruleId。按源先后顺序：

- Project 要求全部投影 deterministic，并拒绝条件中子查询 output 与 grandchild output 的 ExprId 交集；只检查普通条件表达式树，不递归把子查询内部隐藏列当作输出。允许条件本身非确定性，按 AliasMap 改写引用。
- Aggregate 要求全部聚合输出确定且 grouping 非空。每项先替换 alias，再判断原条件 deterministic、原引用非空、替换后引用属于输入。聚合结果 alias 不属于可替换的普通 grouping alias；alias-to-constant 可以推，裸常量不推。保留源码明确允许 throwable grouping 条件的行为。
- Window 要求 partitionSpec 全部为 AttributeReference。对全部合取项先按确定性分组，再按 partition 引用分组，剩余条件顺序为 rest ++ nonDeterministic；不依源码注释另加前缀截断。
- Union 按每个 Attribute 的 ExprId 在 union.output 的首个匹配位置映射到各分支，并校验新引用属于分支输出；只推确定性条件，保留 nondeterministic 条件。不能使用最后一次写入覆盖首位置的映射。
- 通用 Unary 白名单为 AppendColumns、Distinct、Generate、Pivot、RepartitionByExpression、Repartition、RebalancePartitions、Sort、Expand。检查的是 u.expressions 的确定性，再分阶段按条件确定性和 child.output 引用范围分组；不是 u.deterministic。新增 Filter 保守初始化原生属性，不继承失效的排序证明；原节点字段由 with_new_children 保留。

上述分支均不擅加 throwable 门禁。Python BatchEval/ArrowEval 的源码 allowlist 已保留，执行后端另列；本轮补齐 [EventTimeWatermark永久节点](#eliminate-event-time-watermark)的独立谓词分区分支，保留确定性、eventTime 引用限制及剩余谓词顺序。此处仅说明本 NonJoin 规则源码，不能外推为 Python/流式执行已接通。类型、函数与异常事实来自既有 DuckDB 绑定接缝，规则不实现计算、Gather 或物化。

PushDownPredicates 使用 FILTER/JOIN 任一模式剪枝、unknown_rule_id 和向下遍历，逐节点按 CombineFilters→NonJoin→Join 短路；返回原节点也代表已匹配，不按 fast_equals 继续后面的规则。树遍历不在当前改写根再次应用同一组合：连续 Projects 可单轮穿透，但 CombineFilters 在某层命中后，不能假设同轮又在合并根执行 NonJoin。

原NonJoin注册夹具已迁移到同owner真实NodeFactory：Facts与GeneratorMetadata保存实际traced child，Input/Inputs/Planner保存实际属性、LP/PP绑定和策略，Once批次通过受管RuleExecutor执行。原Aggregate/Window/Union/十类Unary门禁、深Project组合、NULL/重复行Task前后等价断言保留；没有新增计算后端或改变规则。collector `7eecf89d7` 的两项集中验证已通过（同上述filter-rules-r1实际报告），包括本NonJoin全部原场景；原34处check、2处rejects文本计数和全部字符串预期保留。作者自检完成，未新增独立审查；不外推未提供后端的Generator等元信息场景。

[验证](../../modules/engine/duckdb/tests/push_predicate_non_join_test.cpp)覆盖上述引用、别名、聚合常量/真实 Count、真实 throwable Cast、Window 全项分组、Union 首 ExprId 位置及越界失败、10 类 Unary、非确定性投影/普通表达式保护、Limit 拒绝、原样返回，以及真实 Once(ReorderJoin,PushDownPredicates) 深投影/短路行为。AppendColumns 使用原生 volatile callable 元信息验证 expressions 与节点 deterministic 的差别，没有执行该 callable。Generate、Pivot、Window、Script 部分是规划元信息断言，不证明对应计算后端。

Project/多层 Project、Sort、Expand 通过真实 SparkPlanner/BasicOperators→EnsureRequirements→compile_native_task_region 构造完整 DuckDB 原生 Task，比较下推前后的 NULL、重复、全排除结果，Sort 另比较顺序；输入只建立一次，不在普通算子之间导出/导入。该证据不包含 Union/Window/Script 的 Task 执行、完整默认 Optimizer、PG SQL、Shuffle 或多 Worker。上游 JVM suites 未运行，查询级规则配置安装仍待完整 Optimizer 接入。


<a id="nested-column-aliasing"></a>
## NestedColumnAliasing / GeneratorNestedColumnAliasing

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/nested_column_aliasing.hpp)及[实现](../../modules/query/catalyst/src/optimizer/nested_column_aliasing.cpp)移植固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `NestedColumnAliasing.scala` 两个 object 全文。它们保留源 extractor/helper 职责，不伪装为独立 Rule：unapply 返回匹配或不匹配，供 [ColumnPruning](#column-pruning) 在源位置消费；公开 rewrite/getAttribute helper 使用同一永久节点。ColumnPruning 已接入独立规则及批次验证，默认 Optimizer 安装仍未完成，不能以独立 helper 的结果代替生产列裁剪批次。

普通 helper 仅由 nestedSchemaPruning 控制。Project→Filter→可穿透节点保留独立形状，收集顺序为 projectList、condition、下层节点 expressions；普通穿透白名单是 Global/LocalLimit、Repartition、Sample、RepartitionByExpression、RebalancePartitions、Join、Window、Sort。Filter 不加入该白名单，以免与 PushDownPredicates 循环。裸 Aggregate/Expand 是直接剪裁目标；produced attributes 及整根访问作为排除条件。

身份合同分层保留：按 canonical 根 Attribute 的结构身份分组；父路径去冗余用 semantic_equals；随后结构 distinct，再排除含真实 AggregateFunction 的提取；计数字段时才再按 canonical 结构去重。叶字段数递归计算 Struct/Tuple、Array 元素、Map key+value，Atomic/其他=1；固定 ARRAY 不乘长度，必须严格少于整根字段数才创建 alias。只收集限定形状的 GetStructField/GetArrayStructFields；后者允许 MapKeys/MapValues 根。lambda variable 和多引用路径不做错误单根替换。

canonical extractor→Alias 使用结构 Map；root→多 Alias 使用 ExprId AttributeMap，两者不能统一。别名 `_extract_原字段名` 保留大小写；投影按原孩子输出顺序替换被剪字段，其他字段保留。新 Project 使用查询级 projection 快照；顶层保留原 Project 的 alias candidate 配置，均清除不再适用的 Empty2Null 排序证明。规则不创建 Gather、Shuffle、Task 或数据物化。

Generator helper 对 Project+Generate 使用 nestedPruningOnExpressions **OR** nestedSchemaPruning，裸 Generate 只使用后者；两独立开关均默认 true。只接受真实 Explode、PosExplode、Inline、Stack。先处理不属于 generator output 的输入字段，再对 MAP、数组套数组、非 ExplodeBase 保留该阶段结果；不会把 Inline/Stack 的输出提取错误地推入输入。裸 Generate 另将 requiredChildOutput 作为整根保护。

ExplodeBase 输出只对一个结构嵌套字段做变换；多个字段或零字段返回已有输入改写。嵌套路径收集及最终字段匹配使用源结构 set。replace_generator 先读取原 GetStructField 字段名，再递归替换，再调用 ExtractValue/resolver；不采用会破坏字段名读取的 transformUp。重建 generatorOutput 时，从新完整 elementSchema 建属性，**只保留旧 ExprId/name**：类型、nullable、metadata 来自新 schema，旧 qualifier 丢弃，再由 Generate.output 施加 qualifier/outer。列数缩短显式失败，不保留陈旧类型属性。

必要原生适配集中于已存在的字段解析器：[ExtractValue::apply](../../modules/query/catalyst/src/expressions/complex_type_extractors.cpp) 可接收显式 array_element_annotations，按原生元素类型校验，仅在输入缺少元素附件时使用，不能覆盖已有输入事实。Generator 路径将原 GetStructField.child 已有的完整结构 schema 显式带过结构→数组路径变换，因此未知输入附件但已知生成 schema 的合法描述不会新增优化异常。完全未知的 metadata 仍拒绝，不伪造空 metadata，也不吞掉真实字段/类型错误。大小写解析沿既有 native 名称比较与查询 snapshot；native STRUCT/TUPLE、LIST/ARRAY 是 Spark 抽象的后端表示。

实际核读源全文及 NestedColumnAliasingSuite 的部分字段/大小写、整根/全字段、父路径、Map、Generate、Filter、lambda/多引用、聚合排除和单输出字段案例。该 suite 的常规 Optimize 包含 ColumnPruning、CollapseProject、RemoveNoopOperators；直接 helper 案例为 Inline 的 unapply 交接，不能把所有最终形状归给单个 helper。上游 JVM suite 未运行。

原NestedColumnAliasing注册夹具已迁移：helper对象通过NodeFactory、原schema叶节点显式owner构建；GeneratorCase保存实际Borrow，生成输出的临时vector成员改持Borrow值以避免悬垂引用；真实输入/策略/Planner保存traced边。原struct路径/Generator身份及schema门禁和Sort/Project native Task对照保留，未改本helper；collector `a839e60a7` 首轮集中构建及本项实际运行通过（同上述union-columns-r1报告），原39处check、2处rejects及全部字符串预期保留。四份新迁移均完成作者自检，未新增独立审查；后续仅CombineUnions资格helper改变，三项复用首轮证据，不将不同制品拼称全仓同快照通过。

[catalyst_nested_column_aliasing](../../modules/engine/duckdb/tests/nested_column_aliasing_test.cpp)直接验证身份分层、原大小写、叶字段阈值、整根/排除属性、父路径、复杂表达式间隔、lambda/跨根/真实 native AggregateFunction 排除、MapValues 路径、Filter 形状及 Aggregate/Expand 改写。Generator 验证已知/未知附件×Explode/PosExplode、新 schema 属性重建、用户输出名、配置四组合、Inline/多字段/MAP/嵌套数组守卫、裸 Generate 必要输入保护、Stack 控制绑定保持，以及不兼容显式 schema 的失败。

普通 Project/Sort 的新旧树经过真实 SparkPlanner/BasicOperators→EnsureRequirements→完整 DuckDB NativeTaskRegion 比较 NULL struct/字段、重复和顺序；输入只建立一次。Generator 用例仅是规划/schema 合同，不包含行展开 Task、源文件 reader schema pruning、PG、Shuffle 或集群验证。默认 ColumnPruning/Optimizer 配置安装及完整规则批次仍待闭合。


<a id="column-pruning"></a>
## ColumnPruning

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/column_pruning.hpp)及[实现](../../modules/query/catalyst/src/optimizer/column_pruning.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:961–1103`。采用已登记的 ColumnPruning ruleId，主树按 AlwaysProcess 向下改写，之后在改写后的树上单独向上清理 Project→Filter→Project。清理通过 transformUpWithPruning 只遍历同时含 PROJECT 和 FILTER 的子树。清理只删除投影，因此缺少任一标记的子树不会在清理过程中产生匹配。清理用 unknown_rule_id，避免复用向下改写的无效标记。

普通和 Generator 嵌套别名改写都需要字段提取。仅当整棵当前子树含 EXTRACT_VALUE 时才进入对应助手，保留子节点排序键、过滤条件和生成器中的提取。命中后仍收集全部相关表达式中的整列引用，防止将同时使用整列与字段的输入错误裁窄。普通列裁剪和 Generate 输入索引重算不受此条件限制。

当前 native 批处理 LP 域保留源分支顺序：Project 下 Project/Aggregate 输出与 Expand 输出/各 projection 同位置剪裁；DeserializeToObject、Aggregate、Expand、MergeRows 输入剪裁；Generate 输入/未输出索引；GeneratorNestedColumnAliasing；LeftExistence 右输入；SetOperation/Distinct 保护；Union 位置剪裁；Window 结果剪裁及空节点删除；WithCTE 主计划；Leaf 保护；NestedColumnAliasing；最后通用 Project fallback。返回原树也是已匹配，保护分支不能落入 fallback。

属性需求集合按 ExprId；Expand 与 Union 中源码 Seq.contains 的位置成员判断仍用完整结构身份。Expand 不单独剪 output 而漏改每一行 projection；Union 从第一 child 的剪后输出决定各分支相同位置，不能按不同分支 ExprId 查找。Generate 先用 project references − produced + generator references 剪孩子，再在**新孩子**上按 generator references − project references 重算 unrequiredChildIndex。分组键、Join condition、Sort key、MergeRows 的隐式 row ID 等必要引用不能随上层输出删除。WithCTE 定义保持完整，仅剪主 plan。

pruned_child 保留输出次序，仅在存在多余列时插 Project；新节点使用已有查询快照并清除失效的 Empty2Null 排序证明。清理仅删除孩子输出的子集、全 AttributeReference 的内层 Project；条件中子查询 output 与底层 child.output 有交集时保留。Alias 即使复用相同 ExprId 也不属于 AttributeReference-only 清理目标。

本轮补齐 FlatMapGroupsInPandas 永久逻辑描述及按 references 裁剪孩子的分支（输出属于 producedAttributes）；另补 Project(UpdateEventTimeWatermarkColumn) 的明确不裁剪分支。[水位永久节点/原Analyzer批清理](#eliminate-event-time-watermark)继续复用。两项均为源码树改写，不开放 Pandas 或流式执行。未使用 nodeName 无操作占位。AttachDistributedSequence 及其专属裁剪分支已按范围删除。Python/流式未迁部分不计作源 object 无差异移植。

实际核读 ColumnPruning object 全文及 ColumnPruningSuite 的全部测试主体；源 suite 是 PushPredicateThroughNonJoin、ColumnPruning、RemoveNoopOperators、CollapseProject 的组合，不能将组合后的全部形状归给单规则。原ColumnPruning注册夹具已迁移：实际MergeRows/Sequence/Generator/CTE描述与四规则FixedPoint批次使用NodeFactory，输入策略/Planner保存traced LP/PP和字段身份；原Task值、NULL/重复/排序/业务名对照及关闭nested pruning合法路径保留。只适配原夹具，不改本规则；collector `a839e60a7` 首轮集中构建及本项实际运行通过（同上述union-columns-r1报告），原45处check、3处rejects及全部字符串预期保留。

[catalyst_column_pruning](../../modules/engine/duckdb/tests/column_pruning_test.cpp)直接验证上述节点、生成索引、保护与清理分支、MergeRows/序号元信息，并使用源顺序 FixedPoint(PushPredicateThroughNonJoin,ColumnPruning,RemoveNoopOperators,CollapseProject) 消费两个 Nested helper及检查幂等；该独立测试批次不代表完整默认 Optimizer。

普通 Sort/Project 和 Expand/Project 经过真实 SparkPlanner/BasicOperators→EnsureRequirements→完整 DuckDB Task，比较规则前后 NULL、重复、行数与顺序，源输入只建立一次；没有普通算子间物化。Window/Generate/MergeRows/序号及 SetOperation/CTE 部分是规划元信息验证，不代表其执行后端；源 MapPartitions 组合用例依赖 JVM encoder，未在此冒称 native 对象执行已支持。上游 JVM suite、生产 PG SQL、Shuffle、多 Worker、取消和恢复未运行。默认 Optimizer 批次与全局切换继续待闭合。


<a id="remove-noop-operators"></a>
## RemoveNoopOperators 与输出名恢复

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_noop_operators.hpp)/[实现](../../modules/query/catalyst/src/optimizer/remove_noop_operators.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:717–740` 全文接入；[SchemaUtils 接口](../../modules/query/catalyst/include/lemo/catalyst/util/schema_utils.hpp)/[实现](../../modules/query/catalyst/src/util/schema_utils.cpp)移植同版本 `sql/util/SchemaUtils.scala::restoreOriginalOutputNames` 完整函数，其他 SchemaUtils 能力不由此声明完成。

apply 使用已登记的 RemoveNoopOperators ruleId、PROJECT/WINDOW 任一模式和向上遍历。Project 只有在 child.same_output(project) 为真时进入删除候选，按原位置/属性语义身份判定，不能按显示名字、字段集合或仅列数判断。孩子为 Project 时恢复其 projectList 名称；孩子为 Aggregate 时恢复 aggregateExpressions 名称，保留 grouping/hint/child。其他孩子原样使用。只有新孩子 output 与当前 projectList 在 zip 位置上的名字全部完全相等才删除上层，否则返回当前 Project；仅大小写不同也需保护。它不假定列名对后续结果无关。

SchemaUtils helper 只对 Attribute.with_name 和 Alias.with_name 恢复名字，其他 NamedExpression 原对象保留；zip 截断沿较短序列，不加来源没有的等长断言。Alias 的子计算、ExprId、qualifier、explicit metadata 和非继承 metadata 列表继续由原 with_name 合同保留。Project 只改字段名字，沿原孩子关系保留查询级 alias projection 配置。空 windowExpressions 的 Window 直接替换为孩子；其他窗口保持。

实际核读 RemoveNoopOperators object、SchemaUtils 函数全文，以及 RemoveNoopOperatorsSuite 三个完整主题：单次向上清理连续 identity Project、连续空 Window、SPARK-36353 输出名字保持。[catalyst_remove_noop_operators](../../modules/query/catalyst/tests/remove_noop_operators_test.cpp)使用真实 Once RuleExecutor，并补 Project/Aggregate 名字恢复、叶子改名保留、字段顺序/宽度/身份反例、非 Attribute/Alias 名字无法恢复、helper zip 截断、Alias 字段/配置保留和零列 row-producing 孩子保持。窗口/Aggregate/特殊 NamedExpression 部分仅测试规划合同，不声称对应 SQL/计算执行。

[catalyst_column_pruning](../../modules/engine/duckdb/tests/column_pruning_test.cpp)现按源 ColumnPruningSuite 的四规则顺序运行真实 FixedPoint：PushPredicateThroughNonJoin→ColumnPruning→RemoveNoopOperators→CollapseProject。包括两个 Nested helper 交接、稳定性、普通 Sort/Expand 的完整 DuckDB Task 前后值/NULL/重复/顺序对照；另对计算 Alias 上方改名验证物理 Task 输出 schema 与封闭 NativeTaskRegion 投影别名一致且为期望名字，子计算通过实际执行值验证未被 identity 投影删除。固定 DuckDB 的 LogicalPlanStatement binder 会给临时 QueryResult 生成 colN 名字（已核读 bind_logical_plan.cpp）；该临时名字不充当业务 schema 的发布证据，正式 SQL 名字仍待 PG 入口验收。只有叶输入提供夹具，普通算子经过实际 Planner、必要准备及 native backend，没有 C++ 求值或算子间数据物化。

这是单规则及具名组合批次验证；完整默认 Optimizer/QueryExecution、PG adapter 与全局生产切换仍未完成。没有运行上游 JVM suites、PG SQL、Shuffle、集群或取消/恢复；不以这些通过结果宣布框架完成。


<a id="combine-unions"></a>
## CombineUnions

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/combine_unions.hpp)/[实现](../../modules/query/catalyst/src/optimizer/combine_unions.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:1566–1630` 完整 object 核对并移植当前批处理节点域，依赖既有 CollapseProject、PushProjectionThroughUnion、Distinct/Deduplicate 与相关子查询描述。本轮补齐顶层 DeduplicateWithinWatermark(Union) 的全输出 keys 分支，使用独立永久逻辑节点；flattenUnion 内仍严格只处理上游列出的 Distinct/Deduplicate，不擅自穿透嵌套水位去重屏障。流式执行仍单列。

apply 保留 UNION/DISTINCT_LIKE 模式、固定 ruleId 和向下遍历。flattenUnion 使用显式栈，逆序入栈、从左到右收集，保留分支重复及外层 byName/allowMissingCol；仅同标志 Union 才合并。普通 Union 不删除内部去重；外层 Distinct 或覆盖全部输出属性的 Deduplicate 才允许移除对应内部 Distinct/全输出 Deduplicate，部分键仍是屏障。去重键按 AttributeSet 身份比较，不按名字或列数判断。

源分支顺序保留：先尝试相邻 Project 合并，显式 alwaysInline=false、上下两层相关子查询检查；再处理去重/普通 Union，最后处理确定性 Project 穿过它们。Project(Distinct/全键 Deduplicate(Union)) 只有外层去重作用域允许时才下推；普通 Project(Union) 无此要求。复用原 helper 保留首分支 ExprId、按位置重写后续分支并给后续 Alias 新身份。源 Project(Distinct(Union)) 有非空孩子检查，而 Project(Deduplicate(Union)) 无该检查；空描述经后者进入 helper 时按源 head 的失败合同抛错，不冒充合法分析后计划。

C++ 适配只涉及不可变树复制、原生投影配置及批处理节点域：Union 改变孩子数时重建并保留配置；Project 合并保留下层配置，下推保留原配置，并清除旧 empty-to-null 语义证明。原生 Cast 仍由 DuckDB 绑定和执行；本规则不选类型、不求值、不插入 Gather 或单 task。类型统一、规则展平和物理分布准备分别由各自模块负责，不能据此断言所有类型组合或分布式 Union 已完成。

本轮集中验证中CombineUnions报`vector`异常：`all_output_keys`原先用两次按值`Deduplicate::keys()`返回的vector分别取begin/end，迭代区间不属于同一容器。现仅在同frame保存一次键快照，保原完整键集合比较及全部flattenDistinct/byName/allowMissingCol/空分支门禁；重新核读固定Spark `29434ea` Optimizer.scala的CombineUnions中`AttributeSet(keys) == u.outputSet`，上游同一集合身份语义不变。修复在collector `52f37a1d3` 的CombineUnions聚焦复验通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-union-columns-r2/report.json`）；原完整/部分Deduplicate与空分支反例保留，不改expected来接受实际异常。

原CombineUnions注册夹具已迁移：实际LP/Expr和子策略使用NodeFactory/Member，原Once→FixedPoint(5)批次使用受管RuleExecutor，Planner保存真实LP/PP绑定，逐分支Task仍走原native region。view仅在原子序列比较处显式快照，不建立另一图；保所有原顺序/重复/Distinct与Deduplicate屏障、decimal转换/相关子查询/关闭规则/逐分支SQL对照。本夹具原42处check、2处rejects文本计数及全部字符串预期保留；首轮构建成功但暴露上述真实临时容器缺陷，修复后r2聚焦通过。只证明本原场景，不认证完整SetOperation族或PG集合查询。

实际核读 CombineUnions、PushProjectionThroughUnion helper 全文及 SetOperationSuite 的嵌套顺序、投影、Distinct 作用域、非确定性、标志屏障及 SPARK-37915 类型转换案例。[catalyst_combine_unions](../../modules/engine/duckdb/tests/combine_unions_test.cpp)直接验证上述规则合同、部分键保护、相关子查询/重复消费保护、Alias 身份与配置；原生绑定的多层 decimal Cast 分别验证 Union ALL、Distinct 和 Deduplicate 下的分析后形状，转换保留在每个叶子投影，不代表完整 Analyzer 运行。真实测试现按源 SetOperationSuite 先运行 Once(EliminateSubqueryAliases)，再运行 FixedPoint(5)(CombineUnions→PushProjectionThroughUnion→PushPredicateThroughNonJoin→[PruneFilters](#prune-filters))，补别名清理、true/false 下推及空分支验证；这是该具名测试批次的组合证据，不表示完整默认 Optimizer 或 SetOperationSuite 全部案例已执行。

普通 Coalesce 的投影分支通过 SparkPlanner/EnsureRequirements→完整 DuckDB Task 实际执行，对照独立原生 SQL 的 NULL、重复值与结果；只提供叶输入，无算子间物化。本轮未执行 Union/Distinct/Deduplicate 后端、上游 JVM suite、生产 PG SQL、多 Worker、Shuffle 或取消/恢复。完整默认 Optimizer/QueryExecution 与生产入口切换仍待完成。


<a id="prune-filters"></a>
## PruneFilters

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/prune_filters.hpp)/[实现](../../modules/query/catalyst/src/optimizer/prune_filters.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:1753–1783` 完整 object 移植。实际核读该 object、PruneFiltersSuite 全文、SetOperationSuite 的原批次及 SQLConf 的 `PRUNE_FILTERS_CAN_PRUNE_STREAMING_SUBPLAN` 定义；其默认 false 保留在查询级配置中。

apply 使用 FILTER 模式、已登记 ruleId 及原向下遍历。先删除 literal Boolean true 的 Filter，无论孩子是否流式；任意类型 literal NULL 或 Boolean false 在 shouldApply 允许时替换为无数据 LocalRelation，完整保留孩子输出属性与 isStreaming。非 Boolean 的非空字面量不当作 false，其他可折叠表达式交给 ConstantFolding，本规则不求值。默认保留流式 false/null 子计划，只有显式兼容配置才允许替换；这仅是流式描述保护，不宣称支持流式执行。

其余 Filter 按原合取项顺序分组：仅确定性 condition 且孩子 constraints.contains(condition) 时删除。没有可删项时返回原 Filter，全部可删时返回孩子，否则按原顺序 reduce(And) 重建 Filter。采用既有 QueryPlanConstraints/ExpressionSet 身份与 native 比较资格，不自行推导新约束，不吞约束服务错误。C++ 适配是查询配置快照、必要的 native NULL-safe equality 服务和合取表达式配置；新条件保留 native 投影预算并清除旧 empty-to-null 证明。约束配置沿既有计划 lazy snapshot 合同，不在同一棵已求过约束的树上切换配置重新解释缓存。

原PruneFilters注册夹具已迁移到NodeFactory/Member/受管源批次；Native NULL-safe equality回调显式捕获原实际NativePlanningConnection资格值，按同Connection重建短生命周期compiler，不保Fixture栈引用。原33处check文本计数、全部原字符串预期、streaming/关闭约束传播/服务缺失后重试及native Task合同保留。未改本规则；collector `73f433a7b` 四项集中构建及本PruneFilters实际运行通过（同上述relation-rules-r2报告），保原全部断言和服务失败后重试边界。

[catalyst_prune_filters](../../modules/engine/duckdb/tests/prune_filters_test.cpp)验证常量顺序、typed NULL、非 Boolean/非 literal 反例、流式配置、LeftOuter 保留侧/补 NULL 侧、Union 位置约束、Inner Join 多约束和反向等式、部分/完整删除、剩余项顺序、非确定性保护及独立树上的关闭配置。另检查 native 约束服务缺失的错误透传、补服务后 lazy 计算可重试；非确定性条件无需读取该服务。测试使用真实 Filter/Project/Join/Union 约束，未伪造约束集合。源 PruneFiltersSuite 的 Once(EliminateSubqueryAliases)→FixedPoint(1)(CombineFilters→PruneFilters→PushPredicateThroughNonJoin→PushPredicateThroughJoin) 已用于具名组合验证；源随机/IN 案例不由自定义非确定性描述冒称原生 Rand 执行完成。

普通重复/部分过滤通过真实 SparkPlanner→EnsureRequirements→完整 DuckDB Task 前后对照，覆盖 NULL、重复值及结果；常量 true 路径也实际执行。false 生成的空 LocalRelation 在 Task 测试中由叶夹具提供空原生输入，只证明规则描述与该输入条件下的结果，不能作为正式 LocalRelation 扫描后端已接通的证据。普通算子之间没有导出/导入或物化。本轮未运行上游 JVM suites、生产 PG SQL、多 Worker/Shuffle、流式执行或取消/恢复。完整默认 Optimizer、QueryExecution 和生产切换继续待完成。


<a id="infer-filters-from-constraints"></a>
## InferFiltersFromConstraints

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/infer_filters_from_constraints.hpp)/[实现](../../modules/query/catalyst/src/optimizer/infer_filters_from_constraints.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:1492–1561` 完整 object 移植，实际核读该 object 和 InferFiltersFromConstraintsSuite 全部 402 行。依赖现有 QueryPlanConstraints、ConstraintHelper、ExpressionSet、Join 类型与原生比较资格；不在此另造约束或值计算模型。

关闭 constraintPropagationEnabled 时在遍历前返回原树；启用时按源 FILTER/JOIN 模式向下遍历，明确不传具名 ruleId。Filter 分支先取 filter.constraints，再扣除 child.constraints 和原 condition 的合取项，只将新增约束合取后放在原 condition 左侧。无新增项返回原 Filter，不把本规则改为条件简化器。

Join 的 baseConstraints 是左右约束与 ON 合取项的集合，加一遍 inferAdditionalConstraints。InnerLike/LeftSemi 两侧可补 Filter，RightOuter 只左侧，LeftOuter/LeftAnti 只右侧；其余类型不在该节点增加过滤，但向下遍历仍可处理孩子已有的 Filter。每侧候选再合并 constructIsNotNullConstraints，保留引用非空、全属本侧输出且确定性的项，扣掉本侧已有 constraints。左右计算顺序与源显式局部变量一致，保留原 Join 类型、condition 和 hint；不将 nullable 补齐侧的约束错误推到保留侧。

必要 C++ 适配是查询级 constraints/合取/新投影配置和 DuckDB 原生 NULL-safe equality 服务。已有 Filter 改写保留预算；新侧 Filter 使用查询配置，均清除旧 empty-to-null 证明。相等替换资格、CAST/null-intolerance 事实与约束 lazy snapshot 沿原生语义层和既有 ConstraintHelper，不从类型名猜等价，不吞服务错误；关闭配置不会读取服务。框架规则不求值、不插入 Gather、不变更分区或 Task。

原InferFilters注册夹具已迁移：受管选项/七规则FixedPoint批次、事实child、输入LP/PP策略及JoinSelection backend均保真实图边；NULL-safe equality使用显式受控原Connection捕获，不保存Fixture引用。原37处check、2处rejects文本计数、全部字符串预期、九类Join/关闭开关/服务错误与45组native前后等价保持；未改本规则；collector `73f433a7b` 四项集中构建及本InferFilters实际运行通过（同上述relation-rules-r2报告），包括45组native等价及实际七规则交接。

[catalyst_infer_filters](../../modules/engine/duckdb/tests/infer_filters_from_constraints_test.cpp)检查 Filter 差集与幂等、九类 Join 方向矩阵及 condition/hint 保留、原有约束/无条件/纯非等值描述、非确定性和无引用项、Alias 常量传播及缺服务错误。源 CAST 高类型常量向 cast-of-attribute 的单向替换、反向不推、嵌套字段非空层级和 SPARK-43095 Alias 稳定性也由真实原生比较绑定描述参与验证。源 suite 的真实组合包含 PushPredicateThroughJoin→PushPredicateThroughNonJoin→InferFiltersFromConstraints→CombineFilters→SimplifyBinaryComparison→BooleanSimplification→PruneFilters；本地 FixedPoint(100) 已按上述七规则顺序消费 [SimplifyBinaryComparison](#simplify-binary-comparison) 和 [BooleanSimplification](#boolean-simplification)，验证多 Join 约束传播与收敛，不声称完整源批次或默认 Optimizer 完成。

45 组原生对照为九类 Join ×（等值/等值含单侧常量/等值含非等值条件/左空/右空），含 NULL、重复与未匹配行，经过真实 Planner/JoinSelection→EnsureRequirements→完整 DuckDB Task，比较推导前后结果行袋。仅叶子提供原生输入夹具，两侧源各构造一次，普通算子间不物化；纯非等值案例只验证规则描述。此为单 Task 组合证据，未运行上游 JVM suite、生产 PG SQL、Shuffle、多 Worker、取消/恢复或默认全局入口切换。


<a id="simplify-binary-comparison"></a>
## SimplifyBinaryComparison

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/simplify_binary_comparison.hpp)/[实现](../../modules/query/catalyst/src/optimizer/simplify_binary_comparison.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:522–570` 完整 object 移植；实际核读 BinaryComparisonSimplificationSuite 全部 265 行。其测试 Optimize 还包含 InferFiltersFromConstraints、ComputeCurrentTime、NullPropagation、ConstantFolding、BooleanSimplification 和 PruneFilters，不能把这些规则产生的全部形状归给单规则。

外层按 BINARY_COMPARISON 模式、源 ruleId 向下遍历；每个逻辑节点的表达式按同模式向上遍历，内层使用 unknown ID。notNullExpressions 按原逻辑节点惰性生成，仅取当前 Filter.condition 直接合取项中的 IsNotNull.child，不读取全局 constraints；子 Filter、OR/CASE 中的检查不能给 Project 或不受保证的条件提供证明。因此关闭约束传播不禁用显式 IsNotNull 提供的证明，仍可独立运行该规则。

源分支顺序保留：语义自等的 EqualNullSafe 先转 true；EqualTo/非严格排序在两侧非 nullable 或左侧有显式证明时转 true，严格排序转 false。随后按右 true、左 true、右 false、左 false 顺序解包 Boolean EqualTo 为原操作数或 Not；EqualNullSafe 解包还要求另一侧非 nullable。不同值或 typed NULL 的普通比较不由此做 NullPropagation；语义相等继续要求确定性和既有规范化，不把相同非确定性描述当作相等。

必要原生适配：比较必须已有匹配输入类型/排序家族的原生绑定，且该比较内核 consistent、非 volatile、不会抛错。会丢弃两个操作数的自反消去还要求操作数不抛错，避免删除 DuckDB eager 错误；Boolean 解包保留操作数及其非确定性/错误，不额外要求它 pure。这是后端语义资格，不是新的比较内核或类型表。实际核读当前 bind_comparison 生产者及固定 DuckDB v2.0.0 的 comparison_operators.hpp/vector_operations/comparison_operators.cpp；浮点 NaN 自等/严格/非严格比较按原生内核处理，不套用 C++ 默认 NaN 比较。

原SimplifyBinaryComparison注册夹具已迁移同owner NodeFactory/Member：比较/非确定性描述、真实输入策略/Planner及全部32组native Task对照保持。原26处check文本计数和全部字符串预期保留；collector `4b700fcf0` 的三项集中构建与本比较项实际运行通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-conditional-rules-r1/report.json`），未改产品规则，不认证完整默认族。

[catalyst_simplify_binary_comparison](../../modules/engine/duckdb/tests/simplify_binary_comparison_test.cpp)验证六种比较的 nullable/非 nullable 自反形状、Filter 显式证明作用域、OR 和孩子证明反例、typed NULL、未绑定/可能抛错域保护、非确定性以及 Boolean literal 两侧与先匹配。真实原生 CAST 参与 eager 错误生产者的结构保持检查，该部分不声称已执行错误 Task。32 组完整 DuckDB Task 前后对照覆盖 INTEGER/DOUBLE/BOOLEAN 六种自反比较（断言实际折叠）、Boolean 两侧 literal/NULL 场景和 Filter 上下文，含 NaN、正负零、无穷与重复值；只有叶输入为夹具，普通算子之间没有物化。

规则已接入 InferFiltersFromConstraints 的源七规则 FixedPoint 测试批次；默认 Optimizer 尚未安装。上游 JVM suites、完整组合（独立[ComputeCurrentTime](#compute-current-time)已有）、IN 子查询/随机表达式执行、PG SQL、Shuffle、多 Worker 及取消/恢复未运行，本轮不以这些局部结果宣布框架完成。


<a id="boolean-simplification"></a>
## BooleanSimplification

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/boolean_simplification.hpp)/[实现](../../modules/query/catalyst/src/optimizer/boolean_simplification.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:358–512` 完整 object 移植，实际核读 BooleanSimplificationSuite 全部 335 行。前置 PredicateHelper.buildBalancedPredicate 按同版 `expressions/predicates.scala:166–184` 迁入 [boolean_expressions.hpp/.cpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/boolean_expressions.hpp)，只有元数据树构造，不增加求值内核。

外层计划按 AND/OR/NOT 模式向下遍历，内层表达式向上遍历，两层保留 ruleId。先匹配字面量恒等/消去，再处理两个方向的补集、语义重复、八个非 nullable 吸收分支，随后公共因子与同类去重，最后处理 NOT。补集保留 If(IsNull(a), typed NULL, false/true)，不能直接把可空 a 与其否定折成常量。八个吸收分支分别检查对应单独操作数的 nullable，维持原左右位置。

And/Or 公共因子分支按源对偶实现：先拆孩子的另一种操作，按左侧原序找语义公共项；移除它们后的差集若任一为空，返回公共项合取/析取，否则把两侧差集按原顺序 reduce，再构造带公共项的式子。没有公共项才展开本类操作、以 ExpressionSet 去重；数量不变返回原式，数量改变调用平衡构造。ExpressionSet 的非确定性重复仍保留，不能用普通集合或字符串去重。buildBalancedPredicate 按每轮相邻配对并携带奇数尾项直到剩一个节点，单项不包装，空输入按源前置条件失败，不换成另一种递归分割形状。

NOT 分支保留 Boolean literal、四种严格/非严格比较取反、DeMorgan、双重否定和 IsNull/IsNotNull 互换。比较取反复用已匹配的 native ordering 家族绑定，不凭未绑定类型添加事实；操作数和原生错误仍交给 DuckDB。实际核读固定 DuckDB v2.0.0 的 `optimizer/rule/conjunction_simplification.cpp` 和 `not_comparison_simplification.cpp`，其常量 AND/OR 消去及比较取反与本次适配相符；没有添加阻断整条规则的任意 throwable 开关。合取配置通过原 CommutativeOptions 查询快照传递。

原BooleanSimplification注册夹具已迁移真实NodeFactory/受管FixedPoint和LP/PP输入策略；37类表达式×非空/三值输入、原生比较取反及可抛错/非确定性元信息域不缩减。原23处check文本计数、全部字符串预期保留；collector `4b700fcf0` 三项集中构建与本Boolean项实际运行通过（同上述conditional-rules-r1报告），未改产品规则。

[catalyst_boolean_simplification](../../modules/engine/duckdb/tests/boolean_simplification_test.cpp)逐项检查上述源首轮形状、奇数平衡树、空输入、nullable 反例、typed NULL、非确定性/语义属性身份和重复应用稳定性。37 类表达式分别在四变量的 16 种非空与 81 种三值输入上，经真实 Planner→EnsureRequirements→完整 DuckDB Task 对比原表达式、实际改写和独立预期表达式结果；另对 INTEGER/DOUBLE 的四种比较取反执行 NULL、NaN、无穷与正负零对照。自定义非确定性仅用于规则元信息反例，不声称是原生 Rand 执行。

[catalyst_infer_filters](../../modules/engine/duckdb/tests/infer_filters_from_constraints_test.cpp)已补为源 InferFiltersFromConstraintsSuite 的七规则 FixedPoint(100) 顺序：PushPredicateThroughJoin→PushPredicateThroughNonJoin→InferFiltersFromConstraints→CombineFilters→SimplifyBinaryComparison→BooleanSimplification→PruneFilters。已有多 Join 约束传播/收敛由此实际消费；这不代表源 suite 的全部案例或默认 Optimizer 已执行。NullPropagation 已独立迁入，BooleanSimplificationSuite 自身的完整 Optimize 尚未作为完整 suite 接入，组合案例的全部最终形状不能归功于本规则。

只有叶输入为原生夹具；普通算子之间没有导出/导入/物化。未运行上游 JVM suites、PG SQL、Shuffle、多 Worker、取消/恢复及生产入口切换，完整 Analyzer/默认 Optimizer/QueryExecution 继续待完成。


<a id="null-propagation"></a>
## NullPropagation

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/null_propagation.hpp)/[实现](../../modules/query/catalyst/src/optimizer/null_propagation.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:845–914` 完整 object。实际核读该段、SQLConf legacy getter、OptimizeInSuite 原批次和 NULL 子查询场景、BinaryComparisonSimplificationSuite 的 Coalesce 场景、SQL null-propagation 输入及 count golden；未运行 JVM suites。归 lemo_catalyst_optimizer，不创建新计算内核。

保留 LP 向下 transformWithPruning、表达式向上及同一 ruleId、原模式谓词：NULL_CHECK/NULL_LITERAL/COUNT/COALESCE 或同时 WINDOW_EXPRESSION+CAST+LITERAL，不额外加入 IN。表达式使用既有 before/after-children 遍历：遇到 spec 非确定或可抛错的 Window 时，在改写孩子前跳过该 Window 子树，避免先把内部 Count(NULL) 改成 scalar、再留下无效 Window；普通 Count 和其它表达式仍继续向上处理。分支依次为 Window(Cast(0L))、Count(NULL)/非 DISTINCT 非空 Count→Count(1)、IsNull/IsNotNull、NULL-safe 比较、AssertNotNull、Coalesce、IN、IN 子查询、直接 NULL child 的 nullIntolerant。Coalesce 先移除 literal NULL，再截断首个非 nullable 后缀；截断得到单项时下一轮才去壳。typed NULL 保留完整 native 类型和递归规划注释。

Count 身份及新 Count(1) 由查询级可信原生服务提供，校验新描述类型/参数/身份，保留 mode、distinct、filter、resultId；缺服务及错误服务明确失败。CountStar 不冒充源 legacy Count(empty)。零值用 BIGINT literal 经原生 CastSupport 转到原表达式类型，Window 只匹配 0L。空列表统一FALSE，与ANSI无关；旧模式及NullPropagation Options已删除。NULL-probe InSubquery 必须已绑定且只有一个 literal NULL 值；当前合同要求子查询不相关、joinCond 为空、计划 deterministic，且 foreach_with_subqueries 访问的所有计划表达式均 nonthrowing。合格时构造If(Exists(plan),NULL,false)，Exists按源生成新身份，不复制原ListQuery outerAttrs/hint。不合格保留原表达式。

必要 DuckDB 适配：比较/IN 改写要求绑定匹配；IsNull/IsNotNull 丢弃 child、Count(1) 丢弃参数、Count(NULL) 丢弃 FILTER、零 Window 丢弃 spec 时保留可能抛错的原生表达式。它们是保守资格限制，不产生 Gather。标量整段消除采用保守资格：IsNull/IsNotNull 的非空 child 还须 deterministic 且不抛错；通用 nullIntolerant→typed NULL 要求整个表达式 deterministic 且不抛错，否则保留原式。nullIntolerant 只证明结果，不能证明其它参数不会求值：固定 DuckDB `execute_function.cpp` 顺序执行参数、遇常量 NULL 才返回；项目比较通过 `BoundComparisonExpression::Create` 构造，模板函数恢复后替换实际参数，不能把 FunctionBinder 的提前 NULL 折叠推广到这些路径。已核读 Spark 固定提交的 NullPropagation、nullExpressions/Expression 及 ConstantFoldingSuite、BinaryComparisonSimplificationSuite，DuckDB 固定归档的 FunctionBinder、执行器、比较构造、Coalesce、统计 NULL 检查与相关测试。新增坏转换在 NULL 前后、非 foldable 行输入、真实 random、嵌套 NULL 检查、安全折叠及不可达分支/原四规则组合断言，复现入口为 [NullPropagation 测试](../../modules/engine/duckdb/tests/null_propagation_test.cpp)与 `native_optimizer_read` 的相关拒绝场景。volatile 场景由普通原生向量执行器消费，不走确定性常量求值接口；没有运行完整默认链或上游 suites。Count 参数/FILTER 的独立规则资格见下段；零 Window 消除已要求实际 window spec 确定且不抛错；该资格守卫的接入不扩大既有运行验证范围，也不改变默认排除。类型、函数、转换仍由 DuckDB 提供。

NULL-safe 比较与字面量 NULL 转成 IsNull 前，要求比较及实际操作数均不抛错。DuckDB 可以在原生空值检查中省略比较原本会求值的表达式。专项 `catalyst_null_safe_operand_errors` 检查两侧的转换异常；PG `null-safe-equality` 检查过滤和投影中的溢出与除零。

默认工厂的 `null_propagation.is_count` 只识别已有受管聚合描述：读取匹配的原生定义、COUNT角色和参数数量，不捕获或访问 Connection。实际 Count 绑定回调及 Cast 服务继续持有连接，不能据此把整个 NullPropagation 视为无连接规则。`native_optimizer_read` 的 `CountIdentityWithoutConnection` 从实际工厂提取独立回调和真实聚合描述，退出创建帧并 GC 后检查连接释放，再验证普通 COUNT、COUNT(*)、非 COUNT 及失配描述的识别边界；这不扩展既有 COUNT 域，也不表示已测得性能收益。

Count 的确定性资格：Count(non-null)→Count(1) 要求每个被替换参数确定且不抛错，仍保留原 FILTER、mode、distinct 和 resultId；不对保留的 FILTER 新加确定性限制。Count(literal NULL)→typed 0 要求被丢弃的 FILTER 不存在，或确定且不抛错。native CountStar 的身份区分、绑定失败及已有异常保护不变。此为独立使用规则的防御性资格；`ExprUtils::assert_valid_aggregation` 与 `FunctionResolution` 已分别拒绝非确定性聚合参数/FILTER，未证明默认 SQL 链存在该缺陷。依据固定 Spark 的 NullPropagation、Count、aggregate interfaces、ExprUtils/FunctionResolution 与 count/null-propagation SQL 测试，以及固定 DuckDB v2.0.0 的 Count 更新/统计回调、聚合参数/FILTER 输入投影、分组/全局执行和 count 测试。DuckDB 自身后续 CountStar 统计简化不由此门禁控制。新增四模式直接形状/身份、真实 random 与安全 FILTER、空/非空、分组/全局及 DISTINCT 原生对照；测试入口为 [NullPropagation 原生对照](../../modules/engine/duckdb/tests/null_propagation_test.cpp)。DISTINCT 由夹具显式传给原生 aggregate，重复非 NULL 输入辨别普通 Count=4 与 DISTINCT Count=3；未动态计数 volatile 调用次数。分析拒绝入口与实际 DISTINCT 原生执行分别验证，不能相互替代。四模式结构断言不是 PartialMerge/Final opaque state 执行证明，未扩展模式或状态合同、Window、多参数 Count 或默认接纳。

Window/InSubquery 最近补丁的配套边界如下；这些新增案例仅已编写，未编译或运行，不复用早期绿测宣称本补丁通过：

| 资格边界 | 当前实现及案例范围 | 保留的证据缺口 |
|---|---|---|
| Window spec | partition/order 的真实 volatile callable 或可抛错 AssertNotNull 阻止零 Window 消除；覆盖原 Count、直接 Cast(0L)、共享 Count 与固定点。安全非空 partition/order 仍可消除 Count(NULL) | 仅规划结构与标量零值证据，没有执行 aggregate Window backend |
| Window 内 FILTER | 安全 spec 不豁免 Count(NULL) 的 FILTER 资格；原生转换错误和真实 random 比较 FILTER 保留 AggregateExpression/Window | 没有 Window 内实际 FILTER 执行或调用次数证据 |
| 子查询表达式错误 | 直接 Project/Filter 的 native CAST，以及经 ScalarSubquery 两层、Exists 持有的计划错误，fresh IN/NOT包装均保留；安全嵌套子计划仍允许原改写 | 普通 PlanExpression::throwable 不递归 held plan，故须显式遍历；案例不执行子查询，也不证明标量多行错误已闭合 |
| 算子及外部错误 | 此 guard 仅检查表达式事实，不将扫描、I/O、权限、取消或算子自身失败等同于 nonthrowing | 这些资格未证明，默认排除继续保留，不能据本批开放完整 NULL IN SQL |

固定源码依据仍是 Spark 4.0.1 NullPropagation、PlanExpression/SubqueryExpression 与 QueryPlan 子查询遍历，以及 DuckDB v2.0.0 原生 CAST 错误事实和条件执行机制；本批复用既有源码核查与报告，没有重复构建测试或新增执行服务。

原NullPropagation注册夹具已迁移同owner NodeFactory：Cast/COUNT/evaluator/IN绑定均显式捕获原受控Connection，源IN批次只保存资格Connection，不保Fixture引用。原有scalar Task、native aggregate恢复/执行及错误描述拒绝的数据边界保留；空列表历史配置矩阵已迁移，不能再用原文本计数声明现行覆盖。collector `4d317c68c` 的三项集中构建与本NullPropagation实际运行均通过（同上述null-constant-r2报告）。首轮只因HintInfo native值误走节点工厂及旧view.at而编译失败，零测试执行；已恢复原Hint值入口与内部仍checked的[]，未放宽边界。

[catalyst_null_propagation](../../modules/engine/duckdb/tests/null_propagation_test.cpp)覆盖当前分支、空/非空及NULL矩阵、绑定失败、Count 模式/身份、Window/Assert 错误保护及源 OptimizeInSuite 的 Once 消除别名→FixedPoint(10)[NullPropagation,ConstantFolding,BooleanSimplification,OptimizeIn] 顺序。10 个标量对照场景经 SparkPlanner/EnsureRequirements/完整 NativeTaskRegion，检查原生输出类型和值；12 个聚合场景通过 PhysicalAggregation/真实 aggregate 恢复/原生 LogicalAggregate+Project，对照空/非空、分组/全局、Count(NULL)/Count(v)/CountStar 的类型、基数和结果多重集。聚合夹具不是完整 SparkPlan 聚合 Task 后端；Window/IN 子查询/assertion lowering 仍未执行。完整默认 Optimizer/Analyzer、PG 入口、Stage/Shuffle/AQE 和生产切换未完成。


**NULL-probe IN 的原生资格适配：** 固定 Spark 的 `In.eval`/codegen 遇 NULL probe 不求值列表，故源 NullPropagation 可直接折 NULL；固定 DuckDB v2.0.0 `execute_operator.cpp` 的 IN 执行会先执行各列表项。当前普通非空 In 仅在整个已绑定成员表达式 `deterministic() && !throwable()` 时折成 typed NULL，否则保留原式；资格包含原生绑定事实及实际 child 属性。`NULL IN (CAST('bad' AS INTEGER))` 与其 NOT 包装必须保留 DuckDB CONVERSION，原生 volatile 列表也不消除。空集合、InSubquery 及其它分支不变。[NullPropagation 测试](../../modules/engine/duckdb/tests/null_propagation_test.cpp)覆盖直接规则、源四规则和含 ReplaceNull 的五规则组合，保留原 Task/aggregate 场景；局部执行和独立静态审查不替代完整默认链验收。该适配依据实际核读的 Spark 4.0.1 `expressions.scala`、`predicates.scala`、`OptimizeInSuite.scala`，以及 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 的固定 DuckDB v2.0.0 源码中 `execute_operator.cpp`、表达式属性、cast 资格、IN 简化规则及相关 IN 测试；未运行上游 suites。后续 ReplaceNull 对非 foldable 不安全 NOT IN 的拒绝策略不变，NullPropagation 仍在默认排除列表；局部保护不证明完整默认链或其它消除分支资格闭合。

<a id="null-down-propagation"></a>
## NullDownPropagation

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/null_down_propagation.hpp)/[实现](../../modules/query/catalyst/src/optimizer/null_down_propagation.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:921–947` 完整 object 移植。实际核读 NullDownPropagationSuite 全文58行及其四个组合断言；未运行 JVM suite。规则保留两层 NULL_CHECK 剪枝、同一 ruleId、LP 和表达式均向下遍历，不在被替换节点上重入；嵌套 Not 需要后续轮次。

白名单严格保持 Not 与四类 ordering comparison；前提为 nullIntolerant/非空 children，比较额外要求 deterministic。IsNull 展开为按 children 原顺序左结合 Or(IsNull(child))，IsNotNull 为 And(IsNotNull(child))。Cast、ExtractValue、EqualTo、EqualNullSafe 不扩入；Not 不添加 binary 的 deterministic/throwable 限制，因为只保留原 child 的一次求值。

DuckDB 资格适配有两个独立条件：binary 比较不可抛错，避免 FILTER selection 短路改变异常求值域；同时要求 native binding 的 `non_null_inputs_produce_non_null`。后者不是 nullIntolerant 的同义词：固定 DuckDB 顶层 UNION 的活动成员 NULL 可使普通比较返回 NULL，而外层 UNION 仍非 NULL，直接拆分会改变结果。实际核读 native builtin 比较工厂、comparison_operators 的 primitive/StandardComparator/容器 validity/UnionScatter，以及 conjunction Select 的逐步 selection；真实 Task 验证该 UNION 反例。

反向非 NULL 事实由原生 compiler 生成，默认 false，参与 NativeComparisonBinding 身份/hash。只对已核原生 physical dispatch 且递归无 alias/UNION/显式 collation 的类型取候选，并核验实际所有 family 绑定的原始 operands 仍为0/1直接 BoundReference；session default collation 等隐式转换由实际树检查排除。尚未证明的包装/扩展类型保留原比较，不报能力缺失、不改成 Gather。原生转换 NULL 性质的更多证明可扩展此资格，不需要改关系规则。

原NullDownPropagation注册夹具已迁移：非确定child、输入策略/Planner和真实六规则FixedPoint均用NodeFactory/Member；批次只保存实际受控Connection并构造显式native回调，原Fixture引用已移除。原58处check、3处rejects文本计数与全部字符串预期保留，含18组native Task、16组FILTER及UNION/嵌套NULL/错误保护；未改产品规则；collector `4d317c68c` 的三项集中构建与本NullDown实际运行均通过（同上述null-constant-r2报告）。三份新迁移已完成作者自检、未新增独立审查，不外推全部类型、默认规则族或生产SQL通过。

[catalyst_null_down_propagation](../../modules/engine/duckdb/tests/null_down_propagation_test.cpp)验证四类比较/Not、嵌套遍历、排除类别、非确定性、throwable 和缺事实保护，以及源 Once EliminateSubqueryAliases→FixedPoint(50)[NullPropagation,NullDownPropagation,ConstantFolding,SimplifyConditionals,BooleanSimplification,PruneFilters] 顺序。18 个 INTEGER/DOUBLE/Boolean 原生标量 Task 场景覆盖 NULL、重复、NaN、无穷和 signed zero；比较另有16个真实 FILTER 基数对照；STRUCT/LIST 内成员 NULL 与显式 nocase 经原生 Task 对照，隐式 default collation 只验证绑定事实与结构门禁；另以 Task 验证 UNION 反例及保持、失败转换 FILTER 前后均报错。标量结果检查类型和值，FILTER 检查选中行数；未覆盖任意扩展 callback/全部原生类型、PG SQL、多分区或恢复。默认完整 Optimizer 及生产入口尚未接通。


<a id="foldable-propagation"></a>
## FoldablePropagation

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/foldable_propagation.hpp)/[实现](../../modules/query/catalyst/src/optimizer/foldable_propagation.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:963–1094` 核读并迁入当前 native 批处理 LP 域。实际核读 FoldablePropagationSuite 全部228行和 PushProjectThroughUnionSuite:26–53；未运行 JVM suites。optimizer 直接单向依赖现有 analysis 库以调用原 CleanupAliases，不另造别名清理器或值求值器。

规则是源自定义递归，不改成全树替换：Project 和非流式 Aggregate 先递归 child、用 child map 替换本节点表达式，然后仅从改写后的自身输出重新收集 Alias(child.foldable)；被 Project 丢弃的常量不继续泄漏。未知节点只优化 children、返回空 map，Union 因此成为向上传播屏障。已存在的源 Unary 白名单逐项保留 Filter/SubqueryAlias/Window/Sample/GlobalLimit/LocalLimit/Offset/Generate/Distinct/AppendColumns/RepartitionByExpression/Repartition/RebalancePartitions/Sort；原 TypedFilter/AppendColumnsWithObject 尚无 native 对应节点，本轮不声称 JVM/object 分支覆盖，也不以任意 Unary 代替白名单。

Expand 只遍历 projections，保留显式 output，并返回原 child map；特殊替换直接保留保存的 Alias，不调用 withName。普通替换仅匹配 AttributeReference，以 AttributeMap/ExprId 查找保存的 Alias.withName(reference.name)，保留 producer ExprId 及 Alias 字段。映射左后右合并、相同 ExprId 右侧胜出；该冲突行为的对抗断言不冒充合法 duplicate-resolved SQL。

Join 的源码门禁精确保留 `!left.isStreaming || !right.isStreaming`：仅两侧均流式时阻断该分支。先用完整左右 map 改写 ON，再删除向上传播中来自 nullable 一侧的项：LeftOuter/LeftSingle 右侧、RightOuter 左侧、FullOuter 双侧；InnerLike/LeftExistence 不剔除。最后统一调用 CleanupAliases 清理非顶层 Alias；不在传播规则里提前展开 literal 或运行计算。foldable 事实来自永久表达式/native 函数绑定；收集 Alias 时额外要求 child deterministic 且 nonthrowing，避免将坏转换复制进条件或跨 Limit 等消费者，并被后续裁列/合并改变原求值义务。这是原生保守资格适配；单独 FoldablePropagation 仍保留下层输出，本批不将所有原传播形状都认定为已证实的运行缺陷。

新增资格案例覆盖可能抛错的 foldable CAST 被直接/条件引用，以及 LocalLimit 两侧传播屏障；安全 literal/Coalesce、Join/NULL/Union 的原案例保留。新增断言尚未编译/运行，历史通过记录不覆盖当前补丁；没有修改默认规则排除、引入计算或改变 Limit 位置。

原FoldablePropagation注册夹具已迁移同owner NodeFactory/Member，两个真实FixedPoint executor、LP/PP输入策略及JoinSelection backend保原合同。原Join/streaming矩阵、Union Alias屏障、名字/NULL/重复/空输入Task对照保留；原Fixture三个NullPropagation helper在该TU从未调用，删除这些失效旧接口便捷方法，不把它们登记为NullPropagation迁移证据，相关规则另有原owner。collector `73f433a7b` 的四项集中构建通过，本Foldable项实际运行通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261125-planning-graph-relation-rules-r2/report.json`），原38处check、2处rejects文本计数与全部字符串预期保留；不认证NullPropagation或完整默认规则族。

[catalyst_foldable_propagation](../../modules/engine/duckdb/tests/foldable_propagation_test.cpp)覆盖 SELECT/WHERE/ORDER BY/聚合输出与分组/SubqueryAlias/Rebalance、Union 屏障、Expand 输出保护、九种 Join 描述、streaming OR 真值矩阵、SPARK-32635 隐藏同 ExprId 作用域及 SPARK-48419 消费者名字；源 FixedPoint(20) 单规则批次实际收敛，内部仍调用 CleanupAliases。另补源 FixedPoint(100)[PushProjectionThroughUnion,FoldablePropagation] 组合，验证 SPARK-25450 分支 Alias 独立与右侧常量传播。

原生验证为7种 Join×双方非空/左空/右空共21个封闭 Task 对照，显式使用 Shuffle Hash 提示隔离传播机制；检查输出类型与结果多重集，含重复行和外连接 NULL。12个 Project/Filter 场景覆盖 literal/typed NULL/foldable Coalesce、空/非空输入。Union 组合只有两个分支独立 Task 与预期值对照，未执行完整 Union 后端；聚合本轮只有永久树改写断言，未扩称完整聚合 Task 验证。完整默认 Optimizer/Analyzer、生产 SQL 入口、Shuffle 多分区、AQE/恢复及任意 UDF 副作用未由本增量证明。


<a id="optimize-rand"></a>
## OptimizeRand：完整源码候选

[规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimize_rand.hpp)与[实现](../../modules/query/catalyst/src/optimizer/optimize_rand.cpp)翻译固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [OptimizeRand.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/OptimizeRand.scala) 全部58行，核读同名 Suite 全部164行。完整保留三个模式同时满足的 transformAllExpressionsWithPruning、同一 ruleId、Literal-left / Rand-left 的分支顺序、swapComparison 与 eliminateRand 四比较分支；没有添加另一套随机数算法。

按源 Rand 的 `[0,1)` 合同，> 在阈值<0为true、>=1为false；>= 在阈值<=0为true、>=1为false；< 在阈值>=1为true、<=0为false；<= 在阈值>=1为true、<0为false。其余保留比较；Literal在左的 ordering 按源先交换并翻转不等号，未被消除的比较也保持交换后的规范形状。EqualTo/EqualNullSafe、Randn、非DOUBLE及NULL literal不消除，NaN阈值不命中任何边界。交换保留原Rand/seed对象；若原比较已绑定，沿NativeComparisonBinding的四ordering共享同型事实保留附件，不改变输入类型或换用执行函数。

规则已由 default_batches 的 Operator 组装配，读取 OptimizerServices.random_range；当前基础 native 工厂未供给该资格服务，因此真实 Rand 比较保持原式。fixture 的显式排除配置另行保留，不能据此宣称生产工厂默认排除整条规则。[Rand原生前置能力](catalyst-expressions.md#rand-native-prerequisite)仍拥有 seed/partition/重执行、范围及求值消除资格的缺口。

**2026-12-07 核对结论。** 已读本地 random_expressions、ResolveRandomSeed、OptimizeRand/default_batches、native settings、query scalar/compiler/read proof，以及固定 Spark 4.0.1 的 randomExpressions.scala 和 OptimizeRand.scala。永久 Rand/Randn 与未指定种子的规划补全已有，正式 SQL registry/PG builder 到专用 Rand 的接线和 native compiler/Task provider 尚缺，read proof 未接纳该表达式族。单独安装 random_range 无法闭合执行能力。

本次实读固定 DuckDB 2.0.0 源归档的 extension/core_functions/scalar/random/random.cpp 和 src/common/random_engine.cpp：random 为无参数 VOLATILE DOUBLE；local state 从连接 RandomEngine 获取 seed，逐值调用 NextRandom。NextRandom 使用 uint64→double 后 ldexp(-64)，未以此证明 Spark 的严格半开范围。Spark 则按表达式 seed + partitionIndex 初始化局部 XORShiftRandom；两者的状态身份和初始化接缝不同。未运行任一上游测试或本地测试，不声称随机值序列或边界等价。

**实现依赖与最小后续包。** 先在原表达式 owner 核实引擎内带 seed/partition 的随机函数、Task 身份及初始化/重执行能力，再连接专用 Rand producer、compiler 与读准入，最后供给范围及消除求值资格。仅移植 OptimizeRand 的四种比较不能交付这项前置能力。此包涉及原生函数与 Task 生命周期，需要先形成固定源码依据和适配方案；当前不新增生成器、协议或执行阶段。Randn 与其他随机表达式各自保留范围。
[案例](../../modules/query/catalyst/tests/optimizer_framework_test.cpp)的 `optimize_rand_source_contracts` 按固定Spark suite和明确的端点真值表编写：四比较×双方向×9种阈值（含±0、±Inf、NaN）、原Rand/seed身份、规范比较类、Project输出身份和固定点，另含equality/NULL/type/Randn不改、嵌套And和无关计划剪枝。案例只证明待运行的规划结构断言，不冒充随机值/状态/异常、完整ConstantFolding/BooleanSimplification/PruneFilters组合或生产执行证据。未编译、未跑测试。

当前记录为“规则源码及默认装配已有，原生 producer/执行与资格未闭合”。旧候选数量和必须排除七项的历史计数退出当前结论；规则清单及其它剩余项继续由各原 owner 与 OPTIMIZER-INVENTORY 维护。

<a id="simplify-casts"></a>
## UnwrapCastInBinaryComparison：源码分支与原生资格

[候选规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/unwrap_cast_in_binary_comparison.hpp)、[实现](../../modules/query/catalyst/src/optimizer/unwrap_cast_in_binary_comparison.cpp)以 Spark **4.0.1** 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [UnwrapCastInBinaryComparison.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/UnwrapCastInBinaryComparison.scala) 为迁移基线。实际核读完整规则、同名 Suite、UpCastRule、DecimalType；不声称运行过 JVM suite。关系改写按原分支、顺序和辅助机制翻译；类型、常量求值、舍入、溢出、异常由固定 DuckDB **v2.0.0** 提供，不另写 C++ 行转换内核。

本轮范围是整条规则剩余候选实现、原生服务、调用案例及本文，不解除默认排除、不构建、不测试、不提交推送。完成条件分为源码结构、原生资格、默认接入与运行验证，不能用分支数代替整体完成度。

| Spark 原分支 / helper | 当前候选实现 | 资格或接入剩余 |
|---|---|---|
| Literal 在左的 swap / unwrap / swap | 用方向归一化并恢复 operand 次序；避免绑定不执行的中间树 | 六比较、双方向案例已编写，未运行 |
| simplifyNumericComparison / getRange | 统一 `NumericLiteral`：先比较目标域的源 min/max，再 inverse，最后 compare(value,roundtrip)；范围外、端点、精确及两舍入方向按源构造 | 别名、自定义 Cast、未知/有损列域保留原式；不扩 unsigned/HUGEINT |
| unwrapDateToTimestamp：Timestamp→Date | 使用原 [day,nextDay) 形式；DateAdd 与反向 Cast 用原生求值；可空 source 的 NULL-safe equality 保留原式 | 有限且上下界可转换、严格递增才改；无穷/边界失败保留 |
| unwrapTimestampToDate：Date→Timestamp | 已翻译午夜/非午夜的六比较分支 | **资格未闭合**：原生 DATE 全域超过 TIMESTAMP；当前 native provider 拒绝，原 Cast 完整保留，不能宣称该优化已支持 |
| Timestamp/Timestamp_NTZ 互换 | 原常量往返校验后移动转换至 Literal | 只资格 builtin TIMESTAMP/TIMESTAMP_TZ 的原生边；ICU/时区注册转换拒绝，不猜测 session 时区 |
| IN / simplifyIn | 列资格先于常量过滤；NULL 放前，精确往返项随后；无候选为 falseIfNotNull | 原生绑定、非空、全 literal；保留 legacy 标志，空输入不改 |
| InSet / simplifyIn | 与 IN 同一资格及常量服务；重建原生常量集合 | 查询级服务尚未由默认工厂装配 |

### 数值范围与语义差异

统一入口覆盖 Spark 的 signed TINYINT/SMALLINT/INTEGER/BIGINT 线性 widening、允许的 signed→FLOAT/DOUBLE、FLOAT→DOUBLE、Boolean→数值、Decimal widening、signed↔Decimal 及同类型数值 Cast。先执行源 `canUnwrapCast`/UpCastRule 资格，再检查原生 builtin 边；保留 Spark 对 INTEGER→FLOAT、BIGINT→FLOAT/DOUBLE 的拒绝。Decimal→signed 要求 scale=0 且源 precision 小于源定义的整数 Decimal precision；signed→Decimal 保留 Spark 的 3/5/10/**20** 位要求，再用 DuckDB CastIsInvertible 约束，不能直接拿 DuckDB BIGINT 的19位描述扩大源资格。Decimal→FLOAT/DOUBLE 不属于源可上转域。

`NumericEvaluation` 是 query-native 临时求值结果（窄值/端点值、minCmp/maxCmp、roundTripCmp），不保存在 LP。源 signed/Boolean/FLOAT/DOUBLE 的端点先由 DuckDB 转到目标类型，使用 ValueOperations 排序；Decimal 按 Spark 无 getRange。Boolean 的上下界也由 native Cast 实际求值：固定 DuckDB 在 DECIMAL(p,p) 中 true 的值为 10^-p，不能假设为1。FLOAT/DOUBLE 的原范围 (-Inf,NaN) 与固定 DuckDB 的 NaN 比较序一致。整数→Decimal 常量反向转换使用 DuckDB 的舍入结果，按比较原常量与往返值确定不等号，不复制 JVM 截断方式。

原 Cast、Comparison/IN 绑定必须有效，Native 模式、source 非 foldable、确定且不抛错；原生比较/IN 自身也不得抛错。DuckDB 对目标 Decimal 的 CastCanThrow 全局保守返回 true，无损列资格只在本规则证明 builtin 边，不修改全局 throwable/safe_numeric_widening。生成比较、IN、InSet 均重新 native binding，校验请求类、operand 身份、类型/绑定/确定性及异常资格。服务错误及损坏返回不能吞作不适用；真正失败的常量转换保留比较，或在已经资格的 IN 中丢掉该不可能匹配项。

此前按整数、floating、Boolean、Decimal 分别注入的可选服务暂保留构造兼容；传入统一 numeric provider 后，不退回旧分片流程。历史案例仍覆盖原限定入口；本轮整条候选入口单独覆盖统一服务，避免把旧入口的证据当成新入口已验证。

### 日期资格与失败边界

固定 DuckDB `time_casts.cpp` 的 builtin TIMESTAMP/TIMESTAMP_TZ 与 DATE 之间的转换、`cast_operators.cpp` 的转换失败，以及 `bound_cast_expression.cpp::CastCanThrow` 是语义依据。DATE→TIMESTAMP 可在合法 DATE 行值上溢出；不能因为当前 Literal 可转换就删除整个列 Cast。当前 provider 明确拒绝该方向，结构已翻译与原生资格未闭合分别记录。要扩大该方向，需先有源列范围证明或原生等价且保留错误的机制，不添加硬编码年份过滤。

Timestamp→Date 的日期加1用既有 DateAdd→native date-days binder→常量求值；恢复性执行错误只使优化不适用，绑定/配置/内部错误继续传播。TIMESTAMP/TIMESTAMP_TZ 原生 builtin 转换可常量往返；注册覆盖（包括 ICU 的时区相关转换）在调用 inverse binder 前拒绝，不用 Spark/JVM 时区实现替代 DuckDB。未核证 ICU 全域单调性、DST 缺口/重叠、不同精度 TIMESTAMP_SEC/MS/NS/TZ_NS；它们不算已确认缺陷，也未纳入已支持优化域。

### 案例、证据和接入状态

[案例 owner](../../modules/engine/duckdb/tests/simplify_casts_test.cpp)的 `unwrap_complete_rule` 组装统一 native provider；覆盖四 signed→Decimal 的舍入/端点、Decimal→四 signed、同类型 Cast、允许的 widening、Boolean 实际原生映射、六比较双方向、IN/InSet 两种 legacy 模式、NULL/NaN/无穷/整数边界，以及三个日期族的改写/拒绝；新增统一Boolean入口的反向自定义Cast拒绝及舍入比较的具体源树形状断言。预期分别来自固定 Spark suite 的改写结构与原始 DuckDB 表达式的结果/NULL；Date→Timestamp 特别断言保留可能溢出的原 Cast。新增断言只编写，**未编译、未运行**。

历史 `catalyst_simplify_casts` 的 passed 记录（`20261125-planning-graph-cast-concat-in-r2` 和 `20261125-planning-graph-registered-consumers-r5` 的单项）仅证明各自旧制品；后者总报告存在 test-failure，不是整轮通过，也不覆盖本候选。复用已有源码与报告证据，不重跑历史验证。

状态分开报告：**源码结构**已有七类顶层处理及统一数值 helper，Date→Timestamp 的原生资格仍待闭合；**默认接入**已有真实规则构造并传入native numeric/temporal literal服务，floating/Boolean/decimal等逆转换资格仍按实际provider限制；没有统一默认排除本规则。完整入口正确性仍未获当前运行证据；**验证**已完成作者静态核查和共享冻结 checkout 的独立 agent 静态 review（非源码/机器隔离），审查发现的 Boolean 逆向自定义 Cast 资格缺口已修正并复审；没有当前制品的构建或运行证据。不得将整条规则记为“已实现并验证”。

## SimplifyCasts

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/simplify_casts.hpp)/[实现](../../modules/query/catalyst/src/optimizer/simplify_casts.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:1100–1121` 完整 object 核读并移植分支与机制。实际核读 SimplifyCastsSuite 全部141行、Cast.canUpCast、UpCastRule 和 DecimalType 相关规则；未运行 JVM suites。保留 transformAllExpressionsWithPruning、CAST 模式、同一 ruleId 和原分支顺序，不跨嵌入子查询作用域另作规划。

分支为相同完整规划类型的 identity Cast 删除、两层安全 numeric Cast 合并并保留外层参数、Array/Map 成员可空性 false→true 放宽删除，以及 IsNotNull 下安全 numeric Cast 删除。DuckDB LIST/定长 ARRAY/MAP 的规划可空性由已有 TypeAnnotations 承接；只在实际绑定 no-op、原生类型相同、子注释相同且外层成员可空性单向放宽时移除，反方向及未知附件保留。普通 identity 分支也比较递归附件，不能以 LogicalType 相同绕过成员约束。

必要语义适配：不复制 Spark UpCastRule 的数值优先级。其线性 Integral→Float→Double 能包含有精度损失的中间转换；真实 native Task 已验证 BIGINT→FLOAT→DOUBLE 与 BIGINT→DOUBLE 可不同。原生 adapter 新增 `identity` 与 `safe_numeric_widening` 不可变事实，参与 NativeCastBinding 身份/hash/重绑定一致性。identity 必须来自实际绑定仍为原0号 BoundReference；数值资格只覆盖无 alias 的原生 integral/decimal 域，调用固定 DuckDB CastIsInvertible，并排除 CanOverrideDefaultCast 检出的注册覆盖。FLOAT/DOUBLE 在该原生接口中保守返回 false；不扩称全部数学无损浮点路径已优化，也不改变原 SQL 的执行支持或引入单 task。

已实际核读固定 DuckDB bound_cast_expression.cpp:154–276（Decimal 位数/scale、HUGEINT 第39位、有符号与无符号范围）、cast_function_set.cpp 的注册优先级及默认探测、scalar/operator/cast.cpp 的绑定承接，以及 comparison narrowing/unchecked custom cast 测试来源。原生限定与计算所有权保持在 adapter/engine，不把类型转换表搬进关系规则。

两原边证明通过后，查询级 Bindings 先以**不执行用户 bind callback**的 is_safe_numeric_widening 检查直接源→目标边；资格拒绝保留原链，只有资格通过才 bind_cast，并复核新 child、target、mode、annotations、有效绑定及直接边证明。缺服务/错误描述及真正绑定错误向上传播，不泛 catch。直接边可能单独注册且在 bind 阶段抛错；已有失败复现及修复后 zero-callback 断言，避免可选优化让原本合法的两段转换新增规划失败。

原SimplifyCasts注册夹具已迁移NodeFactory/Member：安全扩宽及重绑显式捕获原受控Connection，FixedPoint executor保存实际受管服务，输入策略/Planner保真实LP/PP身份。原Fixture三个从未调用的NullPropagation便捷方法移除，不将其计为该族证据；原36处check、4处rejects文本计数、全部字符串预期和注册cast/错误/unused-bind边界保持。未改产品规则；collector aa4d86be5 的Cast/Concat/IN集中记录三项构建与原场景执行均通过，未进行新独立审查，不替代完整表达式族或默认生产验收。

[catalyst_simplify_casts](../../modules/engine/duckdb/tests/simplify_casts_test.cpp)使用源 FixedPoint(50) 单规则批次，覆盖同类型/未绑定、LIST/MAP 放宽与收紧、外层模式/tags、错误服务及证明身份；Int→Decimal、Int→Long→Decimal、Decimal 扩大和 IsNotNull 三类源控制例经完整 SparkPlanner/EnsureRequirements/NativeTaskRegion 对照。另覆盖缩窄、unsigned/signed、HUGEINT/Decimal 范围、NULL/重复/空输入、CAST/TRY_CAST、浮点精度反例、原生 LIST/MAP 值，以及三条边分别被真实注册计算回调覆盖时保留原链。IsNotNull 下普通溢出保留原生 conversion/range 错误，TRY_CAST 溢出保留 NULL/false；unused direct bind 的错误回调完全不被调用。Date/Timestamp 非 numeric 链只作源匹配形状检查，不冒称 unsupported 转换已成功执行。

默认原生工厂已提供查询持有的 `simplify_casts.is_safe_numeric_widening` 和 `bind_cast`，复用同一 DuckDB compiler 的直接边证明与绑定；原双 Operator Optimization 批次顺序和规则主体不变。read-profile 前后校验现检查实际 Cast 绑定、重新取得完整原生事实并编译，递归校验子节点；不再只允许 BIGINT→INTEGER，也不将“可以执行”和“可以删除 Cast”混为一个资格。普通缩窄、TRY_CAST 和未消除的集合 Cast 在规则关闭时保留原计划；缺失或篡改的原生事实明确拒绝。

`modules/query/native_planning/tests/optimizer_read_test.cpp::simplify_casts_default_profile` 补写默认服务/批次的 identity、嵌套 numeric、IsNotNull、LIST/MAP 附件放宽及反向保留、规则开关、缩窄/TRY 和损坏绑定检查。集合使用真实原生 LocalRelation 数据及 evaluator 对照改写前后的集合值/顶层 NULL，并对两个路径都关闭独立的 ConvertToLocalRelation，避免提前物化掩盖该规则。本次修改及新增断言未编译、未运行；旧独立夹具的证据不认证当前默认链。PG 入口、任意原生扩展/会话语义冻结、跨实例重绑定、Shuffle/AQE/恢复及生产切换仍未由此证明；Cast.nullable 保持通用保守实现，不扩称全部转换的精确可空性。


<a id="simplify-case-conversion"></a>
## SimplifyCaseConversionExpressions

PG bound ingress 现直接生成同一标准 Upper/Lower，入口接线、Unicode 语义及未运行边界见 [LP-BOUND-29](planning-kernel.md#bound-case-conversion)；不以本节旧规则测试记录作为该入口的运行证据。

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/simplify_case_conversion_expressions.hpp)/[实现](../../modules/query/catalyst/src/optimizer/simplify_case_conversion_expressions.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:1128–1139`。实际核读该完整 object、stringExpressions.scala 的 Upper/Lower，以及真正的 SimplifyStringCaseConversionSuite 全部90行（不是同名规则 Suite 文件）；未运行 JVM suites。保留 plan 向下、expression 向上、两层 UPPER_OR_LOWER 剪枝/同一 ruleId 和源 Once 批次，四种 Upper/Lower 嵌套形状均由原模式承接。

必要 native 差异已有真实反例：DuckDB 的 `upper(lower('İ'))` 与 `upper('İ')` 可不同，`lower(upper('ı'))`、`lower(upper('ς'))` 同样不能无条件删除内层。固定 caseconvert.cpp 按 codepoint 使用 utf8proc 简单映射，不能照搬 Spark CollationSupport 的 JVM/ICU/locale 值转换。源 suite 四个案例只比较计划，不证明这些 native Unicode 等式。

原生资格由 [case adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_case_conversion.cpp) 提供：必须是私有 final 定义、完整 builtin callbacks/properties、无 bind data、原0号直接引用，以及两层完整输入/输出 AnnotatedType 保持。名字/模式位或同名 provider 不能替代身份。可信同向转换允许简化；交叉转换只对 literal ASCII/typed NULL 启用，ASCII 由 DuckDB BaseStatistics/StringStats 提供证明，不在 C++ 写字符串转换内核。未知 Unicode、未知 provider 或转换包装保留原链，不插入 Gather、过滤或强制物化。

消除内层后复用外层不可变原生定义，校验新 child 仍满足完整签名；不新绑定用户未使用的函数，不执行 foldable child 求值来试探资格。缺少语义服务明确失败。Lower 保留 functionAliasName 显示 tag，普通表达式属性及输入绑定由永久 [Upper/Lower](catalyst-expressions.md#upper-lower) 承接，值计算始终交给 DuckDB。

[catalyst_case_conversion](../../modules/engine/duckdb/tests/case_conversion_test.cpp)验证源 Once/向上单遍、多层同向、四种 literal ASCII/NULL 结构、未知 Unicode 交叉保留、节点属性及绑定失效。16个 VARCHAR/nocase×四组合×空/非空 Task 对照和12个 literal Task 场景检查输出类型和值，含 NULL、重复、Unicode 反例；断言预期改写确实发生。另由 DuckDB range/chr 在 native 输入中生成全部有效 Unicode scalar values，surrogate 槽位替为空格，对 Upper/Lower 同向幂等做两次完整 Task 零差集验证，未在 C++ 生成或转换字符串数据。该逐码点证明结合已核内核逐码点实现，不扩称任意 locale/ICU 函数均满足相同等式。

接口验证覆盖公开事实 lookalike 不能获得资格且编译拒绝、生产定义实例销毁后同环境新实例恢复与结构身份、用户 catalog 的同名另一内核不影响 system-qualified intrinsic binder，以及方言变化拒绝旧快照。默认原生工厂现已装配查询持有的 case_conversion 资格服务：沿已有私有 builtin/类型/ASCII 证明判断可消除性，并在允许消除前恢复校验两层原生定义快照，不让被删除的旧绑定隐藏环境变化。read-profile 前后对永久 Upper/Lower 检查有效签名并通过现有 compiler 校验私有 provider/快照，随后递归检查子表达式；规则关闭时原嵌套转换仍合法。不改变规则主体、向上表达式遍历或双 Operator Optimization 批次位置。

`modules/query/native_planning/tests/optimizer_read_test.cpp::case_conversion_default_profile` 补写默认工厂及批次的四种组合、同向属性输入与未知 Unicode 交叉保留、ASCII/typed NULL 交叉消除、规则开关、外层 tag/签名与未绑定拒绝。原生 LocalRelation/evaluator 对照 VARCHAR/nocase 的四组合、重复、空串、NULL 和 Unicode 反例；该 profile 关闭独立 ConstantFolding/ConvertToLocalRelation，使待核规则的形状和消费者可达。新增代码未编译、未运行，不复用旧独立夹具结果认证当前默认链。全部设置/扩展/任意 UDF 的环境冻结、跨进程 Worker 恢复、PG adapter、Shuffle/AQE 和生产切换仍未由本增量证明。


<a id="combine-concats"></a>
## CombineConcats

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/combine_concats.hpp)/[实现](../../modules/query/catalyst/src/optimizer/combine_concats.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:1145–1178`。实际核读完整 object、CombineConcatsSuite 全部87行，以及 Concat、ConcatTypeCoercion 和 concatBinaryAsString 配置；未运行 JVM suites。保留 CONCAT 剪枝、同一 ruleId、plan/expression 向下遍历、栈反向压入以保持参数顺序，以及源 FixedPoint(50) 测试批次。直接 Concat 与 Cast(Concat, String) 两种源模式均接入，资格由 native adapter 提供。

必要适配：DuckDB `||` 在任一输入 NULL 时返回 NULL，而 `concat` 跳过 NULL；两者以 NativeConcatKind 分开，不能跨种类展平。原生 LIST 转 VARCHAR 会生成方括号和分隔符，因此不能沿用源规则无条件把 Cast 分发给每个集合。只对可信私有 builtin 定义、同种类、同完整原生结果类型及同质参数展平；Cast 分发仅放行 identity VARCHAR，或未被注册覆盖的默认 BLOB→VARCHAR 与 Operator 组合。实际核读固定 DuckDB 2.0.0 concat.cpp 的两类内核/类型解析、blob_cast.cpp→cast_operators.cpp→blob.cpp 的逐字节转义，以及 list_casts.cpp 的列表格式化；LIST 转换和自定义 BLOB 转换均有执行反例。

[原生绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_concat.cpp)先仅调用引擎 resolve_types 回调确定共同类型，再通过永久 LP Cast 显示必要转换，最后绑定原生模板；不先绑定最终计划不需要的中间转换，不复制类型转换或数据计算。ARRAY→LIST、混合 VARCHAR/BLOB 及 LIST 元素类型统一均由 DuckDB 决定；未准备的数值/裸 NULL 参数仍须前置分析转换，完整 Analyzer 与 Spark 配置的生产接线尚未完成。递归规划注释在原生类型不变时合并，默认 ARRAY→LIST 同元素转换保留附件；未知或被覆盖转换不猜测附件。重写重新绑定并复核参数顺序/身份、种类、返回类型及递归附件，资格拒绝保留原子树，不增加 Gather 或物化。

原CombineConcats注册夹具已迁移：native资格/重绑服务和FixedPoint executor显式保原受控Connection，Lookalike仅以Member保真实定义、仍保持不同对象/实现身份，原拒绝资格不放宽；输入策略/Planner沿原native Task消费者。三个未调用NullPropagation便捷方法移除，原38处check、6处rejects文本计数、全部字符串预期和跨实例/方言/注册cast反例保持。未改产品规则；三项首轮集中构建暴露Concat children视图与vector比较的夹具适配遗漏，已改为同一Borrow序列比较，原断言保持；collector aa4d86be5 的Cast/Concat/IN集中记录三项均通过。首轮零测试执行，非依赖环境故障；新独立审查未执行。

[catalyst_combine_concats](../../modules/engine/duckdb/tests/combine_concats_test.cpp)覆盖左/中/右/深层嵌套、空/单参数、混合种类屏障、陈旧签名及服务错误；VARCHAR/BLOB/LIST 的两种 native 模式经 SparkPlanner/EnsureRequirements/NativeTaskRegion 对照类型和值，包含 NULL、重复和空输入，并断言真正展平。另验证 BLOB Cast 分发、LIST Cast 保留、ARRAY→LIST 显式转换和混合输入、实际注册的 BLOB 转换反例，以及未使用的 LIST 中间转换 bind callback 零调用。公开事实 lookalike 无法获得资格且编译拒绝，同环境实例销毁后新实例恢复保持结构身份，方言变化拒绝旧快照。

默认原生工厂已装配 can_flatten/can_distribute_cast/bind_concat 三个查询级服务；只在已有资格允许时恢复校验将被展平的原生定义，并按原 Concat kind 绑定最终参数序列。read-profile 前后对永久 Concat 检查签名、编译恢复私有 provider/内核快照并递归核对实际参数，规则关闭的嵌套原计划同样准入。规则主体、栈式左右顺序及双 Operator Optimization 批次位置不变。

`modules/query/native_planning/tests/optimizer_read_test.cpp::combine_concats_default_profile` 补写默认服务与完整默认批次的左/中/右/深层嵌套、种类屏障、未绑定拒绝与规则开关；VARCHAR/nocase/BLOB/LIST 两种 native kind 及 Cast 分支使用真实 LocalRelation/evaluator 比较输出类型和值、collation、NULL、重复和空值；nocase 不强求未满足同类型资格的组合必须展平，不扩大 collated→plain Cast 分发资格。检查关闭独立 ConstantFolding/ConvertToLocalRelation，避免提前折叠或物化掩盖机制；identity 字符串 Cast 可先由相邻 SimplifyCasts 删除后再展平，BLOB 分支直接核对最终参数数目，LIST 转字符串必须完整保留。本次代码与新增断言未编译、未运行，旧独立 Task 夹具结果不能认证当前默认链。任意扩展的类型组合律、全部会话环境冻结、跨 Worker 恢复、完整 Analyzer、PG adapter、Shuffle/AQE 和生产切换仍未由本增量证明。所有拼接、转换和输出数据仍由 DuckDB 计算。


<a id="optimize-update-fields"></a>
## OptimizeUpdateFields / ReplaceUpdateFieldsExpression

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/update_fields.hpp)/[实现](../../modules/query/catalyst/src/optimizer/update_fields.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/UpdateFields.scala` 全文87行。实际核读专属 OptimizeWithFieldsSuite 全部150行，采用其 FixedPoint(10)[OptimizeUpdateFields,SimplifyExtractValueOps] 真实两规则批次；未运行 JVM suites。已有永久 UpdateFields/WithField/DropField 与 native evalExpr 为前置，不另造字段计算算子。

OptimizeUpdateFields 保留源匹配顺序：先对全部 WithField 的重复名字去重，首次位置、末次值及名字大小写生效；否则合并相邻 UpdateFields，操作顺序为 inner ++ outer。使用 resolveExpressionsWithPruning、UPDATE_FIELDS 及同一 ruleId，保持 analyzed 子树跳过。ReplaceUpdateFieldsExpression 使用源 all-expressions pruning/unknown ruleId，以节点 eval_expr 替换，不安装额外计算或物化边界；整棵结构体构造、提取及 NULL guard 继续编译为 DuckDB 原生计划。

必要适配：当前 operation 已冻结 case_sensitive，名称匹配沿现有 DuckDB StringUtil::Lower 的 ASCII 折叠，不把 Spark ROOT lowercase 只引入去重而改变原节点语义。不同冻结模式不去重，非 ASCII 大小写不擅自合并；固定 DuckDB string_util.cpp:441–445 / string_util.hpp:70–74 已核实。Spark operation resolver 的 equalsIgnoreCase 与优化器的 ROOT lowercase 是两个不同源码接口，不能统称同一种比较。

同一 UpdateFields 中覆盖值本来不进入最终 eval_expr，去重不求值被覆盖 child。嵌套链则可能由 outer 的 IsNull(inner)/GetStructField(inner) 计算内层已被覆盖值；因此 native 合并要求 inner deterministic 且不 throwable，未知或可能失败时保留原链。此门禁是相对源规则的语义适配；不改变 SQL 执行资格，不引入 Gather。重新构造绑定节点必须经 native binder，并复核输入/操作身份、完整结果类型和递归注释；真正绑定错误向上传播，未绑定描述仍可保持未绑定供后续分析。

[catalyst_optimize_update_fields](../../modules/engine/duckdb/tests/optimize_update_fields_test.cpp)覆盖源两/三层合并、case-sensitive/insensitive 重复、SPARK-32941 字段提取消费、SPARK-35213 首次位置、DropField 屏障及有序链合并、混合冻结模式、非 ASCII 名称、缺失/损坏 binder、analyzed 跳过及非确定性元信息保护。完整本地 Task 对照覆盖五种更新形状×nullable/nonnull base×空/非空输入，同时比较原链、优化后链和 Replace 后计划的输出类型和值，含 NULL、重复和字段顺序。真实失败 Cast 证明嵌套合并保留错误，而同节点已覆盖的 Cast 前后均不执行。

本增量不证明完整 Analyzer/默认 Optimizer、全部会话/扩展冻结、PG 入口、跨 Worker 恢复或生产切换；其他结构体函数仍按其模块独立闭合。两规则未安装为临时简化的默认优化器。

**NULL STRUCT 字段提取适配：** `Literal(NULL::STRUCT<...>)` 保留原生类型；相邻失败的根因在 `GetStructField` 原生编译边界。固定 DuckDB 2.0.0（源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）`src/function/function_binder.cpp` 的默认 NULL 折叠跳过 bind callback，而 `src/function/scalar/struct/struct_extract.cpp` 的 `StructExtractBindIndex` 才从 ordinal 设置返回类型；其 ANY 返回类型因此可能折叠为 SQLNULL。已核读 `test/sql/function/generic/null_constant_return_type.test`，该测试明确保留仅在 bind callback 推导类型的函数返回无类型 NULL 的行为。Lemo 保留 native binder，仅将 GetStructField 返回的 SQLNULL 类型 NULL 常量恢复为已分析字段类型；序号校验、原生绑定错误及最终精确类型守卫保持有效，不修改 DuckDB 或通用 scalar binder。`CatalystOptimizeUpdateFields.TypedNullStruct` 覆盖 INTEGER/VARCHAR/嵌套 STRUCT 字段的类型与 NULL、非 NULL 提取、越界拒绝，以及两种 resolver 模式下原始/优化 UpdateFields 的 NULL literal、完整类型和注释合同。定向原生集成测试已通过；此项不代表其他结构函数或完整 Analyzer/PG 路径已验收。


<a id="push-foldable-into-branches"></a>
## PushFoldableIntoBranches / SupportedBinaryExpr：源分支下推与原生资格

**状态：六分支及当前永久节点域已有候选实现；已加入可折叠操作数移动和右侧条件提前求值的保守资格，补丁尚未构建/运行验证。默认排除保持不变；下表继续保留缺失类别及完整 Task 资格，不据本次修复宣称全部闭合。** 固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/expressions.scala:661–744` 两个 object 已完整核读；实际专属 PushFoldableIntoBranchesSuite 共383行，亦已完整核读，未运行 JVM suites。

源机制的永久合同：plan 向下、expression 向上，两层 CASE_WHEN/IF 剪枝及同一 ruleId；Unary→If、Unary→CaseWhen、Binary 左/右 If、Binary 左/右 CaseWhen 六个分支按原顺序匹配。只统计结果分支，最多一个不 foldable，binary 另一侧须 foldable，保留左右 operand 顺序。原生适配额外要求该可折叠操作数 deterministic 且 nonthrowing；条件位于右操作数时，If predicate / 全部 CASE conditions 也须 deterministic 且 nonthrowing，避免左侧常量 NULL 原本跳过的条件提前求值。Unary 和左侧条件仍保留源非确定性条件，不用全局 deterministic 守护替代原机制。CaseWhen 原来无 ELSE 时，先生成原 CaseWhen 类型的 typed NULL 作为运算输入，再生成显式 ELSE 运算；不能保留 None，尤其 IsNull(NULL) 应返回 true。

| Spark 类/trait 与源码定位（均位于 expressions） | 当前永久结构 | 必要适配与依赖顺序 |
|---|---|---|
| If / CaseWhen；conditionalExpressions.scala | 已有描述与 native BoundCaseExpression 编译 | 保留条件/分支选择，验证缺省 ELSE 与求值次序 |
| IsNull / IsNotNull；nullExpressions.scala；Cast.scala；String2StringExpression；stringExpressions.scala | NULL checks、Cast Native/Try、Upper/Lower/Empty2Null 已有 | Cast/函数签名和注释必须在换子后仍有效；当前以 String2StringExpression<UnaryExpression> 的真实 C++ 多态身份识别，不能按名字猜测 |
| BinaryComparison；predicates.scala | EqualTo、EqualNullSafe、四种 ordering comparison 及 native 类型绑定已有 | 不以是否 foldable 代替求值次序资格；普通与 null-safe 比较的 NULL handling 必须分别核实 |
| ExtractValue；complexTypeExtractors.scala | unary GetStructField/GetArrayStructFields 已有 | GetArrayItem/GetMapValue 为 binary，不能由此自动进入 SupportedBinaryExpr |
| UnaryMathExpression:65、BinaryMathExpression:120、Factorial:633、Bin:1007、Hex:1118、RoundBase:1479；mathExpressions.scala；Abs:148、BinaryArithmetic:187；arithmetic.scala | [Abs 永久节点与原生绑定](catalyst-expressions.md#unary-arithmetic) 已接入独立验证；[BinaryArithmetic/Add/Subtract/Multiply](catalyst-expressions.md#binary-arithmetic) 与 [UnaryMath/UnaryLog 及29节点](catalyst-expressions.md#unary-math)、[BinaryMath/LeafMath](catalyst-expressions.md#binary-leaf-math) 、独立 [Factorial](catalyst-expressions.md#factorial) 及 [Bin/Hex/字符串结果trait](catalyst-expressions.md#bin-hex)、[RoundBase家族](catalyst-expressions.md#round-base) 已接入永久结构及独立原生执行验证路径；其余永久类/trait 尚未移植 | 先按原模块核读完整类及数学/算术 suite，建立永久描述与原生类型/函数绑定，再接入规则白名单；不引入 C++ 数值内核 |
| StringPredicate:518、BinaryPredicate:553/562、FindInSet:1256、Length:2433、BitLength:2474、Ascii:2749、Chr:2797、Base64:2870；stringExpressions.scala；StringRegexExpression:45；regexpExpressions.scala | [StringPredicate及三个具体节点](catalyst-expressions.md#string-predicates) 与 [Length/BitLength/Ascii/Chr](catalyst-expressions.md#string-unary) 已接入永久结构和原生验证路径；本行其余永久描述未移植，已有 ApplyFunctionExpression 不具备这些 source 家族身份 | 保留原字符串家族/替换机制，值语义与转换归 DuckDB，不用 debug_name 或任意 callable 代替类型身份 |
| GetDateField:468、LastDay:1517、DateAdd:314、DateSub:353、TimeAdd:1651、DateAddInterval:1729、AddMonths:1936、DateAddYMInterval:1950、TimestampAddYMInterval:1965、DateDiff:2466；datetimeExpressions.scala；ExtractIntervalPart:36；intervalExpressions.scala | [DateAdd/Sub](catalyst-expressions.md#date-days)永久描述及原生天数计算已有；尚未扩展 SupportedBinaryExpr 白名单，须随既有求值次序资格闭合接入；其余所列永久类/trait 未移植 | 按日期/区间原模块先核对描述、时区/模式与测试，再以 DuckDB 原生绑定适配，不复制 Spark 日历计算 |
| TryEval:25；TryEval.scala；ArraySetLike:4067；collectionOperations.scala | 未移植 | 先闭合错误捕获及集合操作的永久描述和原生执行，不能把 TRY_CAST 视作通用 TryEval |
| StaticInvoke:316；objects/objects.scala；BinaryPredicate extractor | 未移植 JVM 静态调用描述链 | 该 extractor 只匹配 ByteArrayMethods 的 contains/startsWith/endsWith 且两个 arguments；它不是 And/Or。先确定原生等价描述及边界，再适配，不能借 JVM 或行级执行器补接口 |

本表第三列为各项后续完成条件：所属模块分别为expressions-semantics、analysis与logical-optimizer，影响限于相应表达式覆盖/该规则资格，不作为整个规划框架继续推进的统一门禁。缺失具体描述/绑定路径明确拒绝，不安装空规则或静默换旧链。FindInSet、Base64/BinaryPredicate/StaticInvoke、日期/区间、TryEval/集合家族仍由本表对应行保留；完成须有固定源合同、原生计算/恢复和该规则真实消费者证据，不能以同名callable补位。完整BindingEnvironment、默认分析与优化阶段权威属于主干边界，按[路线图](../development/roadmap.md#spark-trunk-priority)优先闭合。

表中缺失类的文件/声明位置已从固定 archive 程序性定位；**除上述规则、专属 suite 和 BinaryPredicate 定义外，未据此声称已全文审读这些依赖的全部实现或测试。** 已有节点对照以当前 include/src 的真实定义与 compiler 为依据。测试 suite 的 batch 是 FixedPoint(50)[BooleanSimplification,ConstantFolding,SimplifyConditionals,PushFoldableIntoBranches]；其中 And/Or 的简化不能归为 SupportedBinaryExpr 的能力。源 SPARK-37270 覆盖 IsNull/EqualNullSafe、缺省 ELSE 及 binary 左右方向，必须随完整移植保留。

原生求值约束已有实际执行器反例：`EqualTo(NULL::INTEGER, If(CAST(text AS BOOLEAN),1,2))` 可因左侧 constant NULL 跳过 CASE，而直接下推成外层 If 会先执行无效 text 的转换并报错；该 NULL literal 本身 foldable、deterministic 且不 throwable，因此只检查 foldable operand 的属性不足。固定 DuckDB 2.0.0 execute_function.cpp:236–244 的 DEFAULT_NULL_HANDLING 从左到右短路，以及 execute_case.cpp:52–88 的先条件后分支已核读；null-safe 比较为 SPECIAL_HANDLING，不能套用同一结论。

[原生条件测试](../../modules/engine/duckdb/tests/simplify_conditionals_test.cpp)中的 native_comparison_case_order 实际通过永久表达式 compiler 与 DuckDB ExpressionExecutor 验证普通比较原形 NULL/下推形状报错、null-safe 两形状均报错。该证据未经过完整 Task 优化、PG、Shuffle 或集群，不能直接称生产查询反例；完整 Task 的数据布局、优化及错误/非确定性求值次序仍须在规则实施前补证。后续原生资格应由实际内核合同证明，在保留源六分支的前提下适配；不以 broad catch、吞错、关闭合法 SQL 或添加 Gather 解决。

### 当前候选实现与验证边界

[永久规则与 extractor](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_foldable_into_branches.hpp)、[实现](../../modules/query/catalyst/src/optimizer/push_foldable_into_branches.cpp)对照固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions.scala:661–744`。实际读取完整规则/extractor 与完整 `PushFoldableIntoBranchesSuite.scala`，并核对 `stringExpressions.scala` 的 String2StringExpression/Upper/Lower 和 BinaryPredicate extractor。原 suite 的 FixedPoint(50) 顺序仍为 BooleanSimplification→ConstantFolding→SimplifyConditionals→PushFoldableIntoBranches；没有把单规则改成新默认优化链。

保留外层 transformWithPruning 与内层 transformExpressionsUpWithPruning 的 IF/CASE_WHEN、原 RuleId 和六个匹配顺序：Unary(If)、Unary(CaseWhen)、Binary(If,right)、Binary(left,If)、Binary(CaseWhen,right)、Binary(left,CaseWhen)。只在所有输出值中最多一个不可折叠、另一二元操作数 foldable 且 deterministic/nonthrowing 时下推；条件表达式不计入输出值计数。右侧 If/CaseWhen 还要求全部条件 deterministic/nonthrowing；不满足资格保留原表达式，不能拒绝合法查询或吞掉原错误。分支值仍在原生运算的 NULL handling 内，不因可抛错就统一禁止。保留每个条件身份、二元操作数方向与外部输出 ExprId。缺省 ELSE 一律构造 `operation(Literal(NULL,原Case类型))`，保留 type annotations，不能在下推时省略该 ELSE；SPARK-37270 的 IsNull/EqualNullSafe 结果由原后续规则处理。节点/原生定义通过 with_new_children 复制，无 C++ 求值、原生重解析 SQL、Gather 或普通算子间物化。

当前存在的源类别按实际 C++ 类型匹配：Unary 为 IsNull/IsNotNull、UnaryMathExpression、Abs、Bin/Factorial/Hex、String2StringExpression、Ascii/BitLength/Chr/Length、Cast、Unary ExtractValue；Binary 为 BinaryComparison、StringPredicate、BinaryArithmetic、BinaryMathExpression、RoundBase。不是凭名字、子节点数量或任意 callable 准入；Not、Alias、And/Or、OctetLength 不属于此源白名单。未知其它表达式保持原计划。未存在的源类别不伪造占位节点：Base64、TryEval、GetDateField/LastDay、ExtractIntervalPart、ArraySetLike、StringRegexExpression、日期/interval 二元族、FindInSet、StaticInvoke BinaryPredicate 留下表，仍属最终覆盖目标。

真实内部消费者为[测试](../../modules/query/catalyst/tests/push_foldable_into_branches_test.cpp)的 Project/If/CaseWhen、原四规则固定点、已有 native compiler/常量 evaluator，及 Optimizer 的可选规则排除。覆盖六分支结构、计数边界、非 foldable 外侧操作数、不支持类别不下推、缺省 typed NULL、原 EqualTo 示例折叠与 SPARK-37270；原生结果/类型/NULL/错误比较涵盖比较、算术、Cast、数学、Round、字符串函数。坏转换只在选中分支报错；外侧失败的 foldable 操作数现在保持原表达式，不再移入分支。新增案例覆盖右侧 If/多分支 CaseWhen 的 ordinary/null-safe 比较、左 NULL 对分支值的保护及双方向失败操作数；本次新增断言尚未运行。原四规则组合中的失败折叠保护继续保留。DuckDB 2.0.0 `execute_case.cpp` 的 selection/选中分支执行为实际读取的复用机制。没有修改 DuckDB 或其适配接口。

完整 Operator Optimization 继续拒绝组装；缺失 source 类别的完成条件仍由上表逐项拥有。真正 native Rand/seed、其它非确定性条件、复杂类型/环境、生产 Task/Worker 与向量化多行组合尚未验证；当前完整值证据为原生标量输入替换。已有三项绿测未覆盖右侧条件提前求值的错误反例，不能作为资格闭合证据。

历史 error-domain 报告为 test-failure：当时规则使原 NULL 结果变为 CAST 错误，属于产品语义缺陷而非环境故障。当前补丁已加入上述资格并扩展断言，但未构建/运行；不能复用初始绿测将本批判为闭合，未运行完整默认链或 JVM suite。

<a id="resolver-guard"></a>
## ResolverGuard：配置、变量和形状门禁

[ResolverGuard](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/resolver_guard.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolver/resolver_guard.cpp)对应固定Spark4.0.1 ResolverGuard.scala全文；同时核读ResolverGuardSuite.scala及SQLConf.scala中CASE_SENSITIVE、HIVE_CASE_SENSITIVE_INFERENCE、LEGACY_INLINE_CTE_IN_COMMANDS和LEGACY_CTE_PRECEDENCE_POLICY的定义/默认值。原入口保持`checkConfValues && checkVariables && checkOperator`的短路次序，不查询目录、不绑定表达式、不改写计划，也不标记analyzed。源one-shot使用约定保留；没有人为增加重复调用异常。

配置使用与现有Analyzer/Resolver一致的查询快照适配：ResolverGuardSettings只保留case-sensitive与Hive inference的typed值及默认值（false、NEVER_INFER）。非默认的case-sensitive或Hive inference均拒绝；CTE统一当前作用域语义，历史内联/优先级开关与对应门禁已删除，详见[CTE合同](#cte-substitution)。尚未建立全局SQLConf，后续查询配置装配者须保证Guard和实际解析器使用同一配置权威。配置不合格时不读取变量。合格后检查CatalogManager的真实TempVariableManager，再检查Catalyst局部变量context；任一非空即拒绝，即使查询没有引用该变量。变量读取失败原样传播，不转换成无变量或普通false。状态生命周期见[变量owner](catalyst-catalog.md#variable-manager)。

### 与固定源码的节点对应

| 源case / 当前覆盖 | 机制 |
|---|---|
| UnresolvedWith、Project、Filter、SubqueryAlias、GlobalLimit/LocalLimit、Distinct | 按源次序检查；WITH拒绝allowRecursion，检查全部定义（包括未引用项）再检查主体；Project/Filter/Limit先child后表达式；alias/distinct递归child |
| UnresolvedRelation、OneRowRelation、LocalRelation、Union | 前两者仅接受形状，不做metadata lookup；LocalRelation检查每个output；Union必须!byName且!allowMissingCol，再检查全部children。即使未知节点resolved，也不会用通用children捷径接受 |
| Alias、BinaryArithmetic、ConditionalExpression、Cast、UnresolvedAlias | 递归对应child/左右/全部children，不读取resolved/dataType或执行native绑定 |
| UnresolvedAttribute | 源IdentifierMap大小写不敏感地检查**第一段**名字，拒绝current_date/current_timestamp/current_user/user/session_user/grouping__id/_metadata，并拒绝任何已存在PLAN_ID_TAG（值为0仍存在）。沿已有IdentifierMap，非ASCII folding明确拒绝；空nameParts从源head失败适配为out_of_range |
| Predicate、Literal、AttributeReference、CreateNamedStruct | Predicate若同时是SubqueryExpression则拒绝，否则检查全部children（InSubquery通过其ListQuery子节点拒绝）；Literal/AttributeReference直接接受；NamedStruct检查全部children。其余表达式默认false |
| 尚缺节点/分派 | UnresolvedSubqueryColumnAliases 和 UnresolvedStar 的 single-pass Resolver/Guard/Project 分派已按[算子解析包](#resolver-operator-dispatch)接续；GetViewColumnByNameAndOrdinal 与 View 的 single-pass Resolver/Guard/Validator 分派已按[ViewResolver](catalyst-catalog.md#single-pass-view-resolver)接续，生产/native 配置资格仍待闭合；UpCast已有[永久描述与fixed-point规则](#resolve-up-cast)，single-pass Resolver/Guard分派尚未接入并继续拒绝；Unresolved/ResolvedInlineTable 的 single-pass Guard/Resolver/Validator 已按[算子解析包](#resolver-operator-dispatch)写入；UnresolvedFunction已有永久描述但Guard函数分派尚未接入。没有以node_name字符串、占位节点或native callable冒充源case，未知类型仍false |

**Guard为原形状门禁，不等于当前Resolver能力认证。** 例如UnresolvedRelation可通过Guard，但真实RelationResolution native lookup仍明确拒绝；Cast/算术/复杂表达式可符合源形状，实际ExpressionResolver的native类型准备仍未完成。Hybrid已消费该形状门禁，默认Analyzer/生产入口尚未装配；不能把Guard返回true推导为SQL可接受，Hybrid只回退源ExplicitlyUnsupportedResolverFeature，不能吞掉真实绑定错误或任意未实现异常。

### 本批验证和现有待办

[catalyst_resolver_guard](../../modules/query/catalyst/tests/resolver_guard_test.cpp)覆盖三种配置拒绝/变量读取短路与错误传播、真实会话与局部变量状态、当前算子/表达式白名单、深层/未引用CTE拒绝、Union flags、limit输入、首段属性名字/大小写/PLAN_ID_TAG、子查询和未知resolved节点拒绝；用真实ResolverRunner验证当前literal/alias子集的解析→validator→cleanup交接。目录fixture故意拒绝lookup，以证明guard没有发起目录查询；没有运行Spark JVM、PG SQL或完整双路比较。其余accepted形状只验证Guard判定，不冒称其Resolver语义通过。

| 待办 / 所属模块 | 影响和完成条件 |
|---|---|
| 缺少的源节点case / 对应LP或expression模块、analysis | 先移植永久描述，再接相应原Guard分支及正反例；目前缺少的路径保持未知拒绝，不阻塞Hybrid机制结构移植 |
| UnresolvedFunction + FunctionRegistry.functionSet / 函数描述及DuckDB语义适配 | 当前整个未解析函数路径未启用。补齐源builtin资格/禁止函数名/children检查，builtin事实由DuckDB适配提供并区别UDF，不复制Spark计算实现、不将现有native callable等同builtin。完成后验证全部禁止名、未知函数、UDF与正常builtin |
| Locale.ROOT完整Unicode标识符folding / IdentifierMap | 现有ASCII域之外明确抛UnsupportedMetadataOperation；补齐并验证不改变源首段检查及错误边界 |
| 默认Analyzer与配置装配 / analysis、QueryExecution | Hybrid已消费Guard并保留双路选择、bridge恢复、schema和NormalizePlan比较及错误分类；默认入口仍须核对同源配置、实际目录发布和完整检查。Guard不能替代这些主干合同或完整CheckAnalysis |

<a id="hybrid-analyzer"></a>
## HybridAnalyzer：双路运行、比较与失败合同

[HybridAnalyzer](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/hybrid_analyzer.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolver/hybrid_analyzer.cpp)逐分支对应固定Spark4.0.1 HybridAnalyzer.scala全文；实际核读HybridAnalyzerSuite.scala（单双路、四种成败、plan/schema metadata差异、显式unsupported与嵌套调用）、SQLConf.scala对应四个开关，以及QueryCompilationErrors.scala:4181–4224和error-conditions.json中HYBRID_ANALYZER_EXCEPTION/XX000。AnalysisException.scala及ExtendedAnalysisException.scala的cause构造、StructType.equals、Metadata.json/toString也已核对。

| 主干合同 | 当前实现 |
|---|---|
| 路径选择 | dualRunEnabled且（不检查支持特性或Guard通过）时优先双路；否则solo开关决定单次解析，最后才固定点。Guard异常发生在bridge scope之前，原样传播；拒绝Guard不等于禁止显式solo开发模式 |
| bridge生命周期 | 只在双路且relationBridgingEnabled时建立新AnalyzerBridgeState，其他路径将当前bridge清空；finally恢复调用前的确切shared_ptr。支持嵌套正常返回及异常恢复，不复用上层map、不清空其他普通AnalysisContext字段 |
| 固定点路径 | 使用原Analyzer.execute_and_track，然后在该tracker scope内调用真实CheckAnalysis；成功状态仍由CheckAnalysis管理，Hybrid不提前发布QueryPlanningTracker分析完成或建立QueryExecution phase |
| 单次路径 | 调用唯一持有的ResolverRunner，传入当前context bridge；不重建Resolver绕开作用域，也不以直接返回resolved树替代validator/后处理/extended checks。Resolver.lookup_metadata_and_resolve已恢复源动态覆盖合同，供原扩展/测试类覆盖 |
| 双路顺序/计时 | 固定点（包括检查）先，单次解析（包括检查）后；只在对应路径成功后记录steady-clock纳秒。单路模式不写双路计时字段，失败不写成功时长，也不擅自清除实例此前成功的值 |
| 四种成败 | 两者都失败重抛原固定点exception_ptr（保留动态类型）；固定点失败而单次成功抛ExtendedAnalysisException，附单次结果及原固定点cause；固定点成功而单次失败原样传播，唯一例外是源ExplicitlyUnsupportedResolverFeature且checkSupportedSinglePassFeatures=true时返回固定点结果；两者成功进入严格比较 |
| 比较与返回 | 先比较PlanSchema.fields的完整StructField相等（名称、原生类型/嵌套结构/collation、NULL、metadata与TypeAnnotations），再在allowInvokingTransformsInAnalyzer中分别执行真实NormalizePlan并比较结构。不能换成same_result或canonicalized。成功后按returnSinglePassResult返回原路径结果，不返回规范化树 |

### C++ 与后端适配

HybridAnalyzerSettings按现有query快照模式提供源开关：dual/solo默认false；returnSinglePassResult和relationBridgingEnabled的未指定值跟随ResolverRunner.rule_executor.testing，对应源Utils.isTesting。显式override优先；后续正式配置装配必须保证Analyzer/Guard/Runner来自同一查询配置，不添加另一套全局SQLConf。当前仍没有可构造的完整默认Analyzer或生产SQL入口。

Scala NonFatal在C++中只捕获普通std::exception参与双路仲裁；std::bad_alloc（内存耗尽）、现有lemo::Cancelled（本项目中断映射，异常身份提取到纯标准库common/cancelled.hpp，原cancellation.hpp继续转包含）及非std控制流抛出均立即透传，不继续另一条分析路径，bridge仍恢复。JVM专属VirtualMachineError/ThreadDeath/LinkageError没有被引入为C++运行依赖。这一适配不新增取消权威、轮询或重试。

[QueryCompilationErrors](../../modules/query/catalyst/include/lemo/catalyst/errors/query_compilation_errors.hpp)及[实现](../../modules/query/catalyst/src/errors/query_compilation_errors.cpp)移植上述三个Hybrid工厂、WindowsSubstitution的missing-window工厂、下节ResolveHints四个工厂及注册表UNRESOLVED_ROUTINE工厂，不宣称完整错误对象迁移。[AnalysisException](../../modules/query/catalyst/include/lemo/catalyst/analysis/analysis_exception.hpp)新增默认空的optional exception_ptr cause，原构造调用保持兼容，Extended包装保留cause。错误condition/SQLSTATE/参数名/附带plan和优先级保持源合同。schema错误诊断显示DuckDB原生类型名及完整列metadata，metadata格式化仅用于编译错误，不是SQL数据行codec/计算。复杂类型附加TypeAnnotations参与精确比较，但错误参数中尚未展开其额外嵌套NULL/metadata文字；该诊断细节保留待办，不会改变比较或接受不一致schema。

### 验证与边界

[catalyst_hybrid_analyzer](../../modules/query/catalyst/tests/hybrid_analyzer_test.cpp)覆盖单双路优先级、Guard拒绝、testing默认值、四种成败/原异常类型及cause、unsupported控制流与真实未支持路径不得回退、fatal/取消透传、schema名称/类型/NULL/metadata/嵌套注解与plan差异、成功/失败计时字段、嵌套bridge保存恢复，以及真实ResolverRunner→bridge provider→Resolver→ResolutionValidator→CleanupAliases→extended checks的交接。固定点侧使用明确Analyzer fixture产出计划/发布metadata，执行真实CheckAnalysis生命周期，但不把fixture的batches或目录发布当默认Analyzer实现。单次故障矩阵按源suite使用Resolver派生fixture；另有真实metadata解析交接，二者证据分开。聚焦回归另选择analyzer_lifecycle和resolver_runner覆盖新增cause包装与动态入口消费者；runner工具测试同时验证只允许该异常leaf、拒绝完整取消模块及污染leaf的反例；未运行JVM、PG SQL、真实目录查询、完整View或Task执行。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 默认Analyzer完整batches/CheckAnalysis及入口装配 / analysis | Analyzer.execute_and_check已按下节接入Hybrid。仍须按源装配真实规则及检查，保留已完成路径选择/状态，不以测试fixture或空batch发布生产能力 |
| 真实legacy目录发布点与PG/native metadata / analysis、frontend适配 | Hybrid有真实bridge生命周期与consumer，legacy发布仍通过fixture验证；须移植原RelationResolution发布点、权限/标识符/缓存和完整目录lookup，再接受业务表路径 |
| 完整View及配置权威 / analysis、QueryExecution | ViewResolver/局部配置/Guard/Validator 源码已按[原模块](catalyst-catalog.md#single-pass-view-resolver)写入；正式组合仍须闭合 captured 名字/类型服务资格，不能由独立的Hybrid嵌套测试外推View完成 |
| NormalizePlan剩余节点与非空LocalRelation / planning、DuckDB适配 | 当前NormalizePlan已有明确拒绝，比较时原样暴露该缺口，不跳过比较或降级same_result；完成条件归NormalizePlan owner |
| 嵌套类型注解诊断展开、JVM文字/stack/QueryContext / 错误描述及语义适配 | 当前完整schema比较已包含注解；后续补文字展开和对应断言，不为这些非阻塞细节延迟默认Analyzer结构推进 |

<a id="analyzer-hybrid-entry"></a>
## Analyzer.executeAndCheck 正式框架入口

[Analyzer实现](../../modules/query/catalyst/src/analysis/analyzer.cpp)对应固定Analyzer.scala:319–331：先检查analyzed并返回原计划，再在AnalysisHelper.markInAnalyzer中逐次创建HybridAnalyzer、ResolverGuard和Resolver，传入两组single-pass扩展。不以resolved代替analyzed，不绕过Hybrid直接调用固定点或手工设置分析成功；scope通过既有RAII在返回/异常后恢复。实际核对HybridAnalyzerSuite全文及AnalysisHelperSuite中markInAnalyzer保护案例，未运行上游JVM。

AnalyzerSettings包含对应Hybrid、Guard和Resolver的查询配置投影；Analyzer的动态RuleExecutor settings统一交给Runner规则执行器，避免同一入口两路的testing/validation/logging事实分裂。Hybrid自己的开关/validator配置仍沿其snapshot。Guard/Resolver其他方言配置的完整PG/session装配仍待完成，不由本次字段存在推导会话配置权威闭合。

Hybrid同步借用`const Analyzer&`，生命周期由调用方保证；继承的execute_and_check在栈内创建Hybrid并在返回前销毁，不要求Analyzer由shared_ptr管理，也不引入shared_from_this或空deleter假所有权。Guard/Resolver仍是每次新建的owned对象，避免复用one-shot解析状态。该适配只改变C++对象生命周期表达，原状态/错误机制不变。

**Analyzer仍为抽象类。** check_analysis0已有[检查主体](#check-analysis-body)，is_view及默认规则/原生依赖仍须提供；默认batches已按[16批结构](#analyzer-default-batches)组装，缺失批次立即拒绝，不能执行缩减默认链；当前生产入口仍未切换，不安装空源规则批次或将fixture作为默认Analyzer。新增[catalyst_analyzer_hybrid_entry](../../modules/query/catalyst/tests/analyzer_hybrid_entry_test.cpp)使用明确的EntryProbe规则/检查fixture，执行真实RuleExecutor、CheckAnalysis生命周期及Hybrid/Guard/Resolver/Runner；测试覆盖analyzed捷径先于目录访问、固定/solo/dual选择、testing下Once幂等检查、Analyzer/context/tracker恢复、扩展交接、逐次新建解析器与失败不接受计划。Fixture不实现默认SQL解析、目录或完整检查，相关缺口仍在上方原待办中。

本轮闭合的是正式框架入口及对象所有权。完整默认批次、RelationResolution临时View/生产目录供给、FunctionResolution完整绑定环境与会话接线、完整CheckAnalysis组合/默认接入、PG目录发布及QueryExecution完整准备仍是真正主干缺口；已有关系加载、函数builder和检查主体不再按整组件缺失表述；函数/复杂类型与独立节点分支按原owner登记，明确拒绝，不要求补全这些细节后才推进下一批。

<a id="cte-substitution"></a>
## CTESubstitution：固定点分析的 CTE 替换

[CTESubstitution](../../modules/query/catalyst/include/lemo/catalyst/analysis/cte_substitution.hpp)及[实现](../../modules/query/catalyst/src/analysis/cte_substitution.cpp)对应固定Spark4.0.1 `CTESubstitution.scala:1–432`全文。该规则属于Analyzer Substitution批次，已进入下节真实Substitution批次部件；完整默认Analyzer仍未安装；它与单次Resolver.resolveWith及分析后的InlineCTE职责分开：本层只确定词法引用/身份和WithCTE位置，不做目录绑定、完整类型解析、递归执行或内联优化资格选择。

| 源机制 | 当前合同 |
|---|---|
| apply/forceInline | 没有UNRESOLVED_WITH时返回原对象；按源收集普通children及WITH定义内的Command，但不擅自将表达式子查询的Command计入外层。单Command按是否CTEInChildren决定内联，多Command强制内联 |
| 当前作用域语义 | 自上而下先处理内层WITH，再替换外层引用；定义按顺序解析、前置新名称以遮蔽外层、保存拓扑顺序，保留未引用定义；不允许前向名称提前绑定。只有单部UnresolvedRelation按配置比较器匹配 |
| 递归引用 | allowRecursion时先排除当前同名外层定义，预建当前Def身份，自引用优先于已有名称并置recursive=true；普通引用仍false。强制内联时以RECURSIVE_CTE_WHEN_INLINING_IS_FORCED拒绝。保留Def id，不把该标记当递归UnionLoop分析/执行完成 |
| 子查询与放置 | 表达式SubqueryExpression独立调用本规则收集本地WithCTE，并保留可见外层引用。WithCTE放在源首次替换点或多个CTE分支的首个共同父节点；CTEInChildren将定义放到各child，保持Command为根 |

CTESubstitutionSettings只承载查询名称比较器；默认沿既有DuckDB Identifier比较，调用者可注入同一查询的确切比较器。本项目处于开发阶段，已删除CTE的LEGACY/EXCEPTION路线、专属错误工厂以及`spark.sql.legacy.ctePrecedencePolicy`、`spark.sql.legacy.inlineCTEInCommands`的SQLConf注册、typed getter和Spark SQL CLI入口；旧配置不再选择解析行为。SQLConf仍按通用合同允许保存未注册字符串，但没有CTE消费者，CLI对这两个保留命名空间中的未知设置拒绝SET/RESET。其他功能仍使用的LegacyBehaviorPolicy不在本次删除范围。

C++的[CTEInChildren](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/cte_operators.hpp)以与现有Predicate相同的marker加模板表达源trait运行时分类，with_cte_defs仍只有原children包装职责；未增加DML执行、提交或数据读写。ParsedStatement、InsertIntoDir、RelationTimeTravel和PlanWithUnresolvedIdentifier当前未定义，因此相应原case尚未移植；尤其后两者的time-travel拒绝与延迟planBuilder包装，必须在引入对应永久节点时补齐后再启用，不能用节点名字符串或泛型fixture冒充。真实SQL入口和默认Analyzer仍未接入，本规则当前不表示支持这些SQL路径。

### 固定测试与验证范围

本次核读固定Spark 4.0.1提交`29434ea766b0fc3c3bf6eaadb43a8f931133649e`的[CTESubstitution.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/CTESubstitution.scala)的apply、历史分支与traverse/resolveCTERelations，以及ResolverGuard.scala的配置门禁；[CTEInlineSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/CTEInlineSuite.scala)的拓扑顺序、共同父节点放置和SPARK-51625命令案例，及`cte-nonlegacy.sql`的EXCEPTION配置指令。保留CORRECTED正常替换/定义身份、放置与必要命令内联机制；有意不保留上游用于旧版本迁移的策略选择及诊断。强制内联的递归拒绝原样保留；本规则无持久化/恢复阶段。未运行上游JVM，也不据此宣称完整SQL或递归执行。

[catalyst_cte_substitution](../../modules/query/catalyst/tests/cte_substitution_test.cpp)验证依赖顺序/未引用保留、前向引用不提前解析、限定名不匹配、兄弟范围隔离、当前内层遮蔽与FROM嵌套作用域、WithCTE共同父节点、单/多Command及定义内Command策略、CTEInChildren child包装、递归id/marker及错误、表达式子查询独立收集/继承外层引用，并交给真实InlineCTE验证已解析定义的消费。Command fixture仅提供永久Command/CTEInChildren形状，未执行DML或目录操作。Guard保留case-sensitive/Hive配置门禁及其变量短路断言；SQLConf验证两个旧配置不再注册。Spark SQL会话用例验证定义/FROM/表达式子查询中的内层遮蔽及旧设置入口拒绝。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 默认Analyzer其余early batches及安装 / analysis | Substitution六规则部件已按下节构造；其余early batches和完整默认Analyzer仍缺，保持真实规则顺序与必要检查，不安装空核心规则 |
| ResolveWithCTE及递归UnionLoop解析 / analysis | [永久规则](#resolve-with-cte)已有，包括输出传播、四种shape、数量与位置检查；CheckAnalysis已有自引用位置检查调用，递归执行仍待完成，不以recursive=true当执行能力 |
| ParsedStatement/InsertIntoDir、时间旅行与延迟标识符case / LP描述、analysis | 对应节点缺失；新增时补源collectCommands与substituteCTE特定分支及保护测试，当前不启用或假匹配 |
| 完整PG/native目录与配置装配 / frontend、analysis | 保持CTE优先于目录、查询内一致比较器和错误语义，不能由组件fixture推导真实SQL已经分析成功 |

<a id="substitution-batch"></a>
## Substitution 六规则批次

[Analyzer::substitution_batch](../../modules/query/catalyst/src/analysis/analyzer.cpp)对应固定Analyzer.scala:391–402的实际六规则顺序和原fixedPoint策略（默认100、超限报错、原配置key），没有省略规则、安装NoOp或建立第二套批次注册机制。该受保护部件已被[16批默认组装结构](#analyzer-default-batches)使用；**未迁移批次在组装时拒绝，完整默认链及CheckAnalysis/PG入口仍未完成**。当前测试由明确BatchHost仅运行这一真实批次，不作为默认SQL分析器。

| 顺序与固定源 | 当前接口/合同 |
|---|---|
| OptimizeUpdateFields；optimizer/UpdateFields.scala全文、OptimizeWithFieldsSuite全文 | [原实现](#optimize-update-fields)不复制；为保持analysis→plans、optimizer→analysis无环，同一optimizer/update_fields.cpp改由analysis编译，optimizer沿现有PUBLIC依赖取得两规则符号。仅Optimize进入首批；ReplaceUpdateFieldsExpression保留原优化阶段职责，不放进Analyzer scope |
| CTESubstitution；独立同名文件全文 | [原CTE合同](#cte-substitution)，name resolver直接来自Analyzer已有Resolver查询快照，避免另设CTE配置权威 |
| WindowsSubstitution；Analyzer.scala:555–572 | [规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/windows_substitution.hpp)保留后序pruning，在WithWindowDefinition处移除wrapper并将UnresolvedWindowExpression(name)替为WindowExpression(child,spec)。Map精确名称查找，缺失抛MISSING_WINDOW_SPECIFICATION/42P20及源参数；普通SQL用child.resolveExpressions（递归且跳过analyzed），forPipeSQL用child.transformExpressions（仅该child表达式字段），两者不能互换 |
| EliminateUnions；Analyzer.scala:4113–4119 | [规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/eliminate_unions.hpp)只消除单child Union，不复用CombineUnions/RemoveNoopUnion的其他优化，也不引入重分区或Gather |
| SubstituteUnresolvedOrdinals；同名源码及Suite全文 | [规则/配置](../../modules/query/catalyst/include/lemo/catalyst/analysis/substitute_unresolved_ordinals.hpp)保留ORDER_BY_ORDINAL/GROUP_BY_ORDINAL默认true、Literal+Sort/Aggregate pruning；当前Sort主键/直接grouping的非NULL INTEGER字面量变成UnresolvedOrdinal，保留Origin、排序方向/NULL顺序/sameOrderExpressions/global/hint。BIGINT、NULL、函数/算术内部字面量不变，0和负数留给后续ResolveOrdinal检查，不在本层误拒绝 |
| EliminateLazyExpression；同名文件及unresolved.scala声明全文 | [规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/eliminate_lazy_expression.hpp)用原resolveExpressionsUpWithPruning/unknownRuleId，自底向上移除[LazyExpression](../../modules/query/catalyst/include/lemo/catalyst/analysis/lazy_expression.hpp)标记；analyzed保护保留，不复制一个本地延迟求值器 |

### 永久描述与适配

[WithWindowDefinition](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/with_window_definition.hpp)对应basicLogicalOperators.scala:860–868，持有定义map、child和forPipeSQL，output透传。定义map按固定QueryPlan.scala的mapExpressions/expressions合同是**opaque**，不是普通表达式字段：表达式收集面对Map迭代的Tuple，不递归Tuple；mapExpressions明确跳过Map。C++不把map值偷偷放进expression_arguments供通用规则重写；结构相等/hash、复制和debug JSON仍保留map内容。Map用std::map拥有不可变键和值handle，不把容器迭代顺序当SQL执行顺序。

[UnresolvedOrdinal](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_ordinal.hpp)保留源Leaf/Unevaluable/NonSQLExpression、ordinal和UNRESOLVED_ORDINAL，resolved=false，dataType/nullable拒绝；替换Sort key时去除旧native ordering binding证明，后续由原生绑定重新建立，不能把字面量的证明当成未解析select位置的证明。LazyExpression委托child的原生类型/注解/nullability但始终unresolved、nonfoldable，进入Analyzer后只消除标记，不计算数据。

[BaseGroupingSets永久描述](#grouping-descriptors)及本规则递归检测/直接children替换已有；当前只在分组集合描述内按源处理，不递归普通函数/算术。[GroupingAnalytics→Expand规则](#resolve-grouping-analytics)已有主体，GROUPING位运算仍拒绝，子查询解析须显式组装，不能据描述与ordinal组件宣称SQL域已开放。直接序号解析已有[永久规则](#resolve-ordinals)，Grouping Sets序号交接已有；分组展开剩余分支、完整窗口函数解析和DuckDB Task计算仍是后续模块，本批不以占位符替换成功声明这些语义完成。

### 验证与剩余范围

实际源码依据还包括SQLConf的两个ordinal开关及默认值、QueryCompilationErrors.windowSpecificationNotDefinedError及error-conditions.json的42P20。已读取window.sql:146–188具名window输入；SubstituteUnresolvedOrdinalsSuite的完整分析/reanalysis场景只作为后续依赖依据，未运行JVM或SQL输入。OptimizeUpdateFields已由独立源码核对确认early未绑定路径不读输出类型，已绑定改写仍须原native binder并检查完整输出合同，binder缺失/损坏或真绑定错误仍拒绝，不能为批次组合绕过。

[catalyst_substitution_batch](../../modules/query/catalyst/tests/substitution_batch_test.cpp)验证真实六规则的顺序/FixedPoint策略及共同改写，未解析UpdateFields去重/合并、CTE定义暴露后后续迭代继续优化、Window定义遮蔽/精确名字错误/pipe与analyzed差异/map opaque、INT/NULL/BIGINT/配置/来源/排序字段、Lazy多层消除与analyzed保护、单/多child Union，以及不标记analyzed。启用既有Analyzer testing保护及规则完整性校验，消费真实RuleExecutor/Tracker，不执行C++数据计算。既有[catalyst_optimize_update_fields](../../modules/engine/duckdb/tests/optimize_update_fields_test.cpp)复验源归属迁移后的DuckDB语义/绑定与Replace消费者，按范围一次集中验证，不追加全仓或nightly。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 其余early batches和完整Analyzer / analysis | Disable Hints、Hints及后续Remove Unresolved Hints已有下节真实批次部件；旧KeepLegacyOutputs部件已退出；LookupFunctions及四个保留early批次组合已有[下节](#lookup-functions)，下一步按Resolution依赖推进；本部件不替代其他必要批次/检查 |
| BaseGroupingSets分支 / 分组描述、analysis | [永久描述与ordinal消费者](#grouping-descriptors)已有；完整GroupingAnalytics展开/ALL组合等仍待分组分析模块，不假递归普通表达式 |
| 完整Window binding/Frame/Task与PG节点adapter / analysis、DuckDB、frontend | 普通/pipe替换已接，具体窗口能力仍归原owner；未绑定或未支持描述必须拒绝执行，完整配置权威接线前不推导生产可用 |


<a id="resolve-hints"></a>
## ResolveHints：提示解析与清理批次

[ResolveHints](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_hints.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_hints.cpp)对应固定Spark4.0.1 `analysis/ResolveHints.scala:1–318`；实际核读全文、`ResolveHintsSuite.scala:1–376`、`logical/hints.scala`策略/merge/handler、SQLConf的DISABLE_HINTS及ADAPTIVE_EXECUTION_ENABLED默认值，以及QueryCompilationErrors的四个hint工厂与error-conditions.json。规则不执行Join、Shuffle或AQE；只构造永久LP描述并保留提示诊断。

| 源合同 | C++采用及边界 |
|---|---|
| ResolveJoinStrategyHints；up + UNRESOLVED_HINT + ruleId | 使用现有策略全集/别名；无参数包装整个child；标识符参数只接受StringLiteral或UnresolvedAttribute，按配置resolver比较尾部，不查catalog。每个节点只记录Set.find选中的一个匹配参数，重叠参数仍可能留下未匹配诊断；C++有序set不承诺Scala hash set的选中次序 |
| applyJoinStrategyHint；词法屏障与merge | ResolvedHint直接包裹UnresolvedRelation/SubqueryAlias时允许merge，外层策略优先并回调被覆盖的旧hint；其他ResolvedHint、SubqueryAlias和UnresolvedWith停止。按原fastEquals + recurse处理相同merge，不自行折叠。新包装使用被包装节点Origin |
| ResolveCoalesceHints；down + UNRESOLVED_HINT + ruleId | 第一个非NULL TINYINT/SMALLINT/INTEGER literal才作为分区数；不接受BIGINT、数值转换或折叠。COALESCE只接受单个数值；REPARTITION构造原Repartition或RepartitionByExpression；RANGE校验仅UnresolvedAttribute后包装Ascending SortOrder；REBALANCE仅在AQE开关true时校验/构造，false留待最终清理。没有运行时AQE调整 |
| 分区属性 | 复用PartitionExpressionOptions，所有ByExpression/Rebalance使用同一查询快照的num_shuffle_partitions；不把未知数量降为1，不以hint代替物理要求校验。数量非正由永久节点构造约束拒绝 |
| RemoveAllHints / DisableHints；up + unknown ruleId | 清理未知hint前调用原HintErrorHandler；disable默认false，true使用同一诊断清理。遵守analyzed子树跳过；不吞回调异常、不静默忽略未知提示 |

Analyzer新增受保护的`disable_hints_batch`（Once）、`hints_batch`（原FixedPoint，两个源规则后追加hintResolutionRules）和`remove_unresolved_hints_batch`（Once）部件。后者在完整Analyzer中的源位置仍是Post-Hoc Resolution之后，**没有将它提前塞进early batches**。默认Analyzer仍抽象，四个保留early部件已按[下节](#lookup-functions)组合；完整Resolution等后续批次仍未安装；测试Host只组合这些真实部件，不是完整SQL分析器。HintErrorHandler由查询配置持有，缺失时构造批次明确拒绝；尚未提供生产默认logger绑定，不能把测试recording handler当生产日志。

两个字符串入口必须区分：Join StringLiteral使用已有源对应parseAttributeName；分区家族源调用SQL parser.parseMultipartIdentifier，通过`ResolveHintsSettings.parse_multipart_identifier`交给前端解析适配。未绑定时字符串分区参数抛UnsupportedAnalysisPath，不用简单字符串切分伪装完整SQL标识符解析。typed UnresolvedAttribute和数字参数不依赖该接口。C++错误工厂保留源condition/参数键，四个legacy错误在源资源中无SQLSTATE，因此为空；class展示使用永久node_name，SortOrder集合使用C++节点诊断列表，SQL表达式使用DuckDB渲染，未冒充JVM类名或Scala集合格式。

[catalyst_resolve_hints](../../modules/query/catalyst/tests/resolve_hints_test.cpp)验证策略别名、尾部/大小写/重叠匹配、Origin、merge冲突及相同merge、词法屏障、未知提示、byte/short/int与NULL/BIGINT拒绝、分区数量快照、range排序描述、空参数、AQE禁用不校验、SQL parser缺失拒绝及fixture接口交接、真实批次顺序/扩展及清理诊断。源Suite依赖完整Analyzer/SQL的场景仅抽取规则合同，未运行JVM、PG SQL、目录/视图解析、Join或Shuffle计算。实际结果以runner报告为准。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| View永久LP及hint屏障 / plans、analysis | 正式View及typed hint屏障已有[View合同](#eliminate-view)；捕获配置解析已按[ViewResolution](catalyst-catalog.md#view-resolution)接续，生产目录加载/native资格仍待补齐，源说明hint批次通常尚未产生View，不能以node_name字符串匹配替代 |
| SQL multipart identifier parser绑定 / frontend adapter | 数字/typed属性路径可规划；字符串分区列名明确拒绝。绑定真实PG解析及owned名称结果，验证空格/引用点号/转义/错误Origin，再开放该路径 |
| Unicode hint名称 / analysis | 当前名称识别仅ASCII；非ASCII名称（包括未知名称）明确拒绝，防止源Locale.ROOT可识别的BROADCAſT/REPARTıTıON被静默忽略。完成Unicode ROOT折叠及已知/未知名称反例后解除限制；不影响关系标识符的查询resolver |
| 默认HintErrorHandler / analysis入口组合 | 当前必须注入真实handler；补源logger对应的生产日志/诊断接入与回调异常测试，不用NoOp消除缺口 |
| 完整Analyzer批次 / analysis | 旧KeepLegacyOutputs部件已退出；四个保留early组件含LookupFunctions已组合；尚缺完整Resolution等后续批次；按源顺序装配并证明前后错误优先级及正式PG入口，不将这些批次片段视为完成 |


<a id="keep-legacy-outputs"></a>
## 命令输出 Schema：固定当前列名

旧 KeepLegacyOutputs 规则、会话快照字段及专属 Analyzer early batch 已移除，不再将当前列名改为历史版本名称。四个永久命令描述节点仍归 [v2Commands](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_commands.hpp)：ShowTables 输出 namespace/tableName/isTemporary，ShowNamespaces 输出 namespace，DescribeNamespace 输出 info_name/info_value，ShowTableProperties 输出 key/value。

命令描述保留显式 output、fresh ExprId、类型、NULL、comment、遍历/复制及结构身份合同；输出描述不表示目录查询或命令执行已经接入。[catalyst_command_output_schema](../../modules/query/catalyst/tests/command_output_schema_test.cpp)保留默认输出、属性身份、复制与hash相关断言。旧改名测试随旧规则退出，本次未编译或运行这些测试。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| UnresolvedNamespace等命令目标解析 / plans、analysis、catalog | 永久定位节点和ResolveCatalogs generic组件已按[目录合同](catalyst-catalog.md#resolve-catalogs)接入；变量/生产temp-view及完整命令解析仍缺，未开放真实PG命令 |
| PG命令映射与执行 / frontend adapter、execution | 输出描述已移植不代表SQL命令已运行；补权限、catalog绑定、正式命令执行及行内容验证。不在普通Task算子间增加导出导入 |
| 其余v2Commands节点 / plans | 未迁ShowTablesExtended等命令仍未支持，必须按源节点及对应机制移植；不把命令描述当作执行能力 |
| 完整earlyBatches与默认Analyzer / analysis | 函数节点/本地registry基础已有下节；LookupFunctions规则及四个保留early batch部件已有[下节](#lookup-functions)，生产builtin/internal填充、完整目录/View与Resolution仍缺，不能以空批次或bool回调绕过；源顺序与错误优先级验证后方可装配 |


<a id="function-registry"></a>
## 函数注册表与未解析函数主干

[FunctionRegistryBase/SimpleFunctionRegistryBase/EmptyFunctionRegistryBase及FunctionRegistry派生](../../modules/query/catalyst/include/lemo/catalyst/analysis/function_registry.hpp)对应固定Spark4.0.1 `analysis/FunctionRegistry.scala:49–105、196–323`完整接口和状态机制。实际核读这些范围、107–194反射工厂，以及FunctionIdentifier与ExpressionInfo全文。**这里只移植注册表基础，不宣称同文件的内建函数映射、反射构造器、internal/builtin初始化或完整LookupFunctions已迁移。**

| 源合同 | 当前采用与适配 |
|---|---|
| FunctionRegistryBase[T] | metadata lookup、builder lookup、builder dispatch、list、drop、clear、register及createOrReplaceTemp接口分开；functionExists虚调metadata lookup，不构造表达式、不执行计算 |
| FunctionIdentifier | [永久值描述](../../modules/query/catalyst/include/lemo/catalyst/function_identifier.hpp)保留funcName/database/catalog，catalog存在须有database；nameParts保留分段，quotedString双写反引号，to_string按源unquotedString。拼接字符串不是注册键或codec |
| SimpleFunctionRegistryBase | info/builder同一条目原子替换；函数名独立规范化，database原样，按源V1局部表重建键时丢弃catalog。不能用于多catalog永久函数权威。internalRegisterFunction不做规范化；list为快照，不承诺顺序 |
| 同步与builder边界 | 元信息/表操作在可重入mutex内；dispatch锁内取shared builder，锁外调用；builder错误原样传播且不删除条目。Builder是表达式/计划构造接口，不是C++值计算器 |
| 替换诊断与clone | info与builder对象身份有变化时记录覆盖警告，未注入sink时输出标准诊断流；相同对象不重复警告。clone复制map并共享info/builder对象身份；后续注册/drop/clear互不影响 |
| Empty及clone默认 | Empty每种操作均明确拒绝，不伪装为空查询；singleton clone返回自身。FunctionRegistry默认clone拒绝，Simple提供真实复制；Simple保留可派生/虚metadata查询，供源消费者计数和扩展 |

C++以shared不可变closure保留Scala Function1对象身份。Builder适配显式提供class_name与构造函数，便利注册据此生成ExpressionInfo；不通过JVM反射或typeid伪造实现类名。名称Locale.ROOT折叠目前只支持ASCII函数名，非ASCII普通注册/lookup/drop明确抛UnsupportedAnalysisPath；database/catalog保持owned原样。该限制不等于允许把未知函数静默当作不存在。

[ExpressionInfo](../../modules/query/catalyst/include/lemo/catalyst/expressions/expression_info.hpp)及[实现](../../modules/query/catalyst/src/expressions/expression_info.cpp)保留源12个说明字段、完整/简便/旧extended构造器、nullable className/db/usage和所有getter。保留参数/示例拼接、N/A.、_FUNC_替换、note/deprecated格式、group/source白名单、since主版本检查及五个原错误condition/参数。source标签只是元信息，不表示这些语言运行时已接入。C++错误用ExpressionInfoError承载invalid_argument与原condition；输入不含Java null的非空字符串字段由值类型保证，源assert以始终生效的参数检查承接。Java正则replacement中函数名含`$`或反斜杠的特殊展示路径明确拒绝，未声称该展示细节全部迁移；since只检查首段，与源一致，不加强为完整x.y.z。

[UnresolvedFunction](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_function.hpp)及[实现](../../modules/query/catalyst/src/analysis/unresolved_function.cpp)对应`unresolved.scala:366–410`：完整七字段nameParts/arguments/isDistinct/filter/ignoreNulls/orderingWithinGroup/isInternal，children严格按arguments、可选filter、排序排列，重建正确拆分四种组合并拒绝非SortOrder排序孩子。resolved恒false、nullable/dataType明确拒绝，保持UNRESOLVED_FUNCTION及quoted prettyName；它不是已绑定函数，也没有C++求值实现。该节点和ExpressionInfo归expressions；注册表归analysis，不能产生反向引擎依赖。

QueryCompilationErrors补FunctionIdentifier版`unresolvedRoutineError`，实际核读源889–895及UNRESOLVED_ROUTINE/42883资源；该重载只引用funcName，搜索路径字符串按DataTypeErrorsBase.toSQLId先parseAttributeName再分段引用，保留与nameParts+Origin重载的区别。未查到注册表条目不等于永久catalog没有该函数。

已核读源测试：ExpressionInfoSuite:32–128的说明/格式/错误；SessionStateSuite:80–102的clone隔离；LookupFunctionsSuite:76–119的registered metadata与persistent existence分离。未找到同名FunctionRegistrySuite，未把未读的内建函数或示例SQL计算当作移植证据。[catalyst_function_registry](../../modules/query/catalyst/tests/function_registry_test.cpp)验证七字段及四种children重建、未解析访问拒绝、信息格式/原错误、local key/大小写/原始内部注册、metadata不触发builder、exists虚分派、覆盖警告、clone共享与隔离、锁外builder的跨线程反例、builder失败不删条目及Empty拒绝。测试builder只产生描述，不计算SQL值；没有运行JVM、PG或完整函数解析。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| SessionCatalog/FunctionResolution与LookupFunctions / analysis、catalog | builtin/temp metadata、builtinOperators优先级、视图temp权限/记录和internal分支已有[目录合同](catalyst-catalog.md#function-metadata)；生产registry填充仍缺；永久FunctionCatalog及LookupFunctions查询内成功缓存已有[下节](#lookup-functions)；Simple Sanity Check已按下节组合，生产目录/原生绑定仍缺，不以单bool回调替代 |
| builtin/internal及functionSet人口 / analysis、DuckDB适配 | 源伴生对象的表达式映射/初始化未迁移；由DuckDB目录提供真实资格与原生builder，不复制Spark值计算。ResolverGuard函数分支仍不启用，不能将空注册表冒充默认builtin集合 |
| 反射/注解、alias/named/lambda及table function支撑 / analysis、表达式适配 | 泛型注册表结构已保留，源107–194与985以后builder工厂尚未迁移；TableFunctionRegistry三类及会话查找核心已按[目录 owner](catalyst-catalog.md#table-function-registry)接续，builtin人口/GeneratorBuilder工厂仍缺；用C++显式factory及DuckDB绑定承接，验证错误/参数重排后逐步启用 |
| Unicode ROOT函数名与展示元字符 / analysis、metadata | 普通注册/查询的非ASCII名称与说明replacement特殊字符路径明确拒绝。补源折叠和Java展示语义反例后解除限制；不阻塞现有ASCII元信息主干 |


<a id="lookup-functions"></a>
## LookupFunctions 与五个 early batches

[LookupFunctions](../../modules/query/catalyst/include/lemo/catalyst/analysis/lookup_functions.hpp)及[实现](../../modules/query/catalyst/src/analysis/lookup_functions.cpp)对应固定Spark4.0.1 Analyzer.scala:2075–2110全文，属于Simple Sanity Check/Once。实际核读LookupFunctionsSuite.scala全文及DataSourceV2FunctionSuite:143–167；不把预查成功解释为参数绑定、关系解析或函数执行成功。

| 源合同 | 当前行为 |
|---|---|
| resolveExpressionsWithPruning(UNRESOLVED_FUNCTION) | down遍历、unknown_rule_id、analyzed跳过；每个函数先查真实FunctionResolution builtin/temp/internal metadata。保留原UnresolvedFunction及全部参数/flags；不改resolved、不调用bind |
| externalFunctionNameSet | 每次apply创建，只缓存成功的完整分段catalog/namespace/name；先查registered metadata，再查缓存。caseSensitive=false仅对缓存键每段ROOT折叠（当前非ASCII明确拒绝），实际functionExists接收原Identifier。无跨apply/查询或negative缓存 |
| 永久目录预查 | 沿真实RelationResolution.expand_identifier与LookupCatalog.catalog_and_identifier定位，再用真实FunctionCatalog能力及默认/重载exists；不调用resolve_relation，不将插件故障当不存在 |
| 失败优先级与诊断 | 函数不存在先于未定义关系报UNRESOLVED_ROUTINE/42883；保留原nameParts与Origin。searchPath第三项严格取已解析catalog.name + 当前catalogManager.currentNamespace，不替换为目标ident.namespace |

两个unresolvedRoutineError重载均按DataTypeErrorsBase.scala:27–36格式化SQL标识：String先parseAttributeName，Seq直接引用分段，并移除源自动子查询前缀。固定上游suite期望`system`/`builtin`分别引用，不能用整串反引号包装`system.builtin`；注册表合同测试同时验证此格式。错误资源/能力错误沿[目录合同](catalyst-catalog.md#function-catalog)保留原condition和SQLSTATE，诊断字符串不是可执行SQL。

Analyzer新增protected `simple_sanity_check_batch`及`early_batches`，四个保留部件按原相对顺序组合：Substitution、Disable Hints、Hints（后接扩展）、Simple Sanity Check。目录/函数依赖按源职责组合为owned对象，共享同一CatalogManager、会话registry、查询case-sensitive和LookupCatalog配置；internal引用由已有查询配置注入。**Analyzer仍因check_analysis0和is_view而抽象；默认batches已有[批次组装结构](#analyzer-default-batches)，Resolution等未迁移批次在组装时拒绝，没有发布能接受SQL的半成品默认Analyzer。** Remove Unresolved Hints仍在其后续原位置，不并入early。

[catalyst_lookup_functions](../../modules/query/catalyst/tests/lookup_functions_test.cpp)验证三个永久引用仅查一次/每个registered出现都预查、重复apply重新查询、catalog变化不沿用旧缓存、大小写与完整分段/原Identifier、命名空间隔离、原函数/参数保持未绑定、analyzed跳过、missing与capability不同错误、Origin/searchPath、未定义函数优先于未定义关系，以及真实四批次顺序和执行交接。FunctionCatalog测试仅吞typed NoSuchFunction，不吞同SQLSTATE/condition的普通错误；绑定计数证明预查不绑定。早期Host只执行真实部件，完整CheckAnalysis明确拒绝，未运行JVM、PG SQL或函数计算。

待办仍是生产builtin/internal与永久目录填充、V1目录/UDF权限加载、完整FunctionResolution原生绑定、Resolution/后续Analyzer批次与最终CheckAnalysis。缓存/预查与早期批次合同不再登记为未实现；函数/复杂类型的独立绑定分支按原owner推进，不阻塞其余框架模块。


<a id="resolve-relations"></a>
## ResolveRelations：fixed-point 关系解析与 bridge 发布

[ResolveRelations](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_relations.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_relations.cpp)对应固定 Spark 4.0.1 `Analyzer.scala:1119–1267` 的永久规则，canonical name 为 `org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations`，使用已有 RuleId。当前移植 UnresolvedRelation 查询分支及公开 resolveRelation helper：沿源 resolveOperatorsUpWithPruning(AlwaysProcess, ruleId) 执行，复用 analyzed 子树跳过、Origin/tags 与 ineffective rule 机制。helper 调用既有 RelationResolution；只有成功 LP 才向当前 AnalysisContext 的可选 AnalyzerBridgeState.relationsWithResolvedMetadata 发布，以原 UnresolvedRelation 为 key，保留源 map 覆盖行为；missing 不发布，真实错误透传，不手工标记 analyzed。

此规则只负责关系解析，不绑定 Project 中未解析属性，也未装入名为 Resolution 的不完整默认批次。Analyzer 仍为抽象基类，ResolveReferences基础分派及Aggregate虚拟子规则已有下节组件；完整批次、其余专用分支和CheckAnalysis主体仍待迁移。当前 RelationResolution 返回的永久 batch V2 关系已可经该规则成为 SubqueryAlias(DataSourceV2Relation)。View 正式描述与目录返回节点的[ViewResolution](catalyst-catalog.md#view-resolution)已接同一 Analyzer 原回调；预先输入的未解析 View/native资格仍拒绝；DDL/write/RelationTimeTravel 等 LP 类型及其专用分支仍未定义/迁移，不能由 UnresolvedRelation 分支推导完整 ResolveRelations 已移植；源 resolveViews/unwrapRelationPlan/lookupTableOrView 在开放这些节点前必须补齐。

固定版本的两个分析器覆盖域不同。已实际核读 `Resolver.scala:192–211,402–427`、`sql/core/.../DataSourceResolver.scala:45–69`：single-pass 通过扩展处理数据源，而该源扩展只接纳 LogicalRelation，未接纳 DataSourceV2Relation。保持此源拒绝边界，不为让 V2 提前跑通而在 Resolver 里新增特例或伪造数据源扩展。`ResolutionValidator.scala:105–109` 已用通用 MultiInstanceRelation 验证关系节点，本批无需新增类型白名单。Bridge 保存元信息不等于 single-pass 能解析其全部节点。

已实际核读 Analyzer ResolveRelations 全文、上述 Resolver/DataSourceResolver/Validator 源，以及 AnalysisSuite:125–149 的 relation/qualified attribute 组合案例。上游案例需要完整Analyzer，未在本地运行，不作为属性解析已完成的证据。[本地合同测试](../../modules/query/catalyst/tests/resolve_relations_test.cpp)通过真实RuleExecutor的独立fixture批次、真实目录/加载规则、bridge和Validator，验证关系先解析而属性保持未解析、成功发布/同key替换、missing/故障不发布、cache属性刷新、可选bridge和规则不认证analyzed；single-pass消费同bridge时避免重载但仍明确拒绝V2。不运行数据读取、PG SQL或完整Analyzer；fixture批次不是生产默认入口。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| ResolveReferences 与完整 Resolution 批次 / analysis | 关系规则自身不绑定属性；[ResolveReferences组件](#resolve-references)已有基础属性/缺列分派，仍需各专用子规则、原生collation和完整默认批次 |
| View/DDL/write/time-travel节点分支 / plans、analysis、catalog | View 永久 LP 与目录返回 View 的[捕获环境解析](catalyst-catalog.md#view-resolution)已接；预先输入未解析 View 在 child 绑定前仍拒绝，其余目标节点尚缺。按原字段/父节点专用保护、View上下文和错误合同移植，开放节点前补齐ResolveRelations专用分支，不以通用递归替代 |
| V1 LogicalRelation 与 DataSourceResolver / datasource、analysis | single-pass源扩展及其V1节点尚未迁移；先按源职责定义/适配，再接Resolver扩展。固定版本不支持V2的single-pass边界仍保留，不自行扩覆盖域 |
| 生产目录、完整检查和入口 / PG adapter、catalog、analysis | 测试目录返回Table元数据，不证明业务表/权限/Task执行；默认Analyzer/CheckAnalysis和PG新链路仍需完整闭合 |


<a id="column-resolution-helper"></a>
## ColumnResolutionHelper：fixed-point 共享属性解析合同

[ColumnResolutionHelper](../../modules/query/catalyst/include/lemo/catalyst/analysis/column_resolution_helper.hpp)及[实现](../../modules/query/catalyst/src/analysis/column_resolution_helper.cpp)对应固定 Spark 4.0.1 `ColumnResolutionHelper.scala`。共享解析和 DataFrame 定向递归方法均已按固定源阅读并写入；DataFrame 实现单列在 [同模块实现](../../modules/query/catalyst/src/analysis/column_resolution_helper_dataframe.cpp)。literal function/native 绑定、非空变量与配置资格仍未闭合，不声称整个 helper 已验收。保留源公开的plan output/children解析、带plan ID children lookup、assignment及variable lookup接口，以及missing attrs、outer ref、aggregate、LCA、last resort等protected接缝。SQLConf以ColumnResolutionSettings/comparator快照适配，不引入另一个作用域或单机Binder。

普通解析沿已有 LogicalPlan.resolve/resolve_children 和 AttributeSeq。表达式按源top-down：已resolved直接返回；未bound的LambdaFunction整子树跳过；UnresolvedAttribute先列查找、再literal function资格；嵌套field返回Alias时只保留顶层Alias，内部表达式去掉别名。UnresolvedExtractValue先解析child，再交已有ExtractValue描述工厂；不在C++取数据或计算值。复制tags并沿CurrentOrigin处理。基础表达式层NameResolutionError在analysis边界转换为保留condition/SQLSTATE/parameters/cause的AnalysisException，避免基础库反向依赖analysis。throws=false只捕获AnalysisException并返回整个原表达式，其他错误与Unsupported不被吞掉；children入口按源始终strict。

resolve_exprs_and_add_missing_attrs按源50–99实现：已完整引用不重写；Unary递归补查，Distinct/SubqueryAlias/[PipeOperator](catalyst-logical-plan.md#pipe-operator)阻断向下补列；Project追加真正缺失且在新child输出内的属性并保留tags，Aggregate只追加与grouping语义相等的属性，否则返回原表达式/原计划，Generate清空unrequired_child_index以恢复必需输入。属性集合以ExprId处理，保留native类型及注解，不构造Gather或物化。PipeOperator正式节点及源递归屏障已接入；PipeExpression资格分析与SQL入口仍待闭合。

outer ref只沿源 outerPlan.resolveChildren 和 SubExprUtils.wrap_outer_reference；普通outer查找的AnalysisException按源抑制，其他故障透传。UnresolvedHaving对Aggregate input/output的outer查找已随[两阶段LCA](#resolve-lateral-column-alias-reference)接通；[TempResolvedColumn](#resolve-aggregate-functions)及hasTried重试/清理已接通。last resort保持outer→variables顺序：实际session/local变量manager为空（或EXECUTE IMMEDIATE排除local）时可证明无变量候选，保留未解析表达式；变量manager非空时明确拒绝未移植的VariableReference/名字规范化和资格路径，不能把已有变量当不存在。变量候选按源从最多三段的最长前缀开始，逐步剥离nested fields；view对每个候选执行原样引用名单检查，未记录的候选不参与查找，已记录的嵌套变量必须进入当前明确拒绝路径，不复制变量状态。

未移植的literal functions（CURRENT_DATE/CURRENT_TIMESTAMP/CURRENT_USER/USER/SESSION_USER/grouping__id）在列未命中后明确拒绝native绑定，列优先级保留。未匹配的非ASCII名字到达literal-function查找时也明确拒绝，避免以ASCII case fold伪称完整源匹配。带 PLAN_ID_TAG 的 UnresolvedAttribute（含0）与 DataFrame star 已按[定向列与视图映射](#column-resolution-directed)接续，非法计划引用仍先报错，不能无条件退化为普通名称解析。LCA开启时按[两阶段LCA合同](#resolve-lateral-column-alias-reference)标记前序alias并保护未解析占位；关闭时保留输入。Aggregate的TempResolvedColumn路径按[聚合候选解析](#resolve-aggregate-functions)标记、重试和清理。GetColumnByOrdinal/GetViewColumnByNameAndOrdinal 已按同节接续；VariableReference 等非空变量描述/绑定仍未开放。

该helper已由[ResolveReferences组件](#resolve-references)消费，完整默认Resolution批次仍未装配，不能由直接属性解析通过推导完整Analyzer或默认SQL可用。已读Analyzer.scala:1453–1535,1554–1635,1745–1779以核对专用规则、冲突等待、Project/LCA/last-resort和Filter补列顺序；其余DML/对象分支已随下节主规则核读，但当前未移植。完整ResolveReferences默认开启的CollationRulesRunner必须有真实native provider，不能静默关闭或注入no-op。固定tar未定位独立ColumnResolutionHelperSuite；已核读AnalysisSuite:125–149的关系/属性案例和1342–1354的nested HAVING案例，后者依赖尚未迁移的完整规则，只作后续验收依据，未运行JVM。

[本地合同测试](../../modules/query/catalyst/tests/column_resolution_helper_test.cpp)验证普通output/children解析、strict/probe与非分析故障传播、嵌套Alias/native注解、assignment、unbound lambda、旧 Connect 拒绝、literal函数/列优先、Project补列及tags、Distinct/alias屏障、Aggregate grouping限制、真实Explode描述的Generate输入恢复、outer引用及变量拒绝、未知LCA保持未解析。全为计划/表达式描述操作，不执行数据，不验证PG、完整相关子查询、native collation或完整ResolveReferences。当前源码继续只写不测；该测试第127行的旧 UnsupportedAnalysisPath 断言已不适用，现在非法 plan ID 应为 CANNOT_RESOLVE_DATAFRAME_COLUMN/AnalysisException，按用户要求本包没有修改或执行测试。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| ResolveReferences与CollationRulesRunner / analysis、DuckDB语义适配 | helper和ResolveReferences基础分派已有下节组件；完整Resolution批次及DML等专用分支仍缺，Sort已有下节组件，Aggregate引用解析已有下节组件；默认开启collation需真实native规则 |
| LCA/TempResolvedColumn/变量表达式 / expressions、analysis | [LCA两阶段](#resolve-lateral-column-alias-reference)已有源机制；TempResolvedColumn已有[候选解析](#resolve-aggregate-functions)，非空变量路径仍拒绝，按各自源节点与资格继续迁移，不以single-pass注册表替代fixed-point机制 |
| Connect定向列及特殊列描述 / expressions、analysis | 永久节点与完整定向算法已按[本节](#column-resolution-directed)写入；保源深度/metadata/过滤与错误差别，生产 producer、native 输入资格及真实组合尚未验收 |
| literal function及非ASCII匹配 / analysis、原生语义适配 | 在列查找失败后明确拒绝这些名字；按DuckDB目录/当前时间会话事实建立长期表达式及native绑定，不在C++计算 |
| UnresolvedHaving、PipeOperator及完整缺列上下文 / plans、analysis | UnresolvedHaving描述/outer查找和LCA屏障已有；Having→Filter/聚合解析仍待迁移；PipeOperator描述及缺列递归屏障已有，PipeExpression资格和其余typed域仍待接通，节点未resolved不能当普通Filter执行 |


<a id="column-resolution-directed"></a>
## ColumnResolutionHelper：定向列、星号与视图输出映射

本包补写固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ColumnResolutionHelper 中完整 DataFrame 递归方法组、GetColumnByOrdinal/GetViewColumnByNameAndOrdinal 两个 top-down case，以及 unresolved.scala 的三个永久 leaf。解析继续由原 helper/LogicalPlan/AttributeSeq 承担，递归结果是帧内 Borrow/optional，不保存第二个 plan ID 注册表、候选缓存或状态权威。

GetColumnByOrdinal 是零基 ordinal（与 SQL ORDER/GROUP 的一基 UnresolvedOrdinal 不同），保原 native 类型描述；只按真实候选数组取列，不插隐式 cast 或分配新 ExprId。范围错误为 COLUMN_ORDINAL_OUT_OF_BOUNDS/22003，携带 ordinal、attributesLength、attributes。GetViewColumnByNameAndOrdinal 按当前原 comparator 过滤同名输出，先严格核对 expectedNumCandidates，再取同名候选中的 ordinal，保重复列顺序；不允许“取第一个同名列”掩盖 schema drift。数量变化报 INCOMPATIBLE_VIEW_SCHEMA_CHANGE/51024，保 viewName/colName/expectedNum/actualCols 与永久 DDL 或临时重建建议。畸形 marker 的索引错误仍是非 AnalysisException，不被 probe 模式吞成普通未命中。两类节点是 Unevaluable/NonSQLExpression，复制保全部字段；View marker 的 stringArgs 隐藏修复 DDL，结构相等/Hash/JSON 仍保该字段。类型只沿现有 QualifiedNative 存储，无数据求值。

定向列在常规 resolve_expression 之前运行，因此 plan ID 不存在时即使 throws=false 也报 CANNOT_RESOLVE_DATAFRAME_COLUMN/42704。无 tag 保普通名称解析；有 tag（包括0）才递归。命中计划停止向下：普通列调用 plan.resolve，metadata tag 存在时只接受单段并走原 metadata getter。源 AnalysisException 及其 native NameResolutionError 对应值仅在此命中解析处抑制；其他故障原样传播。递归列搜索把 Union 当叶子。每层返回可选 (NamedExpression, depth) 与独立 matched；完整计算兄弟结果后按深度稳定排序，唯一 depth=0 可以压过更深候选，两个 depth=0 或多个更深候选报 AMBIGUOUS_COLUMN_REFERENCE/42702，不用最近深度或相同 ExprId 自行去重。

每一层都以引用集合检查候选是否仍在该层 outputSet（metadata 访问加 metadataOutput），自连接右支已被 Project 隐藏的旧身份不能混入外层。候选被过滤仍保 matched=true，后续按源允许缺列普通解析；找不到 plan ID 才是非法 DataFrame 引用。DataFrame star 单独递归为既有 ResolvedStar，不继承 Star/NamedExpression，不能直接当普通 '*' 展开。它不采用列的 Union 屏障和 depth=0 优先，多个 surviving 分支总报歧义；每层用 output+metadata 检查全部表达式引用，空输出保合法 ResolvedStar(empty)。既有 ResolveReferences 继续在下一 fixed-point 迭代消费 ResolvedStar，不新增解析批次。

新增错误沿原 QueryCompilationErrors 工厂，condition/SQLSTATE/参数及原表达式 origin 对齐固定资源；诊断沿既有 to_pretty_sql/to_sql_id。所有长期节点用 PlanningFields/Member Trace、prepare/noexcept consume 及原 native qualification；递归只持当前 owner frame 内借用，不持 Catalog/Connection/执行结果。实现仍在 analysis target，基础表达式库不反向链接 analysis。

**证据与保留范围：** 实读固定 ColumnResolutionHelper 的整组 resolveDataFrameColumn/ByPlanId/Recursively、resolveDataFrameStar/ByPlanId/Recursively 与 tryResolveColumnByPlanChildren，以及 unresolved.scala:916–923/1029–1048、QueryCompilationErrors 对应四工厂和固定 error-conditions.json。现有 column_resolution_helper_test.cpp:100–130 的 strict/probe、tags、native failure 与旧 plan ID 拒绝断言、固定 SQLViewSuite:885–896 的 schema 改变诊断及 DataFrameSelfJoinSuite 的 alias/歧义场景仅作源码阅读依据，均未执行；经典 Dataset 自连接测试不等于 Connect plan ID 路径验证；尝试读取固定 SparkConnectPlannerSuite 的缺失 Git blob 时上游网络失败，未据此文件作实现或覆盖声明。PG 不新增 DataFrame API 或 View 目录 producer；single-pass View/视图列分派已按[后续原模块](catalyst-catalog.md#single-pass-view-resolver)接续，native 输入资格仍保原域，View captured comparator/provider 匹配仍归[原 owner](catalyst-catalog.md#view-resolution)。当前只写代码，没有编译、测试、测试修改或独立 review，不宣称正式 SQL/Connect/View 可执行。

<a id="resolve-references"></a>
## ResolveReferences：属性分派与专用边界

[ResolveReferences](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_references.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_references.cpp)对应固定 Spark 4.0.1 `Analyzer.scala:1453–1956`。已核读规则全文；当前按源保留Rule + ColumnResolutionHelper、canonical name、apply/doApply/hasConflictingAttrs/containsStar/expandStarExpression等长期接口。apply先运行已有CollationRulesRunner再do_apply；SQLConf对应开关默认true，缺provider构造时拒绝，不能自动禁用或注入no-op。组件测试显式关闭此开关仅验证整数/布尔/集合描述的列绑定，不作为native collation验证。

do_apply沿源resolveOperatorsUp，使用unknownRuleId；analyzed保护和Origin/tags走已有AnalysisHelper。先等childrenResolved，再等DeduplicateRelations消除孩子之间的ExprId冲突。同一孩子内的重复不构成冲突；Union专门为同一孩子内后出现的重复列添加Alias、新ExprId和`__is_duplicate=null` metadata，第一项保留原属性。项目/过滤等后续解析不能提前绕过该等待。

| 已接分派 | 采用机制与界限 |
|---|---|
| Project | 有Star时走扩展列表；普通表达式按basic→LCA→last resort顺序，复用helper已有明确拒绝。仅已支持的基础属性/嵌套字段可闭合，LCA走两阶段规则，未支持变量不吞错 |
| Filter | 先basic，再aggregate候选，再缺列恢复，最后outer/变量。新增后代属性后，以外层Project恢复原始输出；未新增输出时保持源原child选择，不创建Exchange或执行阶段 |
| RepartitionByExpression | 基础解析→缺列恢复→last resort；保留explicit/default分区数、advisory size及已有query配置。恢复属性后投影回原输出，不改成单task |
| Generate | generator已resolved时不绑定generator output；否则仅按child.output绑定generator，再typed重建，保留unrequired/outer/qualifier/output |
| Star与函数 | 以[永久Star/ResolvedStar](catalyst-expressions.md#star)及 UnresolvedStar/Base 做RTTI分派；[成组消费者](#resolve-references-star)包含源 COUNT(*)/COUNT(tbl.*)资格、STRUCT/ARRAY/IN、Aggregate/Unpivot 和真实 trailing-comma 诊断；保全部函数修饰语，仍无 Regex/hash 专用永久节点 |
| deserializer及generic | 包含UNRESOLVED_DESERIALIZER时按源等待专用规则；最后普通分支才mapExpressions(resolveExpressionByPlanChildren(...,includeLastResort=true))。不以generic替代已有专用分支 |

Aggregate已交给下节[ResolveReferencesInAggregate](#resolve-references-in-aggregate)，包括已resolved节点的grouping alias清理；LCA已接两阶段规则，仍受变量/特殊列能力边界限制。需解析或有missing input的Sort交给[ResolveReferencesInSort](#resolve-references-in-sort)，保留源优先级与输出恢复。Aggregate star/ordinal、Generate 非法 star、STRUCT/ARRAY/IN、Unpivot 和缩短列表的 trailing-comma 已按[Star 消费包](#resolve-references-star)写入。Regex/hash 专用节点、DML/SetVariable/Merge/MapGroups/CoGroup 等节点或专用规则仍未定义/接通；UnresolvedHaving仅有描述/outer作用域/LCA屏障，完整Having解析仍缺，开放节点前须补源对应case，不能任其落到generic。

Star的outer fallback沿源仅允许outer Project/Aggregate/CollectMetrics；再次展开失败时保留原AnalysisException，C++bad_alloc和Cancelled直接透传。当前具体ResolvedStar不需要名称查找，因此完整UnresolvedStar/outer-star行为未作运行验证；不得据此宣称相关子查询Star已支持。

已核读`unresolved.scala:432–444,901–905`、ResolveReferences全文、`ResolveReferencesInAggregate.scala:53–108`，以及AnalysisSuite:125–149、1463–1475、1751–1758相关属性/去重案例；未定位独立ResolveReferencesSuite，未运行上游JVM。Source专用DML函数虽已阅读，当前仍未移植；源码阅读不记为功能覆盖。

[本地测试](../../modules/query/catalyst/tests/resolve_references_test.cpp)覆盖孩子/冲突等待、同孩子重复Union列、新ExprId/metadata、Project基础绑定、Filter缺列并恢复输出、Repartition保留7分区/advisory及输出、Generate绑定、ResolvedStar/COUNT字段保真、默认collation缺失拒绝及provider故障传播。[关系组合测试](../../modules/query/catalyst/tests/resolve_relations_test.cpp)进一步把真实TableCatalog→RelationResolution→ResolveRelations的元信息LP交给本规则绑定属性，并用既有ResolutionValidator验证；catalog fixture不读取真实数据。未证明完整Analyzer/PG SQL、collation、完整Aggregate/Sort分析、DML或Task编译完成，且不标记analyzed。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| ResolveReferencesInAggregate / analysis | 源虚拟子规则主体和父规则分派已按[下节](#resolve-references-in-aggregate)接通；LCA/变量和函数native绑定依赖shared helper/后续规则，不代表完整聚合SQL分析完成 |
| ResolveReferencesInSort / analysis | 主体与父分派已按[下节](#resolve-references-in-sort)接通；TempResolvedColumn已接[聚合候选解析](#resolve-aggregate-functions)，native排序能力仍按原生owner补齐，不将引用绑定当成完整Sort分析 |
| UnresolvedStar/Base及复杂star / analysis expressions | 永久 UnresolvedStar/Base 和普通消费者已按[Star 消费包](#resolve-references-star)接续；Murmur3Hash/XxHash64、Regex/EXCEPT/WithColumns 等独立类/策略仍待其原生描述与真实绑定，不以 node_name 或不同 hash 替代 |
| 原生collation及完整默认Resolution批次 / 原生语义适配、analysis | 默认prepass仍需要真实DuckDB规则；基础两规则组合不等于生产Analyzer，按源次序接所有规则/必要检查后再切入口 |
| DML/对象/特殊命令描述与分派 / plans、analysis | 仍未开放这些node family；保留源DEFAULT提前解析和target/source作用域，不以普通递归替代 |


<a id="resolve-references-in-aggregate"></a>
## ResolveReferencesInAggregate：分组引用与 ALL 推断

[ResolveReferencesInAggregate](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_references_in_aggregate.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_references_in_aggregate.cpp)逐项对应固定 Spark 4.0.1 `ResolveReferencesInAggregate.scala:1–221`。保持源virtual rule（ColumnResolutionHelper + AliasHelper），由ResolveReferences持有并调用，不独立注册批次或另设RuleId。源apply、group-by alias/ALL推断、containsAttribute及公开checkUnresolvedGroupByAll接口均有C++对应；SQLConf groupByAliases默认true，透过父规则配置传入。计算类型/函数状态仍归DuckDB，本模块只改LP和表达式引用。

apply保留顺序：优先按孩子输出解析group/select；若孩子是AppendColumns，按源改用AppendColumns的孩子解析以避开serializer同名字段；select再经LCA和outer/变量last resort。**只有全部select表达式resolved后**，才按group-by alias→ALL→last resort处理grouping，并拒绝grouping中的LATERAL_COLUMN_ALIAS_REFERENCE（源`UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY/0A000`）。select尚未resolved时，grouping只保留basic结果，不提前借outer作用域或别名推断。无论Aggregate是否已resolved，都只对已resolved的grouping表达式trimAliases，未resolved的Alias继续保留；Aggregate hint和select输出身份不丢失。

alias匹配按查询name comparator，普通孩子列先于select alias；groupByAliases=false不执行alias替换。ALL仅识别单个、单段、未解析且名称大小写等于ALL的列；实际孩子列或select别名ALL已被前面的解析步骤占用，就不再当作ALL语法。推断收集select中不含AggregateExpression的完整表达式；containsAttribute在AggregateExpression处停止递归，不能把聚合参数中的列误认作聚合外引用。

推断结果使用optional严格区分：Some(empty)是合法global aggregate，grouping应变为空；None是无法从如`列+聚合`表达式推断分组，保留ALL等待检查。展开项trimAliases后若为非NULL INTEGER literal，则改为展开项的一基位置，保留源重复分析/ordinal处理行为；C++在位置超过int32域时显式拒绝溢出，不静默wrap。公开check_unresolved_group_by_all只在select已resolved且仍含ALL并推断失败时抛`UNRESOLVED_ALL_IN_GROUP_BY/42803`，源错误资源已核对。该入口尚未装入完整CheckAnalysis主体，不能据组件直接调用通过宣称全局检查已完成。

上游证据：该源文件全文、SQLConf GROUP_BY_ALIASES默认值、group-by-alias.sql:6–58、group-by-all.sql:14–85，以及group-by-all-duckdb.sql:12–28实际核读。它们支持列优先/alias开关、ALL遮蔽、空分组与失败推断的预期；未运行JVM或这些SQL，未将SQL文本变成实现特判。

[本地测试](../../modules/query/catalyst/tests/resolve_references_in_aggregate_test.cpp)覆盖基础列、alias开关/列优先、fully resolved grouping alias清理、ALL大小写/列和alias遮蔽、整数ordinal、稳定重分析、Some(empty)与None、错误身份、select未就绪等待、未解析grouping Alias保留，以及父ResolveReferences真实分派；[父规则测试](../../modules/query/catalyst/tests/resolve_references_test.cpp)已用正例替换原整类拒绝。AggregateFunction fixture只提供元信息，所有state getter均抛错，证明本解析过程不请求执行状态；不代表DuckDB聚合绑定或运行已验证。AppendColumns、LCA专用错误及所有hint组合没有新增独立运行用例，不外推这些组合。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| shared helper的LCA/变量/特殊列 / expressions、analysis | [LCA两阶段](#resolve-lateral-column-alias-reference)已接通；变量/特殊列仍按[helper owner](#column-resolution-helper)拒绝，补源描述与原生绑定，不阻止其余主干推进 |
| 函数/聚合表达式绑定与完整CheckAnalysis / analysis、DuckDB适配 | 此模块不绑定SUM/COUNT内核，也不检查全部grouping合法性；继续按源ResolveFunctions、聚合提取及check主体迁移，装配公开ALL检查后验证整条分析链 |
| 完整Resolution / analysis | Aggregate/Sort专用引用规则已接通；默认批次、native绑定与CheckAnalysis仍需按源依赖推进 |
| collation provider及真实SQL入口 / 原生语义适配、PG adapter、analysis | 默认collation依赖未补，组件fixture显式关闭开关；完整Analyzer、目录权限、Task/DuckDB原生计划仍须后续贯通验证 |

<a id="resolve-references-in-sort"></a>
## ResolveReferencesInSort：排序引用与 ALL 展开

[接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_references_in_sort.hpp)、[实现](../../modules/query/catalyst/src/analysis/resolve_references_in_sort.cpp)对应固定 Spark 4.0.1 `ResolveReferencesInSort.scala:1–91`全文。保持由ResolveReferences持有的virtual rule，不独立增加RuleId或规则批次；父规则只在Sort未resolved或missingInput非空时调用。

顺序保留为孩子output解析→Aggregate或Filter(Aggregate)的聚合候选→后代缺列恢复→ORDER BY ALL→outer/变量last resort。只有缺列恢复改变孩子output时才插入Project恢复原输出，否则保留原child。所有重建保留global/hint，SortOrder保留direction/nullOrdering/sameOrderExpressions。这里不新增Exchange、Gather或执行阶段。

[已绑定NativeQuery普通Sort](planning-kernel.md#native-pg-terminal-clauses)通过 `apply_bound` 共用ColumnResolutionHelper的同一缺列传播函数和本规则的原输出恢复函数，不再以字符串重解PG身份；输入仍有未解析表达式时拒绝。原apply的名称解析、聚合候选、ALL及outer/变量顺序不变，不新增规则批次。新增helper源码断言比较两种入口的真实计划、无缺列幂等和未解析输入拒绝；本次未编译、未运行测试。该接缝不生成native ordering证明，入口在补列后对真实扩宽孩子另行bind_order。

ALL仅匹配global、单个排序项、单段未解析名称，大小写不敏感；按恢复后的孩子output展开。真实列ALL及隐藏后代列ALL先于语法展开；语法展开又先于outer ALL。local排序、多项排序和qualified ALL不走该展开。上游证据为上述源文件全文及`sql/core/src/test/resources/sql-tests/inputs/order-by-all.sql`；实际核读，未运行JVM SQL。

引用绑定不生成DuckDB排序能力证明：SortOrder即使key已绑定，也仍须后续native ordering binding，不能据此宣称Sort整体resolved或Task计算已完成。共享helper的TempResolvedColumn已按[聚合候选解析](#resolve-aggregate-functions)接通；特殊列/函数、非空变量等未支持路径仍明确拒绝；不为本规则补齐全部细节。

[测试](../../modules/query/catalyst/tests/resolve_references_in_sort_test.cpp)覆盖basic/父分派、后代缺列与输出恢复、稳定重分析、ALL四种direction/null顺序及sameOrder字段、真实/后代/outer ALL优先级、local/多项/qualified反例、聚合输出alias及Aggregate/Filter(Aggregate)临时输入候选。仅LP引用合同，不包含DuckDB排序执行或生产SQL。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| TempResolvedColumn与后续聚合推入 / analysis | 已按[聚合候选解析](#resolve-aggregate-functions)接临时列重试与聚合输出恢复，排序计算/native binding仍各归原生owner |
| native ordering/collation / 原生语义适配、analysis | key引用绑定不等于可排序性证明；在源对应分析规则边界接入DuckDB真实绑定，保留失败传播后才可声明完整Sort分析 |
| 完整Resolution与CheckAnalysis / analysis | 组件分派不构成默认完整Analyzer；按固定源批次补主干和检查接口，未支持细节仍留在所属todo |

<a id="analyzer-default-batches"></a>
## Analyzer 默认批次与 CheckAnalysis 主干依赖

固定底稿：Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本节实际核读`Analyzer.scala:299–515`的入口、扩展、上游完整17批定义（本项目移除旧输出兼容批次后保留16批），`CheckAnalysis.scala:1–1231`的检查体与辅助方法；PreemptedError和生命周期见[原owner](#analyzer-check-lifecycle)。源码定位不代表下列未迁移规则已经实施。上游测试实际核读`PullOutNondeterministicSuite.scala`全文及`AnalysisSuite.scala`的非确定性提取/清理、迭代上限场景；未运行JVM。其余默认批次测试与完整AnalysisErrorSuite仍须逐模块核对，不能以本表替代规则内部证据。

[Analyzer接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/analyzer.hpp)与[实现](../../modules/query/catalyst/src/analysis/analyzer.cpp)持有默认`batches()`及具名批次工厂。C++工厂是组装表达方式，规则仍是原RuleExecutor的Batch/Once/FixedPoint，没有第二种调度或按字符串查规则的provider。未提供typed resolution_services时，缺失批次工厂仍在完整组装阶段拒绝。提供时按下述native read能力证明组装真实源规则；不产生可执行占位规则。Analyzer仍因is_view而抽象，具体检查主体已有[实现](#check-analysis-body)，默认规则与原生依赖仍须装配；测试的局部Host覆盖batches仅是夹具。

[AnalyzerResolutionServices](../../modules/query/catalyst/include/lemo/catalyst/analysis/analyzer_resolution_services.hpp)是同一Analyzer的查询级typed能力装配，不是另一套Analyzer或调用方stage列表。`execute_same_context`在原RuleExecutor前后无条件验证能力；可选testing/full/lightweight检查关闭也不能跳过，已analyzed快路径仍先验证。只有`execute_and_check`原Hybrid/CheckAnalysis全部成功才标记分析完成。Resolution保持已安装规则的原相对顺序、ResolveReferences后紧接LCA、扩展尾置；仅完全没有producer的UDF/DML组过滤空集合，ScalaUDF组保留实际UpdateAttributeNullability。

[原 AnalyzerSettings 夹具](../../modules/query/native_planning/tests/analyzer_settings_test.cpp)、[原 Analyzer read 夹具](../../modules/query/native_planning/tests/analyzer_read_test.cpp)与[原 Optimizer read 夹具](../../modules/query/native_planning/tests/optimizer_read_test.cpp)现按实际注册入口迁入 owner frame：Catalog、服务、计划和测试观测状态均为原 managed 对象，服务修改通过 `Arguments` recipe 重建，原 helper 身份继续由 Member 保留。长期测试回调为 typed closure；独立 helper 的释放检查直接保留其真实 closure state Root，跨帧实际调用后撤最后根并收集，不将局部 facade 清空视为即时 GC。空 Connection 的真实 producer 调用精确检查 typed lease 的 `logic_error`，另以构造 gate 检查 `invalid_argument`；SQLConf lease 的 null 只在其构造入口表达，不伪造 nullable factory 参数。原正负场景、原计划/Schema/ExprId、配置门禁及 native 计算预期保留。这些原夹具尚未通过本轮同一制品的集中构建和运行验证；静态接口修正或旧制品的基础验证不能替代该证据。

[native read证明](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_read.cpp)接受PG已有的NativeQueryTable-backed DataSourceV2Relation、SubqueryAlias、OneRow、Project/Filter及四种普通Join；表达式限定已实际绑定的属性/Alias/Literal/Boolean/NULL检查与五种普通比较。逐层检查ExprId可见域、固定Schema及真实native重新绑定事实，叶输出作为声明而非空输入引用；ON条件使用Join前孩子域，保留外连接NULL扩展。不以resolved或analyzed标记证明可执行。未迁命令/DDL、UDF、Cast、其他节点和嵌入子查询明确拒绝；DecimalPrecision/BooleanEquality的异型域由实际同型绑定证明排除。native read当前仅资格fixed-point路径；single-pass/dual-run显式拒绝，并在Hybrid选择前检查，避免绕过mandatory证明。通用Analyzer原Hybrid行为保持。生产Session、Catalog视图查询、完整节点域和QueryExecution贯通仍未完成。

F=`FixedPoint(analyzerMaxIterations,errorOnExceed=true,maxIterationsSetting=spark.sql.analyzer.maxIterations)`；O=Once。上游17批的完整源次序如下（本项目跳过已移除的第5批），native read无producer的空组在组装后过滤。

| 顺序 / Spark行 | 原批次 / 策略 | 当前C++组装与实现状态 |
|---|---|---|
| 1 / 392–402 | Substitution / F | 真实六规则已有，见[Substitution](#substitution-batch) |
| 2 / 403–404 | Disable Hints / O | 真实DisableHints |
| 3 / 405–408 | Hints / F | 两条内建hint后追加hint_resolution_rules |
| 4 / 409–410 | Simple Sanity Check / O | 真实LookupFunctions元信息预检 |
| 上游 5 / 411–412 | Keep Legacy Outputs | 已移除；命令输出固定当前 Schema |
| 6 / 416–480 | Resolution / F | 已装配经强制native read域证明的真实规则；完整通用域顺序见下方，缺失producer域明确拒绝 |
| 7 / 481 | Remove TempResolvedColumn / O | 已接真实RemoveTempResolvedColumn，见[聚合候选解析](#resolve-aggregate-functions)；不提前放入Resolution固定点 |
| 8 / 482–484 | Post-Hoc Resolution / O | [已接原两分支规则及后置扩展顺序](#resolve-commands-with-if-exists)，全默认Resolution及函数命令lookup仍缺 |
| 9 / 485–486 | Remove Unresolved Hints / O | 真实RemoveAllHints已有工厂 |
| 10 / 487–488 | Nondeterministic / O | 已接真实PullOutNondeterministic；不误用FixedPoint |
| 11 / 489–496 | ScalaUDF Null Handling / F | read域保留真实UpdateAttributeNullability；UDF producer由前后证明排除，完整UDF循环待原生适配 |
| 12 / 497–498 | UDF / O | read域证明排除UDF，不安装假规则；完整编码/UDF域待接 |
| 13 / 503–506 | DML rewrite / F | 已接 [RewriteUpdateTable](../../modules/query/catalyst/src/analysis/rewrite_update_table.cpp) 的整组替换分支，消费已对齐赋值并生成 ReplaceData。含子查询时将更新行和保留行拆成 UNION 两支，保留条件为 NULL 的原行，并复用去重规则分离读属性身份。SupportsDelta 走 WriteDelta，可保留原行标识或按 connector 要求拆成 DELETE/REINSERT，投影可空性按各自的操作输出计算。[RewriteMergeIntoTable](../../modules/query/catalyst/src/analysis/rewrite_merge_into_table.cpp) 对已对齐的单条 NOT MATCHED INSERT 检查谓词，经源侧过滤与 LeftAnti Join 生成按位置追加。多条 NOT MATCHED INSERT 复用 LeftAnti Join，按 SQL 顺序将 Keep 指令交给 MergeRows，再按位置追加。生产 read 域仍排除 DML，无需重复匹配检查的整组 MERGE 生成 MergeRows 和 ReplaceData，保留未修改目标行，并在没有 NOT MATCHED BY SOURCE 时生成相关组过滤。无需重复匹配检查的增量 MERGE 生成 MergeRows 与 WriteDelta，并按操作分别推导数据、行 ID 和元数据投影。需要基数检查的 MERGE 在连接前生成内部目标行 ID，并保留目标侧禁止广播和复制的限制。生产 Iceberg provider 与 DELETE 改写仍待接。 |
| 14 / 507–508 | Subquery / O | 已接真实[UpdateOuterReferences](#subquery-outputs)，保留Once |
| 15 / 509–510 | Cleanup / F | 已接真实CleanupAliases；不加入EliminateSubqueryAliases等源批次没有的规则 |
| 16 / 511–512 | HandleSpecialCommand / O | [已接原命令生命周期规则](#handle-special-command)，同一Analyzer CheckAnalysis/context；具体命令生产入口仍缺 |
| 17 / 513–514 | Remove watermark for batch query / O | [已接EliminateEventTimeWatermark及永久节点](#eliminate-event-time-watermark)，保持原Once/解析与流标志资格 |

完整通用Resolution的固定源次序如下；native read仅安装已迁真实规则并以前后能力证明拒绝遗漏域。RuleIdCollection登记类名不是实现证据。

```text
ResolveCatalogs → ResolveInsertInto → ResolveRelations → ResolvePartitionSpec
→ ResolveFieldNameAndPosition → AddMetadataColumns → DeduplicateRelations
→ ResolveCollationName → ResolveReferences → ResolveLateralColumnAliasReference
→ ResolveExpressionsWithNamePlaceholders → ResolveDeserializer → ResolveNewInstance
→ ResolveUpCast → ResolveGroupingAnalytics → ResolvePivot → ResolveUnpivot
→ ResolveOrdinalInOrderByAndGroupBy → ExtractGenerator → ResolveGenerate
→ ResolveFunctions → ResolveProcedures → BindProcedures → ResolveTableSpec
→ ValidateAndStripPipeExpressions → ResolveSQLFunctions → ResolveSQLTableFunctions
→ ResolveAliases → ResolveSubquery → ResolveSubqueryColumnAliases
→ ApplyDefaultCollationToStringType → ResolveWindowOrder → ResolveWindowFrame
→ ResolveNaturalAndUsingJoin → ResolveOutputRelation → ResolveSetVariable
→ ExtractWindowExpressions → GlobalAggregates → ResolveAggregateFunctions
→ TimeWindowing → SessionWindowing → ResolveWindowTime → ResolveInlineTables
→ ResolveLambdaVariables → ResolveTimeZone → ResolveRandomSeed → ResolveBinaryArithmetic
→ ResolveIdentifierClause(earlyBatches) → ResolveUnion → ResolveRowLevelCommandAssignments
→ MoveParameterizedQueriesDown → BindParameters
→ SubstituteExecuteImmediate(catalogManager,executeSameContext,checkAnalysis)
→ typeCoercionRules() → ResolveWithCTE → ExtractDistributedSequenceID
→ ResolveUpdateEventTimeWatermarkColumn → extendedResolutionRules
```

`ResolveReferences`与`ResolveLateralColumnAliasReference`必须紧邻，源425–428明确禁止插规则。`ResolveIdentifierClause`接收完整earlyBatches；动态执行回调用executeSameContext，不能重新reset AnalysisContext。Spark按ansiEnabled选择类型规则；这里只保留框架插入位置，类型/转换行为仍由DuckDB提供。已有UnpivotCoercion/WidenSetOperationTypes/CombinedTypeCoercionRule不等于完整类型批次，不能复制Spark类型提升内核来填列表。必要原生适配应在对应模块核读并明确差异后接入。

[ResolveRowLevelCommandAssignments](../../modules/query/catalyst/src/analysis/resolve_row_level_command_assignments.cpp) 已在 ResolveUnion 后接收支持行级改写的已解析 UPDATE。对类型和可空性已匹配的顶层赋值按实际目标列身份重排，补齐未赋值列自引用并拒绝重复赋值。嵌套、原始 CHAR/VARCHAR 元数据、默认值和需要写入转换的输入仍待后续规则处理。MERGE 复用同一顶层对齐逻辑，INSERT 缺列时等待默认值处理，DELETE 保持原动作。写入改写仍待接通。仅静态核对，未编译或运行。

### CheckAnalysis检查体：顺序及权威

现有CheckAnalysis生命周期成功后才setAnalyzed；`check_analysis0`已有[具体检查主体](#check-analysis-body)。以下是固定源码核对出的检查合同；当前接线与剩余域见[具体检查主体](#check-analysis-body)：

| 源码段 | 原顺序与需要保留的边界 |
|---|---|
| 255–280 | top-down提前检查DML目标、SELECT尾逗号、递归CTE位置，使原始错误先于级联解析错误 |
| 284–345 | bottom-up跳过已analyzed子计划；先处理未解析关系/目录、hint、命令等特定错误 |
| 346–400 | 每个普通operator先做HOF参数、map key及不支持LCA预检，再检查GROUP BY ALL和列定义 |
| 401–539 | 表达式bottom-up，Aggregate必须先aggregateExpressions后groupingExpressions；未解析列/star/window、原生type check、Cast/RuntimeReplaceable、窗口/子查询/参数等；Grouping错误延后，TABLE参数检查在主表达式检查后 |
| 558–792 | operator特定检查：Filter/Join布尔条件、聚合合法性、metrics、Unpivot、排序/窗口可排序性、Limit/Offset、集合兼容及命令；本机可计算性、类型兼容、常量求值只能消费DuckDB事实 |
| 794–946 | missingInput优先，之后按互斥case处理Project/Aggregate窗口、Join/Set输出冲突、类型域、非确定性和非法特殊表达式；不能改成无序检查集合 |
| 947–960 | 全计划metrics重名检查→extendedCheckRules→最后unresolved operator/LCA保护，完成后仍由外层生命周期处理preemptedError和analyzed |
| 963–1098 | getAllExpressions保证聚合select先检查；子查询先禁streaming/递归CTE，再递归checkAnalysis0与ValidateSubqueryExpression；metrics跨子查询检查，同名且dataframeId相同允许复用 |
| 1103–1230 | AlterTable列路径、重复更改、类型/空值/排序语义，以及inline table子查询检查；目标类型/表适配尚未开放时明确拒绝 |

### 下一批实施与非阻塞细节

| 所属模块 / 真正基础缺口 | 完成条件；可转待办的细节 |
|---|---|
| analysis：默认Resolution核心 | ResolveFunctions主链及显式native builder交接已有[组件](#resolve-functions)；References/LCA相邻组件已有[两阶段机制](#resolve-lateral-column-alias-reference)；继续迁其余聚合/窗口/子查询解析结构和职责；各函数重载/复杂类型域可单独拒绝，不要求一次全覆盖；未开放规则域不能靠extended hook假装核心实现 |
| analysis：具体CheckAnalysis | 保留上述检查遍历、错误优先级、子查询递归和最终接受权威；节点域外显式拒绝；各诊断建议文本/未开放函数域记原owner待办，不能略过必要合法性检查 |
| 原生语义适配：类型、排序与UDF | 原生提供绑定/转换/可排序性/求值事实，框架消费；Scala encoder与native UDF并非天然相同，未核对前保持拒绝，不将后端计算搬入C++框架 |
| planning：Optimizer、QueryExecution | 默认批次/校验入口和阶段权威仍需移植；缺单个可选改写不应阻塞结构推进，生产切换仍依完整目标门禁 |

[本批测试](../../modules/query/catalyst/tests/analyzer_batches_test.cpp)核对两个真实尾批工厂的策略/规则身份、通过实际RuleExecutor执行非确定性提取→alias清理、保留输出ExprId、不提前analyzed及迭代耗尽拒绝。默认组装缺失时验证在执行任何早期extension规则之前拒绝。本测试不证明完整保留批次运行成功，也不替代完整CheckAnalysis、PG SQL或Task验证。

<a id="resolve-functions"></a>
## ResolveFunctions / FunctionResolution：函数名称到永久表达式

[ResolveFunctions](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_functions.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_functions.cpp)对应固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`Analyzer.scala:2112–2302`；[FunctionResolution](../../modules/query/catalyst/include/lemo/catalyst/analysis/function_resolution.hpp)及[实现](../../modules/query/catalyst/src/analysis/function_resolution.cpp)对应`FunctionResolution.scala:1–351`。上述入口和文件全文已核读；不因具备公开接口宣称V2/window/TVF完整分支已完成。它们未装入默认Resolution批次，也不提前setAnalyzed。

主链采用源职责：ResolveFunctions负责按五种tree pattern剪枝、resolveOperatorsUp和当前节点表达式transformUp；FunctionResolution负责builtin/temp/internal优先级、名称扩展、session/V2路由和调用语法校验；SessionCatalog负责实际session registry builder及view可见性。计算、函数签名和类型绑定由builder交给DuckDB，不引入框架自有计算实现，也不按函数名字将任意callable冒充源具体节点。

- 普通UnresolvedFunction只在所有children resolved后调用resolver；嵌套调用按表达式自底向上构造。
- 有lambda且其他arguments已resolved时，先于通用childrenResolved守护，只允许builtin/temp并要求真实HigherOrderFunction。未命中报UNRESOLVED_ROUTINE；不支持永久高阶函数回退；错误class诊断使用C++稳定node_name，不伪称JVM类名。
- 单段internal直接查internal registry builder；多段名称跳过builtin/temp/internal。builtin/temp未命中才调用RelationResolution.expandIdentifier，再按CatalogAndIdentifier路由。session永久函数接口尚未具备qualification/external load/register机制，明确拒绝；非session先验证FunctionCatalog能力，再拒绝尚未迁移的V2具体函数/native binding，不伪造可执行表达式。
- analyzed子计划由既有AnalysisHelper保护；builder异常原样传播，不被当作miss重试永久函数。主resolveFunction及lambda入口保留调用Origin。

SessionCatalog实际核读`SessionCatalog.scala:2012–2071、2102–2123、2149–2215`。新增resolve_builtin_or_temp_function保留同步区：先session registry.functionExists，不存在返回空；存在后走已有view gate，再在同一session registry调用builder。builtin registry只负责分类，不作为第二个builder权威；普通环境成功temp引用记录原始name，view只接受捕获的原始name，builtin无此限制。此API不复用仅查元信息的lookup方法，后者的虚拟operator元信息不代表存在builder。永久加载和table-function入口目前明确拒绝，不用通用回调隐藏其加载/注册/异常机制。

validateFunction在当前已存在表达式域保留源顺序：先WITHIN GROUP资格，再普通AggregateFunction校验/包装，最后scalar聚合修饰语检查。[SupportsOrderingWithinGroup](../../modules/query/catalyst/include/lemo/catalyst/expressions/aggregate/supports_ordering_within_group.hpp)按同名源文件全文保留四个接口，并要求实现者为AggregateFunction；DISTINCT不支持、必需ordering缺失、已填ordering又指定新ordering依次报错。未填ordering时先withOrderingWithinGroup，再执行aggregate filter检查，最后包装Complete AggregateExpression，保留DISTINCT/filter。

aggregate filter依次拒绝非确定性、非BOOLEAN、包含AggregateExpression、包含WindowExpression。scalar拒绝DISTINCT/FILTER CLAUSE/IGNORE NULLS；不实现源First/Last/AnyValue等具体类之前，不开放对应IGNORE NULLS成功路径。保留源错误condition/参数/SQLSTATE：INVALID_SQL_SYNTAX 42000、INVALID_AGGREGATE_FILTER 42903、INVALID_WITHIN_GROUP_EXPRESSION 42K0K、INVALID_LAMBDA_FUNCTION_CALL 42K0D，实际核对QueryCompilationErrors及error-conditions.json。源AggregateWindowFunction/FrameLessOffsetWindowFunction分类接口已有[窗口分析组件](#window-frame-order)，但具体native builder、PythonUDAF和trim warning所需节点仍未迁移，不能把普通aggregate分支当作这些能力。

测试依据实际核读SessionCatalogSuite:1760–1771临时builder调用、AnalysisErrorSuite:224–335 scalar/higher-order/aggregate修饰语拒绝、SQLViewTestSuite:468–480 temp-view函数捕获；其他V2绑定、ordering/filter完整golden及窗口分支仍待对应模块核读，未运行JVM SQL。

[本地测试](../../modules/query/catalyst/tests/resolve_functions_test.cpp)从真实registry builder进入DuckDB upper/lower绑定，消费永久表达式并由原生constant evaluator验证嵌套调用结果；另覆盖未解析孩子等待、analyzed保护、重复分析稳定、view捕获/遮蔽、builder错误不回退、internal不借普通registry、qualified不借builtin、lambda分派及非高阶拒绝。元信息aggregate fixture覆盖包装/修饰语/ordering及filter优先级，state getter均拒绝；不代表聚合计算已验证。既有metadata测试复验查询权限和元信息入口，不外推完整默认Analyzer/PG SQL/Task执行。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| SessionCatalog永久函数 / catalog、analysis | 当前明确拒绝；按源qualification、qualified registry cache、external load/resource/SQL UDF注册及同步/异常边界实现，不能以单个callback代替 |
| V2函数 / catalog functions、原生适配 | 缺ScalarFunction/V2AggregateFunction具体类型及原生binding；按load→输入schema→bind→input arity→分类及合法修饰语接通，不假定所有BoundFunction都能计算 |
| Window/IGNORE NULLS、Python/trim / expressions、analysis | 窗口分类接口与特殊分支已有[组件](#window-frame-order)；[NthValue永久节点及native builder限定范围](#optimize-window-functions)已有；Lead/Lag、Python/trim节点及native builder仍未迁移；FunctionResolution的NthValue/Lead/Lag IGNORE NULLS复制接缝仍明确拒绝，须补原分析分支和绑定重建验证后开放，重载/复杂类型在owner单独拒绝 |
| 普通函数FILTER诊断 / analysis | 既有generic helper仍输出syntax="FILTER CLAUSE"，固定FunctionResolution.scala:263为"FILTER clause"；不影响拒绝行为，后续按该模块修正并加参数断言。本批新增window-only分支已独立保留源值并测试，不顺带修改普通函数域 |
| 函数命令、TVF/TABLE、generator描述 / plans、expressions、analysis | TVF 两个永久节点、输出别名与多态 UDTF 解析已按[后续源码包](#unresolved-tvf-analysis)接续；命令结果、TVF 查找/TABLE Lateral 改写和 UnresolvedGenerator 已按[整组规则源码包](#resolve-functions-tvf-routing)写入；永久目录 loader/native provider 与真实 SQL 资格仍待接续 |
| 默认Resolution / analysis | 当前新增规则是独立真实部件，完整批次仍拒绝；References/LCA相邻部件已有[两阶段机制](#resolve-lateral-column-alias-reference)；仍需其余必需解析/CheckAnalysis，不把扩展插槽当核心实现 |
| builtin/internal默认集合 / DuckDB适配、analysis | 测试明确注册native builders，尚无生产默认人口；未知函数不能因空注册表静默退回旧全局规划器 |

<a id="resolve-lateral-column-alias-reference"></a>
## LCA：前序 SELECT 别名的两阶段解析

固定Spark4.0.1提交`29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`ColumnResolutionHelper.scala:410–477`、`namedExpressions.scala:462–479`、`ResolveLateralColumnAliasReference.scala`全文及`unresolved.scala:1094–1100`。C++采用源节点、逐轮解析和形状保护，不将LCA替换成表达式文本内联，不引入数据计算或Gather。

### 隐藏引用和 phase 1

[LateralColumnAliasReference](../../modules/query/catalyst/include/lemo/catalyst/expressions/lateral_column_alias_reference.hpp)保留ne/nameParts/a三个构造参数，均不属于children。它是leaf、NamedExpression、Unevaluable，普通遍历/references不深入ne；resolved及名字/ExprId/qualifier/type/nullability/toAttribute委托ne，metadata保持NamedExpression默认值。原生type annotations额外委托ne以保留DuckDB类型事实。结构equals/hash包含全部三个参数；newInstance只刷新ne，原a不变。未解析ne仅允许UnresolvedAttribute，构造时不预读其ExprId/type。

[ColumnResolutionHelper实现](../../modules/query/catalyst/src/analysis/column_resolution_helper.cpp)从左到右解析selectList，只注册原始显式Alias，而不是本轮改写后的alias。aliasMap以首段名称的ROOT小写查找；当前非ASCII需要ROOT映射时明确拒绝，登记为本节细节待办。已resolved alias通过LocalRelation(alias.toAttribute)和既有strict output解析解完整路径/嵌套字段；尚未resolved alias仍包装LCA(u)，隐藏其未解析引用，防止outer fallback抢占。旧LCA(u)重新参与下一轮解析。重名只在后续实际引用时按数量报AMBIGUOUS_LATERAL_COLUMN_ALIAS；未引用重名不报错。Generator alias跳过该捕获，等待[ExtractGenerator](#generator-resolution)生成正确输出身份。WindowExpression内存在LCA时抛源专用不支持错误。

### phase 2：Project / Aggregate

[规则接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_lateral_column_alias_reference.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_lateral_column_alias_reference.cpp)保留源手写递归apply0，不改为通用resolveOperators遍历。开关关闭时原样返回；全树存在TEMP_RESOLVED_COLUMN时全树原样返回；无LCA子树不进入重写。

Project按ExprId建立原alias→位置map；非链式引用才解包并依首次引用顺序把alias移入下层Project，上层相应输出改成attribute。链式alias含LCA时保留到下一轮，不在一轮里强行内联。未捕获引用的防御恢复和referencedAliases为空时的原计划选择沿源保留。保留上层projection options及tags、公共输出身份；下层Project仅承担源语义拆解，不强制物化。

Aggregate只在operator已resolved，或有Window且所有表达式/孩子都resolved时适用。先检查整份select是否仅由聚合、grouping匹配项及合法leaf组成；未分组Attribute或不在grouping中的相关ScalarSubquery使其保持原Aggregate，避免把后续错误改成missing input。合格时按canonicalized表达式去重、首次遇见顺序提取聚合/grouping项，下层Aggregate保留groups/hint，上层Project保留原select身份。Window只递归其function.children及spec，不把整个windowFunction误提为普通aggregate。AggregateExpression内含LCA报源专用错误；GROUP BY LCA仍由ResolveReferencesInAggregate按源拒绝。

[UnresolvedHaving](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_having.hpp)是源UnresolvedUnaryNode：condition为表达式、child为唯一计划孩子，output为空、resolved恒false。其直接Aggregate保持形状，但该Aggregate孩子仍递归处理LCA；不把整棵Having子树禁用。ColumnResolutionHelper的outer解析同源先查该Aggregate输入，再查其输出。该描述和保护不等于Having→Filter、ResolveAggregateFunctions或完整Having SQL已实现。

Spark `Analyzer.scala:425–428`要求ResolveReferences紧邻本规则，禁止在两者之间插规则；原完整Resolution顺序已在[批次owner](#analyzer-default-batches)记录，默认Resolution仍因其余缺口拒绝组装。局部 RuleExecutor 夹具按该顺序实际执行两条规则。默认 Analyzer 缺少批次时仍拒绝组装。

### 证据、验证与待办

实际核读LateralColumnAliasSuite:395–440重复名/列优先、736–786链式及非确定性单次计算、870–912无效聚合保持错误形状、1219–1265 Having只保护直接Aggregate；还核读相关节点/错误工厂及SQLSTATE。未运行JVM SQL，未把上游结果当本地运行证据。

[本批测试](../../modules/query/catalyst/tests/resolve_lateral_column_alias_reference_test.cpp)验证隐藏leaf/三参数identity/newInstance、两规则固定点链式解析/ExprId/稳定性、输入列优先、非确定性描述仅一份、未解析LCA不被outer捕获、重复名/struct、开关、Generator跳过、全树Temp pattern保护、Aggregate/grouping提取与canonical去重、无效聚合不提升、Window-ready提升、Window/GROUP BY/聚合函数内LCA错误，以及Having输入/输出outer查找和直接屏障。聚合state getter全拒绝，Temp守护现使用真实TempResolvedColumn节点；不代表真实Task、窗口/聚合计算或完整SQL验收。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 细节验证 / analysis测试 | 相关ScalarSubquery eligible拒绝、多个alias首次引用顺序和完整错误参数/SQLSTATE尚未新增直接断言；补固定源同类反例后标记对应覆盖，不外推现有组件绿测 |
| ROOT非ASCII别名映射 / analysis、名称适配 | 当前必须ROOT小写时明确拒绝；接与固定Spark相同的Unicode大小写事实，不使用locale依赖折叠或静默区分大小写 |
| TempResolvedColumn / expressions、analysis | 真实节点、候选重试/聚合输出追加及清理已有[组件](#resolve-aggregate-functions)；全树保护已改用真实节点验证，完整默认链仍待闭合 |
| Having/aggregate/window解析 / plans、analysis | 当前仅相应描述和LCA机制；按源后续规则接Having→Filter/聚合提取/窗口提取，保持错误次序和输出身份 |
| 默认Analyzer与CheckAnalysis / analysis | 邻接组件已有，完整Resolution仍拒绝；补其余规则及LCA最终延迟错误保护后再验完整分析，不在本规则提前setAnalyzed |
| 原生执行 / DuckDB适配、Task | 此规则只拆解LP表达式引用；全部Task内原生计算、非确定性实际单次求值及多Task运行仍需对应里程碑验证 |

<a id="resolve-aggregate-functions"></a>
## TempResolvedColumn / ResolveAggregateFunctions：聚合候选、重试与输出恢复

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读`unresolved.scala:1112–1135`、`ColumnResolutionHelper.scala:184–219、222–254、318–408`、`Analyzer.scala:1720–1759、2873–3015、4283–4303`。[临时列](../../modules/query/catalyst/include/lemo/catalyst/analysis/temp_resolved_column.hpp)、[ResolveAggregateFunctions接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_aggregate_functions.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_aggregate_functions.cpp)及[RemoveTempResolvedColumn](../../modules/query/catalyst/include/lemo/catalyst/analysis/remove_temp_resolved_column.hpp)/[实现](../../modules/query/catalyst/src/analysis/remove_temp_resolved_column.cpp)是对应源节点/规则，不是新的计算或状态接口。

TempResolvedColumn保留真实Unary child，exprId改写仍可进入；references恒空，使Filter/Sort缺列恢复不误把候选从聚合输入拉出。resolved=`child.resolved && !hasTried`，canonicalized直接委托child，类型/原生注解/nullable也委托child；普通结构相等仍包含nameParts/hasTried。节点Unevaluable，无C++求值或聚合状态。

ColumnResolutionHelper的aggregate探测只对Aggregate、只转换UnresolvedAttribute：先agg.child.resolve，Alias结果取child后包装Temp；未命中或AnalysisException保留原UnresolvedAttribute，其他故障不吞。基本解析、outer和变量fallback均识别hasTried候选：按原始nameParts重试，仍未命中时保留原Temp，避免重新生成候选的循环。变量分支沿源手工递归，在hasTried分支返回时不继续错误解析其旧child；真实VariableReference表达式/非空manager资格仍明确未支持，不能把变量当成不存在。

ResolveReferences新增UnresolvedHaving专用case：condition未resolved时先aggregate输入探测，再按孩子（aggregate输出）解析，最后last resort。Filter仍保持输出优先，不能共用同一个简单名称优先级。UnresolvedHaving→Filter只由ResolveAggregateFunctions在条件改写后resolved时完成；失败候选标hasTried后使condition未resolved时保留UnresolvedHaving，以便下一轮仍使用HAVING优先级。

ResolveAggregateFunctions保留源collation prepass→resolveOperatorsUpWithPruning(AGGREGATE,ruleId)，处理Having(Aggregate)、Filter(Aggregate)、Sort(Aggregate)、Sort(Filter(Aggregate))四种形状。默认开启collation时要求真实CollationRulesRunner；未绑定时构造即拒绝，不隐式关闭。本地元信息夹具显式使用配置关闭，不代表生产native collation已接入。

公开resolve_exprs_with_aggregate先跳过未resolved表达式；已resolved项递归处理，优先用semanticEquals复用现有aggregate输出（Alias比较child）。未复用的AggregateExpression先trim所有Temp，再包装Alias追加输出；匹配grouping的NamedExpression直接追加，否则包装Alias。新加的extra集合不额外做本规则源未做的全局去重；调用方只追加一次本次返回列表。

既非聚合输入也非grouping的裸属性Temp标hasTried。嵌套列把其内部Attribute重新包Temp，再尝试按grouping根列匹配；仍含Temp时保留原临时候选并标hasTried。该过程不猜测或重写DuckDB类型、不把未支持类型改成单task。

公开resolve_operator_with_aggregate仅在追加隐藏输出时，在最外层Project恢复原agg.output及身份；不增加Shuffle/物化阶段。Sort逐项只替换主key，保留direction/nullOrdering/sameOrderExpressions/global/hint及已有native排序证明；证明仍需与输入类型匹配，不能因key已绑定而伪造可排序性。

RemoveTempResolvedColumn位于源Resolution之后的Once批次，Analyzer真实工厂已接入：hasTried→原始UnresolvedAttribute，未hasTried→child。后一条保留真实函数/类型错误，不能把尚未解析的宿主表达式误报为缺列。默认Resolution及具体CheckAnalysis仍不完整，该清理批次不是放行SQL的替代方案；不提前setAnalyzed。

测试依据：实际核读AnalysisSuite:218–250 grouping排序输出恢复、1372–1416 BOOLEAN聚合函数的类型错误案例；having.sql全文及golden:73–78的SPARK-31519输入b优先、139–154的HAVING+ORDER BY已选/未选聚合输出与列数。未运行JVM或这些SQL，未将其golden当作本地执行证据。

[本批测试](../../modules/query/catalyst/tests/resolve_aggregate_functions_test.cpp)验证Temp状态/canonical/真实Unary身份改写、基本/outer/变量重试、probe miss/分析错误抑制、两种清理结果、HAVING输入优先/现有alias复用/隐藏输出恢复/hasTried重入及最终未解析拒绝、聚合函数候选剥Temp、嵌套字段grouping重试，以及真实DuckDB类型排序绑定后的两种Sort形状和字段保真。通过实际Analyzer清理工厂组合局部固定点；aggregate fixture仅元信息，所有state getter拒绝，未验证聚合计算。既有Sort测试用Temp正例替换整类拒绝，LCA全树保护测试改用真实Temp节点。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 完整Resolution / analysis | 本规则/清理批次已有；GlobalAggregates已有[独立规则](#global-aggregates)；仍需分组分析、函数完整域、窗口/子查询等原规则与统一CheckAnalysis，不发布缩减默认Analyzer |
| 原生collation/排序/聚合 / DuckDB适配 | 测试排序资格来自真实DuckDB provider；生产默认collation与聚合native builder仍须按既有owner接入，框架不实现计算或state |
| 变量与特殊列 / expressions、analysis | hasTried可进入既有fallback，但VariableReference/特殊列描述和资格仍明确拒绝；补类型及绑定后验证优先级，不静默当miss |
| 细节验证 / analysis测试 | 本批尚未覆盖全部SQL诊断、故障/Origin组合及完整QueryExecution；按所属合同补证，不以元信息fixture绿测宣称SQL计算正确 |


<a id="global-aggregates"></a>
## GlobalAggregates：全局聚合入口与窗口排除

[接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/global_aggregates.hpp)/[实现](../../modules/query/catalyst/src/analysis/global_aggregates.cpp)对应固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala:2840–2863` 全对象。保留 canonical RuleId、`(AGGREGATE_EXPRESSION || PYTHON_UDF) && PROJECT` pruning、resolveOperatorsUpWithPruning，以及 analyzed/ineffective 跳过、Origin/tags 传递。仅将含非窗口 AggregateExpression 的 Project 改为 `Aggregate(empty grouping, original projectList, original child)`；不提前要求表达式 resolved，不改变输出 ExprId，不添加物化或执行阶段。

contains_aggregates 先收集 WindowExpression / UnresolvedWindowExpression 的直接 AggregateExpression function，再遍历全部后代寻找不在该集合的聚合。集合采用结构 equals/hash，对应 Scala Set[Expression]，包含 resultId；不能替换为 semanticEquals 或 ExpressionSet。纯窗口聚合保持 Project，窗口聚合的内层普通聚合仍能触发提升。相同结构的窗口/普通聚合按源集合规则排除；仅语义相同而 resultId 不同者不排除。类型、函数及聚合状态仍由 DuckDB 适配负责，此规则没有计算路径。

实际核读上游 DataFrameWindowFunctionsSuite:434–443 的嵌套聚合和446–457的纯窗口聚合案例；它们是 SQL 语义依据，未运行 JVM 或本地 SQL。未找到直接断言该集合结构相等细节的上游专属测试。[本地合同测试](../../modules/query/catalyst/tests/global_aggregates_test.cpp)补充普通/未解析参数聚合、窗口两种描述、嵌套聚合、结构与语义相等区别、重复应用、已分析保护和树元信息传递；aggregate fixture 只有元信息，所有 state getter 拒绝，不能据此宣称计算验证。

默认 Resolution 仍不完整而明确拒绝组装；此规则是永久接口组件，尚未接入生产入口，不通过局部规则列表替代完整 Analyzer。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| ResolveOrdinalInOrderByAndGroupBy / analysis | 直接ORDER/GROUP和pipe描述已有[组件](#resolve-ordinals)；[Grouping Sets递归](#grouping-descriptors)已有，完整展开及默认链仍未完成，不递归改写普通函数内部整数 |
| 窗口提取、分组分析与 CheckAnalysis / analysis | [窗口提取组件](#extract-window-expressions)已有SQL描述域合同；Python窗口类别、合法性检查和完整默认分析仍待闭合，入口识别不等于完整SQL支持 |
| Python aggregate UDF / expressions、DuckDB 适配 | 保留源 pruning 标志不表示已有 Python UDF 描述或执行；缺失函数由现有解析边界明确拒绝，补真实描述/绑定后再验证窗口排除，不添加假节点或 C++ 计算 |
| 完整 SQL 与 Task / 集成测试 | 当前仅元信息树合同验证；等待完整分析及 native 聚合计划接入后验证实际窗口/全局聚合 SQL、输出行数和错误，不能从组件通过推断 SQL 已支持 |


<a id="resolve-ordinals"></a>
## ResolveOrdinalInOrderByAndGroupBy：位置引用与重复分析

[规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_ordinal_in_order_by_and_group_by.cpp)对应 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 Analyzer.scala:1975–2062。保留canonical RuleId、UNRESOLVED_ORDINAL pruning、resolveOperatorsUpWithPruning、childrenResolved和aggregate输出resolved前提；已分析计划跳过。直接消费[Substitution](#substitution-batch)生成的真实UnresolvedOrdinal，不在普通函数内部递归解释序号。默认Resolution仍因其他规则/CheckAnalysis缺口明确拒绝组装，本组件未接生产入口。

ORDER BY只替换SortOrder的直接ordinal，引用child.output的一基位置。越界报ORDER_BY_POS_OUT_OF_RANGE/42805，参数index/size和Origin取原SortOrder。成功时按源新建SortOrder，保留direction/nullOrdering，清空sameOrderExpressions；C++另清旧native binding，等待真实DuckDB排序资格重新绑定。Sort的global/child/hint及树tags沿原合同保留；引用绑定成功不表示Sort已完成类型分析。

GROUP BY引用aggregateExpressions的一基位置。被引用项任意后代含AggregateExpression时报GROUP_BY_POS_AGGREGATE/42903，aggExpr为原表达式sql；越界为GROUP_BY_POS_OUT_OF_RANGE/42805。两个错误均在原ordinal的Origin内创建。[错误工厂](../../modules/query/catalyst/src/errors/query_compilation_errors.cpp)按固定QueryCompilationErrors.scala:657–682及error-conditions.json移植，不把此类错误改成单Task fallback。普通结果保留原Alias；trimAliases仅用于判定非NULL INTEGER literal，命中则保留位置Literal(index)，避免重复分析把SELECT 100 AS a GROUP BY 1改成GROUP BY 100。BIGINT和NULL不触发该分支。

[UnresolvedPipeAggregateOrdinal](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_pipe_aggregate_ordinal.hpp)对应unresolved.scala:1083–1088，是独立Unevaluable/NonSQL leaf，不携带普通UNRESOLVED_ORDINAL pattern。仅精确UnresolvedAlias(pipe marker)从aggregate输出resolved前提中排除，并在GROUP位置替换前指向child.output。非法内部pipe索引用C++ bounds-checked access拒绝，避免有符号溢出；没有新增SQL parser或pipe语法支持。描述归expressions header-only，规则归analysis，没有计算状态。

实际核读上游SubstituteUnresolvedOrdinalsSuite:36–87（配置、完整分析和SPARK-45920重复分析）、group-by-ordinal.sql.out:109–133/172–190（范围及聚合错误）、pipe-operators.sql:1040–1057（child输出位置），以及完整源规则。上游SQL/golden仅作为语义依据，未运行JVM。[本地测试](../../modules/query/catalyst/tests/resolve_ordinal_in_order_by_and_group_by_test.cpp)验证直接Sort/Group/pipe交接、hint/方向/NULL/sameOrder/native-proof边界、越界含极端整数、错误Origin/参数、Alias/INTEGER稳定性/BIGINT/NULL、未解析等待、已分析保护及普通表达式不递归。聚合fixture只提供元信息，不验证计算。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| BaseGroupingSets / expressions、analysis | [永久描述与序号交接](#grouping-descriptors)已有；描述始终unresolved，完整展开/检查与生产适配仍待闭合，不以普通expression递归替代 |
| pipe规划入口 / frontend、analysis | permanent marker和当前规则消费者已有，pipe parser/adapter及其他源规则未接；接实际来源与完整分析后验证其合法性和错误先后，不根据元信息夹具开放SQL |
| 诊断及集成细节 / analysis测试 | 条件/状态/参数/line已测；完整SQL片段上下文、更多ordinal组合和QueryExecution尚未验证，按完整模块里程碑补证 |
| 默认Resolution、CheckAnalysis、native排序 / analysis、DuckDB | 当前只绑定引用并清过期排序证明；完整规则批次、合法性检查和生产native provider闭合后再开放完整分析，不能用缺少分支换取单Task执行 |


<a id="generator-resolution"></a>
## ExtractGenerator / ResolveGenerate：生成器提取与输出绑定

[ExtractGenerator接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/extract_generator.hpp)/[实现](../../modules/query/catalyst/src/analysis/extract_generator.cpp)和[ResolveGenerate接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_generate.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_generate.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Analyzer.scala:3028–3239。保留源canonical RuleId、GENERATOR/GENERATE pruning、resolveOperatorsUpWithPruning及已分析跳过。规则消费既有Generator/GeneratorOuter/Alias/MultiAlias/Generate永久描述，不实现行生成、聚合状态或spill，也不创建额外Task或物化边界。默认Resolution仍因其他规则/CheckAnalysis缺口拒绝组装；不是生产SQL支持声明。

ExtractGenerator先按源检查Project/Aggregate的嵌套generator（跳过GeneratorOuter包壳，再检查真实generator参数）；Aggregate中多个generator先报错。合格Aggregate将generator的非foldable参数分别提升为`_gen_input_i` Alias输出，在上层Project用对应Attribute构造generator；foldable参数原样保留，普通select项保留输出身份，groups/child保留，新Aggregate无hint，沿源新节点构造。Project中generator参数含AggregateFunction时先等待GlobalAggregates，不提前下沉。

Project须等待Star展开，只对已resolved的Alias/MultiAlias generator提取：每次只提第一个，插入Generate(unrequired empty, qualifier none)，投影使用其nullableOutput；后续固定点迭代继续处理其他generator。UnresolvedAlias等待原别名解析规则。Generate内部GeneratorOuter剥壳并设outer=true，保留unrequired索引、qualifier、输出及child。其他非select算子若其表达式含generator则按源报OUTSIDE_SELECT，不移到任意算子下规避错误。

ResolveGenerate只在child和generator都resolved、而Generate尚未resolved时绑定输出，并先拒绝参数里的嵌套generator。make_generator_output使用原生element_schema_annotations的STRUCT字段，生成新AttributeReference，携带name/type/nullability/metadata及嵌套类型事实；对应固定DataTypeUtils.scala:230–237的toAttributes，类型本身仍是DuckDB。用户alias数量相等则withName，空alias列表沿schema默认名，否则UDTF_ALIAS_NUMBER_MISMATCH/42802，保留aliasesSize/aliasesNames（包括空名称的分隔符）。其余三个源错误为UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS/MULTI_GENERATOR/OUTSIDE_SELECT，SQLSTATE 42K0E，参数沿QueryCompilationErrors.scala:313–329。schema故障原样传播，不静默伪造输出或改变Task数。

### 证据与验证范围

实际核读上述两个完整源对象、DataTypeUtils输出字段转换、四个错误工厂和error-conditions.json；ExtractGeneratorSuite全文SPARK-34141作为保留全部投影的语义依据；GeneratorFunctionSuite:388–398 outer结果、434–457多generator/嵌套错误、460–468聚合参数案例。未运行JVM或上述SQL，不把源golden当作本地运行结果。

[本地合同测试](../../modules/query/catalyst/tests/generator_resolution_test.cpp)使用真实Explode/PosExplode描述，验证原Project输入/输出、fresh ExprId对应、Origin/tags、稳定/已分析保护、多generator两轮产生嵌套Generate、Star/UnresolvedAlias等待、outer可空与现有Generate字段保留、schema默认/显式名/元信息和嵌套注解、alias错误、原生schema故障传播、未解析generator不读schema、嵌套/非select/多个聚合generator拒绝，以及GlobalAggregates→Aggregate参数提升→Generate的元信息交接。测试没有行生成计算实现，未证明UDTF或完整SQL执行。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| UnresolvedStarWithColumns / expressions、analysis | 现有Star域已有展开前保护，但尚无该具体永久描述及源Project单项优先分支；补原描述后把该case放在嵌套检测之前，验证generator藏于列替换时的错误先后，当前不接受相应adapter支持计划 |
| UnresolvedTableValuedFunction / plans、analysis | 永久 LP 与源 ExtractGenerator 豁免分支已按[后续源码包](#unresolved-tvf-analysis)接入；完整规则分支已按[后续包](#resolve-functions-tvf-routing)写入；实际 provider/SQL 资格仍未验收，不误报普通 outside-select |
| 复杂组合与诊断 / analysis测试 | 聚合outer/MultiAlias、零列schema、更多错误Origin/SQL片段及真实RuleExecutor全链尚未全部覆盖；按模块里程碑补充，不用测试fixture宣称全域完成 |
| 原生UDTF计算及默认Analyzer / DuckDB、analysis、Task | 此处只规划与绑定schema；生产函数builder、完整Resolution/CheckAnalysis和Task原生执行仍须闭合后验证，缺失路径继续拒绝，不引入C++ generator evaluator |


<a id="window-frame-order"></a>
## ResolveWindowOrder / ResolveWindowFrame：排序与 frame 合同

[排序规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_window_order.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_window_order.cpp)和[frame规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_window_frame.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_window_frame.cpp)对应固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Analyzer.scala:3639–3674完整两个对象。保留canonical RuleId、WINDOW_EXPRESSION pruning、resolveExpressionsWithPruning的向下表达式遍历、已分析计划保护。默认Resolution仍不完整而拒绝组装，本组件未开放生产SQL。

[窗口函数描述接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/window_functions.hpp)对应windowExpressions.scala:369–372、406–439、448–467、615–621、953–990的分析侧合同：WindowFunction默认UnspecifiedFrame；OffsetWindowFunction持有input/offset/default/ignoreNulls访问合同，fakeFrame为ROWS(offset,offset)；FrameLessOffset使用该frame；AggregateWindowFunction要求ROWS(unbounded preceding,current row)；RankLike提供with_order。C++用多态mixin保留分类，避免Scala多trait继承在C++产生第二个Expression基类；具体节点另继承Expression/AggregateFunction。FunctionResolution按源FunctionResolution.scala:144–195先识别AggregateWindowFunction/FrameLessOffset，再处理普通AggregateFunction，避免错误包装AggregateExpression；DISTINCT/FILTER仍拒绝，NthValue已有[真实节点/native builder](#optimize-window-functions)，但FunctionResolution的IGNORE NULLS复制接缝尚未接入；Lead/Lag节点仍缺，这些分析分支继续明确拒绝。上述范围中Spark声明式buffer/update/evaluate计算、固定Spark类型和状态合并实现不移植到C++规划层，类型/函数/状态仍由DuckDB拥有。[三类永久排名函数及真实native绑定/规格出口](catalyst-expressions.md#ranking-window-functions)已接；生产函数解析安装及Lead等其余族仍待补，不能将metadata fixture作为具体函数实现。

ResolveWindowOrder对WindowFunction缺少order先报错，不等待其参数绑定；RankLike仅在整个spec.resolved后将所有SortOrder.child交给with_order并保留spec。排序资格必须来自真实DuckDB provider，不能因列引用resolved而伪造SortOrder已完成分析。with_order返回的描述必须也是Expression，否则作为合同损坏拒绝，不静默跳过。

ResolveWindowFrame先检查frameless offset指定frame不匹配，再检查一般WindowFunction的必需frame不匹配；未指定时先采用函数必需frame，不要求该函数已resolved。没有必需frame且函数表达式resolved时，有order默认RANGE(unbounded preceding,current row)，无order默认ROWS(unbounded preceding,unbounded following)。普通aggregate等非WindowFunction不强加order要求；尚未resolved的一般函数不填默认frame。改变frame保留partition/order及现有类型资格事实，资格仍由各描述的native-binding匹配检查把关。

后端必要适配：SpecifiedWindowFrame额外携带DuckDB上下界比较证明，固定Spark无此字段。**仅在本规则判断函数要求是否匹配时**，按frame类型和上下界表达式结构相等比较，忽略此附加证明；不改变通用TreeNode相等/hash，也不跳过native frame/spec合法性检查。否则正确的同一offset frame会因绑定前后证明不同而误报。原生边界数值比较、类型兼容与RANGE算术均沿既有DuckDB适配。

三个源错误工厂对应QueryCompilationErrors.scala:828–846及error-conditions.json：_LEGACY_ERROR_TEMP_1035/1036/1037，资源没有SQLSTATE，保留空state。参数prettyName/wf/required保留；Scala.toString诊断用C++现有simple_string承载，文本布局不声称字节一致。Origin来自原表达式上下文。

### 证据与验证范围

实际核读上述规则、窗口函数分析侧合同及相关计算段以确认职责边界、错误工厂/资源；DataFrameWindowFunctionsSuite:72–77缺order案例、AnalysisErrorSuite:347–355 Lead指定frame错误。未运行JVM或完整SQL。[本批测试](../../modules/query/catalyst/tests/window_resolution_test.cpp)验证默认/必需/显式frame、未解析函数等待与提前必需frame、RankLike withOrder及spec前提、frameless错误优先级与Origin、已分析保护/稳定/树tags；排序和offset比较证明由真实DuckDB compiler产生，验证绑定附加事实不影响要求匹配。三个函数fixture全为Unevaluable元信息描述，无函数计算或状态验证。另在既有ResolveFunctions测试加入窗口聚合分类及DISTINCT/FILTER/IGNORE NULLS拒绝，直接断言window FILTER的syntax="FILTER clause"，不复用普通helper的既有大写差异。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 具体窗口函数builder / expressions、DuckDB函数适配 | 接Rank/Lead/Lag等真实类型/参数转换/IGNORE NULLS与native callable；当前接口及测试fixture不开放具体SQL函数，按函数域补齐验证，不新增C++求值/状态 |
| ExtractWindowExpressions / analysis | [SQL描述域提取组件](#extract-window-expressions)已有；Python分类、完整默认链和生产window函数builder仍待闭合，不用临时窗口模型 |
| 诊断和组合细节 / analysis测试 | 完整错误文本布局、更多frame/offset组合、故障分支与完整QueryExecution未验证；在原合同下补证，不影响继续推进窗口提取 |
| 默认Resolution / analysis | 排序/frame和SQL提取组件已有，其余Resolution与CheckAnalysis未闭合；完整链仍明确拒绝，不以局部接口测试替代模块完成 |


<a id="extract-window-expressions"></a>
## ExtractWindowExpressions：输入提取、窗口分组及 HAVING 次序

[接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/extract_window_expressions.hpp)/[实现](../../modules/query/catalyst/src/analysis/extract_window_expressions.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Analyzer.scala:3269–3531全对象。按源resolveOperatorsDownWithPruning(WINDOW_EXPRESSION,ruleId)处理，优先拒绝WHERE/HAVING条件内窗口，再在下探Aggregate之前处理UnresolvedHaving(Aggregate)。保持childrenResolved/expressions.resolved/LCA等原前提和analyzed保护；不提前放行默认Resolution或标记分析完成。

extract按有无WindowExpression划分select，使用canonicalized结构键和保持插入次序的映射提取中间输入。NamedExpression只在引用未由regular outputs/已提取项提供时登记；foldable原样保留。普通表达式以`_wN` Alias输出，SortOrder只改child并保留其余字段/原生类型资格事实；NamedArgumentExpression保留key，把value提取为输出属性。WindowFunction只处理其参数，WindowSpec处理partition/order；窗口AggregateExpression的参数单独提取并用结构相等seen列表避免再次当普通聚合提升。普通聚合内含窗口、窗口聚合FILTER分别报源1031/1030错误，不增加执行阶段或计算路径。

add_window向下先命中Alias(WindowExpression)，复用该Alias及ExprId；没有直接alias者生成`_weN`。先验证提取项只有一个结构唯一spec，再按`(partitionSpec, orderSpec, WindowFunctionType)`分组，**frame不在分组键中**，仍留在每个窗口表达式。分组按首次出现顺序逐层构造Window，再恢复中间表达式及最终原select输出。Aggregate路径先构造下层Aggregate；HAVING路径为Aggregate→Filter→Window；Project路径先用下层Project暴露中间输入。普通Aggregate遇LCA等待前置规则；HAVING+窗口+同select LCA按源报专用错误。无新增Shuffle、Task或强制物化。

[NamedArgumentExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/named_argument_expression.hpp)对应源同名文件全文，是真实Unary/Unevaluable描述：类型/NULL及嵌套事实委托value，通用树改写可进入value。不是命名参数计算实现；native签名重排/绑定与前端入口仍须后续闭合。[WindowFunctionType](../../modules/query/catalyst/include/lemo/catalyst/expressions/window_functions.hpp)保留SQL/Python类别，当前具体PythonFuncExpression/window pandas UDF尚未移植，含该family标志者明确拒绝分类；其余当前合法描述与源优化掉具体函数的情况一样默认为SQL，不伪称Python支持。

六个源错误工厂对应QueryCompilationErrors.scala:795–825、3930–3937及error-conditions.json：_LEGACY_ERROR_TEMP_1030–1034保留空SQLSTATE和参数；LCA错误保留UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING/0A000、quoted lca。Scala.toString诊断采用现有C++ simple_string/序列渲染，不声称文本字节一致；来源仍是原表达式/计划上下文。

### 源码依据、测试与剩余范围

实际核读完整规则、NamedArgumentExpression、WindowFunctionType:369–403及AttributeSet.apply/差集:40–53、106–120，确认引用集合与删除输出的含义不同；并核读上述错误工厂/资源。上游DataFrameWindowFunctionsSuite:882–889 alias/嵌套字段案例、LateralColumnAliasSuite:1182–1192和1221–1228 HAVING限制作为语义依据，未运行JVM或完整SQL。

[本地合同测试](../../modules/query/catalyst/tests/extract_window_expressions_test.cpp)验证canonical输入去重与named key、原Alias/输出身份、首次窗口分组次序、同键不同frame分组、无alias窗口内部命名、普通/嵌套聚合提升、HAVING处理顺序、LCA等待/专用错误、WHERE/HAVING及非法聚合嵌套错误、未解析等待和已分析保护。排序资格来自真实DuckDB compiler；window/scalar/aggregate fixture只有元信息，无计算，聚合state getter拒绝，不据此宣称窗口SQL或Task计算已验证。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Python窗口函数分类 / expressions、native函数绑定 | 当前对标志域明确拒绝，尚无具体PythonFuncExpression描述或Pandas执行；该拒绝分支尚无直接测试断言。补固定源分类谓词和真实后端能力后验证SQL/Python分组隔离，不能仅靠标志当作SQL |
| 命名参数入口与native签名绑定 / analysis、DuckDB、frontend | 描述及窗口输入提取已有；函数参数重排/校验/具体builder和PG适配尚未闭合，native编译仍拒绝残留Unevaluable包装，不开放完整命名调用 |
| 复杂组合与诊断 / analysis测试 | 更多嵌套窗口spec不变量错误、named alias元信息、错误Origin/文本、非确定性表达式等尚未全部验证；按模块里程碑补证，不改变源提取机制 |
| 完整默认分析与原生Window执行 / analysis、DuckDB、Task | 本规则组件已有，完整Resolution/CheckAnalysis、生产window函数builder和Task原生计划接线仍待闭合；不能从树变换测试推断完整PG SQL已支持 |


<a id="resolve-natural-using-join"></a>
## ResolveNaturalAndUsingJoin：公共键、隐藏输出与连接类型

[接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_natural_and_using_join.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_natural_and_using_join.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Analyzer.scala:3680–3699及commonNaturalJoinProcessing:3740–3807。保留canonical RuleId、NATURAL_LIKE_JOIN pruning、resolveOperatorsUpWithPruning、analyzed保护。USING仅要求左右resolved和duplicateResolved，沿源不携带输入condition；NATURAL要求resolvedExceptNatural并保留原condition。新Project显式保留PLAN_ID_TAG，避免hiddenOutputTag已存在时通用copyTagsFrom不再复制其他tag。默认Resolution仍不完整而拒绝组装，组件不是生产SQL能力声明。

NATURAL先对原始名字做精确Seq.intersect，保持左侧次序和最小重复次数；不把case-insensitive resolver用于该交集。随后和USING一样，按用户注入resolver从每侧output找第一个匹配项，先解析整份left keys再解析right keys。USING匹配完整顶层名字，不把d.f1当作struct路径。缺列沿QueryCompilationErrors.scala:376–383报UNRESOLVED_USING_COLUMN_FOR_JOIN/42703，保留colName/side/suggestion及Origin；候选列先排序，再按源toSQLId(String)解析并quote（包括候选字段字符串含点时的multipart显示），不擅自改为单段quote。原condition在前、键对EqualTo随后按源左结合And，新Equality没有伪造DuckDB native证明。

输出按源依次为公共键、左unique列、右unique列。InnerLike取left keys并隐藏right keys；LeftOuter保留left keys/left unique，使right unique/hidden right keys可空；RightOuter对称；LeftExistence只输出left keys和left unique，无新hidden key；FullOuter为每对可空key构造Coalesce并创建以左名命名的新Alias，两侧unique和hidden key均可空。unique集合用表达式结构相等移除选中keys，不改成单纯按名字或ExprId筛除。比较、Coalesce类型和实际Join计算仍归DuckDB，不因类型未绑定生成单Task fallback。

Project.hiddenOutputTag先含本次隐藏keys（通过MetadataColumnHelper标记qualified-access-only），再追加新Join.metadataOutput中已有的qualified-only输出，使嵌套USING/NATURAL Join可继续按限定名访问早先隐藏的键。Join类型、两侧孩子与hint保留；只做LP拆解，不增加强制物化/数据转换。固定QueryExecutionErrors.scala:464–467的unsupported type是internal-error守卫；C++复用既有CatalystInternalError传输，当前合法wrapper构造器已限制其类型域，不另建错误子系统。

### 证据与验证范围

实际核读完整源规则/公共helper、对应错误工厂/资源及ResolveNaturalJoinSuite:26–157全文，覆盖普通/非NULL各outer输出、case-sensitive/insensitive USING缺列和struct路径拒绝；未运行JVM或完整SQL。[本地测试](../../modules/query/catalyst/tests/resolve_natural_and_using_join_test.cpp)验证连接类型输出/nullable、fresh full-outer Alias/Coalesce、PLAN_ID/hint、NATURAL condition与USING差异、大小写、无共同列、未解析/重复身份等待、analyzed和稳定、嵌套hidden传播/限定名查找、左右缺列和struct错误。内部Join的原生相等资格由真实DuckDB compiler产生，明确区分LP改写与绑定完成；不验证Join行计算。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| native equality/Coalesce复杂类型 / DuckDB、analysis | 规则只构造标准表达式，未验证所有类型/转换组合；继续按原type coercion及native binder闭合资格，不以Gather或C++比较计算替代 |
| Unicode诊断排序 / 名称适配、analysis | 当前suggestion用UTF-8字节排序，ASCII与源一致，补充字符顺序未证明等同Scala UTF-16；这是候选显示顺序差异，不改变resolver匹配或合法Join拓扑。接已有统一名称排序合同后补非ASCII断言 |
| 组合与错误细节 / analysis测试 | 重复名字的多重交集、更多键序列/错误先后、metadata层级和全量Origin尚未全部验证；按模块里程碑补证，保持源机制 |
| 完整Analyzer与Task / analysis、DuckDB、Task | 默认Resolution/CheckAnalysis、生产native provider及完整PG/Task接线仍待闭合；当前元信息/资格测试不能代替NATURAL/USING SQL验收 |


<a id="grouping-descriptors"></a>
## BaseGroupingSets / Cube / Rollup / GroupingSets：永久描述与序号交接

[接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/grouping.hpp)/[实现](../../modules/query/catalyst/src/expressions/grouping.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的grouping.scala中BaseGroupingSets、Cube、Rollup、GroupingSets及GroupingAnalytics对象。实际核读该文件全文，以及SubstituteUnresolvedOrdinals全文、Analyzer.ResolveOrdinalInOrderByAndGroupBy:1975–2050、ResolveGroupingAnalytics:627–851入口与依赖。本批闭合描述、集合选择元信息和已有ordinal消费者；Grouping/GroupingID已有[标记合同](#grouping-markers)，[ResolveGroupingAnalytics的Expand与普通HAVING规则主体](#resolve-grouping-analytics)已有，未迁移分支在其owner登记，不以描述层替代完整规则。

BaseGroupingSets始终resolved=false、foldable=false、nullable=true，dataType拒绝，保留GROUPING_ANALYTICS pattern。C++以Unevaluable显式拒绝native编译入口，对应源placeholder不得求值的合同，不移植CodegenFallback/JVM执行。group_by_exprs要求所有children已resolved，按semanticEquals去重并保留首次出现顺序。源码computeGroupingSetIndexes实际使用**零基**flat偏移（不是其注释示例的一基），tuple边界、重复和空分组保留；Cube/Rollup以indexes和真实flat children持有，不另建简化分组模型。

rollup_exprs按完整tuple前缀到空组的次序选择，cube_exprs按源递归的include/exclude次序选择完整tuple；这些是计划元信息枚举，没有数据行计算。空Cube/Rollup产生一个空分组，空GroupingSets产生零个分组，两者不能混同。容器/Int32索引溢出明确拒绝，不吞资源错误或改为单Task。

GroupingSets保留flatGroupingSets与userGivenGroupByExprs两份字段、indexes及children映射。children固定为user ++ flat，保留用户列顺序；复制时按user字段长度分割children，保持indexes、结构身份与tag。旧flat ++ user路线及其配置字段、JSON选项已移除。

GroupingAnalytics.unapply只有存在直接BaseGroupingSets且所有集合children/普通表达式resolved时返回结果；组合各descriptor的selected分组并按源左右次序做笛卡尔积，最终group keys语义去重。GroupingSets零个selected组继续产生零个展开选项，但仍保留user keys；[真实Expand消费者](#resolve-grouping-analytics)已有，仍受规则未迁移分支限制。

[SubstituteUnresolvedOrdinals](../../modules/query/catalyst/src/analysis/substitute_unresolved_ordinals.cpp)按源递归检测集合中的INTEGER，但替换仅作用于顶层Literal及BaseGroupingSets的直接children；不递归普通算术，亦不擅自深化源替换范围。[ResolveOrdinal](../../modules/query/catalyst/src/analysis/resolve_ordinal_in_order_by_and_group_by.cpp)则按源递归BaseGroupingSets，保留Alias/INTEGER重复分析稳定性、错误参数与ordinal Origin。解析完集合children也不把集合或Aggregate标为resolved。

### 证据、验证与后续

实际核读ResolveGroupingAnalyticsSuite:43–67的rollup/cube选择、69–156的空组/用户keys/语义去重和展开预期；这些后半段案例的展开消费者与验证范围见[分组展开规则](#resolve-grouping-analytics)；未运行JVM。还核对源legacyWithNewChildren和默认SQLConf，不以类名相同代替行为依据。

[合同测试](../../modules/query/catalyst/tests/grouping_test.cpp)验证索引/tuple边界/选择次序/空集合差异、semantic去重、unresolved/Unevaluable保护、用户键优先children布局及复制/hash/tag、元信息笛卡尔积和空selected、真实Substitution→ResolveOrdinal→GroupingAnalytics交接、普通算术不改写、INTEGER重复分析及越界。没有数据库行计算或GroupingSets SQL运行；沿已有Substitution/Ordinal测试一起验证消费者改动。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Grouping/GroupingID/VirtualColumn / expressions | [永久标记与gid引用](#grouping-markers)已有，供后续分组规则消费；不在placeholder内计算行值 |
| ResolveGroupingAnalytics→Expand / analysis、plans | [规则主体](#resolve-grouping-analytics)已有；GROUPING位运算与默认Analyzer组装仍待完成，HAVING子查询须显式组装[ResolveSubquery](#resolve-subquery)，不声明完整SQL域开放 |
| 组合/规模及诊断 / expressions测试 | 更多alias、重复位置、溢出/资源故障和ALL组合未全覆盖；[编译器主入口拒绝断言](#grouping-markers)已有；不外推其他入口，更多组合仍待补证。按模块里程碑补证，不将通用保护的静态依据写成全部编译入口已验证，不任意截断分组集合 |
| 完整默认Analyzer与DuckDB Task / analysis、DuckDB | 分组描述始终拒绝执行，Resolution/CheckAnalysis和Task原生Expand/聚合接线仍待闭合；不得从元信息测试宣称SQL支持或性能收益 |


<a id="grouping-markers"></a>
## Grouping / GroupingID / VirtualColumn：标记与原生类型快照

[Grouping/GroupingID](../../modules/query/catalyst/include/lemo/catalyst/expressions/grouping.hpp)及[实现](../../modules/query/catalyst/src/expressions/grouping.cpp)、[VirtualColumn](../../modules/query/catalyst/include/lemo/catalyst/expressions/virtual_column.hpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的grouping.scala中两个完整分析标记与namedExpressions.scala:482–486。Grouping保留真实Unary child，GroupingID保留groupByExprs作为children，均不可求值、不可fold、nullable=false、带GROUPING_ANALYTICS pattern；标记自身按children决定resolved，不将它们误做始终unresolved的BaseGroupingSets。

两者references按源只指向共享UnresolvedAttribute(spark_grouping_id)，不把函数参数当作普通数据列引用；以once cache保留惰性初始化合同。VirtualColumn另保留Hive旧名grouping__id。Grouping的native输出类型沿固定 DuckDB 2.0.0 SelectBinder 为 BIGINT（保留 Spark 节点描述，计算类型不复制其 TINYINT）；GroupingID固定为BIGINT，旧integer配置及其节点字段已移除，复制和JSON不再携带旧选项。尚未改写的标记不包含C++ evaluator或state。

[Expand分组工厂](catalyst-logical-plan.md#grouping-expand-factory)已消费同一gid类型快照构造源计划描述，[ResolveGroupingAnalytics规则主体](#resolve-grouping-analytics)已有；GROUPING位操作仍未移植；HAVING子查询已可接入[ResolveSubquery](#resolve-subquery)，未配置时明确拒绝。不能据标记resolved或工厂LP闭合宣称GROUPING SQL已经支持。

实际核读上述节点/配置、完整Expand companion basicLogicalOperators.scala:1239–1329、ResolveGroupingAnalyticsSuite:69–156的预期Expand树及grouping_set.sql:54–62重复集合和grouping_id案例；未运行JVM或SQL。[合同测试](../../modules/query/catalyst/tests/grouping_expand_test.cpp)验证标记引用、固定BIGINT类型/复制、真实CatalystExpressionCompiler主入口拒绝未改写Grouping/GroupingID和BaseGroupingSets，以及Expand工厂投影/NULL/gid/重复集合pos/输出身份和33/64键BIGINT掩码边界；没有分组行计算验证。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| ResolveGroupingAnalytics / analysis | [规则主体及剩余分支](#resolve-grouping-analytics)维护于下节，不绕过native类型/执行边界 |
| 会话配置 / analysis、frontend | gid标记和工厂使用显式快照，生产legacy integer配置尚未接既有会话权威；接入后验证同一query类型一致性，不临时修改全局状态 |
| 完整原生执行 / DuckDB、Task | 本批编译器拒绝只覆盖主入口；完整Expand→Aggregate的native Task计划、SQL及恢复边界未验证，不从literal元信息或LP引用闭合推导已执行 |

<a id="resolve-grouping-analytics"></a>
## ResolveGroupingAnalytics：分组展开与输出恢复

[永久规则接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_grouping_analytics.hpp)与[实现](../../modules/query/catalyst/src/analysis/resolve_grouping_analytics.cpp)按固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Analyzer.scala:627–857组织：hasGroupingFunction、replaceGroupingFunc、constructGroupByAlias/Expand/AggregateExprs/Aggregate、findGroupingExprs、tryResolveHavingCondition及top-down apply。源码与专属ResolveGroupingAnalyticsSuite全文已核对；本批不安装尚未完整的默认Resolution批次。

apply先处理UnresolvedHaving+分组Aggregate，再检查childrenResolved。普通Aggregate在选项可提取且输出表达式resolved时展开为Aggregate→Expand→Project；group keys是Expand输出去掉原child输出后的全部属性，重复集合的position也保留。Named group alias保留name/qualifier，其他名称用C++ simple_string适配Scala toString；是否可能补NULL用结构contains，selected到alias映射用semanticEquals，不能统一相等关系。聚合输出先替换GroupingID，再替换分组表达式；AggregateExpression整体停止递归，原聚合参数继续读未补空的输入。GroupingID空参数表示全部，非空参数必须与group keys的canonicalized序列按位置相等。

普通HAVING复用ColumnResolutionHelper与ResolveAggregateFunctions；先移除grouping descriptors以解析条件，未resolved条件返回UnresolvedHaving等待后续fixed point。条件resolved后提取额外聚合，构建新Aggregate，以旧新输出ExprId映射恢复条件，必要时Project隐藏额外输出。Filter/Sort中的已resolved GroupingID先替换为虚拟未解析gid，后续ResolveReferences/ResolveAggregateFunctions负责补列及恢复输出；不假设一次apply已完成整条分析。Sort key变动清除不再适用的native ordering证明，保持方向、NULL顺序、same-order字段、global及hint。

旧integerGroupingId与追加用户键位序选项已移除；GroupingID与分组Expand掩码固定使用BIGINT，用户键位于分组集键之前。规则不再接收旧类型bool，key上限为64；错误工厂对应QueryCompilationErrors.scala:132–151、493–504及error-conditions.json，保留condition/SQLSTATE/参数名；Scala表达式诊断/Seq的toString用C++ simple_string/List形式呈现，不宣称显示文本逐字节相同。

[本批合同测试](../../modules/query/catalyst/tests/resolve_grouping_analytics_test.cpp)覆盖cube/rollup/empty/duplicate计划、NULL属性、fresh输出与原聚合参数隔离、GroupingID匹配错误、真实引用/聚合规则补列恢复、Sort proof清理、普通HAVING/额外输出隐藏/未resolved等待、固定BIGINT类型/64键接受与65键超宽错误及明确拒绝。聚合fixture仅提供元信息，state接口抛错；没有执行聚合或PG SQL，不外推Task行执行与完整默认Analyzer。

### 待办与明确拒绝

| 所属模块 | 影响与完成条件 |
|---|---|
| expressions、DuckDB适配 | 一般 ResolveGroupingAnalytics 的 GROUPING(col) 在 semantic key 检查后仍拒绝，尚缺多键 ShiftRight/BitwiseAnd 原生绑定；[限定单键 COUNT 接缝](spark-plan.md#native-count-grouping-sets)按实际集合成员关系生成 0/1 原生 BIGINT 标记，PG INTEGER 边界用 DuckDB cast，不添加 C++ evaluator 或复制 Spark TINYINT 计算 |
| analysis / ResolveSubquery | 已按源fake Project→ResolveSubquery→取回条件接入；调用方必须显式注入同一Analyzer的规则，未配置仍明确拒绝。当前证据见[子查询规则](#resolve-subquery)，完整默认Analyzer及完整子查询检查仍待完成 |
| analysis / Analyzer组装、配置 | 完整Resolution尚未闭合，生产配置/函数builder未接，不开放整体GROUPING SQL；装配后按模块里程碑验证固定点及CheckAnalysis |
| analysis测试 | 同ExprId但结构不同的group key、复杂semantic等价函数、更多qualifier/hint与HAVING组合尚未运行验证；保持源相等性和边界合同，按模块批次补证 |

<a id="resolve-subquery"></a>
## ResolveSubquery：同一分析上下文的递归入口

[接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_subquery.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_subquery.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Analyzer.scala:2369–2446；完整专属ResolveSubquerySuite及subquery.scala:212–237、QueryCompilationErrors.scala:2296–2302已核读。此规则只递归分析计划，不执行子查询、不降低为Join，不接管CheckAnalysis。

ExecuteSameContext回调由拥有规则的Analyzer提供，必须运行其完整规则批次并保留当前AnalysisContext，不能调用会reset context的公开execute或另建Analyzer。规则在with_outer_plan作用域内调用；正常和异常均恢复原context并共享relation cache。完全resolved后才提取外层引用；pending仅withNewPlan保留原字段。成功时Scalar/Exists/Lateral按源仅plan、outerAttrs、exprId重建，原joinCond/hint及Scalar额外标志回到默认。IN左值必须全部resolved，ListQuery按表达式resolved而非plan.resolved判断，以补齐numCols；成功时numCols来自output长度。旧的两份legacy nullability设置已移除，旧native IN绑定清除，交原生适配重绑。

apply保留向上遍历、PLAN_EXPRESSION pruning：LateralJoin只需left resolved，outer用Project(empty,left)；普通Unary在childrenResolved后处理；Join还需duplicateResolved；SupportsSubquery按源处理。表达式遍历不自动进入embedded plan，递归入口唯一通过ExecuteSameContext。尚未定义的表函数参数、RelationTimeTravel、UnresolvedTableValuedFunction分支不能据规则名称声明支持。

SubExprUtils新增表达式/计划get_outer_references重载，按源首次顺序保留重复项，不进入embedded plan。普通OuterReference去壳后收集；outer-only AggregateExpression整体去壳收集一次，保留原聚合元信息、不请求state；混合outer/local references按源condition、SQLSTATE 0A000、function参数和聚合Origin抛AnalysisException。实现归expressions，以既有header-only异常值传播，不增加到analysis链接库的反向依赖。[相关性等价推断helper](#subquery-correlation)已有，[ValidateSubqueryExpression主干](#validate-subquery-expression)已有，完整CheckAnalysis主体与未定义节点域仍待闭合。

[合同测试](../../modules/query/catalyst/tests/resolve_subquery_test.cpp)使用真实RuleExecutor固定点+ResolveReferences+本规则进行递归，覆盖correlated Scalar/Exists/IN/Lateral、Join宿主、outer引用暴露、pending字段保留/成功默认重建、ListQuery列数补齐、IN当前可空性/未绑定输出、Join身份冲突等待、已分析跳过、异常context恢复、aggregate outer收集/混合拒绝及真实Grouping HAVING fake Project交接。该局部Host不是默认Analyzer，不证明整个上游suite中的star、去重、CheckAnalysis、完整嵌套相关语义或PG SQL/Task执行。

### 剩余待办

| 所属模块 | 影响与完成条件 |
|---|---|
| analysis / Analyzer | 默认Resolution完整装配仍缺；装配时以本Analyzer executeSameContext注入规则，不reset context，验证完整固定点和CheckAnalysis |
| plans、analysis / TVF与time travel | TVF 永久节点及 ResolveSubquery 原分支已按[后续源码包](#unresolved-tvf-analysis)接入；RelationTimeTravel 等其余描述仍缺，完整 TVF SQL 未开放 |
| expressions、plans / SubExprUtils | [相关性与分组等价事实](#subquery-correlation)已有；[Validator主干](#validate-subquery-expression)已有；完整去关联及全局CheckAnalysis接线仍待闭合 |
| analysis测试 | 完整上游suite还涉及star、输出去重、歧义及higher-order检查；留到对应模块/里程碑验证，不将局部递归合同外推为完整子查询SQL |
| 原生绑定测试 / DuckDB适配、analysis | 源码静态确认重建IN不携带旧native_binding；现测试输入绑定为空，只验证未绑定输出，尚未直接证明非空旧proof清除。后续以真实非空绑定输入验证失效和重绑，不把空保持空写成完整失效运行证据 |

<a id="subquery-outputs"></a>
## 子查询输出别名与聚合外层引用恢复

固定来源为Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：unresolved.scala:993–1002的UnresolvedSubqueryColumnAliases、Analyzer.scala:2451–2470完整ResolveSubqueryColumnAliases、4213–4273说明和完整UpdateOuterReferences；错误工厂QueryCompilationErrors.scala:763–770及资源ASSIGNMENT_ARITY_MISMATCH/42802。实际读取AnalysisSuite:582–646三组表/子查询/Join别名案例、PlanParserSuite:953–992描述预期。对catalyst/core tests检索未找到UpdateOuterReferences专属直接调用断言；本地以源完整规则和源before/after示例作独立期望依据，不将未运行的集成SQL算作验证。

[UnresolvedSubqueryColumnAliases](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp)为plans拥有的header-only UnresolvedUnaryNode，保存有序名称与child，始终unresolved/空output，携带UNRESOLVED_SUBQUERY_COLUMN_ALIAS；复制、结构相等/hash及JSON保留名称，不构造第二种LP模型。[ResolveSubqueryColumnAliases](../../modules/query/catalyst/src/analysis/resolve_subquery_column_aliases.cpp)按源向上解析：孩子未resolved时等待；名字数量须与孩子output完全相等，否则保留参数numExpr/numTarget与原节点Origin抛错。成功构造Project，每个原输出按位置包fresh Alias；重复/空名字不在此规则拒绝，类型、NULL性和metadata沿Alias继承，不复用输入ExprId或重新绑定计算。

[UpdateOuterReferences](../../modules/query/catalyst/src/analysis/update_outer_references.cpp)按源top-down及PLAN_EXPRESSION+FILTER+AGGREGATE剪枝，只处理已resolved的Filter直接包含Aggregate。只收集Aggregate输出Alias；对有children的真实SubqueryExpression，以withNewPlan改写内嵌计划，保留原subquery ExprId、outerAttrs、joinCond、hint等字段。子计划按resolveExpressions改写：含OUTER_REFERENCE的整个表达式先strip wrapper，再与Alias.child做semanticEquals，首次匹配就变为OuterReference(alias.toAttribute)，不局限于OuterReference叶子，不进入未显式处理的嵌套embedded plan。没有匹配则沿源继续处理孩子，不清除合法相关性。规则只修复引用，不执行聚合、子查询或数据移动。

Analyzer已将该真实规则装入原Subquery/Once工厂；它在DML rewrite之后、Cleanup之前，默认完整Resolution等缺口仍使整链在组装阶段拒绝。该批次闭合不代表默认Analyzer整体可运行。

[本批测试](../../modules/query/catalyst/tests/subquery_outputs_test.cpp)覆盖descriptor复制/身份/pattern、fresh重命名/重复名/零列、arity错误参数与Origin、原生类型和NULL性、源聚合outer引用before/after、首次Alias匹配、复合表达式整体匹配、withNewPlan字段保留、不匹配/无相关/未resolved等待与已分析屏障；聚合fixture仅提供元信息，不提供state或计算。[批次测试](../../modules/query/catalyst/tests/analyzer_batches_test.cpp)断言真实Subquery规则类型与Once策略，同时继续验证完整默认批次组装被拒绝。

### 剩余待办

| 所属模块 | 影响与完成条件 |
|---|---|
| single-pass Resolver / Guard | 新别名descriptor尚无single-pass resolveSubqueryColumnAliases分派，Guard继续false；按固定源迁移该路径及验证器后再开放，不因fixed-point实现成功扩白名单 |
| analysis / Analyzer、子查询检查 | 完整默认Resolution/CheckAnalysis、去关联尚未闭合；需模块里程碑验证完整固定点及真实PG输入，不将局部计划改写等同SQL执行 |
| analysis测试 | withNewPlan字段保留运行断言当前使用Exists；Scalar/List/Lateral、非空joinCond及更多metadata/qualifier、嵌套子查询与复杂聚合引用组合仅静态核对，未逐一运行。随相关模块补证，不阻塞当前永久节点、规则和Subquery批次接口推进 |

<a id="resolve-with-cte"></a>
## ResolveWithCTE：定义输出传播与递归计划降低

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_with_cte.hpp)/[实现](../../modules/query/catalyst/src/analysis/resolve_with_cte.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整analysis/ResolveWithCTE.scala。实际读完该文件、专属ResolveRecursiveCTESuite全文、CTERelationDef/Ref及UnionLoop/Ref已有合同、错误资源INVALID_RECURSIVE_CTE与INVALID_RECURSIVE_REFERENCE.NUMBER/PLACE（均42836）。源suite两项直接验证UNION ALL有/无列别名；DISTINCT及位置等本地断言以完整源规则为依据，未运行JVM或SQL。

apply只在含CTE时创建本次调用私有definitionId→resolved definition映射，resolveWithCTE向下遍历时先处理WithCTE定义再走后代。没有self CTE ref且已resolved的定义发布到映射；未resolved普通ref命中后，以定义id/resolved/output/isStreaming新建CTERelationRef，按源不携带原stats/recursive标志。未命中保留原ref；跨定义依赖通过原Analyzer固定点逐轮传播。映射不是跨调用cache；源内部没有ruleId，C++使用unknown_rule_id，避免无效改写缓存跳过必要的映射发布。表达式子查询通过同一map显式递归，不另建名字作用域或第二个CTE权威。

递归定义保留源四种精确shape：SubqueryAlias→[UnresolvedSubqueryColumnAliases→][Distinct→]Union(two children,byName=false,allowMissingCol=false)。先用含子查询的收集检查同id引用数量，超过一项报NUMBER；非法shape报INVALID_RECURSIVE_CTE；anchor未resolved时等待。成功后改成UnionLoop，recursion中同id且recursive=true的CTERef改成非accumulated UnionLoopRef，output取anchor.output；有列别名时保留上下wrapper，交真实列别名规则后续解析。DISTINCT形状以Distinct(anchor)和Except(recursion,accumulated UnionLoopRef,isAll=false)表达排除历史行。保留原定义id、originalPlanWithPredicates和underSubquery元信息，不引入循环执行或C++数据计算。

公开check_if_self_reference_is_placed_correctly按源Join方向/类型和Aggregate屏障检查UnionLoopRef：Inner两侧沿当前许可，LeftOuter/Semi/Anti仅左、RightOuter仅右，其余Join两侧拒绝；Aggregate下拒绝；不同loop id不误拒。它不隐式穿过嵌套embedded plan，完整CheckAnalysis仍需在源对应位置调用并做子查询合法性检查，不据独立helper成功宣称全局检查完成。C++保留源精确Inner匹配，Cross不自动升级为Inner。

[本批测试](../../modules/query/catalyst/tests/resolve_with_cte_test.cpp)验证非递归输出/stream状态/默认字段、调用间map隔离、链式定义固定点、embedded Scalar map交接、四种递归shape与真实DeduplicateRelations→列别名→ResolveWithCTE固定点、DISTINCT accumulated区别、定义side metadata、非法shape/重复引用/anchor等待和Join/Aggregate位置矩阵。只是LP元信息，无数据行迭代。当前默认Resolution仍未组装；生产PG SQL、UnionLoop运行和跨Task迭代不在本批证据内。

### 剩余待办

| 所属模块 | 影响与完成条件 |
|---|---|
| analysis / CheckAnalysis、Analyzer | 按源主检查体调用placement检查、子查询与递归组合校验，并完成默认Resolution装配；未完成前不开放递归SQL |
| PP、Task backend / recursive CTE | UnionLoop为永久LP描述，不构成分布式迭代执行；按对应Spark机制与DuckDB完整Task边界建立执行合同并验证，不能包成单Task掩盖未实现的分布式能力 |
| analysis测试 | 含子查询的重复self ref计数、更多嵌套WithCTE/map交接、所有Origin/stream/stats组合仍需直接补证；源码完整移植与全部组合已运行分别表述 |

<a id="subquery-correlation"></a>
## 子查询检查依赖：相关谓词与单值分组事实

固定底稿仍为Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本轮完整核读ValidateSubqueryExpression.scala（542行）以及CheckAnalysis.scala主检查顺序、getAllExpressions/checkSubqueryExpression/assertNoRecursiveCTE，确认不能用resolved替代子查询合法性。先移植其直接依赖：subquery.scala:243–251、273–375的getCorrelatedPredicates、getEquivalentToOuter、getCorrelatedEquivalentInnerExpressions和nonEquivalentGroupbyCols；[Validator主干](#validate-subquery-expression)已按下节移植，完整CheckAnalysis及未定义节点域仍待闭合。

[SubExprUtils永久接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/sub_expr_utils.hpp)的三个plan-aware入口由[plans实现](../../modules/query/catalyst/src/plans/logical/sub_expr_utils.cpp)拥有，不向通用expressions链接库引入LP依赖。getCorrelatedPredicates只遍历普通计划中的Filter，拆conjunctive predicates后选择含outer项并strip wrapper，保留顺序与重复，不进入embedded subquery。等价事实只接受源精确EqualTo，不扩展到null-safe equality或非等值；一侧只含常量/outer（不能含内层Attribute）时，另一侧整个表达式成为候选，不把复合key证明拆成所有组件属性。

scalarSubqueryAllowGroupByColumnEqualToConstant配置按SQLConf默认true，以调用参数快照传入；关闭时过滤不含outer的谓词。结果使用既有semantic ExpressionSet。Filter合并自身与child事实；InnerLike合并两侧，LeftOuter/Semi/Anti仅左，RightOuter仅右，其余Join阻断；Union阻断，Except仅左；源列出的Aggregate/Distinct/Intersect、Project、排序/限行/分区、Sample、Window、Tail、WithCTE/SubqueryAlias继续按孩子合并。未知节点保留源barrier，不泛化所有Unary。Range尚无永久节点，待节点迁移再接源case。

nonEquivalentGroupbyCols先排除outer key与无引用常量，再按semantic等价事实移除已证明key。它提供集合事实，不直接接受/拒绝SQL，更不执行聚合。已有source SQL输入scalar-subquery-group-by.sql全文及对应输出的首批查询、NON_CORRELATED_COLUMNS_IN_GROUP_BY案例已读取；例如y1=x1的按y1分组可成立，而关闭single join时y1>x1按y1分组被上游输出拒绝。输入中标为legal的outer group-by仍可能被其他检查拒绝（对应输出CORRELATED_REFERENCE），不能把输入注释当作最终接受依据。

[合同测试](../../modules/query/catalyst/tests/subquery_correlation_test.cpp)覆盖Filter选择/strip/重复、作用域屏障、EqualTo方向/常量配置/nullsafe与非等值反例、复合key事实、未证明分组key、Join与集合传播。全部为计划事实，不运行SQL或JVM，不证明完整标量子查询合法性。

### ValidateSubqueryExpression主干对应与下一实施批次

| 固定源码职责 | 依赖与当前状态 |
|---|---|
| 37–129 入口与outer列存在性 | [永久Validator](#validate-subquery-expression)已有按Filter宿主的源检查；不泛化为任意宿主/全子计划扫描 |
| 131–176 Scalar列数、single-join/聚合与宿主限制 | [Validator主干](#validate-subquery-expression)已消费Scalar/聚合描述与本节等价事实，保留single-join与legacy分组分支 |
| 178–224 Lateral与IN/Exists宿主、确定性 | 具体永久节点/确定性描述已有；PythonUDTF/FunctionTableSubqueryArgument节点域未定义时保持未开放 |
| 231–359 相关路径策略、混合引用与谓词限制 | outer收集/混合拒绝及canPullUpOverAgg辅助已有；Cast资格消费DuckDB事实，完整去关联重写仍待完成 |
| 362–542 递归检查类别与开关 | 已保留当前节点域的4类operator、Join两侧、Aggregate/Window、Distinct、Generate及Limit/Offset/SetOperation传播；使用真实BooleanSimplification，不略过必要检查 |
| CheckAnalysis:1043–1065 | 必须先检查streaming、拒绝递归CTE，再递归checkAnalysis0，最后调用Validator；子查询入口已有该顺序；check_analysis0已有[主体](#check-analysis-body)，从普通表达式检查调用该入口；默认Analyzer仍未装配 |

### 剩余待办

| 所属模块 | 影响与完成条件 |
|---|---|
| analysis / ValidateSubqueryExpression | [主干与源配置快照](#validate-subquery-expression)已有；SQLFunctionNode透明容器分支已有；TABLE参数及Python专属节点未定义分支保留，不将局部检查等同完整默认Analyzer接受 |
| optimizer、DuckDB适配 | 完整文件的递归变换、辅助函数与DomainJoin还原结构已对账；canPullUpOverAgg消费native identity/可逆数值证明；原生执行服务与默认消费者资格另记，未绑定Cast明确拒绝 |
| plans / Range、测试 | Range source传播分支待永久节点；更多wrapper/Origin/复杂类型与非确定性候选组合尚未逐一运行，随相应模块补证 |

<a id="validate-subquery-expression"></a>
## ValidateSubqueryExpression与CheckAnalysis子查询入口

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/validate_subquery_expression.hpp)/[实现](../../modules/query/catalyst/src/analysis/validate_subquery_expression.cpp)按固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整ValidateSubqueryExpression.scala:1–542组织。原apply内部职责保持为入口outer列检查、Scalar/Lateral/IN/EXISTS分派，以及checkCorrelationsInSubquery递归类别；不是以resolved或统一白名单代替源检查。CheckAnalysis.scala:1043–1065的[子查询入口](../../modules/query/catalyst/src/analysis/check_analysis.cpp)已保留streaming→递归CTE→递归check_analysis0→Validator顺序；check_analysis0已有[具体主体](#check-analysis-body)，默认Analyzer仍未开放。

SubqueryValidationSettings是显式不可变会话快照，默认值来自固定SQLConf：single-join=true、constant group key=true、decorrelate inner/set ops/limit/offset=true、Exists/IN与Scalar/Lateral统一受inner-query开关控制，历史错误COUNT兼容开关已退出、one-row subquery优化=true。AnalyzerSettings把同一快照交给CheckAnalysis，不新增全局配置。旧非等值相关GROUP BY校验分支、配置及专属warning sink已移除，统一使用nonEquivalentGroupbyCols检查；诊断使用C++稳定表达式/plan呈现，不声明Scala toString/scrubOutIds逐字节一致。

Scalar先检查一列输出；有outerAttrs且single-join关闭时，按源清理SubqueryAlias/Project/ResolvedHint后检查Aggregate或Filter(Aggregate)、真正聚合表达式及nonEquivalentGroupbyCols；非聚合仅接受maxRows<=1。single-join开启时跳过该基数证明，保留其后宿主及相关路径限制，不据此声明LEFT_SINGLE物理实现已完成。Aggregate宿主的group-by中相关scalar必须也出现在select中。Lateral检查多行outer下非确定性子查询与非确定性join condition；已有typed UserDefinedGenerator+OneRowRelation描述承接源PythonUDTF专属one-row例外，真正UDF计算仍归DuckDB。IN/EXISTS按源宿主集合处理。

相关路径递归保留4类operator及aggregated/canContainOuter传播：先检查禁止路径上的outer引用；Project/Join按decorrelation框架开关允许host，Aggregate/Window/排序等不允许host；Filter中混合outer/local聚合先拒绝，再按源计算不能拉过聚合的谓词；Distinct按isLateral设置aggregated；Join保留InnerLike、左右outer/semi/anti/Existence两侧差异。Generate仅在requiredChildOutput非空时允许相关路径继续；Limit保留源GlobalLimit+LocalLimit extractor形状，Offset/集合运算各消费原开关。检查前总是调用真实BooleanSimplification，并沿源AnalysisHelper允许transform作用域；它不是可被普通优化开关省略的正确性步骤。

[DecorrelateInnerQuery.canPullUpOverAgg](../../modules/query/catalyst/src/optimizer/decorrelate_inner_query.cpp)对应固定DecorrelateInnerQuery.scala:92–122。本段说明该helper；完整文件递归结构与辅助接口已对账，见[递归入口](#decorrelate-inner-query-apply)与[DomainJoin还原](#domain-join-lowering)，不据此宣称完整执行接通。保留Equality（含null-safe）两侧Attribute/一一映射Cast与无inner Attribute判断，区别于SubExprUtils的精确EqualTo。Cast资格适配现有NativeCastBinding：要求当前输入/目标/mode签名匹配、consistent且非volatile，再消费identity或safe_numeric_widening；缺绑定抛UnsupportedAnalysisPath。证明来自实际compiler.bind_cast的默认cast不可覆盖检查与DuckDB BoundCastExpression::CastIsInvertible，不复制Spark canUpCast类型表；原生保守不能证明的转换不获得一一映射资格。实际核读固定DuckDB 2.0.0该函数:154–277与既有binder/测试，对float/double、缩窄、signed/unsigned、decimal保持原生边界。

构建复用而不制造循环：BooleanSimplification仍是Spark同名optimizer规则，但作为Analyzer也消费的共享实现，编译归lemo_catalyst_analysis，optimizer沿已有依赖复用；Decorrelate helper同样在analysis编译。没有新增analysis→optimizer链接，也没有复制算法。源职责、源码路径与模块语言表达分别记录于[模块参考](modules.md)。

固定测试依据还包括scalar-subquery-group-by.sql及对应输出、invalid-correlation.sql、ResolveSubquerySuite和本地先前helper合同；未运行JVM或这些SQL。[本批测试](../../modules/query/catalyst/tests/validate_subquery_expression_test.cpp)提供实际覆盖证据，交付只按其断言范围说明，不把默认接口存在当作SQL接受证明。

[合同测试](../../modules/query/catalyst/tests/validate_subquery_expression_test.cpp)覆盖Scalar arity/错误number、single-join/单行/聚合与legacy warning、宿主限制、framework配置、Join两侧、Aggregate/Window/混合引用、集合/Limit/Offset限制、BooleanSimplification优先、outer列缺失、Lateral非确定性、CheckAnalysis入口顺序/失败透传/配置转交，以及真实DuckDB Cast绑定的可逆/收窄/未绑定/陈旧证明。metadata fixture不提供数据行、聚合state或随机计算，不把组件检查写成完整默认Analyzer或SQL执行成功。Generate/UDTF例外、Distinct-lateral差异和更多Origin/嵌套组合仍未逐项运行。

### 剩余待办

| 所属模块 | 影响与完成条件 |
|---|---|
| analysis / CheckAnalysis、Analyzer | 子查询检查组件已有；完整主检查体、Resolution组装与相邻检查仍待闭合；不能提前setAnalyzed或生产切换 |
| plans、analysis / 未定义节点 | SQLFunctionNode清理/容器分支已有；FunctionTableSubqueryArgumentExpression延后检查、Python具体节点域尚未定义；按原节点迁移后接源case，不引入node_name匹配或泛化Unary |
| optimizer / DecorrelateInnerQuery | 完整文件的helper、[DomainJoin还原](#domain-join-lowering)及[递归去关联入口](#decorrelate-inner-query-apply)结构已对账；LEFT_SINGLE及默认执行交接的资格与验收另行登记，native证明不代表已执行完整重写 |
| DuckDB语义及测试 | 更广复杂类型Cast资格、UDTF与特殊节点、所有legacy/嵌套/诊断组合未全验证；缺具体资格明确拒绝，随对应模块补证，不阻塞当前永久接口向前推进 |


<a id="check-analysis-body"></a>
## CheckAnalysis 具体检查主体与原生语义边界

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/analysis/check_analysis.hpp)与[检查实现](../../modules/query/catalyst/src/analysis/check_analysis_validation.cpp)对照固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CheckAnalysis.scala` 全文件，重点为 103–229、255–981、1043–1098；独立源码核对再次确认现有节点域及共享 helper。源测试已读取 `AnalysisErrorSuite.scala:455–480,740–826,920–965,1380–1415`。未运行 Spark JVM 测试。

| 主干合同 | 当前实现及责任 |
|---|---|
| top-down前置检查 | Project/Aggregate 尾逗号先报错，UnionLoop复用ResolveWithCTE自引用位置检查；尚无DML目标节点，不创造替身 |
| bottom-up顺序 | 当前节点analyzed时跳过其普通检查；UnresolvedNamespace/Relation/Hint先于普通表达式；先downward HOF参数/map key/LCA预检，再GROUP BY ALL，再upward表达式检查。Aggregate先select后group，Grouping错误延迟到同operator其他表达式错误之后 |
| 表达式与递归 | 复用真实check_input_data_types、窗口接口、CheckAnalysis子查询入口和ValidateSubqueryExpression；Cast及RuntimeReplaceable保留最终保护；支持当前MultiAlias/Star/Grouping节点域，不用resolved代替必要检查 |
| operator第一组 | Filter/Join布尔、ExprUtils聚合合法性、CollectMetrics规则、Unpivot前四类诊断、Sort/Window key能力、四类limit与LocalLimit+Offset溢出、集合列数/兼容、CreateVariable默认值含子查询检查 |
| operator第二组 | missingInput先报同名/缺列分类；保留Project/Aggregate窗口分支对后续case的遮蔽；Join/Intersect/Except输出ExprId冲突；原生key能力、非确定性许可与非法特殊表达式宿主 |
| 全局收尾 | metrics名称→dataframeId map显式进入嵌套子查询；允许同名同id，拒绝同名不同id；随后extended checks，最后unresolved operator及残留LCA的低优先级preemptedError。check_analysis0自身不setAnalyzed，仍由外层生命周期唯一发布 |

`CheckAnalysisSettings`是query-scoped能力依赖：DuckDB grouping/ordering type check、集合兼容（显式区分Union与Intersect/Except）、ConstantEvaluator，以及同一查询的名称比较器。AnalyzerSettings透传，不安装all-pass默认值；必需能力缺失、未能求值或结果类型不匹配均明确失败。常量值读取的是DuckDB Value，不新增SQL表达式求值器；求值异常原样传播。配置闭合不代表完整默认Analyzer已装配。

普通 PG/DuckDB 冻结计数的[后继 BIGINT LP 适配](planning-kernel.md#bound-frozen-slice-counts)
通过显式 `native_bigint_slice_counts` profile 接入 CheckAnalysis；默认 Spark 门禁与 Tail
不变，窄 INTEGER 配对仍保护候选和。单遍 LimitExpressionResolver 仍是原 Spark 合同，
未在本项扩大。新增断言仅写入源码，未编译、未运行，以下历史结果不覆盖新路径。

原生语义差异：Spark的Char/Varchar保留开关及Map/Variant禁令针对其本机类型/计算限制，本项目由DuckDB能力决定。Distinct/SetOperation/Deduplicate及RepartitionByExpression验证原生key能力；不复制Spark类型枚举黑名单。源Union的structural匹配与SetOperation的非ANSI wider-type判断在接口保留区别，具体DuckDB兼容适配须由同一查询原生绑定上下文提供，不能用exact类型比较冒充完整移植。ANSI关闭后二次coercion提示依赖尚未完成的legacy coercion批次，当前hint为空，不提供未证实建议。

`SupportsNonDeterministicExpression`按固定 `basicLogicalOperators.scala` 的同名trait移植到logical-plan接口，使用typed许可；不靠operator名称猜测。GROUP BY ALL检查复用ResolveReferencesInAggregate既有无状态算法，以static调用避免为纯检查制造假的CatalogManager。

### 非阻塞待办与完成条件

| 所属模块 | 缺口 / 影响 / 完成条件 |
|---|---|
| analysis错误工厂 | Unpivot值类型不兼容的复杂诊断尚未移植，命中时明确UnsupportedAnalysisPath；补齐固定源码274–288的排序/截断/struct命名并验证后开放，不吞错或接受未降低的Unpivot |
| analysis诊断 | ANSI hint二次推导、Scala plan/SQL pretty rendering和部分Origin细节尚未逐字对齐；实际错误身份/优先级须保留，诊断不得暗示另一类型系统已启用 |
| analysis节点域 | 当前SQLFunctionNode已有；尚无TABLE参数、Python节点、ListAgg/Percentile/Median专用节点、流式或其它DML/DDL目标节点；[UnresolvedFunctionName及其诊断/后置规则](#resolve-commands-with-if-exists)已接，完整函数命令lookup仍拒绝；[ExpressionWithRandomSeed角色及不可折叠seed校验](#resolve-random-seed)已接；[查询参数角色与未绑定诊断](#query-parameters)已接；对应源分支随永久节点接入，不能把缺失节点域写成已支持 |
| native语义适配 | grouping/ordering/集合兼容/常量求值由查询scope提供；完整生产装配与复杂类型域仍待完成，不能以测试fixture的依赖组合宣称生产入口接通 |
| analysis验证 | 新测试验证当前选择的主干正常/拒绝/错误顺序；未验证分支及生产SQL/Task执行保持未验证。具体范围见后续实际报告，不从同名接口推断能力 |

真正基础阻塞已从“缺少检查主体”转到默认Resolution规则/目录/原生能力的同一查询装配、后续Optimizer/QueryExecution及PG接线。上述非阻塞细节继续归本节待办，主干推进不以全部细节补齐为条件。


[检查主体测试](../../modules/query/catalyst/tests/check_analysis_body_test.cpp)使用未override检查体的Checker，验证真实生命周期、错误字段/Origin、top-down尾逗号（含starRemoved接口）、聚合select检查顺序/GROUP BY ALL、Grouping延迟、missingInput类别、重复Join、metrics逐节点及跨子查询同名、扩展检查与最终门禁、typed非确定性许可。常量与grouping使用真实CatalystExpressionCompiler/DuckDB绑定，LIMIT含native bound Cast；缺失依赖、求值失败和结果类型损坏均有拒绝断言。fixture不配置ordering/set兼容，不把这些域写成已验证。

尚未运行覆盖的场景包括完整window/generator组合、CreateVariable默认值、更多Unpivot诊断、嵌套结构/别名/collation集合兼容及ordering能力拒绝。缺少的源节点（InsertIntoStatement、V2写/DDL、水印、TABLE参数、Python节点、SQL参数等）按其模块补齐后接对应分支；当前不接受未resolved计划或以缩减默认Analyzer绕过。下一主干为默认Resolution批次与原生能力组合、完整Optimizer/QueryExecution阶段；不能由检查体局部验证宣称生产SQL或Task执行闭合。


诊断中的SQL/类型文本沿已有DuckDB描述渲染，不承诺与Spark逐字相同。例如Literal.sql委托固定DuckDB 2.0.0 `Value::ToSQLString`（`modules/foundation/common/src/types/value.cpp:1734–1741`），有类型NULL显示为`NULL::INTEGER`；列标识符建议仍按源toSQLId引用。该差异不改变错误类别、SQLSTATE、错误优先级或接受条件。


<a id="add-metadata-columns"></a>
## AddMetadataColumns：隐藏列成为合法输入且不泄漏输出

[永久规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/add_metadata_columns.hpp)及[实现](../../modules/query/catalyst/src/analysis/add_metadata_columns.cpp)对照固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala:1052–1114` 全对象。对应合同与源测试已实际读取：`AnalysisSuite.scala:1623–1637`（SPARK-40149）、`MetadataColumnSuite.scala:63–83,132–150,240–252`（隐藏列、Project传播、USING隐藏键不额外暴露扫描metadata）。未运行JVM或连接器SQL。

| 源合同 | 当前实现 |
|---|---|
| downward / resolved gate | 复用resolveOperatorsDownWithPruning及ruleId；当前UnresolvedHint本身不处理，仍依源遍历其子节点；未resolved或无孩子不补输入；analyzed由原AnalysisHelper跳过 |
| 识别需要的列 | 属性已带metadata标记则直接采用；否则按ExprId从子节点metadataOutput取第一份真实属性，不以名字猜测。children普通output组成AttributeSet，过滤已存在的输入 |
| 向下传播 | 通用ExposesMetadataColumns能力优先；Project只要任一required ExprId匹配，就追加它的全部metadataOutput，移除qualified-only限制，递归其孩子并保留tags；其余节点递归普通children |
| 输出与身份 | 改写不改变原output则直接返回，不增加多余Project；会改变原output时用原output属性构造外层Project。保留ExprId/qualifier/类型与NULL性，不另建投影槽或行执行 |

C++适配：`ExposesMetadataColumnsBase`提供同一源trait的通用多态识别；既有`ExposesMetadataColumns<PlanBase>`仍保留Leaf/Unary/Relation等原节点继承形状，实现同一个with_metadata_columns合同。不按DataSourceV2Relation或模板实参硬编码分派。新Project使原生排序兼容证明失效，沿既有copy约束清理该附件，不复用陈旧事实。

### 待办与基础边界

- catalog / native table适配：真实`DataSourceV2Relation.metadata_output()`对SupportsMetadataColumns仍明确拒绝，MetadataColumn→owned Attribute适配尚未完成；完成条件为固定元数据列身份/类型/NULL/冲突及原生读取能力绑定。传播规则不证明V2连接器已能读metadata。
- analysis：默认Resolution仍必须按原完整顺序组装，AddMetadataColumns位于ResolveFieldNameAndPosition之后、DeduplicateRelations之前；当前新增真实组件，不安装可执行占位规则，也不开放缩减默认链。
- plans / backend：本规则只改LP输入及输出，不做数据读取、metadata值生成、Gather或普通算子物化。View、PG入口、完整Task和连接器SQL执行须各自完成并验证后开放。


[聚焦测试](../../modules/query/catalyst/tests/add_metadata_columns_test.cpp)使用不同PlanBase模板实参的描述型metadata source验证通用能力分派；覆盖Project全量metadata追加/qualified-only解除/标签与原快照保留、真实RuleExecutor固定点、丢失注解的ExprId恢复、Filter与Join的输出恢复、已有输入/未解析/analyzed/Hint边界。USING隐藏键场景绑定真实DuckDB Equality，再进入实际AddMetadataColumns和CheckAnalysis检查体，验证补列前missingInput拒绝、补列后合法，并断言两侧无关扫描metadata不被暴露。仅LP与原生表达式绑定证明，不是V2扫描执行；View阻断、更多复杂子查询/重复ExprId组合及物理执行仍未验证。中间Project的构造Origin沿源copy调用上下文，不假定其保留原节点Origin。


<a id="optimizer-framework"></a>
## Optimizer：批次控制、必要规则保护与计划校验

### 显式排除与原默认规则装配

原Operator序列和各默认组已按固定Optimizer.scala装入真实规则主体；ReorderAssociativeOperator、EliminateSerialization、NullPropagation、PushFoldableIntoBranches等不再属于“主体未迁移所以构造即拒绝”的历史缺项。Object Expressions原四规则已在41补齐并装入；Replace Operators七规则及DecimalAggregates的规则主体也已有。计算语义资格、缺失provider和完整入口支持域独立登记，不能据注册或装配称全链可执行。JSON/CSV仍排除于本次源码清单，Rand保留资格门禁。

排除解析及不可排除保护使用同一原合同；在batches装配开始捕获本轮有效排除，线程局部RAII作用域覆盖扩展及递归装配，退出及异常恢复原上下文。Operator前后两轮复用同一规则对象序列，扩展仍位于原尾位置。已显式排除的可选规则可避开其构造；未排除时所需服务错误照常传播。必需降低不因此变为可选，ReplaceExceptWithFilter及其它non-excludable合同保留。缺少普通消费者不能通过排除必要规则规避。

历史“排除七项后46条”和“四组整组unavailable”已不代表当前源码，退出当前覆盖状态。旧测试结果只对应具名旧制品，不认证本次43文件核对后的版本。当前显式Spark读入口已有query-owned OptimizerServices、FinishAnalysis服务和SQLConf供给；正式基本SQL仍有[入口、准入、服务及消费者接缝](#optimizer-basic-sql-closure)，不把它们统称为默认框架未翻译，也不把它们隐藏在旧计数后。

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer.hpp)及[实现](../../modules/query/catalyst/src/optimizer/optimizer.cpp)对应固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Optimizer.scala:49–517` 类主体。已读该范围、`OptimizerRuleExclusionSuite.scala` 全文、`OptimizerSuite.scala:40–110`、`OptimizerStructuralIntegrityCheckerSuite.scala:40–94`、`SparkStringUtils.stringToSeq` 和当前RuleExecutor/LogicalPlanIntegrity调用链。以下区分已移植的控制机制与尚未贯通的输入/执行域；未运行Spark JVM。

| 源合同 | 当前C++ |
|---|---|
| RuleExecutor继承与唯一批次门禁 / 49–74,482–516 | Optimizer继承现有RuleExecutor；batches为final，派生类经default_batches/non_excludable_rules扩展，不能绕过排除保护；fixed point默认100、errorOnExceed=false，保留spark.sql.optimizer.maxIterations键 |
| 查询配置 | Optimizer继承SQLConfHelper，fixedPoint与每次batches排除配置读取当前conf；OptimizerSettings保留query-owned services、显式RuleExecutor设置、日志与DuckDB grouping能力；显式Spark读会话已有SQLConf供给，具体输入域接缝另列；不创建第二个SQLConf或完整性校验器 |
| flattenBatches / 79–89 | 通用辅助函数用 variant 表示 Batch 或 vector<Batch>，只按序展平一层。Optimizer 和 SparkOptimizer 的默认批次直接按源顺序追加，移动本次装配产生的批次列表。两轮 Operator 优化共享规则实例，每次装配重新读取排除配置，所有批次构造成功后才开始执行。 |
| 正确性规则保护 / 286–303 | 源16项完整canonical ruleName保持；请求禁用它们只Warn并保留，不把必要分析收尾、去关联、集合降低等与可选优化一起关闭 |
| 可选规则排除 / 482–516 | comma split、Java trim、忽略空项，所有batch中按完整ruleName过滤；未知名称不报错；实际每次移除Info、移空batch另Info；顺序、策略、未变规则共享身份保留。无有效排除时直接返回派生default_batches，不额外清掉派生空batch |
| Once幂等例外 / 64–69 | PartitionPruning、RewriteSubquery、Extract Python UDFs、Infer Filters四项；仍由RuleExecutor拥有testing幂等行为，FixedPoint(1)不改成Once |
| 完整与轻量校验 / 52–62 | 调用真实LogicalPlanIntegrity.validate_optimized_plan，完整检查resolved、特殊表达式、ExprId、schema、悬空引用、聚合；轻量保留其原作用域。grouping检查消费查询DuckDB能力，不复制类型表 |
| UpdateCTERelationStats / 426–457 | 类内真实规则已接入；调用内StatsMap按定义顺序推进，后续定义和主计划引用消费已计算stats，进入表达式子查询；未知引用保留原stats，Subquery根跳过。map不跨apply保存，statistics/cache仍归已有LP合同 |

C++用纯虚析构表达Scala abstract类，但析构有实际定义；不要求派生类额外发明一个业务方法。CatalogManager保持typed依赖，由需要目录的收尾规则消费。日志回调区分Warn/Info，和RuleExecutor的plan change日志职责分开。UpdateCTERelationStats的StatisticsOptions是查询快照适配，不引入新估算器或运行统计权威。

### 固定默认编排与剩余主干

[default_batches.cpp](../../modules/query/catalyst/src/optimizer/default_batches.cpp)已按固定源码装入完整默认编排结构：29个批次定义、一层flatten、默认空扩展批次过滤、前后operator批次共享同一规则列表与三个原扩展入口。各命名batch helper均非virtual，仅用于原规则构造和原生依赖交接，不增加调用方可替换核心规则的入口。缺失完整组在装配时抛UnsupportedOptimizerPath，RuleExecutor不会先执行部分批次；完整默认链仍不可运行。不能靠排除配置、空操作规则、已移植规则子集或测试的CustomOptimizer冒充完整默认Optimizer。派生替换defaults后的final过滤边界保持上表源行为。

源173–275的永久顺序如下（F=optimizer fixed point，F1=FixedPoint(1)，O=Once）：

```text
Finish Analysis(F1) → Rewrite With expression(F) → Eliminate Distinct(O)
→ Inline CTE(O) → Union(F) → LocalRelation early(F)
→ Pullup Correlated Expressions(O) → Subquery(F1) → Replace Operators(F)
→ Aggregate(F) → Operator Optimization before Inferring Filters(F)
→ Infer Filters(O) → Operator Optimization after Inferring Filters(F)
→ Push extra predicate through join(F) → Clean Up Temporary CTE Info(O)
→ Pre CBO Rules(O) → Early Filter and Projection Push-Down(O)
→ Update CTE Relation Stats(O) → Join Reorder(F1) → Eliminate Sorts(O)
→ Decimal Optimizations(F) → Distinct Aggregate Rewrite(O)
→ Object Expressions Optimization(F) → LocalRelation(F)
→ Optimize One Row Plan(F) → Check Cartesian Products(O) → RewriteSubquery(O)
→ NormalizeFloatingNumbers(O) → ReplaceUpdateFieldsExpression(O)
```

前后两个operator优化批次共享源99–159的同一规则序列与extended_operator_optimization_rules，不合并为一轮；pre_cbo_rules与early_scan_push_down_rules在所有统计依赖批次之前。三个扩展hook保留源默认空集合，这与缺失的核心规则不返回空占位不同。

[OptimizerServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer_services.hpp)只承载查询级原生collaborator和配置快照，不承载调用方替换的RuleList。FinishAnalysis、LocalRelation求值、Cast、DISTINCT聚合绑定沿各自既有native接口；DuckDB适配仍在上层，Catalyst不新增原生执行器依赖。缺少services或必要原生依赖时明确拒绝。Finish Analysis及Join Reorder继续使用FixedPoint(1)，不能换成Once；LocalRelation early/late保留ConvertToLocalRelation→PropagateEmptyRelation→UpdateAttributeNullability。其余已装配组为Rewrite With expression、Eliminate Distinct、Inline CTE、Union、Aggregate、Clean Up Temporary CTE Info、Update CTE Relation Stats、Distinct Aggregate Rewrite、Check Cartesian Products、ReplaceUpdateFieldsExpression。连同后续已补排序、RewriteSubquery、Pullup/Subquery、Infer Filters及Push extra predicate，目前21个非扩展批次可构造；这不表示可绕过其余批次运行默认链。

本批实际补读固定Optimizer.scala:71–275、OptimizerExtendableSuite和OptimizerRuleExclusionSuite：前者只实例化扩展优化器，后者覆盖规则/整批排除与自定义默认链；没有据此声称上游测试断言完整29批顺序。现有聚焦fixture新增真实Aggregate两规则组合、native LocalRelation早期组、crossJoinEnabled配置交接、可构造组名称/策略/规则顺序和缺失组拒绝；完整默认链、生产PG/Task及全部组顺序的运行验收仍未发生。


| 所属模块 / 主干缺口或待办 | 影响与完成条件 |
|---|---|
| optimizer / FinishAnalysis | [固定17步与显式子查询递归](#finish-analysis-pipeline)已接入真实组件；完整默认Optimizer批次与生产入口仍待闭合 |
| optimizer / OptimizeSubqueries | [当前节点域规则](#optimize-subqueries)已迁移349–421的同owner递归、COUNT保护与顶层Sort机制；DPP专属描述及typed跳过分支仍待对应域接入；不得以普通递归遍历替代 |
| optimizer / defaultBatches结构 | 上述29批的源码顺序、策略、共享operator列表及空扩展过滤已落到真实装配函数；多个非扩展批次已有真实规则组构造。完整默认执行仍缺下列组，不以结构已迁移代替默认链可用 |
| optimizer / Pullup与Subquery组 | [原单行子查询/关联MAP提取及两组真实装配](#subquery-preparation)已接，沿同一owner递归并实际消费提取的标量键；默认QueryExecution/生产配置安装与更完整native/类型/生成器组合仍归该节，不能据此称完整默认Optimizer可用 |
| optimizer / Replace Operators组 | 已装配固定源七规则；ReplaceExceptWithFilter的原生残留Filter保护、配置及验证边界见[规则owner](#replace-except-with-filter-qualification)。完整集合SQL/Task准入仍未开放，不由批次装配推导生产能力 |
| optimizer / Operator Optimization及推导组 | 原99–158完整规则组仍缺，前后两个operator批次继续拒绝；[Push extra predicate原两规则固定点](#push-extra-predicate-through-join)已接；[Infer Filters原两规则Once](#infer-filters-from-generate)已实际装配和消费。完整顺序/必要规则仍属主干，非阻塞重载/类型细节留对应owner |
| optimizer / 排序、Decimal、Object、单行组 | EliminateSorts结构及Count资格已迁（见[排序删除](#eliminate-sorts)）；[RemoveRedundantSorts及默认Once排序组](#remove-redundant-sorts)现已接入，完整默认Optimizer仍有其它必要组缺口。[OptimizeOneRowPlan原四分支与单行组](#optimize-one-row-plan)已实现、限定验证已完成；DecimalAggregates、Object四规则仍待按固定源分别移植。Decimal与对象/UDF原生资格属于DuckDB适配，不能自造JVM计算或放行不支持路径；补齐相应规则/资格并验证原组后关闭各项 |
| optimizer / RewriteSubquery与浮点收尾 | LimitPushDown的native batch主干已迁（见[下推合同](#limit-push-down)）；[RemoveRedundantAliases及原七规则Once装配](#remove-redundant-aliases)已迁并有实际消费者；[NormalizeFloatingNumbers原Once及FLOAT/DOUBLE规则](#normalize-floating-numbers)已迁并验证真实Join Task，Window仅native fixture接缝；复杂递归、WindowExec Task、跨分区键资格及正式服务安装仍待完成。原组可构造不证明其它默认组或浮点Join键正确性，不以Gather回避 |
| analysis / Pivot、日期算术等 | 现有Pivot描述仍缺对应Resolution规则/后端能力组合；[BinaryArithmetic日期天数分派](#resolve-binary-arithmetic)已迁，其余日期/interval与Divide分支仍缺；PivotFirst及特殊聚合NULL语义、日期/interval转换由DuckDB适配，未核证路径拒绝。各规则仍按原Resolution顺序接入，不以补全全部函数重载阻塞其他主干模块 |
| validation / 当前证据范围 | 聚焦fixture使用源允许的default_batches扩展，验证配置/校验机制；不能作为默认SQL规划、完整Optimizer或PG/Task运行的证据 |

Operator Optimization的未迁规则（固定源99–158，当前完整include/src中未找到同名Rule类及apply实现；存在性核对不等于已验证其余规则语义）按原顺序登记如下：

```text
OptimizeRand,
ReorderAssociativeOperator,
EliminateSerialization,
UnwrapCastInBinaryComparison,
OptimizeCsvJsonExprs
```

[ReplaceNullWithFalseInPredicate](#replace-null-predicate-qualification)已移植当前永久节点域及已确认资格，本轮31补齐DML/高阶谓词源分支；原生执行资格和完整默认组分开登记。

[PushFoldableIntoBranches候选的右侧求值资格](#push-foldable-into-branches)尚未闭合，补入真实规则反例后测试失败，另待最小适配决定；不因已有类而视为已迁完。

[Like永久节点前置](catalyst-expressions.md#like-family)已实现规划描述，限定native执行已接；[完整LikeSimplification及已核资格反例](#like-simplification-qualification)已按获批资格迁入当前native域；其余域/完整默认组装仍未闭合，剩余待办归该节。

这5项及已迁规则的剩余必要分支归optimizer规则覆盖；影响为完整默认operator组尚不可装配。各项完成条件是对应固定object的机制、native资格和直接场景闭合后，在原位置接入真实规则，而非填入返回原计划的占位。单项内部非阻塞函数/类型分支仍可按其owner明确拒绝并留待办；不以这些细节全部完成作为QueryExecution等下一主干结构迁移的前提。默认生产切换的完整性门禁不因此降低。


[聚焦测试](../../modules/query/catalyst/tests/optimizer_framework_test.cpp)覆盖跨batch排除/必需规则Warn保留/未知与重复名称/自定义不可排除规则、typed flatten、完整与轻量校验、真实BooleanSimplification开关及DuckDB grouping能力交接，CTE定义链/子查询/根跳过/每次map隔离。测试中的TraceRule只验证调度合同，不代表FinishAnalysis或其他缺失核心规则已实现。


<a id="optimize-subqueries"></a>
## Optimizer.OptimizeSubqueries：同一优化器递归与 COUNT 聚合保护

[类内永久接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer.hpp)与[实现](../../modules/query/catalyst/src/optimizer/optimize_subqueries.cpp)对照固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整 `Optimizer.scala:349–421` 对象。已核对 `SQLConf.scala:4047–4054`，COUNT保护配置保留原键中实际拼写 `decorrelateSubqueryPreventConstantHoldingForCountBug.enabled`，默认true；C++由OptimizerSettings查询快照承载。源测试实际读取 `SubquerySuite.scala:2710–2741` 的组合与ORDER BY/LIMIT场景起始，并检索相关suite未找到独立同名规则suite。这里未运行JVM或完整源SQL。

| 源合同 | 当前实现 |
|---|---|
| 349–364,414–420 | 普通SubqueryExpression通过同一个owner的virtual execute递归，传入真实Subquery.from_expression包装，消费返回Subquery.child，再with_new_plan保留表达式其他字段；不创建新Optimizer或重置Analyzer context |
| removeTopLevelSort / 350–359 | 只移除根Sort，或穿过顶层Project链后的Sort；遇到Limit、Aggregate、Filter等其他operator停止，不能把影响LIMIT的内部Sort移掉。普通查询根Sort不属于该规则的处理范围 |
| COUNT guard / 365–383 | 仅Scalar、配置true、may_have_count_bug=true且实际PhysicalOperation抽取到Aggregate时保护。通过aggregate.references投影其child，只对这个输入调用owner.execute，不把受保护聚合送去constant folding；返回必须仍为Subquery且输出arity不变，否则明确internal error |
| ExprId恢复 / 384–404 | 按位置比较优化输入的旧/新ExprId，有变化则以actual名字和old ExprId构造Alias Project；无变化且输入是纯Attribute Project则按源去掉该Project；保留Aggregate自身输出/引用合同 |
| 405–413 | 复用真实PhysicalOperation，重建原projections及按源reduce顺序的And predicates；按源zip比较输出ExprId决定是否保留顶层Project，不另造简化子查询模型 |

原生读取有一处限定适配。Spark 4.0.1 的 OptimizeSubqueries 逐项递归，MergeScalarSubqueries.scala:167–219 在后续批次检查非相关性、确定性和规范化计划。这里在单次 OptimizeSubqueries 调用内、开启 `spark.sql.execution.reuseSubquery` 且无 CTE 作用域时，允许固定来源、无分组的单列标量聚合复用已经成功优化的子树。按规范化哈希分组后仍比较完整规范化计划，过滤谓词按输入位置换回属性编号后还需原树相等，保留可能抛错的计算顺序。相关、含嵌套计划、依赖顺序或不能证明常量表示一致的输入均回退。命中时复制子树，按本次原有别名恢复输出身份，仍通过同一读取校验器检查该项的原始输入和重绑后输出，失败直接传播。该适配不处理跨请求或未展开的 CTE，不替代[物理复用](spark-plan.md#reuse-exchange-and-subquery)的独立资格检查。

同一门禁下，单列 IN 的非相关 ListQuery 可在独立的表中复用逻辑优化结果。输入限固定 DataSourceRelation、直接列投影、过滤、无附加谓词的 Inner Join 和去重 INTERSECT。保留每个 ListQuery 的 ExprId 和输出属性，外层 InSubquery 保留左值和比较绑定。聚合、多列、计算投影、含提示或关联条件等情况独立优化。参照 Spark 4.0.1 `subquery.scala` 的 ListQuery.withNewPlan 和 SubquerySuite 中 SPARK-26078、SPARK-38132 的身份与 NULL 边界。上游逐项递归，本地仅跳过已验证等价的规则计算，失败不会留下跨调用状态。见 [SingleColumnMembershipKeepsEachBinding](../../modules/query/catalyst/tests/optimize_subqueries_test.cpp) 和 [重复 CTE 读取](frontend.md#类型准备中的来源描述复用)。

C++规则借用所属query Optimizer，生命周期不得超过owner；这是Scala类内对象对外层实例的对应，不是可跨查询复用的全局规则。PhysicalOperation使用同一query的CollapseProjectOptions；重建Project保留本项目查询配置，并清除被新孩子/排序改变影响的native排序兼容附件。类型、函数和局部计算仍归DuckDB，本规则不执行COUNT或数据行计算。

### 待办及阻塞

- optimizer / DPP：DynamicPruningSubquery目前没有具体C++描述；接入该表达式域时，先加入源typed跳过分支并验证已经优化的DPP不会重复优化及复用身份不会破坏。不得由当前Scalar/Exists证明DPP完成。
- optimizer / 组合细节：ListQuery/Lateral、复杂非确定性PhysicalOperation屏障、更多原生表达式/Origin组合及完整COUNT空数据SQL仍需补证。保护只消费已有may_have_count_bug标记，详细COUNT bug检测及RewriteCorrelatedScalarSubquery仍按原模块负责。
- optimizer / 真正主干：FinishAnalysis组合已有，完整默认编排尚缺；本规则在源Subquery/FixedPoint(1)批次中先于OptimizeOneRowRelationSubquery。原Subquery/FixedPoint(1)组已按[下节](#subquery-preparation)完整装入OptimizeSubqueries→OptimizeOneRowRelationSubquery；完整默认Optimizer仍因其它必要组拒绝组装，不宣称PG或Task链路已闭合。

[聚焦测试](../../modules/query/catalyst/tests/optimize_subqueries_test.cpp)组合真实Optimizer/RuleExecutor和BooleanSimplification，验证普通及嵌套同owner递归、Scalar/Exists字段保留、根/Project下Sort移除与LIMIT屏障、COUNT保护/配置关闭/无标记、输入ExprId恢复与projections/filter重建、包装丢失/arity改变拒绝及递归异常传播。另有明确的recursive_action夹具模拟优化输入改名/非法结果，只验证框架不变量，不代表执行数据或COUNT结果证明。

测试按每个查询配置构造独立表达式树，保留源节点上的rule-ineffective剪枝缓存合同；恢复Project的断言先检查节点类型，不以空指针崩溃代替错误说明。


<a id="finish-analysis-dependencies"></a>
## FinishAnalysis 前置：非关联 EXISTS 与分组表达式提取

固定底稿为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，本批实际核读：

| 源码与测试 | 采用的合同 |
|---|---|
| `Optimizer.scala:308–344` / `FinishAnalysis` | 核对17条源规则及随后显式递归子查询；本批不组装缩减链 |
| `optimizer/finishAnalysis.scala:66–76` / `RewriteNonCorrelatedExists` | 仅匹配children为空的Exists；保留ExprId/hint，构造IsNotNull(ScalarSubquery(GlobalLimit(LocalLimit(Project(1 AS col)))))；普通遍历不自行进入持有的子查询计划 |
| `optimizer/PullOutGroupingExpressions.scala:48–80` | 仅resolved Aggregate；非foldable且非leaf的分组式按canonicalized结构去重，首见顺序提取；输出递归遇AggregateExpression或foldable即停止；Project保留所有原child输出；新Aggregate采用源默认hint |
| `SubquerySuite.scala:324–364` / SPARK-15832 | EXISTS与NOT EXISTS结果形态及空/非空子查询边界 |
| `sql-tests/inputs/group-by.sql:176–183` / SPARK-34581 | 分组表达式之上的NOT/NULL简化不得改变合法输出 |
| `RewriteWithExpressionSuite.scala:253–295`、`complexTypesSuite.scala:38–63` | 分组提取与输出/聚合参数、后续简化组合；未把这些完整suite声明为已迁移 |

永久实现为 [RewriteNonCorrelatedExists](../../modules/query/catalyst/src/optimizer/rewrite_non_correlated_exists.cpp) 与 [PullOutGroupingExpressions](../../modules/query/catalyst/src/optimizer/pull_out_grouping_expressions.cpp)，归既有optimizer库和Rule接口。源LinkedHashMap以canonicalized键的结构hash/相等及首见顺序vector适配，不用要求确定性的semantic_equals替代。类型、表达式计算仍由DuckDB提供；这两条规则只重写LP，不添加普通算子间的导入、导出或物化。

[聚焦测试](../../modules/query/catalyst/tests/finish_analysis_rules_test.cpp)检查ExprId/hint/Limit形态、关联或joinCond保护、NOT及普通子查询遍历边界、分组去重与首见顺序、聚合递归屏障、输出身份、未resolved跳过、幂等和快照不变。真实NullPropagation/BooleanSimplification、原生max描述及grouping校验参与组合；提取键及改写后的输出表达式交给DuckDB ExpressionExecutor计算NULL/非NULL值。EXISTS的空/单/多行SQL是独立DuckDB语义参照，**不是新LP的执行证明**。尚未验证完整Aggregate/子查询Task lowering或PG入口。

| 所属模块 / 后续项 | 影响与完成条件 |
|---|---|
| optimizer / FinishAnalysis主干 | [17条真实源规则及显式子查询递归](#finish-analysis-pipeline)已组装，源批次为FixedPoint(1)；完整默认Optimizer继续拒绝未完成编排 |
| optimizer/analysis / 其余收尾依赖 | [Pipe边界移除](#eliminate-pipe-operators)已有；[resolved内联表求值](#eval-inline-tables)已有；[ComputeCurrentTime](#compute-current-time)已有；[ReplaceCurrentLike](#replace-current-like)已有；[SpecialDatetimeValues原生适配](#special-datetime-values)已有；[SQL函数包装清理](#eliminate-sql-function-node)及[View清理](#eliminate-view)已有；[Transpose替换](#replace-transpose)已有；[AsOf关联改写](#rewrite-as-of-join)已有；[Collation Join改写](#rewrite-collation-join)已有；Map排序其余源规则按实际节点和DuckDB语义逐项承接；不增加空规则或隐式gather。无对应typed域时不宣称支持 |
| native_planning / 执行边界 | 新LP尚无完整聚合及子查询Task lowering；接入完整DuckDB原生Task计划并验证结果后才关闭，不由本批表达式执行证据替代 |


<a id="eliminate-pipe-operators"></a>
## EliminatePipeOperators：按源遍历消除分析边界

固定Spark 4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读`expressions/pipeOperators.scala:45–61`、`Optimizer.scala:173–179,308–342`，以及[节点owner](catalyst-logical-plan.md#pipe-operator)所列ColumnResolutionHelper、AstBuilder与SQL golden。源规则位于Optimizer首批Finish Analysis的17条收尾链内，使用transformWithPruning(PIPE_OPERATOR, ruleId)，匹配PipeOperator(child)返回child。不能以“end of analysis”注释声称在Analyzer内部已经移除。

[实现](../../modules/query/catalyst/src/expressions/pipe_operators.cpp)采用相同Rule身份、pattern/ruleId剪枝与普通向下遍历。保留源transformDown只访问一次替换根的语义，不另加循环或提前进入持有子查询；后者归FinishAnalysis显式递归。没有新增分布决策、gather、计算或物化。[聚焦测试](../../modules/query/catalyst/tests/pipe_operators_test.cpp)验证正式节点的输出/复制、已分析树的普通改写、跨Project移除、无pattern不改写、相邻包装单次访问及子查询边界；列解析测试验证必需的阻断消费者。

归档全部Scala/SQL/out中未找到直接构造此节点并单独断言elimination的专用Scala测试；已有综合SQL golden（`sql-tests/results/pipe-operators.sql.out:1373–1379`）仅证明上游完整查询结果，不是C++执行证据。FinishAnalysis已有[独立组合](#finish-analysis-pipeline)，PG/Task链路未接通；PipeExpression分析资格仍见节点owner待办。当前测试只证明LP/规则/列解析交接，不证明Pipe SQL执行能力。


<a id="eval-inline-tables"></a>
## EvalInlineTables：原生内联表数据生成

固定底稿 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读源码：`analysis/unresolved.scala:183–195`（ResolvedInlineTable）、`expressions/EvalHelper.scala:25–31`（prepareForEval）、`optimizer/finishAnalysis.scala:79–106`（EvalInlineTables）、`analysis/ResolveInlineTables.scala:29–34`、`util/EvaluateUnresolvedInlineTable.scala:38–129`的前置职责及`Optimizer.scala:308–342`顺序。EvalHelper的真实定义在表达式模块，ResolveInlineTables继承并暴露它。

[ResolvedInlineTable](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolved_inline_table.hpp)保留表达式行、输出属性、LeafNode和INLINE_TABLE_EVAL模式；行与输出参与统一表达式遍历/不可变复制。[EvalHelper](../../modules/query/catalyst/include/lemo/catalyst/expressions/eval_helper.hpp)按源普通pruning transform替换RuntimeReplaceable，本身不做计算或时间固定。[规则](../../modules/query/catalyst/src/optimizer/eval_inline_tables.cpp)按源transformDownWithSubqueriesAndPruning进入普通树与持有子查询，将整个表交给原生求值边界，生成使用原输出属性的非流式LocalRelation。

必要适配集中在[NativeInlineTableEvaluator](../../modules/query/native_planning/src/catalyst_binding/catalyst_inline_table.cpp)：DuckDB compiler/ExpressionExecutor逐单元求值，原生Value直接Append到DataChunk并交现有NativeLocalRelationData/ColumnDataCollection持有，不建立InternalRow复制品、值编码或C++表达式执行器。规划模块只持有既有LocalRelationData句柄。当前必须是已resolved且单元类型已统一的表；损坏行宽/类型在原生边界明确拒绝，不隐式补cast。普通求值错误保留原表达式SQL、table origin和cause，包装为源INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION/42000；C++ bad_alloc、公共Cancelled与DuckDB INTERRUPT/OUT_OF_MEMORY/FATAL透传，未声称全部异常域已运行验证。当前连接由原生数据所有者保活，不承诺跨实例传递该内存句柄。 整图隔离源码已将该实际evaluator作为唯一主GC基，类型适配能力为官方Mixin；唯一连接附件来自同一受控NativePlanningConnection，prepare保留原live context检查，consume仅移动tuple字段。cast走实际NodeFactory，行表达式局部快照只在当前帧消费，返回managed LocalRelationData适配；原生collection继续使用既有受控native backing，不向Task导出GC对象。此迁移尚未构建或运行。

已实际核读`ResolveInlineTablesSuite.scala:39–136`：维度/可求值性检查、未解析跳过、类型统一后1L/2L行序、CURRENT_LIKE延后并在ComputeCurrentTime后相等、时区cast及NULL属性。`sql-tests/results/postgreSQL/boolean.sql.out:712–731`提供求值失败错误类别/SQLSTATE/原表达式参数的golden。上游测试未运行；C++[聚焦测试](../../modules/query/catalyst/tests/eval_inline_tables_test.cpp)以正式规则、原生cast与数据集合比较，覆盖行序/NULL/重复、RuntimeReplaceable与Alias、输出身份、表达式改写形状、持有子查询、空表/零列行、跨原生batch、真实cast失败的cause和后续求值、损坏resolved行宽拒绝。没有用虚拟数据后端代替原生求值。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| analysis / UnresolvedInlineTable、ResolveInlineTables、EvaluateUnresolvedInlineTable | [正式描述、源helper/规则与原生类型适配](#resolve-inline-tables)已有；默认Resolution整链、single-pass Guard/validator的inline分派仍未闭合；[真实当前时间节点及独立时钟规则](#compute-current-time)已有，完整默认批次仍未组合。维度/可求值性/共同类型/early evaluation已有独立验证，不能据此声明完整Analyzer或SQL入口已接通 |
| optimizer / current-time前置与完整FinishAnalysis | [ComputeCurrentTime独立规则](#compute-current-time)已有，采用一次native快照并覆盖子查询；本规则不缓存或自行取时间。[完整17步组合](#finish-analysis-pipeline)已有，默认Optimizer仍待闭合 |
| native_planning / 函数、复杂类型及失败域 | 当前覆盖以既有原生编译器实际支持域为准，缺少函数/绑定明确报错。后续按表达式owner逐项接入并证明类型/NULL/错误一致；未验证路径不作为已支持能力。fatal/中断实际触发专项仍未覆盖 |
| integration / PG与Task | 已接解析后的表达式表到原生 LocalRelation 数据，VALUES 的 PG 入口、Task 派发及恢复仍需完整验证；跨实例数据恢复仍按既有Task输入合同接入 |


<a id="resolve-inline-tables"></a>
## ResolveInlineTables / EvaluateUnresolvedInlineTable

固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读`analysis/unresolved.scala:175–195`、`analysis/ResolveInlineTables.scala:29–34`、`util/EvaluateUnresolvedInlineTable.scala:35–129`、`expressions/EvalHelper.scala:25–31`及`ResolveInlineTablesSuite.scala:39–136`。保留UnresolvedInlineTable(names,rows)正式leaf结构、全单元expressionsResolved、源resolveOperatorsWithPruning(AlwaysProcess,ruleId)、维度→可求值→共同类型/cast→early-eval的顺序。未resolved单元原样保留；不跨analyzed边界。CURRENT_LIKE整表达式跳过可求值性校验，并延后物化，查询时钟属于后续ComputeCurrentTime。

[分析实现](../../modules/query/catalyst/src/analysis/resolve_inline_tables.cpp)保留NUM_COLUMNS_MISMATCH的列宽和从0开始rowIndex、CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE、INCOMPATIBLE_TYPES_IN_INLINE_TABLE及源参数；可求值校验先按EvalHelper和AliasHelper准备，要求foldable并取得原生稳定/常量事实。输出nullable取原列全部表达式，保留类型注解；不在C++执行值计算。无CURRENT_LIKE时与[后期EvalInlineTables](#eval-inline-tables)共用InlineTableEvaluator.eval，原生数据只生成一次并原子返回。

必要适配：Spark的findWiderTypeWithoutStringPromotion与cast由DuckDB 2.0.0原生VALUES绑定合同替代。实际核读固定依赖`planner/binder/tableref/bind_expressionlistref.cpp`的输入宽度、GetExpressionReturnType、按列SQLNULL起点/MaxLogicalType折叠、NormalizeType及AddCastToType，以及`common/types.cpp:1168–1182,1317–1328`。当前[原生适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_inline_table.cpp)通过编译后的ExpressionBinder::GetExpressionReturnType保留字面量资格，以TryGetMaxLogicalType区分明确不兼容和真实绑定失败，不硬编码Spark提升矩阵，也不强制转字符串。DuckDB会按常量值赋予INTEGER_LITERAL资格，小值BIGINT常量可能被Normalize为INTEGER；显式BIGINT Cast仍保留目标类型，这与Spark按Literal声明类型提升存在已知差异。CURRENT_LIKE只取已声明的native类型，不提前求值。前后期复用的接口位于analysis/inline_table_backend.hpp，避免C++ analysis→optimizer反向链接；不是额外规则调度器。

[聚焦测试](../../modules/query/catalyst/tests/resolve_inline_tables_test.cpp)验证Int/显式BigInt cast到原生有序1L/2L、Alias/NULL及输出nullable、未解析不触发、维度参数、已resolved非foldable属性拒绝、analyzed屏障、CURRENT_LIKE延后并交接实际late规则。CurrentLikeFixture只验证该结构分支，不证明ComputeCurrentTime。字符串字面量和不兼容类型与独立DuckDB VALUES SQL对照；旧[late原生测试](../../modules/query/catalyst/tests/eval_inline_tables_test.cpp)继续覆盖共用物化入口。

| 所属模块 / 剩余项 | 影响与完成条件 |
|---|---|
| analysis / 默认Resolution组合 | 规则已有，默认Analyzer完整源批次仍未组装；接入原位置并验证完整批次，不能提供缩水默认链 |
| analysis / Guard与single-pass validator | 两类inline节点已有，单遍resolver分派和rows专项校验仍拒绝；按对应源分支迁入后验证输入/输出身份与错误，不以fixed-point规则通过替代 |
| expressions、optimizer / CURRENT_LIKE | [正式当前时间节点、ResolveTimeZone与ComputeCurrentTime](#compute-current-time)已有，已与真实inline规则组合验证；函数注册/PG映射及默认批次仍待接入，不由native逐单元取时间替代 |
| native_planning / 非阻塞细节 | Decimal scale-reduction原生诊断、其余函数/复杂类型及绑定失败专项未全覆盖；按原生VALUES机制补诊断并验证，缺失编译路径明确拒绝，不以默认转单Task解决 |
| integration / PG与Task | 独立规则和原生数据合同不证明PG VALUES入口、完整优化器或Task运行完成 |


<a id="compute-current-time"></a>
## 查询时钟：ResolveTimeZone 与 ComputeCurrentTime

固定Spark 4.0.1提交`29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读：

| 源文件/类与测试 | 本批合同 |
|---|---|
| `expressions/datetimeExpressions.scala:48–71,114–157,183–257` | [五类当前时间节点及共同trait](catalyst-expressions.md#current-time)、时区resolved与两类pattern |
| `analysis/timeZoneAnalysis.scala:30–46` / ResolveTimeZone | 缺时区设置为查询配置；已有时区不改；ListQuery专属递归；resolveExpressionsWithPruning及表达式独立prepare入口 |
| `optimizer/finishAnalysis.scala:101–129` / ComputeCurrentTime | 源在遍历前抓取一次时钟；Lemo经确认改为首次命中时间节点时抓取，同次apply共享，timestamp/now复用一个Literal；date/local timestamp分别按时区缓存；包含子查询的下行遍历内执行表达式改写 |
| `analysis/resolver/ExpressionResolutionValidator.scala:58–61,93–104,115–118` | binary时区表达式在验证左右子及输入类型后检查timezone；其他时区表达式验证children并检查timezone，不能被generic分支静默接受 |
| `optimizer/ComputeCurrentTimeSuite.scala` 全suite；`analysis/ResolveInlineTablesSuite.scala:100–113` | 读取时间范围/同值、时区/本地时间、跨子查询、不同函数及cache对象复用；CURRENT_LIKE延后并在时钟规则后物化 |

[分析规则](../../modules/query/catalyst/src/analysis/resolve_time_zone.cpp)复用源RuleId与解析边界；[时钟规则](../../modules/query/catalyst/src/optimizer/compute_current_time.cpp)复用源普通优化遍历（不因analyzed跳过）、unknownRuleId和包含子查询的QueryPlan API。每次apply首次命中 CurrentTimestamp/Now、CurrentDate、LocalTimestamp 或 CurrentTimeZone 时才捕获snapshot，同次调用及其子查询共享快照和原有按时区的局部Literal复用；另一次调用若仍有目标则重新捕获。普通计划、已有Literal以及仅含用户/目录类CURRENT_LIKE的计划不调用时钟provider，也不触发其异常或原生事务取时；这明确区别于源在遍历前抓取时间的调用时机，不改变命中后的DuckDB事务时间语义。必需provider仍在规则/FinishAnalysis组装时检查；命中后的空快照、非法值、provider错误和取消沿原路径拒绝/传播，不静默跳过。时间值类型和非NULL在native边界显式核对，不添加执行状态、gather或普通算子物化。

必要原生适配：[NativeCurrentTimeProvider/不可变快照](../../modules/query/native_planning/src/catalyst_binding/catalyst_current_time.cpp)在DuckDB事务内读取MetaTransaction.start_timestamp和当前TimeZone设置；这与固定原生`extension/core_functions/scalar/date/current.cpp`中的GetTransactionTimestamp/CurrentTimestampFunction相同（已实际读取），保留DuckDB显式事务时间语义，而非Spark Instant.now的墙上时钟。Spark的一次快照及替换/缓存机制保持；时钟值由已有DuckDB事务权威提供。显式时区转换调用原生timezone(VARCHAR,TIMESTAMPTZ)，日期再由native Cast从本地TIMESTAMP取得；已核读固定`extension/icu/icu-timezone.cpp`的ICUToNaiveTimestamp及timezone签名。缺少设置/函数或无效时区直接抛错，不回退成本机C++时区、字符串或固定偏移算法。连接由快照保活，调用者须按既有原生绑定合同提供查询拥有的空闲连接；不承诺跨实例传递快照句柄。

[聚焦测试](../../modules/query/catalyst/tests/compute_current_time_test.cpp)检查trait/类型、缺时区resolved与validator拒绝、源ListQuery递归、analyzed屏障、一次capture及timestamp/now Literal共用、按zone缓存对象复用、子查询共用同一Literal；确定的原生TIMESTAMPTZ输入与独立SQL timezone/date结果比较，覆盖45分钟偏移和跨日，未知时区拒绝。正式CurrentTimestamp/Now通过ResolveInlineTables→ComputeCurrentTime→EvalInlineTables生成精确相同的两行native数据；生产provider对照显式事务current_timestamp及native时钟范围。FixedProvider仅固定输入并计数，换算及数据存储仍由真实原生快照/引擎执行，不用它代替真实时钟捕获证据。没有运行上游JVM suites。

| 所属模块 / 后续项 | 影响与完成条件 |
|---|---|
| optimizer / FinishAnalysis组合 | ComputeCurrentTime真实规则已有；[完整17步及显式子查询递归](#finish-analysis-pipeline)已按源顺序组合。默认Optimizer继续拒绝未完成编排 |
| analysis、catalog / 默认批次与函数注册 | ResolveTimeZone及validator已接本typed域；完整默认Resolution、current函数registry/PG映射及真正QueryExecution仍待接入，不从单独规则通过外推 |
| native / 时区与配置域 | IANA时区换算由固定DuckDB ICU能力负责；Java SHORT_IDS/offset别名和跨别名cache identity不宣称等价。需后端规范化/能力扩展后补验证；其余时区、DST边界和设置变更专项未完整覆盖 |
| expressions / 其他CURRENT_LIKE | CurrentBatchTimestamp为流式域未移植；用户/目录类CurrentLike与其替换规则另属既有待办。未支持描述仍拒绝，不让Task临时取时补缺 |
| integration / 正式入口 | 现有证据覆盖规划组件、validator 和原生交接。完整 PG 入口、分布式 Task 运行及恢复仍待验证 |


<a id="replace-current-like"></a>
## ReplaceCurrentLike：目录及用户上下文固化

固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，本批实际核读：`optimizer/finishAnalysis.scala:148–163`、`expressions/misc.scala:207–235,348–355`、`CurrentUserContext.scala:22–29`、`analysis/FunctionRegistry.scala:329,915`，以及CatalogV2Implicits.NamespaceHelper→`sql/api/.../QuotingUtils.scala`的quoted/quoteIfNeeded合同。源规则对普通表达式树按CURRENT_LIKE剪枝，不自行进入持有子查询；namespace.quoted、catalog.name和CurrentUserContext.getCurrentUser分别为本次apply的lazy值，只在对应节点出现时读取，结果转为非NULLString Literal。

[C++规则](../../modules/query/catalyst/src/optimizer/replace_current_like.cpp)复用CatalogManager、普通表达式遍历与unknownRuleId，局部optional缓存表达三份lazy值（包含合法空字符串）；每次apply重新读取。namespace引用既有Identifier格式化，保留点号、空白、反引号的源转义及空namespace，不另写SQL值计算或目录权威。三个[正式节点](catalyst-expressions.md#current-context)已定义；原生Literal经既有DuckDB编译器消费。规则没有gather、Task执行、物化或用户身份解析算法。

必要适配：[CurrentUserContext](../../modules/query/catalyst/include/lemo/catalyst/current_user_context.hpp)保留线程局部当前值和getCurrentUserOrEmpty，增加C++作用域的正常/异常恢复及显式快照传递。Spark没有上下文时回退Utils.getCurrentUserName；本项目PG负责会话身份，因此缺少可信PG上下文时明确拒绝，不从主机环境、DuckDB本机用户名或空身份伪造该值。C++线程池不自动继承Java InheritableThreadLocal，跨线程必须capture并在目标线程安装scope；未安装则拒绝。此处只传递已确定的会话元数据，不承担认证/权限检查；PG到查询作用域的实际producer尚未接通。

上游测试实际核读：`CatalogSuite.scala:39–52`以CURRENT_USER指定table owner并remove（不是本规则直接测试）；`DataFrameFunctionsSuite.scala:6237–6250`验证catalog/database/schema与三类用户函数的SQL/API等价；`ThriftServerWithSparkContextSuite.scala:119–145`断言current_user/user/session_user返回连接会话用户名。全归档Scala测试未发现直接引用ReplaceCurrentLike的专用suite，不能将上述综合测试算成本规则已迁移或已执行。

[C++聚焦测试](../../modules/query/catalyst/tests/replace_current_like_test.cpp)使用真实CatalogManager/Identifier接口及受控session/plugin边界，验证namespace转义/空值、重复节点lazy读取、下一次apply刷新、无引用无元数据访问、用户上下文缺失拒绝、两层会话/异常恢复、显式线程快照与隔离、alias tag、analyzed仍改写、幂等、其他CURRENT_LIKE不动及持有子查询不提前进入。替换后的原生Literal交给实际DuckDB常量求值；用户身份expected来自受控会话输入，不把DuckDB本机用户当作PG身份oracle。

| 所属模块 / 剩余项 | 影响与完成条件 |
|---|---|
| frontend/query-context / PG会话producer | 将可信PG会话身份及catalog/namespace快照安装到整个查询规划作用域，涵盖线程切换与异常恢复；验证真实连接/角色场景后才关闭，不以单元scope代替PG接入 |
| analysis / 函数与literal-function解析 | 正式节点及共享FUNC_ALIAS tag已有，builtin builders、ColumnResolutionHelper literal function分支及PG函数映射尚未接入；按固定源责任补齐，未知路径继续拒绝 |
| optimizer / FinishAnalysis | 当前规则已有；[完整17步及显式子查询递归](#finish-analysis-pipeline)已有。用户上下文必须覆盖整个组合，不让内层递归丢失身份 |
| validation / 证据边界 | 上游JVM suites、完整PG权限/身份集成、Task及恢复未执行；不把metadata替换或字符串求值证据扩大为这些能力 |


<a id="special-datetime-values"></a>
## SpecialDatetimeValues：原生特殊日期/时间常量

固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读`optimizer/finishAnalysis.scala:170–184`、`util/DateTimeUtils.scala:537–627`及`SpecialDatetimeValuesSuite.scala`全文。源规则只在DATE/两类timestamp目标、foldable字符串输入的Cast上求值；NULL或不属于special转换域则保留Cast。普通表达式遍历按CAST剪枝，不自行进入持有子查询。原suite包含epoch及now/today/yesterday/tomorrow，不能把其中相对词测试声明为本项目已经迁移。

[规则](../../modules/query/catalyst/src/optimizer/special_datetime_values.cpp)保留上述前提、unknownRuleId和optional转换合同；target为native DATE、TIMESTAMP、TIMESTAMP_TZ。[具体原生适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_special_datetime.cpp)使用既有compiler求值字符串，以固定DuckDB 2.0.0 `common/types/date.cpp:188–253`和公开Date::TryConvertDate的special标记识别原生支持的记号，最终值仍由原生Cast求值生成；不使用解析出的date代替Cast，也不在规划层实现时钟、时区或日期算术。类型/NULL异常的转换返回会被明确拒绝；绑定、求值和配置异常直接传播，不变成“优化不适用”。

必要语义适配：固定DuckDB的Date parser识别epoch、无穷值等原生特殊值；本批核查src/common/types、function/cast和extension/icu，未找到Spark相对字符串的Cast转换实现。当前保留DuckDB原生Cast/TRY_CAST行为，不复刻DateTimeUtils的JVM算法或额外取时。正常日期字符串保持Cast，普通相对字符串转换失败，TRY_CAST沿原生语义返回NULL。原生子类型/记号的实际接受范围由引擎决定，不能从Date的special标记外推所有timestamp接受同一拼写。

[聚焦测试](../../modules/query/catalyst/tests/special_datetime_values_test.cpp)以真实规则及原生转换器，对比独立DuckDB SQL Cast；包含普通字符串/NULL/非foldable列/非时间目标保护、foldable IF输入、analyzed优化、幂等与子查询边界，并验证相对记号不被编造成值。实际运行结果和本批最终证据单独报告；这里不把测试定义当作已通过。

| 所属模块 / 后续项 | 影响与完成条件 |
|---|---|
| native / Spark相对记号兼容 | today/now/yesterday/tomorrow及附带Java zone的词法属于未支持域；确需支持时先在DuckDB引擎侧扩展/确认原生能力，沿既有native快照、时区和算术实现，再补一致性/NULL/错误验证，不在LP层计算 |
| native / 时间精度与配置域 | 当前rule目标为DATE/TIMESTAMP/TIMESTAMP_TZ；额外精度、collation、设置变化、完整时区别名/语法组合未验证，随原生接口扩展逐项证明 |
| optimizer / FinishAnalysis | 真实规则和原生适配已提供；[完整17步与递归组合](#finish-analysis-pipeline)已有，PG SQL/Task链路未由此接通 |


<a id="eliminate-sql-function-node"></a>
## SQL 函数描述、包装与收尾清理

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读 `catalog/SQLFunction.scala:50–142`、`catalog/UserDefinedFunction.scala:34–80,162–170`、`catalog/RoutineLanguage.scala:23–29`、`analysis/SQLFunctionExpression.scala`、`analysis/SQLFunctionNode.scala`、`optimizer/EliminateSQLFunctionNode.scala` 全文及 `analysis/ValidateSubqueryExpression.scala:96–103,403–405`，并核对 `expressions/subquery.scala:312–374`。

[SQLFunction](../../modules/query/catalyst/include/lemo/catalyst/catalog/sql_function.hpp)保留完整元数据字段，标量 AnnotatedType 与表 PlanSchema 分离，构造时校验函数体存在及返回类型类别。语言为 SQL；创建时间由调用方传入，不在规划器新增时钟。类型及附件复用 DuckDB 语义。`SQLFunctionExpression`、`SQLScalarFunction`、`SQLFunctionNode`、`SQLTableFunction` 对应源正式节点；标量包装只有展开后的 body 是 child，原输入仅用于描述；canonical 清除描述输入，deterministic 取函数声明与 body。SQLFunctionContext 使用线程局部深度及异常安全恢复。TABLE 参数拒绝保留源错误类别、参数及 SQLSTATE 0A000；正式 TABLE 参数节点尚未移植，测试仅覆盖 pattern 保护合同。

[清理规则](../../modules/query/catalyst/src/optimizer/eliminate_sql_function_node.cpp)沿源 transformWithSubqueries 和普通表达式向下遍历，去除已展开包装；残留 SQLFunctionExpression 或 SQLTableFunction 报内部分析错误，不转换成执行节点或隐藏 gather。保留源单次访问替换根的语义。子查询校验器只补上源两处透明容器分支，保留原关联资格约束。包装和清理不执行 UDF、不新增数据物化，也不证明 ACL 已接通。

上游 `DefaultANSIValueSuite.scala:128–133` 直接观察 SQLScalarFunction 的函数属性；`SQLFunctionSuite.scala` 覆盖完整标量/子查询/表函数管线，属于上游行为依据，未执行 JVM suites。归档未找到直接单测本清理规则的 Scala suite。本项目[包装测试](../../modules/query/catalyst/tests/sql_function_wrappers_test.cpp)与[子查询校验测试](../../modules/query/catalyst/tests/validate_subquery_expression_test.cpp)验证本批结构与拒绝合同；不等同 PG 函数解析或 DuckDB UDF 执行。源分组等价关系遍历的白名单不包含 SQLFunctionNode，当前也保留该屏障；无分组关联聚合接受，跨包装证明分组列等价仍拒绝，不泛化为任意包装内 GROUP BY 都已支持。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| catalog / SQLFunction 方法与 companion | 完整字段、函数体两种简化及 companion/目录编码已按[元数据源码包](catalyst-catalog.md#sql-function-catalog)写入；PG ParserInterface/类型 DDL renderer 具体 provider 未安装。显式带 renderer 的编码路径已有，无参数入口仍拒绝缺 adapter；实际目录往返/绑定尚未验证 |
| analysis / SQL 函数解析与权限 | ResolveSQLFunctions、参数默认值/重载、正式 TABLE 参数节点和 PG ACL 尚未接通；合法输入须原生绑定、未支持路径须明确拒绝后才可声明 SQL UDF 入口可用 |
| optimizer / FinishAnalysis | 本清理规则已有；[完整17步收尾及显式子查询递归](#finish-analysis-pipeline)已组装，默认 Optimizer 继续拒绝未完成编排，不安装缩减链 |
| execution / 验证边界 | 本批无 SQL UDF SQL 入口、Task、并发跨线程上下文传播或恢复运行证据；计算仍由 DuckDB 承担 |


<a id="eliminate-view"></a>
## View 描述、作用域屏障与 EliminateView

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：核读 `catalyst/identifiers.scala:28–109`、`catalog/interface.scala:142–148,370–377,423–513,812–832,853–908,1019–1025`、`plans/logical/basicLogicalOperators.scala:795–835`、`analysis/view.scala:32–35` 及 `analysis/ResolveHints.scala:123–130`；视图解析边界另核读 `analysis/Analyzer.scala:1126–1132` 和 `analysis/ViewResolution.scala:24–59`。上游 TableIdentifierParserSuite 的 quoted identifier往返、CatalogSuite 的 owner捕获、SessionCatalogSuite 的视图命名空间测试仅为源码依据，未运行 JVM。另核读 `BucketedWriteSuite.scala:54–86` 和 `CreateTableAsSelectSuite.scala:223–272` 的桶数边界及配置上限断言；这些是write/parser综合入口测试，不是本批C++构造验证。归档全部Scala测试中未找到直接运行EliminateView或构造View断言canonical的专用用例，本批直接断言以源节点方法为依据。

[CatalogTable](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalog_table.hpp)完整保留21字段，构造时显式传入，不在规划层补取 owner 或当前时间。目录 URI 使用 owned文本，适配器负责 URI 解释与校验；不新增目录 I/O。CatalogStorageFormat、BucketSpec、CatalogStatistics、CatalogColumnStat保留源字段；目录统计仍按列名关联、min/max仍为外部字符串，不能用按Attribute身份和native Value的规划统计替代。BigInt/Histogram及PlanSchema复用已有类型。桶数最大值由调用方查询配置传入，保留源构造保护及结构化错误。partition/data schema与捕获SQL config前缀提取采用源行为。

[正式 View 的完整字段、类型比较及规范化合同](catalyst-logical-plan.md#view-logical-plan-definition)归 LP owner；实际 NULL/metadata/字段名与 native 类型事实仍参与比较，缺失与显式默认注释容器的表示差异不作为源 DataType 变化。[EliminateView](../../modules/query/catalyst/src/analysis/eliminate_view.cpp)使用源普通向上遍历，一轮消去相邻View，不主动进入持有子查询；子查询收尾归完整FinishAnalysis。

ResolveHints同步正式View作用域屏障。AddMetadataColumns没有新增View专属规则，沿用源节点metadata_output屏障；不承诺伪造/预绑定隐藏属性都被泛化拦截。ResolveRelations 已按[ViewResolution 生命周期](catalyst-catalog.md#view-resolution)消费目录返回的 View，预先输入树中的未解析 View 仍在底向上遍历前明确拒绝；single-pass Resolver/Guard/Validator 已按[原模块](catalyst-catalog.md#single-pass-view-resolver)接续 View 路径，生产与 native 配置资格仍未闭合。没有通用递归后静默宣称解析完成。

[聚焦测试](../../modules/query/catalyst/tests/view_contract_test.cpp)覆盖描述保真、构造保护、canonical反例、hint/metadata屏障、移除和拒绝合同，运行结果单独报告；不证明PG CREATE VIEW、目录持久化、权限或Task执行可用。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| catalog / 元信息方法与持久化 | 21字段及直接描述类型已有；MetadataMapSupport展示/JSON、CatalogTable属性companion及视图JSON引用/命名空间/SchemaMode读取尚未完整移植；保持唯一目录权威，按源完整错误合同及真实目录往返补齐 |
| catalog / 目录统计转换 | CatalogColumnStat::to_plan_stat/to_map及CatalogStatistics::to_plan_stats当前明确拒绝；需用DuckDB绑定外部min/max字符串，按源version和开关映射Attribute及size，验证未知/禁用统计不传播rowCount，不在规划层计算SQL值 |
| analysis / 完整ViewResolution | fixed-point context/SQLConf/depth/恢复后 eager checkAnalysis 已按[ViewResolution](catalyst-catalog.md#view-resolution)写入并接同一 Analyzer；single-pass ViewResolver/Guard/Validator 已按[原模块](catalyst-catalog.md#single-pass-view-resolver)写入，生产 View 构造/per-view native 配置资格仍未闭合，预先输入未解析 View 仍拒绝 |
| catalog / 默认值与标识符接入 | owner/创建时间当前由调用方显式提供；LookupCatalog.AsTableIdentifier仍明确未支持，后续按源补正式提取与PG目录调用，不以新TableIdentifier类型冒称入口已接通 |
| optimizer / 完整FinishAnalysis | View真实清理组件已有；[完整17条源规则及显式子查询递归](#finish-analysis-pipeline)已组装，默认Optimizer继续明确拒绝；不新增隐式gather或普通算子物化 |


<a id="replace-transpose"></a>
## Transpose：完成结果描述与 LocalRelation 替换

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `plans/logical/basicLogicalOperators.scala:1425–1441`、`optimizer/finishAnalysis.scala:187–192`。Transpose只有output和已经完成的数据，属于LeafNode，带TRANSPOSE pattern，不再拥有输入计划或转置计算。ReplaceTranspose采用普通向下transform，只将其替换为相同output/data的LocalRelation，子查询处理归完整FinishAnalysis。

[正式节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/transpose.hpp)完整保留两字段，数据复用已有不可变LocalRelationData及DuckDB原生列集合；无C++逐值数据模型、扫描、计算或转置实现。和源一样，Transpose不新增maxRows承诺。默认data为空；native collection比较保留有序值、NULL及重复，形状hash冲突仍须调用真实native equality。输出作为正式表达式字段参与树改写，data保持共享不变。

[替换规则](../../modules/query/catalyst/src/optimizer/replace_transpose.cpp)保留源canonical ruleName、普通遍历及不主动进入持有子查询的边界，直接共享属性和数据handle，不导出/导入或重新物化。LocalRelation已有的输出已解析、native schema宽度/类型及行数域校验在替换时执行，非法描述明确拒绝，不生成隐式gather或回退。

实际核读 `sql/core/src/test/scala/org/apache/spark/sql/DataFrameTransposeSuite.scala:32–78`：包含默认/指定index、最小公共类型、按index升序生成列名；属于上游完整DataFrame操作测试，不是本批规则测试或本项目执行证据。本项目[聚焦测试](../../modules/query/catalyst/tests/replace_transpose_test.cpp)以DuckDB生成已完成数据验证节点/替换共享、NULL/重复/顺序、零列行数、空表、不可变属性重写、普通与子查询遍历边界及错误透传。没有把已有结果描述等同完整transpose算法。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| analysis/backend / transpose producer | UnresolvedTranspose、ResolveTranspose、index资格/排序/动态输出schema及原生转置计算尚未接通；不得在规划层复制上游InternalRow计算/collect。后续须核对固定源生产链、由DuckDB承担计算并证明必要数据边界，再开放相应输入/API |
| optimizer / 完整FinishAnalysis | ReplaceTranspose真实组件已有；[17条源规则及显式子查询递归](#finish-analysis-pipeline)已组装，默认Optimizer继续拒绝未完成编排 |
| verification / 范围边界 | 上游JVM、DataFrame API、PG SQL、分布式transpose producer及Task恢复未运行；仅已有native集合到LP的交接得到本批证据 |


<a id="finish-analysis-remaining-semantics"></a>
## FinishAnalysis 剩余规则：源码依赖与原生语义适配

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的17步收尾中，两条InsertMapSort规则的源改写结构及后端接口已接入，正式MapSort/MapFromArrays节点及限定域原生provider已接入；[AsOf真实改写及原生适配](#rewrite-as-of-join)和[Collation Join改写](#rewrite-collation-join)已有组件，[完整收尾组合](#finish-analysis-pipeline)已有，完整默认Optimizer仍未组装。以下是实际源码/测试核对及必要适配，不是这些规则已经实现的声明；默认Optimizer继续明确拒绝完整编排未完成路径。

| 模块 / 固定源类与位置 | 已核读测试与关键合同 | 当前缺口与最小移植边界 |
|---|---|---|
| optimizer / `InsertMapSortExpression.scala:38–159`：两条InsertMapSort规则及递归helper | `CollectionExpressionsSuite.scala:683–703`验证MapSort的int/bool/string/array/struct键；`DataFrameAggregateSuite.scala:2244–2290`验证不同键值排列的Map合并；`DataFrameSuite.scala:431–457`分区数断言是`<= max`，不是恰好分区数。grouping规则先Project计算规范化键，再改Aggregate及输出引用；repartition规则保持分区节点并改表达式；递归覆盖Map value/Struct/Array及NULL结构 | 两条源规则/递归helper已接入[结构合同](#insert-map-sort)，MapSort/MapFromArrays正式表达式及限定域原生provider已有[合同](catalyst-expressions.md#map-sort-native)。后端决定是否需要规范化；不能因类型可绑定而直接套用Spark Map等价类 |
| optimizer / `RewriteAsOfJoin.scala:50–89`，LP `basicLogicalOperators.scala:2098–2207`，aggregate `MaxByAndMinBy.scala` | `RewriteAsOfJoinSuite.scala:29–54`实际比较Filter+global Aggregate(MinBy(struct(right),distance))+correlated ScalarSubquery+Project结构。另有condition/tolerance/exact/direction用例；源名为left outer的87–112行实际使用Inner，不能当LeftOuter分支覆盖 | AsOfJoin完整描述/factory、源关联改写及native arg_min_null适配已有[合同](#rewrite-as-of-join)；完整decorrelation与默认编排未闭合。保留DuckDB NULL/tie语义，不以native ASOF算子替代源关联改写 |
| analysis / `RewriteCollationJoin.scala:35–99`，`CollationKey.scala:26–47`，`UnsafeRowUtils.scala:207–211` | `CollationSuite.scala:1785–1815`用UTF8_LCASE证明规则不能被排除：aa匹配AA和aa，断言HashJoin存在、SortMergeJoin不存在，附近注释与实际断言有差异。规则只改Join condition中的属性Equality，递归struct/array并保留NULL及equality类型；binary-stable依据完整类型树，不只看名字为空 | CollationKey正式节点、binary-stable判断、源Join改写与DuckDB键准备适配已有[组件合同](#rewrite-collation-join)。DuckDB已登记collation和PushCollation是语义权威；不引入Spark JVM比较引擎，不把native binder可用等同Spark全部collationId已映射。复杂collation组合尚未逐项核读/验证 |

### 已确认的 MAP 语义差异

实际核读固定 DuckDB 2.0.0 的 `modules/foundation/common/src/types.cpp:112–114`（MAP物理表示为LIST）、`modules/foundation/common/src/vector_operations/comparison_operators.cpp:621–705,764–765`（逐位置比较）、`modules/foundation/common/src/vector_operations/vector_hash.cpp:135`起（逐列表元素合并hash）以及 `extension/core_functions/scalar/map/map.cpp` 的键值列表构造。当前 `modules/engine/duckdb/src/grouping.cpp::native_grouping_type_supported`仅做比较绑定与零行hash资格检查，不证明与Spark Map的排列无关相等性一致。

[原生语义测试](../../modules/query/native_planning/tests/semantic_test.cpp)现有scope增加了真实固定引擎比较：`map([1,2],[10,20])`与`map([2,1],[20,10])`在DuckDB SQL及本项目原生比较绑定中不相等；包含一个重复输入时GROUP BY有2组、总行数3。普通Map的prepare_native_grouping_key保留原值且不需要另取代表值。测试还验证Map内NULL value的比较；实际运行证据单独报告，不覆盖所有嵌套/collation/浮点组合或分布式Shuffle。

必要适配方向由已确定的DuckDB类型语义权威约束：保留Spark的分组/分区键准备职责和源模块结构，但不能在顺序敏感的native Map上盲目插入排序，否则会把上述两个不相等的键合并。后续规则实现须显式消费后端相等性/键准备合同；需要规范化时由DuckDB原生计划承担，已证明无需规范化的域保留native键。这里没有更换分组、Shuffle或状态权威，也不授权在C++层排序数据或造另一套比较/hash。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| optimizer/native / 两条Map规则语义适配 | 源改写结构/helper、正式节点、限定域原生provider已接入；真实native后端验证整数Map保持原键，未知域拒绝。[完整FinishAnalysis组合](#finish-analysis-pipeline)已接线；扩大类型域需相应比较/hash及恢复证明 |
| native / Map扩展验证域 | NaN/正负零、collation及alias/extension域仍待资格证明；显式排序仅非alias整数key/value。原生Map构造错误与显式排序跨实例恢复已有聚焦场景，不能泛化为所有嵌套类型组合。随真正消费接口补聚焦证明，不以补齐全部组合阻塞其他主干模块 |
| optimizer/analysis / 其余收尾主干 | AsOfJoin/MinBy和CollationKey/Join改写已有独立组件；两条Map规则已有结构组件及限定域原生provider；[完整FinishAnalysis](#finish-analysis-pipeline)已按固定17步及显式子查询递归组装，不安装缩减链 |


<a id="insert-map-sort"></a>
## Map 分组与重分区：源改写结构和后端语义边界

[InsertMapSortExpression及两条规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/insert_map_sort_expression.hpp)对应固定Spark `optimizer/InsertMapSortExpression.scala:38–159`。grouping保留普通树预检查、canonical键去重、`_groupingmapsort`投影、顶层输出名称恢复、嵌套引用替换、Aggregate hint及`transformUpWithNewOutput`父引用映射；同一普通树中已有适用分组时，其余Aggregate仍按源路径增加投影。repartition保留普通up/pruning、canonical键共享、child及分区数/advisory/options，不产生Gather或更改单task要求。held子查询由完整FinishAnalysis单独递归，规则不越界进入。

递归helper保留Map value经MapKeys/MapValues与MapFromArrays重建、Struct字段名/位置和整体NULL保护、数组的lexical lambda。query-owned `MapSortBackend`对整个AnnotatedType判定规范化需求，负责构造原生绑定表达式，LP不持有该服务。顺序敏感域返回原表达式，未知域抛错；这与Spark统一unordered Map域的差异受DuckDB类型语义约束。真实NativeMapSortBackend已接入：仅接受非alias整数叶子与Map/List/Array/Struct/Tuple组合域，核对native comparison直接槽位及grouping原键/hash资格后返回无需排序。其余域明确拒绝，不把类型可绑定等同语义已证明。

[聚焦测试](../../modules/query/catalyst/tests/insert_map_sort_expression_test.cpp)中的SourceUnorderedPolicyFixture/OrderedPolicyFixture只验证实际生产规则的结构行为；SortMarker/FromArraysMarker是测试替身，不是正式表达式或native compute。源码测试依据为Catalyst CollectionExpressionsSuite:683–703、核心DataFrameAggregateSuite:2244–2290及`sql/core` DataFrameSuite:431–457。当前不声明完整规则执行链已闭合。

非阻塞细节仍归上表Map扩展域待办：复杂键的原生排序、alias/extension/collation、NaN/正负零、重复键策略和恢复。固定ARRAY若需要规范化则明确拒绝，避免现有ArrayTransform把其变成LIST；完成条件为DuckDB原生保型转换和NULL/长度验证，不阻塞规则接口。无需规范化的ARRAY仍保留原对象。正式节点及限定域nativeprovider已提供，完整FinishAnalysis依赖已按[组合合同](#finish-analysis-pipeline)接线，基础阻塞转为完整默认Optimizer与QueryExecution入口；复杂类型排序与扩展资格留作非阻塞待办。固定Optimizer.scala:174的Finish Analysis是`FixedPoint(1)`，并非Once；不得为适配本地幂等性检查改写源批次策略。


<a id="rewrite-as-of-join"></a>
## AsOfJoin：正式 factory、关联改写与原生 MinBy

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `plans/logical/basicLogicalOperators.scala:2098–2207`、`optimizer/RewriteAsOfJoin.scala:50–89`、`expressions/aggregate/MaxByAndMinBy.scala:30–92,135–146`。消费者核读 `analysis/CheckAnalysis.scala:573–590,864–873`、`DeduplicateRelations.scala:33–51`；ResolveReferences的通用多child冲突门禁已经适用，不新造专属分支。

[正式节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/as_of_join.hpp)保留left/right/asOfCondition/condition/joinType/orderExpression/toleranceAssertion全部7字段及表达式遍历身份，只接受Inner/LeftOuter；右输出nullable、重复输出身份及条件Boolean门禁与源对应。factory完整保留三direction、exact匹配开关、tolerance上下边界及distance表达式结构，类型/算术/默认值经query-owned后端构造服务取得，不在C++层计算距离。该服务只属于规则/绑定生命周期，LP不保存连接、求值器、状态或回调。

[NativeAsOfJoinBackend](../../modules/query/native_planning/src/catalyst_binding/catalyst_as_of_join.cpp)沿既有DuckDB算术和比较绑定；prepare先绑定所有比较，再由DuckDB折叠foldable toleranceAssertion为Boolean Literal。AsOfJoin.resolved只读取这个native常量事实，不复制Scala eval；尚未native绑定的非Literal断言不宣称resolved。当前默认tolerance值支持已解析numeric，interval等默认值显式拒绝并列后续，未要求补完全部类型后才能推进主干。

[RewriteAsOfJoin](../../modules/query/catalyst/src/optimizer/rewrite_as_of_join.cpp)保留源transformUpWithNewOutput：左输出引用包装OuterReference，右Filter后global Aggregate(MinBy(struct(right),distance))，左Project加入ScalarSubquery；Inner保留IsNotNull过滤，LeftOuter不加；末Project解包右字段并映射父计划引用。没有改成DuckDB native ASOF join，没有插入gather或独立本地物化。源规则在已分析计划之后运行，当前组件明确拒绝未准备输入。

MinBy计算适配沿已有NativeAggregateFunction/Definition/导出state及恢复通路，绑定固定DuckDB 2.0.0 `arg_min_null`两参数，保留第0参数的完整类型及附件；不在C++复制Scala DeclarativeAggregate更新/合并buffer。实际核读 `extension/core_functions/aggregate/distributive/arg_min_max.cpp:115–202,283–373,403–427,942–945`、`minmax_n_helpers.hpp:293–313`：NULL value可胜出，NULL ordering被忽略，空/all NULL ordering返回NULL。tie沿DuckDB保留已有state，Spark相等分支取另一方；保留已确定的native语义，不承诺相同行序tie逐值相同。新增二参结果策略不放宽既有Max/First的单参约束。

CheckAnalysis同步optional condition非Boolean的源INTERNAL_ERROR、容差不可fold/负值的`AS_OF_JOIN`错误与42604，以及重复输出的INTERNAL_ERROR；复用既有native constant evaluator，不吞计算错误。DeduplicateRelations同步源第二阶段仅更新右计划，保留childrenResolved/noMissingInput保护和全部表达式字段。

已核读上游 `RewriteAsOfJoinSuite.scala:29–54`及condition/tolerance/direction/exact用例、`AnalysisErrorSuite.scala:998–1015`、`DataFrameAsOfJoinSuite.scala:102–124`，以及DuckDB `test_arg_min_max_null.test:13–35,82–95`、`arg_min_max_export_state.test:36–45,59–79`。本项目[AsOf合同测试](../../modules/query/catalyst/tests/as_of_join_test.cpp)包含factory端点、真实分析保护/去重及关联结构；[原生聚合测试](../../modules/engine/duckdb/tests/native_aggregate_function_test.cpp)覆盖MinBy二参、NULL/empty/struct/tie与state恢复/merge。运行结果单独报告；结构改写及本地聚合证据不能等同完整关联SQL/Task链路。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| native / 默认容差类型域 | numeric默认值由DuckDB Numeric创建；interval、日期/时间特殊距离、更多精度/collation及复杂默认值未完整支持，当前明确拒绝不能生成隐式单点或C++算术。按源factory和原生类型补齐相应绑定、错误和边界后开放 |
| analysis / 默认接线 | 比较绑定、容差折叠及CheckAnalysis消费者已有独立交接；完整默认Analyzer及PG AsOf入口尚未接线，不能在未分析输入上直接执行改写 |
| optimizer / 完整去关联与收尾 | 源关联改写真实组件已有；完整decorrelation未完成；17条FinishAnalysis已有[独立组合](#finish-analysis-pipeline)。不能将已有组件或NativeMinBy本地状态恢复写成分布式AsOf完成 |
| verification / 未覆盖域 | 上游 JVM、PG/分布式 ASOF 结果及 Task 故障恢复未获运行验证。全类型家族和完整suite未验证的组合继续按所属模块登记 |


<a id="rewrite-collation-join"></a>
## CollationKey 与 RewriteCollationJoin

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `expressions/CollationKey.scala:26–47`、`analysis/RewriteCollationJoin.scala:35–99`、`util/UnsafeRowUtils.scala:200–211`。源规则普通向下遍历，只改Join condition里左右都是AttributeReference的EqualTo/EqualNullSafe；string变CollationKey，struct/array递归，nullable struct保留整体NULL。没有主动进入持有子查询，也不改输出或hint。上游 `CollationSuite.scala:1785–1815`核对真实匹配结果及HashJoin断言，未运行JVM。

[正式CollationKey](../../modules/query/catalyst/include/lemo/catalyst/expressions/collation_key.hpp)保留unary/string输入与BLOB输出，绑定持有不可变native定义；类型/附件改变后必须重绑。[规则](../../modules/query/catalyst/src/analysis/rewrite_collation_join.cpp)保留源资格、递归结构、lambda和NULL保护。改变比较孩子后，沿既有native比较绑定重建事实，不沿用原字符串类型的陈旧绑定。新增native表达式编译分支只替换完整child到slot zero，不做逐值计算或物化。

[Native适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_collation.cpp)使用固定DuckDB 2.0.0 `src/planner/collation_binding.cpp:18–69,113–123,215–241`的PushCollation，按当前查询的实际类型和default_collation判断是否binary-stable，不能将空collation名字永久当作binary。先尊重`collation_binding.cpp:215–241`的alias容器边界：aliased STRUCT/TUPLE/LIST/ARRAY/MAP及其嵌套尚无专属callback适配，明确拒绝；不能越过alias下探叶子或重建无alias容器改变原生相等性。其余类型树中每个VARCHAR叶子按原生准备是否保持direct reference判断。binary/c/posix由原生决定跳过；未知名字、非法组合保持原生错误，不创建Spark collationId映射或另一套排序规则权威。

PushCollation结果为VARCHAR时，通过system.main.encode生成BLOB；固定源码 `extension/core_functions/scalar/blob/encode.cpp:10–14,107–110`仅原生Reinterpret且保留NULL mask，不使用会解释转义字节的VARCHAR→BLOB cast。结果已是BLOB（例如 `extension/icu/icu_extension.cpp:143–170,211–220` 的ICU collator）直接保留；其它返回类型明确拒绝。准备程序须确定且传播NULL，未知native non-NULL保持性使nullable事实保守为true，不冒充源CollationFactory必不返回NULL的证明。

绑定冻结原生程序、输入完整类型和事实；恢复前按当前环境重新准备并核对快照，default_collation/目录函数等实际键程序改变时要求重绑，不静默恢复旧语义。query-owned后端只构造表达式；LP没有连接或evaluator。计算、NULL和字节生成仍为DuckDB原生。

实际核读DuckDB `test_collate_case_insensitive.test:28–39` 的nocase join结果、`test_combined_collation.test:5–24`、`test_default_collations.test:5–22`、`test_unsupported_collations.test:5–9,23–25,43–46`。没有内建rtrim collation，不能由rtrim函数存在推导已登记对应collation；也不承诺Spark UTF8_LCASE/UNICODE_CI/RTRIM名称全家族兼容。

[聚焦测试](../../modules/query/catalyst/tests/rewrite_collation_join_test.cpp)按实际可用原生collation验证key与SQL比较/匹配结果、EqualNullSafe、结构/数组NULL、default与explicit binary、未知域拒绝、producer销毁后恢复及环境变更。ICU分支只有实际登记且运行才构成证据，报告时单独说明；不能从源码返回BLOB扩大为已执行该路径。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| native / 非binary稳定的额外类型 | aliased容器、collated MAP、未知positional tuple元数据或其他未承接类型明确拒绝，不按源Spark map不支持的注释直接外推native支持；补原生类型相等性/哈希键合同与递归改写验证后开放 |
| native / 函数及collation覆盖 | 非NULL保持性未证明时保守nullable；ICU部署/注册、任意用户collation、更多复合/非法UTF8/NaN等组合以及跨Task恢复不由本批一般性证明。原生不支持的Spark名称继续明确拒绝，不能伪装排序规则映射完成 |
| optimizer / 完整FinishAnalysis | 真实CollationKey及Join改写已有；两条Map规则与[完整17步及显式子查询递归](#finish-analysis-pipeline)已有组件组合，默认Optimizer仍明确拒绝未完成编排 |
| verification / 执行边界 | 本批LP与native表达式/比较交接不等同完整物理HashJoin、PG SQL或Task恢复；上游JVM未运行。既有原生SQL Join仅是独立参考计算，不是新分布式链已经接通 |


<a id="finish-analysis-pipeline"></a>
## FinishAnalysis：固定17步与显式子查询递归

固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `Optimizer.scala:308–343` 的完整组合，以及174行的 `Batch("Finish Analysis", FixedPoint(1), FinishAnalysis)`。C++ [Optimizer::FinishAnalysis](../../modules/query/catalyst/include/lemo/catalyst/optimizer/finish_analysis.hpp)和[实现](../../modules/query/catalyst/src/optimizer/finish_analysis.cpp)依次构造真实 EliminateResolvedHint、EliminateSubqueryAliases、EliminatePipeOperators、EliminateView、EliminateSQLFunctionNode、ReplaceExpressions、RewriteNonCorrelatedExists、PullOutGroupingExpressions、InsertMapSortInGroupingExpressions、InsertMapSortInRepartitionExpressions、ComputeCurrentTime、ReplaceCurrentLike、SpecialDatetimeValues、RewriteAsOfJoin、EvalInlineTables、ReplaceTranspose、RewriteCollationJoin；不接受可替换的RuleList，不用空规则占位。

全部规则先按源fold应用，再对普通计划树中PLAN_EXPRESSION剪枝遍历：对每个真实SubqueryExpression调用Subquery.from_expression，用同一完整组合递归处理包装计划，保留Subquery边界并将child写回原表达式。表达式本身的ExprId、outer_attrs、join条件及hint沿原with_new_plan合同保留。前序规则引入的新ScalarSubquery也由该路径处理，不把所有独立规则擅自改成跨held计划遍历。

必要适配集中在FinishAnalysisServices：query-owned Map/时间/日期转换/AsOf/inline-table/collation后端及HintErrorHandler；目录来自所属Optimizer的CatalogManager。构造前要求全部服务和目录可用，缺失即拒绝。HintErrorHandler显式共享持有到引用它的规则销毁后，pull_hints_into_subqueries配置传给真实规则；无原生连接、求值器或handler进入LP。各组件仍保留已登记的DuckDB类型域拒绝和PG身份边界。

[组合测试](../../modules/query/catalyst/tests/finish_analysis_pipeline_test.cpp)验证实际native协作者与多个真实规则之间的交接；组件内部的复杂类型、AsOf/collation计算与失败域继续复用各owner的聚焦证据，不要求本批重跑全部相邻组件。这里闭合的是独立FinishAnalysis组合及其FixedPoint(1)消费，尚未接入完整默认Optimizer/QueryExecution/生产PG入口，不把一次独立批次当作完整优化器迁移完成。

后续主干：按固定Optimizer原批次组装其余真实规则及必要/可排除机制，接入QueryExecution长期阶段；非阻塞函数/复杂类型分支仍归各组件已有待办。不得因已存在FinishAnalysis而将默认Optimizer改成只运行该批次的缩减实现。


<a id="rewrite-with-expression"></a>
## RewriteWithExpression：公共表达式降低与条件求值边界

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `optimizer/RewriteWithExpression.scala:41–201`全文及 `expressions/With.scala`；Optimizer.scala:174–177要求该批次位于FinishAnalysis之后，因为ReplaceExpressions可能产生With。SQLConf.scala:3886–3895的useCommonExprIdForAlias默认true照搬为规则配置，不引入另一套表达式成本模型。

[规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/rewrite_with_expression.hpp)采用原普通/held子查询up遍历和pattern剪枝，通过PhysicalAggregation分开Aggregate计算与最终结果Project，保留aggregate resultId及输出属性。单算子中统计重复CommonExpressionRef：廉价或只引用一次的定义内联；其余按references选择能够独立计算的输入侧，在原child上增加Project并共享同ID的Alias。算子继承child新增列时，再投影回原output；这些Project属于Task内逻辑计算，不增加Gather、物化或新Task边界。

嵌套With按源分轮处理，消费者应使用固定点批次，不能把单次apply声称为全部嵌套已消除。条件表达式只对alwaysEvaluatedInputs做可提取改写，其余分支内联以避免提前执行未选中分支。条件内联沿用一般With的当前作用域命中保护：固定源码条件分支直接查表会拒绝内层引用外层的合法表达式，C++仅替换当前ID，外层引用留给所属With处理。canonicalized的定义/引用不作为执行计划重写；testing模式保留重复ID对应定义的semanticEquals检查。源测试依据：RewriteWithExpressionSuite.scala:53–159的廉价/重复/嵌套/外层作用域，161–250的Filter/Join及条件，253–400的Aggregate相关场景；本项目测试不等同整个Spark套件已迁移。

### 必要适配及现有待办

| 所属模块 / 未支持域 | 影响及完成条件 |
|---|---|
| optimizer/native / 重复非确定定义无法放到单一child Project | 固定源码131–138明确标注跨Join输入内联可能改变非确定表达式结果。当前明确拒绝该未支持路径；若特殊表达式不能放入Project，也不重复内联非确定定义。完成条件是在DuckDB完整Task原生计划中提供一次求值的合法位置，并验证跨输入/NULL/错误及求值次数；不能以复制原生调用或新增C++求值层替代 |
| optimizer/native / 条件分支重复非确定定义 | 按当前With展开定义依赖后的替换次数判定；重复非确定定义明确拒绝，避免改变值，也不提到总会执行的Project。两个互斥分支各自单次使用同一ID可以内联，不以全算子合计次数误拒；循环定义明确拒绝。完成条件为原生分支局部一次求值及未选中分支不执行证明；确定性分支按源内联 |
| optimizer / 完整默认批次 | 独立节点与规则已有，组合测试采用固定点；完整默认Optimizer/QueryExecution与生产入口仍待组装，不能用FinishAnalysis+本规则的测试批次替代完整Optimizer |

验证范围以[聚焦测试](../../modules/query/catalyst/tests/rewrite_with_expression_test.cpp)及实际报告为准；涉及聚合、窗口、复杂类型和本地函数的额外分支不因名称相同而被批量放行。源行为不保证本项目尚未验证的完整Task执行/性能收益。


<a id="aggregate-normalization"></a>
## 聚合规范化：DISTINCT、常量及重复分组键

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `Optimizer.scala:526–551` 的EliminateDistinct、2512–2526的RemoveLiteralFromGroupExpressions、2568–2579的RemoveRepetitionFromGroupExpressions。源默认批次分别是181行Eliminate Distinct(Once)与221–223行Aggregate(fixedPoint)；三个真实规则分别提供[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_distinct.hpp)、[常量分组键接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_literal_from_group_expressions.hpp)及[重复分组键接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_repetition_from_group_expressions.hpp)，尚不代表完整默认Optimizer已接通。

EliminateDistinct保留普通计划树的AGGREGATE剪枝与算子内AGGREGATE_EXPRESSION剪枝。聚合对重复值不敏感时移除DISTINCT；否则仅当child的已知distinct key是聚合非foldable参数ExpressionSet的子集时移除。保留原function、mode、filter、resultId及外层Alias/输出身份，不进入held子查询计划。propagate_distinct_keys关闭或没有证明时保留DISTINCT，不能根据行数猜测唯一性；原distinct-key缓存的首次配置合同不变。

必要计算语义适配：Spark通过Max/Min/BitAnd/BitOr/CollectSet/First/Last具体类识别重复值敏感性，本项目不按原生函数显示名匹配。AggregateFunction/NativeAggregateDefinition提供默认false的duplicate_agnostic事实；真实NativeAggregateFunction仅在绑定仍匹配时暴露冻结的DuckDB `AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT`。固定DuckDB2.0.0的`modules/query/optimizer/src/rule/distinct_aggregate_optimizer.cpp:14–25`以相同事实去除DISTINCT；`src/function/aggregate/distributive/minmax.cpp:409`及first_last_any.cpp:485/510设置该事实。原有native快照和same_facts已覆盖distinct_dependency，恢复验证不引入第二份权威。未知定义保留DISTINCT，是可选消除不适用，不改变数据执行或引入Gather。

RemoveLiteralFromGroupExpressions保留所有非foldable分组键；如果原本有分组键但全部foldable，必须留下原生INTEGER 0，保留空输入时分组聚合不产生行的语义（SPARK-17114），不能改为全局聚合。原本无分组键的全局聚合不改。RemoveRepetitionFromGroupExpressions复用ExpressionSet的semantic/canonical去重和原表达式顺序，非确定性分组表达式不合并。两规则均保留Aggregate输出、child及hint，不增加Task边界或在C++层计算数据。

源码测试依据为EliminateDistinctSuite.scala:28–92（原聚合函数与非root、distinctKeys subset/非subset/未知）及AggregateOptimizeSuite.scala:28–81（原固定点批次中的常量、全常量、别名常量与重复分组）；未移植该套件后续OuterJoin规则。对应[聚焦测试](../../modules/query/catalyst/tests/aggregate_cleanup_test.cpp)使用真实native聚合事实，完整Task/PG/分布式聚合不由LP改写证明。

| 所属模块 / 待办 | 影响及完成条件 |
|---|---|
| native / 其余聚合函数族 | 只消费已绑定函数的原生事实，不为Spark同名族批量补齐计算；未知或未绑定定义保持DISTINCT。新增绑定时核对函数/类型/NULL/重复值及恢复，必要时扩展DuckDB，不能按名称放行 |
| optimizer / 完整默认编排 | 三条规则及独立批次组合已有组件；完整默认Optimizer、Analyzer/QueryExecution与生产Task交接仍待接线。不能将测试Aggregate批次替代整个Optimizer |


<a id="local-relation-optimizer"></a>
## LocalRelation 优化与属性可空性传播

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读 `Optimizer.scala:2258–2281` 的ConvertToLocalRelation、`analysis/UpdateAttributeNullability.scala:25–55`全文及默认LocalRelation early/late批次198–203、252–257。源ConvertToLocalRelationSuite.scala:40–109覆盖Project、Filter及SPARK-27798投影复用不能覆盖原输入；nullable规则注释的SPARK-13484/13801标签未在固定归档测试中找到，不声称已搬迁原同名suite。

[ConvertToLocalRelation](../../modules/query/catalyst/include/lemo/catalyst/optimizer/convert_to_local_relation.hpp)保留普通down遍历及LOCAL_RELATION/ruleId剪枝，只折叠Project(LocalRelation)、Filter(LocalRelation)及Limit(IntegerLiteral,LocalRelation)。源hasUnevaluableExpr仍排除除AttributeReference以外的Unevaluable，普通held子查询不进入。输出属性、原行顺序、重复、NULL及is_streaming描述保持。优化期只试算一致且非易变的原生投影。DuckDB 执行错误 `INVALID_INPUT`、`OUT_OF_RANGE` 或 `CONVERSION` 使该次试算放弃物化，原 Project 留到执行阶段，临时批次随试算丢弃。投影绑定、严格投影求值、Filter 和 Limit 的错误沿各自调用路径传播。

LocalRelationEvaluator是plans层的query-owned语义接口，真实[NativeLocalRelationEvaluator](../../modules/query/native_planning/include/lemo/native_planning/catalyst_local_relation.hpp)归既有native适配库。只处理已持有的LocalRelation原生集合，不收集分布式Relation或Shuffle输入。DuckDB ExpressionExecutor完成批量投影及BOOLEAN/NULL过滤，Native Slice完成Limit前缀，Native Copy和ColumnDataCollection拥有数据；没有GetValue逐行桥接、C++表达式计算或行codec。实际核读固定DuckDB PhysicalProjection::Execute、PhysicalFilter::ExecuteInternal和DataChunk::Copy/Slice；它们是相同原生批次计算职责的依据，不是声明已迁移完整Task物理执行器。

借用扫描批次仅在回调内有效，求值输入和结果采用原生Copy后才跨回调保留，避免输出复用改写原数据。零列投影保留行数；DuckDB执行器不接受空expressionlist，因此仅传递原生chunk基数而不执行值计算。native for_each_chunk新增可选row_limit以在覆盖前缀后停止扫描；最后一个借用batch仍可能超过前缀，由Limit原生Slice裁剪。旧无上限扫描行为不变，0前缀不扫描。这里只物化优化器LocalRelation结果，普通Task内算子间不会因此强制物化。

[UpdateAttributeNullability](../../modules/query/catalyst/include/lemo/catalyst/analysis/update_attribute_nullability.hpp)属于analysis模块，保留源resolveOperatorsUpWithPruning及analyzed/未解析/叶节点跳过，childrenResolved时按完整ExprId汇总child输出，冲突nullable取OR，再仅改当前表达式中的匹配Attribute。类型、附件、ExprId不改，非匹配属性和held计划边界保留；不将旧非空证明传播到outer join的可空输出。原AnalysisHelper跳过analyzed的合同继续生效，完整Analyzer/QueryExecution仍负责正确的阶段状态管理。

[聚焦测试](../../modules/query/catalyst/tests/local_relation_optimizer_test.cpp)以真实NativeLocalRelationData及DuckDB求值检查组合；原生错误、空/零列、批次所有权和nullable元数据边界按场景验收。当前仍未接入完整默认Analyzer/Optimizer/QueryExecution或生产Task，不从局部结果推断全链路、跨实例数据传输或性能收益。

| 所属模块 / 后续 | 影响与完成条件 |
|---|---|
| native / 额外函数与类型域 | 计算资格沿已有Catalyst→DuckDB编译接口；未移植表达式明确拒绝，Unevaluable源路径保留原计划。额外函数/类型的绑定及原生语义证明按各owner补齐，不阻塞LocalRelation永久接口 |
| optimizer / early和late批次接线 | 三个真实组件（含既有PropagateEmptyRelation）可供原批次组装；完整默认Optimizer仍未安装，不用局部测试批次冒充完整默认链 |
| execution/frontend / Task及PG | 仍需正式LP适配、完整Task计划与默认阶段交接；LocalRelation的原生本地集合不替代跨进程Task输入协议或结果/表写入合同 |


<a id="set-operation-lowering"></a>
## 集合运算与批量 Deduplicate 必要降低

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核读 Optimizer.scala:2299–2505、ReplaceOperatorSuite.scala:43–57/156–170/197–231/269–298，以及 generators.scala:288–312；SetOperationSuite.scala:237–286 对应 ALL 计划。五条[真实规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/replace_operators.hpp)保留源普通计划遍历、剪枝及输出身份；Deduplicate 使用 transformUpWithNewOutput，将非 key 列变为原生 First(ignore_nulls=false)，重复属性复用同一 Alias，空 key 保留常量分组以维持空输入语义，streaming 不改写。

全图迁移同一424项首次运行中ReplaceOperators报empty planning borrow。源码核对确认Deduplicate.keys按值返回，原any_of及groups构造分别取两个临时keys的begin/end，区间寿命无效。重新实读固定Spark Optimizer.scala的ReplaceDeduplicateWithAggregate（2132–2155行）及ReplaceOperatorSuite的batch/空key/streaming/重复非key属性场景（179–210、246–273行）：源case绑定同一keys，再用于key ExprId和nonemptyKeys。C++最小修正缓存同一keys快照用于两处区间，保非key Alias复用、常量空分组和父映射，不改算法/状态权威；原完整直接夹具全部保留。此修正尚未重跑，不能仅以静态根因核对将本次运行失败关闭。


DISTINCT Intersect/Except 降低为 NULL-safe LeftSemi/LeftAnti Join 外包 Distinct，后续沿既有 ReplaceDistinctWithAggregate 继续降低。输入必须已分析、类型对齐及属性去重；不以单 Task/Gather 绕过类型或身份错误。ALL 按原 Union、计数 Aggregate、正数 Filter、ReplicateRows Generate、最终 Project 组合；Intersect ALL 的中间列保持 original output ++ min_count。这里没有强制物化或 Task 切分。

plans 层 SetOperationBackend 由查询绑定 First/Sum/Count、比较和复制次数转换，结果 LP 不持有连接。DuckDB SUM(BIGINT) 返回 HUGEINT，EXCEPT ALL 用该类型执行正数过滤，再用原生受检 Cast 投影 BIGINT 乘数交给 ReplicateRows。超过 BIGINT 范围的正计数由 DuckDB 报溢出。ALL 键沿现有原生直接分组资格校验，包含类型、排序规则和代表值约束。

[ReplicateRows](../../modules/query/catalyst/include/lemo/catalyst/expressions/replicate_rows.hpp)保留 Generator children/elementSchema/复制结构，输出 colN 默认可空，沿原类型及附件。ALL 专用物理准备、窄 RDD 和原生流式 range Task 已按[消费者接续](#optimizer-basic-sql-closure)接入。双 Worker 夹具的 JOIN → EXCEPT ALL、GROUP BY → INTERSECT ALL 已核对完整行袋和分区计划。计算、内存及 spill 归 DuckDB。

[聚焦测试](../../modules/query/catalyst/tests/replace_operators_test.cpp)检查结构、原生绑定、输出身份、父表达式映射、空/NULL/重复、未知域拒绝及未执行边界。原生 SQL 公式与原生 ALL 的对照只证明公式，不是本项目 LP/Task 或分布式运行证据。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| execution/native / ReplicateRows | 受检转换单测覆盖 BIGINT 上界与正溢出，双 Worker 组合用例覆盖重复与 NULL。空输入专项、取消和 spill 仍需运行验证。 |
| native / ALL 额外 key 域 | 现有原生直接分组资格以外的域明确拒绝。扩展需验证原生分组相等性、代表值、输出及类型附件一致。 |
| optimizer / ReplaceExceptWithFilter | [完整规则及残留Filter资格保护](#replace-except-with-filter-qualification)已接入原七规则批次；一般AntiJoin降低保留。限定测试与完整SQL/Task边界分别记录，不以反例夹具当生产验收 |
| optimizer/frontend / 默认编排及输入解析 | B01–B04默认源码接缝见[收口owner](#optimizer-basic-sql-closure)，运行验收仍未完成；类型对齐失败明确拒绝，不隐式Gather |


<a id="cte-predicate-column-pushdown"></a>
## CTE 定义谓词下推、裁列及临时信息清理

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `optimizer/PushdownPredicatesAndPruneColumnsForCTEDef.scala:33–175` 已核读全文；真实[两条规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/pushdown_predicates_and_prune_columns_for_cte_def.hpp)沿原计划机制移植。默认源 Optimizer.scala:158 将 pushdown 放入 operatorOptimizationRuleSet，供 before/after Inferring Filters 两个固定点批次消费；224–225 的 cleanup Once 在其后、Pre CBO 之前。当前提供独立可组合部件，完整默认批次未装配，不以聚焦测试 LocalBatch 替代生产 Optimizer。

Gather 逐定义先访问 child，再登记定义和本级 precedence，最后访问 WithCTE 主体。实际源匹配 PhysicalOperation（原注释提 ScanOperation，不能据此换机制）；沿既有 alias/非确定性屏障，按引用输出位置映射到定义属性，并以 semanticEquals 恢复属性。一个引用内谓词 AND，多个引用 OR；任一引用无合格谓词则记录 TRUE sentinel，禁止收窄共享定义。谓词含子查询时排除引用不存在或 precedence 大于等于当前定义的 CTE；外部属性同样禁止下推。裁列需求仍收集原全部 project/predicate references，不能因谓词不能下推而丢列。

Prune 按去重 outputSet 大小判定严格子集，避免 SPARK-44934 重复 exprId 输出误裁；定义 Project 与引用输出使用同一 AttributeSet.to_seq 顺序及源 output.indexOf 结构相等位置。不裁列时原样保留引用列顺序；裁列重建引用保留 id/resolved/streaming/stats/recursive。未知引用、宽度不匹配等分析前置错误明确传播，不回退单 Task。

每个定义临时保存原始 child 和上次谓词。当新谓词存在时，从首次原始计划重建 Filter/Project，不能在每轮叠加 Filter；同谓词收敛。Pushdown 使用 transformWithSubqueries，收集 PhysicalOperation 时使用 subqueriesAll；cleanup 按源仅普通 transformWithPruning(CTE)，由 OptimizeSubqueries 的独立阶段处理子查询，不能扩大成任意时刻全面清理。源 pushdown 三参数新建定义会采用 underSubquery=false 默认，cleanup 的 copy 保留原标记，C++ 保持该区别。

真实相关上游测试为 `sql/core/src/test/scala/org/apache/spark/sql/CTEInlineSuite.scala:285–385`（共享 CTE 谓词/裁列与组合谓词）、651–681（重复 exprId）、463–490（禁用 InlineCTE 的定义顺序）。归档 sql/ Scala 测试中未找到直接引用两规则名的独立 suite；不能声称同名 suite 已移植。[本地聚焦测试](../../modules/query/catalyst/tests/cte_pushdown_test.cpp)补充固定点、原始计划重建、前向/同级子查询引用、TRUE sentinel、零列、非确定性屏障和清理边界合同，实际比较由原生 binder 提供描述；fixture 非确定表达式仅提供规划事实，没有 C++ 求值。未执行 Spark JVM、PG、完整 Task 或 exchange reuse，源测试中的运行结果和复用次数不构成本项目验证。

本批沿既有 optimizer/plans/expressions 接口实现，不新增数据计算、Shuffle、物化或执行阶段。临时 map 仅规则调用内存在，不能成为共享 CTE 的执行状态权威。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| optimizer / 默认批次交接 | 两个 operator optimization 固定点及 cleanup 后继位置尚待完整默认编排；需与 OptimizeSubqueries、InlineCTE 和 UpdateCTERelationStats 在完整 QueryExecution 中验证，不将局部批次视为整链完成 |
| execution / CTE 引用复用 | 原 Repartition/Exchange reuse、Stage/Task 输入域及恢复仍按各自原模块推进；当前仅 LP 下推裁列，不能宣称共享 CTE 执行或跨 Worker 复用已完成 |
| native / 非确定函数及复杂表达式 | 本规则复用既有表达式事实与源 PhysicalOperation，未新增函数族；尚未绑定/编译的表达式继续由原 owner 明确拒绝，接入完整 Task 时验证真实调用次数、NULL 与错误边界 |


<a id="domain-join-lowering"></a>
## DomainJoin 永久节点与原还原机制

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核读 basicLogicalOperators.scala:2016–2033 及 DecorrelateInnerQuery.scala:214–461。[DomainJoin](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/domain_join.hpp)保持 domainAttrs/child/joinType/condition 四字段、Inner/LeftOuter 限制、producedAttributes 以及域属性在前的 output；LeftOuter 只扩大 child 的 NULL 性，保留类型附件、metadata、qualifier 和完整 ExprId。节点归 plans，不增加普通计算或运行阶段。

[DecorrelateInnerQuery](../../modules/query/catalyst/include/lemo/catalyst/optimizer/decorrelate_inner_query.hpp)扩充源 deduplicate、集合/semi-anti 域条件重映射及 rewriteDomainJoins 接口。[实现](../../modules/query/catalyst/src/optimizer/rewrite_domain_joins.cpp)按原机制从 NULL-safe 条件建立 domain-to-outer 映射，IsNull 恢复为同类型 NULL；用外层表达式分组并以原域属性 ExprId 重建 Alias，再构造源 Join（OneRowRelation 特例仅保留 Aggregate）。Inner 域 child 含另一 DomainJoin 明确拒绝；LeftOuter 必须有条件，并替换域属性后递归还原 child，保留 COUNT 空输入修复所需结构和最终外连接条件。

Union/Intersect/Except 按位置只重映射域条件左侧，右侧外层表达式不动；集合运算被降低为 semi/anti 后，按 NULL-safe Join 等值条件增加传递域条件。decorrelateSetOps 开关沿源 SQLConf 默认 true。生成的比较通过 query-owned CorrelationComparisonBinder 重新取得 DuckDB 绑定，接口校验操作族、输入身份和有效原生绑定，不存连接或自行计算值；deduplicate 按完整 ExprId 为冲突输出共享新 Alias，并同步改写条件。

该实现在既有 analysis 库与 canPullUpOverAgg 共同消费；没有向 analysis 引入 optimizer 库反向依赖。原生 binder 由调用者提供，Task 的计算和内存仍归 DuckDB。未知/不完整域条件、非法嵌套、缺失或不一致绑定明确拒绝，不以 Gather、重复执行子查询或旧全局规划器代替。

源码测试对应 DecorrelateInnerQuerySuite.scala:114–128（重复属性）、154–191（聚合下域）、234–289（投影中的外引用）、315–467（集合运算）及502–579（关联外连接）；这些原案例主要验证完整 apply 的生成结构，不是独立 rewriteDomainJoins 执行套件。[本地聚焦测试](../../modules/query/catalyst/tests/domain_join_test.cpp)补充永久节点、原还原算法及真实原生比较绑定合同。没有运行 Spark JVM suite、完整递归去关联、PG、完整 Task 或分布式执行，不把这些局部结构断言当成相关 SQL 已支持。

| 所属模块 / 待办 | 影响及完成条件 |
|---|---|
| optimizer/analysis / DecorrelateInnerQuery.apply 交接 | [原递归入口](#decorrelate-inner-query-apply)已有组件，生成/还原交接由聚焦合同验证；原生 ROW_NUMBER 提供者及完整必要消费者仍待补齐，不能以简单相关过滤替代完整机制 |
| optimizer / 必要消费者与默认批次 | [Pullup/Lateral](#pullup-lateral-consumers)、[Scalar](#rewrite-correlated-scalar-subquery)及[Predicate Rule](#rewrite-predicate-subquery)已有；nullable IN 资格、默认 QueryExecution 和 LEFT_SINGLE 实际错误边界仍待闭合，不将独立 LP 部件视为 SQL 已验收 |
| native/execution / 实际执行证据 | 此批只构造原 LP，不提供逐值 C++ 求值；完整 Task 接入后验证真实 NULL/空输入、重复外层行、标量多行错误及取消/恢复，不以局部绑定或结构检查宣称执行完成 |


<a id="decorrelate-inner-query-apply"></a>
## DecorrelateInnerQuery.apply：原递归去关联及空输入语义

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 DecorrelateInnerQuery.scala:127–234/464–1113 全文已核读；源辅助与[前批 DomainJoin 还原](#domain-join-lowering)共享同一对象。[apply 实现](../../modules/query/catalyst/src/optimizer/decorrelate_inner_query_apply.cpp)从 BooleanSimplification 开始，递归生成 DomainJoin、返回 outer-to-inner map 和 join conditions；最终以 outerPlan.inputSet 而非 outputSet 去重，并 stripOuterReferences。它是独立规划部件，完整默认 Optimizer/QueryExecution 尚未安装。

Filter 保留聚合与 underSetOp 限制：普通路径可提升所有相关谓词，聚合只提升 canPullUpOverAgg 证明安全的谓词，集合路径禁止按单支等值条件替代全部分支的域。Project 保持原 NamedExpression 身份并补输出 join key；Aggregate 保留 hint，必要域键同时补入 grouping 和输出。Window 自身含外引用明确拒绝，补齐 child 的域输出与 partition。Distinct 使用 aggregated=true。非相关子树只有父层仍需外引用时才引入新域，不能收集到单 Task。

Join 的原配置 decorrelateJoinPredicate 默认 true；非 Inner 清空等价替换及可提升 equality 列表，完整保留 ON。Inner 的 correlated 条件替换后仍在 ON，同时按源将 equalityCond 加入外层条件；两侧都有域时增加 NULL-safe 匹配，保留原 join type/hint。Union/Intersect/Except 为各 child 统一追加所需域列位置，返回首支条件/map；原 decorrelateUnionOrSetOpUnderLimit 默认 true。Generate 仅 requiredChildOutput 为空时替换 generator 外引用，递归按源省略 underSetOp 参数；普通 UnaryNode 不得自身持有外引用。这些源细节由固定代码而非注释猜测决定。

Limit/Offset 保留按域 ROW_NUMBER 的 Window/Filter/Project 机制和原 partition 来源。Limit 剥离 Sort/Offset 后递归；独立 Offset 按源递归原 input，保留其 Sort。没有 partition 时沿普通 Limit/Offset，并为 Limit 保留已剥离的非零 Offset；有 partition 时缺少原生 row_number 描述或 offset+limit 原生 Add 即明确拒绝，绝不改成全局 Limit 或 Gather。query-owned row_number factory 必须保持请求的 partition、ordering 以及 ROWS UNBOUNDED PRECEDING TO CURRENT ROW，返回整数非空窗口函数描述；这不是已实现的原生 ROW_NUMBER 提供者。

COUNT 空输入修复按原 marker/LeftOuter DomainJoin/If 默认值机制执行，不硬编码 COUNT 返回值。[RewriteCorrelatedScalarSubquery 的共享 helper](../../modules/query/catalyst/include/lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp)按 subquery.scala:715–777 移植 evalAggregateOnZeroTups：原生 AggregateFunction.defaultResult 或 typed NULL 替换 AggregateExpression，AttributeReference/其直接 Alias 替 typed NULL，Literal Alias 保留原值（SPARK-43156）；其余表达式只在 trimAliases 后 foldable 时交给 DuckDB ConstantEvaluator。支持 count+常量 等真实原生求值；不可折叠表达式保留，缺失服务、类型不匹配和原生错误明确传播，NULL 保留嵌套类型附件。该类现已与[完整 Scalar Rule](#rewrite-correlated-scalar-subquery)共用实现，保持单一空输入语义权威。 去关联重建上层 Project 时，按子计划的实际 ExprId 传播变宽的可空性，保留引用类型和字段身份，再进入递归 OptimizeSubqueries 的原生检查。

DecorrelateInnerQueryServices 只承载源配置和原生语义服务，结果 LP 不保存连接/执行状态。新增两实现与既有 helper 同属 analysis 库，避免 CheckAnalysis 与 optimizer 链接环；类型/函数计算、ROW_NUMBER、算术及聚合默认值仍由 DuckDB 负责，没有 C++ 数据求值或临时表物化。

源码测试依据为 DecorrelateInnerQuerySuite.scala:81–315、315–467、483–646、648–741；本次实际阅读对应等值/非等值聚合、Project、Join、集合、Window 和 Limit 用例及 subquery.scala 空输入 helper。[本地聚焦测试](../../modules/query/catalyst/tests/decorrelate_apply_test.cpp)检查真实 native 比较、Count 默认值及 count+3 常量求值、COUNT 生成域→原域还原的组合、父属性冲突、两侧 Join/集合域完整性及拒绝路径。RowNumberMetadataFixture 仅用于验证 Window/上下界的原结构，不能执行；没有原生 ROW_NUMBER、PG、完整 Task、JVM suite 或分布式 SQL 验证。

| 所属模块 / 待办 | 影响及完成条件 |
|---|---|
| native / ROW_NUMBER 提供者 | 相关 Limit/Offset 原结构已有，但默认缺服务时明确拒绝。完成条件为 DuckDB 原生窗口函数描述/快照/恢复及完整 Task 兑现 partition/order/frame，验证空输入、重复外层值、NULL、offset+limit、排序及取消；不能用测试 metadata fixture 开放 SQL |
| optimizer / RewriteCorrelatedScalarSubquery 及必要消费者 | [Scalar](#rewrite-correlated-scalar-subquery)、[Pullup/Lateral](#pullup-lateral-consumers)及[Predicate](#rewrite-predicate-subquery)已有部件；原生资格、LEFT_SINGLE 端到端多行错误及默认批次尚未闭合 |
| native / 其他函数与复杂域 | 现有事实与 evaluator 能力域外明确拒绝；后续绑定的默认值、类型附件、不可折叠/错误传播需由原生证据证明，不为每个重载阻塞下一模块 |
| execution/frontend / 正式查询入口 | 当前为 LP 变换与原生局部绑定/常量证据；相关 SQL 接受、Task 计算、Stage/Exchange 及恢复尚未验收，不能由结构测试推导已可执行 |


<a id="pullup-lateral-consumers"></a>
## PullupCorrelatedPredicates 与 RewriteLateralSubquery 消费者

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 optimizer/subquery.scala:462–687、851–883、1085–1093 已逐支核读。[PullupCorrelatedPredicates](../../modules/query/catalyst/include/lemo/catalyst/optimizer/pullup_correlated_predicates.hpp)与[RewriteLateralSubquery](../../modules/query/catalyst/include/lemo/catalyst/optimizer/rewrite_lateral_subquery.hpp)提供真实 Rule，消费既有递归去关联和 DomainJoin 还原；没有安装缩减的默认 Optimizer。

Pullup 沿源 ordinary transformUpWithPruning(PLAN_EXPRESSION)，只改写 outerAttrs 非空的 ScalarSubquery/Exists/ListQuery/LateralSubquery，保留 exprId、hint、outerAttrs；新 joinCond 为空时保存旧条件，不能在重入时丢掉已经提升的谓词。ListQuery 保留 decorrelate 前 numCols，额外域列不会变成 IN 值列；旧legacy nullability实例字段已移除，沿当前InSubquery copy规则保持或失效重建原生绑定资格。LateralJoin 若右计划域列改变整体 output，外补 Project 原 output，不能将域列泄漏给上层。

当前query-owned options只保留inner-query decorrelation=true、scalarUseSingleJoin=true和predicate-subquery-in-join=true。Scalar/Exists/IN/Lateral统一使用当前去关联入口。显式关闭inner-query decorrelation时仍使用pullOutCorrelatedPredicates，其职责是受限的合法谓词提取回退：先 BooleanSimplification，再以结构 LogicalPlan 为键记录谓词，纯相关 Filter 记录 child，混合 Filter 记录新 local Filter；Project/聚合补齐该子树关联谓词引用，按 outer.inputSet 去重后 stripOuterReferences。谓词提取回退遇到 Limit 且 predicateMap 非空明确拒绝，不以全局 Limit 或 Gather 接受。

本项目不再提供`spark.sql.legacy.scalarSubqueryCountBugBehavior`、`spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled`和`spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled`三个历史错误行为选择。其native配置读取、Options/受管字段、Analyzer的Exists/IN专属门禁、Predicate的domain绕过及Scalar的强制错误修复分支一并删除。SQLConf通用字符串存储不变，这些键无生产消费者；不把保留字符串当有效配置。其他独立legacy行为未由本项退出。

本次重新核读固定Spark提交的optimizer/subquery.scala中Pullup的COUNT层级判定和constructLeftJoins，以及DecorrelateInnerQuery.scala的marker/LeftOuter DomainJoin修复；参考SubquerySuite.scala的SPARK-15370空输入/Project/Filter/HAVING及SPARK-43098分组COUNT，和scalar-subquery-count-bug.sql的decorrelateInnerQuery开/关双配置。保留当前COUNT语义、幂等注解和普通优化关闭路径，有意删除上游历史错误行为选择；DuckDB继续拥有默认值和常量计算，无新增阶段、传输或恢复协议。未运行上游JVM。

Scalar 的 COUNT 处理保留顶层与下层 Aggregate 区别，原 mayHaveCountBug/needSingleJoin 已有值时不重算；C++ 显式分支避免 optional.value_or 提前执行备用 cardinality proof。原计划 maxRows≤1 或合法聚合分组等价证明才免除 LEFT_SINGLE 标志；不是按典型数据量猜测。共享 splitSubquery 仅剥 Project/SubqueryAlias，识别紧邻 Aggregate 的 HAVING、直接 Aggregate 或其余至多一行计划；未知形状明确拒绝，不泛化穿透所有 UnaryNode。它和空输入 helper 属于[完整 Scalar Rule](#rewrite-correlated-scalar-subquery)的共享机制，不另建第二套标量形状或默认值模型。

RewriteLateralSubquery 沿源 ordinary LATERAL_JOIN up 遍历，先以 left/subplan/joinCond 调用原 rewriteDomainJoins；再将原 Lateral condition 与 joinCond 按源次序合并 AND，保留 join type，使用 JoinHint(None,subHint)。输出裁剪由 Pullup 的 Project 负责。此连续链已经产生普通 Join/Aggregate LP，不因此宣称 Task 或 SQL 生产入口可运行。

实际源码测试：PullupCorrelatedPredicatesSuite.scala:29–111（resolved及 IN/Exists/Scalar/Lateral 重入）；该 suite 的114–174为尚未迁移命令族组合，不声称覆盖。无同名 RewriteLateralSubquerySuite；核读 SubqueryHintPropagationSuite.scala:211–219 的 rightHint lateral 案例及 DataFrameSubquerySuite.scala:397–507 的投影/等值/非等值/嵌套等运行案例，后者仅作为源行为依据，没有运行 JVM。对应[本地测试](../../modules/query/catalyst/tests/pullup_subqueries_test.cpp)验证四类表达式身份/幂等、真实 native IN resolved、标量 COUNT/LEFT_SINGLE 标志、旧路径/配置关闭、Split/HAVING，以及 Pullup→递归去关联→域还原→Lateral 普通 Join 的真实组件交接。UnknownRows 只提供分析后基数未知的规划事实，含禁止重求证明的断言，不生成或计算数据。

| 所属模块 / 待办 | 影响及完成条件 |
|---|---|
| optimizer / Scalar 与 Predicate 完整 rewrite | [Scalar](#rewrite-correlated-scalar-subquery)和[Predicate](#rewrite-predicate-subquery)原机制已有独立部件；Predicate 的值 NULL 资格与冲突分支、完整执行及默认编排仍待闭合 |
| native/execution / 缺省语义服务与完整 Task | 相关 Limit/Offset 缺 ROW_NUMBER 提供者时继续明确拒绝；当前 LP 交接不证明实际窗口、标量多行错误、Join hint 执行、分布式或恢复。沿各原生/Task owner 闭合，不用测试 metadata fixture 放行 |
| analysis/frontend / 命令族及正式编排 | 消费既有 SupportsSubquery marker，不新增 DELETE/UPDATE/MERGE 命令族。现有 CreateVariable 的描述不代表命令执行；完整 Analyzer/Optimizer/QueryExecution、PG 错误映射与命令执行验收继续归原 owner |


<a id="rewrite-correlated-scalar-subquery"></a>
## RewriteCorrelatedScalarSubquery：完整标量规则与 COUNT/HAVING

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 optimizer/subquery.scala:693–1080 已全文核读。[正式 Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp)现为可构造的最终类，要求 query-owned 原生 ConstantEvaluator，保留原 deduplicate、splitSubquery 和空输入 helper 的单一实现。[规则主体](../../modules/query/catalyst/src/optimizer/rewrite_correlated_scalar_subquery.cpp)沿源 transformUpWithNewOutput，在 Project/Filter/Aggregate 中提取相关 ScalarSubquery，替为右侧首值列的可空属性；无关 ScalarSubquery 不在本规则降低，held 子计划由 OptimizeSubqueries 所属阶段负责。

每个已提取子查询按源顺序：以当前 child 还原域→求空输入结果→考虑重复结果复用→构造 Join/修复。needSingleJoin=Some(true) 才用 LeftSingle，否则 LeftOuter；subHint 仅放右侧。以完整原属性结构相等判断当前 child 是否已持有相同 scalar 结果，不能只按显示名或 ExprId 猜测。mayHaveCountBug=false 时跳过额外修复，但保留此前空输入求值顺序；testing 模式要求 Pullup 已设置标志。缺失标量值列或错误输入明确拒绝，不退回逐行子查询或 Gather。

历史`spark.sql.legacy.duplicateBetweenInput`读取、Options/受管字段及绕过复用的分支已退出；SQLConf通用字符串存储仍可保存该键，但无生产消费者。结果复用始终采用当前输入的完整Attribute结构相等，保留域还原→空输入求值→复用检查的顺序、LeftSingle检查、hint及公开输出身份。不按SQL文本、名称或仅ExprId建立新缓存，也不将COUNT/HAVING产生新Alias后的结果映射扩大为通用子查询合并。固定Spark提交的subquery.scala:900–940及后续COUNT/HAVING映射已复核，保留其当前分支，有意删除历史策略选择；没有新增执行/持久化或恢复机制。

本轮独立断言依据是上述原属性复用条件、SubquerySuite.scala:532–548的多行错误及SPARK-15370空输入/HAVING语义。未找到直接覆盖legacyDuplicateBetweenInput的独立上游用例；不把SubquerySuite的物理SubqueryReuse用例当成此逻辑结果复用的证据，也未运行JVM。直接规则用例覆盖Project/Filter/Aggregate的相同结果复用、同名不同身份不合并、COUNT/HAVING在去关联开/关时的映射和输出作用域。正式PG关系流程覆盖重复结果、独立同名结果、空/NULL/重复外层行、COUNT/HAVING，以及重复引用时多行错误与会话恢复。

空输入求值保留 Alias/Filter/Project/Aggregate/Leaf 及通用多孩子计划分支。聚合表达式替换默认值/typed NULL 并去除 Alias 后，若已是 Literal，直接返回该节点，保留原生值、类型附件和已有默认值身份；不再编译并求值这个现成值。该短路位于聚合 resolved 检查之后，不替代原生绑定校验；非 Literal 仍沿原 foldable/evaluator、错误和返回类型检查。固定 Spark 的默认值替换与 SPARK-43156 Literal 语义保留，这里将直接返回扩展到替换后才出现的 Literal；没有搬动空输入求值与重复复用的顺序。AttributeReference 按完整 ExprId 绑定或换 typed NULL，保留嵌套类型附件；共享私有 try_eval 在 trimAliases 后区分三类结果：Literal 直接返回原节点；非 Literal 且 foldable 的表达式交给 DuckDB，并保留错误及返回类型校验；非 foldable 保留原式。Project、Filter 和通用回退的 binding_expr 均沿此入口，纯属性/别名转发不重新编译现成值，新增算术或 Cast 仍实际计算。该 Literal 直接返回是保留固定 Spark 值语义的本项目适配，不宣称 Spark 的本地 Literal.eval 与原生 evaluator 调用次数相同。Filter 直接消费 binding_expr 已完成替换与求值的结果：foldable 路径要求其为 BOOLEAN Literal，读取值而不再次调用原生 evaluator；首次求值失败仍传播，非 BOOLEAN 结果仍拒绝。原生 NULL/false 清空绑定、true 保留；非 foldable 条件为各值包 If(condition,value,typed NULL)，留待原生 Task。该消费边界对应固定 Spark 的 bindingExpr 后读取 bindCondition 值，不将读取 Literal 适配成第二次原生编译求值；属性映射和复用判断顺序未改；非法非 BOOLEAN Literal 仍由 Filter 直接拒绝，不要求先进入原生 evaluator。不能将未实现 UDF 拒绝或不可求值结果伪装为空输入 NULL；原生编译、配置、取消和内部错误传播，恢复执行错误由既有 evaluator 合同承担，不吞掉错误。

COUNT 修复无 HAVING 时增加 alwaysTrue 标记，If(marker IS NULL, emptyResult, aggValue) 产生新 Alias，并记录 origOutput→newAttribute。HAVING 分支从 Aggregate 反向重建上层 Project/Alias，向每层 Project 追加全部 aggregate.output；移除原 HAVING，生成有序 CaseWhen(marker IS NULL→emptyResult, NOT(HAVING)→typed NULL, ELSE aggValue)。按固定源使用 Not(condition)，不擅自改为其他三值逻辑测试。空输入 Filter 已拒绝时沿普通 Join，不重复加 COUNT 修复。GROUP BY 的 COUNT 不默认套修复；历史错误COUNT选择开关已删除，按当前注解决定修复。

输出更新沿原 AttributeMap 和父级 old/new output zip；Filter 外补 Project 恢复公共输出。Aggregate 仅替换 grouping 中整体 semanticEquals 已提取 scalar 的表达式，不递归声称所有复杂 grouping 都受支持；残留的相关 scalar grouping 按源检查拒绝。源新建 Aggregate 的默认 hint 采用原构造语义，不把普通 native 算子边界变成物化或新 Task。

实际上游测试依据为 SubquerySuite.scala:532–548 的多行错误、576–660 的 SPARK-15370 Filter/Project/HAVING/Aggregate/default/NULL、662–671 的 GROUP BY 负例，以及2602–2617的非聚合单行非确定表达式；另核查 SPARK-28441 非 foldable 分支与 scalar-subquery-count-bug.sql。它们是原 SQL 行为依据，没有运行 JVM 或宣称本项目执行这些 SQL。RewriteSubquerySuite 在固定归档实际为 Predicate 测试，不当作此 Scalar Rule 的套件。

[本地聚焦测试](../../modules/query/catalyst/tests/scalar_subquery_rewrite_test.cpp)连续调用真实 Pullup、递归去关联、域还原和 Scalar Rule，验证 LEFT_SINGLE 选择、right hint、重复子查询、Project/Filter/Aggregate 输出身份、COUNT 三分支、GROUP BY不误修复、默认HAVING域修复及幂等、关闭inner-query优化时topPart/HAVING重建、NULL/false HAVING、真实原生 count+3 默认值和原生转换错误传播。UnknownRows 只提供基数未知的规划元信息，不生成或计算数据。既有 decorrelate 测试的构造合同随 Scalar 从抽象变为具体同步调整；不因此重跑所有相邻节点。

正式 Optimizer 校验边界另由 [native optimizer 测试](../../modules/query/native_planning/tests/optimizer_read_test.cpp)的 ScalarReuseStableBoundary、ScalarReuseEnvironmentBoundary、ScalarReuseCancellationBoundary 和 ScalarReuseDamagedBindingBoundary 覆盖 ANSI 开/关：重复相关 SUM 经完整 SparkOptimizer::execute 后保留公共输出并降低为一个 Join；环境漂移在最外层 After 入口由测试 worker 注入 SET SESSION，再委托真实 validator 拒绝；已取消 token 与子查询内损坏 Cast 绑定在 Before 拒绝。使用真实受控连接、固定扫描描述和递归子查询规则，不枚举源分区或执行扫描。这些用例验证现有顺序的入口职责，不证明提前复用后的零行执行错误语义、SQL 结果或性能收益，也不改变以上求值顺序。

| 所属模块 / 待办 | 影响及完成条件 |
|---|---|
| optimizer / RewritePredicateSubquery 与默认编排 | [Predicate](#rewrite-predicate-subquery)、Scalar/Pullup/Lateral 已有真实部件；按固定原批次验证前置条件、原生资格及默认 OptimizeSubqueries/Analyzer/QueryExecution 交接，不用局部链替代完整默认 Optimizer |
| native / 非 foldable 函数与复杂类型域 | 原符号 If/CaseWhen 分支保留，但 Python/UDF/额外类型域没有因此得到原生实现。后续按实际函数定义、默认值、类型附件和引擎能力补齐；未绑定/不能编译路径明确拒绝，不在 C++ 执行函数 |
| execution/frontend / LEFT_SINGLE 及 SQL 验收 | 本批证明选择和结构，不证明标量多行错误已由新生产链触发。需完整 Task 实际执行验证重复外层行、NULL/空输入、HAVING 默认值、多行错误、取消/恢复及 PG 错误映射；ROW_NUMBER 提供者待办继续归原 owner |


<a id="rewrite-predicate-subquery"></a>
## RewritePredicateSubquery：EXISTS/IN、NULL-aware anti 与表达式域

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 optimizer/subquery.scala:56–451 已全文核读。expressions/subquery.scala:98–103 的 hasInOrCorrelatedExistsSubquery 已补入既有 SubqueryExpression 的 LogicalPlan 特化：任意 ListQuery=true，仅 correlated Exists=true；具体定义归 plans，不反向链接 expressions 到 plans。[正式规则](../../modules/query/catalyst/include/lemo/catalyst/optimizer/rewrite_predicate_subquery.hpp)与[实现](../../modules/query/catalyst/src/optimizer/rewrite_predicate_subquery.cpp)保留源 ordinary down/pruning、Filter、Join、PhysicalAggregation 和 Unary 分派，不是仅支持 Filter 的缩减规则；完整默认 Optimizer 仍待组装。

Filter 先拆有/无子查询的合取条件。顶层 EXISTS/NOT EXISTS 使用 LeftSemi/LeftAnti；IN 对 value 与子计划前 numCols 个 value 输出建立原生 EqualTo，属性冲突先 alias；NOT IN 将这些等值扩为 c OR IsNull(c)，再追加原 correlated conditions，不能把相关过滤一起扩大为 NULL-aware。复杂表达式使用 ExistenceJoin，并按源 Project 恢复公共输出；hint 仅放右侧。所有新比较均由 query-owned native binder 提供，输入宽度/原生绑定缺失明确拒绝，不以类型保护退回 Gather。

Join ON 分支保留两个默认 true 配置（predicate decorrelation、uncorrelated IN optimization），按 predicate references 选择左/右输入重写；同时引用两侧明确拒绝，不擅自分派到一侧。原 Join type/condition/hint 保留，外 Project 裁掉 marker。PhysicalAggregation 分支把 IN 左值中的 AggregateExpression 先提取至新 Aggregate，按 resultId 重建 _aggregateexpression Alias，再独立 Project 改写，禁止将 aggregate 放进 Join ON。普通 Unary 按源逐表达式线程化 child；Aggregate 外部引用 introduced exists 属性时，默认 wrapExistsInAggregateFunction=true，用真实原生 First 包裹，保持分组合法性。缺少 First 服务明确拒绝，不实现 C++ 聚合。

存在性和成员值使用各自的布尔输出合同。ExistenceJoin 返回非空 Boolean，Task 对原生 MARK 结果补 FALSE。值位置的 `IN` 使用 NullableMarkJoin，保留 DuckDB 原生 MARK 的 UNKNOWN；本轮验证范围为使用两侧直接列的单列等值比较。顶层 Filter 的 IN/semi 与 NOT IN/NULL-aware anti 保留原有过滤语义。

固定源 nested NOT IN 在415行先 dedupSubquery，416行却仍用原 sub.output 构造条件；top-level NOT IN 和 nested IN 则用 newSub.output。已核读 DeduplicateRelations 对分析后子查询去重的防线，但未证明所有后续优化都无法再引入冲突，不据此宣称 Spark 存在合法 SQL bug。本项目保留其普通无冲突分支；若该 nested NOT IN 分支实际需要重命名冲突属性，先明确拒绝，避免制造 tautology。补齐应以固定源合同、分析前提和原生执行证据为依据，不能按显示名重绑。

实际测试依据：RewriteSubquerySuite.scala:29–81 的固定点组合、列裁剪、nested OR NOT IN 和 SPARK-34598，无 JVM 执行；SubquerySuite.scala:268–298 的 NULL/多列 NOT IN 与 OR 用例、1537–1570 的 SPARK-26078 self-join 为原行为依据。后者未覆盖 nested OR NOT IN 的 dedup 真触发，不声称已有该反例。源注释称某些 NOT 内进一步嵌套 NOT IN 被 Analyzer 阻止，源码查找未核实到对应保护，不将注释当本项目正确性证明。

[本地聚焦测试](../../modules/query/catalyst/tests/predicate_subquery_rewrite_test.cpp)覆盖真实 native IN 绑定、Pullup→EXISTS 规则链、semi/anti 与相关条件边界、实际生成 NULL-aware 条件的 DuckDB 常量求值、无关 Filter identity、合格 value-context、Join ON 配置和双侧拒绝、First/PhysicalAggregation 路径及两个资格拒绝域。它不是完整 Task/PG、多机或 Java Spark SQL 结果验证。

| 所属模块 / 待办 | 影响及完成条件 |
|---|---|
| native/execution / nullable IN 值语义 | 单列等值、操作数为两侧已绑定直接列时，广播子查询复用 DuckDB 原生比较 MARK，左侧逐分区执行，右侧完整广播。执行计划为可空 Boolean 标记分配新值身份并保留左侧字段来源。其余形状沿既有原生资格规则；多列、相关过滤及复杂布尔消费者需各自验证，EXISTS 继续使用两值标记 |
| optimizer/analysis / nested NOT IN 冲突输入 | 无冲突源路径已有，真触发 dedup 时拒绝；完成条件为分析/优化属性身份前提及固定源行为核对、合法 SQL 触发与结果证明。当前不声称已修复上游 bug |
| optimizer / 默认原批次和前置规则 | Predicate/Scalar/Pullup/Lateral 已有真实部件，仍需 OptimizeSubqueries、分析去重/类型对齐、完整默认规则批次及 QueryExecution 正式接线；不以局部链替代整个 Optimizer |
| execution/frontend / 全链路验收 | Task 真实 NULL/空/重复/多行错误、Join 分布与原生聚合、取消/恢复、PG 错误映射和数据读写未由本批证明，沿原 owner 后续集中验证；ROW_NUMBER 能力仍保持原待办 |


<a id="window-structure-rules"></a>
## Window结构规则：Collapse、Transpose及常量分组键

按固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`核读`Optimizer.scala:1377–1439`两个object、`EliminateWindowPartitions.scala`全文及三个同名Suite全文，逐文件摘要与固定清单一致。对应[CollapseWindow](../../modules/query/catalyst/include/lemo/catalyst/optimizer/collapse_window.hpp)/[实现](../../modules/query/catalyst/src/optimizer/collapse_window.cpp)、[TransposeWindow](../../modules/query/catalyst/include/lemo/catalyst/optimizer/transpose_window.hpp)/[实现](../../modules/query/catalyst/src/optimizer/transpose_window.cpp)及[EliminateWindowPartitions](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_window_partitions.hpp)/[实现](../../modules/query/catalyst/src/optimizer/eliminate_window_partitions.cpp)，归既有lemo_catalyst_optimizer，消费永久Window/Project/表达式；不增加执行依赖或数据计算。

| 源机制 | 当前永久合同 |
|---|---|
| CollapseWindow：bottom-up+WINDOW pruning | 分组及排序序列逐位置semanticEquals、outer不引用inner生成列、两层表达式非空且首项WindowFunctionType相等才合并。输出window表达式按inner在前outer在后；保留outer分组/排序/hint及原grandChild，不额外引入deterministic条件 |
| CollapseWindow夹Project | 除上述条件，还要求outer引用全部来自grandChild；输出恢复为原projectList追加outer.windowOutputSet。Project生成的新输入列阻止合并。沿用原Project的原生别名属性快照，不重新绑定表达式 |
| TransposeWindow：bottom-up+WINDOW pruning | outer不依赖inner输出、两层所有直接表达式deterministic、outer分组序列严格更短且每项在inner中semanticEquals命中；不是排序前缀、集合去重或更短排序要求。交换两层后以Project恢复原输出顺序及ExprId；夹Project时有同样grandChild引用保护 |
| 查询配置适配 | Transpose直接恢复Project使用查询级AliasProjectionOptions快照；夹Project沿用已有快照。规则不自行拥有类型/排序/NULL/窗口计算语义。可选排除复用Optimizer既有ruleName过滤，不创造第二套配置或执行器 |
| EliminateWindowPartitions：top-down+WINDOW pruning | 只有LP分组含foldable才改写；同时从LP和每个内部WindowExpression的WindowSpec删除foldable分组键。保留frame/order/function/native range绑定元信息、hint与输出身份；不执行常量求值、不删除排序键、不把“缺少类型支持”当foldable或Gather理由 |

[catalyst_window_optimizer](../../modules/query/catalyst/tests/window_optimizer_test.cpp)使用正式LP/表达式与只描述函数夹具验证结构改写及拒绝边界；真实RuleExecutor批次覆盖重复应用稳定性。它不验证窗口数据行、原生rank/frame/spill、PG、网络Shuffle或AQE；上游JVM suites未运行。Python分类沿用明确拒绝，混合Python/SQL类型分支仍缺真实描述域和验证。

| 所属模块 / 待办与阻塞 | 影响及完成条件 |
|---|---|
| optimizer / 默认Operator Optimization组 | 三个真实Rule已有独立入口，完整默认组仍缺上列未迁规则，不安装规则子集或noop放行；全部原位置规则及依赖闭合后再装配原完整序列 |
| optimizer / 其他窗口规则 | [LimitPushDownThroughWindow原规则及六规则组合](#limit-push-down-through-window)已迁；[OptimizeWindowFunctions与native NthValue](#optimize-window-functions)已迁限定源形状；[InferWindowGroupLimit源匹配与五规则组](#infer-window-group-limit)已接，原生 BIGINT 仅支持下述单键 ROW_NUMBER。具体排名节点/native前置归[表达式owner](catalyst-expressions.md#ranking-window-functions)，完整默认组与生产WindowExec/Task仍缺；不把已有结构规则或限定native组合称为完整Window优化覆盖 |
| expressions/analysis / 具体函数及Python | 本规则只消费已有描述，函数builder、Python域及未覆盖类型细节仍由原owner明确拒绝；不阻塞本组结构接口，也不声称SQL已支持 |
| spark_task/DuckDB / 真正数据路径阻塞 | 完整窗口Task lowering与frame/rank语义仍见[物理窗口主干](spark-plan.md#window-planning)，本组没有解除该阻塞或改变Task内执行边界 |


<a id="push-projection-through-limit"></a>
## PushProjectionThroughLimit：确定性投影穿过原 Limit 节点

[永久Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_projection_through_limit.hpp)及[实现](../../modules/query/catalyst/src/optimizer/push_projection_through_limit.cpp)逐分支对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/PushProjectionThroughLimit.scala:27–38`；已完整读取该文件及同名Suite的35–88行。两文件从固定归档读取，SHA256分别为 `60f727bf73db42079509a2d3e67d29ad024fc59b555bec281b5385ff6b49924a`、`ddda9f4146b1b55470a07361abe084ba8caf055b0ee05da27d3e202a2dc2a04e`，与既有索引SHA256/Git blob一致，未新增索引对象。

本批限定合同是源规则的完整结构改写；父目标仍是完整默认Optimizer。消费方为真实RuleExecutor的聚焦批次，生产默认组尚未装配，不能据此称默认SQL优化已接通。

| 触发及独立断言依据 | 迁移合同及当前验证 |
|---|---|
| 源31–33：Project(LocalLimit(child))且所有投影确定性 | 保留原LocalLimit表达式，把同一投影列表复制到原child上；不计算limit值，不增删Limit，不产生Gather/Exchange |
| 源35–37：Project(GlobalLimit(LocalLimit(child)))，同样确定性保护 | 保持两级Limit、各自原表达式与顺序，仅把Project下移；测试刻意令global/local值不同，防止错误合并/替换 |
| 源forall与case形状 | 非确定性投影、独立GlobalLimit及无匹配节点不改；空projectList按forall语义仍可下移 |
| 源28–29：transformWithPruning(PROJECT,LIMIT) | 沿用原top-down、未知RuleId及现有正式树复制；相同表达式/ExprId、输出顺序、Origin/tag由现有节点机制保留，反复迭代稳定 |
| C++/DuckDB适配 | with_new_children复用已有节点复制合同；query候选数快照保留，旧child专属empty-to-null排序证明自动失效。没有本规则自有eval、类型白名单或数据物化 |

[catalyst_projection_limit](../../modules/query/catalyst/tests/projection_limit_test.cpp)验证以上分支、alias身份/标签、原树不变与原Sort下多层limit/project在真实FixedPoint中的收敛。聚焦记录选择该UT与module_boundaries；并非默认Optimizer或SQL数据行验证，未运行上游JVM Suite。

| 原owner待办 / 影响 | 完成条件 |
|---|---|
| optimizer / 原Suite组合EliminateLimits | [EliminateLimits](#eliminate-limits)已有原七分支，真实PushProjectionThroughLimit→EliminateLimits FixedPoint已验证基本两层投影/limit最终形状；原Suite35–88的额外Sort/多层projection组合仍待完整覆盖，不将单组合记作全部suite通过 |
| optimizer / 默认Operator Optimization | 本规则已退出未迁清单，剩余规则及推导/其它默认组仍见[原组装待办](#optimizer-framework)。完整原序列及必要依赖闭合后才装配，不插入规则子集或noop |
| 集成 / PG与完整Task | 本规则不新增类型/函数分支；实际默认会话、生产PG→LP→Task组合仍由各原owner接入/验证，不以此结构UT替代 |


<a id="eliminate-outer-join"></a>
## EliminateOuterJoin：NULL 拒绝、聚合与唯一键组合

[永久Rule及选项](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_outer_join.hpp)、[实现](../../modules/query/catalyst/src/optimizer/eliminate_outer_join.cpp)对照固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `optimizer/joins.scala:124–238`（实际对象158–238）。已读取 `OuterJoinEliminationSuite.scala:31–318` 和 `AggregateOptimizeSuite.scala:101–219`；后者才是聚合分支的实际测试归属。额外核对 `BoundAttribute.scala:32–42,74–85`、`InternalRow.scala:132–165`、`rows.scala:34–44,167–173`、原RuleId登记及既有C++树/规则、约束、distinct key、聚合事实和native常量求值调用链。来源摘要沿[固定索引](spark-porting-inventory.json)逐文件核验，不把源码已读称为JVM测试已运行。

| 固定源合同 | 当前真实组合及适配 |
|---|---|
| 163–179 NULL探测 | 先deterministic/相关子查询guard，再真实BindReferences，之后只检查绑定树的Unevaluable。nullable BoundReference以携带原类型/annotations的NULL Literal适配全NULL探测行，交既有ConstantEvaluator/DuckDB；框架不实现eval。只有BOOLEAN false或NULL提供消除证据，not_foldable/可恢复failed保留原计划；非BOOLEAN结果报合同错误 |
| 182–197 Filter | 按split predicates后追加filter.constraints，左右候选独立按references归属；保留左右exists的lazy/短路/缓存与FullOuter判定顺序。原condition、Join输入/condition/hint与字段ExprId保留，输出nullable随新JoinType重新计算；不是向下游伪造非空输入 |
| 200–227 Aggregate | 先group_only，否则收集真实AggregateExpression并检查DISTINCT或既有native duplicate_agnostic资格。直接Join检查aggregate.references；隔Project检查整个projectList确定性和project.references。两种外连接及全局聚合均保持原聚合结果身份和hint，移除重复不影响的未消费侧 |
| 229–236 Project + unique keys | 消费真实ExtractEquiJoinKeys/DistinctKeyVisitor，另一侧任一distinct key为join keys子集且Project仅引用保留侧才消除。保留源无Project deterministic guard及允许residual predicate的条件，不因“有等值键”就假定唯一 |
| 208–209 原规则执行 | 使用已登记的真实RuleId、OUTER_JOIN pruning、pre-order transform；节点复制沿原永久LP接口，不新增Gather/执行阶段/普通算子物化 |

[聚焦测试](../../modules/query/catalyst/tests/outer_join_elimination_test.cpp)使用真实DuckDB compiler/evaluator、native aggregate资格、Filter constraints及Aggregate distinct-key producer，并在真实Once RuleExecutor中与PushPredicateThroughJoin组合。首轮记录中模块边界通过、UT夹具失败；失败因同一计划已获RuleId ineffective标记后夹具更换provider，未触发预期探测。修订为不同provider使用独立计划，并追加非等值/完整复合键/残余条件/关闭distinct传播和跨侧聚合保护；最终UT记录通过。规则实现和模块边界输入未变，复用首轮模块检查；未重复或扩大引擎回归。具名selection才是验证范围；不代表完整默认Optimizer、全部源Suite SQL或生产PG/Task整链验收。

**保留差异与待办：**

- **expressions/native probe：非nullable输入资格尚未核证。** Spark BoundReference保留nullable，nullable=false的InternalRow accessor跳过isNullAt而走类型getter。不能把这一路径无条件换为SQL NULL后宣称1:1；当前实际遇到该探测引用明确抛出unsupported错误，不静默跳过规则或回旧链。后续按固定source getter及native资格补齐独立探测能力、各类型/短路组合测试后关闭；不以补完所有类型阻塞其余规则结构。
- **native错误分类差异：** 复用原ConstantEvaluation合同，仅原生可恢复execution error转failed；compile/binding、配置、取消、内核错误直接传播。未复制JVM NonFatal的整个异常类集合，不能在本规则catch-all掩盖绑定缺口；新增错误类别在原服务owner核清后适配。
- **覆盖细节：** 原Suite的复杂IN/OR/多重别名、更多聚合函数/键类型、null-safe key与复杂残余条件组合仍需扩大功能覆盖，沿[表达式](catalyst-expressions.md)、[distinct/aggregate](#optimizer-framework)原待办补齐；未核证类型继续明确拒绝。必要核心组合必须补齐，不能以本节局部通过完成整个Optimizer。
- **默认装配：** 本规则已退出未迁列表，剩余规则及其它原批次仍按[现有待办](#optimizer-framework)推进；完整Operator Optimization仍拒绝，不装部分列表或空规则。


<a id="left-semi-anti-pushdown"></a>
## Left semi/anti pushdown：按原结构与分支保护迁移

[永久两个Rule及选项](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_down_left_semi_anti_join.hpp)、[实现](../../modules/query/catalyst/src/optimizer/push_down_left_semi_anti_join.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `PushDownLeftSemiAntiJoin.scala:35–172,190–275`。已完整读取该文件及 `LeftSemiAntiJoinPushDownSuite.scala:32–493`，并核对 `AliasHelper.scala`、`Optimizer.scala:1928–1943` canPushThrough白名单、`joins.scala:414–423` broadcast helper、`patterns.scala:407–420` null-aware anti extractor和RuleId登记。两主文件的SHA256/Git blob逐项对上[固定索引](spark-porting-inventory.json)，不把已读源suite称为JVM测试已运行。

| 原合同 | 当前组合及必要适配 |
|---|---|
| 38–61 Project | 原pre-order/pruning/真实RuleId；所有投影确定、无相关scalar、通过condition引用的self-input ExprId交集检查。无condition直接下推；有condition时整个aliasMap所有alias.child必须为leaf，不只检查使用到的alias。通过既有replace_alias替换，不造新的别名展开或字段身份 |
| 64–78 Aggregate | 非空grouping、输出确定、无相关scalar、身份guard和**原Join**的canPlanAsBroadcastHashJoin全部满足后才分predicate。复用真实JoinSelectionHelper及query-owned配置、native hash/default-literal服务；按原hint/size/null-aware anti次序，不简化成单一size或hash布尔门禁 |
| 81–110 Window/Union/Unary | Window仅允许AttributeReference分区，候选引用属于分区+right；Union每分支按原output的semantic_equals第一个位置映射，保留原Union参数和右侧对象/hint，越界引用明确报错。其它Unary复用既有can_push_through白名单及其表达式确定性检查；不扩白名单到Limit |
| 120–171 身份与残余 | condition.references ∩ right.output ∩ 所有目标input.output非空才阻止Project/Aggregate/Union移动，不按列名或无条件output overlap判断。push/stay稳定划分；stay引用right就不能移动。semi允许Filter保留残余，anti只允许全部condition下推；不把anti残余改成Filter |
| 199–274 Join分支 | AllowedJoin精确Inner/Cross/LeftOuter/RightOuter。先left candidates再从rest取right/common；常量/仅external-right引用优先归左。空condition按原连接类型选方向，外连接只下推保留侧。parent condition/type/hint跟新semi/anti，child condition/type/hint留外层；不能把同时涉及两侧的condition拆成两个join |

生产读会话从同一份查询配置构造逻辑优化器和物理规划器。聚合下推使用物理 Join 选择所用的原生 Hash 键资格检查，并由优化器服务提供类型化默认值与查询统计。`native_optimizer_semi_anti_settings` 核对广播阈值、NULL 安全双键和下推位置。

[聚焦测试](../../modules/query/catalyst/tests/left_semi_anti_pushdown_test.cpp)以永久LP/ExprId/alias/统计helper及真实native SUM描述消费五类下推及anti残余、self-input、普通/相关scalar、复杂alias、Union重复semantic输出首位置、broadcast开关/hint、null-safe key、Window/Expand/Limit边界。Join方向覆盖semi/anti×五类child Join×child condition有/无×parent方向组合，核输入、condition、hint及有序输出身份；真实RuleExecutor按源six-rule FixedPoint组合CombineFilters/PushPredicateThroughNonJoin/两新Rule/BooleanSimplification/CollapseProject。首轮准备记录保留新增测试重复变量导致的编译失败；当时未进入测试执行，不能当产品断言失败或依赖/bootstrap故障。修订夹具并用真实DuckDB SUM描述验证聚合残余后，最终聚焦记录的下推UT和模块边界两项通过；范围以实际selection/results为准。

**保留边界及原待办：**

- 本批测试中的Window函数和INTEGER hash/default-literal provider是明确的描述/资格夹具，未证明生产hash路由、窗口行计算或完整Task；生产provider缺失仍由既有helper明确拒绝，不默认支持任意类型。更多key/函数/复杂scalar分支留[表达式owner](catalyst-expressions.md)及[Join策略owner](spark-plan.md)，后续须有真实native资格与交接验证。
- native批处理白名单沿用已有适配，不复制Python/JVM执行器；原 BatchEvalPython/ArrowEvalPython 已收敛为 NativeScalarEval，其资格沿原生标量 owner。窗口/Generate等真实Task lowering由各原owner维护，不以本规则结构测试证明数据行语义闭合。
- 本批没有新增需要自造计算的类型分支；shared_ptr、typed extractor/枚举代替Scala pattern match/Enumeration，guard失败继续后续case、进入body返回原节点即停止该次匹配，保留原职责/机制。
- 两Rule已退出未迁列表；[默认Optimizer原组装待办](#optimizer-framework)仍未闭合，保持完整组显式拒绝，不用partial列表或noop。此限定规则组合不升级整个Optimizer为模块闭合或生产集成闭合。


<a id="optimize-join-condition-qualification"></a>
## OptimizeJoinCondition：源匹配机制与已批准的上下文资格

[永久Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimize_join_condition.hpp)及[实现](../../modules/query/catalyst/src/optimizer/optimize_join_condition.cpp)迁入源匹配机制，增加已批准的上下文资格；真实消费者目前是下述RuleExecutor/Optimizer扩展夹具，**未接完整默认Optimizer/生产SQL**。固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `OptimizeJoinCondition.scala:29–44` 对Join条件整个表达式树作pre-order、OR pattern pruning、真实RuleId改写；两类OR次序、两类IsNull次序以semanticEquals匹配，并构造EqualNullSafe。已完整读取该文件和 `OptimizeJoinConditionSuite.scala:26–49`；suite仅根OR正向形状（join类型列表重复LeftSemi），没有NOT/IS NULL祖先的直接断言。

### 已证实范围与尚未核实范围

源单规则的静态反例为：

```text
Join.condition = NOT(a = b OR (a IS NULL AND b IS NULL))
a = NULL, b = 1
原内部OR = NULL，NOT后仍NULL：不匹配
递归替成 NOT(a <=> b) 后为true：匹配
```

依据为原 `predicates.scala:1094–1106` EqualTo、`:846–862` And、`:942–957` Or、`:1155–1163` EqualNullSafe，以及Not `:318–345`继承的 `Expression.scala:572–578` NULL传播。`IsNull(内部OR)`同样能观察到NULL与false差异。**根OR的TRUE资格相同，不代表两表达式作为BOOL值处处等价。** 不能只加一个NOT特判后宣称其它祖先全部安全，也不能用强制Gather/物化绕过语义资格。

已核默认 `Optimizer.scala:99–109` 的前置Rule顺序、`:1790–1796` PushDownPredicates组成及`:2075–2105` Join分支、`:173–224`前置批次和`:313–334` FinishAnalysis、`Analyzer.scala:391–515`批次。BooleanSimplification在`:139`更晚，De Morgan逻辑在 `optimizer/expressions.scala:503–504`；这些已读范围没有提供可依赖的前置归一保证。尚未逐项证明所有Analyzer resolution/type-coercion/扩展规则或运行固定Spark SQL，**不能把直接Rule反例扩大成已复现Spark默认流水线/生产SQL缺陷**。

[既有native比较测试](../../modules/engine/duckdb/tests/comparison_test.cpp)增加独立资格证据（本批catalyst_comparison IT记录通过）：真实DuckDB compiler/evaluator对INTEGER的NULL/0/1九种输入，分别执行原OR与null-safe equality，再分别包NOT及IS NULL；检查根条件TRUE资格、单边NULL时的值差异和祖先观察结果。这里直接构造表达式，不是已迁Rule的执行，也不证明正向AND/OR、复杂表达式的异常/稳定性等全部上下文资格。

### 本批限定合同、消费者与断言依据

| 本轮子项/触发 | 完成条件与预期依据 | 实际合同/消费者及父问题剩余 |
|---|---|---|
| 原两OR/两IS NULL次序、Join类型 | 固定Rule全文及原suite根条件expected：semanticEquals配对，替为保留左右表达式的EqualNullSafe | 保留JOIN/OR pruning、真实RuleId与pre-order；仅处理Join.condition，原QueryPlan表达式copy保留Join类型、children、hints、输出身份、tags/Origin；原计划不可变 |
| 根与正向AND/OR路径 | Kleene三值逻辑下TRUE资格可组合；NULL→false不应改变volatile或错误观察 | 全条件先只读检查所有匹配目标的祖先资格；只有根或完全经And/Or祖先的目标可进入；有匹配时还要求全条件resolved、deterministic、nonthrowing，之后才调用native factory。NOT/IS NULL/IF等其它祖先含目标明确抛UnsupportedOptimizerPath，而非静默跳过；不匹配形状不因其祖先而被拒绝 |
| native替换与错误 | 既有CatalystExpressionCompiler::bind_comparison及真实DuckDB family事实；不可重用旧binding或C++计算 | 查询方EqualityFactory只做native绑定；结果必须为EqualNullSafe、左右同一原对象、binding_matches_input/resolved/deterministic/nonthrowing，否则明确拒绝。provider缺失只在实际合格目标触发时拒绝，绑定错误原样传播；无noop/fallback/Gather/物化 |
| 关闭优化/完整默认边界 | 既有Optimizer::batches排除机制；源suite是FixedPoint(1)单规则，不是完整默认组 | 真实RuleExecutor FixedPoint(1)消费规则；源码允许的自定义defaultBatches夹具验证原Optimizer排除后保留NOT原条件；完整默认组仍拒绝。规则从未迁清单退出，其余必要规则及其它批次尚未补齐，不能据此升级整Optimizer或生产集成状态 |

`Join::condition()` 返回按值 `optional<PlanningBorrow<const Expression>>`；规则读取条件时保存 Borrow 值，不能将引用绑定到临时 optional 解引用后的子对象。后者在声明分号处失效，会使随后的 OR 资格遍历读到悬垂 Borrow。此次仅修复该局部生命周期，不改变匹配、全条件资格、native factory 调用顺序或异常传播，不修改公共接口及 SQLSTATE 映射。同 cpp 的 `EqualTo::left()/right()` 直接返回 Borrow，现有局部 const 引用直接绑定该返回值，适用临时对象生命周期延长，与 optional 子对象情形不同。

原规则测试新增 INTEGER NULL/0/1 两侧组合 × 匹配 OR/普通非 OR EqualTo 的18项分支覆盖：独立 DuckDB 参数 SQL 给出各自 `IS TRUE` 期望；OR 每次恰好调用一次 factory，保留原操作数与输入条件身份；非 OR 保持原 Join/condition 身份且不调用 factory。原135组正向上下文及全部负例、错误顺序、关闭开关断言保留。此修复与新增用例仅完成源码及静态核对，尚未构建或运行，不证明 PG 故障因果、生产SQL或完整默认Optimizer已修复。

固定Spark两个源文件重新读取并对[固定索引](spark-porting-inventory.json)核SHA256/blob。额外核固定DuckDB 2.0.0的 `src/function/scalar/comparison/comparison.cpp:10–34,74–85,147–155`（Equals/NotDistinctFrom及SPECIAL_HANDLING）和 `modules/query/execution/src/expression_executor/execute_conjunction.cpp:35–58`（原生AND/OR合并），复用native compiler对两种比较共同绑定的类型/稳定性/错误事实。不在C++模拟行计算，也不将Spark原suite根OR测试扩大为所有上下文证明。

[直接测试](../../modules/query/catalyst/tests/optimize_join_condition_test.cpp)验证8种Join类型×4种匹配次序、同ExprId克隆匹配/同名不同ExprId不匹配、非Join不改、hint/输出/输入身份与tag、原树不可变及幂等；真实native NULL/0/1×TRUE/FALSE/NULL×5类正向形状共135组前后TRUE资格；NOT/IS NULL/IF/混合禁止目标预检、未绑定/volatile/throwing sibling、factory缺失/null/未绑定/错误操作数/抛错、真实Optimizer排除与默认完整组拒绝。测试是限定合同与真实native表达式执行，不是Join数据行、所有复杂类型、默认SQL流水线或完整Task验证。

以最终报告实际终态及其制品为准，不拼接为全链绿测。

**暂缓待办（原owner即本节）：** 未核证祖先和determinism/error资格不满足的实际目标仍明确拒绝，后续须先给出完整资格/错误与稳定性证明及对应native场景，不能只增加一个NOT特判或取消保护。额外类型/复杂函数、跨表达式求值与真实Join数据结果归[表达式owner](catalyst-expressions.md)和本节；默认Operator Optimization接线归[原框架owner](#optimizer-framework)。批准的是限定适配方向，不是所有AND/OR或native类型细节已完结；没有将这些非阻塞覆盖改成临时架构，也没有缩小最终目标。当前主干阻塞仍为完整默认规则组、Analyzer/Session及Task交接，继续按原依赖推进。

<a id="eliminate-sorts"></a>
## EliminateSorts：排序递归边界与原生聚合资格

[永久Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_sorts.hpp)及[实现](../../modules/query/catalyst/src/optimizer/eliminate_sorts.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:1673–1745` 完整对象；已核同版 `EliminateSortsSuite.scala:33–494` 的原组合与关键expected（尤其259–327聚合、456–492 LocalLimit与后续Limit改写）。两源文件的SHA256/blob对固定索引一致，不表示JVM suite已运行。

| 原合同 | 当前机制及消费者 |
|---|---|
| 1674–1688 | bottom-up/pruning(SORT)，沿源默认UnknownRuleId。先处理空/含foldable的order，保留其它SortOrder对象及global/hint；该case不在同次匹配继续执行下一case。其它Sort才递归处理child；Join condition确定或None时处理两侧；合格Aggregate处理child |
| 1694–1723 | 递归删除global/local的权限沿原参数传递；确定性Project/Filter与LocalLimit保留节点并继续，GlobalLimit/未知节点停止。Repartition或确定性RepartitionByExpression/Rebalance允许递归权限变true；独立Repartition不是删除触发器。不比较排序键或补造Repartition，那属于另一个RemoveRedundantSorts |
| 1725–1743 | AttributeReference通过；AggregateExpression只看聚合函数资格，不继续按普通表达式递归参数/filter；UserDefinedExpression拒绝；其它表达式递归children。普通group-only自然通过，不增加源码没有的grouping/全体deterministic条件 |
| DuckDB资格 | 沿既有duplicate_agnostic桥接方式，在AggregateFunction及NativeAggregateDefinition增加默认false的sort_order_irrelevant事实；NativeAggregateFunction要求binding_matches_input。当前只有私有Definition内经固定callbacks/properties核验的CountRole，加NOT_ORDER_DEPENDENT事实，授予Count/CountStar资格。未知定义、伪装名称及stale binding不授予资格；LP不保存函数指针，不执行计算 |

真实资格链为[AggregateFunction](../../modules/query/catalyst/include/lemo/catalyst/expressions/aggregate/interfaces.hpp)→[native定义](../../modules/query/catalyst/include/lemo/catalyst/expressions/aggregate/native_aggregate.hpp)→[固定绑定/恢复](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)。已核固定DuckDB `v2.0.0-source.tar.gz` 的 `src/function/aggregate/distributive/count.cpp:12–44,79–124,290–311`：状态计数/combine及明确NOT_ORDER_DEPENDENT；该文件SHA256 `9b9f22fe32fc789965f8655dcd7168973985eb2f19428a172d8599de6974b1c2`。复用既有require_count_kernel的callbacks+properties核验、CountRole/arity和恢复时的环境校验，不按函数名或一般!order_dependent放行其它函数。

[聚焦合同测试](../../modules/query/catalyst/tests/eliminate_sorts_test.cpp)消费原节点/递归/真实Once RuleExecutor和实际native Count/CountStar、Count绑定失效、unknown同名定义、保留Max/Sum/First/floating Sum、group-only/UDF保护；本批记录同时选择native aggregate原生恢复IT及模块边界。仅证具名selection/被测合同，不是所有SQL、真实排序行结果或完整优化器通过。

**函数覆盖与剩余主干：**

- 原Min/Max/BitAggregate以及排除Float/Double后的Sum/Average/CentralMomentAgg资格尚未逐项核证；当前默认false，**保留Sort、继续合法计划**，不是变为Gather/旧链回退或放弃计划。这些非阻塞函数分支归本节，完成条件是固定原生kernel身份/类型/NULL/error/order语义资格及真实交接测试，不能只凭显示名称或未知定义的order_dependent=false授予资格。Count DISTINCT/复杂过滤与具体数据行组合仍须独立验证，不由内核计数事实外推。
- generic ApplyFunctionExpression尚未区分所有原UDF/builtin家族，本Rule额外保守保留其排序，避免漏掉原UserDefinedExpression保护；精确分类后再按源各类型资格补覆盖。不在本批改变全局UDF身份或相邻Analyzer行为。
- 原suite先跑FoldablePropagation/LimitPushDown，再EliminateSorts/RemoveRedundantSorts，最后CollapseProject。RemoveRedundantSorts及两规则原默认组已接下节；LimitPushDown已接下节所述native batch域，SPARK-46378的group-only/sort转换已具限定组合测试；EliminateLimits原规则已迁，完整上游多规则最终形状仍待对应组合验证；本批不把Sort键相等消除、分布属性或LIMIT最终下推记为完成。默认Sort批次现按下节真实两Rule装配；聚合资格额外覆盖仍留本节，不要求补齐全部函数才推进下一模块或限定排序组装配。


<a id="remove-redundant-sorts"></a>
## RemoveRedundantSorts 与原默认 Once 排序组

[永久Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_redundant_sorts.hpp)、[实现](../../modules/query/catalyst/src/optimizer/remove_redundant_sorts.cpp)逐分支对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `RemoveRedundantSorts.scala:29–62` 全对象。已核 `EliminateSortsSuite.scala:118–188,396–454`，尤其SPARK-39835三组手工Range Repartition expected（431–449），以及 `Optimizer.scala:238–240` 原装配 `Once[EliminateSorts, RemoveRedundantSorts]`。源规则/组合suite文件SHA256与blob对上固定索引；同名sql/core execution suite属于物理规则，未当成此Catalyst Rule的独立suite，也未声称运行JVM。

| 原机制 | 当前实际交接 |
|---|---|
| 30–36 custom recursion | 入口flag=false，SORT pattern缺失就返回；不是transform，也不自造RuleId ineffective cache。局部Sort首先读取原child.output_ordering，不能先改child再决定满足性 |
| 39–44 local | 既有SortOrder.ordering_satisfies检查方向、NULL placement、semanticEquals/sameOrderExpressions及前缀。满足则删local并递归child,false；不满足保留local并child,true |
| 46–56 global | 先child,false；收到true才将global改成RepartitionByExpression(完整原SortOrder对象,newChild,None)，保留Range分布而非直接删节点/改hash。无true则保留global，不以ordering满足为由删global |
| 58–60 其它节点 | 每个child都复位false。Project/Filter/Limit/Repartition均不透明传递true；与EliminateSorts的另一套递归合同分开 |
| 查询配置/AQE | OptimizerServices新增已有PartitionExpressionOptions的查询快照，由真实默认组工厂传入Rule；有效num_shuffle_partitions供节点构造捕获，同时opt_num_partitions/opt_advisory_partition_size保持None，不把快照值写成显式Some。已核HasPartitionExpressions构造与SQLConf.scala:5893–5900有效值（含AQE/coalesce initial override），不会在Rule内另定固定分区数 |

[默认组工厂](../../modules/query/catalyst/src/optimizer/default_batches.cpp)现在装配两个真实Rule，[OptimizerServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer_services.hpp)交接查询有效分区配置；[框架测试](../../modules/query/catalyst/tests/optimizer_framework_test.cpp)同步将该组从“必须拒绝”集合移入真实available组，并保留完整默认Optimizer尚拒绝的断言。这里闭合的是**限定默认排序组的结构与必要组合**；原完整default_batches仍因Operator Optimization等必要组未齐而拒绝，不把source允许的单组fixture当生产入口。

[直接Rule与原组测试](../../modules/query/catalyst/tests/remove_redundant_sorts_test.cpp)覆盖local prefix/空order/sameOrderExpressions、方向/NULL placement/不足前缀、global分布保留、查询13/17分区且None、非Sort节点flag复位、多层global复位、原Once顺序与SPARK-39835三形状、可选规则排除的合法结构。原组fixture使用真实DuckDB bind_order生成合格描述，调用原工厂与真实Optimizer/RuleExecutor；未绕过validator。具名结果见本批记录，不等于真实Shuffle或数据行排序结果。

**剩余范围：** 原排序组的必要结构缺口已解除，额外聚合函数资格仍归[EliminateSorts待办](#eliminate-sorts)。生产Session必须将有效SQLConf/AQE初始分区值装入查询快照，真实Range Shuffle/Task及AQE coalesce仍需各原owner交接和验证；opt_num_partitions=None的结构测试不证明运行时已接。LimitPushDown已迁下节限定域，EliminateLimits已迁原七分支/基本真实组合，其余完整组合及完整Optimizer/PG生产链仍未闭合，属于最终目标，不由此限定组通过退出。


<a id="limit-push-down"></a>
## LimitPushDown：局部上界、Join 存在性与 native Offset 加法

原生[冻结 BIGINT 切片](planning-kernel.md#bound-frozen-slice-counts)在本规则的 int4
求值/算术域外保留原节点，相关混合配对也不进入 int4 Add/Least。原 INTEGER 分支保持；
本次新增的保守路径断言未编译、未运行。

[永久Rule/选项](../../modules/query/catalyst/include/lemo/catalyst/optimizer/limit_push_down.hpp)和[实现](../../modules/query/catalyst/src/optimizer/limit_push_down.cpp)对照固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:800–893`。已核 `LimitPushdownSuite.scala:1–359`、`basicLogicalOperators.scala` Limit extractor/LocalLimit/GlobalLimit/Offset上界、`literals.scala:330–334` IntegerLiteral、`arithmetic.scala:396–449` Add模式和`CheckAnalysis.scala:103–128,691–707`。主规则与suite的来源SHA256/blob对固定索引一致；未运行JVM suite。

| 固定源合同 | 当前机制 |
|---|---|
| 802–823 上界 | maybe_push只读max_rows_per_partition；新INTEGER literal严格小于已知cap才插入，cap未知则插入，其他保留。仅实际插入时strip直接一层GlobalLimit；不提前求值foldable表达式、不拿total bound代替分区cap |
| 826–869 Union/Join | Union ALL每支消费原limit表达式；有condition的Left/RightOuter仅保留侧，无condition的InnerLike/Left/Right/FullOuter两侧、semi/anti仅左侧。LocalLimit与Join之间的一层Project保留其描述/身份；其它Join条件域按源不下推 |
| 871–876 group-only1 | 真实Limit::unapply匹配同表达式Global/Local配对和精确INTEGER1；Aggregate.child直接加LocalLimit，然后实际调用EliminateSorts，再以原aggregateExpressions/清理后child构造Project，保留外层Limit及已有Project。不是跳过聚合/排序合同的简化版本 |
| 878–879 Offset | LocalLimit(le,Offset(oe,x))改成Offset(oe,LocalLimit(Add(le,oe),x))；Add通过既有DuckDB binder绑定，原operands、mode、INTEGER结果与绑定资格校验，规则不求和。缺provider/不合格返回/绑定错误明确报错，不切旧链或改BIGINT |
| 881–882 semi/anti存在性 | 无condition的裸Join也触发右cap1；外guard读right.max_rows，内部仍以分区cap决定是否插入。pre-order继续访问新children，同次apply可以同时处理外LocalLimit左cap和Join右cap1 |

[聚焦测试](../../modules/query/catalyst/tests/limit_push_down_test.cpp)使用明确标注的LP bounds夹具验证strict/equal/smaller bounds、GlobalLimit仅插入时strip、八类Join×condition×Project矩阵、独立semi/anti右1及total/partition guard、group-only1与实际EliminateSorts删除排序、outer Alias身份和不同Limit pair保护。Offset采用真实native Add绑定/常量求值，与真实RuleExecutor/ConstantFolding组合；验证缺service、legacy、null binder和嵌套生成ANSI溢出不会被截断/掩盖。bounds夹具不是业务数据测量，结构/常量证据不等于完整SQL行结果或Stage/Task生产运行。

**模式、覆盖与必要组合：**

- 复用现有[BinaryArithmetic native适配](catalyst-expressions.md#binaryarithmetic--add--subtract--multiply)，当前服务只绑定ANSI，legacy/TRY明确拒绝；不在规划层模拟旧算术。原分析器检查直接相邻的LocalLimit/Offset之和，但递归改写新形成的嵌套Add不保证无溢出，因此仍保留DuckDB实际错误。其它模式及函数/类型分支归原表达式owner，完成须有native支持与对应资格/错误测试。
- 原 BatchEvalPython/ArrowEvalPython 已收敛为唯一 NativeScalarEval；LocalLimit 与谓词下推识别统一节点，实际绑定/Task 资格沿[标量 owner](spark-plan.md#native-scalar-eval)，不扩大前端支持域。
- 原Suite同时运行EliminateSubqueryAliases、EliminateLimits、ConstantFolding、BooleanSimplification。本批不冒称已复刻其全部最终合并Limit形状；[EliminateLimits](#eliminate-limits)已迁，Union下推后叠LocalLimit已有真实合并/保留组合；Offset/sort等原suite全部最终形状仍待完整组合验证。该规则退出未迁清单，默认Operator Optimization仍有其它必要项并继续拒绝；[RewriteSubquery原七规则组](#remove-redundant-aliases)现已装配，不能据此声称完整默认Optimizer或生产接线完成。


<a id="eliminate-offsets"></a>
## EliminateOffsets：原三分支及 native 求值/加法

原生[冻结 BIGINT 切片](planning-kernel.md#bound-frozen-slice-counts)在本规则的 int4
求值/算术域外保留原节点，相关混合配对也不进入 int4 Add/Least。原 INTEGER 分支保持；
本次新增的保守路径断言未编译、未运行。

[永久Rule及选项](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_offsets.hpp)、[实现](../../modules/query/catalyst/src/optimizer/eliminate_offsets.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:2157–2167` 全对象。已读取 `EliminateOffsetsSuite.scala:26–100`，并与[固定索引](spark-porting-inventory.json)逐文件核SHA256/Git blob；原suite运行真实EliminateOffsets的FixedPoint(10)，expected保留Add而非C++计算结果，未声称运行JVM。额外核 `expressions/arithmetic.scala:396–405,430–455` 的Add配置/INTEGER溢出与 `SQLConf.scala:3796–3806` ANSI默认；服务使用既有native arithmetic和constant compiler，不引入另一套求值器。

| 本轮范围、触发与独立预期 | 已迁合同、消费者与完成条件 |
|---|---|
| 2158普通transform/2159零偏移 | 保留普通pre-order transform/default UnknownRuleId，无新增pattern/cache。只有foldable才调用query-owned ConstantEvaluator；等于0直接返回child，先于行数判断和相邻合并。测试含native Add(0,0)非literal零，不限于字面量 |
| 2161–2163已知行数上界 | 只有child.max_rows有值才作第二次native求值及≤比较；未知保持原节点，使用总maxRows而非每分区上界。达到或超过上界生成空LocalRelation，沿child.output同一属性身份及is_streaming，不建立假数据/扫描/任务。原二次求值及lazy case顺序保留 |
| 2164–2165相邻Offset | 前两个case未返回才建Add(outerExpr,innerExpr,查询EvalMode)，native binder绑定并校验原操作数对象、mode、binding和INTEGER结果；保留Add表达式，交给后续native常量折叠。使用既有Offset copy替换child/表达式，保留输出、tag/Origin与查询选项，换child时清掉旧child绑定的空串→NULL排序资格；配置复制/失效由真实copy实现静态核验，不为夹具开放protected接口 |
| native错误/缺能力 | foldable求值失败按原eval行为抛出，not_foldable与缺provider明确拒绝，不跳过本规则或改走旧链；native绑定/取消/内部异常不吞。结果必须精确非NULL INTEGER。加法绑定不做C++求和，不重结合；既有native adapter只支持ANSI，legacy/TRY保持明确拒绝 |

实际消费者为[直接合同测试](../../modules/query/catalyst/tests/eliminate_offsets_test.cpp)的真实RuleExecutor FixedPoint及EliminateOffsets→ConstantFolding组合；额外验证known/unknown/equal/greater边界、total/per-partition区分、空streaming/schema身份、原树不可变/tag、三层Offset单次pre-order与FixedPoint差异、native 3+2/3+2+1、合并后第二轮真实ANSI溢出、非foldable不调用求值器、provider缺失/not_foldable/failed/抛错/NULL/错误类型、Add缺失/null/换操作数及legacy拒绝。Source叶子只声明上界元数据，不计算行；故意构造的非foldable Offset仅检验源guard，不声明合法SQL支持。SQL偏移的foldable/INTEGER/非NULL/非负资格仍由既有CheckAnalysis负责。

未运行测试。配置copy/排序proof失效为静态证据，不记成运行断言。覆盖最终文档。非阻塞legacy/TRY算术原生适配归[表达式owner](catalyst-expressions.md)，完成条件为固定native机制支持、绑定恢复和溢出/NULL/错误实测；不在本规则模拟。未把legacy/TRY加法变成ANSI成功；对应适配仍归原表达式owner。

EliminateOffsets已退出未迁列表，**整Optimizer仍为移植中，完整节点域默认组合未闭合**；限定native read/default Session及BaseLimit Task已有上述消费者，PG root LIMIT/完整Session尚未因此接通。相邻[EliminateLimits](#eliminate-limits)及Least永久n-ary/native INTEGER已迁原规则与限定组合；更多类型/全suite交接仍归原owner；LimitPushDownThroughWindow的[ranking描述/native表达式前置](catalyst-expressions.md#ranking-window-functions)已补，[原Limit窗口下推及阈值快照](#limit-push-down-through-window)现已迁，完整默认装配/生产配置安装仍缺，按原窗口待办继续，不为跑通先造临时模型或扩大本批实现范围。范围匹配验证与本节限定合同已完成，不代表上述父问题闭合。


<a id="eliminate-limits"></a>
## EliminateLimits：原七分支与真实 Least/native 组合

原生[冻结 BIGINT 切片](planning-kernel.md#bound-frozen-slice-counts)在本规则的 int4
求值/算术域外保留原节点，相关混合配对也不进入 int4 Add/Least。原 INTEGER 分支保持；
本次新增的保守路径断言未编译、未运行。

限定 native read 的[默认服务工厂](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)现安装既有 `bind_native_least`，供原默认 EliminateLimits 及 Infer window group limit 批次消费，补齐合法嵌套 Limit 合并所需的 binder。原 Least 的操作数身份、INTEGER 与 native binding 校验保持不变，不新增函数资格、规则或支持政策。默认链组合测试归[原 native read 测试](../../modules/query/native_planning/tests/optimizer_read_test.cpp)，Optimizer补验中native_optimizer_read通过，历史直接规则报告不单独认证该接线。

[永久Rule/选项](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_limits.hpp)及[实现](../../modules/query/catalyst/src/optimizer/eliminate_limits.cpp)对应固定Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:2123–2146`。已读取原对象、CombiningLimitsSuite、OptimizeLimitZeroSuite、PushProjectionThroughLimitSuite及LimitPushdownSuite直接相关expected/组合；独立源码核查给出精确case/guard，主线程对照原对象、永久Limit extractor、总/分区maxRows和树copy核实。文件SHA256/blob匹配固定索引，不声称JVM suite已执行。

| 原分支/断言依据 | 当前合同与消费者 |
|---|---|
| 1 完整Limit pair，2 单Global冗余删除 | 原LIMIT pruning/真实RuleId/preorder。先用结构相等的Global(l,Local(l,child)) extractor对真实child检查，再单Global检查直接child；只有foldable且已知total maxRows才native求值并比较≤。未知上界不求值、不得取maxRowsPerPartition或窄化Long；非零单独Local没有此删除分支 |
| 3 Local literal0，4 Global literal0 | 冗余删除先于零替换；否则生成空LocalRelation，保留child.output属性身份/is_streaming。只匹配精确INTEGER literal0，不擅自提前折叠非literal零，不按数据/测试名字特判 |
| 5 Global/Global，6 Local/Local，7 pair/pair | 原case顺序不变，构造永久Least(Seq(innerCount,outerCount))，query-owned native binder保留原对象/顺序并给出有效INTEGER资格，真实native evaluator求值后生成Literal；无C++ min/行计算。源合并分支没有foldable guard，非法前置输入由Analyzer/native拒绝，不能据此宣称任意非foldable/NULL/非INTEGER Limit合法 |
| C++复制/错误适配 | 复用原outer节点copy替换grandchild及count，完整pair保留两层和同一新Literal，查询LocalLimit选项/输出身份保留，换child清掉旧排序proof；不增加执行阶段/物化。缺evaluator/Least binder、null/错误binding/操作数、not_foldable/NULL/错误类型结果明确拒绝；recoverable结果中的异常重抛，bind/internal/取消等不吞。原Least/native边界见[表达式owner](catalyst-expressions.md#least-native-prerequisite) |

[直接合同测试](../../modules/query/catalyst/tests/eliminate_limits_test.cpp)真实消费RuleExecutor FixedPoint，验证known/equal/greater/unknown/Long总上界、pair/Global/Local区别、分区上界不能替代、删除/零case优先级、streaming/输出/tag与不可变、foldable非literalcount、equal-value结构不等不得当pair、三类合并及inner/outer顺序、三层收敛；真实PushProjectionThroughLimit→EliminateLimits基本两层形状、LimitPushDown→EliminateLimits Union合并/保留、实际Optimizer排除后不调用缺服务、完整默认仍拒绝，以及服务/资格/错误边界。最终记录四项通过；首轮记录Least夹具同arity误用已修正，保留原失败，非修改实现以放行夹具。

Source叶子只声明bound元数据，不执行/生成行。原CombiningLimitsSuite的maxRows断言读取expected.maxRows，本批没有将其夸大成所有optimized producer逐项实测。非foldable非法SQL夹具只检验源guard，生产CheckAnalysis的INTEGER/foldable/非NULL/非负资格未被放宽。新真实组合解除“缺EliminateLimits本体”的阻塞，但不代表所有原suite最终expected都已跑通。

**原owner剩余：** 更多真实Range/Long overflow、Sample(有/无放回)、Aggregate/Window/Join空侧/outer/semi/anti等maxRows producer组合、projection带Sort/多层、Offset和group-only完整源suite、零Limit→PropagateEmptyRelation/Intersect全组合仍须范围匹配验证；沿各既有producer/规则owner完成，不能把局部绿测拼成全suite。Least的其它类型/native资格归原表达式owner。完整默认operator组仍有其余必要规则及其它批次缺口，保持拒绝；真实PG/Session/Task未因此接通，整Optimizer仍为移植中。本Rule已从未迁清单退出，但最终目标及验收范围不变。


<a id="optimize-repartition"></a>
## OptimizeRepartition：常量键与显式分区数保护

[永久Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimize_repartition.hpp)及[实现](../../modules/query/catalyst/src/optimizer/optimize_repartition.cpp)按固定Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:1346–1354` 全对象移植。原规则只改RepartitionByExpression.optNumPartitions，并不处理coalesce/排序消除或执行时AQE。核读 `basicLogicalOperators.scala:1829–1887` 的分区快照/构造/SinglePartition及count-advisory约束；`PlannerSuite.scala:1278–1291` 只证显式分区数1的物理边界，不是本规则推断None→Some1的独立测试。固定归档全部Scala测试中未找到直接引用OptimizeRepartition的专用suite；本批断言以规则/节点正文为独立依据，不拿相邻CollapseRepartitionSuite冒充。上述源文件SHA256/Git blob已对固定索引核验；相邻CollapseRepartitionSuite全文及原默认规则次序也已读取，未运行JVM。

| 本轮触发/完成条件 | 已迁合同与实际消费者 |
|---|---|
| 原pattern/遍历/RuleId | 保留REPARTITION_OPERATION pruning、真实RuleId、preorder，只匹配RepartitionByExpression。普通Repartition(shuffle/coalesce)、Rebalance、没有目标的叶子不变；父节点仅按原树copy替换child |
| 非空且全部foldable且optNumPartitions=None | 仅copy为Some(1)。不求值任何key，不查类型或数据规模，不改keys/child/shuffle/advisory/查询快照；输出身份、tag/Origin沿原树改写保留。源节点随后给出SinglePartition。常量键属于同一键分区；不是因类型不匹配/不支持而给普通算子增加Gather |
| 不满足原guard | 任一非foldable key、空key或显式count保持原节点，包括已经Some(1)和Some(多分区)。INTEGER/VARCHAR/MAP变量key及常量/变量混合不会因此单点；SortOrder本身不可求值，不按其child是literal就误判foldable。实际hash类型资格仍归原provider/CheckAnalysis/Task owner，描述不等于这些类型行执行已有 |
| 真组合与关闭规则 | 原相对顺序CollapseRepartition→OptimizeRepartition的真实Optimizer defaultBatches扩展夹具/FixedPoint消费两Rule；明确不是生产默认组的partial替代。真实excluded_rules只排除本Rule时仍允许collapse而保留查询默认多分区；完整默认组仍拒绝组装 |

[既有重分区测试](../../modules/query/catalyst/tests/repartition_test.cpp)同批扩展，覆盖原guard矩阵、单/多/NULL及真实非literal foldable描述、显式count、查询默认1/7/23、原输出/表达式/child身份和tags、原树不变及幂等、父Project遍历、两Rule组合和实际排除、既有分区属性/统计/Collapse场景。聚焦记录选择catalyst_repartition和模块边界均通过；不含SQL行结果、物理Exchange后端、真实Shuffle或AQE，也不将被测MAP描述写成已支持MAP hash计算。Rule不执行key表达式，数据生成/读写/计算职责没有搬进C++。

**保留原异常与原owner待核实：** 有advisory size而count=None的输入节点合法；若其keys也全部foldable，原Rule复制Some(1)并保留advisory，触发原节点 `require(optNumPartitions.isEmpty || optAdvisoryPartitionSize.isEmpty)`。C++保留此相同异常出口，测试证明不悄悄清advisory、跳过保护或改写原树；尚未核实全部真实LP producer及默认流水线可达性，不把静态构造反例扩大为已复现Spark生产SQL缺陷。将来若要改变该出口，须先核真实入口/语义影响，再按既定规则讨论最小适配，当前不自行偏离核心机制。

本Rule退出未迁清单，**Optimizer仍为移植中**。实际默认组/PG/Session/Shuffle/Task接线继续归原owner；更多完整源组合、advisory producer可达性及其它平台/分布执行证据留本节。没有新增必要基础接口缺口，继续按剩余规则及原依赖推进，不为填表扩测试或宣称整模块闭合。


<a id="constant-propagation"></a>
## ConstantPropagation：原 AND 映射、比较替换与 NOT 可空性

[永久 Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/constant_propagation.hpp)及[实现](../../modules/query/catalyst/src/optimizer/constant_propagation.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `optimizer/expressions.scala:133–233` 完整对象；已完整读取同版 `ConstantPropagationSuite.scala:1–217`。归档 SHA256 对固定索引一致，两个文件的 SHA256/Git blob 分别为 `e89d676a36726c08cd27798d313b4b0ac4be07d9bbb8283671ea000363ed5669` / `fbb9afe4686017536b125b4cd5ca8684e1b6d9d2` 和 `cc1cc622b7b8488d29be69f1e84561efd455c3b7f07fddb0c5e8179cf39e433f` / `106af71a9d6535e8ba8b49e3d1a7f8a482edb3ce`。源码核对不表示执行了 JVM suite。

### 限定合同、实际消费者与断言依据

| 子项/触发 | 闭合条件与固定源依据 | 当前合同及消费者 |
|---|---|---|
| Filter 入口和剪枝 | 原133–143：bottom-up、LITERAL/FILTER/BINARY_COMPARISON、真实 RuleId，只改条件 | 沿现有 TreeNode/QueryPlan 改写接口；保留 child/output/tags，映射不跨 Filter/Project/Join 传播；不新增计划模型或分布转换 |
| AND、OR、NOT 和可空性 | 原163–220；suite50–152、169–215 | 四种直接 EqualTo/EqualNullSafe 属性/常量方向采集映射；AND 的 AttributeMap ++ 按 ExprId 右侧覆盖；OR 内部各自优化但不向外导出，NOT 强制 nullIsFalse=false，双重 NOT 不重置；只有最外当前 AND 作替换 |
| 保留依据比较与替换顺序 | 原222–231；suite137–166、191–215 | surviving mapping 的比较按普通结构相等保护，独立副本也保护；被右侧冲突覆盖的旧比较不再保护。两层 pre-order 原样保留，只替换 BinaryComparison 内的属性，不能用 semantic ExpressionSet 或后序遍历代替 |
| DuckDB 相等域适配 | 已有 NativeComparisonBinding/substitution_safe 和 ConstraintHelper 合同，非 Spark 新计算实现 | 采集需要有效原生绑定；在各替换位置检查 supports_constraint_substitution。目前值替换证明限于无 alias 的整数相等。有效但未获证明的比较保留原谓词，跳过对应替换；无效绑定仍拒绝。另外已批准的 NOT/普通NULL依据资格见下文。常量替换不求值；Add、比较、NULL 和折叠均由已有 DuckDB compiler/evaluator 完成 |
| 规则组合与关闭优化 | suite33–40 FixedPoint(10)：ConstantPropagation、ConstantFolding、BooleanSimplification | [直接测试](../../modules/query/catalyst/tests/constant_propagation_test.cpp)有真实 RuleExecutor 组合及 Optimizer default_batches 扩展/排除消费者；折叠到11、冲突判false、重复去除由后续原规则完成，不算成本 Rule 单独计算能力。完整原默认组仍明确拒绝，未接生产 SQL |

native 限定复用 `modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp:127–167` 和 `BinaryComparison::supports_constraint_substitution`；固定源机制与该类型资格分开。已有 [native 约束测试](../../modules/engine/duckdb/tests/constraints_test.cpp)的 nocase/value identity、signed zero/signbit 反例说明不能将 equality 一律当作值替换证明；本批不放宽该主干保护，也不引入 Spark 类型/行计算。已有绑定的同类型属性替成 Literal，沿原 immutable copy 保留 native definition；编译时继续核对绑定资格，不在普通算子间物化。

直接测试覆盖源基础传播、OR/NOT 内外方向、独立 OR 子组、嵌套比较、冲突右胜、结构相等依据副本、可空与不可空 NOT、双重 NOT、两类等号两方向及 typed NULL、ExprId cosmetic rename/同名不同身份、输入不变/幂等/Filter child/output/tag、bottom-up 且不跨 Filter、Project 非目标、真实默认扩展/排除与完整默认拒绝。本批真实 native 执行仅 INTEGER，不外推所有 integral 类型；native 证据包括通用双 slot Add 和常量专用 Add 的定义保留及后续折叠到11、NULL/0/1/2 的16组 Filter TRUE资格比较；后者是真实 DuckDB 表达式求值，不是 SQL/Join/Task 数据链路验证。

基础树结构正确，但期望树重新绑定常量专用 Add 后具有不同 native definition；修正夹具，以同一通用 native kernel 构造独立期望，不删除结构相等断言或 native 保护。

**可暂缓待办（原 owner 即本节）：** 额外 equality 类型/alias/collation/float 的 value identity 证明归[表达式 owner](catalyst-expressions.md)及本节，未证值替换继续跳过；完整源 suite 的分析/多规则最终计划、更多复杂函数/类型/异常边界及生产 Filter Task 数据交接仍待后续接入与验证。本批不补齐所有重载，不阻塞其它主干接口推进，也不删除最终目标中的覆盖要求。完整默认 Operator Optimization 仍缺上方未迁列表及其它必要批次，接线仍归[原框架 owner](#optimizer-framework)。因此 Optimizer 继续“移植中”，没有整模块或生产集成闭合。


### 已批准适配：NOT 内普通等号的 NULL 常量依据

收尾自检及独立审查确认固定单规则的边界：`NOT(d = NULL AND d > 0)`，`d` 标记不可空、实际值为 `-1`。原生执行原式得到 TRUE；源 `safeToReplace(!nullable || nullIsFalse)` 允许采集 `d -> NULL` 后，把另一比较改成 `NULL > 0`，最终为 NULL，改变 Filter 接受结果。修订前真实 native 反例记录为 **test-failure**，独立审查确认 P1；不以此前有限绿测覆盖该失败，也未通过放宽正确性断言掩盖它。

用户已明确批准最小资格保护与明确拒绝，现已在映射采集处实施：仅当源 safeToReplace 本来允许采集，且 `nullIsFalse=false`、普通 EqualTo 的 literal 为 NULL 时，抛出 UnsupportedOptimizerPath；两种操作数方向相同。正向路径、非NULL常量、EqualNullSafe、原树遍历与映射机制不变。未借用 OptimizeJoinCondition 的批准，两个决定各有独立范围。

测试保留真实 native 对原式 TRUE、固定源不合格替换式 NULL 的独立求值断言，新增实际 Rule 两方向/NOT→OR→AND 路径明确拒绝；EqualNullSafe/NULL 两方向仍按原机制替换并核验该非空负数行仍接受。修订后的规则、组合、排除/native资格及模块边界以资格保护最终记录为准。最终读报告终态与制品，不用旧候选的审查或绿测认证修订后源码。

已额外核固定 `Optimizer.scala:126–131` 确认 NullPropagation 在 ConstantPropagation 前；固定 `expressions.scala:845–914` 的 NullPropagation 在910–911对 NullIntolerant 的 NULL 子项做降低，可能先消除该依据。但固定 `Optimizer.scala:286–303` 的 nonExcludableRules 不含 NullPropagation，不能仅凭默认先后顺序保证关闭可选规则时仍有必要前置。本反例目前只证明直接 Rule/显式组合的缺口，未证明固定 Spark 默认完整流水线可达，不宣称复现了 Spark 默认 SQL 缺陷。

**后续资格待办（原 owner 即本节）：** 普通NULL等号在尚未核证的否定上下文当前明确拒绝；后续若要支持，须先给出上下文/必要规范化与可选规则关闭时的完整证明及 native 回归，不直接取消保护。上述最小适配不改变最终覆盖目标；完整默认优化组、生产接线和额外类型仍按原待办推进。


<a id="eliminate-aggregate-filter"></a>
## EliminateAggregateFilter：原常量过滤消除与 native 空聚合结果

限定 native read 的[默认服务工厂](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp)现将 `empty_aggregate` 委托现有 typed native provider，非 `NativeAggregateFunction` 明确拒绝。支持域保持为改写后仍保留真实普通聚合函数的 mixed Aggregate；单函数或全部 FALSE 改写后的无函数 Aggregate 仍按原 After proof 拒绝，不放开 group-only/global-cardinality lowering。新增默认链及 RDD/Worker 测试使用 FALSE COUNT→BIGINT 0、FALSE MAX→BIGINT NULL，并保留普通 COUNT(*)。DOUBLE SUM 在固定 DuckDB 2.0.0 中为 order-dependent，原 Before 资格继续拒绝；不能因其 FILTER 为 FALSE 跳过输入准入。集中记录中的两项失败来自此前误选 DOUBLE SUM 的测试输入；修订为 MAX 并增加 SUM 拒绝反证后，Optimizer补验的默认链通过；网络夹具另按固定源冗余Alias映射修订独立expected，网络最终补验通过，未改产品资格或映射规则。隔离复审未发现剩余可操作问题，不外推DOUBLE SUM可用。

该回调沿用[工厂调用合同](../../modules/query/native_planning/include/lemo/native_planning/catalyst_optimizer_settings.hpp)：连接必须由调用方独占、空闲且不在活跃查询或事务回调中。实际[生产 compile](../../modules/query/integration/src/native_read_planning.cpp)在 planning owner 内新建私有连接，同步完成 LP、Session、`to_rdd`；空结果 provider 完成 restore 后执行并 Complete 自己的 EmptyResult 聚合计划，不与 Worker 计算共享编译连接。直接调用工厂不获得隐式并发同步。

网络 fixture 的 grouping 输出身份按[原 RemoveRedundantAliases 合同](#remove-redundant-aliases)核对：独立 expected 来自实际 ingress Project 中满足原资格的 Alias.child Attribute，优化后 grouping 与 public result 必须同时指向该精确 ExprId；其余用户聚合 Alias 仍保原身份及名称/类型/注释。诊断定位原 `key#234` 经合法冗余 Alias 清理成为 `key#232`，此前要求该分组位置保持旧 Alias ID 的断言有误；修订后的网络结果尚待验证，不能把 expected 从优化结果自身生成。

[永久 Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/eliminate_aggregate_filter.hpp)及[实现](../../modules/query/catalyst/src/optimizer/eliminate_aggregate_filter.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:558–574` 完整对象；已完整读取同版 `EliminateAggregateFilterSuite.scala:1–89`，补核 `aggregate/interfaces.scala`、Count/Sum 初始化与 evaluate 表达式。Optimizer.scala SHA256/blob 为 `ddf6d8796aade81d27972cba01d13a0a6bdf0d3dfdd69039f3c22445f5d5f17c` / `aa972c815591879519a423c59d8d8b7c1593b21f`，suite 为 `772d48cbc9ff19f4c5af6b8b5fcc3a7233baadf3567c20307efa97d2a7a9bd16` / `19e25bc678eede9b61e4cea220269297a5e4b9be`，对固定 inventory 一致；未运行 JVM suite。

### 本批合同、消费者与独立断言依据

| 子项/触发 | 闭合条件与固定源依据 | 已实现合同、实际消费者与边界 |
|---|---|---|
| 树遍历和适用域 | 原559–560、suite77–87 | 保留 transformAllExpressionsWithPruning、AGGREGATE_EXPRESSION/TRUE_OR_FALSE_LITERAL、真实 RuleId；非根 Aggregate 同样处理。普通遍历不进入 held subquery plan，仍由 OptimizeSubqueries 负责；不增加跨作用域改写 |
| TRUE 常量 | 原561–562、suite35–53 | 只去掉 filter，保留 function 对象、mode、distinct、resultId、外层 Alias ExprId、origin/tag、关系 grouping/child/hint；不调用后端计算服务 |
| FALSE 常量 | 原563–572、suite56–87 | 源 Declarative 的 initialValues→evaluateExpression 和 Imperative 的 initialize→eval 都表示“初始化后零次更新的最终结果”。本项目既定 NativeAggregateFunction 由 DuckDB 统一拥有状态，查询级 EmptyEvaluator 交给 native_planning 恢复原定义并实际执行 native 空聚合；没有 C++ buffer/eval，也不读取 default_result 或猜NULL。FALSE前另按已批准资格要求函数确定性、参数确定且不抛错，见下文；结果保留实际DuckDB类型/annotations。结果类型或非空承诺失配明确拒绝，错误原样传播 |
| 其余过滤 | 源仅匹配两 literal，suite45–53/66–74前置折叠 | Boolean NULL、非literal foldable及无filter不匹配；需 ConstantFolding 先折叠，再由本规则消费。没有将 BOOL NULL 自动当FALSE，也未对所有谓词重算 |
| 关系/关闭优化合同 | 源只替换表达式；规则在Optimizer136、早于RewriteDistinctAggregates246 | 始终保留 Aggregate 关系及其grouping，不能换成Project改变global/grouped空输入基数。真实 RuleExecutor Once 组合消费 ConstantFolding→本规则；Optimizer 源允许的 default_batches 扩展验证排除与实际规则消费，完整默认组仍拒绝 |

原生接缝归 [NativeAggregate owner](catalyst-expressions.md#native-aggregate-functions)：[新增受控 API](../../modules/query/native_planning/include/lemo/native_planning/catalyst_aggregate.hpp)与现有实现只在需要时 restore_native_aggregate_function，再调用已有 evaluate_native_empty_aggregate。后者构造 LogicalAggregate over LogicalEmptyResult，经 DuckDB 执行、Complete、检查恰好一行和类型，不读用户输入、不执行真实聚合孩子。固定 DuckDB **2.0.0** 的 `modules/query/execution/src/operator/aggregate/physical_ungrouped_aggregate.cpp:47–81,700–719` 实际读取的状态初始化与最终回调印证由引擎完成计算/释放；未审所有内置/UDAF init/finalize。Connection 必须是调用方独占的空闲连接，不得在活跃查询或持有其事务回调锁时重入。函数定义仍不存连接、函数指针、运行态或求值API，未知provider/失效参数继续由既有restore拒绝；不按显示名恢复。

[直接测试](../../modules/query/catalyst/tests/eliminate_aggregate_filter_test.cpp)覆盖四mode×distinct×global/grouped的TRUE/FALSE分支，函数/结果/输出身份、hint/tag、原树不变与幂等；NULL/no-filter/nonliteral保持、无服务FALSE拒绝而TRUE可用、错误结果类型/非空承诺、服务异常透传、失效输入绑定拒绝。真实 DuckDB 对 Count、CountStar、Sum、Max、First、AnyValue、MinBy 七种现有定义执行空聚合，与独立 SQL `FILTER (WHERE FALSE)`（含NULL/重复输入）比较值与类型；Count为0，其余本批族为typed NULL，未将该结果推广到未知聚合。参数含可抛错Cast或volatile元信息时，FALSE在调用empty evaluator前明确拒绝；TRUE仍只移除filter并保留参数。另有原生产者销毁后的独立实例定义恢复及空聚合执行；这不是Task恢复证明。源suite组合的foldable TRUE/FALSE及Limit下非根Aggregate、真实Optimizer排除/default拒绝均有断言；另以已有 compile_native_aggregate_phase 执行 Count 的八组Complete phase对照：global/grouped×空/非空×TRUE/FALSE，核原树与改写树输出类型、值及基数一致；global空输入为1行，grouped空输入为0行。该证据是单机native phase，不代替DISTINCT多阶段、MPP或完整Worker恢复。

尚未执行测试。覆盖，随后发现下述Task参数反例，不能认证完整资格。

**剩余待办（原 owner 即本节）：** 完整默认服务安装及原顺序装配仍归[Optimizer框架](#optimizer-framework)，其余operator规则和必要批次范围仍见上方未迁列表；[OptimizeRand](catalyst-expressions.md#rand-native-prerequisite)已有永久描述与seed resolution，已有[整条优化规则候选](#optimize-rand)，但仍缺native seed/partition/重执行接缝、资格及默认接入，已核对应固定源而非借用random()。更多聚合/常量参数/UDAF、额外类型/注释、真实native init/finalize失败注入、DISTINCT多阶段和完整Worker/MPP下的空输入基数仍须补对应能力与验证，未知路径明确拒绝；不要求本批填完所有重载，也不从最终目标删除它们。现有实现覆盖上述规则与后端空结果的限定交接，Optimizer/expressions均保持移植中，生产PG/Session/Task未由此闭合。


### 已批准资格适配：FALSE 聚合参数的 Task 求值差异

首轮基础规则/native空结果报告通过后，收尾源核对与真实 native Task 反例发现：非空 VARCHAR 输入含非法整数文本，Count(Cast(text AS INTEGER)) FILTER FALSE 的现有 Complete phase 仍报转换错误；未加资格保护的源机制直接消除表达式则得到0，掩盖错误。新增“未核证参数应明确拒绝”断言失败，报告为 test-failure；此前绿测不能认证该交叉边界。该测试新增真实 native phase 交接后已登记为 IT，不是普通表达式UT。

现有 Task compiler 将编译后的参数及FILTER交给原生 LogicalAggregate。固定 DuckDB2.0.0 `modules/query/execution/src/physical_plan/plan_aggregate.cpp:249–253,313–355` 把参数和FILTER都提到聚合下方 PhysicalProjection，前者先求值；`physical_projection.cpp:47–51` / `expression_executor.cpp:85–93` 执行投影后，聚合阶段才读FILTER。故 `physical_ungrouped_aggregate.cpp:225–238` 的filter-before-child表面次序不能证明原参数短路，彼时children已是投影引用。所核文件与固定归档字节一致。未穷尽全部DuckDB优化形状，不外推任意表达式都会有该错误；本批已用现有native phase对列Cast非空输入核证具体触发。

用户已明确批准并已实施最小资格适配：仅FALSE消除前要求函数确定性、每个参数确定且不抛错，否则抛 UnsupportedOptimizerPath；TRUE结构分支及原生空聚合机制不变。真实native参数转换反例原样保留，测试断言原Task仍报错、本Rule明确拒绝且不进入empty evaluator；volatile负例为纯元信息fixture，未伪造native Rand计算或声称验证volatile执行。原生初始化/finalize等服务错误仍向上传播，不将其变成NULL或跳过；更新资格不要求kernel本身一概nonthrowing，因为其update异常与FALSE的零次update不是同一条件。

Task FILTER求值/条件参数规范化的完整适配后续归本节及[原native聚合Task owner](spark-plan.md#native-aggregate-phase)：须证明错误/稳定性/关闭优化路径、原生计划组成和真实参数求值后，才放开被拒域。当前未改变底层计算或错误时机，也未从最终覆盖目标删去这些函数分支。完整默认组仍拒绝，尚未安装生产入口；不把本批限定合同升级为Optimizer/expressions整模块或生产集成闭合。


<a id="remove-redundant-aliases"></a>
## RemoveRedundantAliases 与原 RewriteSubquery 七规则装配

[永久Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_redundant_aliases.hpp)及[实现](../../modules/query/catalyst/src/optimizer/remove_redundant_aliases.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:593–712` 完整对象；已完整读取 `RemoveRedundantAliasAndProjectSuite.scala:1–241` 的13个主题、原批次262–269及SQLConf5337–5344。另核QueryPlan/AttributeSet/AttributeMap当前合同；六份源SHA256/blob对固定inventory一致。suite SHA256/blob为 `f8fe14bc1e362efd9288dd534e7284439b1c8aaa42f3dca4129b6becb79fb8c6` / `552a638f6e6142ff7b3b65288a964670a7a587c1`；源码核对不表示运行JVM suite。

### 限定合同、真实消费者与预期依据

| 子项 | 闭合条件/固定源依据 | 本批实际合同与边界 |
|---|---|---|
| Alias资格及属性映射 | 原599–619；suite40–85 | 只去同名 Alias(Attribute)，metadata须为空或等于child metadata；同时检查child和Alias自己的输出身份是否excluded。旧新output按顺序zip，semanticEquals相同不入映射，AttributeMap按完整ExprId索引；不能按名字、指针或仅ID编号处理 |
| Subquery/Join/Union | 原629–668；suite87–105、123–132 | Subquery加入原child.outputSet保护出口，经现有copy保留correlated与本地alias_projection_options。Join先左后右：左排除旧右输出，右排除新左输出；条件映射直接用新Attribute。Union首孩子加其outputSet，后续孩子减去原首孩子outputSet；不并行化依赖顺序，不把所有孩子统一保护或统一删除 |
| 普通节点/顶层清理 | 原670–707；suite107–120 | 先递归孩子并收映射，再改写本节点属性且恢复引用处旧name；仅Project/Aggregate/Window清理每个顶层Alias。Aggregate grouping与Window partition也处理，SortOrder内嵌Alias不被递归“顺手”删除。Alias无ALIAS子树直接返回；源手工递归不调用RuleId，未为它添加伪registry项 |
| 子查询引用保护开关 | 原671–681；suite135–240；SQLConf5337–5344 | 任意深度收集普通expression children内SubqueryExpression.references，不进入held plan；默认true。查询快照可传false，复现源outerAttrs/joinCond改写及可能碰撞的身份，而非静默“修复”配置关闭后的源行为。源关闭保护案例本身可在后续Join中冲突，不作为合法SQL/可执行计划证明 |
| 原七规则批次/关闭优化 | 原262–269、真实Optimizer排除机制 | 原RewriteSubquery Once现在顺序构造 RewritePredicateSubquery → PushPredicateThroughJoin → LimitPushDown → ColumnPruning → CollapseProject → RemoveRedundantAliases → RemoveNoopOperators；原服务为查询级snapshot/collaborator，非调用方规则替换槽。真实扩展入口调用该原batch factory，验证alias-only Project消除、关联EXISTS→Join、规则排除及保护开关传递；完整默认组仍在Operator Optimization等必要组明确拒绝 |

`OptimizerServices` 仅新增已迁规则所需的 PredicateSubqueryRewriteOptions、LimitPushDownOptions、NestedColumnAliasingOptions、CommutativeOptions和源保护bool快照，沿[原框架](#optimizer-framework)单向交接，不引入数据计算、Stage/Gather或中间物化。查询组合方须提供一致配置和真实native binder/评估能力；字段存在不是生产Session已安装。所消费各Rule的额外native资格与未支持路径仍归其原owner，不能通过装配七条规则忽略其门禁。

[直接测试](../../modules/query/catalyst/tests/remove_redundant_aliases_test.cpp)验证源码13主题的基本身份合同：全/部分同名Alias、列顺序、真实native Add计算列保留、metadata新增/相同/显式空、Aggregate grouping/输出与原生Sum描述保留、Window顶层/partition清理而SortOrder内部保留、自连接顺序、Join hint/type及名称映射差异、Union首孩子/后续excluded减法、Subquery出口保护及内部非输出Alias清理、held ScalarSubquery不穿透、直接/CaseWhen包裹Exists保护开关。实际SourceBatch为源FixedPoint(50)三规则 PushProjectionThroughUnion→本Rule→RemoveNoopOperators，验证原Union推投影组合；Project删除由组合完成，不归成本Rule单独能力。Window是固定suite对应的规划形状，不宣称已有其Task行计算。

[既有框架测试](../../modules/query/catalyst/tests/optimizer_framework_test.cpp)同步核原batch的名字、策略和真实规则组构造，从missing列表移出本组，保留其它必要组拒绝。新测试另对原七规则Once逐项核顺序并实际消费关联EXISTS，使用真实DuckDB比较/First/Add绑定服务；所有身份/作用域测试是LP与优化组合，不是SQL或完整native Task数据执行。原指针不变/计划tag、非别名名保留、空输入拒绝及实际Optimizer排除已有断言。

修正直接include和现有公共调用，删除对内部getter的依赖；Subquery本地选项保留由现有copy实现静态核对，未扩大公共API。不能把actual改写范围放宽。

**待办及最终范围（原owner即本节及其链接）：** QueryExecution/生产Session对一致SQLConf与native服务的完整安装、所有七规则的更多嵌套/typed能力/错误组合、真实原生Task数据/窗口及多机验证仍待闭合；保护关闭后源允许的身份碰撞由后继校验/既有scope约束处理，不将其默认为可执行输入。完整Operator Optimization其余未迁规则（见上方清单）及其它必要批次仍为主干阻塞，LP/Optimizer继续移植中。此处闭合的是原Alias机制与七规则装配/上述实际组合，不缩小既定默认SQL、关闭优化、错误/取消/恢复的最终目标，也不要求先补完额外函数/类型重载才能继续下一主干模块。


<a id="remove-redundant-aggregates"></a>
## RemoveRedundantAggregates：冗余聚合与真实 distinctKeys 消费

[永久 Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/remove_redundant_aggregates.hpp)及[实现](../../modules/query/catalyst/src/optimizer/remove_redundant_aggregates.cpp)逐段对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `RemoveRedundantAggregates.scala:30–68`；完整读取该文件及同版 `RemoveRedundantAggregatesSuite.scala:1–311`，后者20个测试以 FixedPoint(10) 运行本规则→RemoveNoopOperators。源码 SHA256/blob 为 `6d3cb5ccdc3ec1de133c4058fdd37d20f392020b6149ccaf295ee6ff27e8bf72` / `b4602d0ddcc93ef395b320df7e5d52fe2f9d06fb`，suite 为 `e3a44559280ff0f8d4d3ea0a2b5903057c2a98ee411e3b19336cb178e8290235` / `40b3d36d4bfc75aa052cdecbec3b78982492c95b`，与固定 inventory 核对；未运行 JVM suite。

| 子项/触发 | 完成条件及独立依据 | 当前合同与真实消费者 |
|---|---|---|
| 上下层 Aggregate | 源33–35、41–63：上层无重复敏感聚合，仅引用下层确定性非聚合输出，且下层非全局聚合 | 保留 AGGREGATE pruning、真实 RuleId、bottom-up 和条件短路顺序；只将上层引用的下层输出放入 Project，保留上层 grouping/输出/hint/ExprId、复制 tag/origin，不修改原树 |
| 重复敏感性 | 源66–67、suite Count/Max/countDistinct：非 DISTINCT 且非 duplicate-agnostic 才敏感 | 复用 EliminateDistinct 与真实 NativeAggregateFunction 的 DuckDB distinct_dependency 事实；过期绑定不授予资格。原生 Count 保留下层，Max 与明确 DISTINCT 走原机制，不自造 C++ 聚合计算 |
| 已知唯一性 | 源36–38、SPARK-36194：groupOnly 且 child.distinctKeys 包含 grouping 子集 | 实际消费已有 Aggregate/Project/Semi/Anti distinct-key visitor、ExpressionSet 和查询级开关；生成 Project，投影消除归原后继 RemoveNoopOperators。未证明唯一性时保持原树，不增加 Gather |
| 下层 global 与空输入 | 源57–63、SPARK-53155：即使上层 Max 忽略重复也不能删下层全局聚合 | 独立保留 global guard；真实 DuckDB 空输入与非空输入均验证常量全局聚合仍产生一行。与 PropagateEmptyRelation 的直接组合不越过该保护 |
| 查询配置与默认门禁 | 原规则身份/排除与现有框架合同 | 构造器持有 DistinctKeyOptions/AliasProjectionOptions；新 Project 保留 candidate_limit、清除旧 native ordering proof。实际 RuleExecutor/Optimizer 扩展消费本规则；完整默认 Operator Optimization 仍拒绝组装，没有将本规则单独冒充完整默认组 |

[直接测试](../../modules/query/catalyst/tests/remove_redundant_aggregates_test.cpp)覆盖未引用下层 Count、多个聚合层、确定性 Add 分组别名、上层非确定性输出与下层非确定性输出的不同资格、重复敏感 Count/原生 Max+DISTINCT、引用下层聚合结果、Semi/Anti 及别名/输出子集、丢失分组键/不是子集、禁用 distinct-key 传播（使用未缓存的独立计划）、过期 native 绑定、输出身份/hint/tag/不可变树、查询选项、真实 Optimizer 排除和默认组装拒绝。非确定性负向节点仅为规划分类夹具，不声称已实现 Rand；PythonUDAF 不在本批实现域。

原生组合夹具将 LocalRelation 输入、Project 与上下层 Aggregate 直接组装成**完整 DuckDB 原生计划**，聚合调用既有 `compile_native_aggregate_phase`，没有普通算子间导出/导入/物化。四种形状（Max 可删下层、Count 不可删、child key 可删上层、global 下层必须保留）各在重复/NULL 的非空输入和空输入上比较改写前后完整结果行袋；global 另用固定 `1` 单行预期作独立断言。该夹具是进程内真实聚合阶段组合，不是 Worker/分布式 Task/PG 默认 SQL 的证明；DISTINCT 只核规则结构资格，未绕过其 planner 域准备去执行未经准备的 DISTINCT。

改用固定 DuckDB 2.0.0 实际 QueryResult 公共 API，未放宽断言或改动依赖。不能代替本批新规则最终制品验证。

**暂缓细节与完成条件（本节为原 owner）：** 原 suite 的完整已分析 Rand/PythonUDAF、更多带条件及多层 Semi/Anti/折叠输出组合、所有类型/UDF 的 native 重复资格、DISTINCT 多阶段真实执行与 Worker/PG 默认配置交接尚未验证；按对应表达式/聚合/Task owner 补齐并提供真实消费者和范围匹配证据后关闭。Rand 主干资格依赖仍见[原生前置](catalyst-expressions.md#rand-native-prerequisite)。本批闭合上述规则双分支及限定真实组合，Optimizer **仍为移植中**，其余10条 operator 规则和其它必要批次仍阻塞默认装配；不降低完整迁移及旧链退出条件。


<a id="generate-optimization"></a>
## GenerateOptimization：count-only 展开输入剪裁

[永久 Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/generate_optimization.hpp)及[实现](../../modules/query/catalyst/src/optimizer/generate_optimization.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala:2532–2562` 完整对象；完整读取同版 `GenerateOptimizationSuite.scala:1–81` 两个测试及其真实 FixedPoint(100) `[ColumnPruning, CollapseProject, GenerateOptimization]` 组合。Optimizer.scala SHA256/blob 为 `ddf6d8796aade81d27972cba01d13a0a6bdf0d3dfdd69039f3c22445f5d5f17c` / `aa972c815591879519a423c59d8d8b7c1593b21f`；suite 为 `85e30cff33f17b3de3e1ee2fe4dadf8207c7bca1c8c864eb8ab1bc06dac2bf40` / `7d67284e46f01e68bba2ad230883a99d04e26616`，核对固定 inventory。补读 generators.scala:336–425 与 complexTypeExtractors.scala:162–205 的 schema/NULL/长度合同，不复制其 JVM 计算；未运行 JVM suite。

| 子项/触发 | 完成条件及独立断言依据 | 实际合同、消费者与适配 |
|---|---|---|
| 匹配/遍历 | 源2533–2538：Project references 必须为空、直接孩子为 Generate、generator 为真实 ExplodeBase、多字段结构体数组 | 原 transformDownWithPruning、PROJECT+GENERATE 同时 pruning、真实 RuleId；Explode/PosExplode 进入，Inline/MAP/普通元素/单字段结构数组和有任何列引用均不进入；不按名字匹配，不引入 Gather |
| 字段选择与提取 | 源2540–2546：最小 defaultSize，同大小保留原字段顺序；GetArrayStructFields 保留数组长度，containsNull 合并元素/字段事实 | 复用永久 GetArrayStructFields 和 TypeAnnotations。默认大小按既有 EstimationUtils 的 DuckDB TupleDataLayout.GetDataWidth 只读事实估算，使用严格小于更新维持稳定首选；属于原生类型成本适配，复杂类型可能与 Spark 选择不同字段，不保证相同物理字段或性能增益。LIST 与固定 ARRAY 都沿既有数组适配进入，未知注释保守为 nullable；原生不支持的布局错误传播 |
| 生成列 schema | 源2549–2557：由新 elementSchema 生成属性，保留旧 ExprId/name，检查 zip 后长度不减 | 输出类型、nullable、metadata、嵌套注释及空 qualifier 来自新 schema；通过既有 map_expressions/with_new_children 复制保留 origin/tag、outer、qualifier、unrequiredChildIndex、child 与上层投影配置。C++ 以始终生效检查承接源 assert，不因 Release 构建放行输出数量缩短 |
| 原规则组合/配置 | suite41–79 和原 Optimizer 排除合同 | 真实 ColumnPruning→CollapseProject→本规则执行 count-only 聚合，提取投影进入 Generate 孩子、上层生成列不再被引用；需要结构体输出时保持原结构类型。负向消费者采用真实 native First，不把它称为已实现 collectList。真实 Optimizer 扩展/排除消费本规则，默认完整 Operator Optimization 仍拒绝，不用规则子集冒充完整组 |

[直接测试](../../modules/query/catalyst/tests/generate_optimization_test.cpp)对 Explode/PosExplode×outer×containsNull×field nullable 的结构合同、输出身份/schema/metadata、复制选项/tag、不修改原树、稳定同大小首字段、固定 ARRAY、负向匹配、非法输出数量、幂等、真实批次组合、排除及默认门禁给出断言。原生数据夹具由永久表达式 compiler 构造原数组/提取字段数组，接**完整 DuckDB LogicalUnnest→常量 Project** 原生计划，分别断言 NULL LIST/空 LIST 为0行、含 NULL struct/重复元素为3行、固定 ARRAY为2行，且每行常量均为1；没有普通算子之间的导出/导入/物化。它验证该剪裁的数组长度和普通 UNNEST 行袋，不是完整 Generate/PosExplode/outer Task lowering。

固定 DuckDB **2.0.0 / d54cbbe3df** 的 `bind_unnest_expression.cpp:263–276` 在 ARRAY 输入调用 AddArrayCastToList，`physical_unnest.cpp:85–107` 按 LIST 子 Vector 访问；本夹具按同一前置要求通过既有原生 cast 服务绑定 ARRAY→LIST，未修改 DuckDB，也未将裸 ARRAY 强塞入 PhysicalUnnest。既有 GetArrayStructFields 的类型/原生 lambda 与 NULL/选择向量/大数组证据仍归[表达式 owner](catalyst-expressions.md)，不重复重跑其全部邻接测试。

两个原始 crash.ips 分别随失败报告保留。

**暂缓及完成条件（原 owner 为本节和所链接 owner）：** 原 suite collectList 聚合需其永久 native 描述/绑定后补完整组合；复杂/扩展类型布局与完整原生提取域、嵌套/大批量展开的附加组合、真实 PosExplode 位置与 outer 空/NULL 输出数据、完整 Generate Task lowering/取消/恢复、PG/生产 Session 接线仍待按[生成器表达式](catalyst-expressions.md#collection-generators)、[Generate 节点](catalyst-logical-plan.md#generate-node)和 Task owner 完成。未支持类型和 Task 路径明确拒绝，不靠普通算子物化或旧链回退。本批完成原规则机制与上述限定消费者，不缩小父模块：Optimizer 仍为移植中，其余10条 operator 规则及其它必要批次仍阻塞默认装配。


<a id="subquery-preparation"></a>
## 原单行子查询、嵌套 MAP 关联提取与两个默认批次

固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 为唯一底稿；实际完整读取 `subquery.scala:1099–1162` 的 OptimizeOneRowRelationSubquery、`PullOutNestedDataOuterRefExpressions.scala:1–136`、`OptimizeOneRowRelationSubquerySuite.scala:1–204`。另核 Optimizer.scala:203–212 原顺序、SQLConf.scala:4056–4071/4084–4092 的三个配置及默认true，读取 core SubquerySuite.scala:2525–2569 的 SPARK-40615 MAP 关联场景和2580附近SPARK-40800的开关/数组排序例；未全文审计该core suite或运行JVM测试。未定位到专属PullOutNestedDataOuterRefExpressionsSuite，不能将core SQL场景当作该专属suite已运行。

| 文件 | SHA256 | git blob |
|---|---|---|
| optimizer/subquery.scala | `b17f0c36ca0bee05d44cb290af5983cf6b65a60f96f01a01e2e49e5655fb9999` | `378081221c8c17780006aa5b0c81feccf8122c3d` |
| optimizer/PullOutNestedDataOuterRefExpressions.scala | `3700874dd9b3a80a749ca49e8de5058e1202560ae35a1a1cd06348e3b2d8950b` | `c46e75c3b37b56aa31492e8dff6a6c5f2a9a7e70` |
| optimizer/OptimizeOneRowRelationSubquerySuite.scala | `953f0b3e71a0252268845925320f77ae19dd3dd746dca28610a886378ed2c8ed` | `a7f7cc1a9fbcaab2cd9499a8e870eeac49389ee7` |

三个文件均与固定 inventory 核对。实现为[单行规则及原OneRowSubquery extractor](../../modules/query/catalyst/src/optimizer/optimize_one_row_relation_subquery.cpp)、[MAP提取规则](../../modules/query/catalyst/src/optimizer/pull_out_nested_data_outer_ref_expressions.cpp)，永久接口与查询配置见[单行头文件](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimize_one_row_relation_subquery.hpp)、[提取头文件](../../modules/query/catalyst/include/lemo/catalyst/optimizer/pull_out_nested_data_outer_ref_expressions.hpp)及[OptimizerServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer_services.hpp)。类型/函数/计算继续由既有DuckDB compiler承担，没有新增执行阶段、值内核或传输协议。

| 子项/触发 | 闭合条件及固定源独立依据 | 当前合同/实际消费者 |
|---|---|---|
| OneRowSubquery | 原1101–1115：先EliminateSubqueryAliases，再按alwaysInline做CollapseProject；仅接受Project→OneRow、Generate→OneRow、Project→Generate→OneRow | 保留独立extractor与源配置；不以maxRows<=1或“一行数据”猜测代替节点形状，非确定性producer仍受CollapseProject保护。额外复制许可开关不绕过确定性保护 |
| scalar/lateral重写 | 原1127–1151：显式transformUpWithSubqueries；检查原right/s.plan中的嵌套关联子查询及joinCond，scalar还要求Project→OneRow单列 | scalar替换为stripOuterReferences后的输出表达式，单列断言始终生效。lateral保留Project/Generate/Project+Generate三个分支，剥OuterReference、将完整Generate移动到left；有ON或内部joinCond、不可优化嵌套相关式均不内联。不将Generate分支称为原生Task已实现 |
| MAP提取与作用域 | 原PullOut:79–119：只在UnaryNode、PLAN_EXPRESSION+OUTER_REFERENCE+EXTRACT_VALUE下改写；只匹配直接OuterReference为child且无inner references的GetMapValue | 每个宿主独立canonical表达式→Alias表，同表达式跨子查询复用；不同ExprId的同名MAP不合并。strip后的表达式在下方Project计算，子查询内改为OuterReference(Alias输出)，重新getOuterReferences并更新outerAttrs，保留原表达式身份/hint/其它字段。DPP按intrinsic DYNAMIC_PRUNING_SUBQUERY pattern保留原skip，具体DPP描述/生产输入尚无证据，不声称完成其运行域 |
| 投影与真实后继 | 原PullOut:120–133：child.output+新属性的下投影、plan.output恢复的上投影 | 原子节点经既有不可变copy/表达式访客保留字段/origin/tag，新增Project消费查询AliasProjectionOptions并清旧native ordering proof；提取属性由真实PullupCorrelatedPredicates/DecorrelateInnerQuery消费，已产生join conditions，不只是构造孤立Alias。Binary Join宿主、inner key引用及其它ExtractValue仍按原匹配保持原树，不扩大规则域 |
| 默认组合与查询配置 | Optimizer.scala203–212，SQLConf三个默认true，Subquery必须FixedPoint(1) | 原Pullup Correlated Expressions/Once安装 `[OptimizeOneRowRelationSubquery, PullOutNestedDataOuterRefExpressions, PullupCorrelatedPredicates]`；原Subquery/FixedPoint(1)安装 `[同owner OptimizeSubqueries, OptimizeOneRowRelationSubquery]`。配置与native collaborators由查询OptimizerServices持有，无调用方替代RuleList；复用原CollapseProject/alias快照并新增decorrelation/pullup参数。其它缺失必要组仍拒绝，默认全链未开放 |

[直接测试](../../modules/query/catalyst/tests/subquery_preparation_test.cpp)按原单行suite的Once单行→Pullup/FixedPoint(10) CleanupAliases组合检查标量与嵌套投影、别名剥离、nested held plan递归、原生Add、alwaysInline true/false（独立查询树）、非确定性producer负向、过滤/内部joinCond/ON/嵌套相关式的保护，以及Inner/LeftOuter/Cross的纯Project分支、裸/投影Generate移动。MAP覆盖canonical复用、同名不同ExprId、outer-key/inner-key区分、原output恢复、outerAttrs/refs更新、禁用及Binary Join负向，并实际执行上述默认Pullup原三规则组合。原Subquery真实批次通过测试Host的同owner递归消费树，不是全默认Optimizer；既有框架测试同步从missing列表移出两组，该批当时核18个可构造非扩展组（含FinishAnalysis），现已由下节Infer Filters扩至19；完整Operator Optimization等其它组的门禁仍保留。

原生值验证对优化后多层单行相关表达式直接调用既有compiler/ExpressionExecutor，与固定DuckDB独立SQL `SELECT (SELECT a+b)` 的完整值/NULL/重复外层行逐行比较；不在C++求值。它验证内联后native表达式消费者，**不是PG/Worker默认SQL入口、完整Task或MAP原生关联Join的端到端验收**；Generator分支是LP结构证据。原suite中完整Analyze/TVF/array_sort/Rand/UDF组合没有据此通过。

现已统一为本批实际测试目标，不归因于依赖环境。报告与制品分别保留，不拼成默认全链通过。

**主干剩余和暂缓完成条件（本节为原owner）：** 两组原装配及上述限定真实消费者已接，Optimizer仍移植中；完整Operator Optimization/其它必要批次、默认Analyzer、Session/QueryExecution配置安装及生产调用仍阻塞基础边界。更多函数/类型、复杂MAP值/嵌套ExtractValue、DPP具体描述、完整TVF/Rand/数组排序及生成器Task、原生MAP关联Join/NULL空输入/标量多行错误、关闭可选优化的完整SQL和取消/恢复验证留对应[表达式](catalyst-expressions.md)、[去关联](#decorrelate-inner-query-apply)、[Task](spark-plan.md#native-task-iterator)原owner；有实际producer→消费者及范围匹配验证后关闭，不以本批替代父模块验收。普通算子不增加强制导出/导入或物化，不通过Gather或旧链静默回退掩盖缺口。


<a id="replace-except-with-filter-qualification"></a>
## ReplaceExceptWithFilter：源规则与原生残留 Filter 资格

**状态：完整规则对象及原七规则批次已实现，限定规则/原生结果验证通过。** 此节拥有源码对照、原生反例、资格适配及剩余边界。固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `ReplaceExceptWithFilter.scala:1–118` 完整对象及 `ReplaceOperatorSuite.scala:1–299` 已读取；后者包括原 FixedPoint(100) 五规则、五种Filter/Project形状、右过滤引用列不在左输出的负向、SPARK-26366 NULL/空IN及非确定性场景，未运行JVM suite。另读固定 Optimizer.scala 的 CombineFilters 全对象及 Replace Operators 原七规则顺序、SQLConf 的 replaceExceptWithFilter 默认true。

| 固定文件 | SHA256 | git blob |
|---|---|---|
| ReplaceExceptWithFilter.scala | `71dda881dedbaa8368bd74a04d386a2836961ef6d7ca5aaf95931d805cef425a` | `3d249fde0e8021520e8f189baa05e08f92c1ac97` |
| ReplaceOperatorSuite.scala | `312fea78049d56cd63ba15fe32148417defff48536b8f78c19d7be48d672d881` | `cb9577e050d045d292b3bc04837ed6c2fdd14056` |

固定源的必要机制：仅非ALL Except、右侧Filter或Project→Filter；左输出名必须唯一，左右普通计划内不能含SubqueryExpression；跳过顶层Project/Filter后，用原投影的sameResult判同源；右Filter经CombineFilters至固定点，仅在其condition确定时按左输出的**精确名称**映射AttributeReference；缺输出名时不改写；新条件为 `NOT(COALESCE(condition,FALSE))` 并包Distinct。不能将同源、完整ExprId、NULL及错误边界简化成表名/指针/单纯同类型。

### 已核证反例与证据范围

源 `CombineFilters` 只把确定且不抛错的上层合取项合入确定的下层；上层CAST可能抛错时，两个Filter可以合法达到不再变化的固定点。`ReplaceExceptWithFilter.scala:53` 仍只读最外Filter.condition，`nonFilterChild` 则跳过整条Filter链，因此可能在构造候选时遗漏下层条件。

[已登记原生反例测试](../../modules/query/catalyst/tests/replace_except_qualification_test.cpp)使用实际NativeLocalRelationData两行 `(0,'1'),(1,'2')`、fresh属性实例及类型对齐的非ALL Except，并核带原投影的sameResult。真实DuckDB绑定给出 `i>0` 确定/不抛错、`CAST(s AS INTEGER)>0` 确定/可能抛错；实际CombineFilters固定点仍为两层。测试只复刻固定源该段**候选构造**（最外条件、左输出名映射、Coalesce/Not），不安装生产Rule。

| 输入/计划 | 独立预期与实际结果 |
|---|---|
| `t EXCEPT (SELECT * FROM t WHERE i>0 AND CAST(s AS INTEGER)>0)` | 独立DuckDB SQL保留 `(0,'1')`，测试以这一完整单行行袋作预期 |
| 源式候选 `DISTINCT(Filter(NOT(COALESCE(CAST(s AS INTEGER)>0,FALSE)),t))` | 永久表达式compiler→完整DuckDB原生Filter→Distinct计划返回空行袋，丢失合法结果行 |

候选直接由DuckDB原生Binder生成固定输入、编译后的表达式及LogicalFilter/LogicalDistinct组成，Distinct目标按固定 DuckDB 2.0.0 plan_distinct.cpp 要求提供全部输入列，没有逐值C++求值或普通算子间导出/导入/物化。测试通过表示**反例及前提得到验证**，不表示缺陷实现通过验收，也不表示规则已迁。未运行固定JVM规则、完整Spark默认流水线或PG/Worker路径，不能据此称已证实Spark默认SQL缺陷。

未为维护进度表扩展回归或运行JVM/SQL全套。

### 原生资格适配与验证边界

[ReplaceExceptWithFilter](../../modules/query/catalyst/src/optimizer/replace_operators.cpp)保留固定源的非ALL/右Filter形状、投影同源判定、左输出名唯一、子查询拒绝、确定性、精确名称映射及Coalesce/Not/Distinct。沿现有Rule/SQLConfHelper读取typed `spark.sql.optimizer.replaceExceptWithFilter`（默认true），配置关闭时返回原计划，由随后ReplaceExceptWithAntiJoin继续必要降低。生成表达式复用原生绑定事实及现有compiler，不实现值计算。

必要差异：CombineFilters收敛后若根Filter的child仍为Filter，本规则返回原Except；不丢弃内层条件，不自行把残留条件拼成And，不改变求值次序。真实绑定或计划损坏仍传播错误，不作为优化不适用吞掉。此资格适配与完整源对象一起装入原ReplaceIntersectWithSemiJoin之后、ReplaceExceptWithAntiJoin之前；七规则及配置固定点由正式Optimizer工厂拥有，取消原限定read profile才可构造该组的限制。非 ALL 整数集合的 read 准入与实际 NULL-safe 键槽后继源码见[集合键 owner](spark-plan.md#native-null-safe-set-keys)；该接线未运行验收，不以规则夹具替代生产EXCEPT证据。

验证设计：规则测试覆盖原五种Filter/Project形状、fresh ExprId映射、NULL保护、ALL/不同源/重复名字/缺输出映射/子查询/非确定性拒绝及配置关闭后的AntiJoin；原生夹具保留残留Filter反例，并增加真实规则输出经compiler→DuckDB Filter/Distinct与独立EXCEPT完整行袋比较，覆盖NULL、重复行、全NULL与空输入。框架测试核七规则原顺序及配置固定点。未运行固定Spark JVM suite。

剩余边界：完整集合SQL/Task准入、额外类型与比较等价域、错误/取消/恢复组合仍归[集合降低](#set-operation-lowering)、[表达式](catalyst-expressions.md)与[Task owner](spark-plan.md#native-task-iterator)。本增量闭合规则和批次，不新增执行阶段或协议，不宣称完整Optimizer或生产集合链完成。

<a id="infer-filters-from-generate"></a>
## InferFiltersFromGenerate 与原 Infer Filters 批次

[永久 Rule](../../modules/query/catalyst/include/lemo/catalyst/optimizer/infer_filters_from_generate.hpp)及[实现](../../modules/query/catalyst/src/optimizer/infer_filters_from_generate.cpp)对应固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `Optimizer.scala` 中完整 InferFiltersFromGenerate 对象（1445起）；完整读取同版 `InferFiltersFromGenerateSuite.scala:1–124`，其源执行器为 Once 单规则，三种生成器的正向/重复/outer/foldable/JSON/UDF/CreateArray/CreateMap负向场景已逐项核读。Optimizer.scala SHA256/blob 为 `ddf6d8796aade81d27972cba01d13a0a6bdf0d3dfdd69039f3c22445f5d5f17c` / `aa972c815591879519a423c59d8d8b7c1593b21f`；suite 为 `8cbc03f544db114ccac35e026d0af5ba66f42d64f086721a7225fb37d9f29bec` / `794e2e07dcebbe9c53e562a4894a749262814b6c`，与固定 inventory 核对；未运行JVM suite。原批次顺序为 Once `[InferFiltersFromGenerate, InferFiltersFromConstraints]`，继续保留原 Once 幂等检查例外，不改成FixedPoint或改变规则遍历。

| 子项/触发 | 固定源独立合同及完成条件 | 当前实现和真实消费者 |
|---|---|---|
| 生成器匹配/输入资格 | 原对象仅非outer的ExplodeBase/Inline；一元输入且只能Attribute，避免重复昂贵/抛错表达式 | 保留bottom-up GENERATE pruning，源未传ruleId，C++同样使用unknown_rule_id。Explode/PosExplode/Inline走原匹配；outer、非Attribute、真实Stack均不改；不是按名字猜类别，不把任意生成器视为可推导 |
| 非空/非NULL候选 | 原构造 `IsNotNull(input)` 和 `Size(input)>0`，减去child.constraints，只合取剩余项后放到Generate孩子 | 复用永久Size/Null/GreaterThan/ExpressionSet及原约束缓存；同源配置进入ConstraintOptions、conjunction、projection与NULL-preserving Size合同。比较由查询native collaborator绑定，必须保留原GreaterThan/两操作数及有效绑定；缺失、改义或native错误显式拒绝/传播，不插空条件 |
| 原约束消费者 | 已有约束去重，两候选全有则原树不变，部分已有则只补缺项 | 实际消费LocalRelation/Filter约束。新Filter保留查询candidate_limit并清旧native ordering proof，Generate经with_new_children保留字段/输出身份、qualifier、unrequired index、origin/tag；不新增Gather或算子间物化 |
| 配置与批次 | 固定Optimizer原Infer Filters/Once及其幂等例外；关闭约束传播只关闭第二条规则的推导 | [默认批次](../../modules/query/catalyst/src/optimizer/default_batches.cpp)真实安装原两规则，使用[OptimizerServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer_services.hpp)的共享约束/投影/合取快照和native comparison服务。ConstraintPropagation=false时第一条仍按源推导，Once例外仍有效；规则排除也有实际消费者。19个非扩展组可构造不表示完整默认链可执行 |

### 原生 Size 复用与实际验证边界

固定 DuckDB **2.0.0 / d54cbbe3df** 的 `extension/core_functions/scalar/map/cardinality.cpp` 已实际读取：CardinalityBind 接受 MAP、LIST、ARRAY；ARRAY经原生cast转LIST，向量化kernel读取原生list entries的长度，NULL传播；本项目现有Size编译再以原生cast承接INTEGER返回域，legacy以原生Coalesce得到-1。初始“数组必须新增array_length分派”的猜测已被固定源码否定，**没有修改Size、native compiler或DuckDB**。Size的INTEGER溢出边界和throwable保守合同继续归[集合表达式owner](catalyst-expressions.md#collection-constructors-and-size)，不能据常见短数组测试宣称覆盖所有native长度。

[直接测试](../../modules/query/catalyst/tests/infer_filters_from_generate_test.cpp)覆盖原三种生成器、约束全部/部分去重、幂等、outer及非Attribute拒绝、foldable/CreateArray/计算别名负向、真实Stack不匹配、查询选项/字段/标签保留、缺比较服务/返回错误比较/native异常传播、原Once两规则顺序和实际执行、正常规则排除、独立查询树上的约束传播关闭及Once例外。没有构造假的JSON/UDF具体节点来凑上游用例数量，原JSON/ScalaUDF完整描述与Analyze组合仍为待办。

真实数据夹具以NativeLocalRelationData持有4行结构体数组：NULL、空数组、含一个NULL struct、两个相同struct；新增谓词由既有compiler/ExpressionExecutor计算，两个Size模式均独立断言 `[false,false,true,true]`。再构造完整DuckDB输入→可选Filter→UNNEST→常量Project原生计划，改写前后每行均为1且都恰好3行，证明NULL元素和重复不被误删；无逐值C++求值或普通算子间导出/导入。另核固定ARRAY/MAP的既有cardinality绑定产生真实native正数谓词。该证据是进程内原生谓词/普通UNNEST组合，**不是完整Generate/PosExplode/Inline Task lowering、位置/字段展开、PG/Worker或MPP验证**；三种生成器的LP合同与普通UNNEST数据证据分述。

[框架测试](../../modules/query/catalyst/tests/optimizer_framework_test.cpp)同步从missing列表移出Infer Filters，核原组名、规则数及现有其它必需组拒绝。完整Operator Optimization等仍有缺口；Replace Operators当前实现归[规则owner](#replace-except-with-filter-qualification)；ReplaceExcept资格适配及验证边界归[原节](#replace-except-with-filter-qualification)。

未重复相邻整个表达式/生成器回归，未用daily旧制品代替新规则测试。

**待办与闭合条件（本节及链接原owner）：** Source JSON/UDF等永久表达式/前端分析组合、更多native类型/长数组及错误边界、完整生成器Task/PosExplode位置/Inline字段/outer语义、生产会话SQLConf/native服务安装和关闭优化的完整SQL/取消/恢复仍待按[表达式](catalyst-expressions.md#collection-generators)、[Generate节点](catalyst-logical-plan.md#generate-node)、[完整Task](spark-plan.md#native-task-iterator)原owner补齐。未知函数/类型/Task路径继续明确拒绝；必要真实producer→consumer及范围匹配证据齐全后关闭。本批完成原推导机制及限定真实两规则消费者，Optimizer整体仍为移植中，不缩小最终生产切换和旧链退出范围。


<a id="push-extra-predicate-through-join"></a>
## PushExtraPredicateThroughJoin：必要条件抽取与原 ON 保留

[规则描述](../../modules/query/catalyst/include/lemo/catalyst/optimizer/push_extra_predicate_through_join.hpp)、[实现](../../modules/query/catalyst/src/optimizer/push_extra_predicate_through_join.cpp)逐项对应固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整 `optimizer/PushExtraPredicateThroughJoin.scala`；必要依赖 `expressions/predicates.scala` 的完整 `extractPredicatesWithinOutputSet` 及专属 `ExtractPredicatesWithinOutputSetSuite` 已核读。另核读 `FilterPushdownSuite.scala:34–66、1335–1470` 的真实两规则批次、复杂析取、左右外连接、NOT前置规范化、SPARK-32302与多Join组合；未运行JVM suite，也未声称整份FilterPushdownSuite已核验。

原向下JOIN pruning、RuleId、确定性/非空且跨两侧引用的conjunct资格保持；左右提取值按源惰性求取，AND保留可提分支、OR需每支均可提，避免完整CNF展开。InnerLike/LeftSemi允许两侧，RightOuter只左侧，LeftOuter/LeftAnti/ExistenceJoin只右侧；FullOuter/LeftSingle不适用。额外Filter是必要条件，完整ON、Join类型和hint保留。`processedJoinCondition` tag按semanticEquals防止重复下推；条件改变重新处理，不以指针相同替代语义相同。沿源TreeNode的tag复制机制，未自行扩大为标签合并。

[真实默认装配](../../modules/query/catalyst/src/optimizer/default_batches.cpp)为 `FixedPoint(maxIterations)`：`PushExtraPredicateThroughJoin → PushDownPredicates`，共享查询级 `predicate_comparisons` 配置；没有另造简化pushdown列表。[聚焦测试](../../modules/query/catalyst/tests/push_extra_predicate_join_test.cpp)使用真实规则、原批次/RuleExecutor testing校验和排除机制，并把实际产出的额外条件及ON交给固定DuckDB关系查询夹具，验证Inner、LeftOuter、RightOuter、LeftSemi、LeftAnti的NULL/重复/未匹配行结果多重集。该SQL夹具不是新生产PG入口、native Task region完整Join编译或真实Stage执行证明。

不能写成规则断言失败或当作最终能力证据。

固定源SHA256依次为：PushExtra规则 `1be337c04f4211bd10203a8220ac42837ac55ec27e36fb35f05521a65d2d182b`；predicates `58e3d6f8a8b94a5e2bb114e4d5ec90f4592b95c48c1272a51e3d2451a676b48f`；helper suite `648a8df05ef6b74383de980440ff6b2cb9772230ab47955a5c93cd05dccb3846`；FilterPushdownSuite `0ce677a18d0aaf80ebe99ed9c62588e008824138d9feb6091f64f40c938f5469`。对应Git blob与完整来源摘要保留在本批冻结证据，不由类名推断移植完成。

| 原 owner / 待办 | 影响与完成条件 |
|---|---|
| optimizer / 完整默认组合 | 本组可构造不解除完整Operator Optimization及其他必要批次的拒绝；布尔规范化前置、多Join深层交互、复杂非确定性表达式及完整默认顺序按模块里程碑组合验证 |
| expressions / DuckDB错误域 | 固定源此规则只要求deterministic，未额外要求non-throwable；本批真实CAST探针改写前后均报错，**没有证实错误域反例**，不据此加新资格适配或断言通用错误等价。更完整throwable/空侧/求值顺序与Task后端组合仍待核证，发现具体不兼容再讨论最小适配 |
| native Task、PG / Join执行 | 当前SQL夹具消费真实规则输出条件；完整永久LP→native Task Join、生产PG/Session配置与MPP生命周期仍未接通，按各自原owner补齐，不能由本组绿测外推 |
| 验证 / 剩余分支 | ExistenceJoin为结构合同验证，未执行存在性输出；NativeSQL只覆盖所列Join类型及输入；完整Spark JVM suite、所有错误/类型/相关子查询组合未验证 |


<a id="replace-null-predicate-qualification"></a>
## ReplaceNullWithFalseInPredicate：NOT IN 整体消除资格已确认

[接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/replace_null_with_false_in_predicate.hpp)/[实现](../../modules/query/catalyst/src/optimizer/replace_null_with_false_in_predicate.cpp)已按当前永久节点域移植并安装已确认的限定资格。完整Operator Optimization仍明确拒绝；尚无生产Session消费者，不能据此判定完整规则或默认链闭合。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整 `optimizer/ReplaceNullWithFalseInPredicate.scala` 已核读，专属suite中的Filter/Join、If/CaseWhen、非布尔/NOT边界、高阶函数及SPARK-34692用例作为对应导航。该规则的长期结构必须保留：Filter/Join等搜索条件走专用递归；普通节点只改EqualNullSafe(TRUE)、If predicate、CaseWhen条件及指定高阶函数的谓词；专用递归只进入布尔And/Or/If/CaseWhen，并在一般比较、普通NOT和其它表达式停止。不能改成全表达式NULL字面量替换。本轮顺序31已补齐DML及指定三个高阶函数的永久结构和规则分支，使用真实类型，不按显示名或通用callable匹配。

| 固定源与实际调用链 | 已核事实 / 尚缺边界 |
|---|---|
| 源116–119及162–165；suite SPARK-34692 | NOT(In) 的probe或任一list项为NULL Literal时直接返回FALSE；NOT(InSet) 的probe为NULL或set含NULL时直接返回FALSE。源单规则没有确定性/throwable资格，不假定默认前序规则一定消除所有危险表达式 |
| 本项目 `CatalystExpressionCompiler::bind_in/bind_in_set` 与 `compile_bound` | 真实绑定事实及原生IN编译已存在；InSet恢复成原生常量列表IN，不在规划器实现SQL成员计算。测试使用这些实际入口，不用假throwable描述或自定义值计算 |
| 固定DuckDB 2.0.0 `execution/expression_executor/execute_operator.cpp:86–123` | 原生IN先执行probe，再依次执行list项并比较/组合；外层NOT不屏蔽probe/list的转换错误。来源为当前受管SDK的对应依赖源，未修改依赖或计算机制 |

[资格测试](../../modules/query/catalyst/tests/replace_null_predicate_test.cpp)通过真实native binder/compiler和DuckDB表达式求值，确认三种原输入：`CAST('bad' AS INTEGER) NOT IN (1,NULL)`、对应InSet、`NULL::INTEGER NOT IN (CAST('bad' AS INTEGER))`。原谓词产生 `ExceptionType::CONVERSION` 且异常指向bad字串；独立构造的固定源候选FALSE正常返回false，因此整体消除会掩盖这项原生错误。前两项还核验真实resolved/deterministic/throwable事实。测试中的FALSE候选是固定源明确规定的输出，不是已安装的生产Rule。

安全域另以INTEGER probe的NULL、-1、1、2及含NULL的In/InSet验证：真实native事实为deterministic且non-throwable，原NOT成员结果为FALSE或NULL，均与FALSE具有相同的Filter TRUE接纳结果。这里不宣称NULL与FALSE在普通投影或NOT上下文等价。

另以真实VARCHAR属性/输入批次执行三种非foldable的NOT In/InSet谓词，确认相同转换错误；同一输入批次执行源FALSE候选不再报错。这补足了仅常量表达式可能先被ConstantFolding处理的前提，不把表达式批次执行写成完整Task验证。

空成员反例亦已补入：NULL probe的空In/InSet在默认native语义下为`NOT FALSE = TRUE`，而源单规则候选仍为FALSE；legacy=true时原结果为UNKNOWN。两模式均真实绑定并核验deterministic/non-throwable，证明只加错误/确定性资格仍不足。已核读固定Optimizer.scala:126–144的OptimizeIn→ConstantFolding→本规则顺序和expressions.scala的完整OptimizeIn：默认前序可以消除空In；但关闭前序或单独使用、残留InSet的完整前提不能靠猜测。未证明Spark默认链会留下这些输入。

**已确认的最小适配（替代初始仅错误/确定性提议）：** 仅对上述即将整体消除的NOT In/InSet，要求原谓词确定、不抛错且成员集合非空，不合格时明确拒绝该规则路径；其余原递归机制不改。用户已明确接受此修订方案；初始仅确定性/错误保护的提议由此替代。**本批已实施该资格**，不合格命中明确抛出UnsupportedOptimizerPath。这是PG/DuckDB计算语义的资格适配，不是已证明的Spark默认流水线bug；未运行JVM或复现其完整默认顺序。

最终聚焦记录只覆盖本测试与module_boundaries；初始探针为补充异常分类/安全域之前的制品，后续final/final2为非foldable批次证据补入前的中间制品，均不能替代最终断言。未运行完整Task/Filter/Join、PG SQL、MPP、取消/恢复或所有类型/错误组合。本段历史探针不包含规则实现；本批实现与最新证据见下文。

源文件SHA256为 `9d095e2f1bbab5dbdcb4331ad43e4d42462f20560febdea988f27002f30609e6`（blob `0358c45815944601640e34e44486ca904784d924`）；专属suite为 `3ae000edd103c07d424bd0b715c868218d892903ee997cc83468edfa6411aca6`（blob `eaa651e62455e891e77dbee996da1e06abeb59e1`）。完整文件保留在本批冻结证据。

本批真实消费者为既有 `catalyst_replace_null_predicate`：覆盖Filter/Join专用递归、通用节点If/CaseWhen条件与EqualNullSafe(TRUE)、普通NOT/Coalesce/子查询停止边界、BOOLEAN NULL/TRUE接受矩阵、真实绑定比较及源专属suite五规则固定点（NullPropagation、ConstantFolding、BooleanSimplification、SimplifyConditionals、本规则）和规则排除。原生行批次保留CAST转换错误；空集合两配置均明确拒绝。该fixture不是完整默认Optimizer，也没有运行JVM suite。

非布尔诊断保留testing抛错/普通模式警告并返回原式、条件编号 `_LEGACY_ERROR_TEMP_3215` 及native类型/表达式参数；C++暂用std::invalid_argument和warning回调/日志，完整结构化错误资源与查询配置接线留原owner。通用表达式剪枝与计划剪枝按源区分，Filter/Join命中不额外穿越普通NOT内部。

覆盖规则/native组合及模块归属。前序[NullPropagation NULL probe错误缺口](#null-propagation)已有本测试真实原生反例，不能将五规则有限正常值测试解释成完整错误域证明。

| 原 owner / 后续完成条件 | 影响与退出条件 |
|---|---|
| optimizer / 本规则与原默认顺序 | 当前节点域规则、限定资格及源五规则组合已验证；其余8项、必要批次及生产配置/默认顺序仍缺，不解除完整默认拒绝 |
| expressions / 原生错误与确定性 | 验证完整递归组合、非确定性、NULL probe/list、InSet及更多类型；最小保护不等于全规则错误域证明。普通AND/OR、If/CaseWhen与native求值/后续折叠的组合继续核证，不盲目沿用Spark eval短路假设 |
| plans、expressions / DML及高阶谓词 | 本轮补齐UpdateTable/MergeIntoTable谓词字段、Assignment和五种独立MergeAction类型，以及ArrayFilter/ArrayExists/MapFilter规划及lambda绑定结构；规则分支已接入。命令对齐/权限/行级改写、写入及三函数原生执行仍未接通；不声称完整v2Commands.scala或higherOrderFunctions.scala迁移 |
| execution / 默认SQL与Task | 表达式原生错误不等于已证明完整Task/SQL计划错误；生产Session、Analyzer、Optimizer、Task的原交接及范围匹配验证仍须完成 |


<a id="limit-push-down-through-window"></a>
## LimitPushDownThroughWindow：排名窗口前的全局有序前缀

[描述](../../modules/query/catalyst/include/lemo/catalyst/optimizer/limit_push_down_through_window.hpp)/[实现](../../modules/query/catalyst/src/optimizer/limit_push_down_through_window.cpp)按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整同名scala对象移植；完整 `LimitPushdownThroughWindowSuite.scala:1–212` 已核读。SQLConf.scala:4101–4108、6033及ByteArrayMethods→ByteArrayUtils的常量委托已核，默认topKSortFallbackThreshold为INT_MAX-15，C++以不可变构造参数接收查询快照，不加源外正值约束。默认生产会话安装仍待接，不能把测试配置当生产配置。

| 原合同 | 当前实现及消费者 |
|---|---|
| 向下WINDOW+LIMIT pruning和原RuleId | 仅匹配LocalLimit(IntegerLiteral,Window)或LocalLimit(IntegerLiteral,Project(Window))。BIGINT/non-Literal不重解释或求值；不匹配GlobalLimit单独形状，不添加额外非空ORDER资格，已分析前提由上游负责 |
| windowExpressions.forall精确模式 | 必须是Alias(WindowExpression(具体Rank/DenseRank/RowNumber, spec))；逻辑Window及每个spec的partition均空；frame严格ROWS UNBOUNDED PRECEDING至CURRENT ROW。不能按RankLike/RowNumberLike基类、名字或native标记放行。保留源forall的空序列行为，前序RemoveNoopOperators/物理合法性门禁另负责空Window |
| maxRows / TopK | child.maxRows未知或严格大于count，count严格小于阈值才下推；相等均不推。负/零阈值沿源Int语义，不改为无符号或设置校验 |
| 两条返回结构 | 移除匹配的LocalLimit，在Window.child中插入原Limit工厂的GlobalLimit→LocalLimit→Sort(global=true,原orderSpec)→原child。原外层GlobalLimit由父树保留；Project分支保留原projectList及C++查询别名选项，Window表达式/partition/order/hint保留；保留原Sort/Limit规划边界 |

[聚焦测试](../../modules/query/catalyst/tests/limit_push_down_window_test.cpp)使用真实永久排名节点和DuckDB绑定，不以fixture名字模拟支持函数；真实native LocalRelation六行提供maxRows。UnknownRows仅验证未知统计，OtherRowNumberLike仅是拒绝基类误匹配的metadata反例，不表示PercentRank/NTile已移植。覆盖两条结构、原count引用、外GlobalLimit、重复稳定、阈值/行数严格边界、逻辑及表达式partition、frame、Alias、BIGINT/non-Literal、混合函数和实际native Count拒绝。

测试按源suite六规则顺序 `CollapseProject → RemoveNoopOperators → LimitPushDownThroughWindow → EliminateLimits → ConstantFolding → BooleanSimplification`、FixedPoint(100)装配，启用真实Optimizer testing完整性校验，核不同查询阈值及不可变捕获和可选规则排除。它是源suite允许的限定批次消费者，不是默认Operator Optimization的规则子集回退；完整默认组仍在装配时拒绝。

原生验证将**改写前后的实际LP**交给仅测试使用的直连消费者，逐节点构造完整DuckDB LogicalWindow/LogicalOrder/LogicalLimit/LogicalProjection计划后一次执行；仅初始LocalRelation数据源用SQL夹具。没有普通算子间SQL往返或强制数据导入导出/物化，窗口由上一批真实native出口构造，表达式槽位按child绑定重定位。三种排名×升降序×0/1/2/4行限制覆盖NULL/重复，另测多函数、Project和不同order的连续Window、原六规则最终计划。该夹具不是另一个生产LP框架或WindowExec/Stage/Task实现，单机原生local/global Limit合流不证明分布式分区/Shuffle语义。

最终规则/原生组合及模块边界为本批范围证据；首轮准备失败是测试fixture缺虚方法及native BoundOrderByNode字段API使用错误，未执行产品断言；前版通过尚未含补充的匹配边界和多函数/阈值快照组合，不替代最终断言。未运行JVM suite。

固定源规则SHA256 `92a47e3dbf4246fd5db04a0adc1be932545926ee751c8d69590a8b2f9e688e70`、blob `c73d6ad8fa956d063c2a6079db2abf1845ed5211`；专属suite SHA256 `aa31792bf73fcc2071b9097b1c3be513ef587be8421f01ecc7902205bbf22c5c`、blob `99812d20bf55fe8104cf62533bc22cc04d3d0d26`。配置/常量完整来源与摘要保留本批冻结证据。

| 原 owner / 待办 | 影响及完成条件 |
|---|---|
| optimizer / 完整默认组与生产SQLConf | 本规则退出未迁清单；其余9规则及必要组、查询级统一TopK配置安装仍须完成，再按原位置装配完整序列；不返回残缺组或静默旧链回退 |
| execution / WindowExec、SpecialLimits、Task接线 | 规则增加的全局Sort与Limit对须由原PP策略/分布排序要求/执行准备及完整Task兑现；本地完整native计划不证明MPP、AQE或生产单task资格。已有排序/窗口策略归各原owner继续闭合 |
| expressions/validation / 非阻塞细节 | 原native frame/type、更多ORDER类型/多key/高阶表达式、极值及大数据/spill/取消恢复仍待范围匹配验证；PercentRank/NTile具体节点缺口归其原owner，不伪称已运行源负例。必要时扩展DuckDB，不放松类型/错误资格 |


<a id="spark-optimizer"></a>
<a id="native-read-optimizer"></a>
## Native read 原 Optimizer 装配

[typed settings工厂](../../modules/query/native_planning/include/lemo/native_planning/catalyst_optimizer_settings.hpp)和[能力证明](../../modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_read.cpp)供同一Optimizer/SparkOptimizer/RuleExecutor消费；不覆盖default_batches，不把caller规则向量当默认序列。原execute前后常开证明，独立于可选testing/lightweight/full检查；proof要求同一SQLConf scope、case/ANSI快照及显式排除配置，helpers各自保留真实Connection。首域为固定Scan/Project/Filter/OneRow/SubqueryAlias与真实优化输出闭包ScanRelation/LocalRelation/Not/EqualNullSafe/If；Join/Aggregate/DDL/UDF/Cast等当前拒绝。前态可含raw relation/alias，后态必须已由原FinishAnalysis与原位置V2规则消除；不以resolved/analyzed证明能力。

调用方仍必须显式排除原七项：OptimizeRand、ReorderAssociativeOperator、EliminateSerialization、UnwrapCastInBinaryComparison、OptimizeCsvJsonExprs、NullPropagation、PushFoldableIntoBranches。factory不暗改SQLConf，不改变两个未资格规则的错误域或增加未批准guard。原Optional排除及不可排除保护仍归Optimizer；额外关闭ConstantFolding保留合法保守计划。general域缺完整规则时仍拒绝。

Replace Operators现统一装配七条真实规则；在该精确proof域没有集合producer，原前后资格检查仍保留；Decimal/Object组没有producer的未迁项按源空组过滤，不安装identity规则。两轮Operator仍共享真实46规则；FinishAnalysis、LocalRelation、Infer Filters及后续实际适用规则照原顺序执行。Spark原Early Filter and Projection Push-Down/Once位置安装真实无pushdown的V2ScanRelationPushDown，其它V1/write/dynamic-pruning/Python等未迁项由严格域证明排除；cleanup真实BooleanSimplification/PruneFilters、Extract Python后半六规则保留。32个非空源组是本限定profile的观察，不是完整Spark功能完成分母。

固定Spark4.0.1 `Optimizer.scala:98–275`、`SparkOptimizer.scala`、`V2ScanRelationPushDown.scala`、`V2ScanPartitioningAndOrdering.scala`及OptimizerSuite/BooleanSimplificationSuite/PruneFiltersSuite已核读。固定DuckDB服务通过原native helper供给；CurrentTime仍在FinishAnalysis原apply时机capture并读取真实TimeZone，不填UTC/假快照。Scan proof使用实际NativeFixedScan RTTI及固定schema/snapshot owner，不信description字符串、不触发Batch或分片。LocalRelation仅认已有native owned buffer及类型/行数，不造行codec。

覆盖原SparkOptimizer直接实例、32组顺序、两轮共享/Once扫描位置、boolean/NULL/If闭包、真实LocalRelation结果、显式关闭folding、原入口拒绝及scope/配置/连接生命周期；也覆盖配置宿主fixture的fresh-sequence旧Attempt隔离。未运行产品断言。没有生产Session/PG/Stage/AQE贯通证明。

## SparkOptimizer：执行层原批次与实验扩展

固定Spark 4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；已核读 `SparkOptimizer.scala`、`ExperimentalMethods.scala`、`BaseSessionStateBuilder.scala`、`SessionState.scala`全文及下列测试断言。此层归`lemo_spark_execution`，不是Catalyst Optimizer的别名；[永久接口](../../modules/query/execution/include/lemo/execution/spark_optimizer.hpp)/[实现](../../modules/query/execution/src/spark_optimizer.cpp)继承原Optimizer，由它唯一负责排除、非排除、规则执行和校验，不增加另一个优化权威。SessionStateBuilder的真实默认装配尚未移植。

| 固定结构 | 当前永久合同与消费者 | 剩余必要依赖 |
|---|---|---|
| earlyScanPushDownRules / preCBORules | 原虚方法已覆盖；native read profile在原位置装真实V2规则，非read默认仍拒绝 | SchemaPruning、GroupBasedRowLevelOperationScanPlanning、V1Writes、V2ScanRelationPushDown、V2ScanPartitioningAndOrdering、V2Writes、PruneFileSourcePartitions、PushVariantIntoScan；preCBO的OptimizeMetadataOnlyDeleteFromTable |
| defaultBatches / flattenBatches | 源顺序：preOptimizationBatches→完整父批次→Optimize Metadata Only Query→PartitionPruning→InjectRuntimeFilter→MergeScalarSubqueries→Pushdown Filters from PartitionPruning→Cleanup filters that cannot be pushed down→postHocOptimizationBatches→Extract Python UDFs→Infer window group limit→User Provided Optimizers→Replace CTE with Repartition。未齐时不返回部分可执行列表 | 父Operator Optimization等仍拒绝；core必要组及各自规则未齐。保护不是移植完成，也不能因排除某规则而跳过必要装配 |
| preOptimizationBatches / postHocOptimizationBatches | 沿源定义两个virtual扩展，默认Nil合法；前者在FinishAnalysis之前，后者在Extract Python UDFs/窗口/用户规则之前 | 没有新增“替换父批次”或caller供应规则表接缝；未来SessionStateBuilder沿源使用这些原接口 |
| nonExcludableRules | 父原清单后追加源9个完整ruleName；ExtractNativeScalarUDFFromJoinCondition 属于 catalyst.optimizer，另外三个标量规则属于 execution.native_scalar；规则排除仍由父唯一处理 | 九个追加规则当前大多尚未实现，名称保护不等于规则已安装；ExtractPythonUDTFs/V1Writes不擅自加为不可排除 |
| Pushdown Filters from PartitionPruning | 完整原FixedPoint批次使用真实PushDownPredicates和同一OptimizerServices谓词比较配置，[实际夹具](../../modules/query/execution/tests/spark_optimizer_test.cpp)经RuleExecutor将Filter下推Project | 尚无真实PartitionPruning producer，不冒称数据源分区裁剪/扫描闭合 |
| User Provided Optimizers / ExperimentalMethods | 完整原FixedPoint批次每次装配读取当前extraOptimizations；真实RemoveNoopOperators、排除机制及空列表由同一RuleExecutor消费 | 默认其它批次未齐，测试仅用源允许的defaultBatches子类覆盖选择上述完整原组，不作为生产默认回退 |

[ExperimentalMethods接口](../../modules/query/execution/include/lemo/execution/experimental_methods.hpp)/[实现](../../modules/query/execution/src/experimental_methods.cpp)继续归 SQL execution 组合层，保留两项独立受管规则/策略列表。读取接口公开；两个 setter 私有，仅 clone 的类内复制和[测试访问夹具](../../tests/experimental_methods_access.hpp)可调用。替换仍先验证/准备 Member 容器再交换，沿原规划堆 owner 串行发布；不增加锁、线程安全承诺或两字段联合原子快照。clone 复制列表容器、共享 Rule/Strategy 身份，保留顺序与重复项及后续替换独立性。生产入口创建空列表，现有测试的动态注入改经具名友元夹具，优化器批次和策略读取顺序不变。此变更只收紧源码访问边界，未编译、未运行测试，不声明运行验收。

上游测试实际对应：`SessionStateSuite.scala:104–132`验证holder分离、extraOptimizations继承及双向替换独立，未断言策略深拷贝/并发；`classic/SQLContextSuite.scala:80–84`仅断言配置的用户规则出现在optimizer.batches，不声称它验证了多次替换执行；`OptimizerRuleExclusionSuite.scala:31–55,83–115`使用SimpleTestOptimizer/自定义Optimizer，并非SparkOptimizer九项追加清单专项。固定归档的Scala测试检索未找到pre/postOptimization hook或完整SparkOptimizer批次序列的直接断言；这不等于无间接覆盖，未运行JVM suite。

覆盖spark_optimizer、原SparkPlanner、父Optimizer框架及module_boundaries；日常构建准备prepared。新测试验证克隆身份/顺序/重复/双向独立、真实规则动态消费及排除、原谓词下推批次、各必要组明确拒绝、九项保护名单和有限并发发布。未运行真实Session/PG、数据源/Task/Stage/MPP、长期压力或竞争检测。该具名报告闭合的是执行层长期结构和原两个限定批次消费合同；后续完整Infer window group limit组见下节，logical-optimizer仍“移植中”。

原owner待办及退出条件：扫描/写入与metadata规则按相应源模块补齐并安装真实目录/扫描消费者；PartitionPruning、runtime filtering、MergeScalarSubqueries和Python/非Python边界须逐项核core职责与DuckDB/PG替代，不能将整个混合批次默认当空；[InferWindowGroupLimit及完整原五规则组](#infer-window-group-limit)已接源形状/真实原批次消费者，原生 BIGINT 受限推导见该节；[ReplaceCTERefWithRepartition原末批](#replace-cte-ref-with-repartition)已接共享计划/输出身份及物理复用消费者；真实Shuffle/Stage接线仍缺；SessionStateBuilder/真实配置/Planner/完整默认组接通后做范围匹配组合验证。类型、额外函数与非阻塞分支留对应表达式/native owner，不要求本批补齐，也不从最终目标删除。


<a id="infer-window-group-limit"></a>
## InferWindowGroupLimit：源资格、排名选择与完整窗口批次

固定 Spark 4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；实际读取 `InferWindowGroupLimit.scala`、`InferWindowGroupLimitSuite.scala`全文、`windowExpressions.scala:624–647,860,953,1106`的trait组合、SQLConf:3170–3181的threshold默认/校验与既有SparkOptimizer完整顺序。未运行上游 suite。源专属suite以FixedPoint(10)运行CollapseProject→RemoveNoopOperators→PushDownPredicates→本规则→LimitPushDownThroughWindow，测试top-k、阈值禁用、不支持OR/函数、混合排名、空关系和SPARK-46941；这不等于SparkOptimizer的原Once五规则组，两种组合不混称。

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/infer_window_group_limit.hpp)/[实现](../../modules/query/catalyst/src/optimizer/infer_window_group_limit.cpp)归`lemo_catalyst_optimizer`，只改计划，不在C++计算排名、分区大小或行数据。Options是源SQLConf的查询快照：windowGroupLimitThreshold=1000且须>=−1，−1禁用；topKSortFallbackThreshold=INT32_MAX−15。真实PG会话typed配置装配仍未接，不能由默认数值宣称集成。

| 源合同 | 当前机制与直接证据 |
|---|---|
| extractLimits | 仅拆AND合取；保留EqualTo两向、LessThan/Gt反向、LessThanOrEqual/Gte反向六种IntegerLiteral形状；按Attribute semanticEquals/ExprId匹配，取最小界限；OR、下界、其它literal类型不擅自推导。严格不等号减1保留Scala Int wrap，以无符号位操作/拷贝避免C++有符号溢出UB |
| eligibility / expanding window | Filter直接在Window之上、child非立即WindowGroupLimit、order非空；全部必须Alias(WindowExpression)且为ROWS UNBOUNDED PRECEDING到CURRENT ROW，不能包含SizeBasedWindowFunction。不同窗口函数可混合；非size-based扩张Count不会因为不是三类排名而阻断其它排名候选 |
| rank selection | 候选只取真正RowNumber/Rank/DenseRank；先选全部RowNumber候选，再在所选类别取最小界限，保留源稳定先后。不是全类别一律取最小值 |
| rewrite / bound | limit<=threshold且child.maxRows未知或严格大于limit才改写；正数的未分区RowNumber且严格低于topK阈值用原Limit，否则WindowGroupLimit。保留原Filter、Window完整字段/输出；非正数构造同输出/streaming标志的空LocalRelation，不增加Gather或普通算子间物化 |
| source full batch | `SparkOptimizer::infer_window_group_limit_batch`安装原Once五条：本规则→LimitPushDown→LimitPushDownThroughWindow→EliminateLimits→ConstantFolding；使用同一OptimizerServices阈值、native evaluator/Least binder及原配置唯一权威的Count folding保护。缺必要native evaluator时明确拒绝；Least等额外能力仍在实际未支持路径拒绝，不另设规则替换槽 |

**原生 BIGINT 上界**　Spark 4.0.1 的 `IntegerLiteral` 仍仅识别 INTEGER。Lemo 的 ROW_NUMBER 返回 BIGINT。[原生适配](../../modules/query/catalyst/src/optimizer/infer_window_group_limit.cpp)只在后端已绑定、一个窗口表达式且只有一个分区键时，额外识别 ROW_NUMBER 与非空 BIGINT 字面量的单个直接上界比较。允许等号、严格或非严格上界及其反向写法。先检查字面量在 1–1000 内，再对严格上界减一，结果不足 1 时放弃候选。继续执行原有窗口帧、排序、输入和后端资格检查。保留最终 Window 和原过滤，不转换排名类型。Rank、DenseRank、多键、超限和未折叠的 Cast 不享受该扩展。开关与验证见 [O11](query-parameters.md#logical)。

[直接测试](../../modules/query/catalyst/tests/infer_window_group_limit_test.cpp)核六方向/合取最小值/ExprId、INT32_MIN wrap、阈值关闭及等值边界、未知maxRows、RowNumber优先、立即group去重、空关系schema/streaming标志（仅描述）、扩张Count与SizeBased负向、精确frame/order资格。空关系按输出身份/类型比较，不能以Alias.toAttribute每次产生的C++指针是否相同代替源属性相等。native部分核三排名×分区与不分区BIGINT谓词的NULL/重复结果袋、保守不推导及其独立SQL对照；完整原Once组的真实Limit-through-Window重写、ConstantFolding/EliminateLimits和可选规则排除有实际RuleExecutor消费者。该组无生产后端。原生执行另见[双 Worker 对照](../../modules/query/integration/tests/native_window_rdd_execution_test.cpp)。

原框架迁移时的验证见本批七项记录，覆盖新规则、SparkOptimizer及受C++虚基类适配影响的原Limit/排名/窗口表达式/解析与模块边界。日常准备在最终测试注册/fixture修订前，只作准备证据。初期注册重复、缺头文件与fixture构造在执行前失败；随后新规则测试暴露异型比较绑定与指针身份断言问题，已分别澄清类型边界和修正源属性比较，历史失败不写成产品通过；原报告均保留在同日期runner目录。完整默认Optimizer仍在其它必要组拒绝，未跑PG/MPP/AQE或跨实例恢复。

| 原owner剩余项 | 影响与完成条件 |
|---|---|
| 表达式 / SizeBasedWindowFunction与其具体函数 | 分类及n身份已接；PercentRank/NTile等正式描述、native实现、n跨Task计划编码与恢复按[原owner](catalyst-expressions.md#ranking-window-functions)补齐；测试分类fixture不表示函数实现 |
| execution / 默认组合与生产消费者 | 原五规则组已完整装配，默认SparkOptimizer其它core组、Session配置、Window/WindowGroupLimit Task与Stage backend仍未齐；必须有真实上下游及相配验证才能升级模块闭合 |


<a id="replace-cte-ref-with-repartition"></a>
## ReplaceCTERefWithRepartition：CTE 收尾、身份与复用边界

固定Spark 4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。已实读`ReplaceCTERefWithRepartition.scala`全文、`DeduplicateRelations.scala:27–118,325起`的自连接身份更新、原SparkOptimizer最后Once批次及九项nonExcludableRules，并核`SparkStrategies.scala:1042–1052`下游规划。未运行上游 suite。

上游对应：`CTEInlineSuite.scala:35–55`的SPARK-36447检查空key且None计数的repartition；约295–384的CTE裁列/谓词组合、canonical不同计划及真实ReusedExchangeExec断言；约467起关闭InlineCTE的跨定义/重排组合；SPARK-40105（约856起）验证原Rebalance保留且不额外Repartition。`InlineCTESuite`只针对InlineCTE自身，并非本规则专属suite。本批没有把这些JVM运行结果算成本地证据，也不声称其全部SQL组合已覆盖。

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/replace_cte_ref_with_repartition.hpp)/[实现](../../modules/query/catalyst/src/optimizer/replace_cte_ref_with_repartition.cpp)归`lemo_catalyst_optimizer`，借用同一`lemo_catalyst_analysis`的DeduplicateRelations（原InlineCTE已有此依赖），不引入新的身份修复器、CTE运行状态或计算内核。源Spark将其置于同一Catalyst模块；当前角色依赖图不变。

| 固定合同 | 当前机制 / 真正消费者 |
|---|---|
| 最后优化阶段 / 根Subquery屏障 | 仅apply根Subquery直接跳过，普通树按源递归；原`SparkOptimizer::replace_cte_with_repartition_batch`为末尾Once组，使用正式Rule，仍在nonExcludableRules。其它默认组未齐时不组装缩减默认链 |
| 定义与共享map | 每次apply新建本地CTE id→计划map；按WithCTE定义顺序先降低定义内部再登记，最后降低主计划并移除WithCTE。相同outputSet引用直接取同一计划对象，无重复producer或全局持久CTE缓存 |
| 新边界与既有边界 | 默认`RepartitionByExpression(empty keys, opt count=None, advisory=None)`，数量从同一查询PartitionExpressionOptions捕获。定义根已是RepartitionOperation/RebalancePartitions，或underSubquery标记时直接保留其已降低根；后者标记fixture不表示MergeScalarSubqueries已实现 |
| 输出身份 | outputSet相等沿源直接复用；不同则构造临时自Join，真实DeduplicateRelations取右树，再按源zip位置逐项Alias恢复目标name/ExprId。这里每项均Alias，不照搬InlineCTE额外的属性相等短路；重复输出位置/身份保留，不按裸整数或显示名称去重 |
| 表达式子计划 | 仅在CTE pattern存在时递归普通孩子；按PLAN_EXPRESSION和CTE共同pattern更新SubqueryExpression.plan，复用同一map，不在外层表达式重绑子查询输出 |
| 缺失定义与合法性前提 | 缺id以map.at失败，无旧目录或旧全局规划回退；定义次序/引用宽度、名称作用域及唯一id的合法性仍由源前置Analyzer/CTE准备保障。规则不擅自拓扑排序，也不宣称覆盖所有坏schema/递归SQL输入 |

原生读路径对显式 `MATERIALIZED`、确定性 `UNION ALL` 根及全有符号整数输出启用同一无键重分区，使用查询 SQLConf 的分区数。单分区预算和其他物化布局继续使用 Gather。物理复用按词法定义 ID、匹配的 Shuffle 路由和等价生产计划验证，读端按位置还原各自的输出身份。两条聚合支路共用一份生产结果，独立审查和本机 E2E 分别检查路由资格、非空与空输入的生产者及读者，以及完整行袋。

[直接测试](../../modules/query/catalyst/tests/replace_cte_ref_with_repartition_test.cpp)消费真实规则：共享定义指针、依赖定义及一次降低、新map隔离、missing/未登记依赖失败、已有三类分区边界跳过、underSubquery、目标name/ExprId与重复输出、自连接更新、根Subquery和held Exists.plan。原最后Once组通过真实RuleExecutor消费：关闭可选InlineCTE并同时请求排除本规则时，Inline批次消失而最终降低保留；开启确定性内联则无需强制共享Shuffle。

**物理交接证据限定到计划：** 新测试用原SparkPlanner/BasicOperators规划两个引用，得到两个查询并行度8的ShuffleExchange描述，再由原ReuseExchangeAndSubquery/canonicalization转为一个Exchange加一个ReusedExchangeExec。无key/None计数按源保留`REBALANCE_PARTITIONS_BY_NONE` origin，未变为固定1或SinglePartition；这里的8是计划属性，不是已执行8个Task或集群性能证明。关闭可选reuse仍保留合法两个Exchange。没有新的Gather、普通算子间强制物化或C++数据读写；实际Shuffle边界本来就是Spark所需的CTE复用机制。

覆盖新规则/最后批次、原InlineCTE、SparkOptimizer、Exchange复用及模块边界；日常准备属于最终测试断言前的准备证据。最初fixture helper名称与std::ref产生重载冲突导致编译失败，未进入断言；已改为明确的cte_ref，随后直接合同通过，最终范围报告单独保存。未运行PG/MPP、真实非确定性函数/Shuffle物化、Stage复算/恢复或JVM suites。

| 原owner后续范围 | 影响与完成条件 |
|---|---|
| Optimizer / 完整默认组 | 本原末批已安装，但Operator Optimization、其它SparkOptimizer core组仍拒绝；需在真正原顺序中组合全部必要组并接Session/QueryExecution。单独原组子类是源码允许的测试消费者，不作生产默认回退 |
| CTE/native / 非确定与数据路径 | 真正Rand及同一CTE只计算一次、Shuffle产物生命周期/失效重算、写入/取消/恢复、真实引用共享必须由后端与Stage/Task接线证明；当前只是正式LP→PP→复用计划，不是一次计算的运行证明 |
| analysis / 额外形状与资格 | 更深嵌套/相关子查询、完整命令/递归及少见Deduplicate分支沿[原分析owner](#deduplicate-relations)补实际永久节点/语义资格；非阻塞类型函数不要求本批全部补齐，不删除最终目标覆盖 |


<a id="optimize-window-functions"></a>
## OptimizeWindowFunctions：First 的原窗口改写与 native NthValue

底稿为 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核对 `Optimizer.scala` 的 `OptimizeWindowFunctions`（固定提交第 1271–1281 行）、`windowExpressions.scala:738–817` 与完整 `OptimizeWindowFunctionsSuite.scala` 五个场景。[规则](../../modules/query/catalyst/src/optimizer/optimize_window_functions.cpp)保留 resolveExpressionsWithPruning/WINDOW_EXPRESSION、AggregateExpression(First)、非空 order、RowFrame、UnboundedPreceding 到 CurrentRow/UnboundedFollowing 的原资格，替换为 NthValue(input, INTEGER 1, ignoreNulls)，保留窗口 specification 与外部输出身份。其它聚合、不合适帧和无序窗口保持原计划；不增加 Gather、计算阶段或物化。分析前提仍由 ExtractWindowExpressions 拒绝 window FILTER、CheckAnalysis 拒绝 window DISTINCT；本规则不承诺绕过分析接收这些非法节点。

永久接口为 `OptimizeWindowFunctionsBackend` 的内建 First 识别与 NthValue 绑定；`OptimizerServices.window_functions` 承载查询 native 服务。[原生实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_value_window.cpp)归现有 lemo_catalyst_duckdb，使用原聚合 owner 的 `native_first_ignore_nulls`：只接受 provider 自有 definition，并恢复绑定，核对固定 DuckDB FirstFun/AnyValueFun 的 callbacks/properties、参数表达式、返回类型与 bind data，名字只用于候选筛选，不能凭公开名字/元数据冒充 First。ignoreNulls=false/true 分别对应原 owner 的 first/any_value。

[NthValue 永久描述、适配与待办](catalyst-expressions.md#nth-value)遵守 DuckDB 独占计算/状态边界。DuckDB 2.0.0 实际核对 `window_value_function.cpp` 的 NthValue bind/executor、`first_last_any.cpp` 的 First/AnyValue 绑定和 `bind_window_expression.cpp`。复用现有原生出口，没有引擎补丁或依赖升级。

真实内部消费者为[测试](../../modules/query/catalyst/tests/optimize_window_functions_test.cpp)中的原 FixedPoint(10) 规则组、OptimizerServices 与 DuckDB LogicalWindow。覆盖原五类形状、ignoreNulls 两分支、身份/幂等/可选关闭、伪 First 拒绝、offset 资格、缺少ORDER/未分析或未支持frame的native准入拒绝、INTEGER/VARCHAR × 两种 ROWS 上界 × 有无分区 × NULL 策略的完整结果，以及 offset=2、空输入、生产者销毁后跨实例恢复和环境变化拒绝。比较对象为独立 native SQL 的 First/AnyValue/NthValue，不是仅验证计划名字。测试夹具只组装所需原生计划，不证明生产 WindowExec/完整 Task 已接入。跨实例场景仅断言恢复执行成功与行数，跨实例完整值等价仍待核；32组完整结果比较为同实例证据。

Operator Optimization 的实际 factory 已包含本规则，并在规则排除判断后按需借用现有 backend；独立规则的服务持有与跨 GC 绑定由 framework 用例承接。这不表示完整默认生产优化链或 WindowExec/Task 已验收；其余规则与必要分支仍归[原总 owner](#optimizer-framework)。非 literal foldable offset、表达式形式 ignoreNulls 参数、更多帧和类型/环境组合留[表达式原 owner](catalyst-expressions.md#nth-value)，未支持路径明确拒绝；完整 WindowExec/Task lowering 归[物理窗口 owner](spark-plan.md#window-planning)，不以本批局部结果解除主干阻塞。

覆盖本规则、既有排名函数/窗口表达式/窗口分析/InferWindowGroupLimit及模块边界；文档检查。编译错误在 runner 中标作 environment-failure，实际为本批源码/夹具编译错误，不是依赖故障。最终范围以对应报告/制品为准，未验证 PG/默认全链/分布执行。


<a id="handle-special-command"></a>
## Analyzer.HandleSpecialCommand：校验后切换命令分析边界

本节对应固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala:4084–4094` 原对象与 `511–512` 原 Once 批次，`Command.scala` 的 AnalysisOnlyCommand 全文、`v2Commands.scala` 的 KeepAnalyzedQuery trait 及 AppendData.storeAnalyzedQuery 具体消费者，另核读 `NormalizePlan.scala:118–160` 的归一化计划变换及 KeepAnalyzedQuery 分支，实际读取 `PlanResolutionSuite.scala:3144–3171` 的 SPARK-34701 和 DummyAnalysisOnlyCommand。固定 test tree 中搜索 AnalysisOnlyCommand/HandleSpecialCommand/storeAnalyzedQuery 仅找到上述显式 trait 用例，不虚构专属规则 suite。

[永久命令角色](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/command.hpp)中 AnalysisOnlyCommand 保留 isAnalyzed、childrenToAnalyze、分析前普通 children、分析后 innerChildren 和 markAsAnalyzed(AnalysisContext)；命令自己的 is_analyzed 状态与通用 AnalysisHelper.analyzed 标志不同，不混成同一个布尔状态。[KeepAnalyzedQuery](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_commands.hpp)以 C++ 多态角色保留 storeAnalyzedQuery 合同，避免与 UnaryCommand 组成第二个 Command/TreeNode；规则同时确认真实 Command 身份。plans 仅 forward-declare AnalysisContext、传只读引用，捕获哪些元信息和如何复制由具体命令负责；不引入 plans→analysis 实现依赖。

[同owner的私有规则及批次](../../modules/query/catalyst/src/analysis/handle_special_command.cpp)保留 resolveOperatorsWithPruning(COMMAND)、默认 UnknownRuleId、源匹配顺序及 resolved 资格：AnalysisOnlyCommand 先调用**同一 Analyzer 实例**的真实 check_analysis，成功后才读取当时 AnalysisContext 并调用 mark_as_analyzed；KeepAnalyzedQuery 仅在 resolved 时保存查询，不冒充 AnalysisOnlyCommand 再校验。异常不吞、不调用后续状态提交。隐藏 innerChildren 不重新暴露给普通分析遍历。新规则由原 Analyzer 的 Once factory 私有组装，持有同步批次宿主的借用引用，与同owner CheckAnalysis 权威共同存活，不提供可脱离 Analyzer 的公共规则/checker 接口；不新建第二个分析状态或校验器。

[测试](../../modules/query/catalyst/tests/handle_special_command_test.cpp)用源结构命令夹具消费真实 Analyzer/RuleExecutor/CheckAnalysis：SPARK-34701 children/innerChildren 互斥及隐藏计划复制、未解析两类命令等待、当时上下文交接与退出恢复、先真实校验后状态切换、保存精确查询身份、NormalizePlan在ExprId归一后刷新保存查询、校验扩展抛错时不提交命令状态、隐藏子计划不再被遍历。夹具不是 PG 命令 producer 或写表执行器；源 AppendData 对照用于明确 trait 责任，不表示该具体节点已迁入。普通命令家族与表达式完整性仍归[逻辑节点 owner](catalyst-logical-plan.md#scalar-integrity)。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| plans/analysis / 具体命令 | CreateView/CTAS 等 AnalysisOnlyCommand 的上下文捕获，及 AppendData 等 V2WriteCommand 的 analyzedQuery 字段/兼容解析/CTE 交接仍待逐个源模块移植；需真实生产者和对应分析/复制/错误测试，不由空回调补位。[SupervisingCommand角色与参数下移](#query-parameters)已定义；具体Explain/Describe和执行仍归逻辑命令/执行owner |
| analysis / 默认组与状态 | 完整 Resolution、UDF/DML等组仍拒绝；Post-Hoc已有[原规则与扩展组装](#resolve-commands-with-if-exists)；本原 Once 批次可由真实 Analyzer 夹具消费，不等于默认全链可运行。具体上下文分支与跨会话/多线程消费按原 AnalysisContext owner 后补 |
| frontend/execution / 命令切换 | PG adapter、真实会话安装、eager command/表写入与最终 Task 交接仍缺；该批不执行数据读写，也没有改变 DuckDB/Shuffle/事务权威 |

不宣称生产SQL/命令、默认Analyzer或完整生命周期均已验证。


<a id="eliminate-event-time-watermark"></a>
## EliminateEventTimeWatermark：保留解析边界的原批查询清理

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核对 `Analyzer.scala:4175–4183` 原规则、`513–514` 原 Once 批次、`EventTimeWatermark.scala` 全文、`AnalysisHelper.scala:97–100,194–219` 的 top-down 调用链、IntervalUtils.getDuration 与 IntervalUtilsSuite 的 interval duration 用例；读取 `AnalysisSuite.scala:1794–1817` 两个 SPARK-46064 案例。

[规则](../../modules/query/catalyst/src/analysis/eliminate_event_time_watermark.cpp)保持 resolveOperatorsWithPruning、默认 UnknownRuleId 和**仅 EVENT_TIME_WATERMARK** 的剪枝；按原顺序匹配 EventTimeWatermark / UpdateEventTimeWatermarkColumn，仅当 child.resolved 且非 streaming 时返回原 child。不能仅依赖 unresolved 孩子的临时非流标志，不能在此绑定关系或改写流标志。已分析子树沿用 AnalysisHelper 保护。原 Analyzer 的 `Remove watermark for batch query` Once factory 已组装真实规则，不替换成 FixedPoint 或全树强制删除。

[节点/输出/延迟元数据](catalyst-logical-plan.md#event-time-watermark)独立维护；不引入水印计算运行时、Gather 或数据物化。固定源的两个 pattern 和 top-down 机制需精确区分：独立 Update 节点没有 EVENT_TIME_WATERMARK 子树时被剪枝跳过；Update(已解析batch Watermark) 单次替换为其 Watermark child，不在同一位置反复匹配，第二次规则调用才进一步移除。这是从已读固定调用链推导并由本地直接测试确认的行为，未外推为 JVM suite 或完整默认链证明；没有为“清干净”擅改原 Once 或pattern。

[测试](../../modules/query/catalyst/tests/event_time_watermark_test.cpp)消费永久LP/真实Analyzer及RuleExecutor：batch删除、streaming保留、未解析非流状态等待、换孩子后保留新流标志、analyzed保护、两个pattern和源top-down边界；验证元数据目标选择/旧标记移除/身份及其它属性保留、None/Some(0)、UUID/interval分量身份、clone/表达式替换、JSON字符串表示、31天月/负微秒截断及溢出。LocalRelation streaming=true只提供真实LP流标志，**没有流式数据源/时钟/状态/后端执行证据**。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| analysis/plans / 水印关联分支 | [ResolveUpdateEventTimeWatermarkColumn](#resolve-update-event-time-watermark-column)已接独立真实规则；NullPropagation与UpdateAttributeNullability的对应分支，以及EventTimeWatermark的完整分析/校验组合仍缺；分别按原规则和真实消费者接通，不由本删除规则冒充 |
| execution/streaming / 流域 | WatermarkPropagator、流式PP/Task、状态存储、API/PG producer未移植；本目标的批查询清理不授权重建流执行框架，也不宣称流查询支持 |
| analysis / 默认全链 | 完整Resolution、UDF/DML等组仍拒绝；Post-Hoc已有[原规则与扩展组装](#resolve-commands-with-if-exists)；本原末批可独立由Analyzer消费，不解除默认分析或生产接线阻塞 |

只有对应元数据与分析合同得到本批证明，非默认SQL、流执行、MPP或全部类型/统计组合。


<a id="resolve-update-event-time-watermark-column"></a>
## ResolveUpdateEventTimeWatermarkColumn：原延迟沿袭与错误合同

[永久规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_update_event_time_watermark_column.hpp)与[实现](../../modules/query/catalyst/src/analysis/resolve_update_event_time_watermark_column.cpp)逐分支对照固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ResolveUpdateEventTimeWatermarkColumn.scala` 全文。核读 `QueryCompilationErrors.scala:4155–4160`、固定错误资源的对应条件，以及 `TransformWithStateChainingSuite.scala:156–172,384–410` 的无水印/视图案例；完整test tree文本搜索未找到同名专属规则suite。源Analyzer原Resolution尾部位置见本页[默认批次](#analyzer-default-batches)，完整 Resolution 仍要求其规则批次齐备。

没有扩展源码索引数量，也没有将整个错误资源或transformWithState执行功能登记成已迁移。未运行JVM/流数据套件。

保留 resolveOperatorsUpWithPruning(UPDATE_EVENT_TIME_WATERMARK_COLUMN, ruleId)、已分析子树保护、原 `delay.isEmpty && childrenResolved` 资格；不擅换成整个节点resolved或额外streaming资格。对普通child树按原collect遍历顺序收集所有EventTimeWatermark.delay，取head并复制原Update节点的eventTime/child；不按目标列匹配、合并/求最大delay、不跨表达式子查询或innerChildren借水印，不新建执行状态。已有delay（包括Some(0)）原样保留。

找不到水印时，[原错误工厂](../../modules/query/catalyst/src/errors/query_compilation_errors.cpp)抛 `AnalysisException`，condition=`CANNOT_ASSIGN_EVENT_TIME_COLUMN_WITHOUT_WATERMARK`、SQLSTATE=`42611`、空参数及当前失败节点Origin；不吞错、返回None或静默借默认值。delay采用[现有永久节点](catalyst-logical-plan.md#event-time-watermark)的原生interval字段，规则不做值求值、类型转换、数据IO、Gather或物化。

[测试](../../modules/query/catalyst/tests/resolve_update_watermark_test.cpp)的真实LP/Analyzer/RuleExecutor及节点output消费者覆盖：delay沿袭后目标列metadata交接；已有delay、child未解析等待、节点本身未解析但childrenResolved、analyzed保护；外层优先与左右子树稳定head选择、负delay原样保留；无水印错误类/SQLSTATE/参数/Origin；表达式子查询范围；原FixedPoint策略与原末尾Once组合。组合是明确隔离的源码规则夹具，**不是默认Analyzer Resolution替代品**，不包含真实Streaming source、状态存储、View resolver或PG/API producer。

默认Resolution全部必要规则与配置仍未齐；NullPropagation、UpdateAttributeNullability的水印分支、完整CheckAnalysis与生产会话/PP/Task交接仍归原owner，属于最终目标中的待办，不能由本规则或少量metadata测试代替。源流处理/视图场景未在本项目完整执行；此次完成的是既有节点域上的规则机制及原错误交付合同。

各报告以其实际制品和scope为准，非默认SQL/流执行或完整模块认证。


<a id="resolve-commands-with-if-exists"></a>
## ResolveCommandsWithIfExists / Post-Hoc Resolution

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际读取 `ResolveCommandsWithIfExists.scala` 全文、`Analyzer.scala:482–484` 原批次、`v2ResolutionPlans.scala` 的 UnresolvedFunctionName、`v2Commands.scala` 的 NoopCommand/UncacheTable/DropFunction 及 `CheckAnalysis.scala` 的未解析函数诊断分支。固定test tree检索没有同名专属规则suite或直接Noop形状用例；另核 `sql/hive/.../CachedTableSuite.scala:106–120` 的不存在表uncache/IF EXISTS行为，文件以固定完整Git tree/blob及tar核对，仅为源行为oracle，**不移植Hive、不声称JVM或缓存执行已运行**。

[规则](../../modules/query/catalyst/src/analysis/resolve_commands_with_if_exists.cpp)保留 resolveOperatorsUpWithPruning(COMMAND)、默认UnknownRuleId及原两种匹配：UncacheTable.table直接为UnresolvedRelation且ifExists=true → NoopCommand("UNCACHE TABLE",原multipartIdentifier)；DropFunction.child直接为UnresolvedFunctionName且ifExists=true → NoopCommand("DROP FUNCTION",原multipartIdentifier)。不使用possibleQualifiedName替代原名，不将所有未解析孩子/包装节点变成no-op；ifExists=false、其它目标、已解析目标保持原计划，analyzed保护不变。此NoopCommand是固定源的合法条件命令结果，不是替缺失核心规则返回输入的占位。

[原Analyzer工厂](../../modules/query/catalyst/src/analysis/analyzer.cpp)现在构造 Post-Hoc Resolution Once：先真实ResolveCommandsWithIfExists，再按原顺序追加同一Analyzer的post_hoc_resolution_rules；默认扩展空不移除核心规则。完整Resolution仍明确拒绝组装。Source函数命令lookup仍由现有ResolveFunctions的UNRESOLVED_FUNC保护明确拒绝，异常不进入Post-Hoc，也不被伪装成“缺失函数”以放行no-op。

[永久命令与名字描述](catalyst-logical-plan.md#commands-if-exists)提供真实LP消费者。新增UnresolvedFunctionName的CheckAnalysis分支按源复用Analyzer现有CatalogManager getter（基类缺依赖明确拒绝），用同一目录/namespace构建system.builtin、system.session、currentCatalogPath搜索路径并调用既有unresolved_routine_error；保留原名、Origin、UNRESOLVED_ROUTINE/42883。没有复制目录状态、虚构空路径或以笼统内部未解析错误代替原诊断。

[测试](../../modules/query/catalyst/tests/commands_if_exists_test.cpp)验证两分支/标志/原名字、非匹配/已解析/包装目标不消除、analyzed边界、五字段及隐藏目标身份/clone、原Once与扩展顺序。真实UncacheTable经现有HandleSpecialCommand调用同owner CheckAnalysis后切换children/innerChildren；命令名字lookup未支持路径在ResolveFunctions阶段拒绝；未解析函数诊断读取同一实际CatalogManager元信息。这里目录对象只提供元数据夹具，**未证明实际存在/不存在函数的完整lookup、Native uncache或drop动作**。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| analysis/catalog / 函数命令lookup | ResolveFunctions的UnresolvedFunctionName→ResolvedNonPersistentFunc/ResolvedPersistentFunc、builtin/temp分类/持久要求与FunctionCatalog加载仍拒绝；须按原来源与native元信息接通，不能借Post-Hoc掩盖缺口 |
| frontend/execution / 命令producer与执行 | PG/API映射、Noop/Uncache/Drop具体物理执行、缓存或目录写入尚未安装；QueryExecution原eager-command接缝仍拒绝，不能据本批宣布DDL可运行 |
| analysis / 默认完整链 | Resolution、UDF/DML、Session/配置与实际完整CheckAnalysis组合仍缺；本原Post-Hoc组和有限后续HandleSpecialCommand真实消费不等于默认Analyzer闭合 |

没有运行PG、实际命令动作、JVM suite或完整SQL链路。


<a id="resolve-expressions-with-name-placeholders"></a>
## ResolveExpressionsWithNamePlaceholders：已解析值的字段名交接

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际读取 `Analyzer.scala:4184–4209` 原规则及 Resolution 位置429行，`complexTypeCreator.scala:350–431` 的永久占位/工厂；补读 `collectionOperations.scala:290–334` 的ArraysZip描述/名称构造/解析条件以定位尚缺依赖。固定Catalyst test tree检索未找到NamePlaceholder/同名规则直接测试；实际核读 `AnalysisSuite.scala:302–340` 的CreateStruct/alias分析组合、`ComplexTypeSuite.scala:460–494` 的CreateStruct/CreateNamedStruct正常与错误用例，断言分别来自原规则/工厂及这些行为oracle。未执行JVM套件，不移植源计算循环。

[永久规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_expressions_with_name_placeholders.hpp)与[实现](../../modules/query/catalyst/src/analysis/resolve_expressions_with_name_placeholders.cpp)保留 resolveExpressionsWithPruning(ARRAYS_ZIP或CREATE_NAMED_STRUCT, ruleId)、原表达式遍历、analyzed保护及CreateNamedStruct的!resolved资格。只对相邻NamePlaceholder / resolved NamedExpression替换前者为Literal(value.name)，保留值本体、其它名字、未解析NamedExpression和非NamedExpression；不求值或猜名、不跨字段配对，不替换整个结构为常量。普通子表达式改写及tags/Origin沿既有树机制。已经resolved且有native绑定的结构不重建。

当前迁入的是CreateNamedStruct分支和[原永久名称工厂](catalyst-expressions.md#name-placeholders)，**ArraysZip分支未迁**：命中其固有ARRAYS_ZIP模式明确抛UnsupportedAnalysisPath，不能返回输入伪装成已处理；测试域探针仅证这项拒绝，不是ArraysZip节点或执行能力。完整默认Resolution仍拒绝组装，不能把此组件加进缩减默认链放行SQL。

[测试](../../modules/query/catalyst/tests/name_placeholders_test.cpp)用真实RuleExecutor FixedPoint，按源相对顺序将该规则放在ResolveAliases之前；第一轮alias分配后下一轮补名。既有DuckDB compiler绑定已补名的CreateNamedStruct并实际求值，与独立SQL struct_pack结果比较；原placeholder本身不能执行。只证当前进程表达式组件交接，未运行生产会话/PG、数据读取/Shuffle、完整Task或跨实例恢复。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| expressions/analysis / ArraysZip | 永久ArraysZip节点、names的身份/复制/解析及原规则第一分支尚缺；按上述固定源完整迁入描述与真实消费者后解除当前拒绝，不以位置数字猜名替代NamePlaceholder |
| native/expression / 集合域 | ArraysZip原生绑定/NULL与长度及字段命名语义尚未核证，归原生表达式owner；保留DuckDB计算权威，不在框架逐元素计算，未支持域显式拒绝 |
| frontend/analysis / 默认组装 | CreateStruct的registry/PG producer、完整Resolution及后续CheckAnalysis/会话组合仍缺；按原批次/类型绑定权威接通，不由局部FixedPoint夹具替代 |

首轮夹具编译失败虽由runner归environment-failure，实际为本批测试漏写RuleExecutor.name及QueryResult读取接口使用错误，未执行产品断言；修正后以最终报告为准。

源模块状态仍移植中，未宣称规则全部分支或Analyzer模块闭合。


<a id="resolve-up-cast"></a>
## ResolveUpCast / UpCastResolution：原遍历与 native 类型资格交接

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核读 `Analyzer.scala:3930–3947`、`UpCastResolution.scala`全文、`Cast.scala`的UpCast、`QueryCompilationErrors.scala:454–467`、固定错误JSON的CANNOT_UP_CAST_DATATYPE及SQLConf的LEGACY_LOOSE_UPCAST默认false。独立源码核查另定位并由主线程实际读取 `EncoderResolutionSuite.scala:88–103,248–320`（路径/错误/通用decimal及leaf资格）、`QueryCompilationErrorsSuite.scala:49–83`（SQL到encoder错误）、`DataFrameSuite.scala:2199–2207`（SPARK-31750 decimal(38,0) schema保持）。这些是源行为oracle，没有运行JVM、encoder或parquet端到端场景；未找到同名专属suite，也未找到legacy loose开关的直接测试。

[ResolveUpCast](../../modules/query/catalyst/src/analysis/resolve_up_cast.cpp)保留 resolveOperatorsUpWithPruning(UP_CAST, ruleId)，先跳过children未解析/算子已resolved；再按源transformExpressionsWithPruning（**表达式top-down**）处理UpCast。child未解析保持原UpCast，不咨询类型；已解析才交给[UpCastResolution](../../modules/query/catalyst/src/analysis/up_cast_resolution.cpp)。嵌套UpCast的内层在当前轮可解析，外层由原FixedPoint下一轮重新检查，不改为自建递归解析或一次强制消除。analyzed保护、Origin与tags继续由原树/AnalysisHelper提供。

原helper职责保留：一般Decimal + decimal child + 非空walkedTypePath先返回原child；具体目标先核资格，不允许时抛原结构错误，允许后构造并交同一查询native binder得到真实Cast。NativeBindings的can_up_cast返回optional<bool>，nullopt为未核证域，明确UnsupportedAnalysisPath；false为已限定native策略的不接受结论，不能把未知折成false诊断。资格和绑定必须属于同一查询语义上下文；绑定结果检查CastMode、目标精确类型、原child身份和实际绑定一致性，不能替换成另一计算/TRY_CAST或未绑定描述。helper保存查询能力，不复制目录/类型权威。

**DuckDB类型适配：** 既有CatalystExpressionCompiler新增qualify_up_cast，只开放无alias的默认integral/decimal域，在原连接事务中先核CanOverrideDefaultCast；存在注册覆盖时返回未知，不调用用户kernel。其余合格域交固定DuckDB CastIsInvertible，不复制Spark UpCastRule数值优先级。FLOAT/DOUBLE、字符串、复杂类型/附件、alias等尚未核证域返回未知，不据此降低并行度或禁止普通显式Cast执行。读取固定DuckDB 2.0.0 BoundCastExpression::CastIsInvertible、CastFunctionSet::CanOverrideDefaultCast及其头。这里只采用引擎类型资格/绑定事实，不移植kernel或手写转换。资格覆盖不是完整类型族支持声明。

CANNOT_UP_CAST_DATATYPE错误工厂保留42846、expression/sourceType/targetType/details四字段、源walkedTypePath顺序和当前失败Origin；SQL/类型文本沿既有DuckDB描述渲染，例如INTEGER不伪装为Spark INT。JVM encoder对象LambdaVariable专属的“array element”文案尚无对应producer/节点，未声称该域已验证；普通表达式沿源e.sql分支。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| native/types / 类型资格 | 完整浮点、时间、字符串、复杂类型/附件、alias和自定义cast资格尚缺，命中未知明确拒绝；按DuckDB事实补齐，不复制Spark计算类型表，也不把未知当成cannot-upcast |
| analysis/expressions / 一般Decimal | [UpCast节点](catalyst-expressions.md#up-cast)的一般Decimal具体data_type、非decimal→一般Decimal默认类型尚未适配；明确拒绝，核证原生默认/绑定及原资格后开放。旧legacy loose string/atomic选项与占位分支已删除 |
| frontend/analysis / producer与完整Resolution | encoder等对象域、PG/adapter UpCast生产者及完整原批次/会话安装仍缺；当前组件不能冒充默认Analyzer，Resolution继续拒绝组装；目标最终需在原owner接齐 |

[测试](../../modules/query/catalyst/tests/up_cast_test.cpp)消费真实LP、RuleExecutor和native compiler，覆盖pattern/身份/复制、表达式/算子未解析等待、analyzed保护、原top-down跨轮组合；integral/decimal值与NULL由DuckDB执行，非法缩窄错误类/四参数/path/Origin；generic decimal保留38,0且不调用binder；未知浮点/alias/注册覆盖、缺服务和损坏binder明确拒绝。注册覆盖核证不执行其kernel。未运行PG/encoder、复杂类型转换、完整Task或跨实例恢复。

首轮测试夹具编译失败由runner归environment-failure，实际是本批测试auto推断为类型枚举而非LogicalType对象；第二轮夹具编译失败为误用旧SetAlias接口，已按固定native头文件改为WithAlias。两轮均未执行产品断言，修订后以最终报告为准。

实际核读固定TreeNode.scala:1089–1096的asCode/productIterator合同；语言/原生类型文本仍采用本地描述格式，未将该调试串用作执行/恢复协议。


<a id="resolve-random-seed"></a>
## ResolveRandomSeed：Analyzer持有的种子分配与比较归一

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际读取 `Analyzer.scala:3536–3547`及原Resolution位置、`randomExpressions.scala:40–86,109–135,160–186`、`unresolved.scala:1106–1110`、`NormalizePlan.scala:41–50`、`With.scala:131–166`。独立源码核查定位后由主线程读取 `AnalysisSuite.scala:1259–1269`、`ResolvedUuidExpressionsSuite.scala:38–74`、`RandomSuite.scala:39–44`和`NormalizePlanSuite.scala:85–116`。Uuid/Shuffle用例仅为源种子机制oracle，不声明其节点或执行已迁；新增节点的必要内部组合同时实际核读固定CheckAnalysis.scala:510–515及错误资源：CheckAnalysis在原Subquery分支后检查seed.foldable，失败抛SEED_EXPRESSION_IS_UNFOLDABLE/42K08、seedExpr/exprWithSeed与原表达式Origin；类型检查仍先于此分支，失败不设置analyzed。未运行JVM。搜索范围内未找到已有seed/已分析计划再次处理及withNewSeed保留hideSeed的直接专属断言，本地这些断言从源规则和复制合同推导。

[原规则](../../modules/query/catalyst/src/analysis/resolve_random_seed.cpp)保留resolveOperatorsUpWithPruning(EXPRESSION_WITH_RANDOM_SEED,ruleId)、算子resolved则跳过、表达式transformExpressionsUpWithPruning、仅seedExpression==UnresolvedSeed时withNewSeed(nextLong)。没有添加childrenResolved限制、折叠/替换已有NULL或其它seed、不修改原树。Analyzer持有同一ResolveRandomSeed对象并由受保护getter交给原Resolution组装，生成器按规则生命周期复用；完整Resolution仍拒绝组装，未以本组件代替默认批次。

C++语言适配只负责**规划种子**：规则state中lazy初始化std::mt19937_64，互斥保护生成与测试注入；随机bits完整复制为int64_t并交原withNewSeed生成BIGINT Literal，无32位截断。此生成器不承担任何SQL随机值、partition初始化或Task计算，算法/产生的具体seed不承诺与Scala/JVM默认Random逐bit相同。没有全局会话随机数权威或把随机状态写入LP，熵源/注入错误原样传播，原计划保持未修改。Analyzer重用对象而不每轮重建生成器，与源private lazy random职责一致。

[NormalizePlan表达式阶段](catalyst-query-plan.md#normalize-plan)现按源补齐已具备节点的三分支：CommonExpressionDef/Ref id=CommonExpressionId(0)，ExpressionWithRandomSeed.withNewSeed(0)；RuntimeReplaceable前置顺序不变，定义/引用其它字段及native附件保留。只为比较建立副本，不重置实际计划种子；复杂嵌套With/Hybrid全域仍不由单例比较外推。

[规划描述与执行待办](catalyst-expressions.md#rand-native-prerequisite)仍是唯一Rand正文owner。固定DuckDB 2.0.0 random.cpp的无参volatile/连接种子local state已实际读取。该接口没有源seed+partition的完整Task接缝；native compiler对Rand/Randn仍明确拒绝，没有注册同名Callable、C++随机行计算或强制物化。

[测试](../../modules/query/catalyst/tests/random_seed_test.cpp)消费真实LP/RuleExecutor/Analyzer-owned rule/NormalizePlan：未解析和已有种子、INT64_MIN/负BIGINT、算子孩子未解析仍分配、analyzed保护、源计划不可变、生成器错误传播、同Analyzer多轮和已解析计划不重播、stateful fresh copy、hideSeed/类型资格、零seed比较副本及CommonExpressionId字段保留；真实CheckAnalysis拒绝Rand/Randn的Attribute seed，接受foldable seed，并保留输入类型错误优先级；真实native compiler验证拒绝。默认生成器不以“随机值必定不同”等概率性断言作为通过条件。expressionToSeed参数helper、registry/PG producer、其它seed家族及native完整Task运行待办见原owner，非阻塞主干移植但最终仍须完成。

首轮六项通过仅为加入seed折叠性CheckAnalysis之前的制品，不代替修订后组合验证；复审发现的新角色必要校验已同批补齐。

没有证明随机数结果、数据分区、MPP或完整默认Analyzer；相关模块保持移植中。


<a id="query-parameters"></a>
## 查询参数：原包装、绑定与监督命令边界

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际读取 `analysis/parameters.scala`全文、`Command.scala:71–83`的SupervisingCommand、unresolved.scala的UnresolvedNode族、`CheckAnalysis.scala:517–520`及两个错误资源。独立源码核查定位后主线程实读 `AnalysisSuite.scala:1529–1563`、`SQLQuerySuite.scala:4747–4789`、`ParametersSuite.scala:772–802`，另实读ParametersSuite.scala:65–80,339–361,463–490,595–609的大小写/缺参/多余及混合marker/非法内层collection参数断言；源位置和global stop直接单测的缺口见下文；没有执行JVM、Explain、SQL parser或ExecuteImmediate场景。函数named argument不是查询参数，不混用两个机制。

[永久参数表达式与查询包装](catalyst-logical-plan.md#parameterized-query)提供原PARAMETER/PARAMETERIZED_QUERY身份、不可求类型的未绑定标记和真实argValues表达式字段。[MoveParameterizedQueriesDown与BindParameters](../../modules/query/catalyst/src/analysis/parameters.cpp)保留原resolveOperatorsWithPruning、默认UnknownRuleId；没有安装为缩减默认Resolution，完整原批次仍拒绝组装。

Move规则先确认参数包装普通子树中有真实SupervisingCommand，再沿COMMAND向下遍历；通过其同步with_transformed_supervised_plan递归处理嵌套监督命令，把同一类包装/原参数转入最内层监督计划，不暴露为命令普通children。SupervisingCommand沿原LeafCommand角色，方法不保留transformer闭包；现有实现覆盖源角色及测试消费者，实际Explain/Describe producer和执行仍待各自owner，不宣称命令可运行。

Bind等待child不含UNRESOLVED_WITH且全部参数值resolved，保持CTESubstitution前置。named在此时检查名字/值长度，以zip-to-map保留最后一个重复名字，再验证全部剩余args，按精确case-sensitive名字替换。positional验证全部参数（含未使用值），先遍历收集唯一int32文本位置，排序后编号，再第二次替换；重复offset用同一值，多余args忽略，缺少或不同家族的marker保持未绑定。PosParameter.pos是SQL文本offset，不是参数数组索引；PG的$N在未来adapter接线时必须另核重复/空洞/作用域，不能直接套用此索引机制。

内部bind保留原**每次调用一个stop变量**：首次访问ParameterizedQuery时先设置stop，再处理它自己的argValues；其child和后续兄弟由!stop剪枝，不改为仅阻止该子树的“改良”算法。SubqueryExpression显式递归with_new_plan，每次递归独立stop；参数名/位置映射沿同一绑定环境。内层包装的argValues可先取得外部参数，内层query留待自身之后的规则调用绑定，避免外部args泄漏。直接嵌套包装及全局stop/逆遍历位置排序的本地断言来自固定源静态合同，已搜索的上游Scala tests没有对应直接构造用例，不把ExecuteImmediate SQL例子称为该顺序的完整证明。

参数允许值沿源结构白名单递归核查，当前已有Literal、CreateArray/CreateMap/CreateNamedStruct、MapFromArrays及Alias；外层是collection也不豁免其内部不允许表达式。MapFromEntries/VariableReference永久节点尚缺，不以同名NativeCallable冒充；对应producer/type分支未开放，后续节点迁入须补同一白名单及测试。绑定不求值、不解释行数据，只保留传入表达式身份，计算继续由既有DuckDB compiler/Task承担。

INVALID_SQL_ARG保留42K08、name与arg表达式Origin；CheckAnalysis在原seed检查后接Parameter→UNBOUND_SQL_PARAMETER/42P02、原name和marker Origin，失败不标analyzed。名字/值数量损坏属于内部错误，未解析args和CTE先等待，不提前判非法。native compiler继续拒绝剩余未绑定marker；不吞绑定错误、回旧全局LP或制造Gather。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| frontend/analysis / 参数producer | PG参数值/类型/Origin/位置与调用作用域映射、registry/API及默认Resolution完整安装仍待接；本批框架不能当成SQL参数支持证明 |
| plans/execution / 监督命令 | Explain/Describe等具体SupervisingCommand及真实后续分析/执行未迁；当前只证明原同步下移/隐藏计划合同，不增加执行阶段 |
| expressions/native / 剩余参数值域 | MapFromEntries、VariableReference等实际节点/绑定与完整Task值生命周期仍缺，须沿原类型/会话owner补齐；未开放域明确拒绝，不做框架常量计算或generic row serde |
| analysis / 全链与复杂组合 | 完整CTE/子查询/动态SQL组合、所有错误优先级及跨实例恢复未证；源全局stop保持，未来producer不得靠自改遍历掩盖不兼容 |

本地集合参数由真实DuckDB原生表达式求值并比独立SQL；不等于完整PG、Explain、ExecuteImmediate或Task执行。


<a id="resolve-binary-arithmetic"></a>
## ResolveBinaryArithmetic 与日期天数分派

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，已核读 Analyzer.scala:544–549 及 BinaryArithmeticWithDatetimeResolver.scala 全文。[规则](../../modules/query/catalyst/src/analysis/resolve_binary_arithmetic.cpp)保留 BINARY_ARITHMETIC pruning、原 RuleId、resolveExpressionsUpWithPruning 和 childrenResolved guard；[helper](../../modules/query/catalyst/src/analysis/binary_arithmetic_with_datetime_resolver.cpp)保留原独立职责，不代替普通数值的 coercion/native binding。

当前永久 Add/Subtract/Multiply 域中，Date+非String 或反向加法产生真正 DateAdd；减法先保留 timestamp/右Date 的专门分派边界，再以 Date-非String 产生 DateSub。Date+Date 按源产生 DateAdd 后由其输入检查拒绝；Date-Date 需要 SubtractDates，明确拒绝。日期与 String 仍原样留给后续类型规则，不能在此直接求值/猜测转换。非日期普通算术保持原节点。原遍历不进入子查询持有的 LP；不添加 Gather 或物化。

**尚未完成的源范围（仍属最终目标）：** [Divide永久描述/原类型规则与非双Decimal前置](#division-type-coercion)已迁限定域，完整Decimal及默认接线仍缺；TimeAdd、DatetimeSub、SubtractDates/Times、DateAddInterval、YM/DT interval 及其 Multiply/Divide 节点和资格仍缺。DuckDB 只有一个 INTERVAL 域，不能按名字将它伪装为源 Calendar/YM/DT/DAY 子域；目前命中 interval 路径均明确 UnsupportedAnalysisPath，包括源某些同类 interval 原样分支，待原生类型/运算合同核实后补齐。timestamp 减法也明确拒绝。输入未定型NULL、完整日期coercion及默认 Resolution 接线另须原类型/分析模块承接；DateAdd/Sub起始值的String/Timestamp分支已由[两个原日期类型规则](#datetime-operations-coercion)独立接入，不代表完整类型批次。没有安装局部子集冒充完整默认 Analyzer，默认批次仍拒绝组装。

[直接消费者/测试](../../modules/engine/duckdb/tests/date_days_test.cpp)核原分派、交换加法、嵌套自底向上就绪、未就绪/已分析跳过、原树/输出身份/tag、错误类型与未支持路径；连接真实 native compiler 执行闰日/负天数/三种有符号 day 类型、typed NULL、重复行、跨实例重新绑定和原生错误。[节点、计算及待办 owner](catalyst-expressions.md#date-days)。本批五项聚焦记录通过；上游 DateExpressionsSuite 的 date_add/date_sub 为节点行为依据，未发现独立 resolver suite；没有运行 JVM。


<a id="datetime-operations-coercion"></a>
## DateTimeOperations / ANSI DateTimeOperations

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，已核读 TypeCoercion.scala:347–404、AnsiTypeCoercion.scala:239–250、TypeCoercionHelper.scala:681–729 及 TypeCoercionBase.scala:54–67。[两个具体规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/datetime_operations.hpp)/[实现](../../modules/query/catalyst/src/analysis/datetime_operations.cpp)继承真实 TypeCoercionRule，保留各自 canonical RuleId、childrenResolved 门禁及原 before/after propagation；没有另写遍历或以局部列表替代默认类型批次。现有 CombinedTypeCoercionRule 真实消费两项 transform，后项接收前项结果；不是逐规则遍历全计划。

[两个原 helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/datetime_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/datetime_type_coercion.cpp)在当前 DateAdd/Sub 永久节点域保留原分支：普通 helper 对 Timestamp 或 String 起始值插入 Cast(startDate,DATE)；ANSI helper 仅 Timestamp，String 原样保留。没有 literal/foldable/预先可解析的附加条件；只改 startDate，不改 days，不在 helper 中计算日期或吞掉 Cast 错误。DuckDB 的 TIMESTAMP/TIMESTAMP_TZ 与秒/毫秒/纳秒精度类型均通过原生 Cast 适配；不另造 Spark 类型域。SQL时区/转换结果以同查询的 DuckDB 语义为准，不宣称 JVM全部日期兼容。

沿既有 CastSupport::CastFactory 接缝调用 query-owned binder；匹配时缺 provider、未绑定/错误孩子/目标/TRY_CAST 描述及 provider 异常明确拒绝/传播，不插未绑定 Cast 或静默旧链回退。transform 持有不可变 helper 的 shared ownership，承接源 closure 生命周期；factory及其 native 查询上下文的寿命仍由调用方负责，不能序列化 Rule/factory跨Worker。描述本身可经既有 native compiler 在新实例重新绑定，完整环境/UDF/Task恢复仍未闭合。

源测试依据为 TypeCoercionSuiteBase 的 Datetime operations:403–430 及 ruleTest:102–118，普通 TypeCoercionSuite:499 与 AnsiTypeCoercionSuite:32,65 均注入各自具体规则，继承相同 Timestamp/TimestampNTZ→DATE expected，以 FixedPoint(3) 比较 Project/Alias。不能将 ANSI suite 缺少本地重复测试误写成没有测试。该源测试不直接覆盖 String、未解析孩子或 Combined 次序；这些合同从源实现推导，本批 C++ 独立断言验证，未运行 JVM。

[直接测试](../../modules/engine/duckdb/tests/datetime_coercion_test.cpp)连接两个真实规则、原 FixedPoint(3) 夹具、CombinedTypeCoercionRule、CastSupport 与 DuckDB compiler，核 Timestamp精度/时区域、普通String/ANSI保留、typed NULL/坏日期文本错误、日数域不被扩大、身份/tag/原树/固定点、未就绪/analyzed、provider资格/错误、transform生命周期、真实列批次NULL/重复与生产实例销毁后的描述重绑。原类型传播框架仍由既有 type_coercion_rule 测试验证；不把本批局部字段转换当作新类型传播算法。本批最终四项记录通过，范围为两个日期规则/native组合、日期节点、原传播框架与模块边界。首轮因新测试夹具漏实现RuleExecutor.name及误用protected RuleId接口而编译失败，未执行测试；第二轮其余三项通过，新日期coercion测试发现独立规则ID仅在源测试域登记。已据固定 RuleIdCollection.scala:183–206 保留原登记域，通过现有 testing_rules 参数作显式测试模式适配；不能把测试ID移入生产表掩盖问题。最终生产路径须经 Combined.transform，独立规则测试显式开启测试ID。

全图迁移隔离分支已适配Datetime原完整消费者：实际普通/ANSI规则及Batch经NodeFactory/Member持有，Cast服务显式捕获受控连接与真实Attribute输入列表；坏工厂、TRY工厂和计数闭包沿确切PlanningClosure，保Combined顺序及原规则ID域。保原21处check调用（含辅助函数）、8处rejects调用、全部原字符串与SQL，新增独立构造frame退出及GC后producer连接释放检查，再通过显式Root在新实例恢复原日期描述。未改日期策略、类型支持或产品执行机制。 不替代完整注册范围或独立审查。


**非阻塞待办，仍属完整目标：** 两个 helper 的 SubtractTimestamps 混合日期/时间戳/NTZ分支，以及普通 helper 的 TimeAdd(String) 分支，依赖相应永久节点，尚未移植；没有按名称或通用函数节点模拟。未定型NULL、[String day/普通StringLiteralCoercion](#string-literal-type-coercion)及ImplicitTypeCasts已有当前节点域，剩余NULL/类型资格及完整 ANSI/普通 combined 列表与 Analyzer默认组装仍须原模块补齐；ANSI String 保持未解析，由其上游源转换负责，compiler明确拒绝未解析描述。完成条件是所有必要原节点/分支、native资格、源序列和真实默认分析/PG交接验证，不以当前两条可运行规则作为整个 TypeCoercion 完成。


<a id="implicit-type-coercion"></a>
## ImplicitTypeCasts / ImplicitTypeCoercion

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，已核读 TypeCoercionHelper.scala:543–632、TypeCoercionBase.scala:365–371、TypeCoercion.scala:180–194、RuleIdCollection 的测试域及 TreeNode.withNewChildren 的等长断言。[规则/helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/implicit_type_coercion.hpp)与[实现](../../modules/query/catalyst/src/analysis/implicit_type_coercion.cpp)保留原 TypeCoercionRule 遍历/传播、childrenResolved 门禁及 shared helper 生命周期。单独apply仍只在显式测试ID域；生产由 CombinedTypeCoercionRule 消费 transform，不扩大源 RuleId 表。

按源次序处理：BinaryOperator 的不同非Decimal类型，或 Decimal+Null 特例，先查 common type，再检查算子 inputType，只有不同时插入真实 Cast；其余Decimal交 DecimalPrecision。没有 common type 或输入域不接受则保持原表达式。ImplicitCastInputTypes 各参数交 native implicitCast，不可隐式转换时保留输入；ExpectsInputTypes 只为未定型NULL构造原生 typed NULL，目标来自声明的 default concrete type，不把String或BIGINT顺便转掉。输入要求与孩子数不符直接拒绝，与源zip后TreeNode等长断言的拒绝边界一致，不丢弃参数。ScalaUDF 永久节点/encoder域尚缺，不用通用 UserDefinedExpression 名字假装该分支。

[原生提供者](../../modules/query/native_planning/include/lemo/native_planning/catalyst_type_coercion.hpp)/[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)仅返回NativeBindings服务，由分析层构造helper，借用同一查询连接而不新增analysis实现库依赖。公共类型由 DuckDB LogicalType::TryGetMaxLogicalType 选择，再由 CastFunctionSet::ImplicitCastCost 核实两侧原生隐式资格；参数目标从已有精确/有限TypeCollection描述中按原生cost选择，NULL使用声明首个default目标；实际Cast复用 compiler.bind_cast，类型绑定不求值实际孩子。没有复制Spark数值提升表、Decimal公式或计算kernel。完整异常传播，未知资格不是None；不完整公共类型视为provider合同错误。类型层负cost不代表已核native函数binder的所有literal-aware路径，后者仍须按原函数/字面量模块补齐资格。已核 DuckDB2.0.0 cast_function_set、cast_rules和types来源。原生类型/转换规则与Spark不同属于既定适配，规则分派和责任不改。

输入约束新增只读 alternatives 访问，供原生provider读取既有描述；不是第二套类型或执行状态。嵌套/别名/带附件的转换、以及尚无合格具体目标的Numeric等抽象族明确 UnsupportedAnalysisPath，留原owner后补，不猜default类型。已满足输入要求可保留原对象；未满足且native成本为负的已核转换返回None；引擎/配置/绑定错误传播，不伪装优化不适用。provider返回的Cast必须保留原孩子、Native模式、有效绑定且满足目标要求，不接受任意替代表达式。

[真实测试](../../modules/engine/duckdb/tests/implicit_type_coercion_test.cpp)连接 ResolveFunctions/FunctionResolution/registry→声明参数类型的 ApplyFunctionExpression→ImplicitTypeCasts→完整原生函数，保留定义/输出身份；另接既有 native 二元算术/比较binder，并验证typed NULL、Decimal职责、Implicit→DateTimeOperations原Combined次序、未解析/analyzed、不可转换保留与compiler拒绝、provider错误/非法描述及closure寿命。注意：source二元换子不伪造 native父绑定；一般Analyzer原生准备的生产接入仍缺，测试显式调用真实binder。新测试初次因读取未解析输出ExprId而失败；随后单项记录因夹具期望更深层错误文本而失败，公开compiler入口实际先拒绝未解析表达式；两处按现有合同纠正。期间补完整公共类型provider的不完整结果拒绝，未改变既有规则行为。最初准备另因optional给不可变AnnotatedType赋值而编译失败，已改emplace，不将runner的environment-failure解释为外部环境故障。其余五项代码/测试未变，当前制品哈希可复用；不据此宣称完整普通/ANSI组合、默认Analyzer或PG SQL已接通。

全图迁移隔离分支已适配Implicit原完整消费者：真实registry/Session/Catalog/ResolveFunctions链路及规则/helper全部经NodeFactory分配；Builder显式捕获原native函数定义，名称resolver与负向provider使用确切PlanningClosure，Combined的Cast服务显式持受控连接。保原23处check调用（含辅助函数）、11处rejects调用及全部原字符串/SQL，未改产品类型选择、默认Analyzer装配或Task协议。native函数定义本身也是托管图节点，Builder直接追踪其Borrow而非按native元数据资格持有（815a57e2c）；collector c06117ad0的三项首轮记录中本Implicit完整夹具构建及执行通过，同轮IN的失败/修正证据另记。作者静态核对不替代独立审查。


待办（不从最终目标移除）：完整普通/ANSI typeCoercionRules原序列、ProcedureArgumentCoercion、DecimalPrecision、其余输入族/附件及ScalaUDF、默认分析的native父节点准备与真实目录供给仍未闭合；完成须补齐必要原规则、native资格、真实消费者及范围匹配验证。固定 TypeCoercionSuite 的 datetime comparison/NULL输入主题已读取，Numeric NULL的源Double预期不被拿来冒充本native抽象族已支持；未运行JVM套件。


<a id="conditional-type-coercion"></a>
## CaseWhenCoercion / IfCoercion

PG bound ingress 的 CASE/COALESCE 异型结果也复用同一 type-only 查询，分支内 Cast、实际子查询类型和公开输出边界见 [LP-BOUND-28](planning-kernel.md#bound-conditional-results)。该入口接线未编译或运行，不复用下文旧规则测试结果作为本次验证。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，已核 TypeCoercionBase.scala:295–310、TypeCoercionHelper.scala:225–240,495–535 及普通/ANSI对应suite。[两个原规则及helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/conditional_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/conditional_type_coercion.cpp)沿真实 TypeCoercionRule；If对所有未就绪孩子等待，CaseWhen仅在命中其自身且孩子未就绪时等待；各自canonical ID仍属源测试登记域，生产Combined只消费transform。普通与ANSI原列表均为CaseWhenCoercion→IfCoercion，未以这两项代替完整列表。

IfTypeCoercion严格先处理异型两值：查wider type，成功只改值、保留predicate；None则整个If保留，不能落入后续NULL条件分支。只有两值已同型才把字面量NullType条件改为BOOLEAN typed NULL，或给其它NullType条件增加真实Cast(BOOLEAN)；不修复普通非Boolean条件。异型值+NULL条件需要后续FixedPoint轮次，不能一次调用偷偷多做另一分支。CaseWhenTypeCoercion只归并THEN及已有ELSE的值类型，conditions/次序原样保留，缺省ELSE仍缺省；没有共同类型保留原表达式，异常不捕获为None。sameType复用现有递归结构比较，忽略NULL性/metadata，保留类型/collation与字段名要求；FieldNameEquality由查询配置提供，默认严格比较。

**必要native适配：** Spark helper只传DataType即可进行其类型选择；DuckDB CASE用ExpressionBinder::GetExpressionReturnType保留整数/字符串literal绑定信息，并从ELSE开始归并。只传LogicalType会丢掉合法字面量窄化、改变Decimal精度。故[原生provider](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)接收不可变值表达式及hasElse上下文，仅用DuckDB元数据API生成binding type，调用TryGetMaxLogicalType并NormalizeType；无ELSE只以SQLNULL类型作native归并种子，不给LP补ELSE。源规则的分派/改写次序不变；类型和实际Cast仍由DuckDB提供，不复制Spark数值/Decimal公式。

类型探针不执行分支、不编译完整子查询或读取数据：Literal由原生BoundConstant与GetExpressionReturnType产生literal信息；引用及已知普通结构保留计算类型；Alias/UnaryPositive委托孩子；Cast的native绑定不会凭type-only identity被拆掉；已有ApplyFunction/算术定义可恢复原生表达式形状，根slot才委托实际孩子。INTEGER_LITERAL/STRING_LITERAL是原生绑定临时类型，Normalize后才返回LP。未知literal敏感节点、复杂/别名/带附件的转换及非默认collation明确拒绝，留原owner补合格provider。原生层只返回ConditionalTypeCoercionBindings服务，分析层持有helper，模块依赖方向不变。服务借用同查询native上下文，不跨Worker传Rule/factory；仅描述可按已有compiler重新绑定，不宣称完整环境/Task恢复。

源测试实际分别位于普通TypeCoercionSuite:1184–1253与AnsiTypeCoercionSuite:620–689，不是ANSI继承普通suite。If覆盖Int/Long、NULL条件、AssertTrue的NULL条件、数值及两种模式不同的String选择；CaseKeyWhen主题只有后两项是CaseWhen值/ELSE类型转换，首项属于ImplicitTypeCasts。未运行JVM，不把源String/Decimal目标直接当作native预期。源ruleTest用FixedPoint(3)，但混合“改值+改NULL条件”未在该主题测试；新增混合验证使用足够且显式报超限的10轮上限，保留原RuleExecutor先检查超限再判稳定的语义，不为通过而改迭代器。

[直接测试](../../modules/engine/duckdb/tests/conditional_coercion_test.cpp)连接两个真实规则/helper、原RuleExecutor/Combined、已有CastSupport与完整Native CASE表达式；核分支优先顺序、NULL条件两步、条件与缺省ELSE保留、Decimal与literal宽度的独立DuckDB SQL类型/值对照、BOOL组合cast、Nested CASE/If、选中/未选中错误、列批次NULL/重叠条件/重复、描述跨实例重绑、身份/tag/原树/固定点、未就绪/analyzed、provider None/异常/无效类型/TRY拒绝及closure寿命。字段名resolver组合和其他未覆盖类型/probe域保留待办，不据源码未见问题扩成验证通过。仅元信息断言覆盖同型复杂Schema忽略NULL/metadata，不把它写成复杂类型转换或Task验证。本批五项最终记录通过，范围为本规则/native组合、原Conditional节点、Implicit规则、TypeCoercionRule及模块归属。独立审查后补充Cast identity/UnaryPositive、原生cast_to_type根slot及未知节点拒绝的探针单项记录通过；expected根slot类型来自实际compiler输出的原生表达式，非规划probe本身。生产代码与其余四项测试/制品未变，复用上面五项报告中的对应通过证据。前两次准备因新测试漏RuleExecutor头文件、派生规则vector需显式转基类vector而编译失败，均未执行测试；已按既有接口修正，不改保护/断言语义，不将runner的environment-failure写成外部环境故障。

规划图迁移分支已完整适配原catalyst_conditional_coercion注册夹具：If/CaseWhen helper、实际FixedPoint/Combined与原native服务均经NodeFactory/Member，失败/None/无效类型/TRY回调显式捕获。原35处check、9处rejects及全部字符串预期保留；新增一处weak Connection释放检查，producer构造frame结束并collect后再用新实例执行保留描述，避免frame pin使旧寿命断言间接化。未新增条件类型策略；collector2c50148d0的除法/条件转换三项记录三项集中构建及实际执行全部通过，原分支/NULL/错误/closure边界和新增producer释放/跨实例恢复均通过。新独立审查未执行，不扩大到完整条件类型族或Task/PG入口。


待办仍属最终目标：literal敏感其余节点、复杂类型/附件/alias/collation合并资格、完整普通/ANSI类型列表和native父绑定准备、生产配置/目录与默认Analyzer/PG/Task交接尚未闭合。缺能力明确拒绝，不以默认No-op或旧链补位；本批原分支结构不要求当场补齐全部类型及函数。


<a id="in-type-coercion"></a>
### InConversion 与 InTypeCoercion：列表、子查询及 native 类型接缝

固定底稿为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 TypeCoercionBase.scala:233–254、TypeCoercionHelper.scala:258–303、普通/ANSI typeCoercionRules 原列表、对应两 suite 的早触发主题、AnalysisSuite 的 SPARK-8654，以及 subquery.scala 的 ListQuery。普通与 ANSI 的相对位置均为 Combined 内 CollationTypeCasts→InConversion→PromoteStrings；本批没有用单规则替代完整默认列表，默认 Analyzer 的原门禁仍保持。

[原规则与 helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/in_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/in_type_coercion.cpp)沿既有 TypeCoercionRule、childrenResolved、analyzed 与 before/after 类型传播；生产 Combined 消费 transform，canonical RuleId 仅按原测试登记域使用。列表仅在存在精确异型成员时查询 wider common type；成功后对**全部 children**造真实 Cast，包括本来已为目标类型的孩子，保持顺序、重复、legacy 配置。None 保留整式，真实错误不吞成 None；空列表/同型列表不补造父级 native proof。

IN-subquery 仅匹配未 resolved 且 LHS 宽度等于完整 plan.output 宽度的 ListQuery；不把 guard 改成 childOutputs/numCols。逐对求完所有公共类型，任一 None 则整式保持且不造任何 Cast；先前 None 不能隐藏后续 pair 的真实异常。全部成功后，先构造 RHS，再构造 LHS；仅精确异型列转换，RHS 用原 name 的新 Alias，未变列复用原 Attribute。任一侧变化即包 Project，包括只有 LHS 转换；ListQuery.with_new_plan 保留 exprId、outerAttrs、joinCond、hint、numCols 及已有配置。该 Project 是原逻辑投影，不增加执行阶段、Gather 或强制物化。

[原生服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)只返回 InTypeCoercionBindings，分析层不取得 DuckDB 连接/计算职责。列表按 DuckDB2.0.0 ExpressionBinder::ResolveCoalesceType 的 IN 路径，从 value 起按列表顺序调用 BoundComparisonExpression::TryBindComparison(COMPARE_IN)，保留原生 Decimal/VARCHAR 调整；子查询按 BindExpression(SubqueryExpression) 的逐列路径调用 TryGetMaxLogicalType，现与 PG ingress 共享 `find_native_subquery_comparison_type`；该服务只在原生返回 false 时给 None，不完整类型与事务/引擎错误继续传播。两者不能误用 CASE 的 ELSE-first merge 或一套 Spark 数值提升表。输入表达式上下文复用已有 literal-aware metadata probe，Normalize 后仅输出计算类型；Cast 用同查询已有原生 binder，不求值输入、不编译全子查询。

PG 已绑定 IN/NOT IN 的[adapter 接入](planning-kernel.md#bound-in-subquery-types)复用相同 pair 类型服务，并按实际两侧类型生成 Cast 和 RHS Project；不拿 PG 共同类型声明或普通列表 IN 的 COMPARE_IN 规则代替。adapter 的 quantified RHS 槽按真实子计划输出定型，原描述仍由 DTO 校验宽度、类型声明及槽位置，未新增量词或 PP。新增断言仅写入源码，未编译、未运行；本节已有历史结果不覆盖这次改动。

类型改写和原生父级准备分开：现有 compiler.bind_in / bind_in_subquery 真实消费同型描述，提供 native IN 或 row/order proof；源 helper 不为“同型但未绑定”偷偷补无变化分支。绑定后的 IN 由完整原生表达式执行；绑定后的 IN-subquery 被现有 RewritePredicateSubquery 消费为逐列等值半连接。后者仍不能直接 Task compiler 执行，生产 Analyzer 的统一 native 准备及完整默认批次尚缺，不能将测试中的显式准备称生产 SQL 接通。

[本批直接测试](../../modules/engine/duckdb/tests/in_type_coercion_test.cpp)覆盖原规则/FixedPoint/Combined、全部 Cast、NULL/重复/列批次、独立 DuckDB SQL 结果及 native 错误、两侧/多列 Project 与 Alias 身份、ListQuery 附件、全列 None/后续异常、宽度门禁、原生准备到真实 RewritePredicateSubquery、描述跨实例重绑和 helper 生命周期。首轮七项记录中其余六项通过；新增测试先因从未解析Project输出读取ExprId失败，改为核Alias自身身份；第二次单项记录因拒绝夹具未提供外部字段输入域，先被BindReferences拒绝而非预期Task unsupported出口。按已有合同补足夹具后，最终单项记录通过。两处均为新测试夹具修正，生产代码及其余六项未变；保留实际混合/失败报告，不把它们写成整份通过。最终源码指纹、当前新测试和其余五个C++测试制品摘要及模块归属范围须配对后复用，不重复扩大回归。

全图迁移隔离分支已适配上述IN原完整消费者：规则/FixedPoint Batch改为NodeFactory及强Member，类型/Cast/比较绑定采用现有显式PlanningClosure，列查询和Cast观察计数由owner内托管对象持有；HintInfo仍为原生不可变元数据。保留原32处check调用（含辅助函数）及8处rejects调用、全部原断言字符串和SQL对照；另增加一处producer弱连接释放检查，独立构造frame结束并collect后确认原Connection销毁，再在新实例通过显式Root重绑原IN描述。ListQuery附件、全列查询后禁止部分Cast、真实半连接改写及Task unsupported门禁均保留，未改产品规则/类型策略。collector c06117ad0三项集中构建成功，FunctionArgument/Implicit通过，IN原Hint外部指针断言失败；依据[catalyst-logical-plan既有raw/owned快照合同](catalyst-logical-plan.md)，夹具改核withNewPlan保留原ListQuery内部hint快照身份且值仍等于raw输入，保留其余附件/身份预期。 不据静态适配关闭生产完整支持域或独立审查。


待办及完成条件（原 owner 即本节）：复杂/别名/带附件类型、非默认 collation（需要原生 collation 函数准备）、其余 literal-sensitive probe 域仍明确拒绝，逐项核证原生绑定与错误域后补齐；不能以拒绝为已覆盖。普通源 suite:1538–1553 与 ANSI:905–920 各三项主要覆盖未解析孩子及异型全 Cast；普通 STRING / ANSI LONG 的类型选择和 SPARK-8654 的 BOOL/INT 源错误不照搬为 DuckDB expected，本批以原生结果为准。未在这些主题发现 IN-subquery 专项 suite，不声称完整专项复刻。字段/附件全部组合、完整默认类型序列/配置、默认 Analyzer→native 准备→子查询优化、生产 PG/Task 与多机尚未验证，属于原目标剩余范围。


<a id="window-frame-type-coercion"></a>
### WindowFrameCoercion：原 RANGE 边界规则与 native 准备

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 TypeCoercionBase.scala:376–380、TypeCoercionHelper.scala:647–676、普通/ANSI canCast与列表、两suite窗口边界主题、windowExpressions.scala及Timestamp/NTZ原类型定义。原位置均在DateTimeOperations后，普通后继StringLiteralCoercion、ANSI后继GetDateFieldOperations；普通用Cast.canCast、ANSI用Cast.canAnsiCast，C++两种查询配置的计算资格仍统一由其native服务提供，不能复制Spark转换表或将局部规则当完整默认列表。

[原规则/helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/window_frame_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/window_frame_type_coercion.cpp)复用TypeCoercionRule/Combined/CastSupport。规则仅在命中单排序键WindowSpecDefinition且order未resolved时等待；**不添加整个spec/partition/frame的childrenResolved门禁**。Helper仅处理单排序键SpecifiedWindowFrame(RangeFrame)，依次lower、upper。特殊边界、DATE排序、源TimestampType排序不转换；其它精确异型边界才问canCast，true造原Cast、false保留，原错误传播。Native callback的nullopt另表示未核证域，明确UnsupportedAnalysisPath，不能混成false或默默透传。

源TimestampType代表UTC时间点，TimestampNTZType代表本地无时区时间且没有上述豁免；按[项目类型合同](../design/types.md)，本批分别映射DuckDB TIMESTAMP_TZ与TIMESTAMP，不把所有时间戳精度类型一概豁免。原生TIMESTAMP±INTERVAL合法，但没有INTERVAL→TIMESTAMP转换；服务从真实GetCastFunction的IsNullCast得出false后保留区间边界，后续原生窗口准备仍可接受。其它时间戳精度族/角色映射留待核证，不据此声明完整datetime类型覆盖。

原Scala每次匹配会copy spec/frame；C++在边界未变时保留原对象及native附件，避免仅丢附件导致fastEquals改变/反复重绑。边界实际增加Cast时新建原RangeFrame和spec，保留partition/order对象，清除与旧boundary表达式或类型绑定的frame comparison/RANGE proof，交已有compiler.bind_window_spec重新准备。这是源树不变时稳定性与native附件失效的适配，不新增窗口阶段或第二份计算权威；规则本身不求值、不计算帧、不引入Gather/普通算子物化。

[native服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)借用同查询连接，只返回WindowFrameTypeCoercionBindings；资格查询复用现有default-only注册探针，拒绝未知用户Cast环境，不执行未核证binder/计算回调。对已核原生无转换（null fallback）返回false；对具有实际原生Cast且由CastIsInvertible核实的整数安全拓宽返回true；其它存在的转换仍是unknown，明确拒绝。复杂/别名/类型附件沿现有qualified门禁拒绝。实际Cast复用已有compiler.bind_cast，描述不携带连接，之后可在新实例重绑。

[直接测试](../../modules/engine/duckdb/tests/window_frame_type_coercion_test.cpp)在真实RuleExecutor FixedPoint(3)/Combined中覆盖原三个主题（未解析PARTITION BY下INT→BIGINT、DATE、special）、原排序就绪门禁、ROWS/多键/无键/unspecified不匹配、标签/Alias身份/原树、上下界调用与错误顺序。真实DuckDB执行新增Cast并准备frame比较/order/RANGE算术；检查改写前证明、改写后失效、重绑稳定及反向边界错误，另覆盖NTZ/INTERVAL已知无Cast但合法RANGE、narrowing未知拒绝、原子表达式错误不提前求值、用户Cast注册拒绝、描述跨实例恢复和helper闭包寿命。源普通suite:1628–1661与ANSI:950–983各三项已核，未运行JVM。

全图迁移隔离分支已适配WindowFrame原完整消费者：NodeFactory创建实际规则/Batch并由Member持有，CanCast/正常Cast及失败顺序观察通过确切PlanningClosure捕获实际服务与owner内计数对象。保原25处check调用（含辅助函数）、8处rejects调用、全部原字符串及真实native frame/RANGE准备场景；跨实例描述通过显式Root保留，新增独立构造frame退出及GC后的producer弱连接释放检查，再在新实例执行原边界Cast。未改DATE/TZ豁免、NTZ规则、Cast资格或产品窗口执行支持域。 不替代最终注册范围核对或独立审查。


待办及完成条件（原owner本节）：有损/可能缩窄的整数、浮点/Decimal/字符串等边界Cast、复杂/别名/附件和用户Cast环境、其它datetime精度映射须核完整native RANGE绑定语义/错误域后补资格；本批不把所有可绑定Cast均认作RANGE边界改写已安全。ROWS保持既有规则职责，不能用本规则补ROW offset类型。默认类型序列、Analyzer统一native准备、生产PG/WindowExec/Task仍缺。既有NthValue/ranking编译出口只支持限定ROWS；本批RANGE证据止于native帧/算术准备与边界Cast求值，**没有完整RANGE窗口执行结果或多机证明**。这些属于最终目标的未完成项，不以本限定合同缩小原范围。


<a id="function-argument-type-coercion"></a>
### FunctionArgumentConversion：原多分支 helper 与 native 公共类型

固定 Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 TypeCoercionBase.scala:259–264、TypeCoercionHelper.scala:225–239,309–419、普通/ANSI原顺序及对应suite、CreateArray/CreateMap/Concat/Coalesce/Least源描述。普通位于DecimalPrecision→BooleanEquality→FunctionArgumentConversion→ConcatCoercion，ANSI无BooleanEquality项；本批不装配缺项的默认类型列表。**完整源helper尚未闭合**：本批迁入已有永久节点对应的五类匹配，缺失的源专用角色及其规则分支仍是最终范围，见下方待办。

[原规则/helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/function_argument_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/function_argument_type_coercion.cpp)沿TypeCoercionRule/Combined/CastSupport。规则先检查全部childrenResolved；haveSameType与castIfNotSameType均走既有递归sameType，忽略NULL性/metadata并接查询FieldNameEquality，不能误用精确AnnotatedType相等。空/单元素为同型；只有异型命中才问类型服务，成功仅Cast非sameType孩子。CreateArray与CreateMap复制保留空集合配置，Coalesce复制保持短路结构。Array Concat还须全部孩子为原生LIST/ARRAY族；标量Concat由后续原规则负责，不冒充数组匹配。

CreateMap先检查keys/values等宽，任一组异型才命中；**先查询keys公共类型并创建key Cast，再查询values并创建value Cast**，即使另一组原本同型也会查询。每组None只保持该组，不能像InSubquery一样改成全式原子None或先求完双方类型再Cast。按键值交错重建；一组仍异型时，原CreateMap校验仍拒绝该节点，不能拿部分改写称可执行。奇数参数直接由helper保持，再由原结构化arity错误拒绝。Least保留独立findWiderTypeWithoutStringPromotion职责，不能把它混入普通common服务。

[native服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)只返回FunctionArgumentTypeCoercionBindings，借用同查询连接。immutable owner和值上下文支持相应原生算子的绑定；当前一般common核CreateArray、CreateMap、Coalesce，独立无字符串提升入口核Least。原生list_value的模板推导（Map分别用key/value list_value）、Coalesce和Least均委托TryGetMaxLogicalType，保留值顺序和已有literal-aware metadata probe、最终Normalize。模板推导按InferTemplateType跳过相同候选，Coalesce/Least按各自原生循环逐项merge；不复制Spark提升/Decimal公式、不执行孩子或整子查询。复杂/别名/附件、非默认collation和未核probe域明确拒绝，已核无公共类型返回None，真实错误传播。实际Cast复用compiler.bind_cast。

Concat的C++ native definition额外保存Operator/Function种类，二者NULL语义不同。源换子通过现有copy保持该身份，旧definition的输入签名不匹配时仍为未解析；不能读取旧输出当新类型证明或丢掉kind。显式bind_native_concat(...,原kind)才生成新证明。**默认本批common服务仍拒绝array Concat上下文**，不是悄悄调用旧规划链；测试中的另一个显式native类型提供者只对具名LIST夹具核结构与重绑，不据此宣称默认数组资格完成。

[本批测试](../../modules/engine/duckdb/tests/function_argument_type_coercion_test.cpp)通过真实FixedPoint(3)/Combined接入CreateArray/Map/Coalesce原生完整表达式，与独立DuckDB SQL比类型和值（含Decimal/NULL/String literal）；验证目标同型孩子复用、配置/alias身份/标签、未解析/analyzed门禁、空/单/奇数、Map键值None/调用与Cast顺序及后组错误、Coalesce短路错误、原生重复key错误、Least独立服务及INTEGER列批次/NULL、类型附件sameType元信息、collation拒绝、坏provider与描述跨实例重绑/闭包寿命。数组Concat夹具额外断言旧proof失效、kind保留，显式重绑后比较两种NULL行为；该段为alternate provider的限定交接，非默认数组能力。字段名resolver组合、其余probe/类型域未验证。

全图迁移隔离分支已适配FunctionArgument原完整消费者：实际规则和FixedPoint Batch经NodeFactory分配，Batch用Member持规则；Map事件/调用计数改由owner内托管对象持有，公共类型与Cast闭包显式捕获实际服务及该对象。数组Concat限定provider显式持原服务和受控native连接，仍保默认provider拒绝及Operator/Function重绑。保原30处check调用（含辅助函数）、9处rejects调用、全部原断言字符串和SQL；另加独立构造frame退出及GC后producer弱连接释放检查，再以显式Root在新实例计算原数组描述。未改产品规则或默认类型能力。该证据不替代最终注册范围核对或独立审查。

源普通suite的Coalesce:958–1013、Array:1015–1053、Map:1055–1114、Greatest/Least:1116–1164及ANSI:392–600主题已核；源String/Decimal预期不冒充native oracle，未运行JVM。

待办/完成条件（原owner本节；不从最终范围删除）：

- Greatest 的标准节点、helper 原分支、原生 provider 与 PG bound 接线及直接组合断言已按 [LP-BOUND-38](planning-kernel.md#bound-greatest) 补写，未编译/运行，完整默认组准入未因此开放。ArrayJoin、Sequence、MapConcat、NaNvl、RandStr以及Sum/Average timestamp专门类/角色尚缺；已有通用native函数/聚合不能用函数名冒充源匹配。跟各永久角色引入补齐对应原分支/implicitCast/资格和直接组合；不以本批五类代替完整helper。接受这些源形状前必须补齐必要节点/分支，不能靠默认passthrough宣称已支持。
- 默认array Concat公共类型/附件资格、嵌套与别名/collation/字段resolver/native probe组合继续补证；完成须让正确operator上下文产生原生目标与Cast/附件，并验证kind和真实计算。当前明确拒绝的域不可报已覆盖。
- Least/Greatest 的 plain 原生标量资格分别见 [LP-BOUND-37](planning-kernel.md#bound-least) / [LP-BOUND-38](planning-kernel.md#bound-greatest)，新增域与接线未编译/运行。helper 生成或改写父节点后仍须明确 native rebind；共同类型可选 DOUBLE 不等于已完成其运行验证。
- 完整普通/ANSI类型序列、默认Analyzer的native父准备与目录/函数安装、生产PG/完整Task及多机仍未接通。Map/array/Coalesce/Least的单表达式组合没有数据源/Shuffle/Task/spill验证，不以局部结果代替模块或集成闭合。


<a id="concat-type-coercion"></a>
### ConcatCoercion：原字符串资格分支与 native CONCAT 绑定

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读TypeCoercionBase.scala:328–333、TypeCoercionHelper.scala:423–437、普通/ANSI原顺序、SQLConf.CONCAT_BINARY_AS_STRING及源Concat描述。两列表均在FunctionArgumentConversion之后；本项目已移除concatBinaryAsString配置。[原规则/helper](../../modules/query/catalyst/include/lemo/catalyst/analysis/concat_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/concat_type_coercion.cpp)复用TypeCoercionRule/Combined，仅对Concat的未就绪孩子等待，不另加全表达式门禁。

Empty先保持；按源当前map(dataType).forall的**先完整读取类型**顺序检查all BLOB，全部binary即保持，不咨询转换服务。旧配置短路路线已删除。其余按孩子顺序调用implicitCast(String)，每项None只保持该孩子，不中断后续转换或回滚其他项；真实错误传播。已有字符串复用原对象；返回的Cast须保持原child、native mode、目标VARCHAR和有效绑定/解析事实，坏提供者明确拒绝，不伪造同型描述。

[native CONCAT专用服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)与通用ImplicitCastCost分开：固定DuckDB2.0.0 `ConcatFun`的类型callback可选择VARCHAR并接受numeric等标量，默认通用numeric→VARCHAR cost却可为负。源规则已指定字符串边界后，服务使用typed source与VARCHAR的metadata槽询问固定callback，再由真实CastSet和compiler.bind_cast提供转换；不执行实际值、不加数据槽/输入、不查询整SQL或实现文本格式化。类型callback及实际Cast均归DuckDB，二进制转文本格式不声称等同Spark UTF-8实现。Array/LIST保持原数组域，返回None；其它复杂/别名/附件、非默认collation及custom Cast环境未核证时明确拒绝，不能把unknown冒作已知无转换。

换子继续保留原native definition中的Operator/Function kind；输入不再匹配时旧proof不能使用，可能仍读取到旧data_type不代表新目标。显式bind_native_concat(...,原kind)负责重绑并生成新计算描述，保留Operator传播NULL与Function忽略NULL的差异。all BLOB只保证本规则保持，最终native kind的计算/输出合同仍由其原binder拥有；不以此覆盖原生Function语义。ALL NULL经源规则落到VARCHAR边界，独立SQL对照显式CAST NULL AS VARCHAR，不把原生未定型NULL当oracle。

[直接测试](../../modules/engine/duckdb/tests/concat_type_coercion_test.cpp)在真实FixedPoint(3)/Combined中覆盖数字/Boolean/Decimal/日期时间/BLOB转文本、empty及全BINARY保持、未解析/analyzed、逐项None/异常顺序、完整类型扫描、目标同型复用、alias身份/tag/原树、坏provider/TRY拒绝；断言通用implicit cost为负但CONCAT专用资格成功。真实原生重绑/执行分别核Operator/Function、typed NULL/ALL NULL、BLOB原生签名保持、数组None保持、原始错误延迟传播、custom cast拒绝、描述跨实例恢复及helper闭包寿命，与独立DuckDB SQL比较类型和值。

规划图迁移的历史collector c62828e9d证据仅覆盖此前候选，不覆盖本次旧配置删除。当前夹具保留逐项None/错误顺序、完整类型扫描、ImplicitCast闭包寿命、FixedPoint/Combined、Operator/Function/NULL/数组和坏provider/custom cast拒绝断言；本次未编译或运行，运行结果待验证。


源Concat测试主题在TypeCoercionSuiteBase:295–347，显式使用普通TypeCoercion.ConcatCoercion；ANSI suite虽继承base，继承执行的仍是普通规则，不称独立ANSI Concat主题。已核主题与两个源列表，未运行JVM。未核复杂/别名/collation/custom Cast完整资格及更多编码/时区/类型组合，留本节及原[Concat表达式owner](catalyst-expressions.md)相关待办。完整FunctionArgument helper/默认array公共类型、普通/ANSI默认类型序列、Analyzer统一native父准备与生产PG/完整Task仍未闭合；本批是原规则结构和限定native表达式交接，不证明数据读写/Shuffle/多机/spill。


<a id="stack-type-coercion"></a>
### StackCoercion：原 NULL 字面量规则与懒控制绑定

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读StackTypeCoercion.scala全文、TypeCoercionBase.scala:315–319、普通/ANSI原列表和两个Stack主题、generators.scala的Stack及GeneratorExpressionSuite相关测试。原位置为IfCoercion→StackCoercion→Division，两列表均如此。[原helper/规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/stack_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/stack_type_coercion.cpp)复用TypeCoercionRule/Combined；只对Stack未childrenResolved等待，不新增全表达式门禁或默认子集批次。

hasFoldableNumRows保留精确INTEGER和foldable条件；index0控制表达式原对象保持，不自动Cast BIGINT/非foldable参数。只有精确Literal(NULL,SQLNULL)进入findDataType，变为对应列类型的**Literal**，不造Cast；已有typed NULL、非字面量SQLNULL和其它值不改。类型查找始终针对原Stack的列位置/首个非SQLNULL类型，不能用第一行elementSchema替代，或逐项修改后再影响下一目标；完整列都为SQLNULL时仍保留SQLNULL。

源numRows/numFields是lazy val。C++沿[既有native控制绑定](catalyst-expressions.md#collection-generators)适配：第一次真正需要findDataType且尚无有效NativeStackBinding时，才调用查询提供的typed Binder（现有compiler.bind_stack），每次apply至多一次；它只经DuckDB求行数，不求其它值。全非NULL/已typed NULL/非literal SQLNULL即使控制会抛错也不提前绑定。返回Stack必须保留全部孩子和控制表达式且拥有有效绑定，否则明确拒绝；缺服务不静默保持。结果沿现有Stack复制保留控制事实，正常FixedPoint对返回描述复用，不新增跨查询缓存或将binder/连接写入LP。typed NULL由DuckDB Value(type)规划描述及原类型附件构造，不实现SQL值计算或行展开。

**限定域与未闭合诊断：** 本批有效查列合同限定正行数。现有native num_fields要求rows>0，而Scala原始Double ceil→Int及负步长/取模可能在直接helper上产生不同异常；NULL列与非正/NULL INTEGER控制组合明确UnsupportedAnalysisPath，未迁其完整诊断域，不能称完整helper或所有错误出口闭合。既有Stack.check_input_data_types仍有VALUE_OUT_OF_RANGE，但那不是本新helper已通过的异常证明。后续须在原owner核证源单规则/完整Analyzer检查时机和native诊断，必要偏离按既定讨论流程决定，不吞错、改为默认行数或假装类型成功。

[直接测试](../../modules/engine/duckdb/tests/stack_type_coercion_test.cpp)按普通suite:1255–1314与ANSI:691–750各九项的共同正数主题核Integer/Double/String/全NULL、两列交错NULL、真实native Subtract(3,1)控制；分别保留两suite归属，不拿继承主题冒充独立测试。另核懒绑定/返回描述复用、控制身份、原始值不求值、未解析/analyzed、空/arity/参数类型、typed/nonliteral及带别名SQLNULL不匹配、坏提供者、缺服务、INT_MAX只构造metadata、复杂NULL附件及跨实例描述/闭包寿命。实际后继为规则→native控制事实→ResolveGenerate完整带附件输出属性；typed Literal独立交DuckDB常量执行器。没有安装Stack行生产或把Generator当Scalar执行；scalar compiler仍明确拒绝。首轮五项记录通过；精确NullType匹配收紧后，新增测试最终复验通过，其余生成器/ResolveGenerate/TypeCoercionRule三个未变化制品及模块边界证据限定复用。补充别名夹具的r2/r3由runner记为environment-failure，实际是本批测试代码编译错误（LogicalTypeId/WithAlias接口使用），不是外部环境故障；修正后r4完成构建和执行。未以失败报告替代验证。

规划图迁移分支已完整适配原catalyst_stack_type_coercion注册夹具：Stack binder显式持受控Connection与受管BindCount，FixedPoint/Combined及ResolveGenerate保实际Member；无新行生成能力。原29处check、8处rejects及全部字符串预期保留，新增一处producer弱连接检查，在构造frame结束并collect后核释放，再核保留row facts与typed NULL跨实例执行。原懒绑定次数/控制身份、NULL精确匹配及坏binder边界保持；collector c62828e9d的字符串/Concat/Stack四项记录四项构建及实际执行全部通过，含原懒绑定/ResolveGenerate/错误边界及新增producer释放/恢复。新独立审查未执行，不扩大为Stack行生产能力。


剩余最终范围（原owner本节及生成器owner）：非法行数NULL诊断域、更多复杂类型/附件及控制环境/共享计划组合，默认类型序列与Analyzer统一native准备；真正GenerateExec/Stack完整原生Task行生成、输入数据/Shuffle/写出、取消/恢复及跨实例环境资格仍缺。保留所有目标，不以正数metadata/规则验证代替模块或集成完成；未运行JVM suite、PG SQL或多机执行。

<a id="integral-division-type-coercion"></a>
### IntegralDivision：精确三种整数提升及原生整除交接

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际读取IntegralDivisionTypeCoercion.scala全文、TypeCoercionBase.scala:272–290、普通/ANSI规则列表、普通suite:1696–1717及ANSI:1018–1039、arithmetic.scala:187–249,622–888和ArithmeticExpressionSuite:358–451。原列表顺序是StackCoercion→Division→IntegralDivision→ImplicitTypeCasts，不因独立实施本条而安装默认子集。两个suite各自七类整除提升主题已核读，未运行JVM。

[原helper/规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/integral_division_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/integral_division_type_coercion.cpp)复用CastSupport与TypeCoercionRule/Combined：规则对所有未childrenResolved表达式等待；helper只识别真实IntegralDivide，左后右独立转换精确TINYINT/SMALLINT/INTEGER→BIGINT，已有BIGINT及Decimal/NULL/float/unsigned/HUGEINT/别名类型保持，不能用IsIntegral扩大源匹配。源copy在C++用with_new_children保留mode、Origin/tag及原输入，不求运行值；同型孩子不增加Cast，缺/坏Cast服务明确失败。cast后旧native definition按输入证明失效，随后显式原生重绑。

[DivModLike/IntegralDivide永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/arithmetic.hpp)沿原BinaryArithmetic继承；DivModLike固定nullable=true，IntegralDivide保留Long公开返回型（DuckDB BIGINT）、内部symbol `/`与SQL `div`、原mode/overflow标志和查询上下文角色。输入描述保留BIGINT、Decimal族及尚未获得执行资格的native INTERVAL要求；新Decimal NativeInputType仅描述DuckDB DECIMAL族，不引入precision/scale计算或默认转换资格。两个Spark ANSI interval子域映射仍未核证，不把一个native INTERVAL当作已支持。固定返回域还需校验native provider确实输出无附件BIGINT，不能让异型kernel冒充固定Long。改写/复制后仍依有效输入和mode证明决定resolved。

[原生绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)增加完整kind分派并调用固定DuckDB2.0.0 OperatorIntegerDivideFun::GetFunctions、FunctionBinder与原有NativeExpressionSnapshot/恢复接缝；编译器沿既有BinaryArithmetic恢复/替换输入槽位。本批限定未附带注释的精确 BIGINT 两输入，按[除零策略](planning-kernel.md#查询语义环境的固定与执行交接)检查 ANSI 或 Spark LEGACY 模式；其它形状明确拒绝，不隐式执行decimal→double整除、unsigned缩窄或interval猜测。除法不能进入Add/Multiply的交换/重结合资格。固定native结果、fallibility、NULL传播及计算仍全由DuckDB提供，C++没有除法/溢出/逐行计算实现。

实际核读固定DuckDB2.0.0 arithmetic.cpp:1183–1203,1295–1303,1395–1410及settings.hpp的ErrorOnDivisionByZeroSetting，默认true并由BindDivisionByZero选择原生kernel。绑定和恢复时，Spark 非 ANSI 会话使用 LEGACY 与 NULL-on-zero 内核。其余会话要求 ANSI 和 error_on_division_by_zero=true。模式和冻结设置必须一致，MIN_BIGINT/-1 仍由原生内核处理。原生描述只保留owned类型/常量probe/快照，在新实例重新核对环境及callback，不保留连接/执行器。

**计算语义与未闭合边界：** Spark DivModLike eval是右先求值并可跳过左；本项目Task计算以DuckDB为权威，不复制JVM eval/代码生成。`CAST('bad' AS BIGINT) // NULL::BIGINT`直达native表达式求值器时仍报转换错，而Spark解释路径会先见右NULL并跳过左；真实DuckDB优化SQL却会先折叠该NULL并返回NULL。本批分别断言两个层次，不拿优化SQL冒充原始表达式错误的oracle，也不把直接表达式差异称为完整Task/默认Optimizer缺陷。后续规则的错误消除资格仍须核证实际执行层次/原生准备与优化组合，不能只套用Spark解释器短路假设。QueryContext标签/复制角色保留，但native异常到PG/Task的完整上下文交接仍待原owner。Legacy/TRY、Decimal商结果/精度、YM/DT interval及全部附件/共享环境资格均留原owner，未当成完整DivModLike/IntegralDivide执行闭合。

[新增测试](../../modules/engine/duckdb/tests/integral_division_type_coercion_test.cpp)覆盖两个源suite各七类主题、精确类型/别名/NULL no-op、FixedPoint与Combined、Cast顺序/身份/标签、未解析/analyzed及缺坏服务；真实compiler比较原生SQL商/负数/极值/NULL、除零/溢出、错误不被右NULL隐藏、模式/签名失效、配置变化拒绝和producer销毁后跨实例恢复。[现有完整native Task测试](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp)新增BIGINT属性整除Project及错误输出，没有新增普通算子间物化。r2五项记录的现有整套binary arithmetic（含新增完整native Task整除）、ImplicitTypeCoercion、TypeCoercionRule和module_boundaries四项通过；新增测试经最终r4单项记录通过。r2后仅修正新增夹具的oracle层次/拒绝入口断言，未改产品代码或其余三个测试制品；三制品hash和模块边界相关输入限定复用，不据此声称全模块/全链通过。初轮被runner记environment-failure，实际为新夹具标签模板类型及QueryResult API编译错误；r2失败为错误预期优化SQL保留bad转换错；r3失败为期待未resolved表达式越过compiler前置、在restore入口报错。均修正夹具并保留实际拒绝保护；r4分别核对compiler与restore。未把这些候选失败当成外部环境故障或产品通过。

规划图迁移分支已完整适配原catalyst_integral_division_type_coercion注册夹具：Cast调用顺序由受管CastOrder Member保原输入身份，factory显式捕获原受控Connection，FixedPoint/Combined保实际规则Member。原29处check、12处rejects与全部字符串预期保持，含精确宽度/no-op、Cast顺序、NULL/除零/溢出/模式与producer销毁后恢复；未新增类型或整除策略；collector2c50148d0的除法/条件转换三项记录三项集中构建及原完整场景全部通过，含原生quotient/NULL/错误/跨实例恢复及Cast顺序。新独立审查未执行，不扩大为完整类型转换或默认Analyzer。


**Division前置已分域推进：** [Division owner](#division-type-coercion)现已恢复原BinaryArithmetic非双Decimal分析期类型/lazy及真正Divide/规则/native交接；旧的“Divide节点尚缺、所有未绑定类型不可查询”结论由此替代。双Decimal未绑定结果/native事实、DecimalPrecision与完整默认序列仍缺，未复制Spark精度公式或先native绑定改变原规则资格；具体证据/待办只由新节维护。

<a id="division-type-coercion"></a>
### Division：原分析期类型与左右不对称转换

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。未运行JVM。源次序仍是StackCoercion→Division→IntegralDivision→ImplicitTypeCasts，不能把孤立规则当作完整默认Analyzer。

[永久Divide](../../modules/query/catalyst/include/lemo/catalyst/expressions/arithmetic.hpp)沿DivModLike→BinaryArithmetic继承，保留精确DOUBLE/Decimal输入要求、内部及SQL `/`、nullable=true和evalMode身份；failOnError仅ANSI为true，TRY不沿用父类的ANSI/TRY分支。复制保留mode、Origin/tag及原孩子，旧native定义须与输入/mode/结果域匹配。完整Decimal/JVM计算公式不移植到C++，所有行计算、转换与错误由DuckDB执行。

**已补分析期前置：** 源BinaryArithmetic.internalDataType是lazy，先读取左、右类型；除双Decimal调用结果公式外返回左类型。本批在既有BinaryArithmetic恢复这一非双Decimal路径，并用每个不可变节点的call_once缓存对应源lazy事实；复制/换子构造新缓存，失败初始化不伪装成成功。有效native定义优先返回原生结果，无有效定义时的返回只供分析，不能宣称它是执行结果。双Decimal未绑定仍明确拒绝`native binary arithmetic decimal result type requires binding`，不复制Spark precision/scale推导。现有原生绑定的Decimal Add/Subtract/Multiply结果合同保持。

可查询分析类型不解除check_input_data_types最后的NATIVE_BINARY_ARITHMETIC_NOT_BOUND、resolved、compiler和restore门槛。Alias仍只在resolved后输出真实Attribute，否则为UnresolvedAttribute；TypeCoercionRule传播仍只消费resolved属性。没有给未绑定Add/Subtract/Multiply/Divide伪造definition或foldable资格。父类改动涉及前三种运算，验证包含既有binary arithmetic，而非只测新节点。更多组合仍须核证，不能从这一前置推定默认函数/聚合绑定已装配。

[helper/规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/division_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/division_type_coercion.cpp)沿原TypeCoercionRule/Combined与CastSupport。wrapper对所有children未resolved的表达式等待；helper只认Divide，先读其当前类型，DOUBLE保持、Decimal保持，其余仅左右numeric/SQLNULL均合格时按左后右**两边都**Cast(DOUBLE)，不省略已DOUBLE的右侧Cast。故Double/Int保持，Int/Double双Cast，Decimal/Int保持等DecimalPrecision；未核证alias/类型附件的numeric转换命中明确拒绝。Native拓展数值域采用DuckDB numeric族及真实Cast，不自造转换规则。源双Decimal结果的缺失不靠先绑定`/`绕过，未支持路径仍拒绝。

真实Combined测试保留Division→ImplicitTypeCasts次序，由后者为Double/Int只补右Cast，随后才显式bind_native_binary_arithmetic。ResolveBinaryArithmetic原入口也已纳入真实Divide并调用现有datetime resolver：普通数值保持；interval的原三类Divide节点/native域仍未迁，沿原owner明确拒绝，未假装一个DuckDB INTERVAL已等于Spark Calendar/YM/DT三域。

native provider沿既有完整kind分派、FunctionBinder、原probes/normalize/snapshot和compiler恢复/槽位替换，限定无附件的精确DOUBLE/DOUBLE、ANSI，结果必须为无附件DOUBLE。函数取固定DuckDB2.0.0 OperatorFloatDivideFun::GetFunctions，不能先用native自动转换消除源规则不对称。固定上游按`ieee_floating_point_ops`及`error_on_division_by_zero`选择原生计算callback；Divide消费当前配置并冻结其身份，恢复时拒绝配置漂移，不修改用户连接设置。其它类型/模式仍按原资格拒绝。此处ANSI保留节点身份，不代表Spark全部值/错误顺序等价；DOUBLE实际计算沿DuckDB语义，见下文配置合同。

[新测试](../../modules/engine/duckdb/tests/division_type_coercion_test.cpp)覆盖两个源suite主题中七种内部Divide形状（整型、两向Double不对称、Float、Decimal左及两向NULL），保留Cast顺序/身份/原树、tag/alias、FixedPoint、未解析/analyzed、缺坏factory、非numeric保持；真实Combined后继及数值/interval resolver交接。没有据此宣称源主题的SUM包装/FunctionArgumentConversion SUM分支已闭合。分析前置另对raw Add/Subtract/Multiply/Divide、嵌套未resolved节点、stale定义、并发lazy读取/复制/右类型失败/双Decimal拒绝、Alias输出及compile/evaluate/restore拒绝做反证；真实绑定结果覆盖分析左域。原生测试覆盖商/NULL/除零、mode、签名/配置漂移、producer销毁后新实例恢复；[既有完整native Task测试](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp)新增Divide Project/错误，不增加普通算子间物化。证据只支持所列限定合同，不是完整默认Analyzer/PG/Worker生命周期通过。

规划图迁移分支已完整适配原catalyst_division_type_coercion注册夹具：CastOrder/TypeProbe计数均为受管观察对象，factory显式捕获受控Connection，FixedPoint/Combined持实际规则Member。原8线程读取改经同一Divide Root向owner派发，仍要求两侧各读一次、复制不复用cache、失败后重试；只有bool/整数离开owner。原29处check、20处rejects及全部字符串预期保持，含native配置/NULL/除零/恢复与Decimal未绑定拒绝；未改产品除法、lazy类型或类型策略；collector2c50148d0的除法/条件转换三项记录三项集中构建及实际执行全部通过，8线程Root派发、两侧各一次读取、copy/失败重试与原native边界均保持。新独立审查未执行，不替代整个BinaryArithmetic或默认分析序列验收。


DOUBLE Divide 的 native provider 按固定 DuckDB 2.0.0 `arithmetic.cpp::BindBinaryFloatingPoint` 消费连接的实际计算配置，不再要求关闭默认 IEEE。默认浮点除零的 Inf/NaN、NULL，以及显式关闭 IEEE 后的除零报错或 NULL，均由原生内核产生；不在 Lemo 中实现数值分支。定义身份冻结 `ieee_floating_point_ops` 和 `error_on_division_by_zero`，恢复先检查配置一致，再重绑并核对 snapshot/callbacks，配置改变须重新绑定。节点的 EvalMode 身份保持原样，计算语义采用 DuckDB，不据此声称 Spark ANSI 除零行为等价。IntegralDivide、Legacy/TRY、Decimal 和 interval 准入范围不因这一修复扩大。上游依据包含 `test/sql/function/operator/test_division_by_zero.test` 的默认 IEEE 与显式非 IEEE 场景；未运行上游套件。本项目断言覆盖默认普通值/Inf/NaN/NULL、非 IEEE 报错/NULL、配置漂移、相同输入不同配置的定义不等价、producer 销毁后恢复，以及实际 native Task 投影；源码断言与实际通过证据分别报告。

PG 原生入口也接受声明为 REAL 的除法。两侧绑定为 FLOAT，固定 DuckDB 2.0.0 的 `OperatorFloatDivideFun` 选择 FLOAT/FLOAT 重载，返回 FLOAT。该重载沿用相同的 IEEE 与除零配置及恢复校验。

2026-11-30 限定复验：`catalyst_division_type_coercion`、`catalyst_binary_arithmetic` 与 `catalyst_ansi_string_promotion_type_coercion` 的远端聚焦执行通过，报告分别为 `runs/remote-tests/20261130t050735z-8a2c970b/report.json` 和 `runs/remote-tests/20261130t050353z-8c264bb2/report.json`。同一实现的 SF10 Q2 单次 SQL 已越过旧 Divide 配置门禁，但在 optimizer before 校验 `WithCTE` 时拒绝，尚未派发 Task；DuckDB oracle 成功，因 Lemo 无结果而未比较。见 `runs/nightly/20261130t052122z-8787a25d/nightly.html`；CTE 执行剩余边界仍归 [LP-BOUND-16](planning-kernel.md#真实缺口与下一交付单元)。`catalyst_query_ingress` 夹具编译受既有无关 API 适配错误阻塞，不能把新增准入断言记为已运行；见 `runs/remote-tests/20261130t045556z-09aed738/report.json`。不据此声明 Q2 或完整 SQL 链路通过。

剩余最终范围（本节及[原表达式owner](catalyst-expressions.md#binary-arithmetic)）：双Decimal分析结果/native类型事实与DecimalPrecision、聚合内/多层分析及父准备、复杂/alias/附件资格、Legacy/TRY、interval三分支、更多数值组合、完整QueryContext/配置跨Task与恢复。Source右先求值和native原始表达式/优化SQL的错误域仍按[DivModLike原owner](#integral-division-type-coercion)分层核证，不推定完整默认流水线缺陷。普通/ANSI完整类型序列、Analyzer、正式Session/PG与生产Task生命周期仍未闭合，不以本批原生投影或局部规则通过缩小目标。

<a id="string-promotion-type-coercion"></a>
### 普通 PromoteStrings：原匹配次序与 native comparison 类型服务

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读StringPromotionTypeCoercion.scala全文、TypeCoercion.scala:113–157,327–333及普通列表、TypeCoercionBase/Combined、TypeCoercionSuite:1583–1625、DataTypeExpression.scala:21–45与RuleIdCollection；ANSI helper/list仅核对边界，不代表已移植。另核 RuleExecutor:279–306 与 CalendarIntervalType 的继承。普通原顺序为InConversion→PromoteStrings→DecimalPrecision→BooleanEquality；不装配不完整的默认子集，不运行JVM。

[helper/原规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/string_promotion_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/string_promotion_type_coercion.cpp)沿TypeCoercionRule/Combined/CastSupport，wrapper等待所有childrenResolved。先匹配BinaryArithmetic左string且右非interval，只Cast左为DOUBLE；再匹配对称右分支，一次不能顺便改两边。两边string须由后续迭代依次处理。native单INTERVAL对应本规则的“所有源interval均排除”条件，不据此宣称interval计算已迁。改写保留原节点kind/mode/标签/别名身份与原孩子；旧native绑定随输入证明失效，后续显式重绑，不执行child。

Equality特例先于通用comparison finder，覆盖EqualTo/EqualNullSafe两方向，string只Cast到源TimestampType映射的精确TIMESTAMP_TZ；不把NTZ/TIMESTAMP或SEC/MS/NS都当成instant。已有[源时间点映射](#window-frame-type-coercion)继续适用，计算/时区转换由DuckDB决定。特例不会咨询一般finder，也不受后者的旧datetime-to-string配置覆盖。

一般BinaryComparison保留源guard及body**各查一次**common type，第一次None即保持，第二次失败/None或坏事实明确失败，不静默忽略；按左后右转换。源NullType分支产生带目标类型/附件的Literal，不造Cast；已实现的消除资格限于精确 NULL Literal，非literal SQLNULL（即使当前样例无害）明确UnsupportedAnalysisPath，完整错误/确定性资格留原owner，不宣称所有NullType表达式可消除。其余比较AnnotatedType不同才调用真实Cast，同型原对象保持。

**类型政策是既定DuckDB适配，非声称复制Spark类型表：** [native服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)先保留普通规则的资格边界：string/可核证scalar、string/string、string/NULL及无string的DATE↔TIMESTAMP_TZ；numeric/numeric、DATE↔NTZ不因DuckDB能找common type而变成本规则命中，string/复杂域与interval保持None。其他未知atomic域明确拒绝。目标由实际comparison kind和literal-aware原生元数据查询决定，保留STRING_LITERAL/INTEGER_LITERAL及Cast外壳，调用固定DuckDB2.0.0 BoundComparisonExpression::TryBindComparison/NormalizeType；不拿通用implicit/max-type代替，也不在C++复制precision/scale或字符串解析。Equality与ordering使用不同native合并机制；实际VARCHAR列/INTEGER列的ordering可无common type而保持、后续同型校验拒绝，equality可选INTEGER；literal STRING_LITERAL与非literal VARCHAR也不能互换。本批另以独立SQL确认该ordering拒绝，不因Spark原函数可选INTEGER而覆盖native政策。典型保留差异为string/scale>0 Decimal：Spark固定DOUBLE，native可能保留DECIMAL，本批真实断言DECIMAL(6,2)及计算结果，不能称目标类型1:1相同。

`cast_datetime_to_string`为查询配置注入，默认native政策；true且实际命中一般string/DATE或string/instant时明确拒绝，未默默忽略配置，也未自行用SQL重写模拟Spark旧政策。Equality instant特例仍按源优先级。比较服务对alias/类型附件、declared或session collation及未知atomic要求合格provider；Cast服务对alias/类型附件、declared collation与注册覆盖要求合格provider，默认明确拒绝。CanOverrideDefaultCast也会命中固定SDK已注册的时区Cast，不能只凭“内置/固定版本”标签放行：本批TIMESTAMP_TZ相关默认Cast仍拒绝，正向instant特殊分支及DATE/instant运算仅用显式同查询native factory验证，不宣称默认extension身份或跨实例时区资格已闭合。所有Native Cast由既有compiler.bind_cast提供，在计划中发布，不计算实际值。服务借用idle query connection，不能跨其寿命保存Rule/factory；产出的描述只保存owned事实，可独立恢复。

实际核读固定DuckDB2.0.0 bind_comparison_expression.cpp:62–185（equality ForceMax与ordering TryMax、Decimal处理、STRING/INTEGER_LITERAL、Cast→collation→comparison）、cast_function_set.cpp:200–214（自定义覆盖探测）、value.cpp:133–134（typed NULL构造）和DefaultCollationSetting。原始绑定/错误继续传播，不能把unknown当None或绑定成功当作完整BindingEnvironment资格。

[新增测试](../../modules/engine/duckdb/tests/string_promotion_type_coercion_test.cpp)核单次左右顺序/两string迭代、四算术interval两方向保持、FixedPoint/Combined真实Implicit后继、未解析/analyzed、源common两次/None一次/第二次错误及无效factory；Equality两方向/两种、finder短路、NTZ非special、typed NULL Literal/目标附件及非literal明确拒绝。真实native服务覆盖string/int、带scale Decimal不同目标、string/string同型、DATE/instant例外、numeric/numeric/复杂/DATE-NTZ资格反证、旧配置与session collation拒绝、原生Cast错误延迟及producer销毁后的描述恢复。[既有完整native Task测试](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp)新增属性字符串→算术/比较与错误投影，普通算子间无新物化。源suite的Calendar/YM/DT三类在native守卫合并为一个INTERVAL域，本批不冒称运行了三种Spark类型。初轮六项记录为四通过、二失败；其中ImplicitTypeCoercion、InTypeCoercion、TypeCoercionRule、module_boundaries限定复用。r2记录的binary arithmetic（含真实Task arithmetic/equality与错误）通过，新测试仍失败；最终r3单项通过。初轮夹具给两侧转换后收敛的预算3不足：固定源RuleExecutor先判断iteration>max再判收敛，本fixture需4；初轮Task错误预期VARCHAR列ordering有common，改为真实equality正向加ordering拒绝反证；r2错误假设默认时区Cast已获资格，r3保留默认门禁并区分显式同查询provider。上述均未改变产品保护，未把候选失败当成环境故障或当时产品通过。三个未变C++制品及模块边界输入、r2的Task制品按hash/代码范围复用，未机械重复。

规划图迁移分支已完整适配原catalyst_string_promotion_type_coercion注册夹具（8363f3f2f）：CommonType/Cast显式捕获原服务及受管Events，guard/body双查询、异常顺序与特殊timestamp绕过finder保原分支。原39处check、14处rejects与全部字符串预期保留，新增一处producer弱连接释放检查，GC后用新实例恢复原生算术描述；原native目标/annotations/alias及会话漂移拒绝保持。未改变普通promotion类型策略；collector c62828e9d的字符串/Concat/Stack四项记录四项构建及实际执行全部通过，原guard/body/异常/特殊timestamp及新增producer释放/恢复保持。新独立审查未执行，不扩大native时区或类型支持域。


**普通helper尚未全域闭合。** 剩余范围（本节原owner）：默认时区/其他已注册Cast实现身份与恢复资格；[ANSI独立helper已有原结构/当前节点分支](#ansi-string-promotion-type-coercion)，其专用日期节点/更多分支仍未迁；旧datetime-to-string实际政策、collation/alias/类型附件/更多atomic与timestamp精度、非literal NullType消除的完整资格及共享环境，需继续核证。完成这些目标项不能用限定scalar绿测替代；本批普通helper不是完整普通/ANSI类型序列闭合，默认Analyzer/native父准备、PG/Session及完整Task/取消/恢复/spill仍缺。不把单规则或原生投影当成生产接入。

<a id="ansi-string-promotion-type-coercion"></a>
### ANSI PromoteStrings：独立原规则、unary/日期分支及 native 输入签名

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读AnsiStringPromotionTypeCoercion.scala全文、AnsiTypeCoercion.scala:135–147,214–220及原列表、AnsiTypeCoercionSuite:149–166、arithmetic.scala:117–177及原BinaryArithmetic/UnaryMinus、datetimeExpressions.scala:314–380、TypeCoercionBase、TypeCoercion.scala的TypeCoercionRule.apply、Rule的lazy ruleId及RuleExecutor/RuleIdCollection。suite的149–166是外部findWiderTypeForTwo双向类型主题，不能称已运行独立ANSI helper或整个ANSI Analyzer套件；未运行JVM。本规则位于ANSI Combined的InConversion之后、DecimalPrecision之前，既有普通helper不代表ANSI。

[独立helper/原wrapper](../../modules/query/catalyst/include/lemo/catalyst/analysis/ansi_string_promotion_type_coercion.hpp)/[实现](../../modules/query/catalyst/src/analysis/ansi_string_promotion_type_coercion.cpp)保留首项BinaryOperator（非仅算术），guard/body各查一次wider-string目标；None保持，第二次失败/坏目标直接失败，按左后右转换。目标同AnnotatedType保持；NullType先生成目标typed Literal，本批非literal SQLNULL消除仍明确拒绝，完整资格归原owner。原源的findWiderTypeForString还有AnsiTypeCoercion.findWiderTypeForTwo/common fold消费者，因此C++保留公开type-only入口，并增加native operator-context重载以保存字面量及实际算子语义；外层完整wider-two/common fold及默认装配尚未迁，不能用此接口验证替代其接入。

后续原匹配按Abs→UnaryMinus→UnaryPositive→DateAdd左/右→DateSub左/右推进。Abs新建并保留failOnError，清除旧native定义；UnaryMinus按源withNewChildren保留原字段，能否继续用旧定义仍由native输入证明决定；UnaryPositive新建replacement包装。C++沿既有Origin/tag复制接缝保持元数据。DateAdd/Sub继承BinaryExpression而非BinaryOperator，不被首项吞掉；两个孩子均string时一次只改startDate到DATE，下一次才改days到INTEGER，无foldable或提前求值门禁。Legacy Abs模式身份保留不等于其执行已迁。

**类型规则由DuckDB适配，而非复制Spark宽类型表：** Spark原表String+integral→Long、fractional→Double等仅为对照。新[native服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)先限制有string且非interval/复杂域、拒绝未核atomic/alias/附件/collation；type-only入口使用原生TryGetMaxLogicalType/NormalizeType，BinaryOperator入口按真实上下文：comparison复用原生comparison-type查询，arithmetic调用[原生输入签名接口](../../modules/query/native_planning/include/lemo/native_planning/catalyst_arithmetic.hpp)。故literal String×INTEGER可选择INTEGER；String+INTEGER literal则存在DATE/INTEGER重载歧义，必须传播绑定错误，非literal VARCHAR算术可无overload；不宣称Spark Long目标或所有原值/overflow语义相同，也不强制复制其规则覆盖native政策。其它BinaryOperator context、异型输入签名而无法表示单一wider目标时明确拒绝，交专用lowering，不以None隐藏未知形状。

`native_binary_arithmetic_input_types`复用原intrinsic function set、FunctionBinder与类型探针，询问实际参数类型（不是函数返回域），不执行原孩子、不产生可执行definition。FunctionBinder无效选择同时涵盖无匹配和歧义，不能直接当None；仅以同一原生FunctionOverloads::Cost确认全部候选不适用后返回None，有候选却无法唯一选择时传播原绑定错误，其余错误同样传播。仅type-only查询可跳过IntegralDivide的执行配置资格；真正bind/restore仍默认type_only=false，保留IntegralDivide除零配置门槛，并为Divide核对冻结的IEEE/除零配置身份。元数据查询成功不能授予执行资格，测试会直接核验。没有在C++实现类型提升表、decimal公式、运算或字符串解析。

共享探针提取为原生expression metadata probe：真实Literal保留值/类型；Alias/UnaryPositive转发；Cast仍是非literal输入域，不能按同型身份拆成原Literal；已有native function的root reference按实际slot转发，其余仅取其原生绑定树/类型。原conditional-binding-type读取同一probe的GetExpressionReturnType，保留原STRING_LITERAL/INTEGER_LITERAL语义。该共享接缝的真实消费者包括conditional、IN、函数参数及普通字符串提升，所以本批聚焦包含这些入口，不以新测试代替原消费者验证。

实际核读固定DuckDB2.0.0 FunctionOverloads::Candidates/Select/Cost及FunctionBinder::GetArgumentsFromExpressions:678–694、ResolveScalarFunctionTypes/BindScalarFunction:1535–1660、intrinsic arithmetic函数集和绑定、types.cpp:1041–1053,1168–1185、comparison binder、CastSet及settings。Cast复用原严格native factory：注册覆盖（包括SDK时区cast）、未知附件/实现身份的完整资格仍拒绝；不为通过测试解除门禁。Borrowed idle connection不能跨factory/rule寿命使用；产出native描述必须独立owned，不保存查询连接或callback。

`AnsiCombinedTypeCoercionRule`按AnsiTypeCoercion.scala:249复用原Combined机制并采用独立canonical RuleId；真实ANSI列表消费子规则transform，不读取每个子规则的ruleId。固定RuleIdCollection仍登记旧PromoteStringLiterals名字，未登记当前PromoteStrings名字，故该子规则直接apply沿原lazy ruleId明确拒绝，不伪造登记或别名。测试从真实ANSI Combined进入，并在同一计划先经普通Combined no-op后验证ANSI仍能遍历，防止共享pruning事实遮蔽规则。完整默认ANSI序列仍未装配。

[新测试](../../modules/engine/duckdb/tests/ansi_string_promotion_type_coercion_test.cpp)验证源声明Long目标下的原顺序/双查询、None/坏服务/typed NULL拒绝与wrapper、Abs新建和Minus复制差异、DateAdd/Sub双string两次迭代、原生Cast/一元/日期结果及错误/NULL、public wider API与实际arithmetic/comparison上下文、Alias与Cast字面量区分、类型查询不解锁Divide执行，以及producer销毁后的描述恢复；native目标与独立SQL对照，源结构fixture不冒称默认native Long政策。真实Combined后继以及[既有完整native Task测试](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp)新增ANSI输入签名算术/日期Cast流水线，无普通算子间物化。首轮十项记录九项通过、新测试因直接读取未登记子规则ID失败；补齐原ANSI Combined身份后，后续夹具把native String+INTEGER literal当作唯一INTEGER而失败，真实SQL同样歧义；修正候选区分后，除法夹具也暴露INTERVAL/DOUBLE歧义。正向夹具改用具有独立native SQL依据的乘法及DOUBLE左侧除法，保留加法歧义错误断言；未把actual改作expected或解除执行配置保护。最终十项聚焦覆盖新ANSI、既有完整Task、conditional/IN/function-argument/普通字符串提升、Division/IntegralDivision、TypeCoercionRule和模块边界。最终结果以该报告为准，不把首轮混合报告写为全过。

规划图迁移分支已完整适配原catalyst_ansi_string_promotion_type_coercion注册夹具：普通/ANSI Combined身份保原不同role，事件/调用次数由受管Events记录，BinaryType/Cast闭包显式保实际服务和观察对象，native服务取同一受控Connection。原37处check、11处rejects与全部字符串预期保持，新增一处producer弱连接释放检查，GC后在新实例恢复原生算术描述；未新增ANSI类型策略或扩大执行模式；collector c62828e9d的字符串/Concat/Stack四项记录四项构建及实际执行全部通过，原wider/cast顺序、ANSI/default身份及新增producer释放/恢复保持。新独立审查未执行，不替代完整ANSI分析序列。


**完整helper仍未闭合。** SubtractDates、TimeAdd、SubtractTimestamps永久节点及对应源分支仍未迁；目前这些输入由其真实算术resolver明确拒绝，不使用通用函数名字模拟节点。其它BinaryOperator、异型原生签名、更多Decimal/atomic/附件/registered Cast身份/配置环境、非literal NullType消除、Legacy/TRY及完整异常上下文仍属最终目标。完成条件为补齐必要原节点/分支和资格、外部wider消费者及普通/ANSI完整类型序列、Analyzer/native父准备和生产PG/Session/Task交接；本批不缩小这些范围。

<a id="string-literal-type-coercion"></a>
### StringLiteralCoercion：普通日期天数的分析期原生求值

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际读取StringLiteralTypeCoercion.scala全文、TypeCoercionBase.scala:388–395、普通/ANSI完整列表、QueryCompilationErrors.scala:2527–2535及error-conditions的同名诊断、datetimeExpressions.scala DateAdd/Sub输入合同；TypeCoercionSuite中未找到独立同名主题，未冒称移植该套件。固定上游核对范围另含date.sql:72–74,91–93的字符串天数与小数字符串主题；SQL实际走普通或ANSI列表依配置决定，未运行Spark JVM或SQL resources。普通规则位于WindowFrameCoercion之后；ANSI列表没有本条，不能用上一批ANSI字符串Cast分支替代。

[原helper/规则](../../modules/query/catalyst/include/lemo/catalyst/analysis/string_literal_type_coercion.hpp)及[实现](../../modules/query/catalyst/src/analysis/string_literal_type_coercion.cpp)沿TypeCoercionRule/Combined：wrapper对全部未childrenResolved表达式等待；helper仅匹配真实DateAdd/DateSub、右孩子是string且foldable。不局限于Literal节点、不处理非foldable列、不把BIGINT/浮点天数顺手缩窄。匹配后以严格native Cast转INTEGER，**在分析期立即求值一次**，再新建DateAdd/Sub(left, INTEGER Literal)，保留原left、Origin/tag和外层输出身份；不是留Cast到Task运行期，不能求整条日期表达式而提前观察startDate的错误。没有命中时不要求或调用native服务。未登记假规则或装配缺项默认列表。

[native服务](../../modules/query/native_planning/src/catalyst_binding/catalyst_type_coercion.cpp)借用查询空闲连接，Cast复用既有严格factory的alias/附件/collation/注册覆盖资格；原生编译在诊断转换边界之外。使用既有evaluate_native_constant→DuckDB ExpressionExecutor::EvaluateScalar，只接收原生foldable/consistent/nonvolatile表达式，不启用allow_unfoldable。DuckDB ExceptionType::CONVERSION映射为固定SECOND_FUNCTION_ARGUMENT_NOT_INTEGER/SQLSTATE22023、functionName及原异常cause；非CONVERSION执行错误、绑定/能力/配置/内部错误传播，不catch-all或用TRY_CAST掩盖缺口。这是native错误类别适配，不承诺与JVM NumberFormatException全部输入域一致。实际核读固定上游源码的INTEGER string cast、ErrorData/Exception分类与EvaluateScalar；未改引擎，不在C++解析整数、转换/舍入或求值。

类型/转换政策由DuckDB拥有：例如小数字符串以独立native CAST结果为准，不复制Spark ANSI字符串解析器。**NULL结果目前明确拒绝**：源asInstanceOf[Int]拆箱与native typed NULL的资格尚未核证，不能以零或任意值代替。provider必须返回精确无alias INTEGER值；空服务、未绑定/TRY或输入不一致Cast、返回错误类型明确拒绝。LP最终仅持有INTEGER Literal和值/原生描述，不保存查询回调或连接。

[直接测试](../../modules/engine/duckdb/tests/string_literal_type_coercion_test.cpp)核正/负/零、DateAdd/Sub闰日、source Cast→eager求值顺序与一次性、非Literal foldable字符串、非foldable及非string no-op、未解析/analyzed门禁、identity/tag、缺坏provider、NULL拒绝、分析期坏天数及overflow诊断/cause、native小数转换政策、日期child不求值、真实DateTimeOperations→StringLiteralCoercion的Combined/FixedPoint组合及producer销毁后计划执行。[完整native Task投影](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp)新增分析期Literal与DATE列/NULL行组合，仍由既有Planner/EnsureRequirements/native region构造完整Task，无普通算子间物化。首轮六项记录五项通过，新夹具因对尚未resolved的Project.output读取exprId失败；按既有身份合同改读原Alias.expr_id，不改产品实现。第二轮在直接apply未登记子规则ID处失败；固定源由Combined消费transform，修正为相同入口，不伪造ID，并保留独立apply拒绝断言。新规则最终复验结果以报告为准；datetime、完整binary Task、常量求值消费者、TypeCoercionRule及模块边界复用首轮通过证据。新夹具之外代码/测试保持不变，制品等价核验仅覆盖上述相关范围，不是完整默认分析链。

待办归本节及[日期表达式owner](catalyst-expressions.md#date-days)：NULL拆箱/native空值资格、完整注册Cast/复杂类型附件与collation、更多原生错误类别/函数与QueryContext、完整普通/ANSI类型序列及native父准备、Analyzer/Session/PG与生产Task生命周期。完成须补齐所述资格、必要原序列与真实上下游交接/匹配验证；本批非NULL折叠表达式与Task投影不关闭整个helper域或Analyzer模块，不缩小最终目标。


<a id="rule-executor-sql-conf"></a>
### SQLConf到RuleExecutor的原配置接缝

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际读取SQLConf.scala:365–425,5768–5772、RuleExecutor.scala:50–119,209–318、SparkEnvUtils.scala、ConfigBuilder，以及SQLConfSuite optional RESET和RuleExecutorSuite full/light场景。保留5条typed原声明的顺序/key/doc/version/internal：日志level默认TRACE并ROOT大写后验证五级、rules/batches为optional CSV、full默认testing事实、light默认true。复用既有SQLConf/Builder/Entry/Reader，没有私有配置map或未登记字符串读取替代typed声明；完整SQLConf其余条目仍按原owner推进。

[rule_executor_settings_from_sql_conf](../../modules/query/catalyst/src/rules/rule_executor_settings.cpp)属于现有lemo_catalyst，消费SQLConf配置与宿主testing观察，输出RuleExecutorSettings；调用者在本次execute入口/现有settings钩子生成配置。日志级别、filter与full在入口读取，None filter与显式空filter不同；后者屏蔽对应rule/batch日志，metrics日志不受filter影响。工厂不自动安装到未完成的默认Analyzer/Optimizer，也不以旧链回退掩盖未安装。SQLConfRuntime仍是既有宿主观察接缝，testing_mode在发布锁外调用宿主，不新增scheduler/testing事实权威。

Source `.createWithDefault(Utils.isTesting)`的**初始化捕获时机**保留：模块初始化时有宿主则存实际bool，此后testing事实变化不重捕获该默认；RuleExecutor当前testing行为仍读取当前宿主。若该时刻缺宿主，C++保留未核证的默认能力，访问明确Unsupported；晚装宿主不把未知改成false或重新捕获另一个值。显式full配置可覆盖未核证默认，其余声明继续可用；正式启动须先安装原观察宿主或显式提供该项。此为缺失JVM原生事实的能力适配，不是默默选择不同默认。

lightweight沿源lazy val：RuleExecutorSettings追加可选provider，**仅首次有效改写且full=false时读取一次**，本次execute缓存，下一次重新生成/读取；full=true及全程no-op不观察该provider的值或错误。没有provider的既有显式settings继续读取原bool。provider拥有实际SQLConf引用供本查询使用，输出LP不保存回调/连接或配置服务；缺宿主、未知默认、Reader/解析失败直接传播，不退化为关闭校验。

实际消费者为[rules_test中的SQLConfExecutor](../../modules/query/catalyst/tests/rules_test.cpp)：真实scoped SQLConf→工厂→实际RuleExecutor→校验/日志，核五级/非法写保留、optional/empty/CSV、full/light四组合、懒读/短路/错误时机、单轮缓存/下轮重读、嵌套scope与provider寿命。[sql_conf_scope_test](../../modules/foundation/configuration/tests/sql_conf_scope_test.cpp)保留原首次缺宿主顺序，核未知默认、晚装不重捕获及显式覆盖，没有放宽原Task/read-only/宿主保护。源CSV split/trim/filter-empty另核固定SparkStringUtils:20–22；ROOT Unicode尚未核域沿既有native转换器明确拒绝，不猜locale政策。

本批与独立metering实现一起由主线程统一十四项聚焦：首轮八项通过、六个API初始化模式因旧fixture无条件拒绝合法的模块初始化testing读取而失败。按固定源新增一次性bootstrap观察断言，并保留后续普通getter不得再读取的保护；七个API模式最终复验结果以报告为准。仅该测试文件改变，未改产品代码；其余七项相关核心检查复用首轮通过证据，按源码指纹/制品等价核对，不重跑相邻回归。覆盖rules/metering、SQLConf scope/core、API初始化/重入/失败/并发与ANSI默认模式、既有TypeCoercion/Optimizer消费者及模块边界。未运行Spark JVM suite或生产新链。正式Session/Analyzer/Optimizer默认配置供给点仍未安装；全日志/Unicode及更广配置声明、完整默认批次和PG/Task生产生命周期仍归原owner，模块不因此升级闭合。

<a id="query-execution-metering-contracts"></a>
### QueryExecutionMetering公开统计与dump行资格

[原结构](../../modules/query/catalyst/include/lemo/catalyst/rules/query_execution_metering.hpp)及[实现](../../modules/query/catalyst/src/rules/query_execution_metering.cpp)依据同份固定QueryExecutionMetering.scala:27–103：补total_time/total_num_runs/total_num_effective_runs/total_effective_time。保留单mutex与唯一聚合计数，每条entry额外保存是否已记录total-time的presence事实，而非第二份计数权威。

源dump枚举timeMap的key：只有inc_execution_time_by赋予行资格，delta=0也赋予；只记effective或runs仍参与总数/快照，不产生行。校验失败前已产生的effective事实不能消失，也不能因此当成完整成功调用。dump标题独立累计全部规则的总time/runs，筛选行不丢隐藏名字的总数；reset同时移除计数与presence，时间降序和并发快照边界保持既有适配。没有新增溢出政策或每查询隔离承诺。

[独立测试](../../modules/query/catalyst/tests/query_execution_metering_test.cpp)走真实RuleExecutor校验失败，核effective保留/无dump行、零时间开放行、独立计数/总标题、reset、四getter、成功行/排序和有界并发累计；与配置接缝同批集中验证，不由两个实现代理重复跑相邻测试。剩余日志外观/更多展示边界留原owner，不将本节统计合同当作完整规划框架或多机认证。

动态配置接线的基础差距已确认：固定Rule.scala:26继承SQLConfHelper，而当前C++Rule仅提供规则名/ID/apply，现已按源组合已有SQLConfHelper（本批十三项集中验证已覆盖）。不能用每个Analyzer/Optimizer自设provider或构造期拷值替代这个原公共合同。现已核定共享访问依赖并接入Analyzer/Optimizer每次批次读取；现有默认拒绝保持，未将此差距当作已实现。

固定Analyzer.scala:299–300与Optimizer.scala:49–50也直接混入SQLConfHelper，当前C++对应类已补同一公共继承；与Rule共享原conf访问机制，没有新增每类provider接口。Rule继承/typed getter的增量构建见增量构建记录；新增的Analyzer/Optimizer继承及真实实例scope、异常恢复/动态getter已由本批十三项集中验证验证，不将前述历史prepare当作新增头文件证据。后继动态接线已移除maximum_iterations副本，将fixedPoint改为当前conf的getter；这项实现已完成本批集中验证（36通过、1项原已知失败），正式默认批次与会话安装仍保持原拒绝边界。

本批共享配置访问由主线程统一公共继承、多个代理分文件补getter和真实Rule/Analyzer/Optimizer合同测试；主线程核对固定源并集中构建/验证和差异自审，未额外运行独立交付review。动态fixedPoint已在后继批次接通并移除maximum_iterations副本；正式settings供给仍未安装；共享访问合同已有不等于默认Analyzer/Optimizer或query-context模块闭合。

动态迭代消费者批次当前验证：Analyzer/Optimizer fixedPoint已直接读取当前conf的原getter，删除构造期maximum_iterations副本；两个独立实现任务迁移实际迭代夹具，主线程补齐其余真实规划器测试的合格宿主。集中37项记录为36 passed/1 failed；失败仍是本owner早已记录且待资格决定的PushFoldableIntoBranches invalid_boolean错误域，未因本批关闭或移除。首轮未执行测试，实际为新夹具对protected batches的编译访问错误，已用测试类公开using修正，未扩大生产API。本批已核最终源码/制品证据并完成第五批全表摘要复核，不宣称整个默认分析/优化链闭合。

Optimizer排除配置动态接线批次：固定SQLConf.scala:330–337/5760的public optional声明与getter已补，Optimizer.scala:482起的每次batches读取已改用当前conf，移除OptimizerSettings.excluded_rules副本；原CSV、必要规则保护、日志及空批次处理未改。独立文件归属的实现任务迁移typed getter、真实Optimizer/SparkOptimizer消费者及两组规则夹具；主线程复核并统一排除场景克隆当前配置后局部覆盖，保留其余查询设置。全仓旧字段使用已退出；同一实例修改/清除配置、独立配置/嵌套作用域、optional空值及注册元数据已验证。本批27项集中记录为26 passed/1 failed，唯一失败为原PushFoldableIntoBranches invalid_boolean错误域，原断言保留、未放宽资格。构建/模块边界通过；主线程对照固定源与完整改动复核，未为提交额外启动独立审查或相邻回归。本批闭合的是当前配置→真实批次排除合同，不是完整默认Optimizer或生产会话接入；其余正式settings安装仍待完成。

<a id="optimize-one-row-plan"></a>
## OptimizeOneRowPlan：原单行界限与默认固定点组

[规则](../../modules/query/catalyst/src/optimizer/optimize_one_row_plan.cpp)逐分支对应固定Spark 4.0.1提交`29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`OptimizeOneRowPlan.scala:44–67`，已读取全文及完整`OptimizeOneRowPlanSuite.scala`；来源使用现有固定归档。`SQLConf.scala:2579–2588`的原internal bool配置`streaming.optimizeOneRowPlan.enabled`、版本4.0.0、默认false进入既有typed模块，每次apply读取当前conf，不另建配置副本。RuleId原登记直接复用。

保留SORT/AGGREGATE的原ruleId底向上剪枝与匹配顺序：child.maxRows≤1去Sort；仅local Sort可用maxRowsPerPartition≤1；groupOnly且全局界限≤1时Aggregate变Project；其余单行Aggregate只清除AggregateExpression.isDistinct。0也满足界限，未知/2不匹配；仅分区界限不允许改聚合。复制保留function/mode/filter/resultId及外层Alias ExprId、grouping/hint/child；流输入默认不改，只有原显式开关允许。配置切换测试使用新计划，未宣称跨配置复用原negative-cache计划得到重新优化。

真实消费者为原`default_batches.optimize_one_row_plan_batch`，按固定Optimizer.scala:258保持当前optimizer_fixed_point与单一真实规则，不降低完整默认链门禁。专属测试复用原suite的ReplaceDistinctWithAggregate→EliminateSorts→OptimizeOneRowPlan组合和NativeLocalRelationEvaluator，验证生成Project的原生值/空/NULL/计算表达式。聚合所有mode、DISTINCT/filter/resultId与输出身份当前只验证结构/复制；未验证DISTINCT原生聚合执行，也未证明失败排序/分组表达式的全域错误等价。完整Task/MPP/AQE尚未接入；其它Decimal/Object/operator组仍拒绝。

本批由子代理实现独立规则/专属测试，主线程提供typed配置/原默认组/注册并逐文件核对固定源；独立代理审查生产与测试合同，未发现可操作问题；生产/测试对象审阅时固定，文档另核，不宣称环境隔离。首轮准备记录未执行测试，新夹具缺IsNotNull头已修正；集中十项九通过、新测试的streaming新身份断言失败；原因是with_new_children对结构相同child返回旧节点，携带原negative-cache，按原树合同改为显式新建Aggregate。最终新测试补验通过；仅夹具改变，已重建r2源码指纹并核未变执行器/API制品摘要，复用其余九项而未重跑。最终十个所选检查具备通过证据，不把r2整份报告写成通过，原PushFoldable已知失败也不因此消失。未以局部实现宣称模块闭合。非阻塞类型/额外函数及上述未验证域留本owner，不新增公共执行阶段或Task内物化。

<a id="like-simplification-qualification"></a>
## LikeSimplification：原五分支、四Multi与获批原生资格

[尾空格策略](planning-kernel.md#查询语义环境的固定与执行交接)开启时，精确 LIKE 仍匹配原字符串。查询绑定将 `exact_like_is_equality` 置为假，避免单模式和多模式把精确模式改成比较键相等。其他已准入模式仍按原资格检查。Spark 4.0.1 `Optimizer.scala` 的 `PushPredicateThroughNonJoin` 假设分组不丢失可区分的键值。这里同组可能含有多个不同原值，因此当分组含非二进制稳定的 VARCHAR 键时，`PushDownPredicates` 将筛选留在分组上方，避免 `HAVING LENGTH(k)` 在选择代表值之前过滤组内行。

固定Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的`optimizer/expressions.scala:751–837`和完整`LikeSimplificationSuite.scala`已实际读取；当前Like/四Multi及native接缝由[表达式owner](catalyst-expressions.md#like-family)拥有。本节拥有该规则的机制、反例、适配决定与剩余合同；**完整Rule已按获批资格实现并有真实内部消费；本节下文分别记录默认原生接线和运行证据**，不以直接构造source replacement的测试充当规则消费者。

必要源合同已核：QueryPlan.transformAllExpressionsWithPruning按LIKE_FAMLIY及原RuleId遍历，跳过子查询内部计划；普通Like只匹配字符串Literal，NULL在escape检查前直接BOOLEAN NULL；非NULL先跳过含当前escapeChar的模式，再按prefix%、%suffix、prefix%suffix、%infix%、纯文字/空串五分支整串匹配。单独%、%%、_或多余%不自动变常量。Multi只在CollapseProject.isCheap(child)时分割，replacement/remaining分别保序、保重复，NULL与不可简化模式留原族；replacement为空原对象不变。四具体类按ALL/ANY、逐pattern NOT及PredicateHelper原两两自底向上balanced配对重建，非普通左折叠；残留with_new_patterns会使旧native definition失效，必须重新绑定并保具体类/输入/模式序列。

[真实资格测试](../../modules/engine/duckdb/tests/like_simplification_qualification_test.cpp)显式构造固定源replacement，使用真实绑定、SparkPlanner/EnsureRequirements、完整NativeTaskRegion、LogicalOperator binary往返及DuckDB执行。正常域的五分支、空Equal、最小长度重叠/BMP中文、四Multi的NULL/escape/underscore残留、无残留及六replacement平衡组合均对照原式；单Like另对照独立DuckDB SQL，不实现C++ LIKE或行值长度oracle。原源INTEGER阈值仅以相同数值提升为native Length实际BIGINT以满足精确同型比较，不把UTF16计数改为UTF8字节数。

| 已核触发 / 独立依据 | 实际观察与边界 |
|---|---|
| prefix=`😀`、suffix=`x`，固定源Java String.length给阈值2+1=3；原Length对字符计数 | 独立SQL确认`😀x LIKE 😀%x`为true、Length为2；完整native Task原式TRUE、源replacement FALSE。是当前源单规则形状在DuckDB上的反例，不宣称Spark默认流水线缺陷 |
| 真实volatile原生函数首次返回ab、其余返回zz，输入七行，源普通Like前后缀分支不检查cheap/deterministic | 经过ApplyFunctionExpression、compiler与完整Task，原`a%b`调用7次且首行TRUE；源三处输入replacement调用21次且全FALSE。测试按固定ExtensionLoader机制在本fixture独立system catalog注册唯一probe，不冒充生产UDF支持；没有用C++ matcher模拟结果 |
| 确定但可抛错的VARCHAR→BIGINT→VARCHAR输入，模式为typed VARCHAR NULL | direct native executor原式conversion-error、替换NULL；最终Task XML也实际记录原式conversion-error、替换NULL。测试的Task分支仅观察并分类error或NULL，没有将该分支写成所有引擎配置下固定错误合同；本次实际结果以最终XML为准 |

**最小适配已获用户批准并实施：** 保留原遍历/五分支顺序、Multi cheap-child/balanced重建和UTF16阈值；NULL消除及输入复制/拆分分支暂仅接纳确定且不抛错输入，prefixsuffix另要求模式无补充平面字符；其余明确拒绝并留本节补完整资格，而非改计数、偷偷跳规则/旧链或安装不安全候选。用户已接受“限定资格与明确拒绝”；公共Bindings/Services由主线程负责，完整规则和专属测试按独立文件并行实现并已集中验证。此处完成的是原规则机制和已限定native域，不是全类型/所有错误资格或默认Optimizer。与既有已批准的其它规则保护无关，不重复请求它们的批准。

必要服务沿已有query-owned接口：原Like/Multi validator复核native provider/环境，StringPredicate/Length、精确同型comparison与残留Multi binder复用。主线程另核固定DuckDB `FunctionBinder::BindScalarFunction(schema,name):805–812`实际固定system catalog；普通用户catalog同名函数覆盖不能从schema/name形式推断可达，因此不将未经证实的shadow风险升级为新binder重写依赖。probe初始注册memory后不可被该binder发现，已只在测试改用固定`ExtensionLoader::RegisterFunction`的GetSystemCatalog/GetSystemTransaction/CreateFunction路径。更强实际callback篡改/全BindingEnvironment证明仍未认证，不据此声称所有第三方函数环境安全。

首次三份准备报告均未执行测试（r1、r2、r3）：新夹具完整头及protected helper访问已在测试修正，不扩大生产API；r4两项中module_boundaries通过，资格测试在最后probe catalog注册处失败。修订仅新测试，后续最终新测试通过，实际stdout/XML保留NULL分类和7→21计数；module检查复用r4，不把失败报告写成整份通过。独立审查补核了测试源码、固定注册机制与实际报告，无剩余可操作问题；共享checkout独立上下文，非机器隔离。

[永久接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/like_simplification.hpp)与[实现](../../modules/query/catalyst/src/optimizer/like_simplification.cpp)保持上述source机制。LikeSimplificationBindings只承接query-owned source validator、三类primitive和残留Multi binder，进入现有OptimizerServices.like_simplification；不接收替代RuleList，不新增计算器/全局配置。NoMatch/空集合/全NULL/无replacement不访问服务；实际改写先校验原native提供者/环境，生成节点必须同具体类型、相同输入与参数、resolved且原生绑定有效；错误factory和真实binder错误明确拒绝/透传。UTF16仅处理构造模式元信息，非法/不完整UTF8与超出source Int界限明确拒绝，不实现行值匹配；更多nativeLength返回类型不复制类型转换表，当前精确BIGINT之外拒绝。

[真实规则测试](../../modules/query/catalyst/tests/like_simplification_test.cpp)使用源Like Simplification Once；现有Optimizer通过query-owned Services实际消费该Rule，动态optional排除保留合法原式，完整默认仍抛UnsupportedOptimizerPath。五分支、空Equal/BMP阈值/前缀等安全非BMP、四Multi的残留刷新/NULL/duplicate、六叶原两两树形及逐项NOT、批准资格拒绝、NoCheap/NoMatch不误拒、bad source/factory拒绝、ExprId/Origin/tag和不进入ScalarSubquery内部计划均有实际断言；before/after经完整native Task与binary往返对照。三项最终集中记录通过（新Rule、真实Optimizer框架、module_boundaries），最终源码/制品指纹已核；既有资格r5是改写前取证基线，不拼为当前完整默认链通过。独立代理完整审查生产、测试及边界，未发现剩余可操作问题，文档收尾另核；共享checkout独立上下文，不是机器/源码隔离。

默认 `make_native_read_optimizer_settings` 已装配 source validator、StringPredicate、Length、同型比较和残留 MultiLike 五项原生服务。read-profile 前后准入永久 Like/四具体 MultiLike，以及规则生成的 StartsWith/EndsWith/Contains/Length；检查原生绑定，交给现有 compiler 恢复私有 provider/快照，并递归校验所有实际子表达式。原遍历、分支顺序、balanced 重建及默认双 Operator Optimization 批次位置未改；关闭规则时保留合法原 LIKE/MultiLike。

`modules/query/native_planning/tests/optimizer_read_test.cpp::like_simplification_default_profile` 补写默认工厂与默认批次五种单 LIKE 改写、NULL、escape、underscore/百分号保留、BMP/安全非 BMP prefix、四 Multi 的残留具体类/模式顺序/绑定刷新、空/全 NULL/无 residual、规则开关和未绑定拒绝。真实 LocalRelation/evaluator 对比原式/优化式 Boolean 类型、NULL、重复、重叠前后缀与 Unicode 值；关闭独立 ConstantFolding/ConvertToLocalRelation 保持规则可达。补充平面 prefix/suffix 继续按现有资格明确拒绝，禁用优化的原式仍可计算。本次代码和新增断言未编译、未运行；旧内部夹具结果不认证当前默认链。

剩余资格仍包括非法残留模式全部短路/错误域、非 plain/default collation、更多 escape/类型、原生 primitive 篡改与其它运行配置；现有 adapter 对不合格输入明确拒绝，不复制 JVM 匹配或改用 C++ 求值。完整优化器的其他缺口归[框架 owner](#optimizer-framework)，不由本节旧规则数量或历史估算推断；JSON/CSV 与 Rand 随本轮既定边界保留。


<a id="normalize-floating-numbers"></a>
### NormalizeFloatingNumbers：原Once与FLOAT/DOUBLE Join/Window主干

固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `optimizer/NormalizeFloatingNumbers.scala:61–164`、完整 `NormalizeFloatingPointNumbersSuite.scala` 以及 `Optimizer.scala` 末段原Once位置与nonExcludable名单已实际核读。[永久Rule接口](../../modules/query/catalyst/include/lemo/catalyst/optimizer/normalize_floating_numbers.hpp)与[实现](../../modules/query/catalyst/src/optimizer/normalize_floating_numbers.cpp)保留WINDOW/JOIN pruning、源未指定RuleId的unknown规则身份、左键资格gate、Known根标记短路/幂等与Alias身份；不进入子查询内部计划。Window仅重建partitionSpec，保原window expressions/order/hint/child/output；Join复用原ExtractEquiJoinKeys，逐侧归一key、以真实native EqualTo重建并按源序追加other_condition，不用condition_on_join_keys替代residual。EqualNullSafe继续保Coalesce(default)与IsNull两键，避免NULL与默认零碰撞。重建保Origin/tag及原join type/hint/children，没有Gather、物化或C++值计算。

查询级 `NormalizeFloatingNumbersBindings` 使用既有DefaultLiteralFactory、native comparison binder及[原生normalizer](catalyst-expressions.md#floating-point-normalization)，无替换规则列表。协作者只绑定计划；Rule持不可变callback，调用方保持查询绑定环境存活到同步优化结束，计划仅持owned native definition/snapshot。匹配路径缺factory、返回NULL/错误类/错误child/失效binding均明确拒绝，原binder异常透传。原标量域支持plain FLOAT/DOUBLE键及其标量表达式，保留源scalar条件表达式整体包装顺序；本次新增generic LIST/MAP的代码及未验证边界见下文。递归needNormalize仍识别struct/list/array与map value中的浮点；generic STRUCT 的源递归现已补齐；缺少独立分解资格时仍抛Unsupported，固定ARRAY与未知附件也保持原门禁，非浮点复杂key不误改。needNormalize对MAP只检查value类型；generic MAP只归一values，CreateMap特殊分支在value需归一时按源处理全部children（含keys），两者分开。

[OptimizerServices](../../modules/query/catalyst/include/lemo/catalyst/optimizer/optimizer_services.hpp)与[原位置装配](../../modules/query/catalyst/src/optimizer/default_batches.cpp)现提供真实单规则 `NormalizeFloatingNumbers` Once，原nonExcludable保持，不能靠excludedRules绕过。框架测试保留原名/Once/真实Rule断言；Object四规则主体和装配现已在41完成，不再将整组列为unavailable。generic STRUCT源递归已有实现，仍缺独立native分解资格和部分复杂类型附件证明；完整入口的services/准入/消费者及运行证据见[收口清单](#optimizer-basic-sql-closure)，不按历史四组拒绝状态判断当前默认链。

专属测试核FLOAT/DOUBLE、六种join type的结构、反向key、多key/residual、NULL-safe双键、Known/Alias/Origin/tag、子查询边界、坏/缺callback、类型门禁、真实Services/Once/保护名单及完整默认仍拒绝。执行证据为Rule→真实提键→ShuffledHashJoinExec→EnsureRequirements→完整native Task→计划serde，对独立DuckDB SQL比较NaN/±0/NULL普通与NULL-safe行袋；普通7行、NULL-safe8行。Window由fixture将实际Rule partitionSpec接入既有ranking native LogicalWindow并经serde与SQL对照，**没有实现或证明WindowExec Task backend**。原native normalizer位模式/单次/错误证据按原owner限定复用，未重复回归，不外推多Worker、Shuffle跨分区或全部键/配置域。

**源码覆盖与独立适配缺口（原owner即本节）：** 已对账完整源normalize递归的Alias/CreateNamedStruct/CreateArray/CreateMap/If/CaseWhen/Coalesce、generic struct/list/map分支及辅助节点；generic STRUCT 的逐字段分解此前缺失，现补为实际计划构造算法。所需factory和NULL/附件/错误/求值资格分别登记，不能把只有接口或仅拒绝复杂类型记为算法完成。[TransformValues永久节点/native帧](catalyst-expressions.md#transform-values-native)已由真实Project Task消费并验证，generic map归一的本次适配见下文，尚待集中验证；构造器/条件递归此前已在下述限定域迁入并验证；generic STRUCT 的默认原生分解资格、固定ARRAY的保形适配及其它未资格执行域仍待补齐。聚合normalize准确归固定SparkStrategies.scala:589–595/618–629的Aggregation策略，AggUtils消费其prepared参数；当前C++NormalizeKey接口和身份规则已存在，真实normalizer组合及生产策略装配仍待验证/接入，不把Rule扩大到Aggregate或所有表达式；WindowExec/Planner/Task及分布hash/排序消费者的真实交接分别归原PP/Task owner。完成条件是完整原递归和必要资格、实际上下游消费者与范围匹配组合证据，不按本条Rule或batch数量升级整个模块。


#### generic STRUCT 的源码分解与资格边界

固定源 `NormalizeFloatingNumbers.scala:132–149` 的普通 Struct 分支现按字段顺序生成 `GetStructField` 并递归 normalize，再通过已有 named-struct binder 构造 Struct；nullable 输入包 `If(IsNull(input), typed NULL, rebuilt)`，非 nullable 输入直接使用重建 Struct，最后加 Known 标记。嵌套字段继续复用同一递归，不把该算法藏在 backend callback 中，也不在 C++ 计算浮点值。新的 `qualify_struct_decomposition` 是独立、受规划图追踪的资格服务，仅批准原生输入的重复求值/布局合同；它不是 Struct 变换实现。已有 named-struct factory 本身不能证明这项资格，默认工厂暂不提供该证明，原拒绝行为保留。 nullable LIST/MAP 的 Struct 元素若原字段标记非 NULL，源 GetStructField 会因父可 NULL 而扩宽字段 NULL 性；现有 collection 精确附件合同尚未批准这项变化，仍明确拒绝。这是已确认的 DuckDB 附件适配缺口，不通过伪造非 NULL 字段或放松全局类型守卫处理，也不记成未翻译的 Struct 源码分支。

新增测试源码按固定 source 分支和 `NormalizeFloatingPointNumbersSuite` 的 SPARK-49863 断言检查：nullable/非 nullable 根、字段顺序、浮点/非浮点子字段、非 NULL 嵌套 Struct 不新增 If、LIST 中 Struct lambda、Known 幂等/标签，以及资格缺失或拒绝。fixture 只提供计划结构资格，不作为生产 native provider 或运行结果。**该阶段没有编译或运行证据；源码覆盖、适配、默认启用和运行验证分栏记录在迁移覆盖账。**

#### 构造器与条件递归的限定补齐

同一固定源分支顺序现已接入：Alias之后依次为CreateNamedStruct/CreateArray/CreateMap，再是普通FLOAT/DOUBLE，随后If/CaseWhen/Coalesce，最后仍明确拒绝未资格generic分解。构造器保empty配置并按原children顺序处理，CreateMap在value类型需要归一时遍历全部交错key/value children；不能把generic MAP仅values的机制混为一谈。If只处理true/false结果，CaseWhen保conditions与value/else顺序，Coalesce保顺序；标量条件表达式仍按源先整体包装。唯一新增协作者是typed `bind_named_struct`，委托既有native factory，严格检查children、binding/resolved、原生类型与递归附件。所有重建保Origin/tag，原Join/Window/Once机制不变。

源SPARK-32258的If/CaseWhen结构、constructor遍历/配置、nested nullability构造器域、Alias/Known幂等、真实Join/Window逻辑消费、native ExpressionExecutor与Project Task/计划serde分别以独立SQL/IEEE位对照。错误路径验证selected cast错误透传、未选中分支不执行、缺/坏/抛错struct factory拒绝。

**浮点分组输出合同。** 经确认，Spark 兼容聚合输出以归一化后的键为准。FLOAT 和 DOUBLE 的零组公开 `+0`，并保留 NaN 与 NULL 归一化断言。原生 DuckDB 对同一等值组可以返回 `-0`，其 `signbit` 作为独立对照记录，同时核对原生零组的行数与聚合值。此决定限定归一化聚合路径。

**限定域与待办：** 含非空字段metadata的浮点Attribute被Known包装后，固定源CreateNamedStruct本身会重算为empty字段metadata；本项目严格附件合同明确拒绝该constructor，专属测试已固定该拒绝，不伪称全部metadata保留。原构造器包未补generic STRUCT属性/typedNULL STRUCT和fixed ARRAY，不以nested constructor测试代替SPARK-49863；generic STRUCT的当前源码补齐及默认资格边界见上文。原 `6971196fe` 的generic LIST/MAP与三份资格夹具正在适配受管规划图：正常类型附件、NULL、Origin/tag及Known幂等由原有ArrayTransform/TransformValues/native normalizer承担；未知附件、缺分解资格的generic STRUCT与固定ARRAY继续拒绝。聚合fixture只用显式SparkPlannerBackend、Member日志与外部Root，保DISTINCT无PreparedByPlanner证明时拒绝，以及canonical输出对raw DuckDB代表值的原验收断言。STRUCT夹具只运行显式候选观察，不安装generic STRUCT规则。本次用户明确停止构建：正式所选九项的r1在CMake PG兼容target重复时失败，修复后r2配置通过，构建到272/644时按用户要求中断，零产品测试执行。产品适配未完成构建/运行验收，聚合±0代表值和DISTINCT仍未关闭，不计默认聚合策略完成。仅作者静态自检，没有新增subagent或独立审查。源码依据为固定NormalizeFloatingNumbers.scala:96–149、完整NormalizeFloatingPointNumbersSuite.scala与SparkStrategies/AggUtils的实际分组/四阶段分支；C++ only owner/factory适配不改变计算/Shuffle/状态权威。

### ResolveTimeZone 的配置读取时机

固定`analysis/timeZoneAnalysis.scala`实际只在TimeZoneAwareExpression未带zone时取`conf.sessionLocalTimeZone`。C++保留字符串构造入口并增加typed惰性ZoneProvider；Analyzer传当前SQLConf读取函数，不在组装Resolution时读取。普通Scan/Project、显式zone、无相关pattern或analyzed屏障均不触发未使用的timezone策略。provider缺失明确拒绝，命中时的真实配置错误继续传播。SQLConf完整timezone资格/默认来源仍属[配置owner](catalyst-catalog.md#sqlconf-core-port-map)待办，不能强塞UTC来宣称已支持。


全图迁移集中构建的优化器夹具配套（隔离分支，尚未重验）：真实Optimizer派生夹具显式包含optimizer.hpp，不依赖optimizer_services.hpp曾经的传递包含；Like物理Input的拒绝执行出口使用现有PlanningRDD返回合同，未提供替代计算。Lambda孩子与Semi/Anti Project原表达式保留断言通过成员视图快照比较；EquivalentExpressions修正误写的coalesce头路径。原规则顺序、关闭开关、场景/断言字符串均不改。固定collector 4e8556c99仍在424项原快照构建收集阶段，未执行测试，本包尚未编译/运行；其他未收敛错误仍须沿原消费者完成，不能据include修正宣称整个Optimizer迁移通过。


集中注册构建首轮终态：collector 4e8556c99，424个登记选择，`20261125-planning-graph-registered-consumers-r1` 构建64个目标失败、零测试执行；runner environment-failure为真实源码/夹具错误，不是依赖环境故障。后续补齐QueryExecution与SparkPlanner测试封闭native角色的prepare（仍校验其原native宿主）；HybridAnalyzer保同一typed FixedFailure/实际计划Root，改为直接throw后在catch捕获current_exception，避免make_exception_ptr要求复制不可复制的外部Root。NativeCoalesce split闭包显式捕获实际SplitCounter和原row_ranges值，仍生成原分区/rowgroup，原生聚合观察使用成员视图索引。原断言/SQL字符串保留，未修改产品状态权威、计算或恢复机制。此补齐包尚未重验；下一步固定修正快照，以同一424项选择集中构建/运行，不将首轮名单或已提交修正写成验证通过。


集中注册构建第二轮继续收集时，ResolveHints夹具的overridden观察暴露QualifiedNative列表读取角色不匹配：现FieldRead保留资格包装，原出口要求HintInfo值列表。夹具改为逐项显式get取得同一不可变HintInfo值，保原回调顺序/覆盖记录与断言；不扩展FieldRead通用解包，不改Hint状态或产品规则。此修正待固定后集中重验，collector 5706834fb仍在原快照构建阶段，未运行测试。


集中注册构建第三轮增量剩NormalizeFloatingNumbers夹具Window重建仍传WindowSpec成员视图，现沿该字段取显式vector快照；第四轮指出另一处logical Window访问器本身返回vector，移除该处多余to_vector，保持实际接口区别，保原键身份、排序、hint、资格和所有断言；此前目标已构建不等于已运行。修正后仍沿同一424项登记范围集中验证，未修改产品浮点机制。

全图迁移集中注册验证当前边界（不拼接历史局部绿测）：collector 5706834fb第二轮构建剩7个目标失败、零测试执行；补齐后第三轮剩NormalizeFloatingNumbers视图构造，第四轮为该夹具logical Window多余to_vector，均零测试执行。这才是当前集中运行结果，不能写成整图通过；错误日志、测试耗时及各项责任均随报告保留。ReplaceOperators keys快照0f7aa1a16在第五轮固定快照之外，尚未重验。剩余失败优先核query ingress/Like/TakeOrdered/global dynamic-tail崩溃及跨owner/图寿命，再处理错误封装、键身份、原生/旧拒绝消费者；仍须最终集成与独立审查状态核对。


Like全图迁移运行崩溃：r5的macOS诊断栈定位Rewriter::validate_source读取PlanningClosure时访问失效pin；源码Rewriter持const bindings引用，而apply传入bindings()按值结果，构造语句结束即悬空。005c15fa9使apply显式保同一binding_snapshot至整次transform结束，资格服务及图边仍来自原Member字段，不改Like算法/普通或MultiLike分支。实际重读固定Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e的expressions.scala LikeSimplification（698–780）与LikeSimplificationSuite（35–237）的单模式/escape/NULL/Multi/cheap资格场景；采用原变换语义，C++受控native资格与Task计算差异不变。原完整夹具保留，修正待与其他已定位寿命缺口集中验证，不以静态证明替代原运行。

上述Deduplicate 0f7aa1a16及Like 005c15fa9寿命修正，在collector b1274c931的四项寿命验证记录中，ReplaceOperators/Like原完整夹具均构建及运行通过；同轮query ingress、TakeOrdered原完整夹具亦通过。没有运行上游JVM suite，固定Spark语义核读与本地C++运行证据分别记录；本结果只关闭这四项触发，不替代r5剩余失败或整个目标验收，未做新独立审查。

r5 ExtractEquiJoinKeys跨frame Root断言错误地要求原条件属性与重新求Project输出的指针相同。实读固定Spark namedExpressions.scala:179–184，Alias.toAttribute每次构造新AttributeReference并保ExprId/qualifier；本项目named_expression.cpp:164–167与Project::output亦保该语义。夹具现同时核提取的Coalesce/IsNull孩子仍为Root内原EqualNullSafe条件的实际边，并核条件两侧与原Project输出完整结构相等（含ExprId/类型/名字/NULL/metadata），不添加缓存或弱化作用域身份。同轮 variable manager 通过，不代表整个注册范围通过，未新增独立审查。

r5 内联表转换失败的 cause 迁移缺口：通用 PlanningFailure 捕获拒绝未经审定的 DuckDB 异常，导致 AnalysisException 包装前原样抛出。NativeInlineTableEvaluator 现复用已有 catalyst_conversion_failure 的 exact Exception/ConversionException CONVERSION 资格与显式句柄，保原异常对象、消息、SQL参数和 cause；不放宽通用native资格、不增加其他错误域，未知类型继续原样传播。重新核读固定 Spark finishAnalysis.scala:82–95、ResolveInlineTablesSuite.scala:35–124，以及固定 DuckDB exception.hpp/exception/conversion_exception.hpp 的实际字段；上游 JVM suite 未执行。原完整夹具断言不改，修正待集中重验。

内联表现保原错误包装/cause及失败后成功求值，未改测试断言。分支折叠失败不能归因于内联表，下一步须核固定 DuckDB 实际比较绑定/执行次序与原 NULL 左操作数夹具，不用历史 execute_function 结论代替当前源码证据；未知错误资格继续保守透传，完整错误域仍未验收。未新增独立审查。 PushFoldableIntoBranches 仍报 invalid_boolean→BOOL 转换错误，未关闭。

后续实际从当前依赖 `v2.0.0-source.tar.gz` 重读 `src/function/scalar/comparison/comparison.cpp:75–85,147–155` 与 `modules/query/execution/src/expression_executor/execute_function.cpp:234–245`：普通比较经 BoundComparisonExpression::Create 创建 DEFAULT_NULL_HANDLING 函数，NULL 常量可在右操作数执行前返回；null-safe 为 SPECIAL_HANDLING。结合原 owner 既有错误反例和当前规则未含native资格 guard，分支折叠仍为原产品缺陷，不是应删除/改写的旧测试预期。原资格决定状态保持，未扩展本轮错误策略或悄悄修改默认排除配置。

原浮点WIP本次收尾证据：正式依赖准备首轮因gRPC配方变量不一致失败，恢复固定内部变量后环境r2完成。未更改固定依赖版本、wire、Shuffle或Task计算权威。集合恢复夹具使用独立producer owner回收并验证原Connection失效后再交consumer，聚合fixture以真实SparkPlannerBackend/Member请求日志/外部Root取代旧shared_ptr规划图；原raw代表值验收断言与缺DISTINCT证明的拒绝继续保留。

<a id="function-table-argument"></a>
## TABLE 参数表达式与 UDTF 分析结果属性

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 FunctionTableSubqueryArgumentExpression 的通用字段与 TableFunctionSelectedExpression 选列描述保留；Python 专属 AnalyzeResult 已移除；ResolveSubquery 按源新增对应分支，沿 executeSameContext/AnalysisContext 解析内嵌 plan，保 outerAttrs、完整 ExprId 和原有分区/排序/选列属性。没有新建 Analyzer 或将 TABLE 参数当 scalar/list subquery。

TABLE 参数为不可普通求值的 SubqueryExpression，类型是 plan 的真实 schema，nullable=false，hint 固定无且 with_new_hint 忽略传入 hint。普通 expression children 仅为 outerAttrs；partitionByExpressions、single flag、orderByExpressions、selectedInputExpressions 是单独的有序参数字段，使用 Member/Trace，不假装处于外层表达式作用域。with_new_plan/outer/children 和 with_properties 都生成保原身份的不可变副本，重新建立各自 lazy 缓存。canonicalized 精确保源：plan/outerAttrs canonicalize、ExprId(0)，partition/order 保原表达式，selectedInputExpressions 按源构造器默认省略；不自行“修正”这一差异。

extraProjectedPartitioningExpressions 在未出现在 plan.output 的分区表达式（或存在 selectedInputExpressions 时所有分区表达式）上按源顺序建立 partition_by_i Alias，缓存其实际 ExprId。partitioningExpressionIndexes 先查原 output，随后查额外 Alias.child；两种 Map 均保结构相等与最后一次重复获胜，不改成 semantic/canonical 去重。源 Int 索引域显式检查，别名、索引和 evaluable 缓存均是 traced graph/值字段，不把活动图藏在 graph-free native 值中。

`evaluable` 完整生成源 LP：PARTITION BY 先 Project 原输出+额外分区列，按索引引用属性，再 RepartitionByExpression(None) 并局部 Sort（升序分区键在显式 ORDER BY 前）；WITH SINGLE PARTITION 用 Repartition(1,true)，有 ORDER BY 时随后局部 Sort。选列存在时 Project 指定表达式后接额外分区 Alias；非 Attribute 的无别名选列保源错误 condition/参数。最终 CreateStruct(当前全部输出) AS c，构成单列 TABLE 输入。保 single 与非空 PARTITION BY 的互斥检查，不擅自为独立 ORDER BY 添加另一分区策略。

最终 STRUCT 的计算类型只在 DuckDB 边界绑定。`evaluable` 接受既有签名的可选 BindStruct 以及 query 的 PartitionExpressionOptions；表达式已解析且 binder 存在时校验真实绑定及原 name/value 顺序/身份。无 binder 或子表达式未解析时只保未绑定 LP blueprint，不捏造 STRUCT type、不据此声称可执行。缓存保源首次求值语义；后续 Analyzer 应重写其不可变 LP 中的表达式来绑定，不通过换 binder 修改已发布缓存。尚未接通的 TVF 解析不会因存在 blueprint 而被绕过。

TableFunctionSelectedExpression 保选列表达式与可选别名的 traced 元数据、结构比较和 hash；不含 Python analyze callback 或 pickle 分析结果。

来源实读[固定 TABLE 参数源码](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/FunctionTableSubqueryArgumentExpression.scala)全文、PythonUDF.scala 中两个元数据类、Analyzer.scala:2403–2448 的子查询分支、2188–2256/2270–2310 的上游消费者，以及 QueryCompilationErrors 对应 condition/参数；未核完整错误目录 SQLSTATE。测试源码实读 PythonUDTFSuite:178–240 的 TABLE 分区/单分区/复合表达式与排序计划形状，仅阅读、未执行。本项目核对 SubqueryExpression/PlanExpression、ResolveSubquery、CreateStruct 原生绑定、Repartition/Sort 和字段寿命合同。

UnresolvedTableValuedFunction/TVF aliases 永久节点由[后续源码包](#unresolved-tvf-analysis)接续；ResolveFunctions TVF 查找及 TABLE Lateral 改写已按[整组规则包](#resolve-functions-tvf-routing)接续，实际永久目录 loader/native provider 与 SQL 执行仍未闭合。TABLE/选列表达式完整绑定、注册、Lateral 消费、UDTF native Task、PG/多 Worker 和 collector 运行均未由此验收。按用户要求未编译、测试、新增 tests 或独立 review；不能把结构/元数据源码翻译算成 TABLE SQL 已可运行。


TableFunctionRegistry 三类、克隆与 SessionCatalog 的 builtin/temp table 元数据及 LP 构造查找已按[目录 owner](catalyst-catalog.md#table-function-registry)接续。上层 ResolveFunctions 的多态解析已由[后续源码包](#unresolved-tvf-analysis)接续；完整 TVF 查找及 TABLE Lateral 改写的源码分支已由[整组规则包](#resolve-functions-tvf-routing)接续，不能把注册表源码接入记作解析模块运行闭合。


<a id="unresolved-tvf-analysis"></a>
## 未解析 TVF 节点与多态 UDTF 分析

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `unresolved.scala:188–248` 两类与 companion 构造、`PythonUDF.scala:209–229` 多态表达式、`Analyzer.scala:2180–2197/2280–2298/2441–2442/3186` 消费分支已按源码翻译。上游 unresolved.scala 上述节点全文、PythonUDF.scala trait/UnevaluableGenerator/多态节点和 Analyzer 相关分支实际读过；测试源码沿用已读 PythonUDTFSuite 的 TABLE 元数据场景，未声称新增行为有运行证据。

`UnresolvedTableValuedFunction` 是永久未解析叶子，保 multipart name、functionArgs、streaming；参数列入 plan expression 改写与追踪，不误作逻辑子节点。`UnresolvedTVFAliases` 是永久未解析一元节点，保 name/outputNames 与 child。两类保各自 pattern、结构相等/哈希与不可变复制；String 和 FunctionIdentifier 构造沿源转换 multipart，输出仍为空、resolved 永为 false。ResolveSubquery 在 TVF 上解析参数内子查询；ExtractGenerator 保留 TVF 豁免。ResolveFunctions 在 child 已解析时校验别名数并生成真实 Project/Alias（新别名身份），保 `NUM_TABLE_VALUE_ALIASES_MISMATCH` 三个参数；完整错误目录 SQLSTATE 尚未核对，因此不捏造 SQLSTATE。

Python 多态 UDTF 分析与专属回调已移除；通用 TVF 和 TABLE 参数元描述继续保留。

ResolveFunctions 等 children_resolved 后，在原 origin 调用 metadata resolver；对直接 TABLE 及 NamedArgumentExpression 中的 TABLE 应用已有 AnalyzeResult 合并/冲突检查，其余参数原样保留，生成 PythonUDTF 并携带真实 schema、opaque analyze bytes 和原 resultId。空 callback/空结果显式失败。后续[整组规则包](#resolve-functions-tvf-routing)在父 plan 已 resolved 时执行 TABLE Lateral 改写；metadata 分支先运行，未开放未经资格验证的执行。

**后续接续：** builtin/temp TVF 与 persistent 路由、命令结果节点、UnresolvedGenerator、TABLE→LateralJoin 的 scope/别名/分区索引传播已在[整组规则包](#resolve-functions-tvf-routing)写入。永久目录装载仍在 SessionCatalog 明确拒绝，实际 native provider/SQL 资格仍未闭合。生产 native analyze provider、完整 STRUCT binding、UDTF Task 和 PG/多 Worker 仍待原 owner 推进。按用户要求，本包只写代码及同步现有进度，未编译、测试、新增测试或独立 review，不升级父模块为闭合。


<a id="resolve-functions-tvf-routing"></a>
## ResolveFunctions 整组分支与 TABLE Lateral 改写

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala:2118–2302` 现按原顺序包含命令、TVF、输出别名、resolved TABLE、lambda/children 等待、Generator、普通函数及多态 UDTF 分支，移除了先前按整个子树拒绝 TVF/TABLE/函数命令的短路。此为源码迁移，尚非模块运行闭合；不改默认入口资格，也不从原 Analyzer services 的装配推导所有 SQL 已可运行。

命令先查 builtin/temp scalar、再 table metadata；requirePersistent 保源错误参数/hint，否则构造 ResolvedNonPersistentFunc 与 V1Function。永久名字先 expandIdentifier 和 CatalogAndIdentifier，再由 CatalogV2Util.load_function 只过滤 NoSuchFunction/NoSuchDatabase；成功保真实 FunctionCatalog/Identifier/UnboundFunction，失败回写 possibleQualifiedName。ResolvedPersistentFunc/ResolvedNonPersistentFunc 均为无输出/无普通统计意义的永久叶子，trace 真实目录与函数对象；V1Function 只包装 ExpressionInfo name/usage，bind 明确拒绝，不把文档元数据作为绑定证明。V1 case-class 等价以原 info 身份比较/hash，普通 UnboundFunction 保对象身份。

ResolveFunctions 保留普通 TVF 查找、别名校验、TABLE 参数及 Lateral 改写；Python 多态分析、AnalyzeResult 和专属分区索引重建已删除。TABLE PARTITION BY 在缺少合资格原生消费者时继续拒绝，不因保留元描述而开放执行。

ResolveFunctions 保留普通 TVF 查找、别名校验、TABLE 参数及 Lateral 改写；Python 多态分析、AnalyzeResult 和专属分区索引重建已删除。TABLE PARTITION BY 在缺少合资格原生消费者时继续拒绝，不因保留元描述而开放执行。

新增必要依赖 UnresolvedStarBase/UnresolvedStar：完整移植源 qualifier 后缀匹配、非限定普通输出、限定 hidden metadata 解限、table 优先于 STRUCT、可选 nested Alias cleanup、逐字段 GetStructField/Alias 和错误路径。公开 expand_star 是 frame-local resolver 入口，可由 plan/scope 传入，回调不持久存储；当前原 ResolveReferences 已消费 Star.expand，single-pass NameScope 的 helper 已由[后续 Star 消费包](#resolve-references-star)接续，完整 single-pass Guard/Project/函数分派仍未验收。Regex/EXCEPT/WithColumns 等独立 star 策略未纳入。TVF companion 的 FunctionIdentifier 转 multipart 按实读 CatalogV2Implicits 保 database+funcName，不引入 catalog 部分。

来源实际核读：[固定 Analyzer](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala)上述规则完整分支；unresolved.scala:306–325/417–520/766–767；v2ResolutionPlans.scala:213–228；V1Function.scala 全文；CatalogV2Util.scala:407–414；CatalogV2Implicits.scala:128–135/176–180；SessionCatalog.scala:1980–2063；SQLConf.scala:2931–2937；QueryCompilationErrors 对应错误工厂。错误目录 SQLSTATE 未核全，新增错误不捏造 SQLSTATE。测试源码仅阅读既有 PythonUDTFSuite:178–240 的分区/单分区/排序形状；命令、star 与 Generator 本轮没有新增运行或测试证据。

剩余主干：SessionCatalog 永久函数 qualification/cache/external load/resource/register/synchronization、生产 registry/analyze provider、V2 函数实际 binding、完整 STRUCT/选列绑定、CheckAnalysis 及 UDTF native Task/PG 多 Worker。新原始节点与规则仍须批量编译、运行和独立 review；按当前用户要求本包均未执行，也未新增测试。父 Analyzer/SQL 模块保持移植中。


<a id="resolve-references-star"></a>
## ResolveReferences 的 Star 消费组

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala:1516–1552/1867–1954` 已按同一行为边界接续普通 Star 消费：现有 ResolveReferencesInAggregate 主体继续复用，不另造聚合引用解析器；本包补它之前的投影扩展及表达式/诊断依赖。

COUNT 星号资格按源区分：非 DISTINCT 且单一非限定 UnresolvedStar(None) 或 ResolvedStar 才转 COUNT(1)，大小写折叠只用于该识别；DISTINCT 和多参数仍展开真实列。COUNT(tbl.*) 的单表禁用检查保源 `nameParts == Seq("count")` 条件、isQualifiedByTable 判定与 SQLConf legacy 开关（默认 false），不把 struct.* 误作 table.*，也不擅自改变源大小写分支。filter/ignoreNulls/order/isInternal 原样保留。

STRUCT 按原 name/value 成对展开直接 Star 值，使用真实 CreateStruct 生成字段；ARRAY 保 useStringTypeWhenEmpty，IN 仅展开 list、保 value 和 legacy null flag。涉及字段/参数布局变化的 STRUCT/IN 显式重建并清除旧 native binding，后续由原绑定服务重证；保原 tags，不复用旧位置证明。Murmur3Hash/XxHash64 尚无本项目永久类/实际 native binding，未用名字分派或别的 hash 代替。其余嵌套非法 Star 及 Generate Star 用源 INVALID_USAGE_OF_STAR_OR_REGEX/prettyName 错误；当前未实现 Regex 类，elem 为真实 Star 的 '*'，不宣称 Regex 消息已有。

Project 与 Aggregate 在展开列表缩短后复用原 CheckAnalysis.check_trailing_comma_in_select(star_removed=true)，无尾逗号时正常继续，不再一律抛 unsupported。该原 helper 无实例状态，C++ 作为 protected static 由 ResolveReferences friend 调用，保唯一诊断实现。Aggregate 有原 UnresolvedOrdinal 分组则保 STAR_GROUP_BY_POS，其余组/child/hint 保留并在后续迭代交原聚合解析器。Unpivot 保源 ids/values 触发条件，ids 展开为列表，单维值路径展平后重新每列包成一项，aliases/variable/value names 原样保留。未匹配 Star 专用分支的节点沿原 generic 解析/CheckAnalysis，不提前由整个子树 Star guard 一概拒绝。

NameScope.expand_star 按固定 `resolver/NameScope.scala:166–176` 从当前 output 与同一个 attributesForResolution/nameComparator 调用 UnresolvedStarBase.expand_star；metadata 为空，suggestedAttributes 为当前 output，nested Alias cleanup=true。不新建 scope、不做 LCA 查找或回溯其他 scope，解析 callback 只在当前帧使用。完整 single-pass ResolverGuard/Project/函数分派仍需原 owner 接续；不会因本 helper 存在开放输入域。

来源实读：上述 Analyzer 原分支、固定 CheckAnalysis.scala:191–211、NameScope.scala:166–176、SQLConf.scala:2441–2447、QueryCompilationErrors 的 STAR_GROUP_BY_POS/非法 Star/COUNT 单表工厂；当前 C++ Star/UnresolvedStar、CreateStruct/Array/IN 换子与原 helper。上游 AnalysisSuite:517–550 已读 Star/TVF/alias 消费，原本地 resolve_references_test:121–143 的 ResolvedStar/COUNT/Aggregate 断言仅阅读，**本轮没有执行编译、测试、新增或修改测试、独立 review**。该本地文件的空 ResolvedStar 缩短列表仍期待旧 UnsupportedAnalysisPath，已过时，后续批量测试前须按新源码行为更新；不隐藏这个已知旧断言。COUNT qualifier、STRUCT/IN 新绑定、Unpivot、NameScope 与 PG/Worker 组合运行证据均未取得。

外围独立类留原 owner（Regex、hash、EXCEPT/WithColumns）；普通列身份/作用域/聚合解析仍在原主干持续推进，父 Analyzer 模块保持移植中。SessionCatalog 永久装载/SQL UDF builder 依赖整组外部目录能力，留[目录 owner](catalyst-catalog.md#sql-function-catalog)后续模块推进，不以补齐其周边策略延迟普通查询主干。


## 固定顺序单元 19：Optimizer.scala 源码对账

固定上游 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整 `Optimizer.scala` 已按声明顺序核对；逐对象分支、辅助函数及本地文件对应保存在[现有迁移覆盖账](../development/spark-tracker/index.html#optimizer-source-migration)的 19。核对已有实现与本轮代码修改分别记录，未将接口数量作为算法覆盖。

本轮实际补齐 RemoveNoopUnion/CombineUnions 的顶层水位去重分支、ColumnPruning 的 Pandas 分组裁剪和更新水位列保护、PushPredicateThroughNonJoin 的 EventTimeWatermark 条件分区、CollapseProject 的 PythonUDF 成本分支及配置、SimpleTestOptimizer 的完整基类继承辅助入口，并恢复 InferFiltersFromGenerate 的源条件构建顺序。最小逻辑依赖 DeduplicateWithinWatermark 和 FlatMapGroupsInPandas 保留真实字段、引用/产生属性、表达式/孩子复制、结构身份和 GC 存取，不增加执行阶段。SimpleTestOptimizer 的 Scala companion 单例和 JVM 假目录构造适配为 planning owner 内 NodeFactory 实例及注入原生 CatalogManager/OptimizerSettings；不提供另一套缩减 defaultBatches。

水位谓词分支保留源条件 `deterministic && !references.contains(eventTime)`，使用独立 pushDown/stayUp 序列；有可下推项时在水位节点下插 Filter，剩余项留上层，无候选时返回原 Filter。新增结构夹具涵盖三种结果、两类新增节点的复制/引用边界和源码成本配置；本轮未编译、未运行这些夹具。

**仍未翻译的依赖与装配分开**：`defaultBatches` 的 Object Expressions Optimization 此前缺少 EliminateMapObjects、CombineTypedFilters、ObjectSerializerPruning、ReassignLambdaVariableID，历史拒绝/空批次不是这四个算法。四个主体已在顺序41补齐并装入原批次，详见下节；此处不据注册名或装配宣称完整 Optimizer 默认可运行。JSON/CSV 排除，Rand 资格不变。DuckDB 类型/异常/原生函数、聚合和常量求值门禁继续保留；Python/流式描述完成不等于相应执行阶段已接入。


### 单元31新增的源码分支

ReplaceData 的 condition 与可选 groupFilterCondition、WriteDelta/Delete 的 condition、带条件 UpdateTable、MergeIntoTable 的 mergeCondition 和三组 action 条件均走原有受限布尔递归。Update/Insert 的赋值表达式保持原样；UpdateStar/InsertStar 保留未解析状态；无条件 action 与未知 action 均不变。规划依赖在 [row_level_predicate_commands.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/row_level_predicate_commands.hpp)，只覆盖本规则必需字段、树复制/引用/结构身份及GC，不新增解析/写入阶段，不代替AssignmentUtils对齐、权限、目录及行级写协议。

普通表达式分支仅对 ArrayFilter、MapFilter 的 LambdaFunction 重写function，保留参数身份和hidden；ArrayExists固定使用三值逻辑，UNKNOWN函数体不做NULL→FALSE替换。旧followThreeValuedLogic配置、二值分支及专属字段已移除；原生量词沿DuckDB reducer保留UNKNOWN与短路，当前集合合同见[集合策略](catalyst-expressions.md#current-collection-policies)。

新增结构断言覆盖三组五类action、无条件Update/action、赋值NULL保留、ReplaceData双条件、Delete/WriteDelta，以及过滤函数body/身份与ArrayExists三值边界；这些新增断言本轮未编译、未运行。既有NOT IN的确定性/错误/非空门禁保持，不因补源码分支放开执行资格。


### 固定顺序单元38：表达式优化规则与必要类型接口

本轮逐对象核对 `expressions.scala`，复用已有常量折叠/传播、结合律、IN、布尔/比较/条件化简、LIKE、NULL、Cast、大小写及Concat主体。实际修改为：FoldablePropagation 补上源 allowlist 中已经有永久节点的 AppendColumnsWithObject、TypedFilter；PushFoldableIntoBranches/SupportedBinaryExpr 补上已有 StringRegexExpression、DateAdd、DateSub，并补全其余源类型角色选择。六种 If/CaseWhen、左右二元/一元分支分发和 atMostOneUnfoldable 算法仍复用已有实现；原生异常/不确定求值的守卫保留。

[必要类型角色接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/foldable_branch_source_roles.hpp)只为缺少原生表达式生产者的类型保留精确身份及必要参数合同：Base64、TryEval、GetDateField、LastDay、ExtractIntervalPart、ArraySetLike、AddMonths、DateAddInterval、DateDiff、DateAddYMInterval、TimestampAddYMInterval、TimeAdd、FindInSet、BinaryPredicate。它们**只是接口，不是上述表达式算法或可执行节点的完成证明**。这些表达式的构造、native replacement/function、完整绑定/复制/GC与求值生产者仍缺，作为所需DuckDB表达式适配登记；没有用通用调用名称让它们获得资格。源 ByteArrayMethods StaticInvoke 分类保留为受限两参数 BinaryPredicate intrinsic角色，不导入JVM调用协议。

因此此单元的已补实现是优化器类型选择和两个既有节点的传播分支；不是“新增了14个表达式算法”。现有源重写函数已具体实现树变换，接口缺口不计为计算算法覆盖。新角色没有生产实例；没有因此放开未知函数/新执行阶段。此项仅静态核对，未编译、未运行测试；源suite日期算术案例不作为本项目已运行结果。

### 固定顺序单元39–41：核对结果与公共调用合同讨论点

39 `finishAnalysis.scala` 的七个声明及实际 native inline-table/current-time/special-datetime 消费者已核对，复用已有实现；40 `joins.scala` 的 ReorderJoin、EliminateOuterJoin、ExtractPythonUDFFromJoinCondition、BuildSide 和 JoinSelectionHelper 已核对。本批补 `hash_join_supported` 的失败诊断：首轮资格检查短路，失败后完整遍历左右键，收集并记录所有不支持的键及类型，与源 `forall` 后 `filterNot` 的顺序一致。UnsafeRow 布局检查继续适配原生 hash/equality 资格，不借诊断开放执行域。

41 `objects.scala` 已补齐 CombineTypedFilters、EliminateMapObjects、ObjectSerializerPruning（含全部辅助函数）和 ReassignLambdaVariableID；原有 EliminateSerialization 四个分支复用。新增规则在 [object_rules.cpp](../../modules/query/catalyst/src/optimizer/object_rules.cpp)，不是只补工厂；批次已按源固定顺序装入四条真实规则。配置 `spark.sql.optimizer.serializer.nestedSchemaPruning.enabled` 保持源 internal/default=true/3.0.0。

用户已确认最小公共组合合同。OrderedFilterCallable 保存内层函数与外层函数的不可变树：要求先调用 inner，仅为 true 才调用 outer，保类型、身份、确定性、异常和GC字段。Java/Scala四种源函数来源统一到本项目NativeScalarCallable；没有C++行调用器。现有native restoration已按本轮明确授权补齐：递归恢复叶函数，以原生invoke绑定实际输入一次，并以嵌套CASE实现inner为TRUE才调用outer；两叶的NULL返回均规范为FALSE，符合过滤器结果和源primitive Boolean。未知叶provider或snapshot环境不符继续拒绝；仅实现接通，不宣称已运行验收。

ObjectSerializerPruning 实现完整类型preorder收集、字段名resolver筛选、IsNull/Invoke.isNullAt识别、bottomup NULL类型对齐、ExternalMap键/值转换器共享迭代器递归、结果类型不一致回退，以及Project引用裁剪、配置分支、SchemaPruning/ProjectionOverSchema重建。CreateNamedStruct更改后通过现有native binder重证，校验真实children/resolved/binding；已有binding的字段名来自实际foldable name绑定，不以SQL文字代替求值。缺binder时拒绝需要重绑的输入。

新增对象LambdaVariable与SQL NamedLambdaVariable保持独立；MapObjects/ExternalMapToCatalyst保源子节点顺序、NULL/类型、复制/身份和GC；只保存规划结构，没有搬入JVM对象容器转换、accessor或row loops。Invoke只保优化器所需类型身份接口，不计其方法执行算法完成。固定ARRAY、自定义对象容器、JVM UDT等价域和Unicode resolver差异继续列原生适配缺口。

结构断言依据固定四个上游optimizer suites，覆盖函数组合顺序及native消费者恢复、MapObjects消除/保留、重复/负值/零值/混用lambda ID、字段裁剪/NULL对齐/ordinal重映射及禁用配置。新增断言仅源码，未编译、未运行。JSON/CSV排除与Rand门禁保持。固定43单元源码核对已到末项，当前收口及必要接缝状态以[覆盖账](../development/spark-tracker/index.html#optimizer-source-migration)为准。

### 单元42–43的核对与本批增量

42 `subquery.scala` 的五个完整规则主体与所有辅助算法（包含另外两份本地cpp中的空输入聚合求值和splitSubquery）已逐分支核对已有。本批补齐错误合同：去重冲突的属性/双计划参数；Join条件同时引用两输入时收集全部相关表达式并报源类别；legacy相关Limit保源AnalysisException类别、SQLSTATE、treeNode与origin；splitSubquery对Filter单独报告其child和` below filter`，HAVING错误保源runtime类别/参数；Aggregate残留与one-row异常形状改为internalError。窄运行时错误沿本项目已有exact Native错误适配保存字符串/map，不新增failure kind或公共传输协议。nullable IN三值mark、nested NOT IN冲突和所有native绑定资格仍单列，不据算法已存在放开。

43 `SparkOptimizer.scala` 的earlyScan八规则、preCBO、完整defaultBatches顺序/策略、九个nonExcludable追加和pre/post/experimental扩展点确认已有；本批无产品实现改动，只修正旧测试源码中仍期望整组不可用的断言，改为固定源顺序及现有真实服务拒绝边界。该文件定义装配，不据imports或工厂数量声称所有被引用外部文件算法已审核。清单逐文件源码核对已到末项；运行验证、默认服务资格和DuckDB适配未自动提升为下一主任务。

41独立静态审查发现嵌套裁剪构造AttributeSet时从两次按值output()调用取首尾迭代器，已保存同一output容器后修正；该修订及42/43最后增量已完成独立静态复审，无剩余可操作finding。独立复审未重做42全部既有算法审计或43 imports外部规则审计。本轮所有结构断言均未编译、未运行，不作为验收通过证据。


### 单元41的原生有序短路组合适配

这里实现 OrderedFilterCallable 的 DuckDB 恢复消费者，沿原ApplyFunctionExpression编译和原native function snapshot恢复，不另设执行阶段或协议。两个叶函数均按既有snapshot校验恢复，返回值须为BOOLEAN，外层可见参数槽须是类型一致的0；嵌套invoke的lambda-local引用与bind data不作为外部参数替换。恢复时构造`invoke(input -> CASE WHEN inner(input) THEN CASE WHEN outer(input) THEN TRUE ELSE FALSE END ELSE FALSE END, actual_input)`。actual_input只在invoke的单一参数位置出现；叶函数不因NULL判断复制求值。输入NULL继续交给叶函数自己的native null-handling，叶返回NULL则拒绝该行；源Scala Boolean拆箱NULL→FALSE见[Scala 2.13.16 BoxesRunTime](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/runtime/BoxesRunTime.java#L76-L78)。组合结果为非NULL BOOLEAN，metadata随之更新；异常不捕获改写，未知provider与原快照版本/构建/方言/属性不一致照旧拒绝。

依据是校验SHA256的DuckDB2.0.0源archive（`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）：`execute_case.cpp`先选择WHEN，再只执行true selection的THEN；`execute_conjunction.cpp`有AdaptiveFilter重排，不能用于此有序组合；`generic/invoke.cpp`单次求值参数后引用输入批次、保lambda body的volatility/fallibility，并提供native lambda定义序列化/恢复；`expression_iterator.cpp`不穿越BOUND_LAMBDA或function bind-data作用域。固定`test/sql/function/generic/invoke.test`的非确定性、异常和嵌套用例，以及`test/api/serialized_plans/cases/lambda_invoke.sql`仅阅读。JVM逐行求值方式不搬入C++：本适配保证每行的inner→outer选择关系，跨行副作用或首个异常的全局次序仍是DuckDB列批次合同，不声称等同JVM单行迭代时序。

新增断言源码通过实际CombineTypedFilters/ApplyFunctionExpression/native restore/ExpressionExecutor入口设计，覆盖三值组合、NULL输入、跳过会抛错的outer、inner/outer异常透传、volatile输入单次求值、嵌套组合、selection重复行与native定义快照恢复。不将这些未运行断言作为通过证据。本轮独立静态审查已沿实际消费者、invoke绑定/执行、CASE选择、lambda槽位和快照恢复链完成，无可操作finding；不编译、不运行测试。MapObjects等其它执行适配、JSON/CSV和Rand执行合同均不扩展。
