# Catalyst 表达式与引用身份

本页维护表达式基础模块的实际接口和移植状态。总目标、模块依赖及切换条件归[框架设计](../design/planning/spark-framework.md)、[固定清单](spark-porting.md)和[路线图](../development/roadmap.md#spark-framework-migration)。当前 C++ Spark 规划链的 LP 和 PP 使用这些表达式节点；各表达式的原生资格与真实 Task 支持仍按本页和[算子 owner](spark-plan.md)核定，不把合同测试通过外推为完整 Analyzer、Optimizer 或 SQL 能力。

核对类型转换时，先区分[入口的结果定型](#conditional-result-binding)、[分析器按配置选择的转换规则](catalyst-rules.md#native-read-type-coercion)和[原生 Cast 绑定检查](#bound-cast-admission)。独立表达式测试覆盖的输入可能比 SQL 入口更窄。

## 原构造入口的准备与消费

And 与 Literal 使用永久表达式节点类型，经 [NodeFactory](../../modules/query/catalyst/include/lemo/catalyst/trees/planning_fields.hpp) 在当前 `PlanningOwnerAccess` 下准备 Origin、孩子引用及输入字段，再由受 `nothrow` 静态约束的 consuming 构造器消费 `GCArgs`。孩子及其他规划引用保存为可追踪 Member，局部返回值为 Borrow；不使用旧公开构造器或 shared 图桥。And 仍允许未解析或类型待检查的描述，不把 Analyzer 的 Boolean 检查前移。Literal 单值入口先构造原生注释再验证，显式注释入口按实际类型校验；Value 和注释以具体原生资格保存，true/false 通过同一 owner 的受控服务创建。构造与寿命合同归[Tree owner](catalyst-trees.md#现有节点的构造准备)。早期 shared 图首批记录中的 catalyst_expressions、catalyst_literal 和 catalyst_combine_filters 仅证明对应制品的原场景，不能认证当前 Member/collector 或全部派生类。

AttributeReference 与 Alias 同样通过 NodeFactory 的 prepare/GCArgs 路径构造；NamedExpression/Attribute 父链消费已捕获的 Origin。AttributeReference 保留注释缺省与显式 nullptr 的区别，ExprId 的缺省生成仍在调用准备路径中保持原身份语义；Alias 的孩子保存于 `PlanningFields<vector<Member<const Expression>>>`，其原生 metadata 等字段使用具体 `QualifiedNative` 资格，未解析描述不提前拒绝。实际 [native query builder](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp) 与 [关系工厂](../../modules/query/catalyst/src/plans/logical/data_source_relation.cpp)消费这些永久节点；clone/with_*/new_instance/to_attribute 的身份及 metadata 合同保持。历史 source2 首轮记录为 9 个 main 项中 8 通过、ingress 1 失败，修正前置 signature 拒绝的期待后，catalyst_query_ingress 与 documentation 补验通过；该拒绝发生在节点 prepare 前，不证明构造失败清理，也不认证当前 GC 字段、PG 或所有派生类。现有断言见 [expressions_test](../../modules/query/catalyst/tests/expressions_test.cpp)，运行结论须匹配对应制品报告。

## 固定来源与接口对应

统一底稿为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际从校验过的固定归档读取以下实现及相关测试；`...` 仅压缩表格包路径，精确路径和摘要归逐文件清单。

| 上游源码 / 类 | C++ 接口 | 当前保留的合同 |
|---|---|---|
| `sql/catalyst/.../expressions/Expression.scala`：Expression | [expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/expression.hpp)、[实现](../../modules/query/catalyst/src/expressions/expression.cpp) | TreeNode 同族表达式；foldable / deterministic / nullable / references / stateful / nullIntolerant / throwable；childrenResolved + 类型检查；canonicalized / semanticEquals / semanticHash；stateful fresh-copy |
| 同文件：Leaf / Unary / Binary / Ternary / QuaternaryExpression | 同上 | 标准 arity；上游形状类的 foldable 和 nullable 默认传播，可由具体语义节点覆盖；不移植 JVM eval/codegen |
| `Expression.scala`：ConditionalExpression / ComplexTypeMergingExpression；`nullExpressions.scala`：Coalesce | [conditional_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/conditional_expression.hpp)、[coalesce.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/coalesce.hpp)、[实现](../../modules/query/catalyst/src/expressions/coalesce.cpp) | 全孩子 foldable、必执行输入与分支组、惰性合并后类型、NULL 性、参数与同类型检查；计算交 DuckDB |
| `conditionalExpressions.scala`：If / CaseWhen、createFromParser | [conditional_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/conditional_expressions.hpp)、[实现](../../modules/query/catalyst/src/expressions/conditional_expressions.cpp) | 三元形状/顺序分支、值侧类型合并、条件/值分组、首个 TRUE 的 NULL 性、树复制和同类型/Boolean 检查；计算交 DuckDB |
| `Expression.scala`：SupportQueryContext | [support_query_context.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/support_query_context.hpp) | 初始化/可空上下文、复制时覆盖支持者上下文、普通标签合同继续生效；JVM codegen 和 Task context 传输未迁移 |
| `sql/api/.../util/AttributeNameParser.scala` 与 unresolved.scala 的 quoted/quotedString | [attribute_name_parser.hpp](../../modules/query/catalyst/include/lemo/catalyst/util/attribute_name_parser.hpp)、[实现](../../modules/query/catalyst/src/expressions/attribute_name_parser.cpp)、UnresolvedAttribute 静态 helper | 点号分段、完整反引号段/转义、单段不处理、语法错误条件；不是 SQL Parser |
| `BoundAttribute.scala`：BoundReference / BindReferences；`expressions/package.scala`：AttributeSeq.indexOf | [bound_attribute.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/bound_attribute.hpp)、[实现](../../modules/query/catalyst/src/expressions/bound_attribute.cpp) | 全 ExprId→第一个输入槽位、输入 nullable、强制/容忍缺失、批量绑定及 BoundReference 叶子；AttributeSeq 候选及最终解析见下文，嵌套支持受已移植 ExtractValue 节点限制 |
| `literals.scala`：Literal / LiteralTreeBits | [literal.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/literal.hpp)、[实现](../../modules/query/catalyst/src/expressions/literal.cpp) | 常量叶子、foldable、nullable、Boolean/NULL 模式和单例；值/类型/相等/哈希/格式化采用 DuckDB 原生合同 |
| `SortOrder.scala`：SortDirection / NullOrdering / SortOrder | [sort_order.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/sort_order.hpp)、[实现](../../modules/query/catalyst/src/expressions/sort_order.cpp) | 封闭方向/NULL 顺序、主键与等价键 children、satisfies/前缀满足、树改写和诊断；原生类型检查与绑定失效条件见[排序描述](#排序描述与满足关系) |
| `Expression.scala`：BinaryOperator；`predicates.scala`：BinaryComparison / EqualTo / EqualNullSafe | [binary_operator.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/binary_operator.hpp)、[binary_comparison.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/binary_comparison.hpp)、[实现](../../modules/query/catalyst/src/expressions/binary_comparison.cpp) | 同类型/允许类型检查顺序、Boolean 比较、标准/NULL-safe 区分、严格 hash 顺序 canonicalization、原生事实及局部编译；已定义 EqualTo、EqualNullSafe 及四种大小比较，见[比较表达式](#binaryoperator-与比较表达式) |
| `stringExpressions.scala`：String2StringExpression / Empty2Null | [string_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/string_expressions.hpp) | 字符串输入标记/child 类型、空字节串转 NULL 描述及原生单次求值；Upper/Lower 另见下文，其余字符串接线按独立条目及 LP-BOUND-07 登记；文件写入用途和通用排序剥离证明未迁入 |
| `stringExpressions.scala`：ConcatWs | [string_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/string_expressions.hpp) | 可变参数/ImplicitCastInputTypes、首 separator 类型及 NULL 性、GC/复制身份；标量参数使用可变参数签名、显式 Cast 和原生绑定数据校验，数组入口仍待完成，见 [LP-BOUND-74](planning-kernel.md#bound-concat-ws) |
| `datetimeExpressions.scala`：Extract 主构造 | [datetime_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/datetime_expressions.hpp) | RuntimeReplaceable/InheritAnalysisRules，field/source 原参数及单 replacement 分析孩子、SQL alias/身份/换子；节点主构造见 [LP-BOUND-75](planning-kernel.md#bound-extract-node)；固定字段/DATE adapter 与私有原生改绑、NULL/类型资格见 [LP-BOUND-76](planning-kernel.md#bound-date-extract)，非时区 TIMESTAMP/TIME 与实际输入类型、PG 原生结果回填见 [LP-BOUND-80](planning-kernel.md#bound-temporal-extract)；原生 LP 的 INTERVAL 见 [LP-BOUND-91](planning-kernel.md#bound-interval-extract)，PG 入口不包含 INTERVAL。时区及 Spark DatePart/createExpr 构造另需核实 |
| `Cast.scala`：Cast 规划节点 | [cast.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/cast.hpp)、[实现](../../modules/query/catalyst/src/expressions/cast.cpp) | 原生 CAST/TRY_CAST 描述、显式绑定事实、模式/上下文/重绑定及局部编译；Spark 转换内核/LEGACY 规则不迁移，完整语义环境与精确 NULL 事实仍待接入 |
| `ExpectsInputTypes.scala`：ExpectsInputTypes / ImplicitCastInputTypes | [expects_input_types.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/expects_input_types.hpp)、[实现](../../modules/query/catalyst/src/expressions/expects_input_types.cpp) | 输入要求、zip 首个类型失败、隐式转换标记；当前后端要求支持 ANY/精确 LogicalType/原生 IsIntegral/VARCHAR，[ImplicitTypeCasts](catalyst-rules.md#implicit-type-coercion)已进入读分析批次，仍按原生服务支持的类型决定是否转换 |
| `complexTypeExtractors.scala`：ExtractValue / GetStructField / GetArrayStructFields / GetMapValue | [complex_type_extractors.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/complex_type_extractors.hpp)、[实现](../../modules/query/catalyst/src/expressions/complex_type_extractors.cpp) | 抽取模式/NULL intolerant、一元形状、ordinal、显示名、childSchema 惰性读取和规范化；数组 field/ordinal/numFields/containsNull 描述；精确嵌套事实及其余抽取家族未迁移 |
| `predicates.scala`：Predicate；`nullExpressions.scala`：IsNull / IsNotNull | [predicates.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/predicates.hpp)、[null_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/null_expressions.hpp) | Boolean 类型、一元形状、非 nullable 与 NULL_CHECK、子表达式属性/引用传播、复制/规范化及 SQL 诊断；求值不移植到 C++ 规划器 |
| `namedExpressions.scala`：NamedExpression / ExprId | [expr_id.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/expr_id.hpp)、[named_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/named_expression.hpp) | UUID + 进程内原子编号；完整身份相等、编号哈希；命名表达式不折叠，qualifiedName / qualifier / metadata / toAttribute / newInstance |
| 同文件：Attribute / AttributeReference / Alias / OuterReference | [实现](../../modules/query/catalyst/src/expressions/named_expression.cpp) | 普通结构相等与引用身份相等分开；属性复制保留身份、newInstance 分配身份；canonical AttributeReference 清除装饰但保留类型/ExprId；Alias 保留构造附件、输出独立 ID、引用来自 child；OuterReference 的被引用表达式不是本地 child |
| `AttributeSet.scala` | [attribute_set.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/attribute_set.hpp)、[实现](../../modules/query/catalyst/src/expressions/attribute_set.cpp) | AttributeReference 按完整 ExprId，其他 Attribute 按结构；插入顺序迭代，toSeq 按名称及编号排序；引用提取、集合运算、顺序无关相等/哈希 |
| `AliasHelper.scala`：getAliasMap(Seq/Project/Aggregate)、replaceAliasButKeepName、trimAliases/trimNonTopLevelAliases | [alias_helper.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/alias_helper.hpp)、[实现](../../modules/query/catalyst/src/expressions/alias_helper.cpp) | 按完整 ExprId 收集 Alias；自底向上、一轮替换；保留外层输出名和定义身份；trim 保留 struct metadata Alias 的完整子树与顶层 Alias/MultiAlias 合同 |
| `AttributeMap.scala` | [attribute_map.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/attribute_map.hpp) | 按 ExprId 查找，惰性 getOrElse，后值覆盖的 add/concat；updated/removed 回到普通结构键语义，与 add/concat 区分 |
| `ExpressionSet.scala` | [expression_set.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/expression_set.hpp)、[实现](../../modules/query/catalyst/src/expressions/expression_set.cpp) | deterministic canonical base + 原始表达式序列；非确定表达式保留重复、不可按语义移除；filter 作用于 canonical；相等/哈希只比较确定性 base |
| `sql/catalyst/.../analysis/unresolved.scala`：UnresolvedAttribute | [unresolved_attribute.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_attribute.hpp) | nameParts、未解析属性访问拒绝、结构身份；Alias 未解析时 toAttribute 产生单一 quoted name part；不引入 Spark Parser |
| `analysis/unresolved.scala`：MultiAlias / UnresolvedAlias | [unresolved_alias.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_alias.hpp)、[实现](../../modules/query/catalyst/src/analysis/unresolved_alias.cpp) | 一元命名节点；始终 unresolved、非 foldable；未解析字段访问拒绝；名称序列/可选命名函数、树改写与模式标记 |
| `sql/catalyst/.../analysis/TypeCheckResult.scala` | Expression 的 TypeCheckResult | Success / Failure / DataTypeMismatch / InvalidFormat；错误子类及参数保留，具体类型检查由语义绑定提供 |
| `sql/catalyst/.../expressions/generators.scala`：Generator | Expression 的 Generator 规划抽象 | 不 fold、非 nullable、元素结构类型及集合结果描述；Alias(Generator) 不被当作普通已解析别名，须由 Generate lowering 处理 |
| `namedExpressions.scala`：MetadataAttribute / MetadataAttributeWithLogicalName；`util/package.scala`：MetadataColumnHelper | [metadata_attribute.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/metadata_attribute.hpp)、[实现](../../modules/query/catalyst/src/expressions/metadata_attribute.cpp) | 元信息列逻辑名、修改保留标记、限定访问与普通输出解除限制；文件源/StructField 适配尚未移植 |
| `expressions/package.scala`：AttributeSeq 候选及最终解析 | [bound_attribute.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/bound_attribute.hpp)、[attribute_resolution.cpp](../../modules/query/catalyst/src/expressions/attribute_resolution.cpp) | 独立惰性 direct/qualified/3-part/4-part 索引、长限定名匹配、最长匹配优先、嵌套后缀、隐藏列过滤与重复候选裁剪；resolveCandidates、resolve、嵌套 fold 和末级 Alias |
| `sql/api/.../types/StructField.scala` 的基本字段 | [struct_field.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/struct_field.hpp) | 名称、原生类型、nullable 和 Metadata 描述；现有 PlanSchemaField 复用同一结构，不登记另一份计算类型；JSON/DDL/注释格式 API 未迁移 |
| `sql/api/.../types/Metadata.scala` | [metadata.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/metadata.hpp)、[实现](../../modules/query/catalyst/src/expressions/metadata.cpp) | 编译器列注释的类型限制、不可变快照、Builder、嵌套对象与同类型数组、继承键移除、值相等/哈希；浮点数组采用 Java Arrays 的 NaN/正负零规则 |
| `sql/api/.../util/QuotingUtils.scala`；FunctionRegistry 的 FUNC_ALIAS | NamedExpression 名称输出及 Expression prettyName | Spark 诊断名称的引用/转义和 functionAliasName 标签；这些字符串不作为 DuckDB 计算 SQL |

测试依据实际核读 `AttributeSetSuite.scala`、`ExpressionSetSuite.scala`、`ExpressionTypeCheckingSuite.scala` 中相关合同，以及 `TreeNodeSuite.scala` 的 freshCopyIfContainsStatefulExpression 用例。交换律/可逆比较的具体表达式测试只作为后续节点的来源，没有以通用容器测试冒称这些规则已移植。

<a id="in-expression-dependencies"></a>
## In / InSet：固定源码核查与待移植接口

本节是已核读源码后的实施对应。[In 描述与原生绑定](#in-native)已接入独立验证；[InSet 原始集合、一元描述与原生绑定](#in-set-native)已接入对应验证；[OptimizeIn 独立规则](catalyst-rules.md#optimize-in)已接入原分支、配置与对应验证，默认 Optimizer 安装仍待完成。这里不评价旧生产查询入口的 IN 支持。固定来源均为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。

| 源模块、位置 | 必须保留的结构/机制 | 当前结构与最小补齐 |
|---|---|---|
| `expressions/predicates.scala:447–488,603–604`：In | value、有序 list；children=value+:list；只有全部 Literal 才 inSetConvertible；nullable/foldable 按全部 children；canonical list 按 hash 排序，节点自身不去重 | [In 永久 Predicate](#in-native)已接入 TreeNode 改写、模式、Literal 与原生绑定；不建立另一套谓词描述 |
| `predicates.scala:611–685,790–809`：InSet | UnaryExpression 的 child 与独立构造字段 hset；hset 不是 children，替换 child 保留 hset；hasNull/nullable 查询原 hset；执行 set 可另做 collation/结构比较适配 | [InSet 永久节点](#in-set-native)已接入；原始常量描述集合与后端执行结构分别持有，不把原生执行 hash 表存进规划树 |
| `optimizer/expressions.scala:318–348`：OptimizeIn | IN 模式裁剪；空 list 分支优先；仅 Literal-list 经 ExpressionSet 去重；单项先转 EqualTo（仅排除 CreateNamedStruct 实例）；长度严格大于配置阈值才转 InSet，否则只在减少时重建 In | [OptimizeIn 独立规则](catalyst-rules.md#optimize-in)已接入既有 RuleExecutor 对应验证；配置使用查询快照，规则关闭时仍保留合法原生 In，节点构造函数不隐式运行改写 |
| `plans/logical/statsEstimation/FilterEstimation.scala:167–176,383–440` | In(Literal-list) 求出原值 HashSet；InSet 直接取原 hset；数值分支按 ValueInterval 过滤，String/Binary 分支直接用原集合大小 | 消费上述永久节点和已有统计辅助；不能用字符串化谓词分派，也不能拿执行集合大小代替源统计输入 |

类型检查在源 In 中先比较 list 与 value 的结构类型，再检查 ordering 资格（455–468）。本项目采用 DuckDB 类型/转换合同：绑定后的永久节点记录精确原生类型及资格，必要转换由分析/原生绑定明确生成；类型不一致不能触发 Gather。Native binding 事实需随改写校验，不能给尚未原生绑定的节点直接发布可折叠或比较安全的证明。InSet 的原始集合采用经所列源码/测试核对的原生常量描述身份，具体适配差异与未覆盖类型见[InSet 接口](#in-set-native)，不以普通 SQL 值相等替代常量身份。

**原始集合与执行集合的合同不同。** 源 InSet 对非 UTF8_BINARY string 构造 CollationAwareSet，其他非 Binary Atomic/NullType 直接用 hset，其他类型构造 interpreted-ordering TreeSet 并移除顶层 NULL。FilterEstimation 消费的是构造字段 hset；尤其 String/Binary 的 hSet.size 不等于 collation key 去重后的大小。ExpressionSet 的表达式去重、原始值集合身份和运行时 SQL 相等必须分别核定。不能据容器名称假设三者等价。

实际核读固定 DuckDB v2.0.0 SDK 源码 `planner/binder/expression/bind_operator_expression.cpp:25–78`：IN 先 TryBindComparison 推导共同类型，再 AddCastToType，并对各孩子 PushCollation。仅手工构造 BoundOperatorExpression 会绕过这段绑定。适配归既有 `duckdb/semantic` 与 `native_planning/catalyst_expression`，使用完整原生绑定树；不在 C++ 规划器实现 membership 求值或集合计算内核。

还实际核读原生 `execution/expression_executor/execute_operator.cpp:81–125` 和 `optimizer/in_clause_rewriter.cpp:63–168`：前者对所有候选做向量比较/OR，至少要求两个 children；后者可以改成比较/OR 或 Task 内 MARK join。源 In 的 eval 则可在命中后返回，空 list 当前行为直接 false（496–521），本项目已删除按左值NULL返回NULL的历史选择分支。因此非确定性/异常、空集合及复杂值不能仅凭纯常量结果认定等价；空集合必须显式降低，禁止生成只有 value 的原生 COMPARE_IN。Task 内原生 MARK join 属于 DuckDB 局部优化，不引入框架 Exchange/Stage 或全局单 Task。计算行为遵守 DuckDB，框架元信息和优化安全性须按原生实际行为验证。

已核读的测试对应：PredicateSuite 的共享 In/InSet NULL、命中优先、空集合单一语义及ANSI独立性断言（131–156），Binary 用例（315–329）及 Double NaN 矩阵（664–675）；OptimizeInSuite 的 Literal 去重/非 Literal 保持（45–65）、阈值独立计划与单项 EqualTo（195–243）；CollationExpressionSuite 的二进制/大小写/尾空格/NULL 矩阵及 Array、直接构造 Map InSet（225–264）。后者不证明源 In 分析器接受 Map，也不证明 DuckDB 已支持对应 Spark collation 名称。±0 的相邻比较测试不冒充 In/InSet 专属测试。

源 InSet interpreted eval 的 NaN 分支在 hasNull 之前返回 hasNaN（665–670），genCodeWithSet 的未命中路径则可设置 NULL（735–739）；“NaN 探针、集合无 NaN 但有 NULL”在已读 NaN 矩阵中没有断言。这是静态源路径差异，未运行 JVM 复现，不据此新增 C++ evaluator 或声称两条源执行路径一致。

历史核查顺序为 永久 In/InSet 描述及原生常量集合身份资格 → 原生绑定/完整 Task 执行及元信息验证 → OptimizeIn 独立规则 → FilterEstimation 原消费者。前两项需覆盖空/NULL/重复、collation、NaN/±0、集合值、非确定性/异常及改写后绑定失效；后两项再验证规则开关、严格阈值和原始集合统计。In 的实际实现与验证边界见下节；其余项目不因源码核查而算作已实现或测试已运行，[Filter 主估算器](catalyst-logical-plan.md#filter-estimation)已接入，[Join CBO](catalyst-logical-plan.md#join-estimation)已接入。生产路径使用统计的条件见[成本重排](catalyst-rules.md#cost-based-join-reorder)。

<a id="in-native"></a>
## In 永久描述与原生绑定

[In/NativeInBinding](../../modules/query/catalyst/include/lemo/catalyst/expressions/in.hpp)及[实现](../../modules/query/catalyst/src/expressions/in.cpp)对应上述固定 predicates.scala 的 In。保留 value、有序 list、重复项、IN 模式、Literal-only inSetConvertible（空列表为真）、nullable 的 children.exists、规范化列表按 hash 稳定排序、重建/诊断；空列表语义统一为FALSE，无历史配置快照。In 本身不去重、不转换为 InSet，不创建分布要求或 Task。

采用既有比较节点的原生资格接缝：未绑定时 unresolved、非 deterministic/foldable 且 throwable；NativeInBinding 只持有精确 input_type、list_size及原生 consistent/volatile/can_throw 事实。类型（含 collation）、列表长度不匹配则绑定失效；同类型孩子替换继续从孩子传播属性。foldable 还要求所有孩子 foldable 且整体 deterministic；不把源 Scala 默认确定性当作原生函数事实。类型检查先报告 DATA_DIFF_TYPES，再检查原生绑定；不自行插入隐式转换。nullable 保留源的保守声明，当前空列表输出 false 也不会擅自改写该声明。

[CatalystExpressionCompiler::bind_in/compile](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)用同类型 BoundReference 探针绑定，**不执行实际孩子**，编译时重新核对原生事实。[bind_native_in](../../modules/engine/duckdb/src/semantic.cpp)在既有语义库内通过 ExpressionBinder 的 ResolveOperatorType 使用固定原生 IN 绑定流程；protected 方法由窄适配子类公开，不复制共同类型、CAST 或 collation 实现。非空输入返回原生 COMPARE_IN；空列表返回原生false，不构造历史IsNull(value) CASE。实际孩子仍先编译以验证描述/环境，但当前空列表不会在运行时执行它。全部比较、集合值处理、错误和函数副作用均由 DuckDB 执行。 这些事实不替代完整 BindingEnvironment：固定 `planner/collation_binding.cpp:25–37` 对无显式 collation 的 VARCHAR 会读取当前 default_collation，当前事实比较不能证明会识别该设置漂移。本阶段验证以同一原生环境及固定查询设置为前提，默认配置变化、函数目录/会话环境冻结及跨实例计划验收仍归未完成的分析/绑定生命周期。

[独立验证](../../modules/engine/duckdb/tests/in_test.cpp)覆盖节点形状/复制/模式/规范化保留重复项、Literal 与 foldable 的区别、未绑定和过期绑定拒绝、类型与 collation 变化、空集合FALSE及NOT IN为TRUE、NULL 三值/NULL 类型、Double/Float NaN/±0、嵌入 NUL 的 BLOB、含 NULL 的 LIST、STRUCT、38 位 DECIMAL，以及同名不同 ExprId 的真实向量输入与 nocase。真实 nextval 验证原生适配层绑定不执行、空列表跳过 value、非空 IN 的 DuckDB 向量求值会执行后续 RHS；此夹具从原生 Binder 取得 StatementProperties，并按固定 `client_context.cpp:413–427` 的机制对私有内存数据库应用修改属性，不能据此声称生产 Task 已承接这些属性。现有 unary callable 提供者不支持 nextval 所需的常量敏感绑定，序列用例没有绕过这一限制来冒充永久函数节点已支持它；永久 In 节点的非确定性/异常传播由实际原生 error 函数验证，非法原生 Cast 验证 throwable 和共享 ConstantEvaluation 的执行错误分类。该行为不宣称等价 Spark interpreted eval 的短路顺序。

[完整 Task 夹具](../../modules/engine/duckdb/tests/spark_unary_test.cpp)将长列表 In 放入永久 ProjectExec→FilterExec，通过 compile_native_task_region 构造连续原生树后交 DuckDB 优化执行，校验完整结果、重复/NULL 和一次输入构造。夹具不启动分布式任务，不证明生产 adapter/默认 Analyzer/Optimizer、真实 Shuffle、Stage 或恢复已经完成。[InSet](#in-set-native)已独立接入；[OptimizeIn](catalyst-rules.md#optimize-in)已独立接入，[FilterEstimation 主消费者](catalyst-logical-plan.md#filter-estimation)已接入；复杂 collation/任意 UDF 与全部原生类型没有通用认证。

<a id="in-set-native"></a>
## InSet：原始集合、一元描述与原生执行

[InSet/LiteralValueSet](../../modules/query/catalyst/include/lemo/catalyst/expressions/in_set.hpp)及[实现](../../modules/query/catalyst/src/expressions/in_set.cpp)对应固定 `predicates.scala:611–685,780–809`。InSet 只有 child 一个树孩子，hset 是独立的不可变构造字段；替换 child、clone 和默认 canonicalization 保留该集合。nullable=child.nullable 或原始集合含顶层 NULL；嵌套 NULL 不冒充顶层 NULL。保留 INSET 模式、排序后的完整 SQL/诊断、截断时不排序且报告剩余数量，以及 unresolved child 的特殊显示。空集合统一为FALSE，不保存历史模式。

LiteralValueSet 是原生常量**描述**集合，没有逐行 membership 求值方法。私有集合按 DuckDB BoundConstantExpression::Equals/Hash 整对建立身份，并额外使用 EqualsIncludingCollation 保护精确类型；共享后备存储为 const，集合对象禁用赋值，复制/移动均保留不可变后备，不能通过外部 mutable alias 移走节点中的元素。集合结构相等与 hash 不依赖插入/遍历顺序；不使用 unordered_set::operator== 的 Value 比较，也不把 hash 相同当作值相同。

实际核读固定 DuckDB v2.0.0 `planner/expression/bound_constant_expression.cpp:33–55`、`common/types/value.cpp:1713–1724`、`common/value_operations/comparison_operations.cpp:79–87,118–190,229–240`，以及 `common/types/hash.cpp:32–57,116–150`。普通常量的 NaN payload 归为同一 NaN，±0 归为同一零，BLOB 按完整内容与长度，嵌套 NULL 使用原生结构身份；**不是逐字节身份**。包含 VARIANT 的类型改用 native vector 的底层表示比较，保留如 TINYINT 与 INTEGER payload 的常量差别。Value::NotDistinctFrom 对 VARIANT 可按意义相等，且可以对不同类型强制求共同类型，因此不能拿它与常量哈希混搭。原生 LogicalType/BoundConstant 相等自身会忽略 string collation（`logical_type_info.cpp:163–165`），外层精确类型守卫不可删除。

这是已确定的 DuckDB 类型边界适配：不复刻 Scala Set[Any] 对 JVM 对象表示/对象身份的全部行为，原生 BLOB/集合采用内容描述身份；NULL 保留显式原生类型。原始集合不应用 SQL collation 去重，nocase 的 `A` 与 `a` 仍是两份原值，运行时可以匹配同一探针。[FilterEstimation](catalyst-logical-plan.md#filter-estimation)消费该 raw hset，而非原生运行时 hash/MARK join 的键集。当前没有声称所有扩展 alias、任意嵌套类型或全部原生类型的身份已经认证。

[CatalystExpressionCompiler::bind_in_set/compile](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)复用 NativeInBinding 及 bind_native_in。元信息用同类型 BoundReference 替代用户 child，不执行 child，静态候选则保留真实 BoundConstantExpression；固定 `bind_comparison_expression.cpp:143–155` 会将部分字符串/整数常量识别成 literal 专用类型，不能把所有候选都换成引用探针来宣称它们路径相同。精确原生类型、集合大小及原生一致性/异常事实参与匹配。实际编译时再次从原始 Value 构造 BoundConstantExpression，与编译后的 child 一起交原生 IN binder 准备 collation；不将表达式孩子扩成常量列表，不回写 hset。空集合IN为FALSE、NOT IN为TRUE，使用原生Boolean常量。运行时向量比较、复杂值、NULL/NaN、局部 IN 重写及 hash/MARK join 由 DuckDB 决定，不移植 Spark 的 JVM eval/codegen/switch 内核，不引入 Gather 或算子间导出/导入。

[独立验证](../../modules/engine/duckdb/tests/in_set_test.cpp)覆盖原始集合顺序无关、NaN/±0/NULL、精确类型/collation 与真实 DECIMAL 类型参数哈希碰撞、BLOB 内嵌 NUL、嵌套 NULL、标量/嵌套 VARIANT 表示差异、不可变别名/移动，及 unary/pattern/references、复制/孩子改写、实际改变 child 的 canonicalization、过期绑定、unresolved/截断诊断。真实原生执行覆盖空集合单一语义及ANSI独立性、NULL 三值、Double/Float NaN、signed zero、BLOB/LIST/STRUCT/38位 DECIMAL、10种整数类型极值的常量专用绑定、nocase 混合批次、volatile/error probe 与共享常量错误边界；原始集合大小/hash 在绑定和执行后保持。不能把这些测试外推为所有 collation、UDF 或类型全集证明。

[完整 Task 夹具](../../modules/engine/duckdb/tests/spark_unary_test.cpp)再将长 InSet 放入永久 ProjectExec→FilterExec，经单棵原生 Task 树执行，检查精确结果袋、一次输入构造及 raw hset 保留；没有启动真实分布式 Task。[ConstantFolding 组合验证](../../modules/engine/duckdb/tests/constant_folding_test.cpp)另经真实规则/evaluator 检查 TRUE/NULL 折叠、开关关闭后描述仍合法、输入依赖保持、普通错误上抛及条件分支延迟失败标签。这些组合测试未覆盖默认 collation 或目录变化后的完整绑定环境、StatementProperties、生产查询的分析与优化、Stage、AQE 或恢复。原生 hash fixture 的源码核对与独立审阅不等于运行上游 JVM/DuckDB 测试套件。

## DuckDB 与 C++ 适配

`lemo_catalyst` 依赖 Threads 与 `lemo_planning_heap`，后者提供统一 owner/collector 宿主；`lemo_catalyst_expressions` 公开依赖 `lemo_catalyst` 及 `lemo_duckdb_types`，实际模块归属见[模块参考](modules.md)。表达式直接使用固定 DuckDB 的 LogicalType，不建立 Spark DataType 的另一份计算类型权威。Metadata 是编译器列注释，不是 SQL Value，也不用于数据行传输。

Expression 没有 C++ eval、InternalRow 或 Java codegen。计算、常量折叠的实际求值、函数/UDF 属性、转换、聚合状态和 spill 由 DuckDB 语义桥接/Task backend 提供。独立 [DuckDB 语义服务](planning-kernel.md#自有-lp-的局部语义绑定基础)已从原型库拆出，首批[永久表达式原生编译](planning-kernel.md#永久表达式的局部原生编译)已接通；[标量函数](#native-callable)、[Cast](#bound-cast-admission)和[聚合](#native-aggregate-functions)分别保存原生定义或绑定事实。判断具体表达式的稳定性和异常行为须核对这些事实。Generator 的 LIST(元素 STRUCT) 是 DuckDB 类型表达，行生成及 terminate 也交给完整 Task。

Scala trait 组合以 C++ 单继承、显式 children/copy 方法表达。NamedExpression 与 Attribute/Alias 的职责仍分开；不会为了复用 shape 类而丢失命名身份。ExprId 的 JVM UUID 改为本进程随机 UUID；跨实例还原必须保留传入的完整 UUID 和编号，不能仅保存编号。其哈希及其他结构哈希仅用于进程内容器，不要求和 JVM 数字相同，不承担 wire 或计划身份。

canonicalized 的规划结果以 `Member<const Expression>` 缓存，包含返回自身时的真实自引用；由统一 collector 追踪该环，不复制或弱化原节点以规避环。普通 references 缓存通过 `AttributeSetStored` 保存可追踪字段，读取时恢复当前 owner 帧的局部门面；Attribute 的覆盖直接返回自身集合。局部 Borrow 不成为持久缓存字段，具体寿命约束见[规划图合同](spark-aqe.md#planning-graph-api-proposal)。stateful fresh-copy 按引用变化判断后代，必要时绕过结构相等重建，保留 Origin 和 tags；DuckDB 内部执行状态不放进规划节点。

AttributeMap 的普通结构键 updated/removed 返回显式键值项序列，调用者能区分它们与按 ExprId 的 AttributeMap。toSeq 的名称排序使用 C++ UTF-8 字节序；仍保证同一输入的确定顺序，不承诺与 JVM UTF-16 在全部 Unicode 名称上的排序相同。Spark 风格 sql/quotedName 是诊断描述，后端按身份和原生计划构造计算，不重新解析这些展示文本。

## 表达式错误上下文

已核读固定 Expression.scala 的完整 SupportQueryContext，结合其子节点 GetArrayItem 的条件上下文初始化及 TreeNode 的标签复制/改写源码核对。SupportQueryContext 保持 queryContext 与普通标签分别处理：其他节点也支持上下文时直接复制其快照，包括 None；其他节点不支持时保留当前上下文。然后执行原普通标签规则，目标已有标签时仍不合并普通标签。上下文不参与表达式结构相等/哈希。

C++ 以运行时接口加模板组合保留单个 Expression，具体节点在构造参数初始化后调用 `initialize_query_context`，避免基类构造器调用尚未可用的派生虚方法。getContextOrNull 用可空 shared_ptr 保持不可变 QueryContext 生命周期。TreeNode.copy_tags_from 是虚覆盖点，由通用树/Expression 基类调用也不能绕过上下文复制；重建节点的 Origin 与保留的错误上下文互不覆盖。源 Origin 丢失时仍能复制已有错误上下文，这是复制合同，不是已完成 Worker 序列化或远端错误交付的证明。

[expression_context_test.cpp](../../modules/query/catalyst/tests/expression_context_test.cpp) 经 `catalyst_expression_context` 使用测试表达式验证生产 trait：初始化开关、普通标签已有时仍复制上下文、None 清除、非支持者不清除、基类调用、withNewChildren/clone/transform、缺失 Origin 重建及作用域恢复。GetArrayItem 描述已使用该 trait 并验证严格模式及改写后的上下文保留；getContextOrNullCode/JVM 引用对象生成不移植，本地/远端执行异常与 QueryContext 的接线仍待具体节点/Task backend 完成。

## String2StringExpression 与 Empty2Null

实际核读固定 stringExpressions.scala 的 String2StringExpression / Empty2Null，以及其在 AliasAwareOutputExpression 中的排序剥离用途；V1WriteCommandSuite 的空串/NULL 分区场景作为来源语义证据读取，没有迁移文件写入流程。C++ [string_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/string_expressions.hpp)保留 unary 形状、ImplicitCastInputTypes、VARCHAR（含 collation）输入要求、child 原生类型、nullable=true、复制与子表达式属性；不在 C++ 定义 convert/eval/codegen。String2StringExpression 不会擅自把 nullIntolerant 改成 true，Upper/Lower 已补永久描述及 native 定义，见[下节](#upper-lower)。其他文本函数按各自入口登记，例如 [TRIM](planning-kernel.md#trim-binding-contract) 和 [CONCAT_WS](planning-kernel.md#bound-concat-ws)。

局部编译使用固定 DuckDB invoke/lambda 计算输入一次，原生 strlen 读字节长度，再由原生 CASE 返回同类型 NULL 或输入引用。核读固定 v2.0.0 src/function/scalar/string/length.cpp 的 StrLenOperator/StrlenFun：strlen 返回原字符串字节数，返回类型 BIGINT；复用此前核读的 invoke 求值/槽位合同。没有 native 值导出、规划器字符串计算或普通表达式物化。`catalyst_project` 验证空串/中文/NULL/错类型、单次求值；排序剥离的适用性仍须独立证明，见[Project 适配](catalyst-logical-plan.md#project-alias-ordering)，不能从能够计算 Empty2Null 推导可无条件保留排序。

## BinaryOperator 与比较表达式

实际核读固定 Spark 4.0.1 Expression.scala 的 BinaryOperator、predicates.scala 的 BinaryComparison / EqualTo / EqualNullSafe / LessThan / LessThanOrEqual / GreaterThan / GreaterThanOrEqual / Not，及 PredicateSuite 的比较方向、Boolean 三值表、NULL/NaN/集合场景和 CanonicalizeSuite 的比较子树规范化。BinaryOperator 保留 ExpectsInputTypes 家族、paired inputTypes、symbol/sqlOperator，以及先 sameType 再 acceptsType 的错误顺序（BINARY_OP_DIFF_TYPES / BINARY_OP_WRONG_TYPE）；不因两边类型不一致而自行转换或单任务执行。类型相同采用 DuckDB 精确 LogicalType（含 collation），不复制 Spark 的 struct 字段名忽略或类型提升规则。

[BinaryComparison](../../modules/query/catalyst/include/lemo/catalyst/expressions/binary_comparison.hpp) 的六个具体节点共享 Boolean 类型和 BINARY_COMPARISON pattern；普通比较传播 nullable，NULL-safe 比较固定非 nullable。规范化先处理孩子，再仅在左 hash 大于右 hash 时交换；大小比较同时反转方向（< ↔ >、<= ↔ >=），等值比较保留种类；hash 相等时保持原顺序，不增加 tie-break。进程内 hash 不承诺与 JVM 数字一致。复制保留原生类型级事实；孩子类型或 collation 变化后旧事实失效。

原生事实未知时节点保持未解析。适配器 `bind_comparison` 使用同类型槽位 probe，分别对等值家族（普通及 NULL-safe）或大小比较家族（四个方向）冻结保守的 consistent/volatile/can_throw/NULL 传播事实。`NativeComparisonBinding` 标识家族，防止等值事实跨家族复用；家族内共享事实使源码规范化反转和补关系可以保留绑定。既有 `bind_equality` 仅接受真实等值节点并调用同一入口。编译真实孩子前在消费上下文重证事实，probe 不求值真实孩子，包括会抛错的常量转换。

[比较](../../modules/query/catalyst/src/expressions/binary_comparison.cpp)与[二元算术](../../modules/query/catalyst/src/expressions/arithmetic.cpp)的 `binding_matches_input()` 只在[QueryExecution](../../modules/query/execution/src/query_execution.cpp)的单次分析或单次逻辑优化调用中复用同一不可变实例的成功匹配。比较检查孩子解析状态、绑定家族以及含排序规则的输入类型。算术检查见[二元算术的原生签名](#binaryarithmetic--add--subtract--multiply)。检查返回 false 或抛错时不会写入成功标记，后续可重试。标记不保存计算结果，不改变确定性、可折叠性或异常传播。改写、克隆或重绑产生的新节点独立检查，不继承原节点标记。该标记不参与语义比较、哈希和序列化。[绑定校验用例](../../modules/engine/duckdb/tests/comparison_test.cpp)覆盖失败、抛错、重试、重复读取、更换输入与绑定、嵌套调用和退出。

[BinaryBindingCheckScope](../../modules/query/catalyst/include/lemo/catalyst/expressions/binary_operator.hpp) 依赖规划堆的固定单一 owner 线程。每次进入分配新的线程内序号，嵌套返回或异常退出时恢复外层序号。节点只记最近成功的序号，内层覆盖后外层重新校验。作用域外和序号耗尽时始终重查，共享堆上的后续请求也不能命中先前的序号。

独立语义库 `bind_native_comparison` 沿固定 DuckDB v2.0.0 [bind_comparison_expression.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/binder/expression/bind_comparison_expression.cpp) 的类型校验和 PushCollation 路径，调用 [comparison.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/comparison/comparison.cpp) 的 BoundComparisonExpression.Create；NULL-safe 对应 IS NOT DISTINCT FROM，四个大小关系对应原生比较函数。当前要求显式完成两边定型，[分析期字符串提升](catalyst-rules.md#native-read-type-coercion)仍需满足原生类型条件；绑定失败、类型不相容或事实变化明确拒绝，不回退整体 Planner 或 Gather。类型级绑定不等于所有原生类型、扩展和 UDF 都已取得执行证明。

[Not](../../modules/query/catalyst/include/lemo/catalyst/expressions/boolean_expressions.hpp) 保留 Predicate / UnaryExpression / ImplicitCastInputTypes 家族、Boolean 要求、NOT pattern、子表达式 NULL 性与 nullIntolerant。它只声明转换要求，不自行转换。规范化按源码对四种大小关系取补关系，Not(EqualTo) 与双重 Not 保留原形，优化规则责任不挪到节点。执行构造 DuckDB BoundOperatorExpression(OPERATOR_NOT)，核读原生 execute_operator.cpp 的 VectorOperations.Not 路径；不复制 JVM 的值计算。

**可执行比较与可作约束替换分开。** 原生 `nocase` 下 'A' = 'a'，但 encode('A') != encode('a')；浮点 +0 = -0，但 signbit 可区分。不能凭“比较相等”无条件把任意表达式里的值互换。当前仅为等值比较中原生 IsIntegral 且无类型 alias 的域提供 substitution_safe 证明；大小比较从不提供该证明。其他域的替换能力等待后端语义证明，不因此退为单 task。跨环境/目录/UDF 身份仍归完整 BindingEnvironment，不把布尔事实核对当作该合同已完成。

[catalyst_constraints](../../modules/engine/duckdb/tests/constraints_test.cpp) 覆盖既有等值/NULL-safe 与约束推导边界；[catalyst_comparison](../../modules/engine/duckdb/tests/comparison_test.cpp) 对 INTEGER、BOOLEAN、VARCHAR、DOUBLE NaN/正负零、DECIMAL、DATE、LIST、STRUCT、MAP 的原生批次分别对照 SQL oracle，验证四方向、Not 及规范化前后结果、NULL、nocase、家族隔离、类型变化、clone/hash、严格 hash tie、Not 三值逻辑及 type-only probe 不执行错误常量。固定 DuckDB [test_comparison.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/function/operator/test_comparison.test) 为原生基础比较/NULL 的来源依据；完整隐式转换、全部原生类型/扩展与 Spark JVM suite 未运行。约束组成见[LogicalPlan 约束](catalyst-logical-plan.md#query-plan-constraints)。

## 原生 Cast 描述与分析绑定

实际核读固定 Spark Cast.scala 的节点字段、复制、模式、SupportQueryContext、resolved、canonicalized、nullable 及相邻计算代码，并读取 CastSuiteBase 的 NULL/数值/字符串/结构/集合转换，TryCastSuite 全文（尤其 TRY_CAST 不捕获 child 异常），以及 ANSI on/off suite 的模式入口。这里只移植规划节点职责和必要后端适配，不复制 Spark Cast 的值转换内核、类型提升表、JVM 时区实现或 LEGACY 转换行为。

[Cast 描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/cast.hpp)与[实现](../../modules/query/catalyst/src/expressions/cast.cpp)保留 unary child、target type、模式、CAST pattern、结构身份、复制/规范化与错误上下文；模式为 DuckDB 原生 CAST / TRY_CAST。查询级 SQLConf 控制分析规则的选择，节点自身保留 Native 或 Try 模式，不另立全局设置。Spark 节点级 timeZoneId 不迁成第二个时区计算域；实际转换依赖原生会话，完整 BindingEnvironment 及其时区/扩展身份仍待接线，当前证据仅限同一原生环境。

节点构造时可以只描述目标，但在取得原生事实前保持未解析，foldable/deterministic 保守为 false、throwable 保守为 true。`CatalystExpressionCompiler.bind_cast` 用原生 BoundReference 代替真实孩子进行类型级绑定，不计算真实常量或调用全局关系 Planner；得到输入/目标/mode、consistent/volatile/can_throw 和 PropagatesNullValues 的不可变事实后构造新节点。另有实际 no-op 的 identity 和默认内置 numeric 范围的 safe_numeric_widening 事实，参与身份/hash，供 [SimplifyCasts](catalyst-rules.md#simplify-casts) 消费；它们不把通用 Cast.nullable 改成精确推导。无函数指针、bind data 或连接状态放入规划树。事实与当前孩子类型（包括 collation）、目标、mode 必须一致；重写改变孩子类型后旧事实失效，须重新绑定。绑定前后结构相等可区分，避免 TreeNode 的相等复用丢掉分析进展；clone/withNewChildren 和普通 canonicalization 保留相应身份。

这些事实说明原生类型级绑定产生定义，不证明转换对全部值成功。核读固定 DuckDB v2.0.0 的 [bound_cast_expression.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/expression/bound_cast_expression.cpp)、[scalar/operator/cast.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/operator/cast.cpp)、[cast_function_set.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/cast/cast_function_set.cpp) 与测试 [test_try_cast.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/cast/test_try_cast.test) / [array_try_cast.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/types/nested/array/array_try_cast.test)：未实现类型对也可能形成原生 NullCast，NULL 输入成立但非 NULL 输入失败；定长数组长度错误、坏字符串及溢出由原生处理。TRY_CAST 不抑制 child 的错误，嵌套 TRY 转换可返回带 NULL 元素/字段的集合，不从 Spark 的 containsNull 表推导另一套拒绝规则。

编译前在消费上下文重新绑定并核对类型级事实，然后对真实孩子构造完整原生转换。foldable/deterministic/throwable 结合孩子及原生事实；null_intolerant 使用原生 PropagatesNullValues，不能照抄 Spark Cast 对所有目标的 true：原生 UNION 目标需要特殊 NULL/tag 处理。nullable 暂保守 true，不把 CanThrow=false 当作 NOT NULL 证明。普通 CAST 保留 QueryContext，TRY 不主动捕获严格错误上下文；本地/远端错误与 PG 交付尚未接通。

[catalyst_cast](../../modules/engine/duckdb/tests/cast_test.cpp) 验证未绑定/绑定/重绑定、坏常量不提前求值、事实改变与拒绝、模式/clone/hash/canonical identity、查询上下文保留；以真实 SQL oracle 比较原生 scalar、decimal、日期/时间、无符号溢出、NaN、LIST/定长及嵌套 ARRAY、STRUCT/MAP/UNION 和 NULL 的类型、结果与失败。正式 If 中的 Cast 按行短路、选择向量顺序以及 TRY 包裹失败 child 的拒绝均由真实原生批次验证。这不是全部 Spark CastSuite 结果兼容、全环境/UDF 身份、Analyzer coercion 或完整 Task 验收。

Cast 现可额外保存不可变 `target_annotations`，对应 Spark Cast 的 dataType 参数内携带的 StructField 描述，而计算类型仍只有原生 LogicalType。附件在构造时按目标原生形状校验；不从输入字段自动继承。未知与显式目标注释区分，参与完整相等/hash/canonical identity；原生绑定/复制保留它，孩子类型变化使 source binding 失效但不改变声明的目标 Schema。metadata 及逻辑空字段名经 GetStructField 可继续读取。该接口只承接调用方已核验的目标字段事实，不把原生类型字符串当作嵌套 NOT NULL 证明；复杂类型共同 Schema 的注释合并与转换可空性推导仍待后续规则接入。

实际补读固定 Cast.scala 的 child/dataType 参数及 CastSuiteBase 的 struct/同结构改名主题；`catalyst_cast` 增加已声明/未知目标区别、错误附件拒绝、原生 STRUCT/TUPLE 转换、逻辑空名及输入改写后重绑。没有运行上游 JVM suite，也不声明任意目标注释已由引擎自动推导。

<a id="bound-cast-admission"></a>
### PG 绑定目标与分析后的 Cast 交接（源码已写入，未运行）

[绑定块适配](planning-kernel.md#bound-query-block-ingress)按集合输出位置和 PG 给出的目标类型构造 Cast。[标量入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)也会在对齐 CASE 或 COALESCE 的结果时插入 Cast。两条路径都通过 CatalystExpressionCompiler.bind_cast 取得类型级绑定。

[分析期读检查](../../modules/query/native_planning/src/catalyst_ingress/catalyst_read_checks.cpp)先检查 binding_matches_input()，再用当前连接重绑并比较完整 NativeCastBinding。普通表达式在可见输入作用域编译。含规划子查询或聚合调用的转换须先核对实际子节点，不能在聚合提取或子查询处理之前直接编译整个表达式。后续优化器与原生 Project 仍按各自输入复核。可选的 SimplifyCasts 关闭时，同样要求实际转换合法。

`bind_cast` 的探针是 BoundReference，不求值真实孩子。已有字段身份/作用域递归检查仍执行，未绑定、当前源类型/目标/mode 不匹配或消费连接产生不同事实都直接失败，不通过改写或吞错把它们放行；相同类型的 ExprId/别名改写可保留原事实，类型变化必须由产生新表达式的原适配器/规则显式绑定。本包不新增全局重绑阶段，不装配名称/星号/View 解析，也不调用旧全局 Planner。

本包实际核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Cast.scala::checkInputDataTypes/resolved/canonicalized`、`CheckAnalysis.scala` 的表达式类型失败分支及 `CastSuiteBase.scala` 的 null cast/cast from int；保留节点事实及分析检查职责，转换资格/计算仍适配 DuckDB。另核读当前固定 DuckDB 2.0.0 源码 `planner/expression/bound_cast_expression.cpp::AddCastToTypeInternal/AddCastToType` 的上下文 cast 注册表选择，以及本项目 `bind_native_cast`/`bind_cast`/compile 消费者和已有 `modules/engine/duckdb/tests/cast_test.cpp` 的过期绑定、坏常量与 TRY 场景。未执行、增加或修改测试，未编译或独立 review；完整环境/扩展身份与真实 PG/多 Worker 转换行为仍未验收。

## NULL 检查谓词描述

实际核读固定 predicates.scala 的 Predicate trait、nullExpressions.scala 的 IsNull/IsNotNull 定义及 NullExpressionsSuite 的 `testAllTypes` 和 `isnull and isnotnull` 测试。只迁移这两个节点及 trait 的规划描述，不把文件内其他表达式算作已移植。

Predicate 使用 C++ 模板 mixin 组合已有 Expression 形状，提供 DuckDB BOOLEAN，保证每个节点只有一个 Expression 子对象；这对应 Scala `extends UnaryExpression with Predicate` 的叠加，不为节点增加另一份 children/身份。IsNull/IsNotNull 仍是独立类型，保留一元 child、非 nullable、NULL_CHECK 模式、括号 SQL 诊断与 withNewChild 复制合同。data_type 和 nullable 无需访问尚未解析的孩子，resolved 则仍由 child 绑定状态决定。

这两个节点并非 null-intolerant：输入 NULL 正是它们处理的情况，不能因输出非 NULL 就推断输入非 NULL。foldable、deterministic、throwable 和 references 按原 UnaryExpression/Expression 合同传播，canonicalized 继续使用子表达式的身份；不在规划器手写 truth-value 计算、InternalRow 或 JVM codegen。后续原生绑定/Task backend 必须构造 DuckDB 的 NULL 检查表达式，不能靠重新解析诊断 SQL 执行。

[null_predicates_test.cpp](../../modules/query/catalyst/tests/null_predicates_test.cpp) 经 runner `catalyst_null_predicates` 验证 12 种 DuckDB 类型及可空/非空属性、未解析孩子、NULL_CHECK、引用、属性传播、语义/结构相等、子替换和 arity、clone 与诊断。测试的 Probe 仅提供属性事实，不进行值计算。该描述测试不运行上游 JVM 求值或 Task backend；首批 DuckDB 原生批次执行另见[编译接缝](planning-kernel.md#永久表达式的局部原生编译)。规划约束与优化消费者见[计划约束](catalyst-logical-plan.md#query-plan-constraints)和 [NullPropagation](catalyst-rules.md#null-propagation)。

## 条件表达式与 Coalesce

已核读固定 Expression.scala 的 ConditionalExpression、ComplexTypeMergingExpression，nullExpressions.scala 的 Coalesce 完整定义，以及 NullExpressionsSuite 的 coalesce 和 all-types 测试。ConditionalExpression 是可统一识别的 Expression 基类；ComplexTypeMergingExpression 用模板组合该基类，保持单一 Expression 子对象。

ConditionalExpression 的 foldable 最终由所有孩子决定；即使 Coalesce 的首项为非 NULL 常量，也不能据此跳过后续非 foldable 孩子的属性。Coalesce 只保证第一项必执行，多于一项时全部孩子构成一个有序 branch group；替换必执行输入只改前缀、保留其余孩子。nullable 为所有孩子 nullable 的合取，不是 null-intolerant。空节点可先构造，但参数检查与类型访问会拒绝；同类型失败返回 DATA_DIFF_TYPES，不自行猜测共同类型。

<a id="conditional-result-binding"></a>
### CASE 与 COALESCE 的结果定型

ComplexTypeMergingExpression 惰性读取输入和结果类型。直接构造的 Coalesce 需要输入已具有相同的 DuckDB LogicalType（含 collation），异型孩子不能直接通过节点检查。Spark 的嵌套 containsNull 信息由规划侧注释承载。

[NativeQuery 标量入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)先构造节点。初次类型检查失败时，按表达式选择共同类型。

| 输入 | 要求与转换范围 |
|---|---|
| CASE | 条件必须是 BOOLEAN。find_native_conditional_common_type 只合并各分支的结果值及 ELSE，保留条件和求值顺序。 |
| COALESCE | 至少一个参数。find_native_function_argument_common_type 根据函数和全部参数确定结果类型。 |

align_scalar_results 保留已匹配目标类型及注释的孩子，对其他孩子创建并绑定 Cast。找不到共同类型或重建后类型检查仍失败时拒绝。这里的定型发生在入口，独立的 [CaseWhenCoercion / IfCoercion](catalyst-rules.md#conditional-type-coercion) 有自己的服务要求。完整 Spark 错误格式及 PG 映射仍需单独核对。

[conditional_test.cpp](../../modules/query/catalyst/tests/conditional_test.cpp) 经 `catalyst_conditional` 验证分支/必执行输入、属性、类型拒绝、顺序和树复制。真实求值由原生 OPERATOR_COALESCE 承担，按[固定 DuckDB execute_operator.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/expression_executor/execute_operator.cpp) 仅将仍为 NULL 的行交给后续孩子；该源码已核读。`catalyst_duckdb` 验证混合 NULL/VARCHAR 批次、常量短路，以及混合批次中未选中行的失败 CAST 不执行、选中后报错。该夹具注入的 CAST 探针用于验证短路和异常时机。正式节点另见[原生 Cast](#bound-cast-admission)。该测试未运行 JVM 或 codegen。

## If 与 CaseWhen

已核读固定 `conditionalExpressions.scala` 的 If、CaseWhen、createFromParser 和 CaseKeyWhen 定义，以及 `ConditionalExpressionSuite.scala` 的 If/CaseWhen、嵌套类型、错误与语义相等、SPARK-49396 NULL 性场景。当前移植 If / CaseWhen、平铺输入工厂和 [CaseKeyWhen](../../modules/query/catalyst/include/lemo/catalyst/expressions/conditional_expressions.hpp) 的有序成对/奇数尾 else 组成；EqualTo 通过原生工厂补齐绑定并检查输入身份，空列表按源保留为空 CaseWhen 描述，不在此工厂强制定型。函数注册入口与 JVM eval/codegen 未迁移。`create_from_parser` 只是按上游格式配对输入的工厂，不接入 Spark Parser。

If 按 predicate/trueValue/falseValue 保留三元形状，只有 predicate 必执行，两个值组成一个分支组。结果类型只合并值侧，nullable 不取条件的 NULL 性；条件须是 DuckDB BOOLEAN，失败优先于值类型检查。If 的 shape 组合继承既有 Expression 树族指针，不形成第二个 TreeNode 家族。类型合并缓存仍由 ComplexTypeMergingExpression 统一提供，具体节点仅指定哪些输入参与合并。

CaseWhen 保留有序 condition/value 对及可选 ELSE，普通孩子按条件、值交错展开后接 ELSE。只有第一项孩子必执行；多分支条件形成一个组，只有显式 ELSE 存在时全部值和 ELSE 才形成值组，两个组保留为空的情况。NULL 性检查只到第一个字面量 TRUE 的值为止，保留此前可空值；没有 TRUE 时纳入 ELSE，缺省 ELSE 可空。这不等于跳过后续孩子的类型检查或 foldable 属性。值类型错误优先于条件错误，条件错误保留第几个分支信息。普通树复制保持 arity，内部平铺重建按上游奇偶合同处理 ELSE，不改变分支顺序或引用身份。

If 和 CaseWhen 节点都要求值分支已经对齐类型，CASE 的入口转换见[结果定型](#conditional-result-binding)，错误字符串继续使用本模块的 DuckDB 类型诊断适配。所有值计算、NULL 条件视为未匹配、首个匹配值及分支异常由原生 BoundCaseExpression 承担；缺省 ELSE 降为同类型原生 NULL 常量。实际核读固定 DuckDB v2.0.0 的 [bound_case_expression.hpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/planner/expression/bound_case_expression.hpp) 与 [execute_case.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/expression_executor/execute_case.cpp)：按选择向量对仍未匹配的行评估条件，再只计算选中值，没有 C++ 分支求值或普通表达式间的物化。

`catalyst_conditional` 验证上述描述、改写、诊断、模式和语义相等；`catalyst_duckdb` 验证 12 种标量/列表/结构体/map 的 TRUE/FALSE/NULL 选择、原生混合批次首匹配、选中 NULL 不继续、缺省 ELSE、同类型拒绝，以及未选中条件/值的失败 CAST 跳过和选中时报错。该批用 CAST 探针验证条件求值，未运行 JVM 套件、PG 或完整 Task，也未验证 EquivalentExpressions 和 ConstantFolding 的组合。

## AliasHelper 的映射与名称保留

实际核读固定 AliasHelper.scala 全文及 CollapseProjectSuite 中顶层 metadata、输出名保留场景。当前已移植 `getAliasMap(Seq[NamedExpression])`、Project/Aggregate 重载与 `replaceAlias`、`replaceAliasButKeepName`、`trimAliases`、`trimNonTopLevelAliases`。两个 LP 重载的[实现](../../modules/query/catalyst/src/plans/logical/alias_helper.cpp)归 lemo_catalyst_plans，通用表达式库不反向引用真实 LP。后续不以“所有 Alias 都可直接删除”替代 CreateNamedStruct 的 metadata 保护或 MultiAlias 分支，也不省略 Aggregate 重载对 AggregateExpression 的排除。

别名表只收集 Alias，键为其 toAttribute 的完整 ExprId，重复身份保留最后定义；普通属性不入表，未解析别名不能凭名称虚构身份。替换顶层 Attribute 时返回匹配 Alias 的 withName，保留调用方当前输出名，同时保留定义的 exprId、qualifier、显式 metadata 和不可继承键列表。未匹配时使用原 Attribute，不按名称查找。

普通表达式的 replaceAlias 用 transformUp 将属性替换为完整 Alias，再 trimAliases；它不保留根字段显示名，也不递归重写新插入的定义。Filter 消费见[OperationHelper](catalyst-query-planner.md#operationhelperphysicaloperation-与-scanoperation)；同 ExprId 自引用及非命名谓词替换有独立反例。

其他 NamedExpression 保留根，只对其 children 做 transformUp；匹配的局部 Attribute 替换为 alias.child。新插入表达式不再次递归展开，既避免自引用 ExprId 无限递归，也保留上游的一轮替换边界；不自行做传递闭包。OuterReference 是另一种命名叶子，不能当作当前作用域 Attribute 展开。该方法不会执行 trim，也不会强行清除替换表达式已有的命名包装。

[alias_helper_test.cpp](../../modules/query/catalyst/tests/alias_helper_test.cpp) 经 `catalyst_alias_helper` 验证映射收集/重复身份、同名异身份、未解析拒绝、大小写输出名保留、qualifier/metadata/不可继承键、嵌套替换、同 ExprId 自引用、替换不传递展开和 OuterReference 隔离。这里验证生产 helper 和已有表达式；[CollapseProject 规则与原生投影组合](catalyst-rules.md#collapseproject)由其独立场景验证。

## 未解析别名节点

已核读固定 unresolved.scala 的 MultiAlias/UnresolvedAlias 完整定义、AnalysisSuite 的嵌套多别名及非生成器错误场景，并读取 ResolveAliasesSuite 的输出名生成入口和代表测试。当前移植节点描述，未移植 ResolveAliases/ExtractGenerator/CheckAnalysis，因此不能把节点构造成功当作生成器或派生列名分析已支持。

两者保持 NamedExpression 身份和一元 child；按既有 Alias 的 C++ 表达方式显式保存孩子，避免多继承产生第二个 Expression/TreeNode 子对象。即使孩子已解析，节点也始终 unresolved、非 foldable；name/exprId/dataType/nullable/qualifier/toAttribute/newInstance 均拒绝访问，使用本模块现有 logic_error 异常适配。metadata 仍为空，references 和其他基础属性从 child 传播。clone/withNewChild 是树复制，不调用被拒绝的 newInstance。

MultiAlias 保存完整 names，保留顺序、重复、空列表和嵌套形式；这些形式交给分析规则检查，构造器不提前将普通标量判作合法生成器，也不把多个输出伪装成单个 Alias。UNRESOLVED_ALIAS/MULTI_ALIAS 的模式标记保持上游。

UnresolvedAlias 的 aliasFunc 是分析期列名生成函数，与 SQL UDF/数据计算无关。C++ 以共享不可变 function 引用表达 Option，结构相等/哈希保留函数对象身份，树复制继续引用同一函数；两个独立函数实例不能因当前返回相同文本而被当作结构相等。构造、改写、clone、canonical/诊断路径不提前调用函数。JSON/asCode 仅记录 `<function>` 存在性，不承诺序列化可执行闭包或跨实例恢复它；实际分析须在生成冻结任务计划前消费命名函数。

[unresolved_alias_test.cpp](../../modules/query/catalyst/tests/unresolved_alias_test.cpp) 经 `catalyst_unresolved_alias` 覆盖未解析字段拒绝、非折叠、子替换、名称序列和嵌套、clone 与模式、命名函数惰性/身份、诊断不调用函数，以及 AliasHelper 忽略未解析输出身份和改写 MultiAlias 保留名称。未运行 Spark JVM 分析套件、PG adapter 或真实生成器执行；AliasHelper 的 MultiAlias trim 分支仍须随其余 trim 依赖一起接入。

## Literal 与 DuckDB 原生常量

已核读固定 Spark literals.scala 的 Literal 类、LiteralTreeBits、Boolean 单例，以及 LiteralExpressionSuite 中 NULL、Boolean/数值/字符串/嵌套值和 NULL 字段验证场景。Literal 保留叶子、foldable=true、nullable 取决于值、常量没有输入引用、结构复制和诊断字段；普通值为 LITERAL，非空 Boolean 另带 TRUE_OR_FALSE_LITERAL，任何 NULL 另带 NULL_LITERAL。模式集合由现有树缓存承载，不为常量新增一种树模型。

值只保存一份带类型的 DuckDB Value；LogicalType 从值读取，不接受可与值冲突的第二个类型参数。构造通过原生 IsValid 校验。实际核对固定 DuckDB 2.0.0 的 [Value 实现](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/types/value.cpp)和 [BoundConstantExpression](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/expression/bound_constant_expression.cpp)：常量结构相等/哈希委托后者，不能仅用 SQL 值相等代替可替换的常量表示。尤其 VARIANT 及含 VARIANT 的嵌套值，其内部整数类型可被查询区分，必须保留；这也是采用 DuckDB 常量语义而不另写类型规则的适配边界。

所有 SQL 值构造、类型/域校验、比较/哈希及 ToString/ToSQLString 格式化均由 DuckDB 提供。Literal 的 JSON/代码文本是诊断，保留值和类型文字，不是值传输或可执行计划编码。SQL 标签采用 DuckDB 格式，不承诺 Spark 的类型后缀和 JVM 时间格式；后端须直接绑定原生 Value，不通过诊断 SQL 重建值。没有 C++ Literal.eval、JVM codegen 或独立行值编解码。Scala/JVM Any/create/default/converter 等入口不直接迁入；前端字面量定型和转换须由 DuckDB 语义桥接完成。

[literal_test.cpp](../../modules/query/catalyst/tests/literal_test.cpp) 经 `catalyst_literal` 验证类型化 NULL、Boolean 单例/模式、同值异类型、NaN/正负零相等与哈希、ExpressionSet、非法 decimal 域、常量与 NULL 检查的属性组合及 clone。测试用固定 DuckDB 内存实例生成 15 列标量/NULL/列表/结构体/map 常量，并覆盖 SQL 相等但内部表示不同的标量/列表 VARIANT；从本版本 QueryResult 的原生批次读取，未使用旧版 GetValue 接口。这里证明原生值与规划叶子的交接，不是 Catalyst→Task 或 PG 查询入口的运行证明；首批 backend 常量构造见[局部原生编译](planning-kernel.md#永久表达式的局部原生编译)；[ConstantFolding](catalyst-rules.md#constantfolding)另列规则及原生求值条件；结构体名称求值已由[原生 struct 绑定](#create-named-struct)独立承接。

## BoundReference 与局部槽位绑定

实际核读固定 BoundAttribute.scala 全文及 expressions/package.scala 的 AttributeSeq.indexOf/首槽缓存。没有在固定 Catalyst 测试目录定位到独立 BindReferences suite；读取 CodeGenerationSuite、CodeGeneratorWithInterpretedFallbackSuite 中 BoundReference 的代表使用，未迁移 JVM projection/codegen 或声称运行这些套件。

AttributeSeq 保持不可变属性序列，惰性索引按完整 ExprId（编号+进程 UUID）找**第一个**槽位。复制输入快照重新建立同一缓存；构造不按名称去重。名称候选、resolveCandidates 和 resolve 已按原模块迁移，见下节；嵌套抽取目前支持结构、数组结构字段、同类型 Map 键及普通数组索引，不另造第二套 schema lookup。

BindReferences 以前序 transform 仅匹配 AttributeReference，生成 ordinal、原引用 dataType、输入槽 nullable 的 BoundReference。未找到时默认报错，allowFailures 才保留原节点；批量接口保持表达式顺序。它不做名称解析、不展开 OuterReference，也不因为孩子有名字就当作局部字段。C++ 返回 Expression 指针，避免照搬上游 `asInstanceOf[A]` 的不安全泛型返回转换。

BoundReference 是非 foldable、无全局属性引用的叶子，结构身份包括槽位、DuckDB 类型（含 collation 比较）和 nullable；不在 C++ 实现 InternalRow accessor/eval/codegen。绑定必须放在列裁剪等输入布局改变之后。绑定后的槽位没有原 ExprId，因此布局发生变化时必须从原 Attribute 表达式重新绑定，不能把既有 BoundReference 按显示名猜回。

[bind_references_test.cpp](../../modules/query/catalyst/tests/bind_references_test.cpp) 经 `catalyst_bind_references` 验证第一个重复身份、输入 nullable 覆盖、同名异身份和同编号异 UUID、嵌套 Alias/NULL 检查、顺序/重复、缺失策略、外部/未解析引用隔离及结构复制。实际原生编译和批次执行归[内核接缝](planning-kernel.md#永久表达式的局部原生编译)，本模块不持有执行上下文。

## 结构体字段抽取

已核读固定 complexTypeExtractors.scala 的 ExtractValue 工厂/trait、GetStructField 和相邻数组抽取依赖，以及 ComplexTypeSuite 的 GetStructField、嵌套/NULL、字段注释相关场景。当前移植 trait 标记、GetStructField / GetArrayStructFields / GetMapValue / GetArrayItem 描述及原生编译，ExtractValue 工厂已接通这四个分支与 findField；配置、精确 NULL 性及远端错误的剩余边界见下文。

ExtractValue 的 Scala trait 用运行时接口加模板组合表达，GetStructField 保持 UnaryExpression 身份且只有一个 Expression/TreeNode 子对象。保留 EXTRACT_VALUE、nullIntolerant、child/ordinal/可选显示名、按孩子传播的 foldable/引用，以及不可变复制。childSchema 惰性读取 DuckDB 的原生 STRUCT/TUPLE；结构参数相等包括显示名，语义规范化则清除显示名并规范化孩子，保留 ordinal。替换 child 后重新建立 schema 缓存，不能继续使用旧字段类型或旧名称。

这是类型语义的必要适配：DuckDB LogicalType 不携带 Spark StructField 的 nullable 和 metadata。现已由不可变 TypeAnnotations 承接原生 STRUCT/TUPLE、LIST/ARRAY、MAP 的字段/元素注释；工厂核验原生形状、位置和类型；具名 STRUCT 的名字必须精确匹配，原生 TUPLE 无字段名字时由附件保存按位置对应的逻辑名字。它不定义计算类型或值。AttributeReference、Alias/OuterReference、BoundReference、QueryPlan.schema/LocalRelation.from_schema、Scalar/LateralSubquery 及字段/元素抽取承接附件；AggregateExpression/WindowExpression 转发函数附件。其他尚未提供附件的表达式返回 unknown，不推测其内部结构事实。

GetStructField 从附件读取 metadata 与字段 NULL 性；父结构可空仍使结果可空。unknown 时 NULL 性保守、读取 metadata 明确拒绝；不会伪造空 metadata。原生 Schema 构造属性时可明确建立递归空 metadata/可空字段；属性构造省略附件使用此 native-only 合同，显式空指针保留 unknown。Alias 的 toAttribute 传递这一差别；类型变化使原附件失效，重新提供附件必须通过原生类型校验。属性结构相等/hash/canonicalization 保留嵌套注释；ExprId 类型检查按上游 asNullable 只归一化 NULL 标记，保留 metadata。schema 兼容检查仍按上游忽略 metadata/NULL 性。

原生编译通过局部 FunctionBinder 绑定 `struct_extract_at(child, ordinal + 1)`，不依赖显示名，检查原生返回类型且拒绝越界/非结构输入。实际核读固定 DuckDB v2.0.0 的 [struct_extract.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/struct/struct_extract.cpp) 与 SDK StructType/TupleType 接口：该原生函数负责位置校验、绑定数据与字段向量引用。匿名 TUPLE 的诊断名使用 DuckDB 的 elementN 规则，计算仍按位置；SQL 诊断文字不用于执行。没有 C++ 值抽取、行序列化或普通表达式间的物化。

[struct_field_test.cpp](../../modules/query/catalyst/tests/struct_field_test.cpp) 经 `catalyst_struct_field` 验证形状/trait、类型/NULL 属性、显示名与 canonical、子类型改写后的缓存、clone、未解析诊断及错误范围。`catalyst_duckdb` 验证真正原生批次的父 NULL/字段 NULL、字符串/嵌套结构、嵌套层级 NULL、常量、匿名 tuple、显示名不改变 ordinal 取值和越界拒绝。没有运行 Spark JVM/codegen 或完整 PG/Task；Map 抽取验证见下文。

GetArrayStructFields 保留上游 field、ordinal、numFields、containsNull 参数及一元/EXTRACT_VALUE 合同；nullable 仅来自父列表，不与列表元素是否含 NULL 混淆。独立的 StructField 描述复用现有 PlanSchemaField 的字段，由表达式基础拥有；其 nullable/metadata 是规划附件，计算类型仍只有 DuckDB LogicalType。containsNull 作为结构事实保留，不映射成另一份原生类型；名称解析工厂从已验证的元素字段附件读取完整描述，并按列表 containsNull 或 field.nullable 推导结果 containsNull；缺少元素注释时明确拒绝，不能补空 metadata。原生 Schema 的默认附件仍保守填 true。复制保留全部附件，canonical 只规范化孩子，不像 GetStructField 那样清掉 field 的名称/metadata。

后端构造 `list_transform(child, lambda element: struct_extract_at(element, ordinal + 1))` 的原生对象：BoundLambdaExpression 的单元素局部槽为 0，没有外部捕获；局部 FunctionBinder 生成原生 bind data。实际核读固定 DuckDB 的 [list_transform.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/scalar/list/list_transform.cpp)、[lambda_functions.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/lambda_functions.cpp)、[bind_lambda.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/binder/expression/bind_lambda.cpp)、BoundLambdaExpression 及 execute_lambda.cpp。引擎负责列表 NULL、元素分批、选择向量及结果内存；固定 ARRAY 转 LIST 也由原生绑定完成。编译检查元素为 STRUCT/TUPLE、ordinal/numFields 和原生字段类型，拒绝损坏描述，不按显示名重新选字段。没有开放任意 SQL lambda 支持的声明，没有 C++ 逐元素解释器或手工创建 ListLambdaBindData。

`catalyst_struct_field` 补充数组/元素 NULL 性区分、字段附件/containsNull 相等与复制。`catalyst_duckdb` 补充空/NULL 列表、NULL 元素/字段、字符串与嵌套字段、5,000 元素跨批次、重排/重复的选择向量、常量及固定 ARRAY，并拒绝 width/type/ordinal 不匹配。它验证新描述到引擎的组合，未迁移 Spark 计算循环或声称已有完整 SQL lambda、跨实例定义恢复和 Task 验证。

## 输入类型要求与 Map 抽取

已核读固定 ExpectsInputTypes.scala 全文、complexTypeExtractors.scala 的 GetMapValue / GetMapValueUtil，以及 ComplexTypeSuite 的 GetMapValue、嵌套 Map、NULL 与缺失键场景；类型失败诊断另核对 analysis/ExpressionTypeCheckingSuite 的代表断言。ExpectsInputTypes 保留 children 与 inputTypes 的 zip 检查和首个失败，arity 由节点形状/绑定拥有；错误保留 UNEXPECTED_INPUT_TYPE 和位置、要求、实际类型/SQL 参数。ImplicitCastInputTypes 仍只是给 Analyzer 的标记，不在 trait 中偷偷插入 Cast。C++ 用运行时接口加模板组合保持一个 Expression。

类型要求直接使用后端 NativeInputType 描述：当前支持 ANY、精确 DuckDB LogicalType（含 collation）、native IsIntegral 及 VARCHAR 类型族，没有复制 Spark AbstractDataType 的整个族或默认转换表。其余抽象类型族与真实隐式转换规则仍待原生绑定接入。ANY 只表示接受输入类型，不是节点 arity 或可执行证明；精确类型检查不会把不同整数宽度当作自动相同。它是输入合同适配，不是第二套 SQL 类型推导。

GetMapValue 保留 child/key 二元顺序、ImplicitCastInputTypes 与 ExtractValue、原生 keyType/valueType、始终 nullable、foldable/引用/复制/canonical/SQL 描述。Map 子节点类型由工厂确定，输入要求只约束 key；键未解析时整个节点未解析，输出 valueType 可独立读取。当前要求键已定型为同一原生类型，不匹配返回类型失败；[隐式转换](catalyst-rules.md#implicit-type-coercion)的注册不保证任意 Map 键都能转换。Spark 的排序类型检查和 GetMapValueUtil 的 O(n) 值查找/codegen 不复制到规划器，键比较与可执行性由 DuckDB 的 Map 函数绑定/内核负责；这属于已确定的类型/计算语义边界，不能宣称 Spark 的全部 Map 键规则已迁移。

后端局部绑定 `map_extract_value(map,key)`，保持单值结果与缺失键 NULL，不使用返回列表的 `map_extract`。实际核读固定 DuckDB v2.0.0 [map_extract.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/scalar/map/map_extract.cpp)：模板键/值类型由原生 FunctionBinder 定型，原生查找和向量复制处理 NULL Map/键/值、未命中和嵌套结果。名称解析的大小写 resolver 只决定基列/结构字段匹配，Map 键 Literal 保留原值，不能把 m.A 与 m.a 合并。没有 C++ Map 遍历、值比较或逐值编解码。

[map_value_test.cpp](../../modules/query/catalyst/tests/map_value_test.cpp) 经 `catalyst_map_value` 验证输入要求首失败/zip、元信息/类型/标记、NULL 与 foldable、未解析/错键类型、改写与 canonical。`catalyst_duckdb` 验证动态键、NULL Map/键/值、空/未命中、结构结果、名称解析生成的 Map→字段链、键大小写、选择向量，以及原生整数/列表/tuple/NaN 键和嵌套 Map 常量。该结果不证明隐式键转换、完整 Analyzer、全部键域或 Task/跨实例执行已经接通。

## 名称候选与元信息列访问

本批实际核读固定 expressions/package.scala 的 AttributeSeq 完整定义、AttributeResolutionSuite 全文、namedExpressions.scala 的 MetadataAttribute / MetadataAttributeWithLogicalName、util/package.scala 的 MetadataColumnHelper，以及 MetadataColumn.java 的三个保留标记默认值。MetadataColumnSuite 的名称冲突、逻辑名改名及限定访问场景作为集成目标读取；没有定位到独立 MetadataAttributeSuite 或 MetadataColumnHelperSuite，未虚构上游单元套件。完整元信息列生产/传播、SQL 与 JVM suite 未运行。

AttributeSeq 在同一不可变输入快照上提供 `get_candidates_for_resolution`。普通 ExprId 槽位索引与四种名称索引分别惰性初始化；每个名称索引按结构相等去重，不按 ExprId 合并可能有不同附件的列。全部 qualifier 长度不超过 3 时依次匹配 catalog.db.table.column、db.table.column、table.column，失败才按普通列名匹配；存在更长 qualifier 时改走从最右名字向左尝试的路径，要求给定 qualifier 与属性 qualifier 的连续尾部相同。两条路径都保留输入顺序、完整身份、请求列名大小写及尚待抽取的嵌套后缀。

名称索引键采用固定 DuckDB Identifier 的原生大小写比较/哈希，替代 JVM Locale.ROOT 小写字符串；已核对当前 SDK identifier.hpp。这是 PG/DuckDB 名称策略的适配，不宣称全部 Unicode 名称行为与 Spark ROOT 折叠相同。调用方 resolver 仍在索引候选上复核名称及 qualifier，保留上游的调用方向和优先级；索引不代替最终解析策略。C++ 的 once_flag 只在成功构建后发布完整索引，复制快照重建各自惰性缓存，不把失败的部分结果当作成功。

隐藏元信息列只有带 qualifier 时才能成为候选；普通 output 经 `from_normal_output` 移除该限制后可像普通列访问。候选数大于 1 时才按 `__is_duplicate` 键是否存在裁剪，键值 false 也裁剪；单候选保留。裁剪后为空不重新退回更短匹配。该阶段保留歧义候选且不抛最终歧义错误、不构造嵌套字段或 Alias，也不消费数据；最终消费由下述 resolveCandidates / resolve 提供，候选方法本身不等于完整 Analyzer。

resolveCandidates 先按结构 distinct，再解除元信息列限定访问；解除后不再去重，保持源码顺序。单候选的嵌套后缀逐项经 ExtractValue 构造字段链，并以末级字段名生成新 Alias；歧义候选不提前抽取嵌套字段。resolve 返回空/单个结果，多个结果抛 AMBIGUOUS_REFERENCE，保留排序后的限定候选名。findField 以传入 resolver 确认唯一字段，不按 native CI 索引静默取第一个。已核读固定 QueryCompilationErrors 和 error-conditions.json，`NameResolutionError` 保留 AMBIGUOUS_REFERENCE / FIELD_NOT_FOUND 的 42704，以及字段歧义/非法抽取的 42000 和参数；完整 Spark 错误排版、Origin/PG 交付仍未接入。普通数组分支构造 GetArrayItem，非整数索引保持类型检查失败，不捕获后改成未找到列或回退旧 Binder。

MetadataAttribute 保留 `__metadata_col` 中的逻辑名，属性物理改名不改变它；is_valid 只检查键存在，错误类型在实际读取时拒绝。MetadataColumnHelper 标记限定访问时按上游写入当前列名，解除限制只移除 `__qualified_access_only`，保留其他注释及身份；无需修改时返回原引用。DELETE/UPDATE 默认保留、REINSERT 默认不保留，可由原布尔键覆盖。本地 `metadata(name, source)` 接受已解析 Metadata 并覆盖逻辑名，外部 connector JSON、MetadataStructFieldWithLogicalName、文件源元信息家族与公开 Schema 清理尚未移植。

[attribute_resolution_test.cpp](../../modules/query/catalyst/tests/attribute_resolution_test.cpp) 经 `catalyst_attribute_resolution` 验证四级/长限定名、最长匹配、大小写 resolver、歧义保留、嵌套后缀、结构去重、隐藏与普通输出、重复标记、不可变 metadata、逻辑名改名与保留默认值，并验证并发首次索引和复制快照；最终解析另覆盖单候选/无候选、限定歧义、嵌套 Alias、缺失/多匹配字段、元信息限制解除顺序及错误状态。真实 `items.nested.a` 名称解析经新树进入原生数组字段批次验证。`catalyst_bind_references` 继续验证同一快照的完整 ExprId 槽位绑定；该阶段不改变 BindReferences 的职责。

## 排序描述与满足关系

实际核读固定 SortOrder.scala 的方向、NULL 顺序、SortOrder 和排序满足方法，并读取同文件 SortPrefix 确认其计算职责；未找到独立 SortOrderSuite。对应测试依据读取 JoinSuite 的 assertJoinOrdering 场景：SortMergeJoin 输出顺序通过等价键同时满足左右键，避免额外排序。本节说明排序描述、满足关系与局部原生键准备。逻辑节点和物理策略见 [Sort](catalyst-logical-plan.md#sort-逻辑节点)。

方向与 NULL 顺序以封闭值对象表达四个 case object，Ascending 默认 NullsFirst，Descending 默认 NullsLast；不能让执行会话的默认 NULL 规则覆盖已确定描述。SortOrder 的普通孩子为 primary child ++ sameOrderExpressions，保留等价序列的顺序/重复并参与遍历、结构相等、规范化与复制；类型和 nullable 只取主键。描述 Unevaluable、非 foldable，不生成 C++ 求值或排序前缀；SortPrefix 的 Spark 计算/codegen 不迁入规划器，原生排序键由 DuckDB 拥有。

`satisfies` 只比较 required.child 与**已有顺序**的任一孩子语义相等，同时要求方向和 NULL 顺序完全相同；required 自己的等价项不能反向证明满足。序列满足要求逐项前缀匹配，空要求成立，要求更长不成立，不是集合覆盖或任意换序。具体节点生成等价键时仍须证明其来源等价，本类不凭显示名称或相同类型建立等价。

例如，已有顺序为 `(a ASC, b ASC)` 时，在 NULL 顺序一致的前提下可满足 `(a ASC)`。反过来，仅有 `(a ASC)` 无法满足两列要求，即使 `b` 是第一列的等价表达式，也不能补出第二个排序位置。[RangePartitioning 对 OrderedDistribution 的判断](catalyst-physical-properties.md#要求与输出保证)只比较较短前缀，两种检查分别用于排序和分布。

**原生类型绑定：** Spark TypeUtils.checkForOrderingExpr 的职责由 DuckDB 原生能力提供。[order.cpp](../../modules/engine/duckdb/src/order.cpp)先使用 PushCollation 准备类型级主键，再通过原生 TypeVisitor 对每层嵌套类型调用 CreateSortKeyHelpers 的零行向量入口。实际核读 DuckDB 2.0.0 create_sort_key.cpp 的 Binder、SortKeyVectorData、GetSortKeyLength/ConstructSortKey 分派及 TypeVisitor：Binder 本身不验证全部编码分支；空父集合不会访问子值，因此必须逐层分派。这里只让原生内核决定支持类型，没有复制可排序类型表、编码算法或求值用户数据。

`bind_order` 使用类型槽位探测而非原表达式求值，生成 NativeOrderingBinding(inputType, preparedType)。SortOrder 的 check_input_data_types 只在主键已解析、类型与事实一致时成功；事实参与复制/结构身份，原始对象保持未绑定。主键改成其他类型后旧事实失效，可以通过原生服务重绑定；同类型的 AliasAware 输出投影保留匹配事实，改为其他类型仍需重绑。这些事实不是完整 BindingEnvironment，目录/UDF/会话身份及跨实例重建校验仍待接入，不能凭类型事实宣称此边界已恢复验证。

[局部编译](planning-kernel.md#永久表达式的局部原生编译)的 compile_order 现在要求整个 SortOrder 已解析且有能力事实，编译主键后再次执行原生 collation/类型分派，并核对 preparedType，构造带显式方向/NULL 顺序的 BoundOrderByNode。sameOrderExpressions 只作顺序保证，不读入或执行，也不在主键缺失时改选等价键。未绑定、类型不符或原生拒绝会明确失败；不调用 SQL Parser/全局 Planner，不退回 Gather。排序描述仍不能传给 scalar compile/evaluate_constant 求值。

[sort_order_test.cpp](../../modules/query/catalyst/tests/sort_order_test.cpp) 经 catalyst_sort_order 验证满足关系、方向/NULL、等价序列、复制与未绑定拒绝。catalyst_duckdb 验证四种修饰符、会话默认隔离、nocase 准备键与原生 SQL ORDER BY 的序列一致、等价项不执行、缺失主键与未解析描述拒绝；调用现已先 bind_order。直接 create_sort_key(s COLLATE nocase) 不替代 ORDER BY 的 PushCollation，夹具保留该反例与显式 lower 准备。catalyst_sort 另验原生标量/DECIMAL/字符串/BLOB/List/Array/Struct/Map 的类型分派、ANY 及嵌套 ANY 拒绝、错误 collation、不可提前求值的 Cast、类型改写/重绑、真实 Sort 节点、统计与唯一键透传。本次同时核读原生 create_sort_key.test 的整数四修饰符/字符串场景及 ICU collation_sort_keys.test 的边界说明，未执行上游完整 suite 或 ICU 专项。

上述夹具只覆盖排序描述、原生类型检查与局部键准备。[原生 Sort 绑定](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)还要核对实际输入布局。`bind_sort_orders` 对缺少绑定的键先调用 `bind_order`，随后统一编译。若主键是 AttributeReference，编译结果必须仍是同一输入位置的直接列引用，返回类型连同排序规则都要匹配。即使类型名称不变，排序规则引入的函数包装也不能作为直接列引用。`NativeSortBinding::revalidate` 重新绑定并比对冻结的排序描述。实际执行证据见 [Sort RDD](rdd-core.md#native-sort-rdd)和[全局排序](rdd-core.md#native-ordinary-global-sort)。

## 带引用的属性名称拆分

实际核读固定 sql/api 的 AttributeNameParser.scala、unresolved.scala 的 quoted/quotedString、DataTypeErrors.attributeNameSyntaxError 和 error-conditions.json，并读取 DataFrameSuite 的 SPARK-7551 合法/错误反引号名称场景。未定位到独立 AttributeNameParserSuite。C++ 逐字符保留上游状态转换：反引号必须包住完整名称段，内部两个反引号转为一个；未引用点号分段，开头/连续/结尾点号拒绝，未闭合引用拒绝。空输入和空引用段按源码保留空名称，不擅自增加语法拒绝。UTF-8 字节只按 ASCII 分隔符拆分，不做名称正规化/大小写修改。

UnresolvedAttribute 的 quoted 保留单一原始名称，quoted_string 使用该拆分器；Alias 未解析输出继续走 quoted，不把输出名中的点号当作用域。错误保留 INVALID_ATTRIBUTE_NAME_SYNTAX、42601 和完整原输入；完整 Spark 错误排版及 PG 位置映射仍未接入。没有接入 CatalystSqlParser.parseMultipartIdentifier，PG 仍是 SQL 前端，该 helper 为 LogicalPlan.resolveQuoted 等永久接口提供名称描述。

`catalyst_attribute_resolution` 补充上游 SPARK-7551 的两种合法嵌套和四种错误名称，以及转义、空段、UTF-8、quoted/quotedString 区分；拆分结果继续进入已有 AttributeSeq.resolve，验证带点的基列/嵌套字段。它不运行 Spark DataFrame/JVM suite，也不证明完整 PG 输入解析已经接入新链路。

## 普通数组索引的原生差距

已核读 Spark 固定 complexTypeExtractors.scala 的 GetArrayItem / GetArrayItemUtil、ExtractValue 分支，ComplexTypeSuite 的零基索引/NULL/越界及 failOnError 场景，以及 SQLConf ANSI 默认。DuckDB v2.0.0 [list_extract.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/list/list_extract.cpp) 一基、负索引从末尾计数、越界 NULL，不能直接换名接入。当前 GetArrayItem 保留 binary child/ordinal、ExpectsInputTypes、ExtractValue、SupportQueryContext、failOnError 身份及复制；输入要求为 ANY + 原生 IsIntegral()。默认严格策略取固定 Spark 的 true，后续 Analyzer/adapter 必须显式传入查询配置快照，尚无全局 SQLConf 替代品。

局部编译转交独立语义库的 [array_item.cpp](../../modules/engine/duckdb/src/array_item.cpp)，只组装原生表达式。实际核读固定 [invoke.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/generic/invoke.cpp)、collation_binding.cpp 的单次求值构造、bind_lambda.cpp 的引用捕获边界、bound_function_expression.cpp / expression_iterator.cpp 的属性与 lambda 作用域。外层 invoke 仅提前计算 array 和 ordinal 所需输入列引用；原生 CASE 在 array 非 NULL 时才执行 ordinal。内层 invoke 保留 array/index 各一次的结果，CASE 处理 NULL index、负值和越界，再在合法分支计算 index+1 交给 list_extract。参数以原生逆序槽位排列；已绑定 lambda 内部的局部引用不按外层输入重写。没有规划器求值循环、自有计算 kernel、普通表达式物化或 Gather。

严格越界使用原生 error()，消息含 INVALID_ARRAY_INDEX、index 和 length；宽松越界返回同类型 NULL。实际核读 [error.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/generic/error.cpp)，该函数标记 VOLATILE 防止提前优化，因此严格访问即使参数为常量，也由原生属性保护拒绝当前 evaluate_constant 接口；运行时执行仍可短路未选中的报错分支。本轮不修改引擎属性、不放宽常量准入。独立节点保留 QueryContext，但尚未将其交付到 Task/PG 错误，原生 InvalidInputException 不冒充完整 Spark 错误合同。

索引转换采用 DuckDB 原生 BIGINT 规则，**不复制** JVM Number.intValue 对大于 32 位值的截断：例如 4294967296 不回绕为 0，而按实际长度越界；超过 BIGINT 的原生整数转换报错，即使宽松越界策略也不吞转换错误。类型族使用 native IsIntegral，故包含原生无符号/128 位整数；普通非整数输入保持未解析，不复制 Spark 类型和转换表。nullable 保守为 true；原生数组缺少 containsNull 证明，CreateArray 及其 foldable ordinal 的精确 GetArrayItemUtil 推导尚未移植，不在 C++ 调 eval 冒充该证明。

[catalyst_array_item](../../modules/engine/duckdb/tests/array_item_test.cpp) 检查描述合同及真实原生执行：LIST/定长 ARRAY、零基/负值/边界、NULL array/index/element、空和嵌套集合、64 位极值、超过 32 位值、原生转换溢出、选择向量、输入槽位重排、嵌套 invoke 局部引用、上下文复制。仅测试的原生计数函数验证 array/ordinal 各执行一次及 NULL array 不执行 ordinal；混合行中无效 CAST 仅在选中时失败。序列 nextval 的探索夹具暴露独立绑定尚缺 catalog Binder/事务写登记；已移除该夹具，没有新增生产序列支持。完整 BindingEnvironment/函数依赖和跨实例重绑仍待实现，此批证据仅限单实例原生批次，不是完整 Task 或分布式恢复验收。

## 当前验证与剩余范围

[expressions_test.cpp](../../modules/query/catalyst/tests/expressions_test.cpp) 由 runner 的 `catalyst_expressions` 执行。覆盖 UUID/编号及并发分配、结构/引用/语义相等的区别、同名不同 ID、Alias 身份与输入引用、clone/newInstance、未解析访问、OuterReference 隔离、Generator Alias 拒绝、属性集合插入顺序和 toSeq、Map 更新区别、子节点属性传播、类型检查参与 resolved、stateful fresh-copy、metadata 继承/显式覆盖/嵌套/浮点数组、ExpressionSet 非确定性及 canonical/original 区分，并检查自 canonicalization 不形成强引用环。

**未完成且仍在目标内：**

- Expression.scala 其余规划 trait，包括 runtime-replaceable/commutative 等，以及对应具体表达式 canonicalization；非确定性执行状态初始化由后端接入时核对。
- namedExpressions 的 LateralColumnAliasReference 和其余文件源/StructField 元信息辅助；PrettyAttribute 已接入[别名解析前置](#alias-resolution)；Alias 已支持 NamedExpression/GetStructField 注释继承；其余辅助仍待移植。
- Metadata JSON 输入/输出、完整诊断字段展示；UnresolvedAttribute 的 quoted/name splitter 已移植，SQL Parser 入口不迁入，PG adapter 继续直接构造 nameParts。
- [QueryPlan 和通用 PlanExpression](catalyst-query-plan.md)已移植相互引用、子查询遍历与表达式改写的基础合同；[SubqueryExpression/AnalysisHelper](catalyst-logical-plan.md)已有分析基础接口、普通表达式作用域的子查询识别和外部引用辅助方法。[具体 ScalarSubquery](catalyst-logical-plan.md#scalar-integrity) 已接入规划库；其余子查询节点与完整 LogicalPlan、ExpressionSet 长度受限诊断，以及 DuckDB 语义桥接消费仍待补齐。

本页不声明整个 expressions-core 已完成。上述基础合同与 QueryPlan/LogicalPlan 按固定模块依赖推进；使用永久 Catalyst 树与表达式模型。生产入口切换、完整 SQL、分布式失败和恢复验收继续按迁移目标推进。


## 布尔谓词与交换律规范化

已核读固定 predicates.scala 的 And/Or 与 PredicateHelper 两项 split、Expression.scala 的 CommutativeExpression/MultiCommutativeOp、SQLConf 的阈值定义及 EvalMode.scala；测试依据为 PredicateSuite 的全部 AND/OR 三值矩阵、CanonicalizeSuite 的 SPARK-42162 阈值两侧、gatherCommutative，以及 ConstraintPropagationSuite 的过滤传播场景。

[boolean_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/boolean_expressions.hpp)保留独立 And/Or、Boolean 输入要求、原符号/SQL 标签及 AND/OR 模式；不在规划库实现 eval/codegen。PredicateHelper 保留 AliasHelper 组成，splitConjunctivePredicates/splitDisjunctivePredicates 按源树从左到右展开同类操作，保留重复且不穿透另一种布尔操作；isNullIntolerant、canEvaluate/canEvaluateWithinJoin 已按各自合同接入。buildBalancedPredicate 已按源逐轮相邻配对/奇数携带实现，供 [BooleanSimplification](catalyst-rules.md#boolean-simplification) 消费；空输入拒绝，单项原样返回。extractPredicatesWithinOutputSet 已按固定源补入：AND保留可用分支，OR必须两支均能抽取，叶节点只按完整属性身份检查references包含关系；不分配NOT、不执行表达式，配置由查询快照传入。真实消费者为[PushExtraPredicateThroughJoin](catalyst-rules.md#push-extra-predicate-through-join)。其余 lineage 与其他表达式提取方法仍未完整移植。

[commutative_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/commutative_expression.hpp)和[实现](../../modules/query/catalyst/src/expressions/commutative_expression.cpp)采用源迭代队列，收集相邻同类操作、逐个规范化其余操作数，稳定按结构哈希排序；低于阈值左折叠成二元树，达到阈值使用 MultiCommutativeOp，不删重复。`CommutativeOptions` 为查询配置快照，默认 3，保留源码对 0/负值不加约束的行为；配置接线仍待完成。它不是节点 case-class 参数，不参与结构身份。不同哈希实现不承诺与 JVM 排列数字一致，碰撞保持源稳定顺序，不额外按 SQL 文本排序。

MultiCommutativeOp 保留 operands、opClass、可选 EvalMode 和 originalRoot，用于规范化而不可执行、不可折叠。And/Or 返回原根类型；原生 BinaryArithmetic 分支仅在 `can_commute()` 成立、恰有两个操作数，且每个操作数的原生类型及注释与绑定输入完全一致时返回原根类型。当前资格要求绑定与输入匹配、原生函数允许交换、根确定且孩子不可抛错；不据此承诺任意多项重结合、十进制归约或其他根类型，未证明路径明确拒绝。EvalMode 保留源枚举身份与 fromBoolean，不接管 DuckDB CastMode；完整 SQLConf 会话接线仍须按实际消费者核对。operands 与 originalRoot 均保存真实强 Member，canonical 缓存和原根环由 cppgc 追踪，不能再描述为旧 shared_ptr 分支复制根。对应夹具通过导出 canonical Root、结束构造帧并 collect 后核原根身份和返回类型；这些断言存在不代表当前制品已运行通过。

原生编译直接构造固定 DuckDB 2.0.0 的 BoundConjunctionExpression。已核读其构造/复制及 execute_conjunction.cpp：投影 Execute 会执行两侧再组合三值结果，选择 Select 有原生自适应排序和筛选短路。这里采用 DuckDB 局部计算语义，因此 `FALSE AND CAST('bad' AS BOOLEAN)` 的投影可报转换错误，不宣称 Spark eval/codegen 的左侧短路；框架规范化不被拿来执行或重排实际输入计算。没有自定义布尔函数、逐值计算或物化。

[catalyst_filter](../../modules/engine/duckdb/tests/filter_test.cpp)验证完整常量与原生输入批次三值矩阵、原生 eager 错误反例、不执行规范化描述、阈值边界/负值/重复、And/Or 身份、迭代收集、SQL/JSON 诊断及原根释放后描述存活。未运行 Spark JVM suite，未覆盖尚未移植的算术交换操作、完整 PredicateHelper、正式 Filter 物理执行或 PG 新链路。


IntegerLiteral 精确提取器已随[行数边界节点](catalyst-logical-plan.md#limitoffset-与-tail-行数边界)接入；它读取 native INTEGER 的已有值，不执行数值转换或折叠。完整 DuckDB LIMIT 类型/宽整数适配仍待完成。


## 聚合规划接口与模式

[aggregate/interfaces.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/aggregate/interfaces.hpp)及[实现](../../modules/query/catalyst/src/expressions/aggregate/interfaces.cpp)移植固定 aggregate/interfaces.scala 的规划部分：AggregateMode 四个封闭阶段、AggregateFunction 抽象、AggregateExpression/companion。已核读这些类全文及 AggregateExpressionSuite 的未解析函数引用场景；该 suite 的 Regr* 具体函数类型规则没有迁入本模块。

AggregateFunction 保留非 foldable、缓冲 Schema/属性与输入缓冲属性、可选 defaultResult、Complete 包装 factory 及 DISTINCT/聚合 SQL 描述。Schema 使用 DuckDB LogicalType；属性只是规划身份，由后续原生函数提供者给出 DuckDB 状态元信息，不实现行缓冲、状态值、update/merge/eval 或 spill。Declarative/Imperative 的计算和代码生成、NoOp JVM codegen 占位符及具体 SUM/COUNT 等函数尚未移植/适配；当前抽象不作为完整聚合能力证明。

AggregateExpression 保留 aggregateFunction/mode/isDistinct/filter/resultId，普通孩子为函数后接可选 filter；类型/NULL 性取函数，整个包装不可求值/折叠。resultAttribute 独立惰性创建：函数已解析时带原 resultId 与返回事实，未解析时返回 quoted UnresolvedAttribute，不强读未知类型；函数解析与 filter 解析分别影响结果属性和整个包装。references 在 Partial/Complete 模式取原输入，在 PartialMerge/Final 模式只取 inputAggBufferAttributes，再合入 filter 引用；失败不发布部分缓存。

规范化按源阶段区分：PartialMerge/Final 先把函数里不再消费的原 AttributeReference ID 归零，再规范化函数；Partial/Complete 不做此步。所有阶段把 resultId 归零并规范化 filter，保留 mode/distinct。普通复制和结果属性保留完整 ExprId（包含进程 UUID）；诊断 JSON/代码字符串不是跨实例协议，计划恢复与原生函数身份仍待完整 BindingEnvironment 接入。

containsAggregate 识别实际 AggregateExpression，仅遍历普通表达式孩子；不会凭混入的内部计划模式把外层表达式归成聚合。Project 已由模式分类改为真实类型识别；[WindowExpression 与 frame 描述](#window-expressions)已接入，Project/Aggregate 按真实类型识别普通表达式作用域，不跨子查询计划误分类。

[catalyst_aggregate](../../modules/query/catalyst/tests/aggregate_test.cpp)使用测试函数元信息类验证四模式引用、filter、未解析引用、结果身份/惰性、独立 factory ID、merge/final 归一化、SQL/克隆/拒绝错误函数形状；另验嵌套计划模式隔离。该函数类没有 SUM/COUNT 计算，不运行 DuckDB 聚合或上游 JVM suite，不证明原生状态映射、DISTINCT/FILTER 执行、分布式 partial/final 或真实 Task 已完成。

## FoldableUnevaluable 与 Unevaluable

[unevaluable.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/unevaluable.hpp)按固定 Expression.scala 保留 FoldableUnevaluable.foldable=true 与 Unevaluable 的 final false；SortOrder 以及[表达式型物理分区](catalyst-physical-properties.md)已组合这一实际层次。Source eval/codegen 的值计算入口不迁为 C++ 行解释器；本地编译仍只接受已接入的原生节点，不能凭 foldable=true 就在规划器执行。C++ 通过 FoldableUnevaluableExpression<Base>/UnevaluableExpression<Base> 组合既有表达式基类，原 FoldableUnevaluable/Unevaluable 名称保留为默认 Expression 基类别名；[ScalarSubquery](catalyst-logical-plan.md#scalar-integrity) 由此同时组合 SubqueryExpression，避免重复 Expression 子对象。其他既有描述是否组合该 trait 按对应源类继续核对，不据本层次宣称全部 Unevaluable 类已迁移。

<a id="window-expressions"></a>
## Window 表达式、规格与 frame

[window_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/window_expressions.hpp)与[实现](../../modules/query/catalyst/src/expressions/window_expressions.cpp)按固定 Spark 4.0.1 expressions/windowExpressions.scala 接入 WindowSpec/WindowSpecReference、FrameType 的 RowFrame/RangeFrame、SpecialFrameBoundary 三个具体边界、WindowFrame/UnspecifiedFrame/SpecifiedWindowFrame、WindowSpecDefinition、UnresolvedWindowExpression 和 WindowExpression 的当前描述/校验机制。它们归 lemo_catalyst_expressions；[上层原生编译适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)提供 bind_window_frame/bind_window_spec，基础库不引用 DuckDB 服务、连接或执行器。[三类永久排名函数及原生窗口表达式出口](#ranking-window-functions)已有，分析期默认frame/order见[窗口分析owner](catalyst-rules.md#window-frame-order)；UnaryMinus、其它窗口函数/完整类型准备及真正 WindowExec/Task lowering仍未齐，不能把描述或局部出口视作完整窗口模块。

source 合同与保留机制：

- WindowSpecDefinition 普通孩子严格为 partitionSpec ++ orderSpec :+ frameSpecification，复制保持分组及 typed SortOrder/WindowFrame。resolved 先检查孩子，再要求 SpecifiedWindowFrame，最后检查规格类型。直接检查 UnspecifiedFrame 抛内部错误；resolved 则短路返回 false。规格 nullable=true，但 dataType 不可读取。
- SpecialFrameBoundary 是不可求值的零孩子节点，原生 NULL 类型、nullable=false；UnspecifiedFrame 是不可求值的分析占位。WindowFrame 本身 nullable=false、dataType 不可读取。它们不提供窗口数值计算。
- SpecifiedWindowFrame 按 lower foldable/type、upper foldable/type、非法无界组合、特殊边界豁免、两侧类型一致、原生常量比较的顺序检查；错误保留 SPECIFIED_WINDOW_FRAME_* 条件及 named parameters。无界组合和 valueBoundary/isValueBound/isUnbounded/isOffset 的结构判定按源保留，isOffset 不额外排除相同的特殊边界。
- Range 规格先检查需要排序、值边界不允许多排序键，再检查原生类型兼容性；全无界 frame 可以无排序，CurrentRow/CurrentRow 的 RANGE 若无排序仍失败。没有值边界时不进行偏移算术绑定。
- UnresolvedWindowExpression 仅遍历普通 child，保存 WindowSpecReference，resolved=false，类型/nullable 读取拒绝。WindowExpression 的两个普通孩子为 function/spec，类型与 nullable 取 function，foldable=false；保留 WINDOW_EXPRESSION 与 UNRESOLVED_WINDOW_EXPRESSION intrinsic patterns。hasWindowExpression 仅搜索普通表达式树。ignoreNulls helper 只接受精确非 NULL BOOLEAN Literal，拒绝其他常量/表达式，保留 INVALID_PARAMETER_VALUE.BOOLEAN、SQLSTATE 22023 和三个参数。

必要后端适配：ROWS 的规范偏移类型为 DuckDB window binder 使用的 BIGINT，原 INTEGER 等输入须由后续原生分析转换显式定型，描述节点不隐式转换。RANGE 输入族使用 SDK 的 IsNumeric/INTERVAL 类型事实；order/offset 兼容性由 DuckDB 原生 +、- 函数绑定验证，取代 Spark 自有日期/时间/interval 类型配对表。INTERVAL 两侧大小比较也采用 DuckDB 语义，不照搬 Spark CalendarInterval 的非 Atomic 跳过分支。原生类型/collation 身份比较使用 EqualsIncludingCollation，不复制 Spark 计算类型规则。

SpecifiedWindowFrame 两个非特殊常量边界的大小检查由真实原生 GreaterThan 绑定与 evaluate_native_constant 完成。NativeFrameComparison 只保存两个 immutable 表达式快照和比较事实；不保存函数指针、连接、bind data、运行时向量、内存或 spill 状态。默认 Spark 路径及原生 ROWS 改写边界且与快照不等时，旧比较事实失效，必须重绑；缺少绑定返回未解析错误，不默认为合法。PG adapter 的静态 ROWS 可显式选择 `native_rows_allow_empty`：DuckDB 允许逆序数值边界表示空帧，Spark 默认仍报告 WRONG_COMPARISON。该布尔语义字段与 NativeFrameComparison 的真实 greater 事实分开，参与相等/哈希/JSON，复制及重绑保留；不能用于 RANGE，也不能放宽 foldable、类型、无界组合或缺少比较事实的检查。原始 lower/upper 快照及实际 greater 结果不因兼容语义而伪造。原生 RANGE 可显式选择 `native_range_semantics`：保留两端独立的数值类型并允许空帧，不再要求 Spark 的同类型/边界大小比较；不是伪造一个 greater=false 事实。原生 RANGE 的 foldable、输入类型、非法无界、单 ORDER 等结构检查仍保留，逐端 ORDER 算术由 WindowSpecDefinition 校验。该模式只用于 RANGE，默认规则及原生 ROWS 不受影响。NativeRangeFrameBinding 保存排序、第一端和可选第二端类型及兼容事实；缺省第二端事实只能覆盖与第一端同类型的边界，改写任一类型后须重绑。资格同时核对两端的原生 +、-，不能用第一端成功代替第二端的证明。原生常量转换/求值失败原样传播。RANGE 类型探测只把 ErrorData.Type=BINDER 且 error_subtype=NO_MATCHING_FUNCTION 解释为类型不兼容；事务无效、取消、内存、内部错误等不会变成普通拒绝或校验成功。原生错误包装按固定 DuckDB 2.0.0 RunFunctionInTransactionInternal/ErrorData.Throw 核读。

静态 ROWS 适配已实际核读固定 Spark `windowExpressions.scala::SpecifiedWindowFrame` 和 ExpressionTypeCheckingSuite 的 foldable/类型断言；DuckDB 2.0.0 `bind_window_expression.cpp` 的 ROWS BIGINT 目标及 `test_window_rows.test`、`test_single_following_frame.test`、`test_empty_frames.test` 的滑动/后缀/逆序空帧。`window_expression_test.cpp` 已补默认 Spark 拒绝、原生显式接受、真实比较事实、克隆/替换/重绑与 RANGE 隔离断言源码；按用户要求未编译、未运行。PG 入口与剩余边界见[静态 ROWS](planning-kernel.md#bound-static-rows-window)。

原生 RANGE 不运行 Spark WindowFrameTypeCoercion 的 ORDER 类型 Cast，避免把小数偏移截到整数排序域；默认 Spark helper 保留固定 `TypeCoercionHelper.scala::WindowFrameTypeCoercion` 与 TypeCoercionSuite 的原行为。DuckDB 2.0.0 `BindRangeExpression` 分别绑定 ORDER 与实际偏移函数，再协调端点类型。绑定字段的复制/相等/哈希/JSON、两端类型失效、原生模式隔离及默认 coercion 对照已补断言源码，未编译、未运行。入口范围见[冻结数值 RANGE](planning-kernel.md#bound-frozen-range-window)。

SpecifiedWindowFrame.sql 当前覆盖特殊边界及普通表达式 FOLLOWING 的源码分支；UnaryMinus 描述/其 PRECEDING 打印分支随该算术节点继续移植。打印与错误类型文本使用原生 SQL/类型诊断，不保证 Spark 文本字节相同。所持绑定事实仅用于当前绑定上下文；完整函数/会话/引擎身份冻结及跨实例重绑仍须随 Analyzer/Task 合同关闭，不能据本批测试宣称跨实例窗口执行已支持。

实际核读完整上述源码段、QueryCompilationErrors.invalidIgnoreNullsParameter/invalidParameter 与 error-conditions.json、ExpressionTypeCheckingSuite 的 SpecifiedWindowFrame 类型差异/非 foldable 和 WindowSpecDefinition 未指定 frame 场景；原生来源为固定 DuckDB 2.0.0 bind_window_expression.cpp 的 BindRangeExpression、ROWS BIGINT 及原生语义服务依赖。[catalyst_window_expression](../../modules/query/catalyst/tests/window_expression_test.cpp)通过真实 DuckDB 绑定/求值覆盖这些主题、边界比较/重绑失效、类型/非法边界检查顺序、DATE/INTEGER、TIMESTAMP/INTERVAL、非法 BOOLEAN RANGE、复制/占位/NULL 性、ignoreNulls、Project/Aggregate 拒绝真实窗口及正式逻辑 Window 组合。没有运行 Spark JVM suites，也没有执行真实窗口函数结果、分布式 frame、排序或 spill 场景。[PlanHelper/assertValidAggregation 与完整结构校验链](catalyst-logical-plan.md#optimized-integrity)已接入；ExprUtils 其他方法及完整 CheckAnalysis 仍待完成。

<a id="nondeterministic-traits"></a>
## 非确定性与用户函数分类

[nondeterministic.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/nondeterministic.hpp)提供固定 Expression.scala 的 Nondeterministic 规划部分及 UserDefinedExpression 接口；可组合的 NondeterministicExpression<Base> 固定 deterministic/foldable 为 false，UserDefinedGenerator 对应专用原生 UDTF 分类。它们是[分析期提取规则](catalyst-rules.md#pull-out-nondeterministic)的真实类型依据，不实现求值、随机数、初始化或 Python 计算。函数/状态与 Task backend 边界、源机制和验证范围由该规则 owner 维护。

<a id="rand-native-prerequisite"></a>
### Rand / Randn 与种子规划、原生执行接缝

固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `randomExpressions.scala:40–86,109–135` 定义 RDG、NondeterministicUnaryRDG、ExpressionWithRandomSeed、Rand：stateful、nonnullable DOUBLE、seedExpression/withNewSeed，按 `seed + partitionIndex` 初始化 XORShiftRandom，并在反序列化/初始化后重建局部状态。已完整读取 `OptimizeRand.scala:1–63` 和 `OptimizeRandSuite.scala:1–176`；规则只识别真实 Rand 与 DOUBLE literal，保留比较换向、四类有序比较的 `[0,1)` 边界消除、NaN/未能证明边界的原式；suite还组合 ConstantFolding、BooleanSimplification、PruneFilters。上述源 SHA256/blob 对固定 inventory 一致，未运行 JVM suite。

[永久random_expressions描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/random_expressions.hpp)现已提供 ExpressionWithRandomSeed、RDG、NondeterministicUnaryRDG、Rand/Randn，UnresolvedSeed沿原analysis命名归expressions库实现。[原种子规则](catalyst-rules.md#resolve-random-seed)和[归一分支](catalyst-query-plan.md#normalize-plan)已有真实消费者；native Rand/Randn compiler/Task provider仍缺。固定 DuckDB **2.0.0** 的 `extension/core_functions/scalar/random/random.cpp:59–82,109–112`：random 为无参 DOUBLE/volatile，函数局部状态由连接 RandomEngine 取得种子。该实现本身不提供源要求的每表达式 seed + partition 身份/初始化与重执行接缝；不能把直接绑定 random()、会话 setseed 或显示名标记当成已移植 Rand，也不能在规划器实现随机行计算。

C++以RandomSeedExpression形状mixin实现ExpressionWithRandomSeed角色，RDG只有一个Expression基类，UnaryLike<RDG>组合源UnaryLike职责。Rand/Randn无参构造使用UnresolvedSeed且hideSeed=true；已有child/hideSeed参与复制/身份，with_new_seed始终用BIGINT Literal并保留hideSeed；有/无显式参数的SQL显示沿源hide合同，Literal文本仍采用DuckDB描述格式。fresh_copy_if_contains_stateful_expression实际生成独立表达式壳，未声称局部随机执行状态已创建或跨Task共享。

| 原 owner 待办 | 影响与完成条件 |
|---|---|
| expressions/analysis / seed入口 | ExpressionWithRandomSeed.expressionToSeed的参数提取/诊断、function registry/PG builder尚未接；当前类不冒充已支持rand SQL调用。Uuid/Shuffle/RandStr等其它seed表达式按原模块逐个接入，不能用普通Nondeterministic标记伪装 |
| native/functions / Rand执行 | Native带seed+partition的局部初始化、完整Task原生计划/重执行与恢复能力尚缺，compiler明确拒绝这两个描述；不得绑定无参random()或靠会话setseed掩盖；后续需要实际引擎合同和正确性验证 |
| optimizer / OptimizeRand | [规则主体](catalyst-rules.md#optimize-rand)已进入两轮 Operator Optimization。原生读默认工厂未提供 random_range，缺少资格时保留原表达式。范围改写与 Rand/Randn 的 Task 求值须分别验证。 |

未验证Rand/Randn随机值、分区隔离、Task重算、跨实例恢复或分布式执行。


**待办/完成条件（唯一 owner 即本节，影响 expressions + analysis + native Task）：** RDG/ExpressionWithRandomSeed/Rand/Randn、seed resolution及不可折叠seed分析校验已接；剩余expressionToSeed/registry/PG入口尚待接通，再由 DuckDB 接管完整 Task 内的随机状态初始化和生成，补必要的表达式种子/Task 分区/Attempt重执行与跨实例重建合同及真实 native 验证，随后迁入 OptimizeRand 原规则/组合并接原默认位置。精确数值序列采用 Spark XORShift 还是已核 DuckDB 算法，若有核心语义差异须先给出具体影响和最小适配再讨论；目前未替用户作此决定。当前按未支持域拒绝，不安装空规则或伪 Rand 夹具；本依赖不阻塞已有永久节点/后端可支持的其它主干规则推进，也没有从最终目标删除该项。

<a id="alias-struct-prerequisites"></a>
## AliasHelper 的 struct 注释前置

Project 重载直接委托 projectList 的 Seq 收集逻辑，不排除聚合别名。Aggregate 重载仅收集顶层 Alias，且仅当其 child 的普通表达式子树不含真实 AggregateExpression；子查询所持 LP 不在这个搜索作用域内。尽管上游注释提到 PythonUDF，实际谓词没有 UDF/确定性过滤，C++ 保持代码合同，不自行排除 native UDF。过滤发生在读取 toAttribute 之前，排除的未解析聚合不会被强行读取类型；其余别名的非法类型/身份继续报错。重复完整 ExprId 由 AttributeMap 保持最后定义。

[catalyst_alias_helper](../../modules/query/catalyst/tests/alias_helper_test.cpp)现有名称/metadata/ExprId 与有限替换场景外，补充两个真实 LP 重载、嵌套聚合排除、native volatile UDF/子查询别名保留、未绑定聚合过滤顺序和重复 ID。函数夹具只提供元信息，未运行聚合或 UDF。源码为固定 AliasHelper.scala 全文；LP 重载没有独立上游 suite，场景从源码推导，CollapseProject 当前覆盖见[规则参考](catalyst-rules.md#collapseproject)。

实际核读固定 complexTypeCreator.scala 的 CreateNamedStruct 全文：交替名字/值、奇数参数优先报错、名字 foldable/string/NULL 校验、仅值决定 foldable、Native Schema 字段 metadata 来自 NamedExpression 或 GetStructField、flatten、FUNC_ALIAS 的 SQL 打印，以及 AliasHelper 对 struct 子 Alias 非空 metadata 的保护。ComplexTypeSuite 的字段值/NULL/参数错误/metadata 及 codegen 主题和 QueryCompilationErrors.wrongNumArgsError 已核读，CreateNamedStruct 与 trim 的当前实现及原生缺口见下节；CleanupAliases 当前状态见[规则参考](catalyst-rules.md#cleanup-aliases)。

现已补齐上述属性/投影/别名/抽取路径的递归字段附件及 GetStructField metadata，并以 `catalyst_type_annotations` 覆盖跨节点传递、原生形状拒绝、unknown 与已知空的区别和 asNullable/ExprId 完整性。对照依据还包括固定 NamedExpressionSuite 的 SPARK-34805、ComplexTypeSuite 的 metadata/NULL 主题，以及 StructType/ArrayType/MapType.asNullable。测试为 C++ 合同验证，未运行上游 JVM 测试。

剩余依赖：CreateNamedStruct 的名字原生绑定/值构造、其余表达式的注释生成与合并、Union 类型合并注释、跨进程 Schema 协议尚未闭合。CreateNamedStruct/trim 的当前增量见下节；CleanupAliases 独立规则已补齐真实节点分支，分析批次与完整注释链仍未接通。

<a id="create-named-struct"></a>
## CreateNamedStruct 与 AliasHelper.trim

[CreateNamedStruct](../../modules/query/catalyst/include/lemo/catalyst/expressions/complex_type_creator.hpp)按固定 Spark 4.0.1 complexTypeCreator.scala 保留交替名字/值 children、nullable=false、仅值决定 foldable、CREATE_NAMED_STRUCT、NoThrow 标记、奇数参数异常、非 foldable/string 名字优先于 NULL 名字的错误顺序、字段 metadata 继承、flatten 的新 Alias 身份和 FUNC_ALIAS/functionAliasName 打印。NoThrow 不屏蔽孩子异常。ComplexTypeSuite 的构造值/NULL/metadata/奇数参数主题及 NamedExpressionSuite 的字段注释继承是对应测试依据；未运行 JVM/codegen。

原生适配：`CatalystExpressionCompiler.bind_named_struct` 让 DuckDB EvaluateScalar 计算符合条件的名字，以类型槽绑定 `struct_pack` 返回类型；不计算字段值。使用原生目录 struct_pack 的具名参数绑定接口，将字段名和值表达式一起交给 FunctionBinder，保留原始 kwargs 签名和可恢复函数身份；不修改目录或局部副本签名，不手工创建 bind data。不可变 NativeNamedStructBinding 只保存名字表达式快照、求值名字、字段计算类型及返回类型，不保存连接/bind data。改写名字或字段类型后旧证明不再有效；返回 Schema 的顺序/精确名称/类型逐项校验，绑定事实参与结构身份，避免树改写丢掉新增证明。Task 局部编译只将值表达式交给原生 struct_pack，字段 metadata 沿 TypeAnnotations 保留；没有 C++ 行构造、值 serde 或普通算子间物化。

实际读取固定 DuckDB 2.0.0 的 `src/function/scalar/struct/struct_pack.cpp`、`src/function/function_binder.cpp` 及 FunctionBinder 头文件。原生 struct_pack 的绑定、VariableReturnBindData、SPECIAL_HANDLING、向量引用和空 struct kernel 复用引擎实现。`catalyst_named_struct` 验证真实原生批次、字段 NULL、常量及空 struct、计算得到的名字、metadata→GetStructField→Alias、flatten、新绑定树改写和改名/改类型失效；不是完整 PG/Task 接线证明。

**已承接的字段命名差异**：Spark 允许重复/空字段名，而固定 DuckDB LogicalType.Verify 的具名 STRUCT 分支禁止大小写等价的重复名字并约束空名字布局。普通唯一非空名字通过 FunctionBinder 的目录具名参数接口调用原生 struct_pack；重复或含空名时改用原生 row，得到合法 TUPLE，所有逻辑名字在 TypeAnnotations 中按 ordinal 承接。此前只通过 release kernel 的重复具名 STRUCT 路径已被替换；不能以该次成功证明它满足引擎 debug 合同。没有修改目录共享函数、直接调用 kernel 或手造 bind data。

实际核读固定 function.hpp、function_binder.cpp 的参数/类型解析、ResolveFunction、回调与 BoundFunctionExpression 创建，以及 types.cpp 的 LogicalType.Verify、STRUCT/TUPLE 构造和 struct_pack.cpp 的两种原生绑定/构造。GetStructField 默认打印与 ExtractValue 解析读取逻辑附件，执行按 ordinal；原始 native TUPLE 无显式逻辑注释时仍沿用引擎显示名。schema 兼容检查递归比较有效逻辑名字，忽略 metadata/NULL 性；不会把空名字退化为 element1 后仍当作相同 Schema。

`catalyst_named_struct` 增加完全重复/大小写等价名字、混合空名字、全空名字、标点/Unicode/零字节、原生复制以及新 DuckDB 实例重绑；逐 ordinal 比较真实值，不以名字去重，重复名字的按名访问继续报歧义。新增副本/重绑验证只覆盖表达式原生定义，不证明完整 Task 的跨实例恢复或全部类型/环境。测试显式核对新 TUPLE 的原生字段全为空，尚未运行 DuckDB debug 构建。[ConstantFolding 的字面量注释合同](catalyst-rules.md#constantfolding)已接入独立验证，重复/空名 TUPLE 的折叠组合、PG/结果协议以及完整 Task 接线仍须后续闭合；不能据这些局部测试宣称整个框架迁移完成。

[AliasHelper](../../modules/query/catalyst/src/expressions/alias_helper.cpp)现有 `trim_aliases`/`trim_non_top_level_aliases` 保留固定源码全部分支：一般 Alias/MultiAlias 递归删除；CreateNamedStruct 的直接 Alias 孩子 metadata 非空时保留此 Alias，仅 trim 其孩子；顶层 Alias 保留 name/ExprId/qualifier/有效 metadata/nonInheritableMetadataKeys，顶层 MultiAlias 保留名字。仅普通表达式孩子递归，不进入子查询所持 LP。`catalyst_alias_helper` 补充上述各分支及明确空 metadata；上游未找到独立 AliasHelper suite，断言从固定完整源码及 NamedExpressionSuite metadata 用例推导。[CleanupAliases](catalyst-rules.md#cleanup-aliases)已接入 Unpivot/对象分类等完整分支，并由真实 Analyzer 原 Cleanup FixedPoint 工厂消费。读会话中的位置见[分析批次](catalyst-rules.md#analyzer-default-batches)。


<a id="native-callable"></a>
## 原生 unary callable 定义

[NativeScalarCallable](../../modules/query/catalyst/include/lemo/catalyst/expressions/native_callable.hpp)是 Spark 对象 LP 中 Any=>Any 的后端描述适配：不可变 callsite ExprId、参数/结果 AnnotatedType、debug 名、确定性/异常事实及结构身份。没有执行 API，也不把 func 当普通表达式孩子。[catalyst_callable](../../modules/query/native_planning/src/catalyst_binding/catalyst_callable.cpp)在上层 lemo_catalyst_duckdb 绑定原生 scalar function 的输入槽 0；仅保存引擎 BinarySerializer 表达式定义，恢复时由新连接的引擎反序列化/重绑。独立绑定产生新 callsite，节点复制保留原身份。

原生快照服务已归 duckdb/expression_definition.hpp/.cpp 与 lemo_duckdb_semantics；沿用已有版本/build/大小限制/完整消费及恢复后属性检查，不依赖旧全局 planner。实际读取 DuckDB 2.0.0 BinarySerializer/Deserializer、BoundFunctionExpression.Serialize/Deserialize、FunctionSerializer 调用点及 setseed 注册；引擎拥有函数定义和 bind data 的序列化/恢复，不建立 C++ value codec。底层仅能恢复引擎支持且目标环境已注册的定义；尚无任意 UDF 部署/版本兼容协议，也不能据此宣称完整 Task 恢复完成。

[catalyst_callable_cleanup](../../modules/engine/duckdb/tests/callable_cleanup_test.cpp)销毁原 DuckDB 实例后，在新实例恢复 abs(INTEGER)，由原生 ExpressionExecutor 核对负数/NULL/正数；另测 missing function 拒绝、callsite 身份及 setseed 的 volatile 元数据。没有 C++ 函数求值或普通算子间导入/导出。结果的复杂 Schema 注释目前未知，不能伪造为空事实。


<a id="alias-resolution"></a>
## AliasResolution 与显示名前置

固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的对应关系如下；按项记录规划合同与接线边界，定义和静态断言不等同于运行验证。

| 固定源码及类 | C++ 对应 | 采用机制与必要适配 | 测试依据 |
|---|---|---|---|
| analysis/AliasResolution.scala，AliasResolution 全对象 | [alias_resolution.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/alias_resolution.hpp)、[实现](../../modules/query/catalyst/src/analysis/alias_resolution.cpp) | hasUnresolvedAlias、assignAliases 的 UNRESOLVED_ALIAS 底向上剪枝及 resolve 全部判断顺序；没有自行执行值计算 | 固定完整实现推导；AnalysisSuite 的 current_date/current_timestamp 自动命名组合仅作使用背景，未运行 |
| expressions/namedExpressions.scala，PrettyAttribute | [named_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/named_expression.hpp)、[pretty_attribute.cpp](../../modules/query/catalyst/src/expressions/pretty_attribute.cpp) | 只用于无引号打印；AttributeReference/PrettyAttribute 承接 native type，其余 Attribute 用 SQLNULL；nullable=true，其余身份/变更操作拒绝 | 完整 source 合同推导；固定 Catalyst/core 测试未找到独立直接调用 |
| expressions/generators.scala，GeneratorOuter | [generators.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/generators.hpp) | 实际 Generator + UnaryLike 单继承树；Schema 委托、resolved 恒 false、替换孩子必须仍为 Generator；行生产由 DuckDB 后续执行 | 完整 source 合同推导；没有执行 Explode/对象行生成 |
| expressions/Expression.scala，RuntimeReplaceable/InheritAnalysisRules | [runtime_replaceable.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/runtime_replaceable.hpp) | replacement 委托类型/NULL 性/规范化；InheritAnalysisRules 只有 replacement 是普通孩子，parameters 供 flatArguments/SQL 打印；C++ 注释附件随 replacement 类型传递 | 固定全文与当前组合夹具；Left/Right 的私有原生 replacement、真实 ReplaceExpressions 前后及常量值断言源码已接，未运行；其它 wrapper/完整组合仍未闭合，见 [LP-BOUND-71](planning-kernel.md#bound-left)/[72](planning-kernel.md#bound-right) |
| util/package.scala，usePrettyExpression/toPrettySQL；Cast.scala，USER_SPECIFIED_CAST | [pretty_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/util/pretty_expression.hpp)、[实现](../../modules/query/catalyst/src/util/pretty_expression.cpp)、[Cast](../../modules/query/catalyst/include/lemo/catalyst/expressions/cast.hpp) | 保留 Attribute、string/numeric/NULL Literal、GetStructField、GetArrayStructFields、InheritAnalysisRules、非用户 Cast 分支和自顶向下改写；用户 Cast 用同名 Unit tag（C++ monostate）承接 | 固定源码及当前类型范围的组合断言，未运行 JVM suites |

AliasResolution 优先返回孩子 NamedExpression，随后处理已就绪的 GeneratorOuter 内部 generator，再等待其他未解析孩子；一般 Generator 变为 MultiAlias(Nil)。Cast(NamedExpression) 用孩子名，纯 ExtractValue/Literal/Attribute 组成的提取用 pretty SQL，这两者均优先于自定义名字函数；函数优先于 Literal 名字。其余表达式生成新 Alias 并显式写入字符串 metadata `__autoGeneratedAlias="true"`，不是布尔值；普通 Literal 不带该标记。现有 NamedExpression 的 ExprId 和 metadata 不被重新生成。复杂提取含其他运算时不误判为 extractOnly。

PrettyAttribute 只移植打印占位合同，不是可绑定列；exprId、qualifier、newInstance、withName/Type/Metadata 等均抛错。toPrettySQL 的原生字面量格式仍由 DuckDB Value 提供，不复制 Spark 数值类型域。RuntimeReplaceable/InheritAnalysisRules 已按固定全文定义实际基类，canonicalized 委托 replacement，参数打印通过可覆盖 makeSQLString，不把参数误作分析孩子；[Left](planning-kernel.md#bound-left)/[Right](planning-kernel.md#bound-right) 已接双参数 wrapper、私有原生 replacement 及既有 ReplaceExpressions 消费，补了前后门禁与常量值断言源码，未编译或执行；其它 wrapper、类型/环境/组合与执行覆盖仍须逐项核对，不据此宣称整个 RuntimeReplaceable 家族完成。NativeFunctionExpression 的 NonSQL 诊断分支使用独立的三字段 PrettyFunctionExpression 展示占位，见[展示合同](#pretty-function-expression)；usePrettyExpression 对 PythonUDAF 沿既有诊断适配返回 PrettyAttribute，不据此宣称整个 util/package.scala 已迁入。

[catalyst_alias_resolution](../../modules/engine/duckdb/tests/alias_resolution_test.cpp)覆盖占位拒绝/复制、具名与未解析孩子优先级、两种 Generator 路径、空 MultiAlias、真实 DuckDB Cast 绑定及用户 tag 保留、struct/array 字段名称、extractOnly、回调顺序、metadata 类型、fresh ExprId、嵌套底向上解析，以及 RuntimeReplaceable 的参数/分析孩子分离、原生 Schema 注释、规范化语义相等和自定义打印。GeneratorFixture 仅提供 Schema，不执行行生成；没有完整 ResolveAliases/Analyzer、PG 或 Task 验证。已核读 Analyzer.ResolveAliases 的 Aggregate/Pivot/Unpivot/Project/CollectMetrics 分支及 collation 前置调用；[Pivot 描述](catalyst-logical-plan.md#pivot-node)与 [ResolveAliases 独立规则及 collation 次序](catalyst-rules.md#resolve-aliases)已另行接入；读会话将 [CollationRulesRunner](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_settings.cpp) 传给 ResolveAliases，适用范围见[分析批次](catalyst-rules.md#analyzer-default-batches)。

全图迁移隔离分支已适配上述Alias原完整消费者：真实节点与Schema-only Generator夹具经NodeFactory创建；RuntimeReplaceable夹具打印参数以Member列表追踪，replacement继续沿原Unary孩子合同，未把打印参数改作分析孩子。AliasFunction确切PlanningClosure捕获owner内计数对象，PrettyAttribute等占位仍走真实实现。保原41处check调用（含辅助函数）、11处rejects调用和全部原字符串/输出预期；未改命名优先级、ExprId、metadata、打印或产品生成/计算支持域。首轮仅Alias夹具将临时CurrentAccess传入要求左值的闭包工厂导致编译失败，零测试执行；605d66125改用当前frame的access变量，未改产品机制。不替代完整注册核对或独立审查。

<a id="lambda-primitives"></a>
## Lambda 基础节点与词法引用

[lambda_function.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/lambda_function.hpp)与[实现](../../modules/query/catalyst/src/expressions/lambda_function.cpp)移植固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 expressions/higherOrderFunctions.scala 中 UnresolvedNamedLambdaVariable、NamedLambdaVariable、LambdaFunction 和 identity/freshVarName companion 合同。[HigherOrderFunction/ArrayTransform 规划机制](#higher-order-functions)已另行接入；[ResolveLambdaVariables](catalyst-rules.md#resolve-lambda-variables)已接入，ArrayTransform 的[局部原生执行](#array-transform-native)另有组合验证，不能据基础节点宣称所有高阶函数已可执行。

| 固定类/接口 | 保留的规划合同 | 必要后端适配 |
|---|---|---|
| UnresolvedNamedLambdaVariable | 原始 nameParts；仅含点的名字段包反引号；resolved=false；exprId/type/NULL 性/qualifier/toAttribute/newInstance 拒绝；LAMBDA_VARIABLE；全局原子 freshVarName 计数 | 原名按 UTF-8 字符串保存；C++ 无值求值接口；无独立名字解析器捷径 |
| NamedLambdaVariable | name/type/nullable/ExprId 与 value identity；toAttribute 同 ExprId、空 root metadata/qualifier；references 包含自身；普通复制保留身份，newInstance 同时刷新 ExprId 与 value identity | DuckDB 原生类型及递归注释；Spark AtomicReference[Any] 在规划层只保留不透明 LambdaVariableIdentity，里面没有 Any/Value/行数据。实际可变值及 lambda 参数槽由后续 Task 内 DuckDB 绑定和执行持有 |
| LambdaFunction | 普通 children=function ++ named arguments；hidden 参与身份；bound 只检查参数，resolved 仍检查函数体；类型/NULL 性委托函数体；resolved 时 references 减去参数引用，未 resolved 时保留默认引用；LAMBDA_FUNCTION | 只做树、Schema 与完整 ExprId 的集合操作，不调用 C++ lambda kernel；类型注释随函数体传递 |
| LambdaFunction.identity | 单例使用同一个未解析 id 变量作函数体及唯一参数，hidden=false | 不提前绑定、分配实际值或执行 |

词法引用使用完整 ExprId（含 process UUID），与执行单元 identity 分开：相同 ExprId 的不同对象副本仍视作局部引用；其变量实例归一化属于上游 HigherOrderFunction.functionsForEval，ArrayTransform 的实际值由[原生 lowering](#array-transform-native)交给 DuckDB；二者均不在规划树中存放运行值。显式空 value identity 保留给固定源码规范化路径，不以此提供可求值的变量。局部原生槽位不成为 Task wire protocol，也不把 token 地址序列化为跨进程身份。

实际核读固定 higherOrderFunctions.scala 上述节点全文，以及 HigherOrderFunction 的 bind/functionsForEval/canonicalized、SimpleHigherOrderFunction 和 ArrayTransform 依赖；ResolveLambdaVariablesSuite 的 simple/nested/hidden、重名和参数数量错误场景已读取，作为后续规则目标，未运行其 JVM Analyzer。固定 HigherOrderFunctionsSuite/ResolveLambdaVariablesSuite 未找到三个基础节点完整字段及引用合同的独立直接断言，当前测试从完整源码推导。

[catalyst_lambda_function](../../modules/query/catalyst/tests/lambda_function_test.cpp)覆盖未解析字段拒绝/nameParts、原子并发名字、native 类型与嵌套 Schema、toAttribute/reference、复制/hash/newInstance/value identity、hidden、普通 children 顺序、bound/resolved 分离、捕获减法/嵌套作用域/完整 UUID 及 identity 单例。仅为规划合同 UT；没有执行 Spark eval/CodegenFallback、DuckDB lambda kernel、ResolveUnion 的数组补列、PG SQL 或完整 Task。


<a id="higher-order-functions"></a>
## HigherOrderFunction 与 ArrayTransform / TransformValues 规划机制

[永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/higher_order_functions.hpp)与[实现](../../modules/query/catalyst/src/expressions/higher_order_functions.cpp)以固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 higherOrderFunctions.scala 为底稿，移植 HigherOrderFunction、SimpleHigherOrderFunction、ArrayBasedSimpleHigherOrderFunction、MapBasedSimpleHigherOrderFunction 的规划职责及 ArrayTransform 描述；[TransformValues](#transform-values-native)现已沿同一基类接入；运行 eval/nullSafeEval/CodegenFallback 属 DuckDB 执行接缝，未移入 C++。

| 固定合同 | C++ 对应及已保留机制 |
|---|---|
| arguments/argumentTypes/functions/functionTypes/inputTypes | 实际节点分类与原生输入要求；参数类型和函数类型顺序拼接；nullable 仅由普通 arguments 决定；argumentsResolved 单独缓存 |
| HigherOrderFunction.resolved | 普通 arguments 已解析且每个 function 为已解析的实际 LambdaFunction，不把 checkArgumentDataTypes 结果偷偷加入该谓词；输入类型合法性另行检查 |
| bind/bindInternal | 在原 Origin 下调用 binder，复制 tags；ArgTypes 使用原生 AnnotatedType + NULL 事实，返回实际同族节点；空 C++ 回调/结果拒绝 |
| functionsForEval | 依据完整 ExprId 将函数体中独立实例化的 NamedLambdaVariable 换成 arguments 内实例；保留 captures 并缓存；未实现 C++ 求值单元 |
| canonicalized | 按 functions 中遍历出现的每个 NamedLambdaVariable 递增序号，同 ExprId 后出现者覆盖映射；按源 transformUp，名字改 none、新编号、value identity 为空，随后规范化 cleaned children，再在原节点 withNewChildren |
| SimpleHigherOrderFunction | argument/function 对应 BinaryLike left/right；单项 arguments/functions/types；functionForEval 取归一化函数体 |
| ArrayTransform | 一个元素参数或恰好两个参数时增加非空 INTEGER index；其他 arity 仍传一个元素参数交 binder 校验；保留 elementVar/indexVar 一起解析的惰性元组、实际类型 getter 与复制，读取其中任意一个都校验整个元组；HIGH_ORDER_FUNCTION intrinsic pattern，nodeName=transform |

必要后端适配：NativeInputType 增加原生 LIST/ARRAY 与 MAP 家族，未复制 Spark 数据类型系统；原生固定 ARRAY 与 LIST 都可作为数组输入，结果为 native LIST。元素类型与递归注释来自 native argument，未知 containsNull 保守 true；结果 containsNull 来自函数体 nullable，嵌套注释随函数体承接。索引参数当前保留固定规划合同的 native INTEGER；其与执行引擎的 BIGINT 参数表示由下述原生桥适配。

实际核读固定 HigherOrderFunctionsSuite 的完整 ArrayTransform 数字/字符串、index、NULL 输入、嵌套数组执行场景；当前局部执行验证见下文，未运行 JVM eval。另核读固定 DuckDB 2.0.0 的 list_transform.cpp、lambda_functions.cpp 的 BindBinaryChildren、ListLambdaBind、ListLambdaPrepareBind、ExecuteLambda、index_offset 及 BoundLambdaExpression。引擎负责 LIST/ARRAY 转换、lambda bind data、captures、NULL/空列表、向量循环与中断；其 index 类型为 BIGINT，默认一基，在 SPARK dialect 下零基。原生桥保留 INTEGER 规划参数，以原生表达式适配索引并处理闭包/恢复，不修改调用者 dialect；完整查询级 BindingEnvironment 和 Task 交接仍待接通。

[catalyst_higher_order_functions](../../modules/query/catalyst/tests/higher_order_functions_test.cpp)覆盖 argument readiness/NULL 性、独立类型检查、真实函数分类、绑定参数/Origin/tags、单参数/双参数/异常 arity、hidden binder、未知附件、native ARRAY 输入、functionsForEval 副本归一化及缓存、规范化重复序号/清空身份/语义相等、未解析输入和非法回调。bind_fixture 是结构测试，不是完整 ResolveLambdaVariables；未执行原生 kernel、Spark JVM suite、PG SQL 或 Task。[ResolveUnion 完整递归改写](catalyst-rules.md#resolve-union)已另行接入并组合原生闭包验证，完整 Analyzer/Task 仍待接通。


<a id="array-transform-native"></a>
## ArrayTransform 的局部原生编译与恢复

[CatalystExpressionCompiler](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)为每次 compile 建立独立词法帧，在 BindReferences 冻结查询输入后，使用完整 ExprId 区分局部参数和外层变量。ArrayTransform 编译 argument 及 functionsForEval 归一化后的 body；局部元素槽位由原生参数数决定，捕获的输入列/外层参数按身份去重，逐层追加为 DuckDB 函数 children。没有通过名字重新解析，也没有规划器中的逐元素循环。GetArrayItem 在 lambda 内使用当前原生槽位布局，包括引擎 BIGINT index 和捕获；不误用根输入 Schema。

独立 [lambda.cpp](../../modules/engine/duckdb/src/lambda.cpp)构造真实 BoundLambdaExpression，由原生 list_transform 的 bind callback 创建 bind data；再按固定 ExpressionBinder 的方式追加 captures。单参数布局为 element/captures，双参数为 BIGINT index/element/captures；当前私有帧将完整ExprId映射到owned native parameter expression，Array保留上述物理布局，Map两变量可映射同一entry投影；绑定前核对 body 引用范围和类型，已绑定的内层 lambda 保留自己的作用域。计算、NULL/空列表、选择向量、结果内存均由引擎负责。捕获外层 index 时捕获适配后的 INTEGER 表达式，不重复减一。

带索引的 ArrayTransform、ArrayFilter 和 ArrayJoin 内部用于分隔符的索引共用[标量实现选择](planning-kernel.md#查询语义环境的固定与执行交接)。DuckDB 2.0.0 的 `extension/core_functions/lambda_functions.cpp` 在 LambdaExecuteInfo 中按连接设置确定 index_offset。默认模式从 1 开始，适配器先减一再转 INTEGER。SPARK 模式从 0 开始，只需转 INTEGER。引擎适配层一次返回实际构造的表达式和适配方式。普通单参数 Lambda 不生成索引。

实际核读 Spark 固定 higherOrderFunctions.scala 的 ArrayTransform、HigherOrderFunctionsSuite 对应测试；DuckDB 固定 v2.0.0 的 list_transform.cpp、lambda_functions.cpp、bind_lambda.cpp、bind_function_expression.cpp 的 capture 交接，以及 lambda_scope.test、transform_with_index.test。语言/执行差异是把 Spark 的 eval/value cell 改为完整原生表达式；未移植 Spark 计算循环，也不增加普通算子物化或 Gather。原生其他高阶函数不在本次支持范围。

内部 NativeExpressionSnapshot v3 在恢复原生表达式前核对版本、构建及版本化语义环境，再验收类型/属性与完整载荷；旧 v1/v2 和环境不符均拒绝。callable 相等包含环境载荷。设置集、连接固定、Task 交接与剩余范围统一见[查询语义环境](planning-kernel.md#查询语义环境的固定与执行交接)，不由局部 lambda 恢复推导完整 BindingEnvironment/UDF/扩展部署能力。

[native_lambda](../../modules/engine/duckdb/tests/native_lambda_test.cpp)只链接语义库，验证原生元素/外部捕获、NULL/空列表、嵌套作用域、两种 dialect 的索引、独立实例恢复及错布局/类型/版本/环境拒绝。[catalyst_array_transform](../../modules/engine/duckdb/tests/catalyst_array_transform_test.cpp)组合真实 ResolveLambdaVariables/RuleExecutor、BindReferences、编译器和原生 ExpressionExecutor，覆盖局部遮蔽、隐藏 lambda、逐层输入捕获、外层 index 捕获、重复捕获、lambda 内数组索引、完整 UUID 的游离变量拒绝、原生产实例销毁后的恢复、固定 ARRAY/字符串、5,000 元素跨批次及重复选择向量。该入口还对照两种方言的实现标识、原始槽值、带索引过滤、首项分隔符及恢复。引擎层的 `engine_contract` 验证非零槽号和连接设置重置。它们证明局部表达式组合，不代表完整 Analyzer、PG SQL、分布式 Task 或整套高阶函数已完成。


<a id="union-schema-annotations"></a>
## 集合补列的类型附件

Literal 增加带显式 TypeAnnotations 的构造，值仍是 DuckDB Value；单参数构造保留原先 native_empty 合同。固定 Spark literals.scala 的 Literal(value,dataType) 将完整类型纳入相等/hash；这里对原生值表示之外的字段名/metadata/NULL 附件同样比较、hash 并随 clone 保留。ResolveUnion 补入的 typed NULL 使用目标附件，尤其不能丢掉原生 TUPLE 对应的逻辑字段名或嵌套结构事实；不增加 C++ 常量计算。

DataType.equalsStructurallyByName 对应 same_type_structure_by_name：按数组元素、Map 键/值、struct 的字段名和顺序递归；忽略叶子计算类型、NULL/metadata；不同类型家族按源默认 true，兼容性留给后续规则。原生 LIST/固定 ARRAY 同属数组结构家族，维度/计算类型转换不在此 helper 中决定。

ComplexTypeMergingExpression 的附件合并消费真实结果分支：If 只取 true/false，CaseWhen 只取分支值/ELSE，Coalesce 取全部孩子；不把 BOOLEAN predicate 混入结果 Schema。原生计算类型仍须先相同，再由已有 merge_common_type_annotations 处理递归 NULL 事实与复杂字段附件；unknown 保留 unknown。该前置承接固定 Expression.scala 的 ComplexTypeMergingExpression 和 TypeCoercion.findCommonTypeDifferentOnlyInNullFlags，使 ResolveUnion 的整体 NULL struct guard 保有原生绑定后的 Schema。


<a id="transform-values-native"></a>
## TransformValues 的永久节点、原生词法映射与Task

固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `higherOrderFunctions.scala:974–1009`、HigherOrderFunction基类与 `HigherOrderFunctionsSuite.scala:540–609` 已实际核读。[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/higher_order_functions.hpp)及[实现](../../modules/query/catalyst/src/expressions/transform_values.cpp)保留MapBasedSimpleHigherOrderFunction、argument/function、两参数绑定 `(keyType,false)/(valueType,valueContainsNull)`、Map原key类型及递归附件、lambda决定的value类型/附件/nullable、普通argument决定外层nullable。variables惰性整体校验恰好两个NamedLambdaVariable；functionsForEval、canonical、Origin/tag和复制沿原HOF，不保存JVM value cell或C++运行值。

[真实compiler](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)在同一编译期词法帧中，以完整ExprId映射owned native expression：Array继续element与原zero-based index投影；Map的key/value各为同一STRUCT entry物理槽0的字段投影。捕获从物理slots尾部追加，编译body前固定physical parameter count（Map为1，不误用逻辑变量数2），继续按完整身份去重并逐层连parent。帧只存在于compile期间，published native lambda/body/captures由DuckDB owned expression持有；未新增公共scope服务、Task wire或计算引擎。

Native计算为 `map_entries(argument) → list_transform(entry → struct_pack(key, body)) → map_from_entries`。argument每行一次，lambda每entry一次，NULL/empty map不执行body，NULL value仍进入lambda；key与entry顺序保持。实际核读固定 DuckDB **2.0.0** `map_entries.cpp`、`map_from_entries.cpp`、`lambda_functions.cpp/list_transform.cpp` 与既有lambda bridge；map_from_entries会验证非NULL/唯一key，适用输入是有效原生MAP，不宣称完全零拷贝或性能收益。所有向量循环、内存与值生成仍由引擎承担，没有普通算子间物化、C++逐行转换或新provider。

没有改产品或删除拒绝，旧三项制品未变按范围复用，不称一次四项全绿。

[专属测试](../../modules/engine/duckdb/tests/transform_values_test.cpp)覆盖Node/递归附件/NULL/身份、真实lambda解析/hidden/arity/重复名、完整ExprId/type/游离作用域、源数字/字符串/类型变化、map↔array嵌套/shadow/capture/outer index（默认及SPARK模式）、NULL map/empty/NULL value、5000-entry反向key与选择向量、新实例snapshot恢复/dialect拒绝。真实native测试worker probe在ExpressionExecutor和Project Task/计划serde分别验证4行argument调用4次、3个entry body调用3次及首个错误透传不重试。测试中的解析后scalar绑定只复用既有native binder，不代表完整Analyzer已装配。

**原owner待办：** NormalizeFloatingNumbers的generic map递归尚未调用该节点；[规则owner](catalyst-rules.md#normalize-floating-numbers)继续维护完整分支/资格。PG/SQL function registry与默认生产Session/Planner/Task链、所有MAP类型/collation/平台及多Worker边界未由本批证明；更广泛函数/类型留原owner，不把结构+Task夹具称整模块闭合。

## Collection constructors and Size

[CreateArray/CreateMap](../../modules/query/catalyst/include/lemo/catalyst/expressions/complex_type_creator.hpp)、[构造器实现](../../modules/query/catalyst/src/expressions/collection_creators.cpp)及 [Size](../../modules/query/catalyst/include/lemo/catalyst/expressions/collection_operations.hpp)按固定 Spark 4.0.1 `complexTypeCreator.scala`、`collectionOperations.scala` 的对应完整定义移植描述层。已核读 ComplexTypeSuite 的两个构造器案例，以及 CollectionExpressionsSuite 的 testSize、现代/legacy NULL 与不支持输入案例；[MapKeys/MapValues](#map-keys-values) 已另外接入；其余集合函数及 JVM ArrayData/MapBuilder/codegen 不由本节覆盖。

CreateArray 保留有序 children、逐元素 foldable、容器非 NULL、相同输入类型检查和空集合默认类型快照。CreateMap 保留交错 key/value children、keys/values 两个视图、奇数参数的结构化错误、分侧类型检查、惰性 MAP 类型和 stateful 描述复制。计算类型使用 DuckDB LIST/MAP；已绑定输入必须类型一致，隐式转换仍由原生类型绑定阶段插入。嵌套 NULL/metadata 通过 TypeAnnotations 合并；类型冲突不制造单 task 或另一套类型提升表。空集合的 useStringTypeWhenEmpty 为调用者捕获的显式参数，默认 false；会话配置消费仍未接通。

Size 保留 INTEGER 返回类型，NULL 输入统一返回 NULL；旧legacySizeOfNull字段及-1路线已移除。ExpectsInputTypes 使用 NativeInputType.one_of 描述 Array/Map 输入族，覆盖 DuckDB LIST/固定 ARRAY/MAP；不接受普通标量。长度通过原生 cardinality，再以 DuckDB CAST 转成 INTEGER；子表达式只执行一次，长度溢出沿原生转换报错，未通过大于 INT32_MAX 的实物集合验证。

[原生编译器](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)将数组降为 list_value、Map 的两侧降为原生 LIST 后调用 map()，空 VARCHAR 配置采用原生 CAST；没有 C++ 逐行构造、复制集合内容或额外物化。已核读固定 DuckDB 2.0.0 的 list_value.cpp、map.cpp 和 cardinality.cpp 的绑定、向量化执行及异常路径。Map 的键域与 NULL/重复键异常服从 DuckDB；不复刻 Spark MAP_KEY_DEDUP_POLICY、ArrayBasedMapBuilder 或 Spark 对 MAP/VARIANT 键域的独立限制。DuckDB map() 标为 fallible，因此 CreateMap 不发布 Spark NoThrow 标记，throwable 保守为 true；真实计算状态仍由 DuckDB executor 管理。Size 的 INTEGER 转换也保守为 throwable。上层规则不能仅凭集合长度已知就消除尚未证明安全的原生计算。

[collection_creators_test.cpp](../../modules/engine/duckdb/tests/collection_creators_test.cpp)验证原生 SQL 对照、数字/字符串/空集合/NULL、重复与 NULL 键错误、参数与类型门禁、嵌套类型注解、批次构造与提取/长度组合、配置复制和 stateful freshness。该独立模块不证明 PG adapter、完整 Task 或集群接线；[ConstantFolding 独立消费](catalyst-rules.md#constantfolding)已接入；[集合提取值简化](catalyst-rules.md#simplifyextractvalueops)已独立消费；[CollapseProject 独立规则](catalyst-rules.md#collapseproject)已接入，完整优化批次仍待闭合。



<a id="current-collection-policies"></a>
### ArraySort、ArrayInsert、ArrayExists 与 MapFromEntries：固定当前集合策略

ArraySort比较器返回NULL时固定报错；空数组、单元素和NullType元素的既有跳过规则保持。旧allowNullComparisonResult字段、原生可选参数与[DuckDB0017补丁](../../patches/duckdb/0017-lambda-comparator-list-sort.patch)中的恢复标志已移除；当前绑定仅接收list/lambda，捕获槽位沿[right,left,captures...]传递，保留稳定有界归并、错误传播、内存记账及中断检查。旧模式不再作为恢复候选。

ArrayInsert固定使用当前负索引规则：-1在末尾追加，负索引超出左边界时补有类型NULL，位置0拒绝；ArrayAppend/ArrayPrepend沿同一原生绑定分别追加/前置，保留数组→位置→item的NULL短路及NULL item。旧negativeIndexInArrayInsert配置、节点字段及原生可选分支已移除。

ArrayExists固定使用三值逻辑：空数组为FALSE，NULL数组为NULL；谓词没有TRUE但出现UNKNOWN时为NULL。原生reducer保留输入/已到达谓词的单次求值和短路，ArrayForAll继续通过De Morgan复用；旧二值开关及COALESCE(FALSE)路线已移除。ReplaceNullWithFalseInPredicate不重写ArrayExists的UNKNOWN函数体。

MapFromEntries固定规范化浮点键，包括将-0.0统一为+0.0，重复键策略仍独立保留EXCEPTION/LAST_WIN。NULL entries先使整行结果为NULL，非NULL entry中的NULL key报错；空输入返回空MAP，NULL输入返回NULL。输出是普通Native MAP。DuckDB补丁[0026](../../patches/duckdb/0026-map-key-policy-and-construction.patch)仅保留原生构造与重复键处理，不再增加SparkLegacyFloat类型、Arrow map_key_policy元数据或类型序列化扩展；本项目不保留旧模式恢复能力。函数的绑定/恢复仍校验输入、输出、key表达式和重复键策略，所有逐行构造及键处理都在DuckDB内执行。

[CurrentCollectionPolicies](../../modules/engine/duckdb/tests/collection_creators_test.cpp)新增负索引、NULL item、位置0、符号零、重复键/NULL key及空输入断言；[EngineContract](../../modules/engine/duckdb/tests/engine_contract_test.cpp)保留量词UNKNOWN/空/NULL、比较器NULL拒绝及捕获槽位断言，[规则测试](../../modules/query/catalyst/tests/replace_null_predicate_test.cpp)保留UNKNOWN函数体。旧配置注册拒绝见[SQLConf测试](../../modules/foundation/configuration/tests/sql_conf_test.cpp)。本次仅源码及隔离静态审查，未编译、未运行上述测试；补丁变化需由正式准备入口生成匹配依赖，既有缓存未修改。

<a id="map-keys-values"></a>
### MapKeys / MapValues

[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/collection_operations.hpp)及[类型/注释实现](../../modules/query/catalyst/src/expressions/collection_operations.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `collectionOperations.scala:190–210,480–500`。实际核读两个类全文及 `CollectionExpressionsSuite:105–116` 的普通、空和 NULL Map 场景。保留 UnaryExpression/ExpectsInputTypes、MAP 输入族、nullIntolerant、child nullable/foldable/deterministic、prettyName 和复制身份；不增加隐式转换或 SQL 文本特例。

计算类型为 native LIST(keyType/valueType)，嵌套 key/value 的 TypeAnnotations 按位置保留。源码 ArrayType(keyType/valueType) 采用默认 containsNull=true，因此结果数组元素仍保守可空；不能因 Map key 不可为 NULL 或 valueContainsNull=false 就擅自强化该输出证明。未知嵌套注释仍为未知，不通过 C++ 另建计算类型。

[原生编译器](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)直接绑定固定 DuckDB v2.0.0 的 map_keys/map_values。已核读 `extension/core_functions/scalar/map/map_keys_values.cpp`：向量实现复用 map 子向量与有效位，两个函数均 SetFallible，因此节点 throwable 保守为 true；没有迁入 Spark keyArray/valueArray 的 JVM 执行或 C++ 行计算。节点只接受已定型 MAP，裸 SQLNULL 的类型补齐属于后续 Analyzer/adapter 合同。

[collection_creators_test.cpp::map_parts](../../modules/engine/duckdb/tests/collection_creators_test.cpp)在既有 catalyst_collection_creators 中验证 NULL/空/NULL 值/嵌套 Struct、两个节点不同身份、复制与换子后类型/引用、完整字段注释、非法标量拒绝，以及非法重复/NULL Map key 的原生错误不被包装消除。真实 DataChunk flat/dictionary 输入含重复选择与 NULL，逐行对照 DuckDB SQL 结果；常量路径通过已有原生 compiler/evaluator。固定 DuckDB 对应 map tests 作为其向量/NULL 能力来源；同后端 SQL oracle 是编译接线对照，不是 Spark JVM 执行对照。未运行上游 suites，未证明默认函数注册、完整 Task、PG SQL 或分布式执行。


### Reverse 的 PG 文本接线

标准 [Reverse](../../modules/query/catalyst/include/lemo/catalyst/expressions/collection_operations.hpp)
保源 ImplicitCastInputTypes 标记，可携带专用原生定义，保一元孩子、child 类型/annotations、NULL 性和复制身份。
[LP-BOUND-73](planning-kernel.md#bound-reverse) 的 PG 文本入口采用固定 DuckDB ReverseFun
的字素簇规则；现有无定义的 Spark 码点/数组 adapter 保持独立路径。定义由 GC Member
跟踪并参与身份，不能把已绑定节点换子或规范化成码点语义；两 read/类型探针/编译器
认证私有资格。已补值/组合字符/连续反转/NULL/错误/行槽/子查询与伪造拒绝断言源码，
未编译、未执行，不表示集合函数家族或 PG 执行已验。实际上游与剩余边界见同一 owner。

## UpdateFields and field operations

[StructFieldsOperation/WithField/DropField/UpdateFields](../../modules/query/catalyst/include/lemo/catalyst/expressions/update_fields.hpp)及[实现](../../modules/query/catalyst/src/expressions/update_fields.cpp)按固定 Spark 4.0.1 `complexTypeCreator.scala` 中对应定义移植；已全文核读这四个类、UpdateFields companion/helper、OptimizeWithFieldsSuite 和 complexTypesSuite 中基础/嵌套 UpdateFields、同源/异源字段提取与多输出案例。[SimplifyExtractValueOps](catalyst-rules.md#simplifyextractvalueops)已接入独立规则和原生对照；[OptimizeUpdateFields / ReplaceUpdateFieldsExpression](catalyst-rules.md#optimize-update-fields) 已接入源规则及专属两规则测试批次，Optimize并进入[Substitution六规则](catalyst-rules.md#substitution-batch)部件；其余默认分析/优化批次仍待完成。

操作节点为真实 Expression 孩子：WithField 保持一元 valExpr，DropField 是叶；两者 Unevaluable/nonfoldable，dataType/nullable 均拒绝单独读取。WithField 替换所有匹配字段、保留原位置，未匹配时追加；DropField 删除所有匹配字段。已有字段的 NULL/metadata 保留，被替换字段采用新表达式的类型/NULL 和空 field metadata。比较模式作为显式 caseSensitive 快照参与结构相等/复制/诊断，默认 false；沿现有 native 名称适配使用 DuckDB StringUtil::Lower，完整 PG 会话名称规则仍待接线。

UpdateFields 保留 structExpr 与有序 fieldOps、UPDATE_FIELDS pattern、Unevaluable、nullable=structExpr.nullable、惰性 newFieldExprs/newExprs/evalExpr。原输入为 CreateNamedStruct 时直接引用 valExprs，其余输入按 ordinal 生成 GetStructField，再依次执行各操作。非 STRUCT/TUPLE 返回 UNEXPECTED_INPUT_TYPE，删除全部字段返回 CANNOT_DROP_ALL_FIELDS。输入注释未知时保留 unknown，不把原生 schema 提升为逻辑 metadata 已知为空的证明。

结果原生类型由 [bind_update_fields](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)通过既有 DuckDB struct_pack/row 绑定获得，计划只保存字段名/原生字段类型/结果类型快照，不保存连接、函数指针或计算状态。普通字段返回 STRUCT，重复或空逻辑名字沿既有 NamedStruct 合同使用原生 TUPLE 加位置注释。改名/改类型造成快照失配时描述变为未绑定，必须显式重绑；不在失败时 Gather 或转旧 planner。

Source evalExpr 保留 CreateNamedStruct 与必要的 If(IsNull(structExpr),typed NULL,constructor)，由原生编译器降低为 DuckDB CASE、构造与字段提取；没有 C++ 行/值更新器、跨算子导入导出或物化。执行仍遵从源 evalExpr 的标量表达式树，未在本层承诺任意复杂 structExpr 的公共子表达式只计算一次；完整 Analyzer 非确定性提升及 Task pipeline 仍待闭合。绑定读取类型，不提前求值添加字段。

Source companion 中的字符串 multipart parser 不迁入；前端传入已解码的 vector<string>，with_field/drop_field 保留相同递归 helper，已解析输入走 ExtractValue，未解析输入生成 [UnresolvedExtractValue](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_extract_value.hpp)。该永久未解析节点按固定 unresolved.scala 原定义保留二元孩子、nonfoldable、resolved=false 和 dataType/nullable 拒绝；错误类型沿本库既有 logic_error 适配。未解析路径仍需 Analyzer 处理，不代表已具备完整字段解析规则。

[update_fields_test.cpp](../../modules/engine/duckdb/tests/update_fields_test.cpp)覆盖有序操作、重复/大小写/空名、字段与容器 NULL、metadata/unknown、惰性缓存、类型门禁、坏孩子拒绝、克隆/重绑、已解码嵌套/未解析路径，及真实批次上的更新/字段提取、NULL struct 跳过错误字段、非 NULL 时正常报错和独立引擎实例重编译。该范围不证明完整 Task 恢复、PG 接线或全部复杂输入/函数域。

<a id="equivalent-expressions"></a>
## EquivalentExpressions 与表达式等价分组

[EquivalentExpressions](../../modules/query/catalyst/include/lemo/catalyst/expressions/equivalent_expressions.hpp) 与[实现](../../modules/query/catalyst/src/expressions/equivalent_expressions.cpp)以固定 Spark 4.0.1 `expressions/EquivalentExpressions.scala` 全文为依据：表达式索引使用 `EquivalentExpressionMemberHash` 和 `EquivalentExpressionMemberEqual`，按语义哈希和树高分桶，并核对树高与语义相等性。ExpressionStats 保留首次表达式及可观察的可变使用计数。add_expr 非递归、可登记叶表达式；add_expr_tree 跳过 LeafExpression，已有父节点命中后停止孩子递归；非确定节点不归组，但其确定子表达式仍可参与树遍历。

条件表达式使用 alwaysEvaluatedInputs 和 branchGroups，各分支独立建表求交、保留首分支计数，从最高公共子树开始移除再加入目标表；删除到零后按计数符号递归孩子，避免祖先与孩子重复计数。短路选项默认 false；开启时保留源代码普通节点 `skipForShortcut(expr).children` 与条件输入 `map(skipForShortcut)` 的差别。返回状态按高度升序，公共表达式筛选 count > 1。

Scala trait 组成通过 LeafExpressionMarker 保留：LeafExpression、Attribute、OuterReference 和两个命名 lambda 变量拥有叶表达式身份；只有 LeafLike 的 DropField 及零孩子 CreateArray 不能误判为叶表达式。ExpressionSet 等容器使用 `StructuralExpressionEquals` 做结构比较，与本模块的语义和树高比较分开。

运行 Task 时的 PLAN_EXPRESSION 门禁和 JVM CodegenFallback 的遍历边界经显式 predicate 适配，避免表达式库依赖 RDD。in_running_task 应由消费者动态查询 TaskContext；默认是规划上下文，当前尚无 Worker 消费接线。is_codegen_fallback 只承接后端需要的遍历身份，默认空；本项目没有迁移 JVM eval/codegen，也没有把全部原生 UDF 当作 fallback。LAMBDA_VARIABLE 门禁对 add/get 和整个树入口一致；不为固定源码未声明此 pattern 的 NamedLambdaVariable 擅自添加它。

实际核读固定 `SubexpressionEliminationSuite.scala` 及上述叶类型定义。[catalyst_equivalent_expressions](../../modules/query/catalyst/tests/equivalent_expressions_test.cpp) 覆盖非递归/递归叶差异、首代表及计数、父命中停止、非确定节点、条件交集、CASE 无 ELSE、COALESCE、SPARK-35410/36073 的最高公共子树及透明规范化树高、短路和动态 Task/模式门禁。fixture 只提供规划元信息；不宣称原生计算公共子表达式消除、全部 Spark SQL/JVM suite 或完整 Task 已完成。首个真实规划消费者为 [PhysicalAggregation](catalyst-query-planner.md#physicalaggregation)。

<a id="native-aggregate-functions"></a>
## 原生聚合定义与 Max / First / Count / Sum 绑定

[NativeAggregateDefinition / NativeAggregateFunction](../../modules/query/catalyst/include/lemo/catalyst/expressions/aggregate/native_aggregate.hpp)及[实现](../../modules/query/catalyst/src/expressions/aggregate/native_aggregate.cpp)承接永久 AggregateFunction 的原生绑定定义、参数/结果类型及注释、NULL/defaultResult、稳定性/异常/顺序事实和 state Schema。定义接口不持有 Connection、函数指针、活状态或 eval；Node 的 children 仍是逻辑调用参数。状态是引擎导出的 AGGREGATE_STATE 类型，一个原生状态列对应一个 buffer/input-buffer 属性，两类属性有不同 ExprId；复制保留计算定义身份但创建 fresh buffer 身份，供 BaseAggregateExec 的 SPARK-31620 输入重绑定使用。buffer 身份不参加函数计算语义身份。

[绑定/恢复接缝](../../modules/query/native_planning/include/lemo/native_planning/catalyst_aggregate.hpp)与[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)归 lemo_catalyst_duckdb。当前实现固定内置 Max、First(ignoreNulls=false/true)、Count(expr)、CountStar 和 Sum(expr) 的类型驱动绑定：分别使用 DuckDB max、first、any_value、count、count_star、sum，不是通用常量参数/UDAF 绑定器。实际核读固定 Spark 4.0.1 `First.scala` / `Max.scala` 的类型、NULL/defaultResult、ignoreNulls 和左优先 merge，以及固定 DuckDB v2.0.0 `first_last_any.cpp`、`minmax.cpp`、`aggregate_export.cpp`、BoundAggregateExpression 和 FunctionSerializer 路径。First(true) 对应 any_value 的跳过 NULL、保留首个已设置值；按实际原生 facts 保留 order-dependent，不能因稳定性非 volatile 就承诺跨分区全局首行。

原生 FunctionBinder 对 typed slots 绑定，然后保存**完整**原生表达式和 state 表达式快照，包括转换、bind data 及派生 key。Max 在显式/默认 collation 等情况下可被原生替换为 arg_max(value, prepared_key)，虽仍是一个逻辑参数，原生孩子可以为两个；不能只保留或重建第一个孩子。Max/First 的结果与输入计算类型精确匹配后保留输入 TypeAnnotations，nullable=true、defaultResult=None；没有自制比较、取首值、状态更新或 spill 内核。

Count/Sum 还核读固定 Spark `Count.scala` / `Sum.scala`，以及 DuckDB `count.cpp`、`extension/core_functions/aggregate/distributive/sum.cpp` 与 `count_export_state.test` / `sum_export_state.test` / `test_sum_decimal_overflow.test`。保留 Spark Count 的 nullable=false/defaultResult 合同；默认值由实际绑定的原生聚合在原生空关系上执行取得，未在规划层计算计数。该局部语义服务使用独占、空闲 Connection，构造 typed slots、LogicalEmptyResult 和 LogicalAggregate，经 LogicalPlanStatement 执行；不执行真实调用参数或用户 SQL，也不读取用户数据，不能在活跃查询或持有该上下文事务回调锁时重入。CountStar 是零参数原生定义；Count 与 CountStar 即便底层状态大小相同，仍保留不同的原生计算/状态身份。多参数 Spark Count 尚未适配；不能用一个非 NULL struct 参数代替“所有参数非 NULL”的语义。

供 [EliminateAggregateFilter](catalyst-rules.md#eliminate-aggregate-filter) 的 `evaluate_native_aggregate_empty_result` 现在在实际 FALSE 命中时，恢复受检的完整 native aggregate 定义，再复用上述空关系执行服务；不是读 defaultResult，也不是取状态第一格。保留 exclusive idle Connection 条件、输入slot/type/provider/build/环境校验和原生错误传播，不执行真实函数孩子，不改变原定义接口或其它聚合绑定时机。FALSE 路径的真实消费者、七个已绑定内置族、失败与类型/独立实例验证归该规则 owner；额外 UDAF/类型及生产 Session 安装仍未证实。

Count 身份另由 adapter 的 `NativeCountRole`/`native_count_role` 提供，不能按 pretty_name/name、参数个数或 COUNT 模式位判断。绑定时在空输入默认值计算前，核对实际 CountFunctionBase/CountStarFun 的完整原生 callbacks/properties；恢复时重绑定后再核对，并保留既有 facts/序列化快照/版本与语义环境校验。只有私有 final 计算 Definition、有效输入绑定及匹配形状才能提取 Arguments/Star；其他 Definition 即使复制全部显示元信息和 COUNT 模式仍为 None。规划对象只保留不可变角色，不保存这次校验用的函数指针。

Arguments 获得源 Count.scala:54 的 COUNT 树模式；Star 不使用该模式。固定源 NullPropagation 对 Count(empty) 的 forall 为真，legacy count() 因此折0，而合法 DuckDB count_star() 必须计行，两者明确区分。NativeAggregateDefinition 的 node_patterns 只是后端提供的剪枝提示，不能取代上述类型/内核身份验证。多参数 Spark Count 及源 legacy 无参数 Count 尚未作为此 native adapter 的输入族实现，不能把它们冒称已支持。

Sum 的 nullable=true/defaultResult=None；结果类型由 DuckDB 实际绑定决定，整数为 HUGEINT、DECIMAL 为 DECIMAL(38,s)，不移植 Spark Long/DECIMAL(p+10,s) 或 ANSI/TRY 计算内核。浮点 Sum 保留原生顺序依赖，不能承诺任意分区合并后逐位相同。非值保持函数的结果 annotations 不从输入直接复制。测试覆盖 Count/CountStar 的 NULL/空输入及真实默认值、整数 Sum 的空/全 NULL 和类型、浮点相同固定输入次序、三者的原生 partial/combine/finalize，以及 DECIMAL 原生直接执行和 state finalize 溢出错误。

参数 datatype/collation、嵌套 annotations、参数数量或 resolved 状态变化会使 binding 失效；取 buffer Schema 或恢复时明确要求重绑。兼容的列名/外层 nullability 改写不改变类型绑定。NativeAggregateFunction 的规划结构相等包含冻结定义与普通 children，不把每次绑定的新 ExprId 当作函数语义；相同定义和输入可供 EquivalentExpressions 去重。类型不符不回退旧 Planner 或 Gather。

恢复前在消费上下文重新绑定 typed slot，检查实际 facts、完整 payload、固定 build 和 dialect；再通过原生恢复得到完整聚合树。检查聚合定义或签发状态资格时，同一次调用内的函数和状态共享一次重绑定检查，两份快照仍分别反序列化并校验环境、属性和聚合根节点。原始输入类型已固定的 raw Sum 仍分别重建函数和导出状态。不同检查之间不复用验证结果。默认 collation 等造成可见绑定变化时拒绝陈旧计划。复用内部 NativeExpressionSnapshot v3，环境合同见[规划内核参考](planning-kernel.md#查询语义环境的固定与执行交接)；不增加聚合值 codec，也不等于完整 BindingEnvironment/扩展/UDF 身份已闭合。恢复接口返回的是 slot-based 函数定义，Task backend 仍须投影/固定参数并按布局重定位 slots；AggregateMode 的 PartialMerge/Final、DISTINCT/顺序域及分布资格不能仅从函数名或 stateExport 成功推断。

[catalyst_native_aggregate](../../modules/engine/duckdb/tests/native_aggregate_function_test.cpp) 在生产实例销毁后，由新实例恢复定义，放入真实 LogicalAggregate，经 LogicalPlanStatement 正常优化/执行，并由原生投影执行 finalize、原生 combine_aggr 执行状态合并。SQL 仅用于夹具输入和 oracle；输入在 ColumnBindingResolver 之前取得，根先 ResolveOperatorTypes，避免将 ExtractPlan 已解析的位置引用拼回逻辑树。覆盖 Max、First 两种 NULL 模式、空/全 NULL、BOOLEAN、DECIMAL、长字符串、LIST、NULL struct 与含 NULL 字段 struct、collated Max 派生 key 与状态 roundtrip、partial/merge/finalize、定义去重/复制、类型/annotations 失效及默认 collation 变化拒绝。取首值验证固定 threads=1，合并例中各分区首值相同，不扩大顺序保证。

新增 Count 身份断言涵盖多种实际 native 类型绑定、clone、类型变化失效、同名/同模式的通用 Definition 伪装拒绝；生产实例销毁后角色仍可辨识，三行 NULL 的原生 Count=0/CountStar=3 保持。独立内存用户 Catalog 注册同名异实现聚合，显式用户函数调用返回其原生 Max 结果，adapter 的首次 Count 绑定及旧定义恢复仍选择 system.main Count 并保持计数结果；该来源隔离由真实计算验证。不同 callbacks/properties 的拒绝分支另有固定源码静态核对，不能把用户 Catalog 隔离测试说成触发了该拒绝。测试不修改生产 Catalog，不建立另一个聚合计算实现。

该测试还以真实 Max/First/EqualTo bindings 消费 RewriteDistinctAggregates，并交给 PhysicalAggregation；另以真实 DISTINCT Count/Sum 和普通 CountStar 验证规则用原生 defaultResult 构造 Coalesce 并恢复非 NULL 输出；不再为这些新增函数使用聚合元数据替身。仍未执行完整 DISTINCT 重写树、生产 Optimizer 默认批次、SparkPlan 聚合 Task backend 或跨 Worker Shuffle/恢复。没有迁入 Spark JVM eval、UnsafeRow、AggregateCodegenSupport 或类型提升表；支持的具体入口与运行证据不能外推为全部原生类型或 UDAF 已支持。

<a id="native-aggregate-state-binding"></a>
### 原生聚合状态的不可变资格

[NativeAggregateStateBinding](../../modules/query/native_planning/include/lemo/native_planning/aggregate_state_binding.hpp)由高层原生规划桥接的`qualify_native_aggregate_state`私有factory签发，低层原Definition owner通过`native_aggregate_definition_identity`签发并复验完整语义身份，只接受输入绑定有效的实际private Definition。资格时沿原restore恢复function/state，核真实combine与native state/carrier能力；getter导出原引擎版本、完整函数身份、参数、state/carrier与既有`LEMO_NATIVE_IO_1`构建身份。封装强持实际Definition（其原owner继续拥有完整快照/facts）及受检身份/实际原生facts，不持Connection、函数指针、活状态或求值callback。

完整身份沿原native serialized type的hex模式表达编译元数据，保留snapshot version/build/dialect/properties及二进制payload，并包含原Definition的CountRole、参数/结果/默认值及annotations/metadata、NULL与native aggregate facts；不以name、ToString或hash摘要代替。`equals/revalidate`仍使用实际Definition完整等价和原restore；导出字符串不能取代实际Task环境复验。元数据身份不是新Task wire或row/value codec；不改变Catalyst虚接口、网络协议、phase选择或状态计算器。

固定依据为同节Spark buffer/state合同及已核DuckDB v2.0.0导出状态、FunctionSerializer/原snapshot严格恢复和native boundary owner。该凭证只证明状态身份与恢复能力；顺序依赖、phase/offset、grouping/分布及输入域须由实际消费者另验，不能凭持有凭证就允许任意分区合并。[native_aggregate_state_binding_test](../../modules/engine/duckdb/tests/native_aggregate_state_binding_test.cpp)定义重复资格、Count/CountStar同carrier差异、参数/嵌套field metadata身份、外来definition与过期参数拒绝、真实collation/方言漂移、原Connection销毁后新DB复验及throwing参数不求值。首轮链接暴露低层调用上层state helper，已按现模块owner拆分为语义身份签发与高层carrier/codec组合；标量native_empty注释即nullptr的夹具预期按原模型修正，实际结构field metadata/unknown注释反例保留。93715d49固定快照独立静态审查未发现可操作问题（未自行运行测试）；该凭证包未接Aggregate RDD、EP或Worker。

<a id="apply-function-expression"></a>
## ApplyFunctionExpression 与原生标量定义

PG bound LIKE 的完整 escape 表达式也使用同一标准节点，但 read 准入只限专用固定 builtin 证明，见 [LP-BOUND-34](planning-kernel.md#bound-like)；不放开通用 UDF。

数值 TRUNC 复用同一标准节点及私有固定 DuckDB 定义，保 DECIMAL 缓存精度/bind data 与 primitive 运行时精度；它不等同 Spark TruncDate，类型/NULL/改写资格、源码与未运行边界见 [LP-BOUND-77](planning-kernel.md#bound-numeric-trunc)。

[ApplyFunctionExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/apply_function_expression.hpp)及[实现](../../modules/query/catalyst/src/expressions/apply_function_expression.cpp)按固定 Spark 4.0.1 `ApplyFunctionExpression.scala` 移植规划节点。function 声明输入类型序列、结果类型/NULL 性、名称及确定性；节点保留源 UserDefinedExpression / ImplicitCastInputTypes 角色，供 PullOutNondeterministic、EliminateSorts 及类型规则实际识别；deterministic 合并定义及全部子项的确定性。foldable 还要求定义允许常量折叠并且所有子项可折叠，可能抛错本身不会取消折叠资格。复制保留 function 定义身份并替换完整 children，覆盖零参数及多参数的长期描述。实际读取 `DataSourceV2FunctionSuite.scala` 的 SPARK-37957/44930：函数或任一参数非确定性向外传播，确定性 strlen('abc') 可折叠；上游 suite 未运行。

定义通过 `propagates_null_arguments()` 声明是否有任一参数为 NULL 就返回 NULL 的保证，通过 `allows_constant_folding()` 声明是否允许对常量输入尝试折叠。默认不提供严格 NULL 保证，保留原有折叠规则。已绑定的 TRIM 系列、StringInstr、StringRepeat、StringReplace、StringLPad、StringRPad、文本 Reverse、Left、Right、Substring、ConcatWs、Like 和通过 Apply 调用的 HEX、BIN、UNHEX、ENCODE_UTF8、DECODE_UTF8、MAKE_DATE、REGEXP_FULL_MATCH 与动态 ESCAPE 消费[物理重载的声明](planning-kernel.md#scalar-behavior)。Left 和 Right 的 replacement 也沿用相同定义。数组 Reverse 保留原有规则。NULL 传播不等同于返回值非空证明，也不能跳过可能抛错的参数。

[NativeScalarFunction / NativeScalarCallable](../../modules/query/catalyst/include/lemo/catalyst/expressions/native_callable.hpp)提供后端定义元信息，无 Connection、函数指针、行状态或求值方法。已有 unary callable 为通用接口的特化，保留对象节点调用合同；不同定义不凭同名/同签名当作相等。Apply 节点检查完整参数序列、精确原生类型及嵌套 annotations；类型/数量改写不符时未解析，等待分析阶段明确原生重绑/转换，而非自行计算或静默改类型。完整 ImplicitCastInputTypes 分析批次仍未迁入。

[原生适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_callable.cpp)冻结现有内置 unary scalar 或原生 grouping key 定义；[CatalystExpressionCompiler](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)恢复原生树，再把 typed slots 替换为实际编译参数，保留派生原生表达式。新增 bind_native_scalar_function 按参数顺序绑定零/多 typed slots，由原生 FunctionBinder 选择重载并保留隐式 Cast，冻结和恢复完整原生表达式定义；既有 unary/grouping 路径保持。输入类型必须完整且无未承接逻辑 annotations；依赖常量值的 binder（如动态 struct_extract 字段）直接传播拒绝，不求值参数猜测绑定。复杂结果 annotations 仍未知。通用参数数量不等于任意函数、类型、UDF 环境或 Task 恢复已接通。JVM reused InternalRow / produceResult / CodegenFallback 不迁为 C++ evaluator；计算及错误交付仍由 DuckDB 执行。grouping key 在恢复前 fresh prepare，对实际快照/构建/dialect 重证，默认 collation 变化拒绝陈旧定义；完整 BindingEnvironment 仍待闭合。

[catalyst_apply_function](../../modules/query/catalyst/tests/apply_function_expression_test.cpp) 只用定义元信息夹具验证零/多参数、NULL 声明、函数/参数非确定性、throwable 常量、输入依赖、复制/身份及错误参数数量，不实现计算。[catalyst_native_aggregate](../../modules/engine/duckdb/tests/native_aggregate_function_test.cpp) 另外执行真实原生 strlen 常量和 grouping key 调用，并验证输入类型改写失效。[catalyst_nary_callable](../../modules/engine/duckdb/tests/nary_callable_test.cpp)连接真实 ResolveFunctions / FunctionResolution / SessionCatalog builder、Apply 节点及原生 compiler；覆盖 pi 零参、greatest 多参混合类型、pow 参数槽次序、参数类型/数量改写失效、错误参数/常量依赖绑定拒绝及生产实例销毁后的独立实例 NULL/重复输入批次。native random 仅核 volatile 元数据，不代替 Spark Rand 种子/分区合同。固定 Spark/DuckDB 实现仅作为节点和绑定合同的来源，不移植 JVM 行求值。PullOutNondeterministic 的实际消费者断言仍由上述具名测试维护。

**原 owner 待办：** 完整输入/结果 annotations 和 BindingEnvironment/UDF 身份仍须补齐并验证跨实例环境不一致拒绝；常量依赖函数需独立合格 provider，不能扩大 type-only 入口。Analyzer.ResolveBinaryArithmetic / BinaryArithmeticWithDatetimeResolver 的固定源码已核读，[日期天数分派](catalyst-rules.md#resolve-binary-arithmetic)已另行迁入 DateAdd/Sub；其他日期/时间间隔分支仍未迁入，多参接缝自身不代表日期算术已支持。完成条件是原 helper 各必要分支、native 语义资格及分析真实交接；非阻塞类型分支可继续显式拒绝。

collation 的关系适配归[原生分组键与代表值](planning-kernel.md#native-grouping-keys)，不能用标量节点本身替代完整关系正确性。


<a id="join-predicate-eligibility"></a>
## Join 内谓词资格与 Unevaluable

[PredicateHelper 声明](../../modules/query/catalyst/include/lemo/catalyst/expressions/boolean_expressions.hpp)及[计划感知实现](../../modules/query/catalyst/src/plans/logical/predicate_helper.cpp)移植固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/predicates.scala:203–222`。can_evaluate_within_join 与已有只判断 references 的 can_evaluate 不同：依次拒绝非确定性、ListQuery/Exists；其他逻辑 SubqueryExpression 仅在 children 为空时允许；AttributeReference 放行；Unevaluable 拒绝；其余递归检查所有 children 并短路。子查询的 children 也包括 joinCond，不能仅以 outerAttrs 为空代替本合同。

[Unevaluable 模板](../../modules/query/catalyst/include/lemo/catalyst/expressions/unevaluable.hpp)通过共同的 C++ RTTI marker 表达 Spark 的同一 trait。原来手动组合的 AttributeReference/PrettyAttribute/OuterReference、UnresolvedAttribute/MultiAlias/UnresolvedAlias、UnresolvedNamedLambdaVariable、MultiCommutativeOp 和 AggregateExpression 同步携带这个源身份；既有 UnevaluableExpression 模板的各 shape 自动继承。仅 FoldableUnevaluable 不获得该 marker。它不提供 C++ 求值，也不能用 !foldable 或本地编译失败冒充。AttributeReference 必须在此 marker 之前放行，其他已绑定的普通非 foldable 表达式仍可递归通过。

类型抽象归表达式库；该 helper 的具体定义与 ListQuery/Exists、Scalar/Lateral 一起归 lemo_catalyst_plans，因为它检查具体逻辑子查询，表达式库不反向链接计划库。Spark PythonUDF 的专用物理执行例外不搬到本项目；DuckDB callable 按既有原生 deterministic 事实和普通 children 递归处理，本轮未增加 Python 执行节点或 UDF 引擎。这是既定 native backend 的适配，不宣称覆盖 Spark PythonUDF API。

[ListQuery/Exists 与门禁直接测试](../../modules/query/catalyst/tests/predicate_subquery_test.cpp)验证单独/嵌套 predicate 子查询、Scalar/Lateral、相关 outer 与 joinCond、子计划非确定性、AttributeReference 与其他 Unevaluable 身份、SortOrder 和普通非确定性/非 foldable 表达式。源搜索未找到 canEvaluateWithinJoin 的专属直接断言；不把多规则 Join 优化测试当作此 helper 的完整运行证明。当前消费者是[ReorderJoin](catalyst-rules.md#reorder-join)，完整 Analyzer/默认 Optimizer 和生产输入校验仍未闭合。


<a id="collection-generators"></a>
## CollectionGenerator、Explode / PosExplode / Inline / Stack

[generators.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/generators.hpp)与[实现](../../modules/query/catalyst/src/expressions/generators.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/generators.scala` 中 Generator、CollectionGenerator、ExplodeBase、Explode、PosExplode、Inline、Stack 的规划合同。实际核读这些定义、GeneratorExpressionSuite 的三个 collection generator 与 Stack 全部案例；行 eval、terminate 和 JVM codegen 仍由既定 DuckDB Task backend 承担，不在 C++ 描述层移植值计算。仅有下述 schema/控制参数证据，不代表行生产或完整 Task 已完成。

[Generator](../../modules/query/catalyst/include/lemo/catalyst/expressions/expression.hpp)保留 foldable=false、nullable=false、GENERATOR pattern 和 LIST(elementSchema)。新增 element_schema_annotations() 是原生元素类型周围的完整 StructField/TypeAnnotations；默认仅给 native_empty 的保守字段事实。type_annotations() 的外围 LIST containsNull=true，对应源码 ArrayType(elementSchema) 的默认值；这与 generator 自身 nullable=false、每个生成字段的 nullable 是三个不同层次。GeneratorOuter 转发完整元素注释并继续 unresolved。表达式库不返回上层 PlanSchema、不保留引擎连接。

CollectionGenerator 保留 position、inline（C++ is_inline）及 collectionType；默认 collectionType 是 dataType，ExplodeBase/Inline 按源返回 child.dataType。ExplodeBase 仅接受 native LIST/固定 ARRAY/MAP：数组生成 col，nullable 取元素 containsNull；Map 生成 key 非空及按 valueContainsNull 的 value。PosExplode 在前面添加 pos INTEGER/nullable=false；Explode 与 PosExplode 的具体类型和复制身份不混同。生成字段嵌套注释保留，原生未知注释不能制造 NOT NULL 证明。

Inline 仅接受 native LIST/ARRAY 的 STRUCT/TUPLE 元素。containsNull=false 时保留原元素 schema；true/未知时使用既有递归 as_nullable，放宽所有 Struct、Array、Map 内层可空性并保留 metadata，不只改顶层。source StructType 在本架构可表示为 DuckDB STRUCT/TUPLE，[Generate.resolved](../../modules/query/catalyst/src/plans/logical/generate.cpp) 相应使用 native IsStruct/GetChildCount 做源长度校验；没有变更其原有弱 resolved 合同或扩展为任意类型。

Stack 保留有序 children、hasFoldableNumRows、按 ceil 分配的字段数、colN 名称、字段默认 nullable=true，以及按列的严格类型检查；find_data_type 返回对应列第一个非 SQLNULL 的 AnnotatedType，而 element schema 仍使用第一行对应表达式类型，二者不得混用来跳过 NULL coercion。原生类型与注释共同构成此描述中的类型事实；没有另造通用类型提升规则。参数数量沿 AnalysisException，错误类型、非 foldable、非正行数及列类型冲突保留各自的源检查顺序和诊断身份。

Stack.numRows 的实际求值通过 [CatalystExpressionCompiler.bind_stack](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp) 的既有 DuckDB 常量编译/求值服务完成，只保存 NativeStackBinding(rowExpression,numRows)；未绑定状态明确标记 NATIVE_STACK_NUM_ROWS_NOT_BOUND，不能当作可执行或套用默认行数。修改行数表达式使绑定失效；只改值参数可保留控制事实，但重新检查列类型。绑定事实参与结构身份，复制不保留 evaluator/connection；这是既有 native binding 接缝的显式适配，不是 C++ eval。[StackCoercion原NULL Literal规则及懒控制交接](catalyst-rules.md#stack-type-coercion)已迁正行数限定域；非法行数NULL的直接helper诊断与完整行生成仍未闭合。源 `eval().asInstanceOf[Int]` 的 NULL 解箱为 0 已核读 [Scala 2.13.16 BoxesRunTime.unboxToInt](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/runtime/BoxesRunTime.java#L91-L93)，因此经过源 VALUE_OUT_OF_RANGE 检查。JVM supportCodegen 的行数限制不迁成 native 规划资格限制。

[catalyst_generators](../../modules/engine/duckdb/tests/generators_test.cpp)验证四类真实节点、完整字段与递归 NULL/metadata、Map/数组/固定 ARRAY/Inline TUPLE、换子与 clone、GeneratorOuter、真实 Generate 的 schema/outer/qualifier 交接，以及 Stack 原生 CAST 常量控制参数、范围/类型/列冲突、绑定失效/重绑、原生求值失败与 INT_MAX 只构造描述的边界。生成字段来自完整 schema，而非任意预填输出属性。测试明确要求 scalar compiler 拒绝 Generator；并未提供行展开 evaluator，没有运行上游 JVM suite、PG SQL、GenerateExec/Task、取消或恢复。后续须按源物理 GenerateExec 和完整原生 Task 继续闭合行生成，不能以本节描述验证替代。


[嵌套字段别名](catalyst-rules.md#nested-column-aliasing)的 Generator 路径重建复用 ExtractValue::apply 的显式 array_element_annotations 参数：原输入没有元素附件时，可使用调用方已知且通过原生类型校验的元素 schema；输入已有附件时优先使用原事实。它只传递结构路径中已有字段事实，不从 LogicalType 猜 metadata。未提供任何已知 schema 时仍保留 unknown metadata 的失败边界。


<a id="assert-not-null"></a>
## AssertNotNull 与 NonSQLExpression

[AssertNotNull 接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/objects/assert_not_null.hpp)/[实现](../../modules/query/catalyst/src/expressions/objects/assert_not_null.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/objects/objects.scala:1950–1988` 核读并移植规划描述。[NonSQLExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/non_sql_expression.hpp)按同版 `Expression.scala:483–491` 接入可复用组成；实际核读 NullExpressionsSuite:55–62 的 NULL 异常断言，未运行 JVM suite。

AssertNotNull 只有一个普通 child，计算类型及递归规划注释跟随 child，foldable=false、nullable=false，保留 NULL_CHECK 模式。walkedTypePath 参与身份/hash/复制和 JSON/代码描述；人读 flat argument 只显示 child。错误字符串按源 mkString 前后各一个换行、项间换行，空路径为两个换行。C++ 不搬运 JVM eval/genCode；保留可能失败的断言仍由 native compiler 明确拒绝，实际 DuckDB assertion lowering/NOT_NULL_ASSERT_VIOLATION 执行边界尚未完成。

NonSQLExpression.sql 只生成诊断表示：Attribute 替换为 PrettyAttribute，Alias 替换为其 SQL 及类型的 PrettyAttribute，再用当前树显示协议渲染。它不是 usePrettyExpression 的额外 literal/cast 改写，不是能提交引擎执行的 SQL；NativeFunctionExpression 转换为通用 PrettyFunctionExpression，再递归改写其孩子；它不继承聚合角色，见[展示合同](#pretty-function-expression)。必要 native 异常适配令 AssertNotNull.throwable 在 child 可空或本身可抛错时为真，防止其他规则仅凭 nullable=false 把潜在断言错误消掉。

[catalyst_assert_not_null](../../modules/engine/duckdb/tests/assert_not_null_test.cpp)验证类型/注释、nullable/foldable、模式、引用、复制/路径身份与换行、NonSQL 属性/Alias 诊断、真实绑定 EqualNullSafe 的比较简化保护，以及给定输入布局后的编译拒绝。该证据是描述与消费者合同，不声称实际 NULL 断言异常已通过引擎执行。[NullPropagation](catalyst-rules.md#null-propagation) 的非 nullable child 去除分支已接入，保留 child 本身的错误；完整默认批次仍待接入。


### 比较结果的反向 NULL 事实

`NativeComparisonBinding::non_null_inputs_produce_non_null` 与既有 null_intolerant 分开：后者仅证明 NULL 输入传播 NULL，前者保守证明原始非 NULL operands 不会得到 NULL。默认 false，参与比较身份/hash和原生重绑定一致性。原生绑定从已核内核类型域及实际 operand 树取得事实，不依赖函数名字或任意 callbacks 的声明；顶层 UNION、未证明的 collation/alias/包装保持 false。其直接消费者与来源、验证边界见 [NullDownPropagation](catalyst-rules.md#null-down-propagation)。该资格不改变类型转换与比较计算所有权。


<a id="upper-lower"></a>
## Upper / Lower

[string_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/string_expressions.hpp)/[实现](../../modules/query/catalyst/src/expressions/string_expressions.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 Upper:460–479、Lower:493–515 核读并接入具体永久节点。保留一元 child、String2StringExpression/ImplicitCastInputTypes、UPPER_OR_LOWER 模式、复制与 Lower 的 functionAliasName prettyName。C++ 共有 CaseConversionExpression 只承接不可变 native 绑定，不是额外可执行算子。

绑定前保守未解析；绑定后计算类型/注释来自真实原生返回值，deterministic/foldable/throwable、NULL 传播及非 NULL 保持分别消费 native 定义与 child 属性。输入的完整 AnnotatedType 或操作种类改变使签名失效，不静默重用旧定义。NativeCaseConversionDefinition 是 engine-free 规划接口，没有 eval、连接、函数地址或列批次状态；private final provider 保留原生表达式定义快照，按 payload/build/version/dialect 和属性形成结构身份。

[原生 adapter](../../modules/query/native_planning/include/lemo/native_planning/catalyst_case_conversion.hpp)/[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_case_conversion.cpp)调用已有 system-qualified scalar binder，类型槽位绑定不执行实际 child。编译时重绑定校验当前内核/签名/快照，再由既有原生编译器将真实 child 接入恢复的函数树；完整 Task 内继续使用 DuckDB pipeline，不增加普通算子间导出/导入。字符映射、collation/NULL 行为及计算内存均由 DuckDB 承担，不复制 Spark JVM/ICU 求值。

节点与规则验证、Unicode 差异及未完成边界统一见 [SimplifyCaseConversionExpressions](catalyst-rules.md#simplify-case-conversion)。已证明同环境实例销毁后恢复，不将其扩大为全部会话/扩展冻结或跨 Worker 故障恢复。


<a id="concat"></a>
## Concat

[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/collection_operations.hpp)/[实现](../../modules/query/catalyst/src/expressions/collection_operations.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `collectionOperations.scala:2851–3050`。实际核读完整类、StringExpressionsSuite:38–85、CollectionExpressionsSuite:2043–2097 和 TypeCoercionSuite:295–345。保留有序可变参数、ComplexTypeMergingExpression、CONCAT 模式、复制、输入类型校验及诊断；不移植 JVM eval/codegen/集合存储。

NativeConcatDefinition 承接不可变原生签名与属性，NativeConcatKind 区分 NULL 传播的 Operator 与跳过 NULL 的 Function。绑定必须匹配完整参数 AnnotatedType 和个数，换子不匹配时失效；空参数是 VARCHAR 空串规划恒等元，不声称 DuckDB SQL 支持零参数 concat()。原生 adapter 用 SDK intrinsic 构造整棵原生表达式，显式 LP Cast 承接必要类型准备；编译时校验并恢复快照，再接入真实 child，Task 内不新增导出/导入或物化。值计算、内存及 spill 归 DuckDB。

规则对应、原生语义差异、跨实例证据和未完成边界统一见 [CombineConcats](catalyst-rules.md#combine-concats)。 PG bound function/operator 的实际接线、不同 NULL policy 与 primitive Cast 见 [LP-BOUND-33](planning-kernel.md#bound-concat)，该入口未编译或运行，不复用旧规则测试作本次执行证据。


<a id="unary-arithmetic"></a>
## UnaryMinus / UnaryPositive / Abs

[永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/arithmetic.hpp)/[实现](../../modules/query/catalyst/src/expressions/arithmetic.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 arithmetic.scala:46–106、117–132、148–185，已核读三类全文及 RuntimeReplaceable 合同。保留具体 source 身份、Unary/ImplicitCastInputTypes、failOnError 身份与换子、UnaryMinus 的 FUNC_ALIAS SQL、Abs 人读参数仅 child，以及 UnaryPositive replacement=child/类型/NULL/折叠/canonicalized。共有 UnaryArithmeticExpression 只承接不可变 native 绑定，不是新的计算算子。未复制 JVM Numeric、eval 或 codegen。

[原生 adapter](../../modules/query/native_planning/include/lemo/native_planning/catalyst_arithmetic.hpp)/[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)沿既有 system-qualified scalar binder 绑定负号/abs；输出类型、函数属性与 NULL 传播来自真实定义，输入完整 AnnotatedType、kind 和错误模式变化使绑定失效。private final provider 保存 native snapshot，结构身份含 build/version/payload/dialect 和属性；恢复前重新绑定校验环境。compiler 将完整 child 接入冻结的类型槽位，全部计算、数据和内存由 DuckDB 承担，不增加本地物化边界。非 NULL 结果证明不只凭函数名取得，nullable 暂保守为 true；完整扩展/会话语义冻结仍待完成。

必要 native 差异：构造器的 fail_on_error 参数默认 true，配置由后续 Analyzer/PG adapter 显式传入，尚未接通 Spark SQLConf 式构造快照。false 描述仍参与身份和复制，但 native factory 明确拒绝 Spark legacy 溢出模式，不能把会报错的 builtin 当成 legacy 环绕；typed true 定义也不能通过公开构造器复用于 false 描述。这不宣称已实现 Spark ANSI 全部计算语义，类型与错误仍遵从固定 DuckDB。INTERVAL 取负已有 engine 路径；Abs(INTERVAL) 缺 native 注册，目前明确拒绝，后续须扩展 engine，不以退化单 task 承接。UnaryPositive 按源 RuntimeReplaceable 直接移除为 child，INTERVAL 不依赖 DuckDB 缺失的 unary+ overload。

固定 DuckDB 2.0.0 arithmetic.cpp:759–791 对实际 TINYINT/SMALLINT/INTEGER/BIGINT 最小值常量取负会提升参数及返回类型，而列槽位路径不提升。adapter 对真正 Literal 仅做 native bind probe；需要提升时先生成永久 LP Cast，再冻不含数据值的 slot 定义；后续换同类型 child 不会误用被冻结的常量。普通 native 列最小值取负/abs 仍抛 overflow，Spark legacy 模式的环绕不移入 C++。已核读 arithmetic.cpp:728–815、945–969、negate.hpp、numeric.cpp 的 Abs 注册/Decimal 解析/统计优化及 abs.hpp；浮点 abs 使用 native fabs，保持负零符号规则。

实际 Spark 测试依据为 ArithmeticExpressionSuite:106–157、512–553、893–899、952–978 的数值/NULL、四整数最小值、模式差异与区间案例；全归档未定位显式 UnaryPositive 构造测试，不冒称上游 suite 已直接证明它。DuckDB test_unary.test、test_abs_overflow.test 与 abs.test 对应负号列溢出、abs 溢出和负零。未运行这些上游 suites。

[catalyst_unary_arithmetic](../../modules/engine/duckdb/tests/unary_arithmetic_test.cpp)通过 SparkPlanner/EnsureRequirements/NativeTaskRegion 验证十二类 native 数值类型的三个节点，输出类型、值或实际错误类对照 DuckDB 列 SQL，含 NULL、重复及空输入；另验证四类最小值 literal 的显式提升与值、列值 overflow、复合 If child 的真实槽位替换、INTERVAL 正号替换/负号及 abs 拒绝、负零、alias/tag、模式/签名失效、lookalike 拒绝、生产实例销毁后的新实例恢复和方言变化拒绝。该证据不证明默认函数注册、Analyzer/PG 接线、完整数学/二元算术家族、分支下推规则、跨 Worker 恢复或生产切换。


<a id="binary-arithmetic"></a>
## BinaryArithmetic / Add / Subtract / Multiply

[Division原类型规则](catalyst-rules.md#division-type-coercion)已恢复BinaryArithmetic非双Decimal的分析期lazy类型：先读左右再返回左输入域；有效native定义仍决定实际结果，双Decimal无绑定则明确拒绝。分析类型不授予resolved/foldable/compile资格，复制不复用旧缓存。详见该owner的源码、反证及剩余范围。

[永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/arithmetic.hpp)/[实现](../../modules/query/catalyst/src/expressions/arithmetic.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 arithmetic.scala:187–381、396–471、482–547、558–619，已全文核读。保留 BinaryOperator/SupportQueryContext、左右顺序、evalMode/failOnError 身份、BINARY_ARITHMETIC 模式、初始化/复制 QueryContext、不同 Decimal precision/scale 的专门输入分支；Add/Subtract 接受 numeric_or_interval，Multiply 使用新增的独立 native numeric 家族。未因 native 还支持日期算术或 interval×number 就扩大三个源节点的输入资格。

[原生 adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)从固定 SDK OperatorAdd/Subtract/Multiply 的 intrinsic function set 选择 overload 并绑定，原型显式补上函数名以支持 native 序列化；不按 UDF 名称猜测资格。真实 Literal 作为类型准备探针，其他 child 为类型槽位，均不执行 child。必要转换发布为 LP Cast，随后把已绑定函数的实际参数归一为 prepared 槽位；**保留原 BoundScalarFunction logical arguments、原始 probes 和结果定义**，不再按变宽后的参数重新计算 Decimal 结果。完整 Task 编译接入真实 child，所有数值、转换、列批次、内存和 spill 仍由 DuckDB 处理。

实例内[输入匹配](#binaryoperator-与比较表达式)只复用 `BinaryArithmetic` 的共同校验，包含运算种类、求值模式及下述原生签名。派生节点的额外结果类型限制仍逐次检查。

原生签名包含 prepared AnnotatedType、原始完整类型域、必要 Native Cast 外壳和 Literal 上下文；换 child 不仅比较最终类型。宽域属性不能替代原受限域，TRY Cast 不能冒充原转换，常量改值或换为任意变量时须重绑。已有失败回归证明仅 prepared-type 检查会错误复用 Decimal 定义，修复后拒绝该形状。定义身份包含原始 probes、原类型与 normalized native snapshot；跨实例恢复先用原 probes 重绑并归一化验证，再恢复快照并比较 callbacks/properties。仅排除固定 Decimal 反序列化明确清除的 statistics callback，不忽略实际计算合同。

必要计算适配来自实际核读的固定 DuckDB arithmetic.cpp:326–440、496–529、819–969、1017–1135：Decimal 乘法结果宽度为 p1+p2，源 Spark 是 p1+p2+1；native scale 总和超过38时直接拒绝，不复制 Spark allowPrecisionLoss/HALF_UP 算法；Add/Subtract 的 native 宽度限制和 scale 也由引擎决定。整数最小范围与 overflow 使用原生 checked 路径，不实现 Spark Legacy 环绕。当前 native factory 只接收 Ansi 描述模式；这表示显式原生绑定资格，不宣称复制 Spark ANSI 的所有值语义。Legacy/TRY 保留永久身份但尚无对应 native 行为；TRY 将来必须只处理运算错误，不能连 child 错误一起吞掉。默认构造为 Ansi；[B03](catalyst-rules.md#optimizer-basic-sql-closure)已接入口和读域的已认证表达式，保留本模式资格，不宣称全部SQLConf/错误上下文交付完成。nullable 保守为 true。

Add/Multiply 保留原 CommutativeExpression 的 gather、按 hash 排序、阈值/左归约/Multi 机制及相同 evalMode 筛选，Add 仍有 SPARK-40903 输出类型守护；资格由不可变 native 定义限制。目前只证明原始/准备后完整域均对称、无 alias 的 integral/Decimal **两个 operand**，且 child 确定、不抛错、原 probes 非 Literal。FLOAT/DOUBLE、不同 Decimal 域、可能失败或有副作用的 child 保留原形；native reassociation 资格为 false，不展平任意结合树。Multi 的算术类型路径验证两个完整参数，身份/hash 保留 native 定义，不能丢掉原 logical arguments 和结果域；没有用原 root 类型冒充任意 n 项 Decimal 类型归约。后者及更广的原生等价证明仍未完成。

已绑定的二元数值算术按 DuckDB 为每个操作数选出的签名校验。Catalyst 核对输入类别、完整类型和 annotations、求值模式及原始 Cast/Literal 上下文。两个实际参数类型可以不同，结果类型来自原生绑定。改写使绑定不再匹配时，表达式保持未解析，直到重新绑定。

这些守护有计算依据：`MAX+(1+-1)` 与 `(MAX+1)+-1`、`MAX*(2*0)` 与 `(MAX*2)*0` 的原生执行器错误行为不同；DOUBLE 两种结合顺序可给出不同值。它们不仅影响执行树，也影响会用于 CSE/替换的 semantic identity，不能仅凭源 canonicalization 命名或类型相同判为等价。未把排序后的 canonical 描述交给原生执行器计算。

实际 Spark 测试来源为 ArithmeticExpressionSuite:56–103、159–234、239–320、754–810 及 CanonicalizeSuite:201–242、458–475，已核读相应值、NULL、模式/overflow、Decimal 公式和 SPARK-40903/48035 案例；未运行 JVM suites。已核 DuckDB integer_literal_binding.test:23–30、decimal_arithmetic.test 的不同类型相加、乘法返回类型/scale错误及 test_arithmetic.test 的普通/NULL/方向案例。

[catalyst_binary_arithmetic](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp)经 SparkPlanner/EnsureRequirements/NativeTaskRegion 验证14类 numeric/interval 输入的适用三节点组合，含 NULL、重复和空输入，类型、值或错误类对照 native SQL。另验证实际整数 Literal 的窄/宽重载、Decimal logicalargs/显式转换、scale拒绝、原始域及 Literal 上下文失效、TRY 转换拒绝、克隆、INTEGER/Decimal pair 的阈值1/3/10及 Multi 类型/不同定义身份、减法方向和新实例恢复/方言变化。整数结合律反例使用原生 ExpressionExecutor，浮点反例使用 native SQL；它们不替代集群或完整 Worker 恢复证据。

已认证 BinaryArithmetic/ABS 的 PG描述入口、读域准入及普通组合已由 [B03](catalyst-rules.md#optimizer-basic-sql-closure)接入，未运行；其余具体节点、完整数学族、任意 n 项 canonicalization、Legacy/TRY、完整默认组合和生产切换仍待完成；[PushFoldableIntoBranches](catalyst-rules.md#push-foldable-into-branches) 尚未因此安装。

<a id="reorder-associative-qualification"></a>
### ReorderAssociativeOperator 的原生重排资格依赖：已核源，尚未移植

已完整核对固定 Spark `optimizer/expressions.scala:238–307`、`ReorderAssociativeOperatorSuite.scala`，并补核 `arithmetic.scala`；三份SHA256/blob对固定inventory一致。源按关系节点独立收集Aggregate grouping ExpressionSet，向下改写 deterministic integral Add/Multiply；flatten遇grouping表达式停止，叶子从左到右分离literal/others，各自左折叠，以根EvalMode重建，保留+0、*1及nullable下*0的边界。源272行明确TODO尚未禁止混failOnError；不能写成上游已保证同模式。suite含ANSI分支结构预期，不是已运行的溢出等价证明。

现有唯一真实 NativeBinaryArithmeticDefinition 的实现 `catalyst_arithmetic.cpp:174` 明确 `can_reassociate=false`，且仅支持ANSI绑定；同文件的literal上下文/原始domain/转换和恢复合同仍须保留。已读 [binary_arithmetic_test](../../modules/engine/duckdb/tests/binary_arithmetic_test.cpp) 的177–204真实native求值断言：`MAX+(1+-1)`与`(MAX+1)+-1`、`MAX*(2*0)`与`(MAX*2)*0`的成功/overflow不同；本轮未重跑该历史入口，不将源码断言写成新增通过证据。Spark ANSI自己同样使用addExact/multiplyExact（固定arithmetic.scala445–448、594–603），差异在于其源重排规则没有按同等异常资格限制，不能简化成“Spark都wrap、DuckDB才checked”。

本批新增[精确源命中资格测试](../../modules/engine/duckdb/tests/reorder_associative_qualification_test.cpp)，只手工构造源flatten/partition/reduce的候选，不安装生产Rule。`(x+1)+(-1) → x+(1+-1)`、`(x*2)*0 → x*(2*0)`在INTEGER MAX下，真实native ExpressionExecutor由overflow变为值；两树输出类型/annotations一致、没有Cast阻断，provider仍保持can_reassociate=false。完整Task经DuckDB局部优化的实际观测则分别两边都为MAX、两边都为0，并与独立SQL原式/候选逐一对照；**未证明完整Task或Spark默认流水线存在该差异**。safe/NULL、grouping ExpressionSet、literal-context Cast屏障、stale binding拒绝和throwing-child乘零均有断言；真实provider保守nullable使源非空乘零整支消除当前不可达，不伪造provider扩大结论。首轮与r2错误预设Task仍会overflow而失败；保留direct硬断言，Task改为独立SQL对照并记录真实结果后，最终r3通过。未改产品、降低输入或启用规则；原生候选重建及完整等价资格仍是必要主干阻塞。

规划图迁移分支已完整适配原catalyst_reorder_associative_qualification注册夹具：算术/LP/真实Input/策略/Planner走NodeFactory/Member，所有求值继续用同一真实DuckDB binder/ExpressionExecutor/完整Task。原34处check、6处rejects及全部字符串预期保持，direct overflow与Task独立SQL对照、provider拒绝重排、NULL/类型/转换错误边界不变；未安装ReorderAssociativeOperator或放宽算术资格；collector3fe3b2921的剩余原生消费者四项记录四项构建及实际执行全部通过，本项保原direct overflow与Task独立SQL/转换错误边界；新独立审查未执行，源规则完整native重建/等价资格阻塞继续开放。


**待办/完成条件（原owner即本节，涉及optimizer与native_planning）：** 迁入源完整结构算法前，补真实的重建/等价资格接缝，保持原类型/annotations、literal绑定上下文、错误及求值边界；对一般checked链不能直接放开。不得翻转can_reassociate、伪造provider或换无检查内核来通过源结构预期；如需偏离源的适用域，先说明精确差异和最小适配再讨论。仅做a+0/a*1不能冒称完整literal重聚合已迁移；该必要依赖继续计入最终目标，不安装空Rule或扩大历史绿测结论。

<a id="floating-point-normalization"></a>
### 浮点归一必要前置：透明标记与原生normalizer，完整递归与执行交接仍缺

固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `constraintExpressions.scala:24–30,66–69` 已实际核读：[TaggingExpression与KnownFloatingPointNormalized](../../modules/query/catalyst/include/lemo/catalyst/expressions/constraint_expressions.hpp)及[复制实现](../../modules/query/catalyst/src/expressions/constraint_expressions.cpp)保留UnaryExpression、唯一child、类型/nullable透传与具体节点身份；本地独立type_annotations同步透传，避免嵌套schema丢失。原eval/codegen直接委托child，本项目由[真实native compiler](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)在同一编译作用域调用compile_child一次，没有新计算、normalization、导出或物化。标记本身不证明其child已经归一，也不改变负零或NaN值。

[专属测试](../../modules/query/catalyst/tests/constraint_expressions_test.cpp)覆盖引用、traits、复制、Origin/tag、类型附件、NULL、负零、未知child拒绝，以及真实native volatile/fallible测试probe的单次求值和首次错误透传。首轮三项中模块边界通过，两新增夹具失败；marker夹具误用native Value普通相等比较NULL，改用NotDistinctFrom后，r2标记测试通过。测试使用system catalog中的专属fixture函数，不代表完整UDF或NormalizeFloatingNumbers已支持；未验证完整Task/Join/Window/Shuffle。

[NormalizeNaNAndZero永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/normalize_nan_and_zero.hpp)及[实现](../../modules/query/catalyst/src/expressions/normalize_nan_and_zero.cpp)现按固定源 `NormalizeFloatingNumbers.scala:166–235` 保留UnaryExpression/ExpectsInputTypes、FLOAT/DOUBLE、child类型与nullable、复制/身份；[原生adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_normalize_floating.cpp)构造完整DuckDB singleton list_transform/list_extract计划：外部child只有一个槽，lambda内部使用isnan与同类型CASE，将NaN改为Java对应canonical正quiet NaN（binary32 `0x7fc00000` / binary64 `0x7ff8000000000000`），±0改为正零，其余值与NULL保留。C++只构造计划及常量，不执行数据行浮点计算；没有普通算子间物化。当前仅plain FLOAT/DOUBLE、无alias/annotations，编译期明确要求IEEE binary32/64；其它域拒绝并保留后续待办。

固定DuckDB **2.0.0** 的 `numeric.cpp:1667–1670,1708–1720`、原生lambda执行/serde与既有MultiLike接缝已实际核对。首次绑定验证system目录内建完整family的signature/callback/properties；恢复比对新构造snapshot、环境及持久lambda两份内核，foreign/stale provider明确拒绝。Node的nullable保留child，`throwable`保守采用native snapshot真实can_throw及child错误，不抹掉list_transform的fallible元信息；绑定保留Origin/tag。专属[测试](../../modules/engine/duckdb/tests/normalize_nan_and_zero_test.cpp)的最终范围为FLOAT/DOUBLE各20个固定IEEE input→expected位模式及typed NULL，经真实ExpressionExecutor、完整Task原生计划/二进制计划恢复、native常量求值验证；含有符号/有payload/信号NaN、±0、次正规/有限/无穷、空输入，另有真实volatile/fallible测试probe逐行一次调用及第3次错误不吞、producer销毁后的新实例重复恢复、dialect变化拒绝与fresh重绑。最终仅该新增测试的r5通过；r4中标记节点、模块边界及build_cache35 cases通过，normalizer夹具错误假设scalar native_empty附件非空而失败。修订后明确scalar无附件，改用真实带附件的LIST输入核拒绝；未变制品证据限定复用，不能称一次四项全绿。此前首轮、r2、r3均停在编译准备（固定API及夹具C++类型/名字问题），没有执行产品测试。未验证全部平台、真实Worker/MPP、Join/Window/Shuffle整链或完整规则。

SDK只沿既有checksum staging导出固定 `core_functions/scalar/math_functions.hpp`，SHA256 `53aca0f9fb3e02f92be6213cf0bbe0e958162ee322af65b5fe8397710175ced3`。没有复制ABI声明/计算内核或修改旧只读安装；环境准备发布新独立包 `7319d32c171202d93dca9fb1`，日常构建完成，未将构建当测试。原SDK和库版本仍为固定DuckDB2.0.0。

**原owner必要待办：** 已实际核读完整 `NormalizeFloatingNumbers.scala`、`NormalizeFloatingPointNumbersSuite.scala` 及Tagging原定义。原规则只改Window partition及equi-Join keys；固定SparkStrategies.scala:589–595/618–629由Aggregation策略调用normalize，AggUtils消费已准备参数；完整递归需要NormalizeNaNAndZero、TransformValues及现有ArrayTransform/结构与条件节点，NormalizeNaNAndZero本批限定域已实现并验证，[TransformValues](#transform-values-native)本批限定NativeMAP域已接，generic map递归仍待接入。固定DuckDB浮点hash内部的FloatingPointEqualityTransform不能冒充可输出canonical浮点列。本批独立adapter/测试与主线程接口已接合，限定验证范围如上。[原FLOAT/DOUBLE规则及Once](catalyst-rules.md#normalize-floating-numbers)本批已实际装配并验证限定Join Task与Window native fixture；完整复杂递归与生产接线仍分开验收。 主线程已确定最小查询级协作者为既有DefaultLiteralFactory、native comparison binder与本批normalizer binder；规则持有不可变callback，调用方保证查询绑定环境存活到优化结束，计划只持有owned snapshot。Rule已由主线程核实迁入永久src/CMake/Services与原Once位置；其真实消费者及验证边界由规则owner维护，不扩大成本地完整WindowExec Task。[TransformValues节点与native帧](#transform-values-native)本批已正式接入并按范围验证；完整规则generic map仍未接。没有另一套lambda模型、value cell或Task协议。原Once与限定规则已接，完整递归、完整WindowExec Task、跨分区Join/Window/Shuffle equality/hash资格与生产接线仍缺，不能因此升级模块。

<a id="unary-math"></a>
## UnaryMathExpression / UnaryLogExpression 与具体节点

[永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/math_expressions.hpp)/[实现](../../modules/query/catalyst/src/expressions/math_expressions.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 mathExpressions.scala:65–111 及该文件全部29个 UnaryMathExpression/UnaryLogExpression 具体类，已核读各定义。保留两个源基类、具体 RTTI 身份、child/copy、ImplicitCastInputTypes、nullable=true、FUNC_ALIAS/prettyName 与 funcName 区别；Log 默认 prettyName=ln，Rint=rint，ToDegrees/ToRadians 保留源 Java 方法名。UnaryLog 的渐近线0及 Log1p 的−1作为源描述信息保留，**本项目按既定 DuckDB 计算规则执行，不复制 JVM 值计算或按该信息截断 native 结果**。

PG bound FLOOR 的标准节点接线、整数原生转换与通用 NUMERIC 结果占位适配见 [LP-BOUND-41](planning-kernel.md#bound-floor)；新增断言源码未编译/运行，不以旧 unary-math 证据认证该入口。 CEIL/CEILING 的标准 Ceil/别名与配对声明边界见 [LP-BOUND-42](planning-kernel.md#bound-ceil)，同样仅源码未运行。SIGN 的标准 Signum、TINYINT/PG SMALLINT 边界和混合消费者探测见 [LP-BOUND-43](planning-kernel.md#bound-sign)，新增断言同样未运行。SQRT 的 PG 标准入口、DOUBLE 返回值及两种 IEEE 域边界见 [LP-BOUND-45](planning-kernel.md#bound-sqrt)，源码已补，未运行。CBRT 的负数域、DOUBLE 结果和 PG 接线见 [LP-BOUND-46](planning-kernel.md#bound-cbrt)，同样未运行。EXP 的原生溢出/下溢与 DOUBLE 接线见 [LP-BOUND-47](planning-kernel.md#bound-exp)，新增断言未运行。LN 的标准 Log/自然对数与 IEEE 域入口见 [LP-BOUND-50](planning-kernel.md#bound-ln)，源码已补，未运行。单参数 LOG/LOG10 的 Log10/别名接线见 [LP-BOUND-51](planning-kernel.md#bound-log10)，新增断言未运行。

29个节点为 Acos/Asin/Atan/Cbrt/Ceil/Cos/Sec/Cosh/Acosh/Exp/Expm1/Floor/Log/Log2/Log10/Log1p/Rint/Signum/Sin/Csc/Sinh/Asinh/Sqrt/Tan/Cot/Tanh/Atanh/ToDegrees/ToRadians。NativeInputType 描述采用原生 numeric 资格（Signum 另保留 interval 描述），实际输入转换和结果类型来自 DuckDB 绑定；不把 Spark 固定 DOUBLE 或 Ceil/Floor 的 LONG/Decimal 公式另造为 C++ 类型系统。未绑定时不伪造计算类型；完整 AnnotatedType 或 kind 改变会使 native 签名失效。

[原生 adapter](../../modules/query/native_planning/include/lemo/native_planning/catalyst_math.hpp)/[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_math.cpp)使用 system-qualified binder 冻结一个原始类型槽位的完整 native 表达式，保留其内部转换、bind data 与结果定义；编译时接入完整 child，不在普通算子之间导出/导入。Sec/Csc 由原生 reciprocal+cos/sin 组成，Rint 使用原生 round_even(x,0)，其余有实现的节点绑定实际 native 函数；字符映射仅作用于规划函数名，不承担 SQL 数据计算。

必要差异已从固定 DuckDB 2.0.0 numeric.cpp 实际核读：

| 描述 | 原生适配与边界 |
|---|---|
| Log / Log2 / Log10 | 分别绑定 ln/log2/log10；不能将 Log 绑定成 native 单参数 log（后者是log10）。Spark 的非正输入NULL截断不搬入计算；native 在 IEEE 模式给出 NaN/−∞，关闭时按引擎报错 |
| Ceil / Floor | FLOAT/DOUBLE 保持浮点结果，Decimal 使用 native width/scale0；不同于 Spark 的 LONG 或 p−s+1 公式 |
| Signum | 绑定 native sign，结果TINYINT，±0与NaN按native sign处理；不是逐bit复刻JDK DOUBLE signum。Signum(INTERVAL) 尚缺 native overload，明确拒绝，仍需 engine 扩展 |
| Rint | round_even(x,0) 的 ties-to-even 路径，非 ordinary round；已核 numeric.cpp:1236–1298、numeric_utils.hpp:19–35 的 tie/nonfinite/负零处理；不声称 NaN payload 逐bit兼容 |
| Acosh / Asinh / Atanh | 使用稳定的 native std::acosh/asinh/atanh 及 engine 域处理；不在C++框架复制源 log/sqrt/log1p 公式，也不声称与源公式逐bit一致 |
| Expm1 / Log1p | 由固定 DuckDB v2.0.0 的 [0006 补丁](../../patches/duckdb/0006-precise-unary-math.patch)扩展 core_functions，分别调用原生 std::expm1/std::log1p；保持零附近精度及负零。Log1p 沿 Ln 的 BindIEEEFloatingUnary 切换 IEEE/错误域，不用 exp(x)−1 或 ln(1+x) 近似代替 |

IEEE 是真实绑定依赖：numeric.cpp:23–41 在绑定时按 ieee_floating_point_ops 选择 callback，默认 true。Private final provider 将 IEEE bool 与 build/version/payload/dialect、完整参数、kind 和原生属性共同纳入定义身份；恢复先拒绝 IEEE 变化，再重绑比较快照，并递归核对恢复树的计算 callbacks/properties。仅允许固定 Decimal 路径中已核实的 statistics callback 清除，不忽略计算内核。没有把仅包含同名/同类型的快照当成全部环境身份；任意扩展/会话/UDF 的完整冻结仍待闭合。

实际源测试依据为 MathExpressionsSuite 的 testUnary:64–84 及29类对应的数值/NULL/隐式转换、Ceil/Floor/Decimal、Rint/Exp/Signum/Log、双曲函数及 interval Signum 案例，未运行 JVM suites；testUnary 默认普通区间不是全DOUBLE域证明。已核 DuckDB test_invalid_math、ieee_floating_points、test_pg_math、test_round_even、test_floor_ceil 的对应案例及实现；没有将其原始绿测作为本项目运行证据。

[catalyst_unary_math](../../modules/engine/duckdb/tests/unary_math_test.cpp)覆盖29个可计算节点×INTEGER/FLOAT/DOUBLE/DECIMAL四种类型×两种IEEE配置，经 SparkPlanner/EnsureRequirements/NativeTaskRegion 对照 SQL 的输出类型、值或原生错误类，含 NULL、重复和空输入。另覆盖0/−1/NaN/±∞、Expm1/Log1p 的 ±1e−20 精度、负零、−1两侧域边界、生产实例销毁后的同IEEE环境恢复及旧 native 构建拒绝、Signum interval拒绝、源 alias/funcName/渐近线、克隆/签名失效、lookalike 拒绝、复合 If child、新实例组合恢复、IEEE/dialect变化与定义身份；Rint 单独验证半单位ties、负零、NaN/∞和大有限数。

这些是表达式与完整本地 Task 的独立证据，未接入默认函数注册、完整 Analyzer/Optimizer、PG adapter 或跨 Worker 恢复；BinaryMath/LeafMath 见下节；其他数学族和[分支下推规则](catalyst-rules.md#push-foldable-into-branches)仍待闭合。


<a id="binary-leaf-math"></a>
## BinaryMathExpression / LeafMathExpression

同一 [math_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/math_expressions.hpp) / [实现](../../modules/query/catalyst/src/expressions/math_expressions.cpp)按固定 Spark 4.0.1 `mathExpressions.scala:46–56,120–176,1229–1261,1397–1462` 保留 BinaryMathExpression、LeafMathExpression，以及 Atan2/Pow/Hypot/Logarithm/EulerNumber/Pi 的具体身份、copy/左右孩子和 alias 合同。BinaryMath 继承左右孩子 NULL 属性；Logarithm 单独 nullable=true；LeafMath 无孩子、不可为 NULL、绑定后 foldable。未绑定节点尚未取得 DuckDB 类型事实，明确保持 unresolved；不伪造已绑定类型。

[原生 adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_math.cpp)将两个完整 AnnotatedType 槽冻结为原生绑定表达式，保留其内部隐式转换。编译时按索引接入完整孩子，不调用全局关系 Planner，不物化普通算子之间的数据。私有 final provider 固定 kind、原始输入、native 快照与 IEEE 环境，恢复重绑后核对快照及实际 callback/函数属性；签名或提供者不符拒绝。无转换的固定原生数学模板不额外引入 NULL；含 cast 的模板保守可为 NULL，因引擎注册转换可对非 NULL 数值返回 NULL。恢复同时核对该事实，不从数值类型推导任意 UDF 转换的非 NULL 性质。

| Spark 描述 | DuckDB 适配及保留差异 |
|---|---|
| Atan2(y,x) | 原生 atan2；保留 native signed zero，不执行 Spark 两参数各加0.0的归一化，因此负零象限可能不同 |
| Pow(base,exponent) | 原生 pow/std::pow；默认名称 POWER；IEEE=false 对0负幂按引擎抛错，不宣称与 JVM StrictMath 逐bit相同 |
| Hypot(x,y) | 固定 v2.0.0 [0007 补丁](../../patches/duckdb/0007-stable-hypot.patch)沿 Atan2 的原生二元注册方式增加 std::hypot；不以 sqrt(x*x+y*y) 代替，避免中间平方 overflow/underflow |
| Logarithm(base,value) | 原生 log(base,value) 的 log10 比值；不复制 Spark 的非正输入 NULL 截断。IEEE 及 checked 域错误由引擎处理，base=1 的行为也沿引擎 |
| EulerNumber / Pi | 分别构造原生 exp(DOUBLE 1) / pi()，C++ 框架不存储、计算数学常量内核；这是原生固定函数的无输入定义，不是每行 C++ callback |
| Logarithm(value) | 保留源构造的 EulerNumber 左孩子，按源 Euler 快路径绑定 native ln(value)。恢复身份包含 natural-log 标记；左孩子类别变更会使绑定失效，不能仅凭相同输入类型继续复用 |

实际核读固定 DuckDB numeric.cpp 的 Exp、Pow/BindIEEEFloatingBinary、LogBase、Pi 和 Atan2；Hypot 在原生元数据、生成器和 autoload 索引登记，使用同一 managed 依赖构建流程。Native build 身份升为16；旧包不原地修改，Task 消息布局不变。

[catalyst_binary_math](../../modules/engine/duckdb/tests/binary_math_test.cpp)覆盖四节点×INTEGER/FLOAT/DOUBLE/DECIMAL左右16组合×两IEEE环境，通过 SparkPlanner/EnsureRequirements/NativeTaskRegion 与 SQL 对照完整类型、值或错误类，包含两侧NULL、重复、空输入、NaN/∞与特殊域；另以已知反例独立检查 Hypot 的大/小数稳定性及 Atan2 负零，核对 alias、源 NULL 属性、签名失效、实例销毁后恢复、IEEE 身份和变化拒绝、伪提供者拒绝、完整 If 孩子替换及注册 NULL cast 的真实 Task/IsNull 结果。LeafMath 检查带NULL输入行仍输出常量、新实例恢复及自然对数专用路径。固定 Spark MathExpressionsSuite 的 binary helper:96–116、leaf:202–207、Pow:509–512、Hypot/Atan2:629–636、Logarithm:639–668 和 DuckDB test_pow/test_trigo/test_pg_math 已核读；上游套件未运行，当前结果以本次 runner 报告为准。

本节不代表默认 Analyzer/函数注册/Optimizer、PG adapter、跨 Worker 恢复或整个数学族已完成；分支下推仍须完整资格与后端求值证明。


<a id="factorial"></a>
## Factorial

[Factorial 永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/math_expressions.hpp) / [实现](../../modules/query/catalyst/src/expressions/math_expressions.cpp)对应固定 Spark 4.0.1 `mathExpressions.scala:633–668`。保留独立 UnaryExpression + ImplicitCastInputTypes 身份、child/copy、null-intolerant、nullable=true 及 foldable/确定性沿孩子传播，不继承 UnaryMathExpression。源 Factorial object 的数值查表和 eval/codegen 不迁入框架；输入/结果类型、函数绑定和计算由 DuckDB 提供。

[原生绑定及恢复](../../modules/query/native_planning/src/catalyst_binding/catalyst_math.cpp)使用 system-qualified factorial，冻结原始完整输入 AnnotatedType、内部转换及 native 快照。输入先按原生 integral 家族检查，随后由原生函数 binder 决定实际允许的转换；TINYINT/SMALLINT/INTEGER 有执行验证，BIGINT 不可隐式缩成 INTEGER，按引擎明确拒绝，不插入 Gather 或自行窄化。公开绑定不执行参数，编译时将完整 child 接到原始槽位。私有 final provider 防止任意同名 callable 冒充；恢复重绑并核对快照、类型、属性及原生 callback，拒绝陈旧输入和变更的 dialect/build。该内核没有 IEEE callback 分支；相同定义在 IEEE 配置变化后仍可恢复，不人为添加该依赖。

实际核读固定 DuckDB v2.0.0 numeric.cpp 的 FactorialOperator/FactorialOperatorFun：INTEGER 输入、HUGEINT 结果、负数及乘法溢出抛 OutOfRange。与 Spark 的 LONG 结果、只接受[0,20]且范围外NULL不同，native 21!/30!/33!仍可得到非NULL；34!已超出signed128范围。保留 DuckDB 计算规则，不在框架加 Spark 范围截断或返回值窄化。

[catalyst_factorial](../../modules/engine/duckdb/tests/factorial_test.cpp)通过 SparkPlanner/EnsureRequirements/NativeTaskRegion 对照 native SQL，覆盖三种允许的输入类型、NULL/重复/空输入、0/1/5/20/21/30/33、负数和34/40错误。独立断言验证0!=1、5!=120、21!精确值、最小/最大INTEGER和负数/溢出的 OutOfRange 类；非法常量绑定和编译本身不执行该计算。另覆盖节点属性、克隆/输入失效、Origin/tag保留、伪提供者、完整If孩子、ConstantFolding 的原生求值及未选错误分支、原实例销毁后恢复、IEEE无关变化及dialect拒绝。固定 Spark MathExpressionsSuite:422–430 的 Factorial 用例与 DuckDB test_factorial.test 已核读，上游套件未运行；实际执行以本轮runner报告为准。

这是永久表达式与本地Task验证；默认Analyzer/函数注册、PG adapter、完整BindingEnvironment/UDF部署身份与跨Worker恢复仍待后续模块闭合。


<a id="bin-hex"></a>
## Bin / Hex 与 DefaultStringProducingExpression

[字符串结果 trait](../../modules/query/catalyst/include/lemo/catalyst/expressions/default_string_producing_expression.hpp)对应固定 Spark 4.0.1 `Expression.scala:1473–1475`。C++ mixin 保留该 trait 身份及 DuckDB VARCHAR 默认类型；[Bin/Hex](../../modules/query/catalyst/include/lemo/catalyst/expressions/math_expressions.hpp)分别保留 `mathExpressions.scala:1007–1023,1118–1149` 的独立 UnaryExpression、ImplicitCastInputTypes、child/copy 与字符串结果身份。Hex 的实际类型/collation 从原生绑定取得，不另建 Spark StringType 或字符编码计算。未绑定节点 unresolved，不把默认字符串类型当成已完成原生绑定。

[原生 adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_math.cpp)使用 system-qualified bin/hex，冻结原始完整 AnnotatedType 槽及内部转换。Private final provider 固定 Bin/Hex kind、原生快照、结果可空及NULL传播事实，恢复重绑并核对这些事实和callback/属性；错用另一个节点的定义、伪提供者和原始输入类型变化明确拒绝。无准备步骤的固定编码内核不额外产生NULL；含任何cast或其他准备的模板保守可空，不能从输入是数值推导非NULL。编译把完整 child 接入原始槽，不导出/导入或在C++实现逐字节转换。该内核无IEEE callback依赖，IEEE配置变化不强制拒绝；dialect/build和实际绑定事实变化继续拒绝。

固定 DuckDB v2.0.0 `extension/core_functions/scalar/string/hex.cpp` 的 HexFun/BinFun、ToHexFunction/ToBinaryFunction、64/128位/字符串算子及 AddHexParam 已核读。接口候选采用原生 numeric/string/BLOB/BIGNUM 家族，最终接受与隐式转换由原生binder决定，不声称候选家族所有类型都具备重载。

| 描述 | 保留的 DuckDB 语义 |
|---|---|
| Bin | 保留原生 signed/unsigned/128位整数及VARCHAR/BIGNUM重载；字符串直接编码字节，例如 bin('13')='0011000100110011'，不按 Spark 的 LongType 转换解析成整数13 |
| Hex | 保留原生整数、VARCHAR/BLOB/BIGNUM重载；UTF-8及嵌入NUL/高位字节由引擎处理，结果大写；原生collation/类型规则为权威，不硬套 Spark 的字符串类型回传 |
| 宽数值 | 128位负数保留128位宽度，不窄化到Spark LONG；BIGNUM沿原生重载处理。FLOAT/DOUBLE/DECIMAL等是否可绑定由实际native重载决议，不自行插入窄化cast |

[catalyst_bin_hex](../../modules/engine/duckdb/tests/bin_hex_test.cpp)通过 SparkPlanner/EnsureRequirements/NativeTaskRegion 与 SQL 对照：signed/unsigned十种整数类型、64/128位边界、BIGNUM、VARCHAR/BLOB、UTF-8/嵌入NUL、NULL、重复、空输入及实际拒绝的重载；并独立核对源Bin(13)、Hex(-28)/Spark SQL/三重的示例、native字符串Bin与128位负数宽度。另覆盖trait RTTI、Origin/tag、克隆/签名失效、kind混用、伪提供者、完整If孩子、自定义NULL cast、新实例恢复和环境边界。Collation与ConstantFolding的消费者检查归同一入口，含未选分支转换错误。固定 Spark MathExpressionsSuite:470–472,592–606，以及 DuckDB `test/sql/function/string/hex.test` 已核读；上游套件未运行，实际结果以本轮runner报告为准。

本节不代替 Unhex/RoundBase 等相邻节点、完整默认 Analyzer/函数注册/Optimizer、PG adapter、完整 BindingEnvironment 或跨Worker恢复验证。PushFoldableIntoBranches仍须其余永久依赖和原生求值资格齐备后按完整源机制安装。


<a id="round-base"></a>
## RoundBase / Round / BRound

PG bound ROUND 的冻结 precision、NUMERIC 占位/实际类型与共同类型探针见 [LP-BOUND-48](planning-kernel.md#bound-round)；primitive 完整参数/绑定期 NULL 剪枝与 Decimal foldable 精度接线见 [LP-BOUND-49](planning-kernel.md#bound-round-controls)。新增断言仅源码，未编译/运行，不用本节旧证据认证新入口。

同一 [math_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/math_expressions.hpp) / [实现](../../modules/query/catalyst/src/expressions/math_expressions.cpp)按固定 Spark 4.0.1 `mathExpressions.scala:1479–1749` 保留 RoundBase 的 BinaryExpression、ImplicitCastInputTypes、SupportQueryContext；left=child、right=scale、nullable=true、foldable只看child。保留 Round/BRound 两个具体身份、默认scale0、构造时捕获ANSI标记、copy与查询上下文。先检查 Numeric/INTEGER 类型，再检查scale.foldable并报告NON_FOLDABLE_INPUT；未绑定时不伪造类型事实。原JVM数值内核、BigDecimal舍入和Decimal precision公式不移入框架。

[原生 adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_math.cpp)用DuckDB编译及求值一次foldable INTEGER scale，冻结其原表达式、native快照和值，再用原始child AnnotatedType槽位与真实scale常量绑定 round/round_even。DECIMAL依赖该常量推导返回类型，不能将scale替换为普通类型槽。相同类型的scale值改变会使定义失效；完整原scale可保持绑定，ConstantFolding产生的同值INTEGER Literal也可保持，不重新执行原scale计算。其他结构变化必须重新绑定。

编译将完整数值child接入原始槽位，scale已作为原生常量保存在定义内。scale=NULL时构造有原生返回类型的NULL表达式，执行树不包含数值child引用，保留源“scale先行且NULL跳过child”合同；仍检查孩子的合法描述，不把未解析或未支持节点静默当作成功。Private final provider核对kind、ANSI、两个原始输入类型及scale身份；恢复重绑检查快照、类型/求值属性和实际callback，不放宽kernel检查来接受不同绑定。

| 源合同 | 必要原生适配 |
|---|---|
| Round HALF_UP / BRound HALF_EVEN | 分别绑定native round / round_even；整数与Decimal使用引擎精确整数舍入，浮点使用引擎乘除10幂再舍入，不声称与JVM BigDecimal全部输入逐bit相同 |
| Decimal结果类型 | 完全使用native resolver的width/scale、carry扩宽和overflow检查；不套用Spark p−s+1公式 |
| ANSI标记与查询上下文 | 源标记/身份及按ANSI开关初始化上下文保留；本项目计算统一沿native checked overflow，不实现Spark ANSI=false的整数环绕内核 |
| 常量scale与NULL顺序 | 源foldable要求保留；DuckDB直接函数支持动态precision不表示该Spark节点可接受字段scale。NULL scale的数值孩子必须不执行 |

固定 DuckDB v2.0.0 numeric.cpp 的 RoundFun/RoundEvenFun、RoundIntegerOperator、RoundDivide、ResolveDecimalRoundPrecision、BindDecimalRoundPrecision/GetNonNullConstant、RoundPrecisionFunctionData，及原生函数serde已核读。实际原生恢复核查暴露了carry扩宽后的参数再推导问题：`DECIMAL(4,0),scale=-4` 的kernel核对失败。固定 [0008补丁](../../patches/duckdb/0008-decimal-round-bind-state.patch)在DuckDB bind data保留原始完整Decimal类型，并沿Serialize/Deserialize callback保存该类型与target_scale，通过原resolver恢复，不改变舍入算法；原始类型不从物理cast后的child重新猜测。共享precision数据的Copy/Equals也保留该事实。另以 [0009补丁](../../patches/duckdb/0009-decimal-round-null-precision.patch)允许round/round_even的NULL precision：仅以0推导该NULL的完整原生Decimal类型，不改变Trunc的NULL策略。native构建身份升为18，旧包不原地修改，旧身份继续拒绝。

[catalyst_round](../../modules/engine/duckdb/tests/round_test.cpp)以完整NativeTaskRegion对照SQL：两种模式、signed/unsigned整数、FLOAT/DOUBLE与多种Decimal，scale−6…6、极端INTEGER scale、NULL/重复/空输入、carry跨物理宽度与overflow。独立断言核对25/2.5 ties、NULL scale跳过失败cast孩子、非foldable scale拒绝、同类型改值失效与同值折叠Literal、完整If孩子、两ANSI标记下原生overflow，以及原实例销毁后的Decimal carry恢复。计数cast验证scale仅求值一次，Task恢复/重复编译不重算；原生round/round_even/trunc的多轮序列化检查覆盖共享precision状态，另验证Origin/tag/query context、kind/ANSI身份、伪提供者及真实ConstantFolding的scale替换。固定 MathExpressionsSuite:671–881、ExpressionTypeCheckingSuite:594–654，以及 DuckDB test_round/test_round_even/test_round_integers 已核读；上游套件未运行，当前结果以本轮runner报告为准。

本节是该源家族的永久结构与原生绑定，不代表默认Analyzer/Optimizer/PG接线、完整BindingEnvironment或跨Worker恢复已完成。


<a id="string-predicates"></a>
## StringPredicate / Contains / StartsWith / EndsWith

[string_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/string_expressions.hpp) / [实现](../../modules/query/catalyst/src/expressions/string_expressions.cpp)对应固定 Spark 4.0.1 `stringExpressions.scala:518–534,614–628,658–677,707–726`，保留 StringPredicate 的 BinaryExpression、Predicate、ImplicitCastInputTypes 与三个具体节点身份。结果为原生BOOLEAN，输入要求为原生VARCHAR家族；未绑定节点尚未resolved。StartsWith/EndsWith的固定源inputTypes确有三项重复要求，但children仍为二个；沿ExpectsInputTypes的zip合同只检查配对位置，不新增第三operand。

[原生接口](../../modules/query/native_planning/include/lemo/native_planning/catalyst_string_predicate.hpp) / [实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_string_predicate.cpp)分别绑定 system contains/starts_with/ends_with。只接受字符串描述，不能因native contains还有list/map/struct重载而让它们进入该源家族。两个完整AnnotatedType槽、内部collation准备、结果NULL事实和native快照由私有final provider冻结；编译接入完整左右孩子，C++不实现UTF8搜索、排序key或ICU计算。直接固定内核不额外产生NULL；存在任何准备时保守nullable，不从函数名或VARCHAR输入推导全部变换保持非NULL。kind、类型/注释或提供者不符拒绝。default_collation参与定义身份及恢复门禁，恢复重绑对照快照、NULL事实、实际callback/属性；dialect/build继续沿内部快照检查。它不代表完整BindingEnvironment已完成。

实际核读固定 DuckDB v2.0.0 `src/function/scalar/string/contains.cpp`、`extension/core_functions/scalar/string/starts_with.cpp`、`src/function/scalar/string/suffix.cpp`，及FunctionBinder的collation准备：contains/starts_with声明PUSH_COMBINABLE_COLLATIONS，会改写两个参数；ends_with为suffix alias，未声明相同准备，沿原生byte suffix规则。这些计算与collation采用DuckDB合同，不复制Spark CollationSupport的trim/UTF8_LCASE/ICU StringSearch，也不把任意排序key上的byte搜索称为Spark ICU等价。Spark collationId不另造为第二套类型系统，完整原生collation类型由输入和绑定事实保留。

固定 FunctionSerializer 的通用反序列化会重新调用 ResolveFunction/PushArgumentCollations；已复现 contains(lower(#0),lower(#1)) 恢复成双层lower。[0010补丁](../../patches/duckdb/0010-string-predicate-collation-serde.patch)只为无bind data的VARCHAR contains和starts_with注册原生Serialize/Deserialize回调，沿现有专用回调路径直接恢复已准备的children/签名/内核，不改变搜索计算，不全局跳过binder。ends_with未修改。构建身份升为19，旧只读包不原地修改。测试核对三种collation和三节点的三次连续原生expression恢复，以及完整Task原生计划序列化/恢复后的执行。

[catalyst_string_predicate](../../modules/engine/duckdb/tests/string_predicate_test.cpp)通过SparkPlanner/EnsureRequirements/NativeTaskRegion对照SQL，覆盖三节点、plain/nocase/noaccent/组合collation、空needle、UTF-8/嵌入NUL/较长字符串、左右NULL、重复/空输入、源zip合同、Origin/tag、ConstantFolding及未选分支转换错误、克隆/类型失效、非法非字符串重载、kind混用与伪提供者、完整If孩子、生产实例销毁后恢复、default_collation/dialect变化。另以显式collated属性核对实际准备树；独立断言证明native ends_with在nocase场景与contains/starts_with行为不同，不以alias推定一致。固定 StringExpressionsSuite:200–223,2027–2033、CollationSupport.java:71–185和DuckDB test_contains/test_starts_with/test_suffix/test_strpos_collate已核读；上游套件未运行，当前运行结果以本轮runner报告为准。

ExpressionBuilder、BinaryPredicate/StaticInvoke的BLOB描述链及默认函数注册/Analyzer、PG接线未由本节完成；不把字符串节点用于伪装该二进制路径。分支下推仍须补齐其余源依赖与后端求值资格。


<a id="string-unary"></a>
## Length / BitLength / OctetLength / Ascii / Chr

[string_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/string_expressions.hpp) / [实现](../../modules/query/catalyst/src/expressions/string_expressions.cpp)分别保留固定 Spark 4.0.1 `stringExpressions.scala:2433–2458,2474–2501,2518–2546,2749–2779,2797–2829` 的五个独立 UnaryExpression/ImplicitCastInputTypes 节点；Chr另保留DefaultStringProducingExpression身份。没有虚构共同的Spark表达式家族。共享NativeStringUnaryDefinition只是后端绑定事实接口。完整结果类型/注释由原生绑定提供；未绑定节点不伪造已解析状态或返回类型。

| 永久描述 | 原生绑定与保留差异 |
|---|---|
| Length | VARCHAR绑定length（UTF-8 codepoint数），BLOB绑定octet_length（字节数）；不误选length_grapheme，不让native LIST/BIT重载进入该源STRING/BINARY家族 |
| BitLength | VARCHAR/BLOB均绑定bit_length，按原生字节数计位；固定原档缺BLOB重载，由下述引擎补丁补齐 |
| OctetLength | VARCHAR绑定strlen，BLOB绑定octet_length；不把原生不存在的octet_length(VARCHAR)当已有能力 |
| Ascii | 绑定原生ascii(VARCHAR)，首个Unicode codepoint、空串0，不仅是ASCII字节；不自造非法UTF-8修复策略 |
| Chr | 接受原生integral候选，实际重载/隐式cast由binder决定；固定原生重载为INTEGER→VARCHAR。保留完整Unicode codepoint、非法/负数抛错；不复制Spark LONG的负数空串或低8位截断。例353为š、256为Ā，与源结果a/NUL有意不同 |

三个长度节点采用 DuckDB BIGINT 结果。查询入口的 INTEGER 转换独立于节点，见[方言和物理签名选择](planning-kernel.md)。Chr不因Spark LONG合同而在框架中隐式窄化所有BIGINT；绑定失败仍正常报告。已读固定 DuckDB v2.0.0 `src/function/scalar/string/length.cpp:19–138,285–373`、`extension/core_functions/scalar/string/ascii.cpp`/`chr.cpp`、`string_common.hpp:29–41`及utf8proc_wrapper的codepoint校验；字符、字节、NULL、异常均沿原生计算。长度和ascii内核不添加collation trim/lower准备，输入collation仍属于完整原生类型。

[0011补丁](../../patches/duckdb/0011-bit-length-blob.patch)仅给原生BitLengthFun增加BLOB签名，复用既有BitLenOperator、BIGINT结果、DEFAULT_NULL_HANDLING与BitLengthPropagateStats；直接读BLOB字节，不转VARCHAR或解释UTF-8。未修改原BIT重载。补丁纳入固定依赖配方，构建身份20；旧只读包不原地修改。

[原生接口](../../modules/query/native_planning/include/lemo/native_planning/catalyst_string_unary.hpp) / [实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_string_unary.cpp)以五个独立重载绑定节点，私有final provider冻结kind、完整输入/结果、准备树、NULL事实、default_collation及native快照。编译替换完整孩子，不插入导出/导入或物化。直接固定kernel保持非NULL；任何native准备均保守nullable，不能假定隐式cast不会产生NULL。恢复重绑核对快照/NULL事实/实际callback及属性，拒绝类型陈旧、kind混用、伪provider和环境变更。它不是完整BindingEnvironment或任意UDF身份恢复的证明。

[catalyst_string_unary](../../modules/engine/duckdb/tests/string_unary_test.cpp)以SparkPlanner/EnsureRequirements/NativeTaskRegion生成完整原生计划，再经DuckDB序列化、恢复及类型准备后执行，对照SQL。覆盖VARCHAR/BLOB、四种collation、组合Unicode/嵌入NUL/非法UTF-8字节BLOB、较长输入、空/NULL/重复、Chr整数候选和非法codepoint、自定义隐式cast产生NULL、Origin/tag、克隆/签名失效、伪provider/kind混用、完整If孩子、ConstantFolding未选错误分支、生产实例销毁后的新实例执行及环境拒绝。源示例独立核对4字符/8字节/64位和5字节/40位；Chr差异有独立预期。当前运行状态以runner实际报告为准，不由测试存在推定通过。

固定Spark StringExpressionsSuite:366–384,455–465,1139–1182，DuckDB test_length/test_bit_length/test_ascii及null_byte中相关断言已核读，上游套件未运行。PG bound 的 length/char_length/octet_length 已接相同 Length/OctetLength，公开 INTEGER Cast 与分析接线、未运行状态见 [LP-BOUND-30](planning-kernel.md#bound-text-length)；这不改变上述原始节点 BIGINT 合同。BitLength 的 PG 名称/标准节点入口续接见 [LP-BOUND-32](planning-kernel.md#bound-bit-length)，同样未运行；Ascii 的 PG 名称/标准节点入口另见 [LP-BOUND-39](planning-kernel.md#bound-ascii)，新增断言源码未运行；Chr 的 PG 入口及字面量/普通列转换边界另见 [LP-BOUND-40](planning-kernel.md#bound-chr)，同样仅源码未运行；其余默认函数注册/Analyzer 与完整相关函数族仍未在本节闭合。


UnresolvedFunction七字段未解析描述、ExpressionInfo说明元信息和FunctionIdentifier分段身份的固定源码、适配与待办归[函数注册表合同](catalyst-rules.md#function-registry)。节点存在不代表FunctionResolution/SessionCatalog目录lookup、原生函数绑定或Guard函数分支已接入；执行仍由DuckDB承担。


<a id="star"></a>
## Star 与 ResolvedStar 描述

[Star/ResolvedStar](../../modules/query/catalyst/include/lemo/catalyst/analysis/star.hpp)对应固定Spark4.0.1 `unresolved.scala:432–444,901–905`。Star保留NamedExpression抽象及expand(plan,resolver)；name/ExprId/type/nullability/qualifier/toAttribute/newInstance均拒绝未解析访问，resolved=false。ResolvedStar保留owned NamedExpression列表，但按源仍是Unevaluable leaf、resolved=false；payload参与结构相等/hash/clone和诊断，不作为普通children展开，不添加SQL值计算或C++eval接口。C++构造时拒绝null元素以避免未定义行为。

该描述不等于UnresolvedStar/UnresolvedStarBase、table.*、struct.*或single-pass NameScope展开已移植；这些类型仍待补。具体支持的列表/函数展开及限制归[ResolveReferences owner](catalyst-rules.md#resolve-references)，不据Star类存在外推所有星号语法。


<a id="current-time"></a>
## 当前时间与时区描述

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `datetimeExpressions.scala:48–71,114–157,183–186,213–228,248–257` 为底稿。[正式节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/current_time.hpp)保留CurrentTimestampLike、CurrentTimestamp、Now、CurrentTimeZone、CurrentDate与LocalTimestamp，及[TimeZoneAwareExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/time_zone_aware_expression.hpp)的缺时区不resolved、不可变with_time_zone、TIME_ZONE_AWARE_EXPRESSION与CURRENT_LIKE模式。CurrentTimestamp/Now为foldable但不得直接求值；CurrentTimeZone按源Unevaluable并保留DefaultStringProducingExpression身份，不将其改成foldable。无C++时钟求值或行计算。

类型采用DuckDB语义：绝对current_timestamp/now为TIMESTAMPTZ，本地无时区localtimestamp为TIMESTAMP，current_date为DATE，current_timezone为VARCHAR。zone_id_for_type对无时区TIMESTAMP返回UTC，其余使用已指定时区；具体时区合法性和换算由原生后端负责，不复制JVM ZoneId/SHORT_IDS规则。当前cache identity采用显式native时区ID文本，不承诺跨不同别名的Literal对象去重；常用IANA及错误域的验证范围见[规则owner](catalyst-rules.md#compute-current-time)。Java短ID/offset域的完整等价与后端规范化能力留为expressions/native适配待办，不以猜测别名或固定偏移替代引擎。

[ResolveTimeZone与ComputeCurrentTime](catalyst-rules.md#compute-current-time)分别负责设置分析时区和一次改写内的时钟替换。描述节点本身不读取系统时间，缺少必要收尾时原生compiler继续拒绝未消除节点。ResolveTimeZone 在 Resolution 内运行，ComputeCurrentTime 在 [FinishAnalysis](catalyst-rules.md#finish-analysis-pipeline) 中运行。具体时间函数还须逐项核对前端映射和绑定。


<a id="current-context"></a>
## CurrentDatabase / CurrentCatalog / CurrentUser

固定Spark 4.0.1提交`29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`expressions/misc.scala:207–235,348–355`：三类都是LeafExpression、DefaultStringProducingExpression与Unevaluable，非NULL原生VARCHAR、foldable=false、CURRENT_LIKE pattern。CurrentDatabase的源prettyName是current_schema；CurrentUser取FunctionRegistry.FUNC_ALIAS（原tag名functionAliasName）或current_user。[正式C++节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/current_context.hpp)保留这些结构；共享tag在expressions/function_alias.hpp，FunctionRegistry::func_alias指向同一tag，避免expressions反向依赖analysis库。当前尚未安装完整builtin registry/PG函数映射，别名tag测试不等于user()/session_user() SQL入口已接通。

[ReplaceCurrentLike及CurrentUserContext](catalyst-rules.md#replace-current-like)负责目录/用户元数据固化；节点本身不读取会话、目录或本机用户，不执行数据计算。Spark的CurrentDatabase表示namespace，并不授权PG adapter按同名函数直接映射；PG数据库/schema/catalog对应关系仍须由正式adapter和Catalog合同明确。


<a id="map-sort-native"></a>
## MapSort / MapFromArrays 与原生 Map 构造

固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读collectionOperations.scala:899–949、complexTypeCreator.scala:303–346、CollectionExpressionsSuite:683–703与ComplexTypeSuite:412–456。[正式节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/map_sort.hpp)保留MapSort(base)及MapFromArrays(left,right)，完整AnnotatedType输入/输出、NULL传播、类型更改后绑定失效、copy/hash/equality合同。不可变native definition包含kind和原生快照，不保存连接；Scala MapBuilder可变状态不移入LP，实际计算状态由DuckDB管理。

[原生适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_map.cpp)通过system.main的原生函数构造完整表达式。MapFromArrays使用map(keys,values)，仅接受LIST，保留输入顺序；NULL数组返回NULL，重复/NULL key及长度不一致由DuckDB报错，不模拟Spark LAST_WIN或浮点key规范化。显式MapSort使用map_from_entries(list_sort(map_entries(base),'ASC','NULLS FIRST'))，base仅出现一次。固定DuckDB list_sort.cpp:52–83对整个entry准备排序键，较Spark仅按key排序多要求value可排序；当前限定非alias整数key/value，唯一key决定顺序，不将该组合方案宣称所有Map类型的等价实现。复杂key/value需原生key-only扩展及聚焦验证。

快照恢复前重建当前原生程序并核对build、兼容模式、payload和属性；不一致拒绝并要求重绑。局部编译将冻结输入槽替换为完整child原生表达式，不添加算子间物化或C++行计算。MapSortBackend接口归表达式层，native适配不反向依赖optimizer；后端对顺序敏感原生MAP保留原键的资格与[规则合同](catalyst-rules.md#insert-map-sort)一致。

[聚焦测试](../../modules/query/catalyst/tests/insert_map_sort_expression_test.cpp)覆盖真实整数Map排序/NULL/空、ASC不受默认DESC影响、MapFromArrays顺序/NULL和构造错误、失效绑定、生产者销毁后的独立实例恢复、真实native后端保持分组/分区计划，以及未资格类型的明确拒绝。结构fixture仍只证明规则改写，不等于native compute。完整Task、PG、分布式Shuffle及完整FinishAnalysis未由这些场景证明。


<a id="with-common-expression"></a>
## With：公共表达式定义、引用与作用域身份

固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的 `expressions/With.scala:29–168`已核读全文。[正式节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/with.hpp)保留 With(child,defs)、CommonExpressionDef(child,id)、CommonExpressionRef(id,dataType,nullable)及CommonExpressionId(id,canonicalized)，全部Unevaluable；不在C++层计算值或保存DuckDB上下文。类型直接使用DuckDB，引用额外保存原有TypeAnnotations。

CommonExpressionId使用独立原子序号；规范化按源作用域编号，child树中嵌套With的映射规模先计入，当前defs随后编号，外层定义的引用在当前映射中不存在时保持身份。复制With时，定义的完整原生类型、NULL性或注释变更会更新body中同ID引用；对定义在外层With、却被同作用域AggregateExpression直接引用的非法形状，保留源构造保护。工厂With.make按源顺序创建defs及refs，不作为SQL parser或另一个求值器。

With必须经过[RewriteWithExpression](catalyst-rules.md#rewrite-with-expression)降低为合法表达式/Project；未降低的节点没有原生执行路径。定义/引用的聚合保护、嵌套规范化与类型传播由[聚焦测试](../../modules/query/catalyst/tests/rewrite_with_expression_test.cpp)验证；这些结构合同不证明完整Task内多阶段原生计划或生产SQL入口已经接通。

[聚合重复值敏感性](catalyst-rules.md#aggregate-normalization)是原生绑定语义事实：AggregateFunction与NativeAggregateDefinition默认保守false；真实NativeAggregateFunction仅在输入绑定匹配时消费固定DuckDB distinct_dependency。此属性不提供新的计算或聚合状态实现，不靠显示名推断。

[排序删除资格](catalyst-rules.md#eliminate-sorts)另由sort_order_irrelevant事实提供，默认false并要求绑定匹配；当前仅经固定kernel核验的Count/CountStar提供true。它与duplicate_agnostic、一般order_dependent事实分开，不按名称或不敏感于重复值推导可删排序；其它聚合函数资格及generic callable分类留原规则owner补核。


## Greatest：独立标准 n-ary 节点（仅源码）

固定 Spark Greatest 与 Least 并列定义，保自己的类身份、参数/NULL/复制/
类型校验及同类 canonical 收集。NativeGreatestBinding 复用同形类型事实，
原生 provider 按 GreatestFun 独立认证并恢复，不能与 Least 混淆。PG bound
接线、共同类型及单参计算身份、plain 类型/环境、非 INTEGER 保序和剩余边界
统一归 [LP-BOUND-38](planning-kernel.md#bound-greatest)。未安装 V2 pushdown，
新增断言未编译/运行，不代表真实 PG/Task 或恢复认证。

<a id="least-native-prerequisite"></a>
## Least：n-ary节点、canonicalization与固定native资格

[永久Least](../../modules/query/catalyst/include/lemo/catalyst/expressions/least.hpp)及[实现](../../modules/query/catalyst/src/expressions/least.cpp)对应固定Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `expressions/arithmetic.scala:1191–1264`；已核 `Expression.scala:1366–1392` 的FIFO gather/orderCommutative，以及 `ArithmeticExpressionSuite.scala:590–648` 的Least、NULL/类型/nullable等断言和711–727 codegen测试归属。上述源文件SHA256/Git blob对上固定索引。未运行JVM；JVM interpreted/codegen的计算职责由DuckDB替代，不在C++保存或执行Spark计算内核。

| 源合同与本轮范围 | 当前永久机制及真实消费者 |
|---|---|
| ComplexTypeMergingExpression + CommutativeExpression；任意arity | 保留两抽象组合及immutable children；≤1参数抛WRONG_NUM_ARGS，异型返回DATA_DIFF_TYPES及functionName/dataType参数，类型与annotation归现有DuckDB类型/merge合同。不可按两个literal窄化节点 |
| nullable/foldable/all children | 两属性精确沿所有children的forall；原始未绑定节点仍可能foldable，但resolved=false/deterministic=false/throwable保守，不把foldable误当native可执行资格。固定native已绑定后计算、NULL跳过/全部NULL及所有孩子的错误交给DuckDB，不在C++求min |
| canonicalized | 新补原[order_commutative](../../modules/query/catalyst/include/lemo/catalyst/expressions/commutative_expression.hpp)，调用原FIFO gather，收集叶子canonicalized后stable hash排序；原binary helper复用同一段排序，不改变阈值/策略。原未绑定及已绑定INTEGER的Least只展平同类相邻节点、保留重复，用新n-ary Least构造canonical，不套MultiCommutativeOp；LP-BOUND-37新增已绑定域按普通孩子canonical复制保序/分组，未扩重排资格。原执行树不改；with_new_children仍保留原TreeNode同arity保护，n-ary展平不绕过保护 |
| native资格/恢复 | [永久adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_least.cpp)原批次支持精确INTEGER；[LP-BOUND-37](planning-kernel.md#bound-least) 后扩至 plain complete 非嵌套/alias/annotation 的同型原生标量，新增域仅源码未验证。LP只保存NativeLeastBinding的类型/consistent/volatile/can_throw事实，不保存连接、函数指针、kernel、快照或执行状态；事实与arity无关，类型变化失效。native compiler按当前arity重建完整slot布局，先核system.main.least原始overload/signature/callbacks/properties与固定LeastFun，再允许其bind callback；检查实际同型返回/无隐藏cast及原slot顺序。编译时重新核builtin与语义事实，环境变化或未知kernel明确拒绝，不凭名字接受UDF |
| 实际交接 | [CatalystExpressionCompiler](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)将孩子编入完整DuckDB表达式；[EliminateLimits](catalyst-rules.md#eliminate-limits)实际构造Least(inner,outer)，由query-owned binder和evaluator执行。PG LEAST 入口已按 LP-BOUND-37 接线，单参数恒等、多参数标准节点，未运行；当前完整默认Optimizer仍拒绝，不声称全域Task已验 |

[Least直接测试](../../modules/engine/duckdb/tests/least_test.cpp)验证真实n-ary INTEGER/NULL/全NULL、nullable/nonfoldable、原树/操作数身份、同arity保护、额外arity新节点及canonical展平的真实重绑、重复/分组/排列与叶子canonicalization、类型改变失效、0/1参数错误、异型拒绝、native事实失效、所有child错误；隔离DB内替换真实catalog resolver，证明未知callback在调用前被拒绝并恢复原注册；真实DuckDB生成批次上的列slot映射/重复输入/NULL向量求值、producer销毁后在独立引擎重编LP及恢复native snapshot。后者只证表达式，不代表完整Task/Stage恢复。DOUBLE 绑定与值、非 INTEGER 规范化保序及 singleton 计算类型的断言尚未运行，不由旧INTEGER制品证据认证。

未将纯类型/identity测试算作所有类型或SQL执行。

### 固定builtin声明出口

固定DuckDB **2.0.0** `extension/core_functions/include/core_functions/scalar/generic_functions.hpp:48–58` 提供LeastFun；整个原文件SHA256 `faa66912bf74a219a67bf1cc8b41860f63cb98581f57652e230badff7dca7f80`，同版 `extension/core_functions/scalar/generic/least.cpp:122–190,241–309,322–324` 提供向量NULL跳过、类型准备和固定原型，SHA256 `bc3927fb445b42c9360046ea7757f7d76928a98e23edb2943ab205d6735924dc`。源字节来自已验归档；该文件由原bootstrap、cancellation、诊断SDK和密封native包导出、进入回执和CMake include，旧只读安装不完整则拒绝，不手补外部目录。原始打包/runner/native探测见SDK批次最终记录；诊断引擎/远程membership/其它平台仍未实跑，不由本批表达式证明覆盖。SDK不更换引擎计算逻辑。

**本节原owner剩余覆盖：** 首批INTEGER已支撑真实Rule，其他有序类型、SQLNULL类型准备、复杂类型annotation、collation、NaN/有符号零等逐项核native资格后补；native binder对未核证类型明确拒绝，不能只按类型名或去掉资格来“支持”。TypeCoercion/Analyzer默认函数解析、生产Session/native配置与完整Task lowering仍未贯通；本批不是整个表达式模块闭合。Source codegen分割/变量限制由DuckDB执行实现替代，未声称搬入JVM代码生成。目标范围不因首批类型而缩小，后续仍须补齐归属本目标的覆盖及真实交接。


<a id="ranking-window-functions"></a>
## RowNumber / Rank / DenseRank：永久身份与原生窗口出口

[永久描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/ranking_window_functions.hpp)及[实现](../../modules/query/catalyst/src/expressions/ranking_window_functions.cpp)对应固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `windowExpressions.scala:615–632、672–675、953–991、1024–1029、1062–1072`。主线程核读这些定义、状态计算段以确定不迁入C++的责任；窗口Limit规则及专属suite也已核读以确定后续必须匹配三个具体类，不能用RankLike/RowNumberLike基类或名字替代。源windowExpressions SHA256 `dbf783e218efa87f5ab0808b37c0c4c0bc87a844805b4706388401f184e76f18`，blob `ab787663c9923ad88dc2cedc461f7a14e8acd99c`。

| 源合同 / 必要适配 | 当前描述及真实消费者 |
|---|---|
| RowNumberLike / RowNumber叶子；RankLike.withOrder及Rank/DenseRank children复制 | 保留永久具体RTTI、RowNumberLike/RankLike/WindowFunction分类、不可折叠、nullable=false、原required ROWS(unbounded preceding,current row)；Rank children仅为内部ORDER表达式，SQL仍为零参数RANK()/DENSE_RANK()。已有ResolveWindowFrame、ResolveWindowOrder及ExtractWindowExpressions实际消费这些真实节点 |
| 类型、函数、状态归DuckDB | NativeRankingWindowDefinition只保存不可变原生定义事实，不含连接、live window state或计数器。类型由真实native binder返回，三者为BIGINT，**不同于固定Spark INTEGER**；不隐式转回INTEGER。声明式rank/orderAttrs/rowNumber buffer、update/evaluate和peer算法不复制，三项aggregate buffer API明确拒绝，必须使用原生window state；不伪造可merge聚合状态 |
| 原生资格与复制 | 未绑定节点不resolved且data_type拒绝；native kind不匹配也拒绝。with_order/copy仅改逻辑ORDER孩子，保留零实参函数定义，编译时另核内部孩子与spec ORDER身份一致。绑定保留origin/tag。native window callbacks未有通用no-throw证明，throwable保守为true，不由空参数假定不会出错 |

[原生接口](../../modules/query/native_planning/include/lemo/native_planning/catalyst_ranking_window.hpp)/[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_ranking_window.cpp)归既有lemo_catalyst_duckdb。实际核读固定DuckDB 2.0.0 `bind_window_expression.cpp:223–309、391–403`、`FunctionBinder::BindWindowFunction`及三类native GetFunction/GetData：row_number、rank、dense_rank均为零参数BIGINT，按partition/peer输出有效int64。绑定从system.main真实WindowFunctionCatalogEntry进入FunctionBinder，返回真正BoundWindowExpression；以固定GetFunction的enum、全部callbacks、properties、返回类型及零实参形状核验，不能仅凭函数名放行。当前SDK已有所需出口，未修改或重建依赖。

bind_native_ranking_window保存既有NativeExpressionSnapshot（仅原生定义，不是用户数据codec）；恢复时重新绑定核对snapshot/build/dialect，原生反序列化后再核builtin身份，允许生产实例销毁后由另一实例恢复。compile_native_ranking_window_expression另完整构造经原生PushCollation/Hash资格准备的partition表达式、显式排序方向/NULL顺序及原required ROWS边界，要求已分析spec和真实定义provider；未知frame、无ORDER、未绑定或Rank内部ORDER作用域不符明确拒绝。窗口不作为普通scalar compile分支；出口返回slot-based BoundWindowExpression，Task局部plan调用方须按child bindings重定位。没有SQL Parser/全局Planner生产依赖，没有C++逐行计算、普通算子间物化或Gather。

[测试](../../modules/query/catalyst/tests/ranking_window_functions_test.cpp)的正式消费者包括真实Frame→Order→ExtractWindowExpressions组合，验证Alias输出身份和Window提取；native夹具把实际出口重定位后接DuckDB LogicalWindow执行。三函数×partition空/非空×升/降×NULLS FIRST/LAST与独立SQL窗口对比多重集，另测空输入、peer重复/间隙/分区重置、函数kind错误、ORDER不符、无ORDER、错误frame、buffer/scalar拒绝、tag保留、独立实例恢复与dialect失效；另以二进制基线、显式VARCHAR COLLATE nocase和session默认nocase对三函数验证A/a、B/b、NULL分区及原字符串输出保留。SQL只生成测试输入和独立oracle，生产适配直接调用原生Binder。

最终排名/native、已有窗口分析与模块边界为本批限定证据；初始准备失败包括FrameType的C++17比较与测试Project缺include，后续准备失败仍为比较问题，均在执行前发生；前版三项通过尚不含新增真实ExtractWindowExpressions组合，final3亦未含RowNumber直接copy的非法arity拒绝，均不替代最终制品。

独立审查发现先前partition直接编译缺少固定SelectBinder的PushCollation；新增对照实际失败复现了显式nocase分区错误。现复用prepare_native_grouping_key完成原生collation及零行Hash资格准备，原child列仍是输出，不需要聚合representative改写。此前final4通过只覆盖INTEGER分区；该接受路径缺口已修正并由最终新增显式/session默认collation对照验证，不用“类型未验证”掩盖错误。

| 原 owner / 待办 | 影响与完成条件 |
|---|---|
| optimizer / LimitPushDownThroughWindow | [原Rule及六规则组合](catalyst-rules.md#limit-push-down-through-window)已迁，消费本节真实具体节点/native出口；生产查询TopK配置安装与完整默认operator组仍未接 |
| execution / WindowExec与Task | 新出口已在真实DuckDB LogicalWindow夹具运行，尚无生产WindowExec/Task region调用；按原PP字段/分布/排序与native child布局接线，普通算子间不增加导出/导入或物化。更大数据、跨批次/并行、spill及取消/恢复仍未验证 |
| analysis / 生产函数解析与会话 | 读会话安装 ResolveWindowOrder、ResolveWindowFrame 和 ExtractWindowExpressions。PG 排名窗口的已接入范围见[规划入口](planning-kernel.md#native-pg-ranking-window)，不能推广到全部窗口函数。 |
| expressions / 其它窗口族及配置 | PercentRank/CumeDist/NTile、其它offset/Python和native frame形状（NthValue限定范围见[原owner](#nth-value)）留各原owner；不得按RankLike/RowNumberLike名字放行Limit下推。binding环境设置组合、所有ORDER类型/错误、复杂多key与Task环境仍待核证 |


### SizeBasedWindowFunction：分类与分区大小身份

[window_functions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/window_functions.hpp)新增源SizeBasedWindowFunction分类与捕获的n属性；默认共享唯一`window__partition__size`、DuckDB INTEGER、不可空Attribute，复制保持driver ExprId。SizeBased/RankLike/RowNumberLike以C++虚基类共享唯一AggregateWindowFunction，保留Scala trait叠加关系；没有第二个Expression基类或C++分区行数计算器。

真实消费者是[InferWindowGroupLimit](catalyst-rules.md#infer-window-group-limit)的完整窗口资格排除。测试用RankLike+SizeBased分类fixture验证组合和普通copy身份，不是PercentRank/NTile计算或Task序列化；n的跨实例编码/恢复、具体函数和完整native窗口backend继续留本owner。三类排名原生输出仍为DuckDB实际BIGINT；源INTEGER限界谓词与原生比较提升的资格缺口归[规则owner](catalyst-rules.md#infer-window-group-limit)，不通过压窄排名类型掩盖。当前只证明源形状与分类、合法BIGINT谓词保守保留和完整窗口批次的限定native消费。


<a id="nth-value"></a>
## NthValue：原窗口描述与 DuckDB 执行出口

[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/nth_value.hpp)对照固定 Spark 4.0.1 `windowExpressions.scala:738–817`：保留 BinaryLike、AggregateWindowFunction/OffsetWindowFunction/ImplicitCastInputTypes 分类、input/offset/ignoreNulls、输入类型 Any/INTEGER、正数/foldable 检查、typed NULL lazy default、UnspecifiedFrame、nullable 与原 SQL/子节点复制。两个 WindowFunction 分支采用 C++ virtual base 表达 Scala trait 的同一身份；没有第二个 Expression 或计算实现。原 initial/update/evaluate buffers 不在 C++ 仿写，访问 buffer 明确拒绝，由 DuckDB 窗口 executor 独占。

[native adapter](../../modules/query/native_planning/src/catalyst_binding/catalyst_value_window.cpp)绑定固定 builtin nth_value，核对内建 callbacks/properties；Spark INTEGER offset 由 DuckDB FunctionBinder 转为 native BIGINT。provider 自有 definition 冻结输入类型、offset、ignoreNulls、native snapshot；恢复时重新核对当前绑定、snapshot 属性与执行环境，跨实例可恢复，环境不一致须重绑。修改 offset 使旧 definition 失效，外来 definition 不能直接进入 native compiler。输入/partition/order 均由既有 CatalystExpressionCompiler 与 native grouping/order 适配编译到同一个 BoundWindowExpression/LogicalWindow；计算、读写、内存/spill 全由 DuckDB 执行，无算子间强制导出/导入。

当前资格为正 INTEGER literal offset 与 ROWS UNBOUNDED PRECEDING 到 CURRENT ROW/UNBOUNDED FOLLOWING；未绑定描述不视为 resolved，native compiler 明确拒绝未分析 specification、缺少 ORDER 或未支持的帧。非 literal foldable offset（需原生常量求值资格与保持错误域）、Expression 形式 ignoreNulls 构造、其它帧、完整类型/排序/环境组合归 expressions/native_planning 原 owner 后补，完成条件为按固定源合同绑定并经实际 native 结果/错误测试；不能静默 cast/回退或将这些待办从最终目标移除。完整 WindowExec/Task 消费仍归[物理窗口 owner](spark-plan.md#window-planning)。本节点不解除生产接缝阻塞。

源码、真实消费者及验证证据统一见[OptimizeWindowFunctions owner](catalyst-rules.md#optimize-window-functions)，包括源五类场景、32组原生结果组合、空输入/跨实例/环境拒绝；未覆盖 JVM Spark 执行、生产 Task、多机或任意类型。


<a id="name-placeholders"></a>
## NamePlaceholder 与 CreateStruct 名称工厂

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `complexTypeCreator.scala:350–431` 实际核读：NamePlaceholder case object、CreateStruct.apply/create。[永久头](../../modules/query/catalyst/include/lemo/catalyst/expressions/complex_type_creator.hpp)和[实现](../../modules/query/catalyst/src/expressions/complex_type_creator.cpp)归原 expressions 模块，不新增计算模块或 native 绑定权威。

NamePlaceholder 为 unresolved、不可空、不可fold的 Unevaluable 叶子，描述类型为 DuckDB VARCHAR；仅名称尚不可获得，不是SQL NULL。CreateStruct按原顺序处理 UnresolvedAttribute 最后namePart、字符串Literal的UnresolvedExtractValue、显式Alias、resolved NamedExpression、未解析NamedExpression的NamePlaceholder、带显式name的GetStructField，再按原位置生成colN；值表达式身份保持。create入口沿源FUNC_ALIAS tag标为struct。空nameParts沿容器检查抛错，不产生未定义访问；工厂不计算用户值，不承诺空struct或全部类型的native支持。

[原解析规则](catalyst-rules.md#resolve-expressions-with-name-placeholders)消费永久占位节点，解析后继续使用既有 CreateNamedStruct / CatalystExpressionCompiler.bind_named_struct 取得DuckDB事实和完整本机表达式。工厂未登记生产function registry/PG builder，现有入口是否构造CreateStruct须在其原owner另接；没有把规划描述构造当作native类型绑定完成。ArraysZip的名称分支归该规则原待办，不在此伪造节点或计算循环。

[测试](../../modules/query/catalyst/tests/name_placeholders_test.cpp)覆盖工厂各个现有节点分支及单例复制、与真实ResolveAliases的FixedPoint交接、原生struct绑定/结果比较、未解析占位执行拒绝。本批四项记录以实际终态为准；不证明完整默认Analyzer、PG或Task接线。


<a id="up-cast"></a>
## UpCast：待核证的安全转换描述

[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/cast.hpp)和[复制/身份实现](../../modules/query/catalyst/src/expressions/cast.cpp)对应固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Cast.scala` UpCast：Unary + Unevaluable、始终unresolved、UP_CAST pattern、target和walkedTypePath参与身份/复制。目标采用C++ variant表达源允许的具体类型或唯一合法抽象族DecimalType；其它抽象目标在类型接口中不可构造，不复制Spark类型计算实现。具体目标使用完整DuckDB LogicalType，框架不计算转换结果。

一般Decimal目标由typed DecimalUpCastTarget表示：原子树已是native DECIMAL且path非空时，[原解析helper](catalyst-rules.md#resolve-up-cast)直接保留它，包括precision/scale/身份，不强制改成默认小数。**尚未适配的接口：** 非decimal输入请求一般Decimal、以及一般Decimal节点单独请求具体data_type时明确拒绝；源此处默认DecimalType.SYSTEM_DEFAULT，本项目不能把Spark默认精度复制成DuckDB类型策略。该默认类型选择及普通encoder/PG生产者留原owner，不以返回任意decimal假装已移植。

本节点不提供C++ eval、serde、Gather或单task适配；现有native compiler拒绝未解析UpCast。


<a id="date-days"></a>
## DateAdd / DateSub

[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/datetime_expressions.hpp)及[实现](../../modules/query/catalyst/src/expressions/datetime_expressions.cpp)对应固定 Spark 4.0.1 `datetimeExpressions.scala:314–339,353–378`：BinaryExpression + ExpectsInputTypes，startDate/days 字段，DATE 结果、nullIntolerant=true、默认双孩子 foldable/nullable 组合、date_add/date_sub 显示名及无额外参数的复制身份。day 输入保持 INTEGER/SMALLINT/TINYINT；BIGINT、String、Interval 不静默截断或当作天数。原 ExpectsInputTypes 不等于 ImplicitCastInputTypes；NULL/String/Timestamp 的分析 coercion 由源独立规则负责，当前未因此声称该函数完整 SQL 入口可用；[两个原 DateTimeOperations 规则](catalyst-rules.md#datetime-operations-coercion)已补起始值转换域，普通与 ANSI 组合的对应位置见[类型转换顺序](catalyst-rules.md#native-read-type-coercion)。

[原 native 算术适配](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)从固定 OperatorAddFun/OperatorSubtractFun 定义经原生 FunctionBinder 组装 DATE±INTEGER（小整数的原生隐式 cast 保留），不走可被目录同名函数替换的查找；compiler 在编译完整孩子后组合原生表达式，检查节点输入域与实际 DATE/NULL 传播。没有 C++ epoch-day 运算、函数求值、行 codec 或普通算子间物化。永久描述不持有旧连接，可在新实例重新绑定；不把此表达式能力写成完整 Task 恢复。

必要计算差异：源 nullSafeEval 对 Int day 直接 ±，固定 DuckDB2.0.0 date±int 会检查日期越界并可抛 OutOfRange；DATE 还含原生 infinity。按既定 DuckDB 计算权威保留原生行为，不复制 JVM wrap。节点保守声明 throwable=true，避免优化器错误删除；NULL 仍由原生 kernel 传播。固定上游核对范围包含 add.cpp/subtract.cpp 与对应公开 operator header；不宣称已核全部函数重载或上游测试。

[date_days 测试](../../modules/engine/duckdb/tests/date_days_test.cpp)连接真实 ResolveBinaryArithmetic→DateAdd/Sub→native compiler，使用独立 DuckDB SQL 对照结果与类型，覆盖源闰日/跨年、负天数、32768/-32769、三个 typed NULL 组合、复制/字段、日数类型拒绝、native Cast 错误/日期越界及 NULL/重复列批次；不把源的 32768/-32769 测试称为 Int 极值。新实例验证仅为表达式重新绑定，没有跨 Worker 或 Task wire 证明。本批五项聚焦记录通过，覆盖日期节点/规则、既有二元/一元算术、类型规则及模块归属；未运行完整默认 Analyzer、PG SQL、Worker、MPP 或所有日期范围。

待办仍由本节与[原规则](catalyst-rules.md#resolve-binary-arithmetic)维护：完整日期/interval 节点、剩余类型coercion（起始值已见[原日期规则](catalyst-rules.md#datetime-operations-coercion)）、SQL函数registry入口、全部类型及原生边界组合需后补；完成条件是原节点/分析合同、native计算及真实上游交接闭合。未支持输入明确拒绝；不以当前两个节点替代整个 datetimeExpressions.scala。

<a id="integral-divide"></a>
### Remainder 的 MOD 接线

[Remainder](../../modules/query/catalyst/include/lemo/catalyst/expressions/arithmetic.hpp)保固定 Spark
DivModLike 的二元数值/nullable、mode/failOnError、%/mod SQL alias 与换子身份；类型及
运算由固定 DuckDB OperatorModuloFun 负责。IEEE/除零设置随绑定冻结，整数极值溢出、
NULL 裁剪、两 read/类型探针和旧快照不支持的 DECIMAL fallback 拒绝边界见
[LP-BOUND-78](planning-kernel.md#bound-remainder)。断言源码已补，未编译/运行，不据此
宣称 LEGACY/TRY、全类型或下游快照已经完成。

### DivModLike / IntegralDivide 原结构与 native 整除

[IntegralDivision owner](catalyst-rules.md#integral-division-type-coercion)统一维护固定源位置、精确三种整数提升、DivModLike/IntegralDivide节点与原生资格/待办、验证报告。永久结构沿BinaryArithmetic保留nullable=true、固定BIGINT结果、mode/overflow和内部 `/`/SQL `div`区别；native provider的固定返回域受节点验证。普通Add/Subtract/Multiply继续走原绑定与证明，IntegralDivide绝不获得交换/重结合资格。

准入要求精确 BIGINT、无类型附件，节点模式必须符合[除零策略](planning-kernel.md#查询语义环境的固定与执行交接)。实际 Task 计算及错误顺序由 DuckDB 提供。Decimal NativeInputType为native类型族描述，抽象类型自动转换仍未核证时拒绝。完整Decimal/interval、Legacy/TRY、Spark右先求值/JVM代码生成、异常上下文及生产PG/Task恢复没有由此闭合。[Divide自身、原类型规则和非双Decimal分析前置](catalyst-rules.md#division-type-coercion)已迁限定域；双Decimal及完整默认接线仍缺，不能用已存在BinaryArithmetic名字推定全域已迁。

[普通PromoteStrings](catalyst-rules.md#string-promotion-type-coercion)已通过原CastSupport/typed NULL Literal和精确TIMESTAMP_TZ matcher接永久BinaryArithmetic/BinaryComparison；普通comparison资格与native目标分开，目标/转换/计算仍由DuckDB提供。string/Decimal的native目标差异、非literal NULL消除未迁、ANSI专用helper及完整环境/父准备边界由该owner统一维护，不能用已有表达式类推断这些已闭合。

[ANSI独立字符串提升](catalyst-rules.md#ansi-string-promotion-type-coercion)已按原BinaryOperator/unary/DateAddSub分派接当前永久节点；Abs新建与Minus复制分开，Native arithmetic参数签名查询不等于发布执行定义。共享literal-aware probe保留Cast/转发语义，由原owner列明实际消费者与未迁范围；缺失专用日期节点、完整类型序列/环境资格仍待补。

普通DateAdd/Sub的可折叠字符串天数已接[独立StringLiteralCoercion](catalyst-rules.md#string-literal-type-coercion)：分析期由DuckDB严格转换/求值后生成INTEGER Literal，不能与ANSI保留运行期Cast的分支混同。非foldable字符串列保持原式，NULL结果和未核资格明确拒绝；[默认读工厂](catalyst-rules.md#native-read-type-coercion)没有设置 string_literal 服务，不能把独立规则的结果当作读路径的自动转换。

<a id="like-family"></a>
## NullIf：标准 replacement 包装（仅源码）

固定 Spark NullIf 的主构造保原始 left/right 和唯一 replacement 树孩子；
继承 InheritAnalysisRules 的 SQL 参数展示与 RuntimeReplaceable 类型/
canonicalization，复制孩子不丢原参数，GC Trace 同时覆盖两部分。
PG bound 入口用 DuckDB 固定 NULLIF macro 的 If/EqualTo 组合，比较转换不
改变左参数返回类型。接线、与默认 Spark With 的差异及剩余边界见
[LP-BOUND-36](planning-kernel.md#bound-nullif)。未移植 unresolved initializer
配置或 With 执行降低；新增断言源码未编译/运行，不代表执行认证。

## Substring：标准三元文本切片（仅源码）

固定 Spark 4.0.1 `Substring` 的永久节点保 str/pos/len 三孩子、类型/NULL/
身份/替换与 GC Trace；原生绑定保存不可变定义，不实现 C++ 字符串切片。
PG bound 入口与 DuckDB BIGINT 计算适配、二参默认长度、零/负差异、专用
证明及不支持域统一归 [LP-BOUND-35](planning-kernel.md#bound-substring)。
当前 fixed DuckDB 仅文本签名，Spark BinaryType 结构域未接原生执行；V2
connector pushdown 仍拒绝。新增断言源码未编译/运行，不代表执行认证。

## StringRegexExpression / Like / MultiLike：永久规划描述与执行门禁

[永久节点](../../modules/query/catalyst/include/lemo/catalyst/expressions/regexp_expressions.hpp)及[实现](../../modules/query/catalyst/src/expressions/regexp_expressions.cpp)对应固定Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的`regexpExpressions.scala:45–92,145–217,292–448`。主线程与独立源码核对已实际读取这些基类/具体类、RegexpExpressionsSuite的Like/四类MultiLike与NULL/转义场景，以及完整LikeSimplificationSuite。JVM套件未运行，Scala regex/eval/codegen不移入C++规划器。

StringRegexExpression保留BinaryExpression/Predicate/ImplicitCastInputTypes角色，Like保留left/right与原Java Char域的char16_t escapeChar，默认反斜杠；BOOLEAN结果与当前原生VARCHAR输入要求归既有类型描述，未复制Spark collation类型系统。MultiLikeBase保留UnaryExpression/Predicate/ImplicitCastInputTypes及LikeAllBase/LikeAnyBase、LikeAll/NotLikeAll/LikeAny/NotLikeAny具体身份；patterns为保序optional UTF8字符串构造字段，NULL、空串、重复、顺序与空集合均参与身份/复制，不成为表达式孩子或通用行数据codec。NotLikeAll/Any是逐模式否定的具体类，不转换成Not(LikeAll/Any)或普通AND/OR树。nullable=true与nullIntolerant=true沿固定源，deterministic/foldable沿孩子；新增不可变NativeLikeDefinition/NativeMultiLikeDefinition承接绑定事实，输入类型、escape/patterns、ALL/ANY/逐项否定与provider身份参与有效性及复制/hash；未绑定仍是合法规划描述，不能用resolved/foldable冒充可执行。plain native内核虽有未标fallible路径，throwable仍保守true。

LIKE_FAMLIY原枚举、ExprId引用、结构/语义比较及hash、with_new_children/clone和原Origin/tag保留；with_new_patterns产生同一具体类的新节点并保存child和Origin/tag。Like escape完整16bit进入身份/code/JSON；BMP SQL/display复用Literal字符串展示，孤立surrogate无法无损显示为原生UTF8 SQL，明确拒绝sql/simple_string，仍能复制并显示数值元信息。MultiLike.sql沿源继承Expression.sql，只展示child，不是可恢复完整计划或执行SQL；patterns由arg/code/JSON保留。未将这种源展示边界当作丢失构造身份。

真实内部消费者是Project/Filter与既有Expression/QueryPlan树、AttributeSet、类型检查/剪枝、canonical/semantic身份。原始未绑定节点仍由CatalystExpressionCompiler明确拒绝；新增[Like原生接缝](../../modules/query/native_planning/src/catalyst_binding/catalyst_like.cpp)及[compiler](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)消费合格不可变provider，当前plain资格已有本批集中验证。单Like使用固定DuckDB三参like_escape保留默认/自定义ASCII escape，而非误用无默认escape的两参LIKE。输入限定精确plain VARCHAR、无annotations/alias、default_collation为空，未资格域明确拒绝；PG bound LIKE/NOT LIKE 的接线与三参数适配续接见 [LP-BOUND-34](planning-kernel.md#bound-like)，不据本节旧验证认证该入口；默认 unresolved function/Optimizer 组装域不因此闭合。

四Multi节点保持原类；backend在同一原生表达式中构造list_extract(list_transform(list_value(input), lambda x: CASE WHEN x IS NULL THEN NULL ELSE 多模式原生三值AND/OR END),1)。非NULL空集合ALL/NotLikeAll为true、ANY/NotLikeAny为false；NULL输入仍NULL，NotLike逐pattern否定；输入只有list_value的一个外部槽位，lambda局部x可以重复引用但不重复计算原child。这是DuckDB内部标量组合，不是关系算子间导出/导入/物化。所有匹配、向量/内存及局部状态归DuckDB，无C++逐行matcher/regex或数据codec。

首次绑定从system.main的internal entry对照固定builtin的完整overload签名、callbacks和properties，再执行binder；不能信任同名UDF。SDK沿现有sealed包导出checksum固定的core_functions/scalar/list_functions.hpp，未改引擎版本或bootstrap编译配方，旧包只读保留。每次恢复重建当前原生模板，核snapshot的build/dialect、精确类型、payload和当前空collation门禁，再对照真实callbacks/BindInfo。普通ExpressionIterator故意不入lambda body，compiler仅替换外部输入并要求恰好一次；内核核验另显式进入BoundLambdaExpression及LambdaFunctionData两份body，不能因普通iterator跳过而漏检。绑定环境或原提供者/类型/模式/escape/量词不符明确拒绝，不静默重绑新语义。

计算基准保持已定DuckDB职责：单模式LIKE匹配及错误来自固定DuckDB，Multi的NULL/量词结构沿源。DuckDB允许escape普通后继字符、动态扫描可能早退；Spark先按Java regex编译缓存且限制合法escape，二者非法模式域及错误时机不宣称一致。原生AND/OR执行/筛选次序也由DuckDB执行器拥有。此处是计算后端适配，不安装任何源优化规则；后续LikeSimplification仍须以这个真实原计划为基准证明改写前后值/错误/求值次数资格，必要偏离另按原流程讨论。

| 原owner待办 / 归属 | 实际消费者、影响与完成条件 |
|---|---|
| expressions/native / Like完整原生执行 | 后续LikeSimplification和Task compiler实际需要二元Like及四类MultiLike的完整输入与输出合同；需DuckDB独占匹配/局部状态并核绑定环境、collation、escape、NULL/空/错误及重执行。plain原生provider已实现并有真实原生执行/Task消费证据；完整collation/多字节escape/annotations与其它类型仍缺资格，不以C++ regex或共享逐值serde补洞 |
| optimizer / LikeSimplification原规则 | 固定`expressions.scala:751–837`五种普通模式与四Multi分支、cheap-child、balanced predicate及获批资格已在[真实Rule](catalyst-rules.md#like-simplification-qualification)实现并验证；原Operator默认组仍拒绝，剩余资格/域待办归该owner |
| qualification / native与源改写资格 | 固定 DuckDB 2.0.0 的 `like.cpp`已核归档摘要与bootstrap固定声明一致；两参LIKE无默认escape，三参like_escape仅接受≤1字节escape；不能直接绑定两参冒充源默认反斜杠。现有StringPredicate原生collation准备不一致，不能假定Like→EndsWith等在所有collation等价。原规则prefix.length+suffix.length采用Java UTF16长度，而Length采用numChars；补充平面长度、普通prefixsuffix复制volatile输入和NULL消除已有[真实资格反例及获批适配](catalyst-rules.md#like-simplification-qualification)，不再仅称静态风险；未证明Spark默认链有缺陷。其余Multi/非法残留模式错误域继续核证；对应Rule及获批保护已实施，额外域仍按原owner补齐 |
| expressions/frontend / parser与展示边界 | PG bound Like/NotLike 及非固定 escape 已按 LP-BOUND-34 接线；Spark parser 的 expressionToEscapeChar 诊断、ILike/RLike其它家族、默认函数注册及全collation域未因此闭合。孤立surrogate SQL展示属语言适配未支持域，身份保留；不扩成新数据codec |

独立代理逐文件核对新增节点、测试、注册及固定源，未发现可操作问题；共享checkout独立上下文审阅，未声称源码/机器隔离。不据新增节点数量计算模块完成度，LP/表达式和Optimizer仍为移植中，原PushFoldable等已记录语义失败不因本批通过消失。

本批Like/MultiLike native接缝由独立backend和完整Task/恢复测试实现任务交付，主线程负责公共定义、compiler/SDK/注册和最终集成。独立审查未发现可操作问题，使用共享checkout独立上下文，未声称源码/机器隔离。首轮构建记录未执行测试，std::function不能直接与函数指针比较，改为固定getter完整callbacks比较；五项集中记录四项通过，新native测试的按函数显示名定位探针未捕获外部输入，按原槽位合同改为外部BoundReference(index0,VARCHAR)，仍要求replaced==1、calls==7及逐行NULL不变。新测试最终补验通过；仅夹具改变，已重建r2源码指纹、核对未变执行制品摘要并复用其余四项（含build_cache 35 cases），未重复相邻回归。不能把r2整份报告写成通过。

实际验证限定于当前平台的plain/ASCII域：单Like对照独立DuckDB SQL，含动态模式、UTF8/%/_/NULL、合法escape、DuckDB允许的普通字符转义与尾escape错误；四Multi覆盖保序/重复/NULL/空/逐项否定及原源合法输入实例。完整Task计划经原生binary serialize/restore执行；不可变定义在producer销毁后于新实例恢复，环境/类型/escape/pattern/量词和foreign provider拒绝已验证。单次求值的动态探针直接替换恢复后原生表达式的外部输入，不是compiler接复合/volatile Catalyst子树的集成证明；compiler恰好一次的槽位替换另有静态合同。实际catalog callback/深层lambda kernel篡改注入、全部配置组合/平台/MPP/取消恢复未测，内核恢复检查只核当前源码及正常/已选拒绝路径。不能以本批通过关闭完整LikeSimplification或默认Optimizer。


全图迁移集中注册构建的剩余描述消费者配套（隔离分支，尚未重验）：Round Origin.sql_text继续使用原native不可变字符串，不能把std::u16string当规划节点分配；原Origin资格快照与诊断预期不变。浮点构造/规则Task Input的拒绝出口返回现有PlanningRDD合同，完整Optimizer派生夹具直接包含其owner头。NativeReadSession夹具补SQLExecutionRDD完整声明、显式使用托管LocalRelationData句柄而非私有便捷别名。全部原断言字符串及数量保留，未改产品计算/命名/类型/分布机制。固定collector 4e8556c99仍在424项构建收集阶段，未执行测试，本配套不作为运行通过证据。


<a id="element-at-native"></a>
## ElementAt 源节点与原生计算

固定 Spark 4.0.1 `collectionOperations.scala:2598–2795` 的 ElementAt 源 AST 已接入：保 left/right、非 children 的可选 default Literal、failOnError 和查询上下文，默认 ANSI 来自现 SQLConf。数组 ordinal 为准备后的 INTEGER，MAP key 需已由实际 analyzer 完成类型转换；输出 native type/annotations、default 身份和复制保持。literal/CreateArray/struct 的可证明 nullable 分支已接，非 literal foldable ordinal 未安装常量证明时保守返回 nullable=true，不增加第二份绑定状态或 C++ eval。

原生编译复用固定 DuckDB 2.0.0 的 invoke/CASE、list_extract、map_extract_value。双层 invoke 保 left 一次求值、仅非 NULL 时求 right 一次；NULL、索引 0、负索引、越界、默认值和 MAP 缺键按源区分，源 INT_MIN abs 溢出后的错误也未改成默认值。native 错误文本沿现 array-item 适配，未实现 JVM 结构化错误的完整兼容。没有逐行 C++ 索引器、map比较器、SQL evaluator 或 codec。

源码已实读固定 ElementAt 及 CollectionExpressionsSuite 的数组/MAP、NULL/nullable、ANSI/default/缺键相关场景；DuckDB 固定 tar 的 invoke.cpp/list_extract.cpp 和 core_functions/scalar/map/map_extract.cpp 已核读。没有运行任何测试。本包仅写代码，未编译、测试、新增 tests 或 review；混合 MAP key 最紧公共类型仍交实际原生 coercion provider，未准备输入明确拒绝。此节点供 SchemaPruning/SelectedField/ProjectionOverSchema 原机制消费，不等于普通 PG 表达式入口已全量开放。


<a id="v2-expression-builder"></a>
## V2 谓词转换与元信息描述

固定 Spark 的 V2ExpressionBuilder/PushablePredicate 转换框架已接到 DataSourceV2Strategy.translateFilterV2。connector Predicate 从 DPP header 移至公共 owner，原运行时过滤接口继续消费同一个抽象类型；补 GeneralScalarExpression、Cast、AlwaysTrue/False 和逻辑 predicate 描述，全部受管且不执行业务表达式。

现有 typed AST 的 literal/字段/嵌套字段、IN、NULL、比较、boolean 列、AND/OR/NOT、CASE 以及已列支持的 arithmetic/math/string 分支保源递归和全量转换资格，NOT equality、比较方向与 NULL literal 不擅自改写。不可转换返回 None，不用显示名字伪装未知节点，也不吞类型/绑定异常。DATA_SOURCE_DONT_ASSERT_ON_PREDICATE 的默认取固定源 !Utils.isTesting；规则调用真实 SQLConf，不设固定false。DataSourceUtils 共享 attrs 名字归一与 partition/data filter 拆分，既保 ExprId 又避免两种优化器各造 converter。

源中尚未有本项目 producer 的 bitwise/remainder、部分 trim/datetime/crypto/padding、具体 source aggregate 的 DuckDB 函数身份映射与 JVM scalar identity 分支尚未安装；Greatest/Substring 标准节点和 PG bound producer 已按 LP-BOUND-38/35 补写，其 native 语义下的 V2 connector 资格仍未安装（connector 聚合描述见下节）；Cast 仅保已有类型证明，ANSI/canUpCast 完整策略仍待原生 provider。以上不是完整 441 行全部模式已可用的声明。V2 overwrite 调用方必须逐 conjunct 全部可译，metadata-delete 数量不齐保原 row-level 计划，不可把 None 当成删除成功或删掉过滤条件。

来源为固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/.../catalyst/util/V2ExpressionBuilder.scala`（并非 catalyst 目录），DataSourceV2Strategy 的 PushablePredicate/translateFilterV2 与 DataSourceStrategy.normalizeExprs、DataSourceUtils 分区拆分相关段。实读 PushablePredicateSuite 和 DataSourceV2StrategySuite 的 typed 转换主题，仅源码阅读；并行 agent 因额度终止后由主线程收拢现有实现。本包未编译、测试、新增 tests 或独立 review，不登记生产 pushdown/write 已验证。

<a id="v2-connector-aggregates"></a>
## V2 connector 聚合描述与下推能力（仅源码）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 connector/expressions/aggregate Java 包已按完整描述职责翻译：AggregateFunc、Min、Max、Count、CountStar、Sum、Avg、GeneralAggregateFunc、UserDefinedAggregateFunc 与 Aggregation。保原列参数、DISTINCT、组内 SortValue 顺序、UDAF canonicalName，以及 grouping 在 aggregate 之前的 scan 输出合同。通用聚合与 UDAF 保源 equals/hash 字段；原未覆盖 equals 的简单聚合保对象身份，不擅自按函数显示名字合并。

共享 connector Expression 的 Object 默认身份和可扩展 equals/hash 角色、FieldReference/LiteralValue/SortValue/GeneralScalar/Predicate 的源值比较由 expressions owner 提供；过滤叶子重建复用同一角色。原生 Literal 比较沿既有 DuckDB BoundConstant 及完整类型注释，哈希为本地进程算法，不作为 JVM 数值、wire 身份或持久格式承诺。所有图字段为受管 Member/Trace；Java 可变数组按既有规划对象约束持有不可变受管快照，非执行 closure。

SupportsPushDownAggregates 保 source 默认 supportCompletePushDown=false 和实际 pushAggregation 返回值；接口未实现任何聚合运算，最终/局部聚合状态、内存和 spill 仍属于 DuckDB。GeneralAggregateFunc 的组内排序不混入普通 children，UDAF 描述不意味着 UDF 注册或执行已迁移。

已实读固定 aggregate Java 全部上述类、SupportsPushDownAggregates、expressions.scala 的 LiteralValue/FieldReference/SortValue、GeneralScalarExpression/Predicate，以及 V2ExpressionBuilder 的完整聚合分派、V2ScanRelationPushDown 全文和 SQLBuilder 对这些节点的诊断分支。测试源核读 JDBCV2Suite 1938–1986、2002–2021、2064–2115 的 MAX/AVG、COUNT、DISTINCT/部分下推与 GROUP BY 主题，未执行。此包是全量扫描下推所需的完整 connector 依赖；该描述包不独立声明 aggregate AST 转换或生产下推完成；后续七阶段 driver/AVG 改写/scan holder 源码及尚未安装的 native 映射归[扫描规则 owner](spark-plan.md#v2-scan-pushdown-driver)。本轮只写代码，未编译、测试、新增测试或独立 review。

V2ExpressionBuilder 新增 Complete/无 FILTER 的 AggregateExpression 分派入口，通过受管 V2AggregateTranslation 对接真实 DuckDB 函数身份，不按 pretty_name 猜测 builtin，也不由缺 provider 生成假描述；接口只在调用者当前 frame 使用。原生 family/参数映射的实际 provider 仍待安装，关系侧聚合去重、AVG 改写和部分聚合规则归[扫描规则 owner](spark-plan.md#v2-scan-pushdown-driver)。

<a id="variant-get-planning"></a>
## VariantGet AST 与路径元信息（仅源码）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` variantExpressions.scala 的 VariantGet 规划节点及 VariantPathParser 已翻译。保 child/path 两个 children、target type、failOnError、timeZoneId、nullable/null-intolerant、VARIANT_GET pattern、复制和 withTimeZone；目标字段注释递归 asNullable，是否 resolved 要求 children、类型及实际时区齐全。没有翻译 JVM nullSafeEval/Codegen/VariantCast 单机计算；节点存在不代表 PG producer、Analyzer timezone 接线或 DuckDB 编译已就绪。

路径 grammar 保 `$`、dot/object 引号键及非负 Int32 索引，不跳过空白、不将反斜杠当通用 JSON escape、不接受 wildcard；解析 UTF-8 字节原样保留。非法路径承接 INVALID_VARIANT_GET_PATH 和 path/functionName 元信息，索引 toInt 溢出与 grammar 不匹配区分。只解析规划元信息，不构造业务 variant 值或自制 SQL evaluator。

类型检查复用 native type/annotations；支持的 native numeric/string/date/timestamp/variant/array、字符串键 map 与 struct 范围不声称全量 Spark CHAR/VARCHAR、collation 或函数语义对齐。VariantScanHost 负责实际引擎的 path 常量求值/默认值/reader 资格，[关系重写 owner](spark-plan.md#variant-scan-pushdown)保有请求映射与 LP 改写。完整 variant 函数库、Native VariantGet 执行、时区/类型/UDF 映射仍为后续适配。

已核读固定 VariantGet/PathParser/错误身份源段及 VariantExpressionSuite 446–477/667–731 的对象键/索引/Unicode/非法路径和 Cast 主题；未执行。本包按用户要求仅写代码，未编译、测试、新增测试或独立 review。

<a id="expressions-evaluator-definition"></a>

### ExpressionsEvaluator：准备接口与显式运行 mock

固定源为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `ExpressionsEvaluator.scala` 全文。[ExpressionsEvaluator](../../modules/query/catalyst/include/lemo/catalyst/expressions/expressions_evaluator.hpp)保留 protected lazy runtime、prepareExpressions(exprs, subExprEliminationEnabled)、initializeExprs(exprs, partitionIndex) 和 public initialize(partitionIndex) 的接口域；源没有 SparkPlan self-type，native helper 不强制把所有消费者改为物理节点或增加 GC 根。

prepareExpressions 先按原列表顺序为**每次出现**的表达式调用已有 freshCopyIfContainsStatefulExpression，stateful 节点及含它的祖先得到新对象，静态子树可复用；不因结构相等而跨输入项共享新的 stateful 实例。关闭 SE 时直接返回该准备结果，保留独立可用的保守路径，空列表也无需 runtime。启用 SE 时才请求 runtime，即使输入为空亦如此；当前该 lazy 初始化点明确抛出 definition-only 错误，不偷偷关闭开关或使用空代理。

SubExprEvaluationRuntime **仅为该 getter 返回域的前向声明**，没有运行对象或成功缓存；其 SQLConf-derived capacity、ExpressionProxy、当前 InternalRow/值缓存、输入切换失效、异常解包、逐值计算和淘汰均未翻译。源码已读其构造、getEval/proxyExpressions 和相应用例，但不能据此宣称机制已迁移；不把 Java Any 缓存换成新 C++ SQL 值层。失败不形成成功 lazy cache，后续访问仍明确拒绝。

initialize 默认按源为空操作。initializeExprs 沿源按列表/表达式树逐项遍历，识别实际 Nondeterministic 角色，而非把所有 stateful 或 deterministic=false 节点混为一类。确定性/无该角色的输入不额外初始化；一旦遇到该角色，在 native partition 初始化依赖处明确抛出未实现错误，不声称 RNG 或其他表达式状态已初始化。既有 Nondeterministic 仍是规划分类，真实分区状态和计算归 DuckDB；本包未扩其运行 API。无 generic evaluator、row serde、数值计算器或生产 Task 路径被新增。

C++ 定义断言只验证准备图、懒依赖触发、空默认方法及拒绝边界，尚未编译/运行；源 SubExprEvaluationRuntimeSuite 的缓存/容量/非确定性排除用例只供剩余合同取证，不把这些运行行为列为已支持。

<a id="variable-reference-definition"></a>

### VariableReference：绑定变量快照与管理目标标记（定义完成）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `VariableReference.scala` 全文及 QuotingUtils 的 quoteIfNeeded/quoteIdentifier；相关 SqlScriptingExecutionSuite 中 SET/local/session/重复赋值场景只作为后续分析/执行合同取证，未运行。[VariableReference](../../modules/query/catalyst/include/lemo/catalyst/expressions/variable_reference.hpp)保留五字段 originalNameParts、CatalogPlugin、Identifier、VariableDefinition、canFold（默认 true），直接 LeafExpression，不替为 Attribute、Literal 或可变 manager lookup。名称顺序/大小写/重复和独立 identifier/varDef.identifier 都保留；用于管理变量的 canFold=false 可禁止常量折叠，不在 PP 构造时重写该值。

数据类型、原生类型注释和 nullable 委托捕获 varDef.currentValue 的既有 DuckDB Literal；foldable 仅由 canFold 决定，叶引用为空。varDef 复用既有受管 VariableDefinitionStored（identifier/defaultValueSQL/Literal），其 Literal 为 Member，不是另建 SQL 值单元或运行缓存；catalog/表达式定义均 Trace，Identifier 沿既有 sealed native 字段边界。读取/修改返回的 native VariableDefinition 值副本不改变保留快照，也不会自动重新读取 manager。

字段参与结构相等/hash，catalog 按已有 native 目录身份，Identifier 与 varDef 内容按值比较；originalNameParts 和 varDef.defaultValueSQL 不因显示相同而被丢弃。clone 保留捕获 Literal 身份和字段。sql/toString 使用 catalog.name + identifier namespace/name 的限定名，逐段沿源 ASCII 标识符规则决定反引号引用并双写内嵌反引号，再接当前 Literal.sql；原生 Literal SQL 沿 DuckDB 词法，不承诺 JVM SQL 文本逐字节相同。

只完成表达式定义与显示/规划属性；Source eval/doGenCode 到 Literal 的运行委托未加入 native 编译器，本项目 Expression 本身也没有 JVM eval/Java codegen API。本增量没有 C++ 解释器、GenericInternalRow、Any 值缓存或逐行 serde。ColumnResolutionHelper 对已填充变量 manager 的 lookup/resolve 仍明确拒绝，native compiler 未增加该类型分支；常量折叠标记不等于生产计算已支持。

C++ 定义断言覆盖五字段/默认 canFold、不同 case 字段/目录身份、非 Attribute 引用、Literal 类型/nullability、复制与独立 varDef 快照、特殊限定名引用。断言未编译/运行，未认证变量解析、折叠执行或赋值。

<a id="python-udaf-definition"></a>
## PythonUDAF 与 UnevaluableAggregateFunc（定义及诊断，不提供执行）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` PythonUDF.scala 的 UnevaluableAggregateFunc、PythonUDAF 定义及 Expression.scala 的 NonSQLExpression/typeSuffix 对应 [python_udaf.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/python_udaf.hpp)/[实现](../../modules/query/catalyst/src/expressions/python_udaf.cpp)。PythonUDAF 是 AggregateFunction 家族，实际继承 NonSQLExpression<UnevaluableAggregateFunc> 并组合 NativeFunctionExpression；不使用标量 NativeScalarUDF，也不额外标成源中没有继承的 Unevaluable trait。UnevaluableAggregateFunc 的三个 buffer getter 按源明确拒绝；永久接口没有 C++ row eval 或 JVM codegen，生产原生聚合资格仍只接受已绑定 NativeAggregateFunction。

PythonUDAF 六字段为 name、func、dataType、children、udfDeterministic、resultId（默认新建）。func 沿既有 NativeFunctionDefinition 元数据身份适配，未缩成标量 callable；dataType 沿 DuckDB AnnotatedType，不新增 Spark 值类型引擎。evalType 固定 202，nullable=true，foldable=false；deterministic 为标记与全部 child 确定性之合取。复制保留字段，canonicalized 规范化孩子并将 resultId 置为 -1，函数身份、结果类型和显式确定性仍保留。结构键包含六字段，参数序列沿表达式 children 参与；没有执行函数、PythonFunction 序列化或聚合状态实现。

sql(isDistinct) 与 toAggString 保留 DISTINCT/distinct 形式，后者保留 #resultId 及 resolved BIGINT 的 L 后缀。无参 sql 使用 NonSQLExpression 的通用诊断改写；展示助手已拆出，PythonUDAF 与其三个 buffer getter 的拒绝合同、Aggregation 对 PythonUDAF 的执行拒绝保留。usePrettyExpression 的 PythonUDAF 分支仍返回 PrettyAttribute，不表示开放聚合执行。

<a id="pretty-function-expression"></a>
### 通用函数展示占位

[PrettyFunctionExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/pretty_function_expression.hpp)及[实现](../../modules/query/catalyst/src/expressions/pretty_function_expression.cpp)承担原 PrettyPythonUDF 的三字段展示职责：name、AnnotatedType 和有序 children，保留类型附件、结构相等/hash、child 改写与 Member/Trace。它继承 NonSQLExpression<Unevaluable>，不再依附 PythonUDAF 的聚合基类，不提供聚合 buffer、distinct 聚合打印或 callable 身份。没有运行求值、函数注册或新的数据传输。

non_sql_expression_sql 对 NativeFunctionExpression 使用此通用占位，Attribute/Alias 的 PrettyAttribute 改写及参数递归保持原样。simple_string 仍按 `name(arg1, arg2)` 渲染，不添加结果 ID；这是诊断文本，不能作为引擎执行 SQL。固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` PrettyPythonUDF 的三字段/打印约束沿原适配保留，本次只去除没有展示消费者需要的聚合继承，不声称迁移新的上游机制。

现有 CatalystExpressions.PropertiesAndFreshCopy 的测试源码补充非聚合/不可求值类型约束、嵌套属性诊断、clone/hash 与 child 替换断言。按要求未编译、未运行测试，静态检查不能证明运行结果。
