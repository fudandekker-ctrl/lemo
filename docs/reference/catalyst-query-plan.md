# Catalyst QueryPlan

本页维护逻辑/物理计划共用 QueryPlan 的实际移植合同。[框架设计](../design/planning/spark-framework.md)维护主链路目标，[固定清单](spark-porting.md#query-plan)维护来源与模块依赖。QueryPlan 是当前 C++ Spark 规划链的 LP/PP 共用基类。查询准备经 [ScopedQueryCompiler](../../modules/query/integration/src/query_preparation.cpp#L173) 进入原生查询规划。下文测试中的 Relation/Project/Filter/Join 仍是合同夹具，其通过范围不能替代[真实算子交接](spark-plan.md)和完整生产组合的证据。

## 固定来源和永久接口

底稿仍为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读固定归档中的 QueryPlan.scala 全文件、QueryPlanSuite.scala 全部场景及以下被引用实现。

| 固定上游源码 / 类 | C++ 对应 | 保留机制 |
|---|---|---|
| `sql/catalyst/.../plans/QueryPlan.scala`：QueryPlan | [query_plan.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/query_plan.hpp)、[实现](../../modules/query/catalyst/src/plans/query_plan.cpp) | output/outputSet/inputSet/producedAttributes/references/missingInput/deterministic；表达式 pattern 合并；LP/PP 同族树基础 |
| 同文件：map/transformExpressions、transformAllExpressions | 同上 | 只处理当前节点构造表达式；显式前序/后序及 pruning；逐表达式 Origin；等值替换保留引用；All 遍历普通计划孩子 |
| 同文件：subqueries / subqueriesAll / WithSubqueries 系列 | 同上 | 普通树遍历排除子查询；显式子查询遍历进入嵌套计划，前序先当前节点再子查询再普通孩子；后序先普通孩子及子查询再当前节点；innerChildren 供诊断 |
| 同文件：transformUpWithNewOutput / rewriteAttrs | 同上 | 子节点映射只作用于对应父路径；相关引用过滤、冲突拒绝、连续映射转接、输出裁剪；父引用保留自己的名称/nullable/metadata/qualifier，接收新类型和 ExprId；递归更新子查询 OuterReference |
| 同文件：canonicalized / doCanonicalize / sameResult / normalizeExpressions | 同上 | 先 canonical children；按输入首个 ordinal 归一引用 ID，Alias 输出顺序编号并去名称；嵌套 Alias ID 归零；归一子查询外部引用；保留来源参数；单独标记 canonical 计划，不能把原对象改成 canonical |
| `sql/catalyst/.../expressions/subquery.scala`：PlanExpression | [plan_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/plan_expression.hpp) | 包装计划不成为普通表达式 child；PLAN_EXPRESSION 与内部计划 pattern 合并；确定性同时依赖表达式孩子和内部计划；withNewPlan |
| `sql/catalyst/.../plans/ReferenceAllColumns.scala` | QueryPlan 的 ReferenceAllColumns mixin | final lazy references 来自实际子节点 outputSet 的并集，不调用可覆写的 input_set；输出映射改写跳过无必要的当前引用替换，避免对未解析形状强取 references |
| `sql/catalyst/.../expressions/package.scala`：AttributeSeq.indexOf / toStructType | normalizeExpressions 和 PlanSchema | 同一 ExprId 多次出现时取首个 ordinal；schema 保留名称、DuckDB 类型、NULL 性及编译注释；allAttributes 不做长期缓存 |
| `core/.../util/BestEffortLazyVal.scala`、`TransientBestEffortLazyVal.scala` | [best_effort_lazy_val.hpp](../../modules/query/catalyst/include/lemo/catalyst/util/best_effort_lazy_val.hpp) | 计算期间不持初始化锁；可并发计算但只发布一份对象；失败不缓存、空值拒绝；普通变体成功后释放计算闭包，transient 变体保留计算定义 |

`...` 压缩包路径显示，精确路径与摘要由固定清单定位。新增核读两个 lazy helper 的 suite：`core/src/test/scala/org/apache/spark/util/BestEffortLazyValSuite.scala` 和 `TransientBestEffortLazyValSuite.scala`，它们的来源在固定归档内，不冒称属于初版索引的覆盖范围。

## C++ 字段与后端适配

QueryPlan 是 `TreeNode<PlanType>` 的永久基类，PlanType 表示整个 LogicalPlan 或 PhysicalPlan 家族。PlanExpression 同样参数化为整个计划家族，避免把具体算子类当作子查询计划类型；逻辑和物理家族通过各自真实类型表达，不用旧 variant LP 包装。

Scala Product 的自动字段发现改为显式 `expression_arguments` 与 `copy_with_expressions`。具体节点继续保存各自的 typed fields，不存一个通用可变 payload。可用 [expression_fields.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/expression_fields.hpp) 按声明顺序提取及重建表达式、optional 和 vector，保留空位置及嵌套形状；Map、类型、计划引用和其他非表达式参数保持不透明。按顺序逐字段调用 rewriter，再调用构造器，不能依赖 C++ 函数实参求值顺序。复制必须消费完替换项并保持非表达式构造参数；这些是编译器元数据操作，不是数据行编解码。

PlanSchemaField 复用表达式基础的 [StructField](../../modules/query/catalyst/include/lemo/catalyst/expressions/struct_field.hpp) 描述，其字段注释对应 Spark StructField 的名称、NULL 性和 Metadata，计算类型仍直接使用 DuckDB LogicalType，递归附件的传递与原生校验见[结构字段注释](catalyst-expressions.md#create-named-struct)。`data_type()` 生成原生结构视图（全空名字可为 native TUPLE），不登记另一份计算类型。schema_string 用 DuckDB 类型名称展示顶层字段，完整嵌套排版尚未迁移。

[QueryPlan::output_ordering](../../modules/query/catalyst/include/lemo/catalyst/plans/query_plan.hpp) 默认返回空的 [SortOrder](catalyst-expressions.md#排序描述与满足关系) 序列。具体节点声明它能保证的顺序。例如 [SortExec](../../modules/query/execution/include/lemo/execution/sort_exec.hpp) 返回自身排序键，分区描述仍取自孩子。[Project 的别名投影](catalyst-logical-plan.md#project-与别名排序投影)遇到无法保留的键时截断后续顺序。输出顺序能否满足父节点要求，与该键能否绑定到实际输入并由 DuckDB 执行，需要分别验证。

当前 QueryPlan 七项缓存（output_set、references、deterministic、expressions、subqueries、schema、canonicalized）实际保存在同一个 `PlanningFields` tuple：身份集合使用明确的 Stored 数据体，表达式/子查询序列及 canonical 计划用 Member，schema 用已归一化的 native 值。公开 expressions/subqueries 返回持父 pin 的当前帧 view；集合按其 FieldRead 接口恢复当前帧门面，不把 Borrow、Root 或 producer 闭包存入缓存。Trace 只遍历已发布值，不执行计算。 当前约束推导、distinct-key投影、聚合验证/alias提取与聚合统计消费者亦使用当前帧Borrow和实际NodeFactory；原同步遍历、native资格校验和未知统计处理顺序不变。其实际支持和验证范围仍按各消费者 owner 及对应制品报告核对，不由缓存结构推定通过。

计算和可能失败的分配先在 owner 帧内完成，再仅向仍为空的槽发布，保留第一次成功结果和失败重试；重入期间已有内部调用发布结果时，外层不覆盖它。跨线程调用由统一 owner executor 串行进入，不再让同一节点上的 shared_ptr CAS 承担并发入口。canonical 保留 self-result 时 make_copy、独立标记及原计划身份；clone 通过真实节点工厂重建空缓存。此前 shared 实现的验证不能证明当前 Member/collector 闭包；[QueryPlan 测试](../../modules/query/catalyst/tests/query_plan_test.cpp)的既有结果须匹配具体制品，文档静态核对不构成整图通过结论。全局 BestEffort helper 的其他消费者及 JVM serializer/readObject 不在本类缓存改动中。

canonical 计划始终是独立计划对象并带标记。[SparkPlan 执行入口](spark-plan.md)已在行、列式、广播及写出路径检查该标记并拒绝执行；[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖前三类入口的拒绝与执行回调不被调用。本节的 QueryPlan 测试验证标记和原对象隔离，不据此推定所有节点组合或完整生产执行均已验证。算子应把来源、模式等必要非表达式字段纳入结构相等/哈希，不能仅凭引用归一化宣称语义等价。日志 operator ID 使用同 host 的受控 service registry 实例；真实字段是按对象身份索引的 Member map，由 Explain 范围通过 set/lookup/clear 填充、读取和清理。不同 host 不共享该图，close 撤销服务角色后由 collector 回收；未清理的显式 ID 条目仍保留其节点，不用裸地址或全局 Borrow map冒充身份。

## 验证边界

[query_plan_test.cpp](../../modules/query/catalyst/tests/query_plan_test.cpp) 通过 runner 的 `catalyst_query_plan` 注册，使用生产 QueryPlan/PlanExpression 与合同夹具覆盖：

- 上游 QueryPlanSuite 的 Origin 保留、普通/子查询遍历计数（2 与 5）、连续三层属性改写、计划及内嵌计划确定性、外连接父引用 NULL 性保护。
- 引用与 produced/input/output 的区别、缺失输入诊断、等值替换身份、plan/expression pattern 合并及剪枝。
- 前序/后序子查询遍历、仅外部引用递归替换，普通子查询本地字段保持；冲突映射拒绝；两个旧字段映射到同一新字段；空映射不读取未解析 output；skip/canGetOutput 和 ReferenceAllColumns。
- 归一化名称和 ExprId、首个重复 ordinal、来源不同不相等、canonical 标记/缓存及不修改原根。
- 两类 lazy helper 的并发计算/单对象发布、失败重试、空值拒绝和 producer 生命周期；表达式 optional/vector 的形状与 Map/类型排除。

没有执行 Spark JVM 测试。尚未完成 QueryPlan 的 normalizePredicates、AnalysisException 专用 append 和 generateFieldString 等诊断辅助；[SubqueryExpression 抽象与 AnalysisHelper](catalyst-logical-plan.md)已有分析状态基础，具体Scalar/List/Exists永久节点及相应分析消费者已迁入，见[子查询owner](catalyst-logical-plan.md)。读查询的[默认优化与物理准备](optimizer-framework.md)、[原生排序键](catalyst-expressions.md#排序描述与满足关系)和[统计消费](optimizer-statistics.md#实际消费者)分别记录实际入口和限制。通用 QueryPlan 测试不能证明任意子查询或物理计划都能执行。


PlanSchema.data_type 的原生视图遵守固定 DuckDB STRUCT/TUPLE 合同：字段名全部非空且按引擎标识符规则唯一时使用 STRUCT，含空名或大小写等价重复名时使用 TUPLE；原始逻辑名字、metadata 与 NULL 性仍按位置保留在 fields。不会构造只在 release 下未触发 Verify 的非法具名 STRUCT。实际读取引擎 types.cpp 的 Verify 与 STRUCT/TUPLE；新增重复名字断言位于 catalyst_callable_cleanup，尚未运行 DuckDB debug 构建。QueryPlan.deterministic 按固定源码提供可覆盖接口，默认仍为本节点所有表达式与所有孩子的合取；AppendColumns 的后端 callable 覆盖见[对象 LP](catalyst-logical-plan.md#object-plans)。

<a id="normalize-plan"></a>
## NormalizePlan：双路分析结果比较前置

[NormalizePlan/CteIdNormalizer](../../modules/query/catalyst/include/lemo/catalyst/plans/normalize_plan.hpp)及[实现](../../modules/query/catalyst/src/plans/normalize_plan.cpp)按固定 Spark 4.0.1 `plans/NormalizePlan.scala` 全文移植当前永久节点域，三阶段顺序保持 `normalizeExpressions → normalizeExprIds → normalizePlan`。它不是QueryPlan.canonicalized，也不是关系优化或执行计划：只为分析结果比较建立独立副本，不把实际计划或原始ExprId改成零。

规划图迁移保持上述算法边界：NormalizePlan各阶段只持当前owner帧的Borrow，节点副本与ReplaceExpressions通过NodeFactory建立，类型视图使用受检cast；无字段纯能力角色在Borrow受检解引用期间作局部reference分类，不保存raw指针。CteIdNormalizer仍只有本次遍历的整数counter/map，不引入额外GC计划或跨帧身份缓存。原hash相等时不交换操作数、AND稳定排序、CTE定义先登记及未知引用同实例返回、NamedLambdaVariable归一副本清空value identity、根metadata/qualifier与嵌套annotation的区别均保留。对应测试已改为真实Host活帧和managed原生data夹具，原非空数据拒绝及比较断言未删；本次迁移尚未构建或执行，旧报告不作为新制品的运行证明。

- 表达式阶段先调用真实[ReplaceExpressions](../../modules/query/catalyst/src/optimizer/replace_expressions.cpp)，按固定 `optimizer/finishAnalysis.scala:48–60` 的pattern剪枝、递归replacement/children替换RuntimeReplaceable，不以canonicalized代替。随后按源三分支把CommonExpressionDef/Ref的id改为CommonExpressionId(0)，保留其它字段/原生附件；ExpressionWithRandomSeed调用with_new_seed(0)。这些都是比较副本，不将归一id/seed提交为执行计划。
- 身份阶段按源处理AttributeReference、Alias、叶子OuterReference(Attribute/Alias)、AggregateExpression.resultId、NamedLambdaVariable的ExprId和value identity，以及Scalar/Lateral/Exists/List四类子查询的plan与ExprId。清除源指定的顶层metadata/qualifier，但保留完整原生类型及嵌套TypeAnnotations；不清除其他计划字段。
- 计划阶段仅在Filter和有condition的Join上拆AND、改写顶层二元比较、稳定按结构hash排序并左结合；等值/NULL安全等值对称，调换不等值操作数时转换比较方向。有condition的ExistenceJoin按源更新exists属性；无condition时不额外处理该字段。Sample.seed归零；CTE定义按遍历顺序从0编号，引用仅映射已登记定义，未知引用保留原ID，保留源definitions先于主体的遍历合同。

C++排序使用已有结构hash，不要求数值与JVM hashCode一致；hash碰撞时保留输入次序，与源稳定排序合同一致，不以hash相同当作计划相等。LocalRelation没有移入JVM UnsafeProjection或C++逐行计算：**非空data路径明确抛UnsupportedPlanNormalization**，直到DuckDB原生可比较数据投影合同及验证补齐。空data仍保留原handle及源字段，不能从该独立规划验证推出任意数据的双路比较可用。

源码测试依据：完整读取固定 `plans/NormalizePlanSuite.scala` 的三项RuntimeReplaceable/CommonExpressionId/随机种子案例，以及HybridAnalyzerSuite的schema/plan比较场景（后者组合消费，不是本规则独立运行证据）。[catalyst_normalize_plan](../../modules/query/catalyst/tests/normalize_plan_test.cpp)直接验证当前永久节点域的替换、身份、谓词、Sample、子查询、CTE及非空数据拒绝；不运行JVM套件，不把元信息fixture称为Rand或本地计算实现。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| CommonExpressionDef/Ref / expressions + normalization | 原CommonExpressionId归一分支已接，保留child/类型/nullability/附件，id=0且canonicalized=false；测试范围限源两个比较案例与真实 Hybrid 既有场景；复杂With组合/完整双路输入域仍待核实 |
| ExpressionWithRandomSeed及其它专属节点 / expressions + normalization | [Rand/Randn永久角色与原with_new_seed(0)归一](catalyst-expressions.md#rand-native-prerequisite)已接；PythonUDF/UDAF、FunctionTableSubqueryArgumentExpression等其它归一分支及完整调用覆盖仍待核实。普通Nondeterministic标签不替代种子合同 |
| GetViewColumnByNameAndOrdinal / logical-nodes + normalization | 尚无永久定义；引入时补Project.viewDDL清除，不能默认忽略该语义字段 |
| KeepAnalyzedQuery / logical-nodes + normalization | [永久角色及Analyzer接缝](catalyst-rules.md#handle-special-command)已接；NormalizePlan保留固定源normalizePlan中的storeAnalyzedQuery，刷新经过ExprId归一后的查询引用，真实具体写命令仍待其owner移植 |
| 非空LocalRelation / DuckDB + normalization | 当前拒绝；需要原生可比较数据投影及MAP等值验证，不引入通用行serde或自行计算 |
| HybridAnalyzer / analysis | 已由[HybridAnalyzer](catalyst-rules.md#hybrid-analyzer)消费：当前节点域的schema比较、双路选择、Resolver/Runner/Guard和bridge已有组合；默认Analyzer和生产分析入口仍未接。不能用sameResult/canonicalized替代NormalizePlan |

构建适配：NormalizePlan及其共享ReplaceExpressions随 `lemo_catalyst_plans` 构建，保留源目录及Rule身份；optimizer库依赖plans，不反向引入optimizer库环。源Spark统一Catalyst模块没有该C++链接拆分。


`QueryPlanNode`为源`QueryPlan[_]`提供C++存在类型视图：as_tree_node返回原对象的AnyTreeNode视图，LP/PP继续继承相同QueryPlan模板，没有第二棵树、复制或执行状态。[LogicalQueryStage](spark-aqe.md)借此在Catalyst侧声明typed physical-plan角色，由execution侧持有实际SparkPlan，避免反向模块依赖。

<a id="reference-all-columns-definition"></a>
## ReferenceAllColumns 共享定义合同

Spark 4.0.1 的 `ReferenceAllColumns.scala` 将 references 定义为 transient、final lazy 字段，直接合并 `children.flatMap(_.outputSet)`，不能受子类另行覆写 input_set 的影响；它也不是表达式引用减 produced 的通用分支。当前实现将成功计算的结果存入独立 optional AttributeSetStored，Trace 同时访问实际 BasePlan 和该受管缓存；不把 owner-local AttributeSet facade 存入节点。初始化失败时缓存保持未发布，合法重建节点得到冷缓存，结构相等/hash 不包含此 lazy 状态。逻辑层 ObjectConsumer 和 QueryPlan 夹具共用这一实现。

既有 marker 和 transformUpWithNewOutput 的跳过逻辑保持原职责。[query_plan_test.cpp](../../modules/query/catalyst/tests/query_plan_test.cpp)的未解析输出夹具新增自定义 input_set、孩子访问计数和缓存重建断言；这些新增 C++ 断言**未编译、未运行**，不复用旧制品的测试结果作为本次验证。文档/模块边界脚本和独立静态审查另行记录；本修订不表示全部 QueryPlan 或真实对象数据路径已验收。

表达式 map 的变换在调用者环境执行；仅 changed 分支重建时经 TreeNode 的同步 with_make_copy_context hook，对应固定 QueryPlan.scala:251 的公开 makeCopy。origin/标签与未变化时返回 self 保留，具体 PP 的 Session 分派及未迁移范围见 [复制上下文合同](spark-plan.md#spark-plan-copy-context-decision)。
