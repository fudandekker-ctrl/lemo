# Catalyst 通用树移植

本页维护 `trees` 模块的实际 C++ 合同、源码对应和验证范围。总目标、模块依赖和切换条件分别归[框架设计](../design/planning/spark-framework.md)、[固定模块清单](spark-porting.md)及[路线图](../development/roadmap.md#spark-framework-migration)。永久树由当前 C++ Spark 规划链的 LP 和 PP 使用。生产入口见[规划总览](../design/planning.md)，SQL 支持范围及验证证据见[能力矩阵](../development/capabilities.md)。

## 固定源码与永久接口

底稿为 Spark 4.0.1，提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，归档校验值见固定清单。以下文件实际从该归档读取，版本不随在线主分支变化。

| 上游源码 / 类 | C++ 接口 | 保留的合同 |
|---|---|---|
| `sql/catalyst/.../trees/TreeNode.scala`：TreeNode、TreeNodeTag、TreeNodeRef | [tree_node.hpp](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_node.hpp) | 不可变普通 children；引用快速比较及结构相等；复制、深 clone、标签、Origin；前序/后序及 before/after 改写；返回原节点以保留共享；跨树族 innerChildren 只参与诊断遍历 |
| 同文件：LeafLike / UnaryLike / BinaryLike / TernaryLike / QuaternaryLike | 同上，具名 shape 类 | 固定 arity、按序替换；结构相等的子节点保留原引用；复制保留其他构造参数 |
| 同文件：multiTransformDown / MultiTransform | [lazy_sequence.hpp](../../modules/query/catalyst/include/lemo/catalyst/trees/lazy_sequence.hpp)、TreeNode 的 multi-transform 接口 | 未匹配和显式空候选不同；惰性、可重读候选；尾部优先笛卡尔积；每个尾候选重新调用头 provider，保留相关生成器语义；取 N 项不探测 N+1 |
| `TreePatterns.scala` / `TreePatternBits.scala` | [tree_patterns.hpp](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_patterns.hpp) | 保留固定版本的 142 个 pattern 编号，末尾追加两个本地准备规则标记。当前节点与普通后代合并 bitset，表达式和 QueryPlan 可扩展合并逻辑 |
| `sql/catalyst/.../rules/RuleIdCollection.scala` | [rule_id.hpp](../../modules/query/catalyst/include/lemo/catalyst/rules/rule_id.hpp)、[rule_id.cpp](../../modules/query/catalyst/src/rules/rule_id.cpp) | 按登记顺序分配编号，完整规则名共享只读哈希索引。生产模式只接受前 134 项，测试模式另含末尾 20 项。Unknown=-1，范围小于 192。已知纯函数规则可记录无效改写，未知规则不缓存，复制不携带旧缓存。 |
| `sql/api/.../trees/origin.scala`：Origin / CurrentOrigin | [origin.hpp](../../modules/query/catalyst/include/lemo/catalyst/trees/origin.hpp)、[origin.cpp](../../modules/query/catalyst/src/trees/origin.cpp) | 当前上下文线程隔离、嵌套及异常恢复；节点构造捕获 Origin；复制和规则在原 Origin 下执行；SQL 共享不可变文本，位置保留 UTF-16 code unit |
| `sql/api/.../trees/QueryContexts.scala` 与 `common/utils/.../QueryContext.java`、`QueryContextType.java` | [query_context.hpp](../../modules/query/catalyst/include/lemo/catalyst/trees/query_context.hpp) | SQL / DataFrame 上下文接口；SQL 无效区间过滤、fragment、32 字符边缘截断及插入符摘要；不适用的访问器拒绝；外部错误上下文优先于栈帧 |
| `sql/catalyst/.../util/StringUtils.scala`：PlanStringConcat / StringConcat | TreeNode 的 PlanStringBuffer | 有界诊断前缀、预留截断提示空间、完整长度计数饱和；不为打印先构造整棵树的无限字符串 |

`...` 只压缩表格路径显示，精确文件路径、摘要和声明导航以逐文件 JSON 为准。新增范围外的 `common/utils` QueryContext 两个接口在固定归档中核读，不将它们算作原索引覆盖的文件。

## C++ 表达与适配边界

固定arity的`map_children`沿同版本Spark `LeafLike`/`UnaryLike`/`BinaryLike`：Leaf直接返回自身，Unary/Binary直接读取已认证父节点的Member字段，子节点结构相等时保留原节点；Binary一侧变化时仍保留另一侧原引用。未变化路径不创建replacement vector；变化路径继续通过原`with_new_children`保留Origin、tags和复制校验。每个返回/中间Borrow仍由同frame根保活，读取存储前先认证父节点；MemberView/iterator一次检查只执行一次Borrow校验，不叠加判空和解引用校验。该实现不改变更高arity或规则/clone语义。

`AnyTreeNode` 的树打印、节点编号、code/JSON 诊断的非模板实现及私有 `PlanStringBuffer` 位于 [tree_node.cpp](../../modules/query/catalyst/src/trees/tree_node.cpp)，由原 `lemo_catalyst` 库提供符号；公开诊断声明和 `TreeNode<BaseType>` 模板保留在头文件；缓冲辅助类与 `<sstream>` 留在实现文件。仅修改这些诊断实现时无需修改公共头，构建可只重编译该实现并重新链接消费者；接口或模板发生变化时仍会触发依赖它的编译单元。此拆分不改变诊断格式、遍历顺序或规划对象生命周期，也不代表已测得完整构建的固定提速比例。

节点继承 `PlanningHeapObject`，由统一规划 heap 管理；`TreeNode<BaseType>::Ptr` 是当前 owner 帧内的 `PlanningBorrow<const BaseType>`，不拥有节点，也不能作为跨帧持久字段。外部跨帧保存使用显式 Root，内部孩子、规划引用和闭包捕获使用可追踪 Member/Stored；具体寿命约束见[规划图合同](spark-aqe.md#planning-graph-api-proposal)。`TreeNode<BaseType>` 的普通孩子同属一个树族，`AnyTreeNode` 为跨树族诊断提供公共面。结构字段不可变，标签按 [TagCodec](../../modules/query/catalyst/include/lemo/catalyst/trees/planning_tags.hpp) 编码和追踪规划引用，无效规则缓存是受保护的元数据。`make_copy` 是源公开单参 makeCopy 的 native 入口，通过同步、瞬态 `with_make_copy_context` hook 构造；clone 的私有复制路径与 with_new_children 的 case-class 重建绕过该 hook，先复制孩子再重建父，不把父上下文包住孩子的 clone。默认 hook 直接调用，仅已持有实际 Session 的 SparkPlan 子类沿[复制上下文合同](spark-plan.md#spark-plan-copy-context-decision)激活原环境。origin/标签和合法孩子校验仍保留。`copy_with_children` 替代 Scala Product、反射构造和 `otherCopyArgs`；非 child 构造参数必须原样保留，不能把任意计划引用登记成普通孩子来扩大改写范围。

固定 arity shape 从直接基类继承已有 Ptr/Children 树族，可组合 Expression 的多个规划 trait；不以中间 trait 类名重新实例化 TreeNode。If 的 TernaryLike + ConditionalExpression 组合由 `catalyst_conditional` 验证，普通树和规则叶子仍走同一 shape 实现。

规则用 `optional<Ptr>` 表达 PartialFunction：空 optional 表示未匹配，命中空指针拒绝。MultiRule 用闭合 `PlanningClosure` 返回 `optional<PlanningSequence<Ptr>>` 保留未匹配、空集合和实际候选三种状态。只有不依赖可变外部状态的规则才能使用已知 RuleId；测试中带计数只用于观察执行次数，不作为生产规则范式。原 Spark canonical 名称保留作为移植对应身份，[规则执行器的当前实现](catalyst-rules.md)单独维护。

copy_tags_from 保留虚覆盖点，供 [SupportQueryContext](catalyst-expressions.md#表达式错误上下文) 先复制特殊上下文再执行普通标签规则；不能因通过 AnyTreeNode 基类调用而丢失具体表达式的元数据复制合同。

结构哈希使用 C++ 进程内哈希，不承担跨进程计划身份或 wire 协议；相等节点保证相同哈希，TreeNodeRef 相等只看引用。JSON、code 和 argument 输出由节点显式定义字段，替代 JVM Product 反射；只用于编译器元数据诊断，不是数据行编解码器。树诊断字符串是 UTF-8，长度上限按字节计；SQL 错误位置仍按 UTF-16，不把 PG 字节偏移直接当作 SQLQueryContext 的位置。

QueryContext 在不可变数据快照上构造；没有移植 JVM 自动栈捕获、Spark API 类名过滤、Scala REPL 或 PySpark 线程变量。这些属于语言前端接缝，PG 路径不依赖它们。DataFrameQueryContext 接收显式 method/description 帧和可选外部 context；没有外部 context 时空帧拒绝，与上游对空序列执行 tail 的失败边界一致。Origin 的 SQL 文本和帧向量共享不可变存储；重复读取 context 内容一致，不要求返回同一 C++ 对象地址。

### 现有节点的构造准备

节点通过 [NodeFactory](../../modules/query/catalyst/include/lemo/catalyst/trees/planning_fields.hpp) 在同一 `PlanningOwnerAccess` 下调用具体节点的 `prepare`，再将精确 `GCArgs` 交给受 `nothrow` 静态约束的 consuming 构造器。Origin 复制、孩子 arity/null 校验、Member 转换和其他可能失败的分配在准备阶段完成；不再以 `std::make_shared` 构造规划节点。FixedArityLike 的孩子存于 `PlanningFields<vector<Member<...>>>`，`children()` 返回持父 pin 的当前帧 view，`Trace` 遍历实际持久字段。具体节点的其他字段仍须逐类遵守对应 FieldCodec/Trace 合同，不能从孩子已转换推定整图全部字段已闭合。

`PlanningFields` 的有序 `std::set` 沿现有无序集合/有序 map 的闭合字段规则：元素、比较器和 allocator 均须有明确描述与许可，逐元素 Trace/pin；不因容器外壳放行 Borrow、任意捕获或自定义比较器。原生 AQE registry 的退休 Stage ID 集合沿此规则保存。`planning_deferred_test` 增加标准整数集合允许、捕获比较器与 Borrow 集合拒绝的编译断言；运行证据另记。

Origin 仍在原构造作用域捕获；clone、canonical、规则及 native parser 的复制路径须经过同一节点工厂，保留原节点字段和来源。QueryPlan 的缓存发布及失败重试归[QueryPlan owner](catalyst-query-plan.md#c-字段与后端适配)。早期 shared 图的首批记录包含 12 个 main 项及 documentation，通过范围仅限当时快照及其场景；source2 原构造链的首轮失败/补验边界见[Project owner](catalyst-logical-plan.md#project-alias-ordering)。这些历史结果不能直接认证当前 Member/collector 闭包，文档静态核对不新增引擎运行证据。

## 测试对应与剩余范围

上游实际核读 `TreeNodeSuite.scala`、`SQLQueryContextSuite.scala`，并读取其覆盖的方法实现。C++ [trees_test.cpp](../../modules/query/catalyst/tests/trees_test.cpp) 通过 runner 的 `catalyst_trees` 注册，覆盖下列合同；没有执行 JVM Spark 测试，也没有将整个 Scala suite 原样搬完。

| 上游测试主题 | 本地断言 |
|---|---|
| traversal / find / collect / map / flatMap | 前序/后序及首次匹配、叶集合、height、阴性查找 |
| withNewChildren / transform / makeCopy / clone | arity、空节点拒绝、等值替换保留引用、改写共享未动分支、逐出现深复制、非 child 引用保留 |
| tags / origin / pruning | 目标已有任何 tag 时不合并；线程与异常恢复；上下改写及 clone 继承；pattern 整树剪枝；已知缓存与未知重复执行 |
| multiTransformDown / lazy / pruning / non-cartesian | 候选顺序和数量、空尾不计算头、恰好 take N、惰性异常与已缓存前缀、相关候选生成、保留原节点候选 |
| treeString / numberedTreeString / JSON | 树形与 innerChildren 编号、元数据 JSON、有界字符串、引用身份 |
| SQLQueryContext fragment / invalid interval | 正常 fragment/summary、越界不输出、UTF-16 代理对；SQL/DataFrame 类型与不适用访问器、外部 context 覆盖 |

当前源码已采用 Root/内部 Member/owner 局部 Borrow 及 prepared 构造接口，具体合同归[规划图 owner](spark-aqe.md#planning-graph-api-proposal)。局部同步规则仍可接收当前帧回调；需持久保存的规划闭包和惰性序列使用可追踪实现。Ptr 别名、孩子存储、tag、缓存及真实消费者须分别核对，不能仅因别名切换而宣称整个规划图已验收。既有报告仍按其制品和测试范围解释，本页静态核对不升级历史验收。

依赖本树的[规则执行器](catalyst-rules.md)、[表达式与身份](catalyst-expressions.md)和[QueryPlan](catalyst-query-plan.md)独立维护当前范围。LogicalPlan/PhysicalPlan、具体子查询与完整语义绑定等继续按清单依赖推进。本模块是永久规划树基础；早期小型 LP 原型已退役。生产切换和完整 SQL、分布式故障验收仍是后续目标的一部分。

`has_own_pattern` 为 C++ 类型匹配提供只读的 intrinsic nodePatterns 检查，与递归 treePatternBits 分开。正式 Project 用它识别当前表达式作用域内的特殊表达式，防止把 PlanExpression 所持子查询的 aggregate/generator/window 分类混入外层；未增加另一份可变 kind 字段。该边界由 `catalyst_project` 的内外层计划反例验证。

原生读取的三条准备规则在每次调用时检查当前计划的递归标记。窗口键使用 `WINDOW`，窗口边界使用 `SPECIFIED_WINDOW_FRAME`，Round 和 BRound 共用 `ROUND_BASE`。QueryPlan 合并表达式标记，PlanExpression 合并内部计划标记，因此只有整棵计划含子查询都没有目标时才跳过该次遍历。优化前后的窗口边界准备分别判断，改写产生的新节点按自身子树计算标记。

<a id="lazy-try"></a>
## 物理执行前置：LazyTry

[LazyTry](../../modules/query/catalyst/include/lemo/catalyst/util/lazy_try.hpp) 是固定 Spark 的 `core/src/main/scala/org/apache/spark/util/LazyTry.scala` 的 C++17 适配，归 lemo_catalyst，无引擎或角色依赖。已核读同提交 `LazyTrySuite.scala` 全文、`Utils.doTryWithCallerStacktrace/getTryWithCallerStacktrace` 与 `SparkPlan.scala` 的 executeRDD/executeBroadcastBcast/executeColumnarRDD 调用；并核对 Spark 默认 Scala 2.13.16 的 [Try.apply](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/util/Try.scala) 与 [NonFatal](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/util/control/NonFatal.scala) 的捕获集合。下文先说明这个通用 C++ 包装器。规划图中用于查询阶段和物理执行的缓存见[阶段状态](#planning-stage-state)，统计和唯一键仍按各自的失败重试合同处理。

首次 get 才调用初始化器。每个 wrapper 有独立的 once_flag，初始化成功或捕获应用异常后完成发布；所有后续访问返回同一存储对象的 const 引用或重抛同一 exception_ptr，不重跑失败计算。并发首次读取只执行一次初始化；锁不放到容器/计划对象。wrapper 不能复制或移动，调用者须保证其寿命覆盖 get 和返回引用的使用，销毁时释放缓存对象及异常。支持 move-only 结果与 void 完成标记；没有额外的重试、失效或跨实例缓存接口。Task 跨实例恢复仍是调度层按固定定义重执行，不复用 wrapper 内存。

语言适配明确为：C++ 异常保留类型和原始 payload，包含非 std::exception 的应用异常；std::bad_alloc 视为 JVM fatal allocation failure 的对应项，直接逃出初始化并允许后续重新尝试。进程信号及终止不转成可恢复结果。JVM 的 ThreadDeath/InterruptedException/LinkageError/ControlThrowable 在当前标准 C++ 线程模型中没有直接对应异常，不能据此宣称已验证执行层取消与控制流；未来接入原生执行错误时必须核对其分类。C++17 没有 JVM Throwable 的可改写调用栈和 suppressed exception API，因此不移植每次 get 的调用栈拼接，不新建异常包装或改变原异常类型；原生错误诊断仍由调用方既有设施提供。该诊断差异不等于 Spark 的调用栈测试已通过。

[本地测试](../../modules/query/catalyst/tests/lazy_try_test.cpp) 通过 catalyst_lazy_try 注册，覆盖上游的延迟/只初始化一次、重复重抛、不同 lazy 字段不锁住容器；并补充八线程同时首次读成功/失败、原异常身份及 payload、嵌套缓存、allocation failure 重试、void/独占句柄与销毁释放。Scala lazy val 的反例和 JVM 调用栈测试仅核读，没有在 C++ 中冒充复现。具体物理树、prepare/子查询生命周期、execute 与 RDD/Task 交接继续在[物理核心清单](spark-porting.md#physical-core)推进；本测试不证明这些执行机制已经接入。

<a id="planning-stage-state"></a>
### 查询阶段与物理执行的缓存

[QueryExecution](../../modules/query/execution/include/lemo/execution/query_execution.hpp) 通过 [PlanningStageState](../../modules/query/catalyst/include/lemo/catalyst/analysis/planning_stage_state.hpp) 分别缓存[查询规划各阶段](spark-plan.md#query-execution)的结果，包括分析、命令、规范化、缓存替换、优化、物理候选、执行准备和 RDD 等阶段。初始化函数仅在 `get` 调用期间借用。成功结果通过规划堆 Member 保留，读取时返回当前帧的借用。普通错误保存为 PlanningFailure，再次读取时重抛。

[SparkPlan](../../modules/query/execution/src/spark_plan.cpp) 的行和列式执行各有独立的 PlanningStageState。广播使用 [PlanningBroadcastStage](../../modules/query/execution/include/lemo/execution/native_broadcast_payload.hpp) 保存经过资格检查的原生载荷。两类阶段缓存遇到 `lemo::Cancelled` 或 `std::bad_alloc` 都直接抛出，保留未初始化状态。再次访问时可以重新初始化，这不触发调度层的自动重试。

[物理计划测试](../../modules/query/execution/tests/spark_plan_test.cpp)分别断言执行普通失败会缓存、内存分配失败可再次初始化，以及准备失败时尚未进入执行缓存。取消分支按源码说明，完整任务取消和恢复须另行验证。

<a id="planning-deferred"></a>
## 规划域闭合捕获、候选与延迟值

**状态：当前源码已采用以下规划域接口；具体家族和生产接入的验证范围归[规划图 owner](spark-aqe.md#planning-graph-api-proposal)，不能由接口存在推导 main、完整 SQL 或整图验收通过。** 原生非规划 `Iterator`/`LazySequence`/`LazyTry` 保持原泛型行为；已知 Borrow/Root/Member 等规划图值拒绝进入其原生共享状态路径。规划使用显式 `PlanningIterator<T>`、`PlanningSequence<T>` 和 `PlanningLazyTry<T>`：局部 facade 只持当前帧 Borrow，持久 State 为 managed 对象，真实 graph 字段以 closed Stored/Member 追踪；跨帧保存必须由调用方显式 export Root，不能缓存含 Root 的异常 facade。它们不替代 QueryPlan 的具名普通属性缓存，也不强套 PP/QE 自身 owner 方法的 PlanningStageState。

[PlanningClosure](../../modules/query/catalyst/include/lemo/catalyst/trees/planning_callable.hpp)统一闭合 callback 协议：`make(access, local_captures, fn)`，fn 必须可转为精确的无捕获函数指针 `R(Access&, const Captures&, Args...)`。准备时 FieldCodec 编码 capture，State 仅保存实际 Stored 字段与代码指针；调用时 FieldRead 解回当前帧只读 local，没有可变临时捕获的写回镜像。索引、inner cursor 和其他可变状态放在实际 managed State；原生附件仍需各 owner 的具体 NativeQualification，不能豁免整个任意 std::function/options。默认空 closure、显式 bool 检查、空 field 往返和空调用拒绝保留原可选 callback 的错误时机。局部调用栈可以即时执行原生观察函数，但不得把它们持久化为未追踪的图拥有边。

[规划规则配置](../../modules/query/catalyst/include/lemo/catalyst/rules/planning_rules_settings.hpp)提供独立 Stored 包装及精确 FieldCodec/FieldRead：`load(access, stored)` 解回含 typed closure 的闭合 recipe，可继续嵌套编码到 Analyzer/Optimizer/Resolver 的持久字段；`read(access, stored)` 只为当前执行帧生成旧 RuleExecutorSettings/PlanChangeLogSettings 调用适配。两者不混用；独立包装避免通用 tuple 的 FieldRead 把配置误解为裸 tuple。公共 `planning_rule_executor_settings_from_sql_conf` 复用原 SQLConf builder 的标量/过滤器快照策略，同时从同身份 NativeSQLConfLease 生成闭合、延迟的 live lightweight getter；不保存原 builder 的临时 std::function。过滤器的 None/Some(empty)、回调 Member 身份与非调用式重建保持，不能把 read 产生的 std::function 存回 managed 字段。

[PlanningIterator](../../modules/query/catalyst/include/lemo/catalyst/util/iterator.hpp)的副本共享同一个单次 cursor；`map.has_next()`只查询输入可用性，不运行 mapper。flat_map 的 inner 与 ready 状态实际可追踪；QueryPlanner 每个 placeholder 的 child cursor 只创建一次，候选替换仍等 next 执行，不能改成 replayable 笛卡尔积。[PlanningSequence](../../modules/query/catalyst/include/lemo/catalyst/trees/lazy_sequence.hpp)则保存可重读前缀，take(N) 不探测 N+1，笛卡尔生成仍为 tail 外循环/每个 tail 重新调用 head provider。producer 前预留前缀容量，closed Stored 无抛出移动后发布，原生 cursor 在发布成功后提交；这不承诺回滚任意显式 managed producer 副作用或外部 I/O。

**Sequence 已知源差异及后续项：** 已核 [Scala 2.13.16 LazyList.scala:268–282](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/immutable/LazyList.scala#L268-L282) 的 lazyState 普通异常会保留未求值状态以便重试；本项目原 native Sequence 已采用普通失败稳定缓存。本轮图寿命迁移保留此既有合同：普通可表达失败存同一个 PlanningFailure record、清 producer，已有前缀仍可读；不冒称已完整复刻 Scala LazyList 的异常重试。后续若调整普通失败策略，须沿同一 owner 单独核对实际消费者和原 failure oracle。规划域 bad_alloc/Cancelled 不写 failure cache，保留初始化/producer 重试资格；未资格的异常不能为了缓存而塞入任意 exception_ptr。原生泛型 suite 的原异常行为不因此改动。

[PlanningLazyTry](../../modules/query/catalyst/include/lemo/catalyst/util/lazy_try.hpp)仅在需要持久 typed initializer 的规划策略中使用。它的 State 保存 initializer Member、可选成功 Stored、同一 PlanningFailure Member 与完成位；普通错误只初始化一次、重复 get 传播同一 record，bad_alloc 留未完成以便再试，void 支持完成标记。成功读返回当前帧 local 值而非指向 managed 容器内部的裸引用；原生 LazyTry 的引用/独占句柄/并发调用合同保持原样。失败记录和 typed facade 归[规划错误](../../modules/query/catalyst/include/lemo/catalyst/analysis/planning_failure.hpp)唯一实现，本族不另造异常表或错误快照。

证据准备覆盖[deferred 原语](../../modules/query/catalyst/tests/planning_deferred_test.cpp)的共享 cursor、mapper 延后、replay prefix、闭合 Cartesian、typed failure/cause 身份、codec 分配失败、跨帧拒绝及无隐藏 Root；[原 LazyTry 测试](../../modules/query/catalyst/tests/lazy_try_test.cpp)保留全部 native oracle，追加 managed 成功/失败/void、bad_alloc、同 record、跨帧和真实缓存环回收；[规则原测试](../../modules/query/catalyst/tests/rules_test.cpp)保留原固定点/日志/验证/配置 oracle，测试观察 callback 只活在当前 native 调用栈；[managed 规则测试](../../modules/query/catalyst/tests/managed_rules_test.cpp)另覆盖真实规则/Executor 回链与闭合 provider/sink 回收。原 QueryPlanner 候选顺序、共享 placeholder cursor、延后替换与耗尽释放 planner 的 fixture 已迁为真实 managed 字段/工厂；Tracker 原 phase/rule/callback/TLS 断言亦已迁移，需与其余真实 LP 家族接口汇合构建，未运行不能写成通过；统一目标/链接由整图集成登记。


### 原生 SQLConf 身份与规划 warning 的交接

[NativeSQLConfLease / PlanningSQLConfWarningScope](../../modules/query/catalyst/include/lemo/catalyst/planning_sql_conf.hpp)保留同一个实际 SQLConf，既不将 SQLConf 整类迁 GC，也不 clone/snapshot 替代传入对象。低层 `SQLConf::create_native_safe()` 以标准控制块创建默认无外部 Warning 的原生对象并写入私有弱 owner stamp；`is_native_safe` 同时核对原 get 和双向 owner_before。普通 public/derived 构造、自定义 Warning、其他 owner 的 alias 与 custom deleter 不因此获得 GC 附件资格；它们的原非规划 API 仍有效。相同 canonical 控制块且相同原指针的良性 alias 可用。原 clone/fallback 默认创建点改用该工厂，不改变 clone 的独立身份或 fallback 的线程身份；不能用 clone 绕过来源校验。

GC field 只接受具体 lease 的 NativeQualification；reader 保留原 settings 字符串表，未知 std::function/options 不整体豁免。规划图捕获的 warning 另存实际 PlanningClosure Member，激活时在当前 owner/frame 同步词法范围内创建 warning scope；scope 可以由局部 unique_ptr 持有，但不得越过其帧或线程，既不把 closure 写回 SQLConf，也不增加 Task wire。原 nonempty native Warning 仍先执行；没有它时才按同一 SQLConf 身份查找当前 scope 链，未匹配或 scope 退出仍走原 clog。ReadOnlySQLConf/Task 配置来源不因 lease 入口被替换。

[原 SQLConf 测试](../../modules/foundation/configuration/tests/sql_conf_test.cpp)保留 native suite，补工厂、弱 stamp、原设置动态可见、alias/custom deleter 和 native Warning 优先级断言；[规划配置测试](../../modules/query/catalyst/tests/planning_sql_conf_test.cpp)准备了实际 Root 隐藏在非 canonical alias/deleter 的拒绝及释放反例、同身份 ExistingScope、typed warning 路由/嵌套恢复和 Target↔Closure 真循环回收。这些断言与当前源码接入应按对应制品的报告分别核对；不以类型声明、资格检查或测试存在证明整图已完成，运行结论以对应制品报告为准。

<a id="data-type-errors-base"></a>
## DataTypeErrorsBase：诊断接口（完整签名，部分格式化 mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/api/src/main/scala/org/apache/spark/sql/errors/DataTypeErrorsBase.scala` 全文对应 [data_type_errors_base.hpp](../../modules/query/catalyst/include/lemo/catalyst/errors/data_type_errors_base.hpp)。该源码不在原固定文件索引中，本次按同一 commit 取源码并记录摘要；不冒充原索引覆盖。保留 toSQLId 两重载、toSQLStmt、toSQLConf、toSQLType 两重载、toSQLValue 的 nullable String/UTF8String/Short/Int/Long/Float/Double 七重载、getSummary、getQueryContext、toDSOption 和 protected quoteByDefault；无状态、不增加 SparkPlan 根或 SQL 值引擎。

String 标识符复用既有 AttributeNameParser；Seq 标识符始终引用每部分并双写反引号，仅当还有后续部分时去掉首个自动子查询标记。nullable String 以 optional 表示，NULL 与空串不同，按源规则转义反斜线和单引号；整数后缀及浮点 NaN/正负 Infinity 已有定义体。ASCII 的 ROOT 大写转换和原样双引号包裹已实现；Unicode ROOT 转换、有限浮点 JVM 格式、AbstractDataType 与 UTF8String 格式化均明确 mock，避免不相容的近似结果。后两者只保留不透明类型前向声明与方法签名，不创建另一套 Spark 类型/值实现。

QueryContext 复用既有接口，summary 保留该接口的 UTF-16 域；空上下文返回空摘要/空数组，非空保留同一上下文身份并返回新容器。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)含这些边界及重载签名断言，未编译/未执行；不声明完整诊断格式化能力。

<a id="tree-rendering-contract-decision"></a>
## TreeNode 展示覆盖点与有符号参数域（已确认并适配，未编译/运行）

用户已确认先独立完成公共适配，再分别翻译 InputAdapter、WholeStageCodegenExec。固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 TreeNode.scala:938–959、1017–1083、WholeStageCodegenExec.scala 的两个 generateTreeString override、TreeNodeSuite.scala 的 `treeString limits plan length` / `treeString limit at zero`，以及 util.StringUtils.PlanStringConcat、SparkStringUtils.StringConcat/truncatedString 和 SQLConf.MAX_PLAN_STRING_LENGTH。没有将这次公共适配计为两个具体 PP 已完成；BaseSubqueryExec 等已有节点尚缺的源展示覆盖点仍须逐个处理。

[AnyTreeNode](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_node.hpp)现在公开 virtual generate_tree_string，按源顺序保留 depth、last_children、append、verbose、prefix、add_suffix、max_fields、print_node_id、indent。三个 Int 参数使用 int32_t；indent 默认零；空 prefix/false suffix 通过显式短重载组合默认。C++ 不支持源命名实参和必填参数之前的默认参数，需要单独指定 prefix 或 suffix 时传完整参数；不以隐式指针转 bool 的歧义重载表达它们。

last_children 是同一可变、可空列表对象，元素允许 null Boolean。TreeStringLastChildren 使用 vector<optional<bool>> 保存单元，shared_ptr 按值转交同一列表身份，保留调用过程中原引用的寿命；不是复制列表，也不受外部 shared_ptr 变量重置影响。add/remove 更新无符号 32 位结构版本，对应 Java ArrayList.modCount 的回绕/iterator fail-fast；set 不改变结构版本。它只适配展示所用列表操作，不声称提供 Java ArrayList 的全部方法/反射/Serializable。空列表指针、越界和空 Boolean 在实际访问/解包处分别拒绝；depth=0 且无孩子的叶不提前访问列表。原生异常类别保留 C++ 差异。

prefix 以原生字符串值参数保留调用时快照，不因 callback 重赋调用方的字符串变量而改变。append 是同步片段回调，不持久保存、不存规划引用、不增加 GC 字段或闭包资格。新五参数 virtual tree_string(append, verbose, add_suffix, max_fields, print_operator_id)启动同一虚遍历；字符串 facade 委派该覆盖点并使用原有有界 PlanStringBuffer。TreeStringAppendFunction 是按值传递的稳定共享 callable handle，调用方在 callback 中重绑其变量不会替换本次遍历的目标；lvalue functor 仅在同步调用内借用，rvalue 目标被 handle 持有，std::function 输入保留进入边界时的目标快照。callable 短适配避免非捕获 lambda 误入 bool facade 或复制可变观察状态。默认 maxFields 在调用时读取活动 SQLConf，显式字段数仍原样传递；maximum_length 为保留的 native 可选扩展，不指定时读取同一 SQLConf 的 maxPlanStringLength。两者不是节点构造快照。

[遍历实现](../../modules/query/catalyst/src/trees/tree_node.cpp)逐片段保留缩进、树枝、prefix、节点正文、新行的调用顺序。indent 为负时不缩进，depth 仅大于零时输出树枝；普通 children 继承 prefix，innerChildren 使用空 prefix，并保留源先 inner 后 ordinary 的深度/编号次序。display_children 在 TreeNode 中为 final，直接提供普通 children，不引入另一套 PP 孩子关系。普通 init 兄弟共享同一 false 标记，最后孩子重新压入 true；inner init/last 按源分别管理两层标记。callback 或子树异常直接传播，保留调用方列表当时的内容，不用异常恢复式清栈覆盖源可观察状态。深度加法以无符号位模式明确实现 JVM Int 回绕，避免 C++ signed overflow。

simple_string / verbose_string / verbose_string_with_suffix / arg_string / verbose_string_with_operator_id 的实际虚声明、定义、覆盖者及必要诊断 helper 同步使用 int32_t。初始 504 文件搜索仅覆盖部分声明；完整同步包含实现和跨模块测试夹具。容器长度/索引、字符长度、哈希和非诊断数量继续保留各自类型。字段数向子 formatter 传递时保持原始有符号值，仅在实际 Seq.take/容器索引/遗漏数运算时取非负计数，避免混合类型 std::min、负值无符号绕回、遗漏数下溢或零字段前的伪分隔符。原内部“显示全部”调用使用 INT32_MAX，不再将 size_t 最大值窄化为负预算。未添加接受任意 size_t maxFields 的兼容入口。

SQLConf 的 `spark.sql.maxPlanStringLength` 沿既有配置模块注册为 BYTE 单位 Long entry，范围 0..2147483632、默认字符串 2147483632，getter 受校验后返回 Int，采用固定源的非负/最大数组长度约束。没有新配置权威或模块边；Catalyst 已公开依赖 SQL 配置模块。SQLConf 注册入口见[配置 owner](catalyst-catalog.md#sqlconf-core-port-map)。

[树定义断言](../../modules/query/catalyst/tests/trees_test.cpp)覆盖普通/inner 树、共享兄弟标记、prefix/indent、base 视图虚派发、callback 片段顺序、mutable functor 不复制、printId/suffix 优先级、完整 signed 字段数、活动 SQLConf 默认值、长度为零/字节单位/越界配置、空列表/空 Boolean、失败残留状态、结构修改 fail-fast、深度回绕和 take-count 与截断谓词的区别。序列专属 PP 断言已随节点移除。这些独立测试及实际消费错误/日志展示的对应夹具通过既有 planner_conf_fixture 安装真实测试 host/SQLConf；不改变 SQLConf 缺 host 的默认拒绝。C++ 均未编译/未执行；静态检查与固定候选独立源码审查单独报告，不据断言源码宣称实际 ABI、重载、渲染或 GC 验证通过。

**保留差异和后续范围**：树字符串仍为 UTF-8，长度/截断按字节计，不承诺 JVM UTF-16 的逐字符相同；原生诊断未新增 Spark 日志告警或 Product 反射。每个 LP/表达式/PP 已有的节点字段展示差异不因签名同步而自动关闭，本轮不重写所有节点的完整 argString/formatArg。具体 PP 的源 generateTreeString override、Task-local 计算、代码生成/JIT、广播和执行体仍按各自增量推进；四个自定义 PP、Sort 和 Task metric 的待确认事项均未替换或默认获批。
