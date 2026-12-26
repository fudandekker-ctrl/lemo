# SQL 与分布式计算语义参考

本文集中解释当前关键语义及实现边界；支持清单只在[能力矩阵](../development/capabilities.md)维护，类型基准见[类型设计](../design/types.md)。版本号表示最早格式门禁或当前兼容点，不是开发时间线。固定参考为 PG 17.4、DuckDB 2.0.0 与 Spark 4.0.1。

<a id="native-binding-environment"></a>
## 原生绑定环境与连接访问

原生表达式的绑定/恢复要求使用匹配的方言、引擎、构建和语义设置。连接内的 `EnvironmentState` 记录 Lemo 方言身份。指定方言后仍可配置会话，冻结时保存一份结构化预期设置并记录安装是否完成。实际设置仍归 DuckDB 配置管理。冻结将受控设置固定到当前连接以隔离后续全局默认值变化，不禁止 `SET SESSION`，因此每次访问仍须读取实际设置，不能缓存“已经校验”的结论。

[环境接口](../../modules/engine/duckdb/include/lemo/duckdb/binding_environment.hpp)区分检查与导出：`check_native_binding_environment` 读取实际十一项设置并与已安装的冻结环境比较，不生成环境字节；未冻结连接检查设置本身的有效性，已指定方言时还要核对对应的引擎兼容模式。`capture_native_binding_environment` 完成同一检查后编码环境描述；`validate_native_binding_environment` 先校验输入字节的格式、引擎/构建及规范编码，再检查方言身份和实际设置与输入环境是否一致。`NativePlanningConnection::get()` 和 RDD 编译会话的 `BoundCompileSession::connection()` 在原位置检查取消和环境，这两个访问器本身不生成描述字符串。

读取时按 DuckDB v2.0.0 的 `DBConfig::GetOptionByName` 解析固定的内置配置表和别名，复用名称与内置选项描述。每次先用当前数据库的 `HasExtensionOption` 检查扩展覆盖，扩展仍走 `ClientContext::TryGetCurrentSetting`。内置设置通过 `TryGetCurrentUserSetting` 按索引读取实际会话值或全局值，两者均未设置时，仅对有索引且没有读取回调的内置选项复用 DuckDB `DBConfig::TryGetDefaultValue` 从静态描述转换出的默认值。该转换只依赖选项类型和默认文本。其余路径仍走原生按名查询。会话及全局值、扩展、回调结果均不跨检查缓存。按 DuckDB v2.0.0 的 `Settings::Get`、`StringValue::Get` 和 `BooleanValue::Get` 提取原生字符串和布尔值，布尔文本遵循 `StringCast::Operation` 的小写格式。其他类型仍用 `Value::ToString`。空值、缺失设置、枚举规范化及长度检查保持原样。`engine_contract` 使用 DuckDB 通用转换对照设置文本，并检查切换会话值后导出及重新安装的环境、后注册的同名扩展覆盖及数据库隔离。

预期环境只有一份结构化权威，不另存字符串镜像或结果缓存。未标记查询导出 v2 规范文本。Spark 和 PG 查询导出 v3，在引擎版本前写入带版本的方言标记。两个版本的双引号和反斜杠按原 `std::quoted` 规则转义，保留值内的所有字节。首次安装完整解码。重复安装与快照校验共用同一判断。仅当连接已成功安装且其结构化预期设置重新编码后与输入逐字节相等时，才可沿用首次解码的预期值。每次仍读取十一项当前设置，并同时核对冻结状态和预期值。输入不同或安装未完成时沿原解码和拒绝路径处理，保留非规范输入、混合环境及失败安装的区别。`LEMO_BINDING_ENVIRONMENT 2` 增加除零及标量子查询多行错误策略。v1 缺少这两项，恢复前拒绝，必须从原查询重新编译。环境版本和外层载荷版本独立，详见[规划内核](planning-kernel.md#查询语义环境的固定与执行交接)。

首次解码时按版本确定字段顺序。v3 必须识别方言标记并验证对应的兼容模式，PG 与默认环境即使同为 `NONE` 也不能混用。两个版本均按固定的字段顺序、引号、转义、存在标记及分隔符读取，完整消费输入，拒绝多余转义和尾部字节。安装时仅对内置 BOOLEAN 参数的规范布尔文本还原 DuckDB 布尔值。每项仍调用 DuckDB 的 `PhysicalSet::SetVariable`，保留配置锁、会话作用域、回调及最终实际值复核。检测到同名扩展或可能改写 VARCHAR 到 BOOLEAN 的注册转换时，仍向该接口传入原始文本，由 DuckDB 解析目标设置并执行转换。此处参考 DuckDB v2.0.0 的 `Value::TryCastAs`、`CastFunctionSet::CanOverrideDefaultCast` 与 `PhysicalSet`。与 Spark 4.0.1 的 `ReadOnlySQLConf` 一样保持任务的设置来源固定，Lemo 通过独立 DuckDB 连接安装并验证，不跨连接复用安装结果。

依据项目固定 DuckDB v2.0.0 的 `ClientContext::TryGetCurrentSetting`、`PhysicalSet::SetVariable` 与 `RegisteredStateManager::Get/GetOrCreate`：设置由原生配置权威读取/修改，连接局部附加状态通过现有 registry 管理。Lemo 保留 DuckDB 的设置机制。上游 `test/sql/settings/connection_local_settings.test` 与 `test/extension/reset_global_extension_option.test` 的设置作用域用例仅作源码核读，未运行；Lemo 验证由 `engine_contract` 的冻结/篡改/恢复及连接取消用例、`native_semantic` 的环境安装/恢复/失败场景承接，具体结果以正式报告为准。

<a id="joins"></a>
<a id="set-operations-slice"></a>
<a id="null-safe-hash-join"></a>
<a id="computed-join-keys"></a>
<a id="duplicate-result-labels"></a>
## Join、集合与字段身份

等值 Join 保留原键和残余谓词，NULL 安全等值使用 NOT DISTINCT 语义。安全计算键与扩宽 CAST 可以通过私有 Project 准备，整个谓词仍须通过可失败求值门禁；不能为路由提前执行会失败的输入。

外连接仅在 NULL 扩宽侧改变可空性；Semi/Anti 只输出保留侧，重复行遵循袋语义。原生路径采用固定 DuckDB 2.0.0 的 Semi/Anti 图与对应完整输入域。

外连接的 ON 决定匹配，WHERE 在补 NULL 后过滤；不能把保留侧 ON 条件当作普通过滤。Join 换边后按来源身份识别保留侧。按补 NULL 侧字段分组时，跨 Join 桶的未匹配行可能属于同一 NULL 组，不能直接套用 INNER 的等价键分布证明。

既有外连接源码依据为固定 DuckDB 2.0.0 的 `physical_hash_join.cpp`（空 build 与 full outer 未匹配行输出）、`plan_joinref.cpp`（RIGHT 换边）、`pushdown_left_join.cpp`、`pushdown_outer_join.cpp` 和 `empty_result_pullup.cpp`；相关测试为 `test_left_join_filter_pushdown.test`、`hash_join_residual_predicates.test`、`test_full_outer_join.test`、`test_right_outer.test` 与 `right_join_complex_null.test`。PG 17.4 的 `parse_clause.c::markRelsAsNulledBy`、`parse_relation.c::markNullableIfNeeded`、`primnodes.h` 和 `join.sql` 提供绑定及可空性依据。采用原生匹配、重复次数和补 NULL 约束，不在 lemo 新建 Join 内核；当前分布与完整域资格见[物理计划](../design/physical-plan.md)。此处归位既有源码依据，未重新审计或运行上游测试。

Mark/IN/NOT IN 保留右侧全局空/NULL 域与 SQL 三值逻辑；非等值外连接仍须完整匹配域。USING/NATURAL 沿 PG 合并列和列序，FULL 合并键保留 COALESCE。
显式空列表的IN恒为FALSE，NOT IN恒为TRUE，包括NULL探针；不受ANSI模式影响。`spark.sql.legacy.nullInEmptyListBehavior`已退出配置注册和所有生产消费者。In/InSet及原生绑定不保存该历史模式，空列表不运行探针；非空列表继续沿DuckDB原生绑定和既有资格检查执行，异常/易变表达式及NULL子查询的既有保护保留。空子查询的IN/NOT IN仍沿原子查询/mark合同，不把非空含NULL与真正空输入混同。


UNION ALL 保留分支袋与各层排序/LIMIT，自身不声明顺序。DISTINCT/UNION DISTINCT 使用分组等价类；INTERSECT/EXCEPT ALL 按完整行重复次数计算，NULL 属同一等价类。共同 DECIMAL 精度超过 38 时拒绝，不以有损转换掩盖。

显示标签与内部字段身份分开。PG 结果允许重复标签；每层重绑定稳定 ID 与子节点序号，内部列名唯一，不能按名称猜测关联。

<a id="windows"></a>
<a id="whole-partition-window"></a>
<a id="window-average"></a>
<a id="rank-window"></a>
<a id="cumulative-window"></a>
<a id="ranking-family"></a>
<a id="window-multi-count-v32"></a>
<a id="lag-lead-v40"></a>
<a id="lag-lead-v45"></a>
## 窗口与排名

同一逻辑窗口分区完整落到一个 Task；有 PARTITION BY 时按完整键 Hash，无键 Gather，Worker 排序后原生执行。窗口保留明细行与原 frame，同 spec 排名与聚合共享顺序。

聚合窗口支持完整分区、无偏移累计 ROWS/RANGE 和显式移动 ROWS；聚合 RANGE 值偏移、GROUPS/EXCLUDE 及窗口 FILTER 已按类型和表达式范围接入，窗口 DISTINCT 仍未开放；详细边界见[帧与参数契约](sql-foundations.md)。纯 RANK/DENSE_RANK/ROW_NUMBER 的 PG frame 不决定排名计算，可接受已支持类型范围内的偏移/GROUPS/EXCLUDE 形状；不能据此放开混合聚合帧。并列排序的 ROW_NUMBER 和 DISTINCT ON 不承诺稳定选中行。

LAG/LEAD 由原生片段执行：已有类型的一至三个参数，INTEGER 正/零/负/NULL 偏移，同类型默认值与 RESPECT NULLS。目标行存在且值为 NULL 时仍返回 NULL，只有越界才使用当前行默认值。允许安全逐行偏移，区别于 Spark 的常量限制；可失败参数按已开放的消费域延迟求值，目标 value 与当前行 offset/default 分开；IGNORE NULLS 仍拒绝，有限消费者范围见[详细契约](sql-foundations.md)。见[专项](../work-items/lag-lead.md)。

<a id="aggregation"></a>
<a id="multi-argument-count-contract"></a>
<a id="multi-count-v31"></a>
<a id="multi-count-partial-merge"></a>
<a id="multi-group-partial-merge"></a>
<a id="partition-local-distinct"></a>
<a id="covariance-v33"></a>
<a id="correlation-v34"></a>
<a id="regr-count"></a>
<a id="regression-means-v37"></a>
## 聚合、状态与空域

COUNT 返回非空 BIGINT；无分组空输入 COUNT=0，其他现有聚合通常为 NULL；普通分组空输入无组。SUM(integer/DECIMAL) 为 DECIMAL(38,s)，DOUBLE SUM 保持 DOUBLE；MIN/MAX 保留输入类型。完整规则见[聚合参考](aggregation.md)。

多参数 COUNT 按整行参数的非 NULL 条件计数；DISTINCT 按整个参数向量去重，不能用 ROW 包装替代该 NULL 契约。普通 COUNT 可沿既有 partial/merge，DISTINCT 和 complete-only 混合保留完整组。FILTER 保留全被过滤的组；参数求值和错误遵循固定 DuckDB，不保证被过滤行的参数不会求值，详见[聚合参考](aggregation.md#filter去重及权限)。

COVAR/CORR/REGR_AVGX/REGR_AVGY 使用成对非 NULL 输入与 nullable DOUBLE；统计最终值不当作可加状态。CORR 的单对/零方差及非有限值行为见[差异清单](type-semantics-differences.md#精度统计与成对去重)。REGR_COUNT 降低为既有双参数 COUNT，空域和未匹配关联行返回 0；保留 PG DOUBLE 参数绑定，不能宣称大整数先转 DOUBLE 后仍精确。

REGR_AVGX/AVGY DISTINCT 保留 PG 整对去重域，不等同 AVG(DISTINCT x/y)。BOOL_AND/EVERY、BOOL_OR 复用既有 MIN/MAX 等价降低，不据此开放任意自定义聚合。原函数 EXECUTE 权限在降低后仍须复核。

GroupingSets 保留显式 set、重复集合、GROUPING 位与真实 NULL/合成 NULL 区别；空总计仍产生所需初值。纯分组/整行 DISTINCT 可分区预去重后完整键 merge，不代表一般 Expand 或子集 Deduplicate 已实现。

<a id="expressions"></a>
<a id="null-safe-equality-v26"></a>
<a id="boolean-tests"></a>
<a id="text-padding-v27"></a>
<a id="null-if-v28"></a>
<a id="extrema-v29"></a>
<a id="concat-ws-v30"></a>
<a id="text-repeat-v36"></a>
## 表达式与错误边界

PG 窗口支持函数可能改写 `frameOptions` 而保留原 offset 表达式。转换器遵循 PG 17.4 执行器，只导出当前边界标志仍启用的 offset；例如 NTILE 的帧优化后，不初始化已失效的原始边界。有效边界的 NULL、负数与求值错误检查继续保留。

IS DISTINCT FROM / IS NOT DISTINCT FROM 和六种布尔真值测试返回 BOOLEAN NOT NULL。NULLIF 保留第一结果类型并仅求值其左表达式一次；不表示通用共享表达式或 UDF 已开放。

GREATEST/LEAST 忽略 NULL，全 NULL 返回 NULL，使用显式共同类型。CONCAT_WS 仅分隔符决定 NULL 性，跳过 NULL 内容并保留空串；单参数重载由 managed PG 兼容注册；已支持的标量内容参数由固定 DuckDB Binder 完成文本转换，显式 VARIADIC 数组仍拒绝。

LPAD/RPAD 采用固定 DuckDB 内置函数，按 Unicode 码点处理长度，负长度按零处理；空填充可用于截断，但需要扩长时报告 insufficient padding。NULL 传播和结果字符串大小上限由同一内核检查。REPEAT 同样采用固定 DuckDB 内置函数，按 UTF8 字节重复、非正次数为空串、严格 NULL 传播，结果受内核字符串大小上限约束；不表示 BINARY/ARRAY 重复已开放。

LOWER/UPPER 使用固定 DuckDB 的 Unicode 大小写转换，前端仍检查已准入的 C collation/字符分类；详见[差异清单](type-semantics-differences.md#文本与舍入的前端边界)。浮点 ROUND 保留 PG ties-even 等兼容差异，见[差异清单](type-semantics-differences.md)。lemo 的关系改写仍保留显式兼容求值边界；任务内 LIMIT、TopK、HAVING 和输出裁剪服从固定 DuckDB 的优化及错误处理，允许消除未消费计算。不得以强制中间物化重新求值已消除的子树。

<a id="cte"></a>
<a id="cte-two-step-authorized"></a>
<a id="cte-shared-root-runtime"></a>
<a id="cte-materialized-sql"></a>
## CTE 与复用

PG 通过 NativeQuery 保留词法定义和各次引用，引用方有独立的字段身份。普通非递归 SELECT CTE 的引用次数本身不要求物化。[InlineCTE](../../modules/query/catalyst/src/optimizer/inline_cte.cpp) 可内联单引用或确定性的非递归定义。内联前还可能[合并同一普通 CTE 上的分组聚合分支](spark-plan.md#merge-cte-aggregates)。未引用的定义不生成执行任务。

显式 MATERIALIZED 和含易变函数的定义保留物化约束，后者即使写了 NOT MATERIALIZED 也一样。这项约束不放宽函数本身的准入条件。递归定义的导出与执行限制见 [SQL 基础转换](sql-foundations.md#函数内联与尚未实现的扩展)，修改型 CTE 不在本查询路径内。

[非递归 CTE 的物化](planning-kernel.md#bound-materialized-cte-lp)按词法定义 ID 共享生产者。关闭可选 Exchange 复用不会解除这项共享要求。普通 CTE 内联后，各引用可以独立过滤和裁列，只有仍满足[生产计划、输出身份和分发布局条件](spark-plan.md#reuse-exchange-and-subquery)的 Exchange 才能复用。早期机制与验证范围见[Exchange 记录](../work-items/exchange-semantic-reuse.md)。

<a id="empty"></a>
<a id="empty-relation-v35"></a>
## 有类型空关系

PG 恒假 Result 可转换为有 Schema 的零行 Empty，沿零来源图、单分区零输入 Task 到 DuckDB LogicalEmptyResult。不得借用业务表、伪造文件或制造一行 NULL。全局 COUNT=0/SUM=NULL，普通分组无组，ROLLUP 空集合按分组集契约产生总计。

恢复使用原保存 DAG、选中 Attempt 和重试预算，不依赖 PG 重编译。一般非空 literal/VALUES 与完整空关系传播优化未由 Empty 叶自动开放。未合入实验与反例保留在历史状态。

<a id="distribution"></a>
<a id="distribution-ordering-slice"></a>
<a id="shuffle-distribution-completion"></a>
## 分布与结果顺序

分布用于将完整匹配域或等价组送到合法消费者，Hash 碰撞不能代替原始键及完整谓词比较。当前复合键资格、保守路径和算子输入域由[算子合同](../design/planning/operators.md)维护；Mark/IN/NOT IN 仍须保留右侧全局空集与 NULL 语义，不从普通等值 Join 的路由能力外推。

Range 排序按完整排序元组建立分区和桶内顺序，结果按桶序交付；完整 peer 不跨桶，首键相同不保证同桶。终端与中间排序、隐藏键、有限 TopN 和 OFFSET 的准入见[顺序与范围合同](../design/planning/operators.md#364-顺序窗口与范围辅助)。采样用于选择边界，不承诺负载均衡或性能收益；无排序证明时不以文件或任务完成顺序替代 SQL 顺序。

已有 Hash 分布沿用须证明字段身份、比较/Hash 域、完整路由元组、桶域及中间变换一致；不能用估计代替分布证明。精确资格与独立开关归[优化器参考](optimizer-framework.md#已有单键-hash-分区利用)，未知或关闭时仍执行必要交换和校验，不扩大为外部分桶或通用子计划等价复用。

<a id="extensions"></a>
<a id="udf-contract-next"></a>
## 尚未开放的扩展契约

受控SQL表达式函数已具备[安全内联路径](sql-foundations.md#sql-expression-udf)，一般 SQL 函数、通用原生 UDF 加载和 Python UDF 尚未开放。[原生标量执行](spark-plan.md#native-scalar-eval)另有受限的计算路径。PG接受函数、IMMUTABLE标记或能够inline，不独立证明权限、缓存失效、参数求值次数、错误/NULL、版本和Worker分发契约成立。实际内联边界以该路径为准；原生扩展前提见[函数扩展契约](../design/types.md#函数扩展的前置契约目标尚未实现)。

## 排序与切片的绑定依据

PG 已解析的排序表达式不应在 master 中重新解释为列序号，参数 0/1/NULL 也保持值语义。无 ORDER 的 LIMIT/OFFSET 不承诺固定结果顺序；有序结果应按实际行序验证，不能在验收端重排。NULL LIMIT 表示无界、NULL OFFSET 为零，不能要求原生优化器必须消去无界切片或固定 Stage 数。

既有依据为 PG 17.4 `parse_clause.c::transformLimitClause/addTargetToSortList`、`tlist.c::get_sortgroupclause_expr`、`nodeLimit.c::recompute_limits` 及 `limit.sql/prepare.sql`；DuckDB 2.0.0 `order_binder.cpp::TryGetProjectionReference/Bind`、`bind_select_node.cpp::BindLimitValue`、`topn_optimizer.cpp` 及 `test_limit.test/top_n_nulls.test/top_n_limit_zero.test`。当前局部候选、最终 offset 与 Range 分工归[有限 Limit、Offset 与中间排序](../design/planning/operators.md#有限-limitoffset-与中间排序)，测试职责归[测试规则](../testing/README.md)。保留这些绑定与结果语义依据，不保留早期 Gather 切片的实现限制；未重新运行上游测试。

## 查询组合的身份与求值边界

查询块保留本层列作用域、各层排序/切片和分支输出位置；集合分支按已确定的公共类型交给 Binder，不能靠名称或重新解析 SQL 猜测输出签名。物化 CTE 的多个引用保持同一生产者身份；普通派生表与非物化 CTE 由原生优化器决定内联、裁列和谓词移动，不能为便于分布式切分而提前求值未被消费的可失败表达式。共享执行须核对生产者及读取域，结果相等本身不能证明只执行一次；失败重试仍属于新 Attempt。

既有源码依据为固定 DuckDB 2.0.0 `plan_setop.cpp::CastLogicalOperatorToTypes`、`plan_distinct.cpp`、`plan_cte.cpp`、`logical_materialized_cte.cpp` 和 `cte_inlining.cpp`，以及 `test_distinct.test`、`materialized_cte_modifiers.test`、`annotated_and_auto_materialized.test`、`test_union_order.test`、`test_union_type_cast.test`、`materialized_cte_mixed_fanout.test_slow`。PG 17.4 的 `parse_cte.c::transformWithClause/analyzeCTETargetList`、`subselect.c` 及 `union.sql/with.sql` 提供词法身份、公共类型与物化选择依据。采用原生绑定及身份语义；当前分布、复用和完整域回退归[物理计划](../design/physical-plan.md)，载荷与准入归[查询协议](protocols/frontend-master.md)，不保留早期全部 Gather 的实现限制。

## 集合次数与分组集合的源码依据

固定 DuckDB 2.0.0 `plan_set_operation.cpp` 以全列 NOT DISTINCT 比较实现 INTERSECT/EXCEPT；ALL 借内部行号保留重复次数，分别为 min(left_count,right_count) 和 max(left_count-right_count,0)，DISTINCT 则形成全列等价类。`logical_set_operation.cpp`、`serialize_logical_operator.cpp` 和 `bind_setop_node.cpp` 保留运算种类、ALL、输出绑定与分支类型；`test/sql/setops/test_setops.test` 提供嵌套、重复及 NULL 反例。Spark v4.0.1 `Optimizer.scala` 的 ReplaceIntersectWithSemiJoin/ReplaceExceptWithAntiJoin 和 RewriteIntersectAll/RewriteExceptAll 作为语义对照，lemo 复用 DuckDB 本地实现，不迁入 Spark 的复制行改写或 JVM。

分组集合按组表达式位置描述，外层空列表表示普通 GROUP BY，含一个空集合表示显式全局组；重复集合及 GROUPING 参数顺序/重复必须保留。GROUPING 位图取决于该集合省略的键，不取决于数据是否为 NULL；最右参数为最低位。builder 构造原生 GROUPING_FUNCTION，再适配公开 INTEGER，不以同名普通函数替代 Binder 入口。

对应既有 DuckDB 2.0.0 依据为 `group_by_node.hpp`、`transform_expression.cpp`、`base_select_binder.cpp::BindGroupingFunction`、`plan_aggregate.cpp`、`physical_hash_aggregate.cpp`、`radix_partitioned_hashtable.cpp`、`grouping_sets_optimizer.cpp`，及 `grouping.test/multiple_empty_grouping_sets.test`。PG 17.4 `expand_grouping_sets` 保留集合语义；Spark v4.0.1 `Analyzer.scala::ResolveGroupingAnalytics` 的 Expand/nullable/位图机制仅为语义对照，本项目不移植本地 Expand 内核。可选分布策略及关闭后的保守路径统一见[优化器策略](optimizer-framework.md#分布式-grouping-sets-与-in-表达式)。

GroupingSets 展开后的 CTE/UNION/聚合可能产生原生 HUGEINT 中间值。DuckDB 2.0.0 `sum.cpp::GetSumAggregateNoOverflow` 允许整数 SUM 返回 HUGEINT；不能为跨边界方便而提前窄化。由 DuckDB 绑定为 HUGEINT 的加减乘保留宽整数，PG 的 NUMERIC(38,0) 描述由公开结果边界落实。候选边界须核对可无损交接的内部布局与公开 Schema，保留最终 CAST 和合法完整区域回退，具体合同见[内部宽整数与已展开 GroupingSets](../design/planning/operators.md#内部宽整数与已展开-groupingsets)。以上归位既有源码依据，未重新审计或运行上游测试；历史小规模计时和测试轮次不作为当前制品证据。

## 窗口帧、取值与绑定依据

ROWS 按行，GROUPS 按 peer 组，RANGE CURRENT ROW 按完整 peer 边界，不能将默认 RANGE 改为 ROWS。PG Portal 对 ROWS/GROUPS offset 保留 NULL、负值预检，不能依赖 DuckDB 的 GROUPS NULL 行为。EXCLUDE 在原 frame 内扣除子帧；EXCLUDE TIES 不能让原空帧重新包含当前行。排名函数不依赖用户 frame；无排序或排序不唯一时不承诺具体行号归属，也不从窗口内部顺序推导最终 SQL 行序。

既有固定 DuckDB 2.0.0 依据包括 `window_expression.hpp/.cpp`、`bind_window_expression.cpp`、`bound_window_expression.cpp::PartitionsAreEquivalent/KeysAreCompatible`、`logical_window.hpp`、`plan_window.cpp`，以及 `window_boundaries_state.cpp::FrameBegin/FrameEnd`、`window_aggregator.hpp::EvaluateSubFrames`、`window_aggregator.cpp::InitSubFrames`。对应测试为 `test_rank.test/test_dense_rank.test/test_window_rows.test`、`test_window_groups.test_slow`、`test_window_exclude.test_slow` 和 `test_empty_frames.test`。`dense_rank/rank_dense` 为实际绑定名及别名，不只按前端拼写识别能力。

相对排名依据为 `window_rank_function.cpp::WindowPercentRankExecutor/WindowCumeDistExecutor`：单行 percent_rank=0，否则为(rank-1)/(n-1)，cume_dist 由完整分区与 peer 尾部决定。PG 17.4 `windowfuncs.c::window_percent_rank_support/window_cume_dist_support` 可将非聚合排名规范为 ROWS UP/CURRENT，不改变这些结果；不因此开放 DuckDB 参数内 ORDER BY 扩展。

窗口取值、FILTER 和返回类型继续由原生 Binder/执行负责；PG 17.4 `parse_func.c`、DuckDB `window_value_function.cpp`、`window_rownumber_function.cpp`、`count.cpp::CountFun::GetFunctions` 及 `test_lead_lag/test_ntile/test_nthvalue/test_window_filter` 为既有依据。负 LAG offset 不是负 frame offset；NTILE/NTH 参数不能按无符号 frame offset 提前处理。零参数 bound window `count` 在原生绑定层规范为 count_star，不放宽前端参数规则；Worker 核验 FILTER 为 BOOLEAN。当前准入和输出映射见[查询协议](protocols/frontend-master.md)与[Task 协议](protocols/task.md)。

有类型 RANGE 保留数值表达式与 calendar 值树，由原生 Binder 构造 ORDER 值加减 offset；不能提前用 DOUBLE 丢失 DECIMAL 精度，也不把 SQL exporter 的保守还原失败当作执行图无效。Worker 依实际字段身份、原生算术与初始化性质核验，保留零偏移、typed NULL 和折叠端点。typed NULL 按 peer 域，负值由原生实际消费报错；空输入/LIMIT 0 不强制初始化。无限 INTERVAL 无内核表示时明确拒绝，不能替换为最大有限值；PG 显式 calendar 函数权限和缓存依赖保持。

相关既有依据为 DuckDB 2.0.0 `window_range_info`、`sql_export_window.cpp::ReconstructWindowFrame/RangeOffset`、BoundWindow codec 和 `test_window_range.test_slow/test_negative_range.test/window_null_range`，以及 PG 17.4 `nodeFuncs.c` 的 QTW_EXAMINE_SORTGROUP 遍历。字段及版本门禁由[有类型 RANGE 协议](protocols/frontend-master.md#原生有类型-range-偏移)维护。上述归位既有源码对照，不代表重新审计或运行上游测试；窗口 spill、生产恢复及容量须单独验证。


### Native analysis 量化计划拒绝定位（未修复）


已知诊断边界：提交 `7639fe680` 在实际拒绝处得到 `CROSS_PRODUCT(PROJECTION(EXPRESSION_GET(DUMMY_SCAN)),PROJECTION(AGGREGATE[groups=2](CTE_SCAN#32)))`；外层 CTE 生产者含无分组聚合，消费者的 COMPARISON_JOIN 下仍保留该 cross。CTE 编号只属于该次绑定，不能硬编码。复杂 quantified 分支先投影布尔 test，再以 TRUE=ANY 比较；ALL 使用否定比较及外层 NOT。`physical_closed.cpp::closed_subquery` 的非 grouping 资格依赖 has_fixed_input，不能把 source-free 当作 scalar 或可分布的证明。下一步应沿现有 Values/Join PP 与共享 CTE 交接核对真实 cardinality、求值次数、NULL/空域及失败边界；多行 VALUES 不满足现有 scalar_input，不能直接放宽保护。原 execute_owned 固定单 Stage/单 Task/source-free，若依法产生分布式 PP，应先确认真实执行与完整结果的验收边界。诊断摘要最多 24 个算子、算子名最多 64 字符，不输出表达式或 VALUES 负载。
