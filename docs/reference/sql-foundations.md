# SQL 基础转换与执行契约

本文维护窗口、常量关系、子查询和受控扩展的详细 owned 语义；职责以[总体设计](../design/README.md)为准，支持清单见[能力矩阵](../development/capabilities.md)，验证见[工作记录](../work-items/sql-foundations.md)。版本门禁描述兼容边界，不表示完整 SQL 兼容。

<a id="remaining-relational-contracts"></a>
### 剩余公共语义：证据、实现与后续契约

1. **分组集 / ROLLUP / GROUPING（已实现第一版）。** LocalPlan v12 增加 Global `GroupingSets`，显式保存分组键索引集合（包括重复与空集）及 GROUPING 参数顺序；输出依次为可空分组键、聚合值、非空 BIGINT grouping 位，PG 接口转换为 INTEGER。PG `Agg.groupingSets/chain` 的不同键顺序按真实 child slot 统一；`GroupingFunc.cols` 同样是 child slot，不能直接视作分组序号。master 沿现有 Dataset/RDD 完整 Gather，Worker 创建 DuckDB 原生 LogicalAggregate 的 grouping_sets/grouping_functions；不创建共享 producer，不复制业务 SQL，不改变调度/AQE。分组集身份由明确集合与后端原生分组域保留，真实 NULL 与汇总 NULL 由 GROUPING 区分。参照固定 Spark constructExpand/constructAggregate 的语义契约，当前采用等价显式集合，尚未实现分布式 Expand/partial 合并优化。验证含重复集、空输入总计、多列位顺序、HAVING/窗口/AVG；原始Q22/Q67/Q77/Q80/Q86等验证证据见对应交付记录。

2. **标量/关联子查询与内部参数（非关联及受控关联已实现，一般内部参数仍受限）。** LocalPlan v13 单输入 Global ScalarSubquery 接收完整单列关系，零行输出有类型 NULL，一行输出该值（包括 NULL），多行明确报错。Worker 使用原生 COUNT(*)/FIRST 和不可绕过的基数检查，不用 LIMIT/MIN/MAX 吞多行错误；现有执行错误通道保留错误文本，暂仍为 XX000 而非专有 21000。PG Query 子链接逐层定型/权限与白名单验证，初始计划仍由 PG 生成；adapter将EXPR InitPlan与PARAM_EXEC关联到自有标量结果；不相关EXISTS InitPlan沿[存在性关系](#exists-initplan)接入，其他类型/有parParam的InitPlan仍不放行。resjunk 分组/排序字段在标量边界删除，只保留单列。每个消费位置分别绑定纯子计划，共享CTE单独沿共享根契约处理；已保留同一查询固定来源/取消路径。参照固定 Spark ScalarSubquery.updateResult 的基数契约。关联标记及EXISTS/IN/NOT IN分别沿下述v14/v15契约转换，一般内部参数仍不放行；首次错误不代表所有深层表达式已支持。

<a id="exists-initplan"></a>
**不相关EXISTS InitPlan：** adapter单独保留EXISTS语义，将完整子关系降低为已有Limit(1)→COUNT(*)→大于0的BOOLEAN NOT NULL投影，再绑定PARAM_EXEC；不使用ScalarSubquery的单列/多行错误契约，不取输入值是否NULL来判断存在。PG删除目标列表后，空关系使用私有类型字段携带零行，全局聚合无输出状态时追加私有COUNT保留空输入一行；分组、HAVING、重复空分组、集合及原LIMIT/OFFSET仍决定真实行域。不存在值列与不存在行必须区分。原EXPR标量基数检查保持。使用现有公开算子，不新增wire版本或调度权威，也不承诺跨Stage只扫描一行。原函数权限及受控表达式准入不因PG丢弃目标而放松。

CASE/COALESCE条件位置引用可失败EXISTS子图仍明确拒绝：现有参数连接先于消费者投影，直接放开会提前触发未选中分支的错误。必须继续建立按需求值域，不能只在最终布尔结果外包CASE。当前SQL、私有基数与停PG恢复证据见[持续交付](../work-items/sql-foundations.md)，该门禁不是全部子查询目标已完成。

**等值关联基础（v14）：** 对单层、等值关联、无原有分组/HAVING/窗口/截断的全局聚合，converter 做有界等价去关联：提取关联键为分组键，生成 LEFT JOIN，并追加恒 TRUE 存在字段；缺组时用空输入聚合表达式替换（COUNT=0，COUNT+1=1，其他聚合 NULL，保留 COALESCE 等默认值），不以结果是否 NULL 判断是否缺组。重复外层行保留；NULL 键按原严格等号不匹配。等值关联 EXISTS 可转完整键去重关系与 LEFT JOIN 标记，支持 OR/NOT；其余可被 PG 合法拉起的 EXISTS/IN 保留初始计划，并将 Semi Join 转成 v14 LeftSemiJoin，右完整 Broadcast、左行域只输出一次。PARAM_SUBLINK 仅在对应 SubLink.testexpr 中准入；不能据此放行任意 PARAM_EXEC。规则位于 frontend 语义转换，不选择 Join 顺序、分布或成本策略；master 仍独立优化/规划。参照固定 Spark [RewriteCorrelatedScalarSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala) 的 LEFT JOIN 与存在标记/空聚合契约，非一般去关联等价物。多层/非等值标量、标量分组多行、一般SubPlan仍拒绝，非关联IN/NOT IN沿下述v15契约。

<a id="correlated-global-having"></a>
**相关全局聚合HAVING：** 等值相关且纯RHS时，保留右侧每个实际键的聚合行，将HAVING投影为单独BOOLEAN字段，不能先过滤掉它再把“被HAVING拒绝”和“无匹配输入”混为一类。匹配时检查该字段；无输入时用空聚合替换（COUNT=0、MIN/MAX=NULL等）分别计算HAVING和结果，只有HAVING为TRUE才保留标量行，否则标量为NULL。EXISTS明确使用IS TRUE，HAVING NULL为false；没有HAVING的纯全局聚合即使没有输入也存在一行。没有Aggref、仅变量自由HAVING时仍是隐式全局分组，遵循PG17.4 planner.c的degenerate grouping零/一行语义。外层分组/ROLLUP继续沿下述值域守卫，以真正空输入HAVING结果处理省略键。仍限既有纯RHS与等值相关，未开放可失败聚合、额外HAVING相关变量或一般SubPlan。

<a id="correlated-grouped-rows"></a>
**有键约束的相关GROUP BY/HAVING：** RHS每个分组键必须是严格相关等号固定的本地输入字段（包括纯派生表/非递归CTE的计算输出）；右侧保留全部相关键分组，因此对每个外层键元组至多一行。复用上述分组关系/LEFT JOIN/恒TRUE存在字段，不引入一般Apply或选择物理Join策略。原显式分组可能因空输入或HAVING没有行：标量返回有类型NULL、EXISTS为false，不能套用全局COUNT空输入的0/COALESCE默认值。真实分组的COUNT=0或MIN=NULL仍由存在字段识别为一行；NULL关联键保持严格等号不匹配，重复外层行保留。 外层SELECT/HAVING也有分组时，仅在全部关联外层键以同一输入字段身份属于外层分组键的证明下，使用已有MIN/BOOL_OR保存组内恒定的相关结果；外层ROLLUP省略关联键时，用GROUPING位守卫返回对应空输入/缺组结果，不能对该汇总组随意选择一个原始行的关联值。WHERE与聚合参数中的子查询保持分组前逐行域。输入字段按Var身份证明组内恒定，不要求其物理列血缘；子查询/CTE先转换输出，分组键和生成的关联条件再从同一QueryScope刷新type/typmod/collation并重绑比较。计算输出、VALUES和集合关系输入沿既有关系语义接入；不把不同输入字段或被CAST改变的分组域混为一组。去关联保留组内恒定性所依赖的原输入字段，完成子查询定型与原始GROUP BY恢复后再次对照实际分组表达式；不再属于分组域时返回42803，不能由生成的MIN/BOOL_OR绕过检查。语义生成的内部LEFT JOIN不形成用户命名空间，其右侧临时字段不能隐藏原FROM列名。

新形状仅接现有可证明无可失败标量的纯RHS：Count/Min/Max、受控比较/布尔/条件/COALESCE及安全整数扩宽等；所有普通owned类型/函数/关系检查仍执行。提前对无关分组计算SUM、缩窄转换或算术错误可能改变标量需求域，当前不因此开放。派生右源及非递归CTE（含MATERIALIZED）的CASE/COALESCE等安全计算字段沿同一纯RHS证明开放；CTE按ctelevelsup及所属查询解析并检查定义，保留共享根及原求值边界。右源集合或LIMIT/OFFSET、可失败计算字段、未被相关键固定的分组、多集合和一般相关/多层形状仍显式拒绝，继续按缺口清单补齐。实际SQL、类型与保存恢复见[交付证据](../work-items/sql-foundations.md)。


**非关联 IN/NOT IN（v15）：** 未被 PG 拉起为 Semi 的单列等号 ANY SubPlan 转为 LeftMarkJoin，公共输出保留左侧前缀并追加可空 BOOLEAN；右侧完整 Broadcast，原生 MARK 保留 true/false/UNKNOWN。NOT 在标记结果上求值，不能用普通 Anti 替代含 NULL 的 NOT IN。空右侧使 IN=false/NOT IN=true，包括左值 NULL；重复右值不放大左袋。SubPlan.paramIds 仅在对应 testexpr 范围映射为右列，普通内部参数仍不能任意准入。当前 IN 操作数限来自一个消费子节点，跨两侧组合表达式及未降低的关联 ANY SubPlan 明确拒绝；不引入一般 Apply 或共享计算。子计划 root 与最外层 root 区分，子查询 LIMIT 不得消费外层排序要求。

3. **类型与函数。** Q58 暴露 DECIMAL(38,2)/(38,3) 比较共同精度39的问题；现按固定 DuckDB comparison binder 保留最大scale并将宽度封顶38，显式有检查CAST，不转DOUBLE、不改来源类型，真实极值装不下仍报错。普通UNION要求精确共同表示的拒绝边界不变。 固定 TPC-DS 来源列只含 BIGINT/VARCHAR/INTEGER/DATE 和 DECIMAL(5,2)/(7,2)/(15,2)，现有 source mapping 全部接受；原始来源类型不能为绕过门禁变成 DOUBLE/TEXT。现有 SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP、ROUND/ABS/COALESCE/CASE、文本拼接/截取等应先跨组合验证。首门禁没有普通函数/类型错误并不证明被遮住的表达式已支持。PG_CATALOG 绑定函数经明确白名单翻译为自有语义，通用 UDF 的注册、版本、任务分发与失败隔离是另一契约；当前原始 99 条没有用户自定义函数需求，不以实现任意 UDF loader 为该组验收条件。

<a id="udf-contract-next"></a>
### UDF 对照与最小迁移契约

函数的类型与局部计算默认以[固定DuckDB基准](../design/README.md#type-computation-contract)为准，注册、分析期展开、分布式求值约束和恢复机制继续对照固定Spark迁移。以下是内置函数之后的渐进路径，均为设计：安全SQL表达式UDF → 静态注册原生C++标量UDF → 有明确状态的UDAF；动态库及其他语言后置，不预先冻结插件ABI。当前安全SQL表达式路径已有实现，实际边界见[内联契约](#sql-expression-udf)；原生UDF/UDAF仍为设计。

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的依据：

- [FunctionRegistry.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/FunctionRegistry.scala)：函数名到表达式 builder 的注册/解析，参数数量及类型分析在执行前完成。
- [SQLFunctionExpression.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/SQLFunctionExpression.scala)、[EliminateSQLFunctionNode.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/EliminateSQLFunctionNode.scala)：SQL 函数是分析期包装和展开，不是执行期再提交 SQL；包装保留到分析/ACL 完成，之后执行其 child 表达式。确定性同时取决于声明与子表达式。
- [ScalaUDF.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/ScalaUDF.scala)：返回类型、nullable、输入编码/primitive NULL 行为、deterministic 和 stateful 是不同契约；不能把所有 UDF 当成同一种 strict/pure 标量。

对应 cspark 的第一条独立路径为 SQL 表达式函数：PG 继续拥有命名空间、函数注册、解析、类型和权限检查；核对 PG 已完成的安全 inline 后，adapter 仅接收现有白名单表达式树，C++ 仍独立规划与执行。不得因为函数语言为 SQL 就允许任意残留 FuncExpr、非确定性体、表访问/子查询或递归依赖；这些须由后续具体契约覆盖。需检查 PG 展开是否保留参数求值次数、严格 NULL 条件、输出 typmod 和权限，不以单个算术函数可运行宣称一般 SQL UDF 完成。若 PG 拒绝安全内联，优先明确报告拒绝原因；不得将函数正文重新生成 SQL 交给 Worker。

原生 C++ UDF 对照 Spark 原生语言 UDF 的表达式与注册机制迁移，不能直接序列化函数指针。最小可评审接口应包含稳定函数名/实现版本摘要、精确参数与结果类型、逐参数 NULL 接收策略、结果 nullable、deterministic/stateful、错误及取消行为。计划只携带解析后的身份与类型；Worker 执行前核对注册表和实现摘要，未知/不匹配拒绝；恢复重放也必须固定同一实现。每 Task 的有状态实例不得跨 Task 共享。第一批可研究静态链接注册表，动态库分发、环境管理、隔离和 Python 执行分别核对 Spark 源码后再定，不偷偷添加旁路调度或更换执行内核。

原生C++标量UDF优先通过固定DuckDB向量函数接口执行，可同时承接逐值便利包装与高级批量回调；批量入口不保证函数内部采用批量算法或SIMD，不按输入行数自动切换成另一套执行器。具体机制及边界见[源码梳理](../work-items/duckdb-type-compute-source-review.md)。公共签名和NULL/错误策略须与实际注册一致；回调是Worker本地实现，不进入wire。定义/版本的持久权威及PG名称/ACL映射须先明确，替换或撤权必须使缓存计划失效或在执行前拒绝；已经固定的持久执行计划不得静默切换实现。状态、外部副作用与非确定性是不同属性：有副作用函数首批不准入，非确定性函数不得被复制/常量折叠；重试可能再次调用，不能承诺外部exactly-once。长回调须合作处理中断和取消，未发布输出沿Attempt围栏丢弃；Task状态隔离并在取消/失败后析构。

UDAF除签名外还需initialize/update/combine/finalize及析构、稳定状态编码、空输入/全NULL、DISTINCT/FILTER和可合并性；DuckDB的进程内combine不替代跨Task状态协议。master只对已证明可合并状态使用partial/merge，否则完整组执行或拒绝不支持的模式；实现摘要、状态版本和恢复必须一起核对。

验收至少覆盖命名空间/权限、同名重载/替换及撤权、参数数量/类型、NULL 与 nullable 违约、确定性与求值次数、嵌套调用、取消与资源释放、错误发生在发布前、未知 Worker 实现、UDAF分组合并及持久计划重放。原始SQL UDF在PG inline前拒绝的基线见[记录](../work-items/architecture-evolution.md#sql-udf-admission)；现已接下述受控内联，原生注册器、分发/隔离/Python仍未实现。

### 聚合 FILTER 的兼容转换

FILTER 是聚合局部条件，不能变成输入关系 WHERE，否则会删除结果分组并影响同节点的其他聚合。固定 Spark 的 RewriteDistinctAggregates 保留不同聚合域及其条件；cspark 本批针对现有忽略 NULL 的单参数聚合，将 `F(x) FILTER (WHERE p)` 转为 `F(CASE WHEN p THEN x ELSE typed NULL END)`，`COUNT(*)` 转为 `COUNT(CASE WHEN p THEN 1 ELSE NULL END)`。这是 adapter 到既有 C++ 表达式的兼容降低，不宣称已移植 Spark 原生 AggregateExpression.filter 或 Expand 改写。Worker 执行原生 CASE，false/UNKNOWN 分支不计算 x；普通聚合的 partial/merge、DISTINCT 完整组与现有类型规则保持不变。过滤条件必须进入状态身份，不能把参数相同而 FILTER 不同的聚合合并。

无新增公共节点、wire 字段或协议版本；已有协议能完整表达降低后的 CASE。BOOL 条件、类型化 NULL、空输入/空组、不同 FILTER/DISTINCT 域、HAVING/GroupingSets 与被过滤掉的错误参数必须验证。窗口FILTER的当前接入见[下节](#window-filter-case)；ORDER BY聚合及非确定性UDF不由普通FILTER降低自动开放，多参数沿各自已登记契约。

<a id="window-filter-case"></a>


### 窗口聚合 FILTER 的兼容转换

已有忽略NULL的窗口聚合沿类型化CASE接入PG FILTER：`F(x) FILTER(WHERE p) OVER w`降低为同一w内的`F(CASE WHEN p THEN x ELSE typed NULL END)`，COUNT(*)以INTEGER 1为受保护参数。每个多参数输入分别受同一确定性谓词保护；PG REGR_COUNT在保护后的参数对外保留v61守卫，不能借普通COUNT的NULL短路丢掉原参数错误。谓词进入表达式/状态身份，不得把FILTER推成关系WHERE或改变分区、peer、帧和EXCLUDE的成员域。

固定PG17.4 nodeWindowAgg.c::advance_windowaggregate先求FILTER，false/NULL时不求参数；当前既有白名单没有volatile/副作用谓词。可失败谓词或参数沿已有原始帧选行→表达式回调→原生聚合的路径执行，空帧不求谓词，恒NULL参数也不能消掉可失败谓词。安全表达式仍可沿原生窗口；按需LIMIT只继承已证明的既有消费形状，不据此开放一般有限消费者。此为PG兼容增量，区别于固定Spark对窗口FILTER的准入限制；没有新执行系统、wire字段或版本，窗口DISTINCT仍未开放。转换后类型变化仍按实际参数重新绑定聚合重载，保留原PG函数权限；验证见[SQL基础能力C13](../work-items/sql-foundations.md#window-filter-c13)。

### ROWS 显式边界 v19

沿已有 WindowRows 增加可选 rows_frame：边界为 UNBOUNDED PRECEDING、带非负偏移 PRECEDING、CURRENT ROW、带非负偏移 FOLLOWING、UNBOUNDED FOLLOWING，值为固定 BIGINT。PG 仍负责语法、类型与作用域；adapter 在绑定后解析常量或外部整数参数为 owned 边界，负数/NULL 在派发前报错。C++ 保留帧语义与字段身份，master 沿 GatherWindowAggregate 保证完整输入，Worker 将边界与偏移绑定为原生 BoundWindowExpression，仍与 v18 排名共用主窗口。无第二套计划或调度。

依据固定 Spark windowExpressions.scala 的 RowFrame/SpecifiedWindowFrame 与 DuckDB v1.4.3 的 WindowBoundariesState：ROWS 是行位置，不是 peer 范围；边界随当前行移动且裁到分区，帧可为空。PG 同类边界逆向偏移（如1 PRECEDING到2 PRECEDING）允许空帧，本批保留该语义；不套用 Spark 更严格的常量边界排序拒绝规则。偏移范围沿 PG BIGINT，而非 Spark ROWS 的 Integer 范围；差异明确记录，不改来源类型或原SQL。

固定 DuckDB [window_boundaries_state.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/window/window_boundaries_state.cpp) 的 FOLLOWING start 在 signed addition 溢出时回到 partition_begin，不能把极大正偏移直接绑定后宣称结果正确。对于正 FOLLOWING start，Worker 先用任务内原生全输入 COUNT 得到 N，偏移归一为 min(offset,N)；超出 N 的偏移仍在所有分区之外，且限制 N≤INT64_MAX/2 后，所有索引加法均在有符号范围。若实际输入超过该检查范围明确报错。私有 COUNT 不进入 public schema/协议，不成为共享 Dataset、缓存或物化 CTE。主窗口继续统一排序及计算所有公开结果，最后投影剔除私有列。极值用语义已知的空帧结果验收，不把同版 DuckDB 的错误结果当 oracle。

无偏移旧窗口保持原编码；v19 新边界仅准入 WindowRows。GROUPS/EXCLUDE由v48沿此契约补齐；聚合RANGE值偏移见v55–v65范围，窗口FILTER按需求域准入，窗口DISTINCT和动态逐行帧边界仍未开放；纯排名与 LAG/LEAD 按各自帧无关契约转换。固定表达式只有经 PG 规划折叠为整数才进入本契约，不执行未知 UDF 或在 Worker 重发 SQL。

<a id="frame-values-v49"></a>


### FIRST_VALUE / LAST_VALUE / NTH_VALUE（v49描述，v51按需求值）

三个函数保留输入公共类型并返回nullable结果，RESPECT NULLS；在当前帧完成EXCLUDE后分别选择首、尾和从1计数的第N行，空帧/越界为typed NULL。NTH索引为当前行INTEGER表达式：NULL返回NULL，非正数显式报错，即使该行帧为空也不得改成NULL；零行输入不触发索引错误。与固定DuckDB对非正索引返回NULL的行为有差异，Worker注入有检查的索引表达式；错误目前仍经既有远端执行错误通道返回，不宣称已映射PG的22016 SQLSTATE。

v49追加window_values向量（kind、value、可选index），输出位于聚合、排名、LAG/LEAD之后；类型推导、字段身份、计划校验、AQE精确比较、master新造片段版本及恢复同步。PG只导出受控内置函数描述，派生参数改型后更新多态结果；Worker复用聚合的同一帧配置并直接绑定原生FIRST/LAST/NTH，非SQL回退。当前整分区、移动ROWS、无偏移RANGE、GROUPS与EXCLUDE沿v19/v48，其他同spec函数保持自身帧语义。

同序、无分区的有限消费者会在完整原生帧选择后、可失败value投影前应用OFFSET+LIMIT前缀，FIRST/LAST及安全固定NTH索引不再计算未请求行的value。动态/可能失败的NTH索引在当前请求行的投影中求值；原生窗口只提供帧内原始行，NULL/越界不求value，非正索引在空帧中也错误，然后才对被选帧行求value。固定安全索引保留原生取值路径；分区/Filter有限消费者仍需独立需求域。

v51在相同描述/字节布局上允许已有受控表达式的可失败value/index，v49–50仍拒绝。Worker在同一Window按原帧、EXCLUDE、当前行NTH索引选择value引用的原始字段和独立存在标记，结果投影仅在存在目标行时计算value；目标NULL与无目标不混淆。NTH索引在当前行计算，即使帧为空也检查非正值，NULL索引不访问value；零输入不计算索引。私有选择字段在投影剔除，聚合/排名/LAG及原公开列序保持；完整分区与恢复契约不变。19种公共类型保持原契约，不开放volatile/UDF或IGNORE NULLS；NTILE另沿[v54](#ntile-v54)，整数/DECIMAL RANGE偏移沿[v55](#exact-range-v55)。SQL与恢复证据见[持续交付](../work-items/sql-foundations.md)。

<a id="groups-exclusion-v48"></a>


### GROUPS 与 EXCLUDE（LocalPlan v48）

GROUPS沿已有WindowRows的显式边界增加peer-group单位标记：偏移按完整排序元组等价类计数，CURRENT ROW包含当前peer组，端点裁到完整分区，允许合法空帧。固定非负BIGINT常量/外部参数沿ROWS准入，NULL/负数在派发前报错；不能剥去未经证明的窄转换。EXCLUDE显式区分NO OTHERS、CURRENT ROW、GROUP和TIES，分别保持原帧、去当前行、去当前peer组、去当前peer但保留当前行（仅当它原在帧内）；适用于现有整分区、ROWS、无偏移RANGE及GROUPS聚合。

Worker绑定DuckDB1.4.3的GROUPS边界及exclude_clause，同spec排名/LAG仍忽略帧并保留自身完整分区语义。master沿窗口Hash/Gather保证完整peer域，不新增调度权威。正FOLLOWING起点继续沿既有私有COUNT作有界归一；该计数不受EXCLUDE影响。v48在rows_frame后携带单位并增加window_exclusion段，v1–47布局保持；校验、master新造片段版本、AQE严格比较和持久恢复均覆盖单位与排除模式。FIRST/LAST/NTH沿v49复用此帧契约；整数/DECIMAL RANGE偏移沿[v55](#exact-range-v55)，FLOAT/DOUBLE偏移沿[v56](#floating-range-v56)，DATE/TIMESTAMP的INTERVAL偏移沿[v59](#calendar-range-v59)接入，TIME偏移沿[v60](#time-range-v60)接入，TIMESTAMPTZ及消费者需求域继续补齐；窗口DISTINCT/FILTER仍拒绝。实际证据见[持续交付](../work-items/sql-foundations.md)。

<a id="empty-window-frame"></a>


### 空帧与排除前行域

ROWS、GROUPS和RANGE的空帧必须先于EXCLUDE决定；EXCLUDE只能删除原帧内的行，不能在交叉端点间重新引入行。固定DuckDB1.4.3的COUNT快速路径对交叉端点可能返回负差，EvaluateSubFrames的TIES中间区间还可能反转该空区间，产生正COUNT和错误取值。Worker以相同边界、排序和分区的任务私有NO OTHERS计数证明排除前空域；该计数不使用公开value参数，零/负端点差为空。公开COUNT返回BIGINT 0，SUM/MIN/MAX及FIRST/LAST/NTH返回各自类型NULL，而不是只把负COUNT截成零。

RANGE的NULL排序键仍按完整NULL peers决定真实帧，正基数不会被误判为空；CURRENT ROW/GROUP/TIES按原域删除。帧取值的存在标记与原字段选择同样受空域约束，可失败value不会被原生错误选行提前触发；NTH索引保持当前行检查。排名、LAG/LEAD、NTILE保持自身完整分区语义，不受此空帧掩码影响。任务私有计数与选择表达式在公开投影剔除，公开Schema、字段身份、LocalPlan布局/版本及master分布不变；保存的既有帧恢复时绑定同一修正。独立行集oracle、跨chunk和空帧共享图恢复见[持续证据](../work-items/sql-foundations.md)。

<a id="window-aggregate-arguments"></a>


### 窗口聚合参数的选中行求值

固定PG17.4 `nodeWindowAgg.c::eval_windowaggregates`先用`row_is_in_frame`判断成员及排除，再由`advance_windowaggregate`计算该行聚合参数。空帧或未进入任何所需帧的行不能提前触发MOD、CAST、SUBSTRING等错误；已经选中的行仍应报错，PG REGR_COUNT通过[v61参数对守卫](#regr-count)先求两个参数，再判断NULL；普通多参数COUNT保持其既有契约，不把REGR_COUNT的要求推广成所有COUNT的新规则。

Worker对可失败参数收集其引用的原始字段，绑定任务私有原生LIST(STRUCT)窗口，复用已有分区、顺序、帧、EXCLUDE和排除前空域。公开投影按选中帧行分批运行已有原生表达式，再用同一个已绑定的DuckDB聚合函数初始化、更新、完成并销毁状态；可变宽结果在状态释放前复制。非失败参数保持原生窗口路径，结果类型、字段身份和NULL/空集初值不变。公开计划仍携带原表达式，没有新公共LIST/STRUCT类型、SQL重生成、PG业务执行或另一套规划/聚合权威；帧收集本身不新增LocalPlan布局或版本，REGR_COUNT守卫沿v61单独准入，保存图恢复时重新绑定相同实现。

简单、无分区且排序匹配的有限消费者只在完整窗口输入之后限制投影求值前缀；它不能把输入截成LIMIT行而缩短帧。不同排序仍需要全部结果；Filter或分区后的可失败聚合参数有限消费者尚未证明，前端明确拒绝，日历RANGE的既有有限消费者门禁保持。完整输入的分区窗口不受此限制。窗口DISTINCT/FILTER仍沿既有门禁，条件子查询、嵌套消费者及聚合状态自身溢出的需求域不因本修正完成。

此路径以正确性为本批目标，原始帧列表和逐帧状态会随所需帧大小增长；未验证大分区容量或性能，也未宣称新增spill保证。实际PG对照、6000行跨chunk、完整分区单输出和停PG恢复证据见[持续交付](../work-items/sql-foundations.md)。

<a id="multi-count-v31"></a>
### 多参数COUNT v31（当前实现，完整组执行）

前文multi-argument-count-contract的前端/参数向量缺口已在本切片贯通；固定Spark Count.scala的任意参数NULL不计数、完整元组DISTINCT和非NULL BIGINT零结果规则保持。仍未迁移RewriteDistinctAggregates的Expand/多阶段去重优化，沿现有完整组Hash/Gather维护每个独立聚合域，不相加分区ndv。

LocalAggregate追加arguments向量，与旧optional argument互斥；非空仅准Count、长度2—10000、LocalPlan≥31，逐参数验证自有类型/引用。2—10000是C++ wire边界，PG入口仍受固定PG的FUNC_MAX_ARGS等前端限制。v31每个aggregate的旧argument段之后追加arguments计数及表达式；v1—v30不读写新段。未知版本/越界/单元素向量/双重参数载荷/其他聚合或窗口携带向量均拒绝。BoundPlan仍v4，Dataset/RDD及持久计划沿嵌套LocalPlan保留v31；优化器裁剪必须保留所有参数引用。v31初次交付时普通/去重均完整组，避免在旧单值AggregateSpec转换中丢参数；后续普通Count已在master降低为标量CASE后复用partial/merge，见multi-count-partial-merge，DISTINCT仍保持完整组。

固定DuckDB1.4.3源码src/function/scalar/struct/struct_pack.cpp的RowFun/StructPackBind<false>保留每参数类型并构造任务内元组；Catalog绑定沿已有RunFunctionInTransaction。Worker以原生row函数绑定仅任务内的异型元组，任意参数NULL时将整个元组置NULL，再绑定原生count/COUNT DISTINCT。该私有中间值不进入公共Schema或新STRUCT来源类型；非空tuple和单个ROW参数不混淆。各聚合有独立NULL/去重域，不能先全局过滤输入而误伤COUNT(*)或其他SUM/域。空组输出、全NULL、重复和已有来源精度规则保持。

新managed frontend的builtin_compatibility_revision=2在bootstrap注册pg_catalog.count("any",VARIADIC "any")，两个及以上实参才使用该重载；原count("any")与count()星号签名保留。仅用于PG绑定/编译，transition函数cspark_count_transition若被PG Executor调用即拒绝，业务数据仍由C++/DuckDB执行；不是SQL UDF或旁路聚合器。核心PG17.4 Portal ABI2/补丁未变，需新frontend目录；旧目录不自动升级。原聚合EXECUTE权限在ABI2原始OID元数据保留，撤权须同时拦截普通及已准备调用。

PG DISTINCT规划可能先投影参数，故在normalize_numeric的多参数Count分支将FILTER提前降低为逐参数typed CASE并移除外层FILTER，防止被排除的有错误参数在PG生成的输入Project中提前求值。谓词及参数仍受现有无volatile/副作用白名单约束；没有下推成全输入过滤，组域和其他聚合保持。C++ adapter也保留直接描述符FILTER的CASE降低。原始函数ACL在转换前捕获不丢失。

验证覆盖协议拒绝/旧版、Worker跨chunk异型NULL/重复、完整组分布规划与引用裁剪、真实双Worker的普通/去重及多域组合、准备参数、OID20、撤权缓存、PG Executor拒绝及错误零交付。窗口多参数Count、general STRUCT/ARRAY、普通参数向量partial/merge、Expand分布去重和物理多机仍未据此开放或验证。

<a id="aggregate-input-evaluation"></a>


### 聚合参数与PG预排序边界

普通多参数COUNT的NULL保护及各聚合的FILTER必须先于被保护参数求值，再进入各自DISTINCT/计数域；添加另一个聚合、ROLLUP、JOIN或SQL排序/截断不能使PG的物理预投影扩大该域。固定PG17.4 `planner.c::adjust_group_pathkeys_for_groupagg`在开启`enable_presorted_aggregate`时，会为DISTINCT聚合选择输入排序，可能在Sort/Scan投影中提前求参数。C++ adapter沿Plan取得这些输入槽后无法将其与SQL语义投影混同；C++ master/Worker已经拥有完整DISTINCT与参数求值契约，不依赖PG的aggpresorted属性。

业务初始PG规划在调用既有planner的限定范围内关闭预排序聚合，成功或异常均通过PG_FINALLY恢复原布尔值；会话配置及PG本地非业务规划保持原值。PG继续解析绑定、权限、初始规划，C++继续选择聚合分布及节点内算法。SQL显式ORDER BY、其后LIMIT/OFFSET以及用户MATERIALIZED CTE的计算/验收边界照常保留，不能为避免错误删除它们。此处是求值正确性修正，不是新的性能优化或第二套规划。

新编译的公开图不再携带这项无权威的PG提前投影；既有Schema、字段身份、LocalPlan/BoundPlan字节布局和版本不变。旧保存图按已有自有图含义执行，不能猜测并删除其中的可失败投影；若原SQL受旧PG预排序影响，应重新编译，不能声称旧图自动恢复已丢失的投影来源。PG REGR_COUNT仍使用[v61严格参数对守卫](#regr-count)，不因COUNT的NULL保护而吞错。组合、会话状态恢复及停PG保存图恢复见[持续交付](../work-items/sql-foundations.md)。

<a id="window-multi-count-v32"></a>

<a id="sql-capabilities-current-validation"></a>
### SQL能力当前实现与最终验证边界

当前公共计划支持BoundPlan v4/v5、LocalPlan最高v67及Portal ABI2。具体能力、限制与对应固定源码见[能力矩阵](../development/capabilities.md)，当前验收口径见[开发进展](../development/README.md)。验收记录只证明对应制品与范围，不把跨版本累计正确性外推为最新制品整批无退化、默认时限全部通过或全部Spark兼容。

<a id="quantified-comparisons-v47"></a>


### 单列比较 ANY / ALL（LocalPlan v47）

非关联 RHS 与量化比较左值的外层引用分别判断：仅左值来自外层不构成关联，不进入通用参数域去关联。保留固定 PG 的 SEMI/去重后 INNER 计划或 SubPlan→nullable Mark 交接，master/Worker 沿现有关系路径实现；真正引用外层的 RHS 仍走原受控关联转换。过滤、投影、OR/NOT、NULL/空集/重复行的消费语义保持，不能把 nullable IN/NOT IN 一律改为普通 SEMI/ANTI。见[固定源码与回归](../work-items/tpcds-small-audit-20261028.md#in-subquery-fix)。

不相关单列ANY支持=、<>、<、<=、>、>=，ALL按NOT ANY(比较的否定)降低为既有nullable BOOLEAN Mark结果后取NOT。空右侧ANY为false、ALL为true，包括NULL左值；非空全UNKNOWN结果为NULL，true/false的存在性与NOT保持SQL三值逻辑。右侧重复不增加左侧结果次数；master继续保证Mark消费完整右侧域，不以匹配键Hash丢失其他NULL/空集信息。

PG的ALL SubPlan保留原身份与参数，adapter仅对受控内置比较复制否定算子描述，不更改PG缓存计划；折叠的UNKNOWN表达式恢复为typed NULL比较。Worker对已证明左右参数分别属于各自输入的单一比较直接构造原生LogicalComparisonJoin MARK，避免通用Join构造把单侧UNKNOWN下推为任意条件Join；其他已有形状仍沿原绑定/校验。v47仅扩展既有Mark比较准入，旧布局保持，旧版本仍拒绝非等值比较。一般关联Apply、多列量化比较及超出已有表达式能力的形状不由此开放。验证见[持续交付](../work-items/sql-foundations.md)。

<a id="fractional-ranking-v46"></a>


### PERCENT_RANK / CUME_DIST（LocalPlan v46）

沿现有排名节点增加两个kind，返回非空DOUBLE；PERCENT_RANK为(rank−1)/(分区行数−1)，单行分区为0；CUME_DIST为当前peer末行位置/分区行数。无排序时全分区同peer，分别为0和1。排序方向、NULL顺序、多键及完整分区域沿原契约；与聚合/LAG同spec时复用同一原生Window。排名结果与frame无关，不借此放开聚合帧。

PG17.4 windowfuncs.c与固定DuckDB1.4.3 window_rank_function.cpp的分区/peer定义一致。Worker直接绑定WINDOW_PERCENT_RANK/WINDOW_CUME_DIST，master仍负责Hash/Gather完整分区。v46复用v45字节布局，旧kind数值及v1–45含义保留；独立及混合排名均校验最低版本和DOUBLE非空Schema，master新建片段不得降级。无新的调度、结果或状态权威。实际验证见[交付证据](../work-items/sql-foundations.md)。

<a id="lag-lead-v40"></a>
<a id="lag-lead-v45"></a>



### LAG / LEAD（v45描述，v50按需求值）

既有 window 节点以有类型参数向量保存方向、value、INTEGER offset 和同共同类型 default；输出跟在聚合、排名之后，默认值只替换不存在的目标行，目标 NULL 和 NULL offset 均保留 NULL。分区域由 master 沿既有窗口 Hash/Gather 契约保证，Worker 原生绑定，同 spec 所有输出共享同一行顺序。offset 行访问与帧内聚合范围分开，但 PG frame offset 的独立 NULL/负值检查须保留。

固定PG按需计算参数而DuckDB原生窗口提前计算。v45–49继续只允许安全参数；v50在原window_offsets描述上开放已有表达式范围内的可失败参数。同序、无分区的有限消费者会在完整定位窗口之后、可失败value/default投影之前截取OFFSET+LIMIT前缀，避免未请求行提前错误；相反排序或输出依赖排序保持完整需求。可失败offset由原生完整分区的原始字段LIST与行号定位，在当前请求行先求offset；NULL直接NULL，越界只求当前行default，否则只求目标行value。目标位置以私有宽整数计算，避免符号反转溢出；已有不可失败offset路径保持。原始输入纯Filter的同序无分区有限需求已接，见本文Filter契约；输出依赖/可失败Filter及分区有限消费者掩码仍需后续实现。offset属于当前行；NULL offset直接NULL。Worker对可失败value/default先在同一个原生Window内移动value引用的原始字段及独立存在标记，再以typed CASE保护：越界只计算当前行default，存在目标只在该目标字段上计算value，不把目标NULL误作越界。私有原始字段/标记在最终投影剔除，聚合、排名、其他取值函数与原公开Schema保持；完整分区、OutputTracker与Attempt不变。offset沿当前行求值，既有非volatile/受控函数准入不变，未开放任意UDF。

v50保留v49字节布局，校验器及master新造片段保留最低版本；旧版本不得接受新求值语义。固定DOUBLE零除/CAST舍入规则不因lazy扩展改变；SQLSTATE仍沿既有错误通道，不承诺全部PG错误码。来源历史见[LAG/LEAD](../work-items/lag-lead.md)，当前SQL/Worker/恢复证据见[持续交付](../work-items/sql-foundations.md)。


<a id="cte-two-step-authorized"></a>

<a id="cte-materialized-sql"></a>
#### 第二步SQL贯通：保留的CTE定义与独立引用

PG保留显式MATERIALIZED的不可变、无副作用、非递归SELECT；这是PG前端的保留控制，不宣称Spark采用同一语法。默认不可变多引用与NOT MATERIALIZED仍沿第一步安全内联，符合已采用的Spark InlineCTE方向，不将所有默认多引用强制物化。volatile、一般STABLE、修改/递归/锁行及非可内联SQL/非SQL UDF仍拒绝；不借此改变既有表达式白名单或释放一般关联Apply。该切片不是Spark任意公共子计划canonicalize/ReuseExchangeAndSubquery的完整实现；自动公共子计划复用及成本选择仍待扩展。

单引用CTE的简单投影若含子链接，在添加内部消费守卫之前按列位置展开到消费者，保留原CASE、COALESCE和布尔短路域，避免签名函数的人工VOLATILE标记把它变成新的求值屏障。该展开限单一直接来源、无分组/窗口/排序/截断/集合与安全屏障的投影，范围表索引、子链接层级、别名及权限记录一起调整，不按显示名或SQL文本替换。显式MATERIALIZED不展开，仍按其生产域检查错误；多引用与其他复杂形状不套用这条规则。

QueryScope新增词法父作用域与CTE定义集合，按ctelevelsup和名称绑定定义，按列位置而非显示名追踪输出。转换按CTE体与派生输入优先，再更新CTE/RTE列OID/typmod/collation和外层Var；聚合/除法变为自有DOUBLE或固定DECIMAL时，缓存Describe仍与公共Schema一致。共享作用域只在PG当前转换中存在，真实来源在每个验证上下文中去重编号；标量子查询验证暂用自己的编号后恢复父上下文，防多来源CTE编号串位。作用域深度/数量及PG栈检查保留；原函数ACL身份在任何内联/数值重写前保存，表/函数权限在规划及Portal适配重检，缓存不能绕过撤权。

固定PG17.4源码`optimizer/plan/subselect.c:SS_process_ctes`的CTE_SUBLINK使用特殊setParam作生产者间通信，不能当普通标量结果。converter跳过该特殊InitPlan值路径，只用CteScan.ctePlanId索引自有PlannedStmt子计划并有循环/范围围栏；一个生产者仅转换一次。每个CteScan按生产者可见输出位置生成自己的Project/谓词，C++适配器将SHARED_ROOT私有标记变为BoundPlan v5共享根元数据，不把PG指针/OID/slot/cteParam送入公共图。PG Sort/Hash/Material选择仍不决定分布式实现；master沿既有根标记和Dataset/RDD选择中立物化与分支布局，Worker不感知CTE。无需修改PG Portal ABI2核心补丁或Task/ExecutionPlan版本，模块/master仍需匹配v5能力。

显式物化根保留完整表达式求值域，外层空过滤不能隐藏根内错误；未使用定义不进入执行图，不执行它。非空/NULL/重复/空输出、层级与同名遮蔽、DECIMAL与AVG类型、窗口/ROLLUP、标量基数、参数及权限必须由真实SQL验证。保存PG产生的公共计划可重放同一共享生产者；Coordinator崩溃后只依赖保存执行DAG，不重新调用PG或恢复PG内部参数。恒假无来源Result由v35 Empty契约承接，非空literal/VALUES沿[v52](#literal-relation-v52)；SQL正确性与默认期限通过分别记入验收记录。


<a id="literal-relation-v52"></a>


### 有类型常量关系（LocalPlan v52）

v52的Values（枚举末尾追加33）是零输入、有非空Schema的关系叶；v57的完整输入扩展见[后续契约](#input-values-v57)。expressions按行优先排列，列宽取Schema宽度，表达式数须为非零整行且不超过10000。每个表达式只可使用已有无输入表达式契约，类型与对应列精确相同，nullable不能超过公开列声明；它不引用来源字段。零行仍使用Empty，两者不能互相替代。v52沿既有字节布局，由kind区分行优先含义；v1–51拒绝新kind，不把多行表达式解释为投影。

master沿既有零输入Dataset/RDD/Stage路径安排一个完整逻辑分区；当另一个算子消费该全局叶时保留既有发布边界，不向多个消费者分区克隆常量袋。Worker直接构造固定DuckDB1.4.3的LogicalExpressionGet(types, rows)，以LogicalDummyScan提供原生表达式计算上下文；没有扫描假来源、业务SQL生成或新的调度权威。公开输出、Attempt/OutputTracker与原DAG恢复保持已有契约。

PG已接ValuesScan与非空Result：VALUES先按完整列和共享converter求公共类型/精度，再更新Vars与Describe；无约束NUMERIC NULL不作为精度约束。ValuesScan在PG清理RTE类型列表后使用保留Var的类型签名，未使用列从完整行集推导，不能按首行定型。非空Result使用单行Values种子，再执行原qual/one-time qual和结果投影，false/NULL不计算被挡住的输出。纯VALUES关系查询进入C++ Portal路径；系统表加VALUES的元数据查询保留本地兼容路由，既有受控函数、权限和会话边界保持。独立、派生、JOIN、非递归CTE、集合及窗口已有SQL与停PG恢复证据；安全的内部子查询单元格已沿[v57](#input-values-v57)接入；可失败生产者/单元格、LATERAL及未开放日期转换仍是明确缺口，见[持续补齐](../development/sql-foundations.md)与[交付记录](../work-items/sql-foundations.md)。

<a id="empty-relation-v35"></a>


### 有类型的空关系（LocalPlan v35）

固定Spark4.0.1 [LocalRelation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/LocalRelation.scala)保留已解析的输出属性和空data；[PropagateEmptyRelation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/PropagateEmptyRelation.scala)明确区分空输入分组聚合与全局聚合。cspark本步迁移的是有Schema、恒零行、无来源依赖的关系契约，不声称已迁移全部空关系传播规则、消除所有空任务或支持一般常量/VALUES关系。

LocalPlan v35在枚举末尾追加Empty（29）：无子节点、输入端口、谓词、输出表达式或聚合状态，仅携带非空Schema，结果恒零行。叶节点按一个完整逻辑分区规划；关系降低沿既有DatasetOperator/RDDOperator，不构造假来源TableDefinition。StagePlanner在另一个算子消费该零输入叶时先发布其结果，使Join保留真实类型化读端口及完整输入域，不能把Global叶克隆到多个消费者分区。第一版可产生一个空Task/中间文件，不把这当作已实现Spark的零任务优化；后续可独立做有证明的空分支消除。

公共BoundPlan v4/v5图在内嵌v35时允许零来源，仍由同一LocalPlan校验器保证所有叶和端口合法、可达；旧局部版本拒绝零端口/新kind。类型化Task仅在v35且片段无输入端口时可无输入文件，legacy继续拒绝；Task/ExecutionPlan外壳格式不变，接收端通过嵌套LocalPlan版本拒绝不支持的制品。无来源Gateway跳过空read_context请求（该协议仍要求正来源数），正常Submit仍验证principal；PG原分析/规划/Portal表与函数权限准入保留，不能因空结果绕过撤权。

PG的WHERE false/NULL等可能成为无来源Result，且全空UNION的targetlist可保留指向已裁剪RTE_SUBQUERY的Var。只有可证明resconstantqual含布尔false/NULL的无来源Result接Empty：这些Var只保留原OID/typmod类型签名，不求不存在的值；非空无来源Result沿v52单行种子与受保护投影接入。常量NULL比较的ANY若RHS是可证明空Result（可穿过不增加行或求值的Material包装），结果false、NOT IN结果true；不是一般非等号/关联SubPlan准入。其他输出仍走现有表达式白名单、类型/字段与转换规则。

Worker直接构造固定DuckDB1.4.3的LogicalEmptyResult(return_types,column_bindings)，不生成SQL、不扫描借来的表或制造一行NULL。完整聚合在空关系上保留COUNT=0/SUM=NULL的一行，普通分组无组，ROLLUP的空分组仍沿GroupingSets契约产生总计。保存的零输入执行DAG、选中Attempt、输出摘要和原重试预算沿现有恢复链路；无外部来源的检查点无需PG重编译。原始Q4/Q11/Q74的门禁与超时变化、NULL/重复/连接/集合/精度及恢复证据以[实际验收](../work-items/architecture-evolution.md#empty-relation-v35)为准。


空关系传播优化与有类型Empty叶是不同能力；前者不由v35自动开放。不能因原始case超时修改SQL、来源类型、比较标准或既定角色职责。当前范围和证据索引见[开发状态](../development/README.md)。


<a id="text-repeat-v36"></a>

<a id="regr-count"></a>
### REGR_COUNT：PG参数对守卫（LocalPlan v61）

固定Spark4.0.1 [linearRegression.scala::RegrCount](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/linearRegression.scala)以RuntimeReplaceableAggregate替换为Count(left,right)。PG17.4 `pg_proc.dat`则绑定regr_count(float8,float8)→int8，`pg_aggregate.dat`以int8inc_float8_float8/int8pl及初值0实现；`execExpr.c::ExecBuildAggTrans`先求参数，再检查严格转移函数的NULL输入，窗口同样在帧成员判定后求两个参数。PG参数一边为NULL不能屏蔽另一边的表达式错误；FILTER不选中的行仍不求参数。不能仅用普通多参数COUNT的NULL短路别名代替这一求值要求。

adapter保留原DOUBLE绑定与函数OID权限，并将拥有描述降低为Count(guard(x,y),COALESCE(x,0::DOUBLE),COALESCE(y,0::DOUBLE))。私有Scalar `__cspark_regr_pair`最低v61，精确两个DOUBLE输入，返回nullable BIGINT：两参数都非NULL为1，否则NULL。Worker以SPECIAL_HANDLING的原生函数先计算全部参数，再判NULL；保守NULL性及错误标记保持求值边界。后两项填充仅作用于已被guard排除的NULL pair，合法pair仍是原值，所以三元组与原非NULL二元组具有同一DISTINCT等价关系；同时避免COUNT的NULL-OR归约因常量NULL把guard整个消掉。没有将来源类型转换为文本，也未开放公共STRUCT/LIST或用户UDF。

普通计数沿既有partial/merge，DISTINCT保持完整组；窗口复用完整/累计/移动帧与同spec排名，空帧0，窗口DISTINCT仍拒绝，FILTER按窗口需求域契约准入。等值关联全局聚合保留无匹配默认0、完整空输入0及原EXECUTE权限。普通多参数COUNT的partial和窗口NULL短路保留；其DISTINCT完整域同样先遵守NULL/FILTER保护，PG预排序投影的修正见[聚合输入边界](#aggregate-input-evaluation)。非相关、关联、FILTER和共享CTE均不新增规划/调度权威。

v61复用已有Scalar及calendar_offset字节布局；公共校验拒绝v60及以下携带新守卫，master凡携带该表达式的新片段自动提升版本，保存及恢复保留表达式。v1–60旧COUNT描述不被猜测重解释：早期REGR_COUNT已降成无身份的Count，无法从旧wire可靠区分普通COUNT；若需要本修正的PG参数错误语义，应由PG重新编译原查询为v61，不能声称旧wire自动恢复丢失的函数身份。BoundPlan/Task/ExecutionPlan/Portal版本不变，未验证混合部署。

独立PG17.4 oracle对DISTINCT/FILTER关闭`enable_presorted_aggregate`，因为其默认预排序会在FILTER之前投影错误参数；两种真实计划与结果均保留证据。这不修改业务PG配置，也不让PG物理投影决定C++逻辑求值边界。实际运行、NULL/错误与旧COUNT兼容、保存图恢复证据见[持续交付](../work-items/sql-foundations.md)。


<a id="regression-means-v37"></a>

<a id="shuffle-distribution-completion"></a>
### 按完整等价域分发与末端范围排序（当前实现，LocalPlan v38/v39）

master 为有分区键的已有窗口、具有等值键的内/外/Semi/Anti Join、集合运算及分组集合选择可证明的 Hash 域。私有 Project 准备计算键，组合键使用固定 DuckDB hash 的精确 DECIMAL(20,0) 值；原始分组/分区键和完整 Join 谓词始终保留，hash 冲突不能代替语义比较。安全计算 Join 键沿已有规则扩至外连接/Semi/Anti；整个谓词的可失败求值门禁不撤回。Mark 仍要求全局右侧空/NULL 域，非等值外连接仍需要完整匹配域，不无条件改为 Hash。

窗口同一逻辑分区必须完整落在一个 Task，之后由 DuckDB 排序和计算原 frame；没有 PARTITION BY 时仍 Gather。集合运算按完整行等价类双侧 Hash 后计算重复次数。GroupingSets 对每个显式 set 分支：非空组按实际分组键 Hash，可合并空总计沿原 partial/merge，再袋 Union 保留重复集合与 GROUPING 位语义；未迁移 Expand。普通多键 partial/merge、完整组 DISTINCT/统计沿组合键分发；完整组和统计状态能否合并是另一项契约，不能因增加 Shuffle 就把状态按标量相加。超过固定私有列/图预算保留完整域回退。

末端 Sort（可后接仅 Project/Filter）可选择 Range Exchange。源前缀经现有中立共享 Stage 固定一次，MIN/MAX partial/merge 提供全部生产者共用的 leading-key 界，内部 RangeBucket 将行单调映射到整数桶；NULL 进入相应端点，同一 leading key 不分裂。每桶按完整 SortOrder 原生排序，结果 Task 按范围编号交付；CLI 对已有有序文件保序拼接，PG 按有序分区消费。此插值实现没有 Spark RangePartitioner 的采样/分位点/倾斜能力，不证明负载均衡。有限 Sort→Limit 保留 LocalTopK；内部排序、共享排序、全局 Limit 或证明不足不因此获得一般范围/顺序满足能力。

LocalPlan v38 增加内部 PartitionHash Scalar，v39 增加 RangeBucket 与 PartitionSort。Task v5 / ExecutionPlan v12 增加 Range 布局及有界直接桶号路由，旧版本原布局读取保留；BoundPlan v4/v5、Result v2/v3、Remote v7 与 Portal ABI2/兼容 revision2 不变。Worker 通告/准入统一 Task 5。Range 的键/方向/NULL、桶完整覆盖、Task 范围顺序与规范片段在持久图重验，未经证明的 AQE 合并/倾斜改写继续拒绝。没有第二套执行或恢复权威。

固定 DuckDB 1.4.3 的等值加残余 Semi/Anti 误判重复行已有 SQL 与 Worker 独立反例；Anti 在 native 绑定用左外连接存在标记保留原袋，Semi 用 task-local 行身份及实际 Inner 匹配保留原袋，纯等值和原非等值分支保留。该实现修正不改变 Anti 的公共关系语义或 wire kind。完整源码对应、反例、验证与限制见[交付记录](../work-items/shuffle-distribution.md)。

<a id="temporal-casts-v53"></a>


### 无时区日期转换（LocalPlan v53）

DATE→TIMESTAMP补零时刻，TIMESTAMP→DATE取历法日期，保留微秒输入、NULL与原生有限范围检查；无时区转换不读取会话TimeZone。公共Cast复用既有节点和v49布局，v53门禁及master新建片段版本提升保持保存/恢复合同。Worker直接使用固定DuckDB1.4.3原生有类型CAST；不将日期或时间戳经浮点数中转。DATE/TIMESTAMP共同类型为TIMESTAMP，用于VALUES、条件表达式及集合分支；PG绑定与权限保留，前端仅增加固定pg_catalog timestamp(date)/date(timestamp)重载。

值域仍按[类型合同](../design/types.md)区分来源与PG字面量/参数：PG DATE有限ISO 1—9999入口不因此扩大，超出原生TIMESTAMP范围的来源日期明确报错。DATE/TIMESTAMPTZ、TIME及命名时区转换不在本切片；不能据此宣称完整PG时间函数兼容。测试与实际制品见[持续交付](../work-items/sql-foundations.md)。

<a id="ntile-v54"></a>


### NTILE（LocalPlan v54）

固定PG17.4 `windowfuncs.c::window_ntile`的初始化域不能替换为DuckDB原生NTILE逐行桶数：分区当前行参数为NULL时输出NULL并保持未初始化，首次非NULL INTEGER桶数必须大于0，初始化后忽略后续行参数。分桶边界仍按完整分区行数计算，前缀NULL行不从总数扣除；前面的较大桶按余数优先，桶数大于行数时每个被分配的行占一桶。返回INTEGER nullable，零输入不检查参数，帧与EXCLUDE不改变NTILE结果；与敏感函数同spec时那些函数仍使用各自帧。

v54在既有window_values描述追加Ntile=3，value是INTEGER桶表达式、无index，不增加wire字段，v53及更早明确拒绝。PG仅转换受控内置重载，数字归一后保持INTEGER参数；master保留原窗口完整域、输出字段身份及新版本。Worker用原生窗口收集参数引用的原始字段和同序ROW_NUMBER，私有类型化回调在当前行之前的原始行上按需计算，至首个非NULL为止；不计算后续参数，不把任务私有LIST/STRUCT暴露到公共Schema，也不把函数正文或业务SQL交给执行器。受控表达式仍不可带易变/UDF副作用，求值中合作检查取消；输出发布与Attempt保持原机制。

有限LIMIT在同任务、仅Project/匹配的无分区Window排序链上可把请求行数（含OFFSET）限制放在私有桶结果投影之前，分区输入与总数仍完整；不将该截断穿过Filter、分区窗口、不匹配的Sort或物化边界。可失败/未证明安全的动态桶参数遇到Filter或分区窗口之后的有限LIMIT，adapter当前明确报0A000，待补完整消费者需求域；已知正整数字面量或NULL参数可沿普通路径执行。外部排序若需要完整结果，窗口参数错误仍在LIMIT前发生。一般条件子图及更多消费者求值域继续沿当前任务审计，不能把本切片当作所有关系组合的完成证明。实际参数、NULL/空集、peer、混合帧、跨chunk及持久恢复证据见[交付记录](../work-items/sql-foundations.md)。

<a id="exact-range-v55"></a>


### RANGE数值偏移与一般非偏移边界（LocalPlan v55）

LocalRangeFrame保存start/end及可选有类型常量偏移，与ROWS/GROUPS互斥；v55增加独立range_frame段，v1–54布局保持，旧接收端拒绝。offset仅用于PRECEDING/FOLLOWING，偏移表达式无输入列引用。PG保留绑定和初始规划，adapter将WindowAgg的RANGE边界转换为自有描述；C++ master保持完整分区、稳定字段和版本，AQE精确比较边界及两个偏移。v55偏移为整数/固定DECIMAL，恰好一个数值排序键；FLOAT/DOUBLE已沿[v56](#floating-range-v56)扩展，DATE/TIMESTAMP的INTERVAL偏移见[v59](#calendar-range-v59)，TIME沿[v60](#time-range-v60)接入，TIMESTAMPTZ继续补齐。没有偏移的CURRENT ROW/UNBOUNDED组合不要求数值键，支持原有多键peer/无ORDER BY语义。

PG `in_range_int8_int8`在base±offset溢出时按真实边界比较，不应转成算术错误。Worker将整数/DECIMAL排序键映射为任务私有HUGEINT（DECIMAL使用原始未缩放整数，UBIGINT显式保留UINT64完整域），在十进制字符串上精确计算边界。超过所有公共数值键的阈值用±10^38哨兵表示；偏移先按排序键的十进制网格作方向一致的ceil/floor，再进行有符号运算，不先截断大偏移，也不经DOUBLE。例：NUMERIC(4,2)键的0.005 FOLLOWING起点需要上取整到下一格，终点需下取整，因此两者相同偏移可形成空帧。升降序比较都沿原生范围二分查找；NULL保持peer边界，非NULL键遇负偏移明确失败，NULL偏移失败，零输入不执行边界比较。

原生Window的RANGE起止和EXCLUDE用于聚合及FIRST/LAST/NTH；排名、LAG/LEAD和NTILE继续自身完整域语义，私有键变换保持排序与peer等价。不存在Worker业务SQL、并行规划器或新公共HUGEINT类型；持久计划只保存自有帧/表达式，Worker恢复时重新绑定任务内实现。取消、Attempt和结果发布仍沿既有路径。范围、独立高精度oracle和保存恢复证据见[交付记录](../work-items/sql-foundations.md)。

<a id="floating-range-v56"></a>


### FLOAT/DOUBLE RANGE偏移（LocalPlan v56）

v56复用v55 LocalRangeFrame字节布局，新增浮点排序键/偏移准入；exact整数/DECIMAL路径仍只接受精确偏移。PG负责绑定和初始规划，master保持窗口完整分区与最低版本，Worker直接绑定原生窗口边界。FLOAT键在任务内精确拓宽成DOUBLE计算边界，公开FLOAT列及结果类型保持；不将精确DECIMAL键改走浮点路径。

固定PG17.4 `float.c::in_range_float8_float8/in_range_float4_float8`在非NULL键比较时拒绝负/NaN偏移，NaN键按高于普通数值排序且彼此为peer；有限加减溢出允许产生有符号无穷。base与offset同时无穷且相消时，PG对所有非NaN候选返回true，因此lower边界取负无穷、upper边界取正无穷；NaN候选仍按其排序位置判断。Worker私有类型化回调实现这些规则，不使用会提前拒绝溢出的普通算术函数。零输入或NULL键不发生in_range比较；NULL偏移按既有帧入口失败。

固定DuckDB1.4.3的offset FOLLOWING起点/PRECEDING终点二分范围会以当前行截断相等peers；当零偏移、浮点舍入、NaN或无穷使计算边界等于当前键时，这会漏行。当前Worker把该边界标记为原生peer起止，获得完整peer组；修正同时覆盖v55精确键零偏移，EXCLUDE仍在原帧上应用。不匹配消费者求值域的其他边界仍按本任务继续审计。独立PG pairwise oracle、跨chunk及保存恢复证据见[交付记录](../work-items/sql-foundations.md)。

<a id="calendar-range-v59"></a>


### 日期时间RANGE偏移（LocalPlan v59）

LocalRangeFrame在v59增加互斥的start_calendar/end_calendar：有符号int32月份、天数及int64微秒，另有-1/0/+1无穷标记；无穷时有限分量为零。仅接一个DATE或无时区TIMESTAMP排序键、INTERVAL字面量或外部参数，不增加公共INTERVAL列类型、Parquet存储或普通INTERVAL结果表达式。PG保留解析、函数权限、初始计划和每次Portal参数绑定；缓存验证不保留参数值，类型化月份不能折算成固定秒数。DATE字面量仍沿原有公元1–9999准入，时间计算沿既有PG/DuckDB有限范围检查；不宣称两引擎所有有限时间互相可表示。

Worker按固定PG17.4 timestamp.c的月份（月底夹取）→天→微秒顺序计算，逐步检查范围；间隔非负按PG的30天月比较规则，以宽整数作符号判断。非NULL键遇负偏移报错，NULL键保持peer；远端负偏移/越界沿既有XX000，NULL偏移22004，不宣称补齐PG远端SQLSTATE映射。正无穷及与无穷base相消沿PG in_range支持函数处理。DATE在任务内提升到TIMESTAMP，公开字段仍为DATE。TIME沿[v60](#time-range-v60)接入，TIMESTAMPTZ纯微秒沿[v62](#instant-range-v62)接入，带月/日及复杂偏移表达式尚未接通，不把Worker本地时区当作PG会话时区。

混合分量的非负间隔可能让实际边界跨向PRECEDING/FOLLOWING另一侧，且月底微秒可使连续排序行的原始边界回退。PG17.4 nodeWindowAgg.c的frame head/tail始终向前，并在每行更新辅助指针；因此先用原生前缀MAX（升序）或MIN（降序）保留该可观察边界，再用有条件保护的原生RANGE方向组合选择正确结果。相等边界仍使用完整peer模式，EXCLUDE由原生窗口作用于真实帧。DuckDB1.4.3交叉端点及EXCLUDE TIES的空域问题沿[排除前空帧契约](#empty-window-frame)统一修正；COUNT 0与其他聚合/取值NULL不能被未选窗口变体覆盖。

FIRST/LAST/NTH可失败value继续只在实际选中的帧行求值；任务私有取值映射能携带方向选择表达式，不能误取某个未选窗口变体的列。排名、LAG/LEAD仍按完整排序分区。有限LIMIT消费者可能提前计算尚未请求的日历边界，当前明确拒绝该未证明安全的形状（包括重建排序属性），继续按需求域补齐；条件EXISTS也不能把可失败日历子图当作安全生产者。共享CTE、master完整分区、AQE严格比较、版本提升及保存恢复沿原有权威；不新增SQL执行旁路、规划器或调度器。布局见[任务协议](protocols/task.md#localplan-v59-日历range偏移)，实际证据见[本任务](../work-items/sql-foundations.md)。

<a id="time-range-v60"></a>


### TIME的RANGE偏移（LocalPlan v60）

v60沿v59的calendar_offset布局准入一个TIME排序键及INTERVAL偏移，不新增公共类型、外层协议或时区状态。固定PG17.4 date.c::in_range_time_interval只使用offset的time分量，月份/天数即使为负也忽略；负微秒（含负无穷）在非NULL键比较时报错。`1 day`与`24 hours`因此可能有不同帧结果，不能先将月/日折成秒，也不能按整体interval符号拒绝一个有效TIME偏移。NULL键仍按peers处理，零输入不执行边界比较，NULL偏移沿既有22004，远端偏移错误沿XX000。

TIME键与边界在任务内映射为精确HUGEINT微秒；原0和24:00保持不同，公开字段仍为TIME。加减不按午夜回绕；超大或正无穷偏移按PG相应比较覆盖真实TIME域，不触发无意义的int64加法溢出或经过DOUBLE。PG正无穷interval的time分量为INT64_MAX，该映射用于帧比较，未开放普通TIME±INTERVAL表达式。原生窗口继续保留升降序、NULL位置、完整peers及EXCLUDE，帧取值/忽略帧函数沿原契约；v59前缀游标与C8排除前空域证明复用，所有私有宽整数在公开投影剔除。

字面量和外部参数仍由PG解析，Portal按当前分量绑定；普通INTERVAL结果列仍拒绝。master片段保留最低60，v59及以前不得携带TIME日历偏移；v1–v59字节与含义保持，匹配二进制部署要求不变。有限消费者仍沿现有未证明需求域门禁，TIMESTAMPTZ时区规则与复杂偏移继续推进；不是全部时间RANGE或普通时间函数族完成声明。独立PG oracle、6000行与停PG恢复见[本批证据](../work-items/sql-foundations.md)。

<a id="instant-range-v62"></a>


### TIMESTAMPTZ纯微秒RANGE（LocalPlan v62）

v62复用v59的calendar_offset布局，仅准入TIMESTAMPTZ排序键且月份/天数均为0的INTERVAL偏移，含正无穷；保留微秒精度、NULL/无穷、方向/peer/EXCLUDE及既有排名取值与FILTER组合。固定PG17.4 timestamp.c::timestamptz_pl_interval_internal对month/day作会话时区的本地日历转换，而time分量直接加到TimestampTz时间点；in_range_timestamptz_interval保留正无穷相消比较和负偏移错误。此路径不需要把PG会话时区传给Worker。

Worker通过任务私有函数从TIMESTAMPTZ取出时间点微秒，映射为内部TIMESTAMP边界键；不能使用TIMESTAMPTZ→TIMESTAMP CAST，因为该CAST会使用Worker时区，可能把夏令时回拨的两个不同时间点合并。公开字段、类型、结果输出与顺序身份保持，复用既有calendar边界/游标与排除前空域；不新增普通时区转换或时间函数族。master新片段保留最低62，v61及以前拒绝此形状，v1–61旧字节/含义不变，外层协议版本不变。

月或日非0即明确拒绝，包括总时长符号折算为零的混合分量；不能把`1 day`改写为`24 hours`。独立PG在America/New_York夏令时切换下已证明两者帧不同，后续须保留自有PG会话TimeZone和固定时区规则/恢复上下文，再补日历路径；Worker本地配置不能成为该权威。复杂偏移、有限消费者仍沿现有门禁，证据见[本批交付](../work-items/sql-foundations.md#instant-range-c14)。

<a id="integer-series-v63"></a>


### 整数generate_series关系（LocalPlan v63）

PG拥有generate_series的INTEGER/BIGINT重载、参数类型和原函数EXECUTE权限；adapter仅接单个FROM FunctionScan，参数为字面量/外部整数参数及无损扩宽，H5另接无行引用的CASE/COALESCE与NULL判断，H6接整数/BOOLEAN比较及AND/OR/NOT的三值条件，H7接简单CASE及BOOLEAN测试，H8接整数GREATEST/LEAST及NULLIF；绑定后由C++转换层按条件折成Integer/Null，不调用PG表达式求值器，公共v63仍只保存字面值。v63新增零输入IntegerSeries节点：三个同类型Integer/Null表达式依次为start/end/step，未显式step时为1；Schema第一列是INTEGER或BIGINT NOT NULL，可选第二列为BIGINT NOT NULL ordinality。端点包含，步长支持正负，方向相反或任一参数NULL输出零行；NULL保护零步长，非NULL零步长在实际请求输入时错误。PG原参数类型不会因一般算术归一改变，公共图不含PG对象或函数OID。

固定PG17.4 int.c/int8.c的generate_series_step_*在首调用检查零步长，整数加法溢出表示终止；FunctionScan与ProjectSet是不同语义入口。固定DuckDB1.4.3 range.cpp使用hugeint边界的原生table-in/table-out核，Worker绑定LogicalGet与一个三列原生单行输入，复用其局部状态/执行；参数不交给会提前除零的绑定期基数估计。INTEGER结果按已验证的输入域转换，WITH ORDINALITY沿固定bind_table_function.cpp的无排序ROW_NUMBER绑定；生成器保留一条逻辑分区，不引入Source假表、PG业务Executor或业务SQL重生成。

固定原生核会将current_idx转换到有符号int64，因此当前完整行域不得超过INT64_MAX；校验用无溢出的无符号距离/步长商证明，不截断。零步长保持为可失败节点，安全的非零/NULL参数才进入既有子查询需求域；H9仅将无FROM/原rtable/CTE、无聚合/窗口/子链接且唯一生成器为整数目标SRF时改为既有FunctionScan；H10允许其余输出为已证明纯、无行引用的常量/参数控制表达式。WHERE仅无条件或常量；原函数权限和输出名称/ORDER/LIMIT保留。H12保留PG推迟SRF的DISTINCT ON边界：生成器无sortgroupref时，在原种子子查询先DISTINCT ON，再于外层展开；原LIMIT/OFFSET留在展开之后，原权限/排序元数据留在其所属查询。生成值参与排序/去重键时仍先展开再去重。H11另接纯输入关系上的单目标行独立生成器，以既有cross product展开；步长须默认或固定非零/NULL，输入/过滤/伴随列均须纯，防止空输入下提前建立生成器暴露错误。H13允许通过词法纯度证明的非递归CTE输入；DISTINCT ON种子包装时CTE列表只保留在种子所属查询，递归/写入CTE仍拒绝。H14将已证明纯的普通聚合/GROUP BY/HAVING留在种子查询，序列只展开聚合结果行；全局空聚合一行与显式分组空输入零行保持区别，普通DISTINCT仍在展开之后。H15保留ROLLUP/CUBE/GROUPING SETS的原聚合与GROUPING标记在种子内，外层不重复执行汇总集合；序列Schema推导必须恢复模式，不能污染后续表达式绑定。相关LATERAL、其余目标SRF、多函数ROWS FROM的zip/NULL补齐、算术/其他复杂参数与其他返回类型不由此开放。无mapped来源的generate_series/unnest也进入业务准入，不让未支持的类型或形状转回PG执行。

master在创建Stage/Task依赖前强制降低LIMIT 0为同Schema Empty，删除仅被该需求引用的节点/来源/共享根；其他真实消费者仍保留原共享生产者。此规则独立于可选优化器开关，原BoundPlan不被修改，PG绑定/权限检查仍执行；不能先物化输入再在结果阶段丢掉全部行。新节点复用v62字节布局的expressions/Schema，旧接收端拒绝v63及未知节点，外层协议和19种类型不变；当前零步长仍沿远端XX000，不声称PG22023映射完成。实际证据与剩余范围见[H2交付](../work-items/sql-foundations.md#integer-series-h2)。

<a id="input-values-v57"></a>


### VALUES参数输入与行展开（LocalPlan v57）

v57复用v52行优先expressions布局，将Values输入数从0扩到0或1；旧版本继续只允许零输入。无输入仍是自有常量关系；有输入时，对每个输入行执行全部行模板，输入M行、模板N行输出M×N行，空输入输出零行。表达式只可引用直接输入的稳定字段，按输出列校验类型/nullable和完整行预算。master沿既有完整输入/Gather与Single输出，不推断保留输入Hash键；没有新增规划器、调度、Source或结果权威。

Worker对零输入继续绑定原生LogicalExpressionGet；有输入时以原生输入与私有模板索引作CrossProduct，再用类型化平衡CASE选择单元格，保留输入行数和重复次数。固定DuckDB1.4.3的foldable ExpressionGet会忽略其child基数，因而不能把常量模板直接挂在输入后。模板索引和CASE只在任务内生成，公开计划保持紧凑；PG plan-handle 512KiB、BoundPlan 4MiB、LocalPlan 8MiB及10000单元格等校验不变，未通过放宽预算接入。

PG ValuesScan中的PARAM_EXEC保留所属Plan，adapter复用既有ScalarSubquery/EXISTS/Mark生产者，以真实单行Values种子连接参数，再由有输入Values直接引用。前端证明输入至多一行、标量检查不会因多行失败，并只接现有受控表达式/Count/Min/Max等可证明不会抛SQL表达式错误的子图；单元格的转换和表达式也需安全。原始函数/关系权限及Portal启动重检保持，字段类型从实际生产者推导，未使用列也不能靠不完整NUMERIC typmod猜测。允许的查询可组合外层过滤、LIMIT、JOIN、CTE、集合与窗口；v58已沿下述契约接多行标量的按需基数检查；可能溢出的聚合、其他可失败单元格及未证明的子图仍明确0A000，待实现完整延迟需求域，不能视为所有VALUES子查询完成。PG LATERAL准入不因此开放。实际SQL/类型/权限、跨chunk和保存恢复证据见[交付记录](../work-items/sql-foundations.md)。

纯等值相关的非聚合标量沿相同v58值/计数保护：RHS按相关键保留MIN(value)（BOOLEAN用BOOL_OR）和COUNT(*)，LEFT JOIN缺组计数补0，结果消费时验证0/1/多行；MIN不是多行合法化。PG签名函数`pg_catalog.cspark_scalar_value(anyelement,bigint)`只承载转换表达式，业务执行在C++，PG实现明确拒绝。仅纯RHS/纯键且支持MIN或BOOLEAN的类型准入；普通外层分组后位置须证明每个相关引用字段固定，并将值/计数分别保存为组内常量，基数守卫置于外层聚合之后；ROLLUP/GROUPING SETS的外层直接字段键沿GROUPING补NULL值/零计数，右侧可为已证明纯表达式；外层纯计算键只有原字段NULL能逐层传播时才沿此缺组规则，GROUPING参数保留实际分组字段。外层COALESCE/CASE等非NULL传播键、非等值、可失败RHS及有限消费者需求仍须独立证明。新frontend部署安装该签名，旧部署不得静默回退PG执行。

相关非聚合标量的DISTINCT保留去重后的基数：非NULL部分用COUNT(DISTINCT value)，另由COUNT(*)>COUNT(value)判断是否存在NULL行。只有NULL时基数1；NULL与任意非NULL值并存时基数至少2，守卫必须报多行错误。候选MIN/BOOL_OR仍只在最终基数为1时有效，不能用普通COUNT忽略NULL而批准混合结果。DISTINCT ON在全部去重键与唯一可见输出表达式结构相同时复用该行集：选择首行不会改变输出值。键与输出不同的纯等值相关形状则保留原查询作为选行关系，在DISTINCT ON/ORDER BY前缀追加局部相关键；复用既有ROW_NUMBER首行选择后，外层包装再沿原标量候选/COUNT守卫。COUNT计算选行后的结果组，多个组即使值相同或全NULL仍报多行；缺组返回NULL。原类型、隐藏排序列、RTE/函数权限与CTE所属域保留，祖先CTE引用随包装增加层级。IN/ANY/ALL也复用同一选行关系后才构造三值Mark；不得像普通DISTINCT那样直接删除DISTINCT ON，因为未选中的值和NULL不能参与量化结果。无法证明选行关系的相关形状保留拒绝，不退回删除选行的转换。每对相关键须类型一致或可无损统一：SMALLINT/INTEGER/BIGINT向较宽整数提升，整数与NUMERIC统一为NUMERIC，不经过浮点。纯度检查仅额外接收已证明在目标范围内的固定内置整数常量窄化，不将变量窄化或越界常量视为安全。整数字段或外部整数参数转NUMERIC(p,s)时，整数位p-s覆盖完整有符号值域（INT16/INT32/INT64分别至少5/10/19位）也可证明总性；仅接整数叶值，不跳过其下可失败表达式，不开放未证明的窄精度或舍入转换。显式GROUP BY中的局部相关键也追加到原分组维度；每个固定相关域内这些键是常量，保留原COUNT/MIN/MAX、HAVING及DISTINCT ON排序选择。没有结果组的域仍为零行，不改写为全局聚合的空输入一行。其余类型组合、全局无分组聚合/分组集/窗口/子链接、LIMIT/OFFSET及可失败值/排序表达式仍需各自证明。

<a id="deferred-scalar-v58"></a>


### 标量子查询的按需基数检查（LocalPlan v58）

公共受控表达式`__cspark_scalar_value(value T, rows BIGINT NOT NULL)`返回nullable T：零行返回有类型NULL，一行保留值及NULL，多行抛标量基数错误，负行数拒绝；v57及以前拒绝该表达式。它是可失败表达式，继续接受既有检查物化边界，不能将错误节点当作安全表达式或取消中间检查。Worker绑定原生typed callback，CASE/COALESCE保留分支短路；当前远端错误仍映射XX000，不宣称PG 21000映射。

RHS不含可失败表达式且无法证明至多一行时，adapter用既有Limit 2与全局MIN/COUNT收集有类型值和0/1/2行数，再在实际引用处放入上述表达式；既适用于VALUES，也适用于普通SELECT、CASE/COALESCE、WHERE、聚合/HAVING、窗口及关系组合。两行时MIN值不对外使用，一行NULL不可丢；纯JOIN、DISTINCT、集合、分组及HAVING沿既有关系语义。这是延迟基数检查，不是延迟整个RHS。 固定 DuckDB 2.0.0 的 AVG(DECIMAL(p,s)) 在 5<=p<=18 时使用 HUGEINT 累加：UINT64_MAX 个绝对值小于 10^18 的原始整数之和仍小于 2^127，因此该聚合本身可证明不溢出；参数表达式及上游关系仍须分别通过安全检查。该子集允许 CASE/COALESCE 条件标量和安全 VALUES 参数消费，空/全 NULL 仍返回 NULL，结果为既有 DOUBLE；DISTINCT/FILTER 不绕过参数检查。p<=4 的 INT64 累加及 p>=19 的 HUGEINT 输入未获得该证明，继续保守拒绝条件消费。详见[Q9 修复证据](../work-items/tpcds-small-audit-20261028.md#q9-fix)。条件位置的可失败RHS明确拒绝；可能溢出的NUMERIC缩窄和文本到时间戳检查转换均不能仅凭当前数据猜测安全。多消费者复用收集结果，各实际引用保留自己的守卫。

正数有限LIMIT在独占Project链下将VALUES模板数截到OFFSET+LIMIT；经过Sort时必须保留全部模板，先检查和排序全部输入，再取所需窗口，不能把语法上的VALUES前缀当作排序结果前缀。零LIMIT在同一独占Project/Sort链下给VALUES的参数输入增加既有恒假Filter，使其输出零行、单元格不求值；模板和纯参数收集关系仍有完整类型及可达性校验，不以假NULL结果替代错误。OFFSET跳过的前缀仍求值；不通过共享根推动裁剪。经过Filter或其他未证明消费者的有限LIMIT继续明确0A000，等待完整需求域。MATERIALIZED共享根保持完整生产者求值契约，外层LIMIT不能隐藏其中的错误。计划描述、字段类型和收集关系整体进入现有保存恢复，不依赖PG存活。

普通SELECT的正数有限LIMIT仅沿独占Project链，在最深的基数守卫投影下增加OFFSET+LIMIT的全局前缀；保留原外层OFFSET，跳过行仍求值。排序所需完整投影域仍可报错，不能越过共享根；PG已将基数守卫Result投影推迟到排序之后时，adapter必须先恢复该排序边界，C++可在其上、守卫投影下取全局前缀。若PG把内部守卫投影保留在排序前，仅当Project独占、无谓词，排序键可按字段身份重映射且不依赖守卫，其他表达式除内部检查外都不会失败时，才交换Sort/Project并在投影前取排序前缀；否则保留完整域，不把一般可失败投影改成延迟。有限Filter谓词中的守卫、Filter输入中的未物化守卫投影明确拒绝，等待消费者行掩码；纯Filter之后的独占投影可截前缀。无新wire字段，现有v58表达式、最高v67布局和保存恢复沿原契约。

<a id="sql-expression-udf"></a>


### 安全 SQL 表达式 UDF 的 PG 绑定与 C++ 执行

PG17.4补丁导出`external_inline_sql_function`（独立API版本1），复用原inline_function的SQL语言、单个无表SELECT、非SECURITY DEFINER、非集合/record、无proconfig、STRICT/参数次数、EXECUTE等检查，另要求IMMUTABLE。该入口只省去替换后的eval_const_expressions，不执行函数正文或对正文作常量求值；普通PG规划入口仍保留原简化行为。需要全新PG安装与frontend部署，旧安装保留，Portal ABI2和C++ wire版本不变。

adapter在自有类型转换前递归展开用户函数，保留原调用与展开体函数权限，深度64并拒绝递归；展开后必须符合原有表达式白名单。独立用户函数SELECT进入业务准入，不能落回PG本地计算。PG仍拥有函数命名/绑定/声明和权限，C++拥有展开后类型语义、关系规划及业务求值。PG Query缓存依赖提取及最终PlannedStmt都登记消失的函数身份，替换后重新编译，Portal启动继续原权限重检；保存公共计划仅包含展开后的表达式，不带PG函数指针或正文SQL。

参数进入内联前先复用PG expand_function_arguments恢复命名顺序、补默认表达式并重查所需CAST，默认表达式中的函数同样先收集ACL/依赖再递归展开。已验证少量主路径、默认/反序命名/混合调用/嵌套默认表达式、缓存内层替换与撤权、易变拒绝；复杂/重复/未用实参的完整错误求值域、类型重载组合或持久重放仍未证明。PG拒绝安全内联的形状保持明确拒绝，原生/其他语言UDF仍无注册和实现版本权威。详见[交付证据](../work-items/sql-foundations.md#sql-udf-h3)。

<a id="calendar-expression-v64"></a>


### 日历 RANGE 偏移的延迟算术（LocalPlan v64）

LocalCalendarOffset在既有四分量之后增加自有算术树：Literal/NULL/Add/Subtract/Negate/Scale/Divide。非叶不能带字面量状态，最多二个孩子，Scale/Divide恰有一个DOUBLE有类型因子且不能引用输入字段，深度小于64。它仍是帧元数据，不新增公共INTERVAL行/Parquet类型。v64在旧calendar_offset段之后追加两端calendar_expression树，旧v1–v63布局不变；低版本不能携带非字面量状态，master新片段传播64。

PG只绑定常量/外部参数叶和固定内置INTERVAL运算身份，不在Portal执行算术。Worker绑定实际可达窗口任务时求值，再使用既有日历边界核；NULL在初始化时报错，四分量有检查加减/取负，倍率按固定PG17.4的月→日→微秒余数级联、rint微秒与无穷规则。因子表达式沿既有原生有类型计算。master在Stage建立前的零LIMIT裁剪保留零需求；普通及空输入仍初始化，不能用空输入隐藏除零。TIMESTAMPTZ树的所有叶仍要求月/日为零，不借Worker时区实现日历。

本批实际验证五种基本算术的COUNT/FIRST/LAST结果、普通/空输入除零与LIMIT0、真实运行片段v64；更多极值/非有限/NULL、全部类型组合、一般有限消费者及持久重放未做完整验证。LAG/LEAD/NTILE忽略帧的复杂偏移已沿下述v65初始化标记接入；一般有限消费者继续补齐。远端NULL/算术错误目前XX000，未声称PG22004/22012映射一致。见[证据](../work-items/sql-foundations.md#calendar-expression-c15)。

<a id="window-initialization-v65"></a>


### 窗口偏移表达式与忽略帧函数（LocalPlan v65）

LocalRowsFrame追加可选start_expression/end_expression，表示在窗口初始化时计算的无输入有类型有符号整数；与对应固定偏移互斥，计算后检查NULL/负数。旧正数字面量仍沿原固定字段；NULL、负数及算术表达式不再在Portal提前报错。master新片段传播65及子表达式最低版本，零LIMIT在任务建立前裁剪。

LocalPlanNode追加frame_initialization_only，只有WindowAggregate、无聚合、仅LAG/LEAD/NTILE（可混合排名）、恰一种帧且v65可用。它保留函数忽略的帧偏移初始化，ROWS/GROUPS随后不参与公共取值；RANGE仍沿固定PG17.4 ExecWindowAgg维护边界游标的实际行为进行逐键检查，不能简单丢掉帧。Worker通过私有结果保护表达式消费已有RANGE边界，不改变LAG/LEAD/NTILE结果。日历运算沿v64，TIMESTAMPTZ仍仅月/日0，正数有限日历消费者门禁保留。

PG仅绑定表达式、原函数权限与初始计划；Worker在窗口任务绑定时先计算，空输入不能隐藏初始化NULL/除零，LIMIT0则没有窗口任务。远端NULL/负数错误目前XX000，不宣称对应PG22004/22013已映射。实际验收只覆盖主路径及所选错误，更多有限消费者、跨Stage错误优先顺序和持久重放仍未完整验证；见[证据](../work-items/sql-foundations.md#window-initialization-c16)。

<a id="comparison-correlated-exists"></a>


### 相关比较 EXISTS 的量化关系降低

对非聚合、非分组的EXISTS，若WHERE包含分别属于内/外作用域的纯表达式比较（<、<=、>、>=、<>以及AND组合中的=），adapter保留本地过滤与关系输入，把相关比较移到外层ANY测试，再以IS TRUE消除UNKNOWN。内字段按身份去重投影，必要时使用原PG比较的commutator保持操作数方向；不是把EXISTS误当可空ANY，也不将NOT EXISTS简单替换为NOT ANY。空RHS、NULL及重复值沿已有Mark完整域语义。

展开后RHS必须通过现有纯度检查；EXISTS不执行的目标列表与无LIMIT排序可丢弃，原函数/关系权限身份仍保留。等值相关聚合路径不改；纯OR条件沿下述布尔分支降低，纯计算式键沿下述扩展接入，分组后SELECT/HAVING、易变或可失败RHS仍未在此路径开放。单比较复用v47，多个AND比较沿下述v66 truth-only Mark；结果和边界见[证据](../work-items/sql-foundations.md#comparison-exists-f10)。

<a id="compound-exists-v66"></a>


### 多比较 EXISTS 的 truth-only Mark（LocalPlan v66）

LeftMarkJoin增加mark_true_only：允许多列RHS以及按左右输入分离的比较AND，输出BOOLEAN NOT NULL，表示是否有同一RHS行令全部比较为TRUE；FALSE/UNKNOWN都不构成匹配。旧nullable Mark仍只允许单列/单比较，保持v15/v47语义。PG只在直接IS TRUE/IS NOT TRUE消费者下选择新模式，禁止把已收窄的标记复用于nullable消费者；这不等于开放一般可空多列IN/ANY输出或公共ROW类型。

PG保留比较方向、列位置及原ACL，多比较内字段投影按身份去重，PARAM_EXEC按subPlan.paramIds位置映射；master仍完整广播右域，新片段保持66。Worker构造原生复合Mark并把NULL归false。固定DuckDB1.4.3 nested_loop_join_mark.cpp会把多个非等值条件逐个写入同一found_match，产生各条件OR式匹配；因此没有等值键时增加任务私有、非NULL的恒1相等键，并以不可折叠回调保留该约束，使原生Hash Mark计算完整AND。它不筛选任何行、不是分布式分区键，也不执行业务SQL或改变公开比较。

本批仅主路径结果、协议往返与版本/Schema/谓词围栏；未做性能、恢复或完整SQL回归。纯OR沿下述既有节点组合实现，不进入复合Mark谓词；纯计算键沿下述扩展接入；可失败计算、分组后/更深相关、可失败RHS及一般可空多列量化仍待补齐。详见[证据与内核反例](../work-items/sql-foundations.md#compound-exists-f11)。

<a id="boolean-correlated-exists"></a>


### 纯相关 EXISTS 的布尔分支

EXISTS(p OR q)按相同RHS关系域分成EXISTS(p) OR EXISTS(q)，相关AND/OR组合以有界分支表达，每个相关分支沿已有比较ANY IS TRUE与truth-only Mark；局部分支可沿既有不相关EXISTS InitPlan。所有分支先通过完整RHS纯度检查，没有LIMIT/分组/聚合等改变存在性语义的结构；不提前执行可失败表达式。原等值/单比较路径优先，局部不相关OR保留在原过滤中，不被新相关分支预算误拒绝。最多64相关分支、深度小于64，并继续受原图预算限制。

构造分支不修改外层关系，任一分支不能转换就保留原门禁，避免半改写；每个EXISTS先把UNKNOWN归false，所以NOT、NULL、空与重复保留存在性语义。PG仍负责绑定，C++仍执行原有关系节点，无新wire/类型，最高66。适配器在收集参数及检查需求域时停止于已经由child字段表示的表达式；聚合结果不能重新连接聚合输入中的子查询，也不能将旧输入槽位解释成新增标记列。实际证据及剩余边界见[交付](../work-items/sql-foundations.md#boolean-exists-f12)。

<a id="pure-expression-correlation"></a>


### 相关比较中的纯表达式键

比较操作数按Var作用域分类：一边只含本层字段或常量，另一边只含直接外层字段，禁止单个操作数混合内外层、聚合/窗口/子查询或更深引用。两边均通过已有总是安全的表达式白名单，当前包含CASE、COALESCE、NULL/布尔判断、比较、无损整数扩宽等；不因当前数据恰好不溢出就批准算术或缩窄CAST。降低时复制外侧表达式并整体降一级Var引用，本地表达式作为RHS输出按结构去重，参数类型/typmod/collation来自实际表达式。纯计算式等值键也可沿ANY IS TRUE，原直接字段等值decorrelation保留。

常量本地操作数仍保留真实RHS行域：没有RHS行时EXISTS必须false，而不能只返回外侧布尔条件。表达式结果沿既有PG转换、owned类型推导、Mark及Worker原生表达式；不新增wire、公共类型或执行分支，最高66。仅所选主路径通过，更多类型/重载、有限需求域与持久重放仍未完整验证；[证据](../work-items/sql-foundations.md#expression-exists-f13)。


## 纯关联量化比较（M2）

单列严格比较的 IN/ANY/ALL 可先降低到现有纯相关 EXISTS 和可空 BOOLEAN CASE：当前关联关系存在比较成立行则 ANY=true；否则只在当前关联关系存在 NULL 操作数时为 UNKNOWN；否则 false。外层操作数 NULL 时需区分关联关系为空（false）和非空（UNKNOWN）。ALL 是比较否定符对应 ANY 的 NOT，空集保持 true。重复右行不放大左行，NOT IN 保留三值逻辑。每个存在性分支都保留原相关过滤，不能用其他关联键的 NULL 改变当前键的结果。

只接受 pg_catalog 严格单列比较及现有纯度证明；不提前计算可失败 RHS。窗口/子链接/有限子查询和未固定组后外层消费未由这次扩展放开；纯全局聚合零/一行与显式分组多行路径见后文。没有新增 Apply、公共版本或执行系统，生成关系继续转换为 owned Mark/聚合/Join。固定验收覆盖等值相关过滤及本地过滤，其他关联条件只有沿已有转换证明才可接入。


## 两层相关标量准备顺序（M3）

词法子查询先于外层相关转换准备；每层 Query 的 hasSubLinks 从当前表达式树刷新，忽略由子关系自行拥有的 RTE/CTE 查询。内层纯相关 MAX/COUNT 完成既有去关联后，外层可使用现有纯关系证明与 MIN(value)+COUNT(*) 标量守卫，保留外层零行NULL和多行错误。不能只删 hasSubLinks 门禁；未转换的内层仍有真实SubLink，一般可失败/多行内层仍受原纯度/volatile门禁约束；直接返回的生成标量守卫可按下节非负基数状态证明提升。

固定验收为两层相关标量、内层聚合的主路径，含空内层、NULL/重复、CTE、有限输出和外层多行错误。任意层数、直接跨越多层相关、一般嵌套可失败生产者未因此证明；它们继续作为已知限制，不借PG执行兜底。


## UUID/bytea 相关标量候选值（M4）

PG17.4的pg_aggregate.dat提供any_value(anyelement)，但无MIN(uuid/bytea)签名。纯等值相关标量使用该多态签名保存合法PG Aggref，owned转换仅在UUID/bytea类型把ANY_VALUE降低为原生MIN候选；MIN是一个非NULL候选值选择，全部NULL仍为NULL。独立COUNT(*)与既有标量守卫决定零/一/多行语义，多行不能因选出候选值被当作成功。分组外层的恒定候选也复用该签名；INTEGER/BOOLEAN继续使用原MIN/BOOL_OR签名。业务聚合与执行均在C++，不调用PG Executor。

类型NULL、无匹配、CTE、DISTINCT及外层GROUP BY已验；bytea使用真实非NULL字节值。没有新增公共协议或放开普通PG MIN(uuid/bytea)绑定，也不宣称所有聚合/类型/嵌套组合均已贯通。


## Filter 后的有限窗口前缀需求

无分区、同窗口顺序的正数有限LIMIT/OFFSET，当Filter只依赖原始输入字段且可证明不会失败时，可以保留原扫描前缀：在完整原生窗口之上，用相同排序的私有COUNT(*) FILTER计数“当前行之前”的匹配数，仅在该数小于OFFSET+LIMIT时保留当前行。故包含最后所需匹配行，包含此前所有被丢弃行；匹配不足时保留全部扫描行。没有缩短窗口分区、帧或目标行可访问范围。

延迟窗口公开投影的每个输出携带该行延迟窗口表达式作为额外求值依赖，私有VOLATILE identity防止原生Filter穿过投影隐藏被扫描行的窗口错误；它不引入业务非确定性。原Filter、排序、OFFSET和LIMIT仍保留。纯谓词的私有计数可以读取完整输入，但不能调用可失败/volatile表达式或依赖窗口输出。原字段Schema与公共LocalPlan版本不变，Worker从自有关系重建该局部形状。

前端沿投影逐层替换字段，证明Filter字段均来自窗口输入，输出顺序直接字段与窗口一致且无分区；Worker再核对绑定后的形状与纯度，不匹配时明确错误，不退回错误的成功路径。现验LAG/LEAD偏移及value/default、FIRST/LAST、动态NTH、NTILE和聚合窗口的此类消费。窗口输出依赖Filter、可失败谓词、不同排序、分区有限需求与复杂多窗口仍未由本批放开。NTILE保留首次非NULL参数初始化，聚合仍只按真实帧求值；完整帧包含的后续行错误不能被外层LIMIT隐藏。


## 分区窗口的有限前缀需求

分区键为直接字段，且显式输出排序为“各分区键ASC NULLS LAST，再接窗口排序键”或没有最外层ORDER BY时，独占的正数有限消费者可延迟窗口结果求值。前端证明分区/排序为对应原始字段、谓词纯度、各中间节点独占和有限边界；没有最外层ORDER BY时，Worker在完整窗口上按PG兼容的分区键ASC NULLS LAST、窗口排序键生成私有求值前缀；其他显式分区方向/NULL排序、共享生产者及复杂排序不由此放开。Worker只在完整窗口之上截取输出前缀；有纯输入Filter时沿同一全局扫描前缀计数，不截短任何分区、帧或NTILE分区总数。

master必须在窗口阶段保持该消费需求：原Hash窗口会在下游全局LIMIT前发布各分区的全部结果，Worker单独挪动LIMIT不足以修复。现对沿独占Project/Filter/Sort通向有限消费者、包含偏移/取值函数或可失败聚合的分区窗口，选择现有GatherWindowAggregate，使完整输入和最终消费者在Single路径内组合。无有限需求和共享生产者仍走原Hash路径，公共关系/协议不变；这是正确性选择，有集中输入资源代价，不声称容量或性能改进。

已验LAG、NTILE、SUM/COUNT、FIRST_VALUE、混合完整分区COUNT、纯Filter/OFFSET、跨分区和双分区键，保留请求行错误。其他顺序/共享需求仍受控，不把本切片称为全部分区窗口消费完成。


省略外层ORDER BY的依据是固定PG17.4 `planner.c::make_pathkeys_for_window`要求PARTITION keys先于ORDER keys，`parse_clause.c`的普通分组SortGroupClause使用默认升序/NULLS LAST。该顺序用于本切片的任务内部求值前缀，不新增公共有序性契约；没有ORDER BY的SQL输出不因此获得通用有序保证。仍保留完整分区、NTILE总行数和聚合帧。显式不兼容输出排序继续受控，不能把它默认为内部顺序。


## 直接嵌套标量的基数状态提升

普通等值相关标量直接返回已转换的内层标量时，可把生成守卫拆成纯候选值和非负BIGINT基数状态。识别pg_catalog.cspark_scalar_value签名及COALESCE(派生关系.__scalar_cardinality,0)形状，并逐层证明COUNT/非负常量/CASE/COALESCE的结果非负；已提升层使用cspark_deferred_error及COALESCE(派生关系.__scalar_error,0)，沿派生字段递归证明状态域为已定义的0—3类别。任意用户调用、负数/未知计数、其他volatile函数不因同名守卫被放开。

外层仍使用MIN候选和独立COUNT；另建立独立__scalar_error列：无错误为0、基数错误为1，最终由v68消费守卫恢复错误。MAX仅在已证明0/1且只有基数一种错误类别的状态域内收集存在性，不按类别编号比较不同错误，也不把错误重新塞入行数。内层基数0显式恢复类型NULL，不能把缺行候选当真实值。错误状态沿已证明的直接返回、searched CASE、COALESCE和布尔短路域提升；未证明的内部表达式不提升，也不提前执行可失败RHS。纯生产者按相同递归规则跨层，未请求外层行和未选外层CASE不检查该守卫，外层自身多行仍报错。

现验普通相关直接嵌套、零/一/多行、NULL、LIMIT、外层CASE及组后消费；内层守卫嵌入一般表达式/谓词及算术失败生产者继续受控，不视为一般Apply或所有嵌套语义完成。本次复用既有LocalPlan v68，不引入PG Executor路径。graph_plan的聚合临时槽位/分组映射由PG查询内存上下文拥有，避免固定大数组随每个计划节点递归压栈；master的同一片段克隆使用显式后序遍历，保留原子节点顺序、重复子边与已翻译共享节点，避免每个局部节点再占一层原生调用栈。不提高PG/线程栈配置或取消原转换/图深度及维度上限。已验2/4/6/8层纯VALUES与六层条件消费，深层成功证据见工作记录，不能外推为任意无限深度。


直接嵌套基数状态可复用组后固定相关键证明：内层状态先在相关生产者按组聚合，外层GROUP BY上的候选及计数仍经既有MIN/BOOL_OR固定值表达和最终守卫；ROLLUP遗漏相关键时沿GROUPING选择NULL候选、零基数，不把实际NULL键的组与汇总行混淆。已验普通GROUP BY、重复外层输入、ROLLUP、HAVING、缺行/NULL及按LIMIT触发内层错误。未固定的相关键、非NULL传播ROLLUP计算键及一般内部表达式不因本批放开。


## 嵌套参数切片的有序错误状态

纯等值相关、外部整数参数和受控总性边界的SliceBounds可拆为候选及错误类别：负OFFSET为2、负LIMIT为3，先检查OFFSET再LIMIT，再保留候选的基数状态。条件表达式仍按实际需求选择首个非0类别。内层无匹配行不隐藏已消费的负边界；外层中间关系为空时没有内层消费，不产生错误。

普通、无阻塞节点的外层标量只请求至多两条生产者结果（固定PG17.4 nodeSubplan.c::ExecScanSubPlan）。既有ROW_NUMBER在相关键域内给纯生产流编号；第一行类别编码1—3、第二行5—7，无错误和后续行编码NULL。MIN选择较早的行位置，同一行已经只有一个错误类别，因此不按错误类别选择优先级。恢复原类别后使用v68消费守卫；如果这两行没有内层错误，外层独立COUNT仍报告自身多行错误。候选计算、按键分区、空关系和祖先CTE所属域保留，不引入新执行系统或公共版本。

中间标量Sort已接受控需求域：adapter保存通过总性与来源检查的原绑定Query快照，在实际PG初始规划时传入同次custom参数或generic空参数，用固定standard_planner判断实际投影/Sort边界。完整Sort前的投影消费全部生产行；排序消除或投影推迟时仅消费有序前两行；PG消去的未选标量分支不消费状态。不能仅凭ORDER BY语法判断，也不能在PREPARE冻结custom/generic选择。各错误类别分别取最早生产行号，再比较行号恢复首错，不按类别MIN/MAX决定优先级。原有纯基数0/1路径保持。

快照只供PG绑定阶段读取，不执行PG业务行；编译私有cspark_sort_demand禁止PUBLIC调用，在owned转换前替换为BIGINT常量，PG节点树和私有函数不进入BoundPlan/Task。临时不可与SQL别名冲突的标签在复制/CTE展开后恢复。恒假空关系保留原Query/RTE及权限检查，只证明没有生产者状态被消费。普通DISTINCT另按实际PG计划检查：HashAggregate，或Unique/有序分组直接消费完整Sort时，去重前必须计算完整输入键；DISTINCT输出上方的完整Sort同样消费完整去重结果及其生产域。错误状态沿完整原生产流编号，各类别最早行号选首错；候选基数单独按去重值计算，并把NULL作为一个真实去重值，不把状态列纳入去重键。所有候选值相同仍可能在第三条原输入报错，不能先去重或只消费两条原输入。

IncrementalSort、无法证明的PARAM_EXEC投影、复制后需求不一致、没有完整阻塞输入的流式DISTINCT/Unique，以及未证明的显式分组、聚合需求、窗口、集合边界继续明确拒绝；流式去重的需求取决于重复行分布，不能复用普通两行前缀。没有扩展到一般可失败RHS或边界。

类型/形状检查先完成子关系，再使用其已确认的输出类型和typmod；不为每个派生Var递归展开整个已检查关系。每个子关系的表达式与权限仍完整校验，表达式/图上限不提高。实际执行继续按计划字段读取，不用类型占位替代业务值。


## 聚合输入内的嵌套标量状态

受控等值相关的全局COUNT/MIN/MAX及固定键分组标量生产者中，可失败聚合可含嵌套标量或参数切片；同一聚合的结构相同引用共享提升状态。多个可失败聚合要求从实际PG初始规划恢复transition身份。先从FILTER提取纯候选与状态，FALSE/NULL不消费参数；FILTER本身失败优先，参数按其原分支顺序取首错。固定PG17.4 execExpr.c::ExecBuildAggTrans在参数前检查FILTER。规划仍保留该聚合时，结果外CASE的运行时未选分支不会取消其输入计算；按行CASE在参数内时继续遵循实际分支。

原始生产流在子链接转换引入连接之前由既有无排序ROW_NUMBER赋予位置，位置作为普通字段穿过生成连接，不能在连接后重新编号。转换后的连接可能改变输出顺序。聚合为各错误类别分别求最早生产位置，再比较位置恢复首错，不能按类别MAX/MIN归并。候选聚合、状态聚合及HAVING候选独立传递；HAVING为假不能隐藏已消费的输入错误。无匹配输入沿原empty_aggregate_value保留COUNT 0、MIN/MAX NULL，错误状态为空则取0。关系、列与函数权限身份留在原输入Query/RTE，仍完整校验。

当前接现有纯度白名单及能保留原始生产位置的全局聚合，并接GROUP BY每个键都被相关等值条件固定的标量聚合。固定键分组在无输入时没有结果组，故COUNT也返回标量NULL，不能套用全局聚合COUNT0；有组时COUNT0与候选NULL仍按原聚合处理。HAVING独立传递，拒绝的组仍不能隐藏其输入错误。未固定的分组键继续明确拒绝，不能把多个组误合成一个候选。多个可失败聚合按二元位置选择首错：先比较原输入行，再在同一行比较PG实际aggtransno。prepagg.c登记兼容输入和共享transition，execExpr.c::ExecBuildAggTrans按transno计算FILTER/参数，不能按SQL显示顺序或错误类别猜测。编译快照保留聚合临时身份，在同次custom参数或generic空参数下调用固定standard_planner；节点文本会丢弃源码位置，因此解码后在原遍历顺序恢复临时身份，规划后读取aggtransno。实际转换Query的源码位置随后恢复，私有cspark_sort_demand元数据在owned转换前消去；不向Worker发送Query、PG指针或规划器对象。未证明消去的身份丢失或复制后transition不一致时明确拒绝。单聚合在不涉及结果侧消去时仍沿既有无顺序冲突路径，不让普通无嵌套聚合新增该元数据依赖。非固定分组/分组集、聚合内ORDER/DISTINCT、非总性候选、当前查询自有CTE及未证明的控制结构仍受控。参数化searched/simple CASE、可消去后续聚合的常量COALESCE及严格NULL表达式，沿同次PG eval_const_expressions和实际初始规划证明需求：只有常量化明确移除该身份，且实际计划找不到其transition或其Aggregate直接输入为恒假/NULL一次性Result门控，才将编译需求标为0；其余查找失败继续拒绝。generic规划未消去的聚合，即使EXECUTE参数让结果CASE选另一分支，仍消费输入并保留错误。原输出与HAVING中的同形聚合须按各自身份判断，不能仅按表达式相同合并消去。已接现有总性白名单内、无行引用/聚合/子计划/易变函数的独立HAVING合取项：按固定PG17.4 planner.c 1009—1067在原生产流ROW_NUMBER之前复制到输入WHERE，并核对该层确实含同一谓词。PG显式分组移动该项，全局聚合复制并保留HAVING；adapter保留原HAVING副本以统一标量恢复，两处均为总性查询不变表达式，不增加可观察求值。全局FALSE/NULL不能留下COUNT0假结果行，固定键分组则保持无组。custom常量化将HAVING化为永不TRUE时，仅在无分组集且实际身份未保留或对应Aggregate直接输入有恒假/NULL一次性Result门控时允许无输入需求0。独立谓词在输入层缺失时直接拒绝，不能靠同名用户派生表充当证明。混合HAVING的参数OR已接聚合后需求：每个分支仅为外部BOOLEAN参数或不含参数/独立控制的总性聚合谓词，保留整个OR在聚合之后，不复制入原生产输入。需同次PG transition绑定确认聚合需求，即使参数TRUE使运行时OR短路，仍保留原生计划所需的聚合参数错误；只在实际规划确实消去该聚合身份时掩码其状态。正反OR、SELECT与HAVING不同聚合身份、NULL与空域沿同一逻辑。总性参数searched/simple CASE、COALESCE及严格NULL等混合HAVING也沿同次绑定接入。PG可能保留Aggregate及transition却以直接输入Result的resconstantqual恒假/NULL关闭所有输入；必须同时取得原Query常量化消去证明才屏蔽其输入错误，不能仅因Aggregate输出qual为假或估算行数0而跳过。generic未关闭输入时，即使运行参数令HAVING为假，也保留已消费聚合参数的错误；COUNT<0等仅输出恒假谓词同样不能隐藏输入错误。复制身份的实际需求不一致仍拒绝。纯外层行引用、无聚合/子计划/易变函数且通过总性白名单的独立HAVING合取项，按每个关联域的输入门控接入：在普通标量转换后以原条件是否为TRUE包住候选及最终延迟错误守卫，FALSE/NULL既无输出行也不消费该域的聚合输入错误。合取项从内层结果HAVING移除，剩余聚合条件仍按原聚合需求处理；原条件整体保留在外层，不把不同外层行标志按关联键合并。候选生产关系及生成错误状态仍须通过完整总性检查；删除最后一个HAVING不能绕过普通关联聚合的RHS证明。未转为状态的参数/过滤算术错误继续明确拒绝，不因外层条件为假而跳过校验。全局空输入COUNT0与固定键空组标量NULL保持区别。直接处理不跨越根LIMIT/OFFSET，初始化顺序仍由既有切片转换保留。当只有独立HAVING建立关联时，去除该项后的候选若为无分组的总性全局聚合、没有外部行依赖，则沿既有EXPR InitPlan/ScalarSubquery执行零/一行候选，原条件仍在外层控制结果。非递归CTE按其声明作用域递归证明：外层查询持有的CTE只有在定义及依赖链无外部行绑定、且整条候选通过独立总性检查时才视为封闭来源；同名遮蔽按声明者解析，不能按引用者选定义。证明缓存区分定义Query与所属Query，活动链和节点预算防止循环/无界查找；它只证明行依赖，不能替代总性校验。复制候选使用自身词法帧，保留原ctelevelsup、物化选择和共享关系，不通过复制外部CTE或改写其声明规避依赖。多组候选、可失败输入或未证明的外部依赖不按零/一行猜测。普通显式分组内，仅含本层Var、无聚合/子计划/易变函数且通过总性校验的局部HAVING合取项，按固定PG规则提前移入WHERE，并从HAVING移除。移动发生在子标量转换及原生产流赋号之前，保留原比较/类型表达式与权限身份，不把不同类型的局部键替换成外层键。可失败聚合仍受既有固定关联分组、纯候选与有序状态证明约束；分组集不移动，剩余聚合HAVING继续在已消费输入之后过滤结果。受控固定键分组的COUNT/MIN/MAX还允许完整分组表达式参与聚合外结果及HAVING控制：按原GROUP BY目标做结构匹配，仅含本层字段的完整键表达式可进入该许可，不能把任意局部或外层Var当作组内常量；所有分组键仍须通过既有关联等式固定与整体验证。混合HAVING留在聚合之后，结果CASE/OR/COALESCE短路不隐藏输入错误；同次PG转移身份及常量化证明仍决定custom/generic是否实际消费聚合。仅常量/参数的表达式沿原控制规则，不新增键许可的需求证明依赖。普通显式分组的WHERE在同次参数下常量化为FALSE/NULL合取项时，没有输入也没有结果组，可证明其目标/HAVING聚合身份不消费；仍须与实际原生计划的缺失身份或恒假输入门控共同确认。该规则不用于全局空聚合或分组集，全局聚合空输入仍可能消费结果/HAVING子查询。含聚合的混合外层行条件、未证明的分组域、非总性表达式及无法证明的输入门控继续受控，不将未知需求默认为0；聚合消去不删除原列/函数权限或绕过未知/易变函数校验。其余可失败表达式、共享复杂需求域不由此开放。复用既有Project/Window/Aggregate及v68守卫，没有新wire、PG业务Executor或另一套规划器。

## 条件表达式内的嵌套标量基数

生成守卫的纯候选与失败状态按条件域成对改写：searched CASE先保留WHEN条件自身的失败，再仅选择实际结果分支的失败；COALESCE仅在前项候选NULL时考虑后项失败；AND仅在当前项FALSE时短路、OR仅在TRUE时短路，NULL仍需检查后项。NOT和已通过纯度校验的普通参数表达式保留其求值需求。每个有效守卫的0计数先恢复类型NULL，>1转换为错误类别1，沿外层独立状态列/最终守卫传递，不在生产者处提前抛出。

候选及状态仍整体通过纯RHS、相关字段和组内固定域校验；支持普通与已证明组后消费。任意未知/负计数私有调用不识别为生成状态。含CaseTestExpr独立词法参数的简单CASE也沿下述自有CASE域处理，内层算术失败/一般谓词生产者仍受控；不得把移除guard函数当作跳过基数检查。


简单CASE的基数失败状态使用同样拥有候选参数的BIGINT错误状态CASE，而不把CaseTestExpr提到外层裸布尔表达式。参数自身状态先合并；每个WHEN在其比较失败状态非0时选择该错误状态，否则沿原比较结果，仅传递选中结果分支的状态。前面已匹配的WHEN使后续WHEN和结果状态不求值；NULL参数不能匹配普通WHEN NULL。状态与候选仍整体经过原纯度/非负计数/固定组域校验，参数候选的私有重复引用不执行额外业务函数。已验参数/WHEN/结果内标量、NULL、有限输出和ROLLUP；内层算术失败或一般谓词生产者仍未放开。


## 关联量化比较与全局聚合

无显式GROUP BY、分组集、窗口、子链接或行数裁剪的纯COUNT/MIN/MAX全局聚合，无HAVING时即使输入为空也有恰好一行，IN/ANY/ALL可降低成与该标量行的原始严格比较。不能把MAX空输入的NULL误作空量化关系，也不能对COUNT空输入丢失其0。

HAVING可删除全局聚合的唯一结果行，此时先用保留原HAVING的EXISTS判断结果存在，再选择同一标量比较；不存在时ANY=false、ALL=true，包括左值NULL。结果存在但聚合值NULL时仍按比较得到UNKNOWN。左右表达式和RHS继续通过纯度/比较签名证明，沿既有全局聚合、EXISTS和组内固定键转换，不执行PG业务SQL或新增Apply。独立存在和值生产者只含已证明纯聚合，不对可失败RHS重复计算。

已验严格比较、IN、WHERE、组后及ROLLUP、NULL键/操作数、空输入、重复与HAVING COUNT=0/>0/>1。显式分组多行RHS沿下节等值相关分组域转换；一般可失败聚合/表达式及其他未证明参数化子计划仍受控。


## 等值相关的分组多行量化关系

纯显式GROUP BY的单列IN/ANY/ALL RHS，可含COUNT/MIN/MAX与HAVING，并不要求每个分组键都由相关等号固定。先从WHERE提取分别属于内/外域的严格等值相关键，保留本地过滤；将局部相关表达式作为附加分组维度和输出。对每个外层行，该表达式原本已被等号固定，增加维度不改变其过滤后的分组关系；原分组/HAVING与原ACL仍保留。相关引用残留、非等值相关、分组集、行数裁剪、窗口、内部子链接及可失败RHS继续拒绝；纯DISTINCT ON沿前述选行关系包装后再接本路径，不删除原选行。

同一关系量化转换也承接外层分组后的纯普通RHS：只暴露局部相关键，不追加GROUP BY、不改变原行集；分组RHS才追加分组维度。外层相关字段须由分组键固定，SELECT/HAVING里的Mark在组字段物化后计算，ROLLUP遗漏键的NULL及纯COALESCE沿实际组后值求值。明确的组后比较左值可含当前层COUNT/MIN/MAX（含纯FILTER），其参数保持聚合前消费；不能把聚合节点当成相关键，也不放行其他层聚合或可失败表达式。

复用v66 truth-only tuple Mark判断同一关联域内的比较成立、聚合值NULL与结果存在性，再组合可空BOOLEAN；ALL仍为否定比较ANY的NOT。左值NULL时必须区分空RHS与非空RHS；其他关联键的NULL组不能污染当前域。保留重复输入对COUNT/HAVING的作用，不把分组关系误当单行标量，不添加公共ROW类型或Apply。

PG可能把TRUE=右侧NULL判断简化为单侧布尔谓词。GraphAdapter统一将纯左/右单侧BOOLEAN转换成与TRUE的比较，并可交换反向比较到左右输入顺序；混合侧OR和需要规范化的可失败单侧布尔叶仍拒绝。公共v66校验仍严格要求比较合取，无需保留某个SQL表达式逃避PG简化。

参数按实际消费域连接：分组键、聚合参数/FILTER在聚合前连接；SELECT/HAVING在组字段物化后连接，Mark引用仅在显式组后消费域按表达式身份解析组字段；普通投影消费域沿当前Schema解析槽位，不复用旧投影输入签名。仅出现在Mark消费表达式里的聚合状态也递归收集；相应聚合参数/FILTER依赖仍归聚合前。组后相关键仍需固定域与定型后复核；ROLLUP中的纯COALESCE键按组后NULL值计算。该规则按关系/字段语义复用，不按查询层数或SQL文本分支处理。


分组量化的类型证据包含VARCHAR和NUMERIC(38,10)，比较结果直接检验末位不同的38位值，不能以DOUBLE近似代替。纯度分析允许精确落在公共DECIMAL网格内的有限NUMERIC常量标注：读取常量表示，证明整数位数不超过precision-scale、非零小数位数不超过scale，且precision<=38；NULL同样安全。仅识别固定PG numeric(numeric,int4)精度标注签名，不执行转换来作证明。尚未常量化、需要运行的舍入/可能溢出精度调整，以及非有限值、非字面量与未知函数，不能凭此证明放行；后续转换和公共类型校验不跳过。已由PG提升为非关联常量的查询沿既有路径独立处理。


## 整数与NUMERIC的无损关联扩宽及普通Group

纯度证明允许固定PG NUMERIC(INT2/INT4/INT8)的一元隐式/显式CAST签名：所有公共有符号整数都能精确进入无约束NUMERIC。证明不覆盖随后附加的精度/尺度限制，也不覆盖浮点到NUMERIC、窄化或未知函数。整数常量先经上述扩宽再加NUMERIC(p,s)标注时，同样读取原整数表示做无损网格证明，不执行转换。后续C++公共类型推导、38位精度预算和实际CAST校验保持；隐式NUMERIC_WIDEN沿既有规则保留原整数宽度，不把比较转为DOUBLE。

PG纯GROUP BY也可能生成Group而非Agg。该初始物理节点统一转换成已有自有分组关系，键取grpColIdx对应的子字段，HAVING/输出沿原聚合前后消费域处理，不增加并行执行系统。PG已消去全部常量键时，使用私有常量分组维度保留“有输入一组、空输入零组”，不能降成无键全局聚合而凭空生成空总计。显式GROUP BY()总计仍沿原Agg/GroupingSets路径，不改变其空输入语义。


## 纯等值相关的 ORDER BY LIMIT/OFFSET

标量和IN/ANY/ALL的纯等值相关RHS支持固定非负LIMIT/OFFSET，含LIMIT ALL/NULL与仅OFFSET。保留原关系的DISTINCT、DISTINCT ON、显式GROUP BY/HAVING及隐藏排序字段，在固定相关键域内完成原关系后，用既有ROW_NUMBER标识排序位置，以row_number>OFFSET和有界上界筛选；不把OFFSET变成取任意值。WITH TIES另外使用同一窗口的RANK判断结束边界，OFFSET仍按实际行号跳过，不能用RANK跳过输入行。结束位置加法以INT64_MAX饱和证明避免溢出；原生行号的有符号64位域不因此扩大。

LIMIT 0把原纯输入置空，保留关系/函数权限身份和包装的相关键，不能因为外层恒假被折叠而丢掉转换域。普通DISTINCT先去重再编号，DISTINCT ON先按原排序选每组首行再编号，显式分组先聚合/HAVING再编号；候选值/COUNT标量守卫只看切片后的关系，多行即使值相同仍报错，按需消费守卫继续受外层LIMIT/CASE控制。缺组与实际NULL结果保持区别；无排序或排序并列时不承诺稳定赢家。

边界表达式先要求已有安全控制表达式或已证明的闭合整数算术，再折叠为BIGINT；闭合整数支持一元正负、加减乘除及取模，按固定PG内置运算的SMALLINT/INTEGER/BIGINT结果宽度逐项检查溢出、除零和MIN/-1边界，不执行用户函数来作证明。NULL按严格运算传播，不能因为最终转BIGINT就忽略中间INTEGER溢出。无法证明的可失败表达式仍受控，PG已折叠的错误保留其SQLSTATE，其余门禁不冒称与PG错误码一致；未固定参数不猜值。ROW_NUMBER/RANK只在默认无偏移帧、无参数/FILTER/运行条件时视为安全，输入表达式仍逐项检查。新增层级按规则调整祖先CTE引用；原RTE/函数ACL保留，LIMIT 0也不得隐藏未授权的列或函数。普通PG Unique虽然降低为owned分组，仍保留PG排序元数据，供语义Sort或窗口重新表达顺序，不声称owned聚合天然有序。

无显式GROUP BY的纯COUNT/MIN/MAX及HAVING关系沿既有全局聚合转换：原聚合/HAVING的结果至多一行，OFFSET为0且LIMIT为正数/ALL/NULL时保留，正数OFFSET或LIMIT 0以HAVING FALSE删除结果行，而不是把聚合输入改空。空输入COUNT=0与MIN=NULL仍是存在的一行；删除后标量返回NULL、ANY为false、ALL为true，EXISTS为false。固定WITH TIES不改变这个至多一行的结论，原纯度/ACL和空输入HAVING恢复规则仍保留。

可失败输出/排序、动态或未证明的边界、分组集、RHS顶层窗口/内部子链接及其他未证明RHS仍受控。该路径复用公共窗口/过滤/Mark/聚合与标量守卫，没有新增协议版本或PG执行业务计算。通用持久重放、全量SQL与物理多机不由专项结果证明。


参数化切片保留缓存Query中的外部整数边界及已证明安全的控制表达式，由owned_expr只为本次Portal绑定值，不冻结参数、不强制custom plan。纯等值相关标量、IN/ANY/ALL、EXISTS、COUNT/MIN/MAX全局聚合沿既有选行/关系域转换；支持普通DISTINCT、DISTINCT ON、显式分组/HAVING、WITH TIES及外层分组/ROLLUP的已验组合。NULL LIMIT不限行，NULL OFFSET按0处理；无效参数在生产者中筛成空关系，消费点仍以v67守卫检查OFFSET再LIMIT，即使RHS为空也不略过。外层空输入、CASE未消费分支和外层有限前缀保留需求语义；SQLSTATE仍可能为远端XX000，不宣称与PG完全一致。

动态结束位置用两个BIGINT精确扩宽NUMERIC后的加法与行号/同序排名比较，完整有符号输入域的和只需20位，不会先发生BIGINT加法溢出。纯度证明只放行这类固定内置扩宽的加法，子表达式仍逐项校验，不能扩为任意NUMERIC算术。无效负参数不会先触发标量多行或边界算术错误。未证明的边界函数、可失败转换、行相关边界和一般可失败RHS仍明确拒绝。



运行期边界守卫的底层契约已完成LocalPlan v67：`__cspark_slice_bounds(value, limit, offset)`仅在消费时依次检查OFFSET/LIMIT负值，NULL边界有效，value类型与NULL性原样保留；不能因value为NULL就略过负值检查。Worker原生表达式直接执行，不转回PG或通过业务SQL生成执行。CASE未选分支与空外层输入已有聚焦证明。PG签名转换桥已接入，新部署建立仅供转换的pg_catalog.cspark_slice_bounds(anyelement,bigint,bigint)，PG函数体拒绝计算；实际表达式仍由C++执行。直接守卫已验证Portal绑定、force_custom_plan/force_generic_plan、缓存撤权、VALUES与有限投影消费。普通VALUES即使没有PARAM_EXEC，只要含消费守卫也沿单行种子与延迟消费路径处理；需要完整排序时不能截断未选行。该桥现已用于上述受控参数化切片改写；generic/custom缓存、空域/需求与精度/权限均有专项对照。见[协议](protocols/task.md#localplan-v67-切片边界消费守卫)。

v68已沿有序状态契约接通受控嵌套参数切片，分别保留基数、负OFFSET及负LIMIT和实际需求；受控Sort、普通DISTINCT及全局聚合输入的扩展见对应小节。其余未证明域继续明确拒绝，不能删除内部守卫或把边界错误伪装成多行错误来放行。


## 公共参数域转换

普通路径先复用已有等值去相关、Mark、标量守卫及生成错误状态。仍含关联的纯候选使用统一参数域规则：收集声明作用域中的外部字段，按完整类型/字段身份建立去重域，并通过现有查询内共享MATERIALIZED CTE供各分支引用。域回接使用NULL-safe等价，原业务比较保持严格三值语义；最后回接原外输入，不能去掉其重复行。

Project/Filter重绑定外字段；Join各输入携带同一域，ON额外匹配域，LEFT/RIGHT/FULL保持NULL扩展，FULL输出域以两侧COALESCE恢复。Aggregate追加域分组，保留原分组和HAVING；原无键全局聚合使用存在标记恢复空输入表达式及HAVING，原显式分组缺组仍无结果。SetOperation两侧按相同域字段顺序扩展类型及等价类，隐藏排序字段在选行后删除；Window追加域分区，保留原明细行与帧。每域切片沿现有ROW_NUMBER/RANK及精确NUMERIC结束位置执行，根参数边界仍由v67守卫消费，不冻结Portal参数。

最终每域标量候选和COUNT(*)分开，NULL/重复行同样计入基数，复用v58守卫；EXISTS使用存在计数；量化关系一次生产候选，统计TRUE、UNKNOWN与存在性恢复ANY/ALL，不将多条件true-only Mark冒充可空Mark。普通外层分组只有固定字段域时才将结果/计数提升到组后，基数守卫保持在提升之后。CTE名称避免声明冲突，引用按实际词法层级重绑定；原共享CTE不复制成另一生产者。

纯度仍由原白名单逐表达式证明；它允许已证明总性的COUNT/MIN/MAX和取值/排名结构，不意味着任意算术/CAST、易变函数、失败状态都可提前执行。一般生成错误状态仍沿既有专用需求规则。新域路径不开放分组集、相关CTE定义、祖先混合作用域、一般LATERAL或内部未证明的动态切片初始化；嵌套固定合法切片可以按域传播，既有已开放动态/嵌套状态路径不因此收窄。其他窗口函数/非默认帧组合仍按各自准入，不从追加域字段推导完整支持。

窗口输出依赖纯Filter的同序有限消费者采用[v69消费契约](protocols/task.md#localplan-v69-窗口输出过滤的有限消费)。用户已确认：不要求多个必需错误的首错顺序与PG一致，但必须消费的错误不能丢失，未消费的受保护分支不能提前报错。旧需求保护及首错实现保留，不把本选择解释为可删除它们。

上游来源、与旧局部路径的关系、固定验收及实际结果见[公共域实施](../work-items/sql-domain-adoption.md)。这些是有限规则，不代表任意SQL组合、全部PG兼容或新增扩展运行时已经完成。
