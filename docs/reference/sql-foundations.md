# SQL 基础转换与执行契约

核对日期：2026-10-29，源码基线 `e326dd4`。本文保留旧 owned 关系/LocalPlan 的语义、降低和需求边界，供明确历史计划读取/执行使用；具体签名与组合准入由[能力矩阵](../development/capabilities.md)维护。协议布局见[BoundPlan](protocols/bound-plan.md)与[LocalPlan](protocols/task.md)，类型采用与例外见[类型差异](type-semantics-differences.md)。

核对方式为源码与已有交付记录对照，没有重新运行 SQL 或上游测试。当前任务内执行依赖 DuckDB 2.0.0、前端依赖 PostgreSQL 17.4；旧版本试验不定义当前支持范围；仅在解释仍保留的兼容行为时引用必要反例。


## 职责与降低顺序

新业务默认由 PG Query 的薄 adapter 进入 DuckDB Binder/Planner/Optimizer，见[原生入口](../design/frontend.md#原生-query-入口)。
以下 BoundPlan v7 必须降低与 LocalPlan 版本段落属于历史描述，不再是新业务 Analyzer/优化主链路；
来源、权限、输出类型及已登记前端例外仍以相应现行契约为准。

PG 拥有解析、绑定、权限、初始规划、参数与 Portal；adapter 导出已绑定的关系语义、字段身份、词法捕获、共享定义归属和 PG 已确定的需求证明，不选择分布式算法，也不生成通用去关联关系。

BoundPlan v7 保存尚未降低的子查询、聚合调用/FILTER、窗口、去重、切片与 ProjectSet。master `plan_bound_graph` 依次组织聚合/窗口与消费者语义、Unique/ProjectSet/series、slice，以及子查询与需求降低；必须降低独立于可选 RBO/CBO。清理已消费的编译期证明并验证严格可执行图后，才进入关系优化、Dataset/RDD 与 Stage/Task。Worker 不接收运行时 Apply 或 PG 对象。

源码入口为 `master/planning/relational.cpp`，各降低单元归属见[模块参考](modules.md)。不支持的语义与损坏计划分别处理，不能通过删除守卫、回退 PG 业务 Executor 或向 Worker 发送 SQL 来放行。

<a id="remaining-relational-contracts"></a>
<a id="multi-count-v31"></a>
<a id="aggregate-input-evaluation"></a>
<a id="window-multi-count-v32"></a>
<a id="regr-count"></a>
<a id="regression-means-v37"></a>
<a id="剩余公共语义证据实现与后续契约"></a>
<a id="聚合-filter-的兼容转换"></a>
<a id="窗口聚合-filter-的兼容转换"></a>
<a id="多参数count-v31当前实现完整组执行"></a>
<a id="聚合参数与pg预排序边界"></a>

<a id="regr_countpg参数对守卫localplan-v61"></a>

## 分组、聚合与 FILTER

普通分组、全局聚合和分组集分别保留空输入语义：全局聚合一行，普通分组零行；空分组集产生总计，重复分组集保留袋重数。GROUPING 按原参数顺序区分真实 NULL 与汇总缺失键。PG 初始 Group/Agg 节点统一转换为 owned 分组语义；常量键被消去后，不能误把普通分组改成空输入也有一行的全局聚合。

master `aggregate_semantics.cpp` 按函数、参数、DISTINCT 和 FILTER 身份建立可共享状态。AVG 降低为 SUM/COUNT 与 NULL 保护，不能混用普通 COUNT 和 COUNT DISTINCT。partial/merge 资格、结果类型与溢出验收见[聚合参考](aggregation.md)；具体分布策略由 master 决定，不从旧 LocalPlan 版本推断必须 Gather。

FILTER 保护参数且不删除原分组：`F(x) FILTER (WHERE p)` 使用类型化 CASE；COUNT(*) 使用受保护的 1。多参数输入分别保留同一谓词与原参数求值契约。FILTER 不得推成关系 WHERE，不同 FILTER 不能因原参数相同而共用状态。窗口 FILTER 适用同样的组域保护，窗口 DISTINCT 仍未开放。

多参数 COUNT 要求全部参数非 NULL；多参数 DISTINCT 按完整向量去重，不能用 ROW 包装改变 NULL 条件。REGR_COUNT 保留 PG 参数对身份，以显式守卫保证两参数所需错误都被消费；空组、空帧和关联未匹配为 0。REGR_AVGX/AVGY 的 DISTINCT 保留整对域。相应能力最低版本为 v31/v32、v61、v37，布局以协议参考为准。

业务 PG 初始规划临时关闭可能把 DISTINCT 参数提前投影的预排序聚合优化，成功和异常都恢复原会话设置。显式 SQL Sort/Limit 和 MATERIALIZED 生产边界仍保持；不能隐藏这些边界已消费的错误。函数降低保留原 EXECUTE 权限，不要求用户额外取得实现函数权限。

<a id="exists-initplan"></a>
<a id="correlated-global-having"></a>
<a id="correlated-grouped-rows"></a>
<a id="quantified-comparisons-v47"></a>
<a id="comparison-correlated-exists"></a>
<a id="compound-exists-v66"></a>
<a id="boolean-correlated-exists"></a>
<a id="pure-expression-correlation"></a>
<a id="sql-基础转换与执行契约"></a>
<a id="单列比较-any--alllocalplan-v47"></a>
<a id="相关比较-exists-的量化关系降低"></a>
<a id="多比较-exists-的-truth-only-marklocalplan-v66"></a>
<a id="纯相关-exists-的布尔分支"></a>
<a id="相关比较中的纯表达式键"></a>
<a id="纯关联量化比较m2"></a>
<a id="两层相关标量准备顺序m3"></a>
<a id="uuidbytea-相关标量候选值m4"></a>
<a id="关联量化比较与全局聚合"></a>
<a id="等值相关的分组多行量化关系"></a>

## 标量、EXISTS 与量化比较

标量子查询零行产生类型 NULL，一行返回该值（包括 NULL），多行在原消费点报错；不能因候选值相同而省略行数检查。候选值与 COUNT(*) 独立保存，UUID/bytea、BOOLEAN 等候选按已登记类型选择合法聚合。内部参数只在绑定的词法作用域和生产者身份下转换，不是一般 PARAM_EXEC 或运行时 SubPlan 执行能力。

EXISTS 只判断结果行存在，空关系为 false；全局聚合无 HAVING 时即使输入为空也存在一行。HAVING、DISTINCT、集合与切片保持原行域，不能用输出值是否 NULL 代替存在性。master 的子查询降低负责将存在判断转为可执行关系，adapter 只保留原消费种类与绑定。

单列 IN/ANY/ALL 保留 TRUE/FALSE/UNKNOWN；空 RHS 的 ANY 为 false、ALL 为 true，包括左值 NULL。NOT IN 不能直接换成普通 Anti Join。可空 Mark 与仅判断条件是否为 TRUE 的 truth-only Mark 分开；多条件 EXISTS 必须在同一 RHS 行满足全部比较，不能把各条件独立匹配后取 OR。多列可空量化不因 truth-only Mark 可执行而开放。

相关键、计算键及比较签名必须通过类型、纯度与作用域证明；安全 CASE/COALESCE、布尔条件及无损整数扩宽不代表任意算术或 CAST 都能移动。相等比较不能用 Hash 碰撞替代值语义，NULL-safe 域回接不能改变业务比较的严格三值语义。

外层分组后的消费只在相关字段有明确组域绑定时允许；ROLLUP 缺失键与真实 NULL 分开，不能通过 MIN/BOOL_OR 随意挑选组内变化的相关值。外连接 ON 的相关消费和未保留分组绑定的捕获仍受需求证明限制。

<a id="公共参数域转换"></a>

<a id="纯等值相关的-order-by-limitoffset"></a>

## 公共参数域与关系组合

master `domain_lowering.cpp`、`subquery_lowering.cpp` 和 `mark_lowering.cpp` 使用 owned 作用域与字段身份处理关联。每个参数域按完整类型/字段身份去重，回接原外输入时保留外袋重复行；共享定义与捕获按声明作用域解析，不能按同名字段或引用位置猜测绑定。

Project/Filter 重绑定域字段；Join 两侧携带同一域并在 ON 中匹配域，外连接保持 NULL 扩展，FULL 的域由两侧恢复。Aggregate 追加域分组并保留原分组/HAVING：无键全局聚合用存在标记恢复空输入值与 HAVING，显式分组缺组仍无行。SetOperation 两侧保持同一域字段顺序和等价类；Window 追加域分区但保留明细、帧与排序。

纯候选的非等值关联 COUNT/MIN/MAX、非固定分组标量、JOIN/外连接、DISTINCT、集合、排名/受控聚合窗口及每域切片沿此机制处理。原始纯候选域算法与生成错误状态的需求算法是不同职责；不能把带可失败生产者的路径换成提前计算纯域。具体组合仍需能力准入和总性证明，不据列举算子放行任意嵌套。

全局聚合空输入 COUNT=0、MIN/MAX=NULL，与显式分组缺组严格区分。HAVING 可删除全局聚合的唯一行：量化比较须先区分无行与含 NULL 的一行。原本固定相关键的分组不是全部分组支持的永久上限，也不能据新域机制放开未证明的错误组合。

DISTINCT 先保留完整去重关系，DISTINCT ON 先按原排序选行，再做每域切片与标量基数检查；无排序或并列排序不承诺稳定赢家。有限边界沿 ROW_NUMBER/RANK 表达 OFFSET 与 WITH TIES，结束位置用精确 NUMERIC 或饱和证明避免 BIGINT 加法溢出。

公共域不自动开放相关 CTE 定义、祖先混合作用域、分组集、一般 LATERAL、未证明的动态初始化或任意可失败表达式。嵌套、分组和切片必须经过当前作用域及需求校验。源码迁移与采用差异见[职责迁移记录](../work-items/adapter-semantic-migration.md)。

<a id="deferred-scalar-v58"></a>
<a id="标量子查询的按需基数检查localplan-v58"></a>
<a id="直接嵌套标量的基数状态提升"></a>
<a id="嵌套参数切片的有序错误状态"></a>
<a id="聚合输入内的嵌套标量状态"></a>
<a id="条件表达式内的嵌套标量基数"></a>

## 按需消费、延迟错误与缓存

结果候选与失败状态分开。标量基数错误在原表达式真正消费该候选时触发；CASE 未选分支、COALESCE 未访问项、空外输入与有限消费者未请求的受保护行不提前报错。排序、去重、共享生产或聚合已消费的错误不能被外层 LIMIT/HAVING 隐藏。不能只在最终输出包 CASE，却提前执行可失败生产者。

生成的非负基数状态可穿过已证明的纯关系与固定组域，缺行先恢复 NULL/零计数，再在消费点检查多行。searched CASE、简单 CASE、COALESCE 与布尔运算按实际短路需求传递状态；NULL 的三值逻辑和 CaseTestExpr 的词法域必须保持。状态数字是类别，不是错误优先级，不能用 MAX/MIN 枚举值选首错。

参数化切片在 Portal 私有绑定中取值，不冻结缓存 Query，不强制 custom plan。NULL LIMIT 为无限、NULL OFFSET 为 0；v67 消费守卫先检查负 OFFSET，再检查负 LIMIT，即使候选值 NULL 也不略过。无效参数不能先触发多行或边界算术错误；外输入为空或分支未消费时保持原需求。

v68 延迟错误保留标量多行、负 OFFSET、负 LIMIT 的独立状态；嵌套切片、受控 Sort、完整输入 DISTINCT 和受控聚合消费只在能保留生产位置与需求证明时提升状态。普通行内多类错误按原生产位置选取，不能按类别编号或 SQL 文本顺序猜测。守卫不捕获任意算术异常，也不是通用 TRY。

聚合参数/FILTER 的状态必须按已消费输入处理；结果 CASE、HAVING 为 false 或估计零行都不足以证明聚合输入无需求。PG 同次常量化与实际初始计划、聚合 transition 身份共同证明消去时，才可去掉相应消费。custom/generic 的实际消费可不同，但 Schema、ACL 与绑定不能随参数串用。普通分组零组与全局空聚合一行分开，HAVING 移动只允许已证明总性的对应条件。

未知生产身份、transition 不一致、未证明的混合 HAVING/分组/共享需求及任意失败生产者继续受控。多个必须消费的错误不保证始终与 PG 首错相同；已实现的有序保护仍保留，必须错误不能丢失，未消费错误不能提前出现。守卫签名和状态编码见[LocalPlan 协议](protocols/task.md)。

<a id="frame-values-v49"></a>
<a id="fractional-ranking-v46"></a>
<a id="lag-lead-v40"></a>
<a id="lag-lead-v45"></a>
<a id="ntile-v54"></a>
<a id="first_value--last_value--nth_valuev49描述v51按需求值"></a>
<a id="percent_rank--cume_distlocalplan-v46"></a>
<a id="lag--leadv45描述v50按需求值"></a>
<a id="ntilelocalplan-v54"></a>
<a id="filter-后的有限窗口前缀需求"></a>
<a id="分区窗口的有限前缀需求"></a>

## 窗口函数与有限消费者

窗口始终按完整分区定义目标行、peer、帧和总行数；有限输出只能缩减表达式的消费域，不能直接截短窗口输入。排名函数不因帧改变排名，混合聚合/取值函数仍遵循各自帧；ROW_NUMBER 并列不承诺稳定顺序。PERCENT_RANK 的单行分区为 0，CUME_DIST 按 peer 结束位置和完整分区行数计算。

LAG/LEAD 的 value 在目标行、offset 在当前行、default 只在越界时按当前行求值；目标值 NULL 不是越界。FIRST/LAST/NTH 只消费选中的帧行 value，NTH 索引属于当前行，NULL 不访问 value，非正索引保留错误。NTILE 以完整分区行数分桶，首次非 NULL 桶数初始化后忽略后续参数；前缀 NULL 行不改变分区总数。

无分区同序的独占有限消费者可保留已证明的表达式前缀需求。纯输入 Filter 的扫描前缀包括最后一条所需匹配行及此前被丢弃的行；被扫描行的必须窗口错误不能被过滤隐藏。纯窗口输出依赖 Filter 使用 v69 合同，仍保留逐行扫描错误与停止后的未请求行保护。可失败谓词、不同排序和未证明的复杂多窗口不自动开放。

分区有限消费者要求直接分区字段，以及兼容的分区键 ASC NULLS LAST 与窗口键顺序，或已证明的无外层 ORDER BY 形状。master 在需要时使用 GatherWindowAggregate，使完整输入和消费者需求在 Single 路径内组合；不能只在 Worker 挪 LIMIT。共享 MATERIALIZED 生产者不因某个消费者 LIMIT 缩减生产域；无有限需求或共享生产者保持原分布路径。

内部前缀采用的分区顺序不是无 ORDER BY SQL 的公共有序保证。集中输入有资源代价，不宣称容量或性能改进。协议能力标记、共享/独占及纯度校验必须在规划和 Worker 绑定两端一致。

<a id="window-filter-case"></a>
<a id="groups-exclusion-v48"></a>
<a id="empty-window-frame"></a>
<a id="window-aggregate-arguments"></a>
<a id="exact-range-v55"></a>
<a id="floating-range-v56"></a>
<a id="calendar-range-v59"></a>
<a id="time-range-v60"></a>
<a id="instant-range-v62"></a>
<a id="window-initialization-v65"></a>
<a id="rows-显式边界-v19"></a>
<a id="空帧与排除前行域"></a>
<a id="窗口聚合参数的选中行求值"></a>
<a id="range数值偏移与一般非偏移边界localplan-v55"></a>
<a id="floatdouble-range偏移localplan-v56"></a>
<a id="日期时间range偏移localplan-v59"></a>
<a id="time的range偏移localplan-v60"></a>
<a id="timestamptz纯微秒rangelocalplan-v62"></a>
<a id="日历-range-偏移的延迟算术localplan-v64"></a>
<a id="窗口偏移表达式与忽略帧函数localplan-v65"></a>

<a id="calendar-expression-v64"></a>

<a id="groups-与-excludelocalplan-v48"></a>

## 窗口帧、初始化与时间边界

ROWS 按行位置，GROUPS 按 peer 组，RANGE 按已定型排序值；边界裁剪、反向边界产生空帧及 EXCLUDE 都保留。空帧 COUNT 为 0，其他聚合/取值为类型 NULL。排除先于聚合参数消费；不能把错误参数投影到帧选择之前。动态帧或索引的 NULL、负值及算术错误按其初始化/消费位置处理。

偏移整数使用 PG BIGINT 语义。Worker 对极大 FOLLOWING 的索引加法做受控归一与范围检查，不把溢出的原生索引当合法帧；任务内辅助计数不进入公开 Schema。帧展开与逐帧状态存在节点内资源成本，不附带新的 spill 或大分区性能保证。

数值 RANGE 单键支持已登记整数/DECIMAL 与 FLOAT/DOUBLE。精确 DECIMAL 不能经 DOUBLE 近似；有符号极值、负偏移、NaN/Infinity、升降序、NULL 与 peer 规则分别校验。多个排序键可用于已开放的无值偏移边界，不据此支持多键值偏移。

DATE/无时区 TIMESTAMP 的日历 RANGE 保存月份、天数、微秒与无穷标记；月份按日历运算而非固定天数，负/混合分量与实际维护边界按已采用 PG 规则检查。TIME 只使用微秒/无穷分量、忽略月日，不回绕并区分 0 与 24:00。TIMESTAMPTZ 仅接受月/日为 0 的纯微秒偏移；不能把跨 DST 的一天替换为 24 小时，命名时区与 tzdb 权威未闭环前不开放日历月日。

日历算术树不能在 Portal 绑定时无条件提前求值，否则会使零需求触发错误；由 Worker 窗口初始化求值，master 的零需求裁剪保留 LIMIT 0 不触发初始化错误。LAG/LEAD/NTILE 即使不使用帧取值，仍按已采用合同检查需初始化的帧偏移；RANGE 的维护检查不能因函数忽略帧而一并删除。帧标记与偏移表达式分别见 LocalPlan v48–v65 合同，未证明的消费者组合不由帧类型支持自动开放。

<a id="literal-relation-v52"></a>
<a id="empty-relation-v35"></a>
<a id="input-values-v57"></a>
<a id="有类型常量关系localplan-v52"></a>
<a id="有类型的空关系localplan-v35"></a>
<a id="values参数输入与行展开localplan-v57"></a>

## VALUES、常量关系与空关系

VALUES 是零输入的有类型行袋，完整列共同定型后确定 Schema，不能用首行推导。单行常量 Result 以单行种子表达，恒假/NULL 过滤不消费被阻挡的投影；有类型空叶不等于单行常量。NULL、精度、字段身份及未使用列仍需完整校验。

安全单元格子查询使用零或一个完整输入及行模板展开；候选、错误与消费者的行域分别保持。可失败生产者/单元格和 LATERAL 不能因为普通 VALUES 可执行而自动开放。常量/空叶沿 Dataset/RDD 单一链路，不能为了满足旧“必须有来源”假设扫描假表。

空输入上的全局聚合、普通分组、集合及外连接分别按各自语义处理。无键常量生产域不能任意克隆到多个消费者分区放大行袋。具体协议最低版本为 v35、v52、v57，当前编译格式和版本选择见协议参考。

<a id="integer-series-v63"></a>
<a id="整数generate_series关系localplan-v63"></a>

## 整数序列与 ProjectSet

INTEGER/BIGINT generate_series 保存起点、终点、步长和原始输出身份，端点包含，正负方向、NULL 与溢出分别检查。master 折叠白名单控制表达式与无损扩宽，不执行用户函数证明参数安全；一般行相关参数、多目标 SRF、ROWS FROM zip、其他类型和超原生索引域仍受限。

受控单目标 ProjectSet 保留种子关系与生成结果的展开位置，DISTINCT ON、分组/HAVING、排序与 LIMIT 的先后不能被隐式交换。无输入种子、普通纯输入、共享 CTE 和聚合后种子各自按绑定关系处理，支持单目标不代表所有 SRF 组合。

零步长状态不能脱离种子提前初始化：动态空 seed 或 LIMIT 0 不报初始化错误，有 seed 时即使系列范围为空或结果列未被读取也必须报错。master `scoped_series.cpp` 在原消费位置建立 v70 状态 4，Worker 执行显式守卫；它不开放通用延迟异常。

<a id="text-repeat-v36"></a>
<a id="temporal-casts-v53"></a>
<a id="无时区日期转换localplan-v53"></a>
<a id="整数与numeric的无损关联扩宽及普通group"></a>

## 类型与精确表达式

共同类型、比较与集合转换按已采用规则分别处理。DECIMAL 比较可在 38 位宽度内保留最大 scale 并显式检查 CAST；装不下仍报错。要求精确共同表示的 UNION 不因此变成可有损转换。来源列不能为绕过准入被改成 DOUBLE/TEXT。

有符号整数到无约束 NUMERIC 的完整值域扩宽可证明精确；后续 precision/scale 调整、窄化、浮点转换及未知函数不沿此证明放行。常量 precision 标注只有在字面表示精确落入目标网格时才属总性，不能执行转换来证明不会失败。

DATE 与无时区 TIMESTAMP 转换支持日期补零时刻与时间戳取日期，NULL、微秒和范围受检；不隐含时区转换或公共 INTERVAL 列支持。文本 REPEAT 等函数的类型、负数和容量规则见[SQL 语义](sql-semantics.md)与能力矩阵，不维护第二份函数清单。

<a id="udf-contract-next"></a>
<a id="sql-expression-udf"></a>
<a id="udf-对照与最小迁移契约"></a>
<a id="安全-sql-表达式-udf-的-pg-绑定与-c-执行"></a>

## 函数内联与尚未实现的扩展

受控 SQL 表达式函数依赖 PG 对 IMMUTABLE、无表单 SELECT 的安全内联，完成原函数和依赖 ACL 后，只接收现有白名单表达式。默认/命名参数按 PG 绑定，替换、撤权、search_path 与缓存依赖仍需核对。复杂实参的求值次数及所有组合不因基本内联可用而获得保证。

残留的非内联函数、易变/副作用函数、表访问、递归、原生/Python UDF 与一般 UDAF 不开放。原生注册的候选合同须包含稳定身份/实现摘要、精确类型、NULL、确定性/状态性、取消与失败、Worker 分发及状态合并；这些是未来设计前提，不是已实现 API，不预冻结动态插件 ABI。

递归 CTE 缺少有作用域的工作表引用与迭代求值合同，不能因为 DuckDB 有递归节点就删除 PG 准入限制。若未来接入，必须明确锚点/递归体、精确 Schema、UNION 全局去重或 UNION ALL、停止/取消/资源边界；任务局部递归不自动引入跨 Stage 循环调度。多 SRF 的 zip 与短输入 NULL 补齐也不是普通 Cross Join，需独立关系语义。这些是未实现能力的前提，不是另一份实施计划。

<a id="shuffle-distribution-completion"></a>
<a id="按完整等价域分发与末端范围排序当前实现localplan-v38v39"></a>

<a id="cte-two-step-authorized"></a>

<a id="cte-materialized-sql"></a>

<a id="第二步sql贯通保留的cte定义与独立引用"></a>

## 分布、共享与提交边界

Join、分组、去重、集合与排序使用完整值等价类，Hash 仅路由；Range 末端顺序与无序袋结果分开。状态合并、端口和完整输入域由 master 规划及强制图校验决定，任务内原生实现不改变全局域。详细规则见[SQL 分布语义](sql-semantics.md#distribution)。

非递归 CTE 的确定性内联与显式 MATERIALIZED 共享根保留词法身份和独立生产边界；共享不等于通用自动子计划复用。没有合法 ORDER BY 的结果不因内部排序而承诺顺序。

当前 master 只在内存维护查询执行态，进程退出使未完成查询失败；旧保存图和诊断日志不授权续跑。表格式的持久提交/结果核对另有权威，不能与查询重启恢复混淆。

<a id="sql-capabilities-current-validation"></a>
<a id="sql能力当前实现与最终验证边界"></a>

## 源码与核对边界

本页核对了 `relational.cpp` 的必须降低顺序、`aggregate_semantics.cpp` 的 FILTER/状态身份、`scoped_series.cpp` 的种子初始化，以及子查询消费者与相关作用域校验入口；不宣称逐行重新审计全部实现或上游。

机制采用和架构差异见[adapter 职责迁移](../work-items/adapter-semantic-migration.md)、[公共域实现分析](../work-items/sql-domain-adoption.md)和[DuckDB 2.0.0 升级分析](../work-items/duckdb-2-upgrade-audit.md)。旧实验的测试轮次、样本和提交进度不在本文维护，不从历史恢复测试推断当前支持。
