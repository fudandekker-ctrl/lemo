# PG → C++ SQL 基础能力持续补齐

本任务基线为 main `2197639`，工作分支 `codex/sql-foundations`。职责与语义遵循[标准设计](../design/README.md)，验证选择遵循[测试规则](../testing/README.md)。本文是本任务缺口清单，不替代[能力矩阵](capabilities.md)。既有 TPC-DS 累计正确证据不代表本任务范围完成。

当前已同步本地 main `ba53a9b`，整合其Exchange复用/Hash属性沿用和文档重组，保留本SQL分支v66及窗口/子查询/目标SRF修复。合并制品构建、模块/适配器检查、Exchange专项及135条PG结果对照通过，详见[整合记录](../work-items/sql-foundations.md#main-refresh-a2)。这不是全仓回归；原M1的RPC/容量期限证据未因此关闭，也不把本分支能力报告为main自身验收。

当前收口以[原八项范围审计](sql-foundations-closeout.md)为准：固定 M1–M4 主路径待办、独立后续边界和契约讨论项分列，不使用完成百分比。下文基线审计保留初始状态，不能作为当前未实现列表。

## 基线审计

- `de2d981` 已整合 operator-extension 的 `e58e99f`、`40a8fc8`、`564030e`、`26efecb`；main 的 LocalPlan v40–44 类型布局保留，LAG/LEAD 改为 v45。合并时未执行联合测试，见[原集成记录](../work-items/operator-extension-main-integration.md)。本任务补验证，不重复实现这四项。
- `src/frontend/pg/plan_adapter.c::owned_expr/window_shape/aggregate_window_frame` 与 `src/frontend/pg_operator_graph.cpp::window` 仅接排名、既有聚合、LAG/LEAD；六个待补窗口函数没有全链路支持。
- `LocalRowsFrame` 仅有 ROWS 与整数边界。聚合 RANGE 偏移、GROUPS、EXCLUDE 在 adapter 明确拒绝；排名和 LAG/LEAD 忽略帧不等于帧敏感函数已支持。
- LAG/LEAD 的三个参数在公共校验和 adapter 拒绝可失败表达式。Worker 原生窗口参数会预计算，不能直接删除门禁；须保留目标行 value、当前行 offset、仅越界 default 的求值边界。
- VALUES、非空无来源 Result 尚无自有关系叶。已有 Empty 是有类型零行，不能充当单行常量；GraphAdapter 构造还要求至少一个来源。
- 非递归 CTE 已有安全内联与显式 MATERIALIZED 共享根。标量有单列/基数检查；关联聚合有等值去关联；ANY/IN 仅支持有限等值 Mark；ALL 在 convert_sublinks 准入拒绝。不能把这些已实现路径重做成另一个规划器。
- 递归 CTE 在 Query/CTE 自引用准入拒绝；一般 SRF/UDF 未有可执行登记/生命周期契约。先核对固定依赖源码，再区分普通扩展与确需讨论的契约。

## 已核对的后续语义边界

- RANGE偏移：v55已接精确整数/DECIMAL；固定PG17.4 `int8.c::in_range_int8_int8` 对边界加减溢出仍能比较，`numeric.c/float.c::in_range_*`显式处理负/NaN/无限偏移。固定DuckDB1.4.3 `bind_window_expression.cpp::BindRangeExpression`把order±offset绑定为边界表达式。不能仅放开adapter门禁后直接使用有溢出的同宽算术，也不能把精确DECIMAL转DOUBLE扩大支持。v55已保留精确边界、方向与精度；v56已补FLOAT/DOUBLE非有限语义及相等边界完整peers，v59已接DATE/TIMESTAMP日历偏移，v60已接TIME的只微秒、不回绕规则；v62已接TIMESTAMPTZ纯微秒偏移，月/日、复杂偏移及有限消费者需求域继续补齐。
- C15/v64已补日历帧INTERVAL算术树，推迟到Worker窗口任务初始化，沿master零需求裁剪保留LIMIT0不除零。原Portal提前求值原型撤回的[实验](../work-items/sql-foundations.md#calendar-expression-demand-audit)仍保留。C16/v65已补LAG/LEAD/NTILE忽略帧时的初始化、ROWS/GROUPS表达式及RANGE游标检查；更多类型/极值/消费者组合和持久重放未完整验证，继续独立补齐。
- NTILE已接v54：固定PG `windowfuncs.c::window_ntile`在分区首次非NULL桶数处初始化，初始化后忽略后续桶数；前缀NULL行返回NULL但分区总行数仍完整。Worker按原始分区行和当前行位置按需计算，未直接套DuckDB逐行桶数语义；更多消费者组合仍须审计。
- LAG/LEAD可失败参数由v50、FIRST/LAST/NTH由v51补按需求值；NTH非正索引当前经既有远端错误返回，不宣称PG 22016映射已实现。这些是继续实现/评估的实际缺口，不作为总目标完成理由。

- C13已接窗口聚合FILTER的类型化CASE降低，保留分区/帧/排名取值与NULL/错误需求域；COUNT(*)和多参数、REGR_COUNT守卫及定型后重载沿现有表示，无新版本，见[契约](../reference/sql-foundations.md#window-filter-case)。

- C10已修复可失败窗口聚合参数的提前求值：先按帧/EXCLUDE选择原字段，再用原生表达式及同一聚合函数计算；COUNT空帧为0，其他聚合类型NULL，选中行错误保留，PG REGR_COUNT经C11/v61显式守卫保留两个参数的错误，普通多参数COUNT契约保持。完整分区、简单无分区匹配顺序LIMIT前缀可用；Filter/分区有限消费者、状态自身错误及一般嵌套需求域继续补齐，不能外推为所有窗口消费者完成。

- F2已接不相关EXISTS InitPlan；CASE/COALESCE条件位置的可失败子图暴露参数提前连接问题，现明确拒绝，后续补按需求值域。v57已绑定`VALUES ((SELECT MAX(id) FROM business.items)),(NULL)`等安全单元格PARAM_EXEC，允许有类型单输入行展开；可失败生产者/单元格仍需延迟需求域；LATERAL沿原门禁；DATE↔TIMESTAMP共同类型与转换已由G2补齐。F5已补真实关系等值键固定的纯GROUP BY/HAVING标量/EXISTS，缺组为NULL/false，保留真实COUNT=0的存在性；F6补全局HAVING按空聚合判断并保留零/一行，不套用显式GROUP BY空组规则；F7补透传派生右源及非递归CTE；F8以输入字段身份接通外层计算字段/类型改变及右源CASE/COALESCE等纯计算字段，并在定型后复核组内恒定域；非固定分组、可失败右源及一般表达式相关条件继续补齐。这些为F/G具体复现，不缩小总目标，也不以PG本地执行代替。

- G1恢复PG初次绑定消去的显式SMALLINT/INTEGER/BIGINT CAST，覆盖除法、派生列、CASE和聚合输出，保留自有数值转换规则。根查询GROUP BY恢复原始分组表达式；分组域与SELECT/HAVING不一致时报42803。G3已补普通嵌套查询局部绑定，G6补JOIN别名/USING/外连接nulling及原始分组保存；G4补分组集/ROLLUP/CUBE及GROUPING引用，G5重建PG合并后分离的CAST/非CAST域及普通GROUPING零值；F8已补可去关联计算输入字段的定型后域复核；尚不能安全去关联的外层相关或分组项自身含子查询的歧义CAST仍明确拒绝，继续补齐；不能以错误分组扩大支持。原始窗口失败SQL保持不变并纳入专项。

H2还修复master先物化输入导致LIMIT 0触发零步长错误的组合：在Stage/Task建立前降低零需求，保留其他消费者的共享输入，独立于可选优化器开关。该规则不能替代复杂帧偏移的Portal初始化需求修复，原剩余项不缩小。

## 待办与验收边界

| 批次 | 范围 | 状态 / 必需证据 |
|---|---|---|
| A | v45 与已有类型/合并能力 | 已验证：19种公共类型 Worker、100条resident检查、计划与恢复；修正旧v40断言，见[证据](../work-items/sql-foundations.md) |
| B | PERCENT_RANK/CUME_DIST/NTILE 与 FIRST/LAST/NTH | PERCENT_RANK/CUME_DIST已接v46，FIRST/LAST/NTH沿v49描述、v51按需求值接入；NTILE已接v54 INTEGER nullable、分区/peer/NULL/空/错误参数、混合窗口、SQL Describe及保存恢复；Filter/分区窗口后有限LIMIT的动态参数仍门禁，需继续消费者求值域 |
| C | RANGE 偏移/GROUPS/EXCLUDE | v48已补GROUPS/EXCLUDE；v55已接整数/DECIMAL偏移、一般非偏移边界、排序方向/空帧/EXCLUDE与排名/取值/聚合组合；v56已补FLOAT/DOUBLE的NaN/无穷与相等边界peers；v59已补DATE/TIMESTAMP月/日/微秒日历偏移、混合分量及PG前向游标、无穷/参数/空帧与取值组合；C8修复各帧交叉端点的COUNT及EXCLUDE TIES误取行，保留RANGE NULL peers；v60已补TIME的微秒/无穷及月日忽略，保持24:00；v62接TIMESTAMPTZ纯微秒，月/日需自有会话时区；C15/v64接日历算术初始化，C16/v65补忽略帧初始化及ROWS/GROUPS表达式；有限消费者求值域继续实施 |
| D | LAG/LEAD及帧取值参数按需求值 | v50已补LAG/LEAD、v51补帧取值；C10补可失败聚合参数按选中帧求值，C11/v61区分PG REGR_COUNT参数对与普通COUNT的NULL/错误契约，C13补窗口FILTER，完整分区与简单LIMIT前缀；W1补LAG/LEAD同序无分区LIMIT下value/default前缀需求；W2补FIRST/LAST及安全固定NTH的value前缀需求；W3补动态/可失败NTH索引的当前请求行求值及NULL/越界保护；M1补可失败offset的当前请求行求值；Filter/分区有限消费者和一般需求域继续补齐，覆盖未访问错误、当前行动态索引、NULL/空帧与跨chunk |
| E | VALUES/常量关系 | v52自有叶和PG ValuesScan/常量Result、独立路由已接；已验独立/派生/JOIN/CTE/集合/窗口、NULL/精度/参数和保存图恢复。v57已接可证明安全的多行单元格子查询参数，含标量/EXISTS/IN/ALL及保存恢复；可失败生产者/单元格和LATERAL仍与F继续补齐 |
| F | 子查询/CTE | 已补v47不相关单列比较ANY/ALL与EXISTS InitPlan；F5补相关等值键固定的GROUP BY/HAVING标量与EXISTS及外层固定键分组/ROLLUP求值域，F6补纯相关全局聚合HAVING与全局EXISTS空输入，F7补透传派生表/非递归CTE的词法所属与共享组合，F8补组后外层计算输入字段及右侧纯计算字段；F10接单个直接字段非等值比较的纯相关EXISTS，F11/v66接AND多比较/多列truth-only Mark，F12接纯相关OR/AND的有界布尔分支并修复聚合后参数重复连接，含NOT/NULL/空/重复及共享CTE、聚合FILTER；F13已接分别属于内/外层的纯CASE/COALESCE与无损整数CAST计算键，含纯等值；F14接非LATERAL纯VALUES右源及其共享CTE，复用逐单元格纯度检查；F15接无聚合/分组/HAVING的相关EXISTS内DISTINCT/DISTINCT ON，保留原未用目标不求值；F16接纯RHS上正数/NULL常量LIMIT（含PG常量折叠），F17接纯RHS的零/NULL OFFSET及等值相关正数常量OFFSET（COUNT/HAVING）；F18接无OFFSET且纯WHERE相关的LIMIT 0，保留关系/权限元数据；动态LIMIT、非等值正数OFFSET及动态OFFSET仍未接；F19把纯CASE/COALESCE/无损整数CAST等值键接入全局相关COUNT/MIN/MAX及HAVING，F20接显式GROUP BY表达式逐项匹配相关等值键的计算键分组；F21接普通外层GROUP BY后纯计算相关键，逐个引用字段证明组内固定并在定型后复核；ROLLUP/GROUPING SETS非NULL传播外层计算键及非固定分组仍门禁；F22接纯等值相关非聚合标量，按组MIN(value)+COUNT(*)及v58守卫保持零/一/多行语义；F23修复PG排序后守卫投影的排序属性恢复，补有限/排序LIMIT、COALESCE及聚合FILTER主路径；F24补BOOLEAN候选值的BOOL_OR+COUNT守卫，确认OFFSET跳过多行错误仍必须报告；F25接普通外层GROUP BY/HAVING后的非聚合相关标量，值/计数按固定键一起保留到组后再检查；F26接直接字段相关键的ROLLUP/GROUPING SETS，省略键按NULL候选值/零计数处理；F27接外层直接字段与右侧纯计算键的汇总组，F28接原字段NULL逐层传播的外层纯计算键（无损CAST/严格比较/NOT），外层COALESCE/CASE等仍门禁；F29接纯等值相关非聚合标量DISTINCT，按去重非NULL值及独立NULL行计算基数，F30接DISTINCT ON全部键与唯一输出表达式相同的情况，其他DISTINCT ON及受限输入仍待补；可失败/混合作用域计算、其余分组后消费者和可失败RHS继续补齐。条件可失败子图需求域、F9将v58纯RHS按需基数扩至普通SELECT/WHERE/聚合/HAVING/窗口及关系组合，含CASE/COALESCE、独占Project前缀/OFFSET、零行/排序完整域LIMIT；有限Filter行掩码和整个可失败RHS延迟仍缺，其他未证明安全的参数及其余形状继续系统测试：标量/EXISTS/IN/ANY/ALL、关联、多层、非递归共享和内联；修复具体复现 |
| G | 关系组合与类型贯通 | G1已补显式整数CAST及根查询分组域恢复，G2补无时区DATE↔TIMESTAMP转换与共同类型；G3/G6补无外层相关引用的嵌套分组CAST与JOIN/USING/外连接；G4补GROUPING SETS/ROLLUP/CUBE的键与GROUPING引用；G5补初始合并的多域拆分和普通GROUPING；未去关联的外层相关与分组项自身含子查询的原始域仍待补。G7已修复PG预排序DISTINCT在NULL/FILTER之前投影参数的组合错误，含ROLLUP/JOIN/UNION/子查询Sort→Limit/共享CTE，用户物化投影仍验收；G8以独立PG验证F19–F21相关聚合经共享CTE/LEFT JOIN/HAVING、UNION去重、ROWS窗口、INTERSECT/EXCEPT及DISTINCT/LIMIT/OFFSET的五条组合主路径，未新增生产能力；继续系统测试JOIN/聚合/HAVING/DISTINCT/集合/Sort/Limit及19种既有类型、NULL/精度/日期条件表达式 |
| H | 递归 CTE/SRF/UDF | H1已核对PG17.4/DuckDB1.4.3及15种真实拒绝形状，见[证据与最小路径](../work-items/sql-foundations.md#extension-assessment)。H2/v63已接INTEGER/BIGINT单FROM generate_series及ordinality，含独立路由、关系组合、权限与停PG恢复；H5接绑定后C++折叠的纯CASE/COALESCE参数，H6补整数/BOOLEAN比较与三值布尔条件，H7接简单CASE/BOOLEAN测试，H8接整数GREATEST/LEAST范围钳制及NULLIF步长；H9接无FROM的唯一整数目标SRF，H10允许常量/参数及纯控制表达式伴随输出；H11接纯输入关系上的行独立单目标展开（默认/固定安全步长）；H12修复DISTINCT ON在种子/展开两侧的先后语义；H13接内联/共享非递归CTE输入及其种子所属域；H14接纯聚合/GROUP BY/HAVING种子及空聚合行域；H15接ROLLUP/CUBE/GROUPING SETS并修复序列推导模式泄漏；相关LATERAL、其余目标SRF/zip、算术/其余复杂参数与其他类型及超原生索引域继续；H3已接IMMUTABLE可内联SQL标量表达式，含独立SELECT、嵌套与缓存替换/撤权主路径；H4已接默认/命名参数，含反序与混合调用、嵌套默认表达式；复杂实参和重放未验证。递归工作表/求值域与原生UDF版本权威需明确契约，不能仅放宽门禁 |

每批在完成转换、公共计划与校验、Worker、相关组合/错误测试和文档后独立提交，不推送；局部阻塞不终止其余批次。最终报告逐项区分实现、实际验证和剩余边界，不把阶段性提交当作目标完成。开发中仅执行聚焦测试；最终代码与环境就绪后按实际影响选一次完整验收集合。

M2已补纯等值关联过滤下单列严格比较IN/ANY/ALL，按关联关系分别保持NULL与空集；沿现有EXISTS转换和MarkJoin实现，固定验收14条PG结果。关联聚合/窗口/有限子查询及可失败RHS不因此放开，见[收口审计](sql-foundations-closeout.md)。

M3修复词法子查询准备顺序与hasSubLinks状态刷新；两层相关标量的内层纯MAX/COUNT先去关联，外层沿既有基数守卫，含零/一/多行、NULL/重复及CTE组合。一般嵌套可失败/跨层生产者仍受门禁，见[收口审计](sql-foundations-closeout.md)。

M4已接UUID/bytea纯等值相关标量候选值：PG多态ANY_VALUE描述降低到C++MIN候选，COUNT独立保留零/一/多行语义；NULL、真实字节值、CTE、DISTINCT与分组已验。M1–M4固定主路径已逐项聚焦验收，继续进行原八项证据收口，尚不宣布总目标完成。

已继续实现Filter有限窗口前缀需求：不以临时门禁作为交付，在完整窗口之上按纯谓词累计匹配数保留实际扫描前缀，防止原生Filter下推跳过前缀内窗口错误。无分区同序LAG/LEAD与帧取值消费者已聚焦验证；窗口输出依赖/可失败谓词及分区仍受控，见[具体契约](../reference/sql-foundations.md#filter-后的有限窗口前缀需求)。

同一纯Filter扫描前缀证明已扩至NTILE和聚合窗口，保留初始化及真实帧需求；不再把全部聚合Filter有限消费列为未实现。分区/输出依赖等未证明形状仍沿明确门禁。

分区有限前缀已补显式ASC NULLS LAST分区键加窗口排序键的独占消费：master Gather与Worker前缀控制共同保留完整分区及按需参数，含纯Filter/OFFSET、跨分区和双分区键。其他分区顺序、共享及复杂表达式仍明确受限，不把分区有限消费整体标为完成。

省略最外层ORDER BY的分区窗口有限需求已接：直接字段分区键沿固定PG窗口内部排序生成任务私有前缀，保留完整分区和真实帧；不新增SQL输出有序性承诺。显式不兼容排序、共享及复杂需求仍受控。

直接返回的内层普通标量已补基数状态提升：非负状态经外层聚合传递，最终按需求守卫；不再把全部非聚合内层标量列为未接。内层一般表达式/可失败RHS及未固定组后形状继续保持具体门禁。

直接嵌套标量的组后消费已补固定相关键GROUP BY、ROLLUP及HAVING，复用原固定域/GROUPING证明而非新增组语义；未固定键和一般内部表达式仍受控。

嵌套标量进一步接入searched CASE、COALESCE及布尔短路：候选和失败状态遵循同一分支域，WHEN条件自身错误及NULL不能短路的情形保留。简单CASE参数域已沿同参数BOOLEAN CASE补齐；算术失败RHS等未证明形状仍明确受限。

关联量化比较继续接通全局COUNT/MIN/MAX聚合及HAVING：无HAVING直接按唯一标量行比较，有HAVING显式保留结果存在性，空RHS与NULL聚合结果不混淆；组后ROLLUP按既有固定域处理。非等值相关的多组RHS和可失败聚合仍明确受限。

等值相关的显式GROUP BY多行量化RHS已接：附加相关键分组维度，v66 truth-only Mark组合TRUE/UNKNOWN/空域。同步修复通用单侧布尔谓词规范化及聚合前/后参数连接域，保留原公共校验；含HAVING、多键、ROLLUP及COALESCE，非等值/可失败RHS等仍受控。

混合整数/DECIMAL关联条件的无损NUMERIC扩宽已补齐，整数常量精度标注复用无损网格证明。实际用例同时发现并接通PG Group节点，统一降低为既有分组关系，保留纯分组重复/NULL和常量组空输入零行；不放开窄化或未知转换。
