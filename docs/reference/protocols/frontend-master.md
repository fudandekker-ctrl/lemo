# frontend–master 计划、状态与结果协议

本文维护当前服务接口和兼容边界；前端部署见[指南](../../guides/deployment/frontend.md)，历史 PG/Catalog/游标验收见[原协议记录](../../history/frontend-master-protocol-snapshot-2026-10-27.md)。实现条目与运行验收分别表述，本次整理没有补充运行证据。

## 自有计划提交 v1

现有受信任集群服务封装新增：

```text
CSPARK_CLUSTER 1 submit_plan 1 "request-id" PARTITIONS "frontend-principal" "CSPARK_BOUND_PLAN ..."
```

request-id 沿用 1..80 字符集群身份，分区 1..10000，principal 必填且不超过 256 字节，计划文本不超过 512 KiB（整体仍受现有 1 MiB 消息限制）。公共 BoundPlan 由共享校验器按其[现行版本合同](bound-plan.md#当前格式与交接)解析，不能携带任意物理文件绑定；外层格式不替代内嵌 LocalPlan 及必须降低的语义要求。语义版本和来源 Schema/固定快照仍属于公共计划。

master 使用入口注入的 `ClusterPlanResolver` 处理身份授权、固定来源解析和 lowering，接着复用既有 Query/FIFO/Stage/Worker 生命周期。该回调与 SQL 编译回调分开；plan-only 服务不安装 SQL 编译器也可运行。默认 coordinator CLI 和生产 PG frontend 均使用该回调（见下节）。

### 原生 Query 值信封

可选 PG 原生路径仍用既有 submit_cursor_plan、read_context、状态/取消和结果接口，
表达式计划为 `CSPARK_NATIVE_QUERY 2 "CSPARK_NATIVE_VALUES 1 ..."`；仍可读取原 v1 信封。
聚合计划为 `CSPARK_NATIVE_QUERY 3 "CSPARK_NATIVE_VALUES 2 ..."`，在旧 group 字段之后、
projections 之前追加 aggregation 布尔、groups 数量与表达式、having 布尔与可选表达式。
聚合调用在 v3 内以白名单 Scalar 名称 count_star/count/sum/min/max/avg 表达，分别为零/一元；
显式分组列表允许零或多个键。该版本使用 DuckDB 完整聚合语义，不编码 partial 状态。
v2 复用来源/字段/表达式的值布局，独立校验结构、白名单及声明签名，不调用旧逻辑计划
的列投影限制或算术类型推断。v1/v2/v3 内部头不能混用，不允许降级重解释。载荷不携带
PG 对象、业务 SQL、文件或 DuckDB 对象；`BoundPlan.native_query` 保留路线标记。查询信封不允许递归包装或内嵌 INSERT；写入用途由外层 StatementPlan 承载，见[原生 INSERT SELECT](../../work-items/native-insert-select.md)；旧 v1/v2 不接受聚合，
旧格式编码不变，未知版本、尾随字段与不符形状拒绝。它不是任意 DuckDB AST 的 wire ABI。

单源计划使用独立 `CSPARK_NATIVE_QUERY 4 "CSPARK_NATIVE_VALUES 3 ..."`。
内部布局沿用聚合值格式，但 `relations` 必须为 1，`join` 后增加存在布尔且必须为 0，
其余 filter/group/aggregation/groups/having/projections/Schema 顺序不变。非聚合单源同样使用 v4，
aggregation 为 0、groups 为空、having 为 0；不允许凭 v4 表达双源或无来源查询。
PG 优化后变为无来源的图只属于 master 编译产物，不改变值信封的来源合同。
旧 v1/v2/v3 保留双源与 Join 的原布局，v4 不可降级或与旧内部头混用。
缓存仍保留内部五槽信封：marker、wire、binding 1、binding 2、PG Query；单源第二 binding 为空占位。
每次 Bind 按缓存 Query 的实际单/双源形状刷新来源，并核对版本、来源/Join/聚合形状和结果 Schema。
详见[单源接入记录](../../work-items/native-single-source.md)。

排序/切片使用 `CSPARK_NATIVE_QUERY 5 "CSPARK_NATIVE_VALUES 4 ..."`。
内部允许 relations 1 或 2，join 存在标志必须与来源数匹配；aggregation/groups/having 后追加：
`orders N`，每项 `order descending nulls_first` 与表达式；随后
`slice has_slice has_limit limit_value offset`，再接原 projections/Schema。
limit_value/offset 为 0..INT64_MAX，has_limit=0 表示无界且 limit_value 必须为 0；has_slice=0 必须没有 limit 且 offset=0。
无排序也无切片的 v5 拒绝，以免旧形状任意换版本；旧内部版本不能夹带这些字段。
PG 缓存签名保留排序数量/方向/NULL顺序及has_slice，不比较当前 bound 数字，允许 NULL 参数模板重绑定。
公共排序表达式已经过 PG 位置/别名解析，master 不把其中的整数常量重新解释为输出列序号。
来源、表达式、结果字段及版本预算仍按既有合同校验，见[排序切片记录](../../work-items/native-order-limit.md)。

frontend Session 仍刷新固定读取上下文；master 授权并复核来源 Schema/快照后，将值描述
转换为 DuckDB 原生 QueryNode、执行原生规划和自动 Stage 切分。原生标记不能进入旧
BoundPlan lowering，也不在失败时切换旧路线。该标记由缓存计划决定，Execute 不重新读取 GUC
改写既有计划用途；正常取消/游标/Query 身份及输出权威不变。
参数由 PG 按当前 Portal 值导出为类型化常量；结果 Schema 必须与缓存模板一致。
原生参数沿现有14个PG类型OID映射，包括日期、UUID、BYTEA、TIME/TIMESTAMP/TIMESTAMPTZ、
FLOAT/DOUBLE及NUMERIC；非文本类型的规范文本值通过已有CAST明确目标类型。
直接NUMERIC参数的显式固定precision/scale cast可导出分数值，未定标分数参数仍拒绝。
时间点采用UTC规范表示，二进制值不按字符串终止符截断；边界及验证见
[公共类型参数记录](../../work-items/native-types-parameters.md)。
限制和验收见[PG 原生 Query 记录](../../work-items/pg-native-query.md)及
[表达式和参数记录](../../work-items/pg-native-expressions-parameters.md)及
[聚合 Gather 记录](../../work-items/pg-native-aggregate-gather.md)。

请求身份绑定规范化计划、principal 和 partitions；相同内容重发返回 accepted，不重新解析来源或执行。不同计划/配置/身份、跨 SQL/Plan 接口复用身份、未知版本及畸形计划拒绝；释放后的身份不能重新执行。原 status/cancel/release 及结果文件接口暂时保留。

principal 是受信任 frontend 转交的身份上下文，不是 RPC 自身的认证证明；此增量不宣称 master 公网访问安全或完整业务权限系统。PG 认证及授权映射须在实际 frontend 链路中另外接通。

### 原生 LEFT 值信封

`CSPARK_NATIVE_QUERY 6 "CSPARK_NATIVE_VALUES 5 ..."` 严格要求双源、Join 条件和
`NativeJoinKind::Left`。`relations` 后的来源字段不变；`join` 存在标志必须为 1，
随后新增 `join_kind 1`，再接条件表达式。其余 filter/group/aggregation/groups/having、
orders/slice/projections/Schema 布局同 Native Values v4，但 v6 不要求存在排序/切片。

旧 Native Query v1..v5 继续只表示既有 Inner/单源语义，不得夹带 Left 类型或降级重解释。
右 relation 列表达式必须保守 nullable=true，原输入 source.schema 保持原签名；
ON 和 WHERE 分别存 join_condition/filter，不因绑定而合并。缓存签名比较 Join kind，
参数值可以改变 ON 真值但不改变 Join 形状。左右来源、结果 Schema 和权限仍按现有生命周期核对。
见[LEFT 记录](../../work-items/native-left-join.md)。

### 原生 RIGHT/FULL 值信封

`CSPARK_NATIVE_QUERY 7 "CSPARK_NATIVE_VALUES 6 ..."` 严格要求双源、Join 条件，
`join_kind` 仅 Right(2) 或 Full(3)，其他字段顺序沿 Native Values v5，排序/切片可选。
旧 v6 / Values5 仍只接受 Left(1)，旧 v1..v5 仍保留 Inner/单源合同；未知 kind、混用内部头或降级拒绝。
RIGHT 的左来源列表达式、FULL 的两侧列表达式必须 nullable=true，原 source.schema 不变。
缓存比较实际 Join kind，不能仅因 v7 与结果 Schema 相同而把 RIGHT/FULL 互换。
Native Query v7 与普通 `CSPARK_BOUND_PLAN 7` 的版本相互独立，不改变后者语义。
详见[RIGHT/FULL 记录](../../work-items/native-right-full-join.md)。

### 原生多 Join 树值信封

`CSPARK_NATIVE_QUERY 8 "CSPARK_NATIVE_VALUES 7 ..."` 仅用于 3..32 个直接来源，
保留旧来源、表达式、聚合与排序切片字段，顶层 `join` 为 0、`join_kind` 为 Inner(0)。
`join_kind` 后新增 `join_tree COUNT ROOT` 及 COUNT 个 `join_node SOURCE LEFT RIGHT KIND HAS_CONDITION`，
存在条件时紧接条件表达式，再接原 filter 等字段。
节点按后序从 1 编号，ROOT 必须为末节点，COUNT 为 `2 * 来源数 - 1`。
叶节点 SOURCE 引用来源 ID，LEFT/RIGHT 为 0、KIND 为 Inner、无条件；
内部节点 SOURCE 为 0，LEFT/RIGHT 引用更早的不同节点，KIND 为 Inner/Left/Right/Full，条件必须为 BOOLEAN。
树无共享子节点、孤立节点、重复或缺失来源；ON 仅引用当前子树来源。
所有受 NULL 扩展影响的来源列表达式保守 nullable=true，来源 Schema 不改写。
缓存核对来源顺序、完整树拓扑、kind、条件存在标志及结果签名；参数值变化不改变树身份。
PG 内部缓存使用动态 `_3` 信封保存全部来源绑定和原 Query；旧 `_2` 五槽及 v1..v7 编码保持原合同。
该版本不扩展普通 BoundPlan、Task wire 或 Worker 算子白名单，见[实施记录](../../work-items/native-multi-join.md)。

### 原生带作用域查询组合信封

`CSPARK_NATIVE_QUERY 9 "CSPARK_NATIVE_COMPOSITION 1 ..."` 与旧 Native Values 编码独立。
顶层保存 1..128 个全局固定来源（不含文件位置）与 1..128 个后序查询块，根为末块。
每个 SELECT 块保存局部输入、Join 树、投影、WHERE、GROUP/HAVING、普通 DISTINCT 和排序/切片；
局部输入恰好引用一个全局来源或更早的查询块，并保存该输入的列顺序/类型/别名。
UNION ALL/UNION DISTINCT 块引用两个更早的分支块，保留 PG 选定的公共输出类型及按位置对应。
每个块最多 32 个输入，表达式列引用只在当前块作用域内解释；Join ON 仍局限于对应子树。
共享 CTE 使用同一块身份和 materialized 标志，不复制定义来隐式改变生产次数。

decoder 核对无前向/循环引用、输入和结果 Schema、局部列/Join 作用域、块数和表达式预算。
master 从该描述构造完整 DuckDB QueryNode，交 Binder/Optimizer；不把块边界统一当作执行物化边界。
PG 内部缓存 `_4` 按 marker、wire、全部来源 binding、原 Query 保存；每次 Portal 重建当前参数值，
核对块拓扑/类型/结果签名，并递归复查派生表和 CTE 的权限。旧 `_2`/`_3` 及 v1..v8 不改变。
来源经过优化消去仍保留原绑定/权限核验，值参数不进入共享缓存模板。

该信封不开放递归 CTE、lateral/相关子查询、DISTINCT ON、INTERSECT/EXCEPT、窗口或新聚合形式。
Worker 的组合图执行能力另由 Task v12 核验，见[任务协议](task.md#task-v12-完整域查询组合)及
[实施记录](../../work-items/native-query-composition.md)。

### 原生窗口值信封

`CSPARK_NATIVE_QUERY 10 "CSPARK_NATIVE_COMPOSITION 2 ..."` 沿用 v9 的有界查询块/来源布局，
仅在存在窗口调用时使用。每块 slice 后、projections 前增加 windows 列表：函数名、公开返回类型、
ROWS 起止边界及偏移、参数、PARTITION BY、方向与 NULL 顺序明确的 ORDER BY。
表达式中的 `__cspark_native_window` Scalar 以 integer 保存本块 1-based 调用编号，无子表达式，
只允许出现在窗口后的投影和查询排序等消费位置；窗口参数/规格、WHERE、GROUP/HAVING 不可引用窗口结果。
旧 v9/custom1 不得夹带窗口字段或引用，仍按原布局读取。

v10 函数范围为 row_number/rank/dense_rank、普通 COUNT/SUM/MIN/MAX/AVG，保留原 ROWS 布局。
v11 / `CSPARK_NATIVE_COMPOSITION 3` 仅在新特性存在时使用，每条 window 的 start_offset/end_offset
之后追加 frame_unit（Rows=0、Range=1、Groups=2）及 exclusion（NoOthers=0、CurrentRow=1、Group=2、Ties=3）。
新增 percent_rank/cume_dist，公开返回 DOUBLE；有序默认/无偏移 RANGE 保留 peer 语义，
GROUPS 边界偏移沿既有整数参数绑定，EXCLUDE 沿原生窗口帧执行。
无排序默认整分区仍可规范到旧完整域，不为相同语义强制升级。
有偏移 RANGE、窗口 FILTER/DISTINCT、IGNORE NULLS 或参数内排序仍不开放。
旧 v10/custom2 不得夹带新字段、新函数或新帧，缓存签名保留帧种类与排除模式。
Worker 新能力另按真实图的格式9/Task15 核验，见[任务协议](task.md#task-v15-原生窗口帧与分数排名)。

缓存保留窗口函数/规格/返回签名/边界种类，偏移当前值按 Portal 绑定，Describe 模板用零偏移保留形状。
边界 NULL/负值在前端导出当前值时检查（22004/22013），位于 DuckDB 优化前；
不承诺复现 PG planner 完全消去窗口后竞争错误的时机。范围见[窗口实施记录](../../work-items/native-window.md)。

### 原生 INTERSECT / EXCEPT 值信封

Native Query v12 / `CSPARK_NATIVE_COMPOSITION 4` 追加查询块kind：
IntersectDistinct=3、IntersectAll=4、ExceptDistinct=5、ExceptAll=6；Select/Union的0..2含义保持。
仅存在新集合kind时使用v12，旧v9..11不得夹带。布局沿composition3，保留每块windows列表及frame字段，
新信封可无窗口，也可与旧/新帧窗口组合；不能把“版本>=10”当成必须有窗口。
左右分支、列位置与公共类型仍由owned描述保存，master构造原生SetOperationNode；
不在adapter自行计数、去重或生成SEMI/ANTI关系。
Worker最低能力由实际图另行核验，见[任务协议](task.md#task-v18-intersect--except)。

### 原生聚合调用值信封

Native Query v13 / `CSPARK_NATIVE_COMPOSITION 5` 在每块windows之后、projections之前增加
`aggregates N`：逐调用保存函数名、公开类型、distinct位、arguments向量和可选filter。
`__cspark_native_aggregate`以integer保存本块1-based调用索引，无children，并匹配描述类型。
引用只允许投影/HAVING/聚合后排序及合法窗口规格等消费位置，不能出现在WHERE/Join/组键，
描述自身参数和filter禁止嵌套聚合/窗口引用，filter必须BOOLEAN。
仅含描述时使用v13，旧v1..12布局和门禁不变；v13可以同时包含v12集合或已有窗口，也可两者皆无。
简单plain五聚合scope继续沿旧carrier，扩展scope统一使用描述，PG原OID/权限和缓存依赖仍保存。

名字/元数由窄合同检查，DuckDB FunctionExpression/filter/distinct及Binder决定实际函数和类型。
Worker既有BoundAggregate codec已保存这些字段，不新增Task能力；partial资格仍按真实绑定图检查。
范围与差异见[聚合记录](../../work-items/native-aggregate-expressions.md)。

### 原生分组集合与 GROUPING

Native Query v14 / `CSPARK_NATIVE_COMPOSITION 6` 在aggregates之后、projections之前增加
`grouping_sets N`与逐项`grouping_set COUNT INDEX...`，索引为本块groups表达式的零基位置。
每集合内部键不能重复或越界，外层重复集合保留次数；空vector表示普通分组，单个空集合`{{}}`
表示显式全局组，重复空集合也保留。前端使用PG原生expand_grouping_sets展开语法，
GROUP BY DISTINCT按该函数规则消除重复集合，不借业务PG物理计划实现。

`__cspark_native_grouping`以children保留GROUPING参数顺序/重复，公开INTEGER、1..31参数；
仅分组后的投影/HAVING/排序或合法窗口消费处允许，参数内不能夹带窗口/聚合引用。
master构造DuckDB GROUPING_FUNCTION OperatorExpression，由Binder匹配组表达式并生成位图，
再CAST INTEGER；右侧参数最低位，不根据数据NULL猜位图。
v14仅在分组集合或GROUPING存在时使用，可不含聚合描述，也可与既有集合/窗口/描述组合。
Worker原生LogicalAggregate codec已有grouping_sets/grouping_functions，不新增Task版本。
分布资格按实际优化图验证，非完整普通组或多集合保留完整域，见[分组集合记录](../../work-items/native-grouping-sets.md)。

### 原生窗口取值与 FILTER

Native Query v15 / Composition7在每个window既有字段之后增加filter存在标志及表达式。
仅新取值函数LAG/LEAD、FIRST/LAST/NTH、NTILE，窗口FILTER及新增统计/布尔窗口触发v15；
旧窗口保持v10/v11，v15可组合v12集合、v13聚合与v14分组集合，不要求这些能力同时存在。
LAG/LEAD保留1..3个参数，第2为偏移、第3为默认值；NTILE、NTH参数仍是有类型表达式，
不当作ROWS frame非负整数常量。FILTER仅适用于聚合窗口，BOOLEAN且不可嵌套窗口。
PG INTEGER的NTILE由master在原生窗口结果外显式CAST；其他绑定、NULL和帧求值交DuckDB。
旧版本不得夹带新窗口或FILTER。Portal签名保存函数、arity、FILTER结构和结果类型，当前参数值独立重绑。
有偏移RANGE、窗口DISTINCT、IGNORE NULLS、多参数COUNT和REGR_COUNT继续按原准入边界处理。

### 原生 COUNT 参数向量与 BIGINT 兼容

Native Query v16 / Composition8仅在出现COUNT的2..100参数或双参数REGR_COUNT描述时使用；
保持现有aggregate/window参数向量和FILTER字段，旧版本不接受新arity/函数，未知版本不降级。
COUNT按所有参数非NULL计数，DISTINCT按完整参数元组；FILTER仍属于聚合或窗口，不能变成输入WHERE丢组。
master构造原生BIGINT COUNT、IS NOT NULL过滤及必要的具名struct_pack去重；STRUCT仅在原生内部，
不可进入公共Exchange Schema。REGR_COUNT保留原DOUBLE双参数、BIGINT/OID20及原函数权限，
这是公开结果宽度兼容映射：DuckDB原REGR_COUNT返回UINTEGER，先调用再CAST不能恢复其计数域。

不新增Task格式：实际图仍由已有COUNT/FILTER/原生scalar codec执行，窗口FILTER需要Task19；
普通聚合按实际图沿既有最低能力。窗口DISTINCT仍未开放。
实现与验证范围见[聚合记录](../../work-items/native-aggregate-expressions.md#count参数向量与regr_count)。

### 原生有类型 RANGE 偏移

Native Query v17 / Composition9在每个window尾部追加两个`range_expression`（start/end）及
两个`range_calendar`存在标志与值树。仅有类型RANGE offset触发v17；旧layout不变。
PRECEDING/FOLLOWING的每个边界恰好有数值表达式或calendar树之一，旧整数offset为0；
其他边界/帧不可夹带这些字段，偏移无来源列/聚合/窗口依赖，RANGE offset恰有一个排序键。

无typmod NUMERIC仅在偏移元数据内用`__cspark_native_range_numeric`表示：固定nominal
DECIMAL(38,0)、单Varchar TextLiteral child，空lexeme为typed NULL，否则严格有限十进制规范值。
nominal仅保持模板/NULL/不同scale参数的签名稳定，builder按真实digits/scale构造精确DECIMAL，
不得按nominal窄化或转DOUBLE；超38位/scale及非有限NUMERIC拒绝。普通NUMERIC参数/输出合同不扩大。

calendar窄复用既有有限months/days/micros、NULL、加减、取负、乘除因子值树，
由原生INTERVAL常量/算术计算，不增加公共INTERVAL行类型。PG无限INTERVAL明确拒绝。
签名比较边界模式/类型/运算树，不比较当前字面值；Portal重新复制当前值。
原calendar运算函数权限/缓存依赖保持，不下发PG in_range算法，不新增其内部函数权限模型。
详见[有类型RANGE](../../work-items/native-window-frames.md#有类型range偏移)。

### 原生关系语法与 DISTINCT ON

Native Query19 / Composition11 承载 CROSS/comma Join、USING/NATURAL、Join alias 及 DISTINCT ON
适配后的 owned 关系语义。Composition11 保留 Composition10 全部字段，在每块的 `grouping_sets`
之后、`projections` 之前新增 `distinct_on N` 和 N 个表达式；最多10000个键，
仅 SELECT 块可用，不能与普通 `distinct` 同时设置。键使用本块表达式作用域，保留完整表达式身份，
不编码成输出 ordinal；整数常量交给原生 builder 时显式保持常量含义。
旧 Query<=18 / Composition<=10 不接受该字段，不能降级忽略。

PG 将显式 CROSS JOIN 和逗号 FROM 列表导出为已有 INNER + TRUE 二叉树，WHERE 保持独立过滤。
USING/NATURAL 和 Join alias 不作为新 Worker 算法下发：先使用 PG 17.4
`flatten_join_alias_vars` 展开已绑定 Join 输出，再保留等值条件、合并列及 FULL COALESCE、
列顺序/标签/NULL 扩展语义。受影响 scope 沿共享 Describe 装配共同类型和调用签名，
不把 PG 本地 Join、Sort 或 Unique 物理实现当成分布式策略。

C ABI 的 `CsparkPgNativeBlock` 尾部追加 distinct_on 数量和表达式数组，
`CsparkPgQuery` 尾部追加布尔 `native_relations`，用于选择 Query19；它不是新的执行协议或 PG 指针载荷。
`CSPARK_NATIVE_ANALYSIS 1` 同时接受 Query18..21 分析模板及 Composition10..13，结果协议不变。
Query19 与 Query18 共用 `binder_types` 语义和独立分析 purpose，旧执行载荷不重解释。

Portal 重绑检查 DISTINCT ON 键数量、类型与表达式结构；VALUES 保持 input kind、行数、
行宽、推导列声明及单元格表达式结构。相同结构中的当前字面值可随参数改变，不以当前值冻结查询。
这些检查不放宽公共结果类型或允许执行分析模板。

master 将键构造成 DuckDB DistinctModifier 的 `distinct_on_targets`，原生 Binder 保留选择首行的
排序要求，交现有 LogicalDistinct codec 执行。实际 DISTINCT ON 图在完整 Single 域内按 DISTINCT 键及
ORDER BY 选首行；没有 ORDER BY 或排序键并列时不承诺稳定挑选。它不是全元组普通去重，
不会获得现有 HashDistinct 桶内全元组去重资格；实际 CrossProduct 图同样保留完整域，不按每个输入分区复制；优化成其他关系形状后按真实图证明规划。
既有 Worker 原生图能力已覆盖 LogicalDistinct/CrossProduct，本批不新增 Task 格式或放宽分布证明。
Query19 的实际 Worker 版本仍由剩余图的已有 VALUES/窗口/集合等能力决定。
具体 PG 语法接入及所选验证见[迁移记录](../../work-items/native-planning-completion.md#原生关系语法接入)。

### 原生 SubLinks 与词法作用域

Native Query20 / Composition12 在每块 `distinct_on` 之后、`projections` 之前新增：

```text
subqueries PARENT COUNT
subquery KIND QUERY HAS_TEST
[完整 BOOLEAN test 表达式]
...
```

KIND 为 Scalar(0)、Exists(1)、Any(2)、All(3)；每块最多10000项。
PARENT 是词法父块身份，根为0；它不是生产依赖顺序。子查询 QUERY 指向更早块，
该子块 parent 必须指回 owner；父链必须存在、无环，外引用不能越过根。
Scalar 的 RHS 必须单列；仅 Any/All 有完整 BOOLEAN test，不能只取第一项比较替代整个条件。
旧 Query<=19 / Composition<=11 不接受这些字段，不可降级丢弃词法关系。

C ABI 的块尾新增 `parent`、`subqueries` 和 `CsparkPgNativeSubquery` 数组，后者保存 kind/query/test；
它们不替换既有来源、输出和参数合同。

私有值描述只在 Query20 有效：`__cspark_native_outer_ref` 保存正词法层数和一个祖先输入 Column，
按 parent 链校验字段身份；`__cspark_native_subquery` 引用本块子查询槽；
`__cspark_native_subquery_column` 仅在该量化 test 内引用 RHS 输出序号与类型。
它们是受校验的 owned 值，不传 PG Param/Var 指针或依赖名称猜测关联层级。
量化 test 的直接形态为：RHS 仅一列、根为六种比较 `= <> < > <= >=` 之一，
右侧恰为 RHS marker1，左侧不含 RHS marker。形态判别只可穿透透明分析观察器包装，实际观察记录仍保留；
根或 RHS 的真实 CAST、布尔结构不能被剥离，lhs 内已有 CAST 则原样交给 owner。
该形态直接使用 `SubqueryExpression.child=lhs`，在原 owner Binder 中绑定 COUNT/聚合、窗口和 GROUPING；
ALL 沿原生比较取反加 NOT，不把 owner 表达式搬入 RHS。
复杂 BOOLEAN test 保留原结构；含 owner 聚合/窗口/GROUPING 时，builder 在同一原生 Parsed QueryNode
内提取 owner 阶段的隐列，不把这些表达式挪到 RHS。只承载 Column、精确 group 表达式、原生聚合及 GROUPING；
真实 HAVING 在聚合后、window 前，window 单独成层，最终 CASE/CAST/scalar、DISTINCT、ORDER、slice 仍在原消费阶段。
原 HAVING 建立的无显式聚合全局组用 core HAVING TRUE 保持，真实条件随后原样过滤。
构造期 RAII 词法 resolver 将 RHS 外引用指向消费阶段的隐列，无新 wire、强制物化边界或运行状态权威。
普通无 owner-computation 或直接单比较仍沿原路线，不因该扩展改写所有查询；
RowCompareExpr、一般 LATERAL 等原准入限制保持。
root/lhs/RHS 的透明分析观察器均保留；RHS 需要观察时加单列恒等投影，记录比较转换前的真实列类型。
根比较与量化结果同为 BOOLEAN，仅用于 metadata 定型，不执行业务表达式。

PG 导出 scalar/EXISTS/ANY/ALL，IN/NOT IN 沿 PG 已绑定的量化形式和布尔树交接。
元数据请求必须从完整词法 root 构造 Binder 输入，只观察本次要定型的 scope；
相关 RHS 不能脱离 owner 单独绑定。唯一 block/input alias 保留多层捕获和同名遮蔽，
派生/CTE 与 SubLink 的边界保持独立；一般 LATERAL、递归 CTE仍不由此开放；受限目标SRF见Query22合同。
共享分析仍使用 `CSPARK_NATIVE_ANALYSIS 1`，现接受 Query18..21，对应 Composition10..13。
purpose、输出类型和运行载荷隔离合同不变，不在 Describe 阶段执行查询。

master 构造 DuckDB SubqueryExpression，由原生 Binder/去关联生成关系图。
Any/All 保留完整三值布尔谓词，ALL 按固定内核的 NOT+ANY 规则表达；
标量空结果、COUNT 空域初值及标量多行错误由固定内核处理，不用自建逐行 Apply。
实际 Mark/Single/Delim 或固定 scalar-cardinality guard 图使用[格式15 / Task22](task.md#task-v22-闭合子查询图)，
整个特殊子查询依赖域完整 Single；去关联后只剩既有 SEMI/ANTI 等普通图时继续使用其原分布资格和最低版本，
不因 Query20 标签一律升级或一律完整 Gather。具体实现与本批选定验证见
[迁移记录](../../work-items/native-planning-completion.md#原生-sublinks-首批接入)。

### VALUES 单元格 SubLinks 的原生定型

Native Query21 / Composition13 保留 Composition12 的字段布局，版本语义改为所有 VALUES input
按真实单元格表达式交给 Binder，不根据 `input.schema` hint 对单元格再强加 CAST。
真实 cell CAST 和 typed NULL 必须保留；这不是取消公开输出或来源的严格 Schema 校验。
无 typmod NUMERIC 列仅按既有“每行均为 Const NULL”判据导出真实 DECIMAL(38,0) typed NULL，
不依赖额外 hint CAST；混合 NULL 仍以未定型 NULL 参与共同类型选择，用户真实 CAST 保持。
旧 Query<=20 继续按原载荷意义解释，不能只改版本头获得不同定型行为。
C ABI 尾部新增布尔 `native_binder_values`；完整 scoped DAG 只要含任意 RTE_VALUES，
新 PG 原生载荷就选择21，包括普通 VALUES 和 cell SubLinks；单 input 的 literal mini-analysis 也使用该语义。
同一真实 cell 不因直接写作 VALUES 或包进 SELECT 子查询而改按不同 hint 计算。

单元格可包含已准入的 scalar/EXISTS/量化 SubLink，仍保留一般 LATERAL、RowCompareExpr、
复杂量化 owner 聚合/窗口/GROUPING 等原限制。所有 VALUES 列共同类型由 DuckDB 的
ExpressionList Binder 在真实 cell 类型上决定；PG 只装配结果 OID/typmod/coercion，
再由生产计划核对声明 Schema，不使用另一套 common-type 推导。

相关类型请求保留完整词法 root，只观察目标 VALUES 列：分析模板在 WHERE 放置
`IS NULL(observer(column)) OR IS NOT NULL(observer(column))` 的恒真类型 probe，
不添加结果列或改变输出宽度。该 probe 仅存在于 metadata 请求，不执行数据，也不把标量多行错误
改成成功；缺失或无公开适配的观察结果明确拒绝。按观察的固定类型装配 PG coercion 后，
生产 Query21 仍交同一 builder/严格结果验收。
`CSPARK_NATIVE_ANALYSIS 1` 现接受 Query18..23（Composition10..15），返回格式不变。

Task22 的特殊子查询闭合域和既有实际图能力门槛不变，不新增 Task 版本；
Scalar 多行错误、空 RHS 和表达式实际求值仍由固定内核负责。
VALUES cell SubLinks 沿上述定型交接；复杂量化 owner 的 Parsed QueryNode 阶段承载使用
[SubLinks 合同](#原生-sublinks-与词法作用域)，不通过 ROW/相关多列标量子查询包装替代。
实现和所选验证见[迁移记录](../../work-items/native-planning-completion.md#values-单元格-sublinks-组合)。

### 共享原生类型分析 v1

```text
CSPARK_CLUSTER 1 describe_native 1 "frontend-principal" "CSPARK_NATIVE_ANALYSIS 1 ..."
```

这是 metadata-only Binder 请求，与 `explain_plan` 的分布规划及普通 Submit/Execute 分开。
principal 必填且最多 256 字节，独立分析信封最多 512 KiB；没有 Query ID、分区数或执行配置。
master 注入单独的 `ClusterNativeDescribeResolver`，CLI 组合层复用来源授权和固定来源校验，
调用 `analyze_native_query`；不调用普通 PlanResolver、SQL compiler 或 write resolver。
该链路经 DuckDB `Planner::CreatePlan` 获取绑定类型，不执行 logical-plan 优化或创建 Stage/Task，
不登记 Query、不入队、不访问 Worker 或计算数据。固定来源仍必须与已授权 Schema/快照一致。

请求外层为 `CSPARK_NATIVE_ANALYSIS 1 "CSPARK_NATIVE_COMPOSITION ..."`，
内存模板标记 `native_analysis_only=true`，接受 Native Query18..23（Composition10..15）。Composition10 在每个 input 后
增加 `input_kind`、`rows`/逐行表达式及 `infer_numeric_columns`；Existing(0) 沿用 source/query
二选一，Values(1) 的 source/query 均为 0，列 Schema 非空且行宽一致，每个 VALUES input 最多 10000 个单元格。
Query18 允许零个全局来源及分析模板；旧 Query17 / Composition9 及更早布局保持不变。
分析模板使用独立 magic：普通计划 reader、编码器、Submit/Execute 和原生执行编译器拒绝
分析信封/标记；观察器和未定型列提示也各有 purpose 校验。已定型、无分析字段的合法 VALUES
可属于 Query18 值描述，这不是针对任意重写载荷的来源签名合同；PG 生产准入和装配范围见下节。

未定标的有限 NUMERIC 用私有 `__cspark_native_analysis_numeric` 保留精确十进制文本，
nominal DECIMAL(38,0) 仅为载荷占位，不按该类型窄化真实值；尾部零和 scale 保留，
精确位数及 scale 均受 38 位合同约束，空文本为 typed NULL。
`infer_numeric_columns` 仅可在分析模板中指定 nominal NUMERIC 列，让原生 Binder 决定整列共同类型。
普通动态分数参数、执行端公共类型及 NUMERIC 输出合同不由此放宽。

分析模板可用私有 `__cspark_native_analysis_expression` 标注正 uint32 观察 ID。
ID 按块作用域及去掉观察包装后的完整表达式结构精确 intern，不用 hash 充当身份；
同 ID 不得指向不同语义，同块相同语义必须使用同 ID。Binder callback 记录 child 的实际类型，
bind-expression callback 交还原 child；绑定完成的图不允许残留观察器。
请求 ID 缺失、冲突或多出观察结果均拒绝，不按 PG OID、nominal 或父表达式类型猜测。

成功返回独立 `CSPARK_NATIVE_ANALYSIS_RESULT 1`：

```text
fields N
field "name" 0 "kernel-type" HAS_PUBLIC [TYPE_KIND PRECISION SCALE]
...
expressions M
expression ID "kernel-type" HAS_PUBLIC [TYPE_KIND PRECISION SCALE]
...
end
```

结果最多 512 KiB；输出字段为 1..10000，字段 type ID 固定 0，保留列顺序/名称；
观察结果最多 100000 项，ID 严格递增且唯一。`kernel_type` 为有界、不可执行的内核类型文本，
不是 PG OID 或 DuckDB 对象序列化；`public_type` 仅在已有公共 DataType 能精确表达时存在。
例如 HUGEINT 保留 opaque 内核类型且无 public_type，不能统一当作 SUM 或偷偷映射 BIGINT。
Describe 结果不授权执行、隐式 CAST 或能力回退。

错误沿既有 `CSPARK_RESULT_ERROR` 保持显式 SQLSTATE；已知 invalid_argument 为 0A000、
分配失败为 53200、其他已捕获标准异常为 XX000。异步 C ABI 的
`cspark_pg_describe_native_start` 复用 poll/wait/free，分析结果使用独立 handle/accessor；
普通 plan field reader 不暴露分析模板字段。
PG native prepare 已在含 VALUES、Query19 关系特征或 Query20 SubLinks 的作用域树中调用该交接；
运行载荷不携带观察器或未定型列提示。
生产接入范围见[VALUES 类型交接](#原生-values-与-pg-类型交接)，分析内核证据见
[迁移记录](../../work-items/native-planning-completion.md#共享原生分析交接)。

### 原生 VALUES 与 PG 类型交接

VALUES 最初由 Native Query18 / Composition10 接入；当前新 PG 原生 VALUES 统一选择 Query21 / Composition13，
旧保存载荷保留原意义，分析 wire 不另增版本。
`input_kind 1` 保留每行表达式和列顺序；共同列类型先由独立 `describe_native` 决定，
执行载荷中的 `infer_numeric_columns` 必须为空；Query18..20 逐列按已固定 Schema 交给原生 VALUES Binder，
Query21 的 cell-native 定型边界见后文。
Query18 的普通 VALUES 不放开相关/lateral、series/ProjectSet 或无限/超精度 NUMERIC；
单元格 SubLinks 使用独立的 Query21 定型语义，见下节。
普通无表 `SELECT 1` 保持 PG 本地分类，不因零来源分析能力改走业务执行。

`cspark_pg_prepare_native_query(ParseState *, Query *)` 对含 VALUES 的 scope 树自底向上处理：
先分析每个 VALUES input 的整袋共同类型，用合法 PG coercion 装配 coltypes/typmods/collations；
再刷新派生 Var、CTE 和集合公共列，对当前 scope 的结构化表达式请求真实类型。
观察结果用于按 PG API 重绑受影响运算符/函数、CASE 等表达式及 sort/group 元数据，
最后落实公开结果的 OID/NUMERIC typmod 与声明边界。opaque 中间类型留在内核，
不能映射成任意 PG 标量；最终输出无公开适配时明确拒绝，必要边界仍需显式 CAST。
原函数权限列表在装配前保留，仍按既有缓存/Portal 生命周期核验权限与参数签名。
该流程作用于 VALUES、Query19 关系特征、Query20 SubLinks 及受影响 scope；
相关子查询必须保留完整词法 root，其余 scope 的分析尚未全量迁移。

Query18 的分析与生产 builder 共用 `binder_types` 语义：算术及多态标量返回类型由 DuckDB 决定，
不根据 PG nominal 类型给中间结果加提示 CAST；`/` 使用原生除法并定型为 DOUBLE，
TextMeasure/TextPosition 的公开 INTEGER ABI 仍显式保持，用户声明的 CAST 也仍保留。
旧 Query1..17 继续按原编码和表达式合同解释，不以新 Describe 重解释历史计划。
Statement Describe、Portal Describe 和实际返回共用已冻结签名；不能根据本次参数值偷偷改类型。
实际 VALUES 图需[格式14 / Task21](task.md#task-v21-原生-values-图)，优化消除后按剩余图选协议。
实现与尚待完成的场景验证见[迁移记录](../../work-items/native-planning-completion.md#原生-values-接入)。

### 只规划解释 v1

```text
CSPARK_CLUSTER 1 explain_plan 1 PARTITIONS "frontend-principal" "CSPARK_BOUND_PLAN ..."
```

计划也可使用本页原生 Query 信封。partitions 为 1..10000（原生编译另受 1..4096 合同约束），
principal 必填且最多 256 字节，计划最多 512 KiB，整体沿既有 transport 消息限制。
请求没有 query/request ID，不登记 Query、不入队、不建立结果游标或执行目录，
不调用 write resolver，也不联系 Worker。master 解码后调用同一 `ClusterPlanResolver`，
因此授权、固定来源校验及编译失败不能被 Explain 绕过。

成功响应为不含 NUL、最多 512 KiB 的纯文本，前缀为：

```text
planning_path native|legacy
fallback disabled (explicit path selection)
worker_capabilities not_checked (validated before dispatch)
CSPARK_PLAN 1
...
```

`native|legacy` 在实际响应中为单个路径值。后续为 `describe_plan()` 的真实规划描述，
包含 Stage、Exchange、任务输入、策略原因及原生 Stage 的 `required_task_protocol`；
所需版本由片段合同推导，不表示已核查库存。它不是执行记录、容量保证或 Worker 兼容性证明。
原生 PG 普通 EXPLAIN 通过现有异步 RPC poll/wait/free 取得文本，再用 PG Explain 属性呈现。
CLI `explain --bound-plan` 同样按原生载荷标记选择编译器，不重新解析 SQL。

失败沿现有 `CSPARK_RESULT_ERROR` 信封返回：显式 `ClusterQueryError` 保持 SQLSTATE，
`std::invalid_argument` 为 0A000，分配失败为 53200，其他已捕获标准异常为 XX000；
诊断最多 4096 字节。frontend Explain 专用 RPC handle 解码该错误，不将规划拒绝改报为网络失败。
传输故障仍按原 RPC 语义处理。此接口不提供自动回退或重新执行许可。

原生规划的已知拒绝由 `NativeQueryPlanningError` 携带 phase/code/reason；phase 为
query_validation、source_binding、expression_adapter、native_binding 或 distributed_planning。
未归类的 DuckDB/系统异常保留原类型，不从消息文本推断 SQLSTATE。
PG 自身权限错误及来源完整性拒绝不能被视为切换规划器的信号。详见
[原生入口契约](../../design/frontend.md#原生规划诊断与-explain)与[验证记录](../../work-items/native-planning-diagnostics.md)。

### 分区结果提交（代码已接入，未验证）

PG SELECT 现在发送 `submit_cursor_plan 1 "request-id" PARTITIONS "principal" "CSPARK_BOUND_PLAN ..."`，参数和授权解析沿用 submit_plan，重复请求身份额外绑定交付方式，不能与 submit_plan/写入方式互换。此入口只供有界结果游标消费：status 的 key 为消费 token，bytes/sha256 为分区清单指纹，不注册可下载的合并 Parquet。旧 submit_plan、SQL submit 继续返回可下载文件，写入入口不变。PG 与 master 需同步升级，不自动回退重提，避免提交未知后换方式执行两次。

远端游标需要 Worker inventory v3 的 result_lease_protocol=1。旧 v1/v2 能力为 0，原整文件 submit_plan 可继续使用它们；submit_cursor_plan 在 Worker 实际提交前检查，遇不支持的选中节点返回执行失败 0A000，调用方需升级匹配 Worker，不自动改为本地下载或重新提交。当前没有按能力自动避开旧节点的混合集群路由策略。

正常 submit_cursor_plan 通过 execute_remote_partitioned 保留选中的 Worker 输出，并以原终态 fence/publication.receipt 发布 result-remote.txt；执行完成时不下载最终 payload。清单最多 10000 条/4 MiB，绑定内部 query、结果任务 Attempt、输出序号、owner/incarnation/key/bytes/SHA；execution.context 使用 remote_partitioned_query。恢复严格匹配有效结果任务和非失效选择回执，并显式返回 remote_result 标记；这是已发布选择的证明，消费前仍需检查 Worker 租约和实际 payload。旧独立 execute_partitioned API 保留本地 result-files.txt/result-data 的原恢复模式，不混用清单为 Parquet。

结果保留准备位于 Publishing 围栏之前：明确不可用或连接失败可以按原选中 Attempt 失效并交 DAG 重算，整轮未提交保留先尽力释放，再用新有效选择准备。重试受既有任务 Attempt/恢复预算限制；容量/身份/协议错误不自动重算。清单已发布后，不因消费期租约或文件失败重新调度，避免已交付行重复。

ResultCursor 按清单顺序逐分区获取：首次需要一个分区时先申请共享额度、确认/续租原 Worker 进程代的保留，再下载到当前查询 result-fetch，校验 bytes/SHA 后才交给单文件 DuckDB 流。下载及摘要均响应游标关闭；跳过空分区前也先关闭流、删除副本并归还额度。每查询最多保留一个下载分区，一个 chunk、一个待发行和上次编码批次；同序号重放不重新下载。关闭先中断/等待取数，再删除剩余本地副本。消费中发现缺文件、进程代变化、租约失效、摘要错误或资源不足会令该游标粘性失败，不能跳过行或重新执行；已返回的上一批仍按原序号精确重放，查询执行成功事实不变。

当前服务共享本地 payload 预算默认 8 GiB，QueryConsumptionOptions.result_staging_bytes 或 --result-staging-bytes 可覆盖，0 拒绝非空分区的消费。每次完整分区下载前申请，不等待其他消费者；不足在 fetch 时返回容量错误，查询仍可处于 succeeded，当前游标不会在容量恢复后跳过失败重试。EOF/Close 只有在流关闭且副本目录删除成功后才归还额度，删除失败保留到查询清理重试。文件系统可用空间另外检查，不是物理空间预留；单个分区仍须完整落地且不能超过本地剩余额度，尚未分块传输 Parquet 分区。容量错误通过独立消费错误响应传递 54000，不改变 query_status 的 succeeded/空 SQLSTATE。

Worker 保留独立于本地暂存预算，默认各 Worker 8 GiB/4096 条，初始 TTL 1 小时。活跃消费由服务每约 10 分钟按 Worker/query 批量续租；续租失败约 1 分钟后重试，逐分区下载前也单独确认/续租。只有用户操作续租服务消费期限；后台 Worker 续租不延长无人消费查询。显式 release/消费过期停止本地读取后，锁外尝试按 Worker 批量释放保留，再删除本地查询目录；远端通信或排空不确定时 Worker 继续计账至 TTL 回收，Master 本地 released 不宣称远端物理删除已确认。服务关闭保留的发布目录仅作诊断，不授权旧查询恢复；未续租 Worker 仍会到期；不支持 Worker 重启后的保留重建或持久游标偏移恢复。

本地预算不包含远端保留、元数据、DuckDB spill、源镜像、旧整文件下载接口及历史服务会话。这里按需指逐分区获取，不是边计算边输出，也不提供吞吐/峰值/取消时延的运行证据。PG/master/Worker 需使用包含结果租约协议的匹配构建；不自动回退重复执行。该条目的原记录未提供编译/运行验收，本次文档整理未补验。



## 结果游标 v1（已接入）

```text
CSPARK_CLUSTER 1 open_result 1 "request-id" "cursor-id" ROW_LIMIT BYTE_LIMIT
CSPARK_CLUSTER 1 fetch_batch 1 "request-id" "cursor-id" SEQUENCE
CSPARK_CLUSTER 1 close_result 1 "request-id" "cursor-id"
```

仅自有计划产生的显式 Schema 结果可打开；结果投影必须已纳入计划。每查询一个消费游标，同 ID/同限制 Open 重放返回不可变 descriptor（结果 token、完整字段 ID/名称/类型/精度/标度/可空性、协商限制）。不同游标/限制或关闭后重开拒绝；Close 幂等，Release 在游标关闭前拒绝。

Fetch 从序号 0 起。只接受下一序号或最近一次序号；最近批次原样重放以处理响应丢失，跳号、旧序号和终止批次之后继续拉取拒绝。下一批次隐式确认上批，最多保留一个编码批次、一个待发行和一个 DuckDB chunk。结果读取使用 master 独立连接、共享 64 MB 实例；不在全局 Query 锁下取数。Close 中断本连接并同步清理，不影响其他连接。精确 wire 行/字节双限制，超大单行显式报错，错误后不会跳过坏行继续。

正常 PG gateway 采用 `fetch_batch 2 "request-id" "cursor-id" SEQUENCE`。Master 以独立有界工作池（4 个工作线程、最多 64 个排队作业）执行下载/校验/取批，RPC 不等待分区就绪：未完成或队列满返回 `CSPARK_RESULT_PENDING 1 SEQUENCE`。该响应最多 128 字节，严格验证版本、序号、NUL 和尾部，不是行批次或 EOF。PG 保持当前序号，约 25 ms 后继续轮询；请求会续服务消费租约，PG 辅助线程仍检查停止，不把分区下载时间计入一次 500 ms RPC。数据/消费错误就绪后沿原响应格式交付；不增大普通 RPC 超时来等待整个分区。

每个游标首次 Fetch 固定 v1 或 v2，不能混用；v2 每查询仅一个在途序号，同序号轮询复用原 future，不启动第二次取数，不同在途序号拒绝。结果就绪取出后才释放 future，响应丢失仍由游标最后批次重放。工作结果和游标重放共享同一个不可变编码字符串，避免每个待领取 future 再保留一份大批次。Close 撤销在途取数并保留原同步清理规则，关闭后不交付迟到 future；服务关闭先关闭游标，再排空工作池，最后销毁 RPC。旧 fetch_batch 1 保留同步行为；匹配 PG/master 构建使用 v2，不自动切换版本重提。异步队列满表示等待，不扩大磁盘额度或绕过取消。

Fetch 的数据读取失败返回 `CSPARK_RESULT_ERROR 1 SQLSTATE "message"`，这是消费响应而非 Query 执行失败、数据批次或 EOF。message 最多 4096 字节，wire 最多 16 KiB，独立于协商的数据批次字节上限；SQLSTATE 必须五位大写字母/数字且非 00000，版本/尾部/引号/NUL/上限严格校验。decode_result_batch 在识别该响应后抛出带状态的 ResultFetchError，PG 网关保留状态到 C ABI。Master 本地分区容量不足为 54000，远端租约/传输失效为 08006，取消为 57014，分配失败为 53200，已有非法参数为 0A000，不能精确归因的错误保持 XX000；不从消息字符串猜码，也不据此自动重算。游标保留错误状态及最多 4096 字节消息，包含空消息；后续同失败序号保持同类型失败，之前成功的最后批次仍可重放。请求序号/身份等畸形控制请求仍按原 RPC 错误处理。

`CSPARK_RESULT_BATCH 1` 携带序号、列数、end 及 rows；end 可随最后一批数据或空批返回。NULL 和空串分别编码，非 NULL 是规范文本的十六进制字节；SQL 类型由 descriptor 决定。最大 1024 行/1 MiB，最小 256 B。字符串中的 NUL 能穿过该中立传输层，但 PG 类型是否可表示须由 PG 入口另行拒绝。



## 消费租约与提交未知时取消

类型化提交从接收起即有消费租约，默认 30 秒；相同内容 SubmitPlan、Status、OpenResult、FetchBatch 续租。调用方在规划/计算等待和 Portal 挂起期间也必须定期 Status，超过期限即视为放弃，不因服务端仍在计算而自动续租。后台默认每 250 ms 检查，先围栏新操作、取消共享调度与在途执行，再在 Query 锁外关闭结果连接，待执行退出和引用清理后释放结果及查询目录。释放身份持久标记阻止迟到重试重执行；停止服务也关闭全部结果连接。此租约是进程死亡的兜底机制，不能代替正常 End/错误回调的主动取消关闭。旧 SQL 兼容入口仍用显式 Release，无此租约。

Cancel 未知 request-id 也可返回 accepted 并记录取消围栏；迟到的 SubmitPlan 只绑定原请求内容并进入 cancelled，不能开始规划或调度。已释放 ID 的 Cancel 返回 terminal。该内部接口要求可信集群调用者；记录的有效期为当前 master 服务命名空间，master 重启不承诺自动重放/HA。



## 结构化 Query 状态 v1

`CSPARK_CLUSTER 1 query_status "request-id"` 返回 `CSPARK_QUERY_STATUS 1 "id" state phase "sqlstate" "message"`，并续消费租约。phase 为 admission/planning/execution/publication/result；非错误状态 SQLSTATE 为空，cancelled 为 57014；规划阶段的 `std::invalid_argument`（不支持的计划/表达式）与 Worker 能力拒绝返回 0A000，保持前端相同异常的分类；当前不能结构化归因的其他规划/Worker 异常明确返回 XX000，保留最多 4096 字节诊断，不通过错误字符串猜测数据库错误码，也不承诺这些错误可重试。PG 自身解析/绑定/权限/取消的原生 SQLSTATE 应由 PG 保持。协议畸形/身份冲突及传输不可达仍是 RPC 错误，不冒充 Query 已经失败。旧 status 文件接口保留兼容。



## 固定读取上下文 v1

`CSPARK_CLUSTER 1 read_context 1 "principal" COUNT "registered-source" ...` 返回 `CSPARK_READ_CONTEXT 1 COUNT "BoundPlan source binding" ...`，当前一次最多 129 个不同来源（最多 128 个关系输入加一个 INSERT 目标）。绑定仅含名称、Schema、可选固定 Catalog revision/metadata URI/原生或内部 snapshot，无物理文件、PG OID 或授权执行的 SQL。它是不可变读取身份，不持有独立长期事务；SubmitPlan 必须再次校验来源和固定版本。多表绑定逐表固定，不声称已有跨表原子 Catalog 快照。

默认 coordinator 现已安装此解析器和 SubmitPlan，允许 `--table NAME=FILE`（本地验收）及 `--catalog-table NAME=CATALOG_NAME --catalog ENDPOINT --extensions PATH`（当前 LocalFileIO Iceberg）。Catalog 按读取上下文的固定 revision 重新解析；lowering 检查表 ID/metadata/snapshot/Schema 一致，不能用最新 head 替换已固定版本。CLI `--frontend-role ROLE` 配置可信 frontend 可转交的角色集合（缺省 postgres）；PG 表权限仍须 PG 自身检查，此集合不构成 RPC 密码认证或细粒度业务 ACL。

默认 coordinator 不安装逐查询私有 PG 编译器；旧 SQL 服务需显式 `--sql-compat on`，仅本地表。生产 frontend 在每次执行刷新该上下文，复核 Schema 后提交；snapshot 已固定的 SubmitPlan 在 head 变化后仍按原 revision 解析。



## 只读执行观测 v2

`CSPARK_CLUSTER 1 observe` 返回 `CSPARK_OBSERVATIONS 2 OBSERVED_AT_MS COUNT`，随后每条记录依次为：quoted request-id、state、phase，毫秒 Unix created/started/finished（0 为未知），quoted error、actual execution plan、Attempt events、Coordinator timings JSON、Stage statistics、Worker Attempt timings。OBSERVED_AT_MS 是 master 最近采样的 Unix 毫秒时间。Web 读取器仍接受无新增计时文本的 v1。文本编码与现有 `std::quoted` 协议一致，可包含换行。

最多返回最近 16 个活跃请求及最近 16 个已释放请求。计划/事件分别限 32 KiB，timings/statistics 分别限 8 KiB，Worker Attempt timings 限 32 KiB；诊断可能截断，不作为调度决定或完整审计记录。已释放记录只留内存诊断文本，不保留结果或任务文件，随 master 重启清空。接口不续消费租约、不打开游标、不改变查询状态。

frontend 生成的随机 request-id 使用 `pg-PID-RANDOM` 形式；PID 是提交该请求的 PG backend PID，不是 postmaster PID。Web 为每条 SQL 使用独立 PG 连接，以 libpq 的 backend PID 和时间范围关联 master 生成的实际身份，不自行生成或提交 master Query。该命名只提供观测关联，不提供认证。

`CSPARK_CLUSTER 1 sources` 返回 `CSPARK_SOURCES 1 COUNT`，随后每项为 quoted source、Catalog endpoint、完整 Catalog table 名称。映射由 CLI 部署时注入（当前仅 `--metadata` 来源），不枚举数据文件、不 acquire 快照、不续租。Web 以此关联 SQL 别名与 catalog 表，不能从表名或 Schema 相似性推测身份。

Attempt events 保持原五个字段和 `round=`，新增可选 `started_ms=`、`finished_ms=`、`duration_ns=`。开始指 Worker 接收确认，结束指 master 观测到终态；duration 来自 master 单调时钟。invalidated 不覆盖已完成时长；恢复但没有原始开始事件的 Attempt 不补造计时。Worker 实测记录另存 `task-timings.log`，每行为 quoted task-name、stage-round、下述 `CSPARK_ATTEMPT_TIMINGS` 文本。



## 内部表写入提交与确认（T02）

新增 `submit_write_plan 1 "request-id" PARTITIONS "principal" "CSPARK_STATEMENT 1 INSERT …"`，以及 `write_result 1 "request-id"`。Statement 内携带两个 quoted BoundPlan：输入查询和 identity target binding。target 只有稳定身份、Schema 和固定版本，不带数据文件或 SQL 文本；现有 SELECT 的 submit_plan/BoundPlan wire 不变。Statement 总大小仍限 512 KiB；master 入口验证目标必须是已注册内部表，并注入 Writer sink 和事务发布回调。相同身份绑定完整 Statement、角色与分区配置，重发不重复执行。

输入查询可使用原生Query信封；目标binding仍独立，Statement与写入确认wire不变。原生终端表输出要求[Task23](task.md#task-v23-原生片段表输出)，不提升原生图格式。该组合已实现并完成所选端到端验证，见[工作项](../../work-items/native-insert-select.md)。

write_result 只对已确认成功的写入返回 `CSPARK_WRITE_RESULT 1 "operation" "table-id" "metadata" ROWS REVISION`。PG 校验操作/目标身份和提交版本，返回 INSERT 0 ROWS，不打开结果游标。写入提交未知为 08007，明确版本冲突为 40001；不根据异常字符串猜错误码。

master 在有效终端输出选择后，在查询锁下从 execution 进入 publication，随后在锁外调用事务发布。此前取消可阻止发布，此后 Cancel 返回 terminal（表示取消太迟），消费租约及正常停机等待发布结果，不把已提交状态改为 cancelled。发布结束后继续既有消费/释放流程；持久事务回执不随 Query 目录删除。调用方中断不得重新生成身份盲目追加；PG 保留最近写入操作 ID 供查询，backend/服务死亡按持久日志人工确认，不承诺 master HA。

coordinator 新增 `--internal-table NAME=TABLE --catalog ENDPOINT --internal-warehouse ROOT`，内部读取使用 C++17 CatalogClient 和 InternalTableFormat；旧 `--catalog-table`/`--metadata` 仍走既有 Iceberg 路径。新增能力需要配套前后端/PG patch，不宣称旧服务可接受新写协议或任意外部 Catalog 可写。



## PG 私有函数权限元数据（Portal ABI 2）

Query/PlannedStmt保存转换前原始函数OID列表，PG负责分析期/规划期和每次Portal适配的EXECUTE权限检查。数值重绑定、聚合降低和缓存重用不能丢原始身份；未知身份/权限不足在远端会话启动前失败。该列表不进入本协议的BoundPlan字段，不授予Master处理PG权限的职责，LocalPlan v25/既有wire不因此变版。旧ABI安装/部署须保留并新目录升级，模块与PG补丁摘要/ABI必须一致。




## 查询内共享根（BoundPlan v5）

SubmitPlan和ReadContext外壳不变，v5计划只在v4关系图之后追加共享根ID元数据，格式见[公共计划](bound-plan.md#v4v5-编码结构)。PG的CTE名称/层级、ctePlanId/cteParam与CTE_SUBLINK均在converter/adapter内结束，不进入master协议；每次引用通过普通Project保留独立字段身份。Master继续决定共享根的物理执行边界和各消费者分布，Worker仅执行原生LocalPlan。生产部署须使用支持v5的匹配master；旧接收端应拒绝未知计划版本，不做降级复制或SQL重生成。Portal核心ABI2及既有Task/ExecutionPlan协议不因此变版。


零来源公共空关系：内嵌LocalPlan v35的有类型Empty图可没有来源绑定。Gateway不发送count=0的read_context（原请求/响应仍要求正来源数），直接提交已验证的类型化空图；Submit和master lower仍校验principal，PG原表/函数权限检查仍执行。INSERT的目标仍加入来源刷新集合，不因输入为空而省略目标绑定。



## BLOB结果单元格

公共Schema的Blob类型（10，LocalPlan最低v41）在结果单元格中使用`\x`加小写十六进制表示原始字节；空BLOB为`\x`，NULL使用缺失标记。传输层仍走既有单元格编码/协商字节限制，不把原始NUL当作字符串结束。该表示只用于结果传输，Worker计算、比较/Hash和Parquet仍为原生BLOB。PG映射bytea/OID17，文本/二进制结果由PG原生协议生成。类型和大小边界见[BLOB接入](../../work-items/blob-type.md)。



## TIMESTAMP结果单元格

公共Timestamp（11，LocalPlan最低v42）固定微秒、无时区，结果单元格为ISO年月日及时间，按需保留最多六位小数；公元前年份用正年份并在完整时间后追加` BC`。正负无穷为`infinity`/`-infinity`，NULL仍使用缺失标记。PG以原生timestamp/OID1114输入并生成客户端文本/二进制结果，会话DateStyle只影响客户端显示。Worker、Shuffle、Parquet保留原生TIMESTAMP。PG与DuckDB可表示的有限时间范围不同，越界明确失败，不截断、饱和或转换为其他类型；见[TIMESTAMP接入](../../work-items/timestamp-type.md)。



## TIME / TIMESTAMPTZ结果单元格

Time（12）和TimestampTz（13）最低LocalPlan v43，固定微秒。TIME用HH:MM:SS及最多六位小数，保留24:00:00。TIMESTAMPTZ传输先按UTC微秒拆解为ISO日期时间，有限值显式追加`+00`，BC仍在完整时间末尾；无穷与NULL沿用TIMESTAMP表示，不读取Worker本地时区。PG原生输入构造UTC时间点，再按客户端所需文本/二进制格式及会话TimeZone输出。原始命名时区/输入偏移量不是类型值的一部分。范围与限制见[时间类型接入](../../work-items/temporal-types.md)。



## 窄/无符号整数来源

LocalPlan v44新增TinyInt（14）、UTinyInt（15）、USmallInt（16）、UInteger（17）、UBigInt（18），无precision/scale；元信息及原生中间结果保持原类型，整数结果单元格用精确十进制文本。PG绑定来源时分别映射OID21/21/23/20/1700，UBigInt外表必须NUMERIC(20,0)。转换器在原生Input后放入逐字段精确拓宽Project，再交给PG已绑定的较宽表达式；这不是重写来源Schema或用DOUBLE代替无符号整数。映射、参数/结果和范围见[整数接入](../../work-items/integer-types.md)。

## 原生整数生成器与 ProjectSet

Query22 / Composition14在已有作用域合同上增加受限整数生成器输入和单目标ProjectSet。
输入携带声明INTEGER/BIGINT、start/end/step表达式和ordinality；ProjectSet携带生成器及阶段
BeforeGroup、BeforeWindow、AfterWindow、AfterOrder。目标/分组/窗口/排序引用决定seed位置，
DISTINCT ON有显式ORDER且未引用生成列时须保留先选seed后展开；无显式ORDER则先展开再选每组一行，tie值不作额外承诺。LIMIT/OFFSET消费展开后的行。
不引入PG计划节点或旧自有生成状态，公共builder经绑定时消除的私有TABLE工厂构造官方GET/ProjectedInput流式in-out图，最终不留lateral。
实际图协议为[Task24](task.md#task-v24-流式整数生成器)，不能按Query版本一律升Task。
旧单SRF范围、明确拒绝与已完成的所选验收见[工作项](../../work-items/native-generators.md)。


### Native Query23 / Composition15：FETCH WITH TIES

沿用Composition14的所有字段，每个block尾增加 `with_ties BOOL`，仅Query23允许true；Query23必须含真实TIES block。
C ABI尾部native_with_ties记录递归feature，缓存签名核每block标记；旧22及以下不重新解释。
OFFSET/COUNT仍在原scope绑定，公共builder用完整ORDER的原生排名组合，不新增Task版本或局部peer裁剪。
零/NULL数量保原LIMIT路径。已实现范围与实际验收见[工作项](../../work-items/native-with-ties.md)。
