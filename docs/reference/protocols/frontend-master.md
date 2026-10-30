# frontend–master 类型化查询与结果接口

旧 SubmitSql RPC 与 SQL 字符串编译回调已删除；未升级的客户端调用该旧方法会被拒绝，不回退到查询编译。当前提交接口只接收带 principal 的 NativeQuery/Statement。

内部接口由 `proto/transport.proto` 的 `Cluster` 服务和 `proto/values.proto` 定义。`ClusterClient` 直接发送/接收生成消息；PG 本地 C ABI、保存计划和检查点的文本格式不作为 RPC 正文。部署见[frontend 指南](../../guides/deployment/frontend.md)，通用生命周期见[transport](transport.md)。

## 计划提交与固定来源

| 方法 | 请求 | 结果 |
|---|---|---|
| DescribeNative | principal、独立原生分析值（最多512KiB） | 独立分析结果或结构化SQLSTATE；不创建查询/Stage/Task |
| ExplainPlan | principal、partitions、独立保存计划值（最多512KiB） | 实际规划描述或结构化SQLSTATE；不派发Worker |
| SubmitPlan / SubmitCursorPlan | request_id、partitions、principal、NativeQuery | accepted |
| SubmitWritePlan | request_id、partitions、principal、输入 NativeQuery、目标 SourceBinding | accepted |
| ReadContext | principal、去重来源名称列表 | 同序结构化来源绑定 |
| QueryStatus | request_id | id、state、phase、sqlstate、message |
| QueryArtifact | request_id | state、detail、key、bytes、sha256 |
| CancelQuery / ReleaseQuery | request_id | accepted/terminal 或 released |
| WriteResult | request_id | operation、table_id、metadata、rows、revision |

集群请求最多 1 MiB，单个 NativeQuery 的 Protobuf 大小最多 512 KiB；身份限制为 1..80 个受限 ASCII 字符，partitions 为 1..10000，principal 必填且最多 256 字节。NativeQuery 拥有绑定语义、字段和 Schema，不能授予任意物理文件绑定。master 注入的解析器复核授权、固定来源及版本，再进入 C++ lowering 和原调度链。

请求身份绑定规范化计划、principal、partitions 和交付方式。同内容重发确认原请求，不重新解析来源或执行；更换 SQL/Plan/写入/游标方式、参数或身份拒绝。释放身份不能重新执行。CancelQuery 对尚未知的 ID 保存取消围栏；迟到提交只绑定该身份并进入 cancelled。

NativeQuery / SourceBinding 按其[现行版本合同](bound-plan.md#当前格式与交接)校验，外层格式不替代内嵌 LocalPlan 及必须降低的语义要求。

ReadContext 一次支持 1..129 个不同来源，包含名称、Schema 和可选固定 Catalog revision/metadata URI/snapshot；不携带 PG OID、物理文件或可授权 SQL。Submit 再次校验固定版本，不追随最新 head；多表逐表固定，不声明跨表原子 Catalog 快照。零来源字面/空关系不调用空 ReadContext，提交仍校验 principal。PG 的对象/函数权限仍归 PG；principal 是受信任 frontend 上下文，不是 RPC 的密码学认证。

### 原生 Query 值信封

默认PG原生路径使用类型化SubmitCursorPlan、ReadContext、状态/取消和结果接口；以下描述 NativeQuery 的独立值编码，不是RPC文本正文。
表达式计划为 `CSPARK_NATIVE_QUERY 2 "CSPARK_NATIVE_VALUES 1 ..."`；仍可读取原 v1 信封。
聚合计划为 `CSPARK_NATIVE_QUERY 3 "CSPARK_NATIVE_VALUES 2 ..."`，在旧 group 字段之后、
projections 之前追加 aggregation 布尔、groups 数量与表达式、having 布尔与可选表达式。
聚合调用在 v3 内以白名单 Scalar 名称 count_star/count/sum/min/max/avg 表达，分别为零/一元；
显式分组列表允许零或多个键。该版本使用 DuckDB 完整聚合语义，不编码 partial 状态。
v2 复用来源/字段/表达式的值布局，独立校验结构、白名单及声明签名，不调用旧逻辑计划
的列投影限制或算术类型推断。v1/v2/v3 内部头不能混用，不允许降级重解释。载荷不携带
PG 对象、业务 SQL、文件或 DuckDB 对象；`NativeQuery.native_query` 保留路线标记。查询信封不允许递归包装或内嵌 INSERT；写入用途由外层 StatementPlan 承载，见[原生 INSERT SELECT](../../work-items/native-insert-select.md)；旧 v1/v2 不接受聚合，
旧格式编码不变，未知版本、尾随字段与不符形状拒绝。它不是任意 DuckDB AST 的 wire ABI。

单源计划使用独立 `CSPARK_NATIVE_QUERY 4 "CSPARK_NATIVE_VALUES 3 ..."`。
内部布局沿用聚合值格式，但 `relations` 必须为 1，`join` 后增加存在布尔且必须为 0，
其余 filter/group/aggregation/groups/having/projections/Schema 顺序不变。非聚合单源同样使用 v4，
aggregation 为 0、groups 为空、having 为 0；不允许凭 v4 表达双源或无来源查询。
PG 优化后变为无来源的图只属于 master 编译产物，不改变值信封的来源合同。
旧 v1/v2/v3 保留双源与 Join 的原布局，v4 不可降级或与旧内部头混用。
上述旧私有PG缓存壳不再生成或读取；当前统一使用内部composition查询壳_4。公开历史值codec仍按原合同读取。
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
CLI `explain --native-query` 同样按原生载荷标记选择编译器，不重新解析 SQL。

失败沿现有 `CSPARK_RESULT_ERROR` 信封返回：显式 `ClusterQueryError` 保持 SQLSTATE，
`std::invalid_argument` 为 0A000，分配失败为 53200，其他已捕获标准异常为 XX000；
诊断最多 4096 字节。frontend Explain 专用 RPC handle 解码该错误，不将规划拒绝改报为网络失败。
传输故障仍按原 RPC 语义处理。此接口不提供自动回退或重新执行许可。

原生规划的已知拒绝由 `NativeQueryPlanningError` 携带 phase/code/reason；phase 为
query_validation、source_binding、expression_adapter、native_binding 或 distributed_planning。
未归类的 DuckDB/系统异常保留原类型，不从消息文本推断 SQLSTATE。
PG 自身权限错误及来源完整性拒绝不能被视为切换规划器的信号。详见
[原生入口契约](../../design/frontend.md#原生规划诊断与-explain)与[验证记录](../../work-items/native-planning-diagnostics.md)。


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

## 分区结果与结果游标

SubmitCursorPlan 保留选中的 Worker 分区输出，QueryArtifact 的 key 是消费 token，bytes/sha256 绑定分区清单，不提供合并文件下载。原整文件交付仍由 SubmitPlan 明确选择，不因下载失败自动换方式重新执行。

保留清单绑定 Query、结果 Task Attempt、输出序号、owner/incarnation/key/bytes/SHA-256，最多 10000 条/4 MiB；它只证明已发布选择，消费还须核对原 Worker 租约及 payload。保留准备在 Publishing 围栏之前；明确不可用可按原 Attempt 预算失效重算。清单发布后不因消费失败重算，避免已经返回的行重复。

| 方法 | 请求 | 响应 |
|---|---|---|
| OpenResult | request_id、cursor_id、ResultLimits(rows,bytes) | token、完整类型化 Schema、协商限制 |
| FetchBatch | request_id、cursor_id、sequence | 相同序号及 batch / pending / error 三者之一 |
| CloseResult | request_id、cursor_id | closed |

每个查询一个消费游标；相同 ID/限制 Open 重放同一 descriptor，不同 ID/限制或关闭后重开拒绝。Fetch 从 0 起，只接受下一序号或最近一次序号；最近批次重放不再次读文件，跳号、旧序号和 EOF 后新取数拒绝。下一序号隐式确认上一批。

ResultBatch 包含 sequence、columns、end 和行。每个单元格的 optional bytes 区分 NULL 与空值；非 NULL 仍按 Schema 使用规范标量表示，文本不再做十六进制消息封装。BLOB、时间及非有限值的计算/PG 映射规则见下文和类型参考。最多 1024 行/1 MiB，最小 byte limit 为 256；按 Protobuf 大小及响应围栏预留空间构造有界批次，超大单行明确失败，不跳过坏行。PG 仍自行检查本地类型是否可表示 NUL 等值。

master 使用 4 工作线程、最多 64 排队作业的独立取数池。下载/摘要/读批未完成或队列满时，FetchBatch 返回 pending，PG 保持序号约 25ms 后继续请求；每查询仅一个在途序号，同序号复用 future，不能在 pending 期间启动另一序号。游标与 future 共享不可变类型化批次；Close 中断/等待取数，关闭后不交付迟到结果。取批和关闭不持有 Query 全局锁。

消费错误独立携带五位 SQLSTATE 和最多 4096 字节诊断，不改变已经成功的 Query 执行事实：暂存容量为 54000、远端租约/传输为 08006、取消为 57014、分配失败为 53200、非法参数为 0A000、其他为 XX000。不从字符串猜码。失败序号保持同一错误，上一成功批仍可按原序号重放。

首次消费某分区时先申请共享暂存额度、确认原 Worker 进程代保留、完整下载并核对 bytes/SHA，再交给单文件 DuckDB 流。每查询最多保留一个完整分区、一个 DuckDB chunk、一个待发行及最近批次；空分区切换、EOF、Close 都先关闭流/删除副本再归还额度。删除失败保留计账至清理重试。当前仍须完整分区落地，不是边计算边输出或 Parquet range 消费。

本地结果暂存默认 8 GiB，`QueryConsumptionOptions.result_staging_bytes` / `--result-staging-bytes` 可覆盖；额度不足直接返回容量错误，不等待其他消费者。文件系统可用空间另行检查，不是物理预留。Worker 保留默认各节点 8 GiB/4096 条、初始 TTL 一小时；活跃服务每约十分钟按 Worker/Query 续租，失败约一分钟后重试，逐分区消费也确认租约。后台保留续租不延长用户消费期限。

## 消费租约、终态与写入

类型化提交起即有消费租约，默认 30 秒。重复 Submit、QueryStatus/QueryArtifact、OpenResult、FetchBatch 续租；frontend 在等待和 Portal 挂起时也须定期查询状态。后台默认每 250ms 检查失联消费者，先围栏操作/取消执行，再锁外关闭游标并等待清理。释放 tombstone 阻止迟到重执行。

写入在有效末端 Attempt 选择后，Query 锁内裁决进入 publication，再锁外执行原事务提交。此前取消可阻止提交，此后取消返回 terminal，不能把已发布结果改为 cancelled。提交未知保留原 operation ID，不能新建身份盲目追加；WriteResult 确认 operation、目标及提交 revision 后，PG 返回 INSERT 0 rows。提交未知为 08007，确定版本冲突为 40001。PG 本地事务不成为业务表提交权威。

Release/消费过期先停止本地读取，再锁外按 Worker 批量释放保留和删除本地目录；远端确认未知继续由 Worker 计账至 TTL，master 本地 released 不代表远端已经删除。停服关闭游标并排空取数池；不支持 master 重启后的查询恢复、Worker 重启后保留重建或持久游标偏移恢复。

## 只读观测

Observe 返回 observed_at_ms 和最多最近 16 个活跃、16 个已释放查询的结构化记录：身份、state/phase、创建/开始/完成时间、诊断、实际计划、Attempt events、Coordinator timings、Stage statistics、Worker timings。计划/events 各限 32 KiB，timings/statistics 各 8 KiB，Worker timings 32 KiB；只作观测，不授权结果复用、调度或完整审计。

Sources 返回部署注入的 source/endpoint/table 映射，不读取文件、不 acquire 快照、不续租。Diagnostics 返回既有只读诊断内容。PG request-id 仍使用 backend PID 与随机数；控制台通过原生 PG 连接关联实际请求，不另行提交业务查询。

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
