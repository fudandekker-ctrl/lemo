# frontend–master 类型化查询与结果接口

旧 SubmitSql RPC 与 SQL 字符串编译回调已删除；未升级的客户端调用该旧方法会被拒绝，不回退到查询编译。普通提交使用带 principal 的 NativeQuery/Statement。DuckDB Frontend 还可通过[认证交接](#authenticated-duckdb-lp)提交已绑定的逻辑计划。

内部接口由构建时组装的 `transport.proto` 中的 `Cluster` 服务及 `values.proto` 定义。`ClusterClient` 直接发送/接收生成消息；PG 本地 C ABI、保存计划和检查点的文本格式不作为 RPC 正文。部署见[frontend 指南](../../guides/deployment/frontend.md)，通用生命周期见[transport](transport.md)。

<a id="duckdb-client"></a>
## DuckDB 客户端与前端服务

[DuckDBFrontend](../../../modules/frontend/duckdb/protocol/duckdb_frontend.proto) 仅由前端监听。SQL 只从客户端发送到前端。服务通过已有 Cluster 方法与 Master 通信，不开放直接提交任意计划的接口。

- 新调用从地址列表中随机选起点，环形探测可用副本。`Ready` 比较角色、分区数与读取范围（精确来源集合或受管 schema）的摘要和 Master 的运行实例身份。摘要用于一致性检查，不承担认证。Web 仅使用声明 `supports_web_queries` 的副本，避免旧服务忽略分区参数或拒绝结果保留。参考 gRPC 1.76.0 的 `round_robin.cc` 中 Picker 随机起点与 `client_lb_end2end_test.cc` 的轮转用例，单语句 CLI 在应用层选择地址，按方法限制重试。
- `Execute` 接收一条最多 512 KiB 的 SQL。`sql` 沿用原字段号，普通读返回查询编号和绑定字段，EXPLAIN 返回规划文本。与 `sql` 互斥的 `explain_sql` 仅规划，不提交任务，旧服务读取不到可执行语句。`query_partitions` 可选，未传时使用服务端配置，显式值限 1–4096，作用于本次规划或提交。每次执行最多提交一次。未收到提交结果时报告状态未知，不自动重发。未取得编号的提交由 Master 消费租约兜底。
- 查询建立后，前端按原查询编号转发下表的 WaitQuery、OpenResult、FetchBatch、CloseResult、CancelQuery、ReleaseQuery。网络中断或繁忙时客户端在有界时间内尝试同池的下一地址。保持游标、限制和批次序号，批次重组状态留在客户端。CLI 关闭后释放，Web 预览读完后用下述 `retain_ms` 保留结果。释放回复丢失后仍可能收到查询已不存在的错误。
- CLI 与 Web 等待查询终态时，先按原顺序尝试同池副本。若一轮均未成功，且有副本在 `WaitQuery` 返回 `RESOURCE_EXHAUSTED`，可向最后一个返回忙的副本按原编号追加最多 7 次等待。退避从 2ms 翻倍至 20ms，探测、等待和退避共用本次观察的 12 秒窗口。取消、窗口耗尽或追加尝试出现其他错误时停止重试。成功取得运行中状态后，下一次观察重新计数。仅探测繁忙不触发追加等待，提交、续租心跳及取消后的清理不使用这组重试。
- 不迁移客户端进程状态，不覆盖 Master 或 Catalog 故障。SQL 和权限错误直接返回。传输沿用内部明文 gRPC，只适用于同一受信任角色的网络边界。

## 计划提交与固定来源

| 方法 | 请求 | 结果 |
|---|---|---|
| DescribeNative | principal、独立原生分析值（最多512KiB） | 独立分析结果或结构化SQLSTATE；不创建查询/Stage/Task |
| ExplainPlan | principal、partitions、独立保存计划值（最多 512 KiB）或 SignedProjection，二者互斥 | 实际规划描述或结构化SQLSTATE；不派发Worker |
| SubmitPlan / SubmitCursorPlan | submission_version=1、partitions、principal、NativeQuery | QuerySubmission.query_id |
| SubmitCursorPlan（认证 LP） | submission_version=2、partitions、principal、SignedProjection，禁止同时携带 NativeQuery | QuerySubmission.query_id |
| SubmitWritePlan | submission_version=1（追加）、2（分区覆盖）、3（客户端操作身份）、4（COW DELETE）、5（COW UPDATE）、6/7（固定文件合并）、8（类型化分区覆盖）、[9/10（作业文件导入）](#作业文件导入)。携带 operation_id、partitions、principal、输入 NativeQuery、目标 SourceBinding 和对应模式的字段 | QuerySubmission.query_id |
| ReadContext | principal、去重来源名称列表、可选 ProjectionHello | 同序结构化来源绑定、可选 ProjectionGrant |
| QueryStatus | request_id | id、state、phase、sqlstate、message |
| WaitQuery | request_id、wait_ms（1..1000） | 同 QueryStatus；终态立即回复，否则有界等待 |
| QueryArtifact | request_id | state、detail、key、bytes、sha256、sealed_empty、empty_result |
| CancelQuery / ReleaseQuery | request_id | accepted/terminal 或 released |
| WriteResult | request_id | operation、table_id、metadata、rows、revision |
| LookupWriteReceipt | frontend 派生的 operation、principal | TM 状态及已提交回执，或结构化 SQLSTATE |

`DescribeNative` / `ExplainPlan` 在[独立有界规划池](../../design/master.md#metadata-planning-isolation)完成后回复。登记锁繁忙或队列满返回 `RESOURCE_EXHAUSTED`，停服拒绝返回 `UNAVAILABLE`；已接纳请求保留原 SQLSTATE 错误正文，协作式取消使用 `57014`（客户端期限或主动取消也可能先得到对应传输状态）。超时不保证底层调用已退出；这些只读请求重试不重放查询或写入。

`ClusterClient` 对 DescribeNative、普通 ExplainPlan、ReadContext 的 `RESOURCE_EXHAUSTED` 最多尝试 8 次，退避从 2ms 翻倍至 20ms，各次发送共用原调用超时预算。其他传输状态及结构化 SQLSTATE 不自动重试；查询和写入提交仍只发送一次。

集群请求最多 1 MiB，单个 NativeQuery 的 Protobuf 大小最多 512 KiB；身份限制为 1..80 个受限 ASCII 字符，`partitions` 承载 `query_partitions`，范围 1..4096，principal 必填且最多 256 字节。NativeQuery 拥有绑定语义、字段和 Schema，不能授予任意物理文件绑定。master 注入的解析器复核授权、固定来源及版本，再进入 C++ lowering 和原调度链。

<a id="query-submission-identity"></a>
查询 ID 由 master 以本次服务启动身份和内部递增编号生成，只表达唯一身份，不参与执行或完成顺序。每次提交创建新查询；提交不携带查询 ID，也不自动重放。提交回复丢失时执行结果未知，客户端主动重做属于新查询；未取得 ID 的查询由消费租约回收。后续 request_id 字段均指返回的查询 ID。取消只作用于已登记查询；释放成功或租约清理完成后移除登记，未知、已释放或已过期 ID 明确拒绝，不保存历史取消/释放集合。写入 operation_id 由客户端在提交前生成，独立于查询 ID，事务层继续负责提交确认和幂等；提交未知不能盲目以新 operation_id 重写。

提交请求的旧字段号 1 保留不用；普通 NativeQuery 读提交要求 submission_version=1，认证 LP 仅由 SubmitCursorPlan 按上表接收。客户端操作身份采用写入版本 3，以便旧 Master 在接纳前拒绝。Master 通过只读 TM 回执接口核对该身份，要求 TM 支持此接口后才开始写入。客户端、master 和 PG 网关须使用匹配协议。

NativeQuery / SourceBinding 按其[现行版本合同](bound-plan.md#当前格式与交接)校验，外层格式不替代查询和来源的独立校验。

<a id="authenticated-duckdb-lp"></a>
### DuckDB 绑定计划的一次性交接

[前端](../../../modules/frontend/duckdb/src/service.cpp)和 Master 用 `LEMO_DUCKDB_PLAN_KEY_FILE` 指向同一份独立密钥。单表与双表共用[一套消息](../../../modules/query/api/protocol/schema/transport_submit_plan_request.proto.inc)，不协商 LP 版本。提交外层的 `submission_version` 区分普通计划与认证载荷。该认证只用于受信前端的 LP 交接，不替代来源授权或通道保护。

1. ReadContext 的请求认证覆盖引擎构建标识、主体、有序来源、分区数和随机数。Master 只有在策略允许且取得固定快照时才能签发凭证。双来源必须是两个不同的表。[共享 CTE 双分组与自连接](../../development/develop-execute.md#bound-cte-groups)只计定义中的一个来源，两个读口的绑定留在 LP 内。绑定大小上限为 64 KiB。
2. [凭证](../../../modules/query/runtime/master/src/query/projection_tickets.hpp)绑定本次来源及快照，限签发它的 Master 实例使用，有效期 30 秒，最多同时保留 256 张。签发时不占用读取租约。`ProjectionGrant.shared_join_allowed` 的真假均纳入签名，Master 留存签发值。仅单来源、允许 JoinOrder 且未强制右侧广播时可置真。为假时仍可提交普通单表或共享分组 LP。前端和 Master 须同步升级，旧签名无法通过认证。无密钥、未获凭证或形态不支持时，前端在提交前沿用普通绑定。已接纳的形态若导出载荷超过 512 KiB，从同一次绑定生成普通请求。
3. SignedProjection 认证本次凭证、调用用途和完整载荷。载荷含同序别名、公开列、绑定环境及 LP。Master 在解析载荷前验证并一次性消费凭证，恢复 LP 前重新授权。共享自连接还需在选取文件前核对签发值和当前策略。认证错误、过期、重放或恢复失败均报错。带凭证的 ExplainPlan 和 SubmitCursorPlan 均不自动重发，不能在提交后改送普通请求。

### 固定来源与读取上下文

ReadContext 一次支持 1..129 个不同来源，包含名称、Schema 和可选固定 Catalog revision/metadata URI/snapshot；不携带 PG OID、物理文件或可授权 SQL。Submit 再次校验固定版本，不追随最新 head；多表逐表固定，不声明跨表原子 Catalog 快照。零来源字面/空关系不调用空 ReadContext，提交仍校验 principal。PG 的对象/函数权限仍归 PG；principal 是受信任 frontend 上下文，不是 RPC 的密码学认证。 内部与 DescribeNative/ExplainPlan 共用两线程、64排队项的元信息池；池满/登记锁繁忙返回 RESOURCE_EXHAUSTED，停止接纳返回 UNAVAILABLE。排队取消跳过来源解析，在途取消通过原请求上下文交给支持取消的来源 Describe；返回前复核取消并丢弃迟到结果。ReadContext 保持原 gRPC 错误响应，服务端协作式取消为 CANCELLED，不增加结构化 error 字段；客户端取消/期限的实际返回仍由 gRPC 决定。停服先取消并排空已接纳操作，再销毁回调所有者；不保证非协作目录或文件调用即时退出。

### 原生 Query 值信封

PG 的 PlanHandle 直接读取查询中的 `native_analysis_only`，不保存第二份分析状态。分析 handle 不向执行字段读取器暴露字段，也不能通过缓存执行签名校验；查询编码与[分析请求](#共享原生类型分析)分别校验版本。

PG C ABI 只通过块内输入传递有作用域语义的 alias，已删除无人读取的顶层 aliases 数组。frontend 与 master 须使用匹配构建；结果签名统一从根查询块读取，不再维护顶层 Schema 镜像。

生产查询采用单一的无版本号查询块描述 `LEMO_NATIVE_QUERY "PAYLOAD"`。保存及解析入口见 [native_query.cpp](../../../modules/query/plan/src/native_query.cpp)，完整字段合同见[查询编码](bound-plan.md#查询编码)。PG C ABI 同样提供查询块。下文编号信封和按功能选版本的规则记录各能力引入时的历史布局；当前布局统一随匹配构建交付。

frontend 保留当前 Portal 的绑定参数，并在执行交接时刷新固定读取上下文。master 授权并复核来源 Schema/快照，随后进入生产规划和 Stage 生成；各层职责见[规划总览](../../design/planning.md)。来源权限、结果 Schema、取消、游标及 Attempt 权威不变。排序表达式已由 PG 解析，整数常量不重新解释为输出列序号。

缓存签名核对块拓扑、Join kind、[v24 LATERAL 输入标记](bound-plan.md#v24-lateral-inputs)、分组、排序方向/NULL 顺序、切片形状和结果 Schema；不比较当前参数数值，允许 NULL 参数模板重绑定。参数类型与规范值仍沿现有 PG 映射，见[类型与参数参考](../frontend.md#类型字面值与-portal-参数)。

外连接的 ON/WHERE 和 NULL 扩展继续交固定 DuckDB 2.0.0 Binder/Optimizer 处理。收敛入口时核对了固定源码归档中的 `modules/query/optimizer/src/pushdown/pushdown_left_join.cpp`、`modules/query/optimizer/src/empty_result_pullup.cpp` 与 `test/sql/join/left_outer/test_left_join_filter_pushdown.test`：不可满足的 LEFT 条件可将右侧替换为 NULL dummy，不能据此丢失保留侧输入。master 继续使用既有完整来源单 Task 兜底，外连接声明改从当前查询块读取；不重写 DuckDB 关系优化规则，也不改变 Attempt 或恢复权威。本轮仅完成源码核对和测试迁移，未编译或运行本项目及上游测试。上游实现见 [DuckDB 2.0.0 LEFT pushdown](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/pushdown/pushdown_left_join.cpp)。

### 原生带作用域查询组合信封

`LEMO_NATIVE_QUERY 9 "LEMO_NATIVE_COMPOSITION 1 ..."` 是历史上首个编号的查询块信封。
顶层保存 1..128 个全局固定来源（不含文件位置）与 1..128 个后序查询块，根为末块。
每个 SELECT 块保存局部输入、Join 树、投影、WHERE、GROUP/HAVING、普通 DISTINCT 和排序/切片；
局部输入恰好引用一个全局来源或更早的查询块，并保存该输入的列顺序/类型/别名。
UNION ALL/UNION DISTINCT 块引用两个更早的分支块，保留 PG 选定的公共输出类型及按位置对应。
每个块最多 32 个输入，表达式列引用只在当前块作用域内解释；Join ON 仍局限于对应子树。
共享 CTE 使用同一块身份和 materialized 标志，不复制定义来隐式改变生产次数。

decoder 核对无前向/循环引用、输入和结果 Schema、局部列/Join 作用域、块数和表达式预算。
master 从该描述构造完整 DuckDB QueryNode，交 Binder/Optimizer；不把块边界统一当作执行物化边界。
PG 内部缓存 `_4` 按 marker、wire、全部来源 binding、原 Query 保存；每次 Portal 重建当前参数值，
核对块拓扑/类型/结果签名，并递归复查派生表和 CTE 的权限。旧 `_2`/`_3` 缓存与 NativeQuery v1–v8 不再支持。
来源经过优化消去仍保留原绑定/权限核验，值参数不进入共享缓存模板。

初版信封覆盖基础查询块，窗口和集合运算等后来加入。当前 SQL 准入以[能力矩阵](../../development/capabilities.md)为准。
Worker 的组合图执行能力另由 Task v12 核验，见[任务协议](task.md#task-v12-完整域查询组合)及
[查询组合语义](../sql-semantics.md#查询组合的身份与求值边界)。

### 原生窗口值信封

`LEMO_NATIVE_QUERY 10 "LEMO_NATIVE_COMPOSITION 2 ..."` 沿用 v9 的有界查询块/来源布局，
仅在存在窗口调用时使用。每块 slice 后、projections 前增加 windows 列表：函数名、公开返回类型、
ROWS 起止边界及偏移、参数、PARTITION BY、方向与 NULL 顺序明确的 ORDER BY。
表达式中的 `__lemo_native_window` Scalar 以 integer 保存本块 1-based 调用编号，无子表达式，
只允许出现在窗口后的投影和查询排序等消费位置；窗口参数/规格、WHERE、GROUP/HAVING 不可引用窗口结果。
旧 v9/custom1 不得夹带窗口字段或引用，仍按原布局读取。

v10 函数范围为 row_number/rank/dense_rank、普通 COUNT/SUM/MIN/MAX/AVG，保留原 ROWS 布局。
v11 / `LEMO_NATIVE_COMPOSITION 3` 仅在新特性存在时使用，每条 window 的 start_offset/end_offset
之后追加 frame_unit（Rows=0、Range=1、Groups=2）及 exclusion（NoOthers=0、CurrentRow=1、Group=2、Ties=3）。
新增 percent_rank/cume_dist，公开返回 DOUBLE；有序默认/无偏移 RANGE 保留 peer 语义，
GROUPS 边界偏移沿既有整数参数绑定，EXCLUDE 沿原生窗口帧执行。
无排序默认整分区仍可规范到旧完整域，不为相同语义强制升级。
v11 布局尚未表达有偏移 RANGE 或窗口 FILTER。当前窗口功能和组合限制见[能力矩阵](../../development/capabilities.md)。
旧 v10/custom2 不得夹带新字段、新函数或新帧，缓存签名保留帧种类与排除模式。
Worker 新能力另按真实图的格式9/Task15 核验，见[任务协议](task.md#task-v15-原生窗口帧与分数排名)。

缓存保留窗口函数/规格/返回签名/边界种类，偏移当前值按 Portal 绑定，Describe 模板用零偏移保留形状。
边界 NULL/负值在前端导出当前值时检查（22004/22013），位于 DuckDB 优化前；
不承诺复现 PG planner 完全消去窗口后竞争错误的时机。范围见[窗口语义](../sql-semantics.md#窗口帧取值与绑定依据)。

### 原生 INTERSECT / EXCEPT 值信封

Native Query v12 / `LEMO_NATIVE_COMPOSITION 4` 追加查询块kind：
IntersectDistinct=3、IntersectAll=4、ExceptDistinct=5、ExceptAll=6；Select/Union的0..2含义保持。
仅存在新集合kind时使用v12，旧v9..11不得夹带。布局沿composition3，保留每块windows列表及frame字段，
新信封可无窗口，也可与旧/新帧窗口组合；不能把“版本>=10”当成必须有窗口。
左右分支、列位置与公共类型仍由owned描述保存，master构造原生SetOperationNode；
不在adapter自行计数、去重或生成SEMI/ANTI关系。
Worker最低能力由实际图另行核验，见[任务协议](task.md#task-v18-intersect--except)。

### 原生聚合调用值信封

Native Query v13 / `LEMO_NATIVE_COMPOSITION 5` 在每块windows之后、projections之前增加
`aggregates N`：逐调用保存函数名、公开类型、distinct位、arguments向量和可选filter。
`__lemo_native_aggregate`以integer保存本块1-based调用索引，无children，并匹配描述类型。
引用只允许投影/HAVING/聚合后排序及合法窗口规格等消费位置，不能出现在WHERE/Join/组键，
描述自身参数和filter禁止嵌套聚合/窗口引用，filter必须BOOLEAN。
仅含描述时使用v13，旧v1..12布局和门禁不变；v13可以同时包含v12集合或已有窗口，也可两者皆无。
简单plain五聚合scope继续沿旧carrier，扩展scope统一使用描述，PG原OID/权限和缓存依赖仍保存。

名字/元数由窄合同检查，DuckDB FunctionExpression/filter/distinct及Binder决定实际函数和类型。
Worker既有BoundAggregate codec已保存这些字段，不新增Task能力；partial资格仍按真实绑定图检查。
范围与差异见[聚合参考](../aggregation.md#聚合描述与兼容映射依据)。

### 原生分组集合与 GROUPING

Native Query v14 / `LEMO_NATIVE_COMPOSITION 6` 在aggregates之后、projections之前增加
`grouping_sets N`与逐项`grouping_set COUNT INDEX...`，索引为本块groups表达式的零基位置。
每集合内部键不能重复或越界，外层重复集合保留次数；空vector表示普通分组，单个空集合`{{}}`
表示显式全局组，重复空集合也保留。前端使用PG原生expand_grouping_sets展开语法，
GROUP BY DISTINCT按该函数规则消除重复集合，不借业务PG物理计划实现。

`__lemo_native_grouping`以children保留GROUPING参数顺序/重复，公开INTEGER、1..31参数；
仅分组后的投影/HAVING/排序或合法窗口消费处允许，参数内不能夹带窗口/聚合引用。
master构造DuckDB GROUPING_FUNCTION OperatorExpression，由Binder匹配组表达式并生成位图，
再CAST INTEGER；右侧参数最低位，不根据数据NULL猜位图。
v14仅在分组集合或GROUPING存在时使用，可不含聚合描述，也可与既有集合/窗口/描述组合。
Worker原生LogicalAggregate codec已有grouping_sets/grouping_functions，不新增Task版本。
分布资格按实际优化图验证，可选策略与关闭后的保守路径见[优化器策略](../optimizer-framework.md#分布式-grouping-sets-与-in-表达式)。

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
实现与验证范围见[聚合兼容映射](../aggregation.md#聚合描述与兼容映射依据)。

### 原生有类型 RANGE 偏移

Native Query v17 / Composition9在每个window尾部追加两个`range_expression`（start/end）及
两个`range_calendar`存在标志与值树。仅有类型RANGE offset触发v17；旧layout不变。
PRECEDING/FOLLOWING的每个边界恰好有数值表达式或calendar树之一，旧整数offset为0；
其他边界/帧不可夹带这些字段，偏移无来源列/聚合/窗口依赖，RANGE offset恰有一个排序键。

无typmod NUMERIC仅在偏移元数据内用`__lemo_native_range_numeric`表示：固定nominal
DECIMAL(38,0)、单Varchar TextLiteral child，空lexeme为typed NULL，否则严格有限十进制规范值。
nominal仅保持模板/NULL/不同scale参数的签名稳定，builder按真实digits/scale构造精确DECIMAL，
不得按nominal窄化或转DOUBLE；超38位/scale及非有限NUMERIC拒绝。普通NUMERIC参数/输出合同不扩大。

calendar窄复用既有有限months/days/micros、NULL、加减、取负、乘除因子值树，
由原生INTERVAL常量/算术计算，不增加公共INTERVAL行类型。PG无限INTERVAL明确拒绝。
签名比较边界模式/类型/运算树，不比较当前字面值；Portal重新复制当前值。
原calendar运算函数权限/缓存依赖保持，不下发PG in_range算法，不新增其内部函数权限模型。
详见[有类型RANGE](../sql-semantics.md#窗口帧取值与绑定依据)。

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

C ABI 的 `LemoPgNativeBlock` 保存 distinct_on 数量和表达式数组。Query19 的 Binder 类型语义由 `native_binder_types` 选择；冗余的 `native_relations` 及其 PG 特性扫描已删除。
`LemoPgQuery` 不再重复保存 outputs 或 native_with_ties：输出数量取根查询块，WITH TIES 及 Query23 选择由各查询块的 with_ties 推导，块级布尔值与版本一致性仍严格校验。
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

C ABI 的块尾新增 `parent`、`subqueries` 和 `LemoPgNativeSubquery` 数组，后者保存 kind/query/test；
它们不替换既有来源、输出和参数合同。

私有值描述只在 Query20 有效：`__lemo_native_outer_ref` 保存正词法层数和一个祖先输入 Column，
按 parent 链校验字段身份；`__lemo_native_subquery` 引用本块子查询槽；
`__lemo_native_subquery_column` 仅在该量化 test 内引用 RHS 输出序号与类型。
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

普通 VALUES 用独立的单输入分析请求直接取得列类型。含 SubLink 或外引用时保留完整词法 root，
通过列探针取得目标 VALUES 列类型。分析模板在 WHERE 放置
`IS NULL(observer(column)) OR IS NOT NULL(observer(column))` 的恒真类型 probe，
不添加结果列或改变输出宽度。该 probe 仅存在于 metadata 请求，不执行数据，也不把标量多行错误
改成成功；缺失或无公开适配的观察结果明确拒绝。按观察的固定类型装配 PG coercion 后，
生产 Query21 仍交同一 builder/严格结果验收。

Task22 的特殊子查询闭合域和既有实际图能力门槛不变，不新增 Task 版本；
Scalar 多行错误、空 RHS 和表达式实际求值仍由固定内核负责。
VALUES cell SubLinks 沿上述定型交接；复杂量化 owner 的 Parsed QueryNode 阶段承载使用
[SubLinks 合同](#原生-sublinks-与词法作用域)，不通过 ROW/相关多列标量子查询包装替代。
实现和所选验证见[迁移记录](../../work-items/native-planning-completion.md#values-单元格-sublinks-组合)。

### 共享原生类型分析

```text
LEMO_CLUSTER 1 describe_native 1 "frontend-principal" "LEMO_NATIVE_ANALYSIS 2 ..."
```

这是 metadata-only Binder 请求，与 `explain_plan` 的分布规划及普通 Submit/Execute 分开。
principal 必填且最多 256 字节，独立分析信封最多 512 KiB；没有 Query ID、分区数或执行配置。
master 注入单独的 `ClusterNativeDescribeResolver`，CLI 组合层复用来源授权和固定来源校验，
调用 `analyze_native_query`；不调用普通 PlanResolver、SQL compiler 或 write resolver。
符合条件的 PG 纯投影通过[局部标量绑定](../planning-kernel.md#自有-lp-的局部语义绑定基础)获取类型，其余请求沿用 DuckDB `Planner::CreatePlan`。两条路径均不执行 logical-plan 优化或创建 Stage/Task，
不登记 Query、不入队、不访问 Worker 或计算数据。固定来源仍必须与已授权 Schema/快照一致。

请求只接受 `LEMO_NATIVE_ANALYSIS 2`。发送端与 master 须同步升级，未知版本直接拒绝。响应独立使用 `LEMO_NATIVE_ANALYSIS_RESULT 1`。

```text
LEMO_NATIVE_ANALYSIS 2 "<LEMO_NATIVE_COMPOSITION ...>"
projections <count>
projection <field_id> "<name>"
node <kind> <has_type> [<type> <precision> <scale>] "<name>" <integer> <relation_id> <column_id> <child_count>
```

每个 projection 后按先序写一棵表达式树。内层模板标记 `native_analysis_only=true`，沿用[查询编码](bound-plan.md#查询编码)的结构及来源校验。

- `count=0` 时，完整查询块携带全部投影和输出 Schema，包括合法的零列查询。Spark SQL CLI 的 Describe 共用该编码器，使用完整模板，须与 PG 和 master 同步升级。
- `count>0` 仅用于 PG 单块纯投影。模板只提供无来源或单一固定基础表的作用域，块内投影与输出 Schema 必须为空。外层字段 ID 和名称分别唯一，列引用核对关系、字段 ID、名称和具体类型。最多 10000 个投影，树深最多 64 层，每节点最多 10000 个子节点，整批最多 100000 个节点。
- 外层纯投影中的列、带类型字面量、类型明确的 NULL 和显式 CAST 必须携带具体类型。运算、函数、分析数值原文包装及观察器必须省略类型。单参数减号直接表示取负。观察 ID 保存在 integer 字段，沿用下述结构身份约束。投影范围见[局部标量绑定](../planning-kernel.md#自有-lp-的局部语义绑定基础)。

PG 完整分析模板在现有查询块内传递计算节点、聚合和窗口的 PG 类型族。该信息用于核对列、作用域和公开边界，实际计算签名由 DuckDB Binder 确定。类型位置的编码如下。

| 位置 | 编码 |
|---|---|
| 计算、观察器、聚合、窗口及子查询结果引用 | 非 NUMERIC 使用 `infer <kind>`。NUMERIC 使用 `infer 1 none` 或带有 PG typmod 的 `infer 1 <precision> <scale>` |
| 没有 typmod 的 NUMERIC 输出、派生字段、待推导 VALUES 列和这些列的引用 | `infer 1 none`，引用仍须与对应字段匹配 |
| 固定来源、已定型字段、类型明确的 NULL 和字面量、显式 CAST 目标 | 具体的 `<kind> <precision> <scale>`，不接受 `infer` |

投影的 NUMERIC 声明和计算表达式可以仅有一方携带 typmod，例如隐式 Relabel 公开整数 SUM 或显式转为无约束 NUMERIC。派生输入和子查询引用必须精确匹配投影的字段声明。两侧都带 typmod 时仍须一致。[RANGE 偏移](#原生有类型-range-偏移)保留其私有名义签名，按原文精度构造偏移值。

PG 分析和[执行请求](bound-plan.md#查询编码)中的一元减号只有一个子节点。其他方言的完整模板保留原有类型编码和运算符元数。裸 `1 0 0` 不是合法的 NUMERIC 声明。发送端和 master 必须使用相同布局。

完整模板的 VALUES 布局在每个 input 后
增加 `input_kind`、`rows`/逐行表达式及 `infer_numeric_columns`；Existing(0) 沿用 source/query
二选一，Values(1) 的 source/query 均为 0，列 Schema 非空且行宽一致，每个 VALUES input 最多 10000 个单元格。
Query18 允许零个全局来源及分析模板；旧 Query17 / Composition9 及更早布局保持不变。
分析模板使用独立 magic：普通计划 reader、编码器、Submit/Execute 和原生执行编译器拒绝
分析信封/标记；观察器和未定型列提示也各有 purpose 校验。已定型、无分析字段的合法 VALUES
可属于 Query18 值描述，这不是针对任意重写载荷的来源签名合同；PG 生产准入和装配范围见下节。

未定标的有限 NUMERIC 用私有 `__lemo_native_analysis_numeric` 保留精确十进制文本，
PG 分析和执行端的 VALUES 单元格只携带类型族和原文，保留尾部零和 scale，
精确位数及 scale 均受 38 位合同约束，空文本为 typed NULL。
`infer_numeric_columns` 仅用于分析。PG 模板要求列下标与待推导的 NUMERIC 列一一对应，由原生 Binder 决定整列共同类型。全 NULL 且无 typmod 的 NUMERIC 列沿用固定的 `DECIMAL(38,0)` 类型化 NULL 合同。
普通动态分数参数、执行端公共类型及 NUMERIC 输出合同不由此放宽。

分析模板可用私有 `__lemo_native_analysis_expression` 标注正 uint32 观察 ID。
ID 按块作用域及去掉观察包装后的完整表达式结构精确 intern，不用 hash 充当身份；
同 ID 不得指向不同语义，同块相同语义必须使用同 ID。Binder callback 记录 child 的实际类型，
bind-expression callback 交还原 child；绑定完成的图不允许残留观察器。
请求 ID 缺失、冲突或多出观察结果均拒绝，不按 PG OID、nominal 或父表达式类型猜测。

成功返回独立 `LEMO_NATIVE_ANALYSIS_RESULT 1`：

```text
fields N
field "name" 0 "kernel-type" HAS_PUBLIC [TYPE_KIND PRECISION SCALE]
...
expressions M
expression ID "kernel-type" HAS_PUBLIC [TYPE_KIND PRECISION SCALE]
...
end
```

结果最多 512 KiB；输出字段为 0..10000，字段 type ID 固定 0，保留列顺序/名称；
观察结果最多 100000 项，ID 严格递增且唯一。`kernel_type` 为有界、不可执行的内核类型文本，
不是 PG OID 或 DuckDB 对象序列化；`public_type` 仅在公共 `LogicalType` 能精确表达时存在。
例如 HUGEINT 保留 opaque 内核类型且无 public_type，不能统一当作 SUM 或偷偷映射 BIGINT。
Describe 结果不授权执行、隐式 CAST 或能力回退。

错误沿 protobuf `NativeDescribeResponse.error` 保持显式 SQLSTATE；已知 invalid_argument 为 0A000、
分配失败为 53200、其他已捕获标准异常为 XX000。异步 C ABI 的
`lemo_pg_describe_native_start` 复用 poll/wait/free，分析结果使用独立 handle/accessor；
普通 plan field reader 不暴露分析模板字段。
PG native prepare 已在含 VALUES、Query19 关系特征或 Query20 SubLinks 的作用域树中调用该交接；
运行载荷不携带观察器或未定型列提示。
生产接入范围见[VALUES 类型交接](#原生-values-与-pg-类型交接)，分析内核证据见
[迁移记录](../../work-items/native-planning-completion.md#共享原生分析交接)。

### 原生 VALUES 与 PG 类型交接

VALUES 最初由 Native Query18 / Composition10 接入，单元格定型在历史 Query21 / Composition13 引入。当前 PG 使用[统一查询编码](bound-plan.md#查询编码)。
`input_kind 1` 保留每行表达式和列顺序；共同列类型先由独立 `describe_native` 决定，
执行载荷中的 `infer_numeric_columns` 必须为空；Query18..20 逐列按已固定 Schema 交给原生 VALUES Binder，
Query21 的 cell-native 定型边界见后文。
Query18 的普通 VALUES 不放开相关/lateral、series/ProjectSet 或无限/超精度 NUMERIC；
单元格 SubLinks 使用独立的 Query21 定型语义，见下节。
普通无表 `SELECT 1` 保持 PG 本地分类，不因零来源分析能力改走业务执行。

`lemo_pg_prepare_native_query(ParseState *, Query *)` 对含 VALUES 的 scope 树自底向上处理：
先在同一次分析中取得每个 VALUES input 的列共同类型和单元格内的计算类型。
按观察结果自底向上回填运算签名，再用 PG coercion 落实列边界和 coltypes/typmods/collations。
再刷新派生 Var、CTE 和集合公共列，对当前 scope 的结构化表达式请求真实类型。
观察结果用于按 PG API 重绑受影响运算符/函数、CASE 等表达式及 sort/group 元数据，
最后落实公开结果的 OID/NUMERIC typmod 与声明边界。opaque 中间类型留在内核，
不能映射成任意 PG 标量；最终输出无公开适配时明确拒绝，必要边界仍需显式 CAST。
原函数权限列表在装配前保留，仍按既有缓存/Portal 生命周期核验权限与参数签名。
该流程作用于 VALUES、Query19 关系特征、Query20 SubLinks 及受影响 scope；
相关子查询必须保留完整词法 root，其余 scope 的分析尚未全量迁移。

Query18 的分析与生产 builder 共用 `binder_types` 语义：算术及多态标量返回类型由 DuckDB 决定，
不根据 PG nominal 类型给中间结果加提示 CAST。数值 `/` 按 DuckDB 重载返回 FLOAT 或 DOUBLE。
普通 VALUES、单元格内的 SELECT 和外层投影按各自作用域使用相同的除法重载。
例如 `VALUES (3/2),(2)` 的列为 DOUBLE，第一行是 `1.5`。除零沿用当前会话的执行策略。
PG 17.4 的 `transformValuesClause` 会按 PG 初始推导的列类型调用 `coerce_to_common_type`。
[PG Adapter](../../../modules/frontend/postgres/src/pg/plan_adapter.c)先记录原始函数权限，再在展开 SQL 函数之前检查每个 VALUES 单元格的根节点。
只有无源码位置、单参数的隐式转换函数，目标与原列 OID 一致、源与目标不同、且通过 PG 目录核实为内置隐式转换时，才取出原操作数。
范围限于已支持的数值类型之间及 DATE 到 TIMESTAMP。显式 CAST、内部运算的转换、typmod、PG 已定型的常量和参数声明保留。
DuckDB 2.0.0 的 `Binder::Bind(ExpressionListRef &)` 先绑定各行表达式，再按列调用 `MaxLogicalType`、`NormalizeType` 并落实转换。
例如 `VALUES (3/2),(4::bigint)` 得到 DOUBLE 列和 `1.5`、`4`，显式写成 `VALUES ((3/2)::bigint),(4::bigint)` 仍返回 BIGINT。
PG 在解析阶段已经拒绝的类型组合无法进入这一步。
TextMeasure/TextPosition 的公开 INTEGER ABI 仍显式保持，用户声明的 CAST 也仍保留。
旧 Query1..17 继续按原编码和表达式合同解释，不以新 Describe 重解释历史计划。
Statement Describe、Portal Describe 和实际返回共用已冻结签名；不能根据本次参数值偷偷改类型。
实际 VALUES 图需[格式14 / Task21](task.md#task-v21-原生-values-图)，优化消除后按剩余图选协议。
当时的固定源码依据见[接入记录](../../work-items/native-planning-completion.md#原生-values-接入)。

<a id="planning-only-explain"></a>
### 只规划解释 v1

```text
LEMO_CLUSTER 1 explain_plan 1 PARTITIONS "frontend-principal" "LEMO_BOUND_PLAN ..."
```

计划也可使用本页原生 Query 信封。`partitions` 承载 `query_partitions`，范围 1..4096，
principal 必填且最多 256 字节，计划最多 512 KiB，整体沿既有 transport 消息限制。
请求没有 query/request ID，不登记 Query、不入队、不建立结果游标或执行目录，
不调用 write resolver，也不联系 Worker。master 解码后调用同一 `ClusterPlanResolver`，
因此授权、固定来源校验及编译失败不能被 Explain 绕过。内部规划回调的 `PlanningCheck` 在此为显式空操作检查：请求不拥有Query取消身份，不把RPC结束解释为已登记查询的取消；执行查询的协作检查与剩余在途中断边界见[master设计](../../design/master.md#planning-cancellation-cooperation)。

成功响应为不含 NUL、最多 512 KiB 的纯文本。完整降低的计划采用以下前缀。

```text
planning_path native
fallback disabled (explicit path selection)
worker_capabilities not_checked (validated before dispatch)
LEMO_PLAN 1
...
```

查询解释只使用原生路径。[默认单表片段路径](../configuration.md#single-table-fragments)命中时，解释文本在规划前缀之后增加一行 `read_path fragment`。未命中时保留原文本。仅凭 `planning_path native` 无法区分两条路径。解释不登记执行记录，后续执行使用自己取得的固定来源。
完整降低后的计划由 `describe_plan()` 描述，
包含 Stage、Exchange、任务输入、策略原因及原生 Stage 的 `required_task_protocol`；
所需版本由片段合同推导，不表示已核查库存。它不是执行记录、容量保证或 Worker 兼容性证明。
原生 PG 普通 EXPLAIN 通过现有异步 RPC poll/wait/free 取得文本，再用 PG Explain 属性呈现。

当规划必须等待执行结果时，[ExplainPlan](../../../modules/query/runtime/master/src/query/query_service.cpp) 保留前三行，接着展示首先遇到的准备条件和当前物理算子树。此时没有 `LEMO_PLAN 1` 或最终 Stage/Task 摘要。

| 标记 | 待执行的工作 |
|---|---|
| `range_boundaries pending execution-time sampling` | Range Exchange 需要采样以确定分桶边界 |
| `subquery_result pending execution-time preparation` | 主计划依赖尚未取得的子查询结果，树中保留子查询及其输入 |

[规划器](../../../modules/query/integration/src/native_read_planning.cpp)先校验当前准备任务的输入，展示时不派发该任务，也不填充假设结果。此树不保证后续降低会成功。真实执行仍需完成准备、标量基数检查和最终计划校验。

PG 的 C ABI 接受现有 SELECT/INSERT Statement 值，完成现有 Statement 校验后，仅将内含 NativeQuery 交给同一个 ExplainPlan RPC。INSERT 标注 `Planning Scope: INSERT source query`；该解释不包含目标写入、发布或提交，也不调用 SubmitWritePlan。源权限照常由 master resolver 核对，目标权限及绑定仍由 PG 的 INSERT 准备路径处理。
CLI `explain --native-query` 同样按原生载荷标记选择编译器，不重新解析 SQL。

失败沿 protobuf `PlanExplanationResponse.error` 返回：显式 `ClusterQueryError` 保持 SQLSTATE，
`std::invalid_argument` 为 0A000，分配失败为 53200，其他已捕获标准异常为 XX000；
诊断最多 4096 字节。ClusterClient 抛出带 SQLSTATE 的 `ResultFetchError`，frontend RPC handle 接收该异常，不将规划拒绝改报为网络失败。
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

SubmitCursorPlan 和 cluster 模式的 SubmitPlan 保留选中的 Worker 分区输出。local 的 SubmitPlan 由 Master 保留合并文件。所有客户端都通过 Master 游标读取。QueryArtifact 的 key 是消费 token，bytes/sha256 绑定原清单、本地文件或空结果 Schema 回执。客户端重新编码的 Parquet 文件可以具有不同的字节数与摘要。

QueryId 的字段 2、QueryArtifact 的字段 8 和 9 已保留，客户端不再接收分区地址或文件句柄。CLI 通过 QueryStatus 在慢读取期间续租，按批次顺序导出单个 Parquet，成功封存后才发布目标，导出失败不重跑查询。Master、Worker、PG 模块、Web 和 CLI 须一起升级。

保留清单绑定 Query、结果 Task Attempt、输出序号、owner/incarnation/key/bytes/SHA-256，最多 10000 条/4 MiB；它只证明已发布选择，消费还须核对原 Worker 租约及 payload。保留准备在 Publishing 围栏之前；明确不可用可按原 Attempt 预算失效重算。清单发布后不因消费失败重算，避免已经返回的行重复。

| 方法 | 请求 | 响应 |
|---|---|---|
| OpenResult | request_id、cursor_id、ResultLimits(rows,bytes) | token、完整类型化 Schema、协商限制 |
| FetchBatch | request_id、cursor_id、sequence | 当前服务延迟回复同一序号的 batch 或 error；pending 保留为兼容消息 |
| CloseResult | request_id、cursor_id、可选 retain_ms | closed |

每个查询同时只有一个消费游标。游标仍打开时，相同 ID 和限制的 Open 重放同一 descriptor。不同 ID 或限制的 Open 被拒绝。关闭后在有效期内可用新的游标 ID 重开，从序号 0 读取。Master 和 Worker 分别为每个结果记录最多 4096 个关闭过的游标 ID，避免迟到的请求重开旧游标。Fetch 只接受下一序号或最近一次序号，最近批次重放不再次读文件，跳号、旧序号和 EOF 后新取数拒绝。下一序号隐式确认上一批。

控制台经 DuckDB Frontend 或 PG 会话收到 EOF 后以正数 `retain_ms` 关闭游标（上限 7 天），确认成功后跳过普通 ReleaseQuery。Master 对非归档结果保留到该期限与正常消费租约中较晚的时刻，显式释放仍生效。HDFS 归档始终受原绝对期限限制。其他会话默认不设置 retain_ms。

QueryStatus、ResultPending、ResultDescriptor 和 ResultBatch 仅保留现有类型化消息，旧独立文本编解码接口已删除。C++ 测试适配器直接序列化生成消息，Python 调试响应使用 Protobuf JSON 表示；这些是测试内部适配，不是新增生产协议。PG 网关仍保留本地有界 ResultError 解码。

前端核对最终 ResultDescriptor 时，字段数量、顺序、ID、名称、类型和协商限制必须与绑定布局一致。唯一允许的变化是最终物理输出将绑定时的非空字段扩展为可空；已可空字段不能被描述收紧。Spark CLI 与 PG 共用 `result_schema_matches_binding` 检查。该规则不修改消息字段、游标身份或重放约束；PG 的缓存描述保持原类型与字段布局，NULL 仍通过批次的 optional 单元格表达。物理输出与绑定布局的可空性来源见[原生读应用](../catalyst-catalog.md)。

ResultBatch 包含 sequence、columns、end 和行。单元格通过 optional bytes 区分 NULL 与空值，非 NULL 按 Schema 使用规范标量表示。每批最多 1024 行、1 MiB，最小协商预算 256 字节。放不下的单行按编码后的 ResultRow 字节分片，编码上限 64 MiB（含 BLOB 十六进制展开和 Protobuf 开销）。分片批次只携带 row_fragment、row_offset、row_size 及批次身份，禁止夹带完整行或 EOF。偏移从零连续递增，总长保持不变，最后一片完成后另发后续批次或 EOF。Master 仅转发，客户端检查序号、宽度、长度和偏移，收齐后才交付该行。PG 仍检查 NUL 等无法表示的值。

master 使用 4 工作线程、最多 64 排队作业的独立取数池。正常 FetchBatch RPC 挂起等待当前批次，由读取完成回调直接回复 batch/error；不占用普通控制 RPC 工作线程，也不持有 Query 全局锁等待。最多接纳 64 个挂起取批 RPC，超过上限或取数队列满时返回 RESOURCE_EXHAUSTED。每查询仅一个在途序号；同序号请求共享读取，下一序号不能越过未完成读取。请求取消/超时不推进消费序号或丢弃已读取批次，读取仍受 Worker RPC 预算约束，完成后拒绝向已取消请求交付；重试仍按最近批次重放。pending 消息保留兼容既有客户端，PG 对旧服务端 pending 仍作有界退避。游标与 future 共享不可变类型化批次；Close 中断/等待取数，关闭后不交付迟到结果。

消费错误独立携带五位 SQLSTATE 和最多 4096 字节诊断，不改变已经成功的 Query 执行事实：远端租约/传输为 08006、取消为 57014、分配失败为 53200、非法参数为 0A000、其他为 XX000。不从字符串猜码。失败序号保持同一错误，上一成功批仍可按原序号重放。

cluster 结果保存在远端，生产 Worker 持有读取和清理责任。Master 按有序分区调用 Worker `ReadResult`，Worker 核对原 incarnation、租约、游标身份、Schema 和限制，按[结果存储合同](../result-storage.md)检查保留文件并用共享 DuckDB 实例从保留文件或远端对象读取 Parquet，返回有界批次；Master 不下载完整分区、不创建 `result-fetch` 副本。分区 EOF 须确认 Worker 关闭后才能推进下一分区。关闭遇到 Busy 或网络错误按原 ID 最多尝试三次，未确认时保留该读者身份，后续游标先补办关闭，空分区不提前结束整个结果。单个 Worker 最多同时保留64个结果读者；每个读者保留一个 chunk、待发行和最近批次，Master 保留最近一次外部响应以支持重放。Close 先停止并等待读取退出，再允许删除结果；消费错误保持原成功执行事实。

结果能力要求 `result_lease_protocol=2`，包含独立保留和类型化读批；不支持的 Worker 在游标执行准备阶段明确拒绝。Worker 保留默认各节点 8 GiB/4096 条、初始 TTL 一小时；活跃服务每约十分钟按 Worker/Query 续租，失败约一分钟后重试。每次取批核对租约有效性；后台保留续租不延长用户消费期限。本地文件或容器段按[结果存储合同](../result-storage.md)准备，上传确认后删除暂存文件，远端对象继续占用保留额度。HDFS 持久归档的保留期限与上述准备期租约分别管理。

## 消费租约、终态与写入

PG 执行期间通过 WaitQuery 在原查询身份上等待终态；Portal 结果挂起期间保留即时 QueryStatus 续租。两者对短暂通信错误及登记锁 Busy 使用固定10秒连续失败预算和可取消退避（50ms至最多250ms）；单次 RPC 保留原配置截止，默认500ms。前端等待窗口为本次 RPC 预算的一半、最多1000ms；服务端进一步限制为消费租约的三分之一，窗口到期返回当前状态，重新发起观察才再次续租。没有执行完成后的25ms固定发现间隔。

WaitQuery 在登记锁下原子检查终态并接纳等待者，成功接纳时续租；Busy、取消前未接纳、过期或已释放请求不续租。未到终态时使用独立有界集合（全服务128项、每查询4项）及一个共享事件/期限线程，不占普通控制工作池，也不为每次等待创建线程。客户端使用普通控制类别，避免在途长等待耗尽取消/释放的生命周期额度。完成、失败及已确认取消通知原等待集合；仅接受取消请求而执行者尚未退出时仍返回 running。取消等待 RPC 只移除观察，不取消查询；客户端超时或断线按原 ID 重观察，不重提查询。终态回复在原状态锁下取得快照，网络交付在锁外完成；先完成后登记也立即返回。停服结束等待，返回通信不可用，不据此声明执行已回滚。取消、期限、释放和停服均退出等待集合；等待本身不持续续租。超时仍表示观察结果未知。

成功接纳由 master 接受续租，已过期/释放消费者不能复活；明确失败、取消或永久错误不重试。连续通信失败预算耗尽报告状态未知的08006，写入继续保守分类为08007，不扩大 Submit、写入或取数重放范围。QueryStatus 只做无等待快照；计划描述、执行器取消及已结束线程 join 保持在查询登记锁外。

<a id="consumer-submit-documentation-drift"></a>
类型化提交起即有消费租约，默认 30 秒。WaitQuery、QueryStatus/QueryArtifact、OpenResult、FetchBatch 等后续操作在原查询身份上续租；frontend 等待执行时有界重发 WaitQuery，Portal 挂起时定期 QueryStatus 续租。Submit 创建新查询，不能用作原查询的续租；重发提交、回复丢失及释放后的身份处理统一遵循[提交身份合同](#query-submission-identity)。后台默认每 250ms 检查失联消费者，先围栏操作/取消执行，再锁外关闭游标并等待清理。


写入在有效末端 Attempt 选择后，Query 锁内裁决进入 publication，再锁外执行原事务提交。此前取消可阻止提交，此后取消返回 terminal，不能把已发布结果改为 cancelled。提交未知保留原 operation ID，不能新建身份盲目追加；WriteResult 确认 operation、目标及提交 revision 后，PG 返回 INSERT 0 rows。提交未知为 08007，确定版本冲突为 40001。PG 本地事务不成为业务表提交权威。 PG Session 校验回执的 operation 与目标 table_id 必须匹配本次提交；通常 revision 必须大于本次刷新后的固定版本。合法空 append、分区覆盖（含 typed overwrite_scope）及无变化 DELETE/UPDATE 可以返回原 revision，但 rows 必须为零且 metadata URI 必须与固定版本相同。文件重写（含固定分区文件重写）不采用这条原版本空回执例外。拒绝回执不重提写入，也不打开结果游标；原 Query 仍按既有退出流程释放。

`LookupWriteReceipt` 是只读的原operation查询，与 DescribeNative/ExplainPlan/ReadContext 共用两线程、64排队项的元信息执行池。登记锁繁忙或池满为 RESOURCE_EXHAUSTED，停止接纳为 UNAVAILABLE；已接纳请求的协作式取消为 ResultError SQLSTATE57014，不改写业务写入状态，客户端取消/期限的传输结果仍由gRPC决定。取消和停服传至内部Metadata回执查询等待，原5000ms期限不变；未知或取消后继续按原operation查询，不能据此改用新身份重放写入。排队取消跳过resolver，迟到回执在取消检查后丢弃；停服排空已接纳查询再销毁回调。SchemaControl及写入提交/恢复行为不由此扩展。

Release/消费过期先停止本地读取，再锁外按 Worker 批量释放保留和删除本地目录；远端确认未知继续由 Worker 计账至 TTL，master 本地 released 不代表远端已经删除。停服关闭游标并排空取数池。普通结果随原服务和租约退出。符合[HDFS 结果归档合同](../result-storage.md#期限与恢复交接)的结果继续按归档期限保留，满足重开条件时以新游标从序号 0 读取。原执行状态、PG Portal 和游标偏移均不随归档保存。

ReleaseQuery 使用[Master 有界清理池](../../design/master.md#queryservice-与-coordinator-的执行终态交接)延迟回复，不占生命周期 RPC 执行线程。登记锁繁忙或队满时返回 RESOURCE_EXHAUSTED，可沿原查询 ID 重试；服务停止接纳时返回 UNAVAILABLE。成功回复仍表示原释放流程已完成，不能把队列接纳当作 released。排队期间已取消的 RPC 不执行释放；执行开始后的客户端超时不回滚清理，结果未知仍按原查询 ID 核对，已移除的 ID 按既有合同拒绝。该接纳不新增消费续租或查询恢复能力。

## 只读观测

Observe 返回 observed_at_ms 和最多最近 16 个活跃、16 个已释放查询的结构化记录：身份、state/phase、创建/开始/完成时间、诊断、实际计划、Attempt events、Coordinator timings、Stage statistics、Worker timings。计划/events 各限 32 KiB，timings/statistics 各 8 KiB，Worker timings 32 KiB；只作观测，不授权结果复用、调度或完整审计。

Sources 返回部署注入的 source/endpoint/table 映射，不读取文件、不 acquire 快照、不续租。Diagnostics 返回既有只读诊断内容。PG 的写入 operation ID 和结果 cursor ID 使用 backend PID 与随机数，查询 ID 取自 master 提交回复；控制台通过原生 PG 连接关联实际请求，不另行提交业务查询。

<a id="remote-result-validation-copy"></a>
## 远端结果的只读批次校验

Worker 网络回复与 master ResultCursor 回调两个边界都调用 `protobuf::validate_result_batch`：验证协商 limits、列数、行数、Protobuf 字节加32字节围栏、非 EOF 空批次及每行宽度。只读取已有 protobuf 的尺寸和行引用，不构造 `ResultRow`、不复制单元格文本。边界校验均保留；序号、公开列数、取消、EOF、失败保持和同序号共享重放仍由原游标路径负责。

`protobuf::from_wire` 先复用同一校验，再为需要 owned rows 的消费者解码；PG gateway 继续使用该解码路径。NULL、空字符串、内嵌 NUL、Unicode 与未知 protobuf 字段的字节预算规则不变。RemoteCursor 用于外层序号/EOF 改写的 protobuf 副本仍保留，不由本改动推定可删除。

实际读取固定 Protobuf **v31.1**（C++ runtime **6.31.1**）安装头 `repeated_ptr_field.h` 的 `size/Get/begin const`：只读迭代引用已拥有的元素；对照上游 `repeated_ptr_field_unittest.cc` 的 `SubscriptOperators` 和 `ConstReverseIteration`。这里仅拆分项目现有校验与 owned-row 解码，不迁移计算、传输、序列化或恢复机制，未运行上游套件。项目 `result_batch` 覆盖只读校验与解码的合法/非法批次及宽长文本，`result_cursor` 覆盖非空回调、NULL、共享重放与失败保持。未测量延迟、峰值内存或端到端性能收益。

## PG 私有函数权限元数据（Portal ABI 2）

Query/PlannedStmt保存转换前原始函数OID列表，PG负责分析期/规划期和每次Portal适配的EXECUTE权限检查。数值重绑定、聚合降低和缓存重用不能丢原始身份；未知身份/权限不足在远端会话启动前失败。该列表不进入 NativeQuery，不授予 master 处理 PG 权限的职责。旧ABI安装/部署须保留并新目录升级，模块与PG补丁摘要/ABI必须一致。




## BLOB结果单元格

公共Schema的Blob类型（10）在结果单元格中使用`\x`加小写十六进制表示原始字节；空BLOB为`\x`，NULL使用缺失标记。传输层仍走既有单元格编码/协商字节限制，不把原始NUL当作字符串结束。该表示只用于结果传输，Worker计算、比较/Hash和Parquet仍为原生BLOB。PG映射bytea/OID17，文本/二进制结果由PG原生协议生成。类型和大小边界见[BLOB接入](../../work-items/blob-type.md)。



## TIMESTAMP结果单元格

公共Timestamp（11）固定微秒、无时区，结果单元格为ISO年月日及时间，按需保留最多六位小数；公元前年份用正年份并在完整时间后追加` BC`。正负无穷为`infinity`/`-infinity`，NULL仍使用缺失标记。PG以原生timestamp/OID1114输入并生成客户端文本/二进制结果，会话DateStyle只影响客户端显示。Worker、Shuffle、Parquet保留原生TIMESTAMP。PG与DuckDB可表示的有限时间范围不同，越界明确失败，不截断、饱和或转换为其他类型；见[TIMESTAMP接入](../../work-items/timestamp-type.md)。



## TIME / TIMESTAMPTZ结果单元格

Time（12）和TimestampTz（13）固定微秒。TIME用HH:MM:SS及最多六位小数，保留24:00:00。TIMESTAMPTZ传输先按UTC微秒拆解为ISO日期时间，有限值显式追加`+00`，BC仍在完整时间末尾；无穷与NULL沿用TIMESTAMP表示，不读取Worker本地时区。PG原生输入构造UTC时间点，再按客户端所需文本/二进制格式及会话TimeZone输出。原始命名时区/输入偏移量不是类型值的一部分。范围与限制见[时间类型接入](../../work-items/temporal-types.md)。



## 窄/无符号整数来源

TinyInt（14）、UTinyInt（15）、USmallInt（16）、UInteger（17）、UBigInt（18），无precision/scale；元信息及原生中间结果保持原类型，整数结果单元格用精确十进制文本。PG绑定来源时分别映射OID21/21/23/20/1700，UBigInt外表必须NUMERIC(20,0)。转换器在原生Input后放入逐字段精确拓宽Project，再交给PG已绑定的较宽表达式；这不是重写来源Schema或用DOUBLE代替无符号整数。映射、参数/结果和范围见[整数接入](../../work-items/integer-types.md)。

## SQL Schema 控制

`Cluster.SchemaControl` 为有界类型化元信息请求，含注册来源、principal、原 operation、origin/mapping UUID 和列声明。前端不传 SQL、PG 内存对象或自选元信息 endpoint；Master 通过入口 resolver 校验并注入受管目标，Metadata 使用相同消息和原生 Schema 事务。回复最多1MiB/1000操作，错误沿 ResultError 交接。它不创建查询/DAG/Task。字段与 prepare/commit/recover/list/ack 语义见[服务参考](../metadata-service.md#sql-schema-控制与客户端投影)。

受管内表 DROP 通过同一 RPC 的 `drop_table` 字段发起，以 `drop` 返回固定旧对象身份和提交结果。首次提交校验注册目标。恢复及确认根据元信息服务保存的原请求定位，保留来源改绑前的操作身份。

`SubmitWritePlan` v8 使用独立的 `overwrite_scope` NativeQuery 表达一个未使用的单列 VALUES 声明，只允许字面量及转换，不读取来源或执行普通查询阶段。旧版本不得携带该字段。保存 Statement 同样使用 v8，保留 v2–v7 读取。PG 在自动提交、READ COMMITTED 和原 DELETE 权限检查下提交；Master 用现有 DuckDB Binder 验证、精确转换为分区列类型，然后交给元信息服务的类型化覆盖载荷。零行无变化回执允许返回原 revision。

手动文件合并通过 `SubmitWritePlan` v6 发送无分区表或同一受管 identity 分区的固定目标绑定与文件路径集合；v7 用于单个 BIGINT identity 分区，并携带显式分区值。Master 验证查询为该绑定的逐列复制，将扫描限制在读事务已固定的文件集合内。

### 作业文件导入

[SubmitWritePlan](../../../modules/query/api/protocol/schema/transport_submit_plan_request.proto.inc) v9 和 v10 都用 `import_files`（字段 14）按出现顺序传递 Parquet 输入，目标为固定的 `SourceBinding`。两版均要求合法的 `operation_id` 和非空文件列表，其他版本不得携带该列表。v9 最多 10,000 项，允许重复路径。v10 的单文件限制见下文。两版只接受 `import_files_query(target)` 定义的完整逐列复制，不能混用其他写入模式。

[Statement 校验](../../../modules/query/plan/src/statement.cpp)要求每个路径非空、至多 4096 字节且无 NUL。[编译入口](../../../modules/query/integration/src/query_preparation.cpp)按首个路径确定来源类型。同一作业可用本地绝对路径（含 `file:///`）、`hdfs://` 或 `s3://` 中的一类，不能在列表内混用本地与远端路径或两种远端协议。

编译仅为该作业注入 `__lemo_file_import` 固定输入，不登记表名、不保存目录 Schema，也不为外部文件建立内表快照身份。原来源内容稳定性由调用者保证。终端 Writer、选中 Attempt、上传登记、持久交接、Unknown 确认、取消及回收沿用普通追加路径，行为入口见[内表导入指南](../../guides/tables/internal.md#批量-parquet-初始化)。

文件保真追加使用 `SubmitWritePlan` v10 和 `preserve_import_file`（字段15），同时要求只有一个 `import_files` 出现。其他版本不允许保真位；同样拒绝其他写入模式混用。编译阶段使用一个源分区，填入目标版本的实际物理读取映射和 TableOutput 保真描述，不允许扩展成任意输入查询或多文件打包。

## PG 目录交接

ProjectFrontend 由 Master 的当前 Catalog 所有者转送。LOAD 只返回当前快照。STAGE 核对前一版本并写入单个 pending 文件，PUBLISH 仅允许匹配的候选替换 current，重复确认同一版本幂等。每份密文上限 4 MiB。Catalog 的 frontend 目录位于业务元数据根下，须与 Catalog 一起备份。PG 只对传输失败重试同一请求，最多重试两次。权限和 Schema 判断不下放给转发层。部署需要可信的内部 RPC 网络和相同版本组件。范围见[前端恢复合同](../../design/frontend.md#cluster-目录恢复)。
