# frontend–master 类型化查询与结果接口

内部接口由 `proto/transport.proto` 的 `Cluster` 服务和 `proto/values.proto` 定义。`ClusterClient` 直接发送/接收生成消息；PG 本地 C ABI、保存计划和检查点的文本格式不作为 RPC 正文。部署见[frontend 指南](../../guides/deployment/frontend.md)，通用生命周期见[transport](transport.md)。

## 计划提交与固定来源

| 方法 | 请求 | 结果 |
|---|---|---|
| SubmitPlan / SubmitCursorPlan | request_id、partitions、principal、结构化 BoundPlan | accepted |
| SubmitWritePlan | request_id、partitions、principal、输入 BoundPlan、目标 BoundPlan | accepted |
| SubmitSql | request_id、partitions、SQL；仅显式 SQL compatibility 配置 | accepted |
| ReadContext | principal、去重来源名称列表 | 同序结构化来源绑定 |
| QueryStatus | request_id | id、state、phase、sqlstate、message |
| QueryArtifact | request_id | state、detail、key、bytes、sha256 |
| CancelQuery / ReleaseQuery | request_id | accepted/terminal 或 released |
| WriteResult | request_id | operation、table_id、metadata、rows、revision |

集群请求最多 1 MiB，单个 BoundPlan 的 Protobuf 大小最多 512 KiB；身份限制为 1..80 个受限 ASCII 字符，partitions 为 1..10000，principal 必填且最多 256 字节。BoundPlan 拥有绑定语义、字段和 Schema，不能授予任意物理文件绑定。master 注入的解析器复核授权、固定来源及版本，再进入 C++ lowering 和原调度链。

请求身份绑定规范化计划、principal、partitions 和交付方式。同内容重发确认原请求，不重新解析来源或执行；更换 SQL/Plan/写入/游标方式、参数或身份拒绝。释放身份不能重新执行。CancelQuery 对尚未知的 ID 保存取消围栏；迟到提交只绑定该身份并进入 cancelled。

公共 BoundPlan 按其[现行版本合同](bound-plan.md#当前格式与交接)校验，外层格式不替代内嵌 LocalPlan 及必须降低的语义要求。

ReadContext 一次支持 1..129 个不同来源，包含名称、Schema 和可选固定 Catalog revision/metadata URI/snapshot；不携带 PG OID、物理文件或可授权 SQL。Submit 再次校验固定版本，不追随最新 head；多表逐表固定，不声明跨表原子 Catalog 快照。零来源字面/空关系不调用空 ReadContext，提交仍校验 principal。PG 的对象/函数权限仍归 PG；principal 是受信任 frontend 上下文，不是 RPC 的密码学认证。

## 分区结果与结果游标

SubmitCursorPlan 保留选中的 Worker 分区输出，QueryArtifact 的 key 是消费 token，bytes/sha256 绑定分区清单，不提供合并文件下载。原整文件交付仍由 SubmitPlan/SubmitSql 明确选择，不因下载失败自动换方式重新执行。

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
