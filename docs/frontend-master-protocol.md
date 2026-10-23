# frontend–master 计划与结果契约（P05）

服务职责以标准设计 3.1、4 节为准。本页描述已接入的计划、结果和消费接口。生产 PG 调用链及能力边界见[常驻 frontend](resident-frontend.md)；验证以 P05 制品记录为准。

## 自有计划提交 v1

现有受信任集群服务封装新增：

```text
CSPARK_CLUSTER 1 submit_plan 1 "request-id" PARTITIONS "frontend-principal" "CSPARK_BOUND_PLAN ..."
```

request-id 沿用 1..80 字符集群身份，分区 1..10000，principal 必填且不超过 256 字节，计划文本不超过 512 KiB（整体仍受现有 1 MiB 消息限制）。公共 BoundPlan v1/v2/v3 均由共享校验器解析，不能携带任意物理文件绑定。语义版本和来源 Schema/固定快照仍属于公共计划。

master 使用入口注入的 `ClusterPlanResolver` 处理身份授权、固定来源解析和 lowering，接着复用既有 Query/FIFO/Stage/Worker 生命周期。该回调与 SQL 编译回调分开；plan-only 服务不安装 SQL 编译器也可运行。默认 coordinator CLI 和生产 PG frontend 均使用该回调（见下节）。

请求身份绑定规范化计划、principal 和 partitions；相同内容重发返回 accepted，不重新解析来源或执行。不同计划/配置/身份、跨 SQL/Plan 接口复用身份、未知版本及畸形计划拒绝；释放后的身份不能重新执行。原 status/cancel/release 及结果文件接口暂时保留。

principal 是受信任 frontend 转交的身份上下文，不是 RPC 自身的认证证明；此增量不宣称 master 公网访问安全或完整业务权限系统。PG 认证及授权映射须在实际 frontend 链路中另外接通。

### 分区结果提交（代码已接入，未验证）

PG SELECT 现在发送 `submit_cursor_plan 1 "request-id" PARTITIONS "principal" "CSPARK_BOUND_PLAN ..."`，参数和授权解析沿用 submit_plan，重复请求身份额外绑定交付方式，不能与 submit_plan/写入方式互换。此入口只供有界结果游标消费：status 的 key 为消费 token，bytes/sha256 为分区清单指纹，不注册可下载的合并 Parquet。旧 submit_plan、SQL submit 继续返回可下载文件，写入入口不变。PG 与 master 需同步升级，不自动回退重提，避免提交未知后换方式执行两次。

master 仍下载最终结果端口，但不合并重写；将已关闭且独占的下载文件在同一文件系统内接管为只读 result-data（不重复复制 payload），随后以原终态围栏和 publication.receipt 发布 result-files.txt。最多 10000 文件，清单不超过 4 MiB，包含内部执行 query 身份、固定序号相对路径、bytes 和 SHA256。恢复同时检查发布回执、清单以及每个 payload；缺失、修改或符号链接均不能确认成功。execution.context 保存 partitioned_query，任务恢复保持交付方式。未进入发布的残留分区、临时清单及下载目录在任务恢复前一起隔离；Publishing 的暂存清单和 payload 保留供发布恢复。

ResultCursor 按清单顺序逐文件打开独立结果连接，跳过空文件，每次只持有一个文件流、一个 DuckDB chunk、一个待发行及上次编码批次；跨文件沿用序号、行/字节上限、响应重放和失败保留。消费关闭/过期先中断并等待游标，再释放整个查询目录。该路径消除重复 Parquet 编码，仍有 Master 全量下载与全量结果保留；尚未实现 Worker 远端按需取数，不代表分布式流式结果或性能收益已经验证。

分区结果的当前服务共享 payload 预算默认 8 GiB，`QueryConsumptionOptions.result_staging_bytes` 或 coordinator 的 `--result-staging-bytes BYTES` 可覆盖，0 表示不允许非空 payload。下载前按已选结果预留；重算时同时计入仍在 final-input 的旧 Attempt、残留下载和新候选增量，整数溢出拒绝。额度只增不减，直到查询目录删除成功才归还，EOF/Close 或执行结束本身不归还。即使清理失败也不提前释放额度。容量不足返回 SQLSTATE 54000，消费者可释放已有结果后以新请求提交；不排队等待消费持有的容量，原请求仍是一次终态失败。每轮下载另检查当前文件系统可用空间，此检查不等同文件系统级预留。

预算限于当前服务的 submit_cursor_plan 结果 payload，不含元数据、DuckDB spill、源镜像、Worker 输出、旧下载接口及历史服务会话。独立 NetworkCoordinator.execute_partitioned 可注入同一入站预留回调，未注入时仅做大小溢出与可用空间检查；手动恢复/旧会话保留文件没有自动加入新服务额度。诊断追加 `CSPARK_RESULT_STAGING 1 CAPACITY RESERVED`，RESERVED 是保守预留峰值而非精确物理磁盘使用。

## 当前验证

`plan_service` 启动真实 master 服务与注册 Worker，直接提交自有 SUM 计划并取回结果，确认没有 SQL 编译器也实际完成计算。覆盖请求重放、身份/配置/计划冲突、未知版本、畸形计划和幂等释放。与 `master_control` 聚焦 2/2 通过；模块边界检查通过。

OpenResult/FetchBatch/CloseResult 见下节。结构化查询错误、提交未知时取消、消费租约和故障回收须继续实现后验证。

## 结果游标 v1（已接入）

```text
CSPARK_CLUSTER 1 open_result 1 "request-id" "cursor-id" ROW_LIMIT BYTE_LIMIT
CSPARK_CLUSTER 1 fetch_batch 1 "request-id" "cursor-id" SEQUENCE
CSPARK_CLUSTER 1 close_result 1 "request-id" "cursor-id"
```

仅自有计划产生的显式 Schema 结果可打开；结果投影必须已纳入计划。每查询一个消费游标，同 ID/同限制 Open 重放返回不可变 descriptor（结果 token、完整字段 ID/名称/类型/精度/标度/可空性、协商限制）。不同游标/限制或关闭后重开拒绝；Close 幂等，Release 在游标关闭前拒绝。

Fetch 从序号 0 起。只接受下一序号或最近一次序号；最近批次原样重放以处理响应丢失，跳号、旧序号和终止批次之后继续拉取拒绝。下一批次隐式确认上批，最多保留一个编码批次、一个待发行和一个 DuckDB chunk。结果读取使用 master 独立连接、共享 64 MB 实例；不在全局 Query 锁下取数。Close 中断本连接并同步清理，不影响其他连接。精确 wire 行/字节双限制，超大单行显式报错，错误后不会跳过坏行继续。

`CSPARK_RESULT_BATCH 1` 携带序号、列数、end 及 rows；end 可随最后一批数据或空批返回。NULL 和空串分别编码，非 NULL 是规范文本的十六进制字节；SQL 类型由 descriptor 决定。最大 1024 行/1 MiB，最小 256 B。字符串中的 NUL 能穿过该中立传输层，但 PG 类型是否可表示须由 PG 入口另行拒绝。

聚焦 `result_cursor` 覆盖 3000 行跨数百批次的顺序、UTF8/NULL、精确响应重放、双上限、EOF/Close、超大行失败不可跳过；`plan_service` 通过真实 master/Worker 打开类型化 SUM 结果并验证释放引用与重放。消费租约、结构化状态和实际 PG 路由已接入，见后文及生产验证。

## 消费租约与提交未知时取消

类型化提交从接收起即有消费租约，默认 30 秒；相同内容 SubmitPlan、Status、OpenResult、FetchBatch 续租。调用方在规划/计算等待和 Portal 挂起期间也必须定期 Status，超过期限即视为放弃，不因服务端仍在计算而自动续租。后台默认每 250 ms 检查，先围栏新操作、取消共享调度与在途执行，再在 Query 锁外关闭结果连接，待执行退出和引用清理后释放结果及查询目录。释放身份持久标记阻止迟到重试重执行；停止服务也关闭全部结果连接。此租约是进程死亡的兜底机制，不能代替正常 End/错误回调的主动取消关闭。旧 SQL 兼容入口仍用显式 Release，无此租约。

Cancel 未知 request-id 也可返回 accepted 并记录取消围栏；迟到的 SubmitPlan 只绑定原请求内容并进入 cancelled，不能开始规划或调度。已释放 ID 的 Cancel 返回 terminal。该内部接口要求可信集群调用者；记录的有效期为当前 master 服务命名空间，master 重启不承诺自动重放/HA。

`consumption` 以缩短租约验证未知提交取消、正常续租保活、停止所有消费者调用后自动关闭文件/释放引用、排队与规划中到期、后续健康查询；该单测使用失联模拟；生产 `pg_resident` 已覆盖实际 PG backend SIGKILL 与 master 消费租约回收。

## 结构化 Query 状态 v1

`CSPARK_CLUSTER 1 query_status "request-id"` 返回 `CSPARK_QUERY_STATUS 1 "id" state phase "sqlstate" "message"`，并续消费租约。phase 为 admission/planning/execution/publication/result；非错误状态 SQLSTATE 为空，cancelled 为 57014；当前不能结构化归因的规划/Worker 异常明确返回 XX000，保留最多 4096 字节诊断，不通过错误字符串猜测数据库错误码，也不承诺这些错误可重试。PG 自身解析/绑定/权限/取消的原生 SQLSTATE 应由 PG 保持。协议畸形/身份冲突及传输不可达仍是 RPC 错误，不冒充 Query 已经失败。旧 status 文件接口保留兼容。

## 固定读取上下文 v1

`CSPARK_CLUSTER 1 read_context 1 "principal" COUNT "registered-source" ...` 返回 `CSPARK_READ_CONTEXT 1 COUNT "BoundPlan source binding" ...`，当前一次最多三个不同来源（最多两个查询输入加一个 INSERT 目标）。绑定仅含名称、Schema、可选固定 Catalog revision/metadata URI/原生或内部 snapshot，无物理文件、PG OID 或授权执行的 SQL。它是不可变读取身份，不持有独立长期事务；SubmitPlan 必须再次校验来源和固定版本。多表绑定逐表固定，不声称已有跨表原子 Catalog 快照。

默认 coordinator 现已安装此解析器和 SubmitPlan，允许 `--table NAME=FILE`（本地验收）及 `--catalog-table NAME=CATALOG_NAME --catalog ENDPOINT --extensions PATH`（当前 LocalFileIO Iceberg）。Catalog 按读取上下文的固定 revision 重新解析；lowering 检查表 ID/metadata/snapshot/Schema 一致，不能用最新 head 替换已固定版本。CLI `--frontend-role ROLE` 配置可信 frontend 可转交的角色集合（缺省 postgres）；PG 表权限仍须 PG 自身检查，此集合不构成 RPC 密码认证或细粒度业务 ACL。

默认 coordinator 不安装逐查询私有 PG 编译器；旧 SQL 服务需显式 `--sql-compat on`，仅本地表。生产 frontend 在每次执行刷新该上下文，复核 Schema 后提交；snapshot 已固定的 SubmitPlan 在 head 变化后仍按原 revision 解析。

## 生产链路验证

`pg_resident` 经真实 PG/pq、master 和 Worker 检查 Schema、Portal、原生权限/认证、取消、故障及消费清理。`pg_resident_catalog` 使用真实 Catalog/Iceberg 历史版本：读取响应固定 v1 后在提交前推进 head 到 v2，仍执行 v1；下一次缓存执行刷新 v2；Schema 变化在提交前拒绝，管理员修正 PG 映射后重编译成功。故障代理只在测试中截断已接收的 Submit/Fetch 响应，确认同请求/序号重试、两次 Submit 响应丢失后的取消释放、提交未知时原生取消及计算完成/取批期间的取消竞态。NUL 转 Datum 错误与协商超大行失败也会清理远端引用。

## 只读执行观测 v2

`CSPARK_CLUSTER 1 observe` 返回 `CSPARK_OBSERVATIONS 2 OBSERVED_AT_MS COUNT`，随后每条记录依次为：quoted request-id、state、phase，毫秒 Unix created/started/finished（0 为未知），quoted error、actual execution plan、Attempt events、Coordinator timings JSON、Stage statistics、Worker Attempt timings。OBSERVED_AT_MS 是 master 最近采样的 Unix 毫秒时间。Web 读取器仍接受无新增计时文本的 v1。文本编码与现有 `std::quoted` 协议一致，可包含换行。

最多返回最近 16 个活跃请求及最近 16 个已释放请求。计划/事件分别限 32 KiB，timings/statistics 分别限 8 KiB，Worker Attempt timings 限 32 KiB；诊断可能截断，不作为调度决定或完整审计记录。已释放记录只留内存诊断文本，不保留结果或任务文件，随 master 重启清空。接口不续消费租约、不打开游标、不改变查询状态。

frontend 生成的随机 request-id 使用 `pg-PID-RANDOM` 形式；PID 是提交该请求的 PG backend PID，不是 postmaster PID。Web 为每条 SQL 使用独立 PG 连接，以 libpq 的 backend PID 和时间范围关联 master 生成的实际身份，不自行生成或提交 master Query。该命名只提供观测关联，不提供认证。

`CSPARK_CLUSTER 1 sources` 返回 `CSPARK_SOURCES 1 COUNT`，随后每项为 quoted source、Catalog endpoint、完整 Catalog table 名称。映射由 CLI 部署时注入（当前仅 `--metadata` 来源），不枚举数据文件、不 acquire 快照、不续租。Web 以此关联 SQL 别名与 catalog 表，不能从表名或 Schema 相似性推测身份。

Attempt events 保持原五个字段和 `round=`，新增可选 `started_ms=`、`finished_ms=`、`duration_ns=`。开始指 Worker 接收确认，结束指 master 观测到终态；duration 来自 master 单调时钟。invalidated 不覆盖已完成时长；恢复但没有原始开始事件的 Attempt 不补造计时。Worker 实测记录另存 `task-timings.log`，每行为 quoted task-name、stage-round、下述 `CSPARK_ATTEMPT_TIMINGS` 文本。

## 内部表写入提交与确认（T02）

新增 `submit_write_plan 1 "request-id" PARTITIONS "principal" "CSPARK_STATEMENT 1 INSERT …"`，以及 `write_result 1 "request-id"`。Statement 内携带两个 quoted BoundPlan：输入查询和 identity target binding。target 只有稳定身份、Schema 和固定版本，不带数据文件或 SQL 文本；现有 SELECT 的 submit_plan/BoundPlan wire 不变。Statement 总大小仍限 512 KiB；master 入口验证目标必须是已注册内部表，并注入 Writer sink 和事务发布回调。相同身份绑定完整 Statement、角色与分区配置，重发不重复执行。

write_result 只对已确认成功的写入返回 `CSPARK_WRITE_RESULT 1 "operation" "table-id" "metadata" ROWS REVISION`。PG 校验操作/目标身份和提交版本，返回 INSERT 0 ROWS，不打开结果游标。写入提交未知为 08007，明确版本冲突为 40001；不根据异常字符串猜错误码。

master 在有效终端输出选择后，在查询锁下从 execution 进入 publication，随后在锁外调用事务发布。此前取消可阻止发布，此后 Cancel 返回 terminal（表示取消太迟），消费租约及正常停机等待发布结果，不把已提交状态改为 cancelled。发布结束后继续既有消费/释放流程；持久事务回执不随 Query 目录删除。调用方中断不得重新生成身份盲目追加；PG 保留最近写入操作 ID 供查询，backend/服务死亡按持久日志人工确认，不承诺 master HA。

coordinator 新增 `--internal-table NAME=TABLE --catalog ENDPOINT --internal-warehouse ROOT`，内部读取使用 C++17 CatalogClient 和 InternalTableFormat；旧 `--catalog-table`/`--metadata` 仍走既有 Iceberg 路径。新增能力需要配套前后端/PG patch，不宣称旧服务可接受新写协议或任意外部 Catalog 可写。
