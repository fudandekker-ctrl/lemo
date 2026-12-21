# 常驻集群 Web 控制台

参数统一查阅[配置与参数参考](../../reference/configuration.md)。仅接受规范名称；旧 CLI、环境和实例字段须按迁移表更新，PG 同样不接受旧名称。

Web 是已部署 lemo 服务的客户端，支持查看状态和配置、浏览表、提交 SQL 及查看计算执行。它不启动、停止或替代 frontend、catalog、master、worker。页面不把网页 HTTP 进程作为集群角色。

## 连接已有服务

使用[独立集群部署脚本](script.md)时，默认随控制节点启动 Web 控制台，按部署命令打印的 SSH 转发方式访问。管理首页展示服务和 Worker 的运行状态。集群和执行视图可先于 PG 初始化打开，SQL 在 PG 就绪后开放，表浏览在配置 Catalog 时可用。

先按 [常驻 frontend](frontend.md) 和 [独立元信息服务](../tables/internal.md#启动和使用) 部署集群。这里的 catalog 使用 `lemo-metadata` 的类型化 `Metadata` gRPC 接口，与 master 的 `--master-metadata-endpoint` 来源保持一致。旧 SQLite `catalog-serve` 不是此浏览器接口。

```sh
LEMO_RPC_PYTHON_MODULE_DIRECTORY=build/generated python3 modules/application/console/server.py \
  --console-frontend-directory /absolute/deployed/frontend \
  --console-metadata-endpoint 127.0.0.1:19092 --console-port 18765
```

`--console-frontend-directory` 指向 `lemo frontend pg init` 已生成的部署目录，包含 Portal ABI 2 的 `frontend.json`。Web 通过其中的 PG 地址、用户和安装路径加载原生 libpq，不启动 PG，不调用私有编译工具。认证沿用 libpq 的 `.pgpass` / `PGPASSFILE` 等环境设置，凭据不传给浏览器。Web 默认为本地回环 HTTP 服务，保留 Host/Origin 与静态内容限制，不是多用户权限系统。

master 地址默认读取 frontend 部署信息；可显式指定 `--console-master-endpoint`，但必须与 frontend 的配置一致。Worker 从该 master 的成员清单发现，不需要在 Web 再注册一份。Web 不生成演示表、不安装依赖、不开启 `LEMO_PRIVATE_PG_DEBUG`，也不接受旧 `--demo` / `--local-workers` / `--binary` 参数。

只观察集群和执行时可单独使用 `--console-master-endpoint HOST:PORT`。随部署运行时通过 Master 的成员清单更新 Worker 状态，省去逐节点 PID 探测，Worker PID 显示未知。

## 控制台入口

- **集群**：展示 PostgreSQL、Catalog、Master 的探测状态，以及 Worker 成员、槽位、线程和内存预算。实例行显示地址、PID 和状态。PostgreSQL 使用主进程 PID 与实际的 `listen_addresses`、`port`，仅 Unix socket 部署显示「未启用 TCP」。其他角色的 PID 来自监听服务，Worker 探测还会核对 incarnation。未采集的 RSS 和 CPU 显示未知。
- **表**：通过 catalog 枚举 Catalog → Namespace → Table，读取 Schema、表 ID、revision、snapshot、表根 Location 与 Metadata Location。仅从表 metadata 读取当前/历史 partition spec、源字段与变换（包括 bucket[N]），不再调用 PlanFiles 或遍历 manifest，不获取文件数、行数、大小、实际布局组和文件明细。无规则明确显示“未分区、未分桶”。规则与表头按同一 metadata URI 读取；具体读写准入见[内部表指南](../tables/internal.md#实现范围)，页面展示范围可覆盖更多分区规格。
- **SQL**：通过常驻 frontend 原生 PG 协议执行已支持的业务 SELECT。先调用同一 frontend 的 compile-only 接口作为单语句/业务能力检查；“查看计划”到此结束，执行则由 PG Portal 完成实际提交。设置只读默认事务和 120 秒语句超时。`/api/queries` 请求和响应统一使用 `query_partitions`，默认 2，整数范围 1–4096。旧字段 `partitions` 会被拒绝。执行和查看计划都设置 [PG 查询分区数](../../reference/configuration.md#pg-会话参数)。真实 PG SQLSTATE 和错误保留。SQL 使用已部署的 Foreign Table 名称，Web 不创建映射、不修改 Catalog。表与 SQL 名称按 master 显式公布的 source → catalog 地址/表名映射关联，支持不同 SQL 别名；仅名称相似不视为同一表；展示过程不调用 acquire/read_context，不创建读取引用。
- **执行**：从 master 的只读 `observe` 接口读取近期计算，不局限于本 Web 提交的查询。包含 Stage 显式依赖、Task 数、Attempt、执行轮次、Worker 分配、状态、错误、每次 Attempt 的起止时间/总耗时，以及 Coordinator 分阶段统计。来自其他客户端的 SQL 原文/结果未采集，明确注明；本 Web 查询可按 frontend 实际生成的身份关联回 SQL。

Web “查看表头”读取当前 Catalog 版本，不把它当作某条 SQL 的实际固定快照。执行时由 frontend 向 master 刷新和固定读取上下文；相关固定身份保留在实际执行计划的 `source_snapshot` 中。SQL 编译计划与实际 Stage 计划分别标注。

- **监控**：Compaction 区分待检查的表和已派发的执行，显示等待派发、运行中、后台槽位占用及额度。Master 定时从 TM 采样去重后的待检查表数，刷新页面不扫描 manifest。每笔在途重写可以打开执行详情，查看自动或手动来源、目标表、输入文件数及操作 ID。独立选表进程的 PID 和状态在集群页与 Master 同组展示。

- **配置**：顶部展示 PG 端口和已登记 Worker 的槽位、线程、内存预算合计。下方按集群页的角色分组列出实例，点开实例查看自身配置。PG 展示原生服务参数与认证文件路径、认证文件中的规则，以及监听、连接数、缓冲区、超时、结果批次和表绑定，Master 提供启动配置和来源映射，元信息服务提供目录配置。Worker 的槽位、线程和 DuckDB 内存预算取自成员快照，CPU 集、容器内存上限和状态目录取自该实例的部署记录。正式部署还显示角色配置文件路径及 Web 实例配置。同主机角色展示启动读取的主要字段，远端 Worker 的资源预算取自成员快照。在线、失联等运行状态在集群页查看。

目录表选择在表/SQL 页面中，查询历史留在 SQL 页面。

查询结果经 PG 逐行接收，最多在页面预览 100 行，完整结果流式写入当前 Web 会话的 CSV 下载文件。整数与 NUMERIC 保持文本精度。CSV 中 NULL 用未加引号的 `\N` 表示，所有非 NULL 字段均加双引号，空串与字面 `\N` 因而可区分；可按 PostgreSQL COPY CSV 的 `HEADER`、`NULL '\N'` 约定导入。没有 ORDER BY 不承诺行序。服务端不加载 DuckDB 读取查询结果。

## 生命周期和观测边界

Web 查询通过只读 `lemo.session_last_query_id` 获取 PG 已确认的 master Query ID，不按 PID 或时间猜测；该值经同步的 Session 读取取得，不读取辅助线程正在修改的字符串。Web 查询在执行观测关联和 PG 连接清理完成后才公布成功或失败终态，避免结果已完成但执行身份尚未关联的短暂状态。观测失败仍不改变 SQL 的实际结果。Web 退出只取消自己的在途 PG 请求、关闭自己的连接和 HTTP 服务，不停止集群进程。SQL 记录和下载文件保存在新建 `runs/console/resident-*`。Web 状态不是调度或事务权威。

master 最近保留最多 16 个已释放查询的内存观测快照，同时最多返回 16 个活跃查询，按 master 当前启动周期管理。计划与事件分别最多 32 KiB，输出统计最多 8 KiB，可能截断。Master 观测历史淘汰或服务重启后，已接收的 SQL 结果可在原 Web 会话的[保留期](#查询记录与结果生命周期)内继续访问。执行详情取决于 Master 是否仍有对应观测记录。

`observe` 不续消费租约，不打开结果游标，不保留结果 Parquet 或任务输出，也不阻止正常 Release 和故障回收。Attempt 耗时使用 Master 生命周期观测，包含排队、执行和通信；不展示 Worker 内部输入准备、执行或输出发布计时。缺少观测时明确标注未采集。进行中耗时截至 master 最近一次采样，失联截止不代表 Worker 已停止。RPC 追踪独立通过运行日志提供，范围见[性能计量](../../testing/benchmarking.md#rpc-边界追踪)。并发 Task 耗时不能相加解释成查询延迟；DuckDB 内存预算不等于进程 RSS 硬限制。

## 验证与独立示例集群

可按需加 `--list` 预览选择。

```sh
python3 scripts/run_tests.py --tests console_resident module_boundaries
```

统一 runner 负责依赖来源预检、构建及测试环境，不直接运行独立测试脚本绕过它。

测试脚本显式部署独立 catalog、master、worker、frontend 后，再启动 Web 验证。它检查原生 PG 查询、同一 postmaster、任务/历史关联、外部 PG 查询可观测、Web 退出后集群仍存活，并最终清理自己的测试服务。测试数据初始化由 `metadata_seed_fixture` 完成，业务 SQL 使用常驻 PG/master。重复脚本入口 `test_console.py` / `test_console_catalog.py` 已删除，仅保留 `test_console_resident.py`。

底层 fixture 的 `--preview` 是显式保留独立示例集群的调试能力，不是普通 runner 验收步骤；需要使用时应先确认 runner 是否提供对应入口，不能据此绕过统一预检。Web 本身不管理集群服务。验证为同机真实独立进程，不代表物理多机或生产容量验证。

## 进程身份与角色分组

`Transport.ProcessInfo` 接收 Empty，返回类型化 ProcessInfoResponse 的 pid 与 incarnation，PID 在服务端取自 getpid。Worker 的 incarnation 必须等于 master 成员清单中的 incarnation；失联或实例变化不沿用旧 PID。frontend 的 lemo_execution_stats 新增 postmaster_pid 字段，取自 PostgreSQL PostmasterPid，区别于每次探测连接的 backend_pid。旧服务未支持该接口或探测失败时仍明确显示未知，不能用 Web 本机进程猜测远端 PID。


协议层按协议列出服务实例，当前探测 PostgreSQL。元信息列出 Catalog 实例，计算节点分列 Master 和 Worker。当前控制台连接一个 PG 部署和一个 Master，角色分组保留实例列表。协议负载均衡及 Master 高可用属于后续设计。

控制台验证通过 runner 选择 `console_resident`，先预览注册与所需环境；浏览器观测、查询语义及跨进程交接各按实际报告说明，不以服务已启动代替验收。

控制台内部服务调用使用统一 gRPC，Python 环境需要 `grpcio==1.76.0` 与 `protobuf==6.33.0`，并通过 `LEMO_RPC_PYTHON_MODULE_DIRECTORY` 指向该制品的 CMake `generated` 目录（包含由同一 proto 生成的 `transport_pb2.py`）。测试入口会准备固定环境并设置该路径；部署不能继续使用旧 CSP1 控制台连接新服务。

## 查询线程句柄

接纳新查询时，控制台在提交锁内按 `Thread.is_alive()` 移除已结束的查询线程句柄；仍活跃的句柄保留给关闭流程等待。后续查询接纳及后台补扫都会回收已退出线程的句柄；回收句柄本身不删除文件，结果退出由下述生命周期负责，执行并发和关闭等待期限保持。关闭在状态锁内取得固定线程快照，再锁外等待，后台裁剪不会使等待跳过活跃句柄。不能把查询状态已完成当作线程已经退出。

此方式对照固定 CPython 3.10.11 的 [`socketserver._Threads.append/reap`](https://github.com/python/cpython/blob/v3.10.11/Lib/socketserver.py) 和 [`test_socketserver.test_threads_reaped`](https://github.com/python/cpython/blob/v3.10.11/Lib/test/test_socketserver.py)，采用追加前回收已结束线程的机制；控制台仍显式保存并等待自己的活跃 daemon 查询线程，不照搬上游排除 daemon 线程的规则。`console_diagnostics` 使用真实查询线程、受控 PG 替身与临时结果目录，覆盖连续短查询后的句柄回收、历史/CSV 保留及活跃线程关闭等待，不代表真实 PG 集群或压力验证；上游测试未运行。

<a id="console-result-lifecycle"></a>
## 查询记录与结果生命周期

控制台的SQL记录、计划、结果预览、CSV和失败时的部分文件属于当前Web会话的临时产物，不是业务表、Master结果租约或Worker Shuffle文件。查询成功、失败、中断或完成计划预览后，默认保留 **1小时**；运行/排队期间不启动此计时。`expires_at`用于展示墙钟时间，实际保留时长按单调时钟计算。过期记录不再出现在历史中，新的详情/CSV请求返回404；已经取得下载读者的请求可完成，最后一个读者退出后才删除其目录。

SQL结束路径只保存原有状态元信息、登记到期时间并唤醒后台线程，不执行文件删除或等待删除完成。独立 `console-cleaner` 线程响应通知，并默认每 **30秒** 补扫；补扫负责无通知的过期、遗漏和删除失败重试。慢删除在控制台状态锁外执行；删除失败不恢复已过期入口，待清理记录保持到成功。只有确认目标目录已不存在才把文件不存在视为清理成功；子项丢失但目录仍在时继续重试。清理错误通过现有状态接口的 `errors.cleanup` 提供，不改写SQL结果。已接受的下载在打开文件之前登记读者，打开失败/客户端断开/正常结束都归还读者；打开和传输不持有查询状态锁。

关闭时先拒绝新查询/详情读取/下载，并沿原路径取消及等待查询线程；活动查询线程和下载读者全部退出后，由后台尝试删除当前会话目录。关闭调用不等待目录删除；进程先退出或发生崩溃时，遗留文件由下一次启动的后台扫描回收。重启不恢复旧查询记录，已退出会话的旧目录立即具备回收资格，不再等待其原保留期限。

每个新会话在工作区根下持有独立的进程文件锁，后台只有获得旧会话锁才删除其目录，保护仍活跃的其他控制台。锁文件在会话目录外，部分删除失败不能使保护提前消失；启动发布和锁文件回收由短namespace锁串行化，实际目录删除在锁外。只清理生成的 `resident-` 会话目录及其失效租约文件，不跟随顶层符号链接、不清理其他名称或工作区外的文件。旧版本没有租约：若检测到另一个官方控制台进程，则保守延后无锁旧目录回收；升级时须先退出旧版本控制台，不能让旧版本与新清理协议同时写入同一根目录。新版本之间支持租约保护的并行实例。

默认工作区为 `runs/console`；`--console-workspace-directory` 可指定独立控制台工作区。`--console-result-retention-ms` 默认3600000，`--console-cleanup-interval-ms` 默认30000，两者要求有限正数。真实测试使用独立工作区及较短期限，不扫描开发者现有控制台文件。

机制对照实际读取固定 Spark **v4.0.1** 的 [ContextCleaner](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/ContextCleaner.scala) 的后台队列消费、周期触发与停止同步，以及 [ContextCleanerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/ContextCleanerSuite.scala) 的显式回收、强引用保护和释放后自动回收用例：采用后台处理、使用者退出前保留、独立触发补扫的约束。lemo以明确的完成时间、HTTP读者计数和进程租约适配，不使用JVM GC/弱引用，不改变Spark或计算引擎清理机制；上游测试未运行。

`console_diagnostics` 包含生命周期UT：终态/活跃状态区分、精确到期边界、下载保护、删除失败重试、遗漏通知补扫、慢删除下查询完成、关闭时读者保护、跨进程退出回收及目录边界。`console_resident` 保留真实PG/集群查询和完整CSV断言，并验证异常终止控制台后的重启回收、HTTP下载/过期404及文件退出。单机受控故障不证明所有文件系统或真实网络下的固定回收时延，`console_ui` 使用PATH上的Node.js 18+作为测试工具，解析完整页面脚本并执行真实poll/submit函数，确定性覆盖旧状态回复晚于新提交、详情404和正常过期；该VM测试不执行DOM渲染，不代替真实浏览器实测。控制台运行不依赖Node.js。

<a id="console-result-retention-budget"></a>
## 当前阶段的容量边界

当前阶段采用上述完成后保留1小时、后台异步清理与重启回收的生命周期，不增加历史条数、总CSV字节或单结果字节硬上限；容量预算退出当前活动待办。现有最多8条未完成查询、执行并发2及120秒statement_timeout保持不变。

Master 的 HDFS 结果归档与 Web 的 CSV 下载使用独立生命周期。控制台仍把 CSV 写入自己的工作区，活动下载、保留窗口内的大结果及删除失败均可能延后空间释放。保留期限约束记录何时过期，磁盘用量仍需按实际结果大小和并发情况核对。
