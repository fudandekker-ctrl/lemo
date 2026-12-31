# 常驻集群 Web 控制台

参数统一查阅[配置与参数参考](../../reference/configuration.md)。仅接受规范名称；旧 CLI、环境和实例字段须按迁移表更新，PG 同样不接受旧名称。

Web 是已部署 lemo 服务的客户端，支持查看状态和配置、浏览表、提交 SQL 及查看计算执行。它不启动、停止或替代 frontend、catalog、master、worker。页面不把网页 HTTP 进程作为集群角色。

## 连接已有服务

[单机实例](cluster.md#单机启动)初始化时添加 `--web-port 18765` 即可。使用[集群部署脚本](script.md)时，设置 `console_port` 并按打印的 SSH 转发方式访问。两者都通过已配置的 DuckDB Frontend 查询，无需启动 PG。没有 DuckDB 地址池的旧部署保留 PG 入口。Web 可先于前端启动，在前端就绪前可查看集群与执行状态。

手动启动前，先部署 [DuckDB Frontend](frontend.md) 和[独立元信息服务](../tables/internal.md#启动和使用)。下例假设两台副本使用相同的 Master、角色、分区数和受管 schema。使用[已准备好 gRPC 依赖的 Python 环境](#进程身份与角色分组)运行。

```sh
LEMO_RPC_PYTHON_MODULE_DIRECTORY="$PWD/build/test-runner/generated" python3 modules/application/console/server.py \
  --console-duckdb-endpoints 192.0.2.10:19094,192.0.2.11:19094 \
  --console-master-endpoint 192.0.2.10:33190 --console-metadata-endpoint 192.0.2.10:19092 \
  --console-duckdb-namespace business=local.default --console-port 18765
```

`--console-duckdb-namespace` 供界面生成 SQL 表名，必须与 Master 的受管映射和前端的 schema 配置一致。未提供时仍可输入 SQL。表浏览使用 Master 所连接的 `lemo-metadata`，业务查询的来源和快照由前端与 Master 确认。Web 逐台探测 Ready，只选择支持查询参数和结果保留且 Master 实例身份相符的副本，在线副本配置不一致时暂停提交。每次查询随机选择起点，已确认的查询可在同池继续读取，提交结果未知时不重发 SQL，详见[前端服务协议](../../reference/protocols/frontend-master.md#duckdb-client)。

实验性 PG 兼容模式使用 `--console-frontend-directory`，与 DuckDB 地址池互斥。`--console-frontend-directory` 指向 `lemo frontend pg init` 已生成的部署目录，包含 Portal ABI 2 的 `conf/frontend.json`。Web 使用其中的安装路径加载原生 libpq，通过部署的 Unix socket、端口和用户连接 PG。请在能访问该 socket 和安装目录的主机上启动控制台。认证沿用 libpq 的 `.pgpass` / `PGPASSFILE` 等环境设置，前端初始化使用的单行密码文件不能直接作为 libpq 口令文件。凭据不传给浏览器。脚本部署的控制台从自身 `conf/deployment.json` 重建丢失的临时部署状态，详见[实例配置与启动入口](script.md#实例配置与启动入口)。Web 默认为本地回环 HTTP 服务，保留 Host/Origin 与静态内容限制，不是多用户权限系统。

PG 模式的 Master 地址默认读取 frontend 部署信息；可显式指定 `--console-master-endpoint`，但必须与 frontend 的配置一致。Worker 从该 master 的成员清单发现，不需要在 Web 再注册一份。Web 不生成演示表、不安装依赖、不开启 `LEMO_PRIVATE_PG_DEBUG`，也不接受旧 `--demo` / `--local-workers` / `--binary` 参数。

只观察集群和执行时可单独使用 `--console-master-endpoint HOST:PORT`。在这种模式下，若未提供前端地址池或 PG 目录，SQL 功能不会启用。传入 `--console-deployment-info-file` 时必须显式给出 Master 地址，即使也指定了前端目录。此时控制台可先启动，再由后台探测前端。

## 控制台入口

- **集群**：展示 DuckDB 前端副本或 PostgreSQL、Catalog、Master 的探测状态，以及 Worker 成员、槽位、线程和内存预算。实例行显示地址、PID 和状态。PostgreSQL 使用主进程 PID 与实际的 `listen_addresses`、`port`，仅 Unix socket 部署显示「未启用 TCP」。手动启动且未传部署信息文件时，控制台探测在线 Worker 的 PID 并核对 incarnation。传入部署信息文件时，Worker 状态来自 Master 成员清单，跳过逐节点探测，PID 显示未知。未采集的 RSS 和 CPU 显示未知。
- **表**：通过 catalog 枚举 Catalog → Namespace → Table，合计超过 1000 张表时本次枚举报错。选表后读取 Schema、表 ID、revision、snapshot、表根 Location 与 Metadata Location。仅从表 metadata 读取当前/历史 partition spec、源字段与变换（包括 bucket[N]），不再调用 PlanFiles 或遍历 manifest，不获取文件数、行数、大小、实际布局组和文件明细。无规则明确显示“未分区、未分桶”。控制台按表头中的 metadata URI 查询布局，并核对表 ID、revision 和 snapshot。读取失败或身份不匹配时保留表头并报告布局错误；具体读写准入见[内部表指南](../tables/internal.md#实现范围)，页面展示范围可覆盖更多分区规格。
- **SQL** 通过常驻前端执行单条 SELECT。`POST /api/queries` 接受 `application/json` 对象，请求体最多 128 KiB。其中 `sql` 必须是非空白字符串，按 UTF-8 计最多 64 KiB，不能包含 NUL。`mode` 默认为 `execute`，仅查看计划用 `explain`。DuckDB 模式的计划预览使用 `explain_sql`，不创建查询。
  - PG 模式先调用 `pg_catalog.lemo_compile` 检查来源、权限及查询形状。“查看计划”到此结束，执行时再由 PG Portal 提交。连接默认只读，单条语句超时 120 秒。PG 返回的 SQLSTATE 和错误信息会保留。
  - 请求和响应使用 `query_partitions`，Web 默认 2，取值为 1–4096 的整数。旧字段 `partitions` 会被拒绝。预览与执行都将本次分区数传给 DuckDB Frontend。PG 兼容模式设置 [PG 查询分区数](../../reference/configuration.md#pg-会话参数)。
  - PG 模式的 SQL 使用已部署的 Foreign Table 名称。控制台按 Master 公布的来源、Catalog 地址及表名关联 PG 映射，支持不同 SQL 别名。仅名称相似不足以建立关联。浏览表不会创建读取引用或修改映射和 Catalog。
- **执行**：从 master 的只读 `observe` 接口读取近期计算，不局限于本 Web 提交的查询。包含 Stage 显式依赖、Task 数、Attempt、执行轮次、Worker 分配、状态、错误、每次 Attempt 的起止时间/总耗时，以及 Coordinator 分阶段统计。来自其他客户端的 SQL 原文/结果未采集，明确注明；本 Web 查询可按 frontend 实际生成的身份关联回 SQL。

Web “查看表头”读取当前 Catalog 版本，不把它当作某条 SQL 的实际固定快照。执行时由 frontend 向 master 刷新和固定读取上下文；相关固定身份保留在实际执行计划的 `source_snapshot` 中。SQL 编译计划与实际 Stage 计划分别标注。

- **监控**：Compaction 区分待检查的表和已派发的执行，显示等待派发、运行中、后台槽位占用及额度。Master 定时从 TM 采样去重后的待检查表数，刷新页面不扫描 manifest。每笔在途重写可以打开执行详情，查看自动或手动来源、目标表、输入文件数及操作 ID。独立选表进程的 PID 和状态在集群页与 Master 同组展示。

- **配置**：顶部展示 DuckDB 前端数量或 PG 端口，以及已登记 Worker 的槽位、线程、内存预算合计。下方按集群页的角色分组列出实例，点开实例查看自身配置。PG 展示原生服务参数与认证文件路径、认证文件中的规则，以及监听、连接数、缓冲区、超时、结果批次和表绑定，Master 提供启动配置和来源映射，元信息服务提供目录配置。Worker 的槽位、线程和 DuckDB 内存预算取自成员快照，CPU 集、容器内存上限和状态目录取自该实例的部署记录。正式部署还显示角色配置文件路径及 Web 实例配置。同主机角色展示启动读取的主要字段，远端 Worker 的资源预算取自成员快照。在线、失联等运行状态在集群页查看。

目录表选择在表/SQL 页面中，查询历史留在 SQL 页面。

Web 在内存中保留前 100 行以内的预览（行数据 JSON 合计最多 1 MiB）。完整结果由 Master 管理。DuckDB 模式下载时通过原地址池的可用副本，用已确认的查询编号重新打开游标，按批生成 CSV，不重新执行 SQL。下载中切换副本时沿用原游标和批次序号。PG 兼容模式按原查询编号直接向 Master 取数。每个结果同时只允许一个下载，竞争请求返回 409。下载期间定期续租，分段写入超时为 30 秒。传输中途失败会中断 HTTP 分块响应。关闭未确认时重试原游标 ID，下一次下载前先确认旧游标关闭。整数与 NUMERIC 保持文本精度。CSV 中 NULL 用未加引号的 `\N` 表示，所有非 NULL 字段均加双引号，空串与字面 `\N` 因而可区分；可按 PostgreSQL COPY CSV 的 `HEADER`、`NULL '\N'` 约定导入。没有 ORDER BY 不承诺行序。服务端不加载 DuckDB 读取查询结果。

## 生命周期和观测边界

Web 为每次接纳的 SQL 请求分配本地 `id`。DuckDB 模式在提交响应中获得查询编号。PG 模式在执行结束时从同一 PG 连接读取只读参数 `lemo.session_last_query_id`，把已确认的 Master 查询 ID 记入 `execution_id`，据此匹配执行观测。查 [Master 日志](../../reference/runtime-observability.md)时用这个值匹配 `request_id`，查 Worker 任务时从执行事件中取内部 `query_id`。仅查看计划不会提交查询。若未取得查询 ID，控制台不会按 PID 或时间猜测。观测关联和 PG 连接清理完成后才公布终态，观测失败不改变 SQL 结果。

Web 退出时只取消自己的在途查询、关闭自己的连接和 HTTP 服务。SQL 记录保存在工作区下独立的 `resident-*` 目录。

Master 在本次启动周期内保留最近 16 个已释放查询的内存观测快照。每次观测还会返回最多 16 个未释放查询，优先展示排队或运行中的文件重写任务，同一优先级按创建时间从新到旧排列。计划与事件分别最多 32 KiB，输出统计最多 8 KiB，可能截断。观测历史淘汰不影响已有预览，下载需要 Master 结果仍可读取。执行详情取决于 Master 是否仍有对应观测记录。

`observe` 不续消费租约，不打开结果游标，不保留结果 Parquet 或任务输出，也不阻止正常 Release 和故障回收。Attempt 耗时使用 Master 生命周期观测，包含排队、执行和通信；不展示 Worker 内部输入准备、执行或输出发布计时。缺少观测时明确标注未采集。进行中耗时截至 master 最近一次采样，失联截止不代表 Worker 已停止。RPC 追踪独立通过运行日志提供，范围见[性能计量](../../testing/benchmarking.md#rpc-边界追踪)。并发 Task 耗时不能相加解释成查询延迟；DuckDB 内存预算不等于进程 RSS 硬限制。

## 验证与独立示例集群

可按需加 `--list` 预览选择。

```sh
python3 scripts/run_tests.py --tests duckdb_frontend_sql console_resident console_ui module_boundaries
```

统一 runner 负责依赖来源预检、构建及测试环境，不直接运行独立测试脚本绕过它。

`duckdb_frontend_sql` 使用真实 Web 与两台独立前端检查分区数、计划预览、副本下线后的重复下载、CSV 转义和过期拒绝。`console_resident` 显式部署独立 catalog、master、worker、frontend 后，再启动 Web 验证。它检查原生 PG 查询、同一 postmaster、任务/历史关联、外部 PG 查询可观测、Web 退出后集群仍存活，并最终清理自己的测试服务。测试数据初始化由 `metadata_seed_fixture` 完成，业务 SQL 使用常驻 PG/master。重复脚本入口 `test_console.py` / `test_console_catalog.py` 已删除，仅保留 `test_console_resident.py`。

底层 fixture 的 `--preview` 是显式保留独立示例集群的调试能力，不是普通 runner 验收步骤；需要使用时应先确认 runner 是否提供对应入口，不能据此绕过统一预检。Web 本身不管理集群服务。验证为同机真实独立进程，不代表物理多机或生产容量验证。

## 进程身份与角色分组

`Transport.ProcessInfo` 接收 Empty，返回类型化 ProcessInfoResponse 的 pid 与 incarnation，PID 在服务端取自 getpid。探测 Worker PID 时，返回的 incarnation 必须等于 master 成员清单中的 incarnation；失联或实例变化不沿用旧 PID。frontend 的 lemo_execution_stats 新增 postmaster_pid 字段，取自 PostgreSQL PostmasterPid，区别于每次探测连接的 backend_pid。旧服务未支持该接口或探测失败时仍明确显示未知，不能用 Web 本机进程猜测远端 PID。


协议层按协议列出服务实例，DuckDB 副本分别展示在线状态，未探测的 PID 显示未知。元信息列出 Catalog 实例，计算节点分列 Master 和 Worker。前端切换不覆盖 Master 故障。

通过 runner 选择 `console_resident` 时，可用 `--list` 预览注册与所需环境。浏览器观测、查询语义及跨进程交接各按实际报告说明。

控制台内部服务调用使用统一 gRPC，Python 环境需要 `grpcio==1.76.0` 与 `protobuf==6.33.0`，并通过 `LEMO_RPC_PYTHON_MODULE_DIRECTORY` 指向该制品的 CMake `generated` 目录（包含同一构建的 `duckdb_frontend_pb2.py`、`transport_pb2.py` 和 `values_pb2.py`）。测试入口会准备固定环境并设置该路径；部署不能继续使用旧 CSP1 控制台连接新服务。

## 查询线程句柄

接纳新查询时，控制台在提交锁内按 `Thread.is_alive()` 移除已结束的查询线程句柄；仍活跃的句柄保留给关闭流程等待。后续查询接纳及后台补扫都会回收已退出线程的句柄；回收句柄本身不删除文件，结果退出由下述生命周期负责，执行并发和关闭等待期限保持。关闭在状态锁内取得固定线程快照，再锁外等待，后台裁剪不会使等待跳过活跃句柄。不能把查询状态已完成当作线程已经退出。

此方式对照固定 CPython 3.10.11 的 [`socketserver._Threads.append/reap`](https://github.com/python/cpython/blob/v3.10.11/Lib/socketserver.py) 和 [`test_socketserver.test_threads_reaped`](https://github.com/python/cpython/blob/v3.10.11/Lib/test/test_socketserver.py)，采用追加前回收已结束线程的机制；控制台仍显式保存并等待自己的活跃 daemon 查询线程，不照搬上游排除 daemon 线程的规则。`console_diagnostics` 使用真实查询线程、受控 PG 替身与临时结果目录，覆盖连续短查询后的句柄回收、历史与预览保留及活跃线程关闭等待，不代表真实 PG 集群或压力验证；上游测试未运行。

<a id="console-result-lifecycle"></a>
## 查询记录与结果生命周期

SQL 记录、计划和预览属于当前 Web 会话。完整 CSV 不落盘。查询成功、失败、中断或完成计划预览后，默认保留 **1小时**；运行/排队期间不启动此计时。`expires_at`用于展示墙钟时间，实际保留时长按单调时钟计算。过期记录不再出现在历史中，新的详情/CSV请求返回404；已经取得下载读者的请求可完成，最后一个读者退出后才删除其目录。

SQL结束路径只保存原有状态元信息、登记到期时间并唤醒后台线程，不执行文件删除或等待删除完成。独立 `console-cleaner` 线程响应通知，并默认每 **5 分钟** 补扫；补扫负责无通知的过期、遗漏和删除失败重试。慢删除在控制台状态锁外执行；删除失败不恢复已过期入口，待清理记录保持到成功。只有确认目标目录已不存在才把文件不存在视为清理成功；子项丢失但目录仍在时继续重试。清理错误通过现有状态接口的 `errors.cleanup` 提供，不改写SQL结果。已接受的下载在打开游标之前登记读者，打开失败/客户端断开/正常结束都归还读者；打开和传输不持有查询状态锁。

关闭时先拒绝新查询/详情读取/下载，并沿原路径取消及等待查询线程；活动查询线程和下载读者全部退出后，由后台尝试删除当前会话目录。关闭调用不等待目录删除；进程先退出或发生崩溃时，遗留文件由下一次启动的后台扫描回收。重启不恢复旧查询记录，已退出会话的旧目录立即具备回收资格，不再等待其原保留期限。

每个会话持有工作区下的独立文件锁。后台只处理名称为 `resident-<32 位小写十六进制 ID>`、存在对应普通租约文件且能取得独占锁的会话目录。并行控制台的活跃会话、无租约目录、其他名称和符号链接均保留。租约文件位于会话目录外，目录删除失败时保留租约供下次重试。进程在创建目录前或删除目录后异常退出，后台会回收可独占的孤立租约。只在发布会话和回收锁文件时持有工作区锁，递归删除在锁外执行。

默认工作区为 `runs/console`，可用 `--console-workspace-directory` 指定独立目录。命令行的[保留和补扫参数](../../reference/configuration.md#console)使用毫秒，状态接口的 `result_retention_seconds` 使用秒。测试夹具使用独立工作区及较短期限。

机制对照实际读取固定 Spark **v4.0.1** 的 [ContextCleaner](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/ContextCleaner.scala) 的后台队列消费、周期触发与停止同步，以及 [ContextCleanerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/ContextCleanerSuite.scala) 的显式回收、强引用保护和释放后自动回收用例：采用后台处理、使用者退出前保留、独立触发补扫的约束。lemo以明确的完成时间、HTTP读者计数和进程租约适配，不使用JVM GC/弱引用，不改变Spark或计算引擎清理机制；上游测试未运行。

`console_diagnostics` 包含生命周期UT：终态/活跃状态区分、精确到期边界、下载保护、删除失败重试、遗漏通知补扫、慢删除下查询完成、关闭时读者保护、跨进程退出回收及目录边界。`console_resident` 保留真实PG/集群查询和完整CSV断言，并验证异常终止控制台后的重启回收、HTTP下载/过期404及文件退出。单机受控故障不证明所有文件系统或真实网络下的固定回收时延，`console_ui` 使用PATH上的Node.js 18+作为测试工具，解析完整页面脚本并执行真实poll/submit函数，确定性覆盖旧状态回复晚于新提交、详情404和正常过期；该VM测试不执行DOM渲染，不代替真实浏览器实测。控制台运行不依赖Node.js。

<a id="console-result-retention-budget"></a>
## 当前阶段的容量边界

最多同时接纳 8 条未完成请求，排队、编译和运行中的请求合并计数。最多 2 条并发处理。DuckDB 模式在出队后开始计时，在等待和批次之间检查 120 秒期限。PG 模式的 `statement_timeout` 为 120 秒，从 PG 处理语句时生效，不限制在 Web 队列中的等待时间。控制台未对历史条数、CSV 总字节数或单份结果大小设置硬上限。

DuckDB 模式读完末批后通过前端转交 `CloseResult.retain_ms`，成功后跳过普通释放。下载期间通过同池 `WaitQuery` 续租，关闭下载游标不重新设置保留期。PG 兼容模式使用原部署 PG 管理用户，通过仅超级用户可设的 `lemo.console_result_retention_ms` 请求保留。两者使用控制台保留时长，向上取整至毫秒，最多 7 天。普通结果占用 Master 查询登记和 Worker 保留额度，释放或租约过期后清理。重启可恢复范围仅限[已归档的 HDFS 结果](../../reference/result-storage.md#期限与恢复交接)。HDFS 的绝对期限可能早于控制台记录到期，预览仍可见时也可能已无法下载。
