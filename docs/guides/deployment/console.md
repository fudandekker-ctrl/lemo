# 常驻集群 Web 控制台

Web 是已部署 cspark 服务的客户端，只展示状态、浏览表、提交 SQL 和查看计算执行。它不启动、停止或替代 frontend、catalog、master、worker。页面不把网页 HTTP 进程作为集群角色。

## 连接已有服务

先按 [常驻 frontend](frontend.md) 和 [Catalog 服务](../tables/catalog-query.md) 部署集群。这里的 catalog 使用 `cspark-metadata` 的类型化 `Metadata` gRPC 接口，与 master 的 `--metadata` 来源保持一致。旧 SQLite `catalog-serve` 不是此浏览器接口。

```sh
CSPARK_GRPC_PYTHON=build/generated python3 tools/console/server.py \
  --frontend-dir /absolute/deployed/frontend \
  --catalog 127.0.0.1:19092 --port 18765
```

`--frontend-dir` 指向 `scripts/pg_frontend.py init` 已生成的部署目录，包含 Portal ABI 2 的 `frontend.json`。Web 通过其中的 PG 地址、用户和安装路径加载原生 libpq，不启动 PG，不调用私有编译工具。认证沿用 libpq 的 `.pgpass` / `PGPASSFILE` 等环境设置，凭据不传给浏览器。Web 默认为本地回环 HTTP 服务，保留 Host/Origin 与静态内容限制，不是多用户权限系统。

master 地址默认读取 frontend 部署信息；可显式指定 `--master`，但必须与 frontend 的配置一致。Worker 从该 master 的成员清单发现，不需要在 Web 再注册一份。Web 不生成演示表、不安装依赖、不开启 `CSPARK_PRIVATE_PG_DEBUG`，也不接受旧 `--demo` / `--local-workers` / `--binary` 参数。

## 四个入口

- **集群**：frontend、catalog、master 服务接口的实际探测状态；worker 成员、启动身份、地址、在线/预下线/失联状态、槽位及线程/内存预算。PID 来自服务自身：frontend 显示 PostgreSQL 主进程 PID，其他角色显示监听服务所属进程 PID；Worker 还核对成员 incarnation。未采集进程 RSS 和 CPU，因此这些指标显示未知，不用角色数量推算物理进程数量。角色名称直接显示 frontend、catalog、master、worker。集群列表只显示角色、PID、地址和状态；frontend 地址读取 PG 实际 listen_addresses/port，内部 libpq 使用的 Unix socket 路径不作为服务地址。仅 Unix socket 部署会明确显示未启用 TCP，不能捏造 IP 监听。
- **表**：通过 catalog 枚举 Catalog → Namespace → Table，读取 Schema、表 ID、revision、snapshot、表根 Location 与 Metadata Location。仅从表 metadata 读取当前/历史 partition spec、源字段与变换（包括 bucket[N]），不再调用 PlanFiles 或遍历 manifest，不获取文件数、行数、大小、实际布局组和文件明细。无规则明确显示“未分区、未分桶”。规则与表头按同一 metadata URI 读取；当前表读写实现仍只接受未分区 Iceberg v2，展示规则不代表扩展执行能力。
- **SQL**：通过常驻 frontend 原生 PG 协议执行已支持的业务 SELECT。先调用同一 frontend 的 compile-only 接口作为单语句/业务能力检查；“查看计划”到此结束，执行则由 PG Portal 完成实际提交。设置只读默认事务、120 秒语句超时和请求分区数。真实 PG SQLSTATE 和错误保留。SQL 使用已部署的 Foreign Table 名称，Web 不创建映射、不修改 Catalog。表与 SQL 名称按 master 显式公布的 source → catalog 地址/表名映射关联，支持不同 SQL 别名；仅名称相似不视为同一表；展示过程不调用 acquire/read_context，不创建读取引用。
- **执行**：从 master 的只读 `observe` 接口读取近期计算，不局限于本 Web 提交的查询。包含 Stage 显式依赖、Task 数、Attempt、执行轮次、Worker 分配、状态、错误、每次 Attempt 的起止时间/总耗时及输入准备、节点内执行、输出发布耗时，以及 Coordinator 分阶段统计。来自其他客户端的 SQL 原文/结果未采集，明确注明；本 Web 查询可按 frontend 实际生成的身份关联回 SQL。

Web “查看表头”读取当前 Catalog 版本，不把它当作某条 SQL 的实际固定快照。执行时由 frontend 向 master 刷新和固定读取上下文；相关固定身份保留在实际执行计划的 `source_snapshot` 中。SQL 编译计划与实际 Stage 计划分别标注。

左侧只保留四个主入口；目录表选择在表/SQL 页面中，查询历史留在 SQL 页面，不在侧栏重复。

查询结果经 PG 逐行接收，最多在页面预览 100 行，完整结果流式写入当前 Web 会话的 CSV 下载文件。整数与 NUMERIC 保持文本精度。CSV 中 NULL 用未加引号的 `\N` 表示，所有非 NULL 字段均加双引号，空串与字面 `\N` 因而可区分；可按 PostgreSQL COPY CSV 的 `HEADER`、`NULL '\N'` 约定导入。没有 ORDER BY 不承诺行序。服务端不加载 DuckDB 读取查询结果。

## 生命周期和观测边界

Web 查询通过只读 `cspark.last_query_id` 获取 PG 已确认的 master Query ID，不按 PID 或时间猜测；该值经同步的 Session 读取取得，不读取辅助线程正在修改的字符串。Web 查询在执行观测关联和 PG 连接清理完成后才公布成功或失败终态，避免结果已完成但执行身份尚未关联的短暂状态。观测失败仍不改变 SQL 的实际结果。Web 退出只取消自己的在途 PG 请求、关闭自己的连接和 HTTP 服务，不停止集群进程。SQL 记录和下载文件保存在新建 `runs/console/resident-*`。Web 状态不是调度或事务权威。

master 最近保留最多 16 个已释放查询的内存观测快照，同时最多返回 16 个活跃查询，按 master 当前启动周期管理。计划与事件分别最多 32 KiB，输出统计最多 8 KiB，可能截断。观测失败、历史淘汰或 master 重启后，Web 仍保留自己成功接收的 SQL 结果，但不能承诺旧执行详情始终可查。

`observe` 不续消费租约，不打开结果游标，不保留结果 Parquet 或任务输出，也不阻止正常 Release 和故障回收。Attempt 耗时使用 Master 生命周期观测，包含排队、执行和通信；不展示 Worker 内部输入准备、执行或输出发布计时。缺少观测时明确标注未采集。进行中耗时截至 master 最近一次采样，失联截止不代表 Worker 已停止。RPC 追踪独立通过运行日志提供，范围见[性能计量](../../testing/benchmarking.md#rpc-边界追踪)。并发 Task 耗时不能相加解释成查询延迟；DuckDB 内存预算不等于进程 RSS 硬限制。

## 验证与独立示例集群

```sh
python3 scripts/run_tests.py --tests console_resident module_boundaries --list
python3 scripts/run_tests.py --tests console_resident module_boundaries
```

统一 runner 负责依赖来源预检、构建及测试环境，不直接运行独立测试脚本绕过它。

测试脚本显式部署独立 catalog、master、worker、frontend 后，再启动 Web 验证。它检查原生 PG 查询、同一 postmaster、任务/历史关联、外部 PG 查询可观测、Web 退出后集群仍存活，并最终清理自己的测试服务。测试数据初始化由 `metadata_seed_fixture` 完成，业务 SQL 使用常驻 PG/master。重复脚本入口 `test_console.py` / `test_console_catalog.py` 已删除，仅保留 `test_console_resident.py`。

底层 fixture 的 `--preview` 是显式保留独立示例集群的调试能力，不是普通 runner 验收步骤；需要使用时应先确认 runner 是否提供对应入口，不能据此绕过统一预检。Web 本身不管理集群服务。验证为同机真实独立进程，不代表物理多机或生产容量验证。

## 进程身份与角色分组

`Transport.ProcessInfo` 接收 Empty，返回类型化 ProcessInfoResponse 的 pid 与 incarnation，PID 在服务端取自 getpid。Worker 的 incarnation 必须等于 master 成员清单中的 incarnation；失联或实例变化不沿用旧 PID。frontend 的 cspark_execution_stats 新增 postmaster_pid 字段，取自 PostgreSQL PostmasterPid，区别于每次探测连接的 backend_pid。旧服务未支持该接口或探测失败时仍明确显示未知，不能用 Web 本机进程猜测远端 PID。


角色按前端、元信息、计算节点分组；计算节点先 master 后 worker。同一角色按实例展示，分组不表示高可用。

控制台验证通过 runner 选择 `console_resident`，先预览注册与所需环境；浏览器观测、查询语义及跨进程交接各按实际报告说明，不以服务已启动代替验收。

控制台内部服务调用使用统一 gRPC，Python 环境需要 `grpcio==1.76.0` 与 `protobuf==6.33.0`，并通过 `CSPARK_GRPC_PYTHON` 指向该制品的 CMake `generated` 目录（包含由同一 proto 生成的 `transport_pb2.py`）。测试入口会准备固定环境并设置该路径；部署不能继续使用旧 CSP1 控制台连接新服务。

## 查询线程句柄

接纳新查询时，控制台在提交锁内按 `Thread.is_alive()` 移除已结束的查询线程句柄；仍活跃的句柄保留给关闭流程等待。该清理在后续查询接纳时发生，不删除查询历史、结果文件或下载入口，也不改变执行并发和关闭等待期限。不能把查询状态已完成当作线程已经退出。

此方式对照固定 CPython 3.10.11 的 [`socketserver._Threads.append/reap`](https://github.com/python/cpython/blob/v3.10.11/Lib/socketserver.py) 和 [`test_socketserver.test_threads_reaped`](https://github.com/python/cpython/blob/v3.10.11/Lib/test/test_socketserver.py)，采用追加前回收已结束线程的机制；控制台仍显式保存并等待自己的活跃 daemon 查询线程，不照搬上游排除 daemon 线程的规则。`console_diagnostics` 使用真实查询线程、受控 PG 替身与临时结果目录，覆盖连续短查询后的句柄回收、历史/CSV 保留及活跃线程关闭等待，不代表真实 PG 集群或压力验证；上游测试未运行。

<a id="console-result-retention-budget"></a>
## 控制台结果与历史保留的资源风险

- 分类：静态风险；状态：待测量；主 owner：控制台操作边界。`f44d239b` 静态核查，影响为控制台内存/本地磁盘和持续使用可用性，等级待定；未确认OOM、磁盘耗尽或引擎错算。 处理层级：L2专项分析；接收人待分配，需取得下述最小取证后再判断是否具备修复条件；未派单。
- 依据：`tools/console/server.py::submit` 仅限制queued/planning/running总数为8，完成job继续保留在 `jobs`；查询将全部结果逐批写入各job的 `result.csv`，仅页面preview限制为100行。未见总历史项数、累计CSV字节预算或保留期限/删除入口，重复成功执行可持续增加本地保留量；启动生成新会话目录，关闭仅取消并等待线程，不删除这些结果。
- 反证：实际执行并发为2、SQL有120秒statement_timeout，结果逐批写文件而非整结果驻留内存；预览100行也确实限制页面内存。这些限制不能替代历史总量或结果磁盘预算，但不能据此认定已有资源故障。结果是用户可下载数据，不应在未定义保留合同前自动删除。
- 已闭合子项：已结束查询线程的句柄回收见[查询线程句柄](#查询线程句柄)。剩余问题仍为历史对象及结果磁盘保留，不能据线程句柄回收关闭本项。
- 最小下一步：测量重复短查询与大结果查询后的历史对象及磁盘增长，确认用户所需保留窗口，再讨论容量、清理和下载中读者保护。未运行真实控制台集群或压力实验，不变更结果保留流程。
