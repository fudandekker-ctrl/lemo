# 控制台实现与验证记录

> 历史快照：整理前的文档，保留原始基线、反例、临时范围与验证引用。本页保存已有浏览器、进程 PID 和回归结果，不代表新版本已复验。 本页不定义当前架构、当前能力或后续任务；当前入口见[文档导航](../../README.md)。


Web 是已部署 cspark 服务的客户端，只展示状态、浏览表、提交 SQL 和查看计算执行。它不启动、停止或替代 frontend、catalog、master、worker。页面不把网页 HTTP 进程作为集群角色。

## 连接已有服务

先按 [常驻 frontend](../guides/deployment/frontend.md) 和 [Catalog 服务](../guides/tables/catalog-query.md) 部署集群。这里的 catalog 使用 `cspark-metadata` 的 `CSPARK_METADATA 1` 接口，与 master 的 `--metadata` 来源保持一致。旧 SQLite `catalog-serve` 不是此浏览器接口。

```sh
python3 tools/console/server.py \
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

Web 退出只取消自己的在途 PG 请求、关闭自己的连接和 HTTP 服务，不停止集群进程。SQL 记录和下载文件保存在新建 `runs/console/resident-*`。Web 状态不是调度或事务权威。

master 最近保留最多 16 个已释放查询的内存观测快照，同时最多返回 16 个活跃查询，按 master 当前启动周期管理。计划与事件分别最多 32 KiB，Coordinator 耗时和统计分别最多 8 KiB，Worker Attempt 计时最多 32 KiB，可能截断。观测失败、历史淘汰或 master 重启后，Web 仍保留自己成功接收的 SQL 结果，但不能承诺旧执行详情始终可查。

`observe` 不续消费租约，不打开结果游标，不保留结果 Parquet 或任务输出，也不阻止正常 Release 和故障回收。Worker 计时不依赖详细 profiling 开关，使用节点单调时钟记录一次实际执行的总时长和各阶段时长；输入准备、节点内执行和输出发布之外的准备/校验开销也计入总时长，本地结果文件写入属于节点内执行。起止墙钟时间用于展示，不用跨机器墙钟差计算持续时间。重试的各 Attempt 分开计时。Worker 不可达或旧记录没有实测值时，明确标注 Master 观测（接收确认至终态观测，包含排队/通信）；旧记录也无观测计时则显示未采集。进行中耗时截至 master 最近一次采样，失联截止不代表 Worker 已停止。并发 Task 耗时不能相加解释成查询延迟；DuckDB 内存预算不等于进程 RSS 硬限制。

## 验证与独立示例集群

```sh
python3 scripts/check_module_boundaries.py
python3 -m py_compile tools/console/server.py tools/console/resident.py tools/console/diagnostics.py
node --check tools/console/web/app.js
.deps/iceberg-tools/bin/python scripts/test_console_resident.py \
  --metadata /absolute/cspark-metadata --binary build/cspark \
  --pg-deps .deps/pg-portal --pg-module build/cspark_pg.so
```

测试脚本显式部署独立 catalog、master、worker、frontend 后，再启动 Web 验证。它检查原生 PG 查询、同一 postmaster、任务/历史关联、外部 PG 查询可观测、Web 退出后集群仍存活，并最终清理自己的测试服务。测试数据初始化仅在独立 fixture 中使用历史私有编译入口；Web 路径从不使用它。旧测试脚本名 `test_console.py` / `test_console_catalog.py` 转发到此验证，不再启动旧控制台。

给测试脚本增加 `--preview` 可显式保留独立示例集群，终端打印预览地址；停止该脚本会清理它部署的服务。这是测试脚本的行为，不是 Web 的服务管理能力。验证为同机真实独立进程，不代表物理多机或生产容量验证。

## 本次验证记录（2026-10-23）

范围回归 `master_control|cluster_registry|console_resident|pg_resident_catalog|pg_resident|pg_gateway|consumption|plan_service|network_cluster` 9/9 通过，250.73 秒，见 `runs/console-resident-final.log` / `.xml`。补充只读 source 映射后，最终 `master_control|console_resident|consumption|plan_service` 4/4 通过，12.16 秒，见 `runs/console-sources-final.log` / `.xml`；控制台验收使用与 Catalog 完整表名不同的 master/SQL 别名，检查显式映射。

模块边界、Python 编译、JS 语法和 diff 空白检查通过。Playwright 覆盖最终预览的真实角色清单、目录表 Location、从表进入 SQL、实际 PG 查询及执行详情；390px 页面和内容宽度均为 390px。截图和浏览器记录见 `runs/console-ui/`。验证使用 macOS ARM64、本机独立进程与真实 PostgreSQL 17.4 Portal 引擎，未声明物理多机或移动设备验证。

### 本轮布局与计时验证（2026-10-23）

- 表布局读取与 metadata runtime 检查通过；真实 orders 表的 3000 条文件记录、布局组和文件 Location 与固定 metadata 版本一致。分桶解析另有协议样例覆盖，不代表新增分区表执行支持。
- 范围回归 9 项中 8 项首次通过；metadata_loop 首次因本地目录缺少 metadata_fault_worker 未能启动，补齐同版本测试程序后单项通过。另行运行的 Catalog metadata_runtime_test 通过。最终地址调整后的 console_resident 通过。
- 浏览器实际提交 SQL，确认 Task 显示 Worker 实测的开始、结束、各阶段与总耗时；角色表 frontend 显示实际 TCP 地址，且没有观测依据列；侧栏仅四个入口。390px 视口无页面横向溢出，浏览器错误与警告为零。
- Catalog 变更使用工作树源文件配合已有固定版本依赖构建，产物位于本工作树 build/catalog；命令记录在 runs/catalog-layout-build-commands.json。验证日志位于 runs/console-layout-final.log、runs/catalog-layout-environment-recheck.log、runs/catalog-layout-final.log 和 runs/console-address-final.log。

### 服务 PID

通用传输只读命令 18 要求空 payload，返回 `CSPARK_PROCESS 1 <pid> <transport-session>`，PID 在服务端取自 getpid。Worker 的 session 必须等于 master 成员清单中的 incarnation；失联或实例变化不沿用旧 PID。frontend 的 cspark_execution_stats 新增 postmaster_pid 字段，取自 PostgreSQL PostmasterPid，区别于每次探测连接的 backend_pid。旧服务未支持该接口或探测失败时仍明确显示未知，不能用 Web 本机进程猜测远端 PID。

PID 验证（2026-10-23）：console_diagnostics、console_resident、pg_resident、worker_local_plan、plan_service、task_protocol 共 6/6 通过，59.83 秒，见 runs/console-pid-final.log / .xml。独立真实服务验收逐一比较启动进程 PID 与 API PID，frontend 对比 postmaster.pid，并排除 Web 自身 PID；协议测试覆盖错误 PID、响应版本及 Worker incarnation 变化。浏览器确认五行角色均显示数字 PID。

角色列表按前端、元信息、计算节点分组；计算节点先列 master，再列 worker。同一角色按实例逐行展示，不用分组名称推断已实现高可用。

模块分组与轻量表浏览验证（2026-10-23）：Catalog metadata_runtime_test 通过；console_diagnostics / console_resident 共 2/2 通过（runs/console-rules-final.log / .xml）。验收临时移走 fixture 的全部 manifest Avro 文件，表描述及规则仍成功读取，随后恢复文件并验证真实 SQL。浏览器确认前端、元信息、计算节点三组与 master 在 worker 之前，表页不再显示文件统计或明细。
