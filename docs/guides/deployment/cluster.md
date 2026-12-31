# 常驻集群部署与管理

参数统一查阅[配置与参数参考](../../reference/configuration.md)。产品名称与协议统一为 Lemo，不提供旧产品名称兼容入口。参数作用域映射见配置参考。

默认 master 接收自有计划和固定来源，SQL 入口见[前端部署指南](frontend.md)。依赖、构建和首次部署见[项目 README](../../../README.md)，Worker 资源配置见[指南](worker.md)。

需要重复部署独立 Linux/Docker 集群时，使用[统一部署脚本](script.md)；版本打包、动态库检查、分发与验收在那里维护。

## 部署前准备

### 名称与兼容入口

产品名称为 Lemo。正式计算入口使用 `lemo master HOST:PORT ROOT ...`、
`lemo worker MASTER HOST:PORT ROOT ...`。默认访问入口为[独立 DuckDB Frontend](frontend.md#duckdb-frontend)。PG 管理入口使用
`lemo frontend pg init|start|bootstrap|stop|status|bind ...`，沿用原管理脚本的参数和生命周期。
独立元信息服务制品为 `lemo-metadata`，PG 模块为 `lemo_pg.so`。

使用 `python3 scripts/prepare_dev.py --with-metadata` 准备上述制品。同进程宿主使用 `lemo standalone`，准备方式见下节。
运行时环境变量仅使用 `LEMO_` 前缀；PG 配置使用 `lemo.*`，SQL 管理函数使用 `lemo_*`。
参数后缀的作用域映射见[配置参考](../../reference/configuration.md#迁移与兼容边界)。

PG 注册 `lemo_fdw`，绑定 `lemo_fdw_handler` / `lemo_fdw_validator`，默认 Foreign Server 为 `lemo`，
控制表使用 `lemo_control`。RPC 包名为 `lemo.wire`；表/文件标记、扩展 ABI、缓存回执及 nightly 字段统一使用 Lemo 标识。
旧产品名称的二进制、环境前缀、协议与存储标记不提供兼容入口；必须使用同版本匹配的所有角色、扩展和依赖制品。
旧 PG 数据目录及旧服务状态、业务存储不自动迁移，不可直接替换二进制后原地启动；应准备匹配的新部署及数据。
仓库中的部署配置使用新名称，现有远端路径与服务并未因此自动迁移，执行前须准备实际对应的资源。

下文以常驻 PG 前端为例。首次部署先完成[依赖与构建](../../../README.md#构建与演示)，使用同一套匹配的 metastore、master、Worker、PG 和扩展制品。PG 入口需要仓库固定且带 Portal 补丁的 PG，系统已有 PostgreSQL 不能直接视为兼容替代。

启动前确定以下内容：

- 每个进程独立的工作目录、监听端口和可达地址；示例路径相对仓库根目录，首次演示使用未占用的新目录，不覆盖已有部署。
- metastore 中的 namespace、通过标准建表和导入初始化的内表，以及 PG Foreign Table 映射；第一次建议使用[首次部署教程的演示数据](../getting-started.md#3-生成演示数据)。
- PG 用户、认证文件及 master 的 frontend 角色白名单，按[frontend 指南](frontend.md#一次部署常驻运行)配置。
- Worker 的槽位、线程、内存与 spill，以及输入/输出暂存磁盘空间；资源配置见[Worker 指南](worker.md)。

首次闭环使用单机回环地址，成功后再按实际网络规划部署地址。master、Worker 和 PG 各自保持常驻；以下命令分别在独立终端执行。

## 部署模式

默认 common 模式分别启动 `lemo-metadata` 与 `lemo master`，适合分开管理和多机部署。单机使用 standalone 时，Catalog 与 Master 共用一个进程，新建实例默认启动一个 Worker 和一个 DuckDB Frontend。两者共用表、权限和远端结果的存储合同。

### 单机启动

使用非 root 用户，在本机选一个尚不存在的路径。若启用 PG，需为 Unix socket 留出足够的路径长度。先按[远端结果存储](#远端结果存储)配置 HDFS 或 S3。每次启动都需要原来的仓库和访问环境。

```bash
python3 scripts/prepare_dev.py --standalone-host
# 仅首次创建实例时执行。需要 Web 时，在本行末尾加 --web-port 18765
build/standalone-host/lemo standalone init runs/solo
# 后续重启只执行这一行
build/standalone-host/lemo standalone start runs/solo
```

出现 `standalone=127.0.0.1:19090 duckdb-frontend=127.0.0.1:19094` 表示实例就绪。在另一终端运行以下命令，客户端从实例目录取得地址，不需要配置前端环境变量。

```bash
build/standalone-host/lemo standalone sql runs/solo -e 'SELECT 42 AS answer'
```

预期返回 `42`。也可用 `-f FILE` 读取一条 SQL。按[内表导入指南](../tables/internal.md#批量-parquet-初始化)向 `local.default` 导入 `orders` 后，可执行下面的查询。两种写法读取同一张表，无需 PG 绑定。

```bash
build/standalone-host/lemo standalone sql runs/solo -e 'SELECT COUNT(*) FROM orders'
build/standalone-host/lemo standalone sql runs/solo -e 'SELECT COUNT(*) FROM business.orders'
```

默认入口允许本机客户端以实例角色读取整个 `business` 映射。只在可信本机使用。SQL 范围见[能力矩阵](../../development/capabilities.md#duckdb-frontend)。使用普通 `lemo frontend` 客户端时，按[连接指南](frontend.md#duckdb-frontend)显式配置启动输出中的前端地址。

需要实验性 PG 兼容服务时，在初始化时加 `--with-pg`。指定 PG 端口或密码文件也会启用 PG。旧版 PG 实例按原布局启动，不自动改写目录或创建 DuckDB 前端。此时可用当前系统用户连接 `postgres` 数据库。

```bash
psql -h "$PWD/runs/solo/pg/tmp/socket" -p 55432 -d postgres -c 'SELECT 1'
```

通过 TCP 连接使用 `127.0.0.1:55432` 和 `pg/conf/pg-password` 中的初始密码。Web 默认关闭，开启时启动器使用的 `python3` 需满足[控制台依赖](console.md)，访问 `http://127.0.0.1:18765/`。新实例的 Web 通过 DuckDB Frontend 查询。单独指定 `--web-port` 不初始化 PG。各端口和密码文件的配置见[命令参考](../../reference/configuration.md#standalone-单机启动)。

| 实例下的目录 | 配置和职责 |
|---|---|
| `conf/standalone.json` | 新实例启用的前端和 Web 角色列表，启动时逐一检查配置 |
| `duckdb-frontend/` | `conf/duckdb-frontend.conf` 保存回环地址和受管 schema，`tmp/endpoint` 由前端在启动时发布 |
| `catalog/` | `conf/metadata.conf` 指定固定的 Catalog 端点。仅此角色持有顶层 `data/` |
| `master/` | `conf/master.conf` 指定监听端点、前端角色和 `business=local.default` 映射。自动合并默认在宿主内运行 |
| `worker/` | `conf/worker.conf` 默认 1 个槽、2 个执行线程、256 MiB 引擎内存预算。可停机调整 |
| `pg/` | 启用时创建。`conf/frontend.json` 和 `conf/pg-password`。`tmp/data/` 为可重建的 PGDATA |
| `web/` | 启用时创建。`conf/console.conf` 指向 PG 兼容前端，`tmp/` 保存会话 |

`logs/` 和 `tmp/` 按需创建，遵循[各角色清理规则](script.md#cluster-的本地目录与清理)。按 Ctrl+C 或向前台启动器发送 SIGTERM 统一停机。已启用的角色退出时启动器结束本次运行，按逆序停止其余角色。强杀启动器无法执行清理，重启前确认旧进程已停稳。禁止运行中删除目录、锁或单独重启 PG。

保留原实例路径、端点和全部 `conf/`，备份 `catalog/data/`。重启不自动补建丢失的 Catalog，不重发密码。同一实例只允许一个启动器管理。独立 Catalog 可在宿主停稳后打开同一 `catalog/`，不能并发接管。建表和导入见[受管表指南](../tables/internal.md#批量-parquet-初始化)，构建要求见[runner](../../testing/runner.md#standalone-同进程宿主准备)。

## 启动与查询

### 远端结果存储

启动 Catalog、Master、Worker 前设置相同的远端仓库。只支持 S3 或 HDFS，缺少仓库或仍设置旧模式变量时拒绝启动。standalone 只改变进程组合，也必须配置远端仓库。

在 Master 和所有 Worker 设置同一个 `LEMO_METADATA_WAREHOUSE_URI`。例如，`hdfs://warehouse/lemo` 自动使用同级的 `hdfs://warehouse/lemo-query-results`，`s3://bucket/team/tables` 使用 `s3://bucket/team/tables-query-results`。升级前为该目录授予读、写、删除权限，确认未与其他部署共用。通过 `LEMO_STORAGE_RESULT_ROOT_URI` 指定独立前缀可覆盖默认值，禁止与仓库相同或相互嵌套。Master 和 Worker 的结果根必须一致。

业务输入仍按固定来源读取。凭据、端点和清理要求见 [S3](../storage/s3.md) 与 [HDFS](../storage/hdfs.md)。

HDFS 原生结果模式由 DuckDB 在最终结果端口直接生成远端候选，Master 选中后建立结果租约；S3 与 WebHDFS 兼容模式先在本地封存，再上传选中输出。模式及可选构建见 [HDFS 指南](../storage/hdfs.md#select-临时结果直接写出)。远端写入确认后才完成结果保留。Worker 从远端校验并解码，Master 只转发有界批次及维护顺序。上传确认后即删除独立暂存文件，远端结果继续受原 8 GiB/4096 条上限约束，HDFS 原生候选与结果保留分别持有其额度；cluster 不代表计算机器零本地磁盘。Shuffle、broadcast、DuckDB spill 和各进程日志仍在本地。

结果前缀必须专用于本部署的临时查询结果，不能与业务表、其他服务或外部写入者共用。远端删除失败时保留额度重试，Close 不等待删除。S3 上传结果不确定且对象尚不可见时继续保留回收责任，不把一次 404 当作不会再发生写入的证明。

S3 查询结果通过固定 DuckDB/httpfs 文件接口写入，以条件 PUT 或分段完成保证不覆盖，删除仍使用条件 DELETE；单个结果分区保留 5 GiB 上限。自定义服务须实际验证条件删除能力后设置 `LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED=true`，不支持该语义的服务不能启用当前 cluster 结果路径。Worker 要求显式凭据对。WebHDFS 使用 `CREATE overwrite=false` 和精确非递归删除，只支持既有 simple WebHDFS；HDFS namespace 必须与结果根一致。

接入 Catalog 的 S3/HDFS 成功结果使用 `LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS` 配置保留时长，默认 28800000（8 小时），范围 100..604800000 毫秒。结果 Parquet 在远端。Catalog 保存恢复元数据。

换盘重启使用相同公布地址、相同存储前缀及新进程代；Worker 重新注册后可按原 Query ID 重新打开结果，从头读取，不承诺恢复原 PG 连接、旧游标位置或在途 SQL。到期清理在重启后继续；服务停机期间不运行清理，恢复服务后补做。读取受短期租约约束，活跃读者可在到期后排空，但不能再打开新读者。已归档文件继续占用原 8 GiB/4096 项 Worker 结果额度；Master 将归档与活跃查询分开登记。恢复、重新打开和过期清理都不占活跃查询名额，未到期的结果不会因新提交而提前淘汰。

元信息校验失败或结果前缀变化时保守拒绝恢复，不跳过记录后盲删文件。恢复期间未确认的候选阻止新的 HDFS 结果写入，直到已知文件删除；未知 CREATE 记录需要运维核对，不能用一次 404 或重启证明不会再产生写入。恢复不覆盖 Catalog 丢失、HA、Kerberos 或跨部署接管。

`master --query-result-retain-concurrency 1..4` 设置每查询结果保留/续租的在途窗口，默认 4；同一 Worker 实例始终最多 1 个。设为 1 可使用串行准入路径，输出顺序与租约/清理语义相同。它不调整计算槽、后台维护周期或上传超时，也不是跨查询的总流量限制。

`master --task-result-metadata-enabled on|off` 控制成功元信息的一次性交接，默认 on；设 off 使用原两步读取，Worker 缺少能力时也保留原路径。大响应有明确回退，不放宽消息、并发、超时或查询结果限制；见[交接合同](../../design/master.md#task-成功元信息一次性交接)。

各进程使用独立根目录；输入文件须存在，且来源与 frontend 映射匹配：

```sh
# 仅首次创建新 Catalog 时执行下一行，重启时跳过
./.deps/test-runner/metadata-build/lemo-metadata init runs/metastore
./.deps/test-runner/metadata-build/lemo-metadata 127.0.0.1:19093 runs/metastore
# 另一个终端：
./build/test-runner/lemo master 127.0.0.1:19090 runs/coordinator --master-metadata-endpoint 127.0.0.1:19093 --master-internal-table orders=local.default.orders --master-frontend-role "$USER"
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

需要调整进程内未被对端持有者固定的临时 gRPC channel 缓存时，按[参数参考](../../reference/configuration.md#masterrpc-与诊断环境设置)设置容量；淘汰及在途引用语义见[通信契约](../../reference/protocols/transport.md#客户端生命周期与超时)。

按 frontend 指南 init/start/bind 后使用 psql。AQE 默认开启；master 启动参数 `--query-aqe-enabled on|off` 只影响新查询策略，活跃查询按其已接纳配置和内存修订执行。

```sh
./build/test-runner/lemo cluster-members 127.0.0.1:19090
./build/test-runner/lemo cluster-status 127.0.0.1:19090 QUERY_ID
./build/test-runner/lemo cluster-cancel 127.0.0.1:19090 QUERY_ID
```

跨机器使用互相可达的真实地址和 `--master-advertise-host HOST`，并保证查询文件服务可达；回环地址不能跨机器使用。地址接口存在不代表物理多机已验证。

可信本地调用也可用 [Spark SQL CLI](frontend.md#spark-sql-本地-cli) 直连 master。PG 的初始化、绑定和停服步骤只适用于 PG 部署。

## 部署验收与停止顺序

1. 用 `cluster-members` 确认预期 Worker 在线，检查 slots、threads、memory_bytes 与计划配置一致。
2. 默认部署按[首次查询](../getting-started.md#6-执行-sql-并核对结果)核对双副本。PG 部署用 `python3 modules/frontend/postgres/runtime/pg_frontend.py status runs/frontend` 确认 PG 实例运行，再通过 psql 执行绑定表的聚合查询；与已知演示输入或独立预期结果核对，不能仅以没有报错作为正确性验收。
3. 保存制品版本、启动参数、目录、来源映射及查询结果。此闭环只确认本次部署和来源，其他存储、表写、故障恢复另按对应指南验收。

计划停服时先停止接入新业务请求，等待在途查询执行并消费完结果；需要中止的查询按[取消与恢复指南](../recovery.md)处理。DuckDB Frontend 逐实例发送 SIGTERM。PG 部署执行 `python3 modules/frontend/postgres/runtime/pg_frontend.py stop runs/frontend`，再向 master、Worker 发送 SIGINT/SIGTERM 并等待退出。PG stop 使用 fast shutdown；master/Worker 收到信号会处理在途执行后退出。不要通过删除工作目录代替停服。

开发阶段从同一份源码统一构建并重启 master、Worker 及相关客户端，不维护滚动升级或混部流程。旧任务不接续。未完成的 SELECT 与结果未知的表写入分别按[查询恢复指南](../recovery.md#按失败阶段处理)处理。Region 的格式与最低任务能力见[Region 协议](../../reference/protocols/task.md#原生多输出区域)。

计划重启前先保存排查所需的 Query ID 和诊断证据。Master 启动时会清理符合条件的旧临时 session 目录；失败摘要按[诊断留存规则](../recovery.md#失败诊断留存)保存在服务根目录的日志下。升级 PG 或扩展按[部署隔离](frontend.md#升级与部署隔离)使用匹配的新安装和部署目录。

## 启动后的检查与常见故障

完成 frontend 绑定后，先用 psql 执行部署指南中的聚合查询，再用 cluster-members 核对 Worker 的启动身份、成员状态和生效槽位。成功返回行才说明本次查询链路可用，不代表其他来源或故障恢复已经验证。

| 现象 | 首先检查 | 处理边界 |
|---|---|---|
| 无法连接 PG | frontend status、socket/port、认证及密码文件 | 按[frontend 部署](frontend.md#一次部署常驻运行)修正连接，不改用私有 PG 掩盖故障 |
| Worker 不在线或被拒绝 | members、Worker 启动日志、相互可达地址、Task/Remote/依赖版本 | 修正部署或升级匹配制品，不通过降低版本检查让未知节点进入 |
| 查询等待容量 | 用 `cluster-status` 查请求状态，用 `cluster-diagnostics` 查等待原因，用 `cluster-members` 查 slots/reserved/occupied | 区分排队、drain 与未知在途任务，不强行释放尚未确认终止的预留 |
| 来源/Schema 不匹配 | master 来源注册、Foreign Table 映射及缓存 PREPARE | 按固定 Schema 同步映射并重新准备，不静默改读 latest 或改写来源类型 |
| 查询成功但取结果失败 | 消费租约、Worker 原进程代、结果暂存预算和摘要 | 执行成功与消费失败分别报告；游标已返回行后不自动重跑，见[结果契约](../../reference/protocols/frontend-master.md#分区结果与结果游标) |
| 写入连接中断或提交未知 | 原操作 ID、不可变日志及提交回执 | 按[恢复指南](../recovery.md)核对，不换身份重写或删除文件 |

## 显式 NativeQuery 提交

调试保存的 NativeQuery 可用当前计划接口。ROLE 必须由 master 的 `--master-frontend-role` 授权；服务端仍核对固定来源和查询合同。直接提交 SQL 时按 [SQL 使用指南](../sql.md)选择前端。以下示例提交已编译的查询文件。

```sh
./build/test-runner/lemo cluster-submit 127.0.0.1:19090 --query-native-plan-file query.native --query-principal reader
# 将 accepted query_id= 后面的值设为 QUERY_ID
./build/test-runner/lemo cluster-status 127.0.0.1:19090 "$QUERY_ID"
```

每次提交都分配新请求 ID。首次回复丢失时不会自动重发。成功的状态查询会续消费租约。`accepted` 只表示接纳，先等状态变为 `succeeded`。若失败或断线，按[失败阶段](../recovery.md#按失败阶段处理)处理。

确认成功后，选择尚不存在的目标文件。以下示例只在取回成功后请求释放。

```sh
./build/test-runner/lemo cluster-result 127.0.0.1:19090 "$QUERY_ID" runs/result-001.parquet &&
  ./build/test-runner/lemo cluster-release 127.0.0.1:19090 "$QUERY_ID"
```

`cluster-result` 与 `cluster-sql` 只需连接 Master，通过同一结果游标流式写出单个 Parquet。目标文件必须不存在，目标目录需有足够临时空间并支持硬链接。失败不发布部分文件，不重新提交 SQL。S3/HDFS 归档可在保留期内按原查询 ID 再次导出。[封存空结果](../../reference/result-storage.md#sealed-empty-result)按 Schema 回执生成空 Parquet。

## 优化开关使用手册

优化参数配置在 `master`，作用于后续新编译的查询；Worker 不接受 SQL 编译参数。修改配置需要正常重启 master，并先处理在途查询。客户端通过 PostgreSQL 或 master 提交查询，计划说明通过 PostgreSQL `EXPLAIN` 获取。

- 固定扫描的[四项 Master 设置](../../reference/configuration.md#master-查询规划)独立控制行组和整文件策略。测试逐文件读取时，同时设置 `--query-source-row-group-splitting-enabled off` 和 `--query-source-small-file-packing-enabled off`。比较 Shuffle 时保持这两个设置和输入快照一致。
- `--query-state-aggregates-enabled on|off`：默认 `on`，对已准入的普通聚合选择 Partial／Final。`off` 对普通非 DISTINCT 聚合选择 Complete，直接消费完整原始分组输入：全局聚合必须单分区，分组聚合仍需满足键分布。DISTINCT、含 Expand 的聚合和仅键去重保留各自必要准备链；开关不扩展函数准入，也不关闭分布校验。见[聚合阶段](../../design/physical-plan.md)及[查询策略接线](../../reference/optimizer-framework.md#spark-规划的优化与执行交接)。
- 连续计算区域由 Stage 生成必经流程确定，不提供逐算子落盘开关。广播策略、已有分区利用与 Exchange 复用仍分别控制，见[执行区域](../../design/planning/compilation.md#窄依赖与-mapreduce-执行区域)。
- `--query-exchange-reuse-enabled on|off`：默认 `on`，独立控制当前查询内已有 Hash/Broadcast Exchange 的等价复用。原生 Spark source 规划使用同一开关。证明完整时共享代表输出并裁剪重复独占生产分支；关闭恢复独立执行，不关闭必要准备或校验。见[候选证明边界](../../reference/optimizer-framework.md#exchange-复用候选证明)。
- `--query-hash-partition-reuse-enabled on|off`：默认 `on`，当已有 Hash 分区满足消费者的完整键与桶域要求时，省略冗余 Shuffle。关闭时为计算或继承的多分区 Hash 属性恢复显式 Shuffle；已有直接 ShuffleExchange 边界和单分区输入保持合法，不重复叠加 Exchange。必要分布及排序校验继续生效；独立于自动广播。见[分区利用合同](../../reference/optimizer-framework.md#已有单键-hash-分区利用)。
- `--query-auto-broadcast-enabled on|off`：控制初始自动广播候选选择，默认 `on`；`--query-broadcast-threshold-bytes N` 默认 `10485760`（10MiB），负值关闭自动候选。Auto 命中合法小侧时生成实际广播 Join，Hash Join 无合格统计则保留 Hash。纯非等值 Inner/Cross 按 Spark 统计字节判断自动广播资格，并要求已知的非负输入行数不超过 `--query-non-equi-broadcast-max-rows N`（默认 10000，接受非负整数，0 只允许已知零行，即使上限为 18446744073709551615 也要求行数已知）。两侧均不合格时按分区配对。显式 `shuffle` / `broadcast-right` 优先，初始自动开关不影响 AQE。见[选择合同](../../reference/optimizer-framework.md#初始自动广播的选择合同)。
- `--query-optimizer-rule NAME=on|off` 可重复，同名以末次为准。例如 `--query-optimizer-rule filter-pushdown=off --query-optimizer-rule unused-columns=off`。下表列出[各层实际决策位置](../../reference/optimizer-framework.md#可选优化的独立开关)。开启只允许候选参与，仍受适用条件和统计约束。

  | 名称 | 默认 | 关闭效果 |
  |---|---|---|
  | `filter-pushdown` | on | 排除 Catalyst `PushDownPredicates`，不禁止所有扫描过滤 |
  | `unused-columns` | on | 排除 Catalyst `ColumnPruning`，保留必要输出绑定 |
  | `join-order` | on | 排除 `ReorderJoin` 与 `CostBasedJoinReorder`，不强制物理构建侧或开启 CBO |
  | `merge-count-branches` | on | 保留独立的无分组 COUNT 分支，见[合并条件](../../reference/spark-plan.md#merge-count-branches) |
  | `merge-cte-aggregates` | on | 保留独立的 CTE 分组聚合分支，见[合并条件](../../reference/spark-plan.md#merge-cte-aggregates) |
  | `window-group-limit` | on | 排除 `InferWindowGroupLimit`，保留完整 Window 求值 |
  | `distributed-topn` | on | Spark Planner 跳过 `TakeOrderedAndProjectExec`，走排序及分页路径 |
  | `runtime-filter` | on | 关闭合格跨阶段扫描的广播键域行过滤，动态分区裁剪与 Catalyst Bloom 过滤独立 |

  见[控制范围 O12](../../reference/query-parameters.md#logical)和[可选扫描准备合同](../../design/distributed-execution.md#可选扫描准备与-runtime-filter)。从启动脚本中删除[已退役的 O04–O09](../../reference/query-parameters.md#logical)。分组展开、子查询完整性和基数检查始终执行。未知名称或非法值拒绝。
- <a id="cbo-controls"></a>Master 默认开启计划统计估算（`--query-cbo-enabled on`），可读取[受管 BIGINT 连接键的已有统计](../../reference/optimizer-statistics.md#cbo-join-key-counts)。缓存未命中时沿用原估算，不触发 NDV 采集。
  成本重排默认开启（`--query-cbo-join-reorder-enabled on`）。要保留升级前的估算和连接顺序策略，指定 `--query-cbo-join-reorder-enabled off`。关闭 CBO（`--query-cbo-enabled off`）也会阻止成本搜索。`--query-optimizer-rule join-order=off` 同时排除普通和成本重排，仍可使用统计估算。
  开启查询跟踪（例如 Master 进程设置 `LEMO_QUERY_TRACE_ENABLED=1`）后，先按 `trace_parent` 找到 `cbo_policy` 的两个开关、`join_order` 和输入数上限，再看同一请求的 [`cbo_join_reorder` 事件](../../reference/query-parameters.md#optimizer-controls)。一个查询可能有多个重排区域。搜索完成后，`dp_search=performed` 表示采用搜索结果，`unestimated_branch` 和 `wide_unestimated_branch` 分别表示因限制缺少键依据的连接后未选出新顺序，或因过早携带宽列而保留原计划。`join_order_changed=1` 表示该区域实际采用的连接顺序或树形有变化。
- `--query-join-strategy auto|shuffle|broadcast-right` 指定初始 Join 策略请求。显式策略优先于自动选择和 Join hint：`shuffle` 使用合格 SHJ／SMJ，非等值 InnerLike 使用分区配对；`broadcast-right` 固定右侧构建并跳过自动字节及行数门槛。无合法实现的组合明确拒绝。查询统一经过 C++ Spark 规划与能力校验；策略适用条件及历史证据边界见[Join 策略工作项](../../work-items/native-join-strategies.md)。
- <a id="aqe-rule-documentation-drift"></a>`--query-aqe-enabled on|off` 控制运行时 AQE，默认开启；`--query-aqe-rule coalesce=off`、`--query-aqe-rule broadcast=off`、`--query-aqe-rule skew=off` 分别关闭合并、动态广播、热点拆分，三者默认开启。规则只接受 `coalesce`、`broadcast`、`skew`，值只接受 `on|off`；`avoid-sparse-broadcast` 等其他名称拒绝。
- Master 固定使用 C++ Spark 规划。超出当前支持范围的查询会返回明确错误。读写入口及迁移范围见[总体架构](../../design/README.md)。
- 执行侧 AQE 包含兼容读取组 coalesce，以及有冻结物理/原生证明的 Join 动态广播和热点拆分；显式 Shuffle 仅禁止动态广播。总开关关闭保持合法初始任务域，单条规则关闭仍允许其他规则独立选择。边界见[物理读取修订](../../design/planning/adaptive.md#单输入-shuffle-coalesce-的物理读取修订)。



旧关系优化器及其 `--optimizer-rule`、`--projection-normalization` 参数已移入或退出测试夹具，不属于生产配置。历史 MapJoin/CBO 基准不能证明原生路径具备相同策略或性能。

比较配置时保持数据、制品、并行度及其余参数一致，记录结果、实际 Stage/Exchange 和耗时；Stage 减少本身不能证明提速。

## FIFO 与执行诊断

任务优先级与具体 Worker 放置是两个层次；当前优先选择已预留槽位占用比例较低的兼容节点，同负载时偏移轮转；发送额度暂时不足时有50ms均衡等待，精确规则及 Busy/未知派发行为见[Task 分配设计](../../design/master.md#task-placement)。

master 按查询接纳优先级、查询内 Stage ID 排序已就绪 TaskSet，再让各 TaskSet 的 pending 队列消费共享资源 offers。顺序不再按单个 Task 的全局就绪登记时间确定。同一注册表一轮共享容量快照，预留时仍原子核对当前成员资格和容量；资源变化可以使快照过期，但不能超额预留。仅排队或编译中的前序查询不占槽，不抢占在途任务；无可用资源的 TaskSet 允许后续使用剩余容量。查询状态锁忙时跳过该查询，避免其准备工作阻塞其他查询，此时不保证严格先后。普通重试保留查询优先级；输入失效使原 TaskSet 退役，DAG 在原查询内提交新的缺失任务子集，未知终止仍保留预留。

```sh
./build/test-runner/lemo cluster-diagnostics 127.0.0.1:19090
./build/test-runner/lemo cluster-release 127.0.0.1:19090 "$QUERY_ID"
```

`diagnostics` 返回 FIFO 接纳序号、TaskSet pending 总数、累计派发数和等待状态（`no_ready_tasks` / `waiting_capacity`），随后列出 Worker 容量、活动/预留 Attempt、待确认关闭的查询及查询终态。各部分分别加锁取快照，不承诺跨模块原子快照。服务的 `scheduling.log` 记录有序的全局槽位授予事件及 任务自进入 pending 至预留成功的 `wait_ns`（包含容量等待，不是单次裁决耗时）；它表示预留成功，不保证 Worker 已接收。日志失败在诊断中标注 `diagnostic_failed=1`，不会撤销已经成功的资源预留。

等待标签仅由最近上报的 TaskSet pending 总数决定，不能单独定位阻塞原因：

| 标签 | 当前含义 | 排查边界 |
|---|---|---|
| `waiting_capacity` | pending 总数大于0 | 不证明 Worker 槽位不足；本地发送额度等条件也可能阻止推进 |
| `no_ready_tasks` | pending 总数为0 | 不证明查询无剩余工作；尚未准备及准备中的任务不计入该总数 |

遇到持续等待时，结合多次诊断中的 Worker slots/reserved/occupied、查询状态及同一 Attempt 的事件核对进展。`scheduling.log` 中已有预留事件也不能证明发送或执行已经完成；没有新预留事件不能直接归因为 Worker 容量不足。准备/发送状态另看下方按需快照；现有快照不足以判定时保留原因未明，不仅凭等待标签决定扩容。尚未闭合的归因与测量边界见[调度等待诊断](../../design/master.md#scheduling-wait-diagnostics)。

### 按需派发快照

`cluster-diagnostics` 在原诊断段之外追加 `LEMO_DISPATCH 1`。只在收到请求时读取队列和额度，不增加后台轮询或逐任务日志。放置路径仅在已有候选遍历中累计本次门槛观测，每个TaskSet最多保留一份失败放置摘要；诊断本身不遍历Worker或调用预留/资格/发送回调。诊断读取对查询句柄注册表、共享调度状态和额度锁均使用非等待尝试；繁忙时分别显示 `unavailable=scheduler_busy`、`unavailable=query_busy` 或 `budget_unavailable=budget_busy`（全局行使用 `unavailable=budget_busy`），不能把未取得的计数解释成零。`query_busy` 表示该查询的状态快照未取得共享调度状态锁，也可能由其他查询的状态事务或调度轮次占锁导致，不能据此判定该查询自身有慢操作。

| 字段 | 含义与边界 |
|---|---|
| `unprepared` | 活跃 TaskSet 尚未提交独立准备的任务数 |
| `preparing` | 已提交且尚未消费完成的独立准备工作数，包括正在排空的退役 TaskSet；不等于正在占用 CPU 的线程数 |
| `ready` | 活跃独立准备管线中已准备、尚未预留的任务数；不能单独证明 Worker 容量不足 |
| `prepared` / `prepared_bytes` | 额度账本持有的准备/就绪任务数及计费字节；与上面队列统计不构成互斥分类 |
| `sends` / `send_bytes` | 额度账本持有的发送数及计费字节，不是 Worker 正在执行的任务数 |
| `*_limit` | 相应全局或查询额度上限；全局行另展示单 Worker 发送上限，不遍历所有 Worker 统计其占用 |

全局行与各查询行的额度分别读取；队列和额度也分别取样，不承诺跨锁原子快照。诊断最多检查256个调度器查询条目、每查询1024个TaskSet，`sampled_entries` / `sampled_tasksets` 表示采样量，`truncated=1` 表示后续条目未计入；已过期弱引用不产生查询行，`query_entries` 不是存活查询数。截断或繁忙时不外推完整总量。准备/发送接近上限可辅助解释等待，不能据此断言唯一原因、实际 CPU/内存压力或应当扩容。

查询行追加 `dag_handoff`（DAG 正在交接、该查询暂停推进）、`stopped`（已停止/失败/退出派发）、`wait_samples` 和 `waits_truncated`。每查询最多16条 `wait` 明细，来自已采样活跃TaskSet的首个待准备任务和一个就绪任务；若有仍匹配同一准备对象的失败放置样本，优先展示该任务。停止的查询不再输出等待明细。未采样任务不能由这些行推断原因。

- `wait "query" stage=… round=… task=… phase=prepare|send charge_bytes=…` 标识逻辑任务与Stage轮次；不是已分配Attempt或全查询的唯一阻塞原因。`global_count_blocked` / `query_count_blocked` 和 `global_bytes_blocked` / `query_bytes_blocked` 按同一查询额度快照及该任务的计费字节分别核对全局/查询的准备或发送门槛。字节尚未计算时显示 `quota_unavailable=charge_unknown`，锁忙时显示 `quota_unavailable=budget_busy`；缺失不等于没有阻塞。发送明细的额度字段不含单Worker额度。
- `placement=last_attempt age_ms=…` 是该任务最近一次真实失败放置中执行到的检查，不是当前资源快照。`workers` 是该轮候选数，`available` 是成员/调度允许使用的候选数，`free` 是其中尚有槽位的候选数。`capability_rejections` 包含实际资格谓词拒绝（协议/传输能力及Busy重选目标约束），`sender_rejections` 表示发送就绪谓词拒绝（含单Worker发送额度），`reservation_rejections` 表示权威预留拒绝，`balance_wait=1` 表示没有进入更高负载组；同一轮可以有多类拒绝。只统计访问到的候选，满载或不可用候选未做能力检查，不能把零次拒绝当作全体兼容。成功派发、更换准备对象或退役后不沿用该样本；没有可用观测或自定义放置没有经过内置检查时显示 `placement=unobserved`。
- `offers "query" evidence=last_offer age_ms=… workers=… available=… free=…` 保留该查询最近一次实际资源offer轮次的候选门槛，包括没有空槽、未进入逐任务放置的情况。`available=0` 和 `available>0 free=0` 分别说明该轮没有可用候选、可用候选没有余槽；不证明能力匹配、当前仍满载或死锁。该行与 `wait` 中的放置观测有各自年龄，不能拼成一个原子决定。

当前额度条件、历史offer及历史放置分别表达。所有阻塞字段为0也不保证立即派发，仍可能等待DAG交接、准备/发送工作池、调度轮次、Busy冷却或状态变化。需要结合多次采样和Attempt事件判断；不据单条诊断更改并发、扩容或释放未知占用。

Stage 状态与轮次由 master 内存维护，当前不生成 `stages.log` 或 `stage-rounds/` 恢复标记。查询目录 `events.log` 记录 Attempt 事件，并以 `round=N` 关联执行轮次；诊断文件不授权 master 重启后接管查询。有效数据统计只使用验收并选中的完整输出，不累加历史失败或重复 Attempt。

消费完成后先关闭游标，再用 `cluster-release` 释放请求。[QueryService](../../../modules/query/runtime/master/src/query/query_service.cpp) 要求查询已进入终态、执行对象已清理且游标已关闭。登记锁繁忙或清理队列已满时，可按原请求 ID 重试。客户端超时不会撤销已经开始的清理。

- 普通请求释放后移除登记。再次释放可能返回 `unknown query (released or expired)`。历史诊断不保留可供重放的释放回执。
- 已提交且未到期的远端归档仅解除当前消费关系，文件继续保留，见[归档重开条件](../../reference/result-storage.md#期限与恢复交接)。

## 成员与资源

Worker 的 32 位十六进制稳定身份由 Catalog 按固定公布地址保存；每次进程启动的新 incarnation 标识本次执行进程。注册记录另含 registration，租约过期重入及重启均更换，正常注册重发不更换。活跃身份不能被另一地址覆盖；换地址重启需等待旧租约过期。根目录独占锁防止同目录两个 Worker 同时运行。换地址会产生新的稳定身份。

`worker` 默认每10000ms主动上报心跳，正常间隔随机分散在目标的80%–120%；`--worker-heartbeat-interval-ms MS` 可设50..60000ms，注册后还会按 master 返回的租约将目标间隔限制在租约的1/4以内。`master` 默认60000ms未完成有效心跳即标记lost，`--master-worker-lease-ms MS` 可设500..3600000ms。首次注册反向核验Worker，之后新心跳直接携带本地inventory，不逐次反向读取。inventory 核对稳定 ID、incarnation、DuckDB v2.0.0、Task/Remote 能力、Hash 语义及当前生效资源版本/预算。成员接纳与具体任务派发分别校验能力；版本范围见[集群协议](../../reference/protocols/cluster.md)，计算和封套的最低能力见[Task 协议](../../reference/protocols/task.md)。Worker 使用 `LEMO_WORKER_ENGINE_THREADS` / `LEMO_WORKER_ENGINE_MEMORY_BYTES` 设置；默认两个槽位共享一个常驻实例，仅支持 shared 模式；资源配置及在线调整详见[单机 Worker](worker.md)；资源预留是槽位准入，不是操作系统内存硬限制。

大规模启动与网络恢复时，Worker 初次注册随机分散在最多2秒的窗口；通信失败按随机指数退避重试，最大退避30秒，成功后复位。单次丢确认不清空注册关系，只有master明确返回重新注册才更换本地关系；租约届满仍按正常旧代次围栏处理。Task状态通知有独立的有界随机退避，不因失败重提Task。成员协议、过期与清理界限见[集群协议](../../reference/protocols/cluster.md#大规模成员生命周期)。

按1万以上Worker准备部署时，master入口的32768连接上限包含空闲长连接、查询客户端和其他RPC。应按实际连接数与其他文件预留配置服务进程的文件描述符软/硬上限，例如至少65536，并核对操作系统listen backlog限制；服务管理器或容器的限制也需一致。普通Worker/其他服务仍使用小型默认连接预算。代码边界和12000逻辑成员测试不代表已完成同等机器/进程数的物理集群容量验收，相关源码取舍见[组群机制对照](../../work-items/large-cluster-membership.md)。

members 每行字段为 ID、incarnation、registration、endpoint、state、slots、threads、memory_bytes、reserved、occupied。occupied 是实际活动和预留 Attempt key 的并集；实际活动包含正在取消但尚未退出的执行器，因此瞬时值可以高于槽位，期间停止新预留。每个任务原子预留后才能提交，多个查询共享同一成员表。

```sh
./build/test-runner/lemo cluster-drain 127.0.0.1:19090 WORKER_ID
./build/test-runner/lemo cluster-resume 127.0.0.1:19090 WORKER_ID
```

draining 节点不接新任务，已接任务可以完成；resume 恢复接任务。排空意图跨节点失联和重入保留，Coordinator 重启后不保留。失联及网络超时不证明旧进程停止：未确认结束的预留保守保留到查询关闭确认或该注册代失效，不会立刻给另一查询复用。新一代 inventory 中的旧活动任务继续占槽。新上报心跳路径将未完成的 query close 交给有界后台核对，只有确认关闭后才回收对应资源；旧心跳接口保留同步核对。

Worker 初次加入或收到master明确的重新注册要求时清空本地 admission token，注册成功后安装返回的 token；短暂通信失败和丢确认保留原关系重试。迟到 submit 若 token 过期被拒绝；尚待注册则返回 busy。已运行任务不因换 token 自动消失；Coordinator 只能在同一注册代租约有效时选中结果。任务依然保存 Attempt reservation、请求、选择日志、查询终态和物化统计，沿用原重试/lineage 修复路径。

## 服务边界与关闭

常驻 Master 使用一个全局 TaskScheduler 控制线程。活跃查询总上限为 8192，其中最多 4096 个执行上下文、4096 个 FIFO 排队项。前台查询和内部维护共用这些名额。每个上下文按需创建一个线程，承担规划、DAG 事件消费和最终交付。实际并发受系统线程、内存和 Worker 资源限制。排队已满或活跃总量已满时拒绝新请求。成功、失败和取消进入终态后退出活跃登记。`LEMO_QUERIES` 仍统计全部可查询记录，包含保留中的结果，不能直接用来判断接纳余量。

通信池为 8 线程、结果池为 4 线程，各最多 256 个待执行工作；饱和时调度等待，不增加 Worker 槽位。采用上述 TaskSet FIFO；没有公平调度、多租户配额或动态资源分配保证。显式 release 可断开归档消费者，归档保留期独立计算。无 Worker 时已接查询可以等待加入，配置正值 admission timeout 时受该期限约束，0 时不设固定容量等待期限。参数错误和不支持的 SQL 在编译阶段转 failed，不回退其他绑定器。

[实例根](script.md#cluster-的本地目录与清理)由进程锁独占，每次启动在 `tmp/session-*` 创建新的临时命名空间。请为各进程配置独占的工作根，`tmp` 须为实体目录。成员表、request ID、状态索引只在内存；重启后 Worker 会自动重新注册，但旧查询不会自动接管，旧 request ID 不具备跨进程幂等保证。正常执行不自动保存本地计划文件。已归档的 HDFS 和 S3 结果按本页的保留条件重新打开，原 Query 的执行状态仍随原进程退出。SIGINT/SIGTERM 会取消在执行查询、加入查询线程后退出。

SQL 支持范围见[能力矩阵](../../development/capabilities.md)；受限 AQE 已接入，独立 Shuffle Service、HA 和容量仍需独立工作与验证。


## 输入、结果预算与恢复

输入下载准入、广播 payload、结果保留和本地结果暂存分别计量，不与 DuckDB 内存预算混为一谈。完整分区需能容纳在相应预算内；删除失败或在途发送未排空时不能提前归还容量。字段、默认预算和能力协商见[集群协议参考](../../reference/protocols/cluster.md)。

服务重启不会自动接管所有旧查询；未完成查询的重新提交及原生表提交边界见[查询失败指南](../recovery.md)。查询执行终态、消费失效和资源释放分别处理。

### 本地来源元信息统计

来源统计只读取文件页脚/已有元信息；缺失指标保持未知，不提供额外扫描数据补齐统计的开关。来源统计供当前原生规划使用，AQE 读取有效输出的实际规模。详情见[来源元信息与固定文件约定](../../reference/scan-planning.md#来源元信息统计)。

<a id="optimizer-rule-controls"></a>
### 编译与 AQE 配置

当前生产开关统一见[优化开关使用手册](#优化开关使用手册)。旧关系优化器的成本选择和 Join 顺序搜索开关只保留在测试夹具中。

### Worker 从共享仓库读取业务表

业务表由 metastore 管理。先通过[标准创建与导入](../tables/internal.md#批量-parquet-初始化)初始化内表，Master 只配置表或 namespace 定位。Worker 从共享 HDFS 或受限 S3 仓库直接读取表拥有的文件。原始导入清单只属于该次导入作业。

调试固定计划也可使用 `cluster-submit ENDPOINT --query-native-plan-file FILE --query-principal ROLE`，或 `cluster-sql ENDPOINT NEW_JOB --query-native-plan-file FILE --query-principal ROLE`。它们使用已有 SubmitPlan 协议；ROLE 须由 coordinator 的 `--master-frontend-role` 授权，固定来源与计划仍由服务端校验。命令不再接受 SQL 字符串或兼容编译开关。

HDFS/S3 原始文件通过同一标准导入作业初始化内表，不注册给 Master。来源固定读取和格式解析见[扫描参考](../../reference/scan-planning.md#精确远端-parquet-文件注册)。构建、Worker 状态、Shuffle、spill 和测试数据仍使用专属目录。

`--task-broadcast-metadata-reuse-enabled on|off` 默认 `on`，依赖定义复用及注册节点的独立元信息能力；关闭时仍可复用计算定义，输入描述保持完整。Worker 缓存额度与回退见 [Broadcast 元信息](../../reference/protocols/task.md#broadcast-公共输入元信息复用)。

`--task-definition-reuse-enabled on|off` 默认 `on`，仅对注册快照声明定义引用能力的 Worker 使用。关闭或缓存不可用仍完整提交，保留原 Task 并发、FIFO 和能力校验；协议及额度见 [Task 定义复用](../../reference/protocols/task.md#worker-公共计算定义复用)及 [Worker 缓存](../../design/worker.md#worker-definition-cache)。

### 固定 Task 期限的显式关闭

`master --task-execution-timeout-ms 0 --task-admission-timeout-ms 0` 分别关闭 Task 运行和容量等待的固定期限；正值仍为 1..3600000 ms。RPC、心跳失联、Shuffle 进度检测保持；取消后的核对仍有界，详见 [Master 调度合同](../../design/master.md#task-placement)。SQL 的 `statement_timeout` 与客户端等待独立配置，不能仅关闭一层就宣称查询不限时。默认值不变，不自动修改已有常驻进程；启动参数变更需受控重启生效。
