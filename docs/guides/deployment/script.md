# 独立集群部署脚本

参数统一查阅[配置与参数参考](../../reference/configuration.md)。仅接受规范名称；旧 CLI、环境和实例字段须按迁移表更新，PG 同样不接受旧名称。

[deploy_cluster.py](../../../modules/application/deployment/deploy_cluster.py) 为已准备的 Linux/Docker 环境提供统一入口：构建运行制品、打包依赖闭包、检查节点、分发版本、启动及验证。使用 Python 标准库与系统 SSH，不安装 Python 测试依赖，不生成或复制查询数据。

## 准备与范围

- 操作端使用 Python 3.9+、SSH 密钥或 agent；脚本使用 BatchMode，不读取密码，也不在配置中保存凭据。
- 构建和打包在 Linux 构建环境中执行；固定 DuckDB 和 PG Portal 安装必须已存在且通过仓库来源核验。没有合格安装时先按既有部署指南准备，脚本不会修改这些安装。
- 节点需要 Python 3.9+、Docker，以及预先安装的运行镜像。镜像提供 Python、`ldd`、glibc 和配置的非 root 用户；镜像使用本机 `sha256:...` ID 固定。不会拉取镜像或修改宿主机包。
- 新模板在两个节点上各运行一个独立 DuckDB Frontend，关闭 PG 和 Web。启用 Web 时只需配置 `console_port`，控制节点镜像须预装控制台使用的 Python `grpcio` 和 `protobuf`（仓库测试使用 1.76.0 和 6.33.0）；`runtime` 在目标镜像中验证模块与包中的生成代码能一起加载。
- 镜像必须与 Linux 制品架构和运行库兼容。PG 安装、模块、lemo、非 glibc 动态库均进入版本包，包括 `libpq`、DuckDB 及其传递依赖。目标镜像中的加载检查负责发现 glibc/加载器不兼容；不承诺任意 Linux 发行版通用。
- 默认使用 common：metastore 与 Master 独立进程，Master 只持有 `managed_namespaces` 的目录定位。新集群可以没有业务表；建表与写入走标准内表入口，不把数据文件注册给 Master。
- 部署器要求所有拓扑配置共享 HDFS 仓库，包括单节点和外置元信息服务。模板选用 WebHDFS。改用默认的 libhdfspp 前，请确认制品包含对应 SDK，见[HDFS 指南](../storage/hdfs.md)。

**前端信任边界**。只在受信任的内网部署。DuckDB Frontend 使用明文 gRPC，地址池共享服务角色，能读取指定 schema 下的全部受管表。请在部署前限制所选节点前端端口的入站访问。`pg_client_networks` 只约束 PG。已有 version 2 配置没有 `duckdb_frontend` 时继续使用原 PG 入口，不新增监听端口。

配置模板：[cluster.json](../../../examples/deployment/cluster.json)。复制到自己的操作目录，替换示例 IP、镜像 ID、CPU、UID、端口和目录。模板全零镜像 ID 仅是占位；不对应真实镜像。`uid` 在镜像中必须解析为 `pg_user`。每套部署使用新的 `name` 和独立的 `root`，不要填写已有测试的名称或目录。

## 每次部署的信息放在哪里

脚本和仓库模板只维护通用流程与字段示例；真实环境信息保存在操作端单独的 JSON 文件中，通过 `--config` 指定。不要直接把模板改成某次测试的真实配置再提交，也不要将真实配置写进脚本或复制到本指南。

| 信息 | 配置字段或命令参数 | 填写要求 |
|---|---|---|
| 本次部署标识与位置 | `name`、`root` | 新部署使用唯一名称和独立绝对目录，根目录下至少三级，不含 `..`，避开运行中的测试目录 |
| 节点与控制节点 | `nodes[].host`、`control` | 填写本次目标地址，control 必须属于 nodes |
| SSH 登录用户 | `nodes[].ssh_user` | 只是用户名；密钥和 agent 由 SSH 配置管理 |
| 运行镜像 | `nodes[].image` | 各节点已安装镜像的完整 `sha256:...` ID，不能使用会变的 tag |
| 服务端口 | `master_port`、`worker_port`、`duckdb_frontend.port`、`pg_port`、`catalog_port` | 使用不同的空闲端口。内置元信息服务默认使用控制节点内网地址和端口 19092 |
| 前端地址池 | `duckdb_frontend.replicas[]` | 1 到 16 个副本。每项填写 `host`、`cpus`、`container_memory_bytes`。host 必须是 nodes 中的不同节点。每个副本单独使用一个容器，绑定本机地址和统一端口。请预留相应资源。多机容错至少需要两台 |
| 受管表 | `duckdb_frontend.managed_schema` | 指定一个已在 `managed_namespaces` 映射的名称。示例为 `business`，可用 `orders` 或 `business.orders` 访问 `local.default.orders` |
| PG 兼容服务 | `pg_port` | 新模板填 `null`，此时必须有 DuckDB 地址池。需要 PG 时填写端口，例如 55589。是否启动 PG 不改变基础包的依赖要求 |
| PG 客户端网络 | `pg_client_networks` | 默认允许同子网客户端。跨子网时填写客户端 CIDR 列表，控制节点本机始终允许 |
| 控制台 | `console_port` | 新模板填 `null`。开启时填端口，例如 18765，仅在控制节点回环地址监听，通过 SSH 转发访问。为兼容旧配置，省略此字段仍使用 18765 |
| 外置元信息服务 | `catalog_endpoint` | 指定后不启动本地 `lemo-metadata`，`catalog_port` 不生效。外部服务由部署方维护，Master 和 Web 连接该地址 |
| 进程身份 | `uid`、`pg_user` | UID 必须对应镜像中的非 root 用户。沿用 `pg_user` 作为进程用户名和 Master 接受的前端角色，即使关闭 PG 也要填写 |
| Worker 资源 | 每个 `nodes[]` 的 `cpus`、`threads`、`slots`、`memory_bytes`、`container_memory_bytes` | 控制节点也运行 Worker。CPU 集使用目标主机编号，槽位为 1..64，容器内存上限须大于引擎内存预算，均以字节填写 |
| 控制节点资源 | `control_cpus`、`control_memory_bytes` | Master 与启用的 PG 共用 control 容器。启用的 catalog 和 console 容器也各自使用同一 CPU 集和同样的内存上限。按容器分别计算，CPU 绑定不保证独占 |
| 目录定位 | `managed_namespaces` | 前端 schema → Catalog.namespace。schema 及 Catalog/namespace 使用小写普通标识符，不重复映射同一 namespace |
| 共享仓库 | `storage_environment` | 填写 `LEMO_METADATA_WAREHOUSE_URI`、匹配的 HDFS authority、用户和读取端点。结果自动写入[独立的同级目录](cluster.md#远端结果存储)，清理需要 WebHDFS 端点。可设置同一 authority 的 `LEMO_STORAGE_RESULT_ROOT_URI` 和 `LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND`（native 或 webhdfs）。仅指定 WebHDFS 读取且未提供 RPC 端点时，部署器默认用 WebHDFS 写结果。不接受 S3 或凭据 |
| 构建位置与固定安装 | `--source`、`--build`、`--pg-deps`、`--duckdb-root` | 在本次 Linux 构建环境中指定；只读复用合格安装，不指向其他活动 checkout 的构建目录 |
| 制品位置 | `pack --output`、部署时 `--bundle` | 保留本次版本包及打印的 SHA256；输出使用新文件名 |

例如，在自己的操作目录创建配置副本（目录应已存在）：

```sh
cp examples/deployment/cluster.json /ops/my-cluster.json
# 编辑 /ops/my-cluster.json，替换全部示例值后查看计划
python3 modules/application/deployment/deploy_cluster.py plan --config /ops/my-cluster.json
```

本指南中的 `/ops`、`/work`、`/deps`、`/artifacts`、IP 和数据路径均为示例，不是默认部署位置。`plan` 只检查本地配置并打印配置摘要、端点和操作顺序，不连接节点，也不检查制品。后续命令使用同一配置。部署根的 `deployment.json` 记录整份配置，修改字段后不能继续按原部署操作。

凭据不放进 JSON、脚本、命令示例或版本库。SSH 私钥留在 SSH 管理的位置；脚本不支持交互式密码登录。只在启用 PG 时由部署器生成 PG 初始化密码，通过容器标准输入传给初始化进程，仅写入前端实例的 `conf/pg-password`。

每次实际部署后，在该环境自己的操作记录中保留：使用的配置副本、源码提交、版本包 SHA256、镜像 ID、部署时间以及预检/验收结果。尚未执行的步骤标为待执行，不能把模板或本地检查结果当作真实部署成功记录。记录中不包含密码或私钥。

部署描述采用 `version: 2`，目录定位例如：

```json
{
  "managed_namespaces": {"business": "local.default"}
}
```

旧版 `tables` 文件清单已退役。已有数据须先经 metastore 的标准内表初始化或来源接入登记。部署器不复制数据或推断 Schema。

`bind` 仅在控制节点执行。它补齐缺失的 namespace。DuckDB 使用 Master 上的目录映射，无需注册 PG 对象。仅在启用 PG 时补齐 PG schema，列出 metastore 中的表，再用 `to_regclass` 检查 PG 里的限定名称。只为不存在的对象生成映射。**同名对象会被跳过**，已有绑定的来源和列定义不会自动核对或刷新。

## 操作顺序

以下路径均应替换为自己的路径。先在 Linux 的独立源码目录执行：

```sh
python3 modules/application/deployment/deploy_cluster.py prepare \
  --source /work/lemo --build /work/lemo/build/test-runner \
  --pg-deps /deps/pg-portal --duckdb-root /deps/duckdb --build-jobs 6

python3 modules/application/deployment/deploy_cluster.py pack \
  --source /work/lemo --build /work/lemo/build/test-runner \
  --pg-deps /deps/pg-portal --duckdb-root /deps/duckdb \
  --output /artifacts/lemo-release.tar.gz
```

[部署准备入口](../../../modules/application/deployment/deploy_cluster.py)先调用统一 runner 的 `--list` 核对选择，再通过 `--prepare-only` 准备 Release 版 `lemo`、PG 模块和独立的 `lemo-metadata`。它不运行选中的测试。构建环境需要支持元信息服务的 C++23 工具链。可用 `--metadata-compiler` 选择编译器，用 `--metadata-dependency-cache`、`--grpc-prefix` 和 `--cache-from` 复用合格依赖。

默认 `pack` 核对源码摘要、三个制品的构建回执及固定 PG/DuckDB 安装。元信息的 Arrow、Parquet 等动态库单独放进版本包，并在目标镜像内检查加载。已有版本包不能覆盖。若用 `--without-metadata` 打包，部署时必须配置外置 `catalog_endpoint`，否则控制节点在 `runtime` 阶段拒绝该包。

将包带到操作端后，先查看计划（不连接节点）：

```sh
python3 modules/application/deployment/deploy_cluster.py plan --config /ops/my-cluster.json
```

然后一次执行：

```sh
python3 modules/application/deployment/deploy_cluster.py deploy \
  --config /ops/my-cluster.json --bundle /artifacts/lemo-release.tar.gz
```

独立常驻集群的 `deploy` 按下表从 `preflight` 执行到 `verify`，每个阶段完成后再进入下一阶段。也可单独调用各阶段。`status` 供按需查询。这组步骤属于本部署脚本；打包测试使用[测试 runner 的三阶段流程](../../testing/runner.md#nightly-测试与显式归档)。`preflight` 只需 `--config`；其余需要 `--config` 和 `--bundle`。

| 步骤 | 实际行为 |
|---|---|
| preflight | 核对镜像存在、目录归属、端口可绑定；不准备安装、不启动服务 |
| stage | 新建独立部署目录和所有权标记；按包 SHA256 存入 `releases/`。传输、解包清单与逐文件摘要都核对；同一包已完整存在则复用，不重复传输 |
| runtime | 在每个目标镜像中短暂运行只读、无网络的检查容器；以实际运行 UID 核对用户、架构、动态库及 PG 安装重定位。在副本节点检查角色启动器和可执行文件是否支持 DuckDB 受管表入口。所有节点检查成功后，`deploy` 才开始启动 |
| initialize | 在每个节点的临时目录生成角色配置，仅启用 PG 时生成 PG 凭据，首次创建内置 Catalog 的 `data/`。检查通过后整目录改名为 `state/`。外置 Catalog 由其运维方单独初始化。PGDATA 留到 PG 启动时创建 |
| start | 单独调用时先执行 `runtime`。所有节点检查版本标记、实例目录、配置文件、启用的 PG 凭据和内置 Catalog 必需文件。逐个核对前端角色、读取范围、Master 和监听地址是否与部署描述相符，启动前在本机复查。控制节点依次启动已启用的控制台、内置 Catalog、Master、可选 PG、本机 Worker，其他节点启动 Worker。选作前端的节点在本机 Worker 后启动独立副本。部署器检查新容器的归属和运行状态，等到前端输出配置的监听地址。等待内置 Catalog RPC 就绪，随后等待 Master 恢复完成并响应 `cluster-members` 才启动 PG，此时允许尚无 Worker |
| bind | 经元信息接口和可选的 PG 本地 socket [补齐缺失的映射](#每次部署的信息放在哪里) |
| verify | 在控制节点检查目录 RPC，等待成员数等于节点数且全部为 `alive`。逐一指定单个前端执行 `SELECT 40 + 2 AS answer`，每台都必须返回 42，并核对各副本容器在运行。启用 PG 时另查本地 socket 和 TCP。只有旧版无地址池的部署才使用 Spark SQL 的 range 查询验收。其余节点执行 `worker-stats`。这些检查不读取业务表 |
| status | 查询该部署拥有的容器状态；核对所有权标签与版本挂载 |

### 连接 DuckDB Frontend

`plan` 列出 `duckdb_frontend_endpoints`。成功的 `deploy`、`start`、`status` 和 `verify` 会打印环境变量设置。仅 `deploy` 和 `verify` 包含查询验收。把实际输出的地址设置在客户端终端中。

```sh
export LEMO_FRONTEND_DUCKDB_ENDPOINTS=192.0.2.10:19094,192.0.2.11:19094
lemo frontend -e 'SELECT 42'
```

客户端随机选择初始副本，故障后按[前端切换规则](../../reference/protocols/frontend-master.md#duckdb-client)继续取结果。发生提交状态未知时不要自动重发 SQL。更换配置时使用新部署目录，不能直接修改已初始化的地址池。

### 实例配置与启动入口

`cluster.json` 管理整套部署。`initialize` 在每台节点的 `state/` 下生成 Worker 配置，在所选节点生成 `instances/duckdb-frontend/conf/duckdb-frontend.conf`，其余配置只在控制节点生成。外置元信息服务和已禁用的控制台不生成对应实例文件。

### cluster 的本地目录与清理

配置远端仓库并接入 Catalog 时，脚本将每个角色的实例根放在 `state/instances/<角色>/`。直接启动时使用传给该进程的实例根。实例根采用以下四类目录，只有 Catalog 使用顶层 `data/`。每台 Worker 有自己的实例，外置 Catalog 在它所在的机器上管理自己的目录。

| 目录 | 用途 | 生命周期 |
|---|---|---|
| `conf/` | 各角色自己的 `<角色>.conf`。PG 使用 `frontend.json` 和权限为 0600 的 `pg-password`。脚本部署的 Web 另有不含凭据的 `deployment.json` | 持久保存，受控更新和备份 |
| `logs/` | 运行日志与诊断历史 | 轮转或定期删除，恢复不依赖日志 |
| `tmp/` | 进程锁、启动快照、端点、会话及临时计算 | 运行时由所有者回收，停止该实例的全部进程后可整体丢弃 |
| `data/` | 仅 Catalog 使用，保存需要跨重启恢复的业务元信息 | 整体备份和恢复，禁止按目录年龄删除 |

| 进程及实例名 | 本地内容 | 回收规则 |
|---|---|---|
| Catalog `metadata` | `data/catalog.db` 及 SQLite 配套文件、`warehouse.txt`、事务和上传恢复材料、`read-scopes/`、`write-handoffs/`、`sealed-writes/`、`result-journals/`、`frontend/`，以及同盘互斥的 `service.lock` | 读保护释放后撤销。归档结果默认保留 8 小时，过期后等读者排空和远端删除确认。终态写交接文件满 24 小时后分批压缩为回执。未决操作、权限和当前投影不按时间删除 |
| Catalog 缓存 | `tmp/warehouse-cache/`、`tmp/maintenance-cache/`、`tmp/endpoint` | 启动清理已知旧缓存，约每 5 分钟清理空闲满 10 分钟的条目，合计超过 256 MiB 时先淘汰最久未使用的可释放文件。跳过在用文件 |
| Master `master` | `tmp/session-*/` 中的查询工作区、`tmp/coordinator.lock`，自动合并子进程共用实例根 | 结果保留期内断开消费者时保留查询工作区。最终释放时删除工作区并异步清理 `.query-logs/` 下对应的事件目录，重启清旧会话。调度和查询历史日志分别按 8、32 MiB 轮转 |
| Worker `worker` | `tmp/session-*/` 中的 Task、Shuffle、spill、缓存、上传暂存、在线配置和恢复索引，另有 `tmp/worker.lock`、`tmp/endpoint` | [资源调整回执](worker.md)每次启动最多 4096 个请求 ID。上传确认后释放独立暂存，原输出随 Task 和读者退役。重启清旧会话，失败重试。`logs/worker.log` 按 8 MiB 轮转 |
| DuckDB `duckdb-frontend` | 只挂载本角色实例目录和只读制品。运行时写入 `tmp/endpoint` 和启动快照 | 进程退出后可重建，查询进度和结果游标由 Master 保存 |
| PG `frontend` | `tmp/data/` 是临时 PGDATA，另有 `tmp/modules/`、`tmp/.lemo-pg-staging/`、`tmp/socket/`、管理锁和初始化标记 | 正常停机回收 PGDATA 和模块，异常退出后启动重建。启动日志保留当前和前一份。运行日志每小时或约 8 MiB 轮转，约每 10 秒清理满 24 小时或超出最近 23 份的已关闭日志，保护当前文件 |
| Web `console` | `tmp/resident-*/` 会话工作区、`tmp/console-deployment.json` 部署状态 | 作业默认保留一小时，默认每 5 分钟巡检，跳过持锁会话。部署器更新状态文件。直接重启时若状态文件丢失，启动器从 `conf/deployment.json` 重建并标为 `restarted`，须重新 `verify` 确认集群状态 |

角色启动器覆盖 `tmp/<角色>.startup.json`。启动快照和控制台部署状态在各自实例的 `tmp/` 目录锁下写入同目录的 `.<目标文件名>.pending`，再原子替换目标。写入失败立即清理，进程被强杀后由同一目标的下次发布清理。

Master、Worker 和 Catalog 的短期文件适配器使用 `tmp/lemo-io-XXXXXX/`，包括外部表描述和自动合并子进程的临时文件。临时子目录用完即删。删除失败时按原目录的设备号和 inode 登记，每进程最多排队 4096 项，Master、Worker 和 Catalog 约每 5 分钟各重试最多 32 项。Master 和 Worker 启动时立即清理旧会话，之后按同一周期补扫。无法确认身份或队列已满的残留由外层目录清理兜底。正常退出清理本进程目录，下次启动只回收带归属标记且能取得独占锁的旧目录，跳过未知文件和符号链接。锁文件可跨重启复用，不能在运行时删除。容器标准输出由 Docker 每份 20 MiB 轮转，保留两份。部署根的 `deployment.json`、`state/.initialized-release` 记录制品和部署关系，独立于实例运行数据。

### 新部署与换盘

仅支持新布局，不读取或导入旧部署的本地状态。

- 直接运行二进制时，配置远端存储后，仅对全新的 Catalog 执行一次 `lemo-metadata init ROOT`。允许 `data/` 不存在或为空，已有内容时拒绝初始化。命令成功后退出，随后用 `lemo-metadata HOST:PORT ROOT` 启动。脚本部署由 `initialize` 代办。
- 重启只执行启动命令。Catalog 检查 `data/catalog.db` 和 `data/warehouse.txt` 及仓库绑定。持久数据丢失时停止启动，恢复同一套完整备份，切勿用 `init` 补空库。遗失配置或 PG 密码文件同样应恢复备份。
- 停稳实例后可移走 `tmp/` 和 `logs/`。启动时各角色按需重建目录，工作空间按会话创建。不要用符号链接替代实例目录或在运行中删除锁。`status` 仅检查容器和归属，恢复后运行 `verify`。

集群换盘时保留每个进程的 `conf/` 和 Catalog 的 `data/`，恢复匹配制品和部署标记。手工启动时先等 Catalog 就绪，再等 Master 恢复完成，之后启动 Worker、DuckDB Frontend 和启用的 PG。Web 可先启动以观察部署进度。未确认的远端操作按[结果交接](../../reference/result-storage.md#期限与恢复交接)和[写入恢复](../tables/internal.md#持久化原子提交与恢复)对账。

各角色的 `.conf` 使用 JSON。[角色启动器](../../../modules/application/runtime/start_role.py)将 Master 和 Worker 的 `options` 转成命令行参数，例如 Worker 的 `"--worker-heartbeat-interval-ms": 5000`。支持重复的选项可使用数组。不能重复设置角色字段已经生成的选项。

部署器把 `storage_environment` 写入 Master 和 Worker 的 `environment`，内置元信息服务只接收去掉结果根及结果写入后端的配置。[Worker](worker.md) 的槽位、线程和引擎内存由专用字段生成，不要在 `environment` 重复填写。在线调整仅在本次运行生效，重启重新读取实例配置。其他字段和覆盖范围见[实例配置](../../reference/configuration.md#实例文件与部署描述)。

容器以自己的实例目录为工作目录，执行 `python3 /release/modules/application/runtime/start_role.py worker` 等角色启动命令。现有容器可由 Docker 重启并重新读取该实例的配置。仅在启用 PG 且单独重启 control 容器时，需在该容器内恢复 PG。

```sh
python3 /release/modules/frontend/postgres/runtime/pg_frontend.py start /state/instances/frontend
```

查看状态：

```sh
python3 modules/application/deployment/deploy_cluster.py status \
  --config /ops/my-cluster.json --bundle /artifacts/lemo-release.tar.gz
```

新部署的 PG 默认监听 `control:pg_port`，允许同子网客户端直接通过 TCP 和 SCRAM 密码认证连接。跨子网来源可用 `pg_client_networks` 明确配置。PG 同时保留 Unix socket 和 peer 认证，供旧版 PG 控制台和本地绑定操作使用。脚本不输出初始化密码。控制容器的非 root 用户必须与 PG 用户同名。已有部署可继续用 `verify` 检查原有监听方式。

控制台就绪时会打印 Web 地址和 SSH 转发命令。有 DuckDB 地址池时 Web 一律使用该池，无地址池的旧部署使用 PG。按打印的命令建立 SSH 转发，再在浏览器打开 `http://127.0.0.1:18765/`（使用实际配置端口）。转发两端使用相同端口，以通过控制台的 Host 校验。集群和执行视图通过 Master 的只读接口取数。表页读取元信息服务，PG 本地绑定由 metastore 的表描述生成。部署阶段和失败节点记录在 `state/instances/console/tmp/console-deployment.json`。

## 重复运行、更新与失败

版本目录不可原地覆盖；同一包的 `stage` 可以重复运行并校验复用，`status`/`verify` 可重复执行。完整 `deploy` 不是原地升级命令：已有服务占用端口时 preflight 拒绝，同版本且必需文件检查通过的 state 在 initialize 时复用，不重发密码或改写配置，已有角色容器时 start 拒绝。更新使用新的名称、目录和空闲端口，复用已准备的依赖和数据；旧部署继续保留。

脚本不自动停止、删除容器或清理目录，也不切换业务流量。出现部分启动或验收失败时保留已启动的控制台和其他资源，并退出非零。控制台已启动且阶段进度写入成功时，可查看对应部署状态文件中的阶段和节点。`preflight`、`stage`、`runtime`、`initialize` 或 `bind` 的失败不保证出现在该文件中。结合命令输出，用 `status` 或 `docker logs lemo-<name>-console` 等检查对应容器。初始化按节点发布，部分节点失败时可在排除故障后重试 `initialize`。未通过检查的已有 `state/` 须先诊断或恢复。正常失败清理本次暂存，异常中断遗留的 `.initializing-*` 仅在确认初始化进程和容器已退出、目录未被引用后人工清理。

这些检查是部署验收，不替代引擎回归、TPC-DS 正确性验证、负载测试或生产容量证明。首次真实目标机部署仍需独立验收；本脚本的本地契约测试不等于已在三机运行通过。
