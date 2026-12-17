# 独立集群部署脚本

参数统一查阅[配置与参数参考](../../reference/configuration.md)。仅接受规范名称；旧 CLI、环境和实例字段须按迁移表更新，PG 同样不接受旧名称。

`modules/application/deployment/deploy_cluster.py` 为已准备的 Linux/Docker 环境提供统一入口：构建运行制品、打包依赖闭包、检查节点、分发版本、启动及验证。使用 Python 标准库与系统 SSH，不安装 Python 测试依赖，不生成或复制查询数据。

## 准备与范围

- 操作端使用 Python 3.9+、SSH 密钥或 agent；脚本使用 BatchMode，不读取密码，也不在配置中保存凭据。
- 构建和打包在 Linux 构建环境中执行；固定 DuckDB 和 PG Portal 安装必须已存在且通过仓库来源核验。没有合格安装时先按既有部署指南准备，脚本不会修改这些安装。
- 节点需要 Python 3.9+、Docker，以及预先安装的运行镜像。镜像提供 Python、`ldd`、glibc 和配置的非 root 用户；镜像使用本机 `sha256:...` ID 固定。不会拉取镜像或修改宿主机包。
- 控制节点默认一起启动 Web 控制台。该节点的镜像还须预装控制台使用的 Python `grpcio` 和 `protobuf`（仓库测试使用 1.76.0 和 6.33.0）；`runtime` 在目标镜像中验证模块与包中的生成代码能一起加载。
- 镜像必须与 Linux 制品架构和运行库兼容。PG 安装、模块、lemo、非 glibc 动态库均进入版本包，包括 `libpq`、DuckDB 及其传递依赖。目标镜像中的加载检查负责发现 glibc/加载器不兼容；不承诺任意 Linux 发行版通用。
- 默认使用 common：metastore 与 Master 独立进程，Master 只持有 `managed_namespaces` 的目录定位。新集群可以没有业务表；建表与写入走标准内表入口，不把数据文件注册给 Master。
- 多节点须配置已有的共享 HDFS 仓库。`storage_environment` 在 metastore、Master 和 Worker 中保持一致；模板显式选择 WebHDFS，也可按[HDFS 指南](../storage/hdfs.md)配置已编译的原生后端。单节点可省略该项并使用服务自身目录；多节点不把控制节点的本机目录当作共享存储。

配置模板：[cluster.json](../../../examples/deployment/cluster.json)。复制到自己的操作目录，替换示例 IP、镜像 ID、CPU、UID、端口和目录。模板全零镜像 ID 仅是占位；不对应真实镜像。`uid` 在镜像中必须解析为 `pg_user`。每套部署使用新的 `name` 和独立的 `root`，不要填写已有测试的名称或目录。

## 每次部署的信息放在哪里

脚本和仓库模板只维护通用流程与字段示例；真实环境信息保存在操作端单独的 JSON 文件中，通过 `--config` 指定。不要直接把模板改成某次测试的真实配置再提交，也不要将真实配置写进脚本或复制到本指南。

| 信息 | 配置字段或命令参数 | 填写要求 |
|---|---|---|
| 本次部署标识与位置 | `name`、`root` | 新部署使用唯一名称和独立绝对目录，避开运行中的测试目录 |
| 节点与控制节点 | `nodes[].host`、`control` | 填写本次目标地址，control 必须属于 nodes |
| SSH 登录用户 | `nodes[].ssh_user` | 只是用户名；密钥和 agent 由 SSH 配置管理 |
| 运行镜像 | `nodes[].image` | 各节点已安装镜像的完整 `sha256:...` ID，不能使用会变的 tag |
| 服务端口 | `master_port`、`worker_port`、`pg_port`、`catalog_port` | 使用不同的空闲端口。内置元信息服务默认使用控制节点内网地址和端口 19092 |
| PG 客户端网络 | `pg_client_networks` | 默认允许同子网客户端。跨子网时填写客户端 CIDR 列表，控制节点本机始终允许 |
| 控制台 | `console_port` | 默认在控制节点回环地址监听 18765，通过 SSH 转发访问。可改用其他空闲端口，设为 `null` 可关闭 |
| 外置元信息服务 | `catalog_endpoint` | 指定后，Master 和 Web 使用该地址，部署复用已有服务。默认随控制节点启动 `lemo-metadata` |
| 进程身份 | `uid`、`pg_user` | UID 必须在目标镜像中对应这个 PG 用户，不能使用 root |
| Worker 资源 | `nodes[].cpus`、`threads`、`slots`、`memory_bytes`、`container_memory_bytes` | CPU 是目标主机编号；内存均以字节填写，容器上限大于引擎预算 |
| 控制节点资源 | `control_cpus`、`control_memory_bytes` | 按本次主机资源填写；CPU 绑定不代表独占 |
| 目录定位 | `managed_namespaces` | PG schema → Catalog.namespace；PG schema 及 Catalog/namespace 使用小写普通标识符，不重复映射同一 namespace |
| 共享仓库 | `storage_environment` | 配置 HDFS 仓库 URI、authority、用户及对应读取端点；仅接受现有元信息仓库和 HDFS 存储设置，不在这里填写凭据 |
| 构建位置与固定安装 | `--source`、`--build`、`--pg-deps`、`--duckdb-root` | 在本次 Linux 构建环境中指定；只读复用合格安装，不指向其他活动 checkout 的构建目录 |
| 制品位置 | `pack --output`、部署时 `--bundle` | 保留本次版本包及打印的 SHA256；输出使用新文件名 |

例如，在自己的操作目录创建配置副本（目录应已存在）：

```sh
cp examples/deployment/cluster.json /ops/my-cluster.json
# 编辑 /ops/my-cluster.json，替换全部示例值后查看计划
python3 modules/application/deployment/deploy_cluster.py plan --config /ops/my-cluster.json
```

本指南中的 `/ops`、`/work`、`/deps`、`/artifacts`、IP 和数据路径均为示例，不是默认部署位置。`plan` 展示配置但不连接节点；后续命令持续使用同一配置文件。

凭据不放进 JSON、脚本、命令示例或版本库。SSH 私钥留在 SSH 管理的位置；脚本不支持交互式密码登录。PG 初始化密码由脚本生成并保存在该部署的 state 目录，不需要每次手填。

每次实际部署后，在该环境自己的操作记录中保留：使用的配置副本、源码提交、版本包 SHA256、镜像 ID、部署时间以及预检/验收结果。尚未执行的步骤标为待执行，不能把模板或本地检查结果当作真实部署成功记录。记录中不包含密码或私钥。

部署描述采用 `version: 2`，目录定位例如：

```json
{
  "managed_namespaces": {"business": "local.default"}
}
```

旧版 `tables` 文件清单不再接受。已有数据须先经 metastore 的标准内表初始化或来源接入登记，再由部署的 `bind` 阶段发现并绑定；部署器不隐式复制文件或猜测 Schema。`bind` 通过标准元信息入口补齐缺失 namespace（保留已有属性），创建映射的 PG schema，并从 metastore 列表生成现有表的本地绑定。配置成为部署所有权标记；迁移时使用新的部署名称和目录，不覆盖已有运行状态。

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

`prepare` 通过统一 runner 的 `--list` 与 `--prepare-only` 构建 `lemo`、PG 模块和独立的 `lemo-metadata`，并核对注册。构建环境需要支持元信息服务的 C++23 工具链，可用 `--metadata-compiler`、`--metadata-dependency-cache`、`--grpc-prefix` 和 `--cache-from` 复用合格依赖。`pack` 核对源码摘要、三个制品的构建回执及固定 PG/DuckDB 安装。元信息的 Arrow、Parquet 等动态库单独放进版本包，并在目标镜像内检查加载。已有版本包不能覆盖。

将包带到操作端后，先查看计划（不连接节点）：

```sh
python3 modules/application/deployment/deploy_cluster.py plan --config /ops/cluster.json
```

然后一次执行：

```sh
python3 modules/application/deployment/deploy_cluster.py deploy \
  --config /ops/cluster.json --bundle /artifacts/lemo-release.tar.gz
```

独立常驻集群的 `deploy` 可拆为下列步骤单独执行。这组步骤属于本部署脚本；打包测试使用[测试 runner 的三阶段流程](../../testing/runner.md#nightly-测试与显式归档)。`preflight` 只需 `--config`；其余需要 `--config` 和 `--bundle`。

| 步骤 | 实际行为 |
|---|---|
| preflight | 核对镜像存在、目录归属、端口可绑定；不准备安装、不启动服务 |
| stage | 新建独立部署目录和所有权标记；按包 SHA256 存入 `releases/`。传输、解包清单与逐文件摘要都核对；同一包已完整存在则复用，不重复传输 |
| runtime | 在每个目标镜像中短暂运行只读、无网络的检查容器；以实际运行 UID 核对用户、架构、动态库及 PG 安装重定位。所有节点检查成功后，`deploy` 才开始启动 |
| initialize | 写入角色配置，为 PG 创建数据目录及两份原生配置文件。已有状态目录时拒绝覆盖 |
| start | 从实例目录启动控制台和元信息服务，目录 RPC 就绪后启动 Master、PG 和 Worker。使用当前实例文件及已经初始化的 PG 目录 |
| bind | 初始化 PG 的 lemo SQL 对象，通过标准元信息入口补齐缺失 namespace，再通过 Unix socket 创建映射 schema，发现并绑定 metastore 中已有的表 |
| verify | 检查已配置的元信息目录 RPC、全部 Worker 的注册状态及 PG 本地连接；启用 TCP 监听时也通过 TCP 检查连接。另通过 Spark SQL 入口执行无预置表的 `SELECT count(*) FROM range(3)`，要求返回 3 |
| status | 查询该部署拥有的容器状态；核对所有权标签与版本挂载 |

### 实例配置与启动入口

`cluster.json` 管理整套部署。每台节点的配置按实例生成到部署根下的 `state/`，各进程启动时从自己的文件取值：

| 进程 | 相对于 `state/` 的配置文件 |
|---|---|
| Master | `instances/master/conf/master.conf` |
| Worker | `instances/worker/conf/worker.conf` |
| 元信息 | `instances/metadata/conf/metadata.conf` |
| Web | `instances/console/conf/console.conf` |
| PostgreSQL | `frontend/data/postgresql.conf`、`frontend/data/pg_hba.conf` |

四份 lemo `.conf` 使用 JSON。Master 和 Worker 可在文件的 `options` 对象中添加现有进程选项，例如 `"--worker-heartbeat-interval-ms": 5000`。支持重复的选项可以用数组。已有的 `LEMO_*` 进程设置可用 `environment` 对象填写。Worker 若已有在线资源调整的持久记录，槽位、线程和内存的生效值按 [Worker 资源配置](worker.md) 的恢复规则确定。必填字段以 `initialize` 生成的实例文件为准。容器镜像、CPU 集、容器内存等由 `cluster.json` 负责。

容器以自己的实例目录为工作目录，执行 `python3 /release/modules/application/runtime/start_role.py worker` 等角色启动命令。现有容器可由 Docker 重启并重新读取该实例的配置。若单独重启 Master 容器，随后要启动同一容器里的 PG，使用 `python3 /release/modules/frontend/postgres/runtime/pg_frontend.py start /state/frontend --runtime-only`。首次部署由 `deploy` 调用这些入口并处理后续 SQL 初始化和表绑定。

查看状态：

```sh
python3 modules/application/deployment/deploy_cluster.py status \
  --config /ops/cluster.json --bundle /artifacts/lemo-release.tar.gz
```

新部署的 PG 默认监听 `control:pg_port`，允许同子网客户端直接通过 TCP 和 SCRAM 密码认证连接。跨子网来源可用 `pg_client_networks` 明确配置。PG 同时保留 Unix socket 和 peer 认证，供控制台和本地绑定操作使用。初始化密码在所属 state 目录随机生成，脚本不输出密码。控制容器的非 root 用户必须与 PG 用户同名。已有部署可继续用 `verify` 检查原有监听方式。

控制台就绪时会打印 Web 地址和 SSH 转发命令。完整 `deploy` 验收后，输出末尾同时列出 PG 内网地址和 Web 访问方式。按打印的命令建立 SSH 转发，再在浏览器打开 `http://127.0.0.1:18765/`（使用实际配置端口）。转发两端使用相同端口，以通过控制台的 Host 校验。集群和执行视图通过 Master 的只读接口取数。表页读取元信息服务，PG 本地绑定由 metastore 的表描述生成。部署阶段和失败节点记录在 `state/console-deployment.json`。

## 重复运行、更新与失败

版本目录不可原地覆盖；同一包的 `stage` 可以重复运行并校验复用，`status`/`verify` 可重复执行。完整 `deploy` 不是原地升级命令：已有服务占用端口时 preflight 拒绝，已有 state 时 initialize 拒绝，已有角色容器时 start 拒绝。更新使用新的名称、目录和空闲端口，复用已准备的依赖和数据；旧部署继续保留。

脚本不自动停止、删除容器或清理目录，也不切换业务流量。出现部分启动或验收失败时保留已启动的控制台和其他资源，并退出非零。可查看 `state/console-deployment.json` 中的失败阶段及节点，再用 `status` 或 `docker logs lemo-<name>-console` 等检查对应容器。PG 初始化中途失败仍保留 state，应排查或改用新部署目录。

这些检查是部署验收，不替代引擎回归、TPC-DS 正确性验证、负载测试或生产容量证明。首次真实目标机部署仍需独立验收；本脚本的本地契约测试不等于已在三机运行通过。
