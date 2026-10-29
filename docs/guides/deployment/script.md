# 独立集群部署脚本

`scripts/deploy_cluster.py` 为已准备的 Linux/Docker 环境提供统一入口：构建运行制品、打包依赖闭包、检查节点、分发版本、启动及验证。使用 Python 标准库与系统 SSH，不安装 Python 测试依赖，不生成或复制查询数据。

## 准备与范围

- 操作端使用 Python 3.9+、SSH 密钥或 agent；脚本使用 BatchMode，不读取密码，也不在配置中保存凭据。
- 构建和打包在 Linux 构建环境中执行；固定 DuckDB 和 PG Portal 安装必须已存在且通过仓库来源核验。没有合格安装时先按既有部署指南准备，脚本不会修改这些安装。
- 节点需要 Python 3.9+、Docker，以及预先安装的运行镜像。镜像提供 Python、`ldd`、glibc 和配置的非 root 用户；镜像使用本机 `sha256:...` ID 固定。不会拉取镜像或修改宿主机包。
- 镜像必须与 Linux 制品架构和运行库兼容。PG 安装、模块、cspark、非 glibc 动态库均进入版本包，包括 `libpq`、DuckDB 及其传递依赖。目标镜像中的加载检查负责发现 glibc/加载器不兼容；不承诺任意 Linux 发行版通用。
- 普通 Parquet 来源使用 `--shared-table`，三机必须已有相同绝对路径和 SHA256 的文件。数据只读挂载。表名限定为小写普通标识符。

配置模板：[cluster.json](../../../examples/deployment/cluster.json)。复制到自己的操作目录，替换示例 IP、镜像 ID、CPU、UID、端口和目录。模板全零镜像 ID 仅是占位；不对应真实镜像。`uid` 在镜像中必须解析为 `pg_user`。每套部署使用新的 `name` 和独立的 `root`，不要填写已有测试的名称或目录。

## 每次部署的信息放在哪里

脚本和仓库模板只维护通用流程与字段示例；真实环境信息保存在操作端单独的 JSON 文件中，通过 `--config` 指定。不要直接把模板改成某次测试的真实配置再提交，也不要将真实配置写进脚本或复制到本指南。

| 信息 | 配置字段或命令参数 | 填写要求 |
|---|---|---|
| 本次部署标识与位置 | `name`、`root` | 新部署使用唯一名称和独立绝对目录，避开运行中的测试目录 |
| 节点与控制节点 | `nodes[].host`、`control` | 填写本次目标地址，control 必须属于 nodes |
| SSH 登录用户 | `nodes[].ssh_user` | 只是用户名；密钥和 agent 由 SSH 配置管理 |
| 运行镜像 | `nodes[].image` | 各节点已安装镜像的完整 `sha256:...` ID，不能使用会变的 tag |
| 服务端口 | `master_port`、`worker_port`、`pg_port` | 三个不同端口，并确认目标机上未被占用 |
| 进程身份 | `uid`、`pg_user` | UID 必须在目标镜像中对应这个 PG 用户，不能使用 root |
| Worker 资源 | `nodes[].cpus`、`threads`、`slots`、`memory_bytes`、`container_memory_bytes` | CPU 是目标主机编号；内存均以字节填写，容器上限大于引擎预算 |
| 控制节点资源 | `control_cpus`、`control_memory_bytes` | 按本次主机资源填写；CPU 绑定不代表独占 |
| 已有数据 | `tables` 中的 `path`、`sha256` | 每个文件的绝对路径和完整 SHA256；三机必须一致，数据不进入版本包 |
| 构建位置与固定安装 | `--source`、`--build`、`--pg-deps`、`--duckdb-root` | 在本次 Linux 构建环境中指定；只读复用合格安装，不指向其他活动 checkout 的构建目录 |
| 制品位置 | `pack --output`、部署时 `--bundle` | 保留本次版本包及打印的 SHA256；输出使用新文件名 |

例如，在自己的操作目录创建配置副本（目录应已存在）：

```sh
cp examples/deployment/cluster.json /ops/my-cluster.json
# 编辑 /ops/my-cluster.json，替换全部示例值后查看计划
python3 scripts/deploy_cluster.py plan --config /ops/my-cluster.json
```

本指南中的 `/ops`、`/work`、`/deps`、`/artifacts`、IP 和数据路径均为示例，不是默认部署位置。`plan` 展示配置但不连接节点；后续命令持续使用同一配置文件。

凭据不放进 JSON、脚本、命令示例或版本库。SSH 私钥留在 SSH 管理的位置；脚本不支持交互式密码登录。PG 初始化密码由脚本生成并保存在该部署的 state 目录，不需要每次手填。

每次实际部署后，在该环境自己的操作记录中保留：使用的配置副本、源码提交、版本包 SHA256、镜像 ID、部署时间以及预检/验收结果。尚未执行的步骤标为待执行，不能把模板或本地检查结果当作真实部署成功记录。记录中不包含密码或私钥。

`tables` 例如：

```json
{
  "orders": [
    {"path": "/data/tpcds/orders.parquet", "sha256": "替换为文件完整的64位SHA256"}
  ]
}
```

master 当前要求至少一个注册来源，配置中的 `tables` 不能为空。模板的数据路径和全零 SHA256 也必须替换为真实文件信息。配置数据会成为部署所有权标记；更改配置后应使用新的部署名称和目录。

## 操作顺序

以下路径均应替换为自己的路径。先在 Linux 的独立源码目录执行：

```sh
python3 scripts/deploy_cluster.py prepare \
  --source /work/cspark --build /work/cspark/build/test-runner \
  --pg-deps /deps/pg-portal --duckdb-root /deps/duckdb --build-jobs 6

python3 scripts/deploy_cluster.py pack \
  --source /work/cspark --build /work/cspark/build/test-runner \
  --pg-deps /deps/pg-portal --duckdb-root /deps/duckdb \
  --output /artifacts/cspark-release.tar.gz
```

`prepare` 通过统一 runner 的 `--list` 与 `--prepare-only` 构建 `cspark`、PG 模块及最小原生选择；不执行测试，不触发 resident Python 测试环境下载。`pack` 要求构建回执覆盖两个运行制品、源码摘要仍匹配，且 PG/DuckDB 固定安装通过来源检查；过期或缺回执时拒绝打包。打包输出不能覆盖。

将包带到操作端后，先查看计划（不连接节点）：

```sh
python3 scripts/deploy_cluster.py plan --config /ops/cluster.json
```

然后一次执行：

```sh
python3 scripts/deploy_cluster.py deploy \
  --config /ops/cluster.json --bundle /artifacts/cspark-release.tar.gz
```

也可以分别执行 `preflight`、`stage`、`runtime`、`start`、`verify`。`preflight` 只需 `--config`；其余需要 `--config` 和 `--bundle`。

| 步骤 | 实际行为 |
|---|---|
| preflight | 核对镜像存在、目录归属、端口可绑定、全体输入文件 SHA256；不准备安装、不启动服务 |
| stage | 新建独立部署目录和所有权标记；按包 SHA256 存入 `releases/`。传输、解包清单与逐文件摘要都核对；同一包已完整存在则复用，不重复传输 |
| runtime | 在每个目标镜像中短暂运行只读、无网络的检查容器；以实际运行 UID 核对用户、输入可读性及 Parquet 文件头、架构、动态库及 PG 安装重定位。所有节点检查成功后，`deploy` 才开始启动 |
| start | 固定镜像 ID、新建命名容器、配置资源预算及数据只读挂载，启动 master/Worker。已有容器或 state 一律拒绝，不自动重启或覆盖 |
| verify | 等待 Worker alive；启动 PG 前端、验证 SELECT 1；绑定 Foreign Table 并执行一条 LIMIT 1 分布式查询。SQL 设置30秒 statement timeout |
| status | 查询该部署拥有的容器状态；核对所有权标签与版本挂载 |

查看状态：

```sh
python3 scripts/deploy_cluster.py status \
  --config /ops/cluster.json --bundle /artifacts/cspark-release.tar.gz
```

PG 只监听容器内 Unix socket，使用 peer 认证；初始化密码在所属 state 目录随机生成，不输出。控制容器的非 root 用户必须与 PG 用户同名。

## 重复运行、更新与失败

版本目录不可原地覆盖；同一包的 `stage` 可以重复运行并校验复用，`status`/`verify` 可重复执行。完整 `deploy` 不是原地升级命令：已有服务占用端口时 preflight 拒绝，已有 state 时 start 拒绝。更新使用新的名称、目录和空闲端口，复用已准备的依赖和数据；旧部署继续保留。

脚本不自动停止、删除容器或清理目录，也不切换业务流量。出现部分启动失败时保留已创建的资源及 Docker 日志，退出非零；先通过 status 和 `docker logs cspark-<name>-control/worker` 检查。不要删除 state 试图绕过围栏。PG 初始化中途失败的目录也保留，应排查或改用新部署目录。

这些检查是部署验收，不替代引擎回归、TPC-DS 正确性验证、负载测试或生产容量证明。首次真实目标机部署仍需独立验收；本脚本的本地契约测试不等于已在三机运行通过。
