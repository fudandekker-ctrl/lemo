# 从零部署到第一条 SQL

本教程在一台机器上启动独立 metastore、一个 master、两个 Worker 和常驻 PG frontend，将两份演示 Parquet 导入内表，通过 psql 查询并核对结果。所有命令从仓库根目录执行，以普通用户运行；PG initdb 不接受 root 用户。这里完成本地查询闭环，不部署外部表服务或远端存储；Schema 和表状态统一由 metastore 管理。

命令按当前部署脚本和演示数据生成代码核对；本教程编写时未重新执行整套部署。预期结果根据生成公式独立计算，不作为当前二进制的运行验收记录。

## 1. 准备环境和固定依赖

需要 C 编译器和支持 C++17 的编译器及 metastore 所需的 C++23 工具链、CMake 3.21 或以上、Ninja、Python 3、make、patch、bison/flex、SQLite 开发库及 libcurl 开发库（7.75 或以上）；Linux 还需要 OpenSSL 开发库，首次制包需要 patchelf。Python 应支持 `Path.is_relative_to`（3.9 或以上）。首次 bootstrap 需要网络下载依赖。

Ubuntu 可先安装系统依赖：

```sh
sudo apt-get update
sudo apt-get install build-essential cmake ninja-build python3 \
  patch bison flex libsqlite3-dev libcurl4-openssl-dev libssl-dev patchelf
```

macOS 先准备 Command Line Tools，以及 CMake、Ninja、Python 3 和 bison/flex；配置时以实际找到的工具及库版本为准。系统依赖由部署者管理，bootstrap 只准备仓库固定依赖。平台与环境边界见[项目说明](../../README.md#构建与演示)。

```sh
python3 scripts/prepare_dev.py --with-metadata
```

预期得到 build/test-runner/lemo、build/test-runner/lemo_pg.so 和 .deps/test-runner/metadata-build/lemo-metadata。DuckDB 固定为 v2.0.0，PG 固定为 17.4 并应用仓库 Portal 补丁；脚本核对下载摘要和补丁来源，不使用系统 PG 替代。依赖缓存、归档导入和时间边界见[统一入口](../testing/runner.md#编译缓存与固定依赖复用)。

这里使用默认 Debug，不作为性能测量配置。构建失败先检查系统依赖和 runner 输出的日志，不进入后续启动步骤。已有 PG 安装的补丁不匹配时，按[升级隔离](deployment/frontend.md#升级与部署隔离)保留原安装；新的包身份不会覆盖旧包。

## 2. 准备独立目录和认证文件

本教程使用 `runs/first-sql/`。该目录必须尚不存在；已有同名部署时换一个新路径，并一致替换后续命令，不删除旧目录。19090、19091、19092、19093 和 55432 端口须未被其他服务占用。

```sh
mkdir -p runs
mkdir runs/first-sql
```

在终端执行下面的命令，交互输入本次 PG 密码。密码不出现在命令参数中；文件放在仓库外，权限为仅当前用户可读写。已有同名文件时命令拒绝覆盖，可更换路径并同步后续参数。

```sh
python3 - <<'PY'
import getpass
import os
from pathlib import Path

password = getpass.getpass('本次 PG 密码: ')
if not password or '\n' in password or '\r' in password:
    raise SystemExit('密码须为非空单行')
path = Path.home() / '.lemo-first-sql-password'
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, 'w') as output:
    output.write(password + '\n')
print('密码文件已创建:', path)
PY
```

## 3. 生成演示数据

使用 runner 准备固定的 DuckDB Python 环境。此步需要 CPython 3.12 及对应平台的固定 wheel，来源见[测试 Python 依赖](../testing/runner.md#仓库内固定下载材料)。

```sh
python3 scripts/run_tests.py --suite tooling --tests repository_downloads_python \
  --environment-only --report-dir runs/first-sql/demo-python
```

用报告中的 Python 路径生成输入：

```sh
DEMO_PYTHON=$(python3 -c 'import json; print(json.load(open("runs/first-sql/demo-python/report.json"))["dependencies"]["python"])')
"$DEMO_PYTHON" - <<'PYTHON'
from pathlib import Path
import duckdb

Path("runs/first-sql/input").mkdir()
with duckdb.connect() as db:
    db.execute("""
        COPY (SELECT i % 1000 AS user_id, i % 97 AS amount FROM range(100000) t(i))
        TO 'runs/first-sql/input/a.parquet' (FORMAT PARQUET)
    """)
    db.execute("""
        COPY (SELECT i % 1000 AS user_id, i % 97 AS amount FROM range(100000, 200000) t(i))
        TO 'runs/first-sql/input/b.parquet' (FORMAT PARQUET)
    """)
PYTHON
```

两份文件合计 200000 行，均含 BIGINT 字段 `user_id`、`amount`：对整数 `i=0..199999`，分别取 `i % 1000` 和 `i % 97`。后续必须把两份文件都导入同一内表 orders。

## 4. 启动 common 角色并初始化内表

每个服务终端都要先按[远端结果存储](deployment/cluster.md#远端结果存储)设置同一个 `LEMO_METADATA_WAREHOUSE_URI` 和匹配的 HDFS 或 S3 环境。表目录和结果目录均须允许服务读、写、删除。本例的输入文件由同一主机上的 Worker 读取。

先在独立终端 M 启动 metastore：

```sh
# 仅首次创建新 Catalog 时执行下一行，重启时跳过
./.deps/test-runner/metadata-build/lemo-metadata init runs/first-sql/metastore
./.deps/test-runner/metadata-build/lemo-metadata 127.0.0.1:19093 runs/first-sql/metastore
```

再打开三个终端，各自在仓库根目录执行一条命令。命令会保持前台运行；看到进程未退出并不代表部署已完成，下一步还要检查成员。

终端 A：

```sh
./build/test-runner/lemo master 127.0.0.1:19090 runs/first-sql/master \
  --master-metadata-endpoint 127.0.0.1:19093 \
  --master-internal-table orders=local.default.orders \
  --master-frontend-role "$(id -un)"
```

终端 B：

```sh
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19091 runs/first-sql/worker-a
```

终端 C：

```sh
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19092 runs/first-sql/worker-b
```

终端 D 用于其余管理操作：

```sh
./build/test-runner/lemo cluster-members 127.0.0.1:19090
```

两个 Worker 就绪后，在终端 D 通过标准入口创建 Schema 并导入数据：

```sh
./build/test-runner/lemo metadata-namespace 127.0.0.1:19093 create local default first-sql-namespace
cat > runs/first-sql/schema.txt <<'SCHEMA'
2 1 "user_id" 0 0 0 1 2 "amount" 0 0 0 1
SCHEMA
./build/test-runner/lemo metadata-create 127.0.0.1:19093 local.default.orders first-sql-create runs/first-sql/schema.txt
./build/test-runner/lemo cluster-import-files 127.0.0.1:19090 "$(id -un)" orders first-sql-import 2 \
  "$PWD/runs/first-sql/input/a.parquet" "$PWD/runs/first-sql/input/b.parquet"
```

Schema、表身份和快照由 metastore 保存；Master 不再接收表文件注册。导入完成后再执行前端绑定。

等待两个 Worker 完成注册，确认出现两个不同 Worker ID、对应 19091/19092 的 endpoint 和有效成员状态。未设置资源环境变量时，预期各 Worker 为 shared 模式、2 个槽位、总线程预算 4、总内存预算 512000000 字节。若父终端设置过 `LEMO_WORKER_*`，以实际生效配置为准，可进一步读取：

```sh
./build/test-runner/lemo worker-resources 127.0.0.1:19091
./build/test-runner/lemo worker-resources 127.0.0.1:19092
```

资源语义与修改方法见[Worker 指南](deployment/worker.md)。本机示例全部使用回环地址；跨机器需要另外配置可达地址和文件服务，见[集群指南](deployment/cluster.md)。

## 5. 初始化 PG 并绑定业务表

继续在终端 D 执行。init 只执行一次；start 和 bind 依赖前一步成功。

```sh
PG_DEPS=$(python3 -c 'import json; print(json.load(open("build/test-runner/test-runner.json"))["dependencies"]["pg"])')
PG_SOCKET="$PWD/runs/first-sql/pg-socket"
./build/test-runner/lemo frontend pg init runs/first-sql/frontend \
  --frontend-pg-dependency-directory "$PG_DEPS" --frontend-pg-module-path "$PWD/build/test-runner/lemo_pg.so" \
  --frontend-pg-master-endpoint 127.0.0.1:19090 --frontend-pg-port 55432 \
  --frontend-pg-user "$(id -un)" \
  --frontend-pg-socket-directory "$PG_SOCKET" \
  --frontend-pg-password-file "$HOME/.lemo-first-sql-password"

./build/test-runner/lemo frontend pg start runs/first-sql/frontend \
  --frontend-pg-password-file "$HOME/.lemo-first-sql-password"

./build/test-runner/lemo frontend pg bind runs/first-sql/frontend \
  --frontend-pg-binding-schema business --frontend-pg-binding-relation orders --frontend-pg-binding-source orders \
  --frontend-pg-password-file "$HOME/.lemo-first-sql-password"
```

预期依次看到 `Initialized resident frontend`、`Resident frontend socket`、`Bound business.orders to orders`。socket 路径应保持简短，避免系统 Unix socket 路径长度限制；仓库路径很长时，在 init 前将 `PG_SOCKET` 设为当前用户独占的较短目录。

bind 创建 Foreign Table 映射，不复制演示数据到 PG。PG 用户与 master 白名单均使用 `id -un` 的结果；若自定义用户名，需同步修改两处。认证、权限和绑定细节见[frontend 部署](deployment/frontend.md)。

## 6. 执行 SQL 并核对结果

使用本次固定 PG 安装内的 psql，`-W` 会提示输入第 2 步设置的密码；`-X` 避免个人 psql 配置影响示例，`ON_ERROR_STOP` 遇到 SQL 错误会停止。

```sh
"$PG_DEPS/install/bin/psql" -X -W -v ON_ERROR_STOP=1 \
  -h "$PG_SOCKET" -p 55432 -U "$(id -un)" -d postgres \
  -c 'SELECT COUNT(*) AS n, SUM(amount) AS total FROM business.orders;'
```

预期一行，`n = 200000`、`total = 9599419`。总和依据演示公式：`200000 = 2061 × 97 + 83`，因此为 `2061 × (0+…+96) + (0+…+82)`。

再核对分组与排序：

```sh
"$PG_DEPS/install/bin/psql" -X -W -v ON_ERROR_STOP=1 \
  -h "$PG_SOCKET" -p 55432 -U "$(id -un)" -d postgres \
  -c 'SELECT user_id, COUNT(*) AS n FROM business.orders GROUP BY user_id ORDER BY user_id LIMIT 5;'
```

预期按顺序返回 user_id 为 0、1、2、3、4 的五行，每行 `n = 200`。只有两次结果均符合预期，才能确认这次部署的演示查询闭环。

普通 psql 查询直接走常驻 PG，无需设置 `LEMO_FRONTEND_DSN` 或开启私有 PG debug。用 PG `EXPLAIN` 查看规划，已编译的 NativeQuery 可按[SQL 指南](sql.md#cli-与解释计划)显式提交。

## 7. 常见故障的下一步

| 停在哪一步 | 检查与处理 |
|---|---|
| bootstrap 下载、摘要或补丁失败 | 检查网络及脚本诊断；保留依赖目录，不绕过摘要检查。补丁变化使用新依赖安装 |
| CMake 找不到依赖或原生头文件 | 查看 `prepare_dev.py` 报告中的首个错误，核对系统开发库及受管 DuckDB、PG 的准备结果 |
| master/Worker 无法启动 | 查看各终端首个错误，核对端口、目录占用和制品版本；不删除目录锁代替停止原进程 |
| members 没有两个有效 Worker | 核对 master endpoint、Worker 注册日志与版本；先修复注册再运行 SQL |
| PG start 失败 | 查看 `runs/first-sql/frontend/postgres.log`，核对端口、模块及匹配的 PG 安装；用 frontend status 查进程状态 |
| bind 报认证或来源错误 | 核对密码文件、PG 用户/master 白名单，以及来源 `orders` 是否已注册 |
| psql 无法连接或认证失败 | 核对 init 输出的 socket、端口、用户和输入密码；工具使用的单行密码文件不是 `.pgpass` 格式 |
| SQL 等待或返回错误 | 读取 `cluster-diagnostics`，先区分容量等待、来源/Schema、计算错误和结果消费故障，见[排查表](deployment/cluster.md#启动后的检查与常见故障) |
| 行数或总和不同 | 确认两份原始演示文件都已导入 orders，保存查询输出与实际配置，停止把它作为性能基线 |

## 8. 停止服务并保存本次部署

先结束客户端请求并等待结果消费完成，再停止 PG：

```sh
./build/test-runner/lemo frontend pg status runs/first-sql/frontend
./build/test-runner/lemo frontend pg stop runs/first-sql/frontend
```

随后在终端 A 停止 master（Ctrl-C），等待其退出；再分别在 B、C 停止 Worker 并等待退出，最后在 M 停止 metastore。未完成查询的处理和停止顺序见[部署验收与停止](deployment/cluster.md#部署验收与停止顺序)。保留 `runs/first-sql/` 以及依赖和构建，不通过删除目录停服。

再次启动 PG 使用 start，不重复 init/bind；启动 master 会创建新 session，旧查询不会自动接管。保存本次版本、启动参数和结果；需要处理未完成的查询时先读[恢复指南](recovery.md)。下一步可以进入[SQL 使用](sql.md)、[内部表](tables/internal.md)或[性能诊断与调优](performance.md)。
