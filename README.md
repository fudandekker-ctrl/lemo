# cspark

基于 PG、C++ 分布式执行层和 DuckDB 的 OLAP SQL 原型。

## 架构与当前范围

PG 负责协议、会话、解析绑定和初始规划；adapter 转换为自有关系语义；C++ master 负责关系优化、分布式规划、调度、恢复和 AQE；Worker 内 DuckDB 负责局部计算。内部表使用自有事务，外部表保留原生权威。详见[总体设计](docs/design/README.md)。

当前支持范围只在[SQL 能力矩阵](docs/development/capabilities.md)维护，进展与验证边界见[开发状态](docs/development/README.md)。支持某个接口或累计查询正确，不代表完整 Spark/PG 兼容、最新制品完整回归、物理多机或生产容量证明。

## 构建与演示

需要 C++17 工具链、CMake、Ninja、Python 3、SQLite 开发库及 libcurl；PG bootstrap 还需要 C 编译器、make、bison/flex。依赖固定为 DuckDB v2.0.0 和 PostgreSQL 17.4，安装脚本校验摘要。普通查询运行时需要已部署的常驻 PG frontend；Python 用于 bootstrap/部署和测试 fixture，不在正常编译/执行热路径。PG 模块不链接 DuckDB。

```sh
python3 scripts/bootstrap_duckdb.py --cpp
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
./build/cspark self-test runs/demo
```

Catalog/Iceberg/S3 的完整集成验证还需要扩展、测试 Python 环境和夹具，具体配置见[扫描说明](docs/reference/scan-planning.md)及对应交付记录；不能将未配置集成项的测试通过视为完整验证。

开发与验收的环境准备、注册检查和测试统一使用 `python3 scripts/run_tests.py`；上面的 bootstrap 命令用于部署说明，不代替测试入口。先用 `--list` 检查选择，再通过 `--suite ut|it|system|all`、`--tests`、`--jobs` 和 `--build-jobs` 控制范围与并发。完整参数、隔离与报告规则见[统一测试入口](docs/testing/runner.md)。

依赖下载支持 macOS 和 Linux amd64/arm64；Linux 环境准备见[验证指南](docs/testing/environments/linux.md)，历史 Ubuntu ARM64 证据见[记录](docs/history/linux-validation.md)。平台下载支持不等于当前制品已在全部平台验证，Windows 进程启动尚不支持。

## 常驻集群示例

需要逐步操作和预期输出时，使用[首次部署教程](docs/guides/getting-started.md)。下面保留简要命令。

先生成演示文件：

```sh
./build/cspark demo-data runs/input
```

分别在三个终端运行，目录须为各进程独立使用：

```sh
./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator --table orders=runs/input/a.parquet --table orders=runs/input/b.parquet --frontend-role "$USER"
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

AQE 默认开启；可在 `coordinator-serve` 启动命令追加 `--aqe off` 关闭新查询的自适应决策，`--aqe on` 显式开启。该选项不是 SQL 会话参数；任务校验、失败重试及既有恢复记录仍保留。

优化开关的配置入口、完整23项规则、默认值、组合/回退命令、计划检查和AQE区别见[使用手册](docs/guides/deployment/cluster.md#优化开关使用手册)。本轮新增 `auto-mapjoin`、`projection-normalization`、`composite-hash-satisfaction` 均默认off；其他20项登记编译规则默认on。使用 `--optimizer-rule NAME=on|off` 分别控制，支持 `coordinator-serve`、`sql`、`explain`。常驻PG业务在Coordinator启动时配置，影响后续新编译，不改变已有保存计划或恢复。当前结果及耗时对照见[验收记录](docs/work-items/q14-q64-exchange-closeout.md#initial-mapjoin)。

另一个终端一次部署 PG frontend（密码文件由部署者准备），随后直接使用 psql/libpq：

```sh
python3 scripts/pg_frontend.py init runs/frontend --master 127.0.0.1:19090 --socket-dir /tmp/cspark-frontend --password-file /secure/pg-password
python3 scripts/pg_frontend.py start runs/frontend --password-file /secure/pg-password
python3 scripts/pg_frontend.py bind runs/frontend --schema business --relation orders --source orders --password-file /secure/pg-password
psql 'host=/tmp/cspark-frontend port=55432 dbname=postgres' -c 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM business.orders GROUP BY user_id'
```

新增签名的兼容部署应使用新的 `pg_frontend.py init` 目录并保留旧目录；`start` 不迁移已标记 bootstrapped 的数据库。LocalPlan v67 的边界守卫签名由新部署建立，旧 Worker 不接受 v67 计划。

PG 使用原生密码文件/认证与表权限，默认 SCRAM；不在每次查询启动 PG。结果经 PG 原生协议返回。Catalog 配置、只读事务和缓存 Schema 策略见[常驻 frontend](docs/guides/deployment/frontend.md)。不承诺完整 PostgreSQL/JDBC 兼容或 PG 本地事务与业务表事务一体化。旧 SQL 集群入口仅在显式兼容模式使用，见[集群说明](docs/guides/deployment/cluster.md)。回环示例不证明物理多机、HA 或性能。

## 表与元信息入口

内部 Parquet 表的创建、读写和提交恢复见[内部表指南](docs/guides/tables/internal.md)。独立 `cspark-metadata` 服务复用 iceberg-cpp，支持范围、C++23 构建依赖和配置见[Iceberg 指南](docs/guides/tables/iceberg.md)。该服务、旧 Catalog 写入 API 与内部表事务保持各自权威和入口边界。

## 文档入口

- [使用手册](docs/guides/README.md)：部署、SQL、性能诊断、调优与日常运维。
- [工作规则](AGENTS.md)：开发代理必读、架构红线与交付要求。
- [文档导航](docs/README.md)：按设计、接口、使用、研发和验证查找。
- [测试规则](docs/testing/README.md)：环境预检、聚焦测试和最终回归选择。
- [工作项与证据](docs/work-items/README.md)：固定制品的实施与验证记录。

构建完成不等于所有集成项已配置或已通过；按测试规则核对实际注册集合，再选择验证。
