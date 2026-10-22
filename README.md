# cspark

基于 PG、C++ 分布式执行层和 DuckDB 的 OLAP SQL 原型。

[架构与模块边界](docs/design/README.md)是唯一总体设计：frontend 复用 PG 接入与编译，compute-master 管理分布式执行，compute-worker 调用 DuckDB，元信息参考 Doris，TM 优先复用 Iceberg，Shuffle 支持内置及第三方实现。该设计不表示各服务已经全部实现。

## 当前实现范围

- 默认 SQL 和显式 BoundPlan 共用真实 PG 17.4 编译链路。支持单表及双来源单等值 INNER JOIN（含自连接）、基础过滤及投影、单键分组和多 SUM/COUNT/MIN/MAX。单表保留受限 HAVING；Join HAVING、外连接、多等值键、DECIMAL 来源/算术、INSERT SELECT 等明确拒绝。见[SQL 说明](docs/sql.md)与[前端说明](docs/frontend.md)。
- 已有常驻 Coordinator、Worker 注册与心跳、集群级任务容量预留、状态查询及取消。当前入口仍在 Coordinator 内调用编译器，尚不是目标中的独立 PG 协议 frontend。见[集群说明](docs/cluster.md)及 [K01 交付](docs/work-items/K01-result.md)。
- 常驻 Worker 共享一个 DuckDB 实例，任务使用独立连接。实例预算、可选 spill 上限、取消及清理边界见[Worker 说明](docs/worker.md)、[E02](docs/work-items/E02-result.md) 和 [E03](docs/work-items/E03-result.md)。
- 已完成带 Schema、多输入多输出的 Dataset/Operator 计算图、窄依赖 Stage 合并、独立 Exchange 布局、Worker 原生 DuckDB 局部计划和同图故障恢复。见 [M02 交付与 39 项验收](docs/work-items/M02-result.md)。
- 已有任务重试、输出验收、物化统计和受限恢复能力；在线 AQE 与独立 Shuffle 服务不在本轮范围。现有网络执行仍保留 Coordinator 输出镜像，见[网络协议](docs/network.md)。
- 现有 Catalog、固定快照扫描和 local/S3 表写入 API 保留；它们不代表目标中的 Doris 设计和 Iceberg 事务库接入已经完成，也不代表 SQL INSERT 已接通。见[Catalog](docs/catalog.md)、[扫描](docs/scan-planning.md)、[写入接口](docs/iceberg-writing.md)。

当前能力以对应入口说明及[交付记录](docs/work-items/README.md)为准。底层 Join/写入 API 的存在不等于统一 SQL 支持。历史验收只证明对应制品，物理多主机、规模容量、生产可用性和性能优势未据此得到证明。

## 构建与演示

需要 C++17 工具链、CMake、Ninja、Python 3、SQLite 开发库及 libcurl；PG bootstrap 还需要 C 编译器、make、bison/flex。依赖固定为 DuckDB v1.4.3 和 PostgreSQL 17.4，安装脚本校验摘要。SQL 编译运行时仍需要 Python、私有 PG 和本仓库适配脚本，不连接用户已有数据库。

```sh
python3 scripts/bootstrap_duckdb.py --cpp
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
./build/cspark self-test runs/demo
```

Catalog/Iceberg/S3 的完整集成验证还需要扩展、测试 Python 环境和夹具，具体配置见[扫描说明](docs/scan-planning.md)及对应交付记录；不能将未配置集成项的测试通过视为完整验证。

依赖下载支持 macOS 和 Linux amd64/arm64；历史 Ubuntu ARM64 VM 验证见[Linux 记录](docs/linux-validation.md)。平台下载支持不等于当前制品已在全部平台验证，Windows 进程启动尚不支持。

## 常驻集群示例

先生成演示文件：

```sh
./build/cspark demo-data runs/input
```

分别在三个终端运行，目录须为各进程独立使用：

```sh
./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator --sql-compat on --table orders=runs/input/a.parquet --table orders=runs/input/b.parquet
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

另一个终端提交查询：

```sh
./build/cspark cluster-members 127.0.0.1:19090
./build/cspark cluster-sql 127.0.0.1:19090 runs/query-new --sql 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY user_id'
```

结果为新查询目录内的 `result.parquet`。该入口注册一个 Parquet 表，不接入 Catalog 挂载。成员表及请求去重仅限当前 Coordinator 进程，不承诺 HA 或重启接管；回环地址示例不证明物理多机部署。更多入口与限制见[集群说明](docs/cluster.md)。

## 文档

- [架构与模块边界](docs/design/README.md)：已确认目标，供设计和实施交接。
- [当前源码与构建模块](docs/modules.md)：现有角色的代码归属、公共基础模块、依赖及保留的实现边界。
- [使用与协议索引](docs/README.md)：SQL、集群、Worker、存储、恢复、控制台与基准说明。
- [实现与验证索引](docs/work-items/README.md)：历史交付及对应证据。
- [历史资料](docs/history/README.md)：旧实施日志、能力盘点及验收，不作为新任务计划。

后续工作先按确认架构串起基本原型，再逐模块增加能力。本文不固定源码改造或 SQL 扩展顺序，也不从历史任务卡自动启动新工作。
