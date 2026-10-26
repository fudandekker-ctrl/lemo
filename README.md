# cspark

当前新增分布策略见[Hash/Range Shuffle 补齐](docs/work-items/shuffle-distribution.md)：分区窗口、等值外/Semi/Anti、集合/分组集与组合分发键已接入；末端 Sort 可范围分发。下面历史切片的固定 Gather 描述不代表本轮最新策略。

基于 PG、C++ 分布式执行层和 DuckDB 的 OLAP SQL 原型。

内部表新增自有 Parquet 快照与事务入口，支持单表追加、全表覆盖、历史读取及原身份恢复，并接通常驻 PG SELECT/受限自动提交 INSERT SELECT，见[使用说明](docs/internal-tables.md)。外部 Iceberg/Hudi 和普通文件入口分别保留。

[架构与模块边界](docs/design/README.md)是唯一总体设计：frontend 复用 PG 接入与编译，compute-master 管理分布式执行，compute-worker 调用 DuckDB，元信息参考 Doris，内部事务自行实现并借鉴 Iceberg，外部表遵守原生机制，Shuffle 支持内置及第三方实现。该设计不表示各服务已经全部实现。

## 已确认的架构方向

cspark 的目标是持续把 Spark 对应的 SQL 规划/优化、分布式物理规划、RDD/Stage/Task/Shuffle、调度恢复和 AQE 能力迁移到 C++，节点内计算采用 DuckDB。现有 C++ master/worker 是持续完善的主体；这里的“Spark”不是接入 JVM Spark、Catalyst 库或 Spark Driver/Executor，不需要用 JNI 连接两个 C++ 执行模块。测试中使用 Java/Spark oracle 不改变生产链路。

```text
PG 编译与绑定 → adapter → C++ 关系逻辑计划
  → C++ 优化与分布式物理规划 → Dataset/RDD/Exchange → Stage/Task
  → C++ Worker → DuckDB 原生计算片段
运行时有效物化统计 → C++ AQE → 尚未执行的下游计划
```

这是目标分层，不代表完整逻辑优化器和通用 AQE 已实现。当前 BoundPlan v4 复用 LocalPlan 算子图，物理属性与策略仍有限，已有 AQE 适用于受限拓扑。迁移应沿现有代码逐步明确计划层次、规则、属性和两段 adapter，不另起一套并行执行框架。具体契约见[目标与迁移边界](docs/design/README.md#cpp-spark-target)、[计划演进](docs/design/README.md#plan-evolution)。

架构是已经确认的开发约束，不能仅因某个 SQL 或 AQE 规则尚未支持就默认更换运行时。发现真实问题应基于源码/复现证据说明影响和最小修正，架构变更先讨论；常规功能补齐不需要反复重新选型。见[架构变更原则](docs/design/README.md#architecture-change-policy)和[开发约束](AGENTS.md)。

## 当前实现范围

- 常驻 PG 17.4 frontend（可重放 Portal core 补丁，默认 `.deps/pg-portal`）在编译后通过 Portal 引擎接管业务执行，绕过 PG Executor 和 CustomScan；复用原生连接、SCRAM/会话、分析/改写及初始规划，向 master 提交自有计划，通过 PG 原生协议返回有界结果和错误/取消。默认 `bind_sql` 通过 libpq 使用 `CSPARK_FRONTEND_DSN`；显式 BoundPlan 跳过编译。支持多来源（含重复来源自连接）的内等值 Join、多个等值条件与残余过滤、直接列投影、多字段分组、SUM/COUNT/MIN/MAX/AVG 与 HAVING，以及全局 ORDER BY、LIMIT/OFFSET。DECIMAL(p,s) 来源精度和小数位保持；整数/DECIMAL 的 SUM 为 DECIMAL(38,s)，DOUBLE 的 SUM 保持 DOUBLE，MIN/MAX 保持输入类型，COUNT 为 BIGINT。新增 DOUBLE、四则算术、CASE、COALESCE、数值 CAST，以及 IN/NOT IN、NOT、文本 SUBSTRING/CONCAT/LOWER、LIKE/NOT LIKE 及 ROUND；AVG 与除法返回 DOUBLE。支持已有算子范围内的普通 FROM 子查询及安全内联非递归 CTE（默认不可变多引用及显式 NOT MATERIALIZED 可内联；显式 MATERIALIZED 的不可变 SELECT 走查询内共享根，递归/易变仍拒绝）；支持来源绑定及已有算子范围内的 UNION ALL，保留分支类型/NULL、重复行和各层排序/LIMIT；普通 SELECT DISTINCT 与 UNION DISTINCT 复用完整分组去重，INTERSECT/EXCEPT 的 DISTINCT/ALL 已接通（LocalPlan v6，双 Gather 完整域）；DISTINCT ON 与非空无来源常量业务分支仍拒绝；可证明为空的Result已接LocalPlan v35。一般自动公共子计划复用、超出当前有界契约的关联及表达式子查询、未开放的排名函数/偏移滑动窗口、一般函数/非数值 CAST 仍拒绝。受限内部表 INSERT SELECT 见下述入口说明。见[SQL 说明](docs/sql.md)与[前端说明](docs/frontend.md)。
- 常驻 Coordinator 默认接受自有计划，沿用 Worker 注册、共享调度和 Query 生命周期；固定 Catalog 来源、有界分批、幂等提交/取批、取消围栏及消费租约已经接通。部署与边界见[常驻 PG frontend](docs/resident-frontend.md)，协议见[frontend–master](docs/frontend-master-protocol.md)。
- 常驻 Worker 默认共享一个 DuckDB 实例，也支持每槽位独立实例的固定配额；任务使用独立连接，资源参数可在线更新，模式切换 drain 后原地重建。实例预算、可选 spill 上限、取消及清理边界见[Worker 说明](docs/worker.md)、[E02](docs/work-items/E02-result.md) 和 [E03](docs/work-items/E03-result.md)。
- 计算定义已分为 Dataset 表式数据图与 RDD 分区计算图，经单一链路规划 Stage/Task；支持多输入多输出、窄依赖与独立 Exchange，Worker 原生 DuckDB 执行及同图恢复。当前框架改动与验证见[本轮交付](docs/work-items/dataset-rdd-framework.md)；[M02](docs/work-items/M02-result.md)是历史证据。
- 已接通全局 FIFO、有界异步任务推进、事件式依赖修复和受限 AQE，包括小分区合并、倾斜拆分、运行时右广播及多阶段决策恢复。中间输出由 Worker 直传，Master 保存选中身份与摘要，不保留中间输出镜像；独立 Shuffle 服务尚未实现。当前范围与验收见[开发进展](docs/development/README.md)和[分布式执行验证](docs/work-items/distributed-batch-validation.md)。
- 普通 PG 查询使用远端分区结果保留和按需分区暂存，经有界游标返回；Worker 单输入逐行 Input/Filter/Project 已支持就绪文件消费。仍以完整文件为单位，输入暂存仍整任务预留，聚合/Join 流水化与性能验收待完成，见[流水化计划](docs/work-items/input-compute-pipeline.md)。
- 现有 Catalog、固定快照扫描和 local/S3 表写入 API 保留；旧 Catalog API、独立 Iceberg 服务与自有内部表分别保留各自支持边界；PG 仅开放注册内部表的受限自动提交 INSERT SELECT，不能外推为通用 DML 或完整 Doris/Iceberg 能力。见[Catalog](docs/catalog.md)、[扫描](docs/scan-planning.md)、[写入接口](docs/iceberg-writing.md)。

最新运行时代码收尾为 `2cbc192`：组合制品主回归 68/68、元信息 2/2，SF=0.01 单机双 Worker 的原始 TPC-DS 18/99 精确一致，剩余 81 条有明确缺口；详见[标量交付](docs/work-items/scalar-functions.md)。本次架构文档整理没有新增运行能力或重跑引擎。

当前能力以对应入口说明及[交付记录](docs/work-items/README.md)为准。底层 Join/写入 API 的存在不等于统一 SQL 支持。历史验收只证明对应制品，物理多主机、规模容量、生产可用性和性能优势未据此得到证明。

## 构建与演示

需要 C++17 工具链、CMake、Ninja、Python 3、SQLite 开发库及 libcurl；PG bootstrap 还需要 C 编译器、make、bison/flex。依赖固定为 DuckDB v1.4.3 和 PostgreSQL 17.4，安装脚本校验摘要。普通查询运行时需要已部署的常驻 PG frontend；Python 用于 bootstrap/部署和历史兼容 fixture，不在正常编译/执行热路径。PG 模块不链接 DuckDB。

```sh
python3 scripts/bootstrap_duckdb.py --cpp
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
CSPARK_PRIVATE_PG_DEBUG=1 ./build/cspark self-test runs/demo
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
./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator --table orders=runs/input/a.parquet --table orders=runs/input/b.parquet --frontend-role "$USER"
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

另一个终端一次部署 PG frontend（密码文件由部署者准备），随后直接使用 psql/libpq：

```sh
python3 scripts/pg_frontend.py init runs/frontend --master 127.0.0.1:19090 --socket-dir /tmp/cspark-frontend --password-file /secure/pg-password
python3 scripts/pg_frontend.py start runs/frontend --password-file /secure/pg-password
python3 scripts/pg_frontend.py bind runs/frontend --schema business --relation orders --source orders --password-file /secure/pg-password
psql 'host=/tmp/cspark-frontend port=55432 dbname=postgres' -c 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM business.orders GROUP BY user_id'
```

PG 使用原生密码文件/认证与表权限，默认 SCRAM；不在每次查询启动 PG。结果经 PG 原生协议返回。Catalog 配置、只读事务和缓存 Schema 策略见[常驻 frontend](docs/resident-frontend.md)。不承诺完整 PostgreSQL/JDBC 兼容或 PG 本地事务与业务表事务一体化。旧 SQL 集群入口仅在显式兼容模式使用，见[集群说明](docs/cluster.md)。回环示例不证明物理多机、HA 或性能。

## 文档

- [开发进展](docs/development/README.md)：当前 main 状态、下一步和验收边界。
- [架构与模块边界](docs/design/README.md)：已确认目标，供设计和实施交接。
- [当前源码与构建模块](docs/modules.md)：现有角色的代码归属、公共基础模块、依赖及保留的实现边界。
- [使用与协议索引](docs/README.md)：SQL、集群、Worker、存储、恢复、控制台与基准说明。
- [实现与验证索引](docs/work-items/README.md)：历史交付及对应证据。
- [历史资料](docs/history/README.md)：旧实施日志、能力盘点及验收，不作为新任务计划。

后续工作先按确认架构串起基本原型，再逐模块增加能力。本文不固定源码改造或 SQL 扩展顺序，也不从历史任务卡自动启动新工作。

## 全 C++ Catalog / transaction-manager

新 `cspark-metadata` 独立服务直接复用 iceberg-cpp，提供本地无分区 Iceberg v2 的固定快照读取、append/overwrite、原子提交回执、封存输出恢复和显式安全回收。入口包括 `metadata-create`、`metadata-sql --write append|overwrite`、`metadata-resume`，常驻 master 可通过 `--metadata` 接入。先运行 `python3 scripts/bootstrap_iceberg.py --compiler /opt/homebrew/opt/llvm/bin/clang++`，再构建主程序。正常 SELECT 编译仍连接 resident PG；该 Iceberg 服务路径尚未开放 PG 直接 INSERT，自有内部 Parquet 表的 PG INSERT SELECT 走另一事务入口。构建、使用、恢复及已验证边界见 [Catalog/TM](docs/iceberg-cpp.md)。

常驻 PG 支持 Extended Query 和 SQL PREPARE/EXECUTE 外部参数；类型、表达式位置及拒绝边界见[外部参数说明](docs/resident-frontend.md#外部参数)。各 Portal 独立绑定，业务执行继续绕过 PG Executor/CustomScan。

当前补齐的 LOWER/ROUND、SELECT DISTINCT/UNION DISTINCT 及精确范围见[持续补齐记录](docs/work-items/architecture-evolution.md#operator-completion)；后续[完整组聚合](docs/work-items/architecture-evolution.md#complete-aggregates)接通 STDDEV_SAMP 和单参数 COUNT DISTINCT，采用完整组 Hash/Gather；不表示其余集合运算、外连接或窗口已支持。

无谓词 FROM 关系组合和非等值内连接的右广播 Nested Loop、原生 DECIMAL AVG 见[后续切片](docs/work-items/architecture-evolution.md#nested-loop-slice)。共享计算/物化 CTE、外连接、窗口和相关子查询仍未因此开放；当前阶段主要用原始 TPC-DS 验证，重型全回归按用户要求暂缓。

后续已接 LEFT/RIGHT/FULL、PG 生成的 Anti、DATE±INTEGER 天数及 IncrementalSort 属性翻译，具体分布策略和验证见[外连接切片](docs/work-items/architecture-evolution.md#outer-join-slice)。这不表示无来源 Result、窗口、集合差交及子查询已全面支持，共享计算继续暂缓。

当前集合运算增量：INTERSECT/EXCEPT 的 DISTINCT/ALL 使用 LocalPlan v6，先双 Gather，Worker 以原生节点计算；原始 SQL/来源类型不变，见[实现与验收](docs/work-items/architecture-evolution.md#set-operations-slice)。

当前无排序整分区 SUM/COUNT/MIN/MAX 窗口已接通（LocalPlan v7，先 Gather 单任务），保留明细行与类型/NULL；偏移/GROUPS/EXCLUDE 仍拒绝；v10 的累计 frame 与 v11 排名增量见下文。见[设计与范围](docs/design/README.md#whole-partition-window)。

LocalPlan v8 已接无排序整分区 AVG 和数值 ABS，保留来源类型，AVG 输出可空 DOUBLE；v10/v11 的累计窗口与排名范围见下文。见[本批设计](docs/design/README.md#window-average)。

LocalPlan v9 已接 RANK 分区/排序/peer 跳号语义，先 Gather 单任务，输出非空 BIGINT；其他排名函数与有序聚合 frame 不由此开放。见[本批设计](docs/design/README.md#rank-window)。

当前窗口增量：LocalPlan v10 已支持无偏移 UNBOUNDED PRECEDING→CURRENT ROW 的 ROWS/RANGE 累计聚合与窗口 STDDEV_SAMP；完整分区聚合可带排序。类型/NULL/字段身份不变，仍 Gather 后原生执行。偏移、GROUPS/EXCLUDE、共享计算仍未开放。

当前排名增量：LocalPlan v11 已接 DENSE_RANK/ROW_NUMBER 与同 spec 多排名结果；仍不支持排名与聚合混合同一 spec、其他排名函数。后续 v12—v15 已接分组集、标量/受限关联子查询、Semi/Mark Join；精确契约见标准设计 remaining-relational-contracts，共享计算/物化 CTE 继续暂缓。

PG Portal ABI 2 增加原始函数EXECUTE权限元数据。已有ABI 1依赖与frontend目录需保留；升级时使用新目录，例如`python3 scripts/bootstrap_pg.py --deps .deps/pg-function-acl`，并配置`cmake -S . -B build -DCSPARK_PG_FRONTEND_DEPS="$PWD/.deps/pg-function-acl" -UCSPARK_PQ_LIBRARY`后重建模块、初始化新的frontend部署。不要把新模块覆盖到旧PG部署。干净安装仍可使用默认依赖目录。

CONCAT_WS 单参数兼容签名由当前 `pg_frontend.py init/start` 的新部署 bootstrap 注册，`frontend.json` 标记 `builtin_compatibility_revision=1`；复用固定 PG 内部函数，保留 PG 权限管理。升级已有部署时初始化新的 frontend 目录，不覆盖旧目录或 PG 安装；无需为此改动 Portal ABI 2/PG 核心补丁。数组和任意类型转文本不在本批支持范围。
