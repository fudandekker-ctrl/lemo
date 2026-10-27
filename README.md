# cspark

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

- 常驻 PG 17.4 frontend（可重放 Portal core 补丁，默认 `.deps/pg-portal`）在编译后通过 Portal 引擎接管业务执行，绕过 PG Executor 和 CustomScan；复用原生连接、SCRAM/会话、分析/改写及初始规划，向 master 提交自有计划，通过 PG 原生协议返回有界结果和错误/取消。默认 `bind_sql` 通过 libpq 使用 `CSPARK_FRONTEND_DSN`；显式 BoundPlan 跳过编译。支持多来源（含重复来源自连接）的内等值 Join、多个等值条件与残余过滤、直接列投影、多字段分组、SUM/COUNT/MIN/MAX/AVG 与 HAVING，以及全局 ORDER BY、LIMIT/OFFSET。DECIMAL(p,s) 来源精度和小数位保持；整数/DECIMAL 的 SUM 为 DECIMAL(38,s)，DOUBLE 的 SUM 保持 DOUBLE，MIN/MAX 保持输入类型，COUNT 为 BIGINT。新增 DOUBLE、四则算术、CASE、COALESCE、数值 CAST，以及 IN/NOT IN、NOT、文本 SUBSTRING/CONCAT/LOWER、LIKE/NOT LIKE 及 ROUND；AVG 与除法返回 DOUBLE。支持已有算子范围内的普通 FROM 子查询及安全内联非递归 CTE（默认不可变多引用及显式 NOT MATERIALIZED 可内联；显式 MATERIALIZED 的不可变 SELECT 走查询内共享根，递归/易变仍拒绝）；支持来源绑定及已有算子范围内的 UNION ALL，保留分支类型/NULL、重复行和各层排序/LIMIT；普通 SELECT DISTINCT 与 UNION DISTINCT 复用完整分组去重，INTERSECT/EXCEPT 的 DISTINCT/ALL 已接通（LocalPlan v6，双 Gather 完整域）；DISTINCT ON 沿已有排名/过滤保留完整首行；非空无来源常量业务分支仍拒绝；可证明为空的Result已接LocalPlan v35。一般自动公共子计划复用、超出当前有界契约的关联及表达式子查询、未开放的排名函数/偏移滑动窗口、一般函数/非数值 CAST 仍拒绝。受限内部表 INSERT SELECT 见下述入口说明。见[SQL 说明](docs/sql.md)与[前端说明](docs/frontend.md)。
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

AQE 默认开启；可在 `coordinator-serve` 启动命令追加 `--aqe off` 关闭新查询的自适应决策，`--aqe on` 显式开启。该选项不是 SQL 会话参数；任务校验、失败重试及既有恢复记录仍保留。

初始自动 MapJoin 使用 `--optimizer-rule auto-mapjoin=on|off`，默认 off；开启后仅在 Auto 策略下，根据固定来源统计为普通等值内连接选择较小广播端、为等值 LeftSemiJoin 选择右侧广播端。显式 Shuffle 不受该规则覆盖。过滤/投影沿用完整来源规模，不猜选择率，未知或超限保留 Hash。阈值含压缩文件字节、行数和估计传输量，是规划提示而非解压后内存上限；AQE 保持原状。范围、结果和性能对照见[任务记录](docs/work-items/q14-q64-exchange-closeout.md#initial-mapjoin)。

Master 编译规则可分别使用 `--optimizer-rule NAME=on|off`，重复传入可组合控制，支持 `coordinator-serve`、`sql`、`explain`。例如 `--optimizer-rule composite-hash-satisfaction=on --optimizer-rule aggregate-exchange-reuse=off`。新增复合 Hash 沿用默认关闭，投影规范化也默认关闭；其余已登记规则默认开启。完整规则名、依赖关系和验收见[任务记录](docs/work-items/q14-q64-exchange-closeout.md#compiler-switches)。开关只影响新编译，保存计划的恢复仍执行原图；关闭优化不会关闭正确性检查或显式共享输出边界。AQE 仍由原有 `--aqe on|off` 整体控制，运行时子策略尚未逐条拆分。

投影规范化默认关闭。可给 `coordinator-serve` 追加 `--projection-normalization on`，或在 `sql` / `explain` 命令使用同名选项；`off` 恢复本次新增规范化之前的规则流程，已有 AVG/SUM 等 Exchange 复用保持开启。该开关仅影响关系图的新编译，不是 SQL 会话参数；计划说明记录 `projection_normalization=on|off` 和 `normalization_rewrites` 次数。保存的执行图已经固定具体决策，重读/恢复按原图执行，不依赖重新打开该开关。规则范围、回退与 Q14/Q64 双状态验收见[任务记录](docs/work-items/q14-q64-exchange-closeout.md)。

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

## 当前 SQL 能力与验收

当前公共计划为 BoundPlan v4/v5，LocalPlan最高v45。公共类型19种，含UUID、BLOB、微秒时间及窄/无符号整数的明确PG映射，见[类型设计](docs/design/types.md)。已有多来源Join、集合运算、分组集、有界标量/关联子查询、白名单文本/数值/日期函数与统计聚合。窗口支持RANK/DENSE_RANK/ROW_NUMBER、同spec排名与聚合、完整分区/无偏移累计ROWS/RANGE及显式移动ROWS；有PARTITION BY时按完整键Hash，无分区键时Gather后原生执行。等值外连接/Semi/Anti、集合与分组集支持按键分布，末端Sort支持有界Range分发，具体范围见[分布契约](docs/work-items/shuffle-distribution.md)。具体类型、参数与版本门禁见[能力矩阵](docs/development/sql-capabilities.md)。

确定性多引用非递归CTE默认安全内联；显式MATERIALIZED不可变SELECT通过BoundPlan v5共享根贯通Dataset/RDD/Stage及保存DAG恢复。LocalPlan v35支持有Schema的零行Empty及合法零来源图。一般自动公共子计划复用、非空literal/VALUES、一般关联Apply、RANGE值偏移/GROUPS/EXCLUDE、窗口DISTINCT/FILTER和通用UDF仍未开放。

原始TPC-DS **99/99分批累计正确**，来自7份报告、5个binary版本，原始SQL、数据manifest和精确比较标准保持；不是最新制品一次完整回归，也不是默认20秒99/99。最近一次完整整批运行时 `3117538` 默认20秒78/99，同制品Q88延长后累计79；最新v37功能影响范围12/12通过。详见[当前进展](docs/development/README.md)、[累计逐条审计](runs/sql-capabilities-cumulative-closeout/correctness-audit.json)和[历史交付记录](docs/work-items/architecture-evolution.md#regression-means-v37)。本轮已按用户要求结束，性能与后续能力另定专项。

PG Portal ABI 2 增加原始函数EXECUTE权限元数据。已有ABI 1依赖与frontend目录需保留；升级时使用新目录，例如`python3 scripts/bootstrap_pg.py --deps .deps/pg-function-acl`，并配置`cmake -S . -B build -DCSPARK_PG_FRONTEND_DEPS="$PWD/.deps/pg-function-acl" -UCSPARK_PQ_LIBRARY`后重建模块、初始化新的frontend部署。不要把新模块覆盖到旧PG部署。干净安装仍可使用默认依赖目录。

CONCAT_WS 单参数兼容签名由当前 `pg_frontend.py init/start` 的新部署 bootstrap 注册，当前 `frontend.json` 标记 `builtin_compatibility_revision=2`，同时包含多参数COUNT兼容签名；复用固定 PG 内部函数，保留 PG 权限管理。升级已有部署时初始化新的 frontend 目录，不覆盖旧目录或 PG 安装；无需为此改动 Portal ABI 2/PG 核心补丁。数组和任意类型转文本不在本批支持范围。
