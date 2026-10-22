# cspark

当前实现已有显式 PG 公共计划、Catalog 查询、分组/多聚合及 F01 分区计算内核，交付与验证见[实现索引](docs/work-items/README.md)。默认 SQL 与显式计划已统一为完整 PG 单表主线，实现/头文件/测试按模块分目录，当前范围及验证见 [U03](docs/work-items/U03-result.md)。AQE 尚未实现；单 Worker 单 DuckDB 实例及独立 Shuffle Service 等目标见[标准架构设计](docs/design/README.md)。

用 C++ 实现分布式执行层、用 DuckDB 实现节点内部计算的实验项目。

总体架构统一维护在[标准架构设计](docs/design/README.md)，新终端从该文件开始：包含模块职责、核心抽象、执行链路、当前实现差距及开发交接规则，无需查阅历史聊天。

后续优化采用全局初始规划、分布式 AQE 和 DuckDB 局部优化分工；默认 SQL 和显式公共计划统一复用真实 PG planner，限于已列明的单表子集；Join、DECIMAL 来源/算术和 INSERT SELECT 当前明确拒绝。AQE 尚未实现。职责、现有代码缺口及分步验收见 [标准设计中的优化分工](docs/design/README.md#3-前端与自有计划)。

当前通过统一执行计划实现两阶段聚合和网络双边 Shuffle Inner Join，聚合提供**本地子进程模式和长驻 Worker 网络模式**。网络模式已完成单机独立进程及 macOS/Linux VM 混合执行、进程故障恢复验证，具备跨主机寻址接口；跨物理主机部署尚未验证，SQL 入口只覆盖明确限定的子集，也不是 Spark 的兼容替代品。

## 构建和运行

本机验证环境为 macOS arm64、Clang、CMake 和 Ninja。需要 Python 3 下载依赖；C++ 执行运行时不依赖 Python。可选 PG 前端编译工具另需 Python 和私有 PG 17.4。

```sh
python3 scripts/bootstrap_duckdb.py
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
```

SQL 统一使用完整 PostgreSQL **17.4** 分析、改写和规划，依赖由 `scripts/bootstrap_pg.py` 校验下载并构建。默认依赖目录 `.deps/pg`；已有安装可用 CMake `-DCSPARK_PG_FRONTEND_DEPS=PATH` 配置，运行时同名环境变量可覆盖。需要 Python、C 编译器、make、bison/flex；不再构建或链接 libpg_query。

计算依赖固定为 DuckDB **v1.4.3**，不是自动追踪最新版。下载器校验官方发布归档的 SHA-256。下载地址、大小和摘要均在 `scripts/bootstrap_duckdb.py` 中；首次构建需要网络。

DuckDB 核心库自动下载支持 macOS universal、Linux amd64/arm64，均固定 v1.4.3 和 SHA-256。Linux ARM64 已在 Ubuntu 24.04 虚拟机完成原生构建与测试，AMD64 尚未运行验证；Avro、Iceberg、httpfs 扩展也固定了 macOS arm64 与 Linux glibc amd64/arm64 的校验值；Linux ARM64 扩展已通过实际扫描和写入测试，AMD64 仅完成制品校验。跨平台准备使用 `--target linux-amd64 --destination .deps/duckdb-linux-amd64`，不会覆盖本机默认依赖；在目标主机上使用 `-DDUCKDB_ROOT=/path/to/duckdb` 配置。扩展跨平台准备使用 `python3 scripts/bootstrap_duckdb_extensions.py --platform linux_amd64 --destination .deps/extensions-linux-amd64`（ARM 使用 `linux_arm64`）；本机默认目录受跨平台覆盖保护。Windows 暂不支持进程启动代码。环境、代理注意事项及验证边界见 [Linux 验证](docs/linux-validation.md)。

运行内置演示（自动生成数据并逐例对照单机 DuckDB）：

```sh
./build/cspark self-test runs/demo
```

对自己的两个 Parquet 文件运行：

```sh
./build/cspark aggregate runs/query-001 /absolute/a.parquet /absolute/b.parquet
```

两个输入都必须包含 `user_id BIGINT` 和 `amount BIGINT`，允许 NULL，其他列忽略。输出是 `runs/query-001/result.parquet`，包含 `user_id`、`total DECIMAL(38,0)`，行序未定义。输出目录必须不存在；失败后也应换用新目录。每次 `self-test` 会在目标目录下创建独立的 `run-<pid>` 子目录。

`aggregate` 当前会额外运行单机基准查询核对结果，这属于原型验证行为，会增加运行成本；打印的 `elapsed_seconds` 不包含这次核对，不能作为与其他引擎比较的基准成绩。

## 本地测试页面

运行 `.deps/iceberg-tools/bin/python tools/console/server.py --demo --binary runs/bound-plan-final-build/cspark --port 18765`，打开打印的本地地址，即可提交 SQL、查看真实计划、结果/日志、执行历史和 Worker 资源。演示会生成自己的 20,000 行数据并启动两个 Worker；也可注册已有 Parquet 和 Worker。需要含 DuckDB 的 Python 环境，无 npm 依赖。页面还可通过 `--catalog-config FILE --catalog-table catalog.namespace.table` 选择自有/外部表，查看字段与快照，提交真实 PG 查询并保留历史绑定。具体入口、PG 限制和退出说明见 [测试控制台](docs/console.md)。

## 常驻集群入口

统一 Coordinator 维护 Worker 列表和跨查询容量；客户端提交 SQL 时无需指定 Worker。分别在三个终端运行：

```sh
./build/cspark coordinator-serve 127.0.0.1:19090 runs/coordinator --table orders=/absolute/a.parquet --table orders=/absolute/b.parquet
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

```sh
./build/cspark cluster-members 127.0.0.1:19090
./build/cspark cluster-sql 127.0.0.1:19090 runs/query-new --sql 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY user_id'
```

输出为新目录内的 `result.parquet`。第一阶段注册一个 Parquet 表，保留现有单表 PG 限制；支持注册、心跳、失联重试、排空、查询取消和稳定 Worker ID。成员表和提交幂等性仅限当前 Coordinator 进程，尚无 HA 或重启自动接管。启动、协议、容量及验证边界见[常驻集群使用说明](docs/cluster.md)。原测试页面仍使用原有静态 Worker 入口。

## 网络模式

生成输入，并在三个终端依次启动两个 Worker 和一个 Coordinator：

```sh
./build/cspark demo-data runs/input
./build/cspark serve 127.0.0.1 9101 runs/worker-a
./build/cspark serve 127.0.0.1 9102 runs/worker-b
./build/cspark cluster runs/network-query runs/input/a.parquet runs/input/b.parquet 127.0.0.1:9101 127.0.0.1:9102
```

`serve` 是持续运行的命令，两个 Worker 需要各自占用一个终端。网络模式通过 TCP 下发任务并流式下载输入、Shuffle 和最终结果，支持重复提交去重、超时检测和跨节点重试。Coordinator 在查询运行期间保留选中分区的副本，生产节点失效后可从副本读取。查询结束会关闭远端查询并清理本地中间数据，保留最终结果和诊断文件；`cleanup.log` 记录回收是否确认。可在同一组 Worker 上并发运行不同查询。

结果位于查询目录的 `result.parquet`，状态轨迹在 `events.log`。详细协议、跨主机地址配置、资源限制与验证范围见 [网络执行说明](docs/network.md)。

## 分布式 Inner Join

复用已启动的 Worker：

```sh
./build/cspark cluster-join runs/join-query runs/input/a.parquet runs/input/b.parquet 127.0.0.1:9101 127.0.0.1:9102
```

两侧均需包含 `user_id BIGINT, amount BIGINT`，其他列忽略。两边原始行按同一规范化取模规则 Shuffle（此命令默认两个分区），再由 DuckDB 执行 `l.user_id = r.user_id`。输出 `result.parquet` 含 `user_id, left_amount, right_amount`，均为 BIGINT，行序未定义。重复键保留全部匹配组合，NULL 键不匹配，NULL payload 原样保留。

CLI 每侧一个文件；C++ `NetworkCoordinator::inner_join(left, right)` 接受每侧多个文件，列表不能为空，但文件可以零行。输入在查询期间必须保持不变。支持现有尝试隔离、跨节点重试和 Shuffle 副本回退。`cluster-join` 不额外执行单机核对；测试通过双向 `EXCEPT ALL` 对照 DuckDB，检查重复行数量。

上述旧 Join API 限定单个 BIGINT 等值键和两个 BIGINT payload；没有 Broadcast Join、Outer Join、复合键或自动 SQL 规划。热点键仍集中在一个分区，没有倾斜拆分；多对多 Join 的输出可能急剧膨胀。

类型结构、表达式绑定和当前迁移边界见 [前端说明](docs/frontend.md)。

## SQL 查询与 EXPLAIN

新增 `sql` 命令，可注册 Parquet 表并自动生成执行计划，支持列投影、基础过滤、单键分组、多 SUM/COUNT/MIN/MAX 和受限 HAVING；SQL Join、DECIMAL 来源/算术及 INSERT SELECT 当前拒绝。`explain` 读取本地 Parquet 元信息后查看计划，无需 Worker、不提交任务。不支持的语法会明确拒绝。命令示例、语义和限制见 [SQL 使用说明](docs/sql.md)。

## PG 聚合扩展

[P04 分组与多聚合](docs/pg-aggregation.md) 增加显式公共计划 v2，支持单字段分组、多个 SUM/COUNT/MIN/MAX 和受限 HAVING；v1 计划兼容；默认 SQL 与显式计划共用真实 PG 主线。聚合结果先完成范围检查与发布，再执行 HAVING/投影，避免隐藏溢出。完整支持范围与验证状态以交付记录为准。

## 自有与外部 Catalog 查询

[C01 统一目录查询](docs/catalog-query.md) 将自有 Catalog 服务和第三方 Iceberg Catalog 接入同一显式查询工具：按真实表结构动态映射 PG，固定 metadata/快照后执行，支持非连续字段 ID。外部表仅只读，不写入自有目录或接管文件。第一版用挂载配置文件，实测本地第三方 PyIceberg SQL Catalog；不代表外部远端服务和完整自有表生命周期已经完成。

## 显式 PG 公共计划入口

`tools/pg_frontend/compile.py` 用真实 PG 17.4 编译查询，默认保留固定演示映射，也可通过 `--binding` 使用 C01 动态目录结构，导出公共带类型计划；`sql` / `explain --bound-plan FILE` 校验后生成现有执行图。支持扫描、基础过滤、列投影、单键分组、多聚合及受限 HAVING，包含固定 Catalog revision/快照核验与 DECIMAL(38,0) 溢出检查。示例、语义与固定映射限制见 [公共计划 v1](docs/bound-plan.md)；实际完整链路和回归见 [P02 交付](docs/work-items/P02-result.md)。默认 `--sql` 已统一走相同 PG 编译器，不再回退旧绑定器。当前仅支持单表；Join、DECIMAL 来源/算术和 INSERT SELECT 明确拒绝。

## 统一执行计划与可配置查询

聚合和 Join 共用显式阶段图，包含输入输出结构、生产任务和分区引用；网络 Coordinator 按依赖顺序执行。使用 `run-aggregate` / `run-join` 可重复指定输入文件和 Worker，并通过 `--partitions N` 配置分区数。查询目录保存可读的 `plan.txt`。完整命令、计划 API、校验和限制见 [执行计划说明](docs/execution-plan.md)。

## 本地模式执行流程

```text
Coordinator
  → 写 Map 任务描述 → 两个 Worker 各读一个任务文件
  → DuckDB 局部 SUM → 按键写两个分区 → 提交结果清单
  → Coordinator 核对清单，选择每个任务的具体尝试
  → 从选中清单生成 Reduce 输入和任务描述 → 两个 Worker 最终 SUM
  → 从 Reduce 清单合并结果文件 → 对照单机查询
```

每阶段最多同时运行两个 Worker；下一阶段重新启动子进程。Shuffle 使用共享本地文件系统上的 Parquet，尚无网络传输。非 NULL 键按规范化模 2 分区，NULL 键归分区 0。局部值与最终值均使用精确十进制保存，超出支持范围时报错。

任务身份为 `query / stage / task / attempt`。普通查询从 attempt 0 开始，进程故障可自动换新尝试重跑，默认每个任务最多三次尝试。任务先写 `.tmp` 目录，数据和 `manifest.txt` 全部完成后一起重命名提交；最终结果同样先写临时文件再重命名。这是进程级可见性约定，尚无断电持久化保证或 Coordinator 恢复。

## 任务描述与结果清单

每次执行会保留可阅读的协议文件：

```text
query-001/
  tasks/stage-0-task-0-attempt-0.task  # 身份、SQL、输入大小、分区和输出目录
  stage-0-task-0-attempt-0/
    manifest.txt                    # 身份、成功状态、各分区路径/行数/字节数
    part-0.parquet
    part-1.parquet
  ...
  result.parquet
```

Worker 接口为 `./build/cspark worker /absolute/task-file.task`。任务中的 SQL 在局部视图 `input` 上执行；保留局部/最终 SUM、原始行分区和 Inner Join 的旧结构，并支持显式 Schema 的 ScanProject、HashProject、JoinProject；Join 使用 `left_input`、`right_input` 两个视图。分区数由执行计划指定，旧命令默认两个分区。

Coordinator 只接受与下发身份及操作完全一致、分区齐全且文件存在并大小匹配的清单。Reduce 的输入文件列表来自选中清单，目录中的旧尝试和未列出的文件不会自动进入计算。格式是带版本号的文本，规则和样例见 [任务协议](docs/task-protocol.md)。

## 本地模式失败与自动重试

`LocalScheduler` 维护任务的 `pending → running → succeeded/failed` 状态和每次尝试记录。进程被信号终止或以未知非零码退出时，任务回到 pending；下一轮只重跑这些任务，成功的同阶段任务保持原结果。默认最多三次尝试（首次加两次重试），C++ 构造参数 `max_attempts` 可调整，当前 CLI 使用默认值。

Worker 将捕获到的 SQL、输入结构、输入缺失/大小变化等异常统一以退出码 **20** 报告，直接失败。进程正常退出但清单验收失败，也直接失败。启动进程时仅 `EAGAIN`、`ENOMEM` 按临时故障重试；可执行文件不存在、权限错误等直接失败。当前采用保守分类，不进一步区分 Worker 捕获到的 I/O 或内存异常。

每次重试保持原输入和计算逻辑，递增 attempt 并使用独立目录。只有进程退出码为 0 且清单通过验收，结果才被选中；即使旧 Worker 在提交目录后被杀，也不会采用该尝试。失败现场保留，不自动删除。阶段出现不可重试错误或耗尽尝试次数后，不再启动新的重试；收割已启动的同阶段进程后结束查询，不发布查询最终结果。

当前只实现同阶段任务重试，无 Worker 超时、整个查询的取消、上游文件丢失后的阶段重算或 Coordinator 重启恢复。状态和选择记录保存在内存中，并输出状态日志；任务文件和清单留在查询目录，尚不能据此自动恢复调度状态。

## 代码与验证

- `include/cspark/executor/executor.hpp`、`src/executor/executor.cpp`：DuckDB C API 的 C++ RAII 封装，流式分批读取、错误传播和取消。
- `include/cspark/runtime/task.hpp`、`src/runtime/task.cpp`：任务及结果结构、协议读写、结果验收和分区选择。
- `src/runtime/task_execution.cpp`：按任务描述执行 SQL、分区输出、生成统计并提交清单。
- `include/cspark/runtime/scheduler.hpp`、`src/runtime/scheduler.cpp`：本地进程调度、任务状态、失败分类、有限重试和成功结果选择。
- `include/cspark/frontend/sql.hpp`、`src/frontend/sql.cpp`：表目录、有限 SQL 解析和执行计划生成。
- `include/cspark/plan/plan.hpp`、`src/plan/plan.cpp`：阶段图、任务输入引用、固定结构、计划构造与依赖校验。
- `src/runtime/network.cpp`、`src/runtime/network_coordinator.cpp`：长驻 Worker、TCP 控制和流式文件传输、网络调度及副本回退。
- `src/cli/main.cpp`：本地/网络入口、固定计划、数据生成和基准核对。
- `tests/executor/executor_test.cpp`：分批读取、空结果、绑定/执行错误、回调异常、读取取消和计算中取消。
- `tests/runtime/task_test.cpp`：协议往返、畸形描述、身份/文件/分区校验、三分区、行数及尝试隔离。
- `tests/runtime/scheduler_test.cpp`：真实 SIGKILL 后恢复并对照单机结果、成功任务复用、重试上限、不可重试错误、提交后死亡和子进程回收；故障注入仅存在于测试 Worker 中。
- `tests/runtime/network_test.cpp`：真实服务进程的网络执行、并发、重复提交、回包丢失、超时、迟到结果和节点故障恢复。
- CTest `aggregation`：NULL、负数、最小 BIGINT、空输入、空分区、大整数精度、热点分组、Worker 失败传播及跨进程尝试选择。

每个 Executor 只允许一个活动查询；回调收到的 chunk 仅在回调内有效。其他线程可调用 `request_cancel()`，调用方必须确保 Executor 存活且查询线程结束后再销毁它。网络查询另有 `NetworkCoordinator::request_cancel()`，负责查询围栏、远端取消和清理；具体竞态与发布规则见 [网络执行说明](docs/network.md)。

独立 Executor 默认 2 个线程、256000000 字节内存限制。常驻 Worker 由独立 `cspark_worker` 模块管理一个 DuckDB 实例，任务使用独立连接；`CSPARK_WORKER_THREADS`（默认 4）和 `CSPARK_WORKER_MEMORY_BYTES`（默认 512000000）配置实例共享预算，两个槽位不再均分。非法配置在监听前拒绝，取消按连接隔离。实际 spill、低内存失败后复用及忙碌退出验证见[单机 Worker](docs/worker.md)和 [E02 交付](docs/work-items/E02-result.md)。这些配置不是进程级硬限制，未测量性能提升或峰值 RSS。

成功网络查询额外生成 `stage-statistics.txt`，按最终有效 Attempt 汇总各 Stage 分区行数与存储字节，并绑定保存计划的 SHA-256。诊断生成失败不改变已发布查询结果；恢复重新核验并重建，失败/取消不保留有效诊断。写表 Stage 标记 unsupported；该文件不是在线 AQE 协议，存储字节不代表内存或网络成本。见 [阶段统计交付](docs/work-items/S01-result.md)。

SQL 已支持 Shuffle/Broadcast 及基础统计策略，网络执行已有取消和恢复。当前验收证据与未验证项见 [目标验收清单](docs/goal-acceptance.md)；物理多机性能与规模容量仍未验证。

## 独立 Catalog 原型

`catalog-serve IPV4:PORT DATABASE SESSION_DIRECTORY` 启动独立元信息进程，C++ CatalogClient 支持历史版本读取、条件提交与请求结果查询。数据库使用本地 SQLite；表数据与元信息对象仍由第三方存储负责。SQL 查询可使用 `--catalog HOST:PORT --catalog-table NAME --extensions DIR` 绑定真实 Iceberg v2 快照；本地文件通过 Coordinator 转发，`--storage s3` 由 Worker 直接读取对象，配置见 [S3 说明](docs/s3.md)。扫描范围、扩展安装与集成测试见 [扫描规划](docs/scan-planning.md)。启动示例、协议及边界见 [Catalog 说明](docs/catalog.md)。


现有本地Iceberg表可通过`append-local`原子追加，或通过`overwrite-local`执行全表替换；均执行一次SELECT并经独立Catalog服务提交，保留旧快照。支持固定revision、请求重放和旧快照读取。参数、运行前提及恢复限制见[Iceberg写入说明](docs/iceberg-writing.md#本地-append-入口)。当前为单DuckDB的本地写入流程，另可通过 insert 执行分布式 INSERT SELECT（见下文）；S3已有表另可用append-s3/overwrite-s3写入；reclaim-local支持显式放弃并回收已确认、无引用的本地输出，保留未确认及暂存文件。

S3 条件发布基础接口新增 libcurl >= 7.75 开发依赖；已接入 append-s3/overwrite-s3，接口及验证边界见 [S3 说明](docs/s3.md#条件发布基础接口) 和 [远程表写入](docs/iceberg-writing.md#s3-append-与全表-overwrite)。

`reclaim-s3` 可显式放弃写入并条件回收已确认、无引用的 S3 输出，要求保留本地恢复目录、完整历史引用索引和支持 If-Match 的无版本后端；详见 [回收说明](docs/iceberg-writing.md#s3-已确认孤儿对象回收)。

已有 Worker 文件可通过 `append_files_*`/`overwrite_files_*` C++ API 原样发布并统一提交，支持多文件完整生成恢复和显式回收；见[多文件写入](docs/iceberg-writing.md#多文件-appendoverwrite-提交-api)。SQL INSERT 已接提交与 resume-write，见[INSERT 使用说明](docs/iceberg-writing.md#insert-提交与-resume-write)；S3 INSERT 已由 Worker 直写，Coordinator 仅保存提交元数据并校验远端内容。此模式可通过 reclaim-s3 显式放弃并回收已确认孤儿对象，要求保留已确认操作日志；日志尚未生成时可用 reclaim-s3-request 按 Catalog 请求显式放弃。已提交且远端回执核验通过的 Worker 副本支持释放；Aborted 发布仅在已确认、冻结且远端不存在后释放，不确定发布仍保留；受独占锁保护的旧进程副本可显式释放。

SQL Join 可显式指定 `--join-strategy broadcast-right`，默认仍为 Shuffle Join；适用范围与传输成本见 [Broadcast Join](docs/sql.md#显式-broadcast-join)。

`--join-strategy auto` 可根据固定扫描文件的 footer 行数/字节数和规划复制量选择右侧广播，统计缺失时回退 Shuffle；默认仍为 shuffle，详见[统计与策略](docs/sql.md#footer-统计与自动-join-策略)。

HDFS 读取已接入 Catalog/SQL 和 Worker：除模拟 WebHDFS 测试外，真实 Hadoop 3.4.2 的范围读取、Parquet 查询、DataNode 停止后失败及重启后新查询均已验证。当前不支持 HDFS 写入；见 [HDFS 说明](docs/hdfs.md) 和 [真实 Hadoop 验证](docs/real-hdfs-validation.md)。

网络 Coordinator 的最终文件发布若中断，可运行 `./build/cspark recover-publication JOB QUERY`：在原查询目录锁下核对发布回执，目标缺失时仅从摘要匹配的原暂存文件补发，已发布则幂等核对。输出 `handoff-published` 只代表表交接文件发布，不表示表提交；此命令不恢复未完成任务。详见 [发布恢复](docs/network.md#补发中断的最终文件)。

未进入终态的普通网络查询现在可用 `./build/cspark resume-query JOB QUERY WORKER [WORKER ...]` 在原机器续跑：保持原计划和 attempt 预算，核验并复用已有输出，缺失时取回或重算。要求原 depot 地址/端口可重新绑定、本地输入内容未变且有完整执行上下文；表写入交接模式暂不支持此入口。见[同机普通查询续跑](docs/network.md#同机普通查询续跑)。

本地 WriteTable 交接可用 `./build/cspark resume-table-handoff JOB QUERY WORKER [WORKER ...]` 续跑并生成完整选中清单。它只恢复任务和交接文件，不提交 Catalog 表；远端 S3 写入模式尚不能使用此命令。见[本地表交接续跑](docs/network.md#本地表交接续跑)。

## 可重复基准

`worker-stats HOST:PORT` 提供 Worker 累计计数。使用 `scripts/benchmark_cluster.py`
可运行固定输入、多轮单机 DuckDB 对照与分布式聚合，并保存 JSON 报告。
具体命令、计时口径和限制见 [基准说明](docs/benchmarking.md)。本机端点数量不代表物理多机，
Worker 总发送字节也不等于 Shuffle 字节。已记录任务算子 profile、源数据/Exchange 拉取字节与耗时、Worker/Coordinator 进程 CPU、Coordinator 阶段耗时和表提交耗时。这些指标存在重叠，不能相加得到端到端耗时，也不等同于纯计算或纯存储耗时。

## 下一阶段：TPC-H SQL 能力

22 条固定查询的解析/结构检查基线、逐条能力缺口和 Q6 → Q1 → Q3 实施顺序见 [TPC-H 能力矩阵](docs/tpch-capability.md)。Q6 已完成 SF=0.01/0.1、两 Worker 的精确结果对照，见 [Q6 运行说明](docs/tpch-q6.md)；其余查询仍待实现，这些结果不作为性能成绩。
