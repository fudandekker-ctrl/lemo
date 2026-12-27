# 内部表：标准 Iceberg v2

<a id="iceberg-内表独立-catalog--tm-与-pg-读写"></a>

目标架构以[标准设计](../../design/README.md)为准。本页维护标准 Iceberg 内表的接入、恢复及限制；第三方 Iceberg/Hudi 的只读连接器见[外部目录](external-catalog.md)。管理归属与格式分开：内表由 lemo 管理生命周期，外表保留第三方权威。

旧自有内表格式不再受支持，不提供旧库、快照和操作日志的迁移或恢复入口。

## 实现范围

Catalog/TM 是独立 C++23 进程 `lemo-metadata`。现有 frontend、master、Worker 保持 C++17，通过版本化 RPC 连接；运行链路不启动 Python 或 JVM，也不在两套 C++ 标准库之间传递对象或异常。

当前闭环为**本地、HDFS 或受限 S3 warehouse、受管 Iceberg v2、单语句单目标表**：

- Doris 风格 Catalog → Namespace → Table/Column 组织；Catalog 的稳定 ID 与名称双索引、启动重建、重复检查、注册/改名/卸载与配置版本。必要管理流程按固定 Doris CatalogMgr 适配，持久化改用 SQLite；不移植 Env、Java FE 日志、Tablet/Replica 或 Doris 存储事务。
- 直接调用 iceberg-cpp SqlCatalog、TableMetadata、固定 metadata/snapshot 扫描、FastAppend、多个有效 Task 文件的 MergeAppend、全表 Overwrite 和单表 Transaction。重试/requirements/updates/manifest/snapshot 算法由上游库执行。
- master 用既有调度器执行类型化 SELECT，再接 WriteTable 终端。Worker 生成带目标字段 ID 的 Parquet；master 选择完整 Attempt，TM 验收并封存其精确描述，不从目录重新挑选文件。
- TM 校验 query/stage/task/attempt、Worker 的 SHA-256 描述、大小、真实 footer 行数、字段 ID/名称、物理及逻辑类型、NULL 证据；按真实 footer 填充已知指标，缺失的可选上下界不伪造。
- 受管 FileIO 为上游生成的 manifest/metadata 预留所有权、同步文件及目录并保存发布回执。上游 FileIO 直接删除关闭。服务对已确认放弃且内容回执吻合的自有对象执行后台回收。
- 固定读取通过 iceberg-cpp `UseSnapshot/PlanFiles` 规划；frontend 编译 Schema 与 master/Worker 输入匹配。无快照空表与已有空快照分别处理；直接 Parquet 路径遇到 delete files 明确拒绝。

<a id="managed-scalar-types"></a>

### 建表、加列与分区选型

建表和加列前先查[类型对照表](../../development/capabilities.md#public-scalar-types)的“PG 受管表声明”列。查询能返回的类型比 PG 能直接声明的类型多。要与其他 Iceberg 读者共享表时，还应核对[存储类型和字段标记](../../design/managed-tables.md#内表逻辑类型与-parquet-存储类型)。

- `SMALLINT` 在建表或加列后显示为 `INTEGER`，使用 32 位整数范围。`INSERT … SELECT` 要求输出与目标类型精确一致，来源为 `smallint` 时用 `列名::integer` 写入。
- `TIME` 精确到微秒。新表中不作为分区键的时间列、后来新增的可空时间列以带标记的 Iceberg `long` 保存微秒数，能区分 `24:00:00` 和 `00:00:00`。用作 identity 分区键的时间列和已有的标准 Iceberg `time` 列只接受 `00:00:00` 至 `23:59:59.999999`，写入 `24:00:00` 会失败。
- `UUID` 保留标准 16 字节值。

当前仅允许无分区受管 Iceberg v2 表新增顶层可空列，其他 Schema 演进、嵌套类型、MERGE、一般条件覆盖和跨表或多语句业务事务尚未开放。PG 支持受限自动提交 INSERT SELECT、显式分区覆盖及下文限定范围内的 COW DELETE 和 COW UPDATE。全表覆盖通过元信息事务 API。

受管 SQL 建表可用 `WITH (lemo_partition_by = '列名')` 对 PG 可声明的任一标量列按原值分区。这些类型都支持追加，分区规格固定在创建时。Master 规划模式支持这些类型的静态裁剪，具体谓词见[扫描规划](../../reference/scan-planning.md#受管-iceberg-分区裁剪)。分区表的文件交接、裁剪及限制见[单列 identity 分区设计](../../design/managed-tables.md#内表单列-identity-分区)。

按时间戳的日期分区时，使用 `WITH (lemo_partition_by = 'event_ts', lemo_partition_transform = 'day')`。此选项适用于 TIMESTAMP 和 TIMESTAMPTZ，支持追加和查询。TIMESTAMPTZ 的日界线为 UTC 午夜。详见[单列 day 分区设计](../../design/managed-tables.md#受管表单列-day-分区)。

同一固定规格可以包含多个分区字段，例如 `WITH (lemo_partition_spec = 'day(event_ts), identity(region)')`。各字段必须使用不同的源列，不能与 `lemo_partition_by` 或 `lemo_partition_transform` 同时指定。这个例子把同一天的不同地区放在不同分区。多字段表支持追加和同一完整分区内的文件合并，不支持显式分区覆盖或 COW DELETE／UPDATE。详见[多字段分区](../../design/managed-tables.md#固定规格的多字段分区)。

## 批量 Parquet 初始化

先通过 metastore 的 `metadata-create` 或普通 SQL CREATE 创建内表，再使用同一集群的标准导入作业：

```text
lemo cluster-import-files MASTER PRINCIPAL TARGET OPERATION PARTITIONS [--preserve-file] FILE [FILE ...]
```

`OPERATION` 使用至多80字节的字母、数字或连字符，接纳前校验，失败/Unknown 时保持原身份。`TARGET` 是已映射的内表来源（例如 `managed:business:orders`），不是文件注册名。输入为绝对本地路径、`file:///` 路径、HDFS 或 S3 URI，同一请求不混合存储 scheme。文件必须在所有可能执行该作业的 Worker 上可读，列名及逻辑类型与固定目标完全一致；不做自动类型猜测或隐式目标转换。输入允许为空的有类型 Parquet 文件，允许重复文件出现以保留重复数据；请求最多10000个文件出现，仍受原请求大小限制。调用方负责整个作业期间输入内容不可变，导入不获得外部数据的快照保证。

Master 为该次作业建立只读文件来源，沿现有扫描、Worker 表 Writer、完整 Attempt 选择和 metastore 事务提交生成内表文件。输入不登记为 Master 表，也不成为内表快照直接引用的数据；成功后原始种子文件可按其自身所有权清理。命令等待终态并输出提交位置与行数，随后释放 Query。失败或提交未知保留原 operation 与交接记录，按本文写入恢复流程处理，不换 operation 重试。该命令仅使用已有获准 frontend principal；没有新增独立绕过权限的初始化通道。

`--preserve-file` 是受限的单文件追加模式：一次操作只接收一个完整文件，目标必须无分区。输入已经具有与固定内表物理 Schema 一致的字段 ID 和类型；不使用名称猜测修补缺失 ID。Worker 重证原生片段为完整、有序、无过滤的逐列复制，复制封闭字节后仍由 DuckDB 扫描验证并产生行数，再交原有候选发布、选择及事务验收。SHA-256、row group、统计缺失及压缩布局都保留；不能用它跳过表达式、过滤、列重排或分区写入。副本属于内表，原输入不取得内表 GC 身份。普通导入仍使用 Parquet Writer。

保真请求使用提交/Statement 版本10，旧版本携带保真位拒绝，Task 的 TableOutput 显式携带保真位及固定物理 Schema。夹具适配对多个输入逐个使用稳定的 operation 后缀，每个文件独立提交；不宣称多文件原子初始化。失败/Unknown 仍按对应原身份处理，不能删除已提交文件后重新初始化冒充回滚。

协议使用 SubmitWritePlan 版本9及独立的作业文件清单，旧服务拒绝版本9；旧版本携带清单或与覆盖、DELETE、UPDATE、重写模式混用均拒绝。部署配置仍只保存 metastore 定位信息。测试夹具的 `scripts/managed_table_fixture.py` 仅串联上述标准创建与导入入口，不直接生成 Iceberg 元信息或操作事务数据库。

## standalone 与 common

common 是默认安装及 SQL 测试模式，metastore 与 Master 独立进程。standalone 将相同 metastore Runtime 组装到 Master 进程，不创建另一套目录、Schema 或初始化逻辑；计算库仍为 C++17，格式适配仍为 C++23，统一使用 metadata-compatible C++ 编译器及标准库，并只链接一份 transport、模型与字节 I/O 基础库。

```sh
python3 scripts/prepare_dev.py --standalone-host
./build/standalone-host/lemo standalone 127.0.0.1:19090 runs/standalone \
  --master-managed-namespace business=local.default --master-frontend-role "$USER"
```

可用 --metadata-compiler 显式选择同一 C++23 工具链；不直接拼接另一个构建的对象或依赖。普通 common 构建不包含同进程宿主时，standalone 命令明确拒绝。standalone 启动输出 metadata 与 coordinator 地址，普通创建/导入及前端仍消费相同服务合同。ROOT/metastore 保存同一原生表状态；相同 ROOT 的第二个 standalone 实例被排他锁拒绝，不提供该模式的 HA。后台独立合并进程继续接收原 metastore 地址，不重新创建元数据角色。

当前 standalone 的统一工具链构建及同一仓库 standalone→common→standalone 切换验收仍在进行；以上源码组装不等于已完成运行验证。

## 构建与固定依赖

```sh
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --environment-only --prepare-timeout 2400 --metadata-compiler /opt/homebrew/opt/llvm/bin/clang++
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --build-only --metadata-compiler /opt/homebrew/opt/llvm/bin/clang++
python3 scripts/prepare_dev.py
```

- iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9`；源码 SHA-256 `cc571f795cadcd28d047956cb6468a344b9b8bdcbd4ca5b39c0a5a9fdda63d68`。
- Avro `3a207fa6e87c535b95eafca4cf5a6ef524d77df2`；源码 SHA-256 `058f3ba014be8cc4823b5e3e96a9309628a3f27548181bcea2a2f137ae67ddcd`。
- Arrow/Parquet 25.0.0：使用官方 PyArrow wheel 中的 C++ 头和共享库；各平台下载地址、SHA-256 固定在 `modules/catalog/service/arrow-wheels.json`。不加载 wheel 的 Python 扩展。
- Doris 参考固定为 `96abadcc8fd3887847b45ee3858e5e8e62907af8`（3.0.8-rc02）；最小管理流程及归属见 `modules/catalog/metastore/src/iceberg/catalog_manager.*`。
- 上游公共 API 使用 `ICEBERG_CXX20_COMPAT=ON`，库本身仍按 C++23 构建；不是 C++17 支持。SQLite/zlib/Snappy/zstd 为目标环境库，解析版本须随验证记录保存。
- macOS 必须配套 LLVM libc++、libc++abi **和 libunwind**，避免系统 `_Unwind_Resume` 与新异常运行库混用；独立构建已显式选择同套运行库并包含错误路径探针。基础公共模块在此构建中重新编译，不直接链接主构建的 C++17 静态库。
- 许可证、NOTICE 和来源见 [第三方记录](../../../modules/catalog/service/THIRD_PARTY.md)。不升级 DuckDB 或 PG。

首次没有匹配依赖包时需要编译第三方库；示例将单条准备命令期限设为 2400 秒，不改变测试期限。有匹配包时按完整内容校验复用，耗时取决于机器和存储。主构建不会隐式下载或编译 C++23 依赖。metadata 服务由上述 runner 选择独立准备和构建；主工程制品由 prepare_dev 准备，组合测试由 runner 登记，不依赖手工配置顺序。只有 macOS ARM64 是本次实际验证平台；Linux wheel/工具链配置不是已完成 Linux 运行验证。

## 启动和使用

初始化和启动前按[远端结果存储](../deployment/cluster.md#远端结果存储)设置仓库 URI 和访问环境。重启必须保留原仓库绑定和完整的 `data/`。

```sh
# 仅首次创建新 Catalog 时执行下一行，重启时跳过
.deps/test-runner/metadata-build/lemo-metadata init /absolute/store
.deps/test-runner/metadata-build/lemo-metadata 127.0.0.1:0 /absolute/store
```

标准输出返回 `metadata=HOST:PORT`。同一 root 只有一个进程持有服务锁，同一表的提交、放弃和回收在进程内串行裁决。不是 HA 或多主写服务。

建表 Schema 文件使用版本化内部协议的字段表示；例如两个可空 BIGINT 字段：

```text
2 1 "user_id" 0 0 0 1 2 "amount" 0 0 0 1
```

```sh
./build/test-runner/lemo metadata-create HOST:PORT local.default.orders create-orders /absolute/schema.txt
```

Catalog 服务仍提供原生元信息和提交 API；业务 SQL 必须通过常驻 master。TM 不执行 SQL。

在另一个终端启动 master。把 `HOST:PORT` 替换为元信息服务打印的地址，`ROLE` 替换为部署 PG 时使用的用户。

```sh
./build/test-runner/lemo master 127.0.0.1:19090 /absolute/master \
  --master-metadata-endpoint HOST:PORT --master-internal-table orders=local.default.orders \
  --master-frontend-role ROLE
```

按[集群部署指南](../deployment/cluster.md#启动与查询)启动并检查 Worker，再按[常驻 PG 指南](../deployment/frontend.md#一次部署常驻运行)初始化并启动 frontend，将来源 `orders` 绑定为 `business.orders`。

frontend 取得固定 Schema/head，提交时 master 按同一 Catalog revision 解析，不能静默改为 latest。PG 映射的 Schema 改变仍需要管理员同步并重新 PREPARE。

`--master-metadata-endpoint` 选择独立 Iceberg 服务；`--master-internal-table` 明确允许作为受管写入目标，服务还会复核内部 Catalog、managed 归属与原生表定义。只读注册使用 `--master-catalog-table`。

绑定已有输入后可执行：

```sql
INSERT INTO business.orders SELECT user_id, amount FROM business.input;
SHOW lemo.session_last_write_operation;
```

仅支持 writable autocommit、READ COMMITTED、目标顺序的完整列集合与精确类型。BEGIN 内写入、INSERT VALUES、RETURNING、ON CONFLICT 仍拒绝，已支持的业务 DDL 见本页相应章节。Describe 和普通 EXPLAIN 不产生写入，EXPLAIN ANALYZE INSERT 拒绝；同一 Portal 重复 Execute 只确认原提交，重新 EXECUTE PREPARE 是新操作。目标版本同时核对 table ID、metadata location、Catalog revision、Schema 和 Iceberg snapshot ID；snapshot ID 不等于目录 revision。

### PG 写入的持久交接与恢复

派发写入任务前，Master 先将不可变请求交给 Catalog，再按同一 operation/query 调用 TM 的 BeginWrite。保存请求不能证明 TM 已登记写入。首次 Begin 在目标校验通过后才登记写入。Schema 或分区规格校验拒绝时，TM 不会为该请求留下待处理写入。Worker 使用 DuckDB 生成带字段 ID 的 Parquet，并写入本次 Attempt 私有的候选路径。HDFS 路径可按后端配置使用原生直写或本地暂存后发布。Worker 只报告已确认关闭的文件及其 URI、行数、大小和 SHA-256。重试使用新的 Attempt 路径，CREATE 结果未知时保留原路径供回收流程核对。详见[受管写入与回收设计](../../design/managed-tables.md)。

Master 在终端写 Task 派发前向 TM 持久登记其规范 URI 和 Worker 注册身份。明确收到 Worker 未接纳的 Busy 后，可以用原注册身份为条件更新派发目标。收到并校验 Worker 的成功结果后，Master 将关闭证据及大小和摘要交给 TM，随后才允许该 Attempt 参与选择。Master 只选择完整 Attempt 集合，将描述同步保存到 Catalog，再调用 Seal/Commit；交接目录没有 Parquet 副本，也不从 Worker 下载 payload。TM 校验规范目标路径、操作/Query 身份、大小与 Parquet footer 的 Schema/字段 ID/行数/统计，以原生 Iceberg 事务提交 manifest、manifest list 和快照。HDFS 和受限 S3 的普通数据文件按对象身份和 footer 验收，本地仓库还会重新计算完整文件的 SHA-256。各后端的[验收范围](../../design/managed-tables.md#写入封存与回执)不同。本地仓库要求各 Worker 可访问同一文件系统路径。

一次 Seal 最多包含 10,000 个文件。选中清单按实际持久化编码计最多 1 MiB，完整 protobuf 请求最多 8 MiB。Master 在发送前检查，TM 在读取 footer 或登记选中对象前拒绝超限。Worker 可能已写完候选文件。超限时可按原 operation 放弃，缩小单次写入范围后重新提交。服务端恢复所需的 `data/sealed-writes/` 随 Catalog 数据库一起保留，详见[写入封存与回执](../../design/managed-tables.md#写入封存与回执)。

断连或收到 `08007` 后保留原 operation 和恢复记录。使用过显式 PG 操作 ID 时，先[只读查询写入回执](#pg-断连后查询写入回执)。已有提交回执就按该结果处理。查不到登记时，先核实原请求是否仍在途中，避免重复执行 SQL。

Begin 已确认、尚未进入 Publication 时，如果执行失败或取消，Master 等待本地执行退出并核实参与执行的 Worker 已关闭查询，再按原 operation 自动放弃。放弃回复未知时有界重试一次。未确认退出或放弃时，保留恢复记录。进入 Publication 后，取消或服务退出都不能证明提交已回滚。提交回复未知时，适配器按原身份重试一次 Commit，仍无法确认时返回 `08007`。明确的提交版本冲突返回 `40001`。

管理员按目的选择下表中的一条命令，**不要依次执行**。将 `HOST:PORT` 替换为原元信息服务地址，用 `catalog:OPERATION` 指定 Master 错误消息中的原操作 ID。

| 命令示例 | 前提与影响 |
|---|---|
| `./build/test-runner/lemo metadata-resume-job HOST:PORT catalog:OPERATION` | **继续原提交**。未完成的写入须有原请求与完整选中清单。重放 Begin 并查状态，仅在 `preparing` 时封存清单。cluster 终态清单压缩后只允许确认已提交的原回执，其他缺清单请求拒绝，不重算 SQL |
| `./build/test-runner/lemo metadata-abort-job HOST:PORT catalog:OPERATION` | **放弃未提交的写入**。要求 TM 已登记该操作。读取原请求，无需选中清单。TM 对账后尝试放弃并登记待回收对象。已提交操作不能放弃 |
| `./build/test-runner/lemo metadata-reclaim-job HOST:PORT catalog:OPERATION` | **放弃并立即尝试回收**。同样会尝试放弃原写入，随后对已记录大小和摘要的对象检查读取保护、核对内容并尝试删除。即使回收报错，写入也可能已被放弃 |

[恢复入口](../../../modules/query/integration/src/write/metadata_execution.cpp)按原操作目录加锁。不要改写清单、迁移到其他 Catalog 或按目录扫描删除文件。未确认关闭的 Attempt 仍需保留证据，普通 SELECT 的结果租约不授予表文件所有权。Master 重启不会自动接续查询或完成写入。服务端对账与清理规则见[提交状态核对](../../design/managed-tables.md#managed-write-reconciliation)。

### PG 单表 COW DELETE

`DELETE FROM business.orders WHERE user_id = 42` 在可写 READ COMMITTED 自动提交中支持单张无分区受管 Iceberg v2 表。谓词为一个 BIGINT 列与整数常量的等值比较。PG 检查目标 DELETE 权限及谓词列 SELECT 权限。该入口要求基准快照使用当前 Schema，并拒绝 delete files。

TM 从固定基准快照按等值条件筛出可能命中的 Parquet 文件。Worker 在该文件集合内保留谓词结果为 false 或 NULL 的行。TM 使用原生 OverwriteFiles 在一次快照提交中移除候选旧文件并加入保留行文件。`write.delete.mode` 默认为 `copy-on-write`，此入口拒绝其他模式。`write.delete.isolation-level` 默认为 `serializable`，检查基准后可能命中的新增及删除文件。`snapshot` 保留并发追加，仍检查并发 delete files；实际替换时，被替换文件必须仍在当前快照中。零匹配提交持久回执，但不推进表头。已固定的旧读者仍能读原数据。

首次使用需要带 DELETE Portal 支持的 PG 构建。可在写入前设置客户端操作 ID，按下一节查询结果。回执及命令标签的行数是实际删除数。

### 手动合并 Parquet 小文件

```sh
lemo cluster-rewrite-files MASTER PRINCIPAL SOURCE OPERATION [--partition BIGINT] FILE FILE [FILE ...]
```

`SOURCE` 是 Master 注册的受管表名。无分区表可指定同一固定快照内的文件。受管 identity 和 day 布局可指定同一分区内的文件，包括 NULL 分区。TM 从固定基准中的文件归属推导分区，拒绝跨分区输入，并校验新文件仍属于原分区。多字段规格要求全部分区值一致，不能只核对首字段。仅单列 BIGINT identity 可用 `--partition BIGINT` 附加数字范围约束。传入当前快照中 2 到 32 个不同 Parquet 文件的原始路径，合计最多 64 MiB。命令以一个 Worker 任务写出一个新文件，返回提交的 metadata URI 与写入行数。输入被并发替换时返回 `40001`。若提交结果未知，使用原操作的恢复参数 执行 `metadata-resume-job`。每个新操作使用独立操作 ID。

分区表可先预览，再执行固定文件组：

```sh
lemo metadata-preview-rewrite METADATA CATALOG.NAMESPACE.TABLE --automatic > rewrite.preview
lemo cluster-rewrite-files MASTER PRINCIPAL SOURCE OPERATION --preview rewrite.preview
```

`--automatic` 对无分区及受管 identity、day 布局沿用自动选择策略，最少两个文件、目标 64 MiB，范围仍固定到返回的文件集合；BIGINT 也可用数字替代该选项，沿用显式分区预览。数字预览从当前固定快照按文件大小、路径升序选择一个文件组，仅计入有数据且不带 delete files 的 Parquet 文件。单文件最多 32 MiB，整组 2 到 32 个文件、最多 64 MiB；凑不齐两个文件时返回空组。输出包含基准 metadata URI、快照绑定以及文件路径、大小和行数。预览不建立读取事务；执行用原绑定建立读取事务并提交原文件集。已过期的基准需重新预览，任何已被替换的输入文件会使操作冲突；期间追加的文件继续保留。

数据文件合并可以直接按表和操作 ID 查状态或恢复：

```sh
lemo metadata-rewrite-status METADATA CATALOG.NAMESPACE.TABLE OPERATION
lemo metadata-resume-rewrite METADATA CATALOG.NAMESPACE.TABLE OPERATION
```

已登记操作返回 `preparing`、`ready`、`committing`、`committed`、`conflict` 或 `aborted`。未登记返回 `unknown`。恢复对已封存输出继续提交，对已提交操作返回原回执，对尚未封存的操作返回原状态。确认的冲突保留原因。重复提交复用操作 ID 会被拒绝，可用原 ID 查询。

受管 Iceberg 自动合并默认开启，轮询 `--master-internal-table` 注册的表和 `--master-managed-namespace` 映射中的表。默认选取 Master 授权角色中字典序最前的角色（无显式角色时为 `postgres`）。`--master-auto-rewrite-target SOURCE,PRINCIPAL` 可指定只处理一张表并选择授权身份。`--master-auto-rewrite-enabled off` 停止创建新合并。Master 定期请求 TM 从当前快照按文件大小选择一组候选；分区归属从 manifest 自动推导，包括 NULL 分区。策略适用于现有受管写入路径支持的表布局。未达到 `--master-auto-rewrite-min-files`（默认 4）时，只有达到目标大小的 75% 才触发。候选文件不得超过目标大小的 75%，组输入不得超过 `--master-auto-rewrite-target-bytes`（默认及上限 64 MiB），组至少有两个文件。旧配置格式仍可恢复已有部署。

`--master-auto-rewrite-mode independent` 是默认模式，由 Master 启动和监督同机选表进程。`--master-auto-rewrite-mode embedded` 在 Master 内执行同一套选表逻辑。切换模式时重启 Master 并保留原 Master 根目录，既有待办会按原 operation ID 恢复。

`--master-auto-rewrite-resource-percent` 默认为 10。Registry 对登记的后台 Attempt 按可调度 Worker 总槽位向下取整，在派发时检查全局额度，前台任务优先派发。容量缩小时已有 Attempt 完成后释放额度。`--master-auto-rewrite-interval-ms` 默认 10000 毫秒。`--master-auto-rewrite-bytes-per-second` 默认 8 MiB/s，按每次计划读取的压缩字节数推迟下一轮派发。此值描述计划读取的节奏，实际 HDFS 瞬时速率由任务与存储共同决定。

每个 Master 最多跟踪一组。提交前将 `auto-rewrite.pending` 持久保存在 Catalog，重启后继续按原操作 ID 查询和恢复。已登记但尚未封存的操作等待原 Worker 退出证明。TM 确认放弃后按新快照重新预览。Master 重启后，尚未登记且无交接日志时重新预览。交接日志已落盘时先由 TM 裁决，迟到的 BeginWrite 被拒绝。无法确认退出时保留原待办。关闭新合并后，仍按原表映射和操作 ID 收尾已有待办。

### PG 单表 COW UPDATE

`UPDATE business.orders SET amount = 0.00 WHERE user_id = 42` 沿用 COW DELETE 的单表、无分区、受管 Iceberg v2、可写 READ COMMITTED 自动提交和 BIGINT 等值范围。只允许给一个非谓词列赋类型匹配的常量。PG 检查目标列 UPDATE 和谓词列 SELECT 权限。 UPDATE 读取自己的 `write.update.mode` 和 `write.update.isolation-level`，默认值及冲突规则与上述 COW DELETE 一致。

Worker 对候选文件逐行更新，保留未命中行和原总行数。内部 BOOLEAN 匹配标记在 Parquet 写入前移除，计数只取选中 Attempt，随封存文件记录持久化。TM 在提交时核对输入输出总行数相等，在原子提交中保存实际命中行数。赋相同的值仍计入命中行。没有匹配时保存 `UPDATE 0` 回执，表头保持原版本。PG、Master、TM 和 Worker 须使用配套构建，派发按[当前 Task 协议](../../reference/protocols/task.md)核对。

### PG 断连后查询写入回执

客户端为每次受管 Iceberg INSERT、显式分区覆盖、COW DELETE 或 COW UPDATE 生成并保存一个全新的 128 位随机操作 ID，编码为 32 个小写十六进制字符。在同一连接上分别发送 SET 和写入语句，使用独立的自动提交请求。写入完成或收到错误后，执行 `RESET lemo.query_write_operation_id`，或者为下一条写入设置新的 ID。

```sql
SET lemo.query_write_operation_id = 'f61207ecdff040c8a243d570152d91ee';
INSERT INTO business.orders SELECT user_id, amount FROM business.input;
RESET lemo.query_write_operation_id;
```

断连后，使用原 PostgreSQL 实例、数据库与有效角色重新连接，查询原 ID。

```sql
SELECT pg_catalog.lemo_write_receipt('f61207ecdff040c8a243d570152d91ee')::jsonb;
```

返回的 `state` 为 `committed` 时，`receipt` 包含原操作 ID、表身份、提交的 metadata 位置、行数和 catalog revision。INSERT 返回选中输出的总行数，COW DELETE 返回实际删除数，COW UPDATE 返回命中数。行数与 revision 在 JSON 中使用十进制字符串。未改变表头的操作返回原 revision。零行分区覆盖可能清空旧数据，不能只按输出行数判断表头是否变化。状态 `preparing`、`ready` 和 `committing` 表示 TM 已登记操作且尚无提交结论，`aborted` 表示 TM 已确认放弃。`unknown` 表示当前身份下查不到登记，原请求仍可能尚未到达 TM，不能据此重发 SQL。查询不会变更事务状态，且不会下载文件或读取当前表头。

接入 Catalog 的 cluster 使用[PG 目录来源及稳定角色编号](../../design/frontend.md#cluster-目录恢复)和显式 ID 派生 TM 操作身份。local 继续使用 PG 系统标识、数据库 OID 和有效角色 OID。其他获准访问 Master 的有效角色使用同一个客户端 ID 时查询到 `unknown`。未获准的角色会收到授权错误。已登记 ID 不能用于新写入。该入口需要支持此协议的 PG frontend、Master 和 TM；升级已有 frontend 后由 `pg_frontend.py start` 注册函数。普通写入仍可省略 SET，沿用 backend 自生成的操作 ID 和管理员恢复入口。

### HDFS 内表 warehouse

受管 HDFS 表的写入登记 RPC 使用至少 10 秒的客户端时限。Master 派发前登记和关闭确认保留调用方更长的时限，Worker 登记上传意图及绑定 inode 使用 10 秒。这给元数据库的 5 秒等锁窗口及远端身份核对留出时间。超时后仍按原有流程处理结果未知的请求，不推断登记失败，也不改变 Task 重试次数、查询期限或提交规则。

对全新、独占的服务 ROOT 配置：

```sh
export LEMO_METADATA_WAREHOUSE_URI=hdfs://warehouse/lemo-tables
export LEMO_STORAGE_HDFS_RPC_ENDPOINT=192.0.2.10:8020
export LEMO_STORAGE_HDFS_AUTHORITY=warehouse
export LEMO_STORAGE_HDFS_USER=writer
# 仅首次创建新 Catalog 时执行下一行，重启时跳过
.deps/test-runner/metadata-build/lemo-metadata init /absolute/metadata-state
.deps/test-runner/metadata-build/lemo-metadata 127.0.0.1:9100 /absolute/metadata-state
```

HDFS warehouse 与 Master、Worker 的扫描使用同一个 `LEMO_STORAGE_HDFS_READ_BACKEND`。默认 `libhdfspp` 路径用 Hadoop 3.4.2 C++ SDK 查询状态、读取、确认关闭与非递归删除，用固定原生 writer 进行独占创建并等待关闭。通过 `python3 scripts/run_tests.py --tests metadata_runtime --with-hdfspp --with-hdfs-writer --prepare-only` 准备带原生 warehouse 的 TM，runner 单独为 TM 的工具链和 Protobuf 准备 SDK。显式选择 `webhdfs` 时用 `LEMO_STORAGE_HDFS_WEB_ENDPOINT` 指定 HTTP endpoint。两种方式使用同一个逻辑 warehouse URI。

Catalog SQLite、操作回执和读取保护在本地 `ROOT/data/`，标准 metadata JSON、Avro manifest/list 及 Parquet 在 HDFS。warehouse URI 写入不可变 `data/warehouse.txt`。重启须提供相同的 `LEMO_METADATA_WAREHOUSE_URI`，缺失或指定不同位置会拒绝启动。旧服务 ROOT 不接受通过新增配置静默迁移；HDFS 前缀必须由该服务独占，不能由多个 Catalog 实例或其他写入者共享。一个服务只映射一个 authority；当前支持 Simple user。

TM 的 HDFS 身份须能在 warehouse 前缀直接创建并读回 `.lemo-gc-namespace-*` 标记。首次封存带 inode 的文件时建立标记。保留本地 ROOT 的 `hdfs-gc-namespace` 及原 HDFS 标记，并将服务恢复到原 HDFS 命名空间。标记缺失或不匹配时，带绑定的 Seal、Commit 或回收会暂停，避免把另一命名空间的 inode 当成本地对象。

Worker 配置同一 HDFS namespace 和所需写入身份，直接 CREATE 表的候选数据文件，也直接读取计划中的规范 `hdfs://` 文件。Master 无需数据路径可见性；TM 仅读取状态和 footer 并发布格式元信息。TM 的[临时缓存](../../design/managed-tables.md#远端仓库的本地缓存)用于原生库所需的 metadata/Avro 和位置删除文件校验。普通数据文件不为提交暂存完整 Parquet，缓存路径不会写入标准元信息。

启用未分区内表的原生 HDFS 写入时，在 Master 设置 `LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND=native`。Master 与 Worker 使用同版本，参与派发的 Worker 统一使用编入原生 HDFS writer 的构建，并设置同一 warehouse 的 `LEMO_STORAGE_HDFS_RPC_ENDPOINT`。分区表沿用 Worker 侧的 `LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND=native` 设置。

Worker CREATE 不覆盖且不自动重发；成功关闭后才上报候选描述。响应未知的 Attempt 不提供可选描述，后续 Attempt 使用另一条路径，未知对象不会被认领或自动删除。TM 的封存事务按精确 URI 标记胜者与落选者，并将已关闭的落选对象登记到持久回收队列。封存后迟到的关闭确认也可入队。明确放弃的操作仍可用 reclaim；已提交操作不得放弃。WebHDFS 状态解析目前限制整数在 2^53−1 内，超出明确拒绝。

机制依据为固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 FileIO/InputFile/OutputFile 和关闭错误传播，以及 Iceberg 1.10.0 `HadoopOutputFile.create` 的不覆盖语义与 `TestHadoopFileIO` 的存在性/删除合同；原生路径通过 Hadoop SDK 读取文件状态、块位置和关闭状态，并通过现有原生 writer 执行独占 CREATE。WebHDFS 兼容路径沿用 Hadoop 3.4.2 CREATE 的两阶段重定向和非递归删除。未引入生产 JVM、libhdfs 或另一套 Parquet/Avro 编码器；未运行上游测试。

元数据发布采用原生 FileIO 的完成边界：本地生成并同步 metadata JSON/Avro 后，记录源文件大小和 SHA，远端使用 `CREATE(overwrite=false)`，确认关闭后仍由原生事务和 Catalog CAS 发布表头。WebHDFS 收到 201 表示关闭成功。原生 writer 以成功的 close 响应确认。成功关闭后无需整份回读计算 SHA。原子不覆盖由 HDFS CREATE 保证，预先 GETFILESTATUS 无法消除创建竞争。远端独立读取时的身份/内容校验、Seal 对数据文件的校验和 reclaim 前的完整摘要比对仍保留；本地 SHA 是所发送内容的所有权证据，不宣称为逐次远端回读结果。存储成功关闭后的内容完整性依赖受管 HDFS 的原生写入/校验合同；不适用于会在返回成功后改写对象的非合同后端。

依据为 Iceberg 1.10.0 [HadoopOutputFile.create](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/hadoop/HadoopOutputFile.java)、[HadoopStreams.HadoopPositionOutputStream.close](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/hadoop/HadoopStreams.java) 与 `TestHadoopStreams.closeShouldThrowIOExceptionWhenInterrupted`（S3 中断关闭专用，非 HDFS 运行证据）、`TestHadoopFileIO.testFileExists`，以及 Hadoop 3.4.2 [WebHdfsHandler.onCreate](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/datanode/web/webhdfs/WebHdfsHandler.java) 和 [HdfsWriter.channelRead0/releaseDfsResourcesAndThrow](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/datanode/web/webhdfs/HdfsWriter.java)：输出流与 DFSClient 关闭成功后才发送 201；关闭异常传播失败。lemo 以现有 WebHDFS 字节适配这一语义，不引入 JVM 或改变 Catalog 权威。响应失败/丢失不会借助文件存在性认领结果、不自动重发同一 CREATE、不确认所有权、不发布表头；恢复仍使用原操作身份，由原生库产生新候选，旧未知对象保守保留。未运行上游测试集。


### S3 内表 warehouse

新服务 ROOT 可设置 `LEMO_METADATA_WAREHOUSE_URI=s3://BUCKET/独占前缀`；本地数据库、操作回执和读取保护保持原位置。S3 前缀须由该服务独占，支持未版本化对象；检测到版本 ID 时拒绝，不能切换仓库位置或绕过原表身份。metastore、Master 和 Worker 配置同一端点、region 及凭证，扫描仍需要固定 httpfs/Avro 扩展。`LEMO_STORAGE_S3_ENDPOINT`、`LEMO_STORAGE_S3_URL_STYLE`、`LEMO_STORAGE_S3_SSL_ENABLED` 和 AWS 凭证环境沿现有存储适配。自定义端点的回收要求已验证条件 DELETE，并显式设置 `LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED=true`；未资格确认时拒绝删除，不退回无条件删除。

Worker 在原上传清单登记后，复用 DuckDB/httpfs 字节发布，不重编码 Parquet。沿现有适配限制，每个候选文件最大5 GiB。表格式元信息使用原 C++23 字节发布适配和条件 PUT；元信息服务不执行 SQL。PUT/CompleteMultipartUpload 使用 `If-None-Match: *`，失败或未知不自动重放同一路径、不删除未知对象，重试使用新的 Attempt 路径。元信息服务按稳定 HEAD 的长度/ETag 和条件 Range 验收 footer；命名空间标记与固定身份继续围栏 Seal/Commit/GC。S3 没有 HDFS inode 或 lease，不调用其接口。

已提交数据的回收核对持久命名空间及所确认的对象身份，并用 `If-Match: ETAG` 条件删除；没有身份绑定的元信息及放弃对象按原大小/SHA核对后条件删除。存储/权限错误不表示不存在，身份变化保留待处理。Unknown 上传候选沿原派发清单和持久胜负状态核验；观察到一次缺失不证明迟到 PUT 不会出现。

机制参考实读 Iceberg 1.10.0 `S3OutputStream.close/completeMultiPartUpload/abortUpload` 和 `TestS3OutputStream` 的单次/分段上传、失败与 staging 清理，以及 AWS [条件写入](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)和[条件删除](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)。保留标准关闭完成/失败传播语义；生产仍使用已有 DuckDB/httpfs 与 C++ 字节适配，不引入 Java S3 SDK；Lemo 的条件创建、命名空间所有权和 Unknown 围栏比上游通用 FileIO 更严格。上游测试未执行。当前本项目运行证据覆盖私有 Moto 上的无分区导入、存储已接受后的失败回复/新 Attempt、删除输入后的查询和条件 purge；不代表真实 AWS、所有兼容端点或其他写入模式均已运行验收。

## Catalog 首期管理（C03）

Catalog 和 TM 仍在同一个 `lemo-metadata` 进程，使用同一 SQLite 数据库；管理回执单独存于 `ice_management`，不改写 TM 操作状态。目录管理旧消息保持兼容；读取获取新增预期表身份字段，需要客户端与服务配套升级。新增管理命令也需要配套新服务。

```sh
./build/test-runner/lemo metadata-catalog HOST:PORT list
./build/test-runner/lemo metadata-catalog HOST:PORT create analytics create-analytics
./build/test-runner/lemo metadata-catalog HOST:PORT describe analytics
./build/test-runner/lemo metadata-namespace HOST:PORT create analytics sales create-sales owner=finance
./build/test-runner/lemo metadata-namespace HOST:PORT replace analytics sales set-properties owner=data 'comment=monthly facts'
./build/test-runner/lemo metadata-namespace HOST:PORT list analytics
./build/test-runner/lemo metadata-namespace HOST:PORT describe analytics sales
./build/test-runner/lemo metadata-create HOST:PORT analytics.sales.orders create-orders /absolute/schema.txt
./build/test-runner/lemo metadata-tables HOST:PORT analytics sales
./build/test-runner/lemo metadata-describe HOST:PORT analytics.sales.orders
./build/test-runner/lemo metadata-exists HOST:PORT analytics.sales.orders
./build/test-runner/lemo metadata-namespace HOST:PORT create analytics empty create-empty
./build/test-runner/lemo metadata-namespace HOST:PORT drop analytics empty drop-empty
./build/test-runner/lemo metadata-catalog HOST:PORT create scratch create-scratch
./build/test-runner/lemo metadata-catalog HOST:PORT rename scratch renamed rename-scratch
./build/test-runner/lemo metadata-catalog HOST:PORT drop renamed drop-scratch
```

`replace` **整体替换** Namespace 用户属性，不是增量合并；不传属性即清空。内部 `exists` 和影响存储位置的 `location` 不允许设置。Catalog 描述包含稳定 ID、名称、固定类型 `sqlite-iceberg`、warehouse、配置版本和 managed 标志；不支持配置任意外部连接器。配置版本在 Catalog 改名时递增。最后一个 Catalog 不允许卸载，避免服务重启隐式重建默认目录。Catalog 有 Namespace、表或事务证据时拒绝改名/卸载；Namespace 有表或读写证据时拒绝删除，无级联操作。

所有新增管理变更需要显式 operation ID，其在该服务 root 内全局唯一，与 TM 的按 Catalog 作用域操作 ID 分离。成功变更与规范化请求在同一 SQLite 事务持久化；成功回执永久保留。同身份同参数返回 `ok`，不会重新应用已完成变更；同身份不同参数返回 Conflict。即使对象后来已被改名或卸载，重放也只确认原成功。提交结果未知时按原请求重放；失败请求不产生成功回执。旧 `metadata-rpc catalog-create/catalog-rename/catalog-drop` 命令已不再提供；管理使用携带 operation ID 的类型化 API 或上述 `metadata-catalog` CLI。`metadata-rpc` 仍是读取事务和表写入操作的本地解析入口，不是通用文本网络协议。

名称大小写敏感，每段 1—128 个 ASCII 字母、数字、下划线或连字符。客户端 `resolve_metadata_table` 和表 CLI 支持 `TABLE`、`NAMESPACE.TABLE`、`CATALOG.NAMESPACE.TABLE`；默认 `local/default`，C++ 调用者可显式指定默认值。不支持 SQL 引号、带点名称或多级 Namespace。服务端接收结构化完整名称；PG 仍按自己的规则处理 SQL 标识符。旧建表自动创建缺失 Namespace 的行为保留。

CLI 输出为带引号的内部字段表示：Catalog 为 `id name type warehouse configuration_version managed`；Namespace 为 `catalog name properties`；表描述为 `catalog namespace name table_id format ownership metadata location revision snapshot schema_id schema`。属性采用 `count key value...`；Schema 采用既有版本化字段编码。C++ 应使用 `MetadataCatalog`、`MetadataNamespace`、`MetadataTableInfo`，不解析 CLI 文本。

`describe_table` 不固定读取、不新增 pin、不规划 manifest 或访问数据文件；返回当前表头对应的 Schema、revision、snapshot 等观察信息，受管内表执行时仍须通过 TM 只读事务取得固定快照。列举不存在的 Catalog/Namespace、描述不存在的对象返回 NotFound；合法 Catalog 中表不存在（含 Namespace 不存在）时 `table_exists` 返回 false。新管理重名/非空/身份冲突返回 Conflict，格式错误返回 Validation，存储失败返回 IO，管理 COMMIT 或提交后缓存刷新结果不确定返回 Unknown。表描述的 `ownership` 区分受管内表与外部表。外部 Iceberg 的固定快照读取和 Hudi 的元信息限制见[外部目录指南](external-catalog.md)。

## 持久化、原子提交与恢复

数据库以 `ice_*` 表为唯一新权威；不再向旧 `tables/snapshots/write_intents` 双写。服务检测到旧权威表会在任何执行/回收之前拒绝启动并保留证据，需显式迁移到新目录。旧 Catalog 存储及现行内部表引用保护继续保留；旧 Iceberg 的 `resume-write`、`reclaim-local`、`reclaim-s3` 已退役，不会自动切换为新 TM，日志和数据按[退役合同](../../reference/file-publication.md#旧-iceberg-恢复接口退役)保留供人工核对。文件式 `metadata-resume`、`metadata-abort`、`metadata-reclaim` 也已退役；服务端事务和类型化 API 保留。

`BeginWrite` 固定 operation/query、稳定 table_id、基准 metadata、Schema 和操作语义。请求采用规范化完整内容匹配；同 operation 不同内容拒绝。`SealSelectedFiles` 固定精确文件集合和 Attempt 身份，Worker 已关闭文件且 TM 验收其精确描述后才进入 ready。master/CLI 保存原始请求和选中集合为同步的不可变恢复记录。

元信息事务 API 可为当前支持的受管 identity 或 day 规格指定明确的覆盖值及 NULL。day 使用 DATE 编码。类型化范围设置 `overwrite_values.source_id` 和 Iceberg 单值编码的 `values`，RPC 为 `partition_values_overwrite`，缺失 value 表示 NULL，存在的空 bytes 表示空字符串或空 BLOB。调用方设置 `overwrite=true`，旧 BIGINT 接口使用 `overwrite_partition` 指定单值，或使用 `overwrite_partitions` 指定互异值集合，仍通过 Begin、完整 Attempt Seal、Commit 和原身份重放执行。类型化 RPC 的字段分别为 `partition_overwrite.value` 和 `partition_set_overwrite.values`。实际 Schema ID 放在所选载荷内，外层 `schema_id` 设为 `-1`。目标分区没有输出时清空其已有数据。全部目标已无文件且输出零行时返回已验证版本的持久回执，snapshot 和 revision 保持原值。支持范围与冲突条件见[显式分区覆盖设计](../../design/managed-tables.md#显式分区覆盖)。

PG 显式分区覆盖使用一条可写 READ COMMITTED 自动提交语句，目标为单个受管单列 identity 或 day 分区表。保留名称 `lemo_overwrite_partitions` 的 CTE 声明目标集合，SELECT 沿用普通 INSERT 的列映射与权限检查，覆盖另要求目标表的 DELETE 权限。

```sql
WITH lemo_overwrite_partitions AS (VALUES (1), (-2))
INSERT INTO business.orders
SELECT user_id, amount FROM business.input WHERE user_id = 1;
```

集合接受 1 到 10000 个互异的字面量及 NULL，支持普通列已开放的 identity 类型。日期、时间、UUID、BLOB 等使用对应的显式类型声明；必要的数值转换必须精确。不同类型遵守同一覆盖流程，浮点值按 Iceberg identity 区分正负零，NaN 指定其独立分区。此例替换分区 1，并清空没有输出的分区 -2。输出落在集合外会拒绝提交。全部目标已空且输出零行时返回原表版本的持久回执，命令标签为 `INSERT 0 0`。同分区冲突返回 `40001`，回执未知时沿原 operation 恢复。

对 day 分区表，可用 `WITH lemo_overwrite_partitions AS (VALUES (DATE '2026-11-19'), (NULL))` 配合同一 INSERT SELECT，替换指定日期和 NULL 分区。日期使用显式 DATE，TIMESTAMPTZ 的日期以 UTC 为准。

普通写入依次经过 `preparing → ready → committing → committed`。SqlCatalog 调用自定义 CatalogStore 时，在一个 SQLite `BEGIN IMMEDIATE` 事务内核对身份、预期 head 和写入条件，原子更新表头与回执。后续提交不会掩盖旧操作的回执。无表头变化的成功操作也会保存回执。

SQLite COMMIT 出错或网络响应丢失时，保留原请求与候选，先核对回执。服务端在满足独占与串行条件后可将未发布的 `committing` 对账回 `ready`。详见[状态转换和放弃条件](../../design/managed-tables.md#managed-write-reconciliation)。该规则不适用于任意外部远程 Catalog。

文件式 `metadata-resume`、`metadata-abort`、`metadata-reclaim` 无论参数是否完整，均在解析服务地址、读取作业文件或发送 RPC 前明确拒绝。当前受管 SQL 写入由 Master 生成作业记录，使用 `metadata-resume-job`、`metadata-abort-job`、`metadata-reclaim-job` 按原 operation 恢复。旧恢复目录仍按原事务身份核对。

服务端 `WriteStatus`、`CommitWrite`、`AbortWrite`、`ReclaimWrite`、`BeginWrite` 和 `SealSelectedFiles` 及对应类型化 C++ API 保留，`metadata-rpc` 仍可解析本地事务命令并调用这些方法。提交结果未知时，调用方须使用原始请求和 operation ID 先查询状态，再按原请求处理；不得重新计算或生成新身份盲目追加。服务端已有回执可确认原结果，ready 状态使用已持久封存的数据；preparing 且无完整选中集合时不能直接提交。服务提交成功后即使描述或回包失败，结果仍以持久化回执为准。

append 允许在基准读快照之后追加，由上游处理其提交冲突。全表 overwrite 在目标校验和 SQLite 发布事务内都要求原请求的基准 head 未变，并显式配置上游冲突校验。同表提交、状态确认、放弃与过期发布按表串行。不同表的读写执行使用独立 HDFS 会话，目录注册变更仍需独占目录锁，SQLite 发布仍共享写事务，RPC 执行线程仍有容量限制。已提交写入不能再放弃或回收。

内部 RPC 使用受信任集群内的类型化 `Metadata` gRPC 服务，不使用 `LEMO_METADATA` 文本信封。客户端将明确的服务错误映射为 Validation/Conflict/NotFound/IO/Unsupported/PermissionDenied 等领域分类，传输未知结果仍按原操作身份核对；准确映射见[传输契约](../../reference/protocols/transport.md)。它不是 Iceberg REST Catalog 协议或公网鉴权入口。

## 读取保护与回收

调用方使用 `begin_read_transaction(table, transaction_id, revision, expected_table_id)` 开始单表只读事务，返回的 MetadataRead 只含 transaction ID、固定版本、Schema 和文件。调用方在获取前保存预期表身份；相同活跃事务、相同原身份和来源重放返回原版本，即使名称已删除或被新表复用；指定不同版本、不同表或重用终态身份均拒绝。事务与内部保护在同一 SQLite 事务中登记，pin ID 由 TM 私有生成，不通过客户端或协议暴露。

`commit_read_transaction` 和 `abort_read_transaction` 结束事务，TM 原子记录终态并解除该事务的内部保护；同终态重放幂等，未知身份、表不匹配和冲突终态拒绝。结束一个事务不会解除其他事务对同一版本的保护。事务调用方必须先结束其读取，网络回复不确定时沿原 transaction ID 重放，不能另建身份认定前次失败。

管理命令使用 `metadata-rpc ENDPOINT 'begin-read "CATALOG" "NAMESPACE" "TABLE" "TRANSACTION_ID" REVISION "EXPECTED_TABLE_ID"'`，结束时使用 `commit-read` 或 `abort-read`，参数仍为同一表和 transaction ID，不带 revision。描述接口不开始事务。

resident 执行适配在 Catalog 的 `data/read-scopes/` 中先持久保存读取身份，再向 TM 获取固定来源。派发前登记实际 query ID 与 Worker endpoint/incarnation；本地执行和全部 Worker 确认退出后自动结束事务。收尾失败进入持久 pending，Master 重启沿原身份恢复；draining、成员消失、Worker 身份变化或超时均不能解除保护。日志损坏或元信息 endpoint 变化时拒绝恢复。停服留下的 pending 可在下次启动继续处理。

获取失败使用 `CancelReadAcquisition`：未知身份也持久写入 aborted 围栏，阻止迟到 Begin；已有 committed 终态不能取消。管理命令为 `metadata-rpc ENDPOINT 'cancel-read "CATALOG" "NAMESPACE" "TABLE" "TRANSACTION_ID"'`，仅可在确定读取已退出后使用。原 `abort-read` 对未知身份仍拒绝。

单表查询的直接 BIGINT 列等值常量可以携带稳定字段 ID 进入固定快照的 Iceberg 文件规划。Worker 仍执行原 SQL 谓词。写入验收从已读取的 Parquet footer 提取完整 BIGINT 上下界，使用 Iceberg 原生编码保存到 manifest。任意非空 row group 缺少有效上下界时，该列省略文件边界。旧文件继续按可用统计规划。

没有日志交接证据的旧 `resident-tx-*` 活跃保护继续保留，不自动迁移或解除。单表读取不提供多表一致快照，不向计算计划或 Worker 传递 transaction ID/pin；通用执行组件只传递生命周期事实。客户端、生成协议和服务需配套更新。

resident 的绑定、准备和执行前描述刷新只读取元信息，不开始事务或扫描数据清单。内部表的快照过期与已提交文件清理通过下述持久维护入口执行；广泛 orphan 扫描仍关闭。客户端崩溃或无法确认退出的读取继续保留保护。

显式 reclaim 仅删除 aborted 操作拥有、且大小/SHA-256 匹配的已确认对象；未确认的预留、Unknown、committed 操作和仍有读取引用的对象不能回收。所有权记录保留作为永久身份围栏，重复回收幂等。不能通过注册目录对象获得任意第三方文件的删除权限。Catalog 改名与卸载仅开放给没有 Namespace、表和事务证据的空目录；新管理回执永久保留。非空改名仍拒绝；内表删除使用下述独立维护接口。

### 终态本地资源回收

SQLite 的写入回执或持久 aborted 状态是私有材料回收的前提。提交确认、回执重放及放弃会尝试删除 `validated-writes` 下归属该操作的 sidecar、UUID Avro 和临时 Avro，随后回收 `sealed-writes` 中的封存日志。清理失败记录 `validation_cleanup_pending`，原提交结果和待清理记录可继续重放。重启继续清理未完成的终态操作，成功后 SQLite 保留集合摘要和行数。未终结操作保留恢复材料，清理仅使用精确身份和持久终态，详见[写入封存与回执](../../design/managed-tables.md#写入封存与回执)。

显式读取事务结束时，在同一 SQLite 事务中删除其 pin 行并保存 committed/aborted 终态；失败则两者一起回滚。终态事务身份保留，重复结束幂等，冲突结束及同 ID 重新开始仍拒绝。服务启动仅收缩旧格式中已经 released 且存在终态事务的 pin 行，不释放活跃读取。执行入口按上述作用域自动结束；历史版本保留、快照过期和文件 GC 由下述维护入口管理；广泛 orphan 扫描仍未开放。

机制核对固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Transaction::Commit/FinalizeUpdates`、`ExpireSnapshots::Finalize`、`FileCleanupStrategy::DeleteFiles` 与 `expire_snapshots_test.cc` 的 `ApplyDoesNotDeleteBeforeCommit`、`CommitStateUnknownPreservesExpiredFiles`、`DeleteWithRetriesTransientFailures`：原生快照过期先提交元数据，随后对不可达文件做可重试清理，清理失败不撤销提交；保护的引用不应过期。私有材料继续按持久终态清理；内表快照过期和数据删除通过下述持久维护入口适配原生机制。读取 pin 的事务归属继续沿用本项目既有单表读取合同及其 PostgreSQL 快照引用依据；没有新增超时释放或第二份表头权威。未运行上游测试。

已明确放弃的数据写入在记录 aborted 时持久登记有大小和摘要的对象。维护线程用精确 URI、摘要和同表协调执行非递归回收，记录每项结果并在重启后继续。对象已不存在时完成，摘要变化则保留待处理。已封存的落选 Attempt 也使用这条队列。缺少派发登记或关闭证据的对象继续保留。显式 `metadata-reclaim-job` 可立即尝试同一批对象。

## 内表快照过期与持久 GC

先预览，再以返回的 metadata URI 提交。时间为绝对 Unix 毫秒；最后两个参数分别为保留快照数和保留 metadata 版本数（后者至少 2，含新当前版本）：

```sh
./build/test-runner/lemo metadata-rpc HOST:PORT 'preview-expiration "local" "default" "orders" 1794300000000 2'
./build/test-runner/lemo metadata-rpc HOST:PORT 'expire "local" "default" "orders" "maintenance-1" "返回的 metadata URI" 1794300000000 2 2'
./build/test-runner/lemo metadata-rpc HOST:PORT 'maintenance-status "local" "default" "orders" "maintenance-1"'
```

expire 仅持久登记并返回状态，不在 RPC 中等待远端删除。状态输出为 quoted state/metadata/error；queued 尚未发布，published 已过期但清理可能受读写保护，done 清单全部完成，failed 是已确认未发布的参数/并发冲突。暂时错误保留原操作自动重试；重复请求必须保持原参数。预览基准改变应重新预览并使用新 operation，不能改写原请求。

过期版本拒绝新读取及新写入基准；已活跃事务继续沿原身份。历史 JSON 删除不影响原提交回执重放。后台使用独立 HDFS 连接及私有维护缓存核对所有权和保护引用。带 HDFS 身份绑定的文件通过 inode 别名非递归删除，DELETE 回复丢失时按同一 NameNode 的旧 inode 状态对账。其余文件继续核对大小和 SHA，并按原 URI 非递归删除。未知读取、损坏保护记录、身份变化或存储故障都不能绕过保护。服务重启自动恢复 pending，未选中/创建未知对象及广泛 orphan 不在此清理范围。外部目录拒绝该维护入口。

源码分工和固定原生实现差异见[维护合同](../../design/managed-tables.md#内表快照过期与文件-gc)。

## 内表删除与文件保留

使用 describe 返回的稳定 table ID 与 metadata URI，显式选择 retain 或 purge：

```sh
./build/test-runner/lemo metadata-describe HOST:PORT local.default.orders
./build/test-runner/lemo metadata-drop HOST:PORT local.default.orders drop-orders TABLE_ID METADATA_URI purge
./build/test-runner/lemo metadata-drop-status HOST:PORT drop-orders
```

成功返回的是目录登记已删除，状态 waiting_readers/deleting/done 分别表示等待读者、持久清理中、清单已完成；error 保留待处理原因。retain 直接返回 retained，保留剩余表文件。重复请求必须使用原 operation 和全部原参数，不能重新 describe 同名新表来重放旧删除。缺表的新删除请求返回不存在；原成功删除的重放仍确认旧结果。没有裸表名删除、IF EXISTS、强制释放保护或自动升级 retain 为 purge 的入口。

存在未结束写入或未完成维护时返回冲突，先按原身份确认提交/恢复/放弃，不靠等待超时解决。旧读取继续沿原 transaction ID 执行和结束，purge 等全部读者确认退出后才删除。显式获取重放应提供原 table ID：本地 metadata-rpc 的 begin-read 在 revision 后可追加 quoted expected_table_id；省略时客户端先取得当前描述，只适用于新发起的管理读取。原身份无法确定的旧读取继续保留并阻止删除。

同名重建使用新的 create operation，新表获得独立身份、UUID 和 .tables/TABLE_ID 目录；旧表不迁移。旧删除、旧提交回执与旧读取不能作用于新表。PG 内表映射增加 table_id 选项；同名重建后旧映射/预编译计划明确拒绝。管理员可重新生成映射，或在核对新身份和 Schema 后显式 ALTER FOREIGN TABLE 的 table_id 选项，再重新准备语句。`DROP FOREIGN TABLE` 用于移除本地映射。

目录删除提交后即使回复丢失或进程硬退出，也按 drop-status/原请求确认；后台重启按原清单接续。清理失败不撤销删除，未知对象不自动回收。标准文件、所有权边界及上游差异见[删除合同](../../design/managed-tables.md#内表删除与同名重建)。

## 验证入口与范围

统一入口按实际影响选择，可用 `--list` 预览：

```sh
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime
```

`iceberg_store` 负责 SqlCatalog 提交与本地事务原子性，包括读取事务的重启固定、终态重放、独立保护及失败回滚；`metadata_runtime` 负责客户端/服务的事务协议、描述无事务副作用和畸形请求拒绝。常驻 PG、Worker 和独立元信息来源的真实交接由相关 resident 专项负责；局部入口不替代端到端或物理多机验证。

`pg_iceberg` 通过真实 PG、master、两个注册 Worker 和独立服务写入标准 Iceberg，以 PyIceberg StaticTable 从明确 metadata location 校验完整行袋、DECIMAL(38,6)、NULL、零行写入、历史版本、Portal 重放、提交成功回复丢失后的确认，以及 Begin/Seal 请求失败且 Query 释放后的原身份恢复。标准文件互通不等于共享 Catalog 协议：自定义 Metadata gRPC 不是 Iceberg REST Catalog；不能直接以 HadoopCatalog 打开其 SQL Catalog 目录并并发提交。当前制品运行结果以 runner 实际报告为准。

`pg_hdfs_iceberg` 在同一正式 PG/TM/Worker 链路上使用模拟 WebHDFS 字节服务，以独立 PyIceberg 解码原样标准文件，并检查 Worker 的 HDFS 读取身份、上传未知对象不覆盖/不删除、服务重启及 warehouse 配置围栏。oracle 仅将 HDFS URI 映射到夹具背后的原始字节，不改写 metadata 或 manifest；这不是实际 Hadoop 集群、物理多机、Kerberos 或 HA 验收。

真实 Hadoop 的显式专项为 `pg_hdfs_iceberg_real`，独立部署、自有资源清理、实际 HDFS 字节 oracle 和 DataNode 故障边界见[真实验收方法](../../testing/environments/hdfs.md#标准-iceberg-内表的真实-hdfs-验收)。默认回归不会启动该远端专项。


## 执行端写入的上游依据

核对 Apache Iceberg 1.10.0 的 `SparkWrite.UnpartitionedDataWriter.commit`、`TaskCommit`、`BaseBatchWrite/commitOperation`，以及 `BaseTaskWriter.complete/abort`、`OutputFileFactory`、`TestOutputFileFactory` 和 `TestSparkDataWrite`（含提交结果未知时保留文件）。采用任务关闭后返回 DataFile 描述、协调端汇总并提交快照、操作与任务身份隔离文件名及未知提交不清理的语义。当时的 Lemo 适配为 C++17 DuckDB writer、Task76 候选描述和独立 C++23 TM；不引入 Spark/JVM 运行时。TM 使用原固定 iceberg-cpp 提交实现，按 Arrow 25.0.0 `file_reader.cc` 的 footer 边界及原生 Parquet API 验收可信 Worker 描述。这组历史核对限于未分区写入。现有[分区 Writer](../../design/managed-tables.md#固定规格的多字段分区)另有适用条件。通用 orphan 扫描仍未开放，未运行完整上游测试集。


提交确认只返回已提交版本的表身份、metadata URI、revision、snapshot 和 Schema，不执行 `PlanFiles`，也不返回全表文件清单；同 operation 的回执重放遵守相同边界。固定读取的完整文件规划在 `BeginReadTransaction` 执行。零行分区覆盖在提交前使用限定分区的文件规划，确认是否需要发布清空快照。目标校验的 base 与 head 相同则复用同一份不可变元信息，不重复加载；head 改变时仍加载当前版本并执行 Schema/overwrite 检查，最终发布继续由原生事务和 Catalog CAS 决定。固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Transaction::Commit/CommitOnce`、`SqlCatalog`、`SnapshotUpdate::Apply` 和 FastAppend/MergeAppend 源码及测试作为依据：原生提交更新并返回 Table，不通过 `DataTableScan::PlanFiles` 构造确认。此处沿用原生机制，修正 lemo 回执适配的多余读取；没有修改上游快照算法或降低完整性校验。


排查元信息 IO 时，可在服务进程设置 `LEMO_METADATA_IO_TRACE_ENABLED=1`，输出 `metadata_phase` 结构化记录，包含操作身份、阶段、对象 URI（适用时）和 `duration_ns`。`commit`、`commit.native_and_describe` 与其子阶段存在嵌套，不能相加当作提交总耗时；`commit.files`、`commit.snapshot_update` 和 `commit.transaction` 分别定位文件验收、原生快照更新与事务发布。诊断写入失败不替换事务结果或跳过清理。测试的 HTTP/RPC 观察记录使用同一进程的 monotonic 时钟关联请求，用于定位往返数量与等待，不作为集群吞吐结论。

Seal 成功前，TM 将完整校验得到的原生 DataFile（含字段统计）写入本地 `validated-writes` 的 Iceberg Avro 描述，并原子保存操作请求、精确选中集合和 HDFS 文件身份的绑定。Commit（包括 Ready 后重启恢复）校验绑定、描述文件摘要和每个候选的大小/mtime/fileId，再交给原生事务；不重复读取同一批数据 footer。该目录是可重建的私有校验材料，不是表 manifest、表头或另一份事务权威；SQLite 的原有 Ready/Committing/回执/CAS 顺序保持不变。缺失绑定记录走完整校验重建，损坏材料或文件身份变化则拒绝提交；已封存写入进入 committed/aborted 后清理这份私有材料，失败保留并重试（见下节）。此复用依赖受管数据文件关闭后不可变的合同，不支持外部绕过服务原地覆盖候选文件。

首次远端校验最多使用两个独立的 HDFS 读取会话，采用同版本 iceberg-cpp `TaskGroup` 的等待全部工作及错误汇总语义，适配 Arrow 线程池。任务仅生成分槽校验结果，服务控制线程负责预留、确认和状态迁移，全部校验成功才封存。这项校验优化只涉及单次请求内部，不改动超时。单个原生事务的 FileIO 复用已经验证的不可变 metadata/Avro 及刚发布且存储关闭成功的输出；新事务仍重新获取并验证输入。成功提交直接使用上游返回的 Table 构造确认，恢复回执仍按固定 metadata URI 加载。

三个优化分别可用 `LEMO_METADATA_VALIDATION_REUSE_ENABLED=0`、`LEMO_METADATA_IO_REUSE_ENABLED=0`、`LEMO_METADATA_PARALLEL_VALIDATION_ENABLED=0` 关闭；关闭后保留完整校验、原生提交和恢复路径。原生依据还包括上述固定版本的 `ManifestWriter/ManifestReader` 与 `TestManifestReaderWithEmptyInheritableMetadata`、`TaskGroup` 与 `ParallelSubmitsAll/ParallelAggregatesErrors/ParallelSubmitErrors`。私有描述采用显式 snapshot 0，仅取回 DataFile，不作为实际表快照发布；没有运行上游测试集。

## 新增顶层可空列

管理 API/CLI 仅对无分区受管 Iceberg v2 表开放，每次追加一个现有标量类型的可空列。使用 PG 时也可通过 [SQL 新增可空列](#sql-新增可空列)并同步目标映射。先 describe 取得稳定 table ID、metadata URI 和 schema ID；准备一列 Schema 文件（下例 VARCHAR，文件中的占位 ID 不用于分配实际字段 ID）：

```text
1 1 "note" 3 0 0 1
```

```sh
./build/test-runner/lemo metadata-add-column HOST:PORT local.default.orders OPERATION TABLE_ID METADATA_URI SCHEMA_ID /absolute/column.txt
./build/test-runner/lemo metadata-schema-status HOST:PORT local.default.orders OPERATION TABLE_ID METADATA_URI SCHEMA_ID /absolute/column.txt
./build/test-runner/lemo metadata-schema-abort HOST:PORT local.default.orders OPERATION TABLE_ID METADATA_URI SCHEMA_ID /absolute/column.txt
```

保留完整原请求；未知结果使用同一 `metadata-add-column` 重放或查状态，不换 operation。旧基准冲突需要明确放弃旧操作后重新观察、发起新操作；已提交不能撤销。结果编码为固定 MetadataRead，状态入口返回原操作状态。历史读取保持原 Schema，新读取对老文件的新增列返回 NULL，写入仍必须提供完整新 Schema。

上述元信息 API 在 PG 外执行时，本地 FOREIGN TABLE 映射需管理员增加相同列并重新 PREPARE；这是本地映射维护，不会向远端执行 SQL ALTER TABLE。旧映射的新执行拒绝，已经执行的 Portal 继续固定读取。身份、恢复、并发与 GC 合同见[元信息设计](../../design/managed-tables.md#内表新增可空列)。

## SQL 新增可空列

```sql
ALTER TABLE business.orders ADD COLUMN note text;
SELECT pg_catalog.lemo_ddl_status();  -- 管理员：本地回执和恢复诊断
SELECT pg_catalog.lemo_recover_ddl(); -- 管理员：主动处理待同步操作
```

SQL 入口只适用于无分区受管 Iceberg v2 表，会更新 Iceberg Schema 并同步目标 PG 映射。每次只增加一个可空列，不接受默认值或其他修饰。[PG 类型检查](../../../modules/frontend/postgres/src/pg/ddl.c)与建表共用[标量类型范围](#建表加列与分区选型)，NUMERIC 须显式声明精度且最多 38 位。要求表所有者权限、writable autocommit 和 READ COMMITTED；继承父子映射、显式事务、pipeline、IF NOT EXISTS 及多子命令拒绝。正常路径保留 PG 原生锁和缓存失效，SELECT * 的预备语句可能因结果类型变化而需要重新准备。

初始化部署会创建私有 `lemo_control` 目录、持久 frontend origin 与映射 UUID，并注册一个 PG 后台恢复进程；部署脚本当前配置数据库为 postgres，角色为初始化管理员。现有映射可由管理员执行 `pg_catalog.lemo_ddl_initialize()` 补齐 UUID。模块在部署的 `modules/` 中，后台进程默认通过相对 PG data 目录的 `../modules/lemo_pg.so` 加载；可配置 `lemo.frontend_pg_ddl_library_path`，库名须小于 PG 的96字节上限。升级已有部署须先停止实例、更新并核验部署模块及配置，再注册这些管理函数并执行初始化；不会自动替换运行中的模块。

SQL 出错且提示 08007 时保留消息中的 operation，先查状态/等待后台恢复，不换身份盲目重试 SQL。远端已提交而 PG 未提交时补齐映射；PG 已提交而确认丢失时消费原本地回执；原映射已删除时记录 mapping_removed，旧操作不会应用于同名新映射。`lemo.session_last_ddl_operation` 提供会话最近的操作身份，持久恢复以服务原记录为准。

显式 ALTER FOREIGN TABLE 仍用于管理员维护本地投影，例如通过元信息 API 更新后的映射修复；它不提交远端 Schema。其他独立 PG 实例或别名仍需同步映射，陈旧定义会拒绝执行。协议与恢复不变量见[SQL 设计](../../design/managed-tables.md#sql-新增可空列与-pg-映射恢复)。


### SQL 删除受管内表

使用 `DROP TABLE business.orders RESTRICT`，在可写 READ COMMITTED 自动提交会话中删除一张已登记的受管内表。可省略 RESTRICT。首版不接 IF EXISTS、CASCADE、多表、继承或分区映射及启用 DDL event trigger 的环境。SQL 成功表示表名和本地映射已删除。文件由 GC 在旧读取退出后回收，使用 `metadata-drop-status` 按 operation 查询进度。

遇到 08007 时保留原 operation，使用 `pg_catalog.lemo_ddl_status()` 查看本地恢复诊断。远端已提交后，恢复按原映射身份补做 RESTRICT 删除。新依赖挡住恢复时需先处理依赖。用新建表操作和新映射 UUID 登记同名替代。详情见[元信息设计](../../design/managed-tables.md#内表-sql-drop-table)。

### SQL 创建受管内表

先用 `metadata-namespace ENDPOINT create local sales OPERATION` 建立受管 namespace，在 PG 中创建对应 schema，并在 Master 配置 `--master-managed-namespace business=local.sales`。随后以已授权的 PG 管理员执行 `CREATE TABLE business.orders (id bigint NOT NULL, amount numeric(38,6))`。无需为每张表追加 `--master-internal-table` 或运行 PG bind。未限定表名由 PG 的 search_path 确定目标 schema。受管名称使用简单的小写 ASCII 字母、数字及下划线。

受管 SQL 建表使用单表、自动提交、可写 READ COMMITTED 和 Iceberg v2，可声明列的可空性。类型、单列分区与多字段规格见[建表、加列与分区选型](#建表加列与分区选型)和[单列 identity 分区设计](../../design/managed-tables.md#内表单列-identity-分区)。CTAS、IF NOT EXISTS、默认值和其他约束尚未开放。远端建表结果未知时保留 08007 消息中的 operation，可用 `pg_catalog.lemo_ddl_status()` 查看恢复诊断。处理冲突后可由后台继续恢复原操作。详见[建表与来源发现设计](../../design/managed-tables.md#内表-sql-create-table-与受管来源发现)。
