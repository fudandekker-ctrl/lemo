# C++ Catalog / TM 单语句、单表读写

更新：2026-10-23。目标架构以 [标准设计](../../design/README.md) 为准。本页记录接入范围、使用协议、恢复条件和验证边界。

## 实现范围

Catalog/TM 是独立 C++23 进程 `cspark-metadata`。现有 frontend、master、Worker 保持 C++17，通过版本化 RPC 连接；运行链路不启动 Python 或 JVM，也不在两套 C++ 标准库之间传递对象或异常。

当前闭环为**本地持久存储、无分区 Iceberg v2、单语句单目标表**：

- Doris 风格 Catalog → Namespace → Table/Column 组织；Catalog 的稳定 ID 与名称双索引、启动重建、重复检查、注册/改名/卸载与配置版本。必要管理流程按固定 Doris CatalogMgr 适配，持久化改用 SQLite；不移植 Env、Java FE 日志、Tablet/Replica 或 Doris 存储事务。
- 直接调用 iceberg-cpp SqlCatalog、TableMetadata、固定 metadata/snapshot 扫描、FastAppend、多个有效 Task 文件的 MergeAppend、全表 Overwrite 和单表 Transaction。重试/requirements/updates/manifest/snapshot 算法由上游库执行。
- master 用既有调度器执行类型化 SELECT，再接 WriteTable 终端。Worker 生成带目标字段 ID 的 Parquet；master 选择完整 Attempt，TM 验收并封存其精确描述，不从目录重新挑选文件。
- TM 校验 query/stage/task/attempt、文件 SHA-256、大小、真实 footer 行数、字段 ID/名称、物理及逻辑类型、NULL 证据；按真实 footer 填充已知指标，缺失的可选上下界不伪造。
- 受管 FileIO 为上游生成的 manifest/metadata 预留所有权、同步文件及目录并保存发布回执。自动删除关闭；显式回收仅作用于已确认放弃、且内容回执吻合的自有对象。
- 固定读取通过 iceberg-cpp `UseSnapshot/PlanFiles` 规划；frontend 编译 Schema 与 master/Worker 输入匹配。无快照空表与已有空快照分别处理；直接 Parquet 路径遇到 delete files 明确拒绝。

标量边界与现有 frontend 对齐：BIGINT、INTEGER、BOOLEAN、VARCHAR、DATE；DECIMAL 来源/写入、分区表、DELETE/UPDATE/MERGE、条件覆盖、Schema DDL、跨表/多语句业务事务不开放。CLI 写入口提交一条经 PG 编译的 SELECT 并指定 append/overwrite 目标；**PG 协议的直接 INSERT 仍明确拒绝**，不能据本接入声称已经支持 PG DML 或完整 JDBC 事务。

## 构建与固定依赖

```sh
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --list
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --environment-only --prepare-timeout 2400 --metadata-compiler /opt/homebrew/opt/llvm/bin/clang++
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --build-only --metadata-compiler /opt/homebrew/opt/llvm/bin/clang++
python3 scripts/prepare_dev.py
```

- iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9`；源码 SHA-256 `cc571f795cadcd28d047956cb6468a344b9b8bdcbd4ca5b39c0a5a9fdda63d68`。
- Avro `3a207fa6e87c535b95eafca4cf5a6ef524d77df2`；源码 SHA-256 `058f3ba014be8cc4823b5e3e96a9309628a3f27548181bcea2a2f137ae67ddcd`。
- Arrow/Parquet 25.0.0：使用官方 PyArrow wheel 中的 C++ 头和共享库；各平台下载地址、SHA-256 固定在 `services/catalog/arrow-wheels.json`。不加载 wheel 的 Python 扩展。
- Doris 参考固定为 `96abadcc8fd3887847b45ee3858e5e8e62907af8`（3.0.8-rc02）；最小管理流程及归属见 `src/catalog/iceberg/catalog_manager.*`。
- 上游公共 API 使用 `ICEBERG_CXX20_COMPAT=ON`，库本身仍按 C++23 构建；不是 C++17 支持。SQLite/zlib/Snappy/zstd 为目标环境库，解析版本须随验证记录保存。
- macOS 必须配套 LLVM libc++、libc++abi **和 libunwind**，避免系统 `_Unwind_Resume` 与新异常运行库混用；独立构建已显式选择同套运行库并包含错误路径探针。基础公共模块在此构建中重新编译，不直接链接主构建的 C++17 静态库。
- 许可证、NOTICE 和来源见 [第三方记录](../../../services/catalog/THIRD_PARTY.md)。不升级 DuckDB 或 PG。

首次没有匹配依赖包时需要编译第三方库；示例将单条准备命令期限设为 2400 秒，不改变测试期限。有匹配包时按完整内容校验复用，耗时取决于机器和存储。主构建不会隐式下载或编译 C++23 依赖。metadata 服务由上述 runner 选择独立准备和构建；主工程制品由 prepare_dev 准备，组合测试由 runner 登记，不依赖手工配置顺序。只有 macOS ARM64 是本次实际验证平台；Linux wheel/工具链配置不是已完成 Linux 运行验证。

## 启动和使用

```sh
.deps/test-runner/metadata-build/cspark-metadata 127.0.0.1:0 /absolute/store
```

标准输出返回 `metadata=HOST:PORT`。同一 root 只有一个进程持有服务锁，进程内串行裁决提交、放弃和回收。不是 HA 或多主写服务。

建表 Schema 文件使用版本化内部协议的字段表示；例如两个可空 BIGINT 字段：

```text
2 1 "user_id" 0 0 0 1 2 "amount" 0 0 0 1
```

```sh
./build/test-runner/cspark metadata-create HOST:PORT local.default.orders create-orders /absolute/schema.txt
```

Catalog 服务仍提供原生元信息和提交 API；业务 SQL 必须通过常驻 master。TM 不执行 SQL。

正常编译使用 `CSPARK_FRONTEND_DSN` 连接已部署 PG。常驻 PG 的业务表可通过 master 的新接入选项绑定：

```sh
./build/test-runner/cspark coordinator-serve 127.0.0.1:0 /absolute/master \
  --metadata HOST:PORT --catalog-table orders=local.default.orders \
  --frontend-role ROLE
# 按既有 pg_frontend.py init/start/bind 流程绑定 business.orders。
```

frontend 取得固定 Schema/head，提交时 master 按同一 Catalog revision 解析，不能静默改为 latest。PG 映射的 Schema 改变仍需要管理员同步并重新 PREPARE。

## Catalog 首期管理（C03）

Catalog 和 TM 仍在同一个 `cspark-metadata` 进程，使用同一 SQLite 数据库；管理回执单独存于 `ice_management`，不改写 TM 操作状态。管理 API 是 trusted-cluster 协议 v1 的新增命令，旧读写客户端保持可用；新客户端使用新增命令需要配套新服务。

```sh
./build/test-runner/cspark metadata-catalog HOST:PORT list
./build/test-runner/cspark metadata-catalog HOST:PORT create analytics create-analytics
./build/test-runner/cspark metadata-catalog HOST:PORT describe analytics
./build/test-runner/cspark metadata-namespace HOST:PORT create analytics sales create-sales owner=finance
./build/test-runner/cspark metadata-namespace HOST:PORT replace analytics sales set-properties owner=data 'comment=monthly facts'
./build/test-runner/cspark metadata-namespace HOST:PORT list analytics
./build/test-runner/cspark metadata-namespace HOST:PORT describe analytics sales
./build/test-runner/cspark metadata-create HOST:PORT analytics.sales.orders create-orders /absolute/schema.txt
./build/test-runner/cspark metadata-tables HOST:PORT analytics sales
./build/test-runner/cspark metadata-describe HOST:PORT analytics.sales.orders
./build/test-runner/cspark metadata-exists HOST:PORT analytics.sales.orders
./build/test-runner/cspark metadata-namespace HOST:PORT create analytics empty create-empty
./build/test-runner/cspark metadata-namespace HOST:PORT drop analytics empty drop-empty
./build/test-runner/cspark metadata-catalog HOST:PORT create scratch create-scratch
./build/test-runner/cspark metadata-catalog HOST:PORT rename scratch renamed rename-scratch
./build/test-runner/cspark metadata-catalog HOST:PORT drop renamed drop-scratch
```

`replace` **整体替换** Namespace 用户属性，不是增量合并；不传属性即清空。内部 `exists` 和影响存储位置的 `location` 不允许设置。Catalog 描述包含稳定 ID、名称、固定类型 `sqlite-iceberg`、warehouse、配置版本和 managed 标志；不支持配置任意外部连接器。配置版本在 Catalog 改名时递增。最后一个 Catalog 不允许卸载，避免服务重启隐式重建默认目录。Catalog 有 Namespace、表或事务证据时拒绝改名/卸载；Namespace 有表或读写证据时拒绝删除，无级联操作。

所有新增管理变更需要显式 operation ID，其在该服务 root 内全局唯一，与 TM 的按 Catalog 作用域操作 ID 分离。成功变更与规范化请求在同一 SQLite 事务持久化；成功回执永久保留。同身份同参数返回 `ok`，不会重新应用已完成变更；同身份不同参数返回 Conflict。即使对象后来已被改名或卸载，重放也只确认原成功。提交结果未知时按原请求重放；失败请求不产生成功回执。旧 `metadata-rpc catalog-create/catalog-rename/catalog-drop` 命令已不再提供；管理使用携带 operation ID 的类型化 API 或上述 `metadata-catalog` CLI。`metadata-rpc` 仍是读取事务和表写入操作的本地解析入口，不是通用文本网络协议。

名称大小写敏感，每段 1—128 个 ASCII 字母、数字、下划线或连字符。客户端 `resolve_metadata_table` 和表 CLI 支持 `TABLE`、`NAMESPACE.TABLE`、`CATALOG.NAMESPACE.TABLE`；默认 `local/default`，C++ 调用者可显式指定默认值。不支持 SQL 引号、带点名称或多级 Namespace。服务端接收结构化完整名称；PG 仍按自己的规则处理 SQL 标识符。旧建表自动创建缺失 Namespace 的行为保留。

CLI 输出为带引号的内部字段表示：Catalog 为 `id name type warehouse configuration_version managed`；Namespace 为 `catalog name properties`；表描述为 `catalog namespace name table_id format ownership metadata location revision snapshot schema_id schema`。属性采用 `count key value...`；Schema 采用既有版本化字段编码。C++ 应使用 `MetadataCatalog`、`MetadataNamespace`、`MetadataTableInfo`，不解析 CLI 文本。

`describe_table` 不固定读取、不新增 pin、不规划 manifest 或访问数据文件；返回当前表头对应的 Schema、revision、snapshot 等观察信息，执行仍须通过 TM 只读事务取得固定快照。列举不存在的 Catalog/Namespace、描述不存在的对象返回 NotFound；合法 Catalog 中表不存在（含 Namespace 不存在）时 `table_exists` 返回 false。新管理重名/非空/身份冲突返回 Conflict，格式错误返回 Validation，存储失败返回 IO，管理 COMMIT 或提交后缓存刷新结果不确定返回 Unknown。表描述的 ownership 区分自有表与外部表；外部 Iceberg/Hudi Catalog 已支持元信息发现和描述，但不声明分区数据扫描或业务写入能力，具体连接器与限制见[外部目录指南](external-catalog.md)。

## 持久化、原子提交与恢复

数据库以 `ice_*` 表为唯一新权威；不再向旧 `tables/snapshots/write_intents` 双写。服务检测到旧权威表会在任何执行/回收之前拒绝启动并保留证据，需显式迁移到新目录。旧 Catalog 存储及现行内部表引用保护继续保留；旧 Iceberg 的 `resume-write`、`reclaim-local`、`reclaim-s3` 已退役，不会自动切换为新 TM，日志和数据按[退役合同](../../reference/iceberg-writing.md#旧-iceberg-恢复接口退役)保留供人工核对。文件式 `metadata-resume`、`metadata-abort`、`metadata-reclaim` 也已退役；服务端事务和类型化 API 保留。

`BeginWrite` 固定 operation/query、稳定 table_id、基准 metadata、Schema 和操作语义。请求采用规范化完整内容匹配；同 operation 不同内容拒绝。`SealSelectedFiles` 固定精确文件集合和 Attempt 身份，文件复制及发布回执完成后才进入 ready。服务端在 SQLite 中持久化规范化请求身份和封存集合；客户端须保留原始请求及操作身份，以便按同一请求查询、重试或放弃。当前 master/CLI 不生成作业目录恢复记录。

状态为 preparing → ready → committing → committed；preparing/ready 可转 aborted。SqlCatalog 调用自定义 CatalogStore 时，在一个 SQLite `BEGIN IMMEDIATE` 事务内核对身份、预期 head 和写入围栏，CAS 表头，写入不可变结果并转 committed。失败一起回滚；旧提交的回执不依赖当前 head，后续提交不掩盖较早结果。

SQLite COMMIT 错误保守报告 Unknown，网络失去响应也不能解释为失败。恢复必须先查结果。在**服务独占 root、请求串行、先前执行已经退出**的边界下，SQLite 原子日志没有回执即可确认该候选未发布，允许复用封存文件由上游库重新提交；不是对外部远程 SQL 连接器作相同保证。候选对象各自预留、同步并确认，旧候选保守保留。

文件式 `metadata-resume`、`metadata-abort`、`metadata-reclaim` 无论参数是否完整，均在解析服务地址、读取作业文件或发送 RPC 前明确拒绝。程序不再消费 `metadata-write.txt` / `metadata-selected.txt`，不迁移或删除历史文件，也不自动转发为另一项事务操作。

服务端 `WriteStatus`、`CommitWrite`、`AbortWrite`、`ReclaimWrite`、`BeginWrite` 和 `SealSelectedFiles` 及对应类型化 C++ API 保留，`metadata-rpc` 仍可解析本地事务命令并调用这些方法。提交结果未知时，调用方须使用原始请求和 operation ID 先查询状态，再按原请求处理；不得重新计算或生成新身份盲目追加。服务端已有回执可确认原结果，ready 状态使用已持久封存的数据；preparing 且无完整选中集合时不能直接提交。服务提交成功后即使描述或回包失败，结果仍以持久化回执为准。

append 允许在基准读快照之后追加，由上游处理其提交冲突。全表 overwrite 要求基准 head 未变，并显式配置上游冲突校验；不能简单换个预期 head 重放覆盖。取消/放弃和提交在服务侧串行裁决；已提交写入不能再放弃或回收。

内部 RPC 使用受信任集群内的类型化 `Metadata` gRPC 服务，不使用 `CSPARK_METADATA` 文本信封。客户端将明确的服务错误映射为 Validation/Conflict/NotFound/IO/Unsupported/PermissionDenied 等领域分类，传输未知结果仍按原操作身份核对；准确映射见[传输契约](../../reference/protocols/transport.md)。它不是 Iceberg REST Catalog 协议或公网鉴权入口。

## 读取保护与回收

调用方使用 `begin_read_transaction(table, transaction_id, revision)` 开始单表只读事务，返回的 MetadataRead 只含 transaction ID、固定版本、Schema 和文件。相同活跃事务和相同来源重放返回原版本；指定不同版本、不同表或重用终态身份均拒绝。事务与内部保护在同一 SQLite 事务中登记，pin ID 由 TM 私有生成，不通过客户端或协议暴露。

`commit_read_transaction` 和 `abort_read_transaction` 结束事务，TM 原子记录终态并解除该事务的内部保护；同终态重放幂等，未知身份、表不匹配和冲突终态拒绝。结束一个事务不会解除其他事务对同一版本的保护。事务调用方必须先结束其读取，网络回复不确定时沿原 transaction ID 重放，不能另建身份认定前次失败。

管理命令使用 `metadata-rpc ENDPOINT 'begin-read "CATALOG" "NAMESPACE" "TABLE" "TRANSACTION_ID" REVISION'`，结束时使用 `commit-read` 或 `abort-read`，参数仍为同一表和 transaction ID，不带 revision。描述接口不开始事务。

resident 执行来源适配暂时保留活跃事务；没有自动结束、超时或租约回收。TM 内部存量保护记录继续保守保留。单表读取不提供多表一致快照，不把 transaction ID 或内部 pin 传给 QueryService/Worker。客户端、生成协议和服务需配套更新。

resident 的绑定、准备和执行前描述刷新只读取元信息，不开始事务或扫描数据清单。主动 snapshot expiration、已提交历史文件清理和广泛 orphan 扫描均关闭，因此客户端崩溃会多保留对象，不会授权删除活跃读取的数据。这个边界内读取保护与安全回收闭环成立，但不提供空间自动收敛或完整维护服务。

显式 reclaim 仅删除 aborted 操作拥有、且大小/SHA-256 匹配的已确认对象；未确认的预留、Unknown、committed 操作和仍有读取引用的对象不能回收。所有权记录保留作为永久身份围栏，重复回收幂等。不能通过注册目录对象获得任意第三方文件的删除权限。Catalog 改名与卸载仅开放给没有 Namespace、表和事务证据的空目录；新管理回执永久保留。非空改名、表删除等生命周期变更明确拒绝。

## 验证入口与范围

统一入口按实际影响选择：

```sh
python3 scripts/run_tests.py --list --tests iceberg_store metadata_runtime
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime
```

`iceberg_store` 负责 SqlCatalog 提交与本地事务原子性，包括读取事务的重启固定、终态重放、独立保护及失败回滚；`metadata_runtime` 负责客户端/服务的事务协议、描述无事务副作用和畸形请求拒绝。常驻 PG、Worker 和独立元信息来源的真实交接由相关 resident 专项负责；局部入口不替代端到端或物理多机验证。
