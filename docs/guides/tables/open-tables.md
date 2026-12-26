# Hudi COW 与无事务文件表原型

本页维护保留的表格式适配 API、管理命令及旧操作恢复边界；总体职责以[标准设计](../../design/managed-tables.md#7-内部事务表与外部表访问)为准。原有 [Iceberg C++ TM](internal.md) 保持独立路径。公共计划、任务协议、Worker 算子和调度算法未增加通用事务接口。

## 范围

| 来源 | 当前入口 | 保证与限制 |
|---|---|---|
| 普通 Parquet | 用 `cluster-import-files` 导入受管内表，再通过 PG 查询 | 文件清单只用于这次导入。底层单文件发布只写不存在的新文件，不提供表级 append/overwrite、快照或多文件事务 |
| Hudi | 外部目录发现和描述、独立建表与固定读取命令、已有写入的状态查询与恢复 | Hudi 1.0.2、JDK 17、本地共享存储、无分区 COW/Parquet、固定 Schema、单写者。Java bridge 支持 bulk insert，PG 不直接读写 Hudi |

Hudi 原型使用原生 `HoodieJavaWriteClient`，没有启动 Spark 来执行业务写入。独立 Spark 3.5.7 + Hudi 1.0.2 仅作为互操作测试 oracle。源版本调研基线为 `release-1.0.2` / `2abfbc14032ccf4aeb1dea34ed3a05cb1f9f00b3`；运行依赖使用 Maven 发布制品。

支持 flat BIGINT、INTEGER、BOOLEAN、VARCHAR、DATE 与可空标量；键不能为空，字段名限 ASCII 标识符。没有 DECIMAL、嵌套类型、Schema 演进、分区、bootstrap 外部文件、MOR、lemo upsert/delete/overwrite、远端存储、HA 或并发写者支持。bulk insert 遵循原生语义，不提供全表唯一键约束。

所有原生写者必须关闭自动 clean/archive、异步维护和 clustering，且与适配写入串行运行；不得并发 restore 或替换表目录。适配器的本地锁只能约束本适配进程，不约束原生 Spark。原型不提供原生读取 pin；保留配置是运行前提。

## 准备

日常主工程构建使用 `python3 scripts/prepare_dev.py`。需要 Hudi bridge 和互操作 oracle 时，使用 runner 为外部目录测试准备同一套制品。填写已安装的 JDK 17 路径，可按需加 `--list` 预览选择。

```sh
python3 scripts/run_tests.py --tests external_catalog hudi_oracle_session --prepare-only --prepare-timeout 2400 --java-home /path/to/jdk17
```

Maven 地址在 `modules/catalog/adapters/hudi/settings.xml`，版本在两个 `pom.xml`，核心 Hudi JAR 摘要由 `artifacts.json` 校验；传递依赖尚未完整锁定。runner 使用按源码摘要命名的 checkout 内独立安装，路径由构建回执记录；不再假定 `.deps/hudi/`。运行时启动已编译 Java 类，两套 classpath 独立，不运行 Maven 或 provisioning Python。已有部署可用 `LEMO_STORAGE_HUDI_BRIDGE_PATH=/absolute/launcher` 指定匹配版本的适配入口。

oracle 仅供互操作测试；`hudi_oracle_session` 自检只用受控进程替身核对会话所有权和超时，不启动 JVM，也不证明 Hudi 数据互操作。旧 `file_tables` / `hudi_cow` / `hudi_distributed` SQL 编排入口已退出，不能通过重新配置旧测试名恢复产品能力。保留的场景与测试选择见本页末尾及[统一入口](../../testing/runner.md)。

Master 的来源参数绑定目录表或受管命名空间，不能直接登记普通 Parquet 路径。已有文件按[批量 Parquet 初始化](internal.md#批量-parquet-初始化)导入，查询见[SQL 指南](../sql.md)。[外部 Hudi 目录](external-catalog.md#hudi-原生描述与身份限制)可以描述表，但不接受固定版本请求或扫描。

## 使用

独立 `file-sql` / `hudi-sql`、`--alias` 和直接指定 Worker 的派发入口已退役。业务 SQL 通过常驻 Master 执行。

文件表的底层读写 API 继续保留；当前没有接受文件清单或 Worker 地址的独立 SQL 命令。源文件在查询期间须保持不变，文件发布本身不代表表事务提交。

Hudi 建表使用 Avro 用户 Schema，例如：

```json
{"type":"record","name":"orders","fields":[
  {"name":"user_id","type":"long"},
  {"name":"amount","type":["null","long"],"default":null}
]}
```

建表和读取记录使用保留的管理入口。对非空表生成固定读取记录时，使用不含空格的本地表路径，具体限制见[验证入口](#验证入口)。从仓库根目录执行，先从同一次准备的构建回执取得 launcher：

```sh
HUDI_DIR=$(python3 -c 'import json; print(json.load(open("build/test-runner/test-runner.json"))["dependencies"]["hudi"])')
export LEMO_STORAGE_HUDI_BRIDGE_PATH="$HUDI_DIR/run"
./build/test-runner/lemo hudi-create /absolute/orders /absolute/schema.avsc user_id
./build/test-runner/lemo hudi-read /absolute/orders /absolute/read-receipt
```

`hudi-read` 生成固定读取记录，不执行 SQL。Hudi 管理 API 的操作 ID 不可在另一操作目录复用；表内登记永久绑定操作目录。历史 SQL 写入入口已经退出，不能将管理 API 理解为常驻 SQL 写入已接通。

## 固定读取的实现与成本

首次生成记录时，适配进程捕获 completed timeline，拒绝 pending actions，取得同一 instant 的用户 Schema，用原生 FileSystemView 选择可见 base files。读取记录保存 instant、Schema、配置指纹、精确原文件及内容 SHA-256。

`hudi-read` 在 `.wire` 中分别写出用户 Schema、物理 Schema 和原生 COW Parquet 文件清单，最多 10000 个文件。复用记录时校验表路径、配置摘要和原文件，不重新选择最新 instant。历史 SQL 原型曾在编译时按物理 Schema 注册来源，再用投影恢复用户列，隐藏 `_hoodie_*` 元字段。当前管理命令到生成读取记录为止。

读取记录路径由 `hudi-read TABLE RECEIPT` 的调用方指定，对应 `.wire` 使用 `LEMO_HUDI_READ 2`，不生成 `.data/` 用户列副本。已有记录由适配 API 校验后复用；旧 SQL 命令的 `--read-receipt` 参数不作为当前调用方式。重试应沿固定清单，不重新解析 latest。文件 SHA-256 仍会读取原文件字节，不表示零拷贝、无预读或正式 SQL 接入已经完成。

所有文件的物理 Schema 须一致；用户列按名称和准确类型映射，只接受已知 Hudi 元字段。旧 v1 投影读取记录已退役：已有记录缺失 `read.mode=direct` 或采用其他模式时，在 Schema 解析、原文件及投影副本读取前明确拒绝，不再输出 v1 `.wire`。不会自动转换、重新生成、覆盖或删除旧记录、已有 `.wire` 和投影文件。v2 继续核对配置、原文件摘要和物理 Schema，变化或缺失时拒绝。读取记录由使用者管理，当前不自动回收。

## 写入、确认与恢复

Java bridge 的 `write TABLE OPDIR OP INPUT` 将调用方提供的 Parquet 输入转换为 HoodieRecord，再调用 `bulkInsert(autoCommit=false)`；单次最多 100000 行，显式检查记录及全局错误。旧 SQL 编排曾先生成单个 `result.parquet`，其 `--write bulk-insert` 参数已随独立 SQL 入口退役，不是当前常驻 PG 写入能力。

`lemo` 没有发起新写入的 `hudi-write` 命令。处理已有操作时，先查询状态。确认原 Java 进程已退出后，再根据目标选择恢复或放弃。下表中的 `TABLE` 和 `OPDIR` 分别指原表目录和含 `operation.properties` 的原操作目录。

| 命令 | 行为 |
|---|---|
| `lemo hudi-status TABLE OPDIR` | 只查询。返回 `committed=INSTANT`、`rolledback=INSTANT` 或 `unresolved=本地状态`。已回滚只表示该次尝试已撤销。 |
| `lemo hudi-resume TABLE OPDIR` | 已提交则确认原结果。可恢复的未提交操作先处理旧尝试，再校验保留的输入，沿用操作身份创建新 instant 并提交。不会重新执行 SQL。 |
| `lemo hudi-abort TABLE OPDIR` | 已提交则拒绝。否则在确认旧尝试已回滚或没有待处理的 instant 后，将逻辑操作标为 `aborted`，此后不能恢复写入。 |

**执行 `hudi-resume` 可能直接提交数据。** [管理命令](../../../modules/application/src/open_table_execution.cpp)在启动 Java 前就为子进程的标准输入写好一行 `commit`。[Java Writer](../../../modules/catalog/adapters/hudi/src/main/java/org/lemo/hudi/Main.java) 保存 `ready` 后在同一存活客户端上读取该命令并提交，无需手工输入。提交后必须从原生 completed commit metadata 重新确认操作 ID 和请求摘要。

恢复先查 active/archived timeline，当前 head 前进不会触发重复插入。对尚未确认提交的旧 instant，依据 pending instant、pending rollback plan 或 completed rollback metadata 执行或确认回滚。证据不足时保留现场，不能凭本地状态或超时判定失败。恢复不会跨进程复用旧 WriteStatus。原生 rollback 入口在该版本已 deprecated，后续升级须重新验证。

计算输出、操作记录、表内操作目录登记和读记录均须保留。适配不实现广泛 orphan 删除，也不回收原生文件。CLI 的 Ctrl-C/断线不代表原生写入被撤销；确认 Java 进程已退出后再恢复，状态以原生证据为准。

## 已退役的分布式写入入口

静态 Worker 列表与 `hudi-dispatch` 协调入口已删除，不再提供独立的分布式 SQL 写入命令。历史原型与验证边界见[原工作项](../../work-items/hudi-distributed-writer.md)，不能作为当前部署操作指南。

对历史操作，status/abort 继续按原生持久证据确认；未完成的旧分布式操作不重新调度或恢复执行，resume 会明确拒绝。已确认提交的回执仍是确认依据，不能因查询入口退役而删除操作现场。

## 未完成功能与待验证事项

下表是当前缺口，不是已授权排期；总体语义以标准设计第 7 节为准。

| 事项 | 当前状态 | 后续完成条件 |
|---|---|---|
| 常驻 Catalog/PG 入口 | 普通 Parquet 导入内表后可通过 PG 查询。外部 Hudi 只有发现和描述能力 | 固定来源与 Schema 在正式入口绑定，写入身份贯穿 PG→master→适配，取消/重试/恢复闭环验收 |
| 物理多机及远端存储 | Hudi 仅同机共享绝对路径；本地文件锁不能外推成跨机器围栏 | 选定存储与原生锁/协调机制，处理旧 Worker 活写、网络分区及提交未知，原生引擎复验 |
| 正式写入交接 | 旧分布式 SQL 编排及其镜像、固定写分片描述仅属于历史原型，不能作为当前执行路径 | 正式接入时沿既有 Stage/Attempt 和原生提交权威明确输出交接、任务粒度及恢复；成本另行测量 |
| Hudi 格式扩展 | MOR、分区、upsert/delete/overwrite、Schema 演进、DECIMAL/嵌套类型未接入；metadata table 索引目标拒绝分布式写入 | 每项单独确定原生 API、索引/日志/维护副作用、Schema 与算子支持，使用原生引擎双向验证 |
| 并发写者与原生维护 | 单写者且关闭自动 clean/archive/clustering；本地锁仅约束本适配器 | 按原生并发控制协调外部写者及维护任务，验证冲突、活跃读取保护、未知提交与安全回收 |
| 读取保护与回收 | Hudi 依赖文件保留配置，没有原生 read pin 或自动回收；操作目录、输入、receipt 须保留 | 明确引用/保留生命周期；活跃读取、崩溃恢复及历史证据均不受清理破坏 |
| 无事务文件表扩展 | 只发布一个不存在的新文件，没有表级 append/overwrite 或多文件原子发布 | 先声明来源特定的发布与失败语义，不从普通文件操作推导事务保证 |
| 跨表和多语句事务 | 同格式跨表、跨格式跨表原子提交均未实现；也无全局一致读快照 | 另行确定产品需求和可实现的原生协调协议；当前不能用逐表 commit 或补偿替代原子性 |
| HA、平台与资源 | 无协调端 HA；新路径验证仅 macOS ARM64 loopback；Java 内存不在 DuckDB 预算内 | 固定制品在 Linux/物理环境验收，明确进程所有权与资源管理；分别记录正确性和性能 |
| 依赖与分发 | Hudi 核心制品有摘要检查，传递依赖未完整锁定 | 完整依赖锁定、可重放离线部署与第三方许可/分发核验 |

原生引擎验证分层推进：历史原型以 Spark/Hudi 比较完整行多重集合，并检查固定旧视图、原生提交/回滚/归档证据和真实进程退出。扩展场景需要补充相应双向读写、冲突和维护检查；静态设计、构建成功及 loopback 测试均不能代替这些验证。

## 验证入口

完成[准备](#准备)后执行。若尚未准备，可省略 `--execute-only`，由 runner 按该选择增量准备并执行。

```sh
python3 scripts/run_tests.py --tests external_catalog hudi_oracle_session --execute-only --java-home /path/to/jdk17
```

当前保留外部 Catalog 集成测试和 oracle 会话自检，具体注册条件以统一测试入口为准。旧 Hudi SQL 写入及分布式派发测试入口已删除；历史双 Worker、Spark/Hudi 互操作和故障注入证据见[原型交付](../../work-items/open-table-prototype.md)与[补强记录](../../work-items/open-table-hardening.md)，不能作为当前已删除链路的运行能力证明。

Hudi 桥接的旧 write-distributed / hudi-dispatch 编排及其无提交方的 master/Worker 回调、Java 分布式执行类已删除。已完成操作仍按原生提交证据确认；显式 abort 与旧 epoch 的封口保留。需要重新派发计算的未完成旧操作不能通过 resume 续跑，不改写为新操作；应保留原操作及回执，再由常驻 master 接入方案处理。保留的历史证据不验证新的常驻 Hudi 写入链路。

`external_catalog` 通过真实 Java bridge 验证无空格本地路径上的 v2 空表/含数据读取及复用、旧记录拒绝和历史文件保留；不以 oracle 会话替身测试代替这些读取行为。非空表固定读取在含空格路径上仍有既有 URI 转换缺口（`Main.local` 将 Hudi 返回的未转义 `file:` 字符串直接交给 `URI.create`）；目录发现的含空格场景不受此读取问题影响，不能据其通过外推固定读取支持。
