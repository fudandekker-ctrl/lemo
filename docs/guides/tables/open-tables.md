# Hudi COW 与无事务文件表原型

本页描述 CLI 原型；总体职责以[标准设计](../../design/metadata.md#7-内部事务表与外部表访问)为准。原有 [Iceberg C++ TM](iceberg.md) 保持独立路径。公共计划、任务协议、Worker 算子和调度算法未增加通用事务接口。

## 范围

| 来源 | 本次入口 | 保证与限制 |
|---|---|---|
| 普通 Parquet | `file-sql` | 固定显式输入，执行 SELECT，生成结果；可发布到一个不存在的新文件。无表级 append/overwrite、快照或多文件事务承诺 |
| Hudi | `hudi-create/read/sql/status/resume/abort` | Hudi 1.0.2、JDK 17、本地共享存储、无分区 COW/Parquet、固定 Schema、单写者、bulk insert；非 PG 直接 DML |

Hudi 原型使用原生 `HoodieJavaWriteClient`，没有启动 Spark 来执行业务写入。独立 Spark 3.5.7 + Hudi 1.0.2 仅作为互操作测试 oracle。源版本调研基线为 `release-1.0.2` / `2abfbc14032ccf4aeb1dea34ed3a05cb1f9f00b3`；运行依赖使用 Maven 发布制品。

支持 flat BIGINT、INTEGER、BOOLEAN、VARCHAR、DATE 与可空标量；键不能为空，字段名限 ASCII 标识符。没有 DECIMAL、嵌套类型、Schema 演进、分区、bootstrap 外部文件、MOR、cspark upsert/delete/overwrite、远端存储、HA 或并发写者支持。bulk insert 遵循原生语义，不提供全表唯一键约束。

所有原生写者必须关闭自动 clean/archive、异步维护和 clustering，且与适配写入串行运行；不得并发 restore 或替换表目录。适配器的本地锁只能约束本适配进程，不约束原生 Spark。原型不提供原生读取 pin；保留配置是运行前提。

## 准备

先按仓库说明准备 DuckDB 和 patched PG；Hudi 单独 provision，不由查询或 CMake 下载：

```sh
python3 scripts/bootstrap_hudi.py --java-home /path/to/jdk17 --with-oracle
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
```

Maven 下载地址在 `services/hudi/settings.xml`，依赖版本在两个 `pom.xml`，Hudi JAR 的 SHA-256 在 `artifacts.json` 并于 provisioning 校验。传递依赖尚未完整锁定。生成内容只在 `.deps/hudi/`；运行时直接启动已编译 Java 类，不运行 Maven 或 provisioning Python。可通过 `CSPARK_HUDI_BRIDGE=/absolute/launcher` 指定同版本适配进程入口。两套 Java classpath 独立，避免 Spark 与纯 Java Writer 的依赖混用。

测试 oracle 可从已准备的固定 classpath 单独编译到一个新目录，不重新下载依赖或覆盖旧安装（JAVA_HOME 应指向 JDK 17）：

```sh
python3 scripts/build_hudi_oracle.py --java-home "$JAVA_HOME" --output build/hudi-oracle-local
cmake -S . -B build -DCSPARK_HUDI_TEST_ORACLE="$PWD/build/hudi-oracle-local/oracle"
```

输出目录必须尚不存在，便于保留旧制品。脚本核对 JDK 17、Spark 3.5.7 和已锁定 Hudi JAR 摘要，写入源码/工具链/classpath provenance；传递依赖完整锁定限制仍与上文相同。`hudi_cow` 要求支持 `--session` 的新 oracle，旧 Java classes 需重新构建；`hudi_distributed` 等未迁移项保持原 launcher。该配置只改变独立测试 oracle，不改变产品 Java writer。

正常 SELECT 编译仍使用 `CSPARK_FRONTEND_DSN`，PG 受控来源映射须与 `--alias`、Schema 匹配。历史私有编译路径已删除。Hudi 来源尚未接入 resident master 的 Catalog 自动解析或 PG 直接 INSERT。

## 使用

无事务文件表：

```sh
./build/cspark file-sql /absolute/new-job --input /absolute/input.parquet \
  --alias t --sql 'SELECT user_id,amount FROM t' --worker HOST:PORT \
  --output /absolute/new-output.parquet
```

`file-sql` 和 `hudi-sql` 也接受 `--bound-plan /absolute/query.bound`，与 `--sql` 二选一。它只执行原生 owned 计划，直接计划路径不连接 PG；计划的来源名、Schema 和快照约束仍由既有校验核对实际来源，Hudi 原生 receipt 继续负责固定读取语义。该参数不会重新绑定计划至最新 Schema。历史非原生保存计划必须显式改用 `--historical-bound-plan`，与 `--bound-plan`、`--sql` 互斥；普通入口不会回退到历史编译器。`cspark bound-plan-show FILE` 可只解码展示旧计划，不解析来源或执行。

允许多个 `--input`、`--worker`。省略 `--output` 则保留 job 内的 `result.parquet`；新目标已存在时拒绝。文件发布成功不代表存在表事务；源文件在查询期间须保持不变。

Hudi 建表使用 Avro 用户 Schema，例如：

```json
{"type":"record","name":"orders","fields":[
  {"name":"user_id","type":"long"},
  {"name":"amount","type":["null","long"],"default":null}
]}
```

```sh
./build/cspark hudi-create /absolute/orders /absolute/schema.avsc user_id
./build/cspark hudi-sql /absolute/new-write-job --table /absolute/orders \
  --input /absolute/input.parquet --sql 'SELECT user_id,amount FROM t' \
  --worker HOST:PORT --write bulk-insert --operation insert-one
./build/cspark hudi-sql /absolute/new-read-job --table /absolute/orders \
  --sql 'SELECT user_id,amount FROM t' --worker HOST:PORT
```

输入 `--input` 是 SELECT 的来源，`--table` 是目标。未指定输入时从 Hudi 固定读取。操作 ID 不可在另一 job/操作目录复用；表内登记永久绑定操作目录，重放使用原 job 的恢复入口。

## 固定读取的实现与成本

适配进程捕获 completed timeline，拒绝 pending actions，取得同一 instant 的用户 Schema，用原生 FileSystemView 选择可见 base files。读取记录保存 instant、Schema、配置指纹、精确原文件及内容 SHA-256。

当前默认读取直接交付原生 COW Parquet。适配进程只取得原生文件清单、footer 物理 Schema 和内容指纹。原生编译在注册固定来源时以物理 Schema 建立代理，再用结构化列投影恢复用户字段顺序、名称和类型；PG 与 SQL 始终使用用户 Schema。布局只在编译时注入，序列化片段保留物理输入及普通投影，Worker 继续逐文件严格核对完整物理列名和类型。历史非原生保存计划沿用编译后的类型化输入投影。`_hoodie_*` 不进入 SQL 可见 Schema；不改变任务协议、Worker 算子或 receipt/提交权威。

默认 receipt 为 `<JOB>.source`，对应 `.wire` 为 `CSPARK_HUDI_READ 2`，不再生成 `.data/` 用户列副本。固定清单复用 `--read-receipt /absolute/previous-job.source`；任务重试不重新解析 latest。文件 SHA-256 仍会读取原文件字节，且本地来源仍沿用 master→Worker 文件传输，不表示零拷贝、无预读或性能优化已完成。

所有文件的物理 Schema 须一致；用户列按名称和准确类型映射，只接受已知 Hudi 元字段。旧 v1 投影读取记录及其已有扫描文件继续可读，不自动转换或重新生成。配置、原文件或旧扫描副本变化/缺失时拒绝。读取记录由使用者管理，当前不自动回收。

## 写入、确认与恢复

默认 `--write bulk-insert` 中，Worker 只生成计算结果；master 已选择有效输出并生成单个 `result.parquet` 后，适配进程把数据转换为 HoodieRecord，再调用 `bulkInsert(autoCommit=false)`。单次最多 100000 行，显式检查记录及全局错误。

原生 Writer 完成后先持久保存 `ready`，在同一存活客户端上接收 `commit` 控制命令，再显式提交。Java 进程可直接运行 `.deps/hudi/run write TABLE OPDIR OP INPUT`，等待标准输入的一行 `commit`；CLI 自动发送该命令。查询成功要求重新读取原生 completed commit metadata，匹配 operation ID 和请求摘要。

```sh
./build/cspark hudi-status /absolute/orders /absolute/original-job/hudi-operation
./build/cspark hudi-resume /absolute/orders /absolute/original-job/hudi-operation
./build/cspark hudi-abort /absolute/orders /absolute/original-job/hudi-operation
```

恢复先检查 active/archived timeline 的精确原生提交及附加身份。已提交则确认原结果；不会因为当前 head 已前进而再插入。无确定结果保留 `unresolved/Unknown`，不能凭本地状态或超时宣布失败。原生 completed rollback metadata 确认某次尝试已回滚时，status 可返回 `rolledback=INSTANT`，它不表示整个逻辑操作已放弃。

原执行已退出时，resume 根据 pending instant、原生 pending rollback plan 或 completed rollback metadata 决定继续原生回滚还是确认已回滚，然后从保留输入生成新原生 instant，沿用逻辑操作身份。回滚已完成但本地记录未更新时，不再仅因旧 pending instant 消失而停在 Unknown。不是复用旧 WriteStatus 的跨进程续交，不重新计算 SQL。已提交操作拒绝 abort；输入、操作记录或原生证据丢失则停止，不能换身份盲目重放。原生 rollback 入口在该版本已 deprecated，后续升级须重新验证。

计算输出、操作记录、表内操作目录登记和读记录均须保留。适配不实现广泛 orphan 删除，也不回收原生文件。CLI 的 Ctrl-C/断线不代表原生写入被撤销；确认 Java 进程已退出后再恢复，状态以原生证据为准。

## 分布式原生 Writer 原型

```sh
./build/cspark hudi-sql /absolute/new-job --table /absolute/orders \
  --input /absolute/input.parquet --sql 'SELECT user_id,amount FROM t' \
  --worker HOST1:PORT --worker HOST2:PORT \
  --write distributed-bulk-insert --operation distributed-one
```

该入口复用 SELECT 计算结果作为保留输入，再交给一个写入 Stage DAG：hash 分发为两个逻辑分片，两个 WriteTable 任务各自执行原生 `HoodieCreateHandle`，写 Hudi base files 与 direct markers。当前使用静态 `--worker` CLI 入口，不接常驻 Query service 的表写入；需要 2–32 个不同 Worker 地址（当前逻辑写分片固定为 2）；这些进程须能访问相同绝对路径的表、操作目录和相同版本的 Hudi launcher。当前只验证同机 loopback，不支持物理多机或远端文件系统；拒绝已启用 metadata table 索引的目标。

一个协调端 Java 客户端持有操作锁，创建 instant，执行原生 preWrite/inflight 转换并最终 commit。它启动 CLI 的内部 `hudi-dispatch` 来复用现有 NetworkCoordinator 与 Attempt 调度；不启动 Spark。CLI 注入的 Worker 回调只负责调用原生 Worker 写入。Remote v6 仅携带有界、不透明的 native-write context；master 不解释 Hudi timeline 或 write stats，普通 TaskSpec/计算算子及 Catalog publication 契约保持原样。

每个 Attempt 先持久分配独立 UUID file prefix；Worker 持有 epoch 共享文件锁及 Attempt 独占锁，完整关闭原生句柄后保存全量 native write stats、输入摘要、文件摘要和行数。相同 Attempt 在 Worker 内幂等接收；已产生部分写入且没有完整 receipt 的 Attempt 不原地重写。失败后的新 Attempt 使用新 prefix。原生 BLOOM 信息在文件中生成，不更新外部索引。

master 在选择结果前，调用连接器校验 receipt 身份、行数、路径、文件字节与 SHA-256。写入 Stage 完成后，CLI 从调度器选中的完整结果发布精确选择列表；原生协调端逐项重验，检查分片唯一性与总行数，再调用原生 commit/finalize；marker 中未选中 Attempt 的文件交给 Hudi 原生 finalize 清理。原生提交 metadata 仍绑定 operation 和 request，不从成功 RPC 推断提交。

提交与恢复前，连接器用 epoch 独占文件锁封闭旧轮次。若 Worker daemon 已退出但 Java 子进程仍写入，拿不到独占锁就停在 Unknown，不回滚、不提交；必须先等待/终止该写进程。封闭状态持久化后，迟到的旧写入请求被拒绝。恢复用原 `hudi-resume`：先确认 active/archived commit；未提交则在围栏后原生回滚，并从保留输入启动新 instant。恢复不继续旧调度查询，也不跨进程复用旧 WriteStatus；普通 `resume-query` 不是该写入的恢复入口。

这是同机共享目录上的分布式写入原型，仍有显著成本：SELECT 最终结果先物化、写分发阶段保留普通 Parquet 交接和 Coordinator 镜像、适配器读取与校验数据；不是流水线直接落表，也不宣称性能或 JVM 内存受 Worker DuckDB 预算控制。仍无推测执行、并发原生写者、MOR、分区、PG 直接 DML 或 HA。实际验证见[分布式写入交付记录](../../work-items/hudi-distributed-writer.md)。

## 未完成功能与待验证事项

下表是当前缺口，不是已授权排期；总体语义以标准设计第 7 节为准。

| 事项 | 当前状态 | 后续完成条件 |
|---|---|---|
| 常驻 Catalog/PG 入口 | Hudi 与文件表为 CLI 原型，未自动接 resident Catalog；PG 业务 INSERT 仍拒绝 | 固定来源与 Schema 在正式入口绑定，写入身份贯穿 PG→master→适配，取消/重试/恢复闭环验收 |
| 物理多机及远端存储 | Hudi 仅同机共享绝对路径；本地文件锁不能外推成跨机器围栏 | 选定存储与原生锁/协调机制，处理旧 Worker 活写、网络分区及提交未知，原生引擎复验 |
| 写入交接成本 | 先产生 SELECT 结果，再 hash 分发；普通 Parquet 与 Coordinator 镜像仍存在；固定两个逻辑写分片 | 在既有 Stage/Attempt 边界内减少物化与镜像、明确任务粒度；保持有效选择、错误与恢复语义，测量成本后再声明性能 |
| Hudi 格式扩展 | MOR、分区、upsert/delete/overwrite、Schema 演进、DECIMAL/嵌套类型未接入；metadata table 索引目标拒绝分布式写入 | 每项单独确定原生 API、索引/日志/维护副作用、Schema 与算子支持，使用原生引擎双向验证 |
| 并发写者与原生维护 | 单写者且关闭自动 clean/archive/clustering；本地锁仅约束本适配器 | 按原生并发控制协调外部写者及维护任务，验证冲突、活跃读取保护、未知提交与安全回收 |
| 读取保护与回收 | Hudi 依赖文件保留配置，没有原生 read pin 或自动回收；操作目录、输入、receipt 须保留 | 明确引用/保留生命周期；活跃读取、崩溃恢复及历史证据均不受清理破坏 |
| 无事务文件表扩展 | 只发布一个不存在的新文件，没有表级 append/overwrite 或多文件原子发布 | 先声明来源特定的发布与失败语义，不从普通文件操作推导事务保证 |
| 跨表和多语句事务 | 同格式跨表、跨格式跨表原子提交均未实现；也无全局一致读快照 | 另行确定产品需求和可实现的原生协调协议；当前不能用逐表 commit 或补偿替代原子性 |
| HA、平台与资源 | 无协调端 HA；新路径验证仅 macOS ARM64 loopback；Java 内存不在 DuckDB 预算内 | 固定制品在 Linux/物理环境验收，明确进程所有权与资源管理；分别记录正确性和性能 |
| 依赖与分发 | Hudi 核心制品有摘要检查，传递依赖未完整锁定 | 完整依赖锁定、可重放离线部署与第三方许可/分发核验 |

原生引擎验证分层推进：当前以 Spark/Hudi 比较完整行多重集合，并检查固定旧视图、原生提交/回滚/归档证据和真实进程退出。扩展场景需要补充相应双向读写、冲突和维护检查；静态设计、构建成功及 loopback 测试均不能代替这些验证。合并说明见[本分支交接](../../work-items/open-table-merge-handoff.md)。

## 验证入口

```sh
ctest --test-dir build -R '^(file_tables|hudi_cow|hudi_distributed)$' --output-on-failure
```

配置时存在 `.deps/hudi/run`、`.deps/hudi/oracle` 和 `CSPARK_S3_TEST_PYTHON`（复用已有 PyArrow 测试环境）才注册 Hudi 集成测试。测试采用两个真实 Worker、独立 Spark/Hudi oracle，比较完整行多重集合，并覆盖固定旧视图、原身份确认及原生写入进程退出。测试故障由 `oracle/Probe.java` 的独立 Java agent 在测试进程中制造，正常启动不加载 agent；Byte Buddy 1.14.18 仅为测试依赖。覆盖提交完成/回滚计划持久化/回滚完成后、本地记录更新前的真实 SIGKILL，并执行原生归档后确认。只构建成功不构成互操作验证；初版证据见[原型交付](../../work-items/open-table-prototype.md)，当前证据见[补强记录](../../work-items/open-table-hardening.md)。
