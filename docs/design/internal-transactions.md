# 内部表 transaction

本页从[元信息与表访问设计](metadata.md#内部事务表与外部表访问)链接，是内部表事务的详细设计。内部表、外部事务表、外部非事务表分开；本页只规定内部表。操作入口见[使用说明](../guides/tables/internal.md)，测试选择及验证要求见[测试规则](../testing/README.md)。

## 存储与事务模型

内部表的元信息、版本可见性和事务由 cspark 自己实现，不调用 iceberg-cpp。数据文件编码独立于事务层，当前格式边界为本地无分区 Parquet。内部格式不声明 Iceberg wire/on-disk 兼容，外部 Iceberg/Hudi 和非事务文件保持各自格式及权威。

借鉴固定 iceberg-cpp 参考版本 `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `transaction.cc`、`update/fast_append.cc`、`update/overwrite_files.cc`：不可变文件、基于固定版本构造快照、提交时验证基准、原子替换表头。当前独立实现这些机制，不复制其 manifest 编码，也不声称完整移植其冲突重试算法。追加重试另外参考固定 Apache Iceberg 1.10.0 [SnapshotProducer](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/SnapshotProducer.java) 的 refresh/apply、仅对 CommitFailedException 进行有限退避重试、CommitStateUnknownException 直接向上传播的机制。v1 使用完整文件集合，保留读取与既有操作恢复。v2 快照采用分层文件描述：快照内嵌 manifest-list，manifest 保存 Parquet 描述，append 复用旧 manifest，overwrite 只引用新 manifest。参考固定 Iceberg 1.10.0 [FastAppend.apply/writeNewManifests](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/FastAppend.java)，不复用其 Avro 编码。元信息及日志各不超过 8 MiB；完整扫描及 Catalog 引用索引仍需枚举所有文件，未实现增量扫描规划。

一个 CatalogSnapshot 保存稳定 table ID、名称、revision、Schema 与不可变 metadata 路径。v1 的 `CSPARK_INTERNAL_TABLE 1` 元信息保存相同身份、revision、operation ID、parent metadata、稳定字段 ID/类型/可空性，以及每个数据文件的 encoding、绝对路径、行数、字节数、SHA-256。内部 snapshot ID 使用本表 Catalog revision。后续数据格式扩展必须增加对应 Reader/Writer 和验证，不得只修改扩展名。

## manifest 分层与复用

新写入采用 `CSPARK_INTERNAL_TABLE 2`，身份、Schema、父版本不变，文件清单替换为内嵌 manifest-list。每项包含 kind（manifest/legacy-v1）、绝对路径、元信息字节数和 SHA-256、文件数、总行数和数据字节数。列表完整描述本快照的有效集合，不沿 parent 链合并差量。尚未拆出独立的 manifest-list 对象，不做多级树索引。

`CSPARK_INTERNAL_MANIFEST 1` 包含 table ID 和完整 Parquet 文件描述（path/rows/bytes/SHA-256）。新写入以最多 512 个文件分片，在本操作目录生成 `manifest-N.txt`。格式解码器单 manifest 最多 10000 个文件，v2 索引最多 10000 项、声明文件总数最多 1000000，单对象 8 MiB。**这些是格式防护上限，不是运行容量承诺**。分层索引将 10000 项/1 MiB 限制应用于快照直接根集合和每个 manifest 成员集合，而非全表数据文件并集；直接根包含 metadata、parent 与 manifest。本次写入的所有权登记仍受原 10000 对象/1 MiB 上限约束，RPC 帧仍为 8 MiB。v1 平铺路径仍受原全表限制。

prepare 通过确定性编码计算新 manifest 指纹，将描述写入不可变 operation.txt；不用先生成未预留对象。seal 在 reserve 后发布数据和新 manifest，确认真实指纹，最后发布候选快照并 seal 完整引用。append 只增加本次 manifest，候选重试保留同一路径/内容，不重写已有 manifest；overwrite 不引用旧集合。创建空表是零 manifest，零行写入仍产生一个包含零行数据文件的 manifest。

已有 v1 快照可作为只读 legacy-v1 manifest 桥接：绑定原快照字节数/SHA-256，读时核对 v1 格式、table ID 和完整 Schema，再读取其文件集合。仅支持 v1 桥接，不递归解析任意快照图；不改写旧文件。已存在 operation.txt 的版本决定恢复编码，旧 v1 操作仍按原完整列表编码提交，即使重试基准已经是 v2；不更改原日志/回执含义。旧二进制不能读新 v2 元信息，需要协同升级读写端。

读规划逐 manifest 检查指纹、表身份、摘要与真实清单的一致性，并拒绝跨 manifest 的重复数据路径、缺失对象及溢出；失败不能降级为空表。引用收集仅在注册新 manifest 或一次性导入旧 manifest 时展开文件，完整关系通过分层索引保留；legacy 桥接与 parent 重合时根去重。历史快照继续永久保留；显式 reclaim 仅删除本操作拥有且获确认、已围栏的 manifest/metadata/数据，复用的旧 manifest 归原操作并受历史引用保护。

manifest 分层减少快照及候选日志中的数据描述复制；引用索引复用 Catalog 的 manifest 成员关系。prepare/rebase 在 v2 基准上只读快照索引；正常 seal/commit 的索引工作量为根/manifest 数量加新成员规模，不再把历史文件复制进每个快照。读规划仍展开全文件，一次性旧索引导入、旧展开式查询以及回收查询另计；没有运行性能测量，不宣称整个 SQL 或提交只与新增文件数相关。未增加 manifest 合并、分区统计裁剪、缓存、独立清单服务、快照 GC 或分布式存储。接口与使用范围见[内部表说明](../guides/tables/internal.md)；功能验证与性能测量须分别给出制品、范围和实际报告。

<a id="catalog-两层引用索引t05"></a>
## Catalog 两层引用索引

Catalog 保留原 `write_references` / `snapshot_references` 平铺表和封存标记，增加不可变 `reference_groups`（规范化对象 URI、table ID、元信息字节数/SHA-256）、`reference_group_members`（group URI → leaf URI）及 `write_reference_groups` / `snapshot_reference_groups`（操作/快照 → group）。仅两层，不允许成员本身成为 group 或 group URI 作为已有成员；不做任意递归图和组级 GC。

`register_reference_group` 要求 Prepared 请求、本操作确认发布的 group 对象，或同表历史 metadata 桥接。组成员必须未被围栏，已拥有文件须属于本操作且有 checksum 确认，或归已提交操作；可信旧来源允许无 owner。外部 group metadata 需要属于同表历史快照；本操作 checksum 确认与对象描述必须一致。组与成员一旦登记不能改写，原样重放只确认原记录。Catalog 不读取 manifest，不独立证明内容；绑定与解析由内部 transaction 完成，沿用可信发布确认边界。

新 v2 seal 首先确认已有 group 的 table ID、大小、SHA-256；已索引的旧 manifest 不重读成员。对未索引的继承 manifest 做一次完整快照联合校验，再逐片登记；新 manifest 校验并登记一次。`seal_reference_groups` 在同一 SQLite 写事务登记 metadata/parent/group 直接根、关联 group 并封存；新接入 group 逐成员验证，已经被历史快照保护的 group 只检查其对象状态。group 的成员关系保持不可变，历史快照永久保留，所以可跳过已保护组的旧成员扫描。

commit 在原 SQLite 原子提交点校验根和 group，复制根及 group 关联到历史索引，与 CAS、回执、终态一起生效；不复制 group 成员。rebase 原子清除旧操作根/group 关联及 seal，保留所有权、发布确认和不可变 group；重新 seal 后才可提交。Unknown 仍先查证，任何网络失败不授权换身份或清理。

文件预留和 orphan 围栏都增加 group 成员可达性检查：由 Prepared/Committed 操作或历史快照关联的 group，其成员也受保护；group 对象自身作为直接根受保护。没有被关联的组记录本身不构成保留根；放弃后仅原有确认、所有权与围栏条件满足的文件可回收。跨角色的确认、取消与恢复入口不变。

兼容采用增量建表，不重写旧行。v1 继续平铺。已封存的 v2 平铺事务若展开闭包完全一致，允许新版按原 seal 恢复，但不会静默迁移其记录。新事务可以引用一次性导入的旧 manifest 成员集合。旧 `references` / `snapshot_references` 继续返回完整去重展开结果，超过 10000 项或 1 MiB 明确失败，禁止截断；新 `reference_index` / `snapshot_reference_index` 返回有界根和 group 描述，不展开。旧 backfill 对已有分层索引只能确认完整闭包，不能更改表示。

兼容指新版程序读取旧数据库和恢复旧操作，不意味着旧二进制理解新 group 的回收保护。Catalog 服务与客户端需一起升级；引入分层提交后不能直接降级运行旧 Catalog 服务/回收器。未实现自动回填整个库、过期、后台清理或 HA。

## 状态与提交点

| 状态/证据 | 含义 | 可做的操作 |
|---|---|---|
| operation.txt 已持久化，Catalog 尚无 intent | 逻辑请求已固定，尚未登记 | 按原日志登记并恢复 |
| Prepared，无完整引用集合 | 尚有文件未交接 | 原文件或已验证持久副本可继续封存；不能发布可见版本 |
| Prepared，完整引用集合已 seal | 候选快照及文件持久化完成 | commit 或显式 abort |
| Committed + 不可变回执 | 表头、历史快照、回执、终态同事务持久化 | 返回原结果；禁止 abort/reclaim |
| Aborted | 永久禁止该身份提交 | 只回收获确认、拥有且可围栏的对象 |
| Unknown | 调用方不知道请求结果；不是另一持久状态 | 原身份查证/重放；不能推断失败或删除 |

复用既有 CatalogStore 的 SQLite `BEGIN IMMEDIATE`：核对预期 table ID/revision、写入候选 snapshot 和字段、更新当前表头、保存操作回执、将 intent 置 Committed、写入历史引用索引，在同一事务中提交。没有第二个可写表头。RPC/COMMIT 异常保留 Unknown；同参数重放返回原回执，后续表头变化不影响旧结果。

overwrite 和 create 继续严格 OCC。append 只对 Catalog 明确返回的 head CAS 冲突（`CatalogRevisionConflict`）自动刷新：校验最新表身份、完整 Schema 和内部格式，将最新 manifest 集合加上本操作原来选定文件对应的 manifest（v1 恢复仍使用文件集合），再以新 revision 原子提交。不重跑 SELECT，不改变 operation/query/Task/Attempt 或数据文件。即使 SELECT 读取目标表，也仍读取原固定快照；本机制不是可串行化事务。append 可以排在已提交 overwrite 后，仅保留 overwrite 的最新集合再追加自己的文件；旧基准文件不会复活。overwrite 在 append 之后仍因旧基准冲突，绝不自动 rebase。

原始 operation.txt 永远不变。每轮 `retry-N.txt` 保存完整候选，先持久化，再以 `rebase_write(previous,next)` 原子切换 Prepared intent 的完整参数并清除旧引用 seal；数据所有权及发布确认保留。发布使用独立 `snapshot-retry-N.txt`，不会覆盖旧 metadata。Catalog 中当前 payload 是候选轮次的权威；`write_request` 与本地日志匹配后恢复，最多存在一个尚未应用的后继轮次。重放切换响应丢失的同一 previous/next 幂等；旧候选提交被 payload 校验围栏。

每次 seal/commit 最多进行 8 次自动刷新；commit 使用 10ms 起、320ms 封顶的指数退避。一个 operation 最多持久化 64 个刷新轮次，耗尽后保留 Prepared，返回冲突供人工确认/放弃。prepare 对尚未登记就已过期的 append 基准也允许一轮刷新。所有候选仍受完整文件集合/引用/元信息大小上限约束；超过上限明确失败，不无限重试。

任何网络、存储错误或提交结果未知都不触发换轮、自动放弃或删除；重新使用原 operation 查询/重放，先确认回执和当前 payload，再继续。仅 head CAS 冲突可刷新，Schema、身份、引用、数据校验及其他冲突不能借刷新绕过。status/abort/reclaim 只解析当前候选，不应用未完成的后继切换。已终止请求不能因后继日志复活。

## 计算交接与业务可见性的边界

| 交接 | 完成证据 | 失败/未知的处理 |
|---|---|---|
| master → 内部 transaction | 当前查询完整选中 Attempt 集合，固定目标身份、Schema、模式及 operation | 不接收目录扫描猜出的集合，不重跑 SELECT 补齐已改变的请求 |
| transaction → 文件发布与引用封存 | 不可变日志、拥有文件的发布确认、候选快照与完整引用 | 未 seal 不发布表头；部分文件成功仍不代表业务可见，保留原身份恢复或显式放弃 |
| transaction → Catalog 提交 | 原子版本校验、表头、历史引用、回执与终态同事务完成 | 仅明确 head CAS 冲突允许有限 append rebase；Unknown 先查回执，不换 operation |
| Catalog → 查询确认 | 返回与原操作/目标一致的持久提交结果 | 表头后来前进不覆盖旧回执；迟到取消、客户端断线或 Query release 不撤销已提交事实 |

读取持有、写操作所有权和历史引用是不同保护。计算已交接为持久文件后，事务恢复可以不依赖原 Worker；这不授权复活已失败的查询或重新执行其输入。回收只依据现有 Aborted、所有权、引用和围栏合同，不依据 Query 目录是否存在。

后续 Schema 演进、跨表原子性或快照过期都需要重审身份/冲突/回收契约；本表不扩大当前单表写入范围。现有提交调用链见[模块参考](../reference/modules.md#跨模块主链路核对)，原生表格式事务不沿用该自有状态机。

## 请求、文件与恢复

`InternalWrite` 绑定 operation ID、query ID、模式、完整固定基准、Schema、每个选定 Task/Attempt 的路径、行数和指纹。写入交接要求一个终端 Stage、每 Task 一个 Parquet 文件，包含零行文件；同 Task 多个 Attempt、重复路径或其他 Query 明确拒绝。创建空表没有 Task 输出。计算层对终端完整性的判断归 master；事务层验证收到的集合且禁止重放时更改集合。

warehouse 的 `operations/OPERATION/` 保存不可变 operation.txt、snapshot.txt、manifest-N.txt、追加重试的 retry-N.txt/snapshot-retry-N.txt 以及 data-N.parquet。operation.txt 在 Catalog begin 前完成同步和无覆盖发布；相同操作身份参数不同立即拒绝。数据复制前登记路径所有权，复制后核对 SHA-256、footer 行数、字段名称/类型，并验证必填列无 NULL，再登记发布回执。字段身份由固定 Schema 管理；Schema 演进尚需独立设计，Parquet 按固定列名/顺序读取，不要求文件携带 Iceberg field ID。

所有必要文件持久化后，封存候选快照及完整引用。仅封存不改变读者可见性。恢复可以复用已发布的持久数据副本，不要求原 Worker/master 输出存在；缺少持久副本及原输入时拒绝，不重跑计算。进程间对单操作使用文件锁，配合同一 Catalog 的原子状态转换串行化重放、提交、放弃和回收。目录必须是可信稳定的本地目录；单一 warehouse/Catalog 绑定由部署维持，不支持不同 Catalog 实例共享可写 warehouse。

`internal-sql` 在计算完成并取得完整选定输出后 prepare。计算前或交接日志形成前 master 崩溃会使查询失败，不能通过事务 resume 恢复或接续计算；计算完成后如持久文件未全部复制且来源丢失，必须显式放弃。

## 读取与回收

先从 Catalog 固定一个 revision，校验自有元信息中的 table ID、名称、revision 和 Schema，再交给计算层精确文件集合与 SourceSnapshot。历史快照永久保留；overwrite 不删除旧文件，故固定读者不需要额外租约才能保住本期拥有的历史文件。外部人为修改/删除 warehouse 不在保证范围。

不做已提交快照过期、数据 GC 或全仓库 orphan 扫描。显式 reclaim 只接受已确认 Aborted 的操作，使用 Catalog 既有引用索引和永久围栏，再核对操作目录、文件大小及 SHA-256 后删除获确认的文件。日志、锁、未确认预留及 staging 保留。已提交、未知或被历史快照引用的对象不能删除。数据不立即自动回收是有意的保守边界，不声明空间自动收敛。

## 当前边界

当前事务边界为本地、单表、单次写入、append/全表 overwrite；PG 接入见[内部表指南](../guides/tables/internal.md)；不包括跨表或多语句事务、全局一致快照、分区演进、Schema DDL、行级更新/删除、S3/HDFS 写入、HA 或物理多机。CLI 使用现有编译与分布式计算入口，不从 SQL 字符串中另建事务语义。扩展入口、数据格式和隔离级别须分别验收。


## 写入交接问题与后续边界

以下由原路线图问题归位，在 `e3b032d8` 静态复核了 [Coordinator](../../src/master/query/coordinator.cpp) 的 `prepare_result_files/download_result_file/finish_table`、[INSERT 组合](../../src/cli/cluster.cpp) 的 prepare→seal，以及[内部事务](../../src/transaction/internal.cpp) 的 `prepare/seal_locked`。未运行崩溃、清理交互或第三方存储实验；不据此宣布故障已发生或新能力已实现。

<a id="write-storage-handoff"></a>
### 存储直写与元信息交接

- 分类：未实现目标；状态：待讨论；主 owner：本节，存储接入配合。
- 当前交接：Worker 生成 Parquet，Coordinator 将完整选中输出交接到 Master，再由内部事务发布到 warehouse。第三方存储接入后，目标是由 Worker 写入事务认可的存储，Master 只交接选中文件元信息；现有本地路径不是本项已确认缺陷。
- 最小下一步：先明确第三方存储能力、事务接管与身份/完整性合同，再决定直写范围；验证选中 Attempt、未知提交及失败清理，不单独建设另一套临时传输机制。尚未形成直写接口或验证证据。

<a id="write-preseal-ownership"></a>
### 封存前数据接管与失败收尾

- 分类：静态风险；状态：待核实；主 owner：内部事务，计算层只承担既有选中输出交接。 在 `4bada02f` 再次静态核对 `prepare/seal_locked` 与交接入口，未运行崩溃/清理测试；不改变前述条件风险的分类。
- 触发与依据：`prepare` 持久化 operation 和临时源路径，`seal_locked` 才逐文件发布事务拥有的数据。两者之间崩溃或 seal 部分失败时，若未复制的源随查询/旧会话清理而消失，Prepared 操作可能无法继续完成。
- 现有保护与边界：已发布持久副本可在恢复时复用；缺少副本和原输入时明确拒绝，不重跑计算。已提交数据受原持久回执及引用保护，尚未确认本项导致已提交数据损坏。已补核正常Query release和消费过期的目录清理路径；其余调用方与崩溃交错未穷尽，不能写成必现泄漏或损坏。
- 交接补证（`f44d239b`，E3局部静态核查）：`Coordinator::finish_table` 将选中输出复制到查询目录的 `table-output`，仅设置进程内交接标记；`cluster.cpp` 的写入 publication 回调顺序调用 `tx.prepare→tx.seal→tx.commit`，异常按原 operation 报未确认。`QueryService::release` 在执行终态后删除 `root/query_id`，消费过期也走该释放路径。因此 seal 在全部持久副本形成前失败、且随后发生 Query release/过期清理时，未复制源有具体的删除路径；不是仅凭崩溃推测源会丢失。原 operation、已确认持久副本及 Catalog 证据不由该目录清理删除。
- 性质与影响：生命周期设计/实现归因仍待讨论，影响为恢复可用性；若未复制源被清理导致该次操作无法 resume，条件影响可按 S2 评估，实际频率及规模待定。未确认已提交数据损坏或重复写入，不评为 S0/S1 数据损失。
- 反证与证据界限：`InternalTransaction::commit` 优先查询原 operation 的持久提交回执，只有明确版本冲突才做有限 append refresh；`reclaim` 要求确认 Aborted 并核对所属目录和指纹。`tests/transaction/internal_test.cpp` 有 prepare后删除源、commit拒绝再abort的断言，以及prepare-only不被当作已发布回收的断言；本次只读，未运行。尚未核对全部Catalog底层原子性、真实RPC丢回复交错或跨进程清理实验，E3不标为全面完成。
- 最小下一步与验证：核对临时源清理和恢复调用链，再确定事务接管时点、无法继续时的确认/放弃/回收责任；覆盖 prepare 后退出、部分复制失败、原源缺失和显式放弃。不能通过无限保留计算会话解决，也不能将提交未知当作可回滚。
