# Shuffle 接口、驻留与格式对照

现行合同由[分布式执行设计](../design/distributed-execution.md#shuffle-block-storage)拥有；本文记录固定上游依据、适配取舍与实验范围。2026-11-05 用户明确授权完整实现和验证；实现状态以源码与实际报告为准。实现、范围回归、两组介质对照与格式评估已完成；生产编码保留Parquet；当前默认启用512MiB受管输出，显式预算0保留文件回退。

## 固定依据与采用边界

Spark v4.0.1 实际阅读：`ShuffleManager.scala` 的 register/getWriter/getReader/unregister；`ShuffleWriter.scala` 的 write/stop；`ShuffleReader.scala` 的 read；`shuffle/api/ShuffleDataIO.java` 的 driver/executor 分离；`ShuffleMapOutputWriter.java` 的完整可用提交、abort 和可选元数据；`ShufflePartitionWriter.java` 的字节输出、可选 channel、流关闭与后端资源关闭分离；`ShuffleBlockResolver.scala` 的逻辑坐标→ManagedBuffer；`ManagedBuffer.java` 及 `NioManagedBuffer` / `FileSegmentManagedBuffer` 的不可变内容、持有/释放和内存/文件段实现。

写出/恢复对照已阅读相同 tag 的 `SortShuffleManager`、`ShuffleExternalSorter`、`LocalDiskShuffleMapOutputWriter`、`DAGScheduler`，以及 `UnsafeShuffleWriterSuite` 的无spill最终写出、spill合并及失败清理；`DAGSchedulerSuite` 定向读取了单阶段FetchFailed后重算、连续失败上限、SPARK-5259依赖登记及SPARK-19263旧代迟到完成；保留原DAG/Tracker权威，不迁入Spark executor/host失效策略。未运行 Spark 上游测试，不声明迁移完整 Spark Shuffle、Netty或插件机制。

DuckDB 固定 2.0.0，源码归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。已阅读 `DataChunk::Serialize/Deserialize`、`Vector::Serialize/Deserialize` 及 `test/serialize/vector_deserialize_test.cpp` 的嵌套类型/越界拒绝，Parquet writer回调和本地文件关闭路径。原生序列化可作为候选，不证明已满足全部中间类型、聚合状态、损坏与跨Worker版本合同；未运行上游测试。

采用不可变块、完整可用后提交、逻辑身份/位置分离、显式读者持有和失败撤销；保留 C++17、现有 gRPC、DuckDB 计算/内存/spill、OutputTracker唯一选择和固定输入重算。Spark Reader的记录迭代器适配为DuckDB批次；Spark递增分区写顺序不能直接套用本项目交错Hash输出。内存就绪不要求磁盘备份完成，但不等于活跃通道可读。

## 范围与验收

| 子项 | 完成标准 | 当前状态 |
|---|---|---|
| 存储读取句柄 | 内存/文件路径都能原子发布、按需读取、撤销后排空，原文件入口保持兼容 | 最终范围回归通过 |
| 生产端内存/异步驻留 | 内存完整即能交付；预算/后台落盘/读者/取消/失败与清理保持一致 | 最终范围回归通过 |
| 格式独立 | 中立字节接口；固定DuckDB候选实测后决定生产默认，未入选候选不宣称生产协议完成 | Parquet保守默认；原生批次完成隔离实验，未接入生产协商 |
| 恢复与正式路径 | 块丢失、重复获取、重试、取消、多输出和最终结果/表边界有真实证据 | 正式PG、表写入、受管块丢失重算及最终范围回归通过 |
| 实验与默认选择 | 固定介质比较格式，固定格式比较介质；报告端到端和驻留/溢写成本 | 两组Q72介质对照及隔离格式实验完成；保留保守默认 |

已有 Q72 trace 只提供生产端输出与关闭成本线索，不证明任何本目标实现收益。实验保留同文件 oracle、相同资源及真实生产/读取边界；失败/差异样本不用于等价性能宣称。开发迭代只做聚焦检查，最终制品完成后一次范围匹配回归；代码、文档和隔离独立review均完成才关闭目标。没有推送或nightly归档授权。

## 开发验证与格式选择

实际本地报告：

- [受管Parquet/Shuffle/RPC/module](../../runs/test-runner/20261105T141719Z-3cae9fbc/report.json)。
- [1MiB输出预算正式PG原生查询](../../runs/test-runner/20261105T142306Z-bd31aa3b/report.json)；首轮暴露Broadcast包装漏传read_at，修复后通过。
- [1MiB输出预算Worker/输入预算/分布式聚合/INSERT](../../runs/test-runner/20261105T142502Z-e4d5cb91/report.json)。
- [低FD上限2048块与混合RPC发布](../../runs/test-runner/20261105T143406Z-f5cf3bb3/report.json)；独立隔离审查指出封存后每块永久持FD，现改为关闭写FD、读取短暂打开。
- [受管块唯一spill副本删除后重算、删除失败收费及停机读者](../../runs/test-runner/20261105T143525Z-259c902f/report.json)。

[格式实验报告](../../runs/test-runner/20261105T143049Z-20136c49/report.json)与[20个样本](../../runs/test-runner/20261105T143049Z-20136c49/shuffle-format-samples.json)：本机arm64 Debug制品、同一128MiB输出内存store/磁盘0、单线程DuckDB生产和消费各256MB、RPC回环且接收端均写临时文件。数据是120,000行4个整数列与一个空/宽字符串列，非SF10；每类每格式1个预热和4个交替正式样本。生产计时包含生成/编码/封存，传输包含发布与RPC下载，消费包含扫描绑定及聚合；独立完整行袋比较在计时外。原生Scanner一次解码一个有16MiB长度上限的DataChunk帧，不将其当作通用生产协议。

| 数据 | Parquet字节 | 原生字节 | Parquet编码/传输/消费/总中位数(ms) | 原生编码/传输/消费/总中位数(ms) |
|---|---:|---:|---|---|
| 窄列 | 414539 | 4341132 | 35.05 / 6.44 / 4.43 / 45.96 | 14.82 / 25.69 / 8.95 / 51.38 |
| 宽字符串 | 2025068 | 27670249 | 50.99 / 9.19 / 15.96 / 80.08 | 19.74 / 73.97 / 21.59 / 115.30 |

各项中位数来自不同样本，不相加推导总时间。全部结果完整行袋一致。所测原生编码更快，但字节量约10.5/13.7倍，总链路中位数更慢；样本小、回环及单线程Scanner限制不能外推生产结论。决定保留Parquet生产默认；原生格式若进一步推进，仍需完整类型/聚合状态、版本、解码资源约束、损坏输入与正式Stage消费适配，不因本实验通过即新增生产协商或改变结果/表格式。

## 独立审查与清理闭环

隔离完整源码快照位于本checkout的 `runs/shuffle-block-review/`，按foundation/store/final/lifecycle清单分别固定；审查agent未参与实现，只做静态审查，没有运行测试。复审确认两项P2修复：封存块永久FD改为按次读取FD；spill每次打开和读完核验封存文件身份/内容戳，防止本地可信回执接受替换或等长修改。自查将生产spill纳入原Attempt目录并在CleanupClaim状态锁外释放块，保留物理删除确认。最新lifecycle快照复审无新可操作缺陷，不等于已完成生产容量证明。

补充实际报告：[文件替换/改写、块丢失重算与FD压力](../../runs/test-runner/20261105T144142Z-c43d3ab1/report.json)，[Attempt清理域调整后的Worker/输出/重算/FD](../../runs/test-runner/20261105T144436Z-ae70f1b5/report.json)。最终制品证据列在下节，历史迭代报告不拼成最终全仓通过。

## 最终制品验证

实现源码与独立lifecycle快照哈希一致。最终验收分三个预定配置完成，不拼接开发轮次冒充本轮通过：

- [文件保守配置20项主检查及文档/runner](../../runs/test-runner/20261105T144659Z-599924bc/report.json)：包括Worker输入/计算/Immediate和Buffered输出、FD压力、RPC混合/跨进程/流量回收、原有及受管块丢失恢复、PG原生查询/聚合/INSERT、模块归属与格式实验。
- [1MiB输出内存，正常输入配置](../../runs/test-runner/20261105T144956Z-2c915f2a/report.json)：正式PG原生查询、分布式聚合、INSERT均通过。
- [1MiB输出内存，输入内存0且同机借用0](../../runs/test-runner/20261105T145154Z-3460bb3c/report.json)：正式PG原生查询通过，确认独立关闭路径。

最终回归再次保留[20个格式样本](../../runs/test-runner/20261105T144659Z-599924bc/shuffle-format-samples.json)。该轮与其他回归项并行，性能不作为隔离重复实验：窄列总中位数Parquet15.82ms/原生15.06ms，宽字符串50.51ms/65.07ms。它与前述隔离样本共同说明收益受数据和运行条件影响，不能声称原生格式总是更慢或总是更快；字节量差异保持一致。当时生产默认保留Parquet及原文件配置，受管内存独立开启，未把实验Scanner升级为生产格式协议。

以上不含完整99SQL nightly、集群容量、任意类型原生协议或master重启恢复证明。实验运行不自动归档nightly；Q72两组最终介质对照见下节汇总。

## 介质归因的补充边界

第一组最终制品对照完成9次Q72（各介质一次预热、各三次正式、一次1MiB压力），全部oracle一致；[原始清单](../../runs/shuffle-media/20261105T145038Z/samples.json)。旧文件路径中位数12.520s，512MiB受管内存优先8.363s；1MiB压力单次7.978s。旧文件与新受管路径不仅介质不同：旧路径在逻辑摘要顺序锁外允许并发定位写，新store在有序append中顺序写出并自行封存。因此33.2%的观察差异是整条后端路径对照，不能全归于RAM或异步spill。

需要补同一个store的磁盘/内存交替对照：内存预算1字节小于64KiB页，正数会启用store但任何页预留都失败，因而正长度输出全部走受管磁盘；512MiB配置仍为内存优先、允许后台spill。该设置不修改引擎或关闭正确性校验，沿同一生产入口、Parquet编码、RPC及oracle。保持查询结果保留与表写入合同。没有采集store实际spill字节/RSS峰值，不声称512MiB样本全程无磁盘I/O。

固定源码入口：[Spark ShuffleMapOutputWriter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/shuffle/api/ShuffleMapOutputWriter.java)、[Spark ManagedBuffer](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/buffer/ManagedBuffer.java)、[Spark DAGSchedulerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala)、[DuckDB DataChunk](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/types/data_chunk.cpp)。这些固定依据与源码归档核对分别支持接口/提交/持有/恢复和原生编码实验，不表示运行过上游测试。

trace实验编排补充：[runner验证](../../runs/test-runner/20261105T150024Z-8c5de15d/report.json)、[取锁→预检→失败清理及只读不取锁专项](../../runs/test-runner/20261105T150105Z-48360d1d/report.json)。为避免其他合法作业的固定端口被误判，实际trace先有限等待同一主机锁，再做端口/环境预检；只读预检和标准nightly原行为不变。该脚本增量经独立preflight快照复审，无新可操作缺陷；未扩大容器清理所有权。引擎源码未因此变更。

补齐开启受管输出后的真实生命周期证据：[PG取消/超时、Worker被杀后替换、结果租约、断连与主控丢失，以及网络生命周期](../../runs/test-runner/20261105T151352Z-27834a4a/report.json)均通过。这覆盖此前保守路径之外的配置缺口，未因测试新增改变引擎制品；最终配置验收累计28项。没有将“主控丢失返回08006”写成master重启接续能力。

## 最终介质结论与交付

[最终汇总报告](../../runs/shuffle-media/final/index.html)与[完整分析JSON](../../runs/shuffle-media/final/report.json)列出17次实际SQL、oracle、72/72 trace关联及每次原始报告。全部17/17结果一致；两组各自先预热，再交替正式三对。中途共享窗口只暂停本地编排，当前SQL自然结束，随后再继续；各运行通过既有主机锁排他执行，未中断或接管其他任务。

| 对照 | 文件/磁盘正式样本(s) | 内存优先正式样本(s) | 中位数与证据边界 |
|---|---|---|---|
| 旧文件 vs 新受管512MiB | 12.915 / 12.520 / 11.708 | 8.363 / 8.795 / 7.938 | 12.520→8.363，整条后端路径中位耗时低33.2%；非纯RAM因果 |
| 同受管后端：磁盘专用 vs 512MiB | 8.148 / 7.495 / 7.497 | 8.888 / 7.777 / 8.515 | 7.497→8.515，所测内存配置中位耗时高13.6%，区间有重叠；未证明额外稳定收益 |

第一组1MiB压力单次7.978s也正确，单样本不作稳定收益。各样本inventory输出均133,110,000行；阶段包络与内层计时保留在JSON。旧文件慢任务Finalize中位4.340s，内层Close4.309s；新受管磁盘Finalize约0.032s。新store的写出/封存以及后台I/O未独立分项计时，Close接近0不能解释成整个SQL无I/O。旧文件允许有序摘要之外的并发定位写，新store在逻辑顺序内append并自行关闭，这是已见源码差异；未做内核I/O归因，不能把收益全归于顺序写、压缩或内存。

固定最终Linux制品取自 `20261105t144707z-2b44b8b0`，cspark SHA256 `ef4cc9b1b7117ab3caf78e36167a8ca0a33f4b361f452a9b0022d9501afc9e1f`，PG模块SHA256 `359b7e241aabfb26f0694f0a2a613f6aeff1c9c1750d8c1cf51c42fa0d981d93`。CPU/线程/执行内存/数据保持固定，主机缓存不清；锁等待、构建、EXPLAIN和oracle不在SQL时间内。报告/文档脚本快照摘要可以变化，所有运行仍核验并使用相同编译制品。两组总计17次运行的自有容器均完成清理，不再有本轮测试进程在后台。

选择：继续以Parquet为生产编码，原生批次仅保留实验；该实验交付时保守文件配置仍是默认；后续按用户授权将受管输出默认预算设为512MiB，保留显式0关闭，磁盘仍为独立预算。所测Q72提示新写出后端值得采用，512MiB缓存没有额外稳定收益；不据此选择所有SQL的通用内存预算，也不宣称完整99SQL或集群容量已验证。更大内存、实际spill/RSS峰值及任意类型原生格式均不在本次已验证范围。上述性能样本未归档nightly；Git提交与发布状态以版本历史为准。

## main 集成交互核对

与 main 的异步 Query 清理集成时，开启受管输出的 PG 取消/恢复测试出现后续查询等待容量超时；[原始失败](../../runs/test-runner/20261105T154351Z-b5d2844b/report.json)及[带关闭账本的复现](../../runs/test-runner/20261105T155809Z-c295ee2e/report.json)保留。Worker 已无活动任务，Registry 仍逐项等待已关闭查询，每次成功确认后额外退避一秒，积压使取消任务预留无法及时回收。Registry 改为成功确认后立即推进，未知关闭仍保留预留并退避一秒，注册代次围栏不变；合同见[集群关闭核对](../reference/protocols/cluster.md)。

源码对照 Spark **v4.0.1** [BlockManagerMasterEndpoint](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/BlockManagerMasterEndpoint.scala) 的 `removeRdd` / `handleBlockRemovalFailure`，以及 [BlockManagerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/storage/BlockManagerSuite.scala) 的 `removing rdd` / `SPARK-32091`：异步成功完成与失败处理分离；本项目保留更严格的未知终止预留及单 Worker 单在途机制，没有迁移 Spark 的元数据先删或丢失 executor 容错策略。[聚焦验证](../../runs/test-runner/20261105T160335Z-9f9c66aa/report.json)覆盖已关闭队列突发、未知期间预留、旧代围栏及原 PG 取消/超时/Worker 替换路径，均通过；未运行上游测试。这是集成清理修复的证据，不更新上述固定 Linux 制品的性能结论。

## 默认开启后的99 SQL观测

按用户授权将Worker输出内存预算默认值改为512MiB，显式0仍恢复旧文件路径；磁盘预算保持8GiB，Parquet、状态权威和恢复机制不变。以main `635190a1` 加此默认值改动构建，[单轮报告](../../runs/nightly/20261105t162634z-819c2f42/nightly.html)中SF10全部99 SQL执行成功，98条与同文件DuckDB严格一致，Q39仍有浮点差异。Spark复用原R1–R3，没有重跑。

与同一main的[默认关闭单轮](../../runs/nightly/20261105t161501z-318a93cb/nightly.html)比较，查询总耗时164.331→152.721s（下降7.06%），Q72为8.738→7.977s（下降8.71%）。各一轮、无独立预热，未交替重复，不能归纳为稳定收益或全部介质的因果结论；未采集实际spill字节及RSS峰值。受管输出新增预算与DuckDB等预算独立，仍需按部署总资源留余量。

[Worker默认行为、输出及Shuffle合同检查](../../runs/test-runner/20261105T162614Z-14918bb1/report.json)三项引擎检查通过；该次文档检查因当前checkout缺历史报告失败，恢复原工作区证据文件后[文档检查](../../runs/test-runner/20261105T163022Z-7cabc23d/report.json)通过。单轮容器均已删除；oracle容器日志采集有EOF，结构化结果完整。没有归档nightly、提交或推送。
