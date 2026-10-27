# 原始目标历史验收清单

> 历史归档：本文描述对应旧基线，包含的能力、路径、测试数量、选型与下一步建议不代表当前状态或任务授权。总体设计以[架构与模块边界](../design/README.md)为准，当前使用见[文档索引](../README.md)。

本清单按原始五阶段目标组织。2026-10-22 完成最终审计：五阶段目标在下述明确支持范围内验收通过。物理多机没有可用环境，按原目标要求列为未验证；不以单机或 VM 结果替代。代码、测试执行和部署证据分别记录。

## 要求与证据入口

| 要求 | 实现与验证入口 | 当前结论 |
| --- | --- | --- |
| PostgreSQL parser、自有绑定与类型、逻辑/物理计划、拒绝不支持语义 | `src/frontend/sql.cpp`、`schema.cpp`、`expression.cpp`、`logical.cpp`、`plan.cpp`；`frontend`、`network_cluster`；[前端边界](../reference/frontend.md) | 实现、语义拒绝断言及当前完整回归已核对 |
| 独立 Catalog、固定快照、Worker 直接读取 | `src/catalog*.cpp`、`scan.cpp`；`catalog_service`、`iceberg_scan`、`s3_scan`、`hdfs_bridge`；[扫描规划](../reference/scan-planning.md) | 有模拟及真实服务证据；真实 HDFS 报告对应早于条件删除保护的二进制，不冒充当前制品重测 |
| Exchange、容量/背压、取消、重试、迟到隔离、Lineage 重算 | `src/runtime/network_coordinator.cpp`、网络 Worker 实现；`network_cluster`、`coordinator_checkpoint`；[网络协议](../guides/recovery.md) | 查询取消、迟到隔离、容量及重算断言和当前回归通过；混合系统恢复报告核对通过 |
| Iceberg 方案选择、append/overwrite、快照、原子/幂等提交、冲突与不确定恢复 | `src/transaction/append.cpp`、Catalog、S3 发布代码；`catalog`、`catalog_gc`、`s3_table_write`；[写入设计](../reference/iceberg-writing.md) | 有实现和互操作证据；回收依赖后端条件删除契约 |
| HDFS、Broadcast、统计策略 | WebHDFS 读取、`src/plan/logical.cpp`；[HDFS 实测](real-hdfs-validation.md)、[SQL 策略](../guides/sql.md) | HDFS 读已验证；不支持 HDFS 写入。Broadcast 与 Shuffle 均有结果对照 |
| 计算、存储、Shuffle、Coordinator、提交成本 | Worker RPC 计数、任务 profile、`coordinator-timings.json`、`commit-timings.json`；[测量口径](../testing/benchmarking.md) | 已有分项观测；拉取/算子/CPU/端到端时间有重叠，不能作为互斥成本相加 |
| 可用环境的多机正确性、恢复与性能 | `scripts/benchmark_cluster.py`、`test_remote_recovery.py` | 已测一台物理机上的 macOS/Linux VM；没有物理多机证据，按原目标明确保留未验证项 |

## 本次直接核对的运行证据

- `runs/cross-os-lost-mirror/report.json`：Coordinator SIGKILL、Worker 不可达、镜像移走后生产者 attempt 1 重算；三个活动选择均为新尝试，结果与 DuckDB 相等。该目录另存 Worker SIGKILL 记录。
- `runs/hdfs-real-validation/report.json`：真实 Hadoop 3.4.2，十万行扫描、Catalog/Worker 查询及 DataNode 停止/重启验证通过。
- `runs/conditional-delete-guard/report.json`：真实 MinIO 读写与幂等提交通过，但错误 ETag 的 DELETE 返回 204 并删除对象，因此状态为 `not_qualified_for_reclamation`。引擎默认拒绝自定义端点删除；不能开启能力声明来掩盖后端不满足契约。

`runs/` 为本地忽略目录，不是随源码交付的永久证据库；复现步骤在对应文档和脚本中。不可把存在报告文件等同于完成全部验收。

## 验收步骤（均已完成，下文保留证据）

1. 逐项检查上述测试断言，确认 NULL、重复行、精度、空输入、固定快照重试、取消不发布、并发提交与安全回收的覆盖范围。
2. 将方案取舍、运行示例和恢复边界对应到每阶段，补齐缺失项。
3. 代码、文档及环境就绪后，对最终制品运行一次范围匹配的完整回归；历史分批通过不能冒充本次完整回归。
4. 将外部环境限制与实现缺口分开；不把 AWS、完整 PG/Spark 兼容、HDFS 写入或生产容量自行追加为原目标的强制要求，也不以 VM 结果证明物理多机能力。

## 已核对的测试断言（2026-10-22）

- `tests/frontend/frontend_test.cpp` 检查关系/列身份、类型与 nullable、独立绑定副本、SUM/COUNT 输出类型，以及 Broadcast 行数、字节数、复制量边界。不能据此声称完整 PG 语义。
- `tests/table/scan_test.cpp` 的 `compare` 使用双向 `EXCEPT ALL`，保留重复行和 NULL；空输入覆盖投影、COUNT、SUM、分组和 Join。S3 故障用 gate 确认真实 GET 已进入，再停止 Worker，检查旧快照仍为四行、新尝试获选和旧尝试丢失。另检查任务保留对象 URI，未经 Coordinator 输入传输目录落地。
- `tests/runtime/network_test.cpp` 检查运行中取消的持久围栏、无最终/暂存结果、最终合并取消后的中间文件清理；暂停旧尝试、在另一 Worker 完成后恢复旧进程，再检查旧尝试失效且结果不变。
- `tests/catalog/catalog_test.cpp` 对并发 CAS 检查恰好一胜一冲突，检查历史快照、旧请求幂等重放、commit/abort 竞态的一致终态；`catalog_service_test.cpp` 验证独立进程重启后的记录与引用索引。
- `scripts/test_s3_table_write.py` 在相同基础 revision 上生成两个写入，检查输家重放不刷新版本、无提交记录且对象摘要不变；检查历史索引缺失、删除前对象替换、不确定删除、重复回收、外部文件和已提交文件保护。独立 PyIceberg 校验历史快照及写入行数。

上述是源码断言审计，不代替新一轮执行结果。Iceberg 依赖方案比较与取舍、各写入入口和限制已在 `iceberg-writing.md` 提供；其顶部过时的未实现描述已修正。

## 对应旧制品的完整回归

2026-10-22：`cmake --build build` 确认无待构建目标；随后仅运行一次 `ctest --test-dir build --output-on-failure`，19/19 通过，135.94 秒。包含 S3/PyIceberg 集成、HDFS bridge、Catalog、检查点、前端、网络故障恢复及聚合；无环境失败、无补跑。

日志和当前二进制 SHA-256 保存在 `runs/goal-acceptance-regression/ctest.log`、`manifest.json`，退出状态保存于 `result.json`。该次回归为 macOS 本机进程测试，不重新证明真实 Hadoop/MinIO 或混合系统部署。测试后仅补充验收文档，未改引擎和测试代码。

关键语义断言与完整回归已完成核对。性能原始报告和阶段示例的后续核对结果见下文，最终结论见文末。

## 分项成本证据复核

2026-10-22 核对原始 JSON：混合系统聚合三轮均 `correct=true`，每轮七个选中尝试均有 profile；源拉取字节与输入总字节一致，unknown 字节为零。以下是三轮中位数，不是同一轮可相加的成本账单：

| 观测 | 数值 | 范围 |
| --- | --- | --- |
| Worker 执行时间之和 | 54.788 ms | 含读取、校验、计算、输出；不是纯计算 |
| 源数据 TCP 拉取时间之和 | 3.483 ms | Coordinator 本地源分发，不是 S3 读取 |
| Exchange 拉取时间之和 | 17.293 ms | 此负载为聚合 Shuffle；不含全部物理链路开销 |
| Worker user/system CPU | 68.435 / 25.551 ms | 独占 Worker 进程差值 |
| 局部/最终聚合算子时间之和 | 0.520 / 3.852 ms | PERFECT_HASH_GROUP_BY / HASH_GROUP_BY 的非累计 operator_timing |
| TABLE_SCAN 算子时间之和 | 8.153 ms | 包括读取和解码，与其他执行指标重叠 |

来源：`runs/cross-os-validation/aggregate/report.json`。Coordinator 第一轮记录 execute 墙钟 367.497 ms、user CPU 11.776 ms、system CPU 28.808 ms；不同轮次不可混作一个执行过程。

S3 独立报告 `runs/s3-scan-http-roles/report.json` 三轮均正确且 profile 完整。第一轮 Worker Parquet GET 为六次、59,447 字节，服务侧累计 41.587 ms；Coordinator 为三次、49,152 字节，反映规划访问。计时包含 WSGI 返回和背压，字节是服务提供的响应体，不是物理网络总量；不能与 DuckDB 时间相加。

已有真实 MinIO 归档只保留了最终重放的提交计时，因此增加测试日志输出，分别保存首次提交和重放。`runs/goal-commit-measurement.log` 中首次提交 prepare=966.525 ms、commit RPC=3.323 ms、total=969.847 ms；另一请求重放 prepare=8.677 ms、RPC=1.931 ms、total=10.608 ms。环境为本机 Moto/独立 Catalog，不是 MinIO 性能；两个请求也不是同一请求的前后速度对比。prepare 包括生成、验证、发布和引用封存，不含此前分布式任务执行。

新增输出不改变引擎或测试断言；仅补跑 `s3_table_write`，1/1 通过（31.11 秒），此前 19/19 完整回归仍对应相同引擎制品。

## 各阶段复现入口

| 阶段 | 可运行入口 | 说明与验证 |
| --- | --- | --- |
| A | README 构建、demo-data；sql.md 的 explain/sql | `frontend`、`network_cluster` 实际执行 SQL 并对照 DuckDB |
| B | scan-planning.md 的固定依赖、夹具与 iceberg_scan 命令；s3.md 环境 | 独立 Catalog、真实 Iceberg 文件、Worker 直读由集成测试启动并清理 |
| C | network.md 的双 Worker 示例；benchmarking.md 的恢复驱动 | 网络回归验证故障；跨系统驱动需要操作者已有专属 Worker |
| D | iceberg-writing.md 的 append/overwrite/insert/resume 命令；`s3_table_write` | 要求已有无分区表；测试脚本生成夹具并以 PyIceberg 独立验证 |
| E | benchmarking.md 的聚合/Join/S3 基准；real-hdfs-validation.md 的 Hadoop 驱动 | 输出新目录、固定依赖及边界已说明；物理多机仍未验证 |

以上入口是开发与验收示例，服务启动参数和依赖路径需按文档配置。新建生产表 CLI 不在现有实现中；表初始化由夹具或外部 Iceberg 工具完成。

## 最终验收结论

原始五阶段目标验收通过：固定 PG parser 与自有计划、独立 Catalog 与固定快照直读、Spark 风格阶段/任务/尝试/Exchange/Lineage 调度、Iceberg 单表 append/overwrite 与幂等原子提交、HDFS 读取及 Broadcast/统计策略均有实现和对应测试。每阶段的示例、架构、限制和回归入口已在上表关联；计算算子、存储、Exchange、Coordinator 和提交分别有实测，计时口径的重叠已明确披露。

当前引擎 SHA-256 为 `064c94ed5945ddd76b1a857bb13c6a42753a3f3fe0cee3eded501ef07f1014b4`，与 19/19 完整回归及九轮混合系统基准一致。最终构建检查无待更新目标。完整回归后的唯一测试脚本变动是输出已有首次提交/重放计时，相关单项回归通过；没有改动引擎。

该结论不扩大兼容范围，也不代表生产就绪：

- SQL 限定已文档化的 SELECT/INSERT 子集，最多双表 Inner Join、一项聚合及一个分组键；不承诺完整 PG/Spark API、流计算或多表事务。
- 读取适配 Iceberg v2 支持范围；写入要求已有无分区、单一 Schema 表。HDFS 为读取后端，写入使用 local/S3。新建生产表 CLI、Schema 演进、历史快照过期不在本次交付中。
- S3 回收只允许满足条件删除契约的后端；不确定结果保留文件。实测 MinIO 忽略错误 ETag，故默认拒绝删除，不能声称该后端回收已通过。
- 真实 Hadoop/MinIO 为单 VM 服务；混合系统仍在同一物理主机。真实多物理机、容量、断电、Kerberos/TLS/HA、真实 AWS 部署未验证。原目标明确允许没有多机环境时报告这一限制。
- 性能数据是开发基线，不证明扩展性或优于 Spark；并发时间、算子时间、CPU 和请求耗时不是可直接相加的互斥成本。

后续若推进生产部署或扩展 SQL/表格式范围，应另行定义环境、负载、兼容范围和验收目标；当前目标没有依赖这些额外工作才能完成的未结项。
