# TPC-DS SF10 前 20 条 / Spark SQL 三机比较（2026-10-28）

状态：按用户最终选择的 Q1–Q20 单次比较已完成。原完整 99 条/预热计划已停止，不能称为完整 99 基线或稳态性能验收。

[HTML 报告](../../runs/tpcds99-sf10-20261028/report.html)按资源 → 数据 → 首次耗时/结果排列，说明与原始证据折叠。[结构化比较](../../runs/tpcds99-sf10-20261028/comparison.json)、[数据清单](../../runs/tpcds99-sf10-20261028/dataset-summary.json)、[诊断](../../runs/tpcds99-sf10-20261028/diagnosis.json)、[原始证据包](../../runs/tpcds99-sf10-20261028/final-evidence.tar.gz)均保留在当前工作区；`runs/` 不是随 Git 自动分发的证据。

## 制品、环境与数据

- cspark 固定为任务开始时 main 的已提交快照 `753145f3187db398adbf72e1523052c0c4e0417c`。Linux Release 运行文件 SHA-256 为 `26dc4049b1a015e87673218add85e14426ac5b9c8c581868bfe12c910867a517`，三机相同；DuckDB 1.4.3、带 Portal 补丁的 PG 17.4。复用相同制品的既有构建/依赖证据，不重跑无关 CTest。
- 工作区 main 在测试期间推进至 `01bf88d`；本次没有带入这些后续合并或原先并行的暂存/未提交改动，不能作为该新 main 的性能证据。按用户后续指令没有重新跑 cspark。未改引擎源码、未提交/推送。
- Spark 3.5.2、Java 8u181。两边都在远程 172.18.128.192/193/194，各 3 计算节点 × 8 逻辑 CPU、16 GiB 引擎预算、24 GiB 容器上限；194 的控制进程另配 4 逻辑 CPU、16 GiB 容器上限，Spark driver heap 为 8g。
- 计算 CPU 32–39，控制 CPU 40–43；不是独占 CPU。DuckDB buffer 预算与 JVM heap 不同，不能将预算当实际 RSS。目标分区/最低 scan 提示均 24、AQE 开启，其他优化默认。Spark GC 显式为 ParallelGCThreads=4、ConcGCThreads=2。
- SF10 为 24 表、191,500,208 行、53 个 Snappy Parquet 文件，合计 4,146,509,741 字节，约 3.86 GiB。逻辑一份不含静态副本、Oracle DB、暂存和 Shuffle。row group 目标 122880，按生成线程分别输出。
- 数据在远程 194 生成一次后分发，三机逐文件 SHA-256 校验通过。manifest 摘要 `4aa323d574f8d53125b494d6ba7ee29cd07dea3dd2013b4e0aaab03bd346f156`；固定 DuckDB 1.4.3 TPC-DS 扩展摘要 `0dc0c8fcdc401257a3dceeffc1675111beb6358913ab50ffd46bc24fb581ca02`。24 表 Schema、99 个 SQL 摘要对项目固定 query-manifest 校验一致，所选 SQL 原文不改写。

## 最终范围与结果

最初安排 99 条首次与 3 轮预热。用户因耗时要求停止时，cspark Q1–Q23 已返回最终状态：21 成功、Q9 拒绝、Q23 超时；Q24 按用户要求取消，不算引擎失败。确认所有 Worker 占用归零后停止服务，保留数据与日志。随后用户仅要求 Spark Q1–Q20，与已保留的 cspark 首次结果比较，因此没有再启动任何 cspark 查询或预热。

最终选定 Q1–Q20：双方各实际尝试 20 次、成功 19 次。18 条双方执行成功，其中 13 条数值袋及所需顺序相同（Q17 双方为空，正确性证据较弱）；4 条为精度口径差异，Q12 有默认 NULL 排序/LIMIT 差异。Q9 为 cspark 拒绝，Q16 为 Spark 原文解析拒绝。原 99 计划其余记录作为范围外附录保留，未混入这 20 条汇总。

单位秒；仅一次首次观测，无预热中位数。比值 >1 表示此样本 Spark 请求更短，存在差异的行不参与正确性合格子集的性能结论。

| SQL | cspark / s | Spark / s | cspark÷Spark | 结果 |
|---|---:|---:|---:|---|
| Q1 | 13.368 | 14.555 | 0.92 | 一致 |
| Q2 | 78.281 | 5.328 | 14.69 | 一致 |
| Q3 | 61.925 | 2.258 | 27.42 | 一致 |
| Q4 | 113.285 | 21.971 | 5.16 | 一致 |
| Q5 | 100.731 | 6.928 | 14.54 | 一致 |
| Q6 | 130.113 | 6.553 | 19.86 | 一致 |
| Q7 | 256.595 | 2.971 | 86.37 * | 精度差异 |
| Q8 | 66.701 | 2.928 | 22.78 | 一致 |
| Q9 | 0.077 | 2.976 | — | 当前能力拒绝 |
| Q10 | 132.631 | 5.763 | 23.01 | 一致 |
| Q11 | 83.326 | 13.418 | 6.21 | 一致 |
| Q12 | 89.550 | 3.124 | 28.67 * | NULL 排序差异 |
| Q13 | 232.181 | 7.628 | 30.44 * | 精度差异 |
| Q14 | 201.079 | 18.619 | 10.80 | 一致 |
| Q15 | 46.931 | 3.997 | 11.74 | 一致 |
| Q16 | 200.124 | 0.093 | — | SQL 方言拒绝 |
| Q17 | 167.214 | 16.806 | 9.95 | 一致（空结果） |
| Q18 | 61.015 | 6.798 | 8.98 * | 精度差异 |
| Q19 | 165.453 | 4.114 | 40.22 | 一致 |
| Q20 | 43.622 | 2.265 | 19.26 * | 精度差异 |

13 条一致样本中，Spark 的请求耗时较短有 12 条，cspark 有 1 条（Q1：13.37 对 14.55 秒）；其他 12 条的观测比值约 5.16–40.22。只有单次样本，读取通路也不同，不能作稳定性能排名或外推生产容量。

### 差异与拒绝

- Q7/Q13/Q18/Q20：相关 AVG/比率列的返回类型为 DOUBLE 对 DECIMAL。最大绝对差依次约 3.33e-7、2.86e-7、4.55e-7、1.54e-15；只归一化数值文本 scale，没有以宽松容差改判为一致。
- Q12：原 SQL `ORDER BY i_category,i_class,... LIMIT 100` 未指定 NULLS。Spark 结果前列包含 5 行 NULL class，cspark 的前 100 行没有 NULL class；两边 NULL 默认位置不同影响 LIMIT 取行，且比率还有精度差异。不能仅标为浮点误差。固定 PG 17.4 的 `parse_clause.c` 对默认 ASC 设置 nulls_first=false，baseline PG adapter 保留该标志；Spark 保存的物理计划为 NULLS FIRST。
- Q9：cspark SQLSTATE 0A000，`conditional fallible scalar producer requires deferred relation execution`；Spark 执行成功。
- Q16：Spark 在原 SQL `AS "order count"` 处报 PARSE_SYNTAX_ERROR，未进入计算；不能推断它不支持该关系计算。按原文比较约定保留拒绝，没有改引号补跑。

### 已有慢点证据

Q3 的 61.93 秒中，Coordinator Stage 阶段约 56.02 秒，query-service planning 约 0.040 秒。Worker 累计输入拉取约占其 Attempt 累计墙钟的 83.7%，原始来源逻辑消费 8.59 GB。此例支持优先核对 Stage 内输入路径与多次消费，不把耗时直接归给 PG 规划。

Q19 的 Stage 阶段约 159.04 秒（SQL 165.45 秒），query-service planning 约 0.078 秒；其 Worker 输入拉取累计占比约 22.1%。不同查询的慢点不同，不能用 Q3 的比例解释全部查询。`execute_task` 还包含局部规划、读取、计算、校验和输出；并发累计时间/逻辑字节不是 SQL 关键路径占比或物理网络流量。部分 control timeline 有丢弃 span，未取得完整互斥阶段归因。

## 边界与收尾

cspark 计时为常驻 PG 请求到结果返回；Spark 为常驻 SparkSession.sql→collect，不包含服务/JVM 启动，不是每条启动 spark-sql CLI。没有清 OS page cache，首次不代表冷盘。cspark 经 master 分发原始文件；Spark 读取各节点本地副本，不是相同共享存储上的纯计算比较。192 有显著背景负载，两阶段都保留主机采样。

初次环境问题为 Python wheel 下载较慢、bench 无法写专用根目录 ready 标记、管控脚本 docker top 字段。均在计时 SQL 前修复，保留 bootstrap 日志和首个 frontend；不计为 SQL 产品失败。

本地 `runs/tpcds99-sf10-20261028/` 保存报告、逐轮原始结果、类型、计划、计时、校验、脚本及证据包；三台远程 `/mnt/disk1/codex-tpcds99-sf10-20261028` 保留完整输入和安装，194 另有 Oracle DB 与前端/协调器记录。未复制数据文件或 PG 凭据到证据包，没有删除旧数据/安装/证据。最后停止本次全部查询服务、计算容器及采样进程，容器核对无 OOM。结果没有扩展为 99 条、预热稳定性、高并发、恢复/HA 或容量验证。
