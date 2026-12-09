# Q2 小阶段 MIN/MAX 任务合并试验（2026-10-28）

**结论：未采纳。** 试验代码正确减少任务数，但没有测到端到端提速；已撤回运行时代码、试验测试及公共能力声明。当时保留了前一项 [NULL 转换修复](q2-null-cast-acceptance-20261028.md)。现行候选资格与关闭路径以[AQE 设计](../design/master.md#aqe-的有效状态与修订边界)为准。

## 授权范围与最小扩展

继续上一轮 Q2 优化，保留本地 Parquet、MapJoin、内存查询状态和资源配置。Q2 Stage9 对 Stage2 已完成的 2513 行结果分 24 个任务计算局部 MIN/MAX，输出 24 行，Stage8 Gather 后再 MIN/MAX 生成范围边界。上一版通用 coalesce_stage_partitions 为 bag-preserving 变换，拒绝 outgoing Exchange 和无分组聚合。

本项只扩展 BIGINT 列的 Input→无分组 MIN/MAX→Gather→对应 MIN/MAX：按实际选中输入字节分组，将每组父输入合并为一个局部任务，再把 Gather 的生产任务引用去重重映射。生产者原始分区/物化保持，Gather 后的 Schema/唯一任务及后续图保持。只允许一个 Gather 消费者，完整覆盖原局部任务；两层聚合种类及输入状态字段一一对应。任务私有片段、计算参数、其他聚合、浮点/其他类型、多消费者不开放。

MIN(MIN(A),MIN(B))=MIN(A∪B)，MAX 同理；空输入/全 NULL 的中间状态为 NULL，最终合并结果保持。不能将同样变换泛化到 COUNT、AVG 或普通逐行结果。当前图增加有限证明后沿既有 CoalescedResultPlan、AdaptivePlanState、OutputTracker 和 StageExecutionState 的未执行任务替换接口安装，不新增状态权威、恢复模式或线协议。

## 实际检查的固定上游源码

Apache Spark v3.5.2：

- sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala：以已完成 map 输出统计构造合并组，按目标大小更新读取布局。
- 同目录 ShufflePartitionsUtil.scala：目标字节、连续分组合并、无收益保持原图、空输入至少一个读取分区、布局不一致拒绝。
- 同目录 AQEShuffleReadExec.scala：合并读取 spec 保持底层分布事实；不同读取 spec 不混用，不支持的 SinglePartition 情况明确失败。
- sql/core/src/test/scala/org/apache/spark/sql/execution/CoalesceShufflePartitionsSuite.scala：先核对 aggregate/join 的结果，再核对实际合并分区数；不同最小并行度下不强求合并。
- sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Min.scala、Max.scala：NULL 初始状态，分别以 least/greatest 合并局部状态，结果 nullable。

来源根：https://github.com/apache/spark/tree/v3.5.2 。采用“有效物化统计→输入读取分组→保持分布及完整覆盖→未执行图安装”和 MIN/MAX 局部状态合并语义。差异：本次目标是 lemo 已存在的 Narrow 局部 MIN/MAX 链，不是移植通用 Spark shuffle reader；保留本项目目标字节策略及严格形状门禁，不承诺全部 Shuffle/AQE 拓扑。未运行上游测试；未声称已迁移一般合并规则或新故障恢复能力。

## 验证计划与迭代证据

dataset：两组任务的精确输入覆盖、Gather 引用一次性映射、原图不变、内存计划校验安装、无收益保持原图、缺失块拒绝；任务私有片段、聚合不匹配、计算参数、多消费者拒绝。

typed_execution：真实 Worker + Coordinator，在 AQE 开/关下核对普通值/重复值/NULL、全 NULL、全空、BIGINT 极值四类，每类检查实际局部派发任务数 4→1。新用例也包含于完整 typed_execution；--minmax-only 为迭代聚焦入口。

行为仅影响该有限物理规划和现有 AQE 激活路径，最终 Linux Release 选择 dataset、typed_execution 两个完整注册入口，复用未变协议和 Worker 执行器的上一轮证据，不做全仓回归。一次负测试初稿将 MIN 改成 COUNT 却没改变 nullable Schema，先在计划合法性处失败；已改为合法的计算参数形状，以实际验证规则拒绝。运行日志保留。

## 最终证据与撤回

试验 Linux Release lemo SHA256 `2bc3ca8ca1f10974d59f14dbd766719f0999c37d504bce7db35c651660b7ced0`。typed_execution 完整运行通过（57.41 秒）；dataset 的多消费者负测试初稿含不可达分支，在规则检查前失败。补成通过 UnionAll 汇合的合法多消费者图后，本地及 Linux dataset 完整入口通过（Linux 0.69 秒）。测试源在先前构建结束后上传，显式重建受影响的 dataset 测试；首次日志与修正日志均保留。没有将非法图拒绝冒充规则负测试通过。

同资源三机 SF10 原始 Q2，MapJoin/AQE 开启：

| 轮次 | C++ 秒 | Spark 秒 | 对照 |
|---|---:|---:|---|
| 首次 | 4.325 | 19.880 | 2513 行按序数值一致 |
| 预热1 | 4.641 | 2.953 | 一致 |
| 预热2 | 3.720 | 4.388 | 一致 |
| 预热3 | 4.328 | 2.233 | 一致 |

每轮实际 125 个任务，Stage9 从 24 个任务变为 1 个；四轮 500 个 Worker interval，恢复写入/同步全 0。功能目标达成，性能目标未达成：C++ 三次预热中位数 3.664 → 4.328 秒（当轮增加 18.1%），本轮 Spark 中位数 2.953 秒。分时测量、宿主共享及 Spark 波动使全部差值不能归因于这项改动，但没有足够收益证据支持默认保留。

原 Stage9 Worker 执行跨度仅 22–34ms，本轮变为约 82–95ms：原 24 任务 execute 累计约 76–87ms，但可并行；合为单任务后 execute 约 77–88ms，工作集中在一个任务内，原先的多任务并发缩小。新任务 fetch 仅约 3–5ms，不能将变化归因为网络下载变慢。新增 AQE 计划校验和安装累计约 224–257ms。任务数不能单独作为优化成效；原有完整图校验不能为了这点规模的合并而直接删去。

已精确撤回本项在 dataset.cpp、dataset_test.cpp、typed_execution_test.cpp 的增量，并移除新增 fixture 和公共协议文档能力声明。通过已有源码摘要核对两项测试恢复为上一轮已验代码，dataset.cpp 回到任务前无差异状态；本地主程序已按恢复后的代码重建。复用保留版本的已验行为证据，不为精确撤回重复引擎回归。保留的 Linux 版本仍为 `6473d6d5cebd6265cc0529213160f984bc7b22bd1c9b22c559b3257a4665c295`，不是本页试验制品。

证据 `runs/q2-minmax-coalescing-20261028/`：包含 experimental-minmax-coalescing.patch、源/制品摘要、测试初次与最终日志、四轮结果、trace、Spark event log 和 HTML。报告 http://127.0.0.1:18772/report.html 标注未采纳。试验构建、协调器、Worker、Spark 容器已停止；执行容器 OOM=false。旧数据及其他服务保留。未提交、未推送。

后续不优先扩大此合并规则。应先测量剩余调度/结果交付与小文件读取成本，保留完整正确性边界；批量 DECIMAL 校验也须重新确认其占比，不能沿用 NULL 修复前的大数据物化热点判断。
