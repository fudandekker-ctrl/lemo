# 来源统计与 Project/Filter 估计

> 历史实施与验收记录：其中主动扫描补齐来源统计的入口和专属测试已于 2026-10-29 删除。当前只读取页脚/已有元信息，缺失保持未知；已有统计消费与执行期实际统计保留。以下旧命令和数字仅对应当时制品，不能作为当前能力或运行指引。见[当前统计契约](../reference/optimizer-statistics.md)及[删除记录](remove-scan-statistics-20261029.md)。

日期：2026-10-27；工作区 `codex/main-work-20261027`，基线 `c0ebfa6`。本片按用户授权补 CBO 的统计基础，先不加入 Join/Aggregate 估计、Join 重排或新的 AQE 行为。本片独立本地提交，不推送。

## 实现边界

本地固定 Parquet 来源通过 `--analyze-statistics on` 显式全量采集 NDV、NULL 数和非 NULL VARCHAR/BLOB 字节宽度，默认关闭；全袋去重，保留重复文件重数，不相加文件 NDV。来源实测数据与 C++ 中间关系估计分开，按字段 ID 和类型绑定。Project 保留行数和直接别名统计；Filter 支持等值、NULL 与布尔组合，标注实测/上界/估计/未知，不支持的算子和谓词不伪造统计。详情以[数据描述契约](../design/data-description.md#来源统计与中间关系估计)及[采集契约](../reference/scan-planning.md#显式来源列统计)为准。

对照固定 Spark 4.0.1 的 [ProjectEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/ProjectEstimation.scala)、[FilterEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/FilterEstimation.scala)、[EstimationUtils](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/EstimationUtils.scala)迁移别名、均匀 NDV 和 AND/OR 独立性思路；使用自有逻辑字节模型和显式上界，不宣称完整 Spark 估计器。后续顺序建议：Join/Aggregate 估计 → 有界候选和成本选择 → 用运行时反馈校准剩余计划。

不改公共 wire、Catalog 存储、Worker 内核或运行时输出统计；自动 MapJoin 仍用原来源规模门槛。Shuffle 已有实测 rows/bytes 留在既有 AQE 路径；分区 NDV/sketch 未实现。

## 聚焦与验收选择

新增 bound_plan 覆盖别名、列裁剪宽度、等值与 NULL、AND/OR、重复 Filter、未知/缺失、溢出、错误字段/类型/快照，以及重复文件、UTF-8/BLOB、全 NULL/空文件、转义、采集原子发布和预算拒绝。开发时发现浮点选择率在整数边界向上多取一行，增加有界浮点容差；修订后聚焦通过。真实 PG resident `--case source-statistics` 检查 CLI 默认关闭/显式开启、启动注册、计划说明、非法开关与实际结果；默认 resident 也包含该 CLI 检查。

最终范围沿用前片 28 项，增加 stage_statistics 和 iceberg_scan，共 30 项；前者守住运行时实际统计，后者守住默认来源扫描/固定快照。编译所有消费者，预览注册与标签后运行所选范围一次。未改变 Catalog 服务、Hudi/S3/HDFS 特有实现及协议，不运行这些独立系统集成；不声称全仓库、多机或性能验证。原生依赖沿用固定 DuckDB1.4.3/PG17.4，本worktree独立构建，共享安装保留。

## 最终结果与限制

最终构建、模块边界、Python 语法、注册/标签、新增及修改本地链接锚点和 diff 检查通过。生成材料位于 `runs/source-statistics/`，不提交。完整范围首次 **28/30**，484.03 秒：

- worker_local_plan：结果已 succeeded 后一次 close_query 返回 draining，被测试的立即关闭断言拒绝。Worker 的 succeeded 发布与 active 清理分开，接口明确允许 draining；源码提示关闭时序风险，但未通过本次记录证明失败一定由该窗口引起。
- typed_execution：执行中 Worker 连接超时（errno60），随后报无存活 Worker。不是统计结果断言失败；本次未确定网络超时根因，不把它直接归为环境故障或宣称已修复。

同一源码和二进制只复验失败两项，**2/2 通过**，86.62 秒；没有修改 Worker、失败断言、超时或故障强度。首次失败日志保留，不把结果追改为单次30/30，也不声称两项波动已被根治。前后制品摘要一致。

最终制品另跑真实 `--case source-statistics`，验证 Coordinator 显式启动采集、CLI 默认关闭/显式开启、UTF-8/NULL/NDV 提示、非法参数拒绝与原生结果，通过；证据为 `startup-analysis.log` 及其中记录的独立 pg-resident 工件目录。默认 pg_resident 已在首次范围回归通过。

二进制 SHA-256：`d658eeab5b62c6efbf13851a06c5f8e1266052f953aa99d49eb0899e1fbae5ff`。`artifact.json` 保存生产源码/测试/脚本及二进制摘要；`registration.json` / `selection.json` 保存注册、标签及30项选择；`regression.log` 为首次范围原始记录，`failed-recheck.log` 为两项复验，`results.json` 为结构化结果，`build.log` 为最终构建。本片本地提交，无推送；不增加性能或全仓通过结论。
