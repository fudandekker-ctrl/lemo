# 删除主动扫描补齐来源统计

日期：2026-10-29。按用户明确边界删除额外采集能力；来源统计读取文件已有元信息，缺失保持未知。本次不调整 PG 固定10000行占位、不改变输出/发布验收、不实施其他性能修复。基于 main `6d06ac0` 核对；执行期间另一线程将其原有 resident 夹具改动提交为 `fd1aadf`，本次改动保留其全部非统计修改。原远程测试 worktree 的未提交状态同步、扫描和关系优化改动保持原样。

## 删除及保留边界

- 删除 `collect_parquet_column_statistics` 声明/实现，包括全袋 COUNT(DISTINCT)、NULL计数、变长均值、MIN/MAX以及额外 GROUP BY 高频值采集。不保留关闭状态下的兼容实现。
- 删除 `discover_parquet_table` / `discover_shared_parquet_table` 的分析布尔参数，更新所有调用方；删除 explain/sql 与 coordinator-serve 的开关解析、帮助和启动透传。旧开关无论 on/off 都按未知参数拒绝。
- 保留 `parquet_statistics` / `collect_parquet_footer_statistics`、行组元信息、重复文件袋语义、本地/共享来源固定及 Schema 核验。保留合法已有 NDV/宽度/频率等统计的消费和页脚刷新时的保留；`StatisticsOrigin::FullScan` 仅作为已有来源标签兼容，不生成新的全扫描统计。
- 不改关系估计、选择率、CBO候选、AQE实际输出收集、结果选择/发布/Schema验收实现。缺失宽度/NDV等沿原未知及Hash/原顺序回退。PG行数占位保持原状。

专属采集测试删除；已有统计消费测试改为显式 provided 夹具，保留频率校验/传播/回退。来源测试保留页脚完整/缺失、NULL/空、范围/日期、预算、错误Schema/固定行数及已有值保留。resident 保留 statistics-contract，追加三入口旧参数 on/off 拒绝；删除仅用于完整采集的 source-statistics case。optimizer 真实路径改验缺宽度时原Hash回退，optimizer-next验证统计不足时不进行成本重排。optimizer-audit只描述页脚模式，不再跑已删除分析模式。历史工作项原数字/失败证据保留，加退役说明；当前契约和部署指引同步更新。

## 固定上游对照

本次是删除可选采集路径，不引入新估计或优化机制。实际阅读固定 DuckDB v2.0.0 官方归档中的：

- `extension/parquet/parquet_statistics.cpp::{TransformParquetStatistics,TransformColumnStatistics}`：元信息按物理/目标类型转换，未知/不支持类型不伪造完整事实；
- `extension/parquet/parquet_reader.cpp::GetPartitionStats` / `ParquetPartitionRowGroup::{GetColumnStatistics,MinMaxIsExact}`：读取已有文件/行组元信息、区分精确范围；
- `test/parquet/parquet_bound_schema_statistics.test`：物理Schema统计不能错用于不同字段域，已有提供统计沿合法目标域消费；
- `test/sql/copy/parquet/parquet_no_stats.test`：无列统计文件仍可正常执行业务聚合。

解出的只读证据及SHA在 `runs/remove-scan-statistics-20261029/upstream-sha256.json`。保留差异：本项目仍使用既有受限字段类型、元信息预算和旁路估计，不移植 DuckDB 优化器。未运行上游测试，不宣称成熟统计机制被整体迁移。

## 所选验证与证据

测试环境、注册、构建及执行均通过 `scripts/run_tests.py`。选择：bound_plan（页脚/已有统计/未知/CBO）、file_tables（来源Schema/文件读取）、stage_statistics（运行时实际输出）、module_boundaries；另选 pg_resident 的 statistics-contract、optimizer、optimizer-next、optimizer-audit 四个具名路径。覆盖删除接口及其消费者，不扩大到完整TPC-DS、存储服务或恢复矩阵。

首次默认环境准备进入新 DuckDB 下载，被主动中断，尚未执行测试；保留报告 `runs/test-runner/20261029T080517Z-f34e36f0/report.json`。之后用 runner 支持的只读依赖参数复用已固定安装，通过版本/来源核验，不修改共享安装。准备报告 `runs/test-runner/20261029T080835Z-77fd6339/report.json`。

核心四项通过：`runs/test-runner/20261029T081000Z-ed26e62a/report.json`。resident四路径最终均通过：statistics-contract 为 `20261029T081135Z-aec527f0`，optimizer 为 `20261029T081917Z-82a23ff4`，optimizer-next 为 `20261029T082430Z-20aaeffb`，optimizer-audit 为 `20261029T082441Z-6a8a33aa`；均位于 `/Users/dekker/code/ai/cspark/runs/test-runner/`。这是 main 消费者交叉验证，运行时删除涉及的四个源/头文件与本 worktree 内容一致；不宣称未提交性能改动的组合制品已验收。开发阶段两次成本断言失败来自删除采集后的测试预期：定长投影仍可选择成本候选，缺失 Join 统计则不进行成本重排；修订场景断言后对应具名路径通过，原失败日志保留。构建和测试失败、环境失败分别记录，不重复已经通过且制品未改变的范围。

## 原远程测试报告的边界

此前仅单独 Q85 explain 诊断显式开启该已删除能力，默认256MB下失败。原TPC-DS基线、扫描优化与主动状态同步服务启动参数未开启；不据此次删除重写它们的耗时/正确性结果，也不将Q85诊断分析失败混为原查询执行失败。历史诊断与试验制品保留作证据，不再作为现行入口。本次不改写旧性能数字，原性能与故障待办不据此标记解决。

本项单独提交、不推送；远程集群未为本次删除重新部署或跑TPC-DS。
