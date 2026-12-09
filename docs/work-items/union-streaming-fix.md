# Union 流式读取少行修复

日期：2026-10-24。基线 main `108f851` 加输出契约、固定 DAG 切片；前轮最终主回归 68/68、独立服务 2/2。本轮实现与验收完成，保留其改动；均已本地提交，未推送。

以下复现与修复对应 DuckDB 1.4.3 和当时的交付制品。当前集合语义见 [SQL 语义参考](../reference/sql-semantics.md#set-operations-slice)，依赖升级证据见 [DuckDB 2.0.0 审计](duckdb-2-upgrade-audit.md)。

## 最小复现与根因

固定官方 DuckDB v1.4.3 动态库和匹配头文件，不依赖 lemo 的独立 C++ 复现：两份 4/3 行 Parquet 组成 `(A UNION ALL B) UNION ALL (A UNION ALL B)`，应为 14 行。默认插入顺序保留 + 流式读取稳定仅 11 行，无错误；同形 SQL SendQuery 也只返回 11 行。左结合 SQL 为 14 行；关闭插入顺序保留或完整物化均为 14 行。重复五次结果一致。复现源码、编译产物及日志在本地 `runs/union-stream-debug/repro.cpp` / `repro.log`，不是生产运行入口。

固定版本源码：

- [PhysicalUnion::BuildPipelines](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/set/physical_union.cpp) 在递归构建右子树后才为右侧 pipeline 赋 batch index。
- [MetaPipeline::AssignNextBatchIndex](https://github.com/duckdb/duckdb/blob/v1.4.3/src/parallel/meta_pipeline.cpp) 写入递增 base batch index。
- [BatchedBufferedData](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/buffered_data/batched_buffered_data.cpp) 以单调 min_batch 移动缓冲，读取队列空时结束。
- [PhysicalResultCollector::GetResultCollector](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/helper/physical_result_collector.cpp) 按顺序保留和 batch index 能力选择有序流式或普通流式收集器。

源码推导：右侧嵌套 Union 中，祖先的最后赋值使批次编号与执行次序不一致，有序流式收集器可在尚有分支数据未交付时结束。对照实验锁定该路径，不是 lemo 丢失 Exchange 引用或重复次数。未修改、重编译 DuckDB，也不声称修复其通用 SQL API。

## 当前修复

`modules/engine/executor/src/native_plan.cpp` 对含逻辑 Union（包含扫描绑定生成的 Union）的原生查询，临时在本连接 ClientConfig 中将 `preserve_insertion_order` 设为 false，选择普通流式路径；原值或无局部覆盖的状态以 RAII 精确恢复。设置仅在该查询期间有效，不执行全局 SET、不改变其他连接、Worker 资源或实例配置。

RDD/分区计算承诺袋语义，没有隐式输入行序要求；显式 ORDER BY 仍由计划保证。全部端口和保存图不变，无额外 Stage、SQL 重生成或全量结果缓存。前轮 `contains_union → allow_stream_result=false` 的完整物化规避已撤销。

只重排逻辑 UnionAll 为左结合在直接树上有效，但 Filter/Project 下的 Union 经优化会重新出现问题，typed_execution 的融合菱形图仍失败，因此未采用该不完整方案。单纯驱动更多 ExecuteTask 也不能修复上游批次编号问题。

## 测试与开发证据

扩展既有 `native_plan`：平衡/右深/左深树、空输入、NULL 与重复次数、外层投影、DISTINCT 边界、显式排序、150 万行跨缓冲读取、运行错误后复用连接、既有 true/false 局部设置与无覆盖状态恢复、同实例另一连接不受影响，以及一万亿行尾部分支在首批回调取消后即结束。后者会拒绝以完整物化冒充流式的实现，不代表计算了全部尾部分支。

- 独立复现日志：`runs/union-stream-debug/repro.log`。
- 关闭修复后新增 native_plan 稳定失败，提示嵌套 Union 少行：`red-regression.log`，0.66 秒；恢复修复后包含 150 万行场景通过：`focused-large.log`。
- 单纯树重排的四项聚焦 3/4，融合菱形图失败：`focused.log`。连接内适配第一轮 3/4，worker_local_plan 的既有异步 close_query 单次返回 false；未改变该测试/超时，最终聚焦 4/4（9.91 秒）：`focused-finaldev.log`。保留失败，不追改成全绿。
- 原生执行、Worker 本地计划、固定 DAG 与 SIGKILL/Worker 重启恢复沿用既有测试入口，不新增重复 CTest 项。

## 最终验收

- 最终主构建无过滤、串行完整 CTest **67/68**，689.39 秒。唯一失败 external_catalog：独立 Java/Hudi oracle 在 marker 创建请求收到 HTTP 400，该准备步骤未调用本次修改的 C++ executor。原始测试日志 `full-regression.log` 和 `runs/external-catalog-komaqotd/command-54.log` 保留。
- 相同代码、依赖和环境，external_catalog 完整单项复验 **1/1**，18.57 秒，`external-catalog-recheck.log`。未调整超时、故障条件或数据规模；未进一步确定首次 400 在 Hudi 内部的原因。复用首轮其他 67 项证据，不宣称单轮 68/68 全绿。
- 独立元信息服务完整 **2/2**，0.76 秒，`metadata-acceptance.log`；其构建无待编译项。
- 最终 native_plan 聚焦（含 150 万行、设置隔离及立即取消）**1/1**，0.56 秒；后续完整主回归已覆盖，不再重复 quick。
- 构建无新增警告、模块边界（204 个源码/头文件）、178 个改动文档本地链接、差异格式检查通过。主注册 68 项，独立注册 2 项，包含所有拆分网络、Hudi/S3/PG/console 场景。
- 最终验收期间 303 个运行/构建/测试输入摘要未变；机器可读选择依据、全量测试名单及结果见本地 `validation.json`，日志均在 `runs/union-stream-debug/`。

读取适配位于公共 executor，影响多个入口，因此运行一次最终完整主套件；失败后只复验发生外部 oracle 错误的具名场景。没有因提交或文档收尾重复引擎回归。

## 边界

当前修复只作用于 lemo 原生计划执行，不覆盖历史 SQL 兼容入口的任意右嵌套 Union，不升级或修补固定 DuckDB 库。仍以 macOS ARM64 本机/回环验证为限，未新增 Linux、物理多机或容量/吞吐结论。Union 的输入行序不再被隐式保留，必须通过显式排序表达所需顺序。
