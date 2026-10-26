# 五条 SQL trace：统计收尾批量校验

2026-10-26；基线 f059f29。用户限定 Q93/Q01/Q14/Q64/Q88 的局部对照，未追加 99 SQL 或其他大回归。

## trace 定位

在原 control ResultApply 下新增 ResultCollect/ResultCommit/ResultLifecycle 三个子计时。
它们保持 completion 分类和八个 coverage mask，不改变调度/状态顺序。
新增 Coordinator timing v2 可选 `statistics_ns`，覆盖成功发布后统计构造、编码、文件写入/rename，
包含原 best-effort 异常处理，位于 Stage window 之外；是 total 的子区间。
父子累计时间不能相加，嵌套 completion 的 coverage 按区间并集计一次。
显式诊断目录还保留 execution.plan，便于后续关联 Stage 依赖；不成为恢复输入。

新基线确认 result_apply 主要是 result_commit，而非 collect 或 lifecycle：Q14 3.286s 中 commit
3.262s，Q64 1.217s 中 commit 1.203s。MaterializationState::commit 通过 summarize_stage
每次完整 validate_plan，这部分本切片未更改；不能直接跳过对可变计划的校验。

查询结束时统计导出也逐 Stage 调用 summarize_stage，导致 Q14/Q64/Q88 分别重复完整计划校验
128/80/64 次。对应 statistics_ns 为 2.585/1.179/0.458s，属于普通执行链路而非 AQE。

## 最小优化

增加 summarize_stages 批量入口：一次调用中先完整 validate_plan，再复用原逐 Stage 校验和
统计代码。query/digest、Stage 身份、selected 数量、重复/混合 Attempt、Task/operation、结果布局、
路径唯一性和计数溢出检查都保留。单 Stage 公共入口行为不变。
不暴露跳过校验的公共入口，不跨调用缓存 validation token，不修改运行中的物化提交、发布或恢复。

Coordinator 只在发布后的 best-effort 统计收尾使用批量入口，按原 plan.stages 顺序编码，
临时写入/rename/失败删除行为不变。代价是一次性保留各 Stage manifest 的临时副本，
而非仅保留当前 Stage；不复制数据文件或额外执行任务，受已有计划/manifest 上限约束。

## 验证

2/2 聚焦测试通过（4.75s）：stage_statistics、master_control。
扩展原统计测试，对同一输入逐项比较单 Stage 与批量输出字节，覆盖多 Stage、空输入/空分区、
错误 query/digest/Stage/Task、缺失/重复/混合 Attempt、operation、布局、路径和计数溢出；
请求只涉及一个 Stage 时，其他 Stage 的坏计划仍必须拒绝。
嵌套 completion 计时测试确认 coverage 不重复计算；模块边界与 diff 检查通过。

两轮仅原始五条 SQL、AQE off，均 5/5 精确正确、0失败/超时；同数据/原始 SQL/来源类型/PG模块/
runner、相同 180s statement、180000ms task/admission、10000ms frontend RPC。每条 Task 数、
BoundPlan 字节、Worker 逐 Attempt 日志与前后计数器一致，无缺采；control drop=0且coverage和为window。

| SQL | 统计收尾 baseline s | optimized s | SQL baseline s | optimized s |
|---|---:|---:|---:|---:|
| Q93 | 0.007437 | 0.002203 | 0.809648 | 0.696823 |
| Q01 | 0.038441 | 0.003423 | 2.068253 | 1.451335 |
| Q14 | 2.584594 | 0.034475 | 21.556429 | 14.191045 |
| Q64 | 1.179014 | 0.025745 | 8.965489 | 8.778513 |
| Q88 | 0.457938 | 0.012773 | 4.511292 | 4.861393 |

局部收尾下降明确，但机器负载、Worker 执行也有波动，不能把全部 SQL 时间变化归因于本次修改。
Q88 总时间反而略升，不能宣称五条端到端都提速。跨运行统计文件的 query/digest 必然不同，
Q93/Q14/Q64/Q88 部分 Parquet stored_bytes 也不同；去掉这些字段后所有 Stage/selection/partition/
rows 完全一致。不宣称跨运行统计全字节一致；同输入的全字节等价由聚焦测试验证。

## 剩余热点（优化后，秒）

| SQL | SQL | Worker execute 累计 | Master planning | Stage | result_commit累计 | Gateway之外 |
|---|---:|---:|---:|---:|---:|---:|
| Q93 | 0.697 | 0.084 | 0.019 | 0.389 | 0.006 | 0.138 |
| Q01 | 1.451 | 0.156 | 0.095 | 0.697 | 0.035 | 0.429 |
| Q14 | 14.191 | 1.244 | 2.072 | 7.521 | 2.686 | 3.549 |
| Q64 | 8.779 | 1.373 | 0.768 | 5.519 | 1.203 | 1.788 |
| Q88 | 4.861 | 0.643 | 0.392 | 3.132 | 0.461 | 0.884 |

这些是嵌套/并发视角，不能直接相加或相减解释关键路径。下一重点是运行中的 result_commit
完整计划重复校验，以及 PG/adapter/Master 规划剩余开销；需要独立状态所有权或其他可证明的
校验复用边界，不能仅因上一次通过就缓存一个指针跳过后续校验。

证据：本 worktree runs/framework-statistics/{baseline-off,optimized-off}/report.json、query-cycles.json/md、
telemetry/；comparison.json/csv 保留全部比较项，focused-tests.log 保存聚焦测试。
冻结 runtime/module/runner 摘要在两项测试和优化后五条执行后保持一致。
