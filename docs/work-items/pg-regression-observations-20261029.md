# PG 全仓观察后的聚焦修正（2026-10-29）

下文的失败、修正及通过数对应 2026-10-29 的指定制品。当前测试选择和报告入口见[运行器指南](../testing/runner.md)。

## 范围与首次证据

基线 main `36133d7`。用户要求先经统一入口观察全仓、不修复；该轮主工程110/113、独立metadata2/2、辅助45/45通过，报告 `runs/test-runner/20261029T052106Z-25856c9b/report.json`。随后用户授权修复。保留该轮三个失败及原始现场，不追改为全绿，不修改其他worktree、安装或原始证据。

## 两项标量断言修正

`pg_scalar_consumers` 将CASE中的标量基数守卫当普通可裁剪算术，错误地期待 OFFSET 跳过id=0后返回7；`pg_deferred_scalar` 同样期待 VALUES 中被OFFSET跳过的多行标量不报错。这两个预期由`68b0b38`引入，与已有[标量消费契约](../reference/sql-foundations.md#deferred-scalar-v58)冲突：有限需求为OFFSET+LIMIT，显式基数守卫仍检查跳过的前缀。

核对 master `semantic_demand.cpp::limit_scalar_projections/limit_deferred_values`、`subquery_lowering.cpp::independent`，确认生产代码已保留该合同，无需增加物化或修改Worker。实际读取本机固定PG17.4 `src/backend/executor/nodeLimit.c::ExecLimit` 的ExecProcNode逐行消费直到超过offset、`nodeValuesscan.c::ValuesNext` 的每个被消费VALUES模板表达式求值，以及`src/test/regress/sql/subselect.sql`的子查询/CASE测试段落。未运行上游全套。

将两条原SQL恢复到精确基数错误检查集合，不删除测试或接受任意失败；CASE/OFFSET场景沿现有独立真实PG oracle要求21000，lemo要求XX000且明确标量多行错误。VALUES仍检查零LIMIT、NULL、未请求尾部、排序和共享物化边界；与普通未使用算术可由DuckDB裁剪的合同分开。生产实现、SQLSTATE与公共协议均未改，没有新机制迁移。

## 目录连接错误与观测补齐

首次`pg_resident_catalog`在丢一次submit响应场景收到08006（socket read failed/timeout or peer closed），现场 `runs/pg-resident-catalog-nyuea_3h/`。核对Session::call有界同身份重试、transport pool失效连接丢弃及测试Proxy的逐帧转发，当前证据不足以判定是产品、代理或调度时序问题。不能以测试后来通过宣称根因已修复。

为该测试补保存 `proxy-requests.json` 与 `proxy-errors.json`（包括失败退出时），没有提高500ms默认RPC超时、延长租约、减少丢响应次数或改变同身份重试断言。诊断增量独立复验通过，报告 `runs/test-runner/20261029T054642Z-e67ee9cd/report.json`。本次未改生产transport/重试逻辑；该间歇连接错误仍是未确认根因的限制。

## 最终聚焦验证与复用

准备、注册和执行均通过`python3 scripts/run_tests.py`，先list，jobs=4/build-jobs=4，复用main独立runner构建与固定依赖。修正两项断言及补齐目录代理诊断后，选中三个原失败入口：`pg_resident_catalog`、`pg_scalar_consumers`、`pg_deferred_scalar`，3/3通过，22.00秒。报告 `runs/test-runner/20261029T054811Z-52924d2f/report.json` 及同目录JUnit/日志保留。

CASE/OFFSET的独立PG错误对照实际通过；目录测试完整执行固定快照、同身份丢响应重试、两次丢响应未知结果、取消与完成竞争、Schema变更、Datum错误及超宽行检查。原始连接错误未在单独及此次并行复验中重现。Python语法、文档本地目标和diff检查通过。仅修改测试和本文档，复用原110项主工程通过证据，不机械重跑全仓；不将逐项补证表述成新一次113/113完整通过。未运行上游全套、真实远程存储或物理多机。

上述为聚焦修正阶段记录；随后用户授权再次完整回归，通过后提交，见下节。原有未跟踪DS_Store文件保留，不推送。

## 再次完整回归与提交（2026-10-29）

用户明确要求再次整体测试，允许并发，通过后提交并记录时间。使用同一最终测试脚本版本，不再修改生产代码或断言。经统一入口先 `--suite all --list`，随后运行：

```sh
caffeinate -i -s python3 scripts/run_tests.py --suite all --jobs 8 --build-jobs 4 \
  --duckdb-root /Users/dekker/code/ai/lemo/.deps/duckdb \
  --pg-deps /Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e \
  --extensions-dir /Users/dekker/code/ai/lemo/.deps/duckdb_extensions \
  --cache-from /Users/dekker/code/ai/lemo/.deps
```

8个测试资源槽位、4个构建并发，沿CTest PROCESSORS计费与原RUN_SERIAL约束；不是同时运行8个重测试。依赖按runner收据复用、增量准备，未修改其他checkout的依赖。

| 范围 | 实际结果 | 墙钟耗时 |
|---|---|---:|
| 主工程完整注册集合 | 113/113通过，无失败/跳过 | 398.22秒 |
| 独立metadata | 2/2通过 | 0.20秒 |
| 5个辅助入口 | 45/45用例通过，无跳过 | unittest报告累计约1.83秒 |
| 准备/构建/注册、进程启动及报告等剩余开销 | 总耗时减上述阶段，非单独测量的纯bootstrap时间 | 约8.44秒 |
| 完整脚本（含准备与报告） | exit code 0 / passed | 408.69秒（6分48.69秒） |

开始北京时间 **2026-10-29 13:51:25.181344+08:00**，结束 **13:58:13.874630+08:00**；完整耗时由包装器单调时钟测量。主工程及metadata耗时取各自CTest `Total Test time (real)`，辅助项取unittest日志，不把并行用例时间相加当墙钟。环境为已有缓存的本机macOS构建，此时间不代表冷启动或其他机器性能。

原始报告 `runs/test-runner/20261029T055125Z-92cd75f9/report.json`、main/metadata JUnit及逐步日志完整保留；完整命令、起止和单调时间在 `runs/full-observation-final-20261029/timing.json`，入口输出为同目录runner.log。报告源码摘要 `a42ef0282b55d7e5fe25190bda90519fc72c922aa4c9de48a7d3f122bf75645b`。先前三个失败入口本次均通过，完整resident同样通过。

这是本轮最终脚本制品的一次完整通过，不以先前补验拼成全绿；该轮之后仅追加本文档结果，不重复quick或delivery测试。Python语法、文档本地目标及diff检查通过。未验证远程真实存储或物理多机；目录最初08006根因仍未确认，本轮无复现不能等同已经修复该间歇连接错误。

按用户授权将两处标量测试断言修正、目录代理诊断留存及本文记录提交至本地main；不推送，DS_Store不纳入提交。
