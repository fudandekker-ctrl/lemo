# 查询全周期观测与 PG adapter 重复编码优化

日期：2026-10-26；起点 `d771e46`，worktree `codex/trace-timing`。

## 范围

用户授权先分解 SQL 与 Worker 执行时间，定位普通链路开销，修复一个有证据的热点。
不改变 PG/adapter/master/Worker 职责、SQL、来源类型、Task/计划协议、调度策略、AQE 默认策略或恢复权威。

### 全周期证据

沿用 `CSPARK_AQE_TELEMETRY_DIR` 显式本地诊断目录：

- QueryService 在正常查询释放前 best-effort 保留 `task-timings.log`、`events.log`、
  `coordinator-timings.json`、`stage-statistics.txt`。不用于恢复，写入失败不能阻止释放。
- `query-service-timings.json`：成功读取查询的 source resolution/physical planning，
  以及 NetworkCoordinator constructor/initialization 时间；不覆盖失败/写入查询的全部路径。
- `gateway-timings.json`：后台 helper 的 refresh、submit（含编码）、query status 等待、
  open、fetch RPC 累计与次数、cleanup，以及 helper session 总时间。
  query_wait 包含 Master 规划/执行，不能和它们相加；session 包含消费者等待，不能当纯前端 CPU。
  失败路径字段可能为零，文件存在不证明查询成功。导出不影响查询结果。
- runner 在实际 SQL 请求之外读取独占 Worker 的前后计数器、保留 compile 诊断的 BoundPlan。
  每次使用新集群；对照相同 Worker incarnation、attempt 数量和时间总和，显式报告缺采。

`python3 scripts/summarize_query_cycles.py RUN` 生成 `query-cycles.json/md`。
Worker execute 是所有任务的墙钟累计，不是纯算子 CPU。任务开始/结束时间的区间并集包含取数/
等待/执行等，毫秒精度、system clock，仅本次单机场景可作近似；不是跨机时钟协议或 DAG 关键路径。
request 减 Gateway session 仍包括 PG/adapter、helper 构造解码及其他边界，不能全部命名为 PG planning。

### 修复

采样 `runs/framework-cycle/baseline-pg.sample.txt` 落在：
`cspark_compile -> cspark_pg_adapt_plan -> cspark_pg_adapt_graph -> cspark_pg_decode_plan -> handle -> encode_bound_plan`。
原 graph adapter 路径是 GraphAdapter build → encode → decode → handle 再 encode。

新增 frontend 私有 `retain_pg_graph_plan`，执行同一 canonical encode、512KiB/NUL 入口限制和
完整 independent decode，计算相同 schema，保留已编码的原 canonical bytes，删除最后一次冗余 encode。
外部 `cspark_pg_decode_plan` 入口及其任意 wire canonicalization 行为保持不变。
完整 schema/type/NULL/graph 校验仍保留，decoded handle 不持有调用方描述符；
没有 codec 格式、PG ABI 或公共计划 API 变化。

`pg_plan_benchmark` 是 EXCLUDE_FROM_ALL 的诊断目标，不增加/替换 CTest：
`cmake --build build --target pg_plan_benchmark`，随后 `build/pg_plan_benchmark CAPTURED_BOUND_PLAN`。
它在同进程中交替次序运行新旧 handoff，各 6 次，每次验证 canonical wire 完全一致。
测量只覆盖 GraphAdapter build 之后的 handoff，不是完整 SQL 或完整 adapter。

### RPC 预算与环境

首次补采与初次对照的 Q14 出现前端 RPC timeout；部分运行 Q64/Q88 也失败。
这不是 SQL 结果错误，不能把失败请求用于成功性能对照。文件原样保留在
`runs/framework-cycle/baseline-off*`、`pair-baseline`、`pair-optimized`，不删失败历史。

前端原固定 500ms RPC 对大计划在当前负载下不足。增加严格可选环境变量
`CSPARK_PG_RPC_TIMEOUT_MS`（1..3600000，未设仍 500），以及 runner 的
`--frontend-rpc-timeout-ms`（默认 500）显式传给 PG 启动环境。
后续 v3 对照两边均 10000ms，statement=180s、task/admission=180000ms。
这不是性能优化收益，不将超时变成功等同于提速，也不宣称原默认预算问题已经解决。

## 验证与结果

开发聚焦 adapter/gateway 2/2 通过；后续增加预算解析/诊断失败断言后纳入最终受影响集合。
PG adapter 测试验证 canonical ABI replay、schema 和 caller descriptor 变更不影响原 handle；
Gateway 测试验证释放后证据保留、无效预算拒绝、不可写诊断目录不替换原 quota SQLSTATE。

5-query v3 对照、同进程 handoff 测量、最终完整 99 SQL 及受影响回归结果如下；
局部优化收益和端到端测量分别报告。

### 聚焦结果

v3 两轮均 5/5 精确正确，逐条完成 Task 数为 10/21/162/119/88；逐任务日志与 Worker
计数器的 total/fetch/execute/publication 时间总和完全一致，无缺采或 incarnation 变化。

| SQL | baseline 请求秒 | optimized 请求秒 | optimized Worker execute 累计秒 |
|---|---:|---:|---:|
| Q93 | 3.830069 | 1.370738 | 0.535204 |
| Q01 | 8.620540 | 4.825695 | 1.664851 |
| Q14 | 103.196626 | 50.463807 | 5.674835 |
| Q64 | 36.579665 | 23.252660 | 4.337415 |
| Q88 | 23.946954 | 14.709157 | 2.701655 |

机器上存在其他 Java/应用/测试负载，Worker 与 Master 时间也显著变化；不能把上述全部端到端
下降归因于冗余编码优化，更不能与早先约 209 秒整轮结果直接比较并声称提速。

同进程交替 handoff，各路径 6 次、全部 canonical wire 精确相同：

| 捕获计划 | baseline 中位秒 | optimized 中位秒 | 局部下降 |
|---|---:|---:|---:|
| Q14 | 1.899608 | 1.185336 | 37.60% |
| Q64 | 0.642998 | 0.489570 | 23.86% |
| Q88 | 0.361441 | 0.236695 | 34.51% |

原始样本、冻结 binary/module、每条 query-cycles.json/md、Gateway/service/Worker task 原始计时
均在 `runs/framework-cycle/`；同进程样本为 `q14/q64/q88-handoff.jsonl` 与 `handoff-comparison.json`。

### 最终验收

最终受影响回归 **7/7** 通过，264.15s：pg_resident、pg_gateway、pg_adapter、consumption、
result_cursor、plan_service、pg_custom_scan。实际注册入口及命令在
`runs/framework-cycle/test-registration.json`；没有将过滤集合称作全仓回归。

冻结制品仅运行一次最终原始 99 SQL：AQE off、SF0.01、两单槽 Worker、Debug/macOS ARM64，
前端 RPC 10000ms，statement 180s，task/admission 180000ms；**99/99 精确一致，0失败、0超时**。
无无关 CTest/外部存储/metadata 全仓重验；默认-on 由相关 resident/gateway 回归覆盖，
本切片没有重跑完整 99 条 AQE-on，不新增 AQE 性能结论。

| 最终整轮视角 | 秒 |
|---|---:|
| SQL request 累计 | 248.401590 |
| Gateway session 累计 | 183.219072 |
| request 减 Gateway session | 65.182517 |
| Master source resolve / physical planning | 22.513451 |
| Coordinator 初始化 | 0.218288 |
| Coordinator execute | 143.310046 |
| Stage window | 116.545117 |
| Worker attempt total 累计 | 46.832247 |
| Worker task execute 累计 | 31.514975 |
| Worker 未掩盖 fetch 等待累计 | 7.027631 |

以上是嵌套/并发视角，不是可相加的 SQL 阶段分区。所有 99 条逐 Attempt 计时与独占 Worker
前后计数器的 count/total/fetch/execute/publication 精确一致，整轮又与 Worker 最后累计相符：
**2867 attempts，99/99 无缺采，无 Worker 重启**。control drop=0，coverage 和等于 window。
所有 freeze 的 binary/module/runner/summary SHA-256 在回归、最终 99 条后保持一致。

99 条逐项结果见 `runs/framework-cycle/final99-off/query-cycles.md`，完整字段、每个 Task 起止/
执行时间在同目录 `query-cycles.json`，原始日志在 `telemetry/QUERY_ID/`。
这次 248.40s 不能与前序 209.40s 当作相同环境下的速度对照：RPC预算不同，机器负载和 Worker
执行时间显著变化。已证明的是局部 handoff 重复编码删除及其交替测量收益，**没有稳定端到端
加速比例证据**，更没有解决全部框架开销。

### 下一切片依据

普通链路仍有 22.51s Master 规划和 65.18s Gateway 之外边界，Stage 116.55s 与 Worker
31.51s 累计执行之间也有显著空间。优先用本次每条数据继续拆 PG/adapter 的剩余编解码、
Master planning 内部步骤、Stage 关键路径及任务间空档，不能把全部差额都归成某个锁或 sleep。
500ms 默认前端 RPC 对大计划的适用性仍待单独处理；本轮仅提供显式诊断预算，未默默放宽默认值。
