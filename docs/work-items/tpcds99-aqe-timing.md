# TPC-DS 99 SQL：AQE 开关与框架耗时诊断

日期：2026-10-26；运行时基线 `2b6053b2fc5e04f9d53ff241046b8534b4b95d60`。
本次只改测量工具，不改变运行时、SQL、数据、计划或 AQE 策略。

## 制品和测量范围

worktree：`/Users/dekker/.codex/worktrees/trace-timing/cspark`，分支 `codex/trace-timing`。
本 worktree 新建 Debug 构建，固定 DuckDB 1.4.3、PG 17.4；PG 部署依赖复用
`/Users/dekker/code/ai/cspark/.deps/pg-function-acl`，每轮新建 resident frontend 和集群目录。
原始数据 `/Users/dekker/code/ai/cspark/runs/tpcds-sf001`（SF=0.01），两个单槽 Worker。

两轮分别显式 `--aqe on` / `--aqe off`，均开启 AQE telemetry，statement timeout=180 秒，
task/admission timeout=180000 毫秒。先 on 后 off，串行各一轮。binary、PG module、runner、
数据 manifest 的 SHA-256 两轮一致；运行结束再次核对 binary/module/runner 未变。
每条原 SQL 和来源类型按既有 manifest 校验；保持原精确比较器。

`request_seconds` 仅计时实际 `client.query(sql)`，包含正常 PG 编译、后端、结果消费及协议响应；
不包含独立 oracle、`cspark_compile` 诊断预检、结果比较和建环境。旧 `seconds` 仍是包含这些工作的兼容性流程时间。
AQE trace 输出到独立目录以保留 release 后的证据；2ms 轮询复制短暂的 Coordinator timing 文件，
有额外观测成本且理论上可能漏采，本次实际全部捕获。没有开启 DuckDB 算子 profiling。

## 结果

| 项目 | AQE on | AQE off |
|---|---:|---:|
| 原始 SQL 精确正确 | 99/99（90 ordered、9 bag） | 99/99（90 ordered、9 bag） |
| 失败 / 超时 | 0 / 0 | 0 / 0 |
| SQL 请求累计 | 270.588965 s | 209.395858 s |
| Coordinator execute 累计 | 182.0700 s | 120.8365 s |
| Stage 累计 | 159.7728 s | 99.4567 s |
| Coordinator 进程 user+system CPU | 106.5935 s | 45.5248 s |
| Worker 完成尝试数 | 2867 | 2867 |
| Worker 尝试墙钟累计 | 40.8693 s | 34.4416 s |
| Worker task_execute 累计 | 26.7097 s | 23.1668 s |
| AQE record / activation 根数 | 500 / 500 | 0 / 0 |
| Coordinator timing 捕获 | 99/99 | 99/99 |
| AQE spans | 14322 | 0 |

关闭轮请求累计少 61.193106 秒（22.61%）；Stage 少 60.3161 秒。
逐条 `task_submit.calls` 两轮全部相同，而不是只有整轮 Worker 总数相同。
不能据此断言计划完全相同或大数据/倾斜场景无 AQE 收益。

## AQE 与其余框架开销

开启轮 control 累计：decision **22.4615s**、record **33.1530s**、activation **5.9401s**，
共 **61.5545s**。对应非重叠 mask 中带 AQE 位的区间并集为约 **61.5545s**。
trace record/activation 根区间略小于 control 包装计时，不能将两者再次相加。

Record 的非重叠 exclusive 子阶段中，plan encode + 完整 round-trip validation **17.2452s**，
candidate 重新计算/初检 **10.5679s**，writer init/check **2.8466s**；
write/path preparation **0.1927s**、durable publish/temporary cleanup **0.6677s**。
当前热点主要是计划计算/校验，文件发布在这组样本中占比较小。
Activation 中 materialization_validate **2.6980s**、shuffle_build **2.6067s**。

关闭 AQE 后，仍有 task_prepare **15.3733s**、result_select **16.2756s**、result_apply **11.9984s**、
task_submit **7.3173s** 等累计区间。这些异步阶段可互相重叠，不能当端到端加法分解。
关闭轮 Stage 的非重叠覆盖：未落入埋点组 **50.2944s**、仅准备/派发 **15.5391s**、
仅完成处理 **26.9728s**、两组重叠 **6.6504s**，合计 **99.4567s**。
未埋点区间含 Worker 执行、排队、poll、锁等待及其他工作，不能全部称为调度空耗。
Worker 累计时间也不能从 Stage 墙钟直接相减。

请求减 Coordinator execute：on **88.5190s**、off **88.5594s**。这是明确的观测缺口，
包含执行窗口之外的 PG/adapter/master 规划、请求交接、结果游标消费等可能来源；
本次没有细分证据，不能将约 88.5s 直接标为 PG 编译时间。

## 优先分析的 SQL

| SQL | on 请求秒 | off 请求秒 | 差值秒 |
|---|---:|---:|---:|
| Q14 | 27.7640 | 17.1866 | 10.5774 |
| Q64 | 17.7733 | 9.0370 | 8.7364 |
| Q4 | 14.2177 | 9.5748 | 4.6429 |
| Q88 | 8.9165 | 4.7524 | 4.1641 |
| Q23 | 8.7469 | 5.3889 | 3.3580 |

后续优先核对这几条的每次 AQE 决策收益、重复候选计算、全计划编解码校验成本；
保留类型、NULL、求值边界、selected Attempt、持久化和恢复契约，不能以删除必要校验换取速度。
再细分关闭模式的结果选择/完成应用和窗口外 88.5s。这里仅提出下一步分析方向，没有实现优化。

## 证据与复现

本 worktree `runs/trace-tpcds99/` 保存：

- `aqe-on/report.json`、`aqe-off/report.json`：逐条 SQL、请求耗时、比较结果和 trace 关联目录。
- 各轮 `telemetry/QUERY_ID/`：原始 `aqe-trace.json`、`aqe-metrics.prom`、`coordinator-timings.json`。
- `comparison.json`、`comparison.csv`：99 条逐项比较、inclusive/exclusive 阶段和覆盖分布。
- `environment.json`、`artifact-sha256.txt`、两轮 stdout / 服务日志：环境、制品和运行证据。

运行入口：`scripts/tpcds_baseline.py` 新增 `--aqe on|off --telemetry`；两轮输出目录分别命名为
`aqe-on` 和 `aqe-off` 后，执行 `python3 scripts/summarize_tpcds_aqe.py runs/trace-tpcds99` 重建汇总。

已验证：两个目标构建成功、Python 语法、模块边界、diff 检查；两轮完整 99 SQL。
所有 trace 父子区间包含关系、metrics count/sum/error 与 trace 一致；control 覆盖和等于 window；
AQE/control dropped 均为零，trace error 均为零，关闭模式无 AQE span。
未运行无关 CTest/故障恢复回归，运行时代码无修改。

这是一组 Debug/macOS ARM64/单机/SF0.01 的诊断样本。固定 on→off 顺序存在缓存/顺序偏差，
机器上有其他会话活动；不承诺稳定加速比例、物理多机/容量或 tracing 本身的开销。
AQE on/off 对比两边都打开 telemetry，不能据此估算启停 telemetry 的额外成本。
