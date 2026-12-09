# TPC-DS 99 SQL：AQE 开关与框架耗时诊断

以下 AQE 开关与计时数据对应当时的历史制品。当前 RPC 与阶段计时字段见[性能计量参考](../testing/benchmarking.md#rpc-边界追踪)。

日期：2026-10-26；运行时基线 `2b6053b2fc5e04f9d53ff241046b8534b4b95d60`。
本次只改测量工具，不改变运行时、SQL、数据、计划或 AQE 策略。

## 制品和测量范围

worktree：`/Users/dekker/.codex/worktrees/trace-timing/lemo`，分支 `codex/trace-timing`。
本 worktree 新建 Debug 构建，固定 DuckDB 1.4.3、PG 17.4；PG 部署依赖复用
`/Users/dekker/code/ai/lemo/.deps/pg-function-acl`，每轮新建 resident frontend 和集群目录。
原始数据 `/Users/dekker/code/ai/lemo/runs/tpcds-sf001`（SF=0.01），两个单槽 Worker。

两轮分别显式 `--aqe on` / `--aqe off`，均开启 AQE telemetry，statement timeout=180 秒，
task/admission timeout=180000 毫秒。先 on 后 off，串行各一轮。binary、PG module、runner、
数据 manifest 的 SHA-256 两轮一致；运行结束再次核对 binary/module/runner 未变。
每条原 SQL 和来源类型按既有 manifest 校验；保持原精确比较器。

`request_seconds` 仅计时实际 `client.query(sql)`，包含正常 PG 编译、后端、结果消费及协议响应；
不包含独立 oracle、`lemo_compile` 诊断预检、结果比较和建环境。旧 `seconds` 仍是包含这些工作的兼容性流程时间。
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
`aqe-on` 和 `aqe-off` 后，执行 历史汇总工具（内部阶段计时移除后已退役） 重建汇总。

已验证：两个目标构建成功、Python 语法、模块边界、diff 检查；两轮完整 99 SQL。
所有 trace 父子区间包含关系、metrics count/sum/error 与 trace 一致；control 覆盖和等于 window；
AQE/control dropped 均为零，trace error 均为零，关闭模式无 AQE span。
未运行无关 CTest/故障恢复回归，运行时代码无修改。

这是一组 Debug/macOS ARM64/单机/SF0.01 的诊断样本。固定 on→off 顺序存在缓存/顺序偏差，
机器上有其他会话活动；不承诺稳定加速比例、物理多机/容量或 tracing 本身的开销。
AQE on/off 对比两边都打开 telemetry，不能据此估算启停 telemetry 的额外成本。

## 2026-10-29 SF10 Q29：单次决策共享 Join 输入证明

本节与上面的 SF0.01 Debug 样本分别记录。三节点 SF10 的既有单轮记录中，Q29 为
20.0438s，Spark 历史热轮中位数为 10.5133s，数值规范化后的袋结果及行序一致。
Q29 无子查询或 CTE；这里不处理 Q10 的参数域去关联展开。

原始记录在 `runs/q29-analysis-20261029/telemetry/`，运行制品基线为 `3a25c3d`。
270 个 Task、17 个 Stage；AQE 判断累计 2.0411s、记录 0.9186s、激活 0.3018s。
按区间并集对齐 Worker 时钟，AQE 与无 Task 执行区间交集约 2.8285s；跨主机时钟误差
仍影响区间对齐精度。累计 RPC/验收时间与计算有重叠，不能直接相加成可节省墙钟时间。

源码确认 `select_adaptive_plan` 顺序尝试 skew、broadcast、coalesce 时，每条 Join
候选都重新调用 `join_read_proof`，重复完整 `validate_plan`、物化统计及块读取证明。
本次将三个候选实现留在文件内部，同一次选择调用共享一个局部只读证明；拒绝的形状也只检查一次。
独立公开候选接口仍自行核验；不跨决策、Stage、generation 或计划修订保存证明。
候选输出图校验、候选顺序/阈值/稀疏门禁及激活前重新核验均保持。

实际读取上游 Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：
`AdaptiveSparkPlanExec.scala` 的物化完成、`replaceWithQueryStagesInLogicalPlan`、`reOptimize`
及候选采用流程；`AdaptiveQueryExecSuite.scala` 的空 Stage 合并以及 SPARK-30291
物化异常测试。采用物化结果驱动、候选检查后采用及错误终止的边界；局部 JoinReadProof
复用是 lemo 的兼容实现优化，不声称复制了 Spark 的证明缓存机制。
源码保存于 `runs/q29-analysis-20261029/upstream/`。未执行上游测试，未改状态权威或恢复语义。

验证：通过 runner 先 `--list`、准备，最终选择 `dataset`、`bound_plan_network`，
`runs/test-runner/20261029T110314Z-b0d2777f/report.json` 为 2/2 通过。
新增全部八种规则开关组合与独立候选接口顺序执行的计划/任务分组一致性，
以及成功调用后变更选中 Attempt、重复 Stage 的重新拒绝测试。
已有 skew、稀疏广播拒绝及 coalesce 回退用例继续覆盖候选链。
远端 Linux Release 增量准备报告为 `runs/q29-analysis-20261029/after/linux-build-report.json`，
未重复本机已覆盖的两项测试；只替换 master CLI，Worker、PG 模块、数据及配置复用原制品。
Q29 单次复测 **18.0992s**，原记录 **20.0438s**，减少约 **9.70%**。
AQE decision **2.0411s → 0.9993s**，减少 **51.04%**；record **0.9186s → 0.9456s**、
activation **0.3018s → 0.3103s**，本次未改后二者。
17 次决策、3 次改写/激活、17 个 Stage、270 个 Task 保持，8 行结果与原 lemo 逐值逐行完全相同。
记录、制品 SHA 和比较保存于 `runs/q29-analysis-20261029/{artifact-identity,comparison}.json`。
这是复用历史基线的单次比较，不能排除缓存/机器负载影响，不将全部墙钟减少归因于证明复用；
未重跑 99 条或 Spark，不宣称稳定性能比例。当前未提交、未推送，main 未修改。


### Q29 后续：现有初始自动广播配置对比

复用相同 master CLI `e7d6328c…`、Worker、PG 模块、SF10 数据及资源配置，仅在
coordinator 加 `--optimizer-rule auto-mapjoin=on`，AQE 仍开启。没有修改全局默认值，
没有调整既有 8MiB/100000 行/64MiB 估算传输门禁，没有新增代码或重跑测试集合。
现有 `source_size_hint` 只沿固定来源 Project/Filter 保守继承完整来源行数/存储字节，
`choose_map_join` 在硬门禁内选择 build 侧；本次 Explain 确认 auto MapJoin 选择。

单次 **18.0992s → 11.7135s**（约减少35.28%），8行结果和顺序逐值一致；
Stage **17 → 13**，Task **270 → 174**，AQE decision **0.9993s → 0.1050s**。
相较历史 Spark 热轮中位数10.5133s，当前单次比为约1.114倍，不是稳态比。
证据位于 `runs/q29-analysis-20261029/auto-mapjoin/` 与 `mapjoin-comparison.json`。

这一结果说明，在 Q29 上编译期自动广播关闭引入的额外 Shuffle/阶段及控制开销，
比继续削减少量激活校验更值得优先处理。并非所有中间物化已消除：store_sales仍输出约750MB。
该配置样本与完整99条默认关闭的记录分开，不能将其混入统一配置汇总，也不据单条SQL改变默认值。
沿用前节单轮、缓存/共享主机负载局限；未新增实现或声称通用SQL性能提升。


### 默认策略更新

2026-10-29 用户明确要求将现有 `auto-mapjoin` 从默认关闭改为默认开启。
`PhysicalOptimizationOptions::auto_map_join=true`，CLI `sql` / `explain` 和 Coordinator
沿同一个默认字段生效；`--optimizer-rule auto-mapjoin=off` 仍可显式关闭。
只改变缺省配置，不改来源统计门禁、显式 Join 策略优先级、AQE 或 wire。
上面的专项测试仍按其实际显式参数和原制品解释，不改写历史99条基线。
真实 Worker 用例改为直接使用默认开启，并通过登记入口显式关闭做对照；覆盖两侧 build、
Semi、NULL-safe、空表/重复行，以及未知/超限/求值错误/强制Shuffle门禁。
最终通过统一入口选择 `bound_plan`、`typed_execution`、`dataset`，3/3通过，报告
`runs/test-runner/20261029T111736Z-951445dd/report.json`；本地文档链接及diff检查通过。
复用前述同算法显式开启Q29性能证据，不额外重跑查询或99条。默认值改动未提交、未推送，main未修改。
