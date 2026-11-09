# 来源 RPC 完成通知与剩余框架耗时

本文保留原制品的定位与测量。当前完成FD等待已去除20ms定时兜底，EXPLAIN也使用完成FD；现行通知、取消和消费语义见[frontend设计](../design/frontend.md#完成通知消费背压与取消)。下文旧fallback描述仅适用于记录中的历史制品。

起点 b2ce9f3，复用前轮已完成的优化；新证据保留在本 worktree 的
`runs/framework-followup/`。这是继续定位记录，最终 SQL 对照和验收在本记录收口。
只使用 Q93/Q01/Q14/Q64/Q88，初始定位仅运行 Q14；不执行原始 99 条。

## 口径和观测边界

SQL 总时间与 Worker 累计执行不能相减为纯框架 CPU。Worker 活跃区间并集只覆盖
被记录的 Attempt 活跃时间；其外仍有编译、规划、必要 I/O、状态传播和未测量等待。
新增 query_convert_prepare，以及每个 QueryScope 的 normalize/sources/infer/keys 诊断；
子区间不包含递归子 scope，分别累计。bindings_read_context/verify_mapping 也会在
preplan、Portal 等其他边界调用，不能全算进 query_convert 或再与 sources 相加。

ControlTimings 增加 scheduler_turn、scheduler_refresh 和 scheduler_ready。它们是
嵌套观测视图，不参与原 AQE/准备/完成 coverage 位图；不会将 Worker 或未测量时间
重新标成框架空耗。stage_statistics 新增交叠/覆盖断言；master_control、
stage_statistics 开发检查通过。没有调整执行顺序、锁、校验、超时或恢复协议。

## Q14 定位

只增加观测的 Q14 精确正确、计数/trace 完整。一次样本：query_convert 1.191316s，
其中 41 次 scope 来源绑定 1.087765s，类型推导 .101943s，normalize .000529s；
PG planner 仅 .001345s。scheduler_turn 累计 .761271s（1312 次），
refresh .020385s，ready .101827s，后两项嵌套在控制路径中。

继续拆来源调用：另一次 Q14 的 49 次 bindings_read_context 累计 1.175986s，
verify_mapping .252623s；这些计数跨越 query_convert/preplan/postplan 等不同边界。
`resident.c::cspark_pg_read_sources` 启动异步 RPC 后，反复以
`cspark_pg_wait_interrupt` 的 20ms WaitLatch timeout 发现完成；辅助线程没有完成唤醒。
源码的固定等待与49次调用的实测时间量级吻合；保留原始样本，不把两次机器波动算收益。

下一步沿原异步 C ABI 增加完成信号，让 PG C 层可中断地等待该信号；保留原 RPC
预算和 20ms fallback，不在 C++ 辅助线程调用 PG API，不缓存来源快照，不删解码或映射校验。

## 完成通知实现

`RpcHandle` 为一次来源 RPC 持有独立的非阻塞、close-on-exec pipe。辅助线程先发布
future 的值或异常，再写入完成字节；PG 使用 `WaitLatchOrSocket` 同时等待完成描述符、
原有 latch、20ms fallback 和 postmaster 死亡，并在等待前后检查中断。完成字节不读走，
因此完成早于等待也不会丢失；响应和错误仍由 `cspark_pg_rpc_poll` 决定。释放 handle
先等待辅助线程退出，再关闭描述符；辅助线程不调用 PG API。

来源 RPC 次数、来源快照、解码与映射验证不变，不增加缓存，不调整超时、持久化、
输出选择或恢复语义。Session 等其他等待路径保持原逻辑。

开发探测 Q14：49 次 source_rpc_wait 累计 .061512s，bindings_read_context .126443s，
query_convert .286320s，SQL 7.171855s；结果精确相等，185 个 Task。该单次探测只证明
固定等待被消除，不能替代最终交错 SQL 对照。

## 验收范围

新制品运行全部已注册 frontend core/integration 消费场景，并包括 master_control 和
stage_statistics 的新增计时覆盖断言，共25项；选择/命令保存于
`runs/framework-followup/acceptance-selection.json`。覆盖来源权限、映射/类型/NULL、
resident PG、native cancel/timeout、错误恢复、断连/后端死亡及 Master 恢复等路径。
本轮没有改变调度、结果选择和恢复持久化逻辑；前轮 final-v7 的恢复矩阵证据仍保留，
不重复无关存储和网络矩阵，不声称全仓库重新验收。

首次范围验收20项通过，5项在机器休眠期间失败/超时：integer_types 出现消费租约
过期，其余为 lag_lead/bound_plan/relational/aggregation 超时（其中两项已输出 passed，
但进程清理遭休眠打断）。系统电源日志记录2026-10-27 08:49:34 Clamshell Sleep、
其后多次 Maintenance Sleep、10:09:32 FullWake；原始日志保留在
`runs/framework-followup/power-log.txt`，不将这次运行追改为通过。只重跑上述5项，
不提高任何超时。性能控制器另外拒绝超过5秒的监测空窗，避免把休眠样本当作性能。

## 最终交错对照

基线 bfcb9b4 已包含前轮优化，新增计时与候选完全一致；候选运行提交 b6a8948。
本轮不是重新测量原 main。原 main 的30%目标与恢复验收见
前轮完整交付，不能将两批中位数拼接成新的受控收益。
同一SF0.01数据、Debug、AQE off、两Worker各单槽、telemetry开启；SQL180s、
Coordinator180000ms、frontend RPC10000ms均不变。顺序B/C、C/B、B/C，
每条每侧3个有效样本；6次运行无并发构建/测试或监测空窗，未剔除慢样本。

秒，中位数 [最小值, 最大值]：

|SQL|基线|候选|本轮下降|
|---|---:|---:|---:|
|Q93|0.436247 [0.436002, 0.437696]|0.345765 [0.280132, 0.351881]|20.74%|
|Q01|0.641285 [0.562200, 0.749675]|0.548169 [0.527066, 0.567689]|14.52%|
|Q14|7.899649 [7.834289, 8.463267]|6.136192 [6.099768, 6.298672]|22.32%|
|Q64|4.272651 [4.170505, 4.640905]|3.932376 [3.018411, 4.065247]|7.96%|
|Q88|2.210858 [2.194218, 2.450066]|1.851676 [1.665037, 2.052018]|16.25%|

各阶段独立中位数，格式基线→候选，单位秒；嵌套/并行值不能相加：

|SQL|前端转换|Master规划|Stage墙钟|Worker执行累计|Worker活跃并集|
|---|---:|---:|---:|---:|---:|
|Q93|0.047686 → 0.006220|0.013363 → 0.011367|0.172866 → 0.176705|0.110661 → 0.112947|0.096000 → 0.103000|
|Q01|0.098475 → 0.016135|0.034215 → 0.034316|0.254696 → 0.298651|0.141002 → 0.126740|0.157000 → 0.150000|
|Q14|1.183461 → 0.306620|0.655506 → 0.663541|4.483550 → 3.808046|2.106637 → 2.015610|2.409000 → 2.288000|
|Q64|0.196357 → 0.093580|0.314202 → 0.306225|2.787397 → 2.601217|1.371221 → 1.267526|1.637000 → 1.391000|
|Q88|0.253595 → 0.053035|0.153112 → 0.154673|1.161864 → 1.100171|0.468381 → 0.461868|0.624000 → 0.571000|

30次结果全部与独立oracle精确相等；6次运行各SQL的BoundPlan字节、PG输出OID、
Task数量及来源RPC调用次数一致。Task数Q93/Q01/Q14/Q64/Q88为10/23/185/125/88；
无缺失Attempt计时或dropped control spans。Q93/Q01未出现稳定退化。

Q14直接证据：49次来源RPC等待中位数1.026745→.067413s，来源获取
1.123188→.136945s，前端转换1.183461→.306620s。来源获取内仍完整解码与校验；
映射校验.227551→.175235s的波动不是删除工作。SQL共下降1.763457s，
其中Stage墙钟4.483550→3.808046s也下降，但本改动在Stage之前，不能把该.675504s
全部归因于完成通知；它可能包含主机/缓存/调度波动。明确的固定等待收益约.96s，
端到端三次候选均优于三次基线。

## 剩余开销与边界

Q14候选Stage中位数3.808s，Worker活跃并集2.288s；两者差值约1.52s仅为
不同测量口径的近似观察，不是已证明的纯CPU空耗。Worker活跃并集约占SQL37%，
不能据此把其余63%全部叫框架浪费。

Q14候选任务准备累计.609874s，其中请求保存.430173s；恢复文件写入累计.525850s，
包括555次发布，文件fsync累计仅.014193s、目录fsync .000250s。文件写入与保存等
互相嵌套，不能相加；实际证据不支持把剩余时间都归因于fsync。scheduler_turn
累计.538977s，refresh .016820s、ready .069117s为其嵌套诊断。Master规划.663541s、
Coordinator setup .381281s、cleanup .251560s仍需后续按自身阶段定位。
当前没有发现必须改变恢复持久化模型或输出权威才能继续的证据；本轮不提出此类调整。

## 制品与复现证据

`runs/framework-followup/artifacts/{baseline,candidate}`保存冻结可执行文件和PG模块；
`final-pair-metadata.json`记录完整参数、顺序、SHA256和空闲监测，
`final-{1,2,3}-{baseline,candidate}`保留实际运行的完整report、telemetry、Worker日志、
来源BoundPlan和oracle/actual。`final-comparison.json/.md`包含所有阶段样本、中位数与范围。
`trace-view/qXX-median-worker-trace.json`是可导入Perfetto/Chrome Trace的真实Worker/
结果选择区间；每侧按各自首次Worker开始对齐，不伪造前端/规划的开始时间。

25项所选验收最终均取得通过记录：首次20项通过，休眠影响5项原超时复验5/5通过。
`final-validation.json`保留两次实际结果，不把首次失败抹去；本轮恢复验证包含
resident原有Master loss/backend SIGKILL/取消等场景，前轮六种resume矩阵未重复运行。
`delivery-manifest.json`记录制品/配置/原始证据哈希；`run_final_pairs.py`、
`summarize_final.py`、`export_traces.py`分别复现测量、统计、trace导出。
模块边界、构建和diff检查通过。所有提交仅在本地，不推送；证据是单机多进程，
不是Linux或物理多机验证。
