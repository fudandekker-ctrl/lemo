# 来源 RPC 完成通知与剩余框架耗时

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
