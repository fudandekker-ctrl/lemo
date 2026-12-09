# 任务准备、结果选择与重复 RemoteTask 编码

基线 1950ca6；本轮沿 Q14 task_prepare/result_select 继续拆解，只运行
Q93、Q01、Q14、Q64、Q88 和直接相关测试，没有运行 99 条或全仓库回归。

本页的计时、瓶颈排序与收益对应历史制品。当前比较应使用[基准测试说明](../testing/benchmarking.md)中的请求、编译和结果消费口径。

## 观测和定位

ControlTimings 增加 Task 准备的四个子区间（reservation、Worker 能力检查、准备回调、
request 保存）和结果选择的两个子区间（checkpoint、内存输出登记）。同步与线程池分支
均覆盖。父区间、三组 coverage 含义不变，子区间不可与父区间累加。

先构建只增加计时的基线，冻结 binary/module 后跑五条，再测优化后五条。
Q14 基线 task_prepare 0.799782s，其中 task_request_save 0.558699s、
task_reserve 0.237463s；result_select 0.854857s，其中 result_checkpoint 0.849675s、
result_publish 0.001626s。Worker 检查仅 0.001373s，准备回调约 0.0001s。
在该次 Q14 基线中，结果选择开销主要来自恢复记录处理，内存输出登记约为 1.6 ms。

源码调用链：TaskSetManager → save_attempt_request/save_attempt_selection →
encode_remote_task/decode_remote_task。旧 encode_remote_task 在 encode_task_spec
已验证 TaskSpec 前又单独验证一次；decode_remote_task 已经通过 decode_task_spec
验证内部任务，最后却调用 encode_remote_task 重新序列化全部内容，只为检查外层字段。
内部 LocalPlan 的验证和序列化因此被重复执行，影响派发、Worker 收取和恢复记录读取。

## 实现及边界

modules/cluster/protocol/src/remote_task.cpp 增加私有 validate_remote_envelope，复用原有远端引用、
artifact key、fallback、broadcast、publication、registration、native write 条件。
编码先由 encode_task_spec 验证并取得字符串，再检查和编码外层；解码先由
decode_task_spec 验证内部任务，再检查外层，删除以完整重新编码代替外层检查的路径。

没有新增公开 unchecked API、信任标记或缓存。合法数据仍使用原版本和字段顺序；
非法内部 TaskSpec/LocalPlan 仍由其所属解析器拒绝，外层条件不放松。
恢复记录文件格式、选择裁决、Attempt 身份、输出布局/hash、不可覆盖发布和 fsync
顺序均保持原有契约。

## 验证

lemo、相关测试目标构建成功，lemo_pg 依赖检查无待构建项；模块依赖检查通过。
选择 task_protocol、worker_local_plan、master_control、stage_statistics、
network_resume_mirror，5/5 通过（9.71s）。选择覆盖协议/真实 Worker/取消与故障调度、
新增计时交叠和 Coordinator SIGKILL 后恢复，不运行无关 system 或原始 99 条。
本轮未宣称完整恢复矩阵、物理多机、容量或 Linux 验证。

新增独立构造 wire 的解码拒绝用例，避免 fixture 被编码器提前拒绝而没有测到解码器。
覆盖 v1/v2/v4/v5 的输入数量、非法 key、bytes、fallback、尾部字段与版本归一化，
v5 registration、v6 非法 native context、v3 非法 publication、v7 非法 broadcast，
以及内部 TaskSpec 非法分区数；原有 Worker 测试覆盖合法 typed/v7/多端口结果及 checkpoint。
新增计时测试确认子区间与父区间交叠时 coverage 不重复计算。

## 五条 SQL：不宣称整体稳定提速

SF0.01、AQE off、Debug/macOS ARM64、同机双单槽 Worker。两侧同一 runner/manifest/
原始 SQL/来源映射/拓扑；statement=180s、coordinator=180000ms、frontend RPC=10000ms。
BoundPlan 字节相同，Task 数为 10/21/162/119/88；两轮各 5/5 精确一致。
每条新增子区间调用数均等于完成 Task 数，Portal 一份、前端四段各一份、逐任务计时完整，
control 无 dropped spans 且 coverage 之和等于 window；测后冻结制品摘要未变。

| SQL | Task submit 前→后 s | Task prepare 前→后 s | Result select 前→后 s | SQL 前→后 s | Worker execute 累计 前→后 s |
|---|---:|---:|---:|---:|---:|
| Q93 | 0.0181→0.0145 | 0.0300→0.0866 | 0.0276→0.0634 | 0.5172→0.6279 | 0.053→0.098 |
| Q01 | 0.0383→0.0355 | 0.1230→0.1750 | 0.1095→0.1238 | 1.0359→1.1802 | 0.129→0.190 |
| Q14 | 0.5322→0.3577 | 0.7998→1.2343 | 0.8549→1.0709 | 8.8642→8.7901 | 1.558→1.513 |
| Q64 | 0.3949→0.2857 | 0.5931→0.8771 | 0.6201→0.7645 | 5.5461→5.6268 | 1.298→1.438 |
| Q88 | 0.1551→0.1401 | 0.4002→0.5670 | 0.4216→0.4814 | 3.0543→3.8303 | 0.486→0.556 |

提交阶段五条下降，但请求与 selection 保存并未下降；未改动的 reservation 也普遍变慢。
这些区间包含 I/O、同步及调度等待，两轮单次 wall time 不能隔离这些因素。
不能用 CPU 局部改善解释全部端到端变化，也不能把 SQL/Worker 累计比例当作纯框架占比。

## 固定任务计划的独立 CPU 回放

从本轮保存的 Q14 execution.plan 派生全部 162 个任务的 TaskSpec/LocalPlan 形状；
输入 endpoint/key/registration 是固定占位值，不运行 SQL、不读取数据、不写 checkpoint。
独立程序分别编入基线 1950ca6 的 remote_task.cpp 和优化后的同文件，其余依赖相同。
五轮每轮编码/解码全部任务，记录 process CPU 与 wall；不把此回放当作真实 SQL。
两侧完整任务 wire 集合 SHA-256 都是
b847d4a1cb76008f719dc88ecdbcad01bd0017455e4574c302c2edc85e8e89aa。

| 162 个任务的单轮中位数 | 前 s | 后 s |
|---|---:|---:|
| encode CPU | 0.089971 | 0.080740 |
| decode CPU | 0.168601 | 0.080357 |
| encode wall | 0.090250 | 0.080941 |
| decode wall | 0.168757 | 0.080604 |

局部解码 CPU 约减少 52%，但每轮仅约节省 0.088s，不能解释数秒级 Stage 开销。

## 下一处有证据的边界

attempt_checkpoint.cpp 的正常路径每 Task 发布 reservation、remote、selected 三份文件；
每份通过 publish_local_file 同步文件和父目录。Q14 的 162 个无重试 Task，仅此路径
对应 486 次发布、972 次 fsync 调用，尚不含其他恢复/生命周期记录。
源码数量不等于耗时证明；当前计时尚未分开文件读取、解码、复制与 fsync。
下一步应分清 checkpoint 内部成本，再讨论能保持 Attempt 消耗、先持久化再派发/选中、
不可覆盖及崩溃恢复契约的批量日志方案，不能直接删除同步而宣称等价。

所有证据保留于 runs/framework-attempts/：baseline-off/optimized-off 的 report、
query-cycles、telemetry、PG 日志；comparison.json 的逐条阶段/覆盖断言；
artifact-sha256.json、构建日志、test-selection.log、focused-tests.log；
artifacts/baseline 的 binary/module/旧 remote_task.cpp；replay.cpp、两个回放程序和
replay-{baseline,optimized}.json。回放只用于隔离编解码成本。
