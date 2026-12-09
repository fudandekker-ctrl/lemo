# Task 主动状态同步与 Attempt 围栏专项

> 历史证据说明：本页原实现和实测来自已归档工作区 `5a56`，随 `d5b5365` 恢复。原 `runs/` 未随 Git 迁移，远端 `/mnt/disk1/codex-tpcds99-main-2920fe7-20261028`、`codex-tpcds-multifile-scan-20261029` 与 `codex-tpcds-status-updates-20261029` 保留相应原始报告；下文的旧提交/未提交状态、测试与性能数字均按当时制品解释。后续源码恢复记录见文末。现行 gRPC 通知、序号和结果获取合同见[集群协议](../reference/protocols/cluster.md)。

日期：2026-10-29。用户明确变更优先级：暂停 Q45/Q85/Q56 及其他问题的修复、补测，保留已有改动与证据，先完成 Task 状态同步。原 TPC-DS 基线及扫描优化见[原工作项](tpcds99-sf10-main-20261029.md)。本项不把状态同步专项验证冒称为上述 SQL 的修复或重验。

## 问题与范围

原托管路径对每个活跃 Task 发起状态 RPC，最短重发间隔 5 ms。原 Q56 的一次预热记录有 301 个 Worker Task、14789 次 result_status 调用，累计异步区间约14.916秒；累计并发区间不是查询墙钟。任务状态同步改为 Worker 主动通知，保留原主从职责、结果校验/选择与资源账本。

暂停中的关系优化器及其测试改动保存在本地工作区，另外保存 `runs/tpcds-status-updates-20261029/paused-other-fixes.patch`。专项 Linux 源码快照从已验收的原生扫描制品 `a627a3d6...` 复制，只叠加状态同步文件；不包含暂停中的重关联改动。源码清单在 `build-source-files.json`，不改原始数据或覆盖历史制品。尚未提交、未推送。

## 固定上游依据与最小适配

实际阅读 Spark v4.0.1：

- `executor/Executor.scala` 的 TaskRunner：RUNNING、FINISHED、FAILED、KILLED 上报，以及直接/间接结果选择；
- `executor/CoarseGrainedExecutorBackend.scala::statusUpdate`：Executor 到 driver 的 StatusUpdate；
- `scheduler/cluster/CoarseGrainedSchedulerBackend.scala::receive(StatusUpdate)`：转交调度器，终态资源处理；
- `scheduler/TaskSchedulerImpl.scala::statusUpdate`：按当前 TaskSet 查找，终态先清理对应运行映射，再交 TaskResultGetter，已结束或重复身份忽略；
- `scheduler/TaskSetManager.scala::{handleSuccessfulTask,handleFailedTask}`：成功/失败/重复及 Stage 退休边界；
- `scheduler/TaskResultGetter.scala` 的 IndirectTaskResult：终态通知后独立取结果及结果丢失分类；
- `TaskSchedulerImplSuite.scala` 的重复 finished（SPARK-37300）、取消/丢失场景，`TaskSetManagerSuite.scala` 的迟到成功、TaskKilled、FetchFailed 等场景。

原文 SHA 在 `runs/tpcds-status-updates-20261029/upstream/manifest.json`。源码来自官方固定标签，未执行 Spark 自身测试，不以概念描述代替源码核对。

采用主动状态事件、固定 Attempt 交接、终态幂等消费和分离结果取得。适配为：Worker 每个 Attempt 合并保留最新待确认通知；注册线程被状态变化唤醒，最多64项批量发送、确认后删除，失败重发同一序号，不重放业务 Task。master 接收端验证注册关系，查询调度邮箱只接受当前派发身份，终态后取一次既有完整状态/manifest，继续既有验收、选择和失败分类。取消退休等待终态通知，不重复发送取消或逐 Task 状态读取。

保留差异：本项目不引入 JVM/Netty，不复制 Spark 消息 wire；所有结果走一次既有元信息取得，通知本身不携带结果。资源仍按本项目原校验/选择或退休确认释放，未改为 Spark Driver 收到终态即归还 core。心跳独立续成员租约，状态通知不续租；失联、未知派发/终止、查询关闭和恢复责任不变。旧能力 Worker 和独立静态 CLI 保留原读取路径，正常托管新能力路径取消运行期状态 RPC。inventory v4 显式协商能力，同 incarnation 不变；旧 master 不支持新 Worker，部署先升级 master。

## 所选验证与当前进度

迭代先运行具名 `master_control_test --task-status-only`、`cluster_registry_test --task-status-only`。覆盖：运行期零状态读取，终态一次读取，重复/乱序/未知/未来 Attempt，旧 Worker 注册关系，FetchFailed、退休后迟到成功、不提前释放、失联替代 Attempt、矛盾终态不盲目重试；Worker 端覆盖合并、旧确认、丢确认保留、真实网络确认丢失重发及注册代次隔离。

首次 Worker 专项通过。首次控制专项的失联等待未消费查询失联邮箱，按既有交接屏障停住；修正测试调用者消费 `poll/take_worker_losses` 后专项通过，未改变调度屏障或资源语义。原失败日志保留。后续增加矛盾终态、真实丢确认与 inventory v4 边界，用最终测试取得证据。

最终计划只运行一次所选集合：module_boundaries、master_control、cluster_registry、cluster_service。前三项核对协议/控制与资源围栏，cluster_service 覆盖真实 Worker 进程、并发/FIFO、取消、失联重试、重启及结果释放；新增断言核对正常2/8任务仅有2/8次终态元信息取得。不扩大到关系算子、表格式或完整TPC-DS。

另外仅使用独立的301 Task 受控负载比较状态 RPC 次数，固定相同 TaskSpec 与资源，和原扫描制品分开记录。这是状态同步验证，不运行暂停的 Q56/Q45/Q85/Q64，也不冒称优化后的 TPC-DS 性能。

## 最终制品与验证结果

专项 CLI SHA256：`3e753d5f2cef91d56546f278ba897e97bae69998cba33e56cb44bd2598256e80`。本地及 Linux 所叠加源码的 SHA 已逐文件一致核对，清单为 `candidate-source-sha256.json` / `remote-source-sha256.txt`。扫描实现维持已验证版本；暂停的四个关系优化器/测试文件不在专项制品中。代码未提交、未推送。

最终所选集合中 `module_boundaries`、`master_control`、`cluster_registry` 通过。`cluster_service` 首次因隔离源码缺少 `runs/` 目录而在启动前失败，补齐目录后，停在既有 `stages.log` 断言；用原扫描制品 a627 和原测试脚本重现同一缺失，不能把完整集成入口记为通过。该源树的原协调器没有相应日志写入点，本项不扩大到生命周期日志修复。

仅在独立证据 runner 中跳过此既有断言，其余真实进程场景通过：迟到加入、FIFO/并发资源授予、Worker SIGKILL 与重试、稳定 ID 重启及新注册代次、drain/resume、运行/排队取消、结果传输/释放、资源归还、与 DuckDB 的结果比较、优雅停机。新加的正常2/8/2个 Task 查询恰好有2/8/2次终态元信息取得。`status-service-evidence.log` 保存实际输出；执行脚本中旧摘要仍含 `stage lifecycle logs` 标签，但相应断言已跳过，**不得把该标签视为验收证据**。`verification-summary.json` 明确排除此项。

测试 Python 仅在隔离目录解包 DuckDB 2.0.0 cp312 abi3 wheel（SHA256 `ab51ec57d329d6f3df37c0287b55d71c3fc07bb54b61d1afed09104f953b1431`），未改变引擎依赖或已有安装。环境启动故障、既有测试失败、专项通过分别保留原始日志。

## 三机 301 Task 受控验证

计算仍固定三机 CPU32–39、各8 slots/8 threads、16 GiB引擎内存，master为194 CPU40–43。原轮询与主动通知运行相同 fixture 源码、相同输入字节及 SQL（单行输入附加 range(100000000) 求和），每种一轮首轮加三轮预热。每轮301条结果均为 `(1,4999999950000000)`，结束后三机 reserved/occupied 均为0。

| 无抓包计时轮次 | 原轮询客户端秒 | 主动通知客户端秒 |
| --- | ---: | ---: |
| 首轮 | 7.887 | 7.992 |
| 预热1 | 8.620 | 8.244 |
| 预热2 | 8.899 | 8.506 |
| 预热3 | 9.135 | 8.122 |
| 预热三轮中位数 | 8.899 | 8.244 |

客户端墙钟包括提交/等待终态，不含下载；中位数降低7.4%。coordinator total中位数8.776→8.159秒；仅coordinator进程CPU中位数5.368→5.103秒，system CPU为1.034→0.319秒。共享物理机后台负载与顺序运行限制外推，不作稳定吞吐或TPC-DS收益结论。

原 control 诊断最多保留100000区间，等待容量记录触发两边截断，因此其中状态读取次数仅为下界，不用于准确比较。另各补一轮**独立计数验证**：host tcpdump只采集194发往测试Worker端口的请求，重组TCP字节流并按现有CSP1帧解析。初次采集有内核丢包，保留为 `*-wire-incomplete.*` 并排除；补采扩大缓冲且缩小捕获范围，双方内核丢包0、TCP重组无缺口。

最终精确计数：原轮询 **17154** 次status RPC（301个Attempt，各7–130次）；主动通知 **301** 次（各恰好1次），减少 **98.25%**。双方submit均301次，结果均正确，没有以重放Task替代通知重发。抓包轮次不并入无抓包耗时表。网络证据SHA、命令分类与解析脚本为 `wire-analysis.json`、`*-wire.pcap`、`analyze-wire.py`；完整轮次、资源账本与timings在 `*-fanout-results.json`。未修改连接池容量或原轮询间隔。

主HTML报告已增加本专项独立章节。Q56/Q45/Q85/Q64未用此制品补测，原RPC连接池错误、超时和慢查询不能据此标记解决；暂停中的关系改动仍未验收。等待容量产生的诊断记录量和既有生命周期日志断言是独立待办，不在本项扩大修复。

## 从归档恢复到当前 main（2026-10-29）

本次用户授权恢复此前遗漏的扫描与状态通知修复、合并后再跑 Q7。集成基线为 main `e326dd4`，恢复来源为 `d5b5365` 相对父提交 `424800b` 的差异；不整颗 cherry-pick 快照。32 个差异文件中恢复28个，排除暂停且未验收的 `relational_optimizer.cpp`、`bound_plan_test.cpp`、`relational_fixture.hpp`、`typed_execution_test.cpp` 四个 MARK Join 重关联文件。没有改变全局广播默认、额外扫描统计的删除或其他关系优化规则。

原生多文件扫描及其65路/重复/NULL/空袋/混合范围/晚出现Schema错误测试恢复原样。状态协议、Worker合并待确认通知、注册代次、调度终态一次读取、取消退休/失联围栏及专项测试一并恢复。`cluster_service` 的唯一集成冲突是旧 `stages.log` 检查；保留当前 main 的 `events.log` 选中身份/轮次及旧磁盘日志不存在断言，并叠加正常2/8/2任务的终态读取次数检查，不跳过现行断言。

重新检查固定 DuckDB 2.0.0 Relation/SetOp 构造与 API Union 测试；重新读取 Spark v4.0.1 的 executor/backend 状态发送、driver接收、TaskSchedulerImpl/TaskSetManager终态与重复处理、TaskResultGetter间接结果取得及对应测试。上游原文和摘要在当前 worktree `runs/q7-recovery-20261029/upstream/`，没有执行上游自身测试。架构适配及保留差异继续按本页上文，不引入 JVM，不以通知代替输出选择或资源账本。

当前组合制品通过统一 runner 完成一次所选10项回归：`worker_local_plan`、`master_control`、`cluster_registry`、`cluster_service`、`module_boundaries`、`typed_execution`、`bound_plan_network`、`bound_aggregation_network`、`network_cluster`、`network_lifecycle`，10/10通过（macOS ARM64 Release，54.31秒）。报告为 `runs/test-runner/20261029T091920Z-ff7913b9/report.json`；完整 `cluster_service` 没有跳过现行断言，包含终态读取次数与生命周期/取消/失联交接。源码未改变时不因提交/合并重复此集合。

准备期两次只读依赖核验失败：选到未完整安装的 DuckDB 下载目录、选到旧 Portal ABI 的 PG 安装。未执行测试，也未修改这些安装；之后显式只读使用主工作区固定 DuckDB、`pg-test-20261028-91a68f1e` 和已有完整 Python 环境，通过来源核验。准备报告 `20261029T091730Z-216c91a5`；并发为build6、测试2槽。新worktree独立构建，没有复用其他checkout的对象。

恢复清单、环境失败和运行原始证据分别保留在 `runs/q7-recovery-20261029/`、`runs/test-runner/`；旧专项及旧扫描数字不直接计入当前组合制品。恢复实现提交 `413c909`；整合并保留部署流程提交 `31b9423` 后，`3a25c3d` 已快进合入 main，未推送。引擎/测试源码相对10项通过制品未变；新增部署/runner交互补验9+29个辅助测试全部通过（`20261029T092156Z-753f5414`），没有机械重跑10项集合。

### 合并后 Linux 制品与一轮 Q7

Linux 制品通过正式 `modules/application/deployment/deploy_cluster.py prepare/pack` 入口准备，底层仍使用 `run_tests.py --list/--prepare-only`。源码为完整浅克隆 `3a25c3dd6057fa4cc75e31f7dd3aa67e4678a578`；初次独立镜像缺 Git，发布准备以127退出，尚未进入Q7。仅在本次构建容器补齐 Git 后重试，原失败日志保留。PG/DuckDB 安装仍只读，原安装和运行制品未修改。最终发布包摘要 `c94d10198a53e4b3277be3db990e8ea9846364448bdbef98a62467483f3f35ec`；CLI 为 `adc5a3ee96c9215cf73ded70316be2aefb2d63b6f5bb9e656dc1ad7557487d58`，三机一致；PG 模块 `ab735f18a0004429a6f6e2cf591d5f9823f4cef042e643e03b2810493d1f62a8` 与原Q7制品相同。

平台交互补验仅选 Linux `worker_local_plan/master_control/cluster_registry`，3/3通过（23.26秒），runner报告 `20261029T093044Z-058586ec`。没有扩大为完整99条、全模块或全仓回归。

Q7保持原SQL、三机本地副本、每机CPU32–39/8线程/8slots/16GiB引擎预算/24GiB容器上限、控制CPU40–43/16GiB、24分区及scan-min-partitions=24、AQE开启、广播默认关闭。所用11个Parquet文件总计1,449,147,477字节，三机SHA256逐文件核验一致。未附加调试器；已有数据及缓存复用，非冷盘/稳态性能结论。

| 项目 | 原main `e326dd4` 不采样样本 | 恢复合并 `3a25c3d` 一轮 |
|---|---:|---:|
| PG请求到结果返回 / 秒 | 168.452 | 17.933 |
| master规划 / 秒 | 0.124 | 0.124 |
| Coordinator Stage区间 / 秒 | 167.208 | 16.796 |
| promotion Join Stage4任务跨度 / 秒 | 77.553 | 4.224 |
| item Join Stage2任务跨度 / 秒 | 75.556 | 2.332 |
| result_status调用 | 80,565 | 152 |

本轮100行、无错误、无lost事件；与原不采样Q7的100行及所需顺序逐值完全一致。执行152个Worker Task，152次状态元信息取得，来源RPC字节增量0。当前观察约9.39倍缩短，只是两个分时共享主机样本；扫描和状态通知一并恢复，不能把全部收益分配给其中一项。原168.452秒样本不含之前造成4次通信重试的调试器诊断，后者已排除。

机器可读比较为当前 worktree `runs/q7-recovery-20261029/q7-comparison.json`，其中保留提交、完整摘要、逐Stage计时、任务数、结果比较及验证范围；原SQL/结果、三机摘要、输入核验、Linux runner报告和调用日志在同目录。远端独立目录 `/mnt/disk1/codex-q7-recovered-20261029` 保留源码、发布包、运行记录。只停止本次创建的空闲容器，原数据、旧制品和其他任务环境均保留。
