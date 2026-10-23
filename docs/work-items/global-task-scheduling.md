# 多查询推进与全局任务调度

日期：2026-10-23。基线 `3b46712`；分支 `codex/global-task-scheduling`。

## 授权与交付边界

以 Spark 4.0.1 为固定源码参考，实现多查询推进和 master 全局 TaskScheduler，保留 Registry、FIFO、Stage/Attempt 围栏、取消/发布及失败恢复。不扩展 AQE、Shuffle 数据协议、SQL 或表能力；不 push。

用户随后明确要求“**不用跑全部测试，只要写代码就行**”。此后停止启动构建与测试，只继续编码、源码核对和文档同步。本批按代码交付收口，最终制品未编译、未测试；不能把前段聚焦证据外推为最终验收。

## Spark 源码对照

固定来源为 [Apache Spark v4.0.1](https://github.com/apache/spark/tree/v4.0.1/core/src/main/scala/org/apache/spark)，通过官方原始源码核对：

| Spark 文件/入口 | 采用的机制 | cspark 对应与适配 |
|---|---|---|
| util/EventLoop.scala：eventThread、post、onReceive | 串行应用事件，阻塞操作交其他线程 | 全局控制线程应用任务状态；查询 DAG 使用提交/事件入口，查询级状态锁忙时跳过 |
| scheduler/DAGScheduler.scala：eventProcessLoop、taskEnded | 完成和失败经事件推进阶段 | 保留查询自己的 DAG、固定来源、恢复和输出管理；TaskSet/失联事件按交接批次进入查询邮箱 |
| scheduler/TaskSchedulerImpl.scala：submitTasks、statusUpdate、handleSuccessfulTask | 统一活跃任务集、登记就绪资格、接收异步结果 | 常驻 master 一个 TaskSchedulerImpl；TaskSchedulerQuery 隔离查询身份、历史、回调及邮箱，接纳 TaskSet 时登记就绪 |
| scheduler/Pool.scala：getSortedTaskSetQueue | 就绪任务集竞争资源 | 沿用既有 FifoTaskQueue 与 Registry 原子优先级预留，不重新实现第二份容量账本，不新增 FAIR |
| scheduler/TaskResultGetter.scala：enqueueSuccessfulTask | 结果读取/解码在独立线程池，返回调度器再选择 | 异步核验布局、摘要和原生回执；候选回复不能直接修改选中状态，选择重核注册代次与取消围栏 |
| scheduler/TaskSetManager.scala：handleFailedTask、isZombie、maybeFinishTaskSet | FetchFailed 退役任务集，迟到结果不再完成旧轮次 | 保留现有轮次及单调 Attempt；等待旧异步操作退出后取消/核对，不把旧回复交给新 Attempt |
| scheduler/cluster/CoarseGrainedSchedulerBackend.scala：makeOffers、launchTasks | 资源供给、任务传输与调度策略分开 | 保留 Worker RPC 和 Registry 成员权威；异步闭包固定 endpoint/incarnation，不读取可变节点列表 |

这是机制与职责的移植适配，不是 Scala 源码逐行翻译，也不宣称完整 Spark 调度或协议兼容。cspark 继续使用现有拉取式状态 RPC；查询身份、持久轮次、内部表提交及固定读取引用保持自身契约。

## 已实现

- DAG 分离 submit_ready / handle_events；独立 CLI 同步驱动复用同一组状态转换。准备切片已提交 `a46a53e`。
- QueryService 创建一个全局 TaskSchedulerImpl，控制线程统一推进所有托管查询上下文；调用者 poll 仅取回事件。独立 CLI 和手动恢复保留 TaskSchedulerQuery 同步路径。
- TaskSet 接纳即登记 FIFO 就绪资格，后续上下文遍历顺序不覆盖接纳顺序；Registry 仍是容量与注册关系权威。
- 通信池 8 线程、结果池 4 线程，各 256 个待执行工作上限；饱和时不阻塞控制线程。Attempt 准备、提交、状态、取消及退役核对交通信池；结果验收及可选诊断交结果池。
- 异步工作只交回固定身份的回复；选择由调度状态所有者在当前轮次、注册和取消围栏内完成。选择围栏忙时保留同一候选，控制线程不等待另一个任务的慢派发。
- 每查询准备及结果验收各至多一个回调在途，保持原生写入回调的查询内串行语义；不同查询独立推进。
- 查询调用上下文最多 64 个，另保留 64 个排队项、1024 个登记查询；调用上下文负责规划、DAG 事件消费、最终结果/表交付，并非各自的任务派发循环。
- 取消裁决等待不持有 QueryService 登记锁；内部表 publication 接纳前等待已开始的取消裁决，进入 publication 后不宣称回滚。
- 完成和失联按批次交接，避免后续失联越过未交接完成。已在运行的消费者通过 FetchFailed 表明还需要丢失输入，不因上游失联就无条件启动补算。
- 结束或初始化失败时 detach，等待本查询后台操作退出后再销毁回调所有者和输出；超时/未知关闭不冒充确认终止，不释放未知预留。

代码归属保持 master 内部；新增 `include/cspark/master/async_work.hpp`。没有改变 Worker 线协议、恢复文件格式、SQL 或表语义。

## 开发证据与未验证范围

用户停止测试之前：

- 首个 DAG 入口切片：Debug 构建、master_control 1/1、模块边界检查通过。
- 早期共享调度制品：真实 cluster_service 通过（19.25 秒），新增前两个编译门闩均保持关闭时第三查询完成，包含 FIFO、真实 Worker 进程死亡/注册替换、重试和取消原有检查。
- 后续 master_control 聚焦通过（3.99 秒）：慢准备/提交/状态/验收期间第三查询完成；取消后的延迟回复；托管模式 DAG 分支、FetchFailed、并发消费者失效、Worker 丢失及无需补算；退役/重试/非法结果；旧结果验收延迟跨 Stage 新轮次不被选中。
- 开发迭代曾失败：异步 fixture 的输出文件名不符合持久选择契约；同步 fixture 假定单次 poll 同时派发所有任务；并发消费者门闩和 ExecutorLost 空事件驱动需要适应异步顺序。另修正了运行中消费者上游丢失时过早启动补算的行为。以上失败不改写成首次全绿。

用户停止测试之后，仅源码核对补充了 Coordinator 构造/销毁回调围栏、旧退役异步操作的生命周期保留、重复查询挂接拒绝及非阻塞结果选择取消围栏。这些末端改动未重新编译或执行测试；未运行完整主回归、独立元信息回归、Linux 或物理多机测试。旧主分支的 68/68 和 2/2 不覆盖本批。

工作池与查询接纳有界不等于 CPU/RSS 硬隔离或饱和负载下的最大等待保证。持久选择的临界发布与日志仍有本地文件操作，未完成控制线程磁盘延迟或容量性能评估。依赖固定安装只读复用，扩展复制至本 worktree；build、runs 独立。源码获取的终端 HTTPS 连接重置后，改用官方浏览工具核对固定版本。
