# QueryService / Coordinator 终态交接

后续统一的读结果交付入口为 `NetworkCoordinator::execute_result`：有序选中输出遍历、最终输出失效后的 DAG 修复和取消/发布裁决共用一条控制流程，文件下载与远端租约保留仍是两种适配动作。QueryService 直接使用返回的产物路径/远端引用；当前终态和取消裁决见[Master 执行交接](../design/master.md#queryservice-与-coordinator-的执行终态交接)。表写交接、消费租约/暂存额度、发布后不自动重算及失败释放规则保持原合同。对照固定 Spark 4.0.1 `RDD.collect`、`RDD.toLocalIterator` 和 `RDDSuite` basic operations 的分区收集/顺序职责；lemo 使用已选不可变 Worker 文件和租约，不采用迭代时重提 Spark Job 的机制。本批只编译和静态核对，未运行项目或上游功能/失败场景。


日期：2026-10-23。基线：`90fafca`；分支：`codex/master-dag-boundaries`；沿用 `/Users/dekker/.codex/worktrees/73cc/lemo`。本切片已本地提交，未合入 main、未推送。

## 设计与实现

先更新标准设计 4.3.2。Coordinator 的执行终态以正常返回、取消异常、其他异常交接；取消接受与结果发布共用原有终态锁。QueryService 的执行取消接受、消费者过期和结果释放分别表达。

- QueryService 用统一 cancel_execution 入口处理显式取消、租约过期和停服；已经安装 Coordinator 时，只有 request_cancel 返回 true 才设置 cancel_accepted。发布或失败先终结时，显式取消返回 terminal，保留原执行结果。
- 排队/规划阶段尚无 Coordinator 时接受取消，在安装后、执行前转交；原有未知请求取消 tombstone 保留。
- execute 正常返回后登记 succeeded；消费者过期或停服仅跳过结果服务登记、组织清理，不改写为 cancelled。结果登记本身的错误仍报告为结果交付失败。
- 取消异常直接归类为 cancelled，覆盖 Worker 主动取消而 QueryService 没有本地取消标记的情况。其他失败与已接受的规划取消按原有交接处理。
- cancel 可能返回 terminal 而 query_status 暂时仍为 running：计算已终结，但 Worker 清理及服务状态交接尚未退出。release 仍等待清理结束。

未改 Coordinator 取消/发布围栏实现、线协议、表事务、调度、Shuffle 或异步镜像；仅补充其公共返回值说明。

## 测试与验证

扩展已有 consumption 测试，使用测试 Worker 内的有界条件变量门：status 响应停在选择之前，close_query 响应停在 Coordinator 发布/失败之后、QueryService 接收结果之前。生产代码未加入故障注入，也不依赖概率循环命中竞态。

新增场景：取消先被接受则无成功结果文件；发布先完成则取消返回 terminal 且结果可取；失败先完成则不被取消改写；发布后消费过期则拒绝续租、释放结果并在观察历史中保留 succeeded；Worker 主动取消正确报告 cancelled。发布后关闭游标也验证不改变执行成功。过期场景仅为真实租约等待 650ms，并用实际续租拒绝验证过期，竞态窗口仍由 Worker 门控制。

- 定向构建 `consumption_test` 成功，无编译警告。
- `ctest --test-dir build -R '^consumption$' --output-on-failure`：1/1 通过，测试 4.21 秒，总计 4.25 秒；同时覆盖原有取消 tombstone、消费续租、已成功结果回收、排队/规划过期、健康恢复和有界观察历史。
- 模块边界检查通过（171 源码/头文件）；`git diff --check` 通过。
- 日志：本 worktree `runs/query-terminal-handoff/{build.log,consumption.log,LastTest.log}`（忽略生成文件）。

按用户本轮明确要求跳过耗时完整回归，没有运行长时间 network_cluster、PG 全套、存储/Hudi/Iceberg 或独立元信息服务回归。上一切片 55/55 只属于 `90fafca`，不作为本次完整回归证据。未单独注入停服/发布竞态；停服复用同一取消入口，尚无专项运行结论。本次仅为 macOS ARM64、本地/回环验证，不代表 Linux 或物理多主机。
