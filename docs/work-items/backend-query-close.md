# SchedulerBackend 查询关闭边界

日期：2026-10-23。基线：`134459e`；分支：`codex/master-dag-boundaries`。以下为历史切片。当前 Query 关闭和未知结果的归属见[Master Backend 交接](../design/master.md#查询结束的-backend-交接)。

## 范围与实现

当时的接口改动将关闭请求与 Query 身份一起交给 Backend。Coordinator 组织查询清理，经 `TaskSchedulerImpl::close_query(worker)` 携带自身 Query 身份委托 `SchedulerBackend::close_query(worker, query)`，NetworkSchedulerBackend 承接既有 Worker RPC。自定义 Backend 必须实现新接口，仓库内两个测试 Backend 已同步补齐。

返回 true 表示指定 incarnation 的查询已确认关闭，false 表示 draining，异常表示未知。Backend 不吞异常、不重选节点、不释放资源，不因取消或节点不可派发跳过关闭。Coordinator 保留原有最多三次重试、异常诊断、清理顺序和 finish_query 回调；Registry 继续使用原注册身份裁决，只有确认关闭才释放残留预留，未知结果保留后续核对责任。

本切片不修改线协议、Registry 心跳中的后续关闭核对、Query 终态、TaskSet 策略、文件搬运、统计采集、Shuffle 或异步镜像。Registry 自有核对仍直接使用 Worker 客户端，不将该集群职责混入查询调度实例。

## 测试代码与验证状态

扩展现有 `modules/query/runtime/master/tests/control_test.cpp` 的测试 Backend，新增 backend_close 场景：确认关闭、draining 原样返回、通信异常原样传播；查询取消并 abandon 后仍可调用；不可派发的旧 Worker incarnation/registration 和 Query 身份保持；关闭入口不直接触发资源释放或 finish_query 回调。既有 Registry 未确认关闭保留预留的测试保持。

开发阶段按用户要求未编译、未运行测试；随后用户授权编译、提交并允许相关短测试，仍跳过大型回归。

- 独立 Debug 全目标构建成功，无编译警告。
- 模块所有权/include 检查通过，171 个源码/头文件；`git diff --check` 通过。
- 聚焦 `master_control`：1/1 通过，测试 0.90 秒，总计 0.93 秒，包含新增 Backend 查询关闭场景。
- 未运行 network_cluster、consumption、cluster_registry 或完整回归；不把前两切片验证当作本次证据。
- 日志保存在本 worktree `runs/backend-query-close/{build.log,master-control.log,LastTest.log}`（忽略生成文件）。

验证为 macOS ARM64 本地构建及调度控制短测试，不代表真实 Worker 关闭路径已重新验收、Linux 或物理多机验证。后续如需接入 main，再按批准范围安排集成验证。

本切片已本地提交，未合入 main、未推送。
