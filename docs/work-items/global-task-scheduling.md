# 多查询推进与全局任务调度

日期：2026-10-23。基线 `3b46712`；分支 `codex/global-task-scheduling`。

## 目标与范围

用户授权以 Spark 4.0.1 为固定源码参考持续实现多查询执行推进和全局 TaskScheduler。保留 Registry 资源权威、现有 FIFO 与空闲容量利用、Stage/Attempt 围栏、取消/发布及失败恢复。AQE、Shuffle 数据协议、SQL 和表能力不扩展。不 push。

## 源码依据与适配

- Spark `core/src/main/scala/org/apache/spark/util/EventLoop.scala`：串行事件处理；阻塞操作交其他线程。已核对官方 v4.0.1 源码。
- Spark `scheduler/TaskSchedulerImpl.scala`：统一活跃 TaskSet、跨 Job 调度、Backend 与结果线程交接；公开入口同步保护，TaskSetManager 由调度器保护。已核对官方 v4.0.1 源码。
- 接下来继续核对 DAGScheduler、TaskResultGetter、Pool 和 CoarseGrainedSchedulerBackend，分别记录实际移植与 cspark 适配，不能把参考类名视为完成实现。
- 官方固定源码入口：<https://github.com/apache/spark/tree/v4.0.1/core/src/main/scala/org/apache/spark>。

cspark Query 身份与 Spark Job/Stage 数字身份不直接等同；现有持久轮次、读取引用、输出验收、表提交与资源预留继续保留各自权威。慢通信、结果验收与正常控制推进需要分离，不在全局控制锁中调用业务回调或等待 RPC。

## 当前差距

QueryService 固定两条线程同步执行查询；Coordinator 为每个 Query 创建 TaskScheduler 和 Backend；DAGScheduler.run 在自身循环 poll；TaskSet 推进同步做 RPC、结果验收及诊断。共享 Registry 与 FIFO 已实现，不能把当前状态描述为各查询独立计算集群可用容量。

## 实施进展

进行中。首先拆开 DAG 提交就绪任务与消费完成/失联事件，保留独立 CLI 的同步驱动；此阶段不会单独消除两查询限制，也不声明全局调度已实现。其后接入共享调度及查询生命周期、隔离慢操作，实际细分依据源码核对。

## 验证计划与状态

开发先运行 master_control 及对应新增确定性场景，再覆盖真实多查询、取消、发布、Worker 失联和恢复。最终源码与文档收敛、依赖/注册预检完成后，运行一次完整主 CTest；集成交接包含独立元信息服务检查。不得以三个查询最终完成代替第三个查询在前两个阻塞期间实际推进的证据。

首个准备切片已通过 Debug master_control_test 构建、master_control 1/1（1.54 秒）、模块边界 197 文件及差异空白检查。原有 DAG 确定性场景改由外部驱动提交/事件入口，验证该入口不直接派发或轮询 Backend；最终输出丢失仍覆盖同步兼容入口。尚未运行真实多查询或最终完整回归，全局调度目标未完成。

GitHub 原始源码终端下载遭连接重置，已通过浏览工具读取官方固定版本；本地依赖复用主目录固定安装，构建与 runs 独立。Linux、物理多机、容量与性能仍需独立验证。
