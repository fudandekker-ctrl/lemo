# K01：常驻 Coordinator 与集群准入

日期：2026-10-22。基线 `df3124d`。用户设定并启动的第一阶段目标：Worker 自动注册与心跳、稳定身份/进程身份/注册代、加入/排空/失联/重启、跨查询资源预留，以及无需 Worker 列表的单表 PG SQL 入口。本轮实现与验证记录作为一个完整本地提交交付，未 push。

## 实现

新增 `cluster` 模块（`cspark_cluster`），包含成员表、Worker 心跳代理和常驻查询服务，只依赖 runtime/plan；PG 编译回调由 CLI 注入。服务注册一个 Parquet 表，异步提交/状态/取消/结果下载和同步 `cluster-sql` 共用同一入口。两个查询线程、64 个排队项、1024 个保留查询，达到上限明确拒绝；同进程 request ID 幂等，SQL/分区参数冲突拒绝。

Worker 根目录保存稳定 ID，进程和注册代分别隔离。反向 inventory 核验真实身份、能力和资源；默认 500ms 心跳、5000ms 成员租约。drain 不接新任务但保留在途任务，意图跨节点重入保留。Coordinator 重启成员表和意图均不持久。

运行时调度接口改为可选 discover/reserve/release/valid/accept/finish_query hooks，默认静态入口继续保留。准入占用是实际活动与预留 key 的并集，多个查询原子共享；未知 submit/终止不乐观释放，query close 确认后回收。选择结果与成员租约核验同锁，Remote v5 token 防止重连后的旧 submit 混入。原 Task/Attempt、结果选择日志、重试、检查点、lineage 和静态恢复接口保留。

[标准架构](../design/README.md)记录职责与差距；[常驻集群](../guides/deployment/cluster.md)记录可复制使用步骤及线协议。原测试页面继续使用静态 Worker，本轮不迁移。

## 验证

新增 `cluster_registry` 验证两槽跨查询预留、幂等、drain、未知 close 保留、心跳清理、租约过期、旧结果选择拒绝、旧代 heartbeat/submit 拒绝、真实 Worker v5 任务及根目录身份持久性。新增 `cluster_service` 使用真实独立 Worker 进程，覆盖启动后加入、并发占用、SIGKILL 后重试、旧 Attempt 不选中、同 ID 重启、排空/恢复、运行取消、结果传输与覆盖拒绝、错误查询和正常退出；再启动生产 Coordinator，通过真实 PG 前端并发执行聚合与过滤，和 DuckDB 对照 NULL/多聚合/HAVING 结果，验证 Join 明确拒绝。

开发期修正测试脚本语法、绑定端口 0 解析和 CLI 字符串辅助函数重载选择；均为开发实现问题，没有依赖/bootstrap 故障。最终聚焦两项通过（11.47 秒），完成代码、文档与环境预检后进行一次完整回归，结果为 **29/29 通过，450.44 秒**（综合网络故障用例 176.22 秒），写入 [K01-validation.json](K01-validation.json)。源文件和二进制摘要绑定该最终验证制品；文档测试结果补录不改变二进制。

## 边界

无 Coordinator HA/自动重启接管、AQE、成本优化器、动态资源分配、公平队列保证、独立 Shuffle 服务或共享 DuckDB 实例迁移。服务挂载只支持一个 Parquet 表，SQL 仍为已交付单表 PG 子集；原 Catalog/表写入/人工恢复入口保留。成员、query 状态和提交幂等性仅限当前 Coordinator 进程；持久查询目录保留，不能据此声称自动恢复。仅本机 ARM64 回环 TCP 与真实进程故障验证，不等于物理多机、Linux 本轮验证、规模容量或性能验证。
