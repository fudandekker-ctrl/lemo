# E02：独立单机 Worker 与共享 DuckDB 实例

日期：2026-10-22。基线 `6243358`。用户确认独立单机 Worker 管理与执行：节点启动后持有 DuckDB，任务使用独立连接。本轮实现与验证记录作为一个完整本地提交交付，未 push。

## 实现与模块边界

新增 `cspark_worker`，实现与公共接口分别位于 `src/worker/`、`include/cspark/worker/`，仅依赖 Task/存储/执行器。原 `task_execution.cpp` 迁入该模块，保留公共 `execute_task` 一次性执行接口。`WorkerNode` 管理实例、任务连接与物理执行；网络、成员表、计划编译和 Catalog 不进入该模块。

执行器拆为 RAII `DuckDBInstance`（数据库、全局资源、初始化锁）与 `DuckDBExecutor`（独立连接、查询与取消）。NetworkServer 启动监听前创建一个 WorkerNode；每个任务通过同一实例建立连接，任务结束断开连接并保留实例。默认 4 线程/512000000 字节为共享实例预算，两个槽位不再均分；线程和字节数范围与实例配置一致，支持单线程 Worker。inventory 与本地 resources.txt 记录实际实例预算。

临时表/视图、profiling 和取消按连接隔离；输出与 HDFS bridge 仍按 Attempt 隔离。共享 spill 不放在任务目录，不随单个任务回收。httpfs 扩展和 S3 Secret 通过实例初始化锁串行初始化一次，初始化失败可重试，配置在实例生命周期内固定。

`serve` 和 `join-worker` 均支持正常信号退出：拒绝新任务、取消在途任务、等待线程退出，再释放实例。原 SIGKILL 故障、Attempt 去重、结果选择、表发布及不确定回执保留。原独立 Executor 默认配置不变。

[标准架构](../design/README.md)记录职责与当前差距；[单机 Worker](../guides/deployment/worker.md)记录启动、资源、调用链及退出语义。

## 聚焦验证与修复

新增 `worker_node` 验证同一数据库、连接独立临时视图、并发真实 Task 输出隔离、连接级取消、断开清理、OOM 后同实例复用、真实排序 spill 及实例退出清理。现有 `test_worker_resources.py` 纳入 CTest 并改为验证共享预算，覆盖非法配置、两个真实并发任务、取消一个而另一个继续、失败后复用，以及在忙碌时 SIGTERM 正常退出。

开发期修正测试 SQL 别名和 spill 场景内存预算。HDFS 兼容检查曾发现取消回归：元数据把 httpfs 扩展参数 `http_retries` 标为 GLOBAL，但同数据库的多连接实测显示 SET 只覆盖当前连接，其他连接仍为默认 3。将此设置错误缓存为实例初始化后，新 HDFS 任务未关闭 HTTP 重试，取消无法及时回收。现已恢复每个 HDFS 任务连接设置 0；S3 默认重试保留。定位时的 bridge listener 实验已撤回，不扩大传输实现修改。属于真实实现问题，没有 bootstrap 故障。

共享实例、资源和取消、HDFS、S3 表写入及常驻集群分别进行聚焦检查。首次完整回归暴露旧 S3 背压 fixture 依赖每任务冷缓存：共享实例命中缓存后绕过 HTTP gate，容量超时断言未被真正触发。该轮中止并保留日志 `runs/worker-pre-cold-ctest.log`；仅在测试中使用冷 Worker 后，S3 扫描聚焦通过（61.41 秒）。交付测试制品改变后，重新进行一次最终完整回归，**31/31 通过，439.24 秒**，其中综合网络故障用例 163.32 秒。结果及源码/制品摘要写入 [E02-validation.json](E02-validation.json)。

## 边界

固定两个槽位，不增加连接池、动态槽位、每任务最低资源保证或进程 RSS 硬限制；共享资源意味着任务之间存在竞争。SQL/优化器/AQE/Shuffle/Catalog 范围不扩展。实例级配置不支持按任务更换扩展或凭据，应重启 Worker。仅本机 macOS ARM64 真实进程与回环 TCP 验证，没有吞吐提升、峰值内存或物理多机容量结论。
