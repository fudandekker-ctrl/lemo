# E03：Worker 薄管理层补齐

日期：2026-10-22。基线 `95161ee`。沿用标准架构及已确认的共享 DuckDB 实例模型，完善资源配置、错误保留和任务生命周期；不增加计算调度器、连接池或每任务资源分配。

## 实现

- `ExecutorResources` 增加可选 `max_temp_bytes`，直接配置 DuckDB 的 `max_temp_directory_size`。Worker 环境变量 `CSPARK_WORKER_MAX_TEMP_BYTES` 接受 `0..INT64_MAX` 十进制字节，0 禁止磁盘 spill，未设置保留 DuckDB 默认值。既有两字段初始化和独立 Executor 默认预算保持兼容。
- `DuckDBQueryError` 携带查询阶段、可选 DuckDB 错误类型，保留原始诊断及 `runtime_error` 兼容性。prepare/pending 没有类型时留空；不通过字符串猜测。当前 RPC 不扩展错误协议。
- Worker 创建任务连接后，先在状态锁内登记连接，再运行第一条配置检查语句，取消可及时路由。执行适配补充跨语句停止检查，并在清单与目录发布前检查永久停止；WorkerServer 仍是成功/取消状态的唯一裁定者。
- 失败清理器只管理本次创建的输出临时目录，先释放内部语句和结果、桥接资源与自有连接，再清理不完整文件。不会删除先前存在的目录、成功结果、共享 spill 或表发布恢复数据。

代码涉及 `executor` 与 `worker`；网络协议、master、事务提交及计划设计不变。使用说明见 [worker.md](../guides/deployment/worker.md)，职责原则仍维护于[标准设计](../design/README.md)。

## 验证

扩展现有 executor、worker_node、worker_resources 用例：检查 prepare 错误阶段与 fetch 转换错误类型、非法 spill 配置、实际 spill 禁用后的排序失败与实例继续可用、失败/已停止任务的临时目录清理及已有目录保护。保留现有并发连接、真实排序 spill、取消与 OOM 恢复检查。完整结果记录于 [E03-validation.json](E03-validation.json)。

开发聚焦测试发现真实实现问题：v1.4.3 open-time config 设置 spill 上限为 0 时，`current_setting` 返回 0，但实际排序仍成功写盘。对照该版本源码与直接 C API `SET` 实验，将显式上限补为实例创建后的启动连接 SET，修复后排序按预期失败且实例继续可用。首次聚焦 3/4 通过；修复后 Worker 两项聚焦 2/2 通过（2.40 秒）。没有 bootstrap 或依赖安装故障。

最终 Debug 构建无警告，一次完整 CTest **32/32 通过，458.78 秒，无失败或跳过**，覆盖 HDFS 取消、S3 表发布/恢复、Iceberg 扫描和综合网络故障。日志为 `runs/worker-e03-final-ctest.log`，JUnit 为 `runs/worker-e03-final.xml`；回归结束后复核代码、测试及执行文件 SHA-256 与启动回归前一致。未重复 quick、完整回归或追加 delivery 回归。

## 边界

DuckDB 版本保持 v1.4.3，流式 pending API 迁移留待专门验证大结果和取消语义。spill 上限不覆盖整个 Worker 工作目录，内存预算不等于进程 RSS 限制；不承诺 fatal/internal 故障自动恢复。验证范围为本机 macOS ARM64、真实进程与回环 TCP，以及本地对象存储/HDFS fixture；没有物理多机或性能容量结论。本轮变更按用户确认提交到本地，未 push。
