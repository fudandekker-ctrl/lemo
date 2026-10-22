# E01：DuckDB 资源配置与 Worker 预算切片

历史任务卡：本切片已完成，范围与验证见[交付记录](E01-result.md)。以下保留原始实施约定供复现，不作为新任务启动指令；目标架构以[标准设计](../design/README.md)为准。

## 目标与所有权

从 handoff-v1 启动。允许修改 include/cspark/executor.hpp、src/executor.cpp、src/network.cpp、tests/executor_test.cpp；允许新增 scripts/test_worker_resources.py、docs/work-items/E01-result.md。不改根 CMake、network.hpp、task.hpp、Coordinator、task_execution.cpp 或 tests/network_test.cpp。

基线每个 executor 固定 threads=2、memory_limit=256MB，Worker 固定两个槽位。目标让配置显式、可校验，并在固定槽位下约束配置预算总和，不实现通用资源调度或 OS 级隔离。

## 本切片兼容约束

保留 DuckDBExecutor(temp_directory) 现有调用和默认行为；可增加带配置的重载/选项，具体字段由负责方决定。支持线程数、内存字节预算与原有私有 spill 目录，拒绝零值、无效输入及溢出，保留取消/RAII 行为。

Worker 可通过进程本地配置（建议使用 CSPARK_WORKER_ 前缀环境变量）接受任务用 DuckDB 总内存/线程预算，除以两个固定槽位得到各实例上限；不足以支持每槽合法值时启动拒绝。默认配置对应原有两实例设置。无 RPC/Task 协议变更，无动态槽位或 per-query 公平性。

仅约束 Worker 任务用 DuckDB 实例的配置预算总和；网络缓冲、其他内存及 DuckDB 不受 memory_limit 覆盖的分配另列限制，不能宣称进程 RSS 硬上限。也不能把 threads 配额当全进程线程上限。

能力检查本轮限于本地配置合法性和引擎设置核验；跨节点类型/UDF 能力协商不在范围。构造接口的兼容保证是 S01 可独立合并的前提。

## 验收与测试

扩展已有 executor_test：默认调用兼容、显式设置可查询、非法/过大配置拒绝、取消后资源可释放、两个实例设置独立。新脚本启动自有 Worker，检查非法进程配置拒绝，以及有效配置下查询/取消后可以继续执行任务；只终止自己创建的进程。

内存不足的查询必须失败且不发布成功结果；低内存触发 spill 可作为额外验证，但不能以未实际触发的 spill 推断回收通过。保留原有取消行为。以 executor 与新脚本为聚焦验证，最终加 network_cluster 验证 Worker 接线；不重复整套无关存储回归。

不注册新 CMake target，新脚本参数与运行命令写入 E01-result.md。若现有测试无法观察 Worker 真实配置，需要在本任务拥有的 network.cpp 提供本地诊断，不能扩展公共 RPC 协议。

## 交付

兼容代码、参数/单位/默认值及限制说明、自动化用例和 E01-result.md。记录实际验证的配置、并发场景、故障结果及未覆盖项。提交但不 push。
