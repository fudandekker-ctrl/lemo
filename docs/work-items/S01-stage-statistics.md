# S01：有效选中结果的阶段统计

历史任务卡：本切片已完成，范围与验证见[交付记录](S01-result.md)。以下保留原始实施约定供复现，不作为新任务启动指令；目标架构以[标准设计](../design/README.md)为准。

## 目标与所有权

从 handoff-v1 启动。允许新增 include/cspark/stage_statistics.hpp、src/stage_statistics.cpp、tests/stage_statistics_test.cpp；允许修改 src/network_coordinator.cpp、tests/network_test.cpp、根 CMakeLists.txt；交付记录为 docs/work-items/S01-result.md。

不修改 plan.hpp、task.hpp、network.hpp、检查点编码、Worker 或 SQL 语义。不改变 Join/分区策略，不实现 AQE 重规划。只对已选中输出进行观测。

## 本切片交接约束

输入复用现有 ExecutionPlan 与 ResultManifest，不新增远端协议。统计模块为纯数据验证/汇总功能，不依赖网络客户端或 DuckDBExecutor；具体类/函数名可自行选择。

最少保留 query ID、stage ID、选中 TaskIdentity 集合及每个输出分区的 rows/stored_bytes。由于基线没有动态计划版本，用已保存 execution.plan 内容的摘要绑定固定计划，不虚构新版本协议。

同一任务只接受一个有效 Attempt；调用方提供选中集合，模块拒绝同任务不同 Attempt 混入、错 query/stage、缺任务、重复输出和计数溢出。不同 producer 的同一分区号需要汇总，不能误判为重复；显式零行分区与缺失分区不同。

Coordinator 在全部有效输出完成后生成诊断，复用已有选中/失效判断。重算后由新的选中集合重新生成；恢复从验证过的输出重建，诊断不成为恢复权威。失败或取消不得留下看似完整有效的统计。实现可以原子替换诊断或保留有状态的历史，必须明确有效性。

扫描、聚合、Join 均覆盖；写表路径若未覆盖则显式标 unsupported，不输出伪统计。存储字节不代表内存/网络传输成本。

## 验收与测试

纯模块测试：空分区、多个 producer 同分区、错误身份、重复/混合 Attempt、缺输出、溢出、相同集合重复汇总不累加。网络：正常执行、既有重试/丢失重算、Coordinator 恢复后的统计与最终选中 manifest 对应；查询结果和原策略保持不变。

聚焦 frontend/统计测试/network_cluster/coordinator_checkpoint 中实际受影响项；最终按任务范围回归一次，不重复 quick。新增独立 CTest 名称由本任务在根 CMake 注册，不删除已有测试。测试环境按 baseline.md，不因未注册集成测试而宣称完整通过。

## 交付

代码、统计格式示例、诊断有效性说明和 S01-result.md。记录复现命令、基线 SHA、测试、恢复覆盖及未覆盖写路径。后续 AQE 必须先确认新的公共统计/计划版本契约，不能直接将本次诊断文件当调度协议。提交但不 push。
