# M01：master 基础执行控制闭环

范围来自本轮用户确认的目标：多查询共享集群，职责清晰，资源/取消/故障行为可验证。沿用现有实现；总体职责仍以 `docs/design/README.md` 为准。本页是实现与验收记录，不另定架构。

## 实现与验收对应

| 要求 | 当前代码 | 验收证据 |
|---|---|---|
| 注册、重启、失联、Drain、旧实例围栏 | `master/cluster/registry.cpp`；沿用已有注册与心跳链路 | `cluster_registry` 检查过期注册、稳定 ID 与新实例；`cluster_service` 真实进程 SIGKILL、重启、Drain/Resume |
| 共享账本，不重复扣减，不按超时推定退出 | 原子 reserve、活动与预留并集、确认 close/心跳核对；新增长期过期预留清理和权威容量检查 | `cluster_registry` 检查幂等、活动与预留去重、虚增容量拒绝、过期围栏与 close 收敛；`network_cluster` 检查未知响应、迟到输出与真实失联 |
| 统一就绪队列、基本 FIFO、可用容量不空等 | `FifoTaskQueue`；Query 接纳时赋顺序；`NetworkTaskScheduler` 整批发布就绪任务再竞争 | `master_control` 检查 FIFO、重试顺序、成员新加入时的优先级、不可用前序绕过；`cluster_service` 检查全局 dispatch 日志中 8 个先接纳任务先于后续 2 个任务，以及编译门控期间后续查询完成 |
| Query/Stage/Task/Attempt 分层 | 查询服务与协调器；`StageExecutionState`；独立 `NetworkTaskScheduler` | `master_control` 拒绝未满足依赖、非法任务子集、重复执行、迟到完成；`scheduler_retry`、`network_cluster` 与 `bound_aggregation_network` 覆盖任务重试、嵌套上游重算、输出袋语义；后者新增共享 FIFO 下丢失首桶、四个消费者竞争两槽的真实重算，先排空在途任务再修复，防止同查询 FIFO 与预留等待环 |
| Stage 轮次与恢复 | `stage-rounds/` 消费轮次；Attempt 单调编号仍按原检查点恢复 | `master_control` 检查同目录重建后轮次递增、旧完成事件拒绝；`network_cluster` 验证真实中断及输出恢复。轮次日志本身不授权复用结果 |
| 取消与资源清理 | 同步撤销 FIFO 排队项；原提交取消围栏、Worker cancel/close；终态显式 release | `cluster_service` 检查排队/运行取消、后续查询继续运行、结果释放与重复 release、不删除原始数据；`network_cluster` 检查在途和最终计算取消 |
| 状态可解释 | `cluster-diagnostics`；`scheduling.log`、`stages.log`、`events.log`；原有时间/统计诊断 | 集成测试读取实际授予序列、物化统计和 Stage 完成事件；验证 JSON 保存受控 fixture 的 ready-to-reserve 纳秒序列 |

## 验证命令

开发期间只运行受影响的 `master_control`、`cluster_registry`、`cluster_service` 聚焦检查。最终代码、文档及环境检查完成后运行一次：

```sh
cmake --build build -j 4
python3 scripts/check_module_boundaries.py
ctest --test-dir build --output-on-failure -j 2
```

最终结果及证据路径记录在 `M01-validation.json`。完整回归通过后，目录归属审查补充了一条新请求路径冲突拒绝检查，防止请求 ID 与服务 `rpc` 目录重名；仅对这个新增边界追加受影响的 master 聚焦验收，不重复无关回归。预最终版本以 `-j 4` 运行时 HDFS bridge 在 30 秒上限超时，其余 32 项通过；单独复核 HDFS 19.09 秒通过。之后补齐共享 FIFO 的依赖修复等待环处理，并以 `-j 2` 对最终代码完整回归，不上调既有超时。聚焦检查中曾修正测试替身以 query+stage+task+attempt 为完整身份；没有把测试失败归为 bootstrap 问题。

## 边界

- 原型仍固定两个查询执行线程、64 个待编译项、1024 个保留查询；排队上限不等于资源池或 Task 数。终态显式 release 释放内存与查询生成数据，保留小型请求 ID 标记；并非无限容量或无人值守长期压测结论。
- Stage 轮次是 master 本地执行身份，Worker Task/Attempt 线协议不变；恢复继续依赖原计划、读取上下文、检查点及输出校验。未验证掉电持久性或多 master。
- FIFO 是非抢占式的就绪任务顺序，不承诺公平份额。无适合节点的前序工作可被绕过。未引入 AQE、推测执行、自动扩缩容或 HA。
- 验证为本机真实多进程及回环 TCP。没有物理多主机或大规模容量验证。
- 受控等待基线包含测试 Drain 等待及人为较长计算，用于建立可复查的观测口径，不作为生产吞吐或调度延迟承诺。
