# 当前目标：修复 Union 流式少行

更新日期：2026-10-24。本轮基线 main `108f851`。状态入口见[开发进展](README.md)，具体源码映射和实施分解见[框架收敛计划](distributed-compute-plan.md)，目标契约以[总体设计第 9 节](../design/README.md#91-分布式计算模型已确认决策)为准。

采用一套模型：Dataset 表达表式数据及转换，RDD 表达分区集合、计算和依赖；RDD 图按 Shuffle 依赖生成 Stage，再展开 Task/Attempt。收敛当前两种图表示，不保留平行计算路径。算子、类型及其他服务按需扩展，AQE 后置，流水化 P2—P5 不再作为默认主线。

本次已实现 Dataset/RDD 两层定义、单一图编译、依赖驱动 Stage、Task 内中间验收，以及不等形状任务片段的保存/恢复。本轮验收完成：首轮全仓 63/68，最终影响范围 25/25，独立服务 2/2；实际结果、早期失败及限制见[本轮交付](../work-items/dataset-rdd-framework.md)。

现有实现的验收及 main 快进证据仍见[历史验证](../work-items/distributed-batch-validation.md)。该次快进集成未重建；本轮已经重建原目录 build，当前范围证据与历史记录分开保存。

本轮已完成：隔离历史 SQL 专用字段和 Worker 兼容计算，使正常 Stage/Task 使用片段与端口契约。已有表写发布、Attempt 选择、重试及取消保持原语义；不扩展算子、类型或 AQE。主构建完整回归 68/68、独立服务 2/2；随本提交交付。实现与本轮验收见[执行契约交付](../work-items/task-computation-contract.md)。

本轮已完成：声明中间/查询/表输出用途；正常表写字段映射走类型化片段，保留末端分区任务；计算输出交接与表事务提交分开。参考 Spark v4.0.1，按现有提交和恢复机制接入。首轮全仓 67/68，Hudi 修复后 1/1，独立服务 2/2；已本地提交。详见[本轮记录](../work-items/output-completion-contract.md)。

当前授权切片：补齐固定 DAG 的分支、共享 Exchange、汇合与原图恢复。相同分布要求复用生产身份，消费者保留独立读取次数；含原生 Union 的结果已通过本次查询的连接内顺序设置修复流式少行，撤销完整物化规避；见[流式修复](../work-items/union-streaming-fix.md)。最终主回归 68/68、独立服务 2/2，已本地提交。实现、验证与资源限制见[固定 DAG 交付](../work-items/fixed-dag-closure.md)。

流式修复验收完成：主全仓 67/68（独立 Hudi oracle HTTP 400），原代码单项复验 1/1，独立服务 2/2；保留首次失败，随本次提交交付。
