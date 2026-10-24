# 当前目标：Dataset/RDD 与固定图计算框架收敛

更新日期：2026-10-24。源码核对基线 main `8d4ab25`。状态入口见[开发进展](README.md)，具体源码映射和实施分解见[框架收敛计划](distributed-compute-plan.md)，目标契约以[总体设计第 9 节](../design/README.md#91-分布式计算模型已确认决策)为准。

采用一套模型：Dataset 表达表式数据及转换，RDD 表达分区集合、计算和依赖；RDD 图按 Shuffle 依赖生成 Stage，再展开 Task/Attempt。收敛当前两种图表示，不保留平行计算路径。算子、类型及其他服务按需扩展，AQE 后置，流水化 P2—P5 不再作为默认主线。

本次已实现 Dataset/RDD 两层定义、单一图编译、依赖驱动 Stage、Task 内中间验收，以及不等形状任务片段的保存/恢复。本轮验收完成：首轮全仓 63/68，最终影响范围 25/25，独立服务 2/2；实际结果、早期失败及限制见[本轮交付](../work-items/dataset-rdd-framework.md)。

现有实现的验收及 main 快进证据仍见[历史验证](../work-items/distributed-batch-validation.md)。该次快进集成未重建；本轮已经重建原目录 build，当前范围证据与历史记录分开保存。
