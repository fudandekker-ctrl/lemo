# 分布式计算框架收敛切片记录

本页保留计算框架收敛切片的基线分析与工作分解，不维护当前排期；研发阶段见[路线图](../development/roadmap.md)，实际进度见[开发进展](../development/README.md)。

更新日期：2026-10-24。源码核对基线 main `8d4ab25`。本文记录实现差距与工作分解，目标定义以[总体设计第 9 节](../design/distributed-execution.md#91-分布式计算模型已确认决策)为唯一权威。本次已进入代码实施：两层定义、单一图规划、依赖驱动 Stage、任务内验收与保存格式已实现，构建及聚焦验证见[交付记录](dataset-rdd-framework.md)。下表是改造前源码的职责映射，不是当前仍保留两种模型的声明。

## 1. 当前结论

现有计算框架已具备依赖图、端口、Stage/Task、共享调度、输出选择、失败重算和恢复。改造前没有独立 RDD 定义，Dataset 混有表式数据与分区计算职责；现已分离。收敛为 Dataset → RDD → Stage/Task 的单一链路，算子、类型、前端、Catalog 与存储仅按接入需要调整；AQE、缓存、流水化、性能优化不作为本轮主线。

## 2. 源码职责映射

| 当前源码 | 当前职责及混合点 | 收敛去向 |
|---|---|---|
| `plan/logical.hpp`、`plan/bound_plan.hpp` | 上层已绑定来源、Schema 与转换语义；入口形状受限 | 作为现有上层接入，转换到统一 Dataset 数据图，不在本轮扩展 SQL 或算子 |
| `plan/dataset.hpp::PartitionedDataset` | Schema 与来源、执行分区、旧 operation/local_sql 等字段共处 | 数据身份/Schema/来源归 Dataset；执行分区/固定 Split 归 RDD；移除双形态核心表示 |
| `DatasetOperator` | 局部可执行计划、输入依赖、数据输出端口混合 | 数据转换端口归 Dataset 图；可执行片段及分区依赖归 RDD 图；保留两层关联 |
| `DatasetDependency`、`ParentPartitionMapping` | 依赖父 Dataset，parents 在不同模式指父分区或桶 | 改为父 RDD 依赖，显式区分分区映射与交换读取，不与实际块位置混用 |
| `DatasetExchange` | 分布转换、键与桶布局 | RDD 规划的显式 Exchange/依赖契约，独立于具体算子实现 |
| `master/planning/graph_builder.hpp` | 在 source() 立即做文件分组和范围拆分，在 apply() 固定执行分区 | 拆开 Dataset 构造与 Dataset→RDD 规划；来源拆分只在后者生成 |
| `master/planning/{bound_plan,logical,bound_aggregation}.cpp` | 数据语义转换直接生成分区图，聚合可展开局部/合并节点 | 接入单一规划链路，保存数据转换到分区计算的映射，不要求一对一 |
| `master/planning/compute_graph.cpp` | 构造 Stage，直接检查 Aggregate/InnerJoin/多输出/验收要求切边界 | 从 RDD 依赖划分 Stage；节点内语义验收回归执行适配 |
| `master/planning/dataset.cpp` | AQE、来源分组、旧图编译同时存在；compile_dataset_graph 按 v1/v2 分支 | 基础规划与 AQE 职责分开；迁移现有调用后删除旧图编译路径，不新增长期兼容模型 |
| `plan/plan.hpp`、`protocol/task.hpp` | 固定 Stage/Task 与类型化局部计划已有，仍混专用任务字段 | 通用执行定义承接 RDD 片段、端口和输出契约；迁移专用字段消费者后统一 |
| `master/{query,scheduling,recovery}` | 定义、运行轮次、Attempt、输出与检查点已有分工 | 复用身份、调度和输出权威，调整计划交接；不重建第二套调度或恢复 |

改造前的 v1/v2 图不是同一主路径上的 Dataset/RDD 两层：`compile_dataset_graph` 在两种编译器中择一。正常 bound/logical 入口走 v2；v1 仍被 `source_dataset`/`dependent_dataset` 及 dataset 测试调用。迁移这些消费者后统一编译路径，不能将两种版本分别改名就宣称分层完成。

## 3. 收敛顺序与验收

以下是同一目标的实施分解；本轮实现及实际测试结果统一见交付记录，不扩展算子/类型。

| 步骤 | 交付内容 | 必须证明 |
|---|---|---|
| Dataset/RDD 定义 | 明确两层身份、端口、来源、分区与 lineage；建立规划映射 | 数据图不含执行分区和运行状态；RDD 的记录描述由上层派生，不是第二份 Catalog |
| 单一规划链路 | 现有 bound/logical 与手工图调用接入 Dataset→RDD→Stage；迁移 v1 消费者 | 同一输入只有一条核心编译路径；既有纯计算多输入/输出和分支关系保持 |
| Stage 按依赖划分 | 窄依赖连续计算、Shuffle 边界与结果 Stage；明确 Broadcast 准备关系 | 新增或替换局部计算不要求 StagePlanner 识别其算子名；多输入/阻塞/多输出本身不切 Stage |
| 执行语义交接 | 把原依赖物化的语义验收放入 Stage 内，统一 Task 输入输出 | 精度、NULL、必须暴露的错误、取消、完整发布不因融合丢失；未能等价承接前不删除旧保护 |
| 固定图运行闭环 | 接既有调度、输出跟踪、恢复和查询终态 | 分支推进、缺失分区补算、旧 Attempt 隔离、取消、恢复均沿同一固定图；无旁路工作定义 |

先完成代码/文档/环境预检，迭代只跑影响范围聚焦检查。最终公共模型与跨模块契约变化影响广泛，按[测试规则](../testing/README.md)对最终制品做一次完整范围回归；注册预览与静态检查不算引擎验收。旧回环证据不外推 Linux、物理多机或容量。

## 4. 本轮保留与后置

保留固定来源、类型化局部计划、DuckDB 计算、共享资源账本、Stage 轮次、Attempt、完整输出选择和取消/发布围栏。算子和类型作为扩展内容，不以增加 Join/GroupBy 形状验收框架。

AQE 本轮后置，现有代码未删除、未停用、未扩展；后续适配不能绕过原计划版本和选择证明。流水化 P2—P5 保留为局部历史计划，不是当前默认优先级。完整历史移植和交付证据从[交付索引](README.md)追溯，不沿用旧 S03—S07 排期。
