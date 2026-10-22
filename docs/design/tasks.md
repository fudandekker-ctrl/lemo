# 可独立领取的任务卡

本文件保留设计任务。已开放的首批实现切片见 [work-items 入口](../work-items/README.md)，以其范围与基线为准；S01 是下方 I01 的首个观测切片。

所有任务先读本目录入口、总架构、契约草案及仓库 AGENTS.md。D01–D05 可并行开展设计；本文件的 D 类卡片仅授权设计；work-items 中已开放的实现卡片另按其明确范围执行。各任务必须引用本地源码，外部实现结论注明版本和来源。发现接口冲突先登记，不能替其他任务做决定。

以[已确认架构原则](decisions.md)为准。下列任务中的字段、状态机和方案比较属于后续负责方细化事项，不是本轮必须全部完成的设计清单。每个切片只需交代适用的边界、接口、失败行为和验收；跨模块契约在依赖前确认，内部实现由负责方决定。未决问题不能伪装成已确认决定。

## B00：建立可交接基线

- 状态：由集成人准备并验证，最新结果见 [B00 交接记录](../work-items/baseline.md)。
- 工作：核对源码与最近验证制品的差异、补齐环境说明、审查 .gitignore 和待入库清单，建立初始提交并记录 SHA。基线以实际提交及验证记录为准，不能虚构历史或稳定标签。
- 特别盘点：此前 Q1 算术扩展修改已纳入新基线，并在 B00 全新构建/19 项回归中通过；这不代表完整 Q1 已实现，Q6 历史制品记录仍保留其原有范围。
- 验收：新 checkout 可以按说明配置；测试列出已注册/未注册及环境原因。生成数据、依赖、构建产物和凭据不入库。未验证源码可以作为明确标识的开发快照，不能作为稳定实现验收。

## D01：PG 前端与全局规划

- 状态：已有[前端初稿](frontend-design.md)与[计划边界草案](plan-boundary.md)，待讨论/评审；D01-P1 的最小实现切片以 work-items/P01 为准；其余设计/三表成本实验未开放，不表示 D01 全部验收。
- 负责产物：完善 `docs/design/frontend-design.md`；只读 sql.hpp、logical.hpp、schema.hpp、expression.hpp 及相应 src/，参考 docs/frontend.md、tpch-capability.md。共享 plan-boundary.md 的修改由集成人协调。
- 目标：回答 PG compiler/planner 复用到哪层、如何对接 Catalog/类型/函数，如何产生可组合逻辑计划与分布式物理计划。
- 对比：PG planner 适配与现有自有绑定/规划的继续演进；不能默认 parser 就是完整 PG 前端。
- 验收：用扫描过滤、聚合和三表 Join 展示各层输入输出；给出远程扫描/Exchange 成本接入、SQL 语义兼容范围、不可复用部分及迁移路径。
- 边界/依赖：读取 D02/D05 契约草案，未定字段用明确假设；不改调度器、不自行确定插件 ABI。后续实现必须等待接口评审。

## D02：分布式计划、统计与 AQE

- 负责产物：新增 `docs/design/distributed-design.md`；只读 plan.hpp、task.hpp、network.hpp、coordinator_checkpoint.hpp 及 plan_codec.cpp、network_coordinator.cpp，参考 optimizer-architecture.md。
- 目标：明确计划图、Exchange 属性、统计身份、版本切换与恢复。
- 首个实现切片：I01 只聚合有效选中结果统计，不改变 Join 或分区策略。
- 验收：给出任务失败/重试、上游失效、空分区、取消、切换前后崩溃与旧响应的状态转移；定义消费者分区分组及 Join 两侧相容性。广播决策包含实际数据和内存预算边界。
- 边界/依赖：不接管 SQL 绑定或表提交；局部能力来自 D03，快照来自 D04。生产接口待统一集成。

## D03：DuckDB 执行适配与资源

- 负责产物：新增 `docs/design/execution-design.md`；只读 executor.hpp、task.hpp、src/executor.cpp、task_execution.cpp、network.cpp，参考 docs/task-protocol.md、network.md。
- 目标：定义输入输出 Schema、局部片段、引擎能力、取消、线程/内存/spill 及生命周期契约。
- 验收：两个并发任务的节点总预算、资源不足、溢出、取消与 spill 回收流程；给出能力不匹配时的拒绝时机、现有 SQL 片段迁移和测试方案。
- 边界/依赖：使用 D02 分区约定、D05 类型函数语义；不独立改变全局连接策略，不把单 DuckDB 实例限制当作整个 Worker 资源保证。

## D04：Catalog、存储与事务

- 负责产物：新增 `docs/design/data-design.md`；只读 catalog.hpp、catalog_service.hpp、scan.hpp、append.hpp、iceberg_write.hpp、s3_write.hpp 及对应实现，参考 docs/catalog.md、scan-planning.md、iceberg-writing.md、s3.md、hdfs.md。
- 目标：划分 FileIO/TableFormat/Catalog/提交协调责任；定义能力、固定快照、统计版本、提交与回收契约。
- 验收：读旧快照、并发提交冲突、响应丢失、上传成功但提交失败、未确认提交和对象回收各有状态机；区分表级事务与未来跨表事务，列出格式不支持项。
- 边界/依赖：身份授权由 D05 定义并在访问点执行，执行输出由 D02/D03 提供；不将存储认证实现扩散进优化器。

## D05：扩展、类型、UDF 与安全

- 负责产物：新增 `docs/design/extensions-design.md`；只读 schema.hpp、expression.hpp、scan.hpp、catalog_service.hpp、network.hpp 及对应实现。
- 目标：定义插件分类、注册/发现/能力协商、版本标识和生命周期；区分关系算子、类型/函数服务、存储/表格式适配及安全策略。
- 验收：展示一个自定义函数、一种扩展类型、一个存储适配和一次权限拒绝的完整路径；覆盖 Hash/排序/NULL 一致性、缺失插件、版本不匹配、凭据过期、非确定性函数重试。
- 边界：先比较静态注册与动态加载，不直接引入任意动态库/UDF 执行。安全实现可替换，但认证授权检查点不可绕过。框架负责一致性与执行约束。

## I01：阶段统计实现（待开放）

前置：B00 完成，D02 的统计契约已确认；若不更改任务格式，应明确复用现有 ResultManifest。领取前集成人填写基线 SHA、允许修改文件、最终字段和错误规则。

预期范围：独立统计模块及 Coordinator 选中结果接线、诊断、聚焦测试。排除 AQE 改写、分区数调整、PG planner、事务和 SQL 功能扩展。验收按 optimizer-architecture.md 的第一步执行。未填写前置条件前不能按此卡直接修改生产代码。

## 集成责任

设计分支不得并发修改 AGENTS.md、CMakeLists.txt、共享头文件、src/main.cpp 和本目录入口/契约/任务表。这些由集成人在评审后串行整合。多个实现任务必须修改同一文件时，拆出先行公共接口提交或安排顺序，不以“不同分支”为无冲突保证。
