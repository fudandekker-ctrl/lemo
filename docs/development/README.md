# 开发进展

本页汇总实现概况与主要缺口，详细支持范围由[能力矩阵](capabilities.md)维护，目标与待讨论问题见[设计](../design/README.md)和[路线图](roadmap.md)。各条目的源码与具名证据只适用于对应范围，不以页面日期声明当前 HEAD 已重新验收。

## 当前实现与主要缺口

| 领域 | 当前实现 | 边界与源码入口 |
|---|---|---|
| 计算主链路 | PG analyze/rewrite Query → owned NativeQuery/SourceBinding → 固定 DuckDB Binder/Planner/Optimizer → PhysicalPlan → PhysicalRDD → Stage/Task → Worker 原生片段 | [PG 接管](../../src/frontend/pg/plan_adapter.c)、[编译组合](../../src/cli/sql_execution.cpp)。PG PlannedStmt 只作外部执行外壳 |
| adapter/master 职责 | adapter 保存词法作用域、字段身份、参数、显式兼容和消费阶段；master builder 构造 DuckDB QueryNode，绑定、去关联与普通关系优化由固定内核完成 | [owned adapter](../../src/frontend/pg_adapter.cpp)、[原生 builder](../../src/native_planning/query.cpp)。不是原来的手写关系降低器；不代表一般 LATERAL、递归或跨 Task Apply |
| SQL 与类型 | 公共 Schema 保留 19 个 TypeKind；普通 Join、聚合、窗口、集合、共享 CTE、VALUES 与整数生成器有明确构造路径 | [类型定义](../../include/cspark/common/schema.hpp)、[物理构造](../../src/native_planning/physical.cpp)。函数/类型/布局/求值域仍分别准入，具体限制只由[矩阵](capabilities.md)维护；版本由当前协议维护 |
| 关系优化与统计 | 使用固定 DuckDB 内核，来源已知行数传入 cardinality；物理规模保存独立的可选估计，不能用估计证明分布 | [内核规则映射](../../src/native_planning/optimizer.cpp)、[来源绑定](../../src/native_planning/query.cpp)、[物理规模](../../src/native_planning/physical.cpp)。旧手写 RBO/CBO、关系估计、DP Join 搜索和反馈模型不属于当前能力；未审计全部内核规则 |
| 初始物理优化 | 自动广播、已有受证明的单键及有序复合元组 Hash 沿用、已有 Hash/Broadcast Exchange 复用均已接入且可独立关闭；连续执行区域属于执行编译；必要准备与验证始终执行 | [独立选择](../../src/optimizer/broadcast.cpp)、[必要准备](../../src/master/planning/physical.cpp)、[复用安装](../../src/optimizer/exchange_reuse.cpp)、[Stage 组合](../../src/master/planning/physical_stages.cpp)。Hash 元组沿用及采样 Range 的静态补核基线为 2026-11-05 的 `4bada02f`；精确资格见[Hash 沿用合同](../reference/optimizer-framework.md#已有单键-hash-分区利用)；不代表通用表达式/子图等价或跨查询缓存 |
| 调度与 AQE | 共享调度与选中输出驱动依赖修复；Coordinator 使用当前有效物化对未启动的受控前沿执行 coalesce、动态广播与普通 Inner 热点拆分 | [Coordinator](../../src/master/query/coordinator.cpp)、[当前选择器](../../src/master/planning/dataset.cpp)。范围见[有界物理修订](../design/physical-plan.md#物化输入上的物理-join-修订)，保留输出 Exchange、逐规则开关及旧协议编号；不支持 master 重启接续或跨对象原子安装保证 |
| 内部值与结果边界 | 内部状态、HUGEINT/UHUGEINT 与受限 STRUCT 沿可无损的原生列布局交接，公开结果与内部计算角色分开校验 | [内部 I/O](../../src/native_planning/state.cpp)、[聚合参考](../reference/aggregation.md)。内部列式 I/O 的静态补核基线为 2026-11-04 的 `2a58026a`。不支持布局没有逐值信封回退；不据内部类型接入开放公共宽整数或嵌套列，AggregateState 不能作键 |
| 集群成员 | Registry、Worker 注册与成员/资源交接实现有界核验、租约、注册代次围栏与跨查询资源预留 | [Registry](../../src/master/cluster/registry.cpp)、[成员协议](../reference/protocols/cluster.md)。已有旧传输的模拟成员实测不能证明当前 gRPC 的同等容量、物理万机或长期稳定性 |
| master 规划资源 | 服务拥有一个长期 DuckDB 实例，分析/规划每请求独立 Connection；2026-11-03 的具名交付记录包含聚焦验证，不代表当前 HEAD 全 SQL 验收 | [共享规划实例](../design/physical-plan.md#master-共享规划实例)。内核优化器规则固定为服务配置，不同配置明确拒绝；普通失败隔离，实例级致命失效不自动重建；不代表长期容量或全 SQL 回归 |
| Worker 资源 | 仅 shared，单个长期 DuckDB 实例及独立任务连接；旧 fixed 多实例模式已退役 | [WorkerNode](../../src/worker/worker.cpp)。单实例内 Task 固定份额仍未实现；槽位、DuckDB 预算、外围 I/O 与进程 RSS 不是同一种限额 |
| 表与提交 | 新内表采用标准 Iceberg，由独立元信息服务管理原生快照与事务；PG 将完整选中输出及固定目标交接后确认持久回执。外部 Iceberg/Hudi 通过来源 provider 保留第三方权威，旧自有格式保留兼容 | [StatementPlan](../../include/cspark/plan/statement.hpp)、[入口组合](../../src/cli/cluster.cpp)、[表指南](../guides/tables/internal.md)。受限 PG INSERT SELECT 不等于多语句、跨表或外部格式通用写入；范围及恢复见[Iceberg 指南](../guides/tables/iceberg.md) |

配置与独立开关见[优化器参考](../reference/optimizer-framework.md)和[部署手册](../guides/deployment/cluster.md#优化开关使用手册)。HA、广泛 orphan 清理、单实例固定份额、流式 Exchange、一般能力路由等仍按各自设计问题讨论，不由状态页预定机制。

## 已知问题入口

本节仅链接问题正文，不复制分类、处理状态或源码结论；不是全仓问题清单或覆盖完成声明。归属与退出规则见[文档维护约定](../README.md#问题归属与生命周期)。

以下是活动待办导航，每项分类、状态、基线和下一步只在链接正文维护。顺序用于阅读，不构成修复排期；既有项更新证据，不作为新增缺陷重复计数。

| 问题 | 唯一正文 |
|---|---|
| 子查询约束的日期广播裁剪 | [Runtime Filter 待办](../design/distributed-execution.md#runtime-filter-subquery-partition-pruning) |
| 共享周聚合的日期分区裁剪 | [Runtime Filter 待办](../design/distributed-execution.md#runtime-filter-shared-aggregate-partition-pruning) |
| 受管分区裁剪的性能与恢复验证 | [Runtime Filter 验证待办](../design/distributed-execution.md#runtime-filter-partition-pruning-validation) |
| PG 语义前端迁移评估 | [前端架构待办](../design/frontend.md#pg-semantic-frontend-migration) |
| 真实派发吞吐与千 Worker 提交超时 | [master 调度](../design/master.md#dispatch-scale-rpc-timeouts) |
| 慢目录描述和同表等待对 RPC 容量的影响 | [元信息服务](../design/metadata.md#metadata-description-lock-blocking) |
| 受管内表 V1 的恢复、长期验证及扩展待办 | [内表后续项](../design/metadata.md#managed-iceberg-v1-followups) |
| 规划取消与来源获取退出 | [master](../design/master.md#planning-cancellation-cooperation) |
| local/cluster 来源准入策略的剩余范围 | [master 结果存储](../design/master.md#result-storage-modes) |
| 共享输入读取执行器的剩余成本与生产验证 | [Shuffle 输入准备](../design/distributed-execution.md#shuffle-prefetch-thread-creation) |
| Writer 与外围资源额度 | [Worker](../design/worker.md#writer-output-budget) |
| 槽位均衡与计算成本差异 | [master 调度](../design/master.md#placement-bias) |
| 调度等待诊断与本地额度 | [master 调度](../design/master.md#scheduling-wait-diagnostics) |
| 查询调度公平性 | [master 调度](../design/master.md#query-scheduling-fairness) |
| 多查询候选重建成本 | [master 调度](../design/master.md#offer-candidate-rebuild) |
| Shuffle 写出耗时细分与性能优化 | [Shuffle 后续专项](../design/distributed-execution.md#shuffle-write-cost-breakdown) |
| Q4规划容量未复核 | [Shuffle](../design/distributed-execution.md#shuffle-q4-plan-capacity) |
| Shuffle 读许可公平性 | [Shuffle](../design/distributed-execution.md#shuffle-read-fairness) |
| 混精度 DECIMAL Join 的精确范围证明 | [物理规划](../design/physical-plan.md#mixed-decimal-join-range-proof) |
| 大 OFFSET 候选规模 | [物理规划](../design/physical-plan.md#topn-offset-amplification) |

远端结果发布前的串行租约 RPC 属于过渡实现，用户已明确[暂不修复](../design/master.md#remote-result-prepublication-rpcs)，不列入自动选题；目标方向见[结果存储模式](../design/master.md#result-storage-modes)。

其他未逐项复核的问题仍见 [master 分配路径](../design/master.md#分配路径问题与验证边界)、[Worker 执行路径](../design/worker.md#执行路径问题与待验证项)和 [Shuffle 问题](../design/distributed-execution.md#shuffle-代码问题与待验证项)；此表不代表全仓库存。

## 验证边界

主体调用链静态核对基线为 2026-11-02 的 `84bfeb06`，范围包括生产入口、原生查询构造、物理准备与展开、当前 AQE 选择器、类型/函数门禁和 Worker 实例组织。未全面重审 DuckDB 内核优化/执行、所有表达式组合、表格式、全部调度故障与多平台行为；准备/构建入口另于 2026-11-04 的 `2a58026a` 静态补核；上述静态核对未运行对应制品的功能、性能、容量或引擎回归。

[能力矩阵的固定制品证据](capabilities.md#物理计划的既有验证证据)只说明其具名制品与环境，不能外推当前 HEAD。测试源码存在也不是运行通过证明。文档静态检查验证内容规则与本地链接，不证明源码语义一致。

需要验证当前制品时，按[测试规则](../testing/README.md)选择受影响行为和环境；性能、HA、物理多机与容量须独立测量。本页不累积实验轮次或通过数字，也不把旧链测试当作当前 NativeQuery 能力证明。
