# 开发进展

核对日期：2026-10-29；既有SQL/规划条目源码核对基线：`e326dd4`；集群成员增量以对应协议和工作项为准。本页维护已实现状态、主要缺口与验证证据入口；能力细节见[能力矩阵](capabilities.md)，后续依赖见[路线图](roadmap.md)。核对方式为源码与现有交付记录对照，不表示该基线重新通过完整运行验收。

## 当前实现与主要缺口

| 领域 | 当前状态 | 边界与依据 |
|---|---|---|
| 计算主链路 | PG→adapter→owned 关系语义→C++ master→Dataset/RDD/Stage/Task→Worker/DuckDB | [总体设计](../design/README.md)；不代表完整 Spark 迁移 |
| adapter/master 职责 | adapter 导出绑定语义；master 在可选优化之前完成子查询、聚合、窗口、去重、切片与 ProjectSet 的必须降低；旧 adapter 通用改写链已删除 | [BoundPlan 契约](../reference/protocols/bound-plan.md)、[迁移与 main 集成证据](../work-items/adapter-semantic-migration.md)；受控支持范围不等于一般运行时 Apply |
| SQL 与类型 | 公共类型 19 种；BoundPlan 图格式最高 v7，LocalPlan 最高 v70；有界子查询、共享 CTE、常量/空关系、窗口与白名单函数可用 | [能力矩阵](capabilities.md)；未开放类型、一般原生/Python UDF 与未证明的求值需求组合仍有缺口 |
| RBO/CBO | 有界关系规则、来源统计、Project/Filter/Join/Aggregate 估计、可选 Join 顺序搜索和 Hash/Broadcast 成本选择可用 | [优化器框架](../reference/optimizer-framework.md)、[策略对照与依赖](roadmap.md)；完整 Join 搜索、直方图与通用成本模型仍有缺口 |
| 分布与复用 | Hash/Range、保守 Exchange 复用、Dataset 属性推导与受控分布沿用可用 | [分布式执行](../design/distributed-execution.md)、[优化开关](../guides/deployment/cluster.md#优化开关使用手册)；一般属性与成本选择仍有缺口 |
| 统计采集 | 本地 Parquet 页脚及已有元信息提供统计；每项指标独立标记未知与来源，缺失时保守回退 | [统计信息策略](../reference/optimizer-statistics.md)；不提供主动扫描数据补齐统计的 API/CLI |
| 调度与 AQE | 共享任务调度、有效输出驱动的依赖恢复；普通 SQL 接入受限单输入 coalesce，总开关和 coalesce 子开关独立控制 | [物理读取修订](../design/physical-plan.md#单输入-shuffle-coalesce-的物理读取修订)、[master 设计](../design/master.md)；运行时广播/skew 尚未接回新物理链，修订仅在查询内存生效，不宣称重启接续或多对象原子安装 |
| 集群成员与扩展 | 已实现有界注册核验、上报心跳、随机重连、成员到期回收与带版本资源视图，保留旧代次围栏 | [成员协议](../reference/protocols/cluster.md#大规模成员生命周期)、[源码对照与证据边界](../work-items/large-cluster-membership.md)；12000模拟成员两机实测属于旧传输，不能证明当前gRPC的同等规模、物理万机容量或长期稳定性 |
| Worker 资源份额 | 启动可配置资源总预算和 Task 槽位上限；默认 shared 单实例共享，历史 fixed 多实例切份；单实例固定份额未实现 | [需求与现状](../design/worker.md#52-单实例-task-固定份额目标尚未实现)、[待办](roadmap.md#worker-fixed-shares)；现有配置及多实例验收不能证明单实例内 Task 不越额 |
| 性能与部署证据 | 已有固定输入的查询计划与框架开销专项证据 | [性能计量方法](../testing/benchmarking.md)、[工作项索引](../work-items/README.md)；物理多机、HA、容量和生产收益需独立验证 |

SQL 组合能力的具体限制由[能力矩阵](capabilities.md)与[SQL 转换契约](../reference/sql-foundations.md)维护；固定基线审计和任务过程见[工作项索引](../work-items/README.md)。

## 验证边界

支持范围由能力矩阵与实现契约维护；源码核对不等于运行验收。开发期实验、分批通过数和不同提交的成功结果不作为当前制品的全仓通过声明，也不作为部署或阅读本文的前置材料。

需要验证当前制品时，按[测试规则](../testing/README.md)选择实际受影响的行为和环境；性能、HA、物理多机与容量结论须有对应测量，不能从本机功能实验推导。本文不维护实验流水账或原始日志索引。
