# NULL/范围/外连接估计与有界 Join 顺序

日期：2026-10-28；分支 `codex/main-work-20261027`，基线 `b5d17a3`。用户授权按依赖补 NULL 安全、范围、外连接估计，再推进 Join 顺序搜索；限定 RBO/CBO/AQE，本地提交，不推送。保持既有角色、SQL准入、Worker内核和恢复权威。精确机制以[唯一契约](../design/data-description.md#estimation-and-join-order)为准。

## 实现与开源对照

先扩展已有来源分析和纯估计器，再让新搜索共用该模型：

- [Spark4.0.1 FilterEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/FilterEstimation.scala)：借鉴范围约束和NULL域处理。这里先支持整数/有限DATE，端点精确比较、区间内均匀点估计；UBIGINT/DECIMAL/浮点/字符串和无限日期保留未知，不以浮点损失精度建立证明。
- [JoinEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/JoinEstimation.scala)：保留侧行数下限和空/零匹配处理；补NULL安全键的NULL乘积。合成NULL不能保留输入非NULL事实，未知/估计与证明上界分开。
- [CostBasedJoinReorder](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala)：有界子集枚举、连接候选和严格成本改进原则。本片为默认关闭的3～8关系左深DP，最多256携带字段、4096候选和原改写/表达式预算；按中间逻辑字节比较，不是完整Spark bushy DP或CPU/I/O成本模型。

支持统计保持在已有 TableStatistics 和编译期关系值中，不写公共 BoundPlan/Task/ExecutionPlan 新字段。新的 cost-based-reorder 开关独立于成本选择算法开关；显式Join策略和父关闭优先。改写后实际图仍走原Dataset/RDD/Stage校验、持久化、AQE和恢复。

## 聚焦验证与开发修订

bound_plan 扩展 NULL 安全与普通键、NULL乘积、范围交集/反向/域外/NULL比较、INT64极值、DATE极值/无限值、LEFT/RIGHT/FULL的空/零匹配/未知统计、补NULL列等反例。搜索验证小表优先的四表区域、字段/公开Schema、二次优化不重复搜索、关闭/显式策略、缺失/共享/外连接/可失败表达式/预算/九关系回退。保留26条规则的完整名称集合、唯一性、逐条开关独立性及默认关闭检查。

真实 resident --case optimizer-next 覆盖四表NULL/重复行袋、搜索on/off结果、严格成本说明、显式策略阻止搜索，以及NULL安全/范围/日期/外连接真实结果。完成态查询继续按原契约拒绝resume，且保存图不变；不将其当成故障恢复成功。

原 typed_recovery 增加 cbo-selected、cbo-restart-lineage、cbo-budget 三场景：固定四来源统计使新搜索确实发生，沿原私有消费前门禁SIGKILL，核对保存图/完整生产者身份、复用、Worker重启丢失重算和预算拒绝；独立DuckDB SQL对比全部重复/NULL行袋。默认矩阵由28扩为31，原28场景和故障强度保持。没有新增CTest注册或生产故障注入。

开发中修正：新fixture须声明现有NULL安全/outer协议版本；原RBO的整数恒真条件需作为中性项处理，不能让估计/搜索误判为残余谓词；测试来源目录移到私有job同级，保持Coordinator要求job不存在的生命周期；完成态resume仍按原契约拒绝。聚焦日志和首次错误材料保留，未追改为最终制品成功。

## 最终验收选择

构建所有消费者，检查模块边界、Python语法、文档/差异和注册/标签后，对最终制品运行前轮43项范围一次。包含全部master、前端类型/规划、默认Iceberg扫描、原生Worker、检查点和六类网络恢复。typed_recovery包含新增3个CBO故障场景；同制品另跑AQE off完整31场景。新增开关的resident显式启动入口由专用聚焦覆盖，默认pg_resident也包含同样原生结果/CLI搜索对照。

固定依赖沿用DuckDB1.4.3/PG17.4，本worktree独立构建，保留共享安装和已有数据。未改Catalog服务、Hudi/S3/HDFS特有系统、公共wire及并发/超时，不运行这些独立存储批次或性能整批。本片不宣称全仓、多机、完整优化器或稳定提速。

证据保存在 `runs/optimizer-estimates-order/`，生成数据不提交。最终结果如下；首次失败与复验分别保留。

## 最终结果

所有消费者构建、模块边界、Python语法、43项注册/标签、新增修改的文档链接/锚点及diff检查通过。首次范围回归 **42/43**，468.08秒；唯一失败 pg_resident 为协调器连接超时 errno60，发生在既有空输入 EXCEPT ALL 场景，不是统计、结果或保存图断言失败。首轮原始日志及 `runs/pg-resident-odyt8gql/` 保留。

同一制品只补验完整 pg_resident，**1/1通过**，169.30秒；未改代码、二进制、断言、超时、数据或故障强度，未查明这次连接超时的根因，不宣称已根治。43项均有通过证据，但不是一次43/43；生产源码、测试和主要二进制在首轮及补验间摘要一致。

默认AQE完整恢复矩阵随CTest通过 **31/31**；同一制品随后 AQE off 完整矩阵也 **31/31**，均包含新增的3个CBO重排恢复场景。显式 resident optimizer-next 聚焦通过，含搜索开关对照、NULL/重复行袋、显式策略、日期/范围/外连接实际结果和完成态恢复拒绝。bound_plan包含INT64全域中极小正选择率向上取整至少1的反例，避免浮点容差把正点估计截为0；NULL-only匹配列事实和有限DATE证明也通过。

本轮固定四表样例的预计中间逻辑字节为 **990000→99000**，状态11、候选21；这是同一估计模型的计划比较，不是实际传输、内存或运行提速结论。完整说明保存在上述resident目录的 join-order-explain.txt。

主二进制 SHA-256：`22feb026052bb5aa5d9d26c1ab064c0286dbb6d2d496475f95da435f9c30d88e`。`artifact.json` 保存生产源码/测试/脚本及主二进制、恢复fixture、bound_plan、typed_execution摘要；`registration.json` / `selection.json` 保存注册、标签及43项范围；`regression.log` / `pg-resident-recheck.log` 为首次范围和补验，`results.json` 为结构化结果。`recovery-matrices.json` 指向两份原始31场景报告；`aqe-off-recovery.log` 保存关闭AQE日志；`focused-*` 保存对应开发入口及其独立证据目录。均在 `runs/optimizer-estimates-order/`，生成数据不提交。

本片本地提交，不推送。仍未实现通用浮点/DECIMAL/字符串范围、直方图/频率分布、一般残余/semi/anti估计、bushy搜索或完整CPU/I/O/分布属性成本；只在既有架构内交付上述有界增量。
