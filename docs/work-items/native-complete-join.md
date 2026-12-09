# 原生 Join 的完整计算域

历史 M2 首批，基线 `8180d84`。当前计算域与分布资格见[Join 算子设计](../design/planning/operators.md#join-与闭合子查询)。当时的整体迁移与合并门槛见[整体跟踪](native-planning-completion.md)。

## 现状与采用机制

此前 `distribution.cpp::visit` 只为直接、左右同型整数等值键给两侧 Hash 要求；
`lower_native_query` 在不能证明此资格时拒绝，而不是选择完整计算域。
PG 已经准入的非等值/非整数/计算键 INNER/LEFT/RIGHT/FULL 因此不能沿原生链执行。

现在保留已有 Hash 资格与各级 Join 的分布式切分；无资格时，将当前 Join 闭合区域原样
保留。复用已存在 CTE 完整域路径的 source producers / Gather：每个实际固定来源
按文件建立 row-local producer，一次读取后向一个完整 Single Task 提供全部生产者输出。
原生图负责 JOIN 条件、未匹配行及 NULL 扩展，不把单个输入分区当完整侧，也不回旧计算链。
该适配新增的是分布策略，不引入新的调度、Attempt、有效输出或恢复权威。

普通无 Hash comparison Join 沿已有 Single 协议。DuckDB 将任意条件、FULL ON FALSE/NULL
等表示为 LogicalAnyJoin，此前未准入；新增真实图 `any_join` 能力，经格式10/Task16
隔离旧 Worker，且只允许 Single 无键完整域。其 condition 必须是 BOOLEAN，类型限当前
INNER/LEFT/RIGHT/FULL。Delim/递归/相关闭合图没有因此自动开放。
ANY 与窗口、CTE、状态 codec 的实际标志独立核对；不能伪造旧载荷或 Hash 域绕过完整域证明。

## 实际源码来源

DuckDB **2.0.0** 固定归档及 SHA 沿当前设计，实际读取：

- `src/planner/operator/logical_any_join.cpp::TrySpecialize`：稳定任意条件可尝试分解为
  两侧 comparison；没有可用两侧比较时保留 ANY 及原条件。
- `modules/storage/files/src/serialization/serialize_logical_operator.cpp` 302–319 的ANY Serialize/Deserialize：
  保存join_type、mark_index、两侧projection_map和condition，复用固定codec，不自行编码谓词。
- `modules/query/execution/src/physical_plan/plan_any_join.cpp::CreatePlan`：完整两侧子计划与 condition
  交 PhysicalBlockwiseNLJoin，本批不另写 nested-loop 内核。
- `logical_comparison_join.cpp::HasEquality/HasArbitraryConditions`：比较条件与任意剩余谓词
  分开，不能把所有 predicate 误作可 Hash 分布的键。
- `test/sql/join/full_outer/test_full_outer_join_inequality.test`、`test_full_outer_join.test`：
  inequality、空侧和未匹配行；`left_outer/test_left_join_on_true.test` 的普通 ON TRUE/FALSE。

Spark 额外只读核对官方 **v4.0.1** 标签：
[BroadcastNestedLoopJoinExec](https://raw.githubusercontent.com/apache/spark/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala)
的 `requiredChildDistribution` 与 `outerJoin`（完整 buildRows 后才能判断未匹配），
[EnsureRequirements](https://raw.githubusercontent.com/apache/spark/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)
59–76 的需求满足和 Exchange 插入。仓库登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，
本次访问的是官方标签页面，未单独验证标签整个树与该 commit 的一致性。
同时读过本地 Spark3.1.3 的同类文件；不将其混称为4.0.1源码。

采用的是完整比较域要求与显式 Exchange 满足；本批选双侧 Gather，不声称已实现
Spark BroadcastNestedLoop 的分布式广播或未匹配位图算法。广播优化另行迁移。
未运行上游测试，也未做容量、spill 或生产多机验收。

## 验证

规划合同新增非等值/计算键/文本键的四类 Join 完整 Gather、固定文件恰好一次、
缺失生产者覆盖拒绝、调用者原生图不变、ANY Task16与伪造/降级/Hash域拒绝。
真实网络与 PG 场景和 runner 报告由集成收尾填写。

## 集成制品与验证范围

基线 `8180d84`，本批未更换固定依赖，无新增调度/恢复/事务状态。
root负责format10/Task16的外壳、真实图标志传递及Worker/Registry默认能力；
新增协议往返、Task15降级、非Single/无ANY/窗口位混用拒绝，旧格式保持原布局。

选定native_fragment、native_fragment_network、pg_native_query、typed_execution、task_protocol、
cluster_registry、worker_local_plan、module_boundaries。覆盖Join闭合图、完整源/Gather覆盖、
真实跨Worker/PG执行、版本能力与既有Stage/Worker消费者。BoundPlan/前端值布局无变化，
未扩大为全仓回归。

网络新增21场景，保留整数Hash控制；computed key若被DuckDB提取并证明Hash则允许Hash，
不把优化器已成功的形状硬改成Gather。PG新增29个小域场景、有序TopN与10次参数绑定及cached GUC切换。

准备报告 `runs/test-runner/20261029T155424Z-28998aaa/report.json` 编译/注册通过。
首轮八项报告 `runs/test-runner/20261029T155521Z-4c8fd281/report.json`：6/8通过，
包含真实网络21场景及既有网络覆盖。PG在三源Join结果已正确后，测试依赖顶层strategy文字
未覆盖内层Gather而失败，改按实际scope0与Gather读取端口断言；native_fragment缺失输入
被更早的empty Gather拒绝，错误预期改为实际`incomplete broadcast/gather read`。
两处均为断言定位修正，不改引擎。仅补验native_fragment/pg_native_query，报告
`runs/test-runner/20261029T155726Z-01bc5b2a/report.json`：native_fragment通过。
PG新增用例在force_custom_plan关闭GUC后错误要求保留前一个计划；固定PG17.4
`plancache.c` 1064、1241–1244确认每Execute重建custom plan，按当前GUC走新规划。
已有generic PlannedStmt才保留原生载荷。将开关切换后的载荷保持断言限定generic，
custom的五组参数重绑定保持，未改变产品或减少Join结果覆盖。
最终仅补验PG：`runs/test-runner/20261029T155913Z-f853dabe/report.json`：通过，52.97秒。
八项选定检查均有有效通过证据，最后两次只改断言/缓存测试前提，未改引擎。
本批随实现本地提交，未推送；默认入口仍未切换，整体迁移及main合并门槛仍未完成。
