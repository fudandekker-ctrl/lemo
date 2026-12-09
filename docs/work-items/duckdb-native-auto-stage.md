# 完整原生逻辑图自动切分单 Join Stage

本篇记录早期单 Join 自动切分路径。现行生产规划走 Catalyst LP、SparkPlan 和 RDD，见[规划总览](../design/planning.md)。

2026-10-29。按用户授权先提交前置实现，提交为 `bbb7964`
（原生网络片段、分布需求、Hash Exchange Stage 与覆盖校验），未推送。
前置验收见[Hash Stage 记录](duckdb-native-hash-stage.md)。本片新增自动切分，
不重新实现调度、Shuffle、Attempt 选择或恢复权威。

## 范围和入口

`native_planning/stage.hpp` 的 `lower_native_query` 接收一张已绑定/优化的
NativeLogicalPlan、按来源 port 标识的固定 Schema/身份/文件、最终输出 Schema 和桶数。
调用方不再预先编译左右生产片段和 Join 消费片段。

首个范围是一个普通等值比较 Join，两侧及上方仅 Scan/Filter/Project。
这里的 Scan 是已注册合同的固定来源代理，不直接接管任意 DuckDB catalog 表扫描。
分布需求须能证明两侧具有同类型整数直接绑定列键，支持普通和 NULL-safe 等值。
多 Join、全局排序/LIMIT、聚合或没有可证明 Hash 键的图明确拒绝，不生成部分执行图，
也不回退为旧 LocalPlan/SQL。无输入文件用既有 typed empty，不从文件列表推测表状态。
PG 正常入口仍未接入；这不是所有 DuckDB 原生图的通用分布式编译器。

## 实现与不变量

1. 从真实 LogicalGet 代理读取合同，按 port 核对调用方的固定来源身份、名称、类型和完整覆盖。
   Schema 使用已有值合同，文件只进入 Task 输入；不存在按左右列表顺序或 latest 重新解析。
2. 新建同数据库的私有规划连接，注册原来源合同，用 DuckDB `LogicalOperator::Copy`
   复制图。原图和调用方连接中的来源状态不变，重复编译不会遗留 Exchange 合同。
3. 定位单 Join，在两侧 Hash 输入边界切开；Filter/Project 不额外切 Stage。
   保留原生类型、表达式、过滤条件、Join 谓词和投影映射，不重建自有关系表达式。
4. 生产片段出口增加原生 LogicalProjection，按切点实际 ColumnBinding 固定输出列与顺序。
   中间 Schema 从原生类型转换为公共类型，生成片段内唯一字段 ID/名称、保守 nullable。
   不支持的原生中间类型拒绝；不会把 HUGEINT 截断成 BIGINT。
5. 原生 Binder 通过 LogicalPlanStatement 将新表索引分配在原图最大值之后，绑定 Exchange
   输入代理；ColumnBindingReplacer 按完整输出绑定替换所有上层引用，保留原图列序及 Join 映射。
6. 序列化两个生产片段和新消费片段，沿既有 `native_hash_join_stages` 构造 ExecutionPlan，
   继续通过相同 Stage/分区覆盖/Schema 校验、NetworkCoordinator 和选中完整 Attempt 链路。
   返回值不含 DuckDB 对象，规划数据库销毁后仍可跨进程执行。

没有新增 wire 字段、运行时依赖或模块方向。`split.cpp` 属于现有
`lemo_duckdb_planning`，仍只依赖 plan/值合同及固定 DuckDB，不让 frontend/master 基础库
反向链接 DuckDB。现有 Task v7、ExecutionPlan v13、Worker、调度、AQE 准入和发布实现不变。

## 实际读取的源码与采用差异

项目检查：`native_planning/{fragment,distribution,task,stage}.cpp`、
`plan/typed_execution.cpp`、`executor/native_plan.cpp`，以及原有原生片段/网络测试。
Stage/Hash/发布路径沿用前置实现和验证；本片只增加图边界提取与原生字段替换。

DuckDB 固定 2.0.0，源归档 SHA-256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/planner/logical_operator.cpp` 的 Copy、ResolveOperatorTypes 和 MapBindings：
  采用原生 codec 复制、类型解析及输出绑定，而非自定义节点克隆。
- `src/planner/binder/statement/bind_logical_plan.cpp` 的 GetMaxTableIndex / Bind：
  使用公开 Binder 入口推进全局表索引，避免新代理与既有绑定冲突。
- `modules/query/optimizer/src/column_binding_replacer.cpp` 的 AddReplacements、VisitOperator、VisitReplace：
  使用原生绑定替换，列顺序不变时保留投影映射。
- `src/planner/binder/query_node/plan_select_node.cpp` 的 CreatePlan(BoundSelectNode)：
  正常 SELECT 使用原生 LogicalProjection 固定 select_list；切出片段也明确固定出口。
- `modules/query/execution/src/physical_plan/plan_filter.cpp`、`modules/query/execution/src/physical_plan_generator.cpp`：
  检查类型解析、ColumnBindingResolver 和 Filter 投影路径。
  另读 `modules/query/optimizer/src/remove_unused_columns.cpp` 的 VisitOperator 和投影处理，未审计整个优化器。
- `test/sql/execution/column_binding_resolver.test`、
  `test/sql/binder/alias_qualification_select_projection.test`：两侧条件、字段作用域和别名投影测试。

Spark 固定 4.0.1，登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：
在前置 EnsureRequirements/ShuffleExchangeExec 源码基础上，另读
`core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` 的
createShuffleMapStage、getOrCreateParentStages、getShuffleDependenciesAndResourceProfiles，
及 DAGSchedulerSuite 的 “only direct shuffle parents” 测试。
采用 Shuffle 边界截断、逐行依赖留在同 Stage 的原则；本片不改写 DAGScheduler 或复制其恢复机制。
上游源码读取不等于运行其完整测试套件；没有新增 Spark/JVM 或自建 Analyzer/LP。

## 验证与首次失败

统一 runner 从 `--list` 开始；本树 `build/test-runner`，只读固定 DuckDB 与
`pg-test-20261028-91a68f1e`，build/jobs 各 4。

- `native_fragment`：原图 payload 不变、重复编译一致、来源列表反序仍按 port 绑定、
  原连接已有 Exchange 编号不被覆盖、两侧裁列/片段数/输出签名、错误身份/类型/来源覆盖拒绝、
  不能证明的范围键、全局排序/LIMIT、多 Join 和不支持类型拒绝。
  另验证全部 19 种公共中间类型的签名往返；这不是全部类型的执行正确性证据。
- `native_fragment_network`：一次完整图生成 3 Stage，5 桶、两侧各 2 个源文件、9 个 Attempt，
  规划数据库在调度前销毁；INNER/LEFT/RIGHT/FULL × 普通/NULL-safe 等值，共 8 组，
  带前后 Filter/Project、别名、表达式、裁列、NULL、重复键、负值和不匹配行，
  与单实例 DuckDB 双向 EXCEPT ALL 比对；另测空右侧的 LEFT Join。
  原有显式 12 组 Hash Join、空桶、覆盖拒绝和网络失败/取消场景继续保留。

首次自动网络验证失败，报告 `runs/test-runner/20261029T052411Z-37857cee/report.json`：
生产片段声明两列，执行时触发 `native chunk schema width mismatch`。诊断复验保留于
`20261029T052605Z-e4e19a5d`，确认恢复后的 Filter 子树签名为两列；没有放宽输出校验。
在切点增加显式原生出口投影后，聚焦 `native_fragment native_fragment_network` **2/2 通过**，
报告 `runs/test-runner/20261029T052649Z-56241229/report.json`。临时诊断输出已删除。
这是本片产品适配错误，不是环境/bootstrap 故障，也没有修改 DuckDB 源。

最终一次范围回归选择 `native_fragment native_fragment_network native_plan module_boundaries`，
**4/4 通过**。报告 `runs/test-runner/20261029T053041Z-35dfe88f/report.json`，
执行明细 `command-005.log`；源码指纹
`18eefe2e93afc5693a7bb59d54f4f69644b3ec93b23ca79dd17001422bc64981`。
文档本地文件链接/围栏及 `git diff --check` 通过；收尾仅补文档。
前置提交的协议/旧类型化 Stage/Worker/Registry/调度 11/11 验证仍有效，
本片未改这些实现；不因提交或文档收尾重复整套回归，也不宣称当前源码全仓通过。
未覆盖 PG、任意多 Join/全局算子切分、故障重算、master 恢复或物理多机。
本阶段新增改动尚未提交，无推送。
