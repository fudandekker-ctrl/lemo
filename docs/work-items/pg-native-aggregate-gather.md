# PG 原生聚合与 Gather

2026-10-29。基线 `1752226` 已提交表达式/参数阶段，无推送。
本阶段实现单 INNER 等值 Join 之上的完整聚合，保持默认关闭的 native_planning 开关。

下文的准入、开关与测试范围属于上述历史切片。现行完整组与可合并状态的资格见[聚合状态与结果参考](../reference/aggregation.md#原生规划的状态路径)。

## 入口和执行边界

PG 从 Query 直接导出 GROUP BY 表达式、原 Aggref 调用及 HAVING，不生成业务 PG Plan。
仅 plain COUNT(*)/COUNT(expr)/SUM/MIN/MAX/AVG，拒绝 DISTINCT、FILTER、ordered-set、
聚合内排序和 Grouping Sets；继续限制两个直接映射来源、无多 Join/派生查询/排序/LIMIT。
PG 保留原始函数/表权限、缓存依赖、类型声明及参数解码；缓存 Query 留在 PG，Portal 重新
绑定当前参数。native 标志放在适配上下文，已有缓存计划的语义不受后续 GUC 切换影响。

原生信封 v3 携带多键分组、全局聚合标志及 HAVING；v1/v2 和旧 BoundPlan 编码保持兼容，
聚合字段不能通过旧版本静默丢失。公共验证只检查结构、身份、大小、白名单及声明签名。
DuckDB Binder 负责函数/分组/嵌套是否合法、类型和完整逻辑图，master 不复制聚合分析器。

```text
来源 Task → 两侧 Hash Exchange → 多分区原生 Join
                                → Gather 全部 Join 输出
                                → 一个原生 Aggregate/HAVING/Project Task
```

在优化后的唯一 Aggregate 输入处切图，保留输入可见绑定及顺序，复制原图而非原地修改。
用新 source proxy 替换输入，并用 DuckDB ColumnBindingReplacer 更新消费引用。
COUNT(*) 裁去全部可见列时，边界保留一列行标记，保持重复次数。
Gather 复用现有 Exchange/Stage/Task/Shuffle/选中 Attempt 机制，既有校验要求单消费 Task、
每个上游块恰好读取一次；漏分区、重复块和多消费 Task 拒绝。没有新增恢复状态权威。
完整聚合原生片段仍为 Single，Worker 从反序列化图重新推导 scope，不能声明为 RowLocal。
源已被常量折叠完全消去时，使用单个无来源 Task 执行原图，保留全局空聚合的一行和分组
空聚合的零行区别；不把 Aggregate(empty) 当作 EmptyResult。

类型仍须匹配 PG 声明输出，SUM/AVG 使用显式 CAST，例如
`CAST(sum(l.amount) AS NUMERIC(38,0))`、`CAST(avg(l.amount) AS DOUBLE PRECISION)`。
NUMERIC 输出须固定精度/标度；未表示原生 HUGEINT/聚合状态为公共中间类型。
这不是 PG 任意精度 NUMERIC 兼容或 SUM/AVG 所有重载的自动适配。

## 实际源码依据和保留差异

项目阅读 Query/owned 表达式、v2 codec、native query/fragment/split/task、Stage 校验、
Worker restore、NetworkCoordinator 和既有 resident/native fragment/network 测试调用链。
复用 `typed_execution.cpp` 的 Single 完整输入约束和 Gather 全覆盖校验，不另写分区账本。

- Spark 4.0.1，固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：
  [BaseAggregateExec.requiredChildDistribution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala)，
  [EnsureRequirements.ensureDistributionAndOrdering](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)，
  实际读取对应 EnsureRequirementsSuite 中 SinglePartitionShuffleSpec、SinglePartition 和
  分区要求测试。采用完整域需求与 Exchange 插入原则。下载等待期间还检查本地 Spark 3.1.3
  `d1f8a503a26bcfb4e466d9accc5fa241a7933667` 的同名机制、AllTuples.requiredNumPartitions=1
  及 PlannerSuite 的 distribution satisfaction 断言，作为补充证据。
- DuckDB 2.0.0，归档 SHA-256
  `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：
  `SelectNode`/GroupByNode、`bind_select_node.cpp`、`bind_aggregate_expression.cpp`、
  `plan_select_node.cpp::Binder::CreatePlan`、LogicalAggregate 的绑定/序列化接口。
  采用先 Aggregate 再 HAVING/Project 的原生逻辑层次；局部聚合和空输入行为由原生执行。
  阅读 `test_empty_aggregate.test`、`test_avg.test`，覆盖 COUNT=0、SUM/AVG/MIN/MAX=NULL、
  分组和全局空集合区别、NULL 与 AVG 输入边界。
- PG 固定 17.4，沿前阶段固定安装/补丁及 Portal ABI 2；读取原 Query.groupClause/
  SortGroupClause 绑定和已有 owned Aggref 路径，用 get_sortgroupclause_expr 取绑定表达式。
  归档/补丁指纹见[前阶段记录](pg-native-expressions-parameters.md)。

保留差异：分组聚合首片也 Gather 全域，保守满足正确性，尚无按组 Hash 聚合或 partial/final；
AVG 在完整行域一次执行，不平均分区均值。未迁移 Spark JVM 类或聚合 buffer。
重试、输出失效和取消使用既有 Stage 路径，本阶段未重新审计上游完整恢复/AQE机制，
也未证明 master 崩溃恢复。没有改变 Worker spill 策略。

## 验证范围与迭代记录

全部通过 runner，先 --list；本树 build、只读固定依赖，build/jobs 各 4。
首两次构建失败分别为缺少 PG aggregate 常量声明头、测试 decode_plan 少传 query ID，
均为代码编译错误；虽然 runner 分类为 preparation/environment-failure，不是依赖/bootstrap 故障。
首次执行报告 `20261029T065420Z-5555003b`：pg_adapter、bound_plan、module_boundaries 通过，
native_fragment 与 pg_native_query 因片段白名单尚未纳入 Aggregate 失败；修正后聚焦 2/2 通过，
报告 `20261029T065504Z-b953a178`。

扩展真实双 Worker 多文件聚合、重复行、NULL 分组、AVG 及 typed empty build 后，
`native_fragment_network pg_native_query` 2/2 通过，报告 `20261029T065602Z-8d0a665a`。
PG 另覆盖多键分组、未投影聚合的 HAVING、全 NULL、全局/分组空输入、HAVING 无结果、
参数重绑、CAST 溢出后后续查询可用，以及不支持形状明确拒绝。
结构测试覆盖四 Stage、7 Join Task→单聚合 Task、原图不变、计划往返、Gather 漏分区/多消费
拒绝及 v3 降级拒绝。既有权限、Portal、参数和取消断言保留。

最终范围回归选定 pg_native_query、pg_network_frontend、pg_adapter、pg_gateway、bound_plan、
native_fragment、native_fragment_network、module_boundaries；覆盖新 PG→master→双 Worker
交接及旧默认路径。共享调度/Shuffle 状态机未修改，复用前阶段证据，不重复全仓表格式回归。
最终一次范围回归 **8/8 通过**，报告
`runs/test-runner/20261029T070001Z-fd9db13b/report.json`，执行明细 `command-005.log`，
源码指纹 `a56e50e2975afaee414e6a2a57d81fb1257137630effba23b6c465ae46e10995`。
Python 语法、文档本地链接/围栏和 diff 检查通过；回归后仅更新文档。
未覆盖物理多机、生产容量、完整 SQL/类型矩阵及 master 崩溃恢复。
本阶段随本记录提交，无推送。
