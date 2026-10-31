# 优化器框架与当前入口

正常查询使用 PG-owned NativeQuery → 固定 DuckDB Binder/Planner/Optimizer → cspark 分布式 PhysicalPlan → RDD → Stage/Task。源码入口为 [query.cpp](../../src/native_planning/query.cpp)、[optimizer.cpp](../../src/native_planning/optimizer.cpp) 和 [编译组合](../../src/cli/sql_execution.cpp)。职责与配置见[规划复用设计](../design/duckdb-distributed-planning.md)及[集群配置](../guides/deployment/cluster.md)。

旧 BoundPlan 关系优化器、手写语义降低、成本估计/反馈模型以及专属测试库已删除。本页原有实现清单和验收结论属于已退役实现，不能作为 NativeQuery 的能力证明。当前实现与剩余验收见[原生规划跟踪](../work-items/native-planning-completion.md)。

必要物理属性准备与 RDD 展开由 master 负责；自有物理优化入口选择并安装初始广播 Join，不接入 Exchange 复用或新 AQE 规则，分别见[数据描述设计](../design/data-description.md)与[master 设计](../design/master.md)。实际输出统计由 StageStatistics 的 `port_partitions` 按 `(port, partition)` 唯一存储；port 0 不再另存一份。统计文本仍对 port 0 输出 `partition` 行、其他端口输出 `port ... partition` 行。普通 SQL 的单输入 coalesce 已沿显式[物理读取修订](../design/physical-plan.md#单输入-shuffle-coalesce-的物理读取修订)接入；旧 Join AQE 辅助代码的选中输出与摘要证明保留，不表示运行时广播/skew 已接入新物理链。旧 optimizer-feedback 模型已删除，服务、恢复与证据脚本不再读取或复制其文件；现有计划与 AQE 证据使用 `execution.plan` 和 `aqe-diagnostics.json`，不提供预计与实际逻辑节点的自动关联。

## 初始自动广播的选择合同

`select_broadcast_join` 迁移 Spark **v4.0.1** `JoinSelectionHelper.getBroadcastBuildSide`、`canBroadcastBySize`、`getBuildSide/getSmallerSide` 的大小及合法侧选择；`optimize_physical_plan` 从真实物理输入 `OutputRef` 获取[规模估计](optimizer-statistics.md#原生物理计划的统计交接)，按 Join NodeId 记录 `broadcast_candidates()`。选择成功时将 HashPartitionedJoin 转换为实际 BroadcastJoin，保留 NodeId、Dataset/ValueId、逻辑左右输入和完整谓词；选择记录仅作诊断，实际节点 Spec 是实现权威。未命中保持 Hash，必要准备按所选 build/probe 插入 BroadcastExchange，并保留 probe 的完整分区域。

- 默认开启，默认阈值为 10MiB，大小等于阈值允许；负阈值关闭自动候选。只读取可选的估计 bytes，不要求 rows，不以 stored_bytes、行数上界或默认零替代未知规模。
- 两侧分别判断，未知侧不成为候选；另一侧已知且合法仍可选择。两侧均合格选较小侧，相等选右侧；无合格侧保留 Hash。旧策略的8MiB、10万行和按桶数传输量门槛不接入本合同。
- 对本项目已有等值 Hash Join：Inner 可选择任一侧，Left/LeftSemi/LeftAnti 只选择右侧，Right 只选择左侧；Full、RightSemi/RightAnti 及不支持的键不自动广播。不扩展非等值、NULL-aware anti 或其他新算子。
- 显式 Shuffle 优先于自动开启和阈值。显式 BroadcastRight 保留已有节点及角色，不因自动关闭、负阈值或统计未知而被取消；非法显式侧/键仍沿已有严格校验拒绝。`JoinSelectionPolicy` 由入口显式传递，不能从 Hash 节点猜测它来自 Auto 还是强制 Shuffle。
- 诊断随 clone 和必要准备保留；修改估计或通用节点替换清除已有诊断。本规则仅改变分布实现，经过合同校验后保留关系规模估计。开关作用于新查询的初始选择，不撤销已经构造的显式或已选广播节点；必要准备和 AQE 仍各自负责。

冻结计算只额外允许 HashJoin→BroadcastJoin：Join 类型、完整谓词区域、键及 NULL 相等模式、Hash 合同、桶数、输入端口/字段/槽和输出身份均须一致，仅输入域变为 ReplicatedBuild/PerPartition；已有 BroadcastJoin 的角色冻结仍保留。编码后按原生树真实左右来源核验 roles，Inner 可广播任一侧，Right 只广播左侧，Left/Semi/Anti 只广播右侧；不交换原生逻辑树、不改变公开输出顺序。Task 读取继续要求 build 的完整 Broadcast 输入、probe 的原分区和原读取种类，不能靠交换角色绕过完整域校验。节点内 Join 算法仍由 DuckDB 负责，不迁移 Spark JVM HashedRelation 或对象广播。

配置：master `--auto-broadcast on|off`，`--auto-broadcast-threshold-bytes N`；API 对应 `NativePlanningOptions` 和 `PhysicalOptimizerOptions`。未知或非法开关值拒绝，阈值接受有符号整数（负值关闭自动选择）。关闭初始自动广播不关闭显式策略或 AQE 广播。

实际读取 Spark v4.0.1 的 [JoinSelectionHelper](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala)、[SparkStrategies.JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)、[SQLConf](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala) 及 [JoinSelectionHelperSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/JoinSelectionHelperSuite.scala) 的单侧、双侧、无提示和禁止候选场景。采用大小/合法性及显式优先机制；本项目明确保留 optional 未知与合法 Hash 回退，不迁移 Spark 其他 Join 算法回退、通用 SQL Hint 解析、AQE 运行时阈值或广播对象物化。左右物理转换另实际读取 Spark v4.0.1 的 [BroadcastHashJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala)、[HashJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 的 build/stream 与原输出顺序分离、合法侧和单侧广播分布，以及 `JoinHintSuite` 的 BuildLeft/BuildRight 和非法 outer 侧反例。未运行上游测试；不新增运行期失败改选 Hash、广播内存保证或恢复机制。

当前验证入口为 `native_physical_pipeline`：生产编译与片段冻结拒绝检查、双 Worker 下的左右自动广播、未知/关闭/显式策略、重复来源袋、多 probe 分区、NULL 安全键、残余条件、左右外连接及空 build。独立片段编解码/规则开关由 `native_fragment_codec` 验证，Worker 读写/资源边界由 `worker_execution` 验证；旧入口及迁移对应见[测试归属](../testing/README.md#退役入口的断言归属)。

<a id="优先原则"></a>
<a id="源码边界审计"></a>
<a id="rbo已有能力及暂缓项"></a>
<a id="可关闭的安全投影规范化"></a>
<a id="基础-rbo-规则的适用边界"></a>
<a id="建议实施顺序与验收"></a>
<a id="spark-401对照"></a>
<a id="规则执行与诊断契约"></a>
<a id="cbo候选决策与诊断契约"></a>
<a id="预计与实际反馈关联"></a>
<a id="多分组域的共同输入"></a>

以上历史专题的实现与专属测试均已退役；保留定位锚点，以便既有引用落到本页的当前入口说明。
