# Gather 保留与消除的完整输入合同

日期：2026-10-28。基线 `73668b3`，分支 `codex/architecture-boundaries`。本项是第二个架构议题，与成本估计工作分开。

## 结论和实际范围

优化只能改变满足计算要求的方式，不能改变要求。Gather 是已有统一 Exchange/Shuffle 的单消费分区方式；完整输入已满足时可消除，但下游校验、融合和恢复不能依赖该节点的存在。

基线已包含 DuckDB 升级线的两处修复，本轮没有复现需要再次修改生产逻辑的问题：

- `master/planning/dataset.cpp::prepare_dataset_physical` 使用已证明 Single 属性满足 Gather，而非按文件数猜测。
- `master/planning/rdd.cpp` 按 Narrow 或 Gather 落实真实父分区映射。
- `master/planning/compute_graph.cpp::collect_node` 对单分区 keyed 计算保留物化边界，阻止 UNION 将窗口计算复制进多 Task Stage；显式 Global/Gather 的原保护也保留。
- `plan/typed_execution.cpp` 对匹配计算既接受 Gather/Broadcast 完整读，也接受单消费者拥有全部同 Stage/端口输出块的 Narrow；集合核对拒绝缺块、重复、错误来源。不能把单个读取引用等同全部输入。Gather 的完整块和单消费者合同在同一持久计划校验中继续检查。

既有实现及历史修复详见 [DuckDB 升级记录](duckdb-2-upgrade-audit.md)。本轮沿现有 `typed_execution` 测试补两条路径对照，未添加新 Gather 算子、公共协议、输出权威或恢复机制。

## 实际读取的固定上游

Spark 4.0.1，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，官方 raw 源码保存在 `runs/gather-contract/upstream/`：

- `sql/catalyst/.../plans/physical/partitioning.scala`：`Partitioning.satisfies` 先核对 requiredNumPartitions；`satisfies0` 以 numPartitions==1 满足 AllTuples。
- `sql/core/.../execution/exchange/EnsureRequirements.scala`：`ensureDistributionAndOrdering` 对已满足要求的子节点保留原分布，否则插入 ShuffleExchangeExec；要求不由 Exchange 是否存在来定义。
- `sql/core/.../execution/window/WindowExecBase.scala`：无 PARTITION BY 的窗口要求 AllTuples，有键时要求 ClusteredDistribution；排序另行保证。
- `sql/core/src/test/.../execution/ExchangeSuite.scala`：SinglePartition Exchange 的1000行完整结果对照。

采用已有分布要求与满足证明分离的机制；cspark 另外使用持久化实际块集合校验完整域，不引入 Spark JVM/RDD 运行时。不运行上游测试；本次没有更改 Worker 局部窗口实现，不宣称全面审计 Spark 或 DuckDB 执行器。

## 新增验收及选择

扩展 `tests/master/typed_execution_test.cpp` 的既有 VALUES→全局窗口→重复 UNION 场景：

1. 分别关闭/开启 single-satisfaction，断言实际保存计划分别有 Gather / Narrow 读取，防止两次实际走同一路径。
2. 输入含重复值与 NULL；使用完整 EXCEPT ALL 双向对照，校验窗口序号与行袋，不只检查3/6行数。
3. 两种计划均编码/解码校验；缺失上游块均被拒绝。
4. 两种模式下窗口都保留单 Task 计算边界；UNION 两次消费后精确保留重复行袋。

变更仅此测试和文档，生产源码/二进制不变。最终选择既有 `typed_execution` 入口，涵盖被修改测试及同入口原有生产块缺失/重复/外来端口、网络执行与保存图检查；无需重复上一项30项或额外 PG/资源/存储测试。先完成构建、注册和文档预检，再运行一次此范围回归。最终结果见下节。

未授权推送；本项尚未提交。性能、物理多机及全部 Gather 消费算子不在本专项证明范围内。

## 最终验证

新测试构建成功；注册预览、文档目标与 diff 检查通过。最终 `ctest --test-dir build --output-on-failure -R '^typed_execution$'` **1/1 通过，49.06 秒**；日志、JUnit、测试制品摘要位于 `runs/gather-contract/`。

开发首次构建因测试 expected 字面量字符串拼接错误失败，改为 std::string 修复。构建失败后误启动的旧测试已中止并明确排除，保留 `discarded-old-artifact.log`；不将其作为新测试证据。修正后构建及最终入口一次通过，生产实现未改。原生产行为的上一项证据保留，不为这次测试/文档修改追加30项回归。

本项结论是：已合并修复满足本轮两条明确路径的要求，并新增持久回归覆盖；不是宣称审计了所有算子/所有融合/AQE组合。后续若发现新的输入形状，仍按算子要求及实际覆盖证明修复，不以关闭 single-satisfaction 掩盖问题。
