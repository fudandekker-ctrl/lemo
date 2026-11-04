# OFFSET-only 为什么需要分区计数前缀

## 实际读取的固定源码

Spark **v4.0.1**：

- `sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala` 的 CollectLimitExec.doExecute、GlobalLimitExec.requiredChildDistribution/doExecute。OFFSET-only 仍把完整输入交给 SinglePartition/AllTuples，不能据此声称 Spark SQL 已有不 Gather 的算法。
- `core/src/main/scala/org/apache/spark/rdd/ZippedWithIndexRDD.scala` 的 startIndices、getPartitions、compute：先按分区计数，以 scanLeft 形成起始编号，再按分区编号和分区内顺序分配索引。
- `sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala` 的 ProjectExec.output、outputExpressions、orderingExpressions：输出属性来自投影，不能把父排序字段位置直接当作子输出位置。
- `core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala` 的 zipWithIndex、多分区、单分区和 SPARK-4433 链式 repartition 测试。

DuckDB **v2.0.0**，固定源码归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/execution/operator/helper/physical_limit.cpp` 的 ComputeOffset、GetDelimiter、HandleOffset：表达式界值由第一行取得，局部原生 Limit 执行实际跳过。
- `src/planner/operator/logical_order.cpp::GetColumnBindings/ResolveTypes`、`src/planner/bound_result_modifier.cpp::BoundOrderByNode::Copy/Equals` 及 `test/sql/order/test_order_by.test` 的隐藏键、多键、方向和序号用例：采用实际绑定与投影位置，而不是字段显示名或相同类型猜测排序键。
- `src/optimizer/limit_pushdown.cpp` 及 `test/optimizer/limit_pushdown.test`：OFFSET-only 不等同有限 N+offset 候选，易变表达式不能随意提前求值。

## 采用和适配

采用 Spark RDD 的分区编号优先和计数前缀机制，Task 内使用 DuckDB 原生 COUNT、SUM ROWS、排序和表达式 Limit。SQL 的带序消费必须另行证明 Range 桶顺序，不把 zipWithIndex 的任意 RDD 分区顺序当作 SQL ORDER BY 证明。

Spark 的 RDD 示例会运行计数 job 后重新取得父 RDD 迭代器；cspark 要求两阶段引用同一份已物化输出，以保留易变表达式、失败边界及选中 Attempt 的语义。中间 Project/Filter 或重复保留值需要重新建立可证明的 Range 输出时，复用已有物化数据进行范围排序，不能重建上游计算。RangeSort 的输入键和输出键分别记录，并从真实原生投影复核字段身份。计数自身也是原生 DAG 计算，不把优化器估算或过期统计当作精确行数。Count 为每个空分区保留一行元数据，Prefix 收齐所有计数，Apply 保留与 Count 一致的分区身份。

前缀累计使用 HUGEINT，避免多个 BIGINT 计数相加溢出；局部 skip 被限制在原 signed-BIGINT offset 范围内。仅共享既有物化数据和元数据，不引入新的恢复或选中输出状态。有效合同由[物理设计](../design/physical-plan.md#offset-only-的分区计数前缀)与[Task 协议](../reference/protocols/task.md#分布式-offset-only)维护。

未运行上游测试套件，未审计完整上游 spill/故障恢复，不以源码对照代替本项目运行验收。
