# 原生共享计算与多输出 Task

多输出区域的现行编码与能力门禁见[任务协议](../reference/protocols/task.md#原生多输出区域)，输出选择与恢复见 [Master 设计](../design/master.md)。本页记录共享计算的实现依据和专项核对。

## 边界与提交合同

目标是在每个 Attempt 内只生产一次共享计算，并让多个实际 Shuffle sink 消费其原生批次。失败重试重新执行整个 Attempt，不承诺跨 Attempt 的副作用 exactly-once。任务内未消费、有限消费及计算错误由固定 DuckDB 原生 CTE 管理，不强制提前排空纯 producer，不复制生产子树，不注入逐行传输函数。

全部输出端口共同构成一个候选：每个 writer 成功 finalize、完整布局验收及 manifest 完成后，才原子重命名整个 Attempt 目录；Worker 在注册全部 artifact 后报告成功，master 仍选择整个 Attempt。任一 sink、摘要、提交或输入读取失败，均不能验收其他端口；取消沿同一个执行连接中断全部原生 pipeline，等待退出后清理私有输出。保留既有成功与取消仲裁、FetchFailed 和进程代围栏，不增加端口独立重试、选择或 master 重启恢复。多输出生产者失效时，DAG 撤销其所有传递下游的已选及待选候选，并经现有 TaskSet retirement 关闭派发、等待在途回调和远端取消；旧 TaskSet/round 事件不能重新登记。健康生产分区仍可保留，下游整体重新绑定同一组固定选中 Attempt。结果与业务表只在查询完成后交付/提交，运行中候选可回滚；不提供已对外交付结果的透明回滚。

## 固定源码依据和适配

实际读取 Spark **v4.0.1**：`scheduler/ShuffleMapTask.scala::runTask`、`shuffle/sort/SortShuffleWriter.scala::write/stop`、`shuffle/sort/io/LocalDiskShuffleMapOutputWriter.java::commitAllPartitions/abort`，以及 `DAGSchedulerSuite.scala` 的共享 Stage、FetchFailed 和重试场景。其一个 ShuffleMapTask 只有一个 ShuffleDependency，不能声称直接具备多个 Shuffle 输出。采用完整输出后提交、失败不返回 MapStatus、整个 Task Attempt 重试的约束；lemo 的多输出是保留原有整体候选发布权威的兼容扩展。

补充读取同版本 `DAGScheduler.scala::collectSucceedingStages/abortStageWithInvalidRollBack` 和 `DAGSchedulerSuite.scala` 的 SPARK-51272 部分结果/无部分结果场景：不确定生产者重算后须回滚相关下游，无法回滚的已交付结果必须失败。本项目尚无完整表达式确定性标记，保守地对多输出共享生产者执行该约束；使用既有 query-local 输出账本及 TaskSet retirement，不导入 Spark Stage 对象。

实际读取固定 DuckDB **v2.0.0**，源码归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：`plan_cte.cpp`、`physical_cte.cpp`、`logical_materialized_cte.hpp`、`logical_cteref.hpp`；`logical_copy_to_file.hpp`、`plan_copy_to_file.cpp`、`physical_copy_to_file.cpp`、`copy_function.hpp` 及 `test_materialized_cte.test`。采用原生 CTE 的一次生产、多消费者、缓冲/spill/注销和错误传播；核对 `physical_operator.cpp::BuildPipelines` 的标准 sink/source 生命周期，各输出尾部只做批次写出。固定 COPY 的 Sink 会先追加 ColumnDataCollection，因而不能作为无重复缓存的转发层；最小适配仅实现标准批次 Sink 与完成计数，pipeline 调度仍复用原生基类。lemo 回调位于真实 Shuffle sink，负责现有 Parquet Writer 与输出类型合同，不实现内部 CTE 调度、逐行求值或第二套缓存。

实现中的区域端口、布局与 Schema 必须独立校验；端口引用指向拓扑图中的原生计算，多个引用必须声明共享。master 继续展开编译期计算做完整输入域、Hash/广播、块覆盖与分区验证；这些校验记录不成为实际 Stage 或第二套输出账本。区域内所有 sink 执行成功后，才统一调用输出完成及发布。

## 实施和验收范围

多输出区域先覆盖相同生产分区到消费者 Task 的可证明窄依赖映射。跨真正 Exchange 的计算不能直接合并；禁止形成因全局 Bounds/广播回流导致的阶段环。Range 的全局边界统计前只传局部 min/max；跨该 Shuffle 屏障必须重读的同一份数据属于 Range Shuffle 的缓冲/回放需求，不用重算易变表达式代替。

验证应覆盖随机值双读、嵌套共享、不同输出 Schema/桶域、多输出端口文本与 Protobuf 往返和能力拒绝、任一输出失败与取消无部分可见、输入失效后整个 Attempt 重试，以及原生未消费和实际消费的错误。运行记录通过 runner 报告交付；未运行上游测试，不从源码阅读推断生产正确性。

## 共享 Union 的非 Shuffle 文件复现与闭合

固定两个文件分区，`WITH c AS MATERIALIZED (SELECT k,v FROM source) SELECT * FROM c UNION ALL SELECT * FROM c` 的展开原有两个无 Exchange Stage：共享生产者 2 个 Task，联合结果 4 个 Task。普通区域要求每个生产分区只有一个最终 Task owner，Union 重编号使两个引用落到不同 owner；多输出 pass 又不能合并该结果域，因此保留普通中间 Parquet。

RDD 现在只在各分支能证明来自同一个 SharedBoundary、所有窄边保持同一分区域、且不穿过 Exchange 时选择逐分区 Union；验证器独立重算该证明。原来源的两个分区各执行一个原生 Union/CTE 区域，保留重复分支的袋次数及独立引用，未合并为单机完整查询。普通不同来源的 Union 仍按分支重编号，未知、跨 Shuffle 或域不一致不套用此证明。Native UnionLocal 的窄读取须逐 Task 核对对应父分区与完整任务域。没有跨 Task 共享缓存或逐行适配。

实际核对 Spark v4.0.1 `UnionRDD.scala::getPartitions/getDependencies/compute`、`PartitionerAwareUnionRDD.scala::getPartitions/compute` 和 `RDDSuite.scala` 的 Union 选择、无 partitioner 拒绝、分区内拼接及重复分支断言。采用对应父分区在同一任务内拼接；本项目使用共享祖先和精确分区域证明，不伪造 Spark partitioner 或新增 Hash 保证。局部共享、错误与取消继续采用上述固定 DuckDB 原生 CTE 生命周期。未运行上游测试。

混合共享 Union 的反例为 `(shared UNION ALL independent) UNION ALL shared`：旧公共祖先证明在内层拼域后生成两个无 Exchange Stage（2/6 个 Task）。现沿含共享分支的 Union 检查全部父分区域严格一致，以一一依赖消费每个来源一次；独立分支不要求同一共享祖先。不增加 Hash/排序事实，不跨 Exchange 或不同分区域强行配对。依据固定 Spark 4.0.1 `PartitionerAwareUnionRDD.compute/getPartitions` 与 `RDDSuite` 的逐分区拼接/重复行测试；保留 lemo 自有域证明而不迁入 Spark partitioner。共享仍由 DuckDB 2.0.0 原生 CTE 求值与取消，Worker 提交/重试权威不变。

分区数不同的混合共享 Union 已复现：共享来源 2 个分区、独立来源 1 个分区时，旧计划生成两个无 Exchange Stage（2/5 个 Task）。局部 Union 现在选取能覆盖所有父分区 ID 的现有最大域；每个实际父分区仍一一映射且完整消费一次，缺失分支只提供带类型的空 Source，不补算/复制共享生产者。RDD 显式标记局部 Union，验证器重算覆盖证明；空分支不能替真实依赖决定 read kind。跨直接 Exchange、不存在包含域或不能证明的图仍走原合同，不增加 Hash/排序保证。采用固定 Spark 4.0.1 `CoalescedRDD.getDependencies/compute` 的显式窄依赖父映射和 `RDDSuite` coalesce/Union 的完整袋、空域测试；适配为固定 ID 和显式空输入，不移植 Spark 分区器或恢复权威。DuckDB 2.0.0 CTE 保持一次求值、需求错误和取消。
