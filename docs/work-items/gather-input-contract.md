# Gather 保留与消除的完整输入合同

## 共享原文件直读与聚合 CTE 分布式切片（2026-10-30）

基线 main `9d51d3a`。下文保留 Q2 历史切片中消除额外转存的证据。现行完整输入域要求及剩余范围见[算子设计](../design/planning/operators.md#remaining-complete-domains)。
广播缓存、共享的实际计算结果、内存不足时的落盘及 spill 都可有用途；本项去掉的是已共同可读原文件的无价值转存。

`complete_native_region` 对显式共享 `file://` 来源直接保留固定输入与范围，重复路径保持袋语义；
未声明共同可读的来源继续沿已有输入交接，不擅自假设其他机器能访问 coordinator 的本地路径。
完整域不是另一份 Parquet 副本的授权，也不意味着必须把原表变成 producer 输出。

保留的物化 CTE 可进入现有 producer DAG / reference 路径。分组 COUNT / DECIMAL SUM 的拆分仍要求
可失败表达式与溢出证明：只读取固定本地文件实际 footer 行数，沿 UNION 和 Inner Join 计算保守上界，
不使用 supplied `TableStatistics` 的估计值；对 CASE 和 DECIMAL cast 传播绝对值上界，降 scale 包含舍入进位。
以除法比较上界与 DECIMAL 容量，避免证明过程自身乘法溢出。COUNT 不越过 BIGINT 行数边界。
常量 NULL 的默认 NULL 传播 cast 不调用转换函数，仍拒绝特殊 NULL 处理和其他未证明表达式。

内部 `NativeSourceFiles::proven_row_upper_bound` 只承接这种证明后的 CTE producer 上界，不从优化器统计填写，
不增加任务 wire 字段或新的状态权威。单次消费且已证明 total 的 CTE 子树可融合到消费者，
避免仅为一次消费生成缓存文件；多引用 producer 仍共享同一组有效选中输出。

机制取证复用并重新查看 Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`InlineCTE.scala`、`ReplaceCTERefWithRepartition.scala`、`EnsureRequirements.scala`、`AggUtils.scala`，
以及 `CTEInlineSuite` 的多引用/非确定性/裁列复用、`PlannerSuite` 的 partial 聚合和分布满足测试。
采用分布要求与 CTE 求值合同分离、已有 producer 与原生聚合状态复用，不引入 Spark JVM/Catalyst。
DuckDB **2.0.0** 固定归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：
实际查看 `cte_inlining.cpp`、`physical_cte.cpp`、`scalar/operator/cast.cpp`、`cast/decimal_cast.cpp`、
`bound_function_expression.cpp` 及 `extension/core_functions/aggregate/distributive/sum.cpp`。
保留其聚合 CTE、NULL 传播、DECIMAL SUM finalize 溢出边界，不简单套用 Spark 的 deterministic 内联条件。
上游测试只读未运行；没有宣称移植其全部 CTE、递归、缓存或失败恢复机制。

新增网络场景覆盖重复/NULL/空组、CASE SUM、多引用共享、单引用嵌套 CTE、scale 转换、舍入进位边界，
并故意提供错误行数估计，确保未证明的宽 DECIMAL SUM 不被错误放行。
共享原文件的计划测试覆盖重复路径、来源端口及编码往返；现有完整块读取、故障与行袋断言保留。
最终引擎制品 SHA256 `ebbf1d3f71be2dc77f9a561576806f5d7588e9e04d010df9c61dcfbc24641437`。
影响范围组合入口及必要补跑累计 13 项通过：native fragment、CTE/composition 网络、extended 网络、
raw query、subquery、source layout、scan、auto join、range sort、worker local plan、task protocol、
PG native relations、module boundaries。`pg_native_query` 在原定 180 秒超时；未放宽时限，不能记为通过。
首次 PG 环境缺少动态库路径，修正已验证依赖路径并改用非 root 账号后补跑。
旧断言分别修正为实际消费 fallible 列、允许安全单引用 CTE 进入 HashWindow、按端口核对共享原文件；
结果、NULL/重复、完整域及 producer 输出修复断言保留。额外旧 `cte-shared` 入口在执行 SQL 前因
仍要求 `BOUND_PLAN` 而收到当前 `NATIVE_QUERY` 失败，不作为新 CTE 验证证据；本轮未改 PG adapter。
本地 documentation / runner 检查通过；远端各次报告及原始失败保留在
`runs/q2-distributed-final-20261030/verification*.json` 和对应验证子目录。

本项只完成首批分布式聚合 CTE 与共享原文件直读。UNION 前裁列后的两列结果仍有文件交接，
没有内存压力证明，不能把它改名为“缓存”就视为完成；下游 Join 仍有完整域 Gather。
这两项及统一 Single 理由约束尚未完成，不将本切片声称为全部方案交付。
先前扫描直读或与构建重叠的诊断耗时不作为最终性能结论。

同制品三机 SF10 Q2 四轮全部成功，2513 行有序文本逐行与旧 main 完全相同。
首次 5.429 秒，后续 3.922 / 5.452 / 4.645 秒，中位数 4.645 秒；旧 main 中位数 21.534 秒，
改善约 4.64 倍。每轮 207 Task、Exchange 读取约 184.287 MB、Source RPC 0；旧路径约 1602.257 MB。
Spark 3.5.2 历史中位数 2.519 秒，本次没有重跑，不将历史对照说成同期测试。
测量前停止构建/测试容器，测量后停止本项四个服务容器；固定原数据与旧 release 均保留。
实际计划、逐轮计时、结果核对和制品摘要见 `runs/q2-distributed-final-20261030/report.html` 与 `summary.json`。


以下为此前完整输入合同的历史证据，其提交与测试数字不作为本次新制品验收。

日期：2026-10-28。基线 `73668b3`，分支 `codex/architecture-boundaries`。本项是第二个架构议题，与成本估计工作分开。

## 结论和实际范围

优化只能改变满足计算要求的方式，不能改变要求。Gather 是已有统一 Exchange/Shuffle 的单消费分区方式；完整输入已满足时可消除，但下游校验、融合和恢复不能依赖该节点的存在。

基线已包含 DuckDB 升级线的两处修复，本轮没有复现需要再次修改生产逻辑的问题：

- `adaptive/native/src/shuffle_reads.cpp::prepare_dataset_physical` 使用已证明 Single 属性满足 Gather，而非按文件数猜测。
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

采用已有分布要求与满足证明分离的机制；lemo 另外使用持久化实际块集合校验完整域，不引入 Spark JVM/RDD 运行时。不运行上游测试；本次没有更改 Worker 局部窗口实现，不宣称全面审计 Spark 或 DuckDB 执行器。

## 新增验收及选择

扩展 `modules/query/runtime/master/tests/typed_execution_test.cpp` 的既有 VALUES→全局窗口→重复 UNION 场景：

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
