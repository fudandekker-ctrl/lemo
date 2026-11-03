# 聚合状态与结果参考

本文解释当前聚合共同契约，具体函数和类型组合见[能力矩阵](../development/capabilities.md)。查询交接见[NativeQuery 格式](protocols/bound-plan.md#当前格式与交接)，旧 BoundPlan 不再是执行合同。

## 字段与计算域

输入字段、聚合结果槽和最终展示输出分开。分组键与参数绑定实际子输入 ID；HAVING/最终投影使用结果身份，隐藏聚合也必须完成校验。PG 展示标签允许重复，内部 Schema 保持唯一，不能用显示名称推断槽位。

| 结果 | 类型和空域 |
|---|---|
| COUNT | BIGINT NOT NULL，空输入为 0，多参数要求整对/整行均非 NULL |
| SUM(integer/DECIMAL) | nullable DECIMAL(38,s)，整数输入 s=0 |
| SUM(DOUBLE) | nullable DOUBLE |
| MIN/MAX | 保持输入类型，空/全 NULL 为 NULL |
| AVG 与既有统计 | 按已采用契约返回 nullable DOUBLE；统计状态能否合并单独判断 |

无分组空输入返回一行，普通分组空输入零行。HAVING 的 FALSE/UNKNOWN 都过滤组；GroupingSets 的空集合、重复集合和 GROUPING 位另按[语义参考](sql-semantics.md#aggregation)处理。

## partial/merge 与验收

只有实现了正确状态及合并契约的函数才能拆分。平均数不能直接相加；DISTINCT 需要完整去重域，统计最终标量不能充当局部状态。多键合并须保留全部键和正确状态偏移。

SUM 的声明精度和底层累加器范围在局部及合并处验收；局部已经溢出不能因其他分区抵消而变成成功。COUNT 合并与 BIGINT 范围受检，空计数经 COALESCE 归零。错误不被 HAVING/输出投影/TopK 短路隐藏。

独立验收边界在当前 Worker 任务内实现，不以额外切 Stage 代替。失败或未选中 Attempt 的贡献不能累加，固定来源不随重试或 HAVING 改变。

### 原生规划的状态路径

`state_aggregates` 默认开启，原生规划对已证明的 plain COUNT、数值 SUM/AVG 和固定宽度 MIN/MAX
使用 DuckDB `EXPORT_STATE`、`combine_aggr`、`finalize`。AVG 合并原生 count/sum 状态，
不平均分区均值；不为此路径重新实现聚合 buffer。文本/BLOB 等变长 MIN/MAX、缺少状态
类型或 combine callback 的实现，以及其他未证明组合，保持原完整组 Hash/Gather。

局部状态值仅在 Task 输入输出层适配。可无损写入 Parquet 的固定标量状态直接使用底层列类型（例如 COUNT 的 BIGINT），通过 Vector 引用恢复状态类型，不逐行创建单值 Vector、BinarySerializer 或字符串信封。文件 footer 的 `cspark.native_io.v1` 保存固定构建和完整原生类型，输入适配器在投影前逐文件校验函数/参数/类型身份；普通 BIGINT 或其他函数的同宽状态不能冒充 COUNT 状态。NULL 沿原列 validity 传递。

复杂状态以及 HUGEINT/UHUGEINT、规范 STRUCT 仍使用既有无损 BLOB 信封，保留逐值编码和完整消费校验，尚未消除这部分 serde。计算片段不注册或插入自定义 pack/unpack 函数，遵循[单机计算边界](../design/README.md#cpp-spark-target)；聚合、combine/finalize、内存和 spill 仍由 DuckDB 原生执行。文件元数据写入已有中间 Parquet，不新增本地旁路文件。局部状态只进入既有选中 Attempt 的输出链，
重算和最终合并不获得另一份输出选择权威。HAVING/最终投影在状态合并和 finalize 之后执行。
空输入、NULL、数值边界及失败重算的实际证据见
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)，状态协议见
[Task v9](protocols/task.md#task-v9-聚合状态片段)。

### 默认选择与后续性能策略

默认开启基于语义和状态能力的部分聚合选择；资格不满足时继续原完整聚合，而非拒绝查询。该资格判断不是性能自动退避。显式关闭 `--state-aggregates` 后仍保留完整输入域、Hash/Gather 准备及正常图校验。求值域闭合、类型和状态签名等正确性要求不随开关取消，候选构造后的真实绑定或校验错误仍向上传播，不捕获后换算法。

当前不以分组基数、输入行数、压缩率、状态宽度或成本模型抑制合法部分聚合。高基数分组可能几乎不减少行数，即使 Shuffle 字节减少，状态编码/解码、局部 Hash 和合并仍可能产生更大成本，默认开启不承诺每条 SQL 都加速。后续设计运行时低压缩率退避、内存压力下的策略切换，以及基于基数、状态宽度和传输成本的 CBO；需明确采样、切换时机及已经输出状态的合并合同，当前均未实现，也不修改 DuckDB 既有内存治理或 spill。

源码依据为 Spark v4.0.1 `AggUtils.planAggregateWithoutDistinct` 的 Partial/Final 和完整分组分布要求、`PlannerSuite` 的 count/mixed partial aggregation 断言；状态执行复用固定 DuckDB v2.0.0 的 EXPORT_STATE/combine_aggr/finalize，并阅读 count/sum 状态及 combine overflow 测试。普通非 DISTINCT 路径采用 Partial → 按完整分组键的一次 Shuffle（全局聚合为 Gather）→ Final；Final 原生片段执行 `finalize(combine_aggr(state))`，不再物化单独 Merge 输出。保留本项目原生状态 I/O 和 Attempt 选择，保留未准入的 DISTINCT/FILTER/顺序聚合完整执行，不迁移 Spark DISTINCT 算法或运行上游测试。

标量状态 I/O 的源码依据为固定 DuckDB v2.0.0（源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `count.cpp::GetCountStateType`、`vector.cpp::Vector::Reinterpret`、`parquet_extension.cpp` 的 `kv_metadata` 绑定，以及 `test/sql/copy/parquet/kv_metadata.test`、`kv_metadata_null.test`。采用原生列缓冲区引用和 Parquet footer 元数据，保留既有任务失败、取消、输出指纹及选中 Attempt 发布合同。对比 Spark v3.5.2 的 `Count.scala`（LongType buffer）与 `UnsafeRowSerializer.scala`（已有行字节传输），仅采用避免逐状态通用对象编码的原则，不移植 JVM 布局或聚合实现。native-4 的正确性与性能须由对应构建的运行报告确认；此前 native-3 的正确性与性能数据不能作为 native-4 的验证结论。

## FILTER、去重及权限

FILTER 保留组域，只将满足谓词的行计入聚合；参数表达式的求值由固定 DuckDB 决定，被过滤行中的可失败参数仍可能报错。多参数 DISTINCT 按完整参数向量去重，REGR_AVGX/AVGY 保留 PG 整对 DISTINCT 域。窗口 FILTER 由同一原生内核执行，不要求前端转换为 CASE；窗口 DISTINCT 的准入仍按[能力矩阵](../development/capabilities.md)核对。窗口与帧边界见[SQL 转换契约](sql-foundations.md#window-filter-case)。

降低到其他内置函数后仍保留原 SQL 函数 EXECUTE 权限，不要求用户取得仅用于实现的函数权限。PG 类型与已采用结果差异见[差异清单](type-semantics-differences.md)。

聚合、HAVING 与状态降低的职责见[SQL 转换契约](sql-foundations.md#分组聚合与-filter)，不以历史实验的图形或版本限制当前实现。
