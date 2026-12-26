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

### DECIMAL AVG 的绑定与求值

PG 查询进入 Catalyst 时，对稳定、普通的 DECIMAL `AVG`，无分组聚合或同一分组聚合已有相同参数的普通 `SUM` / `COUNT` 时，先绑定这两个原生聚合，再用 DuckDB 的 DOUBLE 转换和除法求值。除法使用最终聚合结果。空输入和全 NULL 输入的 SUM 为 NULL，整个表达式仍返回 NULL。DISTINCT、FILTER、窗口和显式分组集沿原生 AVG 路径，禁用 `aggregate_function_rewriter` 时也保留原路径。

依据固定 DuckDB v2.0.0 的 `aggregate_function_rewriter.cpp::AvgRewriteRule`、聚合匹配器及 `avg_rewrite_profitability.test`。本边界覆盖 DECIMAL 输入及同参数的分组状态复用；DuckDB 还可以借助关系统计证明不同非空参数的 COUNT 可复用。

### COUNT 状态最终化的非空证明

统计驱动的固定 DuckDB 部分聚合下推可能把 Join 后的 `count_star` 改写为 `EXPORT_STATE → combine_aggr → finalize`，其中双侧下推的 `combine_aggr` 另接对侧计数作为重数。LP→PP 对普通与闭合区域使用同一证明：完整原生状态类型必须与固定内核生成的内置 `count_star` 状态身份一致；真实导出/合并回调建立有效状态，内置最终化函数身份及输入非空证明共同确定 BIGINT NOT NULL。最终化函数匹配当前 DuckDB 系统目录中的定义和执行回调类型；可提取函数指针时还比较指针。Apple Silicon 的 DuckDB 动态库隐藏 RTTI 时，使用目录定义和库内回调类型；固定内核的 `BindAggregateState` 保留该定义的执行回调。证明跨直接别名传递，不能穿过未证明的多输入节点或外连接的 NULL 扩展；NULL 状态最终化仍为 NULL。其他状态签名和可空聚合结果不借用该证明，公开 Schema 的 NOT NULL 声明不能自行成为依据。状态聚合关闭时仍保留合法完整聚合路径。

依据实际读取的 DuckDB **v2.0.0** `partial_aggregate_pushdown.cpp::TryDoubleEagerPushdown/TryPushdownAggregate`、`aggregate_export.cpp::SetStateExport/CombineAggrFinalize/AggregateStateFinalize` 和 `count.cpp`：采用原生状态身份与 NULL 语义，仅补充物理输出证明，不改变内核改写、计算、状态编码或调度。对照了上游 `test_count_star.test` 和 `statistics_count_not_null_join_pruning.test`，未运行上游套件。仓库 `native_count_nullability` 覆盖生产来源统计触发的改写、双 Worker 精确重复计数、状态聚合开关及可空结果/同名回调反例；`cluster_service_cli` 覆盖真实 Explain 入口。

## partial/merge 与验收

只有实现了正确状态及合并契约的函数才能拆分。平均数不能直接相加；DISTINCT 需要完整去重域，统计最终标量不能充当局部状态。多键合并须保留全部键和正确状态偏移。

SUM 的声明精度和底层累加器范围在局部及合并处验收；局部已经溢出不能因其他分区抵消而变成成功。COUNT 合并与 BIGINT 范围受检，空计数经 COALESCE 归零。错误不被 HAVING/输出投影/TopK 短路隐藏。

独立验收边界在当前 Worker 任务内实现，不以额外切 Stage 代替。失败或未选中 Attempt 的贡献不能累加，固定来源不随重试或 HAVING 改变。

### 原生规划的状态路径

`state_aggregates` 默认开启，按原生状态类型、combine 及导入/导出回调和受支持存储布局证明选择
DuckDB `EXPORT_STATE`、`combine_aggr`、`finalize`；不依赖函数名白名单。FILTER 保留在局部调用，
DISTINCT 先建立完整去重域。AVG 合并原生 count/sum 状态，不平均分区均值；缺少可合并状态、
有序聚合或不支持的存储布局仍按原完整组合同规划。无分组键的完整聚合须通过 [Stage 生成前的单任务检查](../design/planning/compilation.md#stage-生成前的单任务检查)。只有分组键的普通 GROUP BY 使用局部分组后完整组归并，
不虚构状态。Final 在一个原生管道中合并并最终化，无独立 Merge 物化边界。

局部状态在计算中保持原生列批次，仅在 Shuffle 存储边界适配列布局；Task 切分不增加通用编解码层。可无损写入 Parquet 的已准入标量状态（含原生 VARCHAR/BLOB）直接使用底层列类型（例如 COUNT 的 BIGINT），通过 Vector 引用恢复状态类型，不逐行创建单值 Vector、BinarySerializer 或字符串信封。文件 footer 的 `lemo.native_io.v1` 保存固定构建和完整原生类型，输入适配器在投影前逐文件校验函数/参数/类型身份；普通 BIGINT 或其他函数的同宽状态不能冒充 COUNT 状态。NULL 沿原列 validity 传递。 Partial导出状态列保守允许NULL；不能因存储类型是BLOB就推导非空，原生BLOB MIN/MAX的空/全NULL状态本身可以是NULL。最终业务COUNT等结果的非空证明独立于私有状态列。

顶层 HUGEINT（含底层类型为 HUGEINT 的聚合状态）在 Task I/O 使用 UUID 作为内部固定 16 字节载体，按 Vector 引用交接；业务计算仍为 HUGEINT，不插入 SQL UUID cast 或自定义函数。UUID 仅描述文件中的存储布局，完整原生类型仍在 footer 逐文件校验，业务 UUID 不能冒充 HUGEINT。NULL 和选择向量随缓冲区保留。

UHUGEINT 在 Task I/O 也使用 UUID 固定列载体，但 UINT128 与 UUID 的 C++ 对象类型不同：先在局部 Vector 引用上 Flatten，再按批次复制 16 字节对象表示和 validity，不作有符号数值转换；平坦输入一次数据复制，常量或字典输入还有展平成本，不称为零拷贝。支持的 STRUCT（包括该形态聚合状态）在 Task I/O 递归使用 DuckDB 原生嵌套列；普通叶子引用向量，HUGEINT/UHUGEINT 叶子递归使用上述载体。每层容器独立建立并保留父 validity；父 NULL 下的后代有效位在输出 I/O 视图中规范为 NULL，保证写前和读回的 Hash 同值共同定位。需要屏蔽有效位的叶子通过原生向量 Copy 获得独立缓冲区，不修改借用输入。容器建立、NULL 掩码和必要复制仍有成本，不能称为全路径零拷贝。空 STRUCT、不支持的叶子或超出深度/节点限制的私有树明确拒绝列式交接，不提供逐值 BLOB 回退。部分聚合在构造阶段前核对导出状态的存储能力，不满足时保持完整组聚合；绑定及正确性错误仍向上传播。计算片段不注册或插入自定义 pack/unpack 函数，遵循[单机计算边界](../design/README.md#cpp-spark-target)；聚合、combine/finalize、内存和 spill 仍由 DuckDB 原生执行。文件元数据写入已有中间 Parquet，不新增本地旁路文件。局部状态只进入既有选中 Attempt 的输出链，
重算和最终合并不获得另一份输出选择权威。HAVING/最终投影在状态合并和 finalize 之后执行。
空输入、NULL、数值边界及失败重算的实际证据见
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)，状态协议见
[Task v9](protocols/task.md#task-v9-聚合状态片段)。

### 默认选择与后续性能策略

默认按语义和状态能力选择部分聚合。资格不满足时，完整聚合后备须通过[单任务准入检查](../design/planning/compilation.md#stage-生成前的单任务检查)。关闭状态聚合后仍保留完整输入域、Hash/Gather 准备及正常图校验。求值域闭合、类型和状态签名等正确性要求不随开关取消，候选构造后的真实绑定或校验错误仍向上传播，不捕获后换算法。

[读规划配置](../../modules/query/integration/src/native_read_planning.cpp)将 `--query-state-aggregates-enabled` 传给 [Aggregation 策略](../../modules/query/execution/src/spark_strategies.cpp)。判断关闭开关后的计划形状时，需要区分三种输入。

- 无 DISTINCT 且有聚合调用时，[AggUtils](../../modules/query/execution/src/aggregate/agg_utils.cpp) 在关闭状态聚合后构造 Complete。普通分组仍要求相同分组键的数据聚齐，全局聚合要求 AllTuples。
- 只有分组键、没有聚合调用时，关闭开关仍保留局部分组和最终归并。[AggUtils 测试](../../modules/query/execution/tests/agg_utils_test.cpp)对照了这两种情况及全局 Complete 的分布要求。
- 单个 DISTINCT 参数集合走独立的分阶段规划。若仍有多个不同的 DISTINCT 参数集合，策略要求先完成 RewriteDistinctAggregates。不能从开关值推断所有聚合都变成一次 Complete。

[普通 CTE 的分支合并](spark-plan.md#merge-cte-aggregates)由独立的 `merge-cte-aggregates` 规则控制，先于物理聚合选型。

当前不以分组基数、输入行数、压缩率、状态宽度或成本模型抑制合法部分聚合。高基数分组可能几乎不减少行数，即使 Shuffle 字节减少，状态编码/解码、局部 Hash 和合并仍可能产生更大成本，默认开启不承诺每条 SQL 都加速。后续设计运行时低压缩率退避、内存压力下的策略切换，以及基于基数、状态宽度和传输成本的 CBO；需明确采样、切换时机及已经输出状态的合并合同，当前均未实现，也不修改 DuckDB 既有内存治理或 spill。

源码依据为 Spark v4.0.1 `AggUtils.planAggregateWithoutDistinct` 的 Partial/Final 和完整分组分布要求、`PlannerSuite` 的 count/mixed partial aggregation 断言；状态执行复用固定 DuckDB v2.0.0 的 EXPORT_STATE/combine_aggr/finalize，并阅读 count/sum 状态及 combine overflow 测试。普通非 DISTINCT 路径采用 Partial → 按完整分组键的一次 Shuffle（全局聚合为 Gather）→ Final；无键 `PartialAggregate` 只产生局部状态，不要求输入分组键已经 Hash 共置；状态布局及真实字段 lineage 仍须校验，下游 Final/完整聚合单独证明其分布要求。带键的 Partial Join 程序继续核对其真实 Hash 输入域；Final 原生片段执行 `finalize(combine_aggr(state))`，不再物化单独 Merge 输出。普通路径沿用本项目的原生状态 I/O 和 Attempt 选择。单个 DISTINCT 键集合与普通聚合混用走 [HashAggregate 四阶段原生资格](spark-plan.md#hash-aggregate-exec)。上游测试未运行。

标量状态 I/O 的源码依据为固定 DuckDB v2.0.0（源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `count.cpp::GetCountStateType`、`vector.cpp::Vector::Reinterpret`、`parquet_extension.cpp` 的 `kv_metadata` 绑定，以及 `test/sql/copy/parquet/kv_metadata.test`、`kv_metadata_null.test`。采用原生列缓冲区引用和 Parquet footer 元数据，保留既有任务失败、取消、输出指纹及选中 Attempt 发布合同。对比 Spark v3.5.2 的 `Count.scala`（LongType buffer）与 `UnsafeRowSerializer.scala`（已有行字节传输），仅采用避免逐状态通用对象编码的原则，不移植 JVM 布局或聚合实现。当前列批次、跨实例与真实文件读写的验证入口为 `native_state_codec`；分布式状态合并由 `native_physical_aggregate_states` 和 `native_physical_aggregate_finalize` 覆盖，性能须独立测量。

HUGEINT 的固定宽度路径实际读取了固定 DuckDB v2.0.0 的 `column_writer.cpp`（UUID 使用 `StandardColumnWriter<hugeint_t, ...>`）、`writer/parquet_write_operators.hpp::ParquetUUIDOperator`、`reader/uuid_column_reader.hpp::UUIDValueConversion` 和 `uuid.cpp::BaseUUID::ToBlob/FromBlob`：16 字节写读的字节序与最高位变换互逆，覆盖完整 128 位。还核对 `Vector::Reinterpret` 的同尺寸检查与 dictionary 处理，以及 `test/sql/copy/parquet/writer/parquet_write_uuid.test` 的 NULL、重复、最高位边界和全 1 值、`test/parquet/delta_encoding/delta_byte_array_uuid.test` 的固定长度列读取。采用现有列 I/O 和 Vector 引用，未修改 DuckDB 源码或聚合内核，未运行上游测试。可无损映射的均值/求和 STRUCT 状态现递归使用原生嵌套列。UHUGEINT 路径另核对 `hugeint.hpp`、`uhugeint.hpp` 的字段布局及 `vector.cpp::Flatten`、`flat_vector.cpp::StandardVectorBuffer::Flatten/FlattenSliceInternal`、`validity_mask.hpp::Copy`。采用公开向量展平与有效位复制；跨 UINT128/INT128 的整批对象表示复制是本项目 I/O 适配，上游未找到直接 UHUGEINT→UUID 的零拷贝示例。编译期约束平凡可复制、标准布局、16 字节和字段偏移，避免类型别名访问。

UUID 载体只需要保证相同 HUGEINT/UHUGEINT 值（包括 NULL）共同定位：相同原生位模式得到相同 UUID 存储值并使用同一 UUID Hash；不承诺 Hash 数值等于旧 BLOB 或原生整数 Hash。物理 Hash 合同记录实际 UUID 存储类型，同时完整比较域仍绑定完整原生类型与固定构建；不与业务 UUID 交换身份，不新增排序保证。构建标识为 `lemo-native-13`，禁止混用其他构建的文件、布局和执行片段。

<a id="native-io-performance-audit"></a>
## 原生 I/O 与计算适配的性能核对

本节按源码核对现有适配成本，不是新的性能测量。遵循[单机 engine 边界](../design/README.md#single-engine-execution-boundary)；保留正确性检查不等于允许无限增加逐行开销。

| 路径 | 当前事实 | 边界与后续方向 |
|---|---|---|
| `state.cpp::encode_native_boundary/decode_boundary` 的固定标量状态 | 按底层列类型传输，引用 Vector；没有逐状态 BinarySerializer | 保持此路径，文件级完整状态/构建签名不可省略 |
| 同一适配器的顶层 HUGEINT | 原生 INT128 缓冲区引用为 UUID 列，经现有 Parquet 固定 16 字节路径交接；没有逐值 Vector/BinarySerializer/字符串信封 | 真实类型由文件元数据证明，保留 NativeValue/AggregateState 角色；不提供业务 UUID、排序或公共宽整数能力 |
| 同一适配器的顶层 UHUGEINT | Task I/O 整批固定 16 字节复制为 UUID，恢复时反向批量复制；非平坦输入需展平 | 无逐值信封，仍有数据复制成本 |
| 同一适配器的可映射 STRUCT | 独立容器与父 validity，递归引用/批量适配叶子；父 NULL 时必要的原生向量复制和有效位屏蔽 | 不注入计算算子；Task41 与完整类型/构建校验 |
| 不支持的私有状态/STRUCT 布局 | 明确拒绝；已删除逐值单值 Vector、BinarySerializer/Deserializer 和 BLOB 信封回退 | 可选部分聚合能力不足时保留完整组聚合，不以逐值 serde 扩充类型能力 |
| `range.cpp::route_native_range_batch` | Shuffle Writer 消费原生数据/边界列，以 UnifiedVectorFormat 按批读取选择向量和有效位；数值和 UUID 读类型缓冲区，文本/BLOB 借用字节，无逐值 Value/字符串转换 | 桶号由 Writer 产生，不注册 DuckDB 标量函数；仍需逐元素选择分区，非全路径零拷贝。范围与上游差异见 [RangeSort](../work-items/native-range-sort.md) |
| 私有列 Parquet 输入 | 直接委托固定 Parquet global/local/scan，批次类型恢复仍在真实输入边界；无第二个数据查询及串行共享取批次游标 | 保留文件完整身份预检、安全类型过滤与范围谓词；未转发全部统计或复杂过滤回调 |
| 共享分支与 Range 边界统计 | 同一 Task 原生 CTE 对多个 Shuffle 输出只生产一次；每分区 MIN/MAX 后只 Gather 两列摘要 | Range 全局统计屏障仍需保留原求值数据供路由重放，不承诺无缓冲 |
| [`count_compat_arguments`](../../modules/query/native_planning/src/query/query.cpp#L101) 的原生比较键 | 多参数 DISTINCT 使用固定 DuckDB `create_sort_key` 联合去重；原有全部参数非 NULL 的 FILTER 保留。原 `struct_pack` 是语义构造，也作为独立 oracle，不是传输 codec | 比较键是计算值，沿既有标量列交接；不扩大私有 STRUCT/浮点协议，不宣称性能收益。本地成本和证据边界见下文 |
| `fragment.cpp` 的计划载荷、`exchange_reuse.cpp` 的签名编码 | 编译/交接层序列化计划或表达式身份，不是逐数据行 pack/unpack | 与数据热路径区分；缓存和共享仍须保留绑定、来源和版本围栏 |

多参数 COUNT/REGR_COUNT 的 DISTINCT 先构造原生 `create_sort_key(arg1, ASC NULLS FIRST, …)`，避免把含浮点字段的私有 STRUCT 送到当前明确不支持它的分布边界。固定类型上的键保留联合相等关系；已有非 NULL 参数 FILTER 仍决定 COUNT 是否接纳该元组，交换仍使用既有普通标量列，未添加通用行编码器。原生键有构造和分配成本，不把本次正确性修复称作去除数据转换或性能优化。

源码核对基线为 DuckDB 2.0.0 的 `create_sort_key.cpp::CreateSortKeyBind/CreateSortKeyInternal`、`radix.hpp::EncodeFloat/EncodeDouble` 及 `create_sort_key.test`、`create_sort_key_blob_escapes.test`；未运行上游套件。`native_analysis` 比较原生 STRUCT 联合去重与比较键，覆盖 NaN、正负零、无穷、NULL 及 BLOB 字段分界；`pg_native_query_counts` 使用原生 STRUCT oracle 验证生产多参数 DISTINCT。测试专用 `LEMO_COUNT_KEY_COST_PROBE=1` 在同一私有 DuckDB、单线程、10 万预置 DOUBLE 元组/1.7 万 distinct 上，分开 R0 与交替顺序 R1–R3，记录两种原生查询的 parse/plan/execute/fetch 墙钟；不包含准备、Shuffle、PG 或分布式执行。未归档的本机计时不作为当前收益或容量依据。

当前生产源码没有注册 `lemo_native_state_pack_v1/unpack_v1` 或 `lemo_native_value_pack_v1/unpack_v1`；测试中的旧函数拒绝断言不代表生产仍存在这些函数。普通 Parquet 写出、Shuffle 文件打包与 PG 结果编码属于各自实际交接边界，不能仅因出现 encode/decode 就移除，也不能借此把编码塞回原生计算图。

本节的成本判断仅来自上述路径的静态核对，未测量每条剩余适配的独占 CPU 成本，未审计 DuckDB 全部原生内部函数；不据此声称所有逐行开销已经消除。Range 已改为 Shuffle 边界批次路由，独占 CPU 与端到端收益仍需独立测量；默认部分聚合的低压缩率退避与 CBO 仍按前节保留为后续设计。分类型实现顺序、源码入口和验证缺口见[状态 I/O 接续方案](../work-items/native-state-io-columnar.md)。

私有列身份在固定输入绑定时按文件验证一次；线程局部 Decoder 只从已验证完整类型布局投影列，不重复序列化/反序列化元信息。输出批次的类型与 NOT NULL 合同由 Parquet Writer 单点校验，片段外层不重复扫描；原生类型适配、NULL 检查及错误/取消仍保留。

STRUCT 容器使用固定 DuckDB 2.0.0 `VectorStructBuffer(vector<Vector>, capacity_t)` 直接接收适配子列，不先按完整类型/行数分配所有叶缓冲再替换。已核对 `Vector::Initialize`、两种 `VectorStructBuffer` 构造器及现有 STRUCT/NULL 合同；无父 NULL 掩码的普通叶列保持借用，UINT128 转换与父 NULL 下的叶有效位规范化仍按原规则复制。`native_state_codec` 增加 32 列×2048 行的输入/编码/恢复叶指针与值检查，并保留嵌套、字典、父 NULL 和跨批次验证；不据此宣称端到端 CPU 或 RSS 收益。

## FILTER、去重及权限

FILTER 保留组域，只将满足谓词的行计入聚合；参数表达式的求值由固定 DuckDB 决定，被过滤行中的可失败参数仍可能报错。多参数 DISTINCT 按完整参数向量去重，REGR_AVGX/AVGY 保留 PG 整对 DISTINCT 域。窗口 FILTER 由同一原生内核执行，不要求前端转换为 CASE；窗口 DISTINCT 的准入仍按[能力矩阵](../development/capabilities.md)核对。窗口与帧边界见[SQL 转换契约](sql-foundations.md#window-filter-case)。

降低到其他内置函数后仍保留原 SQL 函数 EXECUTE 权限，不要求用户取得仅用于实现的函数权限。PG 类型与已采用结果差异见[差异清单](type-semantics-differences.md)。

聚合、HAVING 与状态降低的职责见[SQL 转换契约](sql-foundations.md#分组聚合与-filter)，不以历史实验的图形或版本限制当前实现。

STRUCT 的源码依据为固定 DuckDB v2.0.0 的 `struct_vector.hpp/cpp`、`StructColumnWriter::Prepare/Write/FinalizeSchema`、`StructColumnReader::Read`、`vector_hash.cpp::StructLoopHash`，以及 `writer/write_struct.test` 和 `writer/parquet_empty_struct.test`。采用原生子列读写与父层 definition levels，不修改引擎内核。`StructLoopHash` 递归读取子列，因此 I/O 输出规范父 NULL 下的后代有效位；NULL STRUCT 与字段全部 NULL 的 STRUCT 可以 Hash 碰撞，但仍须保留不同的原生值。内部 Schema 增加受限递归描述，公共 Schema 继续拒绝该类型；见 [Task41](protocols/task.md#task41-internal-struct)。上述为源码依据，未执行上游测试；项目验证范围见原生状态路径及实际 runner 报告。

VARCHAR/BLOB 状态准入复用原生列引用及字符串堆生命周期；BLOB 仅表示状态本身的原生二进制值，不提供通用 BLOB/LIST 状态信封。字符串MIN/MAX状态和顺序敏感窗口的源码依据及回退边界见[无界帧排除与有序状态](../design/planning/windows.md#无界聚合帧的排除与有序状态)。

### 已有入口的标量状态布局核查

BLOB MIN/MAX 的导出状态保持 BLOB 列类型，现与 VARCHAR 一样经过已有 `Vector::Reinterpret` 引用及完整状态身份元数据校验，不插入 CAST、传输函数或逐值编解码。资格仍先检查原生完整状态类型、combine 与成对 import/export 回调；本次只补底层 BLOB 列布局准入，不扩大公开函数、排序键或查询协议。状态导入、长二进制值分配及合并继续由 DuckDB 管理，失败、取消、重算仍使用既有 Task/Attempt 合同。

源码依据为固定 DuckDB **v2.0.0** `src/function/aggregate/distributive/minmax.cpp::MinMaxStringState/GetMinMaxOperator/StringMinMaxBase::Combine/Finalize`：`StateString<StateReturnType>` 保留 BLOB 返回类型，按原生字符串物理布局处理二进制值，空状态忽略、目标未设置时复制源。另读取 `aggregate_state_serialization.cpp::DeserializeField` 的 PRIMITIVE/OWNED 字符串分配与 NULL 分支，以及 `minmax_export_state.test` 的 BLOB 类型、空输入、全 NULL、长值和所有类型导出/导入对照。采用原生状态列与所有权机制，未迁移内核实现或引入新恢复机制，未执行上游测试。

逐项比对当前公开 `native_aggregate_contract`、`decode_duckdb_type` 与状态存储准入：整型、无符号整型、浮点、DECIMAL、BOOLEAN、DATE/TIME/TIMESTAMP/TIMESTAMPTZ、UUID、VARCHAR/BLOB 的标量列均已有对应分支；HUGEINT/UHUGEINT 与受支持 STRUCT 继续沿既有专用列路径。原比对遗漏了PhysicalColumn的AggregateState角色校验：其白名单缺少VARCHAR，导致MIN/MAX字符串状态在实际分阶段规划时拒绝，已补齐该分支；原生状态别名仍须先降为普通列存储，状态角色不能作Hash或排序键。此准入不证明所有函数/类型绑定都提供可合并状态。INTERVAL、BIT、额外时间精度、LIST/MAP/ARRAY 不是当前公开标量入口，不在本次扩展；残留 DISTINCT、参数内排序缓冲及缺少回调的调用继续完整聚合。

`native_state_codec`夹具覆盖 BLOB MIN/MAX 的内嵌 NUL、非 UTF-8、非内联长值、NULL/全 NULL/空输入、生产者销毁后跨实例恢复和 BLOB/VARCHAR 身份混用拒绝；实际Partial/Shuffle/Final还由聚合状态流水线覆盖VARCHAR长值、多文件/重复输入、NULL组、空/全NULL、开关回退及PG聚合入口；执行结果以对应runner报告为准，不据夹具存在宣称已验证全部函数，也没有生产性能结论。

## 聚合描述与兼容映射依据

聚合描述独立保存函数、参数、DISTINCT 和 FILTER，builder 构造原生 FunctionExpression，不以函数名后缀编码语义。Binder 决定类型与嵌套合法性；最终 CAST 保留在原表达式位置，不按 PG nominal NUMERIC 提前窄化中间值。完整域、状态与 partial 资格取决于实际优化图和原生能力：DISTINCT 先完整去重后产生的 plain 聚合仍可合格，不能仅因原 SQL 含 DISTINCT 禁止所有 partial；也不能按函数名猜可合并状态。

既有 DuckDB 2.0.0 依据为 `function_expression.hpp`、`bind_aggregate_expression.cpp`、`bound_aggregate_expression.cpp` 的参数/BOOLEAN filter/DISTINCT/状态编码，以及 `multi_stage_aggregate_rewriter.cpp::CreateDistinctBranch/CreateFinalAggregate` 的共享输入、完整去重和后继普通聚合改写。相关测试为 `test_covar.test/test_stddev.test/test_corr`、aggregate state export 测试及 `distinct_aggregate_rewrite.test`。PG 17.4 `primnodes.h/parse_agg.c` 保留 Aggref 原 OID、参数与权限依赖；Binder 与 DuckDB 负责本地计算，不复制 PG 聚合内核。统计的 NULL、NaN、有限值容差及分母须分别验证，不由源码或状态函数存在推导运行验收。

多参数 COUNT 的兼容构造须附每个参数 IS NOT NULL 条件，并与原 FILTER 组合；DISTINCT 使用原生 `create_sort_key` 形成联合去重键，具名 STRUCT 元组比较用于验证联合相等语义。去重键不能替代逐参数的非 NULL 条件，FILTER 也不能下推为丢失整组的 WHERE。REGR_COUNT 使用 BIGINT COUNT 兼容映射：PG 17.4 公开 int8，而固定 DuckDB 2.0.0 `regr_count.cpp` 使用 uint64 状态却返回 UINTEGER，超 UINT32 的原生 finalize 会报错，事后 CAST 不能扩大该计数域。依据包括 `count.cpp`、`combine_aggr_count_overflow.test`、`struct_pack.cpp`、`distinct_aggregate_data.cpp` 和 PG `pg_proc.dat/FUNC_MAX_ARGS`。当前参数上限及版本准入归[查询协议](protocols/frontend-master.md#原生-count-参数向量与-bigint-兼容)，不据小数据测试宣称四十亿行容量已验证；内部 STRUCT 的交接继续遵守现行内部类型合同。以上归位既有源码依据，未重新运行上游测试。

CollectMetrics 的物理翻译、原生状态资格与 Task103 完成回执见[指标包合同](spark-aqe.md#collect-metrics-translation-design)。本包实现/断言已写入，未编译或运行验证；保持原业务输出、Shuffle 和 Attempt 选择合同。

显式 Spark 读链的完整分组表达式身份、源提取规则与 Partial/Final/Distinct 消费者核对归 [B02 owner](catalyst-rules.md#optimizer-basic-sql-closure)；该入口接续未编译或运行，不扩大本页原生状态/类型资格。
