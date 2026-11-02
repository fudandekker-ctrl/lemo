# 优化器统计信息清单与缺失策略

本页维护统计信息的含义、获取成本及使用规则。层次职责见[数据描述](../design/data-description.md#来源统计与中间关系估计)，来源操作见[扫描规划](scan-planning.md#显式来源列统计)，采集边界变更见[删除主动扫描记录](../work-items/remove-scan-statistics-20261029.md)，原采集策略证据见[工作项](../work-items/statistics-information-policy.md)。

旧自有关系估计器及其测试链已删除；本页的信息单位、来源采集与校验仍适用，涉及旧传播或成本模型的条目仅是规划信息需求，不表示当前原生规划已消费它们。

## 信息清单

| 指标 | 含义及默认获取 | 获取不到时 |
|---|---|---|
| rows | 固定文件袋行数；本地 Parquet footer，保留重复文件重数 | 独立 rows_known=false；不是零行 |
| stored bytes | 压缩存储字节；本地文件元数据，可按袋累加 | 独立 data_bytes_known=false；不是零字节 |
| NULL count | 按字段 ID/类型绑定的 NULL 行数；各行组均有合法计数才累加 | not-in-metadata / incomplete-metadata；缺项不能当作 NULL0 |
| min/max | 支持有符号整数、窄无符号整数及有限 DATE；完整行组覆盖的包含范围 | 缺失、非法、无限日期或不支持类型均未知；极值精确标记与包含范围分开 |
| NDV | 不含 NULL 的全袋不同值数；仅单个完整列块的合法可选值，或空/全NULL→0、已知非NULL且单点范围→1 | 多文件/行组 NDV 不能相加；一般精确 NDV requires-scan |
| 平均有效载荷宽度 | 非 NULL VARCHAR 的 UTF-8 / BLOB 字节平均值；默认未知 | requires-scan，不以压缩列块大小除行数代替 |
| 定长字段宽度 | 规划类型模型，origin=type-model；不是实测内存 | 不支持类型不建立额外精确事实 |
| logical bytes | 行数乘 NULL 标记和非NULL有效载荷的模型估计 | 变长宽度缺失时未知；已证明全NULL/空输入除外；溢出未知 |
| 单列常见值频率 | 合法已有来源统计提供的有符号整数频率；每列最多16项，每来源最多16列，NULL另计 | 缺失保持未知，沿原NDV估计回退 |
| 直方图、联合NDV、相关性、可合并sketch | 当前未实现 | 未知，不假装存在均匀实测分布 |
| DuckDB Hash表内存、CPU/I/O成本 | 当前未实现 | 不能把压缩字节或有效载荷当作内存保证 |
| AQE实际输出规模 | 既有有效 Attempt 输出的 rows/bytes | 沿现有输出验收和候选回退；不提供 Shuffle 列统计 |

## 原生物理计划的统计交接

`PhysicalPlan::estimates()` 按当前计划的 `OutputRef` 保存可选规模信息。Source 从固定 `TableDefinition.statistics` 读取独立已知的 rows 与 stored bytes；`stored_bytes` 始终表示整个固定来源袋，重复文件不在桥接层去重。没有统计不生成零值，来源列裁剪不改变来源行数。

Source 列裁剪和普通 Filter/Project 参照 Spark **v4.0.1** `SizeInBytesOnlyStatsPlanVisitor.visitUnaryNode` 与 `EstimationUtils.getSizePerRow`：以八字节通用行开销和类型宽度比例传递 `bytes` 估计，最小为一；这不是 logical bytes、实际传输或 Hash 内存保证。已有合法 VARCHAR/BLOB `average_width` 优先于类型默认宽度，字符串按 Spark 增加 12 字节对象开销；没有平均长度时 VARCHAR 使用 20、BLOB 使用 100。LIST/MAP 按一个元素/键值对、STRUCT 按字段和估计；DuckDB 固定 ARRAY 按已知元素数，UUID/无符号数/Time/INTERVAL 按本项目类型适配。默认长度不是实测列统计，不写回来源 `ColumnStatistics`。直接字段投影保留平均长度，表达式生成的新 ValueId 不继承输入字段平均长度。

估计的回退顺序为：已有输入 bytes 按模型行宽比例折算；bytes 缺失但来源精确 rows 已知时，用 rows 乘投影后模型行宽（不填充 stored_bytes）；类型仍未覆盖时，纯字段子集/重排可保留未折算输入 bytes，新表达式或重复扩展保持未知；缺输入或算术溢出保持未知。Filter 不估计选择率，清除精确 rows，只保留 row_upper。Project 不改变行数。Semi/Anti Join 参照 Spark `visitJoin`，沿保留侧按输出列折算规模、保留行数上界，不声称所有输入行均匹配；包括 DuckDB 优化后的右侧保留实现。NDV、列分布及普通 Join/聚合/Union 的一般规模尚未传播。

估计随 clone、必要准备保留；替换物理节点会使既有估计失效，必须重新建立。插入的 Exchange/Sort 不自动获得来源估计。统计不参与分布满足证明，不传入 Worker 协议，也不向 DuckDB Binder 声称零行。自动广播选择按可选估计 bytes 逐侧生成候选；默认开启，未知侧不参与。选择规则、阈值、显式优先与未应用物理改写的边界统一见[选择合同](optimizer-framework.md#初始自动广播的选择合同)。

源码对照：Spark v4.0.1 的 [size-only visitor](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/SizeInBytesOnlyStatsPlanVisitor.scala)、[EstimationUtils](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/EstimationUtils.scala) 及 `BasicStatsEstimationSuite` 的统计模型；未运行上游测试，不表示完整统计估计器或自动广播执行转换已迁移。

## 广播判断的字节口径

当前 `PhysicalEstimate::bytes` 是初始策略的 size-only 估计，不是统一的解码字节、传输字节或 Hash 表内存。沿实际调用链有两条来源，前者优先：

| 阶段 | bytes 的当前公式/来源 | 能说明什么 |
|---|---|---|
| 来源有 data_bytes | Parquet `file_size_bytes`，或固定来源已有存储大小；按完整 Schema 与扫描输出的模型行宽比例折算 | 以压缩存储为基底的裁列估计，不能解释为解码内存 |
| 来源缺 bytes、但 rows 已知 | `max(1, rows × 输出模型行宽)` | 基于类型和平均长度的行模型，含通用 8 字节行开销；不是 DuckDB 实测布局 |
| Filter/Project | 已有 bytes × 输出模型行宽 / 输入模型行宽；Filter 清除精确 rows，但不乘选择率 | 可能省列，不根据谓词缩减估计行数 |
| Semi/Anti | 沿保留侧按上述公式折算，保留行数上界 | 不把保留侧上界升级为实际输出规模 |
| 普通 Join/聚合/Union | 当前没有一般输出估计交接 | 后续消费者可能仅另一侧有可用 bytes，或两侧均未知 |

`stored_bytes` 始终保留完整固定来源袋的存储大小；裁列和 Filter 不把它改成中间输出大小。已有 bytes 优先意味着相同数据只改变统计可用性，就可能改变估计的基底：一百万行、两列 BIGINT 的行模型为 24000000 字节；若该来源实际压缩文件小于默认 10MiB，完整页脚统计和仅行数统计可能分别选择 Broadcast 和 Hash。这是当前策略的可复现口径差异，不自动证明广播更慢或会超内存。

广播选择只消费 Join 输入的 optional bytes，不读取 rows、stored_bytes 或已有分区；复制次数、Hash 表大小、运行内存预留均未进入选择。Worker 的 `logical exchange read bytes` 包含缓存命中，是消费量而非真实网络流量，亦不能反向当作解码大小。来源对象大小、估计值、实际中间文件大小与逻辑读取量必须分别报告。

受控入口、同一查询 Auto/强制 Shuffle 的隔离条件与保留证据见[选择对照方法](../testing/benchmarking.md#已有分区下的初始-join-选择对照)。不为补统计主动扫描来源，不在对照中改变优化算法。

## 获取边界

默认本地 Parquet 发现会读取页脚列统计，不读数据页、不做去重扫描。列统计最多256列，每个来源最多10000个列块元信息条目；预算不足放弃这次部分列事实、记录 budget-exceeded，保留已有行数/字节及已提供统计。重复路径保留袋重数，但同一文件页脚缓存复用。远程URI/不支持来源标记 unsupported-source，不自动远程采集。

不提供主动扫描数据补齐统计的 API 或 CLI 入口；页脚缺项保持未知。页脚收集不会覆盖合法已有来源统计。没有固定来源统计时不会凭空建立零行统计。本地文件仍须遵守不可变约定；核对Schema、行数和大小不构成事务快照或内容摘要。

每个可选指标独立保存来源（provided/parquet-footer/derived/type-model；兼容已有 full-scan 来源标签）和未知原因。rows_known 与 data_bytes_known 独立；兼容已有聚合初始化的默认 true 表示其数值已知，包括真实零。元信息非法、预算不足、未采集和不适用分别可辨；explain显示前四列的来源和原因。全NULL列没有均值/极值，不应伪造0平均宽度。

## 信息不全时的使用顺序

1. 先使用语义及有效事实建立证明，再使用点估计。exact、upper、estimated、unknown 分开；row_upper仅是证明的上界。
2. 没有NDV仍可用范围证明域外相等/范围过滤为空、两侧域不相交。NULL安全Join还须检查NULL匹配，不能套普通Join空证明。
3. 没有总行数仍可用精确NULL计数估计 IS NULL；NULL0可证明相应过滤为空/保留。AND只有部分条件已知时保留可证明子集上界，不冒充独立性点估计；OR缺项保留父上界。
4. 点估计仅在相关输入存在时使用均匀范围/NDV及独立性假设；Join中间结果的NDV上界可在均匀max-NDV模型中作为假设，输出仅标estimated，不升级为精确计数或证明。这些是假设，不能证明某个值实际存在。非NULL比例不能拿上界计数当实测分母/分子。
5. Project沿用直接字段事实；外连接先利用零匹配/空侧证明，再保守推导NULL扩展；单个直接分组字段可由精确NDV和NULL计数得到组数，即使输入总行数未知。
6. 变长宽度缺失使logical bytes未知；CBO Join顺序和候选比较不把upper行数当点估计。缺信息、溢出或预算不足保留原方案/Hash。现行自动广播使用 PhysicalPlan 的 size-only 字节估算，准入与阈值见[选择合同](optimizer-framework.md#初始自动广播的选择合同)；旧 fixed-source auto-mapjoin 策略已删除。扫描打包对未知本地大小可探测文件系统，未知远端对象单独分区。

依赖顺序是来源身份/Schema → 各指标独立可用性 → 关系证明/估计 → CBO策略与顺序 → AQE实际输出反馈。统计只影响策略，不证明分布满足，也不改变公共计划协议、Catalog持久化或Attempt输出权威。不为补齐信息追加业务数据扫描，也不要求所有指标同时存在。

当前估计模型的代表查询误差与框架交接缺口见[实测记录](../work-items/optimizer-framework-audit.md)；统计信息齐全不代表均匀/独立性假设成立。

## 单列常见值估计

来源统计值和校验继续保留，旧 BoundPlan 的常见值选择率传播、关系估计器及专属测试已删除。当前原生规划器不继承旧模型的估计能力；内核统计和 master Join 策略按各自的实际输入使用这些信息。`NativeFragmentSource` 仍只描述 identity/names/types；普通来源注册现将固定 `TableDefinition.statistics` 中 `rows_known=true` 的总行数交给当前连接的规划统计状态，由 `source_cardinality` 返回只有 estimated cardinality 的 NodeStatistics，不升级为 max/分布证明。缺失或 `rows_known=false` 保持未知，已知零与未知区分；同连接相同端口的已知估计冲突拒绝，Schema 重注册不清除估计，不同连接隔离。未增加 Source/Task wire 字段，不主动读取业务数据或补采统计。内核逻辑计划原有的缓存估计并非运行输入或快照权威。

本地常驻入口原已通过 `discover_parquet_table` 收集页脚行数并传入 fixed_sources；本轮修复的是注册规划代理时遗漏行数的交接。普通构造继续调用固定 DuckDB Planner::Optimize，不新增规则或 AQE。仅规划受控对照已确认：同一 owned Q64/Q72、Schema 和规则，只补总行数即消除原独立的人口属性/日期不等连接，原谓词附在等值 Join 上，过滤条件此前也已下压；它不代表所有查询仅总行数足够。来源统计触发 Q64 的原生 partial aggregate pushdown 后，LP→PP 通过通用状态 codec 和正常分布节点承接，不因内部状态强制 Single。行数交接改变既有优化形状后，Q14/Q17/Q29 又暴露 GroupingSets 根域和 HUGEINT 内部传输缺口；已沿正常 PP 及精确 codec 补齐。当前验证边界与逐查询证据见[物理计划](../design/physical-plan.md#内部宽整数与已展开-groupingsets)，不沿用旧制品的 96/99 或更早结果。历史算法依据见[单列常见值工作项](../work-items/common-value-statistics.md)，不作为当前运行证明。
