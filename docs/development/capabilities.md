# SQL 能力矩阵

本页维护正常 NativeQuery 入口的实现范围和限制。源码接通、测试场景存在和固定制品运行通过分别判断；各项核对基线和验证范围见对应条目及文末验证边界，不作为当前 HEAD 的重新验收。

设计见[总体架构](../design/README.md)，计算语义与兼容例外见[SQL 语义](../reference/sql-semantics.md)和[类型差异](../reference/type-semantics-differences.md)。签名未列出、类型组合或作用域未通过现有门禁的形态不能由相似能力自动开放。

不支持 [ScriptTransformation 外部脚本执行](../design/README.md#外部脚本执行边界)。

范围外：未接通的 Dataset 对象 API 执行节点及 JVM 对象聚合已移除，不再作为迁移补齐目标。普通表达式、[对象转换的逻辑描述](../reference/spark-plan.md#deserialize-codegen-definition)及 DuckDB 原生聚合继续保留。原移除记录只覆盖源码。

Python/Arrow UDTF 的分析回调、逻辑/物理 Eval 和执行后端接缝已移除。原生标量、已有 Generate 及通用 TABLE 参数/计划合法性合同保留，不据此承诺任意表函数或 Python UDTF 执行。

原生标量源码模型已收敛为 NativeScalarUDF → NativeScalarEval → NativeScalarEvalExec，共用既有 DuckDB Task 计算；Python eval type、Batch/Arrow 专属分支及类型分类插件已删除。参数预求值、嵌套依赖、确定性和结果身份校验保留；原接入记录仅覆盖源码，详见[原生标量执行](../reference/spark-plan.md#native-scalar-eval)。

<a id="duckdb-frontend"></a>
## DuckDB Frontend 默认读入口

支持单条 SELECT（含 WITH）或普通 EXPLAIN SELECT。来源为已注册或属于授权 schema 的固定快照表。类型受[公共标量映射](../design/types.md)及后端绑定约束。重复的输出列名按 DuckDB 规则添加 `_1`、`_2` 等后缀。含非 ASCII 字符的自动列名可能触发[后端别名解析限制](../reference/catalyst-rules.md)，可为表达式指定 ASCII 别名，例如 `upper(substring('aβCd', 2, 2)) AS part`。

| 查询 | DuckDB Frontend 范围 |
|---|---|
| 投影和过滤 | 字面量、显式类型转换、基础算术、列别名、星号、比较、NULL 判断、布尔组合、CASE、COALESCE、ORDER BY 和常量 LIMIT/OFFSET。支持普通 BETWEEN、常量列表 IN 和无显式 ESCAPE 的 LIKE，含否定形式 |
| 常用函数 | ABS、ROUND、SUBSTRING（含 SUBSTR）、CONCAT、UPPER、LOWER。CONCAT 跳过 NULL，LIKE 默认无转义字符 |
| 连接 | 逗号连接、CROSS JOIN、INNER、LEFT、RIGHT 和 FULL JOIN，含 ON、USING、NATURAL JOIN、自连接、多表连接和带表别名的非关联 FROM 子查询 |
| CTE 和表达式子查询 | 普通非递归 CTE，支持列别名、链式引用、复用和内层同名定义。标量、EXISTS、IN、NOT EXISTS、NOT IN 子查询支持引用外层输入列。IN 和标量子查询只输出一列。标量子查询零行返回 NULL，多行报错 |
| 聚合和去重 | GROUP BY、HAVING、COUNT、SUM、MIN、MAX、AVG、STDDEV_SAMP、聚合 FILTER、聚合 DISTINCT、SELECT DISTINCT 和 DISTINCT ON。整数 SUM 在公开边界使用 DECIMAL(38,0) |
| 分组集 | ROLLUP、CUBE 和 GROUPING SETS，保留重复集合和空集合。GROUPING 按参数顺序生成位掩码，支持 1 至 31 个分组键，返回 BIGINT。分组组合仍须通过后端准入检查 |
| 窗口函数 | ROW_NUMBER、RANK、DENSE_RANK、PERCENT_RANK、CUME_DIST、NTILE、LAG、LEAD、FIRST_VALUE、LAST_VALUE、NTH_VALUE 和 COUNT、SUM、MIN、MAX、AVG，窗口聚合可带 FILTER。NTILE 的桶数及 LAG、LEAD、NTH_VALUE 的位置参数限 INTEGER 或可无损表示为 INTEGER 的常量。NTILE 返回 BIGINT |
| 窗口帧和过滤 | 分区、排序、默认帧、ROWS、带排序的 GROUPS、RANGE、EXCLUDE CURRENT ROW / GROUP / TIES 和 QUALIFY。带偏移量的 RANGE 限单个数值排序键和可折叠的数值常量，帧组合仍受后端校验约束 |
| 集合运算 | 按位置对齐的 UNION、INTERSECT 和 EXCEPT，含 ALL，支持分支及结果排序、分页。裸 NULL 取同位置已知列的类型，所有分支均为裸 NULL 时使用 INTEGER |

递归或显式指定物化策略的 CTE、LATERAL、窗口 DISTINCT、IGNORE NULLS、窗口函数参数内排序、UNION BY NAME、文件和表函数、扩展、写入、DDL、多语句和持久客户端会话不在此入口范围。其他前端的支持项不能直接推定为 DuckDB Frontend 支持。独立副本可分担请求并在客户端存活时接续同一 Master 查询，限制见[协议](../reference/protocols/frontend-master.md#duckdb-client)。

## 当前 NativeQuery 物理链的支持边界

PG 入口的查询链路为 `PG Query → owned NativeQuery / SourceBinding → Catalyst LP → Spark Optimizer/Planner/物理准备 → RDD/Stage/Task → NativeTaskFragment → Worker/DuckDB`。PG PlannedStmt 仅承载外部执行、权限、缓存和 Portal 描述；业务执行不回退 PG Executor。

源码入口：[PG Query 接管](../../modules/frontend/postgres/src/pg/plan_adapter.c)、[owned adapter](../../modules/frontend/postgres/src/pg_adapter.cpp)、[Catalyst 查询构造](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)、[生产编译组合](../../modules/query/integration/src/query_preparation.cpp)。Task 和片段版本以[协议](../reference/protocols/task.md)为准。

[Spark SQL 本地 CLI](../guides/deployment/frontend.md#spark-sql-本地-cli) 的 adapter 也生成 owned NativeQuery 并接入同一物理链。一次调用可依次执行多条语句，在会话内复用设置和临时视图。查询输入和 `INSERT INTO … SELECT` 的目标分别授权。具体语法由 [CLI 解析器和 adapter](../../modules/frontend/spark_sql/src/) 限定。

### Spark RDD 组合的源码边界

统一 Spark 规划链已接入受限的 Hash 重分区输入、Union/Coalesce、OneRow/内部零业务列、LIMIT/TopK 边界及 CollectTail，详细准入由 [RDD owner](../reference/rdd-core.md#native-single-shuffled-rdd) 与 [SparkPlan owner](../reference/spark-plan.md#special-limits)维护。Tail 使用 format 88，通用 Coalesce 的同 Task 多父组合使用 Region V4。计算形态与[统一 Task 外壳](../reference/protocols/task.md#统一-task-外壳)分别校验。原接入记录仅覆盖源码，不扩大 PG 入口、公开零列结果或完整恢复的验收范围。

### HDFS SELECT 结果生命周期

接入 Catalog 的 S3/HDFS cluster 中，通过两种提交接口完成持久归档的 SELECT 结果默认保留 8 小时。保留 Catalog，按相同公布地址和存储配置重建 Master 与 Worker。Worker 重新注册后，可在保留期内按原 Query ID 从头打开结果。到期清理、读者租约、失败候选及删除重试各有独立的生命周期。范围不包含 HA、Catalog 盘丢失或旧 PG 游标恢复；配置与容量见[部署指南](../guides/deployment/cluster.md#远端结果存储)，发布、取消与恢复细节见[结果存储参考](../reference/result-storage.md)。

### 物理实现与组合

下表说明源码已接入的构造与限定条件，不代表所有 SQL、类型或组合已运行通过。

| 能力 | 实现与边界 | 源码入口 |
|---|---|---|
| Scan / Filter / Project / Empty / VALUES | 固定来源已有页脚元信息可按完整 Parquet row group 分片，已知大小完整小文件可按打开成本打包到同一Task；两项独立关闭，未知大小/已有范围不混装，预算或辅助列冲突保留合法保守路径；独立关闭与范围见[扫描规划](../reference/scan-planning.md)。固定来源及完整列绑定；typed empty 零行、无源 seed 仅一次，VALUES 保留行袋与共同类型。内部零列关系以 RowWitness 保护行数，公开零列仍拒绝 | `physical.cpp::source/local/build/extended`、`query.cpp::composition_query` |
| Hash Join | 从真实 LP 的合格等值或 NOT DISTINCT 条件构造左右对应的有序路由元组，不合格组合保留合法单键/完整域路径；完整残余谓词继续执行。所选 Inner/Outer/Semi/Anti 仍分别接受原生类型与输入域核验，精确资格见下方 Join 复合路由键 | `physical.cpp::relational` |
| Broadcast Join | 显式 BroadcastRight 与 Auto 大小选择均接通。自动合法侧为 Inner 任一侧、Left/LeftSemi/LeftAnti 右侧、Right 左侧；Full 等不自动广播。显式侧仍须通过实际原生图的角色/codec 校验，不以换边绕过拒绝 | `physical.cpp::relational`、`optimizer/broadcast.cpp::select_equi_join/select_broadcast_join` |
| 非等值 / Cross / Any Join | 确定性 INNER/CROSS 可用左右分区配对（P×Q Task），右侧满足广播门限或显式 BroadcastRight 时保留复制；Left、Right、Semi/Anti 使用保留侧流分区、另一侧完整复制；Full 无可用 Hash 键且谓词不可抛错、一致时，使用共享右侧全局行编号、原生 LEFT 业务/标记分支、全局匹配编号 DISTINCT 与等值 ANTI 补行；切分后仍可能抛错或不一致的条件保留完整域原生 FULL，避免空侧改变异常激活。精确合同与成本见[非等值 Join](../design/planning/operators.md#非等值与任意条件-joindistinct-on)。右侧 Semi/Anti 在键物化后无可用 Hash 键时补做既有换边归一化（该换边补充的记录未提供构建或运行验证，不据源码接入宣称通过）；易变/副作用及未证明形态保留完整域，不提供失败后备 | `physical.cpp::relational/extended` |
| 完整聚合 | 已准入的普通非 DISTINCT 聚合在状态开关关闭时使用 Complete；规范化组键后要求完整分组输入，全局要求 Single。FILTER、结果身份和 DuckDB 原生计算保持不变；函数资格不扩大。DISTINCT、Expand 与仅键去重保留必要链；本轮未编译或运行测试 | `spark_strategies.cpp::Aggregation`、`agg_utils.cpp`、`native_read_planner_backend.cpp`、`native_rdd_planning_bindings.cpp` |
| 显式 Partial / Merge / Final | 默认普通聚合采用 Spark Partial／Final，原生状态类型、合并回调和完整分布继续校验。显式关闭的 Complete 边界及 DISTINCT／Expand 例外见[查询策略接线](../reference/optimizer-framework.md#spark-规划的优化与执行交接)。关闭开关不自动使未准入函数可执行；分阶段全局聚合只收集局部状态 | `agg_utils.cpp`、`native_read_planner_backend.cpp`、`native_rdd_planning_bindings.cpp`；[部署开关](../guides/deployment/cluster.md#优化开关使用手册) |
| DISTINCT / DISTINCT ON / 集合 | 普通 DISTINCT 改写为仅含分组键的聚合时，关闭 `state_aggregates` 仍保留[局部去重和完整组归并](../reference/aggregation.md#原生规划的状态路径)。INTERSECT/EXCEPT DISTINCT 可按完整元组去重，ALL 保留重复计数。最终普通 DISTINCT 的所有键受支持时按完整元组Hash，否则保留合法单键/完整域；INTERSECT/EXCEPT ALL/DISTINCT 的受支持完整对应元组在双侧键数预算内按Hash分桶，超出或不支持时保留合法单键/完整域回退；完整元组比较及重复次数仍由 DuckDB 执行；原有非首键回退保留。DISTINCT ON 的全部物化目标键受支持时按完整有序目标元组聚集完整组，不支持时保留原合法单键/完整域，由原生 ordered FIRST 选行；无法证明的形态保留 Single。UnionAll 按 occurrence 拼接分区域并保留重复分支，不继承文件顺序 | `physical.cpp::extended`、`physical_rdd.cpp`、`physical_stages.cpp` |
| Sort / TopN / Limit / Offset | 完整排序在 Range 合同证明成立时使用加权采样边界、Range Shuffle、桶内完整排序及桶序交付；终端和中间排序的分布及后备准入见下方 Range Sort；有限 TopN 默认使用逐分区 N+offset 候选、Gather、最终 TopN/offset，关闭 distributed-topn 时走[排序与分页](../design/planning/operators.md#topn-的局部候选与最终选择)；内部宽值沿独立 codec 门禁。PP Limit 只接受已绑定常量/UNSET，动态、百分比及未消费 scan-pruned offset 拒绝。PG 外部参数可先 Bind 成值；不能把 PP 不支持动态节点解释成不支持参数 | `physical.cpp::relational`、PG adapter |
| Generator 分布 | 内置三 BIGINT generate_series 沿物化种子分区展开；单种子常量范围按元素序号静态切片，精确恢复 ordinality。规范物化 seed 已有动态元素位置切片及基于 seed/元素位置的连续编号；未证明布局、动态/相关参数及未知来源仍守既有资格，见[生成器边界](../work-items/native-generators.md#动态-seed-的元素位置切片)；不增加一般 table function/SRF 准入 | `physical_session_generator.cpp`、`fragment.cpp`、`GeneratorSpec.partitioned_seed` |
| Limit/Offset | 常量有限 N 使用各分区 N+offset 候选，完整全局消费后只执行一次 offset；排序候选保留全部原排序键。OFFSET-only 使用同一物化数据的分区计数前缀和局部截断，有序消费须证明完整 Range 顺序；动态/百分比和未证明求值域仍完整消费，非所有原始数据均可提前求值 | `physical.cpp::build_distributed_limit`、`physical_session_offset.cpp`、`physical_closed.cpp` |
| Range Sort | 终端及中间排序共用分布式路径；有序 Project/Filter 保留实际布局和键。采样 Range 的静态补核基线为 2026-11-05 的 `4bada02f`。`range_sort` 编译 API 默认 true；全部合格直接排序键形成原生比较键，Partial/Final Task 采样并选取加权边界，随后 Range 分发和桶内完整排序，支持隐藏键。Range 关闭或不适用时，真实单生产分区仍可完整排序。已证明的多分区原始行 Gather 按 [Stage 生成前的单任务检查](../design/planning/compilation.md#stage-生成前的单任务检查) 拒绝；采样不承诺字节均衡或消除相同完整键热点，详见[范围合同](../design/planning/operators.md#364-顺序窗口与范围辅助)。私有宽整数按原生类型排序，codec 范围图须通过独立格式 33 的绑定校验 | `physical_range.cpp`、`NativePlanningOptions` |
| GroupingSets / ROLLUP / CUBE | PG 保存展开集合与 GROUPING；优化后仍有多集合内核时走专用完整输入区域，已展开的 CTE/状态/Union 走普通节点。输入闭合、重复集合、合成 NULL 和私有状态须通过证明，非任意来源通用接入 | `plan_adapter.c`、`physical.cpp`、`physical_closed.cpp` |
| WITH TIES | Query builder 已实现 row_number/rank 的 peer 与 offset 边界，不再列为一概未实现；DISTINCT SELECT 的排序需能对应输出表达式，实际 LP/片段仍须准入 | `query.cpp::ties_rows/composition_query` |
| Window | builder 接入下列函数及 ROWS/RANGE/GROUPS、offset/exclusion 描述；多规格拆链并恢复列序。普通 PP Window 的分区键全部满足原生 Hash 资格时使用完整有序键元组共置；不合格组合保留合法单键/完整域路径，内部状态窗口保留原路径。桶内排序/帧由 DuckDB 执行；无分区键先尝试已有全局窗口分解，普通 Window 后备的多分区原始行 Gather 受 [Stage 前校验](../design/planning/compilation.md#stage-生成前的单任务检查) 约束；已接入分解及剩余帧见[全局窗口合同](../design/planning/operators.md#全局窗口的可合并聚合与排名)。内部宽值仅作为格式 29 的无损载荷，不取得任意私有类型 Hash 能力 | `native_aggregate.hpp`、`query.cpp`、`physical.cpp::extended` |
| 无界聚合窗口排除与有序状态 | EXCLUDE CURRENT/GROUP/TIES、有序整帧状态扫描及 VARCHAR/BLOB 原生状态列已有实现及静态核对，构建与运行验证仍有缺口，旧制品报告不能覆盖该实现；精确门禁和上游依据见[详细合同](../design/planning/windows.md#无界聚合帧的排除与有序状态) | `physical_session_window_frames.cpp`、`state.cpp` |
| 全局位置窗口 | 常量 ROWS/GROUPS 偏移累计/后缀沿既有状态扫描后定位；FIRST/LAST/NTH 的位置帧与排除规则沿同源查找；动态 NTILE 沿编号/计数及原生参数校验。有界动态 ROWS/GROUPS 与有界数值/日历 RANGE 沿既有 owner 重叠实现，精确门禁及 IGNORE NULLS 准入缺口见[值域重叠](../design/planning/windows.md#动态有界帧与值域重叠)；无界 ROWS/GROUPS 动态偏移及数值/日历 RANGE 已接[坐标定位与执行族拆分](../design/planning/windows.md#无界偏移与混合调用)，既有记录限本机双 Worker 功能核验；未证明参数保持原路径；坐标位置与有界重叠的既有记录限本机双 Worker 功能核验，含有限消费门禁及相关需求/错误路径，详见[机制与证据](../design/planning/windows.md#坐标帧偏移扫描与动态桶数) | `physical_session_window_frames.cpp`、既有拆窗与状态/位置合同 |
| 排名上界候选 | 默认启用 `window-group-limit`：受控排名窗口上界前插入逐分区候选，保留最终完整 Window 与原 Filter。只接安全谓词、相同排名规格等明确形态，不能推广为通用局部 TopN | `optimizer/window_group_limit.cpp` 选择；`physical_window.cpp` 证明/构造 |
| 子查询与共享 CTE | owned 描述保留 Scalar/EXISTS/ANY/ALL、词法外引用与 owner 阶段。Catalyst 按条件改写[相关标量子查询](../reference/catalyst-rules.md#rewrite-correlated-scalar-subquery)和[谓词子查询](../reference/catalyst-rules.md#rewrite-predicate-subquery)。闭合区域内的 Mark/Single/Delim 仍须保留原生 NULL 语义和基数错误。非递归物化 CTE 保留独立引用字段身份，按词法定义共享生产者。递归定义可在受限范围内构造 LP，默认策略缺少循环执行算子 | [物化布局](../reference/planning-kernel.md#bound-materialized-cte-lp)、[递归描述](../reference/planning-kernel.md#bound-recursive-cte) |
| 求值需求 | 显式 Limit/CTE 的有限/完整需求合并及必要 ClosedEvaluation 区域已接入；不据此承诺通用逐列/条件需求、精确 volatile 次数、存储晚错误或任意有限消费者均等价 | `evaluation_demand.hpp`、`physical_closed.cpp` |
| 内部状态和宽整数 | AggregateState 仅在布局可无损映射时按列传输；顶层 HUGEINT/UHUGEINT 使用 UUID 固定 16 字节载体，受限 STRUCT 递归使用原生嵌套列，真实类型/构建身份在 Parquet footer 核验。不支持布局拒绝逐值 BLOB 回退；可选部分聚合不合格时保留 Complete。内部角色不成为公开宽整数或一般嵌套类型能力，AggregateState 不能作键；列式 I/O 及 UHUGEINT/STRUCT 边界的静态补核基线为 2026-11-04 的 `2a58026a` | `state.cpp::native_boundary_storage_type`、`physical_aggregate.cpp`；布局、复制成本与源码依据由[聚合参考](../reference/aggregation.md#native-io-performance-audit)维护 |
| 列映射、可空性与顺序 | SlotBinding 支持完整文件到消费者的子集/重排；公共结果只允许有证明的可空性拓宽；排序隐藏键沿行保持链保留、消费者重建顺序、末端裁列。公共 Schema 仍拒绝重复名称，一般非空证明与最小裁列不由本行宣称通用支持 | `physical.cpp`、`physical_plan.cpp`、`common/schema.cpp::validate_schema` |

上述 `physical*.cpp/inc` 未写目录者属于 native_planning；RDD/Stage 展开属于 [静态物理编译](../../modules/query/lowering/physical/src/physical_stages.cpp)。单个门禁接受不等于完整执行图可运行，最终仍须通过原生 codec、实际输入覆盖和 Worker 能力核验。

### 优化器、复用与 AQE

| 能力 | 当前接入范围 | 开关与保守行为 |
|---|---|---|
| 关系 RBO/CBO | Catalyst Optimizer/SparkOptimizer 执行关系规则；CostBasedJoinReorder 已进入默认批次，DP 搜索仍受 CBO、Join reorder 开关、规模及完整行数资格约束。DuckDB 提供计算语义和 Task 内局部优化 | 固定来源事实、估计与未知分开；默认选择和原生统计适配的源码/组合验证边界见[统计 owner](../reference/optimizer-statistics.md#default-join-selection-audit)，不声明完整 CBO 已验收 |
| 初始自动广播 | 消费可选估计 bytes，默认阈值 10 MiB；合格且合法侧中选较小，相等选右。私有状态/值信封等 codec 不支持形态保持 Hash | 默认开启；未知/超阈值/关闭自动选择保留合法非自动广播方案，显式 Shuffle 优先；不代表运行时广播 |
| Join 复合路由键 | 合格等值条件按左右对应顺序组成元组，允许混合类型和重复键；安全局部表达式可投影为隐藏键。完整 NULL/残余谓词仍由 DuckDB 执行，Hash 由原生批次组合 | 原生片段格式 51 支持复合路由。跨 HashJoin 计算沿用另需格式 60 的元组证明，旧格式保持各自资格。不支持键重排优化 |
| 已有 Hash 分布沿用 | 真正 HashExchange 经直接列保持链、HashJoin 合法保留侧、普通分组聚合、普通 Window、DISTINCT 和集合输出传播受证明的有序元组；FULL 不推导多分区 Hash。省 Exchange 的消费者限 HashJoin 与普通分组聚合；BroadcastJoin 输出选择仍限既有单键资格，AQE 桶组不取得此证明。实际省 Exchange 仍核验字段、类型/Hash、桶域和 lineage；各阶段独立版本门禁见[沿用合同](../reference/optimizer-framework.md#已有单键-hash-分区利用) | `reuse_hash_partitioning` 独立控制；关闭保留必要交换与实际布局校验。Hash 元组沿用的静态补核基线为 2026-11-05 的 `4bada02f` |
| 已有 Exchange 复用 | 同一编译会话的已有 Hash/Broadcast Exchange，在来源/范围/重复次数、受支持计算、字段和实际布局等价证明后安装代表引用并裁剪重复独占任务 | `exchange_reuse` 默认开启。部分已完成 Final 聚合的 Hash 输入也可复用，见[复用条件](../reference/spark-plan.md#reuse-exchange-and-subquery)。[物化 CTE](../reference/planning-kernel.md#bound-materialized-cte-lp) 的必要共享独立于该开关。不能推及任意子图或跨查询缓存 |
| 窄链与 Union 组合 | Stage lowering 已调用原生片段 composer，融合可证明的窄链及 Union 分支，计算后 Exchange 可直接由生产 writer 写出 | `narrow_pipeline` 默认开启；不跨必要 Shuffle 或未经证明的共享/求值边界，关闭仍生成合法保守计划 |
| AQE coalesce | 已接 source controller 的查询沿物化事件、候选和安装回执推进；其余受限执行侧候选仍由 Coordinator 按当前物化与未启动前沿选择。source 与执行侧候选不并行决策，具体范围见[Source 主链](../reference/spark-aqe.md#native-source-replan-graph) | AQE 总开关、coalesce 子开关与编译读取合同各有门禁；关闭仍保留合法初始图 |
| AQE 物理 Join | 保留冻结物理计划及原生区域，基于当前物化选择动态广播或热点块配对，保留原输出 Exchange 并重绑消费者 | 三规则独立开关；具体前沿、预算及保守跳过范围见[物理修订合同](../design/planning/adaptive.md#物化输入上的物理-join-修订)，不是通用逻辑重优化 |

源码：[内核规则映射](../../modules/query/native_fragment/src/optimizer.cpp)、独立初始选择、[必要准备](../../modules/query/lowering/physical/src/physical.cpp)、复用安装、[查询级规则与策略](../reference/optimizer-framework.md#可选优化的独立开关)、[当前 AQE 选择器](../../modules/query/adaptive/native/src/selection.cpp)、[Coordinator 激活](../../modules/query/runtime/master/src/query/coordinator.cpp)。精确资格、默认值及例外由[优化器参考](../reference/optimizer-framework.md)与[配置手册](../guides/deployment/cluster.md#优化开关使用手册)维护；本页未审计全部 DuckDB 内核规则，不宣称其全部优化均适合任意分布形态。

## 支持范围与源码坐标

分布式演进先按[共同约束](../design/planning/operators.md#算子分布式演进的共同约束)区分语义完整域、算法缺口与规模限制。集中执行的剩余范围及通用补齐边界见[完整输入域清单](../design/planning/operators.md#remaining-complete-domains)。这里的分区 Join 仍要求完整复制一侧，不代表两侧都按块对分发或已解决广播容量问题。

固定依赖为 DuckDB 2.0.0、PostgreSQL 17.4；Spark 4.0.1 是分布式机制的源码参考。以下为当前名称/描述门禁，参数类型仍由 PG 接入、固定 Binder、公共边界与实际片段共同校验；不是任意重载或组合已验证的承诺。

<a id="public-scalar-types"></a>

### 公共类型

Catalog 表列与查询结果共用一套[逻辑类型](../../modules/foundation/common/include/lemo/common/table_types.hpp)，当前公开 19 种标量。建表时查“PG 受管表声明”，读取已有数据时查“PG 查询列”或 Spark SQL 显示名。计算使用 DuckDB 的完整类型，落盘格式由表版本决定，详见[类型设计](../design/types.md#当前实现与公共-schema)。

- PG 的“受管表声明”适用于建表和加列。“同左”表示可按查询列的类型声明并保留该逻辑类型，`—` 表示没有直接声明。`smallint` 是特例。
- Spark SQL 列按 `CAST` 目标名 → `DESCRIBE` 显示名列出。`—` 表示当前 CLI 没有对应的目标名和描述名。能否转换还取决于输入类型。
- Iceberg 列给出受管表的字段类型。`+ 标记` 表示 Lemo 还要读取该字段的逻辑类型标记，其他读者可能只看到前面的标准类型。

| 逻辑类型 | 值域或精度 | PG 查询列 | PG 受管表声明 | Spark SQL 目标 → 显示 | 受管 Iceberg |
|---|---|---|---|---|---|
| TINYINT | −128 至 127 | smallint | — | TINYINT → tinyint | int + 标记 |
| SMALLINT | −32768 至 32767 | smallint | smallint 建成 INTEGER | SMALLINT → smallint | int + 标记 |
| INTEGER | −2³¹ 至 2³¹−1 | integer | 同左 | INT → int | int |
| BIGINT | −2⁶³ 至 2⁶³−1 | bigint | 同左 | BIGINT → bigint | long |
| UTINYINT | 0 至 255 | smallint | — | — | int + 标记 |
| USMALLINT | 0 至 65535 | integer | — | — | int + 标记 |
| UINTEGER | 0 至 4294967295 | bigint | — | — | long + 标记 |
| UBIGINT | 0 至 18446744073709551615 | numeric(20,0) | — | — | decimal(20,0) + 标记 |
| DECIMAL(p,s) | 1 ≤ p ≤ 38，0 ≤ s ≤ p | numeric(p,s) | 同左 | DECIMAL(p,s) → decimal(p,s) | decimal(p,s) |
| FLOAT | 单精度，32 位 | real | 同左 | FLOAT → float | float |
| DOUBLE | 双精度，64 位 | double precision | 同左 | DOUBLE → double | double |
| BOOLEAN | TRUE 或 FALSE | boolean | 同左 | BOOLEAN → boolean | boolean |
| VARCHAR | 变长文本，PG 按 C 排序规则 | text | 同左 | STRING → string | string |
| BLOB | 变长字节串，允许零字节 | bytea | 同左 | BINARY → binary | binary |
| UUID | 16 字节 | uuid | 同左 | — | uuid |
| DATE | 日，PG 字面量和参数限公元 1 至 9999 年的有限日期 | date | 同左 | DATE → date | date |
| TIME | 微秒，能否取 24 点取决于列布局 | time | 同左 | — | long + 标记或 time |
| TIMESTAMP | 微秒，无时区的日期时间 | timestamp | 同左 | TIMESTAMP_NTZ → timestamp_ntz | timestamp |
| TIMESTAMPTZ | 微秒，UTC 时间点 | timestamptz | 同左 | TIMESTAMP_LTZ → timestamp | timestamptz |

**PG** 对 TINYINT 和四种无符号来源按表中类型拓宽后参与表达式，不能依赖原窄类型的溢出行为。`numeric(20,0)` 能精确容纳整个 UBIGINT 值域，转成 `double precision` 可能丢失低位。受管表 `numeric` 或 `decimal` 必须指定精度。受管表时间列用不带精度的声明，PG 外表时间列允许缺省精度或 6。见 [PG 字段映射](../../modules/frontend/postgres/src/pg/field_contract.h)和[受管表 DDL](../../modules/frontend/postgres/src/pg/ddl.c)。

**Spark SQL** 为其中 13 种类型提供名称。`BYTE`、`SHORT`、`INTEGER`、`LONG`、`REAL` 可分别代替 `TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`。`DEC` 和 `NUMERIC` 是 `DECIMAL` 的别名，省略参数时为 `DECIMAL(10,0)`。单写 `TIMESTAMP` 由 `spark.sql.timestampType` 决定，默认按 `TIMESTAMP_LTZ` 处理。[`DESCRIBE QUERY`](../../modules/frontend/spark_sql/src/cli.cpp) 对未定型的 NULL 显示 `void`，它不属于公共列类型。UTC 时间点不保存原时区名或输入偏移。见 [Spark SQL 类型解析和显示](../../modules/frontend/spark_sql/src/adapter.cpp)。

<a id="type-operations"></a>

#### 读写与转换

| 操作 | 当前范围 | 使用限制 |
|---|---|---|
| Parquet 来源 | [19 种类型的文件用例](../../modules/storage/formats/tests/parquet_contract_test.cpp)检查带类型的 NULL、字段类型、空值计数和每种类型两个非空值的往返，覆盖整数上下界、有限浮点极值、DECIMAL(38,9) 正负边界、微秒时间、时区偏移、UTF-8 和二进制值 | 日期及时间戳为代表值，未穷举全部可表示范围。无符号整数需要相应文件标注。DECIMAL 精度超过 38 拒绝，毫秒可精确扩为微秒，旧 INT96 和纳秒时间不作为公共时间类型接入 |
| 受管 Iceberg 读写 | [带标记的整数](../../modules/catalog/model/include/lemo/catalog/managed_types.hpp)按表中较宽类型存储，读取恢复逻辑域，提交时检查边界证据 | PG 声明 `smallint` 得到普通 INTEGER 列。新建的非分区键 TIME 列和新增可空 TIME 列可存 24 点，见[受管表时间限制](../guides/tables/internal.md#managed-scalar-types) |
| PG 参数与结果 | [预备语句](../guides/deployment/frontend.md#外部参数)按 PG 可见类型绑定，NULL 与空串、空字节串分别传递 | 无约束 NUMERIC 参数只接收 DECIMAL(38,0) 整值。bytea 业务参数上限 4096 字节，公共文本表达式单值上限 16384 字节。两者都不表示文件列长度上限 |
| PG 写入 | `INSERT … SELECT` 要求输出与目标的列顺序和类型一致 | 写入已规范化的 INTEGER 列时应把 SMALLINT 输入显式转为 `integer` |
| Spark SQL 显式 CAST | 例如有符号整数转 DECIMAL、STRING 按 UTF-8 转 BINARY | DECIMAL 的精度大于 15 且小数位数大于 0 时，拒绝直接转为 TINYINT、SMALLINT 或 INT |
| Spark SQL 写入 | [赋值策略](../guides/deployment/frontend.md#spark-sql-本地-cli)支持 ANSI（默认）和 STRICT | STRICT 允许 INT 写入 BIGINT，拒绝 DOUBLE 隐式写入 BIGINT |

#### 比较、分组、排序与聚合

下表按来源类型列出 PG 用例中的代表场景。NULL 安全等值指 `IS NOT DISTINCT FROM`。表中列的是用例断言范围，未列的重载或组合仍需单独核实。

| 来源逻辑类型 | 比较与 Join | 分组或排序场景 | 聚合示例 |
|---|---|---|---|
| TINYINT、UTINYINT、USMALLINT、UINTEGER、UBIGINT | 拓宽后比较、等值自连接 | 按值分组，升降序指定 NULL 位置 | MIN、MAX、SUM、COUNT DISTINCT |
| SMALLINT、INTEGER、BIGINT | 整数等值连接，SMALLINT、INTEGER 有 NULL 安全自连接 | 整数键分组、排序 | SUM、COUNT，SMALLINT 另有 AVG |
| DECIMAL | 金额列和小数列分别做 NULL 安全自连接 | 按金额分组、按金额排序 | SUM |
| FLOAT、DOUBLE | NULL 安全自连接 | 浮点键排序，REAL 另有分组 | AVG，REAL 另有 MIN、MAX、SUM |
| BOOLEAN、VARCHAR | NULL 安全自连接 | 布尔与文本组合分组、排序 | COUNT，布尔另有 BOOL_AND、BOOL_OR |
| DATE | NULL 安全自连接 | 日期与布尔组合分组、日期排序 | MIN |
| TIME、TIMESTAMP、TIMESTAMPTZ | 等值连接 | 按值分组、排序 | MIN、MAX、COUNT DISTINCT |
| BLOB、UUID | 等值和 NULL 安全连接 | 按值分组、排序 | COUNT、COUNT DISTINCT，SUM 报 `42883` |

[PG 来源用例](../../scripts/pg_resident_read_cases.py)检查拓宽整数、时间、二进制和 UUID。[多类型 Join 和分组用例](../../scripts/test_pg_resident.py)还对指定的 NULL 安全连接计划检查 Hash Exchange。等值连接成功本身不能证明采用了 Hash 分发，也不能推断不同类型的键可直接共用分区。其他例子见[组合分组](../../scripts/pg_resident_relations.py)、[金额聚合](../../scripts/pg_resident_lifecycle.py)和[窗口排序](../../scripts/pg_resident_windows.py)。

以上场景按源码核对。已有本地 Debug 运行（`d1af79ed8`，`20261224T072245Z-0120dc4e`）中，`storage_parquet_contract`、`metadata_runtime`、`pg_iceberg_sql_ddl_partition_typed`、`pg_native_values_types`、`spark_sql_catalog_metadata` 和 `spark_sql_insert_assignment` 通过。该记录仅覆盖所列用例，逐类型的非空文件往返、完整 CAST 组合及各种分布策略仍见[待核实范围](../design/types.md#type-boundary-followups)。方言间的语义差异见[兼容性说明](../reference/type-semantics-differences.md)。

### 表达式、聚合与窗口

| 族 | 当前名称或描述入口 | 进一步限制 |
|---|---|---|
| 基础表达式 | 列/参数/常量、比较、AND/OR/NOT、NULL/布尔真值测试、IS DISTINCT FROM、四则、CAST、CASE、COALESCE、IN/NOT IN | 类型、公开结果、作用域与求值边界均须通过 adapter/Binder；动态数组、行比较等未据此开放 |
| 数值标量 | abs、round/round_even、floor、ceil/ceiling、trunc、sign、mod、greatest/least、null_if | 保留显式 CAST 和已登记 PG 数值例外；元数接受不表示所有类型签名可用 |
| 文本标量 | lower/upper、length/char_length/octet_length、btrim/ltrim/rtrim、replace、strpos、reverse、left/right、lpad/rpad、repeat、concat/concat_ws、substring、like/not_like | C collation/字符分类、签名与有界参数由前端检查；不列正则、数组函数、一般格式化为支持 |
| 日期提取 | 固定字段 DATE EXTRACT/date_part | 不推导一般时间戳/时区函数族或公开 INTERVAL 列支持 |
| 聚合 | count_star/count、sum/avg/min/max、stddev_samp/stddev_pop/var_samp/var_pop、covar_samp/covar_pop/corr、regr_avgx/regr_avgy、bool_and/bool_or | DISTINCT/FILTER 保留真实调用；聚合内 ORDER BY 仍受前端拒绝。EVERY 等 PG 别名以实际映射为准；不从函数名推断 partial 资格 |
| COUNT 兼容 | count 2..100 参数、regr_count 双参数 | builder 保留整参数向量与成对非 NULL/元组 DISTINCT，不沿用旧手写多键 partial 的能力声明 |
| 排名窗口 | row_number/rank/dense_rank/percent_rank/cume_dist | 同规格与完整域校验；frame-independent 不等于任意窗口组合通过 |
| 取值与分桶窗口 | lag/lead、first_value/last_value/nth_value、ntile | 参数元数、返回类型与 FILTER 门禁明确；当前执行由原生 Window 负责 |
| 聚合窗口 | 已准入聚合与 FILTER、ROWS/RANGE/GROUPS、offset/exclusion 描述 | 仍须通过实际原生 frame/codec/中间类型门禁；窗口 DISTINCT、未证明的复杂需求域不由名称入口开放；不能由历史 PG 日历 RANGE 探针推断当前原生完全等价 |

直接门禁：[scalar_contract](../../modules/foundation/common/src/expression.cpp)、[native_scalar_contract](../../modules/query/plan/include/lemo/plan/native_scalar.hpp)、[aggregate/window contract](../../modules/query/plan/include/lemo/plan/native_aggregate.hpp)、[PG owned 表达式](../../modules/frontend/postgres/src/pg/plan_adapter.c)、[原生表达式及查询 builder](../../modules/query/native_planning/src/query/query.cpp)。这些入口未列出的一般函数和扩展明确拒绝；详细语义参考若仍描述历史机制，应以当前调用链核对后解释。

<a id="remaining-types"></a>
## 剩余类型与组合边界

HUGEINT/UHUGEINT 仅作为内部值角色，BIGNUM、BIT、INTERVAL、TIME_TZ、TIME_NS、TIMESTAMP_NS、独立 TIMESTAMP_SEC/MS、LIST/ARRAY/STRUCT/MAP、UNION/VARIANT、ENUM 未作为完整公共列类型开放。内部窗口偏移或 COUNT 元组中的类型不赋予公开列能力；CHAR 不作为独立 bpchar 开放。设计前提见[类型扩展约束](../design/types.md#4-类型扩展的表示约束)。

仍受限的组合包括公开零列/重复名称、一般 NOT NULL 证明、动态/百分比 PP Limit、递归或相关物化 CTE、一般 LATERAL/跨 Task Apply、多列量化/行比较、多目标 SRF 与 ROWS FROM zip，以及未证明的可失败/易变消费者域。原生 Binder 去关联和闭合区域不等于一般分布式 Apply。源扫描的动态/存储侧过滤、虚拟/嵌套列及分区 provider 能力分别核对。

### 外部目录的 SQL 读取

[外部 Iceberg](../guides/tables/external-catalog.md#固定读取边界) 支持按固定快照执行 `SELECT`，也可作为 `INSERT INTO … SELECT` 的来源，写入受管内表。扫描要求 Iceberg v2 和带字段 ID 的 Parquet。遇到适用的删除文件或非 Parquet 数据文件时，整次扫描失败。来源系统负责保留读取所需文件。

外部 Hudi 连接器只提供元信息发现和描述。两类外部目录都不接受 SQL 写入。表描述与实际扫描的区别见[元信息服务](../reference/metadata-service.md#描述与能力)。上述边界按 `8ebf47dff` 的[文件规划](../../modules/catalog/metastore/src/external_catalog.cpp)和[固定读取](../../modules/query/integration/src/read/metadata_read_scope.cpp)静态核对。

### 原生 INSERT SELECT 接入

正常业务提交使用包含 NativeQuery 与可选目标的 StatementPlan；目标字段、NOT NULL、固定目标版本及选中 Attempt 集合经内部事务提交确认后返回写入成功。PG 写入保持单语句、单目标表自动提交边界，不提供多语句或跨表事务；INSERT、显式分区覆盖及其他写入入口分别按[内部表指南](../guides/tables/internal.md#实现范围)准入，不相互外推。源码见 [StatementPlan](../../modules/query/plan/include/lemo/plan/statement.hpp)、[PG 入口](../../modules/frontend/postgres/src/pg/plan_adapter.c)和[服务组合](../../modules/application/src/cluster.cpp)，操作边界见[内部表指南](../guides/tables/internal.md)。

标准 Iceberg 内表提供 API/CLI 的 retain/purge 删除、读取保护、同名重建身份隔离及持久清理恢复。受管内表支持单表自动提交的 SQL CREATE TABLE 与 DROP TABLE RESTRICT。配置受管 namespace 后可按需发现新表，两类操作均有持久 PG 映射恢复。标准 Iceberg 内表通过独立元信息服务接入上述 PG INSERT，复用原生 metadata/manifest/事务、受管文件验收和原子回执。Worker 直接向受管仓库写入 Parquet，Master 交接选中的文件描述，TM 验收文件并提交快照。目录 revision 与原生 snapshot ID 分开校验。列类型见[公共类型对照表](#public-scalar-types)，仓库选项、分区限制、持久交接和恢复见[Iceberg 指南](../guides/tables/internal.md#实现范围)。

受管 Iceberg v2 的顶层可空标量列新增范围由[Schema 演进指南](../guides/tables/internal.md#新增顶层可空列)限定，保留历史 Schema、旧文件缺列 NULL、严格并发写入冲突和持久操作恢复。元信息 API 更新后 PG 需同步映射；SQL ALTER TABLE 可新增一个可空标量列并自动同步目标映射、失效依赖计划及恢复。默认值及其他 Schema 演进未开放；见[指南](../guides/tables/internal.md#新增顶层可空列)。

### 原生整数生成器

INTEGER/BIGINT generate_series、FROM ordinality 与受控单目标 ProjectSet 已接 owned seed/阶段描述及原生 generator。固定参数、端点、步长、NULL 和空输入均须准入；不开放一般相关 LATERAL、zip、多 SRF 或任意表函数。源码见 `plan_adapter.c::native_generator_value`、`query.cpp` 与 `physical.cpp::extended`；协议由[生成器与 ProjectSet](../reference/protocols/frontend-master.md#原生整数生成器与-projectset)维护。

### 函数扩展

用户确认移除未接通的 Pandas/Arrow 批处理与 R 跨语言能力；不再作为迁移补齐目标。已有 DuckDB 原生标量计算独立保留。 这不删除普通 SQL 聚合、窗口或存储批次中的 Arrow 表示。

受控 SQL scalar UDF 只有在 PG 安全内联并保留原 ACL/缓存依赖后才能进入普通表达式门禁；不能把任意 FuncExpr 当作可执行函数。一般原生 UDF loader、Python UDF、UDAF 注册/分发与外部副作用尚未开放。前置条件见[函数扩展设计](../design/types.md#函数扩展的前置契约目标尚未实现)。

## Shuffle 受管输出块

生产可选有界内存优先、后台spill及介质无关读取句柄，保留完整Stage就绪和原OutputTracker权威；关闭仍走旧文件配置。Parquet是当前生产编码，固定DuckDB原生批次只有隔离格式实验。当前范围、预算/清理/恢复边界由[块存储设计](../design/execution/shuffle.md#shuffle-block-storage)维护，配置见[Worker操作说明](../reference/protocols/cluster.md#worker-输出块驻留)。

验证不包含完整 99 SQL、RSS 峰值或物理多机容量；介质实验不构成所有 SQL 的通用性能承诺。

## 通用 Broadcast

对象身份/版本、Worker 内存与磁盘统一共享及对象级生命周期已接入；职责、OutputTracker 选中输出权威和 DAG 恢复交接见[通用 Broadcast 合同](../design/execution/shuffle.md#通用-broadcast-对象共享与生命周期)。

已有验证记录限小对象、低并发的跨机 Worker RPC 获取、缓存、固定备用地址、失效与释放，不证明 Master SQL 端到端恢复、生产副本登记、100 节点容量、大对象、高并发、预算耗尽、并发取消/销毁排空或长期稳定性。DuckDB 解码/Join 执行对象共享尚未实现。

## 验证边界

本页描述实现范围，不声明当前 HEAD 全表通过。主体静态核对基线为 `84bfeb06`，限定范围的后续补核在对应条目注明；文档维护没有重新验证产品行为。

- 全局窗口坐标位置、动态边界与有界重叠的既有记录限本机双 Worker、三分区功能和结构；无界聚合帧 EXCLUDE、有序整帧和状态布局补充仍保留未构建/运行的证据缺口，不以旧窗口结果替代。
- DISTINCT/集合局部候选、整帧导航与原始 TPC-DS 的旧运行记录在当前留存中缺少可复核原报告，不能用其通过数证明当前制品，逐项结果与制品身份仍待复核。
- 结果恢复的既有记录限本地 SDK/WebHDFS 故障夹具及私有子进程，真实多节点 HDFS、S3、HA、完整故障族和性能须独立验收。宽 PG 恢复场景和 HDFS 并行超时仍有待复核的证据缺口，较窄入口成功不替代这些场景。
- 固定上游源码和测试的阅读不代表执行过上游套件。本机功能、物理多机、容量与性能不能相互外推。

验证当前制品时按[测试规则](../testing/README.md)选择场景与环境，实际报告绑定该次制品；本文不维护实验轮次、累计通过数或历史制品清单。
