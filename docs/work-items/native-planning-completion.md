# adapter / 原生逻辑规划 / 分布式物理规划整体迁移

本文保存 adapter／原生逻辑规划迁移的历史基线和取舍。后续显式 PhysicalPlan 的 W01～W07 架构切换已在分支提交 `2098137` 完成，当前实现与独立后续事项统一见[物理计划收尾边界](../design/physical-plan.md#8-执行失败与生命周期)。本页历史 main 集成与优化/AQE 记录不代表新物理链的当前能力，也不授权本分支合并 main。

## 后端类型收敛（2026-10-31）

本次用户授权将 adapter 后计算类型统一到固定 DuckDB。基线 `ea5ec72f`；保留 frontend 无 DuckDB、PG兼容输入合同、现有19类wire/持久编码及字段/NULL/Hash/Attempt权威。类型合同与未删除的输入检查统一见[类型设计](../design/types.md#2-逻辑类型物理表示与公共schema)，模块归属见[模块参考](../reference/modules.md)。

实际读取固定 v2.0.0 源码归档的 `src/include/duckdb/common/types.hpp`（值复制、Serialize/Deserialize接口）、`src/common/types.cpp::IsValid/IsComplete/Verify/EqualsIncludingCollation`，以及 `test/common/test_logical_type_is_complete.cpp`、`test_logical_type_immutable.cpp`。采用上游类型值所有权、含collation的原生相等和递归完整性检查；不迁移序列化格式，现有编码必须精确往返，未知/宽/嵌套/alias/collation不能静默降级。未运行上游测试，也未重新审查全部Binder、函数、Hash或存储实现；不改变其算法或失败恢复。

PhysicalPlan及其属性/RDD准备保留原生类型；Stage/片段与文件结果描述沿单一编码适配。Worker恢复输入合同类型，原生树/Writer/结果流内部使用LogicalType；普通类型推导继续由DuckDB负责，LocalPlan兼容SUM采用已声明结果域。验证与限制如下，不把编码收敛等同于新增类型能力或全仓通过。

- 首轮范围验收 `runs/test-runner/20261031T125312Z-1af5709c/report.json`：15个main入口中12项通过，documentation另通过；失败为物理管线、native_analysis和pg_resident_integer_types。通过项覆盖类型/物理合同、Worker LocalPlan、分桶输出类型、原生绑定、执行器、结果流/消费、HDFS、PG adapter、INSERT合同和常驻PG时间类型。
- 物理管线断言调整为在实际编码边界拒绝HUGEINT；迭代另修复Range隐藏桶列从旧默认BIGINT迁移时遗漏显式类型，以及公开结果边界先编码再比对的错误分类。最终 `runs/test-runner/20261031T130249Z-359d6d5e/report.json` 通过整个native_physical_pipeline，包含正常/空/NULL/重复行、分区、聚合、窗口、Range和篡改拒绝场景。其余已通过场景的类型映射及合同未变，复用首轮证据，不因重新链接重复执行。
- 基线 `ea5ec72f` 的对照 `runs/test-runner/20261031T125614Z-52b6b9a3/report.json` 同样在整数聚合处拒绝HUGEINT物化，并在native_analysis的执行探针报“closed native region has no fixed input domain”。仅为该基线测试补当前入口的include/link；未改变生产实现或断言。两项保留为已有能力/验证缺口，本次未修复，也不计为通过。对照后已恢复全部本轮源码并重建最终制品。
- 所选测试中缺失的当前编译入口include/link与旧RPC消息名作最小夹具修正。旧native_fragment仍引用已删除stage.hpp；额外尝试的plan_service仍使用已删除source_partitioner并有局部变量重定义；不恢复旧规划入口，二者不作为本次通过证据。当前物理管线与consumption分别覆盖实际片段交接及修正消息名的结果解码。
- 不包含上游测试、完整SQL/类型支持、独立metadata构建、真实多机或全仓回归；协议与持久编码保持不变。

### 后续类型推导与整数聚合收口

用户另授权删除重复类型推导，并明确同意具体类型是否合法统一由 DuckDB 在绑定阶段检查。以 `1edbe380` 为基线：common/protocol 不再保存数值合并、算术精度/scale 和 SUM 定型公式；实现位于后端 `duckdb/expression.cpp`，Worker 复用现有事务上下文检查声明，frontend 依赖仍无 DuckDB。结构、编码、版本与字段/NULL 声明一致性检查继续保留；显式 PG 兼容结果 CAST 与私有守卫合同见[类型设计](../design/types.md)。FLOAT+DECIMAL 采用内核共同域 FLOAT，删除历史 DOUBLE 提升；旧计划不会静默改写，签名冲突在绑定拒绝。

源码证据为固定 DuckDB 2.0.0 的 `src/common/types.cpp::MaxLogicalType`、`src/function/function_binder.cpp`、`bind_case_expression.cpp`、`bind_operator_expression.cpp`、`bind_comparison_expression.cpp`，以及 `test/sql/types/decimal/decimal_arithmetic.test`、`test/sql/projection/test_coalesce.test_slow`。只调用现有内核接口，不复制其精度公式；NULL、固定结果 ABI 及 LocalPlan 严格 NULL TRUNC 等兼容合同仍显式维护。未运行上游测试，未审查全部函数与优化机制。

整数 SUM 混合 DISTINCT 的既有失败由 `multi_stage_aggregate_rewriter.cpp` 的共享 CTE/单行分支改写触发；采用既有全局聚合收尾区域保留原生宽值和最终受检 CAST，不新增 HUGEINT 公共编码、不降低为 DOUBLE。已读取对应 DISTINCT rewrite、SUM、big_sum_cast_bug 上游测试和 PG 17.4 `parse_coerce.c::coerce_to_target_type`；完整机制与适配差异归[聚合收尾](../design/physical-plan.md#global-aggregate-finalize)。空输入、全 NULL、重复行与超 BIGINT 的混合聚合管线已在聚焦测试通过，常驻 PG 整数链路也已通过。上文原有整数失败已在此修复，source-free closed-region 的 native_analysis 基线问题仍独立保留。

数值专项另发现原生 SIGN 返回 TINYINT 时，PG 的 SMALLINT 描述没有对应的实际 CAST。已在 adapter 观察到 TINYINT 后保留显式 RelabelType 边界，既有 exporter 将其生成为真正 CAST；不改内核 SIGN。额外读取 DuckDB 2.0.0 `extension/core_functions/scalar/math/numeric.cpp::SignFun::GetFunctions`（固定 TINYINT 结果）及 PG 17.4 `nodes/makefuncs.c::makeRelabelType`。整数专项新增五类来源的 SIGN 值与 SMALLINT Describe 检查；未迁移上游 SIGN 算法或运行其上游测试。

验证记录：

- `runs/test-runner/20261031T134540Z-14408ec8/report.json`：15 个 main 中 14 项通过，documentation 另通过。覆盖 LocalPlan、Worker 签名篡改且无发布、物理合同与完整管线（含混合聚合冻结证明/最终 CAST 失败）、typed execution、Dataset、任务/查询编码、消费、输出类型、PG adapter、整数和条件小数 AVG。通用 pg_resident 在 optimizer 分支要求旧 `auto MapJoin build=` 诊断，实际 trace 无此文本而失败；未修改该断言或 Join 策略，不将整项计为通过。
- SIGN 补齐后的 `runs/test-runner/20261031T135159Z-2b332292/report.json`：PG adapter、整数（新增 SIGN）、条件小数 AVG、模块边界和文档全部通过；其余 C++ 行为未变，复用前述证据。
- `runs/test-runner/20261031T135253Z-0f919ca2/report.json`：FLOAT32 专项通过，包括真实值、聚合/窗口/Join、二进制、NULL、非有限值及溢出。
- `runs/test-runner/20261031T135335Z-a32274fa/report.json`：DECIMAL comparison 专项通过，覆盖共同精度/scale、精确阈值、NULL、受检溢出及非空 Q58。
- 数值函数补充探针 `runs/test-runner/20261031T135036Z-b07947a5/report.json` 在完成前七组查询后，因 oracle 对 `trunc(price,NULL::INTEGER)` 的 precision 参数报 Binder 错误而中止，尚未调用产品查询；不计为专项通过，不声称新原生入口保持全部历史 LocalPlan 数值语义。更早的同专项暴露并促成上述 SIGN 修复。
- 构建预检先发现两个测试夹具缺少迁移后的后端构造器链接，已修复；不将链接失败计为运行失败。迭代一次 Worker 测试在 remote-result release 幂等检查失败，最终匹配范围回归已通过该项；未修改释放机制或测试约束。

本地 main 集成以 `982759d1` 为对端，保留其 Worker 测试改名与自动广播/统计估算。合并适配将来源 Schema 在 `physical.cpp` 进入估算时恢复原生类型，并将 `project_physical_estimate` 的固定宽度选择改为 LogicalTypeId、DECIMAL 精度改用 DecimalType::GetWidth；原 Spark size-only 估算值、溢出/未知宽度、广播阈值及 Join 合法性不变。合同测试补充固定宽度类型及 DECIMAL(18/38) 对照，保留两侧新增测试。

合并制品 `runs/test-runner/20261031T140046Z-a44c9575/report.json` 的物理合同/管线、改名后的 worker_execution、PG 整数和模块边界均通过，documentation 另通过；验证含新增自动广播/统计与本轮原生类型的交互。首次构建发现来源统计 Schema 遗漏原生转换，已修复后运行上述验证；不重复未受影响的上一轮专项。新一轮清理只作源码检查，未删除实现或测试。

## 目标与基线

2026-10-29 用户将整个迁移明确设为持续目标。实现基线 `4a71f6a`；目标方案以
[DuckDB 规划复用设计](../design/duckdb-distributed-planning.md)为准，本文维护剩余阶段与验收证据，
不另建一份架构规范。新业务原生入口已默认开启；整体实现与所选验收已完成，最终异步增量按用户更新要求保留未跑完范围，当前能力见[能力矩阵](../development/capabilities.md)。

完成指主链路与职责迁移完成，不以新增若干原生算子、一个开关或单条 SQL 成功代替。
范围是项目已支持的计算能力及已确认的角色合同；不是完整实现所有 PostgreSQL/DuckDB 语法，
也不重写 Catalog、表事务、调度与恢复权威。DuckDB 是计算语义和局部执行基准，
前端协议、权限、缓存/Portal 与明确登记的方言适配继续保留；既有 PG 本地算法和偶然求值顺序
不能自动成为新计算内核的实现要求。差异必须进入既有语义契约，不能靠静默回退掩盖。

用户追加交付授权：整个迁移完成、最终范围验收通过且问题修复后，合并到`main`。
不因某一阶段通过提前合并；不推送远端。合并前核对目标main工作树、未提交/未合并工作和实际差异，
保留其他任务的活跃工作；合并后仅补最终制品的交互证据缺口，记录merge提交及清理结果。

## 整体完成门槛

- [x] **前端边界**：受支持业务查询从 PG analyze/rewrite 后 Query 接入；正常路径不依赖业务
  `standard_planner` 的物理树。所有原查询来源/函数权限、缓存失效、Describe/参数签名、
  Portal 重绑定和取消仍有效。非业务系统查询、DDL、写入提交按各自原合同处理。
- [x] **公共逻辑内核**：owned 输入只承载作用域、字段、函数/类型、兼容映射与参数值；
  DuckDB Binder/Planner/Optimizer 统一承担绑定、定型、去关联和关系改写。
  主链路不再重复维护另一套通用 Analyzer/关系优化图。
- [x] **分布式物理计划**：对全部准入原生图明确证明来源、字段及完整计算域；
  Hash/Broadcast/Gather/状态合并等按实际合同选择，不能把本地计划直接复制到每个分区。
  合法完整 Gather 是正确策略，但必须遵守资源限制，不能将其宣传为已分布式扩展全部算子。
- [x] **Worker 交接**：固定来源/端口、类型与图能力可跨实例恢复；本地绑定/优化/物理生成由
  固定 DuckDB 执行；未知图、旧能力、错来源/覆盖在正确边界拒绝，沿用既有 Attempt 选择与重算。
- [x] **覆盖与切换**：对现有支持能力建立逐类矩阵，每项有原生路径或明确的独立非查询边界；
  新路径端到端与差异验证通过后切换默认。拒绝或执行失败不自动转旧计算链重试。
- [x] **旧链退出**：正常新业务查询不再生成旧自有关系/局部算子计算图；
  删除已无生产消费者的重复转换/优化实现；必要历史 reader/运维入口明确标识并隔离。
- [x] **最终制品**：基于最终差异选择一次完整匹配范围验收，覆盖组合、参数/权限/失效、
  多分区/空/NULL/重复、协议拒绝、取消/错误清理与受影响的输出丢失重算。
  本地提交与文档保持一致，未验证的生产多机、容量、HA 不作完成承诺。
- [x] **main集成**：全部迁移门槛及最终验收通过后，将本任务完整改动安全合并main，报告合并状态；不推送。

M5C本批范围与证据见[原生AQE](native-adaptive-planning.md)；这不是默认入口切换或旧链退出的完成证明。

## 推进原则

1. 先按源码和现有测试核对能力矩阵，再按独立完整行为批量迁移；审计项不等于已实现。
2. 成熟机制先读固定上游源码及测试，DuckDB 负责关系/本地计算，Spark 负责分布式参照，
   PG 负责前端协议与绑定/权限接入；记录实际版本与保留差异。
3. 功能迁移阻塞、职责/入口切换阻塞与可后续性能优化分开列，避免为无限优化拖延退出旧链。
4. 每批最小完整闭环，聚焦验证与本地提交；不推送。核心职责/状态权威变更先讨论。
5. 验证统一走测试 runner，沿用有效证据，不因提交或文档收尾重复运行测试。

## 当前阶段与剩余工作

主功能代码已完成本轮接入；剩余重点是交互验证、已发现故障修复与最终集成，不继续按零散函数扩展范围。

| 阶段 | 当前实现 | 验证状态/边界 |
|---|---|---|
| M1 类型与表达式 | 全部准入业务统一公共 Binder；普通除法/AVG/整数 SUM 公开边界、标量、CAST、参数和 Describe 已接 | 所选类型/函数及 generic/custom 专项已通过；所选组合矩阵已通过，无约束 NUMERIC 保持明确拒绝 |
| M2 完整域与关系 | 固定 files/URI/typed empty、Join、聚合/分组集合、集合、窗口、VALUES、CROSS/USING/DISTINCT ON、series/ProjectSet 已接 | 准入但无分布证明的图保留同一内核完整 Gather，不回旧计算链 |
| M3 子查询 | 词法 SubLinks、Mark/Single/Delim、量化 owner 与 VALUES 组合由同一内核构造和去关联 | CTE/set/相关 AVG/EXISTS 的 scope 身份与类型协调专项通过；RowCompareExpr、一般 LATERAL 保持既有未准入边界 |
| M4 写入与入口 | PG INSERT SELECT、CLI/内部表/metadata/文件/Hudi入口已接原生；Hudi编译前物理→逻辑列投影 | 所选 INSERT、internal、file、Hudi及 Range 表候选验证通过；metadata 与集群交互已通过，提交权威不变 |
| M5 分布式规划 | 固定统计 Auto、显式 Hash/Broadcast、安全计算键、扫描分区、已有 Hash 复用、原生状态合并、RangeSort及原生 AQE 已接 | Range 完整行序/表候选/丢输出重算与协议专项通过；min/max 分桶不保证均衡，通用属性/成本优化不作为无限扩功能的前提 |
| M6 默认入口 | PG 新业务默认 native；CLI PG方言与权限保留；off 拒绝新准备，既有有效 generic native 缓存不重解释 | native-default、公共 Analyzer、scope、CLI门禁专项通过；原生组合长用例在20261030T003959Z-a1633718通过；此前间歇输入下载故障根因仍未关闭 |
| M7 旧链退出 | PG旧 Query converter、业务物理 planner、GraphBuild 生成和私有旧 cache 壳已实际删除；正常 C++入口只接 native，旧 saved 值显式历史入口隔离 | 静态防回流/模块检查及历史CLI门禁通过；旧 codec、源/目标 metadata binding、旧执行制品恢复保原合同 |

### 当前交付状态

迁移实现、59项检查及Console/Hudi增量曾在候选dbb2fc9完成验收。最后快进时main新增1c4fedc异步RPC，安全快进拒绝；未覆盖双方工作。现已同步为79e6f04并补充原生异步能力准入。构建通过，追加交互已完成9项通过；用户随后明确要求完成合并、不再跑全部测试，已停止余项并保留interrupted报告。按更新后的验证要求已完成本地main集成，不推送。

### 保留的历史诊断与验证边界

旧基线曾有一次1329字节来源下载在3004ms时watchdog取消，根因未确定；该事件发生在08:09，不能归因于随后08:59的合盖休眠。当前类型化RPC制品的整链路、来源下载、端点替换、跨进程与缓存churn验收未复现。保留原现场与阶段诊断，不宣称历史事件已定因或修复。该未复现历史诊断不作为当前版本存在同一故障的证据；完成结论限定最终制品的迁移功能及所选验收，不承诺所有负载、物理多机、HA或绝无偶发传输故障。

原生 Query/CLI、scope 与 Range 的分项实现和上游证据分别见
[统一 Analyzer](native-analyzer-unification.md)、[Auto与计算键](native-auto-join.md)、
[RangeSort](native-range-sort.md)及[传输边界](../reference/protocols/transport.md)。
`cspark_pg_adapt_plan` 仍拥有 native 参数重绑、ACL、INSERT 与 EXPLAIN 的必要入口；
删除的是旧 PG Plan→自有图生成闭包，不按函数名删除正常交接。

保留本地系统/元信息查询的PG处理，不开放未支持的COPY/CTAS/RETURNING/ON CONFLICT等；
旧BoundPlan/LocalPlan/Task reader不因主链退出而重新解释版本。生产 native 信封已改为独立 NativeQuery，来源和 INSERT 目标改为 SourceBinding；旧 BoundPlan codec/lowering 仅编入测试 fixture 库。
不以删除整个类型作为完成指标。

## 基线集成

分组集合批次 `4eb032b` 后，将main `bb3b260` 同步入任务分支，保留gRPC、
TaskSet FIFO/状态通知及Shuffle writer演进。原生Worker复用现行DuckDBShuffleWriter，
显式传递PartitionWriteMode，成员inventory继续广告Task18/Remote7并保留status1/lease1。
所选交互验证为原生片段/网络/PG、Task协议与成员、结果消费、typed execution、transport、
Shuffle物化及文档/模块检查；网络子Worker显式走partitioned buffering。
准备报告 `runs/test-runner/20261029T165923Z-b8796f91/report.json` 通过；
交互报告 `runs/test-runner/20261029T170619Z-955ba10d/report.json` 所选10项引擎/合同及documentation通过。
小规模分区缓冲验证不构成内存压力spill或物理多机容量证明。
这不是迁移完成或向main交付，仍须继续下列入口/能力门槛。

## 分批实施记录（历史制品）

以下分项保留其实施时的范围和证据；其中“下一批”“未完成”只描述该制品时点。当前剩余工作以上方阶段表及最新main交互验收段为准，不将过去的缺口重新列为当前未实现，也不把历史通过外推到新组合制品。

M1首批公共类型字面值与参数已完成：14个PG公共类型表示，typed literal/NULL跨codec/独立实例，
text/binary Portal重绑定、固定NUMERIC参数及UTC时间点验证，五项聚焦证据见[本批记录](native-types-parameters.md)。
未定标分数NUMERIC等原有限制保持；不能据此标记M1全部完成。
M1第二批已接公开scalar合同与乘除：原生builder/22类跨实例执行、16个PG组合和8次参数重绑定，
实际差异及五项验证见[标量记录](native-scalars.md)。还须按整体矩阵核对剩余组合，不能凭代表性测试宣布全能力齐平。
M2首批原生Join完整域已完成：无Hash资格comparison Join及ANY完整Gather，
Task16能力隔离、21网络场景/输出丢失重算、29个PGJoin及参数重绑定，八项聚焦证据见
[完整域记录](native-complete-join.md)。这是本地原生来源上的闭合Join，不代表已接所有来源/Delim图。
M2固定对象来源已接通：原生Query到Stage保留精确对象列表，Task17门禁复用既有Worker对象配置，
7项验证含两Worker共享file URI/重复域/缺失清理/输出丢失重算，见[对象来源记录](native-object-sources.md)。
实际S3/HDFS服务互操作、扫描Split配置齐平仍待后续对应证据，不能据此全部打勾。
M2四种INTERSECT/EXCEPT已接v12与Task18，复用原生bag/NULL语义和完整闭合Gather；
十项选择含PG/网络/URI/重算及版本拒绝通过，见[集合记录](native-set-operations.md)。
M2聚合独立描述已接v13：DISTINCT/FILTER、stddev/var、covar/corr、regr_avgx/y与布尔聚合，
保留原生去重/CTE/Join改写和真实partial资格，七项证据见[聚合记录](native-aggregate-expressions.md)。
退化CORR按DuckDB为NaN的差异已明确，不沿旧PG额外guard。
GROUPING SETS/ROLLUP/CUBE与GROUPING已接v14，已补齐混合聚合暴露内部HUGEINT的切分保护，
证据见[分组集合记录](native-grouping-sets.md)。取值/偏移窗口、窗口FILTER与已有统计函数已完成实现及九项所选验证（Query15/Task19），
COUNT参数向量与REGR_COUNT已接Query16/Composition8并通过七项所选验证，
REGR_COUNT采用明确的BIGINT宽度兼容映射，见[计数记录](native-aggregate-expressions.md#count参数向量与regr_count)。
typed numeric/calendar RANGE已接Query17/Task20并通过九项所选验证，见[帧记录](native-window-frames.md#有类型range偏移)。
公共 NativeAnalysis 的值合同、无数据 Binder 分析器、独立 Describe resolver/RPC 及 C ABI 已实现，
Query18/Composition10 承载分析模板与 VALUES 类型元数据，具体边界见下节。
PG prepare/analyze 已在含 VALUES 的 scope 树中消费公共分析结果，生产载荷和 Worker ExpressionGet 已接通，
所选生产验证见[VALUES 接入](#原生-values-接入)。Cross/USING/NATURAL/alias 和 DISTINCT ON 的 Query19
所选验证已通过，见[关系语法接入](#原生关系语法接入)。Query20 核心首批和 Query21 VALUES 单元格组合
已取得各自聚焦证据，见[SubLinks 接入](#原生-sublinks-首批接入)与[VALUES 组合](#values-单元格-sublinks-组合)。
复杂 owner 的 Parsed QueryNode 阶段承载已实现并取得所选证据，见[阶段承载](#复杂量化-owner-阶段承载)；
M3 旧能力矩阵全覆盖审计、series/ProjectSet 和入口切换门槛仍未完成。
普通无表 SELECT1 的 PG 本地分类保持，VALUES/series 本已属于 business；
默认切换、写入入口和旧链退出门槛仍未达成，整体目标继续进行。

## 共享原生分析交接

共享 NativeAnalysis 首批实现 metadata-only 合同；后续 PG 生产类型装配已接入，分别记录如下。
当前协议的唯一维护位置是[共享原生类型分析](../reference/protocols/frontend-master.md#共享原生类型分析-v1)，
模块归属见[模块参考](../reference/modules.md)；这里区分已经实现的内核交接与剩余迁移。

### 已实现的交接

共享分析不再只是接口设计：`plan/native_analysis` 提供 metadata-only 值与 codec；
`native_planning/analysis` 复用 `query_internal.hpp` 的来源绑定和 QueryNode builder，
从原生 Binder 获取字段/表达式真实类型；master、CLI 组合层及 frontend C ABI 已有独立 Describe 链路。
实例内观察器在绑定后移除，精确表达式身份和响应完整性由校验器检查；
opaque 内核类型保留，不为适配已有 DataType 隐式窄化。
具体 purpose、NUMERIC、观察 ID、版本和大小规则只维护在上述协议文档，不在这里复制规范。

实现不创建分布式计划或执行运行态，也不扫描来源数据。
固定 DuckDB `CreatePlan(unique_ptr)` 仍先经 `OptimizeStatement`；隔离实例没有 remote catalog，
本批不执行 logical-plan 优化，但不能扩张成“没有进入任何名为 Optimizer 的入口”。

### PG 生产交接

共享分析首批没有改 PG prepare/analyze，也没有开放原生 VALUES runtime；
后续接入已消费同一合同，见[原生 VALUES 接入](#原生-values-接入)。
分析 magic、响应及 no-execution 约束继续由[协议文档](../reference/protocols/frontend-master.md#共享原生类型分析-v1)维护，
不因 PG 接入而允许把分析模板作为执行计划提交。

### 源码与验证范围

本批核对固定 DuckDB 2.0.0 的 `src/planner/planner.cpp::CreatePlan`、
`src/optimizer/optimizer.cpp::OptimizeStatement`、`src/function/function_binder.cpp` 的
NULL handling/bind-expression callback、`src/parser/literal.cpp` 及
`test/common/test_literal.cpp`，以及 VALUES Binder 的
`src/planner/binder/tableref/bind_expressionlistref.cpp`。采用公开 Planner API、SPECIAL_HANDLING 与绑定后移除观察器；
独立实例没有 remote catalog，不触发该版本的远程语句重写，也不调用关系逻辑优化或执行。
NUMERIC 字面值保留小数位，整数形式增加零 scale 的小数点避免走 HUGEINT 字面值路径。
这是 owned 元数据适配和类型观察机制，不新增通用类型推导或执行状态权威；未运行 DuckDB 上游测试。
本批新增 `native_analysis` / `native_analysis_network` 检查源码覆盖：无数据绑定、
VALUES 精确共同类型与派生计算、重复/冲突/缺失观察 ID、opaque HUGEINT、固定来源、
RPC/异步 C ABI、错误 SQLSTATE、purpose 拒绝及无 Query/调度副作用。
验证：`20261029T184101Z-dc96e76b` 的既有 native_fragment/native_fragment_network、
pg_adapter、bound_plan、module_boundaries 通过；新分析测试暴露 ID 的 native cast、VALUES 列名
以及测试构造提前折叠 no-op CAST 的问题，已修正。
最终 `native_analysis` 在 `20261029T184352Z-ef470c62` 通过；
`20261029T184408Z-33fbaa94` 已构建 CLI 主程序，
`20261029T184425Z-6e41154d` 的 native_analysis_network、module_boundaries 和 documentation 全部通过。
初次增量编译曾错误调用 private Planner 重载，已恢复公开 API；这是编译错误，非环境依赖故障。
不能据无数据 Binder 合同宣布 PG Prepare/VALUES 全链验收完成。

## 原生 VALUES 接入

本批在共享分析基线 `9655531` 上接生产链：`native_prepare_scope` 自底向上处理 VALUES、
派生/CTE/集合与当前 scope 的结构化表达式，在缓存 Describe 前通过公共 Binder 分析落实
PG OID/typmod/coercion、合法表达式重绑及最终公开边界；`resident.c` 负责 PG 侧异步请求和清理。
该过程保留原函数 ACL，不调用旧 GraphAdapter 类型公式或 PG 业务 Executor。
生产 Query18 和分析模板共用 `binder_types`：除法使用 `/`，多态内核返回类型不被 nominal hint
窄化；既有 TextMeasure/TextPosition INTEGER ABI 和用户显式 CAST 保持。旧 Query<=17 不重解释。
具体值/类型规范只维护在[VALUES 协议](../reference/protocols/frontend-master.md#原生-values-与-pg-类型交接)。

Worker 合同新增真实 LogicalExpressionGet 的格式14/Task21，保留完整 Single 域；
纯 VALUES 不伪造源文件或把整袋复制进各分区，优化消去后按实际剩余图选协议。
图恢复重验 VALUES 标志及单 child/行宽/类型/预算，不顺带开放任意 ChunkGet 等节点。
旧 Worker20 在派发前拒绝，Remote7、Attempt/有效输出与恢复权威不变。
协议细节见[Task21](../reference/protocols/task.md#task-v21-原生-values-图)。

VALUES 批次完成时仍待 Join 语法/DISTINCT ON；其后接入见[关系语法批次](#原生关系语法接入)。
series/ProjectSet、SubLinks、写入与默认切换仍待后续，不能据 VALUES 批次标记整体完成。
普通无表 SELECT1 继续 PG 本地分类；lateral/相关 VALUES、单元格 SubLinks、超精度/无限 NUMERIC
与未定标动态分数参数不因本批放宽。公开输出无适配时仍需明确边界 CAST 或拒绝。

### 源码依据与适配差异

本批 Worker 实现实际只读核对固定 DuckDB 2.0.0 归档中的
`src/include/duckdb/planner/operator/logical_expression_get.hpp`、
`src/planner/binder/tableref/bind_expressionlistref.cpp` 及 parser 的
`values_list_without_brackets.test` / `values_list_error.test`：
保留原生整列共同定型、expected names/types 和 ExpressionGet+DummyScan 形状。
另核对 common_subplan_optimizer、join_order/relation_manager、
relation_statistics/relation_statistics_operator、window_self_join 的相关路径；
未因这些路径未见 ChunkGet 就推断所有 optimizer 都无该节点，也未预开其他节点能力。
PG 接入实现实际核对 PostgreSQL **17.4** 的以下具名源码与测试：

- `src/backend/parser/parse_coerce.c::coerce_to_target_type` / `coerce_type_typmod`：合法类型与 typmod coercion；
  `parse_oper.c::make_op`、`parse_func.c::ParseFuncOrColumn`：类型改变后按 PG API 重绑调用签名。
- `src/backend/nodes/nodeFuncs.c::query_tree_mutator_impl`：在明确 scope 边界内更新表达式及派生引用；
  `src/backend/utils/cache/plancache.c::CompleteCachedPlan` → `PlanCacheComputeResultDesc`：
  必须在 PG 冻结缓存结果描述前装配类型，不能只在 Execute 改返回值。
- `src/test/regress/sql/select.sql` 119–144 的 VALUES Join、派生及 UNION ALL；
  `src/test/regress/sql/with.sql` 1044–1056 的 typmod 签名边界，仅作前端定型约束参照，
  不据此开放递归 CTE。上游测试未在本批运行。

采用差异是共同类型与表达式类型由 DuckDB 决定；PG 只按合法机制装配 coercion、调用签名、
排序元数据及 Describe，原函数 ACL 身份保留。不新增 PG 业务执行或状态权威。
VALUES 批次先覆盖 VALUES 及其受影响 scope；关系语法批次扩展 Query19 特征，
SubLinks 批次进一步从完整词法 root 分析相关 scope。
其他 scope 尚未全量迁移，不能据这些批次声明所有 PG 分析/表达式都已采用该公共内核。

### 验证状态

新增 `pg_native_values` 专项按 Simple/Extended、Statement/Portal Describe、固定 NUMERIC 参数、
泛型/custom 计划、纯 VALUES 与派生/CTE/集合/混合来源/聚合/窗口选择用例验证生产交接；
原生片段/网络检查跨实例数值/NULL/重复与旧 Worker20 拒绝，分析检查 Query18 生产定型与无数据合同。
本批基线 `9655531`，最终范围证据如下（均经统一 runner）：

- `20261029T185255Z-318f54e0`：PG 扩展、CLI 及所选测试构建和注册预检通过。
- `20261029T185323Z-c45e4a22`：native_analysis、task_protocol、pg_gateway 通过；
  此报告整体失败，暴露生产 format14 Stage gate、Registry 测试写死旧能力版本、
  新 VALUES 恢复 fixture 的列名签名错误，均已修正。资源机制和类型比较没有放宽。
- `20261029T185502Z-f7786b45`：native_fragment 与 cluster_registry 通过；
  新 PG VALUES 场景的全部断言及验收文件已经完成，但脚本漏 return 误入其他场景，已修正测试控制流。
- `20261029T185600Z-a1b274d3`：pg_native_values、既有 pg_native_query、
  native_fragment_network、module_boundaries、documentation 全部通过。
  覆盖 Statement/Portal Describe 一致、generic/custom、纯/混合来源、完整域、跨实例恢复及 Worker20 拒绝。

没有按提交重复运行已覆盖的入口；这是本批聚焦验证，不替代整体切换后的最终回归。
源码证据不等于运行了上游测试；未承诺物理多机、容量或生产 HA。
本批本地提交，不推送，整体迁移及 main 集成门槛仍未完成。

## 原生关系语法接入

本批基线 `bd7a34f`，接入 CROSS/comma、USING/NATURAL、Join alias 和 DISTINCT ON。
Query19/Composition11 的新增键表达式、C ABI 尾字段及分析18/19兼容规范只维护在
[关系语法协议](../reference/protocols/frontend-master.md#原生关系语法与-distinct-on)，不另建私有表示或执行算法。

PG 使用 parser 已绑定的条件及 Join 输出，`flatten_join_alias_vars` 保留合并列、FULL COALESCE、
列顺序/标签和 NULL 扩展；CROSS/comma 转为已有 INNER+TRUE 二叉关系，WHERE 不混入 ON。
`native_scope_needs_analysis` 在 VALUES 或新关系特征及其父 scope 中继续使用共享 Describe，
合法装配调用签名和类型，原函数权限保留。未将所有普通映射表 scope 切换到新定型入口。

master 构造原生 DistinctModifier 键，继承原生 Binder 的 order-aware 首行选择；
实际 DISTINCT ON/CrossProduct 保留完整 Single 域，普通全元组 DISTINCT 的 HashDistinct 资格不放宽。
没有排序或排序并列时不承诺稳定挑选；关系批次当时未接 SubLinks，后续首批见下节。
该关系批次未开放一般 LATERAL、递归 CTE与ProjectSet；受限ProjectSet后续见[Query22迁移](native-generators.md)。
Worker 既有原生 LogicalDistinct/CrossProduct codec 已覆盖所需图，本批不新增 Task 版本；
真实图含 VALUES、窗口或集合时仍按其已有格式能力核验，不重解释历史计划。
默认切换、写入、series/ProjectSet、SubLinks 及旧链退出仍未完成。

### 源码依据与差异

PG 接入实现实际核对固定 PostgreSQL **17.4**：

- `src/backend/optimizer/util/var.c::flatten_join_alias_vars`（约744行）：展开已绑定 Join 别名表达式；
- `src/backend/parser/parse_clause.c` 的 `buildMergedJoinVar` 及 Join 分析路径（约1242/1400/1666行）：
  INNER/LEFT/RIGHT/FULL 的合并列、FULL COALESCE 与列序；同文件约3069行的 DISTINCT ON 绑定；
- `src/test/regress/sql/join.sql` 与 `select_distinct_on.sql` 的 Join 合并/别名及选首行语法场景。

DuckDB 内核/Worker 核对固定 **2.0.0**：

- `parser/result_modifier.hpp::distinct_on_targets`、`bind_select_node.cpp::PrepareModifiers/BindModifiers`，
  以及 `plan_query_node.cpp` 将排序复制到 `LogicalDistinct.order_by` 的路径；
- `execution/physical_plan/plan_distinct.cpp`（约57–82行）的 ordered FIRST 实现，
  `serialize_logical_operator.cpp` 的 type/targets/order_by 字段200/201/202，保留完整原生 codec；
- DISTINCT ON、NULL、排序及 Cross/USING 的上游用例：`test_distinct_on.test`、
  `distinct_on_order_by.test`、`distinct_on_nulls.test`、`test_cross_product.test`、`test_using_join.test`。

采用 PG 语法绑定/alias 展开及元数据装配、DuckDB 关系绑定与局部选择；
不导出 PG 物理 Join/Sort/Unique，不自建另一套选首行或分布算法。上游源码不等于运行了上游测试。

### 验证状态

新增 `pg_native_relations` 聚焦 Simple/Extended、Statement/Portal Describe、generic/custom、
CROSS/comma 的空/NULL/重复、USING/NATURAL/FULL 合并/alias、类型重绑和 DISTINCT ON
表达式/隐藏键/多键/排序切片。原生分析和 codec 检查版本/作用域/表达式键身份；
Worker 仍沿原完整域与普通 HashDistinct 的既有拒绝边界。
本批基线 `bd7a34f`，最终范围证据如下（均经统一 runner）：

- `20261029T190412Z-79e83d67`：所选 CLI/PG 扩展与测试构建、注册通过。
- `20261029T190504Z-5b7fe67f`：native_analysis、bound_plan、pg_adapter、pg_native_values、
  module_boundaries 通过；混合类型 FULL USING 暴露 PG 已声明 NUMERIC typmod 未复制到 owned Expr。
  修正只传递 `exprTypmod` 的 precision/scale（参照 PG nodeFuncs.c::exprTypmod 的 COALESCE 路径），
  不重算共同类型、不放宽生产 projection 校验。
- `20261029T190638Z-1227b74c`：pg_native_relations 全部通过，含宽整数与 DECIMAL 合并。
- `20261029T190728Z-3f625b10`：旧 pg_native_query 的 CROSS 负例已失效，实际启动百万行查询并超时。
  现将原 SQL 改为正向 EXPLAIN 准入检查，结果/袋次数由新 relations 专项验证；未改变原来源 fixture 或放宽超时/并发限制。
- `20261029T191143Z-661e5727`：修正后的既有 pg_native_query 通过（91.25秒），
  relations、adapter、module_boundaries 通过；新缓存结构检查暴露固定 DECIMAL 参数的 NULL 模板与文字载体差异。
- `20261029T191519Z-7e0e5033`：最终 pg_adapter、pg_native_values、pg_native_relations、
  module_boundaries、documentation 全部通过。相同固定 DECIMAL 类型的合法字面值载体可重绑，
  DISTINCT ON 键和 VALUES 行/单元格结构改变仍拒绝；未重复运行不受此窄规范化影响的旧查询专项。

这是本批聚焦验证，不替代整体默认切换后的最终验收；未运行上游测试，未验证生产容量、物理多机或 HA。
本批本地提交，不推送；整体目标及 main 集成仍未完成。

## 原生 SubLinks 首批接入

本批基线 `25f2bc8`，是 M3 核心首批，**不勾选 M3 整体完成**。
Query20/Composition12 已保存词法 parent、Scalar/Exists/Any/All 描述、完整 BOOLEAN test，
以及受校验的 outer-ref/subquery/RHS-column 私有值；具体格式和预算只维护在
[SubLinks 协议](../reference/protocols/frontend-master.md#原生-sublinks-与词法作用域)。
不能把完整布尔树缩成单个比较，也不能用文本 alias 猜测多层外引用。

PG 导出 parser 已绑定的 SubLink 和 PARAM_SUBLINK 序号，保留其作用域/结果元数据与原函数 ACL。
共同分析对相关查询必须绑定完整词法 root，仅观察当前 scope，不能将 RHS 拆成独立 Binder 输入。
master 构造原生 SubqueryExpression，scalar/EXISTS/量化语义统一由 DuckDB Binder 与去关联处理。
多层捕获、同名 alias 遮蔽和 CTE 所在词法环境由块身份表示，不向 Worker 传 PG SubPlan 或私有 Apply。
空/NULL 三值逻辑、COUNT0 和标量多行错误沿固定内核；不因此增加 PG 本地业务执行。

实际 Mark/Single/Delim 或固定 scalar FIRST/cardinality-error 图采用格式15/Task22，
保持整个特殊依赖域 Single 完整输入；Worker 重验真实图、闭合 Delim 类型域与 guard 签名，
拒绝尚未去关联的 BoundSubquery、depth>0 列和游离 DelimGet。
普通 SEMI/ANTI 等已去关联图若满足原有 Hash 证明，保留已有分布和最低能力，不因 Query20 一律升档。
协议及错误边界见[Task22](../reference/protocols/task.md#task-v22-闭合子查询图)；
原有来源固定、输入覆盖、取消、Attempt 和完整输出权威不变。

### 明确剩余边界

直接单比较已扩展原 owner 聚合/窗口/GROUPING，精确形态由 `plan/native_subquery.hpp` 共用判别：
RHS 单列、右侧裸 marker1、左侧无 RHS marker，根为 `= <> < > <= >=` 六种比较之一。
形态判别仅穿透透明分析包装；根/RHS 的真实 CAST、复杂 BOOLEAN 树或 RHS 多列不能伪装成直接形式。
lhs 内已有 CAST 原样保留，不把正确的 owner 运算改写到 RHS。
直接 ANY 让 SubqueryExpression.child 在 owner Binder 中绑定；ALL 沿官方比较取反加 NOT。
root/lhs/RHS 观察器均保留；RHS 的额外单列恒等投影只记录比较转换前类型。
BOOLEAN metadata 观察不执行数据，也不把 owner 表达式挪入 RHS。
核心首批当时对复杂 BOOLEAN test 中的 owner 聚合/窗口/GROUPING 保留 PG/owned 拒绝门槛；
后续阶段承载已替换该限制，见[阶段承载](#复杂量化-owner-阶段承载)，仍不能类推任意ANY/ALL表达式。
RowCompareExpr 未由这些批次开放。
该Query20批次未接一般 LATERAL、递归 CTE、目标SRF/ProjectSet；受限ProjectSet后续见[Query22迁移](native-generators.md)。
VALUES 单元格 SubLinks 的后续 Query21 接入见[组合批次](#values-单元格-sublinks-组合)。
原生子查询组合及旧能力矩阵还须继续核对，不能用本批代表性场景代替全部迁移。
完整 root 分析也未推广到所有普通映射表 scope；写入、series/ProjectSet、默认切换及旧链退出仍有独立门槛。

### 固定源码依据与适配差异

本批 PG 实现实际核对固定 **17.4** 的 `src/backend/parser/parse_expr.c::transformSubLink`、
PARAM_SUBLINK 结果序号合同、`src/backend/nodes/nodeFuncs.c` 的 Query/SubLink 遍历，
以及 `src/test/regress/sql/subselect.sql` 的相关用例。
采用 parser 的词法与绑定身份及合法结果元数据装配，不采用 PG 物理 SubPlan 执行或算法选择。

DuckDB **2.0.0** 实际核对 `src/planner/binder/expression/bind_subquery_expression.cpp`、
`src/planner/binder/query_node/plan_subquery.cpp`、`src/planner/subquery/flatten_dependent_join.cpp`，
`src/parser/peg/transformer/transform_expression.cpp` 1368–1374/1404–1410 的
NegateComparisonExpression + OPERATOR_NOT ANY，以及标量 FIRST/cardinality-error 路径。
直接单比较使用原生 ANY child，在 owner Binder 绑定 lhs；ALL 使用 NegateComparisonExpression + NOT。
其余完整布尔 test wrapper 使用 TRUE=ANY(predicate)，ALL 使用 TRUE<>ANY + NOT，
沿上述原生 primitive 保留 NULL/empty 真值，不把复杂 test 压缩成首个比较。
适配的是值输入、词法引用和闭合依赖域，计算及去关联由同一 Binder 承担；
没有复制另一套去关联/三值逻辑引擎，未宣称迁移全部 Mark/Delim 分布式策略或运行了上游测试。

### 验证状态

新增 `pg_native_subqueries` 聚焦 3VL、NULL/空 RHS、标量空结果/COUNT0、多层外引用、
alias 遮蔽、CTE、缓存/Describe 和标量多行错误；
`native_fragment_network --subqueries-only` 的8个场景单独覆盖特殊图与普通已去关联图，
原生分析/codec 还核对词法/作用域、量化 test 错层拒绝与 purpose 边界。
后续直接形态 fixture 新增 COUNT ANY/ALL、ROW_NUMBER ANY 和 HAVING COUNT ANY，
包括 root/lhs 透明观察器，复杂 owner test 的拒绝边界保持。
本批基线 `25f2bc8`，选定范围证据如下（均经统一 runner）：

- `20261029T192741Z-2acd74ac`：CLI、PG 扩展及所选测试构建/注册通过。
  初次配置遗漏新测试 area 标签、初次编译错用 ExpressionIterator 头路径，均已修正；不是依赖 bootstrap 故障。
- `20261029T192844Z-98fc62c3`：PG core、native_analysis、task_protocol、cluster_registry、
  pg_adapter、bound_plan、module_boundaries 通过。网络 fixture 将消费者重试计入生产者修复而失败；
  按精确 stage/task 分开断言生产者失效/attempt1 与消费者 fetch_failed/attempt1，未改调度代码。
- `20261029T193245Z-17d4ddc3`：native_subquery_network、native_analysis、pg_adapter、module_boundaries 通过；
  新 owner 比较的真实 PG 分析暴露 RHS 观察包装未透明识别。已保留 RHS 真实类型观察并修正直接形态判别。
- `20261029T193538Z-455c515f`：最终 pg_native_subqueries、native_analysis、pg_adapter、
  module_boundaries、documentation 全部通过，含 COUNT ANY/ALL、ROW_NUMBER ANY、HAVING COUNT ANY、
  root/lhs/RHS 完整观察 ID、缓存参数/Describe/权限撤销和标量多行错误。
- `20261029T193757Z-f605bc12`：既有 pg_native_values、pg_native_relations、native_fragment 和 documentation 通过。
  网络恢复 fixture 的已通过证据不受仅分析直接形态/RHS 观察包装修正影响，未重复整个旧网络套。

这是 M3 核心首批的聚焦验收，不替代剩余子查询能力核对或最终默认切换验收。
该核心批次尚未接 VALUES 单元格 SubLinks，后续组合见下节；复杂 owner test 仍待补齐。
未验证生产容量、物理多机或 HA。
本批本地提交，不推送；完整迁移及 main 集成门槛仍未完成。

## VALUES 单元格 SubLinks 组合

本批基线 `cd4cbbb`，补 M3 的 VALUES cell 组合，不代表复杂 owner parsed-QueryNode 阶段提取完成。
Query21/Composition13 的精确定型语义、C ABI 尾标志与兼容规范维护在
[VALUES/SubLinks 协议](../reference/protocols/frontend-master.md#values-单元格-sublinks-的原生定型)。

完整 scoped DAG 含任意 RTE_VALUES 时，新 PG 载荷统一选择21；普通 VALUES 和 literal mini-analysis
也使用此语义，避免同一3/2表达式写在普通 VALUES 被 hint 窄化，而包入 SELECT 后变 DOUBLE。
同载荷所有 VALUES 由同一 builder 按真实 cell CAST/typed NULL 绑定，不再按 input Schema hint 额外强加 CAST，
共同类型由 DuckDB ExpressionList Binder 决定。Query<=20 的意义保持，生产结果 Schema 严格验收不放宽。
无 typmod NUMERIC 的 all-NULL 列仍只使用既有“全部单元为 Const NULL”判据，导出真实
CSPARK_PG_NULL DECIMAL(38,0)，不依赖 hint CAST；混合 NULL 仍未定型参与共同类型，真实用户 CAST 保留。
现有 scalar/EXISTS/量化子查询的词法、三值与错误边界沿用，不新增 Task：实际特殊域仍 Task22。

PG 为目标 VALUES 列在 analysis-only WHERE 增加恒真 NULL/not-NULL observer probe，
保留完整词法 root 绑定、仅观察该 input 的列类型，不往结果追加 probe 列。
按实际观察结果装配固定 PG coercion 后再导出生产载荷，不调用旧共同类型公式，
metadata 不执行数据，也不通过额外 SQL 扫描推导类型。
VALUES 批次保留的复杂 BOOLEAN owner 门槛由后续[阶段承载](#复杂量化-owner-阶段承载)处理；
RowCompareExpr 和一般 LATERAL 等限制保持，不使用 ROW/相关多列标量包装替代该阶段。

### 固定源码与差异

实际核对 PostgreSQL **17.4** `src/backend/parser/analyze.c::transformValuesClause`
约1480/1592行，以及 `src/test/regress/sql/subselect.sql` 702/712/720的 VALUES 子查询组合。
采用 PG 合法行/列/输出描述和 coercion 装配；共同类型及实际表达式语义仍归 DuckDB。
固定 DuckDB **2.0.0** `src/planner/binder/tableref/bind_expressionlistref.cpp` 的
InsertBinder → MaxLogicalType → Normalize → PlanSubqueries 路径决定整列共同类型与 SubLinks 绑定。
适配是删除 Query21 的额外 schema-hint CAST，不移除真实用户 CAST，不另造类型推导或改执行/恢复权威；
源码证据不表示本批运行了上游测试。

### 验证状态

本批在既有 `pg_native_subqueries`/原生分析专项补 VALUES scalar 的重复/零行结果、
3/2 DOUBLE、typed NULL、CTE、参数、CASE/COALESCE、LIMIT 与标量多行错误的 DuckDB oracle 对照。
以 `cd4cbbb` 为基线，经统一 runner 验证：

- `20261029T194554Z-492cbe2c`：初版构建/注册通过。
- `20261029T194837Z-9f90e42b`：Query21 native_analysis、pg_adapter、bound_plan、
  既有 pg_native_values/pg_native_relations 与 module_boundaries 通过；source-dependent VALUES 的切分失败。
- 修正依据原生 ExpressionGet 可附带 PlanSubqueries 后的源聚合，实际 VALUES 图始终完整 Gather/Single，
  不伪装成新 subquery feature，不改变 format14/Task21 与既有恢复权威。
- `20261029T195114Z-d5791d6d`：native_subquery_network、native_fragment、module_boundaries 通过；
  宽化到 DOUBLE 后暴露完整 root 的旧 PG Var 声明。Describe 前同步已有 VALUES/derived/CTE 声明，
  保持 RTE/子查询身份，无新类型公式，未放松 C ABI 列类型契约。
- `20261029T195520Z-88e4f8eb`：最终 pg_native_subqueries、pg_native_values、
  pg_native_relations、pg_adapter、module_boundaries 与 documentation 全部通过。
  包含普通 `VALUES(3/2)` 与 `VALUES((SELECT 3/2))` 的同一 DOUBLE 行为、NULL 与参数重绑、
  原生 CASE/COALESCE/LIMIT 对标量多行错误的 oracle 行为。

本批本地提交、不推送；这不表示复杂 owner 阶段提取、M3 全能力或整体迁移完成。

## 复杂量化 owner 阶段承载

本批基线 `fe578f6`。只有复杂量化 test 含 owner aggregate/window/GROUPING 时，
在原生 Parsed QueryNode 内增加分阶段隐列；普通查询和原单比较 direct route 保持。
owned 词法/SubLinks 描述、Query 版本、Task22 特殊闭合域及恢复权威均不增加新协议。
这是一项明确组合的实现及所选验收，**不表示 M3 旧能力矩阵已全覆盖或整体迁移完成**。

### 阶段与消费边界

- core 只捕获 Column、精确 group 表达式、原生 aggregate 和 GROUPING，
  不将任意 CASE/CAST/scalar 包装提前放入 core。
- 原 HAVING 以 core HAVING TRUE 保持无显式 aggregate 的全局组信号；
  真实 HAVING 在 post-aggregate / pre-window 层原样过滤。
- window 单独一层，最终 CASE/CAST/scalar、DISTINCT、ORDER 和 slice 仍在其原消费位置，
  保留未选择分支和过滤后的窗口输入边界，不用提前运行整个消费者换取类型/值。
- 构造期 RAII 词法 resolver 将 RHS outer-ref 指到当前消费阶段的隐列；
  仅为 QueryNode 构造映射，不新增物化输出或运行状态权威。

PG 的复杂 owner 拒绝门槛已移除，由同一原生 builder 承担阶段适配。
RowCompareExpr、一般 LATERAL 等原拒绝保持；不通过 ROW/相关多列 scalar 包装绕过 Binder 限制。
具体可执行合同维护在[SubLinks 协议](../reference/protocols/frontend-master.md#原生-sublinks-与词法作用域)。

### 固定源码与差异

实际核对固定 DuckDB **2.0.0**
`src/planner/binder/query_node/plan_select_node.cpp::CreatePlan` 的 aggregate、HAVING、window、projection
构造顺序，采用同一内核的阶段语义，在传入 Binder 的 Parsed QueryNode 中组织承载层；
不自写阶段内计算、类型推导、去关联或三值逻辑，也不改变 Stage/Task/Attempt 权威。
源码依据不等于运行上游测试，不能从少量组合通过推断所有求值需求域已覆盖。

### 选定验收

均由主线统一 runner 执行：

- `20261029T200602Z-4d9ceba6` 构建/注册预检通过。
- `20261029T200731Z-090c7017` 的真实 PG 复杂组、bound_plan、pg_adapter、module_boundaries 通过；
  native_analysis 的 window fixture 把默认 ROWS CURRENT ROW 当作全域 COUNT，断言失败。
  仅将 fixture end 明确设为 UNBOUNDED FOLLOWING 并保留结果断言，未因此改生产代码。
- `20261029T200914Z-d6af606d` 的 native_analysis、pg_native_subqueries、既有 pg_native_values、
  pg_native_relations、module_boundaries、documentation 全部通过。
  分析测试含 owned codec→独立实例 restore 后执行的6组：COUNT/MAX 的 NULL ANY/ALL、
  HAVING→window、window pair、GROUPING SETS、空全局 HAVING 及 CASE abs 溢出分支保护。
  真实 PG 另覆盖复杂 COUNT/MAX ANY/ALL、SUM HUGEINT 中间值与 COUNT pair、
  window pair/HAVING tuple/CASE 保护及既有 VALUES 组合。

复用同生产制品的前轮 bound_plan/pg_adapter 通过证据，不按提交重复运行无关套件。
最终源码摘要、交付与提交状态由主线收尾；未承诺生产容量、物理多机或 HA，M3 矩阵审计仍须继续。

## 原生 INSERT SELECT

M4 INSERT部分已实现并完成所选验收；Task23表用途不改变实际图版本和事务/Attempt权威。
具体范围、上游依据与验收证据统一维护于[原生 INSERT SELECT](native-insert-select.md)。
M4的CLI公共builder已接同一原生入口，当前待聚焦验证；Hudi物理列布局和默认切换/旧链退出仍独立收尾，不据此标记整体完成。

## 原生 raw SQL 公共 API（入口切换前）

`compile_native_sql(sql, fixed, buckets)`直接采用固定DuckDB2内置Parser，先遍历单条SELECT的
CTE/派生表/VALUES/子查询及全部表达式、FILTER和结果修饰符；未准入table function、未知来源、
原始外部文件、非查询语句、参数及未知函数在Binder前拒绝。首版固定来源只接受未限定表名，
临时视图由结构化Relation::CreateView注册至已有metadata-only source proxy，绝不注册业务文件扫描。
规划数据库关闭external access及extension autoload/autoinstall，Binder/Optimizer继续唯一拥有类型与关系语义。

公共输出根据实际kernel types映射，保留精确DECIMAL参数，终态HUGEINT等未映射类型要求显式CAST；
内部宽类型不提前窄化。输出名仍须满足公共Schema唯一名合同，不能据此宣称全部DuckDB SQL均准入。
owned Query与raw API复用同一末端lowering，保留固定快照、实际源覆盖及完整域；本批修复既有
outer-Join消去至单来源时遗漏object URI的分支，files/URI互斥、typed empty仅对应真正空来源。
CLI的PG SQL入口现通过专用连接显式选原生Query，再交公共entry编译；保留PG权限与方言，不把既有SQL接口悄改为raw DuckDB方言。raw API仍是显式独立前端。native_entry_options统一注入master Auto、Scan和原生optimizer；表入口按保存描述显式分派，计算失败不回退另一编译器。Hudi编译前物理代理/逻辑投影已接入，native_source_layout、file_tables、hudi_cow所选验证已通过；internal原生append/overwrite/read/resume验证已通过，metadata交互仍待补齐。此项不表示默认PG GUC或旧链已经退出。

实际源码证据：固定DuckDB2 `parser.hpp`/`Parser::GetBuiltinParser`、
`parsed_expression_iterator.cpp`、`bind_basetableref.cpp`（replacement scan/autoload）、
`bind_table_function.cpp`（bind回调发生在执行前）、`relation.cpp`/`create_view_relation.cpp`；
上游测试读取`cte_with_replacement_scan.test`、`parquet_external_access.test`、
`test_external_access_metadata.test`，未运行上游套件。
新增`native_raw_query`覆盖前置拒绝、fixed缺失文件仅metadata规划、公共类型和source-free
codec→Task恢复执行；`native_raw_query_network`复用两Worker及原Coordinator验证固定来源
聚合、Join、窗口、CTE、相关ANY及outer file-URI来源。准备报告`20261029T202855Z-f8f3d1ad`与
统一报告`20261029T202915Z-7407a357`通过，后者还覆盖transport、端点重建、旧typed执行、
原生INSERT及特殊子查询网络交互、模块和文档检查。CLI入口和M5配置贯通仍待完成。

## 原生整数生成器

M2受限generate_series/ProjectSet正按[工作项](native-generators.md)完成原生迁移；
Query22 seed阶段与实际format16/Task24已实现并完成本批所选验收。全部旧矩阵审计及M5/M6/M7、main最终门槛不据此关闭。

## 原生固定来源扫描配置

M5A仅接[扫描配置与范围](native-source-scans.md)，不关闭Broadcast/分布复用/RangeSort/AQE或M6/M7门槛。
本批已完成所选验收；范围、分项report与未完成门槛见工作项。

## 原生 Join 策略与宽键

M5B[工作项](native-join-strategies.md)接入口策略、显式right-build Broadcast及直接同型公共宽键；
本批已完成所选验收，分项证据见工作项。不关闭自动成本策略/CBO、computed key、通用分布复用、RangeSort、AQE、raw入口切换、M6/M7和main最终门槛。


## 默认切换前的集中审计（2026-10-30）

审计发现的immutable inline-only SQL scalar UDF展开现已实现并通过聚焦验收，见[工作项](native-sql-udf.md)。FETCH WITH TIES（含相关量化RHS）现已实现并通过本批聚焦验收，见[工作项](native-with-ties.md)。
ROW有序比较仅待核旧支持证据，不能仅由native拒绝推定回归。
其余已有原生carrier的Scalar/EXISTS/ANY/ALL、多层外引用、VALUES、owner聚合/窗口、CTE/set/series组合，
允许符合合同的完整Single/Gather，不要求为切换穷举性能优化。

Portal/Describe/参数/权限机制沿现externalExecution共享，已完成原生聚焦生命周期专项（见[工作项](native-frontend-lifecycle.md)），覆盖：
分批FETCH、cancel/timeout/subtransaction、断连/SIGKILLlease/masterloss、UDF定义与ACL缓存失效。
不能机械将旧fixture的全部off改on，因为部分off承担旧oracle。

原生入口尚静默接受部分旧optimizer选项：必须迁移为真实固定DuckDB阶段开关，或对无精确对应的旧内部规则明确拒绝/提供迁移说明。
master的Auto统计策略、计算键totality、RangeSort和实际分布复用各有独立范围；不能复制第二套通用关系优化器来保留旧调试规则名字。


统一入口已移除 `native_scope_needs_analysis` / `native_composed_query` 按特征分流，
所有准入的新业务 Query 统一 composition 与公共 Binder；整体完成仍以下述最终验收门槛为准。
保留真正的公共参数/类型/权限准入，不把nominal NUMERIC占位误作放宽任意精度参数的依据。

## 最新main交互验收准备（2026-10-30）

本轮默认切换/旧链退出/RangeSort提交为`68a5997`。PG整链路`20261030T003959Z-a1633718`通过（127.921秒），原强度transport_rpc在`20261030T004221Z-0f8008e5`通过（42.4577秒），均为同步最新main之前的制品。
随后发现main已推进`06eb274`（含`a487d0e`类型化RPC），因此先同步至任务分支，再补最终交互证据。
冲突解决保留main的生成消息/共享Channel缓存，同时将本分支已有原生分析、Explain、BoundPlan值和Task片段接入类型化接口；不恢复通用文本Call，也不改变来源/提交/Attempt权威。该增量使跨进程传输证据需要更新；旧macOS本机结果不能直接证明新组合制品。

环境准备先完成独立metadata构建，再按原生计划/协议、PG准备与Portal、集群交接和表输出选择最终验收。已有main调度/Shuffle及未变的存储机制证据按实际差异复用，不为合并重复无关全集。间歇输入超时仍需观察和证据判断，不能因缓存实现改变或一轮通过声明根因修复。

同步制品的预检发现三份本分支新增测试仍引用main已删除的通用RPC接口；这是测试源码适配遗漏，不是依赖bootstrap失败或引擎运行失败。`20261030T005424Z-b442ea9b`与`20261030T005540Z-1293079f`均在构建阶段结束，未执行验收。修正网关Diagnostics、原生分析typed方法及19处旧能力WorkerFixture；后者明确Remote8，保原Task能力拒绝和正向网络负载。`20261030T005732Z-6d2c6c21`的pg_gateway与native_analysis_network通过；后续同生产制品验收复用这两项，不重复运行。

## 最终验收差异与收尾（2026-10-30）

`20261030T005900Z-8a6d55f8`完成55项主入口及documentation；43项主入口和documentation通过，12项未通过，不能记作整轮通过。此前同生产制品的pg_gateway/native_analysis_network证据继续复用。五项超时（transport_rpc、cluster_registry、worker_resources、internal_tables、metadata_loop）覆盖08:59—10:22的宿主合盖休眠；pmset与CTest逐项时间对应保存于该run的`host-sleep-evidence.txt`，累计Sleep81分30秒，须保持唤醒后补验。08:09的早前3秒下载失败没有同窗睡眠记录，不能归同一原因，仍未定因。

其余修复按真实边界处理：PG INSERT测试代理增加DescribeNative/ExplainPlan分类，不改变丢响应/重试故障；控制台预览检查当前native值头和无执行/调度；FIFO用同次预约快照及持久派发顺序，避免跨RPC混用瞬时预约和上报占用；取消阶段使用同typed连接连续提交/观察/取消，仍必须accepted及cancelled，数据和时间限制不变。该取消检查针对Query publication前窗口，不宣称CPU计算屏障。

原生网络测试的能力反例在main引入validate-first后，必须先构造合法TaskSpec。19处均显式校验；Set/Range/Skew用真实端口typed-empty，并证明未抬高被测最低能力。宽VARCHAR/DECIMAL/DOUBLE直接等值键属于已实现Task26 Hash资格，强验5桶/format17/join_keys并保实际oracle；非等值和可抛错键继续验证完整域。没有放松生产校验或改变数据、故障强度和超时。

真实兼容缺口为历史LocalPlan直接绑定的separator-only concat_ws：DuckDB2 `src/function/scalar/string/concat_ws.cpp::ConcatWsFun::GetFunction`要求separator及至少一个string；`test_concat_ws.test`明确单参数拒绝、NULL值忽略及NULL separator返回NULL。PG17.4 `varlena.c::text_concat_ws/concat_internal`允许仅separator。现有expression_sql已追加typed NULL，直接Binder路径补同样参数，保原separator求值与结果。读取固定DuckDB2源归档（SHA见规划设计），未运行上游测试；复用worker_local_plan已有separator/NULL/空串oracle，不修改预期。绑定错误改走同FunctionBinder的throwing overload，保真实函数/参数/候选签名。

`20261030T023735Z-ee33661a`的console_resident、pg_native_insert、native_adaptive_skew_network及native_range_sort_network通过；worker_local_plan在高负载环境触及原30秒时限，native_fragment_network暴露并已修正最后一处Set能力请求，集群取消跨CLI窗口随后修正。`20261030T024701Z-e0483f2d`的cluster_service、module_boundaries及documentation通过；native_fragment_network未再报功能断言，但触及60秒时限，需与worker_local_plan一同在低负载环境补验。另一工作树的8线程独立metadata构建仍活跃，保持其进程和制品，不借用或修改。

### 当前候选的完整证据（main最新增量同步前）

59项具名验收均已有通过证据，逐项映射保存在`runs/test-runner/native-final-evidence-20261030.json`。基线主报告`20261030T005900Z-8a6d55f8`只复用其中通过项；pg_gateway/native_analysis_network复用`20261030T005732Z-6d2c6c21`。源实现差异仅历史LocalPlan separator-only concat_ws，已由完整worker_local_plan补验；原生Worker片段、LP绑定与分布规则未因夹具修复改变。

- `20261030T025342Z-318e615d`：transport_rpc43.80s、worker_local_plan17.63s、worker_resources10.45s、internal_tables16.94s、metadata_loop28.67s通过；原次数/数据/时间限制保留。
- `20261030T030427Z-18c476ab`：cluster_registry6.01s通过，修复旧Remote7字符串锚点，保同incarnation能力变更拒绝。
- `20261030T023735Z-ee33661a`：console_resident、pg_native_insert、native_adaptive_skew_network、native_range_sort_network通过。
- `20261030T024701Z-e0483f2d`：cluster_service40.31s、module_boundaries及documentation通过。
- `20261030T031748Z-da2abee1`：native_extended_network21.44s通过，保窗口/扩展聚合/集合/对象来源全部原场景与恢复；ROLLUP last_value对真实NULL组/总计用n作确定次键，原输入及无界ROWS frame不变。
- `20261030T032306Z-dcaeee7c`：native_fragment_network33.70s及documentation通过。基础RPC消费者取得真实生产者OutputMetadata摘要，坏物理列序仍严格失败无结果，错误锚点对齐既有更早物理Schema校验。

原默认网络入口反复执行六组已有focus，且追加能力后累积数百查询。去重六组（Join策略、scan、generator、table output、raw SQL、subquery）保独立focus原参数/Worker/循环。窗口、扩展聚合、集合和对象来源四函数原样移至native_extended_network；剩余核心交接/恢复尾部继续原默认入口，两项各保60秒。没有删除distinct场景、减少数据、降低故障强度或增大超时；默认和扩展均使用同样双buffered Worker，均保长寿命多查询交互。

仍须同步main `7a2a356`的Console完成关联修复和Hudi测试marker原子发布，并补对应交互。旧基线08:09的单次3秒下载失败根因仍未知；当前类型化RPC制品的上述输入下载、跨进程/缓存churn与整链路验收未复现，保留诊断与失败阶段信息，不声称该历史事件已定因或修复。验收结论限定所选最终制品与本机多进程场景。

### main最新增量验证

候选`dbb2fc9`已同步main `7a2a356`；运行代码增量仅Console在执行关联/清理后发布终态，以及Hudi测试代理原子发布故障marker，其余主C++/PG/proto执行逻辑未变。`20261030T032631Z-231aa58e`的console_diagnostics、console_resident(9.61s)、hudi_cow(97.00s)、module_boundaries及documentation全部通过。最终逐项ledger包含60个具名入口（59迁移检查加Console diagnostics），覆盖与错误/取消/重算等实际断言保留；未重复无变化的完整引擎集合。随后仅文档收尾与安全main集成，不因合并追加引擎回归。

### 并行main的异步RPC增量

最后快进前main从7a2a356推进至1c4fedc（managed控制RPC异步化、Lifecycle独立准入与channel、dispatch fence/退役future生命周期），故先安全同步，不把旧候选验收当新组合验收。79e6f04保全部原生值codec/Describe/Explain、Task28和来源摘要；同步Native submit保原cap检查。新submit_async增加非阻塞同incarnation Inventory→能力检查→dispatch lease→Submit链；两个网络阶段共用原两次attempt预算，Busy仍outcome1、网络错误耗尽outcome2，能力不兼容仍future异常。不更改调度快照或输出选择权威。

实读固定gRPC1.76.0 client_callback.h的CallbackUnaryCallImpl/MaybeFinish及callback示例，沿请求/响应/context持有到完成、admission先释放再调用完成回调的既有模式，使用项目invoke_rpc_async与shared reply/call；没有线程等待Future来模拟异步。core能力反例增加Task5/6 async future拒绝、completed一次、acquire0，及Inventory Busy保可重试结果的检查。新组合选择transport/准入与生命周期、master callback调度、PG分析/INSERT/Portal、原生core/extended/Range/Skew及保留结果交互；不重复未改的全部算子/存储集合。当前补验报告20261030T034222Z-10d99c9b，未结束前不记通过。

### 用户更新验证要求与最终交付

用户明确要求“合并解决掉……不用跑全部的测试了”。据此停止新增异步增量的剩余检查，不以其它测试替代。79e6f04构建已通过；20261030T034222Z-10d99c9b记录interrupted，已完成并通过的9项为：module_boundaries, transport_rpc, transport_endpoint_reuse, transport_depot_churn, transport_depot_cross_process, master_control, cluster_registry, worker_resources, pg_native_insert。其中原生core/extended与PG后续交互未在该最后异步组合上全部执行，不记作通过。原59项及Console/Hudi增量证据属于同步该异步增量前候选；源码不变的部分可按调用链复用，其余运行验证按用户要求保留缺口。源码/冲突/差异静态检查通过，合并保新异步RPC及原生能力门禁、重试预算和既有状态权威。

本地main在核对干净工作树与祖先关系后，从1c4fedc快进至79eff09；源码已合入，未推送。此后仅追加本交付记录，不再运行测试。最终异步增量未完成的运行验证与历史单次下载超时均按上文如实保留，不将中断报告视为全通过。

## 查询入口收敛（源码改动，未编译/未运行验证）

生产 Worker 入口仅保留 join-worker 注册到常驻 master，删除 Backend 静态端点探测及独立 CLI 业务执行。NativeQuery、SourceBinding、Statement v2 和对应 RPC 消息分离；旧历史执行入口和旧 Statement v1 不再作为生产合同。旧编译器仅用于现有底层测试 fixture，不与生产 master 链接。此轮按用户要求未编译、未运行测试，不能将源码隔离表述为制品验收。

调度对照实际读取 Spark 4.0.1 commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 CoarseGrainedSchedulerBackend.scala（RegisterExecutor、makeOffers、removeExecutor）与 TaskSchedulerImplSuite.scala。保留注册成员驱动资源 offers 和失效通知的语义；本项目继续以 Registry 的租约、incarnation/registration 和预留账本为权威，不引入 JVM Backend。未重新核验其他 Spark 调度机制，也未运行上游测试。

Hudi 旧工具的 write-distributed/hudi-dispatch 二次派发也已删除；未完成旧分布式操作的 resume 在新建原生 instant/回滚前明确拒绝，保留原生提交确认和显式 abort。实际核对固定 Hudi 1.0.2 的 [HoodieJavaWriteClient.bulkInsert/commit](https://github.com/apache/hudi/blob/release-1.0.2/hudi-client/hudi-java-client/src/main/java/org/apache/hudi/client/HoodieJavaWriteClient.java)、[BaseHoodieWriteClient.commitStats/rollback](https://github.com/apache/hudi/blob/release-1.0.2/hudi-client/hudi-client-common/src/main/java/org/apache/hudi/client/BaseHoodieWriteClient.java) 及 [TestHoodieJavaClientOnCopyOnWriteStorage 的 bulk-insert 提交测试](https://github.com/apache/hudi/blob/release-1.0.2/hudi-client/hudi-java-client/src/test/java/org/apache/hudi/client/functional/TestHoodieJavaClientOnCopyOnWriteStorage.java)。保留原生 timeline/commit/rollback 权威，不在本轮实现新的 master Hudi 写入协议，也不宣称原生机制迁移或运行验收；其余 Hudi 机制未重审，上游测试未执行。

### 测试专用残留继续隔离

旧 SQL Task 及其测试专用 Worker 已彻底删除。TaskSpec、PlanStage、PlanTask 不再有旧计算载荷；只保留操作值 9，旧 Task v1/Result v1 与 SQL 执行计划 v1/v2/v4 拒绝。当前类型化执行计划格式保留固定空的原预留位置，Protobuf 字段 8 不复用且旧载荷拒绝。取消、HDFS、S3 发布、资源配置/OOM、选中输出、DAG 修复和进程重试测试迁为现有 LocalPlan/NativeFragment/端口/TableOutput；旧 SQL 字段专属成功测试与 profiling 副作用断言删除。测试直接链接同一 cspark_worker，网络/进程宿主仅注入故障。旧 SQL profiling 的文件读取、Profile RPC、客户端和调度收集回调也已删除，通用传输测试改用现有 CloseQuery/Ack，实际任务计时保留。已无调用方的旧 S3 SQL 写入/交接 fixture 模式删除；当前 S3 发布测试改用真实类型化输入和 TableOutput。直接 DuckDB SQL 参考解析器、旧优化器反馈与关系统计仍为显式测试库，后续单独退役。生产查询服务继续直接交接 ExecutionPlan；Dataset/RDD 与原生 Stage 框架边界未在本轮调整。

本轮为已退役入口及构建归属清理，未新增或迁移上游优化/调度/执行机制；未补充上游实现检查，不据此声称完成新机制迁移。按用户要求不编译、不执行测试，静态检查与注册预览不替代构建或运行证据。

### main 同步后的旧 INSERT 测试边界

已合入本地 main 的原生输出指纹、资源终止观察及前端修复，保持已退役入口删除。复查发现旧 InsertRecoveryContext 的保存/读取只由 insert_context 自测调用，insert_publication_callbacks 已无调用方；删除整套旧上下文及 cspark_legacy_entry_fixture，保留原生计算 Schema 与目标 Schema 分离、Stage/Task 不扩张、字段 ID/类型/宽度及端口拒绝边界，迁为直接链接生产 master/native_planning 的 native_insert_contract。该调整不修改当前内部表提交、Catalog 回执或恢复权威。仅做静态核对与注册预览，未编译或执行测试。


<a id="pg-native-query-split-open"></a>
## pg_native_query 断言归属与待闭合验收

六个 E2E 入口和独立会话归属见[测试说明](../testing/runner.md#resident-专项的夹具与公共检查)。本轮移除固定 Stage 数/ID、旧策略文字、片段 scope/protocol 编号和无 Gather/共享 producer 数量等优化布局要求；不改 SQL 语义、结果/错误、Describe、缓存撤权及真实派发后取消的断言。公开原生路径、无 fallback、EXPLAIN 不执行与 ANALYZE 执行仍由公共 helper 核对；分布证明、类型/能力和优化器合同由现有低层测试负责，不用统一单 Task 或强制 Hash 策略修正合法的当前图形。

此前 `f6f43432` 拆分保留原断言时，`runs/test-runner/20261102T080037Z-73da569a/report.json` 记录标量通过、四项旧形状断言失败及 GROUPING 拒绝；使用 `64071bd7` 原脚本的对照 `20261102T080357Z-8c571688` 同样在首个三个 Hash Stage 断言失败。此历史证据只证明当时首个失败，不替代本轮验收。

### GROUPING 隐含完整集合的小修

普通 `GROUPING(user_id) ... GROUP BY user_id` 触发空 grouping_sets 列表进入严格 GroupingSetsSpec，报 `no grouping set occurrences`。固定 DuckDB v2.0.0 的普通 LogicalAggregate 可以保留空列表；PhysicalHashAggregate 构造函数再把它展开为全部分组键的一次集合。cspark 的严格 PP 合同位于该展开之前，因此在普通 LP→PP 与 owned 闭合 grouping 两个构造入口具体化同一隐含集合。显式空集合成员、集合顺序、重复出现和物理节点非空校验保持；不改聚合算法、Worker 执行/恢复或公共协议。

实际读取的固定源码和差异见[GroupingSets 设计](../design/physical-plan.md#内部宽整数与已展开-groupingsets)。两种入口在源码上均有同一表示边界，本轮分别修正，不以修改测试 SQL 为 ROLLUP 掩盖问题。没有声称用断点证明单条 SQL 只经过其中某一个入口；实现与验证证明的是表示转换的兼容性。

聚焦报告 `runs/test-runner/20261102T081132Z-c1ae44dd/report.json`：`native_physical_pipeline` 13.93 秒通过，core 16.19 秒通过；聚合组普通 GROUPING、GROUPING SETS/ROLLUP/CUBE、NULL/重复/空集合、参数、INTEGER Describe 与缓存撤权全部越过原失败并通过，随后在另一项多列 COUNT 场景被拒绝。这个聚合入口整体仍为失败，不能将前段通过写成全部聚合通过。物理流水线证据覆盖既有显式 grouping set 与篡改拒绝；未运行上游测试套件，也未新增覆盖矩阵。

### 内部 STRUCT 键：精确类型已修复，浮点路由待拆分

原失败 SQL `SELECT count(user_id,amount),count(DISTINCT user_id,amount),count(DISTINCT amount,user_id) FROM business.native_values` 使用优化器产生的 STRUCT 分组键；原门禁报 `group hash type: STRUCT(__cspark_count_1 BIGINT, __cspark_count_2 BIGINT)`。修复沿通用 NativeValue codec，以同一递归判定支持规范编码的精确字段和嵌套 STRUCT，保留字段顺序、完整类型、容器/字段 NULL。不修改 `count_compat_arguments`、原有 FILTER、SQL/预期或超时，也不强制 Single。公共 Schema、Task 协议和状态权威未变。源码依据、分桶证明和限制归[内部值合同](../design/physical-plan.md#内部宽整数与已展开-groupingsets)。

聚焦报告 `runs/test-runner/20261102T085814Z-a35dec83/report.json`：`native_physical_pipeline` 12.72 秒通过，包含跨实例 codec 往返、嵌套值/精确值/NULL 容器区分及不支持类型拒绝；完整 `pg_native_query_aggregates` 入口运行 25.25 秒后失败。原 BIGINT 复合键和后续三参数 BOOLEAN 键的全局、分组、ROLLUP、空输入场景已越过；新的首个失败为 `regr_count(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION)` 产生的 DOUBLE STRUCT，后续场景未执行，不能记为全部聚合通过。这是产品能力边界，不是环境故障。

**处理决定（2026-11-02）：按用户要求暂缓浮点复合键改造。** 后续按通用方案处理，不针对 COUNT/REGR_COUNT；恢复实施前核对固定 DuckDB Hash 源码和测试，再确定路由列及分布证明的改动范围。当前先排查聚合入口中被该失败阻断的剩余场景；已知失败继续保留，不以跳过或修改预期声明入口通过。

后续诊断报告 `runs/test-runner/20261102T090535Z-ea19f9d1/report.json`：仅临时把多参数聚合循环改为逐例收集 AssertionError 并继续，函数结束强制汇总失败；运行后原测试文件完整恢复，没有留下 skip/xfail 或改 SQL/预期。入口 33.38 秒完成，仍记失败。20 个循环场景中仅 4 个失败，均为上述 DOUBLE STRUCT：全局、GROUP BY、ROLLUP、空输入；其余 16 个及循环后全部断言执行通过，包括 100 参数/超限错误、窗口、generic/custom 参数、Describe/Portal、原聚合 ACL、溢出及失败后继续查询、Join 后的分组/全局聚合、HAVING、NULL/空输入和结果类型。本次未观察到第二个独立问题。日志原有的多参数组 PASS 文本不是整组通过证据，须以最终汇总的 4 个失败为准；此报告是临时诊断制品的观测，不是恢复后正式测试入口通过。

浮点问题不宜用放开白名单修复：DuckDB 无损序列化保留浮点表示，分组等值却将正负零及 NaN 视为相等，按整个信封字节 Hash 可能把同组值分到不同桶。pack 时规范化浮点原值又可能改变后续表达式观察到的符号/表示。最小可靠后续方案是将内部复合值与路由键分离：保留无损信封，产生固定 DuckDB 原生等值 Hash 的专用路由列，PP 冻结其计算来源和完整类型身份，Exchange 按该列聚集，Worker 解包原值完成实际比较；Hash 碰撞只影响分桶、不替代比较。该方案需联动 PP 分布证明、片段输出及 Shuffle 路由，须先核对固定上游 Hash/嵌套 NULL/NaN 源码与测试再实现，不能只改 COUNT/REGR_COUNT，也不扩展公共 STRUCT/PG 返回能力。

### RIGHT JOIN 的实际根因与修复

诊断报告 `runs/test-runner/20261102T082723Z-8c67507b/report.json` 在原失败路径额外观察可见的 COALESCE：未匹配行的右键 -1/99999 仍存在，但 `COALESCE(l.user_id,r.user_id)` 却为 NULL。PG owned 编译载荷中左右列身份正确，问题不是仅隐藏排序键；这次临时诊断已移除，不新增默认测试场景。

`task.cpp::lower_map_joins` 在局部优化前把普通 Join 包装为 LogicalMapJoin。DuckDB 的 StatisticsPropagator 对未知扩展仅递归子节点，未执行普通 Outer Join 对 NULL 扩展侧的统计修正；扩展原先返回子表的原 ColumnBinding，使父 COALESCE 读取到子表非空统计并错误裁剪右侧。修复为扩展分配独立输出域、逐层重绑消费者，并让列绑定解析回调按原槽序返回新绑定。DuckDB 的物理 Join、条件、投影映射、输出顺序和已选策略不变，扩展统计保守未知；不关闭全局统计优化，不改公共 Task/Schema/恢复合同。当前跨扩展的估计可能更保守，未做性能结论。

实际上游源码、NULL/COALESCE 测试及保留差异见[Worker 计算合同](../design/worker.md)。聚焦报告 `runs/test-runner/20261102T083406Z-1cea59d7/report.json`：完整 `pg_native_query_joins` 59.62 秒、`native_physical_pipeline` 33.69 秒通过，原排序/截取、后续 Join 组合、参数/缓存/撤权断言全部执行；不是把结果改为无序比较。

### RANGE 身份缺口与修复

`physical.cpp::materialize_keys` 原先只替换 endpoint 内与完整 ORDER 表达式相等的子树。Binder 把 ORDER 的 DECIMAL(12,3) 宽化为 DECIMAL(13,3)，endpoint 原减法仍以 DECIMAL(12,3) 为输入；完整 cast 在 endpoint 中不存在，替换遗漏，产生两个不同绑定。DATE→TIMESTAMP 与月/日 interval 也有同一模式。

现沿 ORDER 的普通 cast 链逐层核对固定 DuckDB `CastIsInvertible`，只对整个可逆链从同一个物化值恢复原操作数类型，再替换 endpoint 的原始引用；原减法/加法绑定签名及结果类型保持。try-cast、不可逆链不借此适配放行，片段的 endpoint/order 身份、方向、NULL 和 offset 校验均保留。依据与实现差异见[RANGE 类型提升合同](../design/physical-plan.md#range-键物化的类型提升)。

`runs/test-runner/20261102T083709Z-b4030a0d/report.json` 已越过原 DECIMAL 失败，随后暴露 DATE 同类提升（当轮仅接数值 cast），不记通过；改为统一使用上游可逆判定后的 `runs/test-runner/20261102T084040Z-af390f79/report.json` 中完整 `pg_native_query_windows` 48.31 秒通过，包括原数值/日历 RANGE、NULL/空域、负 offset 反馈、参数/Describe/ACL。未减少场景或改成近似身份比较。

### 聚合测试按行为拆分

原 `pg_native_query_aggregates` 拆成聚合函数语义（保留原名）、`pg_native_query_grouping_sets`、`pg_native_query_counts`、`pg_native_query_aggregate_execution` 四个 E2E 入口；各自责任与 case 归[入口说明](../testing/runner.md#resident-专项的夹具与公共检查)。默认集合包含全部入口，原 180 秒期限、双 Worker、五分区请求、数据、SQL 与断言保留；新分组和计数入口独立建立原权限角色，不依赖前组会话。逐语句 AST 对照确认原场景完整迁移，仅增加各自需要的角色前提；不新增矩阵、不调整性能配置、不处理浮点键。原名现在仅代表聚合函数语义，不能用其单项通过声明迁出场景通过。

拆分后最终报告 `runs/test-runner/20261102T091324Z-ecd59e45/report.json`：聚合函数语义 25.31 秒、GROUPING SETS 35.11 秒、聚合执行 14.24 秒通过；计数兼容 22.68 秒失败，仍为原 REGR_COUNT DISTINCT 的 DOUBLE STRUCT 能力拒绝，失败后的计数场景未执行。runner 合同 39 项和 documentation 6 项通过。此前集成 ROLLUP 超时在这次独立 grouping 入口中未复现，未修改产品实现或超时，不记为根因已修复。物理流水线、core/joins/windows、片段 codec 和模块边界复用同一产品制品的集成报告；本次只改变测试组织，不重跑无关 SQL/模块，不宣称全仓通过。计数兼容的浮点问题、额外覆盖和提速保持后置。

### 窗口与标量测试按行为拆分

`pg_native_query_windows` 保留排名/帧/窗口值/统计和消费者，数值/日历 RANGE、offset 参数、负值与空需求、Describe/ACL 迁至 `pg_native_query_range`。`pg_native_query_scalars` 保留标量表达式/NULL/溢出与计算参数变体，混合表达式的参数/协议绑定迁至 `pg_native_query_parameters`，公开类型字面值及文本/二进制参数和时区重绑定迁至 `pg_native_query_types`。各入口职责归[入口说明](../testing/runner.md#resident-专项的夹具与公共检查)。默认集合包含所有迁出场景；保留原数据、SQL、断言、双 Worker/五分区请求和 180 秒期限，逐语句 AST 对照一致。RANGE 独立创建原 `native_window_reader` 权限角色，标量三组仅显式传递各自 helper，不依赖前组会话。只拆测试责任与运行入口，不增加类型能力/覆盖或提速，不处理浮点复合键。

本批最终报告 `runs/test-runner/20261102T091829Z-6021a212/report.json`：windows 25.92 秒、range 14.60 秒、scalars 8.88 秒、parameters 7.87 秒、types 5.75 秒全部通过；runner 39 项、documentation 6 项通过。只运行本次改变入口/组织的五组和 runner/文档合同，产品实现未变，复用上一批物理/聚合制品证据；未重跑整仓，也不以本批通过覆盖 counts 的已知浮点失败。源文件/依赖/注册预检与逐语句对照均已完成，没有调整超时、数据规模或计算配置来取得通过。

### Join 与集合运算测试按行为拆分

`pg_native_query_joins` 保留等值外连接语义，非等值/计算键/非整数键完整域迁至 `pg_native_query_join_keys`，多关系/嵌套 Join 树迁至 `pg_native_query_join_trees`；原六条缓存撤权断言按 Prepared Statement 所有权迁往 joins（四条）和 join_trees（两条），各自建立原 cspark_reader 角色。`pg_native_query_scopes` 保留作用域、DISTINCT/UNION/共享 CTE、裁剪/需求和缓存撤权，INTERSECT/EXCEPT DISTINCT/ALL 的完整元组行袋及参数消费者迁至 `pg_native_query_set_operations`。职责归[入口说明](../testing/runner.md#resident-专项的夹具与公共检查)。原场景体与六条 ACL 断言逐语句对照保留；作用域顶层语句的 AST 多重集一致，集合运算独立于后续 CTE/会话。默认集合包含全部新入口，仍用原 PG/master/双 Worker fixture、五分区请求、原数据/SQL/结果/错误和 180 秒期限。仅拆组织和入口，不改产品能力、补覆盖、提速或浮点键。

本批最终报告 `runs/test-runner/20261102T092654Z-55b3037b/report.json`：joins 20.06 秒、join_keys 12.47 秒、join_trees 16.57 秒、scopes 16.59 秒、set_operations 14.00 秒全部通过；runner 39 项和 documentation 6 项通过。预检确认实际注册与资源标签，运行包含独立缓存撤权前提及原结果/错误/排序断言。产品实现没有变化，未重复无关聚合/窗口/标量或全仓回归；counts 的浮点键失败及此前一次 ROLLUP 超时的未定位记录继续保留。

### 核心入口与窗口值测试按行为拆分

`pg_native_query` 保留基础查询/编译/Explain/CLI、单源扫描与聚合、缓存和关系/函数 ACL；排序/Top-N/截取、空域与 NULL 参数、负值错误及 CLI Explain 迁至 `pg_native_query_ordering`；Portal 分批/回滚、真实 Join 派发后取消与后续会话可用性迁至 `pg_native_query_protocol`。原 ACL 仍与其 native_cached/native_single 前提同组，不复制 Prepared Statement 用例。`pg_native_query_windows` 保留排名/聚合窗/动态帧与关系 ACL，窗口值/FILTER/统计、NTILE Describe/Portal 和函数 ACL 迁至 `pg_native_query_window_values`，独立建立原权限角色。职责归[入口说明](../testing/runner.md#resident-专项的夹具与公共检查)。原 core 场景语句 AST 多重集、窗口场景逐语句对照均保留；只增加独立排序组的 CLI 路径变量和窗口值组的角色前提，拆开原总 PASS 文本。默认集合包含全部新入口，原 SQL/结果/错误、数据、双 Worker、五分区请求与 180 秒期限不变；不改产品机制、浮点键、覆盖或性能配置。

本批最终报告 `runs/test-runner/20261102T093637Z-0ad9aa2a/report.json`：core 21.02 秒、ordering 12.07 秒、protocol 7.01 秒、windows 34.10 秒、window_values 14.47 秒全部通过；runner 39 项、documentation 6 项通过。独立入口实际观察原关系/函数撤权、排序参数错误、Portal 分批/回滚、真实派发后取消及会话恢复、窗口边界和 NTILE 类型/函数 ACL。产品实现未变，仅补本次拆分入口的验证；未重跑其他原生组或全仓，不覆盖 counts 已知浮点失败，也不把耗时比较作提速结论。

### C++ 物理流水线的独立边界与 codec 拆分

`native_physical_pipeline` 保留原关系场景、双 Worker 执行、行袋/错误及与场景查询对象耦合的物理证明。32 个独立检查（默认执行区域、类型/非空/行域、统计/广播选择、端口/CTE/需求/grouping、输入/冻结计算/篡改拒绝）及原公共 HUGEINT 能力拒绝迁至 `native_physical_boundaries`；聚合状态、宽整数与 STRUCT 三个 codec 检查迁至 `native_state_codec`。调用体不改，input-read 检查重建原 Join 输出槽前提；独立检查的唯一所有权移出原默认/优化别名，避免继续由无关组隐式承接。新增 `--pipeline-group boundaries|codec|execution` 选择，默认仍执行 execution；原 optimization/window-limit 分支保留各自场景，默认注册包含全部迁出组。三组保留 60 秒和来源 resource_2，不调整 SQL、数据、错误/预期/故障或性能配置。边界与 codec 是使用真实固定内核/序列化/PP 的 IT，不因未启 Worker 就标成 UT，也不据此声称真实网络/分布式执行通过。职责归[测试架构](../testing/README.md#已拆分场景的断言所有权)。

本批最终报告 `runs/test-runner/20261102T094322Z-f0677d3f/report.json`：pipeline 44.40 秒、boundaries 14.58 秒、state_codec 0.67 秒、reuse 47.70 秒、adaptive 15.20 秒、optimizations 20.14 秒、window_group_limit 9.11 秒全部通过；runner 39 项、documentation 6 项通过。选择覆盖同一 C++ 制品的全部现行入口及新分派/标签合同；编译与注册预检先完成，原数据/超时/resource_2 未调整。边界/codec 迁出后，关系场景组仍包括算子组合、状态收尾和错误需求等混合内容，后续可按查询对象依赖继续拆分；本轮不扩成产品修复、覆盖补齐或提速。未重跑 PG/全仓，复用此前未变产品制品的 PG 证据，counts 浮点缺口和 ROLLUP 未定位记录仍保留。

### C++ 执行组的映射读取与运行错误拆分

从原执行组完整迁出字段/端口映射与 Exchange 读取块到 `native_physical_mapping`：异构 Union 输入及冻结槽篡改、五种结果/输入/Top-N/子集映射、缺列拒绝、Hash/Gather/Broadcast probe 读取；checked final CAST 的普通/混合聚合、正 Limit/Join 需求错误、非等值谓词 CAST 和 Worker 载荷伪造拒绝迁至 `native_physical_errors`。两个执行块仅改变缩进，token 对照一致；独立组重建原 Join 槽序、全局聚合最终 CAST、非等值/可失败谓词及 BroadcastRight 前提，原 oracle/错误文本/行袋/顺序和拒绝断言不改。默认入口保留关系场景矩阵及其查询对象耦合证明，新组各自通过原注册 Coordinator、双 Worker、三分区编译执行，使用同一固定文件/Schema 夹具；保留 60 秒、resource_2 和默认集合成员，不增加覆盖、调小数据或改故障/超时。职责归[夹具表](../testing/README.md#已拆分场景的断言所有权)，产品实现与浮点键能力不变。

本批最终报告 `runs/test-runner/20261102T094936Z-ba33a2fe/report.json`：pipeline 14.36 秒、mapping 1.31 秒、errors 0.78 秒、boundaries 4.40 秒、state_codec 0.32 秒、reuse 17.50 秒、adaptive 5.27 秒、optimizations 6.14 秒、window_group_limit 3.65 秒全部通过；runner 39 项、documentation 6 项通过。所选九个 C++ 入口覆盖同一制品的新分派与既有别名，原关系结果矩阵、映射 oracle/拒绝及实际错误反馈全部保留。产品实现未变，未重跑 PG/全仓；不以此次耗时和旧报告比较作提速结论。关系场景的聚合、Join、排序等结果矩阵仍在默认 execution，后续按查询对象依赖继续拆分；浮点键、额外覆盖和提速后置。

### C++ 关系结果矩阵按行为拆分

原默认 execution 矩阵按查询对象依赖分为基础读取/Filter/Project/空输入（保留 `native_physical_pipeline`）、`native_physical_joins`、`native_physical_ordering`、`native_physical_aggregates`。Join 组拥有等值/Outer/Broadcast/非等值、NULL 扩展、重复输入、Join 后聚合与未需求 CAST；排序组拥有 Sort/Range/空域/切片与嵌套 Top-N Join；聚合组拥有跨文件完整分组、10 万行 fact/重复维表状态、普通/分阶段/压缩聚合、分组与全局收尾、共享消费者及零需求。原十个连续构造块恰好各归一组，迁移仅改缩进，token 对照一致；每块附带的物理证明和查询修改留在同一构造器，不按名称过滤一个仍执行全量前提的大包。基础、排序组显式恢复其原 scan/empty 对象；Join 组恢复写入/Schema/nonnull 前提，聚合组保留原全部数据行数、NULL 规则和统计。所有结果仍走同一三分区编译、注册 Coordinator/双 Worker 执行与原结果/顺序/无序 LIMIT 子集断言。默认集合纳入新三项，均沿用 60 秒、resource_2 和真实 IT 标签，不改产品实现、浮点键、覆盖或性能配置。唯一场景责任归[夹具表](../testing/README.md#已拆分场景的断言所有权)。

本批最终报告 `runs/test-runner/20261102T095613Z-1fb7aa38/report.json`：基础 pipeline 3.08 秒、joins 7.46 秒、ordering 3.91 秒、aggregates 25.93 秒，以及 boundaries/mapping/errors/state_codec/reuse/adaptive/optimizations/window_group_limit 共十二个入口全部通过；runner 39 项、documentation 6 项通过。新四组分别独立构造并执行原场景，原十个构造块的 SQL/选项/物理证明和共用执行/比较循环保留；构建与实际注册预检已先完成。产品实现未变，未重复 PG/全仓回归，不以不同轮次耗时推导提速。原关系结果矩阵至此有四个行为入口；单项 `native_physical_pipeline` 通过只代表基础组，聚合组内部的状态/收尾/共享需求仍是一个完整行为包，不宣称所有测试已细分到底。浮点问题、额外覆盖和性能优化继续后置。

### C++ 聚合矩阵内部按行为拆分

`native_physical_aggregates` 保留完整分组/全局/空聚合、非空 COUNT 收尾与压缩键；`native_physical_aggregate_states` 拥有跨文件完整分组状态、统计驱动/显式分阶段及宽整数状态；`native_physical_aggregate_finalize` 拥有分组/复合键/全局/混合 DISTINCT 的 NULL/空/宽整数收尾；`native_physical_aggregate_demand` 拥有 Limit/Offset 的最终 CAST 需求以及 Join/共享 CTE 的有限与完整消费者。原十二个连续构造块各归一组，原块内容逐字保留，连同物理证明、SQL/选项/结果一起迁移；states 组恢复原 empty 聚合对象，demand 组恢复原 global 查询对象，仅准备依赖，不复制额外断言。10 万行 fact/2000 行维表、空分区、NULL 规则、数据统计、三分区编译、注册 Coordinator/双 Worker、原行袋/排序与错误合同不变。新组均为 IT、60 秒、resource_2，默认集合包含全部组；不按场景名跳过旧大包，也不补覆盖/提速或改变产品/浮点能力。场景唯一责任归[夹具表](../testing/README.md#已拆分场景的断言所有权)。

本批最终报告 `runs/test-runner/20261102T100400Z-ec93fb9d/report.json`：aggregates 4.69 秒、aggregate_states 7.30 秒、aggregate_finalize 1.89 秒、aggregate_demand 1.28 秒全部通过；runner 39 项、documentation 6 项通过。原聚合构造器的十二块均有唯一归属，三分区编译/双 Worker 与原行袋/顺序/需求证明完整执行；数据/超时/统计未改，不以耗时差异作提速结论。验证只补本次聚合四组与分派/注册/文档合同；其余矩阵及优化场景构造、执行和产品库没有变化，复用 `20261102T095613Z-1fb7aa38` 十二入口报告中的对应未变项，不因同一测试程序重新链接而重复全量 C++、PG 或全仓。已知浮点复合键和此前 ROLLUP 未定位记录不在本次修复范围，覆盖补齐和提速后置。

### 与远端 Stage 执行区域集成

本轮修复合并远端 `c79b3876`（Stage 执行区域）后，保留远端 `task.cpp` 的独立 Join 输出域及片段组合路径，保留本轮 GROUPING 隐含集合、RANGE 可逆物化及 STRUCT codec。集成报告 `runs/test-runner/20261102T090856Z-781a699a/report.json`：core、joins、windows、物理流水线、片段 codec、模块边界和文档检查通过；聚合入口在原有 ROLLUP + DISTINCT/FILTER/stddev + HAVING/ORDER/LIMIT 查询上报 `Deadline Exceeded`，未到浮点键场景。本次未定位超时根因，不将其归因于已知浮点缺口，也不据合并时间推断远端改造存在确定缺陷。后续按行为拆开聚合入口，独立复核 grouping 与执行组；保留原超时、数据与 SQL。

### 最终交互验证

最终报告 `runs/test-runner/20261102T084244Z-ac3e8d5b/report.json`：11 个主入口中 10 个通过，唯一失败为聚合入口原有的 STRUCT 分组键能力拒绝。完整 core、scalars、joins（42.37 秒）、scopes、windows（43.95 秒）、物理流水线（17.79 秒）、原生片段 codec/真实网络、Worker 计算、模块边界均通过，documentation 通过（287 文件、0 错误/提示）。不跳过聚合入口，不把其失败点后的场景记作通过。

本轮未新增测试矩阵或改动原 SQL/预期；临时诊断已还原。最终交互回归运行一次，聚焦迭代及旧制品报告分别保留；未跑整仓或上游测试套件，不外推为物理多机、其他平台或性能结论。上文随后记录 STRUCT 的受控修复及新暴露的浮点路由缺口；补覆盖和提速后置。
