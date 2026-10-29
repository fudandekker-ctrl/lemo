# adapter / 原生逻辑规划 / 分布式物理规划整体迁移

## 目标与基线

2026-10-29 用户将整个迁移明确设为持续目标。实现基线 `4a71f6a`；目标方案以
[DuckDB 规划复用设计](../design/duckdb-distributed-planning.md)为准，本文维护剩余阶段与验收证据，
不另建一份架构规范。原生入口仍默认关闭，当前原生能力见[能力矩阵](../development/capabilities.md)。

完成指主链路与职责迁移完成，不以新增若干原生算子、一个开关或单条 SQL 成功代替。
范围是项目已支持的计算能力及已确认的角色合同；不是完整实现所有 PostgreSQL/DuckDB 语法，
也不重写 Catalog、表事务、调度与恢复权威。DuckDB 是计算语义和局部执行基准，
前端协议、权限、缓存/Portal 与明确登记的方言适配继续保留；既有 PG 本地算法和偶然求值顺序
不能自动成为新计算内核的实现要求。差异必须进入既有语义契约，不能靠静默回退掩盖。

用户追加交付授权：整个迁移完成、最终范围验收通过且问题修复后，合并到`main`。
不因某一阶段通过提前合并；不推送远端。合并前核对目标main工作树、未提交/未合并工作和实际差异，
保留其他任务的活跃工作；合并后仅补最终制品的交互证据缺口，记录merge提交及清理结果。

## 整体完成门槛

- [ ] **前端边界**：受支持业务查询从 PG analyze/rewrite 后 Query 接入；正常路径不依赖业务
  `standard_planner` 的物理树。所有原查询来源/函数权限、缓存失效、Describe/参数签名、
  Portal 重绑定和取消仍有效。非业务系统查询、DDL、写入提交按各自原合同处理。
- [ ] **公共逻辑内核**：owned 输入只承载作用域、字段、函数/类型、兼容映射与参数值；
  DuckDB Binder/Planner/Optimizer 统一承担绑定、定型、去关联和关系改写。
  主链路不再重复维护另一套通用 Analyzer/关系优化图。
- [ ] **分布式物理计划**：对全部准入原生图明确证明来源、字段及完整计算域；
  Hash/Broadcast/Gather/状态合并等按实际合同选择，不能把本地计划直接复制到每个分区。
  合法完整 Gather 是正确策略，但必须遵守资源限制，不能将其宣传为已分布式扩展全部算子。
- [ ] **Worker 交接**：固定来源/端口、类型与图能力可跨实例恢复；本地绑定/优化/物理生成由
  固定 DuckDB 执行；未知图、旧能力、错来源/覆盖在正确边界拒绝，沿用既有 Attempt 选择与重算。
- [ ] **覆盖与切换**：对现有支持能力建立逐类矩阵，每项有原生路径或明确的独立非查询边界；
  新路径端到端与差异验证通过后切换默认。拒绝或执行失败不自动转旧计算链重试。
- [ ] **旧链退出**：正常新业务查询不再生成旧自有关系/局部算子计算图；
  删除已无生产消费者的重复转换/优化实现；必要历史 reader/运维入口明确标识并隔离。
- [ ] **最终制品**：基于最终差异选择一次完整匹配范围验收，覆盖组合、参数/权限/失效、
  多分区/空/NULL/重复、协议拒绝、取消/错误清理与受影响的输出丢失重算。
  本地提交与文档保持一致，未验证的生产多机、容量、HA 不作完成承诺。
- [ ] **main集成**：全部迁移门槛及最终验收通过后，将本任务完整改动安全合并main，报告合并状态；不推送。

## 推进原则

1. 先按源码和现有测试核对能力矩阵，再按独立完整行为批量迁移；审计项不等于已实现。
2. 成熟机制先读固定上游源码及测试，DuckDB 负责关系/本地计算，Spark 负责分布式参照，
   PG 负责前端协议与绑定/权限接入；记录实际版本与保留差异。
3. 功能迁移阻塞、职责/入口切换阻塞与可后续性能优化分开列，避免为无限优化拖延退出旧链。
4. 每批最小完整闭环，聚焦验证与本地提交；不推送。核心职责/状态权威变更先讨论。
5. 验证统一走测试 runner，沿用有效证据，不因提交或文档收尾重复运行测试。

## 阶段与差距

已只读核对 frontend、distributed physical 与 cutover 三条调用链。下一步不再只沿窗口函数
逐项扩展，而按以下依赖顺序推进；相互独立的实现可并行，触及相同接口时统一交接。

| 阶段 | 待完成行为 | 现有源码缺口 | 验收出口 |
|---|---|---|---|
| M1 类型与表达式 | 现有公共类型的 literal/text/binary/NULL 参数、CAST、算术/比较及函数 | 公共类型与标量首批已接通；继续按当前能力矩阵核对剩余组合及有界NUMERIC边界 | 已有类型/函数按矩阵逐项可原生绑定，Describe/cache/Portal值不混淆 |
| M2 完整域与关系构造 | 通用闭合区域执行、已有固定来源、Join输入与键范围；聚合、集合及窗口剩余能力 | 固定files/URI、完整Join、集合、聚合/分组集合、typed RANGE和COUNT兼容已接；VALUES已接并验收；Cross/USING/DISTINCT ON本批已接并验收；series/ProjectSet待补 | 缺失分布资格可在同一原生内核完整Gather正确执行，固定来源与完整覆盖不变；不回旧路径 |
| M3 子查询与去关联 | scalar/EXISTS/IN/ANY/ALL、既有相关子查询、Mark/Delim图 | PG `hasSubLinks` 拒绝；原生切分尚无完整依赖闭合区域与Mark完整域 | 由DuckDB Binder去关联，三值/空全局聚合/scalar多行错误正确，闭合区域可跨实例恢复 |
| M4 写入与入口齐平 | 已有INSERT SELECT源原生规划、CLI公共builder | native分支先于CMD_INSERT；`statement.cpp` 拒绝native+target；CLI普通SQL仍旧binder | 保留target映射、固定来源、权限、选中输出及既有prepare/seal/commit；EXPLAIN无写副作用 |
| M5 分布策略与现有配置 | Hash键类型、computed key、Broadcast、分布复用、Scan Split、RangeSort、原生AQE接入 | `distribution.cpp` 仅直接同型整数；每Join重新Shuffle/每文件一Task；AQE有`sink.local_plan`门禁 | 既有明确策略/配置不被忽略，结果和Attempt/物化/激活合同不变；策略资格有explain证据 |
| M6 默认切换 | PG、CLI新业务请求统一原生编译内核 | `resident.c` GUC默认false；普通SQL与旧BoundPlan仍分流 | 全能力矩阵明确，原生模式下跑受影响既有专项，缓存/权限/取消/写入交接验收后切默认 |
| M7 兼容隔离与旧链退出 | 旧reader显式保留；重复PG Plan→自有图及自有语义lowering退出正常路径 | `cspark_pg_adapt_plan` PG图导出、`master/planning/relational.cpp` 自有lowering链及旧SQL binder | 查清全部生产消费者后隔离/删除；正常请求不依赖旧链；最终制品验收与文档闭环 |

M2内聚合/集合、窗口剩余及来源可以独立批次推进，但不跳过M1共用表达式基础。
Broadcast、分布复用、Scan Split、RangeSort通常是性能/资源优化，不必阻塞首次原生语义闭环；
既有显式策略/配置及AQE的迁移结果必须在整体旧链退役前明确，不能以默认bypass宣称完成。
中间HUGEINT等不可公开类型可先保留原生完整区域，不为切分而偷偷窄化类型。

## 已核对的切换阻塞

- `src/frontend/pg/plan_adapter.c::cspark_pg_plan_business` 先选native只读入口，再处理CMD_INSERT；
  直接打开默认会使现支持INSERT退化。源查询应进入native，target/提交继续归现有StatementPlan与事务。
- `src/cli/main.cpp` 和 `src/cli/cluster.cpp` 已将native信封送同一`compile_native_query`，
  但普通SQL仍经过旧`bind_sql/compile_feedback_query`，不能只切PG开关就宣称统一。
  新raw入口须在绑定前限制外部读/未准入table function，固定来源用结构化catalog view注册，
  共享原生内部编译管线；不能先旧BoundPlan再转原生。
- 固定对象URI及非整数/非等值Join已有原生完整Gather闭环，已不属于最初切换阻塞；
  VALUES 已接共享类型分析与生产交接，Cross/USING/NATURAL/alias 与 DISTINCT ON 本批已实现、验证中；
  generator/ProjectSet 及 SubLinks 仍需原生接入。
  Mark/Delim必须保留完整相关域，不能从普通outer Join能力自动推导。
- 现有默认路径专项没有自动切native。新入口增加少量SQL通过，不等于旧能力已全部迁移；
  必须建立按功能族选择原生入口的专项覆盖。

`cspark_pg_adapt_plan`作为通用owned转wire入口仍有正常消费者，M7退出的是后半段PG Plan→旧图生成器，
不是按函数名删除native参数重绑/ACL/EXPLAIN路径。原PG专项含历史按需guard和计划文本断言，
默认切换验收按DuckDB计算、明确PG协议例外和历史reader分别核对；原生失败不得切旧路径。

保留本地系统/元信息查询的PG处理，不开放未支持的COPY/CTAS/RETURNING/ON CONFLICT等；
旧BoundPlan/LocalPlan/Task reader不因主链退出而重新解释版本。BoundPlan仍作为native信封容器，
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

## 当前下一批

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
所选生产验证见[VALUES 接入](#原生-values-接入)。Cross/USING/NATURAL/alias 和 DISTINCT ON 已在本批接入 Query19，
所选最终验证进行中，见[关系语法接入](#原生关系语法接入)。其后继续 series/ProjectSet，继而 SubLinks 与入口切换。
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
VALUES 批次先覆盖 VALUES 及其受影响 scope；关系语法批次再扩展 Query19 特征。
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
没有排序或排序并列时不承诺稳定挑选；相关/lateral、递归 CTE、SubLinks 与 ProjectSet 仍未开放。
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
