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
| M2 完整域与关系构造 | 通用闭合区域执行、已有固定来源、Join输入与键范围；聚合、集合及窗口剩余能力 | 固定files/URI、完整Join、集合、聚合及分组集合已接；仍缺typed RANGE、COUNT兼容、VALUES/series/ProjectSet、Cross/USING/DISTINCT ON | 缺失分布资格可在同一原生内核完整Gather正确执行，固定来源与完整覆盖不变；不回旧路径 |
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
  VALUES/常量、generator/ProjectSet、Cross/USING与DISTINCT ON及SubLinks仍需原生接入。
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
下一批VALUES的公共Describe/定型交接，再补series/ProjectSet、Join语法及DISTINCT ON，继而SubLinks与入口切换。
已核对旧VALUES支持无typmod分数与计算表达式；其共同列类型仍由旧GraphAdapter推断。
完整迁移必须在PG冻结Describe前调用master DuckDB Binder并装配PG OID/typmod/coercion，
不能只放开source0或用nominal Decimal38,0替代精确共同类型。分析请求必须与执行信封隔离，
不产生Stage/Worker/Query运行状态；普通无表SELECT1的PG本地分类保持，VALUES/series本已属于business。
默认切换/写入入口/旧链退出门槛仍未达成，整体目标继续进行。

## 下一批公共分析交接约束（设计，尚未实现）

旧 `normalize_values` 经GraphAdapter::infer/union_type决定共同NUMERIC精度，现原生入口跳过它；
`VALUES(NULL),(1.25),(-3000.125)`、计算VALUES和派生消费因此不能仅靠source0准入齐平。
下一批应将VALUES与公共Describe作为同一依赖闭环：

- analysis使用独立magic/入口和严格purpose校验，普通Submit/Execute拒绝分析模板；
  master注入单独Describe resolver，复用授权/固定来源，不能调用会产生Stage的PlanResolver。
- kernel仅Planner::CreatePlan读取绑定类型，不Optimize、不validate_fragment、不创建Stage/Task/Query运行状态。
- bottom-up先让Binder确定整袋VALUES共同列，再由PG装配coltypes/typmods/coercion并刷新派生Var，
  然后绑定scope最终输出。普通无表SELECT1仍归PG，VALUES/series已由business_shape识别。
- 未定标NUMERIC literal必须保留精确值；可复用固定DuckDB `Literal` 的原生数值绑定，
  不把nominal Decimal38,0变成实际窄化CAST，不复制commonNumericType。
  普通无固定声明的动态分数NUMERIC参数限制不借该接口放宽。
- 若中间表达式的OID/type改变，仅改Var与最终CAST不足以保证重组；类型必须来自Binder。
  最终alias扫描会被no-op CAST、inline bind、重复聚合等路径丢弃，不能据此自写推导。
- 固定DuckDB2 FunctionBinder支持analysis-only观察器：SPECIAL_HANDLING避免NULL在bind前折叠，
  bind记录child实际type并设置returntype，bind_expression移交原child，最终图不得残留观察器。
  collector归规划实例的ScalarFunctionInfo，不传Worker、不执行数据。
- SELECT/GROUP BY必须按scope+完整语义结构精确intern后分配id（不能用hash充身份），
  保持解析树相等；GroupBinder首次绑定记录，后续组引用可复用。named参数/展示alias保持原语义。
  必需id缺失或同id类型冲突明确报analysis_incomplete，不用PG OID或父type猜测。
- kernel type与公开输出适配分开。HUGEINT不能一概称SUM；需按既有公共合同说明边界CAST，
  Describe宣告后实际计划落实同一边界，不能在中间表达式普遍插CAST。

上述接口与观察器已只读核对固定DuckDB2 expression_binder、FunctionBinder、Group/Select/CTE/Subquery Binder，
仍需先取得无数据绑定的合同实验、真实PG参数/Describe/ACL与严格执行拒绝证据。
PG原函数权限列表在类型装配前保留；不增加PG业务Executor或改变来源/事务/Attempt权威。
