# 测试选择与完整覆盖

更新日期：2026-10-23。本文维护开发与集成的验证规则；测试标签以 `cmake/TestLabels.cmake` 为准。改变测试组织不改变产品架构、断言、故障强度或支持范围。

## 1. 选择规则

先根据变更的行为、调用链及跨模块契约确定影响范围，记录选择理由，然后运行测试。不能只按被修改文件所在目录判断影响，也不能因为测试慢就排除相关场景。

| 变更 | 开发迭代 | 切片交付 | main 集成批次 |
|---|---|---|---|
| 仅文档 | 内容、本地链接、差异检查 | 同左，不运行引擎测试 | 同左 |
| 单模块局部行为 | 对应具名场景，必要的模块 core 测试 | 受影响模块 core + integration，加相关 system 场景 | 按下述合并证据规则选择 |
| 跨模块交接 | 双方模块及对应真实集成场景 | 双方 core + integration，加相关 system 场景 | 按下述合并证据规则选择 |
| 公共协议/类型、广泛执行语义、依赖版本或构建全局变化 | 聚焦检查先定位 | 影响无法可靠限定时完整 CTest | 新整合制品一次完整 CTest；若与已验收制品一致且无代码/构建变化，复用证据 |
| 测试选择/拆分本身 | 注册、标签与覆盖对应检查；仅对有必要的新入口做聚焦运行 | 最终完整 CTest，确认没有遗漏及环境变化 | 按实际合并改动判断是否产生新制品 |

合并证据规则：合并本身也不无条件触发全仓库回归。若源提交有完整可核对的验收记录，合并后运行源码与该源提交一致，main 后续仅有文档或已验证的测试组织改动，且依赖/协议没有额外组合变化，可复用分支全量证据，只运行新测试入口及受影响交接。必须记录源码差异证明、分支实际失败/复验、选中与排除项；不是声明合并制品全仓库重验通过。有运行源码冲突、跨功能组合、公共语义变化或影响不清楚时，仍对最终整合制品完整 CTest 一次。修改测试辅助函数时至少覆盖其所有调用场景和错误检测能力。

提交代码本身不触发全仓库回归。分支交付允许以影响范围内的完整验收收口，不要求每个连续小切片重跑所有无关系统测试；不能把范围验收表述为全仓库通过。main 的多个已授权切片可集中一个集成批次，代码与环境准备完成后统一验收；不因此擅自延迟用户要求的独立交付。

记录：基线/制品、改动行为、选中测试、未运行的相关范围及原因、注册完整性、实际结果和限制。测试报告只保留一份，开发入口与索引引用它；无需多份复制测试明细。

## 2. 标签与命令

每个注册测试必须有且只有一个层级标签，至少一个模块标签；缺少分类时 CMake 配置失败。可选测试未注册时不会自动变成已验证。

| 层级 | 含义 |
|---|---|
| `core` | 较小的契约/组件检查；可能使用子进程，不等于纯单元测试或耗时保证 |
| `integration` | 边界集成、服务和专用真实场景；聚焦开发按行为选择 |
| `system` | 较重的综合、存储原生互操作或故障矩阵；受影响时仍必须执行 |

模块标签：`master`、`worker`、`frontend`、`table`、`storage`、`plan`、`protocol`、`console`、`tooling`；`recovery` 是跨模块恢复场景标签。模块标签可重叠，是选择入口，不是完整影响分析器。涉及通用 transport/common 但没有对应专用标签时，根据消费者选择双方测试；影响不清楚则全量。

```sh
# 先预览；-N 不执行测试，不是通过证据
ctest --test-dir build -N -L '^master$' -L '^(core|integration)$'
# 多个 -L 是 AND；同一正则中的 | 是 OR
ctest --test-dir build --no-tests=error --output-on-failure -L '^master$' -L '^(core|integration)$'
# 单一行为：DAG FetchFailed、兄弟继续执行
ctest --test-dir build --no-tests=error --output-on-failure -R '^network_dag_recovery$'
# 崩溃后重算和重试预算
ctest --test-dir build --no-tests=error --output-on-failure -R '^network_resume_(recompute|budget)$'
# 全部注册测试；无标签过滤，包含所有拆分场景
ctest --test-dir build -j 1 --no-tests=error --output-on-failure
```

层级不是“quick 通过即可交付”的快捷规则。例：改变共享调度/输出选择，应包含 network_dag_recovery、相关 network_resume 场景及 network_cluster；改变 Hudi receipt/提交必须包含 hudi_cow/hudi_distributed。只有文档或局部独立组件改动才可据实际影响排除它们。

测试提速优先删除重复准备或重复计算，并保留断言、异常检测与故障条件；不要用无依据的缩短等待、降低数据量或跳过相关慢场景换取通过。当前不调整测试并发、RUN_SERIAL、故障等待、数据规模或依赖复用策略。层级耗时仅用于选择与诊断，不承诺 1～2 分钟完成。

## 3. 原 network_cluster 的完整覆盖对应

CTest 不再重复注册原全包；原 `network_test <cspark>` 手动入口仍保留全部历史场景。现在一次无过滤完整 CTest 会运行以下所有互不重复的历史部分：

| 新注册测试 | 原场景 |
|---|---|
| `network_lifecycle` | 原 40 轮 WorkerServer/NetworkServer 启停及 RPC 检查 |
| `network_dag_recovery` | 原 run_concurrent_recovery：真实 Worker 上游修复、兄弟分支继续执行 |
| `network_resume_mirror` | recovery_source=0：保留历史测试名，现验证 Coordinator SIGKILL 后向原 Worker 核对并复用输出，无 Master 镜像 |
| `network_resume_remote` | =1：核对无 Master 镜像条件下的远端选中输出恢复 |
| `network_resume_recompute` | =2：原 Worker 输出丢失后重算 |
| `network_resume_repeated` | =3：恢复中再次崩溃、Attempt 单调分配 |
| `network_resume_budget` | =4：再次崩溃后保留原重试预算与失败围栏 |
| `network_resume_table` | =5：表写输出交接恢复、拒绝普通查询错误入口 |
| `network_cluster` | 原 run 的其余全部内容：表 sink/交接、去重、扫描/Join/聚合、输入丢失/级联修复、取消、Worker 失效、永久错误和预算 |

六种恢复情形继续使用原断言和真实进程故障，每个入口新建自己的 fixture/Worker；额外启动可能增加全量耗时。这里降低的是局部修改的反馈成本，不声称全量变快。其余慢测试（Hudi、S3、Iceberg）保持原样。

## 4. 环境预检与最终验证

先配置/构建、检查依赖及模块边界，再确认预期测试已注册。涉及完整集成时，核对 `ctest -N` 中 Hudi、S3、PG resident、metadata、console 及拆分网络矩阵；测试数会随可选依赖不同，不能固定一个总数或以退出码零掩盖测试缺失。可用 `ctest --test-dir build --show-only=json-v1` 检查 COMMAND、LABELS 与注册集合。

主构建与独立元信息服务分别验收：修改 `services/catalog` 或其公共交接、以及系统集成时，还运行 `ctest --test-dir .deps/metadata-build -j 1 --output-on-failure`。不把第二套构建遗漏为“全量通过”。

最终制品只运行一次所需完整集合；已被覆盖的 quick 不重跑。失败后先区分环境/bootstrap 与真实测试失败，修复后按实际变更重验；只有新增变化或未解决风险才扩大复验。纯文档收尾不触发引擎回归。历史运行记录保留，不追改为当前规则。

## 5. 网络结果比较的计算复用

双向 EXCEPT ALL 继续检查额外行、缺失行、NULL 和重复次数。expected 和 actual 通过 MATERIALIZED CTE 各计算一次，再双向比较；避免将带大量计算的 oracle 或 Join 在一条验证语句中重复执行。仅改变测试 oracle 的计算组织，不缓存跨场景结果、不减少对晚到结果前后两次检查。

## 6. 网络综合项计时与私有编译 fixture

network_cluster 每个历史 PASS 场景后打印 `TIMING <名称> <秒>`，表示上个计时点至该点的墙钟时间，包含本组准备、执行及校验，不是纯算子耗时；首项含 fixture 与可选恢复。CTest 的整项耗时还包括 wrapper 初始化和最终清理，不能把分段累计当作严格端到端时间。定位慢项优先看分段，避免凭总耗时缩减故障等待。

network_cluster 经 `scripts/test_network_planner.py` 在一次测试内拥有一个私有 PostgreSQL 17.4 Planner。每次请求重建 cspark 来源 schema/表映射，使用新 psql backend 真实编译，再按本次固定来源和 snapshot 适配；不缓存计划或编译结果。SQL、分区数量、数据量、断言、SIGKILL/SIGSTOP、超时和恢复预算保持原样。61 次编译不再重复 make/initdb/启停 postmaster；Python 子进程、映射 DDL 和逐次实际编译仍然存在。

`CSPARK_PRIVATE_PG_TEST_SOCKET` 仅由测试 wrapper 提供，且 query.py 要求 `CSPARK_PRIVATE_PG_DEBUG=1` 才能使用；依赖路径须匹配 wrapper。无该变量时仍按原独立 Planner 路径运行，不进入正常 resident frontend 执行。wrapper 串行接收编译请求，并在子测试结束/失败时关闭服务和自己持有的 PG。

`pg_private_session` 是新增短集成测试，覆盖映射/类型/来源身份隔离、未知列和旧表拒绝、错误后恢复、依赖不匹配拒绝、debug 门以及默认独立模式与复用模式 wire 一致。CTest 默认完整集合包含它，原有测试名仍全部保留。手动直接运行 network_test 仍使用原默认独立编译模式；需要复用 fixture 时用 CTest。

计时和覆盖的历史证据见[交付记录](../work-items/master-dag-integration.md)，不把单项结果视为完整回归。

## 7. 其他私有 PG 重复准备

`frontend`、`iceberg_scan`、`s3_scan` 也通过现有 `test_network_planner.py` 包装一次测试会话，测试命令原有参数和专用 Python 保持。frontend 每轮 11 次、scan_test 每轮 24 次请求都重新映射并真实编译，不再逐次 make/initdb/启停；不改 C++ 测试正文或扫描故障条件。

`pg_bound_plan`、`pg_relational` 等 Python 场景原本已在一个 Planner 上批量 export；`pg_aggregation`、`catalog_frontend` 的部分映射组仍单独拥有 Planner 并检查其关闭边界，这些场景分别拥有其 fixture 生命周期。正常 resident PG 测试要求关闭 private debug，不能套用该 wrapper。Hudi/Java 原生互操作按实际影响单独选择。

只运行修改入口与现有 fixture 隔离检查；不能将这组测试通过视作同时进行的元信息合并验收。实际结果见[其他私有 PG 测试优化](../work-items/private-pg-expansion.md)。


SQL单元格标量需求域：`pg_deferred_scalar`覆盖VALUES中的空/单/多行、NULL、CASE/COALESCE、纯JOIN/分组/HAVING/DISTINCT/集合RHS、准备参数、前缀/零行/排序完整域OFFSET/LIMIT及MATERIALIZED完整域，并在停PG后对排序结果和零行输入各验证v58保存图三种恢复。修改受控标量表示或callback时同时选择`local_plan`、`worker_local_plan`；修改参数连接/类型时选择`pg_adapter`、`pg_values_subqueries`。这是受影响聚焦集合，不是全仓或完整SQL兼容验收。


显式整数CAST的分组定型修改选择`pg_cast_boundary`与`pg_adapter`；改变JOIN局部namespace时另运行resident `--case join-using`；改变分组绑定/隐藏目标时，另运行resident `--case grouping-sets`覆盖既有多键NULL、重复集、空总计、HAVING/窗口，并选择受影响的`pg_values_subqueries`。CAST专项同时检查PG初始合并后的不同类型域、GROUPING位序、缺席键NULL、别名/ordinal、准备参数、普通GROUPING零值及停PG保存图恢复；不能以单域分组集绿灯证明初始合并的多域正确。


`pg_correlated_subquery`注册既有相关标量/EXISTS专项与有键约束GROUP BY/HAVING扩展，含原始Q32/Q92不变哈希检查、空组与COUNT零值、NULL键、外层重复、结果类型、准备参数及三种停PG恢复。修改相关语义重写时同时选择`pg_adapter`及受影响的`pg_exists_subquery`；未证明多行或可失败体需检查明确拒绝，不能只验证匹配行。该入口是integration，不能据此宣称一般Apply或所有相关子查询完整。


日期时间RANGE：`pg_calendar_range`使用独立、未加载cspark的PG17.4实例作本地窗口oracle，业务VALUES和保存图仍走C++。覆盖DATE/TIMESTAMP、混合分量、前向游标、升降序/NULL位置、EXCLUDE、空帧、按需取值与参数；恢复前停止业务及oracle两个PG。改变日历帧/边界回调选择`local_plan`、`worker_local_plan`、`dataset`、`pg_adapter`，同时运行`pg_range_offsets`/`pg_floating_range`核对旧布局与边界，取值映射变化另选`pg_window_values`；Worker含6000行peer/无穷/NULL/EXCLUDE跨chunk证据。有限LIMIT与未开放时间键仍显式门禁，不以普通RANGE成功证明需求域已完成。


交叉空帧修正选择`worker_local_plan`、`pg_range_offsets`、`pg_window_frames`、`pg_window_values`，并用`pg_floating_range`、`pg_calendar_range`检查共享边界和方向选择。`pg_range_offsets`新增独立行集oracle，不能用已知会返回负COUNT或EXCLUDE TIES误取行的原生窗口作此边界oracle；保留非空恢复图，另加共享空帧COUNT/取值图的三种停PG恢复。6000行ROWS/GROUPS/RANGE验证NULL peers及排除，输入与故障强度沿原规则。

窗口聚合可失败参数：选择`pg_aggregate_demand`与`worker_local_plan`；前者使用未加载cspark的独立PG17.4对照空帧、EXCLUDE、未访问/已访问错误、多参数COUNT、NULL、类型、分区/组合、参数与LIMIT，并在停止两套PG后执行保存共享图的三种恢复。后者对ROWS/GROUPS/RANGE各6000行验证空帧和选中行、字符串状态生命周期，另以完整6000行分区只取一个输出验证原生向量分批。共用投影需求限制或帧绑定变化时加`pg_ntile`、`pg_window_values`、`pg_window_frames`及精确/浮点/日历/TIME RANGE专项；前端门禁变化另选`pg_adapter`。不以小帧成功宣称容量/性能或一般有限消费者完成。



TIME RANGE：`pg_time_range`复用隔离PG17.4 oracle，验证忽略月份/天数、微秒符号、24:00、不回绕、极大微秒/无穷、升降序/NULL/EXCLUDE、参数和共享图恢复。改变通用时间边界绑定时选择`pg_calendar_range`；改变私有键/窗口框架时选择`worker_local_plan`、`pg_floating_range`、`pg_range_offsets`，版本/最低片段变化选择`local_plan`、`dataset`、`pg_adapter`。Worker含两组6000行TIME，分别为月/日负值但零微秒的peer帧及INT64_MAX微秒覆盖真实TIME域；期望用独立关系计数，不用原生TIME加法作RANGE oracle。

REGR_COUNT求值边界：选择`pg_regr_demand`、`pg_aggregate_demand`、`local_plan`、`worker_local_plan`、`dataset`与`pg_adapter`。新专项以独立PG17.4的非预排序聚合路径作FILTER保护oracle，记录`enable_presorted_aggregate=off`且不改变业务PG配置；默认预排序路径的提前错误另有诊断证据。覆盖NULL与错误两种参数顺序、DISTINCT、HAVING、FILTER/空输入、参数、普通COUNT旧契约及v61保存恢复；Worker各6000行验证pair NULL/去重域、错误零交付、空帧与普通COUNT窗口短路。已有resident `--case regr-count/count-partial/multi-count/window-multi-count`用于原OID权限、partial/merge及原COUNT路径的兼容验证，不用新的REGR规则改写其既有期望。

聚合输入域与PG预排序：选择`pg_count_domains`、`pg_regr_demand`及`pg_adapter`，再按影响检查原resident的`aggregate-distinct/aggregate-filter/multi-count/count-partial/window-multi-count`与成对统计DISTINCT专项。新用例以独立选中行/去重pair计数作oracle，验证其他聚合完整域、ROLLUP、外连接NULL、重复UNION、子查询显式Sort→Limit/Offset、用户物化投影错误、参数与会话GUC的成功/规划异常恢复；保存共享图在停止PG后按三种恢复模式验证。不得用PG默认预排序下的提前参数错误作为C++逻辑求值oracle。

窗口聚合FILTER转换仅改变PG adapter时，选择现有`pg_aggregate_demand`：已含独立PG对照、COUNT(*)/NULL/参数、ROW/GROUP/RANGE与EXCLUDE/排名取值、恒NULL参数前谓词错误、可失败参数保护、类型重定型及共享图停PG三种恢复。原生CASE/帧回调和协议未改变时复用其既有core/跨chunk证据，不重复全仓或所有窗口专项；改动原生框架时再按受影响范围选择。验证报告继续保留未决RPC风险。

TIMESTAMPTZ纯微秒RANGE：`pg_instant_range`为专用resident入口（--case timestamptz-range），覆盖独立PG在UTC/America/New_York/Asia/Shanghai下的帧、夏令时两个不同时间点、24小时与1天差异、NULL/无穷/EXCLUDE/取值/FILTER、参数与停PGv62恢复。协议/原生键变化时选择`local_plan`与`worker_local_plan`；后者含6000行时间点及独立epoch微秒计数。月/日与有限消费者仍检查明确门禁；仅注册或文档变化不重复已用同命令、同制品取得的专项证据。

整数生成器：`pg_integer_series`（--case integer-series）以独立PG对照单FROM/ordinality、端点/步长/NULL/错误、参数/Describe/原函数ACL、JOIN/CTE/集合/窗口/子查询及v63停PG三种恢复。协议/Worker变化选择`local_plan`与`worker_local_plan`；master零需求降低选择`dataset`，检查优化器on/off、原图不变和共享根仍被其他消费者引用。改变原扩展门禁时再选`pg_extension_assessment`，其中已支持的两种整数FROM形状需验结果，其余递归/target/lateral/zip/UNNEST/UDF保留拒绝。不把注册或输出文案调整当作运行制品变化而重复全部集合。

普通消费者标量需求域：`pg_scalar_consumers`对独立PG检查普通SELECT/CASE/COALESCE/WHERE、聚合/HAVING、窗口、JOIN/集合/DISTINCT、空输入与LIMIT/OFFSET；保留原NUMERIC缩窄和时间戳转换失败形状为明确门禁。修改此转换时聚焦选择本入口、`pg_deferred_scalar`与`pg_adapter`，不默认全量。新恢复fixture模式`bound-aliases`只接受同表、同Schema、同快照的多个逻辑别名；故障前确认所有前置Task已完成，删除全部Worker制品并换incarnation后，要求所有前置Task恰好修复一次，保留冻结图与预算拒绝。原`bound`单来源检查保持，异表别名必须在调度前拒绝。

SQL表达式UDF主路径：`pg_sql_udf`使用sql-udf-contract入口，验证五种基本结果、嵌套、缓存内层函数替换和撤权，以及易变拒绝。PG core补丁变化必须先在新的依赖/部署目录构建；本批按加速要求只运行此入口的同命令主路径，不扩大为完整PG/引擎/恢复回归。同入口另验默认、反序命名、混合调用和默认表达式内的嵌套UDF；复杂实参求值和持久重放仍待后续验证。

日历帧表达式：`pg_calendar_expression`对独立PG通用计划检查五种INTERVAL算术、COUNT/FIRST/LAST、普通/空输入除零和LIMIT0不初始化；暂停一个真实Portal检查持久片段版本64。协议结构改动另选`local_plan`；本批仅此两项，未扩张旧窗口全套或恢复。旧calendar/time专项NULL参数预期同步为远端XX000，但本批未重跑这些入口。LAG/LEAD忽略帧表达式已由下述初始化专项接入。

窗口初始化：`pg_window_initialization`用独立PG通用计划对照ROWS/GROUPS整数表达式、LAG/LEAD/NTILE忽略帧时的初始化及RANGE游标错误，含NULL/负偏移、空输入、LIMIT0。结构改动另选local_plan；不默认重跑旧窗口/恢复/全量集合。旧ROWS/GROUPS/LAG错误断言同步为Worker远端XX000；旧大专项未据此声称已重跑。

相关比较EXISTS主路径：`pg_comparison_exists`对独立PG检查五种比较和双操作数方向、NULL/空/重复、NOT、未求值目标、共享CTE/CASE/LIMIT与聚合FILTER，原9条结果并新增F11原多条件门禁SQL的结果断言；计算键仍明确拒绝。仅PG转换模块变化时运行此入口并构建模块即可，复用未改v47协议/Mark内核证据，不默认重跑全量或恢复。

多比较相关EXISTS：`pg_compound_exists`对独立PG检查8条AND/多字段/同字段去重、NULL/重复/NOT、共享CTE/CASE/LIMIT与聚合FILTER，保留“分别可满足但不能同一行满足”的原SQL。无等值键双范围用例必须判false，防止固定DuckDB多条件NestedLoop Mark的OR式匹配；Worker使用私有公共键保留原生Hash Mark完整AND。另选local_plan验证66往返、65拒绝、nullable模式与新模式隔离；不默认全量/性能/恢复。F10原多条件拒绝已转正，旧证据按基线保留。

布尔相关EXISTS：`pg_boolean_exists`对独立PG检查8条OR/AND分支、NOT/NULL/重复、纯局部分支、共享CTE/CASE/LIMIT及聚合FILTER；无ORDER BY的局部OR原SQL按完整bag比较，保留False/True数量与重复。另验128个相关组合超过64预算及可失败RHS拒绝。修改参数连接边界另选pg_adapter；本批无新协议/Worker实现，不默认回归其全套或恢复。F11原OR门禁SQL已转正，历史证据保留。

纯表达式相关EXISTS：`pg_expression_exists`检查8条CASE/COALESCE、等值/范围、整数扩宽、常量RHS空域、OR、NULL/重复和共享CTE/聚合FILTER，对照独立PG。另保留缩窄CAST、MOD除零及单操作数混合内外字段的原始拒绝SQL。仅PG转换模块变化，复用未变协议/Mark内核证据，不默认完整引擎或恢复回归。

F14复用`pg_expression_exists`，追加纯VALUES右源的比较EXISTS、共享MATERIALIZED CTE与OR、相关COUNT和空过滤，含NULL与重复值；保留PG常量折叠22012及原三类0A000边界。只构建转换模块并跑此主路径，无新增wire/Worker或恢复验证。

F15仍复用`pg_expression_exists`：DISTINCT及DISTINCT ON目标、NOT、等值与OR、NULL/重复VALUES，以及未用MOD目标不执行，对照独立PG。此证据不覆盖相关DISTINCT标量、LIMIT/OFFSET、聚合/HAVING或SRF。

F16复用`pg_expression_exists`：纯相关EXISTS的LIMIT 1、LIMIT 3/NOT、LIMIT NULL/DISTINCT/OR以及VALUES上的折叠正数LIMIT，对照独立PG；未验证零/动态/OFFSET与可失败RHS需求域。

F17复用`pg_expression_exists`：纯RHS的OFFSET 0/NULL、等值相关OFFSET 1/2与COUNT阈值、重复/NULL VALUES、NOT及外层分组；正数LIMIT/NULL组合对照PG。非等值正数OFFSET、动态值和可失败需求域尚未覆盖。

F18复用`pg_expression_exists`：LIMIT 0/折叠零值、NOT、DISTINCT/OR、聚合FILTER，以及内表仅授id列而引用amount仍42501。保留原子查询关系/权限元数据，无OFFSET的纯WHERE相关是当前边界。

F19复用`pg_expression_exists`，追加全局相关COUNT/MIN/MAX的COALESCE、CASE、无损BIGINT扩宽等值键及HAVING，含NULL、缺匹配、重复VALUES。新计算键要求完整纯RHS；显式GROUP BY及外层组后计算键仍未开放。

F20复用`pg_expression_exists`：显式GROUP BY为相关键的COALESCE/CASE/无损CAST，标量COUNT/MIN/MAX、HAVING及EXISTS，NULL/重复VALUES和无匹配；反例按label相关却按id分组仍0A000，不能将多组静默压成单值。外层组后计算键仍未开放。

F21复用`pg_expression_exists`：普通外层GROUP BY后的COALESCE相关COUNT/MAX、内外双分组/HAVING，以及外层HAVING消费者，NULL组对照独立PG。定型后逐引用字段重查分组身份；ROLLUP/GROUPING SETS计算键仍拒绝，不能沿直接字段的缺失键补值。

G8在`pg_expression_exists`补五条关系组合主路径：相关聚合经共享MATERIALIZED CTE后LEFT JOIN/HAVING/排序LIMIT OFFSET、共享CTE/UNION去重、内联CTE/ROWS窗口、INTERSECT/EXCEPT及VALUES EXISTS、DISTINCT/COALESCE/LIMIT。比较完整独立PG结果，仅证明这些组合，不代表一般相关标量、恢复或全部矩阵通过。

F22复用`pg_expression_exists`：非聚合纯等值相关标量的单行、零行NULL、原NULL值、重复NULL/重复行的多行错误，以及CASE未选分支不触发基数错误。新部署由pg_frontend.py安装签名守卫，旧部署保留，不据此证明持久重放或一般有限消费者需求域。

F23复用`pg_expression_exists`新增有限无排序LIMIT、ORDER BY id/LIMIT 1、LIMIT 0、COALESCE短路及聚合FILTER的相关标量需求检查。保存sorted-scalar-demand.bound供检查转换边界；实际新增图未做停PG重放。C++转换变化追加pg_adapter聚焦验证。

F24复用`pg_expression_exists`：BOOLEAN相关标量的true/false/NULL及零行，真假重复仍报多行错误；OFFSET 1结果对照PG，OFFSET 3跳过重复行的错误也对照PG21000（当前远端映射XX000）。错误路径必须对照oracle，不能把应报错的OFFSET当成正结果。

F25复用`pg_expression_exists`：普通外层GROUP BY后非聚合相关标量的值/计数、BOOLEAN与缺匹配、CASE未访问重复行、HAVING消费者和真实重复组错误。错误对照PG21000，远端仍XX000；ROLLUP/GROUPING SETS仍门禁。

F26复用`pg_expression_exists`：ROLLUP/GROUPING SETS直接字段相关键的非聚合标量、汇总组NULL、BOOLEAN、CASE抑制重复行及实际重复明细组错误。计算键ROLLUP仍门禁；空外层、多键CUBE与持久重放未由这三条结果证明。

F27复用`pg_expression_exists`：ROLLUP/GROUPING SETS中外层直接键与RHS COALESCE/CASE纯计算键，非聚合NULL标量及COUNT/MIN，含实际NULL明细组与省略键汇总组。外层计算键仍未接。

F28复用`pg_expression_exists`：ROLLUP/GROUPING SETS的无损整数CAST外层键（非聚合标量/COUNT）和nullable BOOLEAN NOT外层键，对照PG；COALESCE外层键仍0A000。只声明原纯度白名单内、逐字段NULL传播的表达式子集。

F29复用`pg_expression_exists`：纯等值相关标量DISTINCT的重复整数/重复NULL/重复文本，零匹配，以及NULL与非NULL并存仍报21000语义（远端XX000）；不把COUNT DISTINCT忽略NULL当作正确基数。

F30复用`pg_expression_exists`：DISTINCT ON键等于唯一输出的整数/NULL/TEXT，混合NULL与非NULL仍报基数错误；TIMESTAMP普通DISTINCT检查类型贯通。键为id而输出label的排序选行形状仍0A000，不把它改成MIN(label)。

H5复用`pg_expression_exists`加入force_generic_plan的generate_series CASE/COALESCE参数五组，覆盖NULL参数/NULL条件、条件分支、方向空集和WITH ORDINALITY，并追加pg_adapter聚焦测试；未重跑原integer-series恢复入口，公共保存图仍为v63字面值。

H6在`pg_expression_exists`新增force_generic_plan序列参数的整数方向比较及AND/OR/NOT三值条件六组，覆盖降序、UNKNOWN选择ELSE、NULL端点；C++变化追加pg_adapter聚焦验证，无协议/Worker变化。

H7在`pg_expression_exists`新增force_generic_plan的简单BOOLEAN CASE及IS TRUE/FALSE/UNKNOWN/NOT FALSE参数六组，保留NULL匹配跳过、非NULL布尔测试结果及WITH ORDINALITY；一般函数/算术和LATERAL仍未接。

H8在`pg_expression_exists`增加通用计划的整数GREATEST/LEAST范围钳制与NULLIF(step,0)五组，检查忽略NULL候选值、NULL步长空集、正负步长及ordinality；无新协议/Worker，追加pg_adapter聚焦测试。

H9在`pg_expression_exists`补SELECT generate_series独立入口、按输出倒序LIMIT、LIMIT 0/WHERE false保护零步长、通用计划CASE/COALESCE参数；原integer-series入口的同一旧门禁SQL转为正结果，不删除原查询。未重复运行其恢复大入口。

H10在`pg_expression_exists`补目标整数SRF的TEXT/NULL/BIGINT常量伴随列、按生成值排序LIMIT、零步长LIMIT 0，以及force_generic_plan CASE参数伴随列的true/false/NULL条件。输入行、多生成器和可失败伴随表达式仍门禁。

H11在`pg_expression_exists`新增原target_series门禁SQL的正结果、输入行降序展开、空输入、NULL端点、排序LIMIT/OFFSET；extension-assessment同一原SQL移至supported列表。步长可能失败及可失败输入不因此开放，无恢复大入口重跑。

H12在`pg_expression_exists`保留原DISTINCT ON常量键+目标序列的1/3行失败SQL，修复后应3行；另验输入DISTINCT ON先去重再展开、生成值参与ORDER时先展开再去重、普通DISTINCT的展开行集。无新协议/Worker。

H13在`pg_expression_exists`补目标SRF的内联CTE、MATERIALIZED CTE、同一共享CTE自JOIN、CTE DISTINCT ON种子及空CTE五条PG对照。CTE列表随种子迁移，递归/写入CTE仍门禁；无恢复大入口重跑。

H14在`pg_expression_exists`补COUNT全局聚合种子、GROUP BY/HAVING+MIN、空输入全局COUNT、空显式分组及普通DISTINCT在展开后去重五条PG对照。窗口、GROUPING SETS、可失败聚合/步长仍门禁，不声称一般ProjectSet。

H15可用`test_pg_resident.py ... --case grouping-series`独立运行五条汇总种子对照（同一列表也保留在pg_expression_exists中），包含ROLLUP、CUBE、空输入汇总组、重复GROUPING SETS及HAVING。仅推导模式泄漏会使GROUPING全0，专项必须核对实际标记和计数；C++变化追加pg_adapter测试。

`pg_window_prefix`独立对照PG验证LAG/LEAD可失败value/default的同序无分区LIMIT/OFFSET前缀，及反向排序需要错误的完整域。修改该任务私有投影识别时同时选择`worker_local_plan`；不将此入口替代分区/Filter掩码、可失败offset或恢复验证。

W2在`pg_window_prefix`保留前三条LAG/LEAD，新增FIRST/LAST/NTH安全固定索引下的帧value有限前缀，包含OFFSET；反向排序错误边界保持。Worker改动仍选择`worker_local_plan`，不把value延迟当作NTH索引延迟证明。

W3在`pg_window_prefix`增加动态NTH索引的未请求0/除零、NULL索引保护value、GROUPS/EXCLUDE空帧，并核对空帧非正索引PG22016；新回调改动仍运行`worker_local_plan`。不据此证明分区/Filter有限需求或所有RANGE错误优先顺序。
