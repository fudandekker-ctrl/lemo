# SQL 基础能力补齐交付证据

工作基线 main `2197639`；任务范围和未完成项见[缺口清单](../development/sql-foundations.md)。只在 macOS ARM64 单机多进程验证，不代表物理多机、Linux、性能或完整 PG/Spark 兼容。

## A：operator-extension 与 main 类型的 v45 联合验证

main `de2d981` 已合入四个 operator-extension 提交，无需再次合并。未发现需要修改生产运行代码的版本/类型兼容错误；修正 `scripts/test_pg_resident.py` 中残留的旧分支 v40 断言为 v45。

Worker 既有 writer fixture 补 DOUBLE，覆盖全部19种公共类型；新增同一6000行来源上的每类型 LAG/LEAD、NULL、跨 chunk、边界及 wire roundtrip，双向 EXCEPT ALL 检查值与重复次数。resident LAG/LEAD 新增 UUID/BLOB/TIMESTAMP/TIME/TIMESTAMPTZ 及5种窄/无符号整数的来源位置 oracle，既有动态参数、peer、Describe、ACL 和失败门禁继续保留；共100条查询检查。该批不改变公共协议或执行语义。

构建为本 worktree 独立 `build/`，只复用原仓库固定 DuckDB、PG function-acl、Python 与 metadata 依赖路径；没有覆盖旧PG安装或原仓库构建。检查测试注册6项后执行相关集合：首次4/6通过，Worker新增夹具用了被拒绝的窄转换、resident保留v40断言。修正夹具后中间补验又发现新增oracle的关键字别名未写AS；修正后Worker 1/1通过（6.40秒），resident 1/1通过（47.61秒），其余原轮次 pg_adapter/local_plan/typed_execution/typed_recovery 4项通过证据复用。不是一次6/6，也未运行全仓回归。

日志：`runs/sql-foundations/batch-a-tests.log`、`batch-a-worker-retest.log`、`batch-a-resident-retest.log`、`batch-a-worker-final.log`、`batch-a-resident-final.log`。最终resident实际制品包含100条检查，详见对应 `runs/pg-resident-*/lag-lead-acceptance.json`。模块边界218文件、Python语法和diff检查通过。

剩余：可失败 LAG/LEAD 参数、六种窗口函数、帧扩展、VALUES及系统组合仍按清单继续；本批不是总目标收尾。

## B1：PERCENT_RANK / CUME_DIST v46

公共节点与mixed ranking输出追加两种kind，结果DOUBLE NOT NULL；v46沿v45布局，旧版本拒绝新kind。GraphAdapter统一推导与实际结果类型；PG准入及窗口形状允许两种内置函数；master新造片段保留版本；Worker直接绑定原生排名，无SQL执行回退。原恢复比较器已逐字段比较节点kind及ranking向量，不新增平行状态。

固定源码：PG17.4 `utils/adt/windowfuncs.c::window_percent_rank/window_cume_dist`，DuckDB1.4.3 `function/window/window_rank_function.cpp`；分区/peer/单行定义与既有排名完整输入契约一致。新节点不携带NTILE参数或帧敏感取值语义。

构建、模块边界、Python语法与diff通过；预览后执行 `pg_fractional_ranking/pg_adapter/local_plan` 3/3（31.32秒），其中resident29条查询含NULL/重复peer/ASC/DESC/多键/分区、无关帧、空/单行、混合SUM/LAG、子查询过滤与TopK。Worker新增6000行跨chunk同spec聚合/分数排名及wire roundtrip，整项1/1（6.93秒）。`test_typed_recovery.py --case fractional`三种保存DAG恢复通过：选中输出、Worker重启后lineage重算、原预算；生产cspark resume与双向EXCEPT ALL比较。不重复无关系统回归，最终总任务验收另按影响选择。

证据：`runs/sql-foundations/batch-b-focused.log`、`batch-b-worker.log`、`batch-b-recovery.log`，对应 `runs/pg-resident-*/fractional-ranking-acceptance.json` 与 `runs/typed-recovery-_k9ywkyg/`。该批没有证明NTILE、FIRST/LAST/NTH或新帧完成。

## F1：单列比较 ANY / ALL v47

保留PG PlannedStmt/SubPlan交接，新增六种不相关单列ANY比较，ALL用受控比较的否定Mark再NOT；恒UNKNOWN测试恢复为typed NULL比较，空右侧的ANY=false/ALL=true单独保持。master继续Gather完整右域。LocalPlan v47沿原布局仅放行非等值Mark比较；旧版本仍拒绝。常量NULL左值实测暴露通用DuckDB Join构造把单侧谓词转为任意条件Join；Worker对已证明左右参数分别属于各自输入的比较直接建立LogicalComparisonJoin MARK，保留原校验，未静默放行任意条件Join。

固定PG17.4 `executor/nodeSubplan.c` 的ANY OR/ALL AND、空集与UNKNOWN定义，以及DuckDB1.4.3 `planner/binder/tableref/plan_joinref.cpp` 的CreateJoin条件提取为源码依据。不新增Apply/规划器或PG Executor业务执行。一般关联、多列比较和超出已有表达式的形状仍待系统补齐。

首轮相关3/3通过，其中61条SQL；补充NULL常量和类型矩阵后，resident在常量NULL ANY真实失败，protocol/adapter仍2/2通过。修复Worker原生构造后最终resident 1/1通过（86.87秒）：115条SQL，含六比较/ANY/ALL、NULL/全NULL/空/重复、文本/日期/DECIMAL/REAL、MATERIALIZED CTE与TopK。新增Worker36种比较/列或常量或NULL左值/非空及空右域，整项1/1（6.25秒）；协议新增五种非等值roundtrip及旧版本拒绝。三种v47保存图恢复在最终native制品通过：选中输出、重启重算、原预算。恢复测试oracle最初缺AS导致Parser错误，已修正并保留失败日志，不计产品执行失败。

证据：`runs/sql-foundations/batch-f-focused.log`、`batch-f-final.log`（真实NULL失败）、`batch-f-native-final.log`（115条通过）、`batch-f-worker-final.log`、`batch-f-native-recovery.log`，SQL明细 `runs/pg-resident-6gqhlccc/quantified-subquery-acceptance.json`，恢复 `runs/typed-recovery-de5kx5k0/`。构建/语法/模块边界/diff通过。新fractional与quantified场景各有独立CTest注册，默认resident不再次执行这两组以避免全量重复；没有删去其专用注册或原有断言。未运行全仓回归，不把本批当作整个子查询目标完成。

## C1：GROUPS / EXCLUDE v48

LocalRowsFrame追加GROUPS单位，LocalPlanNode追加四种排除模式；v48编解码、旧版本门禁、master新造片段版本、原生Window绑定和AQE逐字段比较同步。GROUPS按完整排序元组peer计数，EXCLUDE保留SQL帧域后再排除；同spec排名/LAG仍沿自身帧无关规则。没有新调度/共享计算权威。帧整数解析同步保留未经证明的窄转换门禁，不能剥去转换后悄悄使用原始宽值。

预览后 `pg_window_frames/pg_adapter/local_plan` 3/3通过（38.21秒）：resident79条SQL，其中64条使用独立Python peer-group/排除公式；另含ROWS/RANGE排除、同spec排名/LAG、极大偏移、NULL/负参数、空/单行。Worker6000行8种ROWS/GROUPS与排除组合、wire往返及双向EXCEPT ALL，最终整项1/1（5.87秒）。初始Worker oracle重复声明命名窗口，被固定DuckDB parser拒绝；改为MATERIALIZED CTE各算一次后通过，未放松产品校验。

v48三种保存DAG恢复通过（复用选中输出、Worker重启lineage重算、原预算），SUM GROUPS EXCLUDE TIES与CUME_DIST在完整域重放。typed_execution新增比较器单位/排除变更反例；首轮与两个resident进程同时运行时Worker连接丢失（26.17秒），无源码/配置/超时变化，之后单独复验1/1（69.40秒）。根因未确认，不把首次失败改写为环境已证实或一次全绿。

旧rank-frames专项16条通过；移除旧GROUPS/EXCLUDE和v46 PERCENT_RANK拒绝断言，改为结果检查。旧ROWS综合专项同时覆盖DECIMAL和既有原始Q12/Q49/Q51/Q63；其新增“GROUPS无ORDER”oracle先暴露PG语法拒绝42P20，改用常量ORDER BY 1形成全部peer，并保留无ORDER语法错误断言。最终旧ROWS综合专项通过，见`batch-c-rows-frame-complete.log`及`runs/pg-resident-y4n8ao0b/`；原失败日志保留。

证据：`runs/sql-foundations/batch-c-focused.log`、`batch-c-worker.log`与`batch-c-worker-final.log`、`batch-c-recovery.log`、`batch-c-typed.log`与`batch-c-typed-retest.log`、`batch-c-rank-frames.log`、旧ROWS失败及最终日志；SQL明细 `runs/pg-resident-91cznzy1/window-frames-acceptance.json`，恢复 `runs/typed-recovery-eogodd1c/`。源码/模块边界、Python语法、变更本地链接和diff检查通过；尚未执行最终全仓回归。RANGE值偏移与帧敏感取值函数仍继续补齐。

## B2：FIRST_VALUE / LAST_VALUE / NTH_VALUE v49

追加自有window_values(kind/value/index)向量，nullable输出保留输入公共类型；PG多态结果推导、公共版本/元数/类型校验、master片段最低版本、AQE严格比较及原生执行贯通。复用聚合的同一frame配置函数，支持已有ROWS/无偏移RANGE/GROUPS/EXCLUDE；取值函数保持RESPECT NULLS，LAG/排名仍按自己的帧语义。NTH动态INTEGER索引NULL/越界返回NULL，非正索引在有行时明确报错，空输入不报错；固定DuckDB非正数返回NULL，故原生绑定注入有检查索引，未使用其错误结果。当前NTH索引错误沿既有远端XX000类通道，未声称已映射PG22016。

可失败value/index仍受既有求值门禁保护，完整lazy表达式支持留待后续；这不是全部函数参数已兼容。新增函数表达式只在当前窗口节点去重，避免query-local winref重复；先核对的旧嵌套RANK本来已通过，未改其逻辑。固定PG17.4 windowfuncs.c与DuckDB1.4.3 window_value_function.cpp为语义依据，无业务SQL执行回退。

首轮聚焦 `worker_local_plan/pg_window_values/pg_adapter/local_plan` 4/4（53.17秒）；Worker在6000行每种公共类型上同时验证FIRST/LAST/NTH、ROWS排除、NULL和wire roundtrip（整项8.82秒）。resident19种来源位置独立oracle及OID/typmod保持、GROUPS/EXCLUDE与排名/聚合/LAG组合、NULL/空帧/空输入/最大索引、动态/准备参数、错误与嵌套/MATERIALIZED CTE。随后新增AVG派生多态结果与全NULL常量，最终resident 48条/19类型专项1/1（36.48秒）；复用不变Worker等其余三项证据。v49三种保存图恢复通过：选中输出、Worker重启lineage重算、原预算，包含同spec聚合与GROUPS EXCLUDE后的三个取值函数。

证据：`runs/sql-foundations/batch-b2-focused.log`、`batch-b2-resident-final.log`、`batch-b2-recovery.log`，SQL明细 `runs/pg-resident-390ul18h/window-values-acceptance.json`，恢复 `runs/typed-recovery-qn0_zjc9/`。新增比较器kind/value/index差异反例由typed_execution核对，整项1/1（66.75秒），见`runs/sql-foundations/batch-b2-typed.log`。构建、Python语法、模块边界与diff检查通过；不运行全仓/TPC-DS完整回归。剩余lazy参数、NTILE、RANGE值偏移、VALUES与系统子查询组合继续按缺口清单推进。

## D1：LAG / LEAD参数按需求值 v50

在原window_offsets上扩展求值语义，v50沿v49字节布局。校验器和master片段版本同步；v45–49仍拒绝可失败参数。Worker只在需要lazy的value/default上，将value引用的原始字段和独立存在标记放入同一原生Window，再在结果投影中保护求值：NULL offset返回NULL，越界计算当前行default，目标存在计算目标行value。目标NULL不等于越界；同spec聚合/排名/取值函数及私有帧计数的公开字段顺序保持。无需另一套调度、状态或PG Executor执行。受控表达式/非volatile门禁不变，运行时错误仍沿原通道。

真实错误用显式数值CAST、负长度SUBSTRING和MOD零验证，不改变原有DOUBLE零除Infinity/NaN和CAST ties-even规则。测试初始模型将浮点零除当异常、之后将ties-even错作ties-away，各自保留失败日志，修正oracle后才计通过。Worker6000行验证未访问错误value、未用错误default、NULL offset、动态偏移，与排名/取值窗口、极大FOLLOWING私有计数共存，最终整项1/1（7.19秒）；protocol/pg_adapter两项通过证据来自初轮不变运行源码。resident最终独立公式54条1/1（28.49秒），包括真实错误/未触发错误、NULL目标、文本、同spec peer顺序与ROWS聚合、三分区含NULL键、空/单行及MATERIALIZED CTE；旧pg_lag_lead 100条专项1/1（59.16秒）。v50三个保存图恢复场景通过（选中复用、Worker重启lineage重算、原预算），未使用default中的真实CAST错误在重放时也不得提前触发。

同spec新增测试另暴露已存在的冗余显式CAST恢复缺口：原`CAST(id/2 AS INTEGER)`被PG先消除，除法重定型后返回DOUBLE。保留失败SQL和输出，已登记G批次紧接修复；D的peer行序改用独立ABS表达式验证，不把该CAST算作正确支持。总体目标未因此缩小。

证据：`runs/sql-foundations/batch-d-focused.log`、`batch-d-supplement.log`（oracle失败保留）、`batch-d-resident-complete.log`（CAST缺口）、`batch-d-resident-accepted.log`、`batch-d-legacy.log`、`batch-d-recovery.log`；恢复制品`runs/typed-recovery-f_j9imsi/`，最终SQL清单在对应`runs/pg-resident-*/lazy-offset-acceptance.json`（54条）。构建、Python语法、模块边界、diff及链接检查通过。未跑全仓；FIRST/LAST/NTH参数lazy、NTILE、RANGE偏移、VALUES与其余组合仍继续。

## G1：显式整数CAST与根查询分组域

PG最初将整数除法和SUM等推导为整数，冗余显式CAST可能被消去；之后自有除法改为DOUBLE、SUM改为DECIMAL时，CAST不能随之丢失。使用固定PG17.4自身raw parser保存显式SMALLINT/INTEGER/BIGINT CAST的token身份，转换时恢复合法PG coercion节点；不按嵌套算术共享的最左位置匹配。派生列、CASE、函数与聚合输出同样覆盖。保持已有有检查CAST、溢出和ties-even，不改变公共协议v50，也不引入SQL执行路径。

PG还可能把`SELECT CAST(id/2 AS INTEGER) GROUP BY id/2`的SELECT和分组键合并。根查询独立恢复原始GROUP BY域并保留公开输出转换，前例应有23个除法结果分组；若先CAST再分组则为12组。SELECT/HAVING无法由实际分组域确定时明确42803。嵌套重定型的歧义CAST分组及需恢复的GROUPING SETS/含子查询分组目前仍明确拒绝，未改变类型的嵌套整数原列CAST分组保持可用；这些仍在持续缺口清单，不能据本批宣称一般分组组合完成。

原D批发现的窗口SQL保持原样，检查LAG/LEAD的整数参数、peer行序及ROWS SUM。resident专项19条结果/OID检查另含嵌套操作符、CASE、WHERE/HAVING、派生列、空SUM、SMALLINT/NULL、三个准备参数和Statement Describe；错误检查涵盖转换后无效分组及尚未保存原始域的嵌套/分组集。原始失败、CAST表达式门禁与分组去重暴露日志均保留，最终成功以`batch-g-cast-accepted.log`和对应`runs/pg-resident-*/cast-boundary-acceptance.json`为准。

受影响窗口/adapter聚焦集合4/4（96.17秒），见`runs/sql-foundations/batch-g-final-focused.log`；最后仅收紧歧义保护及保持未重定型分组后，再跑CAST专项1/1（23.99秒）。原有resident numeric-functions专项通过（`batch-g-numeric.log`）；分组集专项通过，证据见`batch-g-grouping.log`。构建、Python语法、模块边界、变更文档链接和diff检查通过；没有全仓回归、性能或物理多机证明。后续继续帧取值lazy、NTILE、RANGE偏移、VALUES及其余组合。

## D2：FIRST / LAST / NTH参数按需求值 v51

v51沿v49字节布局开放已有受控可失败value/index；v49–50继续拒绝。Worker复用原生帧、EXCLUDE及NTH当前行索引，先选择value引用的原始字段和存在标记，再在公开结果投影中保护求值。空帧、NULL/越界索引不访问value；选中NULL保持NULL，存在标记不依赖目标值。NTH索引即使帧为空也按当前行计算和检查，零输入不计算。聚合/排名/LAG和私有FOLLOWING计数的字段映射保持；协议校验、PG转换、master片段最低版本同步，无SQL执行回退。

固定依据为PG17.4 `windowfuncs.c::window_first_value/window_last_value/window_nth_value`及`nodeWindowAgg.c::WinGetFuncArgInFrame/WinGetFuncArgCurrent`，沿固定DuckDB1.4.3原生窗口取行。原非volatile/受控函数与类型门禁保持；NTH非正索引仍沿既有远端错误通道，不宣称22016映射、IGNORE NULLS、NTILE或RANGE偏移已完成。

聚焦`worker_local_plan/pg_window_values/pg_adapter/local_plan`4/4（56.26秒），其中Worker6000行跨chunk同时FIRST/LAST和动态NTH，以未被选中的首/尾行真实CAST错误证明没有提前计算；旧lazy LAG/LEAD/私有帧计数检查同项保留。协议v51 roundtrip通过，49/50拒绝可失败value/index。随后补同spec GROUPS、四种EXCLUDE与SUM/ROW_NUMBER/LAG、整组排除、空输入及保存图版本断言，最终resident专项67条查询/19类型1/1（49.89秒），独立公式和真实错误检查不依赖DuckDB的预计算行为。

`test_typed_recovery.py --case framevalue`三个场景通过：选中结果复用、Worker重启lineage重算、原预算；保存v51描述中未被选中的Nth行携带真实MOD零错误，恢复也必须跳过。恢复结果与独立安全输出双向EXCEPT ALL比较。证据：`runs/sql-foundations/batch-d2-focused.log`、`batch-d2-resident-final.log`、`batch-d2-recovery.log`；resident制品`runs/pg-resident-uvejkqqc/`，恢复`runs/typed-recovery-pndecfpg/`。最后补6000行极大FOLLOWING空帧与私有COUNT共存，Worker整项1/1（7.41秒），见`batch-d2-worker-final.log`。构建、Python语法、模块边界、变更链接和diff检查通过。仅macOS单机多进程，未执行全仓回归；NTILE、RANGE偏移、VALUES及剩余子查询/组合继续推进。

## E1：自有多行常量关系 v52

新增零输入Values叶，expressions按Schema宽度作行优先解释；精确类型/nullable与整行、无来源引用和固定预算校验，旧版本拒绝。没有另增持久字段，v52保留原布局。master沿已有Empty的Single分区与零输入Task路径，Worker直接使用固定DuckDB1.4.3 LogicalExpressionGet+DummyScan，没有假表、业务SQL执行或新调度权威。本批是C++基础契约，PG转换和独立VALUES路由尚未实现，不能作为用户要求的VALUES SQL范围完成。

预览后聚焦`worker_local_plan/typed_execution/local_plan`3/3（83.94秒）。Worker4500行/9000表达式跨chunk验证DECIMAL(38,2)边界值、NULL与重复次数（整项7.12秒）；protocol验证v52 roundtrip及51、缺列、空行向量、错误类型/nullable、来源字段、谓词/端口拒绝。typed_execution整项76.27秒，新增无来源BoundPlan→master→真实Worker的叶、JOIN、聚合与UnionAll四种组合，7个请求分区下叶只执行一任务；公共BoundPlan与ExecutionPlan保存/读取，双向EXCEPT ALL比袋，防止literal被多任务克隆。既有其余typed/core覆盖同项通过，未跑全仓。

`test_typed_recovery.py --case literal`三个保存图场景通过：选中结果复用、Worker重启lineage重算及原重试预算，literal图检查不含测试外部来源路径，恢复不得重新规划。证据：`runs/sql-foundations/batch-e1-focused.log`、`batch-e1-recovery.log`，恢复制品`runs/typed-recovery-rt37z4u5/`。仍仅macOS单机多进程；下一步继续PG转换、路由、公共类型及用户要求的VALUES SQL组合，不把本协议提交当作总目标结束。

## E2：PG VALUES、非空Result与零来源路由

PG ValuesScan接v52叶，完整列定型后更新RTE和Var，保留Describe的精度；无约束NUMERIC NULL不扩大共同精度。PG17.4 `setrefs.c`会清空最终RTE的coltypes/typmods，适配器从scan保留Var读取列签名，未使用列按完整行集推导。非空Result以单行种子→原qual/one-time qual→Project执行，参数false不触发被挡住的MOD错误。PG内部RTE_RESULT不当作外部来源。纯VALUES关系走C++ Portal；系统表加VALUES的元数据查询仍走既有本地兼容，受控表达式、函数权限、来源权限和会话边界保持。仅扩展同一模块内部C ABI描述，不改PG core/Portal ABI、公共wire v52或引入SQL执行回退。

首轮首个独立VALUES暴露适配器读取已清空RTE列表的真实段错误（`batch-e2-values-first.log`），已用上述Var签名路径修复，原SQL保持不变纳入最终专项；仅停止该失败fixture的残留进程，保留其制品。后续混合常量Result暴露PG内部RTE_RESULT准入缺口并修复。DuckDB参考端CTE默认列名、负数CAST括号、TIMESTAMPTZ所需pytz，以及恢复夹具变量/普通角色未创建，分别属于oracle/夹具故障；保留中间日志，未算作引擎通过。参考TIMESTAMPTZ改为UTC文本并核对OID/时间值，没有安装共享依赖或修改业务SQL语义。

最终`pg_literal_values`通过（35.18秒），32条结果/字段查询，另含准备参数、错误、角色和元数据路由检查：独立VALUES、派生、内/外/交叉JOIN、USING/NATURAL、GROUP/HAVING/DISTINCT、默认/显式MATERIALIZED CTE、集合ALL/去重、窗口、排序/LIMIT、混合来源常量分支、2500行输入，以及14种PG可表示类型/OID（含DECIMAL(38,2)、日期时间、UUID、bytea）与NULL/重复。PG产生的零来源共享VALUES v5/v52计划保存后停PG，选中复用、Worker重启lineage重算、原预算三种恢复均通过，DAG不变且一个来源任务。详单与保存图：`runs/pg-resident-44jqmk5w/literal-values-acceptance.json`、`literal-values.bound`、`shared-literal-values.bound`、`constant-result.bound`。

受影响`pg_resident_integer_types/pg_cast_boundary/pg_lazy_offset/pg_window_values/pg_gateway/pg_adapter`6/6（190.71秒），见`batch-e2-related.log`；最终新增角色夹具补齐后`pg_literal_values/pg_gateway`2/2（50.77秒），见`batch-e2-final-accepted.log`；最新构建的adapter也在`batch-e2-final.log`通过，未重复不变重型检查。构建、模块边界、Python语法、变更链接与diff检查通过；没有运行全仓回归。

未完成项保留原SQL及0A000原因在pending_queries：不相关EXISTS InitPlan、多行VALUES单元格PARAM_EXEC、LATERAL、DATE→TIMESTAMP混合转换。标量MAX和IN的独立组合已经通过；不能用它们代替未接的EXISTS。F/G继续补这些实际缺口，另继续NTILE、RANGE偏移和扩展评估。本批不是总目标结束，也不宣称所有VALUES表达式或PG SQL兼容完成。

## F2：不相关EXISTS InitPlan与无输出列的基数

新增内部EXISTS描述，PG EXPR InitPlan仍走原标量基数节点；EXISTS按完整子关系→已有Limit(1)→COUNT(*)→BOOLEAN NOT NULL投影绑定PARAM_EXEC，输入可多列、可含NULL与重复，不以列值是否NULL或标量首值判断存在。不新增公开wire或执行系统，最高仍v52。PG删除所有目标时，零行Empty追加私有类型字段，全局/分组集聚合没有输出状态时用私有COUNT保存真实基数。原分组/HAVING、集合、窗口和LIMIT/OFFSET位置保持；逻辑cap不宣称跨Stage只读取一行。

初轮发现夹具的纯NULL集合分支先被PG定型TEXT，以及CASE默认输出名导致ORDER BY歧义，分别修正参考输入类型和使用位置排序。真实语义探针`CASE WHEN id>=0 THEN true ELSE EXISTS(... WHERE MOD(b.id,0)=0)`暴露参数先连接、未选中分支仍报错，失败日志`batch-f2-exists-deferred-probe.log`保留。当前对CASE/COALESCE条件位置的可失败EXISTS子图明确0A000，覆盖谓词/投影/聚合/窗口及标量基数等潜在错误；不把提前运行后报错算作正确支持。完整需求域仍必须继续补齐，不将该保护作为最终目标完成。此保护不放松原函数权限或白名单。

聚焦`pg_exists_subquery/pg_literal_values/pg_adapter`3/3（86.37秒），见`runs/sql-foundations/batch-f2-exists-accepted.log`。EXISTS专项37条结果查询及准备参数（46.19秒），覆盖空/NULL/多列/重复、丢弃的错误目标表达式、COUNT/MAX空输入、无状态全局分组、重复空分组集、HAVING、窗口、LIMIT/OFFSET、集合、无外层FROM、嵌套与默认/物化CTE。内部ABI检查BOOLEAN NOT NULL、已有limit/count表示、零目标Empty和非法元数；最初ABI夹具的未使用Empty被公共验证正确拒绝，改为真实别名节点后通过，没有绕过验证。VALUES专项原EXISTS组合转为正例，33条（39.74秒），其余原pending仍保留。

实际PG生成的零来源共享CTE/EXISTS计划保存后停PG，选中复用、Worker重启lineage重算、原预算三种恢复均通过，DAG不变、一个来源任务。制品：`runs/pg-resident-1k91zx_x/exists-acceptance.json`、`exists.bound`与`exists-pg-recovery-*`；CASE复现在pending_queries。相关ANY/ALL专项1/1（104.05秒，`batch-f2-quantified.log`），原scalar-subquery专项通过（`batch-f2-scalar.log`），原多行错误契约不变。构建、Python语法、模块边界、本地链接与diff检查通过；未跑全仓，仍仅macOS单机多进程证据。

## G2：无时区DATE/TIMESTAMP共同类型与转换 v53

公共Cast新增DATE↔TIMESTAMP组合准入，保留v49字节布局并由v53门禁；adapter只接固定PG17.4内置timestamp(date)/date(timestamp)，master递归保留新版本，Worker复用既有原生有类型CAST。DATE补零时刻、TIMESTAMP取历法日期，NULL和微秒保持，无浮点中转或会话时区依赖。共同类型扩至TIMESTAMP，贯通VALUES、CASE/COALESCE及集合运算。组合验证另暴露PG消去NULL分支后单参数COALESCE被adapter拒绝，现直接保留唯一参数，仍由PG绑定类型与ACL。DATE字面量/参数有限ISO 1—9999入口、timestamp精度门禁及时区转换限制保持；PG提前折叠产生的BC DATE常量仍按既有入口拒绝，未冒称扩大值域。

本worktree完整构建通过；聚焦worker_local_plan/pg_literal_values/pg_adapter/local_plan 4/4（50.73秒），Worker新增6000行跨chunk双向EXCEPT ALL，覆盖DATE→TIMESTAMP、微秒时间戳→DATE、负纪元、NULL与重复；来源日期500000年转换明确失败。protocol覆盖v53双向Cast保存读取及v52拒绝。初轮发现COALESCE真实缺口后修复，日志保留，不计作环境失败。

新增恢复及边界用例后的最终pg_literal_values 1/1（47.86秒）：39条结果与字段检查，另验证BC及正负无穷；实际PG生成共享v5/v53图，停止PG后通过已有输出复用、Worker重启lineage重算、预算耗尽拒绝3种情形，保存DAG字节不变。首次BC用例被PG折叠成不准入DATE常量，改用显式物化CTE验证运行时Cast；没有放宽字面量校验。实际制品为`runs/pg-resident-8ai66dj2/temporal-casts.bound`及`literal-values-acceptance.json`；日志`runs/sql-foundations/batch-g2-temporal-{build,tests,recovery,recovery-final}.log`。模块边界218文件、Python语法、增量文档本地链接与diff检查通过。未跑全仓回归；本批不解决NTILE、偏移RANGE、VALUES内部子查询参数或条件子查询需求域，总目标继续。

<a id="extension-assessment"></a>
## H1：递归CTE、集合返回函数与UDF现状和最小接入路径

本批只评估和补可重复证据，不新增执行能力，不将当前拒绝门禁视为最终目标。当前调用链为`cspark_pg_convert_query → prepare_query → query_scope/convert_scope → validate_scope → PG standard_planner → graph_plan → GraphAdapter → master → Worker native logical operators`。前置转换先于PG标准规划，所以不能据PG或DuckDB内核支持某语法推断cspark已接通。

| 能力 | 已核对源码与具体缺口 | 最小兼容路径与待定点 |
|---|---|---|
| 递归CTE | PG17.4 `nodeRecursiveunion.c::ExecRecursiveUnion`维护working/intermediate表，UNION用跨轮seen-set去重；`nodeWorktablescan.c`读wtParam工作表。当前`prepare_query`直接拒绝hasRecursive，`cte_scope`拒绝self_reference，公共BoundPlan/LocalPlan只有有向无环依赖，没有有作用域的工作表引用。DuckDB1.4.3已有`LogicalRecursiveCTE`/`LogicalCTERef`，含union_all，不是缺少任务内内核 | 优先评审封闭的自有RecursiveRelation：锚点、递归体、精确Schema、作用域工作表引用、UNION/ALL与停止条件；master收集完整输入并选择Single，Worker绑定原生递归节点，外部Stage DAG仍无环。需要明确迭代/取消/资源上限和恢复边界、需求LIMIT能否早停、SEARCH/CYCLE生成字段；不得改成PG Executor或擅自新增跨Stage循环调度。这是尚未批准的表示/求值契约，不能仅删hasRecursive门禁 |
| SRF/FROM表函数 | `query_scope`仅接relation/join/subquery/cte/values，RTE_FUNCTION被拒；target SRF也不能进入现有标量owned_expr。PG17.4 `nodeFunctionscan.c`/`nodeProjectSet.c`分别处理FROM与投影SRF，ROWS FROM有zip和短输入NULL补齐，WITH ORDINALITY是BIGINT，不能作普通CrossJoin。DuckDB `src/function/table/range.cpp`、`unnest.cpp`已有原生核 | 可独立继续整数generate_series的自有有类型关系节点及PG FunctionScan转换，沿既有Single/普通来源调度；明确起止包含、正负步长、NULL零行、零步长错误、溢出终止、输出INTEGER/BIGINT、ordinality。相关LATERAL与target多SRF的zip/NULL补齐另需相应关系语义，不能只转换单个函数后宣称全部SRF。数组UNNEST还依赖尚未开放的公共嵌套类型。无需另造规划系统或WorkerSQL路径 |
| SQL表达式UDF | 既有专项6形状在PG inline前拒绝，`convert_scope`的定型调用owned_expr无法接用户FuncExpr。PG17.4 `clauses.c::inline_function`是static，检查SQL语言、非SECURITY DEFINER、非set/record、无proconfig、递归/EXECUTE、函数体形状、声明与正文易变性、STRICT及参数使用次数；`simplify_function`先尝试evaluate_function，再inline。直接对任意用户调用运行eval_const_expressions并非安全inline-only API | 沿已批准[UDF设计](../reference/sql-foundations.md#udf-contract-next)继续安全SQL表达式展开：在PG拥有的绑定/展开阶段接入受控inline-only入口（若需PG core改动，使用新的独立部署），保留原函数及展开体权限/依赖，再按既有自有类型规则转换；拒绝残留FuncExpr、递归/表访问/非确定性体及PG拒绝内联的调用，不执行正文SQL。先实现纯表达式路径和缓存替换/撤权、STRICT/非STRICT、NULL、重复/未用参数的可失败求值次数测试。此为已有架构内的后续实施项，不能以本次评估代替实现 |
| 原生/其他语言UDF | 公共ScalarContract是固定内置语义，没有稳定实现摘要、Worker注册/能力协商及重放版本权威；现有DuckDB向量函数接口不自动解决定义分发 | 静态C++注册可作为最小后续方案，但定义/实现版本权威、PG名称与ACL、Worker匹配失败和持久重放必须先明确，沿现有UDF设计讨论；不序列化函数指针或自动引入Python/JVM/动态库系统 |

真实resident新增注册`pg_extension_assessment`：3种递归形状（含未使用定义），6种SRF形状（FROM、LATERAL、target、ordinality、ROWS FROM zip、UNNEST），以及原6种SQL UDF门禁。所有拒绝要求SQLSTATE 0A000且零交付行，易变序列未触发。原生DuckDB额外探针仅证明内核候选：负步长包含端点、NULL表生成器零行、递归UNION全局去重；表generate_series零步长报错，而标量generate_series零步长返回空列表，证实不能盲用标量列表加UNNEST替代PG合同。这些原生SQL只是测试oracle，未进入业务执行路径。

本批没有将递归、SRF或UDF标为完成；可兼容闭环的SRF/安全SQL表达式UDF仍列后续实施，真正新增的递归工作表/原生UDF版本权威契约留待具体讨论。其余NTILE、RANGE和子查询工作不因本评估停下。

H1验证制品：`runs/pg-resident-wl1owsgb/extension-assessment.json`及`sql-udf-contract.json`，最终专项1/1（13.13秒），日志`runs/sql-foundations/batch-h-assessment-final.log`。首次15形状门禁专项1/1（12.44秒）后增加原生差异探针，按变化后的测试重新运行；没有代码运行能力变更或全仓回归。独立build重配置、Python语法、测试注册/标签、文档新增链接及diff检查通过。

## B3：NTILE分区初始化参数与原生任务执行 v54

固定PG17.4 `windowfuncs.c::window_ntile`在首个非NULL当前行初始化桶数，前缀NULL保留在总行数中，后续参数完全忽略。v54向window_values追加Ntile=3、INTEGER桶表达式和nullable INTEGER输出，不加wire字段；版本门禁/codec、PG数字参数归一、adapter定型、master片段版本保持同步。帧与EXCLUDE不影响NTILE，其他同spec函数的敏感帧不被改动。Worker原生窗口携带参数引用的原始字段和同序ROW_NUMBER，私有类型化表达式回调只检查当前行及以前的前缀，至首个非NULL停止；后续错误参数不执行。LIST/STRUCT只在任务内承载原始列，公共19种类型及来源/结果权威不变，未加入Worker业务SQL或自定义函数注册系统。

追加LIMIT首行NULL测试发现真实提前求值：私有投影先处理整chunk，后续行MOD错误在请求首行时触发，原复现保留`batch-b3-ntile-tests.log`和`batch-b3-ntile-limit-probe.log`。现对同任务Project/匹配无分区窗口排序链，完整分区计算之后、桶投影之前加上有限请求行数（含OFFSET）；不匹配Sort必须先取得完整窗口结果，不能隐藏错误。Filter或分区窗口后的动态/未证明安全NTILE有限消费者仍需完整需求域，adapter现明确0A000门禁，2条用例和原因写入制品；不能把这部分视为已完成。已知正整数字面量/NULL沿普通路径保留。此项与F条件子图需求域一起继续，不作为架构阻塞或目标终点。

Worker新增6000行、前缀2个NULL、完整总数6000、后续MOD错误被忽略、空ROWS帧/EXCLUDE仍不改变NTILE，双向EXCEPT ALL检查整行和重复次数。protocol验证v54 roundtrip及旧版本、错误桶类型/index、nullable、输出类型、未知枚举拒绝。聚焦worker_local_plan/pg_ntile/local_plan 3/3（27.75秒）；之后仅追加消费者门禁和resident恢复/组合探针，最终pg_ntile/pg_adapter 2/2（30.06秒），未重复全仓回归。

最终resident21条结果/INTEGER OID23检查，覆盖常量与动态参数、分区、peer、无ORDER BY、NULL/零输入、桶数超过行数、混合窗口、GROUPS/EXCLUDE、CTE/聚合、LIMIT/OFFSET和不匹配排序错误域；6种运行错误确保零交付行（远端错误沿现有XX000，非PG22014映射），另2种需求域门禁明确0A000。实际PG共享v5/v54计划停止PG后，已有输出、Worker重启lineage、预算耗尽3种恢复通过，原DAG字节不变。制品`runs/pg-resident-z1n7m9o1/ntile-acceptance.json`、`ntile.bound`、`shared-ntile.bound`。日志`runs/sql-foundations/batch-b3-ntile-{build,probe,tests,tests-final,recovery,accepted}.log`；最终build、218文件模块边界、Python语法、增量文档本地链接与diff检查通过。更多关系消费者需求域、偏移RANGE及其余子查询/扩展实施仍未完成。

## C2：精确数值RANGE偏移与非偏移边界 v55

新增自有LocalRangeFrame与v55持久字段，adapter导出PG WindowAgg的起止与类型化偏移；协议校验唯一偏移排序键、整数/DECIMAL类型、无输入列引用、边界/offset对应及与ROWS/GROUPS互斥。非偏移CURRENT ROW/UNBOUNDED允许原有多键peer和无ORDER BY。master片段版本与AQE比较同步，Worker使用原生RANGE边界和同一EXCLUDE；任务内HUGEINT精确键和十进制有符号边界计算保留38位，不用DOUBLE，也不把溢出变成范围错误。小于键网格的偏移按起止方向取ceil/floor；先精确计算再将超域阈值化为严格位于公共键域之外的±10^38，不先截断偏移。公共Schema仍19种类型，恢复只保存自有帧/表达式。

首轮local_plan通过；Worker新UBIGINT测试发现固定DuckDB IntegralValue::Get经int64_t窄化UINT64的真实问题，已用显式upper=0/lower=UINT64转换修复。resident的普通和38位独立比较用例通过后，最大BIGINT偏移的原生SQL oracle溢出，改用独立预期；不是cspark该SQL失败，也不是环境故障。原日志`runs/sql-foundations/batch-c2-range-tests.log`保留这两个不同原因。修复后worker_local_plan/pg_range_offsets 2/2（30.58秒，Worker8.04秒）；Worker新增每种公共整数与DECIMAL排序键的6000行跨chunk、NULL、UINT64边界和双向EXCEPT ALL，普通参考用精确DECIMAL(38,2)比较以避开原生UBIGINT加法溢出。

最终追加lazy取值、共享恢复及AQE比较检查后pg_range_offsets/dataset/pg_adapter 3/3（30.48秒）。resident31条查询：升降序、分区、NULL、peer/四类EXCLUDE、起止CURRENT/FOLLOWING/UNBOUNDED、同侧空帧、多键/无排序非偏移、参数0/正/NULL/负、空输入、聚合/FIRST/LAST/NTH/排名/LAG/NTILE组合。38位正负极值和细于排序键20位小数网格的偏移由Python Decimal precision100独立逐对比较；未选中MOD错误与空帧value不求值。真实PG共享v5/v55计划停PG后通过既有输出、Worker重启lineage和预算耗尽3种恢复，保存DAG不变；dataset检查边界、offset内容/缺失改变会使AQE计划比较不同。

制品`runs/pg-resident-z0oms75w/range-offsets-acceptance.json`、`range-offsets.bound`、`shared-range-offsets.bound`；日志`runs/sql-foundations/batch-c2-range-{build,tests,retest,accepted}.log`。FLOAT/DOUBLE偏移与日期INTERVAL两种具体0A000门禁及原因列在制品，后续继续补齐，不能据数值通过宣称RANGE全域完成。最终构建、模块边界218文件、Python语法、文档新增本地链接和diff检查通过，未做全仓回归，未推送。

## C3：FLOAT/DOUBLE RANGE及相等边界完整peers v56

固定PG17.4 float.c的in_range_float8_float8/float4_float8明确NaN排序、无穷相消和溢出规则，不能将其直接换成普通加减。v56沿v55帧布局新增浮点准入，adapter/master保留最低版本；FLOAT键只在任务内精确拓宽为DOUBLE，原公开类型不变。私有边界回调处理负/NaN偏移错误、NaN peers、有限溢出和无穷相消（按lower/upper给出负/正无穷）。NULL键/零输入不比较，未通过删除校验或SQL执行扩大支持。

源码和原生探针又确认DuckDB1.4.3同值offset边界问题：3个相同键的RANGE BETWEEN 0 FOLLOWING AND 0 FOLLOWING原生结果3/2/1，PG语义应3/3/3。Worker对计算边界等于当前键的情形使用原生peer起止标记，覆盖零偏移、舍入后不变、NaN/无穷和v55精确键。实际cspark用例返回3/3/3，raw DuckDB诊断结果独立保存在制品，不将错误内核当oracle。

首轮pg_floating_range/local_plan通过，Worker测试夹具用了未引号key别名而解析失败，修正夹具后worker_local_plan 1/1（8.13秒）。新增INTEGER/FLOAT/DOUBLE各6000行同值/NULL/NaN/±Infinity与大值舍入数据，双向EXCEPT ALL参考只用PARTITION BY peer计数，避免原生RANGE错误作为预期。protocol验证v56 FLOAT/DOUBLE保存读取、v55拒绝及精确键拒绝浮点偏移。

最终pg_floating_range/pg_range_offsets/pg_adapter 3/3（66.20秒）：浮点53条结果查询，独立按PG in_range逐候选比较，REAL先作float32取整；覆盖升降序、PRECEDING/FOLLOWING同侧/跨侧、4种EXCLUDE、NULL/NaN/±Infinity、有限溢出、参数0/小数、NaN/负/NULL错误与空输入、NULL键不比较NaN偏移、取值函数和相等边界回归。整数/DECIMAL原专项31条及v55共享恢复回查通过；浮点实际共享v5/v56计划停PG后同样通过已有输出、Worker重启lineage和预算耗尽3种恢复，保存DAG不变。

最终浮点制品`runs/pg-resident-t_f2pe4b/floating-range-acceptance.json`、`floating-range.bound`、`shared-floating-range.bound`；整数回查`runs/pg-resident-2gv36_x8/range-offsets-acceptance.json`。日志`runs/sql-foundations/batch-c3-floating-range-{build,tests,worker,accepted}.log`。构建、218文件模块边界、Python语法、增量文档本地链接和diff检查通过；未做全仓回归。日期时间INTERVAL偏移、一般消费者求值域及子查询/扩展实施继续，目标尚未完成。

## E3：VALUES安全子查询单元格与完整输入行展开 v57

PG ValuesScan的单元格PARAM_EXEC保留owner Plan，C++类型从实际Scalar/Exists/Mark生产者推导，未使用列及NUMERIC精度也保留；复用已有参数连接与标量/Mark关系。前端仅接可证明至多一行、无标量多行失败和已有表达式错误的生产者及安全单元格，覆盖MIN/MAX/COUNT、EXISTS、IN/ALL等；SUM等未证明的状态、多行标量及MOD等可失败单元格仍0A000，后续补完整需求域。这是普通能力批次，未把剩余门禁当作架构阻塞或整个VALUES目标完成。

最初按行序号展开公开CASE，小查询25条通过，但2500行触发既有PG plan-handle 512KiB限制（`batch-e3-values-parameters-accepted.log`）；没有放宽限制。改用v57 Values的0或1个完整输入，公开行优先矩阵直接引用参数字段，保留原10000单元格预算，master沿完整Gather/Single，零输入v52保持。输入M行、模板N行产生M×N行，空输入零行；旧版本拒绝新arity。Worker最终绑定为原生CrossProduct（输入×私有模板索引）及类型化平衡CASE投影，私有展开不进入保存计划；因为固定DuckDB foldable ExpressionGet会丢掉child基数，直接附child会错误处理全常量模板。新增常量12000行/空输入检查实证该问题（`batch-e3-values-parameters-worker-final.log`），修正后通过，不靠假来源或SQL执行。

最终SQL专项30条，含原始MAX复现、COUNT/MIN/MAX、空/NULL、内部LIMIT1、EXISTS/IN/ALL、CASE/COALESCE、嵌套标量、JOIN/CTE/集合/聚合/窗口、外层过滤/LIMIT、未使用列及参数绑定；验证OID与typmod（NUMERIC(18,2)为1179654）、2500行跨chunk结果、缓存SELECT撤权42501。2500行保存bound为98143字节，低于未变的512KiB；真实一来源共享v5/v57 bound停止PG后，通过已有输出、Worker重启lineage和预算耗尽3种恢复，原DAG不变。制品`runs/pg-resident-0hx_oap8/values-subqueries-acceptance.json`、`large-values-subqueries.bound`、`shared-values-subqueries.bound`；这些为最终Native投影后的交付制品，对应`batch-e3-values-parameters-delivery.log`。

protocol验证v57有输入保存读取及v56/双输入/非法引用/nullable拒绝。Worker6000行展开12000行，混合列/常量与全常量模板、NULL/重复/空输入比袋；master请求7分区、3个文件输入（含重复文件）的完整Gather、列引用与全常量、空/非空四种组合，公共bound/执行计划保存读取、真实Worker结果双向EXCEPT ALL通过。最终worker_local_plan/pg_values_subqueries/typed_execution 3/3（132.30秒：8.03/38.19/86.03秒），随后补足master全常量组合的typed_execution 1/1（85.30秒）。legacy pg_literal_values与pg_adapter的51.23/0.33秒证据复用自`batch-e3-values-parameters-final.log`，其零输入执行路径未再变更；local_plan 0.55秒复用自core批次。没有重复全仓回归。

Worker旧网络夹具曾在成功状态后把合法close_query=draining当失败（core日志），现按既有接口在原截止时间内轮询直至closed；不是放宽结果/关闭断言，也不是bootstrap失败。日志统一为`runs/sql-foundations/batch-e3-values-parameters-{build,tests,accepted,v57,core,final,delivery,master-final}.log`。最终构建、218文件模块边界、Python语法、增量文档本地链接和diff检查通过，未推送。

## F3：VALUES标量子查询按需基数检查 v58

固定PG17.4 `nodeSubplan.c::ExecScanSubPlan/ExecSetParamPlan`的标量子查询要求零行NULL、单行取值、多行错误；条件分支未消费该参数不能提前抛基数错误。本批为仅在VALUES单元格消费的纯RHS拆分“收集至多两行”和“消费时检查”：既有Limit 2→MIN/COUNT给出有类型值及0/1/2行数，公共受控`__cspark_scalar_value`在原生CASE/COALESCE选中的单元格检查。其他参数消费者和可失败RHS保持原边界，不引入业务SQL执行。v58沿现有scalar布局，v57拒绝新表达式。

Worker既有可失败节点检查物化继续生效；未取消任何检查。简单有限LIMIT只在独占Project链下裁剪VALUES模板到OFFSET+LIMIT，跳过的OFFSET前缀仍求值，共享根不被裁剪。LIMIT 0、Filter/Sort或其他未证明的有限消费者仍0A000；SUM/可失败RHS、其他可失败单元格与LATERAL继续推进。多行错误沿当前远端通道为XX000，尚未映射PG 21000。

新增resident专项覆盖空/单/多行及多行全NULL、CASE/COALESCE未访问错误、纯JOIN/分组/HAVING/DISTINCT/集合RHS、准备参数、前缀LIMIT/OFFSET与MATERIALIZED完整域；保存v58共享图后停PG，验证结果复用、Worker重启lineage重算及原预算三种恢复。Worker对19种公共类型各6000行检查单行值复制和零行有类型NULL，另验负行数、多行错误和未选CASE分支；协议检查v58 roundtrip、v57拒绝及非NULL BIGINT计数契约。测试不把DuckDB的预计算标量行为当作PG按需求值oracle。

最终聚焦`worker_local_plan/pg_deferred_scalar/pg_values_subqueries/pg_adapter/local_plan`5/5（78.25秒），见`runs/sql-foundations/batch-f3-final-focused.log`；新增专项15个成功查询、5个真实基数错误、4个明确待办形状及三种停PG恢复，制品`runs/pg-resident-sy03rmo5/deferred-scalar-acceptance.json`。早期用MOD谓词验证多NULL错误触发现有可失败RHS门禁，改用等价纯OR谓词；排序有限消费者仍门禁，测试不将其误报为已支持。构建、Python语法、218文件模块边界、变更链接及diff检查通过。仅macOS单机多进程；未运行全仓回归，持续目标与其余缺口保持开放。


## F4：VALUES的零LIMIT与排序完整域消费者

沿v58现有表示补消费者语义，没有新协议或另设执行系统。正数LIMIT经过独占Project/Sort链时，Sort要求消费所有VALUES模板，保持完整检查后排序；不会裁剪原始模板冒充排序后的前缀。零LIMIT沿同一独占链给VALUES参数输入添加普通恒假Filter，保留原模板、收集关系及可达性校验，运行时零输入不访问单元格；不是将多行错误替换成NULL。固定PG17.4 `nodeLimit.c::ExecLimit`在LIMIT_RESCAN确认零count后直接返回、尚未获取OFFSET前缀，因而零LIMIT加正OFFSET也不求值。共享根边界保持：生产者内部零LIMIT输出零行，消费者外部LIMIT仍不能隐藏完整共享生产者的错误。

新增正常形状包含零LIMIT、零LIMIT加OFFSET、排序零LIMIT、升降序/NULL/偏移及派生列；多行标量位于排序尾部仍必须XX000，不被LIMIT 1掩盖。保存排序正数LIMIT共享图与含真实多行标量的零LIMIT共享图，分别停PG跑结果复用、Worker重启lineage重算及原预算恢复；后者预期空袋。Filter后有限LIMIT与可失败RHS继续显式门禁，不将这两个消费者修正扩张为一般需求域完成。

最终聚焦`pg_deferred_scalar/pg_values_subqueries/pg_adapter/bound_plan`4/4（76.33秒），日志`runs/sql-foundations/batch-f4-final-focused.log`；实际新专项22个正常查询、6个多行基数错误、2个明确待办形状与两套各三种停PG恢复，制品`runs/pg-resident-_6uauwv4/deferred-scalar-acceptance.json`。首轮消费者专项1/1（33.97秒）通过后补保存恢复再运行最终集合；首次构建误用不存在的boolean literal helper，已改为公共恒假比较表达式。构建、Python语法、218文件模块边界、变更文档链接及diff检查通过。Worker/protocol表达式契约未变，复用F3 core证据，未重复引擎或全仓回归；仍仅macOS单机多进程。


## G3：嵌套查询显式整数CAST分组域

G1只在根查询恢复PG去重前的GROUP BY原始表达式；嵌套查询若`SELECT CAST(id/2 AS INTEGER) GROUP BY id/2`在自有DOUBLE除法下应保留23个分组，即使转换后的输出有重复。adapter现从该Query已绑定RTE调用PG17.4 `expandRTE`取得完整列，再按`parse_relation.c::buildNSItemFromLists`的字段合同建立局部ParseNamespaceItem。保持真实rte/属性索引、类型/typmod/collation、alias、删除列空位置、原参数绑定钩子及权限信息，仍由PG transformExpr绑定原分组表达式，自有normalize转换后复用原根查询分组域/SELECT/HAVING合法性检查。没有重新规划/执行业务SQL、PG core改动、公共版本或Worker变更。

仅对实际重定型且带显式整数CAST歧义的嵌套分组构建局部namespace，普通JOIN分组不扩大门禁。含JOIN的USING/outer nulling字段与外层相关namespace未重建，仍明确0A000；需改变分组集/GroupingFunc引用的形状同样保留，不以删除校验获得支持。不能由本批宣称所有嵌套分组CAST或一般分组组合完成。

新增派生表、MATERIALIZED定义、深层同名alias、读取MATERIALIZED CTE、整数CAST分组/HAVING和NULL/重复输入；无CAST嵌套JOIN仍允许。SELECT无法由真实分组域确定的嵌套反例由原0A000变为正确42803。保存带重复转换输出的共享分组图，停PG后检查复用、Worker重启lineage重算及原预算，结果按独立Python分组与自连接袋比较。原CAST/window/参数/Describe及GROUPING SETS门禁测试保留。


首轮原CAST专项因脚本main内部重复`import math`遮蔽已有全局导入而中断；这是测试辅助代码错误，已移除局部重复导入并复验其原FLOAT RANGE消费者。随后`pg_floating_range/pg_cast_boundary/pg_adapter`3/3（76.51秒），日志`runs/sql-foundations/batch-g3-final-focused.log`。新增深层alias、NULL、CTE及三种停PG恢复均在本轮制品内。最后进一步补原ParseState参数钩子传递与三个嵌套GROUP BY准备参数；以最后专项结果为准。

参数钩子最终制品`pg_cast_boundary/pg_adapter`2/2（43.40秒），见`runs/sql-foundations/batch-g3-parameters-final.log`；实际31条CAST结果/OID检查和三种停PG恢复，制品`runs/pg-resident-lbtrf5zg/cast-boundary-acceptance.json`。独立真实resident `--case grouping-sets`通过，涵盖NULL/合成NULL、重复集、空总计、位顺序、HAVING、AVG、窗口和多Worker，见`runs/sql-foundations/batch-g3-grouping-sets.log`及`runs/pg-resident-lo3ycees/`；该形状没有独立CTest具名注册，因此不将未匹配的`pg_grouping_sets`正则当作测试。最终构建、Python语法、218文件模块边界、文档变更链接及diff检查通过。未重复Worker协议core或全仓回归，公共表达式/执行器未变；仍仅macOS单机多进程证据。持续任务剩余JOIN/相关分组CAST、分组集引用及其他SQL缺口继续实施。


## G4：分组集CAST域与GROUPING引用同步

固定PG17.4 `parse_clause.c::transformGroupingSet/flatten_grouping_sets`将原始分组项转成GroupingSet中的ressortgroupref，`parse_agg.c::finalize_grouping_exprs_walker`为每个同层GROUPING参数记录对应refs，后续planner再得到cols。本批在raw mark收集时展开GroupingSet/List/隐式行元组的叶项；原始表达式恢复产生新分组引用后，递归更新已有GroupingSet和同层GroupingFunc.refs，跳过子查询作用域。不改GROUPING位次、重复集合或现有Worker分组算子，也不引入新公共版本。

分组类型规范化发生显式CAST变化时，即使无需替换键，也重新检查SELECT/HAVING和GROUPING参数。PG要求GROUPING参数本身等于某个分组表达式；仅仅“能由键计算”不足。例如分组`id/2`经自有定型变成DOUBLE后，`GROUPING(CAST(id/2 AS INTEGER))`应42803，反向形状同样拒绝。普通SELECT对分组键作CAST仍允许。JOIN nulling/USING、外层相关及含子查询分组需另补原始绑定，不以本批扩大宣称。

新增GROUPING SETS、重复集、多键位序、ROLLUP、CUBE、HAVING、真实NULL与空总计、嵌套和两种分组方向的错误；保存含subtotal与重复转换输出的共享图，NULL安全自连接后按独立Python袋结果检查，并在停PG后验证复用、重启lineage及原预算恢复。原G1/G3数值、嵌套、准备参数及Describe测试保持。

首轮分组引用专项1/1（51.25秒）后增加CUBE/NULL/独立GROUPING反例；恢复夹具最初因分组集展开产生多来源Stage而在执行前拒绝（`runs/sql-foundations/batch-g4-recovery-gate-rejection.log`），不是结果错误或恢复损坏。恢复SQL现显式物化单个来源base，再共享分组结果，满足既有夹具单来源Stage前提；普通分组SQL仍直接验证，不修改来源强度或预期结果。独立GROUPING参数检查首次插入了错误的辅助函数位置，构建拒绝；已移至convert_scope定型后，并将最终命令改为构建成功才执行测试，旧二进制运行不计交付证据。

最终`pg_cast_boundary/pg_adapter`2/2（55.75秒），日志`runs/sql-foundations/batch-g4-final-focused.log`；40条结果/OID检查及三种停PG恢复，制品`runs/pg-resident-tymn0hlb/cast-boundary-acceptance.json`。构建、Python语法、218文件模块边界、文档变更链接及diff检查通过；公共协议和Worker执行器未变，未重复其core或全仓回归。仍仅macOS单机多进程证据；JOIN/外层相关、含子查询分组及其他SQL基础缺口继续推进。

最终制品独立`test_pg_resident.py --case grouping-sets`亦通过，保留真实NULL/小计、重复集、空总计、位序、HAVING、AVG、窗口及多Worker组合，日志`runs/sql-foundations/batch-g4-grouping-sets.log`，制品`runs/pg-resident-f_mbs5n_/`。该辅助入口未改动，无额外测试注册或测试强度缩减。


## G5：拆分PG初始合并的CAST/非CAST分组域

新增原样复现`SELECT CAST(id/2 AS INTEGER),COUNT(*) ... GROUP BY GROUPING SETS ((CAST(id/2 AS INTEGER)),(id/2))`。PG初次整数除法绑定把两键去重，G4全局替换同一引用会将两集合都改为DOUBLE域，错误输出46行；实际自有语义应有12个整数键组和23个DOUBLE键组，共35行。两个键分别有自身输出权威，raw-only集合中显式CAST键缺席，投影为NULL，不能因为能由Double键再计算CAST就冒充存在。

修正改用PG17.4公开`parse_clause.c::transformGroupClause`：已有raw group结构的叶先transformExpr绑定并沿现有normalize_numeric定型，以解析私有ParamRef引用这些已绑定表达式，PG在独立ParseState副本中重新建立分组键、GROUPING SETS/ROLLUP/CUBE及重复集合。SQL92输入列优先于输出alias、ordinal仍交PG处理；不存在运行参数新增、业务SQL执行、PG core变更或另一套规划器。保留仍由排序/去重/窗口使用的隐藏目标，清理不再引用的旧分组隐藏项并重排resno；GROUPING.refs按各参数的实际键重新匹配，不能沿旧编号统一替换。

普通GROUP BY无分组集时，先按同一规则验证GROUPING参数，再在PG owned转换阶段折为INTEGER 0，修复原`GROUPING outside grouping sets`门禁。保留不合法参数42803，零输入不会新增行。无相关引用的SELECT标量子查询继续可与重绑分组组合；分组项自身含子查询、相关消费者及需重建的JOIN命名/nulling域仍明确门禁，不缩小持续目标。

独立Python按整数ties-even键和Double键分别建袋，验证双域普通分组、GROUPING SETS、ROLLUP/CUBE、重复集合、缺席键NULL、真实NULL、位序、HAVING、alias/ordinal、嵌套和普通GROUPING。保存显式共享base后的双域分组结果，NULL安全自连接包含小计后，在停PG情况下验证复用、Worker重启lineage与原预算。初始错误证据见`runs/sql-foundations/batch-g5-split-domain-before.log`；首个测试参考未区分缺席CAST键NULL，已按GROUPING SETS输出合同修正，原SQL保留。普通GROUPING门禁及仅输出GROUPING时raw位置未匹配问题在迭代中实际复现并修复。

最终聚焦`pg_values_subqueries/pg_cast_boundary/pg_adapter`3/3（111.03秒），日志`runs/sql-foundations/batch-g5-final-focused.log`；CAST专项55条结果/OID检查、双域共享图三种停PG恢复，制品`runs/pg-resident-ag6fjjp5/cast-boundary-acceptance.json`。最后明确保留无相关SELECT标量子查询组合，并将分组项子查询/相关消费者与其区分；相关scope仍明确拒绝。Python语法、218文件模块边界、构建无警告、文档变更链接和diff检查通过。没有协议、Worker或依赖版本改动，不重复无关core或全仓回归；仍仅macOS单机多进程证据，持续目标保持开放。

最终制品resident `--case grouping-sets`通过，保留真实NULL/汇总NULL、重复集、空总计、位序、HAVING、AVG、窗口及多Worker组合，见`runs/sql-foundations/batch-g5-grouping-sets.log`与`runs/pg-resident-6eitcgw9/`。未改变故障强度、超时、数据规模或测试注册。


## G6：嵌套JOIN的局部分组namespace与nulling域

G3的局部分组ParseState拒绝所有RTE_JOIN，导致普通嵌套JOIN显式整数CAST分组仍0A000。本批按固定PG17.4 `parse_clause.c::transformFromClauseItem/markRelsAsNulledBy`从已绑定jointree重建命名可见性及nullable侧：无别名JOIN保留输入的限定表名但隐藏不限定列入口，JOIN别名隐藏全部输入，USING AS别名只暴露合并列；LEFT/RIGHT/FULL分别标记nullable子树，含其内部JOIN输出。保留真实RTE索引、权限信息、类型/typmod/collation和原参数钩子。

JOIN namespace的输出Var继续由已有`normalize_numeric`调用PG `flatten_join_alias_vars`展开，保留USING共同类型、FULL COALESCE及外层nullingrels，不手写另一份合并值规则。这样直接输入字段、合并字段、重命名JOIN输出和多层外连接恢复为同一owned表达式与稳定字段。未改公共协议/Worker、PG core或规划/执行权威。外层相关引用与分组项子查询仍须自身绑定契约，不将本批作为一般相关分组完成。

新增INNER/LEFT/RIGHT/FULL/CROSS、NATURAL FULL、USING别名、整体JOIN别名/列重命名、FULL再接LEFT，分别用独立Python结果检查缺席输入NULL、合并值和计数。另含派生除法使USING共同类型由初始INTEGER变为DOUBLE，再在嵌套GROUPING SETS拆分CAST/非CAST域；错误SELECT和GROUPING参数要求42803。保存从单一共享base输入形成嵌套FULL JOIN及双域分组的共享图，NULL安全自连接后停PG验证复用、Worker重启lineage重算和原预算；保持原恢复夹具故障强度。

首轮CAST/JOIN新增形状1/1（88.37秒）后补USING共同类型重定型、非法分组及保存JOIN图恢复。最终`pg_cast_boundary/pg_adapter`2/2（91.36秒），日志`runs/sql-foundations/batch-g6-final-focused.log`；CAST专项67条结果/OID检查和嵌套FULL JOIN共享图三种停PG恢复，制品`runs/pg-resident-lc6dw7mf/cast-boundary-acceptance.json`。独立resident `--case join-using`通过49条SQL、标签/类型、NULL/重复/嵌套/参数、列权限和缓存撤权检查，见`runs/sql-foundations/batch-g6-join-using.log`及`runs/pg-resident-x5436uqw/`；`--case grouping-sets`亦通过NULL/小计、重复集、空总计、位序、HAVING、AVG、窗口、多Worker，见`batch-g6-grouping-sets.log`与`runs/pg-resident-lmvphj9g/`。

构建无警告、Python语法、218文件模块边界、文档新增链接与diff检查通过；无测试注册、超时、故障强度或数据规模缩减。公共协议/执行器未改，不重复其core或全仓回归。仍仅macOS单机多进程验证；目标继续推进外层相关及分组子查询、其他子查询需求域、窗口帧、SRF/UDF等原范围。


## F5：等值键固定的相关GROUP BY/HAVING

原样`SELECT a.id,(SELECT COUNT(*) FROM business.money b WHERE b.id=a.id GROUP BY b.id) ...`在`decorrelate_scalar`被groupClause门禁挡住，最终报unsupported predicate SubPlan contract；原始拒绝见`runs/sql-foundations/batch-f5-grouped-before.log`。固定PG17.4 `nodeSubplan.c::ExecScanSubPlan`区分标量子查询零行NULL与全局聚合产生一行：不能只删除门禁后给空分组套用全局COUNT=0。

本批在既有有界语义去关联中验证每个原分组键是严格相关等号固定的本地真实关系字段，按全部相关键形成右关系，保留HAVING。匹配外层键时至多一个分组；缺组标量直接返回有类型NULL，EXISTS用原恒TRUE存在字段，不用COUNT/MIN值判定存在。实际COUNT(label)=0、MIN(label)=NULL仍是一行，外层重复及严格NULL不匹配保持；无聚合、仅键/常量的GROUP BY同样可形成有界关系。现有全局COUNT/COUNT+1/COALESCE空输入默认值保持。

新形状仅接受纯RHS的Count/Min/Max及安全比较、布尔、CASE/COALESCE等，整数扩宽受控；DISTINCT排序引用是元数据，实际参数仍递归检查。分组键/关联本地键来自真实关系RTE，内置等号保留；计算或非关联固定分组、ROLLUP/CUBE、派生右源、SUM/可失败函数等仍0A000，不能以提前计算无关分组的错误扩大支持。普通owned计划验证保持，无公共wire、Worker、PG core或Join策略选择变更。

扩展既有correlated-subquery专项并注册`pg_correlated_subquery`，保留全部旧查询及原始TPC-DS Q32/Q92内容哈希。新增GROUP BY/HAVING的空/NULL/COUNT零值、MIN NULL与内外默认值区别、COUNT DISTINCT、组合关联键、组键子集、EXISTS/NOT、OR、外层重复、三组准备参数及输出OID检查。保存外层VALUES/右真实来源的共享图，停PG验证选中复用、Worker重启lineage重算和原预算，缺组输出必须持续NULL。初次COUNT DISTINCT安全检查未识别无表达式的SortGroupClause引用，已补元数据分类，未放宽任何可失败参数。


组合审计额外复现：外层派生键分组时，直接把组后相关值放进内部JOIN会报42703而非实现其分组后语义（`runs/sql-foundations/batch-f5-outer-group-probe.log`）。本批补显式求值域上下文：SELECT/HAVING的分组后值，只有外层物理字段为完整关联键且属于分组键时才可证明组内恒定；使用已有MIN/BOOL_OR保留该常量，ROLLUP省略任一关联键时以GROUPING守卫恢复真正空输入/缺组值。MIN不是挑选不同关联值的近似；不能证明恒定的派生键保持0A000。WHERE和Aggref参数中的相关值仍逐输入行计算，避免错置为分组后聚合。

同时补语义内部JOIN的namespace：内部LEFT保留原左FROM名字，隐藏新增右临时字段；用于拼接原逗号FROM的内部INNER保留两侧原名字，不套用普通SQL JOIN合并列的隐藏规则。加入独立Python分组域oracle覆盖外层普通分组/HAVING、WHERE、聚合参数、ROLLUP真实NULL与省略键、COUNT全局0/分组NULL、标量BOOL NULL与EXISTS false、双关联键和空总计；不以DuckDB相同重写实现作为此组后语义oracle。初步组后专项1/1（80.92秒）通过后，再加空输入和BOOL三值边界用于最终制品复验。

最终制品聚焦`pg_correlated_subquery/pg_exists_subquery/pg_adapter`3/3（130.61秒），见`runs/sql-foundations/batch-f5-final-focused.log`。相关专项42条结果查询，新增分组形状逐列OID检查、5条明确待办边界、三组准备参数、原始Q32/Q92哈希/结果保持；行级有键分组共享图三种停PG恢复通过，制品`runs/pg-resident-1css3z_p/correlated-subquery-acceptance.json`。组后MIN/BOOL_OR与GROUPING守卫用九个独立Python oracle形状验证；不把行级恢复图的证据外推成全部组后组合故障矩阵。现有EXISTS专项和core adapter同制品通过。

新CTest注册和六个模块/层级标签、生产resident debug隔离检查通过；构建无警告、Python语法、218文件模块边界、文档变更链接及diff检查通过。未改变已有测试时限、故障强度或数据规模。仅macOS单机多进程；最终全任务回归仍待整个目标制品收口，非一般Apply、派生相关键或可失败分组体的完成声明。


## F6：相关全局HAVING与空输入存在性

原decorrelator拒绝无显式GROUP BY的HAVING和全局聚合EXISTS。本批复用既有严格等值键关系和存在字段，但将全局HAVING转成右聚合的独立BOOLEAN投影，保留实际键行。实际输入存在时按该字段选取value/NULL；无输入时分别替换HAVING和值中的聚合（COUNT 0、MIN/MAX NULL），只有空输入HAVING为TRUE才输出标量值。不能先丢弃HAVING不通过的行，再误认它是空输入聚合。EXISTS用BooleanTest IS TRUE，NULL条件不会输出NULL布尔值；纯全局聚合无HAVING即使没有匹配输入也有一行。

固定PG17.4 `planner.c::is_degenerate_grouping/create_degenerate_grouping_paths`明确：没有Aggref及GROUP BY、仅变量自由HAVING的查询，按HAVING生成零或一行，不需要FROM实际行。因此SELECT常量加HAVING true/false也进入同一补偿规则。外层ROLLUP省略相关键时，复用F5值域守卫但使用真正空输入HAVING结果；严格NULL不匹配不等于全局EXISTS false。保留纯RHS安全检查及原函数身份，新增相关等号仍要求PG内置，未开放SUM/可失败体/额外HAVING外层变量，也没有公共wire、Worker、PG core或新规划器。

扩展独立Python oracle覆盖实际输入/无输入、HAVING >0/=0/NULL、无聚合常量HAVING、COALESCE默认值、COUNT(label)=0但COUNT(*)非零、全局聚合EXISTS、外层ROLLUP空键；新准备参数0/1/NULL检查缓存重绑定。保存恢复图改为HAVING COUNT(*)=0：实际匹配被拒绝为NULL，缺输入保留COUNT=0，自连接后停PG验证三种恢复，不能把两条路径混淆。

最终制品`pg_correlated_subquery/pg_exists_subquery/pg_adapter`3/3（153.16秒），日志`runs/sql-foundations/batch-f6-final-focused.log`；相关专项53条结果查询、5条明确待办、两组各三次准备参数、原始Q32/Q92哈希及结果、全局HAVING共享图三种停PG恢复，制品`runs/pg-resident-fehm3d5r/correlated-subquery-acceptance.json`。首轮全局聚合专项1/1（96.25秒）后增加degenerate HAVING、参数和恢复再验最终产品。最后仅扩大测试OID断言到全部独立oracle形状，并用当前oracle代码对同一制品记录的20组实际OID向量复验，见`batch-f6-oracle-oids.log`；产品和查询未变，不重复执行引擎。

构建无警告、Python语法、218文件模块边界、文档变更链接及diff检查通过。未修改既有时限/故障/数据规模，无全仓回归或物理多机证明，完整目标仍继续。

## F7：透传派生表及非递归CTE相关键

F5/F6以RTE_RELATION作为本地分组键和组后外层键的准入条件，因而`SELECT id FROM items`等单纯转发字段的派生表、非递归CTE仍被拒绝。本批沿PG Query词法所属建立只读scope，按RTE_SUBQUERY目标列及RTE_CTE的ctelevelsup/名称寻找裸Var来源，逐层保持type/typmod/collation。不会把`id/2`或缩窄CAST当作原字段；集合、LIMIT/OFFSET、LATERAL、security barrier等不跨越。证明服务于既有有界等值去关联，不生成另一套关系或物理计划。

纯RHS检查扩展到派生源、CTE引用及局部CTE定义，继续只接Count/Min/Max及既有安全表达式。按词法所属处理同名遮蔽，访问集合和栈深/节点数门限防止循环及无界重复；共享CTE继续由原QueryScope/共享根执行，不改MATERIALIZED策略、公共wire、Worker或PG core。只在相关能力证明处限制追踪深度，不对所有普通嵌套查询新增全局深度门禁。固定PG17.4 `nodeFuncs.c::query_tree_walker_impl`遍历cteList时先传CommonTableExpr节点，因此显式检查该定义并进入其Query；首轮真实SQL门禁复现后修正，未删除该用例。

新增透传多层别名、派生右源、局部CTE、同名遮蔽、默认/NOT MATERIALIZED/MATERIALIZED内外键、外层GROUP BY/ROLLUP及全局HAVING；组后结果与类型用独立Python行域oracle核对，NULL原组与ROLLUP汇总组分开。保留计算字段、未固定分组、多分组集、SUM/可失败体门禁，并新增LIMIT输入与含未消费MOD错误列的MATERIALIZED CTE拒绝检查。保存图使用一个共享base、组后相关HAVING/EXISTS与ROLLUP，再将结果共享自连接；停PG后核对同一保存图恢复。

最终聚焦`pg_correlated_subquery/pg_exists_subquery/pg_adapter`3/3（175.57秒），日志`runs/sql-foundations/batch-f7-final-focused.log`；64条结果查询、逐列类型/OID检查、7条明确待办拒绝、两组各三次准备参数及原始Q32/Q92哈希/结果保持。制品`runs/pg-resident-cnq7zc7h/correlated-subquery-acceptance.json`记录selected、restart-lineage和budget三种恢复：PG已停止、保存DAG不变，分别无修复、一次血缘修复和预算拒绝。共享base的实际NULL组与ROLLUP汇总组均按独立oracle精确比较。首轮定义节点准入修复后的专项1/1（122.24秒）仅为迭代，最终制品另含新增拒绝与新恢复图。

构建无警告、Python语法、218文件模块边界、文档变更本地链接与diff检查通过。未扩大测试时限、降低故障或数据规模；无公共wire/Worker变更，未重复无关core和全仓回归。仍仅macOS单机多进程证据；计算相关键、条件子图需求域、日期时间RANGE与SRF/UDF等总目标继续推进，F7并非完成声明。

## F8：计算输入字段的相关分组与定型后域证明

F7的物理字段血缘要求仍拒绝外层`FROM (SELECT id/2 AS v ...) GROUP BY v`：但去关联在这里依赖的是同一输入字段在组内固定，不是该字段由何物理列计算。本批按原Var身份核对相关键与分组项，保留既有MIN/BOOL_OR与ROLLUP缺键守卫；子查询/CTE先定型，分组目标和生成的连接条件随后都从同一QueryScope刷新type/typmod/collation，并由原normalize_numeric重绑比较。除法变为DOUBLE时不强制回PG初始INTEGER。CASE产生NULL、重复VALUES和UNION ALL的外层袋域仍由已有关系运算执行。

右侧分组同样按本地输入字段身份接受相关固定键；整个RHS仍走F5/F7安全检查，因而可接派生表或CTE的CASE/COALESCE计算列，不放行SUM/可失败算术、LIMIT/OFFSET或集合右源。删除已不适用的物理列透传追踪，保留CTE词法所属检查与共享根。相关等式仍限现有Var对Var形状，`b.id=a.id+1`等一般表达式参数不是本批已经实现的能力。

恒定证明还必须经过最终定型：PG可能把初始INTEGER字段上的恒等CAST与裸字段合并，而子查询除法转换后，`GROUP BY CAST(v AS INTEGER)`可能合并多个DOUBLE v。若相关谓词仍引用裸v，MIN/BOOL_OR不能从其中任选一个值。本批按Query指针保存此次转换所依赖的字段，在子查询转换和原GROUP BY域恢复后重新核对实际分组表达式；失配返回42803，校验位于生成聚合之外。关联谓词也显式CAST到同一分组域时应正常执行，新增正反边界，避免只以拒绝计算键解决问题。该证明记录仅在一次前端转换内存中存在，不进公共wire、共享缓存或Worker，也没有新规划器/执行器。

验证选择：运行相关子查询专项、CAST域专项、EXISTS专项及core pg_adapter。新增行为仅在前端有界语义转换与定型后校验，公共计划字节、Worker执行与依赖均未改；CAST专项直接覆盖本批依赖的G1/G5/G6域恢复，EXISTS验证布尔/空输入旧路径。没有因函数位于同一大文件而重复所有无关引擎测试；完整目标仍待后续实现及最终范围回归。

最终`pg_correlated_subquery/pg_exists_subquery/pg_cast_boundary/pg_adapter`4/4（289.97秒），日志`runs/sql-foundations/batch-f8-final-focused.log`。相关专项80条结果查询，全部新增形状逐列OID检查，7条待补形状保持0A000、3条实际分组域失配返回42803，两组各三次准备参数及原始Q32/Q92哈希/结果保持。制品`runs/pg-resident-78dfyorc/correlated-subquery-acceptance.json`；共享base→计算输入→ROLLUP相关全局HAVING/EXISTS→共享自连接的保存图，在PG停止后通过selected、restart-lineage和budget三种恢复，DAG字节不变，实际DOUBLE值与独立Python oracle比较。CAST专项包含其原有保存图恢复；未缩小已有断言、数据或故障强度。

迭代分别验证外层计算字段、两侧安全计算字段、定型后域证明，专项1/1分别130.82、150.75、153.07秒，最终集合覆盖相同产品并新增相同CAST域正例/一般表达式相关拒绝。构建无警告、Python语法、218文件模块边界、文档变更本地链接与diff检查通过。无公共wire/Worker改动、无全仓回归或物理多机证明。总目标仍开放：一般表达式/多层相关、条件需求域、日期时间RANGE、SRF/UDF及其余组合继续推进。

## C7：DATE/TIMESTAMP日历RANGE与LocalPlan v59

核对固定PG17.4 `date.c::in_range_date_interval`及`timestamp.c::in_range_timestamp_interval/timestamp_pl_interval`：DATE提升到无时区TIMESTAMP，间隔按月（夹取月底）、日、微秒顺序执行，符号按30天月比较，正负无穷有独立规则。现有公共19类型仍没有INTERVAL行/Parquet无损契约，因此本批将月/日/微秒及无穷状态放入LocalRangeFrame自有子结构，不把间隔序列化成显示字符串或DOUBLE，也不借PG Executor执行生产窗口。v59独立追加两端calendar_offset段，v1–v58布局不变；校验、master片段版本、AQE四分量比较和保存图重放均贯通，外壳BoundPlan/Task/ExecutionPlan未改。

原生绑定不能直接等同PG。DuckDB1.4.3 `window_boundaries_state.cpp::FindTypedRangeBound`假定PRECEDING/FOLLOWING边界仍在当前键相应一侧；`1 month -30 days`整体非负但月底可能跨侧。Worker用受保护的原生方向组合并选择实际方向的结果，未选变体不会触发无效范围错误；相等边界保持完整peers，EXCLUDE仍由原生窗口执行。首次Timestamp混合间隔oracle对照另复现Jan31零点帧COUNT为0而PG为1：PG `nodeWindowAgg.c::update_frameheadpos/update_frametailpos`的辅助指针只向前，ExecWindowAgg每行强制更新，因此连续微秒排序行的原始边界回退不能当作逐行独立pairwise判定。原生前缀MAX/MIN保留该可观察规则，没有改测试期望以迎合DuckDB。

扩展空帧后再复现DuckDB常量COUNT快速路径把交叉端点差直接返回为负数。本日历路径将空帧负COUNT规范为0，MIN/MAX/SUM和取值空帧仍为NULL。LAST_VALUE可失败参数原映射只容一个ColumnBinding，不足以表达方向选择；现以原生表达式的有类型拷贝保留真实所选行，LAG/LEAD既有单绑定行为不变。可失败value仍只在所选行求值，NTH索引NULL、空/全NULL关系与帧忽略函数组合均与独立PG核对。

INTERVAL外部参数仅在WindowClause偏移位置准入，原始参数类型仍由PG管理；缓存验证用无值形状，Portal再按当前Datum三分量绑定。业务结果列INTERVAL仍拒绝。日历边界可失败，有限LIMIT尚未具有按需求值域证明；排序属性重建不代表真实完整消费，因此该未证明形状仍明确0A000，条件EXISTS也识别日历子图为可失败，不以提前报错扩大支持面。TIME/TIMESTAMPTZ、复杂偏移表达式、有限消费者及既有时间范围差异继续在总目标内补齐，本批不是全部RANGE/SQL完成声明。

验证环境先被resident PG本地写入门禁拒绝，属于oracle fixture故障，未计作窗口能力失败；改用同一固定安装的独立initdb实例，shared_preload_libraries为空。生产VALUES/业务表继续由cspark接管，oracle使用PG17.4原生窗口；保存图恢复前明确停止业务与oracle两个PG。其后修复的混合帧游标、偏移参数准入、交叉空帧COUNT均有真实失败日志，保留原形状。日期字面量沿main有限ISO准入，Timestamp包含微秒和正负无穷；不宣称新增公共INTERVAL存储或两引擎全部有限日期时间范围等价。

最终聚焦`worker_local_plan/pg_calendar_range/pg_floating_range/pg_range_offsets/pg_window_values/dataset/pg_adapter/local_plan`8/8（172.23秒），日志`runs/sql-foundations/batch-c7-final-focused.log`。新专项94条结果查询，其中88个多函数形状逐列OID核对，覆盖两类型、升降序、NULL两端、月底/闰日/微秒/混合分量、无穷间隔、空帧、EXCLUDE及MIN/MAX/取值/排名/LAG/LEAD组合；四组INTERVAL准备参数、NULL/负偏移错误、普通INTERVAL业务结果与有限LIMIT门禁保持。制品`runs/pg-resident-7n2iljd5/calendar-range-acceptance.json`记录独立oracle已停止，selected/restart-lineage/budget三种恢复全部业务PG停止、保存DAG不变；一次血缘修复和预算拒绝分别按原故障强度验证。6000行TIMESTAMP peers/NULL/无穷/EXCLUDE TIES跨chunk通过；旧数值帧和取值专项与同一制品通过。

新增测试入口及六个模块/层级标签、production resident debug隔离、Python语法、218文件模块边界、文档变更本地链接和diff检查通过；最终构建无警告，未降低测试数据/故障强度、未扩大既有时限。没有全仓回归或物理多机证明，完整目标仍开放。补充固定DuckDB原生探针发现普通ROWS/RANGE的`1 PRECEDING AND 30 PRECEDING` COUNT也可返回负数，此处仅记录依赖复现；当前cspark旧数值路径还须独立确认并作为下一兼容修复边界，不能将原生探针当作已验证修复。

## C8：交叉空帧、COUNT与EXCLUDE TIES

C7记录的依赖问题已在实际业务路径复现：`SELECT id,COUNT(*) OVER(ORDER BY id RANGE BETWEEN 1 PRECEDING AND 30 PRECEDING) FROM business.items ORDER BY id`在id=2返回-1，期望0；基线`3ce98d2`日志`runs/sql-foundations/batch-c8-empty-count-before.log`保留该失败。仅将负COUNT规范为0仍不完整：ROW帧与EXCLUDE TIES在NULLS LAST下可返回正COUNT 17，FIRST/LAST/NTH也误取帧外值，见`batch-c8-empty-count-focused.log`。固定DuckDB1.4.3 `window_aggregator.hpp::EvaluateSubFrames`在交叉frame_begin/frame_end时，TIES中间部分的min/max可形成反转后的正区间；不是SQL允许从空帧重新纳入当前行。

本批用既有原生窗口、同一排序/分区/边界、不带EXCLUDE的任务私有COUNT证明基础帧为空（零/负端点差）。公开COUNT各形态为空时返回0，其他聚合及FIRST/LAST/NTH返回typed NULL；取值的原字段和存在标记同样受该证明保护，因此空帧不会求值MOD(id,0)等未选value。NTH当前行索引校验保持，排名/LAG/LEAD/NTILE不应用此掩码。RANGE NULL键的peer基数可能为正，即使有限键的对应偏移交叉也不能全部置零；EXCLUDE CURRENT/GROUP/TIES在原真实域上处理。没有改PG规划、公共算子/Schema/wire或master调度，不提高LocalPlan最低版本；计数及结果选择在Worker公开投影剔除。

新增96个独立选行oracle组合：ROWS/GROUPS/RANGE、升降序、NULL两端、两种同向交叉偏移和四种EXCLUDE，验证COUNT(*)/COUNT(nullable)/COUNT(1)/COUNT(NULL)、SUM和帧取值；另有三种帧的MOD错误value与排名/LAG/LEAD/NTILE组合。6000行三种帧验证COUNT及NULL peers/EXCLUDE TIES跨chunk；首次core fixture因key未加引号报SQL解析错误，属于测试环境写法，修复后原断言与数据均保留。非空共享RANGE恢复图继续保留，另加空帧COUNT/LAST_VALUE自连接图，在业务PG停止后进行同样selected/restart-lineage/budget恢复。

最终聚焦`worker_local_plan/pg_calendar_range/pg_floating_range/pg_range_offsets/pg_window_values/pg_window_frames`6/6（255.73秒），日志`runs/sql-foundations/batch-c8-final-focused.log`。`pg_range_offsets`133条结果查询，包含96个新选行组合、错误value短路、忽略帧函数与旧精确边界/参数；制品`runs/pg-resident-qlb3tfz7/range-offsets-acceptance.json`同时记录非空和空帧共享图各三种停PG恢复（DAG不变、一次血缘修复及预算拒绝），没有用空帧图替换非空覆盖。Worker三种帧各6000行精确比较通过；日历94条、浮点、原有取值与GROUPS/EXCLUDE专项对最终相同制品通过。

Python语法、218文件模块边界、文档变更本地链接及diff检查通过，最终构建无警告。未改协议/类型/依赖/测试注册，未扩大时限或降低数据/故障强度；只选受影响的原生窗口core与resident，不重跑未改的codec/master core或全仓回归。仍仅macOS单机多进程证据；本批结果域保护不能外推为可失败聚合参数的完整按需执行证明，其他需求域及TIME/TIMESTAMPTZ、SRF/UDF等原目标继续。

## C9：TIME的INTERVAL RANGE偏移与LocalPlan v60

固定PG17.4 date.c::in_range_time_interval明确不同于普通TIME±INTERVAL：月份/天数被忽略，只检查offset->time是否为负（同时覆盖负无穷），边界不按一天回绕；正向int64溢出时按比较方向返回。不能复用DATE/TIMESTAMP的整体interval符号或历法加减。本批将TIME键转任务私有精确HUGEINT微秒，并以同一宽域计算base±微秒；正无穷使用PG的INT64_MAX time分量，因此无需触发无意义的窄加法错误，也保留0/24:00区分。输入TIME仍沿既有0–24:00和微秒规则，公开类型未变，普通TIME/INTERVAL运算未因此开放。

v60复用v59四分量子结构及字节布局；前端在TIME排序键下提升版本，公共校验拒绝旧版本TIME偏移，master新造片段及保存恢复保持60。Worker通用时间帧绑定按类型选择TIMESTAMP或私有HUGEINT，原生前缀游标、方向选择、排除前空域及惰性取值复用；没有PG业务执行、SQL重生成、替代规划/调度或新公共HUGEINT类型。原始月/日即使被TIME忽略仍保留于持久计划和AQE严格身份，未修改其值以迎合后端。

原有calendar-range入口和oracle断言保留，新增time-range入口用同一未加载cspark的独立PG17.4作比较；恢复前停止两套PG。TIME专项70条结果，其中60个多函数形状逐列OID1083核对，覆盖1微秒、24:00、负月/日但非负微秒、同向空帧、25小时不回绕、INT64_MAX微秒、无穷及分区/升降序/NULL/EXCLUDE；另外验证按需MOD错误参数、NTH NULL索引、空/全NULL负微秒与LAG/LEAD组合。六个有效INTERVAL参数含INT32_MIN月份，NULL/负微秒/正月负微秒/负无穷各有错误边界，后两者原生PG为22013、cspark沿既有远端XX000。普通INTERVAL业务结果及未证明有限消费者门禁继续保持，不能以纯TIME边界不溢出外推所有窗口表达式的需求域已经闭环。

最终`worker_local_plan/pg_time_range/pg_calendar_range/pg_floating_range/pg_range_offsets/dataset/pg_adapter/local_plan`8/8（192.19秒），日志`runs/sql-foundations/batch-c9-final-focused.log`。制品`runs/pg-resident-rakj8txt/time-range-acceptance.json`记录oracle已停止，selected/restart-lineage/budget均业务PG停止、DAG不变，一次血缘修复及预算拒绝沿原强度验证；TIME偏移保存为v60，未降级成v59。两组6000行分别检查负月/日零微秒的peer/EXCLUDE TIES，以及最大微秒跨午夜覆盖全部非NULL TIME域；计数与LAST_VALUE精确比较通过。首轮新TIME/core专项2/2（41.31秒）后扩展分区/负微秒错误及6000行，对最终产品再运行上述集合。

最终构建无警告；新入口标签与resident debug隔离、Python语法、218文件模块边界、文档变更链接和diff检查通过。无依赖版本变化、未缩小数据或故障强度、未扩大时限；复用了未变的帧值/排除逻辑C8证据，未重复全仓回归。仍仅macOS单机多进程；TIMESTAMPTZ、复杂偏移/需求域及子查询/SRF/UDF等总目标继续。

## C10：窗口聚合参数按帧内选中行求值

基线`653d267`真实复现：`SUM(MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING)`、CURRENT ROW EXCLUDE CURRENT ROW及GROUPS CURRENT ROW EXCLUDE GROUP在原生PG17.4返回23行NULL，而C++提前报除零。原始对照保存在`runs/pg-resident-v6un_ona/aggregate-demand-audit.json`。PG固定源码`nodeWindowAgg.c::eval_windowaggregates`先检查`row_is_in_frame`，再调用`advance_windowaggregate`求参数；直接把可失败表达式作为原生窗口聚合输入会提前计算整份输入，排除后结果掩码不能修正这一点。

Worker按参数引用字段构造任务私有LIST(STRUCT)窗口，复用既有分区、顺序、帧、方向选择、EXCLUDE和排除前空域。公开投影只对选中帧行分批执行原生参数，再调用原来绑定的聚合函数initialize/update/finalize/destructor；原生表达式及聚合实现权威未替换，可变宽结果先复制再释放状态。COUNT空域0，其他聚合为同类型NULL；原本被选中行的错误保持。多参数窗口COUNT/REGR_COUNT在可失败路径先求完原生tuple所有参数，再判断NULL，避免`OR IS NULL`短路吞掉后续参数错误。普通非窗口多参数聚合不由本批改写；其余需求域仍需继续审计。

既有NTILE的任务私有前缀投影限制扩展到该回调：完整窗口输入之后才限制输出求值，匹配窗口顺序的无分区简单LIMIT/OFFSET可以跳过未请求输出的错误。不同排序仍需要全部结果；经过Filter或分区的有限消费者明确0A000，日历RANGE的既有有限消费者门禁不放松。完整分区窗口、JOIN、分组/HAVING和共享CTE组合分别验证。未引入业务SQL重生成、PG业务执行、另一套规划/调度、公共嵌套类型或新计划版本；保存的原自有表达式在恢复时重新绑定。

新增`pg_aggregate_demand`使用未加载cspark的独立PG17.4作oracle，业务请求仍由resident接管交给C++。覆盖ROWS/GROUPS/RANGE及四种EXCLUDE、交叉空帧、升降序、NULL与空输入、未访问首/尾错误、字符串及四种日期时间类型、精确小数、统计/多参数聚合、参数、完整分区和关系组合、简单LIMIT与明确门禁。错误检查区分PG的22012/22011与既有远端XX000，不宣称新增SQLSTATE映射。恢复前停止业务和oracle两个PG，selected/restart-lineage/budget沿原强度保持DAG不变、一次血缘修复与预算拒绝。

Worker在ROWS/GROUPS/RANGE各6000行验证选中帧与交叉空帧、COUNT/SUM及可变宽MIN/MAX结果生命周期；另以完整6000行分区只取一个输出，实际参数分成三个原生向量，核对LIMIT没有截短输入。此实现保留原始帧列表并按帧创建聚合状态，内存和工作量随帧域增长；未做性能优化、容量或新spill承诺，仍仅macOS同机多进程证据。

最终`worker_local_plan/pg_aggregate_demand/pg_ntile/pg_window_frames/pg_window_values/pg_range_offsets/pg_floating_range/pg_calendar_range/pg_time_range/pg_adapter`10/10（377.41秒），日志`runs/sql-foundations/batch-c10-final-focused.log`。相同产品代码追加非空统计/小数与外层CASE错误需求边界后，单跑`pg_aggregate_demand`通过（47.15秒），日志`runs/sql-foundations/batch-c10-final-additional.log`；最终证据`docs/work-items/sql-foundations.md`为68条结果查询、8条选中行/外层CASE错误和2种明确门禁，三种停PG恢复均通过。未因新增测试重跑已覆盖的全部集合或全仓回归。

最终构建无警告；Python语法、218文件模块边界、变更文档链接和diff检查通过。最初新增oracle用例漏写日期别名AS、核心用例误用CASE构造，以及逐行比较未指定顺序的peer取值，分别修正测试构造后再验证；没有降低行数、错误/故障强度或延长时限。聚合状态自身错误、Filter/分区有限消费者、条件子查询及其余原目标继续补齐，未将本批视为总目标完成。

## C11：区分PG REGR_COUNT参数求值与普通COUNT契约（v61）

基线`f55e031`审计`runs/pg-resident-cds_rl73/regr-count-demand-audit.json`确认：普通REGR_COUNT(NULL,MOD(id,0))及反向参数在PG17.4均22012，C++却返回0；加HAVING COUNT(*)=0时C++还会无错误地交付空结果。标准设计已明确普通多参数COUNT partial/merge的NULL短路，不能直接改变它来修REGR_COUNT。C10对全部可失败窗口多参数COUNT采用eager tuple还影响了原普通COUNT窗口短路，本批一并恢复；不把两个SQL入口混同为一种规则。

固定PG17.4 `execExpr.c::ExecBuildAggTrans`先生成参数表达式，再做严格transfn输入NULL检查；窗口`nodeWindowAgg.c`在真实帧成员之后执行同样的参数顺序。新增私有Scalar `__cspark_regr_pair`，精确两个DOUBLE输入，保守nullable BIGINT返回；先完整计算输入，再以两值是否NULL返回1或NULL。adapter在已有Count向量前加入该守卫，并将原两值以COALESCE(value,0::DOUBLE)保留于后续项。只加入guard而原值仍可为常量NULL时，原生NULL-OR归约会丢掉整个guard，首轮真实失败证明这一点；非NULL填充避免该归约。填充仅影响已被guard排除的pair，所有被计数的非NULL pair仍保留原值，三元组与原二元组的DISTINCT等价关系相同。

前端保留原PG DOUBLE与函数EXECUTE身份；FILTER原有保护不变。C++ master复用普通Count partial/merge及DISTINCT完整域，凡携带守卫的片段按ScalarContract递归提升v61；Worker绑定SPECIAL_HANDLING原生函数，窗口沿C10先选帧再求参数。没有PG业务执行、SQL重生成、另一套规划/调度或公共嵌套类型。原普通COUNT的partial和窗口短路保持；既有COUNT DISTINCT完整域会验收全部参数，本批没有重新定义该扩展的阶段契约。旧Count wire已不含原REGR身份，不能可靠推断；v1–60仍按旧Count含义读取，需要本修正的原REGR查询应经PG重新编译为v61。新版本复用既有Scalar/帧字节布局，旧接收端拒绝未知v61，v60不得携带新守卫；BoundPlan/Task/ExecutionPlan/Portal版本未变。

独立PG oracle另暴露预排序DISTINCT在FILTER前投影参数：`runs/regr-oracle-xw9u9m8s/oracle-comparison.json`保存同一SQL的两种计划，enable_presorted_aggregate=on时Seq Scan/Sort先算MOD而报22012，off时Aggregate按FILTER保护返回0。新专项仅在独立oracle关闭该优化，业务PG配置不动；记录该控制条件，不以PG物理预投影冻结C++的既有FILTER契约，也不改SQL或来源类型来制造结果。

`pg_regr_demand`覆盖16条结果查询、两种参数顺序的8条普通/DISTINCT/分组HAVING错误、两次参数错误、原COUNT三个短路请求及DISTINCT完整域错误；核对两份真实partial/merge计划和新wire守卫。共享CTE保存为v61，停止业务及oracle两个PG后执行selected/restart-lineage/budget恢复，保持DAG不变、一次血缘修复与预算拒绝。Worker6000行独立核对成对NULL/重复/去重域、两种完整聚合错误零交付、REGR空帧及普通COUNT全局/窗口短路；协议核对v61往返、旧版本和错误参数/NULL性拒绝。

最终`worker_local_plan/pg_regr_demand/pg_aggregate_demand/dataset/pg_adapter/task_protocol/local_plan`7/7（85.05秒），日志`runs/sql-foundations/batch-c11-final-focused.log`；最终守卫证据`runs/pg-resident-mb5_ycfd/regr-demand-acceptance.json`。相同产品代码的既有`regr-count`20条组合/关联空组/ACL以及`count-partial/multi-count/window-multi-count`均通过，日志分别为`runs/sql-foundations/batch-c11-existing-regr-count.log`、`batch-c11-existing-count-partial.log`、`batch-c11-existing-multi-count.log`、`batch-c11-existing-window-multi-count.log`；未重复未改窗口帧全套或全仓回归。C10聚合专项最终68条结果与8条错误继续通过，新v61保存恢复三种模式保持原故障强度。

构建无警告，Python语法、218文件模块边界、变更文档本地链接及diff检查通过。首轮guard被NULL归约消除及PG presorted oracle的FILTER提前计算均有真实失败/计划证据，修复后再验证；没有改写错误SQL、降低规模或扩大时限。普通COUNT不同物理路径的需求域仍沿现有契约继续审计，TIMESTAMPTZ、复杂帧偏移、一般有限消费者/子查询及SRF/UDF等原目标未完成；本批仅macOS同机多进程，未推送。

最终仅对错误原因验收追加`pg_regr_demand`（29.39秒，`runs/sql-foundations/batch-c11-error-reason-check.log`）：8条普通/去重/HAVING及2条参数错误均进一步核对包含division by zero，避免其他XX000误通过；同一产品代码未重建或重复完整集合。最终证据包含两次参数请求的错误文本、oracle控制值及三种恢复状态。

<a id="calendar-expression-demand-audit"></a>
## C12实验：复杂INTERVAL偏移的初始化需求域（原型撤回）

在`d292d57`上尝试于Portal绑定时把无行引用的INTERVAL加减/取负/倍率/除数归一为现有四分量；原型及测试保存在`runs/sql-foundations/calendar-expression-prototype.patch`，没有合入生产源码。独立PG17.4通用计划对照保存在`runs/pg-resident-z3mnv5o_/calendar-expression-demand-audit.json`，驱动`runs/sql-foundations/calendar-demand-audit.py`显式设置oracle的plan_cache_mode=force_generic_plan，对齐业务初始planner不绑定运行参数的既有规则。

同一参数表达式`$1/$2`绑定INTERVAL '1 day'/0：COUNT窗口和LAG均在PG/C++报22012，RANK丢弃未使用帧后两者正常；但COUNT窗口后LIMIT 0在PG返回空结果，Portal提前求值原型却报22012。固定`nodeWindowAgg.c::ExecWindowAgg`在首次实际调用时初始化偏移；Portal编译并非这一需求域。默认PG custom-plan还会提前折叠参数，因此不能把其规划错误当作通用参数执行域的oracle。

据此撤回整个提前归一实现，当前复杂偏移仍按原门禁拒绝；未通过放宽错误、改SQL/来源或静默降级开放。后续需要能保留窗口初始化需求域的自有延迟表示及消费证据，不能只在Portal调用PG内置函数。该事项继续实施，尚不构成必须由用户决定架构的阻塞；本批转向独立的聚合输入域问题。实验不计作SQL支持或验收通过。

## G7：防止PG预排序投影扩大聚合参数求值域

基线`d292d57`记录过普通COUNT的partial/窗口NULL保护与DISTINCT提前除零差异；固定PG17.4 `planner.c::adjust_group_pathkeys_for_groupagg`和C11的`runs/regr-oracle-xw9u9m8s/oracle-comparison.json`进一步定位到预排序聚合把DISTINCT参数放入Scan/Sort投影。该PG物理投影经Plan slot交接后会在C++逻辑NULL/FILTER守卫之前求值，不能把这种错误当成普通COUNT DISTINCT应有的完整域语义。

业务初始planner调用内临时关闭enable_presorted_aggregate，PG_FINALLY在成功、规划异常和原本on/off两种配置下均恢复布尔值；本地非业务PG规划不经过此调整，会话配置不被写回。解析绑定、函数权限、初始规划及INSERT的SELECT递归链仍由PG承担，C++ master/Worker继续决定自己的聚合分布、DISTINCT和参数求值。没有新wire/类型/依赖、SQL重生成或另一套规划。公开图不再保存该无权威的PG提前投影，SQL显式ORDER BY→LIMIT/OFFSET和用户MATERIALIZED投影的验收仍保留。旧含提前投影的保存图不被猜测重解释，受影响的原SQL应重新编译。

`pg_count_domains`用独立选中行pair计数核对NULL常量、动态NULL、NUMERIC类型、重复UNION、普通/去重混合COUNT与COUNT(*)/其他DISTINCT完整域、分组及ROLLUP、外连接NULL扩宽、HAVING、子查询显式Sort/Limit/Offset/零Limit和共享CTE；选中参数及用户MATERIALIZED投影中的除零仍错误零交付。另检查参数NULL/非NULL切换，以及会话GUC在成功和PG规划期22011后的恢复。共享图在停止两个PG后沿selected/restart-lineage/budget三种模式恢复，故障强度与DAG身份不降低。C11 REGR_COUNT守卫专项仍须通过，证明没有依赖PG预投影来维持其严格参数错误。

最终`pg_count_domains/pg_regr_demand/pg_aggregate_demand/pg_cast_boundary/pg_window_frames/pg_adapter`6/6（246.64秒），日志`runs/sql-foundations/batch-g7-final-focused.log`；39条新结果查询、4条选中/用户物化错误及会话恢复/三种停PG恢复证据为`runs/pg-resident-a3507miq/count-domains-acceptance.json`。同一产品代码追加原有aggregate-distinct、aggregate-filter、statistical-aggregates、covariance、correlation、regression-means、regr-count、multi-count、count-partial、window-multi-count十个专项，全部通过，实际逐项耗时和日志见`runs/sql-foundations/batch-g7-existing-summary.json`；未重复全仓或未改的核心协议/Worker全套。

构建无警告，Python语法、218文件模块边界、变更文档链接及diff检查通过。没有缩减数据/错误/恢复强度或扩大时限；仍仅macOS同机多进程，不作性能/Linux/物理集群声明。最终核对main已从本任务基线2197639推进到55517b0，新增框架与时序观测19提交，merge-base仍为2197639；本次验证制品是d292d57加G7修复，未冒称已包含新main。后续单独同步主线并检查新增SQL字段与其私有请求复制/恢复链路的兼容，原目标继续。


## M1：同步main 55517b0与私有请求/类型批量推导兼容

本分支父制品`ce9a757`，main侧`55517b0`，共同基线`2197639`。同步main新增19提交的框架/时序改动，不把main v45现状覆盖本分支v61能力，也不在本任务新增性能优化。源码冲突限PG转换与LAG证据标签：保留原始CAST/分组域恢复、相关键定型复核、VALUES及按需参数语义；同时接入main的批量结果类型推导、源解码复用与phase记录。LAG标签保留本分支实际错误行为，而非恢复早期门禁说明。

main私有请求所有权由encode_remote_task→decode_remote_task生成独立对象，并在不可变发布成功后形成SavedAttemptRequest；未发现按旧字段手写复制导致新SQL字段遗漏。新增coordinator_checkpoint回归将v61守卫、RANGE偏移、LAG/NTH索引和NTILE桶数放入同一请求，发布后从调用者别名修改字段ID与三个参数，再用私有证明选择结果并重读持久请求；完整编码必须与变更前一致。不是仅用类名或浅拷贝宣称隔离成立。

冲突聚焦`pg_values_subqueries/pg_cast_boundary/coordinator_checkpoint/pg_adapter`4/4（69.48秒），日志`runs/sql-foundations/main-sync-focused.log`。主构建通过；元信息C++23构建声明的源/共享基础与当前main无差异，确认没有活动metadata进程后增量重建既有独立构建，避免复用过期immutable_file实现。链接器仍报告既有LLVM libc++/libunwind最低macOS 13.6高于目标13.0的警告，运行证据只面向当前主机，不声称13.0兼容。

完整验证预检发现本工作区缺少固定扩展目录入口，已以工作区私有.deps/duckdb_extensions链接现有固定依赖，未复制/删除依赖或运行目录；HTTPFS/Avro/Iceberg加载与Python集成依赖检查通过。重新配置后91项注册，包含原可用但缺入口时未注册的hdfs_bridge；Hudi依赖未配置，不能把未注册能力记为验证通过。219文件模块边界和Python语法通过。按docs/testing.md对源码冲突及跨功能整合的要求，本制品计划一次无过滤主CTest及独立metadata 2项；不将合并前各切片绿灯直接当整合制品全量结果。

M1完整主CTest一次实际89/91（1188.51秒），日志`runs/sql-foundations/main-sync-full.log`。两项为既有测试仍期待RANGE窗口被拒：pg_resident的RANK+SUM、pg_lag_lead的LAG+SUM；实际已返回正确结果。只修改测试为精确多重集结果检查，同时审计相同入口的NTILE、手动rows-frame/mixed-window与常量UNION旧门禁；保留不支持的窗口FILTER、超精度共同类型等拒绝。常量UNION用原SQL核对1001行及重复1，未降低数据规模或错误要求。生产cspark、PG模块及metadata的SHA256与完整轮前冻结清单一致（`main-sync-artifacts.json`）。独立metadata 2/2（1.22秒），日志`main-sync-metadata-tests.log`。

复验实际记录：`main-sync-repaired-tests.log`中pg_lag_lead通过（34.73秒），但并行手动验证时pg_resident遇08006、手动rows-frame在已通过专项后续Q63遇08006（`main-sync-rows-frame.log`）。随后串行resident在127.29秒完成JOIN USING等49条对照及既有窗口/聚合/集合测试后，暴露常量UNION旧门禁（`main-sync-resident-serial.log`）；修正后再串行运行在91.85秒出现Worker连接errno60、lost及容量等待期限（`main-sync-resident-final.log`，制品`runs/pg-resident-2arx_7qy`）。因此连接失败并非仅并行可复现，不能一概归为环境故障或SQL错误；原因尚未定位。main前序集成也记录过同类RPC/容量失败，但这不是当前根因证明。不增加超时、不屏蔽异常、不反复重跑完整集合来获得绿灯；综合resident后半生命周期仍未取得此整合制品最终证据，单独保留风险继续其余SQL切片。

相同冻结制品下，手动rows-frame与mixed-window改为顺序运行均完整通过，日志`main-sync-rows-frame-serial.log`、`main-sync-mixed-window-serial.log`；包含其既有后续排名/whole/cumulative/statistical与原始Q12/Q51/Q63/Q49组合，没有只截取专项PASS行。修改后的常量UNION新增1001行断言尚未被最后一次综合resident执行到，已有v52常量关系专项在完整轮通过，但不能据此外推该新增断言已跑过。无未解冲突，Python语法、diff与新增/改动文档链接检查通过；README原有指向忽略runs的历史证据在本worktree缺失，未重写其历史路径。main复核仍55517b0。M1为带明确未决RPC风险的整合提交，非全仓绿灯/总目标完成；其余SQL范围继续。

<a id="window-filter-c13"></a>
## C13：窗口聚合FILTER与按帧参数保护

基线5506107的owned_expr(WindowFunc)无条件拒绝aggfilter；不是Worker缺少CASE或聚合核。固定PG17.4 nodeWindowAgg.c::advance_windowaggregate先求谓词，false/NULL时跳过参数。先审计恒NULL参数是否会被优化掉谓词：`runs/pg-resident-zi0ax6l9/window-filter-lowering-audit.json`以真实C++ CASE窗口对独立PG FILTER检查当前帧、交叉空帧及FOLLOWING三形状，已有C10回调保持除零错误与空帧不执行，假设风险未复现。未为此新增过滤协议或原生函数。

adapter把每个参数变成typed CASE，COUNT(*)用受保护INTEGER 1，仍在原分区/帧内聚合；不变成WHERE，不移除peer。REGR_COUNT对保护后的参数保留v61双参守卫，普通多参数COUNT原NULL短路保持；不同谓词进入表达式身份。对参数因C++共同类型规则变化的单参数窗口，即使带FILTER也重新解析聚合重载，避免原PG返回类型冻结后续。原始函数权限捕获、已有白名单和有限消费者门禁保留，无新wire、依赖或Worker实现。窗口FILTER是明确的PG兼容扩展，不宣称固定Spark原生支持该准入。

沿用户最新要求，本批只做构建、静态检查及一个现有必要聚焦入口，不运行全仓/性能测试。`pg_aggregate_demand`1/1（31.58秒），日志`runs/sql-foundations/batch-c13-focused.log`；`runs/pg-resident-gywk3x81/aggregate-demand-acceptance.json`实际92条结果（21条FILTER组合及3次预编译绑定）、原8条错误与新5条FILTER错误。ROWS/GROUPS/RANGE各四种EXCLUDE，NULL/空/重复、COUNT/SUM/AVG/MIN/MAX/布尔/成对统计、排名/FIRST_VALUE、NUMERIC精度和聚合后类型、零/前缀LIMIT、普通多参数COUNT保护均检查；恒NULL参数的可失败谓词与已选参数仍除零、零交付。原M1新增常量UNION断言在本入口实际检查1001行及重复1，补齐该断言证据，不因此声称完整resident通过。

共享MATERIALIZED图同时携带filtered SUM/COUNT(*)/v61 REGR_COUNT，停止两套PG后selected/restart-lineage/budget三种恢复均通过，图不变、血缘修复与预算拒绝强度保持。主构建通过，仅adapter C编译及模块重链接；复用未改Worker/协议的既有跨chunk与版本证据，没有重跑其全套。当前仍macOS同机多进程；M1综合resident的RPC连接/容量期限原因未结，不以本专项绿灯覆盖。其余复杂偏移、TIMESTAMPTZ、有限消费者、子查询及扩展能力继续推进。

<a id="instant-range-c14"></a>
## C14：TIMESTAMPTZ纯微秒RANGE及时间点身份（v62）

基线600b0d0中calendar RANGE排序键只准入DATE/TIMESTAMP/TIME。固定PG17.4 timestamp.c::timestamptz_pl_interval_internal在month/day非零时才转换会话本地日历，time分量直接作有检查的时间点加法；in_range_timestamptz_interval另处理无穷相消和负偏移。故可以独立闭环月/日均0的字面量/外部INTERVAL参数，不必借Worker时区，也不新增另一个规划器。

v62沿原v59–61布局加入精确准入/校验；即使month=1/day=-30也拒绝，不能把符号比较的30天折算当作日历等价。GraphAdapter及master重建片段保持62，旧版本/未知版本继续拒绝，旧wire含义不变。Worker仅将TIMESTAMPTZ时间点微秒映射为私有TIMESTAMP键，复用边界/游标、空域和帧函数；避免Tz→Timestamp CAST使用Worker时区而合并回拨时刻。公开Tz列与Portal输出格式不改变，外层协议/类型数量不变。月/日仍报明确会话timezone语义缺口，复杂偏移、有限消费者不放宽。

按最新少量聚焦要求：构建通过且无新增警告；协议与Worker core 2/2（9.55秒），日志`runs/sql-foundations/batch-c14-core.log`。手动运行新注册pg_instant_range的同一命令成功（`batch-c14-resident.log`），22条独立PG结果、2种参数错误、3种月/日和有限消费者共4个门禁；证据`runs/pg-resident-9e30d_p0/instant-range-acceptance.json`。UTC/纽约/上海三会话、ASC/DESC、NULL/重复/±无穷、EXCLUDE CURRENT/TIES、排名/FIRST/LAST/NTH和filtered SUM均对照；纽约DST下1day与24hours有两行计数分别2/3、3/4，保留具体反例而非静默按秒处理。6000行Worker用epoch微秒差独立计数，覆盖两个明确offset的回拨时刻、NULL/无穷和EXCLUDE TIES跨chunk；协议拒绝v61、月、日及混合抵消元数据。

共享VALUES MATERIALIZED图含filtered COUNT与新RANGE，停止业务及oracle两PG后selected/restart-lineage/budget三种恢复均通过，source-less图保持、一次血缘修复/预算拒绝不变；实测保存图含62，证明master新片段未降级。新增pg_instant_range按同命令注册并具备全部模块/层级标签，现92项；重新配置构建无工作，不重复已验证专项或完整集合。最终完整验收留收尾，M1综合resident RPC/容量期限未决风险仍保留；此批非全部TIMESTAMPTZ日历/时间函数或总目标完成。

<a id="integer-series-h2"></a>
## H2：整数generate_series、ordinality与零行需求（v63）

基线43a2ba3，main复核仍55517b0。H1的兼容实施项本批接入：PG17.4固定INTEGER/BIGINT generate_series二/三参数签名、原函数ACL和FunctionScan；C++自有IntegerSeries零输入关系；Worker复用DuckDB1.4.3 range.cpp table-in/table-out与原生ROW_NUMBER。不是PG返回结果、编译期VALUES展开或另一套规划/执行。原生绑定探针`runs/sql-foundations/series-native-probe.cpp`/`.log`证明正反生成、零步长实际错误、LIMIT0不执行、NULL保护和INT64_MAX包含端点；最初缺本地dylib rpath属于探针环境，修复后运行，不记产品失败。

v63复用旧节点Schema/expressions布局，三个同类型固定Integer/Null值，输出INTEGER/BIGINT NOT NULL及可选BIGINT NOT NULL ordinality；Portal每次绑定外部参数，PG解析的无损整数扩宽在自有转换中只折叠已绑定字面量，拒绝其他参数表达式。原生核使用hugeint边界，但current_idx经signed int64，完整域超过INT64_MAX现明确拒绝，不静默截断或以DOUBLE推算。新decoder/validator保留旧版本/节点上限，母图与真实保存片段保持63，外层协议/PG core部署/19种公共类型未变。

真实迭代先后发现：有类型NULL的身份CAST未符合源字面量约束、PG混合INTEGER/BIGINT调用的安全扩宽被前门禁误拒、以及单Task正确但master先建立源Task导致LIMIT0仍触发零步长。前两项在新生成器边界规范化，不全局移除CAST或运行未知PG表达式。第三项按最小必要范围补强制需求降低：master在可选优化器之前将LIMIT0替换同Schema Empty、按结果可达性清理仅被它引用的节点/来源/共享根，其他活消费者的生产者保留，原BoundPlan不改。源码/复现及最终Core验证分列，未通过增大超时、改原SQL/类型或屏蔽错误放开。

按最新少量聚焦要求，主构建通过、无新增警告；`dataset/local_plan/worker_local_plan`3/3（11.00秒，`runs/sql-foundations/batch-h2-core.log`）。master检查优化器开关均不执行零需求源、输入图编码不变、第二个活引用保留共享生成器；Worker6001行检查value与ordinality的一一身份及完整数量，另验零步长零交付、LIMIT0/NULL不初始化；协议验往返、版本/Schema/参数个数/索引域拒绝和NULL短路。

最终SQL入口`batch-h2-routing-final.log`通过，证据`runs/pg-resident-4trstjv7/integer-series-acceptance.json`：独立PG33条结果、两种输出OID、原函数权限/缓存撤权与恢复、零步长PG22023/C++XX000零交付、6类明确剩余门禁。独立整数生成、正负/反向空域、NULL保护零步长、int4/int8端点/大负步长、过滤/LIMIT/OFFSET、6001行聚合、JOIN/外连接、CTE/集合、FILTER窗口和IN/ANY/ALL/EXISTS/标量VALUES组合均有实际结果；普通SUM和MATERIALIZED投影的LIMIT0以及共享生产者一支零需求/另一支仍消费也验证。未声称复杂参数或所有SRF完成。无mapped来源的generate_series/unnest也进入准入，未接的时间生成器与UNNEST/target/zip明确拒绝，不落回PG业务执行。

共享无来源MATERIALIZED图在业务及oracle两PG停止后，selected/restart-lineage/budget三种恢复保持图不变、一次血缘修复/预算拒绝强度。`batch-h2-assessment-final.log`与`runs/pg-resident-fxun9ft6/extension-assessment.json`实际是7种扩展拒绝+6种UDF拒绝及2种已支持FROM结果，易变序列未触发；修正旧硬编码15的输出文案，以JSON实际断言为准。最后路由改动仅PG C模块，C++ core制品未变，复用其已过证据；没有重跑全仓/性能测试。pg_integer_series已按同命令注册，现93项且标签检查通过，注册后构建无工作。

仍仅macOS同机多进程；M1综合resident的RPC/容量期限原因未结，不能用本专项覆盖。相关LATERAL、目标ProjectSet多SRF zip/NULL补齐、复杂/可失败参数、时间/数组生成器与超索引域继续；递归工作表及原生UDF版本契约仍未决定，安全SQL表达式UDF可继续实施。目标保持开放，未推送。

<a id="scalar-consumers-f9"></a>
## F9：普通消费者的延迟标量基数检查

基线7e60d3b。独立PG审计发现普通CASE/COALESCE、条件WHERE、空外层及简单LIMIT仍提前执行ScalarSubquery多行检查；v58既有VALUES收集器可复用。adapter取消仅单元格限制，对可证明安全的RHS采用Limit2与MIN/COUNT，在实际引用放置守卫。普通有限LIMIT只沿独占Project链插入OFFSET+LIMIT全局前缀，保留OFFSET跳过行求值，不跨Sort或共享根；排序即使使用独立键也保留完整投影错误域。没有新Worker函数、wire字段或版本，最高仍63。

完整延迟RHS尚未实现。原始NUMERIC缩窄、TIMESTAMP/TIMESTAMPTZ字面量检查转换在条件分支下暴露提前执行，保留原SQL为0A000门禁，未改写成易通过用例；另用真实NUMERIC源字段验证纯生产者类型。有限Filter守卫与Filter下守卫投影需要行掩码，继续明确拒绝。初次独立oracle遇PG仍启动中，添加pg_isready就绪检查，原15秒期限不变；这是bootstrap修复，与SQL断言分开。

主构建通过（batch-f9-final-build.log），新增pg_scalar_consumers 26.16秒、pg_adapter 0.39秒通过。旧pg_deferred_scalar所有SQL通过，但恢复夹具在H2已裁掉的LIMIT0来源上仍要求文件源，报missing shared source stage；独立bound-pruned模式严格要求原单来源共享图且编译后无源文件，再对空生产者执行原故障流程。修正后pg_deferred_scalar 18.99秒通过（batch-f9-values-final.log）。不将第一次失败隐藏为全绿，也未运行全仓。现94项注册、标签检查通过；模块边界219文件、Python语法和diff检查通过。

runs/pg-resident-1_l9jq43/scalar-consumers-acceptance.json实际30条结果、6条基数错误、5类门禁，另验准备参数的成功/失败绑定；NULL/空输入/重复、TEXT/DATE/BOOLEAN/NUMERIC、COUNT/SUM/HAVING/窗口、JOIN/UNION/DISTINCT、纯分组/排序RHS与共享CTE均有具体SQL。远端多行错误仍XX000，对照PG21000，不声称错误码已统一。

同一MATERIALIZED多别名图停业务及oracle两PG后，selected/restart-lineage/budget三种恢复保持DAG字节不变。新增bound-aliases仅接受同表同Schema同快照，故障前确认16个前置Task全部已选，删除全部Worker Parquet并换incarnation后准确修复全部16个、指定共享生产者一次；预算模式不分配未授权attempt。原bound多来源拒绝及异表别名拒绝在调度前验证（batch-f9-fixture-rejections.json），原单来源模式未放宽。最终旧VALUES亦保留两组恢复。仅macOS同机多进程，M1综合resident RPC/容量期限未决；本批不证明整个可失败RHS、一般Apply或总目标完成。未推送。

<a id="sql-udf-h3"></a>
## H3：IMMUTABLE SQL 表达式 UDF 主路径

基线12c0c17。按用户最新加速要求，本批完成可提交主路径，不要求穷尽组合、错误和恢复后再交付。PG17.4 inline_function在完成解析/检查/参数替换后还会eval_const_expressions_mutator，不能直接暴露该入口。新增external_inline_sql_function复用原准入与替换，要求IMMUTABLE，跳过替换后简化；普通PG内联仍用原行为。API版本1、Portal ABI2、LocalPlan最高63不变。Query依赖提取及PlannedStmt登记展开后消失的函数身份；adapter在owned类型转换前展开，保留原/正文函数ACL，嵌套与递归/深度围栏。独立SELECT用户函数也进入业务准入，不走PG业务执行。

使用全新`.deps/pg-sql-inline`安装，旧pg-function-acl与旧部署保留。归档SHA仍c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7，新补丁SHA91a68f1e30f181c9ed79daed43070490e97a7814e06442fb98b35b10529a387b，来源manifest及configure/build/install日志均在新目录。PG构建仅观察到已有locale回退警告；C++/模块构建通过（batch-h3-build.log），没有新C++协议或Worker实现。

主路径手动执行注册pg_sql_udf的同命令，batch-h3-udf-final.log通过；runs/pg-resident-x4nfg095/sql-udf-contract.json实际5种基本结果、嵌套、缓存内层定义替换后3→7、缓存内层EXECUTE撤权42501，以及易变函数0A000且序列未触发。第一次ACL夹具使用未授权的udf_reader在master角色检查被拒；改用原夹具已配置的cspark_reader，未放宽服务端授权。无全量/性能/恢复回归。原extension-assessment中的旧UDF拒绝清单同步为结果与剩余拒绝，未重跑其额外场景；其历史6个拒绝不能再代表当前能力。新注册95项，Python语法、模块边界219文件通过；patch属性仅排除统一diff上下文前缀产生的空白误报，未改补丁内容或安装摘要。

已实现与未验证严格区分：目前只准PG能安全展开的IMMUTABLE无表SQL标量表达式；默认/命名调用、复杂/重复/未用实参的完整求值错误域、更多重载/精度组合及持久计划重放本批未验，不宣称一般UDF完成。PG拒绝内联、SECURITY DEFINER、易变、表访问/集合/其他语言仍拒绝；原生UDF版本权威和递归工作表仍待契约。主路径先交付，边界继续独立补齐；仅macOS同机多进程证据，M1 RPC/容量期限未决，不推送。

<a id="sql-udf-arguments-h4"></a>
## H4：SQL UDF 默认与命名参数

基线9e5da40。PG公开expand_function_arguments在不执行正文的前提下恢复命名位置、补默认表达式并复核CAST；adapter先调用它，再对实际完整参数树收集函数ACL/依赖及递归展开。默认表达式中的嵌套UDF不再成为遗漏身份。无PG core/依赖/wire变化，沿H3独立部署。

按加速要求，仅重建受影响cspark_pg模块（batch-h4-build.log）及一个必要UDF主路径入口（batch-h4-udf.log），通过；runs/pg-resident-wq4kq6nx/sql-udf-contract.json保留原5条基本结果、缓存替换/撤权与易变拒绝，新增默认2、反序命名5、混合调用3、嵌套默认表达式2四条精确结果。无恢复或全量回归；复杂实参求值次数/错误域、更多类型重载和持久重放仍未验证。Python语法、模块边界及diff检查通过，阶段提交不代表总目标完成，不推送。

<a id="calendar-expression-c15"></a>
## C15：日历帧 INTERVAL 算术树与初始化需求（v64）

基线55b6dcc。C12撤回原型的实际问题仍是Portal早于ExecWindowAgg初始化；本批将Literal/NULL/Add/Subtract/Negate/Scale/Divide放入自有帧元数据。PG只绑定叶及固定函数OID，DOUBLE因子沿已有自有表达式，Worker构建实际窗口任务时才计算，再复用日历边界。H2强制零LIMIT裁剪在任务建立前切断未需求窗口；普通和空输入仍初始化。未新增公共INTERVAL行类型、PG业务计算或另一套规划器。

LocalPlan最高64：旧59四分量头保留，64追加两端calendar_expression递归树；深度/孩子数/参数类型/输入引用/根头一致性校验，旧版本拒绝新状态。master构造片段递归传播版本及因子最低版本。Worker按固定PG17.4 timestamp.c区分有检查四分量加减/取负、无穷及乘除、月/日分数下落和微秒rint；未把除法改成乘倒数。TIMESTAMPTZ叶仍月/日0，日历月日继续需自有时区契约。

按加速要求仅构建cspark、cspark_pg与协议测试目标（batch-c15-build.log、batch-c15-final-build.log），无新增警告；local_plan 1/1 0.63秒，检查树往返、v63拒绝及畸形孩子/类型/输入引用。新专项同命令batch-c15-calendar-final.log通过；runs/pg-resident-ch_llg3m/calendar-expression-acceptance.json实际5种算术结果+1个LIMIT0结果、2条普通/空输入除零错误，均与独立PG force_generic_plan对照。日期输入中COUNT/FIRST/LAST组合实测；一个真实绑定Portal暂停后保存calendar-runtime-0.execution.plan，确认实际片段含64。第一次全部SQL已通过，最后版本查找因完成Portal释放任务目录而失败；改为暂停真实Portal再查，不放宽版本断言。没有恢复/全量/性能回归。

已知范围与风险：只做上述主路径，更多极值/非有限/NULL、TIMESTAMP/TIME/TIMESTAMPTZ及复杂因子组合未完整验收；保存片段不是故障重放证明。NULL日历偏移现在在Worker初始化错误，沿既有远端XX000，未实现PG22004映射；旧calendar/time/instant参数专项预期同步，未重跑其大集合。LAG/LEAD忽略帧缺独立初始化状态，复杂INTERVAL仍明确拒绝，单字面量/外参保持原路径；一般有限消费者也未放宽。上述项拆成后续工作，不扩大本批或宣布全部窗口完成。注册pg_calendar_expression，现96项；Python语法、模块边界与diff检查通过，旧安装保留、未推送。

<a id="window-initialization-c16"></a>
## C16：ROWS/GROUPS表达式及忽略帧函数的初始化（v65）

基线263917c。C15留下的LAG/LEAD复杂帧初始化继续实现，本批也接同一初始化边界内的ROWS/GROUPS无输入整数表达式。PG绑定旧正数字面量仍用固定偏移；NULL、负数及算术表达式保留到Worker计算，避免Portal早于零需求裁剪报错。LocalRowsFrame追加两端可选表达式，LocalPlanNode以frame_initialization_only显式保留LAG/LEAD/NTILE忽略的帧；只准无聚合WindowAggregate、frameless函数及可选排名、恰一种帧。v65保存标记/表达式，v1–v64布局不变，master片段保持65，19种行类型和外层协议未改。

实际迭代先遇adapter第二处旧ROWS节点门禁，改为只接受带显式标记的WindowAggregate，未放开其他节点。独立PG又推翻了“忽略RANGE帧可省掉边界检查”的假设：原SQL含LAG/LEAD/RANK，负偏移仍在in_range_int4_int8报22013；固定PG nodeWindowAgg.c会为tuplestore裁剪持续更新framehead/frametail。Worker因此保留RANGE游标检查，用私有结果保护表达式消费已有边界；ROWS/GROUPS仅初始化后不参与LAG/LEAD取值。原错误SQL保留并转成明确错误断言，负日历偏移也对照报错。TIMESTAMPTZ月/日和正数有限日历消费者原门禁保留，不因忽略帧绕过会话时区/需求域缺口。

按最新加速要求，只构建cspark、cspark_pg和local_plan_test。最初C接口uint64指针类型警告已修为uint64_t，后续构建无新增警告。batch-c16-window-cursors.log主路径通过，runs/pg-resident-m1dvsd4s/window-initialization-acceptance.json记录独立PG force_generic_plan对照8条结果、9条错误：ROWS/GROUPS的COUNT算术偏移、LAG/LEAD/RANK混合、NTILE/日历算术、NULL、负偏移、普通/空输入除零与两种LIMIT0。最后仅恢复未覆盖的TIMESTAMPTZ月日/有限日历准入门禁；Worker与上述SQL路径未变，按要求复用该结果，不重复专项。最终构建batch-c16-close-build.log通过；local_plan 1/1 0.79秒（batch-c16-protocol-final.log），验证表达式和初始化标记往返、旧64拒绝、错误类型/输入引用/固定偏移冲突。

没有全量/性能/恢复回归。NULL/负偏移移到Worker后当前SQLSTATE仍XX000，对照PG22004/22013/22012分别记录；旧ROWS/GROUPS/LAG预期同步，未重跑其大专项。更多有限消费者、跨Stage错误优先顺序、类型/极值/非有限与持久重放仍未完整验证，不能以此批宣布全部窗口完成。注册pg_window_initialization，现97项；Python语法、219文件模块边界、文档新锚点及diff检查通过。旧安装与运行证据保留，未推送，目标继续开放。

<a id="comparison-exists-f10"></a>
## F10：单比较非等值相关 EXISTS

基线1a0a89e。现有decorrelate_scalar只识别等值相关；普通EXISTS的单个内/外直接字段比较可沿既有v47量化路径闭环，不需要另造Apply。PG转换把<、<=、>、>=、<>的相关比较移到ANY测试，必要时使用commutator；RHS只投影原内部字段、保留本地过滤/关系及词法CTE，外包IS TRUE把UNKNOWN按EXISTS WHERE规则归false。原NOT自然作用于非空布尔；不把它误成NOT ANY。EXISTS未执行的目标表达式丢弃，原函数及关系ACL身份仍按现有规则保存。

RHS须经既有纯度检查，原等值/相关聚合路径保留。多个相关条件、计算键、外层分组后SELECT/HAVING、易变/可失败RHS以及更深相关仍留后续；本批不宣称一般相关子查询完成。无新wire、类型、Worker/master实现或PG core改动，最高仍65。

按加速要求，仅cspark_pg模块构建（batch-f10-build.log）及一个必要SQL入口；batch-f10-comparison.log通过，runs/pg-resident-ifih9so2/comparison-exists-acceptance.json实际9条结果对照独立PG：五比较各两个方向、NULL外值/空RHS/重复外值、NULL文本与NOT、MOD(id,0)未用目标不执行、共享MATERIALIZED CTE/CASE/排序LIMIT，以及按组COUNT FILTER消费者。另2个多相关条件/计算键形状仍0A000，未削弱原SQL或错误断言。未跑协议/Worker全套、恢复或全量；重用未改的v47内核证据，不把复用说成新图重放证明。

注册pg_comparison_exists，现98项；模块无新增编译警告、Python语法、模块边界219文件、新文档锚点及diff检查通过。仅macOS同机多进程SQL证据；其余标量不等值聚合、多层/多条件及完整需求域继续推进，未推送。

<a id="compound-exists-f11"></a>
## F11：AND多相关条件与多列 truth-only Mark（v66）

基线bad988c。F10只有单个比较/一列RHS，本批把AND各比较移入同一量化测试，按字段身份去重RHS投影并按PG paramIds位置恢复每列，保留等值加范围和多范围的同一行约束。PG仅在直接IS TRUE/IS NOT TRUE消费者下准入新模式，防止嵌套RHS或缓存同SubPlan的其他nullable消费者继承已收窄的真值；旧nullable单列Mark路径保留。原全部等值decorrelation不重做，纯RHS及非分组后消费者限制仍在。

公共LeftMarkJoin增加mark_true_only，v66逐节点保存新布尔字段，Schema末列BOOLEAN NOT NULL；允许多列及左右分离的比较AND，旧v65拒绝新模式，旧nullable模式仍一列/一个比较。master新片段保持66，完整右域广播策略不变；Worker绑定原生条件并将NULL归false。不开放一般可空多列IN/ANY结果、公共ROW类型或新执行系统。

首轮真实SQL发现a.id=0/amount=0时，EXISTS(b.id>a.id AND b.id<=a.amount)错误为true、PG为false；原SQL保留。runs/pg-resident-zh1nc4qt/compound-current.bound确认公开谓词两个条件都正确，随后从固定DuckDB1.4.3归档只读取出plan_comparison_join.cpp、physical_nested_loop_join.cpp、nested_loop_join_mark.cpp：无等值键、多条件Mark进NestedLoop，Perform逐条件累积同一found_match，等价分别满足而非同一行AND。归档由bootstrap_duckdb.py固定SHA b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64，证据文件在runs/sql-foundations。改为在没有等值键时添加任务私有的非NULL恒1相等键，回调作为不可折叠围栏，保证原生Hash Mark仍检查全部原条件；未更换依赖、删条件或放宽断言。一次局部构建误用Tree不存在的columns成员已修为现有root绑定，失败后旧制品SQL不计验证。

batch-f11-native-fixed-build.log构建通过；batch-f11-compound-fixed.log主路径通过，runs/pg-resident-96z11vja/compound-exists-acceptance.json独立PG 8条结果：等值+范围、多范围/同字段去重、F10原两个比较不可能同时成立的SQL转正、NULL文本/布尔、重复/NULL外值、NOT、三列共享CTE/CASE/LIMIT、按组COUNT FILTER及WHERE/LIMIT。OR与原可空多列IN输出两类仍0A000。最后仅补C ABI非Mark不得携带标记的围栏，相关SQL路径与Worker未变，复用上述SQL证据。最终batch-f11-close-build.log通过无新增警告；local_plan 1/1（0.51秒，batch-f11-protocol.log）验证新模式往返、旧65拒绝、Schema空值性、模式与左右分离约束。

按加速要求未跑Worker全套、恢复、全量或性能；私有恒键是正确性降低，不宣称高效，也不是新的分布式分区规则。更多类型/极值/错误顺序、持久重放及原M1 RPC/容量期限风险仍未关闭；OR、计算键、分组后/深层相关、可失败RHS和一般相关标量继续推进。注册pg_compound_exists，现99项；Python语法、219文件模块边界、新文档锚点和diff检查通过。未推送，目标未结束。

<a id="boolean-exists-f12"></a>
## F12：纯 OR/AND 相关 EXISTS 与已计算字段边界

基线fd45897。EXISTS对OR可按同一RHS域分成外层非空布尔OR；本批有界展开相关AND/OR，各分支复用F10/F11量化/Mark，局部分支复用原不相关EXISTS InitPlan。纯度检查覆盖完整关系与原WHERE，目标/无LIMIT排序沿EXISTS规则不求值；构造分支不修改outer查询，任一分支不适配时不留下半个JOIN。普通等值/单比较优先，局部OR仍保留原RHS过滤，不受64相关分支/64深度预算误拒绝；原图预算仍有效。无协议/19类型/Worker或PG core变化，最高66。

实际第7条按组COUNT FILTER原SQL出现comparison type mismatch。临时PG计划输出runs/sql-foundations/f12-filter-pg-plan.txt确认输入依次active/id/label正确；C++诊断发现聚合之后的第二个标记把旧label槽位3读成新BOOLEAN __mark19。原因是aggregate已由字段保存结果，attach_params随后仍向下遍历原聚合体并再次连接其中的子查询。修复为参数收集及需求检查遇到child.fields已表示的表达式即停止，保持原求值边界和字段权威；不是跳过表达式校验或按类型猜测选列。临时日志/诊断代码全部移除，原失败SQL保留。

batch-f12-binding-build.log构建通过无新增警告，pg_adapter 1/1（0.57秒，batch-f12-adapter.log）。最终仅PG分支优先/局部OR保护及测试无序比较调整，模块构建batch-f12-local-build.log通过；batch-f12-boolean-bag.log主路径通过，runs/pg-resident-lbltidjf/boolean-exists-acceptance.json独立PG实际8条结果、2类门禁：原F11 OR拒绝转正，AND包OR、互斥分支加等值、局部空RHS、NULL/重复/NOT、共享CTE/CASE/排序LIMIT与按组COUNT FILTER。65个局部备选原SQL不改，按完整bag比较（无ORDER BY，初次误用逐行比较），检查22个true及1个false而非删除差异；128个相关分支超过64预算明确0A000，可失败MOD RHS仍0A000。

只运行必要适配器core及本主路径；未跑协议/Worker全套、性能、恢复或全仓回归，不将新图说成已重放。计算键、分组后/更深相关、含LIMIT/聚合/窗口的复杂分支、可失败关系需求及一般相关标量继续实施；纯度支持仍以既有来源白名单为准。注册pg_boolean_exists，现100项；Python语法、模块边界219文件、新文档锚点及diff检查通过。旧部署/运行证据保留，未推送，目标保持开放。

<a id="expression-exists-f13"></a>
## F13：纯 CASE/COALESCE/CAST 相关键

基线39f71a6。F10–F12要求比较两侧直接Var；本批按表达式内引用分为本地、直接外层或不适配，复制外侧树后整体IncrementVarSublevelsUp(-1)，本地树按结构去重为RHS列，Param的type/typmod/collation来自该表达式。只允许两边分别属于一个作用域（本地可为常量），聚合/窗口/子查询、更深或混合内外引用拒绝；两侧再复用原纯度白名单，不放开可能溢出的算术、缩窄/跨域CAST。原直接字段全等值路径保留，纯计算式全等值可沿既有ANY IS TRUE接入；无新wire/类型/Worker、master或PG core变化，最高66。

batch-f13-build.log模块构建通过无新增警告；batch-f13-expression.log必要主路径通过，runs/pg-resident-85boz7n0/expression-exists-acceptance.json独立PG 8条结果：双方COALESCE文本与多条件、内CASE、外CASE等值、BIGINT扩宽的等值及范围、外表达式对常量且RHS非空/空、OR组合、NULL/重复VALUES外值、共享MATERIALIZED CTE与按组COUNT FILTER。另3类原SQL保持0A000：BIGINT→SMALLINT缩窄、MOD(id,0)、一个操作数同时引用内外字段。不会按23行夹具恰好不溢出来批准它们。

按加速要求只构建模块并运行此入口；未重复未改协议/Worker测试，未跑恢复/全量/性能。更多类型/重载、外部参数组合、复杂需求域及持久重放未完整验证；普通可失败计算和一般相关标量仍未完成，不把纯表达式子集当作所有表达式完成。注册pg_expression_exists，现101项；Python语法、219文件模块边界、新文档锚点与diff检查通过。旧安装和运行证据保留，未推送，继续总目标。

<a id="values-correlation-f14"></a>
## F14：纯 VALUES 相关右源

基线a032e43。纯度检查原来统一拒绝RTE_VALUES，导致已经具备VALUES执行能力的纯相关右源不能组合。本批仅允许非LATERAL的RTE_VALUES；固定PG17.4的nodeFuncs.c range_table_entry_walker对values_lists逐单元格调用原walker，原类型/表达式纯度及作用域检查全部继续执行。LATERAL、可失败算术、一般Apply不开放，无新协议/Worker/master/core改动，最高66。

batch-f14-build.log模块构建通过。复用pg_expression_exists，batch-f14-values-final.log通过，runs/pg-resident-aoz6qkbs/expression-exists-acceptance.json为12条独立PG结果及4条错误/未接边界：新增NULL/重复VALUES上的COALESCE比较EXISTS、共享MATERIALIZED CTE与OR、相关COUNT及空过滤。首轮四条新增结果均通过，但常量MOD(1,0)预期0A000不正确：PG在adapter之前常量折叠报22012，原SQL保留并改为此准确错误断言；失败日志batch-f14-values.log保留。其余三类0A000门禁不改。

Python语法、219文件模块边界和diff检查通过。按加速要求只构建模块并跑此入口，未跑全量/恢复/性能；重用原VALUES执行与Mark证据，不据此宣称所有VALUES关联/需求域已完成。未知类型组合、LATERAL及可失败单元格仍待推进。未推送，总目标保持开放。

<a id="distinct-exists-f15"></a>
## F15：相关 EXISTS 内 DISTINCT / DISTINCT ON

基线872fec1。入口原来统一拒绝distinctClause，导致EXISTS关系组合失败。固定PG17.4 optimizer/plan/subselect.c simplify_EXISTS_query明确在合适前提下移除目标与DISTINCT，因为去重不改变有无行。本批在原LIMIT/OFFSET、窗口、SRF、易变、嵌套等门禁之后，仅复制无聚合/分组/HAVING的EXISTS子查询并清空distinctClause及hasDistinctOn，再复用原等值、比较或布尔降低；原解析查询不修改。标量DISTINCT及聚合/HAVING组合未因此开放，不移除真正影响行数的限制，无新wire/Worker/master/core变化。

batch-f15-build.log模块构建通过；batch-f15-distinct.log通过，runs/pg-resident-nls59cuy/expression-exists-acceptance.json实际17条独立PG结果及4条错误/门禁。新增五条覆盖DISTINCT目标、DISTINCT ON/排序/NOT、旧等值路径、OR下未使用MOD(b.id,0)目标不执行、NULL/重复VALUES与空匹配；原F13/F14输入和错误检查保留。Python语法、219文件模块边界和diff检查通过。按加速要求无全量/恢复/性能重跑，未把主路径当作所有组合闭环。一般相关标量、LIMIT/OFFSET、可失败RHS及后分组相关等继续推进；未推送，总目标保持开放。

<a id="limit-exists-f16"></a>
## F16：纯相关 EXISTS 的正数/NULL常量 LIMIT

基线3b59ff8。固定PG17.4 subselect.c simplify_EXISTS_query对limitCount调用eval_const_expressions，只有INT8 Const且NULL或正数才移除。本批复用该折叠规则；先复制RHS去未用目标/排序及LIMIT并做原完整纯度检查，只有无聚合/分组/HAVING且无OFFSET的纯关系通过才复制SubLink并移除LIMIT。避免把提前停止改为完整域后暴露可失败行；原查询、非EXISTS标量、零/负/动态LIMIT与OFFSET不修改，原后续准入/校验继续生效。无新wire/Worker/master/core变化。

batch-f16-build.log模块构建通过；batch-f16-limit.log通过，runs/pg-resident-0t6wezep/expression-exists-acceptance.json实际21条独立PG结果和原4条错误/门禁：新增LIMIT 1非等值、LIMIT 3等值/NOT、LIMIT NULL与DISTINCT/OR、NULL/重复VALUES及LIMIT (1+1)。Python语法、219文件模块边界和diff检查通过。只跑此必要入口与模块构建，未跑全量/恢复/性能；动态/零/OFFSET及可失败RHS需求仍是明确缺口，不能据此宣称一般相关LIMIT已完成。未推送，总目标继续开放。

<a id="offset-exists-f17"></a>
## F17：纯等值相关 EXISTS 的常量 OFFSET

基线31147c9。OFFSET会改变有无行，不能沿F16正数LIMIT规则直接删。本批先对完整RHS（包含目标/排序）移除LIMIT/OFFSET后做原纯度证明，再按PG常量折叠读取INT8偏移及正数/NULL上界。OFFSET 0/NULL移除后复用现有比较/布尔路径；正数k改为全局COUNT(*) HAVING COUNT(*)>k，并接原F6等值键分组/空聚合及后分组固定域路径，重复行按COUNT(*)计数，缺匹配用COUNT=0的HAVING结果。无DISTINCT/原聚合/GROUP BY/HAVING前提；动态、负偏移、零LIMIT及非等值正偏移保留原拒绝，未引入Apply或另一套规划。

batch-f17-build.log模块构建通过；batch-f17-offset.log通过，runs/pg-resident-56v5p0qu/expression-exists-acceptance.json实际25条独立PG结果及原4条错误/门禁：新增非等值OFFSET 0、LIMIT 1/OFFSET NULL、NULL/重复VALUES上OFFSET 1及LIMIT 1/OFFSET 2/NOT、外层GROUP BY上的LIMIT NULL/OFFSET (1+1)。Python语法、219文件模块边界及diff检查通过。无新wire/Worker/master/core变化；按加速要求只此入口及模块构建，未跑全量/恢复/性能。更广范围COUNT极值、ROLLUP、多类型/错误顺序未新增验证；非等值正偏移、动态OFFSET、零LIMIT及可失败RHS需求继续推进。未推送，目标保持开放。

<a id="zero-limit-exists-f18"></a>
## F18：保留权限树的相关 EXISTS LIMIT 0

基线da4ff07。LIMIT 0不执行RHS，但直接把SubLink改成false会提前丢弃原关系权限/依赖树。本批保留原子查询rtable/rteperminfos及正常计划路径；无OFFSET/聚合/GROUP BY/HAVING且完整关系、目标、排序均满足既有纯度白名单时，PG折叠确认INT8零上界，检查相关仅位于WHERE，复制子查询置WHERE false和常量目标，保留LIMIT 0，消除不再被需求的相关输入。非WHERE相关、可失败目标/排序、动态上界等保留门禁，函数原权限身份在prepare之前收集检查，未放宽ACL或跳过计划校验。

初轮batch-f18-build.log和batch-f18-zero.log通过；检查后收紧为目标/排序也须纯，以免丢弃潜在PG编译错误；最终batch-f18-final-build.log构建及batch-f18-final-zero.log入口均通过。runs/pg-resident-husfn97w/expression-exists-acceptance.json为28条独立PG结果、5条错误/门禁，新增LIMIT 0/折叠零、NOT、DISTINCT/OR与聚合FILTER。cspark_reader仅授business.items的id列，LIMIT 0子查询引用amount仍42501，证明未绕过内表列权限。先前28条结果版本证据也保留，不用其替代最终版本验证。

Python语法、219文件模块边界与diff检查通过。无新wire/Worker/master/core变化，只构建和此必要入口，无全量/恢复/性能证明。零上界与OFFSET、复杂目标/需求域、动态偏移、非等值正数OFFSET及一般相关标量仍待后续。未推送，总目标保持开放。

<a id="scalar-expression-keys-f19"></a>
## F19：全局相关标量聚合的纯表达式等值键

基线2fb8543。原等值去相关只接受两个直接Var，即使RHS与键均为纯CASE/COALESCE/无损CAST也不能用于相关标量聚合。本批沿F13作用域分类识别本地与直接外层操作数，外层树整体降一级，保留表达式type/typmod/collation并由现有聚合键投影/LEFT JOIN承接；新计算键只在无显式GROUP BY且非外层组后位置准入，并要求整个RHS满足既有纯度白名单（COUNT/MIN/MAX等），不依据夹具数据批准SUM/算术溢出或缩窄。原直接Var路径不改，混合内外作用域/深层引用仍拒绝；没有引入Apply或新的执行系统。

沿原全局聚合/HAVING和empty_aggregate_value路径处理无匹配：COUNT为0、MIN/MAX为NULL，HAVING不成立的标量为NULL，EXISTS按空聚合HAVING决定有无行。batch-f19-build.log模块构建通过；batch-f19-scalar.log通过，runs/pg-resident-cc1nyy_j/expression-exists-acceptance.json共33条独立PG结果及原5条错误/门禁。新增五条：双方COALESCE文本COUNT、内CASE/外COALESCE的MIN、BIGINT扩宽MAX、NULL/重复VALUES的COUNT/HAVING>1，以及全局EXISTS/HAVING COUNT=0。原28条关系/权限证据继续通过。

Python语法、219文件模块边界和diff检查通过。无新wire/Worker/master/core变化，按加速要求只构建模块及此入口，无全量/恢复/性能验证。显式分组计算相关键、外层分组后计算相关键、普通非聚合相关标量、非等值聚合及可失败RHS/需求域仍未完成；新计算键不是一般表达式支持声明。未推送，总目标保持开放。

<a id="grouped-expression-keys-f20"></a>
## F20：被相关等值表达式固定的显式分组

基线851e33e。grouped_correlation_keys原先要求每个本地相关键为Var。本批允许已通过作用域分类及纯度证明的表达式键，但每个实际GROUP BY表达式仍必须与一个相关等值本地键结构匹配，因此每个外层值至多一个匹配组；不推导任意函数依赖或把多组压成一组。全RHS纯度、原HAVING、真实缺组NULL/false及类型校验保持，外层组后计算键仍拒绝。无新wire/Worker/master/core变化。

batch-f20-build.log模块构建通过；batch-f20-grouped.log通过，runs/pg-resident-d5y1fp5k/expression-exists-acceptance.json实际37条独立PG结果、6条错误/门禁。新增COALESCE文本分组COUNT、CASE分组MIN/HAVING、NULL/重复VALUES上COALESCE分组EXISTS/HAVING、BIGINT无损扩宽分组MAX。反例以COALESCE(label)等值相关但GROUP BY id仍0A000，原SQL不变；不借标量单值假设放开多行结果。原权限与LIMIT/OFFSET等主路径均保留。

Python语法、219文件模块边界及diff检查通过。按加速要求只构建模块和此入口，无全量/恢复/性能验证。更多分组表达式类型、外层ROLLUP/组后计算键、一般非等值聚合和可失败需求域继续推进，不把固定分组子集当作一般相关标量完成。未推送，总目标保持开放。

<a id="postgroup-expression-keys-f21"></a>
## F21：普通外层 GROUP BY 后的纯计算相关键

基线d26af79。原fixed_outer_group_keys只接受外层直接Var。普通分组内，纯表达式在每个引用输入字段均为分组键时固定；本批提取表达式的Var列表逐项做原分组身份匹配，GroupCorrelationCheck也保存这些字段供定型后复核，不通过包在MIN/BOOL_OR中绕过原始分组域。复用原全局/显式分组标量聚合及空值规则，无新wire/Worker/master/core变化。

计算键在outer.groupingSets非空时仍拒绝：ROLLUP省略键变NULL后COALESCE等可能非NULL，不能照搬直接字段的missing结果。本批不伪造GROUPING补值，不改旧直接字段ROLLUP路径。可失败表达式、混合内外作用域及非固定字段仍沿原门禁。

batch-f21-build.log模块构建通过；batch-f21-postgroup.log通过，runs/pg-resident-hr1trog0/expression-exists-acceptance.json实际41条独立PG结果、原6条错误/门禁。新增普通外层GROUP BY上文本COALESCE相关COUNT、nullable BOOLEAN COALESCE相关MAX、内外双分组/HAVING以及外层HAVING消费者；NULL组保留独立PG结果。Python语法、219文件模块边界及diff检查通过。

只构建模块并跑该必要入口，未跑全量/恢复/性能；新增计算键的ROLLUP缺失域、空外层全局聚合、更多函数/类型/错误顺序未证明，不扩大声明。一般非等值聚合、非聚合相关标量及可失败需求域继续推进。未推送，目标保持开放。

<a id="relation-combinations-g8"></a>
## G8：新增相关聚合的关系组合主路径

基线1ba6629。前批分别验证了纯表达式相关聚合及分组，但没有证明它们进入后续关系运算时保持字段、NULL与求值边界。本批只增加五条独立PG对照：MATERIALIZED CTE中相关COUNT再LEFT JOIN/GROUP BY/HAVING/ORDER/LIMIT OFFSET；共享CTE中相关MAX再UNION去重；内联CTE中相关MIN再ROW_NUMBER/COUNT ROWS窗口；VALUES相关EXISTS与INTERSECT/EXCEPT；DISTINCT+COALESCE相关MAX及LIMIT。原SQL保留完整组合，没有拆成各算子单测。

batch-g8-combinations.log通过，runs/pg-resident-jbjxmzdo/expression-exists-acceptance.json共46条结果与原6条错误/门禁。未发现新的组合错误，无生产代码变化，因此复用1ba6629最终构建，只做Python语法与diff检查，不重复构建/全量/恢复/性能测试。此批是能力组合证据扩充，不声称新执行能力或整个关系矩阵通过。

非聚合相关标量仍有具体缺口：pg_operator_graph.cpp expression只在fields中同一表达式签名同时携带#scalar_count时生成v58 __cspark_scalar_value；attach_params当前只对deferred_params_生产者附带该计数，普通语义LEFT JOIN没有该绑定。Worker local_plan.cpp回调已能按需验证count>1，但不能把相关标量直接改成MIN而丢弃原匹配行数。下一步需将相关分组的值/计数与结果表达式绑定到同一求值需求域，覆盖0/1/多行及CASE/LIMIT未访问错误；这是现有架构内实现工作，非待用户批准的结构性阻塞。目标保持开放，未推送。

<a id="correlated-scalar-cardinality-f22"></a>
## F22：纯等值相关非聚合标量与按需基数守卫

基线6192e65。原非聚合相关标量直接门禁。本批在原等值相关提取后证明整个RHS为纯表达式；支持MIN的类型按相关键生成MIN(value)与COUNT(*)，LEFT JOIN缺组计数补0，结果通过现有v58 __cspark_scalar_value检查。MIN只在COUNT=1时提供值，COUNT>1必须报错，不把重复值或重复NULL误当单值。外层组后位置仍拒绝，原显式分组/聚合路径不改。

PG需在标准规划前保留该按需调用，因此新frontend bootstrap安装pg_catalog.cspark_scalar_value(anyelement,bigint)签名，C实现明确0A000拒绝执行；adapter仅按pg_catalog名称/二参INT8计数签名映射既有公共scalar契约，Worker仍为原v58回调，无新wire/Worker/master/core实现。VOLATILE标记用于保留可能抛错的调用，不允许PG计算业务结果。旧部署和依赖保留，需新frontend部署获取新签名；不静默修改现有bootstrapped目录或回退PG。

batch-f22-build.log模块构建通过；batch-f22-scalar.log通过，runs/pg-resident-s1eyz2vv/expression-exists-acceptance.json为50条独立PG结果、6条原错误/门禁及2条新增基数错误：普通表单行amount、零行/NULL label、NULL/纯COALESCE键与VALUES、CASE未访问的重复行分支；重复值及重复NULL均XX000且含scalar subquery returned more than one row。原46条组合与权限路径不变。Python语法、219文件模块边界及diff检查通过。

只构建模块及此必要入口，无全量/恢复/性能验证；SQLSTATE当前沿既有Worker错误仍XX000，不声称已对齐PG21000。有限LIMIT/Filter/Sort的完整需求域、外层组后非聚合标量、非等值、多类型极值、可失败RHS和新图持久重放未证明，继续推进。未推送，总目标保持开放。

<a id="correlated-scalar-consumers-f23"></a>
## F23：相关标量的排序后需求与组合修复

基线6238135。新增实际需求检查发现ORDER BY a.id LIMIT 1在独立PG返回第一行而cspark错误计算后续id=2的重复标量；batch-f23-consumers.log和batch-f23-capture.log保留原失败SQL。runs/pg-resident-m250q1sm/sorted-scalar-demand.bound显示守卫Project在最终Sort/Limit之前。固定PG17.4 planner.c make_sort_input_target已推迟非排序键中的volatile目标，问题在adapter把真实Sort暂存属性、到LIMIT才恢复，跨过了PG延期的Result投影。

本批只在PG Result目标含pg_catalog.cspark_scalar_value且子输入有排序属性时先restore_order，保留该求值边界；C++有限前缀逻辑允许遍历外层恢复排序，但仅在守卫Project直接子节点已为Sort时加OFFSET+LIMIT全局前缀。一般排序前守卫投影及排序键本身需求仍不借此延期，Filter行掩码/共享根门禁保留。无新wire/Worker/master/core改动，最高66。

batch-f23-build.log cspark/cspark_pg构建通过；batch-f23-fixed.log通过，runs/pg-resident-a8bfshxd/expression-exists-acceptance.json实际55条独立PG结果、6条门禁及2条多行错误。新增无排序LIMIT 1、原失败ORDER/LIMIT 1、LIMIT 0、COALESCE未访问重复标量和聚合COUNT FILTER排除重复行。保存sorted-scalar-demand.bound为最终图证据，未做新图停PG重放。pg_adapter_test重新链接，batch-f23-adapter.log 1/1（0.73秒）；Python语法、219文件模块边界、diff检查通过。

按加速要求无全量/恢复/性能重跑。一般Filter有限需求、共享/复杂多Sort边界、排序键直接包含守卫的更多极值组合、OFFSET跳过错误行与错误SQLSTATE仍未新增证明，后续继续；不以55条代替全部需求语义。未推送，总目标保持开放。

<a id="boolean-scalar-offset-f24"></a>
## F24：BOOLEAN标量候选值与OFFSET错误需求证据

基线2373ae6。F22依赖PG MIN签名，BOOLEAN没有MIN而被不必要拒绝。本批仅对BOOLEAN改用已支持BOOL_OR保存候选值，仍携带COUNT(*)且消费时v58检查；COUNT=1时BOOL_OR等于原true/false/NULL值，COUNT>1无论值是否重复/相反/NULL都必须错误，不借布尔聚合改变标量语义。无新wire/Worker/master/core变化。

先测ORDER BY id LIMIT 1 OFFSET 3，原假设为结果但独立PG在跳过id=2时即21000，batch-f24-offset-demand.log保留该验证失败；不是cspark回归，未据此删除正确的OFFSET+LIMIT前缀。原SQL移入错误组，所有四条基数错误现在同时向oracle核实21000，而cspark仍沿远端XX000并核对具体多行文本。另增OFFSET 1的正常结果，证明前缀不足以触及后续id=2时不提前报错。

batch-f24-build.log模块构建通过；batch-f24-boolean.log通过，runs/pg-resident-1dlnff2o/expression-exists-acceptance.json实际58条独立PG结果、6条门禁及4条基数错误。新增BOOLEAN普通表true/false/NULL、零行、VALUES真假重复，以及上述OFFSET结果/错误对照。Python语法、219文件模块边界、diff检查通过。仅模块及此入口，无全量/恢复/性能重跑；更多类型、Filter行掩码、复杂排序/共享需求、SQLSTATE结构化传递未闭环，继续总目标。未推送。

<a id="postgroup-scalar-cardinality-f25"></a>
## F25：普通外层分组后的非聚合相关标量

基线7f1b8d6。F22只开放外层组前。本批在原相关引用字段逐一固定及定型后复核的前提下，将候选值和计数各自保存为组内常量，基数守卫放在外层聚合之后；候选值用现有MIN/BOOL_OR，计数用MIN并在外部COALESCE(...,0)满足非NULL BIGINT契约。普通组内相同相关键的计数相同，不提前按每个外层输入执行守卫；CASE等消费者保留组后需求。ROLLUP/GROUPING SETS非聚合标量仍拒绝，省略键域未擅自定义。无新wire/Worker/master/core改动。

首轮batch-f25-postgroup.log真实失败：MIN(count)的公共可空性不满足scalar row count requires non-NULL BIGINT；不是环境故障。添加组后COALESCE补零，保留验证器和原SQL，没有把计数字段直接标为非空。batch-f25-final-build.log模块构建通过；batch-f25-final.log通过，runs/pg-resident-mpl5hxsm/expression-exists-acceptance.json实际62条独立PG结果、6条门禁与5条基数错误。新增外层GROUP BY后的单值amount、BOOLEAN/缺匹配、CASE未访问重复行、外层HAVING；实际重复相关组仍对照PG21000且cspark XX000/多行文本。

Python语法、219文件模块边界及diff检查通过。只构建模块与该入口，无全量/恢复/性能重跑。GROUPING SETS/ROLLUP、复杂共享/有限需求、非等值相关标量及可失败RHS仍待补齐；更多类型极值和新图持久重放未验证。未推送，总目标继续开放。

<a id="rollup-scalar-cardinality-f26"></a>
## F26：直接字段相关键的 ROLLUP / GROUPING SETS 标量

基线6f64c18。F25已有group_constant_result分别保存候选值与计数，且支持GROUPING缺失键；统一plain_scalar+groupingSets门禁比实际实现边界更严。本批移除该统一拒绝，直接字段等值键仍先验证每个字段为外层分组键，沿GROUPING在省略键处选NULL候选值与零计数，外部COALESCE保证计数非空，组后守卫保持真实多行错误。表达式相关键的after_group+groupingSets门禁保留，未把COALESCE等非NULL缺失键结果错误当作无匹配。无新wire/Worker/master/core变化。

batch-f26-build.log模块构建通过；batch-f26-rollup.log通过，runs/pg-resident-yf4yss5m/expression-exists-acceptance.json实际65条独立PG结果、6条门禁及6条基数错误。新增ROLLUP(id)的普通数值标量、显式GROUPING SETS的BOOLEAN/NULL、CASE用GROUPING与id=2抑制重复行；增加真实重复明细组错误，对照独立PG21000（cspark仍XX000/准确多行文本）。未削弱原标量错误或计算键纯度规则。

Python语法、219文件模块边界及diff检查通过。按加速要求仅模块构建和该入口，无全量/恢复/性能验证。空外层汇总组、多键CUBE、更复杂HAVING/有限共享需求及计算键ROLLUP未由这些结果证明，继续推进。未推送，总目标保持开放。

<a id="local-expression-rollup-f27"></a>
## F27：外层直接汇总键与右侧纯计算键

基线e2ae0d9。F21统一拒绝groupingSets下两侧任一计算表达式，但省略键语义由外层操作数决定：外层直接字段被省略后为NULL，普通等值不匹配任何右侧纯表达式。本批在作用域分类/交换操作数之后，仅当外层操作数非Var时维持groupingSets门禁；右侧纯CASE/COALESCE/无损CAST仍经完整RHS纯度证明，复用原GROUPING缺失值/计数补值。未把外层COALESCE等计算键错误视作NULL，不修改SQL等值/NULL规则。无新wire/Worker/master/core变化。

batch-f27-build.log模块构建通过；batch-f27-local-rollup.log通过，runs/pg-resident-n6qrxx8g/expression-exists-acceptance.json实际68条独立PG结果、原6条门禁及6条基数错误。新增ROLLUP(id)上COALESCE右键的非聚合NULL标量、ROLLUP(label)上COALESCE右键的COUNT，以及显式GROUPING SETS上CASE右键的MIN，覆盖真实NULL明细组与省略键汇总组。原直接键、多行错误与普通计算键证据保持。

Python语法、219文件模块边界与diff检查通过。只构建模块并跑该入口，无全量/恢复/性能验证。外层计算汇总键、非等值/可失败RHS需求、多键CUBE/空外层与保存重放未由此新增证明，继续推进，不把右侧计算子集声明为所有计算相关键已完成。未推送，总目标保持开放。

<a id="strict-outer-rollup-f28"></a>
## F28：NULL逐字段传播的外层纯计算汇总键

基线bf3f95f。外层COALESCE/CASE不一定在省略键时为NULL，但无损CAST、严格比较、NOT可在每个引用字段NULL时逐层传播。本批在原作用域分类与完整纯度白名单之外增加结构证明：Var/Const叶、identity Relabel、func_strict的函数/运算符及NOT递归；不接COALESCE/CASE/NULL测试或一般Bool AND/OR。只有整个树通过才允许groupingSets外层计算键，不根据夹具结果推导纯度。GROUPING参数从计算表达式改为实际引用的分组字段，refs与这些字段逐项对应；省略任一字段时沿原缺组值/计数规则。

batch-f28-build.log模块构建通过；batch-f28-strict-rollup.log通过，runs/pg-resident-j2xh133f/expression-exists-acceptance.json实际71条独立PG结果、7条门禁、6条基数错误。新增ROLLUP(id)无损BIGINT CAST相关非聚合标量、GROUPING SETS CAST相关COUNT、ROLLUP(nullable active)上NOT相关COUNT；新增外层COALESCE(id,0)的ROLLUP标量仍0A000，不能误以省略键为空匹配。原直接/右侧计算键、基数错误及权限检查全部保留。

Python语法、219文件模块边界与diff检查通过。无新wire/Worker/master/core变化，仅模块构建及此入口，无全量/恢复/性能验证。多键严格比较/CUBE、空外层与更多类型、非NULL传播外层键、非等值/可失败需求及持久重放继续待补，不把结构子集视为所有表达式。未推送，总目标保持开放。

<a id="distinct-scalar-cardinality-f29"></a>
## F29：相关标量 DISTINCT 的 NULL 行基数

基线10071df。原标量distinctClause统一门禁，本批允许无DISTINCT ON/原聚合/GROUP BY/HAVING及无LIMIT/OFFSET的纯等值相关非聚合标量。候选值仍MIN/BOOL_OR，但基数以COUNT(DISTINCT value)计非NULL去重值，并以COUNT(*)>COUNT(value)判断NULL行；有NULL且有非NULL直接给基数2，有NULL无非NULL为1，无NULL用真实去重计数。COUNT不忽略NULL行语义，不对值做哨兵替换或隐式文本转换；最终仍由v58按需求值守卫决定是否报错。

增加scalar_count helper生成正常PG COUNT/Aggref及DISTINCT排序/相等元数据，复用既有聚合和类型转换。原多行非DISTINCT错误保持；DISTINCT ON/有界右源及可失败表达式继续门禁，无新wire/Worker/master/core。首轮编译有Expr*到Node*指针警告，显式转换后batch-f29-final-build.log模块构建无新增警告，未用警告版本运行验收。

batch-f29-distinct-scalar.log通过，runs/pg-resident-6_yo77ay/expression-exists-acceptance.json实际74条独立PG结果、7条门禁及7条基数错误。新增重复整数、重复NULL、重复TEXT的DISTINCT标量（含外层无匹配）；NULL与0并存的DISTINCT结果仍与PG21000对照并核对远端XX000多行错误。Python语法、219文件模块边界及diff检查通过。

只构建模块及该入口，无全量/恢复/性能重跑。更多类型/精度、组后DISTINCT与汇总组、CASE及有限消费者的新DISTINCT图组合、DISTINCT ON与持久重放未由本批新增证明，继续推进。未推送，总目标保持开放。

<a id="equivalent-distinct-on-f30"></a>
## F30：与唯一输出相同的 DISTINCT ON 键

基线afbf286。相关标量DISTINCT ON原来统一门禁；如果全部去重键的target表达式均与唯一可见输出结构相同，每个键组内选择哪一行都输出同一值，行集等价普通DISTINCT。本批在原纯度证明前只复制并清除该形状的hasDistinctOn标记，再沿F29去重基数。不同键/输出仍保持门禁，不把ORDER选首行偷换为MIN，LIMIT/OFFSET和原聚合/显式分组边界不扩大。无新wire/Worker/master/core变化。

batch-f30-build.log模块构建通过；batch-f30-distinct-on.log通过，runs/pg-resident-c6fm5cu5/expression-exists-acceptance.json实际78条独立PG结果、8条门禁及8条基数错误。新增DISTINCT ON整数、重复NULL、重复TEXT（保留次级ORDER表达式）以及TIMESTAMP普通DISTINCT；NULL与0两种输出的DISTINCT ON仍对照PG21000/远端XX000多行错误。键为id却输出label的ORDER选行查询仍0A000，原SQL未改。Python语法、219文件模块边界、diff检查通过。

只构建模块并跑该入口，无全量/恢复/性能重跑。不同键输出的DISTINCT ON、排序选择/有界右源、更多日期精度/汇总组合与持久重放继续待补，不把等价子集当作一般DISTINCT ON完成。未推送，总目标保持开放。

<a id="series-control-arguments-h5"></a>
## H5：整数 generate_series 的纯控制参数

基线e2decad。当前IntegerSeries v63只接受已绑定Integer/Null，PG准入也仅字面量/Param/无损扩宽；CASE/COALESCE即使无行引用也拒绝。本批增加无行引用、无算术的CASE/COALESCE、NULL判断准入；C++在绑定后按CASE条件/COALESCE需求选择字面值，支持BooleanLiteral/NULL条件及原无损CAST，最终仍构造同类型Integer/Null三参数节点。未调用PG eval_const_expressions或PG Executor，公共校验器未放松、版本仍63，Worker/master不变。LATERAL字段、窄化、一般算术/函数/简单CASE等仍门禁。

batch-h5-build.log cspark/cspark_pg构建通过；batch-h5-series-expressions.log通过，runs/pg-resident-l75bc_5m/expression-exists-acceptance.json共83条独立PG结果、原8条门禁与8条基数错误。新增force_generic_plan PREPARE的五组CASE/COALESCE外部参数：默认1/3、显式范围、方向空集、选中NULL输出空集、NULL布尔条件和WITH ORDINALITY。原查询无改写删减，CASE选择只在C++完成。pg_adapter_test重新链接后batch-h5-adapter.log 1/1（0.46秒）；Python语法、219文件模块边界及diff检查通过。

按加速要求不重复原integer-series大入口/停PG恢复或全量回归；复用未改v63字面值执行/协议证据，不宣称本批新绑定图已重放。更复杂条件/算术参数、SRF zip/目标列表、时间序列、LATERAL和错误求值域仍待补；继续系统目标，未推送。

<a id="series-boolean-conditions-h6"></a>
## H6：整数序列参数的比较与三值布尔条件

基线1e4c69b。H5只能以Boolean Param/NULL判断选择CASE，不能按参数大小选正负步长。本批PG准入仅扩展pg_catalog六种比较（参数类型限整数/BOOLEAN）及BoolExpr；C++字面值选择器支持Compare、AND/OR、NOT，显式保持UNKNOWN：NULL比较返回NULL，AND遇false为false、OR遇true为true，其余含NULL为UNKNOWN，CASE只选true分支。没有整数算术、文本排序规则、窄化或一般函数求值；仍是绑定后折成v63字面值，不在协议/Worker增加第二套表达式执行。

batch-h6-build.log cspark/cspark_pg构建通过；batch-h6-conditions.log通过，runs/pg-resident-2m8vqmx3/expression-exists-acceptance.json实际89条独立PG结果、原8条门禁及8条基数错误。新增force_generic_plan六组整数比较方向、布尔true/false/NULL、NOT及AND/OR、NULL端点与WITH ORDINALITY；原H5及子查询/组合证据保留。pg_adapter_test重新链接，batch-h6-adapter.log 1/1（0.74秒）；Python语法、219文件模块边界、diff检查通过。

仅构建与此入口/聚焦适配器测试，无全量/恢复/性能重跑。复用未改v63字面值校验及Worker证据，不声称所有复杂参数或新图已恢复。简单CASE、BooleanTest、算术/错误需求、SRF zip/目标与LATERAL、其他返回类型仍待系统推进。未推送，总目标保持开放。

<a id="series-simple-case-h7"></a>
## H7：序列参数的简单 CASE 与 BOOLEAN 测试

基线e1ea15e。H5只接搜索CASE、H6仍拒绝BooleanTest。本批简单CASE先验证测试实参与各WHEN/结果为既有纯控制表达式，CaseTestExpr继续由原owned_expr的case_argument绑定成比较；不另造CASE规划。BooleanTest沿原BOOLEAN转换（NULL测试或distinct_from/NOT），C++绑定选择器增加BOOLEAN distinct_from，NULL与false/true可区分、返回非NULL布尔。最后仍仅保存v63 Integer/Null字面值，SQL重载/权限和完整参数树纯度保持。

batch-h7-build.log cspark/cspark_pg构建通过；batch-h7-case-tests.log通过，runs/pg-resident-g0bgfok9/expression-exists-acceptance.json实际95条独立PG结果、原8条门禁及8条基数错误。新增force_generic_plan六组简单BOOLEAN CASE、IS TRUE/FALSE/UNKNOWN/NOT FALSE、TRUE/FALSE/NULL条件、NULL端点、默认分支及WITH ORDINALITY。pg_adapter_test重新链接，batch-h7-adapter.log 1/1通过；Python语法、219文件模块边界及diff检查通过。

只构建及此入口/适配器聚焦测试，未跑全量/恢复/性能；公共图/Worker未改，复用原v63执行证据，不宣称新绑定图已重放。文本简单CASE/排序规则、一般函数/算术与错误需求、LATERAL、目标SRF/zip和其他序列类型仍待补齐。未推送，总目标保持开放。

<a id="series-extrema-nullif-h8"></a>
## H8：整数序列范围钳制与 NULLIF 步长

基线0a06862。序列参数中的GREATEST/LEAST与NULLIF没有失败算术需求，可在既有纯字面值绑定内闭环。本批PG准入限INT2/4/8的MinMaxExpr/NullIfExpr，参数树仍递归校验；C++选择器以有符号整数直接比较、GREATEST/LEAST忽略NULL且全NULL返回NULL，NULLIF两非NULL值相等时返回NULL，否则原第一值。NULLIF(step,0)的NULL沿序列严格参数规则产生空集，不把它当非NULL零步长错误。公共保存图仍v63三字面值，未放松协议校验/Worker或引入PG求值。

当前一般算术参数不能仅删除前端门禁：local_plan.cpp integer_series_cardinality和v63校验都要求Integer/Null，提前绑定可失败算术会错过LIMIT 0需求边界。该项是后续表达式初始化/错误时机实现问题，本批不以安全控制子集代替它，也不列作用户架构决策阻塞。

batch-h8-build.log cspark/cspark_pg构建通过；batch-h8-clamp.log通过，runs/pg-resident-66c4uwfy/expression-exists-acceptance.json实际100条独立PG结果、原8条门禁及8条基数错误。新增force_generic_plan五组负输入钳制、NULL端点候选值、NULLIF零/NULL步长空集和负步长，均带ordinality。pg_adapter_test重新链接，batch-h8-adapter.log 1/1（0.63秒）；Python语法、219文件模块边界及diff检查通过。

按加速要求无全量/恢复/性能重跑，复用未改v63字面值执行证据。一般算术/类型转换错误、LATERAL、目标SRF/zip、时间序列及持久重放继续待补。未推送，总目标保持开放。

<a id="standalone-target-series-h9"></a>
## H9：独立单目标整数 SRF

基线251dfce。SELECT generate_series(1,3)原走ProjectSet门禁。没有FROM/rtable/CTE、聚合/窗口/分组/HAVING/子链接/集合，且targetList唯一项恰为整数生成器时，原查询有一个标量种子；本批prepare把目标call保留到正常RTE_FUNCTION/RangeTblFunction，目标改为其同类型Var，沿原FunctionScan/v63关系执行。WHERE仅无条件或Const，避免将每个种子一次的volatile过滤变为每生成行过滤。原输出名/排序引用/LIMIT保留，原函数权限元数据在prepare前检查收集。多目标/输入行扩展/一般ProjectSet/zip与非恒定WHERE不因此开放。

初轮编译Expr*赋Node*警告已补显式转换，batch-h9-final-build.log模块构建无新增警告；未用初轮制品验收。batch-h9-target-series.log通过，runs/pg-resident-84d33xr4/expression-exists-acceptance.json实际105条独立PG结果、原8条门禁及8条基数错误。新增原独立SELECT、输出倒序LIMIT 2、零步长LIMIT 0/WHERE false不执行、force_generic_plan目标序列COALESCE参数。integer-series旧门禁的同一SELECT SQL转入该入口正结果列表，未删除查询或改变断言来掩盖失败。

Python语法、219文件模块边界和diff检查通过。仅PG转换模块变化，复用未改C++ v63执行/Worker与原pg_adapter证据，无新增协议、全量/恢复/性能重跑；原integer-series恢复大入口未重复。目标SQL的新图权限撤销/持久重放、其他类型、输入行SRF/zip、算术需求和LATERAL仍待补齐。未推送，总目标保持开放。

<a id="target-series-companions-h10"></a>
## H10：独立目标整数 SRF 的纯伴随列

基线15c93f4。H9只接唯一targetList项，SELECT常量,generate_series本可在同一标量种子上展开却仍拒绝。本批要求全targetList只有一个直接整数生成器，其余表达式经既有纯字面值/参数控制树证明，无嵌套set-returning表达式；只替换生成器为既有FunctionScan Var，其他输出名/类型/排序引用保持。纯伴随值可在生成行投影而不改变结果/错误边界；不放开volatile/可失败表达式、多个生成器、输入关系/CTE、聚合窗口或非恒定WHERE。无新wire/C++/Worker/master/core变化。

batch-h10-build.log模块构建通过；batch-h10-companions.log通过，runs/pg-resident-83wy2ab2/expression-exists-acceptance.json实际111条独立PG结果、原8条门禁及8条基数错误。新增TEXT常量+生成列+NULL BIGINT、按第二列倒序LIMIT、零步长LIMIT 0、force_generic_plan CASE/COALESCE伴随参数的true/false/NULL三组。原H9单目标、参数表达式与标量组合证据继续通过。Python语法、219文件模块边界及diff检查通过。

仅模块构建及此入口，复用未改v63执行与C++适配器证据，无全量/恢复/性能重跑。更复杂目标SRF表达式、输入行展开、zip、可失败伴随值、LATERAL及新图权限撤销/恢复仍待补齐；未推送，总目标保持开放。

<a id="input-target-series-h11"></a>
## H11：纯输入上的行独立目标整数 SRF

基线494031b。目标生成器不引用输入字段且参数已是纯可绑定树时，可沿既有序列关系与cross product展开每个输入行；但若步长会失败，提前建立序列可能在原ProjectSet无输入时错误。本批仅接默认步长或无损扩宽后的固定非零/NULL步长，对输入关系/过滤/伴随目标全树做原纯度证明（证明副本将SRF目标换常量、忽略外层LIMIT/OFFSET而非修改SQL），再追加RTE_FUNCTION及fromlist引用，原字段身份/权限和排序目标保持。现有输入rtable不重置，生成器Var指向新索引；多个SRF、输入相关LATERAL及失败需求仍门禁。

batch-h11-build.log模块构建通过；batch-h11-input-series.log通过，runs/pg-resident-8513m2n5/expression-exists-acceptance.json实际116条独立PG结果、原8条门禁与8条基数错误。新增原extension-assessment的SELECT id,generate_series(1,3) WHERE id=0转正（同SQL移入supported列表）、降序与NULL伴随label、空输入、NULL端点和排序LIMIT/OFFSET。Python语法、219文件模块边界及diff检查通过。

无新wire/C++/Worker/master/core改动，仅模块与此入口，复用既有v63关系/Join及C++适配器证据，未跑全量/恢复/性能或原extension-assessment大入口。动态/零步长在输入空域的按需初始化、可失败输入、CTE/聚合窗口种子、zip和LATERAL仍待补，不将安全cross product子集称作一般ProjectSet实现。未推送，总目标保持开放。

<a id="target-series-distinct-phase-h12"></a>
## H12：目标 SRF 与 DISTINCT ON 的真实先后边界

基线f127d13。新增SELECT DISTINCT ON(tag) 7 AS tag,generate_series(1,3) AS value ORDER BY tag发现cspark 1行、独立PG 3行，batch-h12-distinct-audit.log保留失败。固定PG17.4 planner.c make_sort_input_target以SRF是否属于sortgroupref列决定是否推迟；H9–H11统一cross product放在DISTINCT ON之前，对未参与排序/去重的SRF错误缩小行域。

本批对于hasDistinctOn且目标生成器无ressortgroupref的纯安全形状，保留原种子Query（生成器位置仅作NULL占位，不参与键），其原DISTINCT ON/ORDER/输入/过滤及权限元数据完整留在RTE_SUBQUERY；外层伴随表达式改为种子输出Var，LIMIT/OFFSET保留在外层，之后才追加序列关系。若生成值参与排序/去重则不包种子，沿原先展开再去重。种子目标可包含原resjunk排序输出，字段索引和类型逐项保留；正常递归scope验证仍检查种子权限，不跳过校验。该阶段形状的步长也要求固定安全，避免空种子下提前零步长错误。无新wire/C++/Worker/master/core。

batch-h12-build.log模块构建通过；batch-h12-fixed.log通过，runs/pg-resident-tjq95sbo/expression-exists-acceptance.json实际120条独立PG结果、原8条门禁及8条基数错误。原1/3行SQL完整保留且修复为3行，新增有输入的nullable active DISTINCT ON先选id再展开、生成值参与ORDER时展开后选行、普通DISTINCT展开后行集。Python语法、219文件模块边界及diff检查通过。

仅模块构建和此入口，无全量/恢复/性能重跑；未将新种子图声称已停PG恢复或单独撤权验证。更复杂LIMIT/HAVING/CTE种子、动态步长空域需求、多SRF zip及LATERAL仍待补齐；失败是本目标推进中真实转换语义缺陷，不标作环境问题。未推送，总目标保持开放。

<a id="cte-target-series-h13"></a>
## H13：目标整数 SRF 的非递归 CTE 输入

基线de856e1。H11统一拒绝cteList，但原纯度检查已能按词法所属解析非递归CTE及共享来源。本批允许有实际输入的纯CTE查询进入单目标展开，显式拒绝hasRecursive/hasModifyingCTE；无输入却带CTE列表的种子仍不开放。DISTINCT ON推迟SRF时，将原CTE列表完整留在seed副本并清空外层列表，避免同名CTE双份所属域；seed内cte引用与原rtable/权限元数据保持，不手工猜来源或解除MATERIALIZED共享。

batch-h13-build.log模块构建通过；batch-h13-cte-input.log通过，runs/pg-resident-n6zvgjec/expression-exists-acceptance.json实际125条独立PG结果、原8条门禁与8条基数错误。新增内联CTE、MATERIALIZED CTE的nullable label、同一共享CTE自JOIN、CTE DISTINCT ON种子先选行再展开、空CTE输入。Python语法、219文件模块边界与diff检查通过。

无新wire/C++/Worker/master/core变化，仅模块及此入口，复用既有共享CTE/Join和v63执行证据，不重复全量/恢复/性能或大扩展入口。递归/写入CTE、更多跨层CTE/参数需求、动态步长、聚合窗口种子、多SRF zip与LATERAL及新图撤权/持久恢复仍待补齐；未推送，总目标保持开放。

<a id="aggregate-target-series-h14"></a>
## H14：聚合结果行上的目标整数 SRF

基线26a316e。GROUP BY/聚合/HAVING必须先于目标SRF，不能复用H11对输入行直接cross product。本批对既有纯度白名单内的聚合种子保留原Query聚合/分组/HAVING于RTE_SUBQUERY，外层将伴随聚合结果改为Var并清除hasAggs/groupClause/havingQual，再展开序列。LIMIT/OFFSET仍在外层。普通DISTINCT及SRF参与排序的DISTINCT ON在外层保留；仅H12已证明需推迟SRF的DISTINCT ON留在种子内，其余种子去重/排序清除，避免误改先后行域。COUNT/MIN/MAX纯度证明不扩大到可能溢出的SUM等，可失败步长和GROUPING SETS/窗口仍门禁。

batch-h14-build.log模块构建通过；batch-h14-aggregate-seed.log通过，runs/pg-resident-aaq_2a7v/expression-exists-acceptance.json实际130条独立PG结果、原8条门禁与8条基数错误。新增COUNT全局种子、nullable active GROUP BY/HAVING/MIN、空输入COUNT=0仍展开两行、空显式分组不展开、普通DISTINCT对多个相同聚合结果在展开后去重。原CTE及DISTINCT ON相反阶段结果继续保持。

Python语法、219文件模块边界与diff检查通过；验收后仅源码注释与文档修改，未重复构建相同功能制品。无新wire/C++/Worker/master/core，复用既有聚合/Join/v63执行证据，无全量/恢复/性能重跑。GROUPING SETS、窗口种子、可失败聚合/动态步长、新种子图权限撤销/恢复仍待补；未推送，总目标保持开放。

<a id="grouping-target-series-h15"></a>
## H15：汇总集合种子与序列推导模式修复

基线5cea952。本批将ROLLUP/CUBE/GROUPING SETS留在种子内，外层清除groupingSets再展开序列；实际表达式纯度及安全步长规则保持，未放松协议。固定PG17.4 nodeFuncs.c明确groupingSets仅为ressortgrouprefs元数据，query_tree_walker不遍历它，实际键/聚合/HAVING仍由原树检查覆盖。

首轮batch-h15-grouping-seed.log失败：ROLLUP汇总行错误GROUPING=0，排序后COUNT23对上预期明细COUNT4。追加独立grouping-series入口，同一五条SQL列表也保留在pg_expression_exists中；batch-h15-focused-before.log再次复现。runs/pg-resident-fh295ayg/grouping-series.bound及临时PG计划日志证明公开GroupingSets节点已含正确集合/分组函数，但其后Project将GROUPING换成字面值0。根因为C++ IntegerSeries输出Schema调用infer后未恢复inferring_，污染后续表达式绑定。修复为按原VALUES/Input模式保存/恢复状态，未跳过验证、猜字段或替换错误结果。

batch-h15-fixed-build.log cspark/cspark_pg构建通过；batch-h15-focused-fixed.log通过，runs/pg-resident-kc9bmaxq/grouping-series-acceptance.json实际五条独立PG结果：ROLLUP标记与计数、双键CUBE、空输入汇总组、重复GROUPING SETS、GROUPING/COUNT HAVING。最终grouping-series.bound保留实际图；临时debug_print_plan已移除。pg_adapter_test重新链接，batch-h15-adapter.log 1/1（0.34秒）；Python语法、219文件模块边界与diff检查通过。

按加速要求本批改用这五条独立专项，不再重跑原130条入口；不将其宣称为当前135条全通过。无全量/恢复/性能重跑，新汇总图尚未停PG恢复。剩余窗口种子、多SRF/zip、LATERAL及动态失败需求继续推进，未推送。

同步核对本地main已到ba53a9b，较本分支多6个提交（Exchange复用及文档职责重组），本批功能基线仍5cea952，不把新main源验证视为已合入。下一批需先整合main并按新文档位置维护当前能力；总目标保持开放。

<a id="main-refresh-a2"></a>
## A2：同步 main Exchange 复用与文档职责重组

本分支基线365b9ce，同步本地main ba53a9b的6个提交：8629f10/79a8c43/9f56c57的Exchange等价生产者复用、属性provenance及单键Hash沿用，另三个为交付/文档整理。保留SQL分支v66、LIMIT 0需求降低、VALUES/窗口/标量与目标SRF实现；运行源码自动合并，唯一测试源码冲突是typed_execution_test两侧独立新增块，完整保留VALUES及输入VALUES场景、Exchange/Hash场景和--exchange-reuse-only早退边界，没有删除断言。

文档沿main新职责：总体设计保持简明，分支37组SQL详细契约迁到reference/sql-foundations.md；能力矩阵移到development/capabilities.md，当前最高LocalPlan66；协议v59–66补充保留在reference/protocols/task.md；新的PG inline-only安装/签名要求保留在部署指南。旧frontend入口删除、历史快照按main基线保留，当前支持不由快照定义。修复迁移引用及过期最高版本/窗口FILTER描述，原SQL任务和固定证据不丢弃。

batch-a-main-refresh-build.log构建cspark/cspark_pg/pg_adapter_test/typed_execution_test通过；模块边界220个源码/头文件。注册预览batch-a-main-all-registration.log为101项，未修改注册或层级。batch-a-main-core.log 2/2（pg_adapter/module_boundaries）通过。batch-a-main-exchange.log直接运行typed_execution_test --exchange-reuse-only通过，覆盖保留的VALUES及输入VALUES块、Hash/Broadcast复用、Schema/字段/provenance/谓词围栏、保存DAG和链式Join单键分布/NULL袋结果；不是完整typed_execution。

batch-a-main-sql.log通过，runs/pg-resident-aldleq_x/expression-exists-acceptance.json实际135条独立PG结果、8条门禁及8条标量基数错误，包括H15汇总种子与前序窗口/子查询/序列组合。仅对应这个合并制品的所选范围；按用户加速要求未跑全仓CTest、原TPC-DS、恢复矩阵/性能，原M1环境/期限故障不据此关闭。固定PG17.4 inline-only依赖和DuckDB1.4.3未升级，旧部署/日志保留。

batch-a-main-doc-links.json记录文档检查：非制品文件和锚点断链均0；82个历史runs引用在本worktree不可用，保留真实路径且不补造证据，不据此断言原位置制品已删除。git diff --check和全部冲突标记检查通过。只合入当前SQL工作分支，未推送、未改变main分支指针；系统补齐总目标继续开放。

<a id="lag-prefix-w1"></a>
## W1：LAG/LEAD value/default 的有限前缀需求

基线5030f41，返回原窗口能力目标。独立window-prefix场景复现LAG(CAST(100.0/(22-id) AS INTEGER),0,-9) ORDER BY id LIMIT 2被未请求id=22的Infinity→INT32错误提前终止，batch-d2-before.log保留原SQL/失败；独立PG正常两行。原因是Worker已有limit_window_evaluation只识别cspark_ntile/cspark_frame_aggregate，延迟LAG/LEAD的CASE投影没有标记。

本批为原value/default按需CASE结果加任务私有cspark_offset_value身份回调，沿已有checked_window_result引用原值，NULL handling与可失败标记保持；有限消费者识别该投影后，仍在完整定位Window上方、结果表达式下方取匹配顺序的OFFSET+LIMIT前缀。不能截掉窗口分区输入，目标行可超出请求前缀；排序依赖窗口结果或顺序不匹配时仍需完整结果域。无新公共表达式、wire字段/版本、master规划或PG旁路。

batch-w1-build.log构建cspark/cspark_pg通过；batch-w1-prefix.log通过，runs/pg-resident-k_gpurue/window-prefix-acceptance.json实际三条独立PG结果（LAG value、LEAD value+OFFSET、LEAD default后续未请求错误）及一条反向排序必须错误，PG22012/远端XX000按实际记录。worker_local_plan_test重新链接，batch-w1-worker.log 1/1（9.15秒）通过。Python语法、220文件模块边界与diff检查通过。

新增独立pg_window_prefix，不重复大lazy-offset入口；CMake配置及batch-w1-registration.json确认当前102项、该入口正确命令/标签和非private路径。未跑全仓/恢复/性能；可失败offset自身、分区/Filter行掩码、复杂多Window/共享消费及SQLSTATE映射继续缺口，不将value/default同序前缀当作一般窗口需求完成。未推送，总目标保持开放。

<a id="frame-value-prefix-w2"></a>
## W2：帧取值函数的有限前缀 value 需求

基线fa89c58。FIRST_VALUE的当前行帧+LIMIT 2仍由未请求末行value中的Infinity→INT32错误提前终止，batch-w2-before.log保留原SQL；独立PG正常结果。与W1同因，已有按选中帧行延迟的CASE结果缺少前缀识别。本批任务私有cspark_frame_value身份回调保留该投影，沿现有limit_window_evaluation在完整原生帧选择之后、value表达式之前取同序无分区OFFSET+LIMIT前缀。Frame/EXCLUDE、存在性/NULL保护和公开Schema不变，无新wire/版本或master/PG执行路径。

batch-w2-build.log cspark/cspark_pg构建通过；注册pg_window_prefix的batch-w2-prefix.log通过（10.06秒），完整stdout保留batch-w2-prefix-details.log，runs/pg-resident-z0ig9sti/window-prefix-acceptance.json实际六条独立PG结果及一条反向排序错误：前三条LAG/LEAD继续，新增FIRST当前行帧、LAST移动帧+OFFSET、NTH固定索引1的value延迟。反向排序依旧需要完整域错误，PG22012/远端XX000按实际记录。worker_local_plan_test重新链接，batch-w2-worker.log 1/1（9.04秒）。Python语法、220文件模块边界与diff检查通过。

只跑该注册入口及受影响Worker core，无全量/恢复/性能重跑；当前注册仍102项。可失败NTH索引本身仍处于原生窗口参数求值，不能据value前缀修复声称index的有限需求正确；分区/Filter掩码、多窗口共享/重排及新图持久恢复继续待补。未推送，总目标保持开放。

<a id="nth-index-demand-w3"></a>
## W3：动态 NTH 索引的当前请求行求值

基线05ccdcc。batch-w3-before.log在原pg_window_prefix内复现未请求id=22的动态NTH索引0提前错误。固定PG17.4 windowfuncs.c先WinGetFuncArgCurrent(index)，NULL直接NULL，非正值22016，然后WinGetFuncArgInFrame(value)。本批对非安全固定NTH索引，原生LIST窗口仅收集按原帧/排序/EXCLUDE选择的原始字段；索引移到当前请求行投影，回调先检NULL/正数/越界，再对选中原始行执行value。固定安全正索引与NULL索引保留原生路径，空原帧屏蔽继续复用原empty_frame证明。任务私有FrameValueData保留自有表达式副本/原始字段类型，结果在复用执行器前复制，无新wire或规划系统。

batch-w3-build.log cspark/cspark_pg构建通过；batch-w3-prefix.log注册专项通过（12.90秒），详情batch-w3-prefix-details.log，runs/pg-resident-tq7n5ab2/window-prefix-acceptance.json实际十条独立PG结果及两条错误边界。新增未请求索引0/除零、NULL索引保护失败value、GROUPS/EXCLUDE空帧，且请求行索引0即便空帧也须PG22016/远端XX000。原LAG/LEAD与帧value前缀/反序错误保留。worker_local_plan_test重新链接后batch-w3-worker.log 1/1（9.39秒），Python语法、220文件模块边界与diff检查通过。

仅该专项和受影响Worker core，注册仍102项，无全量/恢复/性能重跑。分区/Filter有限需求、复杂RANGE错误优先顺序、可失败LAG/LEAD offset、新图持久恢复与大分区LIST内存边界未完整验证；本实现关注正确性，不宣称性能优化。未推送，总目标保持开放。下一步按用户最新收口要求审计原八项并固定剩余主路径，不把每个新边界升级为当前必做项。


## M1：LAG/LEAD 可失败 offset 的当前行需求

基线 `8c3206b`，修复收口审计 `2e0a44f` 的两个提前报错探针。Worker 在完整原始分区 LIST 与 ROW_NUMBER 之上，对请求行依次计算 offset、目标 value 或越界 default；NULL offset 不求另外两个参数。只对可失败 offset 选择新私有回调，复用现有 deferred projection 标记及同序无分区 OFFSET+LIMIT 需求裁剪，不增加公共协议或 PG 执行路径。原有安全偏移实现保留。

验证：`batch-m1-build.log` 构建 cspark/cspark_pg；`batch-m1-prefix.log` 与 `runs/pg-resident-uk96qegp/window-prefix-acceptance.json` 为 15 条独立 PG 结果及 3 条错误（排序需求、NTH 非正索引、请求行 offset 错误）。包含未请求行错误、OFFSET、NULL、零/负偏移、越界 default 与目标 value 需求。Worker 测试先重链接最终制品，再执行 `batch-m1-worker.log`；模块边界、Python 编译与 diff 检查。未重跑全量 CTest/恢复；Filter/分区有限消费者、一般共享排序和错误 SQLSTATE 对齐仍未宣称完成。实现使用完整分区原始行，未做性能优化或容量证明。


## M2：纯关联 IN/ANY/ALL

基线 `c8874c5`。`plan_adapter.c::decorrelate_quantified` 将纯单列严格比较降低到三条现有相关 EXISTS 与 BOOLEAN CASE：比较成立、当前关联关系内NULL、当前关联关系存在行；外层NULL及空集单独处理，ALL使用比较否定符的ANY取反。既有纯度、相关表达式和MarkJoin转换负责后续证明，没有直接放开参数化SubPlan，也没有PG业务执行或新增公共版本。组后消费者、聚合/窗口/有限子查询、多层子链接及可失败RHS不在本批放开。

证据：`batch-m2-build.log`；`batch-m2-audit.log` / `runs/pg-resident-5mg91t1c/closeout-audit.json` 确认原关联ANY/ALL探针通过，M1两项及多层EXISTS保持通过，M3/M4三项仍拒绝。`batch-m2-quantified.log` / `runs/pg-resident-xszful2_/correlated-quantified-acceptance.json` 共14条独立PG对照，含六类比较、IN/NOT IN、当前关联组NULL、NULL外键/操作数、空集、重复、局部过滤和WHERE/IS UNKNOWN。`batch-m2-existing.log` / `runs/pg-resident-cuz1qb77/quantified-subquery-acceptance.json` 既有115条非关联量化比较检查通过（该专项使用DuckDB oracle，不能称为独立PG对照）。`batch-m2-adapter.log` 适配器/模块2/2；Python编译与diff检查通过。未运行完整CTest/恢复/容量验证，其他边界保持收口审计所列限制。


## M3：两层相关标量生产者

基线 `dba59de`。原 prepare_query 先去关联外层再准备词法子查询，且残留 hasSubLinks 标记使已可降低的内层纯聚合阻塞外层。调整为先准备词法子查询，再从当前表达式树刷新本层标记并去关联；RTE/CTE子关系仍自行拥有状态。未转换SubLink和可失败标量守卫仍受原门禁，不删验证或引入Apply。

构建 `batch-m3-build.log`；`batch-m3-audit.log` / `runs/pg-resident-39900wc6/closeout-audit.json` 原嵌套标量探针通过（M1/M2/嵌套EXISTS保持通过，M4两项仍拒绝）。`batch-m3-nested.log` / `runs/pg-resident-gll3lydi/nested-scalar-acceptance.json` 六条独立PG结果加一条外层多行错误，含MAX/COUNT空输入、NULL/重复、CTE、COALESCE与有限输出；基数错误仍为远端XX000，对照PG21000。`batch-m3-combinations.log` / `runs/pg-resident-6n3ief04/expression-exists-acceptance.json` 既有纯表达式相关/组合专项通过，实际条目见制品；`batch-m3-adapter.log` 适配器/模块2/2，Python编译与diff检查通过。未重跑完整CTest/恢复；任意深度、直接跨层相关和一般可失败嵌套生产者仍未证明。


## M4：UUID/bytea 标量类型贯通

基线 `0f1d13d`。源码定位PG缺少MIN(uuid/bytea)候选聚合签名，导致普通标量去关联提前返回；不是基础类型或DuckDB执行不支持。固定PG17.4 `src/include/catalog/pg_aggregate.dat:665` 的any_value(anyelement)提供候选签名，owned转换对UUID/bytea降低为MIN。COUNT与既有守卫保留基数约束，普通整数/BOOLEAN仍使用原MIN/BOOL_OR；公共协议不变，PG不执行业务聚合。

`batch-m4-build.log` 构建；`batch-m4-audit.log` / `runs/pg-resident-03oc6ruw/closeout-audit.json` 八个固定诊断探针全部匹配。`batch-m4-types.log` / `runs/pg-resident-t6i7d0ne/typed-scalar-acceptance.json` 八条独立PG结果加两条基数错误，覆盖非NULL UUID与bytea字节值、类型NULL、无匹配、NULL键、DISTINCT重复、CTE与GROUP BY；多行仍远端XX000，对照PG21000。`batch-m4-adapter.log` 适配器/模块2/2，Python编译、diff检查通过。M3最终制品已验的135条组合结果/8门禁/8基数错误作为未改变原类型候选路径的既有证据，不宣称对本制品重新执行；未重跑全量/恢复/容量。


## 原八项证据复核与最终四组验收

固定制品793b9db，工作区干净。`runs/sql-foundations/final-acceptance/manifest.json` 记录四条实际resident命令结果及各自日志/产物：window-prefix 15结果+3错误，correlated-quantified 14结果，nested-scalar 6结果+1错误，typed-scalar 8结果+2错误；合计43条独立PG结果和6条错误边界，四组均exit0，耗时11.48/18.67/12.52/14.41秒。源码/制品在这四组期间没有变化。`closeout-registration.log` 仅为102项注册预览，不是102项执行通过。

`evidence-index.json` 从当前worktree读取原八项代表性历史JSON并记录SHA256、数组条目数及historical标志，无缺失；不把历史pending/gate当作当前未实现结论，也不把该索引当作本制品全域验收。原来的M1广域RPC/容量超时未关闭。复核发现本地main现为e230bbf，而本分支合入的是ba53a9b；新Q14/Q64优化批次未纳入此次SQL制品，避免未验组合或扩大为性能工作。下一步仍按收口审计中的实现限制与契约讨论分列推进；目标未标complete/blocked，未推送。


## 有限 Filter 窗口需求：真实错误复现与临时准入修复

基线8f7ad33。`runs/pg-resident-7jpg6g_k/window-consumer-audit.json` / `runs/sql-foundations/window-consumer-audit.log` 新增三条独立PG诊断。filtered_stop：PG返回(1,1)，C++却对未需求id22的offset除零报错；filtered_skipped_error：PG对扫描后被Filter丢弃的id0报22012，C++却返回(1,-1)，属于错误的成功结果。partitioned_stop使用外层不同NULL排序，PG与C++都报错，只有远端错误映射不同，不能拿它证明分区需求缺陷。

固定DuckDB1.4.3源包 `src/optimizer/pushdown/pushdown_projection.cpp::PushdownProjection` 只对谓词引用的投影列检查volatile，并检查谓词自身CanThrow；id谓词可越过另一列含私有offset回调的投影。简单将Filter推到延迟投影下会继续隐藏已扫描行错误；正确实现须保持扫描顺序的前缀，取够OFFSET+LIMIT匹配行后才停止，且前缀内丢弃行的窗口错误仍可见。

先补GraphAdapter缺失的有限filtered deferred-window校验，拒绝该未证明形状，避免继续返回错误成功。此为临时正确性准入修复，不算Filter能力实现或总目标完成；后续仍需上述需求边界实现，不以门禁替代交付。诊断入口--case window-consumer-audit保留独立PG期望并断言两条filtered语句明确0A000，分区案例只记录，不假称结果通过。构建/校验日志filtered-window-validation-build.log、filtered-window-validation.log。未重跑全量或恢复。


## 纯Filter有限窗口的扫描前缀闭环

基线1e2cc33。前端逐层替换投影字段，证明谓词为原始输入上的不可失败表达式、无分区且同序（当前显式排序证明限直接字段），保留窗口输出依赖/可失败谓词等门禁。Worker在完整原生窗口上增加私有COUNT(*) FILTER的“当前行之前”累积数，保留匹配计数<OFFSET+LIMIT的扫描前缀；依赖identity阻止Filter下推跨过延迟行求值。前缀内被丢弃行错误仍可见，后续未请求行不求值，帧/分区完整。Worker复核原生绑定形状/谓词纯度，证明不一致时错误，不静默退回旧错误路径。无新公共版本或PG执行系统；NTILE/聚合、分区、不同排序和输出依赖/可失败Filter未一并放开。

最终构建filtered-prefix-final-build.log。首次修复诊断 `runs/pg-resident-74__vf_7/window-consumer-audit.json` 验证两个原失败SQL分别返回正确结果和保留请求错误。最终resident `filtered-prefix-final.log` 的7条结果/2错误/1门禁通过；只追加必要跨chunk夹具后 `filtered-prefix-cross-chunk.log` / `runs/pg-resident-ki08h_ns/filtered-window-prefix-acceptance.json` 共8条独立PG结果、2条错误及输出依赖Filter门禁通过，6000行源在2048边界后取OFFSET+LIMIT，未访问5999坏行。包含LAG/LEAD、FIRST/LAST/动态NTH、NULL谓词及NULL offset保护。`filtered-prefix-existing.log` / `runs/pg-resident-8qfky8z_/window-prefix-acceptance.json` 既有15结果/3错误通过；最终已重链接worker_local_plan_test与pg_adapter_test，filtered-prefix-core.log三项3/3（11.29秒）。Python编译、模块220文件及diff检查通过。新入口手动运行，未新增CTest注册；未重跑全量/恢复/物理多机或容量，未推送。


## 纯Filter有限消费者：NTILE与聚合窗口

基线2299d73。沿上批已实现的filtered_prefix_safe证明及Worker扫描前缀/行求值依赖，允许NTILE和可失败聚合窗口使用该已证明消费者。只改变前端两处门禁条件，不删除纯度/字段/顺序/分区校验，不改变Worker或公共协议。NTILE仍只在当前行之前寻找首次非NULL桶数；聚合仍按真实帧选择参数，完整帧包含的后续坏行不能被LIMIT隐藏。

构建filtered-aggregate-build.log；filtered-aggregate-resident.log / `runs/pg-resident-6hcp1ksb/filtered-window-aggregate-acceptance.json` 六条独立PG结果、三条错误通过：NTILE后续零值不初始化、首次桶数后忽略可失败参数，SUM/COUNT运行帧、聚合FILTER与EXCLUDE空帧；NTILE初始0、扫描后丢弃行除零、完整帧后续除零分别保持PG22014/22012，远端仍XX000。filtered-aggregate-core.log适配器/模块2/2，Python编译/diff通过。Worker实现未改变，复用上批重链接后3/3及跨chunk/OFFSET证据，不重复全量或恢复；分区、不同排序和输出依赖/可失败Filter仍未由此放开，未推送。


## 分区窗口：有限消费者与Gather阶段边界

基线9b3a486。首轮仅扩Worker的分区键顺序证明及前端准入，在partition-prefix-resident.log / runs/pg-resident-t8p1d8df中仍对未请求id22报错。原因是master Hash窗口在最终全局LIMIT之前发布分区结果，不能仅改变Worker局部投影。现对独占Project/Filter/Sort通向正数有限消费者的分区偏移/取值窗口及可失败聚合，复用GatherWindowAggregate保持Single消费边界；原无有限需求与共享生产者仍Hash，不改变公共计划或引入迭代调度。Worker匹配“分区键ASC NULLS LAST+窗口键”后在完整窗口上裁剪结果前缀，纯Filter沿已有全局累计匹配数处理。前端证明字段/顺序/纯度及独占，其他分区排序、共享或复杂形状不静默放行。

partition-prefix-gather-build.log之后partition-prefix-gather.log七条PG结果和两条请求错误通过；新增双分区键与独占保护后最终partition-prefix-exclusive-build.log、partition-prefix-final-resident.log / `runs/pg-resident-1x8gv0bf/partition-window-prefix-acceptance.json` 八条独立PG结果、两条错误、不同分区NULL排序门禁通过。覆盖LAG/NTILE/SUM/COUNT/FIRST、完整分区COUNT、跨分区LIMIT、Filter/OFFSET和双键；不缩短分区总数或帧。partition-prefix-existing-filter.log既有8条纯Filter结果/2错误/门禁通过，partition-prefix-final-core.log Worker/adapter/module三项3/3；最终前端独占保护由partition-prefix-final-adapter.log再验adapter/module2/2。

新增bound_plan_test规划断言：原窗口Hash、有限独占Gather、共享仍Hash，自有BoundPlan编码不变。首次夹具遗漏format_version=5；一次修正误写graph.version导致构建失败，旧测试产物未算最终证据。已修为BoundPlan.format_version并用set-e重新构建，partition-prefix-master-corrected-build.log与partition-prefix-master-corrected.log最终1/1（3.11秒）。模块/源归属与Python编译/diff通过。未运行完整CTest/恢复/容量，Gather有集中输入资源代价，不宣称性能优化；未推送。


## 分区窗口直接LIMIT：省略外层ORDER BY

基线c8172aa。固定PG17.4 planner.c::make_pathkeys_for_window要求先PARTITION再ORDER键；parse_clause.c普通分组SortGroupClause默认升序/NULLS LAST。对直接字段分区键、独占有限消费且无显式外层排序的形状，前端允许该证明，Worker在完整窗口结果之上生成同一私有排序及前缀；有纯Filter时沿既有扫描计数。保留全分区/帧与NTILE总行数，不把内部前缀顺序发布为SQL有序性保证。已有master Gather规则不变；显式不同排序、共享和复杂分区仍未放开。

implicit-partition-build.log最终构建。第一轮implicit-partition-resident.log八条无外层排序结果通过（错误SQL当时仍有外层排序，未据此宣称无排序错误覆盖）；补齐错误夹具后implicit-partition-final.log / `runs/pg-resident-bmmshcej/implicit-partition-prefix-acceptance.json` 八条独立PG结果、两条无外层排序请求错误和一条显式不兼容NULL排序门禁通过。包含LAG/NTILE/聚合/FIRST、Filter/OFFSET、跨分区、双键与混合完整分区COUNT。implicit-partition-core.log最终重链接后的Worker/adapter/module三项3/3（10.37秒），Python编译/diff通过。master实现未改，复用上批规划1/1证据；未全量/恢复/容量，未推送。


## 直接嵌套标量的非负基数状态提升

基线347e112。普通相关标量直接返回另一个生成标量守卫时，过去因volatile/纯度门禁拒绝。现识别生成签名、派生关系.__scalar_cardinality的COALESCE零缺行形状，结构证明COUNT/非负常量/CASE/COALESCE计数非负，分离纯候选及状态。内层0先恢复类型NULL；外层MAX收集内层计数，>1合并为守卫计数2，再沿原COUNT及最终消费守卫处理。保留外层多行，未请求行和未选外层CASE不提前检查；任意未知/负数私有调用、一般内层表达式与可失败RHS仍不放行。未添加Apply/公共版本或PG执行业务计算。

nested-cardinality-build.log构建；首次nested-cardinality-resident.log六条PG结果及两条错误通过。补私有负计数调用门禁后nested-cardinality-final.log（产物见该日志首行nested-cardinality-acceptance.json）最终六条独立PG结果、两条基数错误及一条0A000门禁通过，含两层/三层直接嵌套、内外零/一/多行、NULL、LIMIT和未选外层CASE。nested-cardinality-existing.log既有内层MAX/COUNT六条结果及一条基数错误保持；nested-cardinality-core.log适配器/模块2/2。Python编译/diff通过；未重跑全量/恢复/容量，组后/一般内部表达式仍未证明，未推送。


## 直接嵌套标量：组后固定键消费

基线4ec634d。去除基数状态提取对after_group的过早排除，仍逐项证明生成守卫及非负计数，并沿既有fixed_outer_group_keys、定型后域复核和group_constant_result处理组后候选/计数。ROLLUP遗漏键按既有GROUPING选择NULL/零基数。没有删除组键证明、引入新的组语义或放开一般内部表达式。

grouped-nested-build.log构建；grouped-nested-resident.log首行产物中的grouped-nested-cardinality-acceptance.json六条独立PG结果、一条请求行基数错误通过，含GROUP BY、ROLLUP、HAVING、内外缺行/NULL、重复外层输入及LIMIT未访问错误；错误仍为远端XX000，对照PG21000。grouped-nested-core.log适配器/模块2/2，Python编译/diff通过。普通直接嵌套提升路径未改变，复用上批六结果/两错误/一门禁；未重跑全量/恢复/容量，未推送。


## 条件表达式内的嵌套标量基数域

基线86374af。lift_nested_scalar将已证明生成守卫改写为纯候选和失败状态对，并保留searched CASE条件/结果域、COALESCE的NULL后续域和AND/OR的三值短路域。NULL布尔值不能当FALSE/TRUE跳过后项；WHEN条件自身失败独立保留。最终状态仍经非负0/2计数、外层MAX和原消费守卫传播，0行候选为类型NULL。候选/状态继续整体纯度和相关组域校验；未知/负计数私有调用、简单CASE词法参数及算术失败RHS不因此放开。无公共版本/Worker/调度或PG执行路径变化。

conditional-nested-build.log构建；首轮conditional-nested-resident.log七条结果/两错误通过后，只补WHEN条件与NULL布尔边界。最终conditional-nested-final.log / `runs/pg-resident-8ajabmrw/conditional-nested-cardinality-acceptance.json` 九条独立PG结果、四条基数错误通过，含CASE未选/已选分支、WHEN自身错误、COALESCE非NULL/NULL分支、AND/OR及NULL AND、组后ROLLUP，远端XX000对照PG21000。conditional-nested-direct.log旧直接嵌套六结果/两错误/一门禁、conditional-nested-grouped.log旧组后六结果/一错误保持；conditional-nested-core.log适配器/模块2/2。Python编译/diff通过；未重跑全量/恢复/容量，未推送。


## 简单CASE的嵌套基数词法域

基线4c051e4。对CaseExpr.arg非空的简单CASE，在原CASE内改写候选参数、WHEN和结果；失败状态另建拥有同一候选参数的BOOLEAN CASE，保留CaseTestExpr词法作用域。参数自身失败先合并，WHEN失败状态选择错误状态，普通比较匹配才选择结果失败状态；前面匹配时不检查后续WHEN，NULL参数不匹配WHEN NULL。依旧只提取已证明的生成非负计数，候选和状态继续纯度/固定域校验，无公共协议/Worker或PG业务执行变更。

simple-case-nested-build.log构建；simple-case-nested-resident.log / `runs/pg-resident-m4t1twtd/simple-case-nested-acceptance.json` 六条独立PG结果、三条基数错误通过，覆盖参数/WHEN/结果分别含标量、NULL参数、先匹配跳过后续WHEN、LIMIT未访问错误及组后ROLLUP。simple-case-nested-conditional.log既有searched CASE/COALESCE/布尔短路九条PG结果、四条错误保持；simple-case-nested-core.log适配器/模块2/2。Python编译/diff通过，未重跑全量/恢复/容量；一般算术失败及谓词生产者仍受控，未推送。


## 关联IN/ANY/ALL与纯全局聚合/HAVING

基线33e5148。decorrelate_quantified对纯无显式分组的全局聚合，无HAVING按其唯一标量行作原始严格比较，ANY与ALL相同；有HAVING时先保留EXISTS结果存在性，存在才选择标量比较，空RHS分别false/true（含左值NULL），实际NULL聚合结果仍UNKNOWN。沿既有纯COUNT/MIN/MAX标量与EXISTS、固定组域转换，无新Apply/公共版本或PG执行业务SQL。显式多组RHS、窗口/行裁剪与可失败RHS仍受控。

aggregate-quantified-build.log首轮构建与aggregate-quantified-resident.log十二条无HAVING结果/原HAVING门禁通过；在同一完整能力边界内继续实现HAVING并构建aggregate-quantified-having-build.log。aggregate-quantified-final.log十八条PG结果通过后追加必要ROLLUP组合；最终aggregate-quantified-rollup-final.log / `runs/pg-resident-evqtkdrn/aggregate-quantified-acceptance.json` 十九条独立PG结果通过。覆盖严格比较/IN/WHERE、COUNT/MIN/MAX空输入、重复、NULL键/左值/聚合结果，HAVING COUNT>0/=0/>1及组后ROLLUP；明确区分空RHS和NULL行。aggregate-quantified-existing.log原非聚合相关量化十四条PG结果保持；aggregate-quantified-core.log适配器/模块2/2，Python编译/diff通过。未重跑全量/恢复/容量，HAVING值/存在生产者可有重复纯计算但不做性能优化，未推送。


## 分组多行关联量化：通用谓词与消费域机制

基线6ed13a7。等值相关的纯显式GROUP BY单列IN/ANY/ALL不再要求分组关系只有一行：从WHERE分离相关键，把局部键加到原分组维度/输出，保留本地过滤与HAVING；三个v66 truth-only Mark描述同域比较成立、NULL值与行存在性，合成nullable结果，ALL沿否定比较ANY取反。添加键不改变每个外层等号固定域内的分组。原NULL键/空域、重复输入对COUNT的作用保持；非等值、DISTINCT ON、分组集、行数裁剪、内部子链接及可失败RHS继续拒绝。

首轮grouped-quantified-resident.log被v66比较合取校验拦下；将TRUE=IS NULL写在PG层仍会被简化（grouped-quantified-conjunctive.log）。最终没有保留“防折叠”SQL技巧：GraphAdapter统一规范化纯单侧BOOLEAN及反向比较，保留公共校验。grouped-quantified-normalized.log进一步暴露组后槽位问题；按聚合前参数/组后SELECT-HAVING分离连接域，并递归收集Mark消费表达式中隐藏的聚合状态及其前置参数，修复混合COUNT FILTER/SELECT ANY用例。物化字段身份查找仅在显式组后域使用，普通投影沿当前Schema槽位，防止同型列重排错绑。

高精度夹具还暴露NUMERIC常量精度标注的过早纯度拒绝。仅增加固定numeric(numeric,int4)有限字面量的无损网格证明，不调用转换：precision<=38、整数位数及非零小数位数均满足目标；未知/非有限/需执行的舍入或溢出仍不凭此放开。第一次舍入门禁夹具外源只有一行，被PG的simple VALUES提升/常量化后走既有非关联路径并正确返回，原断言错误，不算引擎失败或门禁证据；最终使用两个变化外层键保留关联，门禁通过。

最终源码/二进制/核心产物SHA256见 `runs/sql-foundations/grouped-quantified-delivery-manifest.json`。最终构建grouped-quantified-consumer-scope-build.log：

- grouped-quantified-consumer-scope.log / `runs/pg-resident-aecgzrvl/grouped-quantified-acceptance.json`：16条独立PG结果、非等值与保留关联的需舍入标注两项0A000门禁。覆盖多组/多键、NULL/空/重复/HAVING、WHERE、ROLLUP、COALESCE键、VARCHAR、NUMERIC(38,10)末位区别，以及同一查询的聚合FILTER前域/SELECT后域。
- grouped-quantified-consumer-scope-combinations.log / `runs/pg-resident-3ovtow5a/expression-exists-acceptance.json`：最终制品135条PG结果、8门禁、8基数错误通过。由于修改通用聚合参数域，按实际影响复验该组合专项；未跑全量CTest。
- grouped-quantified-consumer-scope-core.log：adapter/module 2/2（0.94秒）。adapter新增左右单侧BOOL、反向比较、单侧OR、拒绝混合OR/可失败布尔叶六形状及同型投影重排检查，解码后仍满足v66严格谓词契约。
- 同批grouped-quantified-dependencies-global.log中19条全局聚合/HAVING量化结果复用；运行在聚合依赖修复后、组后字段查找范围收紧前，不称最终制品另跑了这19条。

Python编译/diff通过，无新公共版本/类型/执行系统，无Worker或master实现变更；未做恢复/物理多机/容量验收，未推送。新机制按表达式和消费域递归复用，不按二层/三层或具体SQL文本堆分支；剩余支持边界见当前契约。


## 混合整数/DECIMAL关联扩宽与普通PG Group

基线c35fc96。mixed-numeric-before.log复现INTEGER与NUMERIC量化比较因纯度门禁拒绝。仅允许固定F_NUMERIC_INT2/INT4/INT8的一元无约束扩宽（参数仍递归证明），不放开后续typmod窄化/未知转换。mixed-numeric-final.log随后暴露PG Group tag360未承接；将Group统一转换为已有自有分组，常量键被PG全部消去时保留私有常量维度，区分空输入零组与全局空总计一行。mixed-numeric-group-final.log再定位到整数常量先扩宽再标注NUMERIC(p,s)的遗漏，复用同一无损网格证明读取整数表示，不执行转换或舍入。无Worker/master/公共协议变化。

最终mixed-numeric-literals-build.log构建，mixed-numeric-literals-final.log / `runs/pg-resident-mibd8pzg/mixed-numeric-quantified-acceptance.json` 十三条独立PG结果及窄化关联键0A000门禁通过：SMALLINT/INTEGER/BIGINT与DECIMAL、INT64最小值相邻精确区别、量化/标量相关键、组后、NULL/空/重复及普通/常量GROUP BY空输入。无浮点替代精确比较。

mixed-numeric-grouped-regression.log / `runs/pg-resident-_hj4klzk/grouped-quantified-acceptance.json` 十六条分组量化结果/两门禁保持；mixed-numeric-combinations.log / `runs/pg-resident-43jcgl4i/expression-exists-acceptance.json` 既有135结果/8门禁/8基数错误通过，覆盖此次纯度与Group承接影响的组合。mixed-numeric-core.log adapter/module 2/2（0.34秒）；Python编译/diff通过。未运行全量/恢复/物理多机或容量，未推送；其他可能失败的数值/浮点/精度转换仍明确受控。


## DISTINCT ON相关标量：现状与可复用降低边界

基线e1c8c4e。`distinct-scalar-audit.log` / `runs/pg-resident-us0hf297/distinct-scalar-audit.json` 四条独立PG诊断：不同返回值与DISTINCT ON键的三条形状均确认0A000（单输入行、按ORDER选择一行、多组标量）；多组PG结果明确21000。键即返回值的既有F30控制查询与PG结果匹配。此入口记录缺口并断言当前门禁，不伪称新增能力验收。

源码：decorrelate_scalar仅把所有DISTINCT ON键等于唯一返回表达式的形状视为普通DISTINCT；其余在早期准入拒绝。graph_first_row已把PG Unique降低为既有ROW_NUMBER分区/原排序、rank=1过滤及投影，因此缺口不是Worker缺少首行选择算子。不能用MIN/MAX替代一般ORDER BY选择，也不能在首行选择前COUNT原输入。

下一步兼容方案：先分离纯等值相关WHERE键，把局部键作为内层DISTINCT ON与ORDER BY前缀及输出，保持每个固定相关域内原选择；再用关系包装在首行结果上作现有标量候选/COUNT守卫。必须保留原RTE/函数权限身份、NULL/缺组/多组语义、输出字段类型与子查询/CTE层级；插入作用域时按现有层级调整规则处理外层CTE引用。一般可失败值/排序键、剩余外层引用与LIMIT/OFFSET不靠删除门禁放开。该方案复用现有关系/窗口/守卫，无需新增架构契约；尚未实现，不记完成或blocked。

Python编译/diff检查通过，本轮无引擎变更，未运行回归或推送。


## DISTINCT ON相关标量：在相关域内先选行再检查基数

基线f0728c5。新增correlated_distinct_relation复用原Query的DISTINCT ON/ORDER BY：移出纯等值相关谓词，在局部相关键域内选首行，再用包装关系返回原值并接已有MIN/BOOL_OR候选与COUNT守卫。多个选行结果即使值相同或全NULL仍为多行，不用MIN替代选行，不以COUNT(DISTINCT value)抹掉结果组。隐藏排序输出保留为包装输入，祖先CTE引用随新增层级调整，本地CTE保持所属；原RTE/权限与函数检查身份保留。相关两侧类型须一致；原聚合/分组/窗口/子链接、LIMIT/OFFSET与可失败表达式仍受控，无新wire/Worker/master节点。

最终模块构建distinct-scalar-delivery-build.log通过；distinct-scalar-core.log中pg_adapter/module_boundaries 2/2通过。专项runs/pg-resident-vq8neo33/distinct-scalar-acceptance.json通过9条独立PG结果和3条基数错误，包括升/降序不同选行、NULL/缺组、ROLLUP、普通与MATERIALIZED CTE、多相关键、CASE未消费分支、相同值/全NULL多组。广域组合runs/pg-resident-zb538323/expression-exists-acceptance.json通过；旧门禁SQL现转为成功结果。初次广域复验因该SQL没有外层排序却按位置对照而失败，distinct-scalar-combinations.log保留；补明确外层ORDER BY后通过distinct-scalar-combinations-final.log，不改业务实现。旧distinct-scalar-audit命令现在复用成功验收入口，历史失败JSON保留。

本批不运行无关全量/恢复/性能；Python语法与diff检查通过。最新main e230bbf尚未整合，不宣称当前main联合验收。下一步复现量化子查询内DISTINCT ON清除排序选行的影响，继续沿可复用关系域补齐；总目标active，未推送。


## DISTINCT ON量化子查询：修复删除选行导致的错误结果

基线ad8d3f8。distinct-quantified-audit.log实际复现：等值相关RHS在同组有1/2两行、原排序选2时，1=ANY应为false却返回true。decorrelate_quantified原来像普通DISTINCT一样清除DISTINCT ON，错误把未选中行加入比较域。本批在构造量化关系前复用correlated_distinct_relation保留选行，再沿已有ANY/ALL真假/NULL与存在性Mark；原始DISTINCT ON不再直接进入删除去重的通用转换。不能证明的形状保留拒绝，不靠删除选行扩大支持。

模块distinct-quantified-build.log构建通过；runs/pg-resident-on2wvmtx/distinct-quantified-acceptance.json实际13条独立PG结果与3条0A000门禁，覆盖升降序、ANY/ALL/IN/NOT IN、NULL左值/选中NULL、空集、NULL相关键、多组与MATERIALIZED CTE。门禁保留可失败RHS、混合类型相关键与内部LIMIT；未修改这些SQL来换通过。runs/pg-resident-q0r74yhv/correlated-quantified-acceptance.json的既有14条PG结果通过。纯选行helper与标量分支未改，复用ad8d3f8的9结果/3基数错误及136组合结果/7门禁/8基数错误、pg_adapter/module_boundaries 2/2证据，不宣称其在新模块重复执行；无公共协议或Worker变化。

Python语法与diff检查通过，无无关全量/恢复/性能重跑。混合类型键、可失败RHS与其余已记录普通实现边界继续推进；递归工作表/非内联UDF/日历时区契约仍是独立讨论项。未推送，总目标active。


## DISTINCT ON相关键的精确公共类型

基线b6b06c6。correlated_distinct_relation的同类型限制改为exact_correlation_keys：SMALLINT/INTEGER/BIGINT向较宽整数提升，整数与NUMERIC统一为NUMERIC。只使用PG固定内置无损转换，不把整数经浮点转回，不采用可能改变相等域的窄化。相关键前缀、包装输出及最终等值条件使用同一公共类型；正反操作数方向一致。纯度检查另加exact_integer_literal_cast，只证明固定内置int4/int8到较小整数的常量转换且数值在目标范围；NULL允许，变量窄化/越界值不因此安全化。

初次mixed-distinct-resident.log暴露原纯度检查连1::smallint常量也拒绝，补常量范围证明后通过。最终mixed-distinct-literals-build.log模块构建通过，仅含原1904/1905行copyObject指针类型警告，无新增警告。runs/pg-resident-hh7tt4gk/mixed-distinct-acceptance.json通过18条独立PG结果及2条窄化/错误边界：六组双向整数与NUMERIC组合、标量与量化、NULL/缺组、BIGINT最小值及相邻整数、带小数不匹配NUMERIC、SMALLINT/INTEGER上下限。变量BIGINT到INTEGER保留0A000；32768::smallint在PG规划阶段返回22003，与独立PG相同。首轮错误边界误要求0A000，mixed-distinct-final.log记录失败；修正断言后mixed-distinct-delivery.log通过，没有更改SQL或降低错误要求。

runs/pg-resident-0mss7hdp/distinct-quantified-acceptance.json的13结果/3门禁通过，浮点相关键继续拒绝，内部LIMIT与可失败RHS不变。mixed-distinct-core.log的pg_adapter/module_boundaries 2/2通过；Python语法与diff检查通过。不重复无关广域/恢复/性能验收。当前main仍e230bbf，未额外整合；无推送，总目标active。


## 显式分组与HAVING后的相关DISTINCT ON

基线17e8c35。grouped-distinct-audit.log复现纯GROUP BY后DISTINCT ON标量0A000。correlated_distinct_relation现保留原显式分组、COUNT/MIN/MAX与HAVING，把局部相关键同时追加到分组维度、DISTINCT ON/ORDER前缀及输出。在固定相关域内这些键为常量，因此不会拆分原组；选行后才执行现有标量基数守卫或量化Mark。标量转换在包装后重置原聚合阶段标记，避免把已物化关系误认成外层全局聚合。无显式分组的全局聚合、分组集/窗口、内部子链接与可失败聚合仍不由此开放。

grouped-distinct-build.log模块构建通过；runs/pg-resident-dv74tg8g/grouped-distinct-acceptance.json实际10条独立PG结果及1条基数错误：COUNT排序选择相反首行、MAX与NULL/缺组、四种量化运算、纯Group无Agg、COUNT/HAVING删除组、外层ROLLUP与MATERIALIZED CTE。多个DISTINCT ON组仍与PG21000对照报多行，不能用最终MAX/MIN合并组。runs/pg-resident-ium75cu5/grouped-quantified-acceptance.json既有16条结果/2门禁通过。普通无分组DISTINCT ON/helper路径未改变，复用上一批同类型/精确公共类型证据；未重跑广域/恢复/性能。Python语法与diff检查通过，未推送，总目标active。


## 外层分组后的普通与选行量化关系

基线c472321。postgroup-quantified-audit.log实际复现：外层GROUP BY后的普通相关IN即0A000。将decorrelate_grouped_quantified泛化为decorrelate_relation_quantified：显式分组RHS保留原分组并附加局部键；纯普通关系只暴露局部键，不能为了接Mark而无故增加GROUP BY。两者复用三值Mark及已有固定组键/定型后复核。已保留选行的DISTINCT ON包装同样是普通关系，不另写SQL形状分支。

初次扩展12结果通过，补COUNT左值后postgroup-quantified-final.log暴露作用域分类把所有Aggref视作非法。CorrelationExpressionSide增加显式组后消费标记，仅允许当前层Aggref按其参数继续检查；原相关键分类保持禁用聚合，原纯度检查仍限COUNT/MIN/MAX及纯表达式。C++既有按消费域连接参数/收集Mark内聚合状态直接复用，没有新增协议或执行路径。

postgroup-quantified-aggregate-build.log构建通过；最终runs/pg-resident-u5k8v875/postgroup-quantified-acceptance.json实际22条独立PG结果：普通、DISTINCT ON、显式分组DISTINCT ON四种量化运算，重复/NULL/空域，SELECT/HAVING，ROLLUP/COALESCE键，COUNT/MIN/MAX及COUNT FILTER左值、仅HAVING内的COUNT、MATERIALIZED CTE；空输入ROLLUP仍有总计行并用实际组后NULL/COALESCE匹配RHS。runs/pg-resident-kpd3tq9k/grouped-quantified-acceptance.json既有16结果/2门禁通过，postgroup-quantified-core.log的pg_adapter/module_boundaries 2/2通过。未修改Worker/C++实现，未重复无关广域/恢复/性能验收；Python语法与diff检查通过。

未固定相关字段、其他层聚合、可失败表达式与RHS、未证明的分组集内部关系等仍属具体实现边界。分支未额外整合main e230bbf，未推送，总目标active。


## 纯等值相关的有序LIMIT 1

基线0624ad4。correlated-top-one-audit.log复现常见ORDER BY LIMIT 1相关标量0A000。correlated_limit_one_relation先证明固定总表达式折叠为BIGINT 1，OFFSET仅0/NULL，且非WITH TIES；将原排序保留、局部相关键作为首行关系分区，复用correlated_distinct_relation及既有ROW_NUMBER选行，不用MIN/MAX代替有序赢家。普通DISTINCT不改变第一值，显式GROUP BY/HAVING仍保留原阶段；转换后的已选行关系再交普通标量/量化消费者，并重置旧聚合阶段标记。原ACL/CTE作用域保持，无新增wire或Worker实现。

correlated-top-one-build.log模块构建通过；runs/pg-resident-mpq3hj2a/correlated-top-one-acceptance.json实际12条独立PG结果及5条0A000门禁：升降序不同赢家、重复/选中NULL/缺组、四种外层分组量化、零/NULL OFFSET、普通DISTINCT、分组/HAVING、MATERIALIZED CTE和外层ROLLUP。输出或排序除零、OFFSET 1、FETCH WITH TIES以及原DISTINCT ON后再LIMIT继续拒绝，未将原SQL删边界换成功。runs/pg-resident-210v8o1i/grouped-distinct-acceptance.json既有10结果/1基数错误通过。前一批pg_adapter/module_boundaries 2/2为历史复用，没有声称在本批重复执行；本批实际集成覆盖首行关系、PG计划转换和C++执行。Python语法与diff检查通过，未做无关全量/恢复/性能重跑。

更一般OFFSET/有界域、原DISTINCT ON后再裁剪、可失败RHS/排序与全局无分组聚合仍有明确实现事项。main仍e230bbf未额外整合，未推送，总目标active。


## 相关关系的固定LIMIT/OFFSET与WITH TIES

基线0df10f5。correlated-slice-audit.log复现LIMIT 1 OFFSET 1标量0A000。将原首行专用转换统一为correlated_ordered_relation/correlated_slice_relation：从纯等值WHERE提取固定相关域，在原DISTINCT/DISTINCT ON或显式分组/HAVING完成后再增加ROW_NUMBER编号层；row_number>OFFSET跳过实际行，结束边界用row_number<=end；WITH TIES用同一顺序的RANK<=end保留边界同序行。固定非负边界、LIMIT ALL/NULL与仅OFFSET共用该关系；结束位置加法饱和到INT64_MAX，避免溢出且不扩大原生行号域。原Query中的祖先CTE引用随实际增加的一/二层调整，原权限身份保留，私有字段仍受10000列预算约束。

correlated-slice-fixed.log暴露LIMIT 0的外层恒假在canonicalize_qual中抹掉相关键，改为原纯输入置空而保留包装相关条件；correlated-slice-final.log随后暴露普通DISTINCT之后窗口缺失PG排序属性。普通Unique虽然降低为owned聚合，现仍记录其PG输入排序元数据，由后续语义Sort/窗口表达真实顺序，不假定owned聚合天然有序。纯度检查只新增默认无偏移帧、无参数/FILTER/运行条件的固定ROW_NUMBER/RANK，并继续检查其输入；没有把任意窗口/可失败RHS当作安全。

最终correlated-slice-delivery-build.log模块构建通过（只有既有copyObject指针类型警告，无新增警告）；correlated-slice-core.log的pg_adapter/module_boundaries 2/2通过。runs/pg-resident-v9klz4ix/correlated-slice-acceptance.json实际22条独立PG结果、2条多行基数错误和2条ACL拒绝：OFFSET-only/ALL/NULL、WITH TIES与零行、普通DISTINCT先去重、DISTINCT ON先选行、分组/HAVING、两层祖先MATERIALIZED CTE引用、外层ROLLUP/COALESCE、INT64_MAX边界、外层有限消费者延迟守卫、嵌套ROW_NUMBER/RANK不同排序且同winref的域隔离。NUMERIC(38,10)两条直接返回BOOL区分末位不同值，避免近似数字比较掩盖精度错误。相同值的WITH TIES多行仍对照PG21000报错；LIMIT 0未隐藏未授权排序列或已内联函数的42501。

同一功能制品的旧专项：runs/pg-resident-_matc2t7/correlated-top-one-acceptance.json 12结果/2可失败表达式门禁；runs/pg-resident-75nismcz/distinct-quantified-acceptance.json 14结果/2门禁（原LIMIT门禁改为成功结果）；runs/pg-resident-z_8azt79/local-distinct-acceptance.json 13结果及原专项检查通过。最后源码仅更新说明注释，功能代码未再变化。Python语法、diff与改动链接检查通过，不重复无关全量/恢复/性能。动态/未证明边界、无显式分组的全局聚合、可失败RHS等仍为具体实现事项；main e230bbf未额外整合，新路径持久重放不冒称已验。未推送，总目标active。


## 无显式分组的相关聚合结果切片

基线11385da。global-aggregate-slice-audit.log实际复现COUNT/MIN相关全局聚合连LIMIT 1也0A000。fixed_slice_bounds抽出原关系切片的固定非负边界证明，correlated_global_slice沿原纯COUNT/MIN/MAX与HAVING路径：全局聚合结果至多一行，OFFSET为0且LIMIT正数/ALL/NULL保留原聚合；正数OFFSET或LIMIT 0设置HAVING FALSE删除结果行，不改成WHERE FALSE。后者仍会产生空输入COUNT=0的一行，不能代表切片后的空结果。原HAVING/空输入恢复、标量NULL、EXISTS及ANY/ALL真假与NULL规则继续复用；WITH TIES在至多一行关系上不改变结论。原纯度和ACL身份不放松，无新公共计划/Worker节点。

global-aggregate-slice-build.log模块构建通过（仅既有copyObject指针类型警告）。runs/pg-resident-k8bu1_8f/global-aggregate-slice-acceptance.json实际24条独立PG结果与2条0A000门禁，覆盖COUNT/MIN的空输入及实际NULL、LIMIT 0/1、正数OFFSET、ALL/NULL、仅OFFSET、WITH TIES、HAVING COUNT=0、IN/NOT IN的NULL左值、EXISTS和ROLLUP；可失败SUM及MIN除零即使LIMIT 0仍受控，不删除表达式绕过原准入。

同一制品runs/pg-resident-3fv97ibd/aggregate-quantified-acceptance.json的19条全局聚合量化/HAVING结果通过；runs/pg-resident-w6w_x_c5/correlated-slice-acceptance.json的22条结果、2基数错误、2 ACL拒绝通过，验证共享边界提取没有破坏普通关系切片。Python语法与diff/改动链接检查通过；前批pg_adapter/module_boundaries 2/2为历史复用，本批未重复执行，不宣称全量回归。动态边界与一般可失败RHS等继续推进；当前main新鲜核对仍e230bbf未额外整合。未推送，总目标active。


## 闭合整数边界表达式与参数化切片阶段诊断

基线5e24b81。新增fixed_slice_integer为固定LIMIT/OFFSET证明闭合整数表达式：只接受固定pg_catalog严格整数运算与既有无损扩宽，支持一元正负、加减乘除/取模，使用PG的有符号64位溢出检查并按每个节点SMALLINT/INTEGER/BIGINT实际结果宽度再检查。不能把int4中间溢出因最终转换int8就视为安全；MIN/-1除法拒绝、对应取模按PG得到0，NULL只在全部子表达式已证明安全后传播。不执行用户函数/转换或捕获SQL异常来作证明，未证明表达式仍走原准入。

constant-slice-build.log构建通过（仅既有copyObject指针类型警告）；runs/pg-resident-vpgz55qm/constant-slice-acceptance.json实际16条独立PG结果、5条错误/门禁：混合算术、整数除法/取模、一元负号、INT64上界、NULL、SMALLINT以及关系/全局聚合两条路径。四条除零/溢出保留PG22012/22003；BIGINT最小值除以int4 -1仍0A000而PG22003，明确记录为错误码/准入未对齐，不把它称为错误语义完全等价。constant-slice-delivery.log首轮错误断言失败保留，修改为区分原SQL错误与受控拒绝后constant-slice-final.log通过，原SQL未变。runs/pg-resident-cfxyg0ga/correlated-slice-acceptance.json的22结果/2基数错误/2 ACL拒绝通过；constant-slice-core.log pg_adapter/module_boundaries 2/2通过。Python语法、diff及改动链接检查通过，无无关全量/恢复/性能重跑。

参数诊断先推翻了PREPARE阶段失败的假设：parameter-slice-audit.log记录错误断言。实际runs/pg-resident-3f6363az/parameter-slice-audit.json / parameter-slice-stages.log证明三种SQL PREPARE均成功，随后标量、量化、全局聚合四组参数EXECUTE（1/0、0/1、1/1、NULL/NULL）共12次均0A000；独立PG给出对应结果。该诊断在本批实现前的5e24b81制品上执行，当前源码的PARAM_EXTERN仍不属于闭合常量证明，没有宣称动态参数能力完成。

运行期最小方案待实现：保留符号边界表达式，由owned_expr按本次Portal绑定值，新增与既有ScalarFamily::ScalarSubqueryValue/Worker延迟守卫相同消费域的边界检查，不冻结缓存Query、不强制custom plan或绕过generic plan。负值检查必须覆盖有外层行但空RHS；外层空输入/未消费CASE分支不能提前报错。切片生产者对无效边界必须避免先发生加减溢出，消费守卫再按SQL边界类别报错；全局聚合沿零/一结果行选择。相关入口：src/frontend/pg/resident.c的analyze、plan_adapter.c的prepare_query/fixed_slice_bounds/owned_expr PARAM_EXTERN/graph_bound，以及include/cspark/common/expression.hpp的ScalarSubqueryValue、src/worker/local_plan.cpp的__cspark_scalar_value。需要注册与序列化兼容检查及必要的版本/新部署更新，不复用标量基数错误来假装LIMIT错误。这是现有架构内的普通实现事项，不是等待用户决定的架构阻塞。

本批未推送，总目标active；参数化边界和一般可失败RHS等继续推进。


## LocalPlan v67：切片边界的消费守卫基础

基线8f5902d。新增ScalarFamily::SliceBounds与__cspark_slice_bounds(value,limit,offset)：后两参数只能是允许NULL的BIGINT，结果类型/NULL性只来自value；Worker原生表达式SPECIAL_HANDLING保证value=NULL也检查负值，先OFFSET后LIMIT，与固定PG17.4 nodeLimit.c重新计算边界的检查顺序一致。NULL边界有效，值原样透传。requires_acceptance标记消费风险，CASE未消费分支与空外层输入不报错；不是查询全局强制初始化。表达式SQL渲染只沿既有调试接口，业务执行用原生绑定函数，无PG Executor或业务SQL重生成。

新增表达式能力最低LocalPlan67，沿v66布局，编码/解码/最大版本及版本前置拒绝一起更新，旧版本不能携带该名称。协议测试检查v67往返、v66编码及伪装v66解码拒绝、非法BOOL边界、nullable边界不污染非NULL value结果。Worker跨6000行与chunk逐一对照19种公共类型、NULL及精度；value=NULL仍拒绝负limit/offset，两者同时负时先OFFSET；未选CASE、空输入均保持不求值。

首轮slice-guard-build.log因测试误用boolean_expression接口编译失败，修正后最终依赖构建slice-guard-delivery-build.log通过。首轮slice-guard-tests.log发现reader还用number(66)，修正后slice-guard-codec-tests.log实际module_boundaries/worker_local_plan/local_plan 3/3通过（10.19秒）；后补伪装旧版本解码围栏，slice-guard-delivery-tests.log pg_adapter/local_plan 2/2通过（0.95秒）。Worker功能与制品未再改，不重复9.60秒Worker专项；cspark/cspark_pg及受影响测试目标均已重链接，没有使用旧二进制替代构建失败。diff与改动本地链接检查通过，无全量/恢复/性能重跑。

这是参数化切片所需的类型/协议/Worker基础，PG转换、Portal参数与generic/custom缓存矩阵尚未接入，不把底层守卫算作SQL参数化能力。value的任意可失败生产者错误优先级也不由该原生函数单独解决；接入必须保护无效边界的生产者并在实际消费点校验，包括空RHS与未选CASE。前批三类EXECUTE缺口继续存在。当前功能尚无新PG SQL签名，不修改旧部署；下一批接入时建立所需新支持部署并验证权限/缓存。未推送，总目标active。


## 切片消费守卫的PG签名桥与缓存/需求域

基线983b30d。新增pg_catalog.cspark_slice_bounds(anyelement,bigint,bigint)仅供转换的VOLATILE C签名，PG函数体明确拒绝执行；owned_expr生成既有CSPARK_PG_SCALAR并由注册表提升LocalPlan67。新pg_frontend init目录bootstrap建立签名，未修改旧bootstrapped部署或PG core/install。扩展既有延迟守卫识别与PG排序恢复，函数类别仍沿v67协议/Worker实现，不调用PG计算。

slice-guard-pg-resident.log实际暴露普通VALUES无PARAM_EXEC时未进入延迟消费，LIMIT 1仍提前报第二行负值。GraphAdapter现将含守卫的普通VALUES也接既有单行种子/输入Values及有限消费规则，不另写值切片机制；guard元数据用于推导/需求检查，不能当作基数候选或错误状态替代。已有has_cardinality_check等内部检查改名deferred_check，清除守卫只用于纯度检查副本，不影响实际校验表达式。

slice-guard-pg-values-build.log最终功能构建通过；runs/pg-resident-wv6xqewa/slice-guard-acceptance.json实际25项精确检查：force_custom_plan/force_generic_plan各六组绑定值、三类负值（NULL value仍校验，两负值先OFFSET），CASE/空输入、排序后有限投影、普通VALUES有限/零消费；需要完整排序的VALUES仍报负LIMIT。slice-guard.bound实际包含CSPARK_LOCAL_PLAN67与新函数。缓存准备语句撤销EXECUTE后42501，初次ACL夹具用未授权master角色失败记录在slice-guard-pg-delivery.log；改用夹具已授权cspark_reader后通过，不扩大master授权。

runs/pg-resident-2eb88zgv/deferred-scalar-acceptance.json旧VALUES标量消费/错误/恢复专项通过；slice-guard-pg-core.log pg_adapter/module_boundaries 2/2通过（0.62秒）。Python语法、diff与改动链接检查通过；Worker/v67编解码功能未改，复用前批对应证据，不重复全量/性能验收。该签名桥和直接参数守卫不是完整的LIMIT $1/OFFSET $2转换，原三类SQL EXECUTE缺口仍待接入；不能提前宣布参数化切片完成。未推送，总目标active。


## 参数化相关切片：符号边界、消费守卫与排序前缀

基线840dec8。在缓存Query保留外部整数参数及已证明安全的控制表达式，重写为每个相关键域内既有ROW_NUMBER/RANK与过滤；本次Portal的owned_expr绑定实际参数。动态上界使用两个整数精确扩宽NUMERIC后的加法，完整有符号BIGINT域的和仅20位，避免LIMIT+OFFSET先溢出。纯度只新增固定整数扩宽的NUMERIC加法证明，参数/子表达式仍按原总性规则检查。零/负LIMIT及负OFFSET使生产者为空，最终v67守卫仍在实际结果消费时校验OFFSET再LIMIT，空RHS不会隐藏负值，也不会先触发标量多行错误。全局COUNT/MIN/MAX/HAVING按零/一结果行保留；没有冻结缓存值或强制custom plan。

旧诊断parameter-slice-implementation.log的断言不接受现已正确出现的NULL LIMIT多行标量错误，改为真实PG结果/错误对照。扩展矩阵parameter-slice-matrix.log随后发现外层ORDER BY键后LIMIT 1仍提前触发未取行的基数错误；parameter-prefix-debug.log保留失败。PG把内部检查投影放在Sort下，旧逻辑不跨越；现仅对独占、无谓词且除了内部检查之外都不会失败的Project，按字段身份重映射不依赖守卫的排序键，交换Sort/Project，再沿既有有限前缀。带守卫排序键或其他可失败表达式不移动，字段Schema随输入保持。首轮C++编译误用order成员，修正为sort_keys后parameter-prefix-final-build.log功能构建通过；两种缓存前缀各自与PG匹配，不关闭检查来过测试。

runs/pg-resident-k42ewtzf/parameter-slice-acceptance.json / parameter-slice-combinations.log实际106条独立PG结果及34条错误检查：force_custom_plan/force_generic_plan、标量/IN/NOT IN/EXISTS、全局聚合/HAVING、普通DISTINCT与DISTINCT ON、显式分组、WITH TIES、ROLLUP/COALESCE、INTEGER/SMALLINT参数，NULL/空域与INT64_MAX端点；32条负边界检查包含有外层行但全空RHS，两负值先OFFSET，另2条守卫排序键保留完整域并报多行。CASE未选分支与空外层输入不报错；外层独占有序前缀只检查所需行。原生远端错误仍可能XX000，未宣称PG SQLSTATE全部对齐。

runs/pg-resident-aw647gpp/parameter-slice-acceptance.json / parameter-slice-types-acl.log另有4条PG结果与1条ACL检查：generic下NUMERIC(38,10)直接返回BOOL区别末位，证明参数切片与值守卫保留精度；缓存查询撤销RHS列权限后即使LIMIT 0仍42501。旧固定切片runs/pg-resident-ticyar0p/correlated-slice-acceptance.json 22结果/2基数错误/2 ACL通过；旧runs/pg-resident-foq69it_/scalar-consumers-acceptance.json 30结果/6基数错误及原保存恢复专项通过。

parameter-slice-core.log选中的pg_adapter/module_boundaries通过；其首次bound_plan二进制未新链接，不将该项当作当前源码证据。parameter-slice-bound-build.log重链接后parameter-slice-bound-current.log实际bound_plan 1/1通过（3.02秒），未重复其他已通过检查。Python语法、diff及改动链接检查通过；最后只更新注释/文档，功能未改，无无关全量/性能/物理多机验收。先前参数失败诊断JSON保留，当前parameter-slice-audit入口已转为成功验收别名。初始批量编辑断言未落盘时的parameter-slice-first.log仍是旧制品诊断，不作实现验收。

本批接入的是纯等值相关、外部整数参数及受控边界表达式。行相关/可失败边界、一般可失败RHS、共享/复杂消费等其他未证明形状仍有普通实现工作；当前main新鲜核对仍e230bbf未额外整合。未推送，总目标active。


## 单引用CTE投影中的参数切片消费域

基线ed9295e。slice-combination-stages.log / runs/pg-resident-khx7l90h/slice-combination-audit.json记录八种组合：普通/共享CTE、集合、JOIN及消费边界，嵌套参数切片在PREPARE为0A000；另确认普通单引用CTE的未选CASE在负边界下错误报OFFSET，独立PG不报错。CTE先变成RTE_SUBQUERY，其子目标随后加入VOLATILE签名的内部守卫，阻止PG原本可做的投影拉起，制造了错误的独立求值域。

尝试提前调用PG pull_up_subqueries需要未建立的PlannerInfo上下文，cte-guard-scope-first.log和对应frontend/postgres.log确认测试后台SIGSEGV及清理超时。这是实现试验失败，不是环境或SQL验收；该尝试已完整撤回，最终源码不调用该规划例程，也不新增PlannerInfo状态。仅对本轮创建的runs/pg-resident-o0snv48y测试服务器用pg_ctl immediate停止，确认server stopped，未操作其他服务或删除证据。

最终inline_cte_projection只在单引用、单一直接来源的简单投影上，使用现有重写工具按输出位置替换Var，调整嵌套层级和范围表索引、合并RTE权限记录、删除已展开的中间RTE；保留原目标名与外层CASE/COALESCE/BOOL域，再添加owned检查。parent/producer的分组、窗口、排序/截断、集合、安全或join边界不强行拉起；MATERIALIZED与多引用不套用该规则。没有修改函数真实易变性标记、取消守卫或绕过权限。

cte-projection-build.log功能模块构建通过（仅既有copyObject指针类型警告）。runs/pg-resident-w9dnt5_m/cte-slice-demand-acceptance.json / cte-projection-delivery.log实际46条独立PG结果、4条需求错误：custom/generic，CASE/COALESCE/布尔短路、NOT MATERIALIZED、列别名、无FROM单行源、真实mapped关系与WHERE。未消费负边界不报错；实际选用结果及显式MATERIALIZED仍与PG一样报OFFSET。原runs/pg-resident-22hybo8w/cte-inline-acceptance.json 14结果/4门禁、runs/pg-resident-ncyg32i0/cte-shared-acceptance.json 24结果/5门禁及原三种保存恢复检查通过；cte-projection-core.log pg_adapter/module_boundaries 2/2通过。Python语法、diff与改动链接检查通过，不跑无关全量或性能。

runs/pg-resident-wqnwa7j1/slice-combination-audit.json保留修复后的组合诊断：普通CTE未选CASE已匹配；嵌套参数切片仍在PREPARE报volatile scalar subquery unsupported，实际来自内部SliceBounds签名。现有nested ScalarValue提升仅承载多行状态；后续需保留边界错误类别、所在消费域及与父基数检查的先后，不能删除守卫或统一改成基数错误。该项是普通实现缺口，总目标继续active；未推送。

## 简单派生投影链中的参数切片消费域

基线73b3f7b。derived-projection-audit.log确认同一问题也存在于普通派生表：未选用的CASE分支仍执行负OFFSET，而独立PG成功。修复将前批简单投影替换扩为inline_control_projection；递归检查子链接，在添加内部守卫之前逐层展开符合条件的原始派生投影，不按嵌套深度分支。仍使用既有Var替换、层级/范围表重编号和权限记录合并，不调用需要PlannerInfo上下文的规划API。

原始派生表规范化独立于CTE内联，先完成该阶段，再执行原有CTE策略和守卫转换，避免把后续CTE生成的RTE_SUBQUERY误当原始派生表并越过物化策略。非SELECT、递归/修改型CTE在早期遍历跳过，继续由原有准入拒绝；分组、窗口、排序/截断、JOIN和安全边界保持。此规则不代表一般可失败RHS或复杂消费已完成。

最终derived-projection-final-build.log构建通过；runs/pg-resident-taqx_25x/derived-slice-demand-acceptance.json / derived-projection-admission-final.log实际38条独立PG结果、2条负边界消费错误及2条0A000准入检查。覆盖custom/generic、1/3/5层简单投影、CASE/COALESCE/布尔短路与实际消费。admission首轮误以为纯常量递归SQL会进入业务转换，实际它按既有策略留在PG本地成功；derived-projection-admission.log保留该测试断言失败。最终将递归种子明确绑定business.items以实际进入业务链路，未改变运行实现或递归支持声明。

runs/pg-resident-wj_g07e7/cte-slice-demand-acceptance.json的46结果/4错误在阶段分离后通过；之后仅增加早期非SELECT/递归/修改型遍历跳过，不重复该正常SELECT矩阵。最终制品runs/pg-resident-ow9oc5dm/cte-inline-acceptance.json与runs/pg-resident-oh0h_igp/cte-shared-acceptance.json通过，包含原有权限、物化求值及保存计划恢复检查；derived-projection-core.log的pg_adapter/module_boundaries 2/2通过。Python语法、当前能力本地链接、diff检查通过，不宣称全仓回归。嵌套参数切片的错误类别/消费域提升仍是下一普通实现缺口，main仍e230bbf未额外整合，未推送，总目标active。

## 嵌套参数切片：错误状态提升基线

基线c22272e。新增nested-slice-audit入口，仅诊断，不作为成功能力验收；同一业务链路与独立PG比较custom/generic、直接取值/CASE/COALESCE/布尔短路、单行/重复多行/空中间关系，以及正常、NULL、零、负LIMIT/OFFSET。每个组合记录PREPARE或EXECUTE阶段、实际结果/错误及PG结果/错误；PG预期错误类别另有显式断言，不能靠记录JSON冒充通过。

源码路径仍是prepare_query自底向上decorrelate_scalar；内层动态切片先产生cspark_slice_bounds，外层lift_nested_scalar只识别cspark_scalar_value，将嵌套错误归并成布尔failure，再提升为__scalar_cardinality=2。SliceBounds没有对应状态路径，因此仍在准入被识别为volatile。不能删除这项检查，也不能借用负行数或“2行”承载负LIMIT/OFFSET：Worker的ScalarSubqueryValue明确拒绝负行数，且2行只表示标量基数错误。

下一实现需要把候选值与结构化错误状态分离，保留错误类别及条件消费域，在实际外层消费时恢复错误；空中间域不能传播不存在的内层错误，未选内层分支仍要保留外层多行错误。不能仅按错误类别取MAX代替执行先后：多个不同内部失败还需随实际消费顺序选择首个错误。此为现有adapter/owned表达式/Worker内的普通实现工作，没有据此请求架构变更或收缩总目标。

nested-slice-baseline-final.log / runs/pg-resident-j_zfn7ci/nested-slice-audit.json完成180个对照探针：独立PG为104项结果、52项21000、16项2201X、8项2201W；cspark全部在PREPARE为0A000，不能称为180项执行通过。正常结果、空域及未选分支也被拒绝，证明需要补转换能力而不是只补报错文本。Python语法与diff检查通过。本批仅新增专项诊断与实现证据，没有修改运行源码，不重跑构建/引擎全量。未推送，总目标active，下一步为通用错误状态承载与提升。

## v68：候选值与延迟错误状态消费

基线645546c。在现有owned标量注册表新增__cspark_deferred_error(value,state)，state为非NULL BIGINT，0透传、1基数错误、2负OFFSET、3负LIMIT；非法类别明确报错，NULL候选不隐藏错误。类别不是优先级，不使用MAX/MIN选择首错，也不重载行数语义。LocalPlan最高68，节点布局不变，旧67编码及伪装67前缀解码拒绝新函数；公共19类型、Task/BoundPlan/ExecutionPlan版本不变。

Worker回调按真实消费域恢复错误并原样复制候选；值和状态孩子仍按普通表达式执行，因此没有承诺任意可失败孩子的优先级已自动解决。PG只增加VOLATILE签名及owned转换，C签名拒绝PG业务执行；新bootstrap部署建立函数，旧部署保留。内部守卫识别、普通VALUES延迟消费和已有有限投影/排序规则纳入该类别；没有更改原有基数/切片守卫语义或放开嵌套准入。

首次deferred-error-build.log因新增测试误写不存在的TypeKind::Text编译失败；改为既有Varchar后deferred-error-final-build.log实际重新链接cspark与受影响测试，deferred-error-tests.log的module_boundaries/worker_local_plan/pg_adapter/local_plan 4/4通过（11.05秒）。新增Worker检查19种类型、每种6000行/NULL/DECIMAL精度/跨向量块，三种错误、未知负/大状态、NULL候选、未选CASE和空输入；协议检查往返、旧版本拒绝与状态类型/NULL性。

PG桥最终deferred-error-bridge-build.log构建通过（仅既有copyObject指针警告）；runs/pg-resident-c2ia8lfp/deferred-error-acceptance.json / deferred-error-resident.log实际25项检查：custom/generic参数绑定、全部错误类别与未知状态、空输入/未选CASE、普通VALUES有限/零消费、排序投影前缀、NUMERIC(38,10)末位相等BOOL证据、缓存EXECUTE撤权42501；保存bound包含LocalPlan68。桥接后deferred-error-bridge-core.log的pg_adapter/module_boundaries 2/2通过；Worker和协议功能未再改，复用本批对应专项，不重复全仓/恢复/性能测试。Python语法、本地链接、diff检查通过。

本批完成错误状态消费与PG签名桥，不是嵌套参数切片转换。nested-slice-audit的180项基线仍是待解决缺口；下一步在条件需求、关系空域和多行状态间提升结构化错误，并保留消费顺序。未推送，总目标active。

## 嵌套标量迁移至独立v68错误状态列

基线89764be。NestedScalarLift的状态从BOOLEAN失败改为BIGINT类别，按条件域选择首个非0状态；searched/simple CASE、COALESCE、AND/OR/NOT保留原实际需求，简单CASE的CaseTestExpr仍留在拥有参数的CASE内。无错误常量的合并直接保留另一侧，避免制造冗余自嵌条件。候选与COUNT仍独立，生成__scalar_error列承载0/1，最终使用既有cspark_deferred_error恢复错误，不再将内层错误压成外层计数2。

下一层识别COALESCE(生成关系.__scalar_error,0)，递归沿派生字段验证来源和0/1状态域；未证明来源或其他类别不提升。跨行MAX只在证明唯一非零类别为基数错误后使用，明确不是多类别首错实现，SliceBounds仍保持原准入。先前conditional专项9结果/4错误通过后，三层曾因缺少新状态列来源证明被拒绝，nested-error-depth.log保留；补递归来源证明后恢复。六层新增样例触发默认2MiB栈限制，nested-error-proof-depth.log与nested-error-simplified-depth.log保留实际失败，没有提高GUC绕过。

为区分回归，临时保存本批adapter源码、构建HEAD=89764be对应adapter并运行同一六层SQL，nested-error-head-build.log / nested-error-head-depth.log确认提交前同样54001；finally恢复本批源码并删除仅本轮创建的临时诊断脚本，然后重新构建。未丢弃其他文件或修改旧部署。六层在独立PG正常返回，最终专项将它单列depth_gaps而非成功结果或环境故障；这是仍待修复的普通转换/规划深度缺口。

最终nested-error-delivery-build.log构建通过（仅既有copyObject类型警告）；以下最终制品证据通过：runs/pg-resident-95k6i_aj/nested-cardinality-acceptance.json为8条PG结果、2条基数错误和1条已知六层缺口，新增二/四层bound明确包含LocalPlan68及__cspark_deferred_error；runs/pg-resident-d7st5q_g/grouped-nested-cardinality-acceptance.json为6结果/1错误；runs/pg-resident-thz67k09/simple-case-nested-acceptance.json为6结果/3错误；runs/pg-resident-wkxt4_92/conditional-nested-cardinality-acceptance.json为9结果/4错误。合计29结果、10基数错误，另单列深度缺口。nested-error-delivery-core.log的pg_adapter/module_boundaries 2/2通过。Python语法、链接、diff检查通过；协议/Worker本批未变，复用89764be专项，不重复全仓/恢复/性能。

本批是现有嵌套机制的状态承载迁移，尚未完成180项嵌套参数切片。下一实现仍需跨行多类别的首错选择与SliceBounds提升，不能把当前0/1归并直接外推到2/3。未推送，总目标active。

## 深层嵌套的adapter与Stage片段栈修复

基线ec9a24e。利用固定PG17.4的backtrace_functions仅在本轮诊断会话采样check_stack_depth，nested-depth-backtrace.log / runs/pg-resident-pip_br6q/frontend/postgres.log明确回溯为values_field→graph_plan多层递归→cspark_pg_adapt_owned_plan，定位到adapter图转换而非笼统归为PG规划环境限制。临时诊断脚本已在finally删除，没有修改PG core/install或提高栈GUC。nested-depth-stack-before.log的arm64反汇编显示graph_plan每次递归分配0x14660（83552）字节，来自Agg分支内slots[10000]与map[10000]，即使当前节点不是Agg也占用栈帧。

slots/map改由PG查询上下文palloc持有，map按已校验numCols分配，补负维度拒绝；输出索引仍逐值复制，原10000维度/组数及128层转换上限保留。nested-depth-stack-after.log对应0xdd0（3536）字节，属于消除实际栈失败的正确性修复，不是SQL性能基准或栈配置调优。六层在nested-depth-stack-fixed.log实际9条PG结果/2错误通过；原depth_gaps门禁恢复为成功SQL，并新增六层WHERE及未选CASE隔离重复值的结果检查。

向八层扩展的nested-depth-final.log / runs/pg-resident-2jsm9i70中master进程退出，前端随即08006；这是实际实现失败，不是连接环境错误。系统cspark-2026-10-28-031216.ips确认EXC_BAD_ACCESS/SIGBUS、故障线程27的StagePlanner::collect_node递归clone栈；原报告复制为nested-depth-master-crash.ips保留。必须扩大到该已触发的master路径：同一局部片段的克隆改用显式后序栈，逆序压入孩子保持原左至右顺序，沿原translated映射保持共享节点及重复边；RDD依赖、来源/Exchange、物化、分区与字段映射规则不变，没有新增规划系统或协议。

最终nested-depth-iterative-build.log构建通过；runs/pg-resident-qbjqmm_2/nested-cardinality-acceptance.json / nested-depth-iterative.log实际12条独立PG结果、2条多行错误和原私有守卫准入检查通过，2/4/6/8层bound均保存并包含LocalPlan68。runs/pg-resident-o_nb85qa / nested-depth-grouping-final.log的既有分组集专项通过，覆盖NULL/汇总、重复/空总计、位序、HAVING/AVG/窗口及双Worker。dataset新增64层片段、乱序节点、UnionAll重复子边的单生产者与执行计划往返检查；nested-depth-dataset-build.log重新链接后nested-depth-core-final.log实际dataset/pg_adapter/module_boundaries 3/3通过（1.72秒）。

nested-depth-exchange-build.log重新链接typed_execution_test；其--exchange-reuse-only在nested-depth-exchange.log通过Hash/Broadcast来源/键/谓词/Schema隔离、袋/NULL、保存DAG及Hash链式Join/过滤/更名/计算键专项，覆盖Stage遍历改动相关规则，不冒充完整typed_execution或全仓回归。Python语法、当前文档本地链接、diff检查通过。无一般恢复/容量/性能重跑。多类别首错选择与180项嵌套参数切片仍待接入；本批消除具体深层执行缺口，不声明无限深度。未推送，总目标active。

## 嵌套参数切片：按标量消费前缀提升多类别错误

基线b705332。lift_nested_scalar接收受控总性整数边界的SliceBounds，拆出纯候选与0—3错误类别；单行先OFFSET、再LIMIT、再候选基数，条件表达式沿原需求选择首个非0状态。多层__scalar_error来源与类别范围递归验证。对无阻塞节点的中间标量关系，沿固定PG17.4 nodeSubplan.c::ExecScanSubPlan的最多两条输入需求，复用ROW_NUMBER按相关键编号纯生产流：第一行1—3、第二行5—7，无错误及后续行NULL，MIN按行位置选首错，再解码到v68；外层COUNT独立，不能因候选NULL或未选内层分支而隐藏自身多行。使用CASE编码而非可能溢出的行号乘加，无新协议/Worker/PG core修改。

nested-slice-ordered-first.log / runs/pg-resident-hh_46fl9/nested-slice-audit.json的180项诊断全部已进入EXECUTE，独立复核0项结果/错误类别不匹配；此时仍是audit，不当作严格验收。初次构建新增key位置参数有unsequenced告警，已将递增独立成语句；最终仅保留既有copyObject类型告警。新增严格nested-slice入口强制每项准入成功、成功结果一致及PG预期错误类别对应，不再只在双方成功时比较。

首错扩展nested-slice-order.log暴露错误的排序后编号：ORDER BY b.s DESC反例，cspark报OFFSET而独立PG在阻塞Sort前先计算原第一行的投影并报21000。没有改这条原SQL来冒充支持；新多类别中间关系暂拒绝Sort/DISTINCT/聚合/HAVING/窗口/集合，sorted_error_probe完整保留原反例、cspark PREPARE 0A000与独立PG EXECUTE 21000。普通生产流使用正/反VALUES顺序分别验证首错，另验证第三行未被请求、第二行被消费、LIMIT/OFFSET类别、COALESCE与简单CASE参数顺序；nested-slice-stream-order.log的16项通过。该门禁是普通待补求值域，不是架构阻塞。

nested-slice-delivery.log的扩展验收在四层参数切片PREPARE触发表达式限制，不能当作环境故障或整批通过。原因是类型/形状校验每引用派生Var就重新展开整个已转换子关系，使关系层次累计为表达式深度。改为先完成子关系校验，再用其已确认的结果OID/typmod作类型占位；所有子表达式、RTE权限和原深度/条目上限保留，实际执行值不替换。nested-slice-derived-type-build.log构建后，nested-slice-derived-type.log / runs/pg-resident-fw9012_s/nested-slice-acceptance.json实际三/四层、NUMERIC(38,10)相等与末位不同的BOOL、mapped关系及缓存撤权通过。

严格轮nested-slice-final.log / runs/pg-resident-acy5qmly/nested-slice-acceptance.json共209项：180项为104条PG结果、52条基数错误、16条负OFFSET、8条负LIMIT；另16条生产流首错错误检查、12项额外检查（7条结果、4条三/四层负边界、1条cached列权限撤销后即使LIMIT 0仍42501），以及1条明确排序门禁。即111条结果、96条执行错误、1 ACL及1门禁，不能将门禁称为支持。custom/generic均独立执行；NUMERIC测试除相等还必须与末位相邻值不同，避免浮点近似掩盖精度。

类型校验改动后复验：runs/pg-resident-0kvqbkz8/nested-cardinality-acceptance.json既有12结果/2错误；runs/pg-resident-7_6qj2rn/typed-scalar-acceptance.json为UUID/bytea、NULL/重复/DISTINCT/CTE/组后8结果/2错误；runs/pg-resident-e7bvh2z5/cte-inline-acceptance.json的既有结果/门禁、参数、缓存ACL通过。收尾代码检查移除一个不必要的提前排序守卫门禁，避免回退旧仅基数路径；它不影响上述矩阵中无中间Sort的接受形状或按独立b.s排序的多类别反例。nested-slice-sort-preservation-build.log重新构建后，runs/pg-resident-cmtel8zi/nested-cardinality-acceptance.json实际13结果/3错误通过（新增仅基数的ORDER BY 1结果/错误），nested-slice-sort-core.log的pg_adapter/module_boundaries 2/2通过（0.28秒）；未因该窄门禁移除重复180项。Python语法、当前文档本地链接、diff检查通过。

本批仅改变adapter及专项测试/文档，复用既有v68编解码/Worker证据，不重跑无关全仓/性能/恢复。排序消费域、DISTINCT等阻塞边界、一般可失败RHS/边界仍继续实现；main新鲜核对仍e230bbf未额外整合。未推送，总目标active。


## 嵌套参数切片：实际PG排序需求与复制安全元数据

基线697c214。中间标量Sort不再按语法一概拒绝。保留通过来源/总性检查的原绑定Query快照，在实际初始规划调用时向同一固定PG standard_planner传递custom参数或generic空参数，识别完整Sort前投影、排序消除/排序后投影及被PG消去的EXPR子计划。前者消费全部生产行，流式消费者只消费前两行，无需求分支不消费状态。按三种错误各自最早行号比较恢复首错，不按类别优先级归并；v68消费者与公共协议不变，无PG业务Executor或另一套规划执行系统。

复制安全的临时标签超过NAMEDATALEN，不能与SQL别名冲突；CTE/派生投影复制后仍可找到对应元数据，owned转换前恢复输出名称。多个复制的原生边界必须一致，否则拒绝。编译私有cspark_sort_demand(text,text)只承载绑定Query节点快照，bootstrap撤销PUBLIC调用，绑定阶段消去；保存bound断言不含该函数或PG Query树。原权限身份仍在Query/RTE；恒假空中间关系只证明没有状态消费，不删除权限来源。旧部署与PG core不改。

原sort-demand-results.log保留恒假谓词消除相关键后PREPARE 0A000的失败；已以保留原RTE的空域证明修复。后续sort-demand-empty.log通过。sort-demand-bind-first.log发现并验证实际custom/generic计划选择需求，sort-demand-skipped.log验证常量未选CASE/外层LIMIT0与低权限合法生成元数据。最终sort-demand-copy-build.log构建通过（仅既有两处copyObject指针告警）；runs/pg-resident-kga5s_wn/nested-slice-acceptance.json / sort-demand-copy.log实际16条排序首错、28条结果、15条custom→generic→custom检查及3条围栏通过。包含正反生产顺序、第三行完整Sort错误、常量排序消除、参数化排序键、NUMERIC(38,10)末位、MATERIALIZED/NOT MATERIALIZED复制、未选分支、空域、bound元数据消去、合法低权限查询和cached RHS列撤权。围栏包括易变函数拒绝且序列未调用、cached撤权42501、私有函数直接调用42501，不能称作三个新增支持。

尚未证明的IncrementalSort、PARAM_EXEC投影及复制后不一致边界继续0A000；DISTINCT/聚合/HAVING/窗口/集合中间域、一般可失败RHS与行相关边界继续实施，没有据此请求架构决定或宣布总目标结束。

最终复制安全制品复验：runs/pg-resident-7x19itp6/nested-slice-acceptance.json / sort-demand-copy-stream.log通过16条原生产流错误顺序、12条原深层/精度/权限检查，加新16条排序错误、28条结果、15条动态计划检查及3条围栏；runs/pg-resident-8ryr0z3d/nested-cardinality-acceptance.json / sort-demand-copy-depth.log的既有13结果/3错误通过，含2/4/6/8层。sort-demand-copy-core.log的pg_adapter/module_boundaries 2/2通过（0.28秒）。Python语法、五份变更文档本地链接和diff检查通过；复用未变v68 Worker/协议及既有180项非排序参数切片证据，没有重跑无关全仓/性能/恢复。当前本地main重新核对仍e230bbf，未额外整合，未推送，总目标active。


## 嵌套参数切片：普通DISTINCT的完整输入需求

基线45ef7e1。复用上一批绑定Query快照与实际custom/generic PG规划元数据，扩展到含嵌套标量的普通DISTINCT：实际HashAggregate或直接消费完整Sort的Unique/有序Agg证明去重前消费全部输入键。固定PG17.4 nodeAgg.c::agg_fill_hash_table逐条读取至输入耗尽；nodeSort.c先读入并完成排序；nodeUnique.c只读取至下一不同值，故没有完整Sort的流式Unique不能套用普通标量两条原输入前缀。未证明的计划形状继续拒绝，不根据enable_hashagg或SQL语法猜测实际算法。

adapter在原生产流上计算错误类别和行号，保留原顺序首错；去重单独沿既有COUNT(DISTINCT value)加NULL存在性求基数，不能把状态列加进业务去重键，不能先去重就隐藏第三条输入错误。候选、状态及基数仍由v68守卫消费，无公共版本/Worker/PG core修改。普通DISTINCT只扩大已证明完整输入域，没有放开DISTINCT ON、流式去重、任意可失败RHS或聚合/窗口/集合中间域。

新增nested-slice-distinct独立PG对照入口，在custom/generic和enable_hashagg on/off下检查重复单值、有类型NULL、空中间关系、未选CASE、负LIMIT/OFFSET首错、第三条原输入错误；扩展NULL与非NULL混合的去重基数及NUMERIC(38,10)末位/非递归内联CTE复制。保存独立PG EXPLAIN JSON以核对实际HashAggregate与Unique/Sort路径，不把GUC设置本身当作算法证据。

首次distinct-demand-build.log构建通过，仅既有两处copyObject指针告警。distinct-demand-first.log / runs/pg-resident-55rd0d4k为64条PG结果和40条错误通过。扩展轮distinct-demand-final.log / runs/pg-resident-3o79cfc8因测试将NUMERIC内层两条相同值误当作可成功标量而失败，独立PG实际21000；这是测试预期错误，不是环境故障或cspark执行失败。改为分别以LIMIT1/OFFSET0与OFFSET1检查精度；不修改运行实现或SQL多行基数语义。普通矩阵仍覆盖LIMIT NULL的21000。

修正后distinct-demand-corrected.log / runs/pg-resident-m6iu4gfr/nested-distinct-acceptance.json实际70条结果、64条错误通过。保存的四份独立PG计划均为Unique/Sort；即使enable_hashagg=on也没有选择HashAggregate，外部覆盖断言明确发现这一证据不足。新增nested-distinct-hash专项以enable_sort=off且enable_hashagg=on引导另一候选，并在JSON内明确断言实际Aggregate/Hashed节点；原专项同时断言Unique/Sort。不能将GUC开关矩阵称作两种算法都已验。

同一运行制品的既有排序复验distinct-demand-sort-regression.log / runs/pg-resident-7caysm7h为16条首错、28条结果、15条动态custom/generic及3围栏通过；distinct-demand-scalar-regression.log / runs/pg-resident-w8h_vfgj为9条DISTINCT ON结果及3条基数错误通过。distinct-demand-core.log的pg_adapter/module_boundaries 2/2通过（0.29秒）。变化只在PG adapter及专项测试/文档，复用未变v68 Worker、协议、非排序前缀和深层证据，不重跑全仓、性能或恢复。

第一版强制Hash专项distinct-demand-hash.log / runs/pg-resident-ka3uats6在所有结果/错误对照后，仍因实际没有Hashed节点而覆盖断言失败，不能算Hash路径验收。独立PG-only EXPLAIN控制探针保存在runs/sql-foundations/distinct-native-xzifyqza/plans.json：内层ORDER BY在enable_sort=off时携带约1e10成本，整体仍选Unique/Sort；保留该原SQL矩阵，另增加无内层排序要求的普通切片，实际出现Aggregate/Hashed。此探针不执行cspark业务行。诊断进程因保持连接而在smart shutdown等待，已对该明确自建数据目录fast stop，未处理其他PG或删除证据。

最终Hash专项保留custom/generic、全部原去重结果/错误/空域/未选分支及NUMERIC/CTE检查，并逐份原生计划断言Hashed节点。运行实现另接受普通DISTINCT输出上的完整Sort：它也必须消费完整去重输出及其生产域；Result中无法证明的子计划投影仍拒绝。distinct-demand-hash-build.log重新构建通过，没有将enable_sort=off或测试SQL形状写成运行改写特例。

最终distinct-demand-hash-final.log / runs/pg-resident-jy093gof/nested-distinct-hash-acceptance.json实际38条结果、32条错误通过，两份custom/generic独立PG计划逐份确认Aggregate/Hashed；NUMERIC精度/CTE也通过。对先前runs/pg-resident-m6iu4gfr四份计划逐份复核Unique/Sort，70结果/64错误证据保留。最终代码仅额外接受DISTINCT输出上方完整Sort，不改变此前Unique/Sort分类、候选/状态降低或非DISTINCT排序分类；复用这些未变分支的上述结果，不重跑整个重复矩阵。distinct-demand-hash-core.log最终pg_adapter/module_boundaries 2/2通过（0.28秒）。Python语法、五份变更文档本地链接、diff检查通过。专项入口未改变CTest注册或移除原场景。未推送，流式DISTINCT及聚合/HAVING/窗口/集合域继续实施，总目标active。


## 聚合内嵌套标量：输入需求域基线

基线fd79317。新增nested-aggregate-audit诊断入口，不作为支持验收。原生独立PG与业务链路比较custom/generic、MAX/MIN/COUNT参数、恒假FILTER/按行FILTER、FILTER表达式本身含标量、聚合结果外CASE、HAVING计数和HAVING内嵌套聚合；内层参数切片覆盖LIMIT1/0/NULL和负LIMIT/OFFSET，中间输入含重复、NULL及空相关域。每项记录原SQL、参数、阶段和双方完整结果/错误；准入成功的项必须比较结果/错误，拒绝只能是明确0A000，不允许把诊断数叫作通过数。

aggregate-nested-baseline.log / runs/pg-resident-x96jymb5/nested-aggregate-audit.json共108项，cspark全部PREPARE 0A000。独立PG为44条结果、16条21000、32条2201X及16条2201W。恒假FILTER的12项均成功，包括负边界；聚合结果外CASE的12项只有4结果，另外8项仍执行聚合参数并报错。原JSON标签case_skip仅是早期测试名，入口现更名case_after_aggregate；不能把它解读为已跳过聚合输入。两种空域需区分：COUNT空输入为0，MIN/MAX为NULL；HAVING可把这一全局聚合行过滤掉。

源码：decorrelate_scalar仅在无分组、无聚合、无HAVING时调用lift_nested_scalar；volatile_computation随后拒绝未提升的cspark_slice_bounds/cspark_scalar_value。nested_error_relation也明确拒绝聚合/HAVING。现有逐行状态不能直接提升为分组输出字段，否则层级无效；也不能按错误类别MAX/MIN归并或先应用HAVING隐藏输入错误。下一实现应在聚合前为参数/FILTER分别提取候选、状态、原输入行位置，FILTER先确定参数需求（FALSE/NULL不消费参数），再按真实聚合输入域保留首错，聚合候选、输入错误与HAVING结果分别传递。聚合结果外条件不能反向跳过聚合输入；无输入必须沿既有empty_aggregate_value处理。仍属现有adapter/owned/master/Worker中的普通实现缺口，无架构阻塞，也不改变总目标。

本批仅增加可复现诊断与当前缺口证据；没有修改运行源码，不重跑引擎构建、已验收排序/DISTINCT或全仓回归。后续实现以这些原SQL及独立PG结果为基线，不修改用例绕过错误域。

最终诊断入口aggregate-nested-baseline-final.log / runs/pg-resident-5v18ty7k/nested-aggregate-audit.json复核仍为108个准入缺口、PG 44结果/16基数/32 OFFSET/16 LIMIT；标签与PG错误类别断言均更新后运行。Python语法、两份变更文档本地链接和diff检查通过。工作目标继续active，无推送。


## 全局聚合的嵌套标量输入、FILTER与HAVING状态

基线b02763f。沿既有输入Project/Window/Aggregate及v68守卫，接通全局COUNT/MIN/MAX内单个可失败聚合（同一聚合在SELECT/HAVING重复引用可共享）。先分别提升FILTER及参数候选/状态，FILTER为FALSE/NULL不消费参数，FILTER错误在参数之前；按行条件沿原需求选择状态。固定PG17.4 execExpr.c::ExecBuildAggTrans先发出FILTER检查，再计算参数。聚合结果外CASE不取消其聚合输入，故聚合状态独立于该CASE传递。HAVING候选与输入错误独立，HAVING为假也不能隐藏实际消费错误；空输入沿既有COUNT0、MIN/MAX NULL和缺组恢复。

状态不是类别优先级：三个类别分别MIN最早输入位置，再比较位置恢复首错。候选、错误及空/缺组的present保持分离。新字段都属于既有owned关系/表达式，没有新公共版本、Worker回调、PG core或bootstrap变更。完整纯度/词法范围/权限校验保留，未知函数、可失败纯候选、多个不同可失败聚合、当前全局查询自有CTE、显式分组/分组集/聚合内ORDER/DISTINCT、无法证明不会在custom规划中消去聚合的结果条件继续拒绝。它们仍是普通后续实现事项，没有据此请求架构决定。

首次aggregate-input-build.log新增copyObject返回类型、Expr参数及结构初始化告警已修正，最终aggregate-producer-checked-build.log仅两处既有copyObject指针告警。aggregate-input-first.log / runs/pg-resident-rta7eldy/nested-aggregate-audit.json首次108项全部进入EXECUTE、0项准入缺口，44结果及64错误与PG一致；仍是audit，不作为严格验收。

扩展严格轮aggregate-input-strict.log / runs/pg-resident-eroy163p发现真实首错错误：原第一行应报基数21000，cspark却报OFFSET。新引入的标量decorrelation连接会改变输出顺序，在连接后ROW_NUMBER不能代表原输入位置。修复为prepare_query在子链接转换前，给通过纯度检查的原生产流赋ROW_NUMBER，位置作为字段穿过后续生成连接；正常化聚合只引用该位置，不重新编号。字段映射按Query词法深度处理相关Var，原输入RTE/perminfo留在生产Query，外层字段按类型/typmod/collation重建。内置ROW_NUMBER、无分区/排序/偏移的原生帧及生产形状均显式检查，不单凭别名信任位置来源。没有更改失败SQL或按错误类别取MAX来掩盖反例。

最终aggregate-producer-strict.log / runs/pg-resident-_gaianvj/nested-aggregate-acceptance.json严格108项全部EXECUTE：44条结果、16条21000、32条2201X、16条2201W；另25项为10条结果、10条错误、1份owned bound断言、3条准入围栏及1条cached列撤权42501。覆盖首行LIMIT与后续OFFSET、反序OFFSET优先、首行基数、FILTER丢弃第一行及NULL FILTER、HAVING COUNT>10不隐藏输入错误、参数内未选CASE、NUMERIC(38,10)末位与非递归内联CTE复制；保存nested-aggregate.bound含LocalPlan68与既有延迟守卫。围栏为易变函数（序列未调用）、多个不同可失败聚合及参数化结果CASE；不能称作新增支持。mapped items/money路径正常执行后撤销price列，即使内层LIMIT0仍42501，验证包装未丢权限。

最终同一运行制品回归：aggregate-input-scalar-regression.log / runs/pg-resident-mmgg5jjy为既有6条结果及1条基数错误；aggregate-input-depth-regression.log / runs/pg-resident-w2iri83u/nested-cardinality-acceptance.json为13条结果及3条错误，包含2/4/6/8层；aggregate-input-sort-regression.log / runs/pg-resident-mq0ic671/nested-slice-acceptance.json为16条排序错误、28条结果、15条custom/generic动态检查与3条围栏。aggregate-input-registration.log预览pg_adapter/module_boundaries，aggregate-input-core.log实际2/2通过（0.25秒）。Python语法、五份变更文档本地链接与diff检查通过。仅PG转换新增关系组合，复用未变v68 Worker/协议及此前DISTINCT、类型和非排序180项证据，不冒充全仓/物理多机/性能/恢复验收。未推送，总目标active，后续继续多个聚合执行顺序与其他阻塞域。


## 固定相关键GROUP BY的聚合输入状态

基线12f04cc。复用上一批原生产流位置、FILTER参数掩码及按位置选择首错，将标量聚合扩到每个GROUP BY表达式都被原相关等值键固定的形状。生产位置仍在生成连接之前确定；构造纯输入子查询时清空其groupClause，分组保留在原聚合所属层，不能把它错误地下推到无聚合的输入投影。可见输出继续检查聚合结果需求，隐藏分组表达式由原grouped_correlation_keys及全量类型/纯度校验检查。该检查不能删除：未固定的额外分组键可能产生多个组，不属于单候选路径。

分组HAVING单独传递给标量结果消费者，输入错误独立保留；HAVING FALSE/NULL不让该组已消费的输入错误消失。不存在组时缺组候选直接为NULL，包括COUNT，不复用全局聚合empty COUNT0；存在组但参数全NULL/被FILTER排除时COUNT0仍有效。没有修改分组集、多个不同可失败聚合、聚合内ORDER/DISTINCT或PG transition先后顺序。

测试复用同一nested-aggregate框架，以nested-grouped-aggregate在原SQL插入固定b.k分组，独立PG给出实际分组/空组期望，不硬编码沿用全局聚合结果。custom/generic覆盖MAX/MIN/COUNT、参数切片、空域、NULL、FILTER、聚合结果外CASE、HAVING及首错/精度/CTE/缓存撤权。grouped-aggregate-build.log构建通过（仅两处既有copyObject指针告警）。grouped-aggregate-first.log / runs/pg-resident-2a8mjbwc/nested-grouped-aggregate-acceptance.json首次108项均EXECUTE、25项扩展通过；随后增加未固定b.s分组的显式准入围栏，进入最终范围验收。

多个可失败聚合继续是实现事项：固定PG17.4 prepagg.c按兼容性建立aggtransinfos并设置aggtransno；execExpr.c::ExecBuildAggTrans按transno读取pertrans构造输入求值。不能只按SQL显示顺序或先合并各聚合错误类别。后续可沿同一PG初始规划入口获取实际transition身份和共享/排序，再按输入位置与transition位置组合首错；没有据此要求另建规划系统或用户决定架构。

最终grouped-aggregate-final.log / runs/pg-resident-qv94jji3/nested-grouped-aggregate-acceptance.json严格108项均EXECUTE（44结果、16基数、32 OFFSET、16 LIMIT），另26项为10结果/10错误/4围栏/1 owned bound/1 cached列撤权42501。独立复核COUNT的实际输出为已有三组3/0/0、无输入相关域NULL，而不是全局空输入0。grouped-aggregate-global-regression.log / runs/pg-resident-btkb6i8w/nested-aggregate-acceptance.json原全局108项及25扩展通过；grouped-aggregate-outer-regression.log / runs/pg-resident-6hivguq0为既有6条组后结果及1基数错误。grouped-aggregate-registration.log预览检查注册，grouped-aggregate-core.log的pg_adapter/module_boundaries实际2/2通过（0.28秒）。Python语法、五份变更文档本地链接/更名聚合锚点及diff检查通过。仅PG转换与专项入口增量，复用未变Worker/v68协议及上一批深层/排序/DISTINCT证据，不重跑全仓/性能/恢复。不推送，总目标active。


## 多个可失败聚合的实际transition顺序

基线bbfa0f7。沿原始生产位置与v68状态，将多个COUNT/MIN/MAX可失败输入扩为按二元位置选首错：原输入行在先，同一行再按PG实际aggtransno。prepagg.c::preprocess_aggrefs登记AggInfo/AggTransInfo、兼容输入及共享状态，execExpr.c::ExecBuildAggTrans按transno计算每个FILTER及参数；不能先选SQL第一个聚合，也不能按错误类别优先级。各聚合分别携带首错类别与最早输入位置，合并时比较位置与transition。全局空聚合、固定键分组缺组与HAVING沿既有候选/状态分离契约。

复用同一编译私有cspark_sort_demand(text,text)承载PG阶段元数据，没有新函数签名、PG core、bootstrap或公共协议版本。只在原Query确实含聚合内子链接时采集聚合身份，普通无嵌套聚合不新增该依赖。通过既有总性/映射来源证明的原绑定Query快照在实际custom参数或generic空参数下调用固定standard_planner；原聚合用编译临时身份定位，读取实际aggtransno，所有PG计划/指针/快照及私有调用在owned转换前消去。实际转换Query恢复原源码位置。复制导致身份或transition不一致时明确0A000；缺少证明仍保留单聚合路径，不能用SQL位置猜测多个聚合顺序。aggregate标签与SQL输出别名分开识别，不让相同文本的用户列名被当作排序元数据。

首轮multi-aggregate-first.log / runs/pg-resident-wftsqx9c在首条正常EXECUTE为0A000 aggregate transition identity not preserved，保留为真实转换失败。固定PG17.4 outfuncs.c的WRITE_LOCATION_FIELD默认写-1，readfuncs.c也丢弃源码位置，故不能依赖序列化后的location。修复在未改写的解码Query上按同一遍历顺序重新赋编译身份，再进行原生规划；没有取消身份校验或在查找失败时假设无需求。multi-aggregate-identity-build.log重新构建后，multi-aggregate-identity.log / runs/pg-resident-2dyn510u实际44条结果、36条错误通过。

扩展multi-aggregate-extended.log / runs/pg-resident-9nj0eeg0/multi-aggregate-acceptance.json实际70条结果、72条错误通过，custom/generic及全局/固定键分组均覆盖。包括同一行OFFSET/LIMIT顺序相反、第一transition在较后输入行出错但后transition已在首行失败、FALSE FILTER跳过、共享输入、NULL/零/负边界、四个实际聚合的结果CASE、输出与HAVING的不同聚合顺序，以及NUMERIC(38,10)相邻末位、非递归CTE复制与特殊列别名。multi-aggregate.bound断言LocalPlan68、既有延迟守卫且不含cspark_sort_demand或PG Query树。随后只收窄身份采集到确含嵌套聚合的Query，避免普通聚合新增元数据依赖；进入最终同一制品范围回归。

非总性候选（如未证明安全的整数加法）、聚合内ORDER/DISTINCT、非固定分组/分组集、窗口/集合及可能消去整个聚合的参数化结果条件仍有缺口；快照总性或transition身份无法证明时也继续拒绝，不把上述142项当作全部聚合/SQL兼容或架构阻塞。

最终multi-aggregate-final-build.log构建通过（仅两处既有copyObject指针告警）；multi-aggregate-final.log / runs/pg-resident-5mna2a19/multi-aggregate-acceptance.json与multi-aggregate.bound实际70结果/72错误及owned元数据消去断言通过。multi-aggregate-grouped-regression.log / runs/pg-resident-mikbaypz为单聚合108项及26扩展；multi-aggregate-sort-regression.log / runs/pg-resident-3ld_ggbk为原排序16错误/28结果/15动态custom-generic/3围栏；multi-aggregate-count-regression.log / runs/pg-resident-g__i7k_s通过普通多参数COUNT partial/merge、完整DISTINCT域、NULL/空/FILTER及错误。原MAX+COUNT准入围栏仍是未证明总性的结果算术，已澄清测试名，不再称作所有多聚合门禁；四个聚合的CASE标签也改为four_aggregate_case，仅改报告名称，不改SQL/断言。multi-aggregate-registration.log预览pg_adapter/module_boundaries，multi-aggregate-core.log实际2/2通过（0.27秒）。Python语法、五份变更文档本地链接和diff检查通过。复用未变v68 Worker/编解码及上一批深层/其他SQL证据，不重跑全仓/性能/恢复。未推送，总目标active。


## 聚合结果控制：同次常量化与原生消去证明

基线a243238。接通参数化searched/simple CASE、多聚合结果CASE、常量COALESCE和严格NULL表达式造成的聚合消去。单次PREPARE按custom→generic→custom切换：实际PG仍保留的聚合，其输入不能被运行时未选CASE跳过；只有同次参数下的常量化明确移除原身份且实际原生计划也找不到transition，才返回编译无需求0。未证明的身份缺失/复制后不一致仍0A000，不能把所有查找失败当作不消费。

fold_aggregate_control仅作用于已通过既有总性/来源检查的原Query快照，以同次ParamListInfo构造PG PlannerInfo/PlannerGlobal，调用固定eval_const_expressions再检查身份；retained身份范围也显式验证，防止位置丢失被误认消去。实际standard_planner仍使用同次custom参数或generic空参数。所有快照及私有调用在owned前消去，无PG业务Executor、公共协议/Worker/Bootstrap变化。输出与HAVING中的同形聚合按各自身份判断，不能仅按equal表达式去重；单聚合无消去控制时保留原无元数据路径。消去需求在聚合结果状态/位置上掩码，纯候选及原RTE仍完整校验，权限与未知/易变函数不因分支未选而丢失。

aggregate-control-first.log / runs/pg-resident-0w62jlpg首次92结果/52错误通过。扩展aggregate-control-proof-build.log出现真实构建失败：新增contain_agg_clause缺少PG optimizer/clauses.h声明；该shell未在失败处停止，错误启动旧制品的aggregate-control-proof.log，已确认其PID后SIGINT停止，退出130，不将该轮计作验证。加入正确PG声明头并重新构建，aggregate-control-expanded-build.log成功；direct module边界检查通过。aggregate-control-expanded.log / runs/pg-resident-4jum3s9x实际182结果/70错误通过。

最终aggregate-control-final-build.log构建通过（仅两处既有copyObject指针告警），aggregate-control-final-boundaries.log直接检查220份源码/头文件的模块与include边界通过。aggregate-control-final.log / runs/pg-resident-a7kah46x/aggregate-control-acceptance.json实际252项：182条PG结果、70条2201X需求错误；全局/固定键分组、TRUE/FALSE/NULL、正/负边界，单次PREPARE的三次模式切换均覆盖。包含常量COALESCE、严格NULL消去，以及结果引用被消去但HAVING引用仍必须消费的情况。另3项为negative-bound常量消去结果及owned bound（不含cspark_sort_demand/PG Query树）、易变函数0A000且序列未调用、mapped money.price在custom TRUE消去聚合后缓存列撤权仍42501。没有把围栏称作新增支持。

aggregate-control-single-regression.log / runs/pg-resident-nqp6qyab为原单聚合108项及25扩展；aggregate-control-multiple-regression.log / runs/pg-resident-sm3mqq_h为原多聚合70结果/72错误；aggregate-control-sort-regression.log / runs/pg-resident-dkn4x1a9为16排序错误/28结果/15动态custom-generic/3围栏。aggregate-control-registration.log预览注册，aggregate-control-core.log的pg_adapter/module_boundaries实际2/2通过（0.26秒）。Python语法、五份变更文档本地链接及diff检查通过；不重跑未变Worker/v68编解码、深层、全仓、性能或恢复。

独立参数/布尔常量HAVING保留准入围栏，原parameter_result_control围栏已替换为parameter_having_control，因为结果控制已进入支持。PG17.4 planner.c 1009—1067对无聚合/易变/subplan的HAVING按分组条件移入或复制到WHERE；其他可折叠HAVING也须单独补输入域，不可把未选结果分支与未消费输入混同。此为下一普通实现事项，不请求架构决定，不收缩原八项目标。未推送，总目标active。


## 独立HAVING的输入域与结果过滤

基线4076924。按固定PG17.4 planner.c 1009—1067的规则，接入现有总性白名单内、无行引用/聚合/子链接或子计划/易变函数的独立HAVING合取项。原PG显式分组将其移入WHERE，全局聚合复制到WHERE并保留HAVING；adapter在原ROW_NUMBER生产位置之前复制输入谓词，并保留结果副本，统一恢复缺组/全局空聚合。谓词查询不变且已证明总性，重复求值不增加可观察行为，不是性能优化或另一套规划。

输入FALSE/NULL不计算聚合参数，不传播其负切片/基数错误；全局输出仍由HAVING过滤，不能留下COUNT0假结果行。TRUE且无匹配输入保留全局COUNT0、固定键分组无组标量NULL的区别。AND中的独立合取项可复制，含聚合和参数的OR/CASE等未证明混合域不拆。native常量化将HAVING变成永不TRUE时，在无分组集条件下按同一PG输入规则证明该查询目标/HAVING聚合无输入需求；实际原生身份未保留且该证明成立才返回编译0，其他身份丢失继续拒绝。RTE、列及函数权限仍保留，不删除校验。

having-input-build.log构建通过（仅两处既有copyObject指针告警）；having-input-first.log / runs/pg-resident-vkbiaywf为148结果/20 OFFSET需求错误。扩展having-input-final.log / runs/pg-resident-i9ctinw5/aggregate-having-input-acceptance.json实际420项：360条独立PG结果，21000/2201W/2201X各20条错误；custom/generic、全局/固定键分组、TRUE/FALSE/NULL、LIMIT1/0/NULL与负LIMIT/OFFSET，独立谓词、COUNT空域、正反AND聚合条件、常量false/NULL、多聚合均通过。另4项为literal negative-bound HAVING FALSE结果与owned bound（不含PG Query树/私有调用）、易变函数0A000且序列未调用、混合OR0A000，以及generic FALSE过滤后cached money.price列撤权42501。

收尾代码复核将独立HAVING的输入证明改强：输入层必须显式含同一谓词，否则立即拒绝，不能落入后续普通控制检查。该变更仅改变缺失谓词的失败分支，已验证匹配分支及非独立分支保持，故复用上述420项结果，不重跑相同矩阵。having-input-checked-build.log重新构建后，having-input-witness.log / runs/pg-resident-chl6x6um/having-input-witness.json的5项围栏通过，新增同名用户__aggregate_producer派生输入但未应用输入谓词的0A000检查，其余4项重新执行；不能把这个0项结果矩阵的聚焦入口称作420项重验。

新聚焦入口不删除或重排原测试注册。原parameter_having_control围栏现明确为mixed_parameter_having（HAVING参数OR COUNT），简单参数HAVING已由本批独立PG矩阵验收。其他含子计划/行引用、非总性谓词、分组集及混合需求继续补齐，未宣布全部HAVING/SQL完成或架构阻塞。

最终checked制品回归：having-input-single-regression.log / runs/pg-resident-24ol6ltr/nested-aggregate-acceptance.json为原单聚合108项及25扩展；having-input-multiple-regression.log / runs/pg-resident-e0llyqqr/multi-aggregate-acceptance.json为原多聚合70结果/72错误。having-input-registration.log预览pg_adapter/module_boundaries，having-input-core.log实际2/2通过（0.25秒）。另独立复核420项记录：TRUE时全局COUNT空域0、分组空域NULL；FALSE/NULL时COUNT也全部为标量NULL，无假结果行。Python语法、五份变更文档本地链接及diff检查通过。仅PG转换与专项测试/文档变化，复用未变Worker/v68协议及此前结果CASE、排序、深层证据，不重跑全仓/性能/恢复；未推送，总目标active。


## 混合HAVING：参数与聚合谓词的OR需求

基线5034517。继续普通实现事项，补全外部BOOLEAN参数与无独立控制的总性聚合谓词之间的OR（含反向OR与多个可失败聚合）。保留整个混合OR在聚合之后，不能拆入输入WHERE；沿已有同次custom/generic原生transition身份掩码状态，SELECT和HAVING中的同形聚合仍保留各自身份。参数TRUE不等于聚合输入未消费：原生计划仍保留的聚合须继续报告其负切片/多行标量错误；仅实际消去的聚合不消费。全局及相关键固定分组、空组/NULL和原权限校验不变。未增加公共计划、Worker或Bootstrap字段。

首次尝试直接允许所有已证明总性的混合控制，mixed-having-first.log / runs/pg-resident-5bzqmder捕获真实不一致：case_count / custom / FALSE / LIMIT NULL OFFSET0，PG全部NULL，C++误报标量多行。这不是环境故障。混合CASE常量化产生新的永不TRUE输入门控，但原生计划可能仍保留不可到达的聚合节点；只查transition存在不足以证明输入需求。已撤回该扩大，逐分支限制参数OR：参数必须是外部BOOLEAN，其余分支必须含聚合且没有独立控制；嵌套CASE/COALESCE、严格NULL等控制不因此开放。新围栏明确拒绝该失败CASE，未把错误结果计为支持。后续需证明实际原生输入门控，不列架构阻塞。

mixed-having-final-build.log构建通过（仅两处既有copyObject指针告警）。mixed-having-final.log / runs/pg-resident-2_huf_9w/mixed-aggregate-having-acceptance.json实际240项：102条独立PG结果、138条错误（PG的21000/2201W/2201X各46条，C++按消息核对类别，远端SQLSTATE仍可能XX000，不宣称错误码完全对齐）；涵盖正反OR、仅HAVING聚合、SELECT/HAVING两个可失败聚合、全局/固定键分组、custom/generic、TRUE/FALSE/NULL、LIMIT1/0/NULL和负LIMIT/OFFSET。另6项检查生产输入谓词缺失、FALSE HAVING owned wire、易变函数拒绝且未调用、可失败混合除法拒绝、失败CASE准入拒绝、cached列撤权42501。原mixed_parameter_having门禁已换为failable_parameter_having（COUNT除参数），不再把已支持参数OR列为门禁。

mixed-having-registration.log预览pg_adapter/module_boundaries；mixed-having-core.log实际2/2通过（0.47秒）。Python语法、当前四份文档本地链接与diff检查通过。没有改变独立HAVING匹配路径、结果控制和旧多聚合合并逻辑，复用5034517的420项独立HAVING、4076924的252项结果控制和此前142项多聚合证据；不称本制品重跑。未变v68 Worker/编解码、排序和深层证据也复用，不重复全仓/性能/恢复。总目标保持active，未推送。

最终回归mixed-having-single-regression.log / runs/pg-resident-h444dpz_/nested-aggregate-acceptance.json通过108项独立PG对照及25项扩展；mixed-having-witness.log / runs/pg-resident-9qokhpzh/having-input-witness.json通过5项既有围栏（0项结果矩阵，不冒称重跑420项）。最终diff、Python语法和五份变更文档本地链接检查通过。该完整参数OR边界独立提交，不把本批当作原八项目标完成。


## 混合HAVING控制：原生恒假输入门控证明

基线709b4f9，继续处理上批case_count已复现的普通实现缺口，不改变原八项目标。固定PG17.4的独立原生EXPLAIN证据为runs/sql-foundations/having-case-plan-SPzxQy/plans.txt：custom FALSE仍保留全局Aggregate和MAX transition，但直接输入Result的One-Time Filter为false；generic则保留CASE输出条件及正常VALUES输入。nodeResult.c 75—94在该一次性qual不为TRUE时立即返回NULL；不能把“仍能找到Aggref”视为已经消费参数，也不能把Aggregate输出qual为false当作输入为空。

新增aggregate_input_empty仅识别实际Aggregate直接输入Result，其resconstantqual列表明确含BOOLEAN常量false/NULL的情况；不使用估计行数或输出过滤、不猜未知子树。实际transition搜索在该节点给出无输入需求0，同时必须有原Query同次eval_const_expressions移除该临时身份的独立证明。任一复制位置的需求不一致仍明确拒绝；实际输入未知、身份丢失且无常量化证明等不默认0。上述元数据仍在owned转换前消去，Worker沿既有v68状态，不增加新wire/PG业务执行路径。其余总性/相关域/RTE权限证明保持。

接通总性参数searched/simple CASE、COALESCE和严格NULL混合HAVING，保留custom/generic差异；generic参数令最终HAVING为假也不能屏蔽已经消费的聚合输入。COUNT(*)<0等只有输出为假的谓词仍须报告参数错误。原参数OR路径保留；行相关控制、可失败表达式、非固定分组/分组集及未证明输入门控继续列明确实现缺口。原folded_case_input_gate_rejected围栏替换为row_correlated_case_gate_rejected，不再将已支持CASE列为拒绝能力。

独立EXPLAIN诊断首次initdb因宿主locale设置失败，属环境bootstrap错误；改为显式--locale=C --encoding=UTF8的新独立数据目录后成功，已确认pg_ctl fast停止，仅保留证据，不触碰已有部署。having-control-build.log编译通过（两处既有copyObject指针告警），having-control-first.log / runs/pg-resident-x8k8n8ad/mixed-having-control-acceptance.json首次360项：222条PG结果、138条错误及6围栏通过。随后只扩展验收，运行制品不变，增加仅输出恒假的反例、custom/generic原生计划门控断言、混合CASE literal owned wire和cached列撤权。

本轮只读复核本地main仍为e230bbf，HEAD..main仍为既有Q14/Q64 Dataset/Exchange/优化器及部署文档批次；未发生新的main整合，不能宣称最新main联合回归。该批未自动扩大为本轮性能优化。总目标active，未推送。

最终同一运行制品的having-control-final.log / runs/pg-resident-y91ghpwd/mixed-having-control-acceptance.json实际420项通过：246条独立PG结果、174条错误（PG 21000/2201W/2201X各58条，C++按消息核对类别，远端SQLSTATE仍可能XX000）。searched/reversed/simple CASE、COALESCE、仅HAVING可失败聚合、严格NULL及COUNT<0仅输出恒假均覆盖全局/固定键分组、custom/generic、TRUE/FALSE/NULL和正/零/空/负切片。两份实际原生计划断言确认只有custom FALSE的Aggregate直接输入Result含One-Time Filter false；独立复核相同case_count/FALSE/NULL,0，custom全NULL、generic报告21000，不能统一按执行参数短路。

另8项为缺失生产谓词证明拒绝、旧FALSE HAVING owned wire、易变函数拒绝且未调用、可失败除法拒绝、行相关CASE拒绝、独立HAVING cached撤权、mixed CASE literal negative bounds owned wire（v68且不含私有调用/PG Query）、mixed CASE custom FALSE消去输入后的cached money.price撤权42501。所有围栏按实际类别披露，没有把拒绝项记作能力完成。

最终同一制品回归：having-control-or-regression.log / runs/pg-resident-f62ujaw0/mixed-aggregate-having-acceptance.json为原参数OR 102结果/138错误及6围栏；having-control-multiple-regression.log / runs/pg-resident-dtcq_q3c/multi-aggregate-acceptance.json为70结果/72错误，多个transition按原行及实际顺序选首错通过。having-control-registration.log预览注册，having-control-core.log的pg_adapter/module_boundaries实际2/2通过（0.24秒）。Python语法、五份变更文档本地链接及diff检查通过。原独立HAVING420项、结果控制252项及原单聚合108项+25扩展为历史复用，本批不冒称重跑；仅本地双Worker及独立原生PG，不代表物理多机、最新main联合或全仓测试。未变Worker/v68、窗口/VALUES/类型、排序、深层、恢复与性能路径不重复运行。未推送，总目标active。


## 纯外层行HAVING：每个关联域的输入需求

基线bcdceae。按固定PG17.4 planner.c 1009—1067的输入移动规则，接通仅引用直接外层行、无聚合/子链接/子计划/易变函数且通过现有总性白名单的独立HAVING合取项。只对现有标量聚合EXPR_SUBLINK路径处理；GROUPING SETS、窗口、排序、DISTINCT、集合、目标SRF及根LIMIT/OFFSET不由该转换直接跨越。它不是把所有行相关HAVING宣布支持：含聚合的混合行条件、局部分组行条件与一般可失败谓词继续是普通实现事项。

correlation_operand_side==2证明表达式只有直接外层Var，可含已证明总性的常量/参数/布尔条件；保留整个合取项，不拆OR。将其从内层HAVING取出，普通关联标量转换成功后，以原条件IS TRUE的既有CASE包住候选和最终延迟错误守卫。FALSE/NULL时没有结果行，也不消费该域聚合输入错误；TRUE时完整消费；剩余聚合HAVING仍不能隐藏已消费输入错误。不同外层行即使关联键相同，其标志也不按键合并。NULL/缺组保留全局COUNT0与固定键空组标量NULL。原条件的列/函数引用仍留在外层，RTE/权限完整校验，无新协议、枚举、Worker或bootstrap变化。

首次row-having-build.log构建成功（仅两处既有copyObject指针告警）；row-having-first.log / runs/pg-resident-oy_iabm7/row-having-input-acceptance.json的420项为336条独立PG结果/84条需求错误及6围栏。扩展验收row-having-final.log / runs/pg-resident-0dciflvb运行到150项时，源码复核发现移除最后HAVING可能绕过旧路径由HAVING触发的整体RHS总性检查。确认本轮测试PID61619后SIGINT停止，退出130；这是修正准入证明前主动停止的未完成验证，不是通过或环境故障，不使用其部分输出充当最终矩阵。

新增仅本转换设置的require_pure_rhs上下文：嵌套错误状态提升后、普通关系转换构造连接前，候选生产关系及状态必须整体通过既有纯RHS校验。默认路径不改变，也不靠未选条件豁免。保留参数除零、过滤除零及外层HAVING除零的显式拒绝断言；未知/易变函数不消失。row-having-checked-build.log重新构建后，最终扩展480项和组合/权限围栏在同一运行制品执行；原停止矩阵不重命名为最终证据。

row-having-checked-final.log / runs/pg-resident-a29x9lx2实际完成16组×30=480项PG结果/错误对照，随后在新增failable_producer_argument围栏失败：测试错误地要求PREPARE立即拒绝，实际PREPARE成功。该进程退出1，不声称整入口通过。以新聚焦入口row-having-witness诊断EXECUTE：argument及filter两条均在EXECUTE以0A000 unsupported predicate SubPlan contract拒绝，未计算除零；改为检查实际拒绝阶段，运行源码/二进制不变，矩阵SQL与断言不变。

row-having-producer-proof.log / runs/pg-resident-u58w5x5q/row-having-witness.json实际0项基础矩阵、24项附加检查全部通过。包含不同外层标志/重复键与NULL的owned wire、普通/共享MATERIALIZED CTE、ROLLUP后消费、空外层、外层CASE，纯COUNT根LIMIT的custom/generic负/零/正/NULL初始化（PG负LIMIT为2201W，C++按消息核对，远端SQLSTATE仍可能XX000），可失败外层条件与参数/过滤生产者拒绝，以及mapped active为FALSE/NULL时money.price和active两处缓存列撤权42501。根LIMIT检查使用纯COUNT，不能外推为可失败聚合自身动态切片已全部支持。

最终矩阵日志的16次逐组完成计数、24项围栏、实际退出状态及制品SHA256分别核对并写入runs/sql-foundations/row-having-checked-evidence.json。复用上述已完成480项，不因围栏阶段断言修正重跑未变矩阵；这份组合证据明确保留原进程退出1及后续聚焦入口退出0，不把后者称为480项重验或原完整入口通过。

row-having-checked-correlated-regression.log / runs/pg-resident-j706z30g/correlated-subquery-acceptance.json通过既有关联标量/EXISTS的80项结果对照、7项准入围栏、3项分组域错误及参数/固定Q32/Q92检查；该既有入口还执行了共享绑定计划的selected、restart-lineage和budget三种恢复检查，均通过。这是该旧共享计划的恢复证据，不外推为新row-having.bound路径已单独恢复。该入口使用原有DuckDB/固定PG差异预期，不能称作80条新独立PG oracle；新行HAVING矩阵才使用独立原生PG。

row-having-checked-registration.log预览pg_adapter/module_boundaries，row-having-checked-core.log实际2/2通过（0.24秒）。最终Python语法、五份变更文档本地链接及diff检查通过；未变Worker/v68、窗口/VALUES/类型、排序和深层证据复用，不重跑全仓、性能或物理多机。实际支持限于能够沿既有等值关联聚合路径完成转换且生产者总性的范围，只有HAVING建立关联、含聚合的混合行条件、局部分组行条件及一般可失败RHS继续按实际缺口推进，不把它们称作架构阻塞。提交后未推送，总目标active。


## 只有HAVING关联的封闭全局候选与整数NUMERIC贯通

基线68f54e7。补上仅由独立外层行HAVING建立关联的全局COUNT/MIN/MAX：取出该输入谓词后，普通关联转换若原样返回，另证明候选无GROUP BY、整体总性且没有外部行/外部查询所属CTE绑定。external_candidate_binding按Query词法深度检查，嵌套局部Var和自有CTE不误认外部引用；越过候选范围的行或CTE绑定仍拒绝。无分组全局聚合经剩余HAVING后至多一行，可复用既有EXPR InitPlan/ScalarSubquery的零/一行契约，原外层条件仍决定NULL结果。没有放开多组候选或未证明的可失败输入，不引入Apply、另一套规划或PG业务执行。

同时补纯度证明的类型贯通：exact_decimal_cast保留原精确字面量规则，额外证明INT16/INT32/INT64字段或外部参数的完整有符号值域可写入目标NUMERIC(p,s)，要求整数位p-s分别至少5/10/19。只接受类型匹配的整数叶Var或PARAM_EXTERN，不能跳过整数转换下的可失败表达式；未证明的窄精度/舍入仍拒绝。该条件保证所有合法整数及NULL无损，不基于样本值或运行时捕错。

having-only-build.log构建成功，首次having-only-final.log / runs/pg-resident-a8rlvnvy在EXECUTE以0A000拒绝、未完成验收；源码确认缺少整数列NUMERIC扩宽的总性证明。补充完整值域规则后having-only-checked-build.log构建成功（两处既有copyObject指针告警）；having-only-checked-final.log / runs/pg-resident-eaac69yg完成108条PG结果后，独立PG oracle对测试写法-9223372036854775808::bigint报22003：类型转换先于取负，正数超界。改为合法的有类型字符串字面量保留同一INT64最小值，不改生产代码，不把测试SQL错误称作执行引擎失败。

having-only-typed-final.log / runs/pg-resident-4vg7uq8l实际完成14组×18=252条独立PG结果对照，涵盖空/非空输入、COUNT(*)/COUNT(value)/MIN/MAX、剩余聚合HAVING、NULL/重复/不同外层标志、custom/generic、参数复用及NUMERIC38和INT64→NUMERIC19边界。随后在附加wire围栏退出1：测试错误地要求LocalPlan68，而纯InitPlan组合按所需特性合法编码为LocalPlan52。修正该围栏，不改运行源/二进制或矩阵SQL，复用已完成252项，不把该进程称为完整入口通过。

having-only-boundaries.log / runs/pg-resident-vwfuncrg/having-only-boundaries.json实际0项基础矩阵、17项边界检查通过：INT16→NUMERIC5、INT32→NUMERIC10、INT64→NUMERIC(23,4)正负完整范围、custom/generic外部INT64参数的MIN/MAX/NULL、普通与ROLLUP消费者、自有MATERIALIZED CTE、owned LocalPlan52且无PG Query/私有需求调用、可失败参数/窄化/多组候选的显式拒绝、未选候选money.price cached撤权42501。runs/sql-foundations/having-only-evidence.json核对252逐组完成计数、17项边界、各自退出状态及制品SHA256；聚焦入口不冒称252项重验。

having-only-row-regression.log / runs/pg-resident-fnc866k7/row-having-witness.json为原行HAVING的24项边界；having-only-types-regression.log / runs/pg-resident-e0u7o5xi/typed-scalar-acceptance.json为8条独立PG结果及2条基数错误，均通过。having-only-registration.log预览pg_adapter/module_boundaries，having-only-core.log实际2/2通过（0.26秒）。最终Python语法、五份变更文档本地链接及diff检查通过。没有公共版本/Worker/Bootstrap变化；复用此前480项等值关联行HAVING、其他窗口/VALUES/类型及恢复证据，不重跑全仓/性能/物理多机。含聚合的混合行HAVING、保留外部CTE绑定的候选、多组或一般可失败RHS等仍是普通实现事项；没有最新main联合或所有SQL完成声明，未推送，总目标active。


## 外部非递归CTE候选：声明域与封闭依赖证明

基线04f9e54。补上仅HAVING关联的全局候选读取外层查询所属非递归CTE的路径。解析仍使用既有correlation_cte声明作用域，不复制外部定义到引用者，不改ctelevelsup、物化选项或共享关系。每个外部定义及其CTE依赖链独立证明无外部行/聚合绑定，Query与声明者Query联合标识证明键，防止同名遮蔽选错定义；活动链与节点预算拒绝循环/无界查找。该缓存只证明绑定独立，整条候选的总性仍由既有unsafe_grouped_rhs单独完整检查，不能把“已见CTE”当作安全执行。

首次cte-candidate-build.log构建通过（两处既有copyObject指针告警）；cte-candidate-final.log / runs/pg-resident-2aiypij6在EXECUTE拒绝0A000，未完成验证。定位到复制候选Query沿用了原Query的proof帧，检查入口增加了一层原Query，使外部CTE所属查询错误。改为显式candidate_scope={body,conversion->scope,...}，绑定独立与整体总性检查都使用复制体自身的词法帧。未通过放宽未知依赖、绕过校验或猜测CTE名称处理该错误。

cte-candidate-scoped-build.log重新构建通过；cte-candidate-scoped-final.log / runs/pg-resident-y_fv6gmm/cte-candidate-acceptance.json完整入口退出0，实际324条独立PG结果及7项边界通过。矩阵为默认/MATERIALIZED/NOT MATERIALIZED × 空/非空 × COUNT、外部依赖链MAX、同CTE重复JOIN COUNT × custom/generic × TRUE/FALSE/NULL × 三个绑定值。保留NULL、重复值、空全局COUNT0与不同外层标志，不只验证单次内联CTE。

7项附加检查为：引用者内部同名base=7但依赖链仍取声明域base=99、多层MATERIALIZED行生产者访问祖先CTE、ROLLUP消费者、owned wire不含PG Query或私有需求调用、捕获外层行的CTE在EXECUTE明确0A000、可失败CTE在EXECUTE明确0A000，以及未选外层标志下materialized money.price cached撤权仍42501。未把拒绝项当作支持，也不把CTE多行误当作候选多行；最终候选仍须无分组全局聚合保证零/一行。

cte-candidate-closed-regression.log / runs/pg-resident-l4zzr5sk/having-only-boundaries.json为原封闭候选17项边界通过（0项基础252矩阵，不声称重跑252项）。cte-candidate-registration.log预览pg_adapter/module_boundaries，cte-candidate-core.log实际2/2通过（0.27秒）。最终Python语法、五份变更文档本地链接和diff检查通过。源码只改前端证明与作用域，复用已有InitPlan/共享输入/ScalarSubquery，无公共版本、Worker、依赖或Bootstrap变化；复用其他窗口/VALUES/类型、行HAVING及恢复证据，不重跑全仓、性能、物理多机。行依赖CTE、含聚合的混合行HAVING、多组及一般可失败RHS继续是普通实现事项，递归工作表契约仍单独待讨论；未推送，总目标active。


## 普通分组局部HAVING：先过滤原始聚合输入

基线85d6e5c。固定PG17.4 planner.c 1009—1067对普通显式GROUP BY把无聚合/易变/subplan的HAVING合取项移入WHERE。新增move_grouped_local_having仅提前执行其中现有总性白名单内、只含本层Var的部分，并在子标量转换及stamp_aggregate_producer赋生产位置前完成。保留原表达式/类型、列/函数权限及局部字段身份，不将局部键替换为不同类型外层键，不新增规划器/算子或性能开关。剩余含聚合的HAVING继续过滤结果，不能隐藏已消费输入错误；groupingSets完整保留，不把subtotal条件移成输入过滤。

这使固定等值关联分组的可失败聚合参数复用既有原始生产位置/transition/延迟状态契约：local FALSE/NULL先移除该组输入，既不求聚合参数错误也没有COUNT0假结果行；local为TRUE但COUNT等剩余HAVING为假，仍保留实际输入错误。未证明总性条件与含聚合的混合局部条件不因此开放；普通非固定分组或一般可失败RHS仍依既有准入边界。

grouped-local-build.log构建通过（两处既有copyObject指针告警）；grouped-local-final.log / runs/pg-resident-ivbcmxqe/grouped-local-acceptance.json完整入口退出0：实际240项为180条独立PG结果、60条错误（PG 21000为12、2201W/2201X各24，C++按消息核对，远端SQLSTATE仍可能XX000）。六种MAX、COUNT、local AND聚合、多聚合、CASE、IS NULL OR局部谓词，覆盖custom/generic、四个阈值含NULL、五种正/零/空/负切片、重复外层键、NULL/缺组及负键；COUNT>1为假但输入仍请求的错误也保留。

该完整入口另9项附加检查通过：全部输入被过滤时literal negative-bound结果及owned wire、纯Group无聚合、复合固定键、INT32局部键与BIGINT 4294967297外层键（不能截断成1）、DATE分组键、外部MATERIALIZED CTE输入、非总性局部条件拒绝、分组集拒绝、过滤后money.price cached撤权42501。grouped-local-matrix.json是同轮基础矩阵原始数据检查点，最终结论以grouped-local-acceptance.json为准。

为覆盖该准备步骤在其他普通分组消费者中的交接，增加纯分组→目标generate_series及纯分组→ROW_NUMBER两条PG对照；运行源码/二进制不变。grouped-local-combination-boundaries.log / runs/pg-resident-1q8cunkq/grouped-local-boundaries.json实际0项240基础矩阵、11项附加检查通过，包含上述9项重验及新增2项，不冒称重跑240项。没有通过缩窄准备规则来规避窗口/SRF组合检查。

grouped-local-registration.log预览pg_adapter/module_boundaries，grouped-local-core.log实际2/2通过。Python语法、五份变更文档本地链接及diff检查通过。未改Worker/协议/依赖/Bootstrap，复用既有行HAVING、封闭CTE、类型、排序及恢复证据，不重跑全仓/性能/物理多机；未声明所有GROUP BY/HAVING或最新main联合验收完成。含聚合的混合行条件、未证明总性/一般可失败RHS等仍按普通实现事项继续，未推送，总目标active。


## 固定分组键的结果与混合HAVING控制（阶段性收尾）

基线0cfda67。AggregateControl按原GROUP BY目标结构匹配含本层字段的完整分组表达式，允许其参与聚合外结果CASE、键值输出和混合HAVING的OR/CASE/COALESCE/比较。完整表达式匹配不允许任意本层或外层Var；后续grouped_correlation_keys仍要求所有分组键都由关联等式固定，整体候选/错误状态仍通过总性校验。混合HAVING留在聚合后，结果分支不隐藏已消费输入错误；实际需求仍由同次custom/generic PG聚合身份、常量化及实际计划共同确认。没有更换规划/执行体系或新增公共状态编码。

mixed-group-build.log构建通过（两处既有copyObject指针告警）；mixed-group-final.log / runs/pg-resident-cadxpx66/mixed-group-control-acceptance.json完整入口退出0，280项为118条独立PG结果、162条错误（PG 21000/2201W/2201X各54，C++按消息核对，远端SQLSTATE仍可能XX000），另13项附加检查通过。覆盖HAVING键OR聚合、键CASE/COALESCE、HAVING可失败值比较键、结果键CASE、键值输出配可失败HAVING、多聚合，custom/generic、NULL阈值、空/重复/缺组及正/零/空/负切片。非固定分组和混合外层控制仍明确拒绝，未靠MIN/MAX合并多个结果组。

mixed-group-expression-boundaries.log / runs/pg-resident-1k79w5zh为49项附加检查；mixed-group-result-regression.log / runs/pg-resident-otzuve9n/aggregate-control-acceptance.json通过原182条PG结果/70条需求错误及3围栏。收尾代码复核把键许可限定为correlation_operand_side==1，仅常量/参数继续原控制逻辑，避免给旧常量分组增加需求元数据依赖。mixed-group-checked-build.log重建后，mixed-group-checked-boundaries.log / runs/pg-resident-bi_yq7hc为50项附加检查，新增常量分组配外层DENSE_RANK的旧需求路径。上述280/252矩阵中的分组键为本层Var（或无键许可匹配），新增限定不改变其已验证路径；明确作为历史复用，不宣称在最后制品重跑。

追加WHERE空输入探针mixed-group-null-source-probe.log / runs/pg-resident-3qwhz60q复现真实缺口：source_where/custom/NULL/1,0，PG六行标量NULL，C++0A000 aggregate transition identity not preserved。显式分组WHERE被同次参数常量化为NULL后，原生规划删除整个分组，旧身份消去证明仅看目标/HAVING，未证明零组。fold_aggregate_control现仅对普通显式分组额外常量化WHERE，FALSE/NULL合取项证明没有结果组，可移除该查询目标/HAVING身份；实际查询及standard_planner仍使用原快照。保留RTE/CTE来源，且仍需实际计划缺失身份或恒假输入门控共同确认。全局空聚合仍有一行，可能消费结果/HAVING子查询，因此不应用这条WHERE零组规则；分组集也不应用。

mixed-group-empty-build.log最终构建通过（两处既有copyObject指针告警）；mixed-group-empty-boundaries.log / runs/pg-resident-j1r577_9/mixed-group-boundaries.json完整入口退出0，实际0项基础矩阵、68项附加检查。含完整CAST键、参数CASE键和WHERE参数输入域三类36+18条custom/generic需求比较（包括custom消去MAX而generic仍报21000、NULL WHERE没有组）、常量分组旧路径、原组合/权限及非固定/外层/非总性/分组集准入检查。原生结果和C++结果/错误消息逐项对照，不把68项称作280项重验。

用户随后明确要求阶段性结束、不再扩展实现或启动测试。本批功能边界已有最终构建及68项边界验证，整理为独立提交；收尾指令后未启动任何测试、未追加pg_adapter/module_boundaries或完整回归，也不把此前280/252或其他模块历史结果当作最终制品全量通过。剩余混合外层行HAVING、行依赖CTE、一般可失败RHS/多组及未证明需求域等普通实现缺口仍保留；递归工作表、非内联UDF和TIMESTAMPTZ日历时区权威仍需另行讨论。未经授权未推送，原目标按用户要求暂停，不标为全部完成。侧聊新增的开源借鉴计划不属于本批提交，也不授权自动续作。
