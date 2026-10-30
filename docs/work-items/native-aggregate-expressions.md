# 原生聚合调用、DISTINCT / FILTER 与统计函数

基线 `e8ab4ff`，整体迁移M2聚合批次。前端 owned 聚合调用独立保存函数、参数、
DISTINCT 和 FILTER，master直接构造固定DuckDB FunctionExpression；不通过名称后缀
编码聚合语义，不手写状态公式或另一套Analyzer。整体目标仍以[迁移跟踪](native-planning-completion.md)为准。

## 原生构造与分布边界

Native Query v13 / composition5 的 `NativeQueryAggregate` 由当前块的
`__cspark_native_aggregate`一基引用消费。原生builder递归构造FunctionExpression的children、
filter和distinct；Binder负责类型、函数绑定及嵌套聚合限制。聚合描述的参数和过滤器不准再次
引用聚合或窗口；聚合结果可在投影、HAVING、聚合后排序以及后续窗口表达式中消费。

不按PG nominal NUMERIC(38,0)提前强制转换SUM/AVG或统计中间值。公开输出类型通过原查询
实际CAST表达，固定DuckDB Binder仍决定函数返回类型。新统计、DISTINCT/FILTER沿已有完整组
Hash或全局Gather；Join已经证明完整分组时可继续融合完整聚合。`partial.cpp::eligible`
保持原五类函数白名单，显式拒绝Distinct、Filter、OrderBy及未证明的状态模式。
不能凭函数名字相近就进入局部/最终状态路径。

## 固定源码与采用差异

实际读取固定DuckDB **2.0.0** 归档，来源及SHA沿[原生规划设计](../design/duckdb-distributed-planning.md)：

- `parser/expression/function_expression.hpp`：构造器原生拥有children、filter、order_bys、distinct。
- `planner/binder/expression/bind_aggregate_expression.cpp` 145–219：先绑定过滤器及参数，
  FILTER转BOOLEAN；273–294将distinct和filter交FunctionBinder的原生聚合绑定。
- `planner/expression/bound_aggregate_expression.cpp` 135–170：原codec保存return_type、children、
  函数catalog身份、aggregate_type(203)、filter(204)、order_bys(205)及state_export(206)，
  反序列化重建并保留返回类型。已有Worker的LogicalAggregate白名单/codec已支持这些布局，
  本批不需要新Task能力或修改片段格式；不是仅因同名算子而推断兼容。
- `test/sql/aggregate/aggregates/test_covar.test`：pair NULL、单行sample NULL、population 0、
  两参数及错误元数；`test_stddev.test`：singleton/NULL组、sample/pop区别与分组。
- `test/sql/aggregate/aggregate_state_export/test_covar_export_state.test`及stddev状态测试为
  上游存在状态能力的线索，但本批不据此开放这些函数的分布partial资格，也未运行上游测试。

普通计算采用固定DuckDB原生语义，不复制PG聚合执行算法。REGR_COUNT的原生UInteger计数容量、
多参数COUNT的元组NULL/全部参数求值和GROUPING SETS字段不由本批顺手开放，另批明确合同。
前端PG函数权限、依赖与参数缓存规则保持，由前端实现记录补充其精确源码依据。

## 规划与执行测试

新增16种原生聚合表达式的真实执行、codec、NULL/empty与完整全局域校验，
并检查实际仍含DISTINCT/FILTER/新函数的调用不误入PartialAggregate；原生完成去重后plain聚合允许原资格。owned v13同时携带grouped
count-distinct/filter、stddev_pop、covar_pop与bool_and；编译器实例销毁后在独立接收实例恢复，
执行真实源侧参数/过滤投影再喂给最终聚合，避免猜测中间列顺序或跳过实际计算。

集成验证见下文，不把源码阅读当运行证据。


## 前端与语义依据

实际阅读PG17.4 `primnodes.h` 439–508与`parse_agg.c` 104–224，Aggref保留原OID、
普通非junk参数、DISTINCT/FILTER/star及split状态；导出描述不改原Query/OID权限依赖。
DuckDB `bind_aggregate_expression.cpp` 145–159/218–219/273–294沿原生绑定filter和DISTINCT，
无自建Analyzer或函数名后缀。`test_corr` 中零方差`corr(1,1)`为NaN；新路径采用该DuckDB结果，
不同于旧路径为兼容PG额外转NULL的guard，不声称旧PG所有退化统计结果逐值一致。
网络/PG比较明确区分NULL与NaN，有限数采用容差，并用线性样本独立公式核对统计方向和分母。

准备报告 `runs/test-runner/20261029T162642Z-ede4c36e/report.json` 编译/配置/注册通过。
首轮七项报告 `runs/test-runner/20261029T162826Z-cbe05f5d/report.json`：4/7通过。
其余三项被新增的“SQL有DISTINCT就不得出现任何Partial”及“组合必是HashAggregate”断言阻住。
补诊断报告 `runs/test-runner/20261029T163132Z-1604de72/report.json` 显示COUNT DISTINCT
先Hash完整去重(scope3)，再对去重后的plainCOUNT做Single/Gather state阶段(scope4)，实际结果已正确。
固定DuckDB `multi_stage_aggregate_rewriter.cpp` 103–143、169–242、766–821确认该顺序及混合聚合的CTE/Join改写。
不禁用优化、不改变partial生产资格，测试改按真实BoundAggregate调用和完整域检查。
网络新增14case含独立公式及丢输出重算；PG新增17case、10次绑定及原OID撤权。
选定native_fragment、native_fragment_network、pg_adapter、bound_plan、pg_native_query、typed_execution、module_boundaries：
覆盖描述/缓存/作用域、原生分布完整域与实际Worker/PG；协议和调度未变，沿用已验Task18/恢复权威。
不作全仓、生产容量、spill或HA结论。

## 优化后聚合与分布资格

补充实际读取固定DuckDB2 `optimizer/multi_stage_aggregate_rewriter.cpp`：
`CreateDistinctBranch` 169–242 先按原group、distinct参数及FILTER列去重，
`CreateFinalAggregate` 103–143 将后继聚合改为NON_DISTINCT并重绑参数/filter。
混合distinct与普通聚合在766–821可生成共享CTE和多个聚合分支，再连接结果。
`test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test` 10–33、43–77覆盖
shared input、mixed distinct、NULL分组及次数。

因此不能用原SQL中出现DISTINCT来禁止整个计划的所有partial节点。去重必须先在完整等价类完成；
之后真实图若已成为无filter、无distinct、具有原状态合同的plain COUNT，可安全进入既有partial/final。
统计函数仍不能仅按原始描述名获得partial资格。混合分支的完整Single原生区域也是合法完整域，
不能要求每个带GROUP BY的原始查询最终都必须是HashAggregate。


补验发现并纠正测试职责：该owned mixed fixture实际七阶段，三个HashAggregate产生完整group结果，
最后用HashJoin连接，符合上游多分支改写。原单元假定两阶段聚合、只重放最后一个stage不成立，
现保留真实raw聚合执行与v13 codec/compile覆盖，并对整个DAG和全部独立恢复的片段检查合同；
并未禁用优化或修改生产分布策略。

补诊断 `runs/test-runner/20261029T163404Z-0eb95f02/report.json` 进一步确认owned混合查询为
七Stage共享CTE、完整组聚合与最终HashJoin，不是两Stage聚合。单元改为逐Stage在独立实例恢复并
核对输出types/字段及source身份；保留16类raw聚合实际执行。整个owned DAG的值语义由PG与网络组合验证。
网络逐一恢复每个Partial图，检查实际BoundAggregate无distinct/filter/order、普通函数、
STATE_EXPORT/状态类型以及get-state/combine回调；完整去重之后的plain聚合不被错误禁止。
所有改动为测试前提修正，引擎与优化策略未改。

三个受影响入口补验报告 `runs/test-runner/20261029T163816Z-5fe7369c/report.json`：
native_fragment与native_fragment_network通过，PG新增聚合/参数/原OID撤权全部通过，
在后半段历史Join聚合拒绝列表发现count DISTINCT和FILTER仍期待拒绝。
将这两条改为实际结果对照（ROLLUP和未定标SUM拒绝保持），仅补验PG：
`runs/test-runner/20261029T164031Z-ff4db3b6/report.json`：通过，63.87秒。
七项选定入口均有有效通过证据：原四项组件复用首轮，规划/网络用结构修正后的三项补验，PG用最终报告。
生产实现自首轮后未变；之后均为真实优化形状与新准入测试预期修正，不重复无关通过项。
本记录与实现本地提交，不推送；未切默认或合并main。


## COUNT参数向量与REGR_COUNT

基线 `c313dfa`。Query16/Composition8补普通COUNT2..100参数与REGR_COUNT双参数，
聚合保留DISTINCT/FILTER，窗口保留plain/FILTER；窗口DISTINCT另行准入。
plain调用映射为原生count_star FILTER(original_filter AND每arg IS NOT NULL)，
DISTINCT映射为count(DISTINCT struct_pack(具名参数))并保留同一filter。
STRUCT外层非NULL不代表全部字段非NULL，故不能省略参数NULL条件；不将FILTER下推成关系WHERE。

固定源码：项目 `scripts/pg_frontend.py` 注册count(any,VARIADIC any)，结果/状态BIGINT；
PG17.4 `pg_proc.dat` 的REGR_COUNT公开int8、FUNC_MAX_ARGS100及原绑定/函数权限保留。
DuckDB2 `count.cpp` 的BIGINT state/result；`regr_count.cpp`与header使用uint64状态但UINTEGER输出，
Finalize超UINT32报错；原生 `combine_aggr_count_overflow.test`亦覆盖该边界。
因此REGR_COUNT明确采用BIGINT COUNT兼容映射，不宣称与窄kernel全值域相同，不靠外层CAST掩盖。
已读 `struct_pack.cpp`、`distinct_aggregate_data.cpp`与struct/distinct/NULL相关测试，
采用原生字段类型比较及去重，不做文本拼接key或旧PG求值guard。

内部STRUCT不开放公共类型。Join左右及outer-extension候选均在移动子树前预检Exchange类型，
不支持则保留完整原生区域；1个最终Task以Gather取得全部来源，保留原图自然Hash契约，
复用typed execution已有完整输入分支与旧Worker验证，不重新解释Single/Hash标签或增加Task能力。

准备 `runs/test-runner/20261029T173133Z-429426b4/report.json` 通过；
所选 `native_fragment/native_fragment_network/pg_adapter/bound_plan/pg_native_query/module_boundaries/documentation`
报告 `runs/test-runner/20261029T173422Z-ed034e98/report.json` 全部通过。
网络11例含真实NULL/tuple去重/组合/窗口及丢输出重算；PG20例含100/101参数边界、
generic/custom、BIGINT Describe及原COUNT/REGR_COUNT撤权；独立片段与Exchange不公开STRUCT。
小数据与类型/状态边界证据不代表实际40亿行容量验收。
