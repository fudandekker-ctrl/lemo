# 普通 COUNT/MIN/MAX 关联标量的 master 迁移

日期：2026-10-28。提交基线 `4affb7e`，同一worktree还包含已验证、未提交的外层INNER JOIN增量。用户要求持续推进adapter只做翻译；本片继续迁移全局聚合标量，不将首片或第二片视为整个目标完成。

## 范围与语义

根查询普通关系或已准入的两表INNER JOIN投影上，单层、单普通关系RHS、直接同类型Var等值关联；允许单个无分组 COUNT(*)、COUNT(直接本地列)、MIN/MAX(已有有符号整数/BOOLEAN/VARCHAR直接列)。COUNT结果为BIGINT，不将其参数类型当输出类型。HAVING、DISTINCT、FILTER、计算参数、聚合后一般计算、分组和嵌套等继续原路径。

adapter保留原参数化SubPlan及Aggregate；沿已有v6编码原聚合，不生成按域分组/回接/空值补偿。`is_bound_scalar_aggregate`共享准入检查约束结构，master的candidate分解保留聚合种类及类型化参数，字段别名保持结果类型。必须lowering提取参数键，生成按键聚合，LEFT JOIN回接原外袋；普通标量仍使用原候选+基数守卫。

全局聚合与分组不同：空输入 COUNT 是0，MIN/MAX是NULL；按键分组缺组后不能直接把COUNT当NULL。master用组的非NULL行数标记，在原消费点构造缺组/存在组的CASE。COUNT(列)在存在组且全NULL时也是0；重复外层行不合并，NULL键继续遵守严格等号不匹配。这个CASE保留可空右字段的保守合同，避免改变外层CASE/比较/算术的nullable。没有放松类型校验或新增运行时Apply。

PG可能将 b.id=a.id AND b.id=c.id 转为一个本地键条件及参数一=参数二；master把后者保留到回接谓词。参数不等或NULL时缺组恢复仍正确，不向adapter追加SQL形状转换。仅支持实际看到的纯参数等式，不宣称任意外部谓词都可拉起。

## 固定上游源码与测试

- Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`DecorrelateInnerQuery.scala` 聚合分支的COUNT bug说明、`handleCountBug`、`evalAggregateOnZeroTups`及alwaysTrue存在标记；Suite中的等值关联MIN、`SPARK-43780`关联COUNT分组与属性对照。另外实际读取 `SubquerySuite.scala` 的 `SPARK-15370` SELECT/WHERE 回归（含重复外行、NULL键和COUNT缺组0）。采用分组键/外部属性分离、缺组值补偿；不用JVM/Catalyst，也不把Spark默认开关作为PG语义开关。
- PG **17.4** 本地固定源码：`subselect.c::build_subplan`的parParam/args；`nodeAgg.c`无输入时AGG_PLAIN仍投影、分组无输入不输出的分支；`nodeSubplan.c` EXPR_SUBLINK的单行结果/多行错误合同。原PG绑定、权限和初始Plan仍是交接入口。
- DuckDB **2.0.0** 固定源码归档SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：`flatten_dependent_join.cpp::PushDownAggregate`检查全局分组、补空输入聚合和marker/replacement；`test/sql/subquery/scalar/test_scalar_subquery.test` 中普通标量、非关联聚合COUNT表达式及关联SUM对照（不是本片关联COUNT缺组的直接测试证据）。本项目仅在master选定子集处理零元组默认值，不导入DuckDB完整delim/域执行；Worker继续既有局部聚合。未运行任何上游测试，未全面审计其全部去关联规则。

## 契约与失败边界

BoundPlan v6不增加字段、LocalPlan不增加节点/版本；只扩大可验证的RHS语义形状，旧v6 reader可明确拒绝新Aggregate形状，不承诺混合版本运行。未消解标记仍不能进入Worker。

全局聚合以上只允许直接别名；嵌套聚合、聚合后过滤/一般输出计算在master拒绝，PG不准入这些形状以保留原支持。分组、DISTINCT、FILTER、SUM等继续旧转换；没有以新增拒绝替换已有SQL能力。聚合参数限定总性直接值，有限消费、外部CASE/COALESCE及旧复杂错误状态保持各自合同，不承诺所有可失败聚合已迁移。

## 开发期结果与修正

- 首次编译缺少AGGKIND_NORMAL定义，改用同文件既有普通聚合kind表示后构建通过；两处旧指针类型警告保持，未借机清理无关代码。
- 初次PG及master聚焦同时发现COUNT非NULL字段进入LEFT JOIN输出后未扩展nullable，校验拒绝stale column schema；修正与既有计数字段一致。
- 下一轮PG CASE发现直接COALESCE零补偿会改变子表达式nullable而使外层CASE合同不一致；改用存在标记CASE，未放松校验。
- 双侧同键测试实际复现PG派生的参数间等式，原本地键提取拒绝；修正为回接约束，保留原严格等值/NULL合同。
- COUNT(*)/MIN/MAX版本聚焦2/2通过39.05秒；再增加普通COUNT列、多种参数类型与NULL后2/2通过32.63秒。之后明确区分聚合参数与结果类型，最终验收须以最新制品为准。

新增测试沿既有bound_subquery与pg_scalar_boundary入口，覆盖codec、关闭可选优化、输入不可变、非法聚合/计算拒绝，独立PG oracle、COUNT0与MIN/MAX NULL、不同参数类型、重复外袋、参数间约束、准备语句、权限、分支和WHERE消费。停PG后的COUNT保存图同时含匹配与缺组，以原保留选中输出、重启丢输出lineage修复、Attempt预算拒绝三模式验证，不新增生产故障注入。

最终准备全部消费者构建、模块边界、Python、文档/差异与注册检查，选择累计受影响的9项：module_boundaries、pg_adapter、bound_subquery、bound_plan、pg_scalar_boundary、pg_correlated_subquery、pg_scalar_consumers、pg_deferred_scalar、pg_domain_adoption。最终9/9通过，138.46秒（JUnit `runs/adapter-count-boundary/final.xml`）；本轮全部消费者构建、注册逐项比对、Python编译、局部文档目标和差异检查通过。新专项含36条聚合SQL对照、11条Join SQL及原首片场景，原/Join/聚合三种保存图各3恢复模式均通过；证据 `runs/pg-resident-5m9hr_sq/`。源码与执行制品SHA在验收前后相同（`final-manifest.json`）。下游wire/恢复权威未改，不重复全31矩阵或全仓；未验证完整上游或物理多机部署。

日志与原始失败在 `runs/adapter-count-boundary/`，源码参照也复用 `runs/adapter-join-boundary/upstream/`。未提交、未推送；聚合一般输出/分组、嵌套、共享CTE和有序切片仍在待迁移范围。

## 后续增量

本页9/9是普通聚合制品的历史验收。COUNT单列DISTINCT的后续迁移与最新制品证据见[下一片](adapter-distinct-boundary.md)，不将旧制品结果拼成新制品验收。
