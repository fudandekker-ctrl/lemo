# 原生业务查询统一公共 Analyzer

以下为公共 Analyzer 的早期接入记录，原生开关仅描述当时的入口；生产规划与语义绑定职责见[规划总览](../design/planning.md)。

## 当时的实现

原生入口此前按SUM、AVG、VALUES、子查询等feature选择是否调用公共Analyzer，并保留简单查询的linear导出。
这会让普通查询仍依赖PG初始结果类型，例如整数除法或AVG，不能作为统一语义内核的终态。

现在所有准入的native业务SELECT都建立scope、收集子查询并调用同一metadata-only Binder分析，
再回填公开声明与缓存类型。所有aggregate沿同一原生descriptor路径；生产和分析均使用binder_types资格。
新产出的查询壳一律LEMO_NATIVE_QUERY_4/composition，刷新同路；旧_2/_3私有查询壳reader及PG Plan转换生产链已删除；公开历史值协议reader独立保留。
不修改PG本地非业务查询、Catalog、表事务、Attempt或输出选择权威。

顺序仍是原ACL收集与检查→安全SQL UDF展开→固定来源元信息分析→公开声明重写→缓存/Portal绑定。
普通算术和聚合结果由固定DuckDB Binder决定，adapter只保语法、身份和明确公共域准入，不另行推断类型。

## NUMERIC provenance

metadata NULL对无typmod NUMERIC使用的DECIMAL38,0是私有占位，不能借公开声明回填绕过参数域合同。
在实际Binder字段已返回、尚未native_apply回填前，公开NUMERIC结果检查原目标树的无约束NUMERIC Param来源；
显式fixed-NUMERIC cast只切断自己的子树。最终实际DOUBLE的AVG/除法不误拒。
保原整数SUM私有宽域到38位公开边界例外，不扩大到任意HUGEINT/NUMERIC输出。

## set 类型探测的词法身份

嵌套集合分支的类型探测不能把复制的Query当成无父scope的新root；原PG `ctelevelsup`
仍指其真实祖先，且含SubLinks时Binder需要完整词法root。实现为metadata-only复制真实root，
按原scope图的唯一owner位置替换集合子树probe，再重建scope图并按复制Query身份定位目标。
固定PG的IGNORE子查询标志仍会copyObject子Query/CTE，因此普通metadata改写后重新连接
scope拥有的RTE/CTE/SubLink Query；probe快照沿这些明确边逐层克隆，不依赖可能漂移的裸Query指针匹配。
set/CTE/derived列声明通过一个公共读取helper复制既有set公共列声明，不另做类型推断。
不修改原Query、CTE层级、MATERIALIZED标记或业务owner，也不把CTE内联。
目标set结果增加分析专用恒等投影，复用已有私有expression observer逐列取实际Binder类型，
不误读外围root的结果Schema；该投影不进入生产查询或新协议。

固定PG17.4 `parse_relation.c::GetCTEForRTE` 按父ParseState解析 `ctelevelsup`，
`nodeFuncs.c::query_tree_mutator` 提供递归复制Query/RTE/CTE节点机制。本项沿用这些词法规则，
只将编译时身份映射到已有owned作用域。新增 `native-set-scope` 聚焦MATERIALIZED CTE、
derived UNION/INTERSECT、相关scalar/EXISTS、外围不同宽度结果及generic/custom Describe；
`20261029T233720Z-bd4f56e6`的pg_native_set_scope通过：4组查询、generic/custom与4组绑定值，包括CTE本体为set及重复引用。保原生结果行袋、稳定Describe和严格公共类型门禁。

## 验证

新增pg_native_analyzer集中验证普通整数除法→DOUBLE、加法类型、AVG/空域、SUM及generic/custom参数类型边界。
`20261029T232831Z-e101805e`的pg_native_analyzer通过，包含经PG DSN的CLI SQL原生编译与固定来源核对。联合验证曾覆盖既有native VALUES、关系、子查询、生成器、TIES、UDF、INSERT和生命周期；set词法专项的独立通过证据见上一节；`20261029T233758Z-65391251`的pg_native_lifecycle、pg_native_insert、pg_native_subqueries、pg_native_sql_udf、pg_native_values、pg_native_with_ties及documentation通过。`20261029T234126Z-afb1a391`的旧pg_native_query已完成结果、Describe、缓存、ACL与Portal至取消场景；其取消fixture仍等待旧Hash桶任务，而Auto实际派发Broadcast task0，整项未通过。fixture已按实际Broadcast消费者证明更新，待下一批稳定制品补验；不将部分通过记为整项通过。
默认GUC、新CLI业务入口及旧PG Plan转换退出已实现；历史本地执行通过显式入口隔离。整体交付仍取决于集成验证和最终验收，见[完成清单](native-planning-completion.md)。

## 当时的新业务默认切换

原生准备现在为新业务默认。`off` 仅使新的业务准备明确拒绝，不再产生旧 PG 物理计划；
非业务 PG planner 保留。有效的既有 generic native 缓存可继续执行，缓存失效/custom 重新规划仍受门禁。
固定 PG 17.4 `plancache.c` 的 GetCachedPlan、RevalidateCachedQuery、CheckCachedPlan、BuildCachedPlan
区分缓存复用和重新规划；采用该生命周期，不在 Execute 时重新解释已有载荷。
新增 native-default 专项检查默认、缓存/off、新准备拒绝、系统查询与 EXPLAIN。`20261029T235558Z-db2dfef1`的pg_native_default、pg_native_analyzer与pg_native_set_scope通过；整链路pg_native_query仍单独补验。

`20261030T003959Z-a1633718`的pg_native_query整项通过，覆盖结果/Describe、generic/custom缓存、ACL、Portal、Auto Broadcast消费者取消及off新准备拒绝。本轮未复现输入下载超时，不将其等同于传输故障根因已关闭。排序窗口夹具对ROLLUP产生的真实NULL与subtotal NULL增加n作为排序次键，使last_value的末行有确定定义；没有改变引擎求值或降低断言。
