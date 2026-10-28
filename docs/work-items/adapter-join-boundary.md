# adapter 剩余职责清单与外层 INNER JOIN 标量迁移

日期：2026-10-28。基线 `4affb7e`，分支 `codex/architecture-boundaries`。用户要求继续收回adapter里的通用关系改写；固定slot后置，本项不涉及成本统计或AQE诊断改动。

## 剩余职责清单

| 当前入口 | 尚未迁移的语义 | 本轮决定 |
|---|---|---|
| plan_adapter.c::decorrelate_scalar_existing | 聚合标量、分组外层、空输入补偿、HAVING及部分EXISTS降低 | 保留；COUNT空输入0、SUM空输入NULL、缺组和按需求值须独立证明 |
| correlated_ordered_relation / correlated_slice_relation / correlated_global_slice / correlated_distinct_relation | 排序、去重、LIMIT/OFFSET及有序错误需求 | 保留，不以普通Join替代消费边界 |
| decorrelate_domain / domain_lower / domain_cte_input | 一般相关域、嵌套、共享CTE及词法字段回接 | 保留，仍需更完整的owned作用域合同 |
| pg_operator_graph.cpp::attach_params 及既有标量/Mark降低 | 未迁移SubPlan/InitPlan消费、部分基数与真值关系生成 | 新保留语义路径绕过相关转换；其他范围暂留 |
| 两侧limit_scalar_projections等保护 | 旧范围的有限消费证明仍在adapter；新范围在master | 不为统一代码而提前扩大语义范围 |

这些路径最终仍生成一份计划；同一过渡期计划可以包含旧范围已转换的关系和新范围未消解描述，不能解释成两份执行计划。第一片仅迁移单关系外层，没有完成整个去关联职责迁移。

## 第二片范围与调用链

选择两个普通关系的显式 INNER JOIN，投影消费简单、单层、纯单关系RHS、直接同类型Var等值的非聚合单列标量。沿首片支持的有符号整数/BOOLEAN/VARCHAR、NULL/重复及CASE/COALESCE合同。不开放外层WHERE/ON内标量的新迁移、外连接、分组、CTE、嵌套、窗口或RHS切片/聚合；这些继续已有路径。

```sql
SELECT a.id, c.id,
       (SELECT b.amount FROM items b
        WHERE b.id = a.id AND b.amount = c.amount)
FROM items a INNER JOIN items c ON c.id = a.id;
```

`decorrelate_query`区分投影消费与WHERE/HAVING；`master_scalar_outer`只做准入，保留原PG Query/SubPlan。PG可能把标量直接放进Join Plan targetlist，因此 `GraphAdapter::project` 将这份输出列表忠实拆为原InnerJoin/NestedLoopJoin与单独Project，谓词仍属于原Join，重映射输出及标量参数中两侧字段；仅携带被投影引用的字段。没有产生候选MIN/COUNT或去关联回接，未推下标量消费。

该语义Project继续使用原BoundPlan v6 → master::lower_bound_subqueries，master生成候选分组计数与LEFT JOIN并保留消费点守卫。主关系不要求是单Input；已有通用降低不需新增分支。没有改变公共编码、LocalPlan版本、Worker能力或运行时Apply，也没有frontend链接master规划库。

## 固定上游实际读取

Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

- `DecorrelateInnerQuery.scala::apply` 接收LogicalPlan outerPlan，并依据inputSet/属性映射处理外部引用；返回消解关系及回接条件，不按一个物理来源限定语义。
- `DecorrelateInnerQuerySuite.scala::check`核对消解后无OuterReference及回接条件。实际读等值Filter、表达式外引用和`join with correlated equality predicates`，后者是内查询Join的对照，不能冒称它直接验证了本项目外层两表切片。

PG **17.4** 本地固定 `optimizer/plan/subselect.c::build_subplan`：parParam/args按序生成；Var、PlaceHolderVar、Aggref等输入表示由PG调整层级。项目继续在PG对象有效时解析绑定，不按同名字段或PG参数号猜作用域。

采用属性身份与外层关系分离、按序导出参数的机制；保留项目原PG初始Plan入口和按消费点基数错误。不搬JVM/Catalyst，不用Spark规则取代PG错误消费合同。此片未改DuckDB表达式/执行器，复用首片已查的2.0.0候选/计数及条件求值机制；未新审计全部DuckDB代码、未运行任何上游测试。Spark源文件保存在 `runs/adapter-join-boundary/upstream/`。

## 开发验证及实际失败

1. master手工v6测试增加外层InnerJoin及跨两侧参数，codec往返、原图不变、关闭可选优化仍可编译，原InnerJoin与新LEFT JOIN都保留。
2. 首次真实PG专项失败：PG把标量放进InnerJoin输出，原v6消费校验拒绝（unsupported scalar consumer）。master手工图已通过，不能代替PG真实形状证据。修正为上述纯翻译Project拆分，不放松消费校验或将改写搬回adapter。
3. 随后 bound_subquery / pg_scalar_boundary **2/2通过，18.70秒**；包括独立PG oracle、外层重复袋、两侧绑定、错误、权限、custom/generic参数、保留旧范围以及停PG后两种保存图各三类恢复。
4. 之后优化私有Join输出仅保留所需字段，并补充双标量、混合新旧范围、NULL文本、空外层和WHERE旧路径场景；以下最终验收须覆盖最新制品。

最终准备完整构建、模块边界、Python语法、文档/差异和注册标签检查。选定 module_boundaries、pg_adapter、bound_subquery、pg_scalar_boundary、pg_correlated_subquery、pg_scalar_consumers、pg_deferred_scalar，覆盖准入、C/owned翻译、主链消费和未迁移路径；新保存图恢复直接在扩展专项中运行，不因未改的下游协议重跑全31场景或全仓。

## 最终验收

全部消费者构建、模块边界（234个源/头文件）、Python语法、文档本地目标、diff及7项注册检查通过。最终选定 **7/7通过，83.13秒**，没有跳过或最终产品/环境失败。验收前后源码、脚本及主要二进制摘要一致；开发首次PG消费形状失败与修正日志保留。

扩展专项在两个注册Worker环境中与独立PG17.4 oracle对照；覆盖双侧参数、重复外袋、NULL、双标量、混合新旧范围、空输入、CASE/COALESCE、LIMIT0/有限消费、多行错误、custom/generic准备语句与权限。结构断言要求新范围导出v6及未消解描述、输入BoundPlan不含已降低的scalar_value；关闭所选可选规则后物理段无未消解描述，master单测关闭全部可选优化仍编译。外连接/聚合/外层WHERE专项确认仍走旧范围并与PG结果一致。

停PG后，原单关系及新增Join保存图分别通过选中输出保留、Worker重启丢输出后的lineage修复、Attempt预算拒绝三种恢复；没有新增生产故障注入。证据在 `runs/adapter-join-boundary/`（构建、注册/选择、JUnit/日志、源和制品摘要、results.json、joined-acceptance.json），原始PG/恢复现场路径见results.json。

未承诺任意外层关系、全部聚合/去关联迁移、性能或多机验证；未提交、未推送。

## 后续增量

上述清单与7项验收属于第二片当时制品。普通COUNT/MIN/MAX后续迁移及累计制品的最新验证见[第三片记录](adapter-aggregate-boundary.md)，不以第二片7/7替代新实现验收。
