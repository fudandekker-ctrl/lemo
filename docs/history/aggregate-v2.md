# BoundPlan v2 聚合契约与交付记录

> 历史快照：整理前的文档，保留原始基线、反例、临时范围与验证引用。v2 协议兼容约束仍按版本读取；其中 SQL 拒绝项不代表当前入口能力。 本页不定义当前架构、当前能力或后续任务；当前入口见[文档导航](../../README.md)。


> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

状态：已实施并通过 P04 最终验证，证据见 [交付记录](../work-items/P04-result.md)。公共 v1 及既有单 SUM 行为保留。v2 是显式新版本，不扩改旧 v1 文本的含义。固定来源、字段 ID、类型编码、快照和失败发布规则沿用既有公共接口；不传递 PG OID、指针或任意 SQL。

## 查询和数据空间

链路：真实 PG analyze/rewrite/planner → 受限 Plan/Expr 导出 → 经校验的 v2 → 局部聚合 → 按键 Shuffle → 最终合并并发布检查后的结果 → 独立 HAVING/输出投影阶段。一个表、可选 WHERE、最多一个直接字段分组键。无分组时使用单一最终消费者；有分组时按 DuckDBHash 分区，相同值及 NULL 键必须落入同一分区。

来源字段 ID、聚合结果 ID、最终输出 ID 是不同名字空间。分组和聚合参数引用来源字段；HAVING 与最终投影引用分组/聚合结果 ID。聚合结果槽包含 HAVING 专用、未出现在 SELECT 中的聚合。适配器可去重同义聚合，但不能按显示别名猜测绑定。相同来源字段具有非连续 ID 或投影顺序改变，不能改变参数含义。

PG 物理 Agg 的分组、聚合、qual 与其真实子计划字段槽需要显式解析；允许为分组出现的内部 Sort，但不把局部 Sort 当全局排序能力。遇到未知计划节点或无法还原的引用则拒绝。导出前检查原绑定表达式，避免 planner 常量折叠隐藏不支持函数。PG 临时表不复制业务数据；不声称已具备分布式成本优化。

## 聚合状态与结果

| 函数 | 参数 | 局部状态 | 合并 | 最终类型 / NULL |
|---|---|---|---|---|
| SUM | INTEGER/BIGINT（公共 API 另兼容 scale=0 DECIMAL，PG 来源不开放） | nullable DECIMAL(38,0) | 有界 SUM | DECIMAL(38,0)，无有效值为 NULL |
| COUNT(*) | 无 | 非空 BIGINT 计数 | DECIMAL(38,0) 有界加和，再检查 BIGINT | BIGINT，非空，空输入 0 |
| COUNT(列) | 任一已支持基础字段 | 非 NULL 的 BIGINT 计数 | 同上 | BIGINT，非空，空/全 NULL 为 0 |
| MIN/MAX | INTEGER/BIGINT/DATE/TEXT | nullable 同类型值 | 同函数 | 同参数类型，空/全 NULL 为 NULL |

BOOLEAN 可分组和 COUNT；PG 没有内置 MIN(boolean)/MAX(boolean)，不伪造替代。TEXT 使用私有 PG 的 C 环境与 DuckDB 二进制文本语义；不接受自定义 COLLATE，需用实际包含 Unicode、大小写、重复文本的用例验证后才能标已支持。日期仅覆盖双方可一致表示的有限 DATE；无穷日期等既有拒绝边界保留。

分组键保留来源类型和可空性，NULL 作为一个分组。聚合结果除 COUNT 外均可空，直接投影继承结果槽约束。最终输出名称需要满足现有 Schema 唯一性；重复名称须显式起不同别名，不静默改名。

无分组空输入返回一行：COUNT 为 0，其他聚合为 NULL；有分组空输入返回零行。HAVING 为 FALSE 或 UNKNOWN 都不保留该组；对无分组也同样适用，因此 HAVING 可把全局聚合的一行过滤为零行。所有聚合（含 HAVING 专用）先完成类型/范围检查，再过滤，不能用 HAVING 隐藏溢出。

SUM 的局部与最终值都必须在 ±(10^38−1)，超界报错、不发布最终结果；局部溢出不能因其他分区抵消而被接受。COUNT 超出 BIGINT 报错。底层 DuckDB 累加器自身溢出也传播为失败。

与 PG 的明确差异：PG SUM(INTEGER) 为 BIGINT、SUM(BIGINT) 为无界 NUMERIC；本契约两者统一 DECIMAL(38,0)。HAVING 针对采用后的有界类型求值。PG 导出类型必须经适配器显式转换，不直接当作后端结果类型。

## M02 原生 lowering

当前公共 v1/v2 计划经 `build_bound_graph` 生成 DatasetGraph v2，再统一划分类型化 Stage。单表投影、Filter、局部/最终聚合、HAVING 和最终投影均进入 Worker 的原生逻辑计划；不依赖生成计算 SQL。独立验收边界保证所有聚合状态在 HAVING 和输出裁剪前检查。

COUNT 的原生局部结果为 BIGINT，最终合并先使用 DECIMAL(38,0)，然后以类型化 Coalesce(0) 和受检 BIGINT 转换恢复空值/范围契约。计数非负，任何局部计数超过 BIGINT 也必然使最终计数超过 BIGINT，因此提前失败不改变成功结果集合。保存的 ExecutionPlan v3 显式记录新的局部 Schema；旧 v1/v2 恢复仍按旧 DECIMAL 状态和 SQL 契约执行，不静默解释成新状态。

真实 PG 聚合聚焦测试已在该路径通过：包括 Unicode TEXT、BOOL/DATE 分组、全部函数、WHERE/HAVING、隐藏聚合、空输入、类型及固定内部/外部来源。对应完整 M02 验收仍待任务全部完成，见 [实施进度](../work-items/M02-progress.md)。

## v2 编码与校验

沿用 CSPARK_BOUND_PLAN 前缀，format_version=2、semantic_version=1。Scan/可选 Filter 与来源绑定保留；聚合根新增以下结构，然后编码最终 outputs：

- group 0/1；存在时为一个带结果槽 field 和来源列 expr 的 PlanOutput。
- aggregates N；每个条目有函数名 sum/count/count_star/min/max、结果槽 field、argument 0/1 和可选来源列 expr。除 count_star 外必须恰好一个参数。
- having 0/1；存在时为引用聚合结果空间的 BOOLEAN expr。
- outputs：最终 field 与列引用 expr；不把显示名作为结果槽身份。

聚合根节点在 v2 编码为 aggregate；v1 的 sum 编码及全部验证不变。v2 额外允许 decimal 常量表达式，类型固定 DECIMAL(38,0)，仅符号和最多 38 位十进制整数；用于 PG HAVING 的 NUMERIC 常量，不支持小数、无穷或指数原文。整数到 NUMERIC 的 PG 隐式无损加宽在适配器显式消解，任意函数/显式 CAST 仍拒绝。

拒绝未知版本/节点/函数、错误参数数量/类型、来源/结果空间混用、重复槽 ID、非法 NULL 声明、无分组的普通列投影、未知 HAVING 引用、错误引用类型及尾随内容。保持原协议大小、深度与表达式总数上限。

## 验收清单

1. 单元：codec 往返；v1 仍原样可读；所有上述畸形计划拒绝；非连续字段 ID 与隐藏聚合绑定。
2. 真实 PG：各函数与多聚合、WHERE/HAVING 组合、COUNT 差异、隐式数值转换、未投影聚合；明确拒绝 DISTINCT/FILTER/AVG/窗口/多字段分组。
3. 真实两个 Worker：跨文件/分区重复键、NULL 键、全 NULL、空文件/空快照；全局恰好一行和分组零行；多个分区设置均正确。
4. 独立 oracle：与单机 DuckDB 双向 EXCEPT ALL；逐项检查输出类型/可空约束。针对采用语义另外核对 PG SUM 类型差异，不把 DuckDB 对照当作完整 PG 兼容。
5. 溢出：局部 SUM、跨局部合并 SUM（包括 HAVING 专用）；失败无最终文件。COUNT 范围校验可用受限状态合并测试，不伪造海量真实行 benchmark。
6. 真实故障：发现 Worker 后杀死真实进程，验证换 Attempt 完成，最终结果无重复贡献。
7. Catalog：真实自有与外部表，编译后推进 head，旧查询仍固定旧快照，新解析读新版本。
8. 页面：动态目录/原演示 PG 聚合样例，实际 Stage、结果、日志和历史绑定；原生入口继续工作。
