# 聚合状态与结果参考

本文解释当前聚合共同契约，具体函数和类型组合见[能力矩阵](../development/capabilities.md)。仍受支持的 BoundPlan v2 格式见[当前兼容读取说明](protocols/bound-plan.md#v1v3-兼容读取)，其旧 SQL 限制不定义当前准入。

## 字段与计算域

输入字段、聚合结果槽和最终展示输出分开。分组键与参数绑定实际子输入 ID；HAVING/最终投影使用结果身份，隐藏聚合也必须完成校验。PG 展示标签允许重复，内部 Schema 保持唯一，不能用显示名称推断槽位。

| 结果 | 类型和空域 |
|---|---|
| COUNT | BIGINT NOT NULL，空输入为 0，多参数要求整对/整行均非 NULL |
| SUM(integer/DECIMAL) | nullable DECIMAL(38,s)，整数输入 s=0 |
| SUM(DOUBLE) | nullable DOUBLE |
| MIN/MAX | 保持输入类型，空/全 NULL 为 NULL |
| AVG 与既有统计 | 按已采用契约返回 nullable DOUBLE；统计状态能否合并单独判断 |

无分组空输入返回一行，普通分组空输入零行。HAVING 的 FALSE/UNKNOWN 都过滤组；GroupingSets 的空集合、重复集合和 GROUPING 位另按[语义参考](sql-semantics.md#aggregation)处理。

## partial/merge 与验收

只有实现了正确状态及合并契约的函数才能拆分。平均数不能直接相加；DISTINCT 需要完整去重域，统计最终标量不能充当局部状态。多键合并须保留全部键和正确状态偏移。

SUM 的声明精度和底层累加器范围在局部及合并处验收；局部已经溢出不能因其他分区抵消而变成成功。COUNT 合并与 BIGINT 范围受检，空计数经 COALESCE 归零。错误不被 HAVING/输出投影/TopK 短路隐藏。

独立验收边界在当前 Worker 任务内实现，不以额外切 Stage 代替。失败或未选中 Attempt 的贡献不能累加，固定来源不随重试或 HAVING 改变。

## FILTER、去重及权限

FILTER 保留组域，保护可失败输入，只将有效参数交给聚合。多参数 DISTINCT 按完整参数向量去重，REGR_AVGX/AVGY 保留 PG 整对 DISTINCT 域。窗口 FILTER/DISTINCT 仍拒绝。

降低到其他内置函数后仍保留原 SQL 函数 EXECUTE 权限，不要求用户取得仅用于实现的函数权限。PG 类型与已采用结果差异见[差异清单](type-semantics-differences.md)。

实现/原始反例和版本验收见[演进工作项](../work-items/architecture-evolution.md)，历史 P04 的独立 HAVING Stage 和单键限制仅用于解释旧制品。
