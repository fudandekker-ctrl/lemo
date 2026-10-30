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

### 可选原生规划的状态路径

`cspark.native_planning` 对已证明的 plain COUNT、数值 SUM/AVG 和固定宽度 MIN/MAX
使用 DuckDB `EXPORT_STATE`、`combine_aggr`、`finalize`。AVG 合并原生 count/sum 状态，
不平均分区均值；不为此路径重新实现聚合 buffer。文本/BLOB 等变长 MIN/MAX、缺少状态
类型或 combine callback 的实现，以及其他未证明组合，保持原完整组 Hash/Gather。

局部状态值经固定 DuckDB 值 codec 交接为 BLOB，函数/参数/类型身份与构建版本受检；
类型化 NULL 状态不同于缺失状态信封。局部状态只进入既有选中 Attempt 的输出链，
重算和最终合并不获得另一份输出选择权威。HAVING/最终投影在状态合并和 finalize 之后执行。
空输入、NULL、数值边界及失败重算的实际证据见
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)，状态协议见
[Task v9](protocols/task.md#task-v9-聚合状态片段)。

## FILTER、去重及权限

FILTER 保留组域，保护可失败输入，只将有效参数交给聚合。多参数 DISTINCT 按完整参数向量去重，REGR_AVGX/AVGY 保留 PG 整对 DISTINCT 域。窗口 FILTER 支持受控类型化 CASE 降低，先按帧/EXCLUDE 选行，再按原谓词保护参数；空帧不求谓词，恒 NULL 参数也不能隐藏可失败谓词。窗口 DISTINCT 仍未开放。详细求值边界见[SQL 转换契约](sql-foundations.md#window-filter-case)。

降低到其他内置函数后仍保留原 SQL 函数 EXECUTE 权限，不要求用户取得仅用于实现的函数权限。PG 类型与已采用结果差异见[差异清单](type-semantics-differences.md)。

聚合、HAVING 与状态降低的职责见[SQL 转换契约](sql-foundations.md#分组聚合与-filter)，不以历史实验的图形或版本限制当前实现。
