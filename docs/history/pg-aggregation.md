# P04 PG 聚合使用与验证记录

> 历史快照：整理前的文档，保留原始基线、反例、临时范围与验证引用。旧私有编译入口、单键限制和负例属于 P04 基线。 本页不定义当前架构、当前能力或后续任务；当前入口见[文档导航](../../README.md)。


> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

P04 最初扩展显式 PG 路径；本轮默认 SQL 已统一走同一 PG 编译器。历史能力记录见 [P03 能力矩阵](pg-frontend-capabilities.md)，精确交接规则见 [聚合 v2 契约](aggregate-v2.md)。

## 查询示例

```sql
SELECT key,
       COUNT(*) AS row_count,
       COUNT(value) AS valid_count,
       SUM(value) AS total,
       MIN(value) AS minimum,
       MAX(value) AS maximum
FROM "lake.sales".payments
GROUP BY key
HAVING COUNT(*) > 0;
```

页面选择自有或外部目录表，载入「分组与多聚合」或「全局多聚合」示例后执行。固定演示入口 `p01.catalog_orders` 同样支持新能力。目录绑定、精确 ID 和历史快照沿用 [控制台说明](../guides/deployment/console.md)。新聚合需要本切片构建的 cspark；旧制品会拒绝 v2，不会回退。

命令行沿用 `tools/pg_frontend/catalog.py --config FILE --table catalog.namespace.table --sql SQL --execute --worker HOST:PORT ... --binary BINARY --deps PG_DEPS --output NEW_DIRECTORY`。不经过 Catalog 的固定演示入口仍可用 compile.py --source orders 编译后注册匹配五字段 Parquet。

## 支持与限制

- 一个来源表，0 或 1 个直接字段分组键；支持 INTEGER、BIGINT、TEXT、BOOLEAN、DATE 的键与 NULL 分组。COUNT(*)、COUNT(任一基础字段)、多个 SUM，以及 MIN/MAX 可组合。SUM 输入 INTEGER/BIGINT；MIN/MAX 输入 INTEGER/BIGINT/DATE/TEXT。PG 不支持 MIN/MAX(BOOLEAN)，这里也不引入替代语义。
- WHERE 继续采用原基础谓词。HAVING 支持分组键或聚合结果与整数/有限日期等已支持常量的比较，AND/OR、IS NULL/IS NOT NULL；允许 HAVING 引用未投影的聚合。字符串比较、NOT 和任意函数仍未开放。
- 正常常驻 PG 的 SUM 输出为 DECIMAL(38,s)，整数输入 s=0；历史私有 fixture 的 SUM 为 DECIMAL(38,0)，空/全 NULL 为 NULL；COUNT 输出非空 BIGINT。MIN/MAX 保持输入类型，空/全 NULL 为 NULL。无分组空输入返回一行；分组空输入零行。HAVING 按 SQL 三值逻辑过滤，也可过滤掉无分组聚合的一行。
- PG SUM(INTEGER) 为 BIGINT、SUM(BIGINT) 为 NUMERIC，本实现有意采用统一的有界 DECIMAL(38,0)。PG 内置聚合结果和无损隐式整数→NUMERIC 转换由适配器映射，不代表任意 CAST 已开放。HAVING 的 NUMERIC 常量暂限不超过 38 位的整数值，拒绝小数和非有限值。
- TEXT 聚合/分组采用私有 PG 的 C 环境和 DuckDB 二进制文本语义，测试包含 Unicode、组合字符、大小写和重复文本。显式 COLLATE 拒绝，不承诺任意 locale 或非确定性排序规则。
- 不支持 DISTINCT 聚合、FILTER、聚合内 ORDER BY、窗口、自定义聚合、分组表达式或 GROUPING SETS。当前结果 Schema 需要唯一列名，多个同名聚合应分别起别名。单独 GROUP BY 而没有任何聚合状态仍拒绝。

## 实际执行

v1 投影/过滤/单 SUM 继续原样编码和执行；需要新能力时使用显式 v2 聚合根。PG 导出真实 Agg 及其 Plan/Expr，解析 Hash/Sorted/Plain Agg 和为分组出现的内部 Sort 子计划；未知节点明确拒绝。原分析表达式在规划前也检查，不能让常量折叠绕过能力拒绝。

v2 保留来源字段、聚合结果槽和最终输出三个 ID 空间，PG 列槽转换回稳定来源 ID。局部任务按文件聚合，产生每个函数的独立状态；分组通过既有 DuckDBHash Shuffle 到最终合并任务。无分组只用一个合并消费者。

最终合并是独立 Stage：先检查并发布所有聚合结果，再由第三个 Stage 执行 HAVING/投影。这样优化器不能通过短路过滤或裁掉隐藏列，掩盖已经发生的 SUM 溢出。SUM 在局部和最终合并都检查 38 位范围；底层 HUGEINT 溢出同样失败。COUNT 最终转换检查 BIGINT 范围。失败不发布 result.parquet。

任务沿用已有 Attempt 选择、Shuffle 副本和重试，不累加失败/未选中的尝试贡献；固定快照不随 retry/HAVING 改变。没有新增 AQE、网络或 Catalog RPC 格式。

## 验证入口

- `bound_plan`：v1 兼容、v2 codec、ID 空间和畸形结构拒绝；生成的 COUNT 合并 SQL 在合成状态行上检查 BIGINT 最大值及越界，明确不是海量行性能测试。
- `bound_aggregation_network`：两个真实 Worker，分组/全局多聚合、NULL/空、隐藏 HAVING、局部和合并溢出、真实 Worker 死亡后换 Attempt。
- `pg_aggregation`：真实 PG，文本/布尔/日期/整数分组、多个函数、COUNT 参数、隐式加宽、HAVING 隐藏状态，双向 EXCEPT ALL；真实自有/外部 Catalog 编译后推进表头，旧/新查询分别验证。实际查询 PG 的 pg_typeof，核对 adopted SUM 类型差异。
- 原 `pg_bound_plan` / `catalog_frontend` 继续验证既有来源和 v1 行为；新增能力对应的旧拒绝用例改为仍不支持的 AVG/多键分组，不把新能力错误留在负例中。
- 控制台回归增加动态目录的分组多聚合/HAVING，核对实际三个 Stage 与固定快照。

最终构建、完整回归、浏览器证据及未验证项见 [P04 交付记录](../work-items/P04-result.md)。

正常 resident PG 新增 AVG：共享 converter 展开为 SUM/非 NULL COUNT，空输入或全 NULL 通过 CASE 返回 NULL，其余最终除法返回 DOUBLE；局部平均值不参与合并。相同参数的显式 SUM/COUNT 复用状态。原私有 fixture 的范围保持，类型差异见[独立记录](../reference/type-semantics-differences.md)。
