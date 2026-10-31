# SQL 使用指南

普通业务 SQL 通过已部署的 PostgreSQL frontend 执行。先按[部署指南](deployment/frontend.md)启动服务、绑定来源，并确认查询表名与 Foreign Table 映射一致。[能力矩阵](../development/capabilities.md)统一维护支持范围，[语义参考](../reference/sql-semantics.md)解释关键行为。

## PG 客户端

```sh
psql 'host=/tmp/cspark-frontend port=55432 dbname=postgres' -c 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM business.orders GROUP BY user_id HAVING COUNT(*) > 0'
```

可使用 Simple Query、Extended Query 和 SQL PREPARE/EXECUTE。参数、只读事务、Schema 刷新和升级要求见[frontend 指南](deployment/frontend.md)。没有全局 ORDER BY 时不承诺结果顺序；有并列排序键时也不自动保证唯一顺序。

## CLI 与解释计划

业务 SQL 通过 PG frontend 提交到常驻 master；用 SQL `EXPLAIN` 取得 master 规划结果。已编译的 NativeQuery 也可通过 `cluster-submit MASTER ID --native-query FILE --principal ROLE` 提交。参数内容必须是原生查询，旧 `--bound-plan` 参数和历史 BoundPlan 均不再受支持。

已移除本地 `sql`、`explain`、`insert`、`run-aggregate`、`run-join`、`aggregate`、`self-test`、`cluster`/`cluster-join` 和直接指定 Worker 的表查询命令。Worker 使用 `join-worker MASTER BIND ROOT` 注册；客户端不能直派任务。表目录与提交状态的管理命令不代表 SQL 执行入口。

### 原生路径的选择与诊断

`cspark.native_planning` 默认开启，所有新业务准备使用原生路径。
`SET cspark.native_planning=off` 拒绝新的业务准备；有效的缓存原生 generic 计划仍可执行，
缓存失效或 custom-plan 重新规划时仍需开启。非业务系统查询不受此门禁影响。
支持单个映射表的扫描/过滤/投影及普通聚合，也支持最多 32 个直接映射表的 INNER/LEFT/RIGHT/FULL 等值 Join 树子集；
单表通常分别形成一 Stage 或两 Stage，具体以 Explain 为准。
派生表、非递归 CTE、普通 DISTINCT 与 UNION ALL/UNION DISTINCT 可组合接入；UNION ALL 可直接拼接分区，受支持去重可分桶执行，安全的共享 CTE 复用独立生产 Stage；未证明形状保留完整 Gather。
顶层 ORDER BY、LIMIT/OFFSET 在完整 Gather 后全局执行，支持多键 NULL 顺序和整数参数，
NULL LIMIT 为无界、NULL OFFSET 为 0，暂不支持 WITH TIES。
符合条件的多 Task Top-N 会先保留每个 Task 的 LIMIT+OFFSET 个候选，再全局合并；Explain 显示候选上限及回退原因。
不支持时会明确拒绝；不会自动改走旧规划器。
常用排名、percent_rank/cume_dist 和普通聚合窗口可组合使用；支持 ROWS、无偏移 RANGE（含有序默认帧）、GROUPS 和 EXCLUDE，数值/时间 RANGE 偏移尚未开放。
具体准入仍以[能力矩阵](../development/capabilities.md)为准。

原生普通 `EXPLAIN` 向 master 请求规划，能看到 Stage、Exchange 和选择原因，不提交计算任务。`EXPLAIN INSERT ... SELECT ...` 展示输入查询的分布式计划，并标注 `INSERT source query`；它不执行写入，也不表示已展示目标发布或提交步骤。`EXPLAIN ANALYZE INSERT` 仍不支持。
例如已有两个来源都绑定同类型整数 `user_id` 时：

```sql
SET cspark.native_planning=on;
EXPLAIN SELECT l.user_id, count(*)
FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id
GROUP BY l.user_id HAVING count(*)>0;
```

分组键复用 Join Hash 键时，计划会显示完整聚合留在 Join Stage、没有第二次 Exchange 的原因。
其他聚合按实际资格显示 partial/final 或完整聚合路径；不满足准入的查询报告阶段及拒绝原因。
Explain 需要 master 可用，且仍检查身份和固定来源。它明确标注尚未核查 Worker 能力；
实际执行会在派发前验证版本。`EXPLAIN ANALYZE` 同时展示初始规划并沿正常 Portal 执行；
所示计划不是 AQE 最终运行计划，运行错误不会触发换路径重跑。

保存的原生 Query 文件可通过 `explain --native-query FILE` 查看同一编译结果。
协议和错误分类见[Explain 接口](../reference/protocols/frontend-master.md#只规划解释-v1)。

## 分组、Join 与派生查询

聚合示例中的 COUNT(*) 统计行，COUNT(amount) 只统计非 NULL 值；无分组空输入返回一行，普通分组空输入没有组。完整类型、溢出和 partial/merge 规则见[聚合参考](../reference/aggregation.md)。

```sql
SELECT o.user_id, SUM(o.amount) AS total, COUNT(*) AS n
FROM business.orders o
JOIN business.users u ON o.user_id = u.user_id
GROUP BY o.user_id;
```

列名重叠时使用限定名。客户端展示标签可重复，内部字段仍按唯一身份绑定；不要通过改写来源类型或别名掩盖绑定错误。

```sql
WITH totals AS MATERIALIZED (
    SELECT user_id, SUM(amount) AS total
    FROM business.orders
    GROUP BY user_id
)
SELECT user_id, total FROM totals ORDER BY total DESC LIMIT 10;
```

显式共享 CTE、集合运算、窗口和有界子查询各有准入边界，见[能力矩阵](../development/capabilities.md)。MATERIALIZED 保留完整生产者求值域，外层 LIMIT 不应隐藏生产者错误。

## 写入与语义差异

注册内部 Parquet 表支持受限 writable autocommit `INSERT INTO … SELECT`；目标列、类型及提交回执要求见[内部表指南](tables/internal.md)。CLI SELECT 示例和独立 Iceberg API 不代表通用 PG DML 支持。

PG 绑定、常量折叠和 DuckDB 局部计算有显式兼容差异，见[差异清单](../reference/type-semantics-differences.md)。不支持的能力明确拒绝，不回落到旧 parser、PG 本地业务执行或逐查询私有 PG。

`sql` / `explain` 可重复传入 `--optimizer-rule NAME=on|off`，独立控制 master 编译规则。MapJoin 默认开启，可用 `--optimizer-rule auto-mapjoin=off` 关闭；投影规范化、复合 Hash 沿用默认关闭；常驻 PG 业务需在 Coordinator 服务端配置，不使用 SQL SET。完整默认值、组合/回退及 AQE 区别见[优化开关使用手册](deployment/cluster.md#优化开关使用手册)。
