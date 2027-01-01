# SQL 使用指南

默认使用 [DuckDB Frontend](deployment/frontend.md#duckdb-frontend)。配置客户端地址后执行 `lemo frontend -e 'SELECT COUNT(*) FROM orders'`。查询范围见[能力矩阵](../development/capabilities.md#duckdb-frontend)。下文另列实验性 [PG 客户端](#pg-客户端)与 [Spark SQL 本地 CLI](deployment/frontend.md#spark-sql-本地-cli) 用法。

## DuckDB Frontend 分析查询

例如 `orders` 有 `user_id` 和 `amount` 两列，下面的查询筛选至少有两笔订单的用户，再按最高订单金额排名。同一最高金额的用户并列。

```sql
WITH totals AS (
    SELECT user_id, max(amount) AS largest
    FROM orders
    GROUP BY user_id
    HAVING count(*) >= 2
)
SELECT user_id, largest, dense_rank() OVER (ORDER BY largest DESC NULLS LAST) AS pos
FROM totals
ORDER BY pos, user_id;
```

如果只想保留每位用户金额最高的订单，可以用 `QUALIFY` 在窗口计算后过滤。下面的 `rank()` 会保留所有并列第一的订单。只想要一笔时，可以换成 `row_number()`，并在窗口排序中增加唯一订单号来打破并列。

```sql
SELECT user_id, amount
FROM orders
WHERE amount IS NOT NULL
QUALIFY rank() OVER (PARTITION BY user_id ORDER BY amount DESC) = 1
ORDER BY user_id;
```

若要找出没有匹配记录的行，可使用带关联条件的 `NOT EXISTS`。`NOT IN` 的子查询包含 NULL 时，未匹配的比较可能得到 UNKNOWN，WHERE 会过滤该行。

按用户统计订单并保留总计时，用 `GROUPING` 区分汇总行和原始数据里用户编号为空的行。下面的 `is_total` 只在总计行取 1。

```sql
SELECT user_id, grouping(user_id) AS is_total, count(*) AS orders_count
FROM orders
GROUP BY ROLLUP(user_id)
ORDER BY is_total, user_id;
```

## PG 客户端

先按[部署指南](deployment/frontend.md#一次部署常驻运行)启动 PG 服务、绑定来源，并确认查询表名与 Foreign Table 映射一致。示例使用部署时的本地 socket 和端口。将 `ROLE` 换成部署用的 PG 用户，并按提示输入密码。

```sh
psql -X -W -v ON_ERROR_STOP=1 -h /tmp/lemo-frontend -p 55432 -U ROLE -d postgres \
  -c 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM business.orders GROUP BY user_id HAVING COUNT(*) > 0'
```

可使用 Simple Query、Extended Query 和 SQL PREPARE/EXECUTE。参数、只读事务、Schema 刷新和升级要求见[frontend 指南](deployment/frontend.md)。没有全局 ORDER BY 时不承诺结果顺序；有并列排序键时也不自动保证唯一顺序。

## 选择列类型与检查结果

先按[类型对照表](../development/capabilities.md#public-scalar-types)区分已有列的查询类型和新表的声明类型，再查[读写与转换限制](../development/capabilities.md#type-operations)。例如，PG 把无符号 64 位整数显示为 `numeric(20,0)`。要在 PG 创建的受管表中保留全部数值，可以声明 `numeric(20,0)`，但新列的逻辑类型是 DECIMAL，允许负数，也不再检查无符号上界。

使用 [Spark SQL 本地 CLI](deployment/frontend.md#spark-sql-本地-cli) 时，可以先用 `DESCRIBE QUERY` 检查表达式的输出类型。例如下面的 `amount` 应显示为 `decimal(20,0)`。

```sql
DESCRIBE QUERY SELECT CAST(1 AS DECIMAL(20,0)) AS amount;
```

类型描述只检查查询输出。写入前还要核对目标列、可空性和赋值规则。需要保存一天结束时的 `24:00:00` 时，先检查[受管表的时间列和分区限制](tables/internal.md#managed-scalar-types)。

## CLI 与解释计划

三个入口均可用 `EXPLAIN SELECT ...` 查看 master 的查询计划。默认 CLI 可运行 `lemo frontend -e 'EXPLAIN SELECT COUNT(*) FROM orders'`。DuckDB Frontend 支持普通 EXPLAIN SELECT，包括 JOIN 和子查询。写入和 ANALYZE 需要使用支持相应语法的兼容入口。

已编译的 NativeQuery 也可通过 `cluster-submit MASTER --query-native-plan-file FILE --query-principal ROLE` 提交。参数内容必须是原生查询，旧 `--bound-plan` 参数和历史 BoundPlan 均不再受支持。

已移除本地 `sql`、`explain`、`insert`、`run-aggregate`、`run-join`、`aggregate`、`self-test`、`cluster`/`cluster-join` 和直接指定 Worker 的表查询命令。Worker 使用 `worker MASTER BIND ROOT` 注册；客户端不能直派任务。表目录与提交状态的管理命令不代表 SQL 执行入口。

### 原生路径的选择与诊断

所有新业务准备和缓存失效后的重新规划均使用原生路径，不再提供规划路径切换开关。
查询形状、Join、聚合、窗口帧和切片的当前准入范围见[能力矩阵](../development/capabilities.md)，
WITH TIES、RANGE 偏移及求值边界见[SQL 转换契约](../reference/sql-foundations.md)。
不支持的形状明确拒绝，不自动改走旧规划器；Stage 数量和分布策略以当前 `EXPLAIN` 为准。

原生普通 `EXPLAIN` 向 master 请求规划，能看到 Stage、Exchange 和选择原因，不提交计算任务。`EXPLAIN INSERT ... SELECT ...` 展示输入查询的分布式计划，并标注 `INSERT source query`；它不执行写入，也不表示已展示目标发布或提交步骤。`EXPLAIN ANALYZE INSERT` 仍不支持。
例如 DuckDB Frontend 配置了受管 schema `business` 且 `orders` 含整数 `user_id` 时，可以查看自连接的计划。

```sql
EXPLAIN SELECT l.user_id, count(*)
FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id
GROUP BY l.user_id;
```

当物理规划证明 Join 输出的 Hash 分布满足分组要求时，计划可在 Join Stage 内完成聚合并省去第二次 Exchange。以本次 EXPLAIN 显示的分布和选择原因为准。
其他聚合按实际资格显示 partial/final 或完整聚合路径；不满足准入的查询报告阶段及拒绝原因。
Explain 需要 master 可用，且仍检查身份和固定来源。它明确标注尚未核查 Worker 能力；
实际执行会在派发前验证版本。`EXPLAIN ANALYZE` 同时展示初始规划并沿正常 Portal 执行；
所示计划不是 AQE 最终运行计划，运行错误不会触发换路径重跑。

保存的 NativeQuery 使用上方 `cluster-submit` 接口提交；业务查询的计划说明通过 PG `EXPLAIN` 获取。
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

注册内部 Parquet 表支持受限 writable autocommit `INSERT INTO … SELECT`；目标列、类型及提交回执要求见[内部表指南](tables/internal.md)。具体目标、语句及事务限制见[能力矩阵](../development/capabilities.md)。 连接中断或收到 SQLSTATE `08007` 时，先保留原操作 ID 并核对回执。重提 SQL 会创建新操作。见[查询恢复指南](recovery.md#按失败阶段处理)。

PG 绑定、常量折叠和 DuckDB 局部计算有显式兼容差异，见[差异清单](../reference/type-semantics-differences.md)。不支持的能力明确拒绝，不回落到旧 parser、PG 本地业务执行或逐查询私有 PG。

优化参数在 `master` 配置，作用于之后新编译的查询。原生规则使用 `--query-optimizer-rule NAME=on|off`，初始广播使用独立的 `--query-auto-broadcast-enabled on|off`；规则、默认值和 AQE 边界统一见[优化开关使用手册](deployment/cluster.md#优化开关使用手册)。
