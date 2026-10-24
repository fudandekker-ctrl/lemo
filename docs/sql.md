# 统一 SQL 入口

SQL 经完整 PG 17.4 分析、改写和规划，转换为 cspark 自有 BoundPlan，再生成分布式执行计划。正常业务使用常驻 PG 协议入口；C++ API / CLI explain 通过 `CSPARK_FRONTEND_DSN` 调用同一服务的 compile-only 接口，显式 BoundPlan 则复用已编译输入。部署及事务边界见[常驻 frontend](resident-frontend.md)。明确拒绝不支持的语义，不使用旧 parser/binder 回退。

```sh
./build/cspark explain --table orders=runs/input/a.parquet --sql 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY user_id HAVING COUNT(*) > 0'
./build/cspark sql runs/query --table orders=runs/input/a.parquet --worker 127.0.0.1:9001 --sql 'SELECT SUM(amount) AS total FROM orders'
```

重复 `--table orders=FILE` 注册同一表多个文件；当前允许一个或两个注册来源；同一注册来源可自连接。Catalog 来源仍通过 `--catalog` / `--catalog-table` 固定快照，外部 Iceberg 通过 PG Catalog 工具生成绑定计划。显式 `--bound-plan FILE` 是已编译输入，不是另一套 SQL 实现。

支持 INTEGER/BIGINT/TEXT/BOOLEAN/DATE 来源，直接列投影、基础比较、AND/OR、NULL 判断，单字段分组、多 SUM/COUNT/MIN/MAX、受限 HAVING。SUM 采用 DECIMAL(38,0)，COUNT 为 BIGINT；空输入、NULL 和溢出规则见[聚合说明](pg-aggregation.md)。结果保存到新查询目录的 `result.parquet`；未指定全局 ORDER BY 不承诺顺序。

双来源单等值 INNER JOIN 支持列投影，以及 Join 后单键/全局 SUM/COUNT/MIN/MAX。两侧注册名不同或同一表自连接都保留独立关系身份；列名重叠时使用限定名，输出名须唯一。

```sh
./build/cspark sql runs/join-query --table orders=runs/input/a.parquet --table users=runs/input/users.parquet --worker 127.0.0.1:9001 --join-strategy shuffle --sql 'SELECT o.user_id, SUM(o.amount) AS total, COUNT(*) AS n FROM orders o JOIN users u ON o.user_id=u.user_id GROUP BY o.user_id'
```

`--join-strategy shuffle|broadcast-right|auto` 适用于双来源计划和显式 BoundPlan v3；单表拒绝非 shuffle 策略。Join HAVING、外连接、多等值键、DECIMAL 来源/算术、AVG、多字段分组、任意 CAST/函数、全局 ORDER BY/LIMIT、CTE/子查询、DISTINCT 等明确拒绝。

常驻 PG 另支持注册内部 Parquet 表的受限自动提交 `INSERT INTO … SELECT`：按目标顺序提供全部列且类型精确匹配，仅 writable autocommit、READ COMMITTED；VALUES、RETURNING、UPDATE/DELETE、显式或多语句写事务仍拒绝。上述 `cspark sql` SELECT 示例不代表通用写入入口，独立 Iceberg 服务也未开放 PG 直接 INSERT。部署、权限及提交回执见[内部表读写](internal-tables.md#常驻-pg-的内部表读写)。

运行时需要常驻固定 PG 17.4 服务及其 Foreign Table 映射；配置 `CSPARK_FRONTEND_DSN` 为原生 libpq DSN，并让上述 SQL 中的表名/Schema 与已部署映射一致。重复 `--table` 的来源名称和固定 Schema/snapshot 必须与服务返回绑定匹配。Python 只用于一次 bootstrap/部署与历史 fixture；逐查询私有 PG 仅 `CSPARK_PRIVATE_PG_DEBUG=1` 明确启用。源码边界见[前端说明](frontend.md)。
